//! The engine on the vstorage library (pimsync's core): one `StoragePair` and one status file per calendar
//! pair (E4, M5), our own conflict resolver (E2), `on_empty skip` and `on_delete skip`, collection properties
//! not synced (S5), no date window (D11), the `log` logger that turns "has been emptied" into a hold (E5),
//! our calendar made or verified before each run (E6), and the mail rule around every write (E8).
//!
//! Never trace logging (D10): the logger caps at Info.

use std::{
    collections::HashMap,
    path::PathBuf,
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicBool, Ordering},
    },
};

use cal::id::PairId;
use cal::slots::g::{Flow, Op, Planned};
use futures_util::StreamExt;
use http_body_util::BodyExt;
use tower_service::Service;
use vstorage::{
    DiscoveryMode,
    base::{Item, Storage},
    caldav::CalDavStorage,
    libdav::{
        CalDavClient, PropertyName,
        caldav::{FindCalendarHomeSet, service_for_url},
        dav::{FindCollections, WebDavClient},
        names,
    },
    property::Property,
    sync::{
        Side, TwoWaySync,
        conflict::{ConflictInfo, ConflictResolver, resolve_batch},
        declare::{CollectionDescription, OnDelete, OnEmpty, StoragePair, SyncedCollection},
        execute::Executor,
        operation::{ItemOp, PropertyOp, PropertyOpKind, StatusWrite, StorageWrite, WriteItem},
        plan::{OperationBatch, Plan},
        status::StatusDatabase,
    },
};

use crate::components;
use crate::dav::{self, SIGNIN_TEXT, STOPPED_TEXT, Tap};
use crate::engine::{
    Access, Backoff, Block, Decision, DiscCal, Discovered, Done, Endpoints, Engine, EngineError,
    Fault, Gate, Outcome, PairPlan, PairReport, PairRun, Report, Run, Start, Winner,
};
use crate::mailsafe::Mailsafe;

// ---- the log: vstorage reports some decisions only as log records (E5) -----------------------------

/// The records of the library that the engine must read (a calendar emptied on one side, a token not stored).
struct LogBook {
    records: Mutex<Vec<String>>,
}

static BOOK: OnceLock<LogBook> = OnceLock::new();

fn book() -> &'static LogBook {
    BOOK.get_or_init(|| LogBook {
        records: Mutex::new(Vec::new()),
    })
}

struct Logger;

impl log::Log for Logger {
    fn enabled(&self, m: &log::Metadata) -> bool {
        // D10: never trace (it writes credentials and event data), and no debug either
        m.level() <= log::Level::Info
    }
    fn log(&self, r: &log::Record) {
        if !self.enabled(r.metadata()) {
            return;
        }
        if r.target().starts_with("vstorage") && r.level() <= log::Level::Warn {
            let mut v = book().records.lock().expect("lock");
            if v.len() >= 500 {
                v.remove(0);
            }
            v.push(r.args().to_string());
        }
        if !r.target().starts_with("vstorage") || r.level() <= log::Level::Warn {
            eprintln!("{} {}: {}", r.level(), r.target(), r.args());
        }
    }
    fn flush(&self) {}
}

/// Installs the logger (once per process; a second call changes nothing).
pub fn init_logging() {
    static L: Logger = Logger;
    let _ = log::set_logger(&L);
    log::set_max_level(log::LevelFilter::Info);
}

/// The records that name `alias` (a pair id), removed from the book.
fn take_records(alias: &str) -> Vec<String> {
    let mut v = book().records.lock().expect("lock");
    let (mine, rest): (Vec<_>, Vec<_>) = v.drain(..).partition(|m| m.contains(alias));
    *v = rest;
    mine
}

/// The library's "Collection <pair id> has been emptied on storage a|b." in words (storage a is our server).
fn emptied_text(record: &str) -> String {
    let side = if record.trim_end_matches('.').ends_with("storage a") {
        "on our server"
    } else {
        "at the other account"
    };
    format!("This calendar has been emptied {side}, so it waits for you to look.")
}

// ---- our resolver (E2) ---------------------------------------------------------------------------

/// Keeps one side's copy and writes it over the other, targeting the etag JUST read from the losing side
/// (vstorage's own `KeepSideResolver` targets the etag of the last run and gets HTTP 412).
struct KeepSide(Winner);

impl ConflictResolver for KeepSide {
    fn resolve_item(&self, c: ConflictInfo) -> ItemOp {
        let (source, target_side, target_version) = match self.0 {
            Winner::Ours => (c.a, Side::B, c.b.state.version),
            Winner::Theirs => (c.b, Side::A, c.a.state.version),
        };
        let status_write = match c.old {
            Some(old) => StatusWrite::Update { old },
            None => StatusWrite::Insert,
        };
        ItemOp::Write(WriteItem {
            source: source.into(),
            target_side,
            storage_write: StorageWrite::Update {
                target: target_version,
            },
            status_write,
        })
    }

    fn resolve_property(
        &self,
        property: vstorage::property::Property,
        value_a: String,
        value_b: String,
    ) -> PropertyOp {
        let (value, side) = match self.0 {
            Winner::Ours => (value_a, Side::B),
            Winner::Theirs => (value_b, Side::A),
        };
        PropertyOp {
            property,
            kind: PropertyOpKind::Write { value, side },
        }
    }
}

// ---- helpers --------------------------------------------------------------------------------------

/// The title of an event: its first SUMMARY (unfolded, unescaped for commas).
pub fn title(item: &Item) -> String {
    let raw = item.as_str().replace("\r\n ", "").replace("\r\n\t", "");
    raw.lines()
        .find_map(|l| {
            let l = l.trim_end_matches('\r');
            let (name, value) = l.split_once(':')?;
            (name == "SUMMARY" || name.starts_with("SUMMARY;")).then(|| {
                value
                    .replace("\\,", ",")
                    .replace("\\;", ";")
                    .replace("\\n", " ")
            })
        })
        .filter(|t| !t.trim().is_empty())
        .unwrap_or_else(|| "(no title)".into())
}

/// The calendars of a listing that share a last path segment (the library would name them the same; calg keeps
/// them apart by their whole address): per segment, the full addresses as listed, in listing order. Empty when no
/// two calendars share one.
pub fn shared_segments(cals: &[DiscCal]) -> Vec<(String, Vec<String>)> {
    let mut groups: Vec<(String, Vec<String>)> = Vec::new();
    for c in cals {
        let seg = norm_href(&c.href)
            .rsplit('/')
            .next()
            .unwrap_or("")
            .to_owned();
        match groups.iter_mut().find(|(s, _)| *s == seg) {
            Some((_, v)) => v.push(c.href.clone()),
            None => groups.push((seg, vec![c.href.clone()])),
        }
    }
    groups.retain(|(_, v)| v.len() > 1);
    groups
}

/// The one line a listing logs for [`shared_segments`]: every clashing address, never a credential. `None` when
/// nothing clashes.
pub fn shared_segment_note(cals: &[DiscCal]) -> Option<String> {
    let groups = shared_segments(cals);
    (!groups.is_empty()).then(|| {
        let parts: Vec<String> = groups
            .iter()
            .map(|(seg, v)| format!("{seg:?}: {}", v.join(", ")))
            .collect();
        format!(
            "listing: calendars share the last segment {}",
            parts.join("; ")
        )
    })
}

/// The Apple calendar-server change tag of a collection (`getctag`): it changes whenever the collection's
/// contents do. Not every server has it (Stalwart does not).
static CTAG: PropertyName = PropertyName::from_static("http://calendarserver.org/ns/", "getctag");

/// The change marker of one calendar from what its server gave: the ctag and the sync token, whichever exist.
/// `None` when the server gives neither, so nothing is known about the calendar and its pair always runs.
pub fn marker_of(ctag: Option<&str>, sync_token: Option<&str>) -> Option<String> {
    let clean = |v: &str| v.split_whitespace().collect::<Vec<_>>().join(" ");
    match (ctag, sync_token) {
        (None, None) => None,
        (c, t) => Some(format!(
            "ctag={};token={}",
            c.map(clean).unwrap_or_default(),
            t.map(clean).unwrap_or_default()
        )),
    }
}

/// A collection address compared without the spelling of its percent escapes or its trailing slash.
pub fn norm_href(h: &str) -> String {
    let b = h.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%'
            && i + 2 < b.len()
            && let Ok(v) = u8::from_str_radix(&h[i + 1..i + 3], 16)
        {
            out.push(v);
            i += 3;
        } else {
            out.push(b[i]);
            i += 1;
        }
    }
    let mut s = String::from_utf8_lossy(&out).into_owned();
    while s.ends_with('/') {
        s.pop();
    }
    s
}

fn fault_of(text: &str) -> Fault {
    if text.contains(SIGNIN_TEXT) {
        Fault::SignIn
    } else if text.contains("401") || text.to_ascii_lowercase().contains("unauthorized") {
        Fault::Login
    } else if text.contains("429")
        || ["500", "502", "503", "504"]
            .iter()
            .any(|c| text.contains(&format!("BadStatusCode({c})")))
    {
        Fault::Busy
    } else {
        Fault::Other
    }
}

fn err(prefix: &str, e: &dyn std::fmt::Debug, tap: &Tap) -> EngineError {
    let text = format!("{prefix}: {e:?}");
    let text: String = text.chars().take(400).collect();
    let mut fault = fault_of(&text);
    if fault == Fault::SignIn {
        // the person reads the reason, not the library's wrapping of it
        let why = text
            .split(SIGNIN_TEXT)
            .nth(1)
            .and_then(|r| r.strip_prefix(": "))
            .map_or("", |r| r.split(['"', '\\']).next().unwrap_or(""));
        return EngineError {
            fault,
            message: why.to_owned(),
            retry_after: None,
        };
    }
    let retry_after = match tap.busy() {
        Some(r) => {
            fault = Fault::Busy;
            r
        }
        None => None,
    };
    EngineError {
        fault,
        message: text,
        retry_after,
    }
}

/// The uid an execution error names: `... (uid: x1): ...`.
fn error_uid(text: &str) -> Option<&str> {
    let i = text.find("(uid: ")? + 6;
    let j = text[i..].find(')')? + i;
    Some(&text[i..j])
}

/// The outcome of an executed batch: a stop wins; a pair-level error is never dropped when other items ran.
fn batch_outcome(stopped_now: bool, pair_level: Option<String>) -> Outcome {
    if stopped_now {
        Outcome::Stopped
    } else if let Some(text) = pair_level {
        Outcome::Blocked(Block::Failed(text))
    } else {
        Outcome::Done
    }
}

// ---- the engine ----------------------------------------------------------------------------------

pub struct VEngine {
    status_dir: PathBuf,
}

/// One server of a run: its storage, the places its calendars are listed from, and how it is reached.
struct Side1 {
    /// With the mail rule around every read and write of an item (E8).
    store: Arc<dyn Storage>,
    /// The storage as the library built it: a pair wraps it again with its own one-calendar discovery.
    raw: Arc<dyn Storage>,
    /// Where its calendars are listed from.
    whence: Whence,
}

/// Where the calendars of one server are listed from: the base address of its client and the calendar homes (the
/// home itself for our server; the home set of the principal for a provider).
#[derive(Clone)]
struct Whence {
    access: Access,
    base: http::Uri,
    homes: Vec<http::Uri>,
}

struct Sides {
    a: Arc<dyn Storage>,
    b: Arc<dyn Storage>,
    raw_a: Arc<dyn Storage>,
    raw_b: Arc<dyn Storage>,
    whence_a: Whence,
    whence_b: Whence,
    stop: Arc<AtomicBool>,
    tap: Arc<Tap>,
}

struct Planned1 {
    /// The storages of this pair: each knows only the pair's own calendar when the library asks it to discover.
    a: Arc<dyn Storage>,
    b: Arc<dyn Storage>,
    plan: PairPlan,
    batch: Option<OperationBatch>,
    lost: HashMap<String, String>,
    /// The status file this plan read (or created, when executing).
    status: Option<Arc<StatusDatabase>>,
}

impl VEngine {
    pub fn new(status_dir: impl Into<PathBuf>) -> VEngine {
        // the library reports an emptied calendar only as a log record: the engine reads it (E5)
        init_logging();
        VEngine {
            status_dir: status_dir.into(),
        }
    }

    fn status_path(&self, pair: &PairId) -> PathBuf {
        self.status_dir.join(format!("{pair}.status"))
    }

    fn marks_path(&self, pair: &PairId) -> PathBuf {
        self.status_dir.join(format!("{pair}.marks"))
    }

    /// The markers of the two calendars as they stood when the pair's last run succeeded: ours, then theirs.
    fn read_marks(&self, pair: &PairId) -> Option<(String, String)> {
        let text = std::fs::read_to_string(self.marks_path(pair)).ok()?;
        let mut lines = text.lines();
        let (a, b) = (lines.next()?, lines.next()?);
        (!a.is_empty() && !b.is_empty()).then(|| (a.to_owned(), b.to_owned()))
    }

    /// Keeps the markers (written whole, then moved into place); a failure to write only costs the next run its
    /// skip.
    fn write_marks(&self, pair: &PairId, marks: &(String, String)) {
        let path = self.marks_path(pair);
        let tmp = path.with_extension("marks.tmp");
        let text = format!("{}\n{}\n", marks.0, marks.1);
        if std::fs::write(&tmp, text)
            .and_then(|()| std::fs::rename(&tmp, &path))
            .is_err()
        {
            let _ = std::fs::remove_file(&tmp);
            let _ = std::fs::remove_file(&path);
        }
    }

    fn clear_marks(&self, pair: &PairId) {
        let _ = std::fs::remove_file(self.marks_path(pair));
    }

    /// Where the calendars of a server are listed from, by one discovery mode: the home itself, or the calendar
    /// home set of the person's principal under the context path. The request goes through the guarded client.
    /// Returns the base address the storage is built on and the homes.
    async fn find_homes(
        access: &Access,
        url: &http::Uri,
        mode: DiscoveryMode,
        stop: Arc<AtomicBool>,
        tap: &Arc<Tap>,
    ) -> Result<(http::Uri, Vec<http::Uri>), EngineError> {
        if mode != DiscoveryMode::Context {
            return Ok((url.clone(), vec![url.clone()]));
        }
        let mut web = WebDavClient::new(url.clone(), dav::guarded(access, stop, tap.clone()));
        let service = service_for_url(url).map_err(|e| err("connecting", &e, tap))?;
        let host = url
            .host()
            .ok_or_else(|| EngineError::other("connecting: the address has no host"))?
            .to_owned();
        let port = url.port_u16().unwrap_or(service.default_port());
        // No well-known address answers (a 4xx that is not a refused login, as iCloud's 400): the address given
        // is the context path (RFC 6764), and the principal is asked there. Only a failure stays an error, so a
        // refused login is still seen as one.
        web.base_url = web
            .find_context_path(service, &host, port)
            .await
            .map_err(|e| err("connecting", &e, tap))?
            .unwrap_or_else(|| url.clone());
        let base = web.base_url.clone();
        let caldav = CalDavClient::new(web);
        let principal = caldav
            .find_current_user_principal()
            .await
            .map_err(|e| err("connecting", &e, tap))?
            .ok_or_else(|| EngineError::other("connecting: no user principal found"))?;
        let homes = caldav
            .request(FindCalendarHomeSet::new(principal.path()))
            .await
            .map_err(|e| err("connecting", &e, tap))?
            .home_sets;
        Ok((base, homes))
    }

    async fn storage(
        access: &Access,
        stop: Arc<AtomicBool>,
        tap: Arc<Tap>,
        ours: bool,
    ) -> Result<Side1, EngineError> {
        let url: http::Uri = access
            .url
            .parse()
            .map_err(|e| EngineError::other(format!("the address {:?}: {e}", access.url)))?;
        // a provider's context path first (principal, then the calendar home); a server whose address is the
        // collection home itself answers that with a refusal, then the collections under it are listed
        let modes: &[DiscoveryMode] = match access.start {
            Start::Home => &[DiscoveryMode::Collections],
            Start::Context => &[DiscoveryMode::Context, DiscoveryMode::Collections],
        };
        let mut first = None;
        let mut found = None;
        for mode in modes {
            match Self::find_homes(access, &url, *mode, stop.clone(), &tap).await {
                Ok(h) => {
                    found = Some(h);
                    break;
                }
                Err(e) => {
                    // a refused login is the same in every mode
                    if e.fault.refused() {
                        return Err(e);
                    }
                    first.get_or_insert(e);
                }
            }
        }
        let Some((base, homes)) = found else {
            return Err(first.unwrap_or_else(|| {
                EngineError::other("connecting: no way to discover calendars")
            }));
        };
        // The library only lists the collections of the storage's own homes and names each by the last segment of
        // its address: two calendars of two accounts (a shared calendar) can have the same one. So it is not
        // asked to discover: calg lists the homes itself (`listing`), keyed by the full address, and the
        // library gets the home that is already known (`Collections`: no request).
        let raw = CalDavStorage::builder(WebDavClient::new(
            base.clone(),
            dav::guarded(access, stop, tap.clone()),
        ))
        .with_discovery(DiscoveryMode::Collections)
        .build()
        .await
        .map_err(|e| err("connecting", &e, &tap))?;
        let raw: Arc<dyn Storage> = Arc::new(raw);
        // the mail rule: every read and write of an item passes the wrapper (E8)
        Ok(Side1 {
            store: Mailsafe::wrap(raw.clone(), tap.clone(), ours),
            raw,
            whence: Whence {
                access: access.clone(),
                base,
                homes,
            },
        })
    }

    async fn sides(&self, ep: &Endpoints, stop: Arc<AtomicBool>) -> Result<Sides, EngineError> {
        let tap = Arc::new(Tap::default());
        let (a, b) = tokio::join!(
            Self::storage(&ep.ours, stop.clone(), tap.clone(), true),
            Self::storage(&ep.theirs, stop.clone(), tap.clone(), false)
        );
        let a = a.map_err(|e| EngineError {
            message: format!("our server: {}", e.message),
            ..e
        })?;
        let b = b.map_err(|e| EngineError {
            message: format!("the provider: {}", e.message),
            ..e
        })?;
        Ok(Sides {
            a: a.store,
            b: b.store,
            raw_a: a.raw,
            raw_b: b.raw,
            whence_a: a.whence,
            whence_b: b.whence,
            stop,
            tap,
        })
    }

    /// The listing of a side: (href, name) and the change marker of each calendar. One PROPFIND (Depth 1) per
    /// home, as the library does it, but the calendars are told apart by their whole address: two with the same
    /// last segment under different parents are two calendars. The same request asks for `getctag` and
    /// `sync-token`, so the markers cost no request of their own.
    async fn listing_marked(
        whence: &Whence,
        stop: &Arc<AtomicBool>,
        tap: &Arc<Tap>,
    ) -> Result<Vec<(DiscCal, Option<String>)>, EngineError> {
        let caldav = CalDavClient::new(WebDavClient::new(
            whence.base.clone(),
            dav::guarded(&whence.access, stop.clone(), tap.clone()),
        ));
        let mut out: Vec<(DiscCal, Option<String>)> = Vec::new();
        for home in &whence.homes {
            let found = caldav
                .request(
                    FindCollections::new(home.path())
                        .with_collection_type(&names::CALENDAR)
                        .with_additional_properties(&[
                            &names::DISPLAY_NAME,
                            &CTAG,
                            &names::SYNC_TOKEN,
                        ]),
                )
                .await
                .map_err(|e| err("listing calendars", &e, tap))?
                .collections;
            for c in found {
                // the same calendar named twice (two homes that overlap) is one
                if out
                    .iter()
                    .any(|(o, _)| norm_href(&o.href) == norm_href(&c.href))
                {
                    continue;
                }
                let value = |n: &PropertyName| {
                    c.properties
                        .iter()
                        .find(|(p, _)| **p == *n)
                        .and_then(|(_, v)| v.clone())
                        .map(|v| v.trim().to_owned())
                        .filter(|v| !v.is_empty())
                };
                let name = value(&names::DISPLAY_NAME).unwrap_or_else(|| {
                    c.href
                        .trim_end_matches('/')
                        .rsplit('/')
                        .next()
                        .unwrap_or("")
                        .to_owned()
                });
                let marker = marker_of(
                    value(&CTAG).as_deref(),
                    value(&names::SYNC_TOKEN).as_deref(),
                );
                out.push((DiscCal { href: c.href, name }, marker));
            }
        }
        // after the overlap dedupe: the first live listing shows the cause in the person's real home
        let cals: Vec<DiscCal> = out.iter().map(|(c, _)| c.clone()).collect();
        if let Some(note) = shared_segment_note(&cals) {
            log::info!("{note}");
        }
        Ok(out)
    }

    async fn listing(
        whence: &Whence,
        stop: &Arc<AtomicBool>,
        tap: &Arc<Tap>,
    ) -> Result<Vec<DiscCal>, EngineError> {
        Ok(Self::listing_marked(whence, stop, tap)
            .await?
            .into_iter()
            .map(|(c, _)| c)
            .collect())
    }

    /// Both sides' listings with the change markers of their calendars.
    async fn listings_marked(
        sides: &Sides,
    ) -> (
        Result<Vec<(DiscCal, Option<String>)>, EngineError>,
        Result<Vec<(DiscCal, Option<String>)>, EngineError>,
    ) {
        tokio::join!(
            Self::listing_marked(&sides.whence_a, &sides.stop, &sides.tap),
            Self::listing_marked(&sides.whence_b, &sides.stop, &sides.tap)
        )
    }

    /// Both sides' listings.
    async fn listings(
        sides: &Sides,
    ) -> (
        Result<Vec<DiscCal>, EngineError>,
        Result<Vec<DiscCal>, EngineError>,
    ) {
        tokio::join!(
            Self::listing(&sides.whence_a, &sides.stop, &sides.tap),
            Self::listing(&sides.whence_b, &sides.stop, &sides.tap)
        )
    }

    /// Leaves out the collections that cannot hold events (S5): one PROPFIND of `supported-calendar-component-set`
    /// per collection, through the same guarded HTTP client. A collection stays whenever the server does not say
    /// (a refusal, a 3xx, no property): only a named set without VEVENT leaves a collection out. A server that
    /// is busy or unreachable makes the discovery fail, so that no calendar is judged on a broken answer.
    async fn events_only(
        access: &Access,
        tap: &Arc<Tap>,
        cals: Vec<DiscCal>,
    ) -> Result<Vec<DiscCal>, EngineError> {
        let base: http::Uri = access
            .url
            .parse()
            .map_err(|e| EngineError::other(format!("the address {:?}: {e}", access.url)))?;
        let (scheme, authority) = (
            base.scheme_str().unwrap_or("https").to_owned(),
            base.authority().map(|a| a.to_string()).unwrap_or_default(),
        );
        let mut client = dav::guarded(access, Arc::new(AtomicBool::new(false)), tap.clone());
        let mut out = Vec::with_capacity(cals.len());
        for cal in cals {
            let url = if cal.href.contains("://") {
                cal.href.clone()
            } else {
                format!("{scheme}://{authority}{}", cal.href)
            };
            let req = http::Request::builder()
                .method("PROPFIND")
                .uri(&url)
                .header("Depth", "0")
                .header("Content-Type", "application/xml; charset=utf-8")
                .body(components::REQUEST.to_owned())
                .map_err(|e| EngineError::other(format!("reading the calendar kind: {e}")))?;
            futures_util::future::poll_fn(|cx| client.poll_ready(cx))
                .await
                .map_err(|e| err("reading the calendar kind", &e, tap))?;
            let resp = client
                .call(req)
                .await
                .map_err(|e| err("reading the calendar kind", &e, tap))?;
            let status = resp.status().as_u16();
            if status == 429 || (500..600).contains(&status) {
                return Err(err(
                    "reading the calendar kind",
                    &format!("the server answered {status}"),
                    tap,
                ));
            }
            let holds = if status == 207 {
                let body = resp
                    .into_body()
                    .collect()
                    .await
                    .map_err(|e| err("reading the calendar kind", &e, tap))?
                    .to_bytes();
                std::str::from_utf8(&body)
                    .ok()
                    .and_then(components::holds_events)
            } else {
                None
            };
            if holds != Some(false) {
                out.push(cal);
            }
        }
        Ok(out)
    }

    /// The pair's StoragePair: one mapping, explicit hrefs, the fixed settings (S5).
    fn storage_pair(
        a: Arc<dyn Storage>,
        b: Arc<dyn Storage>,
        pair: &PairRun,
        ours_href: &str,
        theirs_href: &str,
        allow_empty: bool,
    ) -> StoragePair {
        let on_empty = if allow_empty {
            OnEmpty::Sync
        } else {
            OnEmpty::Skip
        };
        let alias = pair.pair.to_string();
        let mapping = SyncedCollection::mapped(
            alias,
            CollectionDescription::Href {
                href: ours_href.to_owned(),
            },
            CollectionDescription::Href {
                href: theirs_href.to_owned(),
            },
        )
        .on_empty(on_empty)
        .on_delete(OnDelete::Skip);
        StoragePair::new(a, b)
            .with_mode(Arc::new(TwoWaySync))
            .on_empty(on_empty)
            .on_delete(OnDelete::Skip)
            .sync_properties(false)
            .with_mapping(mapping)
    }

    /// Plans one pair. `create`: the status file is made when missing (executing); else it is only read.
    #[allow(clippy::too_many_arguments)]
    async fn plan_pair(
        &self,
        sides: &Sides,
        pr: &PairRun,
        ours_href: &str,
        theirs_href: &str,
        winner: Winner,
        create: bool,
        allow_empty: bool,
        limit: Option<(u32, u32)>,
    ) -> Result<Planned1, EngineError> {
        let path = self.status_path(&pr.pair);
        let existed = path.exists();
        if create && pr.expect_base && !existed {
            let a = Mailsafe::pinned(sides.raw_a.clone(), ours_href, sides.tap.clone(), true);
            let b = Mailsafe::pinned(sides.raw_b.clone(), theirs_href, sides.tap.clone(), false);
            return Ok(Planned1 {
                a,
                b,
                plan: PairPlan {
                    pair: Some(pr.pair),
                    base_missing: true,
                    blocked: Some(Block::BaseMissing),
                    ..PairPlan::default()
                },
                batch: None,
                lost: HashMap::new(),
                status: None,
            });
        }
        let status = if create {
            Some(Arc::new(StatusDatabase::open_or_create(&path).map_err(
                |e| EngineError::other(format!("the record of what was already copied: {e}")),
            )?))
        } else {
            StatusDatabase::open(&path)
                .map_err(|e| {
                    EngineError::other(format!("the record of what was already copied: {e}"))
                })?
                .map(Arc::new)
        };
        // each side knows only this pair's calendar when the library asks it to discover (see `Mailsafe`)
        let a = Mailsafe::pinned(sides.raw_a.clone(), ours_href, sides.tap.clone(), true);
        let b = Mailsafe::pinned(sides.raw_b.clone(), theirs_href, sides.tap.clone(), false);
        let pair = Self::storage_pair(
            a.clone(),
            b.clone(),
            pr,
            ours_href,
            theirs_href,
            allow_empty,
        );
        let errors_before = sides.tap.listing_errors_len();
        let mut stream = Plan::new(pair.clone(), status.clone())
            .await
            .map_err(|e| err("planning", &e, &sides.tap))?;
        let mut batches = Vec::new();
        while let Some(next) = stream.next().await {
            batches.push(next.map_err(|e| err("planning", &e, &sides.tap))?);
        }
        let incomplete = sides.tap.listing_error_since(errors_before);
        let alias = pr.pair.to_string();
        let emptied = take_records(&alias)
            .into_iter()
            .find(|m| m.contains("has been emptied"));
        let mut plan = PairPlan {
            pair: Some(pr.pair),
            base_missing: pr.expect_base && !existed,
            blocked: incomplete
                .map(|code| {
                    Block::Incomplete(format!(
                        "A calendar listing had an entry that failed (HTTP {code}), so nothing was removed and it waits for you to look."
                    ))
                })
                .or_else(|| emptied.map(|m| Block::Emptied(emptied_text(&m)))),
            ..PairPlan::default()
        };
        let mut lost = HashMap::new();
        let mut kept = None;
        if incomplete.is_none() {
            for batch in batches {
                if batch.stale_uids() > 0 {
                    // a mapping dropped from a run would flush the pair's rows: never run a pair without its mapping
                    continue;
                }
                for op in batch.items() {
                    self.describe(op, sides, pr, winner, &mut plan, &mut lost)
                        .await;
                }
                kept = Some(batch);
            }
        }
        let in_removals = plan
            .ops
            .iter()
            .filter(|o| o.op == Op::Remove && o.flow == Flow::In)
            .count() as u32;
        if limit.is_some_and(|l| crate::engine::needs_count(in_removals, l)) {
            let before = sides.tap.listing_errors_len();
            match sides.a.list_items(ours_href).await {
                Ok(v) if sides.tap.listing_error_since(before).is_none() => {
                    plan.our_items = Some(v.len());
                }
                Ok(_) => plan.our_items = None,
                Err(e) => {
                    let ee = err("counting events", &e, &sides.tap);
                    if ee.fault.refused() {
                        return Err(ee);
                    }
                    plan.our_items = None;
                }
            }
        }
        let out_removals = plan
            .ops
            .iter()
            .filter(|o| o.op == Op::Remove && o.flow == Flow::Out)
            .count() as u32;
        if limit.is_some_and(|l| crate::engine::needs_count(out_removals, l)) {
            let before = sides.tap.listing_errors_len();
            match sides.b.list_items(theirs_href).await {
                Ok(v) if sides.tap.listing_error_since(before).is_none() => {
                    plan.their_items = Some(v.len());
                }
                Ok(_) => plan.their_items = None,
                Err(e) => {
                    let ee = err("counting events", &e, &sides.tap);
                    if ee.fault.refused() {
                        return Err(ee);
                    }
                    plan.their_items = None;
                }
            }
        }
        Ok(Planned1 {
            a,
            b,
            plan,
            batch: kept,
            lost,
            status,
        })
    }

    async fn describe(
        &self,
        op: &ItemOp,
        sides: &Sides,
        pr: &PairRun,
        winner: Winner,
        plan: &mut PairPlan,
        lost: &mut HashMap<String, String>,
    ) {
        let p = |uid: &str, flow, op, title: String, detail: String| Planned {
            pair: pr.pair,
            uid: uid.to_owned(),
            flow,
            op,
            title,
            detail,
        };
        match op {
            ItemOp::Write(w) => {
                let (flow, source) = match w.target_side {
                    Side::A => (Flow::In, &sides.b),
                    Side::B => (Flow::Out, &sides.a),
                };
                let t = match &w.source.data {
                    Some(d) => title(d),
                    None => source
                        .get_item(&w.source.state.version.href)
                        .await
                        .map(|(i, _)| title(&i))
                        .unwrap_or_default(),
                };
                let how = match w.storage_write {
                    StorageWrite::Create { .. } => Op::Add,
                    StorageWrite::Update { .. } => Op::Change,
                };
                plan.ops
                    .push(p(&w.source.state.uid, flow, how, t, String::new()));
            }
            ItemOp::Delete(d) => {
                let (flow, st) = match d.side {
                    Side::A => (Flow::In, &sides.a),
                    Side::B => (Flow::Out, &sides.b),
                };
                // the title is read BEFORE the removal (it is gone afterwards)
                let t = st
                    .get_item(&d.target.href)
                    .await
                    .map(|(i, _)| title(&i))
                    .unwrap_or_default();
                plan.ops.push(p(&d.uid, flow, Op::Remove, t, String::new()));
            }
            ItemOp::Conflict { info } => {
                // flow: the way the WINNING copy travels; the other side loses and its text is kept
                let (flow, win, lose) = match winner {
                    Winner::Ours => (Flow::Out, &info.a, &info.b),
                    Winner::Theirs => (Flow::In, &info.b, &info.a),
                };
                lost.insert(win.state.uid.clone(), lose.data.as_str().to_owned());
                plan.ops.push(p(
                    &win.state.uid,
                    flow,
                    Op::Conflict,
                    title(&win.data),
                    // the contract: the losing copy's text, so nothing is lost silently
                    lose.data.as_str().to_owned(),
                ));
            }
            ItemOp::StatusOnly(_) => {}
        }
    }
}

impl Engine for VEngine {
    async fn discover(&self, ep: &Endpoints) -> Result<Discovered, EngineError> {
        let sides = self.sides(ep, Arc::new(AtomicBool::new(false))).await?;
        let (ours, theirs) = Self::listings(&sides).await;
        // only collections that hold events count: no reminders, no notes (S5)
        let (ours, theirs) = tokio::join!(
            Self::events_only(&ep.ours, &sides.tap, ours?),
            Self::events_only(&ep.theirs, &sides.tap, theirs?)
        );
        Ok(Discovered {
            ours: ours?,
            theirs: theirs?,
        })
    }

    async fn plan(&self, run: &Run) -> Result<Vec<PairPlan>, EngineError> {
        let sides = self
            .sides(&run.endpoints, Arc::new(AtomicBool::new(false)))
            .await?;
        let (ours, theirs) = Self::listings(&sides).await;
        let (ours, theirs) = (ours?, theirs?);
        let mut plans = Vec::new();
        for pr in &run.pairs {
            let found_theirs = theirs
                .iter()
                .find(|c| norm_href(&c.href) == norm_href(&pr.theirs_href));
            let Some(found_theirs) = found_theirs else {
                plans.push(PairPlan {
                    pair: Some(pr.pair),
                    blocked: Some(Block::Gone("the calendar is not at the provider".into())),
                    ..PairPlan::default()
                });
                continue;
            };
            let found_ours = ours
                .iter()
                .find(|c| norm_href(&c.href) == norm_href(&pr.ours_href));
            match found_ours {
                Some(o) => match self
                    .plan_pair(
                        &sides,
                        pr,
                        &o.href,
                        &found_theirs.href,
                        run.winner,
                        false,
                        run.allow_empty,
                        run.limit,
                    )
                    .await
                {
                    Ok(p) => plans.push(p.plan),
                    Err(e) if e.fault.refused() => return Err(e),
                    Err(e) => plans.push(PairPlan {
                        pair: Some(pr.pair),
                        blocked: Some(Block::Failed(e.message)),
                        ..PairPlan::default()
                    }),
                },
                None => {
                    // our calendar does not exist yet: a preview writes nothing, not even an empty calendar.
                    // Everything of theirs would be added to ours.
                    let errors_before = sides.tap.listing_errors_len();
                    let items = sides
                        .b
                        .get_all_items(&found_theirs.href)
                        .await
                        .map_err(|e| err("reading the calendar of theirs", &e, &sides.tap))?;
                    if let Some(code) = sides.tap.listing_error_since(errors_before) {
                        plans.push(PairPlan {
                            pair: Some(pr.pair),
                            blocked: Some(Block::Incomplete(format!(
                                "A calendar listing had an entry that failed (HTTP {code}), so nothing was removed and it waits for you to look."
                            ))),
                            ..PairPlan::default()
                        });
                        continue;
                    }
                    let mut plan = PairPlan {
                        pair: Some(pr.pair),
                        ..PairPlan::default()
                    };
                    for it in items {
                        if let Some(uid) = it.item.uid() {
                            plan.ops.push(Planned {
                                pair: pr.pair,
                                uid,
                                flow: Flow::In,
                                op: Op::Add,
                                title: title(&it.item),
                                detail: String::new(),
                            });
                        }
                    }
                    plans.push(plan);
                }
            }
        }
        Ok(plans)
    }

    async fn execute(&self, run: &Run, gate: &dyn Gate) -> Result<Report, EngineError> {
        let stop = gate.stop_flag();
        let stopped_report = || Report {
            pairs: run
                .pairs
                .iter()
                .map(|pr| PairReport {
                    plan: PairPlan {
                        pair: Some(pr.pair),
                        ..PairPlan::default()
                    },
                    outcome: Outcome::Stopped,
                    done: Vec::new(),
                    skipped: false,
                })
                .collect(),
            backoff: None,
            requests: 0,
        };
        let sides = match self.sides(&run.endpoints, stop.clone()).await {
            Ok(s) => s,
            Err(_) if stop.load(Ordering::SeqCst) => return Ok(stopped_report()),
            Err(e) => return Err(e),
        };
        let (ours, theirs) = Self::listings_marked(&sides).await;
        let (mut ours, theirs) = match (ours, theirs) {
            (Ok(o), Ok(t)) => (o, t),
            _ if stop.load(Ordering::SeqCst) => return Ok(stopped_report()),
            (o, t) => (o?, t?),
        };
        let mut reports = Vec::new();
        // the markers each pair saw at the start of this run (both sides known), and the pairs skipped for them
        let mut seen: Vec<Option<(String, String)>> = vec![None; run.pairs.len()];
        let mut skipped = vec![false; run.pairs.len()];
        for (idx, pr) in run.pairs.iter().enumerate() {
            let report = |plan: PairPlan, outcome, is_skipped: bool| PairReport {
                plan,
                outcome,
                done: Vec::new(),
                skipped: is_skipped,
            };
            let blank = PairPlan {
                pair: Some(pr.pair),
                ..PairPlan::default()
            };
            if gate.stopped() {
                reports.push(report(blank, Outcome::Stopped, false));
                continue;
            }
            let Some((t, t_marker)) = theirs
                .iter()
                .find(|(c, _)| norm_href(&c.href) == norm_href(&pr.theirs_href))
            else {
                reports.push(report(
                    blank,
                    Outcome::Blocked(Block::Gone("the calendar is not at the provider".into())),
                    false,
                ));
                continue;
            };
            // E6: our calendar is made, or verified, before every run
            let o_marker = ours
                .iter()
                .find(|(c, _)| norm_href(&c.href) == norm_href(&pr.ours_href))
                .and_then(|(_, m)| m.clone());
            let ours_href = match ours
                .iter()
                .find(|(c, _)| norm_href(&c.href) == norm_href(&pr.ours_href))
            {
                Some((o, _)) => o.href.clone(),
                None => match sides.a.create_collection(&pr.ours_href).await {
                    Ok(_) => {
                        let _ = sides
                            .a
                            .set_property(&pr.ours_href, Property::DisplayName, &pr.ours_name)
                            .await;
                        // the server spells the address its own way (a `@` in an account name is `%40`
                        // or not): use its spelling, read back
                        let after = Self::listing(&sides.whence_a, &sides.stop, &sides.tap)
                            .await
                            .unwrap_or_default();
                        let spelled = after
                            .iter()
                            .find(|c| norm_href(&c.href) == norm_href(&pr.ours_href))
                            .map_or_else(|| pr.ours_href.clone(), |c| c.href.clone());
                        ours.push((
                            DiscCal {
                                href: spelled.clone(),
                                name: pr.ours_name.clone(),
                            },
                            None,
                        ));
                        spelled
                    }
                    Err(e) => {
                        if gate.stopped() {
                            reports.push(report(blank, Outcome::Stopped, false));
                        } else {
                            reports.push(report(
                                blank,
                                Outcome::Blocked(Block::Failed(
                                    err("making our calendar", &e, &sides.tap).message,
                                )),
                                false,
                            ));
                        }
                        continue;
                    }
                },
            };
            // Both calendars show the markers they had when this pair last ran with success: nothing changed on
            // either side, so the pair is not even planned. A side that gives no marker is never skipped.
            if !run.allow_empty
                && let (Some(o), Some(t)) = (o_marker, t_marker.clone())
            {
                let marks = (o, t);
                if self.status_path(&pr.pair).exists()
                    && self.read_marks(&pr.pair).as_ref() == Some(&marks)
                {
                    skipped[idx] = true;
                    reports.push(report(blank, Outcome::Done, true));
                    continue;
                }
                seen[idx] = Some(marks);
            }
            let mut planned = match self
                .plan_pair(
                    &sides,
                    pr,
                    &ours_href,
                    &t.href,
                    run.winner,
                    true,
                    run.allow_empty,
                    run.limit,
                )
                .await
            {
                Ok(p) => p,
                Err(_) if gate.stopped() => {
                    reports.push(report(blank, Outcome::Stopped, false));
                    continue;
                }
                Err(e) if e.fault.refused() => return Err(e),
                Err(e) => {
                    reports.push(report(
                        blank,
                        Outcome::Blocked(Block::Failed(e.message)),
                        false,
                    ));
                    continue;
                }
            };
            if planned.plan.base_missing && pr.expect_base {
                reports.push(report(
                    planned.plan,
                    Outcome::Blocked(Block::BaseMissing),
                    false,
                ));
                continue;
            }
            if let Some(b) = planned.plan.blocked.clone() {
                reports.push(report(planned.plan, Outcome::Blocked(b), false));
                continue;
            }
            if gate.stopped() {
                reports.push(report(planned.plan, Outcome::Stopped, false));
                continue;
            }
            match gate.decide(&planned.plan) {
                Decision::Execute => {}
                Decision::Hold(why) => {
                    reports.push(report(planned.plan, Outcome::Held(why), false));
                    continue;
                }
                Decision::Fail(why) => {
                    reports.push(report(
                        planned.plan,
                        Outcome::Blocked(Block::Failed(why)),
                        false,
                    ));
                    continue;
                }
            }
            struct FinishGuard<'a> {
                gate: &'a dyn Gate,
                pair: Option<PairId>,
            }
            impl Drop for FinishGuard<'_> {
                fn drop(&mut self) {
                    self.gate.finish(self.pair);
                }
            }
            let _finish = FinishGuard {
                gate,
                pair: planned.plan.pair,
            };
            let Some(mut batch) = planned.batch.take() else {
                reports.push(report(planned.plan, Outcome::Done, false));
                continue;
            };
            resolve_batch(&mut batch, &KeepSide(run.winner));
            let status = planned.status.clone().expect("created when executing");
            let executor = Executor::new(planned.a.clone(), planned.b.clone(), status);
            let result = executor.execute_batch(batch).await;
            let mut errors: HashMap<String, String> = HashMap::new();
            let mut pair_level: Option<String> = None;
            match result {
                Ok(list) => {
                    for e in list {
                        let text = e.to_string();
                        let text = match std::error::Error::source(&e) {
                            Some(src) => format!("{text} ({src:?})"),
                            None => text,
                        };
                        let text: String = text.chars().take(400).collect();
                        match error_uid(&text) {
                            Some(uid) => {
                                errors.insert(uid.to_owned(), text);
                            }
                            None => pair_level = pair_level.or(Some(text)),
                        }
                    }
                }
                Err(e) => {
                    if stop.load(Ordering::SeqCst) {
                        reports.push(report(planned.plan, Outcome::Stopped, false));
                    } else {
                        reports.push(report(
                            planned.plan,
                            Outcome::Blocked(Block::Failed(format!(
                                "the record of what was already copied: {e}"
                            ))),
                            false,
                        ));
                    }
                    continue;
                }
            }
            // an operation refused by the stop flag did not happen and is no failure
            let stopped_now = stop.load(Ordering::SeqCst);
            let mut done = Vec::new();
            for op in &planned.plan.ops {
                let error = errors.get(&op.uid).cloned();
                if stopped_now && error.as_deref().is_some_and(|t| t.contains(STOPPED_TEXT)) {
                    continue;
                }
                done.push(Done {
                    planned: op.clone(),
                    lost: (op.op == Op::Conflict)
                        .then(|| planned.lost.get(&op.uid).cloned())
                        .flatten(),
                    error,
                });
            }
            let outcome = batch_outcome(stopped_now, pair_level);
            reports.push(PairReport {
                plan: planned.plan,
                outcome,
                done,
                skipped: false,
            });
        }
        // The markers are kept only for a pair that ran through without a single real failure (held server-scheduled
        // events stay quiet until either side changes); any other end forgets them, so the next run looks again.
        for (idx, pr) in run.pairs.iter().enumerate() {
            if skipped[idx] {
                continue;
            }
            let clean = reports.get(idx).is_some_and(|r| {
                matches!(r.outcome, Outcome::Done)
                    && r.done.iter().all(|d| {
                        d.error
                            .as_deref()
                            .is_none_or(crate::mailsafe::is_held_event)
                    })
            });
            match (&seen[idx], clean) {
                (Some(marks), true) => self.write_marks(&pr.pair, marks),
                _ => self.clear_marks(&pr.pair),
            }
        }
        let backoff = sides.tap.busy().map(|retry_after| Backoff { retry_after });
        Ok(Report {
            pairs: reports,
            backoff,
            requests: sides.tap.requests(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pair_level_batch_error_is_not_dropped_when_done_is_non_empty() {
        let out = batch_outcome(false, Some("storage failed without uid".into()));
        assert_eq!(
            out,
            Outcome::Blocked(Block::Failed("storage failed without uid".into()))
        );
        assert_eq!(
            batch_outcome(true, Some("ignored".into())),
            Outcome::Stopped
        );
        assert_eq!(batch_outcome(false, None), Outcome::Done);
    }
}

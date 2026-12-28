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
use futures_util::{FutureExt, StreamExt};
use http_body_util::BodyExt;
use sqlite::{Connection, ConnectionThreadSafe, OpenFlags, State};
use std::panic::AssertUnwindSafe;
use tower_service::Service;
use vstorage::{
    DiscoveryMode,
    base::{Item, ItemHash, Storage},
    caldav::CalDavStorage,
    libdav::{
        CalDavClient, PropertyName,
        caldav::{FindCalendarHomeSet, service_for_url},
        dav::{FindCollections, WebDavClient},
        names,
    },
    property::Property,
    sync::{
        Mode, Side, TwoWaySync,
        conflict::{ConflictInfo, ConflictResolver, resolve_batch},
        declare::{CollectionDescription, OnDelete, OnEmpty, StoragePair, SyncedCollection},
        execute::Executor,
        items::SideState,
        mapping::ResolvedMapping,
        operation::{
            CollectionDecision, ItemOp, PropertyOp, PropertyOpKind, StatusWrite, StorageWrite,
            WriteItem,
        },
        plan::{OperationBatch, Plan},
        status::{ItemPairStatus, StatusDatabase},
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

/// Two-way sync mode that compares content hashes against the status record even after a full listing
/// (for example after an expired sync token), matching token sync's behaviour.
///
/// Also signals completion on drop so a panic inside vstorage's spawned planner task is never mistaken
/// for an empty, clean plan.
struct HashCheckedTwoWay {
    recorded: HashMap<String, ItemHash>,
    raw_a: crate::mailsafe::RawHashes,
    raw_b: crate::mailsafe::RawHashes,
    decided: Arc<AtomicBool>,
    done: Mutex<Option<tokio::sync::oneshot::Sender<bool>>>,
}

impl Drop for HashCheckedTwoWay {
    fn drop(&mut self) {
        if let Ok(mut slot) = self.done.lock()
            && let Some(tx) = slot.take()
        {
            let _ = tx.send(std::thread::panicking());
        }
    }
}

impl Mode for HashCheckedTwoWay {
    fn decide_collection_action(
        &self,
        a_exists: bool,
        b_exists: bool,
        in_status: bool,
    ) -> CollectionDecision {
        self.decided.store(true, Ordering::SeqCst);
        TwoWaySync.decide_collection_action(a_exists, b_exists, in_status)
    }

    fn decide_item_action(
        &self,
        side_a: Option<SideState>,
        side_b: Option<SideState>,
        previous: Option<ItemPairStatus>,
        mapping: &Arc<ResolvedMapping>,
    ) -> Option<ItemOp> {
        let live_a = side_a.as_ref().map(|s| s.state().version.clone());
        let live_b = side_b.as_ref().map(|s| s.state().version.clone());
        let has_prev = previous.is_some();
        let demote = |side: Side, s: SideState| match s {
            SideState::Changed { state, .. }
                if has_prev
                    && self.recorded.get(&state.uid).is_some_and(|rec| {
                        // Match either the rewritten text we hand on now or the raw text as read
                        // (legacy status files written before CLIENT was inserted into folded lines).
                        rec == &state.hash
                            || match side {
                                Side::A => {
                                    self.raw_a.lock().expect("lock").get(&state.version.href)
                                        == Some(rec)
                                }
                                Side::B => {
                                    self.raw_b.lock().expect("lock").get(&state.version.href)
                                        == Some(rec)
                                }
                            }
                    }) =>
            {
                SideState::Unchanged { state }
            }
            other => other,
        };
        let mut op = TwoWaySync.decide_item_action(
            side_a.map(|s| demote(Side::A, s)),
            side_b.map(|s| demote(Side::B, s)),
            previous,
            mapping,
        )?;
        // When the losing side only changed its ETag, `TwoWaySync` targets the stale status ETag.
        // Replace it with the live version just read so the conditional update succeeds.
        if let ItemOp::Write(ref mut w) = op
            && let StorageWrite::Update { ref mut target } = w.storage_write
        {
            let live = match w.target_side {
                Side::A => live_a,
                Side::B => live_b,
            };
            if let Some(v) = live {
                *target = v;
            }
        }
        Some(op)
    }

    fn decide_property_action(
        &self,
        property: Property,
        value_a: Option<String>,
        value_b: Option<String>,
        previous: Option<String>,
    ) -> Option<PropertyOp> {
        TwoWaySync.decide_property_action(property, value_a, value_b, previous)
    }
}

fn copy_status_with_sidecars(src: &std::path::Path, dst: &std::path::Path) -> std::io::Result<()> {
    std::fs::copy(src, dst)?;
    for suffix in ["-journal", "-wal", "-shm"] {
        let mut src_side = src.as_os_str().to_os_string();
        src_side.push(suffix);
        let mut dst_side = dst.as_os_str().to_os_string();
        dst_side.push(suffix);
        match std::fs::copy(src_side, dst_side) {
            Ok(_) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

/// Removes a temporary status copy created during read-only preview migrations.
struct TempStatus(Option<PathBuf>);

impl Drop for TempStatus {
    fn drop(&mut self) {
        if let Some(p) = self.0.take() {
            let _ = std::fs::remove_file(&p);
            for suffix in ["-journal", "-wal", "-shm"] {
                let mut side = p.clone().into_os_string();
                side.push(suffix);
                let _ = std::fs::remove_file(side);
            }
        }
    }
}

struct PreparedStatus {
    path: PathBuf,
    _temp: TempStatus,
    recorded: HashMap<String, ItemHash>,
}

/// Short human-readable summary of a caught panic payload.
fn panic_text(payload: Box<dyn std::any::Any + Send>) -> String {
    if let Some(s) = payload.downcast_ref::<&str>() {
        (*s).to_owned()
    } else if let Some(s) = payload.downcast_ref::<String>() {
        s.clone()
    } else {
        "unexpected panic".to_owned()
    }
}

/// Rewrites an item href's collection prefix when the collection spelling changed.
fn rewrite_item_prefix(href: &str, old_coll: &str, new_coll: &str) -> Option<String> {
    let old_prefix = format!("{}/", old_coll.trim_end_matches('/'));
    let new_prefix = format!("{}/", new_coll.trim_end_matches('/'));
    if old_prefix == new_prefix {
        return None;
    }
    href.strip_prefix(&old_prefix)
        .map(|rest| format!("{new_prefix}{rest}"))
}

// ---- helpers --------------------------------------------------------------------------------------

/// The title of an event: its first SUMMARY (unfolded, unescaped for commas).
pub fn title(item: &Item) -> String {
    let raw = item
        .as_str()
        .replace("\r\n ", "")
        .replace("\r\n\t", "")
        .replace("\n ", "")
        .replace("\n\t", "");
    raw.lines()
        .find_map(|l| {
            let l = l.trim_end_matches('\r');
            let (name, value) = l.split_once(':')?;
            let prop = name.split(';').next().unwrap_or(name);
            prop.eq_ignore_ascii_case("SUMMARY").then(|| {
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

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

/// Whether a path segment may hold this byte as it is (`pchar` of RFC 3986, 3.3). Servers write `@` and the
/// other marks either way for the same calendar; `/`, `?`, `#` and `%` change the address and stay escaped.
fn stands_in_a_segment(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b"-._~!$&'()*+,;=:@".contains(&b)
}

/// A collection address in one spelling: an escaped byte that a path segment may hold as it is gets
/// decoded, every other valid escape stays with uppercase hex digits, and a trailing slash is ignored. Operates on bytes so invalid escapes like `%€` never panic.
pub fn norm_href(h: &str) -> String {
    let b = h.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%'
            && i + 2 < b.len()
            && let (Some(hi), Some(lo)) = (hex_val(b[i + 1]), hex_val(b[i + 2]))
        {
            let v = (hi << 4) | lo;
            if stands_in_a_segment(v) {
                out.push(v);
            } else {
                out.push(b'%');
                out.push(b[i + 1].to_ascii_uppercase());
                out.push(b[i + 2].to_ascii_uppercase());
            }
            i += 3;
        } else {
            out.push(b[i]);
            i += 1;
        }
    }
    if out.last() == Some(&b'/') {
        out.pop();
    }
    // Only ASCII bytes are rewritten or stripped; all other bytes come verbatim from valid UTF-8 `h`.
    String::from_utf8(out).expect("valid utf-8")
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

/// Finds a typed [`crate::mailsafe::RefusedEdit`] anywhere in an error's source chain.
fn find_refused_edit<'a>(
    mut e: &'a (dyn std::error::Error + 'static),
) -> Option<&'a crate::mailsafe::RefusedEdit> {
    loop {
        if let Some(r) = e.downcast_ref::<crate::mailsafe::RefusedEdit>() {
            return Some(r);
        }
        e = e.source()?;
    }
}

/// The uid an execution error names: `... (uid: x1): ...`. Matches known planned UIDs first so UIDs
/// containing `)` are never truncated.
fn error_uid<'a>(text: &'a str, ops: &'a [Planned]) -> Option<&'a str> {
    let mut best: Option<&'a str> = None;
    for op in ops {
        let needle = format!("(uid: {})", op.uid);
        let matches = text.contains(&format!("{needle}: ")) || text.ends_with(&needle);
        if matches && best.is_none_or(|b| op.uid.len() > b.len()) {
            best = Some(op.uid.as_str());
        }
    }
    if best.is_some() {
        return best;
    }
    let i = text.find("(uid: ")? + 6;
    let j = text[i..].find("): ").or_else(|| text[i..].find(')'))? + i;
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
    /// Dropped after `status` so SQLite closes before any preview temp copy and sidecars are deleted.
    _temp: Option<TempStatus>,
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

    /// Inspects a pair's `.status` file before `vstorage` opens it:
    /// * loads recorded item hashes for `HashCheckedTwoWay`;
    /// * carries over changed spellings of the same normalized collection addresses (in place when
    ///   `write` is true, on a temporary copy when `write` is false);
    /// * returns a readable stop reason if the file holds a different mapping or cannot be migrated.
    fn prepare_status(
        &self,
        pair: &PairId,
        ours_href: &str,
        theirs_href: &str,
        write: bool,
    ) -> Result<PreparedStatus, String> {
        let path = self.status_path(pair);
        if !path.exists() {
            return Ok(PreparedStatus {
                path,
                _temp: TempStatus(None),
                recorded: HashMap::new(),
            });
        }
        // Open read-write so SQLite can recover any hot journal or WAL left by a crash.
        // Previews inspect a temporary copy together with its sidecars so the real file is untouched.
        let (work_path, temp) = if write {
            (path, TempStatus(None))
        } else {
            static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
            let n = COUNTER.fetch_add(1, Ordering::Relaxed);
            let copy = self.status_dir.join(format!("{pair}.preview-{n}.status"));
            let temp = TempStatus(Some(copy.clone()));
            copy_status_with_sidecars(&path, &copy).map_err(|e| {
                format!("The saved sync record could not be copied to inspect it safely: {e}.")
            })?;
            (copy, temp)
        };
        let conn = Connection::open_thread_safe_with_flags(
            &work_path,
            OpenFlags::new().with_read_write().with_full_mutex(),
        )
        .map_err(|e| format!("The saved sync record could not be read: {e}."))?;
        let has_table = |conn: &ConnectionThreadSafe, name: &str| -> Result<bool, String> {
            let mut st = conn
                .prepare("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?")
                .map_err(|e| format!("The saved sync record could not be checked: {e}."))?;
            st.bind((1, name))
                .map_err(|e| format!("The saved sync record could not be checked: {e}."))?;
            Ok(st
                .next()
                .map_err(|e| format!("The saved sync record could not be checked: {e}."))?
                == State::Row)
        };
        if !has_table(&conn, "collections")? {
            drop(conn);
            return Ok(PreparedStatus {
                path: work_path,
                _temp: temp,
                recorded: HashMap::new(),
            });
        }
        let mut rows: Vec<(i64, String, String)> = Vec::new();
        {
            let mut st = conn
                .prepare("SELECT uid, href_a, href_b FROM collections")
                .map_err(|e| format!("The saved sync record could not be read: {e}."))?;
            while st
                .next()
                .map_err(|e| format!("The saved sync record could not be read: {e}."))?
                == State::Row
            {
                let uid = st
                    .read::<i64, _>("uid")
                    .map_err(|e| format!("The saved sync record could not be read: {e}."))?;
                let href_a = st
                    .read::<String, _>("href_a")
                    .map_err(|e| format!("The saved sync record could not be read: {e}."))?;
                let href_b = st
                    .read::<String, _>("href_b")
                    .map_err(|e| format!("The saved sync record could not be read: {e}."))?;
                rows.push((uid, href_a, href_b));
            }
        }
        if rows.is_empty() {
            drop(conn);
            return Ok(PreparedStatus {
                path: work_path,
                _temp: temp,
                recorded: HashMap::new(),
            });
        }
        if rows.len() > 1 {
            return Err(
                "The saved sync record holds more than one calendar mapping and cannot be carried over automatically."
                    .into(),
            );
        }
        let (mapping_uid, old_a, old_b) = rows.remove(0);
        if norm_href(&old_a) != norm_href(ours_href) || norm_href(&old_b) != norm_href(theirs_href)
        {
            return Err(format!(
                "The saved sync record points to different calendars ({old_a} and {old_b}) instead of ({ours_href} and {theirs_href})."
            ));
        }

        let mut recorded = HashMap::new();
        let has_items = has_table(&conn, "items")?;
        if has_items {
            let mut st = conn
                .prepare("SELECT ident, hash FROM items WHERE mapping_uid = ?")
                .map_err(|e| format!("The saved sync record could not be read: {e}."))?;
            st.bind((1, mapping_uid))
                .map_err(|e| format!("The saved sync record could not be read: {e}."))?;
            while st
                .next()
                .map_err(|e| format!("The saved sync record could not be read: {e}."))?
                == State::Row
            {
                let ident = st
                    .read::<String, _>("ident")
                    .map_err(|e| format!("The saved sync record could not be read: {e}."))?;
                let hash_str = st
                    .read::<String, _>("hash")
                    .map_err(|e| format!("The saved sync record could not be read: {e}."))?;
                if let Ok(hash) = hash_str.parse::<ItemHash>() {
                    recorded.insert(ident, hash);
                }
            }
        }

        if old_a == ours_href && old_b == theirs_href {
            drop(conn);
            return Ok(PreparedStatus {
                path: work_path,
                _temp: temp,
                recorded,
            });
        }

        // Same normalized calendars, different spelling: carry over directly on the already-open writable connection.
        conn.execute("BEGIN IMMEDIATE").map_err(|e| {
            format!("The saved sync record could not be updated for the new address spelling: {e}.")
        })?;
        let migrate = (|| -> Result<(), sqlite::Error> {
            {
                let mut st =
                    conn.prepare("UPDATE collections SET href_a = ?, href_b = ? WHERE uid = ?")?;
                st.bind((1, ours_href))?;
                st.bind((2, theirs_href))?;
                st.bind((3, mapping_uid))?;
                st.next()?;
            }
            if has_items {
                let mut updates: Vec<(String, String, String)> = Vec::new();
                {
                    let mut st = conn
                        .prepare("SELECT ident, href_a, href_b FROM items WHERE mapping_uid = ?")?;
                    st.bind((1, mapping_uid))?;
                    while st.next()? == State::Row {
                        let ident = st.read::<String, _>("ident")?;
                        let ha = st.read::<String, _>("href_a")?;
                        let hb = st.read::<String, _>("href_b")?;
                        let new_ha = rewrite_item_prefix(&ha, &old_a, ours_href);
                        let new_hb = rewrite_item_prefix(&hb, &old_b, theirs_href);
                        if new_ha.is_some() || new_hb.is_some() {
                            updates.push((ident, new_ha.unwrap_or(ha), new_hb.unwrap_or(hb)));
                        }
                    }
                }
                for (ident, ha, hb) in updates {
                    let mut st = conn.prepare(
                        "UPDATE items SET href_a = ?, href_b = ? WHERE ident = ? AND mapping_uid = ?",
                    )?;
                    st.bind((1, ha.as_str()))?;
                    st.bind((2, hb.as_str()))?;
                    st.bind((3, ident.as_str()))?;
                    st.bind((4, mapping_uid))?;
                    st.next()?;
                }
            }
            Ok(())
        })();
        match migrate {
            Ok(()) => {
                conn.execute("COMMIT").map_err(|e| {
                    let _ = conn.execute("ROLLBACK");
                    format!(
                        "The saved sync record could not be updated for the new address spelling: {e}."
                    )
                })?;
            }
            Err(e) => {
                let _ = conn.execute("ROLLBACK");
                return Err(format!(
                    "The saved sync record could not be updated for the new address spelling: {e}."
                ));
            }
        }
        drop(conn);
        Ok(PreparedStatus {
            path: work_path,
            _temp: temp,
            recorded,
        })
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
    #[allow(clippy::too_many_arguments)]
    fn storage_pair(
        a: Arc<dyn Storage>,
        b: Arc<dyn Storage>,
        pair: &PairRun,
        ours_href: &str,
        theirs_href: &str,
        allow_empty: bool,
        recorded: HashMap<String, ItemHash>,
        raw_a: crate::mailsafe::RawHashes,
        raw_b: crate::mailsafe::RawHashes,
    ) -> (
        StoragePair,
        tokio::sync::oneshot::Receiver<bool>,
        Arc<AtomicBool>,
    ) {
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
        let (done_tx, done_rx) = tokio::sync::oneshot::channel();
        let decided = Arc::new(AtomicBool::new(false));
        let sp = StoragePair::new(a, b)
            .with_mode(Arc::new(HashCheckedTwoWay {
                recorded,
                raw_a,
                raw_b,
                decided: decided.clone(),
                done: Mutex::new(Some(done_tx)),
            }))
            .on_empty(on_empty)
            .on_delete(OnDelete::Skip)
            .sync_properties(false)
            .with_mapping(mapping);
        (sp, done_rx, decided)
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
                _temp: None,
            });
        }
        let prepared = match self.prepare_status(&pr.pair, ours_href, theirs_href, create) {
            Ok(p) => p,
            Err(why) => {
                let a = Mailsafe::pinned(sides.raw_a.clone(), ours_href, sides.tap.clone(), true);
                let b =
                    Mailsafe::pinned(sides.raw_b.clone(), theirs_href, sides.tap.clone(), false);
                return Ok(Planned1 {
                    a,
                    b,
                    plan: PairPlan {
                        pair: Some(pr.pair),
                        blocked: Some(Block::Stopped(why)),
                        ..PairPlan::default()
                    },
                    batch: None,
                    lost: HashMap::new(),
                    status: None,
                    _temp: None,
                });
            }
        };
        let status = if create {
            Some(Arc::new(
                StatusDatabase::open_or_create(&prepared.path).map_err(|e| {
                    EngineError::other(format!("the record of what was already copied: {e}"))
                })?,
            ))
        } else {
            StatusDatabase::open(&prepared.path)
                .map_err(|e| {
                    EngineError::other(format!("the record of what was already copied: {e}"))
                })?
                .map(Arc::new)
        };
        // each side knows only this pair's calendar when the library asks it to discover (see `Mailsafe`)
        let raw_a = crate::mailsafe::RawHashes::default();
        let raw_b = crate::mailsafe::RawHashes::default();
        let a = Mailsafe::pinned_tracked(
            sides.raw_a.clone(),
            ours_href,
            sides.tap.clone(),
            true,
            raw_a.clone(),
        );
        let b = Mailsafe::pinned_tracked(
            sides.raw_b.clone(),
            theirs_href,
            sides.tap.clone(),
            false,
            raw_b.clone(),
        );
        let (pair, plan_done, plan_decided) = Self::storage_pair(
            a.clone(),
            b.clone(),
            pr,
            ours_href,
            theirs_href,
            allow_empty,
            prepared.recorded,
            raw_a,
            raw_b,
        );
        let errors_before = sides.tap.listing_errors_len();
        // Move `pair` by value so `HashCheckedTwoWay` drops as soon as vstorage's spawned task exits.
        let mut stream = Plan::new(pair, status.clone())
            .await
            .map_err(|e| err("planning", &e, &sides.tap))?;
        let mut batches = Vec::new();
        while let Some(next) = stream.next().await {
            batches.push(next.map_err(|e| err("planning", &e, &sides.tap))?);
        }
        // `Plan::new` spawns a background task on an mpsc channel; a panic there drops the sender
        // and closes the stream without an error. Wait for `HashCheckedTwoWay::drop` to confirm
        // the task finished cleanly and evaluated the collection before treating the plan as done.
        if plan_done.await.unwrap_or(true) || !plan_decided.load(Ordering::SeqCst) {
            return Err(EngineError::other(
                "planning: internal error (planner task ended unexpectedly)",
            ));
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
            let mut stale = false;
            for batch in batches {
                if batch.stale_uids() > 0 {
                    // A mapping dropped from a run would either flush the pair's rows or panic inside vstorage.
                    stale = true;
                    continue;
                }
                for op in batch.items() {
                    self.describe(op, sides, pr, winner, &mut plan, &mut lost)
                        .await;
                }
                kept = Some(batch);
            }
            if stale {
                plan.ops.clear();
                plan.blocked = Some(Block::Stopped(
                    "The saved sync record does not match this calendar's address; stop and check it before switching on again."
                        .into(),
                ));
                kept = None;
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
            _temp: Some(prepared._temp),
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
                    let items = match sides.b.get_all_items(&found_theirs.href).await {
                        Ok(items) => items,
                        Err(e) => {
                            let ee = err("reading the calendar of theirs", &e, &sides.tap);
                            if ee.fault.refused() {
                                return Err(ee);
                            }
                            plans.push(PairPlan {
                                pair: Some(pr.pair),
                                blocked: Some(Block::Failed(ee.message)),
                                ..PairPlan::default()
                            });
                            continue;
                        }
                    };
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

    fn save_marks(&self, pair: &PairId, marks: &(String, String)) {
        self.write_marks(pair, marks);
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
                    marks: None,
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
        self.execute_with_sides(run, gate, sides).await
    }
}

impl VEngine {
    async fn execute_with_sides(
        &self,
        run: &Run,
        gate: &dyn Gate,
        sides: Sides,
    ) -> Result<Report, EngineError> {
        let stop = sides.stop.clone();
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
                    marks: None,
                })
                .collect(),
            backoff: None,
            requests: 0,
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
                marks: None,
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
            let pair_res = AssertUnwindSafe(async {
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
                        return Ok(report(blank.clone(), Outcome::Stopped, false));
                    }
                    Err(e) if e.fault.refused() => return Err(e),
                    Err(e) => {
                        return Ok(report(
                            blank.clone(),
                            Outcome::Blocked(Block::Failed(e.message)),
                            false,
                        ));
                    }
                };
                if planned.plan.base_missing && pr.expect_base {
                    return Ok(report(
                        planned.plan,
                        Outcome::Blocked(Block::BaseMissing),
                        false,
                    ));
                }
                if let Some(b) = planned.plan.blocked.clone() {
                    return Ok(report(planned.plan, Outcome::Blocked(b), false));
                }
                if gate.stopped() {
                    return Ok(report(planned.plan, Outcome::Stopped, false));
                }
                match gate.decide(&planned.plan) {
                    Decision::Execute => {}
                    Decision::Hold(why) => {
                        return Ok(report(planned.plan, Outcome::Held(why), false));
                    }
                    Decision::Fail(why) => {
                        return Ok(report(
                            planned.plan,
                            Outcome::Blocked(Block::Failed(why)),
                            false,
                        ));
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
                    return Ok(report(planned.plan, Outcome::Done, false));
                };
                resolve_batch(&mut batch, &KeepSide(run.winner));
                let status = planned.status.clone().expect("created when executing");
                let executor = Executor::new(planned.a.clone(), planned.b.clone(), status);
                let result = executor.execute_batch(batch).await;
                let mut errors: HashMap<String, (String, bool)> = HashMap::new();
                let mut pair_level: Option<String> = None;
                match result {
                    Ok(list) => {
                        for e in list {
                            if let Some(refused) = find_refused_edit(&e) {
                                errors.insert(
                                    refused.uid.clone(),
                                    (refused.message.to_owned(), true),
                                );
                                continue;
                            }
                            let text = e.to_string();
                            let text = match std::error::Error::source(&e) {
                                Some(src) => format!("{text} ({src:?})"),
                                None => text,
                            };
                            let text: String = text.chars().take(400).collect();
                            match error_uid(&text, &planned.plan.ops) {
                                Some(uid) => {
                                    errors.insert(uid.to_owned(), (text, false));
                                }
                                None => pair_level = pair_level.or(Some(text)),
                            }
                        }
                    }
                    Err(e) => {
                        if stop.load(Ordering::SeqCst) {
                            return Ok(report(planned.plan, Outcome::Stopped, false));
                        }
                        return Ok(report(
                            planned.plan,
                            Outcome::Blocked(Block::Failed(format!(
                                "the record of what was already copied: {e}"
                            ))),
                            false,
                        ));
                    }
                }
                // an operation refused by the stop flag did not happen and is no failure
                let stopped_now = stop.load(Ordering::SeqCst);
                let mut done = Vec::new();
                for op in &planned.plan.ops {
                    let (error, held) = match errors.get(&op.uid) {
                        Some((msg, held)) => (Some(msg.clone()), *held),
                        None => (None, false),
                    };
                    if stopped_now && error.as_deref().is_some_and(|t| t.contains(STOPPED_TEXT)) {
                        continue;
                    }
                    done.push(Done {
                        planned: op.clone(),
                        lost: (op.op == Op::Conflict)
                            .then(|| planned.lost.get(&op.uid).cloned())
                            .flatten(),
                        error,
                        held,
                    });
                }
                let outcome = batch_outcome(stopped_now, pair_level);
                Ok(PairReport {
                    plan: planned.plan,
                    outcome,
                    done,
                    skipped: false,
                    marks: None,
                })
            })
            .catch_unwind()
            .await;

            match pair_res {
                Ok(Ok(pr_report)) => reports.push(pr_report),
                Ok(Err(e)) => return Err(e),
                Err(payload) => {
                    let msg = panic_text(payload);
                    log::error!("pair {} panicked: {msg}", pr.pair);
                    reports.push(report(
                        blank,
                        Outcome::Blocked(Block::Failed(format!("internal error: {msg}"))),
                        false,
                    ));
                }
            }
        }
        // The markers are kept only for a pair that ran through without a single real failure (held server-scheduled
        // events stay quiet until either side changes); any other end forgets them, so the next run looks again.
        // When the caller defers marks, newly observed clean markers are returned for the caller to save AFTER it
        // writes the pair's activity record.
        let defer = gate.defers_marks();
        for (idx, pr) in run.pairs.iter().enumerate() {
            if skipped[idx] {
                continue;
            }
            let clean = reports.get(idx).is_some_and(|r| {
                matches!(r.outcome, Outcome::Done)
                    && r.done.iter().all(|d| d.error.is_none() || d.held)
            });
            match (&seen[idx], clean) {
                (Some(marks), true) if defer => {
                    self.clear_marks(&pr.pair);
                    if let Some(r) = reports.get_mut(idx) {
                        r.marks = Some(marks.clone());
                    }
                }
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

    #[tokio::test]
    async fn a_panic_in_vstorage_plan_task_is_reported_as_failed_and_saves_no_markers() {
        use async_trait::async_trait;
        use axum::{Router, http::StatusCode, routing::any};
        use vstorage::{
            CollectionId, ErrorKind, Etag, Href, ItemKind,
            base::{
                Collection, CollectionChanges, CreateItemOptions, FetchedItem, FetchedProperty,
                ItemVersion,
            },
            disco::{DiscoveredCollection, Discovery},
            watch::StorageMonitor,
        };

        struct PanickingStorage;

        #[async_trait]
        impl Storage for PanickingStorage {
            fn item_kind(&self) -> ItemKind {
                ItemKind::Calendar
            }
            async fn check(&self) -> vstorage::Result<()> {
                Ok(())
            }
            async fn discover_collections(&self) -> vstorage::Result<Discovery> {
                let id: CollectionId = "pair".parse().expect("id");
                Discovery::try_from(vec![DiscoveredCollection::new(
                    "/dav/cal/o1/".to_owned(),
                    id,
                    Vec::new(),
                )])
                .map_err(|e| ErrorKind::InvalidData.error(e))
            }
            async fn create_collection(&self, _href: &str) -> vstorage::Result<Collection> {
                panic!("unexpected create_collection");
            }
            async fn delete_collection(&self, _: &str) -> vstorage::Result<()> {
                Ok(())
            }
            async fn list_properties(&self, _: &str) -> vstorage::Result<Vec<FetchedProperty>> {
                Ok(Vec::new())
            }
            async fn get_property(&self, _: &str, _: Property) -> vstorage::Result<Option<String>> {
                Ok(None)
            }
            async fn set_property(&self, _: &str, _: Property, _: &str) -> vstorage::Result<()> {
                Ok(())
            }
            async fn unset_property(&self, _: &str, _: Property) -> vstorage::Result<()> {
                Ok(())
            }
            async fn list_items(&self, _: &str) -> vstorage::Result<Vec<ItemVersion>> {
                panic!("boom inside vstorage planner task");
            }
            async fn changed_since(
                &self,
                _: &str,
                _: Option<&str>,
            ) -> vstorage::Result<CollectionChanges> {
                Err(ErrorKind::Unsupported.into())
            }
            async fn get_item(&self, _: &str) -> vstorage::Result<(Item, Etag)> {
                panic!("boom inside vstorage planner task");
            }
            async fn get_many_items(&self, _: Vec<Href>) -> vstorage::Result<Vec<FetchedItem>> {
                panic!("boom inside vstorage planner task");
            }
            async fn get_all_items(&self, _: &str) -> vstorage::Result<Vec<FetchedItem>> {
                panic!("boom inside vstorage planner task");
            }
            async fn create_item(
                &self,
                _: &str,
                _: &Item,
                _: CreateItemOptions,
            ) -> vstorage::Result<ItemVersion> {
                panic!("unexpected create_item");
            }
            async fn update_item(&self, _: &str, _: &Etag, _: &Item) -> vstorage::Result<Etag> {
                panic!("unexpected update_item");
            }
            async fn delete_item(&self, _: &str, _: &Etag) -> vstorage::Result<()> {
                panic!("unexpected delete_item");
            }
            fn href_for_collection_id(&self, id: &CollectionId) -> vstorage::Result<Href> {
                Ok(format!("/dav/cal/{id}/"))
            }
            async fn monitor(&self) -> vstorage::Result<Box<dyn StorageMonitor>> {
                Err(ErrorKind::Unsupported.into())
            }
        }

        struct OpenGate(Arc<AtomicBool>);
        impl Gate for OpenGate {
            fn stopped(&self) -> bool {
                self.0.load(Ordering::SeqCst)
            }
            fn stop_flag(&self) -> Arc<AtomicBool> {
                self.0.clone()
            }
            fn decide(&self, _: &PairPlan) -> Decision {
                Decision::Execute
            }
        }

        async fn serve_listing(cal_href: &'static str) -> String {
            let app = Router::new().route(
                "/dav/cal/",
                any(move || async move {
                    let body = format!(
                        "<?xml version=\"1.0\"?><D:multistatus xmlns:D=\"DAV:\" xmlns:C=\"urn:ietf:params:xml:ns:caldav\" xmlns:CS=\"http://calendarserver.org/ns/\">\
                         <D:response><D:href>{cal_href}</D:href><D:propstat><D:prop>\
                         <D:resourcetype><D:collection/><C:calendar/></D:resourcetype>\
                         <D:displayname>Cal</D:displayname><CS:getctag>ctag-1</CS:getctag>\
                         </D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>\
                         </D:multistatus>"
                    );
                    (
                        StatusCode::MULTI_STATUS,
                        [(http::header::CONTENT_TYPE, "application/xml; charset=utf-8")],
                        body,
                    )
                }),
            );
            let l = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind");
            let addr = l.local_addr().expect("addr");
            tokio::spawn(async move { axum::serve(l, app).await });
            format!("http://{addr}/dav/cal/")
        }

        let ours_url = serve_listing("/dav/cal/o1/").await;
        let theirs_url = serve_listing("/dav/cal/t1/").await;
        let access = |url: String| Access {
            url,
            start: Start::Home,
            user: "u".into(),
            secret: crate::engine::Secret::new("p"),
            bearer: None,
        };
        let ours_access = access(ours_url.clone());
        let theirs_access = access(theirs_url.clone());
        let raw_a: Arc<dyn Storage> = Arc::new(PanickingStorage);
        let raw_b: Arc<dyn Storage> = Arc::new(PanickingStorage);
        let tap = Arc::new(Tap::default());
        let stop = Arc::new(AtomicBool::new(false));
        let sides = Sides {
            a: Mailsafe::wrap(raw_a.clone(), tap.clone(), true),
            b: Mailsafe::wrap(raw_b.clone(), tap.clone(), false),
            raw_a,
            raw_b,
            whence_a: Whence {
                access: ours_access.clone(),
                base: ours_url.parse().expect("uri"),
                homes: vec![ours_url.parse().expect("uri")],
            },
            whence_b: Whence {
                access: theirs_access.clone(),
                base: theirs_url.parse().expect("uri"),
                homes: vec![theirs_url.parse().expect("uri")],
            },
            stop: stop.clone(),
            tap,
        };

        let dir = tempfile::tempdir().expect("status dir");
        let engine = VEngine::new(dir.path());
        let pair = PairId::mint().expect("pair id");
        let run = Run {
            connection: cal::id::ConnectionId::mint().expect("conn id"),
            endpoints: Endpoints {
                ours: ours_access,
                theirs: theirs_access,
            },
            pairs: vec![PairRun {
                pair,
                ours_href: "/dav/cal/o1/".into(),
                ours_name: "o1".into(),
                theirs_href: "/dav/cal/t1/".into(),
                expect_base: false,
            }],
            winner: Winner::Ours,
            allow_empty: false,
            limit: None,
        };
        let gate = OpenGate(stop);
        let r = engine
            .execute_with_sides(&run, &gate, sides)
            .await
            .expect("execute returns report");
        assert!(
            matches!(r.pairs[0].outcome, Outcome::Blocked(Block::Failed(_))),
            "expected Failed when vstorage planner task panics, got {:?}",
            r.pairs[0].outcome
        );
        assert!(
            !dir.path().join(format!("{pair}.marks")).exists(),
            "markers must not be saved when vstorage planner task panics"
        );
    }
}

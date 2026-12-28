//! Listing and running pairs against a server that holds two calendars with the same LAST path segment (the
//! calendars of two accounts under one home: a calendar shared from a second account). The library names a
//! collection by the last segment of its address and refuses two that clash (`DuplicateIds`); calg keys calendars
//! by their whole address, so discovery must list both and a pair on one of them must run without touching the
//! other. A small in-memory CalDAV server stands in for the home; it needs no database and no network.

use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, atomic::AtomicBool},
};

use axum::{
    Router,
    body::Bytes,
    extract::State,
    http::{HeaderMap, Method, StatusCode, Uri, header},
    response::{IntoResponse, Response},
    routing::any,
};
use cal::id::{ConnectionId, PairId};
use cal::slots::g::{Flow, Op};
use calg::engine::{
    Access, Decision, Endpoints, Engine, Gate, Outcome, PairPlan, PairRun, Run, Secret, Start,
    Winner,
};
use calg::vengine::{VEngine, norm_href};

// ---- the fake server ------------------------------------------------------------------------------------

#[derive(Default)]
struct Cal {
    name: String,
    /// file name (`x.ics`) to (etag, text)
    items: BTreeMap<String, (String, String)>,
}

#[derive(Default)]
struct Store {
    /// the address of a calendar as the server lists it (with its own spelling of the escapes) to the calendar
    cals: Vec<(String, Cal)>,
    etags: u64,
    /// every request: "METHOD path"
    log: Vec<String>,
    /// a server without the well-known address (404), such as one whose address is its home
    no_wellknown: bool,
    /// a server that answers the well-known address with 400 and no `Location` (iCloud), and a Depth 1 PROPFIND on
    /// `/` with 400; its calendar home set is an ABSOLUTE address
    icloud_like: bool,
    /// a server that refuses the login at the very first request, the well-known address
    refuses_login: bool,
    /// the well-known address answers with this redirect (status, `Location`) instead of the default 301 to `/dav/`
    redirect: Option<(u16, String)>,
    /// the principal is found only under this path (a context path the well-known address leads to)
    context: Option<String>,
    /// a server without principals (Radicale-style): the address is the home itself
    no_principal: bool,
    /// the calendar home (default `HOME`)
    home: String,
    /// the server answers `DAV:sync-collection` (RFC 6578) and keeps the changes behind its tokens
    sync_collection: bool,
    /// tokens of an older revision are refused (`DAV:valid-sync-token`)
    expired_before: u64,
    /// a revision counter and every change under it: (revision, calendar address, file, deleted)
    rev: u64,
    changes: Vec<(u64, String, String, bool)>,
    /// the kind of every read: "LIST path" (Depth 1), "SYNC path" (sync-collection), "MULTIGET path"
    reads: Vec<String>,
    /// the authority of an absolute calendar home set (default: the host the request came to)
    home_host: Option<String>,
    /// the home listing carries `CS:getctag` of every calendar (it changes with the calendar's contents)
    ctag: bool,
    /// the home listing carries `D:sync-token` of every calendar
    token: bool,
    /// an entry of a calendar listing returned with this error status instead of its properties
    fail_list_entry: Option<(String, u16)>,
    /// a calendar listing (Depth 1 PROPFIND) fails with HTTP 500
    fail_propfind_cal: bool,
    /// report deleted items in sync-collection via `<D:propstat><D:status>HTTP/1.1 404</D:status></D:propstat>`
    sync_404_propstat: bool,
    /// include an absolute `<D:href>` for the collection itself with 404 getetag propstat in Depth 1 PROPFIND
    propfind_self_404_abs: bool,
    /// for this filename in Depth 1 PROPFIND, emit 404 `getcontenttype` propstat BEFORE 200 `getetag` propstat
    propfind_404_ct_before_200_etag: Option<String>,
    /// for this filename in Depth 1 PROPFIND, emit 200 `getcontenttype` propstat BEFORE 404 `getetag` propstat
    propfind_200_ct_before_404_etag: Option<String>,
    /// emit a 403 `getcontenttype` propstat for the collection itself in Depth 1 PROPFIND
    propfind_self_403_opt: bool,
    /// fail Depth 1 PROPFIND on these calendar hrefs with HTTP 500
    fail_propfind_cals: Vec<String>,
    /// fail Depth 1 PROPFIND on these calendar hrefs with HTTP 401
    unauth_propfind_cals: Vec<String>,
}

struct Fake {
    base: String,
    state: Arc<Mutex<Store>>,
}

impl Fake {
    /// Requests whose path lies under `cal` (a calendar's address).
    fn touched(&self, cal: &str) -> Vec<String> {
        let want = norm_href(cal);
        self.state
            .lock()
            .expect("lock")
            .log
            .iter()
            .filter(|l| {
                let p = norm_href(l.split_once(' ').map_or("", |(_, p)| p));
                p == want || p.starts_with(&format!("{want}/"))
            })
            .cloned()
            .collect()
    }
    fn events(&self, cal: &str) -> Vec<String> {
        let want = norm_href(cal);
        let st = self.state.lock().expect("lock");
        st.cals
            .iter()
            .find(|(h, _)| norm_href(h) == want)
            .map(|(_, c)| c.items.keys().cloned().collect())
            .unwrap_or_default()
    }
    fn put(&self, cal: &str, file: &str, text: &str) {
        let want = norm_href(cal);
        let mut st = self.state.lock().expect("lock");
        st.etags += 1;
        let etag = format!("\"e{}\"", st.etags);
        let c = &mut st
            .cals
            .iter_mut()
            .find(|(h, _)| norm_href(h) == want)
            .expect("the calendar")
            .1;
        c.items.insert(file.to_owned(), (etag, text.to_owned()));
        let href = st
            .cals
            .iter()
            .find(|(h, _)| norm_href(h) == want)
            .map(|(h, _)| h.clone())
            .expect("the calendar");
        st.rev += 1;
        let rev = st.rev;
        st.changes.push((rev, href, file.to_owned(), false));
    }
    fn remove(&self, cal: &str, file: &str) {
        let want = norm_href(cal);
        let mut st = self.state.lock().expect("lock");
        let href = st
            .cals
            .iter()
            .find(|(h, _)| norm_href(h) == want)
            .map(|(h, _)| h.clone())
            .expect("the calendar");
        st.cals
            .iter_mut()
            .find(|(h, _)| norm_href(h) == want)
            .expect("the calendar")
            .1
            .items
            .remove(file);
        st.rev += 1;
        let rev = st.rev;
        st.changes.push((rev, href, file.to_owned(), true));
    }
    /// The reads of one kind in the log (`LIST`, `SYNC`, `MULTIGET`), under the calendar `cal`.
    fn reads(&self, kind: &str, cal: &str) -> usize {
        let want = norm_href(cal);
        self.state
            .lock()
            .expect("lock")
            .reads
            .iter()
            .filter_map(|l| l.strip_prefix(&format!("{kind} ")))
            .filter(|p| norm_href(p) == want)
            .count()
    }
    fn clear_log(&self) {
        let mut st = self.state.lock().expect("lock");
        st.log.clear();
        st.reads.clear();
    }
    fn access(&self, start: Start, path: &str) -> Access {
        Access {
            url: format!("{}{path}", self.base),
            start,
            user: "u".into(),
            secret: Secret::new("p"),
            bearer: None,
        }
    }
}

fn multistatus(responses: &str) -> Response {
    (
        StatusCode::MULTI_STATUS,
        [(header::CONTENT_TYPE, "application/xml; charset=utf-8")],
        format!(
            "<?xml version=\"1.0\" encoding=\"utf-8\"?><D:multistatus xmlns:D=\"DAV:\" xmlns:C=\"urn:ietf:params:xml:ns:caldav\">{responses}</D:multistatus>"
        ),
    )
        .into_response()
}

/// The `<D:href>` values of a request body.
fn hrefs(body: &str) -> Vec<String> {
    body.split("<D:href>")
        .skip(1)
        .filter_map(|r| r.split_once("</D:href>").map(|(h, _)| h.to_owned()))
        .collect()
}

const HOME: &str = "/dav/cal/";
const PRINCIPAL: &str = "/principals/u/";

fn home_path(st: &Store) -> String {
    if st.home.is_empty() {
        HOME.to_owned()
    } else {
        st.home.clone()
    }
}

async fn handle(
    State(state): State<Arc<Mutex<Store>>>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let path = uri.path().to_owned();
    let body = String::from_utf8_lossy(&body).into_owned();
    let mut st = state.lock().expect("lock");
    st.log.push(format!("{method} {path}"));
    let norm = norm_href(&path);
    let depth = headers
        .get("depth")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("0")
        .to_owned();
    if method == Method::OPTIONS {
        let dav = if st.sync_collection {
            "1, 2, calendar-access, sync-collection"
        } else {
            "1, 2, calendar-access"
        };
        return ([("DAV", dav)], "").into_response();
    }
    // what kind of read this is, for the tests that count them
    if body.contains("sync-collection") {
        st.reads.push(format!("SYNC {path}"));
    } else if method.as_str() == "PROPFIND" && depth == "1" {
        st.reads.push(format!("LIST {path}"));
    } else if method.as_str() == "REPORT" {
        st.reads.push(format!("MULTIGET {path}"));
    }
    // the provider's way in: the well-known address, the principal and its home set
    if method == Method::GET && path == "/.well-known/caldav" {
        if st.refuses_login {
            return StatusCode::UNAUTHORIZED.into_response();
        }
        if st.no_wellknown {
            return StatusCode::NOT_FOUND.into_response();
        }
        if st.icloud_like {
            return StatusCode::BAD_REQUEST.into_response();
        }
        if let Some((code, to)) = &st.redirect {
            return (
                StatusCode::from_u16(*code).expect("a status"),
                [(header::LOCATION, to.clone())],
                "",
            )
                .into_response();
        }
        return (
            StatusCode::MOVED_PERMANENTLY,
            [(header::LOCATION, "/dav/")],
            "",
        )
            .into_response();
    }
    if method.as_str() == "PROPFIND" && body.contains("current-user-principal") {
        let outside = st.context.as_ref().is_some_and(|c| !path.starts_with(c));
        if st.no_principal || outside {
            return StatusCode::NOT_FOUND.into_response();
        }
        return multistatus(&format!(
            "<D:response><D:href>{path}</D:href><D:propstat><D:prop><D:current-user-principal><D:href>{PRINCIPAL}</D:href></D:current-user-principal></D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>"
        ));
    }
    if method.as_str() == "PROPFIND" && body.contains("calendar-home-set") {
        // iCloud names the home by an absolute address on a partition host
        let home = if st.icloud_like {
            let host = st.home_host.clone().unwrap_or_else(|| {
                headers
                    .get(header::HOST)
                    .and_then(|h| h.to_str().ok())
                    .unwrap_or("127.0.0.1")
                    .to_owned()
            });
            format!("http://{host}{}", home_path(&st))
        } else {
            home_path(&st)
        };
        return multistatus(&format!(
            "<D:response><D:href>{path}</D:href><D:propstat><D:prop><C:calendar-home-set><D:href>{home}</D:href></C:calendar-home-set></D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>"
        ));
    }
    // iCloud: the root is no calendar home; listing calendars there is a 400
    if st.icloud_like && method.as_str() == "PROPFIND" && path == "/" {
        return StatusCode::BAD_REQUEST.into_response();
    }
    // the home: its calendars
    if method.as_str() == "PROPFIND" && norm == norm_href(&home_path(&st)) {
        let mut r = String::new();
        for (href, cal) in &st.cals {
            // a change marker is the number of changes the calendar has seen
            let h_norm = norm_href(href);
            let n = st
                .changes
                .iter()
                .filter(|(_, h, _, _)| norm_href(h) == h_norm)
                .count();
            let mut marks = String::new();
            if st.ctag {
                marks.push_str(&format!(
                    "<CS:getctag xmlns:CS=\"http://calendarserver.org/ns/\">ctag-{n}</CS:getctag>"
                ));
            }
            if st.token {
                marks.push_str(&format!("<D:sync-token>data:,{n}</D:sync-token>"));
            }
            r.push_str(&format!(
                "<D:response><D:href>{href}</D:href><D:propstat><D:prop><D:resourcetype><D:collection/><C:calendar/></D:resourcetype><D:getetag>\"c\"</D:getetag><D:displayname>{}</D:displayname>{marks}</D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>",
                cal.name
            ));
        }
        return multistatus(&r);
    }
    // a calendar or an item of it
    let found = st.cals.iter().position(|(h, _)| {
        let h = norm_href(h);
        norm == h || norm.starts_with(&format!("{h}/"))
    });
    let Some(i) = found else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let cal_href = st.cals[i].0.clone();
    let cal_prefix = if cal_href.ends_with('/') {
        cal_href.clone()
    } else {
        format!("{cal_href}/")
    };
    let file = norm
        .strip_prefix(&norm_href(&cal_href))
        .map(|f| f.trim_start_matches('/').to_owned())
        .unwrap_or_default();
    match method.as_str() {
        "PROPFIND" if file.is_empty() && depth == "0" => multistatus(&format!(
            "<D:response><D:href>{cal_href}</D:href><D:propstat><D:prop><C:supported-calendar-component-set><C:comp name=\"VEVENT\"/></C:supported-calendar-component-set></D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>"
        )),
        "PROPFIND" if file.is_empty() => {
            if st.unauth_propfind_cals.iter().any(|h| norm_href(h) == norm) {
                return StatusCode::UNAUTHORIZED.into_response();
            }
            if st.fail_propfind_cal || st.fail_propfind_cals.iter().any(|h| norm_href(h) == norm) {
                return StatusCode::INTERNAL_SERVER_ERROR.into_response();
            }
            let mut r = String::new();
            if st.propfind_self_404_abs {
                let host = headers
                    .get(header::HOST)
                    .and_then(|h| h.to_str().ok())
                    .unwrap_or("127.0.0.1");
                r.push_str(&format!(
                    "<D:response><D:href>http://{host}{cal_href}</D:href><D:propstat><D:prop><D:getetag/></D:prop><D:status>HTTP/1.1 404 Not Found</D:status></D:propstat></D:response>"
                ));
            }
            if st.propfind_self_403_opt {
                r.push_str(&format!(
                    "<D:response><D:href>{cal_href}</D:href><D:propstat><D:prop><D:resourcetype><D:collection/><C:calendar/></D:resourcetype></D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat><D:propstat><D:prop><D:getcontenttype/></D:prop><D:status>HTTP/1.1 403 Forbidden</D:status></D:propstat></D:response>"
                ));
            }
            for (name, (etag, _)) in &st.cals[i].1.items {
                if let Some((bad, code)) = &st.fail_list_entry
                    && bad == name
                {
                    let reason = StatusCode::from_u16(*code)
                        .ok()
                        .and_then(|s| s.canonical_reason())
                        .unwrap_or("Error");
                    r.push_str(&format!(
                        "<D:response><D:href>{cal_prefix}{name}</D:href><D:status>HTTP/1.1 {code} {reason}</D:status></D:response>"
                    ));
                    continue;
                }
                if st.propfind_404_ct_before_200_etag.as_deref() == Some(name.as_str()) {
                    r.push_str(&format!(
                        "<D:response><D:href>{cal_prefix}{name}</D:href><D:propstat><D:prop><D:getcontenttype/></D:prop><D:status>HTTP/1.1 404 Not Found</D:status></D:propstat><D:propstat><D:prop><D:getetag>{etag}</D:getetag><D:resourcetype/></D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>"
                    ));
                    continue;
                }
                if st.propfind_200_ct_before_404_etag.as_deref() == Some(name.as_str()) {
                    r.push_str(&format!(
                        "<D:response><D:href>{cal_prefix}{name}</D:href><D:propstat><D:prop><D:getcontenttype>text/calendar</D:getcontenttype><D:resourcetype/></D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat><D:propstat><D:prop><D:getetag/></D:prop><D:status>HTTP/1.1 404 Not Found</D:status></D:propstat></D:response>"
                    ));
                    continue;
                }
                r.push_str(&format!(
                    "<D:response><D:href>{cal_prefix}{name}</D:href><D:propstat><D:prop><D:getetag>{etag}</D:getetag><D:getcontenttype>text/calendar</D:getcontenttype><D:resourcetype/></D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>"
                ));
            }
            multistatus(&r)
        }
        "REPORT" if st.sync_collection && body.contains("sync-collection") => {
            let since = body
                .split_once("tok-")
                .map(|(_, t)| {
                    t.chars()
                        .take_while(char::is_ascii_digit)
                        .collect::<String>()
                })
                .and_then(|n| n.parse::<u64>().ok());
            if since.is_some_and(|n| n < st.expired_before) {
                return (
                    StatusCode::FORBIDDEN,
                    [("Content-Type", "application/xml")],
                    "<D:error xmlns:D='DAV:'><D:valid-sync-token/></D:error>",
                )
                    .into_response();
            }
            let mut r = String::new();
            match since {
                None => {
                    for (name, (etag, _)) in &st.cals[i].1.items {
                        r.push_str(&format!(
                            "<D:response><D:href>{cal_prefix}{name}</D:href><D:propstat><D:prop><D:getetag>{etag}</D:getetag></D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>"
                        ));
                    }
                }
                Some(n) => {
                    let mut seen: Vec<&str> = Vec::new();
                    for (rev, h, name, _) in st.changes.iter().rev() {
                        if *rev <= n || *h != cal_href || seen.contains(&name.as_str()) {
                            continue;
                        }
                        seen.push(name);
                        match st.cals[i].1.items.get(name) {
                            Some((etag, _)) => r.push_str(&format!(
                                "<D:response><D:href>{cal_prefix}{name}</D:href><D:propstat><D:prop><D:getetag>{etag}</D:getetag></D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>"
                            )),
                            None if st.sync_404_propstat => r.push_str(&format!(
                                "<D:response><D:href>{cal_prefix}{name}</D:href><D:propstat><D:prop><D:getetag/></D:prop><D:status>HTTP/1.1 404 Not Found</D:status></D:propstat></D:response>"
                            )),
                            None => r.push_str(&format!(
                                "<D:response><D:href>{cal_prefix}{name}</D:href><D:status>HTTP/1.1 404 Not Found</D:status></D:response>"
                            )),
                        }
                    }
                }
            }
            r.push_str(&format!("<D:sync-token>tok-{}</D:sync-token>", st.rev));
            multistatus(&r)
        }
        "REPORT" => {
            let mut r = String::new();
            for h in hrefs(&body) {
                let name = norm_href(&h)
                    .rsplit('/')
                    .next()
                    .unwrap_or_default()
                    .to_owned();
                match st.cals[i].1.items.get(&name) {
                    Some((etag, text)) => r.push_str(&format!(
                        "<D:response><D:href>{h}</D:href><D:propstat><D:prop><D:getetag>{etag}</D:getetag><C:calendar-data>{}</C:calendar-data></D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>",
                        text.replace('&', "&amp;")
                    )),
                    None => r.push_str(&format!(
                        "<D:response><D:href>{h}</D:href><D:status>HTTP/1.1 404 Not Found</D:status></D:response>"
                    )),
                }
            }
            multistatus(&r)
        }
        "PUT" => {
            st.etags += 1;
            let etag = format!("\"e{}\"", st.etags);
            let created = !st.cals[i].1.items.contains_key(&file);
            st.rev += 1;
            let rev = st.rev;
            st.changes
                .push((rev, cal_href.clone(), file.clone(), false));
            st.cals[i].1.items.insert(
                file,
                (
                    etag.clone(),
                    body.replace("\r\n", "\n").replace('\n', "\r\n"),
                ),
            );
            (
                if created {
                    StatusCode::CREATED
                } else {
                    StatusCode::NO_CONTENT
                },
                [(header::ETAG, etag)],
                "",
            )
                .into_response()
        }
        "DELETE" => {
            st.rev += 1;
            let rev = st.rev;
            st.changes.push((rev, cal_href.clone(), file.clone(), true));
            st.cals[i].1.items.remove(&file);
            StatusCode::NO_CONTENT.into_response()
        }
        "GET" => match st.cals[i].1.items.get(&file) {
            Some((etag, text)) => (
                StatusCode::OK,
                [
                    (header::ETAG, etag.as_str()),
                    (header::CONTENT_TYPE, "text/calendar; charset=utf-8"),
                ],
                text.clone(),
            )
                .into_response(),
            None => StatusCode::NOT_FOUND.into_response(),
        },
        _ => StatusCode::METHOD_NOT_ALLOWED.into_response(),
    }
}

/// A server whose home `/dav/cal/` holds the given calendars (address, display name).
async fn serve(cals: &[(&str, &str)]) -> Fake {
    let state = Arc::new(Mutex::new(Store {
        cals: cals
            .iter()
            .map(|(h, n)| {
                (
                    (*h).to_owned(),
                    Cal {
                        name: (*n).to_owned(),
                        ..Cal::default()
                    },
                )
            })
            .collect(),
        ..Store::default()
    }));
    let app = Router::new()
        .route("/", any(handle))
        .route("/{*p}", any(handle))
        .with_state(state.clone());
    let l = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let base = format!("http://{}", l.local_addr().expect("addr"));
    tokio::spawn(async move { axum::serve(l, app).await });
    Fake { base, state }
}

// ---- the engine around it -------------------------------------------------------------------------------

struct Open(Arc<AtomicBool>);
impl Gate for Open {
    fn stopped(&self) -> bool {
        false
    }
    fn stop_flag(&self) -> Arc<AtomicBool> {
        self.0.clone()
    }
    fn decide(&self, _: &PairPlan) -> Decision {
        Decision::Execute
    }
}

fn ics(uid: &str, summary: &str) -> String {
    format!(
        "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//calg listing test//EN\r\nBEGIN:VEVENT\r\nUID:{uid}\r\nDTSTAMP:20261214T120000Z\r\nDTSTART:20270105T090000Z\r\nDTEND:20270105T100000Z\r\nSUMMARY:{summary}\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n"
    )
}

/// Two accounts' calendars under one home, three in all, two of them named `default`.
const A_DEFAULT: &str = "/dav/cal/alice@x.test/default/";
const B_DEFAULT: &str = "/dav/cal/bob@x.test/default/";
const A_WORK: &str = "/dav/cal/alice@x.test/work/";

async fn ours() -> Fake {
    serve(&[
        (A_DEFAULT, "Alice"),
        (B_DEFAULT, "Bob (shared)"),
        (A_WORK, "Work"),
    ])
    .await
}

fn norm(h: &str) -> String {
    norm_href(h)
}

#[tokio::test]
async fn two_calendars_with_one_last_segment_are_both_listed_with_their_names() {
    let (ours, theirs) = (ours().await, serve(&[("/dav/cal/t1/", "")]).await);
    let dir = tempfile::tempdir().expect("status dir");
    let found = VEngine::new(dir.path())
        .discover(&Endpoints {
            ours: ours.access(Start::Home, HOME),
            theirs: theirs.access(Start::Home, HOME),
        })
        .await
        .expect("discovery does not fail on a shared last segment");
    let mut got: Vec<_> = found
        .ours
        .iter()
        .map(|c| (norm(&c.href), c.name.clone()))
        .collect();
    got.sort();
    assert_eq!(
        got,
        vec![
            (norm(A_DEFAULT), "Alice".to_owned()),
            (norm(A_WORK), "Work".to_owned()),
            (norm(B_DEFAULT), "Bob (shared)".to_owned()),
        ]
    );
    // a calendar without a display name is named by its last segment, as before
    assert_eq!(found.theirs.len(), 1);
    assert_eq!(found.theirs[0].name, "t1");
}

#[tokio::test]
async fn a_provider_is_listed_through_its_principal_and_home_set() {
    // the way a provider is reached: the well-known address, the principal, its calendar home set, the calendars
    let (ours, theirs) = (ours().await, ours().await);
    let dir = tempfile::tempdir().expect("status dir");
    let found = VEngine::new(dir.path())
        .discover(&Endpoints {
            ours: ours.access(Start::Home, HOME),
            theirs: theirs.access(Start::Context, "/"),
        })
        .await
        .expect("discovery through the principal");
    assert_eq!(found.theirs.len(), 3, "{:?}", found.theirs);
    let log = theirs.state.lock().expect("lock").log.clone();
    assert!(
        log.iter().any(|l| l == "GET /.well-known/caldav"),
        "the context path was asked for: {log:?}"
    );
}

#[tokio::test]
async fn a_server_without_a_well_known_address_is_listed_from_the_address_itself() {
    // `Start::Context` falls back to the collections under the address when the context way finds nothing
    let (ours, theirs) = (ours().await, serve(&[("/dav/cal/t1/", "T1")]).await);
    theirs.state.lock().expect("lock").no_wellknown = true;
    let dir = tempfile::tempdir().expect("status dir");
    let found = VEngine::new(dir.path())
        .discover(&Endpoints {
            ours: ours.access(Start::Home, HOME),
            theirs: theirs.access(Start::Context, HOME),
        })
        .await
        .expect("discovery");
    assert_eq!(found.theirs.len(), 1, "{:?}", found.theirs);
}

/// Discovery of the provider side `theirs` (a `Start::Context` address), with a plain server of our own.
async fn discover_theirs(
    theirs: &Fake,
    path: &str,
) -> Result<calg::engine::Discovered, calg::engine::EngineError> {
    let ours = ours().await;
    let dir = tempfile::tempdir().expect("status dir");
    VEngine::new(dir.path())
        .discover(&Endpoints {
            ours: ours.access(Start::Home, HOME),
            theirs: theirs.access(Start::Context, path),
        })
        .await
}

fn log_of(f: &Fake) -> Vec<String> {
    f.state.lock().expect("lock").log.clone()
}

#[tokio::test]
async fn icloud_shape_a_400_on_the_well_known_address_and_an_absolute_home_on_another_host() {
    // iCloud: the well-known address answers 400 without a `Location`; a Depth 1 PROPFIND on `/` is a 400; the
    // principal comes from `/`; the calendar home set is an ABSOLUTE address on a partition host. RFC 6764: no
    // well-known address means the address given is the context path. The home is served on both hosts so the
    // test does not depend on the choice; calg lists it on the host it sends its requests to (the given one:
    // the path of the home is what counts, the request keeps the guarded client of the given address).
    let (main, partition) = (ours().await, ours().await);
    {
        let mut st = main.state.lock().expect("lock");
        st.icloud_like = true;
        st.home_host = Some(partition.base.trim_start_matches("http://").to_owned());
    }
    let found = discover_theirs(&main, "/")
        .await
        .expect("discovery through the principal after a 400 on the well-known address");
    assert_eq!(found.theirs.len(), 3, "{:?}", found.theirs);
    let (log, plog) = (log_of(&main), log_of(&partition));
    assert!(
        log.iter().any(|l| l == "GET /.well-known/caldav"),
        "the context path was asked for: {log:?}"
    );
    assert!(
        log.iter().any(|l| l == &format!("PROPFIND {HOME}")),
        "the calendars were listed at the home, on the host given: {log:?}"
    );
    assert!(plog.is_empty(), "the partition host is not asked: {plog:?}");
}

#[tokio::test]
async fn a_redirect_from_the_well_known_address_leads_to_the_context_path() {
    // 301, 302 and 307 to a context path: the principal and the home are found under it
    for code in [301, 302, 307] {
        let theirs = ours().await;
        {
            let mut st = theirs.state.lock().expect("lock");
            st.redirect = Some((code, "/ctx/".into()));
            st.context = Some("/ctx/".into());
        }
        let found = discover_theirs(&theirs, "/")
            .await
            .unwrap_or_else(|e| panic!("{code}: {e:?}"));
        assert_eq!(found.theirs.len(), 3, "{code}: {:?}", found.theirs);
        let log = log_of(&theirs);
        assert!(
            log.iter().any(|l| l == "PROPFIND /ctx/"),
            "{code}: the principal was asked under the context path: {log:?}"
        );
    }
}

#[tokio::test]
async fn a_404_on_the_well_known_address_makes_the_address_given_the_context_path() {
    // no well-known address: the given address `/ctx/` is the context path, the principal is found there (and
    // nowhere else), and the home is not the address itself
    let theirs = serve(&[("/dav/cal/t1/", "T1")]).await;
    {
        let mut st = theirs.state.lock().expect("lock");
        st.no_wellknown = true;
        st.context = Some("/ctx/".into());
    }
    let found = discover_theirs(&theirs, "/ctx/")
        .await
        .expect("discovery from the given address");
    assert_eq!(found.theirs.len(), 1, "{:?}", found.theirs);
    let log = log_of(&theirs);
    assert!(
        log.iter().any(|l| l == "PROPFIND /ctx/"),
        "the principal was asked at the given address: {log:?}"
    );
}

#[tokio::test]
async fn a_relative_home_href_on_the_same_host_is_listed() {
    let theirs = serve(&[("/calendars/user/x/", "X"), ("/calendars/user/y/", "Y")]).await;
    theirs.state.lock().expect("lock").home = "/calendars/user/".into();
    let found = discover_theirs(&theirs, "/")
        .await
        .expect("discovery with a relative home");
    assert_eq!(found.theirs.len(), 2, "{:?}", found.theirs);
}

#[tokio::test]
async fn a_server_without_principals_is_still_listed_from_the_address_itself() {
    // Radicale-style: no well-known address, no principal; the address is the home (the Collections fallback)
    let theirs = serve(&[("/dav/cal/t1/", "T1"), ("/dav/cal/t2/", "T2")]).await;
    {
        let mut st = theirs.state.lock().expect("lock");
        st.no_wellknown = true;
        st.no_principal = true;
    }
    let found = discover_theirs(&theirs, HOME)
        .await
        .expect("discovery by the fallback");
    assert_eq!(found.theirs.len(), 2, "{:?}", found.theirs);
}

#[tokio::test]
async fn a_refused_login_at_the_well_known_address_is_a_refused_login() {
    let (ours, theirs) = (ours().await, ours().await);
    theirs.state.lock().expect("lock").refuses_login = true;
    let dir = tempfile::tempdir().expect("status dir");
    let e = VEngine::new(dir.path())
        .discover(&Endpoints {
            ours: ours.access(Start::Home, HOME),
            theirs: theirs.access(Start::Context, "/"),
        })
        .await
        .expect_err("the login is refused");
    assert!(e.fault.refused(), "{e:?}");
}

fn pair_run(
    ours_href: &str,
    theirs_href: &str,
    ep: Endpoints,
    expect_base: bool,
    pair: PairId,
) -> Run {
    Run {
        connection: ConnectionId::mint().expect("id"),
        endpoints: ep,
        pairs: vec![PairRun {
            pair,
            ours_href: ours_href.to_owned(),
            ours_name: "x".into(),
            theirs_href: theirs_href.to_owned(),
            expect_base,
        }],
        winner: Winner::Ours,
        allow_empty: false,
        limit: Some((10, 10)),
    }
}

#[tokio::test]
async fn a_pair_on_one_of_two_clashing_calendars_plans_and_runs_without_touching_the_other() {
    let ours = ours().await;
    let theirs = serve(&[("/dav/cal/t1/", "T1"), ("/dav/cal/t2/", "T2")]).await;
    theirs.put("/dav/cal/t1/", "e1.ics", &ics("e1", "From T1"));
    theirs.put("/dav/cal/t1/", "e2.ics", &ics("e2", "Also T1"));
    theirs.put("/dav/cal/t2/", "f1.ics", &ics("f1", "From T2"));
    // Bob's calendar already holds an event; the pair on Alice's calendar must leave it alone
    ours.put(B_DEFAULT, "b1.ics", &ics("b1", "Bob only"));
    let ep = Endpoints {
        ours: ours.access(Start::Home, HOME),
        theirs: theirs.access(Start::Home, HOME),
    };
    let dir = tempfile::tempdir().expect("status dir");
    let engine = VEngine::new(dir.path());
    let pair = PairId::mint().expect("id");
    let mut run = pair_run(A_DEFAULT, "/dav/cal/t1/", ep, false, pair);

    // plan: the two events of T1 would be added to Alice's calendar
    ours.clear_log();
    let plans = engine.plan(&run).await.expect("plan");
    assert!(plans[0].blocked.is_none(), "{:?}", plans[0].blocked);
    let mut ops: Vec<_> = plans[0]
        .ops
        .iter()
        .map(|o| (o.flow, o.op, o.uid.clone()))
        .collect();
    ops.sort_by(|a, b| a.2.cmp(&b.2));
    assert_eq!(
        ops,
        vec![
            (Flow::In, Op::Add, "e1".to_owned()),
            (Flow::In, Op::Add, "e2".to_owned())
        ]
    );
    assert!(
        ours.touched(B_DEFAULT).is_empty() && ours.touched(A_WORK).is_empty(),
        "the preview reads nothing of the other calendars: {:?}",
        ours.state.lock().expect("lock").log
    );
    assert!(
        ours.events(A_DEFAULT).is_empty(),
        "a preview writes nothing"
    );

    // run
    let gate = Open(Arc::new(AtomicBool::new(false)));
    ours.clear_log();
    let report = engine.execute(&run, &gate).await.expect("execute");
    let r = &report.pairs[0];
    assert!(matches!(r.outcome, Outcome::Done), "{:?}", r.outcome);
    assert!(r.done.iter().all(|d| d.error.is_none()), "{:?}", r.done);
    assert_eq!(r.done.len(), 2);
    assert_eq!(ours.events(A_DEFAULT).len(), 2);
    assert_eq!(
        ours.events(B_DEFAULT),
        vec!["b1.ics".to_owned()],
        "Bob's calendar is as it was"
    );
    assert!(ours.events(A_WORK).is_empty());
    assert!(
        ours.touched(B_DEFAULT).is_empty() && ours.touched(A_WORK).is_empty(),
        "the run reads and writes nothing of the other calendars: {:?}",
        ours.state.lock().expect("lock").log
    );
    assert!(
        theirs.touched("/dav/cal/t2/").is_empty(),
        "T2 is not part of this pair"
    );

    // the second run is idle, and a change on Alice's side travels out
    run.pairs[0].expect_base = true;
    ours.put(A_DEFAULT, "a9.ics", &ics("a9", "Made by Alice"));
    let again = engine.execute(&run, &gate).await.expect("second run");
    assert!(
        matches!(again.pairs[0].outcome, Outcome::Done),
        "{:?}",
        again.pairs[0].outcome
    );
    assert_eq!(
        again.pairs[0]
            .done
            .iter()
            .map(|d| (d.planned.flow, d.planned.op, d.planned.uid.as_str()))
            .collect::<Vec<_>>(),
        vec![(Flow::Out, Op::Add, "a9")]
    );
    assert_eq!(theirs.events("/dav/cal/t1/").len(), 3);
    assert_eq!(theirs.events("/dav/cal/t2/"), vec!["f1.ics".to_owned()]);
    assert_eq!(ours.events(B_DEFAULT), vec!["b1.ics".to_owned()]);
}

#[tokio::test]
async fn pairs_on_both_clashing_calendars_run_side_by_side() {
    let ours = ours().await;
    let theirs = serve(&[("/dav/cal/t1/", "T1"), ("/dav/cal/t2/", "T2")]).await;
    theirs.put("/dav/cal/t1/", "e1.ics", &ics("e1", "From T1"));
    theirs.put("/dav/cal/t2/", "f1.ics", &ics("f1", "From T2"));
    let ep = Endpoints {
        ours: ours.access(Start::Home, HOME),
        theirs: theirs.access(Start::Home, HOME),
    };
    let mut run = pair_run(
        A_DEFAULT,
        "/dav/cal/t1/",
        ep,
        false,
        PairId::mint().expect("id"),
    );
    run.pairs.push(PairRun {
        pair: PairId::mint().expect("id"),
        ours_href: B_DEFAULT.to_owned(),
        ours_name: "x".into(),
        theirs_href: "/dav/cal/t2/".to_owned(),
        expect_base: false,
    });
    let dir = tempfile::tempdir().expect("status dir");
    let report = VEngine::new(dir.path())
        .execute(&run, &Open(Arc::new(AtomicBool::new(false))))
        .await
        .expect("execute");
    for p in &report.pairs {
        assert!(matches!(p.outcome, Outcome::Done), "{:?}", p.outcome);
    }
    assert_eq!(ours.events(A_DEFAULT), vec!["e1.ics".to_owned()]);
    assert_eq!(ours.events(B_DEFAULT), vec!["f1.ics".to_owned()]);
    assert!(ours.events(A_WORK).is_empty());
}

// ---- the log line of a shared last segment -----------------------------------------------------------------

const MARK: &str = "calendars share the last segment";

#[test]
fn the_note_names_every_address_of_a_clash_and_only_then() {
    let cal = |h: &str| calg::engine::DiscCal {
        href: h.to_owned(),
        name: String::new(),
    };
    let note = calg::vengine::shared_segment_note(&[
        cal(A_DEFAULT),
        cal(A_WORK),
        cal("/dav/cal/bob@x.test/default/"),
    ])
    .expect("a clash");
    // the escape spelling does not matter, and both full addresses are named, in one line
    assert!(
        note.contains(A_DEFAULT) && note.contains("/dav/cal/bob@x.test/default/"),
        "{note}"
    );
    assert!(!note.contains("work") && !note.contains('\n'), "{note}");
    assert!(calg::vengine::shared_segment_note(&[cal(A_DEFAULT), cal(A_WORK)]).is_none());
    assert!(calg::vengine::shared_segment_note(&[]).is_none());
    // the groups, per segment, in listing order
    let groups = calg::vengine::shared_segments(&[
        cal(A_DEFAULT),
        cal("/dav/cal/bob@x.test/default/"),
        cal(A_WORK),
        cal("/dav/cal/bob@x.test/work/"),
        cal("/dav/cal/alice@x.test/solo/"),
    ]);
    assert_eq!(
        groups,
        vec![
            (
                "default".to_owned(),
                vec![
                    A_DEFAULT.to_owned(),
                    "/dav/cal/bob@x.test/default/".to_owned()
                ]
            ),
            (
                "work".to_owned(),
                vec![A_WORK.to_owned(), "/dav/cal/bob@x.test/work/".to_owned()]
            ),
        ]
    );
}

/// The child of the next test: it discovers and its stderr is what the parent reads. Not a test of its own.
#[tokio::test]
#[ignore = "run by the test that reads its stderr"]
async fn child_discovers_one_home() {
    let Ok(kind) = std::env::var("CALG_LISTING_CHILD") else {
        return;
    };
    let ours = if kind == "clash" {
        ours().await
    } else {
        serve(&[(A_DEFAULT, "Alice"), (A_WORK, "Work")]).await
    };
    let theirs = serve(&[("/dav/cal/t1/", "T1")]).await;
    let dir = tempfile::tempdir().expect("status dir");
    VEngine::new(dir.path())
        .discover(&Endpoints {
            ours: ours.access(Start::Home, HOME),
            theirs: theirs.access(Start::Home, HOME),
        })
        .await
        .expect("discover");
}

fn stderr_lines_of_child(kind: &str) -> Vec<String> {
    let out = std::process::Command::new(std::env::current_exe().expect("exe"))
        .args([
            "--ignored",
            "--exact",
            "child_discovers_one_home",
            "--nocapture",
        ])
        .env("CALG_LISTING_CHILD", kind)
        .output()
        .expect("child");
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stderr)
        .lines()
        .filter(|l| l.contains(MARK))
        .map(str::to_owned)
        .collect()
}

#[test]
fn a_listing_logs_one_line_for_a_shared_last_segment_and_none_otherwise() {
    let clash = stderr_lines_of_child("clash");
    assert_eq!(
        clash.len(),
        1,
        "one line per listing, not per calendar: {clash:?}"
    );
    assert!(
        clash[0].contains("/dav/cal/alice@x.test/default/")
            && clash[0].contains("/dav/cal/bob@x.test/default/"),
        "{clash:?}"
    );
    assert!(
        !clash[0].to_lowercase().contains("authorization") && !clash[0].contains("Basic"),
        "no credential: {clash:?}"
    );
    let plain = stderr_lines_of_child("plain");
    assert!(plain.is_empty(), "{plain:?}");
}

// ---- sync-collection: a run reads what changed, not the whole calendar ----------------------------------

const O1: &str = "/dav/cal/o1/";
const T1: &str = "/dav/cal/t1/";

/// Two servers that keep the changes behind sync tokens (RFC 6578), one calendar on each.
async fn two_servers_with_tokens() -> (Fake, Fake) {
    let ours = serve(&[(O1, "O1")]).await;
    let theirs = serve(&[(T1, "T1")]).await;
    ours.state.lock().expect("lock").sync_collection = true;
    theirs.state.lock().expect("lock").sync_collection = true;
    (ours, theirs)
}

fn run_of(ours: &Fake, theirs: &Fake, pair: PairId, expect_base: bool) -> Run {
    let ep = Endpoints {
        ours: ours.access(Start::Home, HOME),
        theirs: theirs.access(Start::Home, HOME),
    };
    pair_run(O1, T1, ep, expect_base, pair)
}

/// The full listings (Depth 1 PROPFIND) and the sync-collection reports of the calendars of both servers.
fn reads(ours: &Fake, theirs: &Fake) -> (usize, usize) {
    (
        ours.reads("LIST", O1) + theirs.reads("LIST", T1),
        ours.reads("SYNC", O1) + theirs.reads("SYNC", T1),
    )
}

#[tokio::test]
async fn a_quiet_run_asks_what_changed_and_lists_nothing() {
    let (ours, theirs) = two_servers_with_tokens().await;
    for i in 0..20 {
        theirs.put(T1, &format!("e{i}.ics"), &ics(&format!("e{i}"), "Event"));
    }
    let dir = tempfile::tempdir().expect("status dir");
    let engine = VEngine::new(dir.path());
    let gate = Open(Arc::new(AtomicBool::new(false)));
    let pair = PairId::mint().expect("id");

    let first = engine
        .execute(&run_of(&ours, &theirs, pair, false), &gate)
        .await
        .expect("first run");
    assert!(matches!(first.pairs[0].outcome, Outcome::Done));
    assert_eq!(ours.events(O1).len(), 20, "the first run copies everything");

    // the second run still sees what its own writes changed (the tokens were taken before them); the third
    // is quiet. Neither reads a full listing, and each asks both servers what changed.
    let mut quiet = 0;
    for n in 2..=3 {
        ours.clear_log();
        theirs.clear_log();
        let r = engine
            .execute(&run_of(&ours, &theirs, pair, true), &gate)
            .await
            .expect("run");
        assert!(r.pairs[0].done.is_empty(), "run {n}: nothing to do");
        let (lists, syncs) = reads(&ours, &theirs);
        assert_eq!(lists, 0, "run {n}: no full listing");
        assert_eq!(syncs, 2, "run {n}: one sync-collection per side");
        if n == 3 {
            // the tokens of run 2 were kept in the status file: nothing is fetched again
            assert_eq!(
                ours.reads("MULTIGET", O1) + theirs.reads("MULTIGET", T1),
                0,
                "run 3: no item is fetched, the stored tokens say nothing changed"
            );
        }
        eprintln!("run {n}: {} requests for 20 events", r.requests);
        quiet = r.requests;
    }
    assert!(quiet <= 12, "a quiet run is cheap: {quiet} requests");
}

#[tokio::test]
async fn a_change_on_either_side_between_runs_still_goes_both_ways() {
    let (ours, theirs) = two_servers_with_tokens().await;
    theirs.put(T1, "e1.ics", &ics("e1", "One"));
    theirs.put(T1, "e2.ics", &ics("e2", "Two"));
    let dir = tempfile::tempdir().expect("status dir");
    let engine = VEngine::new(dir.path());
    let gate = Open(Arc::new(AtomicBool::new(false)));
    let pair = PairId::mint().expect("id");
    let go = |expect_base| run_of(&ours, &theirs, pair, expect_base);

    engine.execute(&go(false), &gate).await.expect("first");
    engine.execute(&go(true), &gate).await.expect("settle");

    // a new event on their side, a new one on ours, and one removed on their side
    theirs.put(T1, "e3.ics", &ics("e3", "Three, theirs"));
    ours.put(O1, "o4.ics", &ics("o4", "Four, ours"));
    theirs.remove(T1, "e1.ics");
    ours.clear_log();
    theirs.clear_log();
    let r = engine.execute(&go(true), &gate).await.expect("changes");
    assert!(matches!(r.pairs[0].outcome, Outcome::Done));
    assert!(
        r.pairs[0].done.iter().all(|d| d.error.is_none()),
        "{:?}",
        r.pairs[0].done
    );
    // A single removal cannot breach the default percent limit, so neither calendar is listed in full
    assert_eq!(theirs.reads("LIST", T1), 0, "no full listing of theirs");
    assert_eq!(
        ours.reads("LIST", O1),
        0,
        "a single removal does not trigger a counting listing"
    );
    let mut mine = ours.events(O1);
    mine.sort();
    assert_eq!(
        mine,
        ["e2.ics", "e3.ics", "o4.ics"],
        "ours: e3 arrived, e1 is gone, o4 stays"
    );
    let mut theirs_now = theirs.events(T1);
    theirs_now.sort();
    assert_eq!(theirs_now.len(), 3, "theirs: o4 arrived: {theirs_now:?}");
    assert!(
        theirs_now.contains(&"e3.ics".to_owned()) && !theirs_now.contains(&"e1.ics".to_owned())
    );

    // and the next run has nothing left to do
    let r = engine.execute(&go(true), &gate).await.expect("quiet");
    assert!(r.pairs[0].done.is_empty(), "{:?}", r.pairs[0].done);
}

#[tokio::test]
async fn a_deletion_behind_an_expired_sync_token_is_still_carried_over() {
    let (ours, theirs) = two_servers_with_tokens().await;
    theirs.put(T1, "e1.ics", &ics("e1", "One"));
    theirs.put(T1, "e2.ics", &ics("e2", "Two"));
    let dir = tempfile::tempdir().expect("status dir");
    let engine = VEngine::new(dir.path());
    let gate = Open(Arc::new(AtomicBool::new(false)));
    let pair = PairId::mint().expect("id");
    let go = |expect_base| run_of(&ours, &theirs, pair, expect_base);
    engine.execute(&go(false), &gate).await.expect("first");
    engine.execute(&go(true), &gate).await.expect("settle");

    theirs.remove(T1, "e1.ics");
    {
        let mut st = theirs.state.lock().expect("lock");
        st.expired_before = st.rev;
    }
    let r = engine
        .execute(&go(true), &gate)
        .await
        .expect("after the gap");
    assert!(matches!(r.pairs[0].outcome, Outcome::Done));
    assert_eq!(ours.events(O1), ["e2.ics"], "{:?}", r.pairs[0].done);
}

#[tokio::test]
async fn a_change_over_a_meeting_the_server_schedules_leaves_its_organiser_alone() {
    let (ours, theirs) = two_servers_with_tokens().await;
    let meeting = |summary: &str| {
        ics("m1", summary).replace(
            "END:VEVENT",
            "ORGANIZER:mailto:alice@example.org\r\nATTENDEE:mailto:carol@guest.example\r\nEND:VEVENT",
        )
    };
    // made on our server, as the person's own client writes it
    ours.put(O1, "m1.ics", &meeting("Board"));
    let dir = tempfile::tempdir().expect("status dir");
    let engine = VEngine::new(dir.path());
    let gate = Open(Arc::new(AtomicBool::new(false)));
    let pair = PairId::mint().expect("id");
    let go = |expect_base| run_of(&ours, &theirs, pair, expect_base);
    engine.execute(&go(false), &gate).await.expect("first");
    engine.execute(&go(true), &gate).await.expect("settle");

    theirs.put(T1, "m1.ics", &meeting("Board moved"));
    engine.execute(&go(true), &gate).await.expect("change");
    let written = ours.state.lock().expect("lock").cals[0].1.items["m1.ics"]
        .1
        .clone();
    assert!(written.contains("Board moved"), "{written}");
    assert!(written.contains("\r\nORGANIZER:mailto:alice"), "{written}");
    assert!(
        written.contains("ATTENDEE;SCHEDULE-AGENT=CLIENT:mailto:carol"),
        "{written}"
    );
    let r = engine.execute(&go(true), &gate).await.expect("quiet");
    assert!(r.pairs[0].done.is_empty(), "{:?}", r.pairs[0].done);
}

#[tokio::test]
async fn an_incoming_edit_that_removes_a_guest_of_a_server_scheduled_meeting_is_held() {
    let (ours, theirs) = two_servers_with_tokens().await;
    let initial = ics("m2", "Board").replace(
        "END:VEVENT",
        "ORGANIZER:mailto:alice@example.org\r\n\
         ATTENDEE:mailto:carol@guest.example\r\n\
         ATTENDEE:mailto:dave@guest.example\r\n\
         END:VEVENT",
    );
    ours.put(O1, "m2.ics", &initial);
    let dir = tempfile::tempdir().expect("status dir");
    let engine = VEngine::new(dir.path());
    let gate = Open(Arc::new(AtomicBool::new(false)));
    let pair = PairId::mint().expect("id");
    let go = |expect_base| run_of(&ours, &theirs, pair, expect_base);
    engine.execute(&go(false), &gate).await.expect("first");
    engine.execute(&go(true), &gate).await.expect("settle");

    let without_carol = ics("m2", "Board").replace(
        "END:VEVENT",
        "ORGANIZER:mailto:alice@example.org\r\n\
         ATTENDEE:mailto:dave@guest.example\r\n\
         END:VEVENT",
    );
    theirs.put(T1, "m2.ics", &without_carol);
    ours.clear_log();
    let r = engine.execute(&go(true), &gate).await.expect("change");
    assert!(
        !ours
            .state
            .lock()
            .expect("lock")
            .log
            .iter()
            .any(|l| l == &format!("PUT {O1}m2.ics")),
        "a PUT overwrote the server-scheduled meeting after removing a guest"
    );
    let stored = ours.state.lock().expect("lock").cals[0].1.items["m2.ics"]
        .1
        .clone();
    assert!(stored.contains("carol@guest.example"), "{stored}");
    assert!(
        r.pairs[0].done.iter().any(|d| d.error.is_some()),
        "expected error reporting held guest removal: {:?}",
        r.pairs[0].done
    );
}

#[tokio::test]
async fn an_incoming_edit_that_removes_the_organiser_of_a_server_scheduled_meeting_is_held() {
    let (ours, theirs) = two_servers_with_tokens().await;
    let initial = ics("m3", "Board").replace(
        "END:VEVENT",
        "ORGANIZER:mailto:alice@example.org\r\n\
         ATTENDEE:mailto:carol@guest.example\r\n\
         END:VEVENT",
    );
    ours.put(O1, "m3.ics", &initial);
    let dir = tempfile::tempdir().expect("status dir");
    let engine = VEngine::new(dir.path());
    let gate = Open(Arc::new(AtomicBool::new(false)));
    let pair = PairId::mint().expect("id");
    let go = |expect_base| run_of(&ours, &theirs, pair, expect_base);
    engine.execute(&go(false), &gate).await.expect("first");
    engine.execute(&go(true), &gate).await.expect("settle");

    let without_org = ics("m3", "Board").replace(
        "END:VEVENT",
        "ATTENDEE:mailto:carol@guest.example\r\nEND:VEVENT",
    );
    theirs.put(T1, "m3.ics", &without_org);
    ours.clear_log();
    let r = engine.execute(&go(true), &gate).await.expect("change");
    assert!(
        !ours
            .state
            .lock()
            .expect("lock")
            .log
            .iter()
            .any(|l| l == &format!("PUT {O1}m3.ics")),
        "a PUT overwrote the server-scheduled meeting after removing the organiser"
    );
    let stored = ours.state.lock().expect("lock").cals[0].1.items["m3.ics"]
        .1
        .clone();
    assert!(
        stored.contains("ORGANIZER:mailto:alice@example.org"),
        "{stored}"
    );
    assert!(
        r.pairs[0].done.iter().any(|d| d.error.is_some()),
        "expected error reporting held organiser removal: {:?}",
        r.pairs[0].done
    );
}

#[tokio::test]
async fn a_listing_with_a_failed_entry_after_an_expired_token_holds_and_deletes_nothing() {
    let (ours, theirs) = two_servers_with_tokens().await;
    theirs.put(T1, "e1.ics", &ics("e1", "One"));
    theirs.put(T1, "e2.ics", &ics("e2", "Two"));
    let dir = tempfile::tempdir().expect("status dir");
    let engine = VEngine::new(dir.path());
    let gate = Open(Arc::new(AtomicBool::new(false)));
    let pair = PairId::mint().expect("id");
    let go = |expect_base| run_of(&ours, &theirs, pair, expect_base);
    engine.execute(&go(false), &gate).await.expect("first");
    engine.execute(&go(true), &gate).await.expect("settle");

    {
        let mut st = theirs.state.lock().expect("lock");
        st.expired_before = st.rev + 1;
        st.fail_list_entry = Some(("e2.ics".into(), 403));
    }
    let r = engine.execute(&go(true), &gate).await.expect("run");
    let mut mine = ours.events(O1);
    mine.sort();
    assert_eq!(
        mine,
        vec!["e1.ics".to_owned(), "e2.ics".to_owned()],
        "unchanged event was deleted after a 403 entry in the full listing"
    );
    assert!(
        matches!(r.pairs[0].outcome, Outcome::Blocked(_)),
        "expected blocked outcome on incomplete listing, got {:?}",
        r.pairs[0].outcome
    );
}

#[tokio::test]
async fn a_failed_counting_listing_leaves_item_count_unknown_so_removals_hold() {
    let (ours, theirs) = two_servers_with_tokens().await;
    for i in 0..20 {
        theirs.put(T1, &format!("e{i}.ics"), &ics(&format!("e{i}"), "Event"));
    }
    let dir = tempfile::tempdir().expect("status dir");
    let engine = VEngine::new(dir.path());
    let gate = Open(Arc::new(AtomicBool::new(false)));
    let pair = PairId::mint().expect("id");
    let go = |expect_base| run_of(&ours, &theirs, pair, expect_base);
    engine.execute(&go(false), &gate).await.expect("first");
    engine.execute(&go(true), &gate).await.expect("settle");

    for i in 0..3 {
        ours.remove(O1, &format!("e{i}.ics"));
    }
    theirs.state.lock().expect("lock").fail_propfind_cal = true;
    let plans = engine.plan(&go(true)).await.expect("plan");
    assert_eq!(plans[0].their_items, None);
    // Also verify a partial 403 counting listing leaves `their_items` as `None`.
    {
        let mut st = theirs.state.lock().expect("lock");
        st.fail_propfind_cal = false;
        st.fail_list_entry = Some(("e10.ics".into(), 403));
    }
    let plans = engine.plan(&go(true)).await.expect("plan with 403 count");
    assert_eq!(
        plans[0].their_items, None,
        "partial 403 listing must not yield a trusted item count"
    );
}

#[tokio::test]
async fn an_emptied_calendar_is_held_on_scheduled_run_and_executes_when_approved() {
    let (ours, theirs) = two_servers_with_tokens().await;
    theirs.put(T1, "e1.ics", &ics("e1", "One"));
    theirs.put(T1, "e2.ics", &ics("e2", "Two"));
    let dir = tempfile::tempdir().expect("status dir");
    let engine = VEngine::new(dir.path());
    let gate = Open(Arc::new(AtomicBool::new(false)));
    let pair = PairId::mint().expect("id");
    let go = |expect_base| run_of(&ours, &theirs, pair, expect_base);
    engine.execute(&go(false), &gate).await.expect("first");
    engine.execute(&go(true), &gate).await.expect("settle");

    theirs.remove(T1, "e1.ics");
    theirs.remove(T1, "e2.ics");
    let held = engine.execute(&go(true), &gate).await.expect("scheduled");
    assert!(
        matches!(
            held.pairs[0].outcome,
            Outcome::Blocked(calg::engine::Block::Emptied(_))
        ),
        "expected emptied hold, got {:?}",
        held.pairs[0].outcome
    );
    assert_eq!(ours.events(O1).len(), 2, "nothing removed while unapproved");

    let mut approved = go(true);
    approved.allow_empty = true;
    let plans = engine.plan(&approved).await.expect("approved plan");
    assert!(
        plans[0].blocked.is_none(),
        "approved plan stayed blocked: {:?}",
        plans[0].blocked
    );
    assert_eq!(plans[0].ops.len(), 2);
    let done = engine
        .execute(&approved, &gate)
        .await
        .expect("approved exec");
    assert!(matches!(done.pairs[0].outcome, Outcome::Done));
    assert!(
        ours.events(O1).is_empty(),
        "approved empty sync removes all"
    );

    let next = engine.execute(&go(true), &gate).await.expect("after empty");
    assert!(matches!(next.pairs[0].outcome, Outcome::Done));
}

#[tokio::test]
async fn a_server_without_sync_collection_is_still_listed_in_full() {
    // the fallback: the report is refused, the calendar is listed and compared by etag as before
    let ours = serve(&[(O1, "O1")]).await;
    let theirs = serve(&[(T1, "T1")]).await;
    theirs.put(T1, "e1.ics", &ics("e1", "One"));
    let dir = tempfile::tempdir().expect("status dir");
    let engine = VEngine::new(dir.path());
    let gate = Open(Arc::new(AtomicBool::new(false)));
    let pair = PairId::mint().expect("id");
    engine
        .execute(&run_of(&ours, &theirs, pair, false), &gate)
        .await
        .expect("first");
    ours.clear_log();
    theirs.clear_log();
    let r = engine
        .execute(&run_of(&ours, &theirs, pair, true), &gate)
        .await
        .expect("second");
    assert!(r.pairs[0].done.is_empty());
    assert!(reads(&ours, &theirs).0 >= 2, "the calendars are listed");
    assert_eq!(ours.events(O1), ["e1.ics"]);
}

// ---- change markers: a pair whose calendars did not change is not run ----------------------------------

/// Two servers with sync-collection and change markers: ours gives only a sync token (Stalwart 1.2.4), theirs
/// only a ctag, so "whichever the server gives" is tested on both shapes at once.
async fn two_servers_with_markers() -> (Fake, Fake) {
    let (ours, theirs) = two_servers_with_tokens().await;
    ours.state.lock().expect("lock").token = true;
    theirs.state.lock().expect("lock").ctag = true;
    (ours, theirs)
}

/// The requests a server saw since the log was cleared.
fn seen(f: &Fake) -> Vec<String> {
    f.state.lock().expect("lock").log.clone()
}

/// Runs until the pair is settled: the first run copies, the second sees what the first one wrote, the third
/// is skipped.
async fn settle(engine: &VEngine, gate: &Open, ours: &Fake, theirs: &Fake, pair: PairId) {
    engine
        .execute(&run_of(ours, theirs, pair, false), gate)
        .await
        .expect("first");
    engine
        .execute(&run_of(ours, theirs, pair, true), gate)
        .await
        .expect("second");
}

#[tokio::test]
async fn an_unchanged_pair_costs_one_home_listing_per_side() {
    let (ours, theirs) = two_servers_with_markers().await;
    for i in 0..5 {
        theirs.put(T1, &format!("e{i}.ics"), &ics(&format!("e{i}"), "Event"));
    }
    let dir = tempfile::tempdir().expect("status dir");
    let engine = VEngine::new(dir.path());
    let gate = Open(Arc::new(AtomicBool::new(false)));
    let pair = PairId::mint().expect("id");
    settle(&engine, &gate, &ours, &theirs, pair).await;
    assert_eq!(ours.events(O1).len(), 5);

    ours.clear_log();
    theirs.clear_log();
    let r = engine
        .execute(&run_of(&ours, &theirs, pair, true), &gate)
        .await
        .expect("quiet");
    assert!(matches!(r.pairs[0].outcome, Outcome::Done));
    assert!(r.pairs[0].done.is_empty());
    assert_eq!(
        seen(&ours),
        ["PROPFIND /dav/cal/"],
        "ours: the home, nothing else"
    );
    assert_eq!(
        seen(&theirs),
        ["PROPFIND /dav/cal/"],
        "theirs: the home, nothing else"
    );
    assert_eq!(r.requests, 2, "one request per side");
    // and again: the markers were kept
    ours.clear_log();
    theirs.clear_log();
    engine
        .execute(&run_of(&ours, &theirs, pair, true), &gate)
        .await
        .expect("quiet again");
    assert_eq!(seen(&ours).len() + seen(&theirs).len(), 2);
}

#[tokio::test]
async fn a_changed_marker_on_either_side_runs_the_pair() {
    let (ours, theirs) = two_servers_with_markers().await;
    theirs.put(T1, "e1.ics", &ics("e1", "One"));
    let dir = tempfile::tempdir().expect("status dir");
    let engine = VEngine::new(dir.path());
    let gate = Open(Arc::new(AtomicBool::new(false)));
    let pair = PairId::mint().expect("id");
    settle(&engine, &gate, &ours, &theirs, pair).await;

    // a change on their side (a ctag moves): it arrives on ours
    theirs.put(T1, "e2.ics", &ics("e2", "Two, theirs"));
    let r = engine
        .execute(&run_of(&ours, &theirs, pair, true), &gate)
        .await
        .expect("theirs changed");
    assert_eq!(r.pairs[0].done.len(), 1, "{:?}", r.pairs[0].done);
    let mut mine = ours.events(O1);
    mine.sort();
    assert_eq!(mine, ["e1.ics", "e2.ics"]);

    // a change on ours (a sync token moves): it arrives on theirs
    engine
        .execute(&run_of(&ours, &theirs, pair, true), &gate)
        .await
        .expect("settle");
    ours.put(O1, "o3.ics", &ics("o3", "Three, ours"));
    let r = engine
        .execute(&run_of(&ours, &theirs, pair, true), &gate)
        .await
        .expect("ours changed");
    assert_eq!(r.pairs[0].done.len(), 1, "{:?}", r.pairs[0].done);
    assert!(theirs.events(T1).contains(&"o3.ics".to_owned()));

    // and the pair settles into skipping again
    engine
        .execute(&run_of(&ours, &theirs, pair, true), &gate)
        .await
        .expect("settle");
    ours.clear_log();
    theirs.clear_log();
    engine
        .execute(&run_of(&ours, &theirs, pair, true), &gate)
        .await
        .expect("skipped");
    assert_eq!(seen(&ours).len() + seen(&theirs).len(), 2);
}

#[tokio::test]
async fn a_server_without_markers_runs_the_pair_every_time() {
    let (ours, theirs) = two_servers_with_tokens().await;
    theirs.put(T1, "e1.ics", &ics("e1", "One"));
    let dir = tempfile::tempdir().expect("status dir");
    let engine = VEngine::new(dir.path());
    let gate = Open(Arc::new(AtomicBool::new(false)));
    let pair = PairId::mint().expect("id");
    settle(&engine, &gate, &ours, &theirs, pair).await;
    ours.clear_log();
    theirs.clear_log();
    engine
        .execute(&run_of(&ours, &theirs, pair, true), &gate)
        .await
        .expect("third");
    assert_eq!(
        reads(&ours, &theirs).1,
        2,
        "the pair asked both servers what changed"
    );
}

#[tokio::test]
async fn markers_on_one_side_only_never_skip() {
    let (ours, theirs) = two_servers_with_tokens().await;
    ours.state.lock().expect("lock").token = true;
    theirs.put(T1, "e1.ics", &ics("e1", "One"));
    let dir = tempfile::tempdir().expect("status dir");
    let engine = VEngine::new(dir.path());
    let gate = Open(Arc::new(AtomicBool::new(false)));
    let pair = PairId::mint().expect("id");
    settle(&engine, &gate, &ours, &theirs, pair).await;
    ours.clear_log();
    theirs.clear_log();
    engine
        .execute(&run_of(&ours, &theirs, pair, true), &gate)
        .await
        .expect("third");
    assert_eq!(
        reads(&ours, &theirs).1,
        2,
        "theirs has no marker: the pair runs"
    );
}

#[tokio::test]
async fn a_lost_status_file_is_seen_and_not_skipped() {
    let (ours, theirs) = two_servers_with_markers().await;
    theirs.put(T1, "e1.ics", &ics("e1", "One"));
    let dir = tempfile::tempdir().expect("status dir");
    let engine = VEngine::new(dir.path());
    let gate = Open(Arc::new(AtomicBool::new(false)));
    let pair = PairId::mint().expect("id");
    settle(&engine, &gate, &ours, &theirs, pair).await;
    std::fs::remove_file(dir.path().join(format!("{pair}.status"))).expect("the status file");
    let r = engine
        .execute(&run_of(&ours, &theirs, pair, true), &gate)
        .await
        .expect("run");
    assert!(
        matches!(r.pairs[0].outcome, Outcome::Blocked(_)),
        "a pair that ran before and lost its record stops: {:?}",
        r.pairs[0].outcome
    );
}

#[tokio::test]
async fn an_outbound_edit_removing_a_guest_on_an_outside_meeting_is_written() {
    let (ours, theirs) = two_servers_with_tokens().await;
    let initial = ics("out1", "Vendor call").replace(
        "END:VEVENT",
        "ORGANIZER:mailto:carol@outside.example\r\n\
         ATTENDEE:mailto:carol@outside.example\r\n\
         ATTENDEE:mailto:dave@guest.example\r\n\
         END:VEVENT",
    );
    theirs.put(T1, "out1.ics", &initial);
    let dir = tempfile::tempdir().expect("status dir");
    let engine = VEngine::new(dir.path());
    let gate = Open(Arc::new(AtomicBool::new(false)));
    let pair = PairId::mint().expect("id");
    let go = |expect_base| run_of(&ours, &theirs, pair, expect_base);
    engine.execute(&go(false), &gate).await.expect("first");
    engine.execute(&go(true), &gate).await.expect("settle");

    let edited = ics("out1", "Vendor call").replace(
        "END:VEVENT",
        "ORGANIZER:mailto:carol@outside.example\r\n\
         ATTENDEE:mailto:carol@outside.example\r\n\
         END:VEVENT",
    );
    ours.put(O1, "out1.ics", &edited);
    theirs.clear_log();
    let r = engine.execute(&go(true), &gate).await.expect("outbound");
    assert!(
        r.pairs[0].done.iter().all(|d| d.error.is_none()),
        "outbound edit on outside meeting was refused: {:?}",
        r.pairs[0].done
    );
    let stored = theirs.state.lock().expect("lock").cals[0].1.items["out1.ics"]
        .1
        .clone();
    assert!(
        !stored.contains("dave@guest.example"),
        "guest should have been removed on theirs: {stored}"
    );
}

#[tokio::test]
async fn a_held_server_scheduled_edit_skips_quiet_runs_while_neither_side_changes() {
    let (ours, theirs) = two_servers_with_markers().await;
    let initial = ics("m_hold", "Board").replace(
        "END:VEVENT",
        "ORGANIZER:mailto:alice@example.org\r\n\
         ATTENDEE:mailto:carol@guest.example\r\n\
         ATTENDEE:mailto:dave@guest.example\r\n\
         END:VEVENT",
    );
    ours.put(O1, "m_hold.ics", &initial);
    let dir = tempfile::tempdir().expect("status dir");
    let engine = VEngine::new(dir.path());
    let gate = Open(Arc::new(AtomicBool::new(false)));
    let pair = PairId::mint().expect("id");
    let go = |expect_base| run_of(&ours, &theirs, pair, expect_base);
    settle(&engine, &gate, &ours, &theirs, pair).await;

    let without_carol = ics("m_hold", "Board").replace(
        "END:VEVENT",
        "ORGANIZER:mailto:alice@example.org\r\n\
         ATTENDEE:mailto:dave@guest.example\r\n\
         END:VEVENT",
    );
    theirs.put(T1, "m_hold.ics", &without_carol);
    theirs.put(T1, "e2.ics", &ics("e2", "Normal event"));

    let r1 = engine.execute(&go(true), &gate).await.expect("run1");
    assert!(matches!(r1.pairs[0].outcome, Outcome::Done));
    assert!(
        ours.events(O1).contains(&"e2.ics".to_owned()),
        "normal event must still sync"
    );
    assert!(
        r1.pairs[0]
            .done
            .iter()
            .any(|d| d.planned.uid == "m_hold" && d.error.is_some()),
        "server-scheduled removal must be refused: {:?}",
        r1.pairs[0].done
    );

    // Run 2 settles the markers after e2.ics was written.
    engine.execute(&go(true), &gate).await.expect("run2");

    // Run 3: neither side changed, so it must skip with only the 2 home PROPFINDs.
    ours.clear_log();
    theirs.clear_log();
    let r3 = engine.execute(&go(true), &gate).await.expect("run3");
    assert!(matches!(r3.pairs[0].outcome, Outcome::Done));
    assert_eq!(
        seen(&ours),
        ["PROPFIND /dav/cal/"],
        "held edit caused re-fetch on ours: {:?}",
        seen(&ours)
    );
    assert_eq!(
        seen(&theirs),
        ["PROPFIND /dav/cal/"],
        "held edit caused re-fetch on theirs: {:?}",
        seen(&theirs)
    );
}

#[tokio::test]
async fn recurring_exception_cancelled_reset_or_reformatted_tzid_is_allowed_while_guest_loss_is_held()
 {
    let vtz = "BEGIN:VTIMEZONE\r\n\
TZID:Europe/Zurich\r\n\
BEGIN:STANDARD\r\n\
DTSTART:19701025T030000\r\n\
RRULE:FREQ=YEARLY;BYMONTH=10;BYDAY=-1SU\r\n\
TZOFFSETFROM:+0200\r\n\
TZOFFSETTO:+0100\r\n\
END:STANDARD\r\n\
BEGIN:DAYLIGHT\r\n\
DTSTART:19700329T020000\r\n\
RRULE:FREQ=YEARLY;BYMONTH=3;BYDAY=-1SU\r\n\
TZOFFSETFROM:+0100\r\n\
TZOFFSETTO:+0200\r\n\
END:DAYLIGHT\r\n\
END:VTIMEZONE\r\n";
    let make = |extra_master: &str, master_guests: &str, exc: &str| {
        format!(
            "BEGIN:VCALENDAR\r\nVERSION:2.0\r\n{vtz}\
BEGIN:VEVENT\r\nUID:rec1\r\nSUMMARY:Weekly\r\n\
DTSTART;TZID=Europe/Zurich:20270105T100000\r\n\
DTEND;TZID=Europe/Zurich:20270105T110000\r\n\
RRULE:FREQ=WEEKLY\r\n{extra_master}\
ORGANIZER:mailto:alice@example.org\r\n{master_guests}END:VEVENT\r\n{exc}END:VCALENDAR\r\n"
        )
    };
    let two_guests =
        "ATTENDEE:mailto:carol@guest.example\r\nATTENDEE:mailto:dave@guest.example\r\n";
    let one_guest = "ATTENDEE:mailto:dave@guest.example\r\n";
    let exc_zurich = |guests: &str, summary: &str| {
        format!(
            "BEGIN:VEVENT\r\nUID:rec1\r\nSUMMARY:{summary}\r\n\
RECURRENCE-ID;TZID=Europe/Zurich:20270105T100000\r\n\
DTSTART;TZID=Europe/Zurich:20270105T120000\r\n\
DTEND;TZID=Europe/Zurich:20270105T130000\r\n\
ORGANIZER:mailto:alice@example.org\r\n{guests}END:VEVENT\r\n"
        )
    };
    let exc_utc = |guests: &str, summary: &str| {
        format!(
            "BEGIN:VEVENT\r\nUID:rec1\r\nSUMMARY:{summary}\r\n\
RECURRENCE-ID:20270105T090000Z\r\n\
DTSTART:20270105T110000Z\r\n\
DTEND:20270105T120000Z\r\n\
ORGANIZER:mailto:alice@example.org\r\n{guests}END:VEVENT\r\n"
        )
    };

    let (ours, theirs) = two_servers_with_tokens().await;
    ours.put(
        O1,
        "rec1.ics",
        &make("", two_guests, &exc_zurich(two_guests, "Moved")),
    );
    let dir = tempfile::tempdir().expect("status dir");
    let engine = VEngine::new(dir.path());
    let gate = Open(Arc::new(AtomicBool::new(false)));
    let pair = PairId::mint().expect("id");
    let go = |expect_base| run_of(&ours, &theirs, pair, expect_base);
    engine.execute(&go(false), &gate).await.expect("first");
    engine.execute(&go(true), &gate).await.expect("settle");

    // (a) UTC RECURRENCE-ID representing the same instant with guest accepted -> allowed.
    theirs.put(
        T1,
        "rec1.ics",
        &make(
            "",
            two_guests,
            &exc_utc(
                "ATTENDEE;PARTSTAT=ACCEPTED:mailto:carol@guest.example\r\nATTENDEE:mailto:dave@guest.example\r\n",
                "Moved UTC",
            ),
        ),
    );
    let r = engine
        .execute(&go(true), &gate)
        .await
        .expect("utc same instant");
    assert!(
        r.pairs[0].done.iter().all(|d| d.error.is_none()),
        "(a) UTC RECURRENCE-ID failed: {:?}",
        r.pairs[0].done
    );

    // (b) Dropping a guest from that UTC-formatted exception -> refused.
    theirs.put(
        T1,
        "rec1.ics",
        &make("", two_guests, &exc_utc(one_guest, "Guest gone")),
    );
    let r = engine
        .execute(&go(true), &gate)
        .await
        .expect("drop guest in utc exc");
    assert!(
        r.pairs[0].done.iter().any(|d| d.error.is_some()),
        "(b) dropping guest from UTC exception was allowed: {:?}",
        r.pairs[0].done
    );

    // (c) Cancelling the occurrence via EXDATE (dropping exception VEVENT, keeping master guests) -> allowed.
    theirs.put(
        T1,
        "rec1.ics",
        &make("EXDATE:20270105T090000Z\r\n", two_guests, ""),
    );
    let r = engine
        .execute(&go(true), &gate)
        .await
        .expect("cancel via exdate");
    assert!(
        r.pairs[0].done.iter().all(|d| d.error.is_none()),
        "(c) cancelling exception via EXDATE failed: {:?}",
        r.pairs[0].done
    );

    // (d) Add another exception on ours, then reset the series on theirs (dropping exception) -> allowed.
    ours.put(
        O1,
        "rec1.ics",
        &make("", two_guests, &exc_zurich(two_guests, "Moved again")),
    );
    engine.execute(&go(true), &gate).await.expect("push exc");
    theirs.put(T1, "rec1.ics", &make("", two_guests, ""));
    let r = engine
        .execute(&go(true), &gate)
        .await
        .expect("reset series");
    assert!(
        r.pairs[0].done.iter().all(|d| d.error.is_none()),
        "(d) resetting series failed: {:?}",
        r.pairs[0].done
    );

    // (e) Resetting the series AND dropping a guest from the master -> refused.
    ours.put(
        O1,
        "rec1.ics",
        &make("", two_guests, &exc_zurich(two_guests, "Moved third")),
    );
    engine.execute(&go(true), &gate).await.expect("push exc 2");
    theirs.put(T1, "rec1.ics", &make("", one_guest, ""));
    let r = engine
        .execute(&go(true), &gate)
        .await
        .expect("reset dropping master guest");
    assert!(
        r.pairs[0].done.iter().any(|d| d.error.is_some()),
        "(e) dropping master guest on reset was allowed: {:?}",
        r.pairs[0].done
    );
}

/// Gate that sets `stop` once `execute` begins (simulated via first `decide` then immediate stop).
struct StopAfterDecide {
    flag: Arc<AtomicBool>,
    armed: AtomicBool,
}

impl Gate for StopAfterDecide {
    fn stopped(&self) -> bool {
        self.flag.load(std::sync::atomic::Ordering::SeqCst)
    }
    fn stop_flag(&self) -> Arc<AtomicBool> {
        self.flag.clone()
    }
    fn decide(&self, _: &PairPlan) -> Decision {
        if self.armed.swap(false, std::sync::atomic::Ordering::SeqCst) {
            self.flag.store(true, std::sync::atomic::Ordering::SeqCst);
        }
        Decision::Execute
    }
}

#[tokio::test]
async fn after_stop_remaining_updates_send_no_get_and_log_no_error() {
    let (ours, theirs) = two_servers_with_tokens().await;
    theirs.put(T1, "u1.ics", &ics("u1", "One"));
    theirs.put(T1, "u2.ics", &ics("u2", "Two"));
    let dir = tempfile::tempdir().expect("status dir");
    let engine = VEngine::new(dir.path());
    let open = Open(Arc::new(AtomicBool::new(false)));
    let pair = PairId::mint().expect("id");
    let go = |expect_base| run_of(&ours, &theirs, pair, expect_base);
    engine.execute(&go(false), &open).await.expect("first");
    engine.execute(&go(true), &open).await.expect("settle");

    theirs.put(T1, "u1.ics", &ics("u1", "One changed"));
    theirs.put(T1, "u2.ics", &ics("u2", "Two changed"));
    ours.clear_log();
    // Run with a pre-stopped flag during execute: `Mailsafe::update_item` would still send GET/REPORT before PUT.
    let flag = Arc::new(AtomicBool::new(false));
    let gate = StopAfterDecide {
        flag,
        armed: AtomicBool::new(true),
    };
    let r = engine.execute(&go(true), &gate).await.expect("stopped run");
    assert!(matches!(r.pairs[0].outcome, Outcome::Stopped));
    let gets: Vec<_> = seen(&ours)
        .into_iter()
        .filter(|l| l.starts_with("GET ") || l.starts_with("PUT "))
        .collect();
    assert!(gets.is_empty(), "GET/PUT sent after stop: {gets:?}");
    assert!(
        r.pairs[0].done.iter().all(|d| d.error.is_none()),
        "stopped run logged errors: {:?}",
        r.pairs[0].done
    );
}

#[tokio::test]
async fn single_removal_with_limit_skips_counting_propfind_and_signin_on_count_propagates() {
    let (ours, theirs) = two_servers_with_tokens().await;
    for i in 0..20 {
        theirs.put(T1, &format!("e{i}.ics"), &ics(&format!("e{i}"), "Event"));
    }
    let dir = tempfile::tempdir().expect("status dir");
    let engine = VEngine::new(dir.path());
    let gate = Open(Arc::new(AtomicBool::new(false)));
    let pair = PairId::mint().expect("id");
    let go = |expect_base| run_of(&ours, &theirs, pair, expect_base);
    engine.execute(&go(false), &gate).await.expect("first");
    engine.execute(&go(true), &gate).await.expect("settle");

    // 1 removal with default limit (10, 10) must NOT need the counting PROPFIND.
    ours.remove(O1, "e0.ics");
    theirs.state.lock().expect("lock").fail_propfind_cal = true;
    theirs.clear_log();
    let mut run = go(true);
    run.limit = Some((10, 10));
    let plans = engine.plan(&run).await.expect("plan");
    assert_eq!(
        theirs.reads("LIST", T1),
        0,
        "1 removal should not trigger a counting PROPFIND"
    );
    assert_eq!(plans[0].ops.len(), 1);

    // 3 removals when the counting request hits SignIn must propagate Fault::SignIn.
    #[derive(Debug)]
    struct SignInOnCount {
        calls: std::sync::atomic::AtomicUsize,
        fail_after: usize,
    }
    impl calg::engine::Bearer for SignInOnCount {
        fn token(
            &self,
        ) -> std::pin::Pin<
            Box<
                dyn std::future::Future<
                        Output = Result<calg::engine::Secret, calg::engine::BearerError>,
                    > + Send
                    + '_,
            >,
        > {
            let n = self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Box::pin(async move {
                if n >= self.fail_after {
                    Err(calg::engine::BearerError::SignIn("expired".into()))
                } else {
                    Ok(calg::engine::Secret::new("tok"))
                }
            })
        }
    }
    ours.remove(O1, "e1.ics");
    ours.remove(O1, "e2.ics");
    theirs.state.lock().expect("lock").fail_propfind_cal = false;
    // Count how many bearer calls a clean plan makes before the final counting PROPFIND.
    let probe = Arc::new(SignInOnCount {
        calls: std::sync::atomic::AtomicUsize::new(0),
        fail_after: usize::MAX,
    });
    let mut probe_run = go(true);
    probe_run.limit = Some((10, 10));
    probe_run.endpoints.theirs.bearer = Some(probe.clone());
    let _ = engine.plan(&probe_run).await.expect("probe plan");
    let total_calls = probe.calls.load(std::sync::atomic::Ordering::SeqCst);
    assert!(total_calls >= 1);
    let failing = Arc::new(SignInOnCount {
        calls: std::sync::atomic::AtomicUsize::new(0),
        fail_after: total_calls - 1,
    });
    let mut signin_run = go(true);
    signin_run.limit = Some((10, 10));
    signin_run.endpoints.theirs.bearer = Some(failing);
    let e = engine
        .plan(&signin_run)
        .await
        .expect_err("SignIn during count must propagate");
    assert_eq!(e.fault, calg::engine::Fault::SignIn, "{e:?}");
}

#[tokio::test]
async fn listing_failure_ignores_sync_404_propstat_and_absolute_collection_href() {
    let (ours, theirs) = two_servers_with_tokens().await;
    theirs.put(T1, "e1.ics", &ics("e1", "One"));
    theirs.put(T1, "e2.ics", &ics("e2", "Two"));
    let dir = tempfile::tempdir().expect("status dir");
    let engine = VEngine::new(dir.path());
    let gate = Open(Arc::new(AtomicBool::new(false)));
    let pair = PairId::mint().expect("id");
    let go = |expect_base| run_of(&ours, &theirs, pair, expect_base);
    engine.execute(&go(false), &gate).await.expect("first");
    engine.execute(&go(true), &gate).await.expect("settle");

    // (1) sync-collection deletion reported as <D:propstat><D:status>404</D:status></D:propstat>.
    theirs.state.lock().expect("lock").sync_404_propstat = true;
    theirs.remove(T1, "e1.ics");
    let r = engine
        .execute(&go(true), &gate)
        .await
        .expect("sync 404 propstat");
    assert!(
        matches!(r.pairs[0].outcome, Outcome::Done),
        "sync-collection 404 propstat falsely blocked: {:?}",
        r.pairs[0].outcome
    );
    assert_eq!(ours.events(O1), ["e2.ics"]);

    // (2) Depth 1 PROPFIND with absolute collection <D:href> whose getetag propstat is 404.
    {
        let mut st = theirs.state.lock().expect("lock");
        st.sync_404_propstat = false;
        st.sync_collection = false;
        st.propfind_self_404_abs = true;
    }
    let r = engine
        .execute(&go(true), &gate)
        .await
        .expect("abs self 404");
    assert!(
        matches!(r.pairs[0].outcome, Outcome::Done),
        "absolute collection self 404 propstat falsely blocked: {:?}",
        r.pairs[0].outcome
    );
}

#[tokio::test]
async fn a_missing_status_file_on_scheduled_run_is_not_recreated_empty() {
    let (ours, theirs) = two_servers_with_markers().await;
    theirs.put(T1, "e1.ics", &ics("e1", "One"));
    let dir = tempfile::tempdir().expect("status dir");
    let engine = VEngine::new(dir.path());
    let gate = Open(Arc::new(AtomicBool::new(false)));
    let pair = PairId::mint().expect("id");
    settle(&engine, &gate, &ours, &theirs, pair).await;
    let status_file = dir.path().join(format!("{pair}.status"));
    std::fs::remove_file(&status_file).expect("remove status");
    let r = engine
        .execute(&run_of(&ours, &theirs, pair, true), &gate)
        .await
        .expect("run");
    assert!(
        matches!(
            r.pairs[0].outcome,
            Outcome::Blocked(calg::engine::Block::BaseMissing)
        ),
        "expected BaseMissing, got {:?}",
        r.pairs[0].outcome
    );
    assert!(
        !status_file.exists(),
        "missing status file was recreated empty on disk"
    );
}

#[tokio::test]
async fn expired_token_full_propfind_with_404_contenttype_before_200_etag_keeps_event_and_missing_etag_holds()
 {
    let (ours, theirs) = two_servers_with_tokens().await;
    theirs.put(T1, "e1.ics", &ics("e1", "One"));
    theirs.put(T1, "e2.ics", &ics("e2", "Two"));
    let dir = tempfile::tempdir().expect("status dir");
    let engine = VEngine::new(dir.path());
    let gate = Open(Arc::new(AtomicBool::new(false)));
    let pair = PairId::mint().expect("id");
    let go = |expect_base| run_of(&ours, &theirs, pair, expect_base);
    engine.execute(&go(false), &gate).await.expect("first");
    engine.execute(&go(true), &gate).await.expect("settle");

    // Expire theirs's sync token and return 404 getcontenttype BEFORE 200 getetag for e1.ics.
    {
        let mut st = theirs.state.lock().expect("lock");
        st.expired_before = st.rev + 1;
        st.propfind_404_ct_before_200_etag = Some("e1.ics".into());
    }
    let r = engine
        .execute(&go(true), &gate)
        .await
        .expect("expired full propfind");
    assert!(
        matches!(r.pairs[0].outcome, Outcome::Done),
        "expected Done, got {:?}",
        r.pairs[0].outcome
    );
    assert_eq!(
        ours.events(O1),
        ["e1.ics", "e2.ics"],
        "e1.ics was dropped and deleted opposite!"
    );

    // Now return 200 getcontenttype BEFORE 404 getetag: missing usable ETag must hold as Incomplete.
    {
        let mut st = theirs.state.lock().expect("lock");
        st.propfind_404_ct_before_200_etag = None;
        st.propfind_200_ct_before_404_etag = Some("e1.ics".into());
        st.sync_collection = false;
    }
    let r2 = engine
        .execute(&go(true), &gate)
        .await
        .expect("missing etag full propfind");
    assert!(
        matches!(
            r2.pairs[0].outcome,
            Outcome::Blocked(calg::engine::Block::Incomplete(_))
        ),
        "expected Incomplete for missing usable ETag, got {:?}",
        r2.pairs[0].outcome
    );
    assert_eq!(
        ours.events(O1),
        ["e1.ics", "e2.ics"],
        "missing usable ETag must never delete the opposite event"
    );
}

#[tokio::test]
async fn expired_token_etag_only_change_on_ours_does_not_overwrite_provider_edit() {
    let (ours, theirs) = two_servers_with_tokens().await;
    let orig = ics("e1", "Original");
    theirs.put(T1, "e1.ics", &orig);
    let dir = tempfile::tempdir().expect("status dir");
    let engine = VEngine::new(dir.path());
    let gate = Open(Arc::new(AtomicBool::new(false)));
    let pair = PairId::mint().expect("id");
    let go = |expect_base| run_of(&ours, &theirs, pair, expect_base);
    engine.execute(&go(false), &gate).await.expect("first");
    engine.execute(&go(true), &gate).await.expect("settle");

    // Expire our sync token, bump only our ETag with identical ICS text, and edit on provider.
    {
        let mut st = ours.state.lock().expect("lock");
        st.expired_before = st.rev + 1;
    }
    ours.put(O1, "e1.ics", &orig);
    theirs.put(T1, "e1.ics", &ics("e1", "Provider edit"));

    let r = engine.execute(&go(true), &gate).await.expect("run");
    assert!(
        matches!(r.pairs[0].outcome, Outcome::Done),
        "expected Done, got {:?}",
        r.pairs[0].outcome
    );
    assert!(
        r.pairs[0].done.iter().any(|d| d.planned.uid == "e1"
            && d.planned.flow == Flow::In
            && d.planned.op == Op::Change),
        "expected ordinary one-sided inbound change, got {:?}",
        r.pairs[0].done
    );
    let our_text = ours.state.lock().expect("lock").cals[0].1.items["e1.ics"]
        .1
        .clone();
    let their_text = theirs.state.lock().expect("lock").cals[0].1.items["e1.ics"]
        .1
        .clone();
    assert!(
        our_text.contains("Provider edit"),
        "ours did not receive provider edit: {our_text}"
    );
    assert!(
        their_text.contains("Provider edit"),
        "provider edit was overwritten by unchanged text: {their_text}"
    );
}

#[tokio::test]
async fn changed_collection_href_spelling_is_carried_over_and_unmigratable_status_stops_pair() {
    let (ours, theirs) = two_servers_with_markers().await;
    theirs.put(T1, "e1.ics", &ics("e1", "One"));
    let dir = tempfile::tempdir().expect("status dir");
    let engine = VEngine::new(dir.path());
    let gate = Open(Arc::new(AtomicBool::new(false)));
    let pair = PairId::mint().expect("id");
    settle(&engine, &gate, &ours, &theirs, pair).await;

    // Rediscovery drops the trailing slash on theirs AND a new event changes the marker.
    theirs.state.lock().expect("lock").cals[0].0 = "/dav/cal/t1".into();
    theirs.put("/dav/cal/t1", "e2.ics", &ics("e2", "Two"));
    let r = engine
        .execute(&run_of(&ours, &theirs, pair, true), &gate)
        .await
        .expect("run after trailing slash change");
    assert!(
        matches!(r.pairs[0].outcome, Outcome::Done),
        "expected Done after trailing-slash spelling change, got {:?}",
        r.pairs[0].outcome
    );
    assert!(
        ours.events(O1).contains(&"e2.ics".to_owned()),
        "e2.ics did not sync after trailing-slash spelling change"
    );

    // Now test an unmigratable status file: same PairId points at a completely different calendar T2,
    // alongside a second healthy pair in the same Run.
    let o2 = "/dav/cal/o2/";
    let t2 = "/dav/cal/t2/";
    let o3 = "/dav/cal/o3/";
    let t3 = "/dav/cal/t3/";
    ours.state.lock().expect("lock").cals.push((
        o2.into(),
        Cal {
            name: "O2".into(),
            ..Cal::default()
        },
    ));
    ours.state.lock().expect("lock").cals.push((
        o3.into(),
        Cal {
            name: "O3".into(),
            ..Cal::default()
        },
    ));
    theirs.state.lock().expect("lock").cals.push((
        t2.into(),
        Cal {
            name: "T2".into(),
            ..Cal::default()
        },
    ));
    theirs.state.lock().expect("lock").cals.push((
        t3.into(),
        Cal {
            name: "T3".into(),
            ..Cal::default()
        },
    ));
    theirs.put(t3, "h1.ics", &ics("h1", "Healthy"));
    let healthy_pair = PairId::mint().expect("id");
    let run = Run {
        connection: ConnectionId::mint().expect("id"),
        endpoints: Endpoints {
            ours: ours.access(Start::Home, HOME),
            theirs: theirs.access(Start::Home, HOME),
        },
        pairs: vec![
            PairRun {
                pair,
                ours_href: O1.into(),
                ours_name: "o1".into(),
                theirs_href: t2.into(),
                expect_base: true,
            },
            PairRun {
                pair: healthy_pair,
                ours_href: o3.into(),
                ours_name: "o3".into(),
                theirs_href: t3.into(),
                expect_base: false,
            },
        ],
        winner: Winner::Ours,
        allow_empty: false,
        limit: Some((10, 10)),
    };
    let r2 = engine.execute(&run, &gate).await.expect("mixed run");
    assert!(
        matches!(r2.pairs[0].outcome, Outcome::Blocked(calg::engine::Block::Stopped(ref why)) if !why.is_empty()),
        "expected mismatched status pair to stop with a readable reason, got {:?}",
        r2.pairs[0].outcome
    );
    assert!(
        matches!(r2.pairs[1].outcome, Outcome::Done),
        "healthy sibling pair must still finish, got {:?}",
        r2.pairs[1].outcome
    );
    assert!(ours.events(o3).contains(&"h1.ics".to_owned()));
}

#[tokio::test]
async fn collection_self_403_optional_property_does_not_block_full_listing() {
    let (ours, theirs) = two_servers_with_tokens().await;
    theirs.state.lock().expect("lock").sync_collection = false;
    theirs.put(T1, "e1.ics", &ics("e1", "One"));
    let dir = tempfile::tempdir().expect("status dir");
    let engine = VEngine::new(dir.path());
    let gate = Open(Arc::new(AtomicBool::new(false)));
    let pair = PairId::mint().expect("id");
    let go = |expect_base| run_of(&ours, &theirs, pair, expect_base);
    engine.execute(&go(false), &gate).await.expect("first");
    engine.execute(&go(true), &gate).await.expect("settle");

    theirs.state.lock().expect("lock").propfind_self_403_opt = true;
    let plans = engine.plan(&go(true)).await.expect("plan");
    assert!(
        plans[0].blocked.is_none(),
        "403 on optional property of collection itself falsely blocked plan: {:?}",
        plans[0].blocked
    );
    let r = engine.execute(&go(true), &gate).await.expect("execute");
    assert!(
        matches!(r.pairs[0].outcome, Outcome::Done),
        "403 on optional property of collection itself falsely blocked execute: {:?}",
        r.pairs[0].outcome
    );
}

#[tokio::test]
async fn folded_attendee_property_name_on_server_scheduled_meeting_is_marked_client() {
    let (ours, theirs) = two_servers_with_tokens().await;
    let initial = ics("fold1", "Board").replace(
        "END:VEVENT",
        "ORGANIZER:mailto:alice@example.org\r\n\
         ATTENDEE:mailto:bob@guest.example\r\n\
         END:VEVENT",
    );
    ours.put(O1, "fold1.ics", &initial);
    let dir = tempfile::tempdir().expect("status dir");
    let engine = VEngine::new(dir.path());
    let gate = Open(Arc::new(AtomicBool::new(false)));
    let pair = PairId::mint().expect("id");
    let go = |expect_base| run_of(&ours, &theirs, pair, expect_base);
    engine.execute(&go(false), &gate).await.expect("first");
    engine.execute(&go(true), &gate).await.expect("settle");

    // Outside adds a new guest with a valid RFC 5545 fold splitting the property name.
    let edited = ics("fold1", "Board").replace(
        "END:VEVENT",
        "ORGANIZER:mailto:alice@example.org\r\n\
         ATTENDEE:mailto:bob@guest.example\r\n\
         ATTEN\r\n DEE:mailto:new@example.org\r\n\
         END:VEVENT",
    );
    theirs.put(T1, "fold1.ics", &edited);

    let r = engine.execute(&go(true), &gate).await.expect("execute");
    assert!(matches!(r.pairs[0].outcome, Outcome::Done));
    assert!(
        r.pairs[0].done.iter().all(|d| d.error.is_none()),
        "unexpected error: {:?}",
        r.pairs[0].done
    );
    let stored = ours.state.lock().expect("lock").cals[0].1.items["fold1.ics"]
        .1
        .clone();
    for line in stored.split("\r\n") {
        assert!(line.len() <= 75, "line exceeds 75 octets: {line:?}");
    }
    let flat = stored.replace("\r\n ", "");
    assert!(
        flat.contains("ATTENDEE;SCHEDULE-AGENT=CLIENT:mailto:new@example.org"),
        "folded ATTENDEE was missed and left unmarked: {flat}"
    );
    assert!(
        !flat.contains("ORGANIZER;SCHEDULE-AGENT=CLIENT"),
        "ORGANIZER must remain server-scheduled: {flat}"
    );
}

#[tokio::test]
async fn refused_edit_with_parentheses_in_uid_is_recorded_as_held_error() {
    let (ours, theirs) = two_servers_with_markers().await;
    let uid = "work(1)@example.org";
    let initial = ics(uid, "Parens meeting").replace(
        "END:VEVENT",
        "ORGANIZER:mailto:alice@example.org\r\n\
         ATTENDEE:mailto:carol@guest.example\r\n\
         ATTENDEE:mailto:dave@guest.example\r\n\
         END:VEVENT",
    );
    ours.put(O1, "parens.ics", &initial);
    let dir = tempfile::tempdir().expect("status dir");
    let engine = VEngine::new(dir.path());
    let gate = Open(Arc::new(AtomicBool::new(false)));
    let pair = PairId::mint().expect("id");
    settle(&engine, &gate, &ours, &theirs, pair).await;

    let without_carol = ics(uid, "Parens meeting").replace(
        "END:VEVENT",
        "ORGANIZER:mailto:alice@example.org\r\n\
         ATTENDEE:mailto:dave@guest.example\r\n\
         END:VEVENT",
    );
    theirs.put(T1, "parens.ics", &without_carol);
    let r = engine
        .execute(&run_of(&ours, &theirs, pair, true), &gate)
        .await
        .expect("execute");
    assert!(
        matches!(r.pairs[0].outcome, Outcome::Done),
        "expected Done with held item error, got {:?}",
        r.pairs[0].outcome
    );
    assert!(
        r.pairs[0]
            .done
            .iter()
            .any(|d| d.planned.uid == uid && d.error.is_some() && d.held),
        "refused edit for UID with parentheses was not recorded as a held error: {:?}",
        r.pairs[0].done
    );
}

#[tokio::test]
async fn preview_leaves_out_unreadable_provider_calendar_even_when_ours_does_not_exist_yet() {
    let o2 = "/dav/cal/o2/";
    let t2 = "/dav/cal/t2/";
    let ours = serve(&[(O1, "O1")]).await;
    let theirs = serve(&[(T1, "T1"), (t2, "T2")]).await;
    theirs.put(T1, "e1.ics", &ics("e1", "Healthy"));
    theirs
        .state
        .lock()
        .expect("lock")
        .fail_propfind_cals
        .push(t2.into());
    let dir = tempfile::tempdir().expect("status dir");
    let engine = VEngine::new(dir.path());
    let p1 = PairId::mint().expect("p1");
    let p2 = PairId::mint().expect("p2");
    let ep = Endpoints {
        ours: ours.access(Start::Home, HOME),
        theirs: theirs.access(Start::Home, HOME),
    };
    let run = Run {
        connection: ConnectionId::mint().expect("conn"),
        endpoints: ep.clone(),
        pairs: vec![
            PairRun {
                pair: p1,
                ours_href: O1.into(),
                ours_name: "o1".into(),
                theirs_href: T1.into(),
                expect_base: false,
            },
            PairRun {
                pair: p2,
                ours_href: o2.into(),
                ours_name: "o2".into(),
                theirs_href: t2.into(),
                expect_base: false,
            },
        ],
        winner: Winner::Ours,
        allow_empty: true,
        limit: None,
    };
    let plans = engine
        .plan(&run)
        .await
        .expect("unreadable provider calendar must not abort preview for healthy calendar");
    assert_eq!(plans.len(), 2);
    assert!(plans[0].blocked.is_none(), "{:?}", plans[0].blocked);
    assert_eq!(plans[0].ops.len(), 1);
    assert_eq!(plans[0].ops[0].uid, "e1");
    assert!(
        matches!(plans[1].blocked, Some(calg::engine::Block::Failed(_))),
        "expected Failed block on unreadable calendar, got {:?}",
        plans[1].blocked
    );

    // Auth refusal (401) must still fail the whole preview with Fault::Login.
    {
        let mut st = theirs.state.lock().expect("lock");
        st.fail_propfind_cals.clear();
        st.unauth_propfind_cals.push(t2.into());
    }
    let err = engine
        .plan(&run)
        .await
        .expect_err("401 must still fail preview");
    assert_eq!(err.fault, calg::engine::Fault::Login, "{err:?}");
}

#[tokio::test]
async fn norm_href_keeps_reserved_escapes_distinct_and_handles_invalid_multibyte_percent() {
    assert_ne!(norm_href("/work%2F/"), norm_href("/work/"));
    assert_eq!(norm_href("/work%2F/"), "/work%2F");
    assert_eq!(norm_href("/work/"), "/work");
    assert_eq!(norm_href("/work%2f/"), "/work%2F");
    assert_eq!(norm_href("/work%7e1/"), "/work~1");
    assert_eq!(norm_href("/work%41%30%2d%2e%5f%7e/"), "/workA0-._~");
    assert_eq!(norm_href("/work%20a%3a%40/"), "/work%20a:@");
    assert_eq!(norm_href("/dav/%€/"), "/dav/%€");
    assert_eq!(norm_href("/dav/%"), "/dav/%");
    assert_eq!(norm_href("/dav/%2€"), "/dav/%2€");

    // End-to-end: history recorded for `/dav/cal/work%2F/` must NOT apply to `/dav/cal/work/`
    // and must NOT delete `e1.ics` from ours.
    let work_slash = "/dav/cal/work%2F/";
    let work_plain = "/dav/cal/work/";
    let ours = serve(&[(O1, "O1")]).await;
    let theirs = serve(&[(work_slash, "WorkSlash"), (work_plain, "Work")]).await;
    ours.state.lock().expect("lock").ctag = true;
    theirs.state.lock().expect("lock").ctag = true;
    theirs.put(work_slash, "e1.ics", &ics("e1", "Slash event"));

    let dir = tempfile::tempdir().expect("status dir");
    let engine = VEngine::new(dir.path());
    let gate = Open(Arc::new(AtomicBool::new(false)));
    let pair = PairId::mint().expect("pair");
    let ep = Endpoints {
        ours: ours.access(Start::Home, HOME),
        theirs: theirs.access(Start::Home, HOME),
    };
    let run_for = |theirs_href: &str, expect_base: bool| Run {
        connection: ConnectionId::mint().expect("conn"),
        endpoints: ep.clone(),
        pairs: vec![PairRun {
            pair,
            ours_href: O1.into(),
            ours_name: "o1".into(),
            theirs_href: theirs_href.into(),
            expect_base,
        }],
        winner: Winner::Ours,
        allow_empty: false,
        limit: None,
    };

    let r1 = engine
        .execute(&run_for(work_slash, false), &gate)
        .await
        .expect("first sync");
    assert!(matches!(r1.pairs[0].outcome, Outcome::Done));
    assert_eq!(ours.events(O1), ["e1.ics"]);

    let r2 = engine
        .execute(&run_for(work_plain, true), &gate)
        .await
        .expect("second sync against distinct calendar");
    assert!(
        matches!(
            r2.pairs[0].outcome,
            Outcome::Blocked(calg::engine::Block::Stopped(_))
        ),
        "expected Stopped for different calendar address, got {:?}",
        r2.pairs[0].outcome
    );
    assert_eq!(
        ours.events(O1),
        ["e1.ics"],
        "events must not be deleted by another calendar's history"
    );
}

#[tokio::test]
async fn legacy_status_hash_before_folded_client_counts_as_unchanged() {
    let (ours, theirs) = two_servers_with_tokens().await;
    let folded_raw = ics("f1", "Board").replace(
        "END:VEVENT",
        "ORGANIZER;SCHEDULE-AGENT=CLIENT:mailto:alice@example.org\r\n\
         ATTEN\r\n DEE:mailto:bob@guest.example\r\n\
         END:VEVENT",
    );
    ours.put(O1, "f1.ics", &folded_raw);

    let dir = tempfile::tempdir().expect("status dir");
    let engine = VEngine::new(dir.path());
    let gate = Open(Arc::new(AtomicBool::new(false)));
    let pair = PairId::mint().expect("pair");
    let go = |expect_base| run_of(&ours, &theirs, pair, expect_base);

    engine.execute(&go(false), &gate).await.expect("first");
    engine.execute(&go(true), &gate).await.expect("settle");

    // Rewrite the recorded hash to the hash of the raw text (before CLIENT was inserted into folded lines).
    let status_path = dir.path().join(format!("{pair}.status"));
    let legacy_hash = vstorage::base::Item::from(folded_raw.clone())
        .hash()
        .to_string();
    let conn = sqlite::Connection::open(&status_path).expect("open status");
    let mut st = conn
        .prepare("UPDATE items SET hash = ? WHERE ident = 'f1'")
        .expect("prepare");
    st.bind((1, legacy_hash.as_str())).expect("bind");
    st.next().expect("update hash");
    drop(st);
    drop(conn);

    // Expire our sync token and bump only our ETag with identical raw ICS text.
    {
        let mut st = ours.state.lock().expect("lock");
        st.expired_before = st.rev + 1;
    }
    ours.put(O1, "f1.ics", &folded_raw);

    // (a) Plan sees no changes when recorded hash matches the raw text as read.
    let plans = engine.plan(&go(true)).await.expect("plan");
    assert!(
        plans[0].ops.is_empty(),
        "legacy raw hash caused spurious ops: {:?}",
        plans[0].ops
    );

    // (b) An edit on theirs is an ordinary one-sided inbound change, not a conflict.
    let updated = folded_raw.replace("SUMMARY:Board", "SUMMARY:Board updated");
    theirs.put(T1, "f1.ics", &updated);
    let r = engine.execute(&go(true), &gate).await.expect("execute");
    assert!(
        matches!(r.pairs[0].outcome, Outcome::Done),
        "expected Done, got {:?}",
        r.pairs[0].outcome
    );
    assert!(
        r.pairs[0].done.iter().any(|d| d.planned.uid == "f1"
            && d.planned.flow == Flow::In
            && d.planned.op == Op::Change),
        "expected one-sided inbound Change, got {:?}",
        r.pairs[0].done
    );
    assert!(
        r.pairs[0].done.iter().all(|d| d.planned.op != Op::Conflict),
        "legacy raw hash must not trigger a conflict: {:?}",
        r.pairs[0].done
    );
    let our_text = ours.state.lock().expect("lock").cals[0].1.items["f1.ics"]
        .1
        .clone();
    let their_text = theirs.state.lock().expect("lock").cals[0].1.items["f1.ics"]
        .1
        .clone();
    assert!(our_text.contains("Board updated"), "{our_text}");
    assert!(their_text.contains("Board updated"), "{their_text}");
}

#[tokio::test]
async fn status_file_with_hot_sqlite_journal_recovers_on_plan_and_execute() {
    let (ours, theirs) = two_servers_with_markers().await;
    theirs.put(T1, "e1.ics", &ics("e1", "One"));
    let dir = tempfile::tempdir().expect("status dir");
    let engine = VEngine::new(dir.path());
    let gate = Open(Arc::new(AtomicBool::new(false)));
    let pair = PairId::mint().expect("pair");
    settle(&engine, &gate, &ours, &theirs, pair).await;

    let status_path = dir.path().join(format!("{pair}.status"));
    let journal_path = dir.path().join(format!("{pair}.status-journal"));

    // Simulate a crash leaving a hot rollback journal beside the status file.
    // Shrink the page cache and touch enough rows to force SQLite to flush dirty pages and a real
    // rollback journal header/body to disk before committing.
    let snap_dir = tempfile::tempdir().expect("snap dir");
    let snap_db = snap_dir.path().join("status.db");
    let snap_journal = snap_dir.path().join("status.db-journal");
    {
        let conn = sqlite::Connection::open(&status_path).expect("open status");
        conn.execute(
            "PRAGMA journal_mode = DELETE; PRAGMA synchronous = FULL; PRAGMA cache_size = 2;",
        )
        .expect("pragma");
        conn.execute("BEGIN IMMEDIATE;").expect("begin");
        for i in 0..40 {
            let mut st = conn
                .prepare("INSERT INTO items (ident, mapping_uid, hash, href_a, etag_a, href_b, etag_b) VALUES (?, 1, 'h', ?, 'e', ?, 'e')")
                .expect("prepare");
            let id = format!("pad-{i}-{}", "x".repeat(250));
            let ha = format!("/dav/cal/o1/pad-{i}.ics");
            let hb = format!("/dav/cal/t1/pad-{i}.ics");
            st.bind((1, id.as_str())).expect("bind");
            st.bind((2, ha.as_str())).expect("bind");
            st.bind((3, hb.as_str())).expect("bind");
            st.next().expect("insert");
        }
        conn.execute("DELETE FROM items WHERE ident = 'e1';")
            .expect("delete e1");
        let meta = std::fs::metadata(&journal_path).expect("hot journal exists");
        assert!(meta.len() > 512, "hot journal must contain spilled pages");
        std::fs::copy(&status_path, &snap_db).expect("snap db");
        std::fs::copy(&journal_path, &snap_journal).expect("snap journal");
        conn.execute("ROLLBACK").expect("rollback");
    }
    std::fs::copy(&snap_db, &status_path).expect("restore db");
    std::fs::copy(&snap_journal, &journal_path).expect("restore hot journal");
    assert!(journal_path.exists(), "hot journal must be in place");

    theirs.put(T1, "e2.ics", &ics("e2", "Two"));

    // Preview recovers on a copy without blocking and without touching the original hot journal.
    let plans = engine
        .plan(&run_of(&ours, &theirs, pair, true))
        .await
        .expect("plan");
    assert!(
        plans[0].blocked.is_none(),
        "hot journal blocked preview: {:?}",
        plans[0].blocked
    );
    assert!(
        plans[0]
            .ops
            .iter()
            .any(|o| o.uid == "e2" && o.op == Op::Add),
        "expected Add e2, got {:?}",
        plans[0].ops
    );
    assert!(
        plans[0].ops.iter().all(|o| o.uid != "e1"),
        "e1 should remain in recovered status, got {:?}",
        plans[0].ops
    );
    assert!(
        journal_path.exists(),
        "preview must not modify the real status file or remove its journal"
    );

    // Execute recovers in place and completes normally.
    let r = engine
        .execute(&run_of(&ours, &theirs, pair, true), &gate)
        .await
        .expect("execute");
    assert!(
        matches!(r.pairs[0].outcome, Outcome::Done),
        "expected Done after hot journal recovery, got {:?}",
        r.pairs[0].outcome
    );
    assert_eq!(ours.events(O1), ["e1.ics", "e2.ics"]);
}

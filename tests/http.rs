//! The page's API over real HTTP, on a real PostgreSQL and the scripted engine, with a small identity provider of
//! our own for the sign-in (authorization code with PKCE, public client).

mod idp;
mod pg;

use std::{
    io::{BufRead, BufReader},
    sync::Arc,
    time::Duration,
};

use cal::convention::agent::Context;
use cal::convention::envelope::{Actor, Cause};
use cal::convention::external::External;
use cal::slots::g::{Candidate, ConnectionState, Flow, Op, PairState, Planned, Provider};
use calg::auth::{Auth, Oidc};
use calg::engine::Scripted;
use calg::grants::Grants;
use calg::http::{self, App};
use calg::record::Record;
use calg::service::{EndpointError, Intent, NoServers, Service, Settings, Wiring};
use serde_json::{Value, json};

fn cx(key: &str) -> Context {
    let o = External::new("test", "http", key).expect("external");
    Context {
        actor: Actor::Outside(o.clone()),
        cause: Cause::Outside(o),
        run: None,
        key: cal::convention::agent::IdempotencyKey::new(key).expect("key"),
    }
}

// ---- a blocking client ---------------------------------------------------------------------------

struct Reply {
    status: u16,
    headers: Vec<(String, String)>,
    body: String,
}

impl Reply {
    fn json(&self) -> Value {
        serde_json::from_str(&self.body).unwrap_or_else(|e| panic!("json: {e}: {}", self.body))
    }
    fn header(&self, name: &str) -> Option<String> {
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.clone())
    }
}

async fn call(
    method: &str,
    url: String,
    headers: Vec<(String, String)>,
    body: Option<Value>,
) -> Reply {
    let method = method.to_owned();
    tokio::task::spawn_blocking(move || {
        // Redirects and error statuses are answers the tests look at.
        let agent: ureq::Agent = ureq::Agent::config_builder()
            .max_redirects(0)
            .timeout_global(Some(Duration::from_secs(30)))
            .http_status_as_error(false)
            .allow_non_standard_methods(true)
            .build()
            .into();
        let mut req = ureq::http::Request::builder()
            .method(method.as_str())
            .uri(&url);
        for (k, v) in &headers {
            req = req.header(k, v);
        }
        let res = match body {
            Some(b) => agent.run(
                req.header("Content-Type", "application/json")
                    .body(b.to_string())
                    .expect("request"),
            ),
            None => agent.run(req.body(()).expect("request")),
        };
        let mut r = match res {
            Ok(r) => r,
            Err(e) => panic!("{method} {url}: {e}"),
        };
        let status = r.status().as_u16();
        let headers = r
            .headers()
            .iter()
            .map(|(n, v)| (n.as_str().to_owned(), v.to_str().unwrap_or("").to_owned()))
            .collect();
        Reply {
            status,
            headers,
            body: r.body_mut().read_to_string().unwrap_or_default(),
        }
    })
    .await
    .expect("client")
}

/// No servers (the scripted engine needs none), but the person's sign-in is the real one.
struct WithGrants(Arc<Grants>);

impl Wiring for WithGrants {
    async fn endpoints(
        &self,
        person: &str,
        conn: &calg::record::ConnRow,
    ) -> Result<calg::engine::Endpoints, EndpointError> {
        NoServers.endpoints(person, conn).await
    }
    async fn signin(&self, person: &cal::id::PersonId) -> Option<String> {
        self.0.needs_signin(person).await
    }
    fn home(&self, person: &str) -> String {
        NoServers.home(person)
    }
}

struct World {
    base: String,
    idp: String,
    provider: idp::Idp,
    svc: Service<Arc<Scripted>, WithGrants>,
    engine: Arc<Scripted>,
    rec: Record,
    grants: Arc<Grants>,
    _keys: tempfile::TempDir,
    _pg: pg::Pg,
}

/// The key that seals the kept sign-ins: 32 bytes, in a file of the credentials directory.
const GRANT_KEY: &str = "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8=";

fn grants_of(rec: &Record, auth: &Arc<Auth>) -> (Arc<Grants>, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("credentials directory");
    std::fs::write(dir.path().join("grant-key"), format!("{GRANT_KEY}\n")).expect("key file");
    (
        Arc::new(Grants::new(
            rec.clone(),
            auth.clone(),
            dir.path().join("grant-key"),
        )),
        dir,
    )
}

async fn world(db: &str) -> World {
    let pg = pg::Pg::start();
    let rec = pg.record(db).await;
    let engine = Arc::new(Scripted::default());
    let provider = idp::start_mail("alice", "alice@corbet.example").await;
    let idp = provider.base.clone();
    let l = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let base = format!("http://{}", l.local_addr().expect("addr"));
    let auth = Auth::new(
        Some(Oidc {
            issuer: idp.clone(),
            client_id: "calg-page".into(),
            public_url: base.clone(),
        }),
        rec.clone(),
    )
    // a key set is read again at once for an unknown kid, so a rotation shows in the test
    .keys_reread(Duration::ZERO);
    let auth = Arc::new(auth);
    let (grants, keys) = grants_of(&rec, &auth);
    let svc = Service::new(
        rec.clone(),
        engine.clone(),
        WithGrants(grants.clone()),
        Settings {
            timers: false,
            ..Settings::default()
        },
    );
    let app = http::router(App {
        svc: svc.clone(),
        auth,
        grants: Some(grants.clone()),
        origin: base.clone(),
    });
    tokio::spawn(async move { axum::serve(l, app).await });
    World {
        base,
        idp,
        provider,
        svc,
        engine,
        rec,
        grants,
        _keys: keys,
        _pg: pg,
    }
}

/// The sign-in up to and including calg's callback; returns the callback's answer.
async fn callback_reply(w: &World) -> Reply {
    let r = call("GET", format!("{}/auth/login", w.base), vec![], None).await;
    assert_eq!(r.status, 303, "login redirects");
    let to = r.header("location").expect("location");
    assert!(to.starts_with(&w.idp), "to the identity provider: {to}");
    assert!(to.contains("code_challenge="), "{to}");
    let r = call("GET", to, vec![], None).await;
    let back = r.header("location").expect("back to calg");
    assert!(back.starts_with(&format!("{}/auth/callback", w.base)));
    call("GET", back, vec![], None).await
}

/// The whole sign-in through the identity provider; returns the cookie header value.
async fn sign_in(w: &World) -> String {
    let r = callback_reply(w).await;
    assert_eq!(r.status, 303);
    let set = r.header("set-cookie").expect("a session cookie");
    for flag in ["HttpOnly", "Secure", "SameSite=Strict"] {
        assert!(set.contains(flag), "the cookie is {flag}: {set}");
    }
    set.split(';').next().expect("pair").to_owned()
}

fn h(cookie: &str, origin: &str) -> Vec<(String, String)> {
    vec![
        ("Cookie".into(), cookie.into()),
        ("Origin".into(), origin.into()),
    ]
}

fn plan(pair: &str, uid: &str, flow: Flow, op: Op, title: &str) -> Planned {
    Planned {
        pair: pair.parse_pair(),
        uid: uid.into(),
        flow,
        op,
        title: title.into(),
        detail: String::new(),
    }
}

trait ParsePair {
    fn parse_pair(&self) -> cal::id::PairId;
}
impl ParsePair for str {
    fn parse_pair(&self) -> cal::id::PairId {
        cal::id::PairId::parse(self).expect("pair id")
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sign_in_session_origin_and_the_whole_walk_through_a_first_run() {
    let w = world("http1").await;
    let alice = w.rec.person("alice").await.expect("person");
    for n in ["work", "home"] {
        w.rec
            .add_our_calendar(&alice, n, &format!("/cal/alice/{n}/"), "own", true)
            .await
            .expect("calendar");
    }
    let ours = w.rec.our_calendars(&alice).await.expect("ours");
    let id_of = |n: &str| ours.iter().find(|c| c.name == n).expect("cal").id;
    let conn = w
        .svc
        .propose(
            &cx("h1"),
            &alice,
            Provider::Icloud,
            "alice@icloud.example",
            Some(External::new("file", "secret", "alice-icloud").expect("ext")),
            vec![Candidate {
                ours: id_of("work"),
                theirs: External::new("caldav", "calendar", "/theirs/work/").expect("ext"),
            }],
        )
        .await
        .expect("propose");

    // not signed in: 401 as Problem Details; no password route exists
    let r = call("GET", format!("{}/api/me", w.base), vec![], None).await;
    assert_eq!(r.status, 401);
    assert_eq!(
        r.header("content-type").as_deref(),
        Some("application/problem+json")
    );
    assert_eq!(r.json()["type"], "unauthorized");
    for path in ["/auth/password", "/api/login", "/login"] {
        let r = call(
            "POST",
            format!("{}{path}", w.base),
            vec![],
            Some(json!({"password": "x"})),
        )
        .await;
        assert!(
            r.status == 404 || r.status == 405,
            "{path}: no password route ({})",
            r.status
        );
    }

    let cookie = sign_in(&w).await;
    let me = call(
        "GET",
        format!("{}/api/me", w.base),
        h(&cookie, &w.base),
        None,
    )
    .await;
    assert_eq!(me.status, 200);
    let m = me.json();
    assert_eq!(m["person"], "alice");
    assert_eq!(m["connections"][0]["state"], "proposed");
    assert_eq!(
        m["hold_rule"],
        json!({"max_removals": 10, "max_percent": 10})
    );
    assert_eq!(m["pairs"].as_array().expect("pairs").len(), 1);
    let pair = m["pairs"][0]["id"].as_str().expect("id").to_owned();
    let cid = conn.id.to_string();

    // a write from another origin is refused, with or without the cookie
    let r = call(
        "POST",
        format!("{}/api/connections/{cid}/confirm", w.base),
        h(&cookie, "https://evil.example"),
        None,
    )
    .await;
    assert_eq!(
        (r.status, r.json()["type"].clone()),
        (403, json!("forbidden-origin"))
    );
    let r = call(
        "POST",
        format!("{}/api/connections/{cid}/confirm", w.base),
        vec![("Cookie".into(), cookie.clone())],
        None,
    )
    .await;
    assert_eq!(r.status, 403, "no Origin header, no write");

    // confirm: a preview, nothing written
    w.engine.seed(
        &conn.id,
        vec![
            plan(&pair, "u1", Flow::In, Op::Add, "Dentist"),
            plan(&pair, "u2", Flow::Out, Op::Add, "Standup"),
            plan(&pair, "u3", Flow::Out, Op::Conflict, "Budget"),
        ],
    );
    let r = call(
        "POST",
        format!("{}/api/connections/{cid}/confirm", w.base),
        h(&cookie, &w.base),
        None,
    )
    .await;
    assert_eq!(r.status, 200, "{}", r.body);
    let p = r.json();
    assert_eq!(p["intent"], "confirm");
    assert_eq!(p["first_run"], true);
    assert_eq!(
        p["pairs"][0]["in"],
        json!({"add": 1, "change": 0, "remove": 0})
    );
    assert_eq!(
        p["pairs"][0]["out"],
        json!({"add": 1, "change": 0, "remove": 0})
    );
    assert_eq!(p["pairs"][0]["conflicts"][0]["title"], "Budget");
    assert_eq!(p["pairs"][0]["conflicts"][0]["loser"], "theirs");
    let preview = p["id"].as_str().expect("id").to_owned();
    let me = call(
        "GET",
        format!("{}/api/me", w.base),
        h(&cookie, &w.base),
        None,
    )
    .await;
    assert_eq!(
        me.json()["connections"][0]["state"],
        "proposed",
        "a preview changes nothing"
    );
    assert!(w.engine.executed().is_empty());

    // the first run needs the winner named
    let r = call(
        "POST",
        format!("{}/api/previews/{preview}/execute", w.base),
        h(&cookie, &w.base),
        Some(json!({})),
    )
    .await;
    assert_eq!(r.status, 400, "{}", r.body);

    // the plan changes between preview and click: 409 with the new preview
    w.engine.seed(
        &conn.id,
        vec![plan(&pair, "u1", Flow::In, Op::Add, "Dentist")],
    );
    let r = call(
        "POST",
        format!("{}/api/previews/{preview}/execute", w.base),
        h(&cookie, &w.base),
        Some(json!({"winner": "ours"})),
    )
    .await;
    assert_eq!(r.status, 409, "{}", r.body);
    let ch = r.json();
    assert_eq!(ch["type"], "preview-changed");
    assert_eq!(ch["preview"]["pairs"][0]["out"]["add"], 0, "the new plan");
    assert!(
        w.engine.executed().is_empty(),
        "nothing ran on a changed plan"
    );
    let preview = ch["preview"]["id"].as_str().expect("new id").to_owned();

    // now it runs
    let r = call(
        "POST",
        format!("{}/api/previews/{preview}/execute", w.base),
        h(&cookie, &w.base),
        Some(json!({"winner": "theirs"})),
    )
    .await;
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(r.json()["state"], "live");
    let me = call(
        "GET",
        format!("{}/api/me", w.base),
        h(&cookie, &w.base),
        None,
    )
    .await;
    assert_eq!(me.json()["pairs"][0]["state"], "live");

    // the traffic: the item row, and the state rows the page reloads on
    let rows = call(
        "GET",
        format!("{}/api/activity", w.base),
        h(&cookie, &w.base),
        None,
    )
    .await
    .json();
    let rows = rows.as_array().expect("rows");
    let item = rows.iter().find(|r| r["op"] == "add").expect("the add");
    assert_eq!(
        (item["title"].as_str(), item["direction"].as_str()),
        (Some("Dentist"), Some("in"))
    );
    assert!(rows.iter().any(|r| r["op"] == "state"));

    // stop is safe to repeat; STOP ALL too
    for _ in 0..2 {
        let r = call(
            "POST",
            format!("{}/api/connections/{cid}/stop", w.base),
            h(&cookie, &w.base),
            None,
        )
        .await;
        assert_eq!(r.status, 200);
        assert_eq!(r.json()["state"], "stopped");
    }
    let r = call(
        "POST",
        format!("{}/api/stop", w.base),
        h(&cookie, &w.base),
        None,
    )
    .await;
    assert_eq!(
        (r.status, r.json()[0]["state"].clone()),
        (200, json!("stopped"))
    );
    // somebody else's connection is not found
    let r = call(
        "POST",
        format!(
            "{}/api/connections/{}/stop",
            w.base,
            cal::id::ConnectionId::mint().expect("id")
        ),
        h(&cookie, &w.base),
        None,
    )
    .await;
    assert_eq!(r.status, 404);

    // sign out ends the session
    let r = call(
        "POST",
        format!("{}/auth/logout", w.base),
        h(&cookie, &w.base),
        None,
    )
    .await;
    assert_eq!(r.status, 204);
    let r = call(
        "GET",
        format!("{}/api/me", w.base),
        h(&cookie, &w.base),
        None,
    )
    .await;
    assert_eq!(r.status, 401);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ticks_the_declared_lock_review_and_the_stream_with_replay() {
    let w = world("http2").await;
    let alice = w.rec.person("alice").await.expect("person");
    for n in ["a", "b", "c"] {
        w.rec
            .add_our_calendar(&alice, n, &format!("/cal/alice/{n}/"), "own", true)
            .await
            .expect("calendar");
    }
    let ours = w.rec.our_calendars(&alice).await.expect("ours");
    let id_of = |n: &str| ours.iter().find(|c| c.name == n).expect("cal").id;
    let conn = w
        .svc
        .propose(
            &cx("t1"),
            &alice,
            Provider::Caldav,
            "alice",
            None,
            vec![Candidate {
                ours: id_of("a"),
                theirs: External::new("caldav", "calendar", "/t/a/").expect("ext"),
            }],
        )
        .await
        .expect("propose");
    // a declared pair (locked) and a calendar of theirs a tick can match by name
    w.rec
        .insert_pair(
            &alice,
            &conn.id,
            &calg::record::NewPair {
                ours: id_of("b"),
                theirs: External::new("caldav", "calendar", "/t/b/").expect("ext"),
                theirs_name: "b".into(),
                direction: cal::slots::g::Direction::Both,
                origin: cal::slots::g::Origin::Declared,
                state: cal::slots::g::PairState::Proposed,
                why: Some("the owner declared it".into()),
            },
        )
        .await
        .expect("declared");
    w.rec
        .upsert_theirs(&alice, &conn.id, "/t/c/", "c")
        .await
        .expect("theirs c");
    let auth_cookie = sign_in(&w).await;
    let hh = h(&auth_cookie, &w.base);
    let me = call("GET", format!("{}/api/me", w.base), hh.clone(), None)
        .await
        .json();
    let pairs = me["pairs"].as_array().expect("pairs");
    let declared = pairs
        .iter()
        .find(|p| p["origin"] == "declared")
        .expect("declared");
    let first = pairs
        .iter()
        .find(|p| p["origin"] == "proposed")
        .expect("proposed");

    // a declared pair cannot be changed: 409 declared-pair
    let r = call(
        "PUT",
        format!(
            "{}/api/pairs/{}",
            w.base,
            declared["id"].as_str().expect("id")
        ),
        hh.clone(),
        Some(json!({"enabled": false})),
    )
    .await;
    assert_eq!(
        (r.status, r.json()["type"].clone()),
        (409, json!("declared-pair"))
    );
    // a tick off, and the same tick again (safe to repeat)
    for _ in 0..2 {
        let r = call(
            "PUT",
            format!("{}/api/pairs/{}", w.base, first["id"].as_str().expect("id")),
            hh.clone(),
            Some(json!({"enabled": false})),
        )
        .await;
        assert_eq!(
            (r.status, r.json()["state"].clone()),
            (200, json!("off")),
            "{}",
            r.body
        );
    }
    // a cell without a pair: matched by name
    let cal_c = me["calendars"]
        .as_array()
        .expect("cals")
        .iter()
        .find(|c| c["name"] == "c" && c["side"] == "ours")
        .expect("c")["id"]
        .as_str()
        .expect("id")
        .to_owned();
    let r = call(
        "POST",
        format!("{}/api/pairs", w.base),
        hh.clone(),
        Some(json!({"connection": conn.id.to_string(), "ours": cal_c})),
    )
    .await;
    assert_eq!(r.status, 201, "{}", r.body);
    assert_eq!(r.json()["origin"], "ticked");
    let r = call(
        "POST",
        format!("{}/api/pairs", w.base),
        hh.clone(),
        Some(json!({"connection": conn.id.to_string(), "ours": cal_c})),
    )
    .await;
    assert_eq!(r.status, 409, "a second pair for the same cell");

    // the stream: rows with `id:` and a replay by Last-Event-ID
    let stream_url = format!("{}/api/stream", w.base);
    let cookie_h = auth_cookie.clone();
    let (tx, rx) = std::sync::mpsc::channel::<(String, String)>();
    let url = stream_url.clone();
    let reader = std::thread::spawn(move || {
        let r = ureq::get(&url)
            .header("Cookie", &cookie_h)
            .config()
            .timeout_global(Some(Duration::from_secs(20)))
            .build()
            .call()
            .expect("stream");
        let content_type = r
            .headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_owned();
        assert!(
            content_type.starts_with("text/event-stream"),
            "{content_type}"
        );
        let mut lines = BufReader::new(r.into_body().into_reader()).lines();
        let (mut id, mut data) = (String::new(), String::new());
        while let Some(Ok(l)) = lines.next() {
            if let Some(v) = l.strip_prefix("id:") {
                id = v.trim().to_owned();
            } else if let Some(v) = l.strip_prefix("data:") {
                data = v.trim().to_owned();
            } else if l.is_empty() && !id.is_empty() {
                if tx.send((id.clone(), data.clone())).is_err() {
                    return;
                }
                id.clear();
            }
        }
    });
    tokio::time::sleep(Duration::from_millis(500)).await;
    // an event happens after the stream opened: ticking pair c's calendar on again writes a state row
    let r = call(
        "PUT",
        format!("{}/api/pairs/{}", w.base, first["id"].as_str().expect("id")),
        hh.clone(),
        Some(json!({"enabled": true})),
    )
    .await;
    assert_eq!(r.status, 200);
    let (id1, data1) = tokio::task::spawn_blocking(move || {
        rx.recv_timeout(Duration::from_secs(10)).expect("an event")
    })
    .await
    .expect("join");
    let row: Value = serde_json::from_str(&data1).expect("json");
    assert_eq!(
        row["id"].as_str(),
        Some(id1.as_str()),
        "`id:` is the row id"
    );
    assert_eq!(row["op"], "state");
    drop(reader);

    // a reconnect with Last-Event-ID replays every row after it
    let all = call("GET", format!("{}/api/activity", w.base), hh.clone(), None)
        .await
        .json();
    let all = all.as_array().expect("rows");
    assert!(all.len() >= 3);
    let after = all[0]["id"].as_str().expect("id").to_owned();
    let mut hs = hh.clone();
    hs.push(("Last-Event-ID".into(), after.clone()));
    let n = all.len() - 1;
    let got = tokio::task::spawn_blocking({
        let url = stream_url.clone();
        move || {
            let mut req = ureq::get(&url);
            for (k, v) in &hs {
                req = req.header(k, v);
            }
            let r = req
                .config()
                .timeout_global(Some(Duration::from_secs(10)))
                .build()
                .call()
                .expect("stream");
            let mut ids = Vec::new();
            for l in BufReader::new(r.into_body().into_reader())
                .lines()
                .map_while(Result::ok)
            {
                if let Some(v) = l.strip_prefix("id:") {
                    ids.push(v.trim().to_owned());
                    if ids.len() == n {
                        break;
                    }
                }
            }
            ids
        }
    })
    .await
    .expect("join");
    let want: Vec<String> = all[1..]
        .iter()
        .map(|r| r["id"].as_str().expect("id").to_owned())
        .collect();
    assert_eq!(
        got, want,
        "the replay is every row after Last-Event-ID, in order"
    );
}

/// With the `page` feature the built page is in the binary and served without a session (it signs in itself);
/// without it the route says so. `cargo test --features page` needs `web/dist` (npm run build).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_page_is_served_from_the_binary_when_the_feature_is_on() {
    let w = world("http_page").await;
    let r = call("GET", format!("{}/", w.base), vec![], None).await;
    if cfg!(feature = "page") {
        assert_eq!(r.status, 200);
        assert!(
            r.header("content-type")
                .unwrap_or_default()
                .starts_with("text/html")
        );
        assert!(r.body.contains("<html"), "{}", r.body);
        let r = call("GET", format!("{}/traffic", w.base), vec![], None).await;
        assert_eq!(
            r.status, 200,
            "an unknown path without an extension is the page itself"
        );
        let r = call("GET", format!("{}/nothing.js", w.base), vec![], None).await;
        assert_eq!(r.status, 404);
    } else {
        assert_eq!(r.status, 404);
        assert!(r.body.contains("not built into this binary"));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sign_in_checks_the_signature_and_every_claim() {
    use idp::{Mode, Signer};
    let w = world("http_jwt").await;
    w.rec.person("alice").await.expect("person");

    // every defect is refused and no session is opened
    for (mode, why) in [
        (Mode::WrongSignature, "signature does not hold"),
        (Mode::Tampered, "signature does not hold"),
        (Mode::WrongAudience, "another client"),
        (Mode::WrongIssuer, "another issuer"),
        (Mode::Expired, "expired"),
        (Mode::WrongNonce, "another sign-in"),
        (Mode::Unsigned, "accepted algorithm"),
        (Mode::Hmac, "accepted algorithm"),
        (Mode::UnknownKid, "key the provider does not publish"),
    ] {
        w.provider.set_mode(mode);
        let r = callback_reply(&w).await;
        assert_eq!(r.status, 403, "{mode:?} must be refused: {}", r.body);
        assert!(
            r.body.contains(why),
            "{mode:?} for the right reason: {}",
            r.body
        );
        assert!(
            r.header("set-cookie").is_none(),
            "{mode:?} opened a session"
        );
    }

    // the same provider with a good token signs everybody in, whatever its algorithm; a key it rotates to
    // is picked up from its key set
    w.provider.set_mode(Mode::Good);
    let rsa = Signer::rsa_a("key1");
    let es = Signer::es256("key-es");
    let ed = Signer::ed("key-ed");
    let rsa2 = Signer::rsa_b("key2");
    for (signer, published) in [
        (rsa.clone(), vec![rsa.clone()]),
        (es.clone(), vec![rsa.clone(), es.clone()]),
        (ed.clone(), vec![ed.clone()]),
        (rsa2.clone(), vec![rsa2.clone(), ed.clone()]),
    ] {
        w.provider.keys(signer.clone(), published);
        let r = callback_reply(&w).await;
        assert_eq!(r.status, 303, "{} signs in: {}", signer.alg(), r.body);
        assert!(r.header("set-cookie").is_some());
    }

    // a key that is no longer published signs nobody in
    w.provider.keys(rsa.clone(), vec![rsa2.clone()]);
    let r = callback_reply(&w).await;
    assert_eq!(r.status, 403, "a retired key: {}", r.body);
}

/// A restart of the service: a new process would hold nothing in memory, so a second service, a second sign-in
/// handler and a second database pool are made over the same database. Returns its address and its engine.
async fn restart(w: &World, db: &str) -> (String, Arc<Scripted>) {
    let rec = Record::connect(&w._pg.conninfo(db), None).expect("connect again");
    let engine = Arc::new(Scripted::default());
    let svc = Service::new(
        rec.clone(),
        engine.clone(),
        NoServers,
        Settings {
            timers: false,
            ..Settings::default()
        },
    );
    let l = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let base = format!("http://{}", l.local_addr().expect("addr"));
    let auth = Auth::new(
        Some(Oidc {
            issuer: w.idp.clone(),
            client_id: "calg-page".into(),
            public_url: base.clone(),
        }),
        rec,
    );
    let app = http::router(App {
        svc,
        auth: Arc::new(auth),
        grants: None,
        origin: base.clone(),
    });
    tokio::spawn(async move { axum::serve(l, app).await });
    (base, engine)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restart_keeps_the_session_and_the_open_preview() {
    let w = world("http_restart").await;
    let alice = w.rec.person("alice").await.expect("person");
    w.rec
        .add_our_calendar(&alice, "work", "/cal/alice/work/", "own", true)
        .await
        .expect("calendar");
    let ours = w.rec.our_calendars(&alice).await.expect("ours");
    let conn = w
        .svc
        .propose(
            &cx("r1"),
            &alice,
            Provider::Icloud,
            "alice@icloud.example",
            Some(External::new("file", "secret", "alice-icloud").expect("ext")),
            vec![Candidate {
                ours: ours[0].id,
                theirs: External::new("caldav", "calendar", "/theirs/work/").expect("ext"),
            }],
        )
        .await
        .expect("propose");
    let cookie = sign_in(&w).await;
    let me = call(
        "GET",
        format!("{}/api/me", w.base),
        h(&cookie, &w.base),
        None,
    )
    .await;
    let pair = me.json()["pairs"][0]["id"]
        .as_str()
        .expect("pair")
        .to_owned();
    let ops = vec![plan(&pair, "u1", Flow::In, Op::Add, "Dentist")];
    w.engine.seed(&conn.id, ops.clone());
    let r = call(
        "POST",
        format!("{}/api/connections/{}/confirm", w.base, conn.id),
        h(&cookie, &w.base),
        None,
    )
    .await;
    assert_eq!(r.status, 200, "{}", r.body);
    let preview = r.json()["id"].as_str().expect("id").to_owned();

    // the service restarts: nothing is left in memory
    let (base2, engine2) = restart(&w, "http_restart").await;
    engine2.seed(&conn.id, ops);

    // the session survives
    let me = call("GET", format!("{base2}/api/me"), h(&cookie, &base2), None).await;
    assert_eq!(
        me.status, 200,
        "the session survives a restart: {}",
        me.body
    );
    assert_eq!(me.json()["person"], "alice");
    // the cookie value itself is not in the record
    let raw = cookie.split_once('=').expect("cookie").1;
    let stored: i64 = w
        .rec
        .client()
        .await
        .expect("client")
        .query_one(
            "SELECT count(*) FROM session WHERE token_hash = $1 OR name = $1",
            &[&raw],
        )
        .await
        .expect("count")
        .get(0);
    assert_eq!(stored, 0, "the record keeps a hash, not the cookie");

    // the open preview survives: it executes on the new service
    let r = call(
        "POST",
        format!("{base2}/api/previews/{preview}/execute"),
        h(&cookie, &base2),
        Some(json!({"winner": "ours"})),
    )
    .await;
    assert_eq!(r.status, 200, "the preview survives a restart: {}", r.body);
    assert_eq!(r.json()["state"], "live");
    assert_eq!(engine2.executed().len(), 1, "it ran on the new service");

    // a preview is used once; a session ends with the logout, for every service on the record
    let r = call(
        "POST",
        format!("{base2}/api/previews/{preview}/execute"),
        h(&cookie, &base2),
        Some(json!({"winner": "ours"})),
    )
    .await;
    assert_eq!(r.status, 404);
    let r = call(
        "POST",
        format!("{base2}/auth/logout"),
        h(&cookie, &base2),
        None,
    )
    .await;
    assert_eq!(r.status, 204);
    let r = call(
        "GET",
        format!("{}/api/me", w.base),
        h(&cookie, &w.base),
        None,
    )
    .await;
    assert_eq!(r.status, 401, "logged out on one, signed out on all");

    // time limits: a session and a preview past their time are not there
    let c = w.rec.client().await.expect("client");
    c.execute(
        "INSERT INTO session (token_hash, person, name, expires_at) \
         SELECT 'old', id, 'alice', now() - interval '1 second' FROM person LIMIT 1",
        &[],
    )
    .await
    .expect("old session");
    assert!(w.rec.session_get("old").await.expect("get").is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_sign_in_keeps_the_persons_own_sign_in_sealed_and_the_page_says_when_it_is_gone() {
    use calg::engine::BearerError;
    let w = world("http_grant").await;
    let alice = w.rec.person("alice").await.expect("person");
    assert!(w.rec.grant_get(&alice).await.expect("grant").is_none());

    // the page asks for the refresh token (offline_access) and for the claim that names the mailbox (profile)
    let r = call("GET", format!("{}/auth/login", w.base), vec![], None).await;
    let to = r.header("location").expect("location");
    assert!(
        to.contains("scope=openid%20profile%20offline_access"),
        "{to}"
    );

    let cookie = sign_in(&w).await;
    let me = |cookie: String| {
        let base = w.base.clone();
        async move { call("GET", format!("{base}/api/me"), h(&cookie, &base), None).await }
    };
    assert_eq!(me(cookie.clone()).await.json()["signin"], Value::Null);

    // the record holds the provider's refresh token, sealed: not in clear anywhere in the row
    let row = w
        .rec
        .grant_get(&alice)
        .await
        .expect("grant")
        .expect("a row");
    assert!(row.ok);
    assert_eq!(row.account.as_deref(), Some("alice@corbet.example"));
    let token = w
        .provider
        .current_refresh_token()
        .expect("the provider's token");
    assert!(
        !row.sealed
            .windows(token.len())
            .any(|x| x == token.as_bytes()),
        "the refresh token is not in the row in clear"
    );
    let key = calg::grants::Sealer::from_text(GRANT_KEY).expect("key");
    assert_eq!(
        key.open(&alice.to_string(), &row.sealed).expect("opens"),
        token.as_bytes()
    );

    // the access token of the sign-in is used while it holds: the provider is not asked
    w.grants.access(&alice).await.expect("a token");
    assert_eq!(w.provider.refresh_counts(), (0, 0));

    // the provider takes the grant away: the next renewal is refused, the person is told
    w.provider.revoke_all();
    w.grants.invalidate(&alice);
    let gone = w.grants.access(&alice).await.expect_err("refused");
    assert!(matches!(gone, BearerError::SignIn(_)), "{gone:?}");
    let shown = me(cookie.clone()).await.json();
    assert!(
        shown["signin"]
            .as_str()
            .is_some_and(|s| s.contains("Your sign-in has run out")),
        "the page says why: {shown}"
    );
    // ... and a new sign-in clears it
    let cookie = sign_in(&w).await;
    assert_eq!(me(cookie.clone()).await.json()["signin"], Value::Null);
    w.grants.invalidate(&alice);
    w.grants.access(&alice).await.expect("a renewed token");
    assert_eq!(w.provider.refresh_counts().0, 2, "one refused, one renewed");

    // a provider that sends no refresh token still signs the person in to the page; what was kept stays as it is
    w.provider.no_refresh_tokens();
    let before = w
        .rec
        .grant_get(&alice)
        .await
        .expect("grant")
        .expect("row")
        .sealed;
    let r = callback_reply(&w).await;
    assert_eq!(r.status, 303, "{}", r.body);
    let after = w
        .rec
        .grant_get(&alice)
        .await
        .expect("grant")
        .expect("row")
        .sealed;
    assert_eq!(before, after);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_held_event_is_shown_in_me_and_grid_once_until_resolved() {
    let w = world("http_held_event").await;
    let alice = w.rec.person("alice").await.expect("person");
    let cal = w
        .rec
        .add_our_calendar(&alice, "work", "/cal/alice/work/", "own", true)
        .await
        .expect("cal");
    let conn = w
        .svc
        .propose(
            &cx("he1"),
            &alice,
            Provider::Caldav,
            "alice",
            None,
            vec![Candidate {
                ours: cal.id,
                theirs: External::new("caldav", "calendar", "/t/work/").expect("ext"),
            }],
        )
        .await
        .expect("propose");
    let pair = w.rec.pairs_of(&conn.id).await.expect("pairs")[0].id;
    let prev = w
        .svc
        .confirm_view(None, &conn.id, Intent::Confirm, None)
        .await
        .expect("confirm");
    w.svc
        .execute_preview(
            &cx("he2"),
            None,
            &prev.id,
            Some(calg::engine::Winner::Ours),
        )
        .await
        .expect("execute");

    let cookie = sign_in(&w).await;
    let hh = h(&cookie, &w.base);

    let msg = "this change removes guests from a meeting scheduled by the server and was not written so no cancellation mail is sent; make the change on our server instead";
    w.engine.fail("m1", msg);
    w.engine
        .seed(&conn.id, vec![plan(&pair.to_string(), "m1", Flow::In, Op::Change, "Board")]);
    w.svc.run_now(&cx("he3"), &conn.id).await.expect("run");

    // Failing again updates the same single row.
    w.engine.seed(&conn.id, vec![plan(&pair.to_string(), "m1", Flow::In, Op::Change, "Board")]);
    w.svc.run_now(&cx("he4"), &conn.id).await.expect("run2");

    let me = call("GET", format!("{}/api/me", w.base), hh.clone(), None)
        .await
        .json();
    let held = me["pairs"][0]["held_events"]
        .as_array()
        .expect("held_events array in /api/me");
    assert_eq!(held.len(), 1, "{me}");
    assert_eq!(held[0]["uid"], "m1");
    assert_eq!(held[0]["title"], "Board");

    let act = call("GET", format!("{}/api/activity", w.base), hh.clone(), None)
        .await
        .json();
    let errs: Vec<_> = act
        .as_array()
        .expect("activity")
        .iter()
        .filter(|r| r["op"] == "error" && r["uid"] == "m1")
        .collect();
    assert_eq!(errs.len(), 1, "one row per held event: {errs:?}");

    let grid = include_str!("../web/src/Grid.svelte");
    assert!(
        grid.contains("held_events"),
        "Grid.svelte must render held_events"
    );

    // Once a non-skipped run succeeds with neither side failing on m1, it clears.
    w.engine.heal("m1");
    w.svc.run_now(&cx("he5"), &conn.id).await.expect("run3");
    let me2 = call("GET", format!("{}/api/me", w.base), hh.clone(), None)
        .await
        .json();
    let held2 = me2["pairs"][0]
        .get("held_events")
        .and_then(|v| v.as_array())
        .map(Vec::len)
        .unwrap_or(0);
    assert_eq!(held2, 0, "held event should clear after resolution: {me2}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pair_resume_only_previews_and_resumes_that_one_pair_and_page_texts_match_reason() {
    let w = world("http_pair_resume").await;
    let alice = w.rec.person("alice").await.expect("person");
    let mut cals = Vec::new();
    for name in ["stopped_cal", "held_cal", "prop_cal"] {
        cals.push(
            w.rec
                .add_our_calendar(&alice, name, &format!("/cal/alice/{name}/"), "own", true)
                .await
                .expect("cal"),
        );
    }
    let conn = w
        .svc
        .propose(
            &cx("pr1"),
            &alice,
            Provider::Caldav,
            "alice",
            None,
            cals.iter()
                .map(|c| Candidate {
                    ours: c.id,
                    theirs: External::new("caldav", "calendar", &format!("/t/{}/", c.name))
                        .expect("ext"),
                })
                .collect(),
        )
        .await
        .expect("propose");
    let pairs = w.rec.pairs_of(&conn.id).await.expect("pairs");
    let p_stopped = pairs
        .iter()
        .find(|p| p.ours_name == "stopped_cal")
        .unwrap()
        .id;
    let p_held = pairs.iter().find(|p| p.ours_name == "held_cal").unwrap().id;
    let p_prop = pairs.iter().find(|p| p.ours_name == "prop_cal").unwrap().id;

    w.rec
        .set_connection_state(&conn.id, ConnectionState::Live, "test", None)
        .await
        .expect("live");
    w.rec
        .set_connection_run(&conn.id, None)
        .await
        .expect("last_run_at");
    w.rec
        .set_pair_state(&p_stopped, PairState::Stopped, Some("status file missing"))
        .await
        .expect("stopped");
    w.rec
        .set_pair_state(&p_held, PairState::Held, Some("too many removals"))
        .await
        .expect("held");
    w.rec
        .set_pair_state(&p_prop, PairState::Proposed, None)
        .await
        .expect("proposed");

    let cookie = sign_in(&w).await;
    let hh = h(&cookie, &w.base);

    let r = call(
        "POST",
        format!("{}/api/pairs/{p_stopped}/resume", w.base),
        hh.clone(),
        None,
    )
    .await;
    assert_eq!(r.status, 200, "{}", r.body);
    let pv = r.json();
    let p_list = pv["pairs"].as_array().expect("pairs");
    assert_eq!(p_list.len(), 1, "must preview only the clicked pair: {pv}");
    assert_eq!(p_list[0]["pair"], p_stopped.to_string());

    let pid = pv["id"].as_str().expect("id");
    let r = call(
        "POST",
        format!("{}/api/previews/{pid}/execute", w.base),
        hh.clone(),
        Some(json!({})),
    )
    .await;
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(
        w.rec.pair(&p_stopped).await.expect("p_stopped").state,
        PairState::Live
    );
    assert_eq!(
        w.rec.pair(&p_held).await.expect("p_held").state,
        PairState::Held
    );
    assert_eq!(
        w.rec.pair(&p_prop).await.expect("p_prop").state,
        PairState::Proposed
    );

    // Conflict on a review of an already-run connection must not claim "This is the first time".
    let mut conflict = plan(&p_held.to_string(), "cf1", Flow::Out, Op::Conflict, "Board");
    conflict.detail = "SUMMARY:Board (theirs)".into();
    w.engine.seed(&conn.id, vec![conflict]);
    let rv = call(
        "POST",
        format!("{}/api/pairs/{p_held}/review", w.base),
        hh.clone(),
        None,
    )
    .await;
    assert_eq!(rv.status, 200, "{}", rv.body);
    let rvid = rv.json()["id"].as_str().expect("id").to_owned();
    let exec_err = call(
        "POST",
        format!("{}/api/previews/{rvid}/execute", w.base),
        hh.clone(),
        Some(json!({})),
    )
    .await;
    assert_eq!(exec_err.status, 400, "{}", exec_err.body);
    assert!(
        !exec_err.body.contains("This is the first time"),
        "misleading first-time error on review: {}",
        exec_err.body
    );

    let grid = include_str!("../web/src/Grid.svelte");
    assert!(
        grid.contains("/api/pairs/${p.id}/resume")
            && !grid.contains("/api/connections/${c.id}/resume"),
        "Grid.svelte must resume only the clicked pair"
    );
    let dlg = include_str!("../web/src/PreviewDialog.svelte");
    assert!(
        !dlg.contains("A calendar waits here when events would be removed"),
        "PreviewDialog.svelte still contains false removals-only explanation"
    );
    assert!(
        dlg.contains("isFirst") && dlg.contains("Changed on both sides: which version should be kept?"),
        "PreviewDialog.svelte must distinguish first-time from later conflict winner prompt"
    );
    assert!(
        dlg.contains("stopped:"),
        "PreviewDialog.svelte must label stopped calendars as stopped, not paused"
    );
}

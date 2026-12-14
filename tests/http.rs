//! The page's API over real HTTP, on a real PostgreSQL and the scripted engine, with a small identity provider of
//! our own for the sign-in (authorization code with PKCE, public client).

mod pg;

use std::{
    collections::HashMap,
    io::{BufRead, BufReader},
    sync::{Arc, Mutex},
    time::Duration,
};

use axum::{
    Form, Json, Router,
    extract::{Query, State},
    response::Redirect,
    routing::{get, post},
};
use calg::auth::{Auth, Oidc};
use calg::b64;
use calg::engine::Scripted;
use calg::http::{self, App};
use calg::record::Record;
use calg::service::{NoServers, Service, Settings};
use call::convention::agent::Context;
use call::convention::envelope::{Actor, Cause};
use call::convention::external::External;
use call::slots::g::{Candidate, Flow, Op, Planned, Provider};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

fn cx(key: &str) -> Context {
    let o = External::new("test", "http", key).expect("external");
    Context {
        actor: Actor::Outside(o.clone()),
        cause: Cause::Outside(o),
        run: None,
        key: call::convention::agent::IdempotencyKey::new(key).expect("key"),
    }
}

// ---- a minimal identity provider ---------------------------------------------------------------

/// (challenge, nonce, client) of a code that was handed out.
type Granted = (String, String, String);

#[derive(Clone)]
struct Idp {
    base: String,
    codes: Arc<Mutex<HashMap<String, Granted>>>,
    user: String,
}

async fn idp_config(State(s): State<Idp>) -> Json<Value> {
    Json(json!({
        "issuer": s.base,
        "authorization_endpoint": format!("{}/authorize", s.base),
        "token_endpoint": format!("{}/token", s.base),
    }))
}

async fn idp_authorize(State(s): State<Idp>, Query(q): Query<HashMap<String, String>>) -> Redirect {
    assert_eq!(q["response_type"], "code");
    assert_eq!(q["code_challenge_method"], "S256", "PKCE with S256");
    let code = format!("code{}", s.codes.lock().expect("lock").len());
    s.codes.lock().expect("lock").insert(
        code.clone(),
        (
            q["code_challenge"].clone(),
            q["nonce"].clone(),
            q["client_id"].clone(),
        ),
    );
    Redirect::to(&format!(
        "{}?code={code}&state={}",
        q["redirect_uri"], q["state"]
    ))
}

async fn idp_token(
    State(s): State<Idp>,
    Form(f): Form<HashMap<String, String>>,
) -> Result<Json<Value>, axum::http::StatusCode> {
    assert!(
        !f.contains_key("client_secret"),
        "a public client sends no secret"
    );
    let (challenge, nonce, client) = s
        .codes
        .lock()
        .expect("lock")
        .remove(&f["code"])
        .ok_or(axum::http::StatusCode::BAD_REQUEST)?;
    if b64::encode_url(&Sha256::digest(f["code_verifier"].as_bytes())) != challenge
        || f["client_id"] != client
    {
        return Err(axum::http::StatusCode::BAD_REQUEST);
    }
    let claims = json!({
        "iss": s.base, "aud": client, "exp": 4_000_000_000u64, "nonce": nonce,
        "preferred_username": s.user, "sub": "1",
    });
    let jwt = format!(
        "{}.{}.sig",
        b64::encode_url(b"{\"alg\":\"none\"}"),
        b64::encode_url(claims.to_string().as_bytes())
    );
    Ok(Json(json!({ "id_token": jwt, "access_token": "unused" })))
}

async fn start_idp(user: &str) -> String {
    let l = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let base = format!("http://{}", l.local_addr().expect("addr"));
    let s = Idp {
        base: base.clone(),
        codes: Arc::default(),
        user: user.to_owned(),
    };
    let app = Router::new()
        .route("/.well-known/openid-configuration", get(idp_config))
        .route("/authorize", get(idp_authorize))
        .route("/token", post(idp_token))
        .with_state(s);
    tokio::spawn(async move { axum::serve(l, app).await });
    base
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
        let agent = ureq::AgentBuilder::new()
            .redirects(0)
            .timeout(Duration::from_secs(30))
            .build();
        let mut req = agent.request(&method, &url);
        for (k, v) in &headers {
            req = req.set(k, v);
        }
        let res = match body {
            Some(b) => req
                .set("Content-Type", "application/json")
                .send_string(&b.to_string()),
            None => req.call(),
        };
        let r = match res {
            Ok(r) => r,
            Err(ureq::Error::Status(_, r)) => r,
            Err(e) => panic!("{method} {url}: {e}"),
        };
        let status = r.status();
        let headers = r
            .headers_names()
            .iter()
            .map(|n| (n.clone(), r.header(n).unwrap_or("").to_owned()))
            .collect();
        Reply {
            status,
            headers,
            body: r.into_string().unwrap_or_default(),
        }
    })
    .await
    .expect("client")
}

struct World {
    base: String,
    idp: String,
    svc: Service<Arc<Scripted>, NoServers>,
    engine: Arc<Scripted>,
    rec: Record,
    _pg: pg::Pg,
}

async fn world(db: &str) -> World {
    let pg = pg::Pg::start();
    let rec = pg.record(db).await;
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
    let idp = start_idp("alice").await;
    let l = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let base = format!("http://{}", l.local_addr().expect("addr"));
    let auth = Auth::new(Some(Oidc {
        issuer: idp.clone(),
        client_id: "calg-page".into(),
        public_url: base.clone(),
    }));
    let app = http::router(App {
        svc: svc.clone(),
        auth: Arc::new(auth),
        origin: base.clone(),
    });
    tokio::spawn(async move { axum::serve(l, app).await });
    World {
        base,
        idp,
        svc,
        engine,
        rec,
        _pg: pg,
    }
}

/// The whole sign-in through the identity provider; returns the cookie header value.
async fn sign_in(w: &World) -> String {
    let r = call("GET", format!("{}/auth/login", w.base), vec![], None).await;
    assert_eq!(r.status, 303, "login redirects");
    let to = r.header("location").expect("location");
    assert!(to.starts_with(&w.idp), "to the identity provider: {to}");
    assert!(to.contains("code_challenge="), "{to}");
    let r = call("GET", to, vec![], None).await;
    let back = r.header("location").expect("back to calg");
    assert!(back.starts_with(&format!("{}/auth/callback", w.base)));
    let r = call("GET", back, vec![], None).await;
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
    fn parse_pair(&self) -> call::id::PairId;
}
impl ParsePair for str {
    fn parse_pair(&self) -> call::id::PairId {
        call::id::PairId::parse(self).expect("pair id")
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
            call::id::ConnectionId::mint().expect("id")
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
                direction: call::slots::g::Direction::Both,
                origin: call::slots::g::Origin::Declared,
                state: call::slots::g::PairState::Proposed,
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
            .set("Cookie", &cookie_h)
            .timeout(Duration::from_secs(20))
            .call()
            .expect("stream");
        assert!(
            r.content_type().starts_with("text/event-stream"),
            "{}",
            r.content_type()
        );
        let mut lines = BufReader::new(r.into_reader()).lines();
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
            let mut req = ureq::get(&url).timeout(Duration::from_secs(10));
            for (k, v) in &hs {
                req = req.set(k, v);
            }
            let r = req.call().expect("stream");
            let mut ids = Vec::new();
            for l in BufReader::new(r.into_reader())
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

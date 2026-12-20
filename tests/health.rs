//! `/healthz` tells the truth about the store, and `/status` is numbers only (no login, no names).

mod pg;

use std::{collections::BTreeSet, sync::Arc, time::Duration};

use calg::auth::Auth;
use calg::engine::Scripted;
use calg::http::{self, App};
use calg::record::Record;
use calg::service::{NoServers, Service, Settings};
use call::convention::external::External;
use call::slots::g::{Direction, Origin, PairState, Provider};
use serde_json::{Value, json};

/// A blocking client, as in `tests/http.rs`.
async fn get(url: &str) -> (u16, String) {
    let url = url.to_owned();
    tokio::task::spawn_blocking(move || {
        let agent: ureq::Agent = ureq::Agent::config_builder()
            .timeout_global(Some(Duration::from_secs(30)))
            .http_status_as_error(false)
            .build()
            .into();
        let mut r = agent.get(&url).call().expect("request");
        (
            r.status().as_u16(),
            r.body_mut().read_to_string().unwrap_or_default(),
        )
    })
    .await
    .expect("client")
}

async fn serve(rec: Record) -> String {
    let svc = Service::new(
        rec.clone(),
        Arc::new(Scripted::default()),
        NoServers,
        Settings {
            timers: false,
            ..Settings::default()
        },
    );
    let auth = Arc::new(Auth::new(None, rec));
    let app = http::router(App {
        svc,
        auth,
        grants: None,
        origin: "http://127.0.0.1".into(),
    });
    let l = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let base = format!("http://{}", l.local_addr().expect("addr"));
    tokio::spawn(async move { axum::serve(l, app).await });
    base
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn healthz_and_status_tell_the_truth() {
    let pg = pg::Pg::start();
    let rec = pg.record("health1").await;
    let base = serve(rec.clone()).await;

    let (s, b) = get(&format!("{base}/healthz")).await;
    assert_eq!((s, b.as_str()), (200, "ok"), "a working store is healthy");

    let alice = rec.person("alice").await.expect("person");
    let work = rec
        .add_our_calendar(&alice, "work", "/cal/alice/work/", "own", true)
        .await
        .expect("calendar");
    let home_cal = rec
        .add_our_calendar(&alice, "home", "/cal/alice/home/", "own", true)
        .await
        .expect("calendar");
    let conn = rec
        .insert_connection(&calg::record::NewConnection {
            person: &alice,
            provider: Provider::Icloud,
            login: "alice@icloud.example",
            credential: None,
            url: None,
            key: None,
            state_by: "test",
            pairs: &[calg::record::NewPair {
                ours: work.id,
                theirs: External::new("caldav", "calendar", "/theirs/work/").expect("ext"),
                theirs_name: "work".into(),
                direction: Direction::Both,
                origin: Origin::Proposed,
                state: PairState::Live,
                why: None,
            }],
        })
        .await
        .expect("connection");
    // a run ended at a known time, and a second pair is held
    rec.client()
        .await
        .expect("client")
        .execute(
            "UPDATE connection SET last_run_at = to_timestamp(1767323045) WHERE id = $1",
            &[&calg::record::pid(conn.id)],
        )
        .await
        .expect("last run");
    let held_pair = rec
        .insert_pair(
            &alice,
            &conn.id,
            &calg::record::NewPair {
                ours: home_cal.id,
                theirs: External::new("caldav", "calendar", "/theirs/home/").expect("ext"),
                theirs_name: "home".into(),
                direction: Direction::Both,
                origin: Origin::Ticked,
                state: PairState::Held,
                why: Some("paused".into()),
            },
        )
        .await
        .expect("held pair");

    let (s, b) = get(&format!("{base}/status")).await;
    assert_eq!(s, 200, "{b}");
    let v: Value = serde_json::from_str(&b).expect("json");
    assert_eq!(
        v,
        json!({
            "connections": 1,
            "pairs": 2,
            "held_pairs": 1,
            "last_run_at": 1767323045i64,
            "store": "ok",
        })
    );
    let obj = v.as_object().expect("object");
    let keys: BTreeSet<&str> = obj.keys().map(String::as_str).collect();
    assert_eq!(
        keys,
        BTreeSet::from(["connections", "pairs", "held_pairs", "last_run_at", "store"])
    );
    for (k, val) in obj {
        if k != "store" {
            assert!(!val.is_string(), "{k} is not a string: {val}");
        }
    }
    assert!(!b.contains("alice"), "no name leaks: {b}");
    assert!(!b.contains("work"), "no calendar name leaks: {b}");

    // a stopped pair is held/stopped too; a live one is not
    rec.set_pair_state(&held_pair.id, PairState::Live, None)
        .await
        .expect("live");
    let (_, b) = get(&format!("{base}/status")).await;
    let v: Value = serde_json::from_str(&b).expect("json");
    assert_eq!(v["held_pairs"], 0);
    rec.set_pair_state(&held_pair.id, PairState::Stopped, Some("gone"))
        .await
        .expect("stopped");
    let (_, b) = get(&format!("{base}/status")).await;
    let v: Value = serde_json::from_str(&b).expect("json");
    assert_eq!(v["held_pairs"], 1, "a stopped pair counts as held/stopped");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn healthz_and_status_report_a_down_store() {
    let pg = pg::Pg::start();
    // a store that cannot be reached at all: a socket directory with no server
    let down =
        Record::connect("host=/tmp dbname=calg_no_such_db user=calg", None).expect("connect");
    let base = serve(down).await;

    let (s, b) = get(&format!("{base}/healthz")).await;
    assert_eq!(
        (s, b.as_str()),
        (503, "store"),
        "a down store is not healthy"
    );

    let (s, b) = get(&format!("{base}/status")).await;
    assert_eq!(s, 200, "{b}");
    let v: Value = serde_json::from_str(&b).expect("json");
    assert_eq!(
        v,
        json!({
            "connections": 0,
            "pairs": 0,
            "held_pairs": 0,
            "last_run_at": Value::Null,
            "store": "down",
        })
    );
    let (s, _) = get(&format!("{base}/healthz")).await;
    assert_eq!(s, 503, "still down");
    drop(pg);
}

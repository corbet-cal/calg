//! The record and the declaration into it (row B2.2): migrations, ids, uniqueness, declared pairs.
mod pg;

use cal::convention::external::External;
use cal::slots::g::{ConnectionState, Direction, Origin, PairState, Provider};
use calg::decl::Declaration;
use calg::declare::{self, Places, reconcile};
use calg::engine::{DiscCal, Discovered};
use calg::record::{NewConnection, NewPair};

struct P;
impl Places for P {
    fn home(&self, person: &str) -> String {
        format!("/dav/cal/{person}/")
    }
    fn credential(&self, person: &str, key: &str) -> Option<External> {
        External::new("file", "secret", &format!("{person}/{key}")).ok()
    }
}

const DECL: &str = r#"{ "people": { "alice": {
    "own": ["main", "focus"],
    "external": { "icloud": {
        "provider": "icloud", "login": "alice@icloud.example", "url": "https://caldav.example/",
        "match": { "Blocks": "focus", "Erinnerungen": null },
        "pairs": [ { "ours": "main", "theirs": "Home", "why": "the phone shows it" },
                   { "ours": "secret", "theirs": "Secret", "direction": "off", "why": "never" } ]
    } } } } }"#;

fn nc<'a>(
    person: &'a cal::id::PersonId,
    login: &'a str,
    pairs: &'a [NewPair],
) -> NewConnection<'a> {
    NewConnection {
        person,
        provider: Provider::Caldav,
        login,
        credential: None,
        url: None,
        key: None,
        state_by: "t",
        pairs,
    }
}

fn cal(href: &str, name: &str) -> DiscCal {
    DiscCal {
        href: href.into(),
        name: name.into(),
    }
}

#[tokio::test]
async fn migrations_run_once_and_a_second_start_changes_nothing() {
    let pg = pg::Pg::start();
    let rec = pg.record("t1").await;
    rec.migrate().await.expect("second start");
    let c = rec.client().await.expect("client");
    let n: i64 = c
        .query_one("SELECT count(*) FROM schema_migration", &[])
        .await
        .expect("count")
        .get(0);
    assert_eq!(
        n, 4,
        "0001_record, 0002_sessions, 0003_grants and 0004_recheck, each once"
    );
}

#[tokio::test]
async fn a_declaration_makes_proposed_connections_and_never_a_live_one() {
    let pg = pg::Pg::start();
    let rec = pg.record("t2").await;
    let decl = Declaration::parse(DECL).expect("parse");
    let a = declare::apply(&rec, &decl, &P).await.expect("apply");
    assert_eq!(a.made.len(), 1);
    let alice = rec
        .person_by_name("alice")
        .await
        .expect("person")
        .expect("alice");
    let conns = rec.connections(&alice).await.expect("connections");
    assert_eq!(conns.len(), 1);
    let c = &conns[0];
    assert_eq!(
        (c.provider, c.state, c.state_by.as_str()),
        (Provider::Icloud, ConnectionState::Proposed, "declaration")
    );
    assert_eq!(c.key.as_deref(), Some("icloud"));
    assert_eq!(c.url.as_deref(), Some("https://caldav.example/"));
    assert_eq!(
        c.credential.as_ref().expect("a reference").value,
        "alice/icloud",
        "a reference, never a value"
    );
    let ours = rec.our_calendars(&alice).await.expect("calendars");
    assert_eq!(
        ours.iter().map(|c| c.url.as_str()).collect::<Vec<_>>(),
        ["/dav/cal/alice/focus/", "/dav/cal/alice/main/"]
    );
    assert!(
        ours.iter().all(|c| !c.created),
        "not on the server until the first run"
    );
    // a second apply changes nothing
    let again = declare::apply(&rec, &decl, &P).await.expect("apply");
    assert!(again.made.is_empty());
    assert_eq!(rec.connections(&alice).await.expect("connections").len(), 1);
}

#[tokio::test]
async fn discovery_proposes_pairs_and_declared_pairs_are_locked_with_their_reason() {
    let pg = pg::Pg::start();
    let rec = pg.record("t3").await;
    let decl = Declaration::parse(DECL).expect("parse");
    declare::apply(&rec, &decl, &P).await.expect("apply");
    let alice = rec
        .person_by_name("alice")
        .await
        .expect("p")
        .expect("alice");
    let conn = rec.connections(&alice).await.expect("c").remove(0);
    let ext = &decl.people["alice"].external["icloud"];
    let seen = Discovered {
        ours: vec![
            cal("/dav/cal/alice/main/", "main"),
            cal("/dav/cal/alice/focus/", "focus"),
        ],
        theirs: vec![
            cal("/t/home/", "Home"),
            cal("/t/blocks/", "Blocks"),
            cal("/t/erinnerungen/", "Erinnerungen"),
            cal("/t/secret/", "Secret"),
            cal("/t/travel/", "Travel"),
        ],
    };
    let r = reconcile(&rec, &conn, Some(ext), "/dav/cal/alice/", &seen)
        .await
        .expect("reconcile");
    let pairs = rec.pairs_of(&conn.id).await.expect("pairs");
    let by = |n: &str| {
        pairs
            .iter()
            .find(|p| p.theirs_name == n)
            .unwrap_or_else(|| panic!("pair {n}"))
    };
    // declared: locked, with the reason
    let home = by("Home");
    assert_eq!(
        (home.origin, home.state, home.why.as_deref()),
        (
            Origin::Declared,
            PairState::Proposed,
            Some("the phone shows it")
        )
    );
    // a declared "never": a pair off
    let secret = by("Secret");
    assert_eq!(
        (secret.origin, secret.state, secret.direction),
        (Origin::Declared, PairState::Off, Direction::Off)
    );
    // matched by the declaration: Blocks goes to focus; Erinnerungen is never imported
    assert_eq!(by("Blocks").ours_name, "focus");
    assert!(pairs.iter().all(|p| p.theirs_name != "Erinnerungen"));
    // a calendar nobody has: a NEW calendar of ours, named like it, not yet on the server
    let travel = by("Travel");
    assert_eq!(
        (
            travel.origin,
            travel.state,
            travel.ours_name.as_str(),
            travel.ours_created
        ),
        (Origin::Proposed, PairState::Proposed, "travel", false)
    );
    assert_eq!(travel.ours_url, "/dav/cal/alice/travel/");
    assert_eq!(
        r.proposed.len(),
        2,
        "Blocks and Travel; Home and Secret are declared"
    );
    // a second discovery with the same calendars changes nothing
    let r2 = reconcile(&rec, &conn, Some(ext), "/dav/cal/alice/", &seen)
        .await
        .expect("reconcile");
    assert!(r2.proposed.is_empty() && r2.vanished.is_empty() && r2.declared_live.is_empty());
    assert_eq!(
        rec.pairs_of(&conn.id).await.expect("pairs").len(),
        pairs.len()
    );
}

#[tokio::test]
async fn a_calendar_that_appears_later_is_proposed_and_one_that_vanishes_stops_its_pair() {
    let pg = pg::Pg::start();
    let rec = pg.record("t4").await;
    let alice = rec.person("alice").await.expect("person");
    let main = rec
        .add_our_calendar(&alice, "main", "/dav/cal/alice/main/", "own", true)
        .await
        .expect("cal");
    let conn = rec
        .insert_connection(&NewConnection {
            person: &alice,
            provider: Provider::Caldav,
            login: "a",
            credential: None,
            url: Some("https://x/"),
            key: None,
            state_by: "test",
            pairs: &[],
        })
        .await
        .expect("connection");
    let pair = rec
        .insert_pair(
            &alice,
            &conn.id,
            &NewPair {
                ours: main.id,
                theirs: External::new("caldav", "calendar", "/t/main/").expect("ext"),
                theirs_name: "main".into(),
                direction: Direction::Both,
                origin: Origin::Ticked,
                state: PairState::Live,
                why: None,
            },
        )
        .await
        .expect("pair");
    rec.set_connection_state(&conn.id, ConnectionState::Live, "test", None)
        .await
        .expect("live");
    let conn = rec.connection(&conn.id).await.expect("c");
    // the provider now shows a new calendar and no longer the old one
    let seen = Discovered {
        ours: vec![cal("/dav/cal/alice/main/", "main")],
        theirs: vec![cal("/t/new/", "New")],
    };
    let r = reconcile(&rec, &conn, None, "/dav/cal/alice/", &seen)
        .await
        .expect("reconcile");
    assert_eq!(r.vanished, [pair.id]);
    assert_eq!(
        rec.pair(&pair.id).await.expect("pair").state,
        PairState::Stopped
    );
    assert!(!rec.pair(&pair.id).await.expect("pair").has_base);
    let p = rec.pairs_of(&conn.id).await.expect("pairs");
    let new = p
        .iter()
        .find(|p| p.theirs_name == "New")
        .expect("proposed pair");
    assert_eq!(
        (new.state, new.origin),
        (PairState::Proposed, Origin::Proposed),
        "a proposal under a live connection waits for the person"
    );
}

#[tokio::test]
async fn a_declared_pair_under_a_live_connection_goes_live_at_once_and_a_removed_one_returns_to_ticked()
 {
    let pg = pg::Pg::start();
    let rec = pg.record("t5").await;
    let decl = Declaration::parse(DECL).expect("parse");
    declare::apply(&rec, &decl, &P).await.expect("apply");
    let alice = rec
        .person_by_name("alice")
        .await
        .expect("p")
        .expect("alice");
    let conn = rec.connections(&alice).await.expect("c").remove(0);
    rec.set_connection_state(&conn.id, ConnectionState::Live, "test", None)
        .await
        .expect("live");
    let conn = rec.connection(&conn.id).await.expect("c");
    let seen = Discovered {
        ours: vec![cal("/dav/cal/alice/main/", "main")],
        theirs: vec![cal("/t/home/", "Home")],
    };
    let ext = &decl.people["alice"].external["icloud"];
    let r = reconcile(&rec, &conn, Some(ext), "/dav/cal/alice/", &seen)
        .await
        .expect("reconcile");
    assert_eq!(
        r.declared_live.len(),
        1,
        "D4: live at once, the caller writes the activity row"
    );
    let home = rec.pair(&r.declared_live[0]).await.expect("pair");
    assert_eq!(home.state, PairState::Live);
    // the declaration drops the pair: it stays, as ticked, and is reported
    let mut gone = decl.clone();
    gone.people
        .get_mut("alice")
        .expect("alice")
        .external
        .get_mut("icloud")
        .expect("icloud")
        .pairs
        .clear();
    let ext = &gone.people["alice"].external["icloud"];
    let r = reconcile(&rec, &conn, Some(ext), "/dav/cal/alice/", &seen)
        .await
        .expect("reconcile");
    assert_eq!(r.undeclared, [home.id]);
    let after = rec.pair(&home.id).await.expect("pair");
    assert_eq!(
        (after.origin, after.why, after.state),
        (Origin::Ticked, None, PairState::Live)
    );
}

#[tokio::test]
async fn the_rules_of_the_record_hold_in_the_database_itself() {
    let pg = pg::Pg::start();
    let rec = pg.record("t6").await;
    let alice = rec.person("alice").await.expect("person");
    let bob = rec.person("bob").await.expect("person");
    assert_eq!(
        rec.person("alice").await.expect("again"),
        alice,
        "a name is one person"
    );
    let ca = rec
        .add_our_calendar(&alice, "a", "/a/", "own", true)
        .await
        .expect("cal");
    let cb = rec
        .add_our_calendar(&bob, "b", "/b/", "own", true)
        .await
        .expect("cal");
    let mk = |ours, t: &str| NewPair {
        ours,
        theirs: External::new("caldav", "calendar", t).expect("ext"),
        theirs_name: t.into(),
        direction: Direction::Both,
        origin: Origin::Proposed,
        state: PairState::Proposed,
        why: None,
    };
    let conn = rec
        .insert_connection(&nc(&alice, "x", &[mk(ca.id, "t1")]))
        .await
        .expect("conn");
    let dup = rec
        .insert_connection(&nc(&alice, "x", &[]))
        .await
        .expect_err("same person, provider, login");
    assert_eq!(dup.code, cal::Code::Conflict);
    let other_owner = rec
        .insert_connection(&nc(&alice, "y", &[mk(cb.id, "t2")]))
        .await
        .expect_err("a calendar of bob's");
    assert_eq!(other_owner.code, cal::Code::Invalid);
    assert!(
        rec.connection_by_login(&alice, Provider::Caldav, "y")
            .await
            .expect("lookup")
            .is_none(),
        "a failed proposal leaves nothing behind"
    );
    let twice = rec
        .insert_pair(&alice, &conn.id, &mk(ca.id, "t3"))
        .await
        .expect_err("unique (connection, ours)");
    assert_eq!(twice.code, cal::Code::Conflict);
    // the idempotency store: same key and input answers the same, other input is a conflict
    rec.remember("op", "k1", &1, &"answer")
        .await
        .expect("remember");
    assert_eq!(
        rec.replay::<String>("op", "k1", &1)
            .await
            .expect("replay")
            .as_deref(),
        Some("answer")
    );
    assert_eq!(
        rec.replay::<String>("op", "k1", &2)
            .await
            .expect_err("other input")
            .code,
        cal::Code::Conflict
    );
    assert!(
        rec.replay::<String>("op", "k2", &1)
            .await
            .expect("replay")
            .is_none()
    );
}

#[tokio::test]
async fn the_database_connection_uses_tls_and_trusts_only_the_given_ca() {
    use calg::record::Record;
    use std::path::Path;
    let (_pg, port) = pg::Pg::start_tls();
    let tls = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/pg/tls");
    let addr = format!("host=localhost port={port} user=calg dbname=postgres sslmode=require");

    // the right CA: the whole record works over TLS, and the session really is encrypted
    let rec = Record::connect(&addr, Some(&tls.join("ca.pem"))).expect("connect");
    rec.migrate().await.expect("migrate over TLS");
    let c = rec.client().await.expect("client");
    let ssl: bool = c
        .query_one(
            "SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()",
            &[],
        )
        .await
        .expect("pg_stat_ssl")
        .get(0);
    assert!(ssl, "the session is not encrypted");
    drop(c);

    // another CA: the server's certificate is refused
    let other = Record::connect(&addr, Some(&tls.join("other.pem"))).expect("builds");
    assert!(
        other.client().await.is_err(),
        "a certificate of another CA was accepted"
    );

    // the right CA but another server name: refused (the name is checked)
    let named = addr.replace("host=localhost", "host=127.0.0.1");
    let by_ip = Record::connect(&named, Some(&tls.join("ca.pem"))).expect("builds");
    assert!(
        by_ip.client().await.is_err(),
        "a certificate for another name was accepted"
    );

    // TLS demanded and no CA given: refused at once, never a quiet plain connection
    let err = Record::connect(&addr, None).err().expect("refused");
    assert!(err.reason.contains("CALG_DATABASE_CA"), "{}", err.reason);

    // a CA file without a certificate
    let empty = tempfile::NamedTempFile::new().expect("file");
    assert!(Record::connect(&addr, Some(empty.path())).is_err());
}

#[tokio::test]
async fn a_calendar_in_the_persons_home_is_own_whichever_way_the_at_sign_is_spelled() {
    let pg = pg::Pg::start();
    let rec = pg.record("t_home").await;
    let alice = rec.person("alice").await.expect("person");
    let conn = rec
        .insert_connection(&NewConnection {
            person: &alice,
            provider: Provider::Caldav,
            login: "a",
            credential: None,
            url: Some("https://x/"),
            key: None,
            state_by: "test",
            pairs: &[],
        })
        .await
        .expect("connection");
    // the server lists a literal @, the home is built with %40 (and the other way round); another
    // account's home is shared, spelled either way
    for (i, (home, mine, others)) in [
        (
            "/dav/cal/alice%40corbet.ch/",
            "/dav/cal/alice@corbet.ch/default/",
            "/dav/cal/bob@corbet.ch/team/",
        ),
        (
            "/dav/cal/alice@corbet.ch/",
            "/dav/cal/alice%40corbet.ch/default/",
            "/dav/cal/bob%40corbet.ch/team/",
        ),
    ]
    .into_iter()
    .enumerate()
    {
        // a home whose name only starts like ours is another home
        let near = format!("{}x/near/", home.trim_end_matches('/'));
        let seen = Discovered {
            ours: vec![
                cal(mine, "default"),
                cal(others, "team"),
                cal(&near, "near"),
            ],
            theirs: vec![],
        };
        reconcile(&rec, &conn, None, home, &seen)
            .await
            .expect("reconcile");
        let ours = rec.our_calendars(&alice).await.expect("calendars");
        let kind = |url: &str| {
            ours.iter()
                .find(|c| c.url == url)
                .unwrap_or_else(|| panic!("calendar {url}"))
                .kind
                .clone()
        };
        assert_eq!(kind(mine), "own", "case {i}: {home} holds {mine}");
        assert_eq!(
            kind(others),
            "shared",
            "case {i}: {home} does not hold {others}"
        );
    }
}

#[tokio::test]
async fn rollback_before_recheck_migration_is_documented_and_stop_clears_live_recheck_pairs() {
    let pg = pg::Pg::start();
    let rec = pg.record("t_rollback_recheck").await;
    let alice = rec.person("alice").await.expect("person");
    let cal = rec
        .add_our_calendar(&alice, "work", "/dav/cal/alice/work/", "own", true)
        .await
        .expect("cal");
    let conn = rec
        .insert_connection(&nc(&alice, "a", &[]))
        .await
        .expect("conn");
    rec.set_connection_state(&conn.id, ConnectionState::Live, "test", None)
        .await
        .expect("live");
    let pair = rec
        .insert_pair(
            &alice,
            &conn.id,
            &NewPair {
                ours: cal.id,
                theirs: External::new("caldav", "calendar", "/t/work/").expect("ext"),
                theirs_name: "work".into(),
                direction: Direction::Both,
                origin: Origin::Ticked,
                state: PairState::Live,
                why: None,
            },
        )
        .await
        .expect("pair");
    let c = rec.client().await.expect("client");
    c.execute(
        "UPDATE pair SET recheck = true WHERE id = $1",
        &[&calg::record::pid(pair.id)],
    )
    .await
    .expect("set recheck");
    let before: i64 = c
        .query_one(
            "SELECT count(*) FROM pair WHERE recheck AND state = 'live'",
            &[],
        )
        .await
        .expect("count")
        .get(0);
    assert_eq!(before, 1);

    rec.stop_connection(&conn.id, "test").await.expect("stop");
    let after: i64 = c
        .query_one(
            "SELECT count(*) FROM pair WHERE recheck AND state = 'live'",
            &[],
        )
        .await
        .expect("count")
        .get(0);
    assert_eq!(after, 0, "stop must move live recheck pairs out of live");

    let readme = include_str!("../README.md");
    assert!(
        readme.contains("0004_recheck")
            && readme.to_ascii_lowercase().contains("rolling back")
            && readme.to_ascii_lowercase().contains("stop every live pair")
            && readme.contains("recheck"),
        "README.md must document stopping live pairs with recheck before rolling back"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn preview_put_and_stop_connection_lock_in_the_same_order_without_deadlock() {
    let pg = pg::Pg::start();
    let rec = pg.record("t_preview_stop_order").await;
    let alice = rec.person("alice").await.expect("person");
    let conn = rec
        .insert_connection(&nc(&alice, "a", &[]))
        .await
        .expect("conn");
    rec.set_connection_state(&conn.id, ConnectionState::Live, "test", None)
        .await
        .expect("live");
    let p1 = cal::id::PreviewId::mint().expect("preview id");
    let row = |id: cal::id::PreviewId| calg::record::PreviewRow {
        id,
        person: alice,
        connection: conn.id,
        intent: "resume".into(),
        first_run: false,
        expires_at: std::time::SystemTime::now() + std::time::Duration::from_secs(3600),
        plans: "[]".into(),
    };
    rec.preview_put(&row(p1)).await.expect("initial preview");

    let mut locker = rec.client().await.expect("locker");
    let tx = locker.transaction().await.expect("begin");
    tx.query_one(
        "SELECT 1 FROM preview WHERE id = $1 FOR UPDATE",
        &[&calg::record::pid(p1)],
    )
    .await
    .expect("lock p1");

    let rec_put = rec.clone();
    let p2 = cal::id::PreviewId::mint().expect("preview id");
    let put_row = row(p2);
    let put_task = tokio::spawn(async move { rec_put.preview_put(&put_row).await });

    let probe = rec.client().await.expect("probe");
    let mut waited_1 = false;
    for _ in 0..100 {
        let n: i64 = probe
            .query_one(
                "SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock'",
                &[],
            )
            .await
            .expect("activity")
            .get(0);
        if n >= 1 {
            waited_1 = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(waited_1, "preview_put did not wait on preview row lock");

    let rec_stop = rec.clone();
    let cid = conn.id;
    let stop_task = tokio::spawn(async move { rec_stop.stop_connection(&cid, "alice").await });

    for _ in 0..100 {
        if stop_task.is_finished() {
            break;
        }
        let n: i64 = probe
            .query_one(
                "SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock'",
                &[],
            )
            .await
            .expect("activity")
            .get(0);
        if n >= 2 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }

    tx.rollback().await.expect("rollback");
    let put_res = put_task.await.expect("put join");
    let stop_res = stop_task.await.expect("stop join");
    assert!(put_res.is_ok(), "preview_put failed: {put_res:?}");
    assert!(stop_res.is_ok(), "stop_connection failed: {stop_res:?}");
    assert_eq!(
        rec.connection(&conn.id).await.expect("conn").state,
        ConnectionState::Stopped
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stop_connection_retries_on_deadlock_and_ends_stopped() {
    let pg = pg::Pg::start();
    let rec = pg.record("t_stop_retry_deadlock").await;
    let alice = rec.person("alice").await.expect("person");
    let conn = rec
        .insert_connection(&nc(&alice, "a", &[]))
        .await
        .expect("conn");
    rec.set_connection_state(&conn.id, ConnectionState::Live, "test", None)
        .await
        .expect("live");
    let p1 = cal::id::PreviewId::mint().expect("preview id");
    rec.preview_put(&calg::record::PreviewRow {
        id: p1,
        person: alice,
        connection: conn.id,
        intent: "resume".into(),
        first_run: false,
        expires_at: std::time::SystemTime::now() + std::time::Duration::from_secs(3600),
        plans: "[]".into(),
    })
    .await
    .expect("preview");

    // Force a real 40P01 deadlock by locking preview first, letting stop_connection lock connection
    // and wait on preview, then requesting FOR UPDATE on connection from the reverse transaction.
    let mut rev = rec.client().await.expect("rev");
    let tx = rev.transaction().await.expect("begin");
    tx.query_one(
        "SELECT 1 FROM preview WHERE id = $1 FOR UPDATE",
        &[&calg::record::pid(p1)],
    )
    .await
    .expect("lock preview");

    let rec_stop = rec.clone();
    let cid = conn.id;
    let stop_task = tokio::spawn(async move { rec_stop.stop_connection(&cid, "alice").await });

    let probe = rec.client().await.expect("probe");
    let mut waited = false;
    for _ in 0..100 {
        let n: i64 = probe
            .query_one(
                "SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND query LIKE '%DELETE FROM preview%'",
                &[],
            )
            .await
            .expect("activity")
            .get(0);
        if n >= 1 {
            waited = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(waited, "stop_connection did not wait on preview");

    // PostgreSQL picks one victim with 40P01; if stop_connection is chosen it must retry and succeed.
    let rev_res = tx
        .query_one(
            "SELECT 1 FROM connection WHERE id = $1 FOR UPDATE",
            &[&calg::record::pid(conn.id)],
        )
        .await;
    if rev_res.is_ok() {
        let _ = tx.rollback().await;
    }
    let stop_res = stop_task.await.expect("stop join");
    assert!(stop_res.is_ok(), "stop_connection failed: {stop_res:?}");
    assert_eq!(
        rec.connection(&conn.id).await.expect("conn").state,
        ConnectionState::Stopped
    );
}

#[tokio::test]
async fn reconcile_does_not_mark_calendar_vanished_on_percent_encoding_or_slash_spelling() {
    let pg = pg::Pg::start();
    let rec = pg.record("t_reconcile_norm_href").await;
    let alice = rec.person("alice").await.expect("person");
    let cal = rec
        .add_our_calendar(&alice, "work", "/dav/cal/alice/work/", "own", true)
        .await
        .expect("cal");
    let conn = rec
        .insert_connection(&nc(&alice, "a", &[]))
        .await
        .expect("conn");
    rec.set_connection_state(&conn.id, ConnectionState::Live, "test", None)
        .await
        .expect("live");
    let conn = rec.connection(&conn.id).await.expect("conn");
    let pair = rec
        .insert_pair(
            &alice,
            &conn.id,
            &NewPair {
                ours: cal.id,
                theirs: External::new("caldav", "calendar", "/t/a@b/work/").expect("ext"),
                theirs_name: "work".into(),
                direction: Direction::Both,
                origin: Origin::Ticked,
                state: PairState::Live,
                why: None,
            },
        )
        .await
        .expect("pair");
    let seen = calg::engine::Discovered {
        ours: Vec::new(),
        theirs: vec![calg::engine::DiscCal {
            href: "/t/a%40b/work".into(),
            name: "work".into(),
        }],
    };
    let out = calg::declare::reconcile(&rec, &conn, None, "/dav/cal/alice/", &seen)
        .await
        .expect("reconcile");
    assert!(out.vanished.is_empty(), "falsely vanished: {out:?}");
    assert_eq!(
        rec.pair(&pair.id).await.expect("pair").state,
        PairState::Live
    );
}

#[tokio::test]
async fn readme_rollback_sql_stops_all_live_pairs() {
    let pg = pg::Pg::start();
    let rec = pg.record("t_readme_rollback_sql").await;
    let alice = rec.person("alice").await.expect("person");
    let conn = rec
        .insert_connection(&nc(&alice, "a", &[]))
        .await
        .expect("conn");
    rec.set_connection_state(&conn.id, ConnectionState::Live, "test", None)
        .await
        .expect("live");

    let mk_pair = |name: &'static str, direction: Direction, state: PairState| {
        let rec = rec.clone();
        let cid = conn.id;
        async move {
            let cal = rec
                .add_our_calendar(
                    &alice,
                    name,
                    &format!("/dav/cal/alice/{name}/"),
                    "own",
                    true,
                )
                .await
                .expect("cal");
            rec.insert_pair(
                &alice,
                &cid,
                &NewPair {
                    ours: cal.id,
                    theirs: External::new("caldav", "calendar", &format!("/t/{name}/"))
                        .expect("ext"),
                    theirs_name: name.into(),
                    direction,
                    origin: Origin::Ticked,
                    state,
                    why: None,
                },
            )
            .await
            .expect("pair")
        }
    };

    let p_held = mk_pair("held", Direction::Both, PairState::Live).await;
    let p_recheck = mk_pair("recheck", Direction::Both, PairState::Live).await;
    let p_resolved = mk_pair("resolved", Direction::Both, PairState::Live).await;
    let p_clean = mk_pair("clean", Direction::Both, PairState::Live).await;
    let p_off = mk_pair("off", Direction::Off, PairState::Off).await;
    let p_paused = mk_pair("paused", Direction::Both, PairState::Held).await;

    let c = rec.client().await.expect("client");
    c.execute(
        "UPDATE pair SET recheck = true WHERE id = $1",
        &[&calg::record::pid(p_recheck.id)],
    )
    .await
    .expect("set recheck");

    let detail = format!("refused: {}", calg::mailsafe::NO_CANCEL_MAIL);
    rec.add_activity(
        &alice,
        &calg::activity::NewAct {
            connection: conn.id,
            pair: Some(p_held.id),
            run: None,
            uid: "m1".into(),
            flow: Some(cal::slots::g::Flow::In),
            kind: calg::activity::Kind::Error,
            title: "Meeting".into(),
            detail: detail.clone(),
            ok: false,
            from: Some("held".into()),
            to: Some("held".into()),
            counts: None,
            hidden: false,
        },
    )
    .await
    .expect("held act");
    rec.add_activity(
        &alice,
        &calg::activity::NewAct {
            connection: conn.id,
            pair: Some(p_resolved.id),
            run: None,
            uid: "m2".into(),
            flow: Some(cal::slots::g::Flow::In),
            kind: calg::activity::Kind::Error,
            title: "Old meeting".into(),
            detail,
            ok: true,
            from: Some("resolved".into()),
            to: Some("resolved".into()),
            counts: None,
            hidden: false,
        },
    )
    .await
    .expect("resolved act");

    let readme = include_str!("../README.md");
    let start = readme
        .find("`UPDATE pair SET state = 'stopped'")
        .expect("rollback SQL statement in README.md")
        + 1;
    let rest = &readme[start..];
    let end = rest.find('`').expect("closing backtick on rollback SQL");
    let sql = &rest[..end];
    c.execute(sql, &[]).await.expect("execute rollback SQL");

    for (name, id) in [
        ("held", p_held.id),
        ("recheck", p_recheck.id),
        ("resolved", p_resolved.id),
        ("clean", p_clean.id),
    ] {
        assert_eq!(
            rec.pair(&id).await.expect(name).state,
            PairState::Stopped,
            "live pair {name} must be stopped by README rollback SQL"
        );
    }
    assert_eq!(
        rec.pair(&p_off.id).await.expect("p_off").state,
        PairState::Off,
        "off pair must stay off"
    );
    assert_eq!(
        rec.pair(&p_paused.id).await.expect("p_paused").state,
        PairState::Held,
        "paused pair must stay held"
    );
}

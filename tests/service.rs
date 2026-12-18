//! The service's rules on the scripted engine and a real PostgreSQL: the traffic rows (S6), the removal limit
//! (count and percent), the stop flag of a run in flight, the timer with its back-off (D8), a tick that runs at
//! once, the first run's winner.

mod pg;

use std::{sync::Arc, time::Duration};

use calg::activity::Kind;
use calg::engine::{EngineError, Fault, Scripted};
use calg::record::Record;
use calg::service::{Intent, NoServers, Service, Settings, Wiring};
use call::convention::agent::Context;
use call::convention::envelope::{Actor, Cause};
use call::convention::external::External;
use call::id::{ConnectionId, PairId, PersonId};
use call::slots::g::{
    Candidate, ConnectionState, Direction, Flow, Op, PairState, Planned, Provider,
};

fn cx(key: &str) -> Context {
    let o = External::new("test", "svc", key).expect("external");
    Context {
        actor: Actor::Outside(o.clone()),
        cause: Cause::Outside(o),
        run: None,
        key: call::convention::agent::IdempotencyKey::new(key).expect("key"),
    }
}

struct W<Wr: Wiring = NoServers> {
    svc: Service<Arc<Scripted>, Wr>,
    engine: Arc<Scripted>,
    rec: Record,
    person: PersonId,
    conn: ConnectionId,
    pair: PairId,
    _pg: pg::Pg,
}

fn op(pair: PairId, uid: &str, flow: Flow, o: Op, title: &str) -> Planned {
    Planned {
        pair,
        uid: uid.into(),
        flow,
        op: o,
        title: title.into(),
        detail: String::new(),
    }
}

/// A live connection with one live pair.
async fn world(db: &str, settings: Settings) -> W {
    world_with(db, settings, NoServers).await
}

async fn world_with<Wr: Wiring>(db: &str, settings: Settings, wiring: Wr) -> W<Wr> {
    let pg = pg::Pg::start();
    let rec = pg.record(db).await;
    let engine = Arc::new(Scripted::default());
    let svc = Service::new(rec.clone(), engine.clone(), wiring, settings);
    let person = rec.person("alice").await.expect("person");
    let cal = rec
        .add_our_calendar(&person, "work", "/cal/alice/work/", "own", true)
        .await
        .expect("calendar");
    let conn = svc
        .propose(
            &cx("p"),
            &person,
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
    let pair = rec.pairs_of(&conn.id).await.expect("pairs")[0].id;
    let prev = svc
        .confirm_view(None, &conn.id, Intent::Confirm, None)
        .await
        .expect("confirm");
    svc.execute_preview(&cx("x"), None, &prev.id, Some(calg::engine::Winner::Ours))
        .await
        .expect("execute");
    W {
        svc,
        engine,
        rec,
        person,
        conn: conn.id,
        pair,
        _pg: pg,
    }
}

fn quiet() -> Settings {
    Settings {
        timers: false,
        ..Settings::default()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failing_item_is_one_row_that_is_rewritten_and_a_removal_keeps_its_title() {
    let w = world("svc_rows", quiet()).await;
    w.engine.fail("u1", "HTTP 500 from the provider");
    w.engine.seed(
        &w.conn,
        vec![op(w.pair, "u1", Flow::In, Op::Add, "Dentist")],
    );
    let r = w.svc.run_now(&cx("r1"), &w.conn).await.expect("run");
    assert_eq!(r.rows.len(), 1);
    assert_eq!((r.rows[0].kind, r.rows[0].ok), (Kind::Error, false));
    let id = r.rows[0].id;
    // it fails again: the same row, rewritten, not a second one
    w.engine.seed(
        &w.conn,
        vec![op(w.pair, "u1", Flow::In, Op::Add, "Dentist")],
    );
    w.svc.run_now(&cx("r2"), &w.conn).await.expect("run");
    let all = w
        .rec
        .activity_after(&w.person, 0, 100, false)
        .await
        .expect("rows");
    assert_eq!(
        all.iter().filter(|r| r.kind == Kind::Error).count(),
        1,
        "one row per failing item"
    );
    // it goes through: the same row becomes the add, ok
    w.engine.heal("u1");
    w.engine.seed(
        &w.conn,
        vec![op(w.pair, "u1", Flow::In, Op::Add, "Dentist")],
    );
    let r = w.svc.run_now(&cx("r3"), &w.conn).await.expect("run");
    assert_eq!(r.rows[0].id, id, "the row keeps its id");
    assert_eq!((r.rows[0].kind, r.rows[0].ok), (Kind::Add, true));
    assert!(r.rows[0].updated_at >= r.rows[0].at);
    // a removal comes without a title (the item is gone from both sides): the last row's title is used
    w.engine
        .seed(&w.conn, vec![op(w.pair, "u1", Flow::In, Op::Remove, "")]);
    let r = w.svc.run_now(&cx("r4"), &w.conn).await.expect("run");
    assert_eq!(
        (r.rows[0].kind, r.rows[0].title.as_str()),
        (Kind::Remove, "Dentist")
    );
    // a conflict row keeps the losing text
    let mut c = op(w.pair, "c1", Flow::Out, Op::Conflict, "Budget");
    c.detail = "SUMMARY:Budget (theirs)".into();
    w.engine.seed(&w.conn, vec![c]);
    let r = w.svc.run_now(&cx("r5"), &w.conn).await.expect("run");
    assert_eq!(r.rows[0].kind, Kind::Conflict);
    assert_eq!(r.rows[0].detail, "SUMMARY:Budget (theirs)");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_bulk_run_is_one_summary_row_with_counts_and_the_items_stay_on_demand() {
    let w = world("svc_bulk", quiet()).await;
    let ops: Vec<_> = (0..60)
        .map(|i| {
            op(
                w.pair,
                &format!("b{i}"),
                Flow::In,
                Op::Add,
                &format!("Item {i}"),
            )
        })
        .chain((0..5).map(|i| op(w.pair, &format!("c{i}"), Flow::Out, Op::Change, "Moved")))
        .collect();
    w.engine.seed(&w.conn, ops);
    let r = w.svc.run_now(&cx("b1"), &w.conn).await.expect("run");
    assert!(r.rows.is_empty(), "no item row reaches the page");
    let shown = w
        .rec
        .activity_after(&w.person, 0, 1000, false)
        .await
        .expect("rows");
    let sums: Vec<_> = shown.iter().filter(|r| r.kind == Kind::Summary).collect();
    assert_eq!(sums.len(), 1, "one row per run");
    let c = sums[0].counts.expect("counts");
    assert_eq!((c.add, c.change, c.remove), (60, 5, 0));
    assert!(
        shown.iter().all(|r| r.kind != Kind::Add),
        "the items are hidden"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_removal_limit_counts_events_and_percent_and_a_stop_beats_a_held_pair() {
    let w = world("svc_limit", quiet()).await;
    // 3 removals of 100: under 10 events and 10 %
    w.engine.set_our_items(Some(100));
    let rm = |n: usize| -> Vec<Planned> {
        (0..n)
            .map(|i| {
                op(
                    w.pair,
                    &format!("r{i}"),
                    Flow::In,
                    Op::Remove,
                    &format!("R{i}"),
                )
            })
            .collect()
    };
    w.engine.seed(&w.conn, rm(3));
    let r = w.svc.run_now(&cx("l1"), &w.conn).await.expect("run");
    assert_eq!(r.rows.len(), 3);
    // 8 removals of 40: under 10 events but over 10 %
    w.engine.set_our_items(Some(40));
    w.engine.seed(&w.conn, rm(8));
    let r = w.svc.run_now(&cx("l2"), &w.conn).await.expect("run");
    assert!(r.rows.is_empty());
    let p = w.rec.pair(&w.pair).await.expect("pair");
    assert_eq!(p.state, PairState::Held);
    assert!(
        p.reason.unwrap_or_default().contains('%'),
        "the reason names the percent rule"
    );
    // a stop turns the held pair into a stopped one; nothing is deleted by it
    w.svc.stop(&cx("l3"), None, &w.conn).await.expect("stop");
    assert_eq!(
        w.rec.pair(&w.pair).await.expect("pair").state,
        PairState::Stopped
    );
    // the percent bound is the person's own: raised, the same removals pass
    w.rec
        .set_limit(&w.person, 10, Some(50))
        .await
        .expect("limit");
    w.engine.seed(&w.conn, rm(8));
    let prev = w
        .svc
        .confirm_view(None, &w.conn, Intent::Resume, None)
        .await
        .expect("resume");
    assert_eq!(prev.pairs[0].inward.remove, 8);
}

fn removals(w: &W, n: usize) -> Vec<Planned> {
    (0..n)
        .map(|i| {
            op(
                w.pair,
                &format!("r{i}"),
                Flow::In,
                Op::Remove,
                &format!("R{i}"),
            )
        })
        .collect()
}

/// The rule: more than 10 events, or more than 10 % of a calendar that holds at least 20 events. A single removal
/// in a small calendar is not a mass removal.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_percent_half_of_the_limit_applies_from_twenty_events_on() {
    let w = world("svc_limit_small", quiet()).await;
    // (events in our calendar, removals): none of these holds the pair
    for (i, (size, n)) in [(5, 1), (15, 3), (19, 5), (20, 2), (100, 10)]
        .into_iter()
        .enumerate()
    {
        w.engine.set_our_items(Some(size));
        w.engine.seed(&w.conn, removals(&w, n));
        let r = w
            .svc
            .run_now(&cx(&format!("s{i}")), &w.conn)
            .await
            .expect("run");
        assert_eq!(r.rows.len(), n, "{n} of {size} passes");
        assert_eq!(
            w.rec.pair(&w.pair).await.expect("pair").state,
            PairState::Live,
            "{n} of {size} does not hold"
        );
    }
    // 3 of 20 is 15 %: held, for the percent
    w.engine.set_our_items(Some(20));
    w.engine.seed(&w.conn, removals(&w, 3));
    let r = w.svc.run_now(&cx("s9"), &w.conn).await.expect("run");
    assert!(r.rows.is_empty());
    let p = w.rec.pair(&w.pair).await.expect("pair");
    assert_eq!(p.state, PairState::Held);
    assert!(p.reason.unwrap_or_default().contains("3 of 20"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn more_than_ten_removals_hold_a_pair_in_any_calendar() {
    let w = world("svc_limit_count", quiet()).await;
    // 10 of 200 is 5 % and 10 events: passes; 11 is more than 10 events: held
    w.engine.set_our_items(Some(200));
    w.engine.seed(&w.conn, removals(&w, 10));
    let r = w.svc.run_now(&cx("c1"), &w.conn).await.expect("run");
    assert_eq!(r.rows.len(), 10);
    w.engine.seed(&w.conn, removals(&w, 11));
    let r = w.svc.run_now(&cx("c2"), &w.conn).await.expect("run");
    assert!(r.rows.is_empty());
    let p = w.rec.pair(&w.pair).await.expect("pair");
    assert_eq!(p.state, PairState::Held);
    let why = p.reason.unwrap_or_default();
    assert!(why.contains("11") && why.contains("10"), "{why}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_first_run_needs_a_winner_and_a_stop_voids_the_previews() {
    let pg = pg::Pg::start();
    let rec = pg.record("svc_first").await;
    let engine = Arc::new(Scripted::default());
    let svc = Service::new(rec.clone(), engine.clone(), NoServers, quiet());
    let person = rec.person("alice").await.expect("person");
    let cal = rec
        .add_our_calendar(&person, "work", "/cal/alice/work/", "own", true)
        .await
        .expect("calendar");
    let conn = svc
        .propose(
            &cx("f1"),
            &person,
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
    let prev = svc
        .confirm_view(Some(&person), &conn.id, Intent::Confirm, None)
        .await
        .expect("confirm");
    assert!(prev.first_run);
    let e = svc
        .execute_preview(&cx("f2"), Some(&person), &prev.id, None)
        .await
        .expect_err("no winner");
    assert_eq!(e.refusal.code, call::convention::agent::Code::Invalid);
    // another person cannot execute it
    let bob = rec.person("bob").await.expect("person");
    let e = svc
        .execute_preview(
            &cx("f3"),
            Some(&bob),
            &prev.id,
            Some(calg::engine::Winner::Theirs),
        )
        .await
        .expect_err("not bob's");
    assert_eq!(e.refusal.code, call::convention::agent::Code::NotFound);
    svc.stop(&cx("f4"), Some(&person), &conn.id)
        .await
        .expect("stop");
    let e = svc
        .execute_preview(
            &cx("f5"),
            Some(&person),
            &prev.id,
            Some(calg::engine::Winner::Theirs),
        )
        .await
        .expect_err("voided");
    assert_eq!(e.refusal.code, call::convention::agent::Code::NotFound);
    assert_eq!(
        svc.connections(&person).await.expect("conns")[0].state,
        ConnectionState::Stopped
    );
    // after the first run, the next preview is no first run
    let prev = svc
        .confirm_view(None, &conn.id, Intent::Resume, None)
        .await
        .expect("resume");
    svc.execute_preview(
        &cx("f6"),
        None,
        &prev.id,
        Some(calg::engine::Winner::Theirs),
    )
    .await
    .expect("execute");
    let prev = svc.confirm_view(None, &conn.id, Intent::Resume, None).await;
    assert!(prev.is_err(), "live, nothing waits");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_timer_runs_on_its_interval_a_tick_runs_at_once_and_a_busy_server_slows_it() {
    let w = world(
        "svc_timer",
        Settings {
            interval: Duration::from_millis(150),
            timers: true,
            ..Settings::default()
        },
    )
    .await;
    let runs = |w: &W| {
        w.engine
            .executed()
            .iter()
            .filter(|(c, _)| *c == w.conn)
            .count()
    };
    let base = runs(&w);
    w.svc.start().await.expect("start");
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let steady = runs(&w) - base;
    assert!(
        (4..=9).contains(&steady),
        "about one run per 150 ms, got {steady}"
    );
    // the server asks for less traffic with a Retry-After: the timer waits at least that long
    w.engine.set_backoff(Some(Duration::from_millis(800)));
    tokio::time::sleep(Duration::from_millis(400)).await;
    let before = runs(&w);
    tokio::time::sleep(Duration::from_millis(1200)).await;
    let slowed = runs(&w) - before;
    assert!(
        slowed <= 2,
        "a busy server slows the timer, got {slowed} runs in 1.2 s"
    );
    // a login refused: the run fails as a whole, one error row, the connection stays live and shows why
    w.engine.set_backoff(None);
    w.engine.fail_runs(Some(EngineError {
        fault: Fault::Login,
        message: "401".into(),
        retry_after: None,
    }));
    w.svc.kick(&w.conn);
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let c = w.rec.connection(&w.conn).await.expect("conn");
    assert_eq!(c.state, ConnectionState::Live);
    assert!(
        c.last_error.unwrap_or_default().contains("login"),
        "the page shows why the last run failed"
    );
    let rows = w
        .rec
        .activity_after(&w.person, 0, 100, false)
        .await
        .expect("rows");
    assert_eq!(
        rows.iter()
            .filter(|r| r.kind == Kind::Error && r.pair.is_none())
            .count(),
        1,
        "one row, rewritten"
    );
    w.svc.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_tick_runs_the_connection_at_once() {
    let w = world(
        "svc_tick",
        Settings {
            interval: Duration::from_secs(3600),
            timers: true,
            ..Settings::default()
        },
    )
    .await;
    w.engine.seed(
        &w.conn,
        vec![op(w.pair, "t1", Flow::In, Op::Add, "Ticked in")],
    );
    w.svc.start().await.expect("start");
    // the first wake of the timer is at once (it reads the state), then an hour passes; a tick wakes it
    w.svc
        .tick(&cx("t0"), None, &w.pair, Direction::Off)
        .await
        .expect("off");
    w.engine.seed(
        &w.conn,
        vec![op(w.pair, "t2", Flow::In, Op::Add, "After the tick")],
    );
    w.svc
        .tick(&cx("t1"), None, &w.pair, Direction::Both)
        .await
        .expect("on");
    tokio::time::sleep(Duration::from_millis(800)).await;
    let rows = w
        .rec
        .activity_after(&w.person, 0, 100, false)
        .await
        .expect("rows");
    assert!(
        rows.iter().any(|r| r.title == "After the tick"),
        "the tick ran the pair now: {rows:?}"
    );
    w.svc.shutdown();
}

// ---- our server pushes: one event stream per person ---------------------------------------------------

mod jmap;

/// The scripted wiring with a JMAP server of our side.
struct PushWiring {
    session: String,
    tokens: Arc<jmap::Tokens>,
}

impl Wiring for PushWiring {
    async fn endpoints(
        &self,
        person: &str,
        conn: &calg::record::ConnRow,
    ) -> Result<calg::engine::Endpoints, calg::service::EndpointError> {
        NoServers.endpoints(person, conn).await
    }
    fn push_source(&self, _: &PersonId) -> Option<calg::push::PushSource> {
        Some(calg::push::PushSource {
            session_url: self.session.clone(),
            bearer: self.tokens.clone(),
        })
    }
    fn home(&self, person: &str) -> String {
        format!("/cal/{person}/")
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_state_change_on_our_server_runs_the_connection_and_the_last_stop_closes_the_stream() {
    let j = jmap::serve().await;
    j.accept("t0");
    let w = world_with(
        "svc_push",
        Settings {
            // an hour: only a kick can start a run
            interval: Duration::from_secs(3600),
            timers: true,
            push: calg::push::PushConfig {
                ping: 30,
                debounce: Duration::from_millis(150),
                backoff: (Duration::from_millis(60), Duration::from_millis(240)),
            },
            ..Settings::default()
        },
        PushWiring {
            session: j.session_url(),
            tokens: jmap::Tokens::new("t0"),
        },
    )
    .await;
    let runs = |w: &W<PushWiring>| {
        w.engine
            .executed()
            .iter()
            .filter(|(c, _)| *c == w.conn)
            .count()
    };
    w.svc.start().await.expect("start");
    assert!(
        j.until(3000, |j| j.open() == 1).await,
        "the person's stream is open once the timer runs"
    );
    // the first wake of the timer reads the state; let it settle
    tokio::time::sleep(Duration::from_millis(500)).await;
    let base = runs(&w);

    // a burst of changes: one run
    for _ in 0..4 {
        j.change(&["CalendarEvent"]);
    }
    tokio::time::sleep(Duration::from_millis(1000)).await;
    assert_eq!(runs(&w) - base, 1, "a burst runs the connection once");
    assert_eq!(j.streams().len(), 1, "one stream, not one per pair or run");

    // the person's last live connection stops: the stream is closed
    w.svc.stop_all(&cx("s"), &w.person).await.expect("stop");
    assert!(
        j.until(3000, |j| j.open() == 0).await,
        "the stream closes with the last live connection"
    );
    w.svc.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn push_off_holds_no_stream() {
    let j = jmap::serve().await;
    j.accept("t0");
    let w = world_with(
        "svc_push_off",
        Settings {
            interval: Duration::from_secs(3600),
            timers: true,
            ours_push: false,
            ..Settings::default()
        },
        PushWiring {
            session: j.session_url(),
            tokens: jmap::Tokens::new("t0"),
        },
    )
    .await;
    w.svc.start().await.expect("start");
    tokio::time::sleep(Duration::from_millis(800)).await;
    assert_eq!(j.sessions(), 0, "the server was never asked");
    w.svc.shutdown();
}

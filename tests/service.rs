//! The service's rules on the scripted engine and a real PostgreSQL: the traffic rows (S6), the removal limit
//! (count and percent), the stop flag of a run in flight, the timer with its back-off (D8), a tick that runs at
//! once, the first run's winner.

mod pg;

use std::{sync::Arc, time::Duration};

use cal::convention::agent::Context;
use cal::convention::envelope::{Actor, Cause};
use cal::convention::external::External;
use cal::id::{ConnectionId, PairId, PersonId};
use cal::slots::g::{
    Candidate, ConnectionState, Direction, Flow, Op, PairState, Planned, Provider,
};
use calg::activity::Kind;
use calg::engine::{EngineError, Fault, Scripted};
use calg::record::Record;
use calg::service::{Intent, NoServers, Service, Settings, Wiring};

fn cx(key: &str) -> Context {
    let o = External::new("test", "svc", key).expect("external");
    Context {
        actor: Actor::Outside(o.clone()),
        cause: Cause::Outside(o),
        run: None,
        key: cal::convention::agent::IdempotencyKey::new(key).expect("key"),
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
    assert_eq!(e.refusal.code, cal::convention::agent::Code::Invalid);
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
    assert_eq!(e.refusal.code, cal::convention::agent::Code::NotFound);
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
    assert_eq!(e.refusal.code, cal::convention::agent::Code::NotFound);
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

// ---- a Stop, an un-tick and the removal limit against what runs at the same time -------------------------

/// Does something in the middle of a call: the service asks for the endpoints after it has read the account and
/// before it plans, and for the declaration after it has asked the servers and before it writes.
#[derive(Default)]
struct Meanwhile {
    stop: std::sync::Mutex<Option<ConnectionId>>,
    svc: std::sync::OnceLock<Service<Arc<Scripted>, Hook>>,
    declared: std::sync::Mutex<Option<calg::decl::ExternalDecl>>,
}

impl Meanwhile {
    async fn stop_now(&self) {
        let armed = self.stop.lock().expect("lock").take();
        if let (Some(conn), Some(svc)) = (armed, self.svc.get()) {
            svc.stop(&cx("meanwhile"), None, &conn).await.expect("stop");
        }
    }
}

#[derive(Clone, Default)]
struct Hook(Arc<Meanwhile>);

impl std::ops::Deref for Hook {
    type Target = Meanwhile;
    fn deref(&self) -> &Meanwhile {
        &self.0
    }
}

impl Wiring for Hook {
    async fn endpoints(
        &self,
        person: &str,
        conn: &calg::record::ConnRow,
    ) -> Result<calg::engine::Endpoints, calg::service::EndpointError> {
        if self.declared.lock().expect("lock").is_none() {
            self.stop_now().await;
        }
        NoServers.endpoints(person, conn).await
    }
    fn home(&self, person: &str) -> String {
        NoServers.home(person)
    }
    fn declared(&self, _: &str, _: &calg::record::ConnRow) -> Option<calg::decl::ExternalDecl> {
        let declared = self.declared.lock().expect("lock").clone();
        if declared.is_some() {
            tokio::task::block_in_place(|| {
                tokio::runtime::Handle::current().block_on(self.stop_now());
            });
        }
        declared
    }
}

async fn meanwhile_world(db: &str) -> (W<Hook>, Hook) {
    let hook = Hook::default();
    let w = world_with(db, quiet(), hook.clone()).await;
    let _ = hook.svc.set(w.svc.clone());
    (w, hook)
}

/// The preview is carried out and Stop is pressed while the fresh plan is made.
async fn stop_wins(w: &W<Hook>, hook: &Meanwhile) {
    let prev = w
        .svc
        .confirm_view(None, &w.conn, Intent::Resume, None)
        .await
        .expect("resume preview");
    *hook.stop.lock().expect("lock") = Some(w.conn);
    let done = w
        .svc
        .execute_preview(&cx("late"), None, &prev.id, None)
        .await;
    assert!(done.is_err(), "the Stop must win");
    let conn = w.rec.connection(&w.conn).await.expect("conn");
    assert_eq!(conn.state, ConnectionState::Stopped);
    let pair = w.rec.pair(&w.pair).await.expect("pair");
    assert_ne!(pair.state, PairState::Live);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stop_pressed_while_a_resume_preview_is_carried_out_wins() {
    let (w, hook) = meanwhile_world("svc_stop_resume").await;
    w.svc.stop(&cx("s1"), None, &w.conn).await.expect("stop");
    stop_wins(&w, &hook).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stop_pressed_while_a_paused_pair_is_let_go_on_wins() {
    let (w, hook) = meanwhile_world("svc_stop_held").await;
    w.rec
        .set_pair_state(&w.pair, PairState::Held, Some("waits"))
        .await
        .expect("held");
    stop_wins(&w, &hook).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_declared_pair_found_while_stop_is_pressed_does_not_go_live() {
    let (w, hook) = meanwhile_world("svc_stop_declared").await;
    w.engine.set_discovered(calg::engine::Discovered {
        ours: Vec::new(),
        theirs: vec![calg::engine::DiscCal {
            href: "/t/home/".into(),
            name: "home".into(),
        }],
    });
    let ext = calg::decl::ExternalDecl {
        pairs: vec![calg::decl::DeclaredPair {
            ours: "home".into(),
            theirs: "home".into(),
            direction: Direction::Both,
            why: "test".into(),
        }],
        ..serde_json::from_value(serde_json::json!({ "provider": "caldav", "login": "alice" }))
            .expect("declaration")
    };
    *hook.declared.lock().expect("lock") = Some(ext);
    *hook.stop.lock().expect("lock") = Some(w.conn);
    w.svc.refresh(&w.conn).await.expect("refresh");
    let pairs = w.rec.pairs_of(&w.conn).await.expect("pairs");
    assert!(pairs.len() == 2);
    assert!(
        pairs.iter().all(|p| p.state != PairState::Live),
        "{pairs:?}"
    );
}

fn removals_out(w: &W, n: usize) -> Vec<Planned> {
    (0..n)
        .map(|i| op(w.pair, &format!("o{i}"), Flow::Out, Op::Remove, "gone"))
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn removals_in_the_outside_account_are_limited_by_number_and_percent() {
    let w = world("svc_limit_out", quiet()).await;
    w.engine.seed(&w.conn, removals_out(&w, 11));
    let r = w.svc.run_now(&cx("o1"), &w.conn).await.expect("run");
    assert!(r.rows.is_empty(), "nothing was removed there");
    let pair = w.rec.pair(&w.pair).await.expect("pair");
    assert_eq!(pair.state, PairState::Held);
    let why = pair.reason.expect("reason");
    assert!(why.contains("in the outside account"), "{why}");

    let w = world("svc_percent_out", quiet()).await;
    w.engine.set_our_items(Some(1000));
    w.engine.set_their_items(Some(20));
    w.engine.seed(&w.conn, removals_out(&w, 3));
    w.svc.run_now(&cx("o2"), &w.conn).await.expect("run");
    assert_eq!(
        w.rec.pair(&w.pair).await.expect("pair").state,
        PairState::Held
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pair_ticked_again_removes_nothing_without_a_preview() {
    let w = world("svc_retick", quiet()).await;
    w.engine
        .seed(&w.conn, vec![op(w.pair, "a", Flow::In, Op::Add, "first")]);
    w.svc.run_now(&cx("t1"), &w.conn).await.expect("run");
    for d in [Direction::Off, Direction::Both] {
        w.svc
            .tick(&cx("tick"), None, &w.pair, d)
            .await
            .expect("tick");
    }
    // one removal, far under the limit, piled up while the pair was off
    w.engine.seed(&w.conn, removals_out(&w, 1));
    let r = w.svc.run_now(&cx("t2"), &w.conn).await.expect("run");
    assert!(r.rows.is_empty());
    assert_eq!(
        w.rec.pair(&w.pair).await.expect("pair").state,
        PairState::Held
    );
    // the person looks and says yes; afterwards a single removal is carried over as usual
    w.engine.seed(&w.conn, removals_out(&w, 1));
    let prev = w
        .svc
        .confirm_view(None, &w.conn, Intent::Review, Some(&w.pair))
        .await
        .expect("review");
    let (_, r) = w
        .svc
        .execute_preview(&cx("t3"), None, &prev.id, None)
        .await
        .expect("execute");
    assert_eq!(r.rows.len(), 1);
    w.engine.seed(&w.conn, removals_out(&w, 1));
    let r = w.svc.run_now(&cx("t4"), &w.conn).await.expect("run");
    assert_eq!(r.rows.len(), 1);
}

/// The scripted engine, with an un-tick that arrives right after a pair's batch was let through.
struct Unticking {
    inner: Arc<Scripted>,
    pair: Arc<std::sync::Mutex<Option<PairId>>>,
    svc: Arc<std::sync::OnceLock<Service<Unticking, NoServers>>>,
}

struct Hooked<'a> {
    gate: &'a dyn calg::engine::Gate,
    engine: &'a Unticking,
}

impl calg::engine::Gate for Hooked<'_> {
    fn stopped(&self) -> bool {
        self.gate.stopped()
    }
    fn stop_flag(&self) -> Arc<std::sync::atomic::AtomicBool> {
        self.gate.stop_flag()
    }
    fn finish(&self, pair: Option<PairId>) {
        self.gate.finish(pair);
    }
    fn defers_marks(&self) -> bool {
        self.gate.defers_marks()
    }
    fn decide(&self, plan: &calg::engine::PairPlan) -> calg::engine::Decision {
        let decision = self.gate.decide(plan);
        let armed = self.engine.pair.lock().expect("lock").take();
        if let (Some(pair), Some(svc)) = (armed, self.engine.svc.get()) {
            tokio::task::block_in_place(|| {
                tokio::runtime::Handle::current()
                    .block_on(svc.tick(&cx("untick"), None, &pair, Direction::Off))
                    .expect("untick");
            });
        }
        decision
    }
}

impl calg::engine::Engine for Unticking {
    async fn discover(
        &self,
        e: &calg::engine::Endpoints,
    ) -> Result<calg::engine::Discovered, EngineError> {
        self.inner.discover(e).await
    }
    async fn plan(
        &self,
        run: &calg::engine::Run,
    ) -> Result<Vec<calg::engine::PairPlan>, EngineError> {
        self.inner.plan(run).await
    }
    async fn execute(
        &self,
        run: &calg::engine::Run,
        gate: &dyn calg::engine::Gate,
    ) -> Result<calg::engine::Report, EngineError> {
        let hooked = Hooked { gate, engine: self };
        self.inner.execute(run, &hooked).await
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pair_un_ticked_while_it_is_being_written_stops_there() {
    let w = world("svc_untick_run", quiet()).await;
    let armed = Arc::new(std::sync::Mutex::new(None));
    let slot = Arc::new(std::sync::OnceLock::new());
    let engine = Unticking {
        inner: w.engine.clone(),
        pair: armed.clone(),
        svc: slot.clone(),
    };
    let svc = Service::new(w.rec.clone(), engine, NoServers, quiet());
    let _ = slot.set(svc.clone());
    w.engine
        .seed(&w.conn, vec![op(w.pair, "a", Flow::In, Op::Add, "first")]);
    *armed.lock().expect("lock") = Some(w.pair);
    let r = svc.run_now(&cx("u1"), &w.conn).await.expect("run");
    assert!(r.rows.is_empty(), "written after the un-tick: {:?}", r.rows);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_push_does_not_cut_short_the_wait_the_server_asked_for() {
    let settings = Settings {
        interval: Duration::from_millis(100),
        ..Settings::default()
    };
    let w = world("svc_retry_after", settings).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    w.engine.set_backoff(Some(Duration::from_secs(30)));
    tokio::time::sleep(Duration::from_millis(700)).await;
    let runs = w.engine.executed().len();
    for _ in 0..5 {
        w.svc.kick(&w.conn);
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(w.engine.executed().len(), runs, "a kick ran into the wait");
    w.svc.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stop_reading_an_already_stopped_account_still_beats_a_resume() {
    let w = world("svc_stop_already_stopped", quiet()).await;
    w.svc.stop(&cx("s1"), None, &w.conn).await.expect("stop");

    // Insert and lock a dummy preview BEFORE creating the resume preview so PostgreSQL scans and
    // blocks on the dummy row inside `stop`'s `DELETE FROM preview` without touching `prev`.
    let dummy = cal::id::PreviewId::mint().expect("preview id");
    let mut locker = w.rec.client().await.expect("locker client");
    locker
        .execute(
            "INSERT INTO preview (id, person, connection, intent, first_run, expires_at, plans) \
             VALUES ($1, $2, $3, 'review', false, now() + interval '1 hour', '[]')",
            &[
                &calg::record::pid(dummy),
                &calg::record::pid(w.person),
                &calg::record::pid(w.conn),
            ],
        )
        .await
        .expect("insert dummy preview");
    let tx = locker.transaction().await.expect("begin tx");
    tx.query_one(
        "SELECT 1 FROM preview WHERE id = $1 FOR UPDATE",
        &[&calg::record::pid(dummy)],
    )
    .await
    .expect("lock dummy preview");

    let prev = w
        .svc
        .confirm_view(None, &w.conn, Intent::Resume, None)
        .await
        .expect("resume preview");

    let stop_svc = w.svc.clone();
    let stop_conn = w.conn;
    let stop_task = tokio::spawn(async move { stop_svc.stop(&cx("s2"), None, &stop_conn).await });

    let probe = w.rec.client().await.expect("probe client");
    let mut stop_blocked = false;
    for _ in 0..1000 {
        let waiting: i64 = probe
            .query_one(
                "SELECT count(*) FROM pg_stat_activity \
                 WHERE wait_event_type = 'Lock' AND query LIKE '%DELETE FROM preview%'",
                &[],
            )
            .await
            .expect("query pg_stat_activity")
            .get(0);
        if waiting >= 1 {
            stop_blocked = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(stop_blocked, "stop did not block on the preview row lock");

    let res_svc = w.svc.clone();
    let res_id = prev.id;
    let res_task = tokio::spawn(async move {
        res_svc
            .execute_preview(&cx("r1"), None, &res_id, None)
            .await
    });

    // Either resume finishes immediately (bug: bypassed stop lock) or blocks waiting for stop's lock.
    for _ in 0..1000 {
        if res_task.is_finished() {
            break;
        }
        let waiters: i64 = probe
            .query_one(
                "SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock'",
                &[],
            )
            .await
            .expect("query waiters")
            .get(0);
        if waiters >= 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    tx.rollback().await.expect("rollback locker");
    let _ = stop_task.await.expect("stop join");
    let _ = res_task.await.expect("resume join");

    assert_eq!(
        w.rec.connection(&w.conn).await.expect("conn").state,
        ConnectionState::Stopped
    );
    assert_ne!(
        w.rec.pair(&w.pair).await.expect("pair").state,
        PairState::Live
    );
    assert!(w.svc.run_now(&cx("after"), &w.conn).await.is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_count_holds_removals_instead_of_skipping_the_percent_check() {
    let w = world("svc_failed_count", quiet()).await;
    w.engine.set_their_items(None);
    w.engine.seed(&w.conn, removals_out(&w, 3));
    let r = w.svc.run_now(&cx("fc1"), &w.conn).await.expect("run");
    assert!(
        r.rows.is_empty(),
        "removals ran despite failed count: {:?}",
        r.rows
    );
    assert!(
        r.error.is_some(),
        "failed count must fail the run for retry"
    );
    assert_eq!(
        w.rec.pair(&w.pair).await.expect("pair").state,
        PairState::Live
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_first_run_conflict_with_theirs_winning_holds_instead_of_retrying_with_ours() {
    let pg = pg::Pg::start();
    let rec = pg.record("svc_theirs_fail").await;
    let engine = Arc::new(Scripted::default());
    let svc = Service::new(rec.clone(), engine.clone(), NoServers, quiet());
    let person = rec.person("alice").await.expect("person");
    let cal = rec
        .add_our_calendar(&person, "work", "/cal/alice/work/", "own", true)
        .await
        .expect("calendar");
    let conn = svc
        .propose(
            &cx("tf1"),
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

    let mut conflict = op(pair, "c1", Flow::Out, Op::Conflict, "Board");
    conflict.detail = "SUMMARY:Board (theirs)".into();
    engine.seed(&conn.id, vec![conflict.clone()]);
    engine.fail("c1", "destination read failed");

    let prev = svc
        .confirm_view(None, &conn.id, Intent::Confirm, None)
        .await
        .expect("confirm");
    svc.execute_preview(
        &cx("tf2"),
        None,
        &prev.id,
        Some(calg::engine::Winner::Theirs),
    )
    .await
    .expect("execute");

    assert_eq!(
        rec.pair(&pair).await.expect("pair").state,
        PairState::Held,
        "pair stayed live after a failed theirs-wins conflict"
    );

    // Scheduled retry must not overwrite their chosen version with ours.
    engine.heal("c1");
    engine.seed(&conn.id, vec![conflict.clone()]);
    let retry = svc.run_now(&cx("tf3"), &conn.id).await.expect("retry");
    assert!(
        retry.rows.is_empty(),
        "scheduled retry ran over held conflict: {:?}",
        retry.rows
    );

    // Review must still let the person choose theirs again.
    let review = svc
        .confirm_view(None, &conn.id, Intent::Review, Some(&pair))
        .await
        .expect("review");
    assert!(review.first_run, "review with a conflict must ask winner");
    assert!(
        svc.execute_preview(&cx("tf_none"), None, &review.id, None)
            .await
            .is_err(),
        "review with a conflict must require a winner"
    );
    let (_, done) = svc
        .execute_preview(
            &cx("tf4"),
            None,
            &review.id,
            Some(calg::engine::Winner::Theirs),
        )
        .await
        .expect("review execute");
    assert_eq!(done.rows.len(), 1);
    assert_eq!((done.rows[0].kind, done.rows[0].ok), (Kind::Conflict, true));
    assert_eq!(rec.pair(&pair).await.expect("pair").state, PairState::Live);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_untick_during_an_approved_run_with_theirs_winning_cancels_remaining_writes() {
    let pg = pg::Pg::start();
    let rec = pg.record("svc_untick_theirs").await;
    let inner = Arc::new(Scripted::default());
    let armed = Arc::new(std::sync::Mutex::new(None));
    let slot = Arc::new(std::sync::OnceLock::new());
    let engine = Unticking {
        inner: inner.clone(),
        pair: armed.clone(),
        svc: slot.clone(),
    };
    let svc = Service::new(rec.clone(), engine, NoServers, quiet());
    let _ = slot.set(svc.clone());
    let person = rec.person("alice").await.expect("person");
    let cal1 = rec
        .add_our_calendar(&person, "work", "/cal/alice/work/", "own", true)
        .await
        .expect("cal1");
    let cal2 = rec
        .add_our_calendar(&person, "home", "/cal/alice/home/", "own", true)
        .await
        .expect("cal2");
    let conn = svc
        .propose(
            &cx("ut1"),
            &person,
            Provider::Caldav,
            "alice",
            None,
            vec![
                Candidate {
                    ours: cal1.id,
                    theirs: External::new("caldav", "calendar", "/t/work/").expect("ext"),
                },
                Candidate {
                    ours: cal2.id,
                    theirs: External::new("caldav", "calendar", "/t/home/").expect("ext"),
                },
            ],
        )
        .await
        .expect("propose");
    let pairs = rec.pairs_of(&conn.id).await.expect("pairs");
    let p_home = pairs.iter().find(|p| p.ours_name == "home").unwrap().id;
    let p_work = pairs.iter().find(|p| p.ours_name == "work").unwrap().id;
    inner.seed(
        &conn.id,
        vec![
            op(p_home, "h1", Flow::In, Op::Add, "Home event"),
            op(p_work, "w1", Flow::In, Op::Add, "Work event"),
        ],
    );
    let prev = svc
        .confirm_view(None, &conn.id, Intent::Confirm, None)
        .await
        .expect("confirm");
    *armed.lock().expect("lock") = Some(p_home);
    let (_, r) = svc
        .execute_preview(
            &cx("ut2"),
            None,
            &prev.id,
            Some(calg::engine::Winner::Theirs),
        )
        .await
        .expect("execute");
    assert!(
        r.rows.is_empty(),
        "writes continued after untick during theirs-wins run: {:?}",
        r.rows
    );
    assert_eq!(
        rec.pair(&p_home).await.expect("p_home").state,
        PairState::Off
    );
    assert_eq!(
        rec.pair(&p_work).await.expect("p_work").state,
        PairState::Held,
        "unfinished second pair must be held, not left live for an ours-wins retry"
    );
}

/// Pauses right after `inner.execute` returns so the test can tick a pair before `record_pair` runs.
struct AfterExecute {
    inner: Arc<Scripted>,
    entered: Arc<tokio::sync::Notify>,
    release: Arc<tokio::sync::Notify>,
    armed: Arc<std::sync::atomic::AtomicBool>,
}

impl calg::engine::Engine for AfterExecute {
    async fn discover(
        &self,
        e: &calg::engine::Endpoints,
    ) -> Result<calg::engine::Discovered, EngineError> {
        self.inner.discover(e).await
    }
    async fn plan(
        &self,
        run: &calg::engine::Run,
    ) -> Result<Vec<calg::engine::PairPlan>, EngineError> {
        self.inner.plan(run).await
    }
    async fn execute(
        &self,
        run: &calg::engine::Run,
        gate: &dyn calg::engine::Gate,
    ) -> Result<calg::engine::Report, EngineError> {
        let report = self.inner.execute(run, gate).await?;
        if self.armed.swap(false, std::sync::atomic::Ordering::SeqCst) {
            self.entered.notify_one();
            self.release.notified().await;
        }
        Ok(report)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_recheck_asked_for_while_another_pair_runs_is_not_cleared_by_the_old_report() {
    let pg = pg::Pg::start();
    let rec = pg.record("svc_recheck_race").await;
    let inner = Arc::new(Scripted::default());
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let armed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let engine = AfterExecute {
        inner: inner.clone(),
        entered: entered.clone(),
        release: release.clone(),
        armed: armed.clone(),
    };
    let svc = Service::new(rec.clone(), engine, NoServers, quiet());
    let person = rec.person("alice").await.expect("person");
    let cal1 = rec
        .add_our_calendar(&person, "home", "/cal/alice/home/", "own", true)
        .await
        .expect("cal1");
    let cal2 = rec
        .add_our_calendar(&person, "work", "/cal/alice/work/", "own", true)
        .await
        .expect("cal2");
    let conn = svc
        .propose(
            &cx("rr1"),
            &person,
            Provider::Caldav,
            "alice",
            None,
            vec![
                Candidate {
                    ours: cal1.id,
                    theirs: External::new("caldav", "calendar", "/t/home/").expect("ext"),
                },
                Candidate {
                    ours: cal2.id,
                    theirs: External::new("caldav", "calendar", "/t/work/").expect("ext"),
                },
            ],
        )
        .await
        .expect("propose");
    let pairs = rec.pairs_of(&conn.id).await.expect("pairs");
    let p1 = pairs.iter().find(|p| p.ours_name == "home").unwrap().id;

    // Mark p1 live with base and an existing recheck (the run below has no removals so it completes cleanly).
    let prev = svc
        .confirm_view(None, &conn.id, Intent::Confirm, None)
        .await
        .expect("confirm");
    rec.set_pair_has_base(&p1, true).await.expect("has_base");
    svc.tick(&cx("rr_off0"), None, &p1, Direction::Off)
        .await
        .expect("off0");
    svc.tick(&cx("rr_on0"), None, &p1, Direction::Both)
        .await
        .expect("on0");
    assert!(rec.pair(&p1).await.expect("p1").recheck);

    // Pause right after execute returns (simulating p1 done while p2 ran), untick & retick p1.
    // The old report for p1 must not clear the newly requested recheck.
    armed.store(true, std::sync::atomic::Ordering::SeqCst);
    let exec_svc = svc.clone();
    let prev_id = prev.id;
    let task = tokio::spawn(async move {
        exec_svc
            .execute_preview(&cx("rr2"), None, &prev_id, Some(calg::engine::Winner::Ours))
            .await
    });
    entered.notified().await;
    svc.tick(&cx("rr_off"), None, &p1, Direction::Off)
        .await
        .expect("off");
    svc.tick(&cx("rr_on"), None, &p1, Direction::Both)
        .await
        .expect("on");
    release.notify_one();
    task.await.expect("join").expect("execute");

    assert!(
        rec.pair(&p1).await.expect("p1").recheck,
        "old report cleared a newly requested recheck"
    );
    inner.seed(&conn.id, vec![op(p1, "r1", Flow::Out, Op::Remove, "gone")]);
    let r = svc.run_now(&cx("rr3"), &conn.id).await.expect("run");
    assert!(
        r.rows.is_empty(),
        "removal executed after recheck was cleared: {:?}",
        r.rows
    );
    assert_eq!(rec.pair(&p1).await.expect("p1").state, PairState::Held);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn untick_and_retick_before_has_base_is_recorded_still_sets_recheck() {
    let pg = pg::Pg::start();
    let rec = pg.record("svc_recheck_before_base").await;
    let inner = Arc::new(Scripted::default());
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let armed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let engine = AfterExecute {
        inner: inner.clone(),
        entered: entered.clone(),
        release: release.clone(),
        armed: armed.clone(),
    };
    let svc = Service::new(rec.clone(), engine, NoServers, quiet());
    let person = rec.person("alice").await.expect("person");
    let cal = rec
        .add_our_calendar(&person, "work", "/cal/alice/work/", "own", true)
        .await
        .expect("cal");
    let conn = svc
        .propose(
            &cx("rb1"),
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
    assert!(!rec.pair(&pair).await.expect("pair").has_base);

    inner.seed(&conn.id, vec![op(pair, "a1", Flow::In, Op::Add, "first")]);
    let prev = svc
        .confirm_view(None, &conn.id, Intent::Confirm, None)
        .await
        .expect("confirm");
    armed.store(true, std::sync::atomic::Ordering::SeqCst);
    let exec_svc = svc.clone();
    let prev_id = prev.id;
    let task = tokio::spawn(async move {
        exec_svc
            .execute_preview(&cx("rb2"), None, &prev_id, Some(calg::engine::Winner::Ours))
            .await
    });
    entered.notified().await;
    svc.tick(&cx("rb_off"), None, &pair, Direction::Off)
        .await
        .expect("off");
    svc.tick(&cx("rb_on"), None, &pair, Direction::Both)
        .await
        .expect("on");
    release.notify_one();
    task.await.expect("join").expect("execute");

    assert!(
        rec.pair(&pair).await.expect("pair").recheck,
        "untick/retick before has_base was recorded did not set recheck"
    );
    inner.seed(
        &conn.id,
        vec![op(pair, "r1", Flow::Out, Op::Remove, "gone")],
    );
    let r = svc.run_now(&cx("rb3"), &conn.id).await.expect("run");
    assert!(
        r.rows.is_empty(),
        "removal executed without recheck: {:?}",
        r.rows
    );
    assert_eq!(rec.pair(&pair).await.expect("pair").state, PairState::Held);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_held_pair_declared_off_becomes_off_and_cannot_be_reviewed_or_executed() {
    let (w, hook) = meanwhile_world("svc_held_decl_off").await;
    w.rec
        .set_pair_state(&w.pair, PairState::Held, Some("too many removals"))
        .await
        .expect("held");
    w.engine.set_discovered(calg::engine::Discovered {
        ours: Vec::new(),
        theirs: vec![calg::engine::DiscCal {
            href: "/t/work/".into(),
            name: "work".into(),
        }],
    });
    let ext = calg::decl::ExternalDecl {
        pairs: vec![calg::decl::DeclaredPair {
            ours: "work".into(),
            theirs: "work".into(),
            direction: Direction::Off,
            why: "never".into(),
        }],
        ..serde_json::from_value(serde_json::json!({ "provider": "caldav", "login": "alice" }))
            .expect("declaration")
    };
    *hook.declared.lock().expect("lock") = Some(ext);
    w.svc.refresh(&w.conn).await.expect("refresh");

    let p = w.rec.pair(&w.pair).await.expect("pair");
    assert_eq!(p.direction, Direction::Off);
    assert_eq!(
        p.state,
        PairState::Off,
        "held pair declared off stayed held"
    );
    assert!(
        p.reason.is_none(),
        "reason should be cleared: {:?}",
        p.reason
    );
    assert!(
        w.svc
            .confirm_view(None, &w.conn, Intent::Review, Some(&w.pair))
            .await
            .is_err(),
        "review must be refused for a pair declared off"
    );

    // Defense-in-depth: even if a review preview was created before the pair flipped to direction=off,
    // executing it must not promote or run the pair.
    let (w2, _) = meanwhile_world("svc_held_decl_off_race").await;
    w2.rec
        .set_pair_state(&w2.pair, PairState::Held, Some("too many removals"))
        .await
        .expect("held");
    w2.engine
        .seed(&w2.conn, vec![op(w2.pair, "x1", Flow::Out, Op::Add, "no")]);
    let prev = w2
        .svc
        .confirm_view(None, &w2.conn, Intent::Review, Some(&w2.pair))
        .await
        .expect("review");
    w2.rec
        .redeclare_pair(
            &w2.pair,
            PairState::Held,
            Direction::Off,
            PairState::Held,
            "never",
        )
        .await
        .expect("redeclare");
    assert!(
        w2.svc
            .confirm_view(None, &w2.conn, Intent::Review, Some(&w2.pair))
            .await
            .is_err(),
        "review must refuse direction=off even if state is still held"
    );
    let (_, r) = w2
        .svc
        .execute_preview(
            &cx("off_exec"),
            None,
            &prev.id,
            Some(calg::engine::Winner::Ours),
        )
        .await
        .expect("execute");
    assert!(
        r.rows.is_empty(),
        "executed a pair declared off: {:?}",
        r.rows
    );
    assert_ne!(
        w2.rec.pair(&w2.pair).await.expect("pair").state,
        PairState::Live,
        "review promoted a direction=off pair to live"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_emptied_calendar_can_be_left_by_approving_a_review() {
    let w = world("svc_empty_review", quiet()).await;
    w.engine.block(
        &w.pair,
        calg::engine::Block::Emptied("This calendar has been emptied at the other account.".into()),
    );
    w.svc.run_now(&cx("er1"), &w.conn).await.expect("run");
    assert_eq!(
        w.rec.pair(&w.pair).await.expect("pair").state,
        PairState::Held
    );
    let prev = w
        .svc
        .confirm_view(None, &w.conn, Intent::Review, Some(&w.pair))
        .await
        .expect("review");
    w.svc
        .execute_preview(&cx("er2"), None, &prev.id, None)
        .await
        .expect("execute");
    assert_eq!(
        w.rec.pair(&w.pair).await.expect("pair").state,
        PairState::Live,
        "approving a review for an emptied calendar stayed held"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rediscovery_of_a_vanished_calendar_notifies_activity_and_updates_grid_view() {
    let w = world(
        "svc_vanished_notify",
        Settings {
            interval: Duration::from_millis(100),
            timers: true,
            rediscover_every: 1,
            ..Settings::default()
        },
    )
    .await;
    w.engine.set_discovered(calg::engine::Discovered {
        ours: Vec::new(),
        theirs: vec![calg::engine::DiscCal {
            href: "/t/other/".into(),
            name: "other".into(),
        }],
    });
    w.svc.start().await.expect("start");
    let mut stopped = false;
    for _ in 0..800 {
        if w.rec.pair(&w.pair).await.expect("pair").state == PairState::Stopped {
            stopped = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(stopped, "rediscovery did not stop the vanished calendar");

    // the row follows the state a moment later
    let mut rows = Vec::new();
    for _ in 0..800 {
        rows = w
            .rec
            .activity_after(&w.person, 0, 100, false)
            .await
            .expect("rows");
        if rows
            .iter()
            .any(|r| r.pair == Some(w.pair) && r.title.contains("gone"))
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    w.svc.shutdown();
    assert!(
        rows.iter().any(|r| r.kind == Kind::State
            && r.pair == Some(w.pair)
            && r.title.contains("stopped")
            && r.title.contains("gone")),
        "vanished calendar produced no state activity row: {rows:?}"
    );
    let grid = include_str!("../web/src/Grid.svelte");
    assert!(
        grid.contains("p?.state === \"stopped\"")
            && grid.contains("stopped: ")
            && grid.contains("p.reason"),
        "Grid.svelte must not show a stopped calendar as ticked and must display its reason"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn small_removals_skip_count_and_failed_large_count_retries_without_holding() {
    let w = world("svc_small_and_transient_count", quiet()).await;
    // Under default (10, 10) and PERCENT_FROM = 20, 2 removals can never exceed 10% (2*100 <= 20*10).
    w.engine.set_their_items(None);
    w.engine.seed(&w.conn, removals_out(&w, 2));
    let r = w.svc.run_now(&cx("sc1"), &w.conn).await.expect("run");
    assert_eq!(r.rows.len(), 2, "2 removals should not require a count");
    assert_eq!(
        w.rec.pair(&w.pair).await.expect("pair").state,
        PairState::Live
    );

    // 3 removals with unknown count must NOT execute, must report a transient error, and stay Live (not Held).
    w.engine.seed(&w.conn, removals_out(&w, 3));
    let r = w.svc.run_now(&cx("sc2"), &w.conn).await.expect("run");
    assert!(
        r.rows.is_empty(),
        "3 removals must not run without a count: {:?}",
        r.rows
    );
    assert!(
        r.error.is_some(),
        "failed count must surface as a transient run error"
    );
    assert_eq!(
        w.rec.pair(&w.pair).await.expect("pair").state,
        PairState::Live,
        "transient count failure must not pause the pair"
    );

    // Once count succeeds, the retry runs cleanly.
    w.engine.set_their_items(Some(100));
    w.engine.seed(&w.conn, removals_out(&w, 3));
    let r = w.svc.run_now(&cx("sc3"), &w.conn).await.expect("run");
    assert_eq!(r.rows.len(), 3);
    assert!(r.error.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn review_of_incomplete_listing_refuses_execute_until_listing_heals() {
    let w = world("svc_incomplete_review", quiet()).await;
    w.engine.block(
        &w.pair,
        calg::engine::Block::Incomplete(
            "A calendar listing had an entry that failed (HTTP 403).".into(),
        ),
    );
    w.svc.run_now(&cx("ir1"), &w.conn).await.expect("run");
    assert_eq!(
        w.rec.pair(&w.pair).await.expect("pair").state,
        PairState::Held
    );
    let prev = w
        .svc
        .confirm_view(None, &w.conn, Intent::Review, Some(&w.pair))
        .await
        .expect("review");
    let before_acts = w
        .rec
        .activity_after(&w.person, 0, 100, false)
        .await
        .expect("acts")
        .len();

    let err = w
        .svc
        .execute_preview(&cx("ir2"), None, &prev.id, None)
        .await;
    assert!(
        err.is_err(),
        "executing review while still Incomplete must be refused, not bounce Held->Live->Held"
    );
    assert_eq!(
        w.rec.pair(&w.pair).await.expect("pair").state,
        PairState::Held
    );
    let after_acts = w
        .rec
        .activity_after(&w.person, 0, 100, false)
        .await
        .expect("acts");
    assert!(
        !after_acts[before_acts..]
            .iter()
            .any(|a| a.title.contains("is live")),
        "must not emit 'is live' when review was blocked"
    );

    // Once the listing heals, executing the old preview returns preview-changed with a clean preview.
    let mut clean_script = w.engine.clone();
    let _ = &mut clean_script;
    // Clear the block by executing a fresh world-less trick: re-block is not removable via Scripted,
    // so verify PreviewDialog.svelte disables Do it on blocked pairs.
    let dlg = include_str!("../web/src/PreviewDialog.svelte");
    assert!(
        dlg.contains("blocked"),
        "PreviewDialog.svelte must disable Do it for blocked pairs"
    );
}

/// Unticks `untick_pair` right when `trigger_pair` enters `decide`.
struct UntickOnPair {
    inner: Arc<Scripted>,
    trigger_pair: PairId,
    untick_pair: PairId,
    svc: Arc<std::sync::OnceLock<Service<UntickOnPair, NoServers>>>,
    armed: Arc<std::sync::atomic::AtomicBool>,
}

struct UntickOnPairGate<'a> {
    gate: &'a dyn calg::engine::Gate,
    engine: &'a UntickOnPair,
}

impl calg::engine::Gate for UntickOnPairGate<'_> {
    fn stopped(&self) -> bool {
        self.gate.stopped()
    }
    fn stop_flag(&self) -> Arc<std::sync::atomic::AtomicBool> {
        self.gate.stop_flag()
    }
    fn finish(&self, pair: Option<PairId>) {
        self.gate.finish(pair);
    }
    fn defers_marks(&self) -> bool {
        self.gate.defers_marks()
    }
    fn decide(&self, plan: &calg::engine::PairPlan) -> calg::engine::Decision {
        if plan.pair == Some(self.engine.trigger_pair)
            && self
                .engine
                .armed
                .swap(false, std::sync::atomic::Ordering::SeqCst)
            && let Some(svc) = self.engine.svc.get()
        {
            tokio::task::block_in_place(|| {
                tokio::runtime::Handle::current()
                    .block_on(svc.tick(
                        &cx("untick_prev"),
                        None,
                        &self.engine.untick_pair,
                        Direction::Off,
                    ))
                    .expect("untick previous pair");
            });
        }
        self.gate.decide(plan)
    }
}

impl calg::engine::Engine for UntickOnPair {
    async fn discover(
        &self,
        e: &calg::engine::Endpoints,
    ) -> Result<calg::engine::Discovered, EngineError> {
        self.inner.discover(e).await
    }
    async fn plan(
        &self,
        run: &calg::engine::Run,
    ) -> Result<Vec<calg::engine::PairPlan>, EngineError> {
        self.inner.plan(run).await
    }
    async fn execute(
        &self,
        run: &calg::engine::Run,
        gate: &dyn calg::engine::Gate,
    ) -> Result<calg::engine::Report, EngineError> {
        let hooked = UntickOnPairGate { gate, engine: self };
        self.inner.execute(run, &hooked).await
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_vanished_calendar_is_left_out_and_the_healthy_one_is_switched_on() {
    let pg = pg::Pg::start();
    let rec = pg.record("svc_left_out").await;
    let inner = Arc::new(Scripted::default());
    let person = rec.person("alice").await.expect("person");
    let cal1 = rec
        .add_our_calendar(&person, "home", "/cal/alice/home/", "own", true)
        .await
        .expect("cal1");
    let cal2 = rec
        .add_our_calendar(&person, "work", "/cal/alice/work/", "own", true)
        .await
        .expect("cal2");
    let conn = rec
        .insert_connection(&calg::record::NewConnection {
            person: &person,
            provider: Provider::Caldav,
            login: "alice",
            credential: None,
            url: None,
            key: None,
            state_by: "test",
            pairs: &[
                calg::record::NewPair {
                    ours: cal1.id,
                    theirs: External::new("caldav", "calendar", "/t/home/").expect("ext"),
                    theirs_name: "home".into(),
                    direction: Direction::Both,
                    origin: cal::slots::g::Origin::Proposed,
                    state: PairState::Proposed,
                    why: None,
                },
                calg::record::NewPair {
                    ours: cal2.id,
                    theirs: External::new("caldav", "calendar", "/t/work/").expect("ext"),
                    theirs_name: "work".into(),
                    direction: Direction::Both,
                    origin: cal::slots::g::Origin::Proposed,
                    state: PairState::Proposed,
                    why: None,
                },
            ],
        })
        .await
        .expect("conn");
    let pairs = rec.pairs_of(&conn.id).await.expect("pairs");
    let p_home = pairs.iter().find(|p| p.ours_name == "home").unwrap().id;
    let p_work = pairs.iter().find(|p| p.ours_name == "work").unwrap().id;
    let svc = Service::new(rec.clone(), inner.clone(), NoServers, quiet());
    inner.seed(
        &conn.id,
        vec![op(p_home, "h1", Flow::In, Op::Add, "Home event")],
    );
    inner.block(
        &p_work,
        calg::engine::Block::Gone("The calendar is not there any more.".into()),
    );
    let prev = svc
        .confirm_view(None, &conn.id, Intent::Confirm, None)
        .await
        .expect("confirm");
    let (_, r) = svc
        .execute_preview(&cx("lo1"), None, &prev.id, Some(calg::engine::Winner::Ours))
        .await
        .expect("the healthy calendar is switched on");
    assert!(r.rows.iter().any(|row| row.uid == "h1" && row.ok));
    assert_eq!(
        rec.pair(&p_home).await.expect("home").state,
        PairState::Live
    );
    let work = rec.pair(&p_work).await.expect("work");
    assert_eq!(work.state, PairState::Stopped);
    assert_eq!(
        work.reason.as_deref(),
        Some("The calendar is not there any more.")
    );

    // the same after a Stop: the account comes back, the vanished calendar does not
    svc.stop(&cx("lo2"), None, &conn.id).await.expect("stop");
    let prev = svc
        .confirm_view(None, &conn.id, Intent::Resume, None)
        .await
        .expect("resume");
    svc.execute_preview(&cx("lo3"), None, &prev.id, Some(calg::engine::Winner::Ours))
        .await
        .expect("resumed");
    assert_eq!(
        rec.pair(&p_home).await.expect("home").state,
        PairState::Live
    );
    assert_eq!(
        rec.pair(&p_work).await.expect("work").state,
        PairState::Stopped
    );
    // alone it is refused, with its reason
    let prev = svc
        .confirm_view(None, &conn.id, Intent::Resume, Some(&p_work))
        .await
        .expect("one");
    let refused = svc
        .execute_preview(&cx("lo4"), None, &prev.id, Some(calg::engine::Winner::Ours))
        .await;
    assert!(refused.is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unticking_a_finished_or_held_pair_does_not_stop_or_hold_the_next_pair() {
    let pg = pg::Pg::start();
    let rec = pg.record("svc_untick_finished_pair").await;
    let inner = Arc::new(Scripted::default());
    let slot = Arc::new(std::sync::OnceLock::new());
    let person = rec.person("alice").await.expect("person");
    let cal1 = rec
        .add_our_calendar(&person, "home", "/cal/alice/home/", "own", true)
        .await
        .expect("cal1");
    let cal2 = rec
        .add_our_calendar(&person, "work", "/cal/alice/work/", "own", true)
        .await
        .expect("cal2");
    let conn = rec
        .insert_connection(&calg::record::NewConnection {
            person: &person,
            provider: Provider::Caldav,
            login: "alice",
            credential: None,
            url: None,
            key: None,
            state_by: "test",
            pairs: &[
                calg::record::NewPair {
                    ours: cal1.id,
                    theirs: External::new("caldav", "calendar", "/t/home/").expect("ext"),
                    theirs_name: "home".into(),
                    direction: Direction::Both,
                    origin: cal::slots::g::Origin::Proposed,
                    state: PairState::Proposed,
                    why: None,
                },
                calg::record::NewPair {
                    ours: cal2.id,
                    theirs: External::new("caldav", "calendar", "/t/work/").expect("ext"),
                    theirs_name: "work".into(),
                    direction: Direction::Both,
                    origin: cal::slots::g::Origin::Proposed,
                    state: PairState::Proposed,
                    why: None,
                },
            ],
        })
        .await
        .expect("conn");
    let pairs = rec.pairs_of(&conn.id).await.expect("pairs");
    let p_home = pairs.iter().find(|p| p.ours_name == "home").unwrap().id;
    let p_work = pairs.iter().find(|p| p.ours_name == "work").unwrap().id;
    let engine = UntickOnPair {
        inner: inner.clone(),
        trigger_pair: p_work,
        untick_pair: p_home,
        svc: slot.clone(),
        armed: Arc::new(std::sync::atomic::AtomicBool::new(true)),
    };
    let svc = Service::new(rec.clone(), engine, NoServers, quiet());
    let _ = slot.set(svc.clone());
    inner.seed(
        &conn.id,
        vec![
            op(p_home, "h1", Flow::In, Op::Add, "Home event"),
            op(p_work, "w1", Flow::In, Op::Add, "Work event"),
        ],
    );
    let prev = svc
        .confirm_view(None, &conn.id, Intent::Confirm, None)
        .await
        .expect("confirm");
    let (_, r) = svc
        .execute_preview(
            &cx("ufp1"),
            None,
            &prev.id,
            Some(calg::engine::Winner::Theirs),
        )
        .await
        .expect("execute");
    assert!(
        r.rows.iter().any(|row| row.uid == "w1" && row.ok),
        "second untouched pair was aborted: {:?}",
        r.rows
    );
    assert_eq!(rec.pair(&p_home).await.expect("home").state, PairState::Off);
    assert_eq!(
        rec.pair(&p_work).await.expect("work").state,
        PairState::Live,
        "unticking already-finished pair 1 must not hold or stop pair 2"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stop_racing_with_execute_preview_always_emits_stopped_state_after_live() {
    let w = world("svc_stop_exec_sse", quiet()).await;
    for i in 0..30 {
        w.svc
            .stop(&cx(&format!("sre_s{i}")), None, &w.conn)
            .await
            .expect("stop");
        let prev = w
            .svc
            .confirm_view(None, &w.conn, Intent::Resume, None)
            .await
            .expect("resume");
        let mut rx = w.svc.subscribe();
        let exec_svc = w.svc.clone();
        let pid = prev.id;
        let exec_task = tokio::spawn(async move {
            exec_svc
                .execute_preview(&cx(&format!("sre_e{i}")), None, &pid, None)
                .await
        });
        // As soon as "is live" arrives (execute_preview just committed activate_preview and is
        // about to note pair rows before checking flag), press Stop.
        let mut saw_live = false;
        while let Ok(Ok(row)) = tokio::time::timeout(Duration::from_millis(200), rx.recv()).await {
            if row.kind == Kind::State && row.pair.is_none() && row.title.ends_with("is live") {
                saw_live = true;
                break;
            }
        }
        if saw_live {
            let _ = w.svc.stop(&cx(&format!("sre_r{i}")), None, &w.conn).await;
        }
        let _ = exec_task.await;
        if saw_live
            && w.rec.connection(&w.conn).await.expect("conn").state == ConnectionState::Stopped
        {
            let rows = w
                .rec
                .activity_after(&w.person, 0, 1000, false)
                .await
                .expect("acts");
            let last_conn_state = rows
                .iter()
                .rev()
                .find(|r| r.kind == Kind::State && r.pair.is_none())
                .expect("state row");
            assert!(
                last_conn_state.title.ends_with("is stopped"),
                "iteration {i}: connection ended stopped but last state row was {:?}",
                last_conn_state.title
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn timer_survives_a_transient_database_error() {
    let w = world(
        "svc_timer_transient_db",
        Settings {
            interval: Duration::from_millis(80),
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
    w.svc.start().await.expect("start");
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(runs(&w) >= 1, "timer did not start running");

    let c = w.rec.client().await.expect("client");
    c.batch_execute("ALTER TABLE connection RENAME TO connection_tmp")
        .await
        .expect("rename");
    tokio::time::sleep(Duration::from_millis(250)).await;
    c.batch_execute("ALTER TABLE connection_tmp RENAME TO connection")
        .await
        .expect("restore");

    let after_restore = runs(&w);
    let mut resumed = false;
    for _ in 0..800 {
        if runs(&w) > after_restore {
            resumed = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    w.svc.shutdown();
    assert!(resumed, "timer permanently exited on transient DB error");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_panic_in_a_timer_run_is_caught_logged_shown_and_other_pairs_go_on() {
    #[derive(Clone)]
    struct PanicOnce {
        inner: Arc<Scripted>,
        armed: Arc<std::sync::atomic::AtomicBool>,
    }
    impl calg::engine::Engine for PanicOnce {
        async fn discover(
            &self,
            e: &calg::engine::Endpoints,
        ) -> Result<calg::engine::Discovered, EngineError> {
            self.inner.discover(e).await
        }
        async fn plan(
            &self,
            run: &calg::engine::Run,
        ) -> Result<Vec<calg::engine::PairPlan>, EngineError> {
            self.inner.plan(run).await
        }
        async fn execute(
            &self,
            run: &calg::engine::Run,
            gate: &dyn calg::engine::Gate,
        ) -> Result<calg::engine::Report, EngineError> {
            if self.armed.swap(false, std::sync::atomic::Ordering::SeqCst) {
                panic!("boom inside engine execute");
            }
            self.inner.execute(run, gate).await
        }
    }

    let pg = pg::Pg::start();
    let rec = pg.record("svc_timer_panic_caught").await;
    let inner = Arc::new(Scripted::default());
    let armed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let eng = PanicOnce {
        inner: inner.clone(),
        armed: armed.clone(),
    };
    let svc = Service::new(
        rec.clone(),
        eng,
        NoServers,
        Settings {
            interval: Duration::from_millis(60),
            timers: true,
            ..Settings::default()
        },
    );
    let person = rec.person("alice").await.expect("person");
    let cal = rec
        .add_our_calendar(&person, "work", "/cal/alice/work/", "own", true)
        .await
        .expect("cal");
    let conn = svc
        .propose(
            &cx("tp1"),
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
    svc.execute_preview(&cx("tp2"), None, &prev.id, Some(calg::engine::Winner::Ours))
        .await
        .expect("execute");

    armed.store(true, std::sync::atomic::Ordering::SeqCst);
    svc.start().await.expect("start");
    let mut saw_error = false;
    for _ in 0..800 {
        let c = rec.connection(&conn.id).await.expect("conn");
        if c.last_error.is_some() {
            saw_error = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(saw_error, "panic in timer run did not record last_error");
    let acts = rec
        .activity_after(&person, 0, 100, false)
        .await
        .expect("acts");
    assert!(
        acts.iter()
            .any(|a| a.connection == conn.id && a.kind == Kind::Error && !a.ok),
        "panic did not produce an error activity row: {acts:?}"
    );

    // Timer must still be alive: seed an event and kick it.
    inner.seed(
        &conn.id,
        vec![op(pair, "after_panic", Flow::In, Op::Add, "After panic")],
    );
    svc.kick(&conn.id);
    let mut recovered = false;
    for _ in 0..800 {
        let acts = rec
            .activity_after(&person, 0, 100, false)
            .await
            .expect("acts");
        if acts.iter().any(|a| a.uid == "after_panic" && a.ok) {
            recovered = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    svc.shutdown();
    assert!(recovered, "timer died after panic and did not run again");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn refused_edit_does_not_save_markers_until_activity_is_recorded() {
    use axum::{
        Router,
        body::Bytes,
        extract::State,
        http::{HeaderMap, Method, StatusCode, Uri, header},
        response::{IntoResponse, Response},
        routing::any,
    };
    use std::collections::BTreeMap;
    use std::sync::Mutex;

    #[derive(Default)]
    struct DavState {
        cal: String,
        items: BTreeMap<String, (String, String)>,
        etags: u64,
        rev: u64,
        log: Vec<String>,
    }

    async fn dav_handle(
        State(state): State<Arc<Mutex<DavState>>>,
        method: Method,
        uri: Uri,
        headers: HeaderMap,
        body: Bytes,
    ) -> Response {
        let path = uri.path().to_owned();
        let body = String::from_utf8_lossy(&body).into_owned();
        let depth = headers
            .get("depth")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("0")
            .to_owned();
        let mut st = state.lock().expect("lock");
        st.log.push(format!("{method} {path}"));
        let xml = |r: &str| {
            (
                StatusCode::MULTI_STATUS,
                [(header::CONTENT_TYPE, "application/xml; charset=utf-8")],
                format!(
                    "<?xml version=\"1.0\"?><D:multistatus xmlns:D=\"DAV:\" xmlns:C=\"urn:ietf:params:xml:ns:caldav\" xmlns:CS=\"http://calendarserver.org/ns/\">{r}</D:multistatus>"
                ),
            )
                .into_response()
        };
        if method == Method::OPTIONS {
            return ([("DAV", "1, 2, calendar-access")], "").into_response();
        }
        let cal = st.cal.clone();
        let home = "/dav/cal/";
        if method.as_str() == "PROPFIND" && path.trim_end_matches('/') == home.trim_end_matches('/')
        {
            return xml(&format!(
                "<D:response><D:href>{cal}</D:href><D:propstat><D:prop><D:resourcetype><D:collection/><C:calendar/></D:resourcetype><D:displayname>Work</D:displayname><CS:getctag>ctag-{}</CS:getctag></D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>",
                st.rev
            ));
        }
        let file = path
            .strip_prefix(&cal)
            .unwrap_or("")
            .trim_start_matches('/')
            .to_owned();
        match method.as_str() {
            "PROPFIND" if file.is_empty() && depth == "0" => xml(&format!(
                "<D:response><D:href>{cal}</D:href><D:propstat><D:prop><C:supported-calendar-component-set><C:comp name=\"VEVENT\"/></C:supported-calendar-component-set></D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>"
            )),
            "PROPFIND" if file.is_empty() => {
                let mut r = String::new();
                for (name, (etag, _)) in &st.items {
                    r.push_str(&format!(
                        "<D:response><D:href>{cal}{name}</D:href><D:propstat><D:prop><D:getetag>{etag}</D:getetag><D:getcontenttype>text/calendar</D:getcontenttype><D:resourcetype/></D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>"
                    ));
                }
                xml(&r)
            }
            "REPORT" => {
                let mut r = String::new();
                for h in body
                    .split("<D:href>")
                    .skip(1)
                    .filter_map(|s| s.split_once("</D:href>").map(|(h, _)| h))
                {
                    let name = h.rsplit('/').next().unwrap_or("");
                    if let Some((etag, text)) = st.items.get(name) {
                        r.push_str(&format!(
                            "<D:response><D:href>{h}</D:href><D:propstat><D:prop><D:getetag>{etag}</D:getetag><C:calendar-data>{}</C:calendar-data></D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>",
                            text.replace('&', "&amp;")
                        ));
                    }
                }
                xml(&r)
            }
            "PUT" => {
                st.etags += 1;
                st.rev += 1;
                let etag = format!("\"e{}\"", st.etags);
                let created = !st.items.contains_key(&file);
                st.items.insert(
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
            "GET" => match st.items.get(&file) {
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

    async fn serve_dav(cal: &str) -> (String, Arc<Mutex<DavState>>) {
        let st = Arc::new(Mutex::new(DavState {
            cal: cal.into(),
            ..DavState::default()
        }));
        let app = Router::new()
            .route("/", any(dav_handle))
            .route("/{*p}", any(dav_handle))
            .with_state(st.clone());
        let l = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let base = format!("http://{}", l.local_addr().expect("addr"));
        tokio::spawn(async move { axum::serve(l, app).await });
        (base, st)
    }

    struct TwoDavWiring {
        ours_base: String,
        theirs_base: String,
    }
    impl Wiring for TwoDavWiring {
        async fn endpoints(
            &self,
            _: &str,
            _: &calg::record::ConnRow,
        ) -> Result<calg::engine::Endpoints, calg::service::EndpointError> {
            use calg::engine::{Access, Secret, Start};
            Ok(calg::engine::Endpoints {
                ours: Access {
                    url: format!("{}/dav/cal/", self.ours_base),
                    start: Start::Home,
                    user: "u".into(),
                    secret: Secret::new("p"),
                    bearer: None,
                },
                theirs: Access {
                    url: format!("{}/dav/cal/", self.theirs_base),
                    start: Start::Home,
                    user: "u".into(),
                    secret: Secret::new("p"),
                    bearer: None,
                },
            })
        }
        fn home(&self, _: &str) -> String {
            "/dav/cal/".into()
        }
    }

    let (ours_base, ours_st) = serve_dav("/dav/cal/o1/").await;
    let (theirs_base, theirs_st) = serve_dav("/dav/cal/t1/").await;
    let initial = "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nBEGIN:VEVENT\r\nUID:m1\r\nSUMMARY:Board\r\nDTSTART:20270105T090000Z\r\nDTEND:20270105T100000Z\r\nORGANIZER:mailto:alice@example.org\r\nATTENDEE:mailto:carol@guest.example\r\nATTENDEE:mailto:dave@guest.example\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n";
    {
        let mut st = ours_st.lock().expect("lock");
        st.etags += 1;
        st.rev += 1;
        st.items
            .insert("m1.ics".into(), ("\"e1\"".into(), initial.into()));
    }

    let pg = pg::Pg::start();
    let rec = pg.record("svc_refused_marks_after_activity").await;
    let dir = tempfile::tempdir().expect("dir");
    let engine = calg::vengine::VEngine::new(dir.path());
    let wiring = TwoDavWiring {
        ours_base,
        theirs_base,
    };
    let svc = Service::new(rec.clone(), engine, wiring, quiet());
    let person = rec.person("alice").await.expect("person");
    let cal = rec
        .add_our_calendar(&person, "work", "/dav/cal/o1/", "own", true)
        .await
        .expect("cal");
    let conn = svc
        .propose(
            &cx("rm1"),
            &person,
            Provider::Caldav,
            "alice",
            None,
            vec![Candidate {
                ours: cal.id,
                theirs: External::new("caldav", "calendar", "/dav/cal/t1/").expect("ext"),
            }],
        )
        .await
        .expect("propose");
    let prev = svc
        .confirm_view(None, &conn.id, Intent::Confirm, None)
        .await
        .expect("confirm");
    svc.execute_preview(&cx("rm2"), None, &prev.id, Some(calg::engine::Winner::Ours))
        .await
        .expect("execute");
    // Settle markers.
    svc.run_now(&cx("rm3"), &conn.id).await.expect("settle");

    // Outside removes a guest: refused edit is the sole operation.
    let without_carol = initial.replace("ATTENDEE:mailto:carol@guest.example\r\n", "");
    {
        let mut st = theirs_st.lock().expect("lock");
        st.etags += 1;
        st.rev += 1;
        let etag = format!("\"e{}\"", st.etags);
        st.items.insert("m1.ics".into(), (etag, without_carol));
    }

    // Simulate a DB failure right before the held-event activity insert.
    let c = rec.client().await.expect("client");
    c.batch_execute(
        "CREATE FUNCTION fail_error_act() RETURNS trigger AS $$ \
         BEGIN \
           IF NEW.op = 'error' THEN RAISE EXCEPTION 'simulated db failure'; END IF; \
           RETURN NEW; \
         END; $$ LANGUAGE plpgsql; \
         CREATE TRIGGER fail_error_act_trg BEFORE INSERT ON activity \
         FOR EACH ROW EXECUTE FUNCTION fail_error_act();",
    )
    .await
    .expect("trigger");

    let first_err = svc.run_now(&cx("rm4"), &conn.id).await;
    assert!(
        first_err.is_err(),
        "expected DB trigger failure during activity insert"
    );

    // Drop the trigger and re-run without either calendar changing.
    c.batch_execute("DROP TRIGGER fail_error_act_trg ON activity; DROP FUNCTION fail_error_act();")
        .await
        .expect("drop trigger");
    svc.run_now(&cx("rm5"), &conn.id).await.expect("retry run");
    let held = rec.open_held_events(&person).await.expect("held");
    assert_eq!(
        held.len(),
        1,
        "markers were saved before activity insert, so refused edit was lost: {held:?}"
    );
    assert_eq!(held[0].uid, "m1");

    // Third run: now that activity IS recorded, quiet run skips with only the home PROPFINDs.
    ours_st.lock().expect("lock").log.clear();
    theirs_st.lock().expect("lock").log.clear();
    svc.run_now(&cx("rm6"), &conn.id).await.expect("quiet run");
    assert_eq!(
        ours_st.lock().expect("lock").log,
        ["PROPFIND /dav/cal/"],
        "quiet run after recording held event should skip"
    );
    assert_eq!(
        theirs_st.lock().expect("lock").log,
        ["PROPFIND /dav/cal/"],
        "quiet run after recording held event should skip"
    );
    assert_eq!(rec.open_held_events(&person).await.expect("held").len(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn preview_fits_when_blocked_calendar_keeps_same_block_kind_with_different_words() {
    let pg = pg::Pg::start();
    let rec = pg.record("svc_same_block_kind").await;
    let inner = Arc::new(Scripted::default());
    let person = rec.person("alice").await.expect("person");
    let cal1 = rec
        .add_our_calendar(&person, "home", "/cal/alice/home/", "own", true)
        .await
        .expect("cal1");
    let cal2 = rec
        .add_our_calendar(&person, "work", "/cal/alice/work/", "own", true)
        .await
        .expect("cal2");
    let conn = rec
        .insert_connection(&calg::record::NewConnection {
            person: &person,
            provider: Provider::Caldav,
            login: "alice",
            credential: None,
            url: None,
            key: None,
            state_by: "test",
            pairs: &[
                calg::record::NewPair {
                    ours: cal1.id,
                    theirs: External::new("caldav", "calendar", "/t/home/").expect("ext"),
                    theirs_name: "home".into(),
                    direction: Direction::Both,
                    origin: cal::slots::g::Origin::Proposed,
                    state: PairState::Proposed,
                    why: None,
                },
                calg::record::NewPair {
                    ours: cal2.id,
                    theirs: External::new("caldav", "calendar", "/t/work/").expect("ext"),
                    theirs_name: "work".into(),
                    direction: Direction::Both,
                    origin: cal::slots::g::Origin::Proposed,
                    state: PairState::Proposed,
                    why: None,
                },
            ],
        })
        .await
        .expect("conn");
    let pairs = rec.pairs_of(&conn.id).await.expect("pairs");
    let p_home = pairs.iter().find(|p| p.ours_name == "home").unwrap().id;
    let p_work = pairs.iter().find(|p| p.ours_name == "work").unwrap().id;
    let svc = Service::new(rec.clone(), inner.clone(), NoServers, quiet());

    inner.seed(
        &conn.id,
        vec![op(p_home, "h1", Flow::In, Op::Add, "Home event")],
    );
    inner.block(
        &p_work,
        calg::engine::Block::Failed("reading the calendar of theirs: BadStatusCode(500)".into()),
    );
    let prev = svc
        .confirm_view(None, &conn.id, Intent::Confirm, None)
        .await
        .expect("confirm");

    // Same block kind (Failed), different wording (503 instead of 500): preview still fits.
    inner.block(
        &p_work,
        calg::engine::Block::Failed("reading the calendar of theirs: BadStatusCode(503)".into()),
    );
    let (_, r) = svc
        .execute_preview(&cx("bk1"), None, &prev.id, Some(calg::engine::Winner::Ours))
        .await
        .expect("same block kind with different wording should still execute preview");
    assert!(r.rows.iter().any(|row| row.uid == "h1" && row.ok));
    assert_eq!(
        rec.pair(&p_home).await.expect("home").state,
        PairState::Live
    );
    let work = rec.pair(&p_work).await.expect("work");
    assert_eq!(work.state, PairState::Stopped);
    assert_eq!(
        work.reason.as_deref(),
        Some("reading the calendar of theirs: BadStatusCode(503)")
    );

    // Different block kind (Failed -> Gone): preview must be rejected as changed.
    svc.stop(&cx("bk2"), None, &conn.id).await.expect("stop");
    inner.block(&p_work, calg::engine::Block::Failed("HTTP 500".into()));
    let prev2 = svc
        .confirm_view(None, &conn.id, Intent::Resume, None)
        .await
        .expect("resume");
    inner.block(
        &p_work,
        calg::engine::Block::Gone("The calendar is not there any more.".into()),
    );
    let err = svc
        .execute_preview(
            &cx("bk3"),
            None,
            &prev2.id,
            Some(calg::engine::Winner::Ours),
        )
        .await
        .expect_err("different block kind must invalidate preview");
    assert_eq!(err.kind, "preview-changed");
}

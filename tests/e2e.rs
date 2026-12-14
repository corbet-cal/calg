//! End-to-end against the local world (Stalwart 1.2.4 as our side, Radicale as theirs, a mail sink): started by
//! `tests/e2e/run.sh`, which sets the environment. `cargo test` alone skips them (they are `#[ignore]`d).
mod pg;
#[path = "e2e/world.rs"]
mod world;

use std::sync::{Arc, atomic::AtomicBool};

use calg::engine::{Decision, Engine, Gate, Outcome, PairPlan, PairRun, Run, Winner};
use calg::vengine::VEngine;
use call::id::{ConnectionId, PairId};
use call::slots::g::{Flow, Op};
use world::{Server, ics};

/// A gate that lets everything through (the service's gate is tested with the service).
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

fn run_for(cal: &str, expect_base: bool) -> Run {
    let (ours, theirs) = (Server::ours(), Server::theirs());
    Run {
        connection: ConnectionId::mint().expect("id"),
        endpoints: world::endpoints(),
        pairs: vec![PairRun {
            pair: PairId::mint().expect("id"),
            ours_href: ours.href(cal),
            ours_name: cal.to_owned(),
            theirs_href: theirs.href(cal),
            expect_base,
        }],
        winner: Winner::Ours,
    }
}

#[tokio::test]
#[ignore = "needs the local world: tests/e2e/run.sh"]
async fn the_world_is_up_and_the_sink_catches_a_mail_a_plain_write_sends() {
    // the CONTROL for every mail test below: without calg's rule, a write with an outside attendee mails
    let ours = Server::ours();
    let cal = world::unique("ctl");
    ours.mkcal(&cal);
    let before = world::mails();
    ours.put(
        &cal,
        "ctl1",
        &ics(
            "ctl1",
            "control",
            0,
            &[
                "ORGANIZER;CN=Alice:mailto:alice@test.local",
                "ATTENDEE;CN=Alice;PARTSTAT=ACCEPTED:mailto:alice@test.local",
                "ATTENDEE;CN=Carol;RSVP=TRUE:mailto:carol@outside.example",
            ],
        ),
    );
    world::grace().await;
    assert_eq!(
        world::mails(),
        before + 1,
        "a plain PUT sends an invitation: the sink works and the test can see mail\n{}",
        world::mail_log()
    );
}

/// The cases of syncpage-b0-lib section 2.2, driven through calg: the event travels from the provider to our
/// server (the engine does the PUT and the DELETE), and the sink must stay empty.
#[tokio::test]
#[ignore = "needs the local world: tests/e2e/run.sh"]
async fn the_mail_rule_no_mail_leaves_by_sync_in_any_of_the_seven_cases() {
    let (ours, theirs) = (Server::ours(), Server::theirs());
    let cal = world::unique("mail");
    ours.mkcal(&cal);
    theirs.mkcal(&cal);
    let dir = tempfile::tempdir().expect("status dir");
    let engine = VEngine::new(dir.path());
    let pair = PairId::mint().expect("id");
    let mut run = run_for(&cal, false);
    run.pairs[0].pair = pair;
    let gate = Open(Arc::new(AtomicBool::new(false)));
    let org = "ORGANIZER;CN=Alice:mailto:alice@test.local";
    let att = [
        "ATTENDEE;CN=Alice;PARTSTAT=ACCEPTED:mailto:alice@test.local",
        "ATTENDEE;CN=Carol;RSVP=TRUE;PARTSTAT=NEEDS-ACTION:mailto:carol@outside.example",
    ];
    let org_x = "ORGANIZER;CN=Carol:mailto:carol@outside.example";
    let att_n = [
        "ATTENDEE;CN=Carol;PARTSTAT=ACCEPTED:mailto:carol@outside.example",
        "ATTENDEE;CN=Alice;RSVP=TRUE;PARTSTAT=NEEDS-ACTION:mailto:alice@test.local",
    ];
    let att_a = [
        "ATTENDEE;CN=Carol;PARTSTAT=ACCEPTED:mailto:carol@outside.example",
        "ATTENDEE;CN=Alice;RSVP=TRUE;PARTSTAT=ACCEPTED:mailto:alice@test.local",
    ];
    // an anchor keeps the calendar from being "emptied" (the library then holds removals back)
    theirs.put(&cal, "anchor", &ics("anchor", "anchor", 0, &[]));
    run.pairs[0].expect_base = false;
    let first = engine.execute(&run, &gate).await.expect("first run");
    assert!(
        matches!(first.pairs[0].outcome, Outcome::Done),
        "{:?}",
        first.pairs[0].outcome
    );
    run.pairs[0].expect_base = true;
    let before = world::mails();

    async fn step(engine: &VEngine, run: &Run, gate: &Open, what: &str, expect: (Flow, Op, &str)) {
        let before = world::mails();
        let report = engine.execute(run, gate).await.expect(what);
        let r = &report.pairs[0];
        assert!(
            matches!(r.outcome, Outcome::Done),
            "{what}: {:?} {:?}",
            r.outcome,
            r.done
        );
        assert!(
            r.done.iter().all(|d| d.error.is_none()),
            "{what}: {:?}",
            r.done
        );
        let seen: Vec<_> = r
            .done
            .iter()
            .map(|d| (d.planned.flow, d.planned.op, d.planned.uid.as_str()))
            .collect();
        assert_eq!(seen, vec![expect], "{what}");
        world::grace().await;
        assert_eq!(
            world::mails(),
            before,
            "{what}: mail left our server\n{}",
            world::mail_log()
        );
    }

    // 1-3: we are the ORGANISER and the invitee is outside
    theirs.put(
        &cal,
        "o1",
        &ics("o1", "Board meeting", 0, &[org, att[0], att[1]]),
    );
    step(
        &engine,
        &run,
        &gate,
        "1 organiser: new",
        (Flow::In, Op::Add, "o1"),
    )
    .await;
    theirs.put(
        &cal,
        "o1",
        &ics("o1", "Board meeting moved", 1, &[org, att[0], att[1]]),
    );
    step(
        &engine,
        &run,
        &gate,
        "2 organiser: changed",
        (Flow::In, Op::Change, "o1"),
    )
    .await;
    theirs.delete(&cal, "o1");
    step(
        &engine,
        &run,
        &gate,
        "3 organiser: removed",
        (Flow::In, Op::Remove, "o1"),
    )
    .await;
    // 4-7: we are an ATTENDEE
    theirs.put(
        &cal,
        "o2",
        &ics("o2", "Carols workshop", 0, &[org_x, att_n[0], att_n[1]]),
    );
    step(
        &engine,
        &run,
        &gate,
        "4 attendee: invitation arrives",
        (Flow::In, Op::Add, "o2"),
    )
    .await;
    theirs.put(
        &cal,
        "o2",
        &ics("o2", "Carols workshop", 0, &[org_x, att_a[0], att_a[1]]),
    );
    step(
        &engine,
        &run,
        &gate,
        "5 attendee: the phone accepted",
        (Flow::In, Op::Change, "o2"),
    )
    .await;
    theirs.delete(&cal, "o2");
    step(
        &engine,
        &run,
        &gate,
        "6 attendee: accepted invitation removed",
        (Flow::In, Op::Remove, "o2"),
    )
    .await;
    theirs.put(
        &cal,
        "o3",
        &ics("o3", "Carols third", 0, &[org_x, att_n[0], att_n[1]]),
    );
    step(
        &engine,
        &run,
        &gate,
        "7a attendee, never accepted: arrives",
        (Flow::In, Op::Add, "o3"),
    )
    .await;
    theirs.delete(&cal, "o3");
    step(
        &engine,
        &run,
        &gate,
        "7b attendee, never accepted: removed",
        (Flow::In, Op::Remove, "o3"),
    )
    .await;
    assert_eq!(world::mails(), before, "zero mail in all cases");

    // the rule is written into the data of BOTH sides' copies, not only into one request
    theirs.put(
        &cal,
        "o4",
        &ics("o4", "Third copy", 0, &[org, att[0], att[1]]),
    );
    engine.execute(&run, &gate).await.expect("run");
    let on_ours = ours.raw(&cal, "o4").expect("copy on our server");
    assert!(
        on_ours.contains("ORGANIZER;SCHEDULE-AGENT=CLIENT"),
        "{on_ours}"
    );
    assert_eq!(
        on_ours.matches("ATTENDEE;SCHEDULE-AGENT=CLIENT").count(),
        2,
        "{on_ours}"
    );
    // and the other way: our server's event travels to theirs, with the parameter on that side too
    ours.put(&cal, "o5", &ics("o5", "From ours", 0, &[]));
    engine.execute(&run, &gate).await.expect("run");
    assert!(theirs.events(&cal).contains_key("o5"));
    world::grace().await;
    assert_eq!(world::mails(), before, "zero mail, both directions");
}

// ---- the service on the real servers --------------------------------------------------------------

use std::time::Duration;

use calg::engine::Endpoints;
use calg::record::{ConnRow, Record};
use calg::service::{Service, Settings, Wiring};
use call::convention::agent::Context;
use call::convention::envelope::{Actor, Cause};
use call::convention::external::External;
use call::slots::g::{Candidate, ConnectionState, PairState, Provider};

struct E2eWiring;

impl Wiring for E2eWiring {
    fn endpoints(&self, _: &str, _: &ConnRow) -> Result<Endpoints, String> {
        Ok(world::endpoints())
    }
    fn home(&self, _: &str) -> String {
        Server::ours().home()
    }
}

fn cx(key: &str) -> Context {
    let o = External::new("test", "e2e", key).expect("external");
    Context {
        actor: Actor::Outside(o.clone()),
        cause: Cause::Outside(o),
        run: None,
        key: call::convention::agent::IdempotencyKey::new(key).expect("key"),
    }
}

struct Svc {
    svc: Service<VEngine, E2eWiring>,
    rec: Record,
    person: call::id::PersonId,
    status: tempfile::TempDir,
    _pg: pg::Pg,
}

async fn svc(db: &str) -> Svc {
    let pg = pg::Pg::start();
    let rec = pg.record(db).await;
    let person = rec.person("alice").await.expect("person");
    let status = tempfile::tempdir().expect("status dir");
    let svc = Service::new(
        rec.clone(),
        VEngine::new(status.path()),
        E2eWiring,
        Settings {
            timers: false,
            ..Settings::default()
        },
    );
    Svc {
        svc,
        rec,
        person,
        status,
        _pg: pg,
    }
}

impl Svc {
    /// One calendar on each side (theirs made now; ours made now, or left for the first run to make) and the
    /// candidate that pairs them.
    async fn cell(&self, name: &str, make_ours: bool) -> Candidate {
        let (ours, theirs) = (Server::ours(), Server::theirs());
        theirs.mkcal(name);
        if make_ours {
            ours.mkcal(name);
        }
        let cal = self
            .rec
            .add_our_calendar(&self.person, name, &ours.href(name), "own", make_ours)
            .await
            .expect("our calendar");
        Candidate {
            ours: cal.id,
            theirs: External::new("caldav", "calendar", &theirs.href(name)).expect("external"),
        }
    }

    async fn propose(&self, key: &str, cands: Vec<Candidate>) -> call::slots::g::Connection {
        self.svc
            .propose(
                &cx(key),
                &self.person,
                Provider::Caldav,
                &world::unique("alice"),
                None,
                cands,
            )
            .await
            .expect("propose")
    }

    /// Goes live through the preview (first run: ours wins).
    async fn go_live(&self, key: &str, conn: &ConnectionId) -> calg::service::RunResult {
        let prev = self
            .svc
            .confirm_view(None, conn, calg::service::Intent::Confirm, None)
            .await
            .expect("confirm");
        let (_, r) = self
            .svc
            .execute_preview(&cx(key), None, &prev.id, Some(Winner::Ours))
            .await
            .expect("execute");
        r
    }

    async fn conn(&self, id: &ConnectionId) -> ConnRow {
        self.rec.connection(id).await.expect("connection")
    }

    async fn pair(&self, id: &PairId) -> calg::record::PairRow {
        self.rec.pair(id).await.expect("pair")
    }
}

fn same(cal: &str) {
    assert_eq!(
        Server::ours().events(cal),
        Server::theirs().events(cal),
        "the two sides of {cal} hold the same events"
    );
}

/// The first run through a preview, two pairs: one whose calendar of ours does not exist yet (a preview writes
/// nothing, the run makes it), one where both sides have events. Then a tick of the timer with changes on both
/// sides and a conflict (ours wins, the losing text is kept), and an idle run.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the local world: tests/e2e/run.sh"]
async fn propose_preview_confirm_tick_and_a_conflict() {
    let w = svc("e2e_walk").await;
    let (ours, theirs) = (Server::ours(), Server::theirs());
    let (fresh, merged) = (world::unique("fresh"), world::unique("merged"));
    let c1 = w.cell(&fresh, false).await;
    let c2 = w.cell(&merged, true).await;
    for i in 0..3 {
        theirs.put(
            &fresh,
            &format!("f{i}"),
            &ics(&format!("f{i}"), &format!("Fresh {i}"), 0, &[]),
        );
    }
    theirs.put(&merged, "m1", &ics("m1", "Theirs one", 0, &[]));
    ours.put(&merged, "m2", &ics("m2", "Ours two", 0, &[]));
    theirs.put(
        &merged,
        "inv",
        &ics(
            "inv",
            "Invitation",
            0,
            &[
                "ORGANIZER;CN=Carol:mailto:carol@outside.example",
                "ATTENDEE;CN=Alice;RSVP=TRUE:mailto:alice@test.local",
            ],
        ),
    );
    let conn = w.propose("w1", vec![c1, c2]).await;
    let mails = world::mails();

    // the preview: what would happen, and nothing happens
    let prev = w
        .svc
        .confirm_view(None, &conn.id, calg::service::Intent::Confirm, None)
        .await
        .expect("confirm");
    assert!(prev.first_run);
    let total_in: u32 = prev.pairs.iter().map(|p| p.inward.add).sum();
    let total_out: u32 = prev.pairs.iter().map(|p| p.outward.add).sum();
    assert_eq!(
        (total_in, total_out),
        (3 + 2, 1),
        "5 come in, our one goes out"
    );
    let titles: Vec<_> = prev
        .pairs
        .iter()
        .flat_map(|p| p.items.iter().map(|i| i.title.clone()))
        .collect();
    assert!(
        titles.contains(&"Fresh 1".to_owned()) && titles.contains(&"Ours two".to_owned()),
        "{titles:?}"
    );
    assert!(
        !ours.exists(&fresh),
        "a preview does not even make our calendar"
    );
    assert_eq!(w.conn(&conn.id).await.state, ConnectionState::Proposed);
    assert!(
        w.rec
            .activity_after(&w.person, 0, 10, false)
            .await
            .expect("rows")
            .is_empty()
    );

    // confirm: it runs, our calendar is made, both sides end up the same
    let (_, r) = w
        .svc
        .execute_preview(&cx("w2"), None, &prev.id, Some(Winner::Ours))
        .await
        .expect("execute");
    assert!(r.error.is_none(), "{:?}", r.error);
    assert!(ours.exists(&fresh), "the run made our calendar");
    same(&fresh);
    same(&merged);
    assert_eq!(w.conn(&conn.id).await.state, ConnectionState::Live);
    let pairs = w.rec.pairs_of(&conn.id).await.expect("pairs");
    assert!(
        pairs
            .iter()
            .all(|p| p.state == PairState::Live && p.has_base)
    );
    let rows = w
        .rec
        .activity_after(&w.person, 0, 100, false)
        .await
        .expect("rows");
    assert_eq!(
        rows.iter()
            .filter(|r| r.kind == calg::activity::Kind::Add)
            .count(),
        6,
        "5 in, 1 out"
    );
    assert!(
        rows.iter().any(|r| r.title == "Fresh 2"),
        "titles are in the traffic"
    );

    // a change on each side, and the same event changed on both (ours wins)
    theirs.put(&merged, "m3", &ics("m3", "Added there", 0, &[]));
    ours.put(&merged, "m4", &ics("m4", "Added here", 0, &[]));
    ours.put(&merged, "m1", &ics("m1", "Ours says this", 1, &[]));
    theirs.put(&merged, "m1", &ics("m1", "Theirs says that", 1, &[]));
    let r = w.svc.run_now(&cx("w3"), &conn.id).await.expect("run");
    assert!(r.error.is_none(), "{:?}", r.error);
    same(&merged);
    assert_eq!(
        ours.events(&merged)["m1"],
        "Ours says this",
        "our side wins"
    );
    let rows = w
        .rec
        .activity_after(&w.person, 0, 100, false)
        .await
        .expect("rows");
    let conflict = rows
        .iter()
        .find(|r| r.kind == calg::activity::Kind::Conflict)
        .expect("a conflict row");
    assert!(
        conflict.detail.contains("Theirs says that"),
        "the losing text is kept: {}",
        conflict.detail
    );
    assert_eq!(
        rows.iter()
            .filter(|r| r.title == "Added there" || r.title == "Added here")
            .count(),
        2
    );

    // an idle run: nothing is written, nothing new in the traffic
    let before = w
        .rec
        .activity_after(&w.person, 0, 1000, false)
        .await
        .expect("rows")
        .len();
    let r = w.svc.run_now(&cx("w4"), &conn.id).await.expect("run");
    assert!(r.rows.is_empty());
    assert_eq!(
        w.rec
            .activity_after(&w.person, 0, 1000, false)
            .await
            .expect("rows")
            .len(),
        before
    );

    world::grace().await;
    assert_eq!(
        world::mails(),
        mails,
        "no mail left through the whole walk, an invitation among the events"
    );
}

/// Stop in the middle of a run: some items arrived, the rest did not, nothing is deleted anywhere; resume goes
/// through a preview that shows exactly the rest; executing it completes the copy.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the local world: tests/e2e/run.sh"]
async fn stop_in_the_middle_of_a_run_and_resume_through_a_preview() {
    let w = svc("e2e_stop").await;
    let (ours, theirs) = (Server::ours(), Server::theirs());
    let name = world::unique("stop");
    let c = w.cell(&name, true).await;
    theirs.put(&name, "anchor", &ics("anchor", "anchor", 0, &[]));
    let conn = w.propose("s1", vec![c]).await;
    w.go_live("s2", &conn.id).await;
    same(&name);
    let many = 150;
    for i in 0..many {
        theirs.put(
            &name,
            &format!("b{i}"),
            &ics(&format!("b{i}"), &format!("Bulk {i}"), 0, &[]),
        );
    }
    let run = {
        let s = w.svc.clone();
        let id = conn.id;
        tokio::spawn(async move { s.run_now(&cx("s3"), &id).await })
    };
    // wait for the first items to arrive on our side, then stop (no event exists to wait on: the arrival is
    // visible only by asking our server)
    let mut seen = 0;
    for _ in 0..400 {
        seen = ours.events(&name).len() - 1;
        if seen >= 5 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(seen >= 5, "the run started writing");
    let stopped = w.svc.stop(&cx("s4"), None, &conn.id).await.expect("stop");
    assert_eq!(stopped.state, ConnectionState::Stopped);
    let _ = run.await.expect("join");
    let arrived = ours.events(&name).len() - 1;
    assert!(
        arrived >= 5 && arrived < many,
        "the stop cut the run: {arrived} of {many} arrived"
    );
    assert_eq!(
        theirs.events(&name).len(),
        many + 1,
        "nothing was deleted at theirs"
    );
    assert!(
        ours.events(&name).contains_key("anchor"),
        "nothing was deleted at ours"
    );
    let pairs = w.rec.pairs_of(&conn.id).await.expect("pairs");
    assert!(
        pairs.iter().all(|p| p.state == PairState::Stopped),
        "a stop stops the pairs"
    );
    // no state is flipped back by the run that was cut
    assert_eq!(w.conn(&conn.id).await.state, ConnectionState::Stopped);
    // a stopped connection runs nothing
    assert!(w.svc.run_now(&cx("s5"), &conn.id).await.is_err());

    // resume: the preview shows the rest and only the rest
    let prev = w
        .svc
        .confirm_view(None, &conn.id, calg::service::Intent::Resume, None)
        .await
        .expect("resume preview");
    let rest: u32 = prev.pairs.iter().map(|p| p.inward.add).sum();
    assert_eq!(rest as usize, many - arrived, "exactly what is missing");
    assert_eq!(
        prev.pairs
            .iter()
            .map(|p| p.inward.remove + p.outward.remove)
            .sum::<u32>(),
        0
    );
    assert_eq!(
        w.conn(&conn.id).await.state,
        ConnectionState::Stopped,
        "a preview changes nothing"
    );
    w.svc
        .execute_preview(&cx("s6"), None, &prev.id, Some(Winner::Ours))
        .await
        .expect("execute");
    assert_eq!(w.conn(&conn.id).await.state, ConnectionState::Live);
    same(&name);
    assert_eq!(ours.events(&name).len(), many + 1);
}

/// More removals than the limit hold the pair: ours keeps everything until the person reviews; a calendar emptied
/// at theirs holds too (never an empty calendar mirrored into ours).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the local world: tests/e2e/run.sh"]
async fn mass_removal_is_held_until_the_person_reviews_it() {
    let w = svc("e2e_held").await;
    let (ours, theirs) = (Server::ours(), Server::theirs());
    let name = world::unique("held");
    let c = w.cell(&name, true).await;
    for i in 0..30 {
        theirs.put(
            &name,
            &format!("k{i}"),
            &ics(&format!("k{i}"), &format!("Keep {i}"), 0, &[]),
        );
    }
    let conn = w.propose("h1", vec![c]).await;
    w.go_live("h2", &conn.id).await;
    same(&name);

    // 12 removed at theirs: more than 10 events and more than 10 %
    for i in 0..12 {
        theirs.delete(&name, &format!("k{i}"));
    }
    let r = w.svc.run_now(&cx("h3"), &conn.id).await.expect("run");
    assert!(
        r.rows
            .iter()
            .all(|x| x.kind != calg::activity::Kind::Remove)
    );
    let pair = w.rec.pairs_of(&conn.id).await.expect("pairs")[0].clone();
    assert_eq!(pair.state, PairState::Held, "{:?}", pair.reason);
    assert_eq!(
        ours.events(&name).len(),
        30,
        "nothing was removed on our side"
    );
    let (_, again) = (0, w.svc.run_now(&cx("h4"), &conn.id).await.expect("run"));
    assert!(again.rows.is_empty(), "a held pair runs nothing");
    assert_eq!(ours.events(&name).len(), 30);

    // review shows exactly those removals; executing lets the pair go on
    let prev = w
        .svc
        .confirm_view(
            None,
            &conn.id,
            calg::service::Intent::Review,
            Some(&pair.id),
        )
        .await
        .expect("review");
    assert_eq!(prev.pairs[0].inward.remove, 12);
    assert!(prev.pairs[0].held);
    w.svc
        .execute_preview(&cx("h5"), None, &prev.id, Some(Winner::Ours))
        .await
        .expect("execute");
    assert_eq!(w.pair(&pair.id).await.state, PairState::Live);
    assert_eq!(ours.events(&name).len(), 18);
    same(&name);
    let rows = w
        .rec
        .activity_after(&w.person, 0, 200, false)
        .await
        .expect("rows");
    let gone: Vec<_> = rows
        .iter()
        .filter(|r| r.kind == calg::activity::Kind::Remove)
        .collect();
    assert_eq!(gone.len(), 12);
    assert!(
        gone.iter().all(|r| r.title.starts_with("Keep ")),
        "a removal carries the title the item had"
    );

    // the whole calendar emptied at theirs: held, ours untouched
    for i in 12..30 {
        theirs.delete(&name, &format!("k{i}"));
    }
    w.svc.run_now(&cx("h6"), &conn.id).await.expect("run");
    assert_eq!(w.pair(&pair.id).await.state, PairState::Held);
    assert_eq!(
        ours.events(&name).len(),
        18,
        "an emptied calendar is not mirrored"
    );
}

/// The status file of a live pair is gone: the pair stops with a reason, nothing is changed on either side, and
/// resume goes through a preview.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the local world: tests/e2e/run.sh"]
async fn a_lost_status_file_stops_the_pair_and_resume_recovers_it() {
    let w = svc("e2e_lost").await;
    let (ours, theirs) = (Server::ours(), Server::theirs());
    let name = world::unique("lost");
    let c = w.cell(&name, true).await;
    for i in 0..4 {
        theirs.put(
            &name,
            &format!("l{i}"),
            &ics(&format!("l{i}"), &format!("Lost {i}"), 0, &[]),
        );
    }
    let conn = w.propose("l1", vec![c]).await;
    w.go_live("l2", &conn.id).await;
    same(&name);
    let pair = w.rec.pairs_of(&conn.id).await.expect("pairs")[0].clone();
    let file = w.status.path().join(format!("{}.status", pair.id));
    assert!(file.exists(), "one status file per calendar pair");
    std::fs::remove_file(&file).expect("remove the status file");
    theirs.put(&name, "l9", &ics("l9", "New after the loss", 0, &[]));
    let r = w.svc.run_now(&cx("l3"), &conn.id).await.expect("run");
    assert!(r.rows.is_empty());
    let p = w.pair(&pair.id).await;
    assert_eq!(p.state, PairState::Stopped);
    assert!(
        p.reason.as_deref().unwrap_or("").contains("missing"),
        "{:?}",
        p.reason
    );
    assert_eq!(
        ours.events(&name).len(),
        4,
        "nothing was copied without the file"
    );
    assert_eq!(theirs.events(&name).len(), 5);
    assert_eq!(
        w.conn(&conn.id).await.state,
        ConnectionState::Live,
        "only the pair stops"
    );

    // resume: the preview treats everything as new but shows it; executing rebuilds the file
    let prev = w
        .svc
        .confirm_view(None, &conn.id, calg::service::Intent::Resume, None)
        .await
        .expect("resume");
    let n = prev.pairs[0].inward.add + prev.pairs[0].inward.change + prev.pairs[0].outward.add;
    assert!(n >= 1, "the preview shows the difference");
    w.svc
        .execute_preview(&cx("l4"), None, &prev.id, Some(Winner::Ours))
        .await
        .expect("execute");
    assert_eq!(w.pair(&pair.id).await.state, PairState::Live);
    assert!(file.exists());
    same(&name);
    assert_eq!(ours.events(&name).len(), 5);
}

/// The real binary: `calg serve` with a declaration, secret files and both servers. It applies the declaration
/// (the connection arrives `proposed`, S7), reads both servers, proposes the pair, serves the API (401 without a
/// session) and stops on a signal. Nothing syncs: nothing was confirmed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the local world: tests/e2e/run.sh"]
async fn calg_serve_applies_the_declaration_and_proposes_without_syncing() {
    use std::io::{BufRead, BufReader};
    use std::process::{Command, Stdio};

    let (ours, theirs) = (Server::ours(), Server::theirs());
    let name = world::unique("smoke");
    theirs.mkcal(&name);
    theirs.put(&name, "s1", &ics("s1", "Smoke", 0, &[]));
    let pg = pg::Pg::start();
    let rec = pg.record("e2e_serve").await;
    let dir = tempfile::tempdir().expect("dir");
    let creds = dir.path().join("creds");
    std::fs::create_dir_all(creds.join("ours")).expect("creds");
    std::fs::write(
        creds.join("ours/alice"),
        format!("{}\n", world::env("CALG_E2E_OURS_PASS")),
    )
    .expect("secret");
    std::fs::write(
        creds.join("alice-ext"),
        format!("{}\n", world::env("CALG_E2E_THEIRS_PASS")),
    )
    .expect("secret");
    let decl = dir.path().join("decl.json");
    let declaration = serde_json::json!({ "alice": {
        "server": { "account": world::env("CALG_E2E_OURS_USER") },
        "own": [name.clone()],
        "external": { "ext": {
            "provider": "caldav", "login": world::env("CALG_E2E_THEIRS_USER"),
            "url": world::env("CALG_E2E_THEIRS"), "import": "all"
        } } } });
    std::fs::write(&decl, declaration.to_string()).expect("declaration");
    let port = {
        let l = std::net::TcpListener::bind("127.0.0.1:0").expect("port");
        l.local_addr().expect("addr").port()
    };
    let mut child = Command::new(env!("CARGO_BIN_EXE_calg"))
        .args(["serve", "--listen", &format!("127.0.0.1:{port}")])
        .args(["--database", &pg.conninfo("e2e_serve")])
        .arg("--declaration")
        .arg(&decl)
        .arg("--status-dir")
        .arg(dir.path().join("status"))
        .arg("--credentials")
        .arg(&creds)
        .args(["--ours-url", "http://127.0.0.1:8080/dav/cal/{account}/"])
        .args(["--public-url", &format!("http://127.0.0.1:{port}")])
        .stderr(Stdio::piped())
        .spawn()
        .expect("calg serve");
    // it says when it listens (the declaration and both servers are read before that)
    let err = child.stderr.take().expect("stderr");
    let (tx, rx) = std::sync::mpsc::channel::<String>();
    std::thread::spawn(move || {
        for l in BufReader::new(err).lines().map_while(Result::ok) {
            if tx.send(l).is_err() {
                return;
            }
        }
    });
    let mut log = Vec::new();
    loop {
        match rx.recv_timeout(Duration::from_secs(60)) {
            Ok(l) => {
                let done = l.contains("listening on");
                log.push(l);
                if done {
                    break;
                }
            }
            Err(_) => {
                let _ = child.kill();
                panic!("calg serve did not start: {log:?}");
            }
        }
    }
    let url = format!("http://127.0.0.1:{port}");
    let (status, body) = tokio::task::spawn_blocking(move || {
        let r = ureq::get(&format!("{url}/api/me")).call();
        let (s1, _) = match r {
            Ok(r) => (r.status(), r.into_string().unwrap_or_default()),
            Err(ureq::Error::Status(c, r)) => (c, r.into_string().unwrap_or_default()),
            Err(e) => panic!("{e}"),
        };
        let h = ureq::get(&format!("{url}/healthz"))
            .call()
            .expect("healthz")
            .status();
        (s1, h)
    })
    .await
    .expect("join");
    let _ = child.kill();
    let _ = child.wait();
    assert_eq!((status, body), (401, 200), "{log:?}");

    let alice = rec
        .person_by_name("alice")
        .await
        .expect("rec")
        .expect("alice");
    let conns = rec.connections(&alice).await.expect("connections");
    assert_eq!(conns.len(), 1);
    assert_eq!(
        conns[0].state,
        ConnectionState::Proposed,
        "a declared connection arrives proposed"
    );
    assert_eq!(
        conns[0].credential.as_ref().map(|c| c.value.as_str()),
        Some("alice-ext"),
        "a reference, never the secret"
    );
    let pairs = rec.pairs_of(&conns[0].id).await.expect("pairs");
    // every calendar of the account is proposed (the other tests of this run left theirs behind); ours is the
    // one of the same name
    let mine = pairs
        .iter()
        .find(|p| p.theirs_name == name)
        .unwrap_or_else(|| panic!("a pair for {name}: {log:?}"));
    assert_eq!(mine.ours_name, name);
    assert_eq!(mine.state, PairState::Proposed);
    assert!(
        pairs.iter().all(|p| p.state == PairState::Proposed),
        "nothing is live before the person confirms"
    );
    assert!(
        !ours.exists(&name) || ours.events(&name).is_empty(),
        "nothing synced"
    );
    assert_eq!(theirs.events(&name).len(), 1);
}

/// An idle run (nothing changed anywhere) costs a handful of requests: the listings of both servers, one
/// report per calendar of each side. The number is printed for the run sheet and bounded here.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs the local world: tests/e2e/run.sh"]
async fn an_idle_run_costs_a_handful_of_requests() {
    let (ours, theirs) = (Server::ours(), Server::theirs());
    let cal = world::unique("idle");
    ours.mkcal(&cal);
    theirs.mkcal(&cal);
    for i in 0..20 {
        theirs.put(
            &cal,
            &format!("i{i}"),
            &ics(&format!("i{i}"), &format!("Idle {i}"), 0, &[]),
        );
    }
    let dir = tempfile::tempdir().expect("status dir");
    let engine = VEngine::new(dir.path());
    let gate = Open(Arc::new(AtomicBool::new(false)));
    let mut run = run_for(&cal, false);
    let first = engine.execute(&run, &gate).await.expect("first");
    assert!(matches!(first.pairs[0].outcome, Outcome::Done));
    run.pairs[0].expect_base = true;
    let idle = engine.execute(&run, &gate).await.expect("idle");
    assert!(idle.pairs[0].done.is_empty(), "nothing to do");
    eprintln!(
        "idle run: {} requests for 20 events (first run: {})",
        idle.requests, first.requests
    );
    assert!(
        idle.requests <= 25,
        "an idle run is cheap: {} requests",
        idle.requests
    );
}

/// S5: discovery lists the collections that can hold events; a reminders list (VTODO only) is left out, on both
/// servers, and an event calendar next to it stays.
#[tokio::test]
#[ignore = "needs the local world: tests/e2e/run.sh"]
async fn discovery_skips_collections_that_cannot_hold_events() {
    let (ours, theirs) = (Server::ours(), Server::theirs());
    let (events, todos) = (world::unique("evt"), world::unique("todo"));
    for s in [&ours, &theirs] {
        s.mkcal(&events);
        s.mkcal_reminders(&todos);
    }
    let dir = tempfile::tempdir().expect("status dir");
    let found = VEngine::new(dir.path())
        .discover(&world::endpoints())
        .await
        .expect("discover");
    for (side, s, list) in [
        ("ours", &ours, &found.ours),
        ("theirs", &theirs, &found.theirs),
    ] {
        let norm = |h: &str| calg::vengine::norm_href(h);
        assert!(
            list.iter().any(|c| norm(&c.href) == norm(&s.href(&events))),
            "{side}: the event calendar is listed: {list:?}"
        );
        assert!(
            list.iter().all(|c| norm(&c.href) != norm(&s.href(&todos))),
            "{side}: the reminders list is left out: {list:?}"
        );
    }
}

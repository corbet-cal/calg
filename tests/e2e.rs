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

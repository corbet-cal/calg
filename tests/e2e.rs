//! End-to-end against the local world (Stalwart 1.2.4 as our side, Radicale as theirs, a mail sink): started by
//! `tests/e2e/run.sh`, which sets the environment. `cargo test` alone skips them (they are `#[ignore]`d).
mod idp;
mod pg;
#[path = "e2e/world.rs"]
mod world;

use std::sync::{Arc, atomic::AtomicBool};

use cal::id::{ConnectionId, PairId};
use cal::slots::g::{Flow, Op};
use calg::engine::{Decision, Engine, Gate, Outcome, PairPlan, PairRun, Run, Winner};
use calg::vengine::VEngine;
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
        allow_empty: false,
        limit: Some((10, 10)),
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

use cal::convention::agent::Context;
use cal::convention::envelope::{Actor, Cause};
use cal::convention::external::External;
use cal::slots::g::{Candidate, ConnectionState, PairState, Provider};
use calg::auth::{Auth, Oidc, Tokens};
use calg::engine::Endpoints;
use calg::grants::{Grants, PersonBearer};
use calg::record::{ConnRow, Record};
use calg::service::{Service, Settings, Wiring};

/// The wiring of the real service: our side with the person's own sign-in (the kept refresh token, renewed by
/// `grants`), the outside side with its app password, as `calg serve` makes them.
struct E2eWiring {
    grants: Arc<Grants>,
}

impl Wiring for E2eWiring {
    async fn endpoints(
        &self,
        _: &str,
        conn: &ConnRow,
    ) -> Result<Endpoints, calg::service::EndpointError> {
        if let Some(why) = self.grants.needs_signin(&conn.person).await {
            return Err(calg::service::EndpointError::SignIn(why));
        }
        let mut ours = Server::ours().access();
        ours.bearer = Some(Arc::new(PersonBearer {
            grants: self.grants.clone(),
            person: conn.person,
        }));
        Ok(Endpoints {
            ours,
            theirs: Server::theirs().access(),
        })
    }
    async fn signin(&self, person: &cal::id::PersonId) -> Option<String> {
        self.grants.needs_signin(person).await
    }
    fn push_source(&self, person: &cal::id::PersonId) -> Option<calg::push::PushSource> {
        // our server's JMAP session, with the same sign-in as its calendars
        let base = Server::ours().base;
        let (scheme, rest) = base.split_once("://")?;
        Some(calg::push::PushSource {
            session_url: format!(
                "{scheme}://{}/.well-known/jmap",
                rest.split('/').next().unwrap_or("")
            ),
            bearer: Arc::new(PersonBearer {
                grants: self.grants.clone(),
                person: *person,
            }),
        })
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
        key: cal::convention::agent::IdempotencyKey::new(key).expect("key"),
    }
}

struct Svc {
    svc: Service<VEngine, E2eWiring>,
    rec: Record,
    person: cal::id::PersonId,
    grants: Arc<Grants>,
    status: tempfile::TempDir,
    _keys: tempfile::TempDir,
    _pg: pg::Pg,
    _gate: Option<tokio::sync::RwLockReadGuard<'static, ()>>,
}

/// The provider is one for the whole world: a test that turns its knobs (token lifetime, revoking every grant,
/// counting its refreshes) takes the write side, every other test that signs in takes the read side.
static GATE: tokio::sync::RwLock<()> = tokio::sync::RwLock::const_new(());

const GRANT_KEY: &str = "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8=";

async fn svc(db: &str) -> Svc {
    let gate = GATE.read().await;
    let mut s = svc_with(db, Duration::from_secs(120)).await;
    s._gate = Some(gate);
    s
}

/// The service with alice signed in at the identity provider (her refresh token kept, sealed, in the record).
/// An access token is renewed when less than `margin` is left of it.
async fn svc_with(db: &str, margin: Duration) -> Svc {
    svc_settings(
        db,
        margin,
        Settings {
            timers: false,
            ..Settings::default()
        },
    )
    .await
}

async fn svc_settings(db: &str, margin: Duration, settings: Settings) -> Svc {
    let w = world::oidc();
    let pg = pg::Pg::start();
    let rec = pg.record(db).await;
    let person = rec.person("alice").await.expect("person");
    let status = tempfile::tempdir().expect("status dir");
    let keys = tempfile::tempdir().expect("credentials");
    std::fs::write(keys.path().join("grant-key"), format!("{GRANT_KEY}\n")).expect("key");
    let auth = Arc::new(Auth::new(
        Some(Oidc {
            issuer: w.idp.base.clone(),
            client_id: world::CLIENT.into(),
            public_url: "http://127.0.0.1:1".into(),
        }),
        rec.clone(),
    ));
    let grants =
        Arc::new(Grants::new(rec.clone(), auth, keys.path().join("grant-key")).margin(margin));
    sign_in(&grants, &person).await;
    let svc = Service::new(
        rec.clone(),
        VEngine::new(status.path()),
        E2eWiring {
            grants: grants.clone(),
        },
        settings,
    );
    Svc {
        svc,
        rec,
        person,
        grants,
        status,
        _keys: keys,
        _pg: pg,
        _gate: None,
    }
}

/// What a finished sign-in at the identity provider leaves: tokens, and the refresh token kept.
async fn sign_in(grants: &Grants, person: &cal::id::PersonId) {
    let (access, refresh) = world::oidc().idp.issue(world::CLIENT, world::SCOPE);
    grants
        .keep(
            person,
            Some("alice@test.local"),
            &Tokens {
                access: Some(access),
                refresh,
                expires_in: world::oidc().idp.access_ttl_now(),
            },
        )
        .await
        .expect("keep the sign-in");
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

    async fn propose(&self, key: &str, cands: Vec<Candidate>) -> cal::slots::g::Connection {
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
    std::fs::create_dir_all(&creds).expect("creds");
    // alice has signed in: her refresh token is kept, sealed, in the record (what the callback does); `calg serve`
    // is a process of its own and reaches our server only through it
    let _gate = GATE.write().await; // its refreshes are counted
    let w = world::oidc();
    let key = "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8=";
    std::fs::write(creds.join("grant-key"), format!("{key}\n")).expect("key");
    let alice_id = rec.person("alice").await.expect("person");
    let auth = Arc::new(Auth::new(
        Some(Oidc {
            issuer: w.idp.base.clone(),
            client_id: world::CLIENT.into(),
            public_url: "http://127.0.0.1:1".into(),
        }),
        rec.clone(),
    ));
    let (access, refresh) = w.idp.issue(world::CLIENT, world::SCOPE);
    Grants::new(rec.clone(), auth, creds.join("grant-key"))
        .keep(
            &alice_id,
            Some("alice@test.local"),
            &Tokens {
                access: Some(access),
                refresh,
                expires_in: 3600,
            },
        )
        .await
        .expect("keep the sign-in");
    let (refreshes_before, refusals_before) = w.idp.refresh_counts();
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
        .args(["--oidc-issuer", &w.idp.base, "--oidc-client", world::CLIENT])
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
        let s1 = match r {
            Ok(r) => r.status().as_u16(),
            Err(ureq::Error::StatusCode(c)) => c,
            Err(e) => panic!("{e}"),
        };
        let h = ureq::get(&format!("{url}/healthz"))
            .call()
            .expect("healthz")
            .status()
            .as_u16();
        (s1, h)
    })
    .await
    .expect("join");
    let _ = child.kill();
    let _ = child.wait();
    assert_eq!((status, body), (401, 200), "{log:?}");
    // the process turned alice's refresh token into an access token and our server took it
    assert_eq!(
        w.idp.refresh_counts(),
        (refreshes_before + 1, refusals_before),
        "one refresh, none refused: {log:?}"
    );
    let kept = rec.grant_get(&alice_id).await.expect("grant").expect("row");
    assert!(kept.ok, "the sign-in is still good");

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
    // the run after it: the sync tokens kept in the status file say nothing changed, so no item is fetched
    let quiet = engine.execute(&run, &gate).await.expect("quiet");
    assert!(quiet.pairs[0].done.is_empty(), "nothing to do");
    eprintln!("quiet run: {} requests for 20 events", quiet.requests);
    assert!(
        quiet.requests <= idle.requests,
        "a quiet run is no dearer than the idle run before it: {} vs {}",
        quiet.requests,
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

/// The real-world case behind 0.3.1: a calendar of a SECOND account shared with alice (Stalwart's ACL sharing) is
/// listed in alice's home next to her own, under the other account's address, and both end in `default`. The
/// library refuses two collections with one last segment; calg lists both, and a pair on the shared one writes
/// into it and nowhere else.
#[tokio::test]
#[ignore = "needs the local world: tests/e2e/run.sh"]
async fn a_calendar_shared_from_a_second_account_is_listed_beside_the_own_one_and_a_pair_runs_on_it()
 {
    let (ours, theirs) = (Server::ours(), Server::theirs());
    let owner = world::SHARER;
    let shared = world::oidc().shared.clone();
    let own_default = ours.href("default");
    // alice's own home also has a calendar called `default` (the server makes one for every account)
    let dir = tempfile::tempdir().expect("status dir");
    let engine = VEngine::new(dir.path());
    let found = engine
        .discover(&world::endpoints())
        .await
        .expect("discovery does not fail on the shared calendar");
    eprintln!(
        "alice's listing (href, name): {:?}",
        found
            .ours
            .iter()
            .filter(|c| c.href.ends_with("/default/"))
            .map(|c| (c.href.as_str(), c.name.as_str()))
            .collect::<Vec<_>>()
    );
    let has = |h: &str| {
        found
            .ours
            .iter()
            .any(|c| calg::vengine::norm_href(&c.href) == calg::vengine::norm_href(h))
    };
    assert!(
        has(&own_default),
        "her own default is listed: {:?}",
        found.ours
    );
    assert!(
        has(&shared),
        "the shared default is listed: {:?}",
        found.ours
    );

    // a pair on the shared calendar: theirs holds one event, the shared calendar receives it, her own does not
    let cal = world::unique("shr");
    theirs.mkcal(&cal);
    theirs.put(&cal, "s1", &ics("s1", "For the shared calendar", 0, &[]));
    let mut run = run_for(&cal, false);
    run.pairs[0].ours_href = shared.clone();
    let plans = engine.plan(&run).await.expect("plan");
    assert!(plans[0].blocked.is_none(), "{:?}", plans[0].blocked);
    assert_eq!(plans[0].ops.len(), 1, "{:?}", plans[0].ops);
    let gate = Open(Arc::new(AtomicBool::new(false)));
    let report = engine.execute(&run, &gate).await.expect("execute");
    let r = &report.pairs[0];
    assert!(
        matches!(r.outcome, Outcome::Done),
        "{:?} {:?}",
        r.outcome,
        r.done
    );
    assert!(r.done.iter().all(|d| d.error.is_none()), "{:?}", r.done);
    let owners_home = Server {
        base: format!("http://127.0.0.1:8080/dav/cal/{owner}%40test.local/"),
        ..ours.clone()
    };
    assert_eq!(
        owners_home.events("default").keys().collect::<Vec<_>>(),
        vec!["s1"],
        "the event is in the shared calendar"
    );
    assert!(
        ours.events("default").is_empty(),
        "alice's own default calendar is untouched"
    );
}

// ---- our server takes the person's own sign-in (bearer tokens of the identity provider) ----------------

/// One request to our server with the given Authorization header; the status.
fn raw_status(method: &str, path: &str, authorization: Option<&str>, body: &str) -> u16 {
    let agent: ureq::Agent = ureq::Agent::config_builder()
        .timeout_global(Some(Duration::from_secs(30)))
        .http_status_as_error(false)
        .allow_non_standard_methods(true)
        .build()
        .into();
    let mut req = ureq::http::Request::builder()
        .method(method)
        .uri(format!("http://127.0.0.1:8080{path}"))
        .header("Depth", "0")
        .header("Content-Type", "text/calendar");
    if let Some(a) = authorization {
        req = req.header("Authorization", a);
    }
    agent
        .run(req.body(body.to_owned()).expect("request"))
        .expect("answer")
        .status()
        .as_u16()
}

fn home() -> String {
    Server::ours().home()
}

/// The proof the sign-in rests on: Stalwart 1.2.4 with an Oidc directory takes `Authorization: Bearer <jwt>` on
/// CalDAV, for the account that the claim `mailbox` names (the claim is in `/userinfo`, not in the access token,
/// as with Pocket ID), and only when the token's audience is one it accepts.
#[tokio::test]
#[ignore = "needs the local world: tests/e2e/run.sh"]
async fn our_server_takes_a_bearer_token_of_the_audience_calg_and_nothing_else() {
    let _gate = GATE.read().await;
    let w = world::oidc();
    let ours = Server::ours();
    let cal = world::unique("bearer");
    ours.mkcal(&cal);
    let path = format!("{}{cal}/", home());
    let item = format!("{path}b1.ics");
    let ics = ics("b1", "by bearer", 0, &[]);

    let (good, _) = w.idp.issue(world::CLIENT, world::SCOPE);
    let bearer = |t: &str| format!("Bearer {t}");
    let (other, _) = w.idp.issue("not-calg", world::SCOPE);
    let (no_identity, _) = w.idp.issue(world::CLIENT, "offline_access");

    let propfind = |a: Option<&str>| raw_status("PROPFIND", &path, a, "");
    assert_eq!(propfind(Some(&bearer(&good))), 207, "aud calg: PROPFIND");
    assert_eq!(
        raw_status("PUT", &item, Some(&bearer(&good)), &ics),
        201,
        "aud calg: PUT"
    );
    assert_eq!(ours.events(&cal).len(), 1, "the event is in the calendar");
    // refused
    assert_eq!(propfind(None), 401, "no credential");
    assert_eq!(propfind(Some(&bearer(&other))), 401, "aud not-calg");
    assert_eq!(
        raw_status("PUT", &format!("{path}b2.ics"), Some(&bearer(&other)), &ics),
        401,
        "aud not-calg: PUT"
    );
    assert_eq!(ours.events(&cal).len(), 1, "the refused PUT wrote nothing");
    let mut bent = good.to_string();
    bent.push('x');
    assert_eq!(propfind(Some(&bearer(&bent))), 401, "a damaged token");
    // a token without an identity scope has no way to the claim `mailbox`
    assert_eq!(
        propfind(Some(&bearer(&no_identity))),
        401,
        "no openid/profile scope: the account cannot be named"
    );
    // a token that has run out
    w.idp.access_ttl(1);
    let (short, _) = w.idp.issue(world::CLIENT, world::SCOPE);
    w.idp.access_ttl(3600);
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(propfind(Some(&bearer(&short))), 401, "an expired token");
}

/// Gives the provider's access-token lifetime back when a test ends, however it ends.
struct Ttl(#[allow(dead_code)] tokio::sync::RwLockWriteGuard<'static, ()>);
impl Drop for Ttl {
    fn drop(&mut self) {
        let idp = &world::oidc().idp;
        idp.access_ttl(3600);
        idp.refresh_fails_with(None);
    }
}

/// The access token of the person is renewed BEFORE it runs out, in the middle of the work, and the refresh token
/// the provider rotates with every renewal is the one the record keeps: the whole sync runs on the person's own
/// sign-in, against our server (Stalwart 1.2.4, Oidc directory), for longer than one token holds.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the local world: tests/e2e/run.sh"]
async fn the_access_token_is_renewed_before_it_runs_out_and_every_rotation_is_kept() {
    let w = world::oidc();
    let _ttl = Ttl(GATE.write().await);
    w.idp.access_ttl(6);
    let s = svc_with("e2e_renew", Duration::from_secs(2)).await;
    let cal = world::unique("renew");
    let cell = s.cell(&cal, false).await;
    Server::theirs().put(&cal, "r0", &ics("r0", "Zero", 0, &[]));
    let conn = s.propose("n1", vec![cell]).await;
    s.go_live("n2", &conn.id).await;
    let (before, refused_before) = w.idp.refresh_counts();
    for i in 1..=4 {
        let uid = format!("r{i}");
        Server::theirs().put(&cal, &uid, &ics(&uid, &format!("Item {i}"), 0, &[]));
        tokio::time::sleep(Duration::from_secs(4)).await;
        let run = s
            .svc
            .run_now(&cx(&format!("n3{i}")), &conn.id)
            .await
            .expect("run");
        assert_eq!(run.error, None, "run {i}");
        assert!(
            Server::ours().events(&cal).contains_key(&uid),
            "run {i}: the new event reached our server"
        );
    }
    same(&cal);
    let (renewed, refused) = w.idp.refresh_counts();
    assert!(
        renewed - before >= 3,
        "a token of six seconds is renewed in sixteen: {} renewals",
        renewed - before
    );
    assert_eq!(
        refused - refused_before,
        0,
        "the provider never refused a refresh token"
    );
    // the record keeps what the provider rotated to last, sealed
    let row = s
        .rec
        .grant_get(&s.person)
        .await
        .expect("grant")
        .expect("row");
    assert!(row.ok);
    let key = calg::grants::Sealer::from_text(GRANT_KEY).expect("key");
    let kept = key.open(&s.person.to_string(), &row.sealed).expect("open");
    assert_eq!(
        Some(String::from_utf8(kept).expect("text")),
        w.idp.current_refresh_token(),
        "the record holds the refresh token the provider issued last"
    );
}

/// The sign-in is gone (the provider refuses the refresh token): the run says so and stops asking, the person
/// is told on the page, NOTHING is deleted on either side, and a new sign-in lets the work go on. A provider
/// that is only down is not a refusal.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the local world: tests/e2e/run.sh"]
async fn a_refused_sign_in_asks_the_person_to_sign_in_again_and_deletes_nothing() {
    let w = world::oidc();
    let _ttl = Ttl(GATE.write().await);
    w.idp.access_ttl(3);
    let s = svc_with("e2e_signin", Duration::from_secs(1)).await;
    let cal = world::unique("gone");
    let cell = s.cell(&cal, false).await;
    for i in 0..3 {
        Server::theirs().put(&cal, &format!("g{i}"), &ics(&format!("g{i}"), "x", 0, &[]));
    }
    let conn = s.propose("s1", vec![cell]).await;
    s.go_live("s2", &conn.id).await;
    same(&cal);
    assert_eq!(s.svc.me(&s.person).await.expect("me").signin, None);

    // a provider that is down: not a refusal, nothing is marked
    w.idp.refresh_fails_with(Some(503));
    tokio::time::sleep(Duration::from_secs(3)).await;
    let down = s.svc.run_now(&cx("s3"), &conn.id).await.expect("run");
    assert!(
        down.error
            .as_deref()
            .is_some_and(|e| !e.contains("sign in again")),
        "unreachable, not signed out: {:?}",
        down.error
    );
    assert_eq!(s.svc.me(&s.person).await.expect("me").signin, None);
    w.idp.refresh_fails_with(None);

    // the provider refuses the person's grant
    w.idp.revoke_all();
    tokio::time::sleep(Duration::from_secs(3)).await;
    let (asked, refused) = w.idp.refresh_counts();
    let gone = s.svc.run_now(&cx("s4"), &conn.id).await.expect("run");
    assert!(
        gone.error
            .as_deref()
            .is_some_and(|e| e.starts_with("sign in again")),
        "the run says why: {:?}",
        gone.error
    );
    assert_eq!(w.idp.refresh_counts(), (asked + 1, refused + 1));
    let me = s.svc.me(&s.person).await.expect("me");
    assert!(me.signin.is_some(), "the page asks for a sign-in");
    assert_eq!(
        me.connections[0].state, "live",
        "the connection is not deleted or stopped"
    );
    assert!(
        me.connections[0]
            .last_run_error
            .as_deref()
            .is_some_and(|e| e.contains("sign in again"))
    );
    assert_eq!(me.pairs.len(), 1, "the pair is still there");
    // no more asking while it is gone
    let again = s.svc.run_now(&cx("s5"), &conn.id).await.expect("run");
    assert!(
        again
            .error
            .as_deref()
            .is_some_and(|e| e.starts_with("sign in again"))
    );
    assert_eq!(
        w.idp.refresh_counts().0,
        asked + 1,
        "no request to the provider for a gone sign-in"
    );
    // nothing was removed anywhere
    same(&cal);
    assert_eq!(Server::ours().events(&cal).len(), 3);

    // the person signs in again: the work goes on
    sign_in(&s.grants, &s.person).await;
    Server::theirs().put(&cal, "g9", &ics("g9", "After", 0, &[]));
    let back = s.svc.run_now(&cx("s6"), &conn.id).await.expect("run");
    assert_eq!(back.error, None, "{:?}", back.error);
    assert_eq!(s.svc.me(&s.person).await.expect("me").signin, None);
    same(&cal);
    assert_eq!(Server::ours().events(&cal).len(), 4);
}

/// Our server tells calg: a change in the person's calendar on Stalwart 1.2.4 reaches the outside account in
/// seconds, although the timer would wait five minutes. The event stream is the person's own JMAP EventSource,
/// opened with the same bearer as the calendars.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the local world: tests/e2e/run.sh"]
async fn a_change_on_our_server_is_synced_in_seconds_by_the_event_stream() {
    let w = svc_settings(
        "e2e_push",
        Duration::from_secs(120),
        Settings {
            timers: true,
            interval: Duration::from_secs(300),
            push: calg::push::PushConfig {
                debounce: Duration::from_millis(500),
                ..calg::push::PushConfig::default()
            },
            ..Settings::default()
        },
    )
    .await;
    let _gate = GATE.read().await;
    let (ours, theirs) = (Server::ours(), Server::theirs());
    let cal = world::unique("push");
    let c = w.cell(&cal, true).await;
    let conn = w.propose("push1", vec![c]).await;
    w.go_live("push2", &conn.id).await;
    // the timer ran once as the connection went live, then waits 300 s; only the stream can wake it earlier
    tokio::time::sleep(Duration::from_secs(3)).await;
    let started = std::time::Instant::now();
    ours.put(&cal, "push-1", &ics("push-1", "Pushed", 0, &[]));
    let mut arrived = false;
    while started.elapsed() < Duration::from_secs(60) {
        if theirs.events(&cal).contains_key("push-1") {
            arrived = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    eprintln!("push: the change arrived after {:?}", started.elapsed());
    assert!(
        arrived,
        "the change on our server reached theirs well under the 300 s of the timer"
    );
    w.svc.shutdown();
}

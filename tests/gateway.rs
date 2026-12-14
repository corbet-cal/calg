//! The contract's own test of the gateway slot (`call::contract::gateway`), run against the real service on a
//! real PostgreSQL. Two parts are stand-ins and say so: the central calendar (`CalendarStore`) is the contract
//! crate's in-memory implementation, with every calendar it makes also entered into calg's record under the
//! same id; and the engine is the scripted one (the vstorage engine is tested against real servers in
//! `tests/e2e.rs`). Everything else, the record, the states, the previews, the stop, the limit, is calg's own.

mod pg;

use std::sync::Arc;

use calg::engine::{Access, Endpoints, Scripted, Secret};
use calg::record::{ConnRow, NewPair, Record};
use calg::service::{Service, Settings, Wiring};
use call::contract::{self, Seed, TypeSeed};
use call::convention::agent::Context;
use call::convention::envelope::Envelope;
use call::convention::external::External;
use call::convention::time::Instant;
use call::id::{
    ActivityId, CalendarEventId, CalendarId, ConnectionId, PairId, PersonId, PreviewId,
};
use call::memory::Memory;
use call::noun::{Calendar, CalendarEvent, MeetingType, NewEvent};
use call::slots::g::{
    Activity, Candidate, Connection, Direction, Gateway, Limit, Origin, Pair, PairState, Planned,
    Preview, Provider,
};
use call::store::CalendarStore;
use call::time::Span;

pub struct TestWiring;

impl Wiring for TestWiring {
    fn endpoints(&self, _: &str, _: &ConnRow) -> Result<Endpoints, String> {
        let a = Access {
            url: "http://127.0.0.1:1/".into(),
            start: Default::default(),
            user: "u".into(),
            secret: Secret::new("x"),
        };
        Ok(Endpoints {
            ours: a.clone(),
            theirs: a,
        })
    }
    fn home(&self, person: &str) -> String {
        format!("/cal/{person}/")
    }
}

/// A shared handle on the scripted engine, so the harness can seed it.
struct Shared(Arc<Scripted>);

impl calg::engine::Engine for Shared {
    fn discover(
        &self,
        e: &Endpoints,
    ) -> impl std::future::Future<
        Output = Result<calg::engine::Discovered, calg::engine::EngineError>,
    > + Send {
        self.0.discover(e)
    }
    fn plan(
        &self,
        run: &calg::engine::Run,
    ) -> impl std::future::Future<
        Output = Result<Vec<calg::engine::PairPlan>, calg::engine::EngineError>,
    > + Send {
        self.0.plan(run)
    }
    fn execute(
        &self,
        run: &calg::engine::Run,
        gate: &dyn calg::engine::Gate,
    ) -> impl std::future::Future<Output = Result<calg::engine::Report, calg::engine::EngineError>> + Send
    {
        self.0.execute(run, gate)
    }
}

struct Harness {
    svc: Service<Shared, TestWiring>,
    engine: Arc<Scripted>,
    mem: Memory,
    rec: Record,
    _pg: pg::Pg,
}

fn sync<F: std::future::Future>(f: F) -> F::Output {
    tokio::task::block_in_place(|| tokio::runtime::Handle::current().block_on(f))
}

impl Gateway for Harness {
    async fn connections(&self, p: &PersonId) -> call::Result<Vec<Connection>> {
        Gateway::connections(&self.svc, p).await
    }
    async fn pairs(&self, p: &PersonId) -> call::Result<Vec<Pair>> {
        Gateway::pairs(&self.svc, p).await
    }
    async fn propose(
        &self,
        cx: &Context,
        p: &PersonId,
        pr: Provider,
        l: &str,
        c: Option<External>,
        cand: Vec<Candidate>,
    ) -> call::Result<Connection> {
        Gateway::propose(&self.svc, cx, p, pr, l, c, cand).await
    }
    async fn confirm(&self, cx: &Context, c: &ConnectionId) -> call::Result<Preview> {
        Gateway::confirm(&self.svc, cx, c).await
    }
    async fn execute(&self, cx: &Context, p: &PreviewId) -> call::Result<Vec<Activity>> {
        Gateway::execute(&self.svc, cx, p).await
    }
    async fn stop(&self, cx: &Context, c: &ConnectionId) -> call::Result<Connection> {
        Gateway::stop(&self.svc, cx, c).await
    }
    async fn stop_all(&self, cx: &Context, p: &PersonId) -> call::Result<Vec<Connection>> {
        Gateway::stop_all(&self.svc, cx, p).await
    }
    async fn resume(&self, cx: &Context, c: &ConnectionId) -> call::Result<Preview> {
        Gateway::resume(&self.svc, cx, c).await
    }
    async fn tick(&self, cx: &Context, p: &PairId, d: Direction) -> call::Result<Pair> {
        Gateway::tick(&self.svc, cx, p, d).await
    }
    async fn run(&self, cx: &Context, c: &ConnectionId) -> call::Result<Vec<Activity>> {
        Gateway::run(&self.svc, cx, c).await
    }
    async fn activity(
        &self,
        p: &PersonId,
        a: Option<&ActivityId>,
        l: usize,
    ) -> call::Result<Vec<Activity>> {
        Gateway::activity(&self.svc, p, a, l).await
    }
    async fn limit(&self, p: &PersonId) -> call::Result<Limit> {
        Gateway::limit(&self.svc, p).await
    }
    async fn set_limit(&self, cx: &Context, p: &PersonId, l: Limit) -> call::Result<()> {
        Gateway::set_limit(&self.svc, cx, p, l).await
    }
}

impl CalendarStore for Harness {
    async fn calendars(&self, owner: &PersonId) -> call::Result<Vec<Calendar>> {
        self.mem.calendars(owner).await
    }
    async fn create_calendar(
        &self,
        cx: &Context,
        owner: &PersonId,
        name: &str,
    ) -> call::Result<Calendar> {
        let c = self.mem.create_calendar(cx, owner, name).await?;
        // the same calendar, with the same id, in calg's record
        self.rec
            .add_our_calendar_as(
                c.id,
                owner,
                name,
                &format!("/cal/{}/{name}/", owner),
                "own",
                true,
            )
            .await?;
        Ok(c)
    }
    async fn event(&self, id: &CalendarEventId) -> call::Result<CalendarEvent> {
        self.mem.event(id).await
    }
    async fn events(&self, c: &CalendarId, w: Span) -> call::Result<Vec<CalendarEvent>> {
        self.mem.events(c, w).await
    }
    async fn create_event(
        &self,
        cx: &Context,
        c: &CalendarId,
        n: NewEvent,
    ) -> call::Result<CalendarEvent> {
        self.mem.create_event(cx, c, n).await
    }
    async fn update_event(&self, cx: &Context, e: CalendarEvent) -> call::Result<CalendarEvent> {
        self.mem.update_event(cx, e).await
    }
    async fn delete_event(&self, cx: &Context, id: &CalendarEventId) -> call::Result<()> {
        self.mem.delete_event(cx, id).await
    }
}

impl Seed for Harness {
    fn seed_member(&self, name: &str) -> PersonId {
        let p = self.mem.seed_member(name);
        sync(self.rec.person_as(&p, name)).expect("person");
        p
    }
    fn seed_meeting_type(&self, ty: TypeSeed) -> MeetingType {
        self.mem.seed_meeting_type(ty)
    }
    fn seed_plan(&self, connection: &ConnectionId, operations: Vec<Planned>) {
        self.engine.seed(connection, operations);
    }
    fn seed_declared(
        &self,
        connection: &ConnectionId,
        ours: CalendarId,
        theirs: External,
        direction: Direction,
        why: &str,
    ) -> Pair {
        sync(async {
            let conn = self.rec.connection(connection).await.expect("connection");
            let state = match (direction, conn.state) {
                (Direction::Off, _) => PairState::Off,
                (_, call::slots::g::ConnectionState::Proposed) => PairState::Proposed,
                (_, call::slots::g::ConnectionState::Live) => PairState::Live,
                (_, call::slots::g::ConnectionState::Stopped) => PairState::Stopped,
            };
            self.rec
                .insert_pair(
                    &conn.person,
                    connection,
                    &NewPair {
                        ours,
                        theirs: theirs.clone(),
                        theirs_name: theirs.value.clone(),
                        direction,
                        origin: Origin::Declared,
                        state,
                        why: Some(why.to_owned()),
                    },
                )
                .await
                .expect("declared pair")
                .contract()
        })
    }
    fn emitted(&self) -> Vec<Envelope> {
        let mut v = self.mem.emitted();
        v.extend(self.svc.emitted());
        v
    }
    fn advance_to(&self, now: Instant) -> Vec<Envelope> {
        self.mem.advance_to(now).expect("advance")
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_gateway_contract_holds() {
    let pg = pg::Pg::start();
    let rec = pg.record("gateway").await;
    let engine = Arc::new(Scripted::default());
    let svc = Service::new(
        rec.clone(),
        Shared(engine.clone()),
        TestWiring,
        Settings {
            timers: false,
            ..Settings::default()
        },
    );
    let h = Harness {
        svc,
        engine,
        mem: Memory::new(),
        rec,
        _pg: pg,
    };
    contract::gateway(&h).await;
}

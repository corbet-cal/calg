//! The service: what the contract's gateway slot and the page's API both stand on. It owns the rules that are
//! not the record's and not the engine's: previews and their equality (M3), the stop (D9), the removal limit
//! (M3b), one run at a time per connection and the timer behind it (D8), the traffic rows (S6).
//!
//! Every state change is safe to repeat by state: stopping a stopped connection, ticking a pair to the state it
//! already has, answer the same as the first time.

use std::{
    collections::{HashMap, HashSet},
    future::Future,
    panic::AssertUnwindSafe,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, SystemTime},
};

use futures_util::FutureExt;

use cal::change::Change;
use cal::convention::agent::{Context, Refusal};
use cal::convention::envelope::Envelope;
use cal::convention::envelope::{Actor, Cause};
use cal::convention::external::External;
use cal::id::{ActivityId, CalendarId, ConnectionId, PairId, PersonId, PreviewId, RunId};
use cal::slots::g::{
    Activity, Candidate, Connection, ConnectionState, Direction, Flow, Op, Origin, PairState,
    Planned, Preview, Provider,
};
use serde::{Serialize, de::DeserializeOwned};
use tokio::sync::{Notify, broadcast, watch};

use crate::activity::{ActRow, Counts, Kind, NewAct};
use crate::decl::ExternalDecl;
use crate::declare::{self, Reconciled};
use crate::engine::{
    Block, Decision, Endpoints, Engine, EngineError, Fault, Gate, Outcome, PairPlan, PairReport,
    PairRun, Run, Winner,
};
use crate::push::{self, PushConfig, PushSource};
use crate::record::{ConnRow, NewConnection, NewPair, PairRow, PreviewRow, Record};
use crate::view::{
    CalView, ConnView, HeldEventView, HoldRule, MeView, PairView, PreviewView, pair_preview,
};

/// A refusal, with the short name the API shows as the problem type and, for a changed plan, the new preview.
#[derive(Debug, Clone)]
pub struct SvcError {
    pub refusal: Refusal,
    pub kind: &'static str,
    pub preview: Option<Box<PreviewView>>,
}

impl From<Refusal> for SvcError {
    fn from(refusal: Refusal) -> Self {
        let kind = match refusal.code {
            cal::convention::agent::Code::NotAllowed => "not-allowed",
            cal::convention::agent::Code::NeedsApproval => "needs-approval",
            cal::convention::agent::Code::Invalid => "invalid",
            cal::convention::agent::Code::NotFound => "not-found",
            cal::convention::agent::Code::Conflict => "conflict",
            cal::convention::agent::Code::Unavailable => "unavailable",
        };
        SvcError {
            refusal,
            kind,
            preview: None,
        }
    }
}

impl SvcError {
    fn named(refusal: Refusal, kind: &'static str) -> SvcError {
        SvcError {
            refusal,
            kind,
            preview: None,
        }
    }
}

type Out<T> = Result<T, SvcError>;

/// Why the endpoints of a connection cannot be made.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EndpointError {
    /// The person's sign-in with the identity provider is gone: only they can fix it, by signing in again.
    SignIn(String),
    Other(String),
}

impl From<String> for EndpointError {
    fn from(s: String) -> Self {
        EndpointError::Other(s)
    }
}

impl From<&str> for EndpointError {
    fn from(s: &str) -> Self {
        EndpointError::Other(s.to_owned())
    }
}

/// Where the endpoints of a connection come from (the credential is read here and nowhere else).
pub trait Wiring: Send + Sync + 'static {
    fn endpoints(
        &self,
        person: &str,
        conn: &ConnRow,
    ) -> impl Future<Output = Result<Endpoints, EndpointError>> + Send;
    /// Why the person has to sign in again (their own sign-in with the identity provider is what reaches our
    /// server), or `None`.
    fn signin(&self, _person: &PersonId) -> impl Future<Output = Option<String>> + Send {
        async { None }
    }
    /// Where the person's JMAP session on our server is and how they log in to it, when our server can tell
    /// calg about changes (an event stream). `None`: the timer is the only trigger.
    fn push_source(&self, _person: &PersonId) -> Option<PushSource> {
        None
    }
    /// The absolute path of the person's calendar home on our server.
    fn home(&self, person: &str) -> String;
    /// The declaration's entry for a connection, when it is declared.
    fn declared(&self, _person: &str, _conn: &ConnRow) -> Option<ExternalDecl> {
        None
    }
}

/// A wiring without servers, for tests that run on the scripted engine.
pub struct NoServers;

impl Wiring for NoServers {
    async fn endpoints(&self, _: &str, _: &ConnRow) -> Result<Endpoints, EndpointError> {
        use crate::engine::{Access, Secret};
        let a = Access {
            url: "http://127.0.0.1:1/".into(),
            start: Default::default(),
            user: "nobody".into(),
            secret: Secret::new("none"),
            bearer: None,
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

#[derive(Clone, Debug)]
pub struct Settings {
    /// The timer of a live connection (D8).
    pub interval: Duration,
    /// How long a preview may wait for the click.
    pub preview_ttl: Duration,
    /// More operations than this in one pair of one run are one summary row with counts (S6).
    pub summary_over: usize,
    /// Start the timer tasks (the contract harness and the unit tests run without).
    pub timers: bool,
    /// Discover the calendars of a connection again every this many runs.
    pub rediscover_every: u32,
    /// Hold one event stream per person to our server and kick their live connections when a calendar changes
    /// (the timer stays the safety net). Off: the timer alone.
    pub ours_push: bool,
    /// How that stream is kept.
    pub push: PushConfig,
}

impl Default for Settings {
    fn default() -> Self {
        Settings {
            interval: Duration::from_secs(300),
            preview_ttl: Duration::from_secs(3600),
            summary_over: 25,
            timers: true,
            rediscover_every: 12,
            ours_push: true,
            push: PushConfig::default(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Intent {
    Confirm,
    Resume,
    Review,
}

impl Intent {
    fn word(self) -> &'static str {
        match self {
            Intent::Confirm => "confirm",
            Intent::Resume => "resume",
            Intent::Review => "review",
        }
    }
}

#[derive(Clone)]
struct Prev {
    id: PreviewId,
    person: PersonId,
    connection: ConnectionId,
    intent: Intent,
    first_run: bool,
    expires_at: SystemTime,
    plans: Vec<PairPlan>,
}

impl Prev {
    /// The record's row of this preview.
    fn row(&self) -> Out<PreviewRow> {
        Ok(PreviewRow {
            id: self.id,
            person: self.person,
            connection: self.connection,
            intent: self.intent.word().into(),
            first_run: self.first_run,
            expires_at: self.expires_at,
            plans: serde_json::to_string(&self.plans)
                .map_err(|e| Refusal::unavailable(format!("a preview cannot be kept: {e}")))?,
        })
    }

    fn from_row(r: PreviewRow) -> Out<Prev> {
        let intent = match r.intent.as_str() {
            "confirm" => Intent::Confirm,
            "resume" => Intent::Resume,
            "review" => Intent::Review,
            other => {
                return Err(Refusal::unavailable(format!(
                    "the record holds a preview of kind {other:?}"
                ))
                .into());
            }
        };
        Ok(Prev {
            id: r.id,
            person: r.person,
            connection: r.connection,
            intent,
            first_run: r.first_run,
            expires_at: r.expires_at,
            plans: serde_json::from_str(&r.plans)
                .map_err(|e| Refusal::unavailable(format!("a kept preview is unreadable: {e}")))?,
        })
    }
}

/// Per connection: one run at a time, and the flag of the run in flight (D9).
struct Ctl {
    run: tokio::sync::Mutex<()>,
    current: Mutex<Option<Arc<AtomicBool>>>,
    writing: Mutex<Option<Arc<Writing>>>,
    tick_lock: tokio::sync::Mutex<()>,
    tick_gen: Mutex<HashMap<PairId, u64>>,
    kick: Notify,
    task: AtomicBool,
}

impl Ctl {
    fn tick_gen(&self, pair: &PairId) -> u64 {
        self.tick_gen
            .lock()
            .expect("lock")
            .get(pair)
            .copied()
            .unwrap_or(0)
    }
    fn bump_tick(&self, pair: &PairId) {
        let mut g = self.tick_gen.lock().expect("lock");
        *g.entry(*pair).or_insert(0) += 1;
    }
}

struct Inner<E, W> {
    rec: Record,
    engine: E,
    wiring: W,
    settings: Settings,
    ctls: Mutex<HashMap<ConnectionId, Arc<Ctl>>>,
    /// One event stream per person (the stop signal of its task).
    pushes: Mutex<HashMap<PersonId, watch::Sender<bool>>>,
    hub: broadcast::Sender<ActRow>,
    envelopes: Mutex<Vec<Envelope>>,
    shutdown: AtomicBool,
}

pub struct Service<E, W> {
    inner: Arc<Inner<E, W>>,
}

impl<E, W> Clone for Service<E, W> {
    fn clone(&self) -> Self {
        Service {
            inner: self.inner.clone(),
        }
    }
}

/// What one run left behind.
#[derive(Debug, Default)]
pub struct RunResult {
    /// The rows of the run (items, in order; no hidden row).
    pub rows: Vec<ActRow>,
    /// How long the timer waits before the next run (the server asked for less traffic).
    pub backoff: Option<Duration>,
    /// Set when the run itself failed.
    pub error: Option<String>,
    /// The wait is what the server asked for (429 or 5xx), not a choice of ours.
    pub asked_to_wait: bool,
}

enum Mode {
    /// The timer, a tick, `run`: live pairs only, the removal limit applies.
    Scheduled,
    /// A preview the person read: its pairs only, the limit does not apply (they approved), the plan must be equal.
    Approved(Prev, Winner),
}

/// The percent half of the removal limit applies to a calendar that holds at least this many events: one removal
/// in a calendar of five is not a mass removal.
pub use crate::engine::PERCENT_FROM;

/// The run that is writing now, as an un-tick sees it.
struct Writing {
    flag: Arc<AtomicBool>,
    /// The pair whose batch was let through last, and the pairs un-ticked since the run began.
    pairs: Mutex<(Option<PairId>, HashSet<PairId>)>,
}

impl Writing {
    /// `true` when the run was ended for it.
    fn untick(&self, pair: &PairId) -> bool {
        let mut pairs = self.pairs.lock().expect("lock");
        pairs.1.insert(*pair);
        let end = pairs.0 == Some(*pair);
        if end {
            self.flag.store(true, Ordering::SeqCst);
        }
        end
    }
}

struct RunGate {
    writing: Arc<Writing>,
    /// Pairs ticked again after being off.
    recheck: HashSet<PairId>,
    limit: (u32, u32),
    approved: Option<HashMap<PairId, PairPlan>>,
}

/// Why a calendar cannot run even when the person says yes; the other blocks are lifted by that yes.
fn cannot_run(block: &Block) -> Option<&str> {
    match block {
        Block::Incomplete(why) | Block::Gone(why) | Block::Stopped(why) | Block::Failed(why) => {
            Some(why)
        }
        Block::Emptied(_) | Block::BaseMissing => None,
    }
}

/// Whether two optional blocks have the same kind, ignoring wording differences such as 500 vs 503.
fn same_block(a: Option<&Block>, b: Option<&Block>) -> bool {
    match (a, b) {
        (None, None) => true,
        (Some(a), Some(b)) => std::mem::discriminant(a) == std::mem::discriminant(b),
        _ => false,
    }
}

fn shape(p: &PairPlan) -> Vec<(String, Flow, Op)> {
    // a conflict is the same conflict whichever side is to win it
    let mut v: Vec<_> = p
        .ops
        .iter()
        .map(|o| {
            let flow = if o.op == Op::Conflict {
                Flow::Out
            } else {
                o.flow
            };
            (o.uid.clone(), flow, o.op)
        })
        .collect();
    v.sort_by(|a, b| (&a.0, a.2 as u8, a.1 as u8).cmp(&(&b.0, b.2 as u8, b.1 as u8)));
    v
}

impl Gate for RunGate {
    fn stopped(&self) -> bool {
        self.writing.flag.load(Ordering::SeqCst)
    }
    fn stop_flag(&self) -> Arc<AtomicBool> {
        self.writing.flag.clone()
    }
    fn finish(&self, pair: Option<PairId>) {
        let mut pairs = self.writing.pairs.lock().expect("lock");
        if pairs.0 == pair {
            pairs.0 = None;
        }
    }
    fn defers_marks(&self) -> bool {
        true
    }
    fn decide(&self, plan: &PairPlan) -> Decision {
        {
            let pairs = self.writing.pairs.lock().expect("lock");
            if plan.pair.is_some_and(|p| pairs.1.contains(&p)) {
                // never shown: a pair that is off does not become paused
                return Decision::Hold("It was un-ticked.".into());
            }
        }
        let approve = |self_: &Self| -> Option<Decision> {
            if let Some(prev) = &self_.approved {
                let same = plan
                    .pair
                    .and_then(|p| prev.get(&p))
                    .is_some_and(|before| shape(before) == shape(plan));
                return Some(if same {
                    Decision::Execute
                } else {
                    Decision::Hold("Something changed since you looked at the preview, so it waits for you to look again.".into())
                });
            }
            None
        };
        let decision = match approve(self) {
            Some(d) => d,
            None => {
                let removals = |flow: Flow| {
                    plan.ops
                        .iter()
                        .filter(|o| o.op == Op::Remove && o.flow == flow)
                        .count() as u32
                };
                // both directions: what a run takes away at the outside account is as final as what it takes away here
                let sides = [
                    (removals(Flow::In), plan.our_items, "on our server"),
                    (
                        removals(Flow::Out),
                        plan.their_items,
                        "in the outside account",
                    ),
                ];
                let all = sides[0].0 + sides[1].0;
                if all > 0 && plan.pair.is_some_and(|p| self.recheck.contains(&p)) {
                    return Decision::Hold(format!(
                        "This calendar was ticked again and would now remove events ({all}), so it waits for you to look."
                    ));
                }
                let (max, percent) = self.limit;
                for (removals, size, place) in sides {
                    if removals > max {
                        return Decision::Hold(format!(
                            "This would remove {removals} events {place}, more than your limit of {max}, so it waits for you to look."
                        ));
                    }
                    if crate::engine::needs_count(removals, self.limit) {
                        let Some(size) = size else {
                            return Decision::Fail(format!(
                                "Could not count the events {place} to check your removal limit; will try again."
                            ));
                        };
                        // the percent half applies to a calendar that is big enough for a percent to mean something
                        if size >= PERCENT_FROM
                            && u64::from(removals) * 100 > size as u64 * u64::from(percent)
                        {
                            return Decision::Hold(format!(
                                "This would remove {removals} of {size} events {place}, more than your limit of {percent} %, so it waits for you to look."
                            ));
                        }
                    }
                }
                Decision::Execute
            }
        };
        if decision == Decision::Execute {
            let mut pairs = self.writing.pairs.lock().expect("lock");
            if plan.pair.is_some_and(|p| pairs.1.contains(&p)) {
                return Decision::Hold("It was un-ticked.".into());
            }
            pairs.0 = plan.pair;
        }
        decision
    }
}

fn who(cx: &Context) -> String {
    cx.actor.text()
}

fn rule_cx(rule: &str) -> Context {
    let cause = External::new("timer", "tick", rule).expect("external");
    Context {
        actor: Actor::rule(rule),
        cause: Cause::Outside(cause),
        run: None,
        key: cal::convention::agent::IdempotencyKey::new(
            &RunId::mint().map(|r| r.to_string()).unwrap_or_default(),
        )
        .expect("key"),
    }
}

impl<E: Engine, W: Wiring> Service<E, W> {
    pub fn new(rec: Record, engine: E, wiring: W, settings: Settings) -> Self {
        let (hub, _) = broadcast::channel(2048);
        Service {
            inner: Arc::new(Inner {
                rec,
                engine,
                wiring,
                settings,
                ctls: Mutex::new(HashMap::new()),
                pushes: Mutex::new(HashMap::new()),
                hub,
                envelopes: Mutex::new(Vec::new()),
                shutdown: AtomicBool::new(false),
            }),
        }
    }

    pub fn record(&self) -> &Record {
        &self.inner.rec
    }

    pub fn engine(&self) -> &E {
        &self.inner.engine
    }

    pub fn wiring(&self) -> &W {
        &self.inner.wiring
    }

    /// Rows as they are written or rewritten, for the stream.
    pub fn subscribe(&self) -> broadcast::Receiver<ActRow> {
        self.inner.hub.subscribe()
    }

    /// Every envelope emitted so far, oldest first.
    pub fn emitted(&self) -> Vec<Envelope> {
        self.inner.envelopes.lock().expect("lock").clone()
    }

    fn ctl(&self, id: &ConnectionId) -> Arc<Ctl> {
        self.inner
            .ctls
            .lock()
            .expect("lock")
            .entry(*id)
            .or_insert_with(|| {
                Arc::new(Ctl {
                    run: tokio::sync::Mutex::new(()),
                    current: Mutex::new(None),
                    writing: Mutex::new(None),
                    tick_lock: tokio::sync::Mutex::new(()),
                    tick_gen: Mutex::new(HashMap::new()),
                    kick: Notify::new(),
                    task: AtomicBool::new(false),
                })
            })
            .clone()
    }

    fn emit(&self, cx: &Context, change: Change) {
        let now = crate::activity::instant(SystemTime::now());
        if let Ok(e) = change.envelope(cx, now, Some("calg")) {
            let mut v = self.inner.envelopes.lock().expect("lock");
            if v.len() >= 1000 {
                v.remove(0);
            }
            v.push(e);
        }
    }

    /// A repeated key acts once; the same key with other input is a conflict.
    async fn once<T, F, Fut>(&self, op: &str, cx: &Context, input: &impl Serialize, f: F) -> Out<T>
    where
        T: Serialize + DeserializeOwned,
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Out<T>>,
    {
        let rec = &self.inner.rec;
        if let Some(v) = rec.replay(op, cx.key.as_str(), input).await? {
            return Ok(v);
        }
        let out = f().await?;
        rec.remember(op, cx.key.as_str(), input, &out).await?;
        Ok(out)
    }

    async fn publish(&self, rows: &[ActRow]) {
        for r in rows {
            let _ = self.inner.hub.send(r.clone());
        }
    }

    async fn note(&self, person: &PersonId, new: NewAct) -> Out<ActRow> {
        let row = self.inner.rec.add_activity(person, &new).await?;
        let _ = self.inner.hub.send(row.clone());
        Ok(row)
    }

    async fn owned(&self, scope: Option<&PersonId>, conn: &ConnectionId) -> Out<ConnRow> {
        let c = self.inner.rec.connection(conn).await?;
        match scope {
            Some(p) if *p != c.person => Err(Refusal::not_found(format!("account {conn}")).into()),
            _ => Ok(c),
        }
    }

    // ---- reading ------------------------------------------------------------------------------

    pub async fn me(&self, person: &PersonId) -> Out<MeView> {
        let rec = &self.inner.rec;
        let name = rec.person_name(person).await?.unwrap_or_default();
        let conns = rec.connections(person).await?;
        let mut calendars: Vec<CalView> = rec
            .our_calendars(person)
            .await?
            .iter()
            .map(CalView::of)
            .collect();
        let mut theirs_ids: HashMap<(ConnectionId, String), CalendarId> = HashMap::new();
        for c in &conns {
            for t in rec.theirs_calendars(&c.id).await? {
                theirs_ids.insert((c.id, crate::vengine::norm_href(&t.url)), t.id);
                calendars.push(CalView::of(&t));
            }
        }
        let by_conn: HashMap<_, _> = conns.iter().map(|c| (c.id, c.last_run_at)).collect();
        let mut held_by_pair: HashMap<PairId, Vec<HeldEventView>> = HashMap::new();
        for row in rec.open_held_events(person).await? {
            if let Some(pid) = row.pair {
                held_by_pair.entry(pid).or_default().push(HeldEventView {
                    uid: row.uid,
                    title: row.title,
                    reason: row.detail,
                });
            }
        }
        let pairs = rec
            .pairs(person)
            .await?
            .iter()
            .map(|p| {
                let theirs = theirs_ids
                    .get(&(p.connection, crate::vengine::norm_href(&p.theirs.value)))
                    .copied();
                let last = (p.state == PairState::Live)
                    .then(|| by_conn.get(&p.connection).copied().flatten())
                    .flatten();
                let held_events = held_by_pair.remove(&p.id).unwrap_or_default();
                PairView::of(p, theirs, last, held_events)
            })
            .collect();
        let (max_removals, max_percent) = rec.limit(person).await?;
        let signin = self.inner.wiring.signin(person).await;
        Ok(MeView {
            person: name,
            signin,
            connections: conns.iter().map(ConnView::of).collect(),
            calendars,
            pairs,
            hold_rule: HoldRule {
                max_removals,
                max_percent,
            },
        })
    }

    pub async fn connections(&self, person: &PersonId) -> Out<Vec<ConnRow>> {
        Ok(self.inner.rec.connections(person).await?)
    }

    // ---- propose ------------------------------------------------------------------------------

    pub async fn propose(
        &self,
        cx: &Context,
        person: &PersonId,
        provider: Provider,
        login: &str,
        credential: Option<External>,
        candidates: Vec<Candidate>,
    ) -> Out<Connection> {
        let input = (person, provider, login, &credential, &candidates);
        self.once("propose", cx, &input, || async {
            let mut pairs = Vec::new();
            for c in &candidates {
                c.theirs.check()?;
                pairs.push(NewPair {
                    ours: c.ours,
                    theirs: c.theirs.clone(),
                    theirs_name: c.theirs.value.clone(),
                    direction: Direction::Both,
                    origin: Origin::Proposed,
                    state: PairState::Proposed,
                    why: None,
                });
            }
            let row = self
                .inner
                .rec
                .insert_connection(&NewConnection {
                    person,
                    provider,
                    login,
                    credential: credential.as_ref(),
                    url: None,
                    key: None,
                    state_by: &who(cx),
                    pairs: &pairs,
                })
                .await?;
            Ok(row.contract())
        })
        .await
    }

    // ---- previews -----------------------------------------------------------------------------

    async fn endpoints_of(&self, conn: &ConnRow) -> Out<Endpoints> {
        let name = self
            .inner
            .rec
            .person_name(&conn.person)
            .await?
            .unwrap_or_default();
        match self.inner.wiring.endpoints(&name, conn).await {
            Ok(e) => Ok(e),
            Err(EndpointError::SignIn(why)) => Err(SvcError::named(
                Refusal::unavailable(format!("sign in again: {why}")),
                "signin",
            )),
            Err(EndpointError::Other(e)) => {
                Err(Refusal::unavailable(format!("the account cannot be reached: {e}")).into())
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn run_of(
        &self,
        conn: &ConnRow,
        endpoints: Endpoints,
        pairs: &[PairRow],
        winner: Winner,
        expect_base: bool,
        allow_empty: bool,
        limit: Option<(u32, u32)>,
    ) -> Run {
        Run {
            connection: conn.id,
            endpoints,
            pairs: pairs
                .iter()
                .map(|p| PairRun {
                    pair: p.id,
                    ours_href: p.ours_url.clone(),
                    ours_name: p.ours_name.clone(),
                    theirs_href: p.theirs.value.clone(),
                    expect_base: expect_base && p.has_base,
                })
                .collect(),
            winner,
            allow_empty,
            limit,
        }
    }

    fn engine_refusal(e: EngineError) -> SvcError {
        SvcError::named(
            Refusal::unavailable(format!("the calendars could not be read: {}", e.message)),
            "unavailable",
        )
    }

    /// What a preview of this connection covers.
    async fn selection(
        &self,
        conn: &ConnRow,
        intent: Intent,
        only: Option<&PairId>,
    ) -> Out<Vec<PairRow>> {
        let all = self.inner.rec.pairs_of(&conn.id).await?;
        let sel: Vec<PairRow> = match (intent, conn.state) {
            (Intent::Confirm, ConnectionState::Proposed) => all
                .into_iter()
                .filter(|p| p.state == PairState::Proposed && p.direction == Direction::Both)
                .collect(),
            (Intent::Confirm, _) => {
                return Err(Refusal::conflict(
                    "This account is already switched on or stopped; it is not waiting for you.",
                )
                .into());
            }
            (Intent::Resume, ConnectionState::Stopped) => all
                .into_iter()
                .filter(|p| {
                    p.direction == Direction::Both
                        && matches!(
                            p.state,
                            PairState::Stopped | PairState::Proposed | PairState::Held
                        )
                })
                .collect(),
            (Intent::Resume, ConnectionState::Live) => {
                if let Some(id) = only {
                    let p = all
                        .into_iter()
                        .find(|p| p.id == *id)
                        .ok_or_else(|| Refusal::not_found(format!("calendar setup {id}")))?;
                    if p.direction != Direction::Both || p.state != PairState::Stopped {
                        return Err(Refusal::conflict(
                            "Only a stopped calendar can be switched on again here.",
                        )
                        .into());
                    }
                    vec![p]
                } else {
                    // a live connection has pairs that wait: held, stopped (a lost status file) or ticked since
                    let waiting: Vec<_> = all
                        .into_iter()
                        .filter(|p| {
                            p.direction == Direction::Both
                                && matches!(
                                    p.state,
                                    PairState::Held | PairState::Stopped | PairState::Proposed
                                )
                        })
                        .collect();
                    if waiting.is_empty() {
                        return Err(Refusal::conflict(
                            "Nothing is waiting: this account is on and none of its calendars is paused or stopped.",
                        )
                        .into());
                    }
                    waiting
                }
            }
            (Intent::Resume, ConnectionState::Proposed) => {
                return Err(Refusal::conflict(
                    "This account has not been switched on yet: press Check and switch on.",
                )
                .into());
            }
            (Intent::Review, _) => {
                let id = only.ok_or_else(|| Refusal::invalid("Say which calendar to look at."))?;
                let p = all
                    .into_iter()
                    .find(|p| p.id == *id)
                    .ok_or_else(|| Refusal::not_found(format!("calendar setup {id}")))?;
                if p.state != PairState::Held || p.direction != Direction::Both {
                    return Err(
                        Refusal::conflict("Only a paused calendar can be looked at.").into(),
                    );
                }
                vec![p]
            }
        };
        Ok(sel)
    }

    async fn make_preview(
        &self,
        scope: Option<&PersonId>,
        connection: &ConnectionId,
        intent: Intent,
        only: Option<&PairId>,
    ) -> Out<(Prev, Vec<PairRow>)> {
        let conn = self.owned(scope, connection).await?;
        let pairs = self.selection(&conn, intent, only).await?;
        let endpoints = self.endpoints_of(&conn).await?;
        let run = self.run_of(&conn, endpoints, &pairs, Winner::Ours, true, true, None);
        let plans = if pairs.is_empty() {
            Vec::new()
        } else {
            self.inner
                .engine
                .plan(&run)
                .await
                .map_err(Self::engine_refusal)?
        };
        let first_run = (conn.last_run_at.is_none() && !pairs.iter().any(|p| p.has_base))
            || plans
                .iter()
                .any(|p| p.ops.iter().any(|o| o.op == Op::Conflict));
        let ttl = self.inner.settings.preview_ttl;
        let prev = Prev {
            id: PreviewId::mint()?,
            person: conn.person,
            connection: conn.id,
            intent,
            first_run,
            expires_at: SystemTime::now() + ttl,
            plans,
        };
        // one open preview of a kind per connection: a new one replaces the old
        self.inner.rec.preview_put(&prev.row()?).await?;
        // a Stop sets the state and then voids the previews: one stored after that is found out here
        if self.inner.rec.connection(&conn.id).await?.state != conn.state {
            self.inner.rec.preview_delete(&prev.id).await?;
            return Err(Self::changed_since_preview());
        }
        Ok((prev, pairs))
    }

    fn changed_since_preview() -> SvcError {
        Refusal::conflict(
            "This account has changed since the preview was made; please start again.",
        )
        .into()
    }

    fn view(prev: &Prev, pairs: &[PairRow]) -> PreviewView {
        let mut out = Vec::new();
        for p in pairs {
            let plan = prev.plans.iter().find(|x| x.pair == Some(p.id));
            let ops = plan.map(|x| x.ops.as_slice()).unwrap_or(&[]);
            let blocked_kind = plan.and_then(|x| x.blocked.as_ref());
            let blocked = blocked_kind.and_then(cannot_run).is_some();
            let stopped = p.state == PairState::Stopped
                || matches!(
                    blocked_kind,
                    Some(Block::Gone(_) | Block::Stopped(_) | Block::BaseMissing)
                );
            let held = p
                .reason
                .clone()
                .filter(|_| matches!(p.state, PairState::Held | PairState::Stopped))
                .or_else(|| match blocked_kind.cloned() {
                    Some(Block::Emptied(m))
                    | Some(Block::Gone(m))
                    | Some(Block::Stopped(m))
                    | Some(Block::Incomplete(m))
                    | Some(Block::Failed(m)) => Some(m),
                    Some(Block::BaseMissing) => {
                        Some("the record of what was already copied is missing".into())
                    }
                    None => None,
                });
            out.push(pair_preview(p, ops, held, blocked, stopped));
        }
        PreviewView {
            id: prev.id,
            connection: prev.connection,
            intent: prev.intent.word().into(),
            first_run: prev.first_run,
            expires_at: crate::activity::rfc3339(prev.expires_at),
            pairs: out,
        }
    }

    fn flat(prev: &Prev) -> Preview {
        Preview {
            id: prev.id,
            connection: prev.connection,
            operations: prev.plans.iter().flat_map(|p| p.ops.clone()).collect(),
        }
    }

    pub async fn confirm_view(
        &self,
        scope: Option<&PersonId>,
        connection: &ConnectionId,
        intent: Intent,
        only: Option<&PairId>,
    ) -> Out<PreviewView> {
        let (prev, pairs) = self.make_preview(scope, connection, intent, only).await?;
        Ok(Self::view(&prev, &pairs))
    }

    pub async fn confirm(&self, cx: &Context, connection: &ConnectionId) -> Out<Preview> {
        self.once("confirm", cx, connection, || async {
            let (prev, _) = self
                .make_preview(None, connection, Intent::Confirm, None)
                .await?;
            Ok(Self::flat(&prev))
        })
        .await
    }

    pub async fn resume(&self, cx: &Context, connection: &ConnectionId) -> Out<Preview> {
        self.once("resume", cx, connection, || async {
            let (prev, _) = self
                .make_preview(None, connection, Intent::Resume, None)
                .await?;
            Ok(Self::flat(&prev))
        })
        .await
    }

    // ---- execute a preview --------------------------------------------------------------------

    /// Does what the preview shows, when a fresh plan equals it; otherwise answers with the new preview.
    pub async fn execute_preview(
        &self,
        cx: &Context,
        scope: Option<&PersonId>,
        preview: &PreviewId,
        winner: Option<Winner>,
    ) -> Out<(ConnRow, RunResult)> {
        // an expired preview is gone from the record: it is simply not found
        let prev = match self.inner.rec.preview_get(preview).await? {
            Some(row) => Prev::from_row(row)?,
            None => return Err(Refusal::not_found(format!("preview {preview}")).into()),
        };
        if let Some(p) = scope
            && *p != prev.person
        {
            return Err(Refusal::not_found(format!("preview {preview}")).into());
        }
        if prev.first_run && winner.is_none() {
            let is_first = prev.intent == Intent::Confirm
                || self
                    .inner
                    .rec
                    .connection(&prev.connection)
                    .await
                    .ok()
                    .is_some_and(|c| c.last_run_at.is_none());
            let msg = if is_first {
                "This is the first time: say which side is kept when the same event differs (ours or theirs)."
            } else {
                "Changed on both sides: say which version should be kept (ours or theirs)."
            };
            return Err(Refusal::invalid(msg).into());
        }
        let winner = winner.unwrap_or(Winner::Ours);
        let ctl = self.ctl(&prev.connection);
        let _turn = ctl.run.lock().await;
        // registered before the last look at the preview: a Stop after that look sets this flag
        let flag = Arc::new(AtomicBool::new(false));
        *ctl.current.lock().expect("lock") = Some(flag.clone());
        // a stop while this waited voided the preview
        if self.inner.rec.preview_get(preview).await?.is_none() {
            return Err(Refusal::not_found(format!("preview {preview}")).into());
        }
        let conn = self.inner.rec.connection(&prev.connection).await?;
        // the connection must still be in the state the preview was made for
        let fits = match prev.intent {
            Intent::Confirm => conn.state == ConnectionState::Proposed,
            Intent::Resume => {
                matches!(conn.state, ConnectionState::Stopped | ConnectionState::Live)
            }
            Intent::Review => conn.state == ConnectionState::Live,
        };
        if !fits {
            self.inner.rec.preview_delete(preview).await?;
            return Err(Self::changed_since_preview());
        }
        let ids: Vec<PairId> = prev.plans.iter().filter_map(|p| p.pair).collect();
        let all = self.inner.rec.pairs_of(&conn.id).await?;
        let pairs: Vec<PairRow> = all.into_iter().filter(|p| ids.contains(&p.id)).collect();
        let endpoints = self.endpoints_of(&conn).await?;

        // a fresh plan must equal the previewed one (nothing is written before this)
        let fresh_run = self.run_of(&conn, endpoints.clone(), &pairs, winner, false, true, None);
        let fresh = if pairs.is_empty() {
            Vec::new()
        } else {
            self.inner
                .engine
                .plan(&fresh_run)
                .await
                .map_err(Self::engine_refusal)?
        };
        let same = prev.plans.len() == fresh.len()
            && prev.plans.iter().all(|a| {
                fresh.iter().find(|b| b.pair == a.pair).is_some_and(|b| {
                    shape(a) == shape(b) && same_block(a.blocked.as_ref(), b.blocked.as_ref())
                })
            });
        if !same {
            self.inner.rec.preview_delete(preview).await?;
            drop(_turn);
            let only = ids.first().filter(|_| {
                prev.intent == Intent::Review
                    || (prev.intent == Intent::Resume
                        && conn.state == ConnectionState::Live
                        && ids.len() == 1)
            });
            let (np, np_pairs) = self
                .make_preview(scope, &prev.connection, prev.intent, only)
                .await?;
            let mut e = SvcError::named(
                Refusal::conflict(
                    "Something changed since the preview was made; please read the new one.",
                ),
                "preview-changed",
            );
            e.preview = Some(Box::new(Self::view(&np, &np_pairs)));
            return Err(e);
        }
        // A calendar that cannot be read now is left out and stays off, with its reason: it must not keep the
        // healthy ones of the same account from being switched on. Only when nothing is left is it refused.
        let left_out: Vec<(PairId, String)> = fresh
            .iter()
            .filter_map(|plan| Some((plan.pair?, cannot_run(plan.blocked.as_ref()?)?.to_owned())))
            .collect();
        let ids: Vec<PairId> = ids
            .into_iter()
            .filter(|id| !left_out.iter().any(|(out, _)| out == id))
            .collect();
        if ids.is_empty()
            && let Some((_, why)) = left_out.first()
        {
            return Err(Refusal::conflict(why.clone()).into());
        }

        // the person said yes: the states follow, then the run. Planning took a while, so a Stop may have
        // come: it is looked for before and after, and one transaction decides under the connection row lock.
        if flag.load(Ordering::SeqCst) {
            self.inner.rec.preview_delete(preview).await?;
            return Err(Self::changed_since_preview());
        }
        let by = who(cx);
        let Some((conn_went_live, pairs_went_live)) = self
            .inner
            .rec
            .activate_preview(preview, &conn.id, conn.state, &ids, &by)
            .await?
        else {
            return Err(Self::changed_since_preview());
        };
        if flag.load(Ordering::SeqCst) {
            // Stop won right after activation: stop again before emitting "is live"
            if self.inner.rec.stop_connection(&conn.id, &by).await? {
                self.note(
                    &conn.person,
                    NewAct::state(conn.id, None, format!("{} is stopped", conn.login)),
                )
                .await?;
            }
            return Err(Self::changed_since_preview());
        }
        if conn_went_live {
            self.note(
                &conn.person,
                NewAct::state(conn.id, None, format!("{} is live", conn.login)),
            )
            .await?;
        }
        for pair_id in pairs_went_live {
            if let Some(p) = pairs.iter().find(|p| p.id == pair_id) {
                self.note(
                    &conn.person,
                    NewAct::state(conn.id, Some(p.id), format!("{} is live", p.ours_name)),
                )
                .await?;
            }
        }
        for (id, why) in &left_out {
            if let Some(p) = pairs.iter().find(|p| p.id == *id)
                && self
                    .inner
                    .rec
                    .set_pair_state_if_on(id, p.state, PairState::Stopped, Some(why))
                    .await?
            {
                self.note(
                    &conn.person,
                    NewAct::state(
                        conn.id,
                        Some(p.id),
                        format!("{} stays off: {why}", p.ours_name),
                    ),
                )
                .await?;
            }
        }
        if flag.load(Ordering::SeqCst)
            || self.inner.rec.connection(&conn.id).await?.state != ConnectionState::Live
        {
            // the Stop may have fallen between the first look and the changes above: it wins
            let stopped = self.inner.rec.stop_connection(&conn.id, &by).await?;
            if stopped || conn_went_live {
                self.note(
                    &conn.person,
                    NewAct::state(conn.id, None, format!("{} is stopped", conn.login)),
                )
                .await?;
            }
            return Err(Self::changed_since_preview());
        }
        let result = self
            .run_locked(
                cx,
                &conn.id,
                Mode::Approved(prev, winner),
                flag.clone(),
                endpoints,
            )
            .await?;
        if !flag.load(Ordering::SeqCst) {
            self.kick(&conn.id);
        }
        let conn = self.inner.rec.connection(&conn.id).await?;
        Ok((conn, result))
    }

    pub async fn execute(&self, cx: &Context, preview: &PreviewId) -> Out<Vec<Activity>> {
        self.once("execute", cx, preview, || async {
            // the contract's call carries no winner: our side wins (the page names one)
            let (_, r) = self
                .execute_preview(cx, None, preview, Some(Winner::Ours))
                .await?;
            Ok(r.rows
                .iter()
                .filter_map(ActRow::contract)
                .collect::<Vec<_>>())
        })
        .await
        .map_err(|mut e| {
            if e.kind == "preview-changed" {
                e.preview = None;
            }
            e
        })
    }

    // ---- runs ---------------------------------------------------------------------------------

    /// One run of a live connection now (the timer, a tick, the contract's `run`).
    pub async fn run_now(&self, cx: &Context, connection: &ConnectionId) -> Out<RunResult> {
        let ctl = self.ctl(connection);
        let _turn = ctl.run.lock().await;
        // register the flag BEFORE reading the state: a stop either sees it or is seen by the check below
        let flag = Arc::new(AtomicBool::new(false));
        *ctl.current.lock().expect("lock") = Some(flag.clone());
        let conn = self.inner.rec.connection(connection).await?;
        if conn.state != ConnectionState::Live {
            return Err(Refusal::conflict("Only an account that is on is checked.").into());
        }
        let endpoints = match self.endpoints_of(&conn).await {
            Ok(e) => e,
            // the person's sign-in is gone: the run fails the way an unreachable server does (one row, shown on the page)
            Err(e) if e.kind == "signin" => {
                let why = e.refusal.reason.clone();
                let why = why
                    .strip_prefix("sign in again: ")
                    .unwrap_or(&why)
                    .to_owned();
                return self
                    .failed(
                        &conn,
                        &EngineError {
                            fault: Fault::SignIn,
                            message: why,
                            retry_after: None,
                        },
                    )
                    .await;
            }
            Err(e) => return Err(e),
        };
        self.run_locked(cx, connection, Mode::Scheduled, flag, endpoints)
            .await
    }

    async fn run_locked(
        &self,
        cx: &Context,
        connection: &ConnectionId,
        mode: Mode,
        flag: Arc<AtomicBool>,
        endpoints: Endpoints,
    ) -> Out<RunResult> {
        let rec = &self.inner.rec;
        let conn = rec.connection(connection).await?;
        // before the pairs are read: an un-tick is either seen in them or told to this
        let writing = Arc::new(Writing {
            flag,
            pairs: Mutex::default(),
        });
        let ctl = self.ctl(connection);
        *ctl.writing.lock().expect("lock") = Some(writing.clone());
        let tick_gens = ctl.tick_gen.lock().expect("lock").clone();
        let all = rec.pairs_of(connection).await?;
        let (pairs, winner, approved): (Vec<PairRow>, Winner, Option<HashMap<PairId, PairPlan>>) =
            match &mode {
                Mode::Scheduled => (
                    all.into_iter()
                        .filter(|p| p.state == PairState::Live && p.direction == Direction::Both)
                        .collect(),
                    Winner::Ours,
                    None,
                ),
                Mode::Approved(prev, winner) => {
                    let ids: Vec<PairId> = prev.plans.iter().filter_map(|p| p.pair).collect();
                    (
                        all.into_iter()
                            .filter(|p| {
                                ids.contains(&p.id)
                                    && p.state == PairState::Live
                                    && p.direction == Direction::Both
                            })
                            .collect(),
                        *winner,
                        Some(
                            prev.plans
                                .iter()
                                .filter_map(|p| p.pair.map(|id| (id, p.clone())))
                                .collect(),
                        ),
                    )
                }
            };
        let run_id = RunId::mint()?;
        if pairs.is_empty() {
            rec.set_connection_run(connection, None).await?;
            return Ok(RunResult::default());
        }
        let limit = rec.limit(&conn.person).await?;
        let gate = RunGate {
            writing,
            recheck: pairs.iter().filter(|p| p.recheck).map(|p| p.id).collect(),
            limit,
            approved,
        };
        let run = self.run_of(
            &conn,
            endpoints,
            &pairs,
            winner,
            matches!(mode, Mode::Scheduled),
            matches!(mode, Mode::Approved(..)),
            matches!(mode, Mode::Scheduled).then_some(limit),
        );
        struct WritingGuard<'a>(&'a Ctl);
        impl Drop for WritingGuard<'_> {
            fn drop(&mut self) {
                *self.0.writing.lock().expect("lock") = None;
            }
        }
        let _writing_guard = WritingGuard(&ctl);
        let result = AssertUnwindSafe(self.inner.engine.execute(&run, &gate))
            .catch_unwind()
            .await;
        drop(_writing_guard);
        let report = match result {
            Ok(Ok(r)) => r,
            Ok(Err(e)) => {
                if winner == Winner::Theirs {
                    for row in &pairs {
                        self.pair_waits(
                            &conn,
                            row,
                            PairState::Held,
                            "Could not finish keeping the other account's version; nothing else was overwritten and it waits for you to look.",
                        )
                        .await?;
                    }
                }
                return self.failed(&conn, &e).await;
            }
            Err(payload) => {
                let msg = if let Some(s) = payload.downcast_ref::<&str>() {
                    (*s).to_owned()
                } else if let Some(s) = payload.downcast_ref::<String>() {
                    s.clone()
                } else {
                    "unexpected panic".to_owned()
                };
                log::error!("connection {} run panicked: {msg}", conn.id);
                if winner == Winner::Theirs {
                    for row in &pairs {
                        self.pair_waits(
                            &conn,
                            row,
                            PairState::Held,
                            "Could not finish keeping the other account's version; nothing else was overwritten and it waits for you to look.",
                        )
                        .await?;
                    }
                }
                return self
                    .failed(&conn, &EngineError::other(format!("internal error: {msg}")))
                    .await;
            }
        };
        let mut out = RunResult {
            backoff: report
                .backoff
                .map(|b| b.retry_after.unwrap_or(Duration::from_secs(60))),
            asked_to_wait: report.backoff.is_some(),
            ..RunResult::default()
        };
        let mut run_error: Option<String> = None;
        let mut copied = 0u32;
        for pr in &report.pairs {
            let Some(pid) = pr.plan.pair else { continue };
            let Some(row) = pairs.iter().find(|p| p.id == pid) else {
                continue;
            };
            let gen_before = tick_gens.get(&row.id).copied().unwrap_or(0);
            let (rows, err) = self
                .record_pair(&conn, row, pr, run_id, winner, gen_before)
                .await?;
            // Persist deferred change markers ONLY after the activity record is safely written.
            if let Some(marks) = &pr.marks {
                self.inner.engine.save_marks(&row.id, marks);
            }
            copied += pr.done.iter().filter(|d| d.error.is_none()).count() as u32;
            out.rows.extend(rows);
            if run_error.is_none() {
                run_error = err;
            }
        }
        rec.set_connection_run(connection, run_error.as_deref())
            .await?;
        out.error = run_error.clone();
        let mut cx2 = cx.clone();
        cx2.run = Some(run_id);
        self.emit(
            &cx2,
            Change::SyncRan {
                owner: conn.person,
                ok: run_error.is_none(),
                copied,
            },
        );
        Ok(out)
    }

    /// The run itself failed (login refused, server busy, unreachable).
    async fn failed(&self, conn: &ConnRow, e: &EngineError) -> Out<RunResult> {
        let rec = &self.inner.rec;
        let text = match e.fault {
            Fault::Login => format!("the login was refused: {}", e.message),
            Fault::SignIn => format!("sign in again: {}", e.message),
            Fault::Busy => format!("the server asked for less traffic: {}", e.message),
            Fault::Other => e.message.clone(),
        };
        rec.set_connection_run(&conn.id, Some(&text)).await?;
        // ONE row per failing connection, updated in place while it keeps failing
        let new = NewAct {
            connection: conn.id,
            pair: None,
            run: None,
            uid: String::new(),
            flow: None,
            kind: Kind::Error,
            title: match e.fault {
                Fault::SignIn => format!("{} waits for you to sign in again", conn.login),
                _ => format!("{} could not be reached", conn.login),
            },
            detail: text.clone(),
            ok: false,
            from: None,
            to: None,
            counts: None,
            hidden: false,
        };
        let row = match rec.open_connection_error(&conn.id).await? {
            Some(old) => rec.update_activity(&old.id, &new).await?,
            None => rec.add_activity(&conn.person, &new).await?,
        };
        self.publish(&[row]).await;
        Ok(RunResult {
            rows: Vec::new(),
            backoff: Some(match e.fault {
                Fault::Busy => e.retry_after.unwrap_or(Duration::from_secs(120)),
                _ => Duration::from_secs(600),
            }),
            error: Some(text),
            asked_to_wait: e.fault == Fault::Busy,
        })
    }

    /// Writes what a pair's report says: the traffic rows and the pair's state.
    async fn record_pair(
        &self,
        conn: &ConnRow,
        pair: &PairRow,
        pr: &PairReport,
        run: RunId,
        winner: Winner,
        gen_before: u64,
    ) -> Out<(Vec<ActRow>, Option<String>)> {
        let rec = &self.inner.rec;
        let mut rows = Vec::new();
        let mut run_error = None;
        let names = |flow: Flow| match flow {
            Flow::In => (pair.theirs_name.clone(), pair.ours_name.clone()),
            Flow::Out => (pair.ours_name.clone(), pair.theirs_name.clone()),
        };

        match &pr.outcome {
            Outcome::Done | Outcome::Stopped => {
                if matches!(pr.outcome, Outcome::Done) || !pr.done.is_empty() {
                    if !pair.has_base {
                        rec.set_pair_has_base(&pair.id, true).await?;
                    }
                    if !pair.ours_created {
                        rec.set_calendar_created(&pair.ours).await?;
                    }
                }
                if pair.recheck
                    && matches!(pr.outcome, Outcome::Done)
                    && pr.done.iter().all(|d| d.error.is_none())
                {
                    let ctl = self.ctl(&conn.id);
                    let _g = ctl.tick_lock.lock().await;
                    if ctl.tick_gen(&pair.id) == gen_before {
                        rec.clear_pair_recheck(&pair.id).await?;
                    }
                }
            }
            Outcome::Held(why) => {
                self.pair_waits(conn, pair, PairState::Held, why).await?;
            }
            Outcome::Blocked(b) => match b {
                Block::Emptied(why) | Block::Incomplete(why) => {
                    self.pair_waits(conn, pair, PairState::Held, why).await?;
                }
                Block::BaseMissing => {
                    let why = "the record of what was already copied is missing; press Check and switch on again to see what would happen";
                    self.pair_waits(conn, pair, PairState::Stopped, why).await?;
                }
                Block::Gone(why) | Block::Stopped(why) => {
                    self.pair_waits(conn, pair, PairState::Stopped, why).await?;
                }
                Block::Failed(text) => {
                    if !pr.done.is_empty() {
                        if !pair.has_base {
                            rec.set_pair_has_base(&pair.id, true).await?;
                        }
                        if !pair.ours_created {
                            rec.set_calendar_created(&pair.ours).await?;
                        }
                    }
                    run_error = Some(text.clone());
                    let new = NewAct {
                        connection: conn.id,
                        pair: Some(pair.id),
                        run: Some(run),
                        uid: String::new(),
                        flow: Some(Flow::In),
                        kind: Kind::Error,
                        title: pair.ours_name.clone(),
                        detail: text.clone(),
                        ok: false,
                        from: Some(pair.theirs_name.clone()),
                        to: Some(pair.ours_name.clone()),
                        counts: None,
                        hidden: false,
                    };
                    let row = match rec.open_error(&pair.id, "").await? {
                        Some(old) => rec.update_activity(&old.id, &new).await?,
                        None => rec.add_activity(&conn.person, &new).await?,
                    };
                    self.publish(std::slice::from_ref(&row)).await;
                }
            },
        }
        if winner == Winner::Theirs
            && !(matches!(pr.outcome, Outcome::Done) && pr.done.iter().all(|d| d.error.is_none()))
        {
            self.pair_waits(
                conn,
                pair,
                PairState::Held,
                "Could not finish keeping the other account's version; nothing else was overwritten and it waits for you to look.",
            )
            .await?;
        }

        // the traffic: one row per operation, or one summary row for a bulk change
        let bulk = pr.done.len() > self.inner.settings.summary_over;
        let mut counts = Counts::default();
        for d in &pr.done {
            let p = &d.planned;
            let existing = rec.open_error(&pair.id, &p.uid).await?;
            let (from, to) = names(p.flow);
            if let Some(text) = &d.error {
                let new = NewAct {
                    connection: conn.id,
                    pair: Some(pair.id),
                    run: Some(run),
                    uid: p.uid.clone(),
                    flow: Some(p.flow),
                    kind: Kind::Error,
                    title: self.title_of(&pair.id, p).await?,
                    detail: text.clone(),
                    ok: false,
                    from: Some(from),
                    to: Some(to),
                    counts: None,
                    hidden: false,
                };
                let row = match existing {
                    Some(old) => rec.update_activity(&old.id, &new).await?,
                    None => rec.add_activity(&conn.person, &new).await?,
                };
                self.publish(std::slice::from_ref(&row)).await;
                rows.push(row);
                continue;
            }
            match p.op {
                Op::Add => counts.add += 1,
                Op::Change => counts.change += 1,
                Op::Remove => counts.remove += 1,
                _ => {}
            }
            let new = NewAct {
                connection: conn.id,
                pair: Some(pair.id),
                run: Some(run),
                uid: p.uid.clone(),
                flow: Some(p.flow),
                kind: Kind::of(p.op),
                title: self.title_of(&pair.id, p).await?,
                detail: if p.op == Op::Conflict {
                    d.lost.clone().unwrap_or_else(|| p.detail.clone())
                } else {
                    String::new()
                },
                ok: true,
                from: Some(from),
                to: Some(to),
                counts: None,
                hidden: bulk,
            };
            let row = match existing {
                // the item that failed before went through: its one row is rewritten
                Some(old) => rec.update_activity(&old.id, &new).await?,
                None => rec.add_activity(&conn.person, &new).await?,
            };
            if !bulk {
                self.publish(std::slice::from_ref(&row)).await;
            }
            rows.push(row);
        }
        if matches!(pr.outcome, Outcome::Done) && !pr.skipped {
            let keep_uids: Vec<String> = pr
                .done
                .iter()
                .filter(|d| d.error.is_some())
                .map(|d| d.planned.uid.clone())
                .collect();
            let resolved = rec.resolve_held_events(&pair.id, &keep_uids).await?;
            if !resolved.is_empty() {
                self.publish(&resolved).await;
            }
        }
        if bulk {
            let total = counts.add + counts.change + counts.remove;
            let new = NewAct {
                connection: conn.id,
                pair: Some(pair.id),
                run: Some(run),
                uid: String::new(),
                flow: None,
                kind: Kind::Summary,
                title: format!("{total} items in {}", pair.ours_name),
                detail: String::new(),
                ok: true,
                from: Some(pair.theirs_name.clone()),
                to: Some(pair.ours_name.clone()),
                counts: Some(counts),
                hidden: false,
            };
            let row = rec.add_activity(&conn.person, &new).await?;
            self.publish(std::slice::from_ref(&row)).await;
            rows.retain(|r| !r.hidden);
        }
        Ok((rows, run_error))
    }

    /// A run found that a pair has to wait. Nothing is written over a Stop or an un-tick made meanwhile.
    async fn pair_waits(
        &self,
        conn: &ConnRow,
        pair: &PairRow,
        state: PairState,
        why: &str,
    ) -> Out<()> {
        if self
            .inner
            .rec
            .set_pair_state_if_on(&pair.id, PairState::Live, state, Some(why))
            .await?
        {
            let word = if state == PairState::Held {
                "paused"
            } else {
                "stopped"
            };
            self.note(
                &conn.person,
                NewAct::state(
                    conn.id,
                    Some(pair.id),
                    format!("{} is {word}: {why}", pair.ours_name),
                ),
            )
            .await?;
        }
        Ok(())
    }

    /// The title of an operation; a removed item is gone from both sides, so its title is the last row's.
    async fn title_of(&self, pair: &PairId, p: &Planned) -> Out<String> {
        if !p.title.is_empty() {
            return Ok(p.title.clone());
        }
        Ok(self
            .inner
            .rec
            .last_title(pair, &p.uid)
            .await?
            .unwrap_or_else(|| "(no title)".into()))
    }

    // ---- stop (D9) ----------------------------------------------------------------------------

    pub async fn stop(
        &self,
        cx: &Context,
        scope: Option<&PersonId>,
        connection: &ConnectionId,
    ) -> Out<ConnRow> {
        let conn = self.owned(scope, connection).await?;
        let rec = &self.inner.rec;
        let ctl = self.ctl(connection);
        if let Some(flag) = ctl.current.lock().expect("lock").as_ref() {
            flag.store(true, Ordering::SeqCst);
        }
        let changed = rec.stop_connection(connection, &who(cx)).await?;
        if let Some(flag) = ctl.current.lock().expect("lock").as_ref() {
            flag.store(true, Ordering::SeqCst);
        }
        if changed {
            self.note(
                &conn.person,
                NewAct::state(*connection, None, format!("{} is stopped", conn.login)),
            )
            .await?;
        }
        // a timer that sleeps wakes, sees the connection is no longer live and ends (and with the person's last
        // live connection, so does their event stream)
        if ctl.task.load(Ordering::SeqCst) {
            ctl.kick.notify_one();
        }
        Ok(rec.connection(connection).await?)
    }

    pub async fn stop_all(&self, cx: &Context, person: &PersonId) -> Out<Vec<ConnRow>> {
        let mut out = Vec::new();
        for c in self.inner.rec.connections(person).await? {
            out.push(self.stop(cx, Some(person), &c.id).await?);
        }
        Ok(out)
    }

    // ---- ticks --------------------------------------------------------------------------------

    pub async fn tick(
        &self,
        cx: &Context,
        scope: Option<&PersonId>,
        pair: &PairId,
        direction: Direction,
    ) -> Out<PairRow> {
        let rec = &self.inner.rec;
        // a run or a Stop may change the pair between the reading and the writing: then read again
        for _ in 0..3 {
            let p = rec.pair(pair).await?;
            if let Some(s) = scope
                && *s != p.person
            {
                return Err(Refusal::not_found(format!("calendar setup {pair}")).into());
            }
            if p.origin == Origin::Declared {
                return Err(SvcError::named(
                    Refusal::not_allowed(
                        "This calendar was set up for you and cannot be changed here.",
                    ),
                    "declared-pair",
                ));
            }
            let conn = rec.connection(&p.connection).await?;
            let state = match direction {
                Direction::Off => PairState::Off,
                Direction::Both if p.state == PairState::Held => PairState::Held,
                Direction::Both => match conn.state {
                    ConnectionState::Proposed => PairState::Proposed,
                    ConnectionState::Live => PairState::Live,
                    ConnectionState::Stopped => PairState::Stopped,
                },
            };
            if p.direction == direction && p.origin == Origin::Ticked && p.state == state {
                return Ok(p);
            }
            let ctl = self.ctl(&p.connection);
            let tick_guard = ctl.tick_lock.lock().await;
            if !rec
                .set_pair_tick(pair, p.state, direction, Origin::Ticked, state)
                .await?
            {
                drop(tick_guard);
                continue;
            }
            ctl.bump_tick(pair);
            drop(tick_guard);
            rec.settle_pair(pair).await?;
            if state == PairState::Off {
                let writing = ctl.writing.lock().expect("lock").clone();
                if writing.is_some_and(|w| w.untick(pair)) {
                    // the other calendars of this account go on
                    self.kick(&p.connection);
                }
            }
            let now = rec.pair(pair).await?;
            let text = match now.state {
                PairState::Off => format!("{} is off", p.ours_name),
                PairState::Live => format!("{} is live", p.ours_name),
                _ => format!("{} is ticked", p.ours_name),
            };
            self.note(&p.person, NewAct::state(p.connection, Some(*pair), text))
                .await?;
            let _ = cx;
            if now.state == PairState::Live {
                self.kick(&p.connection);
            }
            return Ok(now);
        }
        Err(Refusal::conflict("This calendar is changing just now; please try again.").into())
    }

    /// Ticks a cell that has no pair yet: one of our calendars with one connection.
    pub async fn create_pair(
        &self,
        cx: &Context,
        person: &PersonId,
        connection: &ConnectionId,
        ours: &CalendarId,
    ) -> Out<PairRow> {
        let rec = &self.inner.rec;
        let conn = self.owned(Some(person), connection).await?;
        let cal = rec
            .calendar(ours)
            .await?
            .filter(|c| c.person == *person && c.side == "ours")
            .ok_or_else(|| Refusal::not_found(format!("calendar {ours}")))?;
        let taken: Vec<String> = rec
            .pairs_of(connection)
            .await?
            .iter()
            .map(|p| crate::vengine::norm_href(&p.theirs.value))
            .collect();
        if rec
            .pairs_of(connection)
            .await?
            .iter()
            .any(|p| p.ours == cal.id)
        {
            return Err(
                Refusal::conflict("That calendar is already set up with this account.").into(),
            );
        }
        // the calendar of theirs is the one of the same name that no pair holds
        let theirs = rec
            .theirs_calendars(connection)
            .await?
            .into_iter()
            .find(|t| {
                t.name.to_lowercase() == cal.name.to_lowercase()
                    && !taken.contains(&crate::vengine::norm_href(&t.url))
            })
            .ok_or_else(|| {
                SvcError::named(
                    Refusal::conflict(format!(
                        "{} has no calendar named {} that is free; make it there first",
                        conn.login, cal.name
                    )),
                    "no-calendar-of-theirs",
                )
            })?;
        let state = match conn.state {
            ConnectionState::Proposed => PairState::Proposed,
            ConnectionState::Live => PairState::Live,
            ConnectionState::Stopped => PairState::Stopped,
        };
        let row = rec
            .insert_pair(
                person,
                connection,
                &NewPair {
                    ours: cal.id,
                    theirs: External::new("caldav", "calendar", &theirs.url)?,
                    theirs_name: theirs.name.clone(),
                    direction: Direction::Both,
                    origin: Origin::Ticked,
                    state,
                    why: None,
                },
            )
            .await?;
        rec.settle_pair(&row.id).await?;
        let row = rec.pair(&row.id).await?;
        self.note(
            person,
            NewAct::state(*connection, Some(row.id), format!("{} is ticked", cal.name)),
        )
        .await?;
        let _ = cx;
        if row.state == PairState::Live {
            self.kick(connection);
        }
        Ok(row)
    }

    // ---- the person's rule, the traffic ---------------------------------------------------------

    pub async fn activity(
        &self,
        person: &PersonId,
        after: Option<&ActivityId>,
        limit: usize,
        engine_only: bool,
    ) -> Out<Vec<ActRow>> {
        let seq = match after {
            None => 0,
            Some(id) => self
                .inner
                .rec
                .activity_seq(person, id)
                .await?
                .ok_or_else(|| Refusal::not_found(format!("activity {id}")))?,
        };
        Ok(self
            .inner
            .rec
            .activity_after(person, seq, limit, engine_only)
            .await?)
    }

    // ---- discovery and the timer ----------------------------------------------------------------

    /// Reads both servers and brings the record in line (proposals, vanished calendars).
    pub async fn refresh(&self, connection: &ConnectionId) -> Out<Reconciled> {
        let rec = &self.inner.rec;
        let conn = rec.connection(connection).await?;
        let name = rec.person_name(&conn.person).await?.unwrap_or_default();
        let endpoints = self.endpoints_of(&conn).await?;
        let seen = self
            .inner
            .engine
            .discover(&endpoints)
            .await
            .map_err(Self::engine_refusal)?;
        let ext = self.inner.wiring.declared(&name, &conn);
        let home = self.inner.wiring.home(&name);
        let ctl = self.ctl(connection);
        let tick_guard = ctl.tick_lock.lock().await;
        let out = declare::reconcile(rec, &conn, ext.as_ref(), &home, &seen).await?;
        let pairs_now = rec.pairs_of(connection).await?;
        for p in &pairs_now {
            ctl.bump_tick(&p.id);
        }
        drop(tick_guard);
        for id in &out.vanished {
            if let Some(p) = pairs_now.iter().find(|p| p.id == *id) {
                let why = p
                    .reason
                    .as_deref()
                    .unwrap_or("the calendar is gone at the provider; nothing was removed");
                self.note(
                    &conn.person,
                    NewAct::state(
                        conn.id,
                        Some(p.id),
                        format!("{} is stopped: {why}", p.ours_name),
                    ),
                )
                .await?;
            }
        }
        for id in &out.declared_live {
            if let Some(p) = pairs_now.iter().find(|p| p.id == *id) {
                self.note(
                    &conn.person,
                    NewAct::state(conn.id, Some(p.id), format!("{} is live", p.ours_name)),
                )
                .await?;
            }
        }
        for id in &out.undeclared {
            if let Some(p) = pairs_now.iter().find(|p| p.id == *id) {
                self.note(
                    &conn.person,
                    NewAct::state(
                        conn.id,
                        Some(p.id),
                        format!("{} is no longer set up by declaration", p.ours_name),
                    ),
                )
                .await?;
            }
        }
        for id in &out.proposed {
            if let Some(p) = pairs_now.iter().find(|p| p.id == *id) {
                self.note(
                    &conn.person,
                    NewAct::state(conn.id, Some(p.id), format!("{} is suggested", p.ours_name)),
                )
                .await?;
            }
        }
        Ok(out)
    }

    /// What waited for a person's sign-in goes on: their live connections run now, and the calendars of the ones
    /// not yet confirmed are read (the declaration is applied at the start, before anybody has signed in).
    pub async fn after_sign_in(&self, person: &PersonId) {
        let Ok(conns) = self.inner.rec.connections(person).await else {
            return;
        };
        for c in conns {
            match c.state {
                ConnectionState::Live => self.kick(&c.id),
                ConnectionState::Proposed => {
                    let svc = self.clone();
                    tokio::spawn(async move {
                        let _ = svc.refresh(&c.id).await;
                    });
                }
                ConnectionState::Stopped => {}
            }
        }
    }

    /// Wakes the timer of a connection: a run now.
    pub fn kick(&self, connection: &ConnectionId) {
        if !self.inner.settings.timers {
            return;
        }
        let ctl = self.ctl(connection);
        ctl.kick.notify_one();
        self.ensure_task(connection);
    }

    /// Starts the timer task of every live connection (at the start of `calg serve`).
    pub async fn start(&self) -> Out<()> {
        if !self.inner.settings.timers {
            return Ok(());
        }
        for c in self.inner.rec.live_connections().await? {
            self.ensure_task(&c.id);
        }
        Ok(())
    }

    pub fn shutdown(&self) {
        self.inner.shutdown.store(true, Ordering::SeqCst);
        for ctl in self.inner.ctls.lock().expect("lock").values() {
            ctl.kick.notify_waiters();
            ctl.kick.notify_one();
        }
        for stop in self.inner.pushes.lock().expect("lock").values() {
            let _ = stop.send(true);
        }
    }

    /// Kicks every live connection of a person (our server said a calendar of theirs changed).
    async fn kick_live(&self, person: PersonId) {
        let Ok(conns) = self.inner.rec.connections(&person).await else {
            return;
        };
        for c in conns {
            if c.state == ConnectionState::Live {
                self.kick(&c.id);
            }
        }
    }

    /// Opens the person's one event stream, unless it is open already, push is off, or our server has none.
    fn ensure_push(&self, person: PersonId) {
        if !self.inner.settings.ours_push {
            return;
        }
        let Some(source) = self.inner.wiring.push_source(&person) else {
            return;
        };
        let (stop, stopped) = watch::channel(false);
        {
            let mut open = self.inner.pushes.lock().expect("lock");
            if open.contains_key(&person) {
                return;
            }
            open.insert(person, stop);
        }
        let svc = self.clone();
        let cfg = self.inner.settings.push.clone();
        tokio::spawn(async move {
            let on_change: Arc<dyn Fn() + Send + Sync> = {
                let svc = svc.clone();
                Arc::new(move || {
                    let svc = svc.clone();
                    tokio::spawn(async move { svc.kick_live(person).await });
                })
            };
            push::run(source, cfg, stopped, on_change).await;
            // the task is over: a closed entry is no stream, so a later start may open one again
            let mut open = svc.inner.pushes.lock().expect("lock");
            if open.get(&person).is_some_and(watch::Sender::is_closed) {
                open.remove(&person);
            }
        });
    }

    /// Closes the person's stream when none of their connections is live any more.
    async fn release_push(&self, person: PersonId) {
        let live = match self.inner.rec.connections(&person).await {
            Ok(c) => c.iter().any(|c| c.state == ConnectionState::Live),
            Err(_) => true,
        };
        if !live && let Some(stop) = self.inner.pushes.lock().expect("lock").remove(&person) {
            let _ = stop.send(true);
        }
    }

    fn ensure_task(&self, connection: &ConnectionId) {
        let ctl = self.ctl(connection);
        if ctl.task.swap(true, Ordering::SeqCst) {
            return;
        }
        let svc = self.clone();
        let id = *connection;
        tokio::spawn(async move {
            struct TaskGuard(Arc<Ctl>);
            impl Drop for TaskGuard {
                fn drop(&mut self) {
                    self.0.task.store(false, Ordering::SeqCst);
                }
            }
            let _guard = TaskGuard(svc.ctl(&id));
            let person = svc.inner.rec.connection(&id).await.ok().map(|c| c.person);
            if let Some(p) = person {
                svc.ensure_push(p);
            }
            svc.timer(id).await;
            drop(_guard);
            if let Some(p) = person {
                svc.release_push(p).await;
            }
        });
    }

    /// The timer of one live connection (D8): every interval, or at once when kicked, with a back-off when the
    /// server asked for less traffic. It ends when the connection is no longer live; going live starts it again.
    async fn timer(&self, id: ConnectionId) {
        let ctl = self.ctl(&id);
        let mut wait = Duration::ZERO;
        let mut failures = 0u32;
        let mut runs = 0u32;
        // until then a kick starts no run: the server asked for less traffic
        let mut hold = tokio::time::Instant::now();
        loop {
            if self.inner.shutdown.load(Ordering::SeqCst) {
                return;
            }
            let due = tokio::time::Instant::now() + wait;
            loop {
                tokio::select! {
                    _ = tokio::time::sleep_until(due) => break,
                    _ = ctl.kick.notified() => {}
                }
                if self.inner.shutdown.load(Ordering::SeqCst) {
                    return;
                }
                // a Stop kicks too, and ends the task at once
                match self.inner.rec.connection(&id).await {
                    Ok(c) if c.state == ConnectionState::Live => {
                        if tokio::time::Instant::now() >= hold {
                            break;
                        }
                    }
                    Ok(_) => break,
                    Err(e) if e.code == cal::convention::agent::Code::NotFound => break,
                    Err(_) => {
                        // transient database error: keep waiting until the timer retries
                    }
                }
            }
            if self.inner.shutdown.load(Ordering::SeqCst) {
                return;
            }
            match self.inner.rec.connection(&id).await {
                Ok(c) if c.state == ConnectionState::Live => {}
                Ok(_) => return,
                Err(e) if e.code == cal::convention::agent::Code::NotFound => return,
                Err(_) => {
                    failures += 1;
                    wait = (self.inner.settings.interval * failures.min(6))
                        .min(Duration::from_secs(3600));
                    continue;
                }
            }
            runs += 1;
            if runs.is_multiple_of(self.inner.settings.rediscover_every)
                && let Err(payload) = AssertUnwindSafe(self.refresh(&id)).catch_unwind().await
            {
                let msg = if let Some(s) = payload.downcast_ref::<&str>() {
                    (*s).to_owned()
                } else if let Some(s) = payload.downcast_ref::<String>() {
                    s.clone()
                } else {
                    "unexpected panic".to_owned()
                };
                log::error!("connection {id} refresh panicked: {msg}");
                if let Ok(conn) = self.inner.rec.connection(&id).await {
                    let _ = self
                        .failed(&conn, &EngineError::other(format!("internal error: {msg}")))
                        .await;
                }
            }
            let cx = rule_cx("cal.g.timer");
            let next = match AssertUnwindSafe(self.run_now(&cx, &id))
                .catch_unwind()
                .await
            {
                Ok(Ok(r)) => {
                    if let Some(b) = r.backoff.filter(|_| r.asked_to_wait) {
                        hold = tokio::time::Instant::now() + b.min(Duration::from_secs(3600));
                    }
                    match (r.backoff, &r.error) {
                        (Some(b), _) => {
                            failures += 1;
                            b.max(self.inner.settings.interval.min(Duration::from_secs(1)))
                                * failures.min(6)
                        }
                        (None, Some(_)) => {
                            failures += 1;
                            self.inner.settings.interval * failures.min(6)
                        }
                        (None, None) => {
                            failures = 0;
                            self.inner.settings.interval
                        }
                    }
                }
                Ok(Err(e)) if e.refusal.code == cal::convention::agent::Code::Conflict => return,
                Ok(Err(_)) => {
                    failures += 1;
                    self.inner.settings.interval * failures.min(6)
                }
                Err(payload) => {
                    let msg = if let Some(s) = payload.downcast_ref::<&str>() {
                        (*s).to_owned()
                    } else if let Some(s) = payload.downcast_ref::<String>() {
                        s.clone()
                    } else {
                        "unexpected panic".to_owned()
                    };
                    log::error!("connection {id} timer run panicked: {msg}");
                    if let Ok(conn) = self.inner.rec.connection(&id).await {
                        let _ = self
                            .failed(&conn, &EngineError::other(format!("internal error: {msg}")))
                            .await;
                    }
                    failures += 1;
                    self.inner.settings.interval * failures.min(6)
                }
            };
            wait = next.min(Duration::from_secs(3600));
        }
    }
}

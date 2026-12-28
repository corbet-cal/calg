//! The seam (S9): pairs in, operations out. Nothing outside this module and its implementations knows how
//! the two sides are kept the same; the record and the API never carry the word "engine".
//!
//! A [`Run`] names the pairs of ONE connection. [`Engine::plan`] only reads. [`Engine::execute`] plans each
//! pair, asks the [`Gate`] (the stop flag, the removal limit, the previewed plan), and executes the pair's
//! batch only when the gate says so. A pair is a unit: a batch is executed or dropped as a whole.

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex, atomic::AtomicBool},
    time::Duration,
};

use cal::id::{ConnectionId, PairId};
use cal::slots::g::{Op, Planned};
use serde::{Deserialize, Serialize};

/// A secret that never prints.
#[derive(Clone)]
pub struct Secret(String);

impl Secret {
    pub fn new(s: impl Into<String>) -> Secret {
        Secret(s.into())
    }
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Secret(***)")
    }
}

/// Where discovery of a server's calendars starts.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum Start {
    /// The URL is the collection home itself (our server).
    #[default]
    Home,
    /// The URL is a context path: principal, home set, then the collections (a provider).
    Context,
}

/// Why a bearer token could not be had.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BearerError {
    /// The person's sign-in is gone (the provider refused the refresh, or there never was one): only the person
    /// can fix it, by signing in again. Retrying does not help.
    SignIn(String),
    /// The provider could not be reached or answered with an error: a later try may work.
    Unavailable(String),
}

/// A source of bearer tokens for one server: the person's own sign-in with the identity provider. It is asked
/// before EVERY request of the guarded client, so a token is renewed in the middle of a long run.
pub trait Bearer: Send + Sync + fmt::Debug + 'static {
    fn token(&self) -> Pin<Box<dyn Future<Output = Result<Secret, BearerError>> + Send + '_>>;
    /// The server answered 401 to the token it was given: forget it, so the next request asks the provider.
    fn rejected(&self) {}
}

/// A CalDAV server and the login to it: a user and a password (HTTP Basic), or, when `bearer` is set, the token
/// the source hands out (`user` and `secret` are then not used).
#[derive(Clone, Debug)]
pub struct Access {
    pub url: String,
    pub start: Start,
    pub user: String,
    pub secret: Secret,
    pub bearer: Option<Arc<dyn Bearer>>,
}

#[derive(Clone, Debug)]
pub struct Endpoints {
    pub ours: Access,
    pub theirs: Access,
}

/// A calendar a server holds (a collection of events).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DiscCal {
    pub href: String,
    pub name: String,
}

#[derive(Clone, Debug, Default)]
pub struct Discovered {
    pub ours: Vec<DiscCal>,
    pub theirs: Vec<DiscCal>,
}

/// Which side wins a conflict.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Winner {
    Ours,
    Theirs,
}

/// One pair of calendars to run.
#[derive(Clone, Debug)]
pub struct PairRun {
    pub pair: PairId,
    /// The collection on our server (made before the run when missing).
    pub ours_href: String,
    pub ours_name: String,
    /// The collection of theirs.
    pub theirs_href: String,
    /// The pair ran before: its status file must exist, else the pair stops (M5).
    pub expect_base: bool,
}

/// The percent half of the removal limit applies to a calendar that holds at least this many events: one removal
/// in a calendar of five is not a mass removal.
pub const PERCENT_FROM: usize = 20;

/// Whether the removal count can breach the percent limit and therefore requires counting the target calendar.
pub fn needs_count(removals: u32, (max, percent): (u32, u32)) -> bool {
    removals > 0
        && removals <= max
        && u64::from(removals) * 100 > PERCENT_FROM as u64 * u64::from(percent)
}

#[derive(Clone, Debug)]
pub struct Run {
    pub connection: ConnectionId,
    pub endpoints: Endpoints,
    pub pairs: Vec<PairRun>,
    /// Decides the conflicts of this run. The steady state is `Ours`; the first run's winner is chosen in the preview.
    pub winner: Winner,
    /// When the person is previewing or has approved a preview, an emptied calendar is planned/applied rather than skipped.
    pub allow_empty: bool,
    /// The removal limit `(max_removals, max_percent)` when a counting listing should only run if needed.
    pub limit: Option<(u32, u32)>,
}

/// What one pair's batch would do.
#[derive(Clone, Debug, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct PairPlan {
    pub pair: Option<PairId>,
    pub ops: Vec<Planned>,
    /// How many events our calendar holds (for the percent half of the removal limit), when known.
    pub our_items: Option<usize>,
    /// The same for the calendar of theirs.
    #[serde(default)]
    pub their_items: Option<usize>,
    /// The pair ran before but its status file is gone: the plan treats everything as new (it shows in the
    /// preview); a run executes such a pair only when it may start again (`Run::pair.expect_base` false).
    pub base_missing: bool,
    /// A reason the pair cannot be planned or must wait (a calendar emptied on one side, a calendar gone).
    pub blocked: Option<Block>,
}

/// Why a pair did nothing this time.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Block {
    /// A calendar was emptied on one side; nothing was applied (the person decides, `held`).
    Emptied(String),
    /// The status file of a pair that ran before is missing (`stopped`, returns through the preview).
    BaseMissing,
    /// Their calendar is gone (`stopped` with the reason).
    Gone(String),
    /// A listing contained an entry that failed (`held`, nothing removed).
    Incomplete(String),
    /// The pair must stop with a reason a person can read (for example a saved sync record that cannot be carried over).
    Stopped(String),
    /// The pair could not be planned or executed (the text goes to the activity as an error row).
    Failed(String),
}

/// The gate's answer for one pair, asked after its plan and before its batch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Decision {
    Execute,
    /// The pair waits for the person: `held` with the reason.
    Hold(String),
    /// The pair cannot be checked right now (transient failure): retry later without holding.
    Fail(String),
}

/// What the service lets the engine ask while it works.
pub trait Gate: Send + Sync {
    /// Checked before every pair, every batch and every item (D9).
    fn stopped(&self) -> bool;
    /// The flag behind `stopped`, for the HTTP layer: a write is refused once it is set.
    fn stop_flag(&self) -> Arc<AtomicBool>;
    fn decide(&self, plan: &PairPlan) -> Decision;
    /// Called when an approved pair finishes executing so unticking it no longer stops later pairs.
    fn finish(&self, _pair: Option<PairId>) {}
    /// When true, `Engine::execute` returns newly observed clean markers in `PairReport::marks` instead of
    /// persisting them immediately, so the caller writes the activity record first.
    fn defers_marks(&self) -> bool {
        false
    }
}

/// What happened to one pair in a run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Outcome {
    /// Executed (possibly with no operation at all).
    Done,
    /// The gate said hold; nothing was executed.
    Held(String),
    /// The stop flag was seen; operations done so far stand.
    Stopped,
    Blocked(Block),
}

/// One executed operation: the plan's, and what came of it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Done {
    pub planned: Planned,
    /// `None`: it went through.
    pub error: Option<String>,
    /// True when the error is a server-scheduled meeting edit held to avoid sending cancellation mail.
    pub held: bool,
    /// For a conflict: the text of the copy that lost (never lost to the person).
    pub lost: Option<String>,
}

#[derive(Clone, Debug)]
pub struct PairReport {
    pub plan: PairPlan,
    pub outcome: Outcome,
    pub done: Vec<Done>,
    /// True when the pair was skipped because neither side's marker changed since the last clean run.
    pub skipped: bool,
    /// Clean change markers deferred until the caller has written the pair's activity rows.
    pub marks: Option<(String, String)>,
}

/// The server asked for less traffic (429 or 5xx): the connection's task waits before its next run (D8).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Backoff {
    /// The server's own Retry-After, when it sent one.
    pub retry_after: Option<Duration>,
}

/// What a run did.
#[derive(Clone, Debug, Default)]
pub struct Report {
    pub pairs: Vec<PairReport>,
    pub backoff: Option<Backoff>,
    /// How many requests the run made (the run sheet measures an idle run).
    pub requests: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fault {
    /// 429 or 5xx: back off, honouring the server's Retry-After.
    Busy,
    /// The login is refused.
    Login,
    /// The person's sign-in with the identity provider is gone; only signing in again helps.
    SignIn,
    Other,
}

impl Fault {
    /// The server or the identity provider turned the credentials down: no other mode of discovery will help.
    pub fn refused(self) -> bool {
        matches!(self, Fault::Login | Fault::SignIn)
    }
}

#[derive(Clone, Debug)]
pub struct EngineError {
    pub fault: Fault,
    pub message: String,
    pub retry_after: Option<Duration>,
}

impl EngineError {
    pub fn other(message: impl Into<String>) -> Self {
        EngineError {
            fault: Fault::Other,
            message: message.into(),
            retry_after: None,
        }
    }
}

impl fmt::Display for EngineError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for EngineError {}

pub trait Engine: Send + Sync + 'static {
    /// The calendars both servers hold that hold events.
    fn discover(
        &self,
        endpoints: &Endpoints,
    ) -> impl Future<Output = Result<Discovered, EngineError>> + Send;
    /// What a run would do, per pair. Writes nothing (not even a missing calendar of ours).
    fn plan(&self, run: &Run) -> impl Future<Output = Result<Vec<PairPlan>, EngineError>> + Send;
    /// Makes our calendars (E6), plans each pair, asks the gate, executes the batches the gate lets through.
    fn execute(
        &self,
        run: &Run,
        gate: &dyn Gate,
    ) -> impl Future<Output = Result<Report, EngineError>> + Send;
    /// Saves clean change markers returned in `PairReport::marks` after the caller has recorded the run.
    fn save_marks(&self, _pair: &PairId, _marks: &(String, String)) {}
}

/// An engine that does what a test tells it (the stand-in for `contract::gateway` and the service tests).
/// `seed` replaces the plan of a connection; `plan` reads it, `execute` consumes it.
#[derive(Default)]
pub struct Scripted {
    inner: Mutex<ScriptState>,
}

struct ScriptState {
    plans: BTreeMap<ConnectionId, Vec<Planned>>,
    failing: BTreeMap<String, String>,
    discovered: Discovered,
    our_items: Option<usize>,
    their_items: Option<usize>,
    base: BTreeSet<PairId>,
    blocked: BTreeMap<PairId, Block>,
    executed: Vec<(ConnectionId, usize)>,
    backoff: Option<Backoff>,
    fail_run: Option<EngineError>,
}

impl Default for ScriptState {
    fn default() -> Self {
        ScriptState {
            plans: BTreeMap::new(),
            failing: BTreeMap::new(),
            discovered: Discovered::default(),
            our_items: Some(0),
            their_items: Some(0),
            base: BTreeSet::new(),
            blocked: BTreeMap::new(),
            executed: Vec::new(),
            backoff: None,
            fail_run: None,
        }
    }
}

impl Scripted {
    pub fn seed(&self, connection: &ConnectionId, ops: Vec<Planned>) {
        self.inner
            .lock()
            .expect("lock")
            .plans
            .insert(*connection, ops);
    }
    /// An operation on this uid fails with the message.
    pub fn fail(&self, uid: &str, message: &str) {
        self.inner
            .lock()
            .expect("lock")
            .failing
            .insert(uid.into(), message.into());
    }
    pub fn heal(&self, uid: &str) {
        self.inner.lock().expect("lock").failing.remove(uid);
    }
    pub fn set_discovered(&self, d: Discovered) {
        self.inner.lock().expect("lock").discovered = d;
    }
    pub fn set_our_items(&self, n: Option<usize>) {
        self.inner.lock().expect("lock").our_items = n;
    }
    pub fn set_their_items(&self, n: Option<usize>) {
        self.inner.lock().expect("lock").their_items = n;
    }
    /// A pair's status file is gone: `expect_base` pairs block.
    pub fn lose_base(&self, pair: &PairId) {
        self.inner.lock().expect("lock").base.remove(pair);
    }
    pub fn block(&self, pair: &PairId, why: Block) {
        self.inner.lock().expect("lock").blocked.insert(*pair, why);
    }
    /// The server asks for less traffic: every run reports this back-off.
    pub fn set_backoff(&self, retry_after: Option<Duration>) {
        self.inner.lock().expect("lock").backoff = retry_after.map(|r| Backoff {
            retry_after: Some(r),
        });
    }
    /// Every run fails as a whole with this error (a refused login, an unreachable server).
    pub fn fail_runs(&self, e: Option<EngineError>) {
        self.inner.lock().expect("lock").fail_run = e;
    }
    /// How many times `execute` ran for a connection, with the number of its operations.
    pub fn executed(&self) -> Vec<(ConnectionId, usize)> {
        self.inner.lock().expect("lock").executed.clone()
    }
}

impl Engine for Scripted {
    async fn discover(&self, _: &Endpoints) -> Result<Discovered, EngineError> {
        Ok(self.inner.lock().expect("lock").discovered.clone())
    }

    async fn plan(&self, run: &Run) -> Result<Vec<PairPlan>, EngineError> {
        let s = self.inner.lock().expect("lock");
        let seeded = s.plans.get(&run.connection).cloned().unwrap_or_default();
        Ok(run
            .pairs
            .iter()
            .map(|p| PairPlan {
                pair: Some(p.pair),
                ops: seeded
                    .iter()
                    .filter(|o| o.pair == p.pair)
                    .cloned()
                    .collect(),
                our_items: s.our_items,
                their_items: s.their_items,
                base_missing: p.expect_base && !s.base.contains(&p.pair),
                blocked: s
                    .blocked
                    .get(&p.pair)
                    .filter(|b| !(run.allow_empty && matches!(b, Block::Emptied(_))))
                    .cloned(),
            })
            .collect())
    }

    async fn execute(&self, run: &Run, gate: &dyn Gate) -> Result<Report, EngineError> {
        let failing = self.inner.lock().expect("lock").fail_run.clone();
        if let Some(e) = failing {
            self.inner
                .lock()
                .expect("lock")
                .executed
                .push((run.connection, 0));
            return Err(e);
        }
        let plans = self.plan(run).await?;
        let mut reports = Vec::new();
        for plan in plans {
            if gate.stopped() {
                reports.push(PairReport {
                    plan,
                    outcome: Outcome::Stopped,
                    done: Vec::new(),
                    skipped: false,
                    marks: None,
                });
                continue;
            }
            let blocked = plan.blocked.clone().or_else(|| {
                run.pairs
                    .iter()
                    .find(|p| Some(p.pair) == plan.pair && p.expect_base && plan.base_missing)
                    .map(|_| Block::BaseMissing)
            });
            if let Some(b) = blocked {
                reports.push(PairReport {
                    plan,
                    outcome: Outcome::Blocked(b),
                    done: Vec::new(),
                    skipped: false,
                    marks: None,
                });
                continue;
            }
            match gate.decide(&plan) {
                Decision::Execute => {}
                Decision::Hold(why) => {
                    reports.push(PairReport {
                        plan,
                        outcome: Outcome::Held(why),
                        done: Vec::new(),
                        skipped: false,
                        marks: None,
                    });
                    continue;
                }
                Decision::Fail(why) => {
                    reports.push(PairReport {
                        plan,
                        outcome: Outcome::Blocked(Block::Failed(why)),
                        done: Vec::new(),
                        skipped: false,
                        marks: None,
                    });
                    continue;
                }
            }
            let failing = self.inner.lock().expect("lock").failing.clone();
            let mut done = Vec::new();
            let mut outcome = Outcome::Done;
            for op in &plan.ops {
                if gate.stopped() {
                    outcome = Outcome::Stopped;
                    break;
                }
                done.push(Done {
                    planned: op.clone(),
                    error: failing.get(&op.uid).cloned(),
                    held: false,
                    lost: (op.op == Op::Conflict).then(|| op.detail.clone()),
                });
            }
            gate.finish(plan.pair);
            if let Some(p) = plan.pair {
                self.inner.lock().expect("lock").base.insert(p);
            }
            reports.push(PairReport {
                plan,
                outcome,
                done,
                skipped: false,
                marks: None,
            });
        }
        let mut s = self.inner.lock().expect("lock");
        s.plans.remove(&run.connection);
        s.executed
            .push((run.connection, reports.iter().map(|r| r.done.len()).sum()));
        let backoff = s.backoff;
        Ok(Report {
            pairs: reports,
            backoff,
            requests: 0,
        })
    }
}

/// A scripted engine shared by a test and the service it feeds.
impl Engine for Arc<Scripted> {
    fn discover(
        &self,
        e: &Endpoints,
    ) -> impl Future<Output = Result<Discovered, EngineError>> + Send {
        self.as_ref().discover(e)
    }
    fn plan(&self, run: &Run) -> impl Future<Output = Result<Vec<PairPlan>, EngineError>> + Send {
        self.as_ref().plan(run)
    }
    fn execute(
        &self,
        run: &Run,
        gate: &dyn Gate,
    ) -> impl Future<Output = Result<Report, EngineError>> + Send {
        self.as_ref().execute(run, gate)
    }
}

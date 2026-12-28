//! What the page sees (openapi.yaml): plain data built from the record and the previews.

use std::time::SystemTime;

use cal::id::{ActivityId, CalendarId, ConnectionId, PairId, PreviewId};
use cal::slots::g::{Flow, Op, Planned};
use serde::Serialize;

use crate::activity::{ActRow, Counts, rfc3339};
use crate::record::{CalRow, ConnRow, PairRow, word};

#[derive(Serialize, Clone, Debug)]
pub struct ConnView {
    pub id: ConnectionId,
    pub provider: String,
    pub login: String,
    pub state: String,
    pub state_at: String,
    pub state_by: Option<String>,
    pub reason: Option<String>,
    pub last_run_at: Option<String>,
    pub last_run_error: Option<String>,
}

impl ConnView {
    pub fn of(c: &ConnRow) -> ConnView {
        ConnView {
            id: c.id,
            provider: word(&c.provider),
            login: c.login.clone(),
            state: word(&c.state),
            state_at: rfc3339(c.state_at),
            state_by: Some(c.state_by.clone()),
            reason: c.reason.clone(),
            last_run_at: c.last_run_at.map(rfc3339),
            last_run_error: c.last_error.clone(),
        }
    }
}

#[derive(Serialize, Clone, Debug)]
pub struct CalView {
    pub id: CalendarId,
    pub side: String,
    pub connection: Option<ConnectionId>,
    pub name: String,
    pub kind: String,
    pub planned: bool,
}

impl CalView {
    pub fn of(c: &CalRow) -> CalView {
        CalView {
            id: c.id,
            side: c.side.clone(),
            connection: c.connection,
            name: c.name.clone(),
            kind: c.kind.clone(),
            planned: c.side == "ours" && !c.created,
        }
    }
}

#[derive(Serialize, Clone, Debug)]
pub struct HeldEventView {
    pub uid: String,
    pub title: String,
    pub reason: String,
}

#[derive(Serialize, Clone, Debug)]
pub struct PairView {
    pub id: PairId,
    pub connection: ConnectionId,
    pub ours: CalendarId,
    pub theirs: Option<CalendarId>,
    pub direction: String,
    pub origin: String,
    pub state: String,
    pub why: Option<String>,
    pub reason: Option<String>,
    pub last_run_at: Option<String>,
    pub held_events: Vec<HeldEventView>,
}

impl PairView {
    pub fn of(
        p: &PairRow,
        theirs: Option<CalendarId>,
        last_run: Option<SystemTime>,
        held_events: Vec<HeldEventView>,
    ) -> PairView {
        PairView {
            id: p.id,
            connection: p.connection,
            ours: p.ours,
            theirs,
            // the page knows `both` only; a pair that is off is shown by its state
            direction: "both".into(),
            origin: word(&p.origin),
            state: word(&p.state),
            why: p.why.clone(),
            reason: p.reason.clone(),
            last_run_at: last_run.map(rfc3339),
            held_events,
        }
    }
}

#[derive(Serialize, Clone, Debug)]
pub struct HoldRule {
    pub max_removals: u32,
    pub max_percent: u32,
}

#[derive(Serialize, Clone, Debug)]
pub struct MeView {
    pub person: String,
    /// Set when the person has to sign in again before anything syncs: why. Nothing is deleted meanwhile.
    pub signin: Option<String>,
    pub connections: Vec<ConnView>,
    pub calendars: Vec<CalView>,
    pub pairs: Vec<PairView>,
    pub hold_rule: HoldRule,
}

#[derive(Serialize, Clone, Debug)]
pub struct ItemView {
    pub direction: String,
    pub op: String,
    pub title: String,
}

#[derive(Serialize, Clone, Debug)]
pub struct ConflictView {
    pub title: String,
    pub loser: String,
    pub loser_text: String,
}

#[derive(Serialize, Clone, Debug)]
pub struct PairPreview {
    pub pair: PairId,
    pub ours_name: String,
    pub theirs_name: String,
    pub held: bool,
    pub held_reason: Option<String>,
    pub blocked: bool,
    pub stopped: bool,
    #[serde(rename = "in")]
    pub inward: Counts,
    #[serde(rename = "out")]
    pub outward: Counts,
    pub items: Vec<ItemView>,
    pub truncated: bool,
    pub conflicts: Vec<ConflictView>,
}

#[derive(Serialize, Clone, Debug)]
pub struct PreviewView {
    pub id: PreviewId,
    pub connection: ConnectionId,
    pub intent: String,
    pub first_run: bool,
    pub expires_at: String,
    pub pairs: Vec<PairPreview>,
}

/// At most this many titles per pair travel in a preview (the counts always say the whole).
pub const ITEMS_PER_PAIR: usize = 50;

pub fn pair_preview(
    pair: &PairRow,
    ops: &[Planned],
    held_reason: Option<String>,
    blocked: bool,
    stopped: bool,
) -> PairPreview {
    let mut inward = Counts::default();
    let mut outward = Counts::default();
    let mut items = Vec::new();
    let mut conflicts = Vec::new();
    let mut truncated = false;
    for o in ops {
        let c = match o.flow {
            Flow::In => &mut inward,
            Flow::Out => &mut outward,
        };
        let dir = match o.flow {
            Flow::In => "in",
            Flow::Out => "out",
        };
        match o.op {
            Op::Add => c.add += 1,
            Op::Change => c.change += 1,
            Op::Remove => c.remove += 1,
            Op::Conflict => {
                // the flow is the way the winning copy travels; the other side loses
                conflicts.push(ConflictView {
                    title: o.title.clone(),
                    loser: if o.flow == Flow::Out {
                        "theirs"
                    } else {
                        "ours"
                    }
                    .into(),
                    loser_text: o.detail.clone(),
                });
                continue;
            }
            Op::Error => continue,
        }
        if items.len() < ITEMS_PER_PAIR {
            items.push(ItemView {
                direction: dir.into(),
                op: word(&o.op),
                title: o.title.clone(),
            });
        } else {
            truncated = true;
        }
    }
    PairPreview {
        pair: pair.id,
        ours_name: pair.ours_name.clone(),
        theirs_name: pair.theirs_name.clone(),
        held: held_reason.is_some(),
        held_reason,
        blocked,
        stopped,
        inward,
        outward,
        items,
        truncated,
        conflicts,
    }
}

#[derive(Serialize, Clone, Debug)]
pub struct ActView {
    pub id: ActivityId,
    pub at: String,
    pub updated_at: String,
    pub connection: ConnectionId,
    pub pair: Option<PairId>,
    pub direction: Option<String>,
    pub op: String,
    pub title: String,
    pub from: Option<String>,
    pub to: Option<String>,
    pub ok: bool,
    pub detail: Option<String>,
    pub uid: Option<String>,
    pub run: Option<String>,
    pub counts: Option<Counts>,
}

impl ActView {
    pub fn of(a: &ActRow) -> ActView {
        ActView {
            id: a.id,
            at: rfc3339(a.at),
            updated_at: rfc3339(a.updated_at),
            connection: a.connection,
            pair: a.pair,
            direction: a.flow.map(|f| word(&f)),
            op: word(&a.kind),
            title: a.title.clone(),
            from: a.from.clone(),
            to: a.to.clone(),
            ok: a.ok,
            detail: (!a.detail.is_empty()).then(|| a.detail.clone()),
            uid: (!a.uid.is_empty()).then(|| a.uid.clone()),
            run: a.run.map(|r| r.to_string()),
            counts: a.counts,
        }
    }
}

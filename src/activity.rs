//! The traffic (S6): rows of what went through, written from engine operations only. A row that changes later
//! (an item that failed and then went through, a state row) keeps its id and gets a new `updated_at`.

use std::time::SystemTime;

use cal::convention::agent::Refusal;
use cal::convention::time::Instant;
use cal::id::{ActivityId, ConnectionId, PairId, PersonId, RunId};
use cal::slots::g::{Activity, Flow, Op};
use serde::{Deserialize, Serialize};
use tokio_postgres::Row;

use crate::record::{Pid, Record, Res, db_err, pid, unword, word};

/// The kinds of row; the first five are an engine operation, the last two are for the page only.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Kind {
    Add,
    Change,
    Remove,
    Conflict,
    Error,
    Summary,
    State,
}

impl Kind {
    pub fn op(self) -> Option<Op> {
        Some(match self {
            Kind::Add => Op::Add,
            Kind::Change => Op::Change,
            Kind::Remove => Op::Remove,
            Kind::Conflict => Op::Conflict,
            Kind::Error => Op::Error,
            Kind::Summary | Kind::State => return None,
        })
    }
    pub fn of(op: Op) -> Kind {
        match op {
            Op::Add => Kind::Add,
            Op::Change => Kind::Change,
            Op::Remove => Kind::Remove,
            Op::Conflict => Kind::Conflict,
            Op::Error => Kind::Error,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Counts {
    pub add: u32,
    pub change: u32,
    pub remove: u32,
}

/// A row to write.
#[derive(Clone, Debug)]
pub struct NewAct {
    pub connection: ConnectionId,
    pub pair: Option<PairId>,
    pub run: Option<RunId>,
    pub uid: String,
    pub flow: Option<Flow>,
    pub kind: Kind,
    pub title: String,
    pub detail: String,
    pub ok: bool,
    pub from: Option<String>,
    pub to: Option<String>,
    pub counts: Option<Counts>,
    pub hidden: bool,
}

impl NewAct {
    pub fn state(
        connection: ConnectionId,
        pair: Option<PairId>,
        title: impl Into<String>,
    ) -> NewAct {
        NewAct {
            connection,
            pair,
            run: None,
            uid: String::new(),
            flow: None,
            kind: Kind::State,
            title: title.into(),
            detail: String::new(),
            ok: true,
            from: None,
            to: None,
            counts: None,
            hidden: false,
        }
    }
}

/// A row as stored.
#[derive(Clone, Debug)]
pub struct ActRow {
    pub id: ActivityId,
    pub seq: i64,
    pub at: SystemTime,
    pub updated_at: SystemTime,
    pub person: PersonId,
    pub connection: ConnectionId,
    pub pair: Option<PairId>,
    pub run: Option<RunId>,
    pub uid: String,
    pub flow: Option<Flow>,
    pub kind: Kind,
    pub title: String,
    pub detail: String,
    pub ok: bool,
    pub from: Option<String>,
    pub to: Option<String>,
    pub counts: Option<Counts>,
    pub hidden: bool,
}

pub fn instant(t: SystemTime) -> Instant {
    let ms = match t.duration_since(SystemTime::UNIX_EPOCH) {
        Ok(d) => d.as_millis() as i64,
        Err(e) => -(e.duration().as_millis() as i64),
    };
    Instant::from_unix_ms(ms)
}

pub fn rfc3339(t: SystemTime) -> String {
    match serde_json::to_value(instant(t)) {
        Ok(serde_json::Value::String(s)) => s,
        _ => String::new(),
    }
}

impl ActRow {
    /// The contract's view: only the rows of engine operations (the page's `summary` and `state` rows are not
    /// an operation).
    pub fn contract(&self) -> Option<Activity> {
        Some(Activity {
            id: self.id,
            at: instant(self.at),
            run: self.run?,
            pair: self.pair?,
            uid: self.uid.clone(),
            flow: self.flow?,
            op: self.kind.op()?,
            title: self.title.clone(),
            detail: self.detail.clone(),
        })
    }
}

const SELECT: &str = "SELECT id, seq, at, updated_at, person, connection, pair, run, uid, flow, op, title, detail, ok, \
     from_name, to_name, counts, hidden FROM activity";

fn row(r: &Row) -> Res<ActRow> {
    let id: Pid = r.get("id");
    let person: Pid = r.get("person");
    let connection: Pid = r.get("connection");
    let pair: Option<Pid> = r.get("pair");
    let run: Option<Pid> = r.get("run");
    let flow: Option<String> = r.get("flow");
    let op: String = r.get("op");
    let counts: Option<String> = r.get("counts");
    Ok(ActRow {
        id: id.0.into(),
        seq: r.get("seq"),
        at: r.get("at"),
        updated_at: r.get("updated_at"),
        person: person.0.into(),
        connection: connection.0.into(),
        pair: pair.map(|p| p.0.into()),
        run: run.map(|p| p.0.into()),
        uid: r.get("uid"),
        flow: flow.as_deref().map(unword).transpose()?,
        kind: unword(&op)?,
        title: r.get("title"),
        detail: r.get("detail"),
        ok: r.get("ok"),
        from: r.get("from_name"),
        to: r.get("to_name"),
        counts: counts
            .as_deref()
            .map(serde_json::from_str)
            .transpose()
            .map_err(|e| Refusal::unavailable(format!("the record: {e}")))?,
        hidden: r.get("hidden"),
    })
}

impl Record {
    pub async fn add_activity(&self, person: &PersonId, new: &NewAct) -> Res<ActRow> {
        let id = ActivityId::mint()?;
        let counts = new
            .counts
            .map(|c| serde_json::to_string(&c).unwrap_or_default());
        let flow = new.flow.map(|f| word(&f));
        let c = self.client().await?;
        let r = c
            .query_one(
                &format!(
                    "INSERT INTO activity (id, at, updated_at, person, connection, pair, run, uid, flow, op, title, \
                     detail, ok, from_name, to_name, counts, hidden) \
                     VALUES ($1, now(), now(), $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15) \
                     RETURNING {}",
                    &SELECT["SELECT ".len()..SELECT.len() - " FROM activity".len()]
                ),
                &[
                    &pid(id),
                    &pid(*person),
                    &pid(new.connection),
                    &new.pair.map(pid),
                    &new.run.map(pid),
                    &new.uid,
                    &flow,
                    &word(&new.kind),
                    &new.title,
                    &new.detail,
                    &new.ok,
                    &new.from,
                    &new.to,
                    &counts,
                    &new.hidden,
                ],
            )
            .await
            .map_err(db_err)?;
        row(&r)
    }

    /// The latest failing row of an item of a pair (an error that has not gone through yet).
    pub async fn open_error(&self, pair: &PairId, uid: &str) -> Res<Option<ActRow>> {
        let c = self.client().await?;
        let r = c
            .query_opt(
                &format!("{SELECT} WHERE pair = $1 AND uid = $2 AND op = 'error' AND ok = false ORDER BY seq DESC LIMIT 1"),
                &[&pid(*pair), &uid],
            )
            .await
            .map_err(db_err)?;
        r.as_ref().map(row).transpose()
    }

    /// Open held-event rows (server-scheduled edits refused to avoid sending cancellation mail).
    pub async fn open_held_events(&self, person: &PersonId) -> Res<Vec<ActRow>> {
        let c = self.client().await?;
        let pat = format!("%{}%", crate::mailsafe::NO_CANCEL_MAIL);
        let rows = c
            .query(
                &format!(
                    "{SELECT} WHERE person = $1 AND pair IS NOT NULL AND uid <> '' \
                     AND op = 'error' AND ok = false AND detail LIKE $2 ORDER BY seq"
                ),
                &[&pid(*person), &pat],
            )
            .await
            .map_err(db_err)?;
        rows.iter().map(row).collect()
    }

    /// Marks held-event rows as resolved once a non-skipped run completes without failing those uids.
    pub async fn resolve_held_events(
        &self,
        pair: &PairId,
        keep_uids: &[String],
    ) -> Res<Vec<ActRow>> {
        let c = self.client().await?;
        let pat = format!("%{}%", crate::mailsafe::NO_CANCEL_MAIL);
        let cols = &SELECT["SELECT ".len()..SELECT.len() - " FROM activity".len()];
        let rows = c
            .query(
                &format!(
                    "UPDATE activity SET ok = true, updated_at = now() \
                     WHERE pair = $1 AND uid <> '' AND op = 'error' AND ok = false \
                     AND detail LIKE $2 AND NOT (uid = ANY($3)) RETURNING {cols}"
                ),
                &[&pid(*pair), &pat, &keep_uids],
            )
            .await
            .map_err(db_err)?;
        rows.iter().map(row).collect()
    }

    /// The failing row of a connection that could not be reached at all (one row, updated while it keeps failing).
    pub async fn open_connection_error(&self, connection: &ConnectionId) -> Res<Option<ActRow>> {
        let c = self.client().await?;
        let r = c
            .query_opt(
                &format!("{SELECT} WHERE connection = $1 AND pair IS NULL AND op = 'error' AND ok = false ORDER BY seq DESC LIMIT 1"),
                &[&pid(*connection)],
            )
            .await
            .map_err(db_err)?;
        r.as_ref().map(row).transpose()
    }

    /// Rewrites a row in place (same id, new content, `updated_at` now).
    pub async fn update_activity(&self, id: &ActivityId, new: &NewAct) -> Res<ActRow> {
        let counts = new
            .counts
            .map(|c| serde_json::to_string(&c).unwrap_or_default());
        let flow = new.flow.map(|f| word(&f));
        let c = self.client().await?;
        let r = c
            .query_one(
                &format!(
                    "UPDATE activity SET updated_at = now(), run = $2, flow = $3, op = $4, title = $5, detail = $6, \
                     ok = $7, from_name = $8, to_name = $9, counts = $10 WHERE id = $1 RETURNING {}",
                    &SELECT["SELECT ".len()..SELECT.len() - " FROM activity".len()]
                ),
                &[
                    &pid(*id),
                    &new.run.map(pid),
                    &flow,
                    &word(&new.kind),
                    &new.title,
                    &new.detail,
                    &new.ok,
                    &new.from,
                    &new.to,
                    &counts,
                ],
            )
            .await
            .map_err(db_err)?;
        row(&r)
    }

    /// The title an item had at its last row (a removed item is gone from both sides).
    pub async fn last_title(&self, pair: &PairId, uid: &str) -> Res<Option<String>> {
        let c = self.client().await?;
        let r = c
            .query_opt(
                "SELECT title FROM activity WHERE pair = $1 AND uid = $2 AND title <> '' AND op <> 'error' \
                 ORDER BY seq DESC LIMIT 1",
                &[&pid(*pair), &uid],
            )
            .await
            .map_err(db_err)?;
        Ok(r.map(|r| r.get(0)))
    }

    pub async fn activity_seq(&self, person: &PersonId, id: &ActivityId) -> Res<Option<i64>> {
        let c = self.client().await?;
        let r = c
            .query_opt(
                "SELECT seq FROM activity WHERE id = $1 AND person = $2",
                &[&pid(*id), &pid(*person)],
            )
            .await
            .map_err(db_err)?;
        Ok(r.map(|r| r.get(0)))
    }

    /// The person's rows after `seq`, oldest first; hidden items are left out. `engine_only` keeps the contract's
    /// view (operations only).
    pub async fn activity_after(
        &self,
        person: &PersonId,
        after: i64,
        limit: usize,
        engine_only: bool,
    ) -> Res<Vec<ActRow>> {
        let c = self.client().await?;
        let filter = if engine_only {
            "AND op NOT IN ('summary', 'state') AND pair IS NOT NULL AND run IS NOT NULL"
        } else {
            ""
        };
        let rows = c
            .query(
                &format!(
                    "{SELECT} WHERE person = $1 AND seq > $2 AND NOT hidden {filter} ORDER BY seq LIMIT $3"
                ),
                &[&pid(*person), &after, &(limit as i64)],
            )
            .await
            .map_err(db_err)?;
        rows.iter().map(row).collect()
    }

    /// Rows changed after the given time (a row updated in place is sent again).
    pub async fn activity_changed_since(
        &self,
        person: &PersonId,
        since: SystemTime,
    ) -> Res<Vec<ActRow>> {
        let c = self.client().await?;
        let rows = c
            .query(
                &format!(
                    "{SELECT} WHERE person = $1 AND updated_at >= $2 AND NOT hidden ORDER BY seq"
                ),
                &[&pid(*person), &since],
            )
            .await
            .map_err(db_err)?;
        rows.iter().map(row).collect()
    }

    pub async fn activity_row(&self, id: &ActivityId) -> Res<Option<ActRow>> {
        let c = self.client().await?;
        let r = c
            .query_opt(&format!("{SELECT} WHERE id = $1"), &[&pid(*id)])
            .await
            .map_err(db_err)?;
        r.as_ref().map(row).transpose()
    }
}

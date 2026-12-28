//! Declaration and discovery into the record (S5, S7, D4).
//!
//! `apply` makes the people, their own calendars and, for every declared external account, a connection
//! that arrives `proposed` (nothing runs before Confirm). `reconcile` turns what discovery saw at both
//! servers into pairs: an imported calendar of theirs is paired with the calendar of ours that has the
//! same name (or the `match` the person declared), else with a new calendar of ours; a calendar that
//! appears later becomes a proposed pair; one that vanishes stops its pair with the reason. A declared
//! pair is locked and carries its `why`; a declared "never" is a pair `off`.
//! Nothing here deletes anything.

use cal::convention::external::External;
use cal::id::{ConnectionId, PairId, PersonId};
use cal::slots::g::{ConnectionState, Direction, Origin, PairState};

use crate::decl::{Declaration, ExternalDecl, slug};
use crate::engine::{DiscCal, Discovered};
use crate::record::{CalRow, ConnRow, NewConnection, NewPair, PairRow, Record, Res};
use crate::vengine::norm_href;

/// What `apply` did.
#[derive(Debug, Default)]
pub struct Applied {
    pub people: Vec<(String, PersonId)>,
    /// Connections made `proposed` from the declaration.
    pub made: Vec<ConnectionId>,
    /// Connections of the record that the declaration no longer names (kept, never deleted).
    pub unnamed: Vec<ConnectionId>,
}

/// Where each person's calendars live on our server, and where a connection's secret is kept.
pub trait Places {
    /// The absolute path of the person's calendar home, ending in `/`.
    fn home(&self, person: &str) -> String;
    /// The reference to the secret of an external account (never the secret).
    fn credential(&self, person: &str, key: &str) -> Option<External>;
}

pub async fn apply(rec: &Record, decl: &Declaration, places: &impl Places) -> Res<Applied> {
    let mut out = Applied::default();
    for (name, p) in &decl.people {
        let person = rec.person(name).await?;
        out.people.push((name.clone(), person));
        let home = places.home(name);
        for own in &p.own {
            let s = slug(own);
            if s.is_empty() {
                continue;
            }
            rec.add_our_calendar(&person, own, &format!("{home}{s}/"), "own", false)
                .await?;
        }
        let mut named = Vec::new();
        for (key, e) in &p.external {
            let credential = places.credential(name, key);
            let url = e.address();
            let conn = match rec
                .connection_by_login(&person, e.provider, &e.login)
                .await?
            {
                Some(c) => {
                    rec.update_connection_decl(
                        &c.id,
                        credential.as_ref(),
                        url.as_deref(),
                        Some(key),
                    )
                    .await?;
                    c
                }
                None => {
                    let c = rec
                        .insert_connection(&NewConnection {
                            person: &person,
                            provider: e.provider,
                            login: &e.login,
                            credential: credential.as_ref(),
                            url: url.as_deref(),
                            key: Some(key),
                            state_by: "declaration",
                            pairs: &[],
                        })
                        .await?;
                    out.made.push(c.id);
                    c
                }
            };
            named.push(conn.id);
        }
        for c in rec.connections(&person).await? {
            if c.key.is_some() && !named.contains(&c.id) {
                out.unnamed.push(c.id);
            }
        }
    }
    Ok(out)
}

/// What reconciling changed, for the caller to report (activity rows, the page).
#[derive(Debug, Default)]
pub struct Reconciled {
    /// Pairs proposed (a calendar of theirs found that no pair holds).
    pub proposed: Vec<PairId>,
    /// Declared pairs that went live at once under a live connection (D4).
    pub declared_live: Vec<PairId>,
    /// Pairs whose calendar of theirs vanished: now `stopped` (S5).
    pub vanished: Vec<PairId>,
    /// Declared pairs the declaration no longer holds: back to `ticked` (kept).
    pub undeclared: Vec<PairId>,
    /// Things the person should know (a declared pair whose calendar is not at theirs yet).
    pub notes: Vec<String>,
}

fn same(a: &str, b: &str) -> bool {
    a.trim().eq_ignore_ascii_case(b.trim())
}

fn base_name(href: &str) -> String {
    href.trim_end_matches('/')
        .rsplit('/')
        .next()
        .unwrap_or(href)
        .to_owned()
}

/// Whether a calendar address lies under the person's calendar home, without the spelling of the percent
/// escapes (`norm_href` drops the trailing slash, so it is put back: `/a/x` is not under `/a/xy/`).
fn in_home(href: &str, home: &str) -> bool {
    format!("{}/", norm_href(href)).starts_with(&format!("{}/", norm_href(home)))
}

/// `home` is the absolute path of the person's calendar home on our server.
pub async fn reconcile(
    rec: &Record,
    conn: &ConnRow,
    ext: Option<&ExternalDecl>,
    home: &str,
    seen: &Discovered,
) -> Res<Reconciled> {
    let mut out = Reconciled::default();
    let person = conn.person;

    // ours: every calendar our server holds that holds events
    let existing_ours = rec.our_calendars(&person).await?;
    for c in &seen.ours {
        // the server may spell an @ as %40 or not; the home is built by us, the hrefs come from the server
        let kind = if in_home(&c.href, home) {
            "own"
        } else {
            "shared"
        };
        if let Some(prev) = existing_ours
            .iter()
            .find(|o| norm_href(&o.url) == norm_href(&c.href))
        {
            if prev.url != c.href || prev.name != c.name || prev.kind != kind || !prev.created {
                rec.update_calendar_spelling(&prev.id, &c.href, &c.name, kind, true)
                    .await?;
            }
        } else {
            rec.add_our_calendar(&person, &c.name, &c.href, kind, true)
                .await?;
        }
    }
    // theirs: what the provider holds now
    let existing_theirs = rec.theirs_calendars(&conn.id).await?;
    let mut urls = Vec::new();
    for t in &seen.theirs {
        if let Some(prev) = existing_theirs
            .iter()
            .find(|o| norm_href(&o.url) == norm_href(&t.href))
        {
            if prev.url != t.href || prev.name != t.name || !prev.seen {
                rec.update_calendar_spelling(&prev.id, &t.href, &t.name, &prev.kind, prev.created)
                    .await?;
            }
        } else {
            rec.upsert_theirs(&person, &conn.id, &t.href, &t.name)
                .await?;
        }
        urls.push(t.href.clone());
    }
    rec.set_theirs_seen(&conn.id, &urls).await?;

    let mut ours = rec.our_calendars(&person).await?;
    let mut pairs = rec.pairs_of(&conn.id).await?;
    let mut carried = false;
    for p in &pairs {
        if let Some(t) = seen
            .theirs
            .iter()
            .find(|t| norm_href(&t.href) == norm_href(&p.theirs.value))
            && (p.theirs.value != t.href || p.theirs_name != t.name)
        {
            rec.update_pair_theirs_spelling(&p.id, &t.href, &t.name)
                .await?;
            carried = true;
        }
    }
    if carried {
        pairs = rec.pairs_of(&conn.id).await?;
    }

    // vanished: the calendar of theirs is gone (nothing is deleted anywhere)
    let norm_urls: Vec<String> = urls.iter().map(|u| norm_href(u)).collect();
    for p in &pairs {
        let gone = !norm_urls.contains(&norm_href(&p.theirs.value));
        if gone
            && !seen.theirs.is_empty()
            && matches!(p.state, PairState::Live | PairState::Held)
            && rec
                .set_pair_state_if_on(
                    &p.id,
                    p.state,
                    PairState::Stopped,
                    Some("the calendar is gone at the provider; nothing was removed"),
                )
                .await?
        {
            out.vanished.push(p.id);
        }
    }

    // a partner of ours for a calendar of theirs: the declared match, the same name, or a new calendar
    async fn partner(
        rec: &Record,
        person: &PersonId,
        home: &str,
        ours: &mut Vec<CalRow>,
        wanted: &str,
    ) -> Res<CalRow> {
        if let Some(c) = ours
            .iter()
            .find(|c| same(&c.name, wanted) || same(&base_name(&c.url), wanted))
        {
            return Ok(c.clone());
        }
        let name = wanted.trim().to_lowercase();
        let s = slug(&name);
        let made = rec
            .add_our_calendar(person, &name, &format!("{home}{s}/"), "own", false)
            .await?;
        ours.push(made.clone());
        Ok(made)
    }
    fn has_pair(pairs: &[PairRow], theirs: &DiscCal) -> bool {
        pairs
            .iter()
            .any(|p| norm_href(&p.theirs.value) == norm_href(&theirs.href))
    }

    // declared pairs first: they carry a reason and are locked
    let declared: Vec<_> = ext.map(|e| e.pairs.clone()).unwrap_or_default();
    let mut kept = Vec::new();
    for dp in &declared {
        let Some(t) = seen.theirs.iter().find(|t| same(&t.name, &dp.theirs)) else {
            out.notes.push(format!(
                "declared pair {} and {}: there is no calendar {:?} at the provider (yet)",
                dp.ours, dp.theirs, dp.theirs
            ));
            continue;
        };
        let mine = partner(rec, &person, home, &mut ours, &dp.ours).await?;
        let state = match (dp.direction, conn.state) {
            (Direction::Off, _) => PairState::Off,
            (_, ConnectionState::Proposed) => PairState::Proposed,
            (_, ConnectionState::Live) => PairState::Live,
            (_, ConnectionState::Stopped) => PairState::Stopped,
        };
        match pairs
            .iter()
            .find(|p| norm_href(&p.theirs.value) == norm_href(&t.href))
        {
            Some(p) => {
                kept.push(p.id);
                if p.origin != Origin::Declared
                    || p.why.as_deref() != Some(dp.why.as_str())
                    || p.direction != dp.direction
                {
                    // a pair somebody ticked is now declared: the declaration wins (off leaves held too)
                    let state = if p.state == PairState::Held && dp.direction != Direction::Off {
                        PairState::Held
                    } else {
                        state
                    };
                    rec.redeclare_pair(&p.id, p.state, dp.direction, state, &dp.why)
                        .await?;
                    // `conn` was read before the servers were asked: a Stop may have come since
                    rec.settle_pair(&p.id).await?;
                }
            }
            None => {
                let new = rec
                    .insert_pair(
                        &person,
                        &conn.id,
                        &NewPair {
                            ours: mine.id,
                            theirs: External::new("caldav", "calendar", &t.href)?,
                            theirs_name: t.name.clone(),
                            direction: dp.direction,
                            origin: Origin::Declared,
                            state,
                            why: Some(dp.why.clone()),
                        },
                    )
                    .await?;
                kept.push(new.id);
                rec.settle_pair(&new.id).await?;
                if rec.pair(&new.id).await?.state == PairState::Live {
                    out.declared_live.push(new.id);
                }
            }
        }
    }
    // a declared pair the declaration no longer holds returns to ticked (kept, reported)
    for p in &pairs {
        if p.origin == Origin::Declared && !kept.contains(&p.id) && ext.is_some() {
            rec.undeclare_pair(&p.id).await?;
            out.undeclared.push(p.id);
        }
    }
    pairs = rec.pairs_of(&conn.id).await?;

    // proposals: every other calendar of theirs, when the declaration (or the default) imports it
    for t in &seen.theirs {
        if has_pair(&pairs, t) {
            continue;
        }
        let selected = ext.is_none_or(|e| e.import.has(&t.name));
        let matched = ext.and_then(|e| {
            e.matches
                .iter()
                .find(|(k, _)| same(k, &t.name))
                .map(|(_, v)| v.clone())
        });
        let wanted = match matched {
            Some(None) => continue, // declared never
            Some(Some(o)) => o,
            None if selected => t.name.clone(),
            None => continue,
        };
        let mine = partner(rec, &person, home, &mut ours, &wanted).await?;
        if pairs.iter().any(|p| p.ours == mine.id) {
            out.notes.push(format!(
                "calendar {:?} of theirs not paired: our calendar {:?} is paired already",
                t.name, mine.name
            ));
            continue;
        }
        let new = rec
            .insert_pair(
                &person,
                &conn.id,
                &NewPair {
                    ours: mine.id,
                    theirs: External::new("caldav", "calendar", &t.href)?,
                    theirs_name: t.name.clone(),
                    direction: Direction::Both,
                    origin: Origin::Proposed,
                    state: PairState::Proposed,
                    why: None,
                },
            )
            .await?;
        out.proposed.push(new.id);
        pairs.push(rec.pair(&new.id).await?);
    }
    Ok(out)
}

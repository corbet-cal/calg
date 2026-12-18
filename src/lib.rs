//! calg: makes the Keeper sync app (keeper.sh, the `/api/v1` interface with a `kpr_` API token) hold a
//! declaration of which calendars are copied into which, and reports drift.
//!
//! Rules the code keeps (each one is tested against a fake Keeper in `tests/`):
//! * It manages only what the declaration names. Calendars, settings and mappings it does not name are
//!   never touched, and nothing is ever deleted: a mapping that exists but is not declared is only reported.
//! * `check` changes nothing. `apply` is the only writer, and a second `apply` changes nothing.
//! * Keeper replaces the whole destination list of a source when asked to set it; calg therefore always sends
//!   the union of what exists and what is declared, so a mapping somebody made in the web interface survives.
//! * Only the settings keys a declaration names are written, one request per calendar with only the keys whose
//!   value differs.
//! * A declared PAIR (one calendar of our server, one calendar of a provider, synced both ways) makes the two
//!   rules A to B and B to A. Keeper itself never copies a copy (its copies carry an id that its own ingest skips),
//!   so a pair is safe; calg keeps a structural guard on top: a calendar belongs to at most ONE pair, the two sides
//!   are in two different accounts, a pair calendar is in no one-way rule, and in the one-way `mappings` a
//!   calendar may still not be both a source and a destination.
//! * `only` limits an `apply` or `check` to one named pair (the first live test of a new setup), and resolves only
//!   that pair's two calendars.

pub mod activity;
pub mod auth;
pub mod b64;
pub mod components;
pub mod dav;
pub mod decl;
pub mod declare;
pub mod engine;
pub mod gateway;
pub mod grants;
pub mod http;
pub mod jwt;
pub mod mailsafe;
pub mod page;
pub mod push;
pub mod record;
pub mod serve;
pub mod service;
pub mod vengine;
pub mod view;

use anyhow::{Context, Result, anyhow, bail};
use serde::Deserialize;
use serde_json::{Map, Value, json};
use std::collections::{BTreeMap, BTreeSet};

/// Keeper's own per-calendar settings that a declaration may set (the PATCH body of
/// `/api/v1/calendars/{id}/settings` in Keeper 2.34). `name` is deliberately absent: a calendar is recognised
/// by its name, so a declaration never renames one.
const BOOL_KEYS: &[&str] = &[
    "excludeAllDayEvents",
    "excludeEventDescription",
    "excludeEventLocation",
    "excludeEventName",
    "excludeFocusTime",
    "excludeFreeEvents",
    "excludeOutOfOffice",
    "includeInIcalFeed",
    "treatFullDayTimedEventsAsAllDay",
    "markEventsAsPrivate",
    "disableEventReminders",
];
const STRING_KEYS: &[&str] = &["customEventName", "syncHistoricRange", "syncFutureRange"];
const LIST_KEYS: &[&str] = &["excludeAvailabilities", "excludeTitleKeywords"];

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AccountDecl {
    /// Keeper's provider key: `caldav`, `icloud` or `fastmail`.
    pub provider: String,
    /// The login Keeper shows for the account (the address or user name it was connected with).
    pub login: String,
}

/// Picks calendars of one declared account: one by name, or every calendar of the account minus `except`.
#[derive(Debug, Deserialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct Selector {
    pub account: String,
    #[serde(default)]
    pub calendar: Option<String>,
    #[serde(default)]
    pub except: Vec<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SettingsDecl {
    pub account: String,
    #[serde(default)]
    pub calendar: Option<String>,
    #[serde(default)]
    pub except: Vec<String>,
    pub set: BTreeMap<String, Value>,
}

impl SettingsDecl {
    pub fn selector(&self) -> Selector {
        Selector {
            account: self.account.clone(),
            calendar: self.calendar.clone(),
            except: self.except.clone(),
        }
    }
}

/// One side of a pair: a calendar of a declared account, by name.
#[derive(Debug, Deserialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct Side {
    pub account: String,
    pub calendar: String,
}

/// A calendar of our server and the calendar of a provider that has the same purpose, synced both ways.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PairDecl {
    /// Short name of the pair (`admin`, `focus`), unique; `--only NAME` limits a run to this pair.
    pub name: String,
    pub server: Side,
    pub provider: Side,
    /// Keeper settings written on BOTH calendars of the pair (each one is the source of its own copies).
    #[serde(default)]
    pub set: BTreeMap<String, Value>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MappingDecl {
    pub from: Selector,
    pub to: Vec<Selector>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Declaration {
    /// The person whose Keeper login (API token) this declaration is for; shown in the report, nothing else.
    #[serde(default)]
    pub user: Option<String>,
    pub accounts: BTreeMap<String, AccountDecl>,
    #[serde(default)]
    pub settings: Vec<SettingsDecl>,
    #[serde(default)]
    pub pairs: Vec<PairDecl>,
    #[serde(default)]
    pub mappings: Vec<MappingDecl>,
}

fn check_set(set: &BTreeMap<String, Value>) -> Result<()> {
    for (k, v) in set {
        let ok = if BOOL_KEYS.contains(&k.as_str()) {
            v.is_boolean()
        } else if STRING_KEYS.contains(&k.as_str()) {
            v.is_string()
        } else if LIST_KEYS.contains(&k.as_str()) {
            v.as_array().is_some_and(|a| a.iter().all(Value::is_string))
        } else {
            bail!("setting {k} is not one Keeper accepts (or one a declaration may set)");
        };
        if !ok {
            bail!("setting {k} has the wrong type");
        }
    }
    Ok(())
}

/// Parse and validate a declaration, filling `@NAME@` placeholders from `values` (a login that is private
/// stays out of the repository). An unfilled placeholder is an error.
pub fn load_declaration(json: &str, values: &BTreeMap<String, String>) -> Result<Declaration> {
    let mut text = json.to_string();
    for (k, v) in values {
        let quoted = serde_json::to_string(v)?;
        // the value is substituted inside a JSON string, so escape it the way JSON does
        text = text.replace(&format!("@{k}@"), &quoted[1..quoted.len() - 1]);
    }
    // an `@NAME@` left over is an error; an `@` inside an address is not a placeholder
    let mut from = 0;
    while let Some(i) = text[from..].find('@') {
        let start = from + i + 1;
        if let Some(j) = text[start..].find('@') {
            let name = &text[start..start + j];
            if !name.is_empty()
                && name
                    .chars()
                    .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_')
            {
                bail!("placeholder @{name}@ has no value (--set-file {name}=PATH)");
            }
        }
        from = start;
    }
    let d: Declaration = serde_json::from_str(&text).context("reading the declaration")?;
    for s in &d.settings {
        check_set(&s.set)?;
    }
    check_pairs(&d)?;
    let selectors: Vec<Selector> = d
        .settings
        .iter()
        .map(SettingsDecl::selector)
        .chain(d.mappings.iter().map(|m| m.from.clone()))
        .chain(d.mappings.iter().flat_map(|m| m.to.iter().cloned()))
        .collect();
    for s in &selectors {
        if !d.accounts.contains_key(&s.account) {
            bail!(
                "selector names the account {:?}, which is not declared",
                s.account
            );
        }
    }
    for m in &d.mappings {
        if m.to.is_empty() {
            bail!("a mapping needs at least one destination");
        }
    }
    Ok(d)
}

/// The static rules of pairs: names are unique, both accounts declared and different, a calendar is in one pair
/// only, and no pair calendar is also named by a one-way mapping.
fn check_pairs(d: &Declaration) -> Result<()> {
    let mut names = BTreeSet::new();
    let mut used: BTreeSet<(String, String)> = BTreeSet::new();
    for p in &d.pairs {
        if p.name.is_empty() || !names.insert(p.name.clone()) {
            bail!("pair name {:?} is empty or used twice", p.name);
        }
        check_set(&p.set).with_context(|| format!("pair {}", p.name))?;
        for side in [&p.server, &p.provider] {
            if !d.accounts.contains_key(&side.account) {
                bail!(
                    "pair {} names the account {:?}, which is not declared",
                    p.name,
                    side.account
                );
            }
            if !used.insert((side.account.clone(), side.calendar.clone())) {
                bail!(
                    "pair {}: calendar {:?} of {:?} is already in another pair (a calendar has ONE partner)",
                    p.name,
                    side.calendar,
                    side.account
                );
            }
        }
        if p.server.account == p.provider.account {
            bail!(
                "pair {}: both sides are in the account {:?}; a pair joins our server and a provider",
                p.name,
                p.server.account
            );
        }
    }
    for m in &d.mappings {
        for sel in std::iter::once(&m.from).chain(m.to.iter()) {
            for (a, c) in &used {
                if *a == sel.account
                    && (sel.calendar.as_deref() == Some(c.as_str())
                        || (sel.calendar.is_none() && !sel.except.contains(c)))
                {
                    bail!(
                        "calendar {c:?} of {a:?} is in a pair and also in a one-way mapping; a pair calendar is in no other rule"
                    );
                }
            }
        }
    }
    Ok(())
}

/// Keeper's `/api/v1` over HTTP with a bearer API token.
pub struct Client {
    base: String,
    token: String,
    agent: ureq::Agent,
}

impl Client {
    pub fn new(base: &str, token: &str) -> Client {
        Client {
            base: base.trim_end_matches('/').to_string(),
            token: token.to_string(),
            // Error statuses come back as responses: `call` reads the body of a refusal to name it.
            agent: ureq::Agent::config_builder()
                .timeout_global(Some(std::time::Duration::from_secs(30)))
                .user_agent("calg/0.1")
                .http_status_as_error(false)
                .build()
                .into(),
        }
    }

    fn call(&self, method: &str, path: &str, body: Option<&Value>) -> Result<Value> {
        let req = ureq::http::Request::builder()
            .method(method)
            .uri(format!("{}{}", self.base, path))
            .header("Authorization", format!("Bearer {}", self.token));
        let res = match body {
            Some(b) => self.agent.run(
                req.header("Content-Type", "application/json")
                    .body(b.to_string())?,
            ),
            None => self.agent.run(req.body(())?),
        };
        match res {
            Ok(mut r) => {
                let code = r.status().as_u16();
                let t = r.body_mut().read_to_string().unwrap_or_default();
                if r.status().is_client_error() || r.status().is_server_error() {
                    bail!(
                        "{method} {path} answered {code}: {}",
                        t.chars().take(200).collect::<String>()
                    )
                }
                if t.trim().is_empty() {
                    Ok(Value::Null)
                } else {
                    Ok(serde_json::from_str(&t).unwrap_or(Value::Null))
                }
            }
            Err(e) => Err(anyhow!("{method} {path}: {e}")),
        }
    }

    fn get(&self, path: &str) -> Result<Value> {
        self.call("GET", path, None)
    }
}

pub struct Options {
    /// Only report; write nothing.
    pub check: bool,
    /// Limit the run to the pair of this name: only its two calendars are resolved, and nothing else is
    /// read or written (no account-wide settings, no one-way mappings).
    pub only: Option<String>,
}

#[derive(Default, Debug)]
pub struct Report {
    /// Differences found (check) or made (apply), one line each.
    pub changes: Vec<String>,
    /// Things seen and left alone.
    pub notices: Vec<String>,
}

struct Cal {
    id: String,
    name: String,
    account: String,
}

fn s(v: &Value, k: &str) -> String {
    v.get(k).and_then(Value::as_str).unwrap_or("").to_string()
}

fn lower(x: &str) -> String {
    x.to_lowercase()
}

/// Resolve a selector to calendar ids; a missing account or calendar is an error.
fn resolve(sel: &Selector, d: &Declaration, cals: &[Cal]) -> Result<Vec<(String, String)>> {
    let login = lower(&d.accounts[&sel.account].login);
    let of_account: Vec<&Cal> = cals.iter().filter(|c| lower(&c.account) == login).collect();
    let out: Vec<(String, String)> = match &sel.calendar {
        Some(n) => {
            let hit: Vec<&&Cal> = of_account.iter().filter(|c| &c.name == n).collect();
            match hit.len() {
                0 => bail!(
                    "account {:?} has no calendar named {n:?}; it has: {}",
                    sel.account,
                    of_account
                        .iter()
                        .map(|c| c.name.as_str())
                        .collect::<Vec<_>>()
                        .join(", ")
                ),
                1 => vec![(hit[0].id.clone(), hit[0].name.clone())],
                _ => bail!(
                    "account {:?} has several calendars named {n:?}",
                    sel.account
                ),
            }
        }
        None => of_account
            .iter()
            .filter(|c| !sel.except.contains(&c.name))
            .map(|c| (c.id.clone(), c.name.clone()))
            .collect(),
    };
    if out.is_empty() {
        bail!("selector on account {:?} matches no calendar", sel.account);
    }
    Ok(out)
}

/// Make Keeper hold the declaration (or, with `check`, list the difference).
pub fn run(api: &Client, d: &Declaration, opt: Options) -> Result<Report> {
    let mut rep = Report::default();

    // 1. The accounts must exist as declared (they are connected in Keeper's own screens; calg never creates one).
    let accounts = api.get("/api/v1/accounts")?;
    let accounts = accounts
        .as_array()
        .context("accounts: an array was expected")?;
    for (key, a) in &d.accounts {
        let hits: Vec<&Value> = accounts
            .iter()
            .filter(|x| {
                s(x, "provider") == a.provider
                    && [s(x, "accountIdentifier"), s(x, "email")]
                        .iter()
                        .any(|v| !v.is_empty() && lower(v) == lower(&a.login))
            })
            .collect();
        if hits.len() != 1 {
            let seen: Vec<String> = accounts
                .iter()
                .map(|x| format!("{}:{}", s(x, "provider"), s(x, "accountIdentifier")))
                .collect();
            bail!(
                "declared account {key:?} ({}:{}) matched {} Keeper accounts (Keeper has: {}); connect it in the web interface first",
                a.provider,
                a.login,
                hits.len(),
                seen.join(", ")
            );
        }
        if hits[0]
            .get("needsReauthentication")
            .and_then(Value::as_bool)
            == Some(true)
        {
            rep.notices.push(format!(
                "account {key:?} needs its sign-in renewed in the web interface"
            ));
        }
    }

    // 2. Calendars, mappings.
    let list = api.get("/api/v1/calendars")?;
    let cals: Vec<Cal> = list
        .as_array()
        .context("calendars: an array was expected")?
        .iter()
        .map(|c| Cal {
            id: s(c, "id"),
            name: s(c, "name"),
            account: s(c, "account"),
        })
        .collect();
    let name_of = |id: &str| -> String {
        cals.iter()
            .find(|c| c.id == id)
            .map_or_else(|| id.to_string(), |c| format!("{} ({})", c.name, c.account))
    };
    let mapped = api.get("/api/v1/mappings")?;
    let mut have: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for m in mapped
        .get("mappings")
        .and_then(Value::as_array)
        .context("mappings: unexpected answer")?
    {
        have.entry(s(m, "sourceCalendarId"))
            .or_default()
            .insert(s(m, "destinationCalendarId"));
    }

    // 3. Resolve everything before the first write, so a typo changes nothing.
    let only = opt.only.as_deref();
    if let Some(o) = only
        && !d.pairs.iter().any(|p| p.name == o)
    {
        bail!(
            "--only {o:?} names no declared pair; the pairs are: {}",
            d.pairs
                .iter()
                .map(|p| p.name.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        );
    }
    let mut wanted: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    // what each calendar must hold, merged from the account-wide blocks and from its pair
    let mut declared: BTreeMap<String, BTreeMap<String, Value>> = BTreeMap::new();
    let mut merge = |id: &str, set: &BTreeMap<String, Value>, who: &str| -> Result<()> {
        let slot = declared.entry(id.to_string()).or_default();
        for (k, v) in set {
            if let Some(prev) = slot.get(k)
                && prev != v
            {
                bail!("{who}: setting {k} of {id} is declared twice with different values");
            }
            slot.insert(k.clone(), v.clone());
        }
        Ok(())
    };

    for p in d.pairs.iter().filter(|p| only.is_none_or(|o| o == p.name)) {
        let one = |side: &Side| -> Result<(String, String)> {
            let sel = Selector {
                account: side.account.clone(),
                calendar: Some(side.calendar.clone()),
                except: vec![],
            };
            Ok(resolve(&sel, d, &cals)
                .with_context(|| format!("pair {}", p.name))?
                .remove(0))
        };
        let (sid, _) = one(&p.server)?;
        let (pid, _) = one(&p.provider)?;
        if sid == pid {
            bail!("pair {}: both sides are the same calendar", p.name);
        }
        // the two rules of the pair: Keeper's PUT takes them as two separate calls
        wanted.entry(sid.clone()).or_default().insert(pid.clone());
        wanted.entry(pid.clone()).or_default().insert(sid.clone());
        merge(&sid, &p.set, &format!("pair {}", p.name))?;
        merge(&pid, &p.set, &format!("pair {}", p.name))?;
    }

    if only.is_none() {
        // One-way rules (a source and a destination that are never both): the old guard stays for these.
        let mut oneway: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        for m in &d.mappings {
            let from = resolve(&m.from, d, &cals)?;
            let mut to = Vec::new();
            for t in &m.to {
                to.extend(resolve(t, d, &cals)?);
            }
            for (sid, _) in &from {
                for (did, _) in &to {
                    if sid == did {
                        bail!("a calendar cannot be copied into itself ({})", name_of(sid));
                    }
                    oneway.entry(sid.clone()).or_default().insert(did.clone());
                }
            }
        }
        // Echo guard: in one-way rules a destination must never also be a source, or copies would be copied on.
        // (A declared pair is the one place where a calendar is both; Keeper keeps those apart by event id.)
        let dests: BTreeSet<&String> = oneway.values().flatten().collect();
        for sid in oneway.keys() {
            if dests.contains(sid) {
                bail!(
                    "echo guard: {} is both a source and a destination in the one-way mappings; declare the two calendars as a pair, or use a separate calendar for the copies",
                    name_of(sid)
                );
            }
        }
        for (sid, ds) in oneway {
            if wanted.contains_key(&sid) || ds.iter().any(|x| wanted.contains_key(x)) {
                bail!(
                    "{} is in a pair and also in a one-way mapping; a pair calendar is in no other rule",
                    name_of(&sid)
                );
            }
            wanted.entry(sid).or_default().extend(ds);
        }
        for sd in &d.settings {
            for (id, _) in resolve(&sd.selector(), d, &cals)? {
                merge(&id, &sd.set, "settings")?;
            }
        }
    }

    let mut settings_plan: Vec<(String, Map<String, Value>)> = Vec::new();
    for (id, want_set) in &declared {
        let now = api.get(&format!("/api/v1/calendars/{id}/settings"))?;
        let mut diff = Map::new();
        for (k, want) in want_set {
            let cur = now.get(k).cloned().unwrap_or(Value::Null);
            if !same(&cur, want) {
                rep.changes.push(format!(
                    "settings of {}: {k} is {cur}, declared {want}",
                    name_of(id)
                ));
                diff.insert(k.clone(), want.clone());
            }
        }
        if !diff.is_empty() {
            settings_plan.push((id.clone(), diff));
        }
    }
    let mut mapping_plan: Vec<(String, Vec<String>)> = Vec::new();
    for (sid, want) in &wanted {
        let cur = have.get(sid).cloned().unwrap_or_default();
        let missing: Vec<&String> = want.difference(&cur).collect();
        for m in &missing {
            rep.changes.push(format!(
                "mapping missing: {} -> {}",
                name_of(sid),
                name_of(m)
            ));
        }
        for extra in cur.difference(want) {
            rep.notices.push(format!(
                "mapping not declared, left alone: {} -> {}",
                name_of(sid),
                name_of(extra)
            ));
        }
        if !missing.is_empty() {
            // Keeper replaces the whole list: send what exists plus what is declared.
            let all: BTreeSet<&String> = cur.iter().chain(want.iter()).collect();
            mapping_plan.push((sid.clone(), all.into_iter().cloned().collect()));
        }
    }

    // 4. Write (apply only). Settings first, so a copy is made with the declared fields from its first run.
    if !opt.check {
        for (id, diff) in &settings_plan {
            api.call(
                "PATCH",
                &format!("/api/v1/calendars/{id}/settings"),
                Some(&Value::Object(diff.clone())),
            )
            .with_context(|| format!("setting {}", name_of(id)))?;
        }
        for (id, all) in &mapping_plan {
            api.call(
                "PUT",
                &format!("/api/v1/calendars/{id}/destinations"),
                Some(&json!({ "calendarIds": all })),
            )
            .with_context(|| format!("mapping from {}", name_of(id)))?;
        }
    }
    Ok(rep)
}

fn same(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Array(x), Value::Array(y)) => {
            let xs: BTreeSet<String> = x.iter().map(Value::to_string).collect();
            let ys: BTreeSet<String> = y.iter().map(Value::to_string).collect();
            xs == ys
        }
        _ => a == b,
    }
}

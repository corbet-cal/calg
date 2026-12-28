//! THE MAIL RULE (E8): the sync is never a scheduling agent.
//!
//! A calendar server that schedules (RFC 6638) mails the attendees of an event when it is written: an
//! invitation on add, an update on change, a cancellation on removal, and replies when the account is an
//! attendee. calg copies events between two servers verbatim; unless told otherwise our server would mail
//! people about every copy. The rule, proven by `tests/e2e` against Stalwart with a mail sink:
//!
//! * every event calg writes to EITHER side carries `SCHEDULE-AGENT=CLIENT` on every `ATTENDEE` and on the
//!   `ORGANIZER` line (the server does not schedule for it): this module, the wrapper around the storage.
//!   One exception: a change over an event the server already schedules leaves its `ORGANIZER` as it is
//!   (see `update_item`);
//! * every DELETE carries `Schedule-Reply: F`: `dav::Guard`.
//!
//! The wrapper rewrites on reading too, so both sides' copies are compared in the same form: an event the
//! provider holds without the parameter and the copy we wrote with it count as the same event. (The
//! parameter does travel to the provider with the next write of a changed event; both copies then say
//! "the server does not schedule this", and the person's own client still schedules when they edit.)
//!
//! The rewrite is idempotent and touches nothing else: an event with no attendee and no organiser is
//! returned unchanged, and the `ATTENDEE` of a `VALARM` (an e-mail reminder) is left alone.

use std::{
    borrow::Cow,
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::{Arc, Mutex, atomic::Ordering},
};

use async_trait::async_trait;
use vstorage::{
    CollectionId, ErrorKind, Etag, Href, ItemKind, Result,
    base::{
        Collection, CollectionChanges, CreateItemOptions, FetchedItem, FetchedProperty, Item,
        ItemHash, ItemVersion, Storage,
    },
    disco::{DiscoveredCollection, Discovery},
    property::Property,
    watch::StorageMonitor,
};

use crate::dav::Tap;

const PARAM: &str = "SCHEDULE-AGENT";

/// Unfolds one logical content line: the physical lines joined, the folding removed.
fn unfold<'a>(physical: &[&'a str]) -> Cow<'a, str> {
    if physical.len() == 1 {
        return Cow::Borrowed(physical[0]);
    }
    let mut s = String::new();
    for (i, l) in physical.iter().enumerate() {
        if i == 0 {
            s.push_str(l);
        } else {
            s.push_str(&l[1..]);
        }
    }
    Cow::Owned(s)
}

/// Whether an unfolded logical line starts with the given property name followed by `;` or `:`.
fn has_prop(line: &str, name: &str) -> bool {
    let b = line.as_bytes();
    b.len() > name.len()
        && b[..name.len()].eq_ignore_ascii_case(name.as_bytes())
        && matches!(b[name.len()], b';' | b':')
}

/// Whether an unfolded logical line is `BEGIN:<comp>` or `END:<comp>` (case-insensitive).
fn is_comp(line: &str, kw: &str, comp: &str) -> bool {
    split_line(line).is_some_and(|(head, val)| {
        head.eq_ignore_ascii_case(kw) && val.trim().eq_ignore_ascii_case(comp)
    })
}

/// Splits `NAME;p1=v;p2="a;b":value` at the first colon outside double quotes.
fn split_line(line: &str) -> Option<(&str, &str)> {
    let mut quoted = false;
    for (i, c) in line.char_indices() {
        match c {
            '"' => quoted = !quoted,
            ':' if !quoted => return Some((&line[..i], &line[i + 1..])),
            _ => {}
        }
    }
    None
}

/// Splits `NAME;p1;p2` at the semicolons outside double quotes.
fn split_params(head: &str) -> Vec<&str> {
    let mut parts = Vec::new();
    let (mut quoted, mut start) = (false, 0);
    for (i, c) in head.char_indices() {
        match c {
            '"' => quoted = !quoted,
            ';' if !quoted => {
                parts.push(&head[start..i]);
                start = i + 1;
            }
            _ => {}
        }
    }
    parts.push(&head[start..]);
    parts
}

/// Folds a line at 75 octets (RFC 5545 3.1) on character boundaries.
fn fold(line: &str, eol: &str, out: &mut String) {
    let mut width = 0;
    for c in line.chars() {
        let n = c.len_utf8();
        if width + n > 75 {
            out.push_str(eol);
            out.push(' ');
            width = 1;
        }
        out.push(c);
        width += n;
    }
    out.push_str(eol);
}

/// Rewrites one logical `ATTENDEE` or `ORGANIZER` line; `None` when it already says exactly
/// `SCHEDULE-AGENT=CLIENT` once.
fn rewrite(line: &str) -> Option<String> {
    let (head, value) = split_line(line)?;
    let parts = split_params(head);
    let is_agent = |p: &str| {
        p.split_once('=')
            .is_some_and(|(k, _)| k.eq_ignore_ascii_case(PARAM))
    };
    let agents: Vec<&str> = parts[1..].iter().copied().filter(|p| is_agent(p)).collect();
    if agents.len() == 1
        && agents[0]
            .split_once('=')
            .is_some_and(|(_, v)| v == "CLIENT")
    {
        return None;
    }
    let mut out = String::from(parts[0]);
    out.push_str(";SCHEDULE-AGENT=CLIENT");
    for p in parts[1..].iter().filter(|p| !is_agent(p)) {
        out.push(';');
        out.push_str(p);
    }
    out.push(':');
    out.push_str(value);
    Some(out)
}

/// The event text with `SCHEDULE-AGENT=CLIENT` on every attendee and the organiser. Unchanged text comes back
/// borrowed.
pub fn schedule_agent_client(ics: &str) -> Cow<'_, str> {
    map_people(ics, |_, line| rewrite(line))
}

/// Whether the server holds this event as one it schedules itself: an organiser line without `CLIENT`.
fn server_scheduled(ics: &str) -> bool {
    let mut found = false;
    map_people(ics, |organizer, line| {
        found |= organizer && rewrite(line).is_some();
        None
    });
    found
}

/// The phrase carried by every error where a meeting scheduled by our server was held to avoid sending mail.
pub const NO_CANCEL_MAIL: &str = "was not written so no cancellation mail is sent";

/// Typed error returned by `Mailsafe::update_item` when a server-scheduled meeting edit is refused to avoid
/// sending cancellation mail. Matching on this error lets the engine identify the refused UID without parsing
/// formatted error text.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RefusedEdit {
    pub uid: String,
    pub message: &'static str,
}

impl std::fmt::Display for RefusedEdit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.message)
    }
}

impl std::error::Error for RefusedEdit {}

/// Whether an item error message is a server-scheduled meeting edit held to avoid sending cancellation mail.
pub fn is_held_event(msg: &str) -> bool {
    msg.contains(NO_CANCEL_MAIL)
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum RecurrenceKey {
    Master,
    /// Exact Unix timestamp in seconds.
    Instant(i64),
    /// Date-only recurrence key encoded as `YYYYMMDD`.
    Date(u32),
    /// Fallback when a timezone or floating time cannot be resolved to an instant.
    Raw(String),
}

#[derive(Clone, Debug)]
struct TzRule {
    /// Start local datetime as `(year, month, day, hour, min, sec)` and its wall-clock seconds.
    dtstart_local: i64,
    offset_from: i64,
    offset_to: i64,
    /// `RRULE` fields when yearly.
    yearly: bool,
    bymonth: Option<u32>,
    /// `(ordinal, weekday)` where weekday is 0=SU..6=SA and ordinal 0 means any occurrence.
    byday: Vec<(i32, u32)>,
    bymonthday: Option<i32>,
    until_utc: Option<i64>,
    /// Additional local `RDATE` timestamps (in seconds).
    rdates_local: Vec<i64>,
}

#[derive(Default, Clone, Debug)]
struct TzInfo {
    rules: Vec<TzRule>,
}

/// Howard Hinnant's civil-to-days formula: days since 1970-01-01.
fn days_from_civil(y: i32, m: u32, d: u32) -> i64 {
    let y = i64::from(y) - i64::from(m <= 2);
    let era = y.div_euclid(400);
    let yoe = y.rem_euclid(400) as u64;
    let m = u64::from(m);
    let d = u64::from(d);
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe as i64 - 719_468
}

fn is_leap(y: i32) -> bool {
    (y % 4 == 0 && y % 100 != 0) || (y % 400 == 0)
}

fn days_in_month(y: i32, m: u32) -> u32 {
    match m {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if is_leap(y) {
                29
            } else {
                28
            }
        }
        _ => 30,
    }
}

/// Day of week for a civil date: 0=SU, 1=MO, ..., 6=SA.
fn weekday_of(y: i32, m: u32, d: u32) -> u32 {
    (days_from_civil(y, m, d) + 4).rem_euclid(7) as u32
}

fn parse_utc_offset(s: &str) -> Option<i64> {
    let s = s.trim();
    let (sign, rest) = match s.as_bytes().first()? {
        b'+' => (1i64, &s[1..]),
        b'-' => (-1i64, &s[1..]),
        _ => return None,
    };
    if rest.len() != 4 && rest.len() != 6 {
        return None;
    }
    let hh: i64 = rest[0..2].parse().ok()?;
    let mm: i64 = rest[2..4].parse().ok()?;
    let ss: i64 = if rest.len() == 6 {
        rest[4..6].parse().ok()?
    } else {
        0
    };
    Some(sign * (hh * 3600 + mm * 60 + ss))
}

struct ParsedDt {
    y: i32,
    m: u32,
    d: u32,
    hh: u32,
    mm: u32,
    ss: u32,
    is_utc: bool,
    is_date: bool,
}

/// Parses `YYYYMMDD` or `YYYYMMDDTHHMMSS[Z]`.
fn parse_ical_dt(s: &str) -> Option<ParsedDt> {
    let s = s.trim();
    if s.len() == 8 && s.bytes().all(|b| b.is_ascii_digit()) {
        let y = s[0..4].parse().ok()?;
        let m = s[4..6].parse().ok()?;
        let d = s[6..8].parse().ok()?;
        return Some(ParsedDt {
            y,
            m,
            d,
            hh: 0,
            mm: 0,
            ss: 0,
            is_utc: false,
            is_date: true,
        });
    }
    if s.len() != 15 && s.len() != 16 {
        return None;
    }
    let is_utc = if s.len() == 16 {
        if !s.ends_with(['Z', 'z']) {
            return None;
        }
        true
    } else {
        false
    };
    if s.as_bytes().get(8) != Some(&b'T') && s.as_bytes().get(8) != Some(&b't') {
        return None;
    }
    let y = s[0..4].parse().ok()?;
    let m = s[4..6].parse().ok()?;
    let d = s[6..8].parse().ok()?;
    let hh = s[9..11].parse().ok()?;
    let mm = s[11..13].parse().ok()?;
    let ss = s[13..15].parse().ok()?;
    Some(ParsedDt {
        y,
        m,
        d,
        hh,
        mm,
        ss,
        is_utc,
        is_date: false,
    })
}

fn local_secs(y: i32, m: u32, d: u32, hh: u32, mm: u32, ss: u32) -> i64 {
    days_from_civil(y, m, d) * 86_400 + i64::from(hh) * 3600 + i64::from(mm) * 60 + i64::from(ss)
}

fn parse_byday(val: &str) -> Option<(i32, u32)> {
    let val = val.trim().to_ascii_uppercase();
    if val.len() < 2 {
        return None;
    }
    let (ord_s, day_s) = val.split_at(val.len() - 2);
    let wd = match day_s {
        "SU" => 0,
        "MO" => 1,
        "TU" => 2,
        "WE" => 3,
        "TH" => 4,
        "FR" => 5,
        "SA" => 6,
        _ => return None,
    };
    let ord = if ord_s.is_empty() {
        0
    } else {
        ord_s.parse().ok()?
    };
    Some((ord, wd))
}

fn matching_day_in_month(
    y: i32,
    m: u32,
    byday: &[(i32, u32)],
    bymonthday: Option<i32>,
) -> Option<u32> {
    let dim = days_in_month(y, m);
    if let Some(md) = bymonthday {
        let day = if md > 0 { md } else { dim as i32 + 1 + md };
        if day >= 1 && day <= dim as i32 {
            return Some(day as u32);
        }
        return None;
    }
    if let Some(&(ord, wd)) = byday.first() {
        if ord > 0 {
            let mut count = 0;
            for d in 1..=dim {
                if weekday_of(y, m, d) == wd {
                    count += 1;
                    if count == ord {
                        return Some(d);
                    }
                }
            }
        } else if ord < 0 {
            let mut count = 0;
            for d in (1..=dim).rev() {
                if weekday_of(y, m, d) == wd {
                    count -= 1;
                    if count == ord {
                        return Some(d);
                    }
                }
            }
        } else {
            for d in 1..=dim {
                if weekday_of(y, m, d) == wd {
                    return Some(d);
                }
            }
        }
    }
    None
}

impl TzInfo {
    /// Returns the UTC offset (in seconds) active for the given local datetime.
    fn offset_for(&self, y: i32, m: u32, d: u32, hh: u32, mm: u32, ss: u32) -> Option<i64> {
        let target_local = local_secs(y, m, d, hh, mm, ss);
        let mut best: Option<(i64, i64)> = None; // (transition_local, offset_to)
        let mut earliest_from: Option<(i64, i64)> = None;
        for r in &self.rules {
            match earliest_from {
                None => earliest_from = Some((r.dtstart_local, r.offset_from)),
                Some((t, _)) if r.dtstart_local < t => {
                    earliest_from = Some((r.dtstart_local, r.offset_from));
                }
                _ => {}
            }
            let tod = r.dtstart_local.rem_euclid(86_400);
            // Initial DTSTART transition
            if r.dtstart_local <= target_local && best.is_none_or(|(bt, _)| r.dtstart_local >= bt) {
                best = Some((r.dtstart_local, r.offset_to));
            }
            // RDATE transitions
            for &rd in &r.rdates_local {
                if rd <= target_local && best.is_none_or(|(bt, _)| rd >= bt) {
                    best = Some((rd, r.offset_to));
                }
            }
            // Yearly RRULE transitions up to year `y`
            if r.yearly {
                let start_days = r.dtstart_local.div_euclid(86_400);
                // Approximate starting year from start_days
                let start_year = (start_days as f64 / 365.2425).floor() as i32 + 1970 - 1;
                let from_y = start_year.max(y - 200);
                let month = r.bymonth.unwrap_or(m);
                let check_year = |yr: i32, best: &mut Option<(i64, i64)>| {
                    let day = if !r.byday.is_empty() || r.bymonthday.is_some() {
                        matching_day_in_month(yr, month, &r.byday, r.bymonthday)
                    } else {
                        Some(d)
                    };
                    let Some(day) = day else { return };
                    let t_local = days_from_civil(yr, month, day) * 86_400 + tod;
                    if t_local < r.dtstart_local || t_local > target_local {
                        return;
                    }
                    if let Some(until) = r.until_utc
                        && t_local - r.offset_from > until
                    {
                        return;
                    }
                    if best.is_none_or(|(bt, _)| t_local >= bt) {
                        *best = Some((t_local, r.offset_to));
                    }
                };
                for yr in (from_y..=y).rev() {
                    let prev_best = best;
                    check_year(yr, &mut best);
                    if best != prev_best {
                        // Most recent transition for this rule found.
                        break;
                    }
                }
            }
        }
        best.map(|(_, off)| off)
            .or_else(|| earliest_from.map(|(_, off)| off))
    }
}

fn parse_vtimezones(ics: &str) -> BTreeMap<String, TzInfo> {
    let eol = if ics.contains("\r\n") { "\r\n" } else { "\n" };
    let lines: Vec<&str> = ics.split(eol).collect();
    let mut tzs: BTreeMap<String, TzInfo> = BTreeMap::new();
    let mut in_tz = false;
    let mut tzid = String::new();
    let mut info = TzInfo::default();
    let mut rule: Option<TzRule> = None;
    let mut i = 0;
    while i < lines.len() {
        let mut j = i + 1;
        while j < lines.len() && lines[j].starts_with([' ', '\t']) {
            j += 1;
        }
        let full = unfold(&lines[i..j]);
        if is_comp(&full, "BEGIN", "VTIMEZONE") {
            in_tz = true;
            tzid.clear();
            info = TzInfo::default();
            rule = None;
        } else if is_comp(&full, "END", "VTIMEZONE") {
            if in_tz && !tzid.is_empty() {
                tzs.insert(tzid.to_ascii_lowercase(), std::mem::take(&mut info));
            }
            in_tz = false;
            rule = None;
        } else if in_tz {
            if is_comp(&full, "BEGIN", "STANDARD") || is_comp(&full, "BEGIN", "DAYLIGHT") {
                rule = Some(TzRule {
                    dtstart_local: 0,
                    offset_from: 0,
                    offset_to: 0,
                    yearly: false,
                    bymonth: None,
                    byday: Vec::new(),
                    bymonthday: None,
                    until_utc: None,
                    rdates_local: Vec::new(),
                });
            } else if is_comp(&full, "END", "STANDARD") || is_comp(&full, "END", "DAYLIGHT") {
                if let Some(r) = rule.take() {
                    info.rules.push(r);
                }
            } else if let Some(r) = rule.as_mut() {
                if let Some((head, val)) = split_line(&full) {
                    let name = head.split(';').next().unwrap_or(head).to_ascii_uppercase();
                    match name.as_str() {
                        "DTSTART" => {
                            if let Some(dt) = parse_ical_dt(val) {
                                r.dtstart_local = local_secs(dt.y, dt.m, dt.d, dt.hh, dt.mm, dt.ss);
                            }
                        }
                        "TZOFFSETFROM" => {
                            if let Some(off) = parse_utc_offset(val) {
                                r.offset_from = off;
                            }
                        }
                        "TZOFFSETTO" => {
                            if let Some(off) = parse_utc_offset(val) {
                                r.offset_to = off;
                            }
                        }
                        "RRULE" => {
                            for part in val.split(';') {
                                if let Some((k, v)) = part.split_once('=') {
                                    match k.trim().to_ascii_uppercase().as_str() {
                                        "FREQ" if v.trim().eq_ignore_ascii_case("YEARLY") => {
                                            r.yearly = true;
                                        }
                                        "BYMONTH" => {
                                            r.bymonth = v.trim().parse().ok();
                                        }
                                        "BYDAY" => {
                                            for item in v.split(',') {
                                                if let Some(bd) = parse_byday(item) {
                                                    r.byday.push(bd);
                                                }
                                            }
                                        }
                                        "BYMONTHDAY" => {
                                            r.bymonthday = v.trim().parse().ok();
                                        }
                                        "UNTIL" => {
                                            if let Some(dt) = parse_ical_dt(v) {
                                                let l = local_secs(
                                                    dt.y, dt.m, dt.d, dt.hh, dt.mm, dt.ss,
                                                );
                                                r.until_utc = Some(if dt.is_utc {
                                                    l
                                                } else {
                                                    l - r.offset_from
                                                });
                                            }
                                        }
                                        _ => {}
                                    }
                                }
                            }
                        }
                        "RDATE" => {
                            for item in val.split(',') {
                                if let Some(dt) = parse_ical_dt(item) {
                                    r.rdates_local
                                        .push(local_secs(dt.y, dt.m, dt.d, dt.hh, dt.mm, dt.ss));
                                }
                            }
                        }
                        _ => {}
                    }
                }
            } else if has_prop(&full, "TZID")
                && let Some((_, val)) = split_line(&full)
            {
                tzid = val.trim().to_owned();
            }
        }
        i = j;
    }
    tzs
}

fn recurrence_key(line: &str, tzs: &BTreeMap<String, TzInfo>) -> RecurrenceKey {
    let Some((head, value)) = split_line(line) else {
        return RecurrenceKey::Raw(line.to_ascii_lowercase());
    };
    let parts = split_params(head);
    let mut tzid: Option<&str> = None;
    let mut value_date = false;
    for p in &parts[1..] {
        if let Some((k, v)) = p.split_once('=') {
            let v = v.trim_matches('"');
            if k.eq_ignore_ascii_case("TZID") {
                tzid = Some(v);
            } else if k.eq_ignore_ascii_case("VALUE") && v.eq_ignore_ascii_case("DATE") {
                value_date = true;
            }
        }
    }
    let val = value.trim();
    if let Some(dt) = parse_ical_dt(val) {
        if dt.is_date || value_date {
            return RecurrenceKey::Date((dt.y.max(0) as u32) * 10_000 + dt.m * 100 + dt.d);
        }
        let secs = local_secs(dt.y, dt.m, dt.d, dt.hh, dt.mm, dt.ss);
        if dt.is_utc {
            return RecurrenceKey::Instant(secs);
        }
        if let Some(tz) = tzid {
            let tz_low = tz.to_ascii_lowercase();
            if matches!(tz_low.as_str(), "utc" | "etc/utc" | "gmt" | "etc/gmt") {
                return RecurrenceKey::Instant(secs);
            }
            if let Some(info) = tzs.get(&tz_low)
                && let Some(off) = info.offset_for(dt.y, dt.m, dt.d, dt.hh, dt.mm, dt.ss)
            {
                return RecurrenceKey::Instant(secs - off);
            }
            return RecurrenceKey::Raw(format!("{tz_low}:{}", val.to_ascii_lowercase()));
        }
    }
    RecurrenceKey::Raw(val.to_ascii_lowercase())
}

#[derive(Default)]
struct EventPeople {
    /// Organiser addresses (lowercased value after the first unquoted colon) that the server schedules itself.
    server_organizers: BTreeSet<String>,
    organizers: BTreeSet<String>,
    attendees: BTreeSet<String>,
}

/// Parses every `VEVENT` in `ics` (keyed by [`RecurrenceKey`]), ignoring `VALARM` blocks. A zone that `ics` does
/// not define is looked up in `other`, the same event on the other side.
fn event_people(ics: &str, other: &str) -> BTreeMap<RecurrenceKey, EventPeople> {
    let mut tzs = parse_vtimezones(other);
    tzs.extend(parse_vtimezones(ics));
    let eol = if ics.contains("\r\n") { "\r\n" } else { "\n" };
    let lines: Vec<&str> = ics.split(eol).collect();
    let mut events: BTreeMap<RecurrenceKey, EventPeople> = BTreeMap::new();
    let mut current: Option<(RecurrenceKey, EventPeople)> = None;
    let mut alarm = 0usize;
    let mut i = 0;
    while i < lines.len() {
        let mut j = i + 1;
        while j < lines.len() && lines[j].starts_with([' ', '\t']) {
            j += 1;
        }
        let full = unfold(&lines[i..j]);
        if is_comp(&full, "BEGIN", "VEVENT") {
            current = Some((RecurrenceKey::Master, EventPeople::default()));
            alarm = 0;
        } else if is_comp(&full, "END", "VEVENT") {
            if let Some((key, people)) = current.take() {
                events.insert(key, people);
            }
            alarm = 0;
        } else if let Some((rec_id, people)) = current.as_mut() {
            if is_comp(&full, "BEGIN", "VALARM") {
                alarm += 1;
            } else if is_comp(&full, "END", "VALARM") {
                alarm = alarm.saturating_sub(1);
            } else if alarm == 0 {
                if has_prop(&full, "RECURRENCE-ID") {
                    *rec_id = recurrence_key(&full, &tzs);
                } else if has_prop(&full, "ORGANIZER")
                    && let Some((_, v)) = split_line(&full)
                {
                    let addr = v.trim().to_ascii_lowercase();
                    if rewrite(&full).is_some() {
                        people.server_organizers.insert(addr.clone());
                    }
                    people.organizers.insert(addr);
                } else if has_prop(&full, "ATTENDEE")
                    && let Some((_, v)) = split_line(&full)
                {
                    people.attendees.insert(v.trim().to_ascii_lowercase());
                }
            }
        }
        i = j;
    }
    events
}

/// Refuses an incoming update that removes a server-scheduled organiser or any guest from a meeting our
/// server schedules itself, because Stalwart would mail cancellations when overwritten.
fn check_server_scheduled_edit(
    stored: &str,
    incoming: &str,
) -> std::result::Result<(), &'static str> {
    let before = event_people(stored, incoming);
    let after = event_people(incoming, stored);
    for (rec_id, old) in &before {
        if old.server_organizers.is_empty() {
            continue;
        }
        if let Some(new) = after.get(rec_id) {
            if !old
                .server_organizers
                .iter()
                .all(|o| new.organizers.contains(o))
            {
                return Err(
                    "this change removes the organiser of a meeting scheduled by the server and was not written so no cancellation mail is sent; make the change on our server instead",
                );
            }
            if !old.attendees.iter().all(|a| new.attendees.contains(a)) {
                return Err(
                    "this change removes guests from a meeting scheduled by the server and was not written so no cancellation mail is sent; make the change on our server instead",
                );
            }
        } else if *rec_id == RecurrenceKey::Master {
            return Err(
                "this change removes the organiser of a meeting scheduled by the server and was not written so no cancellation mail is sent; make the change on our server instead",
            );
        } else {
            let Some(after_master) = after.get(&RecurrenceKey::Master) else {
                return Err(
                    "this change removes the organiser of a meeting scheduled by the server and was not written so no cancellation mail is sent; make the change on our server instead",
                );
            };
            if !old
                .server_organizers
                .iter()
                .all(|o| after_master.organizers.contains(o))
            {
                return Err(
                    "this change removes the organiser of a meeting scheduled by the server and was not written so no cancellation mail is sent; make the change on our server instead",
                );
            }
            // The occurrence falls back to the series, so a guest of this occurrence only would be uninvited.
            // It may also still be there under a time that cannot be compared (a zone neither side defines):
            // then its guests must be in every occurrence that could be it.
            let unclear = |key: &RecurrenceKey| matches!(key, RecurrenceKey::Raw(_));
            let kept_by = |new: &EventPeople| old.attendees.is_subset(&new.attendees);
            let kept = kept_by(after_master)
                && after
                    .iter()
                    .filter(|(key, _)| {
                        !before.contains_key(key) && (unclear(rec_id) || unclear(key))
                    })
                    .all(|(_, new)| kept_by(new));
            if !kept {
                return Err(
                    "this change removes guests from a meeting scheduled by the server and was not written so no cancellation mail is sent; make the change on our server instead",
                );
            }
        }
    }
    Ok(())
}

/// The organiser lines without any `SCHEDULE-AGENT`; the attendees are left as they are.
fn organizer_scheduled_by_server(ics: &str) -> Cow<'_, str> {
    map_people(ics, |organizer, line| {
        if !organizer {
            return None;
        }
        let (head, value) = split_line(line)?;
        let parts = split_params(head);
        let kept: Vec<&str> = parts
            .iter()
            .copied()
            .filter(|p| {
                !p.split_once('=')
                    .is_some_and(|(k, _)| k.eq_ignore_ascii_case(PARAM))
            })
            .collect();
        (kept.len() != parts.len()).then(|| format!("{}:{value}", kept.join(";")))
    })
}

/// Every `ORGANIZER` and `ATTENDEE` line of the events (not of alarms), unfolded, replaced by what `change`
/// gives for it (`true`: the organiser).
fn map_people(ics: &str, mut change: impl FnMut(bool, &str) -> Option<String>) -> Cow<'_, str> {
    let eol = if ics.contains("\r\n") { "\r\n" } else { "\n" };
    let mut lines: Vec<&str> = ics.split(eol).collect();
    let trailing = lines.last().is_some_and(|l| l.is_empty());
    if trailing {
        lines.pop();
    }
    let mut out = String::with_capacity(ics.len() + 64);
    let mut changed = false;
    let mut alarm = 0usize;
    let mut i = 0;
    while i < lines.len() {
        // one logical line: this physical line and its continuations
        let mut j = i + 1;
        while j < lines.len() && lines[j].starts_with([' ', '\t']) {
            j += 1;
        }
        let full = unfold(&lines[i..j]);
        if is_comp(&full, "BEGIN", "VALARM") {
            alarm += 1;
        } else if is_comp(&full, "END", "VALARM") {
            alarm = alarm.saturating_sub(1);
        }
        let organizer = has_prop(&full, "ORGANIZER");
        let target = alarm == 0 && (organizer || has_prop(&full, "ATTENDEE"));
        match target.then(|| change(organizer, &full)).flatten() {
            Some(new) => {
                changed = true;
                fold(&new, eol, &mut out);
            }
            None => {
                for l in &lines[i..j] {
                    out.push_str(l);
                    out.push_str(eol);
                }
            }
        }
        i = j;
    }
    if !changed {
        return Cow::Borrowed(ics);
    }
    if !trailing {
        out.truncate(out.len() - eol.len());
    }
    Cow::Owned(out)
}

fn safe(item: &Item) -> Item {
    match schedule_agent_client(item.as_str()) {
        Cow::Borrowed(_) => item.clone(),
        Cow::Owned(s) => Item::from(s),
    }
}

/// A storage whose reads and writes of items go through [`schedule_agent_client`]: the one place the mail
/// rule is kept for the write path of either side.
///
/// A wrapper can also be pinned to one calendar of the pair that runs on it: the library asks a storage to
/// discover its collections before every plan and names each by the last segment of its address, and it refuses a
/// storage whose collections share one (two accounts' calendars under one home: `/dav/cal/a/default/` and
/// `/dav/cal/b/default/`). A pinned wrapper answers that question with the pair's calendar alone, which is all
/// the pair ever reads (its mapping names that calendar by its address), so the other calendars of the home
/// cannot get in the way and are never touched.
/// Hashes of item text as read from storage before `schedule_agent_client` rewrites it.
pub type RawHashes = Arc<Mutex<HashMap<String, ItemHash>>>;

pub struct Mailsafe {
    inner: Arc<dyn Storage>,
    pin: Option<String>,
    tap: Arc<Tap>,
    /// True when wrapping our server (where server-scheduled cancellation protection applies).
    ours: bool,
    /// Optional per-plan map recording raw item hashes before rewriting `SCHEDULE-AGENT=CLIENT`.
    raw_hashes: Option<RawHashes>,
}

impl Mailsafe {
    pub fn wrap(inner: Arc<dyn Storage>, tap: Arc<Tap>, ours: bool) -> Arc<dyn Storage> {
        Arc::new(Mailsafe {
            inner,
            pin: None,
            tap,
            ours,
            raw_hashes: None,
        })
    }

    /// The wrapper of a pair's side: discovery finds only `href`.
    pub fn pinned(
        inner: Arc<dyn Storage>,
        href: &str,
        tap: Arc<Tap>,
        ours: bool,
    ) -> Arc<dyn Storage> {
        Arc::new(Mailsafe {
            tap,
            inner,
            pin: Some(href.to_owned()),
            ours,
            raw_hashes: None,
        })
    }

    /// Like [`pinned`](Self::pinned), also recording each fetched item's pre-rewrite hash by href.
    pub fn pinned_tracked(
        inner: Arc<dyn Storage>,
        href: &str,
        tap: Arc<Tap>,
        ours: bool,
        raw_hashes: RawHashes,
    ) -> Arc<dyn Storage> {
        Arc::new(Mailsafe {
            tap,
            inner,
            pin: Some(href.to_owned()),
            ours,
            raw_hashes: Some(raw_hashes),
        })
    }

    fn note_raw(&self, href: &str, item: &Item) {
        if let Some(map) = &self.raw_hashes {
            map.lock()
                .expect("lock")
                .insert(href.to_owned(), item.hash());
        }
    }
}

#[async_trait]
impl Storage for Mailsafe {
    fn item_kind(&self) -> ItemKind {
        self.inner.item_kind()
    }
    async fn check(&self) -> Result<()> {
        self.inner.check().await
    }
    async fn discover_collections(&self) -> Result<Discovery> {
        let Some(href) = &self.pin else {
            return self.inner.discover_collections().await;
        };
        // one collection: its id cannot clash with another
        let id: CollectionId = "pair".parse().expect("a plain id");
        Discovery::try_from(vec![DiscoveredCollection::new(
            href.clone(),
            id,
            Vec::new(),
        )])
        .map_err(|e| ErrorKind::InvalidData.error(e))
    }
    async fn create_collection(&self, href: &str) -> Result<Collection> {
        self.inner.create_collection(href).await
    }
    async fn delete_collection(&self, href: &str) -> Result<()> {
        self.inner.delete_collection(href).await
    }
    async fn list_properties(&self, collection_href: &str) -> Result<Vec<FetchedProperty>> {
        self.inner.list_properties(collection_href).await
    }
    async fn get_property(&self, href: &str, property: Property) -> Result<Option<String>> {
        self.inner.get_property(href, property).await
    }
    async fn set_property(&self, href: &str, property: Property, value: &str) -> Result<()> {
        self.inner.set_property(href, property, value).await
    }
    async fn unset_property(&self, href: &str, property: Property) -> Result<()> {
        self.inner.unset_property(href, property).await
    }
    async fn list_items(&self, collection_href: &str) -> Result<Vec<ItemVersion>> {
        self.inner.list_items(collection_href).await
    }
    /// The collection's changes since a sync token, as the inner storage reports them. Only addresses and a new
    /// token pass here: the changed items are fetched afterwards through `get_many_items`, which keeps the mail
    /// rule. Not forwarding it (the trait's default is `Unsupported`) sent every run to a full listing.
    async fn changed_since(
        &self,
        collection: &str,
        since_state: Option<&str>,
    ) -> Result<CollectionChanges> {
        let refused = self.tap.refused_tokens.load(Ordering::Relaxed);
        let changes = self.inner.changed_since(collection, since_state).await?;
        // the token had expired: what was deleted in the meantime is in no answer, so read in full and compare
        if self.tap.refused_tokens.load(Ordering::Relaxed) != refused {
            return Err(ErrorKind::Unsupported.into());
        }
        Ok(changes)
    }
    async fn get_item(&self, href: &str) -> Result<(Item, Etag)> {
        let (item, etag) = self.inner.get_item(href).await?;
        self.note_raw(href, &item);
        Ok((safe(&item), etag))
    }
    async fn get_many_items(&self, hrefs: Vec<Href>) -> Result<Vec<FetchedItem>> {
        let mut items = self.inner.get_many_items(hrefs).await?;
        for f in &mut items {
            self.note_raw(&f.href, &f.item);
            f.item = safe(&f.item);
        }
        Ok(items)
    }
    async fn get_all_items(&self, collection: &str) -> Result<Vec<FetchedItem>> {
        let mut items = self.inner.get_all_items(collection).await?;
        for f in &mut items {
            self.note_raw(&f.href, &f.item);
            f.item = safe(&f.item);
        }
        Ok(items)
    }
    async fn create_item(
        &self,
        collection: &str,
        item: &Item,
        opts: CreateItemOptions,
    ) -> Result<ItemVersion> {
        self.inner.create_item(collection, &safe(item), opts).await
    }
    async fn update_item(&self, href: &str, etag: &Etag, item: &Item) -> Result<Etag> {
        // Over an event the server schedules itself (made on that server, not by calg), `CLIENT` on the
        // organiser makes Stalwart mail every guest a CANCEL. There the organiser stays as it is and only
        // the attendees say `CLIENT`: no mail, and the next change is silent too. A deletion needs nothing
        // of this (`Schedule-Reply: F` keeps it silent).
        let (stored, _) = self.inner.get_item(href).await?;
        let mut item = safe(item);
        if self.ours
            && let Err(msg) = check_server_scheduled_edit(stored.as_str(), item.as_str())
        {
            return Err(ErrorKind::InvalidData.error(RefusedEdit {
                uid: item.ident(),
                message: msg,
            }));
        }
        if server_scheduled(stored.as_str())
            && let Cow::Owned(s) = organizer_scheduled_by_server(item.as_str())
        {
            item = Item::from(s);
        }
        self.inner.update_item(href, etag, &item).await
    }
    async fn delete_item(&self, href: &str, etag: &Etag) -> Result<()> {
        self.inner.delete_item(href, etag).await
    }
    fn href_for_collection_id(&self, id: &CollectionId) -> Result<Href> {
        self.inner.href_for_collection_id(id)
    }
    async fn monitor(&self) -> Result<Box<dyn StorageMonitor>> {
        self.inner.monitor().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ics(body: &str) -> String {
        format!(
            "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nBEGIN:VEVENT\r\nUID:x1\r\n{body}END:VEVENT\r\nEND:VCALENDAR\r\n"
        )
    }

    #[test]
    fn organiser_and_every_attendee_say_client_and_nothing_else_changes() {
        let src = ics(
            "ORGANIZER;CN=Alice:mailto:alice@test.local\r\nATTENDEE;CN=Alice;PARTSTAT=ACCEPTED:mailto:alice@test.local\r\nATTENDEE;CN=Carol;RSVP=TRUE:mailto:carol@outside.example\r\nSUMMARY:Board meeting\r\n",
        );
        let out = schedule_agent_client(&src);
        let out = out.replace("\r\n ", "");
        let want = ics(
            "ORGANIZER;SCHEDULE-AGENT=CLIENT;CN=Alice:mailto:alice@test.local\r\nATTENDEE;SCHEDULE-AGENT=CLIENT;CN=Alice;PARTSTAT=ACCEPTED:mailto:alice@test.local\r\nATTENDEE;SCHEDULE-AGENT=CLIENT;CN=Carol;RSVP=TRUE:mailto:carol@outside.example\r\nSUMMARY:Board meeting\r\n",
        );
        assert_eq!(out, want);
        // idempotent: the second pass borrows, nothing to do
        let again = schedule_agent_client(&src).into_owned();
        assert!(matches!(schedule_agent_client(&again), Cow::Borrowed(_)));
    }

    #[test]
    fn another_value_becomes_client_and_a_quoted_client_is_made_plain() {
        let src = ics(
            "ATTENDEE;SCHEDULE-AGENT=SERVER;CN=A:mailto:a@x.example\r\nATTENDEE;SCHEDULE-AGENT=\"CLIENT\";CN=B:mailto:b@x.example\r\n",
        );
        let out = schedule_agent_client(&src).into_owned();
        assert!(
            out.contains("ATTENDEE;SCHEDULE-AGENT=CLIENT;CN=A:mailto:a@x.example\r\n"),
            "{out}"
        );
        assert!(
            out.contains("ATTENDEE;SCHEDULE-AGENT=CLIENT;CN=B:mailto:b@x.example\r\n"),
            "{out}"
        );
        assert!(!out.contains("SERVER"));
    }

    #[test]
    fn folded_lines_quoted_parameters_and_lower_case_are_read_whole() {
        let long = "a".repeat(90);
        let src = ics(&format!(
            "attendee;CN=\"Doe; John\";X-LONG={}\r\n {}:mailto:j@x.example\r\n",
            &long[..50],
            &long[50..]
        ));
        let out = schedule_agent_client(&src).into_owned();
        let flat = out.replace("\r\n ", "");
        assert!(
            flat.contains(&format!(
                "attendee;SCHEDULE-AGENT=CLIENT;CN=\"Doe; John\";X-LONG={long}:mailto:j@x.example"
            )),
            "{flat}"
        );
        for l in out.split("\r\n") {
            assert!(l.len() <= 75, "folded to 75 octets: {l:?}");
        }
        assert!(
            matches!(schedule_agent_client(&out), Cow::Borrowed(_)),
            "and stable"
        );
    }

    #[test]
    fn an_event_without_people_and_the_attendee_of_an_alarm_stay_untouched() {
        let plain = ics("SUMMARY:Lunch\r\n");
        assert!(matches!(schedule_agent_client(&plain), Cow::Borrowed(_)));
        let alarm =
            ics("BEGIN:VALARM\r\nACTION:EMAIL\r\nATTENDEE:mailto:me@x.example\r\nEND:VALARM\r\n");
        assert!(
            matches!(schedule_agent_client(&alarm), Cow::Borrowed(_)),
            "an e-mail reminder is not a scheduling attendee"
        );
        let lf = "BEGIN:VEVENT\nATTENDEE:mailto:a@x.example\nEND:VEVENT";
        assert_eq!(
            schedule_agent_client(lf),
            "BEGIN:VEVENT\nATTENDEE;SCHEDULE-AGENT=CLIENT:mailto:a@x.example\nEND:VEVENT"
        );
    }

    #[test]
    fn vtimezone_winter_and_summer_recurrence_ids_match_utc_instants() {
        let vtz = "BEGIN:VTIMEZONE\r\n\
TZID:Europe/Zurich\r\n\
BEGIN:STANDARD\r\n\
DTSTART:19701025T030000\r\n\
RRULE:FREQ=YEARLY;BYMONTH=10;BYDAY=-1SU\r\n\
TZOFFSETFROM:+0200\r\n\
TZOFFSETTO:+0100\r\n\
END:STANDARD\r\n\
BEGIN:DAYLIGHT\r\n\
DTSTART:19700329T020000\r\n\
RRULE:FREQ=YEARLY;BYMONTH=3;BYDAY=-1SU\r\n\
TZOFFSETFROM:+0100\r\n\
TZOFFSETTO:+0200\r\n\
END:DAYLIGHT\r\n\
END:VTIMEZONE\r\n";
        let tzs = parse_vtimezones(&format!("BEGIN:VCALENDAR\r\n{vtz}END:VCALENDAR\r\n"));
        // Winter: 2027-01-05 10:00 +01:00 == 09:00 UTC
        assert_eq!(
            recurrence_key("RECURRENCE-ID;TZID=Europe/Zurich:20270105T100000", &tzs),
            recurrence_key("RECURRENCE-ID:20270105T090000Z", &tzs),
        );
        // Summer: 2027-07-05 10:00 +02:00 == 08:00 UTC
        assert_eq!(
            recurrence_key("RECURRENCE-ID;TZID=Europe/Zurich:20270705T100000", &tzs),
            recurrence_key("RECURRENCE-ID:20270705T080000Z", &tzs),
        );
        // Different instant does not match
        assert_ne!(
            recurrence_key("RECURRENCE-ID;TZID=Europe/Zurich:20270705T100000", &tzs),
            recurrence_key("RECURRENCE-ID:20270705T090000Z", &tzs),
        );
    }

    /// A weekly meeting of our server with `master` as guests and one occurrence of its own.
    fn series(zone: &str, master: &[&str], occurrence: Option<(&str, &[&str])>) -> String {
        let guests = |all: &[&str]| -> String {
            all.iter()
                .map(|g| format!("ATTENDEE:mailto:{g}@guest.example\r\n"))
                .collect()
        };
        let one = occurrence.map_or(String::new(), |(id, all)| {
            format!(
                "BEGIN:VEVENT\r\nUID:s1\r\n{id}\r\nORGANIZER:mailto:alice@example.org\r\n{}END:VEVENT\r\n",
                guests(all)
            )
        });
        format!(
            "BEGIN:VCALENDAR\r\n{zone}BEGIN:VEVENT\r\nUID:s1\r\nRRULE:FREQ=WEEKLY\r\nORGANIZER:mailto:alice@example.org\r\n{}END:VEVENT\r\n{one}END:VCALENDAR\r\n",
            guests(master)
        )
    }

    const ZURICH: &str = "BEGIN:VTIMEZONE\r\nTZID:Europe/Zurich\r\nBEGIN:STANDARD\r\nDTSTART:19700101T000000\r\nTZOFFSETFROM:+0100\r\nTZOFFSETTO:+0100\r\nEND:STANDARD\r\nEND:VTIMEZONE\r\n";
    const LOCAL: &str = "RECURRENCE-ID;TZID=Europe/Zurich:20270105T100000";
    const UTC: &str = "RECURRENCE-ID:20270105T090000Z";

    #[test]
    fn a_guest_of_one_occurrence_only_is_not_uninvited_when_the_occurrence_is_taken_back() {
        let stored = series("", &["bob"], Some((UTC, &["bob", "carol"])));
        assert!(check_server_scheduled_edit(&stored, &series("", &["bob"], None)).is_err());
        // without a guest of its own the occurrence may go back to the series
        let stored = series("", &["bob"], Some((UTC, &["bob"])));
        assert!(check_server_scheduled_edit(&stored, &series("", &["bob"], None)).is_ok());
    }

    #[test]
    fn a_guest_lost_in_an_occurrence_is_seen_however_its_time_is_written() {
        let both: &[&str] = &["bob", "carol"];
        for (zone_a, id_a, zone_b, id_b) in [
            (ZURICH, LOCAL, "", LOCAL),
            ("", LOCAL, ZURICH, LOCAL),
            ("", LOCAL, "", UTC),
            ("", UTC, "", LOCAL),
            (ZURICH, LOCAL, "", UTC),
        ] {
            let stored = series(zone_a, both, Some((id_a, both)));
            let lost = series(zone_b, both, Some((id_b, &["bob"])));
            assert!(
                check_server_scheduled_edit(&stored, &lost).is_err(),
                "{id_a} -> {id_b}"
            );
            let same = series(zone_b, both, Some((id_b, both)));
            assert!(
                check_server_scheduled_edit(&stored, &same).is_ok(),
                "{id_a} -> {id_b}"
            );
        }
    }

    #[test]
    fn folds_splitting_property_names_and_component_headers_are_unfolded_first() {
        let folded = ics("ORGA\r\n NIZER:mailto:alice@example.org\r\n\
             ATTEN\r\n DEE:mailto:new@example.org\r\n\
             BEGIN:VA\r\n LARM\r\nACTION:EMAIL\r\nATTEN\r\n DEE:mailto:alarm@example.org\r\nEND:VA\r\n LARM\r\n");
        let out = schedule_agent_client(&folded).into_owned();
        for l in out.split("\r\n") {
            assert!(l.len() <= 75, "folded to 75 octets: {l:?}");
        }
        let flat = out.replace("\r\n ", "");
        assert!(
            flat.contains("ORGANIZER;SCHEDULE-AGENT=CLIENT:mailto:alice@example.org"),
            "{flat}"
        );
        assert!(
            flat.contains("ATTENDEE;SCHEDULE-AGENT=CLIENT:mailto:new@example.org"),
            "{flat}"
        );
        assert!(
            flat.contains("ATTENDEE:mailto:alarm@example.org"),
            "VALARM attendee must stay untouched even with folded header: {flat}"
        );
        assert!(server_scheduled(&folded));
    }
}

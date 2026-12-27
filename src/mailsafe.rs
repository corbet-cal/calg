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
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, atomic::Ordering},
};

use async_trait::async_trait;
use vstorage::{
    CollectionId, ErrorKind, Etag, Href, ItemKind, Result,
    base::{
        Collection, CollectionChanges, CreateItemOptions, FetchedItem, FetchedProperty, Item,
        ItemVersion, Storage,
    },
    disco::{DiscoveredCollection, Discovery},
    property::Property,
    watch::StorageMonitor,
};

use crate::dav::Tap;

const PARAM: &str = "SCHEDULE-AGENT";

/// Unfolds one logical content line: the physical lines joined, the folding removed.
fn unfold(physical: &[&str]) -> String {
    let mut s = String::new();
    for (i, l) in physical.iter().enumerate() {
        if i == 0 {
            s.push_str(l);
        } else {
            s.push_str(&l[1..]);
        }
    }
    s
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

#[derive(Default)]
struct EventPeople {
    /// Organiser addresses (lowercased value after the first unquoted colon) that the server schedules itself.
    server_organizers: BTreeSet<String>,
    organizers: BTreeSet<String>,
    attendees: BTreeSet<String>,
}

/// Parses every `VEVENT` in `ics` (keyed by normalized `RECURRENCE-ID`), ignoring `VALARM` blocks.
fn event_people(ics: &str) -> BTreeMap<String, EventPeople> {
    let eol = if ics.contains("\r\n") { "\r\n" } else { "\n" };
    let lines: Vec<&str> = ics.split(eol).collect();
    let mut events: BTreeMap<String, EventPeople> = BTreeMap::new();
    let mut current: Option<(String, EventPeople)> = None;
    let mut alarm = 0usize;
    let mut i = 0;
    while i < lines.len() {
        let mut j = i + 1;
        while j < lines.len() && lines[j].starts_with([' ', '\t']) {
            j += 1;
        }
        let first = lines[i];
        let upper = first.get(..16).unwrap_or(first).to_ascii_uppercase();
        if upper.starts_with("BEGIN:VEVENT") {
            current = Some((String::new(), EventPeople::default()));
            alarm = 0;
        } else if upper.starts_with("END:VEVENT") {
            if let Some((key, people)) = current.take() {
                events.insert(key, people);
            }
            alarm = 0;
        } else if let Some((rec_id, people)) = current.as_mut() {
            if upper.starts_with("BEGIN:VALARM") {
                alarm += 1;
            } else if upper.starts_with("END:VALARM") {
                alarm = alarm.saturating_sub(1);
            } else if alarm == 0 {
                let named = |n: &str| {
                    upper.starts_with(n)
                        && matches!(upper.as_bytes().get(n.len()), Some(b';' | b':'))
                };
                if named("RECURRENCE-ID") {
                    let full = unfold(&lines[i..j]);
                    if let Some((_, v)) = split_line(&full) {
                        *rec_id = v.trim().to_ascii_lowercase();
                    }
                } else if named("ORGANIZER") {
                    let full = unfold(&lines[i..j]);
                    if let Some((_, v)) = split_line(&full) {
                        let addr = v.trim().to_ascii_lowercase();
                        if rewrite(&full).is_some() {
                            people.server_organizers.insert(addr.clone());
                        }
                        people.organizers.insert(addr);
                    }
                } else if named("ATTENDEE") {
                    let full = unfold(&lines[i..j]);
                    if let Some((_, v)) = split_line(&full) {
                        people.attendees.insert(v.trim().to_ascii_lowercase());
                    }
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
    let before = event_people(stored);
    let after = event_people(incoming);
    for (rec_id, old) in before {
        if old.server_organizers.is_empty() {
            continue;
        }
        let Some(new) = after.get(&rec_id) else {
            return Err(
                "this change removes the organiser of a meeting scheduled by the server and was not written so no cancellation mail is sent; make the change on our server instead",
            );
        };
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
        let first = lines[i];
        let upper = first.get(..16).unwrap_or(first).to_ascii_uppercase();
        if upper.starts_with("BEGIN:VALARM") {
            alarm += 1;
        } else if upper.starts_with("END:VALARM") {
            alarm = alarm.saturating_sub(1);
        }
        let named = |n: &str| {
            upper.starts_with(n) && matches!(upper.as_bytes().get(n.len()), Some(b';' | b':'))
        };
        let organizer = named("ORGANIZER");
        let target = alarm == 0 && (organizer || named("ATTENDEE"));
        match target
            .then(|| change(organizer, &unfold(&lines[i..j])))
            .flatten()
        {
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
pub struct Mailsafe {
    inner: Arc<dyn Storage>,
    pin: Option<String>,
    tap: Arc<Tap>,
}

impl Mailsafe {
    pub fn wrap(inner: Arc<dyn Storage>, tap: Arc<Tap>) -> Arc<dyn Storage> {
        Arc::new(Mailsafe {
            inner,
            pin: None,
            tap,
        })
    }

    /// The wrapper of a pair's side: discovery finds only `href`.
    pub fn pinned(inner: Arc<dyn Storage>, href: &str, tap: Arc<Tap>) -> Arc<dyn Storage> {
        Arc::new(Mailsafe {
            tap,
            inner,
            pin: Some(href.to_owned()),
        })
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
        Ok((safe(&item), etag))
    }
    async fn get_many_items(&self, hrefs: Vec<Href>) -> Result<Vec<FetchedItem>> {
        let mut items = self.inner.get_many_items(hrefs).await?;
        for f in &mut items {
            f.item = safe(&f.item);
        }
        Ok(items)
    }
    async fn get_all_items(&self, collection: &str) -> Result<Vec<FetchedItem>> {
        let mut items = self.inner.get_all_items(collection).await?;
        for f in &mut items {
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
        if let Err(msg) = check_server_scheduled_edit(stored.as_str(), item.as_str()) {
            return Err(ErrorKind::InvalidData.error(msg));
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
}

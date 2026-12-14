//! Two-way pairs: one calendar of our server and one of a provider, synced both ways.
mod common;
use calg::{Client, Options, load_declaration, run};
use common::*;
use std::collections::BTreeMap;

fn vals() -> BTreeMap<String, String> {
    [(
        "ICLOUD_LOGIN".to_string(),
        "owner@icloud.example".to_string(),
    )]
    .into()
}
fn decl(text: &str) -> calg::Declaration {
    load_declaration(text, &vals()).unwrap()
}
fn maps(f: &Fake) -> Vec<(String, String)> {
    f.state.lock().unwrap().maps.iter().cloned().collect()
}
fn pair(a: &str, b: &str) -> (String, String) {
    (a.to_string(), b.to_string())
}
fn writes(f: &Fake) -> Vec<String> {
    f.state
        .lock()
        .unwrap()
        .log
        .iter()
        .filter(|l| !l.starts_with("GET"))
        .cloned()
        .collect()
}
fn api(f: &Fake) -> Client {
    Client::new(&f.url, TOKEN)
}
fn opt(check: bool, only: Option<&str>) -> Options {
    Options {
        check,
        only: only.map(str::to_string),
    }
}
/// The test declaration with the third pair pointing at the calendar as it is called today.
fn declared_now() -> calg::Declaration {
    decl(&PAIRS.replace("\"Focus\"", "\"Blocks\""))
}

#[test]
fn a_pair_is_two_rules_one_each_way_and_a_second_apply_is_silent() {
    let f = start(State::pairs_world());
    let d = declared_now();
    // three pairs: 2 sides x 3 settings keys x 3 pairs = 18 setting lines, 6 rules
    let r = run(&api(&f), &d, opt(true, None)).unwrap();
    assert_eq!(r.changes.len(), 24, "{:?}", r.changes);
    assert!(writes(&f).is_empty(), "check must not write");

    run(&api(&f), &d, opt(false, None)).unwrap();
    assert_eq!(
        maps(&f),
        vec![
            pair("i1", "s1"),
            pair("i2", "s2"),
            pair("i3", "s3"),
            pair("s1", "i1"),
            pair("s2", "i2"),
            pair("s3", "i3"),
        ]
    );
    // both calendars of a pair carry the declared fields (each one is the source of its own copies)
    for id in ["i1", "s1", "i3", "s3"] {
        let st = f.state.lock().unwrap();
        let c = st.cals.iter().find(|c| c.id == id).unwrap();
        assert_eq!(c.settings["excludeEventName"], serde_json::json!(false));
    }
    let before = writes(&f).len();
    let r = run(&api(&f), &d, opt(false, None)).unwrap();
    assert!(r.changes.is_empty(), "{:?}", r.changes);
    assert_eq!(
        writes(&f).len(),
        before,
        "an idempotent apply sends no write"
    );
}

#[test]
fn only_one_pair_touches_only_its_two_calendars_and_ignores_a_pair_not_yet_ready() {
    let f = start(State::pairs_world());
    // the declaration names `Focus`, which iCloud does not have yet (it is still `Blocks`)
    let d = decl(PAIRS);
    run(&api(&f), &d, opt(false, Some("admin"))).unwrap();
    assert_eq!(maps(&f), vec![pair("i1", "s1"), pair("s1", "i1")]);
    let w = writes(&f);
    assert!(
        w.iter()
            .all(|l| l.contains("/calendars/i1/") || l.contains("/calendars/s1/")),
        "{w:?}"
    );
    // the whole declaration is refused as a whole, before any write, and says what iCloud has
    let f2 = start(State::pairs_world());
    let e = run(&api(&f2), &d, opt(false, None)).unwrap_err();
    let e = format!("{e:#}");
    assert!(
        e.contains("pair focus")
            && e.contains("no calendar named \"Focus\"")
            && e.contains("Blocks"),
        "{e}"
    );
    assert!(
        writes(&f2).is_empty(),
        "nothing written when one pair does not resolve"
    );
    // an unknown pair name lists the pairs
    let e = run(&api(&f2), &d, opt(true, Some("nope")))
        .unwrap_err()
        .to_string();
    assert!(e.contains("admin, networking, focus"), "{e}");
}

#[test]
fn a_pair_that_lost_one_direction_is_reported_and_restored_and_the_interface_rule_survives() {
    let f = start(State::pairs_world());
    let d = declared_now();
    run(&api(&f), &d, opt(false, None)).unwrap();
    {
        // somebody removed Admin(iCloud) -> admin(ours) and added Networking(iCloud) -> admin(ours) in the screens
        let mut s = f.state.lock().unwrap();
        s.maps.remove(&pair("i1", "s1"));
        s.maps.insert(pair("i2", "s1"));
    }
    let r = run(&api(&f), &d, opt(true, None)).unwrap();
    assert_eq!(r.changes.len(), 1, "{:?}", r.changes);
    assert!(r.changes[0].contains("mapping missing: Admin (owner@icloud.example) -> admin"));
    assert!(
        r.notices
            .iter()
            .any(|n| n.contains("left alone") && n.contains("Networking"))
    );
    run(&api(&f), &d, opt(false, None)).unwrap();
    let m = maps(&f);
    assert!(m.contains(&pair("i1", "s1")), "restored");
    assert!(
        m.contains(&pair("i2", "s1")),
        "the interface's rule survives the replacing PUT"
    );
}

#[test]
fn a_calendar_has_one_partner_and_pairs_stay_apart_from_one_way_rules() {
    let two = PAIRS.replace(
        "\"calendar\": \"networking\"}, \"provider\": {\"account\": \"icloud\", \"calendar\": \"Networking\"}",
        "\"calendar\": \"networking\"}, \"provider\": {\"account\": \"icloud\", \"calendar\": \"Admin\"}",
    );
    let e = load_declaration(&two, &vals()).unwrap_err().to_string();
    assert!(e.contains("already in another pair"), "{e}");

    let same = r#"{"accounts":{"a":{"provider":"caldav","login":"x"}},"pairs":[{"name":"p","server":{"account":"a","calendar":"x"},"provider":{"account":"a","calendar":"y"}}]}"#;
    let e = load_declaration(same, &BTreeMap::new())
        .unwrap_err()
        .to_string();
    assert!(e.contains("both sides are in the account"), "{e}");

    let dup = PAIRS.replace("\"name\": \"networking\"", "\"name\": \"admin\"");
    let e = load_declaration(&dup, &vals()).unwrap_err().to_string();
    assert!(e.contains("used twice"), "{e}");

    // a pair calendar named by a one-way mapping (even by "every calendar of the account")
    let mixed = PAIRS.replace(
        "\"pairs\"",
        "\"mappings\": [{\"from\": {\"account\": \"icloud\"}, \"to\": [{\"account\": \"ours\", \"calendar\": \"extra\"}]}], \"pairs\"",
    );
    let e = load_declaration(&mixed, &vals()).unwrap_err().to_string();
    assert!(e.contains("in a pair and also in a one-way mapping"), "{e}");

    // the one-way echo guard is unchanged: a destination is never also a source
    let f = start(State::world());
    let bad = r#"{"accounts":{"ours":{"provider":"caldav","login":"owner@ours.example"},"icloud":{"provider":"icloud","login":"owner@icloud.example"}},
      "mappings":[{"from":{"account":"icloud"},"to":[{"account":"ours","calendar":"Apple"}]},
                  {"from":{"account":"ours","calendar":"Calendar"},"to":[{"account":"icloud","calendar":"Corbet"}]}]}"#;
    let d = load_declaration(bad, &BTreeMap::new()).unwrap();
    let e = run(&api(&f), &d, opt(false, None)).unwrap_err().to_string();
    assert!(e.contains("echo guard"), "{e}");
    assert!(writes(&f).is_empty());
}

#[test]
fn a_setting_declared_twice_with_different_values_is_refused_before_any_write() {
    let f = start(State::pairs_world());
    let text = PAIRS.replace(
        "\"pairs\"",
        "\"settings\": [{\"account\": \"icloud\", \"set\": {\"excludeEventName\": true}}], \"pairs\"",
    );
    let d = decl(&text.replace("\"Focus\"", "\"Blocks\""));
    let e = run(&api(&f), &d, opt(false, None)).unwrap_err().to_string();
    assert!(e.contains("declared twice with different values"), "{e}");
    assert!(writes(&f).is_empty());
    // the same value in both places is fine
    let text = PAIRS.replace(
        "\"pairs\"",
        "\"settings\": [{\"account\": \"icloud\", \"set\": {\"excludeEventName\": false}}], \"pairs\"",
    );
    run(
        &api(&f),
        &decl(&text.replace("\"Focus\"", "\"Blocks\"")),
        opt(false, None),
    )
    .unwrap();
}

#[test]
fn a_read_only_calendar_of_a_pair_is_refused_by_keeper_and_reported() {
    let f = start(State::pairs_world());
    // our side is writable, the provider side is not: A to B would be refused
    f.state.lock().unwrap().cals[0].writable = false;
    let e = format!(
        "{:#}",
        run(&api(&f), &declared_now(), opt(false, None)).unwrap_err()
    );
    assert!(e.contains("400"), "{e}");
}

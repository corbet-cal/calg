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
fn decl() -> calg::Declaration {
    load_declaration(DECL, &vals()).unwrap()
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

#[test]
fn check_writes_nothing_apply_converges_and_a_second_apply_is_silent() {
    let f = start(State::world());
    // 6 settings (Home, Work: three keys each) + 3 (Calendar) + 3 mappings
    let r = run(
        &api(&f),
        &decl(),
        Options {
            check: true,
            only: None,
        },
    )
    .unwrap();
    assert_eq!(r.changes.len(), 12, "{:?}", r.changes);
    assert!(writes(&f).is_empty(), "check must not write");

    let r = run(
        &api(&f),
        &decl(),
        Options {
            check: false,
            only: None,
        },
    )
    .unwrap();
    assert_eq!(r.changes.len(), 12);
    assert_eq!(
        maps(&f),
        vec![pair("c1", "c4"), pair("c2", "c4"), pair("c5", "c3")]
    );

    let before = writes(&f).len();
    let r = run(
        &api(&f),
        &decl(),
        Options {
            check: false,
            only: None,
        },
    )
    .unwrap();
    assert!(r.changes.is_empty(), "{:?}", r.changes);
    assert_eq!(
        writes(&f).len(),
        before,
        "an idempotent apply sends no write"
    );
    // the dedicated iCloud calendar that receives our entries is not itself a source
    assert!(!maps(&f).iter().any(|(s, _)| s == "c3"));
}

#[test]
fn only_the_declared_keys_are_sent_and_only_when_they_differ() {
    let f = start(State::world());
    // Home already holds one declared value: only the other two are sent
    f.state.lock().unwrap().cals[0]
        .settings
        .insert("excludeEventName".into(), serde_json::json!(false));
    run(
        &api(&f),
        &decl(),
        Options {
            check: false,
            only: None,
        },
    )
    .unwrap();
    let w = writes(&f);
    let home = w
        .iter()
        .find(|l| l.contains("/calendars/c1/settings"))
        .unwrap();
    assert!(
        home.contains("excludeEventDescription")
            && home.contains("excludeEventLocation")
            && !home.contains("excludeEventName"),
        "{home}"
    );
    assert!(!home.contains("customEventName"));
}

#[test]
fn what_a_person_made_in_the_interface_survives_an_apply() {
    let f = start(State::world());
    run(
        &api(&f),
        &decl(),
        Options {
            check: false,
            only: None,
        },
    )
    .unwrap();
    {
        // somebody, in the web interface: an extra mapping from a declared source to an undeclared place,
        // a mapping of an undeclared calendar, and a changed undeclared setting
        let mut s = f.state.lock().unwrap();
        s.maps.insert(pair("c1", "c5"));
        s.maps.insert(pair("c3", "c4"));
        s.cals[2]
            .settings
            .insert("excludeEventName".into(), serde_json::json!(false));
    }
    let r = run(
        &api(&f),
        &decl(),
        Options {
            check: true,
            only: None,
        },
    )
    .unwrap();
    assert!(
        r.changes.is_empty(),
        "undeclared things are not drift: {:?}",
        r.changes
    );
    assert!(
        r.notices
            .iter()
            .any(|n| n.contains("left alone") && n.contains("Home")),
        "{:?}",
        r.notices
    );
    // an apply with nothing declared missing writes nothing, so the extras stay
    run(
        &api(&f),
        &decl(),
        Options {
            check: false,
            only: None,
        },
    )
    .unwrap();
    let m = maps(&f);
    assert!(
        m.contains(&pair("c1", "c5")) && m.contains(&pair("c3", "c4")),
        "{m:?}"
    );
    assert_eq!(
        f.state.lock().unwrap().cals[2].settings["excludeEventName"],
        serde_json::json!(false)
    );
}

#[test]
fn a_replacing_put_still_keeps_the_interface_mapping_when_a_declared_one_is_restored() {
    let f = start(State::world());
    run(
        &api(&f),
        &decl(),
        Options {
            check: false,
            only: None,
        },
    )
    .unwrap();
    {
        // somebody deleted the declared Home -> Apple and added Home -> Calendar
        let mut s = f.state.lock().unwrap();
        s.maps.remove(&pair("c1", "c4"));
        s.maps.insert(pair("c1", "c5"));
    }
    let r = run(
        &api(&f),
        &decl(),
        Options {
            check: true,
            only: None,
        },
    )
    .unwrap();
    assert_eq!(r.changes.len(), 1, "{:?}", r.changes);
    assert!(r.changes[0].starts_with("mapping missing: Home"));
    run(
        &api(&f),
        &decl(),
        Options {
            check: false,
            only: None,
        },
    )
    .unwrap();
    let m = maps(&f);
    assert!(m.contains(&pair("c1", "c4")), "declared mapping restored");
    assert!(
        m.contains(&pair("c1", "c5")),
        "the interface's mapping survives Keeper's replace"
    );
}

#[test]
fn a_declared_setting_changed_in_the_interface_is_reported_then_restored_on_apply() {
    let f = start(State::world());
    run(
        &api(&f),
        &decl(),
        Options {
            check: false,
            only: None,
        },
    )
    .unwrap();
    f.state.lock().unwrap().cals[0]
        .settings
        .insert("excludeEventName".into(), serde_json::json!(true));
    let r = run(
        &api(&f),
        &decl(),
        Options {
            check: true,
            only: None,
        },
    )
    .unwrap();
    assert_eq!(r.changes.len(), 1);
    assert!(r.changes[0].contains("Home") && r.changes[0].contains("excludeEventName"));
    assert_eq!(
        f.state.lock().unwrap().cals[0].settings["excludeEventName"],
        serde_json::json!(true),
        "check restored nothing"
    );
    run(
        &api(&f),
        &decl(),
        Options {
            check: false,
            only: None,
        },
    )
    .unwrap();
    assert_eq!(
        f.state.lock().unwrap().cals[0].settings["excludeEventName"],
        serde_json::json!(false)
    );
}

#[test]
fn the_echo_guard_refuses_a_calendar_that_is_both_source_and_destination() {
    let f = start(State::world());
    let bad = r#"{"accounts":{"ours":{"provider":"caldav","login":"owner@ours.example"},"icloud":{"provider":"icloud","login":"owner@icloud.example"}},
      "mappings":[{"from":{"account":"icloud"},"to":[{"account":"ours","calendar":"Apple"}]},
                  {"from":{"account":"ours","calendar":"Calendar"},"to":[{"account":"icloud","calendar":"Corbet"}]}]}"#;
    // iCloud as a whole is a source, and Corbet (iCloud) is a destination: a copy of our own entry would travel on
    let d = load_declaration(bad, &BTreeMap::new()).unwrap();
    let e = run(
        &api(&f),
        &d,
        Options {
            check: false,
            only: None,
        },
    )
    .unwrap_err()
    .to_string();
    assert!(e.contains("echo guard"), "{e}");
    assert!(writes(&f).is_empty(), "refused before the first write");
}

#[test]
fn unknown_account_or_calendar_changes_nothing_and_says_what_exists() {
    let f = start(State::world());
    let d = load_declaration(&DECL.replace("\"Apple\"", "\"Nowhere\""), &vals()).unwrap();
    let e = run(
        &api(&f),
        &d,
        Options {
            check: false,
            only: None,
        },
    )
    .unwrap_err()
    .to_string();
    assert!(
        e.contains("no calendar named \"Nowhere\"") && e.contains("Apple"),
        "{e}"
    );
    assert!(writes(&f).is_empty());
    let d = load_declaration(
        DECL,
        &[("ICLOUD_LOGIN".to_string(), "other@x.example".to_string())].into(),
    )
    .unwrap();
    let e = run(
        &api(&f),
        &d,
        Options {
            check: false,
            only: None,
        },
    )
    .unwrap_err()
    .to_string();
    assert!(e.contains("connect it in the web interface first"), "{e}");
}

#[test]
fn a_read_only_destination_is_refused_by_keeper_and_reported() {
    let f = start(State::world());
    f.state.lock().unwrap().cals[3].writable = false;
    let e = format!(
        "{:#}",
        run(
            &api(&f),
            &decl(),
            Options {
                check: false,
                only: None
            }
        )
        .unwrap_err()
    );
    assert!(e.contains("400"), "{e}");
}

#[test]
fn a_wrong_token_is_a_clear_error() {
    let f = start(State::world());
    let e = run(
        &Client::new(&f.url, "kpr_wrong"),
        &decl(),
        Options {
            check: true,
            only: None,
        },
    )
    .unwrap_err()
    .to_string();
    assert!(e.contains("401"), "{e}");
}

#[test]
fn declaration_validation() {
    assert!(
        load_declaration(DECL, &BTreeMap::new())
            .unwrap_err()
            .to_string()
            .contains("@ICLOUD_LOGIN@")
    );
    let typo = r#"{"accounts":{"a":{"provider":"caldav","login":"x"}},"settings":[{"account":"a","set":{"excludeEventNam":false}}]}"#;
    assert!(
        load_declaration(typo, &BTreeMap::new())
            .unwrap_err()
            .to_string()
            .contains("not one Keeper accepts")
    );
    let ty = r#"{"accounts":{"a":{"provider":"caldav","login":"x"}},"settings":[{"account":"a","set":{"excludeEventName":"no"}}]}"#;
    assert!(
        load_declaration(ty, &BTreeMap::new())
            .unwrap_err()
            .to_string()
            .contains("wrong type")
    );
    let acct = r#"{"accounts":{},"mappings":[{"from":{"account":"z"},"to":[{"account":"z"}]}]}"#;
    assert!(
        load_declaration(acct, &BTreeMap::new())
            .unwrap_err()
            .to_string()
            .contains("not declared")
    );
}

//! A fake Keeper: the routes of `/api/v1` that calg uses, with Keeper 2.34.5's semantics as read from its
//! source (bearer `kpr_` token; PUT destinations REPLACES the list; PATCH settings takes a subset of keys;
//! a destination must be writable). It records every request so tests can prove what calg sent.
#![allow(dead_code)]
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex};

pub const TOKEN: &str = "kpr_testtoken";

pub struct Cal {
    pub id: String,
    pub name: String,
    pub account: String,
    pub writable: bool,
    pub settings: BTreeMap<String, Value>,
}

#[derive(Default)]
pub struct State {
    pub accounts: Vec<Value>,
    pub cals: Vec<Cal>,
    pub maps: BTreeSet<(String, String)>,
    pub log: Vec<String>,
}

pub struct Fake {
    pub url: String,
    pub state: Arc<Mutex<State>>,
}

fn default_settings() -> BTreeMap<String, Value> {
    [
        ("excludeEventName", json!(true)),
        ("excludeEventDescription", json!(true)),
        ("excludeEventLocation", json!(true)),
        ("excludeAllDayEvents", json!(false)),
        ("customEventName", json!("{{calendar_name}}")),
        ("excludeTitleKeywords", json!([])),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_string(), v))
    .collect()
}

impl State {
    /// The test world: an iCloud account with three calendars and our server with two writable ones.
    pub fn world() -> State {
        let mut st = State {
            accounts: vec![
                json!({"id":"a1","provider":"icloud","accountIdentifier":"owner@icloud.example","email":null,"needsReauthentication":false}),
                json!({"id":"a2","provider":"caldav","accountIdentifier":"owner@ours.example","email":null,"needsReauthentication":false}),
            ],
            ..State::default()
        };
        for (id, name, acct, w) in [
            ("c1", "Home", "owner@icloud.example", true),
            ("c2", "Work", "owner@icloud.example", true),
            ("c3", "Corbet", "owner@icloud.example", true),
            ("c4", "Apple", "owner@ours.example", true),
            ("c5", "Calendar", "owner@ours.example", true),
        ] {
            st.cals.push(Cal {
                id: id.into(),
                name: name.into(),
                account: acct.into(),
                writable: w,
                settings: default_settings(),
            });
        }
        st
    }
}

fn respond(code: u16, body: &Value) -> String {
    let b = body.to_string();
    format!(
        "HTTP/1.1 {code} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{b}",
        b.len()
    )
}

fn handle(st: &mut State, method: &str, path: &str, auth: &str, body: &str) -> (u16, Value) {
    st.log.push(format!("{method} {path} {body}"));
    if auth != format!("Bearer {TOKEN}") {
        return (401, json!({"error":null}));
    }
    let body: Value = serde_json::from_str(body).unwrap_or(Value::Null);
    let parts: Vec<&str> = path.trim_matches('/').split('/').collect();
    match (method, parts.as_slice()) {
        ("GET", ["api", "v1", "accounts"]) => (200, Value::Array(st.accounts.clone())),
        ("GET", ["api", "v1", "calendars"]) => (
            200,
            Value::Array(
                st.cals
                    .iter()
                    .map(|c| json!({"id":c.id,"name":c.name,"provider":"X","account":c.account}))
                    .collect(),
            ),
        ),
        ("GET", ["api", "v1", "mappings"]) => (
            200,
            json!({"mappings": st.maps.iter().map(|(s,d)| json!({"sourceCalendarId":s,"destinationCalendarId":d})).collect::<Vec<_>>()}),
        ),
        ("GET", ["api", "v1", "calendars", id, "settings"]) => {
            match st.cals.iter().find(|c| c.id == *id) {
                Some(c) => (200, Value::Object(c.settings.clone().into_iter().collect())),
                None => (404, json!({"error":"not found"})),
            }
        }
        ("PATCH", ["api", "v1", "calendars", id, "settings"]) => {
            let Some(c) = st.cals.iter_mut().find(|c| c.id == *id) else {
                return (404, json!({}));
            };
            for (k, v) in body.as_object().unwrap() {
                c.settings.insert(k.clone(), v.clone());
            }
            (200, json!({"ok":true}))
        }
        ("PUT", ["api", "v1", "calendars", id, "destinations"]) => {
            let ids: Vec<String> = body["calendarIds"]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| v.as_str().unwrap().to_string())
                .collect();
            for d in &ids {
                if !st.cals.iter().any(|c| &c.id == d && c.writable) {
                    return (400, json!({"error":"Some destination calendars not found"}));
                }
            }
            st.maps.retain(|(s, d)| s != id || ids.contains(d)); // Keeper replaces: anything not sent is deleted
            for d in ids {
                st.maps.insert((id.to_string(), d));
            }
            (200, json!({"success":true}))
        }
        _ => (404, json!({"error":"no route"})),
    }
}

pub fn start(state: State) -> Fake {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", l.local_addr().unwrap());
    let state = Arc::new(Mutex::new(state));
    let st = state.clone();
    std::thread::spawn(move || {
        for conn in l.incoming() {
            let Ok(mut conn) = conn else { continue };
            let mut r = BufReader::new(conn.try_clone().unwrap());
            let mut line = String::new();
            if r.read_line(&mut line).unwrap_or(0) == 0 {
                continue;
            }
            let mut it = line.split_whitespace();
            let (method, path) = (
                it.next().unwrap_or("").to_string(),
                it.next().unwrap_or("").to_string(),
            );
            let (mut auth, mut len) = (String::new(), 0usize);
            loop {
                let mut h = String::new();
                r.read_line(&mut h).unwrap();
                let h = h.trim_end().to_string();
                if h.is_empty() {
                    break;
                }
                let low = h.to_lowercase();
                if let Some(v) = low.strip_prefix("content-length:") {
                    len = v.trim().parse().unwrap_or(0);
                }
                if low.starts_with("authorization:") {
                    auth = h["authorization:".len()..].trim().to_string();
                }
            }
            let mut buf = vec![0u8; len];
            r.read_exact(&mut buf).unwrap();
            let (code, v) = handle(
                &mut st.lock().unwrap(),
                &method,
                &path,
                &auth,
                &String::from_utf8_lossy(&buf),
            );
            let _ = conn.write_all(respond(code, &v).as_bytes());
        }
    });
    Fake { url, state }
}

pub const DECL: &str = r#"{
  "accounts": {
    "ours":   {"provider": "caldav",  "login": "owner@ours.example"},
    "icloud": {"provider": "icloud",  "login": "@ICLOUD_LOGIN@"}
  },
  "settings": [
    {"account": "icloud", "except": ["Corbet"], "set": {"excludeEventName": false, "excludeEventDescription": false, "excludeEventLocation": false}},
    {"account": "ours", "calendar": "Calendar", "set": {"excludeEventName": false, "excludeEventDescription": false, "excludeEventLocation": false}}
  ],
  "mappings": [
    {"from": {"account": "icloud", "except": ["Corbet"]}, "to": [{"account": "ours", "calendar": "Apple"}]},
    {"from": {"account": "ours", "calendar": "Calendar"}, "to": [{"account": "icloud", "calendar": "Corbet"}]}
  ]
}"#;

impl State {
    /// The two-way world: an iCloud account with three calendars (the third still has its old name `Blocks`) and
    /// our server with three writable calendars of the same purposes.
    pub fn pairs_world() -> State {
        let mut st = State {
            accounts: vec![
                json!({"id":"a1","provider":"icloud","accountIdentifier":"owner@icloud.example","email":null,"needsReauthentication":false}),
                json!({"id":"a2","provider":"caldav","accountIdentifier":"owner@ours.example","email":null,"needsReauthentication":false}),
            ],
            ..State::default()
        };
        for (id, name, acct) in [
            ("i1", "Admin", "owner@icloud.example"),
            ("i2", "Networking", "owner@icloud.example"),
            ("i3", "Blocks", "owner@icloud.example"),
            ("s1", "admin", "owner@ours.example"),
            ("s2", "networking", "owner@ours.example"),
            ("s3", "focus", "owner@ours.example"),
        ] {
            st.cals.push(Cal {
                id: id.into(),
                name: name.into(),
                account: acct.into(),
                writable: true,
                settings: default_settings(),
            });
        }
        st
    }
}

/// Two pairs that exist and one (`focus`) whose provider calendar has not been renamed yet.
pub const PAIRS: &str = r#"{
  "user": "owner",
  "accounts": {
    "ours":   {"provider": "caldav",  "login": "owner@ours.example"},
    "icloud": {"provider": "icloud",  "login": "@ICLOUD_LOGIN@"}
  },
  "pairs": [
    {"name": "admin",      "server": {"account": "ours", "calendar": "admin"},      "provider": {"account": "icloud", "calendar": "Admin"},
     "set": {"excludeEventName": false, "excludeEventDescription": false, "excludeEventLocation": false}},
    {"name": "networking", "server": {"account": "ours", "calendar": "networking"}, "provider": {"account": "icloud", "calendar": "Networking"},
     "set": {"excludeEventName": false, "excludeEventDescription": false, "excludeEventLocation": false}},
    {"name": "focus",      "server": {"account": "ours", "calendar": "focus"},      "provider": {"account": "icloud", "calendar": "Focus"},
     "set": {"excludeEventName": false, "excludeEventDescription": false, "excludeEventLocation": false}}
  ]
}"#;

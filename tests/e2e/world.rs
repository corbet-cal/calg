//! The local world of the end-to-end tests: our server (Stalwart), theirs (Radicale) and the mail sink, as
//! `tests/e2e/run.sh` starts them. Plain blocking HTTP is enough for fixtures.
#![allow(dead_code)]
use std::{collections::BTreeMap, path::PathBuf, time::Duration};

use calg::b64;
use calg::engine::{Access, Endpoints, Secret, Start};

pub fn env(k: &str) -> String {
    std::env::var(k)
        .unwrap_or_else(|_| panic!("{k} is not set: run the e2e tests through tests/e2e/run.sh"))
}

#[derive(Clone)]
pub struct Server {
    pub base: String,
    pub user: String,
    pub pass: String,
    /// Stalwart makes calendars with an extended MKCOL, Radicale with MKCALENDAR.
    pub mkcol: bool,
}

impl Server {
    pub fn ours() -> Server {
        Server {
            base: env("CALG_E2E_OURS"),
            user: env("CALG_E2E_OURS_USER"),
            pass: env("CALG_E2E_OURS_PASS"),
            mkcol: true,
        }
    }
    pub fn theirs() -> Server {
        Server {
            base: env("CALG_E2E_THEIRS"),
            user: env("CALG_E2E_THEIRS_USER"),
            pass: env("CALG_E2E_THEIRS_PASS"),
            mkcol: false,
        }
    }
    pub fn access(&self) -> Access {
        Access {
            url: self.base.clone(),
            start: Start::Home,
            user: self.user.clone(),
            secret: Secret::new(self.pass.clone()),
        }
    }
    /// The path of the collection home, as a server writes it.
    pub fn home(&self) -> String {
        let rest = self
            .base
            .split_once("://")
            .map_or(self.base.as_str(), |(_, r)| r);
        format!("/{}", rest.split_once('/').map_or("", |(_, p)| p))
    }
    pub fn href(&self, cal: &str) -> String {
        format!("{}{cal}/", self.home())
    }

    fn auth(&self) -> String {
        format!(
            "Basic {}",
            b64::encode(format!("{}:{}", self.user, self.pass).as_bytes())
        )
    }

    fn call(
        &self,
        method: &str,
        path: &str,
        headers: &[(&str, &str)],
        body: &str,
    ) -> (u16, String) {
        let url = format!(
            "{}{path}",
            self.base
                .split("://")
                .next()
                .map(|s| format!("{s}://"))
                .unwrap_or_default()
                + self
                    .base
                    .split("://")
                    .nth(1)
                    .and_then(|r| r.split('/').next())
                    .unwrap_or("")
        );
        // Error statuses are answers here, and the WebDAV methods are not the standard ones.
        let agent: ureq::Agent = ureq::Agent::config_builder()
            .timeout_global(Some(Duration::from_secs(30)))
            .http_status_as_error(false)
            .allow_non_standard_methods(true)
            .build()
            .into();
        let mut req = ureq::http::Request::builder()
            .method(method)
            .uri(&url)
            .header("Authorization", self.auth());
        for (k, v) in headers {
            req = req.header(*k, *v);
        }
        match agent.run(req.body(body.to_owned()).expect("request")) {
            Ok(mut r) => {
                let s = r.status().as_u16();
                (s, r.body_mut().read_to_string().unwrap_or_default())
            }
            Err(e) => panic!("{method} {url}: {e}"),
        }
    }

    pub fn mkcal(&self, name: &str) {
        let path = self.href(name);
        let (code, body) = if self.mkcol {
            self.call("MKCOL", &path, &[("Content-Type", "application/xml")], &format!(
                "<D:mkcol xmlns:D='DAV:' xmlns:C='urn:ietf:params:xml:ns:caldav'><D:set><D:prop><D:resourcetype><D:collection/><C:calendar/></D:resourcetype><D:displayname>{name}</D:displayname></D:prop></D:set></D:mkcol>"))
        } else {
            self.call("MKCALENDAR", &path, &[("Content-Type", "application/xml")], &format!(
                "<?xml version='1.0'?><mkcalendar xmlns='DAV:' xmlns:C='urn:ietf:params:xml:ns:caldav'><set><prop><displayname>{name}</displayname></prop></set></mkcalendar>"))
        };
        assert!(code < 300, "make calendar {name}: {code} {body}");
    }

    /// A collection that holds reminders only (VTODO): a calendar by its resource type, not for events.
    pub fn mkcal_reminders(&self, name: &str) {
        let path = self.href(name);
        let set = "<C:supported-calendar-component-set><C:comp name='VTODO'/></C:supported-calendar-component-set>";
        let (code, body) = if self.mkcol {
            self.call("MKCOL", &path, &[("Content-Type", "application/xml")], &format!(
                "<D:mkcol xmlns:D='DAV:' xmlns:C='urn:ietf:params:xml:ns:caldav'><D:set><D:prop><D:resourcetype><D:collection/><C:calendar/></D:resourcetype><D:displayname>{name}</D:displayname>{set}</D:prop></D:set></D:mkcol>"))
        } else {
            self.call("MKCALENDAR", &path, &[("Content-Type", "application/xml")], &format!(
                "<?xml version='1.0'?><mkcalendar xmlns='DAV:' xmlns:C='urn:ietf:params:xml:ns:caldav'><set><prop><displayname>{name}</displayname>{set}</prop></set></mkcalendar>"))
        };
        assert!(code < 300, "make reminders list {name}: {code} {body}");
    }

    pub fn put(&self, cal: &str, uid: &str, ics: &str) -> u16 {
        let (c, b) = self.call(
            "PUT",
            &format!("{}{uid}.ics", self.href(cal)),
            &[("Content-Type", "text/calendar")],
            ics,
        );
        assert!(c < 300, "PUT {cal}/{uid}: {c} {b}");
        c
    }

    pub fn delete(&self, cal: &str, uid: &str) {
        let (c, b) = self.call("DELETE", &format!("{}{uid}.ics", self.href(cal)), &[], "");
        assert!(c < 300, "DELETE {cal}/{uid}: {c} {b}");
    }

    pub fn exists(&self, cal: &str) -> bool {
        self.call("PROPFIND", &self.href(cal), &[("Depth", "0")], "")
            .0
            < 300
    }

    pub fn raw(&self, cal: &str, uid: &str) -> Option<String> {
        let (c, b) = self.call("GET", &format!("{}{uid}.ics", self.href(cal)), &[], "");
        (c < 300).then_some(b)
    }

    /// uid to summary of every event of a calendar.
    pub fn events(&self, cal: &str) -> BTreeMap<String, String> {
        let (c, body) = self.call(
            "REPORT",
            &self.href(cal),
            &[("Depth", "1"), ("Content-Type", "application/xml")],
            "<c:calendar-query xmlns:d='DAV:' xmlns:c='urn:ietf:params:xml:ns:caldav'><d:prop><c:calendar-data/></d:prop><c:filter><c:comp-filter name='VCALENDAR'/></c:filter></c:calendar-query>",
        );
        assert!(c < 300, "REPORT {cal}: {c}");
        let text = body.replace("&#13;", "").replace("\r", "");
        let mut out = BTreeMap::new();
        for block in text.split("BEGIN:VEVENT").skip(1) {
            let block = block.split("END:VEVENT").next().unwrap_or("");
            let get = |k: &str| {
                block
                    .lines()
                    .find_map(|l| l.strip_prefix(k))
                    .map(str::to_owned)
            };
            if let Some(uid) = get("UID:") {
                out.insert(uid, get("SUMMARY:").unwrap_or_default());
            }
        }
        out
    }
}

pub fn endpoints() -> Endpoints {
    Endpoints {
        ours: Server::ours().access(),
        theirs: Server::theirs().access(),
    }
}

/// An event as text. `extra` are full content lines (ORGANIZER, ATTENDEE, ...).
pub fn ics(uid: &str, summary: &str, seq: u32, extra: &[&str]) -> String {
    let mut s = format!(
        "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//calg e2e//EN\r\nBEGIN:VEVENT\r\nUID:{uid}\r\nDTSTAMP:20261214T120000Z\r\nDTSTART:20270105T090000Z\r\nDTEND:20270105T100000Z\r\nSUMMARY:{summary}\r\nSEQUENCE:{seq}\r\n"
    );
    for l in extra {
        s.push_str(l);
        s.push_str("\r\n");
    }
    s.push_str("END:VEVENT\r\nEND:VCALENDAR\r\n");
    s
}

pub fn mail_dir() -> PathBuf {
    PathBuf::from(env("CALG_E2E_MAILS"))
}

/// How many mails the sink received so far.
pub fn mails() -> usize {
    std::fs::read_dir(mail_dir())
        .map(|d| {
            d.flatten()
                .filter(|e| e.file_name().to_string_lossy().ends_with(".eml"))
                .count()
        })
        .unwrap_or(0)
}

/// The sink's log lines (who a mail was for).
pub fn mail_log() -> String {
    std::fs::read_to_string(mail_dir().join("log")).unwrap_or_default()
}

/// Our server mails from a queue, a few seconds after a write. A mail that would be sent has reached the
/// sink after this grace; there is no event to wait on.
pub async fn grace() {
    tokio::time::sleep(Duration::from_secs(6)).await;
}

/// A unique name for a calendar of one test.
pub fn unique(prefix: &str) -> String {
    format!(
        "{prefix}{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_millis() % 1_000_000_000)
    )
}

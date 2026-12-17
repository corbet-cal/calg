//! The local world of the end-to-end tests: our server (Stalwart), theirs (Radicale) and the mail sink, as
//! `tests/e2e/run.sh` starts them. Plain blocking HTTP is enough for fixtures.
#![allow(dead_code)]
use std::{
    collections::BTreeMap,
    fmt,
    future::Future,
    path::PathBuf,
    pin::Pin,
    sync::{Arc, OnceLock},
    time::Duration,
};

use calg::b64;
use calg::engine::{Access, Bearer, BearerError, Endpoints, Secret, Start};

pub fn env(k: &str) -> String {
    std::env::var(k)
        .unwrap_or_else(|_| panic!("{k} is not set: run the e2e tests through tests/e2e/run.sh"))
}

/// The identity provider of the local world and our server's directory that takes it (Stalwart 1.2.4, an Oidc
/// directory as in production: the issuer, the audiences it accepts, the claim `mailbox` names the account). It
/// runs on a runtime of its own that lives as long as the process: every test shares it.
pub const IDP_ADDR: &str = "127.0.0.1:9100";
/// The client of the sync page at the identity provider, and the only audience our server accepts.
pub const CLIENT: &str = "calg";
pub const SCOPE: &str = "openid profile offline_access";

/// The second account of the world: its default calendar is shared with alice.
pub const SHARER: &str = "sharer";

pub struct OidcWorld {
    /// The address of the shared calendar, as alice's home lists it.
    pub shared: String,
    pub idp: crate::idp::Idp,
    /// An access token of alice for the client (an hour), for fixtures and for the engine tests.
    pub fixture_token: String,
}

fn jmap(call: serde_json::Value) -> serde_json::Value {
    jmap_as("admin", "adminpw", call)
}

fn jmap_as(user: &str, pass: &str, call: serde_json::Value) -> serde_json::Value {
    let agent: ureq::Agent = ureq::Agent::config_builder()
        .timeout_global(Some(Duration::from_secs(60)))
        .http_status_as_error(false)
        .build()
        .into();
    let mut r = agent
        .post("http://127.0.0.1:8080/jmap")
        .header(
            "Authorization",
            format!("Basic {}", b64::encode(format!("{user}:{pass}").as_bytes())),
        )
        .header("Content-Type", "application/json")
        .send(call.to_string())
        .expect("jmap");
    serde_json::from_str(&r.body_mut().read_to_string().expect("jmap body")).expect("jmap answer")
}

fn jmap_ok(methods: serde_json::Value) -> serde_json::Value {
    let answer = jmap(serde_json::json!({
        "using": ["urn:ietf:params:jmap:core", "urn:stalwart:jmap"],
        "methodCalls": methods,
    }));
    for m in answer["methodResponses"].as_array().expect("responses") {
        assert_ne!(m[0], "error", "jmap: {answer}");
        for k in ["notCreated", "notUpdated"] {
            assert!(
                m[1][k].as_object().is_none_or(|o| o.is_empty()),
                "jmap {k}: {answer}"
            );
        }
    }
    answer
}

/// Another account on our server, and its default calendar shared with alice (read and write), the way a calendar of
/// a second account (a person, a group) comes into alice's home: Stalwart lists it there next to her own, under the
/// address of the account that owns it. Returns that address. It has to run BEFORE our server gets its Oidc
/// directory (`oidc()` does that): an account of an external directory has no credentials to set.
fn share_default_calendar_with_alice(name: &str) -> String {
    const PW: &str = "violet-lantern-quartz-ember-93";
    let cal = [
        "urn:ietf:params:jmap:core",
        "urn:ietf:params:jmap:calendars",
    ];
    let reg = jmap_ok(serde_json::json!([["x:Account/get", { "ids": null }, "g"]]));
    let accounts = reg["methodResponses"][0][1]["list"]
        .as_array()
        .expect("accounts")
        .clone();
    let alice = &accounts
        .iter()
        .find(|a| a["name"] == "alice")
        .expect("alice");
    let made = jmap_ok(serde_json::json!([[
        "x:Account/set",
        { "create": { "n": {
            "@type": "User",
            "name": name,
            "domainId": alice["domainId"],
            "credentials": { "0": { "@type": "Password", "secret": PW } }
        } } },
        "a"
    ]]));
    let id = made["methodResponses"][0][1]["created"]["n"]["id"]
        .as_str()
        .expect("the new account's id")
        .to_owned();
    let user = format!("{name}@test.local");
    let own = |methods: serde_json::Value| {
        let answer = jmap_as(
            &user,
            PW,
            serde_json::json!({ "using": cal, "methodCalls": methods }),
        );
        assert_ne!(answer["methodResponses"][0][0], "error", "jmap: {answer}");
        answer
    };
    let got = own(serde_json::json!([["Calendar/get", { "accountId": id }, "g"]]));
    let default = got["methodResponses"][0][1]["list"]
        .as_array()
        .expect("calendars")
        .iter()
        .find(|c| c["isDefault"] == true)
        .unwrap_or_else(|| panic!("a default calendar of {user}: {got}"))
        .clone();
    let rights = serde_json::json!({
        "mayReadFreeBusy": true, "mayReadItems": true, "mayWriteAll": true, "mayWriteOwn": true,
        "mayUpdatePrivate": true, "mayRSVP": true, "mayDelete": false, "mayShare": false,
        "maySetMetadata": false
    });
    let set = own(serde_json::json!([[
        "Calendar/set",
        { "accountId": id, "update": { default["id"].as_str().expect("id"): { "shareWith": { alice["id"].as_str().expect("alice id"): rights } } } },
        "s"
    ]]));
    assert!(
        set["methodResponses"][0][1]["updated"].is_object(),
        "share: {set}"
    );
    format!("/dav/cal/{name}%40test.local/default/")
}

/// Starts the provider and points our server at it (once per process). Our server then takes only the bearer
/// tokens of that provider for an account (the claim `mailbox`) and only for the audience `calg`.
pub fn oidc() -> &'static OidcWorld {
    static WORLD: OnceLock<OidcWorld> = OnceLock::new();
    WORLD.get_or_init(|| {
        // a thread of its own owns the provider's runtime for the life of the process
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .expect("the provider's runtime");
            rt.block_on(async {
                let idp =
                    crate::idp::start_on(IDP_ADDR, "alice", Some("alice@test.local")).await;
                tx.send(idp).expect("hand over the provider");
                std::future::pending::<()>().await
            })
        });
        let idp = rx.recv().expect("the provider");
        let shared = share_default_calendar_with_alice(SHARER);
        if std::env::var_os("CALG_E2E_TRACE").is_some() {
            // for a failing run: what our server says about every sign-in (the log is `sw.log` of the world)
            jmap_ok(serde_json::json!([
                ["x:Tracer/set", { "create": { "t": { "@type": "Stdout", "enable": true, "level": "debug", "ansi": false, "buffered": false } } }, "t"],
                ["x:Action/set", { "create": { "r": { "@type": "ReloadSettings" } } }, "r"]
            ]));
        }
        let made = jmap_ok(serde_json::json!([[
            "x:Directory/set",
            { "create": { "d": {
                "@type": "Oidc",
                "description": "the local identity provider",
                "issuerUrl": idp.base,
                "acceptedAudiences": { CLIENT: true },
                "claimUsername": "mailbox",
                "opaqueTokenValidation": "none",
                "skipAudienceValidation": false,
                "unscopedTokens": "interoperable",
                "allowIdTokenClaims": false,
                "allowInvalidCerts": false,
                "trustedProvider": false,
                "lenientIssuerMatch": false
            } } },
            "a"
        ]]));
        let id = made["methodResponses"][0][1]["created"]["d"]["id"]
            .as_str()
            .expect("the directory's id")
            .to_owned();
        jmap_ok(serde_json::json!([[
            "x:Authentication/set",
            { "update": { "singleton": { "directoryId": id } } },
            "b"
        ]]));
        // as the deployment's job does: the settings are read again, then the caches are emptied
        jmap_ok(serde_json::json!([[
            "x:Action/set",
            { "create": { "r": { "@type": "ReloadSettings" } } },
            "r"
        ]]));
        jmap_ok(serde_json::json!([[
            "x:Action/set",
            { "create": { "c": { "@type": "InvalidateCaches" } } },
            "c"
        ]]));
        let (fixture_token, _) = idp.issue(CLIENT, SCOPE);
        OidcWorld {
            shared,
            idp,
            fixture_token,
        }
    })
}

/// A token that is never renewed: the engine tests run for seconds.
pub struct FixedBearer(pub String);

impl fmt::Debug for FixedBearer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("FixedBearer")
    }
}

impl Bearer for FixedBearer {
    fn token(&self) -> Pin<Box<dyn Future<Output = Result<Secret, BearerError>> + Send + '_>> {
        Box::pin(std::future::ready(Ok(Secret::new(self.0.clone()))))
    }
}

#[derive(Clone)]
pub struct Server {
    pub base: String,
    pub user: String,
    pub pass: String,
    /// Stalwart makes calendars with an extended MKCOL, Radicale with MKCALENDAR.
    pub mkcol: bool,
    /// A bearer token instead of the password.
    pub bearer: Option<String>,
}

impl Server {
    /// Our server, reached the way production reaches it: with the person's access token from the identity provider.
    pub fn ours() -> Server {
        Server {
            base: env("CALG_E2E_OURS"),
            user: env("CALG_E2E_OURS_USER"),
            pass: String::new(),
            mkcol: true,
            bearer: Some(oidc().fixture_token.clone()),
        }
    }
    pub fn theirs() -> Server {
        Server {
            base: env("CALG_E2E_THEIRS"),
            user: env("CALG_E2E_THEIRS_USER"),
            pass: env("CALG_E2E_THEIRS_PASS"),
            mkcol: false,
            bearer: None,
        }
    }
    pub fn access(&self) -> Access {
        Access {
            url: self.base.clone(),
            start: Start::Home,
            user: self.user.clone(),
            secret: Secret::new(self.pass.clone()),
            bearer: self
                .bearer
                .clone()
                .map(|t| Arc::new(FixedBearer(t)) as Arc<dyn Bearer>),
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
        match &self.bearer {
            Some(t) => format!("Bearer {t}"),
            None => format!(
                "Basic {}",
                b64::encode(format!("{}:{}", self.user, self.pass).as_bytes())
            ),
        }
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

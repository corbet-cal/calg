//! The owner's declaration: `people.<name>` as JSON (the shape is the one of the calsync2 addendum,
//! section C), rendered at deploy, loaded at start and again on every change of the file (D5: an inotify
//! watch on its directory, no timer).
//!
//! ```json
//! { "people": { "alice": {
//!     "server": { "account": "alice" },
//!     "own": ["main", "focus"],
//!     "external": { "icloud": {
//!         "provider": "icloud", "login": "me@icloud.example", "url": "https://caldav.icloud.com/",
//!         "import": "all", "match": { "Blocks": "focus", "Erinnerungen": null },
//!         "export": { "own": "all", "shared": "all" },
//!         "pairs": [ { "ours": "focus", "theirs": "Blocks", "direction": "both", "why": "my phone shows it" } ]
//!     } } } } }
//! ```
//!
//! Unknown keys are ignored (the file also serves other tools). A declared pair is locked in the page and
//! shows its `why`; a declared `direction: "off"` is a pair `off` with origin `declared` ("never").

use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    time::Duration,
};

use call::slots::g::{Direction, Provider};
use futures_util::StreamExt;
use inotify::{Inotify, WatchMask};
use serde::{Deserialize, Deserializer};
use tokio::sync::mpsc;

/// `"all"`, `"none"` or a list of names.
#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub enum Selection {
    #[default]
    All,
    None,
    Names(Vec<String>),
}

impl<'de> Deserialize<'de> for Selection {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Raw {
            Word(String),
            List(Vec<String>),
        }
        match Raw::deserialize(d)? {
            Raw::Word(w) if w == "all" => Ok(Selection::All),
            Raw::Word(w) if w == "none" => Ok(Selection::None),
            Raw::Word(w) => Err(serde::de::Error::custom(format!(
                "expected \"all\", \"none\" or a list, got {w:?}"
            ))),
            Raw::List(l) => Ok(Selection::Names(l)),
        }
    }
}

impl Selection {
    /// Whether `name` is selected (names compare without regard to case).
    pub fn has(&self, name: &str) -> bool {
        match self {
            Selection::All => true,
            Selection::None => false,
            Selection::Names(l) => l.iter().any(|n| n.eq_ignore_ascii_case(name)),
        }
    }
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
pub struct Export {
    #[serde(default)]
    pub own: Selection,
    #[serde(default)]
    pub shared: Selection,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
pub struct DeclaredPair {
    /// The name of our calendar.
    pub ours: String,
    /// The name of their calendar.
    pub theirs: String,
    #[serde(default = "both")]
    pub direction: Direction,
    /// Shown to the person next to the lock.
    pub why: String,
}

fn both() -> Direction {
    Direction::Both
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
pub struct ExternalDecl {
    pub provider: Provider,
    pub login: String,
    /// The CalDAV address of theirs; for `icloud` and `fastmail` the provider's own is the default.
    #[serde(default)]
    pub url: Option<String>,
    #[serde(default)]
    pub import: Selection,
    /// Their calendar name to ours; `null`: never import it.
    #[serde(default, rename = "match")]
    pub matches: BTreeMap<String, Option<String>>,
    #[serde(default)]
    pub export: Export,
    #[serde(default)]
    pub pairs: Vec<DeclaredPair>,
}

impl ExternalDecl {
    /// The CalDAV address of theirs.
    pub fn address(&self) -> Option<String> {
        match (&self.url, self.provider) {
            (Some(u), _) => Some(u.clone()),
            (None, Provider::Icloud) => Some("https://caldav.icloud.com/".into()),
            (None, Provider::Fastmail) => Some("https://caldav.fastmail.com/".into()),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
pub struct ServerDecl {
    /// The account name in the address of the person's calendar home on our server (`{account}` of `--ours-url`);
    /// absent: the person's name. It is no login: the person's own sign-in with the identity provider reaches it.
    #[serde(default)]
    pub account: Option<String>,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
pub struct PersonDecl {
    #[serde(default)]
    pub server: ServerDecl,
    /// The names of the person's own calendars.
    #[serde(default)]
    pub own: Vec<String>,
    #[serde(default)]
    pub external: BTreeMap<String, ExternalDecl>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Declaration {
    pub people: BTreeMap<String, PersonDecl>,
}

impl Declaration {
    /// Reads the JSON text: either `{ "people": { ... } }` or the map of people itself.
    pub fn parse(text: &str) -> Result<Declaration, String> {
        let v: serde_json::Value =
            serde_json::from_str(text).map_err(|e| format!("the declaration is not JSON: {e}"))?;
        let people = match v.get("people") {
            Some(p) => p.clone(),
            None => v,
        };
        let people: BTreeMap<String, PersonDecl> =
            serde_json::from_value(people).map_err(|e| format!("the declaration: {e}"))?;
        for (name, p) in &people {
            for (key, e) in &p.external {
                if e.login.trim().is_empty() {
                    return Err(format!("people.{name}.external.{key}: a login is needed"));
                }
                if e.address().is_none() {
                    return Err(format!(
                        "people.{name}.external.{key}: a CalDAV `url` is needed for this provider"
                    ));
                }
            }
        }
        Ok(Declaration { people })
    }

    pub fn load(path: &Path) -> Result<Declaration, String> {
        let text = std::fs::read_to_string(path)
            .map_err(|e| format!("reading {}: {e}", path.display()))?;
        Declaration::parse(&text)
    }
}

/// Watches the directory of the file and sends one `()` per settled change (the file replaced, rewritten,
/// or a mounted directory swapped). No timer re-reads anything: it waits on the kernel.
pub fn watch(path: PathBuf) -> std::io::Result<mpsc::Receiver<()>> {
    let dir = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .map(Path::to_path_buf)
        .unwrap_or_else(|| PathBuf::from("."));
    let file = path
        .file_name()
        .map(|f| f.to_string_lossy().into_owned())
        .unwrap_or_default();
    let ino = Inotify::init()?;
    ino.watches().add(
        &dir,
        WatchMask::CLOSE_WRITE
            | WatchMask::MOVED_TO
            | WatchMask::CREATE
            | WatchMask::DELETE
            | WatchMask::MODIFY,
    )?;
    let (tx, rx) = mpsc::channel(4);
    let mut events = ino.into_event_stream(vec![0u8; 4096])?;
    tokio::spawn(async move {
        let mut pending = false;
        loop {
            let next = if pending {
                // settle: further events inside 150 ms belong to the same change
                match tokio::time::timeout(Duration::from_millis(150), events.next()).await {
                    Ok(n) => n,
                    Err(_) => {
                        pending = false;
                        if tx.send(()).await.is_err() {
                            return;
                        }
                        continue;
                    }
                }
            } else {
                events.next().await
            };
            match next {
                Some(Ok(ev)) => {
                    let name = ev
                        .name
                        .as_ref()
                        .map(|n| n.to_string_lossy().into_owned())
                        .unwrap_or_default();
                    // a Kubernetes mount swaps `..data`; a plain file is named
                    if name == file || name.starts_with("..data") {
                        pending = true;
                    }
                }
                Some(Err(_)) | None => return,
            }
        }
    });
    Ok(rx)
}

/// The slug of a calendar name on our server: lowercase, letters and digits only (no hyphen).
pub fn slug(name: &str) -> String {
    name.chars()
        .filter(char::is_ascii_alphanumeric)
        .map(|c| c.to_ascii_lowercase())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    const SAMPLE: &str = r#"{ "people": { "alice": {
        "server": { "account": "alice" },
        "own": ["main", "focus"],
        "ignored": 1,
        "external": { "icloud": {
            "provider": "icloud", "login": "me@icloud.example",
            "import": "all", "match": { "Blocks": "focus", "Erinnerungen": null },
            "export": { "own": "all", "shared": ["career"] },
            "pairs": [ { "ours": "focus", "theirs": "Blocks", "why": "phone" } ]
        } } } } }"#;

    #[test]
    fn the_shape_of_the_addendum_is_read() {
        let d = Declaration::parse(SAMPLE).expect("parse");
        let p = &d.people["alice"];
        assert_eq!(p.server.account.as_deref(), Some("alice"));
        assert_eq!(p.own, ["main", "focus"]);
        let e = &p.external["icloud"];
        assert_eq!(e.provider, Provider::Icloud);
        assert_eq!(e.address().as_deref(), Some("https://caldav.icloud.com/"));
        assert_eq!(e.matches["Blocks"].as_deref(), Some("focus"));
        assert_eq!(e.matches["Erinnerungen"], None);
        assert!(e.export.own.has("anything") && e.export.shared.has("Career"));
        assert!(!e.export.shared.has("other"));
        assert_eq!(e.pairs[0].direction, Direction::Both, "both is the default");
    }

    #[test]
    fn the_map_of_people_alone_is_read_too_and_mistakes_are_named() {
        assert!(Declaration::parse(r#"{"x": {"own": []}}"#).is_ok());
        let e = Declaration::parse(
            r#"{"x": {"external": {"c": {"provider": "caldav", "login": "l"}}}}"#,
        )
        .expect_err("a caldav account needs its address");
        assert!(e.contains("url"), "{e}");
        let e = Declaration::parse(
            r#"{"x": {"external": {"c": {"provider": "icloud", "login": "l", "import": "some"}}}}"#,
        )
        .expect_err("bad selection");
        assert!(e.contains("all"), "{e}");
    }

    #[test]
    fn slugs_are_lowercase_without_hyphen_or_space() {
        assert_eq!(slug("Coffee chats"), "coffeechats");
        assert_eq!(slug("social-events"), "socialevents");
    }

    #[tokio::test]
    async fn a_change_of_the_file_is_seen_without_a_timer() {
        let dir = tempfile::tempdir().expect("dir");
        let file = dir.path().join("people.json");
        std::fs::write(&file, "{}").expect("write");
        let mut rx = watch(file.clone()).expect("watch");
        // a rendered replacement (write beside, rename over) is one change
        let tmp = dir.path().join("people.json.new");
        std::fs::write(&tmp, SAMPLE).expect("write");
        std::fs::rename(&tmp, &file).expect("rename");
        tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .expect("seen within 5 s")
            .expect("open");
        assert!(
            Declaration::load(&file)
                .expect("load")
                .people
                .contains_key("alice")
        );
    }
}

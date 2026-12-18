//! `calg serve`: the record, the declaration, the engine, the timer and the page's API in one process.
//!
//! Every place that touches a credential is here, in `grants.rs` or in `dav.rs`: the files under `--credentials` are
//! read when a run needs them (never at start, never logged), a secret is held in a [`Secret`] that prints as `***`,
//! and the only place it leaves is the authorization header of the guarded HTTP client. The calendars of the person on
//! OUR server are reached with the person's own sign-in with the identity provider (`grants.rs`): there is no password
//! of theirs on our server. The outside account keeps its app password (a secret file).

use std::{
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::{Arc, RwLock},
    time::Duration,
};

use call::convention::external::External;
use call::id::PersonId;

use crate::auth::{Auth, Oidc};
use crate::decl::{self, Declaration, ExternalDecl};
use crate::declare::{self, Places};
use crate::engine::{Access, Endpoints, Secret, Start};
use crate::grants::{Grants, PersonBearer};
use crate::http::{self, App};
use crate::push::PushSource;
use crate::record::{ConnRow, Record};
use crate::service::{EndpointError, Service, Settings, Wiring};
use crate::vengine::{self, VEngine};

#[derive(Clone, Debug)]
pub struct Config {
    pub listen: SocketAddr,
    /// A PostgreSQL connection string (host, user, dbname, password, sslmode ...). The password is part of
    /// the string (tokio-postgres does not read `PGPASSWORD`), so a deployment keeps the whole string in a
    /// secret; it is never logged.
    pub database: String,
    /// PEM file with the certificates that sign the database server's certificate (TLS to the database); none = plain.
    pub database_ca: Option<PathBuf>,
    pub declaration: PathBuf,
    /// One status file per calendar pair lives here (M5).
    pub status_dir: PathBuf,
    /// Secret files: `grant-key` (the key that seals the people's refresh tokens in the record) and `<reference>`
    /// for every external account (the app password of the outside account).
    pub credentials: PathBuf,
    /// The address of the person's collection home on our server; `{account}` is the account name (the
    /// declaration's `server.account`, else the person's name).
    pub ours_url: String,
    /// Where the page is served (the origin of every write, the redirect of the sign-in).
    pub public_url: String,
    pub oidc_issuer: Option<String>,
    pub oidc_client: Option<String>,
    pub interval: Duration,
    /// Hold one JMAP event stream per person to our server and run their connections when a calendar changes.
    pub ours_push: bool,
    /// The JMAP session of our server (`https://jmap.example.org/.well-known/jmap`); without it, the origin of
    /// `ours_url` with `/.well-known/jmap`.
    pub ours_jmap_url: Option<String>,
}

fn encode_path(s: &str) -> String {
    let mut out = String::new();
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char)
            }
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

/// A file name made from a reference: nothing that climbs out of the credentials directory.
fn safe(name: &str) -> Option<String> {
    let ok = !name.is_empty()
        && name != "."
        && name != ".."
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.' | '@' | '+'));
    ok.then(|| name.to_owned())
}

/// Reads the first line of a secret file.
fn read_secret(dir: &Path, rel: &str) -> Result<Secret, String> {
    let path = rel
        .split('/')
        .try_fold(dir.to_path_buf(), |p, part| safe(part).map(|s| p.join(s)))
        .ok_or("the reference of the secret is not a plain name")?;
    let text = std::fs::read_to_string(&path)
        .map_err(|_| format!("the secret file {} cannot be read", path.display()))?;
    let line = text.lines().next().unwrap_or("").trim();
    if line.is_empty() {
        return Err(format!("the secret file {} is empty", path.display()));
    }
    Ok(Secret::new(line))
}

pub struct FileWiring {
    pub decl: Arc<RwLock<Declaration>>,
    ours_url: String,
    jmap_session: Option<String>,
    credentials: PathBuf,
    grants: Arc<Grants>,
}

impl FileWiring {
    pub fn new(decl: Arc<RwLock<Declaration>>, cfg: &Config, grants: Arc<Grants>) -> FileWiring {
        let jmap_session = cfg.ours_jmap_url.clone().or_else(|| {
            let (scheme, rest) = cfg.ours_url.split_once("://")?;
            let host = rest.split('/').next().filter(|h| !h.is_empty())?;
            Some(format!("{scheme}://{host}/.well-known/jmap"))
        });
        FileWiring {
            decl,
            ours_url: cfg.ours_url.clone(),
            jmap_session,
            credentials: cfg.credentials.clone(),
            grants,
        }
    }

    fn account(&self, person: &str) -> String {
        self.decl
            .read()
            .expect("lock")
            .people
            .get(person)
            .and_then(|p| p.server.account.clone())
            .unwrap_or_else(|| person.to_owned())
    }

    fn base(&self, person: &str) -> String {
        let mut u = self
            .ours_url
            .replace("{account}", &encode_path(&self.account(person)));
        if !u.ends_with('/') {
            u.push('/');
        }
        u
    }
}

impl Places for FileWiring {
    fn home(&self, person: &str) -> String {
        Wiring::home(self, person)
    }
    fn credential(&self, person: &str, key: &str) -> Option<External> {
        let name = format!("{}-{}", decl::slug(person), decl::slug(key));
        External::new("file", "secret", &name).ok()
    }
}

impl Wiring for FileWiring {
    async fn signin(&self, person: &PersonId) -> Option<String> {
        self.grants.needs_signin(person).await
    }

    async fn endpoints(&self, person: &str, conn: &ConnRow) -> Result<Endpoints, EndpointError> {
        let ext = self.declared(person, conn);
        let theirs_url = conn
            .url
            .clone()
            .or_else(|| ext.as_ref().and_then(ExternalDecl::address))
            .ok_or("the CalDAV address of the outside account is not known")?;
        let reference = conn
            .credential
            .as_ref()
            .ok_or("the outside account has no credential reference")?;
        let theirs_secret = read_secret(&self.credentials, &reference.value)?;
        // the person must have a sign-in that works before any request is planned for them
        if let Some(why) = self.grants.needs_signin(&conn.person).await {
            return Err(EndpointError::SignIn(why));
        }
        // our side: the person's own sign-in, asked for before every request (it is renewed in the middle of a run)
        Ok(Endpoints {
            ours: Access {
                url: self.base(person),
                start: Start::Home,
                user: self.account(person),
                secret: Secret::new(""),
                bearer: Some(Arc::new(PersonBearer {
                    grants: self.grants.clone(),
                    person: conn.person,
                })),
            },
            theirs: Access {
                url: theirs_url,
                start: Start::Context,
                user: conn.login.clone(),
                secret: theirs_secret,
                bearer: None,
            },
        })
    }

    fn push_source(&self, person: &PersonId) -> Option<PushSource> {
        Some(PushSource {
            session_url: self.jmap_session.clone()?,
            bearer: Arc::new(PersonBearer {
                grants: self.grants.clone(),
                person: *person,
            }),
        })
    }

    fn home(&self, person: &str) -> String {
        let u = self.base(person);
        match u.split_once("://") {
            Some((_, rest)) => format!("/{}", rest.split_once('/').map_or("", |(_, p)| p)),
            None => u,
        }
    }

    fn declared(&self, person: &str, conn: &ConnRow) -> Option<ExternalDecl> {
        let d = self.decl.read().expect("lock");
        d.people
            .get(person)?
            .external
            .values()
            .find(|e| e.provider == conn.provider && e.login == conn.login)
            .cloned()
    }
}

/// Brings the record in line with the declaration, then reads every connection's calendars.
async fn sync_declaration(svc: &Service<VEngine, FileWiring>, decl: &Declaration) {
    let rec = svc.record();
    match declare::apply(rec, decl, svc.wiring()).await {
        Ok(a) => eprintln!(
            "declaration: {} people, {} new connections",
            a.people.len(),
            a.made.len()
        ),
        Err(e) => {
            eprintln!("declaration: {}", e.reason);
            return;
        }
    }
    let Ok(people) =
        futures_util::future::try_join_all(decl.people.keys().map(|n| rec.person(n))).await
    else {
        return;
    };
    for p in people {
        let Ok(conns) = rec.connections(&p).await else {
            continue;
        };
        for c in conns {
            match svc.refresh(&c.id).await {
                Ok(r) => eprintln!(
                    "{}: {} pairs proposed, {} gone",
                    c.login,
                    r.proposed.len(),
                    r.vanished.len()
                ),
                Err(e) => eprintln!("{}: {}", c.login, e.refusal.reason),
            }
        }
    }
}

pub async fn serve(cfg: Config) -> Result<(), String> {
    vengine::init_logging();
    let rec = Record::connect(&cfg.database, cfg.database_ca.as_deref()).map_err(|e| e.reason)?;
    rec.migrate()
        .await
        .map_err(|e| format!("the migrations: {}", e.reason))?;
    std::fs::create_dir_all(&cfg.status_dir).map_err(|e| format!("the status directory: {e}"))?;
    let decl = Declaration::load(&cfg.declaration)?;
    let shared = Arc::new(RwLock::new(decl.clone()));
    let oidc = match (&cfg.oidc_issuer, &cfg.oidc_client) {
        (Some(i), Some(c)) => Some(Oidc {
            issuer: i.clone(),
            client_id: c.clone(),
            public_url: cfg.public_url.clone(),
        }),
        _ => None,
    };
    if oidc.is_none() {
        eprintln!("sign-in is not configured (--oidc-issuer, --oidc-client): nobody can sign in");
    }
    let auth = Arc::new(Auth::new(oidc, rec.clone()));
    let grants = Arc::new(Grants::new(
        rec.clone(),
        auth.clone(),
        cfg.credentials.join("grant-key"),
    ));
    match grants.key_problem() {
        Some(why) => eprintln!("grant-key: {why}; nobody's sign-in can be kept until it is there"),
        None => eprintln!("grant-key: read; sign-ins are kept sealed in the record"),
    }
    let svc = Service::new(
        rec,
        VEngine::new(&cfg.status_dir),
        FileWiring::new(shared.clone(), &cfg, grants.clone()),
        Settings {
            interval: cfg.interval,
            ours_push: cfg.ours_push,
            ..Settings::default()
        },
    );
    sync_declaration(&svc, &decl).await;
    svc.start().await.map_err(|e| e.refusal.reason)?;

    // the declaration is watched by the kernel; a change is applied when it settles
    let mut changes = decl::watch(cfg.declaration.clone())
        .map_err(|e| format!("watching the declaration: {e}"))?;
    {
        let svc = svc.clone();
        let path = cfg.declaration.clone();
        tokio::spawn(async move {
            while changes.recv().await.is_some() {
                match Declaration::load(&path) {
                    Ok(d) => {
                        *svc.wiring().decl.write().expect("lock") = d.clone();
                        sync_declaration(&svc, &d).await;
                    }
                    Err(e) => eprintln!("declaration: {e} (the old one stays)"),
                }
            }
        });
    }

    let origin = cfg.public_url.trim_end_matches('/').to_owned();
    let app = http::router(App {
        svc: svc.clone(),
        auth,
        grants: Some(grants),
        origin,
    });
    let listener = tokio::net::TcpListener::bind(cfg.listen)
        .await
        .map_err(|e| format!("listening on {}: {e}", cfg.listen))?;
    eprintln!("calg serve: listening on {}", cfg.listen);
    let stop = svc.clone();
    axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            let _ = tokio::signal::ctrl_c().await;
            stop.shutdown();
        })
        .await
        .map_err(|e| e.to_string())
}

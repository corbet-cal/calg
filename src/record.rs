//! The record: PostgreSQL, plain SQL migrations run at start (D6), typed access for the service.
//!
//! Ids are the contract's UUID v7 ids; times are UTC `timestamptz`. The credential of a connection is a
//! reference (`system:kind:value`), never the secret. Every database error becomes a [`Refusal`]:
//! a unique violation is `conflict`, a foreign key violation `invalid`, anything else `unavailable` (the
//! text of a database error carries no credential).

use std::time::SystemTime;

use cal::convention::agent::Refusal;
use cal::convention::external::External;
use cal::convention::id::AnyId;
use cal::id::{CalendarId, ConnectionId, PairId, PersonId, PreviewId};
use cal::slots::g::{Connection, ConnectionState, Direction, Origin, Pair, PairState, Provider};
use deadpool_postgres::{Manager, ManagerConfig, Object, Pool, RecyclingMethod};
use serde::{Serialize, de::DeserializeOwned};
use tokio_postgres::{
    Row,
    error::SqlState,
    types::{FromSql, IsNull, ToSql, Type, to_sql_checked},
};

pub type Res<T> = Result<T, Refusal>;

/// An id on the wire of the database (a `uuid` column).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Pid(pub AnyId);

impl ToSql for Pid {
    fn to_sql(
        &self,
        _: &Type,
        out: &mut tokio_postgres::types::private::BytesMut,
    ) -> Result<IsNull, Box<dyn std::error::Error + Sync + Send>> {
        let hex: String = self.0.to_string().chars().filter(|c| *c != '-').collect();
        for i in 0..16 {
            out.extend_from_slice(&[u8::from_str_radix(&hex[i * 2..i * 2 + 2], 16)?]);
        }
        Ok(IsNull::No)
    }
    fn accepts(ty: &Type) -> bool {
        *ty == Type::UUID
    }
    to_sql_checked!();
}

impl<'a> FromSql<'a> for Pid {
    fn from_sql(_: &Type, raw: &'a [u8]) -> Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        if raw.len() != 16 {
            return Err("a uuid is 16 bytes".into());
        }
        let hex: String = raw.iter().map(|b| format!("{b:02x}")).collect();
        let text = format!(
            "{}-{}-{}-{}-{}",
            &hex[..8],
            &hex[8..12],
            &hex[12..16],
            &hex[16..20],
            &hex[20..]
        );
        Ok(Pid(AnyId::parse(&text).map_err(|e| e.to_string())?))
    }
    fn accepts(ty: &Type) -> bool {
        *ty == Type::UUID
    }
}

/// A plain id of one kind as a database parameter.
pub fn pid<K>(id: cal::convention::id::Id<K>) -> Pid {
    Pid(id.any())
}

/// The lowercase word of a plain enum (`both`, `live`, `icloud`).
pub fn word<T: Serialize>(v: &T) -> String {
    match serde_json::to_value(v) {
        Ok(serde_json::Value::String(s)) => s,
        _ => String::new(),
    }
}

/// The enum of a lowercase word.
pub fn unword<T: DeserializeOwned>(s: &str) -> Res<T> {
    serde_json::from_value(serde_json::Value::String(s.to_owned()))
        .map_err(|_| Refusal::unavailable(format!("the record holds an unknown word {s:?}")))
}

pub fn db_err(e: tokio_postgres::Error) -> Refusal {
    match e.code() {
        Some(c) if *c == SqlState::UNIQUE_VIOLATION => {
            Refusal::conflict("that already exists (a unique rule of the record)")
        }
        Some(c) if *c == SqlState::FOREIGN_KEY_VIOLATION => {
            Refusal::invalid("it names something the record does not hold")
        }
        _ => Refusal::unavailable(format!("the record: {e}")),
    }
}

fn pool_err(e: impl std::fmt::Display) -> Refusal {
    Refusal::unavailable(format!("the record: {e}"))
}

/// A connection row of the record.
#[derive(Clone, Debug)]
pub struct ConnRow {
    pub id: ConnectionId,
    pub person: PersonId,
    pub provider: Provider,
    pub login: String,
    pub state: ConnectionState,
    pub state_at: SystemTime,
    pub state_by: String,
    pub reason: Option<String>,
    pub credential: Option<External>,
    pub url: Option<String>,
    pub key: Option<String>,
    pub last_run_at: Option<SystemTime>,
    pub last_ok: Option<bool>,
    pub last_error: Option<String>,
}

impl ConnRow {
    pub fn contract(&self) -> Connection {
        Connection {
            id: self.id,
            person: self.person,
            provider: self.provider,
            login: self.login.clone(),
            state: self.state,
            credential: self.credential.clone(),
        }
    }
}

/// A calendar row of the record.
#[derive(Clone, Debug)]
pub struct CalRow {
    pub id: CalendarId,
    pub person: PersonId,
    pub side: String,
    pub connection: Option<ConnectionId>,
    pub url: String,
    pub name: String,
    pub kind: String,
    pub created: bool,
    pub seen: bool,
}

/// A pair row, with the names of both calendars.
#[derive(Clone, Debug)]
pub struct PairRow {
    pub id: PairId,
    pub person: PersonId,
    pub connection: ConnectionId,
    pub ours: CalendarId,
    pub ours_url: String,
    pub ours_name: String,
    pub ours_created: bool,
    pub theirs: External,
    pub theirs_name: String,
    pub direction: Direction,
    pub origin: Origin,
    pub state: PairState,
    pub why: Option<String>,
    pub reason: Option<String>,
    pub has_base: bool,
    /// Ticked again after it was off: any removal waits for the person.
    pub recheck: bool,
}

impl PairRow {
    pub fn contract(&self) -> Pair {
        Pair {
            id: self.id,
            connection: self.connection,
            ours: self.ours,
            theirs: self.theirs.clone(),
            direction: self.direction,
            origin: self.origin,
            state: self.state,
            why: self.why.clone(),
        }
    }
}

const PAIR_SELECT: &str = "SELECT p.id, p.person, p.connection, p.ours, c.url AS ours_url, c.name AS ours_name, \
     c.created AS ours_created, p.theirs_system, p.theirs_kind, p.theirs, p.theirs_name, p.direction, p.origin, \
     p.state, p.why, p.reason, p.has_base, p.recheck FROM pair p JOIN calendar c ON c.id = p.ours";

const CONN_SELECT: &str = "SELECT id, person, provider, login, state, state_at, state_by, reason, credential, url, key, \
     last_run_at, last_ok, last_error FROM connection";

fn credential_text(c: &External) -> String {
    format!("{}:{}:{}", c.system, c.kind, c.value)
}

fn credential_of(s: &str) -> Option<External> {
    let mut it = s.splitn(3, ':');
    External::new(it.next()?, it.next()?, it.next()?).ok()
}

fn conn_row(r: &Row) -> Res<ConnRow> {
    let id: Pid = r.get("id");
    let person: Pid = r.get("person");
    let provider: String = r.get("provider");
    let state: String = r.get("state");
    let credential: Option<String> = r.get("credential");
    Ok(ConnRow {
        id: id.0.into(),
        person: person.0.into(),
        provider: unword(&provider)?,
        login: r.get("login"),
        state: unword(&state)?,
        state_at: r.get("state_at"),
        state_by: r.get("state_by"),
        reason: r.get("reason"),
        credential: credential.as_deref().and_then(credential_of),
        url: r.get("url"),
        key: r.get("key"),
        last_run_at: r.get("last_run_at"),
        last_ok: r.get("last_ok"),
        last_error: r.get("last_error"),
    })
}

fn pair_row(r: &Row) -> Res<PairRow> {
    let id: Pid = r.get("id");
    let person: Pid = r.get("person");
    let connection: Pid = r.get("connection");
    let ours: Pid = r.get("ours");
    let direction: String = r.get("direction");
    let origin: String = r.get("origin");
    let state: String = r.get("state");
    let theirs = External {
        system: r.get("theirs_system"),
        kind: r.get("theirs_kind"),
        value: r.get("theirs"),
    };
    Ok(PairRow {
        id: id.0.into(),
        person: person.0.into(),
        connection: connection.0.into(),
        ours: ours.0.into(),
        ours_url: r.get("ours_url"),
        ours_name: r.get("ours_name"),
        ours_created: r.get("ours_created"),
        theirs,
        theirs_name: r.get("theirs_name"),
        direction: unword(&direction)?,
        origin: unword(&origin)?,
        state: unword(&state)?,
        why: r.get("why"),
        reason: r.get("reason"),
        has_base: r.get("has_base"),
        recheck: r.get("recheck"),
    })
}

fn cal_row(r: &Row) -> Res<CalRow> {
    let id: Pid = r.get("id");
    let person: Pid = r.get("person");
    let connection: Option<Pid> = r.get("connection");
    Ok(CalRow {
        id: id.0.into(),
        person: person.0.into(),
        side: r.get("side"),
        connection: connection.map(|c| c.0.into()),
        url: r.get("url"),
        name: r.get("name"),
        kind: r.get("kind"),
        created: r.get("created"),
        seen: r.get("seen"),
    })
}

/// The migrations, in order. Each runs once, in a transaction, under an advisory lock.
const MIGRATIONS: &[(&str, &str)] = &[
    ("0001_record", include_str!("../migrations/0001_record.sql")),
    (
        "0002_sessions",
        include_str!("../migrations/0002_sessions.sql"),
    ),
    ("0003_grants", include_str!("../migrations/0003_grants.sql")),
    (
        "0004_recheck",
        include_str!("../migrations/0004_recheck.sql"),
    ),
];

/// A person's sign-in with the identity provider as the record keeps it.
#[derive(Clone, Debug)]
pub struct GrantRow {
    /// The refresh token, sealed.
    pub sealed: Vec<u8>,
    pub account: Option<String>,
    /// False once the provider refused the refresh: the person signs in again.
    pub ok: bool,
    pub reason: Option<String>,
}

/// A signed-in person's session (the cookie's hash is the key).
#[derive(Clone, Debug)]
pub struct SessionRow {
    pub person: PersonId,
    pub name: String,
}

/// An open preview as the record keeps it.
#[derive(Clone, Debug)]
pub struct PreviewRow {
    pub id: PreviewId,
    pub person: PersonId,
    pub connection: ConnectionId,
    pub intent: String,
    pub first_run: bool,
    pub expires_at: SystemTime,
    /// The plan, as JSON.
    pub plans: String,
}

/// What a new pair is made of.
pub struct NewPair {
    pub ours: CalendarId,
    pub theirs: External,
    pub theirs_name: String,
    pub direction: Direction,
    pub origin: Origin,
    pub state: PairState,
    pub why: Option<String>,
}

/// What a new connection is made of.
pub struct NewConnection<'a> {
    pub person: &'a PersonId,
    pub provider: Provider,
    pub login: &'a str,
    pub credential: Option<&'a External>,
    pub url: Option<&'a str>,
    pub key: Option<&'a str>,
    pub state_by: &'a str,
    pub pairs: &'a [NewPair],
}

/// The client side of TLS to the database: only the given CA is trusted, the server name is checked.
fn tls_config(ca: &std::path::Path) -> Res<rustls::ClientConfig> {
    use rustls::pki_types::{CertificateDer, pem::PemObject};
    let mut roots = rustls::RootCertStore::empty();
    let mut n = 0;
    for cert in CertificateDer::pem_file_iter(ca)
        .map_err(|e| Refusal::invalid(format!("database CA {}: {e}", ca.display())))?
    {
        let cert =
            cert.map_err(|e| Refusal::invalid(format!("database CA {}: {e}", ca.display())))?;
        roots
            .add(cert)
            .map_err(|e| Refusal::invalid(format!("database CA {}: {e}", ca.display())))?;
        n += 1;
    }
    if n == 0 {
        return Err(Refusal::invalid(format!(
            "database CA {}: no certificate in the file",
            ca.display()
        )));
    }
    // the classical suites are all a PostgreSQL server offers
    #[allow(deprecated)]
    let provider = std::sync::Arc::new(rustls::crypto::ring::default_provider());
    Ok(rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| Refusal::invalid(format!("TLS: {e}")))?
        .with_root_certificates(roots)
        .with_no_client_auth())
}

#[derive(Clone)]
pub struct Record {
    pool: Pool,
}

impl Record {
    /// Connects with a libpq style string or URL (`host=/run/pg dbname=calg user=calg`). Without `ca` (or with
    /// `sslmode=disable`, or no sslmode and no `ca`) the connection is plain; with `ca`, the file holds the PEM certificates that sign the
    /// server's certificate, and the server must present one valid for the host name (what libpq calls
    /// `verify-full`). A `sslmode=require` without a `ca` is refused: no silent downgrade.
    pub fn connect(conninfo: &str, ca: Option<&std::path::Path>) -> Res<Record> {
        use tokio_postgres::config::SslMode;
        let cfg: tokio_postgres::Config = conninfo
            .parse()
            .map_err(|e| Refusal::invalid(format!("database address: {e}")))?;
        let mc = ManagerConfig {
            recycling_method: RecyclingMethod::Fast,
        };
        let mode = cfg.get_ssl_mode();
        let pool = match (mode, ca) {
            (SslMode::Disable, _) | (SslMode::Prefer, None) => {
                Pool::builder(Manager::from_config(cfg, tokio_postgres::NoTls, mc))
            }
            (_, Some(ca)) => {
                let tls = tokio_postgres_rustls::MakeRustlsConnect::new(tls_config(ca)?);
                Pool::builder(Manager::from_config(cfg, tls, mc))
            }
            (_, None) => {
                return Err(Refusal::invalid(
                    "the database address requires TLS (sslmode) but no CA file is given (CALG_DATABASE_CA)",
                ));
            }
        };
        let pool = pool.max_size(8).build().map_err(pool_err)?;
        Ok(Record { pool })
    }

    pub async fn client(&self) -> Res<Object> {
        self.pool.get().await.map_err(pool_err)
    }

    /// Answers only when the store answers a trivial read.
    pub async fn ping(&self) -> Res<()> {
        let c = self.client().await?;
        c.query_one("SELECT 1", &[]).await.map_err(db_err)?;
        Ok(())
    }

    /// The numbers the numbers-only status reports: how many connections and pairs there are, how many pairs
    /// are held or stopped, and when the newest run ended. `held_pairs` counts both `held` (waiting for the
    /// person) and `stopped` (out of service, e.g. the status file is gone): neither is live.
    pub async fn status_counts(&self) -> Res<(i64, i64, i64, Option<SystemTime>)> {
        let c = self.client().await?;
        let row = c
            .query_one(
                "SELECT (SELECT count(*) FROM connection), \
                        (SELECT count(*) FROM pair), \
                        (SELECT count(*) FROM pair WHERE state IN ('held', 'stopped')), \
                        (SELECT max(last_run_at) FROM connection)",
                &[],
            )
            .await
            .map_err(db_err)?;
        Ok((row.get(0), row.get(1), row.get(2), row.get(3)))
    }

    /// Runs every migration that has not run yet.
    pub async fn migrate(&self) -> Res<()> {
        let mut c = self.client().await?;
        let tx = c.transaction().await.map_err(db_err)?;
        tx.batch_execute(
            "SELECT pg_advisory_xact_lock(7241001); \
             CREATE TABLE IF NOT EXISTS schema_migration (version text PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now())",
        )
        .await
        .map_err(db_err)?;
        for (version, sql) in MIGRATIONS {
            let seen = tx
                .query_opt(
                    "SELECT 1 FROM schema_migration WHERE version = $1",
                    &[version],
                )
                .await
                .map_err(db_err)?;
            if seen.is_none() {
                tx.batch_execute(sql).await.map_err(db_err)?;
                tx.execute(
                    "INSERT INTO schema_migration (version) VALUES ($1)",
                    &[version],
                )
                .await
                .map_err(db_err)?;
            }
        }
        tx.commit().await.map_err(db_err)
    }

    // ---- people -------------------------------------------------------------------------------

    /// The person of an LLDAP user name; made on first sight.
    pub async fn person(&self, name: &str) -> Res<PersonId> {
        let c = self.client().await?;
        let fresh = PersonId::mint()?;
        let row = c
            .query_one(
                "INSERT INTO person (id, name) VALUES ($1, $2) ON CONFLICT (name) DO UPDATE SET name = EXCLUDED.name RETURNING id",
                &[&pid(fresh), &name],
            )
            .await
            .map_err(db_err)?;
        let id: Pid = row.get(0);
        Ok(id.0.into())
    }

    /// A person whose id is already known (the member's id in the directory).
    pub async fn person_as(&self, id: &PersonId, name: &str) -> Res<()> {
        let c = self.client().await?;
        c.execute(
            "INSERT INTO person (id, name) VALUES ($1, $2) ON CONFLICT (name) DO NOTHING",
            &[&pid(*id), &name],
        )
        .await
        .map_err(db_err)?;
        Ok(())
    }

    pub async fn person_name(&self, id: &PersonId) -> Res<Option<String>> {
        let c = self.client().await?;
        let row = c
            .query_opt("SELECT name FROM person WHERE id = $1", &[&pid(*id)])
            .await
            .map_err(db_err)?;
        Ok(row.map(|r| r.get(0)))
    }

    pub async fn person_by_name(&self, name: &str) -> Res<Option<PersonId>> {
        let c = self.client().await?;
        let row = c
            .query_opt("SELECT id FROM person WHERE name = $1", &[&name])
            .await
            .map_err(db_err)?;
        Ok(row.map(|r| {
            let id: Pid = r.get(0);
            id.0.into()
        }))
    }

    /// (removals, percent) of the person's bound on removals on our side in one run.
    pub async fn limit(&self, person: &PersonId) -> Res<(u32, u32)> {
        let c = self.client().await?;
        let row = c
            .query_opt(
                "SELECT removals, percent FROM person WHERE id = $1",
                &[&pid(*person)],
            )
            .await
            .map_err(db_err)?;
        match row {
            Some(r) => {
                let a: i32 = r.get(0);
                let b: i32 = r.get(1);
                Ok((a as u32, b as u32))
            }
            None => Err(Refusal::not_found(format!("person {person}"))),
        }
    }

    pub async fn set_limit(
        &self,
        person: &PersonId,
        removals: u32,
        percent: Option<u32>,
    ) -> Res<()> {
        let c = self.client().await?;
        let removals =
            i32::try_from(removals).map_err(|_| Refusal::invalid("removals too large"))?;
        if let Some(p) = percent
            && p > 100
        {
            return Err(Refusal::invalid("percent is 0 to 100"));
        }
        let n = c
            .execute(
                "UPDATE person SET removals = $2, percent = COALESCE($3, percent) WHERE id = $1",
                &[&pid(*person), &removals, &percent.map(|p| p as i32)],
            )
            .await
            .map_err(db_err)?;
        if n == 0 {
            return Err(Refusal::not_found(format!("person {person}")));
        }
        Ok(())
    }

    // ---- calendars ----------------------------------------------------------------------------

    /// One of our calendars (side ours); `created` says whether it exists on our server yet.
    pub async fn add_our_calendar(
        &self,
        person: &PersonId,
        name: &str,
        url: &str,
        kind: &str,
        created: bool,
    ) -> Res<CalRow> {
        self.add_our_calendar_as(CalendarId::mint()?, person, name, url, kind, created)
            .await
    }

    /// The same, with an id that is already known (the central calendar's id for the same calendar).
    pub async fn add_our_calendar_as(
        &self,
        id: CalendarId,
        person: &PersonId,
        name: &str,
        url: &str,
        kind: &str,
        created: bool,
    ) -> Res<CalRow> {
        let c = self.client().await?;
        let row = c
            .query_one(
                "INSERT INTO calendar (id, person, side, url, name, kind, created) VALUES ($1, $2, 'ours', $3, $4, $5, $6) \
                 ON CONFLICT (person, url) WHERE side = 'ours' DO UPDATE SET name = EXCLUDED.name, kind = EXCLUDED.kind, \
                 created = calendar.created OR EXCLUDED.created \
                 RETURNING id, person, side, connection, url, name, kind, created, seen",
                &[&pid(id), &pid(*person), &url, &name, &kind, &created],
            )
            .await
            .map_err(db_err)?;
        cal_row(&row)
    }

    pub async fn our_calendars(&self, person: &PersonId) -> Res<Vec<CalRow>> {
        let c = self.client().await?;
        let rows = c
            .query(
                "SELECT id, person, side, connection, url, name, kind, created, seen FROM calendar \
                 WHERE person = $1 AND side = 'ours' ORDER BY name, url",
                &[&pid(*person)],
            )
            .await
            .map_err(db_err)?;
        rows.iter().map(cal_row).collect()
    }

    pub async fn calendar(&self, id: &CalendarId) -> Res<Option<CalRow>> {
        let c = self.client().await?;
        let row = c
            .query_opt(
                "SELECT id, person, side, connection, url, name, kind, created, seen FROM calendar WHERE id = $1",
                &[&pid(*id)],
            )
            .await
            .map_err(db_err)?;
        row.as_ref().map(cal_row).transpose()
    }

    pub async fn set_calendar_created(&self, id: &CalendarId) -> Res<()> {
        let c = self.client().await?;
        c.execute(
            "UPDATE calendar SET created = true WHERE id = $1",
            &[&pid(*id)],
        )
        .await
        .map_err(db_err)?;
        Ok(())
    }

    /// A calendar of theirs seen by discovery (side theirs, kind external).
    pub async fn upsert_theirs(
        &self,
        person: &PersonId,
        connection: &ConnectionId,
        url: &str,
        name: &str,
    ) -> Res<CalRow> {
        let c = self.client().await?;
        let id = CalendarId::mint()?;
        let row = c
            .query_one(
                "INSERT INTO calendar (id, person, side, connection, url, name, kind) VALUES ($1, $2, 'theirs', $3, $4, $5, 'external') \
                 ON CONFLICT (connection, url) WHERE side = 'theirs' DO UPDATE SET name = EXCLUDED.name, seen = true \
                 RETURNING id, person, side, connection, url, name, kind, created, seen",
                &[&pid(id), &pid(*person), &pid(*connection), &url, &name],
            )
            .await
            .map_err(db_err)?;
        cal_row(&row)
    }

    /// The calendars of theirs of a connection (what the last discovery saw, and what vanished).
    pub async fn theirs_calendars(&self, connection: &ConnectionId) -> Res<Vec<CalRow>> {
        let c = self.client().await?;
        let rows = c
            .query(
                "SELECT id, person, side, connection, url, name, kind, created, seen FROM calendar \
                 WHERE connection = $1 AND side = 'theirs' ORDER BY name, url",
                &[&pid(*connection)],
            )
            .await
            .map_err(db_err)?;
        rows.iter().map(cal_row).collect()
    }

    pub async fn set_theirs_seen(&self, connection: &ConnectionId, urls: &[String]) -> Res<()> {
        let c = self.client().await?;
        c.execute(
            "UPDATE calendar SET seen = (url = ANY($2)) WHERE connection = $1 AND side = 'theirs'",
            &[&pid(*connection), &urls],
        )
        .await
        .map_err(db_err)?;
        Ok(())
    }

    /// Updates a calendar row whose URL spelling changed (trailing slash or percent escapes) in place.
    pub async fn update_calendar_spelling(
        &self,
        id: &CalendarId,
        url: &str,
        name: &str,
        kind: &str,
        created: bool,
    ) -> Res<()> {
        let c = self.client().await?;
        match c
            .execute(
                "UPDATE calendar SET url = $2, name = $3, kind = $4, created = created OR $5, seen = true WHERE id = $1",
                &[&pid(*id), &url, &name, &kind, &created],
            )
            .await
        {
            Ok(_) => Ok(()),
            // Older records may already hold two rows with different spellings of the same normalized URL.
            Err(e) if e.code() == Some(&SqlState::UNIQUE_VIOLATION) => {
                c.execute(
                    "UPDATE calendar SET name = $2, kind = $3, created = created OR $4, seen = true WHERE id = $1",
                    &[&pid(*id), &name, &kind, &created],
                )
                .await
                .map_err(db_err)?;
                Ok(())
            }
            Err(e) => Err(db_err(e)),
        }
    }

    /// Updates a pair's provider calendar href spelling and display name when rediscovery spells the same
    /// normalized address differently.
    pub async fn update_pair_theirs_spelling(
        &self,
        id: &PairId,
        theirs: &str,
        theirs_name: &str,
    ) -> Res<()> {
        let c = self.client().await?;
        match c
            .execute(
                "UPDATE pair SET theirs = $2, theirs_name = $3 WHERE id = $1",
                &[&pid(*id), &theirs, &theirs_name],
            )
            .await
        {
            Ok(_) => Ok(()),
            // Another row already holds that exact spelling; leave the pair row untouched.
            Err(e) if e.code() == Some(&SqlState::UNIQUE_VIOLATION) => Ok(()),
            Err(e) => Err(db_err(e)),
        }
    }

    // ---- connections --------------------------------------------------------------------------

    pub async fn connection(&self, id: &ConnectionId) -> Res<ConnRow> {
        let c = self.client().await?;
        let row = c
            .query_opt(&format!("{CONN_SELECT} WHERE id = $1"), &[&pid(*id)])
            .await
            .map_err(db_err)?;
        match row {
            Some(r) => conn_row(&r),
            None => Err(Refusal::not_found(format!("account {id}"))),
        }
    }

    pub async fn connections(&self, person: &PersonId) -> Res<Vec<ConnRow>> {
        let c = self.client().await?;
        let rows = c
            .query(
                &format!("{CONN_SELECT} WHERE person = $1 ORDER BY provider, login"),
                &[&pid(*person)],
            )
            .await
            .map_err(db_err)?;
        rows.iter().map(conn_row).collect()
    }

    pub async fn live_connections(&self) -> Res<Vec<ConnRow>> {
        let c = self.client().await?;
        let rows = c
            .query(&format!("{CONN_SELECT} WHERE state = 'live'"), &[])
            .await
            .map_err(db_err)?;
        rows.iter().map(conn_row).collect()
    }

    pub async fn connection_by_login(
        &self,
        person: &PersonId,
        provider: Provider,
        login: &str,
    ) -> Res<Option<ConnRow>> {
        let c = self.client().await?;
        let row = c
            .query_opt(
                &format!("{CONN_SELECT} WHERE person = $1 AND provider = $2 AND login = $3"),
                &[&pid(*person), &word(&provider), &login],
            )
            .await
            .map_err(db_err)?;
        row.as_ref().map(conn_row).transpose()
    }

    /// A new `proposed` connection with its pairs, in one transaction (a failure leaves nothing).
    pub async fn insert_connection(&self, new: &NewConnection<'_>) -> Res<ConnRow> {
        let mut c = self.client().await?;
        let tx = c.transaction().await.map_err(db_err)?;
        let id = ConnectionId::mint()?;
        let cred = new.credential.map(credential_text);
        tx.execute(
            "INSERT INTO connection (id, person, provider, login, state, state_by, credential, url, key) \
             VALUES ($1, $2, $3, $4, 'proposed', $5, $6, $7, $8)",
            &[
                &pid(id),
                &pid(*new.person),
                &word(&new.provider),
                &new.login,
                &new.state_by,
                &cred,
                &new.url,
                &new.key,
            ],
        )
        .await
        .map_err(|e| match e.code() {
            Some(c) if *c == SqlState::UNIQUE_VIOLATION => Refusal::conflict(format!(
                "{} is already set up as an account",
                new.login
            )),
            _ => db_err(e),
        })?;
        for p in new.pairs {
            insert_pair_tx(&tx, new.person, &id, p).await?;
        }
        tx.commit().await.map_err(db_err)?;
        drop(c);
        self.connection(&id).await
    }

    /// What a declaration says about an existing connection: where its secret is kept, its address, its key.
    pub async fn update_connection_decl(
        &self,
        id: &ConnectionId,
        credential: Option<&External>,
        url: Option<&str>,
        key: Option<&str>,
    ) -> Res<()> {
        let c = self.client().await?;
        let cred = credential.map(credential_text);
        c.execute(
            "UPDATE connection SET credential = $2, url = $3, key = $4 WHERE id = $1",
            &[&pid(*id), &cred, &url, &key],
        )
        .await
        .map_err(db_err)?;
        Ok(())
    }

    /// Changes the state of a connection (the time and the actor are recorded).
    pub async fn set_connection_state(
        &self,
        id: &ConnectionId,
        state: ConnectionState,
        by: &str,
        reason: Option<&str>,
    ) -> Res<()> {
        let c = self.client().await?;
        c.execute(
            "UPDATE connection SET state = $2, state_at = now(), state_by = $3, reason = $4 WHERE id = $1",
            &[&pid(*id), &word(&state), &by, &reason],
        )
        .await
        .map_err(db_err)?;
        Ok(())
    }

    /// A run ended: `error` is why it failed (none when it did not).
    pub async fn set_connection_run(&self, id: &ConnectionId, error: Option<&str>) -> Res<()> {
        let c = self.client().await?;
        c.execute(
            "UPDATE connection SET last_run_at = CASE WHEN $2::text IS NULL THEN now() ELSE last_run_at END, \
             last_ok = ($2::text IS NULL), last_error = $2 WHERE id = $1",
            &[&pid(*id), &error],
        )
        .await
        .map_err(db_err)?;
        Ok(())
    }

    // ---- pairs --------------------------------------------------------------------------------

    pub async fn pair(&self, id: &PairId) -> Res<PairRow> {
        let c = self.client().await?;
        let row = c
            .query_opt(&format!("{PAIR_SELECT} WHERE p.id = $1"), &[&pid(*id)])
            .await
            .map_err(db_err)?;
        match row {
            Some(r) => pair_row(&r),
            None => Err(Refusal::not_found(format!("calendar setup {id}"))),
        }
    }

    pub async fn pairs(&self, person: &PersonId) -> Res<Vec<PairRow>> {
        let c = self.client().await?;
        let rows = c
            .query(
                &format!("{PAIR_SELECT} WHERE p.person = $1 ORDER BY c.name, p.theirs_name, p.id"),
                &[&pid(*person)],
            )
            .await
            .map_err(db_err)?;
        rows.iter().map(pair_row).collect()
    }

    pub async fn pairs_of(&self, connection: &ConnectionId) -> Res<Vec<PairRow>> {
        let c = self.client().await?;
        let rows = c
            .query(
                &format!(
                    "{PAIR_SELECT} WHERE p.connection = $1 ORDER BY c.name, p.theirs_name, p.id"
                ),
                &[&pid(*connection)],
            )
            .await
            .map_err(db_err)?;
        rows.iter().map(pair_row).collect()
    }

    pub async fn insert_pair(
        &self,
        person: &PersonId,
        connection: &ConnectionId,
        new: &NewPair,
    ) -> Res<PairRow> {
        let mut c = self.client().await?;
        let tx = c.transaction().await.map_err(db_err)?;
        let id = insert_pair_tx(&tx, person, connection, new).await?;
        tx.commit().await.map_err(db_err)?;
        drop(c);
        self.pair(&id).await
    }

    // ---- sessions and previews (restart-safe) -----------------------------------------------------

    /// Opens a session for the hash of a cookie value; expired sessions are dropped on the way.
    pub async fn session_open(
        &self,
        token_hash: &str,
        person: &PersonId,
        name: &str,
        ttl_secs: u64,
    ) -> Res<()> {
        let c = self.client().await?;
        c.execute("DELETE FROM session WHERE expires_at <= now()", &[])
            .await
            .map_err(db_err)?;
        c.execute(
            "INSERT INTO session (token_hash, person, name, expires_at) \
             VALUES ($1, $2, $3, now() + make_interval(secs => $4))",
            &[&token_hash, &pid(*person), &name, &(ttl_secs as f64)],
        )
        .await
        .map_err(db_err)?;
        Ok(())
    }

    /// The live session behind a cookie hash.
    pub async fn session_get(&self, token_hash: &str) -> Res<Option<SessionRow>> {
        let c = self.client().await?;
        let row = c
            .query_opt(
                "SELECT person, name FROM session WHERE token_hash = $1 AND expires_at > now()",
                &[&token_hash],
            )
            .await
            .map_err(db_err)?;
        Ok(row.map(|r| {
            let p: Pid = r.get(0);
            SessionRow {
                person: p.0.into(),
                name: r.get(1),
            }
        }))
    }

    // ---- the person's own sign-in with the identity provider ---------------------------------------

    /// Keeps the sealed refresh token of a fresh sign-in (it replaces any earlier one and clears a `signin` state).
    pub async fn grant_put(
        &self,
        person: &PersonId,
        sealed: &[u8],
        account: Option<&str>,
    ) -> Res<()> {
        let c = self.client().await?;
        c.execute(
            "INSERT INTO oidc_grant (person, refresh, account, state, reason, updated_at) \
             VALUES ($1, $2, $3, 'ok', NULL, now()) \
             ON CONFLICT (person) DO UPDATE SET refresh = EXCLUDED.refresh, account = COALESCE(EXCLUDED.account, oidc_grant.account), \
               state = 'ok', reason = NULL, updated_at = now()",
            &[&pid(*person), &sealed, &account],
        )
        .await
        .map_err(db_err)?;
        Ok(())
    }

    pub async fn grant_get(&self, person: &PersonId) -> Res<Option<GrantRow>> {
        let c = self.client().await?;
        let row = c
            .query_opt(
                "SELECT refresh, account, state, reason FROM oidc_grant WHERE person = $1",
                &[&pid(*person)],
            )
            .await
            .map_err(db_err)?;
        Ok(row.map(|r| {
            let state: String = r.get(2);
            GrantRow {
                sealed: r.get(0),
                account: r.get(1),
                ok: state == "ok",
                reason: r.get(3),
            }
        }))
    }

    /// Replaces the sealed refresh token the provider just rotated, only while the stored one is still `old` (a
    /// sign-in that happened in between wins). Returns whether it was replaced.
    pub async fn grant_rotate(&self, person: &PersonId, old: &[u8], new: &[u8]) -> Res<bool> {
        let c = self.client().await?;
        let n = c
            .execute(
                "UPDATE oidc_grant SET refresh = $3, updated_at = now() \
                 WHERE person = $1 AND refresh = $2 AND state = 'ok'",
                &[&pid(*person), &old, &new],
            )
            .await
            .map_err(db_err)?;
        Ok(n == 1)
    }

    /// The provider refused the refresh: the person must sign in again. Only a row that still holds `sealed` is
    /// marked (a new sign-in in between is not undone).
    pub async fn grant_signin(&self, person: &PersonId, sealed: &[u8], reason: &str) -> Res<()> {
        let c = self.client().await?;
        c.execute(
            "UPDATE oidc_grant SET state = 'signin', reason = $3, updated_at = now() \
             WHERE person = $1 AND refresh = $2",
            &[&pid(*person), &sealed, &reason],
        )
        .await
        .map_err(db_err)?;
        Ok(())
    }

    pub async fn session_close(&self, token_hash: &str) -> Res<()> {
        let c = self.client().await?;
        c.execute("DELETE FROM session WHERE token_hash = $1", &[&token_hash])
            .await
            .map_err(db_err)?;
        Ok(())
    }

    fn is_retryable(e: &tokio_postgres::Error) -> bool {
        matches!(
            e.code(),
            Some(c)
                if *c == SqlState::T_R_DEADLOCK_DETECTED
                    || *c == SqlState::T_R_SERIALIZATION_FAILURE
        )
    }

    /// Keeps a new preview; expired ones and an older one of the same connection and kind go.
    pub async fn preview_put(&self, p: &PreviewRow) -> Res<()> {
        let mut c = self.client().await?;
        let tx = c.transaction().await.map_err(db_err)?;
        tx.query_opt(
            "SELECT 1 FROM connection WHERE id = $1 FOR UPDATE",
            &[&pid(p.connection)],
        )
        .await
        .map_err(db_err)?;
        tx.execute(
            "DELETE FROM preview WHERE connection = $1 AND (intent = $2 OR expires_at <= now())",
            &[&pid(p.connection), &p.intent],
        )
        .await
        .map_err(db_err)?;
        tx.execute(
            "INSERT INTO preview (id, person, connection, intent, first_run, expires_at, plans) \
             VALUES ($1, $2, $3, $4, $5, $6, $7)",
            &[
                &pid(p.id),
                &pid(p.person),
                &pid(p.connection),
                &p.intent,
                &p.first_run,
                &p.expires_at,
                &p.plans,
            ],
        )
        .await
        .map_err(db_err)?;
        tx.commit().await.map_err(db_err)
    }

    /// An open preview; one that has expired is not returned (and goes).
    pub async fn preview_get(&self, id: &PreviewId) -> Res<Option<PreviewRow>> {
        let c = self.client().await?;
        c.execute("DELETE FROM preview WHERE expires_at <= now()", &[])
            .await
            .map_err(db_err)?;
        let row = c
            .query_opt(
                "SELECT person, connection, intent, first_run, expires_at, plans FROM preview WHERE id = $1",
                &[&pid(*id)],
            )
            .await
            .map_err(db_err)?;
        Ok(row.map(|r| {
            let person: Pid = r.get(0);
            let connection: Pid = r.get(1);
            PreviewRow {
                id: *id,
                person: person.0.into(),
                connection: connection.0.into(),
                intent: r.get(2),
                first_run: r.get(3),
                expires_at: r.get(4),
                plans: r.get(5),
            }
        }))
    }

    pub async fn preview_delete(&self, id: &PreviewId) -> Res<()> {
        let c = self.client().await?;
        c.execute("DELETE FROM preview WHERE id = $1", &[&pid(*id)])
            .await
            .map_err(db_err)?;
        Ok(())
    }

    /// Voids every preview of a connection (a stop does).
    pub async fn previews_delete_of(&self, connection: &ConnectionId) -> Res<()> {
        let c = self.client().await?;
        c.execute(
            "DELETE FROM preview WHERE connection = $1",
            &[&pid(*connection)],
        )
        .await
        .map_err(db_err)?;
        Ok(())
    }

    pub async fn set_pair_state(
        &self,
        id: &PairId,
        state: PairState,
        reason: Option<&str>,
    ) -> Res<()> {
        let c = self.client().await?;
        c.execute(
            "UPDATE pair SET state = $2, reason = $3 WHERE id = $1",
            &[&pid(*id), &word(&state), &reason],
        )
        .await
        .map_err(db_err)?;
        Ok(())
    }

    // The writes below name what they expect to find, in the statement that writes. Whoever decides on an
    // older reading (a run, a preview, a tick) then cannot undo a Stop or an un-tick made in the meantime.

    /// The connection's state changes only from `expected`; `false` when it was something else.
    pub async fn set_connection_state_if(
        &self,
        id: &ConnectionId,
        expected: ConnectionState,
        state: ConnectionState,
        by: &str,
    ) -> Res<bool> {
        let c = self.client().await?;
        let n = c
            .execute(
                "UPDATE connection SET state = $3, state_at = now(), state_by = $4, reason = NULL \
                 WHERE id = $1 AND state = $2",
                &[&pid(*id), &word(&expected), &word(&state), &by],
            )
            .await
            .map_err(db_err)?;
        Ok(n == 1)
    }

    /// The pair's state changes only from `expected` and only while its account is on. The share lock makes a
    /// Stop that runs at the same moment wait, so it reads this pair afterwards.
    pub async fn set_pair_state_if_on(
        &self,
        id: &PairId,
        expected: PairState,
        state: PairState,
        reason: Option<&str>,
    ) -> Res<bool> {
        let c = self.client().await?;
        let n = c
            .execute(
                "UPDATE pair SET state = $3, reason = $4 WHERE id = $1 AND state = $2 AND EXISTS \
                 (SELECT 1 FROM connection c WHERE c.id = pair.connection AND c.state = 'live' FOR SHARE)",
                &[&pid(*id), &word(&expected), &word(&state), &reason],
            )
            .await
            .map_err(db_err)?;
        Ok(n == 1)
    }

    /// Stops a connection, deletes all its previews, and stops its live/held pairs in one transaction.
    /// Retries on deadlock or serialization failure. Returns `true` when the connection was not already stopped.
    pub async fn stop_connection(&self, id: &ConnectionId, by: &str) -> Res<bool> {
        let mut last_err = None;
        for attempt in 0..10u64 {
            let mut c = self.client().await?;
            let tx = match c.transaction().await {
                Ok(tx) => tx,
                Err(e) if Self::is_retryable(&e) => {
                    last_err = Some(e);
                    tokio::time::sleep(std::time::Duration::from_millis(20 * (attempt + 1))).await;
                    continue;
                }
                Err(e) => return Err(db_err(e)),
            };
            let row = match tx
                .query_opt(
                    "SELECT state FROM connection WHERE id = $1 FOR UPDATE",
                    &[&pid(*id)],
                )
                .await
            {
                Ok(r) => r,
                Err(e) if Self::is_retryable(&e) => {
                    last_err = Some(e);
                    tokio::time::sleep(std::time::Duration::from_millis(20 * (attempt + 1))).await;
                    continue;
                }
                Err(e) => return Err(db_err(e)),
            };
            if row.is_none() {
                return Err(Refusal::not_found(format!("account {id}")));
            }
            if let Err(e) = tx
                .execute("DELETE FROM preview WHERE connection = $1", &[&pid(*id)])
                .await
            {
                if Self::is_retryable(&e) {
                    last_err = Some(e);
                    tokio::time::sleep(std::time::Duration::from_millis(20 * (attempt + 1))).await;
                    continue;
                }
                return Err(db_err(e));
            }
            let n = match tx
                .execute(
                    "UPDATE connection SET state = 'stopped', state_at = now(), state_by = $2, reason = NULL \
                     WHERE id = $1 AND state <> 'stopped'",
                    &[&pid(*id), &by],
                )
                .await
            {
                Ok(n) => n,
                Err(e) if Self::is_retryable(&e) => {
                    last_err = Some(e);
                    tokio::time::sleep(std::time::Duration::from_millis(20 * (attempt + 1))).await;
                    continue;
                }
                Err(e) => return Err(db_err(e)),
            };
            if let Err(e) = tx
                .execute(
                    "UPDATE pair SET state = 'stopped', reason = NULL \
                     WHERE connection = $1 AND state IN ('live', 'held')",
                    &[&pid(*id)],
                )
                .await
            {
                if Self::is_retryable(&e) {
                    last_err = Some(e);
                    tokio::time::sleep(std::time::Duration::from_millis(20 * (attempt + 1))).await;
                    continue;
                }
                return Err(db_err(e));
            }
            match tx.commit().await {
                Ok(()) => return Ok(n == 1),
                Err(e) if Self::is_retryable(&e) => {
                    last_err = Some(e);
                    tokio::time::sleep(std::time::Duration::from_millis(20 * (attempt + 1))).await;
                    continue;
                }
                Err(e) => return Err(db_err(e)),
            }
        }
        Err(db_err(last_err.expect("retryable error")))
    }

    /// Consumes a preview and activates its connection and pairs in one transaction under the connection lock.
    /// Returns `None` if the connection changed state or the preview was already gone.
    pub async fn activate_preview(
        &self,
        preview: &PreviewId,
        connection: &ConnectionId,
        expected: ConnectionState,
        pairs: &[PairId],
        by: &str,
    ) -> Res<Option<(bool, Vec<PairId>)>> {
        let mut c = self.client().await?;
        let tx = c.transaction().await.map_err(db_err)?;
        let row = tx
            .query_opt(
                "SELECT state FROM connection WHERE id = $1 FOR UPDATE",
                &[&pid(*connection)],
            )
            .await
            .map_err(db_err)?;
        let Some(row) = row else {
            return Err(Refusal::not_found(format!("account {connection}")));
        };
        let state: String = row.get(0);
        if unword::<ConnectionState>(&state)? != expected {
            return Ok(None);
        }
        let deleted = tx
            .execute("DELETE FROM preview WHERE id = $1", &[&pid(*preview)])
            .await
            .map_err(db_err)?;
        if deleted == 0 {
            return Ok(None);
        }
        let conn_went_live = if expected != ConnectionState::Live {
            tx.execute(
                "UPDATE connection SET state = 'live', state_at = now(), state_by = $2, reason = NULL \
                 WHERE id = $1",
                &[&pid(*connection), &by],
            )
            .await
            .map_err(db_err)?
                == 1
        } else {
            false
        };
        let mut pairs_went_live = Vec::new();
        for pair_id in pairs {
            let n = tx
                .execute(
                    "UPDATE pair SET state = 'live', reason = NULL \
                     WHERE id = $1 AND connection = $2 \
                     AND state IN ('proposed', 'stopped', 'held') AND direction = 'both'",
                    &[&pid(*pair_id), &pid(*connection)],
                )
                .await
                .map_err(db_err)?;
            if n == 1 {
                pairs_went_live.push(*pair_id);
            }
        }
        tx.commit().await.map_err(db_err)?;
        Ok(Some((conn_went_live, pairs_went_live)))
    }

    /// What a Stop does to the pairs.
    pub async fn stop_pairs(&self, connection: &ConnectionId) -> Res<()> {
        let c = self.client().await?;
        c.execute(
            "UPDATE pair SET state = 'stopped', reason = NULL WHERE connection = $1 AND state IN ('live', 'held')",
            &[&pid(*connection)],
        )
        .await
        .map_err(db_err)?;
        Ok(())
    }

    /// Run after a pair was written as live: if its account is not on (a Stop came in between), it is not live.
    pub async fn settle_pair(&self, id: &PairId) -> Res<()> {
        let c = self.client().await?;
        c.execute(
            "UPDATE pair p SET state = CASE c.state WHEN 'proposed' THEN 'proposed' ELSE 'stopped' END \
             FROM connection c WHERE p.id = $1 AND c.id = p.connection AND p.state = 'live' AND c.state <> 'live'",
            &[&pid(*id)],
        )
        .await
        .map_err(db_err)?;
        Ok(())
    }

    /// A tick: direction and origin, with the state it implies; `false` when the pair is no longer `expected`.
    /// A pair that ran before and comes back from off is marked to be looked at before it removes anything.
    pub async fn set_pair_tick(
        &self,
        id: &PairId,
        expected: PairState,
        direction: Direction,
        origin: Origin,
        state: PairState,
    ) -> Res<bool> {
        let c = self.client().await?;
        let n = c
            .execute(
                "UPDATE pair SET direction = $3, origin = $4, state = $5, reason = NULL, \
                 recheck = recheck OR (direction = 'off' AND $3 = 'both') \
                 WHERE id = $1 AND state = $2",
                &[
                    &pid(*id),
                    &word(&expected),
                    &word(&direction),
                    &word(&origin),
                    &word(&state),
                ],
            )
            .await
            .map_err(db_err)?;
        Ok(n == 1)
    }

    /// The pair ran through: nothing that piled up while it was off is left.
    pub async fn clear_pair_recheck(&self, id: &PairId) -> Res<()> {
        let c = self.client().await?;
        c.execute(
            "UPDATE pair SET recheck = false WHERE id = $1 AND state = 'live' AND direction = 'both'",
            &[&pid(*id)],
        )
        .await
        .map_err(db_err)?;
        Ok(())
    }

    pub async fn set_pair_has_base(&self, id: &PairId, has: bool) -> Res<()> {
        let c = self.client().await?;
        c.execute(
            "UPDATE pair SET has_base = $2 WHERE id = $1",
            &[&pid(*id), &has],
        )
        .await
        .map_err(db_err)?;
        Ok(())
    }

    /// A declared pair taken out of the declaration returns to `ticked` (kept, not deleted).
    pub async fn undeclare_pair(&self, id: &PairId) -> Res<()> {
        let c = self.client().await?;
        c.execute(
            "UPDATE pair SET origin = 'ticked', why = NULL WHERE id = $1 AND origin = 'declared'",
            &[&pid(*id)],
        )
        .await
        .map_err(db_err)?;
        Ok(())
    }

    /// Updates what a declaration says about an existing pair.
    pub async fn redeclare_pair(
        &self,
        id: &PairId,
        expected: PairState,
        direction: Direction,
        state: PairState,
        why: &str,
    ) -> Res<()> {
        let c = self.client().await?;
        c.execute(
            "UPDATE pair SET origin = 'declared', why = $4, direction = $2, state = $3, \
             reason = CASE WHEN $3 = 'off' THEN NULL ELSE reason END, \
             recheck = recheck OR (direction = 'off' AND $2 = 'both') WHERE id = $1 AND state = $5",
            &[
                &pid(*id),
                &word(&direction),
                &word(&state),
                &why,
                &word(&expected),
            ],
        )
        .await
        .map_err(db_err)?;
        Ok(())
    }

    // ---- idempotency --------------------------------------------------------------------------

    /// The stored answer of an earlier call with this key: `Ok(None)` when new, `conflict` when the key
    /// was used for other input.
    pub async fn replay<T: DeserializeOwned>(
        &self,
        op: &str,
        key: &str,
        input: &impl Serialize,
    ) -> Res<Option<T>> {
        let input = serde_json::to_string(input).map_err(|e| Refusal::invalid(e.to_string()))?;
        let c = self.client().await?;
        let row = c
            .query_opt(
                "SELECT input, output FROM idempotency WHERE op = $1 AND key = $2",
                &[&op, &key],
            )
            .await
            .map_err(db_err)?;
        match row {
            None => Ok(None),
            Some(r) => {
                let seen: String = r.get(0);
                let out: String = r.get(1);
                if seen != input {
                    return Err(Refusal::conflict(format!(
                        "idempotency key {key} was used for other input"
                    )));
                }
                serde_json::from_str(&out)
                    .map(Some)
                    .map_err(|e| Refusal::unavailable(format!("stored answer: {e}")))
            }
        }
    }

    pub async fn remember(
        &self,
        op: &str,
        key: &str,
        input: &impl Serialize,
        output: &impl Serialize,
    ) -> Res<()> {
        let input = serde_json::to_string(input).map_err(|e| Refusal::invalid(e.to_string()))?;
        let output = serde_json::to_string(output).map_err(|e| Refusal::invalid(e.to_string()))?;
        let c = self.client().await?;
        c.execute(
            "INSERT INTO idempotency (op, key, input, output) VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING",
            &[&op, &key, &input, &output],
        )
        .await
        .map_err(db_err)?;
        Ok(())
    }
}

async fn insert_pair_tx(
    tx: &deadpool_postgres::Transaction<'_>,
    person: &PersonId,
    connection: &ConnectionId,
    p: &NewPair,
) -> Res<PairId> {
    p.theirs.check()?;
    let id = PairId::mint()?;
    // our calendar is the person's own
    let own = tx
        .query_opt(
            "SELECT 1 FROM calendar WHERE id = $1 AND person = $2 AND side = 'ours'",
            &[&pid(p.ours), &pid(*person)],
        )
        .await
        .map_err(db_err)?;
    if own.is_none() {
        return Err(Refusal::invalid(format!(
            "calendar {} is not the person's",
            p.ours
        )));
    }
    tx.execute(
        "INSERT INTO pair (id, person, connection, ours, theirs_system, theirs_kind, theirs, theirs_name, direction, origin, state, why) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)",
        &[
            &pid(id),
            &pid(*person),
            &pid(*connection),
            &pid(p.ours),
            &p.theirs.system,
            &p.theirs.kind,
            &p.theirs.value,
            &p.theirs_name,
            &word(&p.direction),
            &word(&p.origin),
            &word(&p.state),
            &p.why,
        ],
    )
    .await
    .map_err(|e| match e.code() {
        Some(c) if *c == SqlState::UNIQUE_VIOLATION => {
            Refusal::conflict("A calendar can be set up with another calendar only once.")
        }
        _ => db_err(e),
    })?;
    Ok(id)
}

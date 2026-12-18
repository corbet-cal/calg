use anyhow::{Context, Result};
use calg::{Client, Options, load_declaration, run};
use clap::{Parser, Subcommand};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::process::ExitCode;

#[derive(Parser)]
#[command(
    name = "calg",
    about = "Make the Keeper sync app hold a declaration of which calendars are copied into which, and of calendar pairs synced both ways"
)]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Make Keeper hold the declaration: add missing mappings, set declared settings; never delete
    Apply(Args),
    /// List the drift between the declaration and Keeper; change nothing (exit 3 when there is drift)
    Check(Args),
    /// Serve the sync page and keep the connections' calendars the same (PostgreSQL, declaration, engine, API)
    Serve(ServeArgs),
}

#[derive(clap::Args)]
struct ServeArgs {
    /// Where to listen
    #[arg(long, default_value = "127.0.0.1:8480", env = "CALG_LISTEN")]
    listen: std::net::SocketAddr,
    /// A PostgreSQL connection string, for example "host=/run/postgresql user=calg dbname=calg"
    #[arg(long, env = "CALG_DATABASE")]
    database: String,
    /// PEM file with the CA of the database server; the connection then uses TLS and checks the server name
    #[arg(long, env = "CALG_DATABASE_CA")]
    database_ca: Option<PathBuf>,
    /// The declaration (people.<name>) as JSON; reloaded when the file changes
    #[arg(long, env = "CALG_DECLARATION")]
    declaration: PathBuf,
    /// Where the status files live (one per calendar pair)
    #[arg(long, env = "CALG_STATUS_DIR")]
    status_dir: PathBuf,
    /// Secret files: grant-key (32 random bytes in base64: the key that seals the kept sign-ins) and one per external account reference
    #[arg(long, env = "CALG_CREDENTIALS")]
    credentials: PathBuf,
    /// The address of a person's calendar home on our server; {account} is the account name (people.<name>.server.account, else the person's name)
    #[arg(long, env = "CALG_OURS_URL")]
    ours_url: String,
    /// Where the page is served, for example https://sync.example.org
    #[arg(long, env = "CALG_PUBLIC_URL")]
    public_url: String,
    /// The OpenID Connect issuer (authorization code with PKCE, public client)
    #[arg(long, env = "CALG_OIDC_ISSUER")]
    oidc_issuer: Option<String>,
    /// The OpenID Connect client id
    #[arg(long, env = "CALG_OIDC_CLIENT")]
    oidc_client: Option<String>,
    /// Seconds between two runs of a live connection
    #[arg(long, default_value_t = 300, env = "CALG_INTERVAL")]
    interval: u64,
    /// Hold one JMAP event stream per person to our server, so a change there runs their connections at once (the interval stays the safety net); `--ours-push=false` turns it off
    #[arg(long, default_value_t = true, action = clap::ArgAction::Set, env = "CALG_OURS_PUSH")]
    ours_push: bool,
    /// The JMAP session of our server (default: the origin of --ours-url with /.well-known/jmap)
    #[arg(long, env = "CALG_OURS_JMAP_URL")]
    ours_jmap_url: Option<String>,
}

#[derive(clap::Args)]
struct Args {
    /// Keeper's address, for example https://sync.example.org
    #[arg(long)]
    url: String,
    /// A file whose first line is a Keeper API token (kpr_...); the token never goes into argv
    #[arg(long)]
    token_file: PathBuf,
    /// The declaration as JSON (nix eval --json of the private values file)
    #[arg(long)]
    declaration: PathBuf,
    /// Fill @NAME@ from the first line of a file: NAME=PATH
    #[arg(long = "set-file", value_name = "NAME=PATH")]
    set_file: Vec<String>,
    /// Limit the run to ONE declared pair (by its name): only its two calendars are looked up and changed
    #[arg(long, value_name = "PAIR")]
    only: Option<String>,
}

fn go(cmd: Cmd) -> Result<(bool, bool)> {
    let (a, check) = match cmd {
        Cmd::Apply(a) => (a, false),
        Cmd::Check(a) => (a, true),
        Cmd::Serve(_) => unreachable!("handled in main"),
    };
    let mut values = BTreeMap::new();
    for sf in &a.set_file {
        let (n, p) = sf.split_once('=').context("--set-file wants NAME=PATH")?;
        let t = std::fs::read_to_string(p).with_context(|| format!("reading the value of {n}"))?;
        values.insert(n.to_string(), t.lines().next().unwrap_or("").to_string());
    }
    let json = std::fs::read_to_string(&a.declaration).context("reading the declaration")?;
    let d = load_declaration(&json, &values)?;
    let token = std::fs::read_to_string(&a.token_file).context("reading the token file")?;
    let token = token.lines().next().unwrap_or("").trim().to_string();
    let rep = run(
        &Client::new(&a.url, &token),
        &d,
        Options {
            check,
            only: a.only.clone(),
        },
    )?;
    for c in &rep.changes {
        println!("{} {c}", if check { "drift:" } else { "changed:" });
    }
    for n in &rep.notices {
        println!("notice: {n}");
    }
    if rep.changes.is_empty() {
        match &d.user {
            Some(u) => println!("no change: Keeper holds the declaration of {u}"),
            None => println!("no change: Keeper holds the declaration"),
        }
    }
    Ok((!rep.changes.is_empty(), check))
}

fn main() -> ExitCode {
    let cmd = Cli::parse().cmd;
    if let Cmd::Serve(a) = cmd {
        let rt = match tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
        {
            Ok(r) => r,
            Err(e) => {
                eprintln!("calg: {e}");
                return ExitCode::from(1);
            }
        };
        let cfg = calg::serve::Config {
            listen: a.listen,
            database: a.database,
            database_ca: a.database_ca,
            declaration: a.declaration,
            status_dir: a.status_dir,
            credentials: a.credentials,
            ours_url: a.ours_url,
            public_url: a.public_url,
            oidc_issuer: a.oidc_issuer,
            oidc_client: a.oidc_client,
            interval: std::time::Duration::from_secs(a.interval),
            ours_push: a.ours_push,
            ours_jmap_url: a.ours_jmap_url,
        };
        return match rt.block_on(calg::serve::serve(cfg)) {
            Ok(()) => ExitCode::SUCCESS,
            Err(e) => {
                eprintln!("calg: {e}");
                ExitCode::from(1)
            }
        };
    }
    match go(cmd) {
        Ok((true, true)) => ExitCode::from(3),
        Ok(_) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("calg: {e:#}");
            ExitCode::from(1)
        }
    }
}

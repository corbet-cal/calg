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
    match go(Cli::parse().cmd) {
        Ok((true, true)) => ExitCode::from(3),
        Ok(_) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("calg: {e:#}");
            ExitCode::from(1)
        }
    }
}

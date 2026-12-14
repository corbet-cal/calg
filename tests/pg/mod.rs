//! A PostgreSQL of the test's own, in a scratch directory, on a unix socket (never a production database).
//!
//! The binaries come from `CALG_PG_BIN` (a directory) or the PATH, for example
//! `nix shell nixpkgs#postgresql_17 -c cargo test`. A missing PostgreSQL fails loudly.
#![allow(dead_code)]
use std::{
    path::{Path, PathBuf},
    process::Command,
};

pub struct Pg {
    dir: tempfile::TempDir,
    bin: PathBuf,
}

fn tool(name: &str) -> PathBuf {
    match std::env::var_os("CALG_PG_BIN") {
        Some(d) => Path::new(&d).join(name),
        None => PathBuf::from(name),
    }
}

fn run(cmd: &mut Command) {
    let out = cmd.output().unwrap_or_else(|e| {
        panic!("cannot run {cmd:?}: {e}; put PostgreSQL in PATH or CALG_PG_BIN (nix shell nixpkgs#postgresql_17)")
    });
    assert!(
        out.status.success(),
        "{cmd:?} failed: {}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

impl Pg {
    pub fn start() -> Pg {
        // a short path: the socket path may not exceed about 100 bytes
        let dir = tempfile::Builder::new()
            .prefix("calgpg")
            .tempdir_in("/tmp")
            .expect("scratch directory");
        let data = dir.path().join("d");
        run(Command::new(tool("initdb")).args([
            "-D",
            data.to_str().expect("path"),
            "-A",
            "trust",
            "-U",
            "calg",
            "--no-sync",
            "-E",
            "UTF8",
            "--locale=C",
        ]));
        let sock = dir.path().join("s");
        std::fs::create_dir(&sock).expect("socket directory");
        let opts = format!(
            "-c listen_addresses= -c unix_socket_directories={} -c fsync=off -c synchronous_commit=off -c full_page_writes=off",
            sock.display()
        );
        run(Command::new(tool("pg_ctl")).args([
            "-D",
            data.to_str().expect("path"),
            "-o",
            &opts,
            "-l",
            dir.path().join("log").to_str().expect("path"),
            "-w",
            "start",
        ]));
        Pg {
            dir,
            bin: tool("pg_ctl"),
        }
    }

    /// The connection string of the server's own database.
    pub fn conninfo(&self, db: &str) -> String {
        format!(
            "host={} user=calg dbname={db}",
            self.dir.path().join("s").display()
        )
    }

    /// A fresh database with the record's schema.
    pub async fn record(&self, name: &str) -> calg::record::Record {
        let admin = calg::record::Record::connect(&self.conninfo("postgres")).expect("connect");
        admin
            .client()
            .await
            .expect("client")
            .batch_execute(&format!("CREATE DATABASE {name}"))
            .await
            .expect("create database");
        let rec = calg::record::Record::connect(&self.conninfo(name)).expect("connect");
        rec.migrate().await.expect("migrate");
        rec
    }
}

impl Drop for Pg {
    fn drop(&mut self) {
        let _ = Command::new(&self.bin)
            .args([
                "-D",
                self.dir.path().join("d").to_str().unwrap_or(""),
                "-m",
                "immediate",
                "-w",
                "stop",
            ])
            .output();
    }
}

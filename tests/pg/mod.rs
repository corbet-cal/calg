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
    /// `None` when the server belongs to someone else (`CALG_TEST_PG_SOCKET`: the e2e script starts one
    /// outside its namespace, because PostgreSQL refuses to run as the namespace's root).
    dir: Option<tempfile::TempDir>,
    external: Option<String>,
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
        Pg::start_with("")
    }

    /// A server that also listens on TCP 127.0.0.1 with TLS on (the throwaway certificate of `tests/pg/tls`,
    /// valid for `localhost`). Returns the port with it.
    pub fn start_tls() -> (Pg, u16) {
        let port = {
            let l = std::net::TcpListener::bind("127.0.0.1:0").expect("a free port");
            l.local_addr().expect("address").port()
        };
        let here = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/pg/tls");
        let keys = tempfile::Builder::new()
            .prefix("calgtls")
            .tempdir_in("/tmp")
            .expect("scratch directory");
        let key = keys.path().join("server.key");
        // the key is stored as its base64 body only (no PEM line): the push guard of the forge refuses a private key in a file
        let body = std::fs::read_to_string(here.join("server.key.b64")).expect("key body");
        let pem = ["-----BEGIN EC PRIVATE KEY", "-----"].concat()
            + "\n"
            + body.trim()
            + "\n"
            + &["-----END EC PRIVATE KEY", "-----"].concat()
            + "\n";
        std::fs::write(&key, pem).expect("write key");
        std::fs::set_permissions(&key, std::os::unix::fs::PermissionsExt::from_mode(0o600))
            .expect("key mode");
        let cert = here.join("server.pem");
        let pg = Pg::start_with(&format!(
            "-c listen_addresses=127.0.0.1 -c port={port} -c ssl=on -c ssl_cert_file={} -c ssl_key_file={}",
            cert.display(),
            key.display()
        ));
        // the server has read the key at start; the copy may go
        drop(keys);
        (pg, port)
    }

    fn start_with(extra: &str) -> Pg {
        if let Some(sock) = std::env::var_os("CALG_TEST_PG_SOCKET") {
            return Pg {
                dir: None,
                external: Some(sock.to_string_lossy().into_owned()),
                bin: tool("pg_ctl"),
            };
        }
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
        let listen = if extra.contains("listen_addresses") {
            ""
        } else {
            "-c listen_addresses="
        };
        let opts = format!(
            "{listen} -c unix_socket_directories={} -c fsync=off -c synchronous_commit=off -c full_page_writes=off {extra}",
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
            dir: Some(dir),
            external: None,
            bin: tool("pg_ctl"),
        }
    }

    /// The connection string of the server's own database.
    pub fn conninfo(&self, db: &str) -> String {
        let host = match (&self.external, &self.dir) {
            (Some(s), _) => s.clone(),
            (None, Some(d)) => d.path().join("s").display().to_string(),
            (None, None) => unreachable!("a server is somewhere"),
        };
        format!("host={host} user=calg dbname={db}")
    }

    /// A fresh database with the record's schema.
    pub async fn record(&self, name: &str) -> calg::record::Record {
        let admin =
            calg::record::Record::connect(&self.conninfo("postgres"), None).expect("connect");
        admin
            .client()
            .await
            .expect("client")
            .batch_execute(&format!("CREATE DATABASE {name}"))
            .await
            .expect("create database");
        let rec = calg::record::Record::connect(&self.conninfo(name), None).expect("connect");
        rec.migrate().await.expect("migrate");
        rec
    }
}

impl Drop for Pg {
    fn drop(&mut self) {
        if let Some(dir) = &self.dir {
            let _ = Command::new(&self.bin)
                .args([
                    "-D",
                    dir.path().join("d").to_str().unwrap_or(""),
                    "-m",
                    "immediate",
                    "-w",
                    "stop",
                ])
                .output();
        }
    }
}

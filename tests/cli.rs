mod common;
use common::*;
use std::process::Command;

fn calg(f: &Fake, dir: &std::path::Path, cmd: &str, token: &str) -> (i32, String) {
    let tok = dir.join("token");
    std::fs::write(&tok, format!("{token}\n")).unwrap();
    let id = dir.join("icloud");
    std::fs::write(&id, "owner@icloud.example\n").unwrap();
    let decl = dir.join("decl.json");
    std::fs::write(&decl, DECL).unwrap();
    let o = Command::new(env!("CARGO_BIN_EXE_calg"))
        .args([cmd, "--url", &f.url, "--token-file"])
        .arg(&tok)
        .arg("--declaration")
        .arg(&decl)
        .arg("--set-file")
        .arg(format!("ICLOUD_LOGIN={}", id.display()))
        .output()
        .unwrap();
    (
        o.status.code().unwrap(),
        format!(
            "{}{}",
            String::from_utf8_lossy(&o.stdout),
            String::from_utf8_lossy(&o.stderr)
        ),
    )
}

#[test]
fn real_exit_codes() {
    let dir = std::env::temp_dir().join(format!("calg-cli-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let f = start(State::world());
    let (rc, out) = calg(&f, &dir, "check", TOKEN);
    assert_eq!(rc, 3, "drift = 3: {out}");
    assert!(out.contains("drift: mapping missing: Home"), "{out}");
    let (rc, out) = calg(&f, &dir, "apply", TOKEN);
    assert_eq!(rc, 0, "{out}");
    let (rc, out) = calg(&f, &dir, "check", TOKEN);
    assert_eq!(rc, 0, "{out}");
    assert!(out.contains("no change"), "{out}");
    let (rc, out) = calg(&f, &dir, "check", "kpr_wrong");
    assert_eq!(rc, 1, "{out}");
    assert!(out.contains("calg:") && out.contains("401"), "{out}");
    // the token never appears in output
    assert!(!out.contains(TOKEN));
}

#[test]
fn pairs_through_the_real_binary_with_only() {
    let dir = std::env::temp_dir().join(format!("calg-cli2-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let f = start(State::pairs_world());
    let tok = dir.join("token");
    std::fs::write(&tok, format!("{TOKEN}\n")).unwrap();
    let id = dir.join("icloud");
    std::fs::write(&id, "owner@icloud.example\n").unwrap();
    let decl = dir.join("pairs.json");
    std::fs::write(&decl, PAIRS).unwrap();
    let run = |cmd: &str, only: Option<&str>| {
        let mut c = Command::new(env!("CARGO_BIN_EXE_calg"));
        c.args([cmd, "--url", &f.url, "--token-file"])
            .arg(&tok)
            .arg("--declaration")
            .arg(&decl)
            .arg("--set-file")
            .arg(format!("ICLOUD_LOGIN={}", id.display()));
        if let Some(o) = only {
            c.args(["--only", o]);
        }
        let o = c.output().unwrap();
        (
            o.status.code().unwrap(),
            format!(
                "{}{}",
                String::from_utf8_lossy(&o.stdout),
                String::from_utf8_lossy(&o.stderr)
            ),
        )
    };
    // the whole declaration cannot be resolved (Focus does not exist): exit 1, nothing written
    let (rc, out) = run("apply", None);
    assert_eq!(rc, 1, "{out}");
    assert!(out.contains("no calendar named \"Focus\""), "{out}");
    // one pair: drift 3, apply 0, check 0 with the user in the line
    let (rc, out) = run("check", Some("admin"));
    assert_eq!(rc, 3, "{out}");
    assert!(out.contains("drift: mapping missing: Admin"), "{out}");
    let (rc, out) = run("apply", Some("admin"));
    assert_eq!(rc, 0, "{out}");
    let (rc, out) = run("check", Some("admin"));
    assert_eq!(rc, 0, "{out}");
    assert!(
        out.contains("no change: Keeper holds the declaration of owner"),
        "{out}"
    );
    assert!(!out.contains(TOKEN));
}

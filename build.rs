//! Embeds the built page when the `page` feature is on: every file under `web/dist` becomes an entry of
//! `PAGE_FILES` (path, content type, bytes). Without the feature the table is empty and the binary
//! answers the page route with a short note, so `cargo test` and a plain build need no Node.
use std::{env, fmt::Write, fs, path::Path};

fn walk(dir: &Path, root: &Path, out: &mut Vec<(String, std::path::PathBuf)>) {
    let Ok(rd) = fs::read_dir(dir) else { return };
    let mut entries: Vec<_> = rd.flatten().collect();
    entries.sort_by_key(|e| e.file_name());
    for e in entries {
        let p = e.path();
        if p.is_dir() {
            walk(&p, root, out);
        } else if let Ok(rel) = p.strip_prefix(root) {
            out.push((rel.to_string_lossy().replace('\\', "/"), p));
        }
    }
}

fn mime(name: &str) -> &'static str {
    match name.rsplit('.').next().unwrap_or("") {
        "html" => "text/html; charset=utf-8",
        "js" | "mjs" => "text/javascript; charset=utf-8",
        "css" => "text/css; charset=utf-8",
        "json" | "map" => "application/json",
        "svg" => "image/svg+xml",
        "png" => "image/png",
        "ico" => "image/x-icon",
        "woff2" => "font/woff2",
        "txt" => "text/plain; charset=utf-8",
        _ => "application/octet-stream",
    }
}

fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-changed=web/dist");
    let manifest = env::var("CARGO_MANIFEST_DIR").expect("manifest dir");
    let dist = Path::new(&manifest).join("web/dist");
    let mut files = Vec::new();
    if env::var_os("CARGO_FEATURE_PAGE").is_some() {
        walk(&dist, &dist, &mut files);
        if files.is_empty() {
            panic!("feature `page` is on but web/dist is empty: build the page first");
        }
    }
    let mut src = String::from("pub static PAGE_FILES: &[(&str, &str, &[u8])] = &[\n");
    for (rel, abs) in &files {
        writeln!(
            src,
            "    ({rel:?}, {:?}, include_bytes!({:?})),",
            mime(rel),
            abs.to_string_lossy()
        )
        .unwrap();
    }
    src.push_str("];\n");
    let out = Path::new(&env::var("OUT_DIR").expect("out dir")).join("page.rs");
    fs::write(out, src).expect("write page.rs");
}

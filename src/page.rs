//! The page (`web/dist`), embedded when the `page` feature is on (build.rs). Without the feature the table is
//! empty and the page route says so; `cargo test` needs no Node.

include!(concat!(env!("OUT_DIR"), "/page.rs"));

/// The file for a request path: the file itself, or `index.html` for any path without a file extension (the
/// page draws its own tabs).
pub fn find(path: &str) -> Option<(&'static str, &'static [u8])> {
    let p = path.trim_start_matches('/');
    let p = if p.is_empty() { "index.html" } else { p };
    if let Some((_, mime, bytes)) = PAGE_FILES.iter().find(|(name, _, _)| *name == p) {
        return Some((mime, bytes));
    }
    if !p.rsplit('/').next().unwrap_or("").contains('.') {
        return PAGE_FILES
            .iter()
            .find(|(name, _, _)| *name == "index.html")
            .map(|(_, mime, bytes)| (*mime, *bytes));
    }
    None
}

pub fn built_in() -> bool {
    !PAGE_FILES.is_empty()
}

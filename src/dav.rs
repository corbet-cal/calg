//! The HTTP side of the engine: one client per server, with a guard around every request (D9, M4, D8).
//!
//! The guard
//! * adds the login: HTTP Basic (the secret is held in memory only and never logged), or a bearer token that the
//!   person's sign-in provides, asked for before EVERY request (so a token that runs out in the middle of a run
//!   is renewed, and a sign-in that is gone ends the run with its own marker, [`SIGNIN_TEXT`]);
//! * refuses every request (reads and writes alike) once the stop flag is set: a request in flight completes,
//!   the next one does not start (D9: Stop is checked before every item);
//! * puts `Schedule-Reply: F` on every DELETE, so a removal that travels never sends a cancellation or a
//!   decline from the server (the first half of the mail rule, E8; the other half is `mailsafe`);
//! * notes `Retry-After` of a 429 or 5xx answer for the back-off of the connection's task (D8);
//! * counts the requests (the run sheet measures the requests of an idle run, S8).

use std::{
    error::Error,
    fmt,
    future::Future,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    task::{Context, Poll},
    time::Duration,
};

use http::{HeaderName, HeaderValue, Method, Request, Response, header};
use http_body_util::{BodyExt, Full};
use hyper::body::{Body, Bytes};
use hyper_util::{
    client::legacy::{Client, connect::HttpConnector},
    rt::TokioExecutor,
};
use roxmltree::Document;
use tower_service::Service;

use crate::b64;
use crate::engine::{Access, Bearer, BearerError};

type Https = hyper_rustls::HttpsConnector<HttpConnector>;

/// What the guards of one run note, shared with the engine.
#[derive(Default)]
pub struct Tap {
    requests: AtomicU64,
    busy: AtomicBool,
    retry_after: Mutex<Option<Duration>>,
    /// How often a server turned down a `sync-collection` report (an expired sync token).
    pub refused_tokens: AtomicU64,
    /// HTTP status codes of failed entries seen in 207 listing responses.
    listing_errors: Mutex<Vec<u16>>,
}

impl Tap {
    pub fn requests(&self) -> u64 {
        self.requests.load(Ordering::Relaxed)
    }
    /// A 429 or 5xx was seen; the largest Retry-After seen, if any.
    pub fn busy(&self) -> Option<Option<Duration>> {
        self.busy
            .load(Ordering::Relaxed)
            .then(|| *self.retry_after.lock().expect("lock"))
    }
    pub fn listing_errors_len(&self) -> usize {
        self.listing_errors.lock().expect("lock").len()
    }
    pub fn listing_error_since(&self, before: usize) -> Option<u16> {
        let errs = self.listing_errors.lock().expect("lock");
        errs.get(before).copied()
    }
}

pub enum GuardError {
    /// calg's own refusal: the connection was stopped.
    Stopped,
    /// calg's own refusal: the person's sign-in is gone and no request can be made for them.
    SignIn(String),
    Http(Box<dyn Error + Send + Sync>),
}

/// The marker text is in the debug form too: the engine's library shows an error only through it.
impl fmt::Debug for GuardError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            GuardError::Stopped => write!(f, "Stopped({STOPPED_TEXT:?})"),
            GuardError::SignIn(_) => write!(f, "SignIn({:?})", self.to_string()),
            GuardError::Http(e) => write!(f, "Http({e:?})"),
        }
    }
}

impl fmt::Display for GuardError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            GuardError::Stopped => f.write_str("calg: stopped before this write"),
            GuardError::SignIn(why) => write!(f, "{SIGNIN_TEXT}: {why}"),
            GuardError::Http(e) => write!(f, "{e}"),
        }
    }
}

impl Error for GuardError {}

/// The marker text of a refusal by the stop flag (the engine tells these from real failures).
pub const STOPPED_TEXT: &str = "calg: stopped before this write";

/// The marker text of a refusal because the sign-in is gone (the engine makes it the fault `SignIn`).
pub const SIGNIN_TEXT: &str = "calg: sign in again";

/// How the guard logs in.
#[derive(Clone)]
enum Login {
    /// A header that never changes (HTTP Basic).
    Fixed(HeaderValue),
    /// A token asked for before each request.
    Bearer(Arc<dyn Bearer>),
}

pub struct Guard<S> {
    inner: S,
    auth: Login,
    stop: Arc<AtomicBool>,
    tap: Arc<Tap>,
}

impl<S: Clone> Clone for Guard<S> {
    fn clone(&self) -> Self {
        Guard {
            inner: self.inner.clone(),
            auth: self.auth.clone(),
            stop: self.stop.clone(),
            tap: self.tap.clone(),
        }
    }
}

impl<S, B> Service<Request<String>> for Guard<S>
where
    S: Service<Request<String>, Response = Response<B>> + Clone + Send + 'static,
    S::Error: Error + Send + Sync + 'static,
    S::Future: Send + 'static,
    B: Body + Send + 'static,
    B::Data: Send,
    B::Error: Error + Send + Sync + 'static,
{
    type Response = Response<Full<Bytes>>;
    type Error = GuardError;
    type Future = Pin<Box<dyn Future<Output = Result<Response<Full<Bytes>>, GuardError>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), GuardError>> {
        self.inner
            .poll_ready(cx)
            .map_err(|e| GuardError::Http(Box::new(e)))
    }

    fn call(&mut self, mut req: Request<String>) -> Self::Future {
        if self.stop.load(Ordering::SeqCst) {
            return Box::pin(std::future::ready(Err(GuardError::Stopped)));
        }
        if req.method() == Method::DELETE {
            req.headers_mut().insert(
                HeaderName::from_static("schedule-reply"),
                HeaderValue::from_static("F"),
            );
        }
        // the library answers a refused token by asking again without one, and that answer names no deletions:
        // the refusal is noted here, where it can still be seen (`Mailsafe::changed_since`)
        let sync = req.method().as_str() == "REPORT" && req.body().contains("sync-collection");
        let list_depth1 = req.method().as_str() == "PROPFIND"
            && req
                .headers()
                .get("depth")
                .and_then(|v| v.to_str().ok())
                .is_some_and(|v| v.trim() == "1")
            && req.body().contains("getetag");
        let check_list = (sync || list_depth1).then(|| (req.uri().path().to_owned(), sync));
        let tap = self.tap.clone();
        match &self.auth {
            Login::Fixed(h) => {
                req.headers_mut().insert(header::AUTHORIZATION, h.clone());
                tap.requests.fetch_add(1, Ordering::Relaxed);
                let fut = self.inner.call(req);
                Box::pin(async move {
                    let resp = fut.await.map_err(|e| GuardError::Http(Box::new(e)))?;
                    settle(resp, &tap, None, sync, check_list).await
                })
            }
            Login::Bearer(source) => {
                let source = source.clone();
                let stop = self.stop.clone();
                // the client is a handle onto shared connections and is always ready: a clone does the call
                let mut inner = self.inner.clone();
                Box::pin(async move {
                    let token = source.token().await.map_err(|e| match e {
                        BearerError::SignIn(why) => GuardError::SignIn(why),
                        BearerError::Unavailable(why) => GuardError::Http(
                            format!("the sign-in token could not be renewed: {why}").into(),
                        ),
                    })?;
                    // a Stop may have completed while the token was being renewed
                    if stop.load(Ordering::SeqCst) {
                        return Err(GuardError::Stopped);
                    }
                    let mut v = HeaderValue::from_str(&format!("Bearer {}", token.expose()))
                        .map_err(|_| {
                            GuardError::SignIn("the token is not a header value".into())
                        })?;
                    v.set_sensitive(true);
                    req.headers_mut().insert(header::AUTHORIZATION, v);
                    tap.requests.fetch_add(1, Ordering::Relaxed);
                    let resp = inner
                        .call(req)
                        .await
                        .map_err(|e| GuardError::Http(Box::new(e)))?;
                    settle(resp, &tap, Some(&*source), sync, check_list).await
                })
            }
        }
    }
}

fn status_code(text: &str) -> Option<u16> {
    text.split_whitespace().nth(1)?.parse().ok()
}

/// Inspects a 207 listing response so calg and libdav agree on every entry.
///
/// * Optional property errors on the collection itself are ignored (not failed events).
/// * For an event with a 2xx `DAV:getetag` containing a non-empty tag, any non-2xx sibling
///   `<D:propstat>` (e.g. a leading 404 `getcontenttype`) is stripped so libdav reads the
///   2xx status that belongs to `getetag` instead of dropping the event.
/// * An event listed without a usable ETag is a failed entry (except 404 deletions in
///   `sync-collection` responses).
///
/// Returns `(failure_status, normalised_xml)`.
fn inspect_and_normalise_listing(
    xml: &str,
    req_path: &str,
    sync: bool,
) -> (Option<u16>, Option<String>) {
    let Ok(doc) = Document::parse(xml) else {
        return (None, None);
    };
    let req_norm = crate::vengine::norm_href(req_path);
    let mut drop_ranges: Vec<std::ops::Range<usize>> = Vec::new();
    for resp in doc
        .descendants()
        .filter(|n| n.has_tag_name(("DAV:", "response")))
    {
        let href = resp
            .children()
            .find(|n| n.has_tag_name(("DAV:", "href")))
            .and_then(|n| n.text())
            .unwrap_or("");
        let href_path = href
            .split_once("://")
            .and_then(|(_, rest)| rest.find('/').map(|i| &rest[i..]))
            .unwrap_or(href);
        let is_self = crate::vengine::norm_href(href_path) == req_norm;

        let resp_status = resp
            .children()
            .find(|n| n.has_tag_name(("DAV:", "status")))
            .and_then(|n| n.text())
            .and_then(status_code);
        if let Some(code) = resp_status {
            let bad = if sync {
                !(200..300).contains(&code) && code != 404
            } else {
                !(200..300).contains(&code)
            };
            if bad {
                return (Some(code), None);
            }
        }
        // Optional property errors on the collection itself are never failed events.
        if is_self {
            continue;
        }

        let propstats: Vec<_> = resp
            .children()
            .filter(|n| n.has_tag_name(("DAV:", "propstat")))
            .collect();
        if propstats.is_empty() {
            if sync && resp_status == Some(404) {
                continue;
            }
            if !sync {
                return (Some(resp_status.unwrap_or(200)), None);
            }
            continue;
        }

        let is_collection = propstats.iter().any(|ps| {
            let ok = ps
                .children()
                .find(|n| n.has_tag_name(("DAV:", "status")))
                .and_then(|n| n.text())
                .and_then(status_code)
                .is_some_and(|c| (200..300).contains(&c));
            ok && ps
                .children()
                .find(|n| n.has_tag_name(("DAV:", "prop")))
                .and_then(|p| {
                    p.children()
                        .find(|n| n.has_tag_name(("DAV:", "resourcetype")))
                })
                .is_some_and(|rt| {
                    rt.children()
                        .any(|n| n.has_tag_name(("DAV:", "collection")))
                })
        });
        if is_collection {
            continue;
        }

        let mut has_usable_etag = false;
        let mut getetag_status: Option<u16> = None;
        let mut first_bad: Option<u16> = None;
        let mut all_404 = true;
        let mut non_ok_ranges: Vec<std::ops::Range<usize>> = Vec::new();
        for ps in &propstats {
            let code = ps
                .children()
                .find(|n| n.has_tag_name(("DAV:", "status")))
                .and_then(|n| n.text())
                .and_then(status_code);
            // Match vstorage::dav::parse_list_items, which only accepts HTTP 200 OK.
            let is_ok = code == Some(200);
            if code != Some(404) {
                all_404 = false;
            }
            if !is_ok {
                if let Some(c) = code {
                    first_bad.get_or_insert(c);
                }
                non_ok_ranges.push(ps.range());
            }
            if let Some(etag_node) = ps
                .children()
                .find(|n| n.has_tag_name(("DAV:", "prop")))
                .and_then(|p| p.children().find(|n| n.has_tag_name(("DAV:", "getetag"))))
            {
                if getetag_status.is_none() {
                    getetag_status = code;
                }
                if is_ok && etag_node.text().is_some_and(|t| !t.trim().is_empty()) {
                    has_usable_etag = true;
                }
            }
        }

        if has_usable_etag {
            // Strip non-200 sibling propstats so libdav sees the 200 OK status of getetag.
            drop_ranges.extend(non_ok_ranges);
        } else if sync && all_404 {
            continue;
        } else {
            let code = getetag_status
                .filter(|c| *c != 200)
                .or(first_bad)
                .or(getetag_status)
                .unwrap_or(200);
            return (Some(code), None);
        }
    }

    if drop_ranges.is_empty() {
        return (None, None);
    }
    drop_ranges.sort_by_key(|r| r.start);
    let mut out = String::with_capacity(xml.len());
    let mut pos = 0;
    for r in drop_ranges {
        if r.start >= pos {
            out.push_str(&xml[pos..r.start]);
            pos = r.end;
        }
    }
    out.push_str(&xml[pos..]);
    (None, Some(out))
}

/// What every answer notes: a 401 to a bearer token is forgotten (the next request asks again); a 429 or a 5xx
/// makes the connection back off for the server's Retry-After (D8); failed entries in a 207 listing are noted.
async fn settle<B>(
    resp: Response<B>,
    tap: &Tap,
    bearer: Option<&dyn Bearer>,
    sync: bool,
    check_list: Option<(String, bool)>,
) -> Result<Response<Full<Bytes>>, GuardError>
where
    B: Body + Send + 'static,
    B::Data: Send,
    B::Error: Error + Send + Sync + 'static,
{
    let (parts, body) = resp.into_parts();
    let status = parts.status.as_u16();
    if sync && matches!(status, 403 | 409 | 412) {
        tap.refused_tokens.fetch_add(1, Ordering::Relaxed);
    }
    if status == 401
        && let Some(b) = bearer
    {
        b.rejected();
    }
    if status == 429 || (500..600).contains(&status) {
        tap.busy.store(true, Ordering::Relaxed);
        if let Some(secs) = parts
            .headers
            .get(header::RETRY_AFTER)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.trim().parse::<u64>().ok())
        {
            let mut slot = tap.retry_after.lock().expect("lock");
            let d = Duration::from_secs(secs);
            *slot = Some(slot.map_or(d, |old| old.max(d)));
        }
    }
    let mut bytes = body
        .collect()
        .await
        .map_err(|e| GuardError::Http(Box::new(e)))?
        .to_bytes();
    if status == 207
        && let Some((req_path, is_sync)) = check_list
        && let Ok(xml) = std::str::from_utf8(&bytes)
    {
        let (err_code, normalised) = inspect_and_normalise_listing(xml, &req_path, is_sync);
        if let Some(code) = err_code {
            tap.listing_errors.lock().expect("lock").push(code);
        } else if let Some(clean) = normalised {
            bytes = Bytes::from(clean);
        }
    }
    Ok(Response::from_parts(parts, Full::new(bytes)))
}

/// One HTTP client for both http and https (the system's own roots are not needed: the web PKI roots are built in).
pub fn client() -> Client<Https, String> {
    // the classical suites are all the providers of calendars offer
    #[allow(deprecated)]
    let provider = rustls::crypto::ring::default_provider();
    let https = hyper_rustls::HttpsConnectorBuilder::new()
        .with_provider_and_webpki_roots(provider)
        .expect("the built-in roots")
        .https_or_http()
        .enable_http1()
        .build();
    Client::builder(TokioExecutor::new()).build(https)
}

pub fn basic(access: &Access) -> HeaderValue {
    let token = b64::encode(format!("{}:{}", access.user, access.secret.expose()).as_bytes());
    let mut v = HeaderValue::from_str(&format!("Basic {token}")).expect("base64 is a header value");
    v.set_sensitive(true);
    v
}

/// The guarded client of one server for one run.
pub fn guarded(
    access: &Access,
    stop: Arc<AtomicBool>,
    tap: Arc<Tap>,
) -> Guard<Client<Https, String>> {
    Guard {
        inner: client(),
        auth: match &access.bearer {
            Some(b) => Login::Bearer(b.clone()),
            None => Login::Fixed(basic(access)),
        },
        stop,
        tap,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn listing_with_invalid_multibyte_percent_href_does_not_panic() {
        let xml = r#"<?xml version="1.0"?>
<D:multistatus xmlns:D="DAV:">
  <D:response>
    <D:href>/dav/cal/%€/</D:href>
    <D:propstat>
      <D:prop><D:getetag>"e1"</D:getetag></D:prop>
      <D:status>HTTP/1.1 200 OK</D:status>
    </D:propstat>
  </D:response>
</D:multistatus>"#;
        let (err, _) = inspect_and_normalise_listing(xml, "/dav/cal/work/", false);
        assert_eq!(err, None);
    }
}

//! The HTTP side of the engine: one client per server, with a guard around every request (D9, M4, D8).
//!
//! The guard
//! * adds the login (HTTP Basic; the secret is held in memory only and never logged);
//! * refuses every WRITE (PUT, DELETE, MKCOL, ...) once the stop flag is set: a request in flight completes,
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
use hyper_util::{
    client::legacy::{Client, connect::HttpConnector},
    rt::TokioExecutor,
};
use tower_service::Service;

use crate::b64;
use crate::engine::Access;

type Https = hyper_rustls::HttpsConnector<HttpConnector>;

/// What the guards of one run note, shared with the engine.
#[derive(Default)]
pub struct Tap {
    requests: AtomicU64,
    busy: AtomicBool,
    retry_after: Mutex<Option<Duration>>,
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
}

#[derive(Debug)]
pub enum GuardError {
    /// calg's own refusal: the connection was stopped.
    Stopped,
    Http(Box<dyn Error + Send + Sync>),
}

impl fmt::Display for GuardError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            GuardError::Stopped => f.write_str("calg: stopped before this write"),
            GuardError::Http(e) => write!(f, "{e}"),
        }
    }
}

impl Error for GuardError {}

/// The marker text of a refusal by the stop flag (the engine tells these from real failures).
pub const STOPPED_TEXT: &str = "calg: stopped before this write";

pub struct Guard<S> {
    inner: S,
    auth: HeaderValue,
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

fn is_write(m: &Method) -> bool {
    !matches!(
        m.as_str(),
        "GET" | "HEAD" | "OPTIONS" | "PROPFIND" | "REPORT"
    )
}

impl<S, B> Service<Request<String>> for Guard<S>
where
    S: Service<Request<String>, Response = Response<B>> + Send + 'static,
    S::Error: Error + Send + Sync + 'static,
    S::Future: Send + 'static,
    B: Send + 'static,
{
    type Response = Response<B>;
    type Error = GuardError;
    type Future = Pin<Box<dyn Future<Output = Result<Response<B>, GuardError>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), GuardError>> {
        self.inner
            .poll_ready(cx)
            .map_err(|e| GuardError::Http(Box::new(e)))
    }

    fn call(&mut self, mut req: Request<String>) -> Self::Future {
        if is_write(req.method()) && self.stop.load(Ordering::SeqCst) {
            return Box::pin(std::future::ready(Err(GuardError::Stopped)));
        }
        self.tap.requests.fetch_add(1, Ordering::Relaxed);
        let h = req.headers_mut();
        h.insert(header::AUTHORIZATION, self.auth.clone());
        if req.method() == Method::DELETE {
            req.headers_mut().insert(
                HeaderName::from_static("schedule-reply"),
                HeaderValue::from_static("F"),
            );
        }
        let fut = self.inner.call(req);
        let tap = self.tap.clone();
        Box::pin(async move {
            let resp = fut.await.map_err(|e| GuardError::Http(Box::new(e)))?;
            let status = resp.status().as_u16();
            if status == 429 || (500..600).contains(&status) {
                tap.busy.store(true, Ordering::Relaxed);
                if let Some(secs) = resp
                    .headers()
                    .get(header::RETRY_AFTER)
                    .and_then(|v| v.to_str().ok())
                    .and_then(|v| v.trim().parse::<u64>().ok())
                {
                    let mut slot = tap.retry_after.lock().expect("lock");
                    let d = Duration::from_secs(secs);
                    *slot = Some(slot.map_or(d, |old| old.max(d)));
                }
            }
            Ok(resp)
        })
    }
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
        auth: basic(access),
        stop,
        tap,
    }
}

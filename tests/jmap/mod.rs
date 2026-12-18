//! A fake JMAP server for the push tests: a session that names an event source, and an event stream the test
//! writes into. It accepts one bearer token (the one the test says is valid) and records what it was asked.

#![allow(dead_code)]

use std::{
    convert::Infallible,
    future::Future,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use axum::{
    Router,
    body::{Body, Bytes},
    extract::State,
    http::{HeaderMap, StatusCode, Uri, header},
    response::{IntoResponse, Response},
    routing::get,
};
use calg::engine::{Bearer, BearerError, Secret};
use tokio::sync::broadcast;

#[derive(Clone, Debug)]
pub enum Cmd {
    /// Raw text of the stream.
    Text(String),
    /// The server drops the stream.
    Close,
}

#[derive(Default)]
pub struct S {
    /// The token the server accepts; none accepts nobody.
    pub accept: Option<String>,
    /// The session names no event source.
    pub no_event_source: bool,
    /// The stream refuses any `types` but `*` with a 400.
    pub only_all_types: bool,
    /// Requests to the session.
    pub sessions: usize,
    /// The query string of every request to the stream, in order.
    pub streams: Vec<String>,
    /// Streams that are open now.
    pub open: usize,
}

pub struct Jmap {
    pub base: String,
    pub state: Arc<Mutex<S>>,
    tx: broadcast::Sender<Cmd>,
}

#[derive(Clone)]
struct App {
    state: Arc<Mutex<S>>,
    tx: broadcast::Sender<Cmd>,
    base: String,
}

fn authorized(app: &App, headers: &HeaderMap) -> bool {
    let got = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "));
    let st = app.state.lock().expect("lock");
    matches!((got, &st.accept), (Some(g), Some(a)) if g == a)
}

async fn session(State(app): State<App>, headers: HeaderMap) -> Response {
    app.state.lock().expect("lock").sessions += 1;
    if !authorized(&app, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let none = app.state.lock().expect("lock").no_event_source;
    let body = if none {
        "{\"capabilities\":{}}".to_owned()
    } else {
        format!(
            "{{\"capabilities\":{{}},\"eventSourceUrl\":\"{}/es?types={{types}}&closeafter={{closeafter}}&ping={{ping}}\"}}",
            app.base
        )
    };
    ([(header::CONTENT_TYPE, "application/json")], body).into_response()
}

/// Counts a stream as open while it lives, whichever side ends it.
struct Open(Arc<Mutex<S>>);

impl Drop for Open {
    fn drop(&mut self) {
        self.0.lock().expect("lock").open -= 1;
    }
}

async fn events(State(app): State<App>, uri: Uri, headers: HeaderMap) -> Response {
    let query = uri.query().unwrap_or("").to_owned();
    app.state.lock().expect("lock").streams.push(query.clone());
    if !authorized(&app, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let types = query
        .split('&')
        .find_map(|p| p.strip_prefix("types="))
        .unwrap_or("")
        .to_owned();
    if app.state.lock().expect("lock").only_all_types && types != "*" {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let rx = app.tx.subscribe();
    app.state.lock().expect("lock").open += 1;
    let guard = Open(app.state.clone());
    // the first chunk makes the headers leave; then every command of the test, until Close
    let stream = futures_util::stream::unfold(
        (Some(rx), true, guard),
        |(rx, first, guard): (Option<broadcast::Receiver<Cmd>>, bool, Open)| async move {
            let mut rx = rx?;
            if first {
                return Some((
                    Ok::<Bytes, Infallible>(Bytes::from_static(b": connected\n\n")),
                    (Some(rx), false, guard),
                ));
            }
            loop {
                match rx.recv().await {
                    Ok(Cmd::Text(t)) => {
                        return Some((Ok(Bytes::from(t)), (Some(rx), false, guard)));
                    }
                    Ok(Cmd::Close) | Err(broadcast::error::RecvError::Closed) => return None,
                    Err(broadcast::error::RecvError::Lagged(_)) => continue,
                }
            }
        },
    );
    (
        [(header::CONTENT_TYPE, "text/event-stream")],
        Body::from_stream(stream),
    )
        .into_response()
}

pub async fn serve() -> Jmap {
    let l = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let base = format!("http://{}", l.local_addr().expect("addr"));
    let (tx, _) = broadcast::channel(64);
    let state = Arc::new(Mutex::new(S::default()));
    let app = App {
        state: state.clone(),
        tx: tx.clone(),
        base: base.clone(),
    };
    let router = Router::new()
        .route("/.well-known/jmap", get(session))
        .route("/es", get(events))
        .with_state(app);
    tokio::spawn(async move { axum::serve(l, router).await });
    Jmap { base, state, tx }
}

impl Jmap {
    pub fn session_url(&self) -> String {
        format!("{}/.well-known/jmap", self.base)
    }
    pub fn accept(&self, token: &str) {
        self.state.lock().expect("lock").accept = Some(token.to_owned());
    }
    /// A StateChange event naming these types.
    pub fn change(&self, types: &[&str]) {
        let changed: Vec<String> = types.iter().map(|t| format!("\"{t}\":\"s1\"")).collect();
        let _ = self.tx.send(Cmd::Text(format!(
            "event: state\ndata: {{\"@type\":\"StateChange\",\"changed\":{{\"u1\":{{{}}}}}}}\n\n",
            changed.join(",")
        )));
    }
    pub fn ping(&self) {
        let _ = self
            .tx
            .send(Cmd::Text("event: ping\ndata: {\"interval\":60}\n\n".into()));
    }
    /// The server drops every open stream.
    pub fn close(&self) {
        let _ = self.tx.send(Cmd::Close);
    }
    pub fn sessions(&self) -> usize {
        self.state.lock().expect("lock").sessions
    }
    pub fn streams(&self) -> Vec<String> {
        self.state.lock().expect("lock").streams.clone()
    }
    pub fn open(&self) -> usize {
        self.state.lock().expect("lock").open
    }
    /// Waits until `f` is true, at most `ms` milliseconds.
    pub async fn until(&self, ms: u64, f: impl Fn(&Jmap) -> bool) -> bool {
        let end = tokio::time::Instant::now() + Duration::from_millis(ms);
        while tokio::time::Instant::now() < end {
            if f(self) {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        f(self)
    }
}

/// A bearer source that starts with one token and hands out a new one after each rejection.
#[derive(Debug)]
pub struct Tokens {
    now: Mutex<String>,
    pub rejected: AtomicUsize,
}

impl Tokens {
    pub fn new(first: &str) -> Arc<Tokens> {
        Arc::new(Tokens {
            now: Mutex::new(first.to_owned()),
            rejected: AtomicUsize::new(0),
        })
    }
    pub fn rejections(&self) -> usize {
        self.rejected.load(Ordering::SeqCst)
    }
}

impl Bearer for Tokens {
    fn token(&self) -> Pin<Box<dyn Future<Output = Result<Secret, BearerError>> + Send + '_>> {
        let t = self.now.lock().expect("lock").clone();
        Box::pin(async move { Ok(Secret::new(t)) })
    }
    fn rejected(&self) {
        let n = self.rejected.fetch_add(1, Ordering::SeqCst) + 1;
        *self.now.lock().expect("lock") = format!("t{n}");
    }
}

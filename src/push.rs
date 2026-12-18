//! Our server tells calg when a calendar changes: one JMAP EventSource per person (RFC 8620 section 7.3).
//!
//! The person's connections run on a timer (D8). That stays the safety net. On top of it, one stream per person is
//! held open to our server's JMAP event source; when the server says a calendar changed, the person's live
//! connections are kicked, so a change on our side reaches the outside account in seconds instead of at the next
//! tick. The stream is never one per pair and never one per connection.
//!
//! * The session object (`/.well-known/jmap`) names the event source in `eventSourceUrl`, a URI template with
//!   `{types}`, `{closeafter}` and `{ping}`. The request is made with `closeafter=no`, at the host the session was
//!   read from (the host inside the template is the server's own idea of its name).
//! * The login is the person's own sign-in, the same [`Bearer`] the DAV side uses. A 401 forgets the token and asks
//!   once more with a fresh one; a second 401 is a failure and backs off.
//! * A burst of state changes inside the debounce window gives one call of the callback.
//! * After an error the stream is opened again with a capped, growing delay. A stream that was dropped after it had
//!   been open is followed by one callback (changes may have been missed in between).
//! * No `eventSourceUrl` in the session: one log line, and the task ends; the timer stays the only trigger.

use std::{sync::Arc, time::Duration};

use http::{Request, Uri, header};
use http_body_util::BodyExt;
use tokio::{
    sync::{mpsc, watch},
    time::{sleep, timeout},
};

use crate::dav;
use crate::engine::{Bearer, BearerError};

/// Where the person's JMAP server is and how the person logs in to it.
#[derive(Clone, Debug)]
pub struct PushSource {
    /// The session resource, for example `https://jmap.example.org/.well-known/jmap`.
    pub session_url: String,
    pub bearer: Arc<dyn Bearer>,
}

#[derive(Clone, Debug)]
pub struct PushConfig {
    /// The `ping` parameter: seconds between the server's keep-alive events.
    pub ping: u64,
    /// A burst of state changes inside this window is one callback.
    pub debounce: Duration,
    /// The first and the largest wait before the stream is opened again after an error.
    pub backoff: (Duration, Duration),
}

impl Default for PushConfig {
    fn default() -> Self {
        PushConfig {
            ping: 60,
            debounce: Duration::from_secs(2),
            backoff: (Duration::from_secs(5), Duration::from_secs(300)),
        }
    }
}

/// Why [`run`] returned.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ended {
    /// The stop signal came.
    Stopped,
    /// The server's session has no event source: the timer is the only trigger.
    NoEventSource,
}

/// The data types asked for; the server's own spelling of the calendar types.
const TYPES: &str = "CalendarEvent,Calendar";
const ALL_TYPES: &str = "*";

/// Expands the session's `eventSourceUrl` template (the three variables RFC 8620 names).
pub fn expand(template: &str, types: &str, ping: u64) -> String {
    template
        .replace("{types}", types)
        .replace("{closeafter}", "no")
        .replace("{ping}", &ping.to_string())
}

/// An incremental parser of a `text/event-stream` body.
#[derive(Default)]
pub struct Sse {
    buf: Vec<u8>,
    event: String,
    data: String,
    has_data: bool,
}

impl Sse {
    /// Feeds bytes; returns the events they complete as (event name, data). The name is empty for a message
    /// without an `event:` line.
    pub fn feed(&mut self, bytes: &[u8]) -> Vec<(String, String)> {
        self.buf.extend_from_slice(bytes);
        let mut out = Vec::new();
        while let Some(i) = self.buf.iter().position(|b| *b == b'\n') {
            let mut line: Vec<u8> = self.buf.drain(..=i).collect();
            line.pop();
            if line.last() == Some(&b'\r') {
                line.pop();
            }
            let line = String::from_utf8_lossy(&line).into_owned();
            if line.is_empty() {
                if self.has_data || !self.event.is_empty() {
                    out.push((
                        std::mem::take(&mut self.event),
                        std::mem::take(&mut self.data),
                    ));
                }
                self.has_data = false;
                continue;
            }
            if line.starts_with(':') {
                continue;
            }
            let (field, value) = line.split_once(':').unwrap_or((&line, ""));
            let value = value.strip_prefix(' ').unwrap_or(value);
            match field {
                "event" => self.event = value.to_owned(),
                "data" => {
                    if self.has_data {
                        self.data.push('\n');
                    }
                    self.data.push_str(value);
                    self.has_data = true;
                }
                _ => {}
            }
        }
        out
    }
}

/// Does this event say that a calendar changed? A `state` event with a StateChange object counts when it names a
/// calendar type (a server that was asked for `*` also reports mail); one that cannot be read counts too, because
/// a missed change costs more than one run that finds nothing. Keep-alive events never count.
pub fn is_calendar_change(event: &str, data: &str) -> bool {
    if event == "ping" {
        return false;
    }
    if !event.is_empty() && event != "state" {
        return false;
    }
    let Ok(v) = serde_json::from_str::<serde_json::Value>(data) else {
        return true;
    };
    let Some(changed) = v.get("changed").and_then(|c| c.as_object()) else {
        return v.get("@type").is_none_or(|t| t == "StateChange");
    };
    changed.values().any(|per_account| {
        per_account
            .as_object()
            .is_some_and(|m| m.keys().any(|k| k.starts_with("Calendar")))
    })
}

#[derive(Debug)]
enum Failure {
    /// The login did not work (twice, with a fresh token).
    Login,
    /// The person's sign-in is gone: nothing can be asked for them.
    SignIn(String),
    /// The server answered with this status.
    Status(u16),
    /// The session has no event source.
    NoEventSource,
    /// The server refused the types asked for.
    Types,
    /// Anything else, with the reason.
    Other(String),
}

impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Failure::Login => f.write_str("the server refused the login twice"),
            Failure::SignIn(why) => write!(f, "the person's sign-in is gone ({why})"),
            Failure::Status(c) => write!(f, "the server answered {c}"),
            Failure::NoEventSource => f.write_str("the session has no event source"),
            Failure::Types => f.write_str("the server refused the data types"),
            Failure::Other(why) => f.write_str(why),
        }
    }
}

type Client = hyper_util::client::legacy::Client<
    hyper_rustls::HttpsConnector<hyper_util::client::legacy::connect::HttpConnector>,
    String,
>;

/// One GET with the person's bearer. A 401 forgets the token and asks again with a fresh one, once.
async fn get(
    client: &Client,
    bearer: &Arc<dyn Bearer>,
    url: &str,
    accept: &str,
) -> Result<http::Response<hyper::body::Incoming>, Failure> {
    for attempt in 0..2 {
        let token = bearer.token().await.map_err(|e| match e {
            BearerError::SignIn(why) => Failure::SignIn(why),
            BearerError::Unavailable(why) => Failure::Other(format!("the token: {why}")),
        })?;
        let mut auth = header::HeaderValue::from_str(&format!("Bearer {}", token.expose()))
            .map_err(|_| Failure::SignIn("the token is not a header value".into()))?;
        auth.set_sensitive(true);
        let req = Request::builder()
            .method("GET")
            .uri(url)
            .header(header::ACCEPT, accept)
            .header(header::CACHE_CONTROL, "no-cache")
            .header(header::AUTHORIZATION, auth)
            .body(String::new())
            .map_err(|e| Failure::Other(format!("the request: {e}")))?;
        let resp = client.request(req).await.map_err(|e| {
            Failure::Other(format!("the connection to {}: {}", place(url), chain(&e)))
        })?;
        if resp.status().as_u16() == 401 {
            bearer.rejected();
            if attempt == 0 {
                continue;
            }
            return Err(Failure::Login);
        }
        return Ok(resp);
    }
    Err(Failure::Login)
}

/// An address without its query (it names no secret, but a log line needs only the place).
fn place(url: &str) -> &str {
    url.split('?').next().unwrap_or(url)
}

/// An error with the causes under it, in one line.
fn chain(e: &dyn std::error::Error) -> String {
    let mut out = e.to_string();
    let mut src = e.source();
    while let Some(s) = src {
        out.push_str(": ");
        out.push_str(&s.to_string());
        src = s.source();
    }
    out
}

fn authority(u: &Uri) -> Option<String> {
    u.authority().map(|a| a.to_string())
}

/// Reads the session and returns the event source's URL template.
async fn event_source_template(client: &Client, source: &PushSource) -> Result<String, Failure> {
    let mut url = source.session_url.clone();
    for _ in 0..5 {
        let resp = get(client, &source.bearer, &url, "application/json").await?;
        let status = resp.status().as_u16();
        if matches!(status, 301 | 302 | 303 | 307 | 308) {
            let to = resp
                .headers()
                .get(header::LOCATION)
                .and_then(|v| v.to_str().ok())
                .ok_or_else(|| Failure::Other("a redirect without a place".into()))?
                .to_owned();
            let here: Uri = url
                .parse()
                .map_err(|e| Failure::Other(format!("the session address: {e}")))?;
            // the person's token goes only to the host it was meant for
            url = if to.starts_with('/') {
                format!(
                    "{}://{}{to}",
                    here.scheme_str().unwrap_or("https"),
                    authority(&here).unwrap_or_default()
                )
            } else {
                let there: Uri = to
                    .parse()
                    .map_err(|e| Failure::Other(format!("the redirect: {e}")))?;
                if authority(&there) != authority(&here) {
                    return Err(Failure::Other("the session moved to another host".into()));
                }
                to
            };
            continue;
        }
        if status != 200 {
            return Err(Failure::Status(status));
        }
        let body = resp
            .into_body()
            .collect()
            .await
            .map_err(|e| Failure::Other(format!("the session: {e}")))?
            .to_bytes();
        let v: serde_json::Value = serde_json::from_slice(&body)
            .map_err(|e| Failure::Other(format!("the session is not JSON: {e}")))?;
        let template = v
            .get("eventSourceUrl")
            .and_then(|t| t.as_str())
            .filter(|t| !t.is_empty())
            .ok_or(Failure::NoEventSource)?
            .to_owned();
        // The stream is asked for at the host the session was read from, with the path and query the server
        // named. The host in the template is the server's idea of its own name (behind a proxy it is often not
        // the one we reach it by), and the person's token goes only where the operator pointed calg.
        let here: Uri = url
            .parse()
            .map_err(|e| Failure::Other(format!("the session address: {e}")))?;
        let tail = match template.split_once("://") {
            Some((_, rest)) => rest.find('/').map_or("/", |i| &rest[i..]).to_owned(),
            None => template,
        };
        return Ok(format!(
            "{}://{}{tail}",
            here.scheme_str().unwrap_or("https"),
            authority(&here).unwrap_or_default()
        ));
    }
    Err(Failure::Other("too many redirects".into()))
}

/// What the loop of [`run`] carries from one try to the next.
#[derive(Default)]
struct State {
    /// The server refused the calendar type names: ask for everything and pick the calendar changes out.
    all_types: bool,
    /// This try was accepted by the server (a 200).
    opened: bool,
    /// A call is owed for changes that may have been missed since a lost stream.
    owe: bool,
}

/// Opens the stream once and reads it until it ends.
async fn stream_once(
    client: &Client,
    source: &PushSource,
    cfg: &PushConfig,
    st: &mut State,
    stop: &mut watch::Receiver<bool>,
    changes: &mpsc::UnboundedSender<()>,
) -> Result<(), Failure> {
    let template = event_source_template(client, source).await?;
    let mut resp = get(
        client,
        &source.bearer,
        &expand(
            &template,
            if st.all_types { ALL_TYPES } else { TYPES },
            cfg.ping,
        ),
        "text/event-stream",
    )
    .await?;
    let status = resp.status().as_u16();
    if (400..500).contains(&status) && status != 401 && status != 429 && !st.all_types {
        // the names are the server's to judge: ask for everything and pick the calendar changes out
        st.all_types = true;
        log::info!("push: our server refused the calendar type names; asking for every type");
        return Err(Failure::Types);
    }
    if status != 200 {
        return Err(Failure::Status(status));
    }
    st.opened = true;
    if std::mem::take(&mut st.owe) {
        // the stream before this one was lost after it had been open: changes may have come in between
        let _ = changes.send(());
    }
    let idle = Duration::from_secs(cfg.ping.max(1) * 3);
    let mut sse = Sse::default();
    loop {
        let frame = tokio::select! {
            _ = stop.changed() => return Ok(()),
            f = timeout(idle, resp.body_mut().frame()) => f,
        };
        match frame {
            Err(_) => return Err(Failure::Other("the stream went quiet".into())),
            Ok(None) => return Err(Failure::Other("the stream was closed".into())),
            Ok(Some(Err(e))) => return Err(Failure::Other(format!("the stream broke: {e}"))),
            Ok(Some(Ok(frame))) => {
                if let Some(data) = frame.data_ref() {
                    for (event, data) in sse.feed(data) {
                        if is_calendar_change(&event, &data) {
                            let _ = changes.send(());
                        }
                    }
                }
            }
        }
    }
}

/// Holds the person's event stream until `stop` says so. `on_change` is called once per burst of calendar changes
/// and once after a stream that had been open was lost.
pub async fn run(
    source: PushSource,
    cfg: PushConfig,
    mut stop: watch::Receiver<bool>,
    on_change: Arc<dyn Fn() + Send + Sync>,
) -> Ended {
    let (tx, mut rx) = mpsc::unbounded_channel::<()>();
    // the debouncer: the first change opens a window; what comes inside it is absorbed
    let window = cfg.debounce;
    let call = on_change.clone();
    let debounce = tokio::spawn(async move {
        while rx.recv().await.is_some() {
            sleep(window).await;
            while rx.try_recv().is_ok() {}
            call();
        }
    });
    let client = dav::client();
    let mut st = State::default();
    let mut wait = cfg.backoff.0;
    let mut logged_failure = false;
    let ended = loop {
        if *stop.borrow() {
            break Ended::Stopped;
        }
        st.opened = false;
        let result = stream_once(&client, &source, &cfg, &mut st, &mut stop, &tx).await;
        if *stop.borrow() {
            break Ended::Stopped;
        }
        if st.opened {
            // it was open: the next failure is news again, and the delay starts over
            wait = cfg.backoff.0;
            logged_failure = false;
            st.owe = true;
        }
        match result {
            // the stop signal ended the read
            Ok(()) => break Ended::Stopped,
            Err(Failure::NoEventSource) => {
                log::warn!(
                    "push: our server's session has no eventSourceUrl; the timer is the only trigger"
                );
                break Ended::NoEventSource;
            }
            // the types are asked for again at once, as everything
            Err(Failure::Types) => continue,
            Err(f) => {
                if !logged_failure {
                    log::warn!("push: the event stream failed: {f}; trying again");
                    logged_failure = true;
                }
            }
        }
        tokio::select! {
            _ = stop.changed() => break Ended::Stopped,
            _ = sleep(wait) => {}
        }
        wait = (wait * 2).min(cfg.backoff.1);
    };
    drop(tx);
    // a change that is still waiting in its window is dropped with the stream: nobody listens any more
    debounce.abort();
    ended
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_template_is_filled_with_the_three_variables() {
        assert_eq!(
            expand(
                "https://j.example/es?types={types}&closeafter={closeafter}&ping={ping}",
                "A,B",
                60
            ),
            "https://j.example/es?types=A,B&closeafter=no&ping=60"
        );
    }

    #[test]
    fn events_are_read_across_chunks_and_line_endings() {
        let mut p = Sse::default();
        assert!(p.feed(b": a comment\r\nevent: sta").is_empty());
        assert!(p.feed(b"te\r\ndata: {\"a\":1}\r\n").is_empty());
        let got = p.feed(b"\r\nevent: ping\ndata: {}\n\n");
        assert_eq!(
            got,
            [
                ("state".to_owned(), "{\"a\":1}".to_owned()),
                ("ping".to_owned(), "{}".to_owned())
            ]
        );
        // several data lines are one data, joined by a newline
        let got = p.feed(b"data: x\ndata: y\n\n");
        assert_eq!(got, [(String::new(), "x\ny".to_owned())]);
    }

    #[test]
    fn only_a_calendar_change_counts() {
        let cal = r#"{"@type":"StateChange","changed":{"u1":{"CalendarEvent":"s2"}}}"#;
        let both = r#"{"@type":"StateChange","changed":{"u1":{"Email":"s1","Calendar":"s2"}}}"#;
        let mail = r#"{"@type":"StateChange","changed":{"u1":{"Email":"s1"}}}"#;
        assert!(is_calendar_change("state", cal));
        assert!(is_calendar_change("", cal));
        assert!(is_calendar_change("state", both));
        assert!(!is_calendar_change("state", mail));
        assert!(!is_calendar_change("ping", r#"{"interval":60}"#));
        assert!(!is_calendar_change("close", ""));
        assert!(is_calendar_change("state", "not json"), "unreadable counts");
    }
}

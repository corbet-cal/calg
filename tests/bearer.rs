//! The guarded client with a bearer token: the person's sign-in is asked for before EVERY request, and the rules
//! of the guard hold exactly as with a password (Stop before every write, `Schedule-Reply: F` on every DELETE,
//! the back-off notes); a sign-in that is gone ends the run with its own fault.
mod pg;

use std::{
    fmt,
    future::Future,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
};

use axum::{Router, extract::State, http::HeaderMap, routing::any};
use calg::dav::{self, GuardError, SIGNIN_TEXT, Tap};
use calg::engine::{Access, Bearer, BearerError, Endpoints, Engine, Fault, Secret};
use calg::vengine::VEngine;
use http::{Method, Request};
use tower_service::Service;

/// What the server saw: (method, Authorization, Schedule-Reply).
type Seen = Arc<Mutex<Vec<(String, String, Option<String>)>>>;

async fn server(status: u16) -> (String, Seen) {
    let seen: Seen = Arc::default();
    async fn any_(
        State((seen, status)): State<(Seen, u16)>,
        method: Method,
        headers: HeaderMap,
    ) -> (axum::http::StatusCode, &'static str) {
        let h = |n: &str| {
            headers
                .get(n)
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned)
        };
        seen.lock().expect("lock").push((
            method.to_string(),
            h("authorization").unwrap_or_default(),
            h("schedule-reply"),
        ));
        (
            axum::http::StatusCode::from_u16(status).expect("status"),
            "",
        )
    }
    let app = Router::new()
        .route("/{*p}", any(any_))
        .with_state((seen.clone(), status));
    let l = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let base = format!("http://{}", l.local_addr().expect("addr"));
    tokio::spawn(async move { axum::serve(l, app).await });
    (base, seen)
}

/// A source that hands out `t1`, `t2`, ... and notes what it is told.
struct Counting {
    n: AtomicUsize,
    rejected: AtomicUsize,
    fail: Mutex<Option<BearerError>>,
}

impl fmt::Debug for Counting {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Counting")
    }
}

impl Bearer for Counting {
    fn token(&self) -> Pin<Box<dyn Future<Output = Result<Secret, BearerError>> + Send + '_>> {
        let r = match self.fail.lock().expect("lock").clone() {
            Some(e) => Err(e),
            None => Ok(Secret::new(format!(
                "t{}",
                self.n.fetch_add(1, Ordering::SeqCst) + 1
            ))),
        };
        Box::pin(std::future::ready(r))
    }
    fn rejected(&self) {
        self.rejected.fetch_add(1, Ordering::SeqCst);
    }
}

fn counting() -> Arc<Counting> {
    Arc::new(Counting {
        n: AtomicUsize::new(0),
        rejected: AtomicUsize::new(0),
        fail: Mutex::new(None),
    })
}

fn access(url: &str, b: &Arc<Counting>) -> Access {
    Access {
        url: url.into(),
        start: Default::default(),
        user: "ignored".into(),
        secret: Secret::new("ignored"),
        bearer: Some(b.clone()),
    }
}

async fn send(
    g: &mut dav::Guard<
        hyper_util::client::legacy::Client<
            hyper_rustls::HttpsConnector<hyper_util::client::legacy::connect::HttpConnector>,
            String,
        >,
    >,
    m: &str,
    url: &str,
) -> Result<u16, GuardError> {
    futures_util::future::poll_fn(|cx| g.poll_ready(cx)).await?;
    let req = Request::builder()
        .method(m)
        .uri(url)
        .body(String::new())
        .expect("request");
    g.call(req).await.map(|r| r.status().as_u16())
}

#[tokio::test]
async fn every_request_asks_the_source_and_the_guard_rules_hold() {
    let (base, seen) = server(200).await;
    let b = counting();
    let stop = Arc::new(AtomicBool::new(false));
    let mut g = dav::guarded(&access(&base, &b), stop.clone(), Arc::new(Tap::default()));
    let url = format!("{base}/x/");
    assert_eq!(send(&mut g, "PROPFIND", &url).await.expect("answer"), 200);
    assert_eq!(send(&mut g, "PUT", &url).await.expect("answer"), 200);
    assert_eq!(send(&mut g, "DELETE", &url).await.expect("answer"), 200);
    {
        let s = seen.lock().expect("lock");
        let auth: Vec<_> = s.iter().map(|x| x.1.as_str()).collect();
        assert_eq!(
            auth,
            ["Bearer t1", "Bearer t2", "Bearer t3"],
            "a token per request"
        );
        assert_eq!(
            s[2].2.as_deref(),
            Some("F"),
            "a removal never sends a cancellation"
        );
        assert_eq!(s[0].2, None);
    }
    // Stop: every request (writes and reads) is refused before it asks for a token or reaches the server
    stop.store(true, Ordering::SeqCst);
    let e = send(&mut g, "PUT", &url).await.expect_err("stopped");
    assert!(matches!(e, GuardError::Stopped));
    let e = send(&mut g, "DELETE", &url).await.expect_err("stopped");
    assert!(matches!(e, GuardError::Stopped));
    let e = send(&mut g, "REPORT", &url).await.expect_err("stopped");
    assert!(matches!(e, GuardError::Stopped));
    assert_eq!(seen.lock().expect("lock").len(), 3);
    assert_eq!(
        b.n.load(Ordering::SeqCst),
        3,
        "the refused requests asked for no token"
    );
}

#[tokio::test]
async fn a_token_the_server_turns_down_is_forgotten() {
    let (base, _) = server(401).await;
    let b = counting();
    let mut g = dav::guarded(
        &access(&base, &b),
        Arc::new(AtomicBool::new(false)),
        Arc::new(Tap::default()),
    );
    assert_eq!(
        send(&mut g, "PROPFIND", &format!("{base}/x/"))
            .await
            .expect("answer"),
        401
    );
    assert_eq!(b.rejected.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_sign_in_that_is_gone_stops_the_request_and_names_itself() {
    let (base, seen) = server(200).await;
    let b = counting();
    *b.fail.lock().expect("lock") = Some(BearerError::SignIn(
        "the provider no longer accepts you".into(),
    ));
    let mut g = dav::guarded(
        &access(&base, &b),
        Arc::new(AtomicBool::new(false)),
        Arc::new(Tap::default()),
    );
    let e = send(&mut g, "PROPFIND", &format!("{base}/x/"))
        .await
        .expect_err("no token");
    assert!(matches!(e, GuardError::SignIn(_)));
    assert!(e.to_string().starts_with(SIGNIN_TEXT), "{e}");
    assert!(
        format!("{e:?}").contains(SIGNIN_TEXT),
        "the library shows the debug form: {e:?}"
    );
    assert!(
        seen.lock().expect("lock").is_empty(),
        "nothing reached the server"
    );
    // a provider that is only unwell is a plain failure, not a sign-out
    *b.fail.lock().expect("lock") = Some(BearerError::Unavailable("timeout".into()));
    let e = send(&mut g, "PROPFIND", &format!("{base}/x/"))
        .await
        .expect_err("no token");
    assert!(matches!(e, GuardError::Http(_)), "{e:?}");
}

#[tokio::test]
async fn the_engine_names_a_gone_sign_in_as_its_own_fault() {
    let (base, _) = server(207).await;
    let b = counting();
    *b.fail.lock().expect("lock") = Some(BearerError::SignIn(
        "the provider no longer accepts you".into(),
    ));
    let ours = access(&base, &b);
    let theirs = Access {
        bearer: None,
        ..access(&base, &b)
    };
    let dir = tempfile::tempdir().expect("dir");
    let e = VEngine::new(dir.path())
        .discover(&Endpoints { ours, theirs })
        .await
        .expect_err("the sign-in is gone");
    assert_eq!(e.fault, Fault::SignIn, "{e:?}");
    assert_eq!(
        e.message.trim_start_matches("our server: "),
        "the provider no longer accepts you"
    );
}

#[derive(Debug)]
struct Pausing {
    entered: Arc<tokio::sync::Notify>,
    release: Arc<tokio::sync::Notify>,
}

impl Bearer for Pausing {
    fn token(&self) -> Pin<Box<dyn Future<Output = Result<Secret, BearerError>> + Send + '_>> {
        let entered = self.entered.clone();
        let release = self.release.clone();
        Box::pin(async move {
            entered.notify_one();
            release.notified().await;
            Ok(Secret::new("fresh"))
        })
    }
}

#[tokio::test]
async fn a_write_stopped_during_bearer_renewal_never_leaves() {
    let (base, seen) = server(204).await;
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let b = Arc::new(Pausing {
        entered: entered.clone(),
        release: release.clone(),
    });
    let stop = Arc::new(AtomicBool::new(false));
    let access = Access {
        url: base.clone(),
        start: Default::default(),
        user: "ignored".into(),
        secret: Secret::new("ignored"),
        bearer: Some(b),
    };
    let mut g = dav::guarded(&access, stop.clone(), Arc::new(Tap::default()));
    let url = format!("{base}/event.ics");

    let task = tokio::spawn(async move { send(&mut g, "DELETE", &url).await });
    entered.notified().await;
    stop.store(true, Ordering::SeqCst);
    release.notify_one();

    let e = task.await.expect("join").expect_err("stopped");
    assert!(matches!(e, GuardError::Stopped), "{e:?}");
    assert!(
        seen.lock().expect("lock").is_empty(),
        "DELETE left after stop completed"
    );
}

#[tokio::test]
async fn after_stop_no_read_request_or_bearer_renewal_leaves() {
    let (base, seen) = server(200).await;
    let b = counting();
    let stop = Arc::new(AtomicBool::new(true));
    let mut g = dav::guarded(&access(&base, &b), stop, Arc::new(Tap::default()));
    let url = format!("{base}/event.ics");
    for method in ["GET", "PROPFIND", "REPORT"] {
        let e = send(&mut g, method, &url).await.expect_err("stopped");
        assert!(
            matches!(e, GuardError::Stopped),
            "{method} was not stopped: {e:?}"
        );
    }
    assert!(seen.lock().expect("lock").is_empty(), "read reached server");
    assert_eq!(b.n.load(Ordering::SeqCst), 0, "bearer token requested");

    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let pausing = Arc::new(Pausing {
        entered: entered.clone(),
        release: release.clone(),
    });
    let stop2 = Arc::new(AtomicBool::new(false));
    let access2 = Access {
        url: base.clone(),
        start: Default::default(),
        user: "ignored".into(),
        secret: Secret::new("ignored"),
        bearer: Some(pausing),
    };
    let mut g2 = dav::guarded(&access2, stop2.clone(), Arc::new(Tap::default()));
    let task = tokio::spawn(async move { send(&mut g2, "GET", &url).await });
    entered.notified().await;
    stop2.store(true, Ordering::SeqCst);
    release.notify_one();
    let e = task.await.expect("join").expect_err("stopped");
    assert!(matches!(e, GuardError::Stopped), "{e:?}");
    assert!(
        seen.lock().expect("lock").is_empty(),
        "GET left after stop completed during renewal"
    );
}

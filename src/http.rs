//! The page's API (openapi.yaml): sign-in, the person's state, previews and their execution, stop, ticks and the
//! traffic with its stream. Every error is Problem Details. Writes need the session cookie and an `Origin`
//! header equal to the page's origin (S3). There is no password route.

use std::{
    collections::HashMap,
    convert::Infallible,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use axum::{
    Json, Router,
    body::Body,
    extract::{Path, Query, State},
    http::{HeaderMap, HeaderValue, Method, StatusCode, header},
    response::{
        IntoResponse, Redirect, Response,
        sse::{Event, KeepAlive, Sse},
    },
    routing::{get, post, put},
};
use cal::convention::agent::{Code, Context, IdempotencyKey};
use cal::convention::envelope::{Actor, Cause};
use cal::convention::external::External;
use cal::id::{ActivityId, CalendarId, ConnectionId, PairId, PersonId, PreviewId};
use cal::slots::g::Direction;
use futures_util::stream::{self, Stream};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::broadcast::error::RecvError;

use crate::activity::ActRow;
use crate::auth::{Auth, Session, random_token};
use crate::engine::{Engine, Winner};
use crate::page;
use crate::service::{Intent, Service, SvcError, Wiring};
use crate::view::{ActView, ConnView, PairView};

pub const COOKIE: &str = "calg_session";

pub struct App<E, W> {
    pub svc: Service<E, W>,
    pub auth: Arc<Auth>,
    /// Keeps the person's own sign-in for the timer's requests to our server (none: nothing is kept).
    pub grants: Option<Arc<crate::grants::Grants>>,
    /// The page's origin (`https://sync.example.org`), compared with every write's `Origin`.
    pub origin: String,
}

type Shared<E, W> = Arc<App<E, W>>;

/// The problem a refusal becomes.
pub struct Problem(pub SvcError);

fn status_of(e: &SvcError) -> StatusCode {
    match e.kind {
        "declared-pair" | "preview-changed" | "no-calendar-of-theirs" => StatusCode::CONFLICT,
        "unauthorized" => StatusCode::UNAUTHORIZED,
        "forbidden-origin" => StatusCode::FORBIDDEN,
        _ => match e.refusal.code {
            Code::NotAllowed | Code::NeedsApproval => StatusCode::FORBIDDEN,
            Code::Invalid => StatusCode::BAD_REQUEST,
            Code::NotFound => StatusCode::NOT_FOUND,
            Code::Conflict => StatusCode::CONFLICT,
            Code::Unavailable => StatusCode::SERVICE_UNAVAILABLE,
        },
    }
}

impl IntoResponse for Problem {
    fn into_response(self) -> Response {
        let e = self.0;
        let status = status_of(&e);
        let mut body = json!({
            "type": e.kind,
            "title": status.canonical_reason().unwrap_or("Error"),
            "status": status.as_u16(),
            "detail": e.refusal.reason,
        });
        if let Some(p) = &e.preview {
            body["preview"] = serde_json::to_value(p).unwrap_or_default();
        }
        let mut r = Response::new(Body::from(body.to_string()));
        *r.status_mut() = status;
        r.headers_mut().insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/problem+json"),
        );
        r
    }
}

impl From<SvcError> for Problem {
    fn from(e: SvcError) -> Self {
        Problem(e)
    }
}

impl From<cal::convention::agent::Refusal> for Problem {
    fn from(e: cal::convention::agent::Refusal) -> Self {
        Problem(e.into())
    }
}

fn problem(kind: &'static str, code: Code, detail: &str) -> Problem {
    let refusal = match code {
        Code::NotAllowed => cal::convention::agent::Refusal::not_allowed(detail),
        Code::Invalid => cal::convention::agent::Refusal::invalid(detail),
        Code::NotFound => cal::convention::agent::Refusal::not_found(detail),
        Code::Conflict => cal::convention::agent::Refusal::conflict(detail),
        _ => cal::convention::agent::Refusal::unavailable(detail),
    };
    Problem(SvcError {
        refusal,
        kind,
        preview: None,
    })
}

fn cookie_of(headers: &HeaderMap) -> Option<String> {
    let raw = headers.get(header::COOKIE)?.to_str().ok()?;
    raw.split(';')
        .filter_map(|p| p.trim().split_once('='))
        .find(|(k, _)| *k == COOKIE)
        .map(|(_, v)| v.to_owned())
}

/// The signed-in person, or 401.
async fn who<E, W>(app: &App<E, W>, headers: &HeaderMap) -> Result<Session, Problem> {
    let token = cookie_of(headers);
    let session = match &token {
        Some(t) => app.auth.session(t).await,
        None => None,
    };
    session.ok_or_else(|| problem("unauthorized", Code::NotAllowed, "sign in first"))
}

/// A write needs an `Origin` equal to the page's (the cookie is SameSite=Strict as well).
fn same_origin<E, W>(app: &App<E, W>, headers: &HeaderMap) -> Result<(), Problem> {
    let ok = headers
        .get(header::ORIGIN)
        .and_then(|o| o.to_str().ok())
        .is_some_and(|o| o.trim_end_matches('/') == app.origin.trim_end_matches('/'));
    if ok {
        Ok(())
    } else {
        Err(problem(
            "forbidden-origin",
            Code::NotAllowed,
            "a write must come from the page itself (Origin)",
        ))
    }
}

/// Signed in, and for a write also from the right origin.
async fn gate<E, W>(app: &App<E, W>, headers: &HeaderMap, write: bool) -> Result<Session, Problem> {
    let s = who(app, headers).await?;
    if write {
        same_origin(app, headers)?;
    }
    Ok(s)
}

fn cx_of(s: &Session) -> Context {
    let me = External::new("oidc", "user", &s.name).expect("external");
    Context {
        actor: Actor::Person(s.person),
        cause: Cause::Outside(me),
        run: None,
        key: IdempotencyKey::new(&random_token(16)).expect("key"),
    }
}

fn id<K>(s: &str) -> Result<cal::convention::id::Id<K>, Problem> {
    cal::convention::id::Id::<K>::parse(s)
        .map_err(|_| problem("invalid", Code::Invalid, "that is not an id"))
}

pub fn router<E: Engine, W: Wiring>(app: App<E, W>) -> Router {
    let app: Shared<E, W> = Arc::new(app);
    Router::new()
        .route("/auth/login", get(login::<E, W>))
        .route("/auth/callback", get(callback::<E, W>))
        .route("/auth/logout", post(logout::<E, W>))
        .route("/api/me", get(me::<E, W>))
        .route("/api/connections/{id}/confirm", post(confirm::<E, W>))
        .route("/api/connections/{id}/resume", post(resume::<E, W>))
        .route("/api/connections/{id}/stop", post(stop::<E, W>))
        .route("/api/stop", post(stop_all::<E, W>))
        .route("/api/pairs", post(create_pair::<E, W>))
        .route("/api/pairs/{id}", put(tick::<E, W>))
        .route("/api/pairs/{id}/resume", post(resume_pair::<E, W>))
        .route("/api/pairs/{id}/review", post(review::<E, W>))
        .route("/api/previews/{id}/execute", post(execute::<E, W>))
        .route("/api/activity", get(activity::<E, W>))
        .route("/api/stream", get(stream_rows::<E, W>))
        .route("/healthz", get(healthz::<E, W>))
        .route("/status", get(status::<E, W>))
        .fallback(get(page_file))
        .with_state(app)
}

/// Whether the store answers a trivial read, within two seconds.
async fn store_ok<E: Engine, W: Wiring>(app: &App<E, W>) -> bool {
    matches!(
        tokio::time::timeout(Duration::from_secs(2), app.svc.record().ping()).await,
        Ok(Ok(()))
    )
}

/// 200 `ok` only when the store answers; otherwise 503 with the one-word reason.
async fn healthz<E: Engine, W: Wiring>(State(app): State<Shared<E, W>>) -> Response {
    if store_ok(&app).await {
        (StatusCode::OK, "ok").into_response()
    } else {
        (StatusCode::SERVICE_UNAVAILABLE, "store").into_response()
    }
}

/// A numbers-only status for monitoring (no login): counts and a timestamp, never names or calendar data. The
/// only string is `store`. When the store is down the counts are 0 and `last_run_at` is null.
async fn status<E: Engine, W: Wiring>(State(app): State<Shared<E, W>>) -> Response {
    let counted =
        tokio::time::timeout(Duration::from_secs(2), app.svc.record().status_counts()).await;
    match counted {
        Ok(Ok((connections, pairs, held_pairs, last_run_at))) => {
            let last_run_at = last_run_at.and_then(|t| {
                t.duration_since(UNIX_EPOCH)
                    .ok()
                    .map(|d| d.as_secs() as i64)
            });
            Json(json!({
                "connections": connections,
                "pairs": pairs,
                "held_pairs": held_pairs,
                "last_run_at": last_run_at,
                "store": "ok",
            }))
            .into_response()
        }
        _ => Json(json!({
            "connections": 0,
            "pairs": 0,
            "held_pairs": 0,
            "last_run_at": Value::Null,
            "store": "down",
        }))
        .into_response(),
    }
}

async fn page_file(method: Method, uri: axum::http::Uri) -> Response {
    let _ = method;
    if !page::built_in() {
        return (
            StatusCode::NOT_FOUND,
            "the page is not built into this binary (build with --features page)",
        )
            .into_response();
    }
    match page::find(uri.path()) {
        Some((mime, bytes)) => {
            let mut r = Response::new(Body::from(bytes));
            r.headers_mut()
                .insert(header::CONTENT_TYPE, HeaderValue::from_static(mime));
            r.headers_mut()
                .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
            r
        }
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

// ---- sign-in ------------------------------------------------------------------------------------

async fn login<E: Engine, W: Wiring>(State(app): State<Shared<E, W>>) -> Result<Redirect, Problem> {
    let a = app.clone();
    let url = tokio::task::spawn_blocking(move || a.auth.start())
        .await
        .map_err(|e| problem("unavailable", Code::Unavailable, &e.to_string()))?
        .map_err(|e| problem("unavailable", Code::Unavailable, &e))?;
    Ok(Redirect::to(&url))
}

#[derive(Deserialize)]
struct CallbackQuery {
    code: String,
    state: String,
}

async fn callback<E: Engine, W: Wiring>(
    State(app): State<Shared<E, W>>,
    Query(q): Query<CallbackQuery>,
) -> Result<Response, Problem> {
    let a = app.clone();
    let signed = tokio::task::spawn_blocking(move || a.auth.finish(&q.code, &q.state))
        .await
        .map_err(|e| problem("unavailable", Code::Unavailable, &e.to_string()))?
        .map_err(|e| problem("forbidden", Code::NotAllowed, &e))?;
    let name = signed.name.clone();
    // only a person the record knows signs in
    let person = app
        .svc
        .record()
        .person_by_name(&name)
        .await?
        .ok_or_else(|| {
            problem(
                "forbidden",
                Code::NotAllowed,
                "this person is not known here",
            )
        })?;
    // the person's own sign-in is what the timer reaches our server with: keep it (sealed) before the page opens
    if let Some(grants) = &app.grants
        && let Err(e) = grants
            .keep(&person, signed.account.as_deref(), &signed.tokens)
            .await
    {
        eprintln!("sign-in of {name}: {e}");
    } else if app.grants.is_some() {
        // what waited for this sign-in runs now
        app.svc.after_sign_in(&person).await;
    }
    let token = app
        .auth
        .open_session(person, &name)
        .await
        .map_err(|e| problem("unavailable", Code::Unavailable, &e))?;
    let mut r = Redirect::to("/").into_response();
    r.headers_mut().insert(
        header::SET_COOKIE,
        HeaderValue::from_str(&format!(
            "{COOKIE}={token}; Path=/; HttpOnly; Secure; SameSite=Strict; Max-Age={}",
            app.auth.max_age()
        ))
        .expect("cookie"),
    );
    Ok(r)
}

async fn logout<E: Engine, W: Wiring>(
    State(app): State<Shared<E, W>>,
    headers: HeaderMap,
) -> Result<Response, Problem> {
    same_origin(&app, &headers)?;
    if let Some(t) = cookie_of(&headers) {
        app.auth.logout(&t).await;
    }
    let mut r = StatusCode::NO_CONTENT.into_response();
    r.headers_mut().insert(
        header::SET_COOKIE,
        HeaderValue::from_str(&format!(
            "{COOKIE}=; Path=/; HttpOnly; Secure; SameSite=Strict; Max-Age=0"
        ))
        .expect("cookie"),
    );
    Ok(r)
}

// ---- the person's state ---------------------------------------------------------------------------

async fn me<E: Engine, W: Wiring>(
    State(app): State<Shared<E, W>>,
    headers: HeaderMap,
) -> Result<Response, Problem> {
    let s = gate(&app, &headers, false).await?;
    Ok(Json(app.svc.me(&s.person).await?).into_response())
}

async fn confirm<E: Engine, W: Wiring>(
    State(app): State<Shared<E, W>>,
    headers: HeaderMap,
    Path(cid): Path<String>,
) -> Result<Response, Problem> {
    let s = gate(&app, &headers, true).await?;
    let c: ConnectionId = id(&cid)?;
    let p = app
        .svc
        .confirm_view(Some(&s.person), &c, Intent::Confirm, None)
        .await?;
    Ok(Json(p).into_response())
}

async fn resume<E: Engine, W: Wiring>(
    State(app): State<Shared<E, W>>,
    headers: HeaderMap,
    Path(cid): Path<String>,
) -> Result<Response, Problem> {
    let s = gate(&app, &headers, true).await?;
    let c: ConnectionId = id(&cid)?;
    let p = app
        .svc
        .confirm_view(Some(&s.person), &c, Intent::Resume, None)
        .await?;
    Ok(Json(p).into_response())
}

async fn resume_pair<E: Engine, W: Wiring>(
    State(app): State<Shared<E, W>>,
    headers: HeaderMap,
    Path(pid): Path<String>,
) -> Result<Response, Problem> {
    let s = gate(&app, &headers, true).await?;
    let p: PairId = id(&pid)?;
    let row = app.svc.record().pair(&p).await?;
    if row.person != s.person {
        return Err(problem(
            "not-found",
            Code::NotFound,
            "no such calendar setup",
        ));
    }
    let v = app
        .svc
        .confirm_view(Some(&s.person), &row.connection, Intent::Resume, Some(&p))
        .await?;
    Ok(Json(v).into_response())
}

async fn review<E: Engine, W: Wiring>(
    State(app): State<Shared<E, W>>,
    headers: HeaderMap,
    Path(pid): Path<String>,
) -> Result<Response, Problem> {
    let s = gate(&app, &headers, true).await?;
    let p: PairId = id(&pid)?;
    let row = app.svc.record().pair(&p).await?;
    if row.person != s.person {
        return Err(problem(
            "not-found",
            Code::NotFound,
            "no such calendar setup",
        ));
    }
    let v = app
        .svc
        .confirm_view(Some(&s.person), &row.connection, Intent::Review, Some(&p))
        .await?;
    Ok(Json(v).into_response())
}

async fn stop<E: Engine, W: Wiring>(
    State(app): State<Shared<E, W>>,
    headers: HeaderMap,
    Path(cid): Path<String>,
) -> Result<Response, Problem> {
    let s = gate(&app, &headers, true).await?;
    let c: ConnectionId = id(&cid)?;
    let row = app.svc.stop(&cx_of(&s), Some(&s.person), &c).await?;
    Ok(Json(ConnView::of(&row)).into_response())
}

async fn stop_all<E: Engine, W: Wiring>(
    State(app): State<Shared<E, W>>,
    headers: HeaderMap,
) -> Result<Response, Problem> {
    let s = gate(&app, &headers, true).await?;
    let rows = app.svc.stop_all(&cx_of(&s), &s.person).await?;
    Ok(Json(rows.iter().map(ConnView::of).collect::<Vec<_>>()).into_response())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct NewPair {
    connection: String,
    ours: String,
}

async fn create_pair<E: Engine, W: Wiring>(
    State(app): State<Shared<E, W>>,
    headers: HeaderMap,
    Json(b): Json<NewPair>,
) -> Result<Response, Problem> {
    let s = gate(&app, &headers, true).await?;
    let c: ConnectionId = id(&b.connection)?;
    let o: CalendarId = id(&b.ours)?;
    let row = app.svc.create_pair(&cx_of(&s), &s.person, &c, &o).await?;
    let theirs = app
        .svc
        .record()
        .theirs_calendars(&row.connection)
        .await?
        .into_iter()
        .find(|t| t.url == row.theirs.value)
        .map(|t| t.id);
    let mut r = Json(PairView::of(&row, theirs, None, Vec::new())).into_response();
    *r.status_mut() = StatusCode::CREATED;
    Ok(r)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Tick {
    enabled: bool,
}

async fn tick<E: Engine, W: Wiring>(
    State(app): State<Shared<E, W>>,
    headers: HeaderMap,
    Path(pid): Path<String>,
    Json(b): Json<Tick>,
) -> Result<Response, Problem> {
    let s = gate(&app, &headers, true).await?;
    let p: PairId = id(&pid)?;
    let d = if b.enabled {
        Direction::Both
    } else {
        Direction::Off
    };
    let row = app.svc.tick(&cx_of(&s), Some(&s.person), &p, d).await?;
    let theirs = app
        .svc
        .record()
        .theirs_calendars(&row.connection)
        .await?
        .into_iter()
        .find(|t| t.url == row.theirs.value)
        .map(|t| t.id);
    Ok(Json(PairView::of(&row, theirs, None, Vec::new())).into_response())
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct Execute {
    winner: Option<String>,
}

async fn execute<E: Engine, W: Wiring>(
    State(app): State<Shared<E, W>>,
    headers: HeaderMap,
    Path(pid): Path<String>,
    body: Option<Json<Execute>>,
) -> Result<Response, Problem> {
    let s = gate(&app, &headers, true).await?;
    let p: PreviewId = id(&pid)?;
    let winner = match body.and_then(|b| b.0.winner).as_deref() {
        None => None,
        Some("ours") => Some(Winner::Ours),
        Some("theirs") => Some(Winner::Theirs),
        Some(_) => {
            return Err(problem(
                "invalid",
                Code::Invalid,
                "the winner is ours or theirs",
            ));
        }
    };
    // the run is its own task: a page that goes away mid-run does not cut it in half
    let a = app.clone();
    let cx = cx_of(&s);
    let person = s.person;
    let done =
        tokio::spawn(async move { a.svc.execute_preview(&cx, Some(&person), &p, winner).await })
            .await
            .map_err(|e| problem("unavailable", Code::Unavailable, &e.to_string()))??;
    Ok(Json(ConnView::of(&done.0)).into_response())
}

// ---- the traffic ----------------------------------------------------------------------------------

#[derive(Deserialize)]
struct ActivityQuery {
    after: Option<String>,
    limit: Option<usize>,
}

async fn activity<E: Engine, W: Wiring>(
    State(app): State<Shared<E, W>>,
    headers: HeaderMap,
    Query(q): Query<ActivityQuery>,
) -> Result<Response, Problem> {
    let s = gate(&app, &headers, false).await?;
    let after: Option<ActivityId> = q.after.as_deref().map(id).transpose()?;
    let limit = q.limit.unwrap_or(100).clamp(1, 500);
    let rows = app
        .svc
        .activity(&s.person, after.as_ref(), limit, false)
        .await?;
    Ok(Json(rows.iter().map(ActView::of).collect::<Vec<_>>()).into_response())
}

/// One event: `id:` is the row id, `data:` the row. A row sent again with the same id replaces the old one.
fn event(row: &ActRow) -> Event {
    Event::default()
        .id(row.id.to_string())
        .data(serde_json::to_string(&ActView::of(row)).unwrap_or_default())
}

async fn stream_rows<E: Engine, W: Wiring>(
    State(app): State<Shared<E, W>>,
    headers: HeaderMap,
) -> Result<Sse<impl Stream<Item = Result<Event, Infallible>>>, Problem> {
    let s = gate(&app, &headers, false).await?;
    // subscribe BEFORE the replay: a row written in between arrives twice at worst, never not at all
    let rx = app.svc.subscribe();
    let after: Option<ActivityId> = headers
        .get("last-event-id")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| ActivityId::parse(v).ok());
    let seq = match &after {
        Some(a) => app.svc.record().activity_seq(&s.person, a).await?,
        None => None,
    };
    let backlog = match seq {
        // a reconnect: every row after the last one the page saw
        Some(seq) => {
            app.svc
                .record()
                .activity_after(&s.person, seq, 1000, false)
                .await?
        }
        // a first connection: the page reads `GET /api/activity` for the past
        None => Vec::new(),
    };
    let mut seen: HashMap<ActivityId, SystemTime> = HashMap::new();
    for r in &backlog {
        seen.insert(r.id, r.updated_at);
    }
    struct St {
        rx: tokio::sync::broadcast::Receiver<ActRow>,
        backlog: std::collections::VecDeque<ActRow>,
        seen: HashMap<ActivityId, SystemTime>,
        person: PersonId,
    }
    let st = St {
        rx,
        backlog: backlog.into(),
        seen,
        person: s.person,
    };
    let out = stream::unfold(st, |mut st| async move {
        loop {
            if let Some(r) = st.backlog.pop_front() {
                return Some((Ok(event(&r)), st));
            }
            match st.rx.recv().await {
                Ok(r) => {
                    if r.person != st.person {
                        continue;
                    }
                    // a row already sent with this content is not sent again
                    if st.seen.get(&r.id) == Some(&r.updated_at) {
                        continue;
                    }
                    st.seen.insert(r.id, r.updated_at);
                    return Some((Ok(event(&r)), st));
                }
                // the page fell behind: it reconnects and the replay by Last-Event-ID fills the gap
                Err(RecvError::Lagged(_)) => return None,
                Err(RecvError::Closed) => return None,
            }
        }
    });
    Ok(Sse::new(out).keep_alive(KeepAlive::default()))
}

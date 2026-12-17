//! The kept sign-in of a person: a refresh token sealed in the record, turned into short access tokens, renewed
//! before they run out, replaced whenever the provider rotates it, and given up (nothing else touched) when the
//! provider refuses it. A real PostgreSQL, a provider of our own that rotates the way Pocket ID does.
mod idp;
mod pg;

use std::{sync::Arc, time::Duration};

use calg::auth::{Auth, Oidc, Tokens};
use calg::engine::BearerError;
use calg::grants::{Grants, Sealer};
use calg::record::Record;
use call::id::PersonId;

const KEY: &str = "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8=";
const SCOPE: &str = "openid profile offline_access";

struct W {
    idp: idp::Idp,
    rec: Record,
    grants: Arc<Grants>,
    alice: PersonId,
    dir: tempfile::TempDir,
    _pg: pg::Pg,
}

async fn world(db: &str, margin: Duration) -> W {
    let pg = pg::Pg::start();
    let rec = pg.record(db).await;
    let alice = rec.person("alice").await.expect("person");
    let provider = idp::start_mail("alice", "alice@corbet.example").await;
    let dir = tempfile::tempdir().expect("dir");
    std::fs::write(dir.path().join("grant-key"), format!("{KEY}\n")).expect("key");
    let auth = Arc::new(Auth::new(
        Some(Oidc {
            issuer: provider.base.clone(),
            client_id: "calg".into(),
            public_url: "http://127.0.0.1:1".into(),
        }),
        rec.clone(),
    ));
    let grants =
        Arc::new(Grants::new(rec.clone(), auth, dir.path().join("grant-key")).margin(margin));
    W {
        idp: provider,
        rec,
        grants,
        alice,
        dir,
        _pg: pg,
    }
}

impl W {
    /// What a finished sign-in leaves.
    async fn sign_in(&self) {
        let (access, refresh) = self.idp.issue("calg", SCOPE);
        self.grants
            .keep(
                &self.alice,
                Some("alice@corbet.example"),
                &Tokens {
                    access: Some(access),
                    refresh,
                    expires_in: self.idp.access_ttl_now(),
                },
            )
            .await
            .expect("keep");
    }
    async fn kept_token(&self) -> String {
        let row = self
            .rec
            .grant_get(&self.alice)
            .await
            .expect("grant")
            .expect("row");
        let k = Sealer::from_text(KEY).expect("key");
        String::from_utf8(k.open(&self.alice.to_string(), &row.sealed).expect("open"))
            .expect("text")
    }
}

#[tokio::test]
async fn without_a_sign_in_there_is_no_token_and_the_person_is_told() {
    let w = world("g_none", Duration::from_secs(1)).await;
    let e = w.grants.access(&w.alice).await.expect_err("nothing kept");
    assert!(matches!(e, BearerError::SignIn(_)), "{e:?}");
    assert!(w.grants.needs_signin(&w.alice).await.is_some());
    assert_eq!(w.idp.refresh_counts(), (0, 0), "the provider was not asked");
}

#[tokio::test]
async fn a_token_that_holds_is_reused_and_one_that_runs_out_is_renewed_and_the_rotation_kept() {
    let w = world("g_renew", Duration::from_secs(1)).await;
    w.idp.access_ttl(3);
    w.sign_in().await;
    let first = w.grants.access(&w.alice).await.expect("token");
    let again = w.grants.access(&w.alice).await.expect("token");
    assert_eq!(first.expose(), again.expose(), "the cached token is reused");
    assert_eq!(w.idp.refresh_counts(), (0, 0));
    tokio::time::sleep(Duration::from_millis(2300)).await;
    let renewed = w.grants.access(&w.alice).await.expect("a renewed token");
    assert_ne!(first.expose(), renewed.expose());
    assert_eq!(w.idp.refresh_counts(), (1, 0));
    assert_eq!(
        Some(w.kept_token().await),
        w.idp.current_refresh_token(),
        "the record holds the rotated token"
    );
    // and the rotated token works again, and again
    for _ in 0..3 {
        tokio::time::sleep(Duration::from_millis(2300)).await;
        w.grants.access(&w.alice).await.expect("token");
        assert_eq!(Some(w.kept_token().await), w.idp.current_refresh_token());
    }
    assert_eq!(
        w.idp.refresh_counts(),
        (4, 0),
        "four renewals, none refused"
    );
    assert!(w.grants.needs_signin(&w.alice).await.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn many_requests_at_once_renew_once() {
    let w = world("g_once", Duration::from_secs(1)).await;
    w.idp.access_ttl(2);
    w.sign_in().await;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let mut tasks = Vec::new();
    for _ in 0..12 {
        let (g, p) = (w.grants.clone(), w.alice);
        tasks.push(tokio::spawn(async move { g.access(&p).await }));
    }
    let mut seen = std::collections::BTreeSet::new();
    for t in tasks {
        seen.insert(t.await.expect("join").expect("token").expose().to_owned());
    }
    assert_eq!(seen.len(), 1, "everybody got the same renewed token");
    // a rotated refresh token is never used twice, or the provider would end the grant
    assert_eq!(w.idp.refresh_counts(), (1, 0));
}

#[tokio::test]
async fn a_refused_refresh_marks_the_person_once_and_a_new_sign_in_clears_it() {
    let w = world("g_refused", Duration::from_secs(1)).await;
    w.idp.access_ttl(1);
    w.sign_in().await;
    w.idp.revoke_all();
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let e = w.grants.access(&w.alice).await.expect_err("refused");
    assert!(matches!(e, BearerError::SignIn(_)), "{e:?}");
    let why = w.grants.needs_signin(&w.alice).await.expect("marked");
    assert!(why.contains("has run out"), "{why}");
    assert_eq!(w.idp.refresh_counts(), (1, 1));
    for _ in 0..3 {
        assert!(matches!(
            w.grants.access(&w.alice).await,
            Err(BearerError::SignIn(_))
        ));
    }
    assert_eq!(
        w.idp.refresh_counts(),
        (1, 1),
        "a gone sign-in is not asked about again"
    );
    // the row is kept (nothing deleted), only its state says so
    let row = w
        .rec
        .grant_get(&w.alice)
        .await
        .expect("grant")
        .expect("row");
    assert!(!row.ok);
    w.sign_in().await;
    assert!(w.grants.needs_signin(&w.alice).await.is_none());
    w.grants.access(&w.alice).await.expect("works again");
}

#[tokio::test]
async fn a_provider_that_is_down_is_not_a_refusal() {
    let w = world("g_down", Duration::from_secs(1)).await;
    w.idp.access_ttl(1);
    w.sign_in().await;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    for status in [503u16, 500, 401] {
        w.idp.refresh_fails_with(Some(status));
        let e = w.grants.access(&w.alice).await.expect_err("down");
        assert!(matches!(e, BearerError::Unavailable(_)), "{status}: {e:?}");
        assert!(
            w.grants.needs_signin(&w.alice).await.is_none(),
            "{status}: not marked"
        );
    }
    w.idp.refresh_fails_with(None);
    w.grants.access(&w.alice).await.expect("back");
}

#[tokio::test]
async fn nothing_is_kept_without_the_key_and_a_wrong_key_signs_the_person_out() {
    let w = world("g_key", Duration::from_secs(1)).await;
    let key = w.dir.path().join("grant-key");
    // no key file: nothing is kept (and nothing in clear)
    std::fs::remove_file(&key).expect("remove");
    let (access, refresh) = w.idp.issue("calg", SCOPE);
    let e = w
        .grants
        .keep(
            &w.alice,
            None,
            &Tokens {
                access: Some(access),
                refresh,
                expires_in: 60,
            },
        )
        .await
        .expect_err("no key");
    assert!(e.contains("no sign-in can be kept"), "{e}");
    assert!(w.rec.grant_get(&w.alice).await.expect("grant").is_none());
    // a key that is not a key
    std::fs::write(&key, "short\n").expect("key");
    let (access, refresh) = w.idp.issue("calg", SCOPE);
    assert!(
        w.grants
            .keep(
                &w.alice,
                None,
                &Tokens {
                    access: Some(access),
                    refresh,
                    expires_in: 60
                }
            )
            .await
            .is_err()
    );
    // a good key, then the deployment's key changes: the sealed token cannot be opened, the person signs in again
    std::fs::write(&key, format!("{KEY}\n")).expect("key");
    w.sign_in().await;
    let other = Arc::new(Grants::new(
        w.rec.clone(),
        Arc::new(Auth::new(None, w.rec.clone())),
        {
            let p = w.dir.path().join("other-key");
            std::fs::write(&p, "AQECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8=\n").expect("key");
            p
        },
    ));
    let e = other.access(&w.alice).await.expect_err("another key");
    assert!(matches!(e, BearerError::SignIn(_)), "{e:?}");
    assert!(other.needs_signin(&w.alice).await.is_some());
    assert_eq!(
        w.idp.refresh_counts(),
        (0, 0),
        "the provider never saw an unreadable token"
    );
}

#[tokio::test]
async fn a_provider_that_sends_no_refresh_token_keeps_nothing_new() {
    let w = world("g_norefresh", Duration::from_secs(1)).await;
    w.idp.no_refresh_tokens();
    let (access, refresh) = w.idp.issue("calg", SCOPE);
    assert!(refresh.is_none());
    let e = w
        .grants
        .keep(
            &w.alice,
            None,
            &Tokens {
                access: Some(access),
                refresh,
                expires_in: 60,
            },
        )
        .await
        .expect_err("no refresh token");
    assert!(
        e.contains("nothing can be kept the same until you sign in again"),
        "{e}"
    );
    assert!(w.grants.needs_signin(&w.alice).await.is_some());
}

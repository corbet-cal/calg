//! Sign-in (D2, S3): OIDC authorization code with PKCE, as a public client. There is no client secret and no
//! password route. The person is the `preferred_username` of the identity provider (the LLDAP user name); the
//! page's session is a random token in a cookie (HttpOnly, Secure, SameSite=Strict); the record keeps the
//! session under the token's hash, so a restart of the service signs nobody out. Only a sign-in in progress
//! (its PKCE verifier and nonce, ten minutes) lives in memory: a restart in the middle of one means signing in
//! again.
//!
//! The same sign-in yields the person's refresh token (scope `offline_access`; Pocket ID gives a public client one
//! whenever the client may use the refresh grant) and a first access token for our server: [`Auth::finish`] hands
//! them to `grants`, which keeps the refresh token sealed and renews the access token (`Auth::refresh`).
//!
//! The ID token is verified in full (OpenID Connect Core 3.1.3.7): its signature against the provider's JWKS
//! (read from the discovery document, read again once when the token names a key the cached set lacks), then
//! issuer, audience, expiry and nonce.

use std::{
    collections::HashMap,
    sync::Mutex,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use crate::record::Record;

use call::id::PersonId;
use sha2::{Digest, Sha256};

use crate::{b64, jwt};

#[derive(Clone, Debug)]
pub struct Oidc {
    /// The issuer address (its `/.well-known/openid-configuration` is read).
    pub issuer: String,
    pub client_id: String,
    /// Where the page is served, e.g. `https://sync.example.org` (no trailing slash).
    pub public_url: String,
}

impl Oidc {
    pub fn redirect(&self) -> String {
        format!("{}/auth/callback", self.public_url.trim_end_matches('/'))
    }
}

/// What the token endpoint handed out.
#[derive(Clone, Debug, Default)]
pub struct Tokens {
    /// The access token (for our server; calg never reads it).
    pub access: Option<String>,
    /// The refresh token: with every use the provider may hand out a new one.
    pub refresh: Option<String>,
    /// Seconds the access token holds (a short default when the provider does not say).
    pub expires_in: u64,
}

/// A finished sign-in.
#[derive(Clone, Debug)]
pub struct Signed {
    /// The person (`preferred_username`).
    pub name: String,
    /// The mailbox the provider names for the person (the claim `mailbox`), when it does.
    pub account: Option<String>,
    pub tokens: Tokens,
}

/// Why a refresh did not give a token.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RefreshError {
    /// The provider refuses the refresh token for good (`invalid_grant`): the person signs in again.
    Rejected(String),
    /// The provider could not be reached or failed: a later try may work.
    Unavailable(String),
}

#[derive(Clone, Debug)]
struct Provider {
    authorization: String,
    token: String,
    jwks: String,
}

#[derive(Clone, Debug)]
pub struct Session {
    pub person: PersonId,
    pub name: String,
}

struct Pending {
    verifier: String,
    nonce: String,
    expires: Instant,
}

pub struct Auth {
    oidc: Option<Oidc>,
    provider: Mutex<Option<Provider>>,
    rec: Record,
    pending: Mutex<HashMap<String, Pending>>,
    /// The provider's keys and when they were read.
    keys: Mutex<Option<(Vec<jwt::Key>, Instant)>>,
    ttl: Duration,
    /// A key set is read again for an unknown `kid` at most this often.
    keys_reread: Duration,
}

pub fn random_token(bytes: usize) -> String {
    let mut b = vec![0u8; bytes];
    getrandom::fill(&mut b).expect("the system's randomness");
    b64::encode_url(&b)
}

fn form_encode(s: &str) -> String {
    let mut out = String::new();
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char)
            }
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

/// The tokens of a token endpoint's answer (strings only; an empty one is none).
fn tokens_of(v: &serde_json::Value) -> Tokens {
    let text = |k: &str| {
        v.get(k)
            .and_then(|x| x.as_str())
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
    };
    Tokens {
        access: text("access_token"),
        refresh: text("refresh_token"),
        expires_in: v
            .get("expires_in")
            .and_then(|x| x.as_u64())
            .filter(|n| *n > 0)
            .unwrap_or(300),
    }
}

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

impl Auth {
    pub fn new(oidc: Option<Oidc>, rec: Record) -> Auth {
        Auth {
            oidc,
            provider: Mutex::new(None),
            rec,
            pending: Mutex::new(HashMap::new()),
            keys: Mutex::new(None),
            ttl: Duration::from_secs(8 * 3600),
            keys_reread: Duration::from_secs(30),
        }
    }

    /// How often an unknown `kid` may make the key set be read again (default 30 s).
    pub fn keys_reread(mut self, every: Duration) -> Auth {
        self.keys_reread = every;
        self
    }

    pub fn configured(&self) -> bool {
        self.oidc.is_some()
    }

    /// The session behind a cookie value (the record holds it under the value's hash).
    pub async fn session(&self, token: &str) -> Option<Session> {
        // a record that cannot be read signs nobody in
        let row = self.rec.session_get(&hash(token)).await.ok()??;
        Some(Session {
            person: row.person,
            name: row.name,
        })
    }

    /// Signs a person in without the identity provider: for tests and for nothing else (no route calls it).
    pub async fn login_as(&self, person: PersonId, name: &str) -> Result<String, String> {
        self.open_session(person, name).await
    }

    pub async fn logout(&self, token: &str) {
        let _ = self.rec.session_close(&hash(token)).await;
    }

    pub fn max_age(&self) -> u64 {
        self.ttl.as_secs()
    }

    fn discover(&self) -> Result<Provider, String> {
        if let Some(p) = self.provider.lock().expect("lock").clone() {
            return Ok(p);
        }
        let oidc = self.oidc.as_ref().ok_or("sign-in is not configured")?;
        let url = format!(
            "{}/.well-known/openid-configuration",
            oidc.issuer.trim_end_matches('/')
        );
        let body = ureq::get(&url)
            .config()
            .timeout_global(Some(Duration::from_secs(15)))
            .build()
            .call()
            .map_err(|e| format!("the identity provider: {e}"))?
            .into_body()
            .read_to_string()
            .map_err(|e| format!("the identity provider: {e}"))?;
        let v: serde_json::Value =
            serde_json::from_str(&body).map_err(|e| format!("the identity provider: {e}"))?;
        let get = |k: &str| {
            v.get(k)
                .and_then(|x| x.as_str())
                .map(str::to_owned)
                .ok_or_else(|| format!("the identity provider does not name its {k}"))
        };
        let p = Provider {
            authorization: get("authorization_endpoint")?,
            token: get("token_endpoint")?,
            jwks: get("jwks_uri")?,
        };
        *self.provider.lock().expect("lock") = Some(p.clone());
        Ok(p)
    }

    /// The address to send the browser to. Blocking (reads the provider's configuration once).
    pub fn start(&self) -> Result<String, String> {
        let oidc = self.oidc.as_ref().ok_or("sign-in is not configured")?;
        let p = self.discover()?;
        let state = random_token(24);
        let nonce = random_token(24);
        let verifier = random_token(32);
        let challenge = b64::encode_url(&Sha256::digest(verifier.as_bytes()));
        {
            let mut m = self.pending.lock().expect("lock");
            m.retain(|_, v| v.expires > Instant::now());
            m.insert(
                state.clone(),
                Pending {
                    verifier,
                    nonce: nonce.clone(),
                    expires: Instant::now() + Duration::from_secs(600),
                },
            );
        }
        let sep = if p.authorization.contains('?') {
            '&'
        } else {
            '?'
        };
        Ok(format!(
            "{}{sep}response_type=code&client_id={}&redirect_uri={}&scope={}&state={}&nonce={}&code_challenge={}&code_challenge_method=S256",
            p.authorization,
            form_encode(&oidc.client_id),
            form_encode(&oidc.redirect()),
            form_encode("openid profile offline_access"),
            form_encode(&state),
            form_encode(&nonce),
            form_encode(&challenge),
        ))
    }

    /// Finishes the sign-in: the code for tokens, the ID token checked, the person and their tokens returned.
    /// Blocking.
    pub fn finish(&self, code: &str, state: &str) -> Result<Signed, String> {
        let oidc = self.oidc.as_ref().ok_or("sign-in is not configured")?;
        let p = self.discover()?;
        let pending = self
            .pending
            .lock()
            .expect("lock")
            .remove(state)
            .filter(|p| p.expires > Instant::now())
            .ok_or("this sign-in was not started here, or it took too long")?;
        let resp = ureq::post(&p.token)
            .config()
            .timeout_global(Some(Duration::from_secs(20)))
            .build()
            .send_form([
                ("grant_type", "authorization_code"),
                ("code", code),
                ("redirect_uri", &oidc.redirect()),
                ("client_id", &oidc.client_id),
                ("code_verifier", &pending.verifier),
            ])
            .map_err(|e| match e {
                ureq::Error::StatusCode(c) => {
                    format!("the identity provider refused the code ({c})")
                }
                other => format!("the identity provider: {other}"),
            })?;
        let body = resp
            .into_body()
            .read_to_string()
            .map_err(|e| format!("the identity provider: {e}"))?;
        let v: serde_json::Value =
            serde_json::from_str(&body).map_err(|e| format!("the identity provider: {e}"))?;
        let tokens = tokens_of(&v);
        let token = v
            .get("id_token")
            .and_then(|t| t.as_str())
            .ok_or("the identity provider sent no id_token")?;
        let claims = self.verified(&p, token)?;
        let text = |k: &str| claims.get(k).and_then(|x| x.as_str()).unwrap_or("");
        if text("iss").trim_end_matches('/') != oidc.issuer.trim_end_matches('/') {
            return Err("the token is from another issuer".into());
        }
        let aud_ok = match claims.get("aud") {
            Some(serde_json::Value::String(a)) => a == &oidc.client_id,
            Some(serde_json::Value::Array(a)) => {
                a.iter().any(|x| x.as_str() == Some(&oidc.client_id))
            }
            _ => false,
        };
        if !aud_ok {
            return Err("the token is for another client".into());
        }
        if claims
            .get("exp")
            .and_then(|e| e.as_u64())
            .is_none_or(|e| e <= now_secs())
        {
            return Err("the token has expired".into());
        }
        if text("nonce") != pending.nonce {
            return Err("the token answers another sign-in".into());
        }
        let name = text("preferred_username");
        if name.is_empty() {
            return Err("the token names no user".into());
        }
        Ok(Signed {
            name: name.to_owned(),
            account: Some(text("mailbox").to_owned()).filter(|m| !m.is_empty()),
            tokens,
        })
    }

    /// Renews the person's access token with their refresh token (the refresh grant of a public client: no
    /// secret). A refusal that is final is told from a provider that is unwell. Blocking.
    pub fn refresh(&self, refresh_token: &str) -> Result<Tokens, RefreshError> {
        let oidc = self
            .oidc
            .as_ref()
            .ok_or_else(|| RefreshError::Unavailable("sign-in is not configured".into()))?;
        let p = self.discover().map_err(RefreshError::Unavailable)?;
        // an error status is an answer here: its body says whether the grant is gone
        let agent: ureq::Agent = ureq::Agent::config_builder()
            .timeout_global(Some(Duration::from_secs(20)))
            .http_status_as_error(false)
            .build()
            .into();
        let mut resp = agent
            .post(&p.token)
            .send_form([
                ("grant_type", "refresh_token"),
                ("refresh_token", refresh_token),
                ("client_id", &oidc.client_id),
            ])
            .map_err(|e| RefreshError::Unavailable(format!("the identity provider: {e}")))?;
        let status = resp.status().as_u16();
        let body = resp
            .body_mut()
            .read_to_string()
            .map_err(|e| RefreshError::Unavailable(format!("the identity provider: {e}")))?;
        let v: serde_json::Value = serde_json::from_str(&body).unwrap_or(serde_json::Value::Null);
        if status == 200 {
            let t = tokens_of(&v);
            return if t.access.is_some() {
                Ok(t)
            } else {
                Err(RefreshError::Unavailable(
                    "the identity provider sent no access token".into(),
                ))
            };
        }
        let error = v.get("error").and_then(|e| e.as_str()).unwrap_or("");
        // `invalid_grant`: revoked, expired, reused, or the account is disabled; `access_denied`: the person
        // may no longer use this client (Pocket ID checks the user's groups at every refresh)
        if (status == 400 && error == "invalid_grant")
            || (status == 403 && error == "access_denied")
        {
            Err(RefreshError::Rejected(
                "the identity provider no longer accepts your sign-in".into(),
            ))
        } else {
            Err(RefreshError::Unavailable(format!(
                "the identity provider answered {status}{}",
                if error.is_empty() {
                    String::new()
                } else {
                    format!(" ({error})")
                }
            )))
        }
    }

    /// The token's claims, when its signature holds against the provider's keys.
    fn verified(&self, p: &Provider, token: &str) -> Result<serde_json::Value, String> {
        let cached = self.keys.lock().expect("lock").clone();
        let (keys, read_at) = match cached {
            Some(k) => k,
            None => self.read_keys(p)?,
        };
        match jwt::verify(token, &keys) {
            Err(jwt::Refused::NoKey) if read_at.elapsed() >= self.keys_reread => {
                // the provider may have rotated its keys
                let (fresh, _) = self.read_keys(p)?;
                jwt::verify(token, &fresh).map_err(|e| e.to_string())
            }
            other => other.map_err(|e| e.to_string()),
        }
    }

    fn read_keys(&self, p: &Provider) -> Result<(Vec<jwt::Key>, Instant), String> {
        let body = ureq::get(&p.jwks)
            .config()
            .timeout_global(Some(Duration::from_secs(15)))
            .build()
            .call()
            .map_err(|e| format!("the identity provider's keys: {e}"))?
            .into_body()
            .read_to_string()
            .map_err(|e| format!("the identity provider's keys: {e}"))?;
        let doc: serde_json::Value = serde_json::from_str(&body)
            .map_err(|e| format!("the identity provider's keys: {e}"))?;
        let keys = jwt::parse_jwks(&doc);
        if keys.is_empty() {
            return Err("the identity provider publishes no usable signing key".into());
        }
        let got = (keys, Instant::now());
        *self.keys.lock().expect("lock") = Some(got.clone());
        Ok(got)
    }

    /// A session for a user name the record knows; returns the cookie value.
    pub async fn open_session(&self, person: PersonId, name: &str) -> Result<String, String> {
        let token = random_token(32);
        self.rec
            .session_open(&hash(&token), &person, name, self.ttl.as_secs())
            .await
            .map_err(|e| e.to_string())?;
        Ok(token)
    }
}

/// What the record keeps of a cookie value: never the value itself.
fn hash(token: &str) -> String {
    b64::encode_url(&Sha256::digest(token.as_bytes()))
}

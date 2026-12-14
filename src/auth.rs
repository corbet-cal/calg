//! Sign-in (D2, S3): OIDC authorization code with PKCE, as a public client. There is no client secret and no
//! password route. The person is the `preferred_username` of the identity provider (the LLDAP user name); the
//! page's session is a random token in a cookie (HttpOnly, Secure, SameSite=Strict) held in memory.
//!
//! The ID token comes straight from the token endpoint over TLS in answer to our own request (code + PKCE
//! verifier), so its signature is not checked (OpenID Connect Core 3.1.3.7 allows this); its issuer, audience,
//! expiry and nonce are.

use std::{
    collections::HashMap,
    sync::Mutex,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use call::id::PersonId;
use sha2::{Digest, Sha256};

use crate::b64;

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

#[derive(Clone, Debug)]
struct Provider {
    authorization: String,
    token: String,
}

#[derive(Clone, Debug)]
pub struct Session {
    pub person: PersonId,
    pub name: String,
    expires: Instant,
}

struct Pending {
    verifier: String,
    nonce: String,
    expires: Instant,
}

pub struct Auth {
    oidc: Option<Oidc>,
    provider: Mutex<Option<Provider>>,
    sessions: Mutex<HashMap<String, Session>>,
    pending: Mutex<HashMap<String, Pending>>,
    ttl: Duration,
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

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

impl Auth {
    pub fn new(oidc: Option<Oidc>) -> Auth {
        Auth {
            oidc,
            provider: Mutex::new(None),
            sessions: Mutex::new(HashMap::new()),
            pending: Mutex::new(HashMap::new()),
            ttl: Duration::from_secs(8 * 3600),
        }
    }

    pub fn configured(&self) -> bool {
        self.oidc.is_some()
    }

    /// The session behind a cookie value.
    pub fn session(&self, token: &str) -> Option<Session> {
        let mut m = self.sessions.lock().expect("lock");
        match m.get(token) {
            Some(s) if s.expires > Instant::now() => Some(s.clone()),
            Some(_) => {
                m.remove(token);
                None
            }
            None => None,
        }
    }

    /// Signs a person in without the identity provider: for tests and for nothing else (no route calls it).
    pub fn login_as(&self, person: PersonId, name: &str) -> String {
        self.open(person, name)
    }

    fn open(&self, person: PersonId, name: &str) -> String {
        let token = random_token(32);
        let mut m = self.sessions.lock().expect("lock");
        m.retain(|_, s| s.expires > Instant::now());
        m.insert(
            token.clone(),
            Session {
                person,
                name: name.to_owned(),
                expires: Instant::now() + self.ttl,
            },
        );
        token
    }

    pub fn logout(&self, token: &str) {
        self.sessions.lock().expect("lock").remove(token);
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
            .timeout(Duration::from_secs(15))
            .call()
            .map_err(|e| format!("the identity provider: {e}"))?
            .into_string()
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
            form_encode("openid profile"),
            form_encode(&state),
            form_encode(&nonce),
            form_encode(&challenge),
        ))
    }

    /// Finishes the sign-in: the code for a token, the token checked, the user name returned.
    /// Blocking.
    pub fn finish(&self, code: &str, state: &str) -> Result<String, String> {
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
            .timeout(Duration::from_secs(20))
            .send_form(&[
                ("grant_type", "authorization_code"),
                ("code", code),
                ("redirect_uri", &oidc.redirect()),
                ("client_id", &oidc.client_id),
                ("code_verifier", &pending.verifier),
            ])
            .map_err(|e| match e {
                ureq::Error::Status(c, _) => {
                    format!("the identity provider refused the code ({c})")
                }
                other => format!("the identity provider: {other}"),
            })?;
        let body = resp
            .into_string()
            .map_err(|e| format!("the identity provider: {e}"))?;
        let v: serde_json::Value =
            serde_json::from_str(&body).map_err(|e| format!("the identity provider: {e}"))?;
        let token = v
            .get("id_token")
            .and_then(|t| t.as_str())
            .ok_or("the identity provider sent no id_token")?;
        let claims = claims_of(token)?;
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
        Ok(name.to_owned())
    }

    /// A session for a user name the record knows.
    pub fn open_session(&self, person: PersonId, name: &str) -> String {
        self.open(person, name)
    }
}

fn claims_of(jwt: &str) -> Result<serde_json::Value, String> {
    let payload = jwt.split('.').nth(1).ok_or("the token is not a JWT")?;
    let bytes = b64::decode_url(payload).ok_or("the token is not base64")?;
    serde_json::from_slice(&bytes).map_err(|e| format!("the token: {e}"))
}

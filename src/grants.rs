//! The person's own sign-in with the identity provider, kept so that the timer can reach THEIR calendars on our
//! server without them being there. There is no password of the person on our server: calg holds the person's
//! refresh token (sealed at rest) and turns it into short access tokens, which our server (Stalwart) accepts
//! because it takes the same identity provider as its directory.
//!
//! * The refresh token lives in the record, sealed with AES-256-GCM. The key is the first line of the secret file
//!   `grant-key` in the credentials directory (base64 of 32 random bytes, e.g. `openssl rand -base64 32`); the
//!   person's id is the associated data, so a sealed token cannot be moved to another person's row. Without the
//!   key nothing is kept and every person is asked to sign in (never a token in clear).
//! * An access token is cached in memory until shortly before it runs out, then renewed with the refresh token.
//!   The provider rotates the refresh token with every use; the new one is written (sealed) before the access token
//!   is handed out. Renewals of one person never overlap (one gate per person), so a rotated token is never used
//!   twice.
//! * When the provider refuses the refresh (`invalid_grant`: the person's grant was revoked, expired or the
//!   account disabled) the person's row is marked `signin` and no request is made for them until they sign in
//!   again: the page shows it; nothing is deleted. A provider that cannot be reached is not a refusal: the next
//!   run tries again.

use std::{
    collections::HashMap,
    fmt,
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex, OnceLock},
    time::{Duration, Instant},
};

use call::convention::agent::Refusal;
use call::id::PersonId;
use ring::aead::{AES_256_GCM, Aad, LessSafeKey, NONCE_LEN, Nonce, UnboundKey};

use crate::auth::{Auth, RefreshError, Tokens};
use crate::engine::{Bearer, BearerError, Secret};
use crate::record::Record;

/// The format of a sealed value: a version byte, the nonce, the ciphertext with its tag.
const SEALED_V1: u8 = 1;

pub struct Sealer {
    key: LessSafeKey,
}

impl Sealer {
    /// From the text of a key file: base64 (either alphabet, padding or none) of exactly 32 bytes.
    pub fn from_text(text: &str) -> Result<Sealer, String> {
        let url: String = text
            .trim()
            .trim_end_matches('=')
            .chars()
            .map(|c| match c {
                '+' => '-',
                '/' => '_',
                c => c,
            })
            .collect();
        let bytes = crate::b64::decode_url(&url).ok_or("the key is not base64")?;
        if bytes.len() != 32 {
            return Err(format!(
                "the key must be 32 bytes (base64 of 32 random bytes), not {}",
                bytes.len()
            ));
        }
        let key = UnboundKey::new(&AES_256_GCM, &bytes).map_err(|_| "the key is not usable")?;
        Ok(Sealer {
            key: LessSafeKey::new(key),
        })
    }

    pub fn seal(&self, aad: &str, plain: &[u8]) -> Result<Vec<u8>, String> {
        let mut nonce = [0u8; NONCE_LEN];
        getrandom::fill(&mut nonce).map_err(|_| "no randomness for a nonce")?;
        let mut buf = plain.to_vec();
        self.key
            .seal_in_place_append_tag(
                Nonce::assume_unique_for_key(nonce),
                Aad::from(aad.as_bytes()),
                &mut buf,
            )
            .map_err(|_| "sealing failed")?;
        let mut out = Vec::with_capacity(1 + NONCE_LEN + buf.len());
        out.push(SEALED_V1);
        out.extend_from_slice(&nonce);
        out.extend_from_slice(&buf);
        Ok(out)
    }

    pub fn open(&self, aad: &str, sealed: &[u8]) -> Result<Vec<u8>, String> {
        if sealed.len() < 1 + NONCE_LEN + AES_256_GCM.tag_len() || sealed[0] != SEALED_V1 {
            return Err("the kept sign-in is not in a known format".into());
        }
        let mut nonce = [0u8; NONCE_LEN];
        nonce.copy_from_slice(&sealed[1..1 + NONCE_LEN]);
        let mut buf = sealed[1 + NONCE_LEN..].to_vec();
        let plain = self
            .key
            .open_in_place(
                Nonce::assume_unique_for_key(nonce),
                Aad::from(aad.as_bytes()),
                &mut buf,
            )
            .map_err(|_| "the kept sign-in cannot be opened (another key, or another person)")?;
        Ok(plain.to_vec())
    }
}

/// A rotated refresh token the record could not take yet: (the sealed one it replaces, the new sealed one).
type Unsaved = (Vec<u8>, Vec<u8>);

struct Cached {
    token: String,
    until: Instant,
}

pub struct Grants {
    rec: Record,
    auth: Arc<Auth>,
    key_file: std::path::PathBuf,
    sealer: OnceLock<Sealer>,
    cache: Mutex<HashMap<PersonId, Cached>>,
    gates: Mutex<HashMap<PersonId, Arc<tokio::sync::Mutex<()>>>>,
    unsaved: Mutex<HashMap<PersonId, Unsaved>>,
    /// An access token is renewed when less than this is left of it.
    margin: Duration,
}

impl Grants {
    pub fn new(rec: Record, auth: Arc<Auth>, key_file: std::path::PathBuf) -> Grants {
        Grants {
            rec,
            auth,
            key_file,
            sealer: OnceLock::new(),
            cache: Mutex::new(HashMap::new()),
            gates: Mutex::new(HashMap::new()),
            unsaved: Mutex::new(HashMap::new()),
            margin: Duration::from_secs(120),
        }
    }

    /// Renew an access token when less than `margin` is left of it (default two minutes).
    pub fn margin(mut self, margin: Duration) -> Grants {
        self.margin = margin;
        self
    }

    fn sealer(&self) -> Result<&Sealer, String> {
        if let Some(s) = self.sealer.get() {
            return Ok(s);
        }
        let text = std::fs::read_to_string(&self.key_file).map_err(|_| {
            format!(
                "the key file {} cannot be read: no sign-in can be kept",
                self.key_file.display()
            )
        })?;
        let s = Sealer::from_text(text.lines().next().unwrap_or(""))
            .map_err(|e| format!("the key file {}: {e}", self.key_file.display()))?;
        Ok(self.sealer.get_or_init(|| s))
    }

    /// What is wrong with the key file, if anything (said once at the start: without a key no sign-in is kept).
    pub fn key_problem(&self) -> Option<String> {
        self.sealer().err()
    }

    fn gate(&self, person: &PersonId) -> Arc<tokio::sync::Mutex<()>> {
        self.gates
            .lock()
            .expect("lock")
            .entry(*person)
            .or_default()
            .clone()
    }

    /// Forgets the cached access token of a person (a server turned it down).
    pub fn invalidate(&self, person: &PersonId) {
        self.cache.lock().expect("lock").remove(person);
    }

    /// Keeps the tokens of a fresh sign-in: the refresh token sealed in the record, the access token in memory.
    /// A provider that sent no refresh token leaves the earlier one as it is (and says so).
    pub async fn keep(
        &self,
        person: &PersonId,
        account: Option<&str>,
        tokens: &Tokens,
    ) -> Result<(), String> {
        let gate = self.gate(person);
        let _turn = gate.lock().await;
        self.unsaved.lock().expect("lock").remove(person);
        let Some(refresh) = &tokens.refresh else {
            return Err(
                "the identity provider sent no refresh token: the sync cannot continue without you"
                    .into(),
            );
        };
        let sealed = self
            .sealer()?
            .seal(&person.to_string(), refresh.as_bytes())?;
        self.rec
            .grant_put(person, &sealed, account)
            .await
            .map_err(|e| e.reason)?;
        match &tokens.access {
            Some(a) => self.cache_token(person, a, tokens.expires_in),
            None => self.invalidate(person),
        }
        Ok(())
    }

    fn cache_token(&self, person: &PersonId, token: &str, expires_in: u64) {
        self.cache.lock().expect("lock").insert(
            *person,
            Cached {
                token: token.to_owned(),
                until: Instant::now() + Duration::from_secs(expires_in),
            },
        );
    }

    /// Why the person has to sign in again, or `None` when their sign-in is kept and not refused.
    pub async fn needs_signin(&self, person: &PersonId) -> Option<String> {
        match self.rec.grant_get(person).await {
            Ok(Some(g)) if g.ok => None,
            Ok(Some(g)) => Some(
                g.reason
                    .unwrap_or_else(|| "the identity provider refused your sign-in".into()),
            ),
            Ok(None) => Some("your sign-in has not been kept yet".into()),
            // an unreadable record is not a reason to ask anybody to sign in
            Err(_) => None,
        }
    }

    /// An access token for the person, renewed when needed.
    pub async fn access(&self, person: &PersonId) -> Result<Secret, BearerError> {
        let gate = self.gate(person);
        let _turn = gate.lock().await;
        if let Some(c) = self.cache.lock().expect("lock").get(person)
            && c.until > Instant::now() + self.margin
        {
            return Ok(Secret::new(c.token.clone()));
        }
        let unavailable = |e: Refusal| BearerError::Unavailable(e.reason);
        let row = self
            .rec
            .grant_get(person)
            .await
            .map_err(unavailable)?
            .ok_or_else(|| BearerError::SignIn("your sign-in has not been kept yet".into()))?;
        if !row.ok {
            return Err(BearerError::SignIn(row.reason.unwrap_or_else(|| {
                "the identity provider refused your sign-in".into()
            })));
        }
        let aad = person.to_string();
        let sealer = self.sealer().map_err(BearerError::Unavailable)?;
        // a rotated token that the record could not take last time goes first
        let mut sealed = row.sealed.clone();
        let pending = self.unsaved.lock().expect("lock").get(person).cloned();
        if let Some((old, new)) = pending {
            if old == row.sealed {
                if self
                    .rec
                    .grant_rotate(person, &old, &new)
                    .await
                    .map_err(unavailable)?
                {
                    sealed = new;
                }
                self.unsaved.lock().expect("lock").remove(person);
            } else {
                // a sign-in replaced the row in between
                self.unsaved.lock().expect("lock").remove(person);
            }
        }
        let refresh = match sealer.open(&aad, &sealed) {
            Ok(p) => String::from_utf8_lossy(&p).into_owned(),
            Err(why) => {
                self.rec
                    .grant_signin(person, &sealed, &why)
                    .await
                    .map_err(unavailable)?;
                return Err(BearerError::SignIn(why));
            }
        };
        let auth = self.auth.clone();
        let sent = refresh.clone();
        let result = tokio::task::spawn_blocking(move || auth.refresh(&sent))
            .await
            .map_err(|e| BearerError::Unavailable(e.to_string()))?;
        match result {
            Ok(t) => {
                if let Some(next) = t.refresh.as_ref().filter(|n| **n != refresh) {
                    let new = sealer
                        .seal(&aad, next.as_bytes())
                        .map_err(BearerError::Unavailable)?;
                    // the provider has rotated: the record takes the new token before anything else happens
                    let mut saved = false;
                    for attempt in 0..3 {
                        match self.rec.grant_rotate(person, &sealed, &new).await {
                            Ok(done) => {
                                saved = true;
                                if !done {
                                    // a sign-in replaced the row while we renewed: theirs is newer, ours is dropped
                                    self.invalidate(person);
                                    return Err(BearerError::Unavailable(
                                        "the sign-in changed while it was renewed; the next run uses the new one".into(),
                                    ));
                                }
                                break;
                            }
                            Err(_) if attempt < 2 => {
                                tokio::time::sleep(Duration::from_millis(300)).await
                            }
                            Err(_) => {}
                        }
                    }
                    if !saved {
                        self.unsaved
                            .lock()
                            .expect("lock")
                            .insert(*person, (sealed.clone(), new));
                    }
                }
                let Some(access) = t.access else {
                    return Err(BearerError::Unavailable(
                        "the identity provider sent no access token".into(),
                    ));
                };
                self.cache_token(person, &access, t.expires_in);
                Ok(Secret::new(access))
            }
            Err(RefreshError::Rejected(why)) => {
                self.invalidate(person);
                self.rec
                    .grant_signin(person, &sealed, &why)
                    .await
                    .map_err(unavailable)?;
                Err(BearerError::SignIn(why))
            }
            Err(RefreshError::Unavailable(why)) => Err(BearerError::Unavailable(why)),
        }
    }
}

/// The bearer source of one person's requests to our server.
pub struct PersonBearer {
    pub grants: Arc<Grants>,
    pub person: PersonId,
}

impl fmt::Debug for PersonBearer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "PersonBearer({})", self.person)
    }
}

impl Bearer for PersonBearer {
    fn token(&self) -> Pin<Box<dyn Future<Output = Result<Secret, BearerError>> + Send + '_>> {
        Box::pin(self.grants.access(&self.person))
    }
    fn rejected(&self) {
        self.grants.invalidate(&self.person);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key() -> Sealer {
        Sealer::from_text("AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8=").expect("key")
    }

    #[test]
    fn a_sealed_token_opens_only_for_its_person_and_its_key() {
        let k = key();
        let sealed = k.seal("person-a", b"refresh-token-1").expect("seal");
        assert!(
            !sealed.windows(15).any(|w| w == b"refresh-token-1"),
            "the token is not in clear"
        );
        assert_eq!(
            k.open("person-a", &sealed).expect("open"),
            b"refresh-token-1"
        );
        assert!(k.open("person-b", &sealed).is_err(), "another person's row");
        let other = Sealer::from_text("AQECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8=").expect("key");
        assert!(other.open("person-a", &sealed).is_err(), "another key");
        let mut bent = sealed.clone();
        *bent.last_mut().expect("byte") ^= 1;
        assert!(k.open("person-a", &bent).is_err(), "a changed byte");
        assert!(k.open("person-a", &sealed[..10]).is_err(), "cut short");
    }

    #[test]
    fn two_seals_of_one_token_differ() {
        let k = key();
        assert_ne!(
            k.seal("p", b"same").expect("seal"),
            k.seal("p", b"same").expect("seal")
        );
    }

    #[test]
    fn the_key_text_is_checked() {
        assert!(Sealer::from_text("").is_err());
        assert!(Sealer::from_text("c2hvcnQ=").is_err(), "too short");
        assert!(Sealer::from_text("not base64 at all!!").is_err());
        // either alphabet, with or without padding
        let a = Sealer::from_text("-__7__v_-__7__v_-__7__v_-__7__v_-__7__v_-_8").expect("url");
        let b = Sealer::from_text("+//7//v/+//7//v/+//7//v/+//7//v/+//7//v/+/8=").expect("std");
        let sealed = a.seal("p", b"x").expect("seal");
        assert_eq!(b.open("p", &sealed).expect("open"), b"x");
    }
}

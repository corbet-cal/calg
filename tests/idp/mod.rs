//! An identity provider of our own for the sign-in tests: discovery, authorization with PKCE, a token endpoint that
//! signs REAL ID tokens (RS256, ES256 or EdDSA) and a JWKS. A `Mode` makes it send a token that is wrong in one
//! named way. The RSA keys below are throwaway keys made for these tests; they protect nothing.
//!
//! It also behaves the way Pocket ID 2.19 does where calg depends on it (read from its source, backend/internal/oidc):
//! the authorization-code answer carries a JWT access token (RFC 9068: header `typ: at+jwt`, claims `iss sub aud
//! client_id scope scp iat exp jti`, the audience being the client AND, when an identity scope was granted, the
//! issuer itself), a refresh token (a public client gets one), the refresh grant rotates it with every use (a token
//! used a second time ends the grant) and the `mailbox` claim is in the ID token and in `/userinfo` (scope `profile`),
//! NOT in the access token. `/userinfo` takes the access token as a bearer.
#![allow(dead_code)]
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

use axum::{
    Form, Json, Router,
    extract::{Query, State},
    response::Redirect,
    routing::{get, post},
};
use calg::b64;
use ring::{
    hmac, rand,
    signature::{self, EcdsaKeyPair, Ed25519KeyPair, KeyPair, RsaKeyPair},
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

const RSA_A: &str = "MIIEvAIBADANBgkqhkiG9w0BAQEFAASCBKYwggSiAgEAAoIBAQC3BhXSmav/N5F+6Oxw50OtdwkEck2n05KjhmrBdAEJOHqLZHWT894guZHlAJRRE2Lvk1DcfFaiqcEME3dLTg5S2qZtSScT9RcJxpvx0z325xpc4+VG15y10pVqA6hvP1Rp/4kAICrGi2N9dqs64OKJ/T5m6Avkhjkxvnl3eLFVH2+FPendh7q8LiYT9TsKsI7b4zr8LNU8s2v+a5SNN7WRQAnMwZfr10WMqPPCVDn+SRFF7O2grLqogYOO8OA9SjKm4dTmu+ZQw+3QOk/htJP9YzP5cvPJvvRdpg1QHvr/dXX77B7VsAvZ+IoMcSKNgm+l3k+cwHGbcTUI7n5XNLCFAgMBAAECggEAAlpTLH5qPiEuPyXqaDco4RF/La30fpxTLcP8GlmN69rshF85vbmsWNpZ3EpKHdK0emT37KWyjWvGPgwABBlQSNNjwVLn7DNB5Q/HEHBJQyPMbHZHi8YYzyOSZSb/4tI7GRO+ZKCFPEEteb7tS5f5gZGeXD9Oa9Un5hJPSHBmQzRbLkhzh4M+mJ9ndSu3R1WVzQw9Hx4ZRWplUItp2/sNYIy92HlOL92d8QZPzqpLAnRaDfy8hw9zjC8GvOFGc4dvLpE0BTFLQAKuw/xQl5LAcbeJcIiSyi0rn/Vm5IIzes6GT+kl4EVLAv0HH5yXHZCWuyFvHE29i+CUnhxqzZkQDwKBgQDhTaKtYgecCt2l21cdGCrb1K4Nrf93M3uBwnnr2Koy6hePf+u3RW7xNSpBgZ+jwvNQ8UzKQ6jNSjmSCmlN7JHQB8nQR4Lw66+lx91OQb9arVomyyEsGPlM6QQeESKhSAXVCSfo+b9AgxuKN3OEmQW3rLXuGn0zFksTpFCUiCZyQwKBgQDP9cf12LOXNmdq7an7mJ8uqGRgF98oZpqZRjSwVXjkKQVp+nG1JXrFfFYusH6ZWNntMs8UYlbY+AKwEJqdKWfMg+74f9RmL3gDw/iOzPntqWAPIncOadVc+KaJogPMa59MV/aQSBABfgyE4RR9PkMzHvAYDhUaeivnwPqdsBpZlwKBgFBZK4bBywzvIxSfIHYTxFUZh+kBAHY2OfmQrYJahngZ28UlTZ7SeDo1R5iM7a2tPLDFHSmU74Im0lkutVdA4s9Zt7M7jYr1wnJQ0K+z6tYftGLZVj8vuNig0QMYAU2bLdlHpqADUR1kpFGqbNwA5nUWdtsvPy8U6DldBA+0bmGZAoGARPZngiKDo8B52R7JQNLi7tEOwEMKUNZ9rBh4/oTJmzfzQKq5rG2qYfUSi1ciFG4/joZL36Gg1UChe4t2CmohrtONmsChSeWx8eW59nkI5IRHg51VR+VWyQb4Cyo8Aj0qTWHaNQyAqk4HjsUpS0Mre7dlvURmQSqEhs0bDtHIWy8CgYBXaEgsKWRDJhCQp4e+GpRCQ+wjIN8m0mp6nXg3LfnWqcK+uEMhZvT6hYUtetM8bH4VPop1khpuqjUy7ZjwFA4kdH7Rh1JjQ0h0zoimxpdI61EK2sMdAWmpIQ3EFdgBBLOXaST+5+wuNIwXbLdfSTNLeJHGHIYOen4l3WNir/ZGoA==";
const RSA_A_N: &str = "twYV0pmr_zeRfujscOdDrXcJBHJNp9OSo4ZqwXQBCTh6i2R1k_PeILmR5QCUURNi75NQ3HxWoqnBDBN3S04OUtqmbUknE_UXCcab8dM99ucaXOPlRtectdKVagOobz9Uaf-JACAqxotjfXarOuDiif0-ZugL5IY5Mb55d3ixVR9vhT3p3Ye6vC4mE_U7CrCO2-M6_CzVPLNr_muUjTe1kUAJzMGX69dFjKjzwlQ5_kkRReztoKy6qIGDjvDgPUoypuHU5rvmUMPt0DpP4bST_WMz-XLzyb70XaYNUB76_3V1--we1bAL2fiKDHEijYJvpd5PnMBxm3E1CO5-VzSwhQ";
const RSA_B: &str = "MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQChLd+myb89PPAMGi2DFkwp7fxWQW32qnE9DNcK5yTnCnU0Bh21g7U7sgd2EzaEEG/3L3Z1ALpy0x6rQZdZ5aOtenR71AEK/8q2ScePN8W8D0QXxgVE071wE2ttzqHx09MdiCSmYOYZO87gGqgUo2k9gMHsWzfsHluZvQc4u7quSaACbeISrbYskTBe9ycN4Hji8evvWgbOEyk+cZSf+Fnqtsn21xq0IyXJGHH1Urs5plram2nhgEdOCWLINowH4tiKKZ0EAnOXzUZVCauAonhGXxVWsUL6fyydEwslk7DnBQX/SPNkFsJMBuFdxX60BorfhboqvUIFJkuPSx9KtkGvAgMBAAECggEABYEJiCqPi0nPcLpcH4PdafkkitWFKc08PLd5iHfIPNOQmQw0a4Rp5fX4Z0HUtMHS8P//7ZLuywkGnRaKUpmS81OhMrFUr8l4ZK00UWG4MOnci2tJtsX8TB19p6xMv3NaXEHP7paUhPwT3ndKkhnaeC0zchzTVg7bVe6slnVitJzlIoiDjy+CXWBlhcr/uN3fmb/KBewyKUUN/7NTZw+wZ+Bq6YkesXPH1Ypt6ZI2t73yvpVGC60sTNnHfi7gb+fKfK0qFQMbNycEWMpWykCNd1emb0sUkov9V3HtrvHBsmGLsz0FVptiLcMqCRrvuDblCnDDY/cUwQyVcUBpnsqJkQKBgQDXE2iGBsD7cOhFrfhU9WplKzHCKewaYqj3j8xc3uvf58FQCUzowSUE2eljCqS9mSf/SFLTforZ9oEaQNvInVDSqf4gxoiwrO3pL1STfDwLRLdGd+Chyi4BvN4rsFTcqUhjQ1ZGN6n4e9w9W3q6J8YoAYaoNq7vOU2HZiD4OOoRCwKBgQC/2RlAoLxHyUyeB6RH7i8aZTt/0ubvrv5LrR8HcCqB1vCU7cPSBteMFDcgwtu2e5WjHhA8mQoFBHpJ59sJGnkKoGGeTroFdiuaezDo0l+YQdBTrl629w8QZwn2dukxkN58Nc2MgE2Vv/+naOayzOy9T0NDvj1ecu3B5FHcH0cAbQKBgBx2bBG4mRdtdL+r6z5LEB59XeNlKuK/Bb9lX1U3Bx4ljHasFGqFDQIcWH+L7AtPVnS5PITSrUt1DNbNmIhvEUAf0QrDW1mOORnv8pBmE4gmOt7vhGHE4NvIA9riRgjBuluwkJ1QRoUk1xujnJVAKEApG4ntWq879R+jC1/uIEPLAoGADswxDXIYc7UMKthODJpLmc6bI0XiODSYOsAUt58oODGbBvG7+/Q5Jf3dLrK4/b9UkGteNz5arn5k7FRs6avYEEDEptBNuuQdguHjqOGpK/ZPmlTFy3kM+WfpNdCANimFb7E6tI6k7VsM3h3SRZJW5Fc7yfrfgux8eEsjIUZsVJUCgYEAtsUDSvOR0Ny9A4IBdz3Vy6nN6Z07tJcJZlKG7c9l8IExOcKAcfh/Eqa7OXIBP/YopsaKpvexjUz/nw+4GNjqS1D88u9KWzq1ezxopXrN7Zf7rftNZ8gO8v3ZLe1wU6cpJf0OCDrSI0i8BkoGQRuBlF0eeX0/pclVwk9gW1WAsHA=";
const RSA_B_N: &str = "oS3fpsm_PTzwDBotgxZMKe38VkFt9qpxPQzXCuck5wp1NAYdtYO1O7IHdhM2hBBv9y92dQC6ctMeq0GXWeWjrXp0e9QBCv_KtknHjzfFvA9EF8YFRNO9cBNrbc6h8dPTHYgkpmDmGTvO4BqoFKNpPYDB7Fs37B5bmb0HOLu6rkmgAm3iEq22LJEwXvcnDeB44vHr71oGzhMpPnGUn_hZ6rbJ9tcatCMlyRhx9VK7OaZa2ptp4YBHTgliyDaMB-LYiimdBAJzl81GVQmrgKJ4Rl8VVrFC-n8snRMLJZOw5wUF_0jzZBbCTAbhXcV-tAaK34W6Kr1CBSZLj0sfSrZBrw";

fn der(b64text: &str) -> Vec<u8> {
    use std::io::Write;
    // standard base64, decoded without another dependency
    let mut out = Vec::new();
    let mut acc = 0u32;
    let mut bits = 0;
    for c in b64text.bytes() {
        let v = match c {
            b'A'..=b'Z' => c - b'A',
            b'a'..=b'z' => c - b'a' + 26,
            b'0'..=b'9' => c - b'0' + 52,
            b'+' => 62,
            b'/' => 63,
            _ => continue,
        };
        acc = (acc << 6) | u32::from(v);
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.write_all(&[(acc >> bits) as u8]).expect("vec");
            acc &= (1 << bits) - 1;
        }
    }
    out
}

pub enum Kind {
    Rsa(RsaKeyPair, String),
    Es256(EcdsaKeyPair),
    Ed(Ed25519KeyPair),
}

/// A signing key with the name it is published under.
pub struct Signer {
    pub kid: String,
    pub kind: Kind,
}

impl Signer {
    pub fn rsa_a(kid: &str) -> Arc<Signer> {
        Arc::new(Signer {
            kid: kid.into(),
            kind: Kind::Rsa(
                RsaKeyPair::from_pkcs8(&der(RSA_A)).expect("key a"),
                RSA_A_N.into(),
            ),
        })
    }
    pub fn rsa_b(kid: &str) -> Arc<Signer> {
        Arc::new(Signer {
            kid: kid.into(),
            kind: Kind::Rsa(
                RsaKeyPair::from_pkcs8(&der(RSA_B)).expect("key b"),
                RSA_B_N.into(),
            ),
        })
    }
    pub fn es256(kid: &str) -> Arc<Signer> {
        let rng = rand::SystemRandom::new();
        let pkcs8 = EcdsaKeyPair::generate_pkcs8(&signature::ECDSA_P256_SHA256_FIXED_SIGNING, &rng)
            .expect("generate");
        let pair = EcdsaKeyPair::from_pkcs8(
            &signature::ECDSA_P256_SHA256_FIXED_SIGNING,
            pkcs8.as_ref(),
            &rng,
        )
        .expect("key");
        Arc::new(Signer {
            kid: kid.into(),
            kind: Kind::Es256(pair),
        })
    }
    pub fn ed(kid: &str) -> Arc<Signer> {
        let rng = rand::SystemRandom::new();
        let pkcs8 = Ed25519KeyPair::generate_pkcs8(&rng).expect("generate");
        let pair = Ed25519KeyPair::from_pkcs8(pkcs8.as_ref()).expect("key");
        Arc::new(Signer {
            kid: kid.into(),
            kind: Kind::Ed(pair),
        })
    }
    pub fn alg(&self) -> &'static str {
        match self.kind {
            Kind::Rsa(..) => "RS256",
            Kind::Es256(_) => "ES256",
            Kind::Ed(_) => "EdDSA",
        }
    }
    pub fn sign(&self, message: &[u8]) -> Vec<u8> {
        let rng = rand::SystemRandom::new();
        match &self.kind {
            Kind::Rsa(k, _) => {
                let mut sig = vec![0u8; k.public().modulus_len()];
                k.sign(&signature::RSA_PKCS1_SHA256, &rng, message, &mut sig)
                    .expect("sign");
                sig
            }
            Kind::Es256(k) => k.sign(&rng, message).expect("sign").as_ref().to_vec(),
            Kind::Ed(k) => k.sign(message).as_ref().to_vec(),
        }
    }
    pub fn jwk(&self) -> Value {
        match &self.kind {
            Kind::Rsa(_, n) => {
                json!({"kty": "RSA", "use": "sig", "alg": "RS256", "kid": self.kid, "n": n, "e": "AQAB"})
            }
            Kind::Es256(k) => {
                let p = k.public_key().as_ref();
                json!({"kty": "EC", "crv": "P-256", "use": "sig", "kid": self.kid,
                    "x": b64::encode_url(&p[1..33]), "y": b64::encode_url(&p[33..65])})
            }
            Kind::Ed(k) => json!({"kty": "OKP", "crv": "Ed25519", "use": "sig", "kid": self.kid,
                "x": b64::encode_url(k.public_key().as_ref())}),
        }
    }
}

/// What is wrong with the next ID tokens (`Good` is nothing).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    Good,
    /// Signed by another key than the one published under the `kid`.
    WrongSignature,
    WrongAudience,
    WrongIssuer,
    Expired,
    WrongNonce,
    /// `alg: none`, no signature.
    Unsigned,
    /// HS256 with the public modulus as the secret (the classic confusion).
    Hmac,
    /// The `kid` names no published key.
    UnknownKid,
    /// The payload was changed after signing.
    Tampered,
}

struct Code {
    challenge: String,
    nonce: String,
    client: String,
    scope: String,
}

/// What the person granted a client: kept as long as nobody revokes it.
struct Grant {
    client: String,
    scope: String,
    /// The refresh token that is valid now.
    current: String,
    live: bool,
}

struct State_ {
    mode: Mode,
    signer: Arc<Signer>,
    published: Vec<Arc<Signer>>,
    codes: HashMap<String, Code>,
    /// Seconds an access token holds.
    access_ttl: u64,
    grants: Vec<Grant>,
    /// Every refresh token ever handed out, and the grant it belongs to.
    refresh_owner: HashMap<String, usize>,
    /// Answers that the token endpoint gives to the refresh grant in place of the real one (a down provider).
    refresh_fail: Option<u16>,
    /// How many refresh grants were asked for.
    refreshes: usize,
    /// How many refresh grants ended in a refusal.
    refusals: usize,
    /// Access tokens by their `jti`: the claims of the token and whether it was revoked.
    issued: HashMap<String, Value>,
    /// Whether a public client gets a refresh token at all (Pocket ID: yes).
    refresh_tokens: bool,
}

#[derive(Clone)]
pub struct Idp {
    pub base: String,
    user: String,
    mailbox: Option<String>,
    st: Arc<Mutex<State_>>,
}

impl Idp {
    pub fn set_mode(&self, m: Mode) {
        self.st.lock().expect("lock").mode = m;
    }
    /// Seconds an access token holds from now on (default 3600, Pocket ID's default).
    pub fn access_ttl(&self, secs: u64) {
        self.st.lock().expect("lock").access_ttl = secs;
    }
    /// The seconds an access token holds now.
    pub fn access_ttl_now(&self) -> u64 {
        self.st.lock().expect("lock").access_ttl
    }
    /// Revokes every grant (the person took the app's access away, or an administrator disabled the account).
    pub fn revoke_all(&self) {
        for g in &mut self.st.lock().expect("lock").grants {
            g.live = false;
        }
    }
    /// The refresh grant answers with this status and no body (a provider that is down); `None` ends it.
    pub fn refresh_fails_with(&self, status: Option<u16>) {
        self.st.lock().expect("lock").refresh_fail = status;
    }
    /// The authorization-code answer carries no refresh token.
    pub fn no_refresh_tokens(&self) {
        self.st.lock().expect("lock").refresh_tokens = false;
    }
    /// (refresh grants asked for, refusals among them).
    pub fn refresh_counts(&self) -> (usize, usize) {
        let st = self.st.lock().expect("lock");
        (st.refreshes, st.refusals)
    }
    /// The tokens a finished sign-in of `client` for `scope` leaves (a shortcut for tests that need a signed-in
    /// person without a browser round trip): (access token, refresh token).
    pub fn issue(&self, client: &str, scope: &str) -> (String, Option<String>) {
        let mut st = self.st.lock().expect("lock");
        let access = access_token(self, &mut st, client, scope);
        if !st.refresh_tokens {
            return (access, None);
        }
        let rt = format!("rt-{}", random_text(18));
        let idx = st.grants.len();
        st.grants.push(Grant {
            client: client.to_owned(),
            scope: scope.to_owned(),
            current: rt.clone(),
            live: true,
        });
        st.refresh_owner.insert(rt.clone(), idx);
        (access, Some(rt))
    }
    /// The refresh token that is valid now, of the grant of the first client that signed in.
    pub fn current_refresh_token(&self) -> Option<String> {
        self.st
            .lock()
            .expect("lock")
            .grants
            .iter()
            .rev()
            .find(|g| g.live)
            .map(|g| g.current.clone())
    }
    /// Signs with `s` and publishes exactly the keys of `published`.
    pub fn keys(&self, s: Arc<Signer>, published: Vec<Arc<Signer>>) {
        let mut st = self.st.lock().expect("lock");
        st.signer = s;
        st.published = published;
    }
}

async fn config(State(s): State<Idp>) -> Json<Value> {
    Json(json!({
        "issuer": s.base,
        "authorization_endpoint": format!("{}/authorize", s.base),
        "token_endpoint": format!("{}/token", s.base),
        "userinfo_endpoint": format!("{}/userinfo", s.base),
        "jwks_uri": format!("{}/jwks", s.base),
    }))
}

async fn jwks(State(s): State<Idp>) -> Json<Value> {
    let st = s.st.lock().expect("lock");
    Json(json!({ "keys": st.published.iter().map(|k| k.jwk()).collect::<Vec<_>>() }))
}

async fn authorize(State(s): State<Idp>, Query(q): Query<HashMap<String, String>>) -> Redirect {
    assert_eq!(q["response_type"], "code");
    assert_eq!(q["code_challenge_method"], "S256", "PKCE with S256");
    let mut st = s.st.lock().expect("lock");
    let code = format!("code{}", st.codes.len());
    st.codes.insert(
        code.clone(),
        Code {
            challenge: q["code_challenge"].clone(),
            nonce: q["nonce"].clone(),
            client: q["client_id"].clone(),
            scope: q.get("scope").cloned().unwrap_or_default(),
        },
    );
    Redirect::to(&format!(
        "{}?code={code}&state={}",
        q["redirect_uri"], q["state"]
    ))
}

fn part(v: &Value) -> String {
    b64::encode_url(v.to_string().as_bytes())
}

fn now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

fn random_text(n: usize) -> String {
    let mut b = vec![0u8; n];
    getrandom::fill(&mut b).expect("randomness");
    b64::encode_url(&b)
}

fn signed(signer: &Signer, header: &Value, claims: &Value) -> String {
    let msg = format!("{}.{}", part(header), part(claims));
    format!("{msg}.{}", b64::encode_url(&signer.sign(msg.as_bytes())))
}

/// An access token the way Pocket ID makes it (RFC 9068).
fn access_token(s: &Idp, st: &mut State_, client: &str, scope: &str) -> String {
    let mut aud = vec![client.to_owned()];
    let identity = scope
        .split_whitespace()
        .any(|x| matches!(x, "openid" | "profile" | "email" | "groups"));
    if identity {
        aud.push(s.base.clone());
    }
    let scopes: Vec<&str> = scope.split_whitespace().collect();
    let jti = random_text(12);
    let claims = json!({
        "iss": s.base, "sub": "1", "aud": aud, "client_id": client,
        "scope": scope, "scp": scopes,
        "iat": now(), "exp": now() + st.access_ttl, "jti": jti,
    });
    let header = json!({"alg": st.signer.alg(), "typ": "at+jwt", "kid": st.signer.kid});
    st.issued.insert(jti, claims.clone());
    signed(&st.signer, &header, &claims)
}

fn bad(code: u16, error: &str) -> (axum::http::StatusCode, Json<Value>) {
    (
        axum::http::StatusCode::from_u16(code).expect("status"),
        Json(json!({ "error": error })),
    )
}

async fn token(
    State(s): State<Idp>,
    Form(f): Form<HashMap<String, String>>,
) -> Result<Json<Value>, (axum::http::StatusCode, Json<Value>)> {
    assert!(
        !f.contains_key("client_secret"),
        "a public client sends no secret"
    );
    let mut st = s.st.lock().expect("lock");
    if f["grant_type"] == "refresh_token" {
        st.refreshes += 1;
        if let Some(code) = st.refresh_fail {
            return Err((
                axum::http::StatusCode::from_u16(code).expect("status"),
                Json(Value::Null),
            ));
        }
        let presented = f["refresh_token"].clone();
        let refused = |st: &mut State_| {
            st.refusals += 1;
            bad(400, "invalid_grant")
        };
        let Some(&idx) = st.refresh_owner.get(&presented) else {
            return Err(refused(&mut st));
        };
        if !st.grants[idx].live || st.grants[idx].client != f["client_id"] {
            return Err(refused(&mut st));
        }
        if st.grants[idx].current != presented {
            // a token that was already used: the whole grant ends (Pocket ID waits a minute first; the tests never reuse)
            st.grants[idx].live = false;
            return Err(refused(&mut st));
        }
        let next = format!("rt-{}", random_text(18));
        st.grants[idx].current = next.clone();
        st.refresh_owner.insert(next.clone(), idx);
        let (client, scope) = (st.grants[idx].client.clone(), st.grants[idx].scope.clone());
        let access = access_token(&s, &mut st, &client, &scope);
        return Ok(Json(json!({
            "access_token": access, "token_type": "bearer", "expires_in": st.access_ttl,
            "refresh_token": next, "scope": scope,
        })));
    }
    let code = st
        .codes
        .remove(&f["code"])
        .ok_or(bad(400, "invalid_grant"))?;
    if b64::encode_url(&Sha256::digest(f["code_verifier"].as_bytes())) != code.challenge
        || f["client_id"] != code.client
    {
        return Err(bad(400, "invalid_grant"));
    }
    let (nonce, client) = (code.nonce.clone(), code.client.clone());
    let mode = st.mode;
    let mut claims = json!({
        "iss": s.base, "aud": client, "exp": 4_000_000_000u64, "nonce": nonce,
        "preferred_username": s.user, "sub": "1",
    });
    // the custom claim is released with the profile scope (Pocket ID: claims_service.go)
    if code.scope.split_whitespace().any(|x| x == "profile")
        && let Some(m) = &s.mailbox
    {
        claims["mailbox"] = json!(m);
    }
    match mode {
        Mode::WrongAudience => claims["aud"] = json!("another-client"),
        Mode::WrongIssuer => claims["iss"] = json!("https://elsewhere.example"),
        Mode::Expired => claims["exp"] = json!(1_000_000_000u64),
        Mode::WrongNonce => claims["nonce"] = json!("not-the-nonce"),
        _ => {}
    }
    let signer = st.signer.clone();
    let mut header = json!({"alg": signer.alg(), "typ": "JWT", "kid": signer.kid});
    let jwt = match mode {
        Mode::Unsigned => {
            format!("{}.{}.", part(&json!({"alg": "none"})), part(&claims))
        }
        Mode::Hmac => {
            header = json!({"alg": "HS256", "typ": "JWT", "kid": signer.kid});
            let n = match &signer.kind {
                Kind::Rsa(_, n) => b64::decode_url(n).expect("n"),
                _ => b"secret".to_vec(),
            };
            let msg = format!("{}.{}", part(&header), part(&claims));
            let tag = hmac::sign(&hmac::Key::new(hmac::HMAC_SHA256, &n), msg.as_bytes());
            format!("{msg}.{}", b64::encode_url(tag.as_ref()))
        }
        Mode::WrongSignature => {
            let other = Signer::rsa_b(&signer.kid);
            let msg = format!(
                "{}.{}",
                part(&json!({"alg": "RS256", "typ": "JWT", "kid": signer.kid})),
                part(&claims)
            );
            format!("{msg}.{}", b64::encode_url(&other.sign(msg.as_bytes())))
        }
        Mode::UnknownKid => {
            header["kid"] = json!("no-such-key");
            let msg = format!("{}.{}", part(&header), part(&claims));
            format!("{msg}.{}", b64::encode_url(&signer.sign(msg.as_bytes())))
        }
        Mode::Tampered => {
            let msg = format!("{}.{}", part(&header), part(&claims));
            let sig = b64::encode_url(&signer.sign(msg.as_bytes()));
            let mut evil = claims.clone();
            evil["preferred_username"] = json!("mallory");
            format!("{}.{}.{sig}", part(&header), part(&evil))
        }
        _ => {
            let msg = format!("{}.{}", part(&header), part(&claims));
            format!("{msg}.{}", b64::encode_url(&signer.sign(msg.as_bytes())))
        }
    };
    let access = access_token(&s, &mut st, &client, &code.scope);
    let mut answer = json!({
        "id_token": jwt, "access_token": access, "token_type": "bearer",
        "expires_in": st.access_ttl, "scope": code.scope,
    });
    if st.refresh_tokens {
        let rt = format!("rt-{}", random_text(18));
        let idx = st.grants.len();
        st.grants.push(Grant {
            client,
            scope: code.scope.clone(),
            current: rt.clone(),
            live: true,
        });
        st.refresh_owner.insert(rt.clone(), idx);
        answer["refresh_token"] = json!(rt);
    }
    Ok(Json(answer))
}

/// `/userinfo`: the access token as a bearer. Pocket ID wants the issuer in the audience (an identity scope puts it
/// there) and the scope `openid`; the claims follow the scopes.
async fn userinfo(
    State(s): State<Idp>,
    headers: axum::http::HeaderMap,
) -> Result<Json<Value>, (axum::http::StatusCode, Json<Value>)> {
    let bearer = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .ok_or(bad(401, "invalid_token"))?;
    let payload = bearer.split('.').nth(1).ok_or(bad(401, "invalid_token"))?;
    let claims: Value = serde_json::from_slice(&b64::decode_url(payload).ok_or(bad(401, "x"))?)
        .map_err(|_| bad(401, "invalid_token"))?;
    let st = s.st.lock().expect("lock");
    let jti = claims["jti"].as_str().ok_or(bad(401, "invalid_token"))?;
    if !st.issued.contains_key(jti) || claims["exp"].as_u64().is_none_or(|e| e <= now()) {
        return Err(bad(401, "invalid_token"));
    }
    let aud = claims["aud"].as_array().cloned().unwrap_or_default();
    if !aud.iter().any(|a| a.as_str() == Some(&s.base)) {
        return Err(bad(403, "access_denied"));
    }
    let scope = claims["scope"].as_str().unwrap_or("");
    let has = |w: &str| scope.split_whitespace().any(|x| x == w);
    if !has("openid") {
        return Err(bad(403, "access_denied"));
    }
    let mut out = json!({"sub": "1"});
    if has("profile") {
        out["preferred_username"] = json!(s.user);
        if let Some(m) = &s.mailbox {
            out["mailbox"] = json!(m);
        }
    }
    Ok(Json(out))
}

pub async fn start(user: &str) -> Idp {
    start_on("127.0.0.1:0", user, None).await
}

/// The provider names the person's mailbox (the custom claim `mailbox`), as ours does.
pub async fn start_mail(user: &str, mailbox: &str) -> Idp {
    start_on("127.0.0.1:0", user, Some(mailbox)).await
}

/// On a given address (a server that must be told the issuer before it starts needs it first).
pub async fn start_on(addr: &str, user: &str, mailbox: Option<&str>) -> Idp {
    let l = tokio::net::TcpListener::bind(addr).await.expect("bind");
    let base = format!("http://{}", l.local_addr().expect("addr"));
    let first = Signer::rsa_a("key1");
    let s = Idp {
        base,
        user: user.to_owned(),
        mailbox: mailbox.map(str::to_owned),
        st: Arc::new(Mutex::new(State_ {
            mode: Mode::Good,
            signer: first.clone(),
            published: vec![first],
            codes: HashMap::new(),
            access_ttl: 3600,
            grants: Vec::new(),
            refresh_owner: HashMap::new(),
            refresh_fail: None,
            refreshes: 0,
            refusals: 0,
            issued: HashMap::new(),
            refresh_tokens: true,
        })),
    };
    let app = Router::new()
        .route("/.well-known/openid-configuration", get(config))
        .route("/jwks", get(jwks))
        .route("/authorize", get(authorize))
        .route("/token", post(token))
        .route("/userinfo", get(userinfo))
        .with_state(s.clone());
    tokio::spawn(async move { axum::serve(l, app).await });
    s
}

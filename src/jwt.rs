//! The signature of an ID token, checked against the identity provider's JWKS (OpenID Connect Core 3.1.3.7,
//! RFC 7515, RFC 7518, RFC 8037). Only asymmetric algorithms are accepted: `RS256`, `RS384`, `RS512`, `ES256`,
//! `ES384` and `EdDSA` (Ed25519). `none` and the HMAC family are refused whatever the header says, and the
//! algorithm of the header must fit the type of the key it names. The claims (issuer, audience, expiry, nonce)
//! are the caller's to check; this module only says whether the signature holds and returns them.

use ring::{rsa, signature};
use serde_json::Value;

use crate::b64;

#[derive(Clone, Debug)]
enum Material {
    Rsa {
        n: Vec<u8>,
        e: Vec<u8>,
    },
    /// An uncompressed point (`0x04 || x || y`) on the named curve.
    Ec {
        curve: Curve,
        point: Vec<u8>,
    },
    Ed25519(Vec<u8>),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Curve {
    P256,
    P384,
}

/// One public key of the provider.
#[derive(Clone, Debug)]
pub struct Key {
    kid: Option<String>,
    /// The algorithm the key is restricted to, when the set says so.
    alg: Option<String>,
    material: Material,
}

/// Why a token was not accepted.
#[derive(Debug, PartialEq, Eq)]
pub enum Refused {
    /// No key of the set matches the token's `kid` (the set may have rotated: read it again).
    NoKey,
    /// The token is malformed or its signature does not hold.
    Bad(String),
}

impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Refused::NoKey => write!(
                f,
                "the token is signed with a key the provider does not publish"
            ),
            Refused::Bad(m) => write!(f, "{m}"),
        }
    }
}

fn bad<T>(m: &str) -> Result<T, Refused> {
    Err(Refused::Bad(m.to_owned()))
}

/// The keys of a JWKS document. Keys of a type or curve we do not verify, and keys meant for encryption, are
/// left out.
pub fn parse_jwks(doc: &Value) -> Vec<Key> {
    let mut out = Vec::new();
    for k in doc
        .get("keys")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[])
    {
        let text = |n: &str| k.get(n).and_then(Value::as_str);
        if text("use").is_some_and(|u| u != "sig") {
            continue;
        }
        let bytes = |n: &str| text(n).and_then(b64::decode_url);
        let material = match text("kty") {
            Some("RSA") => match (bytes("n"), bytes("e")) {
                (Some(n), Some(e)) => Material::Rsa { n, e },
                _ => continue,
            },
            Some("EC") => {
                let (curve, size) = match text("crv") {
                    Some("P-256") => (Curve::P256, 32),
                    Some("P-384") => (Curve::P384, 48),
                    _ => continue,
                };
                match (bytes("x"), bytes("y")) {
                    (Some(x), Some(y)) if x.len() == size && y.len() == size => {
                        let mut point = vec![4u8];
                        point.extend(x);
                        point.extend(y);
                        Material::Ec { curve, point }
                    }
                    _ => continue,
                }
            }
            Some("OKP") if text("crv") == Some("Ed25519") => match bytes("x") {
                Some(x) if x.len() == 32 => Material::Ed25519(x),
                _ => continue,
            },
            _ => continue,
        };
        out.push(Key {
            kid: text("kid").map(str::to_owned),
            alg: text("alg").map(str::to_owned),
            material,
        });
    }
    out
}

fn fits(alg: &str, key: &Key) -> bool {
    if key.alg.as_deref().is_some_and(|a| a != alg) {
        return false;
    }
    matches!(
        (&key.material, alg),
        (Material::Rsa { .. }, "RS256" | "RS384" | "RS512")
            | (
                Material::Ec {
                    curve: Curve::P256,
                    ..
                },
                "ES256"
            )
            | (
                Material::Ec {
                    curve: Curve::P384,
                    ..
                },
                "ES384"
            )
            | (Material::Ed25519(_), "EdDSA")
    )
}

fn holds(alg: &str, key: &Key, message: &[u8], sig: &[u8]) -> bool {
    match (&key.material, alg) {
        (Material::Rsa { n, e }, "RS256" | "RS384" | "RS512") => {
            let params: &rsa::RsaParameters = match alg {
                "RS256" => &signature::RSA_PKCS1_2048_8192_SHA256,
                "RS384" => &signature::RSA_PKCS1_2048_8192_SHA384,
                _ => &signature::RSA_PKCS1_2048_8192_SHA512,
            };
            rsa::PublicKeyComponents { n, e }
                .verify(params, message, sig)
                .is_ok()
        }
        (Material::Ec { curve, point }, _) => {
            let params: &dyn signature::VerificationAlgorithm = match curve {
                Curve::P256 => &signature::ECDSA_P256_SHA256_FIXED,
                Curve::P384 => &signature::ECDSA_P384_SHA384_FIXED,
            };
            signature::UnparsedPublicKey::new(params, point)
                .verify(message, sig)
                .is_ok()
        }
        (Material::Ed25519(x), _) => signature::UnparsedPublicKey::new(&signature::ED25519, x)
            .verify(message, sig)
            .is_ok(),
        _ => false,
    }
}

/// Checks the signature of `jwt` against `keys` and returns its claims. The key is the one the header's `kid`
/// names; a token without `kid` is tried against every key that fits its algorithm.
pub fn verify(jwt: &str, keys: &[Key]) -> Result<Value, Refused> {
    let mut parts = jwt.split('.');
    let (Some(head), Some(body), Some(sig), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return bad("the token is not a JWT");
    };
    let header: Value = b64::decode_url(head)
        .and_then(|b| serde_json::from_slice(&b).ok())
        .ok_or_else(|| Refused::Bad("the token header is not JSON".into()))?;
    let alg = header.get("alg").and_then(Value::as_str).unwrap_or("");
    if !matches!(
        alg,
        "RS256" | "RS384" | "RS512" | "ES256" | "ES384" | "EdDSA"
    ) {
        return bad("the token is not signed with an accepted algorithm");
    }
    let sig =
        b64::decode_url(sig).ok_or_else(|| Refused::Bad("the signature is not base64".into()))?;
    let message = format!("{head}.{body}");
    let kid = header.get("kid").and_then(Value::as_str);
    let candidates: Vec<&Key> = keys
        .iter()
        .filter(|k| match kid {
            Some(id) => k.kid.as_deref() == Some(id),
            None => true,
        })
        .collect();
    if candidates.is_empty() {
        return Err(Refused::NoKey);
    }
    let candidates: Vec<&Key> = candidates.into_iter().filter(|k| fits(alg, k)).collect();
    if candidates.is_empty() {
        return bad("the token's algorithm does not fit its key");
    }
    if !candidates
        .iter()
        .any(|k| holds(alg, k, message.as_bytes(), &sig))
    {
        return bad("the token's signature does not hold");
    }
    b64::decode_url(body)
        .and_then(|b| serde_json::from_slice(&b).ok())
        .ok_or_else(|| Refused::Bad("the token's claims are not JSON".into()))
}

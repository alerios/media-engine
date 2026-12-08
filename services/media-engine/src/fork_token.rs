//! Media fork tokens: compact JWS (JWT) with HS256, verified with a shared key.
//!
//! The issuer (whatever authorizes a fork target to attach to an anchored call) signs them with
//! a key the engine shares (`FORK_TOKEN_KEY`). Claims: the anchor id and the fork id (claim names
//! configurable, [`ClaimNames`]: `anchor_id` / `fork_id` by default), `scope` (`"recvonly"`),
//! `tenant`, `iat`, `exp` (at most 60 s after `iat`), `jti`.
//!
//! Hand-rolled on purpose: RustCrypto `hmac` + `sha2` and `base64` only (no `ring`, no
//! `openssl-sys`). The signature is compared in constant time (`Mac::verify_slice`), only the
//! `HS256` algorithm is accepted (never `none`), and nothing here logs a token or the key.
//!
//! Other issuers plug in behind [`ForkVerifier`].

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use hmac::{Hmac, KeyInit, Mac};
use serde_json::Value;
use sha2::Sha256;
use std::time::{SystemTime, UNIX_EPOCH};

/// The only scope a fork token may carry.
pub const SCOPE_RECVONLY: &str = "recvonly";
/// Longest accepted token lifetime (`exp - iat`), seconds.
pub const MAX_LIFETIME_SECS: u64 = 60;
/// Tolerated clock skew for an `iat` in the future, seconds.
pub const IAT_SKEW_SECS: u64 = 5;
/// Tokens longer than this are refused before any decoding.
const MAX_TOKEN_LEN: usize = 4096;

/// Names of the two id claims (`FORK_TOKEN_CLAIM_ANCHOR` / `FORK_TOKEN_CLAIM_FORK`), so an issuer
/// with its own claim names needs no adapter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaimNames {
    /// The claim carrying the anchor id (default `anchor_id`).
    pub anchor: String,
    /// The claim carrying the fork id (default `fork_id`).
    pub fork: String,
}

impl Default for ClaimNames {
    fn default() -> Self {
        ClaimNames {
            anchor: "anchor_id".into(),
            fork: "fork_id".into(),
        }
    }
}

/// Claims with a fixed meaning that can never carry the anchor or fork id.
pub const RESERVED_CLAIMS: [&str; 7] = ["exp", "iat", "jti", "scope", "tenant", "alg", "typ"];

impl ClaimNames {
    /// From `lookup` (`FORK_TOKEN_CLAIM_ANCHOR`, `FORK_TOKEN_CLAIM_FORK`); unset or blank = the
    /// default. The two names must differ, must not be a reserved claim ([`RESERVED_CLAIMS`]) and
    /// must not contain control characters; errors name the variable.
    pub fn from_lookup(lookup: impl Fn(&str) -> Option<String>) -> Result<ClaimNames, String> {
        let d = ClaimNames::default();
        let get = |var: &str, def: String| {
            lookup(var)
                .map(|v| v.trim().to_string())
                .filter(|v| !v.is_empty())
                .unwrap_or(def)
        };
        let names = ClaimNames {
            anchor: get("FORK_TOKEN_CLAIM_ANCHOR", d.anchor),
            fork: get("FORK_TOKEN_CLAIM_FORK", d.fork),
        };
        for (var, name) in [
            ("FORK_TOKEN_CLAIM_ANCHOR", &names.anchor),
            ("FORK_TOKEN_CLAIM_FORK", &names.fork),
        ] {
            if RESERVED_CLAIMS.contains(&name.as_str()) {
                return Err(format!(
                    "{var} names a reserved claim (one of {})",
                    RESERVED_CLAIMS.join(", ")
                ));
            }
            if name.chars().any(char::is_control) {
                return Err(format!("{var} contains control characters"));
            }
        }
        if names.anchor == names.fork {
            return Err(
                "FORK_TOKEN_CLAIM_ANCHOR and FORK_TOKEN_CLAIM_FORK must name different claims"
                    .into(),
            );
        }
        Ok(names)
    }

    /// [`ClaimNames::from_lookup`] over the process environment.
    pub fn from_env() -> Result<ClaimNames, String> {
        ClaimNames::from_lookup(|k| std::env::var(k).ok())
    }
}

/// The verified claims of a fork token.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForkClaims {
    pub anchor_id: String,
    /// The fork id.
    pub fork_id: String,
    pub scope: String,
    pub tenant: String,
    pub iat: u64,
    pub exp: u64,
    pub jti: String,
}

/// Why a token was refused. Carries no token material.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ForkTokenError {
    /// Not three base64url parts of JSON, or a required claim is missing / mistyped.
    Malformed,
    /// The header's `alg` is not `HS256`.
    BadAlgorithm,
    /// The signature does not verify with the key (or there is no key).
    BadSignature,
    /// `exp` has passed.
    Expired,
    /// `exp - iat` exceeds the allowed lifetime, or `iat` is in the future.
    BadLifetime,
    /// A valid token whose `scope` is not `recvonly`.
    WrongScope,
}

impl ForkTokenError {
    /// Short reason for logs and metrics.
    pub fn as_str(self) -> &'static str {
        match self {
            ForkTokenError::Malformed => "malformed",
            ForkTokenError::BadAlgorithm => "bad_algorithm",
            ForkTokenError::BadSignature => "bad_signature",
            ForkTokenError::Expired => "expired",
            ForkTokenError::BadLifetime => "bad_lifetime",
            ForkTokenError::WrongScope => "wrong_scope",
        }
    }
}

impl std::fmt::Display for ForkTokenError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::error::Error for ForkTokenError {}

/// Verifies fork tokens. Implementations must be constant-time on signatures and never log
/// the token.
pub trait ForkVerifier: Send + Sync + 'static {
    fn verify(&self, token: &str, now: SystemTime) -> Result<ForkClaims, ForkTokenError>;
    /// False when the verifier cannot accept anything (no key): the dial-in is refused up front.
    fn is_configured(&self) -> bool {
        true
    }
}

/// HS256 with a shared key (`FORK_TOKEN_KEY`, the UTF-8 bytes of the value) and the configured
/// claim names.
#[derive(Clone)]
pub struct Hs256Verifier {
    key: Vec<u8>,
    claims: ClaimNames,
}

impl std::fmt::Debug for Hs256Verifier {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Hs256Verifier")
            .field(
                "key",
                &if self.key.is_empty() {
                    "<unset>"
                } else {
                    "<redacted>"
                },
            )
            .field("claims", &self.claims)
            .finish()
    }
}

/// Shortest accepted `FORK_TOKEN_KEY`, in bytes. Tokens cross the network in clear SIP, so a
/// short key could be brute-forced offline from one captured token (and then mint tokens for any
/// anchored call). 32 bytes = the HS256 output size (RFC 7518 section 3.2).
pub const MIN_KEY_BYTES: usize = 32;

impl Hs256Verifier {
    /// No length check (tests). Production goes through [`Hs256Verifier::checked`].
    pub fn new(key: impl Into<Vec<u8>>) -> Hs256Verifier {
        Hs256Verifier {
            key: key.into(),
            claims: ClaimNames::default(),
        }
    }

    /// Read the id claims under these names instead of the defaults.
    pub fn with_claims(mut self, claims: ClaimNames) -> Hs256Verifier {
        self.claims = claims;
        self
    }

    /// `key` as the production verifier: empty = not configured (every dial-in refused 503);
    /// otherwise at least [`MIN_KEY_BYTES`] bytes, or an error naming the variable (never the
    /// value).
    pub fn checked(key: impl Into<Vec<u8>>) -> Result<Hs256Verifier, String> {
        let key = key.into();
        if !key.is_empty() && key.len() < MIN_KEY_BYTES {
            return Err(format!(
                "FORK_TOKEN_KEY is {} bytes; at least {MIN_KEY_BYTES} are required (use e.g. \
                 `openssl rand -hex 32`, and the same value as the token issuer's key)",
                key.len()
            ));
        }
        Ok(Hs256Verifier::new(key))
    }

    /// `FORK_TOKEN_KEY` (unset = empty = every dial-in refused), length-checked
    /// ([`Hs256Verifier::checked`]), and the claim names ([`ClaimNames::from_env`]).
    pub fn from_env() -> Result<Hs256Verifier, String> {
        Hs256Verifier::from_lookup(|k| std::env::var(k).ok())
    }

    /// [`Hs256Verifier::from_env`] over `lookup` instead of the process environment.
    pub fn from_lookup(lookup: impl Fn(&str) -> Option<String>) -> Result<Hs256Verifier, String> {
        Ok(
            Hs256Verifier::checked(lookup("FORK_TOKEN_KEY").unwrap_or_default())?
                .with_claims(ClaimNames::from_lookup(lookup)?),
        )
    }
}

impl ForkVerifier for Hs256Verifier {
    fn verify(&self, token: &str, now: SystemTime) -> Result<ForkClaims, ForkTokenError> {
        verify(token, &self.key, now, &self.claims)
    }
    fn is_configured(&self) -> bool {
        !self.key.is_empty()
    }
}

fn b64_json(part: &str) -> Result<Value, ForkTokenError> {
    let raw = URL_SAFE_NO_PAD
        .decode(part)
        .map_err(|_| ForkTokenError::Malformed)?;
    serde_json::from_slice(&raw).map_err(|_| ForkTokenError::Malformed)
}

fn num(v: &Value, k: &str) -> Result<u64, ForkTokenError> {
    match v.get(k) {
        Some(n) if n.is_u64() => Ok(n.as_u64().unwrap_or(0)),
        Some(n) => n
            .as_f64()
            .filter(|f| f.is_finite() && *f >= 0.0)
            .map(|f| f as u64)
            .ok_or(ForkTokenError::Malformed),
        None => Err(ForkTokenError::Malformed),
    }
}

fn text(v: &Value, k: &str) -> Result<String, ForkTokenError> {
    v.get(k)
        .and_then(Value::as_str)
        .map(str::to_string)
        .ok_or(ForkTokenError::Malformed)
}

/// Verify an HS256 fork token with `key` at time `now`, reading the id claims under `claims`.
///
/// Order: shape, header `alg`, signature (constant time), then claims: `exp` (expired at or
/// after `exp`), lifetime (`exp - iat <= 60`, `iat` not more than 5 s ahead), and last `scope`
/// (so a forged token is always [`ForkTokenError::BadSignature`], never a scope error).
/// An empty key verifies nothing.
pub fn verify(
    token: &str,
    key: &[u8],
    now: SystemTime,
    claims: &ClaimNames,
) -> Result<ForkClaims, ForkTokenError> {
    let token = token.trim();
    let token = token
        .strip_prefix("Bearer ")
        .or_else(|| token.strip_prefix("bearer "))
        .unwrap_or(token)
        .trim();
    if token.is_empty() || token.len() > MAX_TOKEN_LEN {
        return Err(ForkTokenError::Malformed);
    }
    let mut parts = token.split('.');
    let (Some(h), Some(p), Some(s), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return Err(ForkTokenError::Malformed);
    };
    let header = b64_json(h)?;
    if header.get("alg").and_then(Value::as_str) != Some("HS256") {
        return Err(ForkTokenError::BadAlgorithm);
    }
    let sig = URL_SAFE_NO_PAD
        .decode(s)
        .map_err(|_| ForkTokenError::BadSignature)?;
    if key.is_empty() {
        return Err(ForkTokenError::BadSignature);
    }
    let mut mac = Hmac::<Sha256>::new_from_slice(key).map_err(|_| ForkTokenError::BadSignature)?;
    mac.update(h.as_bytes());
    mac.update(b".");
    mac.update(p.as_bytes());
    mac.verify_slice(&sig)
        .map_err(|_| ForkTokenError::BadSignature)?;

    let c = b64_json(p)?;
    let names = claims;
    let claims = ForkClaims {
        anchor_id: text(&c, &names.anchor)?,
        fork_id: text(&c, &names.fork)?,
        scope: text(&c, "scope")?,
        tenant: c
            .get("tenant")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string(),
        iat: num(&c, "iat")?,
        exp: num(&c, "exp")?,
        jti: text(&c, "jti")?,
    };
    if claims.anchor_id.is_empty() || claims.fork_id.is_empty() || claims.jti.is_empty() {
        return Err(ForkTokenError::Malformed);
    }
    let now = now
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    if now >= claims.exp {
        return Err(ForkTokenError::Expired);
    }
    if claims.exp < claims.iat
        || claims.exp - claims.iat > MAX_LIFETIME_SECS
        || claims.iat > now + IAT_SKEW_SECS
    {
        return Err(ForkTokenError::BadLifetime);
    }
    if claims.scope != SCOPE_RECVONLY {
        return Err(ForkTokenError::WrongScope);
    }
    Ok(claims)
}

/// Sign `claims` (a JSON object) as an HS256 compact JWS. For tests and tools; the engine never
/// issues tokens.
pub fn sign(claims: &Value, key: &[u8]) -> String {
    let h = URL_SAFE_NO_PAD.encode(br#"{"alg":"HS256","typ":"JWT"}"#);
    let p = URL_SAFE_NO_PAD.encode(claims.to_string().as_bytes());
    let mut mac = Hmac::<Sha256>::new_from_slice(key).expect("HMAC takes any key length");
    mac.update(h.as_bytes());
    mac.update(b".");
    mac.update(p.as_bytes());
    let s = URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes());
    format!("{h}.{p}.{s}")
}

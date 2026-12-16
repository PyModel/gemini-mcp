//! Scoped, expiring, CIDR-bound HMAC-SHA256 bearer tokens (`gskt1.<claims>.<sig>`) (`G-14`).
//!
//! Uses pure-Rust RFC 2104 HMAC-SHA256 over `sha2::Sha256` and constant-time comparison via
//! `subtle::ConstantTimeEq` with zero extra crate dependencies.

use std::collections::BTreeMap;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::net::IpAddr;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

use crate::gateway::environment::check_no_symlink_ancestors;
use crate::gateway::error::GatewayFault;
use crate::gateway::state::random_hex;

pub const TOKEN_PREFIX: &str = "gskt1.";
const MAX_TOKEN_TTL_SECS: u64 = 365 * 24 * 3600;
const MAX_REVOKED_ENTRIES: usize = 2048;

/// Access level granted to an authenticated API key or scoped HMAC token (`G-14`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TokenScope {
    /// Full generation, tool, and MCP execution access.
    Full,
    /// Read-only inspection: model listings, token counting, `gemini_quota`, `gemini_task_status`.
    Readonly,
}

impl TokenScope {
    #[must_use]
    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "full" => Some(Self::Full),
            "readonly" | "read_only" | "read-only" => Some(Self::Readonly),
            _ => None,
        }
    }

    #[must_use]
    pub const fn allows_write(self) -> bool {
        matches!(self, Self::Full)
    }
}

/// Signed claims carried inside a `gskt1.*` token.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScopedTokenClaims {
    pub jti: String,
    pub label: String,
    pub scope: TokenScope,
    pub iat: u64,
    pub exp: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cidr: Option<String>,
}

/// Request specification for minting a scoped HMAC token.
#[derive(Debug, Clone)]
pub struct MintTokenSpec {
    pub label: String,
    pub scope: TokenScope,
    pub ttl_secs: u64,
    pub cidr: Option<String>,
}

/// Verified token manager storing the signing secret (`0600`) and revoked `jti` table (`0600`).
pub struct ScopedTokenManager {
    dir: PathBuf,
    secret: Vec<u8>,
    revoked: Mutex<BTreeMap<String, u64>>,
}

impl std::fmt::Debug for ScopedTokenManager {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ScopedTokenManager")
            .field("dir", &self.dir)
            .finish_non_exhaustive()
    }
}

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

/// Pure-Rust RFC 2104 HMAC-SHA256 (`K' = H(K)` if `len > 64`, `H((K' ^ opad) || H((K' ^ ipad) || msg))`).
#[must_use]
pub fn hmac_sha256(key: &[u8], msg: &[u8]) -> [u8; 32] {
    let hashed;
    let key = if key.len() > 64 {
        hashed = Sha256::digest(key);
        hashed.as_slice()
    } else {
        key
    };
    let mut k_block = [0u8; 64];
    for (dst, src) in k_block.iter_mut().zip(key) {
        *dst = *src;
    }
    let ipad = k_block.map(|b| b ^ 0x36);
    let opad = k_block.map(|b| b ^ 0x5c);
    let mut inner = Sha256::new();
    inner.update(ipad);
    inner.update(msg);
    let inner_hash = inner.finalize();

    let mut outer = Sha256::new();
    outer.update(opad);
    outer.update(inner_hash);
    let out = outer.finalize();
    let mut arr = [0u8; 32];
    arr.copy_from_slice(&out);
    arr
}

/// Validates and checks whether `peer_ip` falls within an IPv4 or IPv6 CIDR range (`a.b.c.d/len`).
pub fn ip_matches_cidr(ip: IpAddr, cidr: &str) -> Result<bool, GatewayFault> {
    let (addr_s, prefix_s) = cidr
        .trim()
        .split_once('/')
        .ok_or_else(|| GatewayFault::bad_request("INVALID_CIDR"))?;
    let net_ip: IpAddr = addr_s
        .parse()
        .map_err(|_| GatewayFault::bad_request("INVALID_CIDR"))?;
    let prefix: u32 = prefix_s
        .parse()
        .map_err(|_| GatewayFault::bad_request("INVALID_CIDR"))?;
    match (net_ip, ip) {
        (IpAddr::V4(net), IpAddr::V4(peer)) => {
            if prefix > 32 {
                return Err(GatewayFault::bad_request("INVALID_CIDR"));
            }
            let mask = if prefix == 0 {
                0u32
            } else {
                u32::MAX.checked_shl(32 - prefix).unwrap_or(0)
            };
            Ok((u32::from(net) & mask) == (u32::from(peer) & mask))
        }
        (IpAddr::V6(net), IpAddr::V6(peer)) => {
            if prefix > 128 {
                return Err(GatewayFault::bad_request("INVALID_CIDR"));
            }
            let mask = if prefix == 0 {
                0u128
            } else {
                u128::MAX.checked_shl(128 - prefix).unwrap_or(0)
            };
            Ok((u128::from(net) & mask) == (u128::from(peer) & mask))
        }
        (IpAddr::V4(_), IpAddr::V6(_)) | (IpAddr::V6(_), IpAddr::V4(_)) => Ok(false),
    }
}

/// Validates CIDR syntax eagerly before minting a token.
pub fn validate_cidr(cidr: &str) -> Result<(), GatewayFault> {
    let _ = ip_matches_cidr(IpAddr::V4(std::net::Ipv4Addr::LOCALHOST), cidr)?;
    Ok(())
}

impl ScopedTokenManager {
    #[must_use]
    pub fn open(state_dir: &Path, env_secret: Option<&str>) -> Self {
        let secret = if let Some(s) = env_secret.filter(|s| s.len() >= 16) {
            s.as_bytes().to_vec()
        } else {
            load_or_create_secret(state_dir).unwrap_or_else(|_| random_hex(32).into_bytes())
        };
        let revoked = load_revoked(state_dir).unwrap_or_default();
        Self {
            dir: state_dir.to_path_buf(),
            secret,
            revoked: Mutex::new(revoked),
        }
    }

    pub fn mint(&self, spec: &MintTokenSpec) -> Result<(String, ScopedTokenClaims), GatewayFault> {
        let label = spec.label.trim();
        if label.is_empty() || label.len() > 120 {
            return Err(GatewayFault::bad_request("INVALID_TOKEN_LABEL"));
        }
        if spec.ttl_secs == 0 || spec.ttl_secs > MAX_TOKEN_TTL_SECS {
            return Err(GatewayFault::bad_request("INVALID_TOKEN_TTL"));
        }
        if let Some(ref cidr) = spec.cidr {
            validate_cidr(cidr)?;
        }
        let iat = now_secs();
        let claims = ScopedTokenClaims {
            jti: format!("tok_{}", random_hex(12)),
            label: label.to_string(),
            scope: spec.scope,
            iat,
            exp: iat.saturating_add(spec.ttl_secs),
            cidr: spec.cidr.clone(),
        };
        let payload =
            serde_json::to_vec(&claims).map_err(|_| GatewayFault::new("INTERNAL_ERROR", 500))?;
        let payload_b64 = URL_SAFE_NO_PAD.encode(payload);
        let sig = hmac_sha256(&self.secret, payload_b64.as_bytes());
        let sig_b64 = URL_SAFE_NO_PAD.encode(sig);
        Ok((format!("{TOKEN_PREFIX}{payload_b64}.{sig_b64}"), claims))
    }

    pub fn verify(
        &self,
        raw_token: &str,
        peer_ip: Option<IpAddr>,
    ) -> Result<ScopedTokenClaims, GatewayFault> {
        let Some(rest) = raw_token.strip_prefix(TOKEN_PREFIX) else {
            return Err(GatewayFault::new("INVALID_API_KEY", 401));
        };
        let Some((payload_b64, sig_b64)) = rest.split_once('.') else {
            return Err(GatewayFault::new("INVALID_API_KEY", 401));
        };
        if payload_b64.is_empty() || sig_b64.is_empty() || sig_b64.contains('.') {
            return Err(GatewayFault::new("INVALID_API_KEY", 401));
        }
        let sig_bytes = URL_SAFE_NO_PAD
            .decode(sig_b64)
            .map_err(|_| GatewayFault::new("INVALID_API_KEY", 401))?;
        let expected = hmac_sha256(&self.secret, payload_b64.as_bytes());
        if sig_bytes.len() != expected.len() || !bool::from(sig_bytes.ct_eq(&expected)) {
            return Err(GatewayFault::new("INVALID_API_KEY", 401));
        }
        let payload_bytes = URL_SAFE_NO_PAD
            .decode(payload_b64)
            .map_err(|_| GatewayFault::new("INVALID_API_KEY", 401))?;
        let claims: ScopedTokenClaims = serde_json::from_slice(&payload_bytes)
            .map_err(|_| GatewayFault::new("INVALID_API_KEY", 401))?;
        if now_secs() >= claims.exp {
            return Err(GatewayFault::new("TOKEN_EXPIRED", 401));
        }
        if let Ok(rev) = self.revoked.lock()
            && rev.contains_key(&claims.jti)
        {
            return Err(GatewayFault::new("TOKEN_REVOKED", 401));
        }
        if let Some(ref cidr) = claims.cidr {
            let Some(ip) = peer_ip else {
                return Err(GatewayFault::new("TOKEN_CIDR_DENIED", 403));
            };
            if !ip_matches_cidr(ip, cidr).unwrap_or(false) {
                return Err(GatewayFault::new("TOKEN_CIDR_DENIED", 403));
            }
        }
        Ok(claims)
    }

    pub fn revoke(&self, jti: &str, exp_hint: Option<u64>) -> Result<(), GatewayFault> {
        let clean = jti.trim();
        if clean.is_empty() || clean.len() > 80 {
            return Err(GatewayFault::bad_request("INVALID_TOKEN_ID"));
        }
        let now = now_secs();
        let mut rev = self.revoked.lock()?;
        rev.retain(|_, &mut exp| exp > now);
        while rev.len() >= MAX_REVOKED_ENTRIES {
            let Some(oldest) = rev.iter().min_by_key(|(_, e)| **e).map(|(k, _)| k.clone()) else {
                break;
            };
            rev.remove(&oldest);
        }
        let until = exp_hint.unwrap_or_else(|| now.saturating_add(30 * 24 * 3600));
        rev.insert(clean.to_string(), until);
        let snapshot = rev.clone();
        drop(rev);
        persist_revoked(&self.dir, &snapshot)
    }

    #[must_use]
    pub fn status_json(&self) -> Value {
        let now = now_secs();
        let revoked_ids: Vec<String> = self
            .revoked
            .lock()
            .map(|r| {
                r.iter()
                    .filter(|(_, exp)| **exp > now)
                    .map(|(k, _)| k.clone())
                    .collect()
            })
            .unwrap_or_default();
        json!({
            "prefix": TOKEN_PREFIX,
            "revokedCount": revoked_ids.len(),
            "revokedJtis": revoked_ids,
        })
    }
}

fn load_or_create_secret(dir: &Path) -> Result<Vec<u8>, GatewayFault> {
    let clean_dir = check_no_symlink_ancestors(dir, "UNSAFE_STATE_PATH")?;
    if !clean_dir.exists() {
        fs::create_dir_all(&clean_dir).map_err(|_| GatewayFault::new("UNSAFE_STATE_PATH", 503))?;
    }
    let path = clean_dir.join("token_secret.key");
    if path.exists() {
        let meta =
            fs::symlink_metadata(&path).map_err(|_| GatewayFault::new("UNSAFE_STATE_PATH", 503))?;
        if meta.file_type().is_symlink() || !meta.is_file() || meta.len() > 4096 {
            return Err(GatewayFault::new("UNSAFE_STATE_PATH", 503));
        }
        let bytes = fs::read(&path).map_err(|_| GatewayFault::new("INTERNAL_ERROR", 500))?;
        if bytes.len() >= 32 {
            return Ok(bytes);
        }
    }
    let fresh = random_hex(32);
    let tmp = clean_dir.join(format!(".token_secret.{}.tmp", random_hex(6)));
    let mut opts = OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let mut f = opts
        .open(&tmp)
        .map_err(|_| GatewayFault::new("INTERNAL_ERROR", 500))?;
    f.write_all(fresh.as_bytes())
        .and_then(|()| f.sync_all())
        .map_err(|_| {
            let _ = fs::remove_file(&tmp);
            GatewayFault::new("INTERNAL_ERROR", 500)
        })?;
    drop(f);
    fs::rename(&tmp, &path).map_err(|_| {
        let _ = fs::remove_file(&tmp);
        GatewayFault::new("INTERNAL_ERROR", 500)
    })?;
    Ok(fresh.into_bytes())
}

fn load_revoked(dir: &Path) -> Result<BTreeMap<String, u64>, GatewayFault> {
    let clean_dir = check_no_symlink_ancestors(dir, "UNSAFE_STATE_PATH")?;
    let path = clean_dir.join("revoked_tokens.json");
    if !path.exists() {
        return Ok(BTreeMap::new());
    }
    let meta =
        fs::symlink_metadata(&path).map_err(|_| GatewayFault::new("UNSAFE_STATE_PATH", 503))?;
    if meta.file_type().is_symlink() || !meta.is_file() || meta.len() > 1024 * 1024 {
        return Err(GatewayFault::new("UNSAFE_STATE_PATH", 503));
    }
    let text = fs::read_to_string(&path).map_err(|_| GatewayFault::new("INTERNAL_ERROR", 500))?;
    serde_json::from_str(&text).map_err(|_| GatewayFault::new("INTERNAL_ERROR", 500))
}

fn persist_revoked(dir: &Path, map: &BTreeMap<String, u64>) -> Result<(), GatewayFault> {
    let clean_dir = check_no_symlink_ancestors(dir, "UNSAFE_STATE_PATH")?;
    if !clean_dir.exists() {
        fs::create_dir_all(&clean_dir).map_err(|_| GatewayFault::new("UNSAFE_STATE_PATH", 503))?;
    }
    let path = clean_dir.join("revoked_tokens.json");
    let tmp = clean_dir.join(format!(".revoked_tokens.{}.tmp", random_hex(6)));
    let payload =
        serde_json::to_string_pretty(map).map_err(|_| GatewayFault::new("INTERNAL_ERROR", 500))?;
    let mut opts = OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let mut f = opts
        .open(&tmp)
        .map_err(|_| GatewayFault::new("INTERNAL_ERROR", 500))?;
    f.write_all(payload.as_bytes())
        .and_then(|()| f.sync_all())
        .map_err(|_| {
            let _ = fs::remove_file(&tmp);
            GatewayFault::new("INTERNAL_ERROR", 500)
        })?;
    drop(f);
    fs::rename(&tmp, &path).map_err(|_| {
        let _ = fs::remove_file(&tmp);
        GatewayFault::new("INTERNAL_ERROR", 500)
    })
}

impl crate::gateway::http::GatewayApp {
    /// Unified credential verifier for static `gsk_*` keys and scoped HMAC `gskt1.*` tokens,
    /// enforcing global IP `Fail2Ban` (`G-15`) and recording redacted security audit events (`G-14`).
    pub(crate) fn authenticate_raw_credential(
        &self,
        raw_token: &str,
        peer_ip: Option<IpAddr>,
        path: &str,
    ) -> Result<TokenScope, GatewayFault> {
        if self.shield.check_ban_secs(peer_ip).is_some() {
            return Err(GatewayFault::new("IP_TEMPORARILY_BANNED", 429));
        }
        if raw_token.starts_with(TOKEN_PREFIX) {
            match self.tokens.verify(raw_token, peer_ip) {
                Ok(claims) => {
                    self.shield.record_auth_success(peer_ip);
                    return Ok(claims.scope);
                }
                Err(fault) => {
                    if fault.http_status() == 401 {
                        self.shield.record_auth_failure(peer_ip, path, &fault.code);
                    }
                    return Err(fault);
                }
            }
        }
        let ok = {
            let mut store = self.store.lock()?;
            store.authenticate(raw_token).is_some()
        };
        if ok {
            self.shield.record_auth_success(peer_ip);
            Ok(TokenScope::Full)
        } else {
            self.shield
                .record_auth_failure(peer_ip, path, "INVALID_API_KEY");
            Err(GatewayFault::new("INVALID_API_KEY", 401))
        }
    }

    /// Extracts `Authorization: Bearer <token>` and verifies it via [`Self::authenticate_raw_credential`].
    pub(crate) fn authenticate_bearer_header(
        &self,
        headers: &axum::http::HeaderMap,
        peer_ip: Option<IpAddr>,
        path: &str,
    ) -> Result<TokenScope, GatewayFault> {
        if self.shield.check_ban_secs(peer_ip).is_some() {
            return Err(GatewayFault::new("IP_TEMPORARILY_BANNED", 429));
        }
        let raw = crate::gateway::security::single_header_str(
            headers,
            "authorization",
            "INVALID_API_KEY",
            401,
        )?
        .ok_or_else(|| GatewayFault::new("API_KEY_REQUIRED", 401))?;
        let mut parts = raw.split_whitespace();
        let (Some(scheme), Some(tok), None) = (parts.next(), parts.next(), parts.next()) else {
            self.shield
                .record_auth_failure(peer_ip, path, "INVALID_API_KEY");
            return Err(GatewayFault::new("INVALID_API_KEY", 401));
        };
        if !scheme.eq_ignore_ascii_case("bearer") || tok.is_empty() {
            self.shield
                .record_auth_failure(peer_ip, path, "INVALID_API_KEY");
            return Err(GatewayFault::new("INVALID_API_KEY", 401));
        }
        self.authenticate_raw_credential(tok, peer_ip, path)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::Ipv4Addr;

    #[test]
    fn hmac_sha256_hashes_keys_longer_than_one_block() {
        // RFC 4231 Test Case 6, plus keys at the 64-byte block size and one byte over it.
        for (key_len, msg, want) in [
            (
                131,
                &b"Test Using Larger Than Block-Size Key - Hash Key First"[..],
                "60e431591ee0b67f0d8a26aacbf5b77f8e0bc6213728c5140546040f0ee37f54",
            ),
            (
                64,
                b"exact block",
                "a062c01a20b312909fc157f02fad1d88b6207effdd96d6119b23b0ae85c7847f",
            ),
            (
                65,
                b"one over block",
                "aef7128957b926084e6bd911456c11eb2613a7b01a3fd3f7ac393808cf27459c",
            ),
        ] {
            let mac = hmac_sha256(&vec![0xaa; key_len], msg);
            assert_eq!(
                crate::gateway::state::hex_encode(&mac),
                want,
                "key_len {key_len}"
            );
        }
    }

    #[test]
    fn rfc4231_hmac_sha256_vector_and_scoped_cidr_revocation() {
        // RFC 4231 Test Case 2: key = "Jefe", data = "what do ya want for nothing?"
        let mac = hmac_sha256(b"Jefe", b"what do ya want for nothing?");
        let hex = crate::gateway::state::hex_encode(&mac);
        assert_eq!(
            hex,
            "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
        );

        let base = std::env::temp_dir()
            .canonicalize()
            .unwrap_or_else(|_| std::env::temp_dir());
        let dir = base.join(format!("gemini-tok-{}", random_hex(6)));
        let mgr = ScopedTokenManager::open(&dir, Some("unit-test-hmac-secret-key-0123456789"));
        let (tok, claims) = mgr
            .mint(&MintTokenSpec {
                label: "ci-ro".into(),
                scope: TokenScope::Readonly,
                ttl_secs: 600,
                cidr: Some("10.20.0.0/16".into()),
            })
            .unwrap();
        assert!(tok.starts_with(TOKEN_PREFIX));
        let ok = mgr
            .verify(&tok, Some(IpAddr::V4(Ipv4Addr::new(10, 20, 5, 9))))
            .unwrap();
        assert_eq!(ok.scope, TokenScope::Readonly);
        assert_eq!(
            mgr.verify(&tok, Some(IpAddr::V4(Ipv4Addr::new(192, 168, 1, 1))))
                .unwrap_err()
                .code,
            "TOKEN_CIDR_DENIED"
        );
        mgr.revoke(&claims.jti, Some(claims.exp)).unwrap();
        assert_eq!(
            mgr.verify(&tok, Some(IpAddr::V4(Ipv4Addr::new(10, 20, 5, 9))))
                .unwrap_err()
                .code,
            "TOKEN_REVOKED"
        );
        let _ = fs::remove_dir_all(&dir);
    }
}

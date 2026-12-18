//! Per-account LRU SHA-256 TTL cache for Google Scotty uploaded blobs (`G-09`).
//!
//! Keys include `(account_id, token_fp16, mime_type, sha256_hex)` so token rotations,
//! MIME changes, and cross-account isolation are enforced.

use std::collections::HashMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use sha2::{Digest, Sha256};

pub const BLOB_CACHE_TTL: Duration = Duration::from_secs(15 * 60);
pub const BLOB_CACHE_MAX_ENTRIES: usize = 2048;

/// Computes lowercase hex SHA-256 digest of raw media bytes.
#[must_use]
pub fn sha256_hex(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut hex = String::with_capacity(64);
    for b in digest {
        use std::fmt::Write;
        let _ = write!(&mut hex, "{b:02x}");
    }
    hex
}

/// Cache key scoped to `(account_id, token_fingerprint_16hex, mime_type, sha256_hex)`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ScottyCacheKey {
    pub account_id: String,
    pub token_fp: String,
    pub mime_type: String,
    pub sha256_hex: String,
}

impl ScottyCacheKey {
    #[must_use]
    pub fn new(account_id: &str, access_token: &str, mime_type: &str, sha256_hex: &str) -> Self {
        let token_fp = if access_token.is_empty() {
            String::new()
        } else {
            let full = sha256_hex_token(access_token);
            full.get(..16).unwrap_or(&full).to_string()
        };
        Self {
            account_id: account_id.to_string(),
            token_fp,
            mime_type: mime_type.to_string(),
            sha256_hex: sha256_hex.to_string(),
        }
    }
}

fn sha256_hex_token(token: &str) -> String {
    sha256_hex(token.as_bytes())
}

#[derive(Debug, Clone)]
struct CachedBlob {
    blob_id: String,
    expires_at: Instant,
    last_used_seq: u64,
}

/// Per-account LRU SHA-256 TTL cache for Scotty uploaded blobs (`G-09`).
#[derive(Debug, Default)]
pub struct ScottyBlobCache {
    entries: Mutex<HashMap<ScottyCacheKey, CachedBlob>>,
    seq: AtomicU64,
}

impl ScottyBlobCache {
    #[must_use]
    pub fn get(&self, account_id: &str, sha256_hex: &str) -> Option<String> {
        let key = ScottyCacheKey::new(account_id, "", "", sha256_hex);
        self.get_scoped(&key)
    }

    pub fn put(&self, account_id: &str, sha256_hex: &str, blob_id: String) {
        let key = ScottyCacheKey::new(account_id, "", "", sha256_hex);
        self.put_scoped(key, blob_id);
    }

    #[must_use]
    pub fn get_scoped(&self, key: &ScottyCacheKey) -> Option<String> {
        let now = Instant::now();
        let mut map = self.entries.lock().ok()?;
        if let Some(hit) = map.get_mut(key) {
            if hit.expires_at > now {
                hit.last_used_seq = self.seq.fetch_add(1, Ordering::Relaxed).saturating_add(1);
                return Some(hit.blob_id.clone());
            }
            map.remove(key);
        }
        None
    }

    pub fn put_scoped(&self, key: ScottyCacheKey, blob_id: String) {
        let Ok(mut map) = self.entries.lock() else {
            return;
        };
        let now = Instant::now();
        if map.len() >= BLOB_CACHE_MAX_ENTRIES {
            map.retain(|_, v| v.expires_at > now);
        }
        if map.len() >= BLOB_CACHE_MAX_ENTRIES
            && !map.contains_key(&key)
            && let Some(lru_key) = map
                .iter()
                .min_by_key(|(_, v)| v.last_used_seq)
                .map(|(k, _)| k.clone())
        {
            map.remove(&lru_key);
        }
        let seq = self.seq.fetch_add(1, Ordering::Relaxed).saturating_add(1);
        map.insert(
            key,
            CachedBlob {
                blob_id,
                expires_at: now + BLOB_CACHE_TTL,
                last_used_seq: seq,
            },
        );
    }

    pub fn delete_scoped(&self, key: &ScottyCacheKey) {
        if let Ok(mut map) = self.entries.lock() {
            map.remove(key);
        }
    }

    pub fn evict_keys(&self, keys: &[ScottyCacheKey]) {
        if keys.is_empty() {
            return;
        }
        if let Ok(mut map) = self.entries.lock() {
            for k in keys {
                map.remove(k);
            }
        }
    }

    pub fn delete_account(&self, account_id: &str) {
        if let Ok(mut map) = self.entries.lock() {
            map.retain(|k, _| k.account_id != account_id);
        }
    }
}

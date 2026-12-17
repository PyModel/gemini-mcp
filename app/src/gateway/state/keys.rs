//! Gateway API key records (`gsk_` secrets stored as SHA-256 hashes) and their lifecycle.

use std::fmt;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::{StateStore, ct_eq, mask_key, now_ms, random_base64url, random_hex, sha256_hex};
use crate::gateway::error::GatewayFault;

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ApiKeyRecord {
    pub id: String,
    pub label: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    pub hash: String,
    pub created_at: u64,
    pub last_used_at: Option<u64>,
    pub revoked_at: Option<u64>,
}

impl fmt::Debug for ApiKeyRecord {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ApiKeyRecord")
            .field("id", &self.id)
            .field("label", &self.label)
            .field("key", &self.key.as_ref().map(|_| "[redacted]"))
            .field("hash", &"[redacted]")
            .field("created_at", &self.created_at)
            .field("last_used_at", &self.last_used_at)
            .field("revoked_at", &self.revoked_at)
            .finish()
    }
}

impl StateStore {
    pub fn authenticate(&mut self, key: &str) -> Option<String> {
        if key.is_empty() || key.len() > 256 {
            return None;
        }
        let hash = sha256_hex(key);
        for rec in &mut self.data.keys {
            if rec.revoked_at.is_none() && ct_eq(&hash, &rec.hash) {
                rec.last_used_at = Some(now_ms());
                return Some(rec.id.clone());
            }
        }
        None
    }

    pub fn create_key(&mut self, label: &str) -> Result<Value, GatewayFault> {
        let trimmed = label.trim();
        if trimmed.is_empty() || label.len() > 80 {
            return Err(GatewayFault::bad_request("INVALID_KEY_LABEL"));
        }
        let active_count = self
            .data
            .keys
            .iter()
            .filter(|k| k.revoked_at.is_none())
            .count();
        if active_count >= 256 {
            return Err(GatewayFault::new("KEY_LIMIT", 409));
        }
        let prev_keys = self.data.keys.clone();
        // Keep revoked history bounded so revoking keys frees capacity (`A-014`).
        while self.data.keys.len() >= 256 {
            let Some(oldest_revoked) = self
                .data
                .keys
                .iter()
                .enumerate()
                .filter(|(_, k)| k.revoked_at.is_some())
                .min_by_key(|(_, k)| k.revoked_at.unwrap_or(0))
                .map(|(idx, _)| idx)
            else {
                break;
            };
            self.data.keys.remove(oldest_revoked);
        }
        let secret = format!("gsk_{}", random_base64url(32));
        let id = format!("key_{}", random_hex(10));
        let preview = mask_key(Some(&secret));
        let rec = ApiKeyRecord {
            id: id.clone(),
            label: trimmed.to_string(),
            key: Some(secret.clone()),
            hash: sha256_hex(&secret),
            created_at: now_ms(),
            last_used_at: None,
            revoked_at: None,
        };
        self.data.keys.push(rec);
        if let Err(err) = self.save() {
            self.data.keys = prev_keys;
            return Err(err);
        }
        Ok(json!({
            "id": id,
            "label": trimmed,
            "key": secret,
            "preview": preview,
            "copyable": true,
        }))
    }

    #[must_use]
    pub fn list_keys(&self) -> Vec<Value> {
        self.data
            .keys
            .iter()
            .filter(|k| k.revoked_at.is_none())
            .map(|k| {
                let copyable = k.key.as_deref().is_some_and(|s| !s.is_empty());
                json!({
                    "id": k.id,
                    "label": k.label,
                    "createdAt": k.created_at,
                    "lastUsedAt": k.last_used_at,
                    "revokedAt": k.revoked_at,
                    "copyable": copyable,
                    "preview": mask_key(k.key.as_deref()),
                })
            })
            .collect()
    }

    pub fn reveal_key(&self, id: &str) -> Result<Value, GatewayFault> {
        let rec = self
            .data
            .keys
            .iter()
            .find(|k| k.id == id && k.revoked_at.is_none())
            .ok_or_else(|| GatewayFault::new("KEY_NOT_FOUND", 404))?;
        let secret = rec
            .key
            .as_deref()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| GatewayFault::new("KEY_SECRET_UNAVAILABLE", 409))?;
        Ok(json!({ "id": rec.id, "label": rec.label, "key": secret }))
    }

    pub fn revoke_key(&mut self, id: &str) -> Result<(), GatewayFault> {
        let (idx, rec) = self
            .data
            .keys
            .iter_mut()
            .enumerate()
            .find(|(_, k)| k.id == id)
            .ok_or_else(|| GatewayFault::new("KEY_NOT_FOUND", 404))?;
        let prev = rec.clone();
        rec.revoked_at.get_or_insert_with(now_ms);
        rec.key = None;
        if let Err(err) = self.save() {
            if let Some(rec) = self.data.keys.get_mut(idx) {
                *rec = prev;
            }
            return Err(err);
        }
        Ok(())
    }
}

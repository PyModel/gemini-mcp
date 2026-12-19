//! Gateway API key records (`gsk_` secrets stored as SHA-256 hashes), their optional per-key
//! limits and derived state, and their lifecycle on [`StateStore`].
//!
//! Admitted requests update `requestCount` and `lastUsedAt` in memory and mark them for the
//! debounced flush ([`StateStore::flush_key_usage`]); lazy activation is saved immediately.
//! Successful generations add their tokens the same way ([`StateStore::record_key_tokens`]).

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::key_policy::{
    ClearableField, DAY_MS, KeyCreateRequest, KeyLimits, KeyPatch, expiry_conflict,
};
use super::key_usage::{TokenPrices, TokenTally, add_usage, usage_json};
use super::{StateStore, ct_eq, mask_key, now_ms, random_base64url, random_hex, sha256_hex};
use crate::gateway::error::GatewayFault;

/// Most non-revoked keys a gateway holds; revoked history is pruned to stay under it (`A-014`).
const MAX_KEYS: usize = 256;
const MAX_LABEL_BYTES: usize = 80;

#[expect(
    clippy::trivially_copy_pass_by_ref,
    reason = "serde `skip_serializing_if` passes the field by reference"
)]
fn is_true(value: &bool) -> bool {
    *value
}

#[expect(
    clippy::trivially_copy_pass_by_ref,
    reason = "serde `skip_serializing_if` passes the field by reference"
)]
fn is_zero(value: &u64) -> bool {
    *value == 0
}

fn default_true() -> bool {
    true
}

/// One stored API key. The policy fields are optional and omitted while unset, so a file
/// written before they existed loads and saves unchanged.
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
    #[serde(default = "default_true", skip_serializing_if = "is_true")]
    pub enabled: bool,
    /// Absolute expiry (ms epoch). Excludes `duration_days`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<u64>,
    /// Validity in days counted from the first admitted request. Excludes `expires_at`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_days: Option<u32>,
    /// First admitted request of a `duration_days` key (ms epoch).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub activated_at: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_limit: Option<u64>,
    /// Admitted requests; monotonic until an operator resets it.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub request_count: u64,
    /// Canonical model IDs this key may use; `None` allows every model.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allowed_models: Option<Vec<String>>,
    /// Accounts this key's requests may route to; `None` allows the whole pool.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bound_account_ids: Option<Vec<String>>,
    /// Estimated tokens of successful generations by canonical model ID; cleared with
    /// `requestCount`.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub token_usage: BTreeMap<String, TokenTally>,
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
            .field("enabled", &self.enabled)
            .field("expires_at", &self.expires_at)
            .field("duration_days", &self.duration_days)
            .field("activated_at", &self.activated_at)
            .field("request_limit", &self.request_limit)
            .field("request_count", &self.request_count)
            .field("allowed_models", &self.allowed_models)
            .field("bound_account_ids", &self.bound_account_ids)
            .field("token_usage", &self.token_usage)
            .finish()
    }
}

/// Derived key state, resolved in declaration order: the first state that applies wins.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyState {
    Disabled,
    Expired,
    QuotaExceeded,
    /// Has `duration_days` and has not been used yet.
    Pending,
    Valid,
}

impl KeyState {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Disabled => "disabled",
            Self::Expired => "expired",
            Self::QuotaExceeded => "quota_exceeded",
            Self::Pending => "pending",
            Self::Valid => "valid",
        }
    }

    /// The 401 fault for a state that refuses requests, or `None` when requests are admitted.
    #[must_use]
    pub fn denial(self) -> Option<GatewayFault> {
        let (code, message) = match self {
            Self::Disabled => (
                "API_KEY_DISABLED",
                "this API key is disabled by the gateway administrator",
            ),
            Self::Expired => ("API_KEY_EXPIRED", "this API key has expired"),
            Self::QuotaExceeded => (
                "API_KEY_QUOTA_EXCEEDED",
                "this API key has used its request limit",
            ),
            Self::Pending | Self::Valid => return None,
        };
        Some(GatewayFault::new(code, 401).with_public_message(message))
    }
}

/// Model and account restrictions an admitted key carries into its request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyGrant {
    pub key_id: String,
    pub allowed_models: Option<Vec<String>>,
    pub bound_account_ids: Option<BTreeSet<String>>,
}

impl ApiKeyRecord {
    fn new(label: String, limits: &KeyLimits, now: u64) -> (Self, String) {
        let secret = format!("gsk_{}", random_base64url(32));
        let rec = Self {
            id: format!("key_{}", random_hex(10)),
            label,
            key: Some(secret.clone()),
            hash: sha256_hex(&secret),
            created_at: now,
            last_used_at: None,
            revoked_at: None,
            enabled: limits.enabled.unwrap_or(true),
            expires_at: limits.expires_at,
            duration_days: limits.duration_days,
            activated_at: None,
            request_limit: limits.request_limit,
            request_count: 0,
            allowed_models: limits.allowed_models.clone(),
            bound_account_ids: limits.bound_account_ids.clone(),
            token_usage: BTreeMap::new(),
        };
        (rec, secret)
    }

    /// Absolute expiry, or activation plus `duration_days`; `None` for keys that never expire
    /// and for duration keys that are still pending.
    #[must_use]
    pub fn effective_expires_at(&self) -> Option<u64> {
        self.expires_at.or_else(|| {
            let days = self.duration_days?;
            let activated = self.activated_at?;
            Some(activated.saturating_add(u64::from(days).saturating_mul(DAY_MS)))
        })
    }

    #[must_use]
    pub fn state_at(&self, now: u64) -> KeyState {
        if !self.enabled {
            KeyState::Disabled
        } else if self.effective_expires_at().is_some_and(|at| now >= at) {
            KeyState::Expired
        } else if self
            .request_limit
            .is_some_and(|limit| self.request_count >= limit)
        {
            KeyState::QuotaExceeded
        } else if self.duration_days.is_some() && self.activated_at.is_none() {
            KeyState::Pending
        } else {
            KeyState::Valid
        }
    }

    /// `true` when no limit applies, so the key suits automatic client setup.
    fn is_unrestricted(&self) -> bool {
        self.enabled
            && self.expires_at.is_none()
            && self.duration_days.is_none()
            && self.request_limit.is_none()
            && self.allowed_models.is_none()
            && self.bound_account_ids.is_none()
    }

    fn list_entry(&self, now: u64, prices: &TokenPrices) -> Value {
        let mut entry = json!({
            "id": self.id,
            "label": self.label,
            "createdAt": self.created_at,
            "lastUsedAt": self.last_used_at,
            "revokedAt": self.revoked_at,
            "copyable": self.key.as_deref().is_some_and(|s| !s.is_empty()),
            "preview": mask_key(self.key.as_deref()),
            "enabled": self.enabled,
            "state": self.state_at(now).as_str(),
            "expiresAt": self.expires_at,
            "durationDays": self.duration_days,
            "activatedAt": self.activated_at,
            "effectiveExpiresAt": self.effective_expires_at(),
            "requestLimit": self.request_limit,
            "requestCount": self.request_count,
            "allowedModels": self.allowed_models,
            "boundAccountIds": self.bound_account_ids,
        });
        if let (Some(out), Value::Object(usage)) =
            (entry.as_object_mut(), usage_json(&self.token_usage, prices))
        {
            out.extend(usage);
        }
        entry
    }

    fn apply_patch(&mut self, patch: &KeyPatch) -> Result<(), GatewayFault> {
        for field in &patch.clear {
            match field {
                ClearableField::ExpiresAt => self.expires_at = None,
                ClearableField::DurationDays => {
                    self.duration_days = None;
                    self.activated_at = None;
                }
                ClearableField::RequestLimit => self.request_limit = None,
                ClearableField::AllowedModels => self.allowed_models = None,
                ClearableField::BoundAccountIds => self.bound_account_ids = None,
            }
        }
        let set = &patch.set;
        if let Some(enabled) = set.enabled {
            self.enabled = enabled;
        }
        if set.expires_at.is_some() {
            self.expires_at = set.expires_at;
        }
        if set.duration_days.is_some() {
            self.duration_days = set.duration_days;
        }
        if set.request_limit.is_some() {
            self.request_limit = set.request_limit;
        }
        if set.allowed_models.is_some() {
            self.allowed_models.clone_from(&set.allowed_models);
        }
        if set.bound_account_ids.is_some() {
            self.bound_account_ids.clone_from(&set.bound_account_ids);
        }
        if self.expires_at.is_some() && self.duration_days.is_some() {
            return Err(expiry_conflict());
        }
        Ok(())
    }

    fn grant(&self) -> KeyGrant {
        KeyGrant {
            key_id: self.id.clone(),
            allowed_models: self.allowed_models.clone(),
            bound_account_ids: self
                .bound_account_ids
                .as_ref()
                .map(|ids| ids.iter().cloned().collect()),
        }
    }
}

fn issued_json(rec: &ApiKeyRecord, secret: &str) -> Value {
    json!({
        "id": rec.id,
        "label": rec.label,
        "key": secret,
        "preview": mask_key(Some(secret)),
        "copyable": true,
    })
}

impl StateStore {
    /// Authenticates a `gsk_` key for one business request at `now` (ms epoch) and counts it.
    ///
    /// On admission this increments `requestCount` and `lastUsedAt` for the debounced flush,
    /// and activates a pending duration key, saving that before it returns.
    ///
    /// # Errors
    ///
    /// `INVALID_API_KEY` for unknown or revoked keys, `API_KEY_DISABLED`, `API_KEY_EXPIRED` or
    /// `API_KEY_QUOTA_EXCEEDED` for refused states (all 401), or the save fault when the
    /// activation cannot be persisted.
    pub fn authenticate_at(&mut self, key: &str, now: u64) -> Result<KeyGrant, GatewayFault> {
        let invalid = || GatewayFault::new("INVALID_API_KEY", 401);
        if key.is_empty() || key.len() > 256 {
            return Err(invalid());
        }
        let hash = sha256_hex(key);
        let idx = self
            .data
            .keys
            .iter()
            .position(|rec| rec.revoked_at.is_none() && ct_eq(&hash, &rec.hash))
            .ok_or_else(invalid)?;
        let rec = self.data.keys.get_mut(idx).ok_or_else(invalid)?;
        if let Some(denial) = rec.state_at(now).denial() {
            return Err(denial);
        }
        let prev = rec.clone();
        let activating = rec.duration_days.is_some() && rec.activated_at.is_none();
        if activating {
            rec.activated_at = Some(now);
        }
        rec.request_count = rec.request_count.saturating_add(1);
        rec.last_used_at = Some(now);
        let grant = rec.grant();
        if activating && let Err(err) = self.save() {
            if let Some(rec) = self.data.keys.get_mut(idx) {
                *rec = prev;
            }
            return Err(err);
        }
        if !activating {
            self.mark_deferred_dirty();
        }
        Ok(grant)
    }

    /// [`Self::authenticate_at`] with the current time.
    ///
    /// # Errors
    ///
    /// As [`Self::authenticate_at`].
    pub fn authenticate(&mut self, key: &str) -> Result<KeyGrant, GatewayFault> {
        self.authenticate_at(key, now_ms())
    }

    /// Writes counts and `lastUsedAt` changes admitted since the last flush.
    ///
    /// # Errors
    ///
    /// The save fault; the usage stays marked for the next flush.
    pub fn flush_key_usage(&mut self) -> Result<(), GatewayFault> {
        if self
            .key_usage_dirty
            .load(std::sync::atomic::Ordering::Acquire)
        {
            self.save()?;
        }
        Ok(())
    }

    fn require_known_accounts(&self, ids: Option<&Vec<String>>) -> Result<(), GatewayFault> {
        let Some(ids) = ids else {
            return Ok(());
        };
        let known: BTreeSet<&str> = self
            .data
            .accounts
            .iter()
            .filter_map(|acc| acc.get("id").and_then(Value::as_str))
            .collect();
        if ids.iter().all(|id| known.contains(id.as_str())) {
            Ok(())
        } else {
            Err(GatewayFault::bad_request("UNKNOWN_ACCOUNT_ID")
                .with_param("boundAccountIds")
                .with_public_message(
                    "`boundAccountIds` names an account this gateway does not have",
                ))
        }
    }

    /// Issues `request.count` keys (one when unset) sharing the requested limits, in one save.
    /// Returns each issued key with its plaintext; nothing is issued when the save fails.
    ///
    /// # Errors
    ///
    /// `INVALID_KEY_LABEL` and `UNKNOWN_ACCOUNT_ID` (400), `KEY_LIMIT` (409) past 256 active
    /// keys, or the save fault.
    pub fn create_keys(&mut self, request: &KeyCreateRequest) -> Result<Vec<Value>, GatewayFault> {
        let base = request.label.trim();
        if base.is_empty() || request.label.len() > MAX_LABEL_BYTES {
            return Err(GatewayFault::bad_request("INVALID_KEY_LABEL"));
        }
        let count = request.count.unwrap_or(1);
        let labels: Vec<String> = if count > 1 {
            (1..=count).map(|n| format!("{base}-{n}")).collect()
        } else {
            vec![base.to_string()]
        };
        if labels.iter().any(|l| l.len() > MAX_LABEL_BYTES) {
            return Err(GatewayFault::bad_request("INVALID_KEY_LABEL"));
        }
        self.require_known_accounts(request.limits.bound_account_ids.as_ref())?;
        let active = self
            .data
            .keys
            .iter()
            .filter(|k| k.revoked_at.is_none())
            .count();
        if active + labels.len() > MAX_KEYS {
            return Err(GatewayFault::new("KEY_LIMIT", 409));
        }
        let prev_keys = self.data.keys.clone();
        // Keep revoked history bounded so revoking keys frees capacity (`A-014`).
        while self.data.keys.len() + labels.len() > MAX_KEYS {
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
        let now = now_ms();
        let mut issued = Vec::with_capacity(labels.len());
        for label in labels {
            let (rec, secret) = ApiKeyRecord::new(label, &request.limits, now);
            issued.push(issued_json(&rec, &secret));
            self.data.keys.push(rec);
        }
        if let Err(err) = self.save() {
            self.data.keys = prev_keys;
            return Err(err);
        }
        Ok(issued)
    }

    /// Issues one unrestricted key; the CLI, client setup and tests use this.
    ///
    /// # Errors
    ///
    /// As [`Self::create_keys`].
    pub fn create_key(&mut self, label: &str) -> Result<Value, GatewayFault> {
        let request = KeyCreateRequest {
            label: label.to_string(),
            count: None,
            limits: KeyLimits::default(),
        };
        self.create_keys(&request)?
            .into_iter()
            .next()
            .ok_or_else(|| GatewayFault::new("INTERNAL_ERROR", 500))
    }

    #[must_use]
    pub fn list_keys(&self) -> Vec<Value> {
        let now = now_ms();
        self.data
            .keys
            .iter()
            .filter(|k| k.revoked_at.is_none())
            .map(|k| k.list_entry(now, &self.runtime_token_prices))
            .collect()
    }

    /// Plaintext of the first active key without limits, for automatic client setup.
    #[must_use]
    pub fn first_unrestricted_key_secret(&self) -> Option<String> {
        self.data
            .keys
            .iter()
            .filter(|k| k.revoked_at.is_none() && k.is_unrestricted())
            .find_map(|k| k.key.clone().filter(|s| !s.is_empty()))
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

    /// Applies `edit` to the active key `id`, saves, and returns its list entry; the record is
    /// restored when validation or the save fails.
    fn edit_key(
        &mut self,
        id: &str,
        edit: impl FnOnce(&mut ApiKeyRecord) -> Result<(), GatewayFault>,
    ) -> Result<Value, GatewayFault> {
        let idx = self
            .data
            .keys
            .iter()
            .position(|k| k.id == id && k.revoked_at.is_none())
            .ok_or_else(|| GatewayFault::new("KEY_NOT_FOUND", 404))?;
        let rec = self
            .data
            .keys
            .get_mut(idx)
            .ok_or_else(|| GatewayFault::new("KEY_NOT_FOUND", 404))?;
        let prev = rec.clone();
        let result = edit(rec).and_then(|()| self.save());
        let Some(rec) = self.data.keys.get_mut(idx) else {
            return Err(GatewayFault::new("KEY_NOT_FOUND", 404));
        };
        if let Err(err) = result {
            *rec = prev;
            return Err(err);
        }
        Ok(rec.list_entry(now_ms(), &self.runtime_token_prices))
    }

    /// Applies an Admin API patch to key `id`.
    ///
    /// # Errors
    ///
    /// `KEY_NOT_FOUND` (404), `UNKNOWN_ACCOUNT_ID` and `KEY_EXPIRY_CONFLICT` (400), or the
    /// save fault.
    pub fn patch_key(&mut self, id: &str, patch: &KeyPatch) -> Result<Value, GatewayFault> {
        self.require_known_accounts(patch.set.bound_account_ids.as_ref())?;
        self.edit_key(id, |rec| rec.apply_patch(patch))
    }

    /// Zeroes `requestCount` and the token usage of key `id`.
    ///
    /// # Errors
    ///
    /// `KEY_NOT_FOUND` (404) or the save fault.
    pub fn reset_key_usage(&mut self, id: &str) -> Result<Value, GatewayFault> {
        self.edit_key(id, |rec| {
            rec.request_count = 0;
            rec.token_usage.clear();
            Ok(())
        })
    }

    /// Adds a successful generation's tokens on `model` to the active key `id`, for the
    /// debounced flush. A key revoked meanwhile is skipped.
    pub fn record_key_tokens(&mut self, id: &str, model: &str, tokens: TokenTally) {
        if tokens.is_zero() {
            return;
        }
        if let Some(rec) = self
            .data
            .keys
            .iter_mut()
            .find(|k| k.id == id && k.revoked_at.is_none())
        {
            add_usage(&mut rec.token_usage, model, tokens);
            self.mark_deferred_dirty();
        }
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

#[cfg(test)]
mod tests;

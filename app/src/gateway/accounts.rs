//! Account lifecycle, OAuth login flows (with real loopback callback listener),
//! cached access-token refresh, and bounded quota-refresh job tracking.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{Value, json};
use url::Url;

use crate::gateway::account_meta::QuotaRefreshJob;
pub use crate::gateway::accounts_loopback::{
    LoginSideEffects, complete_login_flow_remote, fetch_google_identity, record_login_side_effects,
    start_login_with_loopback, start_login_with_loopback_opts,
};
pub(super) use crate::gateway::accounts_loopback::{
    clear_failure_state, persist_account_edit, require_account,
};
use crate::gateway::environment::EnvSnapshot;
use crate::gateway::error::GatewayFault;
use crate::gateway::media_upload::ScottyBlobCache;
use crate::gateway::state::{StateStore, ct_eq, now_ms, random_base64url, random_hex};
use crate::wire::oauth::{
    GOOGLE_TOKEN_ENDPOINT, OAuthProfile, PkcePair, build_google_auth_url, exchange_auth_code,
    generate_pkce, refresh_access_token,
};

const LOGIN_FLOW_TTL_MS: u64 = 10 * 60 * 1000;
const MAX_FLOWS: usize = 64;
const MAX_QUOTA_JOBS: usize = 64;

#[derive(Clone)]
struct CachedAccessToken {
    token: String,
    expires_at_ms: u64,
}

impl fmt::Debug for CachedAccessToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CachedAccessToken")
            .field("token", &"[redacted]")
            .field("expires_at_ms", &self.expires_at_ms)
            .finish()
    }
}

#[derive(Clone)]
pub struct LoginFlow {
    pub id: String,
    pub label: String,
    pub explicit_label: bool,
    pub account_id: Option<String>,
    pub accept_terms: bool,
    pub state: String,
    pub redirect_uri: String,
    pub auth_url: String,
    pub pkce: PkcePair,
    pub status: String,
    pub phase: String,
    pub error_code: Option<String>,
    pub created_at: u64,
    pub terms_status: Option<String>,
    pub terms_evidence: Option<Value>,
}

impl fmt::Debug for LoginFlow {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LoginFlow")
            .field("id", &self.id)
            .field("label", &self.label)
            .field("status", &self.status)
            .finish_non_exhaustive()
    }
}

impl LoginFlow {
    #[must_use]
    pub fn to_public_json(&self) -> Value {
        let external_status = if self.status == "completing" {
            "pending"
        } else {
            self.status.as_str()
        };
        let expires_at = self.created_at.saturating_add(LOGIN_FLOW_TTL_MS);
        let mut obj = json!({
            "id": self.id,
            "flowId": self.id,
            "label": self.label,
            "status": external_status,
            "phase": self.phase,
            "authUrl": self.auth_url,
            "authorizationUrl": self.auth_url,
            "callbackUrl": self.redirect_uri,
            "createdAt": self.created_at,
            "expiresAt": expires_at,
            "acceptTerms": self.accept_terms,
            "termsStatus": self.terms_status,
        });
        if let (Some(map), Some(ev)) = (obj.as_object_mut(), self.terms_evidence.as_ref()) {
            map.insert("termsEvidence".into(), ev.clone());
        }
        if let (Some(map), Some(code)) = (obj.as_object_mut(), self.error_code.as_ref()) {
            map.insert("errorCode".into(), Value::String(code.clone()));
        }
        obj
    }
}

#[derive(Debug, Clone)]
struct StagedRotation {
    generation: u64,
    source_rt: String,
    new_rt: String,
}

pub struct AccountManager {
    pub callback_host: String,
    pub callback_port: u16,
    pub token_endpoint: String,
    access_cache: BTreeMap<String, CachedAccessToken>,
    rotated_refresh_tokens: BTreeMap<String, StagedRotation>,
    credential_generations: BTreeMap<String, u64>,
    refresh_inflight: BTreeMap<String, (u64, tokio::sync::watch::Receiver<bool>)>,
    next_refresh_id: u64,
    flows: BTreeMap<String, LoginFlow>,
    flow_listeners: BTreeMap<String, tokio::task::JoinHandle<()>>,
    quota_jobs: BTreeMap<String, QuotaRefreshJob>,
    blob_cache: Arc<ScottyBlobCache>,
}

impl fmt::Debug for AccountManager {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AccountManager")
            .field("callback_host", &self.callback_host)
            .field("callback_port", &self.callback_port)
            .field("flows", &self.flows.len())
            .field("quota_jobs", &self.quota_jobs.len())
            .finish_non_exhaustive()
    }
}

impl Default for AccountManager {
    fn default() -> Self {
        Self::new("127.0.0.1".into(), 18765, GOOGLE_TOKEN_ENDPOINT.to_string())
    }
}

impl Drop for AccountManager {
    fn drop(&mut self) {
        self.abort_all_listeners();
    }
}

impl AccountManager {
    #[must_use]
    pub fn new(callback_host: String, callback_port: u16, token_endpoint: String) -> Self {
        Self {
            callback_host,
            callback_port,
            token_endpoint,
            access_cache: BTreeMap::new(),
            rotated_refresh_tokens: BTreeMap::new(),
            credential_generations: BTreeMap::new(),
            refresh_inflight: BTreeMap::new(),
            next_refresh_id: 1,
            flows: BTreeMap::new(),
            flow_listeners: BTreeMap::new(),
            quota_jobs: BTreeMap::new(),
            blob_cache: Arc::new(ScottyBlobCache::default()),
        }
    }

    /// Returns the shared per-account SHA-256 Scotty blob cache (`G-09`).
    #[must_use]
    pub fn blob_cache(&self) -> Arc<ScottyBlobCache> {
        Arc::clone(&self.blob_cache)
    }

    pub fn abort_all_listeners(&mut self) {
        for (_, handle) in std::mem::take(&mut self.flow_listeners) {
            handle.abort();
        }
    }

    pub fn profile_from_store(store: &StateStore) -> Result<OAuthProfile, GatewayFault> {
        store
            .effective_oauth_profile()
            .ok_or_else(|| GatewayFault::new("OAUTH_PROFILE_REQUIRED", 409))
    }

    fn sweep_flows(&mut self) {
        let now = now_ms();
        let expired: Vec<String> = self
            .flows
            .iter()
            .filter(|(_, f)| {
                (f.status == "pending" || f.status == "completing")
                    && now.saturating_sub(f.created_at) >= LOGIN_FLOW_TTL_MS
            })
            .map(|(k, _)| k.clone())
            .collect();
        for id in expired {
            if let Some(f) = self.flows.get_mut(&id) {
                f.status = "expired".into();
            }
            if let Some(h) = self.flow_listeners.remove(&id) {
                h.abort();
            }
        }
        while self.flows.len() > MAX_FLOWS {
            let oldest = self
                .flows
                .iter()
                .filter(|(_, f)| f.status != "pending" && f.status != "completing")
                .min_by_key(|(_, f)| f.created_at)
                .map(|(k, _)| k.clone());
            let Some(k) = oldest else { break };
            self.flows.remove(&k);
            if let Some(h) = self.flow_listeners.remove(&k) {
                h.abort();
            }
        }
    }

    /// Validates all preconditions before binding the loopback TCP listener (`A-005`).
    pub fn validate_begin_login(
        &mut self,
        store: &StateStore,
        label: Option<&str>,
        account_id: Option<&str>,
    ) -> Result<(String, OAuthProfile), GatewayFault> {
        self.validate_begin_login_opts(store, label, account_id, false)
    }

    pub(crate) fn validate_begin_login_opts(
        &mut self,
        store: &StateStore,
        label: Option<&str>,
        account_id: Option<&str>,
        allow_replace_pending: bool,
    ) -> Result<(String, OAuthProfile), GatewayFault> {
        self.sweep_flows();
        let resolved_label = match label {
            Some(raw) => {
                let trimmed = raw.trim();
                if trimmed.is_empty() || trimmed.len() > 80 {
                    return Err(GatewayFault::bad_request("INVALID_ACCOUNT_LABEL"));
                }
                trimmed.to_string()
            }
            None => "Google Account".to_string(),
        };
        if let Some(aid) = account_id {
            if aid.trim().is_empty() || aid.len() > 128 {
                return Err(GatewayFault::bad_request("INVALID_ACCOUNT_ID"));
            }
            let exists = store
                .data
                .accounts
                .iter()
                .any(|a| a.get("id").and_then(Value::as_str) == Some(aid));
            if !exists {
                return Err(GatewayFault::new("ACCOUNT_NOT_FOUND", 404));
            }
        }
        let blocked = if allow_replace_pending {
            self.flows.values().any(|f| f.status == "completing")
        } else {
            self.flows
                .values()
                .any(|f| f.status == "pending" || f.status == "completing")
        };
        if blocked {
            return Err(GatewayFault::new("LOGIN_ALREADY_PENDING", 409));
        }
        let profile = Self::profile_from_store(store)?;
        Ok((resolved_label, profile))
    }

    pub fn begin_login(
        &mut self,
        store: &StateStore,
        label: Option<&str>,
        account_id: Option<String>,
        actual_port: Option<u16>,
        accept_terms: bool,
    ) -> Result<LoginFlow, GatewayFault> {
        let (resolved_label, profile) =
            self.validate_begin_login(store, label, account_id.as_deref())?;
        let pkce = generate_pkce();
        let state = random_base64url(24);
        let id = format!("flow-{}", random_hex(12));
        let port = actual_port.unwrap_or(self.callback_port);
        let redirect_uri = format!("http://localhost:{port}");
        let auth_url = build_google_auth_url(&profile, &redirect_uri, &state, &pkce.challenge)?;
        let flow = LoginFlow {
            id: id.clone(),
            label: resolved_label,
            explicit_label: label.is_some(),
            account_id,
            accept_terms,
            state,
            redirect_uri,
            auth_url,
            pkce,
            status: "pending".into(),
            phase: "oauth".into(),
            error_code: None,
            created_at: now_ms(),
            terms_status: None,
            terms_evidence: None,
        };
        self.flows.insert(id, flow.clone());
        Ok(flow)
    }

    pub fn attach_listener(&mut self, flow_id: &str, handle: tokio::task::JoinHandle<()>) {
        if let Some(prev) = self.flow_listeners.insert(flow_id.to_string(), handle) {
            prev.abort();
        }
    }

    pub(crate) fn finish_abandoned_listener(&mut self, flow_id: &str) {
        self.flow_listeners.remove(flow_id);
        let now = now_ms();
        if let Some(f) = self.flows.get_mut(flow_id)
            && f.status == "pending"
        {
            if now.saturating_sub(f.created_at) >= LOGIN_FLOW_TTL_MS {
                f.status = "expired".into();
            } else {
                f.status = "failed".into();
                f.error_code = Some("OAUTH_LISTENER_UNAVAILABLE".into());
            }
        }
    }

    pub fn get_flow(&mut self, id: &str) -> Result<Value, GatewayFault> {
        self.sweep_flows();
        self.flows
            .get(id)
            .map(LoginFlow::to_public_json)
            .ok_or_else(|| GatewayFault::new("LOGIN_FLOW_NOT_FOUND", 404))
    }

    pub fn cancel_flow(&mut self, id: &str) -> Result<(), GatewayFault> {
        if let Some(h) = self.take_flow_cancel(id)? {
            h.abort();
        }
        Ok(())
    }

    pub(crate) fn take_flow_cancel(
        &mut self,
        id: &str,
    ) -> Result<Option<tokio::task::JoinHandle<()>>, GatewayFault> {
        let handle = self.flow_listeners.remove(id);
        self.flows
            .remove(id)
            .map(|_| handle)
            .ok_or_else(|| GatewayFault::new("LOGIN_FLOW_NOT_FOUND", 404))
    }

    /// Cancels all idle `pending` login flows (marking them `cancelled` so any polling tab stops
    /// cleanly) and returns their listener handles so the caller can abort+await them outside the
    /// mutex before rebinding the loopback port. Active `completing` flows are never clobbered.
    pub(crate) fn take_pending_flows_for_cancel(
        &mut self,
    ) -> Result<(usize, Vec<tokio::task::JoinHandle<()>>), GatewayFault> {
        self.sweep_flows();
        if self.flows.values().any(|f| f.status == "completing") {
            return Err(GatewayFault::new("LOGIN_ALREADY_PENDING", 409));
        }
        let pending_ids: Vec<String> = self
            .flows
            .iter()
            .filter(|(_, f)| f.status == "pending")
            .map(|(k, _)| k.clone())
            .collect();
        let mut handles = Vec::new();
        for id in &pending_ids {
            if let Some(f) = self.flows.get_mut(id) {
                f.status = "cancelled".into();
            }
            if let Some(h) = self.flow_listeners.remove(id) {
                handles.push(h);
            }
        }
        Ok((pending_ids.len(), handles))
    }

    pub fn fail_flow(&mut self, id: &str) {
        self.fail_flow_with_code(id, None, true);
    }

    pub(crate) fn fail_flow_with_code(
        &mut self,
        id: &str,
        error_code: Option<&str>,
        abort_listener: bool,
    ) {
        if let Some(f) = self.flows.get_mut(id)
            && f.status == "completing"
        {
            f.status = "failed".into();
            if let Some(code) = error_code {
                f.error_code = Some(code.to_string());
            }
        }
        if abort_listener && let Some(h) = self.flow_listeners.remove(id) {
            h.abort();
        }
    }

    /// Validates callback URL/state in constant time and atomically claims the flow
    /// (`pending` -> `completing`) so concurrent `/callback` requests cannot race.
    pub fn prepare_complete_login(
        &mut self,
        store: &StateStore,
        flow_id: &str,
        callback_url: &str,
    ) -> Result<(OAuthProfile, LoginFlow, String), GatewayFault> {
        self.prepare_complete_login_inner(store, flow_id, callback_url, true)
    }

    pub(crate) fn prepare_complete_login_inner(
        &mut self,
        store: &StateStore,
        flow_id: &str,
        callback_url: &str,
        abort_listener: bool,
    ) -> Result<(OAuthProfile, LoginFlow, String), GatewayFault> {
        self.sweep_flows();
        let trimmed_cb = callback_url.trim();
        if trimmed_cb.is_empty() || trimmed_cb.len() > 4096 {
            return Err(GatewayFault::bad_request("INVALID_CALLBACK_URL"));
        }
        let parsed = if trimmed_cb.starts_with("http://") || trimmed_cb.starts_with("https://") {
            Url::parse(trimmed_cb)
        } else {
            let query = trimmed_cb.split_once('?').map_or(trimmed_cb, |(_, q)| q);
            Url::parse(&format!("http://127.0.0.1/?{query}"))
        }
        .map_err(|_| GatewayFault::bad_request("INVALID_CALLBACK_URL"))?;

        let mut code = None;
        let mut got_state = None;
        let mut has_error = false;
        for (k, v) in parsed.query_pairs() {
            if k == "code" {
                code = Some(v.into_owned());
            } else if k == "state" {
                got_state = Some(v.into_owned());
            } else if k == "error" {
                has_error = true;
            }
        }
        let flow = self
            .flows
            .get_mut(flow_id)
            .ok_or_else(|| GatewayFault::new("LOGIN_FLOW_NOT_FOUND", 404))?;
        if flow.status != "pending" {
            return Err(GatewayFault::new("LOGIN_ALREADY_USED", 409));
        }
        let Some(ref st) = got_state else {
            return Err(GatewayFault::bad_request("INVALID_OAUTH_STATE"));
        };
        if !ct_eq(st, &flow.state) {
            return Err(GatewayFault::bad_request("INVALID_OAUTH_STATE"));
        }
        if has_error {
            flow.status = "declined".into();
            if abort_listener && let Some(h) = self.flow_listeners.remove(flow_id) {
                h.abort();
            }
            return Err(GatewayFault::bad_request("LOGIN_DECLINED"));
        }
        let auth_code = code
            .filter(|c| !c.is_empty())
            .ok_or_else(|| GatewayFault::bad_request("INVALID_CALLBACK_URL"))?;
        let profile = Self::profile_from_store(store)?;
        flow.status = "completing".into();
        Ok((profile, flow.clone(), auth_code))
    }

    pub fn finalize_complete_login(
        &mut self,
        store: &mut StateStore,
        flow_id: &str,
        flow: &LoginFlow,
        access_token: String,
        refresh_token: Option<String>,
        expires_in_secs: u64,
    ) -> Result<Value, GatewayFault> {
        self.finalize_complete_login_inner(
            store,
            flow_id,
            flow,
            access_token,
            refresh_token,
            expires_in_secs,
            true,
        )
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "internal OAuth completion commit"
    )]
    pub(crate) fn finalize_complete_login_inner(
        &mut self,
        store: &mut StateStore,
        flow_id: &str,
        flow: &LoginFlow,
        access_token: String,
        refresh_token: Option<String>,
        expires_in_secs: u64,
        abort_listener: bool,
    ) -> Result<Value, GatewayFault> {
        // A-021: revalidate active completing flow before mutating durable state.
        let still_active = self
            .flows
            .get(flow_id)
            .is_some_and(|f| f.status == "completing");
        if !still_active {
            return Err(GatewayFault::new("LOGIN_CANCELLED", 409));
        }
        // A-022: mark flow failed on missing refresh token so future logins are not wedged.
        let Some(rt) = refresh_token.filter(|s| !s.is_empty()) else {
            self.fail_flow_with_code(flow_id, Some("OAUTH_REFRESH_TOKEN_MISSING"), abort_listener);
            return Err(GatewayFault::new("OAUTH_REFRESH_TOKEN_MISSING", 502));
        };
        let account_id = flow
            .account_id
            .clone()
            .unwrap_or_else(|| format!("acc_{}", random_hex(10)));
        let now = now_ms();
        let prev_accounts = store.data.accounts.clone();
        let terms_status = if flow.accept_terms {
            "accepted"
        } else {
            "unknown"
        };
        let terms_obj = if flow.accept_terms {
            Some(json!({
                "status": "accepted",
                "accepted": true,
                "confirmedAt": now,
                "source": "operator_confirmed",
            }))
        } else {
            None
        };

        if let Some(existing) = store
            .data
            .accounts
            .iter_mut()
            .find(|a| a.get("id").and_then(Value::as_str) == Some(account_id.as_str()))
            .and_then(Value::as_object_mut)
        {
            // A-002: preserve existing label on reconnect unless explicitly overridden,
            // and clear stale auth_error / login_required status so routing resumes.
            let has_existing_label = existing
                .get("label")
                .and_then(Value::as_str)
                .is_some_and(|s| !s.trim().is_empty());
            if flow.explicit_label || !has_existing_label {
                existing.insert("label".into(), Value::String(flow.label.clone()));
            }
            existing.insert("enabled".into(), Value::Bool(true));
            existing.insert("refreshToken".into(), Value::String(rt));
            existing.insert("updatedAt".into(), Value::from(now));
            existing.remove("status");
            existing.remove("lastError");
            if let Some(t) = terms_obj {
                existing.insert("terms".into(), t);
            }
        } else {
            let mut rec = json!({
                "id": account_id,
                "label": flow.label,
                "enabled": true,
                "refreshToken": rt,
                "createdAt": now,
                "updatedAt": now,
                "modelStates": {},
            });
            if let (Some(obj), Some(t)) = (rec.as_object_mut(), terms_obj) {
                obj.insert("terms".into(), t);
            }
            store.data.accounts.push(rec);
        }
        if let Err(err) = store.save() {
            store.data.accounts = prev_accounts;
            self.fail_flow_with_code(flow_id, Some(&err.code), abort_listener);
            return Err(err);
        }
        // Only retire staged rotations and advance credential generation after reconnect saves cleanly.
        let gen_entry = self
            .credential_generations
            .entry(account_id.clone())
            .or_insert(0);
        *gen_entry = gen_entry.saturating_add(1);
        self.rotated_refresh_tokens.remove(&account_id);
        let ttl_ms = expires_in_secs
            .clamp(1, 31_536_000)
            .saturating_mul(1000)
            .saturating_sub(60_000);
        self.access_cache.insert(
            account_id.clone(),
            CachedAccessToken {
                token: access_token,
                expires_at_ms: now.saturating_add(ttl_ms),
            },
        );
        if let Some(f) = self.flows.get_mut(flow_id) {
            f.status = "completed".into();
            f.terms_status = Some(terms_status.into());
        }
        if abort_listener && let Some(h) = self.flow_listeners.remove(flow_id) {
            h.abort();
        }
        Ok(json!({ "ok": true, "accountId": account_id, "termsStatus": terms_status }))
    }

    #[must_use]
    pub fn cached_access_token(&self, account_id: &str) -> Option<String> {
        let entry = self.access_cache.get(account_id)?;
        (entry.expires_at_ms > now_ms()).then(|| entry.token.clone())
    }

    pub fn cache_access_token(&mut self, account_id: String, token: String, expires_in_secs: u64) {
        let ttl_ms = expires_in_secs
            .clamp(1, 31_536_000)
            .saturating_mul(1000)
            .saturating_sub(60_000);
        self.access_cache.insert(
            account_id,
            CachedAccessToken {
                token,
                expires_at_ms: now_ms().saturating_add(ttl_ms),
            },
        );
    }

    pub fn evict_access_token(&mut self, account_id: &str) {
        self.access_cache.remove(account_id);
    }

    /// Coordinates concurrent OAuth refreshes for the same account so N simultaneous cache misses
    /// coalesce into a single outbound refresh request without lost wakeups (`watch::channel`).
    pub(crate) fn begin_or_join_token_refresh(
        &mut self,
        account_id: &str,
    ) -> Result<(u64, tokio::sync::watch::Sender<bool>), tokio::sync::watch::Receiver<bool>> {
        if let Some((_, existing_rx)) = self.refresh_inflight.get(account_id) {
            return Err(existing_rx.clone());
        }
        let id = self.next_refresh_id;
        self.next_refresh_id = self.next_refresh_id.wrapping_add(1);
        let (tx, rx) = tokio::sync::watch::channel(false);
        self.refresh_inflight
            .insert(account_id.to_string(), (id, rx));
        Ok((id, tx))
    }

    pub(crate) fn finish_token_refresh(&mut self, account_id: &str, refresh_id: u64) {
        if self
            .refresh_inflight
            .get(account_id)
            .is_some_and(|(id, _)| *id == refresh_id)
        {
            self.refresh_inflight.remove(account_id);
        }
    }

    pub fn update_account(
        &mut self,
        store: &mut StateStore,
        id: &str,
        patch: &Value,
    ) -> Result<(), GatewayFault> {
        let Some(po) = patch.as_object() else {
            return Err(GatewayFault::bad_request("INVALID_JSON"));
        };
        for k in po.keys() {
            if !matches!(k.as_str(), "label" | "enabled" | "priority") {
                return Err(GatewayFault::bad_request("UNSUPPORTED_PARAMETER"));
            }
        }
        let (idx, slot) = store
            .data
            .accounts
            .iter_mut()
            .enumerate()
            .find(|(_, a)| a.get("id").and_then(Value::as_str) == Some(id))
            .ok_or_else(|| GatewayFault::new("ACCOUNT_NOT_FOUND", 404))?;
        // A-019: validate complete patch against a clone before mutating durable state.
        let mut candidate = slot.clone();
        if let Some(acc) = candidate.as_object_mut() {
            if let Some(label) = po.get("label") {
                let s = label
                    .as_str()
                    .map(str::trim)
                    .filter(|s| !s.is_empty() && s.len() <= 80)
                    .ok_or_else(|| GatewayFault::bad_request("INVALID_ACCOUNT_LABEL"))?;
                acc.insert("label".into(), Value::String(s.to_string()));
            }
            if let Some(enabled) = po.get("enabled") {
                let b = enabled
                    .as_bool()
                    .ok_or_else(|| GatewayFault::bad_request("INVALID_ACCOUNT_UPDATE"))?;
                acc.insert("enabled".into(), Value::Bool(b));
            }
            if let Some(priority) = po.get("priority") {
                let p = priority
                    .as_u64()
                    .filter(|&v| v <= 1000)
                    .ok_or_else(|| GatewayFault::bad_request("INVALID_ACCOUNT_UPDATE"))?;
                acc.insert("priority".into(), Value::from(p));
            }
            acc.insert("updatedAt".into(), Value::from(now_ms()));
        }
        let prev = std::mem::replace(slot, candidate);
        if let Err(err) = store.save() {
            if let Some(slot) = store.data.accounts.get_mut(idx) {
                *slot = prev;
            }
            return Err(err);
        }
        Ok(())
    }

    pub fn remove_account(&mut self, store: &mut StateStore, id: &str) -> Result<(), GatewayFault> {
        let idx = store
            .data
            .accounts
            .iter()
            .position(|a| a.get("id").and_then(Value::as_str) == Some(id))
            .ok_or_else(|| GatewayFault::new("ACCOUNT_NOT_FOUND", 404))?;
        let prev = store.data.accounts.remove(idx);
        if let Err(err) = store.save() {
            store.data.accounts.insert(idx, prev);
            return Err(err);
        }
        self.access_cache.remove(id);
        self.blob_cache.delete_account(id);
        Ok(())
    }

    pub fn start_quota_refresh_job(&mut self, store: &StateStore) -> (String, Value, bool) {
        // A-025: reuse an already-running bulk quota refresh job instead of spawning duplicates.
        if let Some(running) = self.quota_jobs.values().find(|j| j.status == "running") {
            return (
                running.id.clone(),
                json!({ "reused": true, "job": running.to_json() }),
                false,
            );
        }
        let now = now_ms();
        let id = format!(
            "quota_refresh_{}-{}-{}-{}-{}",
            random_hex(4),
            random_hex(2),
            random_hex(2),
            random_hex(2),
            random_hex(6)
        );
        while self.quota_jobs.len() >= MAX_QUOTA_JOBS {
            let Some(oldest) = self
                .quota_jobs
                .iter()
                .filter(|(_, j)| j.status != "running")
                .min_by_key(|(_, j)| j.started_at)
                .map(|(k, _)| k.clone())
            else {
                break;
            };
            self.quota_jobs.remove(&oldest);
        }
        let total = store.data.accounts.len();
        let job = QuotaRefreshJob {
            id: id.clone(),
            status: if total == 0 { "completed" } else { "running" }.into(),
            started_at: now,
            finished_at: (total == 0).then_some(now),
            total,
            completed: 0,
            refreshed: 0,
            failed: 0,
            results: Vec::new(),
        };
        let out = job.to_json();
        self.quota_jobs.insert(id.clone(), job);
        (id, json!({ "reused": false, "job": out }), total > 0)
    }

    pub fn finish_quota_refresh_job(
        &mut self,
        id: &str,
        refreshed: usize,
        failed: usize,
        results: Vec<Value>,
    ) {
        if let Some(job) = self.quota_jobs.get_mut(id) {
            job.status = "completed".into();
            job.finished_at = Some(now_ms());
            job.completed = job.total;
            job.refreshed = refreshed;
            job.failed = failed;
            job.results = results;
        }
    }

    pub fn get_quota_refresh_job(&self, id: &str) -> Result<Value, GatewayFault> {
        self.quota_jobs
            .get(id)
            .map(QuotaRefreshJob::to_json)
            .ok_or_else(|| GatewayFault::new("QUOTA_REFRESH_JOB_NOT_FOUND", 404))
    }

    /// Exchanges OAuth code outside any lock.
    pub async fn exchange_code_remote(
        profile: &OAuthProfile,
        code: &str,
        redirect_uri: &str,
        verifier: &str,
        token_endpoint: &str,
        env: &EnvSnapshot,
    ) -> Result<(String, Option<String>, u64), GatewayFault> {
        let res = exchange_auth_code(
            profile,
            code,
            redirect_uri,
            verifier,
            token_endpoint,
            Duration::from_secs(30),
            env,
        )
        .await?;
        Ok((res.access_token, res.refresh_token, res.expires_in_secs))
    }

    /// Refreshes an account access token outside any lock under the caller's remaining budget (`A-010`).
    /// Returns `(access_token, optional_rotated_refresh_token, expires_in_secs)`.
    pub async fn refresh_token_remote(
        profile: &OAuthProfile,
        refresh_token: &str,
        token_endpoint: &str,
        timeout: Duration,
        env: &EnvSnapshot,
    ) -> Result<(String, Option<String>, u64), GatewayFault> {
        let res = refresh_access_token(
            profile,
            refresh_token,
            token_endpoint,
            timeout.min(Duration::from_secs(30)),
            env,
        )
        .await?;
        Ok((res.access_token, res.refresh_token, res.expires_in_secs))
    }

    /// Persists a Google-rotated `refresh_token` if present.
    pub fn persist_rotated_refresh_token(
        &self,
        store: &mut StateStore,
        id: &str,
        new_refresh_token: &str,
    ) -> Result<(), GatewayFault> {
        if new_refresh_token.is_empty() {
            return Ok(());
        }
        let now = now_ms();
        let _ = persist_account_edit(store, id, |acc| {
            acc.insert(
                "refreshToken".into(),
                Value::String(new_refresh_token.to_string()),
            );
            acc.insert("updatedAt".into(), Value::from(now));
        })?;
        Ok(())
    }

    /// Returns the account's current credential generation (incremented on successful reconnect).
    #[must_use]
    pub fn credential_generation(&self, id: &str) -> u64 {
        self.credential_generations.get(id).copied().unwrap_or(0)
    }

    /// Returns the most recent refresh token for `id` (preferring an unpersisted rotated token
    /// matching the current credential generation).
    #[must_use]
    pub fn latest_refresh_token(&self, id: &str, fallback: &str) -> String {
        let cur_gen = self.credential_generation(id);
        self.rotated_refresh_tokens
            .get(id)
            .filter(|s| s.generation == cur_gen)
            .map_or_else(|| fallback.to_string(), |s| s.new_rt.clone())
    }

    /// Stages a Google-rotated `refresh_token` in RAM if its originating credential generation
    /// is still current.
    pub fn record_rotated_refresh_token(
        &mut self,
        id: String,
        generation: u64,
        source_rt: String,
        new_rt: String,
    ) {
        if !new_rt.is_empty() && self.credential_generation(&id) == generation {
            self.rotated_refresh_tokens.insert(
                id,
                StagedRotation {
                    generation,
                    source_rt,
                    new_rt,
                },
            );
        }
    }

    /// Atomically flushes a staged rotated `refresh_token` into `state.json` if it still matches
    /// the current credential generation and persisted token. Retains the staged token on save
    /// error so a later flush retries it.
    pub fn flush_rotated_refresh_token(
        &mut self,
        store: &mut StateStore,
        id: &str,
    ) -> Result<Option<String>, GatewayFault> {
        let Some(staged) = self.rotated_refresh_tokens.get(id).cloned() else {
            return Ok(None);
        };
        if self.credential_generation(id) != staged.generation {
            self.rotated_refresh_tokens.remove(id);
            return Ok(None);
        }
        let cur_stored = store
            .data
            .accounts
            .iter()
            .find(|a| a.get("id").and_then(Value::as_str) == Some(id))
            .and_then(|a| a.get("refreshToken").and_then(Value::as_str));
        if cur_stored.is_some_and(|cur| cur != staged.source_rt && cur != staged.new_rt) {
            self.rotated_refresh_tokens.remove(id);
            return Ok(None);
        }
        self.persist_rotated_refresh_token(store, id, &staged.new_rt)?;
        if self
            .rotated_refresh_tokens
            .get(id)
            .is_some_and(|c| c.generation == staged.generation && c.new_rt == staged.new_rt)
        {
            self.rotated_refresh_tokens.remove(id);
        }
        Ok(Some(staged.new_rt))
    }

    /// Marks an account `status = "auth_error"` when Google permanently revokes its OAuth token.
    pub fn mark_account_auth_error(&mut self, store: &mut StateStore, id: &str, error_code: &str) {
        self.access_cache.remove(id);
        self.rotated_refresh_tokens.remove(id);
        let now = now_ms();
        let _ = persist_account_edit(store, id, |acc| {
            acc.insert("status".into(), Value::String("auth_error".into()));
            acc.insert("lastError".into(), Value::String(error_code.to_string()));
            acc.insert("updatedAt".into(), Value::from(now));
        });
    }

    /// Delegates to [`complete_login_flow_remote`] for manual `/callback` and CLI paste flows.
    pub async fn complete_login_flow_remote(
        store_mu: &Mutex<StateStore>,
        accounts_mu: &Mutex<AccountManager>,
        flow_id: &str,
        callback_url: &str,
        env: &EnvSnapshot,
    ) -> Result<Value, GatewayFault> {
        complete_login_flow_remote(store_mu, accounts_mu, flow_id, callback_url, env, true).await
    }

    /// Delegates to [`fetch_google_identity`].
    pub async fn fetch_google_identity(
        access_token: &str,
        env: &EnvSnapshot,
    ) -> Result<(String, String), GatewayFault> {
        fetch_google_identity(access_token, env).await
    }
}

#[cfg(test)]
mod tests;

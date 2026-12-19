//! RAM-only soft session-affinity table with explicit session headers, Pi `prompt_cache_key`
//! fallback, bounded LRU eviction, and sequence-ordered outcome tracking.

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex};

use http::HeaderMap;
use serde_json::{Value, json};

use crate::gateway::error::GatewayFault;
use crate::gateway::state::{now_ms, sha256_hex};

const EXPLICIT_SESSION_HEADERS: [&str; 4] = [
    "x-session-id",
    "x-session-affinity",
    "session-id",
    "session_id",
];

/// Soft routing hint derived from a session's last observed account and failure state.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SelectionHint {
    pub preferred_account_id: Option<String>,
    pub avoid_account_id: Option<String>,
}

/// Validates explicit session ID syntax (`^[A-Za-z0-9_-]{1,128}$`).
#[must_use]
pub fn is_valid_session_id(raw: &str) -> bool {
    (1..=128).contains(&raw.len())
        && raw
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

/// Parses an explicit session ID header in priority order (`x-session-id`, `x-session-affinity`,
/// `session-id`, `session_id`), returning `400 INVALID_SESSION_ID` if present and malformed.
pub fn parse_explicit_session_id(headers: &HeaderMap) -> Result<Option<String>, GatewayFault> {
    for name in EXPLICIT_SESSION_HEADERS {
        if let Some(val) = headers.get(name) {
            let s = val
                .to_str()
                .map(str::trim)
                .map_err(|_| GatewayFault::bad_request("INVALID_SESSION_ID"))?;
            if !is_valid_session_id(s) {
                return Err(GatewayFault::bad_request("INVALID_SESSION_ID"));
            }
            return Ok(Some(s.to_string()));
        }
    }
    Ok(None)
}

fn is_pi_user_agent(ua: &str) -> bool {
    let lc = ua.trim().to_ascii_lowercase();
    if lc.starts_with("pi (") {
        return true;
    }
    if lc == "pi-desktop" || lc.starts_with("pi-desktop/") {
        return true;
    }
    if let Some(rest) = lc.strip_prefix("pi/") {
        let ver_end = rest.find(' ').unwrap_or(rest.len());
        let ver = rest.get(..ver_end).unwrap_or("");
        let tail = rest.get(ver_end..).unwrap_or("");
        let ver_ok = !ver.is_empty()
            && ver
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'+' | b'-'));
        let tail_ok = tail.is_empty() || tail.starts_with(" (");
        return ver_ok && tail_ok;
    }
    false
}

fn first_user_content_json(raw_body: &Value) -> String {
    if let Some(msgs) = raw_body.get("messages").and_then(Value::as_array) {
        for m in msgs {
            if m.get("role").and_then(Value::as_str) == Some("user")
                && let Some(c) = m.get("content")
            {
                return serde_json::to_string(c).unwrap_or_default();
            }
        }
    }
    if let Some(input) = raw_body.get("input") {
        match input {
            Value::String(_) => return serde_json::to_string(input).unwrap_or_default(),
            Value::Array(items) => {
                for item in items {
                    if item.get("role").and_then(Value::as_str) == Some("user")
                        && let Some(c) = item.get("content").or_else(|| item.get("text"))
                    {
                        return serde_json::to_string(c).unwrap_or_default();
                    }
                    if item.get("type").and_then(Value::as_str) == Some("input_text")
                        && let Some(t) = item.get("text")
                    {
                        return serde_json::to_string(t).unwrap_or_default();
                    }
                }
            }
            _ => {}
        }
    }
    "null".to_string()
}

/// Resolves either an explicit session header or the Pi `prompt_cache_key` fallback session ID.
pub fn resolve_request_session_id(
    headers: &HeaderMap,
    raw_body: &Value,
) -> Result<Option<String>, GatewayFault> {
    if let Some(explicit) = parse_explicit_session_id(headers)? {
        return Ok(Some(explicit));
    }
    let ua = headers
        .get(http::header::USER_AGENT)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if !is_pi_user_agent(ua) {
        return Ok(None);
    }
    let Some(cache_key) = raw_body
        .get("prompt_cache_key")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty() && s.len() <= 128)
    else {
        return Ok(None);
    };
    let first_user = first_user_content_json(raw_body);
    let material = format!("{cache_key}\0{first_user}");
    Ok(Some(format!("pi_cache_{}", sha256_hex(&material))))
}

/// Headers naming a subagent's parent session (so it shares its parent's group), then headers
/// naming the session itself, in priority order.
const CONCURRENCY_GROUP_HEADERS: [&str; 3] = [
    "x-opencode-parent-session-id",
    "x-parent-session-id",
    "x-opencode-session-id",
];

/// Resolves the per-session concurrency group of a request: the parent session for a subagent,
/// else the session ID from [`resolve_request_session_id`]. Returns a 16-hex-digit hash so
/// admission keys stay bounded. Malformed IDs are ignored rather than rejected here.
#[must_use]
pub fn resolve_concurrency_group(headers: &HeaderMap, raw_body: &Value) -> Option<String> {
    let named = CONCURRENCY_GROUP_HEADERS.iter().find_map(|name| {
        headers
            .get(*name)
            .and_then(|v| v.to_str().ok())
            .map(str::trim)
            .filter(|s| is_valid_session_id(s))
            .map(str::to_string)
    });
    let session = named.or_else(|| resolve_request_session_id(headers, raw_body).ok().flatten())?;
    sha256_hex(&session).get(..16).map(str::to_string)
}

#[derive(Debug, Clone)]
struct SessionEntry {
    account_id: Option<String>,
    last_failure_account: Option<String>,
    last_failure_model: Option<String>,
    turns: u64,
    last_used_ms: u64,
    active_requests: usize,
    request_seq: u64,
    outcome_seq: u64,
}

#[derive(Debug, Default)]
struct SessionInner {
    entries: BTreeMap<String, SessionEntry>,
    lru: VecDeque<String>,
    epoch: u64,
    deleted_accounts: BTreeMap<String, u64>,
}

impl SessionInner {
    fn touch(&mut self, key: &str) {
        if let Some(pos) = self.lru.iter().position(|k| k == key) {
            self.lru.remove(pos);
        }
        self.lru.push_back(key.to_string());
    }

    fn prune_expired(&mut self, now: u64, ttl_ms: u64) {
        let mut to_remove = Vec::new();
        for (k, v) in &self.entries {
            if v.active_requests == 0 && now.saturating_sub(v.last_used_ms) >= ttl_ms {
                to_remove.push(k.clone());
            }
        }
        for k in to_remove {
            self.entries.remove(&k);
            if let Some(pos) = self.lru.iter().position(|x| x == &k) {
                self.lru.remove(pos);
            }
        }
    }

    fn evict_one_idle(&mut self) -> bool {
        let pos = self
            .lru
            .iter()
            .position(|k| self.entries.get(k).is_some_and(|e| e.active_requests == 0));
        let Some(idx) = pos else {
            return false;
        };
        if let Some(k) = self.lru.remove(idx) {
            self.entries.remove(&k);
            return true;
        }
        false
    }
}

/// Active request handle bound to a session entry; decrements `active_requests` on drop.
#[derive(Debug)]
pub struct SessionLease {
    inner: Arc<Mutex<SessionInner>>,
    key: String,
    seq: u64,
    start_epoch: u64,
    finished: bool,
}

impl SessionLease {
    /// Records a successful account assignment for this turn if no newer turn already completed
    /// and the account was not deleted while this lease was active.
    pub fn record_success(mut self, account_id: &str) {
        self.finished = true;
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let deleted = guard
            .deleted_accounts
            .get(account_id)
            .is_some_and(|&ep| ep > self.start_epoch);
        if let Some(entry) = guard.entries.get_mut(&self.key) {
            entry.active_requests = entry.active_requests.saturating_sub(1);
            entry.last_used_ms = now_ms();
            entry.turns = entry.turns.saturating_add(1);
            if !deleted && self.seq >= entry.outcome_seq {
                entry.outcome_seq = self.seq;
                entry.account_id = Some(account_id.to_string());
                entry.last_failure_account = None;
                entry.last_failure_model = None;
            }
        }
    }

    /// Records a non-benign provider failure for `(account_id, model)` so the next turn avoids it,
    /// unless the account was deleted while this lease was active.
    pub fn record_failure(mut self, account_id: Option<&str>, model: &str, benign: bool) {
        self.finished = true;
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let deleted = account_id.is_some_and(|acct| {
            guard
                .deleted_accounts
                .get(acct)
                .is_some_and(|&ep| ep > self.start_epoch)
        });
        if let Some(entry) = guard.entries.get_mut(&self.key) {
            entry.active_requests = entry.active_requests.saturating_sub(1);
            entry.last_used_ms = now_ms();
            if !benign && !deleted && self.seq >= entry.outcome_seq {
                entry.outcome_seq = self.seq;
                if let Some(acct) = account_id {
                    entry.last_failure_account = Some(acct.to_string());
                    entry.last_failure_model = Some(model.to_string());
                }
            }
        }
    }
}

impl Drop for SessionLease {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(entry) = guard.entries.get_mut(&self.key) {
            entry.active_requests = entry.active_requests.saturating_sub(1);
            entry.last_used_ms = now_ms();
        }
    }
}

/// Thread-safe RAM-only soft session-affinity store.
#[derive(Debug, Clone, Default)]
pub struct SessionAffinityTable {
    inner: Arc<Mutex<SessionInner>>,
}

impl SessionAffinityTable {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Acquires a non-locking session lease and returns the current soft routing hint.
    pub fn begin(
        &self,
        owner: &str,
        session_id: &str,
        canonical_model: &str,
        max_sessions: usize,
        session_ttl_ms: u64,
    ) -> Result<(SessionLease, SelectionHint), GatewayFault> {
        let key = sha256_hex(&format!("{owner}\0{session_id}"));
        let now = now_ms();
        let cap = max_sessions.clamp(1, 4096);
        let ttl = session_ttl_ms.clamp(1_000, 86_400_000);

        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.prune_expired(now, ttl);

        if !guard.entries.contains_key(&key) {
            while guard.entries.len() >= cap {
                if !guard.evict_one_idle() {
                    return Err(GatewayFault::new("SESSION_CAPACITY", 503));
                }
            }
            guard.entries.insert(
                key.clone(),
                SessionEntry {
                    account_id: None,
                    last_failure_account: None,
                    last_failure_model: None,
                    turns: 0,
                    last_used_ms: now,
                    active_requests: 0,
                    request_seq: 0,
                    outcome_seq: 0,
                },
            );
        }
        guard.touch(&key);
        let start_epoch = guard.epoch;
        let entry = guard
            .entries
            .get_mut(&key)
            .ok_or_else(|| GatewayFault::new("SESSION_CAPACITY", 503))?;
        entry.active_requests = entry.active_requests.saturating_add(1);
        entry.last_used_ms = now;
        entry.request_seq = entry.request_seq.saturating_add(1);
        let seq = entry.request_seq;
        let avoid = if entry.last_failure_model.as_deref() == Some(canonical_model) {
            entry.last_failure_account.clone()
        } else {
            None
        };
        let hint = SelectionHint {
            preferred_account_id: entry.account_id.clone(),
            avoid_account_id: avoid,
        };
        Ok((
            SessionLease {
                inner: Arc::clone(&self.inner),
                key,
                seq,
                start_epoch,
                finished: false,
            },
            hint,
        ))
    }

    /// Returns a sanitized session snapshot list for `/admin/api/overview`.
    #[must_use]
    pub fn list_sessions(&self, session_ttl_ms: u64) -> Vec<Value> {
        let now = now_ms();
        let ttl = session_ttl_ms.clamp(1_000, 86_400_000);
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.prune_expired(now, ttl);
        guard
            .lru
            .iter()
            .rev()
            .filter_map(|k| {
                let e = guard.entries.get(k)?;
                let short_id = k.get(..12).unwrap_or(k);
                Some(json!({
                    "id": short_id,
                    "accountId": e.account_id,
                    "turns": e.turns,
                    "lastUsedAt": e.last_used_ms,
                    "inFlight": e.active_requests > 0,
                    "inFlightCount": e.active_requests,
                }))
            })
            .collect()
    }

    /// Clears references to a deleted account across all active/idle sessions.
    pub fn forget_account(&self, account_id: &str) {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.epoch = guard.epoch.saturating_add(1);
        let ep = guard.epoch;
        guard.deleted_accounts.insert(account_id.to_string(), ep);
        if guard.deleted_accounts.len() > 1_024
            && let Some(oldest_key) = guard
                .deleted_accounts
                .iter()
                .min_by_key(|(_, v)| **v)
                .map(|(k, _)| k.clone())
        {
            guard.deleted_accounts.remove(&oldest_key);
        }
        for entry in guard.entries.values_mut() {
            if entry.account_id.as_deref() == Some(account_id) {
                entry.account_id = None;
            }
            if entry.last_failure_account.as_deref() == Some(account_id) {
                entry.last_failure_account = None;
                entry.last_failure_model = None;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn headers(pairs: &[(&'static str, &str)]) -> HeaderMap {
        let mut h = HeaderMap::new();
        for (k, v) in pairs {
            h.insert(*k, v.parse().unwrap());
        }
        h
    }

    #[test]
    fn concurrency_group_joins_subagents_to_parent_and_ignores_bad_ids() {
        let body = json!({});
        let parent =
            resolve_concurrency_group(&headers(&[("x-opencode-session-id", "ses_p")]), &body);
        let child = resolve_concurrency_group(
            &headers(&[
                ("x-opencode-session-id", "ses_c"),
                ("x-opencode-parent-session-id", "ses_p"),
            ]),
            &body,
        );
        assert!(parent.is_some());
        assert_eq!(parent, child);
        assert_eq!(parent.as_deref().map(str::len), Some(16));

        let other = resolve_concurrency_group(&headers(&[("x-session-id", "other")]), &body);
        assert!(other.is_some() && other != parent);

        // A malformed parent falls through to the session's own ID.
        let bad_parent = resolve_concurrency_group(
            &headers(&[
                ("x-opencode-parent-session-id", "bad id!"),
                ("x-opencode-session-id", "ses_p"),
            ]),
            &body,
        );
        assert_eq!(bad_parent, parent);
        assert_eq!(resolve_concurrency_group(&HeaderMap::new(), &body), None);
        assert_eq!(
            resolve_concurrency_group(&headers(&[("x-session-id", "bad id!")]), &body),
            None
        );
    }
}

//! Ephemeral in-memory per-`(account, model)` EWMA head latency and failure-streak soft-cooling
//! (`Wave 2`). Never writes to `state.json`, preserving pinned `cooldownUntil` persistence rules.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::gateway::error::{FaultKind, GatewayFault};

const EWMA_ALPHA: f64 = 0.2;
const EWMA_FRESH: Duration = Duration::from_secs(600);
const SOFT_COOL_STREAK: u32 = 3;
const SOFT_COOL_DURATION: Duration = Duration::from_secs(30);
const MAX_ENTRIES: usize = 1_024;

#[derive(Debug, Default, Clone)]
struct AccountModelStat {
    ewma_head_ms: Option<f64>,
    last_head_at: Option<Instant>,
    streak: u32,
    last_fail_at: Option<Instant>,
}

/// Thread-safe ephemeral stats shared across an [`AccountPool`](crate::gateway::pool::AccountPool)
/// and its `restricted_to` clones.
#[derive(Debug, Clone, Default)]
pub(crate) struct EphemeralAccountStats {
    entries: Arc<Mutex<HashMap<(String, String), AccountModelStat>>>,
}

impl EphemeralAccountStats {
    #[must_use]
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Updates the EWMA head latency (stream open / first frame) for `(account_id, model_id)`.
    pub(crate) fn record_head(&self, account_id: &str, model_id: &str, head_ms: u64) {
        if account_id.is_empty() || model_id.is_empty() {
            return;
        }
        let now = Instant::now();
        #[expect(
            clippy::cast_precision_loss,
            reason = "sub-millisecond precision loss above 2^53 ms is irrelevant for EWMA head latency"
        )]
        let sample = head_ms as f64;
        let mut map = self
            .entries
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        maybe_evict(&mut map, now);
        let stat = map
            .entry((account_id.to_string(), model_id.to_string()))
            .or_default();
        let fresh = stat
            .last_head_at
            .is_some_and(|t| now.saturating_duration_since(t) <= EWMA_FRESH);
        stat.ewma_head_ms = Some(match (stat.ewma_head_ms, fresh) {
            (Some(prev), true) => EWMA_ALPHA * sample + (1.0 - EWMA_ALPHA) * prev,
            _ => sample,
        });
        stat.last_head_at = Some(now);
    }

    /// Resets the consecutive failure streak for `(account_id, model_id)`.
    pub(crate) fn record_success(&self, account_id: &str, model_id: &str) {
        if account_id.is_empty() || model_id.is_empty() {
            return;
        }
        let mut map = self
            .entries
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(stat) = map.get_mut(&(account_id.to_string(), model_id.to_string())) {
            stat.streak = 0;
            stat.last_fail_at = None;
        }
    }

    /// Increments the consecutive failure streak for provider/gateway faults; ignores client and
    /// abandoned faults so bad caller payloads never cool an account.
    pub(crate) fn record_provider_failure(
        &self,
        account_id: &str,
        model_id: &str,
        fault: &GatewayFault,
    ) {
        if account_id.is_empty()
            || model_id.is_empty()
            || matches!(fault.kind(), FaultKind::Client | FaultKind::Abandoned)
        {
            return;
        }
        let now = Instant::now();
        let mut map = self
            .entries
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        maybe_evict(&mut map, now);
        let stat = map
            .entry((account_id.to_string(), model_id.to_string()))
            .or_default();
        let expired = stat
            .last_fail_at
            .is_some_and(|t| now.saturating_duration_since(t) >= SOFT_COOL_DURATION);
        if expired {
            stat.streak = 1;
        } else {
            stat.streak = stat.streak.saturating_add(1);
        }
        stat.last_fail_at = Some(now);
    }

    /// Returns `true` when `(account_id, model_id)` has hit `streak >= 3` within the last 30s.
    #[must_use]
    pub(crate) fn is_soft_cooling(&self, account_id: &str, model_id: &str) -> bool {
        let now = Instant::now();
        let map = self
            .entries
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        map.get(&(account_id.to_string(), model_id.to_string()))
            .is_some_and(|s| is_entry_soft_cooling(s, now))
    }

    /// Returns `true` if the account is currently soft-cooling on any model.
    #[must_use]
    pub(crate) fn is_any_soft_cooling(&self, account_id: &str) -> bool {
        let now = Instant::now();
        let map = self
            .entries
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        map.iter()
            .any(|((acct, _), s)| acct == account_id && is_entry_soft_cooling(s, now))
    }

    /// Returns the coarse 100ms EWMA bucket (`0` if unmeasured or stale >10m, else
    /// Returns a 100ms-bucketed EWMA head latency for tie-breaking equal-priority accounts.
    /// Unmeasured accounts return `u64::MAX` so healthy measured accounts stay ahead of unmeasured
    /// ones (preserving configured order when neither is measured).
    #[must_use]
    pub(crate) fn ewma_bucket_ms(&self, account_id: &str, model_id: &str) -> u64 {
        let Some(ewma) = self.ewma_head_ms(account_id, model_id) else {
            return u64::MAX;
        };
        ewma / 100
    }

    /// Returns the fresh EWMA head latency in milliseconds for `(account_id, model_id)`.
    #[must_use]
    pub(crate) fn ewma_head_ms(&self, account_id: &str, model_id: &str) -> Option<u64> {
        let now = Instant::now();
        let map = self
            .entries
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let stat = map.get(&(account_id.to_string(), model_id.to_string()))?;
        fresh_ewma_u64(stat, now)
    }

    /// Returns the most recently updated fresh EWMA head latency across all models for an account.
    #[must_use]
    pub(crate) fn latest_ewma_head_ms(&self, account_id: &str) -> Option<u64> {
        let now = Instant::now();
        let map = self
            .entries
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        map.iter()
            .filter(|((acct, _), _)| acct == account_id)
            .filter_map(|(_, s)| {
                let at = s.last_head_at?;
                let val = fresh_ewma_u64(s, now)?;
                Some((at, val))
            })
            .max_by_key(|(at, _)| *at)
            .map(|(_, val)| val)
    }
}

fn is_entry_soft_cooling(stat: &AccountModelStat, now: Instant) -> bool {
    stat.streak >= SOFT_COOL_STREAK
        && stat
            .last_fail_at
            .is_some_and(|t| now.saturating_duration_since(t) < SOFT_COOL_DURATION)
}

fn fresh_ewma_u64(stat: &AccountModelStat, now: Instant) -> Option<u64> {
    let ewma = stat.ewma_head_ms?;
    let at = stat.last_head_at?;
    if now.saturating_duration_since(at) > EWMA_FRESH || !ewma.is_finite() || ewma < 0.0 {
        return None;
    }
    #[expect(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        reason = "ewma is checked finite and non-negative; millisecond truncation is intended"
    )]
    Some(ewma.round() as u64)
}

fn maybe_evict(map: &mut HashMap<(String, String), AccountModelStat>, now: Instant) {
    if map.len() < MAX_ENTRIES {
        return;
    }
    map.retain(|_, s| {
        let head_fresh = s
            .last_head_at
            .is_some_and(|t| now.saturating_duration_since(t) <= EWMA_FRESH);
        head_fresh || is_entry_soft_cooling(s, now)
    });
}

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

/// Callback invoked when capacity changes (e.g., pacing expires or an account slot frees).
pub(crate) type CapacityCallback = Arc<dyn Fn() + Send + Sync>;

/// Thread-safe ephemeral stats shared across an [`AccountPool`](crate::gateway::pool::AccountPool)
/// and its `restricted_to` clones.
#[derive(Clone, Default)]
pub(crate) struct EphemeralAccountStats {
    entries: Arc<Mutex<HashMap<(String, String), AccountModelStat>>>,
    pacing: Arc<Mutex<HashMap<(String, String), Instant>>>,
    downgrade_cool: Arc<Mutex<HashMap<(String, String), Instant>>>,
    capacity_cb: Arc<Mutex<Option<CapacityCallback>>>,
}

impl std::fmt::Debug for EphemeralAccountStats {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EphemeralAccountStats")
            .field("entries", &self.entries)
            .field("pacing_len", &self.pacing.lock().map_or(0, |m| m.len()))
            .finish_non_exhaustive()
    }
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

    /// Resets the consecutive failure streak and clears active RAM pacing for `(account_id, model_id)`.
    pub(crate) fn record_success(&self, account_id: &str, model_id: &str) {
        if account_id.is_empty() || model_id.is_empty() {
            return;
        }
        let key = (account_id.to_string(), model_id.to_string());
        {
            let mut map = self
                .entries
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(stat) = map.get_mut(&key) {
                stat.streak = 0;
                stat.last_fail_at = None;
            }
        }
        {
            let mut pacing = self
                .pacing
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            pacing.remove(&key);
        }
        let mut dc = self
            .downgrade_cool
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        dc.remove(&key);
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
        let streak = {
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
            stat.streak
        };
        if fault.code == "MODEL_DOWNGRADE_REJECTED" {
            let shift = streak.saturating_sub(1).min(3);
            let pace_secs = 15u64.saturating_mul(1u64 << shift).min(120);
            self.set_downgrade_cooling(account_id, model_id, now + Duration::from_secs(pace_secs));
        }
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

    /// Registers a wakeup callback invoked when RAM pacing expires.
    pub(crate) fn set_capacity_callback(&self, cb: CapacityCallback) {
        if let Ok(mut guard) = self.capacity_cb.lock() {
            *guard = Some(cb);
        }
    }

    /// Sets RAM-only per-`(account_id, model_id)` pacing until `until` (only extends if later).
    /// Spawns an expiry wakeup timer when a Tokio runtime is active.
    pub(crate) fn set_pacing(&self, account_id: &str, model_id: &str, until: Instant) {
        if account_id.is_empty() || model_id.is_empty() {
            return;
        }
        let key = (account_id.to_string(), model_id.to_string());
        let extended = {
            let mut map = self
                .pacing
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            match map.get(&key).copied() {
                Some(existing) if existing >= until => false,
                _ => {
                    map.insert(key.clone(), until);
                    true
                }
            }
        };
        if extended && let Ok(handle) = tokio::runtime::Handle::try_current() {
            let pacing = Arc::clone(&self.pacing);
            let cb_mu = Arc::clone(&self.capacity_cb);
            handle.spawn(async move {
                tokio::time::sleep_until(tokio::time::Instant::from_std(until)).await;
                {
                    let mut map = pacing
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    if map.get(&key).copied().is_some_and(|t| t <= Instant::now()) {
                        map.remove(&key);
                    }
                }
                let cb = cb_mu.lock().ok().and_then(|g| g.clone());
                if let Some(f) = cb {
                    f();
                }
            });
        }
    }

    /// Returns `true` when `(account_id, model_id)` is currently RAM-paced (lazily expiring stale entries).
    #[must_use]
    pub(crate) fn is_paced(&self, account_id: &str, model_id: &str) -> bool {
        if account_id.is_empty() || model_id.is_empty() {
            return false;
        }
        let now = Instant::now();
        let key = (account_id.to_string(), model_id.to_string());
        let mut map = self
            .pacing
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match map.get(&key).copied() {
            Some(until) if until > now => true,
            Some(_) => {
                map.remove(&key);
                false
            }
            None => false,
        }
    }

    /// Sets RAM-only per-`(account_id, model_id)` downgrade cooling so multi-account pools route
    /// around the downgraded account for this model without blocking single-account dispatch.
    pub(crate) fn set_downgrade_cooling(&self, account_id: &str, model_id: &str, until: Instant) {
        if account_id.is_empty() || model_id.is_empty() {
            return;
        }
        let key = (account_id.to_string(), model_id.to_string());
        let mut map = self
            .downgrade_cool
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if map
            .get(&key)
            .copied()
            .is_none_or(|existing| existing < until)
        {
            map.insert(key, until);
        }
    }

    /// Returns `true` when `(account_id, model_id)` is currently downgrade-cooling in RAM.
    #[must_use]
    pub(crate) fn is_downgrade_cooling(&self, account_id: &str, model_id: &str) -> bool {
        if account_id.is_empty() || model_id.is_empty() {
            return false;
        }
        let now = Instant::now();
        let key = (account_id.to_string(), model_id.to_string());
        let mut map = self
            .downgrade_cool
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match map.get(&key).copied() {
            Some(until) if until > now => true,
            Some(_) => {
                map.remove(&key);
                false
            }
            None => false,
        }
    }

    /// Removes all ephemeral stats and RAM pacing entries for a deleted account.
    pub(crate) fn forget_account(&self, account_id: &str) {
        let mut entries = self
            .entries
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        entries.retain(|(acct, _), _| acct != account_id);
        drop(entries);
        let mut pacing = self
            .pacing
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        pacing.retain(|(acct, _), _| acct != account_id);
        drop(pacing);
        let mut dc = self
            .downgrade_cool
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        dc.retain(|(acct, _), _| acct != account_id);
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

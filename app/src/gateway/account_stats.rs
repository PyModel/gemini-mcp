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

#[derive(Debug, Default)]
struct StatsMaps {
    entries: HashMap<(String, String), AccountModelStat>,
    pacing: HashMap<(String, String), Instant>,
    downgrade_cool: HashMap<(String, String), Instant>,
}

/// Thread-safe ephemeral stats shared across an [`AccountPool`](crate::gateway::pool::AccountPool)
/// and its `restricted_to` clones.
#[derive(Clone, Default)]
pub(crate) struct EphemeralAccountStats {
    maps: Arc<Mutex<StatsMaps>>,
    capacity_cb: Arc<Mutex<Option<CapacityCallback>>>,
}

impl std::fmt::Debug for EphemeralAccountStats {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let (entries_len, pacing_len) = self
            .maps
            .lock()
            .map_or((0, 0), |m| (m.entries.len(), m.pacing.len()));
        f.debug_struct("EphemeralAccountStats")
            .field("entries_len", &entries_len)
            .field("pacing_len", &pacing_len)
            .finish_non_exhaustive()
    }
}

impl EphemeralAccountStats {
    #[must_use]
    pub(crate) fn new() -> Self {
        Self::default()
    }

    fn notify_capacity(&self) {
        let cb = self.capacity_cb.lock().ok().and_then(|g| g.clone());
        if let Some(f) = cb {
            f();
        }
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
        let mut maps = self
            .maps
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        maybe_evict(&mut maps.entries, now);
        let stat = maps
            .entries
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
        let cleared_active_pacing = {
            let mut maps = self
                .maps
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(stat) = maps.entries.get_mut(&key) {
                stat.streak = 0;
                stat.last_fail_at = None;
            }
            maps.downgrade_cool.remove(&key);
            maps.pacing
                .remove(&key)
                .is_some_and(|until| until > Instant::now())
        };
        if cleared_active_pacing {
            self.notify_capacity();
        }
    }

    /// Increments the consecutive failure streak and soft-cooling for provider/gateway faults;
    /// ignores client and abandoned faults so bad caller payloads never cool an account. A stale
    /// credential generation keeps streak metadata but cannot add the RAM downgrade-cooling penalty.
    pub(crate) fn record_provider_failure_for_generation(
        &self,
        account_id: &str,
        model_id: &str,
        fault: &GatewayFault,
        generation_live: bool,
    ) {
        if account_id.is_empty()
            || model_id.is_empty()
            || matches!(fault.kind(), FaultKind::Client | FaultKind::Abandoned)
        {
            return;
        }
        let now = Instant::now();
        let key = (account_id.to_string(), model_id.to_string());
        let mut maps = self
            .maps
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        maybe_evict(&mut maps.entries, now);
        let stat = maps.entries.entry(key.clone()).or_default();
        let expired = stat
            .last_fail_at
            .is_some_and(|t| now.saturating_duration_since(t) >= SOFT_COOL_DURATION);
        if expired {
            stat.streak = 1;
        } else {
            stat.streak = stat.streak.saturating_add(1);
        }
        stat.last_fail_at = Some(now);
        let streak = stat.streak;
        if generation_live && fault.code == "MODEL_DOWNGRADE_REJECTED" {
            let shift = streak.saturating_sub(1).min(3);
            let pace_secs = 15u64.saturating_mul(1u64 << shift).min(120);
            let until = now + Duration::from_secs(pace_secs);
            if maps
                .downgrade_cool
                .get(&key)
                .copied()
                .is_none_or(|existing| existing < until)
            {
                maps.downgrade_cool.insert(key, until);
            }
        }
    }

    /// Returns `true` when `(account_id, model_id)` has hit `streak >= 3` within the last 30s.
    #[must_use]
    pub(crate) fn is_soft_cooling(&self, account_id: &str, model_id: &str) -> bool {
        let now = Instant::now();
        let maps = self
            .maps
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        maps.entries
            .get(&(account_id.to_string(), model_id.to_string()))
            .is_some_and(|s| is_entry_soft_cooling(s, now))
    }

    /// Returns `true` if the account is currently soft-cooling on any model.
    #[must_use]
    pub(crate) fn is_any_soft_cooling(&self, account_id: &str) -> bool {
        let now = Instant::now();
        let maps = self
            .maps
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        maps.entries
            .iter()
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
            let mut maps = self
                .maps
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            match maps.pacing.get(&key).copied() {
                Some(existing) if existing >= until => false,
                _ => {
                    maps.pacing.insert(key.clone(), until);
                    true
                }
            }
        };
        if extended && let Ok(handle) = tokio::runtime::Handle::try_current() {
            let maps_arc = Arc::clone(&self.maps);
            let cb_mu = Arc::clone(&self.capacity_cb);
            handle.spawn(async move {
                tokio::time::sleep_until(tokio::time::Instant::from_std(until)).await;
                {
                    let mut maps = maps_arc
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    if maps
                        .pacing
                        .get(&key)
                        .copied()
                        .is_some_and(|t| t <= Instant::now())
                    {
                        maps.pacing.remove(&key);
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
        let mut maps = self
            .maps
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match maps.pacing.get(&key).copied() {
            Some(until) if until > now => true,
            Some(_) => {
                maps.pacing.remove(&key);
                false
            }
            None => false,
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
        let mut maps = self
            .maps
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match maps.downgrade_cool.get(&key).copied() {
            Some(until) if until > now => true,
            Some(_) => {
                maps.downgrade_cool.remove(&key);
                false
            }
            None => false,
        }
    }

    /// Verifies the ephemeral stats lock is healthy before a persisted cooldown clear commits.
    pub(crate) fn ensure_cooling_state_healthy(&self) -> Result<(), GatewayFault> {
        let guard = self
            .maps
            .lock()
            .map_err(|_| GatewayFault::new("INTERNAL_ERROR", 500))?;
        drop(guard);
        Ok(())
    }

    /// Clears RAM-only pacing, downgrade cooling, and failure streaks for `account_id`.
    pub(crate) fn clear_account_cooling(&self, account_id: &str) -> Result<(), GatewayFault> {
        if account_id.is_empty() {
            return Ok(());
        }
        let cleared_pacing = {
            let mut maps = self
                .maps
                .lock()
                .map_err(|_| GatewayFault::new("INTERNAL_ERROR", 500))?;
            let before = maps.pacing.len();
            maps.pacing.retain(|(acct, _), _| acct != account_id);
            let had_pacing = maps.pacing.len() != before;
            maps.downgrade_cool
                .retain(|(acct, _), _| acct != account_id);
            maps.entries.retain(|(acct, _), stat| {
                if acct == account_id {
                    stat.streak = 0;
                    stat.last_fail_at = None;
                }
                true
            });
            had_pacing
        };
        if cleared_pacing {
            self.notify_capacity();
        }
        Ok(())
    }

    /// Removes all ephemeral stats and RAM pacing entries for a deleted account.
    pub(crate) fn forget_account(&self, account_id: &str) {
        let mut maps = self
            .maps
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        maps.entries.retain(|(acct, _), _| acct != account_id);
        maps.pacing.retain(|(acct, _), _| acct != account_id);
        maps.downgrade_cool
            .retain(|(acct, _), _| acct != account_id);
    }

    /// Returns the fresh EWMA head latency in milliseconds for `(account_id, model_id)`.
    #[must_use]
    pub(crate) fn ewma_head_ms(&self, account_id: &str, model_id: &str) -> Option<u64> {
        let now = Instant::now();
        let maps = self
            .maps
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let stat = maps
            .entries
            .get(&(account_id.to_string(), model_id.to_string()))?;
        fresh_ewma_u64(stat, now)
    }

    /// Returns the most recently updated fresh EWMA head latency across all models for an account.
    #[must_use]
    pub(crate) fn latest_ewma_head_ms(&self, account_id: &str) -> Option<u64> {
        let now = Instant::now();
        let maps = self
            .maps
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        maps.entries
            .iter()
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stale_generation_keeps_streak_but_skips_downgrade_cooling() {
        let stats = EphemeralAccountStats::new();
        let fault = GatewayFault::new("MODEL_DOWNGRADE_REJECTED", 502);
        for _ in 0..3 {
            stats.record_provider_failure_for_generation("acct", "gemini-neon", &fault, false);
        }
        assert!(!stats.is_downgrade_cooling("acct", "gemini-neon"));
        assert!(stats.is_soft_cooling("acct", "gemini-neon"));
        stats.record_provider_failure_for_generation("acct", "gemini-neon", &fault, true);
        assert!(stats.is_downgrade_cooling("acct", "gemini-neon"));
    }

    #[test]
    fn clear_cooling_rejects_poisoned_lock() {
        let stats = EphemeralAccountStats::new();
        let poisoned = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = stats.maps.lock().unwrap();
            panic!("poison stats");
        }));
        assert!(poisoned.is_err());
        assert_eq!(
            stats.ensure_cooling_state_healthy().unwrap_err().code,
            "INTERNAL_ERROR"
        );
        assert_eq!(
            stats.clear_account_cooling("acct").unwrap_err().code,
            "INTERNAL_ERROR"
        );
    }
}

//! Multi-account pool availability, sticky-session routing, and telemetry snapshots.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use serde_json::{Value, json};

use crate::gateway::account_stats::EphemeralAccountStats;
use crate::gateway::state::StateStore;

#[derive(Debug, Clone)]
pub struct AvailabilitySummary {
    pub default_model: &'static str,
    pub eligible_accounts: usize,
    pub verified_accounts: usize,
    pub upstream_verified: bool,
    pub automatic_model_probes: bool,
    pub routing_mode: &'static str,
    pub configured_account_count: Option<usize>,
}

impl AvailabilitySummary {
    #[must_use]
    pub fn to_json(&self) -> Value {
        json!({
            "defaultModel": self.default_model,
            "eligibleAccounts": self.eligible_accounts,
            "verifiedAccounts": self.verified_accounts,
            "upstreamVerified": self.upstream_verified,
            "automaticModelProbes": self.automatic_model_probes,
            "routingPolicy": {
                "mode": self.routing_mode,
                "configuredAccountCount": self.configured_account_count,
            }
        })
    }
}

#[derive(Debug, Clone)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "each flag is an independent 0/1 GATEWAY_* environment switch; every combination is valid"
)]
pub struct PoolPolicy {
    pub allow_failover: bool,
    pub allow_quota_failover: bool,
    pub allow_empty_response_failover: bool,
    pub allow_automatic_recovery: bool,
    pub routing_account_ids: Option<BTreeSet<String>>,
    pub max_in_flight_per_account: usize,
}

impl Default for PoolPolicy {
    fn default() -> Self {
        Self {
            allow_failover: true,
            allow_quota_failover: false,
            allow_empty_response_failover: false,
            allow_automatic_recovery: false,
            routing_account_ids: None,
            max_in_flight_per_account: DEFAULT_MAX_IN_FLIGHT_PER_ACCOUNT,
        }
    }
}

/// Whether the gateway is actively serving requests or draining for shutdown.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShutdownPhase {
    Running,
    Closing,
}

/// Returns whether an account has an official confirmed `GetUserStatus` subscription snapshot.
fn has_confirmed_subscription(acc: &Value) -> bool {
    let source_ok = acc.pointer("/subscription/source").and_then(Value::as_str) == Some("official");
    let status_ok = acc.pointer("/subscription/status").and_then(Value::as_str) == Some("ok");
    let rpc_ok = acc
        .pointer("/subscription/rpc")
        .and_then(Value::as_str)
        .is_none_or(|r| r == "GetUserStatus");
    source_ok && status_ok && rpc_ok
}

/// Parses a minimal RFC-3339 UTC timestamp (`YYYY-MM-DDTHH:MM:SS[.sss]Z`) into epoch milliseconds
/// so Node-written `state.json` `subscription.updatedAt` values enforce staleness cleanly.
pub(crate) fn parse_iso_timestamp_ms(raw: &str) -> Option<u64> {
    let trimmed = raw.trim().strip_suffix('Z')?;
    let (date_part, time_part) = trimmed.split_once('T')?;
    let mut d_it = date_part.split('-');
    let year: i64 = d_it.next()?.parse().ok()?;
    let month: u32 = d_it.next()?.parse().ok()?;
    let day: u32 = d_it.next()?.parse().ok()?;
    if d_it.next().is_some()
        || !(1970..=9999).contains(&year)
        || !(1..=12).contains(&month)
        || !(1..=31).contains(&day)
    {
        return None;
    }
    let (hms, frac) = match time_part.split_once('.') {
        Some((h, f)) => (h, Some(f)),
        None => (time_part, None),
    };
    let mut t_it = hms.split(':');
    let hour: u64 = t_it.next()?.parse().ok()?;
    let min: u64 = t_it.next()?.parse().ok()?;
    let sec: u64 = t_it.next()?.parse().ok()?;
    if t_it.next().is_some() || hour > 23 || min > 59 || sec > 59 {
        return None;
    }
    let ms: u64 = match frac {
        None => 0,
        Some(f) if !f.is_empty() && f.bytes().all(|b| b.is_ascii_digit()) => {
            let mut padded = [b'0'; 3];
            for (dst, &src) in padded.iter_mut().zip(f.as_bytes().iter()) {
                *dst = src;
            }
            std::str::from_utf8(&padded).ok()?.parse().ok()?
        }
        Some(_) => return None,
    };
    // Howard Hinnant days-from-civil (Gregorian UTC).
    let y = year - i64::from(month <= 2);
    let era = y.div_euclid(400);
    let yoe = u64::try_from(y.rem_euclid(400)).ok()?;
    let m = u64::from(month);
    let d = u64::from(day);
    let mp = if m > 2 { m - 3 } else { m + 9 };
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + i64::try_from(doe).ok()? - 719_468;
    let days_u = u64::try_from(days).ok()?;
    let secs = days_u * 86_400 + hour * 3_600 + min * 60 + sec;
    Some(secs.saturating_mul(1000).saturating_add(ms))
}

/// Upper bound for quota-refill-derived cooldowns (`24h`).
pub(crate) const QUOTA_REFILL_MAX_COOLDOWN_MS: u64 = 24 * 60 * 60 * 1_000;

fn quota_observation_ms(quota: &Value, field: &str) -> Option<u64> {
    quota
        .get(field)
        .or_else(|| quota.get("updatedAt"))
        .and_then(Value::as_str)
        .and_then(parse_iso_timestamp_ms)
}

fn refill_entry_at_ms(entry: &Value) -> Option<u64> {
    entry
        .get("refillAt")
        .and_then(Value::as_str)
        .and_then(parse_iso_timestamp_ms)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RefillScope {
    Global,
    Scoped(u64),
    Unrecognized,
}

fn refill_entry_scope(entry: &Value) -> RefillScope {
    match entry.get("featureMode") {
        None | Some(Value::Null) => RefillScope::Global,
        Some(v) => v
            .as_u64()
            .map_or(RefillScope::Unrecognized, RefillScope::Scoped),
    }
}

fn refill_matches_feature(scope: RefillScope, feature_mode: Option<u8>) -> bool {
    match scope {
        RefillScope::Global => true,
        RefillScope::Scoped(entry_mode) => {
            feature_mode.is_none_or(|want| u64::from(want) == entry_mode)
        }
        RefillScope::Unrecognized => false,
    }
}

fn refill_entry_observed_ms(entry: &Value, fallback_ms: u64, now_ms: u64) -> u64 {
    entry
        .get("observedAt")
        .and_then(Value::as_str)
        .and_then(parse_iso_timestamp_ms)
        .unwrap_or(fallback_ms)
        .min(now_ms)
}

fn bounded_refill_deadline_ms(refill_at_ms: u64, observed_ms: u64) -> u64 {
    refill_at_ms.min(observed_ms.saturating_add(QUOTA_REFILL_MAX_COOLDOWN_MS))
}

/// Returns the earliest bounded future `quota.refills[].refillAt` epoch ms. Entries without
/// `featureMode` apply to every mode; `feature_mode == None` matches any entry. Each deadline is
/// capped at the refill observation time plus [`QUOTA_REFILL_MAX_COOLDOWN_MS`] so repeated
/// selections use a fixed bound instead of sliding with `now`.
pub(crate) fn quota_refills_future_ms(
    quota: Option<&Value>,
    feature_mode: Option<u8>,
    now_ms: u64,
) -> Option<u64> {
    let quota = quota?;
    let entries = quota.get("refills")?.as_array()?;
    let observed_ms = quota_observation_ms(quota, "refillsUpdatedAt")?.min(now_ms);
    entries
        .iter()
        .filter_map(|entry| {
            if !refill_matches_feature(refill_entry_scope(entry), feature_mode) {
                return None;
            }
            let at = refill_entry_at_ms(entry)?;
            let entry_obs = refill_entry_observed_ms(entry, observed_ms, now_ms);
            let deadline = bounded_refill_deadline_ms(at, entry_obs);
            (deadline > now_ms).then_some(deadline)
        })
        .min()
}

/// Splits matching future refill waits into account-wide (`featureMode` omitted) and
/// mode-specific (matching `feature_mode`) buckets.
fn quota_refill_waits_ms(
    quota: Option<&Value>,
    feature_mode: Option<u8>,
    now_ms: u64,
) -> (Option<u64>, Option<u64>) {
    let Some(quota) = quota else {
        return (None, None);
    };
    let Some(entries) = quota.get("refills").and_then(Value::as_array) else {
        return (None, None);
    };
    // Without an observation timestamp, anchor the cap to this failure time so the stored
    // cooldown is a fixed bounded deadline rather than the unbounded provider timestamp.
    let observed_ms = quota_observation_ms(quota, "refillsUpdatedAt")
        .unwrap_or(now_ms)
        .min(now_ms);
    let (mut global_wait, mut scoped_wait): (Option<u64>, Option<u64>) = (None, None);
    for entry in entries {
        let Some(at) = refill_entry_at_ms(entry) else {
            continue;
        };
        let entry_obs = refill_entry_observed_ms(entry, observed_ms, now_ms);
        let deadline = bounded_refill_deadline_ms(at, entry_obs);
        if deadline <= now_ms {
            continue;
        }
        let wait = deadline
            .saturating_sub(now_ms)
            .min(QUOTA_REFILL_MAX_COOLDOWN_MS);
        match (refill_entry_scope(entry), feature_mode) {
            (RefillScope::Global, _) => {
                global_wait = Some(global_wait.map_or(wait, |prev| prev.min(wait)));
            }
            (RefillScope::Scoped(entry_mode), Some(feature_mode))
                if u64::from(feature_mode) == entry_mode =>
            {
                scoped_wait = Some(scoped_wait.map_or(wait, |prev| prev.min(wait)));
            }
            _ => {}
        }
    }
    (global_wait, scoped_wait)
}

/// Computes bounded account-wide and mode-specific failure cooldown waits (ms). An explicit
/// `Retry-After` remains a minimum when a refill wait is present; mode-specific refills are
/// stored separately from the account-wide timer.
pub(crate) fn failure_cooldown_wait_ms(
    is_quota: bool,
    quota_snapshot: Option<&Value>,
    feature_mode: Option<u8>,
    retry_after_secs: Option<u64>,
    prev_fails: u64,
    now_ms: u64,
) -> (u64, Option<u64>) {
    let shift = u32::try_from(prev_fails.min(5)).unwrap_or(5);
    let base_ms: u64 = if is_quota { 15_000 } else { 10_000 };
    let cap_ms: u64 = if is_quota { 300_000 } else { 60_000 };
    let retry_wait = retry_after_secs.map(|s| s.saturating_mul(1_000).clamp(base_ms, cap_ms));
    let backoff = base_ms.saturating_mul(1u64 << shift).min(cap_ms);
    let base_wait = retry_wait.unwrap_or(backoff);
    if !is_quota {
        return (base_wait, None);
    }
    let (global_refill, scoped_refill) =
        quota_refill_waits_ms(quota_snapshot, feature_mode, now_ms);
    let account_wait = match global_refill {
        Some(wait) => wait.max(retry_wait.unwrap_or(0)),
        None => base_wait,
    };
    let scoped_wait = scoped_refill.map(|wait| wait.max(retry_wait.unwrap_or(0)));
    (account_wait, scoped_wait)
}

pub(crate) fn budget_is_zero(primary: &Value) -> bool {
    if let Some(available) = primary.get("available").and_then(Value::as_f64) {
        return available <= 0.0;
    }
    primary
        .get("remainingPercent")
        .and_then(Value::as_f64)
        .is_some_and(|v| v <= 0.0)
}

fn matching_refill_after_ms(
    quota: &Value,
    feature_mode: Option<u8>,
    after_ms: Option<u64>,
) -> Option<u64> {
    let entries = quota.get("refills")?.as_array()?;
    entries
        .iter()
        .filter_map(|entry| {
            if !refill_matches_feature(refill_entry_scope(entry), feature_mode) {
                return None;
            }
            let at = refill_entry_at_ms(entry)?;
            if let Some(after) = after_ms
                && at <= after
            {
                return None;
            }
            Some(at)
        })
        .min()
}

/// Returns `true` while the first observed quota budget reports zero remaining and its
/// observation is still valid: bounded by the matching refill due time, or by
/// [`QUOTA_REFILL_MAX_COOLDOWN_MS`] from the budget observation time when no refill is known.
/// Numeric `available` takes precedence over `remainingPercent`.
pub(crate) fn quota_primary_budget_exhausted(
    quota: Option<&Value>,
    feature_mode: Option<u8>,
    now_ms: u64,
) -> bool {
    let Some(quota) = quota else {
        return false;
    };
    let Some(primary) = quota
        .get("budgets")
        .and_then(Value::as_array)
        .and_then(|a| a.first())
    else {
        return false;
    };
    if !budget_is_zero(primary) {
        return false;
    }
    let Some(observed) = quota_observation_ms(quota, "budgetsUpdatedAt").map(|o| o.min(now_ms))
    else {
        return false;
    };
    if now_ms >= observed.saturating_add(QUOTA_REFILL_MAX_COOLDOWN_MS) {
        return false;
    }
    let budget_refill = primary
        .get("refillAt")
        .and_then(Value::as_str)
        .and_then(parse_iso_timestamp_ms);
    let matching_refill =
        budget_refill.or_else(|| matching_refill_after_ms(quota, feature_mode, Some(observed)));
    if let Some(due) = matching_refill
        && due <= now_ms
    {
        return false;
    }
    true
}

/// Returns whether the account is a confirmed official Google AI Free account.
#[must_use]
pub fn is_confirmed_free_subscription(acc: &Value) -> bool {
    has_confirmed_subscription(acc)
        && acc.pointer("/subscription/tier").and_then(Value::as_str) == Some("free")
}

/// Returns whether the account has a confirmed high-res image subscription (`pro`, `ultra`, `ultra_neon`).
#[must_use]
pub fn is_confirmed_high_res_image_subscription(acc: &Value) -> bool {
    has_confirmed_subscription(acc)
        && matches!(
            acc.pointer("/subscription/tier").and_then(Value::as_str),
            Some("pro" | "ultra" | "ultra_neon")
        )
}

/// Preferred subscription tier ordering for media/quality routing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TierOrder {
    HighFirst,
    LowestFirst,
    StandardFirst,
}

impl TierOrder {
    #[must_use]
    pub fn rank(self, acc: &Value) -> u8 {
        let tier = acc
            .pointer("/subscription/tier")
            .and_then(Value::as_str)
            .map_or("unknown", str::trim);
        match self {
            Self::HighFirst => match tier {
                "pro" | "ultra" | "ultra_neon" => 0,
                "free" => 2,
                "plus" => 3,
                _ => 1,
            },
            Self::LowestFirst | Self::StandardFirst => match tier {
                "free" => 0,
                "plus" => 1,
                "pro" => 3,
                "ultra" | "ultra_neon" => 4,
                _ => 2,
            },
        }
    }
}

/// Optional filtering and ranking parameters for candidate account selection.
#[derive(Debug, Clone, Copy, Default)]
pub struct CandidateSelectionOpts<'a> {
    pub exclude_confirmed_free: bool,
    pub require_confirmed_high_res: bool,
    pub prefer_tier_order: Option<TierOrder>,
    pub preferred_account_id: Option<&'a str>,
    pub avoid_account_id: Option<&'a str>,
}

impl<'a> CandidateSelectionOpts<'a> {
    #[must_use]
    pub fn from_session_hint(
        hint: Option<&'a crate::gateway::session_affinity::SelectionHint>,
    ) -> Self {
        Self {
            preferred_account_id: hint.and_then(|h| h.preferred_account_id.as_deref()),
            avoid_account_id: hint.and_then(|h| h.avoid_account_id.as_deref()),
            ..Default::default()
        }
    }
}

/// Returns models excluded for an account based on verified official Google plan tier
/// (`G-05`: Pro is eligible for `gemini-carbon`; Free and Plus exclude Neon and Carbon).
#[must_use]
pub fn account_plan_excluded_models(acc: &Value) -> Vec<&'static str> {
    if !has_confirmed_subscription(acc) {
        return Vec::new();
    }
    match acc.pointer("/subscription/tier").and_then(Value::as_str) {
        Some("free" | "plus") => vec!["gemini-carbon", "gemini-neon"],
        _ => Vec::new(),
    }
}

/// Returns whether an account's confirmed subscription tier allows routing `model_id` (`G-05`).
/// Already-verified `modelStates[model_id] == "verified"` overrides tier heuristics only when
/// not contradicted by a newer `MODEL_DOWNGRADE_REJECTED` error or newer confirmed subscription.
#[must_use]
pub fn account_supports_model(acc: &Value, model_id: &str) -> bool {
    let model_state = acc.get("modelStates").and_then(|m| m.get(model_id));
    let verified = model_state
        .and_then(|s| s.get("state"))
        .and_then(Value::as_str)
        == Some("verified");
    let plan_excluded = account_plan_excluded_models(acc).contains(&model_id);
    if verified {
        let downgrade_rejected = model_state
            .and_then(|s| s.get("lastErrorCode"))
            .and_then(Value::as_str)
            == Some("MODEL_DOWNGRADE_REJECTED");
        let checked_ms = model_state.and_then(|s| s.get("checkedAt")).and_then(|v| {
            v.as_u64()
                .or_else(|| v.as_str().and_then(parse_iso_timestamp_ms))
        });
        let sub_updated_ms = acc
            .pointer("/subscription/updatedAtMs")
            .and_then(Value::as_u64)
            .or_else(|| {
                acc.pointer("/subscription/updatedAt")
                    .and_then(Value::as_str)
                    .and_then(parse_iso_timestamp_ms)
            });
        let stale_vs_sub = if plan_excluded {
            match (checked_ms, sub_updated_ms) {
                (Some(c), Some(s)) => c <= s,
                (None, Some(_)) => true,
                _ => false,
            }
        } else {
            false
        };
        if !downgrade_rejected && !stale_vs_sub {
            return true;
        }
    }
    !plan_excluded
}

/// Default maximum simultaneous active upstream turns permitted on a single account.
pub(crate) const DEFAULT_MAX_IN_FLIGHT_PER_ACCOUNT: usize = 6;

/// RAII guard decrementing an account's live in-flight request count on drop.
pub(crate) struct AccountInFlightGuard {
    in_flight: Arc<Mutex<BTreeMap<String, usize>>>,
    slot_epoch: Arc<tokio::sync::watch::Sender<u64>>,
    capacity_cb: Arc<Mutex<Option<crate::gateway::account_stats::CapacityCallback>>>,
    account_id: String,
}

impl std::fmt::Debug for AccountInFlightGuard {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AccountInFlightGuard")
            .field("account_id", &self.account_id)
            .finish_non_exhaustive()
    }
}

impl Drop for AccountInFlightGuard {
    fn drop(&mut self) {
        {
            let mut map = self
                .in_flight
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(count) = map.get_mut(&self.account_id) {
                if *count <= 1 {
                    map.remove(&self.account_id);
                } else {
                    *count -= 1;
                }
            }
        }
        // Wake slot waiters and admission strictly AFTER releasing `in_flight` lock.
        self.slot_epoch.send_modify(|v| *v = v.wrapping_add(1));
        let cb = self.capacity_cb.lock().ok().and_then(|g| g.clone());
        if let Some(f) = cb {
            f();
        }
    }
}

#[derive(Clone)]
pub struct AccountPool {
    pub policy: PoolPolicy,
    in_flight: Arc<Mutex<BTreeMap<String, usize>>>,
    slot_epoch: Arc<tokio::sync::watch::Sender<u64>>,
    capacity_cb: Arc<Mutex<Option<crate::gateway::account_stats::CapacityCallback>>>,
    stats: EphemeralAccountStats,
}

impl std::fmt::Debug for AccountPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AccountPool")
            .field("policy", &self.policy)
            .field("stats", &self.stats)
            .finish_non_exhaustive()
    }
}

impl AccountPool {
    #[must_use]
    pub fn new(policy: PoolPolicy) -> Self {
        Self {
            policy,
            in_flight: Arc::new(Mutex::new(BTreeMap::new())),
            slot_epoch: Arc::new(tokio::sync::watch::channel(0u64).0),
            capacity_cb: Arc::new(Mutex::new(None)),
            stats: EphemeralAccountStats::new(),
        }
    }

    pub(crate) fn set_capacity_callback(
        &self,
        cb: crate::gateway::account_stats::CapacityCallback,
    ) {
        if let Ok(mut guard) = self.capacity_cb.lock() {
            *guard = Some(Arc::clone(&cb));
        }
        self.stats.set_capacity_callback(cb);
    }

    pub(crate) fn forget_account(&self, account_id: &str) {
        {
            let mut map = self
                .in_flight
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            map.remove(account_id);
        }
        self.stats.forget_account(account_id);
        self.slot_epoch.send_modify(|v| *v = v.wrapping_add(1));
        let cb = self.capacity_cb.lock().ok().and_then(|g| g.clone());
        if let Some(f) = cb {
            f();
        }
    }

    #[must_use]
    pub(crate) const fn stats(&self) -> &EphemeralAccountStats {
        &self.stats
    }

    /// This pool narrowed to `bound` account IDs: the routing allowlist becomes its
    /// intersection with `bound`, so an empty intersection routes nowhere. In-flight counts stay
    /// shared with this pool. `None` returns an unrestricted clone.
    #[must_use]
    pub fn restricted_to(&self, bound: Option<&BTreeSet<String>>) -> Self {
        let Some(bound) = bound else {
            return self.clone();
        };
        let routing = match &self.policy.routing_account_ids {
            Some(global) => global.intersection(bound).cloned().collect(),
            None => bound.clone(),
        };
        Self {
            policy: PoolPolicy {
                routing_account_ids: Some(routing),
                ..self.policy.clone()
            },
            in_flight: Arc::clone(&self.in_flight),
            slot_epoch: Arc::clone(&self.slot_epoch),
            capacity_cb: Arc::clone(&self.capacity_cb),
            stats: self.stats.clone(),
        }
    }

    #[must_use]
    pub fn in_flight_count(&self, account_id: &str) -> usize {
        self.in_flight
            .lock()
            .ok()
            .and_then(|m| m.get(account_id).copied())
            .unwrap_or(0)
    }

    #[must_use]
    pub(crate) fn subscribe_slot_release(&self) -> tokio::sync::watch::Receiver<u64> {
        self.slot_epoch.subscribe()
    }

    #[must_use]
    pub fn max_in_flight_per_account(&self) -> usize {
        self.policy.max_in_flight_per_account.max(1)
    }

    #[must_use]
    pub(crate) fn has_free_candidate(
        &self,
        candidates: &[crate::gateway::provider::CandidateAccount],
    ) -> bool {
        let cap = self.max_in_flight_per_account();
        let map = self
            .in_flight
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        candidates
            .iter()
            .any(|c| map.get(&c.id).copied().unwrap_or(0) < cap)
    }

    #[must_use]
    pub(crate) fn acquire_account_slot(&self, account_id: &str) -> Option<AccountInFlightGuard> {
        let cap = self.max_in_flight_per_account();
        let mut map = self
            .in_flight
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let entry = map.entry(account_id.to_string()).or_insert(0);
        if *entry >= cap {
            return None;
        }
        *entry += 1;
        Some(AccountInFlightGuard {
            in_flight: Arc::clone(&self.in_flight),
            slot_epoch: Arc::clone(&self.slot_epoch),
            capacity_cb: Arc::clone(&self.capacity_cb),
            account_id: account_id.to_string(),
        })
    }

    /// Returns `true` if either no eligible account exists for `target` (so the caller immediately
    /// gets `503 NO_AVAILABLE_ACCOUNTS`) or at least one eligible account in the request's routing
    /// scope has free in-flight capacity (`in_flight < MAX_IN_FLIGHT_PER_ACCOUNT`) and is not paced.
    #[must_use]
    pub(crate) fn has_dispatchable_account_for(
        &self,
        store: &StateStore,
        target: &crate::gateway::admission::DispatchTarget,
    ) -> bool {
        let model_id = target.model.as_deref();
        let mid = model_id.unwrap_or("");
        let in_flight_map = self
            .in_flight
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut any_eligible = false;
        for acc in &store.data.accounts {
            let Some(id) = acc.get("id").and_then(Value::as_str) else {
                continue;
            };
            if let Some(forced) = target.forced_account.as_deref() {
                if id != forced {
                    continue;
                }
                if !self.is_account_routable(acc, true) {
                    continue;
                }
            } else {
                if !self.is_account_routable(acc, false) {
                    continue;
                }
                if let Some(bound) = target.bound_accounts.as_ref()
                    && !bound.contains(id)
                {
                    continue;
                }
            }
            if let Some(m) = model_id
                && !account_supports_model(acc, m)
            {
                continue;
            }
            any_eligible = true;
            if in_flight_map.get(id).copied().unwrap_or(0) >= self.max_in_flight_per_account() {
                continue;
            }
            if target.forced_account.is_some() || mid.is_empty() || !self.stats.is_paced(id, mid) {
                return true;
            }
        }
        !any_eligible
    }

    /// Single source of truth for account routing eligibility across `/ready`,
    /// `/admin/api/accounts`, and candidate selection (`A-025`).
    #[must_use]
    pub fn is_account_routable(&self, acc: &Value, ignore_routing_policy: bool) -> bool {
        let Some(id) = acc
            .get("id")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
        else {
            return false;
        };
        let enabled = acc.get("enabled").and_then(Value::as_bool).unwrap_or(true);
        let has_token = acc
            .get("refreshToken")
            .and_then(Value::as_str)
            .is_some_and(|t| !t.is_empty());
        let status_ok = acc
            .get("status")
            .and_then(Value::as_str)
            .is_none_or(|s| s == "ready");
        let allowed_by_policy = ignore_routing_policy
            || self
                .policy
                .routing_account_ids
                .as_ref()
                .is_none_or(|set| set.contains(id));
        enabled && has_token && status_ok && allowed_by_policy
    }

    pub fn availability(&self, store: &StateStore) -> AvailabilitySummary {
        let mut eligible = 0usize;
        let mut verified = 0usize;
        for acc in &store.data.accounts {
            if self.is_account_routable(acc, false) && account_supports_model(acc, "gemini-neon") {
                eligible += 1;
                let is_verified = acc
                    .get("modelStates")
                    .and_then(|m| m.get("gemini-neon"))
                    .and_then(|s| s.get("state"))
                    .and_then(Value::as_str)
                    == Some("verified");
                if is_verified {
                    verified += 1;
                }
            }
        }
        let (mode, configured) = match &self.policy.routing_account_ids {
            Some(set) => ("account_allowlist", Some(set.len())),
            None => ("all_eligible_accounts", None),
        };
        AvailabilitySummary {
            default_model: "gemini-neon",
            eligible_accounts: eligible,
            verified_accounts: verified,
            upstream_verified: verified > 0,
            automatic_model_probes: false,
            routing_mode: mode,
            configured_account_count: configured,
        }
    }

    #[must_use]
    pub fn ready(&self, store: &StateStore, phase: ShutdownPhase) -> bool {
        phase == ShutdownPhase::Running
            && store.has_oauth_profile()
            && self.availability(store).eligible_accounts > 0
    }

    #[must_use]
    pub fn ready_reason(&self, store: &StateStore, phase: ShutdownPhase) -> Option<&'static str> {
        if self.ready(store, phase) {
            return None;
        }
        if phase == ShutdownPhase::Closing {
            Some("SHUTTING_DOWN")
        } else if !store.has_oauth_profile() || store.data.accounts.is_empty() {
            Some("ACCOUNT_OR_PROFILE_REQUIRED")
        } else {
            Some("NO_ELIGIBLE_ACCOUNTS")
        }
    }

    #[must_use]
    pub fn snapshot_accounts(&self, store: &StateStore) -> Vec<Value> {
        store
            .data
            .accounts
            .iter()
            .map(|acc| {
                let mut m = acc.as_object().cloned().unwrap_or_default();
                let id = m.get("id").and_then(Value::as_str).unwrap_or("").to_string();
                let enabled = m.get("enabled").and_then(Value::as_bool).unwrap_or(true);
                let has_refresh = m
                    .get("refreshToken")
                    .and_then(Value::as_str)
                    .is_some_and(|t| !t.is_empty());
                let raw_status = m.get("status").and_then(Value::as_str).map(str::to_string);
                m.remove("refreshToken");
                m.remove("accessToken");
                let status = if !enabled {
                    "disabled".to_string()
                } else if let Some(s) = raw_status {
                    s
                } else if has_refresh {
                    "ready".to_string()
                } else {
                    "login_required".to_string()
                };
                let auth_status = if status == "auth_error" {
                    "auth_error"
                } else if has_refresh {
                    "signed_in"
                } else {
                    "login_required"
                };
                let routing_allowed = self
                    .policy
                    .routing_account_ids
                    .as_ref()
                    .is_none_or(|set| set.contains(id.as_str()));
                let in_flight = self.in_flight_count(&id);
                let max_in_flight = self.max_in_flight_per_account();
                let routing_eligible = routing_allowed
                    && enabled
                    && status == "ready"
                    && has_refresh
                    && in_flight < max_in_flight;
                let routing_exclusion_reason = if !enabled {
                    Some("disabled")
                } else if !has_refresh {
                    Some("login_required")
                } else if status != "ready" {
                    Some(status.as_str())
                } else if !routing_allowed {
                    Some("routing_policy")
                } else if in_flight >= max_in_flight {
                    Some("account_busy")
                } else {
                    None
                };
                let mut by_model = serde_json::Map::new();
                for model_id in [
                    "gemini-neon",
                    "gemini-carbon",
                    "gemini-helium",
                    "gemini-flash-lite",
                ] {
                    by_model.insert(
                        model_id.into(),
                        Value::Bool(routing_eligible && account_supports_model(acc, model_id)),
                    );
                }
                let plan_excluded: Vec<Value> = account_plan_excluded_models(acc)
                    .into_iter()
                    .filter(|model_id| !account_supports_model(acc, model_id))
                    .map(|s| Value::String(s.into()))
                    .collect();
                m.insert("enabled".into(), Value::Bool(enabled));
                m.insert("status".into(), Value::String(status.clone()));
                m.insert("authenticationStatus".into(), Value::String(auth_status.into()));
                m.insert("routingAllowed".into(), Value::Bool(routing_allowed));
                m.insert("routingEligible".into(), Value::Bool(routing_eligible));
                m.insert(
                    "routingExclusionReason".into(),
                    routing_exclusion_reason.map_or(Value::Null, |r| Value::String(r.into())),
                );
                m.insert("routingEligibilityByModel".into(), Value::Object(by_model));
                m.insert("inFlight".into(), Value::from(in_flight));
                m.insert("maxInFlight".into(), Value::from(max_in_flight));
                m.insert(
                    "softCooling".into(),
                    Value::Bool(self.stats.is_any_soft_cooling(&id)),
                );
                m.insert(
                    "ewmaHeadMs".into(),
                    self.stats
                        .latest_ewma_head_ms(&id)
                        .map_or(Value::Null, Value::from),
                );
                m.insert("planExcludedModels".into(), Value::Array(plan_excluded));
                m.entry("modelStates").or_insert_with(|| json!({}));
                m.entry("quota").or_insert_with(|| {
                    json!({ "source": "unknown", "remainingPercent": null, "updatedAt": null })
                });
                m.entry("subscription").or_insert_with(|| {
                    json!({ "source": "unknown", "status": "unknown", "tier": "unknown", "updatedAt": null })
                });
                m.entry("terms").or_insert_with(|| json!({ "status": "unknown" }));
                Value::Object(m)
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn account(id: &str) -> Value {
        json!({ "id": id, "refreshToken": "rt" })
    }

    #[test]
    fn restriction_intersects_the_routing_allowlist_and_shares_in_flight_counts() {
        let ids =
            |list: &[&str]| -> BTreeSet<String> { list.iter().map(|s| (*s).to_string()).collect() };
        let open = AccountPool::new(PoolPolicy::default());
        let bound = open.restricted_to(Some(&ids(&["b"])));
        assert!(!bound.is_account_routable(&account("a"), false));
        assert!(bound.is_account_routable(&account("b"), false));
        assert!(
            bound.is_account_routable(&account("a"), true),
            "forced routes ignore the allowlist"
        );
        assert!(
            open.restricted_to(None)
                .is_account_routable(&account("a"), false)
        );

        let global = AccountPool::new(PoolPolicy {
            routing_account_ids: Some(ids(&["a", "c"])),
            max_in_flight_per_account: 2,
            ..PoolPolicy::default()
        });
        assert_eq!(open.max_in_flight_per_account(), 6);
        let narrowed = global.restricted_to(Some(&ids(&["a", "b"])));
        assert_eq!(narrowed.policy.routing_account_ids, Some(ids(&["a"])));
        let disjoint = global.restricted_to(Some(&ids(&["b"])));
        assert_eq!(disjoint.policy.routing_account_ids, Some(BTreeSet::new()));
        assert!(!disjoint.is_account_routable(&account("a"), false));

        let slot1 = narrowed.acquire_account_slot("a").unwrap();
        assert_eq!(global.in_flight_count("a"), 1);
        let _slot2 = narrowed.acquire_account_slot("a").unwrap();
        assert!(narrowed.acquire_account_slot("a").is_none());
        drop(slot1);
        assert!(narrowed.acquire_account_slot("a").is_some());
    }
}

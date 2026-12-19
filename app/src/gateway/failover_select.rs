//! Stage-ranked failover fault retention (`Wave 2`).
//!
//! Prevents trailing cooling, dial-error, refresh, or timeout failures from overwriting an
//! earlier primary account's actionable upstream verdict (such as quota exhaustion or a canned
//! upstream failure).

use serde_json::Value;

use crate::gateway::error::GatewayFault;

/// Structured metadata attached to upstream gRPC error logs.
#[derive(Debug, Clone, Copy)]
pub(crate) struct UpstreamLogCtx<'a> {
    pub request_id: &'a str,
    pub account_id: &'a str,
    pub model: &'a str,
}

impl<'a> UpstreamLogCtx<'a> {
    #[must_use]
    pub(crate) const fn new(request_id: &'a str, account_id: &'a str, model: &'a str) -> Self {
        Self {
            request_id,
            account_id,
            model,
        }
    }
}

#[derive(Debug)]
struct RetainedAttempt {
    fault: GatewayFault,
    account_id: Option<String>,
    opened: bool,
    post_open: bool,
}

/// Tracks the highest-signal failure observed across candidate account attempts.
#[derive(Debug, Default)]
pub(crate) struct FailedAttemptRetention {
    best: Option<RetainedAttempt>,
}

impl FailedAttemptRetention {
    #[must_use]
    pub(crate) const fn new() -> Self {
        Self { best: None }
    }

    /// Records a candidate failure. `opened` indicates whether the upstream stream had already
    /// opened (or produced a response verdict) before failing.
    pub(crate) fn record(&mut self, fault: GatewayFault, account_id: Option<String>, opened: bool) {
        self.record_with_phase(fault, account_id, opened, opened);
    }

    fn record_with_phase(
        &mut self,
        fault: GatewayFault,
        account_id: Option<String>,
        opened: bool,
        post_open: bool,
    ) {
        let replace = match &self.best {
            None => true,
            Some(prev) => should_replace(&prev.fault, prev.opened, &fault, opened, post_open),
        };
        if replace {
            self.best = Some(RetainedAttempt {
                fault,
                account_id,
                opened,
                post_open,
            });
        }
    }

    /// Records an open-phase failure, treating upstream HTTP/gRPC verdicts as opened attempts.
    pub(crate) fn record_open_failure(&mut self, fault: GatewayFault, account_id: Option<String>) {
        let opened = fault.is_upstream_response();
        self.record_with_phase(fault, account_id, opened, false);
    }

    /// Merges another retention accumulator into `self`, keeping the higher-signal failure.
    pub(crate) fn merge(&mut self, other: Self) {
        if let Some(item) = other.best {
            self.record_with_phase(item.fault, item.account_id, item.opened, item.post_open);
        }
    }

    /// Returns the retained fault and originating account ID.
    #[must_use]
    pub(crate) fn into_pair(
        self,
        fallback_account: Option<String>,
    ) -> (GatewayFault, Option<String>) {
        let (fault, account_id, _) = self.into_parts(fallback_account);
        (fault, account_id)
    }

    /// Returns the retained fault, originating account ID, and opened flag.
    #[must_use]
    pub(crate) fn into_parts(
        self,
        fallback_account: Option<String>,
    ) -> (GatewayFault, Option<String>, bool) {
        match self.best {
            Some(item) => (
                item.fault,
                item.account_id.or(fallback_account),
                item.opened,
            ),
            None => (
                GatewayFault::new("NO_AVAILABLE_ACCOUNTS", 503),
                fallback_account,
                false,
            ),
        }
    }

    /// Records `fault`, drains the retained best failure, updates `active_account_id`, and returns
    /// the winning fault.
    pub(crate) fn resolve_into(
        &mut self,
        fault: GatewayFault,
        account_id: Option<String>,
        opened: bool,
        active_account_id: &mut String,
    ) -> GatewayFault {
        self.record(fault, account_id, opened);
        self.resolve_active(active_account_id)
    }

    /// Resolves a final open-phase failure (`opened` keeps its response-verdict retention bit;
    /// open-phase timeouts remain non-terminal for replacement).
    pub(crate) fn resolve_open_into(
        &mut self,
        fault: GatewayFault,
        account_id: Option<String>,
        opened: bool,
        active_account_id: &mut String,
    ) -> GatewayFault {
        self.record_with_phase(fault, account_id, opened, false);
        self.resolve_active(active_account_id)
    }

    fn resolve_active(&mut self, active_account_id: &mut String) -> GatewayFault {
        let fallback = (!active_account_id.is_empty()).then(|| active_account_id.clone());
        let (best, acct) = std::mem::take(self).into_pair(fallback);
        if let Some(id) = acct {
            *active_account_id = id;
        }
        best
    }

    /// Returns the retained fault, or `default` if no attempt failed.
    #[must_use]
    pub(crate) fn into_fault_or(self, default: GatewayFault) -> GatewayFault {
        self.best.map_or(default, |item| item.fault)
    }

    /// Returns the retained fault, or `503 NO_AVAILABLE_ACCOUNTS` if no attempt failed.
    #[must_use]
    pub(crate) fn into_fault(self) -> GatewayFault {
        self.into_fault_or(GatewayFault::new("NO_AVAILABLE_ACCOUNTS", 503))
    }
}

fn should_replace(
    prev: &GatewayFault,
    prev_opened: bool,
    next: &GatewayFault,
    next_opened: bool,
    next_post_open: bool,
) -> bool {
    if next.code == "NATIVE_TURN_TIMEOUT" {
        return next_post_open || !is_specific_upstream_verdict(&prev.code);
    }
    if next_opened != prev_opened {
        return next_opened;
    }
    if is_specific_upstream_verdict(&prev.code) && is_secondary_transport_fault(&next.code) {
        return false;
    }
    if is_secondary_transport_fault(&prev.code) && is_specific_upstream_verdict(&next.code) {
        return true;
    }
    true
}

fn is_specific_upstream_verdict(code: &str) -> bool {
    matches!(
        code,
        "NATIVE_QUOTA_EXHAUSTED"
            | "NATIVE_QUOTA_INSUFFICIENT"
            | "UPSTREAM_GENERIC_FAILURE"
            | "MODEL_DOWNGRADE_REJECTED"
            | "NATIVE_TERMS_REQUIRED"
            | "NATIVE_RESPONSE_REFUSED"
            | "NATIVE_ASYNC_RESPONSE_UNSUPPORTED"
            | "EMPTY_NATIVE_RESPONSE"
            | "NATIVE_PERMISSION_OR_AUTH"
    )
}

fn is_secondary_transport_fault(code: &str) -> bool {
    matches!(
        code,
        "NATIVE_CONNECTION_FAILED"
            | "NATIVE_STREAM_RESET"
            | "NATIVE_STREAM_CLOSED_EARLY"
            | "OAUTH_REFRESH_FAILED"
            | "NATIVE_TURN_TIMEOUT"
    )
}

pub(crate) fn map_grpc_status_with_message(
    code: u32,
    message: Option<&str>,
    log_ctx: UpstreamLogCtx<'_>,
) -> GatewayFault {
    let fault = match code {
        7 | 16 => GatewayFault::new("NATIVE_PERMISSION_OR_AUTH", 403),
        8 => GatewayFault::new("NATIVE_QUOTA_EXHAUSTED", 429),
        9 if message.is_some_and(|m| m.to_ascii_lowercase().contains("terms")) => {
            let mut f = GatewayFault::new("NATIVE_TERMS_REQUIRED", 403);
            if let Some(m) = message {
                f = f.with_public_message(m);
            }
            f
        }
        9 => GatewayFault::new("NATIVE_PRECONDITION_REQUIRED", 400),
        14 => GatewayFault::new("NATIVE_UPSTREAM_UNAVAILABLE", 503),
        4 => GatewayFault::new("NATIVE_TURN_TIMEOUT", 504),
        1 => GatewayFault::new("REQUEST_CANCELLED", 499),
        _ => GatewayFault::new("NATIVE_TURN_FAILED", 502),
    };
    eprintln!("{}", grpc_error_event(code, &fault, message, log_ctx));
    fault.with_upstream_response()
}

fn grpc_error_event(
    code: u32,
    fault: &GatewayFault,
    message: Option<&str>,
    log_ctx: UpstreamLogCtx<'_>,
) -> serde_json::Value {
    serde_json::json!({
        "event": "upstream.grpc_error",
        "at": crate::gateway::telemetry::now_iso(),
        "fault": fault.code,
        "grpc_status": code,
        "request_id": log_ctx.request_id,
        "account_id": log_ctx.account_id,
        "model": log_ctx.model,
        "message": message.map(crate::gateway::redact::escape_controls),
    })
}

/// Persisted cooling signals for one `(account, model)` at `now_ms`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct ModelCooldownSignals {
    pub account_until_ms: u64,
    pub model_until_ms: u64,
    pub quota_refill_until_ms: Option<u64>,
    pub quota_exhausted: bool,
}

impl ModelCooldownSignals {
    #[must_use]
    pub(crate) fn effective_until_ms(&self) -> u64 {
        self.account_until_ms
            .max(self.model_until_ms)
            .max(self.quota_refill_until_ms.unwrap_or(0))
    }

    #[must_use]
    pub(crate) fn is_cooling(&self, now_ms: u64) -> bool {
        self.effective_until_ms() > now_ms || self.quota_exhausted
    }

    #[must_use]
    pub(crate) fn reasons(&self, now_ms: u64) -> Vec<&'static str> {
        let mut reasons = Vec::new();
        if self.account_until_ms > now_ms {
            reasons.push("cooling_down");
        }
        if self.model_until_ms > now_ms {
            reasons.push("model_cooldown");
        }
        if self
            .quota_refill_until_ms
            .is_some_and(|until| until > now_ms)
        {
            reasons.push("quota_refill");
        }
        if self.quota_exhausted {
            reasons.push("quota_exhausted");
        }
        reasons
    }
}

/// Shared model-aware cooldown classification used by candidate selection and diagnostics explain.
pub(crate) fn model_cooldown_signals(
    acc: &Value,
    model_id: &str,
    feature_mode: Option<u8>,
    now_ms: u64,
) -> ModelCooldownSignals {
    let account_until_ms = acc
        .get("cooldownUntil")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let model_until_ms = if model_id.is_empty() {
        0
    } else {
        acc.get("modelStates")
            .and_then(|m| m.get(model_id))
            .and_then(|s| s.get("cooldownUntil"))
            .and_then(Value::as_u64)
            .unwrap_or(0)
    };
    let quota_refill_until_ms =
        crate::gateway::pool::quota_refills_future_ms(acc.get("quota"), feature_mode, now_ms);
    let quota_exhausted = crate::gateway::pool::quota_primary_budget_exhausted(
        acc.get("quota"),
        feature_mode,
        now_ms,
    );
    ModelCooldownSignals {
        account_until_ms,
        model_until_ms,
        quota_refill_until_ms,
        quota_exhausted,
    }
}

/// Selects and ranks candidate accounts under full routing options (tier order, quality, affinity).
pub(crate) fn eligible_candidates_with_opts(
    store: &crate::gateway::state::StateStore,
    pool: &crate::gateway::pool::AccountPool,
    model_id: Option<&str>,
    forced_id: Option<&str>,
    opts: crate::gateway::pool::CandidateSelectionOpts<'_>,
) -> Vec<crate::gateway::provider::CandidateAccount> {
    let now = crate::gateway::state::now_ms();
    let mut healthy = Vec::new();
    let mut cooling = Vec::new();
    let mut busy = Vec::new();
    for acc in &store.data.accounts {
        let Some(id) = acc.get("id").and_then(Value::as_str) else {
            continue;
        };
        if let Some(want) = forced_id
            && id != want
        {
            continue;
        }
        if !pool.is_account_routable(acc, forced_id.is_some()) {
            continue;
        }
        if forced_id.is_none()
            && let Some(mid) = model_id
            && !crate::gateway::pool::account_supports_model(acc, mid)
        {
            continue;
        }
        if forced_id.is_none()
            && opts.exclude_confirmed_free
            && crate::gateway::pool::is_confirmed_free_subscription(acc)
        {
            continue;
        }
        if forced_id.is_none()
            && opts.require_confirmed_high_res
            && !crate::gateway::pool::is_confirmed_high_res_image_subscription(acc)
        {
            continue;
        }
        let Some(rt) = acc
            .get("refreshToken")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
        else {
            continue;
        };
        let direct = acc
            .get("accessToken")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        let priority = acc
            .get("priority")
            .and_then(Value::as_u64)
            .unwrap_or(u64::MAX);
        let tier_rank = opts.prefer_tier_order.map_or(0, |o| o.rank(acc));
        let terms_blocked = acc.pointer("/terms/status").and_then(Value::as_str) == Some("error");
        let mid = model_id.unwrap_or("");
        let feature_mode = crate::openai::models::lookup_native_model(mid).map(|s| s.mode_category);
        let cooldown = model_cooldown_signals(acc, mid, feature_mode, now);
        let effective_cooldown = cooldown.effective_until_ms();
        let at_cap =
            forced_id.is_none() && pool.in_flight_count(id) >= pool.max_in_flight_per_account();
        let is_paced = forced_id.is_none() && !mid.is_empty() && pool.stats().is_paced(id, mid);
        let is_downgrade_cool =
            forced_id.is_none() && !mid.is_empty() && pool.stats().is_downgrade_cooling(id, mid);
        let cand = crate::gateway::provider::CandidateAccount {
            id: id.to_string(),
            refresh_token: rt.to_string(),
            direct_access_token: direct,
            priority,
            cooldown_until: effective_cooldown,
        };
        if at_cap {
            busy.push((tier_rank, cand));
            continue;
        }
        if (cooldown.is_cooling(now) || terms_blocked || is_paced || is_downgrade_cool)
            && forced_id.is_none()
        {
            cooling.push((tier_rank, cand));
        } else {
            healthy.push((tier_rank, cand));
        }
    }
    healthy.sort_by_key(|(tier_rank, c)| {
        let mid = model_id.unwrap_or("");
        let soft_cool = !mid.is_empty() && pool.stats().is_soft_cooling(&c.id, mid);
        let ewma = if mid.is_empty() {
            0
        } else {
            pool.stats().ewma_bucket_ms(&c.id, mid)
        };
        let is_avoided = opts.avoid_account_id == Some(c.id.as_str());
        let is_preferred = !is_avoided && opts.preferred_account_id == Some(c.id.as_str());
        let affinity_rank: u8 = if is_preferred {
            0
        } else if is_avoided {
            2
        } else {
            1
        };
        (
            affinity_rank,
            *tier_rank,
            c.priority,
            soft_cool,
            pool.in_flight_count(&c.id),
            ewma,
        )
    });
    cooling.sort_by_key(|(tier_rank, c)| {
        (
            *tier_rank,
            c.cooldown_until,
            c.priority,
            pool.in_flight_count(&c.id),
        )
    });
    let mut out: Vec<crate::gateway::provider::CandidateAccount> =
        healthy.into_iter().map(|(_, c)| c).collect();
    out.extend(cooling.into_iter().map(|(_, c)| c));
    if !busy.is_empty() {
        busy.sort_by_key(|(tier_rank, c)| (pool.in_flight_count(&c.id), *tier_rank, c.priority));
        out.extend(busy.into_iter().map(|(_, c)| c));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn preserves_opened_and_specific_verdicts_over_secondary_faults() {
        let mut ret = FailedAttemptRetention::new();
        ret.record(
            GatewayFault::new("NATIVE_QUOTA_EXHAUSTED", 429),
            Some("a1".into()),
            false,
        );
        ret.record(
            GatewayFault::new("NATIVE_CONNECTION_FAILED", 502),
            Some("a2".into()),
            false,
        );
        ret.record(
            GatewayFault::new("OAUTH_REFRESH_FAILED", 502),
            Some("a3".into()),
            false,
        );
        let (fault, acct) = ret.into_pair(Some("fallback".into()));
        assert_eq!(fault.code, "NATIVE_QUOTA_EXHAUSTED");
        assert_eq!(acct.as_deref(), Some("a1"));

        let mut ret2 = FailedAttemptRetention::new();
        ret2.record(
            GatewayFault::new("NATIVE_CONNECTION_FAILED", 502),
            Some("a1".into()),
            false,
        );
        ret2.record(
            GatewayFault::new("UPSTREAM_GENERIC_FAILURE", 502),
            Some("a2".into()),
            true,
        );
        ret2.record(
            GatewayFault::new("NATIVE_QUOTA_EXHAUSTED", 429),
            Some("a3".into()),
            false,
        );
        assert_eq!(
            ret2.into_fault_or(GatewayFault::new("NO_AVAILABLE_ACCOUNTS", 503))
                .code,
            "UPSTREAM_GENERIC_FAILURE"
        );

        let mut ret3 = FailedAttemptRetention::new();
        ret3.record_open_failure(
            GatewayFault::new("NATIVE_QUOTA_EXHAUSTED", 429).with_upstream_response(),
            Some("a1".into()),
        );
        let mut active = "a2".to_string();
        let resolved = ret3.resolve_into(
            GatewayFault::new("NATIVE_STREAM_RESET", 502),
            Some("a2".into()),
            true,
            &mut active,
        );
        assert_eq!(resolved.code, "NATIVE_QUOTA_EXHAUSTED");
        assert_eq!(active, "a1");
    }

    #[test]
    fn post_open_turn_timeout_replaces_earlier_quota_verdict() {
        let mut ret = FailedAttemptRetention::new();
        ret.record(
            GatewayFault::new("NATIVE_QUOTA_EXHAUSTED", 429),
            Some("a1".into()),
            true,
        );
        ret.record(
            GatewayFault::new("NATIVE_TURN_TIMEOUT", 504),
            Some("a2".into()),
            true,
        );
        let (fault, acct) = ret.into_pair(None);
        assert_eq!(fault.code, "NATIVE_TURN_TIMEOUT");
        assert_eq!(acct.as_deref(), Some("a2"));

        let mut pre_open = FailedAttemptRetention::new();
        pre_open.record(
            GatewayFault::new("NATIVE_QUOTA_EXHAUSTED", 429),
            Some("a1".into()),
            true,
        );
        pre_open.record(
            GatewayFault::new("NATIVE_TURN_TIMEOUT", 504),
            Some("a2".into()),
            false,
        );
        let (fault, acct) = pre_open.into_pair(None);
        assert_eq!(fault.code, "NATIVE_QUOTA_EXHAUSTED");
        assert_eq!(acct.as_deref(), Some("a1"));

        let mut grpc_open = FailedAttemptRetention::new();
        grpc_open.record_open_failure(
            GatewayFault::new("NATIVE_QUOTA_EXHAUSTED", 429).with_upstream_response(),
            Some("a1".into()),
        );
        grpc_open.record_open_failure(
            GatewayFault::new("NATIVE_TURN_TIMEOUT", 504).with_upstream_response(),
            Some("a2".into()),
        );
        let (fault, acct) = grpc_open.into_pair(None);
        assert_eq!(fault.code, "NATIVE_QUOTA_EXHAUSTED");
        assert_eq!(acct.as_deref(), Some("a1"));
    }

    fn temp_store(tag: &str) -> (std::path::PathBuf, crate::gateway::state::StateStore) {
        let dir = std::env::temp_dir()
            .canonicalize()
            .unwrap_or_else(|_| std::env::temp_dir())
            .join(format!(
                "gm-failover-{tag}-{}",
                crate::gateway::state::random_hex(8)
            ));
        let store = crate::gateway::state::StateStore::open(
            &dir,
            None,
            crate::gateway::state::OpenMode::CreateIfMissing,
        )
        .unwrap();
        (dir, store)
    }

    fn candidate_ids(store: &crate::gateway::state::StateStore, model: &str) -> Vec<String> {
        let pool =
            crate::gateway::pool::AccountPool::new(crate::gateway::pool::PoolPolicy::default());
        eligible_candidates_with_opts(
            store,
            &pool,
            Some(model),
            None,
            crate::gateway::pool::CandidateSelectionOpts::default(),
        )
        .into_iter()
        .map(|c| c.id)
        .collect()
    }

    #[test]
    fn future_quota_refill_or_zero_primary_budget_demotes_account() {
        let now = crate::gateway::state::now_ms();
        let now_iso = crate::gateway::telemetry::format_unix_secs_iso(now / 1_000);
        let refill_at = crate::gateway::telemetry::format_unix_secs_iso(now / 1_000 + 3_600);
        let (dir, mut store) = temp_store("quota-demote");
        store.data.accounts = vec![
            serde_json::json!({
                "id": "acct_refill",
                "enabled": true,
                "refreshToken": "rt1",
                "quota": {
                    "budgets": [{"available": 100.0, "max": 100.0, "remainingPercent": 100.0}],
                    "refillsUpdatedAt": now_iso,
                    "refills": [{"featureMode": 3, "refillAt": refill_at}]
                }
            }),
            serde_json::json!({
                "id": "acct_healthy",
                "enabled": true,
                "refreshToken": "rt2",
                "quota": {"budgets": [{"available": 90.0, "max": 100.0, "remainingPercent": 90.0}]}
            }),
        ];
        assert_eq!(
            candidate_ids(&store, "gemini-neon"),
            vec!["acct_healthy".to_string(), "acct_refill".to_string()]
        );
        // A refill scoped to another feature mode does not demote helium.
        assert_eq!(
            candidate_ids(&store, "gemini-helium"),
            vec!["acct_refill".to_string(), "acct_healthy".to_string()]
        );

        // Fresh zero primary budget demotes even without a refill timestamp.
        store.data.accounts[0] = serde_json::json!({
            "id": "acct_exhausted",
            "enabled": true,
            "refreshToken": "rt1",
            "quota": {
                "budgetsUpdatedAt": now_iso,
                "budgets": [{"available": 0.0, "max": 2400.0, "remainingPercent": 0.0}]
            }
        });
        assert_eq!(
            candidate_ids(&store, "gemini-neon"),
            vec!["acct_healthy".to_string(), "acct_exhausted".to_string()]
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn quota_cooldown_bounds_numeric_balance_and_observation_validity() {
        let now = crate::gateway::state::now_ms();
        let iso = |secs: i64| {
            crate::gateway::telemetry::format_unix_secs_iso(
                u64::try_from(i64::try_from(now / 1_000).unwrap() + secs).unwrap(),
            )
        };
        let (dir, mut store) = temp_store("quota-validity");
        let healthy = serde_json::json!({
            "id": "acct_healthy",
            "enabled": true,
            "refreshToken": "rt_ok",
            "quota": {"budgets": [{"available": 90.0, "max": 100.0, "remainingPercent": 90.0}]}
        });
        // Numeric positive balance wins over a rounded 0% remainingPercent.
        store.data.accounts = vec![
            serde_json::json!({
                "id": "acct_positive",
                "enabled": true,
                "refreshToken": "rt1",
                "quota": {"budgets": [{"available": 1.0, "max": 100_000.0, "remainingPercent": 0.0}]}
            }),
            healthy.clone(),
        ];
        assert_eq!(
            candidate_ids(&store, "gemini-neon"),
            vec!["acct_positive".to_string(), "acct_healthy".to_string()]
        );
        // Zero budget with an already-due refill or stale observation no longer demotes.
        store.data.accounts = vec![
            serde_json::json!({
                "id": "acct_expired_zero",
                "enabled": true,
                "refreshToken": "rt1",
                "quota": {
                    "budgetsUpdatedAt": iso(-7_200),
                    "budgets": [{"available": 0.0, "max": 2400.0, "remainingPercent": 0.0}],
                    "refills": [{"featureMode": 3, "refillAt": iso(-3_600)}]
                }
            }),
            healthy.clone(),
        ];
        assert_eq!(
            candidate_ids(&store, "gemini-neon"),
            vec!["acct_expired_zero".to_string(), "acct_healthy".to_string()]
        );
        store.data.accounts = vec![
            serde_json::json!({
                "id": "acct_stale_zero",
                "enabled": true,
                "refreshToken": "rt1",
                "quota": {
                    "budgetsUpdatedAt": iso(-90_000),
                    "budgets": [{"available": 0.0, "max": 2400.0, "remainingPercent": 0.0}]
                }
            }),
            healthy.clone(),
        ];
        assert_eq!(
            candidate_ids(&store, "gemini-neon"),
            vec!["acct_stale_zero".to_string(), "acct_healthy".to_string()]
        );
        // A fresh zero observation still demotes.
        store.data.accounts = vec![
            serde_json::json!({
                "id": "acct_fresh_zero",
                "enabled": true,
                "refreshToken": "rt1",
                "quota": {
                    "budgetsUpdatedAt": iso(0),
                    "budgets": [{"available": 0.0, "max": 2400.0, "remainingPercent": 0.0}]
                }
            }),
            healthy.clone(),
        ];
        assert_eq!(
            candidate_ids(&store, "gemini-neon"),
            vec!["acct_healthy".to_string(), "acct_fresh_zero".to_string()]
        );
        // Missing observation timestamps never demote from zero budget or unbounded refills.
        store.data.accounts = vec![
            serde_json::json!({
                "id": "acct_unknown_zero",
                "enabled": true,
                "refreshToken": "rt1",
                "quota": {
                    "budgets": [{"available": 0.0, "max": 2400.0, "remainingPercent": 0.0}],
                    "refills": [{"featureMode": 3, "refillAt": iso(-3_600)}]
                }
            }),
            healthy.clone(),
        ];
        assert_eq!(
            candidate_ids(&store, "gemini-neon"),
            vec!["acct_unknown_zero".to_string(), "acct_healthy".to_string()]
        );
        // A refill days away is bounded by 24h from its observation time in selection too.
        store.data.accounts = vec![
            serde_json::json!({
                "id": "acct_stale_refill",
                "enabled": true,
                "refreshToken": "rt1",
                "quota": {
                    "budgets": [{"available": 90.0, "max": 100.0, "remainingPercent": 90.0}],
                    "refills": [{"featureMode": 3, "refillAt": iso(172_800)}]
                }
            }),
            healthy,
        ];
        assert_eq!(
            candidate_ids(&store, "gemini-neon"),
            vec!["acct_stale_refill".to_string(), "acct_healthy".to_string()]
        );
        store.data.accounts[0]["quota"]["refillsUpdatedAt"] = serde_json::json!(iso(-90_000));
        assert_eq!(
            candidate_ids(&store, "gemini-neon"),
            vec!["acct_stale_refill".to_string(), "acct_healthy".to_string()]
        );
        store.data.accounts[0]["quota"]["refillsUpdatedAt"] = serde_json::json!(iso(0));
        assert_eq!(
            candidate_ids(&store, "gemini-neon"),
            vec!["acct_healthy".to_string(), "acct_stale_refill".to_string()]
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn quota_refill_scope_future_clock_clamp_and_refill_evidence() {
        let now = crate::gateway::state::now_ms();
        let iso = |secs: i64| {
            crate::gateway::telemetry::format_unix_secs_iso(
                u64::try_from(i64::try_from(now / 1_000).unwrap() + secs).unwrap(),
            )
        };
        // Unrecognized featureMode is never treated as an account-wide refill.
        let odd = serde_json::json!({
            "refillsUpdatedAt": iso(0),
            "refills": [{"featureMode": 999, "refillAt": iso(7_200)}]
        });
        let (account_wait, scoped_wait) =
            crate::gateway::pool::failure_cooldown_wait_ms(true, Some(&odd), Some(3), None, 0, now);
        assert_eq!(account_wait, 15_000);
        assert_eq!(scoped_wait, None);
        assert_eq!(
            crate::gateway::pool::quota_refills_future_ms(Some(&odd), Some(3), now),
            None
        );

        // Future-dated observations are clamped to the routing clock before the 24h cap.
        let future_obs = serde_json::json!({
            "refillsUpdatedAt": iso(86_400),
            "refills": [{"featureMode": 3, "refillAt": iso(172_800)}]
        });
        let deadline =
            crate::gateway::pool::quota_refills_future_ms(Some(&future_obs), Some(3), now)
                .expect("bounded future refill");
        let expected = now + crate::gateway::pool::QUOTA_REFILL_MAX_COOLDOWN_MS;
        assert!(
            deadline.abs_diff(expected) <= 1_500,
            "{deadline} vs {expected}"
        );

        // A refill-only update for another mode must not revive an expired zero balance.
        let prior = serde_json::json!({
            "source": "official", "status": "ok",
            "updatedAt": iso(-7_200), "budgetsUpdatedAt": iso(-7_200),
            "budgets": [{"available": 0.0, "max": 2_400.0, "remainingPercent": 0.0}],
            "refillsUpdatedAt": iso(-7_200),
            "refills": [{"featureMode": 3, "refillAt": iso(-3_600)}]
        });
        let incoming = serde_json::json!({
            "source": "official", "status": "ok", "updatedAt": iso(0),
            "budgets": [], "refillsUpdatedAt": iso(0),
            "refills": [{"featureMode": 1, "refillAt": iso(3_600)}],
            "remainingPercent": null, "usageRows": []
        });
        let merged = crate::wire::passive_quota::merge_quota_observation(Some(&prior), &incoming);
        assert!(!crate::gateway::pool::quota_primary_budget_exhausted(
            Some(&merged),
            Some(3),
            now,
        ));

        // A refill-only merge must not revive an expired 24h cap on a non-zero or expired budget,
        // nor duplicate a mode that the incoming update replaces.
        let prior_nonzero = serde_json::json!({
            "source": "official", "status": "ok",
            "updatedAt": iso(-90_000), "budgetsUpdatedAt": iso(-90_000),
            "budgets": [{"available": 50.0, "max": 100.0, "remainingPercent": 50.0}],
            "refillsUpdatedAt": iso(-90_000),
            "refills": [{"featureMode": 3, "refillAt": iso(82_800)}]
        });
        assert_eq!(
            crate::gateway::pool::quota_refills_future_ms(Some(&prior_nonzero), Some(3), now),
            None
        );
        let merged_nonzero =
            crate::wire::passive_quota::merge_quota_observation(Some(&prior_nonzero), &incoming);
        assert_eq!(
            crate::gateway::pool::quota_refills_future_ms(Some(&merged_nonzero), Some(3), now),
            None,
            "refill-only merge must not revive an expired 24h cap: {merged_nonzero}"
        );
        let prior_expired_zero = serde_json::json!({
            "source": "official", "status": "ok",
            "updatedAt": iso(-90_000), "budgetsUpdatedAt": iso(-90_000),
            "budgets": [{"available": 0.0, "max": 100.0, "remainingPercent": 0.0}],
            "refillsUpdatedAt": iso(-90_000),
            "refills": [{"featureMode": 3, "refillAt": iso(82_800)}]
        });
        let merged_expired_zero = crate::wire::passive_quota::merge_quota_observation(
            Some(&prior_expired_zero),
            &incoming,
        );
        assert_eq!(
            crate::gateway::pool::quota_refills_future_ms(Some(&merged_expired_zero), Some(3), now),
            None,
            "refill-only merge must not revive an expired zero budget's multi-day refill: {merged_expired_zero}"
        );
        let prior_zero_same_mode = serde_json::json!({
            "source": "official", "status": "ok",
            "updatedAt": iso(-600), "budgetsUpdatedAt": iso(-600),
            "budgets": [{"available": 0.0, "max": 100.0, "remainingPercent": 0.0}],
            "refillsUpdatedAt": iso(-600),
            "refills": [{"featureMode": 3, "refillAt": iso(1_800)}]
        });
        let incoming_same_mode = serde_json::json!({
            "source": "official", "status": "ok", "updatedAt": iso(0),
            "budgets": [], "refillsUpdatedAt": iso(0),
            "refills": [{"featureMode": 3, "refillAt": iso(3_600)}],
            "remainingPercent": null, "usageRows": []
        });
        let merged_same = crate::wire::passive_quota::merge_quota_observation(
            Some(&prior_zero_same_mode),
            &incoming_same_mode,
        );
        assert_eq!(
            merged_same["refills"].as_array().map(Vec::len),
            Some(1),
            "same-mode incoming refill must replace instead of duplicating: {merged_same}"
        );
        // Newer zero budget + expired prior refill cap: preserve retirement evidence without
        // renewing the expired 24h refill routing deadline.
        let prior_newer_budget = serde_json::json!({
            "source": "official", "status": "ok",
            "updatedAt": iso(-3_600), "budgetsUpdatedAt": iso(-3_600),
            "budgets": [{"available": 0.0, "max": 100.0, "remainingPercent": 0.0}],
            "refillsUpdatedAt": iso(-90_000),
            "refills": [{"featureMode": 3, "refillAt": iso(3_600)}]
        });
        assert_eq!(
            crate::gateway::pool::quota_refills_future_ms(Some(&prior_newer_budget), Some(3), now),
            None
        );
        let merged_split = crate::wire::passive_quota::merge_quota_observation(
            Some(&prior_newer_budget),
            &incoming,
        );
        assert_eq!(
            crate::gateway::pool::quota_refills_future_ms(Some(&merged_split), Some(3), now),
            None,
            "expired refill cap must stay expired after merge: {merged_split}"
        );
        assert!(
            !crate::gateway::pool::quota_primary_budget_exhausted(
                Some(&merged_split),
                Some(3),
                now + 7_200 * 1_000,
            ),
            "preserved refill must still retire zero budget once due: {merged_split}"
        );
    }

    #[test]
    fn persisted_model_downgrade_cooldown_only_demotes_affected_model() {
        let now = crate::gateway::state::now_ms();
        let (dir, mut store) = temp_store("model-cool");
        store.data.accounts = vec![
            serde_json::json!({
                "id": "acct_1",
                "enabled": true,
                "refreshToken": "rt1",
                "modelStates": {
                    "gemini-neon": {
                        "lastErrorCode": "MODEL_DOWNGRADE_REJECTED",
                        "lastErrorAt": now,
                        "cooldownUntil": now + 300_000
                    }
                }
            }),
            serde_json::json!({
                "id": "acct_2",
                "enabled": true,
                "refreshToken": "rt2"
            }),
        ];
        assert_eq!(
            candidate_ids(&store, "gemini-neon"),
            vec!["acct_2".to_string(), "acct_1".to_string()]
        );
        assert_eq!(
            candidate_ids(&store, "gemini-helium"),
            vec!["acct_1".to_string(), "acct_2".to_string()]
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn grpc_error_event_is_structured_with_full_context() {
        let ctx = UpstreamLogCtx::new("req_test", "acct_1", "gemini-neon");
        let fault = GatewayFault::new("NATIVE_QUOTA_EXHAUSTED", 429);
        let event = grpc_error_event(8, &fault, Some("limit reached"), ctx);
        assert_eq!(event["event"], "upstream.grpc_error");
        assert_eq!(event["fault"], "NATIVE_QUOTA_EXHAUSTED");
        assert_eq!(event["grpc_status"], 8);
        assert_eq!(event["request_id"], "req_test");
        assert_eq!(event["account_id"], "acct_1");
        assert_eq!(event["model"], "gemini-neon");
        assert_eq!(event["message"], "limit reached");
        assert!(
            event["at"]
                .as_str()
                .is_some_and(|s| s.ends_with('Z') && s.contains('T'))
        );
    }
}

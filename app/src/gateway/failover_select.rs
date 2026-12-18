//! Stage-ranked failover fault retention (`Wave 2`).
//!
//! Prevents trailing cooling, dial-error, refresh, or timeout failures from overwriting an
//! earlier primary account's actionable upstream verdict (such as quota exhaustion or a canned
//! upstream failure).

use crate::gateway::error::GatewayFault;

#[derive(Debug)]
struct RetainedAttempt {
    fault: GatewayFault,
    account_id: Option<String>,
    opened: bool,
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
        let replace = match &self.best {
            None => true,
            Some(prev) => should_replace(&prev.fault, prev.opened, &fault, opened),
        };
        if replace {
            self.best = Some(RetainedAttempt {
                fault,
                account_id,
                opened,
            });
        }
    }

    /// Records an open-phase failure, treating upstream HTTP/gRPC verdicts as opened attempts.
    pub(crate) fn record_open_failure(&mut self, fault: GatewayFault, account_id: Option<String>) {
        let opened = fault.is_upstream_response();
        self.record(fault, account_id, opened);
    }

    /// Merges another retention accumulator into `self`, keeping the higher-signal failure.
    pub(crate) fn merge(&mut self, other: Self) {
        if let Some(item) = other.best {
            self.record(item.fault, item.account_id, item.opened);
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
) -> bool {
    if next.code == "NATIVE_TURN_TIMEOUT" && !is_specific_upstream_verdict(&prev.code) {
        return true;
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

pub(crate) fn map_grpc_status_with_message(code: u32, message: Option<&str>) -> GatewayFault {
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
    if let Some(m) = message {
        eprintln!(
            "upstream.grpc_error grpc_status={code} fault={} msg={}",
            fault.code,
            crate::gateway::redact::escape_controls(m)
        );
    } else {
        eprintln!(
            "upstream.grpc_error grpc_status={code} fault={}",
            fault.code
        );
    }
    fault.with_upstream_response()
}

/// Selects and ranks candidate accounts under full routing options (tier order, quality, affinity).
pub(crate) fn eligible_candidates_with_opts(
    store: &crate::gateway::state::StateStore,
    pool: &crate::gateway::pool::AccountPool,
    model_id: Option<&str>,
    forced_id: Option<&str>,
    opts: crate::gateway::pool::CandidateSelectionOpts<'_>,
) -> Vec<crate::gateway::provider::CandidateAccount> {
    use serde_json::Value;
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
        let cooldown_until = acc
            .get("cooldownUntil")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let tier_rank = opts.prefer_tier_order.map_or(0, |o| o.rank(acc));
        let terms_blocked = acc.pointer("/terms/status").and_then(Value::as_str) == Some("error");
        let mid = model_id.unwrap_or("");
        let at_cap = forced_id.is_none()
            && pool.in_flight_count(id) >= crate::gateway::pool::MAX_IN_FLIGHT_PER_ACCOUNT;
        let is_paced = forced_id.is_none() && !mid.is_empty() && pool.stats().is_paced(id, mid);
        let is_downgrade_cool =
            forced_id.is_none() && !mid.is_empty() && pool.stats().is_downgrade_cooling(id, mid);
        let cand = crate::gateway::provider::CandidateAccount {
            id: id.to_string(),
            refresh_token: rt.to_string(),
            direct_access_token: direct,
            priority,
            cooldown_until,
        };
        if at_cap {
            busy.push((tier_rank, cand));
            continue;
        }
        if (cooldown_until > now || terms_blocked || is_paced || is_downgrade_cool)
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
    if out.is_empty() && !busy.is_empty() {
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
}

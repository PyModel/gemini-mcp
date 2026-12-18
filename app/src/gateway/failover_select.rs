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

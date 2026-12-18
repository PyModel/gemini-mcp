//! Stage-ranked failover fault retention (`Wave 2`).
//!
//! Prevents trailing cooling, dial-error, refresh, or timeout failures from overwriting an
//! earlier primary account's actionable upstream verdict (such as quota exhaustion or a canned
//! upstream failure).

use crate::gateway::error::GatewayFault;

/// Tracks the highest-signal failure observed across candidate account attempts.
#[derive(Debug, Default)]
pub(crate) struct FailedAttemptRetention {
    best: Option<(GatewayFault, bool)>,
}

impl FailedAttemptRetention {
    #[must_use]
    pub(crate) const fn new() -> Self {
        Self { best: None }
    }

    /// Records a candidate failure. `opened` indicates whether the upstream stream had already
    /// opened (or produced a response verdict) before failing.
    pub(crate) fn record(&mut self, fault: GatewayFault, opened: bool) {
        let replace = match &self.best {
            None => true,
            Some((prev, prev_opened)) => should_replace(prev, *prev_opened, &fault, opened),
        };
        if replace {
            self.best = Some((fault, opened));
        }
    }

    /// Returns the retained fault, or `default` if no attempt failed.
    #[must_use]
    pub(crate) fn into_fault_or(self, default: GatewayFault) -> GatewayFault {
        self.best.map_or(default, |(fault, _)| fault)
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn preserves_opened_and_specific_verdicts_over_secondary_faults() {
        let mut ret = FailedAttemptRetention::new();
        ret.record(GatewayFault::new("NATIVE_QUOTA_EXHAUSTED", 429), false);
        ret.record(GatewayFault::new("NATIVE_CONNECTION_FAILED", 502), false);
        ret.record(GatewayFault::new("OAUTH_REFRESH_FAILED", 502), false);
        assert_eq!(
            ret.into_fault_or(GatewayFault::new("NO_AVAILABLE_ACCOUNTS", 503))
                .code,
            "NATIVE_QUOTA_EXHAUSTED"
        );

        let mut ret2 = FailedAttemptRetention::new();
        ret2.record(GatewayFault::new("NATIVE_CONNECTION_FAILED", 502), false);
        ret2.record(GatewayFault::new("UPSTREAM_GENERIC_FAILURE", 502), true);
        ret2.record(GatewayFault::new("NATIVE_QUOTA_EXHAUSTED", 429), false);
        assert_eq!(
            ret2.into_fault_or(GatewayFault::new("NO_AVAILABLE_ACCOUNTS", 503))
                .code,
            "UPSTREAM_GENERIC_FAILURE"
        );
    }
}

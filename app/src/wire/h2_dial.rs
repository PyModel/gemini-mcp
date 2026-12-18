//! Decoupled TCP/TLS/HTTP2 connect timeout helper (`Wave 2`).
//!
//! Ensures a stalled direct dial fails over via `502 NATIVE_CONNECTION_FAILED` after
//! `DEFAULT_CONNECT_TIMEOUT` (15s) while the overall turn deadline still has remaining budget,
//! reserving terminal `504 NATIVE_TURN_TIMEOUT` for genuine turn-budget expiry.

use std::future::Future;
use std::time::{Duration, Instant};

use crate::gateway::error::{FaultKind, GatewayFault};
use crate::wire::transport::DEFAULT_CONNECT_TIMEOUT;

/// Computes the connect deadline bounded by `DEFAULT_CONNECT_TIMEOUT`.
#[must_use]
pub(crate) fn connect_deadline_now() -> Instant {
    Instant::now() + DEFAULT_CONNECT_TIMEOUT
}

/// Awaits `fut` under `turn_deadline.min(connect_deadline)`.
///
/// Maps connect-deadline expiry (while `turn_deadline` still has budget) to retryable
/// `502 NATIVE_CONNECTION_FAILED` (`FaultKind::Provider`), and turn-deadline expiry to
/// terminal `504 NATIVE_TURN_TIMEOUT`.
pub async fn timeout_connect_step<F, T, E>(
    turn_deadline: Instant,
    connect_deadline: Instant,
    fut: F,
) -> Result<T, GatewayFault>
where
    F: Future<Output = Result<T, E>>,
{
    let now = Instant::now();
    if now >= turn_deadline {
        return Err(GatewayFault::new("NATIVE_TURN_TIMEOUT", 504));
    }
    let effective = turn_deadline.min(connect_deadline);
    let budget = effective.saturating_duration_since(now);
    if budget.is_zero() {
        return Err(
            GatewayFault::new("NATIVE_CONNECTION_FAILED", 502).with_kind(FaultKind::Provider)
        );
    }
    match tokio::time::timeout(budget, fut).await {
        Ok(Ok(val)) => Ok(val),
        Ok(Err(_)) => {
            Err(GatewayFault::new("NATIVE_CONNECTION_FAILED", 502).with_kind(FaultKind::Provider))
        }
        Err(_) => {
            if Instant::now() < turn_deadline && connect_deadline < turn_deadline {
                Err(GatewayFault::new("NATIVE_CONNECTION_FAILED", 502)
                    .with_kind(FaultKind::Provider))
            } else {
                Err(GatewayFault::new("NATIVE_TURN_TIMEOUT", 504))
            }
        }
    }
}

/// Convenience helper for tests/callers specifying a custom connect timeout duration.
#[must_use]
pub fn connect_deadline_after(timeout: Duration) -> Instant {
    Instant::now() + timeout
}

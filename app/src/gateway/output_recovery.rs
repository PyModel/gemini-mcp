//! Single-account output recovery policy, structured-output retry instructions, and opt-in
//! terminal `GENERATION_FAILED` status mapping (`GATEWAY_TERMINAL_GENERATION_FAILED`).

#![forbid(unsafe_code)]

use std::time::Duration;

use crate::gateway::error::GatewayFault;

const NO_OUTPUT_FAILURES: [&str; 7] = [
    "NATIVE_STREAM_CLOSED_EARLY",
    "NATIVE_TURN_TIMEOUT",
    "NATIVE_STREAM_RESET",
    "NATIVE_CONNECTION_FAILED",
    "NATIVE_STREAM_FAILED",
    "INCOMPLETE_NATIVE_RESPONSE",
    "EMPTY_NATIVE_RESPONSE",
];

/// Returns a concise recovery instruction appended when retrying a structured-output validation
/// failure (`INVALID_STRUCTURED_OUTPUT_JSON` or `STRUCTURED_OUTPUT_SCHEMA_MISMATCH`).
#[must_use]
pub fn structured_output_recovery_instruction(code: &str) -> &'static str {
    match code {
        "INVALID_STRUCTURED_OUTPUT_JSON" => {
            "[System] Your previous response was not valid JSON. Reply with ONLY a single valid JSON value matching the requested format, with no prose or markdown fences."
        }
        _ => {
            "[System] Your previous JSON response violated the required JSON Schema. Reply with ONLY a single valid JSON value that strictly satisfies every schema constraint."
        }
    }
}

/// Appends a structured-output recovery instruction to `base_user_text` if the combined prompt
/// stays within `max_prompt_bytes` (`0` = no extra cap beyond 4 MiB).
#[must_use]
pub fn append_structured_output_recovery(
    base_user_text: &str,
    code: &str,
    max_prompt_bytes: usize,
) -> Option<String> {
    let instr = structured_output_recovery_instruction(code);
    let ceiling = if max_prompt_bytes == 0 || max_prompt_bytes == usize::MAX {
        4 * 1024 * 1024
    } else {
        max_prompt_bytes
    };
    let needed = base_user_text
        .len()
        .saturating_add(2)
        .saturating_add(instr.len());
    if needed > ceiling {
        return None;
    }
    Some(format!("{base_user_text}\n\n{instr}"))
}

/// Decides whether a single-account non-transport output/unavailable fault may retry once on the
/// same account when `allow_automatic_recovery` is enabled and no output has been committed yet.
#[must_use]
pub fn should_retry_same_account_output(
    fault: &GatewayFault,
    allow_auto_recovery: bool,
    no_alt_account: bool,
    same_account_output_retries: usize,
    committed: bool,
) -> Option<Duration> {
    if !allow_auto_recovery || !no_alt_account || same_account_output_retries > 0 || committed {
        return None;
    }
    match fault.code.as_str() {
        "EMPTY_NATIVE_RESPONSE" | "UPSTREAM_GENERIC_FAILURE" | "INCOMPLETE_NATIVE_RESPONSE" => {
            Some(Duration::ZERO)
        }
        "NATIVE_UPSTREAM_UNAVAILABLE" => Some(Duration::from_millis(250)),
        _ => None,
    }
}

/// Maps exhausted zero-output upstream failures to terminal `422` (Chat) / `400` (Responses)
/// `GENERATION_FAILED` when `GATEWAY_TERMINAL_GENERATION_FAILED=1` is enabled and eligible.
#[must_use]
pub fn maybe_map_terminal_generation_failed(
    fault: GatewayFault,
    is_responses: bool,
    enabled: bool,
    eligible: bool,
) -> GatewayFault {
    if !enabled
        || !eligible
        || fault.is_generation_committed()
        || !NO_OUTPUT_FAILURES.contains(&fault.code.as_str())
    {
        return fault;
    }
    let status = if is_responses { 400 } else { 422 };
    GatewayFault::new("GENERATION_FAILED", status).with_terminal_no_output(fault.code, fault.status)
}

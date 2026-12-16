//! Outbound `User-Agent` resolution.
//!
//! Uses a neutral runtime token (`"node"`) by default across Google upstream transports,
//! `ToS` payloads, and isolated third-party image downloads, with an optional validated
//! `GEMINI_USER_AGENT` override for Google endpoints only.

use std::sync::atomic::{AtomicBool, Ordering};

use http::HeaderValue;

use crate::gateway::environment::EnvSnapshot;

/// Default neutral outbound `User-Agent` token.
pub const DEFAULT_OUTBOUND_USER_AGENT: &str = "node";

const MAX_USER_AGENT_BYTES: usize = 256;

static WARNED_INVALID_USER_AGENT: AtomicBool = AtomicBool::new(false);

/// Validates an optional `GEMINI_USER_AGENT` override:
/// 1..=256 printable ASCII bytes, no leading/trailing space, no CR/LF/NUL/control/non-ASCII.
#[must_use]
pub fn is_valid_user_agent(value: &str) -> bool {
    let bytes = value.as_bytes();
    let Some((&first, rest)) = bytes.split_first() else {
        return false;
    };
    if bytes.len() > MAX_USER_AGENT_BYTES {
        return false;
    }
    let last = *rest.last().unwrap_or(&first);
    if !(0x21..=0x7e).contains(&first) || !(0x21..=0x7e).contains(&last) {
        return false;
    }
    bytes.iter().all(|&b| (0x20..=0x7e).contains(&b))
}

/// Resolves the outbound User-Agent for Google upstream transports and `ToS` payloads.
/// Emits a one-time sanitized stderr warning on invalid `GEMINI_USER_AGENT` values
/// (never echoing the rejected value) and falls back to [`DEFAULT_OUTBOUND_USER_AGENT`].
#[must_use]
pub fn resolve_outbound_user_agent(env: &EnvSnapshot) -> String {
    let Some(raw) = env.get("GEMINI_USER_AGENT") else {
        return DEFAULT_OUTBOUND_USER_AGENT.to_string();
    };
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return DEFAULT_OUTBOUND_USER_AGENT.to_string();
    }
    if is_valid_user_agent(trimmed) {
        return trimmed.to_string();
    }
    if !WARNED_INVALID_USER_AGENT.swap(true, Ordering::AcqRel) {
        eprintln!("[gemini-gateway] Invalid GEMINI_USER_AGENT; using default User-Agent.");
    }
    DEFAULT_OUTBOUND_USER_AGENT.to_string()
}

/// Resolves the outbound `User-Agent` header value for Google upstream requests.
#[must_use]
pub fn outbound_user_agent_header(env: &EnvSnapshot) -> HeaderValue {
    let ua = resolve_outbound_user_agent(env);
    HeaderValue::from_str(&ua)
        .unwrap_or_else(|_| HeaderValue::from_static(DEFAULT_OUTBOUND_USER_AGENT))
}

/// Fixed neutral `User-Agent` header for isolated third-party image downloads
/// (never inherits `GEMINI_USER_AGENT`).
#[must_use]
pub fn neutral_user_agent_header() -> HeaderValue {
    HeaderValue::from_static(DEFAULT_OUTBOUND_USER_AGENT)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_and_resolves_user_agent_override() {
        assert_eq!(resolve_outbound_user_agent(&EnvSnapshot::default()), "node");
        let ok_env = EnvSnapshot::from_pairs([("GEMINI_USER_AGENT", "  CustomAgent/2.0 (test) ")]);
        assert_eq!(
            resolve_outbound_user_agent(&ok_env),
            "CustomAgent/2.0 (test)"
        );

        assert!(is_valid_user_agent("a"));
        assert!(is_valid_user_agent(&"x".repeat(256)));
        assert!(!is_valid_user_agent(""));
        assert!(!is_valid_user_agent(" leading"));
        assert!(!is_valid_user_agent("trailing "));
        assert!(!is_valid_user_agent("bad\r\nheader"));
        assert!(!is_valid_user_agent("bad\0nul"));
        assert!(!is_valid_user_agent("non-ascii-é"));
        assert!(!is_valid_user_agent(&"x".repeat(257)));

        let bad_env = EnvSnapshot::from_pairs([("GEMINI_USER_AGENT", "bad\nvalue")]);
        assert_eq!(resolve_outbound_user_agent(&bad_env), "node");
        assert_eq!(neutral_user_agent_header().to_str().unwrap(), "node");
    }
}

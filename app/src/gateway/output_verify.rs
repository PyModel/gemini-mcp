//! Native ROBIN output verification and per-turn frame/wire/output safety caps.
//!
//! Verifies upstream model identity (resolved mode across all 4 canonical modes, `fallback == 1`,
//! non-zero `downgrade_reason`, and field-30 `attribution` family words), detects upstream safety
//! refusals (`ClientGenerateResponse` fields `13`/`17`) and async Deep Think placeholders, and
//! centralizes per-turn memory/output limits shared by unary and streaming loops.

use crate::gateway::error::GatewayFault;

/// Maximum gRPC response frames accepted in a single text turn (`NATIVE_RESPONSE_LIMIT`).
pub(crate) const MAX_TEXT_FRAMES: usize = 4_096;
/// Maximum byte length of a single decoded gRPC response frame (`NATIVE_FRAME_REJECTED`).
pub(crate) const MAX_TEXT_FRAME_BYTES: usize = 1024 * 1024;
/// Maximum aggregate compressed/uncompressed wire bytes per turn (`NATIVE_RECEIVE_LIMIT`).
pub(crate) const MAX_TEXT_WIRE_BYTES: usize = 256 * 1024 * 1024;
/// Maximum UTF-8 answer text size per turn (`RESPONSE_TOO_LARGE`).
pub(crate) const MAX_OUTPUT_BYTES: usize = 8 * 1024 * 1024;
/// Maximum prompt-tool invocations extracted in a single turn (`TOOL_SIZE_LIMIT`).
pub(crate) const MAX_TOOL_CALLS_PER_TURN: usize = 32;
/// Silent accumulation ceiling for ROBIN thought summaries in `ThoughtAccumulator`.
pub(crate) const MAX_THOUGHT_BYTES: usize = 1024 * 1024;

/// Tracks cumulative per-turn wire bytes and frame counts against safety ceilings.
#[derive(Debug, Default)]
pub(crate) struct TurnWireBudget {
    wire_bytes: usize,
    frames: usize,
}

impl TurnWireBudget {
    pub(crate) fn observe_chunk(&mut self, len: usize) -> Result<(), GatewayFault> {
        self.wire_bytes = self.wire_bytes.saturating_add(len);
        if self.wire_bytes > MAX_TEXT_WIRE_BYTES {
            return Err(GatewayFault::new("NATIVE_RECEIVE_LIMIT", 502));
        }
        Ok(())
    }

    pub(crate) fn observe_frame(&mut self, len: usize) -> Result<(), GatewayFault> {
        self.frames = self.frames.saturating_add(1);
        if self.frames > MAX_TEXT_FRAMES {
            return Err(GatewayFault::new("NATIVE_RESPONSE_LIMIT", 502));
        }
        if len > MAX_TEXT_FRAME_BYTES {
            return Err(GatewayFault::new("NATIVE_FRAME_REJECTED", 502));
        }
        Ok(())
    }

    pub(crate) fn check_output_len(len: usize) -> Result<(), GatewayFault> {
        if len > MAX_OUTPUT_BYTES {
            return Err(GatewayFault::new("RESPONSE_TOO_LARGE", 502));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct OutputVerifyInput<'a> {
    pub requested_mode: u8,
    pub resolved_mode: Option<u64>,
    pub fallback: Option<u64>,
    pub downgrade_reason: Option<u64>,
    pub attribution: Option<&'a str>,
    pub text: &'a str,
    pub refused: bool,
}

/// Checks whether `haystack` contains ASCII word `word` (case-insensitive, word boundaries).
fn has_ascii_word(haystack: &str, word: &str) -> bool {
    let hb = haystack.as_bytes();
    let wb = word.as_bytes();
    if wb.is_empty() || hb.len() < wb.len() {
        return false;
    }
    let is_word_byte = |b: u8| b.is_ascii_alphanumeric() || b == b'_';
    let last_start = hb.len() - wb.len();
    for i in 0..=last_start {
        let Some(slice) = hb.get(i..i + wb.len()) else {
            continue;
        };
        if !slice.eq_ignore_ascii_case(wb) {
            continue;
        }
        let left_ok = i == 0 || hb.get(i - 1).is_none_or(|&b| !is_word_byte(b));
        let right_ok = hb.get(i + wb.len()).is_none_or(|&b| !is_word_byte(b));
        if left_ok && right_ok {
            return true;
        }
    }
    false
}

/// Returns `true` when `text` is Gemini's async Deep Think deferral placeholder
/// (`I'm on it. Responses with Deep Think can take some time, so check back in a bit. https://googleusercontent.com/agentic_processing_chip/<digits>`).
#[must_use]
pub(crate) fn is_async_deep_think_placeholder(text: &str) -> bool {
    const PREFIX: [&str; 16] = [
        "I'm",
        "on",
        "it.",
        "Responses",
        "with",
        "Deep",
        "Think",
        "can",
        "take",
        "some",
        "time,",
        "so",
        "check",
        "back",
        "in",
        "a",
    ];
    const CHIP_PREFIX: &str = "googleusercontent.com/agentic_processing_chip/";
    let trimmed = text.trim();
    if trimmed.is_empty() || trimmed.len() > 512 {
        return false;
    }
    let tokens: Vec<&str> = trimmed.split_whitespace().collect();
    if tokens.len() != PREFIX.len() + 2 {
        return false;
    }
    for (got, want) in tokens.iter().zip(PREFIX.iter()) {
        if !got.eq_ignore_ascii_case(want) {
            return false;
        }
    }
    if !tokens
        .get(PREFIX.len())
        .is_some_and(|t| t.eq_ignore_ascii_case("bit."))
    {
        return false;
    }
    let Some(&url) = tokens.get(PREFIX.len() + 1) else {
        return false;
    };
    let rest = url
        .get(..8)
        .is_some_and(|p| p.eq_ignore_ascii_case("https://"))
        .then(|| url.get(8..))
        .flatten()
        .or_else(|| {
            url.get(..7)
                .is_some_and(|p| p.eq_ignore_ascii_case("http://"))
                .then(|| url.get(7..))
                .flatten()
        });
    let Some(rest) = rest else {
        return false;
    };
    let Some(head) = rest.get(..CHIP_PREFIX.len()) else {
        return false;
    };
    if !head.eq_ignore_ascii_case(CHIP_PREFIX) {
        return false;
    }
    let Some(digits) = rest.get(CHIP_PREFIX.len()..) else {
        return false;
    };
    !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit())
}

/// Verifies upstream output integrity: refusal signals, downgrade/quota codes, resolved mode
/// parity across all 4 canonical modes (`1, 3, 6, 8`), field-30 attribution family matching, and
/// async Deep Think placeholder rejection.
pub(crate) fn verify_native_output(input: &OutputVerifyInput<'_>) -> Result<(), GatewayFault> {
    if input.refused {
        return Err(GatewayFault::new("NATIVE_RESPONSE_REFUSED", 422));
    }
    if input.downgrade_reason == Some(8) {
        return Err(GatewayFault::new("NATIVE_QUOTA_INSUFFICIENT", 429));
    }
    if input
        .downgrade_reason
        .is_some_and(|r| matches!(r, 2 | 3 | 6))
    {
        return Err(GatewayFault::new("NATIVE_QUOTA_EXHAUSTED", 429));
    }
    if input.downgrade_reason.is_some_and(|r| r != 0) || input.fallback == Some(1) {
        return Err(GatewayFault::new("MODEL_DOWNGRADE_REJECTED", 502));
    }
    if matches!(input.requested_mode, 1 | 3 | 6 | 8)
        && let Some(actual) = input.resolved_mode
        && actual != 0
        && actual != u64::from(input.requested_mode)
    {
        return Err(GatewayFault::new("MODEL_DOWNGRADE_REJECTED", 502));
    }
    if let Some(attr) = input.attribution.filter(|s| !s.trim().is_empty()) {
        let mut matched_mode: Option<u8> = None;
        for (word, mode) in [("hydrogen", 1u8), ("neon", 3u8), ("carbon", 8u8)] {
            if has_ascii_word(attr, word) {
                if let Some(prev) = matched_mode
                    && prev != mode
                {
                    return Err(GatewayFault::new("MODEL_DOWNGRADE_REJECTED", 502));
                }
                matched_mode = Some(mode);
            }
        }
        if let Some(found_mode) = matched_mode
            && found_mode != input.requested_mode
        {
            return Err(GatewayFault::new("MODEL_DOWNGRADE_REJECTED", 502));
        }
    }
    if !input.text.is_empty() && is_async_deep_think_placeholder(input.text) {
        return Err(GatewayFault::new("NATIVE_ASYNC_RESPONSE_UNSUPPORTED", 422));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn detects_async_deep_think_placeholder_and_attribution_word_boundaries() {
        assert!(is_async_deep_think_placeholder(
            "  I'm on it. Responses with Deep Think can take some time, so check back in a bit. https://googleusercontent.com/agentic_processing_chip/98765  "
        ));
        assert!(!is_async_deep_think_placeholder(
            "I'm on it. Responses with Deep Think can take some time, so check back in a bit."
        ));
        assert!(has_ascii_word("Generated by Gemini Hydrogen", "hydrogen"));
        assert!(!has_ascii_word("carbonated beverage", "carbon"));
    }
}

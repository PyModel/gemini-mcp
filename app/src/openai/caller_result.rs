//! Wire-level `[Caller tool result]` hallucination detection and streaming preview hold.

#![forbid(unsafe_code)]

const MARKER: &str = "[Caller tool result]";
const JSON_KEY: &str = "{\"tool_call_id\"";

/// Classification of a line/fragment against the `[Caller tool result] {"tool_call_id": ...}` pattern.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CallerResultClass {
    Match,
    Pending,
    None,
}

fn is_prefix_of(candidate: &str, full: &str) -> bool {
    !candidate.is_empty() && candidate.len() < full.len() && full.starts_with(candidate)
}

/// Classifies `raw` against optional `0..=3` leading spaces + `[Caller tool result]` +
/// `>= 1` whitespace (spaces/tabs + optional `\r?\n`) + `{"tool_call_id"` + optional spaces/tabs + `:`.
#[must_use]
pub fn classify_caller_result_wire(raw: &str) -> CallerResultClass {
    // Allow 0..=3 leading ASCII spaces.
    let mut leading_spaces = 0usize;
    for b in raw.bytes() {
        if b == b' ' && leading_spaces < 3 {
            leading_spaces += 1;
        } else {
            break;
        }
    }
    let rest = raw.get(leading_spaces..).unwrap_or("");
    if rest.is_empty() {
        return if leading_spaces > 0 {
            CallerResultClass::Pending
        } else {
            CallerResultClass::None
        };
    }

    let Some(after_marker) = rest.strip_prefix(MARKER) else {
        return if is_prefix_of(rest, MARKER) {
            CallerResultClass::Pending
        } else {
            CallerResultClass::None
        };
    };

    if after_marker.is_empty() {
        return CallerResultClass::Pending;
    }

    // Consume >= 1 whitespace: `[ \t]*` + optional `\r?\n` + `[ \t]*`.
    let mut pos = 0usize;
    let bytes = after_marker.as_bytes();
    while bytes.get(pos).is_some_and(|&b| b == b' ' || b == b'\t') {
        pos += 1;
    }
    if bytes.get(pos) == Some(&b'\r') {
        pos += 1;
        if pos == bytes.len() {
            return CallerResultClass::Pending;
        }
        if bytes.get(pos) == Some(&b'\n') {
            pos += 1;
        } else {
            return CallerResultClass::None;
        }
    } else if bytes.get(pos) == Some(&b'\n') {
        pos += 1;
    }
    while bytes.get(pos).is_some_and(|&b| b == b' ' || b == b'\t') {
        pos += 1;
    }
    if pos == 0 {
        return CallerResultClass::None;
    }

    let after_ws = after_marker.get(pos..).unwrap_or("");
    if after_ws.is_empty() {
        return CallerResultClass::Pending;
    }

    let Some(after_key) = after_ws.strip_prefix(JSON_KEY) else {
        return if is_prefix_of(after_ws, JSON_KEY) {
            CallerResultClass::Pending
        } else {
            CallerResultClass::None
        };
    };

    let trimmed_key = after_key.trim_start_matches([' ', '\t']);
    if trimmed_key.is_empty() {
        return CallerResultClass::Pending;
    }
    if trimmed_key.starts_with(':') {
        CallerResultClass::Match
    } else {
        CallerResultClass::None
    }
}

/// Returns the safe streaming preview byte cut (`<= s.len()`), holding back any trailing line
/// that classifies as `Pending` or `Match` so partial `[Caller tool result]` markers never leak.
#[must_use]
pub fn caller_result_preview_cut(s: &str) -> usize {
    if s.is_empty() {
        return 0;
    }
    // Check the last 2 lines (handles `[Caller tool result]\n{"tool_call_id":` split across 2 lines).
    let mut line_starts = Vec::new();
    line_starts.push(0usize);
    for (idx, b) in s.bytes().enumerate() {
        if b == b'\n' && idx < s.len() {
            line_starts.push(idx + 1);
        }
    }
    let check_from = line_starts.len().saturating_sub(2);
    for &start in line_starts.get(check_from..).unwrap_or(&[]) {
        let tail = s.get(start..).unwrap_or("");
        if matches!(
            classify_caller_result_wire(tail),
            CallerResultClass::Pending | CallerResultClass::Match
        ) {
            return start;
        }
    }
    s.len()
}

/// Scans `s` line-by-line (skipping triple-backtick/tilde fenced code blocks) and returns the
/// byte offset of the first line matching `CallerResultClass::Match`.
#[must_use]
pub fn find_caller_result_match_offset(s: &str) -> Option<usize> {
    let mut in_fence: Option<u8> = None;
    let mut offset = 0usize;
    while offset < s.len() {
        let rest = s.get(offset..).unwrap_or("");
        let line_len = rest.find('\n').map_or(rest.len(), |i| i + 1);
        let line = rest.get(..line_len).unwrap_or("");
        let trimmed = line.trim_start();
        if let Some(fence_ch) = in_fence {
            let close_ok = (fence_ch == b'`' && trimmed.starts_with("```"))
                || (fence_ch == b'~' && trimmed.starts_with("~~~"));
            if close_ok {
                in_fence = None;
            }
        } else if trimmed.starts_with("```") {
            in_fence = Some(b'`');
        } else if trimmed.starts_with("~~~") {
            in_fence = Some(b'~');
        } else if classify_caller_result_wire(rest) == CallerResultClass::Match {
            return Some(offset);
        }
        offset = offset.saturating_add(line_len);
    }
    None
}

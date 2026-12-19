//! Wire-level `[Caller tool result]` hallucination detection and streaming preview hold.

#![forbid(unsafe_code)]

const MARKER: &str = "[Caller tool result]";
const JSON_KEY: &str = "{\"tool_call_id\"";

/// Byte length of the `[Caller tool result]` marker.
pub const CALLER_RESULT_MARKER_BYTES: usize = MARKER.len();

/// Returns `true` if `text` contains `[Caller tool result]` at or after `from_byte`,
/// walking back to a UTF-8 character boundary when needed.
#[must_use]
pub fn contains_caller_result_marker_from(text: &str, from_byte: usize) -> bool {
    let mut i = from_byte.min(text.len());
    while i > 0 && !text.is_char_boundary(i) {
        i -= 1;
    }
    text.get(i..).is_some_and(|s| s.contains(MARKER))
}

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

fn parse_fence_open(trimmed: &str) -> Option<(u8, usize)> {
    let &first = trimmed.as_bytes().first()?;
    if first != b'`' && first != b'~' {
        return None;
    }
    let after_run = trimmed.trim_start_matches(char::from(first));
    let run = trimmed.len().saturating_sub(after_run.len());
    if run < 3 || (first == b'`' && after_run.contains('`')) {
        return None;
    }
    Some((first, run))
}

fn is_fence_close(trimmed: &str, fence_ch: u8, fence_len: usize) -> bool {
    let after_run = trimmed.trim_start_matches(char::from(fence_ch));
    let run = trimmed.len().saturating_sub(after_run.len());
    run >= fence_len && after_run.is_empty()
}

fn advance_fence(in_fence: &mut Option<(u8, usize)>, line: &str) -> bool {
    let trimmed = line.trim();
    if let Some((fence_ch, fence_len)) = *in_fence {
        if is_fence_close(trimmed, fence_ch, fence_len) {
            *in_fence = None;
        }
        true
    } else if let Some(opened) = parse_fence_open(trimmed) {
        *in_fence = Some(opened);
        true
    } else {
        false
    }
}

/// Returns the safe streaming preview byte cut (`<= s.len()`), holding back any non-fenced line
/// that classifies as `Pending` or `Match` so partial or complete `[Caller tool result]` markers
/// never leak.
#[must_use]
pub fn caller_result_preview_cut(s: &str) -> usize {
    caller_result_preview_cut_from(s, 0)
}

/// Returns `true` when `tail` (starting at `from`) cannot contain any `Pending` or `Match`
/// `[Caller tool result]` wire marker regardless of code-fence state.
fn tail_cannot_match_caller_result(tail: &str) -> bool {
    if tail.contains('[') {
        return false;
    }
    let last_line = tail.rsplit_once('\n').map_or(tail, |(_, line)| line);
    !matches!(last_line, " " | "  " | "   ")
}

/// Incremental `O(n)` streaming scanner for [`caller_result_preview_cut_from`] that preserves
/// `CommonMark` code-fence state across cumulative ROBIN frames instead of rescanning from byte 0.
#[derive(Debug, Default, Clone)]
pub struct CallerResultPreviewScanner {
    scanned_line_end: usize,
    in_fence: Option<(u8, usize)>,
}

impl CallerResultPreviewScanner {
    pub fn reset(&mut self) {
        self.scanned_line_end = 0;
        self.in_fence = None;
    }

    #[must_use]
    pub fn preview_cut(&mut self, text: &str, from: usize) -> usize {
        let from = from.min(text.len());
        if !text.is_char_boundary(from) || from == text.len() {
            return from;
        }
        if text.len() < self.scanned_line_end || from < self.scanned_line_end {
            self.reset();
        }
        let mut offset = self.scanned_line_end;
        let mut fence = self.in_fence;
        while offset < text.len() {
            let rest = text.get(offset..).unwrap_or("");
            let has_nl = rest.find('\n');
            let line_len = has_nl.map_or(rest.len(), |i| i + 1);
            let line = rest.get(..line_len).unwrap_or("");
            let prev_fence = fence;
            let in_or_toggle_fence = advance_fence(&mut fence, line);
            if !in_or_toggle_fence
                && offset >= from
                && matches!(
                    classify_caller_result_wire(rest),
                    CallerResultClass::Pending | CallerResultClass::Match
                )
            {
                // Persist fence state strictly up to the last complete line before `offset`.
                self.scanned_line_end = offset;
                self.in_fence = prev_fence;
                return offset;
            }
            if has_nl.is_some() {
                offset = offset.saturating_add(line_len);
                self.scanned_line_end = offset;
                self.in_fence = fence;
            } else {
                break;
            }
        }
        text.len()
    }
}

/// Returns the safe streaming preview byte cut (`from..=text.len()`), preserving code-fence state
/// opened before `from` and holding back any non-fenced line at or after `from` that classifies
/// as `Pending` or `Match`.
#[must_use]
pub fn caller_result_preview_cut_from(text: &str, from: usize) -> usize {
    let from = from.min(text.len());
    if !text.is_char_boundary(from) || from == text.len() {
        return from;
    }
    if tail_cannot_match_caller_result(text.get(from..).unwrap_or("")) {
        return text.len();
    }
    let mut in_fence: Option<(u8, usize)> = None;
    let mut offset = 0usize;
    while offset < text.len() {
        let rest = text.get(offset..).unwrap_or("");
        let line_len = rest.find('\n').map_or(rest.len(), |i| i + 1);
        let line = rest.get(..line_len).unwrap_or("");
        if !advance_fence(&mut in_fence, line)
            && offset >= from
            && matches!(
                classify_caller_result_wire(rest),
                CallerResultClass::Pending | CallerResultClass::Match
            )
        {
            return offset;
        }
        offset = offset.saturating_add(line_len);
    }
    text.len()
}

/// Scans `s` line-by-line (skipping `CommonMark` backtick/tilde fenced code blocks) and returns the
/// byte offset of the first line matching `CallerResultClass::Match`.
#[must_use]
pub fn find_caller_result_match_offset(s: &str) -> Option<usize> {
    let mut in_fence: Option<(u8, usize)> = None;
    let mut offset = 0usize;
    while offset < s.len() {
        let rest = s.get(offset..).unwrap_or("");
        let line_len = rest.find('\n').map_or(rest.len(), |i| i + 1);
        let line = rest.get(..line_len).unwrap_or("");
        if !advance_fence(&mut in_fence, line)
            && classify_caller_result_wire(rest) == CallerResultClass::Match
        {
            return Some(offset);
        }
        offset = offset.saturating_add(line_len);
    }
    None
}

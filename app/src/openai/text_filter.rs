//! Bounded zero-backtracking grounding span marker stripper,
//! unfinished trailing URL preview hold, and incremental `O(n)`
//! [`StreamingTextFilter`].

const MAX_SPAN_ID_DIGITS: usize = 6;

const URL_PREVIEW_TRIGGERS: [&[u8]; 6] = [
    b"http://",
    b"https://",
    b"www.",
    b"[http://",
    b"[https://",
    b"[www.",
];

/// Outcome of matching `[span_<1..=6 digits>](start_span|end_span)` at a byte offset.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SpanMatch {
    None,
    Partial,
    Full(usize),
}

/// Outcome of matching an unfinished URL preview trigger at a byte offset.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UrlTrigger {
    None,
    Partial,
    Full,
}

/// Result of stripping upstream `[span_N](start_span|end_span)` grounding markers from prose.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StrippedSpans {
    pub text: String,
    /// UTF-16 code-unit `[start, end)` ranges removed from the original input.
    pub stripped_utf16_ranges: Vec<(usize, usize)>,
}

/// Bounded ASCII matcher for `[span_<1..=6 digits>](start_span)` and `[span_<1..=6 digits>](end_span)`.
/// Max 25 bytes full (`[span_123456](start_span)`), max 24 bytes partial prefix. Zero regex/backtracking.
#[must_use]
pub fn match_grounding_span_marker(bytes: &[u8], start: usize) -> SpanMatch {
    const PREFIX: &[u8] = b"[span_";
    let Some(slice) = bytes.get(start..) else {
        return SpanMatch::None;
    };
    if slice.is_empty() {
        return SpanMatch::None;
    }
    if slice.len() < PREFIX.len() {
        return if PREFIX.starts_with(slice) {
            SpanMatch::Partial
        } else {
            SpanMatch::None
        };
    }
    if !slice.starts_with(PREFIX) {
        return SpanMatch::None;
    }
    let mut pos = PREFIX.len();
    let mut digits = 0usize;
    while let Some(&b) = slice.get(pos) {
        if b.is_ascii_digit() {
            digits += 1;
            if digits > MAX_SPAN_ID_DIGITS {
                return SpanMatch::None;
            }
            pos += 1;
        } else {
            break;
        }
    }
    if pos == slice.len() {
        return SpanMatch::Partial;
    }
    if digits == 0 {
        return SpanMatch::None;
    }
    let tail = slice.get(pos..).unwrap_or(&[]);
    for suffix in [b"](start_span)".as_slice(), b"](end_span)".as_slice()] {
        if tail.starts_with(suffix) {
            return SpanMatch::Full(pos + suffix.len());
        }
        if tail.len() < suffix.len() && suffix.starts_with(tail) {
            return SpanMatch::Partial;
        }
    }
    SpanMatch::None
}

/// Zero-allocation O(1) case-insensitive matcher for unfinished trailing URL preview triggers
/// (`http://`, `https://`, `www.`, `[http://`, `[https://`, `[www.`) with ASCII alnum word-boundary guard.
#[must_use]
pub fn match_url_preview_trigger(bytes: &[u8], start: usize) -> UrlTrigger {
    if start > 0 && bytes.get(start - 1).is_some_and(u8::is_ascii_alphanumeric) {
        return UrlTrigger::None;
    }
    let Some(slice) = bytes.get(start..) else {
        return UrlTrigger::None;
    };
    if slice.is_empty() {
        return UrlTrigger::None;
    }
    let mut saw_partial = false;
    for trigger in URL_PREVIEW_TRIGGERS {
        let cmp_len = slice.len().min(trigger.len());
        let matches_prefix = slice
            .get(..cmp_len)
            .zip(trigger.get(..cmp_len))
            .is_some_and(|(a, b)| a.eq_ignore_ascii_case(b));
        if !matches_prefix {
            continue;
        }
        if slice.len() >= trigger.len() {
            return UrlTrigger::Full;
        }
        saw_partial = true;
    }
    if saw_partial {
        UrlTrigger::Partial
    } else {
        UrlTrigger::None
    }
}

/// `CommonMark` fenced code blocks permit only `0..=3` leading ASCII spaces (never `\t` or 4+ spaces).
fn strip_up_to_3_spaces(line: &str) -> Option<&str> {
    let spaces = line.bytes().take_while(|&b| b == b' ').count();
    (spaces <= 3).then(|| line.get(spaces..)).flatten()
}

fn parse_fence_open(line: &str) -> Option<(u8, usize)> {
    let trimmed = strip_up_to_3_spaces(line)?;
    let bytes = trimmed.as_bytes();
    let &first = bytes.first()?;
    if first != b'`' && first != b'~' {
        return None;
    }
    let run = bytes.iter().take_while(|&&b| b == first).count();
    if run < 3 {
        return None;
    }
    // CommonMark: backtick fence info string cannot contain backticks.
    if first == b'`' && bytes.get(run..).is_some_and(|rest| rest.contains(&b'`')) {
        return None;
    }
    Some((first, run))
}

fn is_fence_close(line: &str, fence_byte: u8, open_len: usize) -> bool {
    let Some(trimmed) = strip_up_to_3_spaces(line) else {
        return false;
    };
    let bytes = trimmed.as_bytes();
    let run = bytes.iter().take_while(|&&b| b == fence_byte).count();
    if run < open_len {
        return false;
    }
    bytes.get(run..).is_none_or(|rest| {
        rest.iter()
            .all(|b| matches!(b, b' ' | b'\t' | b'\r' | b'\n'))
    })
}

fn may_become_fence_line(line: &str) -> bool {
    let Some(trimmed) = strip_up_to_3_spaces(line) else {
        return false;
    };
    if trimmed.is_empty() {
        return true;
    }
    let bytes = trimmed.as_bytes();
    let first = bytes.first().copied().unwrap_or(0);
    if first != b'`' && first != b'~' {
        return false;
    }
    let run = bytes.iter().take_while(|&&b| b == first).count();
    run == bytes.len() || run >= 3
}

fn has_block_prefix(line: &str) -> bool {
    let bytes = line.as_bytes();
    if bytes.starts_with(b"    ") || bytes.first() == Some(&b'\t') {
        return true;
    }
    let Some(rest) = strip_up_to_3_spaces(line) else {
        return false;
    };
    let rb = rest.as_bytes();
    if rb.first() == Some(&b'>') {
        return true;
    }
    if matches!(rb.first(), Some(b'-' | b'+' | b'*')) && matches!(rb.get(1), Some(b' ' | b'\t')) {
        return true;
    }
    let digits = rb.iter().take_while(|b| b.is_ascii_digit()).count();
    digits > 0
        && matches!(rb.get(digits), Some(b'.' | b')'))
        && matches!(rb.get(digits + 1), Some(b' ' | b'\t'))
}

fn may_become_block_prefix(line: &str) -> bool {
    let Some(rest) = strip_up_to_3_spaces(line) else {
        return false;
    };
    let rb = rest.as_bytes();
    if rb.is_empty() {
        return true;
    }
    if rb.len() == 1 && matches!(rb.first(), Some(b'-' | b'+' | b'*')) {
        return true;
    }
    let digits = rb.iter().take_while(|b| b.is_ascii_digit()).count();
    digits > 0
        && (digits == rb.len()
            || (digits + 1 == rb.len() && matches!(rb.get(digits), Some(b'.' | b')'))))
}

fn has_matching_backtick_run(bytes: &[u8], start: usize, wanted: usize) -> bool {
    let mut j = start;
    while j < bytes.len() {
        if bytes.get(j) != Some(&b'`') {
            j += 1;
            continue;
        }
        let mut run_end = j;
        while bytes.get(run_end) == Some(&b'`') {
            run_end += 1;
        }
        if run_end - j == wanted {
            return true;
        }
        j = run_end;
    }
    false
}

/// Scans one complete or final line, updating persistent `ticks` across non-blank lines.
/// Block-prefixed lines (4+ spaces, tab, blockquote, list item) reset `ticks` and never
/// persist unclosed inline backticks across lines.
fn scan_inline_strip(
    line: &str,
    ticks: &mut usize,
    strip_spans: bool,
    out: &mut String,
    mut ranges: Option<&mut Vec<(usize, usize)>>,
    utf16_pos: &mut usize,
) {
    let persist_ticks = if has_block_prefix(line) {
        *ticks = 0;
        false
    } else {
        if line.trim().is_empty() {
            *ticks = 0;
            out.push_str(line);
            *utf16_pos += line.encode_utf16().count();
            return;
        }
        true
    };
    let bytes = line.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes.get(i).copied().unwrap_or(0);
        // Backslash escape outside inline code preserves escaped char; when escaping a backtick,
        // consume all consecutive backticks so escape parity stays aligned.
        if b == b'\\' && *ticks == 0 {
            let next_start = i + 1;
            if bytes.get(next_start) == Some(&b'`') {
                let mut end = next_start + 1;
                while bytes.get(end) == Some(&b'`') {
                    end += 1;
                }
                if let Some(seg) = line.get(i..end) {
                    out.push_str(seg);
                    *utf16_pos += seg.len();
                }
                i = end;
                continue;
            }
            if let Some(ch) = line.get(next_start..).and_then(|s| s.chars().next()) {
                let end = next_start + ch.len_utf8();
                if let Some(seg) = line.get(i..end) {
                    out.push_str(seg);
                    *utf16_pos += seg.encode_utf16().count();
                }
                i = end;
                continue;
            }
        }
        if b == b'`' {
            let run = bytes
                .get(i..)
                .map_or(1, |s| s.iter().take_while(|&&x| x == b'`').count());
            if let Some(seg) = line.get(i..i + run) {
                out.push_str(seg);
                *utf16_pos += run;
            }
            if *ticks == 0 {
                if persist_ticks || has_matching_backtick_run(bytes, i + run, run) {
                    *ticks = run;
                }
            } else if *ticks == run {
                *ticks = 0;
            }
            i += run;
            continue;
        }
        if strip_spans
            && *ticks == 0
            && b == b'['
            && let SpanMatch::Full(len) = match_grounding_span_marker(bytes, i)
        {
            let start_u16 = *utf16_pos;
            let end_u16 = start_u16.saturating_add(len);
            if let Some(r) = ranges.as_deref_mut() {
                r.push((start_u16, end_u16));
            }
            *utf16_pos = end_u16;
            i += len;
            continue;
        }
        if let Some(ch) = line.get(i..).and_then(|s| s.chars().next()) {
            out.push(ch);
            *utf16_pos += ch.len_utf16();
            i += ch.len_utf8();
        } else {
            break;
        }
    }
    if !persist_ticks {
        *ticks = 0;
    }
}

/// Strips upstream `[span_N](start_span|end_span)` grounding markers from prose while preserving:
/// - `CommonMark` fenced code blocks (`` ``` `` and `~~~`, `0..=3` leading ASCII spaces)
/// - Inline code spans across non-blank lines (resetting on blank lines)
/// - Backslash escapes (`\[span_1](start_span)` preserved; `` \` `` consumes consecutive backticks)
/// - Ordinary Markdown links
///
/// Records exact UTF-16 code-unit `[start, end)` ranges of stripped markers for citation remapping.
#[must_use]
pub fn strip_grounding_span_markers(source: &str) -> StrippedSpans {
    let mut out = String::with_capacity(source.len());
    let mut ranges: Vec<(usize, usize)> = Vec::new();
    let mut open_fence: Option<(u8, usize)> = None;
    let mut inline_ticks = 0usize;
    let mut utf16_pos = 0usize;

    for line in source.split_inclusive('\n') {
        if let Some((fbyte, flen)) = open_fence {
            out.push_str(line);
            utf16_pos += line.encode_utf16().count();
            if is_fence_close(line, fbyte, flen) {
                open_fence = None;
            }
            continue;
        }
        if let Some(opened) = parse_fence_open(line) {
            open_fence = Some(opened);
            inline_ticks = 0;
            out.push_str(line);
            utf16_pos += line.encode_utf16().count();
            continue;
        }
        scan_inline_strip(
            line,
            &mut inline_ticks,
            true,
            &mut out,
            Some(&mut ranges),
            &mut utf16_pos,
        );
    }

    StrippedSpans {
        text: out,
        stripped_utf16_ranges: ranges,
    }
}

/// Returned by [`StreamingTextFilter::advance`] when upstream rewrote already-emitted bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NonMonotonicRewrite;

/// Incremental `O(n)` streaming prose filter combining unfinished URL hold,
/// grounding-span stripping, `CommonMark` `0..=3`-space fences, multi-line inline
/// backticks, and escaped-backtick parity without ever rescanning committed prefixes.
#[derive(Debug, Clone)]
pub struct StreamingTextFilter {
    strip_grounding_spans: bool,
    open_fence: Option<(u8, usize)>,
    inline_ticks: usize,
    committed_raw_len: usize,
    p_raw_idx: usize,
    p_emitted_raw_idx: usize,
    p_ticks: usize,
    p_esc_ticks: bool,
    p_hold_out: Option<usize>,
    p_hold_raw: Option<usize>,
    p_tick_hold_out: Option<usize>,
    p_tick_hold_raw: Option<usize>,
    p_clean: String,
    p_emitted_len: usize,
    p_held_raw_tail: String,
}

impl StreamingTextFilter {
    #[must_use]
    pub fn new(strip_grounding_spans: bool) -> Self {
        Self {
            strip_grounding_spans,
            open_fence: None,
            inline_ticks: 0,
            committed_raw_len: 0,
            p_raw_idx: 0,
            p_emitted_raw_idx: 0,
            p_ticks: 0,
            p_esc_ticks: false,
            p_hold_out: None,
            p_hold_raw: None,
            p_tick_hold_out: None,
            p_tick_hold_raw: None,
            p_clean: String::new(),
            p_emitted_len: 0,
            p_held_raw_tail: String::new(),
        }
    }

    /// Raw byte offset up to which clean output has already been emitted (monotonic).
    #[must_use]
    pub fn emitted_raw_end(&self) -> usize {
        self.committed_raw_len
            .saturating_add(self.p_emitted_raw_idx)
    }

    fn reset_pending(&mut self) {
        self.p_raw_idx = 0;
        self.p_emitted_raw_idx = 0;
        self.p_ticks = self.inline_ticks;
        self.p_esc_ticks = false;
        self.p_hold_out = None;
        self.p_hold_raw = None;
        self.p_tick_hold_out = None;
        self.p_tick_hold_raw = None;
        self.p_clean.clear();
        self.p_emitted_len = 0;
        self.p_held_raw_tail.clear();
    }

    fn process_complete_line(&mut self, line: &str, out: &mut String) {
        if let Some((fbyte, flen)) = self.open_fence {
            out.push_str(line);
            if is_fence_close(line, fbyte, flen) {
                self.open_fence = None;
            }
            return;
        }
        if let Some(opened) = parse_fence_open(line) {
            self.open_fence = Some(opened);
            self.inline_ticks = 0;
            out.push_str(line);
            return;
        }
        let mut dummy_u16 = 0usize;
        scan_inline_strip(
            line,
            &mut self.inline_ticks,
            self.strip_grounding_spans,
            out,
            None,
            &mut dummy_u16,
        );
    }

    /// Advances the filter over `safe_raw_prefix` (which must extend the previously emitted raw
    /// prefix) in amortized `O(delta)` time, returning newly safe clean text to emit.
    /// Returns `Err(NonMonotonicRewrite)` only if upstream rewrote already-emitted bytes.
    pub fn advance(&mut self, safe_raw_prefix: &str) -> Result<String, NonMonotonicRewrite> {
        if safe_raw_prefix.len() < self.committed_raw_len
            || !safe_raw_prefix.is_char_boundary(self.committed_raw_len)
        {
            return Err(NonMonotonicRewrite);
        }
        let Some(uncommitted) = safe_raw_prefix.get(self.committed_raw_len..) else {
            return Err(NonMonotonicRewrite);
        };
        if uncommitted.is_empty() {
            return Ok(String::new());
        }

        let mut delta = String::new();
        let mut rem = uncommitted;

        // 1. Finalize any complete lines ending in '\n' (each line scanned once).
        while let Some(nl) = rem.find('\n') {
            let line_end = nl + 1;
            let Some(line) = rem.get(..line_end) else {
                break;
            };
            let mut full_line = String::with_capacity(line.len());
            self.process_complete_line(line, &mut full_line);
            if self.p_emitted_len > 0 {
                let emitted_prefix = self.p_clean.get(..self.p_emitted_len).unwrap_or("");
                let Some(rest_clean) = full_line.strip_prefix(emitted_prefix) else {
                    return Err(NonMonotonicRewrite);
                };
                delta.push_str(rest_clean);
            } else {
                delta.push_str(&full_line);
            }
            self.committed_raw_len += line_end;
            self.reset_pending();
            rem = rem.get(line_end..).unwrap_or("");
        }

        if rem.is_empty() {
            return Ok(delta);
        }

        // 2. Incrementally scan only new bytes on the trailing incomplete line.
        if self.p_hold_out.is_some() {
            return Ok(delta);
        }
        // If a prior unclosed-backtick hold buffered unemitted raw bytes that upstream later
        // rewrote before closing the backtick, rewind cleanly to the emitted boundary.
        if !self.p_held_raw_tail.is_empty()
            && !rem
                .get(self.p_emitted_raw_idx..)
                .is_some_and(|tail| tail.starts_with(self.p_held_raw_tail.as_str()))
        {
            self.p_clean.truncate(self.p_emitted_len);
            self.p_raw_idx = self.p_emitted_raw_idx;
            self.p_tick_hold_out = None;
            self.p_tick_hold_raw = None;
            self.p_held_raw_tail.clear();
            self.p_esc_ticks = false;
            self.p_ticks = self.recompute_ticks_prefix(rem.get(..self.p_raw_idx).unwrap_or(""));
        }

        if self.open_fence.is_some() {
            if let Some(new_slice) = rem.get(self.p_raw_idx..) {
                self.p_clean.push_str(new_slice);
                self.p_raw_idx = rem.len();
            }
        } else if self.p_raw_idx == 0
            && (may_become_fence_line(rem)
                || (self.inline_ticks > 0 && may_become_block_prefix(rem)))
        {
            // Hold potential `0..=3`-space fence opening/closing line or block prefix until clarified.
            return Ok(delta);
        } else {
            if self.p_raw_idx == 0 && has_block_prefix(rem) {
                self.p_ticks = 0;
            }
            self.scan_pending_tail(rem);
        }

        let (safe_clean_end, safe_raw_end) = match (self.p_hold_out, self.p_tick_hold_out) {
            (Some(h), Some(th)) if th <= h => (th, self.p_tick_hold_raw.unwrap_or(self.p_raw_idx)),
            (Some(h), _) => (h, self.p_hold_raw.unwrap_or(self.p_raw_idx)),
            (None, Some(th)) => (th, self.p_tick_hold_raw.unwrap_or(self.p_raw_idx)),
            (None, None) => (self.p_clean.len(), self.p_raw_idx),
        };
        if safe_clean_end > self.p_emitted_len
            && let Some(new_clean) = self.p_clean.get(self.p_emitted_len..safe_clean_end)
        {
            delta.push_str(new_clean);
            self.p_emitted_len = safe_clean_end;
            self.p_emitted_raw_idx = safe_raw_end;
        }
        self.p_held_raw_tail.clear();
        if self.p_raw_idx > self.p_emitted_raw_idx
            && let Some(held) = rem.get(self.p_emitted_raw_idx..self.p_raw_idx)
        {
            self.p_held_raw_tail.push_str(held);
        }
        Ok(delta)
    }

    fn recompute_ticks_prefix(&self, prefix: &str) -> usize {
        let mut t = self.inline_ticks;
        let mut dummy_out = String::new();
        let mut dummy_u16 = 0usize;
        scan_inline_strip(prefix, &mut t, false, &mut dummy_out, None, &mut dummy_u16);
        t
    }

    fn scan_pending_tail(&mut self, rem: &str) {
        let bytes = rem.as_bytes();
        let mut i = self.p_raw_idx;
        if self.p_esc_ticks {
            let start = i;
            while bytes.get(i) == Some(&b'`') {
                i += 1;
            }
            if i > start
                && let Some(seg) = rem.get(start..i)
            {
                self.p_clean.push_str(seg);
            }
            self.p_raw_idx = i;
            if i == bytes.len() {
                return;
            }
            self.p_esc_ticks = false;
        }

        while i < bytes.len() {
            let b = bytes.get(i).copied().unwrap_or(0);
            if b == b'\\' && self.p_ticks == 0 {
                let next_start = i + 1;
                if next_start >= bytes.len() {
                    // Trailing lone backslash may escape a forthcoming `[span_` or backtick.
                    break;
                }
                if bytes.get(next_start) == Some(&b'`') {
                    let mut end = next_start + 1;
                    while bytes.get(end) == Some(&b'`') {
                        end += 1;
                    }
                    if let Some(seg) = rem.get(i..end) {
                        self.p_clean.push_str(seg);
                    }
                    i = end;
                    self.p_raw_idx = i;
                    if i == bytes.len() {
                        self.p_esc_ticks = true;
                        break;
                    }
                    continue;
                }
                if let Some(ch) = rem.get(next_start..).and_then(|s| s.chars().next()) {
                    let end = next_start + ch.len_utf8();
                    if let Some(seg) = rem.get(i..end) {
                        self.p_clean.push_str(seg);
                    }
                    i = end;
                    self.p_raw_idx = i;
                    continue;
                }
            }
            if b == b'`' {
                let mut end = i;
                while bytes.get(end) == Some(&b'`') {
                    end += 1;
                }
                if end == bytes.len() {
                    // Hold incomplete trailing backtick run until next byte confirms run length.
                    break;
                }
                let run = end - i;
                if let Some(seg) = rem.get(i..end) {
                    self.p_clean.push_str(seg);
                }
                if self.p_ticks == 0 {
                    self.p_ticks = run;
                } else if self.p_ticks == run {
                    self.p_ticks = 0;
                    self.p_tick_hold_out = None;
                    self.p_tick_hold_raw = None;
                }
                i = end;
                self.p_raw_idx = i;
                continue;
            }
            if self.p_ticks == 0 {
                if self.strip_grounding_spans && b == b'[' {
                    match match_grounding_span_marker(bytes, i) {
                        SpanMatch::Full(len) => {
                            i += len;
                            self.p_raw_idx = i;
                            continue;
                        }
                        SpanMatch::Partial => break,
                        SpanMatch::None => {}
                    }
                }
                match match_url_preview_trigger(bytes, i) {
                    UrlTrigger::Full => {
                        self.p_hold_out = Some(self.p_clean.len());
                        self.p_hold_raw = Some(i);
                        self.p_raw_idx = i;
                        break;
                    }
                    UrlTrigger::Partial => break,
                    UrlTrigger::None => {}
                }
            } else {
                if self.strip_grounding_spans && b == b'[' {
                    match match_grounding_span_marker(bytes, i) {
                        SpanMatch::Partial => break,
                        SpanMatch::Full(len) => {
                            if self.p_tick_hold_out.is_none() {
                                self.p_tick_hold_out = Some(self.p_clean.len());
                                self.p_tick_hold_raw = Some(i);
                            }
                            if let Some(seg) = rem.get(i..i + len) {
                                self.p_clean.push_str(seg);
                            }
                            i += len;
                            self.p_raw_idx = i;
                            continue;
                        }
                        SpanMatch::None => {}
                    }
                }
                match match_url_preview_trigger(bytes, i) {
                    UrlTrigger::Full => {
                        if self.p_tick_hold_out.is_none() {
                            self.p_tick_hold_out = Some(self.p_clean.len());
                            self.p_tick_hold_raw = Some(i);
                        }
                    }
                    UrlTrigger::Partial => break,
                    UrlTrigger::None => {}
                }
            }
            if let Some(ch) = rem.get(i..).and_then(|s| s.chars().next()) {
                self.p_clean.push(ch);
                i += ch.len_utf8();
                self.p_raw_idx = i;
            } else {
                break;
            }
        }
    }
}

/// Computes a safe UTF-8 byte end offset `<= text.len()` (and `>= already_emitted`) for live
/// streaming emission so unfinished trailing URLs and partial `[span_N](...)` grounding
/// markers are conservatively held until newline, closing backtick, or clean EOF.
#[must_use]
pub fn safe_streaming_trigger_end(
    text: &str,
    already_emitted: usize,
    strip_grounding_spans: bool,
) -> usize {
    if !text.is_char_boundary(already_emitted) || already_emitted >= text.len() {
        return already_emitted;
    }
    let mut open_fence: Option<(u8, usize)> = None;
    let mut inline_ticks = 0usize;
    let mut last_line_start = 0usize;
    let mut dummy_out = String::new();
    let mut dummy_u16 = 0usize;
    for line in text.split_inclusive('\n') {
        if !line.ends_with('\n') {
            break;
        }
        if let Some((fbyte, flen)) = open_fence {
            if is_fence_close(line, fbyte, flen) {
                open_fence = None;
            }
        } else if let Some(opened) = parse_fence_open(line) {
            open_fence = Some(opened);
            inline_ticks = 0;
        } else {
            dummy_out.clear();
            scan_inline_strip(
                line,
                &mut inline_ticks,
                false,
                &mut dummy_out,
                None,
                &mut dummy_u16,
            );
        }
        last_line_start += line.len();
    }
    if open_fence.is_some() || last_line_start >= text.len() {
        return text.len();
    }
    let last_line = text.get(last_line_start..).unwrap_or("");
    if parse_fence_open(last_line).is_some() {
        return text.len();
    }

    let bytes = last_line.as_bytes();
    let mut i = 0usize;
    let mut ticks = inline_ticks;
    let mut tick_hold_at: Option<usize> = None;

    while i < bytes.len() {
        let b = bytes.get(i).copied().unwrap_or(0);
        if b == b'\\' && ticks == 0 {
            let next_start = i + 1;
            if next_start >= bytes.len() {
                return (last_line_start + i).max(already_emitted);
            }
            if bytes.get(next_start) == Some(&b'`') {
                let mut end = next_start + 1;
                while bytes.get(end) == Some(&b'`') {
                    end += 1;
                }
                i = end;
                continue;
            }
            if let Some(ch) = last_line.get(next_start..).and_then(|s| s.chars().next()) {
                i = next_start + ch.len_utf8();
                continue;
            }
        }
        if b == b'`' {
            let run = bytes
                .get(i..)
                .map_or(1, |s| s.iter().take_while(|&&x| x == b'`').count());
            if ticks == 0 {
                ticks = run;
                tick_hold_at = None;
            } else if ticks == run {
                ticks = 0;
                tick_hold_at = None;
            }
            i += run;
            continue;
        }
        if ticks == 0 {
            if strip_grounding_spans && b == b'[' {
                match match_grounding_span_marker(bytes, i) {
                    SpanMatch::Partial => return (last_line_start + i).max(already_emitted),
                    SpanMatch::Full(len) => {
                        i += len;
                        continue;
                    }
                    SpanMatch::None => {}
                }
            }
            if matches!(
                match_url_preview_trigger(bytes, i),
                UrlTrigger::Full | UrlTrigger::Partial
            ) {
                return (last_line_start + i).max(already_emitted);
            }
        } else {
            if strip_grounding_spans
                && b == b'['
                && match_grounding_span_marker(bytes, i) != SpanMatch::None
                && tick_hold_at.is_none()
            {
                tick_hold_at = Some(last_line_start + i);
            }
            match match_url_preview_trigger(bytes, i) {
                UrlTrigger::Full => {
                    if tick_hold_at.is_none() {
                        tick_hold_at = Some(last_line_start + i);
                    }
                }
                UrlTrigger::Partial => {
                    return tick_hold_at
                        .unwrap_or(last_line_start + i)
                        .max(already_emitted);
                }
                UrlTrigger::None => {}
            }
        }
        if let Some(ch) = last_line.get(i..).and_then(|s| s.chars().next()) {
            i += ch.len_utf8();
        } else {
            break;
        }
    }

    if let Some(hold) = tick_hold_at {
        return hold.max(already_emitted);
    }
    text.len()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strips_grounding_spans_in_prose_only_and_preserves_code_and_escapes() {
        let raw = "Hello [span_1](start_span)world[span_1](end_span) `keep [span_2](start_span)` \\[span_3](start_span) [ok](https://example.com)\n```\n[span_4](start_span)\n```\n";
        let stripped = strip_grounding_span_markers(raw);
        assert_eq!(
            stripped.text,
            "Hello world `keep [span_2](start_span)` \\[span_3](start_span) [ok](https://example.com)\n```\n[span_4](start_span)\n```\n"
        );
        assert_eq!(stripped.stripped_utf16_ranges.len(), 2);

        // Multi-line backticks persist across non-blank lines, reset on blank line;
        // escaped backtick run consumes all backticks; 4-space indent is not a fence.
        let ml = "A `code\n[span_1](start_span)` B \\``[span_2](start_span)\n\n`open\n\n    ```\n[span_3](start_span)\n";
        let ml_out = strip_grounding_span_markers(ml);
        assert!(ml_out.text.contains("[span_1](start_span)"));
        assert!(!ml_out.text.contains("[span_2](start_span)"));
        assert!(!ml_out.text.contains("[span_3](start_span)"));
    }

    #[test]
    fn holds_unfinished_trailing_urls_and_partial_grounding_spans() {
        let s1 = "See https://example.com/path";
        assert_eq!(safe_streaming_trigger_end(s1, 0, true), "See ".len());

        let s2 = "See https://example.com/path\nNext line";
        assert_eq!(safe_streaming_trigger_end(s2, 0, true), s2.len());

        let s3 = "Wordboundary foohttps://ok";
        assert_eq!(safe_streaming_trigger_end(s3, 0, true), s3.len());

        let s4 = "Inline `https://example.com` closed";
        assert_eq!(safe_streaming_trigger_end(s4, 0, true), s4.len());

        let s5 = "Inline `https://unclosed";
        assert_eq!(safe_streaming_trigger_end(s5, 0, true), "Inline `".len());

        let s6 = "Text [span_12](start_";
        assert_eq!(safe_streaming_trigger_end(s6, 0, true), "Text ".len());
        assert_eq!(safe_streaming_trigger_end(s6, 0, false), s6.len());

        let mut filt = StreamingTextFilter::new(true);
        assert_eq!(filt.advance("Visit https://example.com").unwrap(), "Visit ");
        assert_eq!(filt.emitted_raw_end(), "Visit ".len());
        assert_eq!(
            filt.advance("Visit [https://example.com](https://example.com)\nHi [span_1](start_span)there[span_1](end_span)!").unwrap(),
            "[https://example.com](https://example.com)\nHi there!"
        );
    }
}

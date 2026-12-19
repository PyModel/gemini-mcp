//! Pre-send tool reminders, open-envelope detection, deterministic safe canonicalization
//! inside verified per-turn nonce tags, and structured corrective retry prompts.

use serde_json::{Map, Value};

use crate::gateway::error::GatewayFault;
use crate::gateway::output_verify::MAX_TOOL_CALLS_PER_TURN;
use crate::openai::contract::ToolChoice;
use crate::openai::tool_nonce::tool_nonce_tags;
use crate::openai::tool_protocol::parse_bounded_json;

const MAX_REPAIR_BYTES: usize = 256 * 1024;
const MAX_JSON_DEPTH: usize = 16;
const CALLER_RESULT_MARKER: &str = "[Caller tool result]";

/// Returns `true` when `fault` is a recoverable prompt-tool formatting, schema, or choice fault.
#[must_use]
pub fn is_recoverable_tool_fault(fault: &GatewayFault) -> bool {
    matches!(
        fault.code.as_str(),
        "MALFORMED_TOOL_CALL"
            | "UNDECLARED_TOOL_CALL"
            | "TOOL_ARGUMENT_SCHEMA_MISMATCH"
            | "TOOL_CHOICE_VIOLATION"
    )
}

/// Builds a concise tail reminder appended near the end of long prompts so recency attention
/// retains the exact per-turn nonce tags and strict JSON rules before token 1 of generation.
#[must_use]
pub fn build_tool_tail_anchor(
    nonce: &str,
    tool_choice: &ToolChoice,
    parallel_tool_calls: bool,
) -> String {
    let (open_tag, close_tag) = tool_nonce_tags(nonce);
    let choice_note = match tool_choice {
        ToolChoice::Required => " Mandatory: call at least one declared tool.",
        ToolChoice::Function(name) => {
            return format!(
                "[Tool Protocol Reminder: invoke ONLY tool \"{name}\" as {open_tag}{{\"name\":\"{name}\",\"arguments\":{{...}}}}{close_tag} with strict JSON object arguments (no markdown fences, no raw newlines in strings); stop immediately after tool tags.]"
            );
        }
        ToolChoice::Allowed { names, required } => {
            let joined = names.join(", ");
            if *required {
                return format!(
                    "[Tool Protocol Reminder: MANDATORY — invoke at least one tool from ONLY [{joined}] as {open_tag}{{\"name\":\"<tool>\",\"arguments\":{{...}}}}{close_tag} with strict JSON object arguments; stop immediately after tool tags.]"
                );
            }
            return format!(
                "[Tool Protocol Reminder: if invoking a tool, choose ONLY from [{joined}] as {open_tag}{{\"name\":\"<tool>\",\"arguments\":{{...}}}}{close_tag} with strict JSON object arguments; stop immediately after tool tags.]"
            );
        }
        ToolChoice::Auto | ToolChoice::None => "",
    };
    let parallel_note = if parallel_tool_calls {
        ""
    } else {
        " Emit at most one tool block."
    };
    format!(
        "[Tool Protocol Reminder: emit tool calls ONLY as {open_tag}{{\"name\":\"<declared_tool>\",\"arguments\":{{...}}}}{close_tag} with strict JSON object arguments (no markdown fences, no raw newlines in strings); stop immediately after tool tags.{parallel_note}{choice_note}]"
    )
}

/// Returns `true` when `text` contains an unclosed active tool-call tag or partial nonce opener,
/// signaling that idle-timeout completion must wait instead of truncating mid-tool-call.
#[must_use]
pub fn has_unclosed_tool_envelope(text: &str, tool_nonce: Option<&str>) -> bool {
    if let Some(nonce) = tool_nonce.filter(|s| !s.is_empty()) {
        let (open_tag, close_tag) = tool_nonce_tags(nonce);
        return has_unclosed_tool_envelope_with_tags(text, Some((&open_tag, &close_tag)));
    }
    has_unclosed_tool_envelope_with_tags(text, None)
}

/// Zero-allocation variant of [`has_unclosed_tool_envelope`] accepting precomputed nonce tags.
#[must_use]
pub fn has_unclosed_tool_envelope_with_tags(text: &str, nonce_tags: Option<(&str, &str)>) -> bool {
    if let Some((open_tag, close_tag)) = nonce_tags {
        if let Some(last_open) = text.rfind(open_tag)
            && let Some(after) = text.get(last_open + open_tag.len()..)
            && !after.contains(close_tag)
        {
            return true;
        }
        let max_prefix = text.len().min(open_tag.len().saturating_sub(1));
        for k in 5..=max_prefix {
            let start = text.len() - k;
            if text.is_char_boundary(start)
                && text
                    .get(start..)
                    .is_some_and(|suffix| open_tag.starts_with(suffix))
            {
                return true;
            }
        }
        return false;
    }

    let mut in_fence: Option<(u8, usize, bool)> = None;
    for line in text.split_inclusive('\n') {
        let trimmed = line.trim();
        if let Some((fence_ch, fence_len, _)) = in_fence {
            let after_run = trimmed.trim_start_matches(char::from(fence_ch));
            let run = trimmed.len() - after_run.len();
            if run >= fence_len && after_run.trim().is_empty() {
                in_fence = None;
            }
            continue;
        }
        if let Some(&first) = trimmed.as_bytes().first()
            && (first == b'`' || first == b'~')
        {
            let after_run = trimmed.trim_start_matches(char::from(first));
            let run = trimmed.len() - after_run.len();
            if run >= 3 {
                let info = after_run.trim();
                let valid_open = first == b'~' || !info.contains('`');
                if valid_open {
                    let is_tool = first == b'`' && run == 3 && info == "tool_call";
                    in_fence = Some((first, run, is_tool));
                }
            }
        }
    }
    matches!(in_fence, Some((_, _, true)))
}

/// Strips a single outer markdown code fence (` ```json ... ``` ` or ` ``` ... ``` `)
/// when a model accidentally wrapped JSON inside a verified per-turn nonce tag.
#[must_use]
pub fn strip_inner_code_fence(payload: &str) -> &str {
    let trimmed = payload.trim();
    let Some(after_open) = trimmed.strip_prefix("```") else {
        return trimmed;
    };
    let Some((info, rest)) = after_open.split_once('\n') else {
        return trimmed;
    };
    let lang = info.trim();
    if lang.len() > 16
        || !lang
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    {
        return trimmed;
    }
    let rest_trimmed = rest.trim_end();
    let Some(inner) = rest_trimmed.strip_suffix("```") else {
        return trimmed;
    };
    if inner.ends_with('\n') || inner.is_empty() {
        inner.trim()
    } else {
        trimmed
    }
}

/// Deterministic single-pass syntax repair for unambiguous LLM JSON slips inside a verified
/// per-turn nonce envelope. Inside string literals it escapes raw control characters and turns a
/// backslash that starts no JSON escape (`\d`, `\.`, `\'`) into a literal backslash. Outside strings
/// it strips trailing commas before `}` or `]` and maps Python `True`/`False`/`None` to JSON.
/// Each repair applies only to input strict JSON rejects. Returns `None` if nothing changed.
#[must_use]
pub fn repair_tool_json_syntax(raw: &str) -> Option<String> {
    if raw.len() > MAX_REPAIR_BYTES {
        return None;
    }
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len().saturating_add(16));
    let mut in_string = false;
    let mut changed = false;
    let mut idx = 0usize;

    while let Some(&b) = bytes.get(idx) {
        if in_string {
            match b {
                b'\\' => {
                    let next = bytes.get(idx + 1).copied();
                    let valid = match next {
                        Some(b'"' | b'\\' | b'/' | b'b' | b'f' | b'n' | b'r' | b't') => true,
                        Some(b'u') => bytes
                            .get(idx + 2..idx + 6)
                            .is_some_and(|h| h.iter().all(u8::is_ascii_hexdigit)),
                        _ => false,
                    };
                    if valid && let Some(n) = next {
                        out.extend_from_slice(&[b'\\', n]);
                        idx += 2;
                        continue;
                    }
                    out.extend_from_slice(b"\\\\");
                    changed = true;
                }
                b'"' => {
                    out.push(b);
                    in_string = false;
                }
                b'\n' => {
                    out.extend_from_slice(b"\\n");
                    changed = true;
                }
                b'\r' => {
                    out.extend_from_slice(b"\\r");
                    changed = true;
                }
                b'\t' => {
                    out.extend_from_slice(b"\\t");
                    changed = true;
                }
                c if c < 0x20 => {
                    out.extend_from_slice(format!("\\u{c:04x}").as_bytes());
                    changed = true;
                }
                _ => out.push(b),
            }
            idx += 1;
            continue;
        }
        match b {
            b'"' => {
                out.push(b);
                in_string = true;
            }
            b',' if matches!(next_non_ws(bytes, idx + 1), Some(b'}' | b']')) => changed = true,
            b'T' | b'F' | b'N' => {
                if let Some((literal, len)) = python_literal(bytes, idx, last_non_ws(&out)) {
                    out.extend_from_slice(literal);
                    idx += len;
                    changed = true;
                    continue;
                }
                out.push(b);
            }
            _ => out.push(b),
        }
        idx += 1;
    }

    if !changed {
        return None;
    }
    String::from_utf8(out).ok()
}

fn next_non_ws(bytes: &[u8], from: usize) -> Option<u8> {
    bytes
        .get(from..)?
        .iter()
        .copied()
        .find(|c| !c.is_ascii_whitespace())
}

fn last_non_ws(bytes: &[u8]) -> Option<u8> {
    bytes
        .iter()
        .rev()
        .copied()
        .find(|c| !c.is_ascii_whitespace())
}

/// Maps a bare Python literal in value position to its JSON spelling.
fn python_literal(bytes: &[u8], idx: usize, prev: Option<u8>) -> Option<(&'static [u8], usize)> {
    if !matches!(prev, None | Some(b':' | b',' | b'[')) {
        return None;
    }
    let rest = bytes.get(idx..)?;
    let (word, literal): (&[u8], &'static [u8]) = if rest.starts_with(b"True") {
        (b"True", b"true")
    } else if rest.starts_with(b"False") {
        (b"False", b"false")
    } else if rest.starts_with(b"None") {
        (b"None", b"null")
    } else {
        return None;
    };
    let after = rest.get(word.len()).copied();
    after
        .is_none_or(|c| c.is_ascii_whitespace() || matches!(c, b',' | b'}' | b']'))
        .then_some((literal, word.len()))
}

/// First problem strict parsing still rejects in a tool payload, named for the error message
/// and the corrective retry prompt. Holds no payload content.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ToolJsonIssue {
    pub kind: &'static str,
    pub offset: Option<usize>,
}

impl ToolJsonIssue {
    fn at(kind: &'static str, offset: Option<usize>) -> Self {
        Self { kind, offset }
    }

    /// `"<kind> at byte <offset> of <len>"`, or `"<kind>, <len> bytes"` without an offset.
    #[must_use]
    pub fn describe(self, len: usize) -> String {
        match self.offset {
            Some(off) => format!("{} at byte {off} of {len}", self.kind),
            None => format!("{}, {len} bytes", self.kind),
        }
    }
}

/// Finds the first structural problem in `text`: `too_large`, `invalid_escape`,
/// `control_character`, `unescaped_quote`, `unbalanced_close`, `too_deep`, `trailing_content`,
/// `truncated` (an unterminated string or unclosed object), else `syntax`.
#[must_use]
pub fn diagnose_tool_json(text: &str) -> ToolJsonIssue {
    if text.len() > MAX_REPAIR_BYTES {
        return ToolJsonIssue::at("too_large", None);
    }
    let bytes = text.as_bytes();
    let mut in_string = false;
    let mut escaped = false;
    let mut depth = 0usize;
    let mut root_closed = false;
    let mut string_closed_at: Option<usize> = None;
    for (idx, &b) in bytes.iter().enumerate() {
        if in_string {
            if escaped {
                escaped = false;
                if !matches!(
                    b,
                    b'"' | b'\\' | b'/' | b'b' | b'f' | b'n' | b'r' | b't' | b'u'
                ) {
                    return ToolJsonIssue::at("invalid_escape", Some(idx.saturating_sub(1)));
                }
            } else if b == b'\\' {
                escaped = true;
            } else if b == b'"' {
                in_string = false;
                string_closed_at = Some(idx);
            } else if b < 0x20 {
                return ToolJsonIssue::at("control_character", Some(idx));
            }
            continue;
        }
        if b.is_ascii_whitespace() {
            continue;
        }
        if let Some(closed) = string_closed_at.take()
            && depth > 0
            && !matches!(b, b':' | b',' | b'}' | b']')
        {
            return ToolJsonIssue::at("unescaped_quote", Some(closed));
        }
        if root_closed {
            return ToolJsonIssue::at("trailing_content", Some(idx));
        }
        match b {
            b'"' => in_string = true,
            b'{' | b'[' => {
                depth += 1;
                if depth > MAX_JSON_DEPTH {
                    return ToolJsonIssue::at("too_deep", Some(idx));
                }
            }
            b'}' | b']' => {
                let Some(d) = depth.checked_sub(1) else {
                    return ToolJsonIssue::at("unbalanced_close", Some(idx));
                };
                depth = d;
                root_closed = depth == 0;
            }
            _ => {}
        }
    }
    if in_string || depth > 0 {
        return ToolJsonIssue::at("truncated", None);
    }
    ToolJsonIssue::at("syntax", None)
}

/// When a verified `<gmc_call_{nonce}>` tag is missing its closing tag at EOF (or ends with a
/// truncated/typo'd `</gmc_call...` tag), extracts the complete root JSON object iff nothing
/// other than whitespace, a matching inner close fence, a malformed `</gmc_call` closer, or
/// `[Caller tool result]` follows it.
#[must_use]
pub fn try_extract_eof_complete_json(after_open: &str) -> Option<&str> {
    let mut cur = after_open.trim_start_matches([' ', '\t', '\r', '\n']);
    let mut had_fence = false;
    if let Some(after_ticks) = cur.strip_prefix("```")
        && let Some((info, rest)) = after_ticks.split_once('\n')
        && info.trim().len() <= 16
        && info
            .trim()
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    {
        had_fence = true;
        cur = rest.trim_start_matches([' ', '\t', '\r', '\n']);
    }
    if !cur.starts_with('{') {
        return None;
    }
    let bytes = cur.as_bytes();
    let limit = bytes.len().min(MAX_REPAIR_BYTES);
    let mut in_string = false;
    let mut escaped = false;
    let mut depth = 0usize;
    let mut end_pos = None;
    for (idx, &b) in bytes.get(..limit)?.iter().enumerate() {
        if in_string {
            if escaped {
                escaped = false;
            } else if b == b'\\' {
                escaped = true;
            } else if b == b'"' {
                in_string = false;
            }
            continue;
        }
        match b {
            b'"' => in_string = true,
            b'{' => {
                depth = depth.saturating_add(1);
                if depth > MAX_JSON_DEPTH {
                    return None;
                }
            }
            b'}' => {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    end_pos = Some(idx + 1);
                    break;
                }
            }
            _ => {}
        }
    }
    let end = end_pos?;
    let json_slice = cur.get(..end)?;
    let mut tail = cur.get(end..)?.trim_start_matches([' ', '\t', '\r', '\n']);
    if had_fence && let Some(after_close_ticks) = tail.strip_prefix("```") {
        tail = after_close_ticks.trim_start_matches([' ', '\t', '\r', '\n']);
    }
    let safe_tail = tail.is_empty()
        || (tail.starts_with("</gmc_call") && !tail.contains("<gmc_call_"))
        || tail.starts_with(CALLER_RESULT_MARKER);
    safe_tail.then_some(json_slice)
}

/// Parses a verified per-turn nonce tool payload using fast-path strict JSON first, then safe
/// inner-fence stripping and deterministic syntax repair before re-running strict bounded JSON.
/// An unrepairable payload fails with `invalid_json` and a [`ToolJsonIssue`] detail.
pub fn parse_nonce_tool_payload(raw_payload: &str) -> Result<Value, GatewayFault> {
    let trimmed = raw_payload.trim();
    if let Ok(v) = parse_bounded_json(trimmed, 502) {
        return Ok(v);
    }
    let unfenced = strip_inner_code_fence(trimmed);
    if unfenced.len() != trimmed.len()
        && let Ok(v) = parse_bounded_json(unfenced, 502)
    {
        return Ok(v);
    }
    let repaired = repair_tool_json_syntax(unfenced);
    if let Some(ref fixed) = repaired
        && let Ok(v) = parse_bounded_json(fixed, 502)
    {
        return Ok(v);
    }
    let remaining = repaired.as_deref().unwrap_or(unfenced);
    let issue = diagnose_tool_json(remaining);
    Err(GatewayFault::new("MALFORMED_TOOL_CALL", 502)
        .with_tool_protocol_reason("invalid_json")
        .with_tool_protocol_detail(issue.describe(remaining.len())))
}

/// Splits a nonce payload into call objects: one object, a JSON array of call objects, or
/// several objects separated by whitespace or commas, each of which must parse on its own.
pub fn parse_nonce_tool_payloads(raw_payload: &str) -> Result<Vec<Value>, GatewayFault> {
    let first_err = match parse_nonce_tool_payload(raw_payload) {
        Ok(Value::Array(items)) if !items.is_empty() && items.iter().all(Value::is_object) => {
            return Ok(items);
        }
        Ok(v) => return Ok(vec![v]),
        Err(e) => e,
    };
    match split_root_objects(strip_inner_code_fence(raw_payload.trim())) {
        Some(pieces) if pieces.len() > MAX_TOOL_CALLS_PER_TURN => {
            Err(GatewayFault::new("TOOL_SIZE_LIMIT", 502))
        }
        Some(pieces) if pieces.len() > 1 => {
            pieces.into_iter().map(parse_nonce_tool_payload).collect()
        }
        _ => Err(first_err),
    }
}

/// Returns the top-level `{...}` slices of `text` when it holds only objects separated by
/// whitespace or commas; `None` for anything else.
fn split_root_objects(text: &str) -> Option<Vec<&str>> {
    if text.len() > MAX_REPAIR_BYTES {
        return None;
    }
    let bytes = text.as_bytes();
    let mut pieces = Vec::new();
    let mut in_string = false;
    let mut escaped = false;
    let mut depth = 0usize;
    let mut start = 0usize;
    for (idx, &b) in bytes.iter().enumerate() {
        if in_string {
            if escaped {
                escaped = false;
            } else if b == b'\\' {
                escaped = true;
            } else if b == b'"' {
                in_string = false;
            }
            continue;
        }
        match b {
            b'{' => {
                if depth == 0 {
                    start = idx;
                }
                depth += 1;
            }
            b'}' => {
                depth = depth.checked_sub(1)?;
                if depth == 0 {
                    pieces.push(text.get(start..=idx)?);
                }
            }
            b'"' if depth > 0 => in_string = true,
            _ if depth > 0 => {}
            b',' => {}
            c if c.is_ascii_whitespace() => {}
            _ => return None,
        }
    }
    (!in_string && depth == 0).then_some(pieces)
}

/// Unwraps tool `arguments`, accepting missing -> `{}`, JSON objects directly, or a JSON-encoded
/// object string (`OpenAI` wire convention) after strict parsing; rejects arrays and primitives.
pub fn unwrap_tool_arguments(raw: Option<&Value>) -> Result<Value, GatewayFault> {
    match raw {
        None => Ok(Value::Object(Map::new())),
        Some(v @ Value::Object(_)) => Ok(v.clone()),
        Some(Value::String(s)) => match parse_nonce_tool_payload(s) {
            Ok(v @ Value::Object(_)) => Ok(v),
            _ => Err(GatewayFault::new("MALFORMED_TOOL_CALL", 502)
                .with_tool_protocol_reason("non_object_arguments")),
        },
        Some(_) => Err(GatewayFault::new("MALFORMED_TOOL_CALL", 502)
            .with_tool_protocol_reason("non_object_arguments")),
    }
}

/// Builds a targeted corrective retry prompt after a recoverable tool-protocol fault (`S1`).
#[must_use]
pub fn build_tool_malformed_retry_prompt(
    base_user_text: &str,
    nonce: &str,
    fault: &GatewayFault,
    emitted_prefix: Option<&str>,
) -> String {
    let (open_tag, close_tag) = tool_nonce_tags(nonce);
    let reason = fault.tool_protocol_reason().unwrap_or("invalid_json");
    let detail = fault.tool_protocol_detail().unwrap_or("");
    let fix_hint = match reason {
        "invalid_json" => invalid_json_hint(detail),
        "closing_fence" => {
            "Close every tool block with the exact closing tag immediately after the JSON object."
        }
        "non_object_arguments" => {
            "The \"arguments\" field MUST be a JSON object {...}, not an array or primitive."
        }
        "undeclared_tool" => "Call ONLY a tool name declared in the tool declarations list above.",
        "schema_mismatch" => {
            "Match the tool's declared JSON Schema exactly (required keys, types, and no unknown properties)."
        }
        "parallel_disabled" => "Emit AT MOST ONE tool block in this response.",
        "tool_choice_violation" => {
            "Follow the mandatory tool_choice constraint from the protocol instructions."
        }
        _ => {
            "Emit one strict UTF-8 JSON object per tag with escaped newlines (\\n) inside strings, no markdown fences, and no trailing commas."
        }
    };
    if let Some(prefix) = emitted_prefix.filter(|s| !s.is_empty()) {
        let tail_preview: String = prefix
            .chars()
            .rev()
            .take(240)
            .collect::<Vec<_>>()
            .into_iter()
            .rev()
            .collect();
        return format!(
            "{base_user_text}\n\n[Tool Protocol Correction]\nThe user already received your opening prose ending with:\n\"\"\"\n{tail_preview}\n\"\"\"\nYour previous tool block failed validation ({}: {reason}{}).\n1. Do NOT repeat already-sent prose.\n2. {fix_hint}\n3. Emit ONLY valid tool block(s): {open_tag}{{\"name\":\"...\",\"arguments\":{{...}}}}{close_tag}",
            fault.code,
            detail_suffix(detail),
        );
    }
    format!(
        "{base_user_text}\n\n[Tool Protocol Correction]\nYour previous tool block failed validation ({}: {reason}{}).\n1. {fix_hint}\n2. Emit tool calls ONLY with exact tags: {open_tag}{{\"name\":\"...\",\"arguments\":{{...}}}}{close_tag}\n3. Answer cleanly from scratch now.",
        fault.code,
        detail_suffix(detail),
    )
}

fn detail_suffix(detail: &str) -> String {
    if detail.is_empty() {
        String::new()
    } else {
        format!(", {detail}")
    }
}

/// Corrective instruction for the [`ToolJsonIssue`] named at the start of `detail`.
fn invalid_json_hint(detail: &str) -> &'static str {
    match detail.split([' ', ',']).next().unwrap_or("") {
        "truncated" => {
            "Your tool call JSON was cut off before it was complete. Emit one complete JSON object with every closing brace before the closing tag; split large content across several smaller tool calls."
        }
        "too_large" => {
            "The tool call exceeded the 256 KiB limit. Split large content across several smaller tool calls (for example several edits instead of one full-file write)."
        }
        "unescaped_quote" | "trailing_content" => {
            "Escape every double quote inside a string value as \\\" so the JSON object ends only at its final closing brace."
        }
        "invalid_escape" => {
            "Inside JSON strings write each literal backslash as \\\\. Valid escapes are only \\\" \\\\ \\/ \\b \\f \\n \\r \\t and \\uXXXX."
        }
        "too_deep" => "Flatten the arguments: nesting deeper than 16 levels is rejected.",
        _ => {
            "Emit one strict UTF-8 JSON object per tag with escaped newlines (\\n), escaped double quotes (\\\") and escaped backslashes (\\\\) inside strings, no markdown fences, and no trailing commas."
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(raw: &str) -> Value {
        parse_nonce_tool_payload(raw).unwrap()
    }

    #[test]
    fn repairs_invalid_escapes_control_characters_and_python_literals() {
        // Invalid escapes keep their backslash; valid escapes and `\uXXXX` are untouched.
        let v = parse(r#"{"p":"a\d\.\'b\n\u00e9\x","q":"C:\Users"}"#);
        assert_eq!(v["p"], "a\\d\\.\\'b\n\u{e9}\\x");
        assert_eq!(v["q"], "C:\\Users");
        // `\u` without four hex digits is a literal backslash.
        assert_eq!(parse(r#"{"p":"\u12"}"#)["p"], "\\u12");
        // Raw control characters inside strings are escaped.
        assert_eq!(parse("{\"p\":\"a\u{c}b\tc\"}")["p"], "a\u{c}b\tc");
        // Python literals in value position, trailing commas.
        let v = parse(r#"{"a":True,"b":[False, None,],"c":"True"}"#);
        assert_eq!(
            v,
            serde_json::json!({ "a": true, "b": [false, null], "c": "True" })
        );
        // A Python word that is not a bare literal is left alone (and still invalid).
        assert!(parse_nonce_tool_payload(r#"{"a":Truey}"#).is_err());
        // Valid JSON is never rewritten.
        assert_eq!(repair_tool_json_syntax(r#"{"p":"a\\d\n","b":true}"#), None);
    }

    #[test]
    fn splits_several_objects_or_an_array_of_calls() {
        let calls = parse_nonce_tool_payloads("{\"a\":1}\n, {\"a\":2}").unwrap();
        assert_eq!(calls.len(), 2);
        let calls = parse_nonce_tool_payloads(r#"[{"a":1},{"a":2},{"a":3}]"#).unwrap();
        assert_eq!(calls.len(), 3);
        // A lone object stays one call; text between objects is rejected.
        assert_eq!(parse_nonce_tool_payloads(r#"{"a":1}"#).unwrap().len(), 1);
        assert!(parse_nonce_tool_payloads(r#"{"a":1} then {"a":2}"#).is_err());
    }

    #[test]
    fn excess_root_objects_return_tool_size_limit() {
        let at_limit = vec![r#"{"a":1}"#; MAX_TOOL_CALLS_PER_TURN].join("\n");
        assert_eq!(
            parse_nonce_tool_payloads(&at_limit).unwrap().len(),
            MAX_TOOL_CALLS_PER_TURN
        );
        let over_limit = vec![r#"{"a":1}"#; MAX_TOOL_CALLS_PER_TURN + 1].join("\n");
        assert_eq!(
            parse_nonce_tool_payloads(&over_limit).unwrap_err().code,
            "TOOL_SIZE_LIMIT"
        );
    }

    #[test]
    fn unrepairable_payloads_carry_a_named_detail() {
        for (raw, kind) in [
            (r#"{"a":"x"#, "truncated"),
            (r#"{"a":{"b":1}"#, "truncated"),
            (r#"{"a":"say "hi" now"}"#, "unescaped_quote"),
            (r#"}{"a":1}"#, "unbalanced_close"),
            (r#"{"a":1}}"#, "trailing_content"),
            (r#"{"a":1} x"#, "trailing_content"),
            (r"{a:1}", "syntax"),
        ] {
            let err = parse_nonce_tool_payload(raw).unwrap_err();
            assert_eq!(err.tool_protocol_reason(), Some("invalid_json"), "{raw}");
            let detail = err.tool_protocol_detail().unwrap();
            assert!(detail.starts_with(kind), "{raw}: {detail}");
        }
        let big = format!("{{\"a\":\"{}\"", "x".repeat(MAX_REPAIR_BYTES));
        let err = parse_nonce_tool_payload(&big).unwrap_err();
        assert!(err.tool_protocol_detail().unwrap().starts_with("too_large"));
    }

    #[test]
    fn retry_prompt_names_the_specific_fix() {
        let fault = parse_nonce_tool_payload(r#"{"a":"x"#).unwrap_err();
        let prompt = build_tool_malformed_retry_prompt("task", "n1", &fault, None);
        assert!(prompt.contains("was cut off"), "{prompt}");
        assert!(prompt.contains("invalid_json, truncated"), "{prompt}");
    }
}

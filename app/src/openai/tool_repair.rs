//! Pre-send tool reminders, open-envelope detection, deterministic safe canonicalization
//! inside verified per-turn nonce tags, and structured corrective retry prompts.

use serde_json::{Map, Value};

use crate::gateway::error::GatewayFault;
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
/// per-turn nonce envelope: escapes raw `\n`/`\r`/`\t` inside string literals and strips
/// trailing commas before `}` or `]` outside strings. Returns `None` if no repair applied.
#[must_use]
pub fn repair_tool_json_syntax(raw: &str) -> Option<String> {
    if raw.len() > MAX_REPAIR_BYTES {
        return None;
    }
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len().saturating_add(16));
    let mut in_string = false;
    let mut escaped = false;
    let mut changed = false;

    for (idx, &b) in bytes.iter().enumerate() {
        if in_string {
            if escaped {
                out.push(b);
                escaped = false;
            } else if b == b'\\' {
                out.push(b);
                escaped = true;
            } else if b == b'"' {
                out.push(b);
                in_string = false;
            } else if b == b'\n' {
                out.extend_from_slice(b"\\n");
                changed = true;
            } else if b == b'\r' {
                out.extend_from_slice(b"\\r");
                changed = true;
            } else if b == b'\t' {
                out.extend_from_slice(b"\\t");
                changed = true;
            } else {
                out.push(b);
            }
            continue;
        }
        if b == b'"' {
            out.push(b);
            in_string = true;
            continue;
        }
        if b == b',' {
            let next_non_ws = bytes.get(idx + 1..).and_then(|tail| {
                tail.iter()
                    .copied()
                    .find(|&c| !matches!(c, b' ' | b'\t' | b'\n' | b'\r'))
            });
            if matches!(next_non_ws, Some(b'}' | b']')) {
                changed = true;
                continue;
            }
        }
        out.push(b);
    }

    if !changed {
        return None;
    }
    String::from_utf8(out).ok()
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
    if let Some(repaired) = repair_tool_json_syntax(unfenced)
        && let Ok(v) = parse_bounded_json(&repaired, 502)
    {
        return Ok(v);
    }
    Err(GatewayFault::new("MALFORMED_TOOL_CALL", 502).with_tool_protocol_reason("invalid_json"))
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
    let fix_hint = match reason {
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
            "{base_user_text}\n\n[Tool Protocol Correction]\nThe user already received your opening prose ending with:\n\"\"\"\n{tail_preview}\n\"\"\"\nYour previous tool block failed validation ({}: {reason}).\n1. Do NOT repeat already-sent prose.\n2. {fix_hint}\n3. Emit ONLY valid tool block(s): {open_tag}{{\"name\":\"...\",\"arguments\":{{...}}}}{close_tag}",
            fault.code
        );
    }
    format!(
        "{base_user_text}\n\n[Tool Protocol Correction]\nYour previous tool block failed validation ({}: {reason}).\n1. {fix_hint}\n2. Emit tool calls ONLY with exact tags: {open_tag}{{\"name\":\"...\",\"arguments\":{{...}}}}{close_tag}\n3. Answer cleanly from scratch now.",
        fault.code
    )
}

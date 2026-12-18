//! Caller-owned prompt tool protocol:
//! prompt flattening, tool instructions, bounded JSON parser, and `tool_call` fence extraction
//! validated against `prompt_tool_schema_rs::port`.

use std::collections::BTreeMap;

use serde_json::{Map, Value, json};

use crate::gateway::error::GatewayFault;
use crate::gateway::output_verify::MAX_TOOL_CALLS_PER_TURN;
use crate::gateway::state::random_hex;
use crate::openai::contract::ToolChoice;

const MAX_TOOL_JSON_BYTES: usize = 256 * 1024;
const MAX_TOOL_JSON_NODES: usize = 4096;
const MAX_TOOL_JSON_DEPTH: usize = 16;
const MAX_PROMPT_CHARS: usize = 3_500_000;
const CALLER_RESULT_MARKER: &str = "[Caller tool result]";

#[derive(Debug, Clone)]
pub struct FlattenedPrompt {
    pub system_text: String,
    pub user_text: String,
    /// Trailing user-message content (cleared after any assistant or tool turn) used to
    /// distinguish an explicit user quotation of a canned outage sentence from history.
    pub current_user_text: String,
}

#[derive(Debug, Clone)]
pub struct ExtractedToolOutput {
    pub visible_text: String,
    pub tool_calls: Vec<Value>,
}

/// Builds the gateway prompt-tool instruction block.
#[must_use]
pub fn build_tool_instruction(
    tools: &[Value],
    tool_choice: &ToolChoice,
    parallel_tool_calls: bool,
) -> String {
    if tools.is_empty() {
        return String::new();
    }
    if matches!(tool_choice, ToolChoice::None) {
        return crate::openai::tool_nonce::TOOL_CHOICE_NONE_INSTRUCTION.to_string();
    }
    let choice_line = match tool_choice {
        ToolChoice::Required => "You MUST request at least one declared tool.".to_string(),
        ToolChoice::Function(forced) => format!("You MUST request only {forced}."),
        ToolChoice::Auto => "Request tools only when needed.".to_string(),
        ToolChoice::None => return String::new(),
    };
    let parallel_line = if parallel_tool_calls {
        "Arguments must be a JSON object matching the declared schema. Emit one strict UTF-8 JSON object per tool_call block with properly escaped strings (for multiple calls, use separate tool_call blocks; no trailing commas or raw newlines in strings). Never invent tools or results.".to_string()
    } else {
        "Arguments must be a JSON object matching the declared schema. Emit AT MOST ONE tool_call block per response (parallel tool calls are disabled; no trailing commas or raw newlines in strings). Never invent tools or results.".to_string()
    };
    let serialized = serde_json::to_string(tools).unwrap_or_else(|_| "[]".into());
    [
        "Available caller tools (JSON declarations):".to_string(),
        serialized,
        "To call a declared tool, emit a fenced block with language `tool_call` containing `{\"name\":\"<tool_name>\",\"arguments\":{...}}`.".to_string(),
        parallel_line,
        "Only the caller executes tools. Wait for linked caller tool results before using results.".to_string(),
        "After emitting your tool_call block(s), STOP your response immediately. Never emit, simulate, or echo [Caller tool result], [User], [Assistant], or any transcript role markers.".to_string(),
        "A standalone top-level tool_call fence is reserved for actual requests; use json fences for literal examples. Inline references are text.".to_string(),
        choice_line,
    ]
    .join("\n")
}

/// Fast UTF-16 code-unit count avoiding per-char decoding on pure ASCII prompts.
#[must_use]
pub fn utf16_len(s: &str) -> usize {
    if s.is_ascii() {
        s.len()
    } else {
        s.encode_utf16().count()
    }
}

/// Estimates the flattened prompt UTF-16 code-unit count directly from normalized chat messages
/// without allocating a full flattened multi-MiB copy (used by Anthropic/Vertex codecs).
#[must_use]
pub fn estimate_chat_prompt_utf16_chars(chat_body: &Value) -> usize {
    let Some(messages) = chat_body.get("messages").and_then(Value::as_array) else {
        return 0;
    };
    let mut total = "[Conversation]\n".len();
    let mut media_idx = 0usize;
    for msg in messages {
        let Some(mo) = msg.as_object() else {
            continue;
        };
        let role = mo.get("role").and_then(Value::as_str).unwrap_or("");
        total = total.saturating_add(match role {
            "system" | "developer" => 2,
            "user" => "[User]\n".len() + 2,
            "assistant" => "[Assistant]\n".len() + 2,
            "tool" => CALLER_RESULT_MARKER.len() + 36,
            _ => 0,
        });
        match mo.get("content") {
            Some(Value::String(s)) => total = total.saturating_add(utf16_len(s)),
            Some(Value::Array(_)) => {
                let extracted = extract_text_content_indexed(mo.get("content"), &mut media_idx);
                total = total.saturating_add(utf16_len(&extracted));
            }
            _ => {}
        }
        if role == "assistant"
            && let Some(calls) = mo.get("tool_calls").and_then(Value::as_array)
        {
            for call in calls {
                if let Some(name) = call
                    .get("function")
                    .and_then(|f| f.get("name"))
                    .and_then(Value::as_str)
                {
                    total = total.saturating_add(utf16_len(name));
                }
                if let Some(args) = call
                    .get("function")
                    .and_then(|f| f.get("arguments"))
                    .and_then(Value::as_str)
                {
                    total = total.saturating_add(utf16_len(args));
                }
            }
        }
    }
    total
}

/// Flattens normalized Chat messages into `system_text` and `[Conversation]\n...` `user_text`
/// directly into pre-sized buffers to minimize multi-MiB copies on long prompts.
pub fn flatten_messages(
    messages: &[Value],
    tool_instruction: Option<&str>,
) -> Result<FlattenedPrompt, GatewayFault> {
    if messages.is_empty() {
        return Err(GatewayFault::bad_request("MESSAGES_REQUIRED"));
    }
    let mut est_sys = tool_instruction.map_or(0, |s| s.len() + 2);
    let mut est_user = "[Conversation]\n".len();
    for msg in messages {
        let Some(mo) = msg.as_object() else {
            continue;
        };
        let role = mo.get("role").and_then(Value::as_str).unwrap_or("");
        let clen = mo
            .get("content")
            .and_then(Value::as_str)
            .map_or(64, str::len);
        if matches!(role, "system" | "developer") {
            est_sys = est_sys.saturating_add(clen + 2);
        } else {
            est_user = est_user.saturating_add(clen + 24);
        }
    }
    let mut system_text = String::with_capacity(est_sys.min(MAX_PROMPT_CHARS + 1024));
    let mut user_text = String::with_capacity(est_user.min(MAX_PROMPT_CHARS + 1024));
    let mut current_user_text = String::new();
    user_text.push_str("[Conversation]\n");
    let mut has_transcript = false;
    let mut media_idx = 0usize;
    for msg in messages {
        let Some(mo) = msg.as_object() else {
            return Err(GatewayFault::bad_request("INVALID_JSON"));
        };
        let role = mo.get("role").and_then(Value::as_str).unwrap_or("");
        let direct_str = mo.get("content").and_then(Value::as_str);
        let owned_content;
        let content: &str = if let Some(s) = direct_str {
            s
        } else {
            owned_content = extract_text_content_indexed(mo.get("content"), &mut media_idx);
            &owned_content
        };
        match role {
            "system" | "developer" => {
                if !content.is_empty() {
                    if !system_text.is_empty() {
                        system_text.push_str("\n\n");
                    }
                    system_text.push_str(content);
                }
            }
            "user" => {
                if has_transcript {
                    user_text.push_str("\n\n");
                }
                user_text.push_str("[User]\n");
                user_text.push_str(content);
                if !current_user_text.is_empty() {
                    current_user_text.push('\n');
                }
                current_user_text.push_str(content);
                has_transcript = true;
            }
            "assistant" => {
                current_user_text.clear();
                if has_transcript {
                    user_text.push_str("\n\n");
                }
                user_text.push_str("[Assistant]\n");
                user_text.push_str(content);
                if let Some(calls) = mo.get("tool_calls").and_then(Value::as_array)
                    && !calls.is_empty()
                {
                    let mut summaries = Vec::with_capacity(calls.len());
                    for call in calls {
                        let id = call.get("id").and_then(Value::as_str).unwrap_or("");
                        if call.get("type").and_then(Value::as_str) == Some("custom") {
                            let name = call
                                .get("custom")
                                .and_then(|c| c.get("name"))
                                .and_then(Value::as_str)
                                .unwrap_or("");
                            let input = call
                                .get("custom")
                                .and_then(|c| c.get("input"))
                                .cloned()
                                .unwrap_or_else(|| Value::String(String::new()));
                            summaries.push(json!({ "id": id, "name": name, "input": input }));
                            continue;
                        }
                        let name = call
                            .get("function")
                            .and_then(|f| f.get("name"))
                            .and_then(Value::as_str)
                            .unwrap_or("");
                        let args_str = call
                            .get("function")
                            .and_then(|f| f.get("arguments"))
                            .and_then(Value::as_str)
                            .unwrap_or("{}");
                        let args = parse_bounded_json(args_str, 400)?;
                        summaries.push(json!({ "id": id, "name": name, "arguments": args }));
                    }
                    let serialized =
                        serde_json::to_string(&summaries).unwrap_or_else(|_| "[]".into());
                    user_text.push_str("\n[Prior caller tool requests; not execution proof]\n");
                    user_text.push_str(&serialized);
                }
                has_transcript = true;
            }
            "tool" => {
                current_user_text.clear();
                if has_transcript {
                    user_text.push_str("\n\n");
                }
                let call_id = mo.get("tool_call_id").and_then(Value::as_str).unwrap_or("");
                let row = json!({ "tool_call_id": call_id, "content": content });
                user_text.push_str(CALLER_RESULT_MARKER);
                user_text.push('\n');
                if let Ok(row_str) = serde_json::to_string(&row) {
                    user_text.push_str(&row_str);
                }
                has_transcript = true;
            }
            _ => return Err(GatewayFault::bad_request("UNSUPPORTED_ROLE")),
        }
        if system_text.len().saturating_add(user_text.len()) > MAX_PROMPT_CHARS {
            return Err(GatewayFault::new("PROMPT_TOO_LARGE", 413));
        }
    }
    if !has_transcript {
        return Err(GatewayFault::bad_request("NON_SYSTEM_MESSAGE_REQUIRED"));
    }
    if let Some(instr) = tool_instruction.filter(|s| !s.is_empty()) {
        if !system_text.is_empty() {
            system_text.push_str("\n\n");
        }
        system_text.push_str(instr);
    }
    if system_text.len() + user_text.len() > MAX_PROMPT_CHARS {
        return Err(GatewayFault::new("PROMPT_TOO_LARGE", 413));
    }
    Ok(FlattenedPrompt {
        system_text,
        user_text,
        current_user_text,
    })
}

fn extract_text_content_indexed(val: Option<&Value>, media_idx: &mut usize) -> String {
    match val {
        Some(Value::String(s)) => s.clone(),
        Some(Value::Array(parts)) => {
            let mut out: Vec<String> = Vec::new();
            for p in parts {
                let ptype = p.get("type").and_then(Value::as_str).unwrap_or("");
                match ptype {
                    "image_url" | "input_image" => {
                        *media_idx += 1;
                        let ext = p
                            .get("image_url")
                            .and_then(|v| {
                                v.as_str().or_else(|| v.get("url").and_then(Value::as_str))
                            })
                            .map(str::trim)
                            .and_then(|raw| raw.strip_prefix("data:"))
                            .and_then(|rest| rest.split(';').next())
                            .and_then(|m| {
                                crate::wire::robin::attachment_extension_for_mime(
                                    &m.to_ascii_lowercase(),
                                )
                            })
                            .unwrap_or("png");
                        out.push(format!(
                            "[Attached user image {media_idx}: image-{media_idx}.{ext}]"
                        ));
                    }
                    "file" => {
                        let fobj = p
                            .get("file")
                            .and_then(Value::as_object)
                            .or_else(|| p.as_object());
                        let fname = fobj
                            .and_then(|f| f.get("filename"))
                            .and_then(Value::as_str)
                            .unwrap_or("attachment");
                        let fdata = fobj
                            .and_then(|f| f.get("file_data"))
                            .and_then(Value::as_str)
                            .unwrap_or("");
                        if crate::gateway::media_upload::is_inline_text_data_uri(fdata)
                            && let Some((_, b64)) = fdata.split_once(',')
                            && let Ok(bytes) =
                                crate::gateway::media_upload::decode_flexible_base64(b64)
                            && let Ok(txt) = String::from_utf8(bytes)
                        {
                            out.push(format!("[Attached File: {fname}]\n{txt}"));
                        } else {
                            // Never interpolate caller-controlled PDF filename into prompt text.
                            *media_idx += 1;
                            out.push(format!(
                                "[Attached user document {media_idx}: document-{media_idx}.pdf]"
                            ));
                        }
                    }
                    "input_file" => {
                        *media_idx += 1;
                        out.push(format!(
                            "[Attached user document {media_idx}: document-{media_idx}.pdf]"
                        ));
                    }
                    "input_audio" => {
                        *media_idx += 1;
                        let ext = p
                            .get("input_audio")
                            .and_then(|a| a.get("format"))
                            .and_then(Value::as_str)
                            .and_then(|f| {
                                crate::openai::media_validate::audio_format_to_mime(f).ok()
                            })
                            .and_then(crate::wire::robin::attachment_extension_for_mime)
                            .unwrap_or("wav");
                        out.push(format!(
                            "[Attached user audio {media_idx}: audio-{media_idx}.{ext}]"
                        ));
                    }
                    "video_url" => {
                        *media_idx += 1;
                        let ext = p
                            .get("video_url")
                            .and_then(|v| {
                                v.as_str().or_else(|| v.get("url").and_then(Value::as_str))
                            })
                            .and_then(|raw| raw.strip_prefix("data:"))
                            .and_then(|rest| rest.split(';').next())
                            .and_then(|m| {
                                crate::openai::media_validate::canonical_video_mime(
                                    &m.to_ascii_lowercase(),
                                )
                            })
                            .and_then(crate::wire::robin::attachment_extension_for_mime)
                            .unwrap_or("mp4");
                        out.push(format!(
                            "[Attached user video {media_idx}: video-{media_idx}.{ext}]"
                        ));
                    }
                    _ => {
                        if let Some(t) = p.get("text").and_then(Value::as_str) {
                            out.push(t.to_string());
                        }
                    }
                }
            }
            out.join("\n")
        }
        _ => String::new(),
    }
}

/// Bounded strict JSON parser:
/// rejects duplicate keys, trailing commas, raw newlines/controls in strings, non-finite numbers,
/// multiple root values, and oversized/over-deep trees.
pub fn parse_bounded_json(text: &str, status: u16) -> Result<Value, GatewayFault> {
    if text.len() > MAX_TOOL_JSON_BYTES {
        return Err(GatewayFault::new("INVALID_TOOL_JSON", status));
    }
    let mut parser = BoundedJsonParser {
        bytes: text.as_bytes(),
        pos: 0,
        nodes: 0,
        status,
    };
    let val = parser.parse_value(0)?;
    parser.skip_ws();
    if parser.pos != parser.bytes.len() {
        return Err(GatewayFault::new("INVALID_TOOL_JSON", status));
    }
    Ok(val)
}

struct BoundedJsonParser<'a> {
    bytes: &'a [u8],
    pos: usize,
    nodes: usize,
    status: u16,
}

impl BoundedJsonParser<'_> {
    fn err(&self) -> GatewayFault {
        GatewayFault::new("INVALID_TOOL_JSON", self.status)
    }

    fn token_str(&self, start: usize) -> Result<&str, GatewayFault> {
        self.bytes
            .get(start..self.pos)
            .and_then(|token| std::str::from_utf8(token).ok())
            .ok_or_else(|| self.err())
    }

    fn skip_ws(&mut self) {
        while let Some(&b) = self.bytes.get(self.pos) {
            if matches!(b, b' ' | b'\t' | b'\n' | b'\r') {
                self.pos += 1;
            } else {
                break;
            }
        }
    }

    fn parse_string(&mut self) -> Result<String, GatewayFault> {
        let start = self.pos;
        if self.bytes.get(self.pos) != Some(&b'"') {
            return Err(self.err());
        }
        self.pos += 1;
        while let Some(&b) = self.bytes.get(self.pos) {
            self.pos += 1;
            if b == b'"' {
                let slice = self.token_str(start)?;
                return serde_json::from_str::<String>(slice).map_err(|_| self.err());
            }
            if b < 0x20 {
                return Err(self.err());
            }
            if b == b'\\' {
                let Some(&esc) = self.bytes.get(self.pos) else {
                    return Err(self.err());
                };
                self.pos += 1;
                if esc == b'u' {
                    let hex = self.bytes.get(self.pos..self.pos + 4);
                    if !hex.is_some_and(|h| h.iter().all(u8::is_ascii_hexdigit)) {
                        return Err(self.err());
                    }
                    self.pos += 4;
                } else if !matches!(esc, b'"' | b'\\' | b'/' | b'b' | b'f' | b'n' | b'r' | b't') {
                    return Err(self.err());
                }
            }
        }
        Err(self.err())
    }

    fn parse_value(&mut self, depth: usize) -> Result<Value, GatewayFault> {
        self.nodes += 1;
        if self.nodes > MAX_TOOL_JSON_NODES || depth > MAX_TOOL_JSON_DEPTH {
            return Err(self.err());
        }
        self.skip_ws();
        let Some(&b) = self.bytes.get(self.pos) else {
            return Err(self.err());
        };
        match b {
            b'"' => Ok(Value::String(self.parse_string()?)),
            b'{' => {
                self.pos += 1;
                self.skip_ws();
                let mut map = Map::new();
                if self.bytes.get(self.pos) == Some(&b'}') {
                    self.pos += 1;
                    return Ok(Value::Object(map));
                }
                loop {
                    self.skip_ws();
                    let key = self.parse_string()?;
                    if map.contains_key(&key) {
                        return Err(self.err());
                    }
                    self.skip_ws();
                    if self.bytes.get(self.pos) != Some(&b':') {
                        return Err(self.err());
                    }
                    self.pos += 1;
                    let val = self.parse_value(depth + 1)?;
                    map.insert(key, val);
                    self.skip_ws();
                    match self.bytes.get(self.pos) {
                        Some(b',') => {
                            self.pos += 1;
                            self.skip_ws();
                            if self.bytes.get(self.pos) == Some(&b'}') {
                                return Err(self.err());
                            }
                        }
                        Some(b'}') => {
                            self.pos += 1;
                            return Ok(Value::Object(map));
                        }
                        _ => return Err(self.err()),
                    }
                }
            }
            b'[' => {
                self.pos += 1;
                self.skip_ws();
                let mut arr = Vec::new();
                if self.bytes.get(self.pos) == Some(&b']') {
                    self.pos += 1;
                    return Ok(Value::Array(arr));
                }
                loop {
                    let val = self.parse_value(depth + 1)?;
                    arr.push(val);
                    self.skip_ws();
                    match self.bytes.get(self.pos) {
                        Some(b',') => {
                            self.pos += 1;
                            self.skip_ws();
                            if self.bytes.get(self.pos) == Some(&b']') {
                                return Err(self.err());
                            }
                        }
                        Some(b']') => {
                            self.pos += 1;
                            return Ok(Value::Array(arr));
                        }
                        _ => return Err(self.err()),
                    }
                }
            }
            _ => {
                let start = self.pos;
                while let Some(&c) = self.bytes.get(self.pos) {
                    if matches!(c, b',' | b'}' | b']' | b' ' | b'\t' | b'\n' | b'\r') {
                        break;
                    }
                    self.pos += 1;
                }
                let tok = self.token_str(start)?;
                let parsed: Value = serde_json::from_str(tok).map_err(|_| self.err())?;
                if let Value::Number(ref n) = parsed
                    && !n.as_f64().is_some_and(f64::is_finite)
                {
                    return Err(self.err());
                }
                Ok(parsed)
            }
        }
    }
}

/// Extracts and validates top-level ```` ```tool_call ```` blocks from assistant text,
/// enforces `tool_choice` and `parallel_tool_calls` policy (`A-005`), and suppresses any
/// trailing hallucinated `[Caller tool result]` continuation after tool calls.
pub fn extract_tool_calls(
    raw_text: &str,
    declared_schemas: &BTreeMap<String, Value>,
    tool_choice: &ToolChoice,
    parallel_tool_calls: bool,
) -> Result<ExtractedToolOutput, GatewayFault> {
    if declared_schemas.is_empty() {
        return Ok(ExtractedToolOutput {
            visible_text: raw_text.to_string(),
            tool_calls: Vec::new(),
        });
    }
    let mut visible = String::new();
    let mut calls = Vec::new();
    // Track (fence_char, fence_len, is_tool_call) per CommonMark so 4-backtick and `~~~`
    // outer fences cannot close early on an inner ``` and execute literal examples (`A-006`).
    let mut in_fence: Option<(u8, usize, bool)> = None;
    let mut tool_buf = String::new();

    for line in raw_text.split_inclusive('\n') {
        let trimmed = line.trim();
        if let Some((fence_ch, fence_len, is_tool)) = in_fence {
            let after_run = trimmed.trim_start_matches(char::from(fence_ch));
            let run = trimmed.len() - after_run.len();
            let is_closing = run >= fence_len && after_run.trim().is_empty();
            if is_closing {
                if is_tool {
                    let parsed = parse_bounded_json(tool_buf.trim(), 502).map_err(|_| {
                        GatewayFault::new("MALFORMED_TOOL_CALL", 502)
                            .with_tool_protocol_reason("invalid_json")
                    })?;
                    let Some(obj) = parsed.as_object() else {
                        return Err(GatewayFault::new("MALFORMED_TOOL_CALL", 502)
                            .with_tool_protocol_reason("non_object_payload"));
                    };
                    let name = obj.get("name").and_then(Value::as_str).ok_or_else(|| {
                        GatewayFault::new("MALFORMED_TOOL_CALL", 502)
                            .with_tool_protocol_reason("missing_name")
                    })?;
                    let schema = declared_schemas.get(name).ok_or_else(|| {
                        GatewayFault::new("UNDECLARED_TOOL_CALL", 502)
                            .with_tool_protocol_reason("undeclared_tool")
                    })?;
                    let args = match obj.get("arguments") {
                        None => Value::Object(Map::new()),
                        Some(v @ Value::Object(_)) => v.clone(),
                        Some(_) => {
                            return Err(GatewayFault::new("MALFORMED_TOOL_CALL", 502)
                                .with_tool_protocol_reason("non_object_arguments"));
                        }
                    };
                    prompt_tool_schema_rs::port::validate_prompt_tool_arguments(
                        &crate::openai::contract::escape_wire_markers(&args),
                        &crate::openai::contract::escape_wire_markers(schema),
                    )
                    .map_err(|_| {
                        GatewayFault::new("TOOL_ARGUMENT_SCHEMA_MISMATCH", 502)
                            .with_tool_protocol_reason("schema_mismatch")
                    })?;
                    let args_str = serde_json::to_string(&args).map_err(|_| {
                        GatewayFault::new("MALFORMED_TOOL_CALL", 502)
                            .with_tool_protocol_reason("invalid_json")
                    })?;
                    if calls.len() >= MAX_TOOL_CALLS_PER_TURN {
                        return Err(GatewayFault::new("TOOL_SIZE_LIMIT", 502));
                    }
                    calls.push(json!({
                        "id": format!("call_{}", random_hex(12)),
                        "type": "function",
                        "function": {
                            "name": name,
                            "arguments": args_str,
                        }
                    }));
                    tool_buf.clear();
                } else {
                    visible.push_str(line);
                }
                in_fence = None;
            } else if is_tool {
                tool_buf.push_str(line);
            } else {
                visible.push_str(line);
            }
            continue;
        }

        // Suppress hallucinated `[Caller tool result]` after real tool calls.
        if !calls.is_empty() && trimmed.starts_with(CALLER_RESULT_MARKER) {
            break;
        }

        if let Some(&first) = trimmed.as_bytes().first()
            && (first == b'`' || first == b'~')
        {
            let after_run = trimmed.trim_start_matches(char::from(first));
            let run = trimmed.len() - after_run.len();
            if run >= 3 {
                let info = after_run.trim();
                // Info strings on backtick fences cannot contain backticks (CommonMark).
                let valid_open = first == b'~' || !info.contains('`');
                if valid_open {
                    if first == b'`' && run == 3 && info == "tool_call" {
                        in_fence = Some((b'`', 3, true));
                        tool_buf.clear();
                    } else {
                        in_fence = Some((first, run, false));
                        visible.push_str(line);
                    }
                    continue;
                }
            }
        }

        visible.push_str(line);
    }

    if let Some((_, _, true)) = in_fence {
        return Err(GatewayFault::new("MALFORMED_TOOL_CALL", 502)
            .with_tool_protocol_reason("closing_fence"));
    }

    // Enforce tool_choice and parallel_tool_calls constraints (A-005).
    match tool_choice {
        ToolChoice::None => {
            if !calls.is_empty() {
                return Err(GatewayFault::new("TOOL_CHOICE_VIOLATION", 502)
                    .with_tool_protocol_reason("tool_choice_violation"));
            }
        }
        ToolChoice::Required => {
            if calls.is_empty() {
                return Err(GatewayFault::new("TOOL_CHOICE_VIOLATION", 502)
                    .with_tool_protocol_reason("tool_choice_violation"));
            }
        }
        ToolChoice::Function(expected) => {
            if calls.is_empty()
                || calls.iter().any(|c| {
                    c.get("function")
                        .and_then(|f| f.get("name"))
                        .and_then(Value::as_str)
                        != Some(expected.as_str())
                })
            {
                return Err(GatewayFault::new("TOOL_CHOICE_VIOLATION", 502)
                    .with_tool_protocol_reason("tool_choice_violation"));
            }
        }
        ToolChoice::Auto => {}
    }
    if !parallel_tool_calls && calls.len() > 1 {
        return Err(GatewayFault::new("TOOL_CHOICE_VIOLATION", 502)
            .with_tool_protocol_reason("parallel_disabled"));
    }

    Ok(ExtractedToolOutput {
        visible_text: visible.trim().to_string(),
        tool_calls: calls,
    })
}

/// Extracts tool parameter schemas by tool name from canonicalized tool declarations.
#[must_use]
pub fn collect_declared_tool_schemas(tools: &[Value]) -> BTreeMap<String, Value> {
    let mut map = BTreeMap::new();
    for tool in tools {
        if let Some(fn_obj) = tool.get("function").and_then(Value::as_object)
            && let Some(name) = fn_obj.get("name").and_then(Value::as_str)
        {
            let schema = fn_obj
                .get("parameters")
                .cloned()
                .unwrap_or_else(|| json!({ "type": "object" }));
            map.insert(name.to_string(), schema);
        }
    }
    map
}

/// Converts Chat `messages` or Responses `instructions` + `input` (including `function_call`
/// and `function_call_output` items per `A-006`) into a shared Chat-message list.
#[must_use]
pub fn build_turn_messages(raw_body: &Value) -> Vec<Value> {
    if let Some(msgs) = raw_body.get("messages").and_then(Value::as_array) {
        return msgs.clone();
    }
    let mut out = Vec::new();
    if let Some(instr) = raw_body.get("instructions").and_then(Value::as_str)
        && !instr.is_empty()
    {
        out.push(json!({ "role": "system", "content": instr }));
    }
    match raw_body.get("input") {
        Some(Value::String(s)) => out.push(json!({ "role": "user", "content": s })),
        Some(Value::Array(items)) => {
            let mut pending_tool_images: Vec<Value> = Vec::new();
            let flush_tool_images = |out: &mut Vec<Value>, imgs: &mut Vec<Value>| {
                if !imgs.is_empty() {
                    out.push(json!({
                        "role": "user",
                        "content": std::mem::take(imgs)
                    }));
                }
            };
            for item in items {
                let etype = item.get("type").and_then(Value::as_str);
                if !matches!(
                    etype,
                    Some("function_call_output" | "custom_tool_call_output")
                ) {
                    flush_tool_images(&mut out, &mut pending_tool_images);
                }
                match etype {
                    Some("reasoning") => {}
                    Some("function_call" | "custom_tool_call") => {
                        let call_id = item
                            .get("call_id")
                            .or_else(|| item.get("id"))
                            .and_then(Value::as_str)
                            .unwrap_or("");
                        let name = item.get("name").and_then(Value::as_str).unwrap_or("");
                        let call_obj = if etype == Some("custom_tool_call") {
                            let input_val = item
                                .get("input")
                                .or_else(|| item.get("arguments"))
                                .cloned()
                                .unwrap_or_else(|| Value::String(String::new()));
                            json!({
                                "id": call_id,
                                "type": "custom",
                                "custom": { "name": name, "input": input_val }
                            })
                        } else {
                            let args = match item.get("arguments") {
                                Some(Value::String(s)) => s.clone(),
                                Some(v) => serde_json::to_string(v).unwrap_or_else(|_| "{}".into()),
                                None => "{}".into(),
                            };
                            json!({
                                "id": call_id,
                                "type": "function",
                                "function": { "name": name, "arguments": args }
                            })
                        };
                        if let Some(last) = out.last_mut().and_then(Value::as_object_mut)
                            && last.get("role").and_then(Value::as_str) == Some("assistant")
                            && last.get("content").and_then(Value::as_str) == Some("")
                            && let Some(arr) =
                                last.get_mut("tool_calls").and_then(Value::as_array_mut)
                        {
                            arr.push(call_obj);
                        } else {
                            out.push(json!({
                                "role": "assistant",
                                "content": "",
                                "tool_calls": [call_obj]
                            }));
                        }
                    }
                    Some("function_call_output" | "custom_tool_call_output") => {
                        let call_id = item.get("call_id").and_then(Value::as_str).unwrap_or("");
                        let mut item_image_idx = 0usize;
                        let output = match item.get("output") {
                            Some(Value::String(s)) => s.clone(),
                            Some(Value::Array(parts)) => {
                                let mut chunks = Vec::new();
                                for p in parts {
                                    let ptype = p.get("type").and_then(Value::as_str).unwrap_or("");
                                    if ptype == "input_image" {
                                        item_image_idx += 1;
                                        pending_tool_images.push(p.clone());
                                        chunks.push(format!(
                                            "[Tool image {item_image_idx} for {call_id}]"
                                        ));
                                    } else if let Some(t) = p.get("text").and_then(Value::as_str) {
                                        chunks.push(t.to_string());
                                    } else {
                                        chunks.push(serde_json::to_string(p).unwrap_or_default());
                                    }
                                }
                                chunks.join("\n")
                            }
                            Some(v) => serde_json::to_string(v).unwrap_or_default(),
                            None => String::new(),
                        };
                        out.push(json!({
                            "role": "tool",
                            "tool_call_id": call_id,
                            "content": output
                        }));
                    }
                    Some("input_text") => {
                        let text = item.get("text").and_then(Value::as_str).unwrap_or("");
                        out.push(json!({ "role": "user", "content": text }));
                    }
                    Some("input_image" | "input_file") => {
                        out.push(json!({ "role": "user", "content": [item] }));
                    }
                    _ => {
                        let role = item.get("role").and_then(Value::as_str).unwrap_or("user");
                        let content = item
                            .get("content")
                            .or_else(|| item.get("text"))
                            .cloned()
                            .unwrap_or_else(|| Value::String(String::new()));
                        out.push(json!({ "role": role, "content": content }));
                    }
                }
            }
            flush_tool_images(&mut out, &mut pending_tool_images);
        }
        _ => {}
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bounded_json_rejects_duplicate_keys_and_extracts_validated_tool_calls() {
        assert!(parse_bounded_json(r#"{"a":1,"a":2}"#, 400).is_err());
        assert!(parse_bounded_json(r#"{"a":1,}"#, 400).is_err());
        assert!(parse_bounded_json(r#"{"a":1}{"b":2}"#, 400).is_err());

        let mut schemas = BTreeMap::new();
        schemas.insert(
            "read_file".into(),
            json!({"type": "object", "properties": {"path": {"type": "string"}}, "required": ["path"], "additionalProperties": false}),
        );
        schemas.insert(
            "list_dir".into(),
            json!({"type": "object", "properties": {}, "additionalProperties": false}),
        );
        let raw = "Checking file.\n```tool_call\n{\"name\":\"read_file\",\"arguments\":{\"path\":\"Cargo.toml\"}}\n```\n[Caller tool result]\n{\"tool_call_id\":\"fake\",\"content\":\"hallucinated\"}\n";
        let out = extract_tool_calls(raw, &schemas, &ToolChoice::Auto, true).unwrap();
        assert_eq!(out.visible_text, "Checking file.");
        assert_eq!(out.tool_calls.len(), 1);
        assert_eq!(out.tool_calls[0]["function"]["name"], json!("read_file"));

        // Invalid arguments rejected by Wave 0 validator
        let bad = "```tool_call\n{\"name\":\"read_file\",\"arguments\":{\"path\":123}}\n```\n";
        assert_eq!(
            extract_tool_calls(bad, &schemas, &ToolChoice::Auto, true)
                .unwrap_err()
                .code,
            "TOOL_ARGUMENT_SCHEMA_MISMATCH"
        );

        // A-005: enforce none, required, forced function, and parallel_tool_calls=false
        assert_eq!(
            extract_tool_calls(raw, &schemas, &ToolChoice::None, true)
                .unwrap_err()
                .code,
            "TOOL_CHOICE_VIOLATION"
        );
        assert_eq!(
            extract_tool_calls("plain text", &schemas, &ToolChoice::Required, true)
                .unwrap_err()
                .code,
            "TOOL_CHOICE_VIOLATION"
        );
        assert_eq!(
            extract_tool_calls(
                raw,
                &schemas,
                &ToolChoice::Function("list_dir".into()),
                true
            )
            .unwrap_err()
            .code,
            "TOOL_CHOICE_VIOLATION"
        );
        let two = "```tool_call\n{\"name\":\"list_dir\",\"arguments\":{}}\n```\n```tool_call\n{\"name\":\"list_dir\",\"arguments\":{}}\n```\n";
        assert_eq!(
            extract_tool_calls(two, &schemas, &ToolChoice::Auto, false)
                .unwrap_err()
                .code,
            "TOOL_CHOICE_VIOLATION"
        );
    }

    #[test]
    fn bounded_json_and_fences_handle_truncated_and_multibyte_input() {
        assert_eq!(
            parse_bounded_json(r#""\u0041é""#, 400).unwrap(),
            json!("Aé")
        );
        for bad in [r#""\u12"#, r#""\u12""#, r#""\u12é""#, r#""é"#, "é", "-"] {
            assert!(parse_bounded_json(bad, 400).is_err(), "{bad}");
        }

        let mut schemas = BTreeMap::new();
        schemas.insert(
            "list_dir".into(),
            json!({"type": "object", "properties": {}, "additionalProperties": false}),
        );
        // A `~~~` fence with a multibyte info string hides the inner tool_call example.
        let raw = "~~~é\n```tool_call\n{\"name\":\"list_dir\"}\n```\n~~~é\n~~~\nafter\n";
        let out = extract_tool_calls(raw, &schemas, &ToolChoice::Auto, true).unwrap();
        assert_eq!(out.tool_calls, [] as [Value; 0]);
        assert_eq!(
            out.visible_text,
            "~~~é\n```tool_call\n{\"name\":\"list_dir\"}\n```\n~~~é\n~~~\nafter"
        );
        let real = "é\n```tool_call\n{\"name\":\"list_dir\"}\n````\n";
        let out = extract_tool_calls(real, &schemas, &ToolChoice::Auto, true).unwrap();
        assert_eq!(out.visible_text, "é");
        assert_eq!(out.tool_calls.len(), 1);
    }
}

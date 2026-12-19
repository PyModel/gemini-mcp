//! Pure Anthropic Messages API request translation, response builders, SSE block framing,
//! and native error envelope formatting (`G-07`).

use axum::http::HeaderMap;
use axum::response::Response;
use bytes::Bytes;
use serde_json::{Map, Value, json};

use crate::gateway::error::GatewayFault;
use crate::gateway::http::{fault_response_headers, json_response_owned};
use crate::gateway::security::single_header_str;
use crate::gateway::state::{TokenTally, random_hex};
use crate::gateway::streaming_format::{SseSender, compute_unsent_suffix};
use crate::openai::contract::{
    NormalizedChatRequest, normalize_translated_chat_request_with_limits,
};
use crate::openai::models::{ExternalTier, MODEL_SPECS, resolve_anthropic_model_alias};
use crate::openai::response::TurnResult;
use crate::openai::stop_filter::parse_stop_sequences;
use crate::openai::thinking::{ReasoningOutput, ThinkingPolicy, split_think_suffix};

pub(crate) const ANTHROPIC_THINKING_SIGNATURE: &str = "gmc-sig-v1";

/// Highest subscription tiers currently routable in the active account pool.
#[derive(Debug, Clone, Copy)]
pub(crate) struct PoolTierCaps {
    pub has_ultra: bool,
    pub has_pro: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ActiveBlockKind {
    Thinking,
    Text,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct ActiveBlock {
    pub kind: ActiveBlockKind,
    pub index: usize,
}

pub(crate) struct CompiledAnthropicRequest {
    pub chat_body: Value,
    pub normalized: NormalizedChatRequest,
    pub response_model: String,
    pub include_thinking: bool,
    pub input_tokens: u64,
}

impl CompiledAnthropicRequest {
    /// Tokens `turn` used: the estimated input and its generated output, at least 1 token.
    pub(crate) fn tokens(&self, turn: &TurnResult) -> TokenTally {
        TokenTally::reported(self.input_tokens, turn)
    }
}

/// Maps an HTTP status code to the corresponding Anthropic error `type`.
#[must_use]
pub(crate) const fn anthropic_error_type(status: u16) -> &'static str {
    match status {
        401 => "authentication_error",
        403 => "permission_error",
        404 => "not_found_error",
        413 => "request_too_large",
        429 => "rate_limit_error",
        503 | 529 => "overloaded_error",
        s if s >= 500 => "api_error",
        _ => "invalid_request_error",
    }
}

/// Formats a `GatewayFault` into the native Anthropic JSON error envelope (`G-07`).
#[must_use]
pub fn anthropic_error_response(fault: &GatewayFault, retry_after_secs: Option<u64>) -> Response {
    anthropic_error_response_with_meta(fault, retry_after_secs, None)
}

#[must_use]
pub(crate) fn anthropic_error_response_with_meta(
    fault: &GatewayFault,
    retry_after_secs: Option<u64>,
    turn_meta: Option<(&str, usize, usize)>,
) -> Response {
    let status = fault.http_status();
    let err_type = anthropic_error_type(status);
    let payload = json!({
        "type": "error",
        "error": {
            "type": err_type,
            "message": fault.public_message_text(),
        }
    });
    let hdrs = fault_response_headers(fault, retry_after_secs, turn_meta);
    json_response_owned(status, &payload, &hdrs)
}

pub(crate) fn format_anthropic_sse(event: &str, data: &Value) -> String {
    match serde_json::to_string(data) {
        Ok(s) => format!("event: {event}\ndata: {s}\n\n"),
        Err(_) => String::new(),
    }
}

/// Extracts API key from either Anthropic `x-api-key` or standard `Authorization: Bearer`.
pub(crate) fn extract_anthropic_api_key(headers: &HeaderMap) -> Result<String, GatewayFault> {
    if let Some(raw) = single_header_str(headers, "x-api-key", "INVALID_API_KEY", 401)? {
        let trimmed = raw.trim();
        if !trimmed.is_empty() {
            return Ok(trimmed.to_string());
        }
    }
    if let Some(raw) = single_header_str(headers, "authorization", "INVALID_API_KEY", 401)? {
        let mut parts = raw.split_whitespace();
        if let (Some(scheme), Some(tok), None) = (parts.next(), parts.next(), parts.next())
            && scheme.eq_ignore_ascii_case("bearer")
            && !tok.is_empty()
        {
            return Ok(tok.to_string());
        }
    }
    Err(GatewayFault::new("API_KEY_REQUIRED", 401))
}

pub(crate) fn translate_anthropic_request(
    body: &Value,
    caps: PoolTierCaps,
    policy: ThinkingPolicy,
    limits: prompt_tool_schema_rs::PromptToolLimits,
) -> Result<CompiledAnthropicRequest, GatewayFault> {
    let Some(obj) = body.as_object() else {
        return Err(GatewayFault::bad_request("INVALID_JSON"));
    };
    let raw_model = obj
        .get("model")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| GatewayFault::bad_request("MODEL_REQUIRED").with_param("model"))?;
    let (raw_model, think_suffix) = split_think_suffix(raw_model)?;
    let mut resolved = resolve_anthropic_model_alias(raw_model)
        .ok_or_else(|| GatewayFault::bad_request("UNSUPPORTED_MODEL").with_param("model"))?;
    // Adaptive flagship degradation: if a Claude client requests Opus/Sonnet and the pool lacks
    // Ultra/Pro slots, degrade cleanly to the best tier the pool owns (never hard-fail Plus pools).
    if let Some(tier) = resolved.adaptive_tier {
        match tier {
            ExternalTier::Flagship if !caps.has_ultra => {
                resolved.spec = if caps.has_pro {
                    MODEL_SPECS[0] // gemini-neon
                } else {
                    MODEL_SPECS[2] // gemini-hydrogen
                };
            }
            ExternalTier::Coding if !caps.has_pro && !caps.has_ultra => {
                resolved.spec = MODEL_SPECS[2]; // gemini-hydrogen
            }
            _ => {}
        }
    }

    if let Some(mt) = obj.get("max_tokens") {
        let valid = mt.as_u64().is_some_and(|v| (1..=1_000_000).contains(&v));
        if !valid {
            return Err(GatewayFault::bad_request("INVALID_MAX_TOKENS").with_param("max_tokens"));
        }
    }

    let stream = match obj.get("stream") {
        None => false,
        Some(Value::Bool(b)) => *b,
        _ => return Err(GatewayFault::bad_request("INVALID_STREAM")),
    };

    let (body_level, mut include_thinking) = parse_anthropic_thinking(obj.get("thinking"))?;
    let output_cfg = obj.get("output_config").and_then(Value::as_object);
    let effort_level = output_cfg
        .and_then(|c| c.get("effort").and_then(Value::as_str))
        .and_then(|e| match e.trim().to_ascii_lowercase().as_str() {
            "low" => Some(1u8),
            "medium" | "high" | "xhigh" | "max" => Some(2u8),
            _ => None,
        });
    let effective_body_level = body_level.or(effort_level);
    let thinking_level = policy.resolve_level(
        think_suffix,
        effective_body_level,
        resolved.default_thinking_level,
        2,
    );
    include_thinking = include_thinking && policy.reasoning_output() == ReasoningOutput::Return;
    let stop_sequences = parse_stop_sequences(obj.get("stop_sequences"))?;

    let mut openai_messages: Vec<Value> = Vec::new();
    if let Some(sys) = obj.get("system")
        && !sys.is_null()
    {
        let sys_text = flatten_anthropic_text_or_blocks(sys)?;
        if !sys_text.trim().is_empty() {
            openai_messages.push(json!({ "role": "system", "content": sys_text }));
        }
    }

    let Some(msgs) = obj.get("messages").and_then(Value::as_array) else {
        return Err(GatewayFault::bad_request("MESSAGES_REQUIRED"));
    };
    if msgs.is_empty() {
        return Err(GatewayFault::bad_request("MESSAGES_REQUIRED"));
    }
    for msg in msgs {
        let Some(mo) = msg.as_object() else {
            return Err(GatewayFault::bad_request("INVALID_JSON"));
        };
        let role = mo.get("role").and_then(Value::as_str).unwrap_or("");
        if !matches!(role, "user" | "assistant") {
            return Err(GatewayFault::bad_request("UNSUPPORTED_ROLE"));
        }
        let content = mo
            .get("content")
            .ok_or_else(|| GatewayFault::bad_request("INVALID_MESSAGE_CONTENT"))?;
        translate_anthropic_message(role, content, &mut openai_messages)?;
    }

    let mut openai_tools = Vec::new();
    if let Some(raw_tools) = obj.get("tools")
        && !raw_tools.is_null()
    {
        let Some(arr) = raw_tools.as_array() else {
            return Err(GatewayFault::bad_request("INVALID_TOOLS"));
        };
        for item in arr {
            let Some(to) = item.as_object() else {
                return Err(GatewayFault::bad_request("INVALID_TOOLS"));
            };
            let Some(name) = to
                .get("name")
                .and_then(Value::as_str)
                .filter(|s| !s.trim().is_empty())
            else {
                return Err(GatewayFault::bad_request("INVALID_TOOLS").with_param("tools"));
            };
            let params = to
                .get("input_schema")
                .cloned()
                .unwrap_or_else(|| json!({ "type": "object", "properties": {} }));
            let mut fn_obj = Map::new();
            fn_obj.insert("name".into(), Value::String(name.to_string()));
            if let Some(desc) = to.get("description").and_then(Value::as_str) {
                fn_obj.insert("description".into(), Value::String(desc.to_string()));
            }
            fn_obj.insert("parameters".into(), params);
            openai_tools.push(json!({ "type": "function", "function": Value::Object(fn_obj) }));
        }
    }

    let (openai_tool_choice, parallel_tool_calls) =
        parse_anthropic_tool_choice(obj.get("tool_choice"))?;

    let mut chat_map = Map::new();
    chat_map.insert("model".into(), Value::String(resolved.spec.id.into()));
    chat_map.insert("messages".into(), Value::Array(openai_messages));
    chat_map.insert("stream".into(), Value::Bool(stream));
    chat_map.insert("thinking_level".into(), Value::from(thinking_level));
    chat_map.insert(
        "parallel_tool_calls".into(),
        Value::Bool(parallel_tool_calls),
    );
    if !openai_tools.is_empty() {
        chat_map.insert("tools".into(), Value::Array(openai_tools));
        if let Some(tc) = openai_tool_choice {
            chat_map.insert("tool_choice".into(), tc);
        }
    }
    if !stop_sequences.is_empty() {
        chat_map.insert(
            "stop".into(),
            Value::Array(stop_sequences.into_iter().map(Value::String).collect()),
        );
    }
    if let Some(fmt) = output_cfg
        .and_then(|c| c.get("format"))
        .and_then(Value::as_object)
        && fmt.get("type").and_then(Value::as_str) == Some("json_schema")
        && let Some(schema) = fmt.get("schema")
    {
        chat_map.insert(
            "response_format".into(),
            json!({
                "type": "json_schema",
                "json_schema": { "name": "response", "schema": schema }
            }),
        );
    }
    let chat_body = Value::Object(chat_map);
    let normalized = normalize_translated_chat_request_with_limits(&chat_body, policy, limits)?;

    let prompt_chars = crate::openai::tool_protocol::estimate_chat_prompt_utf16_chars(&chat_body);
    let input_tokens = openai_usage_rs::port::estimate_usage(&json!({
        "promptChars": prompt_chars,
        "imageCount": normalized.image_count,
        "outputBytes": 0,
    }))
    .ok()
    .and_then(|u| u.get("prompt_tokens").and_then(Value::as_u64))
    .unwrap_or(1)
    .max(1);

    Ok(CompiledAnthropicRequest {
        chat_body,
        normalized,
        response_model: raw_model.to_string(),
        include_thinking,
        input_tokens,
    })
}

/// Returns the level an Anthropic `thinking` block requests (`None` when absent) and whether
/// the client asked for thinking blocks.
fn parse_anthropic_thinking(raw: Option<&Value>) -> Result<(Option<u8>, bool), GatewayFault> {
    let Some(val) = raw.filter(|v| !v.is_null()) else {
        return Ok((None, false));
    };
    let Some(obj) = val.as_object() else {
        return Err(GatewayFault::bad_request("INVALID_THINKING_LEVEL"));
    };
    let display_omitted = obj.get("display").and_then(Value::as_str) == Some("omitted");
    match obj.get("type").and_then(Value::as_str) {
        Some("disabled") => Ok((Some(0), false)),
        Some("adaptive") => Ok((Some(2), !display_omitted)),
        Some("enabled") => {
            let level = match obj.get("budget_tokens").and_then(Value::as_u64) {
                Some(b) if b < 4096 => 1,
                _ => 2,
            };
            Ok((Some(level), !display_omitted))
        }
        _ => Err(GatewayFault::bad_request("INVALID_THINKING_LEVEL")),
    }
}

fn parse_anthropic_tool_choice(raw: Option<&Value>) -> Result<(Option<Value>, bool), GatewayFault> {
    let Some(val) = raw else {
        return Ok((None, true));
    };
    if val.is_null() {
        return Ok((None, true));
    }
    let Some(obj) = val.as_object() else {
        return Err(GatewayFault::bad_request("INVALID_TOOL_CHOICE"));
    };
    let disable_parallel = obj
        .get("disable_parallel_tool_use")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let parallel = !disable_parallel;
    let choice = match obj.get("type").and_then(Value::as_str) {
        Some("auto") => Some(Value::String("auto".into())),
        Some("any") => Some(Value::String("required".into())),
        Some("none") => Some(Value::String("none".into())),
        Some("tool") => {
            let name = obj
                .get("name")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| GatewayFault::bad_request("INVALID_TOOL_CHOICE"))?;
            Some(json!({ "type": "function", "function": { "name": name } }))
        }
        _ => return Err(GatewayFault::bad_request("INVALID_TOOL_CHOICE")),
    };
    Ok((choice, parallel))
}

fn flatten_anthropic_text_or_blocks(val: &Value) -> Result<String, GatewayFault> {
    match val {
        Value::String(s) => Ok(s.clone()),
        Value::Array(blocks) => {
            let mut parts = Vec::new();
            for blk in blocks {
                if let Some(s) = blk.as_str() {
                    parts.push(s.to_string());
                } else if let Some(bo) = blk.as_object()
                    && bo.get("type").and_then(Value::as_str) == Some("text")
                    && let Some(t) = bo.get("text").and_then(Value::as_str)
                {
                    parts.push(t.to_string());
                }
            }
            Ok(parts.join("\n"))
        }
        _ => Err(GatewayFault::bad_request("INVALID_MESSAGE_CONTENT")),
    }
}

fn translate_anthropic_document(bo: &Map<String, Value>) -> Result<Option<Value>, GatewayFault> {
    let Some(src) = bo.get("source").and_then(Value::as_object) else {
        return Ok(None);
    };
    let Some(src_type) = src.get("type").and_then(Value::as_str) else {
        return Ok(None);
    };
    match src_type {
        "base64" => {
            let (Some(mt), Some(data)) = (
                src.get("media_type").and_then(Value::as_str),
                src.get("data").and_then(Value::as_str),
            ) else {
                return Ok(None);
            };
            let fname = bo
                .get("title")
                .and_then(Value::as_str)
                .unwrap_or("document.pdf");
            Ok(Some(json!({
                "type": "file",
                "file": { "filename": fname, "file_data": format!("data:{mt};base64,{data}") }
            })))
        }
        "url" => {
            let Some(url) = src.get("url").and_then(Value::as_str) else {
                return Ok(None);
            };
            if !url.starts_with("data:") {
                return Err(GatewayFault::bad_request("UNSUPPORTED_DOCUMENT_URL")
                    .with_public_message(
                        "Remote document URLs are not supported; pass inline base64 or text document sources instead.",
                    ));
            }
            let fname = bo
                .get("title")
                .and_then(Value::as_str)
                .unwrap_or("document.pdf");
            Ok(Some(json!({
                "type": "file",
                "file": { "filename": fname, "file_data": url }
            })))
        }
        "text" => {
            let Some(data) = src.get("data").and_then(Value::as_str) else {
                return Ok(None);
            };
            let text = match bo
                .get("title")
                .and_then(Value::as_str)
                .filter(|t| !t.trim().is_empty())
            {
                Some(title) => format!("[{title}]\n{data}"),
                None => data.to_string(),
            };
            Ok(Some(json!({ "type": "text", "text": text })))
        }
        _ => Ok(None),
    }
}

fn translate_anthropic_message(
    role: &str,
    content: &Value,
    out: &mut Vec<Value>,
) -> Result<(), GatewayFault> {
    if let Some(s) = content.as_str() {
        out.push(json!({ "role": role, "content": s }));
        return Ok(());
    }
    let Some(blocks) = content.as_array() else {
        return Err(GatewayFault::bad_request("INVALID_MESSAGE_CONTENT"));
    };

    let mut content_parts: Vec<Value> = Vec::new();
    let mut assistant_calls: Vec<Value> = Vec::new();
    let mut tool_results: Vec<Value> = Vec::new();

    for blk in blocks {
        let Some(bo) = blk.as_object() else {
            continue;
        };
        match bo.get("type").and_then(Value::as_str).unwrap_or("") {
            "text" => {
                if let Some(t) = bo.get("text").and_then(Value::as_str) {
                    content_parts.push(json!({ "type": "text", "text": t }));
                }
            }
            "image" => {
                if let Some(src) = bo.get("source").and_then(Value::as_object) {
                    match src.get("type").and_then(Value::as_str) {
                        Some("base64") => {
                            if let (Some(mt), Some(data)) = (
                                src.get("media_type").and_then(Value::as_str),
                                src.get("data").and_then(Value::as_str),
                            ) {
                                content_parts.push(json!({
                                    "type": "image_url",
                                    "image_url": { "url": format!("data:{mt};base64,{data}") }
                                }));
                            }
                        }
                        Some("url") => {
                            if let Some(url) = src.get("url").and_then(Value::as_str) {
                                content_parts.push(json!({
                                    "type": "image_url",
                                    "image_url": { "url": url }
                                }));
                            }
                        }
                        _ => {}
                    }
                }
            }
            "document" => {
                if let Some(part) = translate_anthropic_document(bo)? {
                    content_parts.push(part);
                }
            }
            "tool_use" if role == "assistant" => {
                let id = bo
                    .get("id")
                    .and_then(Value::as_str)
                    .unwrap_or("toolu_unknown");
                let name = bo.get("name").and_then(Value::as_str).unwrap_or("");
                let input = bo.get("input").cloned().unwrap_or_else(|| json!({}));
                let args_str = serde_json::to_string(&input).unwrap_or_else(|_| "{}".into());
                assistant_calls.push(json!({
                    "id": id,
                    "type": "function",
                    "function": { "name": name, "arguments": args_str }
                }));
            }
            "tool_result" => {
                let id = bo
                    .get("tool_use_id")
                    .and_then(Value::as_str)
                    .unwrap_or("toolu_unknown");
                let is_err = bo.get("is_error").and_then(Value::as_bool).unwrap_or(false);
                // Preserve nested image/document blocks inside Anthropic `tool_result.content` arrays (`G-09`).
                if let Some(arr) = bo.get("content").and_then(Value::as_array) {
                    for sub in arr {
                        let Some(so) = sub.as_object() else {
                            continue;
                        };
                        match so.get("type").and_then(Value::as_str) {
                            Some("image") => {
                                if let Some(src) = so.get("source").and_then(Value::as_object) {
                                    match src.get("type").and_then(Value::as_str) {
                                        Some("base64") => {
                                            if let (Some(mt), Some(data)) = (
                                                src.get("media_type").and_then(Value::as_str),
                                                src.get("data").and_then(Value::as_str),
                                            ) {
                                                content_parts.push(json!({
                                                    "type": "image_url",
                                                    "image_url": { "url": format!("data:{mt};base64,{data}") }
                                                }));
                                            }
                                        }
                                        Some("url") => {
                                            if let Some(url) =
                                                src.get("url").and_then(Value::as_str)
                                            {
                                                content_parts.push(json!({
                                                    "type": "image_url",
                                                    "image_url": { "url": url }
                                                }));
                                            }
                                        }
                                        _ => {}
                                    }
                                }
                            }
                            Some("document") => {
                                if let Some(part) = translate_anthropic_document(so)? {
                                    content_parts.push(part);
                                }
                            }
                            _ => {}
                        }
                    }
                }
                let text = match bo.get("content") {
                    None => String::new(),
                    Some(c) => flatten_anthropic_text_or_blocks(c).unwrap_or_default(),
                };
                let body = if is_err {
                    format!("[Tool Error] {text}")
                } else {
                    text
                };
                tool_results.push(json!({
                    "role": "tool",
                    "tool_call_id": id,
                    "content": body
                }));
            }
            _ => {}
        }
    }

    if role == "assistant" {
        let mut msg = Map::new();
        msg.insert("role".into(), Value::String("assistant".into()));
        let joined_text: String = content_parts
            .iter()
            .filter_map(|p| p.get("text").and_then(Value::as_str))
            .collect::<Vec<_>>()
            .join("\n");
        msg.insert("content".into(), Value::String(joined_text));
        if !assistant_calls.is_empty() {
            msg.insert("tool_calls".into(), Value::Array(assistant_calls));
        }
        out.push(Value::Object(msg));
        return Ok(());
    }

    out.extend(tool_results);
    if !content_parts.is_empty() {
        let has_media = content_parts.iter().any(|p| {
            matches!(
                p.get("type").and_then(Value::as_str),
                Some("image_url" | "file" | "input_audio" | "video_url")
            )
        });
        if has_media {
            out.push(json!({ "role": "user", "content": content_parts }));
        } else {
            let joined: String = content_parts
                .iter()
                .filter_map(|p| p.get("text").and_then(Value::as_str))
                .collect::<Vec<_>>()
                .join("\n");
            out.push(json!({ "role": "user", "content": joined }));
        }
    }
    Ok(())
}

pub(crate) fn to_anthropic_tool_id(raw_id: &str) -> String {
    if raw_id.starts_with("toolu_") {
        raw_id.to_string()
    } else if let Some(rest) = raw_id.strip_prefix("call_") {
        format!("toolu_{rest}")
    } else {
        format!("toolu_{}", random_hex(12))
    }
}

pub(crate) fn build_anthropic_message_json(
    msg_id: &str,
    response_model: &str,
    turn: &TurnResult,
    include_thinking: bool,
    input_tokens: u64,
) -> Value {
    let mut blocks: Vec<Value> = Vec::new();
    if include_thinking
        && let Some(ref th) = turn.reasoning_content
        && !th.is_empty()
    {
        blocks.push(json!({
            "type": "thinking",
            "thinking": th,
            "signature": ANTHROPIC_THINKING_SIGNATURE,
        }));
    }
    if !turn.content.is_empty() || turn.calls.is_empty() {
        blocks.push(json!({
            "type": "text",
            "text": turn.content,
        }));
    }
    for call in &turn.calls {
        let cid = to_anthropic_tool_id(call.get("id").and_then(Value::as_str).unwrap_or(""));
        let name = call
            .pointer("/function/name")
            .and_then(Value::as_str)
            .unwrap_or("");
        let input_obj = call
            .pointer("/function/arguments")
            .and_then(Value::as_str)
            .and_then(|s| serde_json::from_str::<Value>(s).ok())
            .filter(Value::is_object)
            .unwrap_or_else(|| json!({}));
        blocks.push(json!({
            "type": "tool_use",
            "id": cid,
            "name": name,
            "input": input_obj,
        }));
    }

    let (stop_reason, stop_seq) = if !turn.calls.is_empty() {
        ("tool_use", Value::Null)
    } else if let Some(ref seq) = turn.matched_stop_sequence {
        ("stop_sequence", Value::String(seq.clone()))
    } else if turn.incomplete {
        ("max_tokens", Value::Null)
    } else {
        ("end_turn", Value::Null)
    };
    let output_tokens = turn
        .usage
        .as_ref()
        .and_then(|u| u.get("completion_tokens").and_then(Value::as_u64))
        .unwrap_or(1)
        .max(1);

    json!({
        "id": msg_id,
        "type": "message",
        "role": "assistant",
        "model": response_model,
        "content": blocks,
        "stop_reason": stop_reason,
        "stop_sequence": stop_seq,
        "usage": {
            "input_tokens": input_tokens,
            "output_tokens": output_tokens,
        }
    })
}

/// Ends a streamed message: the answer text not yet sent, each tool call as a `tool_use`
/// block, then `message_delta` with the stop reason and `message_stop`.
pub(crate) async fn finish_anthropic_stream(
    sse: &SseSender,
    active_block: &mut Option<ActiveBlock>,
    next_block_idx: &mut usize,
    emitted_text: &str,
    turn: &TurnResult,
) -> bool {
    let tail = compute_unsent_suffix(&turn.content, emitted_text);
    if !tail.is_empty() && !emit_anthropic_text(sse, active_block, next_block_idx, tail).await {
        return false;
    }
    if !close_anthropic_block(sse, active_block).await {
        return false;
    }
    for call in &turn.calls {
        let idx = *next_block_idx;
        *next_block_idx += 1;
        let cid = to_anthropic_tool_id(call.get("id").and_then(Value::as_str).unwrap_or(""));
        let name = call
            .pointer("/function/name")
            .and_then(Value::as_str)
            .unwrap_or("");
        let args_str = call
            .pointer("/function/arguments")
            .and_then(Value::as_str)
            .unwrap_or("{}");
        let start_b = format_anthropic_sse(
            "content_block_start",
            &json!({
                "type": "content_block_start",
                "index": idx,
                "content_block": { "type": "tool_use", "id": cid, "name": name, "input": {} }
            }),
        );
        let delta_b = format_anthropic_sse(
            "content_block_delta",
            &json!({
                "type": "content_block_delta",
                "index": idx,
                "delta": { "type": "input_json_delta", "partial_json": args_str }
            }),
        );
        let stop_b = format_anthropic_sse(
            "content_block_stop",
            &json!({ "type": "content_block_stop", "index": idx }),
        );
        if !sse.send(Bytes::from(start_b)).await
            || !sse.send(Bytes::from(delta_b)).await
            || !sse.send(Bytes::from(stop_b)).await
        {
            return false;
        }
    }

    let (stop_reason, stop_seq) = if !turn.calls.is_empty() {
        ("tool_use", Value::Null)
    } else if let Some(ref seq) = turn.matched_stop_sequence {
        ("stop_sequence", Value::String(seq.clone()))
    } else if turn.incomplete {
        ("max_tokens", Value::Null)
    } else {
        ("end_turn", Value::Null)
    };
    let output_tokens = turn
        .usage
        .as_ref()
        .and_then(|u| u.get("completion_tokens").and_then(Value::as_u64))
        .unwrap_or(1)
        .max(1);
    let md = format_anthropic_sse(
        "message_delta",
        &json!({
            "type": "message_delta",
            "delta": { "stop_reason": stop_reason, "stop_sequence": stop_seq },
            "usage": { "output_tokens": output_tokens }
        }),
    );
    let ms_ev = format_anthropic_sse("message_stop", &json!({ "type": "message_stop" }));
    sse.send(Bytes::from(md)).await && sse.send(Bytes::from(ms_ev)).await
}

pub(crate) async fn close_anthropic_block(
    sse: &SseSender,
    active_block: &mut Option<ActiveBlock>,
) -> bool {
    let Some(blk) = active_block.take() else {
        return true;
    };
    if blk.kind == ActiveBlockKind::Thinking {
        let sig = format_anthropic_sse(
            "content_block_delta",
            &json!({
                "type": "content_block_delta",
                "index": blk.index,
                "delta": { "type": "signature_delta", "signature": ANTHROPIC_THINKING_SIGNATURE }
            }),
        );
        if !sse.send(Bytes::from(sig)).await {
            return false;
        }
    }
    let stop = format_anthropic_sse(
        "content_block_stop",
        &json!({ "type": "content_block_stop", "index": blk.index }),
    );
    sse.send(Bytes::from(stop)).await
}

pub(crate) async fn emit_anthropic_thinking(
    sse: &SseSender,
    active_block: &mut Option<ActiveBlock>,
    next_idx: &mut usize,
    delta: &str,
) -> bool {
    if active_block.map(|b| b.kind) != Some(ActiveBlockKind::Thinking) {
        if !close_anthropic_block(sse, active_block).await {
            return false;
        }
        let idx = *next_idx;
        *next_idx += 1;
        *active_block = Some(ActiveBlock {
            kind: ActiveBlockKind::Thinking,
            index: idx,
        });
        let start = format_anthropic_sse(
            "content_block_start",
            &json!({
                "type": "content_block_start",
                "index": idx,
                "content_block": { "type": "thinking", "thinking": "" }
            }),
        );
        if !sse.send(Bytes::from(start)).await {
            return false;
        }
    }
    let idx = active_block.map_or(0, |b| b.index);
    let d = format_anthropic_sse(
        "content_block_delta",
        &json!({
            "type": "content_block_delta",
            "index": idx,
            "delta": { "type": "thinking_delta", "thinking": delta }
        }),
    );
    sse.send(Bytes::from(d)).await
}

pub(crate) async fn emit_anthropic_text(
    sse: &SseSender,
    active_block: &mut Option<ActiveBlock>,
    next_idx: &mut usize,
    delta: &str,
) -> bool {
    if active_block.map(|b| b.kind) != Some(ActiveBlockKind::Text) {
        if !close_anthropic_block(sse, active_block).await {
            return false;
        }
        let idx = *next_idx;
        *next_idx += 1;
        *active_block = Some(ActiveBlock {
            kind: ActiveBlockKind::Text,
            index: idx,
        });
        let start = format_anthropic_sse(
            "content_block_start",
            &json!({
                "type": "content_block_start",
                "index": idx,
                "content_block": { "type": "text", "text": "" }
            }),
        );
        if !sse.send(Bytes::from(start)).await {
            return false;
        }
    }
    let idx = active_block.map_or(0, |b| b.index);
    let d = format_anthropic_sse(
        "content_block_delta",
        &json!({
            "type": "content_block_delta",
            "index": idx,
            "delta": { "type": "text_delta", "text": delta }
        }),
    );
    sse.send(Bytes::from(d)).await
}

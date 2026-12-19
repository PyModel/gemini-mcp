//! Pure Gemini / Vertex AI REST request & response codec (`:generateContent`,
//! `:streamGenerateContent?alt=sse`, `:countTokens`, `GET /v1beta/models`) (`G-08`).
//!
//! Handles `functionResponse` inside `role: "model"` turns, mixed `functionCall` +
//! `functionResponse` splitting, `inlineData`/`fileData`/nested `functionResponse.parts`
//! multimodal extraction, `thinkingConfig`, and `stopSequences`.

use std::collections::HashSet;

use axum::http::HeaderMap;
use axum::response::Response;
use serde_json::{Map, Value, json};

use crate::gateway::error::GatewayFault;
use crate::gateway::http::{fault_response_headers, json_response_owned};
use crate::gateway::security::single_header_str;
use crate::gateway::state::TokenTally;
use crate::openai::contract::{
    NormalizedChatRequest, normalize_translated_chat_request_with_limits,
};
use crate::openai::models::{ModelSpec, resolve_native_model_alias};
use crate::openai::response::TurnResult;
use crate::openai::stop_filter::parse_stop_sequences;
use crate::openai::thinking::{ReasoningOutput, ThinkingPolicy, split_think_suffix};
use crate::wire::proxy::percent_decode;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum VertexAction {
    GenerateContent,
    StreamGenerateContent,
    CountTokens,
}

#[derive(Debug, Clone)]
pub(crate) struct ParsedVertexRoute {
    pub raw_model: String,
    pub action: VertexAction,
}

/// Parses both Google Gemini (`/v1beta/models/<model>:<action>`) and Vertex AI
/// (`/v1/projects/<p>/locations/<l>/publishers/google/models/<model>:<action>`) paths (`G-08`).
#[must_use]
pub(crate) fn parse_vertex_route(path: &str) -> Option<ParsedVertexRoute> {
    let tail = path.strip_prefix("/v1beta/models/").or_else(|| {
        let rest = path.strip_prefix("/v1/projects/")?;
        rest.split_once("/publishers/google/models/")
            .map(|(_, model_path)| model_path)
    })?;
    let (raw_model, action_str) = tail.rsplit_once(':')?;
    if raw_model.is_empty() || raw_model.contains('/') {
        return None;
    }
    let model = percent_decode(raw_model);
    if model.is_empty() || model.contains('/') {
        return None;
    }
    let action = match action_str {
        "generateContent" => VertexAction::GenerateContent,
        "streamGenerateContent" => VertexAction::StreamGenerateContent,
        "countTokens" => VertexAction::CountTokens,
        _ => return None,
    };
    Some(ParsedVertexRoute {
        raw_model: model,
        action,
    })
}

/// Extracts API key from `x-goog-api-key`, `Authorization: Bearer`, or `?key=...`.
pub(crate) fn extract_vertex_api_key(
    headers: &HeaderMap,
    query: Option<&str>,
) -> Result<String, GatewayFault> {
    if let Some(raw) = single_header_str(headers, "x-goog-api-key", "INVALID_API_KEY", 401)? {
        let t = raw.trim();
        if !t.is_empty() {
            return Ok(t.to_string());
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
    if let Some(q) = query {
        for (k, v) in url::form_urlencoded::parse(q.as_bytes()) {
            if k == "key" && !v.trim().is_empty() {
                return Ok(v.trim().to_string());
            }
        }
    }
    Err(GatewayFault::new("API_KEY_REQUIRED", 401))
}

/// The Google/Vertex AI JSON error envelope for `fault`, also sent as an in-stream SSE event.
#[must_use]
pub fn vertex_error_json(fault: &GatewayFault) -> Value {
    let status = fault.http_status();
    let status_name = match status {
        400 | 413 => "INVALID_ARGUMENT",
        401 => "UNAUTHENTICATED",
        403 => "PERMISSION_DENIED",
        404 => "NOT_FOUND",
        409 => "ABORTED",
        429 => "RESOURCE_EXHAUSTED",
        499 => "CANCELLED",
        502 | 503 => "UNAVAILABLE",
        504 => "DEADLINE_EXCEEDED",
        _ => "INTERNAL",
    };
    json!({
        "error": {
            "code": status,
            "message": fault.public_message_text(),
            "status": status_name,
        }
    })
}

/// Formats a `GatewayFault` into the Google/Vertex AI JSON error envelope (`G-08`).
#[must_use]
pub fn vertex_error_response(fault: &GatewayFault, retry_after_secs: Option<u64>) -> Response {
    vertex_error_response_with_meta(fault, retry_after_secs, None)
}

#[must_use]
pub(crate) fn vertex_error_response_with_meta(
    fault: &GatewayFault,
    retry_after_secs: Option<u64>,
    turn_meta: Option<(&str, usize, usize)>,
) -> Response {
    let status = fault.http_status();
    let payload = vertex_error_json(fault);
    let hdrs = fault_response_headers(fault, retry_after_secs, turn_meta);
    json_response_owned(status, &payload, &hdrs)
}

const DEFAULT_VERTEX_OUTPUT_TOKEN_LIMIT: u64 = 65_536;

#[must_use]
pub(crate) fn vertex_model_json(id: &str, spec: &ModelSpec) -> Value {
    json!({
        "name": format!("models/{id}"),
        "baseModelId": spec.id,
        "displayName": id,
        "supportedGenerationMethods": ["generateContent", "streamGenerateContent", "countTokens"],
        "inputTokenLimit": spec.context_window,
        "outputTokenLimit": DEFAULT_VERTEX_OUTPUT_TOKEN_LIMIT,
    })
}

#[must_use]
pub(crate) fn vertex_models_list_json(
    specs: &[&ModelSpec],
    aliases: &[(String, &'static ModelSpec)],
) -> Value {
    let mut models: Vec<Value> = specs.iter().map(|s| vertex_model_json(s.id, s)).collect();
    models.extend(aliases.iter().map(|(id, spec)| vertex_model_json(id, spec)));
    json!({ "models": models })
}

pub(crate) struct CompiledVertexRequest {
    pub chat_body: Value,
    pub normalized: NormalizedChatRequest,
    pub response_model: String,
    pub include_thoughts: bool,
    pub input_tokens: u64,
}

impl CompiledVertexRequest {
    /// Tokens `turn` used: the estimated input and its generated output, at least 1 token.
    pub(crate) fn tokens(&self, turn: &TurnResult) -> TokenTally {
        TokenTally::reported(self.input_tokens, turn)
    }
}

pub(crate) fn translate_vertex_request(
    raw_model: &str,
    body: &Value,
    stream: bool,
    policy: ThinkingPolicy,
    limits: prompt_tool_schema_rs::PromptToolLimits,
) -> Result<CompiledVertexRequest, GatewayFault> {
    let Some(obj) = body.as_object() else {
        return Err(GatewayFault::bad_request("INVALID_JSON"));
    };
    let (raw_model, think_suffix) = split_think_suffix(raw_model)?;
    let resolved = resolve_native_model_alias(raw_model)
        .ok_or_else(|| GatewayFault::bad_request("UNSUPPORTED_MODEL").with_param("model"))?;

    let mut messages: Vec<Value> = Vec::new();
    if let Some(sys) = obj
        .get("systemInstruction")
        .or_else(|| obj.get("system_instruction"))
    {
        let sys_txt = extract_vertex_text(sys);
        if !sys_txt.trim().is_empty() {
            messages.push(json!({ "role": "system", "content": sys_txt }));
        }
    }

    let Some(contents) = obj.get("contents").and_then(Value::as_array) else {
        return Err(GatewayFault::bad_request("MESSAGES_REQUIRED"));
    };
    if contents.is_empty() {
        return Err(GatewayFault::bad_request("MESSAGES_REQUIRED"));
    }
    let mut used_ids: HashSet<String> = contents
        .iter()
        .filter_map(|e| e.get("parts").and_then(Value::as_array))
        .flatten()
        .filter_map(Value::as_object)
        .filter_map(|po| {
            po.get("functionCall")
                .or_else(|| po.get("function_call"))
                .or_else(|| po.get("functionResponse"))
                .or_else(|| po.get("function_response"))
                .and_then(|v| v.get("id"))
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
        })
        .collect();
    let mut pending_calls: Vec<(String, String, bool)> = Vec::new();
    let mut next_call_seq = 0usize;
    for entry in contents {
        translate_vertex_content_turn(
            entry,
            &mut pending_calls,
            &mut used_ids,
            &mut next_call_seq,
            &mut messages,
        )?;
    }

    let gen_cfg = obj
        .get("generationConfig")
        .or_else(|| obj.get("generation_config"))
        .and_then(Value::as_object);
    let stop_sequences = parse_stop_sequences(
        gen_cfg.and_then(|g| g.get("stopSequences").or_else(|| g.get("stop_sequences"))),
    )?;
    let thinking_cfg = gen_cfg
        .and_then(|g| g.get("thinkingConfig").or_else(|| g.get("thinking_config")))
        .and_then(Value::as_object);
    let include_thoughts = thinking_cfg
        .and_then(|t| {
            t.get("includeThoughts")
                .or_else(|| t.get("include_thoughts"))
        })
        .and_then(Value::as_bool)
        .unwrap_or(false)
        && policy.reasoning_output() == ReasoningOutput::Return;
    let level_from_name = thinking_cfg
        .and_then(|t| t.get("thinkingLevel").or_else(|| t.get("thinking_level")))
        .and_then(Value::as_str)
        .and_then(|s| match s.trim().to_ascii_lowercase().as_str() {
            "none" | "off" => Some(0u8),
            "minimal" | "low" => Some(1u8),
            "medium" | "high" | "xhigh" => Some(2u8),
            _ => None,
        });
    let budget_level = thinking_cfg
        .and_then(|t| t.get("thinkingBudget").or_else(|| t.get("thinking_budget")))
        .and_then(Value::as_u64)
        .map(|budget| match budget {
            0 => 0,
            b if b < 4096 => 1,
            _ => 2,
        })
        .or(level_from_name);
    let thinking_level = policy.resolve_level(
        think_suffix,
        budget_level,
        resolved.default_thinking_level,
        2,
    );

    let mut openai_tools: Vec<Value> = Vec::new();
    if let Some(tools) = obj.get("tools").and_then(Value::as_array) {
        for group in tools {
            if let Some(decls) = group
                .get("functionDeclarations")
                .or_else(|| group.get("function_declarations"))
                .and_then(Value::as_array)
            {
                for d in decls {
                    let Some(name) = d.get("name").and_then(Value::as_str) else {
                        continue;
                    };
                    let mut fn_obj = Map::new();
                    fn_obj.insert("name".into(), Value::String(name.to_string()));
                    if let Some(desc) = d.get("description").and_then(Value::as_str) {
                        fn_obj.insert("description".into(), Value::String(desc.to_string()));
                    }
                    let params = if let Some(raw_js) = d
                        .get("parametersJsonSchema")
                        .or_else(|| d.get("parameters_json_schema"))
                    {
                        raw_js.clone()
                    } else {
                        let p = d
                            .get("parameters")
                            .cloned()
                            .unwrap_or_else(|| json!({ "type": "object", "properties": {} }));
                        normalize_vertex_schema_types(&p)
                    };
                    fn_obj.insert("parameters".into(), params);
                    openai_tools
                        .push(json!({ "type": "function", "function": Value::Object(fn_obj) }));
                }
            }
        }
    }

    let tool_choice = obj
        .get("toolConfig")
        .or_else(|| obj.get("tool_config"))
        .and_then(|tc| {
            tc.get("functionCallingConfig")
                .or_else(|| tc.get("function_calling_config"))
        })
        .map(|fc| {
            match fc
                .get("mode")
                .and_then(Value::as_str)
                .map(str::to_ascii_uppercase)
                .as_deref()
            {
                Some("NONE") => Value::String("none".into()),
                Some("ANY") => {
                    let allowed = fc
                        .get("allowedFunctionNames")
                        .or_else(|| fc.get("allowed_function_names"))
                        .and_then(Value::as_array);
                    if let Some(arr) = allowed {
                        let names: Vec<&str> = arr.iter().filter_map(Value::as_str).collect();
                        match names.as_slice() {
                            [only] => json!({ "type": "function", "function": { "name": only } }),
                            many if !many.is_empty() => json!({
                                "type": "allowed_tools",
                                "allowed_tools": {
                                    "mode": "required",
                                    "tools": many.iter().map(|n| json!({ "type": "function", "function": { "name": n } })).collect::<Vec<_>>()
                                }
                            }),
                            _ => Value::String("required".into()),
                        }
                    } else {
                        Value::String("required".into())
                    }
                }
                _ => Value::String("auto".into()),
            }
        });

    let mut chat_map = Map::new();
    chat_map.insert("model".into(), Value::String(resolved.spec.id.into()));
    chat_map.insert("messages".into(), Value::Array(messages));
    chat_map.insert("stream".into(), Value::Bool(stream));
    chat_map.insert("thinking_level".into(), Value::from(thinking_level));
    if !openai_tools.is_empty() {
        chat_map.insert("tools".into(), Value::Array(openai_tools));
        if let Some(tc) = tool_choice {
            chat_map.insert("tool_choice".into(), tc);
        }
    }
    if !stop_sequences.is_empty() {
        chat_map.insert(
            "stop".into(),
            Value::Array(stop_sequences.into_iter().map(Value::String).collect()),
        );
    }
    if let Some(g) = gen_cfg {
        let resp_mime = g
            .get("responseMimeType")
            .or_else(|| g.get("response_mime_type"))
            .and_then(Value::as_str)
            .map(|s| s.trim().to_ascii_lowercase());
        if let Some(js) = g
            .get("responseJsonSchema")
            .or_else(|| g.get("response_json_schema"))
        {
            chat_map.insert(
                "response_format".into(),
                json!({ "type": "json_schema", "json_schema": { "name": "response", "schema": js } }),
            );
        } else if let Some(rs) = g.get("responseSchema").or_else(|| g.get("response_schema")) {
            chat_map.insert(
                "response_format".into(),
                json!({
                    "type": "json_schema",
                    "json_schema": { "name": "response", "schema": normalize_vertex_schema_types(rs) }
                }),
            );
        } else if resp_mime.as_deref() == Some("application/json") {
            chat_map.insert("response_format".into(), json!({ "type": "json_object" }));
        }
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

    Ok(CompiledVertexRequest {
        chat_body,
        normalized,
        response_model: resolved.spec.id.to_string(),
        include_thoughts,
        input_tokens,
    })
}

/// Converts Vertex uppercase schema types (`OBJECT`, `STRING`, `INTEGER`, `NUMBER`, `BOOLEAN`, `ARRAY`)
/// into standard JSON Schema lowercase types expected by `prompt-tool-schema-rs`.
fn normalize_vertex_schema_types(v: &Value) -> Value {
    let Value::Object(map) = v else {
        return v.clone();
    };
    let mut out = Map::new();
    for (k, val) in map {
        match k.as_str() {
            "propertyOrdering" | "property_ordering" => {}
            "type" => {
                if let Some(s) = val.as_str() {
                    out.insert(k.clone(), Value::String(s.to_ascii_lowercase()));
                } else if let Some(arr) = val.as_array() {
                    let lowered = arr
                        .iter()
                        .map(|item| match item.as_str() {
                            Some(s) => Value::String(s.to_ascii_lowercase()),
                            None => item.clone(),
                        })
                        .collect();
                    out.insert(k.clone(), Value::Array(lowered));
                } else {
                    out.insert(k.clone(), val.clone());
                }
            }
            "properties" | "$defs" | "definitions" | "patternProperties" => {
                if let Some(props) = val.as_object() {
                    let mapped = props
                        .iter()
                        .map(|(pk, pv)| (pk.clone(), normalize_vertex_schema_types(pv)))
                        .collect();
                    out.insert(k.clone(), Value::Object(mapped));
                } else {
                    out.insert(k.clone(), val.clone());
                }
            }
            "additionalProperties" | "additionalItems" | "not" => {
                out.insert(k.clone(), normalize_vertex_schema_types(val));
            }
            "items" => {
                if let Some(arr) = val.as_array() {
                    out.insert(
                        k.clone(),
                        Value::Array(arr.iter().map(normalize_vertex_schema_types).collect()),
                    );
                } else {
                    out.insert(k.clone(), normalize_vertex_schema_types(val));
                }
            }
            "prefixItems" | "anyOf" | "oneOf" | "allOf" => {
                if let Some(arr) = val.as_array() {
                    out.insert(
                        k.clone(),
                        Value::Array(arr.iter().map(normalize_vertex_schema_types).collect()),
                    );
                } else {
                    out.insert(k.clone(), val.clone());
                }
            }
            _ => {
                out.insert(k.clone(), val.clone());
            }
        }
    }
    Value::Object(out)
}

fn extract_vertex_text(val: &Value) -> String {
    if let Some(s) = val.as_str() {
        return s.to_string();
    }
    if let Some(parts) = val.get("parts").and_then(Value::as_array) {
        return parts
            .iter()
            .filter_map(|p| p.get("text").and_then(Value::as_str))
            .collect::<Vec<_>>()
            .join("\n");
    }
    String::new()
}

fn vertex_audio_format_for_mime(mime: &str) -> Option<&'static str> {
    match mime {
        "audio/mpeg" | "audio/mp3" => Some("mp3"),
        "audio/wav" | "audio/x-wav" => Some("wav"),
        "audio/mp4" | "audio/m4a" | "audio/x-m4a" => Some("m4a"),
        "audio/aac" => Some("aac"),
        "audio/ogg" | "audio/opus" => Some("ogg"),
        "audio/flac" => Some("flac"),
        "audio/webm" => Some("webm"),
        _ => None,
    }
}

fn vertex_media_part_to_openai(part: &Map<String, Value>) -> Result<Option<Value>, GatewayFault> {
    if let Some(inline) = part
        .get("inlineData")
        .or_else(|| part.get("inline_data"))
        .and_then(Value::as_object)
        && let Some(data) = inline.get("data").and_then(Value::as_str)
    {
        let mime = inline
            .get("mimeType")
            .or_else(|| inline.get("mime_type"))
            .and_then(Value::as_str)
            .unwrap_or("image/png")
            .trim()
            .to_ascii_lowercase();
        if mime == "application/pdf" {
            return Ok(Some(json!({
                "type": "file",
                "file": { "filename": "document.pdf", "file_data": format!("data:application/pdf;base64,{data}") }
            })));
        }
        if let Some(fmt) = vertex_audio_format_for_mime(&mime) {
            return Ok(Some(json!({
                "type": "input_audio",
                "input_audio": { "data": data, "format": fmt }
            })));
        }
        if mime.starts_with("video/") {
            return Ok(Some(json!({
                "type": "video_url",
                "video_url": { "url": format!("data:{mime};base64,{data}") }
            })));
        }
        return Ok(Some(json!({
            "type": "image_url",
            "image_url": { "url": format!("data:{mime};base64,{data}") }
        })));
    }
    if let Some(fdata) = part
        .get("fileData")
        .or_else(|| part.get("file_data"))
        .and_then(Value::as_object)
        && let Some(uri) = fdata
            .get("fileUri")
            .or_else(|| fdata.get("file_uri"))
            .and_then(Value::as_str)
    {
        let mime = fdata
            .get("mimeType")
            .or_else(|| fdata.get("mime_type"))
            .and_then(Value::as_str)
            .unwrap_or("application/pdf")
            .trim()
            .to_ascii_lowercase();
        if mime == "application/pdf" {
            if !uri.starts_with("data:") {
                return Err(GatewayFault::bad_request("UNSUPPORTED_DOCUMENT_URL")
                    .with_public_message(
                        "Remote document URLs are not supported; pass inlineData or a data: URI instead.",
                    ));
            }
            return Ok(Some(json!({
                "type": "file",
                "file": { "filename": "document.pdf", "file_data": uri }
            })));
        }
        if mime.starts_with("video/") {
            if !uri.starts_with("data:") {
                return Err(GatewayFault::bad_request("UNSUPPORTED_VIDEO_URL")
                    .with_public_message(
                        "Remote video URLs are not supported; pass inlineData or a data: URI instead.",
                    ));
            }
            return Ok(Some(json!({
                "type": "video_url",
                "video_url": { "url": uri }
            })));
        }
        if let Some(fmt) = vertex_audio_format_for_mime(&mime) {
            if let Some((header, b64)) = uri.strip_prefix("data:").and_then(|s| s.split_once(',')) {
                if !header.ends_with(";base64") || b64.is_empty() {
                    return Err(GatewayFault::bad_request("INVALID_AUDIO_DATA")
                        .with_public_message(
                            "Audio data URIs must use base64 encoding (data:<mime>;base64,<data>).",
                        ));
                }
                return Ok(Some(json!({
                    "type": "input_audio",
                    "input_audio": { "data": b64, "format": fmt }
                })));
            }
            if uri.starts_with("data:") {
                return Err(
                    GatewayFault::bad_request("INVALID_AUDIO_DATA").with_public_message(
                        "Audio data URIs must use base64 encoding (data:<mime>;base64,<data>).",
                    ),
                );
            }
            return Err(GatewayFault::bad_request("UNSUPPORTED_AUDIO_URL")
                .with_public_message(
                    "Remote audio URLs are not supported; pass inlineData or a base64 data: URI instead.",
                ));
        }
        return Ok(Some(
            json!({ "type": "image_url", "image_url": { "url": uri } }),
        ));
    }
    Ok(None)
}

/// Splits Vertex `contents` turns cleanly, including `agy`-style `functionResponse` parts sent
/// inside `role: "model"` turns or mixed alongside `functionCall` parts (`G-08`).
fn translate_vertex_content_turn(
    entry: &Value,
    pending_calls: &mut Vec<(String, String, bool)>,
    used_ids: &mut HashSet<String>,
    next_call_seq: &mut usize,
    out: &mut Vec<Value>,
) -> Result<(), GatewayFault> {
    let Some(eo) = entry.as_object() else {
        return Err(GatewayFault::bad_request("INVALID_JSON"));
    };
    let raw_role = eo.get("role").and_then(Value::as_str).unwrap_or("user");
    let parts = eo
        .get("parts")
        .and_then(Value::as_array)
        .map_or(&[][..], Vec::as_slice);

    let mut content_parts: Vec<Value> = Vec::new();
    let mut fn_calls: Vec<Value> = Vec::new();
    let mut fn_responses: Vec<Value> = Vec::new();
    let mut extra_media: Vec<Value> = Vec::new();

    for p in parts {
        let Some(po) = p.as_object() else {
            continue;
        };
        if po.get("thought").and_then(Value::as_bool) == Some(true) {
            continue;
        }
        if let Some(fc) = po
            .get("functionCall")
            .or_else(|| po.get("function_call"))
            .and_then(Value::as_object)
        {
            let name = fc.get("name").and_then(Value::as_str).unwrap_or("");
            let id = if let Some(explicit) = fc
                .get("id")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
            {
                explicit.to_string()
            } else {
                loop {
                    let candidate = format!("call_vtx_{}", *next_call_seq);
                    *next_call_seq = next_call_seq.saturating_add(1);
                    if used_ids.insert(candidate.clone()) {
                        break candidate;
                    }
                }
            };
            pending_calls.push((id.clone(), name.to_string(), false));
            let args = fc.get("args").cloned().unwrap_or_else(|| json!({}));
            let args_s = serde_json::to_string(&args).unwrap_or_else(|_| "{}".into());
            fn_calls.push(json!({
                "id": id,
                "type": "function",
                "function": { "name": name, "arguments": args_s }
            }));
            continue;
        }
        if let Some(fr) = po
            .get("functionResponse")
            .or_else(|| po.get("function_response"))
            .and_then(Value::as_object)
        {
            let name = fr.get("name").and_then(Value::as_str).unwrap_or("");
            let id = match fr
                .get("id")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
            {
                Some(explicit) => {
                    if let Some(slot) = pending_calls
                        .iter_mut()
                        .find(|(cid, _, used)| !*used && cid == explicit)
                    {
                        slot.2 = true;
                    }
                    explicit.to_string()
                }
                None => {
                    if let Some(slot) = pending_calls
                        .iter_mut()
                        .find(|(_, cname, used)| !*used && cname == name)
                    {
                        slot.2 = true;
                        slot.0.clone()
                    } else if !name.is_empty() {
                        name.to_string()
                    } else {
                        "call_vtx".to_string()
                    }
                }
            };
            let resp_val = fr.get("response").cloned().unwrap_or_else(|| json!({}));
            let body = serde_json::to_string(&resp_val).unwrap_or_else(|_| "{}".into());
            fn_responses.push(json!({
                "role": "tool",
                "tool_call_id": id,
                "content": body
            }));
            if let Some(sub_parts) = fr.get("parts").and_then(Value::as_array) {
                for sp in sub_parts {
                    if let Some(spo) = sp.as_object()
                        && let Some(m) = vertex_media_part_to_openai(spo)?
                    {
                        extra_media.push(m);
                    }
                }
            }
            continue;
        }
        if let Some(m) = vertex_media_part_to_openai(po)? {
            content_parts.push(m);
            continue;
        }
        if let Some(txt) = po.get("text").and_then(Value::as_str) {
            content_parts.push(json!({ "type": "text", "text": txt }));
        }
    }

    if raw_role == "model" {
        if !content_parts.is_empty() || !fn_calls.is_empty() {
            let mut msg = Map::new();
            msg.insert("role".into(), Value::String("assistant".into()));
            let joined: String = content_parts
                .iter()
                .filter_map(|p| p.get("text").and_then(Value::as_str))
                .collect::<Vec<_>>()
                .join("\n");
            msg.insert("content".into(), Value::String(joined));
            if !fn_calls.is_empty() {
                msg.insert("tool_calls".into(), Value::Array(fn_calls));
            }
            out.push(Value::Object(msg));
        }
        // Any `functionResponse` embedded inside a `role: "model"` turn splits cleanly into `"tool"` messages.
        out.extend(fn_responses);
        if !extra_media.is_empty() {
            out.push(json!({ "role": "user", "content": extra_media }));
        }
        return Ok(());
    }

    out.extend(fn_responses);
    content_parts.extend(extra_media);
    if !content_parts.is_empty() {
        let has_media = content_parts
            .iter()
            .any(|p| p.get("type").and_then(Value::as_str) != Some("text"));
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

/// Builds Vertex `usageMetadata`, splitting `thoughtsTokenCount` out of `completion_tokens` so
/// `promptTokenCount + candidatesTokenCount + thoughtsTokenCount == totalTokenCount`.
#[must_use]
pub(crate) fn build_vertex_usage_metadata(input_tokens: u64, turn: &TurnResult) -> Value {
    let total_out = turn
        .usage
        .as_ref()
        .and_then(|u| u.get("completion_tokens").and_then(Value::as_u64))
        .unwrap_or(1)
        .max(1);
    let raw_thoughts = turn
        .reasoning_content
        .as_deref()
        .filter(|r| !r.is_empty())
        .and_then(|r| {
            openai_usage_rs::port::estimate_usage(&json!({ "outputBytes": r.len() })).ok()
        })
        .and_then(|u| u.get("completion_tokens").and_then(Value::as_u64))
        .unwrap_or(0);
    let has_candidate = !turn.content.is_empty() || !turn.calls.is_empty();
    let max_thoughts = if has_candidate && total_out > 1 {
        total_out.saturating_sub(1)
    } else {
        total_out
    };
    let thoughts_toks = raw_thoughts.min(max_thoughts);
    let candidates_toks = total_out.saturating_sub(thoughts_toks);
    let mut meta = json!({
        "promptTokenCount": input_tokens,
        "candidatesTokenCount": candidates_toks,
        "totalTokenCount": input_tokens.saturating_add(total_out),
    });
    if thoughts_toks > 0
        && let Some(u) = meta.as_object_mut()
    {
        u.insert("thoughtsTokenCount".into(), Value::from(thoughts_toks));
    }
    meta
}

/// Builds a Vertex/Gemini `:generateContent` JSON response payload (`G-08`).
#[must_use]
pub(crate) fn build_vertex_generate_json(
    response_model: &str,
    turn: &TurnResult,
    include_thoughts: bool,
    input_tokens: u64,
) -> Value {
    let mut parts: Vec<Value> = Vec::new();
    if include_thoughts
        && let Some(ref th) = turn.reasoning_content
        && !th.is_empty()
    {
        parts.push(json!({ "thought": true, "text": th }));
    }
    if !turn.content.is_empty() || turn.calls.is_empty() {
        parts.push(json!({ "text": turn.content }));
    }
    for call in &turn.calls {
        let cid = call.get("id").and_then(Value::as_str).unwrap_or("");
        let name = call
            .pointer("/function/name")
            .and_then(Value::as_str)
            .unwrap_or("");
        let args = call
            .pointer("/function/arguments")
            .and_then(Value::as_str)
            .and_then(|s| serde_json::from_str::<Value>(s).ok())
            .filter(Value::is_object)
            .unwrap_or_else(|| json!({}));
        parts.push(json!({
            "functionCall": { "id": cid, "name": name, "args": args }
        }));
    }
    let finish_reason = if turn.incomplete { "OTHER" } else { "STOP" };
    let usage_meta = build_vertex_usage_metadata(input_tokens, turn);
    json!({
        "candidates": [{
            "index": 0,
            "content": { "role": "model", "parts": parts },
            "finishReason": finish_reason
        }],
        "usageMetadata": usage_meta,
        "modelVersion": response_model
    })
}

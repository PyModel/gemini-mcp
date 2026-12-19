//! `OpenAI` Chat Completions, Responses, and Image Generation request normalization & validation.
//! Reuses `openai_usage_rs::port` and `prompt_tool_schema_rs::port` with internal `$object`
//! wire-marker escaping.

use std::collections::BTreeMap;

use prompt_tool_schema_rs::PromptToolLimits;
use serde_json::{Map, Value};

use crate::gateway::error::GatewayFault;
pub use crate::openai::contract_compat::{DisclosureFlags, ImageQuality};
use crate::openai::contract_compat::{parse_image_quality, validate_compat_fields};
use crate::openai::models::{
    ModelSpec, has_youtube_url_in_user_content, is_native_search_allowed,
    is_native_youtube_allowed, resolve_native_model_alias,
};
use crate::openai::stop_filter::parse_stop_sequences;
pub use crate::openai::structured_output::{
    StructuredOutputSpec, build_structured_output_instruction, validate_structured_output_text,
};
use crate::openai::structured_output::{validate_chat_response_format, validate_responses_text};
use crate::openai::thinking::{
    ReasoningOutput, ThinkingPolicy, resolve_openai_thinking, split_think_suffix,
};
use crate::openai::tool_namespaces::{
    NamespaceIdentity, flatten_responses_tools, validate_chat_tool_pairing,
    validate_responses_tool_pairing,
};

const MAX_MESSAGES: usize = 8192;
const MAX_IMAGE_GEN_PROMPT_BYTES: usize = 32 * 1024;
const IMAGE_GEN_ASPECT_RATIOS: &[&str] = &[
    "1:1", "16:9", "9:16", "4:3", "3:4", "3:2", "2:3", "4:5", "5:4", "21:9",
];
const ALL_WIRE_MARKERS: &str =
    "$undefined,$utf16,$num,$bigint,$date,$regexp,$bytes,$buffer,$map,$set,$object";

const ALLOWED_CHAT_KEYS: &[&str] = &[
    "model",
    "messages",
    "tools",
    "tool_choice",
    "thinking_level",
    "reasoning_effort",
    "stream",
    "stream_options",
    "store",
    "parallel_tool_calls",
    "reasoning",
    "include",
    "prompt_cache_key",
    "client_metadata",
    "native_search",
    "native_youtube",
    "max_tokens",
    "max_completion_tokens",
    "temperature",
    "top_p",
    "presence_penalty",
    "frequency_penalty",
    "seed",
    "logprobs",
    "top_logprobs",
    "response_format",
    "user",
    "metadata",
    "stop",
    "n",
    "service_tier",
    "logit_bias",
    "verbosity",
    "modalities",
];

const ALLOWED_RESPONSES_KEYS: &[&str] = &[
    "model",
    "input",
    "instructions",
    "tools",
    "tool_choice",
    "thinking_level",
    "reasoning_effort",
    "reasoning",
    "stream",
    "store",
    "parallel_tool_calls",
    "include",
    "prompt_cache_key",
    "client_metadata",
    "native_search",
    "native_youtube",
    "max_output_tokens",
    "temperature",
    "top_p",
    "text",
    "user",
    "metadata",
    "service_tier",
    "truncation",
];

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum ToolChoice {
    #[default]
    Auto,
    None,
    Required,
    Function(String),
    Allowed {
        names: Vec<String>,
        required: bool,
    },
}

/// Requested `native_search` execution mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum NativeSearchMode {
    #[default]
    Off,
    Auto,
    Required,
}

impl NativeSearchMode {
    #[must_use]
    pub const fn is_enabled(self) -> bool {
        !matches!(self, Self::Off)
    }

    #[must_use]
    pub const fn is_auto(self) -> bool {
        matches!(self, Self::Auto)
    }

    #[must_use]
    pub const fn is_required(self) -> bool {
        matches!(self, Self::Required)
    }
}

#[derive(Debug, Clone)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "each flag mirrors an independent OpenAI request field that gateway code reads directly"
)]
pub struct NormalizedChatRequest {
    pub model: ModelSpec,
    pub stream: bool,
    pub thinking_level: u8,
    pub native_search: NativeSearchMode,
    pub native_youtube: bool,
    pub image_count: usize,
    pub total_media_count: usize,
    pub has_remote_image: bool,
    pub response_format: Option<StructuredOutputSpec>,
    pub tools: Vec<Value>,
    pub tool_choice: ToolChoice,
    pub parallel_tool_calls: bool,
    pub requested_reasoning_effort: Option<String>,
    pub reasoning_output: ReasoningOutput,
    pub stop_sequences: Vec<String>,
    /// Model name responses echo instead of the native ID: the alias of a mapped request.
    pub response_model: Option<String>,
    /// Accepted-but-ignored generation controls disclosed via response headers.
    pub disclosure: DisclosureFlags,
    /// Generated `ns_*` internal tool alias -> `(namespace, name)` identity map (Responses).
    pub namespace_identities: BTreeMap<String, NamespaceIdentity>,
    /// Optional soft session-affinity routing hint (preferred / avoided account).
    pub session_hint: Option<crate::gateway::session_affinity::SelectionHint>,
}

impl NormalizedChatRequest {
    /// Model name to put in responses.
    #[must_use]
    pub fn echo_model(&self) -> &str {
        self.response_model.as_deref().unwrap_or(self.model.id)
    }
}

#[derive(Debug, Clone)]
pub struct NormalizedImageGenRequest {
    pub prompt: String,
    pub model: String,
    pub aspect_ratio: Option<String>,
    pub quality: ImageQuality,
    pub images: Vec<crate::openai::media_validate::ValidatedReferenceImage>,
}

/// Escapes single-key plain JSON objects whose key collides with an internal JS-interop
/// wire marker (`$num`, `$date`, `$object`, etc.) before calling helper `port` functions.
#[must_use]
pub fn escape_wire_markers(v: &Value) -> Value {
    match v {
        Value::Array(items) => Value::Array(items.iter().map(escape_wire_markers).collect()),
        Value::Object(o) => {
            let mapped: Map<String, Value> = o
                .iter()
                .map(|(k, x)| (k.clone(), escape_wire_markers(x)))
                .collect();
            let is_marker = mapped.len() == 1
                && mapped
                    .keys()
                    .next()
                    .is_some_and(|k| ALL_WIRE_MARKERS.split(',').any(|m| m == k));
            if is_marker {
                let mut wrap = Map::new();
                wrap.insert("$object".into(), Value::Object(mapped));
                Value::Object(wrap)
            } else {
                Value::Object(mapped)
            }
        }
        _ => v.clone(),
    }
}

/// Exact inverse of [`escape_wire_markers`]: unwraps one `$object` envelope around a single-key
/// marker-named object so compiled schemas stay in canonical plain JSON (`A-034`).
#[must_use]
pub fn unescape_wire_markers(v: &Value) -> Value {
    match v {
        Value::Array(items) => Value::Array(items.iter().map(unescape_wire_markers).collect()),
        Value::Object(o) => {
            if o.len() == 1
                && let Some(inner) = o.get("$object").and_then(Value::as_object)
                && inner.len() == 1
                && inner
                    .keys()
                    .next()
                    .is_some_and(|k| ALL_WIRE_MARKERS.split(',').any(|m| m == k))
            {
                return Value::Object(
                    inner
                        .iter()
                        .map(|(k, x)| (k.clone(), unescape_wire_markers(x)))
                        .collect(),
                );
            }
            Value::Object(
                o.iter()
                    .map(|(k, x)| (k.clone(), unescape_wire_markers(x)))
                    .collect(),
            )
        }
        _ => v.clone(),
    }
}

fn validate_unsupported_generation_controls(obj: &Map<String, Value>) -> Result<(), GatewayFault> {
    if let Some(n_val) = obj.get("n")
        && !n_val.is_null()
        && n_val.as_u64() != Some(1)
    {
        return Err(GatewayFault::bad_request("UNSUPPORTED_PARAMETER").with_param("n"));
    }
    if let Some(lp) = obj.get("logprobs")
        && !lp.is_null()
        && lp != &Value::Bool(false)
    {
        return Err(GatewayFault::bad_request("UNSUPPORTED_PARAMETER").with_param("logprobs"));
    }
    if let Some(tlp) = obj.get("top_logprobs")
        && !tlp.is_null()
        && tlp.as_u64() != Some(0)
    {
        return Err(GatewayFault::bad_request("UNSUPPORTED_PARAMETER").with_param("top_logprobs"));
    }
    if let Some(lb) = obj.get("logit_bias")
        && !lb.is_null()
        && lb.as_object().is_none_or(|m| !m.is_empty())
    {
        return Err(GatewayFault::bad_request("UNSUPPORTED_PARAMETER").with_param("logit_bias"));
    }
    Ok(())
}

fn normalize_tool_choice(
    raw: Option<&Value>,
    tools: &[Value],
    namespace_identities: &BTreeMap<String, NamespaceIdentity>,
) -> Result<ToolChoice, GatewayFault> {
    let Some(val) = raw else {
        return Ok(ToolChoice::Auto);
    };
    if val.is_null() {
        return Ok(ToolChoice::Auto);
    }
    let has_tool = |name: &str| {
        tools.iter().any(|t| {
            t.get("function")
                .and_then(|f| f.get("name"))
                .and_then(Value::as_str)
                == Some(name)
        })
    };
    match val {
        Value::String(s) => match s.as_str() {
            "auto" => Ok(ToolChoice::Auto),
            "none" => Ok(ToolChoice::None),
            "required" => {
                if tools.is_empty() {
                    return Err(
                        GatewayFault::bad_request("INVALID_TOOL_CHOICE").with_param("tool_choice")
                    );
                }
                Ok(ToolChoice::Required)
            }
            _ => Err(GatewayFault::bad_request("INVALID_TOOL_CHOICE").with_param("tool_choice")),
        },
        Value::Object(o) => {
            if o.get("type").and_then(Value::as_str) == Some("allowed_tools") {
                return crate::openai::contract_compat::parse_allowed_tools_choice(
                    o,
                    tools,
                    namespace_identities,
                );
            }
            if o.get("type").and_then(Value::as_str) != Some("function") {
                return Err(
                    GatewayFault::bad_request("INVALID_TOOL_CHOICE").with_param("tool_choice")
                );
            }
            // Accept both Chat (`{ type: "function", function: { name } }`)
            // and Responses (`{ type: "function", name }`) shapes.
            let name = o
                .get("function")
                .and_then(Value::as_object)
                .and_then(|f| f.get("name"))
                .or_else(|| o.get("name"))
                .and_then(Value::as_str)
                .filter(|n| !n.is_empty())
                .ok_or_else(|| {
                    GatewayFault::bad_request("INVALID_TOOL_CHOICE").with_param("tool_choice")
                })?;
            if namespace_identities.contains_key(name) {
                return Err(GatewayFault::bad_request("UNDECLARED_TOOL").with_param("tool_choice"));
            }
            if !has_tool(name) {
                return Err(
                    GatewayFault::bad_request("INVALID_TOOL_CHOICE").with_param("tool_choice")
                );
            }
            Ok(ToolChoice::Function(name.to_string()))
        }
        _ => Err(GatewayFault::bad_request("INVALID_TOOL_CHOICE").with_param("tool_choice")),
    }
}

fn normalize_parallel_tool_calls(raw: Option<&Value>) -> Result<bool, GatewayFault> {
    match raw {
        None | Some(Value::Null) => Ok(true),
        Some(Value::Bool(b)) => Ok(*b),
        _ => Err(GatewayFault::bad_request("INVALID_PARALLEL_TOOL_CALLS")
            .with_param("parallel_tool_calls")),
    }
}

/// Validates and normalizes a `/v1/chat/completions` JSON object payload with the default
/// thinking policy.
pub fn normalize_chat_request(body: &Value) -> Result<NormalizedChatRequest, GatewayFault> {
    normalize_chat_request_with_policy(body, ThinkingPolicy::default())
}

/// Validates and normalizes a `/v1/chat/completions` payload under the operator thinking policy.
pub fn normalize_chat_request_with_policy(
    body: &Value,
    policy: ThinkingPolicy,
) -> Result<NormalizedChatRequest, GatewayFault> {
    normalize_chat_request_with_limits(body, policy, PromptToolLimits::default())
}

/// Validates and normalizes a `/v1/chat/completions` payload with configurable tool limits.
pub fn normalize_chat_request_with_limits(
    body: &Value,
    policy: ThinkingPolicy,
    limits: PromptToolLimits,
) -> Result<NormalizedChatRequest, GatewayFault> {
    normalize_chat_request_inner(body, policy, limits, true)
}

/// Validates a synthetic Chat payload translated from Anthropic/Vertex codecs (skips `OpenAI` Chat
/// `PENDING_TOOL_CALLS` pairing rules, which belong to `OpenAI` Chat/Responses contracts).
pub(crate) fn normalize_translated_chat_request_with_limits(
    body: &Value,
    policy: ThinkingPolicy,
    limits: PromptToolLimits,
) -> Result<NormalizedChatRequest, GatewayFault> {
    normalize_chat_request_inner(body, policy, limits, false)
}

fn normalize_chat_request_inner(
    body: &Value,
    policy: ThinkingPolicy,
    limits: PromptToolLimits,
    enforce_tool_pairing: bool,
) -> Result<NormalizedChatRequest, GatewayFault> {
    let Some(obj) = body.as_object() else {
        return Err(GatewayFault::bad_request("INVALID_JSON"));
    };
    check_allowed_keys(obj, ALLOWED_CHAT_KEYS, None)?;
    let (model, thinking_level, stream, native_search, native_youtube, requested_reasoning_effort) =
        validate_common_settings(obj, policy)?;

    if native_search.is_enabled() && native_youtube {
        return Err(GatewayFault::bad_request("NATIVE_TOOL_CONFLICT"));
    }
    if native_search.is_enabled() && !is_native_search_allowed(model.id, thinking_level) {
        return Err(GatewayFault::bad_request("UNSUPPORTED_NATIVE_SEARCH_MODE"));
    }
    if native_youtube && !is_native_youtube_allowed(model.id, thinking_level) {
        return Err(GatewayFault::bad_request("UNSUPPORTED_NATIVE_YOUTUBE_MODE"));
    }

    validate_unsupported_generation_controls(obj)?;
    let disclosure = validate_compat_fields(obj, false)?;
    let stop_sequences = parse_stop_sequences(obj.get("stop"))?;

    let response_format = match obj.get("response_format") {
        Some(rf) => validate_chat_response_format(rf)?,
        None => None,
    };

    let empty_ns = BTreeMap::new();
    let tools = match obj.get("tools") {
        Some(t) => validate_tools_via_wave0(t, limits)?,
        None => Vec::new(),
    };
    let tool_choice = normalize_tool_choice(obj.get("tool_choice"), &tools, &empty_ns)?;
    let parallel_tool_calls = normalize_parallel_tool_calls(obj.get("parallel_tool_calls"))?;

    let Some(messages) = obj.get("messages").and_then(Value::as_array) else {
        return Err(GatewayFault::bad_request("MESSAGES_REQUIRED"));
    };
    if messages.is_empty() {
        return Err(GatewayFault::bad_request("MESSAGES_REQUIRED"));
    }
    if messages.len() > MAX_MESSAGES {
        return Err(GatewayFault::new("REQUEST_TOO_LARGE", 413).with_param("messages"));
    }
    let mut has_tool_history = false;
    for msg in messages {
        let Some(mo) = msg.as_object() else {
            return Err(GatewayFault::bad_request("INVALID_JSON"));
        };
        let role = mo.get("role").and_then(Value::as_str).unwrap_or("");
        if !matches!(role, "system" | "developer" | "user" | "assistant" | "tool") {
            return Err(GatewayFault::bad_request("UNSUPPORTED_ROLE"));
        }
        if role == "tool"
            || mo
                .get("tool_calls")
                .and_then(Value::as_array)
                .is_some_and(|a| !a.is_empty())
        {
            has_tool_history = true;
        }
    }
    if enforce_tool_pairing {
        validate_chat_tool_pairing(messages)?;
    }

    let media_summary = crate::openai::media_validate::validate_chat_media_parts(messages)?;
    if let Some(mode) = native_tool_mode(native_search.is_enabled(), native_youtube) {
        let has_tool_controls = !tools.is_empty()
            || !matches!(tool_choice, ToolChoice::Auto)
            || obj.contains_key("parallel_tool_calls");
        validate_native_tool_conflicts(
            mode,
            response_format.is_some(),
            has_tool_controls,
            has_tool_history,
            &media_summary,
        )?;
    }

    if native_youtube && !has_youtube_url_in_user_content(body) {
        return Err(GatewayFault::bad_request("NATIVE_YOUTUBE_URL_REQUIRED"));
    }

    Ok(NormalizedChatRequest {
        response_model: None,
        model,
        stream,
        thinking_level,
        native_search,
        native_youtube,
        image_count: media_summary.image_count,
        total_media_count: media_summary.total_count,
        has_remote_image: media_summary.has_remote_image,
        response_format,
        tools,
        tool_choice,
        parallel_tool_calls,
        requested_reasoning_effort,
        reasoning_output: policy.reasoning_output(),
        stop_sequences,
        disclosure,
        namespace_identities: empty_ns,
        session_hint: None,
    })
}

/// Validates and normalizes a `/v1/responses` JSON object payload with the default thinking policy.
pub fn normalize_responses_request(body: &Value) -> Result<NormalizedChatRequest, GatewayFault> {
    normalize_responses_request_with_policy(body, ThinkingPolicy::default())
}

/// Validates and normalizes a `/v1/responses` payload under the operator thinking policy.
pub fn normalize_responses_request_with_policy(
    body: &Value,
    policy: ThinkingPolicy,
) -> Result<NormalizedChatRequest, GatewayFault> {
    normalize_responses_request_with_limits(body, policy, PromptToolLimits::default())
}

/// Validates and normalizes a `/v1/responses` payload with configurable tool limits.
pub fn normalize_responses_request_with_limits(
    body: &Value,
    policy: ThinkingPolicy,
    limits: PromptToolLimits,
) -> Result<NormalizedChatRequest, GatewayFault> {
    let Some(obj) = body.as_object() else {
        return Err(GatewayFault::bad_request("INVALID_JSON"));
    };
    check_allowed_keys(obj, ALLOWED_RESPONSES_KEYS, None)?;
    let (model, thinking_level, stream, native_search, native_youtube, requested_reasoning_effort) =
        validate_common_settings(obj, policy)?;

    if native_search.is_enabled() && native_youtube {
        return Err(GatewayFault::bad_request("NATIVE_TOOL_CONFLICT"));
    }
    if native_search.is_enabled() && !is_native_search_allowed(model.id, thinking_level) {
        return Err(GatewayFault::bad_request("UNSUPPORTED_NATIVE_SEARCH_MODE"));
    }
    if native_youtube && !is_native_youtube_allowed(model.id, thinking_level) {
        return Err(GatewayFault::bad_request("UNSUPPORTED_NATIVE_YOUTUBE_MODE"));
    }

    validate_unsupported_generation_controls(obj)?;
    let disclosure = validate_compat_fields(obj, true)?;

    let response_format = match obj.get("text") {
        Some(text) => validate_responses_text(text)?,
        None => None,
    };

    let (tools, namespace_identities) = if let Some(t) = obj.get("tools") {
        let (flattened, ids) = flatten_responses_tools(t, obj.get("input"), limits)?;
        (validate_tools_via_wave0(&flattened, limits)?, ids)
    } else {
        let (_, ids) =
            flatten_responses_tools(&Value::Array(Vec::new()), obj.get("input"), limits)?;
        (Vec::new(), ids)
    };
    let tool_choice = normalize_tool_choice(obj.get("tool_choice"), &tools, &namespace_identities)?;
    let parallel_tool_calls = normalize_parallel_tool_calls(obj.get("parallel_tool_calls"))?;

    if let Some(instr) = obj.get("instructions")
        && !instr.is_null()
        && !instr.is_string()
    {
        return Err(GatewayFault::bad_request("INVALID_JSON").with_param("instructions"));
    }
    let Some(input) = obj.get("input") else {
        return Err(GatewayFault::bad_request("INPUT_REQUIRED").with_param("input"));
    };
    let mut has_tool_history = false;
    let media_summary = match input {
        Value::String(_) => crate::openai::media_validate::MediaContractSummary::default(),
        Value::Array(items) if !items.is_empty() => {
            if items.len() > MAX_MESSAGES {
                return Err(GatewayFault::new("REQUEST_TOO_LARGE", 413).with_param("input"));
            }
            for item in items {
                let Some(io) = item.as_object() else {
                    return Err(GatewayFault::bad_request("INVALID_JSON").with_param("input"));
                };
                if let Some(role) = io.get("role").and_then(Value::as_str)
                    && !matches!(role, "system" | "developer" | "user" | "assistant" | "tool")
                {
                    return Err(GatewayFault::bad_request("UNSUPPORTED_ROLE"));
                }
                if matches!(
                    io.get("type").and_then(Value::as_str),
                    Some(
                        "function_call"
                            | "custom_tool_call"
                            | "function_call_output"
                            | "custom_tool_call_output"
                    )
                ) {
                    has_tool_history = true;
                }
            }
            validate_responses_tool_pairing(items)?;
            crate::openai::media_validate::validate_responses_media_parts(items)?
        }
        _ => return Err(GatewayFault::bad_request("INPUT_REQUIRED").with_param("input")),
    };
    if let Some(mode) = native_tool_mode(native_search.is_enabled(), native_youtube) {
        let has_tool_controls = !tools.is_empty()
            || !matches!(tool_choice, ToolChoice::Auto)
            || obj.contains_key("parallel_tool_calls");
        validate_native_tool_conflicts(
            mode,
            response_format.is_some(),
            has_tool_controls,
            has_tool_history,
            &media_summary,
        )?;
    }
    if native_youtube && !has_youtube_url_in_user_content(body) {
        return Err(GatewayFault::bad_request("NATIVE_YOUTUBE_URL_REQUIRED"));
    }

    Ok(NormalizedChatRequest {
        response_model: None,
        model,
        stream,
        thinking_level,
        native_search,
        native_youtube,
        image_count: media_summary.image_count,
        total_media_count: media_summary.total_count,
        has_remote_image: media_summary.has_remote_image,
        response_format,
        tools,
        tool_choice,
        parallel_tool_calls,
        requested_reasoning_effort,
        reasoning_output: policy.reasoning_output(),
        stop_sequences: Vec::new(),
        disclosure,
        namespace_identities,
        session_hint: None,
    })
}

const fn native_tool_mode(
    native_search: bool,
    native_youtube: bool,
) -> Option<crate::gateway::native_tool_diag::NativeToolMode> {
    if native_youtube {
        Some(crate::gateway::native_tool_diag::NativeToolMode::YoutubeTool)
    } else if native_search {
        Some(crate::gateway::native_tool_diag::NativeToolMode::Google)
    } else {
        None
    }
}

fn validate_native_tool_conflicts(
    mode: crate::gateway::native_tool_diag::NativeToolMode,
    has_response_format: bool,
    has_tool_controls: bool,
    has_tool_history: bool,
    media: &crate::openai::media_validate::MediaContractSummary,
) -> Result<(), GatewayFault> {
    let prefix = match mode {
        crate::gateway::native_tool_diag::NativeToolMode::YoutubeTool => "NATIVE_YOUTUBE",
        crate::gateway::native_tool_diag::NativeToolMode::Google => "NATIVE_SEARCH",
    };
    if mode == crate::gateway::native_tool_diag::NativeToolMode::Google && media.non_image_count > 0
    {
        return Err(GatewayFault::bad_request("NATIVE_SEARCH_MEDIA_UNSUPPORTED"));
    }
    if mode == crate::gateway::native_tool_diag::NativeToolMode::YoutubeTool
        && media.total_count > 0
    {
        return Err(GatewayFault::bad_request(
            "NATIVE_YOUTUBE_IMAGES_UNSUPPORTED",
        ));
    }
    if has_response_format {
        return Err(GatewayFault::bad_request(format!(
            "{prefix}_RESPONSE_FORMAT_CONFLICT"
        )));
    }
    if has_tool_controls {
        return Err(GatewayFault::bad_request(format!("{prefix}_TOOL_CONFLICT")));
    }
    if has_tool_history {
        return Err(GatewayFault::bad_request(format!(
            "{prefix}_TOOL_HISTORY_UNSUPPORTED"
        )));
    }
    Ok(())
}

/// Validates `/v1/images/generations` request payloads.
pub fn normalize_image_generation_request(
    body: &Value,
    max_prompt_bytes: usize,
) -> Result<NormalizedImageGenRequest, GatewayFault> {
    normalize_image_generation_request_with_limits(body, max_prompt_bytes, 256)
}

/// Validates `/v1/images/generations` payloads enforcing `max_request_images` for I2I reference images.
pub fn normalize_image_generation_request_with_limits(
    body: &Value,
    max_prompt_bytes: usize,
    max_request_images: usize,
) -> Result<NormalizedImageGenRequest, GatewayFault> {
    normalize_image_generation_request_opts(body, max_prompt_bytes, max_request_images, true)
}

/// Validates image generation payloads with configurable `null` handling for `quality`.
pub fn normalize_image_generation_request_opts(
    body: &Value,
    max_prompt_bytes: usize,
    max_request_images: usize,
    allow_null_quality: bool,
) -> Result<NormalizedImageGenRequest, GatewayFault> {
    const MAX_IMAGE_GEN_REFERENCE_IMAGES: usize = 4;
    let Some(obj) = body.as_object() else {
        return Err(GatewayFault::bad_request("INVALID_REQUEST_BODY")
            .with_public_message("Request body must be a JSON object."));
    };
    let effective_limit = if max_prompt_bytes > 0 {
        max_prompt_bytes.min(MAX_IMAGE_GEN_PROMPT_BYTES)
    } else {
        MAX_IMAGE_GEN_PROMPT_BYTES
    };
    let prompt = obj
        .get("prompt")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            GatewayFault::bad_request("INVALID_PROMPT")
                .with_public_message("`prompt` must be a non-empty string.")
        })?;
    if prompt.len() > effective_limit {
        return Err(
            GatewayFault::new("PROMPT_TOO_LARGE", 413).with_public_message(format!(
                "`prompt` must be valid UTF-8 and at most {effective_limit} bytes."
            )),
        );
    }
    let raw_model = match obj.get("model") {
        None | Some(Value::Null) => "nano-banana",
        Some(Value::String(s)) if !s.trim().is_empty() => s.trim(),
        _ => {
            return Err(GatewayFault::bad_request("UNSUPPORTED_MODEL").with_public_message(
                "Unsupported image generation model. Supported: nano-banana, nano-banana-pro, nano-banana-3, gemini-helium, gemini-hydrogen, gemini-neon, gemini-auto",
            ));
        }
    };
    let model_lc = raw_model.to_ascii_lowercase();
    if !matches!(
        model_lc.as_str(),
        "nano-banana"
            | "nano-banana-pro"
            | "nano-banana-3"
            | "gemini-helium"
            | "gemini-hydrogen"
            | "gemini-neon"
            | "gemini-auto"
    ) {
        return Err(GatewayFault::bad_request("UNSUPPORTED_MODEL").with_public_message(format!(
            "Unsupported image generation model \"{raw_model}\". Supported: nano-banana, nano-banana-pro, nano-banana-3, gemini-helium, gemini-hydrogen, gemini-neon, gemini-auto"
        )));
    }
    if let Some(n_val) = obj.get("n")
        && !n_val.is_null()
        && n_val.as_u64() != Some(1)
    {
        return Err(GatewayFault::bad_request("UNSUPPORTED_IMAGE_COUNT")
            .with_public_message("Only `n: 1` is supported per image generation request."));
    }
    if let Some(fmt) = obj.get("response_format")
        && !fmt.is_null()
    {
        match fmt.as_str() {
            Some("b64_json") => {}
            Some("url") => {
                return Err(GatewayFault::bad_request("UNSUPPORTED_RESPONSE_FORMAT")
                    .with_public_message("Only `response_format: \"b64_json\"` is supported because upstream Google image URLs require OAuth authentication and expire."));
            }
            Some(_) => {
                return Err(GatewayFault::bad_request("INVALID_RESPONSE_FORMAT")
                    .with_public_message("Unsupported `response_format`; expected \"b64_json\"."));
            }
            None => {
                return Err(GatewayFault::bad_request("INVALID_RESPONSE_FORMAT")
                    .with_public_message("`response_format` must be \"b64_json\"."));
            }
        }
    }
    let size_aspect = match obj.get("size") {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) => match s.trim().to_ascii_lowercase().as_str() {
            "" | "auto" => None,
            "1024x1024" => Some("1:1".to_string()),
            "1536x1024" => Some("3:2".to_string()),
            "1024x1536" => Some("2:3".to_string()),
            "1792x1024" => Some("16:9".to_string()),
            "1024x1792" => Some("9:16".to_string()),
            _ => {
                return Err(GatewayFault::bad_request("INVALID_IMAGE_SIZE").with_public_message(
                    "Unsupported `size`; expected 1024x1024, 1536x1024, 1024x1536, 1792x1024, 1024x1792, or auto.",
                ));
            }
        },
        _ => {
            return Err(GatewayFault::bad_request("INVALID_IMAGE_SIZE")
                .with_public_message("`size` must be a string."));
        }
    };
    let explicit_aspect = match obj.get("aspect_ratio") {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                None
            } else if IMAGE_GEN_ASPECT_RATIOS.contains(&trimmed) {
                Some(trimmed.to_string())
            } else {
                return Err(
                    GatewayFault::bad_request("INVALID_ASPECT_RATIO").with_public_message(format!(
                        "Unsupported `aspect_ratio`; expected one of: {}",
                        IMAGE_GEN_ASPECT_RATIOS.join(", ")
                    )),
                );
            }
        }
        _ => {
            return Err(
                GatewayFault::bad_request("INVALID_ASPECT_RATIO").with_public_message(format!(
                    "Unsupported `aspect_ratio`; expected one of: {}",
                    IMAGE_GEN_ASPECT_RATIOS.join(", ")
                )),
            );
        }
    };
    if let (Some(sa), Some(ea)) = (&size_aspect, &explicit_aspect)
        && sa != ea
    {
        return Err(GatewayFault::bad_request("CONFLICTING_ASPECT_RATIO")
            .with_public_message("`size` and `aspect_ratio` disagree."));
    }
    let quality = parse_image_quality(obj.get("quality"), allow_null_quality)?;
    let images = crate::openai::media_validate::normalize_reference_images(
        obj.get("images"),
        MAX_IMAGE_GEN_REFERENCE_IMAGES,
        max_request_images,
    )?;
    Ok(NormalizedImageGenRequest {
        prompt: prompt.to_string(),
        model: model_lc,
        aspect_ratio: explicit_aspect.or(size_aspect),
        quality,
        images,
    })
}

#[expect(clippy::type_complexity, reason = "internal normalized settings tuple")]
fn validate_common_settings(
    obj: &Map<String, Value>,
    policy: ThinkingPolicy,
) -> Result<(ModelSpec, u8, bool, NativeSearchMode, bool, Option<String>), GatewayFault> {
    let raw_model = match obj.get("model") {
        None => "gemini-neon",
        Some(Value::String(s)) => s.as_str(),
        Some(_) => "",
    };
    let (base_model, suffix) = split_think_suffix(raw_model)?;
    let resolved = resolve_native_model_alias(base_model)
        .ok_or_else(|| GatewayFault::bad_request("UNSUPPORTED_MODEL").with_param("model"))?;
    let model = resolved.spec;
    let thinking = resolve_openai_thinking(obj, &resolved, suffix, policy)?;
    let (thinking_level, requested_effort) = (thinking.level, thinking.requested_effort);
    let stream = match obj.get("stream") {
        None => false,
        Some(Value::Bool(b)) => *b,
        _ => return Err(GatewayFault::bad_request("INVALID_STREAM")),
    };
    let native_search = match obj.get("native_search") {
        None | Some(Value::Bool(false)) => NativeSearchMode::Off,
        Some(Value::Bool(true)) => NativeSearchMode::Required,
        Some(Value::String(s)) if s == "auto" => NativeSearchMode::Auto,
        _ => {
            return Err(
                GatewayFault::bad_request("INVALID_NATIVE_SEARCH").with_param("native_search")
            );
        }
    };
    let native_youtube = match obj.get("native_youtube") {
        None => false,
        Some(Value::Bool(b)) => *b,
        _ => return Err(GatewayFault::bad_request("INVALID_NATIVE_YOUTUBE")),
    };
    Ok((
        model,
        thinking_level,
        stream,
        native_search,
        native_youtube,
        requested_effort,
    ))
}

fn validate_tools_via_wave0(
    tools: &Value,
    limits: PromptToolLimits,
) -> Result<Vec<Value>, GatewayFault> {
    let escaped = escape_wire_markers(tools);
    let stripped = match escaped.as_array() {
        Some(arr) => {
            let mut out = Vec::with_capacity(arr.len());
            for item in arr {
                let mut cloned = item.clone();
                if let Some(fn_obj) = cloned
                    .as_object_mut()
                    .and_then(|t| t.get_mut("function"))
                    .and_then(Value::as_object_mut)
                    && let Some(params) = fn_obj.get("parameters").cloned()
                {
                    let mut seen = prompt_tool_schema_rs::js::undefined();
                    if let Ok(clean) =
                        prompt_tool_schema_rs::port::strip_schema_annotations(params, &mut seen)
                    {
                        fn_obj.insert("parameters".into(), clean);
                    }
                }
                out.push(cloned);
            }
            Value::Array(out)
        }
        None => escaped,
    };
    prompt_tool_schema_rs::compile_prompt_tools_with_limits(&stripped, limits)
        .map(|_| match unescape_wire_markers(&stripped) {
            Value::Array(items) => items,
            _ => Vec::new(),
        })
        .map_err(|err| {
            let mut fault = GatewayFault::new(err.code, err.status);
            if let Some(p) = err.param {
                fault = fault.with_param(p);
            }
            fault
        })
}

fn check_allowed_keys(
    obj: &Map<String, Value>,
    allowed: &[&str],
    prefix: Option<&str>,
) -> Result<(), GatewayFault> {
    let mut index_keys: Vec<(u32, &str)> = Vec::new();
    let mut other_keys: Vec<&str> = Vec::new();
    for k in obj.keys() {
        if let Some(idx) = parse_js_array_index(k) {
            index_keys.push((idx, k.as_str()));
        } else {
            other_keys.push(k.as_str());
        }
    }
    index_keys.sort_by_key(|(idx, _)| *idx);
    for k in index_keys.into_iter().map(|(_, k)| k).chain(other_keys) {
        if !allowed.contains(&k) {
            let safe_key = is_safe_param_key(k);
            let mut fault = GatewayFault::bad_request("UNSUPPORTED_PARAMETER");
            if safe_key {
                let param = match prefix {
                    Some(p) => format!("{p}.{k}"),
                    None => k.to_string(),
                };
                fault = fault.with_param(param);
            }
            return Err(fault);
        }
    }
    Ok(())
}

fn is_safe_param_key(k: &str) -> bool {
    (1..=64).contains(&k.len())
        && k.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-'))
}

fn parse_js_array_index(k: &str) -> Option<u32> {
    if k == "0" {
        return Some(0);
    }
    if k.is_empty() || k.starts_with('0') || !k.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let n: u32 = k.parse().ok()?;
    (n < u32::MAX).then_some(n)
}

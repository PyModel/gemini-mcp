//! Validation of OpenAI/Codex compatibility parameters (`store`, `stream_options`, `include`,
//! `prompt_cache_key`, `client_metadata`, `reasoning.summary`, `service_tier`, `truncation`,
//! `verbosity`, `modalities`, `metadata`, `user`, and ignored generation controls) plus
//! disclosure header metadata.

use serde_json::{Map, Value};

use crate::gateway::error::GatewayFault;
use crate::openai::contract::{NormalizedChatRequest, ToolChoice};

/// Tracks accepted-but-not-enforced generation controls so HTTP responses can disclose them
/// via `X-Gemini-Token-Limit` and `X-Gemini-Ignored-Parameters`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DisclosureFlags {
    pub token_limit_ignored: bool,
    pub ignored_parameters: Vec<&'static str>,
}

/// Validates compatibility fields that are whitelisted on Chat Completions / Responses payloads.
pub(crate) fn validate_compat_fields(
    obj: &Map<String, Value>,
    is_responses: bool,
) -> Result<DisclosureFlags, GatewayFault> {
    let mut flags = DisclosureFlags::default();

    if let Some(store) = obj.get("store")
        && !store.is_null()
    {
        match store.as_bool() {
            Some(false) => {}
            Some(true) => {
                return Err(GatewayFault::bad_request("UNSUPPORTED_STORE").with_param("store"));
            }
            None => {
                return Err(GatewayFault::bad_request("INVALID_STORE").with_param("store"));
            }
        }
    }

    if !is_responses
        && let Some(so) = obj.get("stream_options")
        && !so.is_null()
    {
        let Some(m) = so.as_object() else {
            return Err(
                GatewayFault::bad_request("INVALID_STREAM_OPTIONS").with_param("stream_options")
            );
        };
        for (k, v) in m {
            if k != "include_usage" {
                return Err(GatewayFault::bad_request("UNSUPPORTED_PARAMETER")
                    .with_param(format!("stream_options.{k}")));
            }
            if !v.is_null() && !v.is_boolean() {
                return Err(GatewayFault::bad_request("INVALID_STREAM_OPTIONS")
                    .with_param("stream_options.include_usage"));
            }
        }
    }

    if let Some(inc) = obj.get("include")
        && !inc.is_null()
    {
        let Some(arr) = inc.as_array() else {
            return Err(GatewayFault::bad_request("INVALID_INCLUDE").with_param("include"));
        };
        if arr.len() > 16
            || arr.iter().any(|v| {
                v.as_str()
                    .is_none_or(|s| s.trim().is_empty() || s.len() > 128)
            })
        {
            return Err(GatewayFault::bad_request("INVALID_INCLUDE").with_param("include"));
        }
    }

    for key in ["prompt_cache_key", "user"] {
        if let Some(val) = obj.get(key)
            && !val.is_null()
            && val.as_str().is_none_or(|s| s.len() > 256)
        {
            return Err(GatewayFault::bad_request("INVALID_PARAMETER").with_param(key));
        }
    }

    for key in ["client_metadata", "metadata"] {
        if let Some(val) = obj.get(key)
            && !val.is_null()
            && val.as_object().is_none_or(|m| m.len() > 32)
        {
            return Err(GatewayFault::bad_request("INVALID_PARAMETER").with_param(key));
        }
    }

    if let Some(reasoning) = obj.get("reasoning")
        && !reasoning.is_null()
    {
        let Some(ro) = reasoning.as_object() else {
            return Err(GatewayFault::bad_request("INVALID_REASONING").with_param("reasoning"));
        };
        for k in ro.keys() {
            if !matches!(k.as_str(), "effort" | "summary") {
                return Err(GatewayFault::bad_request("UNSUPPORTED_PARAMETER")
                    .with_param(format!("reasoning.{k}")));
            }
        }
        if let Some(summary) = ro.get("summary")
            && !summary.is_null()
            && !matches!(summary.as_str(), Some("auto" | "concise" | "detailed"))
        {
            return Err(
                GatewayFault::bad_request("INVALID_REASONING").with_param("reasoning.summary")
            );
        }
    }

    if let Some(st) = obj.get("service_tier")
        && !st.is_null()
    {
        if !matches!(st.as_str(), Some("auto" | "default" | "flex" | "priority")) {
            return Err(
                GatewayFault::bad_request("INVALID_SERVICE_TIER").with_param("service_tier")
            );
        }
        flags.ignored_parameters.push("service_tier");
    }

    if is_responses
        && let Some(tr) = obj.get("truncation")
        && !tr.is_null()
    {
        if !matches!(tr.as_str(), Some("auto" | "disabled")) {
            return Err(GatewayFault::bad_request("INVALID_TRUNCATION").with_param("truncation"));
        }
        flags.ignored_parameters.push("truncation");
    }

    if !is_responses
        && let Some(verb) = obj.get("verbosity")
        && !verb.is_null()
    {
        if !matches!(verb.as_str(), Some("low" | "medium" | "high")) {
            return Err(GatewayFault::bad_request("INVALID_VERBOSITY").with_param("verbosity"));
        }
        flags.ignored_parameters.push("verbosity");
    }

    if !is_responses
        && let Some(mods) = obj.get("modalities")
        && !mods.is_null()
    {
        let Some(arr) = mods.as_array() else {
            return Err(
                GatewayFault::bad_request("UNSUPPORTED_MODALITIES").with_param("modalities")
            );
        };
        if arr.is_empty() || arr.iter().any(|v| v.as_str() != Some("text")) {
            return Err(
                GatewayFault::bad_request("UNSUPPORTED_MODALITIES").with_param("modalities")
            );
        }
    }

    let limit_keys: &[&str] = if is_responses {
        &["max_output_tokens"]
    } else {
        &["max_tokens", "max_completion_tokens"]
    };
    for &key in limit_keys {
        if let Some(val) = obj.get(key)
            && !val.is_null()
        {
            if val.as_u64().is_none_or(|n| n < 1) {
                return Err(GatewayFault::bad_request("INVALID_PARAMETER").with_param(key));
            }
            flags.token_limit_ignored = true;
            flags.ignored_parameters.push(key);
        }
    }

    let float_keys: &[&str] = if is_responses {
        &["temperature", "top_p"]
    } else {
        &[
            "temperature",
            "top_p",
            "presence_penalty",
            "frequency_penalty",
        ]
    };
    for &key in float_keys {
        if let Some(val) = obj.get(key)
            && !val.is_null()
        {
            if !val.as_f64().is_some_and(f64::is_finite) {
                return Err(GatewayFault::bad_request("INVALID_PARAMETER").with_param(key));
            }
            flags.ignored_parameters.push(key);
        }
    }

    if !is_responses
        && let Some(seed) = obj.get("seed")
        && !seed.is_null()
    {
        if !(seed.is_i64() || seed.is_u64()) {
            return Err(GatewayFault::bad_request("INVALID_PARAMETER").with_param("seed"));
        }
        flags.ignored_parameters.push("seed");
    }

    Ok(flags)
}

/// Builds the OpenAI/Responses disclosure headers for a normalized turn.
#[must_use]
pub(crate) fn build_disclosure_headers(
    normalized: &NormalizedChatRequest,
    incomplete: bool,
) -> Vec<(&'static str, String)> {
    let mut out = vec![
        ("X-Gemini-Usage", "estimated".to_string()),
        (
            "X-Requested-Thinking-Level",
            normalized.thinking_level.to_string(),
        ),
    ];
    if let Some(ref effort) = normalized.requested_reasoning_effort {
        out.push(("X-Reasoning-Effort", effort.clone()));
    }
    if normalized.disclosure.token_limit_ignored {
        out.push(("X-Gemini-Token-Limit", "not-enforced".to_string()));
    }
    if !normalized.disclosure.ignored_parameters.is_empty() {
        out.push((
            "X-Gemini-Ignored-Parameters",
            normalized.disclosure.ignored_parameters.join(", "),
        ));
    }
    if incomplete {
        out.push(("X-Gemini-Incomplete", "true".to_string()));
    }
    out
}

/// Requested image generation quality routing mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ImageQuality {
    #[default]
    Auto,
    High,
    Standard,
}

impl ImageQuality {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::High => "high",
            Self::Standard => "standard",
        }
    }

    #[must_use]
    pub const fn routing_label(self) -> &'static str {
        match self {
            Self::Auto => "high_first",
            Self::High => "confirmed_high_res",
            Self::Standard => "standard_first",
        }
    }
}

/// Parses image generation `quality` (`auto`, `high`, `hd` -> `High`, `standard`).
pub(crate) fn parse_image_quality(
    raw: Option<&Value>,
    allow_null: bool,
) -> Result<ImageQuality, GatewayFault> {
    match raw {
        None => Ok(ImageQuality::Auto),
        Some(Value::Null) if allow_null => Ok(ImageQuality::Auto),
        Some(Value::String(s)) => match s.trim().to_ascii_lowercase().as_str() {
            "auto" => Ok(ImageQuality::Auto),
            "high" | "hd" => Ok(ImageQuality::High),
            "standard" => Ok(ImageQuality::Standard),
            _ => Err(GatewayFault::bad_request("INVALID_IMAGE_QUALITY").with_param("quality")),
        },
        _ => Err(GatewayFault::bad_request("INVALID_IMAGE_QUALITY").with_param("quality")),
    }
}

/// Parses Chat `{"type":"allowed_tools","allowed_tools":{"mode":"auto"|"required","tools":[...]}}`
/// and Responses `{"type":"allowed_tools","mode":"auto"|"required","tools":[...]}` tool choices.
pub(crate) fn parse_allowed_tools_choice(
    obj: &Map<String, Value>,
    tools: &[Value],
    namespace_identities: &std::collections::BTreeMap<
        String,
        crate::openai::tool_namespaces::NamespaceIdentity,
    >,
) -> Result<ToolChoice, GatewayFault> {
    let invalid = || GatewayFault::bad_request("INVALID_TOOL_CHOICE").with_param("tool_choice");
    let inner = obj
        .get("allowed_tools")
        .and_then(Value::as_object)
        .unwrap_or(obj);
    let required = match inner.get("mode").and_then(Value::as_str).unwrap_or("auto") {
        "auto" => false,
        "required" => true,
        _ => return Err(invalid()),
    };
    let Some(arr) = inner.get("tools").and_then(Value::as_array) else {
        return Err(invalid());
    };
    if arr.is_empty() {
        return Err(invalid());
    }
    let has_tool = |name: &str| {
        tools.iter().any(|t| {
            t.get("function")
                .and_then(|f| f.get("name"))
                .and_then(Value::as_str)
                == Some(name)
        })
    };
    let mut names = Vec::with_capacity(arr.len());
    for item in arr {
        let Some(io) = item.as_object() else {
            return Err(invalid());
        };
        let name = io
            .get("function")
            .and_then(Value::as_object)
            .and_then(|f| f.get("name"))
            .or_else(|| io.get("name"))
            .and_then(Value::as_str)
            .filter(|n| !n.is_empty())
            .ok_or_else(invalid)?;
        if namespace_identities.contains_key(name) {
            return Err(GatewayFault::bad_request("UNDECLARED_TOOL").with_param("tool_choice"));
        }
        if !has_tool(name) {
            return Err(invalid());
        }
        if !names.iter().any(|n: &String| n == name) {
            names.push(name.to_string());
        }
    }
    Ok(ToolChoice::Allowed { names, required })
}

/// Checks whether extracted `calls` violate `tool_choice`.
#[must_use]
pub(crate) fn tool_choice_violated(
    tool_choice: &ToolChoice,
    calls: &[Value],
    check_none: bool,
) -> bool {
    fn call_name(c: &Value) -> Option<&str> {
        c.get("function")
            .and_then(|f| f.get("name"))
            .and_then(Value::as_str)
    }
    match tool_choice {
        ToolChoice::None => check_none && !calls.is_empty(),
        ToolChoice::Required => calls.is_empty(),
        ToolChoice::Function(want) => {
            calls.is_empty() || calls.iter().any(|c| call_name(c) != Some(want.as_str()))
        }
        ToolChoice::Allowed { names, required } => {
            (*required && calls.is_empty())
                || calls
                    .iter()
                    .any(|c| call_name(c).is_none_or(|n| !names.iter().any(|a| a == n)))
        }
        ToolChoice::Auto => false,
    }
}

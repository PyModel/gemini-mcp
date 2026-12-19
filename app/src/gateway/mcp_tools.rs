//! MCP tool definitions, argument normalizers, HTTP `/mcp` inline media result formatters,
//! and sanitized pool-level `gemini_quota` summary.

use serde_json::{Map, Value, json};

use crate::gateway::api_auth::ApiGrant;
use crate::gateway::error::GatewayFault;
use crate::gateway::image_gen::image_native_model;
use crate::gateway::mcp::{McpToolOutcome, YoutubeToolMode};
pub use crate::gateway::mcp_format::{
    MAX_HTTP_MCP_INLINE_IMAGE_BYTES, MAX_HTTP_MCP_INLINE_MUSIC_BYTES,
    MAX_HTTP_MCP_INLINE_VIDEO_BYTES, MAX_HTTP_MCP_TOTAL_RESPONSE_BYTES,
    format_gateway_pool_quota_summary,
};
pub(crate) use crate::gateway::mcp_format::{
    format_mcp_image_result, format_mcp_music_result, format_mcp_video_result,
};
use crate::gateway::music_gen::{
    NormalizedMusicGenRequest, music_native_model, normalize_music_generation_request,
};
use crate::gateway::video_gen::{
    MAX_VIDEO_GEN_REFERENCE_IMAGES, NormalizedVideoGenRequest, VIDEO_NATIVE_MODEL,
    normalize_video_generation_request,
};
use crate::openai::contract::{
    NormalizedChatRequest, NormalizedImageGenRequest, normalize_chat_request_with_policy,
};
use crate::openai::media_validate::{
    MAX_TOTAL_MEDIA_BYTES, decode_inline_image_data_url, decode_inline_pdf_data_url,
};
use crate::openai::models::{
    canonical_model, extract_public_youtube_video_id, reasoning_effort_level,
};
use crate::openai::thinking::{ThinkingPolicy, model_carries_thinking_control};

pub const MAX_MCP_TOOL_IMAGES: usize = 16;
const MAX_IMAGE_GEN_REFERENCE_IMAGES: usize = 4;

pub(crate) enum PreparedMcpTool {
    Chat {
        chat_body: Value,
        norm: Box<NormalizedChatRequest>,
        is_search: bool,
        is_youtube: bool,
    },
    Image(NormalizedImageGenRequest),
    Music(NormalizedMusicGenRequest),
    Video(NormalizedVideoGenRequest),
}

impl PreparedMcpTool {
    /// Native chat model the call runs on; per-key model allowlists apply to it.
    pub(crate) fn native_model(&self) -> &str {
        match self {
            Self::Chat { norm, .. } => norm.model.id,
            Self::Image(req) => image_native_model(&req.model),
            Self::Music(req) => music_native_model(&req.model),
            Self::Video(_) => VIDEO_NATIVE_MODEL,
        }
    }
}

/// Builds compact MCP `tools/list` schemas.
#[must_use]
pub fn build_mcp_tool_definitions(youtube_mode: YoutubeToolMode) -> Value {
    let include_youtube = youtube_mode == YoutubeToolMode::Enabled;
    let image_item_schema = json!({
        "type": "object",
        "additionalProperties": false,
        "properties": {
            "url": {
                "type": "string",
                "description": "data:image/(png|jpeg|webp|gif);base64,... URL."
            }
        }
    });
    let document_item_schema = json!({
        "type": "object",
        "additionalProperties": false,
        "properties": {
            "url": {
                "type": "string",
                "description": "data:application/pdf;base64,... URL."
            }
        }
    });

    let mut tools = vec![
        json!({
            "name": "ask_gemini",
            "description": "Ask Gemini (256k Neon/Carbon/Helium or Flash Lite) for review, long-context, PDF, image analysis, or optional Google Search grounding.",
            "inputSchema": {
                "type": "object",
                "additionalProperties": false,
                "required": ["prompt"],
                "properties": {
                    "prompt": {
                        "type": "string",
                        "description": "Prompt or question for Gemini."
                    },
                    "system": {
                        "type": "string",
                        "description": "Optional system instructions."
                    },
                    "model": {
                        "type": "string",
                        "enum": ["gemini-neon", "gemini-carbon", "gemini-helium", "gemini-hydrogen", "gemini-flash-lite"],
                        "description": "Model ID (omit to use default): gemini-neon (256k), gemini-carbon (Pro/Ultra, 256k), gemini-helium (fast, 256k; alias: gemini-hydrogen), gemini-flash-lite (128k)."
                    },
                    "thinking_level": {
                        "oneOf": [
                            { "type": "integer", "minimum": 0, "maximum": 2 },
                            { "type": "string", "enum": ["off", "none", "minimal", "low", "medium", "high", "xhigh"] }
                        ],
                        "description": "Thinking depth: 0/off/minimal, 1/low, 2/medium/high (default: 2)."
                    },
                    "native_search": {
                        "oneOf": [
                            { "type": "boolean" },
                            { "type": "string", "enum": ["auto"] }
                        ],
                        "description": "Optional Google Search grounding: true (required), \"auto\" (model decides), or false (default). Supported on gemini-neon and gemini-helium."
                    },
                    "images": {
                        "type": "array",
                        "maxItems": MAX_MCP_TOOL_IMAGES,
                        "description": "Optional inline data:image/... URLs (max 16 combined with documents).",
                        "items": image_item_schema
                    },
                    "documents": {
                        "type": "array",
                        "maxItems": MAX_MCP_TOOL_IMAGES,
                        "description": "Optional inline data:application/pdf;base64,... URLs (max 16 combined with images).",
                        "items": document_item_schema
                    }
                }
            }
        }),
        json!({
            "name": "gemini_search",
            "description": "Google Search-grounded query via Gemini Helium (default) or Gemini Neon with verified source citations and search metadata.",
            "inputSchema": {
                "type": "object",
                "additionalProperties": false,
                "required": ["query"],
                "properties": {
                    "query": {
                        "type": "string",
                        "description": "Public web search query (max 16 KiB by default; configurable via GATEWAY_NATIVE_SEARCH_MAX_PROMPT_BYTES)."
                    },
                    "system": {
                        "type": "string",
                        "description": "Optional formatting instructions."
                    },
                    "model": {
                        "type": "string",
                        "enum": ["gemini-helium", "gemini-hydrogen", "gemini-neon"],
                        "description": "gemini-helium (default; alias: gemini-hydrogen) or gemini-neon."
                    },
                    "thinking_level": {
                        "oneOf": [
                            { "type": "integer", "minimum": 0, "maximum": 2 },
                            { "type": "string", "enum": ["off", "none", "minimal", "low", "medium", "high", "xhigh"] }
                        ],
                        "description": "0..2 or effort label (default: 1 on gemini-helium, 2 on gemini-neon)."
                    },
                    "mode": {
                        "type": "string",
                        "enum": ["required", "auto"],
                        "description": "\"required\" (default, forces search grounding) or \"auto\" (model decides when to search)."
                    }
                }
            }
        }),
    ];

    if include_youtube {
        tools.push(json!({
            "name": "gemini_youtube",
            "description": "Analyze a public YouTube video via Gemini youtube_tool (non-temporary chat; best-effort cleanup).",
            "inputSchema": {
                "type": "object",
                "additionalProperties": false,
                "required": ["url"],
                "properties": {
                    "url": {
                        "type": "string",
                        "description": "Public YouTube URL (watch, youtu.be, shorts, live)."
                    },
                    "prompt": {
                        "type": "string",
                        "description": "Question or analysis request (default: summary with timestamps)."
                    },
                    "system": {
                        "type": "string",
                        "description": "Optional formatting instructions."
                    },
                    "model": {
                        "type": "string",
                        "enum": ["gemini-helium", "gemini-hydrogen", "gemini-neon"],
                        "description": "gemini-helium (default; alias: gemini-hydrogen) or gemini-neon (thinking 2)."
                    },
                    "thinking_level": {
                        "oneOf": [
                            { "type": "integer", "minimum": 0, "maximum": 2 },
                            { "type": "string", "enum": ["off", "none", "minimal", "low", "medium", "high", "xhigh"] }
                        ],
                        "description": "0..2 on gemini-helium (default: 1), or 2 on gemini-neon."
                    }
                }
            }
        }));
    }

    tools.push(json!({
        "name": "gemini_generate_image",
        "description": "Generate or edit an image via Nano Banana (temporaryChat: true; supports aspect_ratio and reference images).",
        "inputSchema": {
            "type": "object",
            "additionalProperties": false,
            "required": ["prompt"],
            "properties": {
                "prompt": {
                    "type": "string",
                    "description": "Image description or editing instruction."
                },
                "aspect_ratio": {
                    "type": "string",
                    "enum": ["1:1", "16:9", "9:16", "4:3", "3:4", "3:2", "2:3", "4:5", "5:4", "21:9"],
                    "description": "Optional aspect ratio (e.g. \"1:1\", \"16:9\", \"9:16\")."
                },
                "quality": {
                    "type": "string",
                    "enum": ["auto", "high", "hd", "standard"],
                    "description": "Optional image quality routing: auto, high (or hd), or standard."
                },
                "images": {
                    "type": "array",
                    "maxItems": MAX_IMAGE_GEN_REFERENCE_IMAGES,
                    "description": "Optional inline reference data:image/... URLs (max 4).",
                    "items": image_item_schema
                }
            }
        }
    }));

    tools.push(json!({
        "name": "gemini_generate_music",
        "description": "Generate an original MP3/MP4 music track (optional cover art) via Lyria 3.5 (temporaryChat: true).",
        "inputSchema": {
            "type": "object",
            "additionalProperties": false,
            "required": ["prompt"],
            "properties": {
                "prompt": {
                    "type": "string",
                    "description": "Style, mood, instruments, tempo, or lyrics."
                },
                "format": {
                    "type": "string",
                    "enum": ["mp3", "mp4"],
                    "description": "\"mp3\" (default) or \"mp4\" (with cover art)."
                },
                "include_cover": {
                    "type": "boolean",
                    "description": "Also download 1024x1024 album cover art."
                }
            }
        }
    }));

    tools.push(json!({
        "name": "gemini_generate_video",
        "description": "Generate a 16:9/9:16 MP4 video or animated GIF via Veo (optional reference images; AI Plus/Pro/Ultra; non-temporary chat with best-effort cleanup; HTTP /mcp 5.5 MiB inline cap).",
        "inputSchema": {
            "type": "object",
            "additionalProperties": false,
            "required": ["prompt"],
            "properties": {
                "prompt": {
                    "type": "string",
                    "description": "Scene, motion, camera, lighting, or audio description."
                },
                "aspect_ratio": {
                    "type": "string",
                    "enum": ["16:9", "9:16"],
                    "description": "\"16:9\" (default) or \"9:16\"."
                },
                "format": {
                    "type": "string",
                    "enum": ["mp4", "gif"],
                    "description": "\"mp4\" (default, video with audio) or \"gif\" (animated GIF)."
                },
                "images": {
                    "type": "array",
                    "maxItems": MAX_VIDEO_GEN_REFERENCE_IMAGES,
                    "description": "Optional inline reference data:image/... URLs for image-to-video (max 3).",
                    "items": image_item_schema
                },
                "include_thumbnail": {
                    "type": "boolean",
                    "description": "Also download the video thumbnail image."
                }
            }
        }
    }));

    tools.push(json!({
        "name": "gemini_quota",
        "description": "Check Gemini account availability, tier, and quota windows.",
        "inputSchema": {
            "type": "object",
            "additionalProperties": false,
            "properties": {}
        }
    }));

    tools.extend(crate::gateway::mcp_tasks::async_task_tool_definitions());
    for tool in &mut tools {
        annotate_mcp_tool(tool);
    }

    Value::Array(tools)
}

fn annotate_mcp_tool(tool: &mut Value) {
    let Some(obj) = tool.as_object_mut() else {
        return;
    };
    let name = obj
        .get("name")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let (title, ro, destr, idem, open_world) = match name.as_str() {
        "ask_gemini" => ("Ask Gemini", true, false, false, true),
        "gemini_search" => ("Gemini Web Search", true, false, false, true),
        "gemini_youtube" => ("Analyze YouTube Video", true, false, false, true),
        "gemini_generate_image" => ("Generate Image", false, false, false, false),
        "gemini_generate_music" => ("Generate Music", false, false, false, false),
        "gemini_generate_video" => ("Generate Video", false, false, false, false),
        "gemini_quota" => ("Check Gateway Quota", true, false, true, false),
        "gemini_task_start" => ("Start Async Task", false, false, false, true),
        "gemini_task_status" => ("Check Async Task Status", true, false, true, false),
        "gemini_task_cancel" => ("Cancel Async Task", false, false, true, false),
        _ => return,
    };
    obj.insert("title".into(), Value::String(title.into()));
    obj.insert(
        "annotations".into(),
        json!({
            "readOnlyHint": ro,
            "destructiveHint": destr,
            "idempotentHint": idem,
            "openWorldHint": open_world,
        }),
    );
    let output_schema = match name.as_str() {
        "gemini_quota" => Some(json!({
            "type": "object",
            "required": ["version", "ready", "eligibleAccounts", "totalAccounts", "verifiedAccounts", "tiers", "snapshotCount"],
            "properties": {
                "version": { "type": "string" },
                "ready": { "type": "boolean" },
                "eligibleAccounts": { "type": "integer" },
                "totalAccounts": { "type": "integer" },
                "verifiedAccounts": { "type": "integer" },
                "snapshotCount": { "type": "integer" },
                "tiers": {
                    "type": "array",
                    "items": {
                        "type": "object",
                        "required": ["tier", "accountCount", "snapshotCount", "windows", "remainingPercentAvg", "remainingPercentMin", "remainingPercentCount"],
                        "properties": {
                            "tier": { "type": "string" },
                            "accountCount": { "type": "integer" },
                            "snapshotCount": { "type": "integer" },
                            "windows": { "type": "array" },
                            "remainingPercentAvg": { "type": ["integer", "null"] },
                            "remainingPercentMin": { "type": ["integer", "null"] },
                            "remainingPercentCount": { "type": "integer" }
                        }
                    }
                }
            }
        })),
        "gemini_task_start" | "gemini_task_status" | "gemini_task_cancel" => Some(json!({
            "type": "object",
            "required": ["taskId", "status", "model", "createdAt", "updatedAt", "durationMs"],
            "properties": {
                "taskId": { "type": "string" },
                "status": { "type": "string" },
                "model": { "type": "string" },
                "thinkingLevel": { "type": ["string", "integer", "null"] },
                "createdAt": { "type": "string" },
                "updatedAt": { "type": "string" },
                "completedAt": { "type": ["string", "null"] },
                "output": { "type": ["string", "null"] },
                "nativeSearch": { "type": ["object", "null"] },
                "errorCode": { "type": ["string", "null"] },
                "errorMessage": { "type": ["string", "null"] },
                "durationMs": { "type": "integer" }
            }
        })),
        _ => None,
    };
    if let Some(schema) = output_schema {
        obj.insert("outputSchema".into(), schema);
    }
}

/// Filters MCP `tools/list` schemas according to the caller's `ApiGrant` scope and model allowlist.
#[must_use]
pub(crate) fn build_mcp_tool_definitions_for_grant(
    youtube_mode: YoutubeToolMode,
    grant: &ApiGrant,
) -> Value {
    let Value::Array(mut tools) = build_mcp_tool_definitions(youtube_mode) else {
        return Value::Array(Vec::new());
    };
    tools.retain_mut(|tool| {
        let name = tool
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        if !grant.allows_write() && !matches!(name.as_str(), "gemini_quota" | "gemini_task_status")
        {
            return false;
        }
        match name.as_str() {
            "gemini_generate_image" => grant.allows_model(image_native_model("")),
            "gemini_generate_music" => grant.allows_model(music_native_model("")),
            "gemini_generate_video" => grant.allows_model(VIDEO_NATIVE_MODEL),
            "ask_gemini" | "gemini_search" | "gemini_task_start" | "gemini_youtube" => {
                let default_model = match name.as_str() {
                    "gemini_search" | "gemini_youtube" => "gemini-helium",
                    _ => "gemini-neon",
                };
                let allowed_models: Vec<String> = if let Some(arr) = tool
                    .pointer_mut("/inputSchema/properties/model/enum")
                    .and_then(Value::as_array_mut)
                {
                    arr.retain(|v| v.as_str().is_some_and(|m| grant.allows_model(m)));
                    if arr.is_empty() {
                        return false;
                    }
                    arr.iter()
                        .filter_map(|v| v.as_str().map(str::to_string))
                        .collect()
                } else {
                    return true;
                };
                if !grant.allows_model(default_model) {
                    if let Some(req) = tool
                        .pointer_mut("/inputSchema/required")
                        .and_then(Value::as_array_mut)
                        && !req.iter().any(|v| v.as_str() == Some("model"))
                    {
                        req.push(Value::String("model".into()));
                    }
                    if let Some(prop) = tool
                        .pointer_mut("/inputSchema/properties/model")
                        .and_then(Value::as_object_mut)
                    {
                        prop.insert(
                            "description".into(),
                            Value::String(format!(
                                "Required model ID for this key (allowed: {}).",
                                allowed_models.join(", ")
                            )),
                        );
                    }
                }
                true
            }
            _ => true,
        }
    });
    Value::Array(tools)
}

fn extract_inline_image_urls(
    raw: Option<&Value>,
    max_items: usize,
    validate_bytes: bool,
    cumulative_bytes: &mut usize,
) -> Result<Vec<String>, McpToolOutcome> {
    let Some(val) = raw else {
        return Ok(Vec::new());
    };
    let Some(arr) = val.as_array() else {
        return Err(McpToolOutcome::InvalidParams(
            "Invalid params: `images` must be an array".into(),
        ));
    };
    if arr.len() > max_items {
        return Err(McpToolOutcome::ExecutionError(
            GatewayFault::new("IMAGE_COUNT_EXCEEDED", 413)
                .with_public_message(format!("Too many images (max {max_items}).")),
        ));
    }
    let mut urls = Vec::with_capacity(arr.len());
    for item in arr {
        let Some(obj) = item.as_object() else {
            return Err(McpToolOutcome::InvalidParams(
                "Invalid params: each image entry must be an object with `url`".into(),
            ));
        };
        if obj.contains_key("path") {
            return Err(McpToolOutcome::ExecutionError(
                GatewayFault::bad_request("LOCAL_IMAGE_PATH_DISABLED").with_public_message(
                    "Local filesystem `images[].path` is disabled on HTTP /mcp; pass inline `data:image/...` in `url` instead.",
                ),
            ));
        }
        if obj.keys().any(|k| k != "url") {
            return Err(McpToolOutcome::InvalidParams(
                "Invalid params: unexpected key in `images[]`".into(),
            ));
        }
        let Some(u) = obj
            .get("url")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            return Err(McpToolOutcome::InvalidParams(
                "Invalid params: each image entry must specify an inline `data:image/...` `url`"
                    .into(),
            ));
        };
        if !u.starts_with("data:") {
            return Err(McpToolOutcome::ExecutionError(
                GatewayFault::bad_request("UNSUPPORTED_IMAGE_URL").with_public_message(
                    "Each image entry must specify an inline `data:image/...` `url`.",
                ),
            ));
        }
        if validate_bytes {
            let decoded =
                decode_inline_image_data_url(u).map_err(McpToolOutcome::ExecutionError)?;
            *cumulative_bytes = cumulative_bytes.saturating_add(decoded.bytes.len());
            if *cumulative_bytes > MAX_TOTAL_MEDIA_BYTES {
                return Err(McpToolOutcome::ExecutionError(GatewayFault::new(
                    "MEDIA_TOO_LARGE",
                    413,
                )));
            }
        }
        urls.push(u.to_string());
    }
    Ok(urls)
}

fn extract_inline_document_parts(
    raw: Option<&Value>,
    max_items: usize,
    cumulative_bytes: &mut usize,
) -> Result<Vec<Value>, McpToolOutcome> {
    let Some(val) = raw else {
        return Ok(Vec::new());
    };
    let Some(arr) = val.as_array() else {
        return Err(McpToolOutcome::InvalidParams(
            "Invalid params: `documents` must be an array".into(),
        ));
    };
    if arr.len() > max_items {
        return Err(McpToolOutcome::ExecutionError(
            GatewayFault::new("IMAGE_COUNT_EXCEEDED", 413)
                .with_public_message(format!("Too many documents (max {max_items}).")),
        ));
    }
    let mut parts = Vec::with_capacity(arr.len());
    for item in arr {
        let Some(obj) = item.as_object() else {
            return Err(McpToolOutcome::InvalidParams(
                "Invalid params: each document entry must be an object with `url`".into(),
            ));
        };
        if obj.contains_key("path") {
            return Err(McpToolOutcome::ExecutionError(
                GatewayFault::bad_request("LOCAL_DOCUMENT_PATH_DISABLED").with_public_message(
                    "Local filesystem `documents[].path` is disabled on HTTP /mcp; pass inline `data:application/pdf;base64,...` in `url` instead.",
                ),
            ));
        }
        if obj.keys().any(|k| k != "url") {
            return Err(McpToolOutcome::InvalidParams(
                "Invalid params: unexpected key in `documents[]`".into(),
            ));
        }
        let Some(u) = obj
            .get("url")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            return Err(McpToolOutcome::InvalidParams(
                "Invalid params: each document entry must specify an inline `data:application/pdf;base64,...` `url`"
                    .into(),
            ));
        };
        if !u.starts_with("data:") {
            return Err(McpToolOutcome::ExecutionError(
                GatewayFault::bad_request("UNSUPPORTED_DOCUMENT_URL").with_public_message(
                    "Each document entry must specify an inline `data:application/pdf;base64,...` `url`.",
                ),
            ));
        }
        let decoded = decode_inline_pdf_data_url(u).map_err(McpToolOutcome::ExecutionError)?;
        *cumulative_bytes = cumulative_bytes.saturating_add(decoded.len());
        if *cumulative_bytes > MAX_TOTAL_MEDIA_BYTES {
            return Err(McpToolOutcome::ExecutionError(GatewayFault::new(
                "MEDIA_TOO_LARGE",
                413,
            )));
        }
        parts.push(json!({ "type": "file", "file": { "file_data": u } }));
    }
    Ok(parts)
}

pub(crate) fn prepare_mcp_tool_call(
    tool_name: &str,
    args: &Value,
    youtube_enabled: bool,
    max_prompt_bytes: usize,
    max_request_images: usize,
    thinking: ThinkingPolicy,
) -> Result<PreparedMcpTool, McpToolOutcome> {
    let Some(ao) = args.as_object() else {
        return Err(McpToolOutcome::InvalidParams(
            "Invalid params: `arguments` must be an object".into(),
        ));
    };
    let check_keys = |allowed: &[&str]| -> Result<(), McpToolOutcome> {
        if ao.keys().any(|k| !allowed.contains(&k.as_str())) {
            return Err(McpToolOutcome::InvalidParams(
                "Invalid params: unexpected tool argument".into(),
            ));
        }
        Ok(())
    };
    let opt_str = |key: &str| -> Result<Option<&str>, McpToolOutcome> {
        match ao.get(key) {
            None => Ok(None),
            Some(Value::String(s)) => Ok(Some(s.as_str())),
            Some(_) => Err(McpToolOutcome::InvalidParams(format!(
                "Invalid params: `{key}` must be a string"
            ))),
        }
    };
    let parse_thinking = |val: Option<&Value>, default_level: u8| -> Result<u8, McpToolOutcome> {
        match val {
            None | Some(Value::Null) => Ok(default_level),
            Some(Value::Number(n)) => n
                .as_u64()
                .and_then(|v| u8::try_from(v).ok())
                .filter(|&v| v <= 2)
                .ok_or_else(|| {
                    McpToolOutcome::InvalidParams(
                        "Invalid params: `thinking_level` must be 0..=2".into(),
                    )
                }),
            Some(Value::String(s)) => match s.trim().to_ascii_lowercase().as_str() {
                "off" => Ok(0),
                other => reasoning_effort_level(other).ok_or_else(|| {
                    McpToolOutcome::InvalidParams(
                        "Invalid params: unsupported `thinking_level`".into(),
                    )
                }),
            },
            _ => Err(McpToolOutcome::InvalidParams(
                "Invalid params: invalid `thinking_level`".into(),
            )),
        }
    };
    let reject_output_paths = |keys: &[&str]| -> Result<(), McpToolOutcome> {
        for &k in keys {
            if let Some(v) = ao.get(k)
                && !v.is_null()
            {
                return Err(McpToolOutcome::ExecutionError(
                    GatewayFault::bad_request("OUTPUT_PATH_DISABLED").with_public_message(
                        "`output_path` is only supported in local stdio mode, not on HTTP /mcp.",
                    ),
                ));
            }
        }
        Ok(())
    };

    match tool_name {
        "ask_gemini" => {
            check_keys(&[
                "prompt",
                "system",
                "model",
                "thinking_level",
                "native_search",
                "images",
                "documents",
            ])?;
            let prompt = opt_str("prompt")?
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    McpToolOutcome::InvalidParams(
                        "Invalid params: `prompt` must be a non-empty string".into(),
                    )
                })?;
            let raw_model = opt_str("model")?.unwrap_or("gemini-neon");
            let model = canonical_model(raw_model.trim());
            let uncontrolled = if model_carries_thinking_control(model) {
                2
            } else {
                thinking.uncontrolled_level(2)
            };
            let thinking_level = parse_thinking(ao.get("thinking_level"), uncontrolled)?;
            let effective_cap = if max_request_images == 0 {
                MAX_MCP_TOOL_IMAGES
            } else {
                max_request_images.min(MAX_MCP_TOOL_IMAGES)
            };
            let mut cumulative_bytes = 0usize;
            let image_urls = extract_inline_image_urls(
                ao.get("images"),
                effective_cap,
                true,
                &mut cumulative_bytes,
            )?;
            let doc_parts = extract_inline_document_parts(
                ao.get("documents"),
                effective_cap,
                &mut cumulative_bytes,
            )?;
            if image_urls.len() + doc_parts.len() > effective_cap {
                return Err(McpToolOutcome::ExecutionError(
                    GatewayFault::new("IMAGE_COUNT_EXCEEDED", 413).with_public_message(format!(
                        "Too many attachments (max {effective_cap} combined images and PDF documents)."
                    )),
                ));
            }
            let mut msgs = Vec::new();
            if let Some(sys) = opt_str("system")?.filter(|s| !s.trim().is_empty()) {
                msgs.push(json!({ "role": "system", "content": sys }));
            }
            if image_urls.is_empty() && doc_parts.is_empty() {
                msgs.push(json!({ "role": "user", "content": prompt }));
            } else {
                let mut parts = vec![json!({ "type": "text", "text": prompt })];
                for u in image_urls {
                    parts.push(
                        json!({ "type": "image_url", "image_url": { "url": u, "detail": "auto" } }),
                    );
                }
                parts.extend(doc_parts);
                msgs.push(json!({ "role": "user", "content": parts }));
            }
            let native_search = match ao.get("native_search") {
                None => None,
                Some(Value::Bool(b)) => Some(Value::Bool(*b)),
                Some(Value::String(s)) if s == "auto" => Some(Value::String("auto".into())),
                Some(_) => {
                    return Err(McpToolOutcome::InvalidParams(
                        "Invalid params: `native_search` must be a boolean or \"auto\"".into(),
                    ));
                }
            };
            let mut chat_obj = Map::new();
            chat_obj.insert("model".into(), Value::String(model.to_string()));
            chat_obj.insert("thinking_level".into(), Value::from(thinking_level));
            if let Some(ns) = native_search {
                chat_obj.insert("native_search".into(), ns);
            }
            chat_obj.insert("messages".into(), Value::Array(msgs));
            let chat_body = Value::Object(chat_obj);
            let norm = normalize_chat_request_with_policy(&chat_body, thinking).map_err(|e| {
                McpToolOutcome::InvalidParams(format!("Invalid params: {}", e.code))
            })?;
            let is_search = norm.native_search.is_enabled();
            Ok(PreparedMcpTool::Chat {
                chat_body,
                norm: Box::new(norm),
                is_search,
                is_youtube: false,
            })
        }
        "gemini_search" => {
            check_keys(&["query", "system", "model", "thinking_level", "mode"])?;
            let query = opt_str("query")?
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    McpToolOutcome::InvalidParams(
                        "Invalid params: `query` must be a non-empty string".into(),
                    )
                })?;
            let raw_model = opt_str("model")?.unwrap_or("gemini-helium");
            let model = canonical_model(raw_model.trim());
            let default_tl = if model == "gemini-neon" { 2 } else { 1 };
            let thinking_level = parse_thinking(ao.get("thinking_level"), default_tl)?;
            let native_search = match opt_str("mode")? {
                None | Some("required") => Value::Bool(true),
                Some("auto") => Value::String("auto".into()),
                Some(_) => {
                    return Err(McpToolOutcome::InvalidParams(
                        "Invalid params: `mode` must be \"required\" or \"auto\"".into(),
                    ));
                }
            };
            let mut msgs = Vec::new();
            if let Some(sys) = opt_str("system")?.filter(|s| !s.trim().is_empty()) {
                msgs.push(json!({ "role": "system", "content": sys }));
            }
            msgs.push(json!({ "role": "user", "content": query }));
            let chat_body = json!({
                "model": model,
                "thinking_level": thinking_level,
                "native_search": native_search,
                "messages": msgs
            });
            let norm = normalize_chat_request_with_policy(&chat_body, thinking).map_err(|e| {
                McpToolOutcome::InvalidParams(format!("Invalid params: {}", e.code))
            })?;
            Ok(PreparedMcpTool::Chat {
                chat_body,
                norm: Box::new(norm),
                is_search: true,
                is_youtube: false,
            })
        }
        "gemini_youtube" => {
            if !youtube_enabled {
                return Err(McpToolOutcome::ExecutionError(GatewayFault::new(
                    "NATIVE_YOUTUBE_DISABLED",
                    403,
                )));
            }
            check_keys(&["url", "prompt", "system", "model", "thinking_level"])?;
            let raw_url = opt_str("url")?.unwrap_or("");
            let vid = extract_public_youtube_video_id(raw_url).ok_or_else(|| {
                McpToolOutcome::InvalidParams("Invalid params: INVALID_YOUTUBE_URL".into())
            })?;
            let prompt = opt_str("prompt")?
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("Summarize key takeaways with timestamps.");
            let raw_model = opt_str("model")?.unwrap_or("gemini-helium");
            let model = canonical_model(raw_model.trim());
            let default_tl = if model == "gemini-neon" { 2 } else { 1 };
            let thinking_level = parse_thinking(ao.get("thinking_level"), default_tl)?;
            let mut msgs = Vec::new();
            if let Some(sys) = opt_str("system")?.filter(|s| !s.trim().is_empty()) {
                msgs.push(json!({ "role": "system", "content": sys }));
            }
            msgs.push(json!({
                "role": "user",
                "content": format!("https://www.youtube.com/watch?v={vid}\n\n{prompt}")
            }));
            let chat_body = json!({
                "model": model,
                "thinking_level": thinking_level,
                "native_youtube": true,
                "messages": msgs
            });
            let norm = normalize_chat_request_with_policy(&chat_body, thinking).map_err(|e| {
                McpToolOutcome::InvalidParams(format!("Invalid params: {}", e.code))
            })?;
            Ok(PreparedMcpTool::Chat {
                chat_body,
                norm: Box::new(norm),
                is_search: false,
                is_youtube: true,
            })
        }
        "gemini_generate_image" => {
            reject_output_paths(&["output_path"])?;
            check_keys(&["prompt", "aspect_ratio", "quality", "images", "output_path"])?;
            let _ = opt_str("prompt")?;
            let _ = opt_str("aspect_ratio")?;
            if let Some(q) = ao.get("quality")
                && !q.is_string()
            {
                return Err(McpToolOutcome::InvalidParams(
                    "Invalid params: INVALID_IMAGE_QUALITY".into(),
                ));
            }
            let effective_refs = if max_request_images == 0 {
                MAX_IMAGE_GEN_REFERENCE_IMAGES
            } else {
                max_request_images.min(MAX_IMAGE_GEN_REFERENCE_IMAGES)
            };
            let mut cumulative_bytes = 0usize;
            let ref_urls = extract_inline_image_urls(
                ao.get("images"),
                effective_refs,
                false,
                &mut cumulative_bytes,
            )?;
            let mut mapped = Map::new();
            if let Some(p) = ao.get("prompt") {
                mapped.insert("prompt".into(), p.clone());
            }
            if let Some(ar) = ao.get("aspect_ratio") {
                mapped.insert("aspect_ratio".into(), ar.clone());
            }
            if let Some(q) = ao.get("quality") {
                mapped.insert("quality".into(), q.clone());
            }
            if !ref_urls.is_empty() {
                mapped.insert(
                    "images".into(),
                    Value::Array(ref_urls.into_iter().map(Value::String).collect()),
                );
            }
            let req = crate::openai::contract::normalize_image_generation_request_opts(
                &Value::Object(mapped),
                max_prompt_bytes,
                effective_refs,
                false,
            )
            .map_err(|e| McpToolOutcome::InvalidParams(format!("Invalid params: {}", e.code)))?;
            Ok(PreparedMcpTool::Image(req))
        }
        "gemini_generate_music" => {
            reject_output_paths(&["output_path", "cover_output_path"])?;
            check_keys(&[
                "prompt",
                "format",
                "include_cover",
                "output_path",
                "cover_output_path",
            ])?;
            let mut cleaned = ao.clone();
            cleaned.remove("output_path");
            cleaned.remove("cover_output_path");
            let req = normalize_music_generation_request(&Value::Object(cleaned), max_prompt_bytes)
                .map_err(|e| {
                    McpToolOutcome::InvalidParams(format!("Invalid params: {}", e.code))
                })?;
            Ok(PreparedMcpTool::Music(req))
        }
        "gemini_generate_video" => {
            reject_output_paths(&["output_path", "thumbnail_output_path"])?;
            check_keys(&[
                "prompt",
                "aspect_ratio",
                "format",
                "images",
                "include_thumbnail",
                "output_path",
                "thumbnail_output_path",
            ])?;
            let effective_refs = if max_request_images == 0 {
                MAX_VIDEO_GEN_REFERENCE_IMAGES
            } else {
                max_request_images.min(MAX_VIDEO_GEN_REFERENCE_IMAGES)
            };
            let mut cumulative_bytes = 0usize;
            let ref_urls = extract_inline_image_urls(
                ao.get("images"),
                effective_refs,
                false,
                &mut cumulative_bytes,
            )?;
            let mut mapped = ao.clone();
            mapped.remove("output_path");
            mapped.remove("thumbnail_output_path");
            if ref_urls.is_empty() {
                mapped.remove("images");
            } else {
                mapped.insert(
                    "images".into(),
                    Value::Array(ref_urls.into_iter().map(Value::String).collect()),
                );
            }
            let req = normalize_video_generation_request(
                &Value::Object(mapped),
                max_prompt_bytes,
                effective_refs,
            )
            .map_err(|e| McpToolOutcome::InvalidParams(format!("Invalid params: {}", e.code)))?;
            Ok(PreparedMcpTool::Video(req))
        }
        _ => Err(McpToolOutcome::InvalidParams(format!(
            "Unknown tool: {tool_name}"
        ))),
    }
}

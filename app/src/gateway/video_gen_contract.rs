//! Synchronous request normalization, prompt framing, filename sanitization, and
//! monotonic Veo block state accumulator for native Veo video/GIF generation.

use serde_json::Value;

use crate::gateway::error::GatewayFault;
use crate::openai::media_validate::{ValidatedReferenceImage, normalize_reference_images};
use crate::wire::robin_media::{
    DecodedGeneratedGif, DecodedGeneratedVideo, DecodedVideoError, DecodedVideoState,
};
use crate::wire::terms::sanitize_upstream_message;

pub const MAX_VIDEO_PROMPT_BYTES: usize = 32 * 1024;
pub const MAX_VIDEO_GEN_REFERENCE_IMAGES: usize = 3;
pub const MAX_VIDEO_DOWNLOAD_BYTES: usize = 100 * 1024 * 1024;
pub const MAX_HTTP_JSON_VIDEO_BYTES: usize = 32 * 1024 * 1024;
pub const MAX_VIDEO_THUMBNAIL_BYTES: usize = 20 * 1024 * 1024;

#[derive(Debug, Clone)]
pub struct NormalizedVideoGenRequest {
    pub prompt: String,
    pub model: String,
    pub aspect_ratio: String,
    pub format: String,
    pub include_thumbnail: bool,
    pub images: Vec<ValidatedReferenceImage>,
}

#[derive(Debug, Clone)]
pub struct GeneratedVideo {
    pub account_id: String,
    pub created: u64,
    pub b64_json: String,
    pub format: String,
    pub aspect_ratio: String,
    pub mime_type: &'static str,
    pub filename: String,
    pub bytes_len: usize,
    pub width: Option<u32>,
    pub height: Option<u32>,
    pub duration_ms: Option<u64>,
    pub thumbnail_b64_json: Option<String>,
    pub thumbnail_mime_type: Option<&'static str>,
    pub thumbnail_width: Option<u32>,
    pub thumbnail_height: Option<u32>,
    pub model: String,
    pub attribution: Option<String>,
    pub conversation_cleaned_up: Option<bool>,
}

/// Validates `/v1/videos/generations` request payloads.
pub fn normalize_video_generation_request(
    body: &Value,
    max_prompt_bytes: usize,
    max_request_images: usize,
) -> Result<NormalizedVideoGenRequest, GatewayFault> {
    let Some(obj) = body.as_object() else {
        return Err(GatewayFault::bad_request("INVALID_REQUEST_BODY")
            .with_public_message("Request body must be a JSON object."));
    };
    for key in obj.keys() {
        if !matches!(
            key.as_str(),
            "prompt" | "model" | "aspect_ratio" | "format" | "include_thumbnail" | "images"
        ) {
            return Err(GatewayFault::bad_request("UNSUPPORTED_PARAMETER").with_param(key));
        }
    }
    let effective_limit = if max_prompt_bytes > 0 {
        max_prompt_bytes.min(MAX_VIDEO_PROMPT_BYTES)
    } else {
        MAX_VIDEO_PROMPT_BYTES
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
        return Err(GatewayFault::new("PROMPT_TOO_LARGE", 413));
    }
    let raw_model = match obj.get("model") {
        None | Some(Value::Null) => "veo",
        Some(Value::String(s)) if !s.trim().is_empty() => s.trim(),
        _ => return Err(GatewayFault::bad_request("UNSUPPORTED_MODEL")),
    };
    let model_lc = raw_model.to_ascii_lowercase();
    if !matches!(model_lc.as_str(), "veo" | "veo-3") {
        return Err(
            GatewayFault::bad_request("UNSUPPORTED_MODEL").with_public_message(format!(
                "Unsupported video generation model \"{raw_model}\". Supported: veo, veo-3"
            )),
        );
    }
    let aspect_ratio = match obj.get("aspect_ratio") {
        None | Some(Value::Null) => "16:9".to_string(),
        Some(Value::String(s)) => match s.trim().to_ascii_lowercase().as_str() {
            "" | "16:9" | "landscape" => "16:9".to_string(),
            "9:16" | "portrait" => "9:16".to_string(),
            _ => {
                return Err(
                    GatewayFault::bad_request("INVALID_ASPECT_RATIO").with_public_message(
                        "`aspect_ratio` must be \"16:9\" (landscape) or \"9:16\" (portrait).",
                    ),
                );
            }
        },
        _ => return Err(GatewayFault::bad_request("INVALID_ASPECT_RATIO")),
    };
    let format = match obj.get("format") {
        None | Some(Value::Null) => "mp4".to_string(),
        Some(Value::String(s)) => match s.trim().to_ascii_lowercase().as_str() {
            "" | "mp4" => "mp4".to_string(),
            "gif" => "gif".to_string(),
            _ => {
                return Err(GatewayFault::bad_request("UNSUPPORTED_VIDEO_FORMAT")
                    .with_public_message("`format` must be \"mp4\" or \"gif\"."));
            }
        },
        _ => return Err(GatewayFault::bad_request("UNSUPPORTED_VIDEO_FORMAT")),
    };
    let include_thumbnail = match obj.get("include_thumbnail") {
        None | Some(Value::Null) => false,
        Some(Value::Bool(b)) => *b,
        _ => return Err(GatewayFault::bad_request("INVALID_INCLUDE_THUMBNAIL")),
    };
    let images = normalize_reference_images(
        obj.get("images"),
        MAX_VIDEO_GEN_REFERENCE_IMAGES,
        max_request_images,
    )?;
    Ok(NormalizedVideoGenRequest {
        prompt: prompt.to_string(),
        model: model_lc,
        aspect_ratio,
        format,
        include_thumbnail,
        images,
    })
}

fn has_word_prefix(lc: &str, prefix: &str) -> bool {
    lc.strip_prefix(prefix).is_some_and(|rest| {
        rest.chars()
            .next()
            .is_none_or(|c| !c.is_ascii_alphanumeric() && c != '_')
    })
}

pub(crate) fn build_video_prompt(prompt: &str, format: &str, has_refs: bool) -> String {
    let lc = prompt.trim().to_ascii_lowercase();
    if format == "gif" {
        if has_word_prefix(&lc, "generate gif") || has_word_prefix(&lc, "generate an animated gif")
        {
            return prompt.to_string();
        }
        if has_refs {
            format!("Generate an animated GIF based on the attached reference image(s): {prompt}")
        } else {
            format!("Generate an animated GIF: {prompt}")
        }
    } else {
        if has_word_prefix(&lc, "generate a video") {
            return prompt.to_string();
        }
        if has_refs {
            format!("Generate a video based on the attached reference image(s): {prompt}")
        } else {
            format!("Generate a video: {prompt}")
        }
    }
}

pub(crate) fn sanitize_video_filename(raw: Option<&str>, format: &str) -> String {
    let fallback = if format == "gif" {
        "gemini-gif.gif"
    } else {
        "gemini-video.mp4"
    };
    let Some(base) = raw
        .map(str::trim)
        .and_then(|s| s.rsplit(['/', '\\']).next())
        .filter(|s| !s.is_empty() && s.len() <= 80)
    else {
        return fallback.to_string();
    };
    let valid = base
        .as_bytes()
        .first()
        .is_some_and(u8::is_ascii_alphanumeric)
        && !base.contains("..")
        && base
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'));
    if !valid {
        return fallback.to_string();
    }
    let ext = if format == "gif" { ".gif" } else { ".mp4" };
    let stem = base
        .rsplit_once('.')
        .filter(|(_, e)| {
            matches!(
                e.to_ascii_lowercase().as_str(),
                "mp4" | "webm" | "mov" | "gif"
            )
        })
        .map_or(base, |(s, _)| s);
    let candidate = format!("{stem}{ext}");
    if !stem.is_empty() && candidate.len() <= 80 {
        candidate
    } else {
        fallback.to_string()
    }
}

pub(crate) fn map_video_error(err: &DecodedVideoError) -> GatewayFault {
    let (code, status) = match err.error_type {
        2 | 3 => ("VIDEO_GENERATION_REJECTED", 422),
        5 => ("NATIVE_QUOTA_EXHAUSTED", 429),
        6 => ("REQUEST_CANCELLED", 499),
        _ => ("VIDEO_GENERATION_FAILED", 502),
    };
    let mut f = GatewayFault::new(code, status).with_generation_committed(true);
    if let Some(msg) = sanitize_upstream_message(err.user_message.as_deref()) {
        f = f.with_public_message(msg);
    }
    f
}

pub(crate) fn video_no_output_fault(committed: bool) -> GatewayFault {
    GatewayFault::new("VIDEO_GENERATION_NO_VIDEO", 502).with_generation_committed(committed)
}

#[derive(Debug, Default)]
pub(crate) struct VideoBlockAccumulator {
    pub video: Option<DecodedGeneratedVideo>,
    pub gif: Option<DecodedGeneratedGif>,
    pub pending: bool,
    pub error: Option<DecodedVideoError>,
    pub malformed: bool,
    pub has_evidence: bool,
    pub attribution: Option<String>,
    pub model_display: Option<String>,
    pub downgrade_reason: Option<u64>,
}

impl VideoBlockAccumulator {
    pub(crate) fn apply(&mut self, state: DecodedVideoState, is_gif: bool) {
        if state.malformed {
            self.malformed = true;
        }
        if state.has_generated_video_evidence {
            self.has_evidence = true;
        }
        if state.downgrade_reason.is_some() {
            self.downgrade_reason = state.downgrade_reason;
        }
        if state.attribution.is_some() {
            self.attribution = state.attribution;
        }
        if state.model_display_name.is_some() {
            self.model_display = state.model_display_name;
        }
        // Atomic monotonic block transition:
        // error > available > pending, clearing stale prior state on each transition.
        if let Some(e) = state.errors.into_iter().next() {
            self.error = Some(e);
            self.video = None;
            self.gif = None;
            self.pending = false;
            return;
        }
        if is_gif {
            if let Some(g) = state.gifs.into_iter().last() {
                self.gif = Some(g);
                self.video = None;
                self.pending = false;
                self.error = None;
                return;
            }
        } else if let Some(v) = state.videos.into_iter().last() {
            self.video = Some(v);
            self.gif = None;
            self.pending = false;
            self.error = None;
            return;
        }
        if !state.pending_messages.is_empty() {
            self.pending = true;
            self.video = None;
            self.gif = None;
            self.error = None;
        }
    }

    pub(crate) fn has_target_asset(&self, is_gif: bool) -> bool {
        if is_gif {
            self.gif.is_some()
        } else {
            self.video.is_some()
        }
    }
}

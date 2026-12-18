//! OAuth Scotty resumable multimodal upload, per-account LRU SHA-256 TTL blob cache,
//! intra-batch deduplication, bounded `NATIVE_IMAGE_UPLOAD_RESET` recovery, pre-frame stale-blob
//! eviction, structural media extraction, and SSRF-safe remote image fetch (`G-09`).

use std::collections::HashMap;
use std::time::{Duration, Instant};

use base64::Engine;
use base64::engine::general_purpose::{STANDARD, STANDARD_NO_PAD, URL_SAFE, URL_SAFE_NO_PAD};
use bytes::Bytes;
use http::{HeaderMap, HeaderValue, Method};
use serde_json::Value;
use url::Url;

pub use crate::gateway::blob_cache::{
    BLOB_CACHE_MAX_ENTRIES, BLOB_CACHE_TTL, ScottyBlobCache, ScottyCacheKey, sha256_hex,
};
use crate::gateway::environment::EnvSnapshot;
use crate::gateway::error::GatewayFault;
pub use crate::gateway::remote_media::{
    fetch_remote_media_ssrf_safe, is_disallowed_remote_hostname, starts_with_http_scheme,
};
use crate::openai::media_validate::{
    MAX_MEDIA_ATTACHMENTS, MAX_MEDIA_BYTES, MAX_TOTAL_MEDIA_BYTES, audio_format_to_mime,
    decode_inline_image_data_url, decode_inline_pdf_data_url, decode_inline_video_data_url,
    decode_strict_base64, validate_document_filename, validate_media_container,
};
use crate::wire::robin::{NativeAttachment, attachment_extension_for_mime};
use crate::wire::transport::{send_h2_request_with_method, send_http1_request};
use crate::wire::user_agent::outbound_user_agent_header;

pub const DEFAULT_SCOTTY_UPLOAD_ENDPOINT: &str = "https://push.clients6.google.com/upload/";
pub const MAX_MEDIA_ITEM_BYTES: usize = MAX_MEDIA_BYTES;
pub const MAX_TURN_MEDIA_TOTAL_BYTES: usize = MAX_TOTAL_MEDIA_BYTES;
const SCOTTY_PUSH_ID: &str = "feeds/mcudyrk2a4khkz";
const MAX_UPLOAD_RESET_RETRIES: usize = 2;
const UPLOAD_RESET_RETRY_DELAY: Duration = Duration::from_millis(200);

/// Upstream rejection codes eligible for pre-frame stale-blob cache eviction.
pub const STALE_BLOB_REJECTION_CODES: [&str; 4] = [
    "NATIVE_HTTP_REJECTED",
    "NATIVE_INVALID_STATUS",
    "NATIVE_PRECONDITION_REQUIRED",
    "NATIVE_TURN_FAILED",
];

#[must_use]
pub fn is_stale_blob_rejection(code: &str) -> bool {
    STALE_BLOB_REJECTION_CODES.contains(&code)
}

/// Decoded or deferred multimodal attachment extracted from an OpenAI/Responses/Anthropic/Vertex request.
#[derive(Debug, Clone)]
pub struct ExtractedMediaItem {
    pub filename: String,
    pub mime_type: String,
    pub source: MediaSource,
}

#[derive(Debug, Clone)]
pub enum MediaSource {
    InlineBytes(Bytes),
    RemoteHttpsUrl(String),
}

/// Output of [`resolve_native_image_attachments`] including cached keys used for pre-frame eviction.
#[derive(Debug, Clone, Default)]
pub struct ResolvedAttachments {
    pub attachments: Vec<NativeAttachment>,
    pub used_cached_keys: Vec<ScottyCacheKey>,
}

/// Sniffs common binary MIME types from magic bytes (`PNG`, `JPEG`, `GIF`, `WebP`, `PDF`).
#[must_use]
pub fn sniff_mime_type(bytes: &[u8]) -> Option<&'static str> {
    if bytes.starts_with(b"\x89PNG\r\n\x1a\n") {
        Some("image/png")
    } else if bytes.starts_with(&[0xff, 0xd8, 0xff]) {
        Some("image/jpeg")
    } else if bytes.starts_with(b"GIF87a") || bytes.starts_with(b"GIF89a") {
        Some("image/gif")
    } else if bytes.starts_with(b"RIFF") && bytes.get(8..12) == Some(b"WEBP".as_slice()) {
        Some("image/webp")
    } else if bytes.starts_with(b"%PDF-") {
        Some("application/pdf")
    } else {
        None
    }
}

/// Decodes standard or URL-safe base64 for inline text attachments (`data:text/...`).
pub fn decode_flexible_base64(raw: &str) -> Result<Vec<u8>, GatewayFault> {
    let max_encoded = MAX_MEDIA_ITEM_BYTES.div_ceil(3).saturating_mul(4);
    let mut cleaned = Vec::with_capacity(raw.len().min(max_encoded));
    for b in raw.bytes() {
        if b.is_ascii_whitespace() {
            continue;
        }
        if cleaned.len() >= max_encoded {
            return Err(GatewayFault::new("MEDIA_TOO_LARGE", 413));
        }
        cleaned.push(b);
    }
    if cleaned.is_empty() {
        return Err(GatewayFault::bad_request("INVALID_MEDIA_PAYLOAD"));
    }
    let decoded = STANDARD
        .decode(&cleaned)
        .or_else(|_| STANDARD_NO_PAD.decode(&cleaned))
        .or_else(|_| URL_SAFE.decode(&cleaned))
        .or_else(|_| URL_SAFE_NO_PAD.decode(&cleaned))
        .map_err(|_| GatewayFault::bad_request("INVALID_MEDIA_PAYLOAD"))?;
    if decoded.len() > MAX_MEDIA_ITEM_BYTES {
        return Err(GatewayFault::new("MEDIA_TOO_LARGE", 413));
    }
    Ok(decoded)
}

/// Parses an image URL (`https://...` or `data:image/...;base64,...`) strictly.
fn parse_image_url_item(
    raw: &str,
    index: usize,
    allow_remote_images: bool,
) -> Result<Option<ExtractedMediaItem>, GatewayFault> {
    if raw.is_empty() {
        return Err(GatewayFault::bad_request("INVALID_IMAGE_URL"));
    }
    if starts_with_http_scheme(raw) {
        if !allow_remote_images {
            return Err(GatewayFault::new("REMOTE_IMAGES_DISABLED", 403));
        }
        if raw.len() > 8192 || raw.bytes().any(|b| b <= 0x20 || b == 0x7f || b == b'\\') {
            return Err(GatewayFault::bad_request("INVALID_IMAGE_URL"));
        }
        let u = Url::parse(raw).map_err(|_| GatewayFault::bad_request("INVALID_IMAGE_URL"))?;
        if !u.username().is_empty() || u.password().is_some() || u.fragment().is_some() {
            return Err(GatewayFault::bad_request("INVALID_IMAGE_URL"));
        }
        return Ok(Some(ExtractedMediaItem {
            filename: format!("image-{index}.png"),
            mime_type: "image/png".into(),
            source: MediaSource::RemoteHttpsUrl(raw.to_string()),
        }));
    }
    let validated = decode_inline_image_data_url(raw)?;
    let ext = attachment_extension_for_mime(&validated.mime_type).unwrap_or("png");
    Ok(Some(ExtractedMediaItem {
        filename: format!("image-{index}.{ext}"),
        mime_type: validated.mime_type,
        source: MediaSource::InlineBytes(Bytes::from(validated.bytes)),
    }))
}

/// Extracts all supported multimodal attachments from `OpenAI` Chat `messages` or Responses `input`
/// (`image_url`, `input_image`, `file` PDF, `input_file` PDF, `input_audio`, `video_url`) using
/// default settings (`allow_remote_images = false`, `max_request_images = 256`).
pub fn extract_media_items_from_body(
    body: &Value,
) -> Result<Vec<ExtractedMediaItem>, GatewayFault> {
    extract_media_items_with_limits(body, false, MAX_MEDIA_ATTACHMENTS)
}

/// Extracts and structurally validates all multimodal attachments enforcing `allow_remote_images`,
/// `max_request_images` (`0` -> 256), `20 MiB` per item, and `256 MiB` cumulative budget.
pub fn extract_media_items_with_limits(
    body: &Value,
    allow_remote_images: bool,
    max_request_images: usize,
) -> Result<Vec<ExtractedMediaItem>, GatewayFault> {
    let effective_limit = if max_request_images == 0 {
        MAX_MEDIA_ATTACHMENTS
    } else {
        max_request_images.min(MAX_MEDIA_ATTACHMENTS)
    };
    let mut items = Vec::new();
    let mut total_bytes = 0usize;

    let mut visit_parts = |parts: &[Value]| -> Result<(), GatewayFault> {
        for part in parts {
            let Some(po) = part.as_object() else {
                continue;
            };
            let ptype = po.get("type").and_then(Value::as_str).unwrap_or("");
            let next_idx = items.len() + 1;
            let candidate = match ptype {
                "image_url" | "input_image" => {
                    let raw = po
                        .get("image_url")
                        .and_then(|v| v.as_str().or_else(|| v.get("url").and_then(Value::as_str)));
                    match raw {
                        Some(url_str) => {
                            parse_image_url_item(url_str, next_idx, allow_remote_images)?
                        }
                        None => return Err(GatewayFault::bad_request("INVALID_IMAGE_URL")),
                    }
                }
                "file" => {
                    let fobj = po.get("file").and_then(Value::as_object).unwrap_or(po);
                    if let Some(fname) = fobj.get("filename").and_then(Value::as_str) {
                        validate_document_filename(fname)?;
                    }
                    let fdata = fobj.get("file_data").and_then(Value::as_str);
                    match fdata {
                        Some(raw) if is_inline_text_data_uri(raw) => None,
                        Some(raw) => {
                            let bytes = decode_inline_pdf_data_url(raw)?;
                            Some(ExtractedMediaItem {
                                filename: format!("document-{next_idx}.pdf"),
                                mime_type: "application/pdf".into(),
                                source: MediaSource::InlineBytes(Bytes::from(bytes)),
                            })
                        }
                        None => return Err(GatewayFault::bad_request("INVALID_DOCUMENT_URL")),
                    }
                }
                "input_file" => {
                    if let Some(fname) = po.get("filename").and_then(Value::as_str) {
                        validate_document_filename(fname)?;
                    }
                    let raw = po
                        .get("file_data")
                        .and_then(Value::as_str)
                        .ok_or_else(|| GatewayFault::bad_request("INVALID_DOCUMENT_URL"))?;
                    let bytes = decode_inline_pdf_data_url(raw)?;
                    Some(ExtractedMediaItem {
                        filename: format!("document-{next_idx}.pdf"),
                        mime_type: "application/pdf".into(),
                        source: MediaSource::InlineBytes(Bytes::from(bytes)),
                    })
                }
                "input_audio" => {
                    let aobj = po
                        .get("input_audio")
                        .and_then(Value::as_object)
                        .ok_or_else(|| GatewayFault::bad_request("INVALID_AUDIO_DATA"))?;
                    let fmt = aobj
                        .get("format")
                        .and_then(Value::as_str)
                        .ok_or_else(|| GatewayFault::bad_request("UNSUPPORTED_AUDIO_FORMAT"))?;
                    let mime = audio_format_to_mime(fmt)?;
                    let data = aobj
                        .get("data")
                        .and_then(Value::as_str)
                        .ok_or_else(|| GatewayFault::bad_request("INVALID_AUDIO_DATA"))?;
                    if data.starts_with("data:")
                        || data.starts_with("http://")
                        || data.starts_with("https://")
                    {
                        return Err(GatewayFault::bad_request("INVALID_AUDIO_DATA"));
                    }
                    let bytes =
                        decode_strict_base64(data, "INVALID_AUDIO_DATA", "MEDIA_TOO_LARGE")?;
                    validate_media_container(&bytes, mime)?;
                    let ext = attachment_extension_for_mime(mime).unwrap_or("bin");
                    Some(ExtractedMediaItem {
                        filename: format!("audio-{next_idx}.{ext}"),
                        mime_type: mime.to_string(),
                        source: MediaSource::InlineBytes(Bytes::from(bytes)),
                    })
                }
                "video_url" => {
                    let vobj = po.get("video_url").and_then(Value::as_object);
                    let raw = vobj
                        .and_then(|v| v.get("url"))
                        .and_then(Value::as_str)
                        .or_else(|| po.get("video_url").and_then(Value::as_str))
                        .ok_or_else(|| GatewayFault::bad_request("INVALID_VIDEO_URL"))?;
                    let (mime, bytes) = decode_inline_video_data_url(raw)?;
                    let ext = attachment_extension_for_mime(&mime).unwrap_or("mp4");
                    Some(ExtractedMediaItem {
                        filename: format!("video-{next_idx}.{ext}"),
                        mime_type: mime,
                        source: MediaSource::InlineBytes(Bytes::from(bytes)),
                    })
                }
                _ => None,
            };
            if let Some(item) = candidate {
                if items.len() >= effective_limit {
                    return Err(GatewayFault::new("IMAGE_COUNT_EXCEEDED", 413));
                }
                if let MediaSource::InlineBytes(ref b) = item.source {
                    total_bytes = total_bytes.saturating_add(b.len());
                    if total_bytes > MAX_TURN_MEDIA_TOTAL_BYTES {
                        return Err(GatewayFault::new("IMAGES_TOO_LARGE", 413));
                    }
                }
                items.push(item);
            }
        }
        Ok(())
    };

    if let Some(msgs) = body.get("messages").and_then(Value::as_array) {
        for m in msgs {
            if let Some(parts) = m.get("content").and_then(Value::as_array) {
                visit_parts(parts)?;
            }
        }
    }
    if let Some(input) = body.get("input").and_then(Value::as_array) {
        for entry in input {
            let etype = entry.get("type").and_then(Value::as_str).unwrap_or("");
            if matches!(
                etype,
                "reasoning" | "input_text" | "function_call" | "custom_tool_call"
            ) {
                continue;
            }
            if matches!(etype, "input_image" | "input_file" | "image_url" | "file") {
                visit_parts(std::slice::from_ref(entry))?;
                continue;
            }
            if matches!(etype, "function_call_output" | "custom_tool_call_output") {
                if let Some(parts) = entry.get("output").and_then(Value::as_array) {
                    visit_parts(parts)?;
                }
                continue;
            }
            if let Some(parts) = entry.get("content").and_then(Value::as_array) {
                visit_parts(parts)?;
            }
        }
    }
    Ok(items)
}

/// Returns true if a `data:` URI encodes UTF-8 text (`text/*`, `application/json`, `application/xml`)
/// inlined into the prompt by the Rust `G-09`/`G-18` CLI path rather than uploaded as binary media.
#[must_use]
pub fn is_inline_text_data_uri(raw: &str) -> bool {
    let lower = raw.trim().to_ascii_lowercase();
    lower.starts_with("data:text/")
        || lower.starts_with("data:application/json")
        || lower.starts_with("data:application/xml")
}

fn validate_scotty_session_url(
    raw: &str,
    allow_insecure_test_downloads: bool,
) -> Result<Url, GatewayFault> {
    if raw.is_empty()
        || raw.len() > 8192
        || raw.bytes().any(|b| b <= 0x20 || b == 0x7f || b == b'\\')
    {
        return Err(GatewayFault::new("MEDIA_UPLOAD_FAILED", 502));
    }
    let session_url = Url::parse(raw).map_err(|_| GatewayFault::new("MEDIA_UPLOAD_FAILED", 502))?;
    if !allow_insecure_test_downloads {
        let host_ok = session_url
            .host_str()
            .is_some_and(|h| h.eq_ignore_ascii_case("push.clients6.google.com"));
        let path_ok = session_url.path().starts_with("/upload/");
        let clean_authority = session_url.port().is_none()
            && session_url.username().is_empty()
            && session_url.password().is_none()
            && session_url.fragment().is_none();
        if session_url.scheme() != "https" || !host_ok || !path_ok || !clean_authority {
            return Err(GatewayFault::new("MEDIA_UPLOAD_FAILED", 502));
        }
    }
    Ok(session_url)
}

async fn send_scotty_request(
    url: &Url,
    method: Method,
    headers: HeaderMap,
    body: Bytes,
    timeout: Duration,
    max_resp_bytes: usize,
    env: &EnvSnapshot,
) -> Result<crate::wire::transport::H2UnaryResponse, GatewayFault> {
    let res = if url.scheme() == "https" {
        send_h2_request_with_method(url, method, headers, body, timeout, max_resp_bytes, env).await
    } else {
        send_http1_request(url, method, headers, body, timeout, max_resp_bytes, env).await
    };
    res.map_err(|err| {
        if err.code == "NATIVE_STREAM_RESET" || err.is_transport_closed_early() {
            GatewayFault::new("NATIVE_IMAGE_UPLOAD_RESET", 502)
        } else if err.code == "NATIVE_TURN_TIMEOUT" {
            err
        } else {
            GatewayFault::new("MEDIA_UPLOAD_FAILED", 502)
        }
    })
}

/// Uploads a single resolved byte buffer to Google Scotty resumable upload (`POST` start + `PUT` finalize).
async fn upload_resolved_blob(
    access_token: &str,
    upload_endpoint: &str,
    allow_insecure_test_downloads: bool,
    resolved_mime: &str,
    bytes: Bytes,
    timeout: Duration,
    env: &EnvSnapshot,
) -> Result<String, GatewayFault> {
    let start_url =
        Url::parse(upload_endpoint).map_err(|_| GatewayFault::new("MEDIA_UPLOAD_FAILED", 502))?;
    let auth_val = HeaderValue::from_str(&format!("Bearer {access_token}"))
        .map_err(|_| GatewayFault::new("NATIVE_CREDENTIAL_REQUIRED", 503))?;
    let ua_val = outbound_user_agent_header(env);
    let mut start_headers = HeaderMap::new();
    start_headers.insert(http::header::AUTHORIZATION, auth_val);
    start_headers.insert(http::header::USER_AGENT, ua_val.clone());
    start_headers.insert(
        http::header::HeaderName::from_static("push-id"),
        HeaderValue::from_static(SCOTTY_PUSH_ID),
    );
    start_headers.insert(
        http::header::HeaderName::from_static("x-tenant-id"),
        HeaderValue::from_static("bard-storage"),
    );
    start_headers.insert(
        http::header::HeaderName::from_static("x-goog-upload-protocol"),
        HeaderValue::from_static("resumable"),
    );
    start_headers.insert(
        http::header::HeaderName::from_static("x-goog-upload-command"),
        HeaderValue::from_static("start"),
    );
    start_headers.insert(
        http::header::HeaderName::from_static("x-goog-upload-content-length"),
        HeaderValue::from_str(&bytes.len().to_string())
            .map_err(|_| GatewayFault::new("MEDIA_UPLOAD_FAILED", 502))?,
    );
    start_headers.insert(
        http::header::HeaderName::from_static("x-goog-upload-content-type"),
        HeaderValue::from_str(resolved_mime)
            .map_err(|_| GatewayFault::new("MEDIA_UPLOAD_FAILED", 502))?,
    );

    let start_resp = send_scotty_request(
        &start_url,
        Method::POST,
        start_headers,
        Bytes::new(),
        timeout,
        64 * 1024,
        env,
    )
    .await?;
    if matches!(start_resp.status.as_u16(), 401 | 403) {
        return Err(GatewayFault::new("NATIVE_PERMISSION_OR_AUTH", 403));
    }
    if start_resp.status.as_u16() == 429 {
        return Err(GatewayFault::new("NATIVE_QUOTA_EXHAUSTED", 429));
    }
    if start_resp.status != http::StatusCode::OK {
        return Err(GatewayFault::new("MEDIA_UPLOAD_FAILED", 502));
    }
    if start_url.scheme() == "https" {
        let st = start_resp
            .headers
            .get("x-goog-upload-status")
            .and_then(|v| v.to_str().ok())
            .map(str::trim);
        if !st.is_some_and(|s| s.eq_ignore_ascii_case("active")) {
            return Err(GatewayFault::new("MEDIA_UPLOAD_FAILED", 502));
        }
    }
    let session_url_str = start_resp
        .headers
        .get("x-goog-upload-url")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| GatewayFault::new("MEDIA_UPLOAD_FAILED", 502))?;
    let session_url = validate_scotty_session_url(session_url_str, allow_insecure_test_downloads)?;

    // Session URL carries upload credentials; finalize uses PUT without Bearer Authorization.
    let mut fin_headers = HeaderMap::new();
    fin_headers.insert(http::header::USER_AGENT, ua_val);
    fin_headers.insert(
        http::header::HeaderName::from_static("x-goog-upload-protocol"),
        HeaderValue::from_static("resumable"),
    );
    fin_headers.insert(
        http::header::HeaderName::from_static("x-goog-upload-command"),
        HeaderValue::from_static("upload, finalize"),
    );
    fin_headers.insert(
        http::header::HeaderName::from_static("x-goog-upload-offset"),
        HeaderValue::from_static("0"),
    );
    fin_headers.insert(
        http::header::CONTENT_TYPE,
        HeaderValue::from_str(resolved_mime)
            .map_err(|_| GatewayFault::new("MEDIA_UPLOAD_FAILED", 502))?,
    );

    let fin_resp = send_scotty_request(
        &session_url,
        Method::PUT,
        fin_headers,
        bytes,
        timeout,
        4 * 1024,
        env,
    )
    .await?;
    if matches!(fin_resp.status.as_u16(), 401 | 403) {
        return Err(GatewayFault::new("NATIVE_PERMISSION_OR_AUTH", 403));
    }
    if fin_resp.status.as_u16() == 429 {
        return Err(GatewayFault::new("NATIVE_QUOTA_EXHAUSTED", 429));
    }
    if fin_resp.status != http::StatusCode::OK {
        return Err(GatewayFault::new("MEDIA_UPLOAD_FAILED", 502));
    }
    if session_url.scheme() == "https" {
        let st = fin_resp
            .headers
            .get("x-goog-upload-status")
            .and_then(|v| v.to_str().ok())
            .map(str::trim);
        if !st.is_some_and(|s| s.eq_ignore_ascii_case("final")) {
            return Err(GatewayFault::new("MEDIA_UPLOAD_FAILED", 502));
        }
    }
    let raw_body = std::str::from_utf8(&fin_resp.body)
        .map_err(|_| GatewayFault::new("MEDIA_UPLOAD_FAILED", 502))?;
    let blob_id = if let Ok(v) = serde_json::from_str::<Value>(raw_body) {
        v.as_str()
            .or_else(|| v.get("blobId").and_then(Value::as_str))
            .or_else(|| v.get("blob_id").and_then(Value::as_str))
            .unwrap_or("")
            .to_string()
    } else {
        raw_body.to_string()
    };
    if blob_id.is_empty()
        || blob_id.len() > 4096
        || blob_id != blob_id.trim()
        || blob_id.bytes().any(|b| b <= 0x20 || b == 0x7f)
    {
        return Err(GatewayFault::new("MEDIA_UPLOAD_FAILED", 502));
    }
    Ok(blob_id)
}

/// Shared upload resolver for Chat, Responses, I2I, and I2V/R2V:
/// - Per-account token+MIME-scoped LRU `ScottyBlobCache` reuse (`bypass_cache` skips reads)
/// - Intra-batch deduplication (identical bytes + MIME upload once per batch)
/// - Partial slot preservation + bounded `NATIVE_IMAGE_UPLOAD_RESET` retry (up to 2 retries, 200ms delay)
/// - Returns `used_cached_keys` so callers can evict stale cached blobs on pre-frame rejection.
#[expect(
    clippy::too_many_arguments,
    reason = "shared Scotty batch upload resolver"
)]
pub async fn resolve_native_image_attachments(
    cache: &ScottyBlobCache,
    account_id: &str,
    access_token: &str,
    upload_endpoint: &str,
    allow_insecure_test_downloads: bool,
    items: &[ExtractedMediaItem],
    bypass_cache: bool,
    deadline: Instant,
    env: &EnvSnapshot,
) -> Result<ResolvedAttachments, GatewayFault> {
    if items.is_empty() {
        return Ok(ResolvedAttachments::default());
    }
    // Resolve remote images & compute hashes once.
    let mut resolved: Vec<(Bytes, String, ScottyCacheKey)> = Vec::with_capacity(items.len());
    let mut total_bytes = 0usize;
    for item in items {
        let rem = deadline
            .checked_duration_since(Instant::now())
            .filter(|d| !d.is_zero())
            .ok_or_else(|| GatewayFault::new("NATIVE_TURN_TIMEOUT", 504))?;
        let (bytes, mime) = match &item.source {
            MediaSource::InlineBytes(b) => (b.clone(), item.mime_type.clone()),
            MediaSource::RemoteHttpsUrl(u) => {
                let (b, ct) =
                    fetch_remote_media_ssrf_safe(u, allow_insecure_test_downloads, rem, env)
                        .await?;
                let m = ct
                    .as_deref()
                    .filter(|m| attachment_extension_for_mime(m).is_some())
                    .or_else(|| sniff_mime_type(&b))
                    .unwrap_or(item.mime_type.as_str())
                    .to_string();
                (Bytes::from(b), m)
            }
        };
        if bytes.is_empty() {
            return Err(GatewayFault::bad_request("INVALID_MEDIA_BYTES"));
        }
        if bytes.len() > MAX_MEDIA_ITEM_BYTES {
            return Err(GatewayFault::new("MEDIA_TOO_LARGE", 413));
        }
        total_bytes = total_bytes.saturating_add(bytes.len());
        if total_bytes > MAX_TURN_MEDIA_TOTAL_BYTES {
            return Err(GatewayFault::new("IMAGES_TOO_LARGE", 413));
        }
        let digest = sha256_hex(&bytes);
        let key = ScottyCacheKey::new(account_id, access_token, &mime, &digest);
        resolved.push((bytes, mime, key));
    }

    let mut slots: Vec<Option<NativeAttachment>> = vec![None; resolved.len()];
    let mut used_cached_keys: Vec<ScottyCacheKey> = Vec::new();
    let mut batch_blobs: HashMap<ScottyCacheKey, String> = HashMap::new();

    // Populate slots from cache first (unless bypass_cache).
    if !bypass_cache {
        for (idx, (_, mime, key)) in resolved.iter().enumerate() {
            if let Some(blob_id) = cache.get_scoped(key) {
                if !used_cached_keys.contains(key) {
                    used_cached_keys.push(key.clone());
                }
                batch_blobs.insert(key.clone(), blob_id.clone());
                if let Some(slot) = slots.get_mut(idx) {
                    *slot = Some(NativeAttachment {
                        blob_id,
                        mime_type: mime.clone(),
                    });
                }
            }
        }
    }

    for attempt in 0..=MAX_UPLOAD_RESET_RETRIES {
        let mut reset_err: Option<GatewayFault> = None;
        for (idx, (bytes, mime, key)) in resolved.iter().enumerate() {
            if slots.get(idx).is_some_and(Option::is_some) {
                continue;
            }
            if let Some(blob_id) = batch_blobs.get(key) {
                if let Some(slot) = slots.get_mut(idx) {
                    *slot = Some(NativeAttachment {
                        blob_id: blob_id.clone(),
                        mime_type: mime.clone(),
                    });
                }
                continue;
            }
            let rem = deadline
                .checked_duration_since(Instant::now())
                .filter(|d| !d.is_zero())
                .ok_or_else(|| GatewayFault::new("NATIVE_TURN_TIMEOUT", 504))?;
            match upload_resolved_blob(
                access_token,
                upload_endpoint,
                allow_insecure_test_downloads,
                mime,
                bytes.clone(),
                rem,
                env,
            )
            .await
            {
                Ok(blob_id) => {
                    // Preserve completed slot and cache immediately so retries never re-upload it.
                    cache.put_scoped(key.clone(), blob_id.clone());
                    batch_blobs.insert(key.clone(), blob_id.clone());
                    if let Some(slot) = slots.get_mut(idx) {
                        *slot = Some(NativeAttachment {
                            blob_id,
                            mime_type: mime.clone(),
                        });
                    }
                }
                Err(e) if e.code == "NATIVE_IMAGE_UPLOAD_RESET" => {
                    reset_err = Some(e);
                    break;
                }
                Err(e) => return Err(e),
            }
        }
        let Some(err) = reset_err else {
            break;
        };
        let can_retry = attempt < MAX_UPLOAD_RESET_RETRIES
            && Instant::now() + UPLOAD_RESET_RETRY_DELAY + Duration::from_millis(50) < deadline;
        if !can_retry {
            return Err(err);
        }
        tokio::time::sleep(UPLOAD_RESET_RETRY_DELAY).await;
    }

    let attachments = slots
        .into_iter()
        .collect::<Option<Vec<_>>>()
        .ok_or_else(|| GatewayFault::new("MEDIA_UPLOAD_FAILED", 502))?;
    Ok(ResolvedAttachments {
        attachments,
        used_cached_keys,
    })
}

/// Uploads a single media blob via Google Scotty resumable upload (compatibility wrapper).
#[expect(clippy::too_many_arguments, reason = "internal Scotty upload pipeline")]
pub async fn upload_scotty_attachment(
    cache: &ScottyBlobCache,
    account_id: &str,
    access_token: &str,
    upload_endpoint: &str,
    allow_insecure_test_downloads: bool,
    item: &ExtractedMediaItem,
    timeout: Duration,
    env: &EnvSnapshot,
) -> Result<NativeAttachment, GatewayFault> {
    let resolved = resolve_native_image_attachments(
        cache,
        account_id,
        access_token,
        upload_endpoint,
        allow_insecure_test_downloads,
        std::slice::from_ref(item),
        false,
        Instant::now() + timeout,
        env,
    )
    .await?;
    resolved
        .attachments
        .into_iter()
        .next()
        .ok_or_else(|| GatewayFault::new("MEDIA_UPLOAD_FAILED", 502))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::openai::media_validate::crc32;
    use serde_json::json;

    fn valid_png_1x1() -> Vec<u8> {
        let mut out = b"\x89PNG\r\n\x1a\n".to_vec();
        for (kind, data) in [
            (*b"IHDR", &[0u8, 0, 0, 1, 0, 0, 0, 1, 8, 2, 0, 0, 0][..]),
            (
                *b"IDAT",
                &[0x78u8, 0x9c, 0x63, 0x00, 0x01, 0x00, 0x00, 0x05, 0x00, 0x01][..],
            ),
            (*b"IEND", &[][..]),
        ] {
            out.extend_from_slice(&u32::try_from(data.len()).unwrap().to_be_bytes());
            let start = out.len();
            out.extend_from_slice(&kind);
            out.extend_from_slice(data);
            let c = crc32(&out[start..]);
            out.extend_from_slice(&c.to_be_bytes());
        }
        out
    }

    #[test]
    fn extracts_chat_responses_pdf_audio_video_and_enforces_cache_isolation() {
        let png = valid_png_1x1();
        let png_uri = format!("data:image/png;base64,{}", STANDARD.encode(&png));
        let pdf = b"%PDF-1.7\n1 0 obj\n<<>>\nendobj\n%%EOF\n";
        let pdf_uri = format!("data:application/pdf;base64,{}", STANDARD.encode(pdf));
        let txt_uri = format!("data:text/plain;base64,{}", STANDARD.encode(b"hello"));
        let mut mp4 = vec![0u8; 20];
        mp4[0..4].copy_from_slice(&20u32.to_be_bytes());
        mp4[4..8].copy_from_slice(b"ftyp");
        mp4[8..12].copy_from_slice(b"isom");
        let vid_uri = format!("data:video/mov;base64,{}", STANDARD.encode(&mp4));
        let mp3 = [0xffu8, 0xfb, 0x90, 0x00];
        let mp3_b64 = STANDARD.encode(mp3);

        let body = json!({
            "messages": [
                {
                    "role": "user",
                    "content": [
                        { "type": "image_url", "image_url": { "url": png_uri } },
                        { "type": "file", "file": { "filename": "spec.pdf", "file_data": pdf_uri } },
                        { "type": "file", "file": { "filename": "note.txt", "file_data": txt_uri } },
                        { "type": "input_audio", "input_audio": { "data": mp3_b64, "format": "mp3" } },
                        { "type": "video_url", "video_url": { "url": vid_uri } }
                    ]
                }
            ]
        });
        let items = extract_media_items_from_body(&body).unwrap();
        assert_eq!(items.len(), 4);
        assert_eq!(items[0].mime_type, "image/png");
        assert_eq!(items[1].mime_type, "application/pdf");
        assert_eq!(items[1].filename, "document-2.pdf");
        assert_eq!(items[2].mime_type, "audio/mpeg");
        assert_eq!(items[3].mime_type, "video/quicktime");

        let cache = ScottyBlobCache::default();
        let d = sha256_hex(&png);
        let ka = ScottyCacheKey::new("acct_a", "tok_1", "image/png", &d);
        let kb = ScottyCacheKey::new("acct_b", "tok_1", "image/png", &d);
        let k_rot = ScottyCacheKey::new("acct_a", "tok_2", "image/png", &d);
        cache.put_scoped(ka.clone(), "/contrib_service/ttl_1d/blob_a".into());
        assert_eq!(
            cache.get_scoped(&ka).as_deref(),
            Some("/contrib_service/ttl_1d/blob_a")
        );
        assert_eq!(cache.get_scoped(&kb), None);
        assert_eq!(cache.get_scoped(&k_rot), None);
        cache.evict_keys(std::slice::from_ref(&ka));
        assert_eq!(cache.get_scoped(&ka), None);
    }
}

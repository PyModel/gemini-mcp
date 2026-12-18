//! Chat Completions & Responses multimodal part contract validation, inline data-URL decoders,
//! and shared reference-image extraction.

use serde_json::Value;

use crate::gateway::error::GatewayFault;
use crate::openai::media_validate::{
    MAX_IMAGE_URL_BYTES, MAX_MEDIA_ATTACHMENTS, MAX_TOTAL_MEDIA_BYTES, audio_format_to_mime,
    canonical_video_mime, decode_strict_base64, is_supported_image_mime,
    validate_and_trim_image_bytes, validate_document_filename, validate_media_container,
};
use crate::wire::robin::{attachment_extension_for_mime, attachment_kind_for_mime};

/// Decoded and structurally validated inline reference image (for I2I, I2V/R2V, or MCP).
#[derive(Debug, Clone)]
pub struct ValidatedReferenceImage {
    pub mime_type: String,
    pub bytes: Vec<u8>,
    pub width: u32,
    pub height: u32,
}

fn starts_with_http_scheme(raw: &str) -> bool {
    raw.len() >= 7
        && (raw
            .as_bytes()
            .get(..7)
            .is_some_and(|p| p.eq_ignore_ascii_case(b"http://"))
            || raw
                .as_bytes()
                .get(..8)
                .is_some_and(|p| p.eq_ignore_ascii_case(b"https://")))
}

fn is_non_data_scheme_url(raw: &str) -> bool {
    if starts_with_http_scheme(raw) {
        return true;
    }
    raw.as_bytes()
        .get(..6)
        .is_some_and(|p| p.eq_ignore_ascii_case(b"ftp://"))
        || raw
            .as_bytes()
            .get(..7)
            .is_some_and(|p| p.eq_ignore_ascii_case(b"file://"))
}

/// Decodes and validates an inline `data:image/<mime>;base64,<b64>` URI strictly.
pub fn decode_inline_image_data_url(raw: &str) -> Result<ValidatedReferenceImage, GatewayFault> {
    if raw.len() > MAX_IMAGE_URL_BYTES {
        return Err(GatewayFault::new("IMAGE_TOO_LARGE", 413));
    }
    if raw != raw.trim() {
        return Err(GatewayFault::bad_request("INVALID_IMAGE_DATA_URL"));
    }
    if is_non_data_scheme_url(raw) {
        return Err(GatewayFault::bad_request("UNSUPPORTED_IMAGE_URL"));
    }
    let Some(rest) = raw.strip_prefix("data:") else {
        return Err(GatewayFault::bad_request("INVALID_IMAGE_DATA_URL"));
    };
    let Some((meta, b64)) = rest.split_once(',') else {
        return Err(GatewayFault::bad_request("INVALID_IMAGE_DATA_URL"));
    };
    let meta_lc = meta.to_ascii_lowercase();
    let Some(mime) = meta_lc.strip_suffix(";base64") else {
        return Err(GatewayFault::bad_request("INVALID_IMAGE_DATA_URL"));
    };
    if !is_supported_image_mime(mime) {
        return Err(GatewayFault::bad_request("INVALID_IMAGE_DATA_URL"));
    }
    let decoded = decode_strict_base64(b64, "INVALID_IMAGE_DATA_URL", "IMAGE_TOO_LARGE")?;
    let (width, height, trimmed_len) = validate_and_trim_image_bytes(&decoded, mime)?;
    let bytes = if trimmed_len < decoded.len() {
        decoded.get(..trimmed_len).unwrap_or_default().to_vec()
    } else {
        decoded
    };
    Ok(ValidatedReferenceImage {
        mime_type: mime.to_string(),
        bytes,
        width,
        height,
    })
}

/// Decodes and validates an inline `data:application/pdf;base64,<b64>` URI strictly.
pub fn decode_inline_pdf_data_url(raw: &str) -> Result<Vec<u8>, GatewayFault> {
    if raw.len() > MAX_IMAGE_URL_BYTES {
        return Err(GatewayFault::new("MEDIA_TOO_LARGE", 413));
    }
    if raw != raw.trim() {
        return Err(GatewayFault::bad_request("INVALID_DOCUMENT_DATA_URL"));
    }
    if is_non_data_scheme_url(raw) {
        return Err(GatewayFault::bad_request("UNSUPPORTED_DOCUMENT_URL"));
    }
    let Some(rest) = raw.strip_prefix("data:") else {
        return Err(GatewayFault::bad_request("INVALID_DOCUMENT_URL"));
    };
    let Some((meta, b64)) = rest.split_once(',') else {
        return Err(GatewayFault::bad_request("INVALID_DOCUMENT_DATA_URL"));
    };
    let meta_lc = meta.to_ascii_lowercase();
    let Some(mime) = meta_lc.strip_suffix(";base64") else {
        return Err(GatewayFault::bad_request("INVALID_DOCUMENT_DATA_URL"));
    };
    if mime != "application/pdf" {
        return Err(GatewayFault::bad_request("UNSUPPORTED_DOCUMENT_FORMAT"));
    }
    let bytes = decode_strict_base64(b64, "INVALID_DOCUMENT_DATA_URL", "MEDIA_TOO_LARGE")?;
    validate_media_container(&bytes, "application/pdf")?;
    Ok(bytes)
}

/// Decodes and validates an inline `data:video/<mime>;base64,<b64>` URI strictly.
pub fn decode_inline_video_data_url(raw: &str) -> Result<(String, Vec<u8>), GatewayFault> {
    if raw.len() > MAX_IMAGE_URL_BYTES {
        return Err(GatewayFault::new("MEDIA_TOO_LARGE", 413));
    }
    if raw != raw.trim() {
        return Err(GatewayFault::bad_request("INVALID_VIDEO_DATA_URL"));
    }
    if is_non_data_scheme_url(raw) {
        return Err(GatewayFault::bad_request("UNSUPPORTED_VIDEO_URL"));
    }
    let Some(rest) = raw.strip_prefix("data:") else {
        return Err(GatewayFault::bad_request("INVALID_VIDEO_URL"));
    };
    let Some((meta, b64)) = rest.split_once(',') else {
        return Err(GatewayFault::bad_request("INVALID_VIDEO_DATA_URL"));
    };
    let meta_lc = meta.to_ascii_lowercase();
    let Some(raw_mime) = meta_lc.strip_suffix(";base64") else {
        return Err(GatewayFault::bad_request("INVALID_VIDEO_DATA_URL"));
    };
    let Some(mime) = canonical_video_mime(raw_mime) else {
        return Err(GatewayFault::bad_request("UNSUPPORTED_VIDEO_FORMAT"));
    };
    let bytes = decode_strict_base64(b64, "INVALID_VIDEO_DATA_URL", "MEDIA_TOO_LARGE")?;
    validate_media_container(&bytes, mime)?;
    Ok((mime.to_string(), bytes))
}

/// Validates a shared reference-image array (`images`) for I2I (up to 4), Veo I2V/R2V (up to 3),
/// or HTTP MCP `ask_gemini.images` (blocking local `path` against LFI).
pub fn normalize_reference_images(
    raw: Option<&Value>,
    max_refs: usize,
    max_request_images: usize,
) -> Result<Vec<ValidatedReferenceImage>, GatewayFault> {
    let Some(val) = raw else {
        return Ok(Vec::new());
    };
    if val.is_null() {
        return Ok(Vec::new());
    }
    let Some(arr) = val.as_array() else {
        return Err(GatewayFault::bad_request("INVALID_IMAGE_URL").with_param("images"));
    };
    let effective_limit = if max_request_images == 0 {
        max_refs
    } else {
        max_refs.min(max_request_images)
    };
    if arr.len() > effective_limit {
        return Err(GatewayFault::new("IMAGE_COUNT_EXCEEDED", 413).with_param("images"));
    }
    let mut out = Vec::with_capacity(arr.len());
    let mut total_bytes = 0usize;
    for entry in arr {
        let url_str = match entry {
            Value::String(s) => s.as_str(),
            Value::Object(obj) => {
                if obj.contains_key("path") {
                    return Err(
                        GatewayFault::bad_request("LOCAL_IMAGE_PATH_DISABLED").with_param("images")
                    );
                }
                for key in obj.keys() {
                    if key != "url" {
                        return Err(GatewayFault::bad_request("UNSUPPORTED_PARAMETER")
                            .with_param(format!("images.{key}")));
                    }
                }
                obj.get("url").and_then(Value::as_str).ok_or_else(|| {
                    GatewayFault::bad_request("INVALID_IMAGE_URL").with_param("images")
                })?
            }
            _ => return Err(GatewayFault::bad_request("INVALID_IMAGE_URL").with_param("images")),
        };
        let validated = decode_inline_image_data_url(url_str)?;
        total_bytes = total_bytes.saturating_add(validated.bytes.len());
        if total_bytes > MAX_TOTAL_MEDIA_BYTES {
            return Err(GatewayFault::new("IMAGES_TOO_LARGE", 413));
        }
        out.push(validated);
    }
    Ok(out)
}

/// Summary of validated multimodal attachments in a Chat or Responses request.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MediaContractSummary {
    pub image_count: usize,
    pub non_image_count: usize,
    pub total_count: usize,
    pub has_remote_image: bool,
}

fn check_allowed_part_keys(
    obj: &serde_json::Map<String, Value>,
    allowed: &[&str],
    prefix: &str,
) -> Result<(), GatewayFault> {
    for key in obj.keys() {
        if !allowed.contains(&key.as_str()) {
            return Err(GatewayFault::bad_request("UNSUPPORTED_PARAMETER")
                .with_param(format!("{prefix}.{key}")));
        }
    }
    Ok(())
}

/// Validates Chat Completions `messages[]` media parts (`image_url`, `input_audio`, `video_url`, `file`),
/// enforcing user-only role (`UNSUPPORTED_MEDIA_ROLE`), extra-key checks, anti-smuggling checks,
/// and canonical image counting (excluding audio/video/PDF from 258-token image estimate).
pub fn validate_chat_media_parts(messages: &[Value]) -> Result<MediaContractSummary, GatewayFault> {
    let mut summary = MediaContractSummary::default();
    let mut total_bytes = 0usize;
    for msg in messages {
        let Some(mo) = msg.as_object() else {
            continue;
        };
        let role = mo.get("role").and_then(Value::as_str).unwrap_or("");
        let Some(parts) = mo.get("content").and_then(Value::as_array) else {
            continue;
        };
        for part in parts {
            let Some(po) = part.as_object() else {
                continue;
            };
            let ptype = po.get("type").and_then(Value::as_str).unwrap_or("");
            match ptype {
                "text" => {}
                "image_url" => {
                    if role != "user" {
                        return Err(GatewayFault::bad_request("UNSUPPORTED_IMAGE_ROLE"));
                    }
                    check_allowed_part_keys(po, &["type", "image_url"], "content")?;
                    let io = po
                        .get("image_url")
                        .and_then(Value::as_object)
                        .ok_or_else(|| GatewayFault::bad_request("INVALID_IMAGE_URL"))?;
                    check_allowed_part_keys(io, &["url", "detail"], "image_url")?;
                    if let Some(detail) = io.get("detail")
                        && !matches!(detail.as_str(), Some("auto" | "high" | "low"))
                    {
                        return Err(GatewayFault::bad_request("UNSUPPORTED_IMAGE_DETAIL"));
                    }
                    let raw_url = io
                        .get("url")
                        .and_then(Value::as_str)
                        .ok_or_else(|| GatewayFault::bad_request("INVALID_IMAGE_URL"))?;
                    if starts_with_http_scheme(raw_url) {
                        summary.has_remote_image = true;
                    } else {
                        let v = decode_inline_image_data_url(raw_url)?;
                        total_bytes = total_bytes.saturating_add(v.bytes.len());
                        if total_bytes > MAX_TOTAL_MEDIA_BYTES {
                            return Err(GatewayFault::new("IMAGES_TOO_LARGE", 413));
                        }
                    }
                    summary.image_count += 1;
                    summary.total_count += 1;
                }
                "input_audio" => {
                    if role != "user" {
                        return Err(GatewayFault::bad_request("UNSUPPORTED_MEDIA_ROLE"));
                    }
                    check_allowed_part_keys(po, &["type", "input_audio"], "content")?;
                    let aobj = po
                        .get("input_audio")
                        .and_then(Value::as_object)
                        .ok_or_else(|| GatewayFault::bad_request("INVALID_AUDIO_DATA"))?;
                    check_allowed_part_keys(aobj, &["data", "format"], "input_audio")?;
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
                    total_bytes = total_bytes.saturating_add(bytes.len());
                    if total_bytes > MAX_TOTAL_MEDIA_BYTES {
                        return Err(GatewayFault::new("IMAGES_TOO_LARGE", 413));
                    }
                    summary.non_image_count += 1;
                    summary.total_count += 1;
                }
                "video_url" => {
                    if role != "user" {
                        return Err(GatewayFault::bad_request("UNSUPPORTED_MEDIA_ROLE"));
                    }
                    check_allowed_part_keys(po, &["type", "video_url"], "content")?;
                    let vo = po
                        .get("video_url")
                        .and_then(Value::as_object)
                        .ok_or_else(|| GatewayFault::bad_request("INVALID_VIDEO_URL"))?;
                    check_allowed_part_keys(vo, &["url"], "video_url")?;
                    let raw = vo
                        .get("url")
                        .and_then(Value::as_str)
                        .ok_or_else(|| GatewayFault::bad_request("INVALID_VIDEO_URL"))?;
                    let (_, bytes) = decode_inline_video_data_url(raw)?;
                    total_bytes = total_bytes.saturating_add(bytes.len());
                    if total_bytes > MAX_TOTAL_MEDIA_BYTES {
                        return Err(GatewayFault::new("IMAGES_TOO_LARGE", 413));
                    }
                    summary.non_image_count += 1;
                    summary.total_count += 1;
                }
                "file" => {
                    if role != "user" {
                        return Err(GatewayFault::bad_request("UNSUPPORTED_MEDIA_ROLE"));
                    }
                    check_allowed_part_keys(po, &["type", "file"], "content")?;
                    let fobj = po
                        .get("file")
                        .and_then(Value::as_object)
                        .ok_or_else(|| GatewayFault::bad_request("INVALID_DOCUMENT_URL"))?;
                    check_allowed_part_keys(fobj, &["file_data", "filename"], "file")?;
                    if let Some(fname) = fobj.get("filename") {
                        let s = fname.as_str().ok_or_else(|| {
                            GatewayFault::bad_request("INVALID_DOCUMENT_FILENAME")
                        })?;
                        validate_document_filename(s)?;
                    }
                    let fdata = fobj
                        .get("file_data")
                        .and_then(Value::as_str)
                        .ok_or_else(|| GatewayFault::bad_request("INVALID_DOCUMENT_URL"))?;
                    if crate::gateway::media_upload::is_inline_text_data_uri(fdata) {
                        // Validate inline UTF-8 text attachments so native-tool conflicts and
                        // prompt attachment indices never desynchronize.
                        let (_, b64) = fdata.split_once(',').ok_or_else(|| {
                            GatewayFault::bad_request("INVALID_DOCUMENT_DATA_URL")
                        })?;
                        let bytes = crate::gateway::media_upload::decode_flexible_base64(b64)?;
                        if std::str::from_utf8(&bytes).is_err() {
                            return Err(GatewayFault::bad_request("INVALID_DOCUMENT_DATA_URL"));
                        }
                        total_bytes = total_bytes.saturating_add(bytes.len());
                        if total_bytes > MAX_TOTAL_MEDIA_BYTES {
                            return Err(GatewayFault::new("IMAGES_TOO_LARGE", 413));
                        }
                        summary.non_image_count += 1;
                        summary.total_count += 1;
                    } else {
                        let bytes = decode_inline_pdf_data_url(fdata)?;
                        total_bytes = total_bytes.saturating_add(bytes.len());
                        if total_bytes > MAX_TOTAL_MEDIA_BYTES {
                            return Err(GatewayFault::new("IMAGES_TOO_LARGE", 413));
                        }
                        summary.non_image_count += 1;
                        summary.total_count += 1;
                    }
                }
                _ => return Err(GatewayFault::bad_request("UNSUPPORTED_CONTENT_TYPE")),
            }
            if summary.total_count > MAX_MEDIA_ATTACHMENTS {
                return Err(GatewayFault::new("IMAGE_COUNT_EXCEEDED", 413));
            }
        }
    }
    Ok(summary)
}

/// Validates Responses API `input[]` media parts (`input_image`, `input_file`), failing closed
/// on `input_audio`, `video_url`, `file`, and `input_file` inside `function_call_output`.
pub fn validate_responses_media_parts(
    items: &[Value],
) -> Result<MediaContractSummary, GatewayFault> {
    let mut summary = MediaContractSummary::default();
    let mut total_bytes = 0usize;

    let mut validate_part = |part: &serde_json::Map<String, Value>,
                             role: &str,
                             in_tool_output: bool,
                             top_level: bool|
     -> Result<(), GatewayFault> {
        let ptype = part.get("type").and_then(Value::as_str).unwrap_or("");
        match ptype {
            "input_text" | "output_text" | "text" => {}
            "input_audio" | "video_url" | "file" | "image_url" => {
                let code = if top_level {
                    "UNSUPPORTED_INPUT_TYPE"
                } else {
                    "UNSUPPORTED_CONTENT_TYPE"
                };
                return Err(GatewayFault::bad_request(code));
            }
            "input_image" => {
                if !in_tool_output && role != "user" {
                    return Err(GatewayFault::bad_request("UNSUPPORTED_IMAGE_ROLE"));
                }
                check_allowed_part_keys(part, &["type", "image_url", "detail"], "input_image")?;
                if let Some(detail) = part.get("detail")
                    && !matches!(detail.as_str(), Some("auto" | "high" | "low"))
                {
                    return Err(GatewayFault::bad_request("UNSUPPORTED_IMAGE_DETAIL"));
                }
                let raw_url = part
                    .get("image_url")
                    .and_then(Value::as_str)
                    .ok_or_else(|| GatewayFault::bad_request("INVALID_IMAGE_URL"))?;
                if starts_with_http_scheme(raw_url) {
                    summary.has_remote_image = true;
                } else {
                    let v = decode_inline_image_data_url(raw_url)?;
                    total_bytes = total_bytes.saturating_add(v.bytes.len());
                    if total_bytes > MAX_TOTAL_MEDIA_BYTES {
                        return Err(GatewayFault::new("IMAGES_TOO_LARGE", 413));
                    }
                }
                summary.image_count += 1;
                summary.total_count += 1;
            }
            "input_file" => {
                if in_tool_output {
                    return Err(GatewayFault::bad_request("UNSUPPORTED_CONTENT_TYPE"));
                }
                if role != "user" {
                    return Err(GatewayFault::bad_request("UNSUPPORTED_MEDIA_ROLE"));
                }
                check_allowed_part_keys(part, &["type", "file_data", "filename"], "input_file")?;
                if let Some(fname) = part.get("filename") {
                    let s = fname
                        .as_str()
                        .ok_or_else(|| GatewayFault::bad_request("INVALID_DOCUMENT_FILENAME"))?;
                    validate_document_filename(s)?;
                }
                let fdata = part
                    .get("file_data")
                    .and_then(Value::as_str)
                    .ok_or_else(|| GatewayFault::bad_request("INVALID_DOCUMENT_URL"))?;
                let bytes = decode_inline_pdf_data_url(fdata)?;
                total_bytes = total_bytes.saturating_add(bytes.len());
                if total_bytes > MAX_TOTAL_MEDIA_BYTES {
                    return Err(GatewayFault::new("IMAGES_TOO_LARGE", 413));
                }
                summary.non_image_count += 1;
                summary.total_count += 1;
            }
            _ => return Err(GatewayFault::bad_request("UNSUPPORTED_CONTENT_TYPE")),
        }
        if summary.total_count > MAX_MEDIA_ATTACHMENTS {
            return Err(GatewayFault::new("IMAGE_COUNT_EXCEEDED", 413));
        }
        Ok(())
    };

    for entry in items {
        let Some(eo) = entry.as_object() else {
            continue;
        };
        let etype = eo.get("type").and_then(Value::as_str).unwrap_or("");
        if matches!(etype, "reasoning" | "function_call" | "custom_tool_call") {
            continue;
        }
        if etype == "input_text" {
            if !eo.get("text").is_some_and(Value::is_string) {
                return Err(GatewayFault::bad_request("INVALID_JSON"));
            }
            continue;
        }
        if matches!(
            etype,
            "input_audio" | "video_url" | "file" | "image_url" | "input_image" | "input_file"
        ) {
            validate_part(eo, "user", false, true)?;
            continue;
        }
        if matches!(etype, "function_call_output" | "custom_tool_call_output") {
            if let Some(parts) = eo.get("output").and_then(Value::as_array) {
                for p in parts {
                    if let Some(po) = p.as_object() {
                        validate_part(po, "user", true, false)?;
                    }
                }
            }
            continue;
        }
        let Some(role) = eo.get("role").and_then(Value::as_str) else {
            return Err(GatewayFault::bad_request("UNSUPPORTED_ROLE"));
        };
        if let Some(parts) = eo.get("content").and_then(Value::as_array) {
            for p in parts {
                if let Some(po) = p.as_object() {
                    validate_part(po, role, false, false)?;
                }
            }
        }
    }
    Ok(summary)
}

/// Validates a MIME type belongs to the native ROBIN attachment table and checks `expected_kind`.
#[must_use]
pub fn matches_attachment_kind(mime: &str, expected_kind: &str) -> bool {
    attachment_extension_for_mime(mime).is_some()
        && attachment_kind_for_mime(mime) == Some(expected_kind)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::openai::media_validate::{crc32, has_canonical_base64_tail, validate_image_bytes};

    fn minimal_png_1x1() -> Vec<u8> {
        let mut out = b"\x89PNG\r\n\x1a\n".to_vec();
        let ihdr_data = [
            0u8, 0, 0, 1, // width 1
            0, 0, 0, 1, // height 1
            8, 2, 0, 0, 0, // 8-bit RGB
        ];
        push_png_chunk(&mut out, *b"IHDR", &ihdr_data);
        push_png_chunk(
            &mut out,
            *b"IDAT",
            &[0x78, 0x9c, 0x63, 0x00, 0x01, 0x00, 0x00, 0x05, 0x00, 0x01],
        );
        push_png_chunk(&mut out, *b"IEND", &[]);
        out
    }

    fn push_png_chunk(out: &mut Vec<u8>, kind: [u8; 4], data: &[u8]) {
        out.extend_from_slice(&u32::try_from(data.len()).unwrap().to_be_bytes());
        let start = out.len();
        out.extend_from_slice(&kind);
        out.extend_from_slice(data);
        let crc = crc32(&out[start..]);
        out.extend_from_slice(&crc.to_be_bytes());
    }

    fn minimal_gif89a_1x1() -> Vec<u8> {
        vec![
            b'G', b'I', b'F', b'8', b'9', b'a', // header
            1, 0, 1, 0, // 1x1
            0x80, 0, 0, // GCT flag=1, size=2 entries (6 bytes)
            0, 0, 0, 255, 255, 255, // GCT
            0x21, 0xf9, 4, 0, 0, 0, 0, 0, // GCE
            0x2c, 0, 0, 0, 0, 1, 0, 1, 0, 0, // Image Descriptor
            2, // LZW min code size
            2, 0x4c, 0x01, 0,    // LZW sub-block + terminator
            0x3b, // trailer
        ]
    }

    #[test]
    fn validates_png_gif_pdf_and_rejects_smuggling_or_apng() {
        let png = minimal_png_1x1();
        assert_eq!(validate_image_bytes(&png, "image/png").unwrap(), (1, 1));

        let mut bad_crc = png;
        *bad_crc.last_mut().unwrap() ^= 1;
        assert_eq!(
            validate_image_bytes(&bad_crc, "image/png")
                .unwrap_err()
                .code,
            "INVALID_IMAGE_BYTES"
        );

        let gif = minimal_gif89a_1x1();
        assert_eq!(validate_image_bytes(&gif, "image/gif").unwrap(), (1, 1));
        let mut smuggled_gif = gif;
        smuggled_gif.push(0x00);
        assert_eq!(
            validate_image_bytes(&smuggled_gif, "image/gif")
                .unwrap_err()
                .code,
            "INVALID_IMAGE_BYTES"
        );

        let pdf = b"%PDF-1.7\n1 0 obj\n<<>>\nendobj\n%%EOF\n";
        validate_media_container(pdf, "application/pdf").unwrap();
        assert_eq!(
            validate_media_container(b"%PDF-1.4\n%%EOF", "application/pdf")
                .unwrap_err()
                .code,
            "INVALID_MEDIA_BYTES"
        );

        // Video MP4 rejects M4A major brand; audio MP4 allows it.
        let mut m4a = vec![0u8; 20];
        m4a[0..4].copy_from_slice(&20u32.to_be_bytes());
        m4a[4..8].copy_from_slice(b"ftyp");
        m4a[8..12].copy_from_slice(b"M4A ");
        validate_media_container(&m4a, "audio/mp4").unwrap();
        assert_eq!(
            validate_media_container(&m4a, "video/mp4")
                .unwrap_err()
                .code,
            "INVALID_MEDIA_BYTES"
        );
    }

    #[test]
    fn enforces_strict_canonical_base64_tail() {
        assert!(has_canonical_base64_tail("YQ=="));
        assert!(!has_canonical_base64_tail("YR=="));
        assert!(!has_canonical_base64_tail("YQ"));
    }
}

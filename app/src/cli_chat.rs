//! One-shot `gemini-gateway chat` CLI (`G-18`):
//! sends a prompt (CLI arg or stdin) plus optional `--file` text/image/PDF attachments
//! to the local gateway's `/v1/chat/completions` using pure-Rust HTTP/1.1.

use std::fs;
use std::io::Read;
use std::path::Path;
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use bytes::Bytes;
use http::{HeaderMap, HeaderValue, Method};
use serde_json::{Value, json};
use url::Url;

use crate::cli::{CliOutcome, write_cli_output};
use crate::gateway::environment::EnvSnapshot;
use crate::gateway::error::GatewayFault;
use crate::gateway::media_upload::{MAX_MEDIA_ITEM_BYTES, sniff_mime_type};
use crate::gateway::state::{OpenMode, StateStore};
use crate::openai::media_validate::{
    decode_inline_image_data_url, decode_inline_pdf_data_url, is_supported_image_mime,
    validate_image_bytes, validate_media_container,
};
use crate::wire::transport::send_http1_request;

const MAX_CHAT_RESPONSE_BYTES: usize = 16 * 1024 * 1024;
const MAX_CLI_ATTACHMENTS: usize = 16;

fn read_local_file_safe(path: &Path) -> Result<Vec<u8>, GatewayFault> {
    #[cfg(unix)]
    let file = {
        use std::os::unix::fs::OpenOptionsExt;
        fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(path)
            .map_err(|_| GatewayFault::bad_request("CHAT_ATTACHMENT_NOT_FOUND"))?
    };
    #[cfg(not(unix))]
    let file =
        fs::File::open(path).map_err(|_| GatewayFault::bad_request("CHAT_ATTACHMENT_NOT_FOUND"))?;
    let meta = file
        .metadata()
        .map_err(|_| GatewayFault::bad_request("CHAT_ATTACHMENT_UNREADABLE"))?;
    if !meta.is_file() {
        return Err(GatewayFault::bad_request("CHAT_ATTACHMENT_UNREADABLE"));
    }
    let max_bytes = u64::try_from(MAX_MEDIA_ITEM_BYTES).unwrap_or(u64::MAX);
    if meta.len() > max_bytes {
        return Err(GatewayFault::new("MEDIA_TOO_LARGE", 413));
    }
    let mut bytes = Vec::new();
    file.take(max_bytes.saturating_add(1))
        .read_to_end(&mut bytes)
        .map_err(|_| GatewayFault::bad_request("CHAT_ATTACHMENT_UNREADABLE"))?;
    if bytes.len() > MAX_MEDIA_ITEM_BYTES {
        return Err(GatewayFault::new("MEDIA_TOO_LARGE", 413));
    }
    Ok(bytes)
}

/// Builds a `/v1/chat/completions` request payload from CLI prompt, system prompt, model,
/// thinking level, and optional local file paths (`G-18`).
pub fn build_chat_cli_payload(
    prompt: &str,
    system: Option<&str>,
    model: &str,
    thinking_level: Option<u8>,
    file_paths: &[String],
) -> Result<Value, GatewayFault> {
    build_chat_cli_payload_with_media(prompt, system, model, thinking_level, file_paths, &[], &[])
}

/// Builds a `/v1/chat/completions` payload supporting `-f/--file`, `-i/--image`, and `--pdf/--document`
/// (with `O_NOFOLLOW` regular-file reads, `data:` URLs, 20 MiB cap, and combined 16-item cap).
pub fn build_chat_cli_payload_with_media(
    prompt: &str,
    system: Option<&str>,
    model: &str,
    thinking_level: Option<u8>,
    file_paths: &[String],
    image_inputs: &[String],
    pdf_inputs: &[String],
) -> Result<Value, GatewayFault> {
    let mut parts: Vec<Value> = Vec::new();
    let mut binary_count = 0usize;
    let mut total_media_bytes = 0usize;
    if !prompt.trim().is_empty() {
        parts.push(json!({ "type": "text", "text": prompt }));
    }
    for raw_path in file_paths {
        let path = Path::new(raw_path);
        let bytes = read_local_file_safe(path)?;
        let fname = path
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or("attachment");
        if let Some(mime) = sniff_mime_type(&bytes) {
            binary_count += 1;
            if binary_count > MAX_CLI_ATTACHMENTS {
                return Err(GatewayFault::new("IMAGE_COUNT_EXCEEDED", 413));
            }
            total_media_bytes = total_media_bytes.saturating_add(bytes.len());
            if total_media_bytes > crate::gateway::media_upload::MAX_TURN_MEDIA_TOTAL_BYTES {
                return Err(GatewayFault::new("IMAGES_TOO_LARGE", 413));
            }
            if mime == "application/pdf" {
                crate::openai::media_validate::validate_document_filename(fname)?;
                validate_media_container(&bytes, "application/pdf")?;
                let b64 = STANDARD.encode(&bytes);
                parts.push(json!({
                    "type": "file",
                    "file": {
                        "filename": fname,
                        "file_data": format!("data:application/pdf;base64,{b64}")
                    }
                }));
            } else if is_supported_image_mime(mime) {
                let _ = validate_image_bytes(&bytes, mime)?;
                let b64 = STANDARD.encode(&bytes);
                parts.push(json!({
                    "type": "image_url",
                    "image_url": { "url": format!("data:{mime};base64,{b64}") }
                }));
            } else {
                return Err(GatewayFault::bad_request("UNSUPPORTED_MEDIA_TYPE"));
            }
        } else {
            total_media_bytes = total_media_bytes.saturating_add(bytes.len());
            if total_media_bytes > crate::gateway::media_upload::MAX_TURN_MEDIA_TOTAL_BYTES {
                return Err(GatewayFault::new("IMAGES_TOO_LARGE", 413));
            }
            let text = String::from_utf8(bytes)
                .map_err(|_| GatewayFault::bad_request("UNSUPPORTED_MEDIA_TYPE"))?;
            parts.push(json!({
                "type": "text",
                "text": format!("[Attached File: {fname}]\n{text}")
            }));
        }
    }
    for raw_img in image_inputs {
        binary_count += 1;
        if binary_count > MAX_CLI_ATTACHMENTS {
            return Err(GatewayFault::new("IMAGE_COUNT_EXCEEDED", 413));
        }
        let trimmed = raw_img.trim();
        let (item_len, data_url) = if trimmed.starts_with("data:") {
            let v = decode_inline_image_data_url(trimmed)?;
            (
                v.bytes.len(),
                format!("data:{};base64,{}", v.mime_type, STANDARD.encode(&v.bytes)),
            )
        } else {
            let bytes = read_local_file_safe(Path::new(trimmed))?;
            let mime = sniff_mime_type(&bytes)
                .filter(|m| is_supported_image_mime(m))
                .ok_or_else(|| GatewayFault::bad_request("UNSUPPORTED_IMAGE_FORMAT"))?;
            let _ = validate_image_bytes(&bytes, mime)?;
            (
                bytes.len(),
                format!("data:{mime};base64,{}", STANDARD.encode(&bytes)),
            )
        };
        total_media_bytes = total_media_bytes.saturating_add(item_len);
        if total_media_bytes > crate::gateway::media_upload::MAX_TURN_MEDIA_TOTAL_BYTES {
            return Err(GatewayFault::new("IMAGES_TOO_LARGE", 413));
        }
        parts.push(json!({
            "type": "image_url",
            "image_url": { "url": data_url }
        }));
    }
    for raw_pdf in pdf_inputs {
        binary_count += 1;
        if binary_count > MAX_CLI_ATTACHMENTS {
            return Err(GatewayFault::new("IMAGE_COUNT_EXCEEDED", 413));
        }
        let trimmed = raw_pdf.trim();
        let (item_len, fname, data_url) = if trimmed.starts_with("data:") {
            let bytes = decode_inline_pdf_data_url(trimmed)?;
            (
                bytes.len(),
                format!("document-{binary_count}.pdf"),
                trimmed.to_string(),
            )
        } else {
            let path = Path::new(trimmed);
            let bytes = read_local_file_safe(path)?;
            validate_media_container(&bytes, "application/pdf")?;
            let fname = path
                .file_name()
                .and_then(|s| s.to_str())
                .unwrap_or("document.pdf")
                .to_string();
            crate::openai::media_validate::validate_document_filename(&fname)?;
            (
                bytes.len(),
                fname,
                format!("data:application/pdf;base64,{}", STANDARD.encode(&bytes)),
            )
        };
        total_media_bytes = total_media_bytes.saturating_add(item_len);
        if total_media_bytes > crate::gateway::media_upload::MAX_TURN_MEDIA_TOTAL_BYTES {
            return Err(GatewayFault::new("IMAGES_TOO_LARGE", 413));
        }
        parts.push(json!({
            "type": "file",
            "file": {
                "filename": fname,
                "file_data": data_url
            }
        }));
    }
    if parts.is_empty() {
        return Err(GatewayFault::bad_request("PROMPT_REQUIRED"));
    }

    let mut messages = Vec::new();
    if let Some(sys) = system.filter(|s| !s.trim().is_empty()) {
        messages.push(json!({ "role": "system", "content": sys }));
    }
    if let [only] = parts.as_slice()
        && only.get("type").and_then(Value::as_str) == Some("text")
    {
        messages.push(json!({ "role": "user", "content": only["text"] }));
    } else {
        messages.push(json!({ "role": "user", "content": parts }));
    }

    let mut body = json!({
        "model": model,
        "messages": messages,
        "stream": false,
    });
    if let Some(tl) = thinking_level
        && let Some(obj) = body.as_object_mut()
    {
        obj.insert("thinking_level".into(), Value::from(tl));
    }
    Ok(body)
}

/// Executes `gemini-gateway chat [PROMPT] [-m MODEL] [-s SYSTEM] [--thinking 0..2] [--file PATH]... [--json] [--url ORIGIN] [--key KEY]`.
pub async fn run_chat_cmd(
    args: &[String],
    env: &EnvSnapshot,
    data_dir: &Path,
) -> Result<CliOutcome, GatewayFault> {
    let mut model = "gemini-neon".to_string();
    let mut system: Option<String> = None;
    let mut thinking_level: Option<u8> = None;
    let mut files: Vec<String> = Vec::new();
    let mut images: Vec<String> = Vec::new();
    let mut pdfs: Vec<String> = Vec::new();
    let mut json_mode = false;
    let mut origin = env
        .get("GEMINI_GATEWAY_URL")
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| {
            let port = StateStore::open(data_dir, None, OpenMode::OpenExisting)
                .ok()
                .map_or(47821, |s| s.settings().port);
            format!("http://127.0.0.1:{port}")
        });
    let mut api_key = env
        .get("GEMINI_GATEWAY_API_KEY")
        .filter(|s| !s.trim().is_empty());
    let mut prompt_parts: Vec<String> = Vec::new();

    let mut remaining = args;
    while let Some((arg, tail)) = remaining.split_first() {
        remaining = match (arg.as_str(), tail) {
            ("-m" | "--model", [value, tail @ ..]) => {
                model.clone_from(value);
                tail
            }
            ("-s" | "--system", [value, tail @ ..]) => {
                system = Some(value.clone());
                tail
            }
            ("--thinking", [raw, tail @ ..]) => {
                let tl = raw
                    .parse::<u8>()
                    .ok()
                    .filter(|&v| v <= 2)
                    .or_else(|| crate::openai::models::reasoning_effort_level(raw))
                    .ok_or_else(|| GatewayFault::bad_request("INVALID_THINKING_LEVEL"))?;
                thinking_level = Some(tl);
                tail
            }
            ("-f" | "--file", [value, tail @ ..]) => {
                files.push(value.clone());
                tail
            }
            ("-i" | "--image", [value, tail @ ..]) => {
                images.push(value.clone());
                tail
            }
            ("--pdf" | "--document", [value, tail @ ..]) => {
                pdfs.push(value.clone());
                tail
            }
            ("--url", [value, tail @ ..]) => {
                origin.clone_from(value);
                tail
            }
            ("--key", [value, tail @ ..]) => {
                api_key = Some(value.clone());
                tail
            }
            ("--json", _) => {
                json_mode = true;
                tail
            }
            (arg, _) if arg.starts_with('-') && arg != "-" => {
                return Err(GatewayFault::bad_request("UNSUPPORTED_ARGUMENT"));
            }
            (arg, _) => {
                prompt_parts.push(arg.to_string());
                tail
            }
        };
    }

    let prompt = if prompt_parts.is_empty() || prompt_parts == ["-"] {
        let mut stdin_buf = String::new();
        std::io::stdin()
            .take(4 * 1024 * 1024)
            .read_to_string(&mut stdin_buf)
            .map_err(|_| GatewayFault::bad_request("PROMPT_REQUIRED"))?;
        stdin_buf
    } else {
        prompt_parts.join(" ")
    };

    let key = api_key
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| GatewayFault::new("API_KEY_REQUIRED", 401))?;
    let payload = build_chat_cli_payload_with_media(
        &prompt,
        system.as_deref(),
        &model,
        thinking_level,
        &files,
        &images,
        &pdfs,
    )?;
    let url = Url::parse(&format!(
        "{}/v1/chat/completions",
        origin.trim_end_matches('/')
    ))
    .map_err(|_| GatewayFault::bad_request("INVALID_GATEWAY_URL"))?;
    let mut headers = HeaderMap::new();
    headers.insert(
        http::header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    headers.insert(
        http::header::AUTHORIZATION,
        HeaderValue::from_str(&format!("Bearer {key}"))
            .map_err(|_| GatewayFault::new("INVALID_API_KEY", 401))?,
    );
    let body_bytes =
        serde_json::to_vec(&payload).map_err(|_| GatewayFault::new("INTERNAL_ERROR", 500))?;
    let resp = send_http1_request(
        &url,
        Method::POST,
        headers,
        Bytes::from(body_bytes),
        Duration::from_secs(180),
        MAX_CHAT_RESPONSE_BYTES,
        env,
    )
    .await?;

    let parsed: Value = serde_json::from_slice(&resp.body)
        .map_err(|_| GatewayFault::new("INVALID_GATEWAY_RESPONSE", 502))?;
    if !resp.status.is_success() {
        write_cli_output(parsed)?;
        return Ok(CliOutcome::ExitFailed);
    }
    let incomplete = parsed.get("status").and_then(Value::as_str) == Some("incomplete")
        || parsed.get("incomplete").and_then(Value::as_bool) == Some(true)
        || parsed
            .get("incomplete_details")
            .is_some_and(|v| !v.is_null())
        || resp
            .headers
            .get("x-gemini-incomplete")
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.eq_ignore_ascii_case("true"));
    if json_mode {
        write_cli_output(parsed)?;
    } else {
        let text = parsed
            .pointer("/choices/0/message/content")
            .and_then(Value::as_str)
            .unwrap_or("");
        write_cli_output(text)?;
        if incomplete {
            eprintln!("warning: response is incomplete due to upstream interruption");
        }
    }
    Ok(if incomplete {
        CliOutcome::ExitFailed
    } else {
        CliOutcome::ExitOk
    })
}

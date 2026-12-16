//! Native Google Gemini main-service Terms of Service HTTP/2 RPCs and diagnostics.
//!
//! Calls `/assistant.mobile.robin.RobinService/GetTermsOfServiceVersion` and
//! `/assistant.mobile.robin.RobinService/AcceptTermsOfService`, distinguishing underlying
//! socket early close (`TOS_STREAM_CLOSED_EARLY`) from peer HTTP/2 `RST_STREAM`
//! (`TOS_STREAM_RESET` + `rstCode`), and preserving structured `termsEvidence`.

use std::time::{Duration, Instant};

use bytes::Bytes;
use http::{HeaderMap, HeaderValue};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use url::Url;

use crate::gateway::environment::EnvSnapshot;
use crate::gateway::error::GatewayFault;
use crate::gateway::state::now_ms;
use crate::gateway::telemetry::format_unix_secs_iso;
use crate::wire::protobuf::{WireField, length_delimited, parse, read_varint, varint_field};
use crate::wire::robin::{
    RequestMetadataOptions, build_request_metadata, decode_grpc_frames, encode_grpc_frame,
};
use crate::wire::transport::{H2ChunkPoll, H2Keepalive, open_h2_stream};
use crate::wire::user_agent::resolve_outbound_user_agent;

pub const TERMS_VERSION_RPC: &str = "/assistant.mobile.robin.RobinService/GetTermsOfServiceVersion";
pub const TERMS_ACCEPT_RPC: &str = "/assistant.mobile.robin.RobinService/AcceptTermsOfService";

pub const DEFAULT_TERMS_RPC_TIMEOUT: Duration = Duration::from_secs(10);
pub const MAX_TERMS_RPC_TIMEOUT: Duration = Duration::from_secs(15);
pub const DEFAULT_TERMS_OVERALL_TIMEOUT: Duration = Duration::from_secs(35);

const MAX_TOS_REQUEST_BYTES: usize = 4096;
const MAX_TOS_RESPONSE_BYTES: usize = 1024 * 1024;
const MAX_TOS_FRAME_BYTES: usize = 512 * 1024;
const MAX_ACCESS_TOKEN_BYTES: usize = 65_536;
const MAX_UPSTREAM_MESSAGE_CHARS: usize = 240;

const SAFE_TOS_CODES: &[&str] = &[
    "TOS_CREDENTIAL_REQUIRED",
    "TOS_CANCELLED",
    "TOS_TIMEOUT",
    "TOS_RATE_LIMITED",
    "TOS_AUTH_REJECTED",
    "TOS_HTTP_REJECTED",
    "TOS_INVALID_STATUS",
    "TOS_PRECONDITION_REQUIRED",
    "TOS_UPSTREAM_REJECTED",
    "TOS_CONNECTION_FAILED",
    "TOS_STREAM_RESET",
    "TOS_STREAM_FAILED",
    "TOS_STREAM_CLOSED_EARLY",
    "TOS_RESPONSE_TOO_LARGE",
    "TOS_INVALID_RESPONSE",
    "TOS_INCOMPLETE_RESPONSE",
    "TOS_VERSION_MISSING",
    "TOS_COMPLETION_FAILED",
];

/// Normalizes an arbitrary error code into the 18-code safe `ToS` failure allowlist.
#[must_use]
pub fn terms_failure_code(code: &str) -> &'static str {
    SAFE_TOS_CODES
        .iter()
        .copied()
        .find(|&allowed| allowed == code)
        .unwrap_or("TOS_COMPLETION_FAILED")
}

/// Sanitizes an upstream gRPC/HTTP error message for safe display and persistence.
#[must_use]
pub fn sanitize_upstream_message(raw: Option<&str>) -> Option<String> {
    let raw = raw?;
    let mut cleaned = String::with_capacity(raw.len().min(MAX_UPSTREAM_MESSAGE_CHARS));
    let mut last_ws = false;
    for ch in raw.chars() {
        if ch.is_control() {
            if !last_ws && !cleaned.is_empty() {
                cleaned.push(' ');
                last_ws = true;
            }
            continue;
        }
        if ch.is_whitespace() {
            if !last_ws && !cleaned.is_empty() {
                cleaned.push(' ');
                last_ws = true;
            }
        } else {
            cleaned.push(ch);
            last_ws = false;
        }
        if cleaned.chars().count() >= MAX_UPSTREAM_MESSAGE_CHARS {
            break;
        }
    }
    let trimmed = cleaned.trim();
    if trimmed.is_empty() {
        return None;
    }
    let lc = trimmed.to_ascii_lowercase();
    if lc.contains("ya29.")
        || lc.contains("bearer ")
        || lc.contains("refresh_token")
        || lc.contains("1//")
        || lc.contains("gocspx-")
        || lc.contains("http://")
        || lc.contains("https://")
        || lc.contains('@')
        || ["sk-", "gsk_", "gw_", "gk_", "gapi_"]
            .iter()
            .any(|p| lc.contains(p))
        || trimmed
            .split(|c: char| !c.is_ascii_alphanumeric() && c != '_' && c != '-')
            .any(|tok| {
                tok.len() >= 64 || (tok.len() >= 7 && tok.bytes().all(|b| b.is_ascii_digit()))
            })
    {
        return Some("[redacted upstream message]".to_string());
    }
    Some(trimmed.to_string())
}

/// Builds a safe, schema-checked `termsEvidence` JSON object matching `safeTermsEvidence()`.
#[must_use]
pub fn safe_terms_evidence(
    operation: &str,
    upstream_http_status: Option<u16>,
    grpc_status: Option<u32>,
    upstream_message: Option<&str>,
    rst_code: Option<u32>,
) -> Option<Value> {
    if !matches!(operation, "version" | "accept") {
        return None;
    }
    let http_status = upstream_http_status
        .filter(|&s| (100..=599).contains(&s))
        .map_or(Value::Null, Value::from);
    let grpc = grpc_status
        .filter(|&g| g <= 16)
        .map_or(Value::Null, Value::from);
    let msg = sanitize_upstream_message(upstream_message).map_or(Value::Null, Value::String);
    let mut map = Map::new();
    map.insert("operation".into(), Value::String(operation.into()));
    map.insert("upstreamHttpStatus".into(), http_status);
    map.insert("grpcStatus".into(), grpc);
    map.insert("upstreamMessage".into(), msg);
    if let Some(rst) = rst_code.filter(|&c| c >= 1) {
        map.insert("rstCode".into(), Value::from(rst));
    }
    Some(Value::Object(map))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GoogleTermsVersion {
    pub version: Option<u32>,
    pub legacy_version: Option<u32>,
    pub version_response_sha256: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GoogleTermsAccepted {
    pub version: u32,
    pub legacy_version: u32,
    pub version_response_sha256: String,
    pub accepted_at_iso: String,
    pub accepted_at_ms: u64,
}

impl GoogleTermsAccepted {
    /// Converts the accepted `ToS` receipt into the persisted `state.json` account `terms` object.
    #[must_use]
    pub fn to_state_json(&self) -> Value {
        json!({
            "status": "accepted",
            "accepted": true,
            "version": self.version,
            "legacyVersion": self.legacy_version,
            "versionResponseSha256": self.version_response_sha256,
            "acceptedAt": self.accepted_at_iso,
            "confirmedAt": self.accepted_at_ms,
            "source": "google_robin",
        })
    }
}

fn is_valid_language_tag(lang: &str) -> bool {
    if lang.is_empty() || lang.len() > 35 {
        return false;
    }
    let mut parts = lang.split('-');
    let Some(primary) = parts.next() else {
        return false;
    };
    if !(2..=3).contains(&primary.len()) || !primary.bytes().all(|b| b.is_ascii_alphabetic()) {
        return false;
    }
    for sub in parts {
        if !(1..=8).contains(&sub.len()) || !sub.bytes().all(|b| b.is_ascii_alphanumeric()) {
            return false;
        }
    }
    true
}

fn terms_metadata(language: &str) -> Result<Vec<u8>, GatewayFault> {
    build_request_metadata(&RequestMetadataOptions {
        client_type: 21,
        ui_source: Some(1),
        language_code: Some(language.to_string()),
        interface_language_code: Some(language.to_string()),
        ..Default::default()
    })
    .map_err(|_| GatewayFault::new("TOS_INVALID_RESPONSE", 502))
}

fn one_field<'a>(
    fields: &'a [WireField<'a>],
    number: u32,
    wire: u8,
) -> Result<Option<&'a WireField<'a>>, GatewayFault> {
    let mut found: Option<&WireField<'_>> = None;
    for field in fields {
        if field.number == number {
            if field.wire != wire || found.is_some() {
                return Err(GatewayFault::new("TOS_INVALID_RESPONSE", 502));
            }
            found = Some(field);
        }
    }
    Ok(found)
}

fn parse_version_varint(field: Option<&WireField<'_>>) -> Result<Option<u32>, GatewayFault> {
    let Some(f) = field else {
        return Ok(None);
    };
    if f.payload.is_empty() || f.payload.len() > 5 {
        return Err(GatewayFault::new("TOS_INVALID_RESPONSE", 502));
    }
    if f.payload.last().is_some_and(|&b| (b & 0x80) != 0) {
        return Err(GatewayFault::new("TOS_INVALID_RESPONSE", 502));
    }
    let (val, next) =
        read_varint(f.payload, 0).map_err(|_| GatewayFault::new("TOS_INVALID_RESPONSE", 502))?;
    if next != f.payload.len() || val > 0x7fff_ffff {
        return Err(GatewayFault::new("TOS_INVALID_RESPONSE", 502));
    }
    let v = u32::try_from(val).map_err(|_| GatewayFault::new("TOS_INVALID_RESPONSE", 502))?;
    Ok((v > 0).then_some(v))
}

fn decode_grpc_message_header(headers: &HeaderMap) -> Option<String> {
    let raw = headers.get("grpc-message")?.to_str().ok()?;
    let mut bytes = Vec::with_capacity(raw.len());
    let mut rest = raw.as_bytes();
    while let Some((&b, tail)) = rest.split_first() {
        if b == b'%'
            && let Some((hex, after)) = tail.split_first_chunk::<2>()
            && hex.iter().all(u8::is_ascii_hexdigit)
            && let Ok(hs) = std::str::from_utf8(hex)
            && let Ok(val) = u8::from_str_radix(hs, 16)
        {
            bytes.push(val);
            rest = after;
            continue;
        }
        bytes.push(b);
        rest = tail;
    }
    let decoded = String::from_utf8_lossy(&bytes);
    sanitize_upstream_message(Some(&decoded))
}

fn parse_strict_grpc_status(headers: &HeaderMap) -> Result<Option<u32>, GatewayFault> {
    let Some(raw) = headers.get("grpc-status") else {
        return Ok(None);
    };
    let s = raw
        .to_str()
        .map_err(|_| GatewayFault::new("TOS_INVALID_STATUS", 502))?
        .trim();
    if !(1..=2).contains(&s.len()) || !s.bytes().all(|b| b.is_ascii_digit()) {
        return Err(GatewayFault::new("TOS_INVALID_STATUS", 502));
    }
    let code = s
        .parse::<u32>()
        .map_err(|_| GatewayFault::new("TOS_INVALID_STATUS", 502))?;
    if code > 16 {
        return Err(GatewayFault::new("TOS_INVALID_STATUS", 502));
    }
    Ok(Some(code))
}

fn attach_evidence(
    fault: GatewayFault,
    operation: &str,
    http_status: Option<u16>,
    grpc_status: Option<u32>,
    upstream_message: Option<&str>,
    rst_code: Option<u32>,
) -> GatewayFault {
    if let Some(ev) = safe_terms_evidence(
        operation,
        http_status,
        grpc_status,
        upstream_message,
        rst_code,
    ) {
        fault.with_terms_evidence(ev)
    } else {
        fault
    }
}

fn classify_grpc_error(code: u32) -> GatewayFault {
    match code {
        8 => GatewayFault::new("TOS_RATE_LIMITED", 429),
        7 | 16 => GatewayFault::new("TOS_AUTH_REJECTED", 403),
        9 => GatewayFault::new("TOS_PRECONDITION_REQUIRED", 502),
        _ => GatewayFault::new("TOS_UPSTREAM_REJECTED", 502),
    }
}

/// Executes a single unary HTTP/2 gRPC Terms RPC against `native_origin`, attaching
/// structured `termsEvidence` and separating `TOS_STREAM_CLOSED_EARLY` from `TOS_STREAM_RESET`.
pub async fn terms_rpc(
    native_origin: &str,
    access_token: &str,
    rpc_path: &str,
    payload: &[u8],
    timeout: Duration,
    user_agent: &str,
    env: &EnvSnapshot,
) -> Result<Vec<u8>, GatewayFault> {
    let operation = match rpc_path {
        TERMS_VERSION_RPC => "version",
        TERMS_ACCEPT_RPC => "accept",
        _ => return Err(GatewayFault::new("TOS_INVALID_RESPONSE", 502)),
    };
    if payload.len() > MAX_TOS_REQUEST_BYTES {
        return Err(GatewayFault::new("TOS_INVALID_RESPONSE", 502));
    }
    if access_token.is_empty()
        || access_token.len() > MAX_ACCESS_TOKEN_BYTES
        || access_token.chars().any(char::is_whitespace)
    {
        return Err(attach_evidence(
            GatewayFault::new("TOS_CREDENTIAL_REQUIRED", 401),
            operation,
            None,
            None,
            None,
            None,
        ));
    }
    let timeout = timeout.clamp(Duration::from_millis(1), MAX_TERMS_RPC_TIMEOUT);
    let url = Url::parse(&format!(
        "{}{}",
        native_origin.trim_end_matches('/'),
        rpc_path
    ))
    .map_err(|_| {
        attach_evidence(
            GatewayFault::new("TOS_CONNECTION_FAILED", 502),
            operation,
            None,
            None,
            None,
            None,
        )
    })?;
    let framed = encode_grpc_frame(payload).map_err(|_| {
        attach_evidence(
            GatewayFault::new("TOS_INVALID_RESPONSE", 502),
            operation,
            None,
            None,
            None,
            None,
        )
    })?;

    let mut headers = HeaderMap::new();
    headers.insert(
        http::header::AUTHORIZATION,
        HeaderValue::from_str(&format!("Bearer {access_token}")).map_err(|_| {
            attach_evidence(
                GatewayFault::new("TOS_CREDENTIAL_REQUIRED", 401),
                operation,
                None,
                None,
                None,
                None,
            )
        })?,
    );
    headers.insert(
        http::header::CONTENT_TYPE,
        HeaderValue::from_static("application/grpc"),
    );
    headers.insert(http::header::TE, HeaderValue::from_static("trailers"));
    if let Ok(tval) = HeaderValue::from_str(&format!("{}m", timeout.as_millis().max(1))) {
        headers.insert("grpc-timeout", tval);
    }
    if let Ok(uval) = HeaderValue::from_str(user_agent) {
        headers.insert(http::header::USER_AGENT, uval);
    }

    let deadline = Instant::now() + timeout;
    let mut stream = match open_h2_stream(
        &url,
        headers,
        Bytes::from(framed),
        timeout,
        H2Keepalive::default(),
        env,
    )
    .await
    {
        Ok(s) => s,
        Err(err) => return Err(map_transport_err(&err, operation, None, None, None)),
    };

    let http_status = Some(stream.status.as_u16());
    let mut upstream_msg = decode_grpc_message_header(&stream.headers);
    let mut grpc_status: Option<u32> = None;

    if stream.status.as_u16() == 429 {
        return Err(attach_evidence(
            GatewayFault::new("TOS_RATE_LIMITED", 429),
            operation,
            http_status,
            grpc_status,
            upstream_msg.as_deref(),
            None,
        ));
    }
    if matches!(stream.status.as_u16(), 401 | 403) {
        return Err(attach_evidence(
            GatewayFault::new("TOS_AUTH_REJECTED", stream.status.as_u16()),
            operation,
            http_status,
            grpc_status,
            upstream_msg.as_deref(),
            None,
        ));
    }
    if stream.status.as_u16() != 200 {
        return Err(attach_evidence(
            GatewayFault::new("TOS_HTTP_REJECTED", 502),
            operation,
            http_status,
            grpc_status,
            upstream_msg.as_deref(),
            None,
        ));
    }

    match parse_strict_grpc_status(&stream.headers) {
        Ok(Some(code)) => {
            grpc_status = Some(code);
            if code != 0 {
                return Err(attach_evidence(
                    classify_grpc_error(code),
                    operation,
                    http_status,
                    grpc_status,
                    upstream_msg.as_deref(),
                    None,
                ));
            }
        }
        Ok(None) => {}
        Err(e) => {
            return Err(attach_evidence(
                e,
                operation,
                http_status,
                grpc_status,
                upstream_msg.as_deref(),
                None,
            ));
        }
    }

    let mut raw_buf = Vec::new();
    let mut resp_frames = Vec::new();
    loop {
        if Instant::now() >= deadline {
            return Err(attach_evidence(
                GatewayFault::new("TOS_TIMEOUT", 504),
                operation,
                http_status,
                grpc_status,
                upstream_msg.as_deref(),
                None,
            ));
        }
        match stream.next_chunk(None).await {
            Ok(H2ChunkPoll::Data(chunk)) => {
                if raw_buf.len().saturating_add(chunk.len()) > MAX_TOS_RESPONSE_BYTES {
                    return Err(attach_evidence(
                        GatewayFault::new("TOS_RESPONSE_TOO_LARGE", 502),
                        operation,
                        http_status,
                        grpc_status,
                        upstream_msg.as_deref(),
                        None,
                    ));
                }
                raw_buf.extend_from_slice(&chunk);
                let decoded = decode_grpc_frames(&mut raw_buf).map_err(|_| {
                    attach_evidence(
                        GatewayFault::new("TOS_INVALID_RESPONSE", 502),
                        operation,
                        http_status,
                        grpc_status,
                        upstream_msg.as_deref(),
                        None,
                    )
                })?;
                resp_frames.extend(decoded);
                if resp_frames.len() > 1 {
                    return Err(attach_evidence(
                        GatewayFault::new("TOS_INVALID_RESPONSE", 502),
                        operation,
                        http_status,
                        grpc_status,
                        upstream_msg.as_deref(),
                        None,
                    ));
                }
            }
            Ok(H2ChunkPoll::Eof) => break,
            Ok(H2ChunkPoll::IdleTimeout) => {
                return Err(attach_evidence(
                    GatewayFault::new("TOS_TIMEOUT", 504),
                    operation,
                    http_status,
                    grpc_status,
                    upstream_msg.as_deref(),
                    None,
                ));
            }
            Err(err) => {
                return Err(map_transport_err(
                    &err,
                    operation,
                    http_status,
                    grpc_status,
                    upstream_msg.as_deref(),
                ));
            }
        }
    }

    match stream.trailers().await {
        Ok(Some(trailers)) => {
            if let Some(m) = decode_grpc_message_header(&trailers) {
                upstream_msg = Some(m);
            }
            match parse_strict_grpc_status(&trailers) {
                Ok(Some(code)) => {
                    grpc_status = Some(code);
                    if code != 0 {
                        return Err(attach_evidence(
                            classify_grpc_error(code),
                            operation,
                            http_status,
                            grpc_status,
                            upstream_msg.as_deref(),
                            None,
                        ));
                    }
                }
                Ok(None) => {}
                Err(e) => {
                    return Err(attach_evidence(
                        e,
                        operation,
                        http_status,
                        grpc_status,
                        upstream_msg.as_deref(),
                        None,
                    ));
                }
            }
        }
        Ok(None) => {}
        Err(err) => {
            return Err(map_transport_err(
                &err,
                operation,
                http_status,
                grpc_status,
                upstream_msg.as_deref(),
            ));
        }
    }

    if !raw_buf.is_empty() {
        return Err(attach_evidence(
            GatewayFault::new("TOS_INVALID_RESPONSE", 502),
            operation,
            http_status,
            grpc_status,
            upstream_msg.as_deref(),
            None,
        ));
    }
    if http_status != Some(200) || grpc_status != Some(0) || resp_frames.len() != 1 {
        return Err(attach_evidence(
            GatewayFault::new("TOS_INCOMPLETE_RESPONSE", 502),
            operation,
            http_status,
            grpc_status,
            upstream_msg.as_deref(),
            None,
        ));
    }
    let Some(first) = resp_frames.into_iter().next() else {
        return Err(attach_evidence(
            GatewayFault::new("TOS_INCOMPLETE_RESPONSE", 502),
            operation,
            http_status,
            grpc_status,
            upstream_msg.as_deref(),
            None,
        ));
    };
    if first.len() > MAX_TOS_FRAME_BYTES {
        return Err(attach_evidence(
            GatewayFault::new("TOS_INVALID_RESPONSE", 502),
            operation,
            http_status,
            grpc_status,
            upstream_msg.as_deref(),
            None,
        ));
    }
    Ok(first)
}

fn map_transport_err(
    err: &GatewayFault,
    operation: &str,
    http_status: Option<u16>,
    grpc_status: Option<u32>,
    upstream_msg: Option<&str>,
) -> GatewayFault {
    if err.code == "NATIVE_TURN_TIMEOUT" {
        return attach_evidence(
            GatewayFault::new("TOS_TIMEOUT", 504),
            operation,
            http_status,
            grpc_status,
            upstream_msg,
            None,
        );
    }
    if err.is_transport_closed_early() {
        return attach_evidence(
            GatewayFault::new("TOS_STREAM_CLOSED_EARLY", 502),
            operation,
            http_status,
            grpc_status,
            upstream_msg,
            None,
        );
    }
    if err.code == "NATIVE_STREAM_RESET" {
        if let Some(rst) = err.rst_code().filter(|&c| c > 0) {
            return attach_evidence(
                GatewayFault::new("TOS_STREAM_RESET", 502).with_rst_code(rst),
                operation,
                http_status,
                grpc_status,
                upstream_msg,
                Some(rst),
            );
        }
        return attach_evidence(
            GatewayFault::new("TOS_STREAM_CLOSED_EARLY", 502),
            operation,
            http_status,
            grpc_status,
            upstream_msg,
            None,
        );
    }
    if err.code == "NATIVE_CONNECTION_FAILED"
        || err.code == "PROXY_CONNECT_TIMEOUT"
        || err.code == "TLS_REQUIRED"
    {
        return attach_evidence(
            GatewayFault::new("TOS_CONNECTION_FAILED", 502),
            operation,
            http_status,
            grpc_status,
            upstream_msg,
            None,
        );
    }
    attach_evidence(
        GatewayFault::new("TOS_STREAM_FAILED", 502),
        operation,
        http_status,
        grpc_status,
        upstream_msg,
        None,
    )
}

/// Fetches the current native Gemini Terms of Service version from Google.
pub async fn fetch_google_terms_version(
    native_origin: &str,
    access_token: &str,
    language: &str,
    timeout: Duration,
    env: &EnvSnapshot,
) -> Result<GoogleTermsVersion, GatewayFault> {
    if !is_valid_language_tag(language) {
        return Err(GatewayFault::new("TOS_INVALID_RESPONSE", 502));
    }
    let meta = terms_metadata(language)?;
    let mut body = length_delimited(1, language.as_bytes())
        .map_err(|_| GatewayFault::new("TOS_INVALID_RESPONSE", 502))?;
    body.extend_from_slice(
        &length_delimited(2, &meta).map_err(|_| GatewayFault::new("TOS_INVALID_RESPONSE", 502))?,
    );
    let ua = resolve_outbound_user_agent(env);
    let resp = terms_rpc(
        native_origin,
        access_token,
        TERMS_VERSION_RPC,
        &body,
        timeout,
        &ua,
        env,
    )
    .await?;
    decode_terms_version_response(&resp)
}

/// Decodes a `GetTermsOfServiceVersion` protobuf payload.
pub fn decode_terms_version_response(resp: &[u8]) -> Result<GoogleTermsVersion, GatewayFault> {
    if resp.len() > MAX_TOS_FRAME_BYTES {
        return Err(GatewayFault::new("TOS_INVALID_RESPONSE", 502));
    }
    let fields = parse(resp).map_err(|_| GatewayFault::new("TOS_INVALID_RESPONSE", 502))?;
    let version = parse_version_varint(one_field(&fields, 1, 0)?)?;
    let legacy_version = parse_version_varint(one_field(&fields, 2, 0)?)?;
    for n in [3, 4, 5] {
        let _ = one_field(&fields, n, 2)?;
    }
    if version.is_none() && legacy_version.is_none() {
        return Err(GatewayFault::new("TOS_VERSION_MISSING", 502));
    }
    let mut hasher = Sha256::new();
    hasher.update(resp);
    let digest = hasher.finalize();
    let mut hex = String::with_capacity(64);
    for byte in digest {
        use std::fmt::Write as _;
        let _ = write!(&mut hex, "{byte:02x}");
    }
    Ok(GoogleTermsVersion {
        version,
        legacy_version,
        version_response_sha256: hex,
    })
}

/// Builds the `AcceptTermsOfService` protobuf payload.
pub fn build_accept_terms_payload(
    legacy_version: u32,
    user_agent: &str,
    language: &str,
    at_ms: u64,
) -> Result<Vec<u8>, GatewayFault> {
    let meta = terms_metadata(language)?;
    let seconds = at_ms / 1000;
    let nanos = (at_ms % 1000).saturating_mul(1_000_000);
    let mut ts =
        varint_field(1, seconds).map_err(|_| GatewayFault::new("TOS_INVALID_RESPONSE", 502))?;
    if nanos > 0 {
        ts.extend_from_slice(
            &varint_field(2, nanos).map_err(|_| GatewayFault::new("TOS_INVALID_RESPONSE", 502))?,
        );
    }
    let mut body = Vec::new();
    body.extend_from_slice(
        &length_delimited(4, user_agent.as_bytes())
            .map_err(|_| GatewayFault::new("TOS_INVALID_RESPONSE", 502))?,
    );
    body.extend_from_slice(
        &varint_field(5, 21).map_err(|_| GatewayFault::new("TOS_INVALID_RESPONSE", 502))?,
    );
    body.extend_from_slice(
        &varint_field(6, u64::from(legacy_version))
            .map_err(|_| GatewayFault::new("TOS_INVALID_RESPONSE", 502))?,
    );
    body.extend_from_slice(
        &length_delimited(7, &meta).map_err(|_| GatewayFault::new("TOS_INVALID_RESPONSE", 502))?,
    );
    body.extend_from_slice(
        &length_delimited(10, &ts).map_err(|_| GatewayFault::new("TOS_INVALID_RESPONSE", 502))?,
    );
    Ok(body)
}

/// Fetches the current `ToS` version and submits `AcceptTermsOfService` to Google.
pub async fn accept_google_main_terms(
    native_origin: &str,
    access_token: &str,
    language: &str,
    timeout: Duration,
    env: &EnvSnapshot,
) -> Result<GoogleTermsAccepted, GatewayFault> {
    let rpc_timeout = timeout.min(DEFAULT_TERMS_RPC_TIMEOUT);
    let current =
        fetch_google_terms_version(native_origin, access_token, language, rpc_timeout, env).await?;
    let Some(version_no) = current.legacy_version else {
        return Err(GatewayFault::new("TOS_VERSION_MISSING", 502));
    };
    let ua = resolve_outbound_user_agent(env);
    let at_ms = now_ms();
    let body = build_accept_terms_payload(version_no, &ua, language, at_ms)?;
    let accepted_bytes = terms_rpc(
        native_origin,
        access_token,
        TERMS_ACCEPT_RPC,
        &body,
        rpc_timeout,
        &ua,
        env,
    )
    .await?;
    if accepted_bytes.len() > MAX_TOS_FRAME_BYTES {
        return Err(GatewayFault::new("TOS_INVALID_RESPONSE", 502));
    }
    let accepted_fields =
        parse(&accepted_bytes).map_err(|_| GatewayFault::new("TOS_INVALID_RESPONSE", 502))?;
    let _ = one_field(&accepted_fields, 1, 2)?;
    let secs = at_ms / 1000;
    let millis = at_ms % 1000;
    let base_iso = format_unix_secs_iso(secs);
    let accepted_at_iso = base_iso
        .strip_suffix('Z')
        .map_or(base_iso.clone(), |s| format!("{s}.{millis:03}Z"));
    Ok(GoogleTermsAccepted {
        version: version_no,
        legacy_version: version_no,
        version_response_sha256: current.version_response_sha256,
        accepted_at_iso,
        accepted_at_ms: at_ms,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encodes_accept_terms_with_neutral_user_agent_and_validates_version() {
        let ver_wire = [varint_field(1, 100).unwrap(), varint_field(2, 42).unwrap()].concat();
        let decoded = decode_terms_version_response(&ver_wire).unwrap();
        assert_eq!(decoded.version, Some(100));
        assert_eq!(decoded.legacy_version, Some(42));
        assert_eq!(decoded.version_response_sha256.len(), 64);

        let accept_wire = build_accept_terms_payload(42, "node", "en", 1_700_000_000_500).unwrap();
        let fields = parse(&accept_wire).unwrap();
        let f4 = fields.iter().find(|f| f.number == 4).unwrap();
        assert_eq!(f4.payload, b"node");
        assert!(fields.iter().any(|f| f.number == 5 && f.wire == 0));
        assert!(fields.iter().any(|f| f.number == 6 && f.wire == 0));
        assert!(fields.iter().any(|f| f.number == 7 && f.wire == 2));
        assert!(fields.iter().any(|f| f.number == 10 && f.wire == 2));
    }

    #[test]
    fn safe_terms_evidence_distinguishes_rst_code_and_redacts_tokens() {
        let ev = safe_terms_evidence(
            "accept",
            Some(200),
            Some(9),
            Some("ya29.secret_tok"),
            Some(2),
        )
        .unwrap();
        assert_eq!(ev["operation"], json!("accept"));
        assert_eq!(ev["rstCode"], json!(2));
        assert_eq!(ev["upstreamMessage"], json!("[redacted upstream message]"));
        assert!(safe_terms_evidence("invalid_op", Some(200), None, None, None).is_none());
    }
}

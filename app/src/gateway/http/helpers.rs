//! Shared HTTP request parsing, URI validation, and security-header response helpers.

use axum::body::Body;
use axum::http::header::{self, HeaderName, HeaderValue};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use serde_json::Value;

use crate::gateway::error::GatewayFault;
use crate::gateway::security::single_header_str;

const CSP_HEADER: &str = "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'self'";

pub(in crate::gateway) fn only_keys(value: &Value, allowed: &[&str]) -> Result<(), GatewayFault> {
    let Some(obj) = value.as_object() else {
        return Err(GatewayFault::bad_request("INVALID_JSON"));
    };
    if obj.keys().any(|k| !allowed.contains(&k.as_str())) {
        return Err(GatewayFault::bad_request("UNSUPPORTED_PARAMETER"));
    }
    Ok(())
}

/// API family named by a client path prefix such as `/openai/v1`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApiPathAlias {
    Bare,
    OpenAi,
    Claude,
    Gemini,
}

/// Maps `/openai/v1/<rest>` and `/claude/v1/<rest>` to `/v1/<rest>`, and
/// `/gemini/v1beta/<rest>` to `/v1beta/<rest>`. Other paths are returned unchanged with
/// [`ApiPathAlias::Bare`]. The rewrite runs before route classification, so every check that
/// applies to the bare path applies to its alias.
#[must_use]
pub fn resolve_api_alias(path: &str) -> (&str, ApiPathAlias) {
    const ALIASES: [(&str, &str, ApiPathAlias); 3] = [
        ("/openai", "/v1", ApiPathAlias::OpenAi),
        ("/claude", "/v1", ApiPathAlias::Claude),
        ("/gemini", "/v1beta", ApiPathAlias::Gemini),
    ];
    for (prefix, version, alias) in ALIASES {
        if let Some(rest) = path.strip_prefix(prefix)
            && let Some(after_version) = rest.strip_prefix(version)
            && (after_version.is_empty() || after_version.starts_with('/'))
        {
            return (rest, alias);
        }
    }
    (path, ApiPathAlias::Bare)
}

pub(super) fn has_bad_uri_encoding(s: &str) -> bool {
    let mut rest = s.as_bytes();
    while let [b, tail @ ..] = rest {
        if *b < 0x20 || *b == 0x7f {
            return true;
        }
        rest = tail;
        if *b == b'%' {
            let [hi, lo, after @ ..] = tail else {
                return true;
            };
            if !hi.is_ascii_hexdigit() || !lo.is_ascii_hexdigit() || (*hi == b'0' && *lo == b'0') {
                return true;
            }
            rest = after;
        }
    }
    false
}

pub(in crate::gateway) async fn read_json_object(
    headers: &HeaderMap,
    body: &mut Option<Body>,
    limit: usize,
    distinguish_non_object: bool,
) -> Result<Value, GatewayFault> {
    let ct = single_header_str(headers, "content-type", "JSON_CONTENT_TYPE_REQUIRED", 415)?
        .unwrap_or("");
    let ct_lc = ct.trim().to_ascii_lowercase();
    if !(ct_lc == "application/json" || ct_lc.starts_with("application/json;")) {
        return Err(GatewayFault::new("JSON_CONTENT_TYPE_REQUIRED", 415));
    }
    let body = body.take().unwrap_or_else(Body::empty);
    let bytes = axum::body::to_bytes(body, limit).await.map_err(|e| {
        if e.to_string().contains("length limit exceeded") {
            GatewayFault::new("REQUEST_TOO_LARGE", 413)
        } else {
            GatewayFault::bad_request("INVALID_JSON")
        }
    })?;
    let text =
        std::str::from_utf8(&bytes).map_err(|_| GatewayFault::bad_request("INVALID_JSON"))?;
    let val: Value =
        serde_json::from_str(text).map_err(|_| GatewayFault::bad_request("INVALID_JSON"))?;
    if !val.is_object() {
        let code = if distinguish_non_object {
            "INVALID_REQUEST"
        } else {
            "INVALID_JSON"
        };
        return Err(GatewayFault::bad_request(code));
    }
    Ok(val)
}

fn base_response_builder(status: u16, cache_control: &'static str) -> http::response::Builder {
    Response::builder()
        .status(StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR))
        .header(header::CACHE_CONTROL, cache_control)
        .header("X-Content-Type-Options", "nosniff")
        .header("Referrer-Policy", "no-referrer")
        .header("X-Frame-Options", "DENY")
        .header("Content-Security-Policy", CSP_HEADER)
}

pub(in crate::gateway) fn json_response(
    status: u16,
    value: &Value,
    extra: &[(&str, &str)],
) -> Response {
    let (final_status, payload) = match serde_json::to_string(value) {
        Ok(s) => (status, s),
        Err(_) => (
            500,
            r#"{"error":{"message":"INTERNAL_ERROR","type":"server_error","param":null,"code":"INTERNAL_ERROR"}}"#
                .to_string(),
        ),
    };
    let mut b = base_response_builder(final_status, "no-store")
        .header(header::CONTENT_TYPE, "application/json; charset=utf-8");
    for (k, v) in extra {
        if let (Ok(name), Ok(val)) = (
            HeaderName::from_bytes(k.as_bytes()),
            HeaderValue::from_str(v),
        ) {
            b = b.header(name, val);
        }
    }
    b.body(Body::from(payload))
        .unwrap_or_else(|_| Response::new(Body::empty()))
}

pub(super) fn bytes_response(status: u16, content_type: &str, bytes: &'static [u8]) -> Response {
    base_response_builder(status, "no-store")
        .header(header::CONTENT_TYPE, content_type)
        .body(Body::from(bytes))
        .unwrap_or_else(|_| Response::new(Body::empty()))
}

pub(in crate::gateway) fn empty_response(status: u16, extra: &[(&str, &str)]) -> Response {
    let mut b = base_response_builder(status, "no-store");
    for (k, v) in extra {
        if let (Ok(name), Ok(val)) = (
            HeaderName::from_bytes(k.as_bytes()),
            HeaderValue::from_str(v),
        ) {
            b = b.header(name, val);
        }
    }
    b.body(Body::empty())
        .unwrap_or_else(|_| Response::new(Body::empty()))
}

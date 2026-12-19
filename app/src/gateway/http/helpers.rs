//! Shared HTTP request parsing, URI validation, and security-header response helpers.

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use axum::body::Body;
use axum::http::header::{self, HeaderName, HeaderValue};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use http_body_util::BodyExt;
use serde_json::{Value, json};
use url::Url;

use crate::gateway::environment::EnvSnapshot;
use crate::gateway::error::GatewayFault;
use crate::gateway::security::single_header_str;
use crate::gateway::state::{SettingsScope, validate_settings_value};

const CSP_HEADER: &str = "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'self'";
pub(in crate::gateway) const BODY_READ_TIMEOUT: Duration = Duration::from_secs(30);
pub(in crate::gateway) const MIN_IN_FLIGHT_BODY_CAP_BYTES: usize = 256 * 1024 * 1024;

/// Tracks aggregate in-flight request body bytes across concurrent HTTP handlers to prevent
/// multi-connection memory exhaustion (`429 GATEWAY_BUSY` on cap breach).
#[derive(Debug)]
pub(in crate::gateway) struct InFlightBodyTracker {
    bytes: AtomicUsize,
    cap: usize,
}

impl InFlightBodyTracker {
    #[must_use]
    pub(in crate::gateway) fn new(cap: usize) -> Self {
        Self {
            bytes: AtomicUsize::new(0),
            cap: cap.max(1),
        }
    }

    fn try_add(&self, n: usize) -> Result<(), GatewayFault> {
        if n == 0 {
            return Ok(());
        }
        let mut cur = self.bytes.load(Ordering::Acquire);
        loop {
            let Some(next) = cur.checked_add(n) else {
                return Err(GatewayFault::new("GATEWAY_BUSY", 429));
            };
            if next > self.cap {
                return Err(GatewayFault::new("GATEWAY_BUSY", 429));
            }
            match self
                .bytes
                .compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => return Ok(()),
                Err(actual) => cur = actual,
            }
        }
    }

    fn release(&self, n: usize) {
        if n > 0 {
            self.bytes.fetch_sub(n, Ordering::AcqRel);
        }
    }
}

struct InFlightBodyGuard<'a> {
    tracker: Option<&'a InFlightBodyTracker>,
    reserved: usize,
}

impl<'a> InFlightBodyGuard<'a> {
    const fn new(tracker: Option<&'a InFlightBodyTracker>) -> Self {
        Self {
            tracker,
            reserved: 0,
        }
    }

    fn reserve(&mut self, n: usize) -> Result<(), GatewayFault> {
        if let Some(t) = self.tracker {
            t.try_add(n)?;
            self.reserved = self.reserved.saturating_add(n);
        }
        Ok(())
    }
}

impl Drop for InFlightBodyGuard<'_> {
    fn drop(&mut self) {
        if let Some(t) = self.tracker {
            t.release(self.reserved);
        }
    }
}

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
    read_json_object_with_options(
        headers,
        body,
        limit,
        distinguish_non_object,
        BODY_READ_TIMEOUT,
        None,
    )
    .await
}

pub(in crate::gateway) async fn read_json_object_with_options(
    headers: &HeaderMap,
    body: &mut Option<Body>,
    limit: usize,
    distinguish_non_object: bool,
    timeout: Duration,
    tracker: Option<&InFlightBodyTracker>,
) -> Result<Value, GatewayFault> {
    read_json_object_with_len_and_options(
        headers,
        body,
        limit,
        distinguish_non_object,
        timeout,
        tracker,
    )
    .await
    .map(|(val, _)| val)
}

pub(in crate::gateway) async fn read_json_object_with_len_and_options(
    headers: &HeaderMap,
    body: &mut Option<Body>,
    limit: usize,
    distinguish_non_object: bool,
    timeout: Duration,
    tracker: Option<&InFlightBodyTracker>,
) -> Result<(Value, usize), GatewayFault> {
    let ct = single_header_str(headers, "content-type", "JSON_CONTENT_TYPE_REQUIRED", 415)?
        .unwrap_or("");
    let ct_lc = ct.trim().to_ascii_lowercase();
    if !(ct_lc == "application/json" || ct_lc.starts_with("application/json;")) {
        return Err(GatewayFault::new("JSON_CONTENT_TYPE_REQUIRED", 415));
    }
    let mut body = body.take().unwrap_or_else(Body::empty);
    let mut guard = InFlightBodyGuard::new(tracker);
    let mut bytes = Vec::new();
    let read_res = tokio::time::timeout(timeout, async {
        while let Some(frame_res) = body.frame().await {
            let frame = frame_res.map_err(|_| GatewayFault::bad_request("INVALID_JSON"))?;
            if let Ok(data) = frame.into_data() {
                if bytes.len().saturating_add(data.len()) > limit {
                    return Err(GatewayFault::new("REQUEST_TOO_LARGE", 413));
                }
                guard.reserve(data.len())?;
                bytes.extend_from_slice(&data);
            }
        }
        Ok::<(), GatewayFault>(())
    })
    .await;
    match read_res {
        Ok(Ok(())) => {}
        Ok(Err(e)) => return Err(e),
        Err(_) => return Err(GatewayFault::new("REQUEST_TIMEOUT", 408)),
    }
    let raw_len = bytes.len();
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
    Ok((val, raw_len))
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

/// Builds standardized HTTP diagnostic and retry headers for any [`GatewayFault`] response
/// across `OpenAI`, Anthropic, Vertex, media, and base HTTP routes (`Wave 2`).
#[must_use]
pub(crate) fn fault_response_headers(
    fault: &GatewayFault,
    ban_secs: Option<u64>,
    turn_meta: Option<(&str, usize, usize)>,
) -> Vec<(&'static str, String)> {
    let mut hdrs = Vec::with_capacity(5);
    if let Some((request_id, failovers, attempts)) = turn_meta {
        hdrs.push(("X-Request-Id", request_id.to_string()));
        hdrs.push(("X-Gemini-Failover-Count", failovers.to_string()));
        hdrs.push(("X-Gemini-Provider-Attempts", attempts.to_string()));
    }
    if fault.http_status() == 413
        || fault.is_generation_committed()
        || fault.is_terminal_no_output()
    {
        hdrs.push(("X-Should-Retry", "false".to_string()));
    }
    let retry_after = ban_secs
        .or_else(|| fault.retry_after_secs())
        .or_else(|| (fault.code == "SERVER_SHUTDOWN").then_some(2));
    if let Some(secs) = retry_after {
        hdrs.push(("Retry-After", secs.to_string()));
    }
    hdrs
}

pub(in crate::gateway) fn json_response_owned(
    status: u16,
    value: &Value,
    extra: &[(&'static str, String)],
) -> Response {
    let refs: Vec<(&str, &str)> = extra.iter().map(|(k, v)| (*k, v.as_str())).collect();
    json_response(status, value, &refs)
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

pub(in crate::gateway) fn sse_security_headers(
    builder: http::response::Builder,
) -> http::response::Builder {
    builder
        .header("X-Accel-Buffering", "no")
        .header("X-Content-Type-Options", "nosniff")
        .header("Referrer-Policy", "no-referrer")
        .header("X-Frame-Options", "DENY")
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

#[must_use]
pub(crate) fn is_remote_bind_host(host: &str) -> bool {
    !matches!(host, "127.0.0.1" | "::1")
}

#[must_use]
pub(crate) fn is_remote_origin(origin: &str) -> bool {
    Url::parse(origin)
        .ok()
        .and_then(|u| u.host_str().map(str::to_string))
        .is_some_and(|h| !matches!(h.as_str(), "127.0.0.1" | "localhost" | "[::1]"))
}

pub(crate) fn parse_public_origin(raw: &str) -> Result<String, GatewayFault> {
    let u = Url::parse(raw).map_err(|_| GatewayFault::bad_request("INVALID_PUBLIC_ORIGIN"))?;
    if !matches!(u.scheme(), "http" | "https")
        || !u.username().is_empty()
        || u.password().is_some()
        || u.path() != "/"
        || u.query().is_some()
        || u.fragment().is_some()
    {
        return Err(GatewayFault::bad_request("INVALID_PUBLIC_ORIGIN"));
    }
    let host = u.host_str().unwrap_or("");
    if u.scheme() == "http" && !matches!(host, "127.0.0.1" | "localhost" | "[::1]") {
        return Err(GatewayFault::bad_request("TLS_REQUIRED"));
    }
    Ok(u.origin().ascii_serialization())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ValidatedListenerConfig {
    pub host: String,
    pub port: u16,
    pub allow_remote: bool,
    pub external: bool,
    pub public_origin: Option<String>,
    pub remote_origin: bool,
}

#[must_use]
/// Precomputed origin/host/CORS policy derived once from a gateway's expected origin URL,
/// eliminating per-request `Url::parse`, string lowercasing, and `BTreeSet` allocation.
#[derive(Debug, Clone)]
pub(in crate::gateway) struct CachedOriginPolicy {
    pub origin_str: String,
    pub expected_url: Url,
    pub expected_host: String,
    pub expected_port: String,
    pub default_port: &'static str,
    pub is_loopback_http: bool,
    pub allowed_origins: BTreeSet<String>,
}

impl CachedOriginPolicy {
    #[must_use]
    pub(in crate::gateway) fn from_origin_str(origin_str: String) -> Option<Self> {
        let expected_url = Url::parse(&origin_str).ok()?;
        let default_port = if expected_url.scheme() == "https" {
            "443"
        } else {
            "80"
        };
        let expected_port = expected_url
            .port()
            .map_or_else(|| default_port.to_string(), |p| p.to_string());
        let expected_host = expected_url
            .host_str()
            .unwrap_or("127.0.0.1")
            .to_ascii_lowercase();
        let loopback_hosts = ["127.0.0.1", "localhost", "[::1]"];
        let is_loopback_http =
            expected_url.scheme() == "http" && loopback_hosts.contains(&expected_host.as_str());
        let port_suffix = if expected_port == default_port {
            String::new()
        } else {
            format!(":{expected_port}")
        };
        let mut allowed_origins = BTreeSet::new();
        if is_loopback_http {
            for h in loopback_hosts {
                allowed_origins.insert(format!("http://{h}{port_suffix}"));
            }
        } else {
            allowed_origins.insert(expected_url.origin().ascii_serialization());
        }
        Some(Self {
            origin_str,
            expected_url,
            expected_host,
            expected_port,
            default_port,
            is_loopback_http,
            allowed_origins,
        })
    }

    #[must_use]
    pub(in crate::gateway) fn is_admin_host(
        &self,
        parsed: &crate::gateway::security::ParsedHost,
    ) -> bool {
        let loopback_hosts = ["127.0.0.1", "localhost", "[::1]"];
        let host_ok = if self.is_loopback_http {
            loopback_hosts.contains(&parsed.hostname.as_str())
        } else {
            parsed.hostname == self.expected_host
        };
        let req_port = if parsed.port.is_empty() {
            self.default_port
        } else {
            parsed.port.as_str()
        };
        host_ok && req_port == self.expected_port
    }
}

pub(crate) fn validate_listener_config(
    env: &EnvSnapshot,
    base_host: &str,
    base_port: u16,
    admin_required: bool,
) -> (ValidatedListenerConfig, Vec<(&'static str, GatewayFault)>) {
    let mut issues = Vec::new();
    let host = env
        .get("GATEWAY_HOST")
        .unwrap_or_else(|| base_host.to_string());
    let port = match env.get("PORT") {
        Some(p_raw) => {
            if let Ok(parsed) = p_raw.parse::<u16>() {
                parsed
            } else {
                issues.push(("port", GatewayFault::bad_request("INVALID_SETTINGS")));
                base_port
            }
        }
        None => base_port,
    };
    if let Err(err) =
        validate_settings_value(&json!({ "host": host, "port": port }), SettingsScope::Full)
    {
        issues.push(("listener", err));
    }

    let external = is_remote_bind_host(&host);
    let allow_remote = env.get("GATEWAY_ALLOW_REMOTE").as_deref() == Some("1");
    let public_origin = match env.get("GATEWAY_PUBLIC_ORIGIN").filter(|s| !s.is_empty()) {
        Some(raw) => match parse_public_origin(&raw) {
            Ok(origin) => Some(origin),
            Err(err) => {
                issues.push(("public_origin", err));
                None
            }
        },
        None => None,
    };
    if external && (!allow_remote || public_origin.is_none()) {
        issues.push((
            "remote_bind",
            GatewayFault::bad_request("EXPLICIT_REMOTE_CONFIGURATION_REQUIRED"),
        ));
    }
    let remote_origin = public_origin.as_deref().is_some_and(is_remote_origin);
    if !admin_required && (external || remote_origin) {
        issues.push((
            "remote_admin_password",
            GatewayFault::new("ADMIN_PASSWORD_REQUIRED_FOR_REMOTE", 503),
        ));
    }
    (
        ValidatedListenerConfig {
            host,
            port,
            allow_remote,
            external,
            public_origin,
            remote_origin,
        },
        issues,
    )
}

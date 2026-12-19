//! Explicit opt-in CORS policy for API routes (`GATEWAY_CORS_ORIGINS`, `Wave 2`).
//!
//! Strictly excluded from `/admin/*`. Handles unauthenticated `OPTIONS` preflight (`204`),
//! attaches `Access-Control-Allow-Origin` / `Access-Control-Expose-Headers` / `Vary: Origin`
//! on matched API responses, and feeds matched origins into `/mcp` and `/sse` origin checks.

use axum::http::header::{HeaderName, HeaderValue};
use axum::http::{HeaderMap, Method};
use axum::response::Response;
use url::Url;

use crate::gateway::environment::EnvSnapshot;
use crate::gateway::http::helpers::empty_response;
use crate::gateway::security::single_header_str;

const ALLOW_METHODS: &str = "GET, POST, DELETE, OPTIONS";
const DEFAULT_ALLOW_HEADERS: &str = "Authorization, x-api-key, x-goog-api-key, anthropic-version, content-type, mcp-session-id, mcp-protocol-version";
const EXPOSE_HEADERS: &str = "mcp-session-id, mcp-protocol-version, retry-after, x-request-id, x-gemini-image-quality, x-gemini-image-quality-routing";
const MAX_AGE: &str = "86400";

/// Parsed `GATEWAY_CORS_ORIGINS` allowlist.
#[derive(Debug, Clone, Default)]
pub struct CorsConfig {
    allow_any: bool,
    origins: Vec<String>,
}

impl CorsConfig {
    /// Parses `GATEWAY_CORS_ORIGINS` (comma-separated valid `http(s)://host[:port]` origins
    /// without path/userinfo/query/fragment, or `*`). Invalid entries are logged by index only.
    #[must_use]
    pub fn from_env(env: &EnvSnapshot) -> Self {
        let Some(raw) = env.get("GATEWAY_CORS_ORIGINS") else {
            return Self::default();
        };
        Self::parse(&raw)
    }

    #[must_use]
    pub fn parse(raw: &str) -> Self {
        let mut cfg = Self::default();
        for (idx, item) in raw.split(',').enumerate() {
            let trimmed = item.trim();
            if trimmed.is_empty() {
                continue;
            }
            if trimmed == "*" {
                cfg.allow_any = true;
                continue;
            }
            if let Some(normalized) = normalize_origin(trimmed) {
                if !cfg.origins.iter().any(|o| o == &normalized) {
                    cfg.origins.push(normalized);
                }
            } else {
                eprintln!(
                    "{}",
                    serde_json::json!({ "event": "cors.origin_ignored", "index": idx })
                );
            }
        }
        cfg
    }

    #[must_use]
    pub fn is_enabled(&self) -> bool {
        self.allow_any || !self.origins.is_empty()
    }

    #[must_use]
    pub fn allows_origin(&self, origin: &str) -> bool {
        if self.allow_any {
            return normalize_origin(origin).is_some();
        }
        let Some(norm) = normalize_origin(origin) else {
            return false;
        };
        self.origins.iter().any(|o| o == &norm)
    }

    /// Returns the `Access-Control-Allow-Origin` header value if `origin` is permitted.
    #[must_use]
    pub fn matched_header_value<'a>(&self, origin: &'a str) -> Option<&'a str> {
        if self.allow_any {
            normalize_origin(origin).map(|_| "*")
        } else if self.allows_origin(origin) {
            Some(origin)
        } else {
            None
        }
    }

    /// Returns all explicitly listed origins (for `/mcp` and `/sse` checks).
    #[must_use]
    pub fn explicit_origins(&self) -> &[String] {
        &self.origins
    }

    #[must_use]
    pub const fn allows_any(&self) -> bool {
        self.allow_any
    }

    /// Handles an unauthenticated `OPTIONS` preflight request on an API route when `Origin` and
    /// `Access-Control-Request-Method` are present.
    #[must_use]
    pub fn maybe_preflight(
        &self,
        method: &Method,
        path: &str,
        headers: &HeaderMap,
    ) -> Option<Response> {
        if method != Method::OPTIONS || !is_api_route(path) || !self.is_enabled() {
            return None;
        }
        if !headers.contains_key("access-control-request-method") {
            return None;
        }
        let origin = single_header_str(headers, "origin", "INVALID_ORIGIN", 400).ok()??;
        let allow_origin = self.matched_header_value(origin.trim())?;
        let req_headers = single_header_str(
            headers,
            "access-control-request-headers",
            "INVALID_ORIGIN",
            400,
        )
        .ok()
        .flatten()
        .map(filter_request_headers)
        .filter(|s| !s.is_empty());
        let allow_headers = req_headers.as_deref().unwrap_or(DEFAULT_ALLOW_HEADERS);
        Some(empty_response(
            204,
            &[
                ("Access-Control-Allow-Origin", allow_origin),
                ("Access-Control-Allow-Methods", ALLOW_METHODS),
                ("Access-Control-Allow-Headers", allow_headers),
                ("Access-Control-Max-Age", MAX_AGE),
                ("Vary", "Origin"),
            ],
        ))
    }

    /// Attaches CORS headers to a matched non-preflight API response.
    pub fn apply_to_response(&self, path: &str, req_headers: &HeaderMap, resp: &mut Response) {
        if !is_api_route(path) || !self.is_enabled() {
            return;
        }
        let Ok(Some(origin)) = single_header_str(req_headers, "origin", "INVALID_ORIGIN", 400)
        else {
            return;
        };
        let Some(allow_origin) = self.matched_header_value(origin.trim()) else {
            return;
        };
        let hdrs = resp.headers_mut();
        if let Ok(v) = HeaderValue::from_str(allow_origin) {
            hdrs.insert(HeaderName::from_static("access-control-allow-origin"), v);
        }
        hdrs.insert(
            HeaderName::from_static("access-control-expose-headers"),
            HeaderValue::from_static(EXPOSE_HEADERS),
        );
        hdrs.append(
            HeaderName::from_static("vary"),
            HeaderValue::from_static("Origin"),
        );
    }
}

/// Returns `true` for API routes eligible for CORS (strictly excluding `/admin/*`).
#[must_use]
pub fn is_api_route(path: &str) -> bool {
    if path.split('/').any(|seg| seg == "." || seg == "..") {
        return false;
    }
    if path == "/admin" || path.starts_with("/admin/") {
        return false;
    }
    path.starts_with("/v1/")
        || path.starts_with("/v1beta/")
        || path.starts_with("/openai/v1/")
        || path.starts_with("/claude/v1/")
        || path.starts_with("/gemini/v1beta/")
        || path == "/mcp"
        || path == "/sse"
        || path == "/messages"
        || path == "/health"
        || path == "/ready"
}

fn normalize_origin(raw: &str) -> Option<String> {
    let parsed = Url::parse(raw).ok()?;
    if !matches!(parsed.scheme(), "http" | "https") {
        return None;
    }
    if !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.query().is_some()
        || parsed.fragment().is_some()
    {
        return None;
    }
    if !matches!(parsed.path(), "" | "/") || raw.ends_with('/') {
        return None;
    }
    let host = parsed.host_str()?;
    let lower_host = host.to_ascii_lowercase();
    match parsed.port() {
        Some(p) => Some(format!("{}://{lower_host}:{p}", parsed.scheme())),
        None => Some(format!("{}://{lower_host}", parsed.scheme())),
    }
}

fn filter_request_headers(raw: &str) -> String {
    raw.split(',')
        .map(str::trim)
        .filter(|h| !h.is_empty() && h.len() <= 128 && h.bytes().all(is_tchar))
        .collect::<Vec<_>>()
        .join(", ")
}

const fn is_tchar(b: u8) -> bool {
    b.is_ascii_alphanumeric()
        || matches!(
            b,
            b'!' | b'#'
                | b'$'
                | b'%'
                | b'&'
                | b'\''
                | b'*'
                | b'+'
                | b'-'
                | b'.'
                | b'^'
                | b'_'
                | b'`'
                | b'|'
                | b'~'
        )
}

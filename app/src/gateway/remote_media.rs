//! SSRF-hardened third-party remote image download (`G-09`).
//!
//! Enforces strict public-host URL rules, DNS-pinned IP connections (defeating DNS-rebinding
//! TOCTOU and bypassing outbound proxies), bounded redirect hops without `https:` -> `http:`
//! downgrade, neutral `"node"` `User-Agent`, strict HTTP `200`, strict `Content-Type` allowlist,
//! and pre-body header validation.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use http::{HeaderMap, HeaderValue, Method};
use url::Url;

use crate::gateway::environment::EnvSnapshot;
use crate::gateway::error::GatewayFault;
use crate::openai::media_validate::{
    MAX_MEDIA_BYTES, is_supported_image_mime, validate_and_trim_image_bytes,
};
use crate::wire::proxy::is_public_ip;
use crate::wire::transport::send_http1_request_checked_with_budget;
use crate::wire::user_agent::neutral_user_agent_header;

const MAX_REDIRECTS: usize = 3;
const MAX_DNS_ANSWERS: usize = 16;

/// Returns true iff `raw` starts with `http://` or `https://` (ASCII case-insensitive).
#[must_use]
pub fn starts_with_http_scheme(raw: &str) -> bool {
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

/// Returns true if `host` is a non-public, single-label, trailing-dot, IP-literal, numeric-TLD,
/// or reserved private suffix.
#[must_use]
pub fn is_disallowed_remote_hostname(host: &str) -> bool {
    let bare = host.trim_matches(['[', ']']);
    if bare.is_empty()
        || bare.ends_with('.')
        || !bare.contains('.')
        || bare.parse::<std::net::IpAddr>().is_ok()
    {
        return true;
    }
    let lc = bare.to_ascii_lowercase();
    if lc == "localhost"
        || [
            ".localhost",
            ".local",
            ".localdomain",
            ".internal",
            ".home",
            ".lan",
            ".arpa",
            ".invalid",
            ".test",
            ".onion",
        ]
        .iter()
        .any(|sfx| lc.ends_with(sfx))
    {
        return true;
    }
    lc.rsplit('.')
        .next()
        .is_none_or(|tld| tld.is_empty() || tld.bytes().all(|b| b.is_ascii_digit()))
}

/// Fetches remote image bytes with strict URL/host validation, DNS-pinned IP socket connection
/// (never traversing outbound proxies), bounded redirects, neutral `"node"` `User-Agent`,
/// strict HTTP `200`, strict `Content-Type` allowlist (no sniff fallback), and structural validation.
pub async fn fetch_remote_media_ssrf_safe(
    raw_url: &str,
    allow_insecure_test_downloads: bool,
    timeout: Duration,
    env: &EnvSnapshot,
) -> Result<(Vec<u8>, Option<String>), GatewayFault> {
    let deadline = Instant::now() + timeout.min(Duration::from_secs(30));
    let budget = AtomicUsize::new(MAX_MEDIA_BYTES);
    fetch_remote_media_with_budget(
        raw_url,
        allow_insecure_test_downloads,
        deadline,
        &budget,
        env,
    )
    .await
}

/// Fetches remote image bytes under a shared batch `deadline` and atomic `remaining_bytes` budget.
pub(crate) async fn fetch_remote_media_with_budget(
    raw_url: &str,
    allow_insecure_test_downloads: bool,
    deadline: Instant,
    remaining_bytes: &AtomicUsize,
    env: &EnvSnapshot,
) -> Result<(Vec<u8>, Option<String>), GatewayFault> {
    let mut current_raw = raw_url.to_string();
    let mut was_https = false;

    for hop in 0..=MAX_REDIRECTS {
        if current_raw.is_empty()
            || current_raw.len() > 8192
            || current_raw
                .bytes()
                .any(|b| b <= 0x20 || b == 0x7f || b == b'\\')
        {
            return Err(GatewayFault::bad_request("INVALID_MEDIA_URL"));
        }
        let u =
            Url::parse(&current_raw).map_err(|_| GatewayFault::bad_request("INVALID_MEDIA_URL"))?;
        if !matches!(u.scheme(), "http" | "https")
            || !u.username().is_empty()
            || u.password().is_some()
            || u.fragment().is_some()
        {
            return Err(GatewayFault::bad_request("INVALID_MEDIA_URL"));
        }
        if was_https && u.scheme() != "https" {
            return Err(GatewayFault::bad_request("MEDIA_URL_BLOCKED"));
        }
        if u.scheme() == "https" {
            was_https = true;
        }
        let host = u
            .host_str()
            .ok_or_else(|| GatewayFault::bad_request("INVALID_MEDIA_URL"))?;
        let port = u.port_or_known_default().unwrap_or(443);

        let remaining_download_budget = |dl: Instant| -> Result<Duration, GatewayFault> {
            dl.checked_duration_since(Instant::now())
                .filter(|d| !d.is_zero())
                .ok_or_else(|| GatewayFault::new("IMAGE_DOWNLOAD_TIMEOUT", 504))
        };

        let pinned_addr = if allow_insecure_test_downloads {
            let dns_rem = remaining_download_budget(deadline)?;
            let mut addrs = tokio::time::timeout(
                dns_rem,
                tokio::net::lookup_host((host.trim_matches(['[', ']']), port)),
            )
            .await
            .map_err(|_| GatewayFault::new("IMAGE_DOWNLOAD_TIMEOUT", 504))?
            .map_err(|_| GatewayFault::new("MEDIA_FETCH_FAILED", 502))?;
            addrs
                .next()
                .ok_or_else(|| GatewayFault::new("MEDIA_FETCH_FAILED", 502))?
        } else {
            if u.port().is_some() || is_disallowed_remote_hostname(host) {
                return Err(GatewayFault::bad_request("MEDIA_URL_BLOCKED"));
            }
            let dns_rem = remaining_download_budget(deadline)?;
            let addrs: Vec<_> =
                tokio::time::timeout(dns_rem, tokio::net::lookup_host((host, port)))
                    .await
                    .map_err(|_| GatewayFault::new("IMAGE_DOWNLOAD_TIMEOUT", 504))?
                    .map_err(|_| GatewayFault::new("MEDIA_FETCH_FAILED", 502))?
                    .take(MAX_DNS_ANSWERS + 1)
                    .collect();
            let Some(&first_addr) = addrs.first() else {
                return Err(GatewayFault::bad_request("MEDIA_URL_BLOCKED"));
            };
            if addrs.len() > MAX_DNS_ANSWERS {
                return Err(GatewayFault::bad_request("MEDIA_URL_BLOCKED"));
            }
            for addr in &addrs {
                if !is_public_ip(addr.ip()) {
                    return Err(GatewayFault::bad_request("MEDIA_URL_BLOCKED"));
                }
            }
            first_addr
        };

        let rem = remaining_download_budget(deadline)?;
        let mut headers = HeaderMap::new();
        headers.insert(
            http::header::ACCEPT,
            HeaderValue::from_static("image/png, image/jpeg, image/webp, image/gif"),
        );
        headers.insert(
            http::header::ACCEPT_ENCODING,
            HeaderValue::from_static("identity"),
        );
        // Third-party remote image fetches remain isolated on the neutral `"node"` UA.
        headers.insert(http::header::USER_AGENT, neutral_user_agent_header());

        if remaining_bytes.load(Ordering::Acquire) == 0 {
            return Err(GatewayFault::new("IMAGES_TOO_LARGE", 413));
        }
        let mut redirect_loc: Option<String> = None;
        let resp = send_http1_request_checked_with_budget(
            &u,
            Method::GET,
            headers,
            Bytes::new(),
            rem,
            MAX_MEDIA_BYTES,
            remaining_bytes,
            env,
            Some(pinned_addr),
            |status, hdrs| {
                if matches!(status.as_u16(), 301 | 302 | 303 | 307 | 308) {
                    redirect_loc = hdrs
                        .get(http::header::LOCATION)
                        .and_then(|v| v.to_str().ok())
                        .map(str::to_string);
                    return Err(GatewayFault::new("IMAGE_REDIRECT_HOP", 302));
                }
                if status != http::StatusCode::OK {
                    return Err(GatewayFault::new("MEDIA_FETCH_FAILED", 502));
                }
                let max_now = MAX_MEDIA_BYTES.min(remaining_bytes.load(Ordering::Acquire));
                if let Some(cl) = hdrs
                    .get(http::header::CONTENT_LENGTH)
                    .and_then(|v| v.to_str().ok())
                    .and_then(|s| s.trim().parse::<usize>().ok())
                    && cl > max_now
                {
                    return Err(GatewayFault::new("IMAGES_TOO_LARGE", 413));
                }
                if let Some(ce) = hdrs
                    .get(http::header::CONTENT_ENCODING)
                    .and_then(|v| v.to_str().ok())
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    && !ce.eq_ignore_ascii_case("identity")
                {
                    return Err(GatewayFault::bad_request("UNSUPPORTED_IMAGE_FORMAT"));
                }
                let ct = hdrs
                    .get(http::header::CONTENT_TYPE)
                    .and_then(|v| v.to_str().ok())
                    .map(|s| {
                        s.split(';')
                            .next()
                            .unwrap_or("")
                            .trim()
                            .to_ascii_lowercase()
                    })
                    .filter(|s| !s.is_empty());
                if !ct.as_deref().is_some_and(is_supported_image_mime) {
                    return Err(GatewayFault::bad_request("UNSUPPORTED_IMAGE_FORMAT"));
                }
                Ok(())
            },
        )
        .await;

        let resp = match resp {
            Ok(r) => r,
            Err(e) if e.code == "IMAGE_REDIRECT_HOP" => {
                if hop >= MAX_REDIRECTS {
                    return Err(GatewayFault::new("MEDIA_FETCH_FAILED", 502));
                }
                let Some(loc) = redirect_loc else {
                    return Err(GatewayFault::new("MEDIA_FETCH_FAILED", 502));
                };
                let next_u = u
                    .join(loc.trim())
                    .map_err(|_| GatewayFault::bad_request("INVALID_MEDIA_URL"))?;
                current_raw = next_u.to_string();
                continue;
            }
            Err(e) if e.code == "NATIVE_TURN_TIMEOUT" => {
                return Err(GatewayFault::new("IMAGE_DOWNLOAD_TIMEOUT", 504));
            }
            Err(e) if e.code == "RESPONSE_TOO_LARGE" || e.code == "IMAGES_TOO_LARGE" => {
                return Err(GatewayFault::new("IMAGES_TOO_LARGE", 413));
            }
            Err(e) if e.code == "UNSUPPORTED_IMAGE_FORMAT" => return Err(e),
            Err(_) => return Err(GatewayFault::new("MEDIA_FETCH_FAILED", 502)),
        };

        let resolved = resp
            .headers
            .get(http::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .map(|s| {
                s.split(';')
                    .next()
                    .unwrap_or("")
                    .trim()
                    .to_ascii_lowercase()
            })
            .filter(|m| is_supported_image_mime(m))
            .ok_or_else(|| GatewayFault::bad_request("UNSUPPORTED_IMAGE_FORMAT"))?;
        let (_, _, trimmed_len) = validate_and_trim_image_bytes(&resp.body, &resolved)?;
        let body = if trimmed_len < resp.body.len() {
            resp.body.get(..trimmed_len).unwrap_or_default().to_vec()
        } else {
            resp.body
        };
        return Ok((body, Some(resolved)));
    }
    Err(GatewayFault::new("MEDIA_FETCH_FAILED", 502))
}

//! Strict authenticated Google media downloaders for generated assets:
//! - `lh3.googleusercontent.com/gg-dl/*` (and `/gg/*` for Veo GIFs & thumbnails)
//! - `contribution.usercontent.google.com/download?c=...` (Lyria MP3/MP4 & Veo MP4)
//!
//! Enforces strict origin pinning, zero redirects (`send_http1_request` never follows redirects),
//! strict HTTP `200` + no `Content-Range` on contribution downloads, digit-only `Content-Length`,
//! structural image/container validation, single `401`/`403` token refresh retry, and unconditional
//! `generation_committed = true` on all Phase-2 errors.

use std::sync::Mutex;
use std::time::{Duration, Instant};

use bytes::Bytes;
use http::{HeaderMap, HeaderValue, Method};
use url::Url;

use crate::gateway::accounts::AccountManager;
use crate::gateway::environment::EnvSnapshot;
use crate::gateway::error::GatewayFault;
use crate::gateway::media_turn::{MediaDiagnostics, MediaPhase, format_media_timeout_message};
use crate::gateway::provider::{CandidateAccount, remaining_budget, resolve_access_token};
use crate::openai::media_validate::{
    is_supported_image_mime, validate_image_bytes, validate_media_container,
};
use crate::wire::oauth::OAuthProfile;
use crate::wire::transport::send_http1_request_checked;
use crate::wire::user_agent::outbound_user_agent_header;

fn attach_timeout_diag(
    fault: GatewayFault,
    media_label: &str,
    diag: Option<&MediaDiagnostics>,
) -> GatewayFault {
    if let Some(d) = diag {
        fault
            .with_public_message(format_media_timeout_message(media_label, d))
            .with_media_diagnostics(d.snapshot())
    } else {
        fault
    }
}

fn parse_content_type_mime(headers: &HeaderMap) -> Option<String> {
    headers
        .get(http::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .map(|raw| {
            raw.split(';')
                .next()
                .unwrap_or("")
                .trim()
                .to_ascii_lowercase()
        })
        .filter(|s| !s.is_empty())
}

pub const MAX_CONTRIBUTION_URL_BYTES: usize = 4096;
const MAX_CONTRIBUTION_C_PARAM_BYTES: usize = 3072;

#[derive(Debug, Clone)]
pub struct DownloadedImageAsset {
    pub bytes: Vec<u8>,
    pub mime_type: &'static str,
    pub width: u32,
    pub height: u32,
}

fn is_valid_lh3_path(path: &str, allow_gg_path: bool) -> bool {
    let rest = if let Some(r) = path.strip_prefix("/gg-dl/") {
        r
    } else if allow_gg_path && let Some(r) = path.strip_prefix("/gg/") {
        r
    } else {
        return false;
    };
    let (id, suffix) = match rest.split_once('=') {
        Some((a, b)) => (a, Some(b)),
        None => (rest, None),
    };
    let id_ok = (16..=1024).contains(&id.len())
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-');
    let suffix_ok = match suffix {
        None => true,
        Some(s) => {
            (1..=32).contains(&s.len())
                && s.bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
        }
    };
    id_ok && suffix_ok
}

/// Validates an upstream generated image/GIF/thumbnail URL strictly against
/// `https://lh3.googleusercontent.com/gg-dl/<id>[=<opt>]` (and `/gg/<id>` when `allow_gg_path`).
pub fn validate_generated_image_url_opts(
    raw_url: &str,
    allow_test_loopback: bool,
    allow_gg_path: bool,
) -> Result<Url, GatewayFault> {
    if raw_url.is_empty()
        || raw_url.len() > 2048
        || raw_url
            .bytes()
            .any(|b| b <= 0x20 || b == 0x7f || b.is_ascii_whitespace())
    {
        return Err(
            GatewayFault::new("UNSAFE_GENERATED_IMAGE_URL", 502).with_generation_committed(true)
        );
    }
    let parsed = Url::parse(raw_url).map_err(|_| {
        GatewayFault::new("UNSAFE_GENERATED_IMAGE_URL", 502).with_generation_committed(true)
    })?;
    let host = parsed.host_str().unwrap_or("");
    if allow_test_loopback
        && parsed.scheme() == "http"
        && matches!(host, "127.0.0.1" | "localhost" | "[::1]")
        && parsed.username().is_empty()
        && parsed.password().is_none()
        && parsed.fragment().is_none()
    {
        return Ok(parsed);
    }
    if parsed.scheme() != "https"
        || host != "lh3.googleusercontent.com"
        || parsed.port().is_some()
        || !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.query().is_some()
        || parsed.fragment().is_some()
        || !is_valid_lh3_path(parsed.path(), allow_gg_path)
    {
        return Err(
            GatewayFault::new("UNSAFE_GENERATED_IMAGE_URL", 502).with_generation_committed(true)
        );
    }
    let full_path = if parsed.path().contains('=') {
        parsed.path().to_string()
    } else {
        format!("{}=s0", parsed.path())
    };
    Url::parse(&format!("https://lh3.googleusercontent.com{full_path}")).map_err(|_| {
        GatewayFault::new("UNSAFE_GENERATED_IMAGE_URL", 502).with_generation_committed(true)
    })
}

/// Validates a `contribution.usercontent.google.com/download?c=...` URL strictly.
pub fn validate_contribution_download_url(
    raw_url: &str,
    allow_test_loopback: bool,
) -> Result<Url, GatewayFault> {
    if raw_url.is_empty()
        || raw_url.len() > MAX_CONTRIBUTION_URL_BYTES
        || raw_url
            .bytes()
            .any(|b| b <= 0x20 || b == 0x7f || b.is_ascii_whitespace())
    {
        return Err(
            GatewayFault::new("UNSAFE_MEDIA_DOWNLOAD_URL", 502).with_generation_committed(true)
        );
    }
    let parsed = Url::parse(raw_url).map_err(|_| {
        GatewayFault::new("UNSAFE_MEDIA_DOWNLOAD_URL", 502).with_generation_committed(true)
    })?;
    let host = parsed.host_str().unwrap_or("");
    if allow_test_loopback
        && parsed.scheme() == "http"
        && matches!(host, "127.0.0.1" | "localhost" | "[::1]")
        && parsed.username().is_empty()
        && parsed.password().is_none()
        && parsed.fragment().is_none()
    {
        return Ok(parsed);
    }
    let c_param = parsed
        .query_pairs()
        .find(|(k, _)| k == "c")
        .map(|(_, v)| v.into_owned());
    let c_ok = c_param
        .as_deref()
        .is_some_and(|c| !c.is_empty() && c.len() <= MAX_CONTRIBUTION_C_PARAM_BYTES);
    if parsed.scheme() != "https"
        || host != "contribution.usercontent.google.com"
        || parsed.port().is_some()
        || !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.fragment().is_some()
        || parsed.path() != "/download"
        || !c_ok
    {
        return Err(
            GatewayFault::new("UNSAFE_MEDIA_DOWNLOAD_URL", 502).with_generation_committed(true)
        );
    }
    Ok(parsed)
}

fn check_strict_content_length(
    headers: &HeaderMap,
    max_bytes: usize,
    too_large_code: &str,
    invalid_code: &str,
) -> Result<(), GatewayFault> {
    if let Some(raw) = headers.get(http::header::CONTENT_LENGTH) {
        let s = raw
            .to_str()
            .map_err(|_| GatewayFault::new(invalid_code, 502).with_generation_committed(true))?
            .trim();
        if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
            return Err(GatewayFault::new(invalid_code, 502).with_generation_committed(true));
        }
        let len = s
            .parse::<usize>()
            .map_err(|_| GatewayFault::new(too_large_code, 502).with_generation_committed(true))?;
        if len > max_bytes {
            return Err(GatewayFault::new(too_large_code, 502).with_generation_committed(true));
        }
    }
    Ok(())
}

fn sniff_generated_image_mime(bytes: &[u8]) -> Option<&'static str> {
    if bytes.starts_with(b"\x89PNG\r\n\x1a\n") {
        Some("image/png")
    } else if bytes.starts_with(&[0xff, 0xd8, 0xff]) {
        Some("image/jpeg")
    } else if bytes.starts_with(b"GIF87a") || bytes.starts_with(b"GIF89a") {
        Some("image/gif")
    } else if bytes.starts_with(b"RIFF") && bytes.get(8..12) == Some(b"WEBP".as_slice()) {
        Some("image/webp")
    } else {
        None
    }
}

/// Downloads and structurally validates an `lh3.googleusercontent.com` image/GIF/cover/thumbnail.
/// Retries once on `401 || 403` with a forced OAuth refresh; every failure is marked `generation_committed = true`.
#[expect(
    clippy::too_many_arguments,
    reason = "committed authenticated lh3 image download"
)]
pub(crate) async fn download_lh3_image_committed(
    accounts_mu: &Mutex<AccountManager>,
    profile: Option<&OAuthProfile>,
    candidate: &CandidateAccount,
    token_endpoint: &str,
    dl_url: &Url,
    max_bytes: usize,
    per_download_cap: Duration,
    deadline: Instant,
    require_mime: Option<&str>,
    media_label: &str,
    diag: Option<&mut MediaDiagnostics>,
    env: &EnvSnapshot,
) -> Result<DownloadedImageAsset, GatewayFault> {
    let mut diag = diag;
    let mut img_resp = None;
    for force_refresh in [false, true] {
        if let Some(d) = diag.as_deref_mut() {
            d.set_phase(if force_refresh {
                MediaPhase::DownloadAuthRefresh
            } else {
                MediaPhase::Download
            });
        }
        let rem = remaining_budget(deadline).map_err(|_| {
            attach_timeout_diag(
                GatewayFault::new("GENERATED_IMAGE_DOWNLOAD_TIMEOUT", 504)
                    .with_generation_committed(true),
                media_label,
                diag.as_deref(),
            )
        })?;
        let token = resolve_access_token(
            accounts_mu,
            profile,
            candidate,
            token_endpoint,
            force_refresh,
            rem,
            env,
        )
        .await
        .map_err(|e| {
            if e.code == "NATIVE_TURN_TIMEOUT" {
                attach_timeout_diag(
                    GatewayFault::new("GENERATED_IMAGE_DOWNLOAD_TIMEOUT", 504)
                        .with_generation_committed(true),
                    media_label,
                    diag.as_deref(),
                )
            } else {
                GatewayFault::new("GENERATED_IMAGE_DOWNLOAD_FAILED", 502)
                    .with_generation_committed(true)
            }
        })?;
        if force_refresh && let Some(d) = diag.as_deref_mut() {
            d.set_phase(MediaPhase::Download);
        }
        let mut headers = HeaderMap::new();
        headers.insert(
            http::header::AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {token}")).map_err(|_| {
                GatewayFault::new("GENERATED_IMAGE_DOWNLOAD_FAILED", 502)
                    .with_generation_committed(true)
            })?,
        );
        headers.insert(http::header::USER_AGENT, outbound_user_agent_header(env));
        headers.insert(
            http::header::ACCEPT,
            HeaderValue::from_static("image/png, image/jpeg, image/webp, image/gif"),
        );
        let dl_budget = remaining_budget(deadline)
            .map_err(|_| {
                attach_timeout_diag(
                    GatewayFault::new("GENERATED_IMAGE_DOWNLOAD_TIMEOUT", 504)
                        .with_generation_committed(true),
                    media_label,
                    diag.as_deref(),
                )
            })?
            .min(per_download_cap);
        let resp_res = send_http1_request_checked(
            dl_url,
            Method::GET,
            headers,
            Bytes::new(),
            dl_budget,
            max_bytes,
            env,
            None,
            |status, hdrs| {
                if matches!(status.as_u16(), 401 | 403) && !force_refresh {
                    return Err(GatewayFault::new("INTERNAL_AUTH_RETRY", 401));
                }
                if status.as_u16() != 200 {
                    return Err(GatewayFault::new("GENERATED_IMAGE_DOWNLOAD_FAILED", 502)
                        .with_generation_committed(true));
                }
                check_strict_content_length(
                    hdrs,
                    max_bytes,
                    "GENERATED_IMAGE_TOO_LARGE",
                    "GENERATED_IMAGE_DOWNLOAD_FAILED",
                )?;
                if let Some(mime) = parse_content_type_mime(hdrs)
                    && (!is_supported_image_mime(&mime)
                        || require_mime.is_some_and(|want| mime != want))
                {
                    return Err(GatewayFault::new("UNSUPPORTED_IMAGE_FORMAT", 502)
                        .with_generation_committed(true));
                }
                Ok(())
            },
        )
        .await;
        match resp_res {
            Ok(resp) => {
                img_resp = Some(resp);
                break;
            }
            Err(e) if e.code == "INTERNAL_AUTH_RETRY" && !force_refresh => {
                accounts_mu.lock()?.evict_access_token(&candidate.id);
            }
            Err(e) => {
                return Err(if e.code == "RESPONSE_TOO_LARGE" {
                    GatewayFault::new("GENERATED_IMAGE_TOO_LARGE", 502)
                        .with_generation_committed(true)
                } else if e.code == "NATIVE_TURN_TIMEOUT" {
                    attach_timeout_diag(
                        GatewayFault::new("GENERATED_IMAGE_DOWNLOAD_TIMEOUT", 504)
                            .with_generation_committed(true),
                        media_label,
                        diag.as_deref(),
                    )
                } else if matches!(
                    e.code.as_str(),
                    "UNSUPPORTED_IMAGE_FORMAT" | "GENERATED_IMAGE_TOO_LARGE"
                ) {
                    e.with_generation_committed(true)
                } else {
                    GatewayFault::new("GENERATED_IMAGE_DOWNLOAD_FAILED", 502)
                        .with_generation_committed(true)
                });
            }
        }
    }
    let img_resp = img_resp.ok_or_else(|| {
        GatewayFault::new("GENERATED_IMAGE_DOWNLOAD_FAILED", 502).with_generation_committed(true)
    })?;
    if img_resp.body.is_empty() {
        return Err(GatewayFault::new("GENERATED_IMAGE_DOWNLOAD_FAILED", 502)
            .with_generation_committed(true));
    }
    let Some(detected_mime) = sniff_generated_image_mime(&img_resp.body) else {
        return Err(
            GatewayFault::new("UNSUPPORTED_IMAGE_FORMAT", 502).with_generation_committed(true)
        );
    };
    if let Some(header_mime) = parse_content_type_mime(&img_resp.headers)
        && header_mime != detected_mime
    {
        return Err(
            GatewayFault::new("UNSUPPORTED_IMAGE_FORMAT", 502).with_generation_committed(true)
        );
    }
    if let Some(want) = require_mime
        && detected_mime != want
    {
        return Err(
            GatewayFault::new("UNSUPPORTED_IMAGE_FORMAT", 502).with_generation_committed(true)
        );
    }
    let (width, height) = validate_image_bytes(&img_resp.body, detected_mime)
        .map_err(|e| GatewayFault::new(e.code, 502).with_generation_committed(true))?;
    Ok(DownloadedImageAsset {
        bytes: img_resp.body,
        mime_type: detected_mime,
        width,
        height,
    })
}

/// Downloads and container-validates a Lyria/Veo asset from `contribution.usercontent.google.com/download`.
/// Strictly requires HTTP `200`, zero `Content-Range`, digit-only `Content-Length`, allowed `Content-Type`,
/// and structural container validation; every error carries `generation_committed = true`.
#[expect(
    clippy::too_many_arguments,
    reason = "committed contribution media download"
)]
pub(crate) async fn download_contribution_media_committed(
    accounts_mu: &Mutex<AccountManager>,
    profile: Option<&OAuthProfile>,
    candidate: &CandidateAccount,
    token_endpoint: &str,
    dl_url: &Url,
    expected_mime: &str,
    max_bytes: usize,
    per_download_cap: Duration,
    deadline: Instant,
    media_label: &str,
    diag: Option<&mut MediaDiagnostics>,
    env: &EnvSnapshot,
) -> Result<Vec<u8>, GatewayFault> {
    let mut diag = diag;
    let mut media_resp = None;
    for force_refresh in [false, true] {
        if let Some(d) = diag.as_deref_mut() {
            d.set_phase(if force_refresh {
                MediaPhase::DownloadAuthRefresh
            } else {
                MediaPhase::Download
            });
        }
        let rem = remaining_budget(deadline).map_err(|_| {
            attach_timeout_diag(
                GatewayFault::new("MEDIA_DOWNLOAD_TIMEOUT", 504).with_generation_committed(true),
                media_label,
                diag.as_deref(),
            )
        })?;
        let token = resolve_access_token(
            accounts_mu,
            profile,
            candidate,
            token_endpoint,
            force_refresh,
            rem,
            env,
        )
        .await
        .map_err(|e| {
            if e.code == "NATIVE_TURN_TIMEOUT" {
                attach_timeout_diag(
                    GatewayFault::new("MEDIA_DOWNLOAD_TIMEOUT", 504)
                        .with_generation_committed(true),
                    media_label,
                    diag.as_deref(),
                )
            } else {
                GatewayFault::new("MEDIA_DOWNLOAD_FAILED", 502).with_generation_committed(true)
            }
        })?;
        if force_refresh && let Some(d) = diag.as_deref_mut() {
            d.set_phase(MediaPhase::Download);
        }
        let mut headers = HeaderMap::new();
        headers.insert(
            http::header::AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {token}")).map_err(|_| {
                GatewayFault::new("MEDIA_DOWNLOAD_FAILED", 502).with_generation_committed(true)
            })?,
        );
        headers.insert(http::header::USER_AGENT, outbound_user_agent_header(env));
        if let Ok(acc) = HeaderValue::from_str(expected_mime) {
            headers.insert(http::header::ACCEPT, acc);
        }
        let dl_budget = remaining_budget(deadline)
            .map_err(|_| {
                attach_timeout_diag(
                    GatewayFault::new("MEDIA_DOWNLOAD_TIMEOUT", 504)
                        .with_generation_committed(true),
                    media_label,
                    diag.as_deref(),
                )
            })?
            .min(per_download_cap);
        let resp_res = send_http1_request_checked(
            dl_url,
            Method::GET,
            headers,
            Bytes::new(),
            dl_budget,
            max_bytes,
            env,
            None,
            |status, hdrs| {
                if matches!(status.as_u16(), 401 | 403) && !force_refresh {
                    return Err(GatewayFault::new("INTERNAL_AUTH_RETRY", 401));
                }
                if status.as_u16() != 200 || hdrs.contains_key(http::header::CONTENT_RANGE) {
                    return Err(GatewayFault::new("MEDIA_DOWNLOAD_FAILED", 502)
                        .with_generation_committed(true));
                }
                check_strict_content_length(
                    hdrs,
                    max_bytes,
                    "GENERATED_MEDIA_TOO_LARGE",
                    "MEDIA_DOWNLOAD_FAILED",
                )?;
                if let Some(mime) = parse_content_type_mime(hdrs)
                    && mime != expected_mime
                    && mime != "application/octet-stream"
                {
                    return Err(GatewayFault::new("UNSUPPORTED_MEDIA_FORMAT", 502)
                        .with_generation_committed(true));
                }
                Ok(())
            },
        )
        .await;
        match resp_res {
            Ok(resp) => {
                media_resp = Some(resp);
                break;
            }
            Err(e) if e.code == "INTERNAL_AUTH_RETRY" && !force_refresh => {
                accounts_mu.lock()?.evict_access_token(&candidate.id);
            }
            Err(e) => {
                return Err(if e.code == "RESPONSE_TOO_LARGE" {
                    GatewayFault::new("GENERATED_MEDIA_TOO_LARGE", 502)
                        .with_generation_committed(true)
                } else if e.code == "NATIVE_TURN_TIMEOUT" {
                    attach_timeout_diag(
                        GatewayFault::new("MEDIA_DOWNLOAD_TIMEOUT", 504)
                            .with_generation_committed(true),
                        media_label,
                        diag.as_deref(),
                    )
                } else if matches!(
                    e.code.as_str(),
                    "UNSUPPORTED_MEDIA_FORMAT" | "GENERATED_MEDIA_TOO_LARGE"
                ) {
                    e.with_generation_committed(true)
                } else {
                    GatewayFault::new("MEDIA_DOWNLOAD_FAILED", 502).with_generation_committed(true)
                });
            }
        }
    }
    let media_resp = media_resp.ok_or_else(|| {
        GatewayFault::new("MEDIA_DOWNLOAD_FAILED", 502).with_generation_committed(true)
    })?;
    if media_resp.body.is_empty() {
        return Err(GatewayFault::new("MEDIA_DOWNLOAD_FAILED", 502).with_generation_committed(true));
    }
    validate_media_container(&media_resp.body, expected_mime).map_err(|_| {
        GatewayFault::new("INVALID_MEDIA_BYTES", 502).with_generation_committed(true)
    })?;
    Ok(media_resp.body)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn allowlists_lh3_gg_and_contribution_urls_strictly() {
        assert!(
            validate_generated_image_url_opts(
                "https://lh3.googleusercontent.com/gg/AbCdEfGh1234567890",
                false,
                false
            )
            .is_err()
        );
        let gg_ok = validate_generated_image_url_opts(
            "https://lh3.googleusercontent.com/gg/AbCdEfGh1234567890",
            false,
            true,
        )
        .unwrap();
        assert_eq!(
            gg_ok.as_str(),
            "https://lh3.googleusercontent.com/gg/AbCdEfGh1234567890=s0"
        );

        assert!(
            validate_contribution_download_url(
                "https://contribution.usercontent.google.com/download?c=abc123",
                false
            )
            .is_ok()
        );
        assert!(
            validate_contribution_download_url(
                "https://contribution.usercontent.google.com/download",
                false
            )
            .is_err()
        );
        assert!(
            validate_contribution_download_url("https://evil.example/download?c=abc123", false)
                .is_err()
        );
    }
}

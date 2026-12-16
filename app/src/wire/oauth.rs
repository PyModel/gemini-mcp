//! Google OAuth 2.0 PKCE S256 helpers, authorization URL builder, code exchange,
//! and refresh-token exchange.

use std::fmt;
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use url::Url;

use crate::gateway::environment::EnvSnapshot;
use crate::gateway::error::GatewayFault;
use crate::gateway::state::random_base64url;
use crate::wire::transport::send_http1_request;

pub const GOOGLE_AUTH_ENDPOINT: &str = "https://accounts.google.com/o/oauth2/auth";
pub const GOOGLE_TOKEN_ENDPOINT: &str = "https://www.googleapis.com/oauth2/v4/token";
pub const FLEXIBLE_API_SCOPE: &str = "https://www.googleapis.com/auth/flexible-api";
const MAX_TOKEN_RESPONSE_BYTES: usize = 64 * 1024;

/// Default OAuth scopes requested during token refresh when no custom scope list is supplied.
pub const DEFAULT_OAUTH_SCOPES: &[&str] = &[
    "openid",
    "https://www.googleapis.com/auth/userinfo.email",
    "https://www.googleapis.com/auth/userinfo.profile",
    "https://www.googleapis.com/auth/assistant",
    "https://www.googleapis.com/auth/client_channel",
    "https://www.googleapis.com/auth/gemini",
    "https://www.googleapis.com/auth/calendar",
    "https://www.googleapis.com/auth/drive",
    "https://www.googleapis.com/auth/photos.image.readonly",
    "https://www.googleapis.com/auth/photospicker.mediaitems.readonly",
    "https://www.googleapis.com/auth/oauth_integrations",
    "https://www.googleapis.com/auth/experimentsandconfigs",
    "https://www.googleapis.com/auth/cclog",
    "https://www.googleapis.com/auth/supportcontent",
    "https://www.googleapis.com/auth/mobile_user_preferences",
    "https://www.googleapis.com/auth/notifications",
    "https://www.googleapis.com/auth/cloud-platform",
    "https://www.googleapis.com/auth/aicode",
];

/// Returns the default OAuth scope list as owned strings.
#[must_use]
pub fn default_oauth_scopes() -> Vec<String> {
    DEFAULT_OAUTH_SCOPES
        .iter()
        .map(|s| (*s).to_string())
        .collect()
}

/// Loads an optional runtime OAuth client profile from `GATEWAY_OAUTH_CLIENT_ID`,
/// `GATEWAY_OAUTH_CLIENT_SECRET`, and optional `GATEWAY_OAUTH_SCOPES`.
pub fn parse_oauth_profile_from_env(
    env: &EnvSnapshot,
) -> Result<Option<OAuthProfile>, GatewayFault> {
    let client_id = env
        .get("GATEWAY_OAUTH_CLIENT_ID")
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    let client_secret = env
        .get("GATEWAY_OAUTH_CLIENT_SECRET")
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    let scopes_raw = env
        .get("GATEWAY_OAUTH_SCOPES")
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());

    if client_id.is_none() && client_secret.is_none() && scopes_raw.is_none() {
        return Ok(None);
    }
    let (Some(client_id), Some(client_secret)) = (client_id, client_secret) else {
        return Err(GatewayFault::bad_request("INVALID_OAUTH_PROFILE"));
    };
    if !is_valid_google_client_id(&client_id) || !is_valid_client_secret(&client_secret) {
        return Err(GatewayFault::bad_request("INVALID_OAUTH_PROFILE"));
    }
    let scopes = match scopes_raw {
        Some(raw) => {
            let parsed: Vec<String> = raw
                .split(|c: char| c.is_ascii_whitespace() || c == ',')
                .filter(|s| !s.is_empty())
                .map(str::to_string)
                .collect();
            if parsed.is_empty() || !parsed.iter().all(|s| is_valid_oauth_scope(s)) {
                return Err(GatewayFault::bad_request("INVALID_OAUTH_PROFILE"));
            }
            parsed
        }
        None => default_oauth_scopes(),
    };
    Ok(Some(OAuthProfile {
        context: 2,
        enable_fst: true,
        client_id,
        client_secret,
        scopes,
    }))
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OAuthProfile {
    pub context: u32,
    pub enable_fst: bool,
    pub client_id: String,
    pub client_secret: String,
    pub scopes: Vec<String>,
}

impl fmt::Debug for OAuthProfile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OAuthProfile")
            .field("context", &self.context)
            .field("enable_fst", &self.enable_fst)
            .field("client_id", &self.client_id)
            .field("client_secret", &"[redacted]")
            .field("scopes", &self.scopes)
            .finish()
    }
}

#[derive(Clone)]
pub struct PkcePair {
    pub verifier: String,
    pub challenge: String,
}

impl fmt::Debug for PkcePair {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PkcePair")
            .field("verifier", &"[redacted]")
            .field("challenge", &self.challenge)
            .finish()
    }
}

#[derive(Clone)]
pub struct TokenExchangeResult {
    pub access_token: String,
    pub refresh_token: Option<String>,
    pub expires_in_secs: u64,
}

impl fmt::Debug for TokenExchangeResult {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TokenExchangeResult")
            .field("access_token", &"[redacted]")
            .field(
                "refresh_token",
                &self.refresh_token.as_ref().map(|_| "[redacted]"),
            )
            .field("expires_in_secs", &self.expires_in_secs)
            .finish()
    }
}

/// Generates an RFC 7636 PKCE S256 verifier/challenge pair.
#[must_use]
pub fn generate_pkce() -> PkcePair {
    let verifier = random_base64url(32);
    let challenge = pkce_s256_challenge(&verifier);
    PkcePair {
        verifier,
        challenge,
    }
}

/// Computes `BASE64URL-ENCODE(SHA256(ASCII(verifier)))` without padding.
#[must_use]
pub fn pkce_s256_challenge(verifier: &str) -> String {
    let digest = Sha256::digest(verifier.as_bytes());
    URL_SAFE_NO_PAD.encode(digest)
}

/// Builds a Google OAuth 2.0 PKCE S256 authorization URL.
pub fn build_google_auth_url(
    profile: &OAuthProfile,
    redirect_uri: &str,
    state: &str,
    code_challenge: &str,
) -> Result<String, GatewayFault> {
    let mut url =
        Url::parse(GOOGLE_AUTH_ENDPOINT).map_err(|_| GatewayFault::new("INTERNAL_ERROR", 500))?;
    url.query_pairs_mut()
        .append_pair("client_id", &profile.client_id)
        .append_pair("redirect_uri", redirect_uri)
        .append_pair("response_type", "code")
        .append_pair("scope", FLEXIBLE_API_SCOPE)
        .append_pair("access_type", "offline")
        .append_pair("state", state)
        .append_pair("code_challenge", code_challenge)
        .append_pair("code_challenge_method", "S256")
        .append_pair("prompt", "consent");
    Ok(url.into())
}

/// Exchanges a Google OAuth authorization code + PKCE verifier at `token_endpoint`.
pub async fn exchange_auth_code(
    profile: &OAuthProfile,
    code: &str,
    redirect_uri: &str,
    code_verifier: &str,
    token_endpoint: &str,
    timeout: Duration,
    env: &EnvSnapshot,
) -> Result<TokenExchangeResult, GatewayFault> {
    let body = form_encode(&[
        ("grant_type", "authorization_code"),
        ("client_id", &profile.client_id),
        ("client_secret", &profile.client_secret),
        ("code", code),
        ("redirect_uri", redirect_uri),
        ("code_verifier", code_verifier),
    ]);
    post_token_form(token_endpoint, body, timeout, env).await
}

/// Refreshes a Google OAuth access token using a stored refresh token and `profile.scopes`.
pub async fn refresh_access_token(
    profile: &OAuthProfile,
    refresh_token: &str,
    token_endpoint: &str,
    timeout: Duration,
    env: &EnvSnapshot,
) -> Result<TokenExchangeResult, GatewayFault> {
    let scope = profile.scopes.join(" ");
    let mut pairs = vec![
        ("grant_type", "refresh_token"),
        ("client_id", profile.client_id.as_str()),
        ("client_secret", profile.client_secret.as_str()),
        ("refresh_token", refresh_token),
    ];
    if !scope.is_empty() {
        pairs.push(("scope", scope.as_str()));
    }
    let body = form_encode(&pairs);
    post_token_form(token_endpoint, body, timeout, env).await
}

async fn post_token_form(
    token_endpoint: &str,
    body: String,
    timeout: Duration,
    env: &EnvSnapshot,
) -> Result<TokenExchangeResult, GatewayFault> {
    let url =
        Url::parse(token_endpoint).map_err(|_| GatewayFault::new("OAUTH_REFRESH_FAILED", 502))?;
    let mut headers = http::HeaderMap::new();
    headers.insert(
        http::header::CONTENT_TYPE,
        http::HeaderValue::from_static("application/x-www-form-urlencoded"),
    );
    headers.insert(
        http::header::ACCEPT,
        http::HeaderValue::from_static("application/json"),
    );
    let resp = send_http1_request(
        &url,
        http::Method::POST,
        headers,
        bytes::Bytes::from(body),
        timeout,
        MAX_TOKEN_RESPONSE_BYTES,
        env,
    )
    .await
    .map_err(|err| {
        if err.code == "NATIVE_TURN_TIMEOUT" {
            err
        } else {
            GatewayFault::new("OAUTH_REFRESH_FAILED", 502)
        }
    })?;
    if !resp.status.is_success() {
        if let Ok(parsed_err) = serde_json::from_slice::<Value>(&resp.body)
            && let Some(oauth_err) = parsed_err.get("error").and_then(Value::as_str)
            && matches!(
                oauth_err,
                "invalid_grant"
                    | "invalid_client"
                    | "unauthorized_client"
                    | "access_denied"
                    | "invalid_scope"
            )
        {
            return Err(GatewayFault::new("OAUTH_TOKEN_REVOKED", 401));
        }
        return Err(GatewayFault::new("OAUTH_REFRESH_FAILED", 502));
    }
    let parsed: Value = serde_json::from_slice(&resp.body)
        .map_err(|_| GatewayFault::new("OAUTH_REFRESH_FAILED", 502))?;
    let access_token = parsed
        .get("access_token")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| GatewayFault::new("OAUTH_REFRESH_FAILED", 502))?
        .to_string();
    let refresh_token = parsed
        .get("refresh_token")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let expires_in_secs = parsed
        .get("expires_in")
        .and_then(Value::as_u64)
        .unwrap_or(3600)
        .clamp(1, 31_536_000);
    Ok(TokenExchangeResult {
        access_token,
        refresh_token,
        expires_in_secs,
    })
}

fn form_encode(pairs: &[(&str, &str)]) -> String {
    let mut ser = url::form_urlencoded::Serializer::new(String::new());
    for &(k, v) in pairs {
        ser.append_pair(k, v);
    }
    ser.finish()
}

/// Validates an OAuth client profile JSON payload.
pub fn validate_oauth_profile(input: &Value) -> Option<OAuthProfile> {
    let candidates: Vec<&Value> = match input.as_array() {
        Some(arr) => arr.iter().collect(),
        None => vec![input],
    };
    for v in candidates {
        let Some(o) = v.as_object() else { continue };
        if o.get("context").and_then(Value::as_u64) != Some(2)
            || o.get("enableFst").and_then(Value::as_bool) != Some(true)
        {
            continue;
        }
        let Some(client_id) = o.get("clientId").and_then(Value::as_str) else {
            continue;
        };
        let Some(client_secret) = o.get("clientSecret").and_then(Value::as_str) else {
            continue;
        };
        let Some(scopes_arr) = o.get("scopes").and_then(Value::as_array) else {
            continue;
        };
        if !is_valid_google_client_id(client_id)
            || !is_valid_client_secret(client_secret)
            || scopes_arr.is_empty()
        {
            continue;
        }
        let mut scopes = Vec::with_capacity(scopes_arr.len());
        let mut scopes_ok = true;
        for s in scopes_arr {
            let Some(scope) = s.as_str() else {
                scopes_ok = false;
                break;
            };
            if !is_valid_oauth_scope(scope) {
                scopes_ok = false;
                break;
            }
            scopes.push(scope.to_string());
        }
        if !scopes_ok {
            continue;
        }
        return Some(OAuthProfile {
            context: 2,
            enable_fst: true,
            client_id: client_id.to_string(),
            client_secret: client_secret.to_string(),
            scopes,
        });
    }
    None
}

fn is_valid_google_client_id(id: &str) -> bool {
    if id.len() > 256 {
        return false;
    }
    let Some(prefix) = id.strip_suffix(".apps.googleusercontent.com") else {
        return false;
    };
    let Some((digits, alnum)) = prefix.split_once('-') else {
        return false;
    };
    !digits.is_empty()
        && digits.bytes().all(|b| b.is_ascii_digit())
        && !alnum.is_empty()
        && alnum
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
}

fn is_valid_client_secret(secret: &str) -> bool {
    !secret.is_empty() && secret.len() <= 256 && !secret.bytes().any(|b| b <= 0x20 || b == 0x7f)
}

fn is_valid_oauth_scope(scope: &str) -> bool {
    matches!(scope, "openid" | "email" | "profile")
        || (scope.starts_with("https://www.googleapis.com/auth/")
            && scope.len() > "https://www.googleapis.com/auth/".len()
            && !scope.chars().any(char::is_whitespace))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pkce_s256_matches_rfc7636_test_vector() {
        assert_eq!(
            pkce_s256_challenge("dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk"),
            "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM"
        );
    }

    #[test]
    fn parse_oauth_profile_from_env_validates_and_defaults_scopes() {
        let empty = EnvSnapshot::default();
        assert!(parse_oauth_profile_from_env(&empty).unwrap().is_none());

        let valid = EnvSnapshot::from_pairs([
            (
                "GATEWAY_OAUTH_CLIENT_ID",
                "123456-mockclient.apps.googleusercontent.com",
            ),
            ("GATEWAY_OAUTH_CLIENT_SECRET", "mock-client-secret"),
        ]);
        let prof = parse_oauth_profile_from_env(&valid).unwrap().unwrap();
        assert_eq!(prof.context, 2);
        assert!(prof.enable_fst);
        assert_eq!(
            prof.client_id,
            "123456-mockclient.apps.googleusercontent.com"
        );
        assert_eq!(prof.client_secret, "mock-client-secret");
        assert_eq!(prof.scopes, default_oauth_scopes());

        let custom = EnvSnapshot::from_pairs([
            (
                "GATEWAY_OAUTH_CLIENT_ID",
                "123456-mockclient.apps.googleusercontent.com",
            ),
            ("GATEWAY_OAUTH_CLIENT_SECRET", "mock-client-secret"),
            (
                "GATEWAY_OAUTH_SCOPES",
                "openid, https://www.googleapis.com/auth/gemini",
            ),
        ]);
        let prof_custom = parse_oauth_profile_from_env(&custom).unwrap().unwrap();
        assert_eq!(
            prof_custom.scopes,
            vec![
                "openid".to_string(),
                "https://www.googleapis.com/auth/gemini".to_string()
            ]
        );

        for invalid in [
            EnvSnapshot::from_pairs([(
                "GATEWAY_OAUTH_CLIENT_ID",
                "123456-mockclient.apps.googleusercontent.com",
            )]),
            EnvSnapshot::from_pairs([("GATEWAY_OAUTH_CLIENT_SECRET", "mock-client-secret")]),
            EnvSnapshot::from_pairs([("GATEWAY_OAUTH_SCOPES", "openid")]),
            EnvSnapshot::from_pairs([
                ("GATEWAY_OAUTH_CLIENT_ID", "not-google.example.com"),
                ("GATEWAY_OAUTH_CLIENT_SECRET", "mock-client-secret"),
            ]),
            EnvSnapshot::from_pairs([
                (
                    "GATEWAY_OAUTH_CLIENT_ID",
                    "123456-mockclient.apps.googleusercontent.com",
                ),
                ("GATEWAY_OAUTH_CLIENT_SECRET", "bad secret with space"),
            ]),
            EnvSnapshot::from_pairs([
                (
                    "GATEWAY_OAUTH_CLIENT_ID",
                    "123456-mockclient.apps.googleusercontent.com",
                ),
                ("GATEWAY_OAUTH_CLIENT_SECRET", "mock-client-secret"),
                ("GATEWAY_OAUTH_SCOPES", "https://evil.example/scope"),
            ]),
        ] {
            let err = parse_oauth_profile_from_env(&invalid).unwrap_err();
            assert_eq!(err.code, "INVALID_OAUTH_PROFILE");
        }
    }
}

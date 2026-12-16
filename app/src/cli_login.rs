//! Interactive & remote `gemini-gateway login` CLI subcommand (`A-015`, `A-027`).

use std::io::Write;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use http::{HeaderMap, HeaderValue, Method};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, BufReader};
use url::Url;

use crate::cli::{CliOutcome, MAX_ADMIN_RESPONSE_BYTES, is_loopback_url, write_cli_output};
use crate::gateway::accounts::{AccountManager, start_login_with_loopback};
use crate::gateway::environment::EnvSnapshot;
use crate::gateway::error::GatewayFault;
use crate::gateway::state::{OpenMode, StateStore};
use crate::wire::transport::send_http1_request;

fn write_login_prompt(flow: &Value, instruction: &str) -> Result<(), GatewayFault> {
    let url = flow["authUrl"]
        .as_str()
        .ok_or_else(|| GatewayFault::new("INVALID_RESPONSE", 502))?;
    writeln!(
        std::io::stderr().lock(),
        "Open this URL to sign in with Google:\n{url}\n{instruction}"
    )
    .map_err(|_| GatewayFault::new("CLI_STDERR_FAILED", 500))
}

pub(crate) async fn run_login_cmd(
    args: &[String],
    env: &EnvSnapshot,
    dir: std::path::PathBuf,
    admin_pw: Option<&str>,
) -> Result<CliOutcome, GatewayFault> {
    let mut label = "CLI Account".to_string();
    let mut remote_url: Option<String> = None;
    let mut accept_terms = true;
    let mut rest = args;
    while let Some((flag, tail)) = rest.split_first() {
        if let Some(val) = flag.strip_prefix("--label=") {
            label = val.to_string();
            rest = tail;
            continue;
        }
        if let Some(val) = flag.strip_prefix("--url=") {
            remote_url = Some(val.to_string());
            rest = tail;
            continue;
        }
        rest = match (flag.as_str(), tail) {
            ("--label", [value, tail @ ..]) => {
                label.clone_from(value);
                tail
            }
            ("--url", [value, tail @ ..]) => {
                remote_url = Some(value.clone());
                tail
            }
            ("--accept-terms", _) => {
                accept_terms = true;
                tail
            }
            ("--no-accept-terms", _) => {
                accept_terms = false;
                tail
            }
            _ => return Err(GatewayFault::bad_request("UNSUPPORTED_ARGUMENT")),
        };
    }

    if accept_terms {
        let _ = writeln!(
            std::io::stderr().lock(),
            "Note: signing in with --accept-terms enabled (default; pass --no-accept-terms to opt out) records acceptance of native Gemini main-service Terms of Service."
        );
    }

    if let Some(origin_raw) = remote_url {
        return run_remote_login(&origin_raw, &label, accept_terms, admin_pw, env).await;
    }

    let mut store = StateStore::open(&dir, admin_pw, OpenMode::OpenExisting)?;
    store.lock()?;
    store.reload()?;
    store.runtime_oauth_profile = crate::wire::oauth::parse_oauth_profile_from_env(env)?;
    let store_arc = Arc::new(Mutex::new(store));
    let mut accts = AccountManager::default();
    if let Some(h) = env.get("GATEWAY_CALLBACK_HOST").filter(|s| !s.is_empty()) {
        if h == "0.0.0.0" && env.get("GATEWAY_ALLOW_REMOTE").as_deref() != Some("1") {
            return Err(GatewayFault::bad_request(
                "EXPLICIT_REMOTE_CONFIGURATION_REQUIRED",
            ));
        }
        if !matches!(h.as_str(), "127.0.0.1" | "0.0.0.0") {
            return Err(GatewayFault::bad_request("INVALID_CALLBACK_HOST"));
        }
        accts.callback_host = h;
    }
    if let Some(p) = env
        .get("GATEWAY_CALLBACK_PORT")
        .and_then(|s| s.parse::<u16>().ok())
    {
        accts.callback_port = p;
    }
    if let Some(ep) = env
        .get("GATEWAY_OAUTH_TOKEN_ENDPOINT")
        .filter(|s| !s.is_empty())
    {
        accts.token_endpoint = ep;
    }
    let accts_arc = Arc::new(Mutex::new(accts));
    let flow_json = start_login_with_loopback(
        Arc::clone(&store_arc),
        Arc::clone(&accts_arc),
        env.clone(),
        Some(label.as_str()),
        None,
        accept_terms,
        None,
    )
    .await?;
    let flow_id = flow_json
        .get("id")
        .and_then(Value::as_str)
        .ok_or_else(|| GatewayFault::new("INVALID_RESPONSE", 502))?;
    write_login_prompt(
        &flow_json,
        "Waiting for browser redirect on loopback, or paste the callback URL and press Enter:",
    )?;

    let mut reader = BufReader::new(tokio::io::stdin());
    let mut pasted_line = String::new();
    let res = tokio::select! {
        pasted = async {
            match reader.read_line(&mut pasted_line).await {
                // Non-interactive stdin EOF must not abort loopback sign-in (`A-027`).
                Ok(0) => std::future::pending::<Result<String, GatewayFault>>().await,
                Ok(_) if !pasted_line.trim().is_empty() => Ok(pasted_line.clone()),
                _ => Err(GatewayFault::bad_request("INVALID_CALLBACK_URL")),
            }
        } => {
            let line = match pasted {
                Ok(line) => line,
                Err(err) => {
                    store_arc.lock()?.unlock();
                    return Err(err);
                }
            };
            AccountManager::complete_login_flow_remote(
                &store_arc,
                &accts_arc,
                flow_id,
                &line,
                env,
            )
            .await?
        }
        loopback_res = async {
            loop {
                tokio::time::sleep(Duration::from_millis(200)).await;
                let flow = accts_arc.lock()?.get_flow(flow_id)?;
                match flow.get("status").and_then(Value::as_str) {
                    Some("completed") => return Ok(json!({ "ok": true, "flowId": flow_id })),
                    Some("failed" | "expired" | "declined") => {
                        return Err(GatewayFault::new("OAUTH_REFRESH_FAILED", 502));
                    }
                    _ => {}
                }
            }
        } => loopback_res?,
    };
    store_arc.lock()?.unlock();
    write_cli_output(res)?;
    Ok(CliOutcome::ExitOk)
}

async fn run_remote_login(
    origin_raw: &str,
    label: &str,
    accept_terms: bool,
    admin_pw: Option<&str>,
    env: &EnvSnapshot,
) -> Result<CliOutcome, GatewayFault> {
    let base = Url::parse(origin_raw.trim())
        .map_err(|_| GatewayFault::bad_request("INVALID_GATEWAY_URL"))?;
    if !matches!(base.scheme(), "http" | "https")
        || !base.username().is_empty()
        || base.password().is_some()
    {
        return Err(GatewayFault::bad_request("INVALID_GATEWAY_URL"));
    }
    // A-015: refuse sending admin credentials or session cookies over remote cleartext HTTP.
    if base.scheme() == "http" && !is_loopback_url(&base) {
        return Err(GatewayFault::bad_request("TLS_REQUIRED"));
    }
    let origin = base.origin().ascii_serialization();
    let (cookie, csrf) = if let Some(pw) = admin_pw.filter(|s| !s.is_empty()) {
        let login_url = base
            .join("/admin/api/login")
            .map_err(|_| GatewayFault::bad_request("INVALID_GATEWAY_URL"))?;
        let mut h = HeaderMap::new();
        h.insert(
            http::header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
        h.insert(
            http::header::ORIGIN,
            HeaderValue::from_str(&origin)
                .map_err(|_| GatewayFault::bad_request("INVALID_GATEWAY_URL"))?,
        );
        let resp = send_http1_request(
            &login_url,
            Method::POST,
            h,
            Bytes::from(json!({ "password": pw }).to_string()),
            Duration::from_secs(10),
            MAX_ADMIN_RESPONSE_BYTES,
            env,
        )
        .await?;
        if !resp.status.is_success() {
            return Err(GatewayFault::new("ADMIN_LOGIN_REQUIRED", 401));
        }
        let cookie = resp
            .headers
            .get(http::header::SET_COOKIE)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.split(';').next())
            .unwrap_or("")
            .to_string();
        let body: Value = serde_json::from_slice(&resp.body)
            .map_err(|_| GatewayFault::new("INVALID_RESPONSE", 502))?;
        let csrf = body
            .get("csrf")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        (cookie, csrf)
    } else {
        let sess_url = base
            .join("/admin/api/session")
            .map_err(|_| GatewayFault::bad_request("INVALID_GATEWAY_URL"))?;
        let resp = send_http1_request(
            &sess_url,
            Method::GET,
            HeaderMap::new(),
            Bytes::new(),
            Duration::from_secs(10),
            MAX_ADMIN_RESPONSE_BYTES,
            env,
        )
        .await?;
        if !resp.status.is_success() {
            return Err(GatewayFault::new("ADMIN_LOGIN_REQUIRED", 401));
        }
        let cookie = resp
            .headers
            .get(http::header::SET_COOKIE)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.split(';').next())
            .unwrap_or("")
            .to_string();
        let body: Value = serde_json::from_slice(&resp.body)
            .map_err(|_| GatewayFault::new("INVALID_RESPONSE", 502))?;
        let csrf = body
            .get("csrf")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        (cookie, csrf)
    };

    let make_admin_headers = || -> Result<HeaderMap, GatewayFault> {
        let mut h = HeaderMap::new();
        h.insert(
            http::header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
        h.insert(
            http::header::ORIGIN,
            HeaderValue::from_str(&origin)
                .map_err(|_| GatewayFault::bad_request("INVALID_GATEWAY_URL"))?,
        );
        h.insert(
            http::header::COOKIE,
            HeaderValue::from_str(&cookie)
                .map_err(|_| GatewayFault::new("ADMIN_LOGIN_REQUIRED", 401))?,
        );
        h.insert(
            http::header::HeaderName::from_static("x-csrf-token"),
            HeaderValue::from_str(&csrf)
                .map_err(|_| GatewayFault::new("ADMIN_LOGIN_REQUIRED", 401))?,
        );
        Ok(h)
    };

    let begin_url = base
        .join("/admin/api/accounts/login")
        .map_err(|_| GatewayFault::bad_request("INVALID_GATEWAY_URL"))?;
    let begin_resp = send_http1_request(
        &begin_url,
        Method::POST,
        make_admin_headers()?,
        Bytes::from(json!({ "label": label, "acceptTerms": accept_terms }).to_string()),
        Duration::from_secs(10),
        MAX_ADMIN_RESPONSE_BYTES,
        env,
    )
    .await?;
    if !begin_resp.status.is_success() {
        let code = serde_json::from_slice::<Value>(&begin_resp.body)
            .ok()
            .and_then(|v| {
                v.pointer("/error/code")
                    .and_then(Value::as_str)
                    .map(str::to_string)
            })
            .unwrap_or_else(|| "OAUTH_LISTENER_UNAVAILABLE".to_string());
        return Err(GatewayFault::new(code, begin_resp.status.as_u16()));
    }
    let flow: Value = serde_json::from_slice(&begin_resp.body)
        .map_err(|_| GatewayFault::new("INVALID_RESPONSE", 502))?;
    let flow_id = flow
        .get("id")
        .and_then(Value::as_str)
        .ok_or_else(|| GatewayFault::new("INVALID_RESPONSE", 502))?;
    write_login_prompt(
        &flow,
        "Waiting for browser loopback completion, or paste the redirected callback URL and press Enter:",
    )?;
    let mut reader = BufReader::new(tokio::io::stdin());
    let mut cb_line = String::new();
    let poll_url = base
        .join(&format!("/admin/api/accounts/login/{flow_id}"))
        .map_err(|_| GatewayFault::bad_request("INVALID_GATEWAY_URL"))?;

    // A-023: poll gateway flow status concurrently with manual stdin paste so loopback
    // completion succeeds cleanly without requiring duplicate submission.
    let done: Value = tokio::select! {
        pasted = async {
            match reader.read_line(&mut cb_line).await {
                // Non-interactive stdin EOF must not abort loopback polling (`A-027`).
                Ok(0) => std::future::pending::<Result<String, GatewayFault>>().await,
                Ok(_) => Ok(cb_line.trim().to_string()),
                Err(_) => Err(GatewayFault::bad_request("INVALID_CALLBACK_URL")),
            }
        } => {
            let trimmed = pasted?;
            let cb_url = base
                .join(&format!("/admin/api/accounts/login/{flow_id}/callback"))
                .map_err(|_| GatewayFault::bad_request("INVALID_GATEWAY_URL"))?;
            let cb_resp = send_http1_request(
                &cb_url,
                Method::POST,
                make_admin_headers()?,
                Bytes::from(json!({ "callbackUrl": trimmed }).to_string()),
                Duration::from_secs(30),
                MAX_ADMIN_RESPONSE_BYTES,
                env,
            )
            .await?;
            if cb_resp.status.is_success() {
                serde_json::from_slice(&cb_resp.body)
                    .map_err(|_| GatewayFault::new("INVALID_RESPONSE", 502))?
            } else {
                // Check if loopback already completed right before paste.
                let st_resp = send_http1_request(
                    &poll_url,
                    Method::GET,
                    make_admin_headers()?,
                    Bytes::new(),
                    Duration::from_secs(5),
                    MAX_ADMIN_RESPONSE_BYTES,
                    env,
                )
                .await
                .ok();
                if let Some(sr) = st_resp
                    && sr.status.is_success()
                    && let Ok(v) = serde_json::from_slice::<Value>(&sr.body)
                    && v.get("status").and_then(Value::as_str) == Some("completed")
                {
                    v
                } else {
                    return Err(GatewayFault::new("OAUTH_REFRESH_FAILED", 502));
                }
            }
        }
        polled = async {
            loop {
                tokio::time::sleep(Duration::from_millis(500)).await;
                let Ok(headers) = make_admin_headers() else {
                    return Err(GatewayFault::new("ADMIN_LOGIN_REQUIRED", 401));
                };
                if let Ok(sr) = send_http1_request(
                    &poll_url,
                    Method::GET,
                    headers,
                    Bytes::new(),
                    Duration::from_secs(5),
                    MAX_ADMIN_RESPONSE_BYTES,
                    env,
                )
                .await
                    && sr.status.is_success()
                    && let Ok(v) = serde_json::from_slice::<Value>(&sr.body)
                {
                    match v.get("status").and_then(Value::as_str) {
                        Some("completed") => return Ok(v),
                        Some("failed" | "expired" | "declined") => {
                            return Err(GatewayFault::new("OAUTH_REFRESH_FAILED", 502));
                        }
                        _ => {}
                    }
                }
            }
        } => polled?,
    };
    write_cli_output(done)?;
    Ok(CliOutcome::ExitOk)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn login_rejects_unknown_flags_and_missing_values() {
        let unused_dir = std::env::temp_dir().join("gemini-login-args-unused");
        for args in [
            &["--label"][..],
            &["--url"],
            &["--label", "x", "--url"],
            &["--bogus", "x"],
        ] {
            let args: Vec<String> = args.iter().map(ToString::to_string).collect();
            let err = run_login_cmd(&args, &EnvSnapshot::default(), unused_dir.clone(), None)
                .await
                .unwrap_err();
            assert_eq!(err.code, "UNSUPPORTED_ARGUMENT", "{args:?}");
        }
        assert!(!unused_dir.exists());
    }
}

//! OAuth remote code exchange, verified Google OIDC identity lookup, loopback callback listener,
//! and post-login audit + metadata refresh orchestration (`A-002`, `A-005`, `A-007`).

use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{Map, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use url::Url;

use crate::gateway::account_meta::{
    accept_account_terms_live, fetch_account_quota, fetch_account_subscription,
};
use crate::gateway::accounts::AccountManager;
use crate::gateway::environment::EnvSnapshot;
use crate::gateway::error::GatewayFault;
use crate::gateway::provider::UpstreamEndpoints;
use crate::gateway::state::{StateStore, now_ms};
use crate::gateway::telemetry::TelemetryStore;

const LOGIN_FLOW_TTL_MS: u64 = 10 * 60 * 1000;

const LOOPBACK_SUCCESS_HTML: &str = "<!doctype html><html lang=\"en\"><meta charset=\"utf-8\"><meta name=\"viewport\" content=\"width=device-width\"><title>Google sign-in complete</title><h1>Google sign-in completed</h1><p>Return to the application to finish the remaining setup. You can keep this tab open or close it manually.</p></html>";

/// Optional post-login audit & background metadata refresh hooks shared by both
/// manual `/callback` and automatic loopback completion (`A-005`).
#[derive(Clone, Debug)]
pub struct LoginSideEffects {
    pub telemetry: Arc<Mutex<TelemetryStore>>,
    pub endpoints: UpstreamEndpoints,
}

/// Drops a `completing` flow back to `failed` if the caller disconnects/aborts mid-exchange
/// so future logins are never wedged with `409 LOGIN_ALREADY_PENDING` (`A-007`).
struct CompletingFlowGuard<'a> {
    accounts_mu: &'a Mutex<AccountManager>,
    flow_id: String,
    abort_listener: bool,
    armed: bool,
}

impl<'a> CompletingFlowGuard<'a> {
    fn new(accounts_mu: &'a Mutex<AccountManager>, flow_id: &str, abort_listener: bool) -> Self {
        Self {
            accounts_mu,
            flow_id: flow_id.to_string(),
            abort_listener,
            armed: true,
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for CompletingFlowGuard<'_> {
    fn drop(&mut self) {
        if self.armed
            && let Ok(mut accts) = self.accounts_mu.lock()
        {
            accts.fail_flow_with_code(&self.flow_id, Some("OAUTH_CANCELLED"), self.abort_listener);
        }
    }
}

/// Records `account.signed_in` audit and kicks off background subscription & quota refreshes
/// when connected to live HTTPS Google endpoints (`A-005`).
pub fn record_login_side_effects(
    store_mu: &Arc<Mutex<StateStore>>,
    accounts_mu: &Arc<Mutex<AccountManager>>,
    side_effects: &LoginSideEffects,
    env: &EnvSnapshot,
    account_id: &str,
) {
    if let Ok(mut telem) = side_effects.telemetry.lock() {
        telem.record_audit("account.signed_in", account_id);
    }
    if side_effects.endpoints.native_origin.starts_with("https://") {
        let store_arc = Arc::clone(store_mu);
        let accounts_arc = Arc::clone(accounts_mu);
        let endpoints = side_effects.endpoints.clone();
        let env = env.clone();
        let acct_id = account_id.to_string();
        tokio::spawn(async move {
            let needs_live_terms = store_arc
                .lock()
                .ok()
                .and_then(|s| {
                    s.data
                        .accounts
                        .iter()
                        .find(|a| a.get("id").and_then(Value::as_str) == Some(acct_id.as_str()))
                        .and_then(|a| a.pointer("/terms/source"))
                        .and_then(Value::as_str)
                        .map(|src| src == "operator_confirmed")
                })
                .unwrap_or(false);
            if needs_live_terms
                && let Err(err) =
                    accept_account_terms_live(&store_arc, &accounts_arc, &endpoints, &env, &acct_id)
                        .await
            {
                eprintln!("account.terms_accept_failed {}", err.code);
            }
            if let Err(err) =
                fetch_account_subscription(&store_arc, &accounts_arc, &endpoints, &env, &acct_id)
                    .await
            {
                eprintln!("account.subscription_refresh_failed {}", err.code);
            }
            if let Err(err) =
                fetch_account_quota(&store_arc, &accounts_arc, &endpoints, &env, &acct_id).await
            {
                eprintln!("account.quota_refresh_failed {}", err.code);
            }
        });
    }
}

/// Shared OAuth completion helper used by loopback redirect, `/callback`, and CLI paste:
/// exchanges the code, verifies reconnect identity (`A-002`), fetches verified Google OIDC
/// identity when on HTTPS, and persists both while guarding against aborted futures (`A-007`).
pub async fn complete_login_flow_remote(
    store_mu: &Mutex<StateStore>,
    accounts_mu: &Mutex<AccountManager>,
    flow_id: &str,
    callback_url: &str,
    env: &EnvSnapshot,
    abort_listener: bool,
) -> Result<Value, GatewayFault> {
    let (profile, flow, auth_code, token_ep) = {
        let store = store_mu.lock()?;
        let mut accts = accounts_mu.lock()?;
        let (p, f, c) =
            accts.prepare_complete_login_inner(&store, flow_id, callback_url, abort_listener)?;
        (p, f, c, accts.token_endpoint.clone())
    };
    let mut guard = CompletingFlowGuard::new(accounts_mu, flow_id, abort_listener);

    let (access, refresh, expires) = match AccountManager::exchange_code_remote(
        &profile,
        &auth_code,
        &flow.redirect_uri,
        &flow.pkce.verifier,
        &token_ep,
        env,
    )
    .await
    {
        Ok(v) => v,
        Err(err) => {
            guard.disarm();
            accounts_mu
                .lock()?
                .fail_flow_with_code(flow_id, Some(&err.code), abort_listener);
            return Err(err);
        }
    };

    let identity = if token_ep.starts_with("https://") {
        match fetch_google_identity(&access, env).await {
            Ok(id_pair) => Some(id_pair),
            Err(err) => {
                guard.disarm();
                accounts_mu
                    .lock()?
                    .fail_flow_with_code(flow_id, Some(&err.code), abort_listener);
                return Err(err);
            }
        }
    } else {
        None
    };

    // Check 64-account limit unconditionally (even when identity is unavailable) and
    // cross-account subject deduplication before committing.
    {
        let store = store_mu.lock()?;
        if let Some((_, ref got_sub)) = identity {
            let conflicting = store.data.accounts.iter().any(|a| {
                let aid = a.get("id").and_then(Value::as_str);
                let sub = a
                    .get("googleSubject")
                    .or_else(|| a.get("subject"))
                    .and_then(Value::as_str);
                sub == Some(got_sub.as_str()) && aid != flow.account_id.as_deref()
            });
            if conflicting {
                guard.disarm();
                accounts_mu.lock()?.fail_flow_with_code(
                    flow_id,
                    Some("DUPLICATE_GOOGLE_ACCOUNT"),
                    abort_listener,
                );
                return Err(GatewayFault::new("DUPLICATE_GOOGLE_ACCOUNT", 409));
            }
        }
        if flow.account_id.is_none() && store.data.accounts.len() >= 64 {
            guard.disarm();
            accounts_mu
                .lock()?
                .fail_flow_with_code(flow_id, Some("ACCOUNT_LIMIT"), abort_listener);
            return Err(GatewayFault::new("ACCOUNT_LIMIT", 409));
        }
    }

    // A-002: when reconnecting an existing account with stored identity, verify the signed-in
    // Google subject/email matches before overwriting its refresh token.
    if let Some(ref target_id) = flow.account_id {
        let expected_identity = {
            let store = store_mu.lock()?;
            store
                .data
                .accounts
                .iter()
                .find(|a| a.get("id").and_then(Value::as_str) == Some(target_id.as_str()))
                .map(|a| {
                    (
                        a.get("googleSubject")
                            .or_else(|| a.get("subject"))
                            .and_then(Value::as_str)
                            .filter(|s| !s.is_empty())
                            .map(str::to_string),
                        a.get("email")
                            .and_then(Value::as_str)
                            .filter(|s| !s.is_empty())
                            .map(str::to_string),
                    )
                })
        };
        if let Some((expected_sub, expected_email)) = expected_identity
            && (expected_sub.is_some() || expected_email.is_some())
        {
            match identity.as_ref() {
                Some((got_email, got_sub)) => {
                    let sub_mismatch = expected_sub
                        .as_deref()
                        .is_some_and(|exp| exp != got_sub.as_str());
                    let email_mismatch = expected_sub.is_none()
                        && expected_email
                            .as_deref()
                            .is_some_and(|exp| !exp.eq_ignore_ascii_case(got_email));
                    if sub_mismatch || email_mismatch {
                        guard.disarm();
                        accounts_mu.lock()?.fail_flow_with_code(
                            flow_id,
                            Some("OAUTH_ACCOUNT_MISMATCH"),
                            abort_listener,
                        );
                        return Err(GatewayFault::new("OAUTH_ACCOUNT_MISMATCH", 409));
                    }
                }
                None if token_ep.starts_with("https://") => {
                    guard.disarm();
                    accounts_mu.lock()?.fail_flow_with_code(
                        flow_id,
                        Some("GOOGLE_IDENTITY_UNAVAILABLE"),
                        abort_listener,
                    );
                    return Err(GatewayFault::new("GOOGLE_IDENTITY_UNAVAILABLE", 502));
                }
                None => {}
            }
        }
    }

    let mut store = store_mu.lock()?;
    let mut accts = accounts_mu.lock()?;
    let res = accts.finalize_complete_login_inner(
        &mut store,
        flow_id,
        &flow,
        access,
        refresh,
        expires,
        abort_listener,
    );
    guard.disarm();
    let res = res?;
    if let Some((email, sub)) = identity
        && let Some(aid) = res.get("accountId").and_then(Value::as_str)
        && let Err(err) = accts.record_identity(&mut store, aid, &email, &sub)
    {
        // Login already committed. Keep the optional metadata failure separate.
        eprintln!("account.identity_persist_failed {}", err.code);
    }
    Ok(res)
}

/// Fetches verified Google OIDC identity (`email`, `sub`) from `googleapis.com/oauth2/v3/userinfo`.
pub async fn fetch_google_identity(
    access_token: &str,
    env: &EnvSnapshot,
) -> Result<(String, String), GatewayFault> {
    if access_token.is_empty() || access_token.bytes().any(|b| b == b'\r' || b == b'\n') {
        return Err(GatewayFault::new("GOOGLE_IDENTITY_UNAVAILABLE", 502));
    }
    let url = Url::parse("https://www.googleapis.com/oauth2/v3/userinfo")
        .map_err(|_| GatewayFault::new("GOOGLE_IDENTITY_UNAVAILABLE", 502))?;
    let mut headers = http::HeaderMap::new();
    headers.insert(
        http::header::AUTHORIZATION,
        http::HeaderValue::from_str(&format!("Bearer {access_token}"))
            .map_err(|_| GatewayFault::new("GOOGLE_IDENTITY_UNAVAILABLE", 502))?,
    );
    let resp = crate::wire::transport::send_http1_request(
        &url,
        http::Method::GET,
        headers,
        bytes::Bytes::new(),
        Duration::from_secs(8),
        32 * 1024,
        env,
    )
    .await
    .map_err(|_| GatewayFault::new("GOOGLE_IDENTITY_UNAVAILABLE", 502))?;
    if !resp.status.is_success() {
        return Err(GatewayFault::new("GOOGLE_IDENTITY_UNAVAILABLE", 502));
    }
    let parsed: Value = serde_json::from_slice(&resp.body)
        .map_err(|_| GatewayFault::new("GOOGLE_IDENTITY_UNAVAILABLE", 502))?;
    let verified = parsed.get("email_verified").and_then(Value::as_bool) == Some(true);
    let email = parsed.get("email").and_then(Value::as_str).filter(|e| {
        if e.is_empty() || e.len() > 254 || e.bytes().any(|b| b <= 0x20 || b == 0x7f) {
            return false;
        }
        let Some((local, domain)) = e.split_once('@') else {
            return false;
        };
        !local.is_empty()
            && !domain.is_empty()
            && !domain.contains('@')
            && domain.contains('.')
            && !domain.starts_with('.')
            && !domain.ends_with('.')
    });
    let sub = parsed.get("sub").and_then(Value::as_str).filter(|s| {
        (1..=255).contains(&s.len())
            && s.bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    });
    match (verified, email, sub) {
        (true, Some(e), Some(s)) => Ok((e.to_string(), s.to_string())),
        _ => Err(GatewayFault::new("GOOGLE_VERIFIED_EMAIL_REQUIRED", 502)),
    }
}

async fn write_callback_response(socket: &mut tokio::net::TcpStream, response: &[u8]) {
    if let Err(err) = socket.write_all(response).await {
        // A disconnected browser cannot roll back an already completed login.
        eprintln!("account.callback_write_failed {}", err.kind());
    }
}

/// Spawns a bounded loopback HTTP callback listener for an active OAuth `LoginFlow`.
/// Validates login preconditions BEFORE binding the listener (`A-005`), avoids self-aborting
/// before sending the browser response, and runs post-login audit & metadata refresh.
pub async fn start_login_with_loopback(
    store_mu: Arc<Mutex<StateStore>>,
    accounts_mu: Arc<Mutex<AccountManager>>,
    env: EnvSnapshot,
    label: Option<&str>,
    account_id: Option<String>,
    accept_terms: bool,
    side_effects: Option<LoginSideEffects>,
) -> Result<Value, GatewayFault> {
    start_login_with_loopback_opts(
        store_mu,
        accounts_mu,
        env,
        label,
        account_id,
        accept_terms,
        false,
        side_effects,
    )
    .await
}

/// Like [`start_login_with_loopback`], with `replace_pending = true` cancelling any stale
/// `pending` login flow (releasing its loopback listener cleanly before rebinding) while still
/// rejecting replacement of an actively `completing` token exchange.
#[expect(
    clippy::too_many_arguments,
    reason = "internal OAuth loopback flow starter with explicit options"
)]
pub async fn start_login_with_loopback_opts(
    store_mu: Arc<Mutex<StateStore>>,
    accounts_mu: Arc<Mutex<AccountManager>>,
    env: EnvSnapshot,
    label: Option<&str>,
    account_id: Option<String>,
    accept_terms: bool,
    replace_pending: bool,
    side_effects: Option<LoginSideEffects>,
) -> Result<Value, GatewayFault> {
    let (host, port, cancelled_handles) = {
        let store = store_mu.lock()?;
        let mut accts = accounts_mu.lock()?;
        accts.validate_begin_login_opts(&store, label, account_id.as_deref(), replace_pending)?;
        let handles = if replace_pending {
            accts.take_pending_flows_for_cancel()?.1
        } else {
            Vec::new()
        };
        (accts.callback_host.clone(), accts.callback_port, handles)
    };
    // Wait for aborted listener tasks to drop their TcpListener before rebinding the same port.
    for handle in cancelled_handles {
        handle.abort();
        let _ = handle.await;
    }
    let listener = TcpListener::bind((host.as_str(), port))
        .await
        .map_err(|_| GatewayFault::new("OAUTH_LISTENER_UNAVAILABLE", 503))?;
    let actual_port = listener
        .local_addr()
        .map_err(|_| GatewayFault::new("OAUTH_LISTENER_UNAVAILABLE", 503))?
        .port();

    let (public, flow_id) = {
        let store = store_mu.lock()?;
        let mut accts = accounts_mu.lock()?;
        let flow = accts.begin_login(&store, label, account_id, Some(actual_port), accept_terms)?;
        (flow.to_public_json(), flow.id)
    };

    let accounts_for_task = Arc::clone(&accounts_mu);
    let flow_id_for_task = flow_id.clone();
    let handle = tokio::spawn(async move {
        let deadline = tokio::time::Instant::now() + Duration::from_millis(LOGIN_FLOW_TTL_MS);
        loop {
            let Ok(accepted) = tokio::time::timeout_at(deadline, listener.accept()).await else {
                break;
            };
            let Ok((mut sock, _)) = accepted else {
                break;
            };
            let mut buf = [0u8; 8192];
            let Ok(Ok(n)) = tokio::time::timeout(Duration::from_secs(5), sock.read(&mut buf)).await
            else {
                continue;
            };
            let Some(received) = buf.get(..n) else {
                continue;
            };
            let req_text = String::from_utf8_lossy(received);
            let first_line = req_text.lines().next().unwrap_or("");
            let mut parts = first_line.split_whitespace();
            let method = parts.next().unwrap_or("");
            let target = parts.next().unwrap_or("");
            if method != "GET" || (!target.starts_with("/?") && target != "/") {
                write_callback_response(&mut sock, b"HTTP/1.1 404 Not Found\r\nCache-Control: no-store\r\nReferrer-Policy: no-referrer\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                    .await;
                continue;
            }
            let full_cb = format!("http://127.0.0.1:{actual_port}{target}");
            match complete_login_flow_remote(
                &store_mu,
                &accounts_for_task,
                &flow_id_for_task,
                &full_cb,
                &env,
                false,
            )
            .await
            {
                Ok(res) => {
                    if let Some(ref se) = side_effects
                        && let Some(aid) = res.get("accountId").and_then(Value::as_str)
                    {
                        record_login_side_effects(&store_mu, &accounts_for_task, se, &env, aid);
                    }
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nCache-Control: no-store\r\nReferrer-Policy: no-referrer\r\nContent-Security-Policy: default-src 'none'; script-src 'none'; base-uri 'none'; frame-ancestors 'none'; form-action 'none'\r\nContent-Type: text/html; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{LOOPBACK_SUCCESS_HTML}",
                        LOOPBACK_SUCCESS_HTML.len()
                    );
                    write_callback_response(&mut sock, resp.as_bytes()).await;
                    break;
                }
                Err(err) if err.code == "LOGIN_DECLINED" => {
                    let body = "Google sign-in was declined or cancelled.";
                    let resp = format!(
                        "HTTP/1.1 400 Bad Request\r\nCache-Control: no-store\r\nReferrer-Policy: no-referrer\r\nContent-Type: text/plain; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    write_callback_response(&mut sock, resp.as_bytes()).await;
                    break;
                }
                Err(err) if err.http_status() == 400 => {
                    let body = "Invalid or expired login state.";
                    let resp = format!(
                        "HTTP/1.1 400 Bad Request\r\nCache-Control: no-store\r\nReferrer-Policy: no-referrer\r\nContent-Type: text/plain; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    // Keep listening: a stale or forged callback must not end the flow.
                    write_callback_response(&mut sock, resp.as_bytes()).await;
                }
                Err(_) => {
                    let body = "Token exchange was rejected; no credentials were saved.";
                    let resp = format!(
                        "HTTP/1.1 400 Bad Request\r\nCache-Control: no-store\r\nReferrer-Policy: no-referrer\r\nContent-Type: text/plain; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    write_callback_response(&mut sock, resp.as_bytes()).await;
                    break;
                }
            }
        }
        if let Ok(mut accts) = accounts_for_task.lock() {
            accts.finish_abandoned_listener(&flow_id_for_task);
        }
    });

    accounts_mu.lock()?.attach_listener(&flow_id, handle);
    Ok(public)
}

/// Edits the persisted account `id` and restores its previous value if `state.json` cannot be saved.
/// Returns `Ok(false)` when no account has that id.
pub(super) fn persist_account_edit(
    store: &mut StateStore,
    id: &str,
    edit: impl FnOnce(&mut Map<String, Value>),
) -> Result<bool, GatewayFault> {
    let Some(idx) = store
        .data
        .accounts
        .iter()
        .position(|a| a.get("id").and_then(Value::as_str) == Some(id))
    else {
        return Ok(false);
    };
    let Some(slot) = store.data.accounts.get_mut(idx) else {
        return Ok(false);
    };
    let prev = slot.clone();
    if let Some(acc) = slot.as_object_mut() {
        edit(acc);
    }
    if let Err(err) = store.save() {
        if let Some(slot) = store.data.accounts.get_mut(idx) {
            *slot = prev;
        }
        return Err(err);
    }
    Ok(true)
}

pub(super) fn require_account(found: bool) -> Result<(), GatewayFault> {
    if found {
        Ok(())
    } else {
        Err(GatewayFault::new("ACCOUNT_NOT_FOUND", 404))
    }
}

pub(super) fn clear_failure_state(acc: &mut Map<String, Value>) {
    acc.remove("cooldownUntil");
    acc.insert("failCount".into(), Value::from(0));
    acc.remove("lastError");
    acc.insert("updatedAt".into(), Value::from(now_ms()));
}

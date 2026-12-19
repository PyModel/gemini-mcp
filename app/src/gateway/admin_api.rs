//! Admin API routes (`/admin/api/{login,session,logout,overview,accounts/*,keys/*,settings,diagnostics,playground}`).

use std::collections::{BTreeMap, BTreeSet};
use std::net::IpAddr;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use axum::body::Body;
use axum::http::{HeaderMap, Method};
use axum::response::Response;
use serde_json::{Value, json};

use crate::gateway::account_meta::{
    fetch_account_quota, fetch_account_subscription, refresh_account_identity,
};
use crate::gateway::accounts::{
    AccountManager, LoginSideEffects, record_login_side_effects, start_login_with_loopback_opts,
};
use crate::gateway::api_auth::ApiGrant;
use crate::gateway::error::GatewayFault;
use crate::gateway::http::{
    GatewayApp, PACKAGE_VERSION, json_response, only_keys, read_json_object,
};
use crate::gateway::security::{CookieAction, check_origin, is_loopback_ip, single_header_str};
use crate::gateway::state::{ct_eq, now_ms, parse_key_create, parse_key_patch, scrypt_hex};
use crate::openai::models::{NATIVE_MODELS, lookup_native_model};

/// Body cap for key create and patch: room for full model and account lists.
const KEY_POLICY_BODY_LIMIT: usize = 65_536;

impl GatewayApp {
    pub(super) fn overview_json(&self) -> Result<Value, GatewayFault> {
        let (ready, avail, settings, mut accounts, key_count, key_labels) = {
            let store = self.store.lock()?;
            let ready = self.pool.ready(&store, self.shutdown_phase());
            let avail = self.pool.availability(&store);
            let settings = store.settings();
            let accounts = self.pool.snapshot_accounts(&store);
            let key_count = store.list_keys().len();
            let key_labels: BTreeMap<String, String> = store
                .data
                .keys
                .iter()
                .map(|k| (k.id.clone(), k.label.clone()))
                .collect();
            (ready, avail, settings, accounts, key_count, key_labels)
        };
        let telem = self.telemetry.lock()?;
        for acc in &mut accounts {
            telem.enrich_account_snapshot(acc);
        }
        let total_reqs = self.metrics.total_requests.load(Ordering::Relaxed);
        let total_errs = self.metrics.total_errors.load(Ordering::Relaxed);
        let active = self.metrics.active.load(Ordering::Acquire);
        let success_rate = if total_reqs > 0 {
            let ok = total_reqs.saturating_sub(total_errs);
            #[expect(
                clippy::cast_precision_loss,
                reason = "display percentage rounded to 0.01%; f64 keeps the ratio far more precise than that"
            )]
            let pct = ((ok as f64 / total_reqs as f64) * 10_000.0).round() / 100.0;
            json!(pct)
        } else {
            Value::Null
        };
        let (p50, p95) = telem.latency_percentiles();
        let (p50_ttft, p95_ttft) = telem.ttft_percentiles();
        let requests = telem.requests_json();
        let failovers = telem.failovers_json();
        let audit = telem.audit_json();
        let model_telemetry = telem.model_telemetry_json();
        let generic_replies = telem.generic_replies_json();
        drop(telem);
        let loopback_bind = matches!(self.bind_host.as_str(), "127.0.0.1" | "::1" | "localhost");
        let sessions = self.sessions.list_sessions(settings.session_ttl_ms);
        let quota_refresh = self.quota_jobs.overview_summary();
        let queue_snap = self
            .metrics
            .admission
            .snapshot(settings.queue_max_pending, settings.queue_wait_ms);
        let mut metrics_obj = serde_json::Map::new();
        metrics_obj.insert("active".into(), Value::from(active));
        metrics_obj.insert("requests".into(), Value::from(total_reqs));
        metrics_obj.insert("errors".into(), Value::from(total_errs));
        metrics_obj.insert("successRate".into(), success_rate);
        metrics_obj.insert("p50Ms".into(), Value::from(p50));
        metrics_obj.insert("p95Ms".into(), Value::from(p95));
        metrics_obj.insert("p50TtftMs".into(), Value::from(p50_ttft));
        metrics_obj.insert("p95TtftMs".into(), Value::from(p95_ttft));
        metrics_obj.insert("totalRequests".into(), Value::from(total_reqs));
        metrics_obj.insert("totalErrors".into(), Value::from(total_errs));
        metrics_obj.insert("genericReplies".into(), generic_replies);
        if let Some(q_map) = queue_snap.as_object() {
            for (k, v) in q_map {
                metrics_obj.insert(k.clone(), v.clone());
            }
        }
        Ok(json!({
            "version": PACKAGE_VERSION,
            "mode": "native-direct",
            "toolProtocol": "prompt",
            "ready": ready,
            "models": NATIVE_MODELS,
            "uptimeSeconds": self.started_at.elapsed().as_secs(),
            "availability": avail.to_json(),
            "accounts": accounts,
            "sessions": sessions,
            "quotaRefresh": quota_refresh,
            "failovers": failovers,
            "requests": requests,
            "audit": audit,
            "metrics": Value::Object(metrics_obj),
            "capabilities": {
                "setupClients": loopback_bind,
                "prefixCache": false,
                "multimodalUpload": true,
            },
            "prefixCache": { "enabled": settings.prefix_cache_enabled, "entries": 0 },
            "modelTelemetry": model_telemetry,
            "keyCount": key_count,
            "keyLabels": key_labels,
            "settings": settings,
        }))
    }

    #[expect(clippy::too_many_arguments, reason = "internal route dispatcher")]
    pub(super) async fn handle_admin_api(
        &self,
        method: &Method,
        path: &str,
        query: Option<&str>,
        headers: &HeaderMap,
        body: &mut Option<Body>,
        allowed_origins: &BTreeSet<String>,
        is_admin_host: bool,
        peer_ip: Option<IpAddr>,
    ) -> Result<Response, GatewayFault> {
        if method == Method::POST && path == "/admin/api/login" {
            if self.shield.check_ban_secs(peer_ip).is_some() {
                return Err(GatewayFault::new("IP_TEMPORARILY_BANNED", 429));
            }
            check_origin(headers, allowed_origins)?;
            let parsed = read_json_object(headers, body, 4096, false).await?;
            only_keys(&parsed, &["password"])?;
            let pw = parsed
                .get("password")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            let remote = peer_ip.map_or_else(|| "unknown".into(), |ip| ip.to_string());
            {
                let mut sec = self.security.lock()?;
                sec.begin_login_attempt(&remote)?;
            }
            let _scrypt_permit = self
                .scrypt_permits
                .try_acquire()
                .map_err(|_| GatewayFault::new("LOGIN_RATE_LIMITED", 429))?;
            let (rt_admin, login_gen) = {
                let store = self.store.lock()?;
                let sec = self.security.lock()?;
                (store.runtime_admin.clone(), sec.credential_generation())
            };
            let valid = if pw.len() <= 256 {
                if let Some(rt) = rt_admin {
                    tokio::task::spawn_blocking(move || {
                        scrypt_hex(&pw, &rt.salt).is_ok_and(|h| ct_eq(&h, &rt.hash))
                    })
                    .await
                    .unwrap_or(false)
                } else {
                    false
                }
            } else {
                false
            };
            let mut sec = self.security.lock()?;
            let accepted =
                valid && sec.admin_auth_required && sec.credential_generation() == login_gen;
            if accepted {
                self.shield.record_auth_success(peer_ip);
                self.shield
                    .append_audit("admin.login", peer_ip, 200, "authenticated");
            } else {
                self.shield
                    .record_auth_failure(peer_ip, "/admin/api/login", "INVALID_CREDENTIALS");
            }
            let sess = sec.finish_login(&remote, accepted, login_gen)?;
            let cookie = sec.cookie(&sess.token, CookieAction::Set);
            let auth_req = sec.admin_auth_required;
            return Ok(json_response(
                200,
                &json!({ "csrf": sess.csrf, "authRequired": auth_req }),
                &[("Set-Cookie", cookie.as_str())],
            ));
        }

        if method == Method::GET && path == "/admin/api/session" {
            let mut sec = self.security.lock()?;
            if let Some(sess) = sec.session(headers) {
                return Ok(json_response(
                    200,
                    &json!({ "authenticated": true, "csrf": sess.csrf, "authRequired": sec.admin_auth_required }),
                    &[],
                ));
            }
            if !sec.admin_auth_required {
                let loopback = peer_ip.is_some_and(is_loopback_ip);
                if !loopback {
                    return Err(GatewayFault::new("ORIGIN_REJECTED", 403));
                }
                if let Some(orig) = single_header_str(headers, "origin", "ORIGIN_REJECTED", 403)?
                    && !allowed_origins.contains(orig)
                {
                    return Err(GatewayFault::new("ORIGIN_REJECTED", 403));
                }
                if let Some(site) =
                    single_header_str(headers, "sec-fetch-site", "ORIGIN_REJECTED", 403)?
                    && site != "same-origin"
                    && site != "none"
                {
                    return Err(GatewayFault::new("ORIGIN_REJECTED", 403));
                }
                if !is_admin_host {
                    return Err(GatewayFault::new("HOST_REJECTED", 403));
                }
                let boot = sec.issue_session();
                let cookie = sec.cookie(&boot.token, CookieAction::Set);
                return Ok(json_response(
                    200,
                    &json!({ "authenticated": true, "csrf": boot.csrf, "authRequired": false }),
                    &[("Set-Cookie", cookie.as_str())],
                ));
            }
            return Err(GatewayFault::new("ADMIN_LOGIN_REQUIRED", 401));
        }

        let is_sensitive = matches!(
            *method,
            Method::POST | Method::PATCH | Method::DELETE | Method::PUT
        );
        let session = {
            let mut sec = self.security.lock()?;
            if is_sensitive {
                sec.require_mutation(headers, allowed_origins)?
            } else {
                sec.require_admin(headers)?
            }
        };

        if method == Method::POST && path == "/admin/api/logout" {
            let mut sec = self.security.lock()?;
            sec.logout(&session.token);
            let clear = sec.cookie("", CookieAction::Clear);
            return Ok(json_response(
                200,
                &json!({ "ok": true }),
                &[("Set-Cookie", clear.as_str())],
            ));
        }

        if method == Method::GET && path == "/admin/api/overview" {
            return Ok(json_response(200, &self.overview_json()?, &[]));
        }

        if method == Method::GET && path == "/admin/api/accounts" {
            let store = self.store.lock()?;
            let mut accounts = self.pool.snapshot_accounts(&store);
            let telem = self.telemetry.lock()?;
            for acc in &mut accounts {
                telem.enrich_account_snapshot(acc);
            }
            return Ok(json_response(200, &json!({ "accounts": accounts }), &[]));
        }

        if method == Method::POST && path == "/admin/api/accounts/quota-refresh" {
            let parsed = read_json_object(headers, body, 4096, false).await?;
            only_keys(&parsed, &["trigger"])?;
            let trigger =
                crate::gateway::quota_jobs::parse_quota_refresh_trigger(parsed.get("trigger"))?;
            let result = self.quota_jobs.start_or_reuse(
                trigger,
                Arc::clone(&self.store),
                Arc::clone(&self.accounts),
                Arc::clone(&self.telemetry),
                self.endpoints.clone(),
                self.env.clone(),
            )?;
            return Ok(json_response(202, &result, &[]));
        }

        if let Some(job_id) = path.strip_prefix("/admin/api/accounts/quota-refresh/")
            && method == Method::GET
            && !job_id.contains('/')
        {
            let job = self.quota_jobs.get_job(job_id)?;
            return Ok(json_response(200, &json!({ "job": job }), &[]));
        }

        if method == Method::DELETE && path == "/admin/api/accounts/login" {
            let (cancelled, handles) = {
                let mut accts = self.accounts.lock()?;
                accts.take_pending_flows_for_cancel()?
            };
            for handle in handles {
                handle.abort();
                let _ = handle.await;
            }
            return Ok(json_response(
                200,
                &json!({ "ok": true, "cancelled": cancelled }),
                &[],
            ));
        }

        if method == Method::POST && path == "/admin/api/accounts/login" {
            let parsed = read_json_object(headers, body, 4096, false).await?;
            only_keys(&parsed, &["label", "acceptTerms", "accountId", "replace"])?;
            let label = match parsed.get("label") {
                None | Some(Value::Null) => None,
                Some(Value::String(s)) => Some(s.as_str()),
                Some(_) => return Err(GatewayFault::bad_request("INVALID_ACCOUNT_LABEL")),
            };
            let acct_id = match parsed.get("accountId") {
                None | Some(Value::Null) => None,
                Some(Value::String(s)) => Some(s.clone()),
                Some(_) => return Err(GatewayFault::bad_request("INVALID_ACCOUNT_ID")),
            };
            let accept_terms = match parsed.get("acceptTerms") {
                None => false,
                Some(Value::Bool(b)) => *b,
                Some(_) => return Err(GatewayFault::bad_request("INVALID_TOS_CONSENT")),
            };
            let replace = match parsed.get("replace") {
                None => false,
                Some(Value::Bool(b)) => *b,
                Some(_) => return Err(GatewayFault::bad_request("INVALID_LOGIN_REPLACE")),
            };
            let side_effects = Some(LoginSideEffects {
                telemetry: Arc::clone(&self.telemetry),
                endpoints: self.endpoints.clone(),
            });
            let flow = start_login_with_loopback_opts(
                Arc::clone(&self.store),
                Arc::clone(&self.accounts),
                self.env.clone(),
                label,
                acct_id,
                accept_terms,
                replace,
                side_effects,
            )
            .await?;
            return Ok(json_response(201, &flow, &[]));
        }

        if let Some(rest) = path.strip_prefix("/admin/api/accounts/login/") {
            if let Some(flow_id) = rest.strip_suffix("/callback")
                && method == Method::POST
                && !flow_id.is_empty()
                && !flow_id.contains('/')
            {
                let parsed = read_json_object(headers, body, 8192, false).await?;
                only_keys(&parsed, &["callbackUrl"])?;
                let cb_url = parsed
                    .get("callbackUrl")
                    .and_then(Value::as_str)
                    .ok_or_else(|| GatewayFault::bad_request("INVALID_CALLBACK_URL"))?;
                let res = AccountManager::complete_login_flow_remote(
                    &self.store,
                    &self.accounts,
                    flow_id,
                    cb_url,
                    &self.env,
                )
                .await?;
                if let Some(aid) = res.get("accountId").and_then(Value::as_str) {
                    let se = LoginSideEffects {
                        telemetry: Arc::clone(&self.telemetry),
                        endpoints: self.endpoints.clone(),
                    };
                    record_login_side_effects(&self.store, &self.accounts, &se, &self.env, aid);
                }
                self.metrics.admission.pump();
                return Ok(json_response(200, &res, &[]));
            }
            if !rest.is_empty() && !rest.contains('/') {
                if method == Method::GET {
                    let mut accts = self.accounts.lock()?;
                    return Ok(json_response(200, &accts.get_flow(rest)?, &[]));
                }
                if method == Method::DELETE {
                    let handle = {
                        let mut accts = self.accounts.lock()?;
                        accts.take_flow_cancel(rest)?
                    };
                    if let Some(h) = handle {
                        h.abort();
                        let _ = h.await;
                    }
                    return Ok(json_response(200, &json!({ "ok": true }), &[]));
                }
            }
        }

        if let Some(rest) = path.strip_prefix("/admin/api/accounts/") {
            if let Some(id) = rest.strip_suffix("/test")
                && method == Method::POST
                && !id.is_empty()
                && !id.contains('/')
            {
                let parsed = read_json_object(headers, body, 4096, false).await?;
                only_keys(&parsed, &["model"])?;
                self.require_account_exists(id)?;
                if self.pool.in_flight_count(id) >= self.pool.max_in_flight_per_account() {
                    return Err(GatewayFault::new("ACCOUNT_BUSY", 409));
                }
                let raw_model = parsed.get("model").and_then(Value::as_str).unwrap_or("");
                let spec = lookup_native_model(raw_model)
                    .ok_or_else(|| GatewayFault::bad_request("UNSUPPORTED_MODEL"))?;
                let test_body = json!({
                    "model": spec.id,
                    "messages": [{ "role": "user", "content": "Reply with OK." }],
                    "thinking_level": 2
                });
                return Box::pin(self.render_chat_or_responses(
                    "chat",
                    "/admin/api/accounts/test",
                    &test_body,
                    &ApiGrant::unrestricted(),
                    Some(id),
                ))
                .await;
            }
            if let Some(id) = rest.strip_suffix("/terms/accept")
                && method == Method::POST
                && !id.is_empty()
                && !id.contains('/')
            {
                let parsed = read_json_object(headers, body, 4096, false).await?;
                only_keys(&parsed, &["confirmed"])?;
                self.require_account_exists(id)?;
                if parsed.get("confirmed") != Some(&Value::Bool(true)) {
                    return Err(GatewayFault::bad_request("CONFIRMATION_REQUIRED"));
                }
                match crate::gateway::account_meta::accept_account_terms_live(
                    &self.store,
                    &self.accounts,
                    &self.endpoints,
                    &self.env,
                    id,
                )
                .await
                {
                    Ok(terms) => {
                        self.metrics.admission.pump();
                        return Ok(json_response(
                            200,
                            &json!({ "terms": terms, "generationRequests": 0 }),
                            &[],
                        ));
                    }
                    Err(err) => {
                        let mut payload = err.to_error_payload();
                        if let (Some(ev), Some(err_obj)) = (
                            err.terms_evidence(),
                            payload.get_mut("error").and_then(Value::as_object_mut),
                        ) {
                            err_obj.insert("termsEvidence".into(), ev.clone());
                        }
                        return Ok(json_response(err.http_status(), &payload, &[]));
                    }
                }
            }
            if let Some(id) = rest.strip_suffix("/identity")
                && method == Method::POST
                && !id.is_empty()
                && !id.contains('/')
            {
                let parsed = read_json_object(headers, body, 4096, false).await?;
                only_keys(&parsed, &[])?;
                self.require_account_exists(id)?;
                let (email, _sub) = refresh_account_identity(
                    &self.store,
                    &self.accounts,
                    &self.endpoints,
                    &self.env,
                    id,
                )
                .await?;
                return Ok(json_response(
                    200,
                    &json!({ "accountId": id, "email": email }),
                    &[],
                ));
            }
            if let Some(id) = rest.strip_suffix("/subscription")
                && method == Method::POST
                && !id.is_empty()
                && !id.contains('/')
            {
                let parsed = read_json_object(headers, body, 4096, false).await?;
                only_keys(&parsed, &[])?;
                self.require_account_exists(id)?;
                let sub = fetch_account_subscription(
                    &self.store,
                    &self.accounts,
                    &self.endpoints,
                    &self.env,
                    id,
                )
                .await?;
                self.metrics.admission.pump();
                return Ok(json_response(200, &json!({ "subscription": sub }), &[]));
            }
            if let Some(id) = rest.strip_suffix("/cooldown/clear")
                && method == Method::POST
                && !id.is_empty()
                && !id.contains('/')
            {
                let parsed = read_json_object(headers, body, 4096, false).await?;
                only_keys(&parsed, &[])?;
                self.pool.stats().ensure_cooling_state_healthy()?;
                {
                    let mut store = self.store.lock()?;
                    let accts = self.accounts.lock()?;
                    accts.clear_account_cooldown(&mut store, id)?;
                }
                self.pool.stats().clear_account_cooling(id)?;
                let remaining_signals = {
                    let store = self.store.lock()?;
                    let now = now_ms();
                    let mut signals: Vec<Value> = Vec::new();
                    if let Some(acc) = store
                        .data
                        .accounts
                        .iter()
                        .find(|a| a.get("id").and_then(Value::as_str) == Some(id))
                    {
                        if acc.pointer("/terms/status").and_then(Value::as_str) == Some("error") {
                            signals.push(json!({ "reason": "terms_required" }));
                        }
                        for model in crate::openai::models::NATIVE_MODELS {
                            let feature_mode = crate::openai::models::lookup_native_model(model)
                                .map(|s| s.mode_category);
                            let cooldown = crate::gateway::failover_select::model_cooldown_signals(
                                acc,
                                model,
                                feature_mode,
                                now,
                            );
                            for reason in cooldown.reasons(now) {
                                if matches!(reason, "quota_refill" | "quota_exhausted") {
                                    signals.push(json!({ "model": model, "reason": reason }));
                                }
                            }
                        }
                    }
                    signals
                };
                self.telemetry
                    .lock()?
                    .record_audit("account.cooldown_cleared", id);
                self.metrics.admission.pump();
                let remaining_cooling = !remaining_signals.is_empty();
                return Ok(json_response(
                    200,
                    &json!({
                        "ok": true,
                        "accountId": id,
                        "remainingCooling": remaining_cooling,
                        "remainingSignals": remaining_signals,
                    }),
                    &[],
                ));
            }
            if let Some(id) = rest.strip_suffix("/quota")
                && method == Method::POST
                && !id.is_empty()
                && !id.contains('/')
            {
                let parsed = read_json_object(headers, body, 4096, false).await?;
                only_keys(&parsed, &[])?;
                self.require_account_exists(id)?;
                let quota = fetch_account_quota(
                    &self.store,
                    &self.accounts,
                    &self.endpoints,
                    &self.env,
                    id,
                )
                .await?;
                return Ok(json_response(200, &json!({ "quota": quota }), &[]));
            }
            if !rest.is_empty() && !rest.contains('/') {
                if method == Method::PATCH {
                    let parsed = read_json_object(headers, body, 4096, false).await?;
                    {
                        let mut store = self.store.lock()?;
                        let mut accts = self.accounts.lock()?;
                        accts.update_account(&mut store, rest, &parsed)?;
                    }
                    self.metrics.admission.pump();
                    return Ok(json_response(200, &json!({ "ok": true }), &[]));
                }
                if method == Method::DELETE {
                    {
                        let mut store = self.store.lock()?;
                        let mut accts = self.accounts.lock()?;
                        accts.remove_account(&mut store, rest)?;
                    }
                    if let Ok(mut telem) = self.telemetry.lock() {
                        telem.forget_account(rest);
                    }
                    self.pool.forget_account(rest);
                    self.sessions.forget_account(rest);
                    return Ok(json_response(200, &json!({ "ok": true }), &[]));
                }
            }
        }

        if method == Method::GET && path == "/admin/api/keys" {
            let store = self.store.lock()?;
            return Ok(json_response(
                200,
                &json!({ "keys": store.list_keys() }),
                &[],
            ));
        }

        if method == Method::POST && path == "/admin/api/keys" {
            let parsed = read_json_object(headers, body, KEY_POLICY_BODY_LIMIT, false).await?;
            let request = parse_key_create(&parsed, now_ms())?;
            let issued = self.store.lock()?.create_keys(&request)?;
            // Without `count` the reply keeps the single-key shape older clients read.
            let reply = if request.count.is_some() {
                json!({ "keys": issued })
            } else {
                issued
                    .into_iter()
                    .next()
                    .ok_or_else(|| GatewayFault::new("INTERNAL_ERROR", 500))?
            };
            return Ok(json_response(201, &reply, &[]));
        }

        if let Some(rest) = path.strip_prefix("/admin/api/keys/") {
            if let Some(id) = rest.strip_suffix("/reveal")
                && method == Method::POST
                && !id.is_empty()
                && !id.contains('/')
            {
                let parsed = read_json_object(headers, body, 4096, false).await?;
                only_keys(&parsed, &[])?;
                let store = self.store.lock()?;
                return Ok(json_response(200, &store.reveal_key(id)?, &[]));
            }
            if let Some(id) = rest.strip_suffix("/reset-usage")
                && method == Method::POST
                && !id.is_empty()
                && !id.contains('/')
            {
                let parsed = read_json_object(headers, body, 4096, false).await?;
                only_keys(&parsed, &[])?;
                let entry = self.store.lock()?.reset_key_usage(id)?;
                return Ok(json_response(200, &entry, &[]));
            }
            if method == Method::PATCH && !rest.is_empty() && !rest.contains('/') {
                let parsed = read_json_object(headers, body, KEY_POLICY_BODY_LIMIT, false).await?;
                let changes = parse_key_patch(&parsed, now_ms())?;
                let entry = self.store.lock()?.patch_key(rest, &changes)?;
                return Ok(json_response(200, &entry, &[]));
            }
            if method == Method::DELETE && !rest.is_empty() && !rest.contains('/') {
                let mut store = self.store.lock()?;
                store.revoke_key(rest)?;
                return Ok(json_response(200, &json!({ "ok": true }), &[]));
            }
        }

        if let Some(resp) = self
            .handle_model_mapping_admin(method, path, headers, body)
            .await?
        {
            return Ok(resp);
        }

        if method == Method::GET && path == "/admin/api/settings" {
            let store = self.store.lock()?;
            let val = serde_json::to_value(store.settings()).unwrap_or_else(|_| json!({}));
            return Ok(json_response(200, &val, &[]));
        }

        if method == Method::PATCH && path == "/admin/api/settings" {
            let parsed = read_json_object(headers, body, 16_384, false).await?;
            let _reload_guard = self.reload_lock.lock().await;
            let updated = {
                let mut store = self.store.lock()?;
                store.update_settings(&parsed)?
            };
            self.metrics.admission.reconfigure_with_session_cap(
                updated.max_concurrent,
                updated.queue_wait_ms,
                updated.max_concurrent_per_session,
            );
            let val = serde_json::to_value(updated).unwrap_or_else(|_| json!({}));
            return Ok(json_response(200, &val, &[]));
        }

        if method == Method::GET && path == "/admin/api/diagnostics" {
            let o = self.overview_json()?;
            let token_prices = self.store.lock()?.runtime_token_prices.to_json();
            return Ok(json_response(
                200,
                &json!({
                    "version": o.get("version"),
                    "mode": o.get("mode"),
                    "toolProtocol": o.get("toolProtocol"),
                    "ready": o.get("ready"),
                    "uptimeSeconds": o.get("uptimeSeconds"),
                    "metrics": o.get("metrics"),
                    "prefixCache": o.get("prefixCache"),
                    "modelTelemetry": o.get("modelTelemetry"),
                    "tokenPrices": token_prices,
                    "counts": {
                        "accounts": o.get("accounts").and_then(Value::as_array).map_or(0, Vec::len),
                        "sessions": o.get("sessions").and_then(Value::as_array).map_or(0, Vec::len),
                        "keys": o.get("keyCount"),
                        "failovers": o.get("failovers").and_then(Value::as_array).map_or(0, Vec::len),
                    },
                    "settings": o.get("settings"),
                    "liveVerification": "not_implied_by_health",
                }),
                &[],
            ));
        }

        if method == Method::GET && path == "/admin/api/diagnostics/explain" {
            return self.handle_admin_diagnostics_explain(query);
        }

        if method == Method::GET && path == "/admin/api/requests" {
            return self.handle_admin_requests_list(query);
        }

        if method == Method::GET && path == "/admin/api/requests/export" {
            return self.handle_admin_requests_export(query);
        }

        if method == Method::GET
            && let Some(req_id) = path.strip_prefix("/admin/api/requests/")
            && !req_id.is_empty()
            && !req_id.contains('/')
        {
            return self.handle_admin_request_by_id(req_id);
        }

        if method == Method::POST && path == "/admin/api/reload" {
            let report = self.reload_env().await?;
            return Ok(json_response(200, &report, &[]));
        }

        if method == Method::POST && path == "/admin/api/setup-clients" {
            let loopback_peer = peer_ip.is_some_and(is_loopback_ip);
            let loopback_bind =
                matches!(self.bind_host.as_str(), "127.0.0.1" | "::1" | "localhost");
            if !loopback_peer || !loopback_bind {
                return Err(GatewayFault::new("LOOPBACK_ONLY", 403));
            }
            let parsed = read_json_object(headers, body, 4096, false).await?;
            only_keys(&parsed, &["pi", "opencode", "useEnvRef"])?;
            let configure_pi = match parsed.get("pi") {
                None => true,
                Some(Value::Bool(b)) => *b,
                Some(_) => return Err(GatewayFault::bad_request("INVALID_REQUEST")),
            };
            let configure_opencode = match parsed.get("opencode") {
                None => true,
                Some(Value::Bool(b)) => *b,
                Some(_) => return Err(GatewayFault::bad_request("INVALID_REQUEST")),
            };
            let use_env_ref = match parsed.get("useEnvRef") {
                None => false,
                Some(Value::Bool(b)) => *b,
                Some(_) => return Err(GatewayFault::bad_request("INVALID_REQUEST")),
            };
            if !configure_pi && !configure_opencode {
                return Err(GatewayFault::bad_request("INVALID_REQUEST"));
            }
            let home_dir = crate::gateway::environment::user_home_dir()
                .map(std::path::PathBuf::from)
                .ok_or_else(|| GatewayFault::bad_request("HOME_DIRECTORY_REQUIRED"))?;
            let origin = self.public_origin.clone().unwrap_or_else(|| {
                if self.bind_host == "::1" {
                    format!("http://[::1]:{}", self.listen_port)
                } else {
                    format!("http://127.0.0.1:{}", self.listen_port)
                }
            });
            // A-024: preflight all target client configs before minting/persisting a caller key.
            let preflight_opts = crate::setup_clients::SetupOptions {
                configure_pi,
                configure_opencode,
                use_env_ref,
                origin: origin.clone(),
                api_key: None,
                home_dir: home_dir.clone(),
                data_dir: self.store.lock()?.directory.clone(),
                admin_pw: None,
            };
            let preflight_check = preflight_opts.clone();
            tokio::task::spawn_blocking(move || {
                crate::setup_clients::preflight_setup_clients(&preflight_check)
            })
            .await
            .map_err(|_| GatewayFault::new("INTERNAL_ERROR", 500))??;

            let (api_key, data_dir) = {
                let mut store = self.store.lock()?;
                let existing = store.first_unrestricted_key_secret();
                let key = if use_env_ref && !configure_pi {
                    existing.unwrap_or_default()
                } else if let Some(k) = existing {
                    k
                } else {
                    let created = store.create_key("Pi & OpenCode")?;
                    created
                        .get("key")
                        .and_then(Value::as_str)
                        .ok_or_else(|| GatewayFault::new("INTERNAL_ERROR", 500))?
                        .to_string()
                };
                (key, store.directory.clone())
            };
            let opts = crate::setup_clients::SetupOptions {
                configure_pi,
                configure_opencode,
                use_env_ref,
                origin,
                api_key: Some(api_key),
                home_dir,
                data_dir,
                admin_pw: None,
            };
            let res = tokio::task::spawn_blocking(move || {
                crate::setup_clients::apply_setup_clients(&opts)
            })
            .await
            .map_err(|_| GatewayFault::new("INTERNAL_ERROR", 500))??;
            self.telemetry
                .lock()?
                .record_audit("clients.setup", "pi/opencode");
            return Ok(json_response(200, &res, &[]));
        }

        if method == Method::GET && path == "/admin/api/tokens" {
            return Ok(json_response(200, &self.tokens.status_json(), &[]));
        }

        if method == Method::POST && path == "/admin/api/tokens" {
            let parsed = read_json_object(headers, body, 64 * 1024, false).await?;
            only_keys(&parsed, &["label", "scope", "ttlSeconds", "cidr"])?;
            let label = parsed
                .get("label")
                .and_then(Value::as_str)
                .unwrap_or("Scoped token")
                .to_string();
            let scope = match parsed.get("scope").and_then(Value::as_str) {
                None => crate::gateway::tokens::TokenScope::Full,
                Some(s) => crate::gateway::tokens::TokenScope::parse(s)
                    .ok_or_else(|| GatewayFault::bad_request("INVALID_TOKEN_SCOPE"))?,
            };
            let ttl_secs = parsed
                .get("ttlSeconds")
                .and_then(Value::as_u64)
                .unwrap_or(3600);
            let cidr = match parsed.get("cidr") {
                None | Some(Value::Null) => None,
                Some(Value::String(s)) if !s.trim().is_empty() => Some(s.trim().to_string()),
                _ => return Err(GatewayFault::bad_request("INVALID_CIDR")),
            };
            let (token, claims) = self.tokens.mint(&crate::gateway::tokens::MintTokenSpec {
                label,
                scope,
                ttl_secs,
                cidr,
            })?;
            self.shield
                .append_audit("token.minted", peer_ip, 201, &claims.jti);
            return Ok(json_response(
                201,
                &json!({ "token": token, "claims": claims }),
                &[],
            ));
        }

        if method == Method::POST
            && let Some(jti) = path
                .strip_prefix("/admin/api/tokens/")
                .and_then(|rest| rest.strip_suffix("/revoke"))
            && !jti.is_empty()
            && !jti.contains('/')
        {
            self.tokens.revoke(jti, None)?;
            self.shield.append_audit("token.revoked", peer_ip, 200, jti);
            return Ok(json_response(
                200,
                &json!({ "revoked": true, "jti": jti }),
                &[],
            ));
        }

        if method == Method::GET && path == "/admin/api/security/bans" {
            return Ok(json_response(200, &self.shield.snapshot_bans(), &[]));
        }

        if method == Method::POST && path == "/admin/api/security/bans/clear" {
            let cleared = self.shield.clear_all_bans();
            return Ok(json_response(200, &json!({ "cleared": cleared }), &[]));
        }

        if method == Method::POST && path == "/admin/api/playground" {
            let limit = {
                let s = self.store.lock()?.settings();
                usize::try_from(s.max_body_bytes).unwrap_or(usize::MAX)
            };
            let parsed = read_json_object(headers, body, limit, false).await?;
            return Box::pin(self.render_chat_or_responses(
                "chat",
                "/admin/api/playground",
                &parsed,
                &ApiGrant::unrestricted(),
                None,
            ))
            .await;
        }

        Err(GatewayFault::new("ENDPOINT_NOT_FOUND", 404))
    }

    fn require_account_exists(&self, id: &str) -> Result<(), GatewayFault> {
        let store = self.store.lock()?;
        let found = store
            .data
            .accounts
            .iter()
            .any(|a| a.get("id").and_then(Value::as_str) == Some(id));
        if found {
            Ok(())
        } else {
            Err(GatewayFault::new("ACCOUNT_NOT_FOUND", 404))
        }
    }
}

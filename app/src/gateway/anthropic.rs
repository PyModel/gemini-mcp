//! Native Anthropic Messages API HTTP route & SSE streaming handler (`G-07`).

use std::net::IpAddr;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Instant;

use axum::body::Body;
use axum::http::{HeaderMap, Method, StatusCode};
use axum::response::Response;
use serde_json::json;

pub use crate::gateway::anthropic_codec::anthropic_error_response;
use crate::gateway::anthropic_codec::{
    CompiledAnthropicRequest, PoolTierCaps, anthropic_error_response_with_meta,
    build_anthropic_message_json, extract_anthropic_api_key, translate_anthropic_request,
};
use crate::gateway::api_auth::UsageCredit;
use crate::gateway::error::GatewayFault;
use crate::gateway::generate_timeouts::stream_grpc_timeout_ceiling;
use crate::gateway::http::{GatewayApp, json_response};
use crate::gateway::model_mapping::MappedTarget;
use crate::gateway::pool::{AccountPool, account_supports_model};
use crate::gateway::provider::{
    StreamOpenContext, execute_chat_turn, open_streaming_candidate, prepare_chat_turn,
    resolve_post_text_idle_timeout,
};
use crate::gateway::state::random_hex;
use crate::gateway::streaming::OwnedActiveGuard;
use crate::gateway::streaming_engine::{
    StreamEngineContext, StreamProtocol, spawn_streaming_engine,
};
use crate::gateway::streaming_format::{
    SseSender, resolve_sse_keepalive_interval, resolve_sse_send_timeout,
};
use crate::gateway::telemetry::{ModelInFlightGuard, RequestSample, now_iso};

impl GatewayApp {
    /// Handles `POST /v1/messages` and `POST /v1/messages/count_tokens` (`G-07`).
    pub(crate) async fn handle_anthropic_api(
        &self,
        method: &Method,
        path: &str,
        headers: &HeaderMap,
        body: &mut Option<Body>,
        peer_ip: Option<IpAddr>,
    ) -> Response {
        match Box::pin(self.handle_anthropic_inner(method, path, headers, body, peer_ip)).await {
            Ok(resp) => resp,
            Err(fault) => self.anthropic_fault_response(&fault, peer_ip),
        }
    }

    /// Renders a fault as an Anthropic error, with `retry-after` for a banned peer.
    pub(crate) fn anthropic_fault_response(
        &self,
        fault: &GatewayFault,
        peer_ip: Option<IpAddr>,
    ) -> Response {
        let retry = (fault.code == "IP_TEMPORARILY_BANNED")
            .then(|| self.shield.check_ban_secs(peer_ip))
            .flatten();
        anthropic_error_response(fault, retry)
    }

    async fn handle_anthropic_inner(
        &self,
        method: &Method,
        path: &str,
        headers: &HeaderMap,
        body: &mut Option<Body>,
        peer_ip: Option<IpAddr>,
    ) -> Result<Response, GatewayFault> {
        if method != Method::POST {
            return Err(GatewayFault::new("METHOD_NOT_ALLOWED", 405));
        }
        if self.shield.check_ban_secs(peer_ip).is_some() {
            return Err(GatewayFault::new("IP_TEMPORARILY_BANNED", 429));
        }
        let api_key = match extract_anthropic_api_key(headers) {
            Ok(k) => k,
            Err(fault) => {
                if headers.contains_key("authorization") {
                    self.shield.record_auth_failure(peer_ip, path, &fault.code);
                }
                return Err(fault);
            }
        };
        let grant = self.authenticate_raw_credential(&api_key, peer_ip, path)?;
        let credit = grant.usage_credit();
        let pool = grant.pool(&self.pool);
        let (settings, caps) = {
            let store = self.store.lock()?;
            let has_ultra = store.data.accounts.iter().any(|a| {
                pool.is_account_routable(a, false) && account_supports_model(a, "gemini-carbon")
            });
            let has_pro = store.data.accounts.iter().any(|a| {
                pool.is_account_routable(a, false) && account_supports_model(a, "gemini-neon")
            });
            (store.settings(), PoolTierCaps { has_ultra, has_pro })
        };
        let limit = usize::try_from(settings.max_body_bytes).unwrap_or(1_048_576);
        let (raw_body, raw_body_bytes) = self
            .read_json_body_with_len(headers, body, limit, true)
            .await?;
        let mapped = self.map_body_model(&raw_body, MappedTarget::WithThinking)?;
        let body = mapped.as_ref().map_or(&raw_body, |(body, _)| body);
        let tool_limits = crate::gateway::environment::prompt_tool_limits_from_env(&self.env)?;
        let mut compiled =
            translate_anthropic_request(body, caps, settings.thinking_policy(), tool_limits)?;
        if let Some((_, echo)) = mapped {
            compiled.response_model = echo;
        }
        grant.check_model(compiled.normalized.model.id)?;

        if path == "/v1/messages/count_tokens" {
            return Ok(json_response(
                200,
                &json!({ "input_tokens": compiled.input_tokens }),
                &[],
            ));
        }
        if !grant.allows_write() {
            return Err(GatewayFault::new("TOKEN_SCOPE_INSUFFICIENT", 403));
        }

        let slot = self
            .acquire_concurrency_slot_with_settings(
                grant.owner(),
                raw_body_bytes,
                crate::gateway::admission::DispatchTarget {
                    model: Some(compiled.normalized.model.id.to_string()),
                    bound_accounts: grant.bound_account_ids().cloned(),
                    forced_account: None,
                    session_limit: None,
                },
                crate::gateway::session_affinity::resolve_concurrency_group(headers, &raw_body),
                &settings,
            )
            .await?;
        let started = Instant::now();
        let msg_id = format!("msg_{}", random_hex(12));

        if !compiled.normalized.stream {
            let _model_flight = ModelInFlightGuard::enter(
                Arc::clone(&self.telemetry),
                compiled.normalized.model.id,
                None,
            );
            let mut abort_guard = self.unary_abort_guard(
                "/v1/messages",
                compiled.normalized.model.id,
                started,
                credit.key_id(),
            );
            match execute_chat_turn(
                &self.store,
                &self.accounts,
                Some(&self.telemetry),
                &pool,
                &self.endpoints,
                &self.env,
                &compiled.chat_body,
                &compiled.normalized,
                None,
            )
            .await
            {
                Ok(out) => {
                    abort_guard.recorded = true;
                    drop(slot);
                    let tokens = compiled.tokens(&out.turn);
                    let est_cost = self.store.lock().ok().and_then(|s| {
                        s.runtime_token_prices
                            .estimate_one(compiled.normalized.model.id, tokens)
                    });
                    let ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
                    if let Ok(mut telem) = self.telemetry.lock() {
                        for (from_id, to_id, reason) in &out.failover_events {
                            telem.record_failover(from_id, to_id, reason, &out.request_id);
                        }
                        telem.record_request_with_metrics(
                            RequestSample {
                                id: out.request_id.clone(),
                                at: now_iso(),
                                path: "/v1/messages".into(),
                                model: compiled.normalized.model.id.into(),
                                account_id: Some(out.account_id),
                                status: 200,
                                duration_ms: ms,
                                error_code: None,
                                stream: Some(false),
                                input_tokens: Some(tokens.input),
                                output_tokens: Some(tokens.output),
                                estimated_cost_usd: est_cost,
                                key_id: credit.key_id().map(Box::from),
                                ..Default::default()
                            },
                            out.turn.output_bytes(),
                            u64::try_from(out.attempts.saturating_sub(1)).unwrap_or(u64::MAX),
                        );
                    }
                    credit.record(&self.store, compiled.normalized.model.id, tokens);
                    let payload = build_anthropic_message_json(
                        &msg_id,
                        &compiled.response_model,
                        &out.turn,
                        compiled.include_thinking,
                        compiled.input_tokens,
                    );
                    let fc = out.failovers.to_string();
                    let att = out.attempts.to_string();
                    let mut hdrs = vec![
                        ("X-Request-Id", out.request_id.as_str()),
                        ("X-Gemini-Failover-Count", fc.as_str()),
                        ("X-Gemini-Provider-Attempts", att.as_str()),
                    ];
                    if out.turn.incomplete {
                        hdrs.push(("X-Gemini-Incomplete", "true"));
                    }
                    return Ok(json_response(200, &payload, &hdrs));
                }
                Err(e) => {
                    abort_guard.recorded = true;
                    drop(slot);
                    self.metrics.total_errors.fetch_add(1, Ordering::Relaxed);
                    let ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
                    if let Ok(mut telem) = self.telemetry.lock() {
                        for (from_id, to_id, reason) in e.failover_events() {
                            telem.record_failover(from_id, to_id, reason, &e.request_id);
                        }
                        telem.record_request_with_metrics(
                            RequestSample {
                                id: e.request_id.clone(),
                                at: now_iso(),
                                path: "/v1/messages".into(),
                                model: compiled.normalized.model.id.into(),
                                account_id: e.account_id.map(Into::into),
                                status: e.fault.http_status(),
                                duration_ms: ms,
                                error_code: Some(e.fault.code.clone()),
                                key_id: credit.key_id().map(Box::from),
                                ..Default::default()
                            },
                            0,
                            u64::try_from(e.attempts.saturating_sub(1)).unwrap_or(u64::MAX),
                        );
                    }
                    return Ok(anthropic_error_response_with_meta(
                        &e.fault,
                        None,
                        Some((e.request_id.as_str(), e.failovers, e.attempts)),
                    ));
                }
            }
        }

        self.start_anthropic_stream(compiled, &pool, msg_id, started, slot, credit)
            .await
    }

    async fn start_anthropic_stream(
        &self,
        compiled: CompiledAnthropicRequest,
        pool: &AccountPool,
        msg_id: String,
        started: Instant,
        active_guard: OwnedActiveGuard,
        credit: UsageCredit,
    ) -> Result<Response, GatewayFault> {
        let prep = match prepare_chat_turn(
            &self.store,
            pool,
            &self.endpoints,
            &self.env,
            &compiled.chat_body,
            &compiled.normalized,
            None,
        ) {
            Ok(p) => p,
            Err(e) => {
                self.metrics.total_errors.fetch_add(1, Ordering::Relaxed);
                let ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
                if let Ok(mut telem) = self.telemetry.lock() {
                    telem.record_request_with_metrics(
                        RequestSample {
                            id: e.request_id.clone(),
                            at: now_iso(),
                            path: "/v1/messages".into(),
                            model: compiled.normalized.model.id.into(),
                            account_id: e.account_id.map(Into::into),
                            status: e.fault.http_status(),
                            duration_ms: ms,
                            error_code: Some(e.fault.code.clone()),
                            key_id: credit.key_id().map(Box::from),
                            ..Default::default()
                        },
                        0,
                        u64::try_from(e.attempts.saturating_sub(1)).unwrap_or(u64::MAX),
                    );
                }
                return Ok(anthropic_error_response_with_meta(
                    &e.fault,
                    None,
                    Some((e.request_id.as_str(), e.failovers, e.attempts)),
                ));
            }
        };
        let eff_progress = prep.progress_budget.unwrap_or(prep.timeout);
        let grpc_timeout = stream_grpc_timeout_ceiling(eff_progress);
        let progress_ceiling = started + grpc_timeout;
        let deadline = Instant::now() + eff_progress;
        let post_text_idle = resolve_post_text_idle_timeout(&self.env);
        let sse_send_timeout = resolve_sse_send_timeout(&self.env);

        let selected_candidates: Vec<_> = prep
            .candidates
            .into_iter()
            .take(prep.max_accounts)
            .collect();
        let temporary_chat = crate::openai::models::use_temporary_chat(
            compiled.normalized.model.mode_category,
            false,
        );
        let open_ctx = StreamOpenContext {
            store_mu: &self.store,
            accounts_mu: &self.accounts,
            pool,
            profile: prep.profile.as_ref(),
            token_endpoint: &self.endpoints.token_endpoint,
            allow_insecure_test_downloads: self.endpoints.allow_insecure_test_downloads,
            rpc_url: &prep.rpc_url,
            wire_bytes: prep.wire_bytes.clone(),
            base_user_text: &prep.base_user_text,
            media_items: &prep.media_items,
            request_id: &prep.request_id,
            model_id: compiled.normalized.model.id,
            mode_category: compiled.normalized.model.mode_category,
            thinking_level: compiled.normalized.thinking_level,
            temporary_chat,
            allow_native_tools: false,
            deadline,
            grpc_timeout: Some(grpc_timeout),
            env: &self.env,
        };
        let opened = match open_streaming_candidate(&open_ctx, &selected_candidates, 0, None).await
        {
            Ok(opened) => opened,
            Err(fail) => {
                self.metrics.total_errors.fetch_add(1, Ordering::Relaxed);
                let ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
                if let Ok(mut telem) = self.telemetry.lock() {
                    for (from_id, to_id, reason) in &fail.failover_events {
                        telem.record_failover(from_id, to_id, reason, &prep.request_id);
                    }
                    telem.record_request_with_metrics(
                        RequestSample {
                            id: prep.request_id.clone(),
                            at: now_iso(),
                            path: "/v1/messages".into(),
                            model: compiled.normalized.model.id.into(),
                            account_id: fail.account_id,
                            status: fail.fault.http_status(),
                            duration_ms: ms,
                            error_code: Some(fail.fault.code.clone()),
                            key_id: credit.key_id().map(Box::from),
                            ..Default::default()
                        },
                        0,
                        u64::try_from(fail.attempts.saturating_sub(1)).unwrap_or(u64::MAX),
                    );
                }
                return Ok(anthropic_error_response_with_meta(
                    &fail.fault,
                    None,
                    Some((
                        prep.request_id.as_str(),
                        fail.failover_events.len(),
                        fail.attempts,
                    )),
                ));
            }
        };

        if !opened.failover_events.is_empty()
            && let Ok(mut telem) = self.telemetry.lock()
        {
            for (from_id, to_id, reason) in &opened.failover_events {
                telem.record_failover(from_id, to_id, reason, &prep.request_id);
            }
        }

        let (sse, stream) = SseSender::channel(32, sse_send_timeout);
        let response = Response::builder()
            .status(StatusCode::OK)
            .header("Content-Type", "text/event-stream; charset=utf-8")
            .header("Cache-Control", "no-cache")
            .header("Connection", "keep-alive")
            .header("X-Accel-Buffering", "no")
            .header("X-Content-Type-Options", "nosniff")
            .header("Referrer-Policy", "no-referrer")
            .header("X-Frame-Options", "DENY")
            .header("X-Request-Id", prep.request_id.as_str())
            .header(
                "X-Gemini-Failover-Count",
                opened.failover_events.len().to_string(),
            )
            .header("X-Gemini-Provider-Attempts", opened.attempts.to_string())
            .body(Body::from_stream(stream))
            .map_err(|_| GatewayFault::new("INTERNAL_ERROR", 500))?;

        spawn_streaming_engine(
            StreamEngineContext {
                request_id: prep.request_id,
                telemetry_path: "/v1/messages".into(),
                store_mu: Arc::clone(&self.store),
                accounts_mu: Arc::clone(&self.accounts),
                telemetry_mu: Arc::clone(&self.telemetry),
                total_errors: Arc::clone(&self.metrics.total_errors),
                pool: pool.clone(),
                token_endpoint: self.endpoints.token_endpoint.clone(),
                allow_insecure_test_downloads: self.endpoints.allow_insecure_test_downloads,
                env: self.env.clone(),
                started,
                deadline,
                progress_budget: eff_progress,
                progress_ceiling,
                grpc_timeout,
                generic_replies: prep.generic_replies,
                credit,
                post_text_idle,
                keepalive_interval: resolve_sse_keepalive_interval(&self.env),
                sse,
                active_guard,
                session_lease: None,
                max_prompt_bytes: prep.max_prompt_bytes,
                normalized: compiled.normalized,
                declared_schemas: prep.declared_schemas,
                tool_nonce: prep.tool_nonce,
                base_user_text: prep.base_user_text,
                current_user_text: prep.current_user_text,
                wire_bytes: prep.wire_bytes,
                media_items: prep.media_items,
                rpc_url: prep.rpc_url,
                profile: prep.profile,
                prompt_chars: prep.prompt_chars,
                downgrade_backoff_retries: prep.downgrade_backoff_retries,
                selected_candidates,
                opened,
                allow_native_tools: false,
                temporary_chat,
            },
            StreamProtocol::Anthropic {
                msg_id,
                response_model: compiled.response_model,
                input_tokens: compiled.input_tokens,
                include_thinking: compiled.include_thinking,
                next_block_idx: 0,
                active_block: None,
            },
        );

        Ok(response)
    }
}

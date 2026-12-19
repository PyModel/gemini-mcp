//! Gemini / Vertex AI REST & SSE route handler (`:generateContent`,
//! `:streamGenerateContent?alt=sse`, `:countTokens`, `GET /v1beta/models`) (`G-08`).

use std::net::IpAddr;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Instant;

use axum::body::Body;
use axum::http::{HeaderMap, Method, StatusCode};
use axum::response::Response;
use serde_json::{Value, json};

use crate::gateway::api_auth::UsageCredit;
use crate::gateway::error::GatewayFault;
use crate::gateway::generate_timeouts::stream_grpc_timeout_ceiling;
use crate::gateway::http::{GatewayApp, json_response};
use crate::gateway::pool::AccountPool;
use crate::gateway::provider::{
    StreamOpenContext, execute_chat_turn, open_streaming_candidate, prepare_chat_turn,
    resolve_post_text_idle_timeout,
};
use crate::gateway::streaming::OwnedActiveGuard;
use crate::gateway::streaming_engine::{
    StreamEngineContext, StreamProtocol, spawn_streaming_engine,
};
use crate::gateway::streaming_format::{
    SseSender, resolve_sse_keepalive_interval, resolve_sse_send_timeout,
};
use crate::gateway::telemetry::{ModelInFlightGuard, RequestSample, now_iso};
use crate::gateway::vertex_codec::{
    CompiledVertexRequest, VertexAction, build_vertex_generate_json, extract_vertex_api_key,
    parse_vertex_route, translate_vertex_request, vertex_error_response_with_meta,
    vertex_model_json, vertex_models_list_json,
};
pub use crate::gateway::vertex_codec::{vertex_error_json, vertex_error_response};
use crate::openai::models::listed_model;
use crate::wire::proxy::percent_decode;

impl GatewayApp {
    /// Returns `true` when `path` belongs to the Gemini / Vertex AI REST protocol (`G-08`).
    #[must_use]
    pub(crate) fn is_vertex_path(path: &str) -> bool {
        path == "/v1beta/models"
            || parse_vertex_model_lookup(path).is_some()
            || parse_vertex_route(path).is_some()
    }

    /// Handles Gemini / Vertex AI endpoints with native Google JSON error formatting (`G-08`).
    pub(crate) async fn handle_vertex_api(
        &self,
        method: &Method,
        path: &str,
        query: Option<&str>,
        headers: &HeaderMap,
        body: &mut Option<Body>,
        peer_ip: Option<IpAddr>,
    ) -> Response {
        match Box::pin(self.handle_vertex_inner(method, path, query, headers, body, peer_ip)).await
        {
            Ok(r) => r,
            Err(fault) => {
                let retry = (fault.code == "IP_TEMPORARILY_BANNED")
                    .then(|| self.shield.check_ban_secs(peer_ip))
                    .flatten();
                vertex_error_response(&fault, retry)
            }
        }
    }

    async fn handle_vertex_inner(
        &self,
        method: &Method,
        path: &str,
        query: Option<&str>,
        headers: &HeaderMap,
        body: &mut Option<Body>,
        peer_ip: Option<IpAddr>,
    ) -> Result<Response, GatewayFault> {
        if self.shield.check_ban_secs(peer_ip).is_some() {
            return Err(GatewayFault::new("IP_TEMPORARILY_BANNED", 429));
        }
        let raw_key = match extract_vertex_api_key(headers, query) {
            Ok(k) => k,
            Err(fault) => {
                if headers.contains_key("authorization") {
                    self.shield.record_auth_failure(peer_ip, path, &fault.code);
                }
                return Err(fault);
            }
        };
        let grant = self.authenticate_raw_credential(&raw_key, peer_ip, path)?;
        let credit = grant.usage_credit();

        if path == "/v1beta/models" {
            if method != Method::GET {
                return Err(GatewayFault::new("METHOD_NOT_ALLOWED", 405));
            }
            let aliases = self.visible_aliases(&grant)?;
            return Ok(json_response(
                200,
                &vertex_models_list_json(&grant.visible_models(), &aliases),
                &[],
            ));
        }
        if let Some(raw_id) = parse_vertex_model_lookup(path) {
            if method != Method::GET {
                return Err(GatewayFault::new("METHOD_NOT_ALLOWED", 405));
            }
            let id = percent_decode(raw_id);
            if let Some(spec) = listed_model(&id).filter(|s| grant.allows_model(s.id)) {
                return Ok(json_response(200, &vertex_model_json(spec.id, spec), &[]));
            }
            let aliases = self.visible_aliases(&grant)?;
            if let Some((alias, spec)) = aliases.iter().find(|(a, _)| a.eq_ignore_ascii_case(&id)) {
                return Ok(json_response(200, &vertex_model_json(alias, spec), &[]));
            }
            return Err(GatewayFault::new("MODEL_NOT_FOUND", 404).with_param("model"));
        }

        let parsed_route =
            parse_vertex_route(path).ok_or_else(|| GatewayFault::new("ENDPOINT_NOT_FOUND", 404))?;
        if method != Method::POST {
            return Err(GatewayFault::new("METHOD_NOT_ALLOWED", 405));
        }

        let settings = self.store.lock()?.settings();
        let limit = usize::try_from(settings.max_body_bytes).unwrap_or(1_048_576);
        let (raw_body, raw_body_bytes) = self
            .read_json_body_with_len(headers, body, limit, true)
            .await?;
        let is_stream = parsed_route.action == VertexAction::StreamGenerateContent;
        let mapped = self.mapped_model(&parsed_route.raw_model)?;
        let raw_model = mapped
            .as_ref()
            .map_or(&parsed_route.raw_model, |m| &m.model);
        let tool_limits = crate::gateway::environment::prompt_tool_limits_from_env(&self.env)?;
        let mut compiled = translate_vertex_request(
            raw_model,
            &raw_body,
            is_stream,
            settings.thinking_policy(),
            tool_limits,
        )?;
        if let Some(mapped) = mapped {
            compiled.response_model = mapped.echo;
        }
        grant.check_model(compiled.normalized.model.id)?;

        if parsed_route.action == VertexAction::CountTokens {
            return Ok(json_response(
                200,
                &json!({ "totalTokens": compiled.input_tokens }),
                &[],
            ));
        }
        if !grant.allows_write() {
            return Err(GatewayFault::new("TOKEN_SCOPE_INSUFFICIENT", 403));
        }
        let pool = grant.pool(&self.pool);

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

        let alt_sse = query.is_some_and(|q| {
            url::form_urlencoded::parse(q.as_bytes()).any(|(k, v)| k == "alt" && v == "sse")
        });

        if is_stream && alt_sse {
            return self
                .start_vertex_sse_stream(compiled, &pool, path.to_string(), started, slot, credit)
                .await;
        }

        let _model_flight = ModelInFlightGuard::enter(
            Arc::clone(&self.telemetry),
            compiled.normalized.model.id,
            None,
        );
        let mut abort_guard =
            self.unary_abort_guard(path, compiled.normalized.model.id, started, credit.key_id());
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
                            path: path.into(),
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
                let single = build_vertex_generate_json(
                    &compiled.response_model,
                    &out.turn,
                    compiled.include_thoughts,
                    compiled.input_tokens,
                );
                let payload = if is_stream {
                    Value::Array(vec![single])
                } else {
                    single
                };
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
                Ok(json_response(200, &payload, &hdrs))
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
                            path: path.into(),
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
                Ok(vertex_error_response_with_meta(
                    &e.fault,
                    None,
                    Some((e.request_id.as_str(), e.failovers, e.attempts)),
                ))
            }
        }
    }

    async fn start_vertex_sse_stream(
        &self,
        compiled: CompiledVertexRequest,
        pool: &AccountPool,
        telemetry_path: String,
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
                            path: telemetry_path,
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
                return Ok(vertex_error_response_with_meta(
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
                            path: telemetry_path,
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
                return Ok(vertex_error_response_with_meta(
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
                telemetry_path,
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
            StreamProtocol::Vertex {
                response_model: compiled.response_model,
                input_tokens: compiled.input_tokens,
                include_thoughts: compiled.include_thoughts,
            },
        );

        Ok(response)
    }
}

fn parse_vertex_model_lookup(path: &str) -> Option<&str> {
    let rest = path.strip_prefix("/v1beta/models/")?;
    (!rest.is_empty() && !rest.contains('/') && !rest.contains(':')).then_some(rest)
}

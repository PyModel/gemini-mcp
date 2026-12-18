//! `OpenAI`-compatible `/v1/*` routes: Chat Completions, Responses, model catalog and the
//! native media generation endpoints.

use std::net::IpAddr;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Instant;

use axum::body::Body;
use axum::http::{HeaderMap, Method};
use axum::response::Response;
use serde_json::Value;

use super::{GatewayApp, fault_response_headers, json_response, json_response_owned, model_routes};
use crate::gateway::api_auth::ApiGrant;
use crate::gateway::error::GatewayFault;
use crate::gateway::model_mapping::MappedTarget;
use crate::gateway::provider::execute_chat_turn;
use crate::gateway::state::TokenTally;
use crate::gateway::streaming::start_streaming_chat_or_responses;
use crate::gateway::telemetry::{ModelInFlightGuard, RequestSample, now_iso};
use crate::openai::contract::{
    normalize_chat_request_with_policy, normalize_responses_request_with_policy,
};
use crate::openai::response::{build_chat_completion_json, build_responses_json};

impl GatewayApp {
    fn record_turn_error_response(
        &self,
        telemetry_path: &str,
        model_id: &str,
        forced_account_id: Option<&str>,
        key_id: Option<&str>,
        started: Instant,
        err: &crate::gateway::provider::TurnExecutionError,
    ) -> Result<Response, GatewayFault> {
        self.metrics.total_errors.fetch_add(1, Ordering::Relaxed);
        let elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
        {
            let mut telem = self.telemetry.lock()?;
            for (from_id, to_id, reason) in &err.failover_events {
                telem.record_failover(from_id, to_id, reason, &err.request_id);
            }
            telem.record_request_with_metrics(
                RequestSample {
                    id: err.request_id.clone(),
                    at: now_iso(),
                    path: telemetry_path.into(),
                    model: model_id.into(),
                    account_id: err
                        .account_id_owned()
                        .or_else(|| forced_account_id.map(str::to_string)),
                    status: err.fault.http_status(),
                    duration_ms: elapsed_ms,
                    error_code: Some(err.fault.code.clone()),
                    key_id: key_id.map(Box::from),
                    ..Default::default()
                },
                0,
                u64::try_from(err.attempts.saturating_sub(1)).unwrap_or(u64::MAX),
            );
        }
        let hdrs = fault_response_headers(
            &err.fault,
            None,
            Some((err.request_id.as_str(), err.failovers, err.attempts)),
        );
        Ok(json_response_owned(
            err.fault.http_status(),
            &err.fault.to_error_payload(),
            &hdrs,
        ))
    }

    pub(in crate::gateway) async fn render_chat_or_responses(
        &self,
        route: &str,
        telemetry_path: &str,
        raw_body: &Value,
        grant: &ApiGrant,
        forced_account_id: Option<&str>,
    ) -> Result<Response, GatewayFault> {
        let settings = self.store.lock()?.settings();
        if raw_body.get("native_youtube") == Some(&Value::Bool(true))
            && !settings.native_youtube_enabled
        {
            return Err(GatewayFault::new("NATIVE_YOUTUBE_DISABLED", 403));
        }
        let policy = settings.thinking_policy();
        let mapped = self.map_body_model(raw_body, MappedTarget::WithThinking)?;
        let raw_body = mapped.as_ref().map_or(raw_body, |(body, _)| body);
        let mut normalized = if route == "responses" {
            normalize_responses_request_with_policy(raw_body, policy)?
        } else {
            normalize_chat_request_with_policy(raw_body, policy)?
        };
        normalized.response_model = mapped.as_ref().map(|(_, echo)| echo.clone());
        grant.check_model(normalized.model.id)?;
        let pool = grant.pool(&self.pool);
        if normalized.native_youtube && !settings.native_youtube_enabled {
            return Err(GatewayFault::new("NATIVE_YOUTUBE_DISABLED", 403));
        }
        if normalized.has_remote_image && !settings.allow_remote_images {
            return Err(GatewayFault::new("REMOTE_IMAGES_DISABLED", 403));
        }
        let max_images = if settings.max_request_images == 0 {
            256
        } else {
            usize::try_from(settings.max_request_images).unwrap_or(256)
        };
        if normalized.total_media_count > max_images {
            return Err(GatewayFault::new("IMAGE_COUNT_EXCEEDED", 413));
        }

        let slot = self.acquire_concurrency_slot(grant.owner()).await?;
        let started = Instant::now();
        let canonical_model_id = normalized.model.id;

        if normalized.stream {
            return match start_streaming_chat_or_responses(
                route.to_string(),
                telemetry_path.to_string(),
                Arc::clone(&self.store),
                Arc::clone(&self.accounts),
                Arc::clone(&self.telemetry),
                Arc::clone(&self.metrics.total_errors),
                &pool,
                &self.endpoints,
                &self.env,
                raw_body,
                normalized,
                forced_account_id,
                slot,
                grant.usage_credit(),
            )
            .await
            {
                Ok(resp) => Ok(resp),
                Err(err) => self.record_turn_error_response(
                    telemetry_path,
                    canonical_model_id,
                    forced_account_id,
                    grant.usage_credit().key_id(),
                    started,
                    &err,
                ),
            };
        }

        let _model_flight = ModelInFlightGuard::enter(
            Arc::clone(&self.telemetry),
            normalized.model.id,
            forced_account_id.map(str::to_string),
        );
        let credit = grant.usage_credit();
        let mut abort_guard = self.unary_abort_guard(
            telemetry_path,
            normalized.model.id,
            started,
            credit.key_id(),
        );
        let outcome = match Box::pin(execute_chat_turn(
            &self.store,
            &self.accounts,
            Some(&self.telemetry),
            &pool,
            &self.endpoints,
            &self.env,
            raw_body,
            &normalized,
            forced_account_id,
        ))
        .await
        {
            Ok(out) => {
                abort_guard.recorded = true;
                out
            }
            Err(err) => {
                abort_guard.recorded = true;
                return self.record_turn_error_response(
                    telemetry_path,
                    normalized.model.id,
                    forced_account_id,
                    credit.key_id(),
                    started,
                    &err,
                );
            }
        };

        let tokens = TokenTally::turn(&outcome.turn);
        let est_cost = self.store.lock().ok().and_then(|s| {
            s.runtime_token_prices
                .estimate_one(normalized.model.id, tokens)
        });
        let elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
        {
            let mut telem = self.telemetry.lock()?;
            for (from_id, to_id, reason) in &outcome.failover_events {
                telem.record_failover(from_id, to_id, reason, &outcome.request_id);
            }
            telem.record_request_with_metrics(
                RequestSample {
                    id: outcome.request_id.clone(),
                    at: now_iso(),
                    path: telemetry_path.into(),
                    model: normalized.model.id.into(),
                    account_id: Some(outcome.account_id.clone()),
                    status: 200,
                    duration_ms: elapsed_ms,
                    error_code: None,
                    stream: Some(false),
                    input_tokens: Some(tokens.input),
                    output_tokens: Some(tokens.output),
                    estimated_cost_usd: est_cost,
                    key_id: credit.key_id().map(Box::from),
                    ..Default::default()
                },
                outcome.turn.output_bytes(),
                u64::try_from(outcome.attempts.saturating_sub(1)).unwrap_or(u64::MAX),
            );
        }
        credit.record(&self.store, normalized.model.id, tokens);
        drop(slot);

        let tl = outcome.turn.thinking_level.to_string();
        let mode = normalized.model.mode_category.to_string();
        let fc = outcome.failovers.to_string();
        let att = outcome.attempts.to_string();
        let disclosure = crate::openai::contract_compat::build_disclosure_headers(
            &normalized,
            outcome.turn.incomplete,
        );
        let mut extra: Vec<(&str, &str)> = vec![
            ("X-Request-Id", outcome.request_id.as_str()),
            ("X-Native-Mode", mode.as_str()),
            ("X-Thinking-Level", tl.as_str()),
            ("X-Gemini-Failover-Count", fc.as_str()),
            ("X-Gemini-Provider-Attempts", att.as_str()),
        ];
        for (k, v) in &disclosure {
            extra.push((*k, v.as_str()));
        }

        let payload = if route == "responses" {
            build_responses_json(&outcome.turn)
        } else {
            build_chat_completion_json(&outcome.turn)
        };
        Ok(json_response(200, &payload, &extra))
    }

    pub(super) async fn handle_v1_api(
        &self,
        method: &Method,
        path: &str,
        query: Option<&str>,
        headers: &HeaderMap,
        body: &mut Option<Body>,
        peer_ip: Option<IpAddr>,
    ) -> Result<Response, GatewayFault> {
        let grant = self.authenticate_bearer_header(headers, peer_ip, path)?;
        if query.is_some() {
            return Err(GatewayFault::bad_request("UNSUPPORTED_QUERY_PARAMETER"));
        }
        if method == Method::GET
            && let Some(route) = model_routes::model_route(path)
        {
            let aliases = self.visible_aliases(&grant)?;
            return Ok(model_routes::openai_models_response(
                route, &grant, &aliases,
            ));
        }
        if !grant.allows_write() {
            return Err(GatewayFault::new("TOKEN_SCOPE_INSUFFICIENT", 403));
        }

        if method == Method::POST && (path == "/v1/chat/completions" || path == "/v1/responses") {
            let limit = {
                let s = self.store.lock()?.settings();
                usize::try_from(s.max_body_bytes).unwrap_or(usize::MAX)
            };
            let parsed = self.read_json_body(headers, body, limit, false).await?;
            let route = if path == "/v1/responses" {
                "responses"
            } else {
                "chat"
            };
            return Box::pin(self.render_chat_or_responses(route, path, &parsed, &grant, None))
                .await;
        }

        if method == Method::POST && path == "/v1/images/generations" {
            return self.handle_image_generations(headers, body, &grant).await;
        }
        if method == Method::POST && path == "/v1/music/generations" {
            return self.handle_music_generations(headers, body, &grant).await;
        }
        if method == Method::POST && path == "/v1/videos/generations" {
            return self.handle_video_generations(headers, body, &grant).await;
        }

        Err(GatewayFault::new("UNSUPPORTED_ENDPOINT", 404))
    }
}

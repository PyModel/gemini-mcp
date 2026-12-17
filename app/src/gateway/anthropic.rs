//! Native Anthropic Messages API HTTP route & SSE streaming handler (`G-07`).

use std::net::IpAddr;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::http::{HeaderMap, Method, StatusCode};
use axum::response::Response;
use bytes::Bytes;
use serde_json::{Value, json};
use tokio::sync::mpsc;

pub use crate::gateway::anthropic_codec::anthropic_error_response;
use crate::gateway::anthropic_codec::{
    ActiveBlock, CompiledAnthropicRequest, PoolTierCaps, build_anthropic_message_json,
    close_anthropic_block, emit_anthropic_text, emit_anthropic_thinking, extract_anthropic_api_key,
    format_anthropic_sse, to_anthropic_tool_id, translate_anthropic_request,
};
use crate::gateway::api_auth::UsageCredit;
use crate::gateway::error::GatewayFault;
use crate::gateway::http::{GatewayApp, json_response, read_json_object};
use crate::gateway::model_mapping::MappedTarget;
use crate::gateway::pool::{AccountPool, account_supports_model};
use crate::gateway::provider::{
    CANDIDATE_FINISH_IDLE_TIMEOUT, OpenedCandidateStream, StreamOpenContext,
    TERMINAL_TRAILER_DRAIN_TIMEOUT, check_resolved_mode, execute_chat_turn, extract_grpc_message,
    extract_grpc_status, finalize_turn_result, map_grpc_status_with_message,
    mark_account_model_verified, open_h2_with_token_retry, open_streaming_candidate,
    prepare_chat_turn, record_account_turn_failure, record_account_turn_success, remaining_budget,
    resolve_post_text_idle_timeout, should_failover_fault,
};
use crate::gateway::state::random_hex;
use crate::gateway::streaming::OwnedActiveGuard;
use crate::gateway::streaming_format::{
    AbortTelemetryGuard, ChannelByteStream, SseSender, compute_unsent_suffix,
    next_chunk_or_disconnect, resolve_sse_keepalive_interval, safe_tool_raw_prefix_end,
};
use crate::gateway::telemetry::{ModelInFlightGuard, RequestSample, now_iso};
use crate::openai::contract::ToolChoice;
use crate::openai::stop_filter::StopSequenceFilter;
use crate::openai::text_filter::StreamingTextFilter;
use crate::openai::tool_nonce::{
    ToolDriftCheck, ToolDriftReason, build_midstream_tool_splice_prompt,
    build_tool_drift_retry_prompt, detect_tool_drift_reason, extract_nonce_tool_calls,
    safe_tool_raw_prefix_end_with_nonce, strip_builtin_code_exec_tail,
};
use crate::wire::protobuf::MAX_MESSAGE_BYTES;
use crate::wire::robin::{
    TurnWireOptions, build_turn_wire, decode_grpc_frames, decode_process_query_frame,
};
use crate::wire::transport::H2ChunkPoll;

const PRE_COMMIT_TOOL_BUFFER_BYTES: usize = 320;
const SSE_SEND_TIMEOUT: Duration = Duration::from_secs(15);
const ANTHROPIC_PING_FRAME: &[u8] = b"event: ping\ndata: {\"type\":\"ping\"}\n\n";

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
        match self
            .handle_anthropic_inner(method, path, headers, body, peer_ip)
            .await
        {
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
        let api_key = extract_anthropic_api_key(headers)?;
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
        let raw_body = read_json_object(headers, body, limit, true).await?;
        let mapped = self.map_body_model(&raw_body, MappedTarget::WithThinking)?;
        let body = mapped.as_ref().map_or(&raw_body, |(body, _)| body);
        let mut compiled = translate_anthropic_request(body, caps, settings.thinking_policy())?;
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

        let slot = self.acquire_concurrency_slot().await?;
        let started = Instant::now();
        let msg_id = format!("msg_{}", random_hex(12));

        if !compiled.normalized.stream {
            let _model_flight = ModelInFlightGuard::enter(
                Arc::clone(&self.telemetry),
                compiled.normalized.model.id,
                None,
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
                    drop(slot);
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
                            },
                            out.turn.output_bytes(),
                            u64::try_from(out.attempts.saturating_sub(1)).unwrap_or(u64::MAX),
                        );
                    }
                    let tokens = compiled.tokens(&out.turn);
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
                    return Ok(json_response(
                        200,
                        &payload,
                        &[
                            ("X-Request-Id", out.request_id.as_str()),
                            ("X-Gemini-Failover-Count", fc.as_str()),
                            ("X-Gemini-Provider-Attempts", att.as_str()),
                        ],
                    ));
                }
                Err(e) => {
                    drop(slot);
                    self.metrics.total_errors.fetch_add(1, Ordering::Relaxed);
                    let ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
                    if let Ok(mut telem) = self.telemetry.lock() {
                        for (from_id, to_id, reason) in &e.failover_events {
                            telem.record_failover(from_id, to_id, reason, &e.request_id);
                        }
                        telem.record_request_with_metrics(
                            RequestSample {
                                id: e.request_id,
                                at: now_iso(),
                                path: "/v1/messages".into(),
                                model: compiled.normalized.model.id.into(),
                                account_id: None,
                                status: e.fault.http_status(),
                                duration_ms: ms,
                                error_code: Some(e.fault.code.clone()),
                            },
                            0,
                            u64::try_from(e.attempts.saturating_sub(1)).unwrap_or(u64::MAX),
                        );
                    }
                    return Err(e.fault);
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
        let prep = prepare_chat_turn(
            &self.store,
            pool,
            &self.endpoints,
            &compiled.chat_body,
            &compiled.normalized,
            None,
        )
        .map_err(|e| e.fault)?;
        let deadline = Instant::now() + prep.timeout;
        let post_text_idle = resolve_post_text_idle_timeout(&self.env);

        let selected_candidates: Vec<_> = prep
            .candidates
            .into_iter()
            .take(prep.max_accounts)
            .collect();
        let open_ctx = StreamOpenContext {
            store_mu: &self.store,
            accounts_mu: &self.accounts,
            pool,
            profile: prep.profile.as_ref(),
            token_endpoint: &self.endpoints.token_endpoint,
            allow_insecure_test_downloads: self.endpoints.allow_insecure_test_downloads,
            rpc_url: &prep.rpc_url,
            wire_bytes: &prep.wire_bytes,
            base_user_text: &prep.base_user_text,
            media_items: &prep.media_items,
            mode_category: compiled.normalized.model.mode_category,
            thinking_level: compiled.normalized.thinking_level,
            allow_native_tools: false,
            deadline,
            env: &self.env,
        };
        let OpenedCandidateStream {
            mut candidate_idx,
            candidate: mut active_candidate,
            stream: mut h2_stream,
            mut uploaded_media,
            mut used_cached_keys,
            account_slot,
            attempts,
            failover_events,
        } = open_streaming_candidate(&open_ctx, &selected_candidates, 0, None)
            .await
            .map_err(|(last_err, _, fo_events)| {
                if !fo_events.is_empty()
                    && let Ok(mut telem) = self.telemetry.lock()
                {
                    for (from_id, to_id, reason) in &fo_events {
                        telem.record_failover(from_id, to_id, reason, &prep.request_id);
                    }
                }
                last_err
            })?;
        let mut account_id = active_candidate.id.clone();
        let mut acct_slot = Some(account_slot);

        if !failover_events.is_empty()
            && let Ok(mut telem) = self.telemetry.lock()
        {
            for (from_id, to_id, reason) in &failover_events {
                telem.record_failover(from_id, to_id, reason, &prep.request_id);
            }
        }

        let (tx, rx) = mpsc::channel::<Result<Bytes, std::io::Error>>(32);
        let response = Response::builder()
            .status(StatusCode::OK)
            .header("Content-Type", "text/event-stream; charset=utf-8")
            .header("Cache-Control", "no-cache")
            .header("Connection", "keep-alive")
            .header("X-Accel-Buffering", "no")
            .header("X-Request-Id", prep.request_id.as_str())
            .header("X-Gemini-Failover-Count", failover_events.len().to_string())
            .header("X-Gemini-Provider-Attempts", attempts.to_string())
            .body(Body::from_stream(ChannelByteStream(rx)))
            .map_err(|_| GatewayFault::new("INTERNAL_ERROR", 500))?;

        let sse = SseSender::new(tx, SSE_SEND_TIMEOUT);
        let keepalive_interval = resolve_sse_keepalive_interval(&self.env);
        let store_mu = Arc::clone(&self.store);
        let accounts_mu = Arc::clone(&self.accounts);
        let telemetry_mu = Arc::clone(&self.telemetry);
        let total_errors = Arc::clone(&self.metrics.total_errors);
        let token_endpoint = self.endpoints.token_endpoint.clone();
        let allow_insecure_test_downloads = self.endpoints.allow_insecure_test_downloads;
        let pool_bg = pool.clone();
        let env_bg = self.env.clone();

        tokio::spawn(async move {
            let _guard = active_guard;
            let mut model_flight = ModelInFlightGuard::enter(
                Arc::clone(&telemetry_mu),
                compiled.normalized.model.id,
                Some(account_id.clone()),
            );
            let mut abort_telem = AbortTelemetryGuard {
                telemetry_mu: Arc::clone(&telemetry_mu),
                total_errors: Arc::clone(&total_errors),
                request_id: prep.request_id.clone(),
                path: "/v1/messages".into(),
                model: compiled.normalized.model.id.into(),
                account_id: account_id.clone(),
                started,
                recorded: false,
            };
            let start_ev = format_anthropic_sse(
                "message_start",
                &json!({
                    "type": "message_start",
                    "message": {
                        "id": msg_id,
                        "type": "message",
                        "role": "assistant",
                        "model": compiled.response_model,
                        "content": [],
                        "stop_reason": Value::Null,
                        "stop_sequence": Value::Null,
                        "usage": { "input_tokens": compiled.input_tokens, "output_tokens": 1 }
                    }
                }),
            );
            if !sse.send(Bytes::from(start_ev)).await
                || !sse
                    .send(Bytes::from_static(
                        b"event: ping\ndata: {\"type\":\"ping\"}\n\n",
                    ))
                    .await
            {
                return;
            }

            let hold_for_tools = !prep.declared_schemas.is_empty();
            let mut next_block_idx = 0usize;
            let mut active_block: Option<ActiveBlock> = None;
            let mut emitted_text = String::new();
            let mut any_thought_emitted = false;
            let mut latest_thought = String::new();
            let mut drift_retries = 0usize;
            let mut splice_mode = false;
            let mut final_text;
            let mut completed;
            let mut idle_completed;
            let mut stream_err: Option<GatewayFault>;
            let mut failure_recorded = false;

            loop {
                let mut buf = Vec::new();
                final_text = String::new();
                let mut attempt_thought = String::new();
                if !splice_mode {
                    latest_thought.clear();
                }
                let mut raw_emitted = String::new();
                let mut text_filter =
                    StreamingTextFilter::new(compiled.normalized.response_format.is_none());
                let mut stop_filter = StopSequenceFilter::new(&compiled.normalized.stop_sequences);
                let mut stop_matched = false;
                let mut prefix_broken = false;
                completed = false;
                let mut candidate_finished = false;
                idle_completed = false;
                let mut saw_code_exec = false;
                let mut downgrade_reason = None;
                let mut resolved_mode = None;
                stream_err = None;
                let mut hit_eof = false;

                loop {
                    let idle = if candidate_finished && !final_text.is_empty() {
                        CANDIDATE_FINISH_IDLE_TIMEOUT
                    } else if !final_text.is_empty() {
                        post_text_idle
                    } else {
                        keepalive_interval
                    };
                    let Some(chunk_res) = next_chunk_or_disconnect(
                        &mut h2_stream,
                        Some(idle),
                        &sse,
                        keepalive_interval,
                        ANTHROPIC_PING_FRAME,
                    )
                    .await
                    else {
                        return;
                    };
                    match chunk_res {
                        Ok(H2ChunkPoll::Data(chunk)) => {
                            if buf.len().saturating_add(chunk.len()) > MAX_MESSAGE_BYTES {
                                stream_err = Some(GatewayFault::new("NATIVE_STREAM_FAILED", 502));
                                break;
                            }
                            buf.extend_from_slice(&chunk);
                            let Ok(frames) = decode_grpc_frames(&mut buf) else {
                                stream_err =
                                    Some(GatewayFault::new("INVALID_NATIVE_RESPONSE", 502));
                                break;
                            };
                            for frame in &frames {
                                match decode_process_query_frame(frame) {
                                    Ok(Some(decoded)) => {
                                        if let Some(m) = decoded.resolved_mode_category
                                            && m != 0
                                        {
                                            resolved_mode = Some(m);
                                        }
                                        if decoded.downgrade_reason.is_some() {
                                            downgrade_reason = decoded.downgrade_reason;
                                        }
                                        if decoded.completed {
                                            completed = true;
                                        }
                                        if decoded.candidate_finished {
                                            candidate_finished = true;
                                        }
                                        if !decoded.thoughts.is_empty() {
                                            let joined = decoded.thoughts.join("\n");
                                            if joined.len() > latest_thought.len() {
                                                latest_thought.clone_from(&joined);
                                            }
                                            if compiled.include_thinking
                                                && let Some(td) =
                                                    joined.strip_prefix(&attempt_thought)
                                                && !td.is_empty()
                                            {
                                                if !emit_anthropic_thinking(
                                                    &sse,
                                                    &mut active_block,
                                                    &mut next_block_idx,
                                                    td,
                                                )
                                                .await
                                                {
                                                    return;
                                                }
                                                attempt_thought = joined;
                                                any_thought_emitted = true;
                                            }
                                        }
                                        if let Some(t) = decoded.text {
                                            if let Err(e) = check_resolved_mode(
                                                compiled.normalized.model.mode_category,
                                                resolved_mode,
                                                downgrade_reason,
                                            ) {
                                                stream_err = Some(e);
                                                break;
                                            }
                                            if prep.tool_nonce.is_some()
                                                && strip_builtin_code_exec_tail(&t).1
                                            {
                                                saw_code_exec = true;
                                                final_text = t;
                                                break;
                                            }
                                            final_text = t;
                                            if !prefix_broken && !splice_mode {
                                                if !final_text.starts_with(&raw_emitted) {
                                                    prefix_broken = true;
                                                } else if final_text.len() > raw_emitted.len() {
                                                    let tool_end = match prep.tool_nonce.as_deref()
                                                    {
                                                        Some(nonce) if hold_for_tools => {
                                                            safe_tool_raw_prefix_end_with_nonce(
                                                                &final_text,
                                                                raw_emitted.len(),
                                                                nonce,
                                                            )
                                                        }
                                                        _ => safe_tool_raw_prefix_end(
                                                            &final_text,
                                                            raw_emitted.len(),
                                                            false,
                                                        ),
                                                    };
                                                    let ready = prep.tool_nonce.is_none()
                                                        || !emitted_text.is_empty()
                                                        || tool_end >= PRE_COMMIT_TOOL_BUFFER_BYTES;
                                                    if ready
                                                        && tool_end > raw_emitted.len()
                                                        && let Some(raw_prefix) =
                                                            final_text.get(..tool_end)
                                                    {
                                                        match text_filter.advance(raw_prefix) {
                                                            Ok(clean_d) => {
                                                                let new_raw_end =
                                                                    text_filter.emitted_raw_end();
                                                                if new_raw_end > raw_emitted.len()
                                                                    && let Some(em) = final_text
                                                                        .get(..new_raw_end)
                                                                {
                                                                    raw_emitted.clear();
                                                                    raw_emitted.push_str(em);
                                                                }
                                                                if !clean_d.is_empty() {
                                                                    let filtered =
                                                                        stop_filter.push(&clean_d);
                                                                    if !filtered.is_empty() {
                                                                        if !emit_anthropic_text(
                                                                            &sse,
                                                                            &mut active_block,
                                                                            &mut next_block_idx,
                                                                            &filtered,
                                                                        )
                                                                        .await
                                                                        {
                                                                            return;
                                                                        }
                                                                        emitted_text
                                                                            .push_str(&filtered);
                                                                    }
                                                                    if stop_filter.is_stopped() {
                                                                        stop_matched = true;
                                                                        completed = true;
                                                                        break;
                                                                    }
                                                                }
                                                            }
                                                            Err(_) => prefix_broken = true,
                                                        }
                                                    }
                                                }
                                            }
                                        }
                                    }
                                    Ok(None) => {}
                                    Err(_) => {
                                        stream_err =
                                            Some(GatewayFault::new("INVALID_NATIVE_RESPONSE", 502));
                                        break;
                                    }
                                }
                            }
                            if stream_err.is_some() || completed || saw_code_exec || stop_matched {
                                break;
                            }
                            if !sse
                                .maybe_keepalive(keepalive_interval, ANTHROPIC_PING_FRAME)
                                .await
                            {
                                return;
                            }
                        }
                        Ok(H2ChunkPoll::Eof) => {
                            hit_eof = true;
                            break;
                        }
                        Ok(H2ChunkPoll::IdleTimeout) => {
                            if !final_text.is_empty() {
                                completed = true;
                                if !candidate_finished {
                                    idle_completed = true;
                                }
                                break;
                            }
                            if !sse.send(Bytes::from_static(ANTHROPIC_PING_FRAME)).await {
                                return;
                            }
                        }
                        Err(e) => {
                            stream_err = Some(e);
                            break;
                        }
                    }
                }

                if stream_err.is_none()
                    && hit_eof
                    && !buf.is_empty()
                    && !saw_code_exec
                    && !stop_matched
                {
                    stream_err = Some(GatewayFault::new("INVALID_NATIVE_RESPONSE", 502));
                }
                if stream_err.is_none() && !saw_code_exec && !stop_matched {
                    let tr = if hit_eof {
                        h2_stream.trailers().await
                    } else if completed {
                        h2_stream
                            .drain_terminal_trailers(TERMINAL_TRAILER_DRAIN_TIMEOUT)
                            .await
                    } else {
                        Ok(None)
                    };
                    match tr {
                        Ok(trailers) => {
                            if let Some(code) =
                                extract_grpc_status(&h2_stream.headers, trailers.as_ref())
                                && code != 0
                            {
                                let msg =
                                    extract_grpc_message(&h2_stream.headers, trailers.as_ref());
                                let fault = map_grpc_status_with_message(code, msg.as_deref());
                                if final_text.is_empty()
                                    && !used_cached_keys.is_empty()
                                    && crate::gateway::media_upload::is_stale_blob_rejection(
                                        &fault.code,
                                    )
                                    && let Ok(accts) = accounts_mu.lock()
                                {
                                    accts.blob_cache().evict_keys(&used_cached_keys);
                                    used_cached_keys.clear();
                                }
                                stream_err = Some(fault);
                            } else if hit_eof && candidate_finished && !final_text.is_empty() {
                                completed = true;
                            }
                        }
                        Err(e) => stream_err = Some(e),
                    }
                }
                if stream_err.is_none()
                    && let Err(e) = check_resolved_mode(
                        compiled.normalized.model.mode_category,
                        resolved_mode,
                        downgrade_reason,
                    )
                {
                    stream_err = Some(e);
                }
                if stream_err.is_none() && final_text.is_empty() && !saw_code_exec {
                    stream_err = Some(GatewayFault::new("EMPTY_NATIVE_RESPONSE", 502));
                }
                if stream_err.is_none()
                    && let Some(ref nonce) = prep.tool_nonce
                {
                    let (clean, has_exec) = strip_builtin_code_exec_tail(&final_text);
                    let has_calls = extract_nonce_tool_calls(
                        clean,
                        nonce,
                        &prep.declared_schemas,
                        &ToolChoice::Auto,
                        compiled.normalized.parallel_tool_calls,
                    )
                    .is_ok_and(|o| !o.tool_calls.is_empty());
                    if let Some(reason) = detect_tool_drift_reason(&ToolDriftCheck {
                        clean_text: clean,
                        saw_code_exec: saw_code_exec || has_exec,
                        has_valid_calls: has_calls,
                        has_tools: true,
                        tool_choice: &compiled.normalized.tool_choice,
                    }) {
                        let can_retry = drift_retries < 2
                            && (emitted_text.is_empty()
                                || reason == ToolDriftReason::BuiltinCodeExec);
                        if can_retry && remaining_budget(deadline).is_ok() {
                            if !sse
                                .maybe_keepalive(keepalive_interval, ANTHROPIC_PING_FRAME)
                                .await
                            {
                                return;
                            }
                            let Ok(budget) = remaining_budget(deadline) else {
                                stream_err = Some(GatewayFault::new("NATIVE_TURN_TIMEOUT", 504));
                                break;
                            };
                            let retry_prompt = if emitted_text.is_empty() {
                                build_tool_drift_retry_prompt(&prep.base_user_text, nonce, reason)
                            } else {
                                splice_mode = true;
                                build_midstream_tool_splice_prompt(
                                    &prep.base_user_text,
                                    &emitted_text,
                                    nonce,
                                )
                            };
                            if let Ok(rebuilt) = build_turn_wire(&TurnWireOptions {
                                user_text: retry_prompt,
                                system_text: None,
                                images: uploaded_media.clone(),
                                mode_category: compiled.normalized.model.mode_category,
                                thinking_level: compiled.normalized.thinking_level,
                                temporary_chat: true,
                                allow_native_tools: false,
                                image_generation: false,
                            }) {
                                match open_h2_with_token_retry(
                                    &accounts_mu,
                                    prep.profile.as_ref(),
                                    &active_candidate,
                                    &token_endpoint,
                                    &prep.rpc_url,
                                    &rebuilt,
                                    budget,
                                    &env_bg,
                                )
                                .await
                                {
                                    Ok(ns) => {
                                        drift_retries += 1;
                                        h2_stream = ns;
                                        continue;
                                    }
                                    Err(e) => stream_err = Some(e),
                                }
                            }
                        } else if reason == ToolDriftReason::BuiltinCodeExec {
                            stream_err = Some(GatewayFault::new("TOOL_PROTOCOL_DRIFT", 502));
                        }
                    }
                }
                if let Some(ref err) = stream_err
                    && active_block.is_none()
                    && emitted_text.is_empty()
                    && !any_thought_emitted
                    && should_failover_fault(&pool_bg.policy, err)
                    && candidate_idx + 1 < selected_candidates.len()
                {
                    if sse.is_closed() {
                        return;
                    }
                    record_account_turn_failure(&store_mu, &accounts_mu, &account_id, err);
                    let prev_id = account_id.clone();
                    let prev_code = err.code.clone();
                    acct_slot = None;
                    let retry_ctx = StreamOpenContext {
                        store_mu: &store_mu,
                        accounts_mu: &accounts_mu,
                        pool: &pool_bg,
                        profile: prep.profile.as_ref(),
                        token_endpoint: &token_endpoint,
                        allow_insecure_test_downloads,
                        rpc_url: &prep.rpc_url,
                        wire_bytes: &prep.wire_bytes,
                        base_user_text: &prep.base_user_text,
                        media_items: &prep.media_items,
                        mode_category: compiled.normalized.model.mode_category,
                        thinking_level: compiled.normalized.thinking_level,
                        allow_native_tools: false,
                        deadline,
                        env: &env_bg,
                    };
                    match open_streaming_candidate(
                        &retry_ctx,
                        &selected_candidates,
                        candidate_idx + 1,
                        Some((prev_id, prev_code)),
                    )
                    .await
                    {
                        Ok(next) => {
                            if let Ok(mut telem) = telemetry_mu.lock() {
                                for (from_id, to_id, reason) in &next.failover_events {
                                    telem.record_failover(from_id, to_id, reason, &prep.request_id);
                                }
                            }
                            candidate_idx = next.candidate_idx;
                            active_candidate = next.candidate;
                            account_id = active_candidate.id.clone();
                            model_flight.set_account(account_id.clone());
                            abort_telem.account_id.clone_from(&account_id);
                            h2_stream = next.stream;
                            uploaded_media = next.uploaded_media;
                            acct_slot = Some(next.account_slot);
                            drift_retries = 0;
                            continue;
                        }
                        Err((final_err, _, fo_events)) => {
                            if let Ok(mut telem) = telemetry_mu.lock() {
                                for (from_id, to_id, reason) in &fo_events {
                                    telem.record_failover(from_id, to_id, reason, &prep.request_id);
                                }
                            }
                            stream_err = Some(final_err);
                            failure_recorded = true;
                            break;
                        }
                    }
                }
                break;
            }
            drop(acct_slot);

            let ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
            let result = match stream_err {
                Some(err) => {
                    if !failure_recorded {
                        record_account_turn_failure(&store_mu, &accounts_mu, &account_id, &err);
                    }
                    Err(err)
                }
                None => finalize_turn_result(
                    &final_text,
                    (!latest_thought.is_empty()).then_some(latest_thought.as_str()),
                    completed,
                    &prep.declared_schemas,
                    prep.tool_nonce.as_deref(),
                    &compiled.normalized,
                    prep.prompt_chars,
                )
                .map(|mut turn| {
                    if splice_mode && !emitted_text.is_empty() {
                        turn.content.clone_from(&emitted_text);
                    }
                    turn
                }),
            };
            if result.is_ok() {
                record_account_turn_success(
                    &store_mu,
                    &accounts_mu,
                    &account_id,
                    &active_candidate.refresh_token,
                );
            }
            if result.is_ok() && completed && !idle_completed && !final_text.is_empty() {
                mark_account_model_verified(
                    &store_mu,
                    &accounts_mu,
                    Some(&telemetry_mu),
                    &account_id,
                    compiled.normalized.model.id,
                );
            }
            abort_telem.recorded = true;
            let out_bytes = result
                .as_ref()
                .map_or(0, crate::openai::response::TurnResult::output_bytes);
            let total_retries =
                u64::try_from(attempts.saturating_sub(1).saturating_add(drift_retries))
                    .unwrap_or(u64::MAX);
            if let Ok(mut telem) = telemetry_mu.lock() {
                telem.record_request_with_metrics(
                    RequestSample {
                        id: prep.request_id,
                        at: now_iso(),
                        path: "/v1/messages".into(),
                        model: compiled.normalized.model.id.into(),
                        account_id: Some(account_id),
                        status: result
                            .as_ref()
                            .map_or_else(GatewayFault::http_status, |_| 200),
                        duration_ms: ms,
                        error_code: result.as_ref().err().map(|e| e.code.clone()),
                    },
                    out_bytes,
                    total_retries,
                );
            }

            let turn = match result {
                Ok(t) => t,
                Err(err) => {
                    total_errors.fetch_add(1, Ordering::Relaxed);
                    let ev = format_anthropic_sse(
                        "error",
                        &json!({
                            "type": "error",
                            "error": { "type": "api_error", "message": err.to_string() }
                        }),
                    );
                    sse.send(Bytes::from(ev)).await;
                    return;
                }
            };
            credit.record(
                &store_mu,
                compiled.normalized.model.id,
                compiled.tokens(&turn),
            );

            let tail = compute_unsent_suffix(&turn.content, &emitted_text);
            if !tail.is_empty()
                && !emit_anthropic_text(&sse, &mut active_block, &mut next_block_idx, tail).await
            {
                return;
            }
            if !close_anthropic_block(&sse, &mut active_block).await {
                return;
            }
            for call in &turn.calls {
                let idx = next_block_idx;
                next_block_idx += 1;
                let cid =
                    to_anthropic_tool_id(call.get("id").and_then(Value::as_str).unwrap_or(""));
                let name = call
                    .pointer("/function/name")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                let args_str = call
                    .pointer("/function/arguments")
                    .and_then(Value::as_str)
                    .unwrap_or("{}");
                let start_b = format_anthropic_sse(
                    "content_block_start",
                    &json!({
                        "type": "content_block_start",
                        "index": idx,
                        "content_block": { "type": "tool_use", "id": cid, "name": name, "input": {} }
                    }),
                );
                let delta_b = format_anthropic_sse(
                    "content_block_delta",
                    &json!({
                        "type": "content_block_delta",
                        "index": idx,
                        "delta": { "type": "input_json_delta", "partial_json": args_str }
                    }),
                );
                let stop_b = format_anthropic_sse(
                    "content_block_stop",
                    &json!({ "type": "content_block_stop", "index": idx }),
                );
                if !sse.send(Bytes::from(start_b)).await
                    || !sse.send(Bytes::from(delta_b)).await
                    || !sse.send(Bytes::from(stop_b)).await
                {
                    return;
                }
            }

            let (stop_reason, stop_seq) = if !turn.calls.is_empty() {
                ("tool_use", Value::Null)
            } else if let Some(ref seq) = turn.matched_stop_sequence {
                ("stop_sequence", Value::String(seq.clone()))
            } else {
                ("end_turn", Value::Null)
            };
            let output_tokens = turn
                .usage
                .as_ref()
                .and_then(|u| u.get("completion_tokens").and_then(Value::as_u64))
                .unwrap_or(1)
                .max(1);
            let md = format_anthropic_sse(
                "message_delta",
                &json!({
                    "type": "message_delta",
                    "delta": { "stop_reason": stop_reason, "stop_sequence": stop_seq },
                    "usage": { "output_tokens": output_tokens }
                }),
            );
            let ms_ev = format_anthropic_sse("message_stop", &json!({ "type": "message_stop" }));
            let _ = sse.send(Bytes::from(md)).await;
            let _ = sse.send(Bytes::from(ms_ev)).await;
        });

        Ok(response)
    }
}

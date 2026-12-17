//! True real-time incremental HTTP/2 -> Axum SSE streaming for `/v1/chat/completions` and
//! `/v1/responses`, with thinking-phase keepalives, UTF-8-safe prefix-checked delta emission
//! (`A-017`), bounded downstream backpressure deadlines (`A-018`), terminal gRPC trailer
//! verification (`A-002`), Responses incremental/function-call/failure SSE events (`A-016`),
//! per-turn nonce tool holding (`G-01`), bounded streaming tool-drift recovery & mid-stream
//! splicing (`G-02`), and telemetry recording.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use axum::body::Body;
use axum::http::StatusCode;
use axum::response::Response;
use bytes::Bytes;
use serde_json::{Map, Value, json};
use tokio::sync::mpsc;

use crate::gateway::accounts::AccountManager;
use crate::gateway::api_auth::UsageCredit;
use crate::gateway::environment::EnvSnapshot;
use crate::gateway::error::GatewayFault;
use crate::gateway::generate_timeouts::ProgressDeadline;
use crate::gateway::pool::AccountPool;
use crate::gateway::provider::{
    CANDIDATE_FINISH_IDLE_TIMEOUT, OpenedCandidateStream, StreamOpenContext,
    TERMINAL_TRAILER_DRAIN_TIMEOUT, TurnExecutionError, UpstreamEndpoints, check_resolved_mode,
    execute_chat_turn, extract_grpc_message, extract_grpc_status, finalize_turn_result,
    map_grpc_status_with_message, mark_account_model_verified, open_h2_with_token_retry,
    open_streaming_candidate, prepare_chat_turn, record_account_turn_failure,
    record_account_turn_success, remaining_budget, resolve_post_text_idle_timeout,
    should_failover_fault,
};
use crate::gateway::state::{StateStore, TokenTally, random_hex};
pub(crate) use crate::gateway::streaming_format::OwnedActiveGuard;
use crate::gateway::streaming_format::{
    AbortTelemetryGuard, ChannelByteStream, SseSender, build_buffered_sse_response,
    compute_unsent_suffix, downgrade_backoff_delay, emit_chat_terminal_sse, emit_text_delta,
    format_chat_chunk, format_stream_error_event, next_chunk_or_disconnect,
    resolve_sse_keepalive_interval, resolve_sse_send_timeout, safe_tool_raw_prefix_end,
};
use crate::gateway::telemetry::{ModelInFlightGuard, RequestSample, TelemetryStore, now_iso};
use crate::openai::contract::{NormalizedChatRequest, ToolChoice};
use crate::openai::response::{
    UsageInclusion, format_responses_event, format_responses_terminal_sse,
};
use crate::openai::stop_filter::StopSequenceFilter;
use crate::openai::text_filter::StreamingTextFilter;
use crate::openai::thinking::ReasoningOutput;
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
const SSE_KEEPALIVE_FRAME: &[u8] = b": keepalive\n\n";

/// Starts a true streaming SSE response over HTTP/2 `ProcessQuery`.
/// Opens the upstream HTTP/2 stream under a single request deadline and validates initial
/// HTTP/gRPC status headers before committing HTTP `200 text/event-stream`.
#[expect(clippy::too_many_arguments, reason = "internal streaming pipeline")]
pub(crate) async fn start_streaming_chat_or_responses(
    route: String,
    telemetry_path: String,
    store_mu: Arc<Mutex<StateStore>>,
    accounts_mu: Arc<Mutex<AccountManager>>,
    telemetry_mu: Arc<Mutex<TelemetryStore>>,
    total_errors: Arc<AtomicU64>,
    pool: &AccountPool,
    endpoints: &UpstreamEndpoints,
    env: &EnvSnapshot,
    raw_body: Value,
    normalized: NormalizedChatRequest,
    forced_account_id: Option<&str>,
    active_guard: OwnedActiveGuard,
    credit: UsageCredit,
) -> Result<Response, TurnExecutionError> {
    let started = Instant::now();
    let usage_mode = if raw_body
        .get("stream_options")
        .and_then(|s| s.get("include_usage"))
        .and_then(Value::as_bool)
        .unwrap_or(false)
    {
        UsageInclusion::Include
    } else {
        UsageInclusion::Omit
    };
    if normalized.native_search || normalized.native_youtube {
        let _model_flight = ModelInFlightGuard::enter(
            Arc::clone(&telemetry_mu),
            normalized.model.id,
            forced_account_id.map(str::to_string),
        );
        let out = execute_chat_turn(
            &store_mu,
            &accounts_mu,
            Some(&telemetry_mu),
            pool,
            endpoints,
            env,
            &raw_body,
            &normalized,
            forced_account_id,
        )
        .await?;
        drop(active_guard);
        let elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
        if let Ok(mut telem) = telemetry_mu.lock() {
            for (from_id, to_id, reason) in &out.failover_events {
                telem.record_failover(from_id, to_id, reason, &out.request_id);
            }
            telem.record_request_with_metrics(
                RequestSample {
                    id: out.request_id.clone(),
                    at: now_iso(),
                    path: telemetry_path,
                    model: normalized.model.id.into(),
                    account_id: Some(out.account_id.clone()),
                    status: 200,
                    duration_ms: elapsed_ms,
                    error_code: None,
                },
                out.turn.output_bytes(),
                u64::try_from(out.attempts.saturating_sub(1)).unwrap_or(u64::MAX),
            );
        }
        let tokens = TokenTally::turn(&out.turn);
        credit.record(&store_mu, normalized.model.id, tokens);
        return build_buffered_sse_response(
            &route,
            normalized.model.mode_category,
            usage_mode,
            &out,
        )
        .map_err(|e| TurnExecutionError::new(e, out.request_id, out.attempts));
    }

    let prep = prepare_chat_turn(
        &store_mu,
        pool,
        endpoints,
        &raw_body,
        &normalized,
        forced_account_id,
    )?;
    let deadline = Instant::now() + prep.timeout;
    let post_text_idle = resolve_post_text_idle_timeout(env);
    let sse_send_timeout = resolve_sse_send_timeout(env);

    let selected_candidates: Vec<_> = prep
        .candidates
        .into_iter()
        .take(prep.max_accounts)
        .collect();
    let allow_native_tools = normalized.native_search || normalized.native_youtube;
    let open_ctx = StreamOpenContext {
        store_mu: &store_mu,
        accounts_mu: &accounts_mu,
        pool,
        profile: prep.profile.as_ref(),
        token_endpoint: &endpoints.token_endpoint,
        allow_insecure_test_downloads: endpoints.allow_insecure_test_downloads,
        rpc_url: &prep.rpc_url,
        wire_bytes: &prep.wire_bytes,
        base_user_text: &prep.base_user_text,
        media_items: &prep.media_items,
        mode_category: normalized.model.mode_category,
        thinking_level: normalized.thinking_level,
        allow_native_tools,
        deadline,
        env,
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
    } = match open_streaming_candidate(&open_ctx, &selected_candidates, 0, None).await {
        Ok(opened) => opened,
        Err((last_err, attempts, failover_events)) => {
            return Err(TurnExecutionError::new(last_err, prep.request_id, attempts)
                .with_failover_events(failover_events));
        }
    };
    let mut account_id = active_candidate.id.clone();
    let mut acct_slot = Some(account_slot);

    if !failover_events.is_empty() {
        let mut telem = match telemetry_mu.lock() {
            Ok(telemetry) => telemetry,
            Err(err) => {
                return Err(
                    TurnExecutionError::new(err.into(), prep.request_id, attempts)
                        .with_failover_events(failover_events),
                );
            }
        };
        for (from_id, to_id, reason) in &failover_events {
            telem.record_failover(from_id, to_id, reason, &prep.request_id);
        }
    }

    let request_id = prep.request_id;
    let (tx, rx) = mpsc::channel::<Result<Bytes, std::io::Error>>(32);
    let response = Response::builder()
        .status(StatusCode::OK)
        .header("Content-Type", "text/event-stream; charset=utf-8")
        .header("Cache-Control", "no-cache")
        .header("Connection", "keep-alive")
        .header("X-Accel-Buffering", "no")
        .header("X-Content-Type-Options", "nosniff")
        .header("Referrer-Policy", "no-referrer")
        .header("X-Frame-Options", "DENY")
        .header("X-Request-Id", request_id.as_str())
        .header("X-Native-Mode", normalized.model.mode_category.to_string())
        .header("X-Thinking-Level", normalized.thinking_level.to_string())
        .header("X-Gemini-Failover-Count", failover_events.len().to_string())
        .header("X-Gemini-Provider-Attempts", attempts.to_string())
        .body(Body::from_stream(ChannelByteStream(rx)))
        .map_err(|_| {
            TurnExecutionError::new(
                GatewayFault::new("INTERNAL_ERROR", 500),
                request_id.clone(),
                attempts,
            )
        })?;
    let sse = SseSender::new(tx, sse_send_timeout);
    let keepalive_interval = resolve_sse_keepalive_interval(env);
    let declared_schemas = prep.declared_schemas;
    let tool_nonce = prep.tool_nonce;
    let base_user_text = prep.base_user_text;
    let wire_bytes = prep.wire_bytes;
    let media_items = prep.media_items;
    let rpc_url = prep.rpc_url;
    let profile = prep.profile;
    let token_endpoint = endpoints.token_endpoint.clone();
    let allow_insecure_test_downloads = endpoints.allow_insecure_test_downloads;
    let pool_bg = pool.clone();
    let env_bg = env.clone();
    let prompt_chars = prep.prompt_chars;
    let downgrade_backoff_retries = prep.downgrade_backoff_retries;
    let generic_replies = prep.generic_replies;
    let mut progress = ProgressDeadline::new(prep.progress_budget);

    tokio::spawn(async move {
        let _active_slot = active_guard;
        let mut deadline = deadline;
        let mut model_flight = ModelInFlightGuard::enter(
            Arc::clone(&telemetry_mu),
            normalized.model.id,
            Some(account_id.clone()),
        );
        let mut abort_telem = AbortTelemetryGuard {
            telemetry_mu: Arc::clone(&telemetry_mu),
            total_errors: Arc::clone(&total_errors),
            request_id: request_id.clone(),
            path: telemetry_path.clone(),
            model: normalized.model.id.into(),
            account_id: account_id.clone(),
            started,
            recorded: false,
        };

        let include_usage = usage_mode == UsageInclusion::Include;
        let chat_id = format!("chatcmpl-{}", random_hex(12));
        let resp_id = format!("resp_{}", random_hex(12));
        let msg_item_id = format!("msg_{}", random_hex(12));
        let created = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_secs());
        let requested_effort = normalized.requested_reasoning_effort.clone();
        let native_search = normalized.native_search.then(|| json!({ "enabled": true }));
        let native_youtube = normalized
            .native_youtube
            .then(|| json!({ "enabled": true }));

        let is_chat = route != "responses";
        let can_stream_deltas = normalized.response_format.is_none();
        let hold_for_tools = !declared_schemas.is_empty();
        let mut resp_seq = 0u64;
        let mut resp_msg_opened = false;

        if is_chat {
            let role_evt = format_chat_chunk(
                &chat_id,
                created,
                normalized.echo_model(),
                requested_effort.as_deref(),
                None,
                None,
                json!({ "role": "assistant" }),
                Value::Null,
                include_usage,
            );
            if !sse.send(Bytes::from(role_evt)).await {
                return;
            }
        } else {
            let mut created_ev = Map::new();
            created_ev.insert(
                "response".into(),
                json!({
                    "id": resp_id,
                    "object": "response",
                    "created_at": created,
                    "status": "in_progress",
                    "error": Value::Null,
                    "incomplete_details": Value::Null,
                    "model": normalized.echo_model(),
                    "output": [],
                    "usage": Value::Null,
                    "parallel_tool_calls": normalized.parallel_tool_calls,
                }),
            );
            let evt = format_responses_event("response.created", &mut resp_seq, created_ev);
            if !sse.send(Bytes::from(evt)).await {
                return;
            }
        }

        let mut emitted_text = String::new();
        let mut any_thought_emitted = false;
        let mut latest_thought = String::new();
        let mut drift_retries = 0usize;
        let mut backoff_round = 0usize;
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
            let mut text_filter = StreamingTextFilter::new(can_stream_deltas);
            let mut stop_filter = StopSequenceFilter::new(&normalized.stop_sequences);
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
                    SSE_KEEPALIVE_FRAME,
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
                            stream_err = Some(GatewayFault::new("INVALID_NATIVE_RESPONSE", 502));
                            break;
                        };
                        for frame in &frames {
                            match decode_process_query_frame(frame) {
                                Ok(Some(decoded)) => {
                                    // A-020: capture mode/downgrade even on textless metadata frames.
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
                                    // G-04: emit incremental `reasoning_content` deltas during thinking phase.
                                    if !decoded.thoughts.is_empty() {
                                        let joined = decoded.thoughts.join("\n");
                                        if joined.len() > latest_thought.len() {
                                            latest_thought.clone_from(&joined);
                                        }
                                        if is_chat
                                            && !splice_mode
                                            && normalized.reasoning_output
                                                == ReasoningOutput::Return
                                            && let Some(td) = joined.strip_prefix(&attempt_thought)
                                            && !td.is_empty()
                                        {
                                            let evt = format_chat_chunk(
                                                &chat_id,
                                                created,
                                                normalized.echo_model(),
                                                requested_effort.as_deref(),
                                                None,
                                                None,
                                                json!({ "reasoning_content": td }),
                                                Value::Null,
                                                include_usage,
                                            );
                                            if !sse.send(Bytes::from(evt)).await {
                                                return;
                                            }
                                            attempt_thought = joined;
                                            any_thought_emitted = true;
                                        }
                                    }
                                    if let Some(t) = decoded.text {
                                        // A-022: enforce resolved mode / downgrade BEFORE emitting text deltas.
                                        if let Err(e) = check_resolved_mode(
                                            normalized.model.mode_category,
                                            resolved_mode,
                                            downgrade_reason,
                                        ) {
                                            stream_err = Some(e);
                                            break;
                                        }
                                        // G-02: abort built-in sandbox code_reference immediately when tools are active.
                                        if tool_nonce.is_some()
                                            && strip_builtin_code_exec_tail(&t).1
                                        {
                                            saw_code_exec = true;
                                            final_text = t;
                                            break;
                                        }
                                        final_text = t;
                                        // A-017: validate strict prefix continuity and incremental O(n) filtering.
                                        if can_stream_deltas && !prefix_broken && !splice_mode {
                                            if !final_text.starts_with(&raw_emitted) {
                                                prefix_broken = true;
                                            } else if final_text.len() > raw_emitted.len() {
                                                let tool_end = match tool_nonce.as_deref() {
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
                                                        hold_for_tools,
                                                    ),
                                                };
                                                // G-02: pre-commit hold when client tools are active prevents leaking short drift refusals.
                                                let ready_to_commit = (tool_nonce.is_none()
                                                    || !emitted_text.is_empty()
                                                    || tool_end >= PRE_COMMIT_TOOL_BUFFER_BYTES)
                                                    && !generic_replies
                                                        .holds(&emitted_text, &final_text);
                                                if ready_to_commit
                                                    && tool_end > raw_emitted.len()
                                                    && let Some(raw_prefix) =
                                                        final_text.get(..tool_end)
                                                {
                                                    match text_filter.advance(raw_prefix) {
                                                        Ok(clean_delta) => {
                                                            let new_raw_end =
                                                                text_filter.emitted_raw_end();
                                                            if new_raw_end > raw_emitted.len()
                                                                && let Some(em) =
                                                                    final_text.get(..new_raw_end)
                                                            {
                                                                raw_emitted.clear();
                                                                raw_emitted.push_str(em);
                                                            }
                                                            if !clean_delta.is_empty() {
                                                                let filtered =
                                                                    stop_filter.push(&clean_delta);
                                                                if !filtered.is_empty() {
                                                                    if !emit_text_delta(
                                                                        &sse,
                                                                        is_chat,
                                                                        &chat_id,
                                                                        &msg_item_id,
                                                                        created,
                                                                        normalized.echo_model(),
                                                                        requested_effort.as_deref(),
                                                                        include_usage,
                                                                        &mut resp_seq,
                                                                        &mut resp_msg_opened,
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
                        let thought_len = latest_thought.len();
                        progress.observe(
                            final_text.len(),
                            thought_len,
                            &mut deadline,
                            &mut h2_stream,
                        );
                        if stream_err.is_some() || completed || saw_code_exec || stop_matched {
                            break;
                        }
                        if !sse
                            .maybe_keepalive(keepalive_interval, SSE_KEEPALIVE_FRAME)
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
                        if !sse.send(Bytes::from_static(SSE_KEEPALIVE_FRAME)).await {
                            return;
                        }
                    }
                    Err(e) => {
                        stream_err = Some(e);
                        break;
                    }
                }
            }

            // A-020: trailing undecoded bytes at EOF indicate a truncated gRPC frame.
            if stream_err.is_none() && hit_eof && !buf.is_empty() && !saw_code_exec && !stop_matched
            {
                stream_err = Some(GatewayFault::new("INVALID_NATIVE_RESPONSE", 502));
            }

            // A-002: drain bounded terminal trailers on both EOF and explicit f1003.f2 completion.
            if stream_err.is_none() && !saw_code_exec && !stop_matched {
                let trailer_res = if hit_eof {
                    h2_stream.trailers().await
                } else if completed {
                    h2_stream
                        .drain_terminal_trailers(TERMINAL_TRAILER_DRAIN_TIMEOUT)
                        .await
                } else {
                    Ok(None)
                };
                match trailer_res {
                    Ok(trailers) => {
                        if let Some(code) =
                            extract_grpc_status(&h2_stream.headers, trailers.as_ref())
                            && code != 0
                        {
                            let msg = extract_grpc_message(&h2_stream.headers, trailers.as_ref());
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
                    normalized.model.mode_category,
                    resolved_mode,
                    downgrade_reason,
                )
            {
                stream_err = Some(e);
            }

            // A-009: an empty or canned generic answer is an upstream failure, not content.
            if stream_err.is_none() && !saw_code_exec {
                let telem = Some(telemetry_mu.as_ref());
                stream_err = generic_replies.finished_text_fault(&final_text, &account_id, telem);
            }

            // G-02: streaming tool-drift recovery (early silent retry OR mid-stream tool splice).
            if stream_err.is_none()
                && let Some(ref nonce) = tool_nonce
            {
                let (clean_prefix, has_exec) = strip_builtin_code_exec_tail(&final_text);
                let preview_calls = extract_nonce_tool_calls(
                    clean_prefix,
                    nonce,
                    &declared_schemas,
                    &ToolChoice::Auto,
                    normalized.parallel_tool_calls,
                )
                .is_ok_and(|o| !o.tool_calls.is_empty());
                if let Some(drift_reason) = detect_tool_drift_reason(&ToolDriftCheck {
                    clean_text: clean_prefix,
                    saw_code_exec: saw_code_exec || has_exec,
                    has_valid_calls: preview_calls,
                    has_tools: true,
                    tool_choice: &normalized.tool_choice,
                }) {
                    let can_retry = drift_retries < 2
                        && (emitted_text.is_empty()
                            || drift_reason == ToolDriftReason::BuiltinCodeExec);
                    if can_retry && remaining_budget(deadline).is_ok() {
                        if !sse
                            .maybe_keepalive(keepalive_interval, SSE_KEEPALIVE_FRAME)
                            .await
                        {
                            return;
                        }
                        let Ok(budget) = remaining_budget(deadline) else {
                            stream_err = Some(GatewayFault::new("NATIVE_TURN_TIMEOUT", 504));
                            break;
                        };
                        let retry_prompt = if emitted_text.is_empty() {
                            build_tool_drift_retry_prompt(&base_user_text, nonce, drift_reason)
                        } else {
                            splice_mode = true;
                            build_midstream_tool_splice_prompt(
                                &base_user_text,
                                &emitted_text,
                                nonce,
                            )
                        };
                        if let Ok(rebuilt) = build_turn_wire(&TurnWireOptions {
                            user_text: retry_prompt,
                            system_text: None,
                            images: uploaded_media.clone(),
                            mode_category: normalized.model.mode_category,
                            thinking_level: normalized.thinking_level,
                            temporary_chat: !normalized.native_youtube,
                            allow_native_tools: normalized.native_search
                                || normalized.native_youtube,
                            image_generation: false,
                        }) {
                            match open_h2_with_token_retry(
                                &accounts_mu,
                                profile.as_ref(),
                                &active_candidate,
                                &token_endpoint,
                                &rpc_url,
                                &rebuilt,
                                budget,
                                &env_bg,
                            )
                            .await
                            {
                                Ok(new_stream) => {
                                    drift_retries += 1;
                                    h2_stream = new_stream;
                                    continue;
                                }
                                Err(e) => {
                                    stream_err = Some(e);
                                }
                            }
                        }
                    } else if drift_reason == ToolDriftReason::BuiltinCodeExec {
                        stream_err = Some(GatewayFault::new("TOOL_PROTOCOL_DRIFT", 502));
                    }
                }
            }
            if let Some(ref err) = stream_err
                && emitted_text.is_empty()
                && !any_thought_emitted
            {
                if sse.is_closed() {
                    return;
                }
                let retryable = should_failover_fault(&pool_bg.policy, err);
                let has_alt = retryable && candidate_idx + 1 < selected_candidates.len();
                if has_alt {
                    record_account_turn_failure(&store_mu, &accounts_mu, &account_id, err);
                    let prev_id = account_id.clone();
                    let prev_code = err.code.clone();
                    acct_slot = None;
                    let retry_ctx = StreamOpenContext {
                        store_mu: &store_mu,
                        accounts_mu: &accounts_mu,
                        pool: &pool_bg,
                        profile: profile.as_ref(),
                        token_endpoint: &token_endpoint,
                        allow_insecure_test_downloads,
                        rpc_url: &rpc_url,
                        wire_bytes: &wire_bytes,
                        base_user_text: &base_user_text,
                        media_items: &media_items,
                        mode_category: normalized.model.mode_category,
                        thinking_level: normalized.thinking_level,
                        allow_native_tools,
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
                                    telem.record_failover(from_id, to_id, reason, &request_id);
                                }
                            }
                            candidate_idx = next.candidate_idx;
                            active_candidate = next.candidate;
                            account_id = active_candidate.id.clone();
                            model_flight.set_account(account_id.clone());
                            abort_telem.account_id.clone_from(&account_id);
                            h2_stream = next.stream;
                            uploaded_media = next.uploaded_media;
                            used_cached_keys = next.used_cached_keys;
                            acct_slot = Some(next.account_slot);
                            drift_retries = 0;
                            backoff_round = 0;
                            continue;
                        }
                        Err((final_err, _, fo_events)) => {
                            if let Ok(mut telem) = telemetry_mu.lock() {
                                for (from_id, to_id, reason) in &fo_events {
                                    telem.record_failover(from_id, to_id, reason, &request_id);
                                }
                            }
                            stream_err = Some(final_err);
                            failure_recorded = true;
                            break;
                        }
                    }
                }
                // Single-account downgrade backoff parity with non-streaming (`A-013`, `A-023`).
                if err.code == "NATIVE_QUOTA_INSUFFICIENT"
                    && let Some(wait) =
                        downgrade_backoff_delay(backoff_round, downgrade_backoff_retries, deadline)
                {
                    record_account_turn_failure(&store_mu, &accounts_mu, &account_id, err);
                    if !sse
                        .sleep_or_disconnect(wait, keepalive_interval, SSE_KEEPALIVE_FRAME)
                        .await
                    {
                        return;
                    }
                    if !sse
                        .maybe_keepalive(keepalive_interval, SSE_KEEPALIVE_FRAME)
                        .await
                    {
                        return;
                    }
                    if let Ok(budget) = remaining_budget(deadline)
                        && let Ok(reopened) = open_h2_with_token_retry(
                            &accounts_mu,
                            profile.as_ref(),
                            &active_candidate,
                            &token_endpoint,
                            &rpc_url,
                            &wire_bytes,
                            budget,
                            &env_bg,
                        )
                        .await
                    {
                        backoff_round += 1;
                        h2_stream = reopened;
                        continue;
                    }
                }
            }
            break;
        }
        drop(acct_slot);

        let elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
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
                &declared_schemas,
                tool_nonce.as_deref(),
                &normalized,
                prompt_chars,
            )
            .map(|mut turn| {
                // In mid-stream splice mode, visible prose was already streamed before the retry;
                // preserve `emitted_text` as the turn's message content without duplicating it.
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
        // A-009 / A-029: only mark model verified when explicitly completed (not purely idle timeout).
        if result.is_ok() && completed && !idle_completed && !final_text.is_empty() {
            mark_account_model_verified(
                &store_mu,
                &accounts_mu,
                Some(&telemetry_mu),
                &account_id,
                normalized.model.id,
            );
        }
        // The response is already committed. Telemetry must not truncate the stream.
        abort_telem.recorded = true;
        let out_bytes = result
            .as_ref()
            .map_or(0, crate::openai::response::TurnResult::output_bytes);
        let total_retries = u64::try_from(
            attempts
                .saturating_sub(1)
                .saturating_add(drift_retries)
                .saturating_add(backoff_round),
        )
        .unwrap_or(u64::MAX);
        match telemetry_mu.lock() {
            Ok(mut telemetry) => telemetry.record_request_with_metrics(
                RequestSample {
                    id: request_id,
                    at: now_iso(),
                    path: telemetry_path,
                    model: normalized.model.id.into(),
                    account_id: Some(account_id),
                    status: result
                        .as_ref()
                        .map_or_else(GatewayFault::http_status, |_| 200),
                    duration_ms: elapsed_ms,
                    error_code: result.as_ref().err().map(|err| err.code.clone()),
                },
                out_bytes,
                total_retries,
            ),
            Err(_) => eprintln!("stream.telemetry_unavailable"),
        }
        if let Ok(turn) = &result {
            let tokens = TokenTally::turn(turn);
            credit.record(&store_mu, normalized.model.id, tokens);
        }

        let mut turn = match result {
            Ok(turn) => turn,
            Err(err) => {
                total_errors.fetch_add(1, Ordering::Relaxed);
                let err_payload = format_stream_error_event(
                    is_chat,
                    &resp_id,
                    created,
                    normalized.echo_model(),
                    normalized.parallel_tool_calls,
                    &err,
                    &mut resp_seq,
                );
                sse.send(Bytes::from(err_payload)).await;
                return;
            }
        };

        if !is_chat {
            turn.id = resp_id.clone();
            turn.message_item_id = Some(msg_item_id.clone());
            let unsent = compute_unsent_suffix(&turn.content, &emitted_text);
            for frame in format_responses_terminal_sse(
                &turn,
                &msg_item_id,
                resp_msg_opened,
                unsent,
                &mut resp_seq,
            ) {
                if !sse.send(Bytes::from(frame)).await {
                    return;
                }
            }
            return;
        }

        emit_chat_terminal_sse(
            &sse,
            &chat_id,
            created,
            normalized.echo_model(),
            requested_effort.as_deref(),
            native_search.as_ref(),
            native_youtube.as_ref(),
            include_usage,
            can_stream_deltas,
            &emitted_text,
            &turn,
        )
        .await;
    });

    Ok(response)
}

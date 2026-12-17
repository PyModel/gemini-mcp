//! Unified real-time HTTP/2 -> Axum SSE streaming engine shared across all four gateway
//! protocols (`OpenAI` Chat Completions, `OpenAI` Responses, Anthropic Messages, and
//! Gemini / Vertex AI SSE).
//!
//! Consolidating the four protocol loops into one engine guarantees parity for:
//! - Thinking-phase & held-tool keepalives and immediate client-disconnect cancellation
//! - Incremental `ThoughtAccumulator` deltas (cumulative, multi-block, and live status thoughts)
//! - O(n) streaming text filtering, precomputed nonce tags, and zero-allocation code-exec guards
//! - Truncated trailing gRPC frame detection, bounded terminal trailer verification (`A-002`),
//!   and zero wasted trailer-drain wait after idle completion
//! - Mid-stream tool-drift recovery / splicing (`G-02`), account failover, cached-blob eviction,
//!   and single-account downgrade backoff (`A-013`, `A-023`).

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use serde_json::Value;
use url::Url;

use crate::gateway::accounts::AccountManager;
use crate::gateway::api_auth::UsageCredit;
use crate::gateway::environment::EnvSnapshot;
use crate::gateway::error::GatewayFault;
use crate::gateway::generate_timeouts::ProgressDeadline;
use crate::gateway::generic_replies::GenericReplies;
use crate::gateway::media_upload::ExtractedMediaItem;
use crate::gateway::pool::AccountPool;
use crate::gateway::provider::{
    CANDIDATE_FINISH_IDLE_TIMEOUT, CandidateAccount, OpenedCandidateStream, StreamOpenContext,
    TERMINAL_TRAILER_DRAIN_TIMEOUT, check_resolved_mode, extract_grpc_message, extract_grpc_status,
    finalize_turn_result, map_grpc_status_with_message, mark_account_model_verified,
    open_h2_with_token_retry_bytes, open_streaming_candidate, record_account_turn_failure,
    record_account_turn_success, remaining_budget, should_failover_fault,
};
use crate::gateway::state::StateStore;
use crate::gateway::streaming_format::{
    AbortTelemetryGuard, OwnedActiveGuard, SseSender, ThoughtAccumulator, downgrade_backoff_delay,
    next_chunk_or_disconnect, safe_tool_raw_prefix_end,
};
pub(crate) use crate::gateway::streaming_protocol::StreamProtocol;
use crate::gateway::telemetry::{ModelInFlightGuard, RequestSample, TelemetryStore, now_iso};
use crate::openai::contract::{NormalizedChatRequest, ToolChoice};
use crate::openai::response::TurnResult;
use crate::openai::stop_filter::StopSequenceFilter;
use crate::openai::text_filter::StreamingTextFilter;
use crate::openai::tool_nonce::{
    MAX_CODE_EXEC_MARKER_BYTES, ToolDriftCheck, ToolDriftReason,
    build_midstream_tool_splice_prompt, build_tool_drift_retry_prompt,
    contains_builtin_code_exec_from, detect_tool_drift_reason, extract_nonce_tool_calls,
    safe_tool_raw_prefix_end_with_open_tag, strip_builtin_code_exec_tail, tool_nonce_tags,
};
use crate::wire::oauth::OAuthProfile;
use crate::wire::protobuf::MAX_MESSAGE_BYTES;
use crate::wire::robin::{
    TurnWireOptions, build_turn_wire, decode_grpc_frames_bytes, decode_process_query_frame,
};
use crate::wire::transport::H2ChunkPoll;

const PRE_COMMIT_TOOL_BUFFER_BYTES: usize = 320;

pub(crate) struct StreamEngineContext {
    pub request_id: String,
    pub telemetry_path: String,
    pub store_mu: Arc<Mutex<StateStore>>,
    pub accounts_mu: Arc<Mutex<AccountManager>>,
    pub telemetry_mu: Arc<Mutex<TelemetryStore>>,
    pub total_errors: Arc<AtomicU64>,
    pub pool: AccountPool,
    pub token_endpoint: String,
    pub allow_insecure_test_downloads: bool,
    pub env: EnvSnapshot,
    pub started: Instant,
    pub deadline: Instant,
    pub progress_budget: Option<Duration>,
    pub generic_replies: GenericReplies,
    pub credit: UsageCredit,
    pub post_text_idle: Duration,
    pub keepalive_interval: Duration,
    pub sse: SseSender,
    pub active_guard: OwnedActiveGuard,
    pub normalized: NormalizedChatRequest,
    pub declared_schemas: BTreeMap<String, Value>,
    pub tool_nonce: Option<String>,
    pub base_user_text: String,
    pub wire_bytes: Bytes,
    pub media_items: Vec<ExtractedMediaItem>,
    pub rpc_url: Url,
    pub profile: Option<OAuthProfile>,
    pub prompt_chars: usize,
    pub downgrade_backoff_retries: u64,
    pub selected_candidates: Vec<CandidateAccount>,
    pub opened: OpenedCandidateStream,
    pub allow_native_tools: bool,
    pub temporary_chat: bool,
}

pub(crate) fn spawn_streaming_engine(ctx: StreamEngineContext, mut protocol: StreamProtocol) {
    tokio::spawn(async move {
        let _active_slot = ctx.active_guard;
        let StreamEngineContext {
            request_id,
            telemetry_path,
            store_mu,
            accounts_mu,
            telemetry_mu,
            total_errors,
            pool: pool_bg,
            token_endpoint,
            allow_insecure_test_downloads,
            env: env_bg,
            started,
            deadline,
            progress_budget,
            generic_replies,
            credit,
            post_text_idle,
            keepalive_interval,
            sse,
            normalized,
            declared_schemas,
            tool_nonce,
            base_user_text,
            wire_bytes,
            media_items,
            rpc_url,
            profile,
            prompt_chars,
            downgrade_backoff_retries,
            selected_candidates,
            opened,
            allow_native_tools,
            temporary_chat,
            ..
        } = ctx;

        let OpenedCandidateStream {
            mut candidate_idx,
            candidate: mut active_candidate,
            stream: mut h2_stream,
            mut uploaded_media,
            mut used_cached_keys,
            account_slot,
            attempts,
            ..
        } = opened;
        let mut account_id = active_candidate.id.clone();
        let mut acct_slot = Some(account_slot);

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

        let (mut deadline, mut progress) = (deadline, ProgressDeadline::new(progress_budget));
        let keepalive_frame = protocol.keepalive_frame();
        if !protocol.emit_prelude(&sse).await {
            return;
        }

        let can_stream_deltas = normalized.response_format.is_none();
        let hold_for_tools = !declared_schemas.is_empty();
        let nonce_open_tag = tool_nonce.as_deref().map(|n| tool_nonce_tags(n).0);
        let mut emitted_text = String::new();
        let mut any_thought_emitted = false;
        let mut thought_acc = ThoughtAccumulator::new();
        let mut drift_retries = 0usize;
        let mut backoff_round = 0usize;
        let mut splice_mode = false;
        let mut final_text;
        let mut completed;
        let mut idle_completed;
        let mut stream_err: Option<GatewayFault>;
        let mut failure_recorded = false;

        loop {
            let mut buf = BytesMut::new();
            final_text = String::new();
            if !splice_mode {
                thought_acc.reset();
            }
            let mut raw_emitted = String::new();
            let mut text_filter = StreamingTextFilter::new(can_stream_deltas);
            let mut stop_filter = StopSequenceFilter::new(&normalized.stop_sequences);
            let mut stop_matched = false;
            let mut prefix_broken = false;
            let mut code_exec_checked_len = 0usize;
            completed = false;
            let mut candidate_finished = false;
            idle_completed = false;
            let mut exited_via_idle = false;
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
                    keepalive_frame,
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
                        let Ok(frames) = decode_grpc_frames_bytes(&mut buf) else {
                            stream_err = Some(GatewayFault::new("INVALID_NATIVE_RESPONSE", 502));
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
                                    // G-04: emit incremental thought deltas without dropping non-prefix blocks
                                    // and never emit new thinking blocks during mid-stream tool splice.
                                    if !decoded.thoughts.is_empty()
                                        && !splice_mode
                                        && let Some(td) = thought_acc.push(&decoded.thoughts)
                                        && protocol.emits_thoughts()
                                    {
                                        if !protocol.emit_thought_delta(&sse, &td).await {
                                            return;
                                        }
                                        any_thought_emitted = true;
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
                                        if tool_nonce.is_some() {
                                            let scan_from = if t.len() >= code_exec_checked_len {
                                                code_exec_checked_len
                                                    .saturating_sub(MAX_CODE_EXEC_MARKER_BYTES)
                                            } else {
                                                0
                                            };
                                            if contains_builtin_code_exec_from(&t, scan_from) {
                                                saw_code_exec = true;
                                                final_text = t;
                                                break;
                                            }
                                            code_exec_checked_len = t.len();
                                        }
                                        final_text = t;
                                        // A-017: validate strict prefix continuity and incremental O(n) filtering.
                                        if can_stream_deltas && !prefix_broken && !splice_mode {
                                            if !final_text.starts_with(&raw_emitted) {
                                                prefix_broken = true;
                                            } else if final_text.len() > raw_emitted.len() {
                                                let tool_end = match nonce_open_tag.as_deref() {
                                                    Some(open_tag) if hold_for_tools => {
                                                        safe_tool_raw_prefix_end_with_open_tag(
                                                            &final_text,
                                                            raw_emitted.len(),
                                                            open_tag,
                                                        )
                                                    }
                                                    _ => safe_tool_raw_prefix_end(
                                                        &final_text,
                                                        raw_emitted.len(),
                                                        hold_for_tools
                                                            && protocol.hold_legacy_tool_fences(),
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
                                                                && let Some(added) = final_text.get(
                                                                    raw_emitted.len()..new_raw_end,
                                                                )
                                                            {
                                                                raw_emitted.push_str(added);
                                                            }
                                                            if !clean_delta.is_empty() {
                                                                let filtered =
                                                                    stop_filter.push(&clean_delta);
                                                                if !filtered.is_empty() {
                                                                    if !protocol
                                                                        .emit_text_delta(
                                                                            &sse, &filtered,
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
                        progress.observe(
                            final_text.len(),
                            thought_acc.as_str().len(),
                            &mut deadline,
                            &mut h2_stream,
                        );
                        if stream_err.is_some() || completed || saw_code_exec || stop_matched {
                            break;
                        }
                        if !sse
                            .maybe_keepalive(keepalive_interval, keepalive_frame)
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
                            exited_via_idle = true;
                            if !candidate_finished {
                                idle_completed = true;
                            }
                            break;
                        }
                        if !sse.send(Bytes::from_static(keepalive_frame)).await {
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

            // A-002 + O5: drain bounded terminal trailers on EOF and explicit completion frames,
            // without burning another 1.5s when the loop already timed out idle.
            if stream_err.is_none() && !saw_code_exec && !stop_matched {
                let trailer_res = if hit_eof {
                    h2_stream.trailers().await
                } else if completed && !exited_via_idle {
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
                stream_err =
                    generic_replies.finished_text_fault(&final_text, Some(telemetry_mu.as_ref()));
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
                            .maybe_keepalive(keepalive_interval, keepalive_frame)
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
                            temporary_chat,
                            allow_native_tools,
                            image_generation: false,
                        }) {
                            match open_h2_with_token_retry_bytes(
                                &accounts_mu,
                                profile.as_ref(),
                                &active_candidate,
                                &token_endpoint,
                                &rpc_url,
                                Bytes::from(rebuilt),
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
                && protocol.can_failover_before_output()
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
                        wire_bytes: wire_bytes.clone(),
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
                        .sleep_or_disconnect(wait, keepalive_interval, keepalive_frame)
                        .await
                    {
                        return;
                    }
                    if !sse
                        .maybe_keepalive(keepalive_interval, keepalive_frame)
                        .await
                    {
                        return;
                    }
                    if let Ok(budget) = remaining_budget(deadline)
                        && let Ok(reopened) = open_h2_with_token_retry_bytes(
                            &accounts_mu,
                            profile.as_ref(),
                            &active_candidate,
                            &token_endpoint,
                            &rpc_url,
                            wire_bytes.clone(),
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
                (!thought_acc.is_empty()).then_some(thought_acc.as_str()),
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
        let out_bytes = result.as_ref().map_or(0, TurnResult::output_bytes);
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

        if let Ok(ref turn) = result {
            let tokens = protocol.tokens(turn);
            credit.record(&store_mu, normalized.model.id, tokens);
        }

        match result {
            Ok(turn) => {
                protocol
                    .emit_terminal(&sse, turn, &emitted_text, can_stream_deltas)
                    .await;
            }
            Err(err) => {
                total_errors.fetch_add(1, Ordering::Relaxed);
                protocol.emit_error(&sse, &err).await;
            }
        }
    });
}

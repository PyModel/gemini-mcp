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

use std::sync::Arc;

use bytes::{Bytes, BytesMut};

use crate::gateway::error::GatewayFault;
use crate::gateway::generate_timeouts::ProgressDeadline;
use crate::gateway::output_verify::holds_async_deep_think_prefix;
use crate::gateway::provider::{
    CANDIDATE_FINISH_IDLE_TIMEOUT, OpenedCandidateStream, OutputVerifyInput, StreamOpenContext,
    StreamOpenFailure, TERMINAL_TRAILER_DRAIN_TIMEOUT, TurnWireBudget, extract_grpc_message,
    extract_grpc_status_strict, finalize_turn_result, map_grpc_status_with_message,
    open_streaming_candidate, record_account_turn_failure, remaining_budget, should_failover_fault,
    verify_native_output,
};
use crate::gateway::streaming_format::{
    AbortTelemetryGuard, ThoughtAccumulator, next_chunk_or_disconnect, safe_tool_raw_prefix_end,
};
use crate::gateway::streaming_protocol::DeltaEmit;
pub(crate) use crate::gateway::streaming_protocol::{StreamEngineContext, StreamProtocol};
use crate::gateway::telemetry::ModelInFlightGuard;
use crate::gateway::transport_recovery::{
    StreamReopenCtx, active_candidate_wire, can_deliver_verified_partial,
    combine_continuation_text, is_transient_transport_fault, pre_output_reopen_plan,
    refreshed_attempt_deadline, reopen_stream_with_prompt, reopen_stream_with_retry_budget,
    resolve_continuation_view, salvage_or_verify_output, try_reopen_continuation,
};
use crate::gateway::turn_finalize::record_completed_turn_account;
use crate::openai::contract::ToolChoice;
use crate::openai::stop_filter::StopSequenceFilter;
use crate::openai::text_filter::StreamingTextFilter;
use crate::openai::tool_nonce::{
    MAX_CODE_EXEC_MARKER_BYTES, ToolDriftCheck, ToolDriftReason,
    build_midstream_tool_splice_prompt, build_tool_drift_retry_prompt,
    contains_builtin_code_exec_from, detect_tool_drift_reason, extract_nonce_tool_calls,
    safe_tool_raw_prefix_end_with_open_tag, strip_builtin_code_exec_tail, tool_nonce_tags,
};
use crate::openai::tool_repair::{
    build_tool_malformed_retry_prompt, has_unclosed_tool_envelope, is_recoverable_tool_fault,
};
use crate::wire::protobuf::MAX_MESSAGE_BYTES;
use crate::wire::robin::{decode_grpc_frames_bytes, decode_process_query_frame};
use crate::wire::transport::H2ChunkPoll;

const PRE_COMMIT_TOOL_BUFFER_BYTES: usize = 320;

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
            progress_ceiling,
            grpc_timeout,
            generic_replies,
            credit,
            post_text_idle,
            keepalive_interval,
            sse,
            normalized,
            declared_schemas,
            tool_nonce,
            base_user_text,
            current_user_text,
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
            mut retained,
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
            sse_timed_out: sse.timed_out_flag(),
            stream_aborted: Some(sse.aborted_flag()),
            stream: Some(true),
            ttfb_ms: None,
            key_id: credit.key_id().map(Box::from),
            recorded: false,
        };
        let mut ttfb_ms: Option<u64> = None;

        let (mut deadline, mut progress) = (
            deadline,
            ProgressDeadline::with_ceiling(Some(progress_budget), Some(progress_ceiling)),
        );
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
        let mut transport_retries = 0usize;
        let mut continuation_retries = 0usize;
        let mut splice_mode = false;
        let mut suppress_retry_thoughts = false;
        let mut continuation_prefix: Option<String> = None;
        let mut continuation_overlap: Option<usize> = None;
        let mut partial_fallback = false;
        let mut final_text;
        let mut completed;
        let mut idle_completed;
        let mut stream_err: Option<GatewayFault>;
        let mut failure_recorded;

        loop {
            let mut buf = BytesMut::new();
            final_text = String::new();
            if !splice_mode && !suppress_retry_thoughts {
                thought_acc.reset();
            }
            let mut raw_emitted = String::new();
            let mut text_filter = StreamingTextFilter::new(can_stream_deltas);
            let mut stop_filter = StopSequenceFilter::new(&normalized.stop_sequences);
            if let Some(ref prefix) = continuation_prefix {
                stop_filter.seed_boundary_tail(prefix);
            }
            let mut stop_matched = false;
            let mut prefix_broken = false;
            let mut code_exec_checked_len = 0usize;
            completed = false;
            let mut candidate_finished = false;
            idle_completed = false;
            let mut exited_via_idle = false;
            let mut saw_code_exec = false;
            let mut downgrade_reason = None;
            let mut fallback = None;
            let mut attribution: Option<String> = None;
            let mut refused = false;
            let mut resolved_mode = None;
            let mut wire_budget = TurnWireBudget::default();
            stream_err = None;
            failure_recorded = false;
            let mut hit_eof = false;

            loop {
                let tool_open = hold_for_tools
                    && has_unclosed_tool_envelope(&final_text, tool_nonce.as_deref());
                let idle = if tool_open {
                    keepalive_interval
                } else if candidate_finished && !final_text.is_empty() {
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
                        if let Err(e) = wire_budget.observe_chunk(chunk.len()) {
                            stream_err = Some(e);
                            break;
                        }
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
                            if let Err(e) = wire_budget.observe_frame(frame.len()) {
                                stream_err = Some(e);
                                break;
                            }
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
                                    if decoded.fallback.is_some() {
                                        fallback = decoded.fallback;
                                    }
                                    if decoded.refused {
                                        refused = true;
                                    }
                                    let frame_resolved = decoded
                                        .resolved_mode_category
                                        .is_some_and(|m| m != 0)
                                        || decoded.text.as_deref().is_some_and(|t| !t.is_empty())
                                        || decoded.completed;
                                    if frame_resolved
                                        && let Some(ref attr) = decoded.attribution
                                        && !attr.is_empty()
                                    {
                                        attribution = Some(attr.clone());
                                    }
                                    if decoded.completed {
                                        completed = true;
                                    }
                                    if decoded.candidate_finished {
                                        candidate_finished = true;
                                    }
                                    if (refused
                                        || !decoded.thoughts.is_empty()
                                        || decoded.text.is_some())
                                        && let Err(e) = verify_native_output(&OutputVerifyInput {
                                            requested_mode: normalized.model.mode_category,
                                            resolved_mode,
                                            fallback,
                                            downgrade_reason,
                                            attribution: attribution.as_deref(),
                                            text: decoded.text.as_deref().unwrap_or(""),
                                            refused,
                                        })
                                    {
                                        stream_err = Some(e);
                                        break;
                                    }
                                    // G-04: emit incremental thought deltas without dropping non-prefix blocks
                                    // and never emit new thinking blocks during mid-stream tool splice.
                                    if !decoded.thoughts.is_empty()
                                        && !splice_mode
                                        && !suppress_retry_thoughts
                                        && let Some(td) = thought_acc.push(&decoded.thoughts)
                                        && protocol.emits_thoughts()
                                    {
                                        match protocol.emit_thought_delta(&sse, &td).await {
                                            DeltaEmit::Emitted => {
                                                if ttfb_ms.is_none() {
                                                    let ms = u64::try_from(
                                                        started.elapsed().as_millis(),
                                                    )
                                                    .unwrap_or(u64::MAX);
                                                    ttfb_ms = Some(ms);
                                                    abort_telem.ttfb_ms = Some(ms);
                                                }
                                                any_thought_emitted = true;
                                            }
                                            DeltaEmit::Skipped => {}
                                            DeltaEmit::Failed => return,
                                        }
                                    }
                                    if let Some(t) = decoded.text {
                                        if let Err(e) = TurnWireBudget::check_output_len(t.len()) {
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
                                            let stream_view = resolve_continuation_view(
                                                continuation_prefix.as_deref(),
                                                &mut continuation_overlap,
                                                &final_text,
                                            );
                                            if !stream_view.starts_with(&raw_emitted) {
                                                prefix_broken = true;
                                            } else if stream_view.len() > raw_emitted.len() {
                                                let tool_end = match nonce_open_tag.as_deref() {
                                                    Some(open_tag) if hold_for_tools => {
                                                        safe_tool_raw_prefix_end_with_open_tag(
                                                            stream_view,
                                                            raw_emitted.len(),
                                                            open_tag,
                                                        )
                                                    }
                                                    _ => safe_tool_raw_prefix_end(
                                                        stream_view,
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
                                                        .holds(&emitted_text, stream_view)
                                                    && !holds_async_deep_think_prefix(
                                                        &emitted_text,
                                                        stream_view,
                                                    );
                                                if ready_to_commit
                                                    && tool_end > raw_emitted.len()
                                                    && let Some(raw_prefix) =
                                                        stream_view.get(..tool_end)
                                                {
                                                    match text_filter.advance(raw_prefix) {
                                                        Ok(clean_delta) => {
                                                            let new_raw_end =
                                                                text_filter.emitted_raw_end();
                                                            if new_raw_end > raw_emitted.len()
                                                                && let Some(added) = stream_view
                                                                    .get(
                                                                        raw_emitted.len()
                                                                            ..new_raw_end,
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
                                                                    if ttfb_ms.is_none() {
                                                                        let ms = u64::try_from(
                                                                            started
                                                                                .elapsed()
                                                                                .as_millis(),
                                                                        )
                                                                        .unwrap_or(u64::MAX);
                                                                        ttfb_ms = Some(ms);
                                                                        abort_telem.ttfb_ms =
                                                                            Some(ms);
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
                        let tool_open = hold_for_tools
                            && has_unclosed_tool_envelope(&final_text, tool_nonce.as_deref());
                        if !final_text.is_empty() && !tool_open {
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
                        match extract_grpc_status_strict(&h2_stream.headers, trailers.as_ref()) {
                            Ok(Some(code)) if code != 0 => {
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
                            }
                            Ok(_) => {
                                if hit_eof && candidate_finished && !final_text.is_empty() {
                                    completed = true;
                                }
                            }
                            Err(e) => stream_err = Some(e),
                        }
                    }
                    Err(e) => stream_err = Some(e),
                }
            }

            let tool_open =
                hold_for_tools && has_unclosed_tool_envelope(&final_text, tool_nonce.as_deref());
            let verify_in = OutputVerifyInput {
                requested_mode: normalized.model.mode_category,
                resolved_mode,
                fallback,
                downgrade_reason,
                attribution: attribution.as_deref(),
                text: &final_text,
                refused,
            };
            salvage_or_verify_output(
                &mut stream_err,
                &mut completed,
                candidate_finished,
                tool_open,
                &verify_in,
                &generic_replies,
                &current_user_text,
            );

            // A-009: an empty or canned generic answer is an upstream failure, not content.
            if stream_err.is_none() && !saw_code_exec {
                stream_err = generic_replies.finished_text_fault_for_prompt(
                    &final_text,
                    Some(&current_user_text),
                    Some(telemetry_mu.as_ref()),
                );
            }

            let reopen_ctx = StreamReopenCtx {
                sse: &sse,
                keepalive_interval,
                keepalive_frame,
                accounts_mu: &accounts_mu,
                profile: profile.as_ref(),
                token_endpoint: &token_endpoint,
                rpc_url: &rpc_url,
                grpc_timeout,
                env: &env_bg,
            };

            // G-02 / S1: streaming tool-drift and malformed tool-call recovery (silent retry or splice).
            if stream_err.is_none()
                && let Some(ref nonce) = tool_nonce
            {
                let (clean_prefix, has_exec) = strip_builtin_code_exec_tail(&final_text);
                let mut retry_prompt: Option<(String, bool)> = None;
                match extract_nonce_tool_calls(
                    clean_prefix,
                    nonce,
                    &declared_schemas,
                    &ToolChoice::Auto,
                    normalized.parallel_tool_calls,
                ) {
                    Ok(ext) => {
                        let wrong_forced_tool = !ext.tool_calls.is_empty()
                            && crate::openai::contract_compat::tool_choice_violated(
                                &normalized.tool_choice,
                                &ext.tool_calls,
                                false,
                            );
                        if wrong_forced_tool {
                            let choice_err = GatewayFault::new("TOOL_CHOICE_VIOLATION", 502)
                                .with_tool_protocol_reason("tool_choice_violation");
                            if drift_retries < 2 && remaining_budget(deadline).is_ok() {
                                let p = build_tool_malformed_retry_prompt(
                                    &base_user_text,
                                    nonce,
                                    &choice_err,
                                    (!emitted_text.is_empty()).then_some(emitted_text.as_str()),
                                );
                                retry_prompt = Some((p, !emitted_text.is_empty()));
                            } else {
                                stream_err = Some(choice_err);
                            }
                        } else if let Some(drift_reason) =
                            detect_tool_drift_reason(&ToolDriftCheck {
                                clean_text: clean_prefix,
                                saw_code_exec: saw_code_exec || has_exec,
                                has_valid_calls: !ext.tool_calls.is_empty(),
                                has_tools: true,
                                tool_choice: &normalized.tool_choice,
                            })
                        {
                            let can_retry = drift_retries < 2
                                && (emitted_text.is_empty()
                                    || drift_reason == ToolDriftReason::BuiltinCodeExec);
                            if can_retry && remaining_budget(deadline).is_ok() {
                                let p = if emitted_text.is_empty() {
                                    build_tool_drift_retry_prompt(
                                        &base_user_text,
                                        nonce,
                                        drift_reason,
                                    )
                                } else {
                                    build_midstream_tool_splice_prompt(
                                        &base_user_text,
                                        &emitted_text,
                                        nonce,
                                    )
                                };
                                retry_prompt = Some((p, !emitted_text.is_empty()));
                            } else if drift_reason == ToolDriftReason::BuiltinCodeExec {
                                stream_err = Some(GatewayFault::new("TOOL_PROTOCOL_DRIFT", 502));
                            }
                        }
                    }
                    Err(tool_err) => {
                        if is_recoverable_tool_fault(&tool_err)
                            && drift_retries < 2
                            && remaining_budget(deadline).is_ok()
                        {
                            let p = build_tool_malformed_retry_prompt(
                                &base_user_text,
                                nonce,
                                &tool_err,
                                (!emitted_text.is_empty()).then_some(emitted_text.as_str()),
                            );
                            retry_prompt = Some((p, !emitted_text.is_empty()));
                        } else {
                            stream_err = Some(tool_err);
                        }
                    }
                }
                if let Some((prompt, enter_splice)) = retry_prompt {
                    if enter_splice {
                        splice_mode = true;
                    }
                    let Some(open_res) = reopen_stream_with_prompt(
                        &reopen_ctx,
                        &active_candidate,
                        prompt,
                        &uploaded_media,
                        normalized.model.mode_category,
                        normalized.thinking_level,
                        temporary_chat,
                        allow_native_tools,
                        deadline,
                    )
                    .await
                    else {
                        return;
                    };
                    match open_res {
                        Ok(new_stream) => {
                            drift_retries += 1;
                            h2_stream = new_stream;
                            continue;
                        }
                        Err(e) => stream_err = Some(e),
                    }
                }
            }

            if let Some(ref err) = stream_err
                && protocol.can_failover_before_output()
                && emitted_text.is_empty()
                && (!any_thought_emitted || is_transient_transport_fault(err))
            {
                if sse.is_closed() {
                    return;
                }
                let is_transport = is_transient_transport_fault(err);
                if is_transport {
                    crate::wire::h2_pool::evict_all_for_origin(&rpc_url);
                }
                let retryable = should_failover_fault(&pool_bg.policy, err);
                let has_alt = retryable && candidate_idx + 1 < selected_candidates.len();
                if has_alt {
                    record_account_turn_failure(&store_mu, &accounts_mu, &account_id, err);
                    pool_bg
                        .stats()
                        .record_provider_failure(&account_id, normalized.model.id, err);
                    let prev_id = account_id.clone();
                    let prev_code = err.code.clone();
                    retained.record(err.clone(), Some(prev_id.clone()), true);
                    acct_slot = None;
                    if is_transport {
                        deadline = refreshed_attempt_deadline(progress_budget, progress_ceiling);
                    }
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
                        model_id: normalized.model.id,
                        mode_category: normalized.model.mode_category,
                        thinking_level: normalized.thinking_level,
                        temporary_chat,
                        allow_native_tools,
                        deadline,
                        grpc_timeout: Some(grpc_timeout),
                        env: &env_bg,
                    };
                    let Some(fo_res) = sse
                        .drive_with_keepalive(
                            open_streaming_candidate(
                                &retry_ctx,
                                &selected_candidates,
                                candidate_idx + 1,
                                Some((prev_id, prev_code)),
                            ),
                            keepalive_interval,
                            keepalive_frame,
                        )
                        .await
                    else {
                        return;
                    };
                    match fo_res {
                        Ok(next) => {
                            if let Ok(mut telem) = telemetry_mu.lock() {
                                for (from_id, to_id, reason) in &next.failover_events {
                                    telem.record_failover(from_id, to_id, reason, &request_id);
                                }
                            }
                            retained.merge(next.retained);
                            candidate_idx = next.candidate_idx;
                            active_candidate = next.candidate;
                            account_id = active_candidate.id.clone();
                            model_flight.set_account(account_id.clone());
                            abort_telem.account_id.clone_from(&account_id);
                            h2_stream = next.stream;
                            uploaded_media = next.uploaded_media;
                            used_cached_keys = next.used_cached_keys;
                            acct_slot = Some(next.account_slot);
                            suppress_retry_thoughts = any_thought_emitted;
                            drift_retries = 0;
                            backoff_round = 0;
                            transport_retries = 0;
                            continue;
                        }
                        Err(StreamOpenFailure {
                            fault: final_err,
                            account_id: failed_acct,
                            opened: fail_opened,
                            failover_events: fo_events,
                            ..
                        }) => {
                            if let Ok(mut telem) = telemetry_mu.lock() {
                                for (from_id, to_id, reason) in &fo_events {
                                    telem.record_failover(from_id, to_id, reason, &request_id);
                                }
                            }
                            let resolved = retained.resolve_into(
                                final_err,
                                failed_acct,
                                fail_opened,
                                &mut account_id,
                            );
                            abort_telem.account_id.clone_from(&account_id);
                            stream_err = Some(resolved);
                            failure_recorded = true;
                            break;
                        }
                    }
                }
                if let Some((wait, is_tr)) = pre_output_reopen_plan(
                    err,
                    transport_retries,
                    progress_budget,
                    progress_ceiling,
                    backoff_round,
                    downgrade_backoff_retries,
                    deadline,
                ) {
                    if !is_tr {
                        record_account_turn_failure(&store_mu, &accounts_mu, &account_id, err);
                        pool_bg.stats().record_provider_failure(
                            &account_id,
                            normalized.model.id,
                            err,
                        );
                    }
                    let reopen_wire = match active_candidate_wire(
                        &wire_bytes,
                        &base_user_text,
                        &uploaded_media,
                        normalized.model.mode_category,
                        normalized.thinking_level,
                        temporary_chat,
                        allow_native_tools,
                    ) {
                        Ok(w) => w,
                        Err(e) => {
                            stream_err = Some(e);
                            failure_recorded = false;
                            break;
                        }
                    };
                    let Some(reopen_res) = reopen_stream_with_retry_budget(
                        &reopen_ctx,
                        &active_candidate,
                        wait,
                        is_tr,
                        reopen_wire,
                        &mut transport_retries,
                        &mut backoff_round,
                        progress_budget,
                        progress_ceiling,
                        &mut deadline,
                    )
                    .await
                    else {
                        return;
                    };
                    match reopen_res {
                        Ok(reopened) => {
                            if is_tr {
                                suppress_retry_thoughts = any_thought_emitted;
                            }
                            h2_stream = reopened;
                            continue;
                        }
                        Err(e) => {
                            stream_err = Some(e);
                            failure_recorded = false;
                            break;
                        }
                    }
                }
            }
            if let Some(ref err) = stream_err
                && !emitted_text.is_empty()
                && is_transient_transport_fault(err)
            {
                if continuation_retries == 0
                    && normalized.response_format.is_none()
                    && !tool_open
                    && !sse.is_closed()
                {
                    let Some(cont_res) = try_reopen_continuation(
                        &reopen_ctx,
                        &active_candidate,
                        &base_user_text,
                        &emitted_text,
                        &uploaded_media,
                        normalized.model.mode_category,
                        normalized.thinking_level,
                        temporary_chat,
                        allow_native_tools,
                        progress_budget,
                        progress_ceiling,
                        &mut deadline,
                    )
                    .await
                    else {
                        return;
                    };
                    if let Some(reopened) = cont_res {
                        continuation_prefix = Some(emitted_text.clone());
                        continuation_overlap = None;
                        suppress_retry_thoughts = true;
                        continuation_retries += 1;
                        transport_retries += 1;
                        h2_stream = reopened;
                        continue;
                    }
                }
                if can_deliver_verified_partial(
                    err,
                    &emitted_text,
                    normalized.response_format.is_some(),
                    tool_open,
                    &verify_in,
                    &generic_replies,
                    &current_user_text,
                ) {
                    stream_err = None;
                    completed = false;
                    partial_fallback = true;
                    continuation_prefix = None;
                    final_text = emitted_text.clone();
                }
            }
            break;
        }
        drop(acct_slot);

        let elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
        let effective_final = combine_continuation_text(
            continuation_prefix.as_deref(),
            continuation_overlap,
            &final_text,
        );
        let result = match stream_err {
            Some(err) => Err(err),
            None => finalize_turn_result(
                &effective_final,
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
                if partial_fallback {
                    turn.incomplete = true;
                    turn.incomplete_details =
                        Some(serde_json::json!({ "reason": "upstream_stream_closed_early" }));
                }
                turn
            }),
        };

        // A-009 / A-029: only mark model verified when explicitly completed (not purely idle timeout).
        match &result {
            Ok(_) => record_completed_turn_account(
                &store_mu,
                &accounts_mu,
                Some(&telemetry_mu),
                &pool_bg,
                &account_id,
                &active_candidate.refresh_token,
                normalized.model.id,
                partial_fallback,
                completed && !idle_completed && !effective_final.is_empty(),
            ),
            Err(err) if !failure_recorded => {
                record_account_turn_failure(&store_mu, &accounts_mu, &account_id, err);
                pool_bg
                    .stats()
                    .record_provider_failure(&account_id, normalized.model.id, err);
            }
            Err(_) => {}
        }
        let result = result.map_err(|err| {
            let best = retained.resolve_into(err, Some(account_id.clone()), true, &mut account_id);
            abort_telem.account_id.clone_from(&account_id);
            best
        });
        let total_retries = u64::try_from(
            attempts
                .saturating_sub(1)
                .saturating_add(drift_retries)
                .saturating_add(backoff_round)
                .saturating_add(transport_retries),
        )
        .unwrap_or(u64::MAX);
        protocol
            .finish_stream(
                &sse,
                result,
                (&emitted_text, can_stream_deltas),
                (&store_mu, &credit),
                &mut abort_telem,
                (elapsed_ms, total_retries),
            )
            .await;
    });
}

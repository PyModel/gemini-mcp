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
use crate::gateway::idle_selector::IdleProgressTracker;
use crate::gateway::output_verify::holds_async_deep_think_prefix;
use crate::gateway::provider::{
    OpenedCandidateStream, OutputVerifyInput, StreamOpenContext, StreamOpenFailure, TurnWireBudget,
    extract_grpc_message, extract_grpc_status_strict, map_grpc_status_with_message,
    open_streaming_candidate, should_failover_fault, verify_native_output,
};
use crate::gateway::request_timings::RequestTimings;
use crate::gateway::snapshot_identity::SnapshotTracker;
use crate::gateway::streaming_format::{
    AbortTelemetryGuard, ThoughtAccumulator, next_chunk_or_disconnect, safe_tool_raw_prefix_end,
};
use crate::gateway::streaming_protocol::DeltaEmit;
pub(crate) use crate::gateway::streaming_protocol::{StreamEngineContext, StreamProtocol};
use crate::gateway::streaming_recovery::{
    SameAccountRetryResult, StructuredCheckOutcome, apply_streaming_snapshot,
    check_pre_commit_structured_output, compute_streaming_idle,
    drain_stream_trailers_observing_cid, finish_streaming_turn, has_completed_streaming_tool_calls,
    maybe_cleanup_stream_conversation, plan_streaming_tool_retry, record_stream_account_failure,
    resolve_stream_turn_result, should_early_stop_caller_result, sum_stream_retries,
    try_pre_output_same_account_retry,
};
use crate::gateway::telemetry::ModelInFlightGuard;
use crate::gateway::transport_recovery::{
    StreamReopenCtx, can_deliver_verified_partial, combine_continuation_text,
    is_transient_transport_fault, refreshed_attempt_deadline, reopen_stream_with_prompt,
    resolve_continuation_view, salvage_or_verify_output, try_reopen_continuation,
};
use crate::openai::stop_filter::StopSequenceFilter;
use crate::openai::text_filter::StreamingTextFilter;
use crate::openai::tool_nonce::{
    MAX_CODE_EXEC_MARKER_BYTES, contains_builtin_code_exec_from,
    safe_tool_raw_prefix_end_with_open_tag, tool_nonce_tags,
};
use crate::openai::tool_repair::has_unclosed_tool_envelope;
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
            native_response_revisions: None,
            timings: None,
            recorded: false,
        };
        let mut ttfb_ms: Option<u64> = None;
        let mut timings = RequestTimings::start(started);
        timings.begin_attempt();
        timings.record_open_headers();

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
        let (mut drift_retries, mut backoff_round, mut transport_retries) =
            (0usize, 0usize, 0usize);
        let (mut continuation_retries, mut same_account_output_retries) = (0usize, 0usize);
        let (mut splice_mode, mut suppress_retry_thoughts, mut partial_fallback) =
            (false, false, false);
        let (mut continuation_prefix, mut continuation_overlap): (Option<String>, Option<usize>) =
            (None, None);
        let mut partial_err: Option<GatewayFault> = None;
        let (mut final_text, mut completed, mut idle_completed, mut failure_recorded);
        let mut stream_err: Option<GatewayFault>;
        let (mut passive_quota, mut last_revisions);
        let mut pre_finalized_turn: Option<crate::openai::response::TurnResult> = None;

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
            let mut candidate_finished_at: Option<std::time::Instant> = None;
            idle_completed = false;
            let mut exited_via_idle = false;
            let mut saw_code_exec = false;
            let mut downgrade_reason = None;
            let mut fallback = None;
            let mut attribution: Option<String> = None;
            let mut refused = false;
            let mut resolved_mode = None;
            let mut conv_id = None;
            let mut wire_budget = TurnWireBudget::default();
            passive_quota = crate::wire::passive_quota::PassiveQuotaCollector::default();
            let mut snapshot = SnapshotTracker::default();
            let mut idle_tracker = IdleProgressTracker::default();
            stream_err = None;
            failure_recorded = false;
            let mut hit_eof = false;

            loop {
                let tool_open = hold_for_tools
                    && has_unclosed_tool_envelope(&final_text, tool_nonce.as_deref());
                let idle = compute_streaming_idle(
                    tool_open,
                    candidate_finished,
                    candidate_finished_at,
                    !final_text.is_empty(),
                    &idle_tracker,
                    post_text_idle,
                    keepalive_interval,
                );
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
                                    passive_quota.observe(decoded.quota_observation);
                                    if decoded.refused {
                                        refused = true;
                                    }
                                    if let Some(cid) = decoded.conversation_id {
                                        conv_id = Some(cid);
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
                                    if decoded.candidate_finished && !candidate_finished {
                                        candidate_finished = true;
                                        candidate_finished_at = Some(std::time::Instant::now());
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
                                    if !decoded.thoughts.is_empty() {
                                        let tb: usize =
                                            decoded.thoughts.iter().map(String::len).sum();
                                        idle_tracker
                                            .on_thought_bytes(tb, std::time::Instant::now());
                                    }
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
                                        let committed =
                                            !emitted_text.is_empty() || any_thought_emitted;
                                        if let Err(e) = apply_streaming_snapshot(
                                            &mut snapshot,
                                            &mut idle_tracker,
                                            &mut thought_acc,
                                            &mut raw_emitted,
                                            &mut text_filter,
                                            can_stream_deltas,
                                            decoded.response_id.as_deref(),
                                            &t,
                                            committed,
                                            &emitted_text,
                                        ) {
                                            stream_err = Some(e);
                                            break;
                                        }
                                        timings.record_first_verified_text();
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
                                            if should_early_stop_caller_result(
                                                &t,
                                                tool_nonce.as_deref(),
                                                &declared_schemas,
                                                normalized.parallel_tool_calls,
                                            ) {
                                                completed = true;
                                                final_text = t;
                                                break;
                                            }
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
                let trailer_res = drain_stream_trailers_observing_cid(
                    &mut h2_stream,
                    &mut buf,
                    hit_eof,
                    completed && !exited_via_idle,
                    temporary_chat,
                    &mut conv_id,
                )
                .await;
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
            if stream_err.is_none()
                && !saw_code_exec
                && !has_completed_streaming_tool_calls(
                    &final_text,
                    tool_nonce.as_deref(),
                    &declared_schemas,
                    normalized.parallel_tool_calls,
                )
            {
                stream_err = generic_replies.finished_text_fault_for_prompt(
                    &final_text,
                    Some(&current_user_text),
                    Some(telemetry_mu.as_ref()),
                );
            }
            last_revisions = snapshot.revision_count;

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
            maybe_cleanup_stream_conversation(
                temporary_chat,
                conv_id.take(),
                &accounts_mu,
                &reopen_ctx,
                &active_candidate,
            );

            // G-02 / S1: streaming tool-drift and malformed tool-call recovery (silent retry or splice).
            if stream_err.is_none()
                && let Some(ref nonce) = tool_nonce
            {
                match plan_streaming_tool_retry(
                    &final_text,
                    nonce,
                    &declared_schemas,
                    &normalized,
                    &base_user_text,
                    &emitted_text,
                    saw_code_exec,
                    drift_retries,
                    deadline,
                ) {
                    Ok(Some((prompt, enter_splice))) => {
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
                    Ok(None) => {}
                    Err(e) => stream_err = Some(e),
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
                let has_alt = should_failover_fault(&pool_bg.policy, err)
                    && candidate_idx + 1 < selected_candidates.len();
                if has_alt {
                    record_stream_account_failure(
                        &store_mu,
                        &accounts_mu,
                        &pool_bg,
                        &account_id,
                        normalized.model.id,
                        err,
                    );
                    let (prev_id, prev_code) = (account_id.clone(), err.code.clone());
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
                match try_pre_output_same_account_retry(
                    err,
                    &pool_bg,
                    &store_mu,
                    &accounts_mu,
                    &account_id,
                    normalized.model.id,
                    has_alt,
                    !emitted_text.is_empty() || any_thought_emitted,
                    &reopen_ctx,
                    &active_candidate,
                    &wire_bytes,
                    &base_user_text,
                    &uploaded_media,
                    normalized.model.mode_category,
                    normalized.thinking_level,
                    temporary_chat,
                    allow_native_tools,
                    &mut same_account_output_retries,
                    &mut transport_retries,
                    &mut backoff_round,
                    downgrade_backoff_retries,
                    progress_budget,
                    progress_ceiling,
                    &mut deadline,
                )
                .await
                {
                    SameAccountRetryResult::Reopened(reopened, is_tr) => {
                        if is_tr {
                            suppress_retry_thoughts = any_thought_emitted;
                        }
                        h2_stream = reopened;
                        continue;
                    }
                    SameAccountRetryResult::ClientClosed => return,
                    SameAccountRetryResult::Failed(e) => {
                        stream_err = Some(e);
                        failure_recorded = false;
                        break;
                    }
                    SameAccountRetryResult::NotApplicable => {}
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
                    partial_err = Some(err.clone());
                    stream_err = None;
                    completed = false;
                    partial_fallback = true;
                    continuation_prefix = None;
                    final_text = emitted_text.clone();
                }
            }
            if stream_err.is_none()
                && normalized.response_format.is_some()
                && emitted_text.is_empty()
                && !any_thought_emitted
            {
                let eff = combine_continuation_text(
                    continuation_prefix.as_deref(),
                    continuation_overlap,
                    &final_text,
                );
                match check_pre_commit_structured_output(
                    &eff,
                    (!thought_acc.is_empty()).then_some(thought_acc.as_str()),
                    completed,
                    &declared_schemas,
                    tool_nonce.as_deref(),
                    &normalized,
                    prompt_chars,
                    &base_user_text,
                    same_account_output_retries,
                    deadline,
                ) {
                    StructuredCheckOutcome::Done(turn) => pre_finalized_turn = Some(*turn),
                    StructuredCheckOutcome::RetryPrompt(retry_prompt) => {
                        let Some(open_res) = reopen_stream_with_prompt(
                            &reopen_ctx,
                            &active_candidate,
                            retry_prompt,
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
                        if let Ok(reopened) = open_res {
                            same_account_output_retries += 1;
                            h2_stream = reopened;
                            continue;
                        }
                    }
                    StructuredCheckOutcome::Failed(e) => stream_err = Some(e),
                }
            }
            break;
        }
        drop(acct_slot);
        passive_quota.persist(&store_mu, &accounts_mu, &account_id);

        let effective_final = combine_continuation_text(
            continuation_prefix.as_deref(),
            continuation_overlap,
            &final_text,
        );
        let result = resolve_stream_turn_result(
            stream_err,
            pre_finalized_turn,
            &effective_final,
            (!thought_acc.is_empty()).then_some(thought_acc.as_str()),
            completed,
            &declared_schemas,
            tool_nonce.as_deref(),
            &normalized,
            prompt_chars,
            splice_mode,
            &emitted_text,
            partial_fallback,
            partial_err.as_ref(),
            !matches!(protocol, StreamProtocol::OpenAiChat { .. }),
        );
        let total_retries = sum_stream_retries(&[
            attempts.saturating_sub(1),
            drift_retries,
            backoff_round,
            transport_retries,
            same_account_output_retries,
        ]);
        timings.finish_attempt(Some(if result.is_ok() { "ok" } else { "error" }));
        finish_streaming_turn(
            &mut protocol,
            &sse,
            &store_mu,
            &accounts_mu,
            &telemetry_mu,
            &pool_bg,
            &credit,
            &mut abort_telem,
            retained,
            account_id,
            &active_candidate.refresh_token,
            normalized.model.id,
            result,
            failure_recorded,
            partial_fallback,
            completed && !idle_completed && !effective_final.is_empty(),
            &emitted_text,
            can_stream_deltas,
            u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
            total_retries,
            last_revisions,
            Some(timings.snapshot()),
        )
        .await;
    });
}

//! Live `ProcessQuery` HTTP/2 turn execution with OAuth token refresh & `401` eviction retry,
//! single-deadline budget enforcement, centralized multi-account failover & downgrade backoff,
//! tool-choice & structured-output validation, and telemetry/audit integration.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::BytesMut;
use serde_json::{Value, json};

use crate::gateway::accounts::AccountManager;
use crate::gateway::environment::EnvSnapshot;
use crate::gateway::error::GatewayFault;
use crate::gateway::failover_select::FailedAttemptRetention;
use crate::gateway::idle_selector::{IdleFacts, IdleProgressTracker, select_idle_deadline};
pub use crate::gateway::image_gen::{
    GeneratedImage, MAX_GENERATED_IMAGE_BYTES, execute_image_generation,
    validate_generated_image_url,
};
use crate::gateway::media_turn::{
    ConversationCleanupGuard, DEFAULT_CLEANUP_TIMEOUT, spawn_background_conversation_cleanup,
};
use crate::gateway::media_upload::{ResolvedAttachments, is_stale_blob_rejection};
use crate::gateway::native_tool_diag::{NativeToolMode, NativeToolTurnTracker};
use crate::gateway::output_recovery::{
    append_structured_output_recovery, should_retry_same_account_output,
};
use crate::gateway::pool::AccountPool;
pub(crate) use crate::gateway::provider_pool::{
    CandidateAccount, OpenedCandidateStream, OutputVerifyInput, StreamOpenContext,
    StreamOpenFailure, TurnWireBudget, extract_grpc_message, extract_grpc_status,
    extract_grpc_status_strict, map_grpc_status_with_message, open_h2_with_token_retry,
    open_h2_with_token_retry_bytes, open_h2_with_token_retry_stream, open_streaming_candidate,
    record_account_turn_failure, record_account_turn_failure_for_model,
    record_account_turn_success, remaining_budget, resolve_access_token,
    resolve_post_text_idle_timeout, send_h2_with_token_retry, should_failover_fault,
    upload_turn_media_for_candidate_detailed, verify_native_output,
};
use crate::gateway::request_timings::RequestTimings;
use crate::gateway::snapshot_identity::{SnapshotTracker, SnapshotUpdate};
use crate::gateway::state::StateStore;
use crate::gateway::streaming_format::ThoughtAccumulator;
use crate::gateway::telemetry::TelemetryStore;
use crate::gateway::transport_recovery::{
    UnaryTransportAction, apply_native_tool_metadata, build_unary_wire_for_attempt,
    downgrade_backoff_wait, flush_account_rotated_token, handle_unary_transport_fault,
    is_transient_transport_fault, maybe_retry_open_transport, salvage_or_verify_output,
};
pub use crate::gateway::turn_finalize::{ExecutionOutcome, TurnExecutionError, UpstreamEndpoints};
pub(crate) use crate::gateway::turn_finalize::{
    finalize_turn_result, prepare_chat_turn, record_completed_turn_account,
};
use crate::openai::caller_result::find_caller_result_match_offset;
use crate::openai::contract::{NormalizedChatRequest, ToolChoice};
use crate::openai::tool_nonce::{
    ToolDriftCheck, ToolDriftReason, build_tool_drift_retry_prompt, detect_tool_drift_reason,
    extract_nonce_tool_calls, strip_builtin_code_exec_tail,
};
use crate::openai::tool_repair::{
    build_tool_malformed_retry_prompt, has_unclosed_tool_envelope, is_recoverable_tool_fault,
};
use crate::wire::protobuf::MAX_MESSAGE_BYTES;
use crate::wire::robin::{
    decode_grpc_frames_bytes, decode_process_query_frame, extract_conversation_id_from_grpc_bytes,
};
use crate::wire::transport::H2ChunkPoll;

/// Once `model_fields.19 == 2` signals candidate completion, wait briefly for `f1003.f2` / trailers.
pub(crate) const CANDIDATE_FINISH_IDLE_TIMEOUT: Duration = Duration::from_millis(500);
/// Bounded trailer-drain window after receiving an explicit `f1003.f2` completion frame (`A-002`).
pub(crate) const TERMINAL_TRAILER_DRAIN_TIMEOUT: Duration = Duration::from_millis(1_500);
/// Short backoff schedule for single-account transient downgrade `429` retries (`A-013`).
const DOWNGRADE_BACKOFF_SECS: [u64; 2] = [4, 9];
/// Shorter backoff schedule for single-account transient `MODEL_DOWNGRADE_REJECTED` retries.
const MODEL_DOWNGRADE_BACKOFF_SECS: [u64; 2] = [2, 5];

/// Executes a non-streaming Chat or Responses turn end-to-end against upstream HTTP/2 `ProcessQuery`,
/// sharing a single request deadline across retries, draining terminal gRPC trailers, and
/// enforcing tool-choice, mode-match, and verification invariants.
#[expect(clippy::too_many_arguments, reason = "internal execution pipeline")]
pub async fn execute_chat_turn(
    store_mu: &Mutex<StateStore>,
    accounts_mu: &Arc<Mutex<AccountManager>>,
    telemetry_mu: Option<&Mutex<TelemetryStore>>,
    pool: &AccountPool,
    endpoints: &UpstreamEndpoints,
    env: &EnvSnapshot,
    raw_body: &Value,
    normalized: &NormalizedChatRequest,
    forced_account_id: Option<&str>,
) -> Result<ExecutionOutcome, TurnExecutionError> {
    let prep = prepare_chat_turn(
        store_mu,
        pool,
        endpoints,
        env,
        raw_body,
        normalized,
        forced_account_id,
    )?;
    let started = Instant::now();
    let deadline = started + prep.timeout;
    let post_text_idle = resolve_post_text_idle_timeout(env);
    let mut timings = RequestTimings::start(started);

    let mut attempts = 0usize;
    let mut last_account_id: Option<String> = None;
    let mut retained = FailedAttemptRetention::new();
    let mut failover_events: Vec<(String, String, String)> = Vec::new();
    let mut prev_failed: Option<(String, String)> = None;
    let selected: Vec<&CandidateAccount> = prep.candidates.iter().take(prep.max_accounts).collect();
    let mut non_quota_recoveries = 0usize;
    let mut drift_retries = 0usize;
    let mut same_account_output_retries = 0usize;
    let mut last_revisions = 0u32;
    let mut override_user_text: Option<String> = None;
    let req_id = prep.request_id;
    let turn_err = |fault, acct: Option<String>, attempts, events| {
        TurnExecutionError::new(fault, req_id.clone(), attempts)
            .with_account_id(acct)
            .with_failover_events(events)
    };

    for (idx, candidate) in selected.iter().enumerate() {
        let _acct_slot = pool.acquire_account_slot(&candidate.id);
        let mut backoff_round = 0usize;
        let mut transport_retries = 0usize;
        let mut retained_partial: Option<String> = None;
        let mut uploaded_media: Option<ResolvedAttachments> = None;
        let mut stale_blob_retried = false;
        let mut bypass_media_cache = false;
        loop {
            // Check remaining budget before recording a failover or attempt (`A-023`).
            let budget_res = remaining_budget(deadline);
            let mut stream_opt = None;
            let mut open_fallback_text: Option<String> = None;
            match budget_res {
                Err(e) => {
                    if idx + 1 >= selected.len()
                        && let Some(saved) = retained_partial.take()
                    {
                        open_fallback_text = Some(saved);
                    } else {
                        return Err(turn_err(e, last_account_id, attempts, failover_events));
                    }
                }
                Ok(budget) => {
                    if let Some((from_id, reason)) = prev_failed.take()
                        && from_id != candidate.id
                    {
                        failover_events.push((from_id, candidate.id.clone(), reason));
                    }
                    attempts += 1;
                    timings.begin_attempt();
                    last_account_id = Some(candidate.id.clone());
                    // G-09: upload multimodal attachments per candidate account with shared blobCache.
                    if uploaded_media.is_none() && !prep.media_items.is_empty() {
                        match upload_turn_media_for_candidate_detailed(
                            accounts_mu,
                            prep.profile.as_ref(),
                            candidate,
                            &endpoints.token_endpoint,
                            endpoints.allow_insecure_test_downloads,
                            &prep.media_items,
                            bypass_media_cache,
                            budget.min(crate::gateway::media_batch::MAX_UPLOAD_TIMEOUT_CAP),
                            env,
                        )
                        .await
                        {
                            Ok(res) => {
                                bypass_media_cache = false;
                                uploaded_media = Some(res);
                            }
                            Err(e) => {
                                record_account_turn_failure(
                                    store_mu,
                                    accounts_mu,
                                    &candidate.id,
                                    &e,
                                );
                                pool.stats().record_provider_failure(
                                    &candidate.id,
                                    normalized.model.id,
                                    &e,
                                );
                                let retryable = should_failover_fault(&pool.policy, &e);
                                prev_failed = Some((candidate.id.clone(), e.code.clone()));
                                retained.record_open_failure(e, Some(candidate.id.clone()));
                                if !retryable {
                                    let (fault, acct) =
                                        retained.into_pair(Some(candidate.id.clone()));
                                    return Err(turn_err(fault, acct, attempts, failover_events));
                                }
                                break;
                            }
                        }
                    }
                    let wire_for_call = match build_unary_wire_for_attempt(
                        &prep.wire_bytes,
                        &prep.base_user_text,
                        override_user_text.as_deref(),
                        uploaded_media.as_ref().map(|m| m.attachments.as_slice()),
                        normalized,
                    ) {
                        Ok(w) => w,
                        Err(e) => {
                            return Err(turn_err(
                                e,
                                Some(candidate.id.clone()),
                                attempts,
                                failover_events,
                            ));
                        }
                    };
                    let open_started = Instant::now();
                    match open_h2_with_token_retry_bytes(
                        accounts_mu,
                        prep.profile.as_ref(),
                        candidate,
                        &endpoints.token_endpoint,
                        &prep.rpc_url,
                        wire_for_call,
                        budget,
                        env,
                    )
                    .await
                    {
                        Ok(s) => {
                            let head_ms = u64::try_from(open_started.elapsed().as_millis())
                                .unwrap_or(u64::MAX);
                            pool.stats()
                                .record_head(&candidate.id, normalized.model.id, head_ms);
                            flush_account_rotated_token(store_mu, accounts_mu, &candidate.id);
                            stream_opt = Some(s);
                        }
                        Err(e) => {
                            if !stale_blob_retried
                                && is_stale_blob_rejection(&e.code)
                                && let Some(ref resolved) = uploaded_media
                                && !resolved.used_cached_keys.is_empty()
                            {
                                if let Ok(accts) = accounts_mu.lock() {
                                    accts.blob_cache().evict_keys(&resolved.used_cached_keys);
                                }
                                uploaded_media = None;
                                stale_blob_retried = true;
                                bypass_media_cache = true;
                                continue;
                            }
                            if maybe_retry_open_transport(
                                &e,
                                &prep.rpc_url,
                                &mut transport_retries,
                                prep.timeout,
                                deadline,
                            )
                            .await
                            {
                                continue;
                            }
                            if idx + 1 >= selected.len()
                                && is_transient_transport_fault(&e)
                                && let Some(saved) = retained_partial.take()
                            {
                                open_fallback_text = Some(saved);
                            } else {
                                record_account_turn_failure(
                                    store_mu,
                                    accounts_mu,
                                    &candidate.id,
                                    &e,
                                );
                                pool.stats().record_provider_failure(
                                    &candidate.id,
                                    normalized.model.id,
                                    &e,
                                );
                                let retryable = should_failover_fault(&pool.policy, &e);
                                prev_failed = Some((candidate.id.clone(), e.code.clone()));
                                retained.record_open_failure(e, Some(candidate.id.clone()));
                                if !retryable {
                                    let (fault, acct) =
                                        retained.into_pair(Some(candidate.id.clone()));
                                    return Err(turn_err(fault, acct, attempts, failover_events));
                                }
                                break;
                            }
                        }
                    }
                }
            }

            let mut buf = BytesMut::new();
            let mut final_text = String::new();
            let mut thought_acc = ThoughtAccumulator::new();
            let mut completed = false;
            let mut candidate_finished = false;
            let mut idle_completed = false;
            let mut exited_via_idle = false;
            let mut saw_code_exec = false;
            let mut saw_any_frame = false;
            let mut downgrade_reason = None;
            let mut fallback = None;
            let mut attribution: Option<String> = None;
            let mut refused = false;
            let mut resolved_mode = None;
            let mut observed_thinking_level = None;
            let mut passive_quota = crate::wire::passive_quota::PassiveQuotaCollector::default();
            let mut snapshot = SnapshotTracker::default();
            let mut idle_tracker = IdleProgressTracker::default();
            let mut candidate_finished_at: Option<Instant> = None;
            let mut partial_err: Option<GatewayFault> = None;
            let mut wire_budget = TurnWireBudget::default();
            let mut native_tracker =
                (normalized.native_search.is_enabled() || normalized.native_youtube).then(|| {
                    NativeToolTurnTracker::new(if normalized.native_youtube {
                        NativeToolMode::YoutubeTool
                    } else {
                        NativeToolMode::Google
                    })
                });
            let use_temp = crate::openai::models::use_temporary_chat(
                normalized.model.mode_category,
                normalized.native_youtube,
            );
            let mut conv_id: Option<String> = None;
            let mut yt_cleanup = normalized.native_youtube.then(|| {
                ConversationCleanupGuard::new(
                    Arc::clone(accounts_mu),
                    prep.profile.clone(),
                    CandidateAccount::clone(candidate),
                    endpoints.clone(),
                    DEFAULT_CLEANUP_TIMEOUT,
                    env.clone(),
                )
            });
            let mut stream_err = None;
            let mut hit_eof = false;
            let mut partial_fallback = false;
            if let Some(saved) = open_fallback_text {
                final_text = saved;
                partial_fallback = true;
            } else if let Some(mut stream) = stream_opt {
                timings.record_open_headers();
                loop {
                    let tool_open = !prep.declared_schemas.is_empty()
                        && has_unclosed_tool_envelope(&final_text, prep.tool_nonce.as_deref());
                    let idle = select_idle_deadline(
                        &IdleFacts {
                            verified: !final_text.is_empty(),
                            has_live_tool_error: false,
                            has_closed_tool_error: false,
                            live_tool_error_deadline: None,
                            model_complete: candidate_finished,
                            model_complete_at: candidate_finished_at,
                            has_text: !final_text.is_empty(),
                            has_live_calls: false,
                            streaming_tool: tool_open,
                            clean_output: !tool_open && !final_text.is_empty(),
                            awaiting_optional_tool: false,
                            last_text_progress_at: idle_tracker.last_text_progress_at,
                            last_gen_progress_at: idle_tracker.last_gen_progress_at,
                            post_complete_grace: CANDIDATE_FINISH_IDLE_TIMEOUT,
                            post_tool_idle: CANDIDATE_FINISH_IDLE_TIMEOUT,
                            post_text_idle,
                        },
                        Instant::now(),
                    )
                    .map(|(_, d)| d);
                    match stream.next_chunk(idle).await {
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
                                stream_err =
                                    Some(GatewayFault::new("INVALID_NATIVE_RESPONSE", 502));
                                break;
                            };
                            for frame in &frames {
                                saw_any_frame = true;
                                if let Err(e) = wire_budget.observe_frame(frame.len()) {
                                    stream_err = Some(e);
                                    break;
                                }
                                if let Some(ref mut tracker) = native_tracker {
                                    tracker.observe_frame(frame);
                                    if let Some(ref mut g) = yt_cleanup {
                                        g.set(tracker.cleanup_conversation_id());
                                    }
                                }
                                match decode_process_query_frame(frame) {
                                    Ok(Some(decoded)) => {
                                        // A-020: capture resolved mode even on textless metadata frames.
                                        if let Some(m) = decoded.resolved_mode_category
                                            && m != 0
                                        {
                                            resolved_mode = Some(m);
                                        }
                                        if let Some(tl) = decoded.thinking_level {
                                            observed_thinking_level = Some(tl);
                                        }
                                        if decoded.fallback.is_some() {
                                            fallback = decoded.fallback;
                                        }
                                        if decoded.refused {
                                            refused = true;
                                        }
                                        if let Some(cid) = decoded.conversation_id {
                                            conv_id = Some(cid);
                                        }
                                        let frame_resolved =
                                            decoded.resolved_mode_category.is_some_and(|m| m != 0)
                                                || decoded
                                                    .text
                                                    .as_deref()
                                                    .is_some_and(|t| !t.is_empty())
                                                || decoded.completed;
                                        if frame_resolved
                                            && let Some(ref attr) = decoded.attribution
                                            && !attr.is_empty()
                                        {
                                            attribution = Some(attr.clone());
                                        }
                                        if !decoded.thoughts.is_empty() {
                                            let tb: usize =
                                                decoded.thoughts.iter().map(String::len).sum();
                                            idle_tracker.on_thought_bytes(tb, Instant::now());
                                            let _ = thought_acc.push(&decoded.thoughts);
                                        }
                                        if let Some(t) = decoded.text {
                                            if let Err(e) =
                                                TurnWireBudget::check_output_len(t.len())
                                            {
                                                stream_err = Some(e);
                                                break;
                                            }
                                            match snapshot.observe_frame(
                                                decoded.response_id.as_deref(),
                                                &t,
                                                false,
                                                "",
                                                str::to_string,
                                            ) {
                                                Ok(SnapshotUpdate::ResetUncommitted) => {
                                                    idle_tracker.reset_on_revision();
                                                    thought_acc.reset();
                                                }
                                                Ok(_) => {}
                                                Err(e) => {
                                                    stream_err = Some(e);
                                                    break;
                                                }
                                            }
                                            timings.record_first_verified_text();
                                            idle_tracker.on_text_progress(Instant::now());
                                            // G-02: abort drifted internal sandbox code-exec immediately when tools are active.
                                            if prep.tool_nonce.is_some()
                                                && strip_builtin_code_exec_tail(&t).1
                                            {
                                                saw_code_exec = true;
                                            }
                                            // Early-stop on verified hallucinated `[Caller tool result]` after tool calls.
                                            if let Some(ref nonce) = prep.tool_nonce
                                                && find_caller_result_match_offset(&t).is_some()
                                                && !has_unclosed_tool_envelope(&t, Some(nonce))
                                                && extract_nonce_tool_calls(
                                                    &t,
                                                    nonce,
                                                    &prep.declared_schemas,
                                                    &ToolChoice::Auto,
                                                    normalized.parallel_tool_calls,
                                                )
                                                .is_ok_and(|o| !o.tool_calls.is_empty())
                                            {
                                                completed = true;
                                            }
                                            final_text = t;
                                        }
                                        if decoded.completed {
                                            completed = true;
                                        }
                                        if decoded.candidate_finished && !candidate_finished {
                                            candidate_finished = true;
                                            candidate_finished_at = Some(Instant::now());
                                        }
                                        if decoded.downgrade_reason.is_some() {
                                            downgrade_reason = decoded.downgrade_reason;
                                        }
                                        passive_quota.observe(decoded.quota_observation);
                                    }
                                    Ok(None) => {}
                                    Err(_) => {
                                        stream_err =
                                            Some(GatewayFault::new("INVALID_NATIVE_RESPONSE", 502));
                                        break;
                                    }
                                }
                            }
                            if stream_err.is_some() || completed || saw_code_exec {
                                break;
                            }
                        }
                        Ok(H2ChunkPoll::Eof) => {
                            hit_eof = true;
                            break;
                        }
                        Ok(H2ChunkPoll::IdleTimeout) => {
                            let tool_open = !prep.declared_schemas.is_empty()
                                && has_unclosed_tool_envelope(
                                    &final_text,
                                    prep.tool_nonce.as_deref(),
                                );
                            if !final_text.is_empty() && !tool_open {
                                completed = true;
                                exited_via_idle = true;
                                if !candidate_finished {
                                    idle_completed = true;
                                }
                                break;
                            }
                            if !tool_open {
                                break;
                            }
                        }
                        Err(e) => {
                            stream_err = Some(e);
                            break;
                        }
                    }
                }

                // A-020: trailing undecoded bytes at EOF indicate a truncated gRPC frame.
                if stream_err.is_none() && hit_eof && !buf.is_empty() {
                    stream_err = Some(GatewayFault::new("INVALID_NATIVE_RESPONSE", 502));
                }

                // A-002 + O5: verify terminal HTTP/2 trailers on EOF and explicit completion frames
                // without burning another 1.5s when the loop already timed out idle.
                if stream_err.is_none() && !saw_code_exec {
                    let mut tail = if !use_temp && !hit_eof {
                        std::mem::take(&mut buf)
                    } else {
                        BytesMut::new()
                    };
                    let trailer_res = if hit_eof {
                        stream.trailers().await
                    } else if completed && !exited_via_idle {
                        stream
                            .drain_terminal_trailers_with_tail(
                                TERMINAL_TRAILER_DRAIN_TIMEOUT,
                                (!use_temp).then_some(&mut tail),
                            )
                            .await
                    } else {
                        Ok(None)
                    };
                    if !use_temp
                        && conv_id.is_none()
                        && let Some(cid) = extract_conversation_id_from_grpc_bytes(&tail)
                    {
                        conv_id = Some(cid);
                    }
                    match trailer_res {
                        Ok(trailers) => {
                            match extract_grpc_status_strict(&stream.headers, trailers.as_ref()) {
                                Ok(Some(code)) if code != 0 => {
                                    let msg =
                                        extract_grpc_message(&stream.headers, trailers.as_ref());
                                    stream_err =
                                        Some(map_grpc_status_with_message(code, msg.as_deref()));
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
            }

            let tool_open = !prep.declared_schemas.is_empty()
                && has_unclosed_tool_envelope(&final_text, prep.tool_nonce.as_deref());
            let verify_in = OutputVerifyInput {
                requested_mode: normalized.model.mode_category,
                resolved_mode,
                fallback,
                downgrade_reason,
                attribution: attribution.as_deref(),
                text: &final_text,
                refused,
            };
            if !partial_fallback {
                salvage_or_verify_output(
                    &mut stream_err,
                    &mut completed,
                    candidate_finished,
                    tool_open,
                    &verify_in,
                    &prep.generic_replies,
                    &prep.current_user_text,
                );
                if stream_err.is_none() && !saw_code_exec {
                    let has_valid_calls = prep.tool_nonce.as_deref().is_some_and(|nonce| {
                        extract_nonce_tool_calls(
                            &final_text,
                            nonce,
                            &prep.declared_schemas,
                            &ToolChoice::Auto,
                            normalized.parallel_tool_calls,
                        )
                        .is_ok_and(|o| !o.tool_calls.is_empty())
                    });
                    if !has_valid_calls {
                        stream_err = prep.generic_replies.finished_text_fault_for_prompt(
                            &final_text,
                            Some(&prep.current_user_text),
                            telemetry_mu,
                        );
                    }
                }
            }
            last_revisions = snapshot.revision_count;

            // Best-effort DeleteConversation cleanup for non-temporary turns (synchronous for
            // native_youtube to report conversation_cleaned_up; detached background for regular text).
            let yt_cleaned_up = if let Some(g) = yt_cleanup {
                g.finish_now().await
            } else {
                if !use_temp && let Some(cid) = conv_id.as_deref() {
                    spawn_background_conversation_cleanup(
                        accounts_mu,
                        prep.profile.as_ref(),
                        candidate,
                        &prep.rpc_url,
                        &endpoints.token_endpoint,
                        cid,
                        env,
                    );
                }
                None
            };

            if let Some(e) = stream_err {
                if !saw_any_frame
                    && !stale_blob_retried
                    && is_stale_blob_rejection(&e.code)
                    && let Some(ref resolved) = uploaded_media
                    && !resolved.used_cached_keys.is_empty()
                {
                    if let Ok(accts) = accounts_mu.lock() {
                        accts.blob_cache().evict_keys(&resolved.used_cached_keys);
                    }
                    uploaded_media = None;
                    stale_blob_retried = true;
                    bypass_media_cache = true;
                    continue;
                }
                let retryable = should_failover_fault(&pool.policy, &e);
                let no_alt_account = idx + 1 >= selected.len() || !retryable;
                match handle_unary_transport_fault(
                    &e,
                    &prep.rpc_url,
                    no_alt_account,
                    &mut transport_retries,
                    prep.timeout,
                    deadline,
                    &final_text,
                    normalized.response_format.is_some(),
                    tool_open,
                    &verify_in,
                    &prep.generic_replies,
                    &prep.current_user_text,
                    &mut retained_partial,
                )
                .await
                {
                    UnaryTransportAction::RetryFresh => continue,
                    UnaryTransportAction::DeliverPartial => {
                        if let Some(saved) = retained_partial.take() {
                            final_text = saved;
                        }
                        completed = false;
                        partial_fallback = true;
                        partial_err = Some(e.clone());
                    }
                    UnaryTransportAction::ContinueFailure => {}
                }
                if !partial_fallback {
                    if let Some(delay) = should_retry_same_account_output(
                        &e,
                        pool.policy.allow_automatic_recovery,
                        no_alt_account,
                        same_account_output_retries,
                        false,
                    ) && remaining_budget(deadline).is_ok()
                    {
                        timings.finish_attempt(Some("retry_output"));
                        if !delay.is_zero() {
                            tokio::time::sleep(delay).await;
                        }
                        same_account_output_retries += 1;
                        continue;
                    }
                    record_account_turn_failure_for_model(
                        store_mu,
                        accounts_mu,
                        &candidate.id,
                        normalized.model.id,
                        &e,
                    );
                    if matches!(
                        e.code.as_str(),
                        "NATIVE_QUOTA_INSUFFICIENT" | "MODEL_DOWNGRADE_REJECTED"
                    ) && no_alt_account
                        && let Some(wait) = downgrade_backoff_wait(
                            backoff_round,
                            prep.downgrade_backoff_retries,
                            deadline,
                            if e.code == "MODEL_DOWNGRADE_REJECTED" {
                                &MODEL_DOWNGRADE_BACKOFF_SECS
                            } else {
                                &DOWNGRADE_BACKOFF_SECS
                            },
                        )
                    {
                        pool.stats().set_pacing(
                            &candidate.id,
                            normalized.model.id,
                            Instant::now() + wait,
                        );
                        tokio::time::sleep(wait).await;
                        backoff_round += 1;
                        if remaining_budget(deadline).is_err() {
                            return Err(turn_err(
                                e,
                                Some(candidate.id.clone()),
                                attempts,
                                failover_events,
                            ));
                        }
                        continue;
                    }
                    pool.stats()
                        .record_provider_failure(&candidate.id, normalized.model.id, &e);
                    prev_failed = Some((candidate.id.clone(), e.code.clone()));
                    retained.record(e, Some(candidate.id.clone()), true);
                    if !retryable {
                        let (fault, acct) = retained.into_pair(Some(candidate.id.clone()));
                        return Err(turn_err(fault, acct, attempts, failover_events));
                    }
                    break;
                }
            }

            // G-02: detect tool drift (sandbox code_reference or fake 0-budget refusal) and retry up to 2x.
            if let Some(ref nonce) = prep.tool_nonce {
                let (clean_prefix, has_exec) = strip_builtin_code_exec_tail(&final_text);
                let preview_calls = extract_nonce_tool_calls(
                    clean_prefix,
                    nonce,
                    &prep.declared_schemas,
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
                    if drift_retries < 2 {
                        override_user_text = Some(build_tool_drift_retry_prompt(
                            &prep.base_user_text,
                            nonce,
                            drift_reason,
                        ));
                        drift_retries += 1;
                        continue;
                    }
                    if drift_reason == ToolDriftReason::BuiltinCodeExec {
                        return Err(turn_err(
                            GatewayFault::new("TOOL_PROTOCOL_DRIFT", 502),
                            Some(candidate.id.clone()),
                            attempts,
                            failover_events,
                        ));
                    }
                }
            }

            let mut turn = match finalize_turn_result(
                &final_text,
                (!thought_acc.is_empty()).then_some(thought_acc.as_str()),
                completed,
                &prep.declared_schemas,
                prep.tool_nonce.as_deref(),
                normalized,
                prep.prompt_chars,
            ) {
                Ok(t) => t,
                Err(e) => {
                    if is_recoverable_tool_fault(&e)
                        && let Some(ref nonce) = prep.tool_nonce
                        && drift_retries < 2
                        && remaining_budget(deadline).is_ok()
                    {
                        override_user_text = Some(build_tool_malformed_retry_prompt(
                            &prep.base_user_text,
                            nonce,
                            &e,
                            None,
                        ));
                        drift_retries += 1;
                        continue;
                    }
                    if normalized.response_format.is_some()
                        && same_account_output_retries == 0
                        && remaining_budget(deadline).is_ok()
                        && let Some(retry_prompt) = append_structured_output_recovery(
                            &prep.base_user_text,
                            &e.code,
                            prep.max_prompt_bytes,
                        )
                    {
                        override_user_text = Some(retry_prompt);
                        same_account_output_retries += 1;
                        continue;
                    }
                    if pool.policy.allow_automatic_recovery && non_quota_recoveries < 3 {
                        non_quota_recoveries += 1;
                        continue;
                    }
                    timings.finish_attempt(Some("error"));
                    return Err(
                        turn_err(e, Some(candidate.id.clone()), attempts, failover_events)
                            .with_timings(Some(timings.snapshot()), last_revisions),
                    );
                }
            };

            if let Some(ref tracker) = native_tracker
                && let Err(e) = apply_native_tool_metadata(
                    tracker,
                    &mut turn,
                    normalized,
                    observed_thinking_level,
                    resolved_mode,
                    yt_cleaned_up,
                )
            {
                return Err(turn_err(
                    e,
                    Some(candidate.id.clone()),
                    attempts,
                    failover_events,
                ));
            }

            if partial_fallback {
                turn.incomplete = true;
                if let Some(ref pe) = partial_err {
                    turn.incomplete_details = Some(json!({
                        "reason": "upstream_stream_closed_early",
                        "code": pe.code,
                    }));
                    turn.output_error = pe.to_error_payload().get("error").cloned();
                } else {
                    turn.incomplete_details =
                        Some(json!({ "reason": "upstream_stream_closed_early" }));
                }
            }
            record_completed_turn_account(
                store_mu,
                accounts_mu,
                telemetry_mu,
                pool,
                &candidate.id,
                &candidate.refresh_token,
                normalized.model.id,
                partial_fallback,
                completed && !idle_completed && !final_text.is_empty(),
            );

            if !partial_fallback {
                passive_quota.persist(store_mu, accounts_mu, &candidate.id);
            }
            timings.finish_attempt(Some(if partial_fallback { "partial" } else { "ok" }));
            return Ok(ExecutionOutcome {
                turn,
                request_id: req_id,
                account_id: candidate.id.clone(),
                attempts,
                failovers: failover_events.len(),
                failover_events,
                native_response_revisions: last_revisions,
                timings: Some(timings.snapshot()),
            });
        }
    }

    let (fault, acct) = retained.into_pair(last_account_id);
    timings.finish_attempt(Some("error"));
    Err(turn_err(fault, acct, attempts, failover_events)
        .with_timings(Some(timings.snapshot()), last_revisions))
}

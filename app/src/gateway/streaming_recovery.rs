//! Cohesive Wave 3 streaming recovery helpers: snapshot-identity tracking, idle-deadline
//! selection, caller-result early-stop checks, partial-fallback details, and post-loop completion.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::{Value, json};

use crate::gateway::accounts::AccountManager;
use crate::gateway::api_auth::UsageCredit;
use crate::gateway::error::GatewayFault;
use crate::gateway::failover_select::FailedAttemptRetention;
use crate::gateway::idle_selector::{IdleFacts, IdleProgressTracker, select_idle_deadline};
use crate::gateway::pool::AccountPool;
use crate::gateway::provider::{CANDIDATE_FINISH_IDLE_TIMEOUT, remaining_budget};
use crate::gateway::request_timings::RequestTimingsSnapshot;
use crate::gateway::snapshot_identity::{SnapshotTracker, SnapshotUpdate};
use crate::gateway::state::StateStore;
use crate::gateway::streaming_format::{AbortTelemetryGuard, SseSender, ThoughtAccumulator};
use crate::gateway::streaming_protocol::StreamProtocol;
use crate::gateway::telemetry::TelemetryStore;
use crate::gateway::turn_finalize::{finalize_turn_result, record_completed_turn_account};
use crate::openai::caller_result::find_caller_result_match_offset;
use crate::openai::contract::{NormalizedChatRequest, ToolChoice};
use crate::openai::response::TurnResult;
use crate::openai::text_filter::{StreamingTextFilter, strip_grounding_span_markers};
use crate::openai::tool_nonce::{
    ToolDriftCheck, ToolDriftReason, build_midstream_tool_splice_prompt,
    build_tool_drift_retry_prompt, detect_tool_drift_reason, extract_nonce_tool_calls,
    strip_builtin_code_exec_tail,
};
use crate::openai::tool_repair::{
    build_tool_malformed_retry_prompt, has_unclosed_tool_envelope, is_recoverable_tool_fault,
};

/// Computes the next streaming idle timeout using [`select_idle_deadline`] and `keepalive_interval`.
#[must_use]
pub(crate) fn compute_streaming_idle(
    tool_open: bool,
    candidate_finished: bool,
    candidate_finished_at: Option<Instant>,
    has_text: bool,
    idle_tracker: &IdleProgressTracker,
    post_text_idle: Duration,
    keepalive_interval: Duration,
) -> Duration {
    select_idle_deadline(
        &IdleFacts {
            verified: has_text,
            has_live_tool_error: false,
            has_closed_tool_error: false,
            live_tool_error_deadline: None,
            model_complete: candidate_finished,
            model_complete_at: candidate_finished_at,
            has_text,
            has_live_calls: false,
            streaming_tool: tool_open,
            clean_output: !tool_open && has_text,
            awaiting_optional_tool: false,
            last_text_progress_at: idle_tracker.last_text_progress_at,
            last_gen_progress_at: idle_tracker.last_gen_progress_at,
            post_complete_grace: CANDIDATE_FINISH_IDLE_TIMEOUT,
            post_tool_idle: CANDIDATE_FINISH_IDLE_TIMEOUT,
            post_text_idle,
        },
        Instant::now(),
    )
    .map_or(keepalive_interval, |(_, d)| d)
}

/// Applies snapshot-identity tracking for a text frame, resetting uncommitted accumulators on
/// same-ID revisions.
#[expect(
    clippy::too_many_arguments,
    reason = "internal streaming snapshot helper"
)]
pub(crate) fn apply_streaming_snapshot(
    snapshot: &mut SnapshotTracker,
    idle_tracker: &mut IdleProgressTracker,
    thought_acc: &mut ThoughtAccumulator,
    raw_emitted: &mut String,
    text_filter: &mut StreamingTextFilter,
    can_stream_deltas: bool,
    response_id: Option<&str>,
    text: &str,
    committed: bool,
    published_content: &str,
) -> Result<(), GatewayFault> {
    match snapshot.observe_frame(response_id, text, committed, published_content, |s| {
        strip_grounding_span_markers(s).text
    })? {
        SnapshotUpdate::ResetUncommitted => {
            idle_tracker.reset_on_revision();
            thought_acc.reset();
            raw_emitted.clear();
            *text_filter = StreamingTextFilter::new(can_stream_deltas);
        }
        SnapshotUpdate::Append | SnapshotUpdate::Rebased => {}
    }
    idle_tracker.on_text_progress(Instant::now());
    Ok(())
}

/// Returns `true` when client tools are active and `text` already contains closed valid tool calls.
#[must_use]
pub(crate) fn has_completed_streaming_tool_calls(
    text: &str,
    tool_nonce: Option<&str>,
    declared_schemas: &BTreeMap<String, Value>,
    parallel_tool_calls: bool,
) -> bool {
    let Some(nonce) = tool_nonce else {
        return false;
    };
    !has_unclosed_tool_envelope(text, Some(nonce))
        && extract_nonce_tool_calls(
            text,
            nonce,
            declared_schemas,
            &ToolChoice::Auto,
            parallel_tool_calls,
        )
        .is_ok_and(|o| !o.tool_calls.is_empty())
}

/// Returns `true` when `text` has valid closed tool calls followed by a hallucinated
/// `[Caller tool result]` section that can be stopped early.
#[must_use]
pub(crate) fn should_early_stop_caller_result(
    text: &str,
    tool_nonce: Option<&str>,
    declared_schemas: &BTreeMap<String, Value>,
    parallel_tool_calls: bool,
) -> bool {
    tool_nonce.is_some()
        && find_caller_result_match_offset(text).is_some()
        && has_completed_streaming_tool_calls(
            text,
            tool_nonce,
            declared_schemas,
            parallel_tool_calls,
        )
}

/// Evaluates streaming tool-drift and malformed tool-call recovery, returning `Ok(Some((prompt,
/// enter_splice)))` to retry, `Ok(None)` when clean, or `Err(fault)` on terminal tool error.
#[expect(
    clippy::too_many_arguments,
    reason = "internal streaming tool-retry planner"
)]
pub(crate) fn plan_streaming_tool_retry(
    final_text: &str,
    nonce: &str,
    declared_schemas: &BTreeMap<String, Value>,
    normalized: &NormalizedChatRequest,
    base_user_text: &str,
    emitted_text: &str,
    saw_code_exec: bool,
    drift_retries: usize,
    deadline: Instant,
) -> Result<Option<(String, bool)>, GatewayFault> {
    let (clean_prefix, has_exec) = strip_builtin_code_exec_tail(final_text);
    match extract_nonce_tool_calls(
        clean_prefix,
        nonce,
        declared_schemas,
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
                        base_user_text,
                        nonce,
                        &choice_err,
                        (!emitted_text.is_empty()).then_some(emitted_text),
                    );
                    return Ok(Some((p, !emitted_text.is_empty())));
                }
                return Err(choice_err);
            }
            if let Some(drift_reason) = detect_tool_drift_reason(&ToolDriftCheck {
                clean_text: clean_prefix,
                saw_code_exec: saw_code_exec || has_exec,
                has_valid_calls: !ext.tool_calls.is_empty(),
                has_tools: true,
                tool_choice: &normalized.tool_choice,
            }) {
                let can_retry = drift_retries < 2
                    && (emitted_text.is_empty()
                        || drift_reason == ToolDriftReason::BuiltinCodeExec);
                if can_retry && remaining_budget(deadline).is_ok() {
                    let p = if emitted_text.is_empty() {
                        build_tool_drift_retry_prompt(base_user_text, nonce, drift_reason)
                    } else {
                        build_midstream_tool_splice_prompt(base_user_text, emitted_text, nonce)
                    };
                    return Ok(Some((p, !emitted_text.is_empty())));
                }
                if drift_reason == ToolDriftReason::BuiltinCodeExec {
                    return Err(GatewayFault::new("TOOL_PROTOCOL_DRIFT", 502));
                }
            }
            Ok(None)
        }
        Err(tool_err) => {
            if is_recoverable_tool_fault(&tool_err)
                && drift_retries < 2
                && remaining_budget(deadline).is_ok()
            {
                let p = build_tool_malformed_retry_prompt(
                    base_user_text,
                    nonce,
                    &tool_err,
                    (!emitted_text.is_empty()).then_some(emitted_text),
                );
                Ok(Some((p, !emitted_text.is_empty())))
            } else {
                Err(tool_err)
            }
        }
    }
}

/// Outcome of pre-commit structured-output finalization inside the streaming retry loop.
pub(crate) enum StructuredCheckOutcome {
    Done(Box<TurnResult>),
    RetryPrompt(String),
    Failed(GatewayFault),
}

/// Finalizes a structured-output streaming turn before any delta is committed, returning a
/// one-shot recovery prompt on schema/JSON failure when budget permits.
#[expect(
    clippy::too_many_arguments,
    reason = "internal streaming structured-output check"
)]
pub(crate) fn check_pre_commit_structured_output(
    effective_final: &str,
    thoughts: Option<&str>,
    completed: bool,
    declared_schemas: &BTreeMap<String, Value>,
    tool_nonce: Option<&str>,
    normalized: &NormalizedChatRequest,
    prompt_chars: usize,
    base_user_text: &str,
    same_account_output_retries: usize,
    deadline: Instant,
) -> StructuredCheckOutcome {
    match finalize_turn_result(
        effective_final,
        thoughts,
        completed,
        declared_schemas,
        tool_nonce,
        normalized,
        prompt_chars,
    ) {
        Ok(turn) => StructuredCheckOutcome::Done(Box::new(turn)),
        Err(e) => {
            if same_account_output_retries == 0
                && remaining_budget(deadline).is_ok()
                && let Some(retry_prompt) =
                    crate::gateway::output_recovery::append_structured_output_recovery(
                        base_user_text,
                        &e.code,
                        usize::MAX,
                    )
            {
                StructuredCheckOutcome::RetryPrompt(retry_prompt)
            } else {
                StructuredCheckOutcome::Failed(e)
            }
        }
    }
}

/// Result of attempting a pre-output same-account retry (output recovery, transport, or backoff).
pub(crate) enum SameAccountRetryResult {
    Reopened(crate::wire::transport::H2Stream, bool),
    ClientClosed,
    Failed(GatewayFault),
    NotApplicable,
}

/// Attempts either one-shot same-account output recovery or pre-output transport/backoff reopen.
#[expect(
    clippy::too_many_arguments,
    clippy::fn_params_excessive_bools,
    reason = "internal streaming retry helper"
)]
pub(crate) async fn try_pre_output_same_account_retry(
    err: &GatewayFault,
    pool_bg: &AccountPool,
    store_mu: &Arc<Mutex<StateStore>>,
    accounts_mu: &Arc<Mutex<AccountManager>>,
    account_id: &str,
    model_id: &str,
    has_alt: bool,
    committed: bool,
    reopen_ctx: &crate::gateway::transport_recovery::StreamReopenCtx<'_>,
    active_candidate: &crate::gateway::provider::CandidateAccount,
    wire_bytes: &bytes::Bytes,
    base_user_text: &str,
    uploaded_media: &[crate::wire::robin::NativeAttachment],
    mode_category: u8,
    thinking_level: u8,
    temporary_chat: bool,
    allow_native_tools: bool,
    same_account_output_retries: &mut usize,
    transport_retries: &mut usize,
    backoff_round: &mut usize,
    downgrade_backoff_retries: u64,
    progress_budget: Duration,
    progress_ceiling: Instant,
    deadline: &mut Instant,
) -> SameAccountRetryResult {
    use crate::gateway::transport_recovery::{
        active_candidate_wire, pre_output_reopen_plan, reopen_stream_with_retry_budget,
    };

    if let Some(delay) = crate::gateway::output_recovery::should_retry_same_account_output(
        err,
        pool_bg.policy.allow_automatic_recovery,
        !has_alt,
        *same_account_output_retries,
        committed,
    ) && remaining_budget(*deadline).is_ok()
    {
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
        }
        let reopen_wire = match active_candidate_wire(
            wire_bytes,
            base_user_text,
            uploaded_media,
            mode_category,
            thinking_level,
            temporary_chat,
            allow_native_tools,
        ) {
            Ok(w) => w,
            Err(e) => return SameAccountRetryResult::Failed(e),
        };
        let Some(open_res) = reopen_stream_with_retry_budget(
            reopen_ctx,
            active_candidate,
            Duration::ZERO,
            false,
            reopen_wire,
            transport_retries,
            backoff_round,
            progress_budget,
            progress_ceiling,
            deadline,
        )
        .await
        else {
            return SameAccountRetryResult::ClientClosed;
        };
        if let Ok(reopened) = open_res {
            *same_account_output_retries += 1;
            return SameAccountRetryResult::Reopened(reopened, false);
        }
    }
    if let Some((wait, is_tr)) = pre_output_reopen_plan(
        err,
        *transport_retries,
        progress_budget,
        progress_ceiling,
        *backoff_round,
        downgrade_backoff_retries,
        *deadline,
    ) {
        if !is_tr {
            record_stream_account_failure(
                store_mu,
                accounts_mu,
                pool_bg,
                account_id,
                model_id,
                err,
            );
            pool_bg
                .stats()
                .set_pacing(account_id, model_id, Instant::now() + wait);
        }
        let reopen_wire = match active_candidate_wire(
            wire_bytes,
            base_user_text,
            uploaded_media,
            mode_category,
            thinking_level,
            temporary_chat,
            allow_native_tools,
        ) {
            Ok(w) => w,
            Err(e) => return SameAccountRetryResult::Failed(e),
        };
        let Some(reopen_res) = reopen_stream_with_retry_budget(
            reopen_ctx,
            active_candidate,
            wait,
            is_tr,
            reopen_wire,
            transport_retries,
            backoff_round,
            progress_budget,
            progress_ceiling,
            deadline,
        )
        .await
        else {
            return SameAccountRetryResult::ClientClosed;
        };
        return match reopen_res {
            Ok(reopened) => SameAccountRetryResult::Reopened(reopened, is_tr),
            Err(e) => SameAccountRetryResult::Failed(e),
        };
    }
    SameAccountRetryResult::NotApplicable
}

/// Populates `incomplete`, `incomplete_details` (preserving `"upstream_stream_closed_early"` as
/// `reason` and adding `"code"`), and `output_error` on a partial-fallback turn.
pub(crate) fn apply_partial_fallback_turn(
    turn: &mut TurnResult,
    partial_err: Option<&GatewayFault>,
    include_output_error: bool,
) {
    turn.incomplete = true;
    if let Some(pe) = partial_err {
        turn.incomplete_details = Some(json!({
            "reason": "upstream_stream_closed_early",
            "code": pe.code,
        }));
        if include_output_error {
            turn.output_error = pe.to_error_payload().get("error").cloned();
        }
    } else {
        turn.incomplete_details = Some(json!({ "reason": "upstream_stream_closed_early" }));
    }
}

/// Drains terminal HTTP/2 trailers on a streaming turn while capturing any late `conversation_id`
/// (`ClientGenerateResponse.2.1`) from post-completion frames and scheduling background cleanup.
pub(crate) async fn drain_stream_trailers_observing_cid(
    h2_stream: &mut crate::wire::transport::H2Stream,
    buf: &mut bytes::BytesMut,
    hit_eof: bool,
    drain_completed: bool,
    temporary_chat: bool,
    conv_id: &mut Option<String>,
) -> Result<Option<http::HeaderMap>, GatewayFault> {
    let mut tail = if !temporary_chat && !hit_eof {
        std::mem::take(buf)
    } else {
        bytes::BytesMut::new()
    };
    let res = if hit_eof {
        h2_stream.trailers().await
    } else if drain_completed {
        h2_stream
            .drain_terminal_trailers_with_tail(
                crate::gateway::provider::TERMINAL_TRAILER_DRAIN_TIMEOUT,
                (!temporary_chat).then_some(&mut tail),
            )
            .await
    } else {
        Ok(None)
    };
    if !temporary_chat
        && conv_id.is_none()
        && let Some(cid) = crate::wire::robin::extract_conversation_id_from_grpc_bytes(&tail)
    {
        *conv_id = Some(cid);
    }
    res
}

pub(crate) fn maybe_cleanup_stream_conversation(
    temporary_chat: bool,
    conv_id: Option<String>,
    accounts_mu: &Arc<Mutex<AccountManager>>,
    reopen_ctx: &crate::gateway::transport_recovery::StreamReopenCtx<'_>,
    candidate: &crate::gateway::provider::CandidateAccount,
) {
    if !temporary_chat && let Some(cid) = conv_id {
        crate::gateway::media_turn::spawn_background_conversation_cleanup(
            accounts_mu,
            reopen_ctx.profile,
            candidate,
            reopen_ctx.rpc_url,
            reopen_ctx.token_endpoint,
            &cid,
            reopen_ctx.env,
        );
    }
}

pub(crate) fn sum_stream_retries(counts: &[usize]) -> u64 {
    u64::try_from(counts.iter().copied().fold(0usize, usize::saturating_add)).unwrap_or(u64::MAX)
}

#[expect(
    clippy::too_many_arguments,
    clippy::fn_params_excessive_bools,
    reason = "internal post-stream turn resolver"
)]
pub(crate) fn resolve_stream_turn_result(
    stream_err: Option<GatewayFault>,
    pre_finalized_turn: Option<TurnResult>,
    effective_final: &str,
    thought: Option<&str>,
    completed: bool,
    declared_schemas: &BTreeMap<String, Value>,
    tool_nonce: Option<&str>,
    normalized: &NormalizedChatRequest,
    prompt_chars: usize,
    splice_mode: bool,
    emitted_text: &str,
    partial_fallback: bool,
    partial_err: Option<&GatewayFault>,
    include_partial_err: bool,
) -> Result<TurnResult, GatewayFault> {
    if let Some(err) = stream_err {
        return Err(err);
    }
    let mut turn = match pre_finalized_turn {
        Some(t) => t,
        None => finalize_turn_result(
            effective_final,
            thought,
            completed,
            declared_schemas,
            tool_nonce,
            normalized,
            prompt_chars,
        )?,
    };
    if splice_mode && !emitted_text.is_empty() {
        emitted_text.clone_into(&mut turn.content);
    }
    if partial_fallback {
        apply_partial_fallback_turn(&mut turn, partial_err, include_partial_err);
    }
    Ok(turn)
}

/// Persists per-account/per-model failure metadata and records ephemeral provider failure stats.
pub(crate) fn record_stream_account_failure(
    store_mu: &Arc<Mutex<StateStore>>,
    accounts_mu: &Arc<Mutex<AccountManager>>,
    pool: &AccountPool,
    account_id: &str,
    model_id: &str,
    err: &GatewayFault,
) {
    crate::gateway::provider::record_account_turn_failure_for_model(
        store_mu,
        accounts_mu,
        account_id,
        model_id,
        err,
    );
    pool.stats()
        .record_provider_failure(account_id, model_id, err);
}

/// Persists account outcomes, resolves retained failures, attaches timings/revisions, and closes
/// the downstream SSE protocol stream.
#[expect(
    clippy::too_many_arguments,
    clippy::fn_params_excessive_bools,
    reason = "internal post-stream finalizer"
)]
pub(crate) async fn finish_streaming_turn(
    protocol: &mut StreamProtocol,
    sse: &SseSender,
    store_mu: &Arc<Mutex<StateStore>>,
    accounts_mu: &Arc<Mutex<AccountManager>>,
    telemetry_mu: &Arc<Mutex<TelemetryStore>>,
    pool_bg: &AccountPool,
    credit: &UsageCredit,
    abort_telem: &mut AbortTelemetryGuard,
    mut retained: FailedAttemptRetention,
    mut account_id: String,
    refresh_token: &str,
    model_id: &str,
    result: Result<TurnResult, GatewayFault>,
    failure_recorded: bool,
    partial_fallback: bool,
    verify_model: bool,
    emitted_text: &str,
    can_stream_deltas: bool,
    elapsed_ms: u64,
    total_retries: u64,
    revisions: u32,
    timings: Option<RequestTimingsSnapshot>,
) {
    match &result {
        Ok(_) => record_completed_turn_account(
            store_mu,
            accounts_mu,
            Some(telemetry_mu),
            pool_bg,
            &account_id,
            refresh_token,
            model_id,
            partial_fallback,
            verify_model,
        ),
        Err(err) if !failure_recorded => {
            record_stream_account_failure(
                store_mu,
                accounts_mu,
                pool_bg,
                &account_id,
                model_id,
                err,
            );
        }
        Err(_) => {}
    }
    let result = result.map_err(|err| {
        let best = retained.resolve_into(err, Some(account_id.clone()), true, &mut account_id);
        abort_telem.account_id.clone_from(&account_id);
        best
    });
    abort_telem.native_response_revisions = (revisions > 0).then_some(revisions);
    abort_telem.timings = timings;
    protocol
        .finish_stream(
            sse,
            result,
            (emitted_text, can_stream_deltas),
            (store_mu, credit),
            abort_telem,
            (elapsed_ms, total_retries),
        )
        .await;
}

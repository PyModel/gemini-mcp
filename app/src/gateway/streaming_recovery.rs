//! Cohesive Wave 3 streaming recovery helpers: snapshot-identity tracking, idle-deadline
//! selection, caller-result early-stop checks, partial-fallback details, and post-loop completion.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::Value;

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
use crate::gateway::turn_finalize::{
    finalize_turn_result, record_completed_turn_account, record_stream_account_failure,
};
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
    continuation_prefix: Option<&str>,
    continuation_overlap: Option<usize>,
) -> Result<SnapshotUpdate, GatewayFault> {
    let update = snapshot.observe_frame(response_id, text, committed, published_content, |s| {
        let combined = crate::gateway::transport_recovery::combine_continuation_text(
            continuation_prefix,
            continuation_overlap,
            s,
        );
        strip_grounding_span_markers(&combined).text
    })?;
    match update {
        SnapshotUpdate::ResetUncommitted => {
            idle_tracker.reset_on_revision();
            thought_acc.reset();
            raw_emitted.clear();
            *text_filter = StreamingTextFilter::new(can_stream_deltas);
        }
        SnapshotUpdate::Append | SnapshotUpdate::Rebased => {}
    }
    idle_tracker.on_text_progress(Instant::now());
    Ok(update)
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
/// `[Caller tool result]` section that can be stopped early (zero-allocation precomputed tags).
#[must_use]
pub(crate) fn should_early_stop_caller_result_with_tags(
    text: &str,
    nonce: &str,
    open_tag: &str,
    close_tag: &str,
    declared_schemas: &BTreeMap<String, Value>,
    parallel_tool_calls: bool,
) -> bool {
    crate::openai::tool_nonce::has_caller_result_after_closed_tool_calls_with_tags(
        text,
        nonce,
        open_tag,
        close_tag,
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
    max_prompt_bytes: usize,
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
                        max_prompt_bytes,
                    )
            {
                StructuredCheckOutcome::RetryPrompt(retry_prompt)
            } else {
                StructuredCheckOutcome::Failed(e)
            }
        }
    }
}

/// Reopen mode distinguishing transport retries, downgrade backoff, and output recovery so output
/// retries never consume the downgrade backoff counter.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StreamReopenMode {
    Transport,
    DowngradeBackoff,
    OutputRecovery,
}

/// Runs a same-account pre-output stream reopen, counting each attempted transport reopen and
/// consuming any remaining transport retry budget if reopening fails transiently.
/// Returns `None` if the downstream SSE client disconnected.
#[expect(
    clippy::too_many_arguments,
    reason = "shared pre-output transport/downgrade/output reopen loop"
)]
async fn reopen_stream_with_retry_budget(
    rc: &crate::gateway::transport_recovery::StreamReopenCtx<'_>,
    candidate: &crate::gateway::provider::CandidateAccount,
    initial_wait: Duration,
    mode: StreamReopenMode,
    wire_bytes: bytes::Bytes,
    transport_retries: &mut usize,
    backoff_round: &mut usize,
    progress_budget: Duration,
    progress_ceiling: Instant,
    deadline: &mut Instant,
) -> Option<Result<(crate::wire::transport::H2Stream, Instant, Instant), GatewayFault>> {
    use crate::gateway::transport_recovery::{
        MAX_SAME_ACCOUNT_TRANSPORT_RETRIES, is_transient_transport_fault,
        refreshed_attempt_deadline, sleep_and_reopen_stream, transport_retry_delay,
    };

    let is_transport_retry = mode == StreamReopenMode::Transport;
    let mut wait = initial_wait;
    loop {
        if is_transport_retry {
            *transport_retries += 1;
            *deadline = refreshed_attempt_deadline(progress_budget, progress_ceiling);
        }
        let open_started = Instant::now();
        let res =
            sleep_and_reopen_stream(rc, candidate, wait, wire_bytes.clone(), *deadline).await?;
        let headers_at = Instant::now();
        match res {
            Ok(stream) => {
                if mode == StreamReopenMode::DowngradeBackoff {
                    *backoff_round += 1;
                }
                return Some(Ok((stream, open_started, headers_at)));
            }
            Err(e) => {
                if is_transport_retry && is_transient_transport_fault(&e) {
                    crate::wire::h2_pool::evict_all_for_origin(rc.rpc_url);
                    if let Some(next_wait) = transport_retry_delay(
                        *transport_retries,
                        MAX_SAME_ACCOUNT_TRANSPORT_RETRIES,
                        progress_budget,
                        progress_ceiling,
                    ) {
                        wait = next_wait;
                        continue;
                    }
                }
                return Some(Err(e));
            }
        }
    }
}

/// Result of attempting a pre-output same-account retry (output recovery, transport, or backoff).
pub(crate) enum SameAccountRetryResult {
    Reopened(crate::wire::transport::H2Stream, bool, Instant, Instant),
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
    credential_generation: u64,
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
    use crate::gateway::transport_recovery::{active_candidate_wire, pre_output_reopen_plan};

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
            StreamReopenMode::OutputRecovery,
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
        if let Ok((reopened, open_started, headers_at)) = open_res {
            *same_account_output_retries += 1;
            return SameAccountRetryResult::Reopened(reopened, false, open_started, headers_at);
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
                credential_generation,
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
        let mode = if is_tr {
            StreamReopenMode::Transport
        } else {
            StreamReopenMode::DowngradeBackoff
        };
        let Some(reopen_res) = reopen_stream_with_retry_budget(
            reopen_ctx,
            active_candidate,
            wait,
            mode,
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
            Ok((reopened, open_started, headers_at)) => {
                SameAccountRetryResult::Reopened(reopened, is_tr, open_started, headers_at)
            }
            Err(e) => SameAccountRetryResult::Failed(e),
        };
    }
    SameAccountRetryResult::NotApplicable
}

/// Outcome of attempting pre-output account failover in the streaming engine.
pub(crate) enum StreamFailoverOutcome {
    Switched(Box<crate::gateway::provider::OpenedCandidateStream>),
    Exhausted(GatewayFault, String),
    ClientClosed,
}

/// Records the current account failure and attempts to open the next streaming candidate while
/// keeping downstream SSE alive with keepalive frames.
#[expect(clippy::too_many_arguments, reason = "streaming failover helper")]
pub(crate) async fn try_stream_account_failover(
    sse: &SseSender,
    keepalive_interval: Duration,
    keepalive_frame: &'static [u8],
    store_mu: &Arc<Mutex<StateStore>>,
    accounts_mu: &Arc<Mutex<AccountManager>>,
    telemetry_mu: &Arc<Mutex<TelemetryStore>>,
    pool_bg: &AccountPool,
    request_id: &str,
    model_id: &str,
    credential_generation: u64,
    account_id: &str,
    err: &GatewayFault,
    retained: &mut FailedAttemptRetention,
    retry_ctx: &crate::gateway::provider::StreamOpenContext<'_>,
    selected_candidates: &[crate::gateway::provider::CandidateAccount],
    next_start_idx: usize,
) -> StreamFailoverOutcome {
    record_stream_account_failure(
        store_mu,
        accounts_mu,
        pool_bg,
        account_id,
        model_id,
        credential_generation,
        err,
    );
    let (prev_id, prev_code) = (account_id.to_string(), err.code.clone());
    retained.record(err.clone(), Some(prev_id.clone()), true);
    let Some(fo_res) = sse
        .drive_with_keepalive(
            crate::gateway::provider::open_streaming_candidate(
                retry_ctx,
                selected_candidates,
                next_start_idx,
                Some((prev_id, prev_code)),
            ),
            keepalive_interval,
            keepalive_frame,
        )
        .await
    else {
        return StreamFailoverOutcome::ClientClosed;
    };
    match fo_res {
        Ok(next) => {
            if let Ok(mut telem) = telemetry_mu.lock() {
                for (from_id, to_id, reason) in &next.failover_events {
                    telem.record_failover(from_id, to_id, reason, request_id);
                }
            }
            StreamFailoverOutcome::Switched(Box::new(next))
        }
        Err(crate::gateway::provider::StreamOpenFailure {
            fault: final_err,
            account_id: failed_acct,
            opened: fail_opened,
            failover_events: fo_events,
            ..
        }) => {
            if let Ok(mut telem) = telemetry_mu.lock() {
                for (from_id, to_id, reason) in &fo_events {
                    telem.record_failover(from_id, to_id, reason, request_id);
                }
            }
            let mut resolved_acct = account_id.to_string();
            let resolved =
                retained.resolve_open_into(final_err, failed_acct, fail_opened, &mut resolved_acct);
            StreamFailoverOutcome::Exhausted(resolved, resolved_acct)
        }
    }
}

/// Outcome of checking and optionally retrying pre-commit structured output on a stream.
pub(crate) enum StructuredRetryOutcome {
    Done(Box<TurnResult>),
    Reopened(crate::wire::transport::H2Stream, Instant),
    Failed(GatewayFault),
    KeepCurrent,
    ClientClosed,
}

/// Validates pre-commit structured output and executes the one-shot recovery reopen if eligible.
#[expect(
    clippy::too_many_arguments,
    reason = "streaming structured-output recovery helper"
)]
pub(crate) async fn check_and_retry_structured_output(
    eff: &str,
    thoughts: Option<&str>,
    completed: bool,
    declared_schemas: &BTreeMap<String, Value>,
    tool_nonce: Option<&str>,
    normalized: &NormalizedChatRequest,
    prompt_chars: usize,
    base_user_text: &str,
    max_prompt_bytes: usize,
    same_account_output_retries: usize,
    deadline: Instant,
    reopen_ctx: &crate::gateway::transport_recovery::StreamReopenCtx<'_>,
    active_candidate: &crate::gateway::provider::CandidateAccount,
    uploaded_media: &[crate::wire::robin::NativeAttachment],
    temporary_chat: bool,
    allow_native_tools: bool,
) -> StructuredRetryOutcome {
    match check_pre_commit_structured_output(
        eff,
        thoughts,
        completed,
        declared_schemas,
        tool_nonce,
        normalized,
        prompt_chars,
        base_user_text,
        max_prompt_bytes,
        same_account_output_retries,
        deadline,
    ) {
        StructuredCheckOutcome::Done(turn) => StructuredRetryOutcome::Done(turn),
        StructuredCheckOutcome::RetryPrompt(retry_prompt) => {
            let struct_start = Instant::now();
            let Some(open_res) = crate::gateway::transport_recovery::reopen_stream_with_prompt(
                reopen_ctx,
                active_candidate,
                retry_prompt,
                uploaded_media,
                normalized.model.mode_category,
                normalized.thinking_level,
                temporary_chat,
                allow_native_tools,
                deadline,
            )
            .await
            else {
                return StructuredRetryOutcome::ClientClosed;
            };
            match open_res {
                Ok(reopened) => StructuredRetryOutcome::Reopened(reopened, struct_start),
                Err(_) => StructuredRetryOutcome::KeepCurrent,
            }
        }
        StructuredCheckOutcome::Failed(e) => StructuredRetryOutcome::Failed(e),
    }
}

/// Outcome of attempting streaming tool-drift / malformed-tool-call recovery.
pub(crate) enum ToolRetryOutcome {
    Reopened(crate::wire::transport::H2Stream, Instant, bool),
    NoRetry,
    Failed(GatewayFault),
    ClientClosed,
}

/// Evaluates and, when eligible, executes a streaming tool-drift or malformed-tool-call reopen.
#[expect(clippy::too_many_arguments, reason = "streaming tool retry helper")]
pub(crate) async fn try_streaming_tool_retry(
    final_text: &str,
    nonce: &str,
    declared_schemas: &BTreeMap<String, Value>,
    normalized: &NormalizedChatRequest,
    base_user_text: &str,
    emitted_text: &str,
    saw_code_exec: bool,
    drift_retries: usize,
    deadline: Instant,
    reopen_ctx: &crate::gateway::transport_recovery::StreamReopenCtx<'_>,
    active_candidate: &crate::gateway::provider::CandidateAccount,
    uploaded_media: &[crate::wire::robin::NativeAttachment],
    temporary_chat: bool,
    allow_native_tools: bool,
) -> ToolRetryOutcome {
    match plan_streaming_tool_retry(
        final_text,
        nonce,
        declared_schemas,
        normalized,
        base_user_text,
        emitted_text,
        saw_code_exec,
        drift_retries,
        deadline,
    ) {
        Ok(Some((prompt, enter_splice))) => {
            let reopen_start = Instant::now();
            let Some(open_res) = crate::gateway::transport_recovery::reopen_stream_with_prompt(
                reopen_ctx,
                active_candidate,
                prompt,
                uploaded_media,
                normalized.model.mode_category,
                normalized.thinking_level,
                temporary_chat,
                allow_native_tools,
                deadline,
            )
            .await
            else {
                return ToolRetryOutcome::ClientClosed;
            };
            match open_res {
                Ok(new_stream) => {
                    ToolRetryOutcome::Reopened(new_stream, reopen_start, enter_splice)
                }
                Err(e) => ToolRetryOutcome::Failed(e),
            }
        }
        Ok(None) => ToolRetryOutcome::NoRetry,
        Err(e) => ToolRetryOutcome::Failed(e),
    }
}

/// Outcome of handling a post-commit streaming transport failure.
pub(crate) enum PostCommitTransportAction {
    Reopened(crate::wire::transport::H2Stream, Instant),
    PartialFallback(GatewayFault),
    Unhandled,
    ClientClosed,
}

/// Handles post-commit streaming transport failure: attempts one-shot continuation reopen or
/// verified partial fallback when eligible.
#[expect(clippy::too_many_arguments, reason = "streaming post-commit recovery")]
pub(crate) async fn handle_post_commit_stream_transport_error(
    err: &GatewayFault,
    reopen_ctx: &crate::gateway::transport_recovery::StreamReopenCtx<'_>,
    active_candidate: &crate::gateway::provider::CandidateAccount,
    base_user_text: &str,
    current_user_text: &str,
    emitted_text: &str,
    uploaded_media: &[crate::wire::robin::NativeAttachment],
    normalized: &NormalizedChatRequest,
    temporary_chat: bool,
    allow_native_tools: bool,
    tool_open: bool,
    verify_in: &crate::gateway::provider::OutputVerifyInput<'_>,
    generic_replies: &crate::gateway::generic_replies::GenericReplies,
    sse: &SseSender,
    progress_budget: Duration,
    progress_ceiling: Instant,
    deadline: &mut Instant,
    continuation_retries: usize,
) -> PostCommitTransportAction {
    if continuation_retries == 0
        && normalized.response_format.is_none()
        && !tool_open
        && !sse.is_closed()
    {
        let cont_start = Instant::now();
        let Some(cont_res) = crate::gateway::transport_recovery::try_reopen_continuation(
            reopen_ctx,
            active_candidate,
            base_user_text,
            emitted_text,
            uploaded_media,
            normalized.model.mode_category,
            normalized.thinking_level,
            temporary_chat,
            allow_native_tools,
            progress_budget,
            progress_ceiling,
            deadline,
        )
        .await
        else {
            return PostCommitTransportAction::ClientClosed;
        };
        if let Some(reopened) = cont_res {
            return PostCommitTransportAction::Reopened(reopened, cont_start);
        }
    }
    if crate::gateway::transport_recovery::can_deliver_verified_partial(
        err,
        emitted_text,
        normalized.response_format.is_some(),
        tool_open,
        verify_in,
        generic_replies,
        current_user_text,
    ) {
        return PostCommitTransportAction::PartialFallback(err.clone());
    }
    PostCommitTransportAction::Unhandled
}

/// Handles a streaming `IdleTimeout` poll: returns `Some(true)` to break out as idle-completed,
/// `Some(false)` after sending a keepalive frame, or `None` if the downstream client closed.
#[expect(clippy::too_many_arguments, reason = "streaming idle timeout helper")]
pub(crate) async fn handle_stream_idle_timeout(
    hold_for_tools: bool,
    final_text: &str,
    tool_nonce: Option<&str>,
    candidate_finished: bool,
    completed: &mut bool,
    exited_via_idle: &mut bool,
    idle_completed: &mut bool,
    sse: &SseSender,
    keepalive_frame: &'static [u8],
) -> Option<bool> {
    let tool_open = hold_for_tools && has_unclosed_tool_envelope(final_text, tool_nonce);
    if !final_text.is_empty() && !tool_open {
        *completed = true;
        *exited_via_idle = true;
        if !candidate_finished {
            *idle_completed = true;
        }
        return Some(true);
    }
    if !sse.send(bytes::Bytes::from_static(keepalive_frame)).await {
        return None;
    }
    Some(false)
}

/// Records the first time-to-first-byte sample if unset.
pub(crate) fn record_stream_ttfb(
    started: Instant,
    ttfb_ms: &mut Option<u64>,
    abort_telem: &mut AbortTelemetryGuard,
) {
    if ttfb_ms.is_none() {
        let ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
        *ttfb_ms = Some(ms);
        abort_telem.ttfb_ms = Some(ms);
    }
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
    env: &crate::gateway::environment::EnvSnapshot,
    credit: &UsageCredit,
    session_lease: Option<crate::gateway::session_affinity::SessionLease>,
    abort_telem: &mut AbortTelemetryGuard,
    mut retained: FailedAttemptRetention,
    mut account_id: String,
    refresh_token: &str,
    model_id: &str,
    credential_generation: u64,
    result: Result<TurnResult, GatewayFault>,
    failure_recorded: bool,
    partial_fallback: bool,
    verify_model: bool,
    any_thought_emitted: bool,
    emitted_text: &str,
    can_stream_deltas: bool,
    elapsed_ms: u64,
    total_retries: u64,
    revisions: u32,
    timings: Option<RequestTimingsSnapshot>,
) {
    if result.as_ref().is_ok_and(|turn| !turn.incomplete)
        && !partial_fallback
        && let Some(head_ms) = timings
            .as_ref()
            .and_then(RequestTimingsSnapshot::winning_head_ms)
    {
        pool_bg.stats().record_head(&account_id, model_id, head_ms);
    }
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
                credential_generation,
                err,
            );
        }
        Err(_) => {}
    }
    let result = result.map_err(|err| {
        let best = retained.resolve_into(err, Some(account_id.clone()), true, &mut account_id);
        abort_telem.account_id.clone_from(&account_id);
        if emitted_text.is_empty()
            && !any_thought_emitted
            && matches!(
                protocol,
                StreamProtocol::OpenAiChat { .. } | StreamProtocol::OpenAiResponses { .. }
            )
        {
            crate::gateway::output_recovery::maybe_map_terminal_generation_failed(
                best,
                matches!(protocol, StreamProtocol::OpenAiResponses { .. }),
                crate::gateway::environment::parse_terminal_generation_failed_env(env)
                    .unwrap_or(false),
                true,
            )
        } else {
            best
        }
    });
    let outcome_for_lease = match &result {
        Ok(_) => Ok(()),
        Err(err) => Err(matches!(
            err.kind(),
            crate::gateway::error::FaultKind::Client | crate::gateway::error::FaultKind::Abandoned
        )),
    };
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
    if let Some(lease) = session_lease {
        let aborted = sse
            .aborted_flag()
            .load(std::sync::atomic::Ordering::Acquire)
            || sse
                .timed_out_flag()
                .load(std::sync::atomic::Ordering::Acquire);
        if !aborted {
            match outcome_for_lease {
                Ok(()) => lease.record_success(&account_id),
                Err(benign) => lease.record_failure(Some(&account_id), model_id, benign),
            }
        }
    }
}

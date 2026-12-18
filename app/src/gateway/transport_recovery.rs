//! Stateless transport-error retry policy, completed-turn salvage, mid-stream prose
//! continuation prompts, overlap stripping, and bounded incomplete-partial fallback for
//! transient HTTP/2 drops (`NATIVE_STREAM_CLOSED_EARLY`, `NATIVE_STREAM_RESET`, etc.).

use std::sync::Mutex;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use serde_json::json;
use url::Url;

use crate::gateway::accounts::AccountManager;
use crate::gateway::environment::EnvSnapshot;
use crate::gateway::error::GatewayFault;
use crate::gateway::generic_replies::GenericReplies;
use crate::gateway::native_tool_diag::NativeToolTurnTracker;
use crate::gateway::provider::{
    CandidateAccount, OutputVerifyInput, open_h2_with_token_retry_stream, remaining_budget,
    verify_native_output,
};
use crate::gateway::streaming_format::SseSender;
use crate::openai::contract::NormalizedChatRequest;
use crate::openai::response::TurnResult;
use crate::wire::oauth::OAuthProfile;
use crate::wire::robin::{NativeAttachment, TurnWireOptions, build_turn_wire};
use crate::wire::transport::H2Stream;

pub(crate) const MAX_SAME_ACCOUNT_TRANSPORT_RETRIES: usize = 2;
pub(crate) const MAX_OPEN_TRANSPORT_RETRIES: usize = 1;
pub(crate) const MIN_PARTIAL_DELIVERY_BYTES: usize = 2_048;
const CONTINUATION_TAIL_MAX_BYTES: usize = 2_048;
const CONTINUATION_OVERLAP_WINDOW_BYTES: usize = 256;
const MIN_OVERLAP_BYTES: usize = 4;

/// Best-effort flush of any staged rotated refresh token without recording a turn success or
/// cooldown failure (used on incomplete partial delivery paths).
pub(crate) fn flush_account_rotated_token(
    store_mu: &Mutex<crate::gateway::state::StateStore>,
    accounts_mu: &Mutex<AccountManager>,
    account_id: &str,
) {
    if let (Ok(mut store), Ok(mut accts)) = (store_mu.lock(), accounts_mu.lock())
        && let Err(err) = accts.flush_rotated_refresh_token(&mut store, account_id)
    {
        eprintln!("account.rotation_persist_failed {}", err.code);
    }
}

/// Returns `true` when `fault` represents a transient upstream transport drop/reset that is
/// safe to retry on a freshly dialed HTTP/2 connection.
#[must_use]
pub(crate) fn is_transient_transport_fault(fault: &GatewayFault) -> bool {
    fault.is_transport_closed_early()
        || matches!(
            fault.code.as_str(),
            "NATIVE_STREAM_CLOSED_EARLY"
                | "NATIVE_STREAM_RESET"
                | "NATIVE_CONNECTION_FAILED"
                | "NATIVE_STREAM_FAILED"
        )
}

/// Computes a bounded jittered backoff delay for transient transport retries, returning `None`
/// once `round >= max_retries` or when insufficient wall-clock headroom remains before `ceiling`.
#[must_use]
pub(crate) fn transport_retry_delay(
    round: usize,
    max_retries: usize,
    attempt_budget: Duration,
    ceiling: Instant,
) -> Option<Duration> {
    if round >= max_retries {
        return None;
    }
    let base_ms: u64 = if round == 0 { 250 } else { 1_000 };
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0u64, |d| u64::from(d.subsec_nanos()));
    let pct = 80 + (nanos % 41); // 80..=120%
    let jittered_ms = base_ms.saturating_mul(pct) / 100;
    let max_wait = attempt_budget / 4;
    let wait = Duration::from_millis(jittered_ms).min(max_wait);
    let min_headroom = (attempt_budget / 5).min(Duration::from_secs(5));
    let rem = ceiling.saturating_duration_since(Instant::now());
    (rem > wait.saturating_add(min_headroom)).then_some(wait)
}

/// Refreshes a per-attempt deadline to `attempt_budget` from now, clamped by `ceiling`.
#[must_use]
pub(crate) fn refreshed_attempt_deadline(attempt_budget: Duration, ceiling: Instant) -> Instant {
    (Instant::now() + attempt_budget).min(ceiling)
}

/// Shared unary/streaming downgrade backoff delay helper with `±15%` jitter (`A-013`, `A-023`).
#[must_use]
pub(crate) fn downgrade_backoff_wait(
    backoff_round: usize,
    max_retries: u64,
    deadline: Instant,
    schedule_secs: &[u64],
) -> Option<Duration> {
    if u64::try_from(backoff_round).unwrap_or(u64::MAX) >= max_retries {
        return None;
    }
    let last_secs = schedule_secs.last().copied().unwrap_or(5);
    let base_ms = schedule_secs
        .get(backoff_round)
        .copied()
        .unwrap_or(last_secs)
        .saturating_mul(1_000);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0u64, |d| u64::from(d.subsec_nanos()));
    // ±15% jitter: 85..=115% of base_ms, clamped >= 1ms.
    let pct = 85 + (nanos % 31);
    let wait = Duration::from_millis(base_ms.saturating_mul(pct).div_ceil(100).max(1));
    let left = remaining_budget(deadline).ok()?;
    (left > wait.saturating_add(Duration::from_secs(5))).then_some(wait)
}

/// Whether upstream output passed verification and generic-reply checks with no open tool tag.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OutputHealth {
    Clean,
    Blocked,
}

/// Guards for salvaging a finished answer after a late transient transport close.
#[derive(Debug, Clone, Copy)]
pub(crate) struct SalvageCheck<'a> {
    pub finished: bool,
    pub final_text: &'a str,
    pub health: OutputHealth,
}

/// Returns `true` when `err` carries actual upstream transport-close/reset evidence (excluding
/// local frame-limit or trailer-drain-limit failures such as `NATIVE_TRAILER_DRAIN_LIMIT`).
#[must_use]
fn has_transport_close_evidence(err: &GatewayFault) -> bool {
    err.is_transport_closed_early()
        || matches!(
            err.code.as_str(),
            "NATIVE_STREAM_CLOSED_EARLY" | "NATIVE_STREAM_RESET"
        )
}

/// Returns `true` when an upstream transport close arrived *after* the model already finished
/// its answer cleanly, so salvaging `final_text` avoids discarding a completed turn.
#[must_use]
pub(crate) fn can_salvage_completed_on_close(err: &GatewayFault, check: SalvageCheck<'_>) -> bool {
    has_transport_close_evidence(err)
        && check.finished
        && !check.final_text.trim().is_empty()
        && check.health == OutputHealth::Clean
}

/// Guards for delivering a verified large partial response when all transport retries exhaust.
#[derive(Debug, Clone, Copy)]
pub(crate) struct PartialCheck<'a> {
    pub final_text: &'a str,
    pub has_response_format: bool,
    pub health: OutputHealth,
    pub has_tool_calls: bool,
    pub post_output_idle_stall: bool,
}

/// Returns `true` when an exhausted transport close (or post-output idle stall) already delivered
/// a verified partial response (`>= MIN_PARTIAL_DELIVERY_BYTES`, verified tool calls, or
/// post-output idle stall with visible text) that can finalize as `incomplete`.
#[must_use]
pub(crate) fn can_deliver_incomplete_partial(err: &GatewayFault, check: PartialCheck<'_>) -> bool {
    let eligible_err = has_transport_close_evidence(err)
        || (check.post_output_idle_stall && err.code == "NATIVE_STREAM_IDLE_TIMEOUT");
    let has_usable_output = (!check.final_text.trim().is_empty()
        && (check.final_text.len() >= MIN_PARTIAL_DELIVERY_BYTES || check.post_output_idle_stall))
        || check.has_tool_calls;
    eligible_err
        && has_usable_output
        && !check.has_response_format
        && check.health == OutputHealth::Clean
}

fn evaluate_output_health(
    tool_open: bool,
    verify_in: &OutputVerifyInput<'_>,
    generic_replies: &GenericReplies,
    base_user_text: &str,
) -> OutputHealth {
    if !tool_open
        && verify_native_output(verify_in).is_ok()
        && generic_replies
            .finished_text_fault_for_prompt(verify_in.text, Some(base_user_text), None)
            .is_none()
    {
        OutputHealth::Clean
    } else {
        OutputHealth::Blocked
    }
}

/// Salvages a completed answer when a late transient transport close interrupts trailer drain,
/// then runs standard output verification when `stream_err` is empty.
pub(crate) fn salvage_or_verify_output(
    stream_err: &mut Option<GatewayFault>,
    completed: &mut bool,
    candidate_finished: bool,
    tool_open: bool,
    verify_in: &OutputVerifyInput<'_>,
    generic_replies: &GenericReplies,
    base_user_text: &str,
) {
    if let Some(ref err) = *stream_err {
        let health = evaluate_output_health(tool_open, verify_in, generic_replies, base_user_text);
        if can_salvage_completed_on_close(
            err,
            SalvageCheck {
                finished: *completed || candidate_finished,
                final_text: verify_in.text,
                health,
            },
        ) {
            *stream_err = None;
            *completed = true;
        }
    }
    if stream_err.is_none()
        && let Err(e) = verify_native_output(verify_in)
    {
        *stream_err = Some(e);
    }
}

/// Checks whether a verified partial response can be delivered cleanly as `incomplete` after
/// all transport retries are exhausted.
#[must_use]
pub(crate) fn can_deliver_verified_partial(
    err: &GatewayFault,
    text: &str,
    has_response_format: bool,
    tool_open: bool,
    verify_in: &OutputVerifyInput<'_>,
    generic_replies: &GenericReplies,
    base_user_text: &str,
) -> bool {
    let check_in = OutputVerifyInput { text, ..*verify_in };
    let health = evaluate_output_health(tool_open, &check_in, generic_replies, base_user_text);
    can_deliver_incomplete_partial(
        err,
        PartialCheck {
            final_text: text,
            has_response_format,
            health,
            has_tool_calls: false,
            post_output_idle_stall: false,
        },
    )
}

fn ceil_utf8(s: &str, min_byte: usize) -> usize {
    let mut idx = min_byte.min(s.len());
    while idx < s.len() && !s.is_char_boundary(idx) {
        idx += 1;
    }
    idx
}

fn floor_utf8(s: &str, max_byte: usize) -> usize {
    let mut idx = max_byte.min(s.len());
    while idx > 0 && !s.is_char_boundary(idx) {
        idx -= 1;
    }
    idx
}

/// Builds a stateless continuation prompt instructing the model to continue immediately from
/// the exact end of `already_emitted` without repeating previously streamed text.
#[must_use]
pub(crate) fn build_stream_continuation_prompt(
    base_user_text: &str,
    already_emitted: &str,
) -> String {
    let start = ceil_utf8(
        already_emitted,
        already_emitted
            .len()
            .saturating_sub(CONTINUATION_TAIL_MAX_BYTES),
    );
    let tail = already_emitted.get(start..).unwrap_or("");
    format!(
        "{base_user_text}\n\n\
         [SYSTEM CONTINUATION NOTICE]\n\
         The connection dropped mid-response. The text inside <already_sent_tail> has ALREADY \
         been delivered to the user. Continue immediately from the exact final character of \
         <already_sent_tail>. Do NOT repeat any already-sent text and do NOT add meta-commentary \
         about resuming.\n\
         <already_sent_tail>\n{tail}\n</already_sent_tail>"
    )
}

/// Finds the longest exact UTF-8 char-boundary-aligned suffix of `emitted` (bounded to the
/// last `256` bytes and at least `4` bytes long) that matches a prefix of `continuation`.
/// Returns the byte offset in `continuation` after the overlapping prefix, or `0` if none.
#[must_use]
pub(crate) fn find_continuation_overlap(emitted: &str, continuation: &str) -> usize {
    if emitted.len() < MIN_OVERLAP_BYTES || continuation.len() < MIN_OVERLAP_BYTES {
        return 0;
    }
    let max_len = emitted
        .len()
        .min(continuation.len())
        .min(CONTINUATION_OVERLAP_WINDOW_BYTES);
    let window_start = ceil_utf8(emitted, emitted.len().saturating_sub(max_len));
    let mut pos = window_start;
    while emitted.len().saturating_sub(pos) >= MIN_OVERLAP_BYTES {
        if let Some(suffix) = emitted.get(pos..)
            && continuation.starts_with(suffix)
        {
            return suffix.len();
        }
        pos = ceil_utf8(emitted, pos.saturating_add(1));
        if pos >= emitted.len() {
            break;
        }
    }
    let trim_start = continuation
        .bytes()
        .take_while(|b| matches!(b, b' ' | b'\n' | b'\r' | b'\t'))
        .count();
    if trim_start > 0
        && let Some(trimmed) = continuation.get(trim_start..)
        && trimmed.len() >= MIN_OVERLAP_BYTES
    {
        let sub_max = emitted
            .len()
            .min(trimmed.len())
            .min(CONTINUATION_OVERLAP_WINDOW_BYTES);
        let sub_start = ceil_utf8(emitted, emitted.len().saturating_sub(sub_max));
        let mut p = sub_start;
        while emitted.len().saturating_sub(p) >= MIN_OVERLAP_BYTES {
            if let Some(suffix) = emitted.get(p..)
                && trimmed.starts_with(suffix)
            {
                return floor_utf8(continuation, trim_start.saturating_add(suffix.len()));
            }
            p = ceil_utf8(emitted, p.saturating_add(1));
            if p >= emitted.len() {
                break;
            }
        }
    }
    0
}

/// Resolves the live incremental slice of `final_text` during continuation mode, holding until
/// the full candidate overlap window (including leading whitespace ignored by the matcher) is
/// available so a long repeated suffix is never prematurely committed at offset 0.
#[must_use]
pub(crate) fn resolve_continuation_view<'a>(
    prefix: Option<&str>,
    overlap: &mut Option<usize>,
    final_text: &'a str,
) -> &'a str {
    let Some(prefix) = prefix else {
        return final_text;
    };
    let trim_start = final_text
        .bytes()
        .take_while(|b| matches!(b, b' ' | b'\n' | b'\r' | b'\t'))
        .count();
    let needed = trim_start.saturating_add(prefix.len().min(CONTINUATION_OVERLAP_WINDOW_BYTES));
    if overlap.is_none() && final_text.len() >= needed {
        *overlap = Some(find_continuation_overlap(prefix, final_text));
    }
    overlap.and_then(|ov| final_text.get(ov..)).unwrap_or("")
}

/// Joins `continuation_prefix` (if active) with `final_text` after stripping any boundary overlap.
#[must_use]
pub(crate) fn combine_continuation_text(
    prefix: Option<&str>,
    overlap: Option<usize>,
    final_text: &str,
) -> String {
    let Some(prefix) = prefix else {
        return final_text.to_string();
    };
    let ov = overlap.unwrap_or_else(|| find_continuation_overlap(prefix, final_text));
    let mut combined = String::with_capacity(
        prefix
            .len()
            .saturating_add(final_text.len().saturating_sub(ov)),
    );
    combined.push_str(prefix);
    if let Some(tail) = final_text.get(ov..) {
        combined.push_str(tail);
    }
    combined
}

/// Shared context for reopening an HTTP/2 stream during streaming backoff or continuation.
pub(crate) struct StreamReopenCtx<'a> {
    pub sse: &'a SseSender,
    pub keepalive_interval: Duration,
    pub keepalive_frame: &'static [u8],
    pub accounts_mu: &'a Mutex<AccountManager>,
    pub profile: Option<&'a OAuthProfile>,
    pub token_endpoint: &'a str,
    pub rpc_url: &'a Url,
    pub grpc_timeout: Duration,
    pub env: &'a EnvSnapshot,
}

/// Sleeps `wait` with SSE keepalives, checks remaining budget, and reopens an HTTP/2 stream
/// while driving SSE keepalives. Returns `None` if the downstream SSE client disconnected.
pub(crate) async fn sleep_and_reopen_stream(
    rc: &StreamReopenCtx<'_>,
    candidate: &CandidateAccount,
    wait: Duration,
    wire_bytes: Bytes,
    deadline: Instant,
) -> Option<Result<H2Stream, GatewayFault>> {
    if !rc
        .sse
        .sleep_or_disconnect(wait, rc.keepalive_interval, rc.keepalive_frame)
        .await
        || !rc
            .sse
            .maybe_keepalive(rc.keepalive_interval, rc.keepalive_frame)
            .await
    {
        return None;
    }
    let budget = match remaining_budget(deadline) {
        Ok(b) => b,
        Err(e) => return Some(Err(e)),
    };
    rc.sse
        .drive_with_keepalive(
            open_h2_with_token_retry_stream(
                rc.accounts_mu,
                rc.profile,
                candidate,
                rc.token_endpoint,
                rc.rpc_url,
                wire_bytes,
                budget,
                rc.grpc_timeout,
                rc.env,
            ),
            rc.keepalive_interval,
            rc.keepalive_frame,
        )
        .await
}

/// Attempts one seamless mid-stream prose continuation reopen after a transient transport drop.
/// Returns `None` if the SSE client disconnected, `Some(Some(stream))` on success, or
/// `Some(None)` if continuation could not be started (caller may fall back to partial delivery).
#[expect(
    clippy::too_many_arguments,
    reason = "shared mid-stream continuation wire rebuild and H2 reopen"
)]
pub(crate) async fn try_reopen_continuation(
    rc: &StreamReopenCtx<'_>,
    candidate: &CandidateAccount,
    base_user_text: &str,
    emitted_text: &str,
    uploaded_media: &[NativeAttachment],
    mode_category: u8,
    thinking_level: u8,
    temporary_chat: bool,
    allow_native_tools: bool,
    progress_budget: Duration,
    progress_ceiling: Instant,
    deadline: &mut Instant,
) -> Option<Option<H2Stream>> {
    let Some(wait) = transport_retry_delay(0, 1, progress_budget, progress_ceiling) else {
        return Some(None);
    };
    crate::wire::h2_pool::evict_all_for_origin(rc.rpc_url);
    *deadline = refreshed_attempt_deadline(progress_budget, progress_ceiling);
    let Ok(rebuilt) = build_turn_wire(&TurnWireOptions {
        user_text: build_stream_continuation_prompt(base_user_text, emitted_text),
        system_text: None,
        images: uploaded_media.to_vec(),
        mode_category,
        thinking_level,
        temporary_chat,
        allow_native_tools,
        image_generation: false,
    }) else {
        return Some(None);
    };
    let res = sleep_and_reopen_stream(rc, candidate, wait, Bytes::from(rebuilt), *deadline).await?;
    Some(res.ok())
}

/// Outcome of deciding whether a unary transport drop can retry on a fresh socket or deliver
/// an incomplete partial response before recording an account failure.
pub(crate) enum UnaryTransportAction {
    RetryFresh,
    DeliverPartial,
    ContinueFailure,
}

/// Rebuilds wire bytes for a same-account streaming retry when the active candidate carries
/// uploaded image attachments; reuses `default_wire` for text-only requests.
pub(crate) fn active_candidate_wire(
    default_wire: &Bytes,
    base_user_text: &str,
    uploaded_media: &[NativeAttachment],
    mode_category: u8,
    thinking_level: u8,
    temporary_chat: bool,
    allow_native_tools: bool,
) -> Result<Bytes, GatewayFault> {
    if uploaded_media.is_empty() {
        return Ok(default_wire.clone());
    }
    build_turn_wire(&TurnWireOptions {
        user_text: base_user_text.to_string(),
        system_text: None,
        images: uploaded_media.to_vec(),
        mode_category,
        thinking_level,
        temporary_chat,
        allow_native_tools,
        image_generation: false,
    })
    .map(Bytes::from)
    .map_err(|_| GatewayFault::new("PROMPT_TOO_LARGE", 413))
}

/// Runs a same-account pre-output stream reopen, counting each attempted transport reopen and
/// consuming any remaining transport retry budget if reopening fails transiently.
/// Returns `None` if the downstream SSE client disconnected.
#[expect(
    clippy::too_many_arguments,
    reason = "shared pre-output transport/downgrade reopen loop"
)]
pub(crate) async fn reopen_stream_with_retry_budget(
    rc: &StreamReopenCtx<'_>,
    candidate: &CandidateAccount,
    initial_wait: Duration,
    is_transport_retry: bool,
    wire_bytes: Bytes,
    transport_retries: &mut usize,
    backoff_round: &mut usize,
    progress_budget: Duration,
    progress_ceiling: Instant,
    deadline: &mut Instant,
) -> Option<Result<H2Stream, GatewayFault>> {
    let mut wait = initial_wait;
    loop {
        if is_transport_retry {
            *transport_retries += 1;
            *deadline = refreshed_attempt_deadline(progress_budget, progress_ceiling);
        }
        let res =
            sleep_and_reopen_stream(rc, candidate, wait, wire_bytes.clone(), *deadline).await?;
        match res {
            Ok(stream) => {
                if !is_transport_retry {
                    *backoff_round += 1;
                }
                return Some(Ok(stream));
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

/// Handles origin H2 eviction, bounded same-account retry sleep, and verified partial retention
/// & fallback for a unary turn hit by a transient transport fault.
#[expect(
    clippy::too_many_arguments,
    reason = "centralized unary transport retry and partial-delivery policy"
)]
pub(crate) async fn handle_unary_transport_fault(
    err: &GatewayFault,
    rpc_url: &Url,
    no_alt_account: bool,
    transport_retries: &mut usize,
    timeout: Duration,
    deadline: Instant,
    final_text: &str,
    has_response_format: bool,
    tool_open: bool,
    verify_in: &OutputVerifyInput<'_>,
    generic_replies: &GenericReplies,
    current_user_text: &str,
    retained_partial: &mut Option<String>,
) -> UnaryTransportAction {
    if !is_transient_transport_fault(err) {
        return UnaryTransportAction::ContinueFailure;
    }
    crate::wire::h2_pool::evict_all_for_origin(rpc_url);
    if !no_alt_account {
        return UnaryTransportAction::ContinueFailure;
    }
    if can_deliver_verified_partial(
        err,
        final_text,
        has_response_format,
        tool_open,
        verify_in,
        generic_replies,
        current_user_text,
    ) && retained_partial
        .as_ref()
        .is_none_or(|prev| final_text.len() > prev.len())
    {
        *retained_partial = Some(final_text.to_string());
    }
    if let Some(wait) = transport_retry_delay(
        *transport_retries,
        MAX_SAME_ACCOUNT_TRANSPORT_RETRIES,
        timeout,
        deadline,
    ) {
        tokio::time::sleep(wait).await;
        *transport_retries += 1;
        return UnaryTransportAction::RetryFresh;
    }
    if retained_partial.is_some() {
        return UnaryTransportAction::DeliverPartial;
    }
    UnaryTransportAction::ContinueFailure
}

/// Evicts pooled H2 connections and sleeps bounded backoff before retrying a transient
/// stream-open failure; returns `true` when the caller should retry.
pub(crate) async fn maybe_retry_open_transport(
    err: &GatewayFault,
    rpc_url: &Url,
    retries: &mut usize,
    attempt_budget: Duration,
    deadline: Instant,
) -> bool {
    if !is_transient_transport_fault(err) {
        return false;
    }
    let Some(wait) = transport_retry_delay(
        *retries,
        MAX_OPEN_TRANSPORT_RETRIES,
        attempt_budget,
        deadline,
    ) else {
        return false;
    };
    crate::wire::h2_pool::evict_all_for_origin(rpc_url);
    tokio::time::sleep(wait).await;
    *retries += 1;
    true
}

/// Rebuilds wire payload for a prompt retry (tool-drift / malformed-tool splice) and reopens
/// the HTTP/2 stream with SSE keepalives. Returns `None` if the SSE client disconnected.
#[expect(
    clippy::too_many_arguments,
    reason = "shared streaming prompt-rebuild and H2 reopen helper"
)]
pub(crate) async fn reopen_stream_with_prompt(
    rc: &StreamReopenCtx<'_>,
    candidate: &CandidateAccount,
    prompt: String,
    uploaded_media: &[NativeAttachment],
    mode_category: u8,
    thinking_level: u8,
    temporary_chat: bool,
    allow_native_tools: bool,
    deadline: Instant,
) -> Option<Result<H2Stream, GatewayFault>> {
    if !rc
        .sse
        .maybe_keepalive(rc.keepalive_interval, rc.keepalive_frame)
        .await
    {
        return None;
    }
    let Ok(budget) = remaining_budget(deadline) else {
        return Some(Err(GatewayFault::new("NATIVE_TURN_TIMEOUT", 504)));
    };
    let Ok(rebuilt) = build_turn_wire(&TurnWireOptions {
        user_text: prompt,
        system_text: None,
        images: uploaded_media.to_vec(),
        mode_category,
        thinking_level,
        temporary_chat,
        allow_native_tools,
        image_generation: false,
    }) else {
        return Some(Err(GatewayFault::new("PROMPT_TOO_LARGE", 413)));
    };
    rc.sse
        .drive_with_keepalive(
            open_h2_with_token_retry_stream(
                rc.accounts_mu,
                rc.profile,
                candidate,
                rc.token_endpoint,
                rc.rpc_url,
                Bytes::from(rebuilt),
                budget,
                rc.grpc_timeout,
                rc.env,
            ),
            rc.keepalive_interval,
            rc.keepalive_frame,
        )
        .await
}

/// Applies verified native search / `YouTube` annotations and diagnostic metadata onto `turn`.
pub(crate) fn apply_native_tool_metadata(
    tracker: &NativeToolTurnTracker,
    turn: &mut TurnResult,
    normalized: &NormalizedChatRequest,
    observed_thinking_level: Option<u64>,
    resolved_mode: Option<u64>,
    yt_cleaned_up: Option<bool>,
) -> Result<(), GatewayFault> {
    let annotations = tracker.verify_and_build_annotations_with_mode(
        &turn.content,
        normalized.model.id,
        normalized.thinking_level,
        observed_thinking_level,
        resolved_mode,
        normalized.model.mode_category,
        normalized.native_search.is_auto(),
    )?;
    let mapped_count = annotations.len();
    turn.annotations = annotations;
    if let Some(obs_tl) = observed_thinking_level
        && let Ok(tl_u8) = u8::try_from(obs_tl)
    {
        turn.thinking_level = tl_u8;
    }
    if normalized.native_search.is_enabled() {
        let reported = tracker.expected_final_observed;
        let sources = if reported {
            crate::gateway::native_tool_diag::extract_native_search_sources(tracker)
        } else {
            Vec::new()
        };
        let source_format = if !reported {
            "answer_text; search_not_invoked"
        } else if mapped_count > 0 {
            "url_citation_annotations"
        } else {
            "answer_text; no_public_web_annotations"
        };
        turn.native_search = Some(json!({
            "provider": "gemini",
            "mode": if normalized.native_search.is_auto() { "auto" } else { "required" },
            "evidence": if reported {
                "upstream_final_tool_invocation"
            } else {
                "google_final_invocation_not_reported"
            },
            "googleToolReported": reported,
            "googleToolStatusCount": tracker.google_tool_status_count,
            "googleFinalInvocationCount": tracker.google_final_invocation_count,
            "revisionCount": tracker.revision_count,
            "structuredCitationCount": tracker.citations.len(),
            "structuredSourceCount": tracker.web_sources.len(),
            "mappedAnnotationCount": mapped_count,
            "sources": sources,
            "sourceFormat": source_format,
        }));
    }
    if normalized.native_youtube {
        turn.native_youtube = Some(json!({
            "provider": "gemini",
            "evidence": "upstream_final_tool_invocation",
            "youtubeToolReported": true,
            "youtubeToolStatusCount": tracker.youtube_tool_status_count,
            "youtubeFinalInvocationCount": tracker.youtube_final_invocation_count,
            "revisionCount": tracker.revision_count,
            "conversationCleanedUp": yt_cleaned_up,
        }));
    }
    Ok(())
}

/// Builds the request wire bytes for a unary turn attempt, reusing `default_wire` when no
/// retry prompt override or uploaded media attachments require rebuilding.
pub(crate) fn build_unary_wire_for_attempt(
    default_wire: &Bytes,
    base_user_text: &str,
    override_user_text: Option<&str>,
    uploaded_media: Option<&[NativeAttachment]>,
    normalized: &NormalizedChatRequest,
) -> Result<Bytes, GatewayFault> {
    if override_user_text.is_none() && uploaded_media.is_none() {
        return Ok(default_wire.clone());
    }
    build_turn_wire(&TurnWireOptions {
        user_text: override_user_text.unwrap_or(base_user_text).to_string(),
        system_text: None,
        images: uploaded_media.map_or_else(Vec::new, ToOwned::to_owned),
        mode_category: normalized.model.mode_category,
        thinking_level: normalized.thinking_level,
        temporary_chat: crate::openai::models::use_temporary_chat(
            normalized.model.mode_category,
            normalized.native_youtube,
        ),
        allow_native_tools: normalized.native_search.is_enabled() || normalized.native_youtube,
        image_generation: false,
    })
    .map(Bytes::from)
    .map_err(|_| GatewayFault::new("PROMPT_TOO_LARGE", 413))
}

/// Selects a same-account pre-output backoff delay for either a transient transport drop
/// (`Some((wait, true))`) or a single-account quota downgrade (`Some((wait, false))`).
#[must_use]
pub(crate) fn pre_output_reopen_plan(
    err: &GatewayFault,
    transport_retries: usize,
    progress_budget: Duration,
    progress_ceiling: Instant,
    backoff_round: usize,
    downgrade_backoff_retries: u64,
    deadline: Instant,
) -> Option<(Duration, bool)> {
    if is_transient_transport_fault(err) {
        transport_retry_delay(
            transport_retries,
            MAX_SAME_ACCOUNT_TRANSPORT_RETRIES,
            progress_budget,
            progress_ceiling,
        )
        .map(|wait| (wait, true))
    } else if matches!(
        err.code.as_str(),
        "NATIVE_QUOTA_INSUFFICIENT" | "MODEL_DOWNGRADE_REJECTED"
    ) {
        crate::gateway::streaming_format::downgrade_backoff_delay_for(
            &err.code,
            backoff_round,
            downgrade_backoff_retries,
            deadline,
        )
        .map(|wait| (wait, false))
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn overlap_strips_exact_and_utf8_safe_suffix() {
        let emitted = "Part one is complete. Next we inspect the pool.";
        let cont = "Next we inspect the pool. Part two finishes cleanly.";
        let ov = find_continuation_overlap(emitted, cont);
        assert_eq!(cont.get(ov..), Some(" Part two finishes cleanly."));

        let utf8_emitted = "分析第一部分完成。接下来检查连接池。";
        let utf8_cont = "接下来检查连接池。第二部分结束。";
        let ov2 = find_continuation_overlap(utf8_emitted, utf8_cont);
        assert_eq!(utf8_cont.get(ov2..), Some("第二部分结束。"));

        assert_eq!(find_continuation_overlap("abc", "abc"), 0);
        assert_eq!(
            find_continuation_overlap("hello world", "brand new text"),
            0
        );
    }

    #[test]
    fn retry_delay_respects_max_retries_and_ceiling_headroom() {
        let ceiling = Instant::now() + Duration::from_secs(60);
        let d0 = transport_retry_delay(0, 2, Duration::from_secs(120), ceiling).unwrap();
        assert!(d0 >= Duration::from_millis(200) && d0 <= Duration::from_millis(300));
        let d1 = transport_retry_delay(1, 2, Duration::from_secs(120), ceiling).unwrap();
        assert!(d1 >= Duration::from_millis(800) && d1 <= Duration::from_millis(1_200));
        assert!(transport_retry_delay(2, 2, Duration::from_secs(120), ceiling).is_none());

        let tight = Instant::now() + Duration::from_secs(2);
        assert!(transport_retry_delay(0, 2, Duration::from_secs(120), tight).is_none());
    }

    #[test]
    fn salvage_and_partial_guards_enforce_invariants() {
        let closed = GatewayFault::new("NATIVE_STREAM_CLOSED_EARLY", 502);
        let auth = GatewayFault::new("NATIVE_AUTH_REJECTED", 401);
        assert!(can_salvage_completed_on_close(
            &closed,
            SalvageCheck {
                finished: true,
                final_text: "done",
                health: OutputHealth::Clean,
            }
        ));
        assert!(!can_salvage_completed_on_close(
            &closed,
            SalvageCheck {
                finished: true,
                final_text: "done",
                health: OutputHealth::Blocked,
            }
        ));
        assert!(!can_salvage_completed_on_close(
            &auth,
            SalvageCheck {
                finished: true,
                final_text: "done",
                health: OutputHealth::Clean,
            }
        ));

        let big_ok = "a".repeat(2_048);
        let big_ws = " ".repeat(2_048);
        let small = "a".repeat(2_047);
        let drain_err = GatewayFault::new("NATIVE_TRAILER_DRAIN_LIMIT", 502);
        let generic_fail = GatewayFault::new("NATIVE_STREAM_FAILED", 502);
        assert!(!can_salvage_completed_on_close(
            &drain_err,
            SalvageCheck {
                finished: true,
                final_text: "done",
                health: OutputHealth::Clean,
            }
        ));
        assert!(!can_salvage_completed_on_close(
            &generic_fail,
            SalvageCheck {
                finished: true,
                final_text: "done",
                health: OutputHealth::Clean,
            }
        ));
        assert!(can_deliver_incomplete_partial(
            &closed,
            PartialCheck {
                final_text: &big_ok,
                has_response_format: false,
                health: OutputHealth::Clean,
                has_tool_calls: false,
                post_output_idle_stall: false,
            }
        ));
        assert!(!can_deliver_incomplete_partial(
            &closed,
            PartialCheck {
                final_text: &big_ws,
                has_response_format: false,
                health: OutputHealth::Clean,
                has_tool_calls: false,
                post_output_idle_stall: false,
            }
        ));
        assert!(!can_deliver_incomplete_partial(
            &closed,
            PartialCheck {
                final_text: &small,
                has_response_format: false,
                health: OutputHealth::Clean,
                has_tool_calls: false,
                post_output_idle_stall: false,
            }
        ));
        assert!(!can_deliver_incomplete_partial(
            &closed,
            PartialCheck {
                final_text: &big_ok,
                has_response_format: true,
                health: OutputHealth::Clean,
                has_tool_calls: false,
                post_output_idle_stall: false,
            }
        ));
    }
}

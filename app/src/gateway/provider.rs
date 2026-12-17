//! Live `ProcessQuery` HTTP/2 turn execution with OAuth token refresh & `401` eviction retry,
//! single-deadline budget enforcement, centralized multi-account failover & downgrade backoff,
//! tool-choice & structured-output validation, and telemetry/audit integration.

use std::collections::BTreeMap;
use std::sync::Mutex;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bytes::{Bytes, BytesMut};
use serde_json::{Value, json};
use url::Url;

use crate::gateway::accounts::AccountManager;
use crate::gateway::environment::EnvSnapshot;
use crate::gateway::error::GatewayFault;
use crate::gateway::generic_replies::GenericReplies;
pub use crate::gateway::image_gen::{
    GeneratedImage, MAX_GENERATED_IMAGE_BYTES, execute_image_generation,
    validate_generated_image_url,
};
use crate::gateway::media_turn::{DEFAULT_CLEANUP_TIMEOUT, delete_native_conversation};
use crate::gateway::media_upload::{
    ExtractedMediaItem, ResolvedAttachments, is_stale_blob_rejection,
};
use crate::gateway::native_tool_diag::{
    MAX_NATIVE_TOOL_PROMPT_BYTES, NativeToolMode, NativeToolTurnTracker, native_search_instruction,
    native_youtube_instruction,
};
use crate::gateway::pool::AccountPool;
pub(crate) use crate::gateway::provider_pool::{
    CandidateAccount, OpenedCandidateStream, StreamOpenContext, check_resolved_mode,
    eligible_candidates_for_model, eligible_candidates_for_model_with_policy, extract_grpc_message,
    extract_grpc_status, extract_grpc_status_strict, map_grpc_status_with_message,
    mark_account_model_verified, open_h2_with_token_retry, open_h2_with_token_retry_bytes,
    open_streaming_candidate, record_account_turn_failure, record_account_turn_success,
    remaining_budget, resolve_access_token, resolve_post_text_idle_timeout,
    send_h2_with_token_retry, should_failover_fault, upload_turn_media_for_candidate_detailed,
};
use crate::gateway::state::{StateStore, random_hex};
use crate::gateway::streaming_format::ThoughtAccumulator;
use crate::gateway::telemetry::TelemetryStore;
use crate::openai::contract::{
    NormalizedChatRequest, ToolChoice, build_structured_output_instruction,
    validate_structured_output_text,
};
use crate::openai::response::TurnResult;
use crate::openai::stop_filter::StopSequenceFilter;
use crate::openai::text_filter::strip_grounding_span_markers;
use crate::openai::thinking::ReasoningOutput;
use crate::openai::tool_nonce::{
    ToolDriftCheck, ToolDriftReason, build_tool_drift_retry_prompt,
    build_tool_instruction_with_nonce, detect_tool_drift_reason, extract_nonce_tool_calls,
    new_tool_nonce, strip_builtin_code_exec_tail,
};
use crate::openai::tool_protocol::{
    build_turn_messages, collect_declared_tool_schemas, extract_tool_calls, flatten_messages,
};
use crate::wire::oauth::OAuthProfile;
use crate::wire::protobuf::MAX_MESSAGE_BYTES;
use crate::wire::robin::{
    NATIVE_ORIGIN, NATIVE_RPC_PATH, TurnWireOptions, build_turn_wire, decode_grpc_frames_bytes,
    decode_process_query_frame,
};
use crate::wire::transport::H2ChunkPoll;

/// Once `model_fields.19 == 2` signals candidate completion, wait briefly for `f1003.f2` / trailers.
pub(crate) const CANDIDATE_FINISH_IDLE_TIMEOUT: Duration = Duration::from_millis(500);
/// Bounded trailer-drain window after receiving an explicit `f1003.f2` completion frame (`A-002`).
pub(crate) const TERMINAL_TRAILER_DRAIN_TIMEOUT: Duration = Duration::from_millis(1_500);
/// Short backoff schedule for single-account transient downgrade `429` retries (`A-013`).
const DOWNGRADE_BACKOFF_SECS: [u64; 2] = [4, 9];

#[derive(Debug, Clone)]
pub struct UpstreamEndpoints {
    pub native_origin: String,
    pub token_endpoint: String,
    /// Test-only switch allowing loopback `http://` image downloads; always `false` in production.
    pub allow_insecure_test_downloads: bool,
}

impl Default for UpstreamEndpoints {
    fn default() -> Self {
        Self {
            native_origin: NATIVE_ORIGIN.to_string(),
            token_endpoint: crate::wire::oauth::GOOGLE_TOKEN_ENDPOINT.to_string(),
            allow_insecure_test_downloads: false,
        }
    }
}

#[derive(Debug, Clone)]
pub struct ExecutionOutcome {
    pub turn: TurnResult,
    pub request_id: String,
    pub account_id: String,
    pub attempts: usize,
    pub failovers: usize,
    pub failover_events: Vec<(String, String, String)>,
}

#[derive(Debug, Clone)]
pub struct TurnExecutionError {
    pub fault: GatewayFault,
    pub request_id: String,
    pub attempts: usize,
    pub failovers: usize,
    pub failover_events: Vec<(String, String, String)>,
}

impl TurnExecutionError {
    pub(crate) fn new(fault: GatewayFault, request_id: String, attempts: usize) -> Self {
        Self {
            fault,
            request_id,
            attempts,
            failovers: 0,
            failover_events: Vec::new(),
        }
    }

    pub(crate) fn with_failover_events(mut self, events: Vec<(String, String, String)>) -> Self {
        self.failovers = events.len();
        self.failover_events = events;
        self
    }
}

pub(crate) struct PreparedTurn {
    pub request_id: String,
    pub candidates: Vec<CandidateAccount>,
    pub profile: Option<OAuthProfile>,
    /// Total turn budget: the family override from `GATEWAY_GENERATE_TIMEOUTS`, else `timeoutMs`.
    pub timeout: Duration,
    /// The family override, which streams apply per content progress instead of in total.
    pub progress_budget: Option<Duration>,
    pub generic_replies: GenericReplies,
    pub downgrade_backoff_retries: u64,
    pub max_accounts: usize,
    pub wire_bytes: Bytes,
    pub base_user_text: String,
    pub media_items: Vec<ExtractedMediaItem>,
    pub rpc_url: Url,
    pub declared_schemas: BTreeMap<String, Value>,
    pub tool_nonce: Option<String>,
    pub prompt_chars: usize,
}

/// Validates and builds the `ProcessQuery` wire payload and candidate account list
/// shared by both unary (`execute_chat_turn`) and real-time streaming execution.
pub(crate) fn prepare_chat_turn(
    store_mu: &Mutex<StateStore>,
    pool: &AccountPool,
    endpoints: &UpstreamEndpoints,
    raw_body: &Value,
    normalized: &NormalizedChatRequest,
    forced_account_id: Option<&str>,
) -> Result<PreparedTurn, TurnExecutionError> {
    let request_id = format!("req_{}", random_hex(12));
    let (candidates, profile, settings, progress_budget, generic_replies) = {
        let store = store_mu
            .lock()
            .map_err(|err| TurnExecutionError::new(err.into(), request_id.clone(), 0))?;
        let settings = store.settings();
        let list = eligible_candidates_for_model(
            &store,
            pool,
            Some(normalized.model.id),
            forced_account_id,
        );
        let prof = AccountManager::profile_from_store(&store).ok();
        let budget = store.runtime_generate_timeouts.get(normalized.model.id);
        let replies = store.runtime_generic_replies.clone();
        (list, prof, settings, budget, replies)
    };
    // `0` represents the 256 protocol ceiling per Admin Settings & state.rs (`A-033`).
    let max_images = if settings.max_request_images == 0 {
        256
    } else {
        usize::try_from(settings.max_request_images).unwrap_or(256)
    };
    if normalized.has_remote_image && !settings.allow_remote_images {
        return Err(TurnExecutionError::new(
            GatewayFault::new("REMOTE_IMAGES_DISABLED", 403),
            request_id,
            0,
        ));
    }
    if normalized.total_media_count > max_images {
        return Err(TurnExecutionError::new(
            GatewayFault::new("IMAGE_COUNT_EXCEEDED", 413),
            request_id,
            0,
        ));
    }
    if candidates.is_empty() {
        return Err(TurnExecutionError::new(
            GatewayFault::new("NO_AVAILABLE_ACCOUNTS", 503),
            request_id,
            0,
        ));
    }

    // Reuse compiled, annotation-stripped canonical tool declarations (`A-006`, `A-035`, `G-01`).
    let declared_schemas = collect_declared_tool_schemas(&normalized.tools);
    let tool_nonce = (!declared_schemas.is_empty()
        && !matches!(normalized.tool_choice, ToolChoice::None))
    .then(new_tool_nonce);
    let mut system_additions = Vec::new();
    let tool_instr = build_tool_instruction_with_nonce(
        &normalized.tools,
        &normalized.tool_choice,
        normalized.parallel_tool_calls,
        tool_nonce.as_deref(),
    );
    if !tool_instr.is_empty() {
        system_additions.push(tool_instr);
    }
    if let Some(ref rf) = normalized.response_format {
        let rf_instr = build_structured_output_instruction(rf);
        if !rf_instr.is_empty() {
            system_additions.push(rf_instr);
        }
    }
    if normalized.native_search {
        system_additions.push(native_search_instruction().to_string());
    } else if normalized.native_youtube {
        system_additions.push(native_youtube_instruction().to_string());
    }
    let extra_system = if system_additions.is_empty() {
        None
    } else {
        Some(system_additions.join("\n\n"))
    };

    let messages_vec = build_turn_messages(raw_body);
    let flattened = flatten_messages(&messages_vec, extra_system.as_deref())
        .map_err(|e| TurnExecutionError::new(e, request_id.clone(), 0))?;
    let combined_user_text = if flattened.system_text.is_empty() {
        flattened.user_text
    } else {
        format!(
            "[System]\n{}\n\n{}",
            flattened.system_text, flattened.user_text
        )
    };
    if (normalized.native_search || normalized.native_youtube)
        && combined_user_text.len() > MAX_NATIVE_TOOL_PROMPT_BYTES
    {
        let code = if normalized.native_youtube {
            "NATIVE_YOUTUBE_PROMPT_TOO_LARGE"
        } else {
            "NATIVE_SEARCH_PROMPT_TOO_LARGE"
        };
        return Err(TurnExecutionError::new(
            GatewayFault::new(code, 413),
            request_id,
            0,
        ));
    }
    // Enforce byte budget on the actual transmitted prompt including wrapper (`A-044`).
    if settings.max_prompt_bytes > 0
        && combined_user_text.len()
            > usize::try_from(settings.max_prompt_bytes).unwrap_or(usize::MAX)
    {
        return Err(TurnExecutionError::new(
            GatewayFault::new("PROMPT_SIZE_LIMIT", 413),
            request_id,
            0,
        ));
    }
    let prompt_chars = if combined_user_text.is_ascii() {
        combined_user_text.len()
    } else {
        combined_user_text.encode_utf16().count()
    };

    let media_items = crate::gateway::media_upload::extract_media_items_with_limits(
        raw_body,
        settings.allow_remote_images,
        max_images,
    )
    .map_err(|e| TurnExecutionError::new(e, request_id.clone(), 0))?;
    let wire_bytes = Bytes::from(
        build_turn_wire(&TurnWireOptions {
            user_text: combined_user_text.clone(),
            system_text: None,
            images: Vec::new(),
            mode_category: normalized.model.mode_category,
            thinking_level: normalized.thinking_level,
            temporary_chat: !normalized.native_youtube,
            allow_native_tools: normalized.native_search || normalized.native_youtube,
            image_generation: false,
        })
        .map_err(|_| {
            TurnExecutionError::new(
                GatewayFault::new("PROMPT_TOO_LARGE", 413),
                request_id.clone(),
                0,
            )
        })?,
    );

    let rpc_url = Url::parse(&format!(
        "{}{}",
        endpoints.native_origin.trim_end_matches('/'),
        NATIVE_RPC_PATH
    ))
    .map_err(|_| {
        TurnExecutionError::new(
            GatewayFault::new("NATIVE_CONNECTION_FAILED", 502),
            request_id.clone(),
            0,
        )
    })?;

    let max_accounts = if forced_account_id.is_some() {
        1
    } else if pool.policy.allow_failover
        || pool.policy.allow_quota_failover
        || pool.policy.allow_empty_response_failover
        || pool.policy.allow_automatic_recovery
    {
        candidates.len()
    } else {
        1
    };

    Ok(PreparedTurn {
        request_id,
        candidates,
        profile,
        timeout: progress_budget.unwrap_or(Duration::from_millis(settings.timeout_ms)),
        progress_budget,
        generic_replies,
        downgrade_backoff_retries: settings.downgrade_backoff_retries,
        max_accounts,
        wire_bytes,
        base_user_text: combined_user_text,
        media_items,
        rpc_url,
        declared_schemas,
        tool_nonce,
        prompt_chars,
    })
}

/// Executes a non-streaming Chat or Responses turn end-to-end against upstream HTTP/2 `ProcessQuery`,
/// sharing a single request deadline across retries, draining terminal gRPC trailers, and
/// enforcing tool-choice, mode-match, and verification invariants.
#[expect(clippy::too_many_arguments, reason = "internal execution pipeline")]
pub async fn execute_chat_turn(
    store_mu: &Mutex<StateStore>,
    accounts_mu: &Mutex<AccountManager>,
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
        raw_body,
        normalized,
        forced_account_id,
    )?;
    let deadline = Instant::now() + prep.timeout;
    let post_text_idle = resolve_post_text_idle_timeout(env);

    let mut attempts = 0usize;
    let mut last_err = GatewayFault::new("NO_AVAILABLE_ACCOUNTS", 503);
    let mut failover_events: Vec<(String, String, String)> = Vec::new();
    let mut prev_failed: Option<(String, String)> = None;
    let selected: Vec<&CandidateAccount> = prep.candidates.iter().take(prep.max_accounts).collect();
    let mut non_quota_recoveries = 0usize;
    let mut drift_retries = 0usize;
    let mut override_user_text: Option<String> = None;

    for (idx, candidate) in selected.iter().enumerate() {
        let _acct_slot = pool.acquire_account_slot(&candidate.id);
        let mut backoff_round = 0usize;
        let mut uploaded_media: Option<ResolvedAttachments> = None;
        let mut stale_blob_retried = false;
        let mut bypass_media_cache = false;
        loop {
            // Check remaining budget before recording a failover or attempt (`A-023`).
            let budget = match remaining_budget(deadline) {
                Ok(b) => b,
                Err(e) => {
                    return Err(TurnExecutionError::new(e, prep.request_id, attempts)
                        .with_failover_events(failover_events));
                }
            };
            if let Some((from_id, reason)) = prev_failed.take()
                && from_id != candidate.id
            {
                failover_events.push((from_id, candidate.id.clone(), reason));
            }
            attempts += 1;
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
                    budget,
                    env,
                )
                .await
                {
                    Ok(res) => {
                        bypass_media_cache = false;
                        uploaded_media = Some(res);
                    }
                    Err(e) => {
                        record_account_turn_failure(store_mu, accounts_mu, &candidate.id, &e);
                        let retryable = should_failover_fault(&pool.policy, &e);
                        prev_failed = Some((candidate.id.clone(), e.code.clone()));
                        last_err = e;
                        if !retryable {
                            return Err(TurnExecutionError::new(
                                last_err,
                                prep.request_id,
                                attempts,
                            )
                            .with_failover_events(failover_events));
                        }
                        break;
                    }
                }
            }
            let wire_for_call = match (&override_user_text, &uploaded_media) {
                (None, None) => prep.wire_bytes.clone(),
                (user_opt, media_opt) => match build_turn_wire(&TurnWireOptions {
                    user_text: user_opt
                        .clone()
                        .unwrap_or_else(|| prep.base_user_text.clone()),
                    system_text: None,
                    images: media_opt
                        .as_ref()
                        .map(|m| m.attachments.clone())
                        .unwrap_or_default(),
                    mode_category: normalized.model.mode_category,
                    thinking_level: normalized.thinking_level,
                    temporary_chat: !normalized.native_youtube,
                    allow_native_tools: normalized.native_search || normalized.native_youtube,
                    image_generation: false,
                }) {
                    Ok(w) => Bytes::from(w),
                    Err(_) => {
                        return Err(TurnExecutionError::new(
                            GatewayFault::new("PROMPT_TOO_LARGE", 413),
                            prep.request_id,
                            attempts,
                        )
                        .with_failover_events(failover_events));
                    }
                },
            };
            let mut stream = match open_h2_with_token_retry_bytes(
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
                Ok(s) => s,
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
                    record_account_turn_failure(store_mu, accounts_mu, &candidate.id, &e);
                    let retryable = should_failover_fault(&pool.policy, &e);
                    prev_failed = Some((candidate.id.clone(), e.code.clone()));
                    last_err = e;
                    if !retryable {
                        return Err(TurnExecutionError::new(last_err, prep.request_id, attempts)
                            .with_failover_events(failover_events));
                    }
                    break;
                }
            };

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
            let mut resolved_mode = None;
            let mut observed_thinking_level = None;
            let mut native_tracker =
                (normalized.native_search || normalized.native_youtube).then(|| {
                    NativeToolTurnTracker::new(if normalized.native_youtube {
                        NativeToolMode::YoutubeTool
                    } else {
                        NativeToolMode::Google
                    })
                });
            let mut stream_err = None;
            let mut hit_eof = false;

            loop {
                let idle = if candidate_finished && !final_text.is_empty() {
                    Some(CANDIDATE_FINISH_IDLE_TIMEOUT)
                } else if !final_text.is_empty() {
                    Some(post_text_idle)
                } else {
                    None
                };
                match stream.next_chunk(idle).await {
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
                            saw_any_frame = true;
                            if let Some(ref mut tracker) = native_tracker {
                                tracker.observe_frame(frame);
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
                                    if !decoded.thoughts.is_empty() {
                                        let _ = thought_acc.push(&decoded.thoughts);
                                    }
                                    if let Some(t) = decoded.text {
                                        // G-02: abort drifted internal sandbox code-exec immediately when tools are active.
                                        if prep.tool_nonce.is_some()
                                            && strip_builtin_code_exec_tail(&t).1
                                        {
                                            saw_code_exec = true;
                                        }
                                        final_text = t;
                                    }
                                    if decoded.completed {
                                        completed = true;
                                    }
                                    if decoded.candidate_finished {
                                        candidate_finished = true;
                                    }
                                    if decoded.downgrade_reason.is_some() {
                                        downgrade_reason = decoded.downgrade_reason;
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
                        if stream_err.is_some() || completed || saw_code_exec {
                            break;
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
                        }
                        break;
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
                let trailer_res = if hit_eof {
                    stream.trailers().await
                } else if completed && !exited_via_idle {
                    stream
                        .drain_terminal_trailers(TERMINAL_TRAILER_DRAIN_TIMEOUT)
                        .await
                } else {
                    Ok(None)
                };
                match trailer_res {
                    Ok(trailers) => {
                        if let Some(code) = extract_grpc_status(&stream.headers, trailers.as_ref())
                            && code != 0
                        {
                            let msg = extract_grpc_message(&stream.headers, trailers.as_ref());
                            stream_err = Some(map_grpc_status_with_message(code, msg.as_deref()));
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
                stream_err = prep
                    .generic_replies
                    .finished_text_fault(&final_text, telemetry_mu);
            }

            // Best-effort DeleteConversation cleanup for non-temporary native_youtube turns on both
            // success and error paths.
            let yt_cleaned_up = if normalized.native_youtube
                && let Some(cid) = native_tracker
                    .as_ref()
                    .and_then(NativeToolTurnTracker::cleanup_conversation_id)
                    .map(str::to_string)
            {
                Some(
                    delete_native_conversation(
                        accounts_mu,
                        prep.profile.as_ref(),
                        candidate,
                        endpoints,
                        &cid,
                        DEFAULT_CLEANUP_TIMEOUT,
                        env,
                    )
                    .await,
                )
            } else {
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
                record_account_turn_failure(store_mu, accounts_mu, &candidate.id, &e);
                // Single-account downgrade backoff (`A-013`, `A-023`) when no alternative account can run.
                let is_downgrade = e.code == "NATIVE_QUOTA_INSUFFICIENT";
                let retryable = should_failover_fault(&pool.policy, &e);
                let no_alt_account = idx + 1 >= selected.len() || !retryable;
                if is_downgrade
                    && no_alt_account
                    && (backoff_round as u64) < prep.downgrade_backoff_retries
                {
                    let [.., max_backoff] = DOWNGRADE_BACKOFF_SECS;
                    let wait = Duration::from_secs(
                        DOWNGRADE_BACKOFF_SECS
                            .get(backoff_round)
                            .copied()
                            .unwrap_or(max_backoff),
                    );
                    let headroom = Duration::from_secs(5);
                    if let Ok(left) = remaining_budget(deadline)
                        && left > wait.saturating_add(headroom)
                    {
                        tokio::time::sleep(wait).await;
                        backoff_round += 1;
                        continue;
                    }
                }
                prev_failed = Some((candidate.id.clone(), e.code.clone()));
                last_err = e;
                if !retryable {
                    return Err(TurnExecutionError::new(last_err, prep.request_id, attempts)
                        .with_failover_events(failover_events));
                }
                break;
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
                        return Err(TurnExecutionError::new(
                            GatewayFault::new("TOOL_PROTOCOL_DRIFT", 502),
                            prep.request_id,
                            attempts,
                        )
                        .with_failover_events(failover_events));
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
                    if pool.policy.allow_automatic_recovery && non_quota_recoveries < 3 {
                        non_quota_recoveries += 1;
                        continue;
                    }
                    return Err(TurnExecutionError::new(e, prep.request_id, attempts)
                        .with_failover_events(failover_events));
                }
            };

            if let Some(ref tracker) = native_tracker {
                let annotations = match tracker.verify_and_build_annotations(
                    &turn.content,
                    normalized.model.id,
                    normalized.thinking_level,
                    observed_thinking_level,
                    resolved_mode,
                ) {
                    Ok(anns) => anns,
                    Err(e) => {
                        return Err(TurnExecutionError::new(e, prep.request_id, attempts)
                            .with_failover_events(failover_events));
                    }
                };
                let cit_count = annotations.len();
                turn.annotations = annotations;
                if let Some(obs_tl) = observed_thinking_level
                    && let Ok(tl_u8) = u8::try_from(obs_tl)
                {
                    turn.thinking_level = tl_u8;
                }
                if normalized.native_search {
                    turn.native_search = Some(json!({
                        "enabled": true,
                        "verified": true,
                        "toolId": "google",
                        "citationsCount": cit_count,
                        "observedThinkingLevel": observed_thinking_level,
                        "resolvedModeCategory": resolved_mode,
                    }));
                }
                if normalized.native_youtube {
                    turn.native_youtube = Some(json!({
                        "enabled": true,
                        "verified": true,
                        "toolId": "youtube_tool",
                        "conversationCleanedUp": yt_cleaned_up,
                        "observedThinkingLevel": observed_thinking_level,
                        "resolvedModeCategory": resolved_mode,
                    }));
                }
            }

            record_account_turn_success(
                store_mu,
                accounts_mu,
                &candidate.id,
                &candidate.refresh_token,
            );
            // A-009 / A-029: only mark model verified when completed explicitly (not purely by idle timeout).
            if completed && !idle_completed && !final_text.is_empty() {
                mark_account_model_verified(
                    store_mu,
                    accounts_mu,
                    telemetry_mu,
                    &candidate.id,
                    normalized.model.id,
                );
            }

            return Ok(ExecutionOutcome {
                turn,
                request_id: prep.request_id,
                account_id: candidate.id.clone(),
                attempts,
                failovers: failover_events.len(),
                failover_events,
            });
        }
    }

    Err(TurnExecutionError::new(last_err, prep.request_id, attempts)
        .with_failover_events(failover_events))
}

pub(crate) fn finalize_turn_result(
    final_text: &str,
    reasoning_content: Option<&str>,
    completed: bool,
    declared_schemas: &BTreeMap<String, Value>,
    tool_nonce: Option<&str>,
    normalized: &NormalizedChatRequest,
    prompt_chars: usize,
) -> Result<TurnResult, GatewayFault> {
    // Strip upstream `[span_N](start_span|end_span)` grounding markers from prose while
    // preserving structured outputs (`response_format`), inline code, code fences, and tool JSON args.
    let strip_spans = normalized.response_format.is_none();
    let (mut extracted, matched_stop_sequence, output_bytes) = if declared_schemas.is_empty() {
        let pre_stop = if strip_spans {
            strip_grounding_span_markers(final_text).text
        } else {
            final_text.to_string()
        };
        let (stopped, matched) =
            StopSequenceFilter::apply_complete(&pre_stop, &normalized.stop_sequences);
        let bytes = stopped.len();
        (
            crate::openai::tool_protocol::ExtractedToolOutput {
                visible_text: stopped,
                tool_calls: Vec::new(),
            },
            matched,
            bytes,
        )
    } else {
        let mut ext = match tool_nonce {
            Some(nonce) => extract_nonce_tool_calls(
                final_text,
                nonce,
                declared_schemas,
                &normalized.tool_choice,
                normalized.parallel_tool_calls,
            )?,
            None => extract_tool_calls(
                final_text,
                declared_schemas,
                &normalized.tool_choice,
                normalized.parallel_tool_calls,
            )?,
        };
        if strip_spans {
            ext.visible_text = strip_grounding_span_markers(&ext.visible_text).text;
        }
        let matched = if ext.tool_calls.is_empty() {
            let (stopped, m) =
                StopSequenceFilter::apply_complete(&ext.visible_text, &normalized.stop_sequences);
            ext.visible_text = stopped;
            m
        } else {
            None
        };
        let bytes = ext.visible_text.len();
        (ext, matched, bytes)
    };
    if extracted.tool_calls.is_empty()
        && let Some(ref rf) = normalized.response_format
    {
        extracted.visible_text = validate_structured_output_text(&extracted.visible_text, rf)?;
    }

    let usage = openai_usage_rs::port::estimate_usage(&json!({
        "promptChars": prompt_chars,
        "imageCount": normalized.image_count,
        "outputBytes": output_bytes,
    }))
    .ok();

    let no_calls = extracted.tool_calls.is_empty();
    let created = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    Ok(TurnResult {
        id: format!("chatcmpl-{}", random_hex(12)),
        created,
        model: normalized.echo_model().to_string(),
        content: extracted.visible_text,
        calls: extracted.tool_calls,
        annotations: Vec::new(),
        incomplete: !completed,
        incomplete_details: (!completed).then(|| json!({ "reason": "stream_incomplete" })),
        output_error: None,
        usage,
        thinking_level: normalized.thinking_level,
        requested_reasoning_effort: normalized.requested_reasoning_effort.clone(),
        reasoning_content: reasoning_content
            .filter(|_| normalized.reasoning_output == ReasoningOutput::Return)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string),
        matched_stop_sequence: no_calls.then_some(matched_stop_sequence).flatten(),
        native_search: normalized.native_search.then(|| json!({ "enabled": true })),
        native_youtube: normalized
            .native_youtube
            .then(|| json!({ "enabled": true })),
        parallel_tool_calls: normalized.parallel_tool_calls,
        message_item_id: None,
    })
}

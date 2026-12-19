//! Finalizes a completed native turn into a [`TurnResult`]: grounding-span stripping,
//! prompt-tool extraction & schema validation, stop-sequence truncation, structured-output
//! validation, and usage estimation.

use std::collections::BTreeMap;
use std::sync::Mutex;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use serde_json::{Value, json};
use url::Url;

use crate::gateway::accounts::AccountManager;
use crate::gateway::environment::EnvSnapshot;
use crate::gateway::error::GatewayFault;
use crate::gateway::generic_replies::GenericReplies;
use crate::gateway::media_upload::ExtractedMediaItem;
use crate::gateway::native_tool_diag::{
    MAX_NATIVE_TOOL_PROMPT_BYTES, native_search_instruction, native_youtube_instruction,
};
use crate::gateway::pool::AccountPool;
use crate::gateway::provider_pool::{
    CandidateAccount, mark_account_model_verified, record_account_turn_success,
};
use crate::gateway::state::{StateStore, random_hex};
use crate::gateway::telemetry::TelemetryStore;
use crate::gateway::transport_recovery::flush_account_rotated_token;
use crate::openai::contract::{
    NormalizedChatRequest, ToolChoice, build_structured_output_instruction,
    validate_structured_output_text,
};
use crate::openai::response::TurnResult;
use crate::openai::stop_filter::StopSequenceFilter;
use crate::openai::text_filter::strip_grounding_span_markers;
use crate::openai::thinking::ReasoningOutput;
use crate::openai::tool_nonce::{
    build_tool_instruction_with_nonce, extract_nonce_tool_calls, new_tool_nonce,
};
use crate::openai::tool_protocol::{
    collect_declared_tool_schemas, extract_tool_calls, flatten_messages,
};
use crate::openai::tool_repair::build_tool_tail_anchor;
use crate::wire::oauth::OAuthProfile;
use crate::wire::robin::{NATIVE_ORIGIN, NATIVE_RPC_PATH, TurnWireOptions, build_turn_wire};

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
    pub native_response_revisions: u32,
    pub timings: Option<crate::gateway::request_timings::RequestTimingsSnapshot>,
}

#[derive(Debug, Clone, Default)]
pub struct TurnErrorDiagnostics {
    pub failover_events: Vec<(String, String, String)>,
    pub native_response_revisions: u32,
    pub timings: Option<crate::gateway::request_timings::RequestTimingsSnapshot>,
}

#[derive(Debug, Clone)]
pub struct TurnExecutionError {
    pub fault: GatewayFault,
    pub request_id: String,
    pub account_id: Option<Box<str>>,
    pub attempts: usize,
    pub failovers: usize,
    pub diagnostics: Option<Box<TurnErrorDiagnostics>>,
}

impl TurnExecutionError {
    pub(crate) fn new(fault: GatewayFault, request_id: String, attempts: usize) -> Self {
        Self {
            fault,
            request_id,
            account_id: None,
            attempts,
            failovers: 0,
            diagnostics: None,
        }
    }

    pub(crate) fn with_timings(
        mut self,
        timings: Option<crate::gateway::request_timings::RequestTimingsSnapshot>,
        revisions: u32,
    ) -> Self {
        if timings.is_some() || revisions > 0 {
            let diag = self.diagnostics.get_or_insert_with(Default::default);
            diag.native_response_revisions = revisions;
            diag.timings = timings;
        }
        self
    }

    #[must_use]
    pub fn native_response_revisions(&self) -> u32 {
        self.diagnostics
            .as_deref()
            .map_or(0, |d| d.native_response_revisions)
    }

    #[must_use]
    pub fn timings(&self) -> Option<&crate::gateway::request_timings::RequestTimingsSnapshot> {
        self.diagnostics.as_deref().and_then(|d| d.timings.as_ref())
    }

    #[must_use]
    pub fn failover_events(&self) -> &[(String, String, String)] {
        self.diagnostics
            .as_deref()
            .map_or(&[], |d| d.failover_events.as_slice())
    }

    pub(crate) fn with_account_id(mut self, account_id: Option<String>) -> Self {
        self.account_id = account_id.map(String::into_boxed_str);
        self
    }

    pub(crate) fn account_id_owned(&self) -> Option<String> {
        self.account_id.as_deref().map(str::to_string)
    }

    pub(crate) fn with_failover_events(mut self, events: Vec<(String, String, String)>) -> Self {
        self.failovers = events.len();
        if !events.is_empty() {
            self.diagnostics
                .get_or_insert_with(Default::default)
                .failover_events = events;
        }
        self
    }
}

const DEFAULT_POST_TEXT_IDLE_MS: u64 = 3_500;

pub(crate) fn resolve_post_text_idle_timeout(env: &EnvSnapshot) -> Duration {
    let ms = env
        .get("GATEWAY_POST_TEXT_IDLE_MS")
        .and_then(|s| s.trim().parse::<u64>().ok())
        .map_or(DEFAULT_POST_TEXT_IDLE_MS, |v| v.clamp(1_000, 60_000));
    Duration::from_millis(ms)
}

pub(crate) fn remaining_budget(deadline: Instant) -> Result<Duration, GatewayFault> {
    let now = Instant::now();
    if now >= deadline {
        return Err(GatewayFault::new("NATIVE_TURN_TIMEOUT", 504));
    }
    Ok(deadline - now)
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

    let reasoning_bytes = reasoning_content
        .filter(|_| normalized.reasoning_output == ReasoningOutput::Return)
        .map_or(0, |s| s.trim().len());
    let tool_bytes: usize = extracted
        .tool_calls
        .iter()
        .map(|c| {
            let name_len = c
                .pointer("/function/name")
                .and_then(Value::as_str)
                .map_or(0, str::len);
            let args_len = c
                .pointer("/function/arguments")
                .and_then(Value::as_str)
                .map_or(0, str::len);
            name_len.saturating_add(args_len)
        })
        .sum();
    let total_output_bytes = output_bytes
        .saturating_add(reasoning_bytes)
        .saturating_add(tool_bytes);
    let usage = openai_usage_rs::port::estimate_usage(&json!({
        "promptChars": prompt_chars,
        "imageCount": normalized.image_count,
        "outputBytes": total_output_bytes,
    }))
    .ok();

    let no_calls = extracted.tool_calls.is_empty();
    let created = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    if !normalized.namespace_identities.is_empty() {
        for call in &mut extracted.tool_calls {
            if let Some(fn_obj) = call.get_mut("function").and_then(Value::as_object_mut)
                && let Some(alias) = fn_obj.get("name").and_then(Value::as_str)
                && let Some(id) = normalized.namespace_identities.get(alias)
            {
                fn_obj.insert("name".into(), Value::String(id.name.clone()));
                fn_obj.insert("namespace".into(), Value::String(id.namespace.clone()));
            }
        }
    }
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
        native_search: normalized
            .native_search
            .is_enabled()
            .then(|| json!({ "enabled": true })),
        native_youtube: normalized
            .native_youtube
            .then(|| json!({ "enabled": true })),
        parallel_tool_calls: normalized.parallel_tool_calls,
        message_item_id: None,
        reasoning_item_id: None,
    })
}

/// Validated `ProcessQuery` wire payload and candidate account list shared by unary and streaming turns.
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
    pub current_user_text: String,
    pub media_items: Vec<ExtractedMediaItem>,
    pub rpc_url: Url,
    pub declared_schemas: BTreeMap<String, Value>,
    pub tool_nonce: Option<String>,
    pub prompt_chars: usize,
    pub max_prompt_bytes: usize,
}

/// Validates and builds the `ProcessQuery` wire payload and candidate account list
/// shared by both unary (`execute_chat_turn`) and real-time streaming execution.
pub(crate) fn prepare_chat_turn(
    store_mu: &Mutex<StateStore>,
    pool: &AccountPool,
    endpoints: &UpstreamEndpoints,
    env: &EnvSnapshot,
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
        let list = crate::gateway::provider_pool::eligible_candidates_with_opts(
            &store,
            pool,
            Some(normalized.model.id),
            forced_account_id,
            crate::gateway::pool::CandidateSelectionOpts::from_session_hint(
                normalized.session_hint.as_ref(),
            ),
        );
        let prof = AccountManager::profile_from_store(&store).ok();
        let budget = store.runtime_generate_timeouts.get(normalized.model.id);
        let replies = store.runtime_generic_replies.clone();
        (list, prof, settings, budget, replies)
    };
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
    if let Some(ns_preamble) =
        crate::openai::tool_namespaces::namespace_prompt_preamble(&normalized.namespace_identities)
    {
        system_additions.push(ns_preamble);
    }
    if normalized.native_search.is_auto() {
        system_additions
            .push(crate::gateway::native_tool_diag::native_search_auto_instruction().to_string());
    } else if normalized.native_search.is_required() {
        system_additions.push(native_search_instruction().to_string());
    } else if normalized.native_youtube {
        system_additions.push(native_youtube_instruction().to_string());
    }
    let extra_system = if system_additions.is_empty() {
        None
    } else {
        Some(system_additions.join("\n\n"))
    };

    let messages_vec = crate::openai::tool_namespaces::build_turn_messages_with_namespaces(
        raw_body,
        &normalized.namespace_identities,
    );
    let flattened = flatten_messages(&messages_vec, extra_system.as_deref())
        .map_err(|e| TurnExecutionError::new(e, request_id.clone(), 0))?;
    let tail_anchor = tool_nonce.as_deref().map(|nonce| {
        build_tool_tail_anchor(
            nonce,
            &normalized.tool_choice,
            normalized.parallel_tool_calls,
        )
    });
    let cap = flattened
        .system_text
        .len()
        .saturating_add(flattened.user_text.len())
        .saturating_add(tail_anchor.as_ref().map_or(0, |a| a.len() + 2))
        .saturating_add(16);
    let mut combined_user_text = String::with_capacity(cap);
    if !flattened.system_text.is_empty() {
        combined_user_text.push_str("[System]\n");
        combined_user_text.push_str(&flattened.system_text);
        combined_user_text.push_str("\n\n");
    }
    combined_user_text.push_str(&flattened.user_text);
    if let Some(anchor) = tail_anchor {
        combined_user_text.push_str("\n\n");
        combined_user_text.push_str(&anchor);
    }
    if normalized.native_youtube && combined_user_text.len() > MAX_NATIVE_TOOL_PROMPT_BYTES {
        return Err(TurnExecutionError::new(
            GatewayFault::new("NATIVE_YOUTUBE_PROMPT_TOO_LARGE", 413),
            request_id,
            0,
        ));
    }
    if normalized.native_search.is_enabled() {
        let search_limit =
            crate::gateway::environment::parse_native_search_max_prompt_bytes_env(env)
                .map_err(|e| TurnExecutionError::new(e, request_id.clone(), 0))?;
        if flattened.user_text.len() > search_limit || combined_user_text.len() > search_limit {
            return Err(TurnExecutionError::new(
                GatewayFault::new("NATIVE_SEARCH_PROMPT_TOO_LARGE", 413),
                request_id,
                0,
            ));
        }
    }
    let max_prompt_bytes = if settings.max_prompt_bytes > 0 {
        usize::try_from(settings.max_prompt_bytes).unwrap_or(usize::MAX)
    } else {
        usize::MAX
    };
    if combined_user_text.len() > max_prompt_bytes {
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
            temporary_chat: crate::openai::models::use_temporary_chat(
                normalized.model.mode_category,
                normalized.native_youtube,
            ),
            allow_native_tools: normalized.native_search.is_enabled() || normalized.native_youtube,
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

    let raw_timeout = progress_budget.unwrap_or(Duration::from_millis(settings.timeout_ms));
    let timeout = if normalized.native_search.is_enabled() || normalized.native_youtube {
        raw_timeout.min(Duration::from_secs(180))
    } else {
        raw_timeout
    };

    Ok(PreparedTurn {
        request_id,
        candidates,
        profile,
        timeout,
        progress_budget,
        generic_replies,
        downgrade_backoff_retries: settings.downgrade_backoff_retries,
        max_accounts,
        wire_bytes,
        base_user_text: combined_user_text,
        current_user_text: flattened.current_user_text,
        media_items,
        rpc_url,
        declared_schemas,
        tool_nonce,
        prompt_chars,
        max_prompt_bytes,
    })
}

/// Persists account success/rotation and marks the model verified on explicit non-empty completion.
#[expect(
    clippy::too_many_arguments,
    reason = "shared post-turn account persistence across unary and streaming engines"
)]
pub(crate) fn record_completed_turn_account(
    store_mu: &Mutex<StateStore>,
    accounts_mu: &Mutex<AccountManager>,
    telemetry_mu: Option<&Mutex<TelemetryStore>>,
    pool: &AccountPool,
    account_id: &str,
    refresh_token: &str,
    model_id: &str,
    partial_fallback: bool,
    verify_model: bool,
) {
    if partial_fallback {
        flush_account_rotated_token(store_mu, accounts_mu, account_id);
    } else {
        pool.stats().record_success(account_id, model_id);
        record_account_turn_success(store_mu, accounts_mu, account_id, refresh_token);
    }
    // A-009 / A-029: only mark model verified when completed explicitly (not purely by idle timeout).
    if verify_model {
        mark_account_model_verified(store_mu, accounts_mu, telemetry_mu, account_id, model_id);
    }
}

/// Drains terminal HTTP/2 trailers on a unary turn, verifies strict gRPC status, captures any
/// late `conversation_id`, and spawns detached idle cleanup when the stream exited idle without one.
#[expect(
    clippy::too_many_arguments,
    clippy::fn_params_excessive_bools,
    reason = "shared unary trailer drain and idle cleanup helper"
)]
pub(crate) async fn drain_and_verify_unary_trailers(
    mut stream: crate::wire::transport::H2Stream,
    buf: &mut bytes::BytesMut,
    hit_eof: bool,
    exited_via_idle: bool,
    use_temp: bool,
    candidate_finished: bool,
    final_text: &str,
    completed: &mut bool,
    stream_err: &mut Option<GatewayFault>,
    bg_cleanup: &mut Option<crate::gateway::media_turn::BackgroundCleanupGuard>,
    log_ctx: crate::gateway::failover_select::UpstreamLogCtx<'_>,
) {
    let mut tail = if !use_temp && !hit_eof {
        std::mem::take(buf)
    } else {
        bytes::BytesMut::new()
    };
    let trailer_res = if hit_eof {
        stream.trailers().await
    } else if *completed && !exited_via_idle {
        stream
            .drain_terminal_trailers_with_tail(
                crate::gateway::provider::TERMINAL_TRAILER_DRAIN_TIMEOUT,
                (!use_temp).then_some(&mut tail),
            )
            .await
    } else {
        Ok(None)
    };
    if !use_temp
        && let Some(guard) = bg_cleanup.as_mut()
        && !guard.has_cid()
        && let Some(cid) = crate::wire::robin::extract_conversation_id_from_grpc_bytes(&tail)
    {
        guard.arm(cid);
    }
    match trailer_res {
        Ok(trailers) => {
            match crate::gateway::provider::extract_grpc_status_strict(
                &stream.headers,
                trailers.as_ref(),
            ) {
                Ok(Some(code)) if code != 0 => {
                    let msg = crate::gateway::provider::extract_grpc_message(
                        &stream.headers,
                        trailers.as_ref(),
                    );
                    *stream_err = Some(crate::gateway::provider::map_grpc_status_with_message(
                        code,
                        msg.as_deref(),
                        log_ctx,
                    ));
                }
                Ok(_) => {
                    if hit_eof && candidate_finished && !final_text.is_empty() {
                        *completed = true;
                    }
                }
                Err(e) => *stream_err = Some(e),
            }
        }
        Err(e) => *stream_err = Some(e),
    }
    if exited_via_idle
        && !use_temp
        && let Some(guard) = bg_cleanup.take()
        && !guard.has_cid()
    {
        crate::gateway::media_turn::spawn_detached_idle_cid_cleanup(stream, tail, guard);
    }
}

/// Drains terminal HTTP/2 trailers on a streaming turn while capturing any late `conversation_id`.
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

/// Drains terminal HTTP/2 trailers on a streaming turn, validates strict gRPC status, evicts
/// stale media cache keys if rejected before output, and captures any late `conversation_id`.
#[expect(
    clippy::too_many_arguments,
    clippy::fn_params_excessive_bools,
    reason = "internal streaming trailer verifier"
)]
pub(crate) async fn drain_and_verify_stream_trailers(
    h2_stream: &mut crate::wire::transport::H2Stream,
    buf: &mut bytes::BytesMut,
    hit_eof: bool,
    drain_completed: bool,
    temporary_chat: bool,
    candidate_finished: bool,
    final_text: &str,
    accounts_mu: &std::sync::Arc<Mutex<AccountManager>>,
    used_cached_keys: &mut Vec<crate::gateway::media_upload::ScottyCacheKey>,
    completed: &mut bool,
    stream_err: &mut Option<GatewayFault>,
    cleanup_guard: &mut crate::gateway::media_turn::BackgroundCleanupGuard,
    log_ctx: crate::gateway::failover_select::UpstreamLogCtx<'_>,
) {
    let mut conv_id = None;
    let trailer_res = drain_stream_trailers_observing_cid(
        h2_stream,
        buf,
        hit_eof,
        drain_completed,
        temporary_chat,
        &mut conv_id,
    )
    .await;
    if let Some(cid) = conv_id {
        cleanup_guard.arm(cid);
    }
    match trailer_res {
        Ok(trailers) => {
            match crate::gateway::provider::extract_grpc_status_strict(
                &h2_stream.headers,
                trailers.as_ref(),
            ) {
                Ok(Some(code)) if code != 0 => {
                    let msg = crate::gateway::provider::extract_grpc_message(
                        &h2_stream.headers,
                        trailers.as_ref(),
                    );
                    let fault = crate::gateway::provider::map_grpc_status_with_message(
                        code,
                        msg.as_deref(),
                        log_ctx,
                    );
                    if final_text.is_empty()
                        && !used_cached_keys.is_empty()
                        && crate::gateway::media_upload::is_stale_blob_rejection(&fault.code)
                        && let Ok(accts) = accounts_mu.lock()
                    {
                        accts.blob_cache().evict_keys(used_cached_keys);
                        used_cached_keys.clear();
                    }
                    *stream_err = Some(fault);
                }
                Ok(_) => {
                    if hit_eof && candidate_finished && !final_text.is_empty() {
                        *completed = true;
                    }
                }
                Err(e) => *stream_err = Some(e),
            }
        }
        Err(e) => *stream_err = Some(e),
    }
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
    store_mu: &std::sync::Arc<Mutex<StateStore>>,
    accounts_mu: &std::sync::Arc<Mutex<AccountManager>>,
    pool: &AccountPool,
    account_id: &str,
    model_id: &str,
    credential_generation: u64,
    err: &GatewayFault,
) {
    crate::gateway::provider::record_account_turn_failure_for_model(
        store_mu,
        accounts_mu,
        account_id,
        model_id,
        credential_generation,
        err,
    );
    let generation_live = crate::gateway::account_meta::credential_generation_is_live(
        accounts_mu,
        account_id,
        credential_generation,
    );
    pool.stats()
        .record_provider_failure_for_generation(account_id, model_id, err, generation_live);
}

#[cfg(test)]
mod tests {
    use crate::gateway::provider_pool::{UpstreamLogCtx, map_grpc_status_with_message};

    fn test_log_ctx() -> UpstreamLogCtx<'static> {
        UpstreamLogCtx {
            request_id: "req_test",
            account_id: "acct_test",
            model: "gemini-neon",
        }
    }

    #[test]
    fn maps_grpc_status_9_terms_message_to_native_terms_required() {
        let f = map_grpc_status_with_message(
            9,
            Some("BardStatusException: accept our terms of service."),
            test_log_ctx(),
        );
        assert_eq!(
            (f.code.as_str(), f.http_status()),
            ("NATIVE_TERMS_REQUIRED", 403)
        );
        assert!(f.to_string().contains("terms of service"));
        let o = map_grpc_status_with_message(9, Some("Other precondition"), test_log_ctx());
        assert_eq!(
            (o.code.as_str(), o.http_status()),
            ("NATIVE_PRECONDITION_REQUIRED", 400)
        );
    }
}

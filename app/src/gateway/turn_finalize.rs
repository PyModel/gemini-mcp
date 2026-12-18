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
use crate::gateway::pool::AccountPool;
use crate::gateway::provider_pool::{
    CandidateAccount, mark_account_model_verified, record_account_turn_success,
};
use crate::gateway::state::{StateStore, random_hex};
use crate::gateway::telemetry::TelemetryStore;
use crate::gateway::transport_recovery::flush_account_rotated_token;
use crate::openai::contract::{NormalizedChatRequest, validate_structured_output_text};
use crate::openai::response::TurnResult;
use crate::openai::stop_filter::StopSequenceFilter;
use crate::openai::text_filter::strip_grounding_span_markers;
use crate::openai::thinking::ReasoningOutput;
use crate::openai::tool_nonce::extract_nonce_tool_calls;
use crate::openai::tool_protocol::extract_tool_calls;
use crate::wire::oauth::OAuthProfile;
use crate::wire::robin::NATIVE_ORIGIN;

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
    pub account_id: Option<Box<str>>,
    pub attempts: usize,
    pub failovers: usize,
    pub failover_events: Vec<(String, String, String)>,
}

impl TurnExecutionError {
    pub(crate) fn new(fault: GatewayFault, request_id: String, attempts: usize) -> Self {
        Self {
            fault,
            request_id,
            account_id: None,
            attempts,
            failovers: 0,
            failover_events: Vec::new(),
        }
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
        self.failover_events = events;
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

#[cfg(test)]
mod tests {
    use crate::gateway::provider_pool::map_grpc_status_with_message;

    #[test]
    fn maps_grpc_status_9_terms_message_to_native_terms_required() {
        let f = map_grpc_status_with_message(
            9,
            Some("BardStatusException: accept our terms of service."),
        );
        assert_eq!(
            (f.code.as_str(), f.http_status()),
            ("NATIVE_TERMS_REQUIRED", 403)
        );
        assert!(f.to_string().contains("terms of service"));
        let o = map_grpc_status_with_message(9, Some("Other precondition"));
        assert_eq!(
            (o.code.as_str(), o.http_status()),
            ("NATIVE_PRECONDITION_REQUIRED", 400)
        );
    }
}

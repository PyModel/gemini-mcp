//! Real-time incremental HTTP/2 -> Axum SSE entry point for `/v1/chat/completions` and
//! `/v1/responses`, delegating the shared streaming loop to `crate::gateway::streaming_engine`.

use std::sync::atomic::AtomicU64;
use std::sync::{Arc, Mutex};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use axum::body::Body;
use axum::http::StatusCode;
use axum::response::Response;
use serde_json::{Value, json};

use crate::gateway::accounts::AccountManager;
use crate::gateway::api_auth::UsageCredit;
use crate::gateway::environment::EnvSnapshot;
use crate::gateway::error::GatewayFault;
use crate::gateway::generate_timeouts::stream_grpc_timeout_ceiling;
use crate::gateway::pool::AccountPool;
use crate::gateway::provider::{
    StreamOpenContext, TurnExecutionError, UpstreamEndpoints, execute_chat_turn,
    open_streaming_candidate, prepare_chat_turn, resolve_post_text_idle_timeout,
};
use crate::gateway::state::{StateStore, TokenTally, random_hex};
use crate::gateway::streaming_engine::{
    StreamEngineContext, StreamProtocol, spawn_streaming_engine,
};
pub(crate) use crate::gateway::streaming_format::OwnedActiveGuard;
pub use crate::gateway::streaming_format::ThoughtAccumulator;
pub use crate::gateway::streaming_format::{ChannelByteStream, SseSender};
use crate::gateway::streaming_format::{
    build_buffered_sse_response, resolve_sse_keepalive_interval, resolve_sse_send_timeout,
};
use crate::gateway::telemetry::{ModelInFlightGuard, RequestSample, TelemetryStore, now_iso};
use crate::openai::contract::NormalizedChatRequest;
use crate::openai::response::UsageInclusion;
use crate::openai::thinking::ReasoningOutput;

/// Starts a true streaming SSE response over HTTP/2 `ProcessQuery`.
/// Opens the upstream HTTP/2 stream under a single request deadline and validates initial
/// HTTP/gRPC status headers before committing HTTP `200 text/event-stream`.
#[expect(clippy::too_many_arguments, reason = "internal streaming pipeline")]
pub(crate) async fn start_streaming_chat_or_responses(
    route: String,
    telemetry_path: String,
    store_mu: Arc<Mutex<StateStore>>,
    accounts_mu: Arc<Mutex<AccountManager>>,
    telemetry_mu: Arc<Mutex<TelemetryStore>>,
    total_errors: Arc<AtomicU64>,
    pool: &AccountPool,
    endpoints: &UpstreamEndpoints,
    env: &EnvSnapshot,
    raw_body: &Value,
    normalized: NormalizedChatRequest,
    forced_account_id: Option<&str>,
    active_guard: OwnedActiveGuard,
    credit: UsageCredit,
    session_lease: Option<crate::gateway::session_affinity::SessionLease>,
) -> Result<Response, TurnExecutionError> {
    let started = Instant::now();
    let usage_mode = if raw_body
        .get("stream_options")
        .and_then(|s| s.get("include_usage"))
        .and_then(Value::as_bool)
        .unwrap_or(false)
    {
        UsageInclusion::Include
    } else {
        UsageInclusion::Omit
    };
    if normalized.native_search.is_enabled() || normalized.native_youtube {
        let _model_flight = ModelInFlightGuard::enter(
            Arc::clone(&telemetry_mu),
            normalized.model.id,
            forced_account_id.map(str::to_string),
        );
        let out = match execute_chat_turn(
            &store_mu,
            &accounts_mu,
            Some(&telemetry_mu),
            pool,
            endpoints,
            env,
            raw_body,
            &normalized,
            forced_account_id,
        )
        .await
        {
            Ok(out) => out,
            Err(err) => {
                if let Some(lease) = session_lease {
                    let benign = matches!(
                        err.fault.kind(),
                        crate::gateway::error::FaultKind::Client
                            | crate::gateway::error::FaultKind::Abandoned
                    );
                    lease.record_failure(err.account_id.as_deref(), normalized.model.id, benign);
                }
                return Err(err);
            }
        };
        drop(active_guard);
        let elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
        if let Ok(mut telem) = telemetry_mu.lock() {
            for (from_id, to_id, reason) in &out.failover_events {
                telem.record_failover(from_id, to_id, reason, &out.request_id);
            }
            telem.record_request_with_metrics(
                RequestSample {
                    id: out.request_id.clone(),
                    at: now_iso(),
                    path: telemetry_path,
                    model: normalized.model.id.into(),
                    account_id: Some(out.account_id.clone()),
                    status: 200,
                    duration_ms: elapsed_ms,
                    error_code: None,
                    stream: Some(true),
                    key_id: credit.key_id().map(Box::from),
                    ..Default::default()
                },
                out.turn.output_bytes(),
                u64::try_from(out.attempts.saturating_sub(1)).unwrap_or(u64::MAX),
            );
        }
        let tokens = TokenTally::turn(&out.turn);
        credit.record(&store_mu, normalized.model.id, tokens);
        let resp = build_buffered_sse_response(&route, &normalized, usage_mode, &out)
            .map_err(|e| TurnExecutionError::new(e, out.request_id, out.attempts))?;
        if let Some(lease) = session_lease {
            lease.record_success(&out.account_id);
        }
        return Ok(resp);
    }

    let prep = match prepare_chat_turn(
        &store_mu,
        pool,
        endpoints,
        env,
        raw_body,
        &normalized,
        forced_account_id,
    ) {
        Ok(p) => p,
        Err(err) => {
            if let Some(lease) = session_lease {
                let benign = matches!(
                    err.fault.kind(),
                    crate::gateway::error::FaultKind::Client
                        | crate::gateway::error::FaultKind::Abandoned
                );
                lease.record_failure(err.account_id.as_deref(), normalized.model.id, benign);
            }
            return Err(err);
        }
    };
    let eff_progress = prep.progress_budget.unwrap_or(prep.timeout);
    let grpc_timeout = stream_grpc_timeout_ceiling(eff_progress);
    let progress_ceiling = started + grpc_timeout;
    let deadline = Instant::now() + eff_progress;
    let post_text_idle = resolve_post_text_idle_timeout(env);
    let sse_send_timeout = resolve_sse_send_timeout(env);

    let selected_candidates: Vec<_> = prep
        .candidates
        .into_iter()
        .take(prep.max_accounts)
        .collect();
    let temporary_chat = crate::openai::models::use_temporary_chat(
        normalized.model.mode_category,
        normalized.native_youtube,
    );
    let allow_native_tools = normalized.native_search.is_enabled() || normalized.native_youtube;
    let open_ctx = StreamOpenContext {
        store_mu: &store_mu,
        accounts_mu: &accounts_mu,
        pool,
        profile: prep.profile.as_ref(),
        token_endpoint: &endpoints.token_endpoint,
        allow_insecure_test_downloads: endpoints.allow_insecure_test_downloads,
        rpc_url: &prep.rpc_url,
        wire_bytes: prep.wire_bytes.clone(),
        base_user_text: &prep.base_user_text,
        media_items: &prep.media_items,
        request_id: &prep.request_id,
        model_id: normalized.model.id,
        mode_category: normalized.model.mode_category,
        thinking_level: normalized.thinking_level,
        temporary_chat,
        allow_native_tools,
        deadline,
        grpc_timeout: Some(grpc_timeout),
        env,
    };
    let opened = match open_streaming_candidate(&open_ctx, &selected_candidates, 0, None).await {
        Ok(opened) => opened,
        Err(fail) => {
            if let Some(lease) = session_lease {
                let benign = matches!(
                    fail.fault.kind(),
                    crate::gateway::error::FaultKind::Client
                        | crate::gateway::error::FaultKind::Abandoned
                );
                lease.record_failure(fail.account_id.as_deref(), normalized.model.id, benign);
            }
            return Err(
                TurnExecutionError::new(fail.fault, prep.request_id, fail.attempts)
                    .with_account_id(fail.account_id)
                    .with_failover_events(fail.failover_events),
            );
        }
    };

    if !opened.failover_events.is_empty() {
        let mut telem = match telemetry_mu.lock() {
            Ok(telemetry) => telemetry,
            Err(err) => {
                return Err(
                    TurnExecutionError::new(err.into(), prep.request_id, opened.attempts)
                        .with_failover_events(opened.failover_events),
                );
            }
        };
        for (from_id, to_id, reason) in &opened.failover_events {
            telem.record_failover(from_id, to_id, reason, &prep.request_id);
        }
    }

    let request_id = prep.request_id;
    let (sse, stream) = SseSender::channel(32, sse_send_timeout);
    let mut builder = Response::builder()
        .status(StatusCode::OK)
        .header("Content-Type", "text/event-stream; charset=utf-8")
        .header("Cache-Control", "no-cache")
        .header("Connection", "keep-alive")
        .header("X-Accel-Buffering", "no")
        .header("X-Content-Type-Options", "nosniff")
        .header("Referrer-Policy", "no-referrer")
        .header("X-Frame-Options", "DENY")
        .header("X-Request-Id", request_id.as_str())
        .header("X-Native-Mode", normalized.model.mode_category.to_string())
        .header("X-Thinking-Level", normalized.thinking_level.to_string())
        .header(
            "X-Gemini-Failover-Count",
            opened.failover_events.len().to_string(),
        )
        .header("X-Gemini-Provider-Attempts", opened.attempts.to_string());
    for (k, v) in crate::openai::contract_compat::build_disclosure_headers(&normalized, false) {
        builder = builder.header(k, v);
    }
    let response = builder.body(Body::from_stream(stream)).map_err(|_| {
        TurnExecutionError::new(
            GatewayFault::new("INTERNAL_ERROR", 500),
            request_id.clone(),
            opened.attempts,
        )
    })?;

    let created = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    let echo_model = normalized.echo_model().to_string();
    let protocol = if route == "responses" {
        StreamProtocol::OpenAiResponses {
            resp_id: format!("resp_{}", random_hex(12)),
            msg_item_id: format!("msg_{}", random_hex(12)),
            created,
            model_id: echo_model,
            parallel_tool_calls: normalized.parallel_tool_calls,
            include_reasoning: normalized.reasoning_output == ReasoningOutput::Return,
            reasoning_item_id: format!("rs_{}", random_hex(12)),
            reasoning_buf: String::new(),
            reasoning_opened: false,
            reasoning_closed: false,
            next_output_index: 0,
            resp_seq: 0,
            resp_msg_opened: false,
        }
    } else {
        StreamProtocol::OpenAiChat {
            chat_id: format!("chatcmpl-{}", random_hex(12)),
            created,
            model_id: echo_model,
            requested_effort: normalized.requested_reasoning_effort.clone(),
            native_search: normalized
                .native_search
                .is_enabled()
                .then(|| json!({ "enabled": true })),
            native_youtube: normalized
                .native_youtube
                .then(|| json!({ "enabled": true })),
            include_usage: usage_mode == UsageInclusion::Include,
            include_reasoning: normalized.reasoning_output == ReasoningOutput::Return,
        }
    };

    spawn_streaming_engine(
        StreamEngineContext {
            request_id,
            telemetry_path,
            store_mu,
            accounts_mu,
            telemetry_mu,
            total_errors,
            pool: pool.clone(),
            token_endpoint: endpoints.token_endpoint.clone(),
            allow_insecure_test_downloads: endpoints.allow_insecure_test_downloads,
            env: env.clone(),
            started,
            deadline,
            progress_budget: eff_progress,
            progress_ceiling,
            grpc_timeout,
            generic_replies: prep.generic_replies,
            credit,
            post_text_idle,
            keepalive_interval: resolve_sse_keepalive_interval(env),
            sse,
            active_guard,
            session_lease,
            max_prompt_bytes: prep.max_prompt_bytes,
            normalized,
            declared_schemas: prep.declared_schemas,
            tool_nonce: prep.tool_nonce,
            base_user_text: prep.base_user_text,
            current_user_text: prep.current_user_text,
            wire_bytes: prep.wire_bytes,
            media_items: prep.media_items,
            rpc_url: prep.rpc_url,
            profile: prep.profile,
            prompt_chars: prep.prompt_chars,
            downgrade_backoff_retries: prep.downgrade_backoff_retries,
            selected_candidates,
            opened,
            allow_native_tools,
            temporary_chat,
        },
        protocol,
    );

    Ok(response)
}

//! Streamable HTTP SSE execution and keepalive/progress streaming for long-running MCP
//! `tools/call` requests (MCP `2025-11-25`), plus shared prepared-tool execution.
//!
//! When an MCP client advertises `Accept: text/event-stream` on `POST /mcp`, long-running
//! upstream tool calls (`ask_gemini`, `gemini_search`, `gemini_youtube`, media generation)
//! commit `200 OK text/event-stream` immediately after validation and slot acquisition, emit
//! periodic `: keepalive` frames (and `notifications/progress` when `_meta.progressToken` is
//! supplied), cancel upstream work immediately on client disconnect, and emit the final
//! JSON-RPC response as `event: message`.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use bytes::Bytes;
use serde_json::{Map, Value, json};

use crate::gateway::accounts::AccountManager;
use crate::gateway::api_auth::UsageCredit;
use crate::gateway::environment::EnvSnapshot;
use crate::gateway::error::GatewayFault;
use crate::gateway::mcp::{McpToolOutcome, json_rpc_error, json_rpc_result};
use crate::gateway::mcp_sessions::{InFlightRequestGuard, McpSessionManager};
use crate::gateway::mcp_tools::{
    MAX_HTTP_MCP_INLINE_MUSIC_BYTES, MAX_HTTP_MCP_INLINE_VIDEO_BYTES, PreparedMcpTool,
    format_mcp_image_result, format_mcp_music_result, format_mcp_video_result,
};
use crate::gateway::music_gen::execute_music_generation_with_limit;
use crate::gateway::native_tool_diag::format_mcp_citations_markdown;
use crate::gateway::pool::AccountPool;
use crate::gateway::provider::{UpstreamEndpoints, execute_chat_turn, execute_image_generation};
use crate::gateway::state::{StateStore, TokenTally};
use crate::gateway::streaming::OwnedActiveGuard;
use crate::gateway::streaming_format::SseSender;
use crate::gateway::telemetry::{ModelInFlightGuard, RequestSample, TelemetryStore, now_iso};
use crate::gateway::video_gen::execute_video_generation;

/// Returns `true` when the HTTP `Accept` header explicitly allows `text/event-stream` with `q > 0`.
#[must_use]
pub(crate) fn wants_mcp_sse_stream(headers: &HeaderMap) -> bool {
    headers.get_all(http::header::ACCEPT).iter().any(|val| {
        val.to_str().is_ok_and(|raw| {
            raw.split(',').any(|entry| {
                let mut parts = entry.split(';');
                let Some(media) = parts.next().map(str::trim) else {
                    return false;
                };
                if !media.eq_ignore_ascii_case("text/event-stream") {
                    return false;
                }
                for param in parts {
                    if let Some((k, v)) = param.split_once('=')
                        && k.trim().eq_ignore_ascii_case("q")
                        && v.trim().parse::<f32>().is_ok_and(|q| q <= 0.0)
                    {
                        return false;
                    }
                }
                true
            })
        })
    })
}

/// Extracts optional MCP `params._meta.progressToken` (string or integer per MCP 2025-11-25).
#[must_use]
pub(crate) fn extract_progress_token(params: &Map<String, Value>) -> Option<Value> {
    let tok = params.get("_meta")?.as_object()?.get("progressToken")?;
    match tok {
        Value::String(s) if !s.is_empty() && s.len() <= 256 => Some(tok.clone()),
        Value::Number(n) if n.is_i64() || n.is_u64() => Some(tok.clone()),
        _ => None,
    }
}

pub(crate) struct McpToolRunContext {
    pub rpc_id: Value,
    pub store: Arc<Mutex<StateStore>>,
    pub accounts: Arc<Mutex<AccountManager>>,
    pub telemetry: Arc<Mutex<TelemetryStore>>,
    pub total_errors: Arc<AtomicU64>,
    pub pool: AccountPool,
    pub endpoints: UpstreamEndpoints,
    pub env: EnvSnapshot,
    pub credit: UsageCredit,
    pub slot: OwnedActiveGuard,
}

/// Formats a completed [`McpToolOutcome`] into a JSON-RPC 2.0 reply plus whether upstream
/// generation committed (`X-Should-Retry: false`). Propagates internal/refused/shutdown faults.
pub(crate) fn format_mcp_tool_reply(
    id: Value,
    outcome: McpToolOutcome,
) -> Result<(Value, bool), GatewayFault> {
    match outcome {
        McpToolOutcome::Ok(v) => Ok((json_rpc_result(id, v), false)),
        McpToolOutcome::InvalidParams(msg) => Ok((json_rpc_error(id, -32602, msg), false)),
        McpToolOutcome::ExecutionError(e) => {
            if e.code == "SERVER_SHUTDOWN" {
                return Err(e);
            }
            let committed = e.is_generation_committed();
            let mut res_obj = Map::new();
            res_obj.insert("isError".into(), Value::Bool(true));
            res_obj.insert(
                "content".into(),
                json!([{ "type": "text", "text": e.format_mcp_error_text() }]),
            );
            if committed {
                res_obj.insert(
                    "_meta".into(),
                    json!({ "retryable": false, "generationCommitted": true }),
                );
            }
            Ok((json_rpc_result(id, Value::Object(res_obj)), committed))
        }
        McpToolOutcome::InternalFault(e) | McpToolOutcome::Refused(e) => Err(e),
    }
}

/// Runs a validated and slot-authorized [`PreparedMcpTool`] turn, recording telemetry and usage.
pub(crate) async fn run_prepared_mcp_tool(
    ctx: McpToolRunContext,
    prepared: PreparedMcpTool,
) -> McpToolOutcome {
    let McpToolRunContext {
        rpc_id,
        store,
        accounts,
        telemetry,
        total_errors,
        pool,
        endpoints,
        env,
        credit,
        slot,
    } = ctx;
    let _slot = slot;
    let started = Instant::now();
    let record_failovers =
        |events: &[(String, String, String)], req_id: &str| -> Result<(), GatewayFault> {
            if !events.is_empty() {
                let mut telem = telemetry.lock()?;
                for (from_id, to_id, reason) in events {
                    telem.record_failover(from_id, to_id, reason, req_id);
                }
            }
            Ok(())
        };
    let record_media_telem = |id_prefix: &str,
                              model: String,
                              account_id: Option<String>,
                              output_bytes: usize,
                              err: Option<&GatewayFault>|
     -> Result<(), GatewayFault> {
        let elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
        if err.is_some() {
            total_errors.fetch_add(1, Ordering::Relaxed);
        }
        let mut telem = telemetry.lock()?;
        telem.record_request_with_metrics(
            RequestSample {
                id: format!("{id_prefix}_{}", crate::gateway::state::random_hex(8)),
                at: now_iso(),
                path: "/mcp".into(),
                model,
                account_id,
                status: err.map_or(200, GatewayFault::http_status),
                duration_ms: elapsed_ms,
                error_code: err.map(|e| e.code.clone()),
                key_id: credit.key_id().map(Box::from),
                ..Default::default()
            },
            u64::try_from(output_bytes).unwrap_or(u64::MAX),
            0,
        );
        Ok(())
    };

    let media_request_id = format!("req_{}", crate::gateway::state::random_hex(12));
    match prepared {
        PreparedMcpTool::Chat {
            chat_body,
            norm,
            is_search,
            is_youtube,
        } => {
            let _model_flight =
                ModelInFlightGuard::enter(Arc::clone(&telemetry), norm.model.id, None);
            match Box::pin(execute_chat_turn(
                &store,
                &accounts,
                Some(&telemetry),
                &pool,
                &endpoints,
                &env,
                &chat_body,
                &norm,
                None,
            ))
            .await
            {
                Ok(out) => {
                    let elapsed_ms =
                        u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
                    if let Err(e) = record_failovers(&out.failover_events, &out.request_id) {
                        return McpToolOutcome::InternalFault(e);
                    }
                    let tokens = TokenTally::turn(&out.turn);
                    let est_cost = store
                        .lock()
                        .ok()
                        .and_then(|s| s.runtime_token_prices.estimate_one(norm.model.id, tokens));
                    match telemetry.lock() {
                        Ok(mut telem) => telem.record_request_with_metrics(
                            RequestSample {
                                id: out.request_id,
                                at: now_iso(),
                                path: "/mcp".into(),
                                model: norm.model.id.into(),
                                account_id: Some(out.account_id),
                                status: 200,
                                duration_ms: elapsed_ms,
                                error_code: None,
                                input_tokens: Some(tokens.input),
                                output_tokens: Some(tokens.output),
                                estimated_cost_usd: est_cost,
                                key_id: credit.key_id().map(Box::from),
                                ..Default::default()
                            },
                            out.turn.output_bytes(),
                            u64::try_from(out.attempts.saturating_sub(1)).unwrap_or(u64::MAX),
                        ),
                        Err(err) => return McpToolOutcome::InternalFault(err.into()),
                    }
                    credit.record(&store, norm.model.id, tokens);
                    let base_text = if out.turn.content.is_empty() {
                        "(empty response)".to_string()
                    } else {
                        out.turn.content.clone()
                    };
                    let text = if is_search {
                        let fallback_sources = out
                            .turn
                            .native_search
                            .as_ref()
                            .and_then(|ns| ns.get("sources"))
                            .and_then(Value::as_array)
                            .map_or(&[][..], Vec::as_slice);
                        let cits = if out.turn.annotations.is_empty() {
                            fallback_sources
                        } else {
                            out.turn.annotations.as_slice()
                        };
                        format!("{base_text}{}", format_mcp_citations_markdown(cits))
                    } else {
                        base_text
                    };
                    let mut meta = Map::new();
                    meta.insert("model".into(), Value::String(out.turn.model));
                    if is_search {
                        meta.insert("citations".into(), Value::from(out.turn.annotations.len()));
                        if let Some(ref ns) = out.turn.native_search {
                            meta.insert("nativeSearch".into(), ns.clone());
                        }
                    }
                    if is_youtube
                        && let Some(cleaned) = out
                            .turn
                            .native_youtube
                            .as_ref()
                            .and_then(|v| v.get("conversationCleanedUp"))
                    {
                        meta.insert("conversationCleanedUp".into(), cleaned.clone());
                    }
                    if let Some(usage) = out.turn.usage {
                        meta.insert("usage".into(), usage);
                    }
                    if out.turn.incomplete {
                        meta.insert("incomplete".into(), Value::Bool(true));
                        let reason = out
                            .turn
                            .incomplete_details
                            .as_ref()
                            .and_then(|d| d.get("reason"))
                            .and_then(Value::as_str)
                            .unwrap_or("");
                        let prefix = if reason.is_empty() {
                            "[INCOMPLETE]".to_string()
                        } else {
                            format!("[INCOMPLETE: {reason}]")
                        };
                        return McpToolOutcome::Ok(json!({
                            "isError": true,
                            "content": [{ "type": "text", "text": format!("{prefix} {text}") }],
                            "_meta": Value::Object(meta),
                        }));
                    }
                    McpToolOutcome::Ok(json!({
                        "content": [{ "type": "text", "text": text }],
                        "_meta": Value::Object(meta),
                    }))
                }
                Err(e) => {
                    if e.fault.code == "SERVER_SHUTDOWN"
                        || (e.fault.http_status() == 500 && e.fault.code == "INTERNAL_ERROR")
                    {
                        return McpToolOutcome::InternalFault(e.fault);
                    }
                    total_errors.fetch_add(1, Ordering::Relaxed);
                    if let Err(err) = record_failovers(e.failover_events(), &e.request_id) {
                        return McpToolOutcome::InternalFault(err);
                    }
                    let elapsed_ms =
                        u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
                    match telemetry.lock() {
                        Ok(mut telem) => telem.record_request_with_metrics(
                            RequestSample {
                                id: e.request_id,
                                at: now_iso(),
                                path: "/mcp".into(),
                                model: norm.model.id.into(),
                                account_id: e.account_id.map(Into::into),
                                status: e.fault.http_status(),
                                duration_ms: elapsed_ms,
                                error_code: Some(e.fault.code.clone()),
                                key_id: credit.key_id().map(Box::from),
                                ..Default::default()
                            },
                            0,
                            u64::try_from(e.attempts.saturating_sub(1)).unwrap_or(u64::MAX),
                        ),
                        Err(err) => return McpToolOutcome::InternalFault(err.into()),
                    }
                    McpToolOutcome::ExecutionError(e.fault)
                }
            }
        }
        PreparedMcpTool::Image(req) => {
            match Box::pin(execute_image_generation(
                &store,
                &accounts,
                Some(&telemetry),
                &pool,
                &endpoints,
                &env,
                &req,
                &media_request_id,
            ))
            .await
            {
                Ok(img) => match format_mcp_image_result(&img) {
                    Ok(payload) => {
                        if let Err(e) = record_media_telem(
                            "mcp_img",
                            req.model,
                            Some(img.account_id),
                            img.bytes_len,
                            None,
                        ) {
                            return McpToolOutcome::InternalFault(e);
                        }
                        McpToolOutcome::Ok(payload)
                    }
                    Err(err) => {
                        if let Err(e) = record_media_telem(
                            "mcp_img",
                            req.model,
                            Some(img.account_id),
                            0,
                            Some(&err),
                        ) {
                            return McpToolOutcome::InternalFault(e);
                        }
                        McpToolOutcome::ExecutionError(err)
                    }
                },
                Err(err) => {
                    if err.code == "SERVER_SHUTDOWN"
                        || (err.http_status() == 500 && err.code == "INTERNAL_ERROR")
                    {
                        return McpToolOutcome::InternalFault(err);
                    }
                    if let Err(e) = record_media_telem("mcp_img", req.model, None, 0, Some(&err)) {
                        return McpToolOutcome::InternalFault(e);
                    }
                    McpToolOutcome::ExecutionError(err)
                }
            }
        }
        PreparedMcpTool::Music(req) => {
            match Box::pin(execute_music_generation_with_limit(
                &store,
                &accounts,
                Some(&telemetry),
                &pool,
                &endpoints,
                &env,
                &req,
                Some(MAX_HTTP_MCP_INLINE_MUSIC_BYTES),
                &media_request_id,
            ))
            .await
            {
                Ok(music) => match format_mcp_music_result(&music, &rpc_id) {
                    Ok(payload) => {
                        if let Err(e) = record_media_telem(
                            "mcp_mus",
                            req.model,
                            Some(music.account_id),
                            music.bytes_len,
                            None,
                        ) {
                            return McpToolOutcome::InternalFault(e);
                        }
                        McpToolOutcome::Ok(payload)
                    }
                    Err(err) => {
                        if let Err(e) = record_media_telem(
                            "mcp_mus",
                            req.model,
                            Some(music.account_id),
                            0,
                            Some(&err),
                        ) {
                            return McpToolOutcome::InternalFault(e);
                        }
                        McpToolOutcome::ExecutionError(err)
                    }
                },
                Err(mut err) => {
                    if matches!(
                        err.code.as_str(),
                        "GENERATED_MEDIA_TOO_LARGE" | "GENERATED_IMAGE_TOO_LARGE"
                    ) {
                        err = GatewayFault::new("MCP_MUSIC_RESPONSE_TOO_LARGE", 502)
                            .with_generation_committed(true)
                            .with_public_message(format!(
                                "Generated music track exceeds HTTP /mcp inline delivery limit ({MAX_HTTP_MCP_INLINE_MUSIC_BYTES} bytes)."
                            ));
                    }
                    if err.code == "SERVER_SHUTDOWN"
                        || (err.http_status() == 500 && err.code == "INTERNAL_ERROR")
                    {
                        return McpToolOutcome::InternalFault(err);
                    }
                    if let Err(e) = record_media_telem("mcp_mus", req.model, None, 0, Some(&err)) {
                        return McpToolOutcome::InternalFault(e);
                    }
                    McpToolOutcome::ExecutionError(err)
                }
            }
        }
        PreparedMcpTool::Video(req) => {
            match Box::pin(execute_video_generation(
                &store,
                &accounts,
                Some(&telemetry),
                &pool,
                &endpoints,
                &env,
                &req,
                MAX_HTTP_MCP_INLINE_VIDEO_BYTES,
                &media_request_id,
            ))
            .await
            {
                Ok(video) => match format_mcp_video_result(&video, &rpc_id) {
                    Ok(payload) => {
                        if let Err(e) = record_media_telem(
                            "mcp_vid",
                            req.model,
                            Some(video.account_id),
                            video.bytes_len,
                            None,
                        ) {
                            return McpToolOutcome::InternalFault(e);
                        }
                        McpToolOutcome::Ok(payload)
                    }
                    Err(err) => {
                        if let Err(e) = record_media_telem(
                            "mcp_vid",
                            req.model,
                            Some(video.account_id),
                            0,
                            Some(&err),
                        ) {
                            return McpToolOutcome::InternalFault(e);
                        }
                        McpToolOutcome::ExecutionError(err)
                    }
                },
                Err(mut err) => {
                    if matches!(
                        err.code.as_str(),
                        "GENERATED_MEDIA_TOO_LARGE" | "GENERATED_IMAGE_TOO_LARGE"
                    ) {
                        err = GatewayFault::new("MCP_VIDEO_RESPONSE_TOO_LARGE", 502)
                            .with_generation_committed(true)
                            .with_public_message(format!(
                                "Generated video exceeds HTTP /mcp inline delivery limit ({MAX_HTTP_MCP_INLINE_VIDEO_BYTES} bytes)."
                            ));
                    }
                    if err.code == "SERVER_SHUTDOWN"
                        || (err.http_status() == 500 && err.code == "INTERNAL_ERROR")
                    {
                        return McpToolOutcome::InternalFault(err);
                    }
                    if let Err(e) = record_media_telem("mcp_vid", req.model, None, 0, Some(&err)) {
                        return McpToolOutcome::InternalFault(e);
                    }
                    McpToolOutcome::ExecutionError(err)
                }
            }
        }
    }
}

/// Session binding used to stamp replayable `id: {sid}:{seq}` SSE frames on stateful `POST /mcp`.
pub(crate) struct McpStreamSession {
    pub manager: Arc<McpSessionManager>,
    pub session_id: String,
    pub owner: String,
}

fn format_sse_event_frame(session: Option<&McpStreamSession>, encoded: &str) -> Bytes {
    session
        .and_then(|sess| {
            sess.manager
                .record_sse_event(&sess.session_id, &sess.owner, encoded)
        })
        .unwrap_or_else(|| Bytes::from(format!("event: message\ndata: {encoded}\n\n")))
}

/// Commits an MCP `200 OK text/event-stream` response immediately, sends `: keepalive` (and
/// `notifications/progress` if `progress_token` is present) while the tool runs, cancels upstream
/// work immediately on client disconnect, and emits the final JSON-RPC response as `event: message`.
pub(crate) fn spawn_mcp_sse_tool_response(
    ctx: McpToolRunContext,
    prepared: PreparedMcpTool,
    progress_token: Option<Value>,
    session: Option<McpStreamSession>,
    keepalive_interval: Duration,
    sse_send_timeout: Duration,
    in_flight: Option<(InFlightRequestGuard, tokio::sync::oneshot::Receiver<()>)>,
) -> Result<Response, GatewayFault> {
    let (sse, stream) = SseSender::channel(32, sse_send_timeout);
    let mut builder = Response::builder()
        .status(StatusCode::OK)
        .header("Content-Type", "text/event-stream; charset=utf-8")
        .header("Cache-Control", "no-cache")
        .header("Connection", "keep-alive")
        .header("X-Accel-Buffering", "no")
        .header("X-Content-Type-Options", "nosniff")
        .header("Referrer-Policy", "no-referrer")
        .header("X-Frame-Options", "DENY");
    if let Some(ref sess) = session {
        builder = builder.header("Mcp-Session-Id", sess.session_id.as_str());
    }
    let response = builder
        .body(Body::from_stream(stream))
        .map_err(|_| GatewayFault::new("INTERNAL_ERROR", 500))?;

    let rpc_id = ctx.rpc_id.clone();
    tokio::spawn(async move {
        let (_in_flight_guard, mut cancel_rx) = match in_flight {
            Some((g, rx)) => (Some(g), Some(rx)),
            None => (None, None),
        };
        if !sse.send(Bytes::from_static(b": connected\n\n")).await {
            return;
        }
        let tool_fut = run_prepared_mcp_tool(ctx, prepared);
        tokio::pin!(tool_fut);
        let mut ticker = tokio::time::interval(keepalive_interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        ticker.tick().await; // consume immediate first tick
        let mut step = 0u64;

        let outcome = loop {
            let cancel_fut = async {
                match cancel_rx.as_mut() {
                    Some(rx) => {
                        let _ = rx.await;
                    }
                    None => std::future::pending::<()>().await,
                }
            };
            tokio::select! {
                biased;
                () = sse.closed() => return,
                () = cancel_fut => return,
                res = &mut tool_fut => break res,
                _ = ticker.tick() => {
                    step = step.saturating_add(1);
                    if let Some(ref tok) = progress_token {
                        let note = json!({
                            "jsonrpc": "2.0",
                            "method": "notifications/progress",
                            "params": {
                                "progressToken": tok,
                                "progress": step,
                                "message": "working",
                            }
                        });
                        if let Ok(encoded) = serde_json::to_string(&note) {
                            let frame = format_sse_event_frame(session.as_ref(), &encoded);
                            if !sse.send(frame).await {
                                return;
                            }
                        }
                    } else if !sse.send(Bytes::from_static(b": keepalive\n\n")).await {
                        return;
                    }
                }
            }
        };

        let reply = match format_mcp_tool_reply(rpc_id.clone(), outcome) {
            Ok((r, _)) => r,
            Err(err) => json_rpc_error(rpc_id, -32603, err.format_mcp_error_text()),
        };
        if let Ok(encoded) = serde_json::to_string(&reply) {
            let _ = sse
                .send(format_sse_event_frame(session.as_ref(), &encoded))
                .await;
        }
    });

    Ok(response)
}

#[cfg(test)]
mod tests {
    use http::{HeaderMap, HeaderValue};

    use super::*;

    #[test]
    fn parses_accept_header_for_streamable_http_sse() {
        let mut h = HeaderMap::new();
        assert!(!wants_mcp_sse_stream(&h));

        h.insert(
            http::header::ACCEPT,
            HeaderValue::from_static("application/json"),
        );
        assert!(!wants_mcp_sse_stream(&h));

        h.insert(
            http::header::ACCEPT,
            HeaderValue::from_static("application/json, text/event-stream"),
        );
        assert!(wants_mcp_sse_stream(&h));

        h.insert(
            http::header::ACCEPT,
            HeaderValue::from_static("text/event-stream;q=0, application/json"),
        );
        assert!(!wants_mcp_sse_stream(&h));

        h.insert(
            http::header::ACCEPT,
            HeaderValue::from_static("TEXT/EVENT-STREAM; q=0.9"),
        );
        assert!(wants_mcp_sse_stream(&h));
    }
}

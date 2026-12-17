//! Streamable HTTP `/mcp` JSON-RPC 2.0 dispatcher supporting protocol revisions up to `2025-11-25`.

use serde_json::{Map, Value, json};

pub use crate::gateway::mcp_tools::{
    MAX_HTTP_MCP_INLINE_IMAGE_BYTES, MAX_HTTP_MCP_INLINE_MUSIC_BYTES,
    MAX_HTTP_MCP_INLINE_VIDEO_BYTES, MAX_HTTP_MCP_TOTAL_RESPONSE_BYTES, MAX_MCP_TOOL_IMAGES,
    build_mcp_tool_definitions, format_gateway_pool_quota_summary,
};

pub const SUPPORTED_MCP_PROTOCOL_VERSIONS: [&str; 4] =
    ["2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05"];
pub const DEFAULT_MCP_PROTOCOL_VERSION: &str = "2025-11-25";

/// Whether the `gemini_youtube` MCP tool is advertised and permitted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum YoutubeToolMode {
    Disabled,
    Enabled,
}

pub fn json_rpc_error(id: Value, code: i64, message: impl Into<String>) -> Value {
    let error = json!({ "code": code, "message": message.into() });
    json_rpc_envelope(id, "error", error)
}

#[must_use]
pub fn json_rpc_result(id: Value, result: Value) -> Value {
    json_rpc_envelope(id, "result", result)
}

/// Moves `id` and `body` into the reply; `json!` would deep-clone a large tool result.
fn json_rpc_envelope(id: Value, kind: &str, body: Value) -> Value {
    Value::Object(Map::from_iter([
        ("jsonrpc".to_owned(), Value::from("2.0")),
        ("id".to_owned(), id),
        (kind.to_owned(), body),
    ]))
}

#[derive(Clone, Copy)]
pub(crate) struct McpRequest<'a> {
    pub(crate) id: Option<&'a Value>,
    pub(crate) method: &'a str,
    pub(crate) params: Option<&'a Value>,
}

/// Parsed incoming JSON-RPC 2.0 envelope: either a request/notification or a client response
/// (which Streamable HTTP MCP acknowledges with HTTP 202 and an empty body, `A-018`).
pub(crate) enum McpEnvelope<'a> {
    Request(McpRequest<'a>),
    ClientResponse,
}

impl<'a> McpRequest<'a> {
    pub(crate) fn parse_envelope(msg: &'a Value) -> Result<McpEnvelope<'a>, Value> {
        let Some(obj) = msg.as_object() else {
            return Err(json_rpc_error(Value::Null, -32600, "Invalid Request"));
        };
        let id = obj.get("id");
        if obj.get("jsonrpc").and_then(Value::as_str) != Some("2.0") {
            let err_id = id
                .filter(|v| v.is_string() || v.is_i64() || v.is_u64())
                .cloned()
                .unwrap_or(Value::Null);
            return Err(json_rpc_error(err_id, -32600, "Invalid Request"));
        }
        // Client JSON-RPC response (`result` XOR `error`, no `method`, valid id or null): HTTP 202 (`A-018`).
        if !obj.contains_key("method") {
            let has_res = obj.contains_key("result");
            let has_err = obj.contains_key("error");
            let valid_resp_id =
                id.is_some_and(|v| v.is_null() || v.is_string() || v.is_i64() || v.is_u64());
            if valid_resp_id && (has_res ^ has_err) {
                return Ok(McpEnvelope::ClientResponse);
            }
            return Err(json_rpc_error(Value::Null, -32600, "Invalid Request"));
        }
        if id.is_some_and(|v| !(v.is_string() || v.is_i64() || v.is_u64())) {
            return Err(json_rpc_error(Value::Null, -32600, "Invalid Request"));
        }
        let Some(method) = obj.get("method").and_then(Value::as_str) else {
            return Err(json_rpc_error(
                id.cloned().unwrap_or(Value::Null),
                -32600,
                "Invalid Request",
            ));
        };
        let params = obj.get("params");
        // JSON-RPC 2.0 §4.2: `params`, if present, MUST be a structured value (object or array).
        if let Some(p) = params
            && !(p.is_object() || p.is_array())
        {
            return Err(json_rpc_error(
                id.cloned().unwrap_or(Value::Null),
                -32602,
                "Invalid params: `params` must be an object or array",
            ));
        }
        Ok(McpEnvelope::Request(Self { id, method, params }))
    }
}

/// Handles a single JSON-RPC 2.0 MCP message. Returns `None` for notifications and client responses.
#[must_use]
pub fn handle_mcp_message(
    msg: &Value,
    package_version: &str,
    youtube_mode: YoutubeToolMode,
    quota_summary: &str,
) -> Option<Value> {
    match McpRequest::parse_envelope(msg) {
        Ok(McpEnvelope::Request(request)) => {
            dispatch_request(request, package_version, youtube_mode, quota_summary)
        }
        Ok(McpEnvelope::ClientResponse) => None,
        Err(error) => Some(error),
    }
}

fn dispatch_request(
    request: McpRequest<'_>,
    package_version: &str,
    youtube_mode: YoutubeToolMode,
    quota_summary: &str,
) -> Option<Value> {
    let id = request.id?.clone();
    let McpRequest { method, params, .. } = request;
    if let Some(p) = params
        && !p.is_object()
    {
        return Some(json_rpc_error(
            id,
            -32602,
            "Invalid params: `params` must be an object",
        ));
    }
    match method {
        "initialize" => {
            let requested = params
                .and_then(Value::as_object)
                .and_then(|p| p.get("protocolVersion"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|v| SUPPORTED_MCP_PROTOCOL_VERSIONS.contains(v))
                .unwrap_or(DEFAULT_MCP_PROTOCOL_VERSION);
            Some(json_rpc_result(
                id,
                json!({
                    "protocolVersion": requested,
                    "capabilities": { "tools": {} },
                    "serverInfo": {
                        "name": "gemini-mcp",
                        "version": package_version,
                    }
                }),
            ))
        }
        "ping" => Some(json_rpc_result(id, json!({}))),
        "tools/list" => Some(json_rpc_result(
            id,
            json!({ "tools": build_mcp_tool_definitions(youtube_mode) }),
        )),
        "tools/call" => {
            let Some(po) = params.and_then(Value::as_object) else {
                return Some(json_rpc_error(
                    id,
                    -32602,
                    "Invalid params: `params` must be an object",
                ));
            };
            let tool_name = po.get("name").and_then(Value::as_str).unwrap_or("");
            if tool_name.is_empty() {
                return Some(json_rpc_error(
                    id,
                    -32602,
                    "Invalid params: tool `name` is required",
                ));
            }
            let tool_args = po.get("arguments");
            if let Some(a) = tool_args
                && !a.is_object()
            {
                return Some(json_rpc_error(
                    id,
                    -32602,
                    "Invalid params: `arguments` must be an object",
                ));
            }
            match tool_name {
                "gemini_quota" => {
                    if let Some(obj) = tool_args.and_then(Value::as_object)
                        && !obj.is_empty()
                    {
                        return Some(json_rpc_error(
                            id,
                            -32602,
                            "Invalid params: `gemini_quota` accepts no arguments",
                        ));
                    }
                    Some(json_rpc_result(
                        id,
                        json!({
                            "content": [{ "type": "text", "text": quota_summary }]
                        }),
                    ))
                }
                _ => Some(json_rpc_result(
                    id,
                    json!({
                        "isError": true,
                        "content": [{ "type": "text", "text": format!("Unknown tool: {tool_name}") }]
                    }),
                )),
            }
        }
        _ => Some(json_rpc_error(
            id,
            -32601,
            format!("Method not found: {method}"),
        )),
    }
}

pub(crate) enum McpToolOutcome {
    Ok(Value),
    InvalidParams(String),
    ExecutionError(crate::gateway::error::GatewayFault),
    InternalFault(crate::gateway::error::GatewayFault),
    /// The credential may not make this call; answered at the HTTP layer like a scope refusal.
    Refused(crate::gateway::error::GatewayFault),
}

fn validate_mcp_protocol_header(
    headers: &axum::http::HeaderMap,
) -> Result<(), crate::gateway::error::GatewayFault> {
    use crate::gateway::error::GatewayFault;
    use crate::gateway::security::single_header_str;

    if let Some(proto) = single_header_str(
        headers,
        "mcp-protocol-version",
        "UNSUPPORTED_MCP_PROTOCOL_VERSION",
        400,
    )?
    .map(str::trim)
    .filter(|s| !s.is_empty())
        && !SUPPORTED_MCP_PROTOCOL_VERSIONS.contains(&proto)
    {
        return Err(GatewayFault::bad_request(
            "UNSUPPORTED_MCP_PROTOCOL_VERSION",
        ));
    }
    Ok(())
}

impl crate::gateway::http::GatewayApp {
    pub(super) async fn handle_mcp_route(
        &self,
        method: &axum::http::Method,
        query: Option<&str>,
        headers: &axum::http::HeaderMap,
        body: &mut Option<axum::body::Body>,
        allowed_origins: &std::collections::BTreeSet<String>,
        peer_ip: Option<std::net::IpAddr>,
    ) -> Result<axum::response::Response, crate::gateway::error::GatewayFault> {
        use crate::gateway::error::GatewayFault;
        use crate::gateway::http::{empty_response, json_response};
        use crate::gateway::security::single_header_str;
        use crate::gateway::streaming_format::ChannelByteStream;
        use axum::http::{Method, StatusCode};

        if let Some(orig) = single_header_str(headers, "origin", "ORIGIN_REJECTED", 403)?
            .map(str::trim)
            .filter(|s| !s.is_empty())
            && !allowed_origins.contains(orig)
        {
            return Err(GatewayFault::new("ORIGIN_REJECTED", 403));
        }
        let grant = self.authenticate_bearer_header(headers, peer_ip, "/mcp")?;
        let settings = self.store.lock()?.settings();
        if !settings.mcp_enabled {
            return Err(GatewayFault::new("MCP_DISABLED", 403));
        }
        if query.is_some() {
            return Err(GatewayFault::bad_request("UNSUPPORTED_QUERY_PARAMETER"));
        }

        // G-13: Validate MCP-Protocol-Version on GET and DELETE as well as POST.
        if *method == Method::GET {
            validate_mcp_protocol_header(headers)?;
            let sid = single_header_str(headers, "mcp-session-id", "MCP_SESSION_NOT_FOUND", 404)?
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| GatewayFault::new("MCP_SESSION_NOT_FOUND", 404))?;
            let rx = self.mcp_sessions.attach_sse_stream(sid)?;
            return axum::response::Response::builder()
                .status(StatusCode::OK)
                .header("Content-Type", "text/event-stream; charset=utf-8")
                .header("Cache-Control", "no-cache")
                .header("Connection", "keep-alive")
                .header("Mcp-Session-Id", sid)
                .body(axum::body::Body::from_stream(ChannelByteStream(rx)))
                .map_err(|_| GatewayFault::new("INTERNAL_ERROR", 500));
        }
        if *method == Method::DELETE {
            validate_mcp_protocol_header(headers)?;
            let sid = single_header_str(headers, "mcp-session-id", "MCP_SESSION_NOT_FOUND", 404)?
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| GatewayFault::new("MCP_SESSION_NOT_FOUND", 404))?;
            if !self.mcp_sessions.close_session(sid)? {
                return Err(GatewayFault::new("MCP_SESSION_NOT_FOUND", 404));
            }
            return Ok(empty_response(204, &[]));
        }
        if *method != Method::POST {
            let fault = GatewayFault::new("METHOD_NOT_ALLOWED", 405);
            return Ok(json_response(
                405,
                &fault.to_error_payload(),
                &[("Allow", "POST, GET, DELETE")],
            ));
        }
        self.execute_mcp_jsonrpc_post(
            headers,
            body,
            &grant,
            crate::gateway::mcp_sessions::McpSessionMint::MintOnInitialize,
        )
        .await
    }

    pub(crate) async fn execute_mcp_jsonrpc_post(
        &self,
        headers: &axum::http::HeaderMap,
        body: &mut Option<axum::body::Body>,
        grant: &crate::gateway::api_auth::ApiGrant,
        session_mint: crate::gateway::mcp_sessions::McpSessionMint,
    ) -> Result<axum::response::Response, crate::gateway::error::GatewayFault> {
        use crate::gateway::error::GatewayFault;
        use crate::gateway::http::{
            PACKAGE_VERSION, empty_response, json_response, read_json_object,
        };
        use crate::gateway::security::single_header_str;

        let settings = self.store.lock()?.settings();
        validate_mcp_protocol_header(headers)?;

        let req_session_id =
            single_header_str(headers, "mcp-session-id", "MCP_SESSION_NOT_FOUND", 404)?
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string);

        let limit = usize::try_from(settings.max_body_bytes).unwrap_or(usize::MAX);
        let rpc_msg = match read_json_object(headers, body, limit, true).await {
            Ok(v) => v,
            Err(err) if err.code == "INVALID_JSON" => {
                return Ok(json_response(
                    200,
                    &json_rpc_error(Value::Null, -32700, "Parse error"),
                    &[],
                ));
            }
            Err(err) if err.code == "INVALID_REQUEST" => {
                return Ok(json_response(
                    200,
                    &json_rpc_error(Value::Null, -32600, "Invalid Request"),
                    &[],
                ));
            }
            Err(err) => return Err(err),
        };

        let request = match McpRequest::parse_envelope(&rpc_msg) {
            Ok(McpEnvelope::Request(request)) => request,
            Ok(McpEnvelope::ClientResponse) => return Ok(empty_response(202, &[])),
            Err(error) => return Ok(json_response(200, &error, &[])),
        };
        if request.method != "initialize"
            && let Some(ref sid) = req_session_id
        {
            self.mcp_sessions.touch(sid)?;
        }
        let Some(id) = request.id else {
            return Ok(empty_response(202, &[]));
        };
        if request.method == "tools/call" {
            let id = id.clone();
            let Some(params) = request.params.and_then(Value::as_object) else {
                let err = json_rpc_error(id, -32602, "Invalid params: `params` must be an object");
                return Ok(json_response(200, &err, &[]));
            };
            let tool_name = params.get("name").and_then(Value::as_str).unwrap_or("");
            if matches!(
                tool_name,
                "ask_gemini"
                    | "gemini_search"
                    | "gemini_generate_image"
                    | "gemini_generate_music"
                    | "gemini_generate_video"
                    | "gemini_youtube"
                    | "gemini_task_start"
                    | "gemini_task_status"
                    | "gemini_task_cancel"
            ) {
                if !grant.allows_write() && tool_name != "gemini_task_status" {
                    return Err(GatewayFault::new("TOKEN_SCOPE_INSUFFICIENT", 403));
                }
                let raw_args = params.get("arguments");
                let args = match raw_args {
                    None => json!({}),
                    Some(v @ Value::Object(_)) => v.clone(),
                    Some(_) => {
                        let err = json_rpc_error(
                            id,
                            -32602,
                            "Invalid params: `arguments` must be an object",
                        );
                        return Ok(json_response(200, &err, &[]));
                    }
                };
                let args = self.map_tool_args(tool_name, args)?;
                let max_prompt = usize::try_from(settings.max_prompt_bytes).unwrap_or(0);
                let outcome = if matches!(
                    tool_name,
                    "gemini_task_start" | "gemini_task_status" | "gemini_task_cancel"
                ) {
                    self.execute_mcp_task_tool(
                        tool_name,
                        &args,
                        max_prompt,
                        settings.thinking_policy(),
                        grant,
                    )
                    .await
                } else {
                    self.execute_mcp_tool(&id, tool_name, &args, &settings, grant)
                        .await
                };
                let mut extra_headers: Vec<(&str, &str)> = Vec::new();
                let reply = match outcome {
                    McpToolOutcome::Ok(v) => json_rpc_result(id, v),
                    McpToolOutcome::InvalidParams(msg) => json_rpc_error(id, -32602, msg),
                    McpToolOutcome::ExecutionError(e) => {
                        if e.code == "SERVER_SHUTDOWN" {
                            return Err(e);
                        }
                        let committed = e.is_generation_committed();
                        if committed {
                            extra_headers.push(("X-Should-Retry", "false"));
                        }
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
                        json_rpc_result(id, Value::Object(res_obj))
                    }
                    // Propagate poisoned state / shutdown / internal server failures at HTTP layer (`A-017`).
                    McpToolOutcome::InternalFault(e) | McpToolOutcome::Refused(e) => {
                        return Err(e);
                    }
                };
                return Ok(json_response(200, &reply, &extra_headers));
            }
        }

        // Sanitized pool-level quota summary (zero emails, labels, tokens, or account IDs).
        let quota_summary = {
            let pool = grant.pool(&self.pool);
            let store = self.store.lock()?;
            let avail = pool.availability(&store);
            let ready = pool.ready(&store, self.shutdown_phase());
            let accounts_list = pool.snapshot_accounts(&store);
            format_gateway_pool_quota_summary(PACKAGE_VERSION, ready, &avail, &accounts_list)
        };
        let yt_mode = if settings.native_youtube_enabled {
            YoutubeToolMode::Enabled
        } else {
            YoutubeToolMode::Disabled
        };
        let is_init = request.method == "initialize";
        match dispatch_request(request, PACKAGE_VERSION, yt_mode, &quota_summary) {
            Some(reply) => {
                if is_init
                    && reply.get("result").is_some()
                    && session_mint
                        == crate::gateway::mcp_sessions::McpSessionMint::MintOnInitialize
                {
                    let sid = self.mcp_sessions.create_session()?;
                    Ok(json_response(
                        200,
                        &reply,
                        &[("Mcp-Session-Id", sid.as_str())],
                    ))
                } else {
                    Ok(json_response(200, &reply, &[]))
                }
            }
            None => Ok(empty_response(202, &[])),
        }
    }

    async fn execute_mcp_tool(
        &self,
        rpc_id: &Value,
        tool_name: &str,
        args: &Value,
        settings: &crate::gateway::state::GatewaySettings,
        grant: &crate::gateway::api_auth::ApiGrant,
    ) -> McpToolOutcome {
        use std::sync::atomic::Ordering;
        use std::time::Instant;

        use crate::gateway::error::GatewayFault;
        use crate::gateway::mcp_tools::{
            PreparedMcpTool, format_mcp_image_result, format_mcp_music_result,
            format_mcp_video_result, prepare_mcp_tool_call,
        };
        use crate::gateway::music_gen::execute_music_generation_with_limit;
        use crate::gateway::native_tool_diag::format_mcp_citations_markdown;
        use crate::gateway::provider::{execute_chat_turn, execute_image_generation};
        use crate::gateway::state::TokenTally;
        use crate::gateway::telemetry::{ModelInFlightGuard, RequestSample, now_iso};
        use crate::gateway::video_gen::execute_video_generation;

        // A-017 / A-018: validate tool arguments BEFORE acquiring a concurrency slot.
        let prepared = match prepare_mcp_tool_call(
            tool_name,
            args,
            settings.native_youtube_enabled,
            usize::try_from(settings.max_prompt_bytes).unwrap_or(0),
            usize::try_from(settings.max_request_images).unwrap_or(0),
            settings.thinking_policy(),
        ) {
            Ok(p) => p,
            Err(outcome) => return outcome,
        };
        if let Err(e) = grant.check_model(prepared.native_model()) {
            return McpToolOutcome::Refused(e);
        }
        let pool = grant.pool(&self.pool);

        let _slot = match self.acquire_concurrency_slot().await {
            Ok(slot) => slot,
            Err(e)
                if e.code == "SERVER_SHUTDOWN"
                    || (e.http_status() == 500 && e.code == "INTERNAL_ERROR") =>
            {
                return McpToolOutcome::InternalFault(e);
            }
            Err(e) => return McpToolOutcome::ExecutionError(e),
        };
        let started = Instant::now();
        let record_failovers =
            |events: &[(String, String, String)], req_id: &str| -> Result<(), GatewayFault> {
                if !events.is_empty() {
                    let mut telem = self.telemetry.lock()?;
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
                self.metrics.total_errors.fetch_add(1, Ordering::Relaxed);
            }
            let mut telem = self.telemetry.lock()?;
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
                },
                u64::try_from(output_bytes).unwrap_or(u64::MAX),
                0,
            );
            Ok(())
        };

        match prepared {
            PreparedMcpTool::Chat {
                chat_body,
                norm,
                is_search,
                is_youtube,
            } => {
                let _model_flight = ModelInFlightGuard::enter(
                    std::sync::Arc::clone(&self.telemetry),
                    norm.model.id,
                    None,
                );
                match execute_chat_turn(
                    &self.store,
                    &self.accounts,
                    Some(&self.telemetry),
                    &pool,
                    &self.endpoints,
                    &self.env,
                    &chat_body,
                    &norm,
                    None,
                )
                .await
                {
                    Ok(out) => {
                        let elapsed_ms =
                            u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
                        if let Err(e) = record_failovers(&out.failover_events, &out.request_id) {
                            return McpToolOutcome::InternalFault(e);
                        }
                        match self.telemetry.lock() {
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
                                },
                                out.turn.output_bytes(),
                                u64::try_from(out.attempts.saturating_sub(1)).unwrap_or(u64::MAX),
                            ),
                            Err(err) => return McpToolOutcome::InternalFault(err.into()),
                        }
                        let tokens = TokenTally::turn(&out.turn);
                        grant
                            .usage_credit()
                            .record(&self.store, norm.model.id, tokens);
                        let base_text = if out.turn.content.is_empty() {
                            "(empty response)".to_string()
                        } else {
                            out.turn.content.clone()
                        };
                        let text = if is_search {
                            format!(
                                "{base_text}{}",
                                format_mcp_citations_markdown(&out.turn.annotations)
                            )
                        } else {
                            base_text
                        };
                        let mut meta = Map::new();
                        meta.insert("model".into(), Value::String(out.turn.model));
                        if is_search {
                            meta.insert(
                                "citations".into(),
                                Value::from(out.turn.annotations.len()),
                            );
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
                        self.metrics.total_errors.fetch_add(1, Ordering::Relaxed);
                        if let Err(err) = record_failovers(&e.failover_events, &e.request_id) {
                            return McpToolOutcome::InternalFault(err);
                        }
                        let elapsed_ms =
                            u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
                        match self.telemetry.lock() {
                            Ok(mut telem) => telem.record_request_with_metrics(
                                RequestSample {
                                    id: e.request_id,
                                    at: now_iso(),
                                    path: "/mcp".into(),
                                    model: norm.model.id.into(),
                                    account_id: None,
                                    status: e.fault.http_status(),
                                    duration_ms: elapsed_ms,
                                    error_code: Some(e.fault.code.clone()),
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
                match execute_image_generation(
                    &self.store,
                    &self.accounts,
                    Some(&self.telemetry),
                    &pool,
                    &self.endpoints,
                    &self.env,
                    &req,
                )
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
                        if let Err(e) =
                            record_media_telem("mcp_img", req.model, None, 0, Some(&err))
                        {
                            return McpToolOutcome::InternalFault(e);
                        }
                        McpToolOutcome::ExecutionError(err)
                    }
                }
            }
            PreparedMcpTool::Music(req) => {
                match execute_music_generation_with_limit(
                    &self.store,
                    &self.accounts,
                    Some(&self.telemetry),
                    &pool,
                    &self.endpoints,
                    &self.env,
                    &req,
                    Some(MAX_HTTP_MCP_INLINE_MUSIC_BYTES),
                )
                .await
                {
                    Ok(music) => match format_mcp_music_result(&music, rpc_id) {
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
                        if let Err(e) =
                            record_media_telem("mcp_mus", req.model, None, 0, Some(&err))
                        {
                            return McpToolOutcome::InternalFault(e);
                        }
                        McpToolOutcome::ExecutionError(err)
                    }
                }
            }
            PreparedMcpTool::Video(req) => {
                match execute_video_generation(
                    &self.store,
                    &self.accounts,
                    Some(&self.telemetry),
                    &pool,
                    &self.endpoints,
                    &self.env,
                    &req,
                    MAX_HTTP_MCP_INLINE_VIDEO_BYTES,
                )
                .await
                {
                    Ok(video) => match format_mcp_video_result(&video, rpc_id) {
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
                        if let Err(e) =
                            record_media_telem("mcp_vid", req.model, None, 0, Some(&err))
                        {
                            return McpToolOutcome::InternalFault(e);
                        }
                        McpToolOutcome::ExecutionError(err)
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{
        DEFAULT_MCP_PROTOCOL_VERSION, SUPPORTED_MCP_PROTOCOL_VERSIONS, YoutubeToolMode,
        handle_mcp_message, json_rpc_error, json_rpc_result,
    };
    use serde_json::{Value, json};

    #[test]
    fn json_rpc_envelopes_keep_field_order() {
        assert_eq!(
            json_rpc_result(json!(7), json!({ "b": 1, "a": 2 })).to_string(),
            r#"{"jsonrpc":"2.0","id":7,"result":{"b":1,"a":2}}"#
        );
        assert_eq!(
            json_rpc_error(Value::Null, -32600, "Invalid Request").to_string(),
            r#"{"jsonrpc":"2.0","id":null,"error":{"code":-32600,"message":"Invalid Request"}}"#
        );
    }

    #[test]
    fn negotiates_mcp_2025_11_25_and_legacy_revisions() {
        assert_eq!(DEFAULT_MCP_PROTOCOL_VERSION, "2025-11-25");
        assert!(SUPPORTED_MCP_PROTOCOL_VERSIONS.contains(&"2025-11-25"));
        for ver in ["2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05"] {
            let reply = handle_mcp_message(
                &json!({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "initialize",
                    "params": { "protocolVersion": ver }
                }),
                "0.9.0",
                YoutubeToolMode::Disabled,
                "pool ok",
            )
            .unwrap();
            assert_eq!(reply["result"]["protocolVersion"], json!(ver));
        }
        let fallback = handle_mcp_message(
            &json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "initialize",
                "params": { "protocolVersion": "2099-01-01" }
            }),
            "0.9.0",
            YoutubeToolMode::Disabled,
            "pool ok",
        )
        .unwrap();
        assert_eq!(fallback["result"]["protocolVersion"], json!("2025-11-25"));
    }
}

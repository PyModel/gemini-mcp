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

/// Canonical string key distinguishing string and integer JSON-RPC IDs (`"1"` vs `1`).
pub(crate) fn rpc_id_key(val: &Value) -> Option<String> {
    match val {
        Value::String(s) => Some(format!("string:{s}")),
        Value::Number(n) => Some(format!("number:{n}")),
        _ => None,
    }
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
            let valid_resp_id = id.is_some_and(|v| {
                if has_res {
                    v.is_string() || v.is_i64() || v.is_u64()
                } else {
                    v.is_null() || v.is_string() || v.is_i64() || v.is_u64()
                }
            });
            let valid_err_obj = !has_err
                || obj
                    .get("error")
                    .and_then(Value::as_object)
                    .is_some_and(|e| {
                        e.get("code").is_some_and(|c| c.is_i64() || c.is_u64())
                            && e.get("message").is_some_and(Value::is_string)
                    });
            if valid_resp_id && (has_res ^ has_err) && valid_err_obj {
                return Ok(McpEnvelope::ClientResponse);
            }
            return Err(json_rpc_error(Value::Null, -32600, "Invalid Request"));
        }
        if obj.contains_key("result") || obj.contains_key("error") {
            let err_id = id
                .filter(|v| v.is_string() || v.is_i64() || v.is_u64())
                .cloned()
                .unwrap_or(Value::Null);
            return Err(json_rpc_error(err_id, -32600, "Invalid Request"));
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
                _ => Some(json_rpc_error(
                    id,
                    -32602,
                    format!("Unknown tool: {tool_name}"),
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

fn await_mcp_outcome_with_cancel<'a, F>(
    fut: F,
    cancel_rx: Option<tokio::sync::oneshot::Receiver<()>>,
) -> impl std::future::Future<Output = McpToolOutcome> + 'a
where
    F: std::future::Future<Output = McpToolOutcome> + 'a,
{
    let mut fut = Box::pin(fut);
    async move {
        let Some(rx) = cancel_rx else {
            return fut.await;
        };
        tokio::select! {
            biased;
            _ = rx => McpToolOutcome::ExecutionError(
                crate::gateway::error::GatewayFault::new("REQUEST_CANCELLED", 499),
            ),
            outcome = &mut fut => outcome,
        }
    }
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
        use crate::gateway::http::{empty_response, json_response, sse_security_headers};
        use crate::gateway::security::single_header_str;
        use crate::gateway::streaming_format::ChannelByteStream;
        use axum::http::{Method, StatusCode};

        if let Some(orig) = single_header_str(headers, "origin", "ORIGIN_REJECTED", 403)?
            .map(str::trim)
            .filter(|s| !s.is_empty())
            && !allowed_origins.contains(orig)
            && !self.cors.allows_origin(orig)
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
            let sid = single_header_str(headers, "mcp-session-id", "MCP_SESSION_ID_REQUIRED", 400)?
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| GatewayFault::bad_request("MCP_SESSION_ID_REQUIRED"))?;
            let last_event_id =
                single_header_str(headers, "last-event-id", "INVALID_LAST_EVENT_ID", 400)?;
            if let Some(raw) = last_event_id
                && raw.bytes().any(|b| matches!(b, b'\0' | b'\r' | b'\n'))
            {
                return Err(GatewayFault::bad_request("INVALID_LAST_EVENT_ID"));
            }
            let rx = self.mcp_sessions.attach_sse_stream(
                sid,
                grant.owner(),
                last_event_id,
                self.subscribe_shutdown(),
            )?;
            return sse_security_headers(
                axum::response::Response::builder()
                    .status(StatusCode::OK)
                    .header("Content-Type", "text/event-stream; charset=utf-8")
                    .header("Cache-Control", "no-cache")
                    .header("Connection", "keep-alive")
                    .header("Mcp-Session-Id", sid),
            )
            .body(axum::body::Body::from_stream(ChannelByteStream::new(rx)))
            .map_err(|_| GatewayFault::new("INTERNAL_ERROR", 500));
        }
        if *method == Method::DELETE {
            validate_mcp_protocol_header(headers)?;
            let sid = single_header_str(headers, "mcp-session-id", "MCP_SESSION_ID_REQUIRED", 400)?
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| GatewayFault::bad_request("MCP_SESSION_ID_REQUIRED"))?;
            if !self.mcp_sessions.close_session(sid, grant.owner())? {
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
        Box::pin(self.execute_mcp_jsonrpc_post(
            headers,
            body,
            &grant,
            crate::gateway::mcp_sessions::McpSessionMint::MintOnInitialize,
        ))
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
        use crate::gateway::http::{PACKAGE_VERSION, empty_response, json_response};
        use crate::gateway::security::single_header_str;

        let settings = self.store.lock()?.settings();
        validate_mcp_protocol_header(headers)?;

        let req_session_id =
            single_header_str(headers, "mcp-session-id", "MCP_SESSION_NOT_FOUND", 404)?
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string);

        let limit = usize::try_from(settings.max_body_bytes).unwrap_or(usize::MAX);
        let rpc_msg = match self.read_json_body(headers, body, limit, true).await {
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
            self.mcp_sessions.touch(sid, grant.owner())?;
        }
        let Some(id) = request.id else {
            if request.method == "notifications/cancelled"
                && let Some(ref sid) = req_session_id
                && let Some(key) = request
                    .params
                    .and_then(|p| p.get("requestId"))
                    .and_then(rpc_id_key)
            {
                let _ = self.mcp_sessions.cancel_in_flight(sid, grant.owner(), &key);
            }
            return Ok(empty_response(202, &[]));
        };
        if request.method == "tools/call" {
            let id = id.clone();
            let Some(params) = request.params.and_then(Value::as_object) else {
                let err = json_rpc_error(id, -32602, "Invalid params: `params` must be an object");
                return Ok(json_response(200, &err, &[]));
            };
            let tool_name = params.get("name").and_then(Value::as_str).unwrap_or("");
            if tool_name == "gemini_quota" {
                if let Some(a) = params.get("arguments")
                    && !a.as_object().is_some_and(Map::is_empty)
                {
                    let msg = if a.is_object() {
                        "Invalid params: `gemini_quota` accepts no arguments"
                    } else {
                        "Invalid params: `arguments` must be an object"
                    };
                    return Ok(json_response(200, &json_rpc_error(id, -32602, msg), &[]));
                }
                let (quota_summary, quota_structured) = {
                    let pool = grant.pool(&self.pool);
                    let store = self.store.lock()?;
                    let avail = pool.availability(&store);
                    let ready = pool.ready(&store, self.shutdown_phase());
                    let mut accounts_list = pool.snapshot_accounts(&store);
                    accounts_list.retain(|acc| {
                        acc.get("routingAllowed")
                            .and_then(Value::as_bool)
                            .unwrap_or(true)
                    });
                    (
                        format_gateway_pool_quota_summary(
                            PACKAGE_VERSION,
                            ready,
                            &avail,
                            &accounts_list,
                        ),
                        crate::gateway::mcp_format::format_gateway_pool_quota_structured(
                            PACKAGE_VERSION,
                            ready,
                            &avail,
                            &accounts_list,
                        ),
                    )
                };
                let reply = json_rpc_result(
                    id,
                    json!({
                        "content": [{ "type": "text", "text": quota_summary }],
                        "structuredContent": quota_structured,
                    }),
                );
                return Ok(json_response(200, &reply, &[]));
            }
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
                let mut in_flight = if let (Some(sid), Some(key)) =
                    (req_session_id.as_deref(), rpc_id_key(&id))
                {
                    match self
                        .mcp_sessions
                        .register_in_flight(sid, grant.owner(), key)
                    {
                        Ok(pair) => Some(pair),
                        Err(crate::gateway::mcp_sessions::InFlightError::Duplicate) => {
                            let err = json_rpc_error(id, -32600, "Duplicate in-flight request ID");
                            return Ok(json_response(200, &err, &[]));
                        }
                        Err(crate::gateway::mcp_sessions::InFlightError::NotFound) => {
                            return Err(GatewayFault::new("MCP_SESSION_NOT_FOUND", 404));
                        }
                        Err(crate::gateway::mcp_sessions::InFlightError::Internal) => {
                            return Err(GatewayFault::new("INTERNAL_ERROR", 500));
                        }
                    }
                } else {
                    None
                };
                let max_prompt = usize::try_from(settings.max_prompt_bytes).unwrap_or(0);
                let session_group =
                    crate::gateway::session_affinity::resolve_concurrency_group(headers, &rpc_msg);
                if matches!(
                    tool_name,
                    "gemini_task_start" | "gemini_task_status" | "gemini_task_cancel"
                ) {
                    let (_guard, cancel_rx) = match in_flight {
                        Some((g, rx)) => (Some(g), Some(rx)),
                        None => (None, None),
                    };
                    let outcome = await_mcp_outcome_with_cancel(
                        self.execute_mcp_task_tool(
                            tool_name,
                            &args,
                            max_prompt,
                            settings.thinking_policy(),
                            grant,
                            session_group.clone(),
                        ),
                        cancel_rx,
                    )
                    .await;
                    let (reply, committed) =
                        crate::gateway::mcp_stream::format_mcp_tool_reply(id, outcome)?;
                    let mut extra_headers: Vec<(&str, &str)> = Vec::new();
                    if committed {
                        extra_headers.push(("X-Should-Retry", "false"));
                    }
                    return Ok(json_response(200, &reply, &extra_headers));
                }

                // A-017 / A-018: validate arguments, model allowlist, and concurrency slot BEFORE
                // committing either JSON 200 or Streamable HTTP SSE 200.
                let prepared = match crate::gateway::mcp_tools::prepare_mcp_tool_call(
                    tool_name,
                    &args,
                    settings.native_youtube_enabled,
                    max_prompt,
                    usize::try_from(settings.max_request_images).unwrap_or(0),
                    settings.thinking_policy(),
                ) {
                    Ok(p) => p,
                    Err(outcome) => {
                        let (reply, committed) =
                            crate::gateway::mcp_stream::format_mcp_tool_reply(id, outcome)?;
                        let mut extra_headers: Vec<(&str, &str)> = Vec::new();
                        if committed {
                            extra_headers.push(("X-Should-Retry", "false"));
                        }
                        return Ok(json_response(200, &reply, &extra_headers));
                    }
                };
                grant.check_model(prepared.native_model())?;
                let target = crate::gateway::admission::DispatchTarget {
                    model: Some(prepared.native_model().to_string()),
                    bound_accounts: grant.bound_account_ids().cloned(),
                    forced_account: None,
                    session_limit: None,
                };
                let slot_res = if let Some((_, cancel_rx)) = &mut in_flight {
                    let acquire_fut = self.acquire_concurrency_slot_with_settings(
                        grant.owner(),
                        0,
                        target,
                        session_group.clone(),
                        &settings,
                    );
                    tokio::select! {
                        biased;
                        _ = cancel_rx => Err(GatewayFault::new("REQUEST_CANCELLED", 499)),
                        res = acquire_fut => res,
                    }
                } else {
                    self.acquire_concurrency_slot_with_settings(
                        grant.owner(),
                        0,
                        target,
                        session_group,
                        &settings,
                    )
                    .await
                };
                let slot = match slot_res {
                    Ok(slot) => slot,
                    Err(e)
                        if e.code == "SERVER_SHUTDOWN"
                            || (e.http_status() == 500 && e.code == "INTERNAL_ERROR") =>
                    {
                        return Err(e);
                    }
                    Err(e) => {
                        let (reply, committed) = crate::gateway::mcp_stream::format_mcp_tool_reply(
                            id,
                            McpToolOutcome::ExecutionError(e),
                        )?;
                        let mut extra_headers: Vec<(&str, &str)> = Vec::new();
                        if committed {
                            extra_headers.push(("X-Should-Retry", "false"));
                        }
                        return Ok(json_response(200, &reply, &extra_headers));
                    }
                };
                let run_ctx = crate::gateway::mcp_stream::McpToolRunContext {
                    rpc_id: id.clone(),
                    store: std::sync::Arc::clone(&self.store),
                    accounts: std::sync::Arc::clone(&self.accounts),
                    telemetry: std::sync::Arc::clone(&self.telemetry),
                    total_errors: std::sync::Arc::clone(&self.metrics.total_errors),
                    pool: grant.pool(&self.pool),
                    endpoints: self.endpoints.clone(),
                    env: self.env.clone(),
                    credit: grant.usage_credit(),
                    slot,
                };
                if session_mint == crate::gateway::mcp_sessions::McpSessionMint::MintOnInitialize
                    && crate::gateway::mcp_stream::wants_mcp_sse_stream(headers)
                {
                    let progress_token = crate::gateway::mcp_stream::extract_progress_token(params);
                    let keepalive =
                        crate::gateway::streaming_format::resolve_sse_keepalive_interval(&self.env);
                    let send_timeout =
                        crate::gateway::streaming_format::resolve_sse_send_timeout(&self.env);
                    return crate::gateway::mcp_stream::spawn_mcp_sse_tool_response(
                        run_ctx,
                        prepared,
                        progress_token,
                        req_session_id.map(|session_id| {
                            crate::gateway::mcp_stream::McpStreamSession {
                                manager: std::sync::Arc::clone(&self.mcp_sessions),
                                session_id,
                                owner: grant.owner().to_string(),
                            }
                        }),
                        keepalive,
                        send_timeout,
                        in_flight,
                    );
                }
                let (_guard, cancel_rx) = match in_flight {
                    Some((g, rx)) => (Some(g), Some(rx)),
                    None => (None, None),
                };
                let outcome = await_mcp_outcome_with_cancel(
                    crate::gateway::mcp_stream::run_prepared_mcp_tool(run_ctx, prepared),
                    cancel_rx,
                )
                .await;
                let (reply, committed) =
                    crate::gateway::mcp_stream::format_mcp_tool_reply(id, outcome)?;
                let mut extra_headers: Vec<(&str, &str)> = Vec::new();
                if committed {
                    extra_headers.push(("X-Should-Retry", "false"));
                }
                return Ok(json_response(200, &reply, &extra_headers));
            }
        }

        let yt_mode = if settings.native_youtube_enabled {
            YoutubeToolMode::Enabled
        } else {
            YoutubeToolMode::Disabled
        };
        if request.method == "tools/list" {
            if let Some(p) = request.params
                && !p.is_object()
            {
                let err = json_rpc_error(
                    id.clone(),
                    -32602,
                    "Invalid params: `params` must be an object",
                );
                return Ok(json_response(200, &err, &[]));
            }
            let tools =
                crate::gateway::mcp_tools::build_mcp_tool_definitions_for_grant(yt_mode, grant);
            return Ok(json_response(
                200,
                &json_rpc_result(id.clone(), json!({ "tools": tools })),
                &[],
            ));
        }
        let is_init = request.method == "initialize";
        match dispatch_request(request, PACKAGE_VERSION, yt_mode, "") {
            Some(reply) => {
                if is_init
                    && reply.get("result").is_some()
                    && session_mint
                        == crate::gateway::mcp_sessions::McpSessionMint::MintOnInitialize
                {
                    let sid = self.mcp_sessions.create_session(grant.owner())?;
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

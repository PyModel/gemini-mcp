#![cfg(test)]
#![expect(
    dead_code,
    reason = "shared harness helpers are used selectively across suites"
)]

//! Wave 2 protocol regression tests: Responses SSE reasoning, `ChannelByteStream` abort guard,
//! Vertex & Anthropic extensions, `/v1beta/models`, and `ToolChoice::Allowed`.

#[path = "key_support/mod.rs"]
mod key_support;
#[path = "support/mod.rs"]
mod support;

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use axum::body::Body;
use axum::http::{HeaderMap, HeaderValue, Request, Response, StatusCode};
use bytes::Bytes;
use futures_core::Stream;
use gemini_gateway::gateway::environment::EnvSnapshot;
use gemini_gateway::gateway::pool::PoolPolicy;
use gemini_gateway::gateway::streaming::{ChannelByteStream, SseSender};
use gemini_gateway::openai::contract::{ToolChoice, normalize_chat_request};
use gemini_gateway::openai::response::{
    TurnResult, UsageInclusion, build_chat_sse_body, build_responses_json,
    build_responses_sse_body, format_responses_terminal_sse,
};
use gemini_gateway::wire::protobuf::{length_delimited, varint_field};
use gemini_gateway::wire::robin::encode_grpc_frame;
use serde_json::{Value, json};
use tokio::net::TcpListener;

use key_support::{harness, two_accounts};
use support::{TempDir, done_frame, make_gw, text_frame};

const HOST: &str = "127.0.0.1:47821";
const LO: Option<IpAddr> = Some(IpAddr::V4(Ipv4Addr::LOCALHOST));

fn thought_frame(thought: &str) -> Vec<u8> {
    let inner = length_delimited(1, thought.as_bytes()).unwrap();
    let f12 = length_delimited(1, &inner).unwrap();
    let mut model = length_delimited(1, b"rc_w2").unwrap();
    model.extend_from_slice(&length_delimited(12, &f12).unwrap());
    let mut client = length_delimited(1, &model).unwrap();
    client.extend_from_slice(&varint_field(41, 3).unwrap());
    let outer = length_delimited(1003, &length_delimited(1, &client).unwrap()).unwrap();
    encode_grpc_frame(&outer).unwrap()
}

fn sample_turn() -> TurnResult {
    TurnResult {
        id: "chatcmpl-w2".into(),
        created: 1_700_000_000,
        model: "gemini-neon".into(),
        content: "Final answer".into(),
        calls: vec![],
        annotations: vec![],
        incomplete: false,
        incomplete_details: None,
        output_error: None,
        usage: Some(json!({
            "prompt_tokens": 12,
            "completion_tokens": 34,
            "total_tokens": 46
        })),
        thinking_level: 2,
        requested_reasoning_effort: Some("high".into()),
        reasoning_content: Some("Deep thoughts".into()),
        matched_stop_sequence: None,
        native_search: None,
        native_youtube: None,
        parallel_tool_calls: true,
        message_item_id: Some("msg_w2".into()),
        reasoning_item_id: Some("rs_w2".into()),
    }
}

#[test]
fn responses_json_and_sse_reasoning_lifecycle_and_chat_reasoning_sse() {
    let turn = sample_turn();
    let body = build_responses_json(&turn);
    assert_eq!(body["status"], "completed");
    assert!(body["completed_at"].as_u64().is_some());
    assert!(body.pointer("/usage/input_tokens_details").is_some());
    assert!(body.pointer("/usage/output_tokens_details").is_some());
    let output = body["output"].as_array().unwrap();
    assert_eq!(output[0]["type"], "reasoning");
    assert_eq!(output[0]["id"], "rs_w2");
    assert_eq!(output[1]["type"], "message");

    let sse = build_responses_sse_body(&turn);
    let created_line = sse
        .lines()
        .find(|l| l.contains("\"type\":\"response.created\""))
        .unwrap();
    let created_val: Value =
        serde_json::from_str(created_line.trim_start_matches("data: ")).unwrap();
    assert!(created_val["response"]["completed_at"].is_null());
    assert!(created_val["response"]["usage"].is_null());
    assert!(sse.contains("event: response.output_item.added"));
    assert!(sse.contains("\"type\":\"reasoning\""));
    assert!(sse.contains("\"output_index\":0"));
    assert!(sse.contains("\"output_index\":1"));
    assert!(sse.contains("\"logprobs\":[]"));
    assert!(sse.contains("event: response.reasoning_summary_part.added"));
    assert!(sse.contains("event: response.reasoning_summary_text.delta"));
    assert!(sse.contains("event: response.reasoning_summary_text.done"));
    assert!(sse.contains("event: response.reasoning_summary_part.done"));
    assert!(sse.contains("\"status\":\"in_progress\""));

    let chat_sse = build_chat_sse_body(&turn, UsageInclusion::Include);
    assert!(chat_sse.contains("\"reasoning_content\":\"Deep thoughts\""));
    assert!(chat_sse.contains("\"content\":\"Final answer\""));

    // Function call output_item.added starts with empty arguments and status in_progress.
    let mut fc_turn = sample_turn();
    fc_turn.content.clear();
    fc_turn.reasoning_content = None;
    fc_turn.calls = vec![json!({
        "id": "call_1",
        "type": "function",
        "function": { "name": "lookup", "arguments": "{\"q\":\"rust\"}" }
    })];
    let fc_sse = build_responses_sse_body(&fc_turn);
    let added_line = fc_sse
        .lines()
        .find(|l| {
            l.contains("\"type\":\"response.output_item.added\"") && l.contains("\"function_call\"")
        })
        .unwrap();
    let added: Value = serde_json::from_str(added_line.trim_start_matches("data: ")).unwrap();
    assert_eq!(added["item"]["status"], "in_progress");
    assert_eq!(added["item"]["arguments"], "");

    // T42: format_responses_terminal_sse offsets message output_index when reasoning is present.
    let mut seq = 0;
    let term_with_rs = format_responses_terminal_sse(&turn, "msg_w2", false, "", &mut seq).join("");
    assert!(
        term_with_rs.contains("\"output_index\":1"),
        "{term_with_rs}"
    );
    let mut seq2 = 0;
    let term_no_rs =
        format_responses_terminal_sse(&fc_turn, "msg_w2", false, "", &mut seq2).join("");
    assert!(term_no_rs.contains("\"output_index\":0"), "{term_no_rs}");
}

async fn next_stream_item(s: &mut ChannelByteStream) -> Option<Result<Bytes, std::io::Error>> {
    std::future::poll_fn(|cx: &mut Context<'_>| {
        let pinned = Pin::new(&mut *s);
        match pinned.poll_next(cx) {
            Poll::Ready(v) => Poll::Ready(v),
            Poll::Pending => Poll::Pending,
        }
    })
    .await
}

#[tokio::test]
async fn channel_byte_stream_yields_err_on_send_timeout_abort() {
    let (sse, mut stream) = SseSender::channel(1, Duration::from_millis(15));
    assert!(sse.send(Bytes::from_static(b"data: 1\n\n")).await);
    // Buffer full -> second send times out and sets aborted flag.
    assert!(!sse.send(Bytes::from_static(b"data: 2\n\n")).await);
    drop(sse);

    let first = next_stream_item(&mut stream).await.unwrap().unwrap();
    assert_eq!(first, Bytes::from_static(b"data: 1\n\n"));
    let second = next_stream_item(&mut stream).await.unwrap();
    assert!(second.is_err(), "expected TimedOut error, not silent EOF");
    assert!(next_stream_item(&mut stream).await.is_none());
}

enum MockH2Reply {
    Frames(Vec<u8>),
    ImmediateGrpc(&'static str, &'static str),
    TrailerGrpc(Vec<u8>, &'static str, &'static str),
}

async fn spawn_recording_h2(
    reply_fn: impl Fn(String) -> MockH2Reply + Send + Sync + 'static,
) -> (SocketAddr, Arc<Mutex<Vec<String>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let seen_bg = Arc::clone(&seen);
    let reply_fn = Arc::new(reply_fn);
    tokio::spawn(async move {
        while let Ok((tcp, _)) = listener.accept().await {
            let seen = Arc::clone(&seen_bg);
            let reply_fn = Arc::clone(&reply_fn);
            tokio::spawn(async move {
                let Ok(mut conn) = h2::server::handshake(tcp).await else {
                    return;
                };
                while let Some(Ok((req, mut respond))) = conn.accept().await {
                    let seen = Arc::clone(&seen);
                    let reply_fn = Arc::clone(&reply_fn);
                    tokio::spawn(async move {
                        let mut body = req.into_body();
                        let mut raw = Vec::new();
                        while let Some(Ok(c)) = body.data().await {
                            let _ = body.flow_control().release_capacity(c.len());
                            raw.extend_from_slice(&c);
                        }
                        let text = String::from_utf8_lossy(&raw).to_string();
                        seen.lock().unwrap().push(text.clone());
                        match reply_fn(text) {
                            MockH2Reply::ImmediateGrpc(code, msg) => {
                                let resp = Response::builder()
                                    .status(200)
                                    .header("content-type", "application/grpc")
                                    .header("grpc-status", code)
                                    .header("grpc-message", msg)
                                    .body(())
                                    .unwrap();
                                let _ = respond.send_response(resp, true);
                            }
                            MockH2Reply::Frames(payload) => {
                                let resp = Response::builder()
                                    .status(200)
                                    .header("content-type", "application/grpc")
                                    .body(())
                                    .unwrap();
                                if let Ok(mut send) = respond.send_response(resp, false) {
                                    let _ = send.send_data(Bytes::from(payload), false);
                                    let mut tr = HeaderMap::new();
                                    tr.insert("grpc-status", HeaderValue::from_static("0"));
                                    let _ = send.send_trailers(tr);
                                }
                            }
                            MockH2Reply::TrailerGrpc(payload, code, msg) => {
                                let resp = Response::builder()
                                    .status(200)
                                    .header("content-type", "application/grpc")
                                    .body(())
                                    .unwrap();
                                if let Ok(mut send) = respond.send_response(resp, false) {
                                    if !payload.is_empty() {
                                        let _ = send.send_data(Bytes::from(payload), false);
                                    }
                                    let mut tr = HeaderMap::new();
                                    tr.insert("grpc-status", HeaderValue::from_static(code));
                                    tr.insert("grpc-message", HeaderValue::from_static(msg));
                                    let _ = send.send_trailers(tr);
                                }
                            }
                        }
                    });
                }
            });
        }
    });
    (addr, seen)
}

#[tokio::test]
async fn live_sse_reasoning_indices_error_ordering_and_anthropic_vertex_extensions() {
    let (addr, seen) = spawn_recording_h2(|prompt| {
        if prompt.contains("FAIL_DOWN") {
            return MockH2Reply::ImmediateGrpc("14", "backend down");
        }
        if prompt.contains("FAIL_TRAILER") {
            return MockH2Reply::TrailerGrpc(done_frame(), "14", "backend down");
        }
        let body_text = if prompt.contains("check weather") {
            r#"{"temp":20}"#
        } else {
            "hello world"
        };
        let mut p = thought_frame("step 1");
        p.extend_from_slice(&text_frame(body_text, Some(3), None));
        p.extend_from_slice(&done_frame());
        MockH2Reply::Frames(p)
    })
    .await;

    let tmp = TempDir::new("w2-proto");
    let (gw, key) = make_gw(
        tmp.path(),
        addr,
        PoolPolicy::default(),
        &json!({ "timeoutMs": 5000 }),
        two_accounts(),
        EnvSnapshot::default(),
    );

    // 1. Live Responses SSE with reasoning: reasoning at output_index 0, message at 1.
    let resp = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/responses")
                .header("Host", HOST)
                .header("Authorization", format!("Bearer {key}"))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "model": "gemini-neon",
                        "stream": true,
                        "reasoning": { "effort": "high" },
                        "input": "think then say hi"
                    })
                    .to_string(),
                ))
                .unwrap(),
            LO,
        )
        .await;
    assert_eq!(resp.status(), StatusCode::OK);
    let sse = String::from_utf8(
        axum::body::to_bytes(resp.into_body(), 1 << 20)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    let rs_idx = sse
        .lines()
        .find(|l| {
            l.contains("\"type\":\"response.output_item.added\"") && l.contains("\"reasoning\"")
        })
        .unwrap();
    let msg_idx = sse
        .lines()
        .find(|l| {
            l.contains("\"type\":\"response.output_item.added\"") && l.contains("\"message\"")
        })
        .unwrap();
    assert!(rs_idx.contains("\"output_index\":0"), "{rs_idx}");
    assert!(msg_idx.contains("\"output_index\":1"), "{msg_idx}");
    assert!(sse.contains("\"logprobs\":[]"));
    let live_created = sse
        .lines()
        .find(|l| l.contains("\"type\":\"response.created\""))
        .unwrap();
    let live_created_v: Value =
        serde_json::from_str(live_created.trim_start_matches("data: ")).unwrap();
    assert!(live_created_v["response"]["completed_at"].is_null());

    // 2. Responses SSE mid-stream trailer error emits `event: error` before `event: response.failed`.
    let err_resp = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/responses")
                .header("Host", HOST)
                .header("Authorization", format!("Bearer {key}"))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({ "model": "gemini-neon", "stream": true, "input": "FAIL_TRAILER" })
                        .to_string(),
                ))
                .unwrap(),
            LO,
        )
        .await;
    assert_eq!(err_resp.status(), StatusCode::OK);
    let err_sse = String::from_utf8(
        axum::body::to_bytes(err_resp.into_body(), 1 << 20)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    let e_pos = err_sse
        .find("event: error")
        .unwrap_or_else(|| panic!("missing event: error in SSE: {err_sse}"));
    let f_pos = err_sse
        .find("event: response.failed")
        .unwrap_or_else(|| panic!("missing event: response.failed in SSE: {err_sse}"));
    assert!(
        e_pos < f_pos,
        "expected event: error before response.failed: {err_sse}"
    );

    // 3. Vertex: ID-less functionCall/functionResponse, parametersJsonSchema, nullable + propertyOrdering,
    // responseMimeType/responseSchema, thinkingLevel, thoughtsTokenCount.
    let v_resp = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1beta/models/gemini-neon:generateContent")
                .header("Host", HOST)
                .header("x-goog-api-key", &key)
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "contents": [
                            { "role": "user", "parts": [{ "text": "check weather" }] },
                            { "role": "model", "parts": [{ "functionCall": { "name": "weather", "args": { "city": "NYC" } } }] },
                            { "role": "user", "parts": [{ "functionResponse": { "name": "weather", "response": { "temp": 20 } } }] }
                        ],
                        "tools": [{
                            "functionDeclarations": [{
                                "name": "weather",
                                "parametersJsonSchema": {
                                    "type": "object",
                                    "propertyOrdering": ["city"],
                                    "properties": { "city": { "type": "string", "nullable": true } }
                                }
                            }]
                        }],
                        "toolConfig": {
                            "functionCallingConfig": {
                                "mode": "AUTO",
                                "allowedFunctionNames": ["weather"]
                            }
                        },
                        "generationConfig": {
                            "responseMimeType": "application/json",
                            "responseSchema": { "type": "object" },
                            "thinkingConfig": { "thinkingLevel": "HIGH" }
                        }
                    })
                    .to_string(),
                ))
                .unwrap(),
            LO,
        )
        .await;
    assert_eq!(v_resp.status(), StatusCode::OK);
    let v_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(v_resp.into_body(), 1 << 20)
            .await
            .unwrap(),
    )
    .unwrap();
    let usage = &v_json["usageMetadata"];
    let prompt_toks = usage["promptTokenCount"].as_u64().unwrap();
    let cand_toks = usage["candidatesTokenCount"].as_u64().unwrap();
    let thought_toks = usage["thoughtsTokenCount"].as_u64().unwrap_or(0);
    let total_toks = usage["totalTokenCount"].as_u64().unwrap();
    assert!(thought_toks > 0, "{v_json}");
    assert_eq!(
        prompt_toks + cand_toks + thought_toks,
        total_toks,
        "{v_json}"
    );
    let last_prompt = seen.lock().unwrap().last().cloned().unwrap_or_default();
    assert!(
        last_prompt.contains("call_vtx_0"),
        "expected correlated call ID in prompt"
    );

    // Vertex 502 -> UNAVAILABLE.
    let v_err = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1beta/models/gemini-neon:generateContent")
                .header("Host", HOST)
                .header("x-goog-api-key", &key)
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({ "contents": [{ "role": "user", "parts": [{ "text": "FAIL_DOWN" }] }] })
                        .to_string(),
                ))
                .unwrap(),
            LO,
        )
        .await;
    let v_err_j: Value = serde_json::from_slice(
        &axum::body::to_bytes(v_err.into_body(), 1 << 20)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(v_err_j["error"]["status"], "UNAVAILABLE", "{v_err_j}");

    // 4. Anthropic: output_config, thinking.display: "omitted", document text, reject tool missing name.
    let a_bad = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/messages")
                .header("Host", HOST)
                .header("x-api-key", &key)
                .header("anthropic-version", "2023-06-01")
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "model": "gemini-neon",
                        "max_tokens": 64,
                        "tools": [{ "description": "no name" }],
                        "messages": [{ "role": "user", "content": "hi" }]
                    })
                    .to_string(),
                ))
                .unwrap(),
            LO,
        )
        .await;
    assert_eq!(a_bad.status(), StatusCode::BAD_REQUEST);

    let a_ok = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/messages")
                .header("Host", HOST)
                .header("x-api-key", &key)
                .header("anthropic-version", "2023-06-01")
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "model": "gemini-neon",
                        "max_tokens": 64,
                        "thinking": { "type": "enabled", "budget_tokens": 1024, "display": "omitted" },
                        "output_config": { "effort": "high" },
                        "messages": [{
                            "role": "user",
                            "content": [
                                { "type": "document", "source": { "type": "text", "media_type": "text/plain", "data": "doc body" } },
                                { "type": "text", "text": "summarize" }
                            ]
                        }]
                    })
                    .to_string(),
                ))
                .unwrap(),
            LO,
        )
        .await;
    assert_eq!(a_ok.status(), StatusCode::OK);
    let a_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(a_ok.into_body(), 1 << 20)
            .await
            .unwrap(),
    )
    .unwrap();
    let has_thinking = a_json["content"]
        .as_array()
        .unwrap()
        .iter()
        .any(|b| b["type"] == "thinking");
    assert!(
        !has_thinking,
        "thinking.display=omitted must hide thinking block: {a_json}"
    );
}

#[tokio::test]
async fn model_list_vertex_aliases_and_bare_anthropic_version_routing() {
    let h = harness("w2-models", two_accounts(), None).await;
    let (_, key) = h.issue_key(&json!({ "label": "k" })).await;
    let (st, body) = h
        .admin(
            "PUT",
            "/admin/api/model-mappings/my-alias",
            Some(&json!({ "target": "gemini-neon" })),
        )
        .await;
    assert_eq!(st, StatusCode::OK, "{body}");

    // Vertex GET /v1beta/models includes alias with baseModelId.
    let (st, v_list) = h
        .call("GET", "/v1beta/models", ("x-goog-api-key", &key), None)
        .await;
    assert_eq!(st, StatusCode::OK);
    let alias_entry = v_list["models"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["name"] == "models/my-alias")
        .unwrap();
    assert_eq!(alias_entry["baseModelId"], "gemini-neon");

    let (st, v_one) = h
        .call(
            "GET",
            "/v1beta/models/gemini-neon",
            ("x-goog-api-key", &key),
            None,
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(v_one["name"], "models/gemini-neon");

    let (st, _) = h
        .call(
            "GET",
            "/v1beta/models/no-such-model",
            ("x-goog-api-key", &key),
            None,
        )
        .await;
    assert_eq!(st, StatusCode::NOT_FOUND);

    // Bare GET /v1/models WITH anthropic-version -> Anthropic 4-field format.
    let a_resp = h
        .raw(
            "GET",
            "/v1/models",
            &[("x-api-key", &key), ("anthropic-version", "2023-06-01")],
            None,
        )
        .await;
    assert_eq!(a_resp.status(), StatusCode::OK);
    let a_body: Value = serde_json::from_slice(
        &axum::body::to_bytes(a_resp.into_body(), 1 << 20)
            .await
            .unwrap(),
    )
    .unwrap();
    let first_a = a_body["data"][0].as_object().unwrap();
    assert_eq!(
        first_a.len(),
        4,
        "Anthropic model must keep 4 exact fields: {first_a:?}"
    );
    assert_eq!(first_a["type"], "model");

    // Bare GET /v1/models WITHOUT anthropic-version -> OpenAI format.
    let (st, o_body) = h
        .call(
            "GET",
            "/v1/models",
            ("Authorization", &format!("Bearer {key}")),
            None,
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(o_body["object"], "list");
    assert_eq!(o_body["data"][0]["object"], "model");
}

#[test]
fn tool_choice_allowed_tools_parses_subset() {
    let req = json!({
        "model": "gemini-neon",
        "messages": [{ "role": "user", "content": "hi" }],
        "tools": [
            { "type": "function", "function": { "name": "a", "parameters": { "type": "object" } } },
            { "type": "function", "function": { "name": "b", "parameters": { "type": "object" } } },
            { "type": "function", "function": { "name": "c", "parameters": { "type": "object" } } }
        ],
        "tool_choice": {
            "type": "allowed_tools",
            "mode": "required",
            "tools": [
                { "type": "function", "function": { "name": "a" } },
                { "type": "function", "function": { "name": "c" } }
            ]
        }
    });
    let norm = normalize_chat_request(&req).unwrap();
    assert_eq!(
        norm.tool_choice,
        ToolChoice::Allowed {
            names: vec!["a".into(), "c".into()],
            required: true,
        }
    );
}

#[tokio::test]
async fn vertex_schema_preservation_call_ids_and_remote_media_fail_closed() {
    let (addr, seen) = spawn_recording_h2(|_| {
        let mut p = text_frame("ok", Some(3), None);
        p.extend_from_slice(&done_frame());
        MockH2Reply::Frames(p)
    })
    .await;
    let tmp = TempDir::new("w2-proto-vtx");
    let (gw, key) = make_gw(
        tmp.path(),
        addr,
        PoolPolicy::default(),
        &json!({ "timeoutMs": 5000 }),
        two_accounts(),
        EnvSnapshot::default(),
    );

    // T35/T36: preserve nullable enum & property literally named propertyOrdering; strip schema-level propertyOrdering.
    // T38: ID-less call avoids colliding with explicit call_vtx_0.
    // T39: explicit functionResponse ID marks matching pending call used.
    let v_req = json!({
        "contents": [
            { "role": "user", "parts": [{ "text": "go" }] },
            { "role": "model", "parts": [
                { "functionCall": { "name": "lookup", "args": {} } },
                { "functionCall": { "id": "call_vtx_0", "name": "lookup", "args": {} } },
                { "functionCall": { "id": "explicit_call_one", "name": "dup", "args": {} } },
                { "functionCall": { "id": "explicit_call_two", "name": "dup", "args": {} } }
            ]},
            { "role": "user", "parts": [
                { "functionResponse": { "id": "call_vtx_0", "name": "lookup", "response": { "a": 1 } } },
                { "functionResponse": { "name": "lookup", "response": { "a": 2 } } },
                { "functionResponse": { "id": "explicit_call_one", "name": "dup", "response": { "v": 1 } } },
                { "functionResponse": { "name": "dup", "response": { "v": 2 } } }
            ]}
        ],
        "tools": [{
            "functionDeclarations": [{
                "name": "cfg",
                "parameters": {
                    "type": "OBJECT",
                    "propertyOrdering": ["propertyOrdering"],
                    "properties": {
                        "mode": { "type": "STRING", "nullable": true, "enum": ["a", "b"] },
                        "propertyOrdering": { "type": "STRING" }
                    }
                }
            }]
        }]
    });
    let resp = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1beta/models/gemini-neon:generateContent")
                .header("Host", HOST)
                .header("x-goog-api-key", &key)
                .header("Content-Type", "application/json")
                .body(Body::from(v_req.to_string()))
                .unwrap(),
            LO,
        )
        .await;
    assert_eq!(resp.status(), StatusCode::OK);
    let prompt = seen.lock().unwrap().last().cloned().unwrap_or_default();
    assert!(prompt.contains("\"nullable\":true"), "{prompt}");
    assert!(!prompt.contains("[\"string\",\"null\"]"), "{prompt}");
    assert!(!prompt.contains("[\"propertyOrdering\"]"), "{prompt}");
    assert!(
        prompt.contains("\"propertyOrdering\":{\"type\":\"string\"}"),
        "{prompt}"
    );
    assert!(prompt.contains("call_vtx_1"), "{prompt}");
    assert!(
        prompt.contains(r#"{"tool_call_id":"explicit_call_one","content":"{\"v\":1}"}"#),
        "{prompt}"
    );
    assert!(
        prompt.contains(r#"{"tool_call_id":"explicit_call_two","content":"{\"v\":2}"}"#),
        "{prompt}"
    );
    assert!(
        !prompt.contains(r#"{"tool_call_id":"explicit_call_one","content":"{\"v\":2}"}"#),
        "{prompt}"
    );

    // T21: Anthropic rejects remote document URL.
    let a_bad = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/messages")
                .header("Host", HOST)
                .header("x-api-key", &key)
                .header("anthropic-version", "2023-06-01")
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "model": "gemini-neon",
                        "max_tokens": 64,
                        "messages": [{ "role": "user", "content": [
                            { "type": "document", "source": { "type": "url", "url": "https://example.com/a.pdf" } }
                        ]}]
                    })
                    .to_string(),
                ))
                .unwrap(),
            LO,
        )
        .await;
    assert_eq!(a_bad.status(), StatusCode::BAD_REQUEST);
    let a_txt = String::from_utf8(
        axum::body::to_bytes(a_bad.into_body(), 1 << 20)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    assert!(a_txt.contains("UNSUPPORTED_DOCUMENT_URL"), "{a_txt}");

    // T37: Vertex rejects remote PDF/video/audio fileData and malformed audio data URI.
    for (mime, uri, code) in [
        (
            "application/pdf",
            "https://example.com/a.pdf",
            "UNSUPPORTED_DOCUMENT_URL",
        ),
        (
            "video/mp4",
            "https://example.com/a.mp4",
            "UNSUPPORTED_VIDEO_URL",
        ),
        (
            "audio/mpeg",
            "https://example.com/a.mp3",
            "UNSUPPORTED_AUDIO_URL",
        ),
        (
            "audio/mpeg",
            "data:audio/mpeg,notbase64",
            "INVALID_AUDIO_DATA",
        ),
    ] {
        let r = gw
            .handle_with_remote(
                Request::builder()
                    .method("POST")
                    .uri("/v1beta/models/gemini-neon:generateContent")
                    .header("Host", HOST)
                    .header("x-goog-api-key", &key)
                    .header("Content-Type", "application/json")
                    .body(Body::from(
                        json!({ "contents": [{ "role": "user", "parts": [
                            { "fileData": { "mimeType": mime, "fileUri": uri } }
                        ]}]})
                        .to_string(),
                    ))
                    .unwrap(),
                LO,
            )
            .await;
        assert_eq!(r.status(), StatusCode::BAD_REQUEST, "{mime} {uri}");
        let txt = String::from_utf8(
            axum::body::to_bytes(r.into_body(), 1 << 20)
                .await
                .unwrap()
                .to_vec(),
        )
        .unwrap();
        assert!(txt.contains(code), "{mime} {uri}: {txt}");
    }
}

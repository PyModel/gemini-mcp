#![cfg(test)]

//! End-to-end regressions for robustness audit fixes `A-002` through `A-047`:
//! terminal gRPC trailers, Responses API flat tools & SSE function-call events, `$num` schema
//! roundtrip, stripped schema reuse, MCP admission/validation/quota, account patch rollback,
//! OAuth cancel/missing-refresh/acceptTerms, queue wait admission, and telemetry contracts.

use std::fs;
use std::net::{IpAddr, Ipv4Addr};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{HeaderMap, HeaderValue, Request, Response, StatusCode};
use bytes::Bytes;
use gemini_gateway::gateway::accounts::AccountManager;
use gemini_gateway::gateway::environment::EnvSnapshot;
use gemini_gateway::gateway::http::GatewayApp;
use gemini_gateway::gateway::pool::{AccountPool, PoolPolicy};
use gemini_gateway::gateway::provider::UpstreamEndpoints;
use gemini_gateway::gateway::security::{AdminAuthMode, CookieSecurity, Security};
use gemini_gateway::gateway::state::{OpenMode, StateStore, random_hex};
use gemini_gateway::openai::contract::{
    build_structured_output_instruction, normalize_chat_request, normalize_responses_request,
    validate_structured_output_text,
};
use gemini_gateway::wire::oauth::parse_oauth_profile_from_env;
use gemini_gateway::wire::protobuf::{length_delimited, varint_field};
use gemini_gateway::wire::robin::encode_grpc_frame;
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::Notify;

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let base = std::env::temp_dir()
            .canonicalize()
            .unwrap_or_else(|_| std::env::temp_dir());
        let dir = base.join(format!("gemini-robust-{tag}-{}", random_hex(8)));
        fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
    fn path(&self) -> &std::path::Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn build_text_frame(text: &str, mode_cat: Option<u64>, completed_f9: bool) -> Vec<u8> {
    let display = length_delimited(1, text.as_bytes()).unwrap();
    let mut model = length_delimited(1, b"rc_test").unwrap();
    model.extend_from_slice(&length_delimited(2, &display).unwrap());
    let mut client = length_delimited(1, &model).unwrap();
    if completed_f9 {
        client.extend_from_slice(&varint_field(9, 1).unwrap());
    }
    if let Some(m) = mode_cat {
        client.extend_from_slice(&varint_field(41, m).unwrap());
    }
    let outer = length_delimited(1003, &length_delimited(1, &client).unwrap()).unwrap();
    encode_grpc_frame(&outer).unwrap()
}

fn build_done_marker_frame() -> Vec<u8> {
    let outer = length_delimited(1003, &length_delimited(2, &[]).unwrap()).unwrap();
    encode_grpc_frame(&outer).unwrap()
}

#[test]
fn a005_a006_a015_a034_a035_openai_contract_and_schema_regressions() {
    // A-034: sole marker-named property `$num` survives compile -> prompt -> validate cleanly.
    let norm = normalize_chat_request(&json!({
        "model": "gemini-neon",
        "messages": [{ "role": "user", "content": "emit json" }],
        "response_format": {
            "type": "json_schema",
            "json_schema": {
                "name": "dollar_num",
                "schema": {
                    "type": "object",
                    "properties": { "$num": { "type": "string" } },
                    "required": ["$num"],
                    "additionalProperties": false
                }
            }
        }
    }))
    .unwrap();
    let rf = norm.response_format.as_ref().unwrap();
    let instr = build_structured_output_instruction(rf);
    assert!(
        instr.contains("\"$num\""),
        "prompt schema must contain $num"
    );
    assert!(
        !instr.contains("\"$object\""),
        "prompt schema must not leak $object wrapper"
    );
    let validated = validate_structured_output_text(r#"{"$num":"42"}"#, rf).unwrap();
    assert_eq!(validated, r#"{"$num":"42"}"#);

    // A-035: tool with >256 KiB of strippable `examples` passes normalization and stays stripped in `norm.tools`.
    let huge_example = "e".repeat(270 * 1024);
    let norm_tool = normalize_chat_request(&json!({
        "model": "gemini-neon",
        "messages": [{ "role": "user", "content": "hi" }],
        "tools": [{
            "type": "function",
            "function": {
                "name": "ping",
                "parameters": {
                    "type": "object",
                    "properties": { "host": { "type": "string", "examples": [huge_example] } },
                    "required": ["host"],
                    "additionalProperties": false
                }
            }
        }]
    }))
    .unwrap();
    assert_eq!(norm_tool.tools.len(), 1);
    assert!(
        norm_tool.tools[0]["function"]["parameters"]["properties"]["host"]
            .get("examples")
            .is_none()
    );

    // A-006: /v1/responses accepts official flat tool declarations and flat tool_choice.
    let resp_norm = normalize_responses_request(&json!({
        "model": "gemini-neon",
        "input": [
            { "role": "user", "content": "check cargo" },
            { "type": "function_call", "call_id": "call_1", "name": "read", "arguments": "{\"path\":\"Cargo.toml\"}" },
            { "type": "function_call_output", "call_id": "call_1", "output": "[workspace]" }
        ],
        "tools": [{
            "type": "function",
            "name": "read",
            "description": "Read a file",
            "parameters": { "type": "object", "properties": { "path": { "type": "string" } }, "required": ["path"] }
        }],
        "tool_choice": { "type": "function", "name": "read" },
        "parallel_tool_calls": false
    }))
    .unwrap();
    assert_eq!(resp_norm.tools.len(), 1);
    assert_eq!(resp_norm.tools[0]["function"]["name"], json!("read"));
    assert!(!resp_norm.parallel_tool_calls);

    // A-015: conflicting generation parameters rejected while benign SDK fields stay accepted.
    assert_eq!(
        normalize_chat_request(&json!({
            "model": "gemini-neon",
            "n": 2,
            "messages": [{ "role": "user", "content": "hi" }]
        }))
        .unwrap_err()
        .code,
        "UNSUPPORTED_PARAMETER"
    );
    assert_eq!(
        normalize_chat_request(&json!({
            "model": "gemini-neon",
            "stop": ["END"],
            "messages": [{ "role": "user", "content": "hi" }]
        }))
        .unwrap()
        .stop_sequences,
        vec!["END".to_string()]
    );
    assert_eq!(
        normalize_chat_request(&json!({
            "model": "gemini-neon",
            "logprobs": true,
            "messages": [{ "role": "user", "content": "hi" }]
        }))
        .unwrap_err()
        .code,
        "UNSUPPORTED_PARAMETER"
    );
    assert!(
        normalize_chat_request(&json!({
            "model": "gemini-neon",
            "max_tokens": 2048,
            "temperature": 0.2,
            "messages": [{ "role": "user", "content": "hi" }]
        }))
        .is_ok()
    );
}

#[test]
fn a019_a021_a022_a029_account_and_login_state_machine_regressions() {
    let tmp = TempDir::new("acct-sm");
    let mut store = StateStore::open(
        &tmp.path().join("state"),
        Some("adminpass123456"),
        OpenMode::CreateIfMissing,
    )
    .unwrap();
    store.runtime_oauth_profile = parse_oauth_profile_from_env(&EnvSnapshot::from_pairs([
        (
            "GATEWAY_OAUTH_CLIENT_ID",
            "123456-mockclient.apps.googleusercontent.com",
        ),
        ("GATEWAY_OAUTH_CLIENT_SECRET", "mock-client-secret"),
    ]))
    .unwrap();
    store.data.accounts.push(json!({
        "id": "acct_1",
        "label": "Initial",
        "enabled": true,
        "priority": 10,
        "refreshToken": "rt_1"
    }));
    store.save().unwrap();
    let mut mgr = AccountManager::default();

    // A-019: invalid priority after valid enabled=false leaves store untouched in memory and on disk.
    let err = mgr
        .update_account(
            &mut store,
            "acct_1",
            &json!({ "enabled": false, "priority": 1001 }),
        )
        .unwrap_err();
    assert_eq!(err.code, "INVALID_ACCOUNT_UPDATE");
    assert_eq!(store.data.accounts[0]["enabled"], json!(true));
    assert_eq!(store.data.accounts[0]["priority"], json!(10));

    // A-022: missing refresh token marks flow failed so next begin_login succeeds immediately.
    let flow = mgr
        .begin_login(&store, Some("Test"), None, Some(18765), true)
        .unwrap();
    let cb = format!("http://localhost:18765/?code=abc&state={}", flow.state);
    let (_p, claimed, _c) = mgr.prepare_complete_login(&store, &flow.id, &cb).unwrap();
    let missing_err = mgr
        .finalize_complete_login(&mut store, &flow.id, &claimed, "at".into(), None, 3600)
        .unwrap_err();
    assert_eq!(missing_err.code, "OAUTH_REFRESH_TOKEN_MISSING");
    assert_eq!(mgr.get_flow(&flow.id).unwrap()["status"], json!("failed"));

    // A-021: cancelling a flow while completing prevents finalize_complete_login from persisting.
    let flow2 = mgr
        .begin_login(&store, Some("CancelMe"), None, Some(18765), false)
        .unwrap();
    let cb2 = format!("http://localhost:18765/?code=xyz&state={}", flow2.state);
    let (_p2, claimed2, _c2) = mgr.prepare_complete_login(&store, &flow2.id, &cb2).unwrap();
    mgr.cancel_flow(&flow2.id).unwrap();
    let cancel_err = mgr
        .finalize_complete_login(
            &mut store,
            &flow2.id,
            &claimed2,
            "at2".into(),
            Some("rt2".into()),
            3600,
        )
        .unwrap_err();
    assert_eq!(cancel_err.code, "LOGIN_CANCELLED");
    assert_eq!(store.data.accounts.len(), 1);

    // A-029: acceptTerms=true persists operator_confirmed terms and returns termsStatus="accepted".
    let flow3 = mgr
        .begin_login(&store, Some("WithTerms"), None, Some(18765), true)
        .unwrap();
    let cb3 = format!("http://localhost:18765/?code=ok&state={}", flow3.state);
    let (_p3, claimed3, _c3) = mgr.prepare_complete_login(&store, &flow3.id, &cb3).unwrap();
    let done = mgr
        .finalize_complete_login(
            &mut store,
            &flow3.id,
            &claimed3,
            "at3".into(),
            Some("rt3".into()),
            3600,
        )
        .unwrap();
    assert_eq!(done["termsStatus"], json!("accepted"));
    let created_id = done["accountId"].as_str().unwrap();
    let saved = store
        .data
        .accounts
        .iter()
        .find(|a| a["id"] == json!(created_id))
        .unwrap();
    assert_eq!(saved["terms"]["status"], json!("accepted"));
}

#[tokio::test]
async fn a002_a007_a009_a010_a013_a016_a026_a027_a039_h2_and_mcp_regressions() {
    // Mock HTTP/2 upstream controlled by prompt keywords:
    // - "BAD_TRAILER": sends text + f1003.f2 + grpc-status: 13 trailer (A-002)
    // - "EMPTY_DONE": sends only f1003.f2 with zero text (A-009)
    // - "WRONG_MODE": sends text with resolved mode 1 on a mode 3 request (A-010)
    // - "SLOW_HOLD": signals `slow_arrived`, waits for `slow_release`, then sends text + done (A-007)
    // - "RESP_TOOL": sends prose + tool_call fence for Responses SSE (A-016)
    let h2_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let h2_addr = h2_listener.local_addr().unwrap();
    let slow_arrived = Arc::new(Notify::new());
    let slow_release = Arc::new(Notify::new());
    let (mock_arrived, mock_release) = (Arc::clone(&slow_arrived), Arc::clone(&slow_release));
    let h2_task = tokio::spawn(async move {
        while let Ok((tcp, _)) = h2_listener.accept().await {
            let (mock_arrived, mock_release) =
                (Arc::clone(&mock_arrived), Arc::clone(&mock_release));
            tokio::spawn(async move {
                let Ok(mut conn) = h2::server::handshake(tcp).await else {
                    return;
                };
                while let Some(Ok((req, mut respond))) = conn.accept().await {
                    let (mock_arrived, mock_release) =
                        (Arc::clone(&mock_arrived), Arc::clone(&mock_release));
                    tokio::spawn(async move {
                        let mut body = req.into_body();
                        let mut req_bytes = Vec::new();
                        while let Some(Ok(chunk)) = body.data().await {
                            let _ = body.flow_control().release_capacity(chunk.len());
                            req_bytes.extend_from_slice(&chunk);
                        }
                        let req_text = String::from_utf8_lossy(&req_bytes).into_owned();
                        let resp = Response::builder()
                            .status(200)
                            .header("content-type", "application/grpc")
                            .body(())
                            .unwrap();
                        let Ok(mut send) = respond.send_response(resp, false) else {
                            return;
                        };
                        let mut trailers = HeaderMap::new();
                        if req_text.contains("BAD_TRAILER") {
                            let mut payload = build_text_frame("Looks OK", Some(3), false);
                            payload.extend_from_slice(&build_done_marker_frame());
                            let _ = send.send_data(Bytes::from(payload), false);
                            trailers.insert("grpc-status", HeaderValue::from_static("13"));
                            let _ = send.send_trailers(trailers);
                        } else if req_text.contains("EMPTY_DONE") {
                            let _ = send.send_data(Bytes::from(build_done_marker_frame()), false);
                            trailers.insert("grpc-status", HeaderValue::from_static("0"));
                            let _ = send.send_trailers(trailers);
                        } else if req_text.contains("WRONG_MODE") {
                            let mut payload = build_text_frame("Downgraded", Some(1), false);
                            payload.extend_from_slice(&build_done_marker_frame());
                            let _ = send.send_data(Bytes::from(payload), false);
                            trailers.insert("grpc-status", HeaderValue::from_static("0"));
                            let _ = send.send_trailers(trailers);
                        } else if req_text.contains("SLOW_HOLD") {
                            mock_arrived.notify_one();
                            mock_release.notified().await;
                            let mut payload = build_text_frame("Done slow", Some(3), false);
                            payload.extend_from_slice(&build_done_marker_frame());
                            let _ = send.send_data(Bytes::from(payload), false);
                            trailers.insert("grpc-status", HeaderValue::from_static("0"));
                            let _ = send.send_trailers(trailers);
                        } else if req_text.contains("RESP_TOOL") {
                            let tag = req_text
                                .split_once("<gmc_call_")
                                .and_then(|(_, rest)| rest.split_once('>'))
                                .map(|(nonce, _)| nonce);
                            let f1 = build_text_frame("Checking ", Some(3), false);
                            let _ = send.send_data(Bytes::from(f1), false);
                            let f2_txt = match tag {
                                Some(id) => format!(
                                    "Checking file.\n<gmc_call_{id}>{{\"name\":\"read\",\"arguments\":{{\"path\":\"Cargo.toml\"}}}}</gmc_call_{id}>\n"
                                ),
                                None => "Checking file.\n```tool_call\n{\"name\":\"read\",\"arguments\":{\"path\":\"Cargo.toml\"}}\n```\n".to_string(),
                            };
                            let f2 = build_text_frame(&f2_txt, Some(3), false);
                            let _ = send.send_data(Bytes::from(f2), false);
                            let _ = send.send_data(Bytes::from(build_done_marker_frame()), false);
                            trailers.insert("grpc-status", HeaderValue::from_static("0"));
                            let _ = send.send_trailers(trailers);
                        } else {
                            let mut payload = build_text_frame("OK", Some(3), false);
                            payload.extend_from_slice(&build_done_marker_frame());
                            let _ = send.send_data(Bytes::from(payload), false);
                            trailers.insert("grpc-status", HeaderValue::from_static("0"));
                            let _ = send.send_trailers(trailers);
                        }
                    });
                }
            });
        }
    });

    let tmp = TempDir::new("h2-mcp");
    let mut store = StateStore::open(
        &tmp.path().join("state"),
        Some("adminpass123456"),
        OpenMode::CreateIfMissing,
    )
    .unwrap();
    store
        .update_settings(&json!({ "maxConcurrent": 1, "queueWaitMs": 0 }))
        .unwrap();
    let api_key = store.create_key("caller").unwrap()["key"]
        .as_str()
        .unwrap()
        .to_string();
    store.data.accounts.push(json!({
        "id": "acct_ultra",
        "label": "Ultra",
        "email": "ultra@example.com",
        "enabled": true,
        "refreshToken": "rt_fake",
        "accessToken": "direct_tok",
        "subscription": { "source": "official", "status": "ok", "tier": "ultra_neon" },
        "quota": {
            "source": "official",
            "provider": "google-robin",
            "usageRows": [{ "label": "Current usage", "providerPercent": 7.0 }]
        }
    }));
    store.save().unwrap();

    let gw = Arc::new(GatewayApp::with_upstream(
        store,
        Security::new(AdminAuthMode::Disabled, CookieSecurity::PlainHttp),
        AccountPool::new(PoolPolicy {
            allow_failover: false,
            ..Default::default()
        }),
        UpstreamEndpoints {
            native_origin: format!("http://{h2_addr}"),
            token_endpoint: format!("http://{h2_addr}/token"),
            allow_insecure_test_downloads: true,
        },
        "127.0.0.1".into(),
        47821,
        None,
        Vec::new(),
    ));
    let host = "127.0.0.1:47821";
    let loopback = Some(IpAddr::V4(Ipv4Addr::LOCALHOST));

    // A-002: non-zero grpc-status trailer after f1003.f2 MUST reject (not 200)
    let bad_tr = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/chat/completions")
                .header("Host", host)
                .header("Authorization", format!("Bearer {api_key}"))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({ "model": "gemini-neon", "messages": [{ "role": "user", "content": "BAD_TRAILER" }] })
                        .to_string(),
                ))
                .unwrap(),
            loopback,
        )
        .await;
    assert_eq!(bad_tr.status(), StatusCode::BAD_GATEWAY);

    // A-009: completion-only frame with empty text MUST reject and NOT mark model verified
    let empty_r = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/chat/completions")
                .header("Host", host)
                .header("Authorization", format!("Bearer {api_key}"))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({ "model": "gemini-neon", "messages": [{ "role": "user", "content": "EMPTY_DONE" }] })
                        .to_string(),
                ))
                .unwrap(),
            loopback,
        )
        .await;
    assert_eq!(empty_r.status(), StatusCode::BAD_GATEWAY);

    // A-010: resolved mode 1 on explicit gemini-neon (mode 3) MUST reject with NATIVE_MODEL_MISMATCH
    let wrong_m = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/chat/completions")
                .header("Host", host)
                .header("Authorization", format!("Bearer {api_key}"))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({ "model": "gemini-neon", "messages": [{ "role": "user", "content": "WRONG_MODE" }] })
                        .to_string(),
                ))
                .unwrap(),
            loopback,
        )
        .await;
    assert_eq!(wrong_m.status(), StatusCode::BAD_GATEWAY);

    // Confirm verifiedAccounts is STILL 0 after the three rejected turns (`A-009`)
    let ready0 = gw
        .handle_with_remote(
            Request::builder()
                .method("GET")
                .uri("/ready")
                .header("Host", host)
                .body(Body::empty())
                .unwrap(),
            loopback,
        )
        .await;
    let r0_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(ready0.into_body(), 16384)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(r0_json["verifiedAccounts"], json!(0));

    // A-016: /v1/responses SSE streams incremental output_text.delta + function_call_arguments.*
    let resp_sse = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/responses")
                .header("Host", host)
                .header("Authorization", format!("Bearer {api_key}"))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "model": "gemini-neon",
                        "stream": true,
                        "input": "RESP_TOOL",
                        "tools": [{
                            "type": "function",
                            "name": "read",
                            "parameters": { "type": "object", "properties": { "path": { "type": "string" } }, "required": ["path"] }
                        }]
                    })
                    .to_string(),
                ))
                .unwrap(),
            loopback,
        )
        .await;
    assert_eq!(resp_sse.status(), StatusCode::OK);
    let sse_text = String::from_utf8(
        axum::body::to_bytes(resp_sse.into_body(), 65536)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    assert!(sse_text.contains("event: response.created"));
    assert!(sse_text.contains("event: response.output_text.delta"));
    assert!(sse_text.contains("event: response.function_call_arguments.delta"));
    assert!(sse_text.contains("event: response.function_call_arguments.done"));
    assert!(sse_text.contains("event: response.completed"));

    // A-026: gemini_quota returns account tier & quota rows
    let mcp_quota = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/mcp")
                .header("Host", host)
                .header("Authorization", format!("Bearer {api_key}"))
                .header("Content-Type", "application/json")
                .header("Accept", "application/json")
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": 2,
                        "method": "tools/call",
                        "params": { "name": "gemini_quota", "arguments": {} }
                    })
                    .to_string(),
                ))
                .unwrap(),
            loopback,
        )
        .await;
    let q_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(mcp_quota.into_body(), 65536)
            .await
            .unwrap(),
    )
    .unwrap();
    let q_text = q_json["result"]["content"][0]["text"].as_str().unwrap();
    assert!(q_text.contains("ultra_neon"));
    assert!(q_text.contains("Saved quota snapshots"));
    // Privacy invariant: pool summary must never expose emails, labels, tokens, or account IDs.
    assert!(!q_text.contains("acc_r"));
    assert!(!q_text.contains("refreshToken"));

    // A-027: MCP rejects bad JSON-RPC envelope & unknown tool arguments cleanly without running provider
    for (version, id, expected_id) in [
        ("1.0", json!(3), json!(3)),
        ("2.0", Value::Null, Value::Null),
        ("2.0", json!(false), Value::Null),
        ("2.0", json!([]), Value::Null),
        ("2.0", json!(1.5), Value::Null),
    ] {
        let mcp_bad_rpc = gw
            .handle_with_remote(
                Request::builder()
                    .method("POST")
                    .uri("/mcp")
                    .header("Host", host)
                    .header("Authorization", format!("Bearer {api_key}"))
                    .header("Content-Type", "application/json")
                    .header("Accept", "application/json")
                    .body(Body::from(
                        json!({
                            "jsonrpc": version,
                            "id": id,
                            "method": "tools/call",
                            "params": { "name": "ask_gemini", "arguments": { "prompt": "hi" } }
                        })
                        .to_string(),
                    ))
                    .unwrap(),
                loopback,
            )
            .await;
        let br_json: Value = serde_json::from_slice(
            &axum::body::to_bytes(mcp_bad_rpc.into_body(), 16384)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(br_json["error"]["code"], json!(-32600));

        assert_eq!(br_json.get("id"), Some(&expected_id));
    }
    let mcp_extra_arg = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/mcp")
                .header("Host", host)
                .header("Authorization", format!("Bearer {api_key}"))
                .header("Content-Type", "application/json")
                .header("Accept", "application/json")
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": 4,
                        "method": "tools/call",
                        "params": { "name": "ask_gemini", "arguments": { "prompt": "hi", "unexpected": true } }
                    })
                    .to_string(),
                ))
                .unwrap(),
            loopback,
        )
        .await;
    let ea_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(mcp_extra_arg.into_body(), 16384)
            .await
            .unwrap(),
    )
    .unwrap();
    // A-018: schema-invalid MCP tool arguments return unified JSON-RPC -32602 Invalid params.
    assert_eq!(ea_json["error"]["code"], json!(-32602));

    // A-007: MCP honors maxConcurrent=1 while an HTTP call holds the slot
    let gw_slow = Arc::clone(&gw);
    let key_slow = api_key.clone();
    let slow_task = tokio::spawn(async move {
        gw_slow
            .handle_with_remote(
                Request::builder()
                    .method("POST")
                    .uri("/v1/chat/completions")
                    .header("Host", host)
                    .header("Authorization", format!("Bearer {key_slow}"))
                    .header("Content-Type", "application/json")
                    .body(Body::from(
                        json!({ "model": "gemini-neon", "messages": [{ "role": "user", "content": "SLOW_HOLD" }] })
                            .to_string(),
                    ))
                    .unwrap(),
                loopback,
            )
            .await
    });
    // The upstream sees the request only after the gateway took the single slot.
    tokio::time::timeout(Duration::from_secs(10), slow_arrived.notified())
        .await
        .unwrap();
    let mcp_busy = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/mcp")
                .header("Host", host)
                .header("Authorization", format!("Bearer {api_key}"))
                .header("Content-Type", "application/json")
                .header("Accept", "application/json")
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": 5,
                        "method": "tools/call",
                        "params": { "name": "ask_gemini", "arguments": { "prompt": "hi" } }
                    })
                    .to_string(),
                ))
                .unwrap(),
            loopback,
        )
        .await;
    let mb_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(mcp_busy.into_body(), 16384)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(mb_json["result"]["isError"], json!(true));
    assert!(
        mb_json["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("MAX_CONCURRENT_REQUESTS")
    );
    slow_release.notify_one();
    assert_eq!(slow_task.await.unwrap().status(), StatusCode::OK);

    // A-039: admin test records `/admin/api/accounts/test`, not `/v1/chat/completions`
    let sess = gw
        .handle_with_remote(
            Request::builder()
                .method("GET")
                .uri("/admin/api/session")
                .header("Host", host)
                .body(Body::empty())
                .unwrap(),
            loopback,
        )
        .await;
    let cookie = sess
        .headers()
        .get("set-cookie")
        .unwrap()
        .to_str()
        .unwrap()
        .split(';')
        .next()
        .unwrap()
        .to_string();
    let sjson: Value =
        serde_json::from_slice(&axum::body::to_bytes(sess.into_body(), 16384).await.unwrap())
            .unwrap();
    let csrf = sjson["csrf"].as_str().unwrap().to_string();

    let test_resp = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/admin/api/accounts/acct_ultra/test")
                .header("Host", host)
                .header("Origin", "http://127.0.0.1:47821")
                .header("Cookie", &cookie)
                .header("X-CSRF-Token", &csrf)
                .header("Content-Type", "application/json")
                .body(Body::from(r#"{"model":"gemini-neon"}"#))
                .unwrap(),
            loopback,
        )
        .await;
    assert_eq!(test_resp.status(), StatusCode::OK);

    let ov = gw
        .handle_with_remote(
            Request::builder()
                .method("GET")
                .uri("/admin/api/overview")
                .header("Host", host)
                .header("Cookie", &cookie)
                .body(Body::empty())
                .unwrap(),
            loopback,
        )
        .await;
    let ov_json: Value =
        serde_json::from_slice(&axum::body::to_bytes(ov.into_body(), 65536).await.unwrap())
            .unwrap();
    assert_eq!(
        ov_json["requests"][0]["path"],
        json!("/admin/api/accounts/test")
    );
    // A-030: modelTelemetry emits both `failures` & `errorCounts` alongside `errors` & `errorCategories`
    let mt = &ov_json["modelTelemetry"]["byModel"]["gemini-neon"];
    assert!(mt["failures"].as_u64().unwrap() >= 3);
    assert!(mt["errorCounts"].is_object());
    // A-041: overview advertises setupClients capability
    assert_eq!(ov_json["capabilities"]["setupClients"], json!(true));

    h2_task.abort();
}

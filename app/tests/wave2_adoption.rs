#![cfg(test)]
//! Wave 2 adoption integration tests (`G-04`, `G-06`, `G-07`, `G-11`):
//! ROBIN thoughts + `OpenAI` `reasoning_content`, streaming/non-streaming `stop` & `stop_sequences`,
//! native Anthropic `/v1/messages` + `/v1/messages/count_tokens`, and effort-suffixed/external aliases.

use std::fs;
use std::net::{IpAddr, Ipv4Addr};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{HeaderMap, HeaderValue, Request, StatusCode};
use bytes::Bytes;
use gemini_gateway::gateway::http::GatewayApp;
use gemini_gateway::gateway::pool::{AccountPool, PoolPolicy};
use gemini_gateway::gateway::provider::UpstreamEndpoints;
use gemini_gateway::gateway::security::{AdminAuthMode, CookieSecurity, Security};
use gemini_gateway::gateway::state::{OpenMode, StateStore, random_hex};
use gemini_gateway::wire::protobuf::{length_delimited, varint_field};
use gemini_gateway::wire::robin::{
    decode_grpc_frames, decode_process_query_frame, encode_grpc_frame,
};
use serde_json::{Value, json};
use tokio::net::TcpListener;

struct TempDir(PathBuf);

impl TempDir {
    fn new(prefix: &str) -> Self {
        let base = std::env::temp_dir()
            .canonicalize()
            .unwrap_or_else(|_| std::env::temp_dir());
        Self(base.join(format!("gemini-w2-{prefix}-{}", random_hex(8))))
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn frame_with_thought(text: Option<&str>, thought: Option<&str>, mode: u64, done: bool) -> Vec<u8> {
    let mut model = length_delimited(1, b"resp_w2").unwrap();
    if let Some(t) = text {
        let disp = length_delimited(1, t.as_bytes()).unwrap();
        model.extend_from_slice(&length_delimited(2, &disp).unwrap());
    }
    if let Some(th) = thought {
        let th_msg = length_delimited(1, th.as_bytes()).unwrap();
        model.extend_from_slice(&length_delimited(37, &th_msg).unwrap());
    }
    let mut client = length_delimited(1, &model).unwrap();
    if done {
        client.extend_from_slice(&varint_field(9, 1).unwrap());
    }
    client.extend_from_slice(&varint_field(41, mode).unwrap());
    let outer = length_delimited(1003, &length_delimited(1, &client).unwrap()).unwrap();
    encode_grpc_frame(&outer).unwrap()
}

fn extract_nonce(prompt: &str) -> Option<String> {
    let (_, rest) = prompt.split_once("<gmc_call_")?;
    let (nonce, _) = rest.split_once('>')?;
    Some(nonce.to_string())
}

#[test]
fn g04_robin_decodes_nested_and_direct_thought_frames() {
    let mut thought_frame = frame_with_thought(Some("Answer"), Some("Step 1: analyze"), 3, true);
    let frames = decode_grpc_frames(&mut thought_frame).unwrap();
    let decoded = decode_process_query_frame(&frames[0]).unwrap().unwrap();
    assert_eq!(decoded.text.as_deref(), Some("Answer"));
    assert_eq!(decoded.thoughts, vec!["Step 1: analyze".to_string()]);

    // Direct UTF-8 field 37 starting with '\n' (wire byte 0x0a) must decode cleanly without error.
    let mut model = length_delimited(1, b"resp_direct").unwrap();
    let disp = length_delimited(1, b"Done").unwrap();
    model.extend_from_slice(&length_delimited(2, &disp).unwrap());
    model.extend_from_slice(&length_delimited(37, b"\nDirect thought line").unwrap());
    let client = length_delimited(1, &model).unwrap();
    let outer = length_delimited(1003, &length_delimited(1, &client).unwrap()).unwrap();
    let mut raw = encode_grpc_frame(&outer).unwrap();
    let frames2 = decode_grpc_frames(&mut raw).unwrap();
    let dec2 = decode_process_query_frame(&frames2[0]).unwrap().unwrap();
    assert_eq!(dec2.thoughts, vec!["\nDirect thought line".to_string()]);
}

fn collect_sse_field(sse: &str, pointer: &str) -> String {
    let mut out = String::new();
    for line in sse.lines() {
        if let Some(rest) = line.strip_prefix("data: ")
            && rest != "[DONE]"
            && let Ok(v) = serde_json::from_str::<Value>(rest)
            && let Some(s) = v.pointer(pointer).and_then(Value::as_str)
        {
            out.push_str(s);
        }
    }
    out
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn g04_g06_g07_g11_thoughts_stop_anthropic_messages_and_effort_aliases() {
    let h2_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let h2_addr = h2_listener.local_addr().unwrap();
    let h2_task = tokio::spawn(async move {
        while let Ok((tcp, _)) = h2_listener.accept().await {
            tokio::spawn(async move {
                let Ok(mut conn) = h2::server::handshake(tcp).await else {
                    return;
                };
                while let Some(Ok((req, mut respond))) = conn.accept().await {
                    tokio::spawn(async move {
                        let mut bs = req.into_body();
                        let mut raw = Vec::new();
                        while let Some(Ok(c)) = bs.data().await {
                            let _ = bs.flow_control().release_capacity(c.len());
                            raw.extend_from_slice(&c);
                        }
                        let prompt = String::from_utf8_lossy(&raw).into_owned();
                        let resp = http::Response::builder()
                            .status(200)
                            .header("content-type", "application/grpc")
                            .body(())
                            .unwrap();
                        let Ok(mut send) = respond.send_response(resp, false) else {
                            return;
                        };
                        if prompt.contains("STREAM_THOUGHT_STOP") {
                            let _ = send.send_data(
                                Bytes::from(frame_with_thought(
                                    None,
                                    Some("Thinking step 1."),
                                    3,
                                    false,
                                )),
                                false,
                            );
                            tokio::time::sleep(Duration::from_millis(10)).await;
                            let _ = send.send_data(
                                Bytes::from(frame_with_thought(
                                    Some("Hello world EN"),
                                    Some("Thinking step 1. Step 2."),
                                    3,
                                    false,
                                )),
                                false,
                            );
                            tokio::time::sleep(Duration::from_millis(10)).await;
                            let _ = send.send_data(
                                Bytes::from(frame_with_thought(
                                    Some("Hello world END_STOP trailing ignored"),
                                    Some("Thinking step 1. Step 2."),
                                    3,
                                    true,
                                )),
                                false,
                            );
                        } else if prompt.contains("[Caller tool result]")
                            && prompt.contains("toolu_round2_ok")
                            && prompt.contains("CARGO_OK_77")
                        {
                            let _ = send.send_data(
                                Bytes::from(frame_with_thought(
                                    Some("Confirmed Cargo result CARGO_OK_77."),
                                    None,
                                    3,
                                    true,
                                )),
                                false,
                            );
                        } else if prompt.contains("ANTHROPIC_TOOL_FLOW") {
                            let nonce = extract_nonce(&prompt).unwrap();
                            let msg = format!(
                                "Let me inspect.\n<gmc_call_{nonce}>{{\"name\":\"read_file\",\"arguments\":{{\"path\":\"Cargo.toml\"}}}}</gmc_call_{nonce}>"
                            );
                            // Google AI Pro is eligible for gemini-carbon (mode 8)
                            let _ = send.send_data(
                                Bytes::from(frame_with_thought(
                                    Some(&msg),
                                    Some("Need to read Cargo.toml first."),
                                    8,
                                    true,
                                )),
                                false,
                            );
                        } else if prompt.contains("EFFORT_ALIAS_TEST") {
                            let _ = send.send_data(
                                Bytes::from(frame_with_thought(Some("Alias OK"), None, 3, true)),
                                false,
                            );
                        } else {
                            let _ = send.send_data(
                                Bytes::from(frame_with_thought(
                                    Some("Plain reply STOP_HERE hidden"),
                                    Some("Brief thought"),
                                    3,
                                    true,
                                )),
                                false,
                            );
                        }
                        let mut trailers = HeaderMap::new();
                        trailers.insert("grpc-status", HeaderValue::from_static("0"));
                        let _ = send.send_trailers(trailers);
                    });
                }
            });
        }
    });

    let tmp = TempDir::new("w2-all");
    let mut store =
        StateStore::open(&tmp.path().join("state"), None, OpenMode::CreateIfMissing).unwrap();
    let api_key = store.create_key("w2").unwrap()["key"]
        .as_str()
        .unwrap()
        .to_string();
    // Pro-only account (NO Ultra!) -> tests adaptive Claude Opus fallback to gemini-neon (`G-07`/`G-11`)!
    store.data.accounts.push(json!({
        "id": "acct_pro",
        "label": "Pro Only",
        "enabled": true,
        "refreshToken": "rt",
        "accessToken": "tok_pro",
        "subscription": { "source": "official", "status": "ok", "tier": "pro" }
    }));
    store.save().unwrap();

    let gw = Arc::new(GatewayApp::with_upstream(
        store,
        Security::new(AdminAuthMode::Disabled, CookieSecurity::PlainHttp),
        AccountPool::new(PoolPolicy::default()),
        UpstreamEndpoints {
            native_origin: format!("http://{h2_addr}"),
            token_endpoint: format!("http://{h2_addr}/token"),
            allow_insecure_test_downloads: false,
        },
        "127.0.0.1".into(),
        47821,
        None,
        Vec::new(),
    ));
    let host = "127.0.0.1:47821";
    let lo = Some(IpAddr::V4(Ipv4Addr::LOCALHOST));

    // 1. OpenAI non-streaming: `reasoning_content` + `stop` truncation (`G-04`, `G-06`)
    let oai_non = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/chat/completions")
                .header("Host", host)
                .header("Authorization", format!("Bearer {api_key}"))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "model": "gemini-4-neon-low",
                        "stop": ["STOP_HERE"],
                        "messages": [{ "role": "user", "content": "hi" }]
                    })
                    .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(oai_non.status(), StatusCode::OK);
    assert_eq!(oai_non.headers().get("x-thinking-level").unwrap(), "1");
    let oai_j: Value = serde_json::from_slice(
        &axum::body::to_bytes(oai_non.into_body(), 32768)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        oai_j["choices"][0]["message"]["content"],
        json!("Plain reply ")
    );
    assert_eq!(
        oai_j["choices"][0]["message"]["reasoning_content"],
        json!("Brief thought")
    );
    assert_eq!(oai_j["reasoning_effort"], json!("low"));

    // 2. OpenAI streaming: incremental `reasoning_content` + cross-chunk `stop` truncation
    let oai_sse = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/chat/completions")
                .header("Host", host)
                .header("Authorization", format!("Bearer {api_key}"))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "model": "gemini-neon",
                        "stream": true,
                        "stop": ["END_STOP"],
                        "messages": [{ "role": "user", "content": "STREAM_THOUGHT_STOP" }]
                    })
                    .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(oai_sse.status(), StatusCode::OK);
    let sse_txt = String::from_utf8(
        axum::body::to_bytes(oai_sse.into_body(), 65536)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    assert!(sse_txt.contains("\"reasoning_content\":\"Thinking step 1.\""));
    assert!(sse_txt.contains("\"reasoning_content\":\" Step 2.\""));
    let oai_joined = collect_sse_field(&sse_txt, "/choices/0/delta/content");
    assert_eq!(oai_joined, "Hello world ");
    assert!(!sse_txt.contains("END_STOP"));
    assert!(!sse_txt.contains("trailing ignored"));
    assert!(sse_txt.contains("data: [DONE]"));

    // 3. Anthropic `/v1/messages/count_tokens` with `x-api-key`
    let ct = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/messages/count_tokens")
                .header("Host", host)
                .header("x-api-key", &api_key)
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "model": "claude-opus-4-6",
                        "system": [{ "type": "text", "text": "You are helpful." }],
                        "messages": [{ "role": "user", "content": "Count my tokens please." }]
                    })
                    .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(ct.status(), StatusCode::OK);
    let ct_j: Value =
        serde_json::from_slice(&axum::body::to_bytes(ct.into_body(), 16384).await.unwrap())
            .unwrap();
    assert!(ct_j["input_tokens"].as_u64().unwrap() >= 1);

    // 4. Anthropic `/v1/messages` non-streaming: Claude Opus adaptive fallback on Pro-only pool + thinking + tool_use
    let anth_non = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/messages")
                .header("Host", host)
                .header("x-api-key", &api_key)
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "model": "claude-opus-4-6",
                        "max_tokens": 1024,
                        "thinking": { "type": "enabled", "budget_tokens": 8192 },
                        "tools": [{
                            "name": "read_file",
                            "description": "Read a file",
                            "input_schema": {
                                "type": "object",
                                "properties": { "path": { "type": "string" } },
                                "required": ["path"]
                            }
                        }],
                        "messages": [{ "role": "user", "content": "ANTHROPIC_TOOL_FLOW" }]
                    })
                    .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(anth_non.status(), StatusCode::OK);
    let anth_j: Value = serde_json::from_slice(
        &axum::body::to_bytes(anth_non.into_body(), 32768)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(anth_j["type"], json!("message"));
    assert_eq!(anth_j["model"], json!("claude-opus-4-6"));
    assert_eq!(anth_j["stop_reason"], json!("tool_use"));
    let blocks = anth_j["content"].as_array().unwrap();
    assert_eq!(blocks[0]["type"], json!("thinking"));
    assert_eq!(
        blocks[0]["thinking"],
        json!("Need to read Cargo.toml first.")
    );
    assert_eq!(blocks[1]["type"], json!("text"));
    assert_eq!(blocks[1]["text"], json!("Let me inspect."));
    assert_eq!(blocks[2]["type"], json!("tool_use"));
    assert!(blocks[2]["id"].as_str().unwrap().starts_with("toolu_"));
    assert_eq!(blocks[2]["name"], json!("read_file"));
    assert_eq!(blocks[2]["input"]["path"], json!("Cargo.toml"));

    // 5. Anthropic `/v1/messages` streaming SSE: thinking_delta + signature_delta + text_delta + stop_sequence
    let anth_sse = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/messages")
                .header("Host", host)
                .header("x-api-key", &api_key)
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "model": "claude-sonnet-4-5",
                        "max_tokens": 1024,
                        "stream": true,
                        "thinking": { "type": "adaptive" },
                        "stop_sequences": ["END_STOP"],
                        "messages": [{ "role": "user", "content": "STREAM_THOUGHT_STOP" }]
                    })
                    .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(anth_sse.status(), StatusCode::OK);
    let asse = String::from_utf8(
        axum::body::to_bytes(anth_sse.into_body(), 65536)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    assert!(asse.contains("event: message_start"));
    assert!(asse.contains("\"type\":\"thinking_delta\""));
    assert!(asse.contains("\"type\":\"signature_delta\""));
    assert!(asse.contains("\"type\":\"text_delta\""));
    assert_eq!(collect_sse_field(&asse, "/delta/text"), "Hello world ");
    assert!(!asse.contains("trailing ignored"));
    assert!(asse.contains("\"stop_reason\":\"stop_sequence\""));
    assert!(asse.contains("\"stop_sequence\":\"END_STOP\""));
    assert!(asse.contains("event: message_stop"));

    // 5b. Anthropic 2-turn `tool_use` -> `tool_result` + `system: null` round-trip
    let anth_turn2 = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/messages")
                .header("Host", host)
                .header("x-api-key", &api_key)
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "model": "claude-sonnet-4-5",
                        "max_tokens": 256,
                        "system": Value::Null,
                        "messages": [
                            { "role": "user", "content": "Read Cargo.toml" },
                            {
                                "role": "assistant",
                                "content": [
                                    { "type": "tool_use", "id": "toolu_round2_ok", "name": "read_file", "input": { "path": "Cargo.toml" } }
                                ]
                            },
                            {
                                "role": "user",
                                "content": [
                                    { "type": "tool_result", "tool_use_id": "toolu_round2_ok", "content": [{ "type": "text", "text": "CARGO_OK_77" }] }
                                ]
                            }
                        ]
                    })
                    .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(anth_turn2.status(), StatusCode::OK);
    let t2_j: Value = serde_json::from_slice(
        &axum::body::to_bytes(anth_turn2.into_body(), 16384)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        t2_j["content"][0]["text"],
        json!("Confirmed Cargo result CARGO_OK_77.")
    );

    // 6. Anthropic auth error uses native Anthropic error envelope
    let anth_unauth = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/messages")
                .header("Host", host)
                .header("x-api-key", "gsk_wrong")
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({ "model": "claude-sonnet-4-5", "max_tokens": 64, "messages": [{ "role": "user", "content": "hi" }] })
                        .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(anth_unauth.status(), StatusCode::UNAUTHORIZED);
    let err_j: Value = serde_json::from_slice(
        &axum::body::to_bytes(anth_unauth.into_body(), 8192)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(err_j["type"], json!("error"));
    assert_eq!(err_j["error"]["type"], json!("authentication_error"));

    // 7. Strict OpenAI still rejects `gpt-4` while accepting effort-suffixed Gemini aliases (`G-11`)
    let oai_gpt = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/chat/completions")
                .header("Host", host)
                .header("Authorization", format!("Bearer {api_key}"))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({ "model": "gpt-4", "messages": [{ "role": "user", "content": "hi" }] })
                        .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(oai_gpt.status(), StatusCode::BAD_REQUEST);

    h2_task.abort();
}

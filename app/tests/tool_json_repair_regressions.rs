#![cfg(test)]

//! Tool-call JSON recovery inside the per-turn nonce envelope: invalid string escapes, several
//! calls in one tag, and actionable diagnostics when a payload cannot be repaired.

mod support;

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::{Arc, Mutex};

use axum::body::Body;
use axum::http::{HeaderMap, HeaderValue, Request, Response, StatusCode};
use bytes::Bytes;
use gemini_gateway::gateway::environment::EnvSnapshot;
use gemini_gateway::gateway::http::GatewayApp;
use gemini_gateway::gateway::pool::PoolPolicy;
use serde_json::{Value, json};
use support::{TempDir, done_frame, make_gw, text_frame};
use tokio::net::TcpListener;

const LO: Option<IpAddr> = Some(IpAddr::V4(Ipv4Addr::LOCALHOST));

/// Upstream mock answering every turn with `payload` wrapped in the request's nonce tags, and
/// recording each prompt it received.
async fn spawn_upstream(payload: &'static str) -> (SocketAddr, Arc<Mutex<Vec<String>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let prompts = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&prompts);
    tokio::spawn(async move {
        while let Ok((tcp, _)) = listener.accept().await {
            let seen = Arc::clone(&seen);
            tokio::spawn(async move {
                let Ok(mut conn) = h2::server::handshake(tcp).await else {
                    return;
                };
                while let Some(Ok((req, mut respond))) = conn.accept().await {
                    let seen = Arc::clone(&seen);
                    tokio::spawn(async move {
                        let mut body = req.into_body();
                        let mut raw = Vec::new();
                        while let Some(Ok(c)) = body.data().await {
                            let _ = body.flow_control().release_capacity(c.len());
                            raw.extend_from_slice(&c);
                        }
                        let prompt = String::from_utf8_lossy(&raw).into_owned();
                        let (_, after) = prompt.split_once("<gmc_call_").unwrap();
                        let (nonce, _) = after.split_once('>').unwrap();
                        let text = format!("<gmc_call_{nonce}>{payload}</gmc_call_{nonce}>");
                        seen.lock().unwrap().push(prompt.clone());
                        let resp = Response::builder()
                            .status(200)
                            .header("content-type", "application/grpc")
                            .body(())
                            .unwrap();
                        let Ok(mut send) = respond.send_response(resp, false) else {
                            return;
                        };
                        let mut frames = text_frame(&text, Some(3), None);
                        frames.extend_from_slice(&done_frame());
                        let _ = send.send_data(Bytes::from(frames), false);
                        let mut trailers = HeaderMap::new();
                        trailers.insert("grpc-status", HeaderValue::from_static("0"));
                        let _ = send.send_trailers(trailers);
                    });
                }
            });
        }
    });
    (addr, prompts)
}

fn chat_tool_req(stream: bool) -> Value {
    json!({
        "model": "gemini-neon",
        "stream": stream,
        "tools": [{
            "type": "function",
            "function": {
                "name": "read_file",
                "parameters": {
                    "type": "object",
                    "properties": { "path": { "type": "string" } },
                    "required": ["path"],
                    "additionalProperties": false
                }
            }
        }],
        "messages": [{ "role": "user", "content": "go" }]
    })
}

async fn send_chat(gw: &GatewayApp, key: &str, stream: bool) -> (StatusCode, String) {
    let req = Request::builder()
        .method("POST")
        .uri("/v1/chat/completions")
        .header("Host", "127.0.0.1:47821")
        .header("Content-Type", "application/json")
        .header("Authorization", format!("Bearer {key}"))
        .body(Body::from(chat_tool_req(stream).to_string()))
        .unwrap();
    let resp = gw.handle_with_remote(req, LO).await;
    let status = resp.status();
    let bytes = axum::body::to_bytes(resp.into_body(), 1024 * 1024)
        .await
        .unwrap();
    (status, String::from_utf8(bytes.to_vec()).unwrap())
}

fn gateway(tag: &str, addr: SocketAddr) -> (TempDir, Arc<GatewayApp>, String) {
    let tmp = TempDir::new(tag);
    let (gw, key) = make_gw(
        tmp.path(),
        addr,
        PoolPolicy::default(),
        &json!({ "timeoutMs": 15000 }),
        vec![
            json!({ "id": "acct_1", "enabled": true, "refreshToken": "rt_1", "accessToken": "tok_1" }),
        ],
        EnvSnapshot::default(),
    );
    (tmp, gw, key)
}

/// Collects `(name, arguments)` per tool-call index from an `OpenAI` chat SSE body.
fn streamed_tool_calls(sse: &str) -> Vec<(String, String)> {
    let mut calls: Vec<(String, String)> = Vec::new();
    for line in sse.lines() {
        let Some(data) = line.strip_prefix("data: ") else {
            continue;
        };
        let Ok(chunk) = serde_json::from_str::<Value>(data) else {
            continue;
        };
        let Some(deltas) = chunk["choices"][0]["delta"]["tool_calls"].as_array() else {
            continue;
        };
        for d in deltas {
            let idx = usize::try_from(d["index"].as_u64().unwrap_or(0)).unwrap();
            while calls.len() <= idx {
                calls.push((String::new(), String::new()));
            }
            if let Some(n) = d["function"]["name"].as_str() {
                calls[idx].0.push_str(n);
            }
            if let Some(a) = d["function"]["arguments"].as_str() {
                calls[idx].1.push_str(a);
            }
        }
    }
    calls
}

#[tokio::test]
async fn invalid_string_escapes_are_repaired_without_losing_backslashes() {
    // `\d` and `\.` are invalid JSON escapes; the model meant literal backslashes.
    let (addr, captured) =
        spawn_upstream(r#"{"name":"read_file","arguments":{"path":"src\d+\.rs"}}"#).await;
    let (_tmp, gw, key) = gateway("tool-json-escape", addr);

    let (st, body) = send_chat(&gw, &key, false).await;
    assert_eq!(st, StatusCode::OK, "{body}");
    let v: Value = serde_json::from_str(&body).unwrap();
    let call = &v["choices"][0]["message"]["tool_calls"][0];
    assert_eq!(call["function"]["name"], "read_file");
    let args: Value =
        serde_json::from_str(call["function"]["arguments"].as_str().unwrap()).unwrap();
    assert_eq!(args["path"], r"src\d+\.rs");
    assert_eq!(
        captured.lock().unwrap().len(),
        1,
        "repaired without a retry"
    );

    let (st, sse) = send_chat(&gw, &key, true).await;
    assert_eq!(st, StatusCode::OK, "{sse}");
    let calls = streamed_tool_calls(&sse);
    assert_eq!(calls.len(), 1, "{sse}");
    assert_eq!(calls[0].0, "read_file");
    let args: Value = serde_json::from_str(&calls[0].1).unwrap();
    assert_eq!(args["path"], r"src\d+\.rs");
    assert!(!sse.contains("MALFORMED_TOOL_CALL"), "{sse}");
}

#[tokio::test]
async fn several_calls_in_one_tag_are_released_as_parallel_calls() {
    for payload in [
        "{\"name\":\"read_file\",\"arguments\":{\"path\":\"a.rs\"}}\n{\"name\":\"read_file\",\"arguments\":{\"path\":\"b.rs\"}}",
        "[{\"name\":\"read_file\",\"arguments\":{\"path\":\"a.rs\"}},{\"name\":\"read_file\",\"arguments\":{\"path\":\"b.rs\"}}]",
    ] {
        let (addr, _) = spawn_upstream(payload).await;
        let (_tmp, gw, key) = gateway("tool-json-multi", addr);
        let (st, body) = send_chat(&gw, &key, false).await;
        assert_eq!(st, StatusCode::OK, "{payload}: {body}");
        let v: Value = serde_json::from_str(&body).unwrap();
        let paths: Vec<String> = v["choices"][0]["message"]["tool_calls"]
            .as_array()
            .unwrap()
            .iter()
            .map(|c| {
                let a: Value =
                    serde_json::from_str(c["function"]["arguments"].as_str().unwrap()).unwrap();
                a["path"].as_str().unwrap().to_string()
            })
            .collect();
        assert_eq!(paths, ["a.rs", "b.rs"], "{payload}");
    }
}

#[tokio::test]
async fn unrepairable_payload_names_the_problem_and_retries_with_a_specific_hint() {
    // The JSON object is cut off before its closing braces, then the closing tag follows.
    let (addr, captured) =
        spawn_upstream(r#"{"name":"read_file","arguments":{"path":"a.rs""#).await;
    let (_tmp, gw, key) = gateway("tool-json-truncated", addr);

    let (st, body) = send_chat(&gw, &key, false).await;
    assert_eq!(st, StatusCode::BAD_GATEWAY, "{body}");
    let v: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(v["error"]["code"], "MALFORMED_TOOL_CALL");
    let msg = v["error"]["message"].as_str().unwrap();
    assert!(msg.contains("truncated"), "{msg}");
    assert!(msg.contains("No tool call was released"), "{msg}");

    let prompts: Vec<String> = captured.lock().unwrap().clone();
    assert!(prompts.len() >= 2, "a corrective retry ran");
    assert!(
        prompts[1].contains("was cut off"),
        "retry prompt explains the truncation"
    );
}

#![cfg(test)]
//! Streamable HTTP MCP SSE (`Accept: text/event-stream`) regression tests:
//! immediate SSE commit, `: keepalive` heartbeats, `notifications/progress` events,
//! backward-compatible `application/json`, and prompt upstream cancellation/slot release
//! on client disconnect.

use std::fs;
use std::net::{IpAddr, Ipv4Addr};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::http::{HeaderMap, HeaderValue, Request, StatusCode};
use bytes::Bytes;
use gemini_gateway::gateway::environment::EnvSnapshot;
use gemini_gateway::gateway::http::GatewayApp;
use gemini_gateway::gateway::pool::{AccountPool, PoolPolicy};
use gemini_gateway::gateway::provider::UpstreamEndpoints;
use gemini_gateway::gateway::security::{AdminAuthMode, CookieSecurity, Security};
use gemini_gateway::gateway::state::{OpenMode, StateStore, random_hex};
use gemini_gateway::wire::protobuf::{length_delimited, varint_field};
use gemini_gateway::wire::robin::encode_grpc_frame;
use http_body_util::BodyExt;
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::Notify;

struct TempDir(PathBuf);

impl TempDir {
    fn new(prefix: &str) -> Self {
        let base = std::env::temp_dir()
            .canonicalize()
            .unwrap_or_else(|_| std::env::temp_dir());
        Self(base.join(format!("gemini-mcp-sse-{prefix}-{}", random_hex(8))))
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

fn frame_with_text(text: &str, mode: u64) -> Vec<u8> {
    let disp = length_delimited(1, text.as_bytes()).unwrap();
    let mut model = length_delimited(1, b"resp_mcp_sse").unwrap();
    model.extend_from_slice(&length_delimited(2, &disp).unwrap());
    let mut client = length_delimited(1, &model).unwrap();
    client.extend_from_slice(&varint_field(9, 1).unwrap());
    client.extend_from_slice(&varint_field(41, mode).unwrap());
    let outer = length_delimited(1003, &length_delimited(1, &client).unwrap()).unwrap();
    encode_grpc_frame(&outer).unwrap()
}

fn build_gateway(
    tmp: &TempDir,
    h2_addr: std::net::SocketAddr,
    max_concurrent: usize,
) -> (Arc<GatewayApp>, String) {
    let state_dir = tmp.path().join("state");
    let mut store = StateStore::open(&state_dir, None, OpenMode::CreateIfMissing).unwrap();
    let api_key = store.create_key("mcp-sse").unwrap()["key"]
        .as_str()
        .unwrap()
        .to_string();
    store.data.accounts.push(json!({
        "id": "acct_sse",
        "label": "SSE Ultra",
        "enabled": true,
        "refreshToken": "refresh_sse",
        "accessToken": "tok_sse",
        "subscription": { "source": "official", "status": "ok", "tier": "ultra_neon" }
    }));
    store.save().unwrap();
    store
        .update_settings(&json!({ "maxConcurrent": max_concurrent }))
        .unwrap();

    let mut gw = GatewayApp::with_upstream(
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
    );
    gw.env = EnvSnapshot::from_pairs([("GATEWAY_SSE_KEEPALIVE_MS", "40")]);
    (Arc::new(gw), api_key)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mcp_streamable_http_progress_keepalive_and_json_compat() {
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
                        while let Some(Ok(c)) = bs.data().await {
                            let _ = bs.flow_control().release_capacity(c.len());
                        }
                        tokio::time::sleep(Duration::from_millis(160)).await;
                        let resp = axum::http::Response::builder()
                            .status(200)
                            .header("content-type", "application/grpc")
                            .body(())
                            .unwrap();
                        if let Ok(mut send) = respond.send_response(resp, false) {
                            let _ = send
                                .send_data(Bytes::from(frame_with_text("LONG_MCP_OK", 3)), false);
                            let mut tr = HeaderMap::new();
                            tr.insert("grpc-status", HeaderValue::from_static("0"));
                            let _ = send.send_trailers(tr);
                        }
                    });
                }
            });
        }
    });

    let tmp = TempDir::new("progress-keepalive");
    let (gw, api_key) = build_gateway(&tmp, h2_addr, 4);
    let lo = Some(IpAddr::V4(Ipv4Addr::LOCALHOST));

    // 1. Accept: application/json, text/event-stream + _meta.progressToken -> notifications/progress
    let progress_resp = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/mcp")
                .header("Host", "127.0.0.1:47821")
                .header("Authorization", format!("Bearer {api_key}"))
                .header("Content-Type", "application/json")
                .header("Accept", "application/json, text/event-stream")
                .header("MCP-Protocol-Version", "2025-11-25")
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": 7,
                        "method": "tools/call",
                        "params": {
                            "name": "ask_gemini",
                            "arguments": { "prompt": "long task", "model": "gemini-neon" },
                            "_meta": { "progressToken": "pt-42" }
                        }
                    })
                    .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(progress_resp.status(), StatusCode::OK);
    assert!(
        progress_resp
            .headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.starts_with("text/event-stream"))
    );
    assert_eq!(
        progress_resp
            .headers()
            .get("x-accel-buffering")
            .and_then(|v| v.to_str().ok()),
        Some("no")
    );
    let progress_text = String::from_utf8(
        axum::body::to_bytes(progress_resp.into_body(), 1024 * 1024)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    assert!(progress_text.contains(": connected"), "{progress_text}");
    assert!(
        progress_text.contains("notifications/progress") && progress_text.contains("\"pt-42\""),
        "expected progress notifications: {progress_text}"
    );
    assert!(
        progress_text.contains("LONG_MCP_OK") && progress_text.contains("\"id\":7"),
        "expected final JSON-RPC reply: {progress_text}"
    );

    // 2. Accept: text/event-stream WITHOUT _meta.progressToken -> : keepalive heartbeats + reply
    let keepalive_resp = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/mcp")
                .header("Host", "127.0.0.1:47821")
                .header("Authorization", format!("Bearer {api_key}"))
                .header("Content-Type", "application/json")
                .header("Accept", "text/event-stream")
                .header("MCP-Protocol-Version", "2025-11-25")
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": 9,
                        "method": "tools/call",
                        "params": {
                            "name": "ask_gemini",
                            "arguments": { "prompt": "keepalive task", "model": "gemini-neon" }
                        }
                    })
                    .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(keepalive_resp.status(), StatusCode::OK);
    let keepalive_text = String::from_utf8(
        axum::body::to_bytes(keepalive_resp.into_body(), 1024 * 1024)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    assert!(keepalive_text.contains(": connected"), "{keepalive_text}");
    assert!(keepalive_text.contains(": keepalive"), "{keepalive_text}");
    assert!(!keepalive_text.contains("notifications/progress"));
    assert!(
        keepalive_text.contains("LONG_MCP_OK") && keepalive_text.contains("\"id\":9"),
        "{keepalive_text}"
    );

    // 3. Accept: application/json -> backward-compatible unary JSON response
    let json_resp = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/mcp")
                .header("Host", "127.0.0.1:47821")
                .header("Authorization", format!("Bearer {api_key}"))
                .header("Content-Type", "application/json")
                .header("Accept", "application/json")
                .header("MCP-Protocol-Version", "2025-11-25")
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": 8,
                        "method": "tools/call",
                        "params": {
                            "name": "ask_gemini",
                            "arguments": { "prompt": "json task", "model": "gemini-neon" }
                        }
                    })
                    .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(json_resp.status(), StatusCode::OK);
    assert!(
        json_resp
            .headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.starts_with("application/json"))
    );
    let jbody: Value = serde_json::from_slice(
        &axum::body::to_bytes(json_resp.into_body(), 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(jbody["id"], json!(8));
    assert_eq!(jbody["result"]["content"][0]["text"], json!("LONG_MCP_OK"));

    h2_task.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mcp_sse_client_disconnect_cancels_upstream_and_frees_slot() {
    let h2_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let h2_addr = h2_listener.local_addr().unwrap();
    let req_count = Arc::new(AtomicUsize::new(0));
    let first_started = Arc::new(Notify::new());
    let req_count_srv = Arc::clone(&req_count);
    let first_started_srv = Arc::clone(&first_started);

    let h2_task = tokio::spawn(async move {
        while let Ok((tcp, _)) = h2_listener.accept().await {
            let req_count_srv = Arc::clone(&req_count_srv);
            let first_started_srv = Arc::clone(&first_started_srv);
            tokio::spawn(async move {
                let Ok(mut conn) = h2::server::handshake(tcp).await else {
                    return;
                };
                while let Some(Ok((req, mut respond))) = conn.accept().await {
                    let n = req_count_srv.fetch_add(1, Ordering::SeqCst);
                    let first_started_srv = Arc::clone(&first_started_srv);
                    tokio::spawn(async move {
                        let mut bs = req.into_body();
                        while let Some(Ok(c)) = bs.data().await {
                            let _ = bs.flow_control().release_capacity(c.len());
                        }
                        if n == 0 {
                            first_started_srv.notify_one();
                            // Stall the first upstream request far longer than the test deadline.
                            tokio::time::sleep(Duration::from_secs(30)).await;
                            return;
                        }
                        let resp = axum::http::Response::builder()
                            .status(200)
                            .header("content-type", "application/grpc")
                            .body(())
                            .unwrap();
                        if let Ok(mut send) = respond.send_response(resp, false) {
                            let _ = send.send_data(
                                Bytes::from(frame_with_text("SECOND_SLOT_OK", 3)),
                                false,
                            );
                            let mut tr = HeaderMap::new();
                            tr.insert("grpc-status", HeaderValue::from_static("0"));
                            let _ = send.send_trailers(tr);
                        }
                    });
                }
            });
        }
    });

    let tmp = TempDir::new("disconnect-cancel");
    let (gw, api_key) = build_gateway(&tmp, h2_addr, 1);
    let lo = Some(IpAddr::V4(Ipv4Addr::LOCALHOST));

    let sse_resp = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/mcp")
                .header("Host", "127.0.0.1:47821")
                .header("Authorization", format!("Bearer {api_key}"))
                .header("Content-Type", "application/json")
                .header("Accept", "text/event-stream")
                .header("MCP-Protocol-Version", "2025-11-25")
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": 101,
                        "method": "tools/call",
                        "params": {
                            "name": "ask_gemini",
                            "arguments": { "prompt": "stalled", "model": "gemini-neon" }
                        }
                    })
                    .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(sse_resp.status(), StatusCode::OK);
    let mut body = sse_resp.into_body();
    let first_frame = tokio::time::timeout(Duration::from_secs(2), body.frame())
        .await
        .expect("initial SSE frame")
        .expect("some frame")
        .expect("ok frame");
    let bytes = first_frame.into_data().unwrap();
    assert!(bytes.starts_with(b": connected"));

    tokio::time::timeout(Duration::from_secs(2), first_started.notified())
        .await
        .expect("upstream received request 1");

    // Simulate client disconnect: dropping the response body must wake `sse.closed()` and drop the slot.
    drop(body);

    // Poll with a bounded deadline (no fixed sleep) until the sole concurrency slot is released.
    let deadline = Instant::now() + Duration::from_secs(3);
    let jbody = loop {
        let resp = gw
            .handle_with_remote(
                Request::builder()
                    .method("POST")
                    .uri("/mcp")
                    .header("Host", "127.0.0.1:47821")
                    .header("Authorization", format!("Bearer {api_key}"))
                    .header("Content-Type", "application/json")
                    .header("Accept", "application/json")
                    .header("MCP-Protocol-Version", "2025-11-25")
                    .body(Body::from(
                        json!({
                            "jsonrpc": "2.0",
                            "id": 102,
                            "method": "tools/call",
                            "params": {
                                "name": "ask_gemini",
                                "arguments": { "prompt": "follow-up", "model": "gemini-neon" }
                            }
                        })
                        .to_string(),
                    ))
                    .unwrap(),
                lo,
            )
            .await;
        let status = resp.status();
        let bytes = axum::body::to_bytes(resp.into_body(), 1024 * 1024)
            .await
            .unwrap();
        let parsed: Option<Value> = serde_json::from_slice(&bytes).ok();
        let slot_busy = status == StatusCode::TOO_MANY_REQUESTS
            || parsed.as_ref().is_some_and(|v| {
                v["result"]["isError"] == json!(true)
                    && v["result"]["content"][0]["text"]
                        .as_str()
                        .is_some_and(|t| t.contains("MAX_CONCURRENT_REQUESTS"))
            });
        if status == StatusCode::OK && !slot_busy {
            break parsed.unwrap();
        }
        assert!(
            Instant::now() < deadline,
            "concurrency slot was not released promptly after MCP SSE disconnect (status={status}, body={parsed:?})"
        );
        tokio::task::yield_now().await;
    };

    assert_eq!(jbody["id"], json!(102));
    assert_eq!(
        jbody["result"]["content"][0]["text"],
        json!("SECOND_SLOT_OK")
    );

    h2_task.abort();
}

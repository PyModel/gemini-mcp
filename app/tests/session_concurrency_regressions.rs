#![cfg(test)]

//! Per-session concurrency cap (`maxConcurrentPerSession`): one client session and its subagents
//! (grouped by `x-opencode-parent-session-id`) cannot take every admission slot, so other
//! sessions keep working.

mod support;

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{HeaderMap, HeaderValue, Request, Response, StatusCode};
use bytes::Bytes;
use gemini_gateway::gateway::environment::EnvSnapshot;
use gemini_gateway::gateway::http::GatewayApp;
use gemini_gateway::gateway::pool::PoolPolicy;
use serde_json::{Value, json};
use support::{TempDir, done_frame, make_gw, text_frame};
use tokio::net::TcpListener;
use tokio::sync::Semaphore;

const HOST: &str = "127.0.0.1:47821";
const LO: Option<IpAddr> = Some(IpAddr::V4(Ipv4Addr::LOCALHOST));

/// Mock upstream: prompts containing `HOLD` signal `arrived` and keep their stream open until the
/// test adds a `release` permit; every other prompt answers `FAST_OK` at once.
async fn spawn_hold_mock(arrived: Arc<Semaphore>, release: Arc<Semaphore>) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((tcp, _)) = listener.accept().await {
            let (arrived, release) = (Arc::clone(&arrived), Arc::clone(&release));
            tokio::spawn(async move {
                let Ok(mut conn) = h2::server::handshake(tcp).await else {
                    return;
                };
                while let Some(Ok((req, mut respond))) = conn.accept().await {
                    let (arrived, release) = (Arc::clone(&arrived), Arc::clone(&release));
                    tokio::spawn(async move {
                        let mut body = req.into_body();
                        let mut raw = Vec::new();
                        while let Some(Ok(c)) = body.data().await {
                            let _ = body.flow_control().release_capacity(c.len());
                            raw.extend_from_slice(&c);
                        }
                        let resp = Response::builder()
                            .status(200)
                            .header("content-type", "application/grpc")
                            .body(())
                            .unwrap();
                        let Ok(mut send) = respond.send_response(resp, false) else {
                            return;
                        };
                        let text = if String::from_utf8_lossy(&raw).contains("HOLD") {
                            arrived.add_permits(1);
                            release.acquire().await.unwrap().forget();
                            "HELD"
                        } else {
                            "FAST_OK"
                        };
                        let mut payload = text_frame(text, Some(3), None);
                        payload.extend_from_slice(&done_frame());
                        let _ = send.send_data(Bytes::from(payload), false);
                        let mut tr = HeaderMap::new();
                        tr.insert("grpc-status", HeaderValue::from_static("0"));
                        let _ = send.send_trailers(tr);
                    });
                }
            });
        }
    });
    addr
}

async fn chat(
    gw: &GatewayApp,
    key: &str,
    content: &str,
    headers: &[(&str, &str)],
) -> (StatusCode, HeaderMap, Value) {
    let mut b = Request::builder()
        .method("POST")
        .uri("/v1/chat/completions")
        .header("Host", HOST)
        .header("Authorization", format!("Bearer {key}"))
        .header("Content-Type", "application/json");
    for (k, v) in headers {
        b = b.header(*k, *v);
    }
    let body =
        json!({ "model": "gemini-neon", "messages": [{ "role": "user", "content": content }] });
    let resp = gw
        .handle_with_remote(b.body(Body::from(body.to_string())).unwrap(), LO)
        .await;
    let status = resp.status();
    let hdrs = resp.headers().clone();
    let bytes = axum::body::to_bytes(resp.into_body(), 1 << 20)
        .await
        .unwrap();
    (
        status,
        hdrs,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

fn one_account() -> Vec<Value> {
    vec![json!({ "id": "acct_1", "enabled": true, "refreshToken": "rt1", "accessToken": "tok_1" })]
}

const PARENT: [(&str, &str); 1] = [("x-opencode-session-id", "ses_parent")];
const CHILD_1: [(&str, &str); 2] = [
    ("x-opencode-session-id", "ses_child_1"),
    ("x-opencode-parent-session-id", "ses_parent"),
];
const CHILD_2: [(&str, &str); 2] = [
    ("x-opencode-session-id", "ses_child_2"),
    ("x-opencode-parent-session-id", "ses_parent"),
];
const OTHER: [(&str, &str); 1] = [("x-opencode-session-id", "ses_other")];

async fn wait_arrivals(arrived: &Semaphore, n: u32) {
    tokio::time::timeout(Duration::from_secs(10), arrived.acquire_many(n))
        .await
        .expect("held turns reached the upstream")
        .unwrap()
        .forget();
}

#[tokio::test]
async fn session_cap_rejects_a_third_subagent_and_keeps_a_slot_for_another_session() {
    let (arrived, release) = (Arc::new(Semaphore::new(0)), Arc::new(Semaphore::new(0)));
    let addr = spawn_hold_mock(Arc::clone(&arrived), Arc::clone(&release)).await;
    let tmp = TempDir::new("session-cap-reject");
    let (gw, key) = make_gw(
        tmp.path(),
        addr,
        PoolPolicy::default(),
        &json!({ "maxConcurrent": 3, "queueWaitMs": 0, "maxConcurrentPerSession": 2 }),
        one_account(),
        EnvSnapshot::default(),
    );

    let held: Vec<_> = [&PARENT[..], &CHILD_1[..]]
        .into_iter()
        .map(|h| {
            let (gw, key) = (Arc::clone(&gw), key.clone());
            let h: Vec<(String, String)> =
                h.iter().map(|(k, v)| ((*k).into(), (*v).into())).collect();
            tokio::spawn(async move {
                let h: Vec<(&str, &str)> =
                    h.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
                chat(&gw, &key, "HOLD", &h).await
            })
        })
        .collect();
    wait_arrivals(&arrived, 2).await;

    // The parent session and one subagent hold 2 of 3 slots: a second subagent is refused.
    let (st, hdrs, body) = chat(&gw, &key, "FAST", &CHILD_2).await;
    assert_eq!(st, StatusCode::TOO_MANY_REQUESTS, "{body}");
    assert_eq!(body["error"]["code"], "SESSION_CONCURRENCY_LIMIT", "{body}");
    assert_eq!(hdrs.get("retry-after").unwrap(), "1");

    // Another session still gets the free slot, and so does a request without a session.
    let (st, _, body) = chat(&gw, &key, "FAST", &OTHER).await;
    assert_eq!(st, StatusCode::OK, "{body}");
    assert_eq!(body["choices"][0]["message"]["content"], "FAST_OK");
    let (st, _, body) = chat(&gw, &key, "FAST", &[]).await;
    assert_eq!(st, StatusCode::OK, "{body}");

    release.add_permits(2);
    for t in held {
        let (st, _, body) = t.await.unwrap();
        assert_eq!(st, StatusCode::OK, "{body}");
    }
    // Once the session's turns finish, it may run again.
    let (st, _, body) = chat(&gw, &key, "FAST", &CHILD_2).await;
    assert_eq!(st, StatusCode::OK, "{body}");
}

#[tokio::test]
async fn queued_subagent_waits_for_its_session_while_other_sessions_pass() {
    let (arrived, release) = (Arc::new(Semaphore::new(0)), Arc::new(Semaphore::new(0)));
    let addr = spawn_hold_mock(Arc::clone(&arrived), Arc::clone(&release)).await;
    let tmp = TempDir::new("session-cap-queue");
    let (gw, key) = make_gw(
        tmp.path(),
        addr,
        PoolPolicy::default(),
        &json!({ "maxConcurrent": 3, "queueWaitMs": 5000, "maxConcurrentPerSession": 2 }),
        one_account(),
        EnvSnapshot::default(),
    );
    let spawn_chat = |content: &'static str, h: &'static [(&'static str, &'static str)]| {
        let (gw, key) = (Arc::clone(&gw), key.clone());
        tokio::spawn(async move { chat(&gw, &key, content, h).await })
    };

    let hold_a = spawn_chat("HOLD", &PARENT);
    let hold_b = spawn_chat("HOLD", &CHILD_1);
    wait_arrivals(&arrived, 2).await;

    // The third subagent queues behind its own session instead of taking the last slot.
    let queued = spawn_chat("HOLD", &CHILD_2);
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert!(!queued.is_finished(), "capped subagent must wait");
    assert_eq!(
        arrived.available_permits(),
        0,
        "capped subagent must not reach upstream"
    );

    // A different session passes the queued subagent and uses the free slot.
    let (st, _, body) = chat(&gw, &key, "FAST", &OTHER).await;
    assert_eq!(st, StatusCode::OK, "{body}");

    // Releasing one of the session's turns admits the queued subagent.
    release.add_permits(1);
    wait_arrivals(&arrived, 1).await;
    release.add_permits(2);
    for t in [hold_a, hold_b, queued] {
        let (st, _, body) = t.await.unwrap();
        assert_eq!(st, StatusCode::OK, "{body}");
    }
}

#[tokio::test]
async fn mcp_and_media_routes_enforce_the_session_group_cap() {
    let (arrived, release) = (Arc::new(Semaphore::new(0)), Arc::new(Semaphore::new(0)));
    let addr = spawn_hold_mock(Arc::clone(&arrived), Arc::clone(&release)).await;
    let tmp = TempDir::new("session-cap-mcp-media");
    let (gw, key) = make_gw(
        tmp.path(),
        addr,
        PoolPolicy::default(),
        &json!({ "maxConcurrent": 3, "queueWaitMs": 0, "maxConcurrentPerSession": 1 }),
        one_account(),
        EnvSnapshot::default(),
    );
    let held = {
        let (gw, key) = (Arc::clone(&gw), key.clone());
        tokio::spawn(async move { chat(&gw, &key, "HOLD", &PARENT).await })
    };
    wait_arrivals(&arrived, 1).await;

    let mcp = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/mcp")
                .header("Host", HOST)
                .header("Authorization", format!("Bearer {key}"))
                .header("Content-Type", "application/json")
                .header("Accept", "application/json")
                .header("MCP-Protocol-Version", "2025-11-25")
                .header("x-opencode-session-id", "ses_parent")
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0", "id": 41, "method": "tools/call",
                        "params": { "name": "ask_gemini", "arguments": { "prompt": "FAST", "model": "gemini-neon" } }
                    })
                    .to_string(),
                ))
                .unwrap(),
            LO,
        )
        .await;
    assert_eq!(mcp.status(), StatusCode::OK);
    let mcp_text = String::from_utf8(
        axum::body::to_bytes(mcp.into_body(), 65_536)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    assert!(mcp_text.contains("SESSION_CONCURRENCY_LIMIT"), "{mcp_text}");

    let task = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/mcp")
                .header("Host", HOST)
                .header("Authorization", format!("Bearer {key}"))
                .header("Content-Type", "application/json")
                .header("Accept", "application/json")
                .header("MCP-Protocol-Version", "2025-11-25")
                .header("x-opencode-session-id", "ses_parent")
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0", "id": 42, "method": "tools/call",
                        "params": {
                            "name": "gemini_task_start",
                            "arguments": { "prompt": "FAST", "model": "gemini-neon", "wait_seconds": 1 }
                        }
                    })
                    .to_string(),
                ))
                .unwrap(),
            LO,
        )
        .await;
    assert_eq!(task.status(), StatusCode::OK);
    let task_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(task.into_body(), 65_536)
            .await
            .unwrap(),
    )
    .unwrap();
    let record = &task_json["result"]["structuredContent"];
    assert_eq!(record["status"], json!("failed"), "{task_json}");
    assert_eq!(
        record["errorCode"],
        json!("SESSION_CONCURRENCY_LIMIT"),
        "{task_json}"
    );

    let media = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/images/generations")
                .header("Host", HOST)
                .header("Authorization", format!("Bearer {key}"))
                .header("Content-Type", "application/json")
                .header("x-opencode-session-id", "ses_parent")
                .body(Body::from(
                    json!({ "model": "nano-banana", "prompt": "a red square" }).to_string(),
                ))
                .unwrap(),
            LO,
        )
        .await;
    assert_eq!(media.status(), StatusCode::TOO_MANY_REQUESTS);
    let media_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(media.into_body(), 65_536)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        media_json["error"]["code"], "SESSION_CONCURRENCY_LIMIT",
        "{media_json}"
    );

    release.add_permits(1);
    assert_eq!(held.await.unwrap().0, StatusCode::OK);
    assert_eq!(arrived.available_permits(), 0);
}

#[tokio::test]
async fn session_cap_is_off_by_default() {
    let (arrived, release) = (Arc::new(Semaphore::new(0)), Arc::new(Semaphore::new(0)));
    let addr = spawn_hold_mock(Arc::clone(&arrived), Arc::clone(&release)).await;
    let tmp = TempDir::new("session-cap-off");
    let (gw, key) = make_gw(
        tmp.path(),
        addr,
        PoolPolicy::default(),
        &json!({ "maxConcurrent": 3, "queueWaitMs": 0 }),
        one_account(),
        EnvSnapshot::default(),
    );
    let held: Vec<_> = (0..2)
        .map(|_| {
            let (gw, key) = (Arc::clone(&gw), key.clone());
            tokio::spawn(async move { chat(&gw, &key, "HOLD", &PARENT).await })
        })
        .collect();
    wait_arrivals(&arrived, 2).await;
    let (st, _, body) = chat(&gw, &key, "FAST", &CHILD_2).await;
    assert_eq!(st, StatusCode::OK, "{body}");
    release.add_permits(2);
    for t in held {
        assert_eq!(t.await.unwrap().0, StatusCode::OK);
    }
}

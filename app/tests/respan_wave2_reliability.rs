#![cfg(test)]

//! Wave 2 reliability regression tests: `FaultKind`, `FailedAttemptRetention`, `Retry-After`,
//! fair `AdmissionQueue`, ephemeral soft-cooling, and decoupled connect timeouts.

#[path = "support/mod.rs"]
mod support;

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::http::{HeaderMap, HeaderValue, Request, Response, StatusCode};
use bytes::Bytes;
use gemini_gateway::gateway::admission::AdmissionQueue;
use gemini_gateway::gateway::environment::EnvSnapshot;
use gemini_gateway::gateway::error::{FaultKind, GatewayFault, parse_retry_after_secs};
use gemini_gateway::gateway::pool::PoolPolicy;
use gemini_gateway::wire::h2_dial::{connect_deadline_after, timeout_connect_step};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::{Mutex, Notify};

use support::{TempDir, done_frame, make_gw, text_frame};

const HOST: &str = "127.0.0.1:47821";
const LO: Option<IpAddr> = Some(IpAddr::V4(Ipv4Addr::LOCALHOST));

fn two_accounts() -> Vec<Value> {
    vec![
        json!({
            "id": "acct_1", "enabled": true, "refreshToken": "rt1", "accessToken": "tok_1",
            "priority": 1,
            "subscription": { "source": "official", "status": "ok", "tier": "pro" }
        }),
        json!({
            "id": "acct_2", "enabled": true, "refreshToken": "rt2", "accessToken": "tok_2",
            "priority": 1,
            "subscription": { "source": "official", "status": "ok", "tier": "pro" }
        }),
    ]
}

async fn spawn_scripted_h2<F, Fut>(handler: F) -> SocketAddr
where
    F: Fn(String, String, Vec<u8>) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = MockReply> + Send + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handler = Arc::new(handler);
    tokio::spawn(async move {
        while let Ok((tcp, _)) = listener.accept().await {
            let h = Arc::clone(&handler);
            tokio::spawn(async move {
                let Ok(mut conn) = h2::server::handshake(tcp).await else {
                    return;
                };
                while let Some(Ok((req, mut respond))) = conn.accept().await {
                    let h = Arc::clone(&h);
                    tokio::spawn(async move {
                        let auth = req
                            .headers()
                            .get("authorization")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("")
                            .to_string();
                        let path = req.uri().path().to_string();
                        let mut body = req.into_body();
                        let mut raw = Vec::new();
                        while let Some(Ok(c)) = body.data().await {
                            let _ = body.flow_control().release_capacity(c.len());
                            raw.extend_from_slice(&c);
                        }
                        match h(auth, path, raw).await {
                            MockReply::Ok(text) => {
                                let resp = Response::builder()
                                    .status(200)
                                    .header("content-type", "application/grpc")
                                    .body(())
                                    .unwrap();
                                if let Ok(mut send) = respond.send_response(resp, false) {
                                    let mut payload = text_frame(&text, Some(3), None);
                                    payload.extend_from_slice(&done_frame());
                                    let _ = send.send_data(Bytes::from(payload), false);
                                    let mut tr = HeaderMap::new();
                                    tr.insert("grpc-status", HeaderValue::from_static("0"));
                                    let _ = send.send_trailers(tr);
                                }
                            }
                            MockReply::HttpStatus(code, retry_after) => {
                                let mut b = Response::builder().status(code);
                                if let Some(ra) = retry_after {
                                    b = b.header("retry-after", ra);
                                }
                                let _ = respond.send_response(b.body(()).unwrap(), true);
                            }
                            MockReply::GrpcStatus(code, msg) => {
                                let resp = Response::builder()
                                    .status(200)
                                    .header("content-type", "application/grpc")
                                    .header("grpc-status", code.to_string())
                                    .header("grpc-message", msg)
                                    .body(())
                                    .unwrap();
                                let _ = respond.send_response(resp, true);
                            }
                            MockReply::Reset => {
                                respond.send_reset(h2::Reason::INTERNAL_ERROR);
                            }
                            MockReply::OpenThenReset => {
                                let resp = Response::builder()
                                    .status(200)
                                    .header("content-type", "application/grpc")
                                    .body(())
                                    .unwrap();
                                if let Ok(mut send) = respond.send_response(resp, false) {
                                    send.send_reset(h2::Reason::INTERNAL_ERROR);
                                }
                            }
                        }
                    });
                }
            });
        }
    });
    addr
}

enum MockReply {
    Ok(String),
    HttpStatus(u16, Option<&'static str>),
    GrpcStatus(i32, &'static str),
    Reset,
    OpenThenReset,
}

async fn post_json(
    gw: &gemini_gateway::gateway::http::GatewayApp,
    uri: &str,
    headers: &[(&str, &str)],
    body: Value,
) -> (StatusCode, HeaderMap, Value) {
    let mut b = Request::builder()
        .method("POST")
        .uri(uri)
        .header("Host", HOST)
        .header("Content-Type", "application/json");
    for (k, v) in headers {
        b = b.header(*k, *v);
    }
    let resp = gw
        .handle_with_remote(b.body(Body::from(body.to_string())).unwrap(), LO)
        .await;
    let status = resp.status();
    let hdrs = resp.headers().clone();
    let bytes = axum::body::to_bytes(resp.into_body(), 1 << 20)
        .await
        .unwrap();
    let json = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, hdrs, json)
}

#[tokio::test]
async fn fault_kind_blocks_client_failover_and_retains_specific_quota_fault() {
    assert_eq!(
        GatewayFault::bad_request("INVALID_MEDIA_BYTES").kind(),
        FaultKind::Client
    );
    assert_eq!(
        GatewayFault::new("NATIVE_PRECONDITION_REQUIRED", 400).kind(),
        FaultKind::Client
    );
    assert_eq!(
        GatewayFault::new("NATIVE_QUOTA_EXHAUSTED", 429).kind(),
        FaultKind::Provider
    );
    assert_eq!(
        GatewayFault::new("MAX_CONCURRENT_REQUESTS", 429).kind(),
        FaultKind::Gateway
    );
    assert_eq!(
        GatewayFault::new("CLIENT_DISCONNECTED", 499).kind(),
        FaultKind::Abandoned
    );

    let hits = Arc::new(AtomicUsize::new(0));
    let hits_bg = Arc::clone(&hits);
    let addr = spawn_scripted_h2(move |auth, _, raw| {
        let hits = Arc::clone(&hits_bg);
        async move {
            hits.fetch_add(1, Ordering::SeqCst);
            let prompt = String::from_utf8_lossy(&raw);
            if prompt.contains("CLIENT_ERR") {
                return MockReply::GrpcStatus(9, "precondition failed");
            }
            if prompt.contains("QUOTA_THEN_RESET") {
                if auth.contains("tok_1") {
                    return MockReply::HttpStatus(429, Some("45"));
                }
                return MockReply::Reset;
            }
            MockReply::Ok("ok".into())
        }
    })
    .await;

    let tmp = TempDir::new("w2-rel-fault");
    let (gw, key) = make_gw(
        tmp.path(),
        addr,
        PoolPolicy {
            allow_failover: true,
            allow_quota_failover: true,
            ..Default::default()
        },
        &json!({ "timeoutMs": 5000 }),
        two_accounts(),
        EnvSnapshot::default(),
    );

    // 1. Client fault (gRPC INVALID_ARGUMENT -> 400 FaultKind::Client) must NOT fail over.
    let (st, hdrs, _) = post_json(
        &gw,
        "/v1/chat/completions",
        &[("Authorization", &format!("Bearer {key}"))],
        json!({ "model": "gemini-neon", "messages": [{ "role": "user", "content": "CLIENT_ERR" }] }),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);
    assert_eq!(hdrs.get("x-gemini-provider-attempts").unwrap(), "1");
    assert_eq!(hits.load(Ordering::SeqCst), 1);

    // 2. Account 1 quota 429 + Retry-After: 45, Account 2 reset -> retains NATIVE_QUOTA_EXHAUSTED (429)
    // and applies Retry-After cooldown to acct_1.
    let (st, hdrs, body) = post_json(
        &gw,
        "/v1/chat/completions",
        &[("Authorization", &format!("Bearer {key}"))],
        json!({ "model": "gemini-neon", "messages": [{ "role": "user", "content": "QUOTA_THEN_RESET" }] }),
    )
    .await;
    assert_eq!(st, StatusCode::TOO_MANY_REQUESTS, "{body}");
    assert_eq!(body["error"]["code"], "NATIVE_QUOTA_EXHAUSTED");
    assert_eq!(hdrs.get("x-gemini-failover-count").unwrap(), "1");
    // 1 attempt on acct_1 (429) + 1 attempt on acct_2 (reset) + 1 same-account open retry.
    assert_eq!(hdrs.get("x-gemini-provider-attempts").unwrap(), "3");

    let state_text = std::fs::read_to_string(tmp.path().join("state/state.json")).unwrap();
    let state: Value = serde_json::from_str(&state_text).unwrap();
    let a1_cd = state["accounts"][0]["cooldownUntil"].as_u64().unwrap_or(0);
    assert!(
        a1_cd > 0,
        "expected Retry-After cooldown persisted on acct_1"
    );
}

#[tokio::test]
async fn retry_after_parser_uniform_protocol_headers_and_shutdown_retry_after() {
    assert_eq!(parse_retry_after_secs("0"), Some(1));
    assert_eq!(parse_retry_after_secs("45"), Some(45));
    assert_eq!(parse_retry_after_secs("999"), Some(300));
    assert_eq!(parse_retry_after_secs("not-a-date"), None);
    // Past IMF-fixdate clamps to 1s.
    assert_eq!(
        parse_retry_after_secs("Wed, 21 Oct 2015 07:28:00 GMT"),
        Some(1)
    );

    let addr = spawn_scripted_h2(|auth, _, _| async move {
        if auth.contains("tok_1") {
            MockReply::HttpStatus(503, Some("10"))
        } else {
            MockReply::Ok("recovered".into())
        }
    })
    .await;
    let tmp = TempDir::new("w2-rel-hdrs");
    let (gw, key) = make_gw(
        tmp.path(),
        addr,
        PoolPolicy {
            allow_failover: true,
            ..Default::default()
        },
        &json!({ "timeoutMs": 5000 }),
        two_accounts(),
        EnvSnapshot::default(),
    );

    // Vertex unary success emits failover/attempt headers.
    let (st, hdrs, _) = post_json(
        &gw,
        "/v1beta/models/gemini-neon:generateContent",
        &[("x-goog-api-key", &key)],
        json!({ "contents": [{ "role": "user", "parts": [{ "text": "hi" }] }] }),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(hdrs.get("x-gemini-failover-count").unwrap(), "1");
    assert_eq!(hdrs.get("x-gemini-provider-attempts").unwrap(), "2");

    // Begin shutdown -> Anthropic & Vertex emit 503 + Retry-After: 2 + curated messages.
    gw.begin_shutdown();
    let (st_a, hdrs_a, body_a) = post_json(
        &gw,
        "/v1/messages",
        &[("x-api-key", &key), ("anthropic-version", "2023-06-01")],
        json!({ "model": "gemini-neon", "max_tokens": 32, "messages": [{ "role": "user", "content": "hi" }] }),
    )
    .await;
    assert_eq!(st_a, StatusCode::SERVICE_UNAVAILABLE, "{body_a}");
    assert_eq!(hdrs_a.get("retry-after").unwrap(), "2");
    assert!(body_a["error"]["message"].is_string());

    let (st_v, hdrs_v, body_v) = post_json(
        &gw,
        "/v1beta/models/gemini-neon:generateContent",
        &[("x-goog-api-key", &key)],
        json!({ "contents": [{ "role": "user", "parts": [{ "text": "hi" }] }] }),
    )
    .await;
    assert_eq!(st_v, StatusCode::SERVICE_UNAVAILABLE, "{body_v}");
    assert_eq!(hdrs_v.get("retry-after").unwrap(), "2");
    assert!(body_v["error"]["message"].is_string());
}

#[tokio::test]
async fn admission_queue_fair_round_robin_and_shutdown_wakeup() {
    let q = AdmissionQueue::new();
    let hold = q.acquire("seed", 1, 1000, 16).await.unwrap();

    let order = Arc::new(Mutex::new(Vec::<&'static str>::new()));
    let ready_alpha_first = Arc::new(Notify::new());
    let ready_alpha_second = Arc::new(Notify::new());
    let ready_bravo = Arc::new(Notify::new());

    let spawn_waiter = |owner: &'static str, label: &'static str, ready: Arc<Notify>| {
        let q = q.clone();
        let order = Arc::clone(&order);
        tokio::spawn(async move {
            ready.notify_one();
            let g = q.acquire(owner, 1, 5000, 16).await.unwrap();
            order.lock().await.push(label);
            drop(g);
        })
    };

    let task_alpha_first = spawn_waiter("key:a", "a1", Arc::clone(&ready_alpha_first));
    ready_alpha_first.notified().await;
    tokio::task::yield_now().await;

    let task_alpha_second = spawn_waiter("key:a", "a2", Arc::clone(&ready_alpha_second));
    ready_alpha_second.notified().await;
    tokio::task::yield_now().await;

    let task_bravo = spawn_waiter("key:b", "b1", Arc::clone(&ready_bravo));
    ready_bravo.notified().await;
    tokio::task::yield_now().await;

    // Queue full when max_pending == 3 returns 429 MAX_CONCURRENT_REQUESTS with Retry-After: 1.
    let busy = q.acquire("key:c", 1, 1000, 3).await.unwrap_err();
    assert_eq!(busy.code, "MAX_CONCURRENT_REQUESTS");
    assert_eq!(busy.retry_after_secs(), Some(1));

    // Release holder: round-robin serves a1, then b1 (not a2!), then a2.
    drop(hold);
    task_alpha_first.await.unwrap();
    task_alpha_second.await.unwrap();
    task_bravo.await.unwrap();
    assert_eq!(*order.lock().await, vec!["a1", "b1", "a2"]);

    // Shutdown wakes queued waiter immediately with SERVER_SHUTDOWN (Retry-After: 2).
    let hold2 = q.acquire("seed", 1, 1000, 16).await.unwrap();
    let q_bg = q.clone();
    let waiter = tokio::spawn(async move { q_bg.acquire("key:a", 1, 30_000, 16).await });
    tokio::task::yield_now().await;
    let started = Instant::now();
    q.mark_shutting_down();
    let err = waiter.await.unwrap().unwrap_err();
    assert_eq!(err.code, "SERVER_SHUTDOWN");
    assert_eq!(err.retry_after_secs(), Some(2));
    assert!(started.elapsed() < Duration::from_secs(2));
    drop(hold2);
}

#[tokio::test]
async fn ephemeral_soft_cooling_demotes_flapping_account_without_persisting_cooldown() {
    let seen = Arc::new(Mutex::new(Vec::<String>::new()));
    let seen_bg = Arc::clone(&seen);
    let addr = spawn_scripted_h2(move |auth, _, raw| {
        let seen = Arc::clone(&seen_bg);
        async move {
            let tok = if auth.contains("tok_1") {
                "acct_1"
            } else {
                "acct_2"
            };
            seen.lock().await.push(tok.to_string());
            let prompt = String::from_utf8_lossy(&raw);
            if prompt.contains("FAIL_A1") && tok == "acct_1" {
                MockReply::GrpcStatus(13, "internal transient")
            } else {
                MockReply::Ok(format!("from {tok}"))
            }
        }
    })
    .await;

    let tmp = TempDir::new("w2-rel-cool");
    let (gw, key) = make_gw(
        tmp.path(),
        addr,
        PoolPolicy {
            allow_failover: true,
            ..Default::default()
        },
        &json!({ "timeoutMs": 5000 }),
        two_accounts(),
        EnvSnapshot::default(),
    );

    // 3 consecutive failures on acct_1 -> soft-cooled in RAM only.
    for _ in 0..3 {
        let (st, _, _) = post_json(
            &gw,
            "/v1/chat/completions",
            &[("Authorization", &format!("Bearer {key}"))],
            json!({ "model": "gemini-neon", "messages": [{ "role": "user", "content": "FAIL_A1" }] }),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
    }

    // Next request goes straight to acct_2 without hitting acct_1 first.
    seen.lock().await.clear();
    let (st, hdrs, _) = post_json(
        &gw,
        "/v1/chat/completions",
        &[("Authorization", &format!("Bearer {key}"))],
        json!({ "model": "gemini-neon", "messages": [{ "role": "user", "content": "HEALTHY" }] }),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(hdrs.get("x-gemini-provider-attempts").unwrap(), "1");
    assert_eq!(*seen.lock().await, vec!["acct_2"]);

    // state.json must NOT persist cooldownUntil for acct_1 on soft-cooling.
    let state: Value = serde_json::from_str(
        &std::fs::read_to_string(tmp.path().join("state/state.json")).unwrap(),
    )
    .unwrap();
    assert!(
        state["accounts"][0]
            .get("cooldownUntil")
            .is_none_or(Value::is_null),
        "soft-cooling must remain ephemeral: {}",
        state["accounts"][0]
    );
}

#[tokio::test]
async fn decoupled_connect_timeout_maps_stalled_dial_to_502() {
    let turn_dl = Instant::now() + Duration::from_secs(10);
    let conn_dl = connect_deadline_after(Duration::from_millis(20));
    let err =
        timeout_connect_step::<_, (), std::io::Error>(turn_dl, conn_dl, std::future::pending())
            .await
            .unwrap_err();
    assert_eq!(err.code, "NATIVE_CONNECTION_FAILED");
    assert_eq!(err.http_status(), 502);
    assert_eq!(err.kind(), FaultKind::Provider);

    let short_turn = Instant::now() + Duration::from_millis(20);
    let long_conn = connect_deadline_after(Duration::from_secs(10));
    let err2 = timeout_connect_step::<_, (), std::io::Error>(
        short_turn,
        long_conn,
        std::future::pending(),
    )
    .await
    .unwrap_err();
    assert_eq!(err2.code, "NATIVE_TURN_TIMEOUT");
    assert_eq!(err2.http_status(), 504);
}

#[tokio::test]
async fn admission_queue_wakes_waiter_when_max_concurrent_increases() {
    let q = AdmissionQueue::new();
    let hold = q.acquire("seed", 1, 1000, 16).await.unwrap();
    let ready = Arc::new(Notify::new());
    let ready_bg = Arc::clone(&ready);
    let q_bg = q.clone();
    let waiter = tokio::spawn(async move {
        ready_bg.notify_one();
        q_bg.acquire("key:a", 1, 30_000, 16).await
    });
    ready.notified().await;
    tokio::task::yield_now().await;

    let started = Instant::now();
    let g_b = q.acquire("key:b", 3, 5000, 16).await.unwrap();
    let g_a = tokio::time::timeout(Duration::from_secs(2), waiter)
        .await
        .expect("waiter must wake when max_concurrent rises")
        .unwrap()
        .unwrap();
    assert!(started.elapsed() < Duration::from_secs(2));
    drop((g_a, g_b, hold));
}

#[tokio::test]
async fn quota_429_then_open_stream_reset_retains_quota_fault_and_account_id() {
    let addr = spawn_scripted_h2(|auth, _, _| async move {
        if auth.contains("tok_1") {
            MockReply::HttpStatus(429, Some("45"))
        } else {
            MockReply::OpenThenReset
        }
    })
    .await;
    let tmp = TempDir::new("w2-rel-t45");
    let (gw, key) = make_gw(
        tmp.path(),
        addr,
        PoolPolicy {
            allow_failover: true,
            allow_quota_failover: true,
            ..Default::default()
        },
        &json!({ "timeoutMs": 5000 }),
        two_accounts(),
        EnvSnapshot::default(),
    );

    // Unary: acct_1 429 -> acct_2 opens then resets -> retains NATIVE_QUOTA_EXHAUSTED + acct_1.
    let (st, hdrs, body) = post_json(
        &gw,
        "/v1/chat/completions",
        &[("Authorization", &format!("Bearer {key}"))],
        json!({ "model": "gemini-neon", "messages": [{ "role": "user", "content": "hi" }] }),
    )
    .await;
    assert_eq!(st, StatusCode::TOO_MANY_REQUESTS, "{body}");
    assert_eq!(body["error"]["code"], "NATIVE_QUOTA_EXHAUSTED");
    let req_id = hdrs.get("x-request-id").unwrap().to_str().unwrap();
    let sess_resp = gw
        .handle_with_remote(
            Request::builder()
                .method("GET")
                .uri("/admin/api/session")
                .header("Host", HOST)
                .body(Body::empty())
                .unwrap(),
            LO,
        )
        .await;
    assert_eq!(sess_resp.status(), StatusCode::OK);
    let cookie = sess_resp
        .headers()
        .get("set-cookie")
        .unwrap()
        .to_str()
        .unwrap()
        .split(';')
        .next()
        .unwrap()
        .to_string();
    let rec_resp = gw
        .handle_with_remote(
            Request::builder()
                .method("GET")
                .uri(format!("/admin/api/requests/{req_id}"))
                .header("Host", HOST)
                .header("Cookie", &cookie)
                .body(Body::empty())
                .unwrap(),
            LO,
        )
        .await;
    assert_eq!(rec_resp.status(), StatusCode::OK);
    let rec: Value = serde_json::from_slice(
        &axum::body::to_bytes(rec_resp.into_body(), 1 << 20)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(rec["request"]["accountId"], "acct_1", "{rec}");
    assert_eq!(
        rec["request"]["errorCode"], "NATIVE_QUOTA_EXHAUSTED",
        "{rec}"
    );
}

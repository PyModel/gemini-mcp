#![cfg(test)]

//! Admission and flow-control regressions against a loopback HTTP/2 mock upstream:
//! - A-013: Bounded `queueWaitMs`/`queueMaxPending` admission, expiry, and single-account downgrade backoff
//! - A-018: Stalled SSE consumer write-timeout termination and concurrency slot recovery
//! - A-027: `gemini_quota` `additionalProperties: false` enforcement

mod support;

use std::fmt::Write as _;
use std::net::{IpAddr, Ipv4Addr};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::http::{HeaderMap, HeaderValue, Request, Response, StatusCode};
use bytes::Bytes;
use gemini_gateway::gateway::environment::EnvSnapshot;
use gemini_gateway::gateway::pool::PoolPolicy;
use serde_json::{Value, json};
use support::{TempDir, done_frame, make_gw, text_frame};
use tokio::net::TcpListener;
use tokio::sync::Notify;

#[tokio::test]
async fn a013_queue_admission_downgrade_backoff_a018_stalled_sse_and_a027_gemini_quota() {
    let dg_attempts = Arc::new(AtomicUsize::new(0));
    let dg_srv = Arc::clone(&dg_attempts);
    // "HOLD" signals `hold_arrived`, then keeps its slot until the test calls `hold_release`.
    let hold_arrived = Arc::new(Notify::new());
    let hold_release = Arc::new(Notify::new());
    let (srv_arrived, srv_release) = (Arc::clone(&hold_arrived), Arc::clone(&hold_release));
    let h2_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let h2_addr = h2_listener.local_addr().unwrap();
    let h2_task = tokio::spawn(async move {
        while let Ok((tcp, _)) = h2_listener.accept().await {
            let dg_c = Arc::clone(&dg_srv);
            let (conn_arrived, conn_release) = (Arc::clone(&srv_arrived), Arc::clone(&srv_release));
            tokio::spawn(async move {
                let Ok(mut conn) = h2::server::handshake(tcp).await else {
                    return;
                };
                while let Some(Ok((req, mut respond))) = conn.accept().await {
                    let dg_r = Arc::clone(&dg_c);
                    let (arrived, release) = (Arc::clone(&conn_arrived), Arc::clone(&conn_release));
                    tokio::spawn(async move {
                        let mut body = req.into_body();
                        let mut raw = Vec::new();
                        while let Some(Ok(c)) = body.data().await {
                            let _ = body.flow_control().release_capacity(c.len());
                            raw.extend_from_slice(&c);
                        }
                        let prompt = String::from_utf8_lossy(&raw).into_owned();
                        let resp = Response::builder()
                            .status(200)
                            .header("content-type", "application/grpc")
                            .body(())
                            .unwrap();
                        let Ok(mut send) = respond.send_response(resp, false) else {
                            return;
                        };
                        if prompt.contains("HOLD") {
                            arrived.notify_one();
                            release.notified().await;
                            let mut p = text_frame("HELD", Some(3), None);
                            p.extend_from_slice(&done_frame());
                            let _ = send.send_data(Bytes::from(p), false);
                        } else if prompt.contains("DOWNGRADE_ONCE") {
                            let n = dg_r.fetch_add(1, Ordering::Relaxed);
                            let mut p = if n == 0 {
                                text_frame("Downgraded", Some(3), Some(8))
                            } else {
                                text_frame("Recovered after backoff", Some(3), None)
                            };
                            p.extend_from_slice(&done_frame());
                            let _ = send.send_data(Bytes::from(p), false);
                        } else if prompt.contains("FLOOD_40") {
                            // Stream 40 incremental chunks to overflow mpsc::channel(32) for A-018.
                            let mut acc = String::new();
                            for i in 0..40 {
                                let _ = write!(acc, "chunk{i:02} ");
                                let frame = text_frame(&acc, Some(3), None);
                                if send.send_data(Bytes::from(frame), false).is_err() {
                                    return;
                                }
                            }
                            let _ = send.send_data(Bytes::from(done_frame()), false);
                        } else {
                            let mut p = text_frame("FAST_OK", Some(3), None);
                            p.extend_from_slice(&done_frame());
                            let _ = send.send_data(Bytes::from(p), false);
                        }
                        let mut tr = HeaderMap::new();
                        tr.insert("grpc-status", HeaderValue::from_static("0"));
                        let _ = send.send_trailers(tr);
                    });
                }
            });
        }
    });

    let one_acct = vec![json!({
        "id": "acct_1", "enabled": true, "refreshToken": "rt1", "accessToken": "tok_1"
    })];
    let host = "127.0.0.1:47821";
    let lo = Some(IpAddr::V4(Ipv4Addr::LOCALHOST));

    // A-013 part 1: bounded queue wait (maxConcurrent=1, queueWaitMs=1500, queueMaxPending=1)
    let tmp_q = TempDir::new("a013-queue");
    let (gw_q, key_q) = make_gw(
        tmp_q.path(),
        h2_addr,
        PoolPolicy {
            allow_failover: false,
            ..Default::default()
        },
        &json!({ "maxConcurrent": 1, "queueWaitMs": 1500, "queueMaxPending": 1 }),
        one_acct.clone(),
        EnvSnapshot::default(),
    );
    let make_req = move |content: &str, k: &str| {
        Request::builder()
            .method("POST")
            .uri("/v1/chat/completions")
            .header("Host", host)
            .header("Authorization", format!("Bearer {k}"))
            .header("Content-Type", "application/json")
            .body(Body::from(
                json!({ "model": "gemini-neon", "messages": [{ "role": "user", "content": content }] })
                    .to_string(),
            ))
            .unwrap()
    };
    let g1 = Arc::clone(&gw_q);
    let k1 = key_q.clone();
    let t_hold =
        tokio::spawn(async move { g1.handle_with_remote(make_req("HOLD", &k1), lo).await });
    tokio::time::timeout(Duration::from_secs(10), hold_arrived.notified())
        .await
        .unwrap();
    let fast = || {
        let (g, k) = (Arc::clone(&gw_q), key_q.clone());
        tokio::spawn(async move { g.handle_with_remote(make_req("FAST", &k), lo).await })
    };
    let (mut t2, mut t3) = (fast(), fast());
    // queueMaxPending=1: one FAST waits in the queue, the other gets an immediate 429.
    let (refused, queued) = tokio::select! {
        r = &mut t2 => (r, t3),
        r = &mut t3 => (r, t2),
    };
    assert_eq!(refused.unwrap().status(), StatusCode::TOO_MANY_REQUESTS);
    hold_release.notify_one();
    assert_eq!(t_hold.await.unwrap().status(), StatusCode::OK);
    assert_eq!(queued.await.unwrap().status(), StatusCode::OK);

    // A-013 part 2: queue expiry (queueWaitMs=100 while HOLD keeps the slot -> 429)
    let tmp_exp = TempDir::new("a013-exp");
    let (gw_e, key_e) = make_gw(
        tmp_exp.path(),
        h2_addr,
        PoolPolicy {
            allow_failover: false,
            ..Default::default()
        },
        &json!({ "maxConcurrent": 1, "queueWaitMs": 100, "queueMaxPending": 2 }),
        one_acct.clone(),
        EnvSnapshot::default(),
    );
    let ge1 = Arc::clone(&gw_e);
    let ke1 = key_e.clone();
    let th2 = tokio::spawn(async move { ge1.handle_with_remote(make_req("HOLD", &ke1), lo).await });
    tokio::time::timeout(Duration::from_secs(10), hold_arrived.notified())
        .await
        .unwrap();
    let t_exp = Instant::now();
    let re2 = gw_e.handle_with_remote(make_req("FAST", &key_e), lo).await;
    assert_eq!(re2.status(), StatusCode::TOO_MANY_REQUESTS);
    assert!(t_exp.elapsed() < Duration::from_millis(260));
    hold_release.notify_one();
    assert_eq!(th2.await.unwrap().status(), StatusCode::OK);

    // A-013 part 3: single-account downgrade backoff retries (downgradeBackoffRetries=1 -> waits 4s -> succeeds)
    let tmp_dg = TempDir::new("a013-dg");
    let (gw_dg, key_dg) = make_gw(
        tmp_dg.path(),
        h2_addr,
        PoolPolicy {
            allow_failover: false,
            ..Default::default()
        },
        &json!({ "downgradeBackoffRetries": 1, "timeoutMs": 15000 }),
        one_acct.clone(),
        EnvSnapshot::default(),
    );
    let r_dg = gw_dg
        .handle_with_remote(make_req("DOWNGRADE_ONCE", &key_dg), lo)
        .await;
    assert_eq!(r_dg.status(), StatusCode::OK);
    assert_eq!(dg_attempts.load(Ordering::Relaxed), 2);

    // A-018: stalled SSE consumer hits bounded write deadline (120ms) and releases slot for next request
    let tmp_sse = TempDir::new("a018-sse");
    let (gw_s, key_s) = make_gw(
        tmp_sse.path(),
        h2_addr,
        PoolPolicy {
            allow_failover: false,
            ..Default::default()
        },
        &json!({ "maxConcurrent": 1, "queueWaitMs": 0 }),
        one_acct,
        EnvSnapshot::from_pairs([("GATEWAY_SSE_SEND_TIMEOUT_MS", "120")]),
    );
    let stalled_resp = gw_s
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/chat/completions")
                .header("Host", host)
                .header("Authorization", format!("Bearer {key_s}"))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "model": "gemini-neon",
                        "stream": true,
                        "messages": [{ "role": "user", "content": "FLOOD_40" }]
                    })
                    .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(stalled_resp.status(), StatusCode::OK);
    // Deliberately keep `stalled_resp` alive WITHOUT reading its body, wait past 120ms write timeout.
    tokio::time::sleep(Duration::from_millis(350)).await;
    let recovered = gw_s.handle_with_remote(make_req("FAST", &key_s), lo).await;
    assert_eq!(
        recovered.status(),
        StatusCode::OK,
        "stalled SSE producer must terminate and release concurrency slot"
    );
    drop(stalled_resp);

    // A-027: gemini_quota enforces additionalProperties: false (`-32602` on unexpected args)
    let bad_q = gw_s
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/mcp")
                .header("Host", host)
                .header("Authorization", format!("Bearer {key_s}"))
                .header("Content-Type", "application/json")
                .header("Accept", "application/json")
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": 77,
                        "method": "tools/call",
                        "params": { "name": "gemini_quota", "arguments": { "extra": 1 } }
                    })
                    .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    let bq_j: Value = serde_json::from_slice(
        &axum::body::to_bytes(bad_q.into_body(), 16384)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(bq_j["error"]["code"], json!(-32602));

    h2_task.abort();
}

#[tokio::test]
async fn sse_emits_keepalives_while_holding_tool_call_and_aborts_immediately_on_client_disconnect()
{
    let stall_entered = Arc::new(Notify::new());
    let stall_srv = Arc::clone(&stall_entered);
    let h2_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let h2_addr = h2_listener.local_addr().unwrap();
    let h2_task = tokio::spawn(async move {
        while let Ok((tcp, _)) = h2_listener.accept().await {
            let stall_c = Arc::clone(&stall_srv);
            tokio::spawn(async move {
                let Ok(mut conn) = h2::server::handshake(tcp).await else {
                    return;
                };
                while let Some(Ok((req, mut respond))) = conn.accept().await {
                    let stall_r = Arc::clone(&stall_c);
                    tokio::spawn(async move {
                        let mut body = req.into_body();
                        let mut raw = Vec::new();
                        while let Some(Ok(c)) = body.data().await {
                            let _ = body.flow_control().release_capacity(c.len());
                            raw.extend_from_slice(&c);
                        }
                        let prompt = String::from_utf8_lossy(&raw).into_owned();
                        let resp = Response::builder()
                            .status(200)
                            .header("content-type", "application/grpc")
                            .body(())
                            .unwrap();
                        let Ok(mut send) = respond.send_response(resp, false) else {
                            return;
                        };
                        if prompt.contains("SLOW_HELD_TOOL") {
                            // Extract the per-turn nonce tag from the prompt so the mock emits a valid held tool call.
                            let nonce = prompt
                                .split("<gmc_call_")
                                .nth(1)
                                .and_then(|s| s.split('>').next())
                                .unwrap_or("00000000")
                                .to_string();
                            let pieces = [
                                format!("<gmc_call_{nonce}>{{\"name\":\"read\","),
                                "\"arguments\":{\"path\":\"a".to_string(),
                                "/b/c/d.rs\"}}".to_string(),
                                format!("</gmc_call_{nonce}>"),
                            ];
                            let mut acc = String::new();
                            for (idx, piece) in pieces.into_iter().enumerate() {
                                acc.push_str(&piece);
                                if send
                                    .send_data(Bytes::from(text_frame(&acc, Some(3), None)), false)
                                    .is_err()
                                {
                                    return;
                                }
                                // Include one quiet 210ms gap after partial text so keepalives must fire while waiting.
                                let pause = if idx == 0 { 210 } else { 35 };
                                tokio::time::sleep(Duration::from_millis(pause)).await;
                            }
                            let _ = send.send_data(Bytes::from(done_frame()), false);
                        } else if prompt.contains("STALL_UNTIL_DROP") {
                            stall_r.notify_one();
                            tokio::time::sleep(Duration::from_secs(10)).await;
                            return;
                        } else {
                            let mut p = text_frame("FAST_OK", Some(3), None);
                            p.extend_from_slice(&done_frame());
                            let _ = send.send_data(Bytes::from(p), false);
                        }
                        let mut tr = HeaderMap::new();
                        tr.insert("grpc-status", HeaderValue::from_static("0"));
                        let _ = send.send_trailers(tr);
                    });
                }
            });
        }
    });

    let one_acct = vec![json!({
        "id": "acct_1", "enabled": true, "refreshToken": "rt1", "accessToken": "tok_1"
    })];
    let host = "127.0.0.1:47821";
    let lo = Some(IpAddr::V4(Ipv4Addr::LOCALHOST));

    // 1. Held tool-call streaming emits keepalives on GATEWAY_SSE_KEEPALIVE_MS while DATA chunks arrive.
    let tmp_ka = TempDir::new("sse-held-ka");
    let (gw_ka, key_ka) = make_gw(
        tmp_ka.path(),
        h2_addr,
        PoolPolicy {
            allow_failover: false,
            ..Default::default()
        },
        &json!({ "maxConcurrent": 2, "timeoutMs": 10000 }),
        one_acct.clone(),
        EnvSnapshot::from_pairs([("GATEWAY_SSE_KEEPALIVE_MS", "60")]),
    );
    let resp_ka = gw_ka
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/chat/completions")
                .header("Host", host)
                .header("Authorization", format!("Bearer {key_ka}"))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "model": "gemini-neon",
                        "stream": true,
                        "tools": [{
                            "type": "function",
                            "function": {
                                "name": "read",
                                "parameters": {
                                    "type": "object",
                                    "properties": { "path": { "type": "string" } },
                                    "required": ["path"]
                                }
                            }
                        }],
                        "messages": [{ "role": "user", "content": "SLOW_HELD_TOOL" }]
                    })
                    .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(resp_ka.status(), StatusCode::OK);
    let body_ka = String::from_utf8(
        axum::body::to_bytes(resp_ka.into_body(), 256 * 1024)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    assert!(
        body_ka.contains(": keepalive\n\n"),
        "expected SSE keepalive while holding tool call chunks, got: {body_ka}"
    );
    assert!(
        body_ka.contains("\"name\":\"read\"") && body_ka.contains("data: [DONE]"),
        "expected extracted tool call and DONE, got: {body_ka}"
    );

    // 2. Dropping the SSE client aborts a stalled upstream stream immediately (well before keepalive/timeout).
    let tmp_drop = TempDir::new("sse-drop-abort");
    let (gw_drop, key_drop) = make_gw(
        tmp_drop.path(),
        h2_addr,
        PoolPolicy {
            allow_failover: false,
            ..Default::default()
        },
        &json!({ "maxConcurrent": 1, "queueWaitMs": 0, "timeoutMs": 10000 }),
        one_acct,
        EnvSnapshot::from_pairs([("GATEWAY_SSE_KEEPALIVE_MS", "5000")]),
    );
    let resp_drop = gw_drop
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/chat/completions")
                .header("Host", host)
                .header("Authorization", format!("Bearer {key_drop}"))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "model": "gemini-neon",
                        "stream": true,
                        "messages": [{ "role": "user", "content": "STALL_UNTIL_DROP" }]
                    })
                    .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(resp_drop.status(), StatusCode::OK);
    tokio::time::timeout(Duration::from_secs(5), stall_entered.notified())
        .await
        .unwrap();
    let dropped_at = Instant::now();
    drop(resp_drop);
    let mut recovered = false;
    while dropped_at.elapsed() < Duration::from_millis(800) {
        let probe = gw_drop
            .handle_with_remote(
                Request::builder()
                    .method("POST")
                    .uri("/v1/chat/completions")
                    .header("Host", host)
                    .header("Authorization", format!("Bearer {key_drop}"))
                    .header("Content-Type", "application/json")
                    .body(Body::from(
                        json!({
                            "model": "gemini-neon",
                            "messages": [{ "role": "user", "content": "FAST" }]
                        })
                        .to_string(),
                    ))
                    .unwrap(),
                lo,
            )
            .await;
        if probe.status() == StatusCode::OK {
            recovered = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        recovered,
        "client disconnect must abort stalled upstream and free concurrency slot within 800ms"
    );

    h2_task.abort();
}

#[tokio::test]
async fn model_telemetry_tracks_live_in_flight_output_bytes_and_retries() {
    let hold_arrived = Arc::new(Notify::new());
    let hold_release = Arc::new(Notify::new());
    let (srv_arrived, srv_release) = (Arc::clone(&hold_arrived), Arc::clone(&hold_release));
    let dg_attempts = Arc::new(AtomicUsize::new(0));
    let dg_srv = Arc::clone(&dg_attempts);

    let h2_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let h2_addr = h2_listener.local_addr().unwrap();
    let h2_task = tokio::spawn(async move {
        while let Ok((tcp, _)) = h2_listener.accept().await {
            let (ca, cr) = (Arc::clone(&srv_arrived), Arc::clone(&srv_release));
            let dg_c = Arc::clone(&dg_srv);
            tokio::spawn(async move {
                let Ok(mut conn) = h2::server::handshake(tcp).await else {
                    return;
                };
                while let Some(Ok((req, mut respond))) = conn.accept().await {
                    let (arrived, release) = (Arc::clone(&ca), Arc::clone(&cr));
                    let dg_r = Arc::clone(&dg_c);
                    tokio::spawn(async move {
                        let mut body = req.into_body();
                        let mut raw = Vec::new();
                        while let Some(Ok(c)) = body.data().await {
                            let _ = body.flow_control().release_capacity(c.len());
                            raw.extend_from_slice(&c);
                        }
                        let prompt = String::from_utf8_lossy(&raw).into_owned();
                        let resp = Response::builder()
                            .status(200)
                            .header("content-type", "application/grpc")
                            .body(())
                            .unwrap();
                        let Ok(mut send) = respond.send_response(resp, false) else {
                            return;
                        };
                        if prompt.contains("HOLD_TELEM") {
                            arrived.notify_one();
                            release.notified().await;
                            let mut p = text_frame("Hello real output bytes!", Some(3), None);
                            p.extend_from_slice(&done_frame());
                            let _ = send.send_data(Bytes::from(p), false);
                        } else {
                            let n = dg_r.fetch_add(1, Ordering::Relaxed);
                            let mut p = if n == 0 {
                                text_frame("Downgraded", Some(3), Some(8))
                            } else {
                                text_frame("Retry succeeded cleanly", Some(3), None)
                            };
                            p.extend_from_slice(&done_frame());
                            let _ = send.send_data(Bytes::from(p), false);
                        }
                        let mut tr = HeaderMap::new();
                        tr.insert("grpc-status", HeaderValue::from_static("0"));
                        let _ = send.send_trailers(tr);
                    });
                }
            });
        }
    });

    let tmp = TempDir::new("model-telem");
    let (gw, api_key) = make_gw(
        tmp.path(),
        h2_addr,
        PoolPolicy {
            allow_failover: false,
            ..Default::default()
        },
        &json!({ "downgradeBackoffRetries": 1, "timeoutMs": 15000 }),
        vec![json!({
            "id": "acct_t", "enabled": true, "refreshToken": "rt_t", "accessToken": "tok_t"
        })],
        EnvSnapshot::default(),
    );
    let host = "127.0.0.1:47821";
    let lo = Some(IpAddr::V4(Ipv4Addr::LOCALHOST));

    // Obtain passwordless loopback admin cookie.
    let sess = gw
        .handle_with_remote(
            Request::builder()
                .method("GET")
                .uri("/admin/api/session")
                .header("Host", host)
                .body(Body::empty())
                .unwrap(),
            lo,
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

    let read_overview = |gw_ref: Arc<gemini_gateway::gateway::http::GatewayApp>, ck: String| async move {
        let resp = gw_ref
            .handle_with_remote(
                Request::builder()
                    .method("GET")
                    .uri("/admin/api/overview")
                    .header("Host", host)
                    .header("Cookie", ck)
                    .body(Body::empty())
                    .unwrap(),
                lo,
            )
            .await;
        assert_eq!(resp.status(), StatusCode::OK);
        serde_json::from_slice::<Value>(
            &axum::body::to_bytes(resp.into_body(), 128 * 1024)
                .await
                .unwrap(),
        )
        .unwrap()
    };

    let gw_req = Arc::clone(&gw);
    let key_req = api_key.clone();
    let in_flight_task = tokio::spawn(async move {
        gw_req
            .handle_with_remote(
                Request::builder()
                    .method("POST")
                    .uri("/v1/chat/completions")
                    .header("Host", host)
                    .header("Authorization", format!("Bearer {key_req}"))
                    .header("Content-Type", "application/json")
                    .body(Body::from(
                        json!({
                            "model": "gemini-neon",
                            "messages": [{ "role": "user", "content": "HOLD_TELEM" }]
                        })
                        .to_string(),
                    ))
                    .unwrap(),
                lo,
            )
            .await
    });
    tokio::time::timeout(Duration::from_secs(5), hold_arrived.notified())
        .await
        .unwrap();

    // While in flight, modelTelemetry.byModel["gemini-neon"].inFlight MUST be 1!
    let during = read_overview(Arc::clone(&gw), cookie.clone()).await;
    assert_eq!(
        during["modelTelemetry"]["byModel"]["gemini-neon"]["inFlight"],
        json!(1),
        "expected live inFlight=1 during active request"
    );

    hold_release.notify_one();
    assert_eq!(in_flight_task.await.unwrap().status(), StatusCode::OK);

    // After completion, inFlight returns to 0 and outputBytes reflects actual response bytes (>0).
    let after = read_overview(Arc::clone(&gw), cookie.clone()).await;
    let neon = &after["modelTelemetry"]["byModel"]["gemini-neon"];
    assert_eq!(neon["inFlight"], json!(0));
    assert_eq!(
        neon["outputBytes"],
        json!("Hello real output bytes!".len()),
        "expected exact outputBytes on modelTelemetry"
    );
    assert_eq!(
        after["accounts"][0]["modelTelemetry"]["gemini-neon"]["outputBytes"],
        json!("Hello real output bytes!".len()),
        "expected exact outputBytes on per-account modelTelemetry"
    );

    // Retried turn (downgrade backoff -> 2 attempts) increments retries counter.
    let retry_resp = gw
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
                        "messages": [{ "role": "user", "content": "RETRY_TELEM" }]
                    })
                    .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(retry_resp.status(), StatusCode::OK);
    let after_retry = read_overview(Arc::clone(&gw), cookie).await;
    assert_eq!(
        after_retry["modelTelemetry"]["byModel"]["gemini-neon"]["retries"],
        json!(1)
    );
    assert_eq!(
        after_retry["accounts"][0]["modelTelemetry"]["gemini-neon"]["retries"],
        json!(1)
    );

    h2_task.abort();
}

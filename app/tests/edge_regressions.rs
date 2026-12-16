#![cfg(test)]

//! Targeted integration tests closing remaining edge proofs:
//! - A-005: HTTP-level `tool_choice` (`none`, `required`, forced name, `parallel_tool_calls: false`)
//! - A-006: Two-turn `/v1/responses` flat tools + `function_call` / `function_call_output` `call_id` link
//! - A-011: Multi-account failover matrix (quota-only, empty-only, automatic recovery, failed failover chains)
//! - A-012: Single request deadline shared across failover attempts
//! - A-031: Failed `/v1/images/generations` error telemetry + 50% success rate + recorded failovers

mod support;

use std::net::{IpAddr, Ipv4Addr};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::http::{HeaderMap, HeaderValue, Request, Response, StatusCode};
use bytes::Bytes;
use gemini_gateway::gateway::environment::EnvSnapshot;
use gemini_gateway::gateway::http::GatewayApp;
use gemini_gateway::gateway::pool::PoolPolicy;
use serde_json::{Value, json};
use support::{TempDir, done_frame, make_gw, text_frame};
use tokio::net::TcpListener;

async fn post_chat(gw: &GatewayApp, key: &str, body: Value) -> axum::response::Response {
    gw.handle_with_remote(
        Request::builder()
            .method("POST")
            .uri("/v1/chat/completions")
            .header("Host", "127.0.0.1:47821")
            .header("Authorization", format!("Bearer {key}"))
            .header("Content-Type", "application/json")
            .body(Body::from(body.to_string()))
            .unwrap(),
        Some(IpAddr::V4(Ipv4Addr::LOCALHOST)),
    )
    .await
}

async fn boot_admin_cookie(gw: &GatewayApp) -> String {
    let resp = gw
        .handle_with_remote(
            Request::builder()
                .method("GET")
                .uri("/admin/api/session")
                .header("Host", "127.0.0.1:47821")
                .body(Body::empty())
                .unwrap(),
            Some(IpAddr::V4(Ipv4Addr::LOCALHOST)),
        )
        .await;
    resp.headers()
        .get("set-cookie")
        .unwrap()
        .to_str()
        .unwrap()
        .split(';')
        .next()
        .unwrap()
        .to_string()
}

fn wrap_nonce(prompt: &str, payload: &str) -> String {
    match prompt
        .split_once("<gmc_call_")
        .and_then(|(_, rest)| rest.split_once('>'))
        .map(|(nonce, _)| nonce)
    {
        Some(n) => format!("<gmc_call_{n}>{payload}</gmc_call_{n}>\n"),
        None => format!("```tool_call\n{payload}\n```\n"),
    }
}

#[tokio::test]
async fn a005_http_tool_choice_and_a006_two_turn_responses_tool_workflow() {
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
                        let mut body = req.into_body();
                        let mut raw = Vec::new();
                        while let Some(Ok(c)) = body.data().await {
                            let _ = body.flow_control().release_capacity(c.len());
                            raw.extend_from_slice(&c);
                        }
                        let prompt = String::from_utf8_lossy(&raw).into_owned();
                        let reply = if prompt.contains("EMIT_TWO_CALLS") {
                            format!(
                                "{}{}",
                                wrap_nonce(&prompt, r#"{"name":"tool_a","arguments":{}}"#),
                                wrap_nonce(&prompt, r#"{"name":"tool_b","arguments":{}}"#)
                            )
                        } else if prompt.contains("EMIT_CALL_A") {
                            wrap_nonce(&prompt, r#"{"name":"tool_a","arguments":{}}"#)
                        } else if prompt.contains("EMIT_PLAIN") {
                            "No tool called.".to_string()
                        } else if prompt.contains("[Caller tool result]")
                            && prompt.contains("call_linked_99")
                            && prompt.contains("WORKSPACE_OK_42")
                        {
                            "Verified Cargo.toml output WORKSPACE_OK_42.".to_string()
                        } else if prompt.contains("TWO_TURN_START") {
                            wrap_nonce(
                                &prompt,
                                r#"{"name":"read_file","arguments":{"path":"Cargo.toml"}}"#,
                            )
                        } else {
                            "Unexpected".to_string()
                        };
                        let resp = Response::builder()
                            .status(200)
                            .header("content-type", "application/grpc")
                            .body(())
                            .unwrap();
                        let Ok(mut send) = respond.send_response(resp, false) else {
                            return;
                        };
                        let mut payload = text_frame(&reply, Some(3), None);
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

    let tmp = TempDir::new("a005-a006");
    let (gw, key) = make_gw(
        tmp.path(),
        h2_addr,
        PoolPolicy {
            allow_failover: false,
            ..Default::default()
        },
        &json!({}),
        vec![json!({
            "id": "acct_1", "enabled": true, "refreshToken": "rt", "accessToken": "tok_1"
        })],
        EnvSnapshot::default(),
    );
    let host = "127.0.0.1:47821";
    let lo = Some(IpAddr::V4(Ipv4Addr::LOCALHOST));
    let chat_tools = json!([
        { "type": "function", "function": { "name": "tool_a", "parameters": { "type": "object", "properties": {}, "additionalProperties": false } } },
        { "type": "function", "function": { "name": "tool_b", "parameters": { "type": "object", "properties": {}, "additionalProperties": false } } }
    ]);

    // A-005 HTTP checks: none, required, forced name, and parallel_tool_calls=false
    for (label, body) in [
        (
            "none",
            json!({ "model": "gemini-neon", "tools": chat_tools, "tool_choice": "none", "messages": [{ "role": "user", "content": "EMIT_CALL_A" }] }),
        ),
        (
            "required",
            json!({ "model": "gemini-neon", "tools": chat_tools, "tool_choice": "required", "messages": [{ "role": "user", "content": "EMIT_PLAIN" }] }),
        ),
        (
            "forced",
            json!({ "model": "gemini-neon", "tools": chat_tools, "tool_choice": { "type": "function", "function": { "name": "tool_b" } }, "messages": [{ "role": "user", "content": "EMIT_CALL_A" }] }),
        ),
        (
            "single_call",
            json!({ "model": "gemini-neon", "tools": chat_tools, "parallel_tool_calls": false, "messages": [{ "role": "user", "content": "EMIT_TWO_CALLS" }] }),
        ),
    ] {
        let resp = gw
            .handle_with_remote(
                Request::builder()
                    .method("POST")
                    .uri("/v1/chat/completions")
                    .header("Host", host)
                    .header("Authorization", format!("Bearer {key}"))
                    .header("Content-Type", "application/json")
                    .body(Body::from(body.to_string()))
                    .unwrap(),
                lo,
            )
            .await;
        assert_eq!(resp.status(), StatusCode::BAD_GATEWAY, "case {label}");
        let j: Value =
            serde_json::from_slice(&axum::body::to_bytes(resp.into_body(), 16384).await.unwrap())
                .unwrap();
        assert_eq!(
            j["error"]["code"],
            json!("TOOL_CHOICE_VIOLATION"),
            "case {label}"
        );
    }

    // A-006: Two-turn /v1/responses tool call + function_call_output linked by call_id
    let flat_tools = json!([{
        "type": "function",
        "name": "read_file",
        "description": "Read a file",
        "parameters": { "type": "object", "properties": { "path": { "type": "string" } }, "required": ["path"], "additionalProperties": false }
    }]);
    let t1 = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/responses")
                .header("Host", host)
                .header("Authorization", format!("Bearer {key}"))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({ "model": "gemini-neon", "tools": flat_tools, "input": "TWO_TURN_START" })
                        .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(t1.status(), StatusCode::OK);
    let t1_json: Value =
        serde_json::from_slice(&axum::body::to_bytes(t1.into_body(), 32768).await.unwrap())
            .unwrap();
    let fc = &t1_json["output"][0];
    assert_eq!(fc["type"], json!("function_call"));
    assert_eq!(fc["name"], json!("read_file"));
    assert!(
        fc["call_id"]
            .as_str()
            .is_some_and(|s| s.starts_with("call_"))
    );

    let t2 = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/responses")
                .header("Host", host)
                .header("Authorization", format!("Bearer {key}"))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "model": "gemini-neon",
                        "tools": flat_tools,
                        "input": [
                            { "role": "user", "content": "TWO_TURN_START" },
                            { "type": "function_call", "call_id": "call_linked_99", "name": "read_file", "arguments": "{\"path\":\"Cargo.toml\"}" },
                            { "type": "function_call_output", "call_id": "call_linked_99", "output": "WORKSPACE_OK_42" }
                        ]
                    })
                    .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(t2.status(), StatusCode::OK);
    let t2_json: Value =
        serde_json::from_slice(&axum::body::to_bytes(t2.into_body(), 32768).await.unwrap())
            .unwrap();
    assert_eq!(
        t2_json["output"][0]["content"][0]["text"],
        json!("Verified Cargo.toml output WORKSPACE_OK_42.")
    );
    h2_task.abort();
}

#[tokio::test]
async fn a011_a012_a031_failover_matrix_single_deadline_and_image_telemetry() {
    let malform_calls = Arc::new(AtomicUsize::new(0));
    let malform_srv = Arc::clone(&malform_calls);
    let h2_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let h2_addr = h2_listener.local_addr().unwrap();
    let h2_task = tokio::spawn(async move {
        while let Ok((tcp, _)) = h2_listener.accept().await {
            let mc = Arc::clone(&malform_srv);
            tokio::spawn(async move {
                let Ok(mut conn) = h2::server::handshake(tcp).await else {
                    return;
                };
                while let Some(Ok((req, mut respond))) = conn.accept().await {
                    let mc_req = Arc::clone(&mc);
                    tokio::spawn(async move {
                        let auth = req
                            .headers()
                            .get("authorization")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("")
                            .to_string();
                        let mut body = req.into_body();
                        let mut raw = Vec::new();
                        while let Some(Ok(c)) = body.data().await {
                            let _ = body.flow_control().release_capacity(c.len());
                            raw.extend_from_slice(&c);
                        }
                        let prompt = String::from_utf8_lossy(&raw).into_owned();
                        if prompt.contains("QUOTA_A1") && auth.contains("tok_1") {
                            let resp = Response::builder().status(429).body(()).unwrap();
                            let _ = respond.send_response(resp, true);
                            return;
                        }
                        if prompt.contains("ERR503_A1") && auth.contains("tok_1") {
                            let resp = Response::builder().status(503).body(()).unwrap();
                            let _ = respond.send_response(resp, true);
                            return;
                        }
                        if prompt.contains("BOTH_FAIL_503") {
                            let resp = Response::builder().status(503).body(()).unwrap();
                            let _ = respond.send_response(resp, true);
                            return;
                        }
                        if prompt.contains("DEADLINE_TEST") {
                            if auth.contains("tok_1") {
                                tokio::time::sleep(Duration::from_millis(380)).await;
                                let resp = Response::builder().status(503).body(()).unwrap();
                                let _ = respond.send_response(resp, true);
                            } else {
                                tokio::time::sleep(Duration::from_millis(400)).await;
                                let resp = Response::builder()
                                    .status(200)
                                    .header("content-type", "application/grpc")
                                    .body(())
                                    .unwrap();
                                if let Ok(mut s) = respond.send_response(resp, false) {
                                    let mut p = text_frame("Too late", Some(3), None);
                                    p.extend_from_slice(&done_frame());
                                    let _ = s.send_data(Bytes::from(p), false);
                                    let mut tr = HeaderMap::new();
                                    tr.insert("grpc-status", HeaderValue::from_static("0"));
                                    let _ = s.send_trailers(tr);
                                }
                            }
                            return;
                        }
                        let resp = Response::builder()
                            .status(200)
                            .header("content-type", "application/grpc")
                            .body(())
                            .unwrap();
                        let Ok(mut send) = respond.send_response(resp, false) else {
                            return;
                        };
                        let payload = if prompt.contains("EMPTY_A1") && auth.contains("tok_1") {
                            done_frame()
                        } else if prompt.contains("RECOVER_TOOL") {
                            let n = mc_req.fetch_add(1, Ordering::Relaxed);
                            let txt = if n == 0 {
                                wrap_nonce(&prompt, "{broken json")
                            } else {
                                wrap_nonce(&prompt, r#"{"name":"ping","arguments":{}}"#)
                            };
                            let mut p = text_frame(&txt, Some(3), None);
                            p.extend_from_slice(&done_frame());
                            p
                        } else if prompt.contains("Generate an image") {
                            // No generated image URL -> triggers IMAGE_GENERATION_FAILED (502)
                            let mut p = text_frame("No image produced", Some(1), None);
                            p.extend_from_slice(&done_frame());
                            p
                        } else {
                            let mut p = text_frame("OK_FROM_A2", Some(3), None);
                            p.extend_from_slice(&done_frame());
                            p
                        };
                        let _ = send.send_data(Bytes::from(payload), false);
                        let mut tr = HeaderMap::new();
                        tr.insert("grpc-status", HeaderValue::from_static("0"));
                        let _ = send.send_trailers(tr);
                    });
                }
            });
        }
    });

    let two_accts = vec![
        json!({ "id": "acct_1", "enabled": true, "refreshToken": "rt1", "accessToken": "tok_1" }),
        json!({ "id": "acct_2", "enabled": true, "refreshToken": "rt2", "accessToken": "tok_2" }),
    ];
    let host = "127.0.0.1:47821";
    let lo = Some(IpAddr::V4(Ipv4Addr::LOCALHOST));

    // 1. A-011 quota-only failover + A-031 failed image telemetry (50% success + 1 failover)
    let tmp1 = TempDir::new("a011-quota");
    let (gw1, key1) = make_gw(
        tmp1.path(),
        h2_addr,
        PoolPolicy {
            allow_failover: false,
            allow_quota_failover: true,
            ..Default::default()
        },
        &json!({}),
        two_accts.clone(),
        EnvSnapshot::default(),
    );
    let q_ok = post_chat(
        &gw1,
        &key1,
        json!({ "model": "gemini-neon", "messages": [{ "role": "user", "content": "QUOTA_A1" }] }),
    )
    .await;
    assert_eq!(q_ok.status(), StatusCode::OK);
    assert_eq!(
        q_ok.headers().get("x-gemini-provider-attempts").unwrap(),
        "2"
    );
    assert_eq!(q_ok.headers().get("x-gemini-failover-count").unwrap(), "1");

    // Failed image request increments errors -> 1 ok + 1 error = 50% successRate (`A-031`)
    let img_fail = gw1
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/images/generations")
                .header("Host", host)
                .header("Authorization", format!("Bearer {key1}"))
                .header("Content-Type", "application/json")
                .body(Body::from(json!({ "prompt": "a red cube" }).to_string()))
                .unwrap(),
            lo,
        )
        .await;
    // Model returned text instead of an image -> 422 IMAGE_GENERATION_REFUSED
    assert_eq!(img_fail.status(), StatusCode::UNPROCESSABLE_ENTITY);

    let cookie1 = boot_admin_cookie(&gw1).await;
    let ov1 = gw1
        .handle_with_remote(
            Request::builder()
                .method("GET")
                .uri("/admin/api/overview")
                .header("Host", host)
                .header("Cookie", &cookie1)
                .body(Body::empty())
                .unwrap(),
            lo,
        )
        .await;
    let ov1_j: Value =
        serde_json::from_slice(&axum::body::to_bytes(ov1.into_body(), 65536).await.unwrap())
            .unwrap();
    assert_eq!(ov1_j["metrics"]["requests"], json!(2));
    assert_eq!(ov1_j["metrics"]["errors"], json!(1));
    assert_eq!(ov1_j["metrics"]["successRate"], json!(50.0));
    assert_eq!(ov1_j["failovers"].as_array().unwrap().len(), 1);
    assert_eq!(ov1_j["failovers"][0]["from"], json!("acct_1"));
    assert_eq!(ov1_j["failovers"][0]["to"], json!("acct_2"));

    // Non-quota 503 must NOT fail over when allow_failover=false and only allow_quota_failover=true
    let tmp1b = TempDir::new("a011-no503");
    let (gw1b, key1b) = make_gw(
        tmp1b.path(),
        h2_addr,
        PoolPolicy {
            allow_failover: false,
            allow_quota_failover: true,
            ..Default::default()
        },
        &json!({}),
        two_accts.clone(),
        EnvSnapshot::default(),
    );
    let no_fo = post_chat(
        &gw1b,
        &key1b,
        json!({ "model": "gemini-neon", "messages": [{ "role": "user", "content": "ERR503_A1" }] }),
    )
    .await;
    assert_eq!(no_fo.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        no_fo.headers().get("x-gemini-provider-attempts").unwrap(),
        "1"
    );

    // 2. A-011 empty-only failover + failed failover chain recording (`A-031`)
    let tmp2 = TempDir::new("a011-empty");
    let (gw2, key2) = make_gw(
        tmp2.path(),
        h2_addr,
        PoolPolicy {
            allow_failover: false,
            allow_empty_response_failover: true,
            ..Default::default()
        },
        &json!({}),
        two_accts.clone(),
        EnvSnapshot::default(),
    );
    let emp_ok = post_chat(
        &gw2,
        &key2,
        json!({ "model": "gemini-neon", "messages": [{ "role": "user", "content": "EMPTY_A1" }] }),
    )
    .await;
    assert_eq!(emp_ok.status(), StatusCode::OK);
    assert_eq!(
        emp_ok.headers().get("x-gemini-provider-attempts").unwrap(),
        "2"
    );

    // 3. A-011 automatic recovery of malformed tool call + A-012 single deadline + failed failover chain
    let tmp3 = TempDir::new("a011-a012");
    let (gw3, key3) = make_gw(
        tmp3.path(),
        h2_addr,
        PoolPolicy {
            allow_failover: true,
            allow_automatic_recovery: true,
            ..Default::default()
        },
        &json!({ "timeoutMs": 5000 }),
        two_accts.clone(),
        EnvSnapshot::default(),
    );
    let rec = gw3
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/chat/completions")
                .header("Host", host)
                .header("Authorization", format!("Bearer {key3}"))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "model": "gemini-neon",
                        "tools": [{ "type": "function", "function": { "name": "ping", "parameters": { "type": "object", "properties": {} } } }],
                        "messages": [{ "role": "user", "content": "RECOVER_TOOL" }]
                    })
                    .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(rec.status(), StatusCode::OK);
    assert_eq!(malform_calls.load(Ordering::Relaxed), 2);

    // Failed failover chain STILL records acct_1 -> acct_2 failover event
    let chain_fail = gw3
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/chat/completions")
                .header("Host", host)
                .header("Authorization", format!("Bearer {key3}"))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({ "model": "gemini-neon", "messages": [{ "role": "user", "content": "BOTH_FAIL_503" }] })
                        .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(chain_fail.status(), StatusCode::SERVICE_UNAVAILABLE);
    let cookie3 = boot_admin_cookie(&gw3).await;
    let ov3 = gw3
        .handle_with_remote(
            Request::builder()
                .method("GET")
                .uri("/admin/api/overview")
                .header("Host", host)
                .header("Cookie", &cookie3)
                .body(Body::empty())
                .unwrap(),
            lo,
        )
        .await;
    let ov3_j: Value =
        serde_json::from_slice(&axum::body::to_bytes(ov3.into_body(), 65536).await.unwrap())
            .unwrap();
    assert!(
        ov3_j["failovers"]
            .as_array()
            .unwrap()
            .iter()
            .any(|f| f["from"] == json!("acct_1") && f["to"] == json!("acct_2"))
    );

    // A-012: single request deadline (timeoutMs=1000, wait: state.rs min timeoutMs is 1000!)
    // Use 1000ms total: acct_1 sleeps 380ms -> 503; acct_2 sleeps 400ms (total 780ms < 1000ms) vs
    // verify deadline budget by running a 1000ms deadline where acct_1 burns 700ms and acct_2 burns 600ms -> 504!
    let dl_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dl_addr = dl_listener.local_addr().unwrap();
    let dl_task = tokio::spawn(async move {
        while let Ok((tcp, _)) = dl_listener.accept().await {
            tokio::spawn(async move {
                let Ok(mut conn) = h2::server::handshake(tcp).await else {
                    return;
                };
                while let Some(Ok((req, mut respond))) = conn.accept().await {
                    tokio::spawn(async move {
                        let auth = req
                            .headers()
                            .get("authorization")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("")
                            .to_string();
                        let mut b = req.into_body();
                        while let Some(Ok(c)) = b.data().await {
                            let _ = b.flow_control().release_capacity(c.len());
                        }
                        if auth.contains("tok_1") {
                            tokio::time::sleep(Duration::from_millis(650)).await;
                            let resp = Response::builder().status(503).body(()).unwrap();
                            let _ = respond.send_response(resp, true);
                        } else {
                            tokio::time::sleep(Duration::from_millis(650)).await;
                            let resp = Response::builder().status(200).body(()).unwrap();
                            let _ = respond.send_response(resp, true);
                        }
                    });
                }
            });
        }
    });
    let tmp_dl = TempDir::new("a012-dl");
    let (gw_dl, key_dl) = make_gw(
        tmp_dl.path(),
        dl_addr,
        PoolPolicy {
            allow_failover: true,
            ..Default::default()
        },
        &json!({ "timeoutMs": 1000 }),
        two_accts,
        EnvSnapshot::default(),
    );
    let t0 = Instant::now();
    let dl_resp = gw_dl
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/chat/completions")
                .header("Host", host)
                .header("Authorization", format!("Bearer {key_dl}"))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({ "model": "gemini-neon", "messages": [{ "role": "user", "content": "deadline" }] })
                        .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    let dt = t0.elapsed();
    assert_eq!(dl_resp.status(), StatusCode::GATEWAY_TIMEOUT);
    assert!(
        dt < Duration::from_millis(1250),
        "single deadline should cap total failover duration (~1000ms), took {dt:?}"
    );

    dl_task.abort();
    h2_task.abort();
}

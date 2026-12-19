#![cfg(test)]
//! End-to-end regressions for long-prompt HTTP/2 streaming, thinking streams,
//! connection reuse, OAuth singleflight coalescing, and protocol parity across
//! `OpenAI` Chat, `OpenAI` Responses, Anthropic Messages, and Vertex/Gemini SSE.

mod support;

use std::net::{IpAddr, Ipv4Addr};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::http::{HeaderMap, HeaderValue, Request, Response, StatusCode};
use bytes::Bytes;
use gemini_gateway::gateway::environment::EnvSnapshot;
use gemini_gateway::gateway::pool::PoolPolicy;
use gemini_gateway::openai::tool_nonce::{
    safe_tool_raw_prefix_end_with_nonce, strip_builtin_code_exec_tail,
};
use gemini_gateway::wire::protobuf::{length_delimited, varint_field};
use gemini_gateway::wire::robin::{
    TurnWireOptions, build_turn_wire, decode_grpc_frames, decode_process_query_frame,
    encode_grpc_frame,
};
use serde_json::{Value, json};
use support::{TempDir, done_frame, make_gw, text_frame};
use tokio::net::TcpListener;

fn thought_and_text_frame(
    thought: Option<&str>,
    text: Option<&str>,
    mode_cat: Option<u64>,
    done: bool,
) -> Vec<u8> {
    let mut model = length_delimited(1, b"rc_ls").unwrap();
    if let Some(t) = text {
        let display = length_delimited(1, t.as_bytes()).unwrap();
        model.extend_from_slice(&length_delimited(2, &display).unwrap());
    }
    if let Some(th) = thought {
        let nested = length_delimited(1, th.as_bytes()).unwrap();
        model.extend_from_slice(&length_delimited(37, &nested).unwrap());
    }
    let mut client = length_delimited(1, &model).unwrap();
    if done {
        client.extend_from_slice(&varint_field(9, 1).unwrap());
    }
    if let Some(m) = mode_cat {
        client.extend_from_slice(&varint_field(41, m).unwrap());
    }
    let outer = length_delimited(1003, &length_delimited(1, &client).unwrap()).unwrap();
    encode_grpc_frame(&outer).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn long_prompt_over_64kib_succeeds_when_upstream_sends_200_headers_immediately() {
    // Regression for B0: bidirectional gRPC servers send `200 OK` response HEADERS immediately
    // while the client is still uploading a >64 KiB prompt. The transport must finish uploading
    // every byte + END_STREAM instead of dropping SendStream with RST_STREAM(CANCEL).
    let received_bytes = Arc::new(AtomicUsize::new(0));
    let received_srv = Arc::clone(&received_bytes);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = tokio::spawn(async move {
        while let Ok((tcp, _)) = listener.accept().await {
            let rx_c = Arc::clone(&received_srv);
            tokio::spawn(async move {
                let Ok(mut conn) = h2::server::handshake(tcp).await else {
                    return;
                };
                while let Some(Ok((req, mut respond))) = conn.accept().await {
                    let rx_r = Arc::clone(&rx_c);
                    tokio::spawn(async move {
                        // Send 200 OK gRPC response headers BEFORE draining request body!
                        let resp = Response::builder()
                            .status(200)
                            .header("content-type", "application/grpc")
                            .body(())
                            .unwrap();
                        let Ok(mut send) = respond.send_response(resp, false) else {
                            return;
                        };
                        let mut body = req.into_body();
                        let mut raw = Vec::new();
                        while let Some(chunk) = body.data().await {
                            if let Ok(c) = chunk {
                                let _ = body.flow_control().release_capacity(c.len());
                                raw.extend_from_slice(&c);
                            } else {
                                // Upstream saw RST_STREAM before full prompt arrived!
                                let mut tr = HeaderMap::new();
                                tr.insert("grpc-status", HeaderValue::from_static("1"));
                                let _ = send.send_trailers(tr);
                                return;
                            }
                        }
                        rx_r.store(raw.len(), Ordering::SeqCst);
                        let mut parse_buf = raw;
                        let frames = decode_grpc_frames(&mut parse_buf).unwrap_or_default();
                        let ok_msg = if parse_buf.is_empty() && frames.len() == 3 {
                            format!("LONG_PROMPT_OK:{}", frames[1].len())
                        } else {
                            format!("BAD_FRAMES:{}:rem={}", frames.len(), parse_buf.len())
                        };
                        let mut p = text_frame(&ok_msg, Some(3), None);
                        p.extend_from_slice(&done_frame());
                        let _ = send.send_data(Bytes::from(p), false);
                        let mut tr = HeaderMap::new();
                        tr.insert("grpc-status", HeaderValue::from_static("0"));
                        let _ = send.send_trailers(tr);
                    });
                }
            });
        }
    });

    let tmp = TempDir::new("long-prompt-early-200");
    let (gw, api_key) = make_gw(
        tmp.path(),
        addr,
        PoolPolicy {
            allow_failover: false,
            ..Default::default()
        },
        &json!({ "timeoutMs": 15000 }),
        vec![json!({
            "id": "acct_1", "enabled": true, "refreshToken": "rt1", "accessToken": "tok_1"
        })],
        EnvSnapshot::default(),
    );

    let long_prompt = "A".repeat(256 * 1024);
    let resp = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/chat/completions")
                .header("Host", "127.0.0.1:47821")
                .header("Authorization", format!("Bearer {api_key}"))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "model": "gemini-neon",
                        "stream": true,
                        "messages": [{ "role": "user", "content": long_prompt }]
                    })
                    .to_string(),
                ))
                .unwrap(),
            Some(IpAddr::V4(Ipv4Addr::LOCALHOST)),
        )
        .await;
    assert_eq!(resp.status(), StatusCode::OK);
    let sse = String::from_utf8(
        axum::body::to_bytes(resp.into_body(), 256 * 1024)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    assert!(
        sse.contains("LONG_PROMPT_OK:"),
        "expected full >256 KiB prompt to reach upstream intact; got SSE: {sse}"
    );
    assert!(
        received_bytes.load(Ordering::SeqCst) > 256 * 1024,
        "expected >256 KiB uploaded, got {}",
        received_bytes.load(Ordering::SeqCst)
    );
    assert!(sse.contains("data: [DONE]"));
    srv.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn multi_block_non_prefix_thoughts_stream_and_accumulate_across_all_protocols() {
    // Regression for B2a & B2b:
    // 1. ModelResponse.37 protobuf with metadata field > 16 must still decode thoughts.
    // 2. Non-prefix / independent thought blocks must stream cleanly across OpenAI Chat,
    //    Anthropic, Vertex, and non-streaming without being silently dropped or overwritten.
    let mut nested = length_delimited(1, b"Thought with high metadata field").unwrap();
    nested.extend_from_slice(&varint_field(24, 99).unwrap());
    let mut model = length_delimited(1, b"rc_meta").unwrap();
    model.extend_from_slice(&length_delimited(37, &nested).unwrap());
    let client = length_delimited(1, &model).unwrap();
    let outer = length_delimited(1003, &length_delimited(1, &client).unwrap()).unwrap();
    let dec = decode_process_query_frame(&outer).unwrap().unwrap();
    assert_eq!(
        dec.thoughts,
        vec!["Thought with high metadata field".to_string()]
    );

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = tokio::spawn(async move {
        while let Ok((tcp, _)) = listener.accept().await {
            tokio::spawn(async move {
                let Ok(mut conn) = h2::server::handshake(tcp).await else {
                    return;
                };
                while let Some(Ok((req, mut respond))) = conn.accept().await {
                    tokio::spawn(async move {
                        let mut body = req.into_body();
                        while let Some(Ok(c)) = body.data().await {
                            let _ = body.flow_control().release_capacity(c.len());
                        }
                        let resp = Response::builder()
                            .status(200)
                            .header("content-type", "application/grpc")
                            .body(())
                            .unwrap();
                        let Ok(mut send) = respond.send_response(resp, false) else {
                            return;
                        };
                        // Frame 1: thought block 1
                        let _ = send.send_data(
                            Bytes::from(thought_and_text_frame(
                                Some("Step 1: inspect"),
                                None,
                                Some(3),
                                false,
                            )),
                            false,
                        );
                        // Frame 2: duplicate of block 1 (must not duplicate!)
                        let _ = send.send_data(
                            Bytes::from(thought_and_text_frame(
                                Some("Step 1: inspect"),
                                None,
                                Some(3),
                                false,
                            )),
                            false,
                        );
                        // Frame 3: independent non-prefix thought block 2
                        let _ = send.send_data(
                            Bytes::from(thought_and_text_frame(
                                Some("Step 2: synthesize"),
                                None,
                                Some(3),
                                false,
                            )),
                            false,
                        );
                        // Frame 4: final answer
                        let _ = send.send_data(
                            Bytes::from(thought_and_text_frame(
                                None,
                                Some("Final answer."),
                                Some(3),
                                true,
                            )),
                            false,
                        );
                        let mut tr = HeaderMap::new();
                        tr.insert("grpc-status", HeaderValue::from_static("0"));
                        let _ = send.send_trailers(tr);
                    });
                }
            });
        }
    });

    let tmp = TempDir::new("multi-block-thoughts");
    let (gw, api_key) = make_gw(
        tmp.path(),
        addr,
        PoolPolicy {
            allow_failover: false,
            ..Default::default()
        },
        &json!({ "timeoutMs": 15000 }),
        vec![json!({
            "id": "acct_1", "enabled": true, "refreshToken": "rt1", "accessToken": "tok_1"
        })],
        EnvSnapshot::default(),
    );
    let host = "127.0.0.1:47821";
    let lo = Some(IpAddr::V4(Ipv4Addr::LOCALHOST));

    // OpenAI Chat streaming
    let chat_resp = gw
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
                        "messages": [{ "role": "user", "content": "think" }]
                    })
                    .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(chat_resp.status(), StatusCode::OK);
    let chat_sse = String::from_utf8(
        axum::body::to_bytes(chat_resp.into_body(), 65536)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    assert!(
        chat_sse.contains("Step 1: inspect") && chat_sse.contains("Step 2: synthesize"),
        "OpenAI Chat SSE dropped non-prefix thought block: {chat_sse}"
    );
    assert_eq!(
        chat_sse.matches("Step 1: inspect").count(),
        1,
        "duplicate thought frame must not emit twice: {chat_sse}"
    );

    // OpenAI Chat non-streaming preserves both blocks
    let chat_non = gw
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
                        "messages": [{ "role": "user", "content": "think" }]
                    })
                    .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    let chat_j: Value = serde_json::from_slice(
        &axum::body::to_bytes(chat_non.into_body(), 65536)
            .await
            .unwrap(),
    )
    .unwrap();
    let rc = chat_j["choices"][0]["message"]["reasoning_content"]
        .as_str()
        .unwrap_or("");
    assert!(
        rc.contains("Step 1: inspect") && rc.contains("Step 2: synthesize"),
        "non-streaming dropped thought block: {rc}"
    );

    // Anthropic streaming
    let anth_resp = gw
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
                        "max_tokens": 512,
                        "stream": true,
                        "thinking": { "type": "adaptive" },
                        "messages": [{ "role": "user", "content": "think" }]
                    })
                    .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(anth_resp.status(), StatusCode::OK);
    let anth_sse = String::from_utf8(
        axum::body::to_bytes(anth_resp.into_body(), 65536)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    assert!(
        anth_sse.contains("Step 1: inspect") && anth_sse.contains("Step 2: synthesize"),
        "Anthropic SSE dropped non-prefix thought block: {anth_sse}"
    );

    // Vertex streaming: also verifies X-Accel-Buffering: no header parity (B3)
    let vtx_resp = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1beta/models/gemini-neon:streamGenerateContent?alt=sse")
                .header("Host", host)
                .header("x-goog-api-key", &api_key)
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "contents": [{ "role": "user", "parts": [{ "text": "think" }] }],
                        "generationConfig": { "thinkingConfig": { "includeThoughts": true } }
                    })
                    .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(vtx_resp.status(), StatusCode::OK);
    assert_eq!(
        vtx_resp
            .headers()
            .get("x-accel-buffering")
            .and_then(|v| v.to_str().ok()),
        Some("no"),
        "Vertex SSE must set X-Accel-Buffering: no"
    );
    let vtx_sse = String::from_utf8(
        axum::body::to_bytes(vtx_resp.into_body(), 65536)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    assert!(
        vtx_sse.contains("Step 1: inspect") && vtx_sse.contains("Step 2: synthesize"),
        "Vertex SSE dropped non-prefix thought block: {vtx_sse}"
    );

    srv.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn h2_pool_reuses_connections_and_vertex_rejects_truncated_eof_frame() {
    let tcp_accepts = Arc::new(AtomicUsize::new(0));
    let accepts_srv = Arc::clone(&tcp_accepts);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = tokio::spawn(async move {
        while let Ok((tcp, _)) = listener.accept().await {
            accepts_srv.fetch_add(1, Ordering::SeqCst);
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
                        let resp = Response::builder()
                            .status(200)
                            .header("content-type", "application/grpc")
                            .body(())
                            .unwrap();
                        let Ok(mut send) = respond.send_response(resp, false) else {
                            return;
                        };
                        if prompt.contains("TRUNC_EOF") {
                            // Valid text frame followed by 3 trailing undecodable gRPC header bytes at EOF
                            let mut p = text_frame("Partial", Some(3), None);
                            p.extend_from_slice(&[0u8, 0, 5]);
                            let _ = send.send_data(Bytes::from(p), true);
                            return;
                        }
                        let mut p = text_frame("POOLED_OK", Some(3), None);
                        p.extend_from_slice(&done_frame());
                        let _ = send.send_data(Bytes::from(p), false);
                        let mut tr = HeaderMap::new();
                        tr.insert("grpc-status", HeaderValue::from_static("0"));
                        let _ = send.send_trailers(tr);
                    });
                }
            });
        }
    });

    let tmp = TempDir::new("pool-and-vertex-trunc");
    let (gw, api_key) = make_gw(
        tmp.path(),
        addr,
        PoolPolicy {
            allow_failover: false,
            ..Default::default()
        },
        &json!({ "timeoutMs": 15000 }),
        vec![json!({
            "id": "acct_1", "enabled": true, "refreshToken": "rt1", "accessToken": "tok_1"
        })],
        EnvSnapshot::default(),
    );
    let host = "127.0.0.1:47821";
    let lo = Some(IpAddr::V4(Ipv4Addr::LOCALHOST));

    // Fire 10 sequential turns -> should reuse 1 TCP+H2 connection!
    let t0 = Instant::now();
    for _ in 0..10 {
        let resp = gw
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
                            "messages": [{ "role": "user", "content": "ping" }]
                        })
                        .to_string(),
                    ))
                    .unwrap(),
                lo,
            )
            .await;
        assert_eq!(resp.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(resp.into_body(), 65536).await.unwrap();
        assert!(std::str::from_utf8(&bytes).unwrap().contains("POOLED_OK"));
    }
    let elapsed_10 = t0.elapsed();
    let accepts = tcp_accepts.load(Ordering::SeqCst);
    eprintln!(
        "BENCH_10_TURNS: elapsed_ms={} tcp_accepts={accepts}",
        elapsed_10.as_millis()
    );
    assert!(
        accepts <= 2,
        "expected H2 connection pooling (<=2 TCP handshakes for 10 turns), got {accepts}"
    );

    // Vertex SSE must detect truncated trailing bytes at EOF (B3)
    let vtx_trunc = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1beta/models/gemini-neon:streamGenerateContent?alt=sse")
                .header("Host", host)
                .header("x-goog-api-key", &api_key)
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "contents": [{ "role": "user", "parts": [{ "text": "TRUNC_EOF" }] }]
                    })
                    .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(vtx_trunc.status(), StatusCode::OK);
    let vtx_body = String::from_utf8(
        axum::body::to_bytes(vtx_trunc.into_body(), 65536)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    assert!(
        vtx_body.contains("INVALID_NATIVE_RESPONSE"),
        "Vertex SSE must report INVALID_NATIVE_RESPONSE on truncated gRPC frame at EOF, got: {vtx_body}"
    );

    srv.abort();
}

#[test]
fn hot_path_micro_benchmarks_wire_and_streaming_scan() {
    // 1. 2 MiB long prompt wire encoding
    let big = "x".repeat(2 * 1024 * 1024);
    let t0 = Instant::now();
    for _ in 0..5 {
        let w = build_turn_wire(&TurnWireOptions {
            user_text: big.clone(),
            system_text: None,
            images: Vec::new(),
            mode_category: 3,
            thinking_level: 2,
            temporary_chat: true,
            allow_native_tools: false,
            image_generation: false,
        })
        .unwrap();
        assert!(w.len() > 2 * 1024 * 1024);
    }
    let wire_ms = t0.elapsed().as_millis();

    // 2. 40 KB streaming output scanned across 400 incremental chunks with tool nonce active
    let nonce = "a1b2c3d4";
    let mut acc = String::with_capacity(40_000);
    let mut emitted = 0usize;
    let t1 = Instant::now();
    for i in 0..400 {
        acc.push_str("Here is a normal streaming token chunk with some prose and code `x` ");
        if i % 10 == 0 {
            acc.push('\n');
        }
        let (_, had_exec) = strip_builtin_code_exec_tail(&acc);
        assert!(!had_exec);
        let end = safe_tool_raw_prefix_end_with_nonce(&acc, emitted, nonce);
        emitted = end;
    }
    let scan_us = t1.elapsed().as_micros();
    eprintln!("BENCH_HOTPATH: wire_5x2MiB_ms={wire_ms} stream_400chunks_scan_us={scan_us}");
    assert!(
        Duration::from_micros(u64::try_from(scan_us).unwrap_or(u64::MAX)) < Duration::from_secs(5)
    );
}

fn live_thought_status_frame(
    field_num: u32,
    label: &str,
    text: Option<&str>,
    done: bool,
) -> Vec<u8> {
    let mut status = length_delimited(1, label.as_bytes()).unwrap();
    let nested = length_delimited(1, label.as_bytes()).unwrap();
    status.extend_from_slice(&length_delimited(6, &nested).unwrap());

    let mut client = Vec::new();
    if let Some(t) = text {
        let display = length_delimited(1, t.as_bytes()).unwrap();
        let mut model = length_delimited(1, b"rc_live_th").unwrap();
        model.extend_from_slice(&length_delimited(2, &display).unwrap());
        if done {
            model.extend_from_slice(&varint_field(19, 2).unwrap());
        }
        client.extend_from_slice(&length_delimited(1, &model).unwrap());
    }
    client.extend_from_slice(&length_delimited(field_num, &status).unwrap());
    if done {
        client.extend_from_slice(&varint_field(9, 1).unwrap());
    }
    client.extend_from_slice(&varint_field(41, 3).unwrap());
    client.extend_from_slice(&varint_field(42, 2).unwrap());
    let outer = length_delimited(1003, &length_delimited(1, &client).unwrap()).unwrap();
    encode_grpc_frame(&outer).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_field6_and_field8_thoughts_idle_no_extra_drain_and_oauth_singleflight() {
    // 1. Live ROBIN field-6 (streaming) + field-8 (final) thought summary extraction & dedupe
    // 2. Idle-completed stream skips redundant 1.5s drain_terminal_trailers wait
    // 3. 6 concurrent cold-token requests coalesce into exactly 1 OAuth refresh call
    let refresh_calls = Arc::new(AtomicUsize::new(0));
    let refresh_srv = Arc::clone(&refresh_calls);

    let oauth_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let oauth_addr = oauth_listener.local_addr().unwrap();
    let oauth_app = axum::Router::new().route(
        "/token",
        axum::routing::post(move || {
            let calls = Arc::clone(&refresh_srv);
            async move {
                calls.fetch_add(1, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(120)).await;
                (
                    StatusCode::OK,
                    axum::Json(json!({
                        "access_token": "ya29.coalesced_tok",
                        "expires_in": 3600
                    })),
                )
            }
        }),
    );
    let oauth_task = tokio::spawn(async move {
        let _ = axum::serve(oauth_listener, oauth_app).await;
    });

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
                        let resp = Response::builder()
                            .status(200)
                            .header("content-type", "application/grpc")
                            .body(())
                            .unwrap();
                        let Ok(mut send) = respond.send_response(resp, false) else {
                            return;
                        };
                        if prompt.contains("LIVE_THOUGHT_F6_F8") {
                            let _ = send.send_data(
                                Bytes::from(live_thought_status_frame(
                                    6,
                                    "Analyzing equation",
                                    None,
                                    false,
                                )),
                                false,
                            );
                            let _ = send.send_data(
                                Bytes::from(live_thought_status_frame(
                                    8,
                                    "Analyzing equation",
                                    Some("391"),
                                    true,
                                )),
                                false,
                            );
                            let mut tr = HeaderMap::new();
                            tr.insert("grpc-status", HeaderValue::from_static("0"));
                            let _ = send.send_trailers(tr);
                            return;
                        }
                        if prompt.contains("IDLE_NO_DONE") {
                            // Emit answer text without 9=1 / 19=2 / EOF (like Google's short-turn quirk)
                            let _ = send
                                .send_data(Bytes::from(text_frame("391", Some(3), None)), false);
                            tokio::time::sleep(Duration::from_secs(10)).await;
                            return;
                        }
                        let mut p = text_frame("COALESCED_OK", Some(3), None);
                        p.extend_from_slice(&done_frame());
                        let _ = send.send_data(Bytes::from(p), false);
                        let mut tr = HeaderMap::new();
                        tr.insert("grpc-status", HeaderValue::from_static("0"));
                        let _ = send.send_trailers(tr);
                    });
                }
            });
        }
    });

    let tmp = TempDir::new("f6f8-idle-singleflight");
    let (gw_base, api_key) = make_gw(
        tmp.path(),
        h2_addr,
        PoolPolicy {
            allow_failover: false,
            ..Default::default()
        },
        &json!({ "maxConcurrent": 8, "timeoutMs": 15000, "queueWaitMs": 5000, "queueMaxPending": 8 }),
        vec![json!({
            "id": "acct_sf", "enabled": true, "refreshToken": "rt_sf"
        })],
        EnvSnapshot::from_pairs([("GATEWAY_POST_TEXT_IDLE_MS", "1000")]),
    );
    // Point token_endpoint at the mock OAuth server (reconstruct via GatewayApp::with_upstream).
    let gw = {
        let mut store = gemini_gateway::gateway::state::StateStore::open(
            &tmp.path().join("state2"),
            Some("adminpass123456"),
            gemini_gateway::gateway::state::OpenMode::CreateIfMissing,
        )
        .unwrap();
        store
            .update_settings(&json!({ "maxConcurrent": 8, "timeoutMs": 15000, "queueWaitMs": 5000, "queueMaxPending": 8 }))
            .unwrap();
        let _ = store.create_key("sf").unwrap();
        store.data.accounts = vec![json!({
            "id": "acct_sf", "enabled": true, "refreshToken": "rt_sf"
        })];
        store.runtime_oauth_profile = Some(gemini_gateway::wire::oauth::OAuthProfile {
            context: 2,
            enable_fst: true,
            client_id: "123456-mockclient.apps.googleusercontent.com".into(),
            client_secret: "mock-client-secret".into(),
            scopes: gemini_gateway::wire::oauth::default_oauth_scopes(),
        });
        store.save().unwrap();
        let mut app = gemini_gateway::gateway::http::GatewayApp::with_upstream(
            store,
            gemini_gateway::gateway::security::Security::new(
                gemini_gateway::gateway::security::AdminAuthMode::Disabled,
                gemini_gateway::gateway::security::CookieSecurity::PlainHttp,
            ),
            gemini_gateway::gateway::pool::AccountPool::new(PoolPolicy {
                allow_failover: false,
                ..Default::default()
            }),
            gemini_gateway::gateway::provider::UpstreamEndpoints {
                native_origin: format!("http://{h2_addr}"),
                token_endpoint: format!("http://{oauth_addr}/token"),
                allow_insecure_test_downloads: true,
            },
            "127.0.0.1".into(),
            47821,
            None,
            Vec::new(),
        );
        app.env = EnvSnapshot::from_pairs([("GATEWAY_POST_TEXT_IDLE_MS", "1000")]);
        Arc::new(app)
    };
    drop(gw_base);
    drop(api_key);
    let sf_key = {
        let sess = gw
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
        let sj: Value =
            serde_json::from_slice(&axum::body::to_bytes(sess.into_body(), 16384).await.unwrap())
                .unwrap();
        let csrf = sj["csrf"].as_str().unwrap().to_string();
        let cr = gw
            .handle_with_remote(
                Request::builder()
                    .method("POST")
                    .uri("/admin/api/keys")
                    .header("Host", "127.0.0.1:47821")
                    .header("Origin", "http://127.0.0.1:47821")
                    .header("Cookie", cookie)
                    .header("X-CSRF-Token", csrf)
                    .header("Content-Type", "application/json")
                    .body(Body::from(json!({ "label": "sf-test" }).to_string()))
                    .unwrap(),
                Some(IpAddr::V4(Ipv4Addr::LOCALHOST)),
            )
            .await;
        let cj: Value =
            serde_json::from_slice(&axum::body::to_bytes(cr.into_body(), 16384).await.unwrap())
                .unwrap();
        cj["key"].as_str().unwrap().to_string()
    };

    let host = "127.0.0.1:47821";
    let lo = Some(IpAddr::V4(Ipv4Addr::LOCALHOST));

    // Fire 6 concurrent requests with cold access token -> singleflight must trigger only 1 refresh!
    let mut handles = Vec::new();
    for _ in 0..6 {
        let gw_c = Arc::clone(&gw);
        let key_c = sf_key.clone();
        handles.push(tokio::spawn(async move {
            let resp = gw_c
                .handle_with_remote(
                    Request::builder()
                        .method("POST")
                        .uri("/v1/chat/completions")
                        .header("Host", host)
                        .header("Authorization", format!("Bearer {key_c}"))
                        .header("Content-Type", "application/json")
                        .body(Body::from(
                            json!({
                                "model": "gemini-neon",
                                "messages": [{ "role": "user", "content": "hi" }]
                            })
                            .to_string(),
                        ))
                        .unwrap(),
                    lo,
                )
                .await;
            assert_eq!(resp.status(), StatusCode::OK);
        }));
    }
    for h in handles {
        h.await.unwrap();
    }
    assert_eq!(
        refresh_calls.load(Ordering::SeqCst),
        1,
        "6 concurrent cold-token turns must coalesce into exactly 1 OAuth refresh"
    );

    // Live field-6 + field-8 thought streaming & dedupe
    let th_resp = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/chat/completions")
                .header("Host", host)
                .header("Authorization", format!("Bearer {sf_key}"))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "model": "gemini-neon",
                        "stream": true,
                        "messages": [{ "role": "user", "content": "LIVE_THOUGHT_F6_F8" }]
                    })
                    .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(th_resp.status(), StatusCode::OK);
    let th_sse = String::from_utf8(
        axum::body::to_bytes(th_resp.into_body(), 65536)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    assert_eq!(
        th_sse
            .matches("\"reasoning_content\":\"Analyzing equation\"")
            .count(),
        1,
        "field-6 and identical field-8 thought summary must stream once without duplicating: {th_sse}"
    );
    assert!(th_sse.contains("391") && th_sse.contains("data: [DONE]"));

    // Idle-completed stream must NOT burn an extra 1500ms in drain_terminal_trailers!
    let t_idle = Instant::now();
    let idle_resp = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/chat/completions")
                .header("Host", host)
                .header("Authorization", format!("Bearer {sf_key}"))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "model": "gemini-neon",
                        "stream": true,
                        "messages": [{ "role": "user", "content": "IDLE_NO_DONE" }]
                    })
                    .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(idle_resp.status(), StatusCode::OK);
    let idle_sse = String::from_utf8(
        axum::body::to_bytes(idle_resp.into_body(), 65536)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    let idle_elapsed = t_idle.elapsed();
    assert!(idle_sse.contains("391") && idle_sse.contains("data: [DONE]"));
    assert!(
        idle_elapsed < Duration::from_millis(1800),
        "idle-completed stream should not wait an extra 1500ms draining trailers; took {idle_elapsed:?}"
    );

    h2_task.abort();
    oauth_task.abort();
}

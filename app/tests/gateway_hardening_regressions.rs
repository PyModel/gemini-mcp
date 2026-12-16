#![cfg(test)]
//! End-to-end loopback HTTP hardening regressions:
//! - `/ready` tier gating for confirmed Plus vs Pro accounts on `gemini-neon`
//! - Anthropic `/v1/messages` PDF-only document preservation & Scotty upload
//! - MCP `initialize` version trim, `gemini-auto` removal, `output_path: null`, and >5 MiB music cap
//! - Veo Phase-1 post-frame `RST_STREAM` commit boundary (`X-Should-Retry: false` + `DeleteConversation`)
//! - Veo plain-text refusal (`502 VIDEO_GENERATION_NO_VIDEO` without leaking model chat text)
//! - `SERVER_SHUTDOWN` immediate wakeup of queued admission waiters (`503` + `Retry-After: 2`)

mod support;

use std::net::{IpAddr, Ipv4Addr};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::http::{HeaderMap, HeaderValue, Request, StatusCode};
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use bytes::Bytes;
use gemini_gateway::gateway::environment::EnvSnapshot;
use gemini_gateway::gateway::http::GatewayApp;
use gemini_gateway::gateway::pool::PoolPolicy;
use gemini_gateway::wire::protobuf::{length_delimited, varint_field};
use gemini_gateway::wire::robin::{decode_grpc_frames, encode_grpc_frame};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::Notify;

fn valid_pdf_bytes() -> Vec<u8> {
    b"%PDF-1.4\n1 0 obj << /Type /Catalog >> endobj\n%%EOF\n".to_vec()
}

fn build_music_frame(mp3_url: &str, completed: bool) -> Vec<u8> {
    let mut opt = length_delimited(1, mp3_url.as_bytes()).unwrap();
    opt.extend_from_slice(&length_delimited(6, b"audio/mpeg").unwrap());
    opt.extend_from_slice(&varint_field(7, 2).unwrap());
    opt.extend_from_slice(&length_delimited(8, b"heavy.mp3").unwrap());
    let opts8 = length_delimited(1, &opt).unwrap();
    let mut track = length_delimited(1, mp3_url.as_bytes()).unwrap();
    track.extend_from_slice(&length_delimited(8, &opts8).unwrap());
    let wrap = length_delimited(1, &track).unwrap();
    let block38 = length_delimited(1, &wrap).unwrap();
    let node = length_delimited(38, &block38).unwrap();
    let tree = length_delimited(1, &node).unwrap();
    let mut model = length_delimited(1, b"rc_music").unwrap();
    model.extend_from_slice(&length_delimited(5, &tree).unwrap());
    let mut client = length_delimited(1, &model).unwrap();
    if completed {
        client.extend_from_slice(&varint_field(9, 1).unwrap());
    }
    let outer = length_delimited(1003, &length_delimited(1, &client).unwrap()).unwrap();
    encode_grpc_frame(&outer).unwrap()
}

fn build_veo_pending_frame(conv_id: &str) -> Vec<u8> {
    let pending = length_delimited(1, b"Rendering").unwrap();
    let gen_vid = length_delimited(2, &pending).unwrap();
    let vid_block = length_delimited(1, &gen_vid).unwrap();
    let node = length_delimited(38, &vid_block).unwrap();
    let tree = length_delimited(1, &node).unwrap();
    let mut model = length_delimited(1, b"rc_veo_1").unwrap();
    model.extend_from_slice(&length_delimited(5, &tree).unwrap());
    let mut ids = length_delimited(1, conv_id.as_bytes()).unwrap();
    ids.extend_from_slice(&length_delimited(2, b"r_veo_1").unwrap());
    ids.extend_from_slice(&length_delimited(3, b"rc_veo_1").unwrap());
    let mut client = length_delimited(1, &model).unwrap();
    client.extend_from_slice(&length_delimited(2, &ids).unwrap());
    let outer = length_delimited(1003, &length_delimited(1, &client).unwrap()).unwrap();
    encode_grpc_frame(&outer).unwrap()
}

async fn send_json_req(
    gw: &GatewayApp,
    method: &str,
    path: &str,
    api_key: Option<&str>,
    body: Option<Value>,
) -> (StatusCode, HeaderMap, Value) {
    let mut builder = Request::builder()
        .method(method)
        .uri(path)
        .header("Host", "127.0.0.1:47821");
    if let Some(k) = api_key {
        builder = builder.header("Authorization", format!("Bearer {k}"));
    }
    let req = if let Some(b) = body {
        builder
            .header("Content-Type", "application/json")
            .body(Body::from(serde_json::to_vec(&b).unwrap()))
            .unwrap()
    } else {
        builder.body(Body::empty()).unwrap()
    };
    let resp = gw
        .handle_with_remote(req, Some(IpAddr::V4(Ipv4Addr::LOCALHOST)))
        .await;
    let status = resp.status();
    let headers = resp.headers().clone();
    let bytes = axum::body::to_bytes(resp.into_body(), 2 * 1024 * 1024)
        .await
        .unwrap();
    let val = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, headers, val)
}

#[tokio::test]
async fn http_hardening_ready_tier_anthropic_pdf_mcp_limits_veo_commit_and_shutdown() {
    let tmp = support::TempDir::new("http-hardening");

    // 1. Mock Scotty uploader for Anthropic PDF test.
    let scotty_uploads = Arc::new(AtomicUsize::new(0));
    let scotty_uploads_srv = Arc::clone(&scotty_uploads);
    let scotty_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let scotty_addr = scotty_listener.local_addr().unwrap();
    let scotty_task = tokio::spawn(async move {
        while let Ok((mut sock, _)) = scotty_listener.accept().await {
            let cnt = Arc::clone(&scotty_uploads_srv);
            tokio::spawn(async move {
                let mut buf = vec![0u8; 32_768];
                let n = sock.read(&mut buf).await.unwrap_or(0);
                let head = String::from_utf8_lossy(&buf[..n]).into_owned();
                let resp = if head.starts_with("POST /upload/ ") {
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nX-Goog-Upload-URL: http://{scotty_addr}/upload/pdf_sess\r\nConnection: close\r\n\r\n"
                    )
                } else {
                    cnt.fetch_add(1, Ordering::SeqCst);
                    let body = "/contrib_service/ttl_1d/pdf_anthro_1";
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    )
                };
                let _ = sock.write_all(resp.as_bytes()).await;
            });
        }
    });

    // 2. Mock oversized contribution download server (6 MiB Content-Length -> pre-body rejection).
    let oversize_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let oversize_addr = oversize_listener.local_addr().unwrap();
    let oversize_task = tokio::spawn(async move {
        while let Ok((mut sock, _)) = oversize_listener.accept().await {
            tokio::spawn(async move {
                let mut buf = [0u8; 4096];
                let _ = sock.read(&mut buf).await;
                let _ = sock
                    .write_all(
                        b"HTTP/1.1 200 OK\r\nContent-Type: audio/mpeg\r\nContent-Length: 6000000\r\nConnection: close\r\n\r\n",
                    )
                    .await;
            });
        }
    });

    // 3. Mock H2 ROBIN upstream handling all hardening scenarios.
    let h2_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let h2_addr = h2_listener.local_addr().unwrap();
    let delete_calls = Arc::new(AtomicUsize::new(0));
    let veo_phase1_calls = Arc::new(AtomicUsize::new(0));
    let slow_started = Arc::new(Notify::new());
    let slow_release = Arc::new(Notify::new());

    let delete_srv = Arc::clone(&delete_calls);
    let veo_p1_srv = Arc::clone(&veo_phase1_calls);
    let slow_started_srv = Arc::clone(&slow_started);
    let slow_release_srv = Arc::clone(&slow_release);
    let music_url = format!("http://{oversize_addr}/big.mp3");

    let h2_task = tokio::spawn(async move {
        while let Ok((tcp, _)) = h2_listener.accept().await {
            let del = Arc::clone(&delete_srv);
            let vp1 = Arc::clone(&veo_p1_srv);
            let s_start = Arc::clone(&slow_started_srv);
            let s_rel = Arc::clone(&slow_release_srv);
            let m_url = music_url.clone();
            tokio::spawn(async move {
                let Ok(mut conn) = h2::server::handshake(tcp).await else {
                    return;
                };
                while let Some(Ok((req, mut respond))) = conn.accept().await {
                    let path = req.uri().path().to_string();
                    let del = Arc::clone(&del);
                    let vp1 = Arc::clone(&vp1);
                    let s_start = Arc::clone(&s_start);
                    let s_rel = Arc::clone(&s_rel);
                    let m_url = m_url.clone();
                    tokio::spawn(async move {
                        let mut body = req.into_body();
                        let mut raw = Vec::new();
                        while let Some(Ok(chunk)) = body.data().await {
                            let _ = body.flow_control().release_capacity(chunk.len());
                            raw.extend_from_slice(&chunk);
                        }
                        if path.ends_with("DeleteConversation") {
                            del.fetch_add(1, Ordering::SeqCst);
                            let resp = http::Response::builder()
                                .status(200)
                                .header("content-type", "application/grpc")
                                .body(())
                                .unwrap();
                            if let Ok(mut send) = respond.send_response(resp, false) {
                                let _ = send
                                    .send_data(Bytes::from(encode_grpc_frame(&[]).unwrap()), false);
                                let mut tr = HeaderMap::new();
                                tr.insert("grpc-status", HeaderValue::from_static("0"));
                                let _ = send.send_trailers(tr);
                            }
                            return;
                        }
                        let wire_text = String::from_utf8_lossy(&raw).into_owned();
                        let mut raw_copy = raw;
                        let frames = decode_grpc_frames(&mut raw_copy).unwrap_or_default();
                        assert_ne!(frames.len(), 0);

                        if wire_text.contains("HOLD_SLOT_FOR_SHUTDOWN") {
                            s_start.notify_one();
                            s_rel.notified().await;
                        }
                        if wire_text.contains("VEO_PHASE1_RST") {
                            vp1.fetch_add(1, Ordering::SeqCst);
                            let resp = http::Response::builder()
                                .status(200)
                                .header("content-type", "application/grpc")
                                .body(())
                                .unwrap();
                            if let Ok(mut send) = respond.send_response(resp, false) {
                                let _ = send.send_data(
                                    Bytes::from(build_veo_pending_frame("c_veo_rst_1")),
                                    false,
                                );
                                // Model upstream flushing Frame 1 before mid-stream HTTP/2 reset.
                                tokio::time::sleep(Duration::from_millis(40)).await;
                                send.send_reset(h2::Reason::INTERNAL_ERROR);
                            }
                            return;
                        }
                        let resp = http::Response::builder()
                            .status(200)
                            .header("content-type", "application/grpc")
                            .body(())
                            .unwrap();
                        if let Ok(mut send) = respond.send_response(resp, false) {
                            if wire_text.contains("OVERSIZE_MCP_MUSIC") {
                                let _ = send
                                    .send_data(Bytes::from(build_music_frame(&m_url, true)), false);
                            } else if wire_text.contains("VEO_NO_VIDEO_CHAT") {
                                let _ = send.send_data(
                                    Bytes::from(support::text_frame(
                                        "SECRET_MODEL_REFUSAL_TEXT_SHOULD_NOT_LEAK",
                                        Some(6),
                                        None,
                                    )),
                                    false,
                                );
                            } else if wire_text.contains("ANTHROPIC_PDF_ONLY") {
                                assert!(
                                    wire_text.contains("/contrib_service/ttl_1d/pdf_anthro_1")
                                        && wire_text.contains("application/pdf"),
                                    "PDF attachment must reach ProcessQuery wire"
                                );
                                let _ = send.send_data(
                                    Bytes::from(support::text_frame("PDF_OK", Some(1), None)),
                                    false,
                                );
                            } else {
                                let _ = send.send_data(
                                    Bytes::from(support::text_frame("OK", Some(1), None)),
                                    false,
                                );
                            }
                            let _ = send.send_data(Bytes::from(support::done_frame()), false);
                            let mut tr = HeaderMap::new();
                            tr.insert("grpc-status", HeaderValue::from_static("0"));
                            let _ = send.send_trailers(tr);
                        }
                    });
                }
            });
        }
    });

    // 4. Verify `/ready` returns 503 when ONLY confirmed Plus account exists (Neon default excluded).
    let plus_account = json!({
        "id": "acc_plus_only",
        "label": "Plus Only",
        "enabled": true,
        "status": "ready",
        "refreshToken": "rt_plus",
        "accessToken": "tok_plus",
        "expiresAt": 4_102_444_800_000i64,
        "subscription": {
            "source": "official",
            "provider": "google-robin",
            "rpc": "GetUserStatus",
            "status": "ok",
            "tier": "plus",
            "nativeTier": 4
        }
    });
    let tmp_plus = support::TempDir::new("http-hardening-plus");
    let (gw_plus, _) = support::make_gw(
        tmp_plus.path(),
        h2_addr,
        PoolPolicy::default(),
        &json!({}),
        vec![plus_account.clone()],
        EnvSnapshot::from_pairs([("NO_PROXY", "*")]),
    );
    let (ready_status_plus, _, ready_body_plus) =
        send_json_req(&gw_plus, "GET", "/ready", None, None).await;
    assert_eq!(ready_status_plus, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(ready_body_plus["ready"], json!(false));

    // With a confirmed Pro account added -> `/ready` becomes 200 OK.
    let (gw, api_key) = support::make_gw(
        tmp.path(),
        h2_addr,
        PoolPolicy::default(),
        &json!({
            "maxConcurrent": 1,
            "queueWaitMs": 5000,
            "queueMaxPending": 1,
            "timeoutMs": 15000,
            "mcpEnabled": true
        }),
        vec![
            plus_account,
            json!({
                "id": "acc_pro",
                "label": "Pro Account",
                "enabled": true,
                "status": "ready",
                "refreshToken": "rt_pro",
                "accessToken": "tok_pro",
                "expiresAt": 4_102_444_800_000i64,
                "subscription": {
                    "source": "official",
                    "provider": "google-robin",
                    "rpc": "GetUserStatus",
                    "status": "ok",
                    "tier": "pro",
                    "nativeTier": 2
                }
            }),
        ],
        EnvSnapshot::from_pairs([
            (
                "GATEWAY_SCOTTY_UPLOAD_URL",
                format!("http://{scotty_addr}/upload/").as_str(),
            ),
            ("NO_PROXY", "*"),
        ]),
    );
    let (ready_status_pro, _, ready_body_pro) =
        send_json_req(&gw, "GET", "/ready", None, None).await;
    assert_eq!(ready_status_pro, StatusCode::OK);
    assert_eq!(ready_body_pro["ready"], json!(true));

    // 5. Anthropic PDF-only message (no images) uploads via Scotty and reaches ProcessQuery.
    let pdf_b64 = STANDARD.encode(valid_pdf_bytes());
    let (anthro_st, _, anthro_body) = send_json_req(
        &gw,
        "POST",
        "/v1/messages",
        Some(&api_key),
        Some(json!({
            "model": "gemini-hydrogen",
            "max_tokens": 64,
            "messages": [{
                "role": "user",
                "content": [
                    {"type": "text", "text": "ANTHROPIC_PDF_ONLY"},
                    {"type": "document", "source": {
                        "type": "base64",
                        "media_type": "application/pdf",
                        "data": pdf_b64
                    }}
                ]
            }]
        })),
    )
    .await;
    assert_eq!(
        anthro_st,
        StatusCode::OK,
        "Anthropic PDF failed: {anthro_body}"
    );
    assert_eq!(anthro_body["content"][0]["text"], json!("PDF_OK"));
    assert_eq!(scotty_uploads.load(Ordering::SeqCst), 1);

    // 6. MCP initialize trims padded protocolVersion, omits gemini-auto, accepts output_path: null,
    //    and maps >5 MiB music to MCP_MUSIC_RESPONSE_TOO_LARGE pre-body.
    let (init_st, _, init_body) = send_json_req(
        &gw,
        "POST",
        "/mcp",
        Some(&api_key),
        Some(json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {"protocolVersion": "  2025-11-25  ", "clientInfo": {"name": "t", "version": "1"}}
        })),
    )
    .await;
    assert_eq!(init_st, StatusCode::OK);
    assert_eq!(init_body["result"]["protocolVersion"], json!("2025-11-25"));

    let (list_st, _, list_body) = send_json_req(
        &gw,
        "POST",
        "/mcp",
        Some(&api_key),
        Some(json!({"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}})),
    )
    .await;
    assert_eq!(list_st, StatusCode::OK);
    let ask_enum = list_body["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["name"] == "ask_gemini")
        .unwrap()["inputSchema"]["properties"]["model"]["enum"]
        .as_array()
        .unwrap();
    assert!(!ask_enum.iter().any(|v| v == "gemini-auto"));

    let (music_mcp_st, _, music_mcp_body) = send_json_req(
        &gw,
        "POST",
        "/mcp",
        Some(&api_key),
        Some(json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {
                "name": "gemini_generate_music",
                "arguments": {"prompt": "OVERSIZE_MCP_MUSIC", "output_path": null}
            }
        })),
    )
    .await;
    assert_eq!(music_mcp_st, StatusCode::OK);
    assert_eq!(music_mcp_body["result"]["isError"], json!(true));
    assert!(
        music_mcp_body["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("MCP_MUSIC_RESPONSE_TOO_LARGE"),
        "expected MCP_MUSIC_RESPONSE_TOO_LARGE: {music_mcp_body}"
    );

    // 7. Veo Phase-1 streaming failure after Frame 1 commits immediately (no retry) and cleans up.
    let (veo_rst_st, veo_rst_headers, veo_rst_body) = send_json_req(
        &gw,
        "POST",
        "/v1/videos/generations",
        Some(&api_key),
        Some(json!({"prompt": "VEO_PHASE1_RST"})),
    )
    .await;
    assert!(veo_rst_st.is_server_error(), "expected 5xx: {veo_rst_body}");
    assert_eq!(
        veo_rst_headers
            .get("x-should-retry")
            .and_then(|v| v.to_str().ok()),
        Some("false")
    );
    assert_eq!(veo_phase1_calls.load(Ordering::SeqCst), 1);
    assert_eq!(delete_calls.load(Ordering::SeqCst), 1);

    // 8. Veo plain-text refusal returns 502 VIDEO_GENERATION_NO_VIDEO without leaking chat text.
    let (veo_ref_st, _, veo_ref_body) = send_json_req(
        &gw,
        "POST",
        "/v1/videos/generations",
        Some(&api_key),
        Some(json!({"prompt": "VEO_NO_VIDEO_CHAT"})),
    )
    .await;
    assert_eq!(veo_ref_st, StatusCode::BAD_GATEWAY);
    assert_eq!(
        veo_ref_body["error"]["code"],
        json!("VIDEO_GENERATION_NO_VIDEO")
    );
    assert!(
        !veo_ref_body["error"]["message"]
            .as_str()
            .unwrap_or("")
            .contains("SECRET_MODEL_REFUSAL_TEXT_SHOULD_NOT_LEAK")
    );

    // 9. SERVER_SHUTDOWN wakes queued admission waiter immediately with 503 + Retry-After: 2.
    let gw1 = Arc::clone(&gw);
    let k1 = api_key.clone();
    let in_flight = tokio::spawn(async move {
        send_json_req(
            &gw1,
            "POST",
            "/v1/chat/completions",
            Some(&k1),
            Some(json!({
                "model": "gemini-hydrogen",
                "messages": [{"role": "user", "content": "HOLD_SLOT_FOR_SHUTDOWN"}]
            })),
        )
        .await
    });
    slow_started.notified().await;

    let spawn_q = || {
        let g = Arc::clone(&gw);
        let k = api_key.clone();
        tokio::spawn(async move {
            send_json_req(
                &g,
                "POST",
                "/v1/chat/completions",
                Some(&k),
                Some(json!({
                    "model": "gemini-hydrogen",
                    "messages": [{"role": "user", "content": "QUEUED_REQ"}]
                })),
            )
            .await
        })
    };
    let (mut q1, mut q2) = (spawn_q(), spawn_q());
    // With queueMaxPending=1, once one returns 429 the other is deterministically parked in queue.
    let (refused, queued) = tokio::select! {
        r = &mut q1 => (r.unwrap(), q2),
        r = &mut q2 => (r.unwrap(), q1),
    };
    assert_eq!(refused.0, StatusCode::TOO_MANY_REQUESTS);
    let started_q = Instant::now();
    gw.begin_shutdown();
    let (q_st, q_hdrs, q_body) = queued.await.unwrap();
    assert_eq!(q_st, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(q_body["error"]["code"], json!("SERVER_SHUTDOWN"));
    assert_eq!(
        q_hdrs.get("retry-after").and_then(|v| v.to_str().ok()),
        Some("2")
    );
    assert!(
        started_q.elapsed() < Duration::from_secs(2),
        "queued request must wake immediately on shutdown, not wait full 5s queueWaitMs"
    );

    slow_release.notify_one();
    let _ = in_flight.await;
    scotty_task.abort();
    oversize_task.abort();
    h2_task.abort();
}

#[tokio::test]
async fn login_pending_recovery_replace_and_cancel_regressions() {
    use gemini_gateway::gateway::pool::AccountPool;
    use gemini_gateway::gateway::provider::UpstreamEndpoints;
    use gemini_gateway::gateway::security::{AdminAuthMode, CookieSecurity, Security};
    use gemini_gateway::gateway::state::{OpenMode, StateStore};
    use gemini_gateway::wire::oauth::parse_oauth_profile_from_env;

    let tmp = support::TempDir::new("login-pending-recovery");
    let state_dir = tmp.path().join("state");
    let mut store = StateStore::open(&state_dir, None, OpenMode::CreateIfMissing).unwrap();
    store.runtime_oauth_profile = parse_oauth_profile_from_env(&EnvSnapshot::from_pairs([
        (
            "GATEWAY_OAUTH_CLIENT_ID",
            "123456-mockclient.apps.googleusercontent.com",
        ),
        ("GATEWAY_OAUTH_CLIENT_SECRET", "mock-client-secret"),
    ]))
    .unwrap();
    store.save().unwrap();

    // Mock OAuth token server that pauses on token exchange so we can prove `completing` flows
    // cannot be clobbered by `replace: true` or `DELETE /admin/api/accounts/login`.
    let token_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let token_addr = token_listener.local_addr().unwrap();
    let token_started = Arc::new(Notify::new());
    let token_release = Arc::new(Notify::new());
    let notify_started = Arc::clone(&token_started);
    let wait_release = Arc::clone(&token_release);
    let token_task = tokio::spawn(async move {
        if let Ok((mut sock, _)) = token_listener.accept().await {
            let mut buf = [0u8; 4096];
            let _ = sock.read(&mut buf).await;
            notify_started.notify_one();
            wait_release.notified().await;
            let body = r#"{"access_token":"tok_ok","refresh_token":"1//ref_ok","expires_in":3600}"#;
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = sock.write_all(resp.as_bytes()).await;
        }
    });

    let gw = Arc::new(GatewayApp::with_upstream(
        store,
        Security::new(AdminAuthMode::Disabled, CookieSecurity::PlainHttp),
        AccountPool::new(PoolPolicy::default()),
        UpstreamEndpoints {
            native_origin: "http://127.0.0.1:9".into(),
            token_endpoint: format!("http://{token_addr}/token"),
            allow_insecure_test_downloads: false,
        },
        "127.0.0.1".into(),
        47821,
        None,
        Vec::new(),
    ));

    let host = "127.0.0.1:47821";
    let origin = "http://127.0.0.1:47821";
    let loopback = Some(IpAddr::V4(Ipv4Addr::LOCALHOST));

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

    let call = |method: &'static str, uri: String, body: Option<Value>| {
        let mut req = Request::builder()
            .method(method)
            .uri(uri)
            .header("Host", host)
            .header("Origin", origin)
            .header("Cookie", &cookie)
            .header("X-CSRF-Token", &csrf);
        let payload = match body {
            Some(v) => {
                req = req.header("Content-Type", "application/json");
                Body::from(v.to_string())
            }
            None => Body::empty(),
        };
        gw.handle_with_remote(req.body(payload).unwrap(), loopback)
    };
    let read_json = |resp: axum::http::Response<Body>| async {
        let st = resp.status();
        let bytes = axum::body::to_bytes(resp.into_body(), 65536).await.unwrap();
        let val: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
        (st, val)
    };

    // 1. Start first pending login flow.
    let (st1, first_json) = read_json(
        call(
            "POST",
            "/admin/api/accounts/login".into(),
            Some(json!({ "label": "First" })),
        )
        .await,
    )
    .await;
    assert_eq!(st1, StatusCode::CREATED);
    let first_id = first_json["id"].as_str().unwrap().to_string();

    // 2. Default second login still returns 409 LOGIN_ALREADY_PENDING (A-008 preserved).
    let (st2, conflict_json) = read_json(
        call(
            "POST",
            "/admin/api/accounts/login".into(),
            Some(json!({ "label": "Second" })),
        )
        .await,
    )
    .await;
    assert_eq!(st2, StatusCode::CONFLICT);
    assert_eq!(conflict_json["error"]["code"], "LOGIN_ALREADY_PENDING");

    // 3. Starting with `replace: true` cancels the stale pending flow, marks the old flow
    //    `cancelled` for any polling tab, and creates a new pending flow.
    let (st3, replaced_json) = read_json(
        call(
            "POST",
            "/admin/api/accounts/login".into(),
            Some(json!({ "label": "Replacement", "replace": true })),
        )
        .await,
    )
    .await;
    assert_eq!(st3, StatusCode::CREATED);
    let second_id = replaced_json["id"].as_str().unwrap().to_string();
    assert_ne!(first_id, second_id);

    let (st_old, old_json) =
        read_json(call("GET", format!("/admin/api/accounts/login/{first_id}"), None).await).await;
    assert_eq!(st_old, StatusCode::OK);
    assert_eq!(old_json["status"], "cancelled");

    // 4. DELETE /admin/api/accounts/login clears pending flow without needing flowId.
    let (st4, cleared_json) =
        read_json(call("DELETE", "/admin/api/accounts/login".into(), None).await).await;
    assert_eq!(st4, StatusCode::OK);
    assert_eq!(cleared_json["cancelled"], 1);

    // 5. After clearing, a normal POST /admin/api/accounts/login succeeds.
    let (st5, third_json) = read_json(
        call(
            "POST",
            "/admin/api/accounts/login".into(),
            Some(json!({ "label": "Third" })),
        )
        .await,
    )
    .await;
    assert_eq!(st5, StatusCode::CREATED);
    let third_id = third_json["id"].as_str().unwrap().to_string();
    let third_cb = third_json["callbackUrl"].as_str().unwrap().to_string();
    let third_state = url::Url::parse(third_json["authUrl"].as_str().unwrap())
        .unwrap()
        .query_pairs()
        .find(|(k, _)| k == "state")
        .unwrap()
        .1
        .into_owned();

    // 6. While a flow is actively `completing`, neither replace nor DELETE may clobber it.
    let gw_cb = Arc::clone(&gw);
    let cookie_cb = cookie.clone();
    let csrf_cb = csrf.clone();
    let cb_task = tokio::spawn(async move {
        gw_cb
            .handle_with_remote(
                Request::builder()
                    .method("POST")
                    .uri(format!("/admin/api/accounts/login/{third_id}/callback"))
                    .header("Host", host)
                    .header("Origin", origin)
                    .header("Cookie", &cookie_cb)
                    .header("X-CSRF-Token", &csrf_cb)
                    .header("Content-Type", "application/json")
                    .body(Body::from(
                        json!({ "callbackUrl": format!("{third_cb}/?code=abc&state={third_state}") })
                            .to_string(),
                    ))
                    .unwrap(),
                loopback,
            )
            .await
    });
    token_started.notified().await;

    let (replace_status, _) = read_json(
        call(
            "POST",
            "/admin/api/accounts/login".into(),
            Some(json!({ "label": "Blocked", "replace": true })),
        )
        .await,
    )
    .await;
    assert_eq!(replace_status, StatusCode::CONFLICT);
    let (delete_status, _) =
        read_json(call("DELETE", "/admin/api/accounts/login".into(), None).await).await;
    assert_eq!(delete_status, StatusCode::CONFLICT);

    token_release.notify_one();
    assert_eq!(cb_task.await.unwrap().status(), StatusCode::OK);
    token_task.abort();

    // 7. Embedded admin JS handles LOGIN_ALREADY_PENDING with replace recovery + pagehide cleanup.
    let js_resp = gw
        .handle_with_remote(
            Request::builder()
                .method("GET")
                .uri("/admin/app.js")
                .header("Host", host)
                .body(Body::empty())
                .unwrap(),
            loopback,
        )
        .await;
    assert_eq!(js_resp.status(), StatusCode::OK);
    let js_text = String::from_utf8(
        axum::body::to_bytes(js_resp.into_body(), 512 * 1024)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    assert!(js_text.contains("Configure Google sign-in on the gateway"));
    assert!(js_text.contains("GATEWAY_OAUTH_CLIENT_ID"));
    assert!(js_text.contains("GATEWAY_OAUTH_CLIENT_SECRET"));
    assert!(js_text.contains("LOGIN_ALREADY_PENDING:"));
    assert!(js_text.contains("Cancel previous & start fresh"));
    assert!(js_text.contains("oauth-retry-replace"));
    assert!(js_text.contains("pagehide"));

    // 8. Main-screen Accept Terms surfaces, error recovery, and CSS tokens are embedded.
    assert!(js_text.contains("function accountTermsRequired("));
    assert!(js_text.contains("function termsActionBanner("));
    assert!(js_text.contains("function accountCardTermsView("));
    assert!(js_text.contains("NATIVE_TERMS_REQUIRED:"));
    assert!(js_text.contains("CLIENT_DISCONNECTED:"));
    assert!(js_text.contains("termsEvidence"));
    assert!(js_text.contains("function setSidebarCollapsed("));
    assert!(js_text.contains("gemini_sidebar_collapsed"));
    assert!(js_text.contains("nav-tooltip"));

    let css_resp = gw
        .handle_with_remote(
            Request::builder()
                .method("GET")
                .uri("/admin/styles.css")
                .header("Host", host)
                .body(Body::empty())
                .unwrap(),
            loopback,
        )
        .await;
    assert_eq!(css_resp.status(), StatusCode::OK);
    let css_text = String::from_utf8(
        axum::body::to_bytes(css_resp.into_body(), 512 * 1024)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    assert!(css_text.contains(".terms-page-banner"));
    assert!(css_text.contains(".account-terms-strip"));
    assert!(css_text.contains(".daily-account.is-terms-required"));
    assert!(css_text.contains("[data-sidebar-collapsed='true']"));
    assert!(css_text.contains(".nav-tooltip"));
}

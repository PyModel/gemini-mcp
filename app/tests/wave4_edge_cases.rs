#![cfg(test)]
//! Wave 4 edge-case regressions:
//! - Vertex `:streamGenerateContent?alt=sse` early tool-drift recovery (0 leaked garbage)
//! - Exhausted `BuiltinCodeExec` returning `502 TOOL_PROTOCOL_DRIFT` on both Vertex and Anthropic SSE
//! - Vertex `:streamGenerateContent?alt=sse` Scotty multimodal upload failover across candidates

use std::fs;
use std::net::{IpAddr, Ipv4Addr};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use axum::body::Body;
use axum::http::{HeaderMap, HeaderValue, Request, StatusCode};
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use bytes::Bytes;
use gemini_gateway::gateway::environment::EnvSnapshot;
use gemini_gateway::gateway::http::GatewayApp;
use gemini_gateway::gateway::pool::{AccountPool, PoolPolicy};
use gemini_gateway::gateway::provider::UpstreamEndpoints;
use gemini_gateway::gateway::security::{AdminAuthMode, CookieSecurity, Security};
use gemini_gateway::gateway::state::{OpenMode, StateStore, random_hex};
use gemini_gateway::wire::protobuf::{length_delimited, varint_field};
use gemini_gateway::wire::robin::encode_grpc_frame;
use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

struct TempDir(PathBuf);

impl TempDir {
    fn new(prefix: &str) -> Self {
        let base = std::env::temp_dir()
            .canonicalize()
            .unwrap_or_else(|_| std::env::temp_dir());
        Self(base.join(format!("gemini-w4e-{prefix}-{}", random_hex(8))))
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

fn text_frame(text: &str, mode: u64) -> Vec<u8> {
    let disp = length_delimited(1, text.as_bytes()).unwrap();
    let mut model = length_delimited(1, b"resp_w4e").unwrap();
    model.extend_from_slice(&length_delimited(2, &disp).unwrap());
    let mut client = length_delimited(1, &model).unwrap();
    client.extend_from_slice(&varint_field(9, 1).unwrap());
    client.extend_from_slice(&varint_field(41, mode).unwrap());
    let outer = length_delimited(1003, &length_delimited(1, &client).unwrap()).unwrap();
    encode_grpc_frame(&outer).unwrap()
}

fn extract_nonce(prompt: &str) -> Option<String> {
    let (_, rest) = prompt.split_once("<gmc_call_")?;
    let (nonce, _) = rest.split_once('>')?;
    Some(nonce.to_string())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn vertex_and_anthropic_streaming_drift_exhaustion_and_vertex_upload_failover() {
    let vtx_drift_n = Arc::new(AtomicUsize::new(0));
    let vtx_drift_srv = Arc::clone(&vtx_drift_n);

    // Mock Scotty server: fails (502) for `tok_u1` and succeeds for `tok_u2` to prove upload failover!
    let scotty_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let scotty_addr = scotty_listener.local_addr().unwrap();
    let scotty_task = tokio::spawn(async move {
        while let Ok((mut sock, _)) = scotty_listener.accept().await {
            tokio::spawn(async move {
                let mut buf = vec![0u8; 65_536];
                let n = sock.read(&mut buf).await.unwrap_or(0);
                let head = String::from_utf8_lossy(&buf[..n]).into_owned();
                let resp = if head.contains("Bearer tok_u1") {
                    "HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                        .to_string()
                } else if head.starts_with("POST /upload/ ") {
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nX-Goog-Upload-URL: http://{scotty_addr}/upload/sess_ok\r\nConnection: close\r\n\r\n"
                    )
                } else {
                    let body = "/contrib_service/ttl_1d/blob_vtx_fo";
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    )
                };
                let _ = sock.write_all(resp.as_bytes()).await;
            });
        }
    });

    let h2_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let h2_addr = h2_listener.local_addr().unwrap();
    let h2_task = tokio::spawn(async move {
        while let Ok((tcp, _)) = h2_listener.accept().await {
            let vd_c = Arc::clone(&vtx_drift_srv);
            tokio::spawn(async move {
                let Ok(mut conn) = h2::server::handshake(tcp).await else {
                    return;
                };
                while let Some(Ok((req, mut respond))) = conn.accept().await {
                    let vd_n = Arc::clone(&vd_c);
                    tokio::spawn(async move {
                        let mut bs = req.into_body();
                        let mut raw = Vec::new();
                        while let Some(Ok(c)) = bs.data().await {
                            let _ = bs.flow_control().release_capacity(c.len());
                            raw.extend_from_slice(&c);
                        }
                        let prompt = String::from_utf8_lossy(&raw).into_owned();
                        let nonce = extract_nonce(&prompt).unwrap_or_default();
                        let reply = if prompt.contains("VTX_DRIFT_RECOVER") {
                            let step = vd_n.fetch_add(1, Ordering::SeqCst);
                            if step == 0 {
                                "Running shell.\n```bash?code_reference\nls\n```".to_string()
                            } else if step == 1 {
                                "I have 0 remaining tool calls in the tool budget.".to_string()
                            } else {
                                assert!(prompt.contains("[Tool Protocol Correction]"));
                                format!(
                                    "Recovered cleanly.\n<gmc_call_{nonce}>{{\"name\":\"read_file\",\"arguments\":{{\"path\":\"Cargo.toml\"}}}}</gmc_call_{nonce}>"
                                )
                            }
                        } else if prompt.contains("ALWAYS_CODE_EXEC") {
                            "Trying sandbox.\n```python?code_reference\nprint(1)\n```".to_string()
                        } else {
                            "Upload failover succeeded".to_string()
                        };
                        let resp = http::Response::builder()
                            .status(200)
                            .header("content-type", "application/grpc")
                            .body(())
                            .unwrap();
                        let Ok(mut send) = respond.send_response(resp, false) else {
                            return;
                        };
                        let _ = send.send_data(Bytes::from(text_frame(&reply, 3)), false);
                        let mut trailers = HeaderMap::new();
                        trailers.insert("grpc-status", HeaderValue::from_static("0"));
                        let _ = send.send_trailers(trailers);
                    });
                }
            });
        }
    });

    let tmp = TempDir::new("drift-fo");
    let mut store =
        StateStore::open(&tmp.path().join("state"), None, OpenMode::CreateIfMissing).unwrap();
    let api_key = store.create_key("w4b").unwrap()["key"]
        .as_str()
        .unwrap()
        .to_string();
    store.data.accounts.push(json!({
        "id": "acct_u1",
        "label": "U1",
        "enabled": true,
        "priority": 1,
        "refreshToken": "rt1",
        "accessToken": "tok_u1",
        "subscription": { "source": "official", "status": "ok", "tier": "ultra_neon" }
    }));
    store.data.accounts.push(json!({
        "id": "acct_u2",
        "label": "U2",
        "enabled": true,
        "priority": 2,
        "refreshToken": "rt2",
        "accessToken": "tok_u2",
        "subscription": { "source": "official", "status": "ok", "tier": "ultra_neon" }
    }));
    store.save().unwrap();

    let mut gw = GatewayApp::with_upstream(
        store,
        Security::new(AdminAuthMode::Disabled, CookieSecurity::PlainHttp),
        AccountPool::new(PoolPolicy {
            allow_failover: true,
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
    );
    gw.env = EnvSnapshot::from_pairs([
        (
            "GATEWAY_SCOTTY_UPLOAD_URL",
            format!("http://{scotty_addr}/upload/").as_str(),
        ),
        ("NO_PROXY", "*"),
    ]);
    let gw = Arc::new(gw);
    let host = "127.0.0.1:47821";
    let lo = Some(IpAddr::V4(Ipv4Addr::LOCALHOST));

    // 1. Vertex streaming drift recovery: 3 attempts, 0 garbage leaked, clean functionCall
    let vtx_rec = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1beta/models/gemini-4-neon:streamGenerateContent?alt=sse")
                .header("Host", host)
                .header("x-goog-api-key", &api_key)
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "contents": [{ "role": "user", "parts": [{ "text": "VTX_DRIFT_RECOVER" }] }],
                        "tools": [{
                            "functionDeclarations": [{
                                "name": "read_file",
                                "parameters": { "type": "OBJECT", "properties": { "path": { "type": "STRING" } }, "required": ["path"] }
                            }]
                        }]
                    })
                    .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(vtx_rec.status(), StatusCode::OK);
    let vtx_sse = String::from_utf8(
        axum::body::to_bytes(vtx_rec.into_body(), 65536)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    assert_eq!(vtx_drift_n.load(Ordering::SeqCst), 3);
    assert!(!vtx_sse.contains("code_reference"));
    assert!(!vtx_sse.contains("0 remaining tool calls"));
    assert!(vtx_sse.contains("Recovered cleanly."));
    assert!(vtx_sse.contains("\"name\":\"read_file\""));

    // 2. Persistent BuiltinCodeExec after 2 retries emits 502 TOOL_PROTOCOL_DRIFT on Vertex AND Anthropic SSE
    let vtx_fail = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1beta/models/gemini-4-neon:streamGenerateContent?alt=sse")
                .header("Host", host)
                .header("x-goog-api-key", &api_key)
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "contents": [{ "role": "user", "parts": [{ "text": "ALWAYS_CODE_EXEC" }] }],
                        "tools": [{
                            "functionDeclarations": [{
                                "name": "read_file",
                                "parameters": { "type": "OBJECT", "properties": { "path": { "type": "STRING" } } }
                            }]
                        }]
                    })
                    .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    let vtx_fail_txt = String::from_utf8(
        axum::body::to_bytes(vtx_fail.into_body(), 32768)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    assert!(vtx_fail_txt.contains("TOOL_PROTOCOL_DRIFT"));
    assert!(vtx_fail_txt.contains("\"code\":502"));

    let anth_fail = gw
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
                        "stream": true,
                        "tools": [{
                            "name": "read_file",
                            "input_schema": { "type": "object", "properties": { "path": { "type": "string" } } }
                        }],
                        "messages": [{ "role": "user", "content": "ALWAYS_CODE_EXEC" }]
                    })
                    .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    let anth_fail_txt = String::from_utf8(
        axum::body::to_bytes(anth_fail.into_body(), 32768)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    assert!(anth_fail_txt.contains("event: error"));
    assert!(anth_fail_txt.contains("TOOL_PROTOCOL_DRIFT"));

    // 3. Vertex SSE Scotty upload failover: acct_u1 fails upload (502) -> fails over to acct_u2 (200, attempts=2)
    let mut valid_png = b"\x89PNG\r\n\x1a\n".to_vec();
    for (kind, data) in [
        (b"IHDR", &[0u8, 0, 0, 1, 0, 0, 0, 1, 8, 2, 0, 0, 0][..]),
        (
            b"IDAT",
            &[0x78, 0x9c, 0x63, 0x00, 0x01, 0x00, 0x00, 0x05, 0x00, 0x01][..],
        ),
        (b"IEND", &[][..]),
    ] {
        valid_png.extend_from_slice(&u32::try_from(data.len()).unwrap().to_be_bytes());
        let s = valid_png.len();
        valid_png.extend_from_slice(kind);
        valid_png.extend_from_slice(data);
        let crc = gemini_gateway::openai::media_validate::crc32(&valid_png[s..]);
        valid_png.extend_from_slice(&crc.to_be_bytes());
    }
    let png_b64 = STANDARD.encode(&valid_png);
    let vtx_fo = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1beta/models/gemini-4-neon:streamGenerateContent?alt=sse")
                .header("Host", host)
                .header("x-goog-api-key", &api_key)
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "contents": [{
                            "role": "user",
                            "parts": [
                                { "text": "Inspect upload" },
                                { "inlineData": { "mimeType": "image/png", "data": png_b64 } }
                            ]
                        }]
                    })
                    .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(vtx_fo.status(), StatusCode::OK);
    assert_eq!(
        vtx_fo.headers().get("x-gemini-provider-attempts").unwrap(),
        "2"
    );
    let vtx_fo_txt = String::from_utf8(
        axum::body::to_bytes(vtx_fo.into_body(), 32768)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    assert!(vtx_fo_txt.contains("Upload failover succeeded"));

    h2_task.abort();
    scotty_task.abort();
}

async fn accept_terms_via_admin(
    gw_ref: &GatewayApp,
    host: &str,
    cookie_ref: &str,
    csrf_ref: &str,
    lo: Option<IpAddr>,
) -> StatusCode {
    let req = Request::builder()
        .method("POST")
        .uri("/admin/api/accounts/acct_terms/terms/accept")
        .header("Host", host)
        .header("Origin", "http://127.0.0.1:47821")
        .header("Cookie", cookie_ref)
        .header("X-CSRF-Token", csrf_ref)
        .header("Content-Type", "application/json")
        .body(Body::from(json!({ "confirmed": true }).to_string()))
        .unwrap();
    gw_ref.handle_with_remote(req, lo).await.status()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn grpc_status_9_terms_required_fails_over_and_deprioritizes_until_accepted() {
    let seen = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let seen_srv = Arc::clone(&seen);
    let h2_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let h2_addr = h2_listener.local_addr().unwrap();
    let h2_task = tokio::spawn(async move {
        while let Ok((tcp, _)) = h2_listener.accept().await {
            let seen_c = Arc::clone(&seen_srv);
            tokio::spawn(async move {
                let Ok(mut conn) = h2::server::handshake(tcp).await else {
                    return;
                };
                while let Some(Ok((req, mut respond))) = conn.accept().await {
                    let seen_n = Arc::clone(&seen_c);
                    tokio::spawn(async move {
                        let req_path = req.uri().path().to_string();
                        let auth = req
                            .headers()
                            .get("authorization")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("")
                            .to_string();
                        if !req_path.contains("TermsOfService") {
                            seen_n.lock().unwrap().push(auth.clone());
                        }
                        let mut bs = req.into_body();
                        while let Some(Ok(c)) = bs.data().await {
                            let _ = bs.flow_control().release_capacity(c.len());
                        }
                        let resp = http::Response::builder()
                            .status(200)
                            .header("content-type", "application/grpc")
                            .body(())
                            .unwrap();
                        let Ok(mut send) = respond.send_response(resp, false) else {
                            return;
                        };
                        let mut trailers = HeaderMap::new();
                        if req_path.ends_with("GetTermsOfServiceVersion") {
                            let mut payload = varint_field(1, 100).unwrap();
                            payload.extend_from_slice(&varint_field(2, 42).unwrap());
                            let _ = send.send_data(
                                Bytes::from(encode_grpc_frame(&payload).unwrap()),
                                false,
                            );
                            trailers.insert("grpc-status", HeaderValue::from_static("0"));
                        } else if req_path.ends_with("AcceptTermsOfService") {
                            let _ =
                                send.send_data(Bytes::from(encode_grpc_frame(&[]).unwrap()), false);
                            trailers.insert("grpc-status", HeaderValue::from_static("0"));
                        } else if auth.contains("tok_terms_needed") {
                            trailers.insert("grpc-status", HeaderValue::from_static("9"));
                            trailers.insert(
                                "grpc-message",
                                HeaderValue::from_static(
                                    "Before proceeding, please accept our terms of service.",
                                ),
                            );
                        } else {
                            let _ = send.send_data(
                                Bytes::from(text_frame("Served by healthy peer", 3)),
                                false,
                            );
                            trailers.insert("grpc-status", HeaderValue::from_static("0"));
                        }
                        let _ = send.send_trailers(trailers);
                    });
                }
            });
        }
    });

    let tmp = TempDir::new("terms-failover");
    let state_dir = tmp.path().join("state");
    let mut store = StateStore::open(&state_dir, None, OpenMode::CreateIfMissing).unwrap();
    let api_key = store.create_key("pool").unwrap()["key"]
        .as_str()
        .unwrap()
        .to_string();
    store.data.accounts.push(json!({
        "id": "acct_terms",
        "label": "Needs Terms",
        "enabled": true,
        "priority": 1,
        "refreshToken": "rt_t",
        "accessToken": "tok_terms_needed",
        "subscription": { "source": "official", "status": "ok", "tier": "ultra_neon" }
    }));
    store.data.accounts.push(json!({
        "id": "acct_healthy",
        "label": "Healthy Peer",
        "enabled": true,
        "priority": 2,
        "refreshToken": "rt_h",
        "accessToken": "tok_healthy",
        "subscription": { "source": "official", "status": "ok", "tier": "ultra_neon" }
    }));
    store.save().unwrap();

    let gw = Arc::new(GatewayApp::with_upstream(
        store,
        Security::new(AdminAuthMode::Disabled, CookieSecurity::PlainHttp),
        AccountPool::new(PoolPolicy {
            allow_failover: true,
            ..Default::default()
        }),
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

    // Turn 1: acct_terms hits grpc-status: 9 (terms) -> fails over to acct_healthy (200, attempts=2, failovers=1)
    let r1 = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/chat/completions")
                .header("Host", host)
                .header("Authorization", format!("Bearer {api_key}"))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({ "model": "gemini-neon", "messages": [{ "role": "user", "content": "hi" }] })
                        .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(r1.status(), StatusCode::OK);
    assert_eq!(r1.headers().get("x-gemini-provider-attempts").unwrap(), "2");
    assert_eq!(r1.headers().get("x-gemini-failover-count").unwrap(), "1");

    // Turn 2: acct_terms is now marked terms.status="error" + cooled -> routes straight to acct_healthy (attempts=1)!
    let r2 = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/chat/completions")
                .header("Host", host)
                .header("Authorization", format!("Bearer {api_key}"))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({ "model": "gemini-neon", "messages": [{ "role": "user", "content": "hi2" }] })
                        .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(r2.status(), StatusCode::OK);
    assert_eq!(r2.headers().get("x-gemini-provider-attempts").unwrap(), "1");
    assert_eq!(seen.lock().unwrap().len(), 3);

    // Persisted state shows terms.status == "error" with exact Google message & grpcStatus 9
    let disk = StateStore::open(&state_dir, None, OpenMode::OpenExisting).unwrap();
    let t_acc = disk
        .data
        .accounts
        .iter()
        .find(|a| a["id"] == "acct_terms")
        .unwrap();
    assert_eq!(t_acc["terms"]["status"], json!("error"));
    assert_eq!(t_acc["terms"]["evidence"]["grpcStatus"], json!(9));
    assert!(
        t_acc["terms"]["evidence"]["upstreamMessage"]
            .as_str()
            .unwrap()
            .contains("terms of service")
    );
    assert!(t_acc["cooldownUntil"].as_u64().unwrap() > 0);

    // Admin `/terms/accept` clears terms error & cooldown cleanly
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
    let sj: serde_json::Value =
        serde_json::from_slice(&axum::body::to_bytes(sess.into_body(), 16384).await.unwrap())
            .unwrap();
    let csrf = sj["csrf"].as_str().unwrap();
    let accept = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/admin/api/accounts/acct_terms/terms/accept")
                .header("Host", host)
                .header("Origin", "http://127.0.0.1:47821")
                .header("Cookie", &cookie)
                .header("X-CSRF-Token", csrf)
                .header("Content-Type", "application/json")
                .body(Body::from(json!({ "confirmed": true }).to_string()))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(accept.status(), StatusCode::OK);
    let disk2 = StateStore::open(&state_dir, None, OpenMode::OpenExisting).unwrap();
    let t_acc2 = disk2
        .data
        .accounts
        .iter()
        .find(|a| a["id"] == "acct_terms")
        .unwrap();
    assert_eq!(t_acc2["terms"]["status"], json!("accepted"));
    assert!(t_acc2.get("cooldownUntil").is_none());

    // After terms cleared, streaming pre-first-token gRPC trailer failover works seamlessly
    // across OpenAI Chat SSE, Anthropic Messages SSE, and Vertex SSE!

    // 1. OpenAI Chat SSE trailer failover
    let sse_chat = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/chat/completions")
                .header("Host", host)
                .header("Authorization", format!("Bearer {api_key}"))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({ "model": "gemini-neon", "stream": true, "messages": [{ "role": "user", "content": "sse1" }] })
                        .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(sse_chat.status(), StatusCode::OK);
    let chat_bytes = axum::body::to_bytes(sse_chat.into_body(), 128 * 1024)
        .await
        .unwrap();
    let chat_txt = String::from_utf8_lossy(&chat_bytes);
    assert!(
        chat_txt.contains("Served by healthy peer") && chat_txt.contains("data: [DONE]"),
        "expected clean OpenAI SSE failover, got: {chat_txt}"
    );

    // 2. Anthropic Messages SSE trailer failover (reset terms first so acct_terms is tried first again)
    assert_eq!(
        accept_terms_via_admin(&gw, host, &cookie, csrf, lo).await,
        StatusCode::OK
    );
    let sse_anth = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/messages")
                .header("Host", host)
                .header("x-api-key", &api_key)
                .header("anthropic-version", "2023-06-01")
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({ "model": "gemini-neon", "max_tokens": 64, "stream": true, "messages": [{ "role": "user", "content": "sse2" }] })
                        .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(sse_anth.status(), StatusCode::OK);
    let anth_bytes = axum::body::to_bytes(sse_anth.into_body(), 128 * 1024)
        .await
        .unwrap();
    let anth_txt = String::from_utf8_lossy(&anth_bytes);
    assert!(
        anth_txt.contains("Served by healthy peer") && anth_txt.contains("event: message_stop"),
        "expected clean Anthropic SSE failover, got: {anth_txt}"
    );

    // 3. Vertex SSE trailer failover
    assert_eq!(
        accept_terms_via_admin(&gw, host, &cookie, csrf, lo).await,
        StatusCode::OK
    );
    let sse_vtx = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1beta/models/gemini-neon:streamGenerateContent?alt=sse")
                .header("Host", host)
                .header("x-goog-api-key", &api_key)
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({ "contents": [{ "role": "user", "parts": [{ "text": "sse3" }] }] })
                        .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(sse_vtx.status(), StatusCode::OK);
    let vtx_bytes = axum::body::to_bytes(sse_vtx.into_body(), 128 * 1024)
        .await
        .unwrap();
    let vtx_txt = String::from_utf8_lossy(&vtx_bytes);
    assert!(
        vtx_txt.contains("Served by healthy peer") && vtx_txt.contains("\"finishReason\":\"STOP\""),
        "expected clean Vertex SSE failover, got: {vtx_txt}"
    );

    h2_task.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_equal_priority_accounts_spread_in_flight_load() {
    let first_entered = Arc::new(tokio::sync::Notify::new());
    let release_first = Arc::new(tokio::sync::Notify::new());
    let seen_tokens = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));

    let first_entered_srv = Arc::clone(&first_entered);
    let release_first_srv = Arc::clone(&release_first);
    let seen_srv = Arc::clone(&seen_tokens);

    let h2_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let h2_addr = h2_listener.local_addr().unwrap();
    let h2_task = tokio::spawn(async move {
        while let Ok((tcp, _)) = h2_listener.accept().await {
            let fe = Arc::clone(&first_entered_srv);
            let rf = Arc::clone(&release_first_srv);
            let st = Arc::clone(&seen_srv);
            tokio::spawn(async move {
                let Ok(mut conn) = h2::server::handshake(tcp).await else {
                    return;
                };
                while let Some(Ok((req, mut respond))) = conn.accept().await {
                    let fe2 = Arc::clone(&fe);
                    let rf2 = Arc::clone(&rf);
                    let st2 = Arc::clone(&st);
                    tokio::spawn(async move {
                        let auth = req
                            .headers()
                            .get("authorization")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("")
                            .to_string();
                        let mut bs = req.into_body();
                        while let Some(Ok(c)) = bs.data().await {
                            let _ = bs.flow_control().release_capacity(c.len());
                        }
                        let is_first = {
                            let mut guard = st2.lock().unwrap();
                            guard.push(auth.clone());
                            guard.len() == 1
                        };
                        if is_first {
                            fe2.notify_one();
                            rf2.notified().await;
                        } else {
                            rf2.notify_one();
                        }
                        let resp = http::Response::builder()
                            .status(200)
                            .header("content-type", "application/grpc")
                            .body(())
                            .unwrap();
                        if let Ok(mut send) = respond.send_response(resp, false) {
                            let _ = send.send_data(
                                Bytes::from(text_frame(&format!("ok:{auth}"), 3)),
                                false,
                            );
                            let mut trailers = HeaderMap::new();
                            trailers.insert("grpc-status", HeaderValue::from_static("0"));
                            let _ = send.send_trailers(trailers);
                        }
                    });
                }
            });
        }
    });

    let tmp = TempDir::new("concurrent-pool");
    let state_dir = tmp.path().join("state");
    let mut store = StateStore::open(&state_dir, None, OpenMode::CreateIfMissing).unwrap();
    let api_key = store.create_key("pool").unwrap()["key"]
        .as_str()
        .unwrap()
        .to_string();
    store.data.accounts.push(json!({
        "id": "acct_a",
        "label": "Account A",
        "enabled": true,
        "refreshToken": "rt_a",
        "accessToken": "tok_a",
        "subscription": { "source": "official", "status": "ok", "tier": "ultra_neon" }
    }));
    store.data.accounts.push(json!({
        "id": "acct_b",
        "label": "Account B",
        "enabled": true,
        "refreshToken": "rt_b",
        "accessToken": "tok_b",
        "subscription": { "source": "official", "status": "ok", "tier": "ultra_neon" }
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

    let gw1 = Arc::clone(&gw);
    let key1 = api_key.clone();
    let task1 = tokio::spawn(async move {
        gw1.handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/chat/completions")
                .header("Host", host)
                .header("Authorization", format!("Bearer {key1}"))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({ "model": "gemini-neon", "messages": [{ "role": "user", "content": "req1" }] })
                        .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await
    });

    // Wait until Request 1 is actively in flight on acct_a.
    first_entered.notified().await;
    assert_eq!(gw.pool.in_flight_count("acct_a"), 1);
    assert_eq!(gw.pool.in_flight_count("acct_b"), 0);

    // Fire Request 2 concurrently: must automatically select idle acct_b instead of piling onto acct_a!
    let r2 = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/chat/completions")
                .header("Host", host)
                .header("Authorization", format!("Bearer {api_key}"))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({ "model": "gemini-neon", "messages": [{ "role": "user", "content": "req2" }] })
                        .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    let r1 = task1.await.unwrap();
    assert_eq!(r1.status(), StatusCode::OK);
    assert_eq!(r2.status(), StatusCode::OK);

    let tokens = seen_tokens.lock().unwrap().clone();
    assert_eq!(tokens, vec!["Bearer tok_a", "Bearer tok_b"]);
    assert_eq!(gw.pool.in_flight_count("acct_a"), 0);
    assert_eq!(gw.pool.in_flight_count("acct_b"), 0);

    h2_task.abort();
}

#[tokio::test]
async fn successful_turn_promotes_unknown_terms_to_upstream_verified_and_terms_fault_is_actionable()
{
    let fault = gemini_gateway::gateway::error::GatewayFault::new("NATIVE_TERMS_REQUIRED", 403)
        .with_public_message("Before proceeding, please accept our terms of service.");
    let payload = fault.to_error_payload();
    assert_eq!(payload["error"]["code"], json!("NATIVE_TERMS_REQUIRED"));
    assert_eq!(payload["error"]["retryable"], json!(false));
    let msg = payload["error"]["message"].as_str().unwrap();
    assert!(
        msg.contains("Accept terms") && msg.contains("terms of service"),
        "expected actionable terms guidance + upstream message, got: {msg}"
    );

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
                        while let Some(Ok(c)) = body.data().await {
                            let _ = body.flow_control().release_capacity(c.len());
                        }
                        let resp = axum::http::Response::builder()
                            .status(200)
                            .header("content-type", "application/grpc")
                            .body(())
                            .unwrap();
                        let Ok(mut send) = respond.send_response(resp, false) else {
                            return;
                        };
                        let out = text_frame("Verified response", 3);
                        let _ = send.send_data(Bytes::from(out), false);
                        let mut tr = HeaderMap::new();
                        tr.insert("grpc-status", HeaderValue::from_static("0"));
                        let _ = send.send_trailers(tr);
                    });
                }
            });
        }
    });

    let tmp = TempDir::new("unknown-terms-promote");
    let state_dir = tmp.path().to_path_buf();
    let mut store = StateStore::open(&state_dir, None, OpenMode::CreateIfMissing).unwrap();
    store.ensure_initialized().unwrap();
    let created = store.create_key("terms-promote-key").unwrap();
    let api_key = created["key"].as_str().unwrap().to_string();
    store.data.accounts.push(json!({
        "id": "acct_unknown_terms",
        "label": "Unknown Terms",
        "enabled": true,
        "refreshToken": "rt_u",
        "accessToken": "tok_u"
    }));
    store.save().unwrap();

    let gw = GatewayApp::with_upstream(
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
    let resp = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/chat/completions")
                .header("Host", "127.0.0.1:47821")
                .header("Authorization", format!("Bearer {api_key}"))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({ "model": "gemini-neon", "messages": [{ "role": "user", "content": "hi" }] })
                        .to_string(),
                ))
                .unwrap(),
            Some(IpAddr::V4(Ipv4Addr::LOCALHOST)),
        )
        .await;
    assert_eq!(resp.status(), StatusCode::OK);

    let disk = StateStore::open(&state_dir, None, OpenMode::OpenExisting).unwrap();
    let acc = disk
        .data
        .accounts
        .iter()
        .find(|a| a["id"] == "acct_unknown_terms")
        .unwrap();
    assert_eq!(acc["terms"]["status"], json!("accepted"));
    assert_eq!(acc["terms"]["source"], json!("upstream_verified"));

    h2_task.abort();
}

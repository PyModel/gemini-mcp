#![cfg(test)]
//! Wave 1 regression suite (Part 1): ROBIN output verification, multi-window `GetUsageInfo`,
//! OAuth refresh rotation / `invalid_scope` / 64-account cap, native tool `stateEnum`,
//! login LRU eviction, HTTP body timeout & in-flight cap, and idle-gated H2 PING.

mod support;

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;

use axum::body::Body;
use bytes::Bytes;
use futures_core::Stream;
use gemini_gateway::gateway::accounts::{AccountManager, complete_login_flow_remote};
use gemini_gateway::gateway::environment::EnvSnapshot;
use gemini_gateway::gateway::http::GatewayApp;
use gemini_gateway::gateway::native_tool_diag::{NativeToolMode, NativeToolTurnTracker};
use gemini_gateway::gateway::pool::{AccountPool, PoolPolicy};
use gemini_gateway::gateway::provider::UpstreamEndpoints;
use gemini_gateway::gateway::security::{AdminAuthMode, CookieSecurity, Security};
use gemini_gateway::gateway::state::{OpenMode, StateStore};
use gemini_gateway::wire::oauth::{OAuthProfile, default_oauth_scopes};
use gemini_gateway::wire::protobuf::{length_delimited, varint_field};
use gemini_gateway::wire::robin::{decode_usage_info, encode_grpc_frame};
use gemini_gateway::wire::transport::{H2Keepalive, open_h2_stream};
use http::{HeaderMap, HeaderValue, Request};
use serde_json::{Value, json};
use support::{TempDir, done_frame, make_gw, text_frame};
use tokio::net::TcpListener;

type FrameHandler = Arc<dyn Fn(usize, &[u8]) -> Vec<Vec<u8>> + Send + Sync>;
type OAuthHandler = Arc<dyn Fn(usize, &str) -> (u16, String) + Send + Sync>;

async fn spawn_scripted_h2(handler: FrameHandler) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    tokio::spawn(async move {
        loop {
            let Ok((sock, _)) = listener.accept().await else {
                break;
            };
            let h = Arc::clone(&handler);
            let c = Arc::clone(&calls);
            tokio::spawn(async move {
                let Ok(mut conn) = h2::server::handshake(sock).await else {
                    return;
                };
                while let Some(Ok((req, mut respond))) = conn.accept().await {
                    let h = Arc::clone(&h);
                    let idx = c.fetch_add(1, Ordering::SeqCst);
                    tokio::spawn(async move {
                        let mut body = req.into_body();
                        let mut req_bytes = Vec::new();
                        while let Some(Ok(chunk)) = body.data().await {
                            let _ = body.flow_control().release_capacity(chunk.len());
                            req_bytes.extend_from_slice(&chunk);
                        }
                        let frames = h(idx, &req_bytes);
                        let resp = http::Response::builder()
                            .status(200)
                            .header("content-type", "application/grpc")
                            .body(())
                            .unwrap();
                        let Ok(mut send) = respond.send_response(resp, false) else {
                            return;
                        };
                        for frame in frames {
                            if send.send_data(Bytes::from(frame), false).is_err() {
                                return;
                            }
                        }
                        let mut trailers = HeaderMap::new();
                        trailers.insert("grpc-status", HeaderValue::from_static("0"));
                        let _ = send.send_trailers(trailers);
                    });
                }
            });
        }
    });
    addr
}

async fn spawn_mock_oauth(handler: OAuthHandler) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                break;
            };
            let h = Arc::clone(&handler);
            let idx = calls.fetch_add(1, Ordering::SeqCst);
            tokio::spawn(async move {
                use tokio::io::{AsyncReadExt, AsyncWriteExt};
                const MAX_REQ_BYTES: usize = 64 * 1024;
                let mut raw = Vec::new();
                let mut chunk = [0u8; 2048];
                let mut header_end: Option<usize> = None;
                let mut content_len: usize = 0;
                while raw.len() < MAX_REQ_BYTES {
                    let n = sock.read(&mut chunk).await.unwrap_or(0);
                    if n == 0 {
                        break;
                    }
                    let take = n.min(MAX_REQ_BYTES - raw.len());
                    raw.extend_from_slice(&chunk[..take]);
                    if header_end.is_none()
                        && let Some(pos) = raw.windows(4).position(|w| w == b"\r\n\r\n")
                    {
                        let end = pos + 4;
                        header_end = Some(end);
                        let hdrs = String::from_utf8_lossy(&raw[..end]);
                        for line in hdrs.lines() {
                            if let Some((k, v)) = line.split_once(':')
                                && k.trim().eq_ignore_ascii_case("content-length")
                                && let Ok(len) = v.trim().parse::<usize>()
                            {
                                content_len = len;
                            }
                        }
                    }
                    if let Some(end) = header_end
                        && raw.len().saturating_sub(end) >= content_len
                    {
                        break;
                    }
                }
                let req_str = String::from_utf8_lossy(&raw).to_string();
                let (status, body) = h(idx, &req_str);
                let resp = format!(
                    "HTTP/1.1 {status} OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            });
        }
    });
    addr
}

fn custom_client_frame(client_fields: &[u8]) -> Vec<u8> {
    let outer = length_delimited(1003, &length_delimited(1, client_fields).unwrap()).unwrap();
    encode_grpc_frame(&outer).unwrap()
}

fn account_json(id: &str, token: &str) -> Value {
    json!({
        "id": id,
        "label": id,
        "enabled": true,
        "status": "ready",
        "refreshToken": format!("rt_{id}"),
        "accessToken": token,
        "priority": 1,
        "subscription": { "source": "official", "tier": "ultra_neon" }
    })
}

async fn post_json(
    gw: &GatewayApp,
    api_key: &str,
    uri: &str,
    body: &Value,
) -> (u16, HeaderMap, Value) {
    let req = Request::builder()
        .method("POST")
        .uri(uri)
        .header("Host", "127.0.0.1:47821")
        .header("Authorization", format!("Bearer {api_key}"))
        .header("Content-Type", "application/json")
        .body(Body::from(body.to_string()))
        .unwrap();
    let resp = gw
        .handle_with_remote(req, Some(IpAddr::V4(Ipv4Addr::LOCALHOST)))
        .await;
    let status = resp.status().as_u16();
    let headers = resp.headers().clone();
    let bytes = axum::body::to_bytes(resp.into_body(), 4 * 1024 * 1024)
        .await
        .unwrap();
    let parsed = serde_json::from_slice::<Value>(&bytes).unwrap_or(Value::Null);
    (status, headers, parsed)
}

struct PendingStream;
impl Stream for PendingStream {
    type Item = Result<Bytes, std::io::Error>;
    fn poll_next(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Poll::Pending
    }
}

#[tokio::test]
async fn wave1_output_verification_refusal_attribution_fallback_and_thoughts() {
    let dir = TempDir::new("w1-verify");
    let scenario = Arc::new(AtomicUsize::new(0));
    let sc = Arc::clone(&scenario);
    let h2_calls = Arc::new(AtomicUsize::new(0));
    let hc = Arc::clone(&h2_calls);

    let h2_addr = spawn_scripted_h2(Arc::new(move |_idx, _req| {
        hc.fetch_add(1, Ordering::SeqCst);
        match sc.load(Ordering::SeqCst) {
            0 => {
                let display = length_delimited(1, b"ok").unwrap();
                let mut m = length_delimited(1, b"rc_fb").unwrap();
                m.extend_from_slice(&length_delimited(2, &display).unwrap());
                let mut c = length_delimited(1, &m).unwrap();
                c.extend_from_slice(&varint_field(11, 1).unwrap());
                c.extend_from_slice(&varint_field(41, 3).unwrap());
                vec![custom_client_frame(&c), done_frame()]
            }
            1 => vec![text_frame("hello", Some(1), None), done_frame()],
            2 => {
                let display = length_delimited(1, b"hello").unwrap();
                let mut m = length_delimited(1, b"rc_attr").unwrap();
                m.extend_from_slice(&length_delimited(2, &display).unwrap());
                let mut c = length_delimited(1, &m).unwrap();
                c.extend_from_slice(&length_delimited(30, b"Generated by Gemini Hydrogen").unwrap());
                c.extend_from_slice(&varint_field(41, 3).unwrap());
                vec![custom_client_frame(&c), done_frame()]
            }
            3 => {
                let display = length_delimited(1, b"hello").unwrap();
                let mut m = length_delimited(1, b"rc_dup").unwrap();
                m.extend_from_slice(&length_delimited(2, &display).unwrap());
                let mut c = length_delimited(1, &m).unwrap();
                c.extend_from_slice(&length_delimited(30, b"Neon A").unwrap());
                c.extend_from_slice(&length_delimited(30, b"Neon B").unwrap());
                vec![custom_client_frame(&c), done_frame()]
            }
            4 => {
                let mut c = length_delimited(13, b"safety").unwrap();
                c.extend_from_slice(&varint_field(41, 3).unwrap());
                vec![custom_client_frame(&c), done_frame()]
            }
            5 => vec![
                text_frame(
                    "I'm on it. Responses with Deep Think can take some time, so check back in a bit. https://googleusercontent.com/agentic_processing_chip/12345",
                    Some(3),
                    None,
                ),
                done_frame(),
            ],
            // 6: ModelResponse.12 thought summary (nested f12.f1.f1) + cross-frame attribution update
            _ => {
                let mut early = length_delimited(30, b"Routing...").unwrap();
                early.extend_from_slice(&varint_field(41, 0).unwrap());
                let display = length_delimited(1, b"final answer").unwrap();
                let inner_thought = length_delimited(1, b"deep step 1").unwrap();
                let f12 = length_delimited(1, &inner_thought).unwrap();
                let mut m = length_delimited(1, b"rc_th12").unwrap();
                m.extend_from_slice(&length_delimited(2, &display).unwrap());
                m.extend_from_slice(&length_delimited(12, &f12).unwrap());
                let mut c = length_delimited(1, &m).unwrap();
                c.extend_from_slice(&length_delimited(30, b"Generated by Gemini Neon").unwrap());
                c.extend_from_slice(&varint_field(41, 3).unwrap());
                vec![
                    custom_client_frame(&early),
                    custom_client_frame(&c),
                    done_frame(),
                ]
            }
        }
    }))
    .await;

    let (gw, api_key) = make_gw(
        dir.path(),
        h2_addr,
        PoolPolicy {
            allow_failover: true,
            ..PoolPolicy::default()
        },
        &json!({}),
        vec![account_json("a1", "tok1"), account_json("a2", "tok2")],
        EnvSnapshot::default(),
    );
    let req_neon = json!({"model": "gemini-neon", "messages": [{"role": "user", "content": "hi"}]});

    scenario.store(0, Ordering::SeqCst);
    let (st, _, body) = post_json(&gw, &api_key, "/v1/chat/completions", &req_neon).await;
    assert_eq!(st, 502);
    assert_eq!(body["error"]["code"], json!("MODEL_DOWNGRADE_REJECTED"));

    scenario.store(1, Ordering::SeqCst);
    let (st, _, body) = post_json(
        &gw,
        &api_key,
        "/v1/chat/completions",
        &json!({"model": "gemini-flash-lite", "messages": [{"role": "user", "content": "hi"}]}),
    )
    .await;
    assert_eq!(st, 502);
    assert_eq!(body["error"]["code"], json!("MODEL_DOWNGRADE_REJECTED"));

    scenario.store(2, Ordering::SeqCst);
    let (st, _, body) = post_json(&gw, &api_key, "/v1/chat/completions", &req_neon).await;
    assert_eq!(st, 502);
    assert_eq!(body["error"]["code"], json!("MODEL_DOWNGRADE_REJECTED"));

    scenario.store(3, Ordering::SeqCst);
    let (st, _, body) = post_json(&gw, &api_key, "/v1/chat/completions", &req_neon).await;
    assert_eq!(st, 502);
    assert_eq!(body["error"]["code"], json!("INVALID_NATIVE_RESPONSE"));

    scenario.store(4, Ordering::SeqCst);
    h2_calls.store(0, Ordering::SeqCst);
    let (st, _, body) = post_json(&gw, &api_key, "/v1/chat/completions", &req_neon).await;
    assert_eq!(st, 422);
    assert_eq!(body["error"]["code"], json!("NATIVE_RESPONSE_REFUSED"));
    assert_eq!(h2_calls.load(Ordering::SeqCst), 1);

    scenario.store(5, Ordering::SeqCst);
    h2_calls.store(0, Ordering::SeqCst);
    let (st, _, body) = post_json(&gw, &api_key, "/v1/chat/completions", &req_neon).await;
    assert_eq!(st, 422);
    assert_eq!(
        body["error"]["code"],
        json!("NATIVE_ASYNC_RESPONSE_UNSUPPORTED")
    );
    assert_eq!(h2_calls.load(Ordering::SeqCst), 1);

    scenario.store(6, Ordering::SeqCst);
    let (st, _, body) = post_json(&gw, &api_key, "/v1/chat/completions", &req_neon).await;
    assert_eq!(st, 200);
    assert_eq!(
        body["choices"][0]["message"]["reasoning_content"],
        json!("deep step 1")
    );
}

#[test]
fn wave1_decode_usage_info_extracts_all_sibling_windows_and_rejects_gt_one() {
    fn float_field(num: u32, val: f32) -> Vec<u8> {
        let mut out = vec![u8::try_from((num << 3) | 5).unwrap()];
        out.extend_from_slice(&val.to_le_bytes());
        out
    }
    let mut w1 = length_delimited(3, b"Current usage").unwrap();
    w1.extend_from_slice(&float_field(2, 0.25));
    let mut w2 = length_delimited(3, b"Weekly limit").unwrap();
    w2.extend_from_slice(&float_field(2, 0.6));
    let mut group = length_delimited(2, &w1).unwrap();
    group.extend_from_slice(&length_delimited(2, &w2).unwrap());
    let root = length_delimited(3, &group).unwrap();

    let decoded = decode_usage_info(&root).unwrap();
    assert_eq!(decoded.rows.len(), 2);
    assert_eq!(decoded.rows[0].label, "Current usage");
    assert_eq!(decoded.rows[1].label, "Weekly limit");

    let mut bad_w = length_delimited(3, b"Current usage").unwrap();
    bad_w.extend_from_slice(&float_field(2, 1.5));
    let bad_root = length_delimited(3, &length_delimited(2, &bad_w).unwrap()).unwrap();
    assert!(decode_usage_info(&bad_root).is_err());
}

#[tokio::test]
async fn wave1_oauth_rotation_persists_invalid_scope_non_revoking_and_64_cap() {
    let dir = TempDir::new("w1-oauth");
    let mode = Arc::new(AtomicUsize::new(0));
    let m_oauth = Arc::clone(&mode);
    let oauth_addr = spawn_mock_oauth(Arc::new(move |_idx, req| {
        if m_oauth.load(Ordering::SeqCst) == 0 {
            if req.contains("rt_initial") {
                (
                    200,
                    r#"{"access_token":"tok_new","refresh_token":"rt_rotated_v2","expires_in":3600}"#
                        .to_string(),
                )
            } else {
                (400, r#"{"error":"invalid_grant"}"#.to_string())
            }
        } else {
            (400, r#"{"error":"invalid_scope"}"#.to_string())
        }
    }))
    .await;

    let h2_addr = spawn_scripted_h2(Arc::new(|_, _| {
        vec![text_frame("rotated ok", Some(3), None), done_frame()]
    }))
    .await;

    let mut store = StateStore::open(
        &dir.path().join("state"),
        Some("adminpass123456"),
        OpenMode::CreateIfMissing,
    )
    .unwrap();
    let api_key = store.create_key("k").unwrap()["key"]
        .as_str()
        .unwrap()
        .to_string();
    store.data.accounts = vec![json!({
        "id": "rot1",
        "label": "rot1",
        "enabled": true,
        "status": "ready",
        "refreshToken": "rt_initial",
        "priority": 1,
        "subscription": { "source": "official", "tier": "ultra_neon" }
    })];
    store.runtime_oauth_profile = Some(OAuthProfile {
        context: 2,
        enable_fst: true,
        client_id: "cid".into(),
        client_secret: "csec".into(),
        scopes: default_oauth_scopes(),
    });
    store.save().unwrap();

    let gw = GatewayApp::with_upstream(
        store,
        Security::new(AdminAuthMode::Disabled, CookieSecurity::PlainHttp),
        AccountPool::new(PoolPolicy::default()),
        UpstreamEndpoints {
            native_origin: format!("http://{h2_addr}"),
            token_endpoint: format!("http://{oauth_addr}/token"),
            allow_insecure_test_downloads: true,
        },
        "127.0.0.1".into(),
        47821,
        None,
        Vec::new(),
    );

    let (st, _, _) = post_json(
        &gw,
        &api_key,
        "/v1/chat/completions",
        &json!({"model": "gemini-neon", "messages": [{"role": "user", "content": "hi"}]}),
    )
    .await;
    assert_eq!(st, 200);
    let reloaded =
        StateStore::open(&dir.path().join("state"), None, OpenMode::OpenExisting).unwrap();
    assert_eq!(
        reloaded.data.accounts[0]["refreshToken"],
        json!("rt_rotated_v2")
    );

    // invalid_scope returns 502 OAUTH_REFRESH_FAILED and does NOT mark auth_error
    mode.store(1, Ordering::SeqCst);
    let dir2 = TempDir::new("w1-scope");
    let mut store2 = StateStore::open(
        &dir2.path().join("state"),
        Some("adminpass123456"),
        OpenMode::CreateIfMissing,
    )
    .unwrap();
    let api_key2 = store2.create_key("k").unwrap()["key"]
        .as_str()
        .unwrap()
        .to_string();
    store2.data.accounts = vec![json!({
        "id": "sc1",
        "label": "sc1",
        "enabled": true,
        "status": "ready",
        "refreshToken": "rt_scope",
        "priority": 1
    })];
    store2.runtime_oauth_profile = Some(OAuthProfile {
        context: 2,
        enable_fst: true,
        client_id: "cid".into(),
        client_secret: "csec".into(),
        scopes: default_oauth_scopes(),
    });
    store2.save().unwrap();
    let gw2 = GatewayApp::with_upstream(
        store2,
        Security::new(AdminAuthMode::Disabled, CookieSecurity::PlainHttp),
        AccountPool::new(PoolPolicy::default()),
        UpstreamEndpoints {
            native_origin: format!("http://{h2_addr}"),
            token_endpoint: format!("http://{oauth_addr}/token"),
            allow_insecure_test_downloads: true,
        },
        "127.0.0.1".into(),
        47821,
        None,
        Vec::new(),
    );
    let (st, _, body) = post_json(
        &gw2,
        &api_key2,
        "/v1/chat/completions",
        &json!({"model": "gemini-neon", "messages": [{"role": "user", "content": "hi"}]}),
    )
    .await;
    assert_eq!(st, 502);
    assert_eq!(body["error"]["code"], json!("OAUTH_REFRESH_FAILED"));
    let reloaded2 =
        StateStore::open(&dir2.path().join("state"), None, OpenMode::OpenExisting).unwrap();
    assert_ne!(reloaded2.data.accounts[0]["status"], json!("auth_error"));

    // 64-account cap enforced even when identity == None
    let dir3 = TempDir::new("w1-cap64");
    let token_addr = spawn_mock_oauth(Arc::new(|_, _| {
        (
            200,
            r#"{"access_token":"tok_ok","refresh_token":"rt_65","expires_in":3600}"#.to_string(),
        )
    }))
    .await;
    let mut store3 = StateStore::open(
        &dir3.path().join("state"),
        Some("adminpass123456"),
        OpenMode::CreateIfMissing,
    )
    .unwrap();
    store3.runtime_oauth_profile = Some(OAuthProfile {
        context: 2,
        enable_fst: true,
        client_id: "cid".into(),
        client_secret: "csec".into(),
        scopes: default_oauth_scopes(),
    });
    for i in 0..64 {
        store3
            .data
            .accounts
            .push(account_json(&format!("u{i}"), "t"));
    }
    store3.save().unwrap();
    let store_mu = std::sync::Mutex::new(store3);
    let mut mgr = AccountManager::new("127.0.0.1".into(), 0, format!("http://{token_addr}/token"));
    let flow = {
        let s = store_mu.lock().unwrap();
        mgr.begin_login(&s, Some("acc65"), None, Some(12345), false)
            .unwrap()
    };
    let flow_id = flow.id.clone();
    let callback_url = format!("http://localhost:12345/?code=code_65&state={}", flow.state);
    let accts_mu = std::sync::Mutex::new(mgr);
    let err = complete_login_flow_remote(
        &store_mu,
        &accts_mu,
        &flow_id,
        &callback_url,
        &EnvSnapshot::default(),
        false,
    )
    .await
    .unwrap_err();
    assert_eq!(err.code, "ACCOUNT_LIMIT");
    assert_eq!(err.status, 409);
}

#[test]
fn wave1_native_tool_diag_state_enum_on_tool_fields_and_sticky_foreign() {
    let make_status_frame =
        |tool_id: &[u8], inner_f3: Option<Vec<u8>>, outer_f3: Option<Vec<u8>>| {
            let mut tool_fields = length_delimited(1, tool_id).unwrap();
            if let Some(f3) = inner_f3 {
                tool_fields.extend_from_slice(&f3);
            }
            let mut sub = length_delimited(2, &tool_fields).unwrap();
            if let Some(of3) = outer_f3 {
                sub.extend_from_slice(&of3);
            }
            let client = length_delimited(8, &sub).unwrap();
            length_delimited(1003, &length_delimited(1, &client).unwrap()).unwrap()
        };

    let mut ok_tracker = NativeToolTurnTracker::new(NativeToolMode::Google);
    ok_tracker.observe_frame(&make_status_frame(
        b"google",
        Some(varint_field(3, 1).unwrap()),
        Some(length_delimited(3, b"ignored-outer").unwrap()),
    ));
    ok_tracker
        .verify_and_build_annotations("answer", "gemini-neon", 2, Some(2), Some(3))
        .unwrap();

    let mut bad_tracker = NativeToolTurnTracker::new(NativeToolMode::Google);
    bad_tracker.observe_frame(&make_status_frame(
        b"google",
        Some(length_delimited(3, b"not-varint").unwrap()),
        None,
    ));
    let err = bad_tracker
        .verify_and_build_annotations("answer", "gemini-neon", 2, Some(2), Some(3))
        .unwrap_err();
    assert_eq!(err.code, "UNSUPPORTED_NATIVE_TOOL_REPORT");

    let mut sticky = NativeToolTurnTracker::new(NativeToolMode::Google);
    sticky.observe_frame(&make_status_frame(b"foreign_tool", None, None));
    sticky.observe_frame(&make_status_frame(
        b"google",
        Some(varint_field(3, 1).unwrap()),
        None,
    ));
    let err = sticky
        .verify_and_build_annotations("answer", "gemini-neon", 2, Some(2), Some(3))
        .unwrap_err();
    assert_eq!(err.code, "UNSUPPORTED_NATIVE_TOOL_REPORT");
}

#[tokio::test]
async fn wave1_security_lru_http_body_bounds_and_idle_h2_ping() {
    // 1. Login attempt LRU eviction at 1,024 IPs (no global 429 DoS)
    let mut sec = Security::new(AdminAuthMode::Required, CookieSecurity::PlainHttp);
    for i in 0..1024 {
        sec.begin_login_attempt(&format!("10.0.{}.{}", i / 256, i % 256))
            .unwrap();
    }
    sec.begin_login_attempt("10.1.0.1").unwrap();

    // 2. Stalled HTTP body -> 408 REQUEST_TIMEOUT; aggregate body cap -> 429 GATEWAY_BUSY
    let dir = TempDir::new("w1-http-bounds");
    let mut store = StateStore::open(
        &dir.path().join("state"),
        Some("adminpass123456"),
        OpenMode::CreateIfMissing,
    )
    .unwrap();
    let api_key = store.create_key("k").unwrap()["key"]
        .as_str()
        .unwrap()
        .to_string();
    store.save().unwrap();
    let mut gw = GatewayApp::with_upstream(
        store,
        Security::new(AdminAuthMode::Disabled, CookieSecurity::PlainHttp),
        AccountPool::new(PoolPolicy::default()),
        UpstreamEndpoints::default(),
        "127.0.0.1".into(),
        47821,
        None,
        Vec::new(),
    );
    gw.set_body_limits_for_test(Duration::from_millis(60), 32);

    let stalled_req = Request::builder()
        .method("POST")
        .uri("/v1/chat/completions")
        .header("Host", "127.0.0.1:47821")
        .header("Authorization", format!("Bearer {api_key}"))
        .header("Content-Type", "application/json")
        .body(Body::from_stream(PendingStream))
        .unwrap();
    let resp = gw
        .handle_with_remote(stalled_req, Some(IpAddr::V4(Ipv4Addr::LOCALHOST)))
        .await;
    assert_eq!(resp.status().as_u16(), 408);

    // Aggregate in-flight body cap (32 bytes) rejects a 64-byte payload with 429 GATEWAY_BUSY
    let big_req = Request::builder()
        .method("POST")
        .uri("/v1/chat/completions")
        .header("Host", "127.0.0.1:47821")
        .header("Authorization", format!("Bearer {api_key}"))
        .header("Content-Type", "application/json")
        .body(Body::from(format!(
            "{{\"model\":\"gemini-neon\",\"messages\":[{{\"role\":\"user\",\"content\":\"{}\"}}]}}",
            "x".repeat(64)
        )))
        .unwrap();
    let resp = gw
        .handle_with_remote(big_req, Some(IpAddr::V4(Ipv4Addr::LOCALHOST)))
        .await;
    assert_eq!(resp.status().as_u16(), 429);

    // 3. GATEWAY_HTTP2_PING_INTERVAL_MS parsing & validation
    assert_eq!(
        H2Keepalive::from_env(&EnvSnapshot::from_pairs([(
            "GATEWAY_HTTP2_PING_INTERVAL_MS",
            "0"
        )]))
        .unwrap()
        .ping_interval,
        Duration::ZERO
    );
    assert_eq!(
        H2Keepalive::from_env(&EnvSnapshot::from_pairs([(
            "GATEWAY_HTTP2_PING_INTERVAL_MS",
            "5000"
        )]))
        .unwrap()
        .ping_interval,
        Duration::from_secs(5)
    );
    for bad in ["500", "300001", "abc"] {
        let env = EnvSnapshot::from_pairs([("GATEWAY_HTTP2_PING_INTERVAL_MS", bad)]);
        assert_eq!(
            H2Keepalive::from_env(&env).unwrap_err().code,
            "INVALID_HTTP2_PING_INTERVAL",
            "{bad}"
        );
    }

    // 4. Invalid env rejected by open_h2_stream immediately
    let bad_env = EnvSnapshot::from_pairs([("GATEWAY_HTTP2_PING_INTERVAL_MS", "500")]);
    let err = open_h2_stream(
        &url::Url::parse("http://127.0.0.1:1/test").unwrap(),
        HeaderMap::new(),
        Bytes::new(),
        Duration::from_secs(1),
        H2Keepalive::default(),
        &bad_env,
    )
    .await
    .unwrap_err();
    assert_eq!(err.code, "INVALID_HTTP2_PING_INTERVAL");
}

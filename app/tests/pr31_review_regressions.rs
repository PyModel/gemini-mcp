#![cfg(test)]
//! Regression tests for PR #31 `CodeRabbit` review findings.

mod support;

use std::fmt::Write as _;

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::routing::get;
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use bytes::Bytes;
use futures_core::Stream;
use gemini_gateway::gateway::account_meta::accept_account_terms_live;
use gemini_gateway::gateway::accounts::AccountManager;
use gemini_gateway::gateway::environment::EnvSnapshot;
use gemini_gateway::gateway::http::{GatewayApp, LimitedListener};
use gemini_gateway::gateway::pool::PoolPolicy;
use gemini_gateway::gateway::provider::UpstreamEndpoints;
use gemini_gateway::gateway::state::{OpenMode, StateStore};
use gemini_gateway::openai::media_validate::crc32;
use gemini_gateway::wire::oauth::{OAuthProfile, default_oauth_scopes};
use gemini_gateway::wire::protobuf::varint_field;
use gemini_gateway::wire::robin::encode_grpc_frame;
use http::{HeaderMap, HeaderValue, Request};
use serde_json::{Value, json};
use support::{TempDir, done_frame, make_gw, text_frame};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot};

struct RxStream(mpsc::Receiver<Result<Bytes, std::io::Error>>);

impl Stream for RxStream {
    type Item = Result<Bytes, std::io::Error>;
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.0.poll_recv(cx)
    }
}

enum Action {
    Complete(Vec<Vec<u8>>),
    DropAfter(Vec<Vec<u8>>),
    ResetBeforeHeaders,
    DrainOverflow(Vec<Vec<u8>>),
}

type Script = Arc<dyn Fn(usize, &[u8]) -> Action + Send + Sync>;

async fn spawn_h2(script: Script) -> (SocketAddr, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_bg = Arc::clone(&calls);
    tokio::spawn(async move {
        while let Ok((sock, _)) = listener.accept().await {
            let script = Arc::clone(&script);
            let calls_bg = Arc::clone(&calls_bg);
            tokio::spawn(async move {
                let Ok(mut conn) = h2::server::handshake(sock).await else {
                    return;
                };
                let (kill_tx, mut kill_rx) = oneshot::channel::<()>();
                let kill_tx = Arc::new(Mutex::new(Some(kill_tx)));
                loop {
                    tokio::select! {
                        _ = &mut kill_rx => { drop(conn); return; }
                        accepted = conn.accept() => {
                            let Some(Ok((req, mut respond))) = accepted else { return; };
                            let idx = calls_bg.fetch_add(1, Ordering::SeqCst);
                            let script = Arc::clone(&script);
                            let kill_tx = Arc::clone(&kill_tx);
                            tokio::spawn(async move {
                                let mut body = req.into_body();
                                let mut req_bytes = Vec::new();
                                while let Some(Ok(chunk)) = body.data().await {
                                    let _ = body.flow_control().release_capacity(chunk.len());
                                    req_bytes.extend_from_slice(&chunk);
                                }
                                let action = script(idx, &req_bytes);
                                if matches!(action, Action::ResetBeforeHeaders) {
                                    if let Some(tx) = kill_tx.lock().unwrap().take() {
                                        let _ = tx.send(());
                                    }
                                    return;
                                }
                                let resp = http::Response::builder()
                                    .status(200)
                                    .header("content-type", "application/grpc")
                                    .body(())
                                    .unwrap();
                                let Ok(mut send) = respond.send_response(resp, false) else {
                                    return;
                                };
                                match action {
                                    Action::Complete(frames) => {
                                        for f in frames {
                                            if send.send_data(Bytes::from(f), false).is_err() {
                                                return;
                                            }
                                        }
                                        let mut tr = HeaderMap::new();
                                        tr.insert("grpc-status", HeaderValue::from_static("0"));
                                        let _ = send.send_trailers(tr);
                                    }
                                    Action::DropAfter(frames) => {
                                        for f in frames {
                                            if send.send_data(Bytes::from(f), false).is_err() {
                                                break;
                                            }
                                        }
                                        tokio::time::sleep(Duration::from_millis(25)).await;
                                        if let Some(tx) = kill_tx.lock().unwrap().take() {
                                            let _ = tx.send(());
                                        }
                                    }
                                    Action::DrainOverflow(frames) => {
                                        for f in frames {
                                            let _ = send.send_data(Bytes::from(f), false);
                                        }
                                        let _ = send.send_data(Bytes::from(vec![0x42u8; 300 * 1024]), false);
                                        tokio::time::sleep(Duration::from_millis(50)).await;
                                    }
                                    Action::ResetBeforeHeaders => {}
                                }
                            });
                        }
                    }
                }
            });
        }
    });
    (addr, calls)
}

fn single_account(id: &str, token: &str) -> Vec<Value> {
    vec![json!({
        "id": id,
        "label": id,
        "enabled": true,
        "status": "ready",
        "refreshToken": format!("rt_{id}"),
        "accessToken": token,
        "priority": 1,
        "subscription": { "source": "official", "tier": "ultra_neon" }
    })]
}

async fn post_raw(
    gw: &GatewayApp,
    api_key: &str,
    path: &str,
    body: &Value,
) -> (u16, HeaderMap, String) {
    let req = Request::builder()
        .method("POST")
        .uri(path)
        .header("host", "127.0.0.1:47821")
        .header("authorization", format!("Bearer {api_key}"))
        .header("content-type", "application/json")
        .body(Body::from(serde_json::to_vec(body).unwrap()))
        .unwrap();
    let resp = gw.handle(req).await;
    let st = resp.status().as_u16();
    let hdrs = resp.headers().clone();
    let bytes = axum::body::to_bytes(resp.into_body(), 4 * 1024 * 1024)
        .await
        .unwrap();
    (st, hdrs, String::from_utf8_lossy(&bytes).into_owned())
}

fn minimal_png_1x1() -> Vec<u8> {
    fn chunk(out: &mut Vec<u8>, tag: [u8; 4], data: &[u8]) {
        out.extend_from_slice(&u32::try_from(data.len()).unwrap().to_be_bytes());
        let start = out.len();
        out.extend_from_slice(&tag);
        out.extend_from_slice(data);
        out.extend_from_slice(&crc32(&out[start..]).to_be_bytes());
    }
    let mut out = b"\x89PNG\r\n\x1a\n".to_vec();
    chunk(&mut out, *b"IHDR", &[0, 0, 0, 1, 0, 0, 0, 1, 8, 2, 0, 0, 0]);
    chunk(&mut out, *b"IDAT", &[0x78, 0x9c, 0x63, 0, 1, 0, 0, 5, 0, 1]);
    chunk(&mut out, *b"IEND", &[]);
    out
}

#[tokio::test]
async fn pr31_terms_accept_flushes_rotated_refresh_token_on_success() {
    let dir = TempDir::new("pr31-terms-rot");
    let oauth_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let oauth_addr = oauth_listener.local_addr().unwrap();
    tokio::spawn(async move {
        if let Ok((mut sock, _)) = oauth_listener.accept().await {
            let mut buf = [0u8; 4096];
            let _ = sock.read(&mut buf).await;
            let body =
                r#"{"access_token":"at_new","refresh_token":"rt_rotated_terms","expires_in":3600}"#;
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = sock.write_all(resp.as_bytes()).await;
        }
    });
    let (h2_addr, _) = spawn_h2(Arc::new(|idx, _| {
        if idx == 0 {
            let ver = varint_field(2, 1).unwrap();
            Action::Complete(vec![encode_grpc_frame(&ver).unwrap()])
        } else {
            Action::Complete(vec![encode_grpc_frame(&[]).unwrap()])
        }
    }))
    .await;

    let state_dir = dir.path().join("state");
    let mut store = StateStore::open(&state_dir, None, OpenMode::CreateIfMissing).unwrap();
    store.runtime_oauth_profile = Some(OAuthProfile {
        context: 2,
        enable_fst: true,
        client_id: "cid".into(),
        client_secret: "csec".into(),
        scopes: default_oauth_scopes(),
    });
    store.data.accounts = vec![json!({
        "id": "acc_1",
        "label": "a1",
        "enabled": true,
        "status": "ready",
        "refreshToken": "rt_old_terms",
        "priority": 1
    })];
    store.save().unwrap();
    let token_ep = format!("http://{oauth_addr}/token");
    let store_mu = Arc::new(Mutex::new(store));
    let accounts_mu = Arc::new(Mutex::new(AccountManager::new(
        "127.0.0.1".into(),
        0,
        token_ep.clone(),
    )));
    let endpoints = UpstreamEndpoints {
        native_origin: format!("http://{h2_addr}"),
        token_endpoint: token_ep,
        allow_insecure_test_downloads: true,
    };
    let receipt = accept_account_terms_live(
        &store_mu,
        &accounts_mu,
        &endpoints,
        &EnvSnapshot::default(),
        "acc_1",
    )
    .await
    .unwrap();
    assert_eq!(receipt["source"], json!("google_robin"));

    let reloaded = StateStore::open(&state_dir, None, OpenMode::OpenExisting).unwrap();
    assert_eq!(
        reloaded.data.accounts[0]["refreshToken"],
        json!("rt_rotated_terms")
    );
}

#[test]
fn pr31_rotation_generation_binding_and_failed_save_retention() {
    let dir = TempDir::new("pr31-rot-gen");
    let state_dir = dir.path().join("state");
    let mut store = StateStore::open(&state_dir, None, OpenMode::CreateIfMissing).unwrap();
    store.data.accounts = vec![json!({
        "id": "acc_1",
        "label": "a1",
        "enabled": true,
        "status": "ready",
        "refreshToken": "rt_orig",
        "priority": 1
    })];
    store.save().unwrap();

    let mut mgr = AccountManager::new("127.0.0.1".into(), 0, "http://127.0.0.1:1/t".into());
    let gen0 = mgr.credential_generation("acc_1");
    mgr.record_rotated_refresh_token("acc_1".into(), gen0, "rt_orig".into(), "rt_r1".into());
    assert_eq!(mgr.latest_refresh_token("acc_1", "rt_orig"), "rt_r1");

    // Simulate failed save by pointing store.file at a directory; staged R1 must stay in RAM.
    let saved_file = store.file.clone();
    store.file = dir.path().to_path_buf();
    assert!(
        mgr.flush_rotated_refresh_token(&mut store, "acc_1")
            .is_err()
    );
    assert_eq!(mgr.latest_refresh_token("acc_1", "rt_orig"), "rt_r1");

    // Restore valid path and flush: R1 now persists cleanly.
    store.file = saved_file;
    assert_eq!(
        mgr.flush_rotated_refresh_token(&mut store, "acc_1")
            .unwrap()
            .as_deref(),
        Some("rt_r1")
    );
    assert_eq!(store.data.accounts[0]["refreshToken"], json!("rt_r1"));

    // Stage R2, then simulate an out-of-band reconnect writing R3; flush must not roll back R3.
    mgr.record_rotated_refresh_token("acc_1".into(), gen0, "rt_r1".into(), "rt_r2".into());
    store.data.accounts[0]["refreshToken"] = json!("rt_reconnected");
    store.save().unwrap();
    assert_eq!(
        mgr.flush_rotated_refresh_token(&mut store, "acc_1")
            .unwrap(),
        None
    );
    assert_eq!(
        store.data.accounts[0]["refreshToken"],
        json!("rt_reconnected")
    );
}

#[tokio::test]
async fn pr31_unary_retained_partial_whitespace_reject_and_drain_limit() {
    let dir = TempDir::new("pr31-unary-part");
    let scenario = Arc::new(AtomicUsize::new(0));
    let sc = Arc::clone(&scenario);
    let long_prose = "Verified partial unary prose. ".repeat(80);
    let lp = long_prose.clone();

    let (h2_addr, calls) = spawn_h2(Arc::new(move |idx, _| match sc.load(Ordering::SeqCst) {
        0 => {
            if idx == 0 {
                Action::DropAfter(vec![text_frame(&lp, Some(3), None)])
            } else {
                Action::DropAfter(vec![])
            }
        }
        1 => Action::DropAfter(vec![text_frame(&" ".repeat(2400), Some(3), None)]),
        _ => Action::DrainOverflow(vec![
            text_frame("Finished text", Some(3), None),
            done_frame(),
        ]),
    }))
    .await;

    let (gw, api_key) = make_gw(
        dir.path(),
        h2_addr,
        PoolPolicy {
            allow_failover: false,
            ..PoolPolicy::default()
        },
        &json!({ "timeoutMs": 6_000 }),
        single_account("a1", "tok1"),
        EnvSnapshot::default(),
    );
    let req = json!({"model": "gemini-neon", "messages": [{"role": "user", "content": "hi"}]});

    scenario.store(0, Ordering::SeqCst);
    let (st, _, raw) = post_raw(&gw, &api_key, "/v1/chat/completions", &req).await;
    assert_eq!(st, 200, "retained partial should return 200: {raw}");
    let v: Value = serde_json::from_str(&raw).unwrap();
    assert_eq!(v["status"], json!("incomplete"));
    assert_eq!(
        v["incomplete_details"]["reason"],
        json!("upstream_stream_closed_early")
    );
    assert_eq!(v["choices"][0]["message"]["content"], json!(long_prose));
    assert!(calls.load(Ordering::SeqCst) >= 2);

    scenario.store(1, Ordering::SeqCst);
    let (st, _, raw) = post_raw(&gw, &api_key, "/v1/chat/completions", &req).await;
    assert_eq!(st, 502, "whitespace-only partial must fail: {raw}");

    scenario.store(2, Ordering::SeqCst);
    let (st, _, raw) = post_raw(&gw, &api_key, "/v1/chat/completions", &req).await;
    assert_eq!(st, 502, "drain limit must not salvage: {raw}");
    let v: Value = serde_json::from_str(&raw).unwrap();
    assert_eq!(v["error"]["code"], json!("NATIVE_TRAILER_DRAIN_LIMIT"));
}

#[tokio::test]
async fn pr40_unary_partial_fallback_keeps_source_attempt_ttft() {
    let dir = TempDir::new("pr40-unary-ttft");
    let prose = "Verified partial unary prose. ".repeat(80);
    let prose_bg = prose.clone();
    let (h2_addr, _calls) = spawn_h2(Arc::new(move |idx, _| {
        if idx == 0 {
            Action::DropAfter(vec![text_frame(&prose_bg, Some(3), None)])
        } else {
            Action::ResetBeforeHeaders
        }
    }))
    .await;
    let (gw, api_key) = make_gw(
        dir.path(),
        h2_addr,
        PoolPolicy {
            allow_failover: false,
            ..PoolPolicy::default()
        },
        &json!({ "timeoutMs": 4_000 }),
        single_account("a1", "tok1"),
        EnvSnapshot::default(),
    );
    let req = json!({"model": "gemini-neon", "messages": [{"role": "user", "content": "hi"}]});
    let (st, _, raw) = post_raw(&gw, &api_key, "/v1/chat/completions", &req).await;
    assert_eq!(st, 200, "expected saved partial response: {raw}");
    let body: Value = serde_json::from_str(&raw).unwrap();
    assert_eq!(body["status"], json!("incomplete"));
    assert_eq!(body["choices"][0]["message"]["content"], json!(prose));

    let lo = Some(IpAddr::V4(Ipv4Addr::LOCALHOST));
    let sess = gw
        .handle_with_remote(
            Request::builder()
                .method("GET")
                .uri("/admin/api/session")
                .header("host", "127.0.0.1:47821")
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
    let ov_resp = gw
        .handle_with_remote(
            Request::builder()
                .method("GET")
                .uri("/admin/api/overview")
                .header("host", "127.0.0.1:47821")
                .header("cookie", cookie)
                .body(Body::empty())
                .unwrap(),
            lo,
        )
        .await;
    let ov: Value = serde_json::from_slice(
        &axum::body::to_bytes(ov_resp.into_body(), 512 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    let timings = &ov["requests"][0]["timings"];
    let attempts = timings["attempts"].as_array().unwrap();
    assert!(attempts.len() >= 2, "{timings}");
    let source = &attempts[0];
    assert!(source["firstVerifiedTextMs"].is_number(), "{timings}");
    let expected =
        source["startedAtMs"].as_u64().unwrap() + source["firstVerifiedTextMs"].as_u64().unwrap();
    assert_eq!(timings["firstVerifiedTextMs"], json!(expected), "{timings}");
    assert!(
        attempts[1..]
            .iter()
            .all(|a| a["firstVerifiedTextMs"].is_null()),
        "retry attempts must not inherit text they did not produce: {timings}"
    );
}

#[tokio::test]
async fn pr40_partial_fallback_prefers_retained_longer_attempt_ttft() {
    let dir = TempDir::new("pr40-partial-longer");
    let long_prose = "Verified partial unary prose. ".repeat(80);
    let lp = long_prose.clone();
    let (h2_addr, _calls) = spawn_h2(Arc::new(move |idx, _| match idx {
        0 => Action::DropAfter(vec![text_frame(&lp, Some(3), None)]),
        1 => Action::DropAfter(vec![text_frame("short retry text", Some(3), None)]),
        _ => Action::ResetBeforeHeaders,
    }))
    .await;
    let (gw, api_key) = make_gw(
        dir.path(),
        h2_addr,
        PoolPolicy {
            allow_failover: false,
            ..PoolPolicy::default()
        },
        &json!({ "timeoutMs": 6_000 }),
        single_account("a1", "tok1"),
        EnvSnapshot::default(),
    );
    let req = json!({"model": "gemini-neon", "messages": [{"role": "user", "content": "hi"}]});
    let (st, _, raw) = post_raw(&gw, &api_key, "/v1/chat/completions", &req).await;
    assert_eq!(st, 200, "expected retained long partial: {raw}");
    let body: Value = serde_json::from_str(&raw).unwrap();
    assert_eq!(body["choices"][0]["message"]["content"], json!(long_prose));

    let lo = Some(IpAddr::V4(Ipv4Addr::LOCALHOST));
    let sess = gw
        .handle_with_remote(
            Request::builder()
                .method("GET")
                .uri("/admin/api/session")
                .header("host", "127.0.0.1:47821")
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
    let ov_resp = gw
        .handle_with_remote(
            Request::builder()
                .method("GET")
                .uri("/admin/api/overview")
                .header("host", "127.0.0.1:47821")
                .header("cookie", cookie)
                .body(Body::empty())
                .unwrap(),
            lo,
        )
        .await;
    let ov: Value = serde_json::from_slice(
        &axum::body::to_bytes(ov_resp.into_body(), 512 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    let timings = &ov["requests"][0]["timings"];
    let attempts = timings["attempts"].as_array().unwrap();
    assert!(attempts.len() >= 2, "{timings}");
    assert!(attempts[1]["firstVerifiedTextMs"].is_number(), "{timings}");
    let source = &attempts[0];
    let expected =
        source["startedAtMs"].as_u64().unwrap() + source["firstVerifiedTextMs"].as_u64().unwrap();
    assert_eq!(timings["firstVerifiedTextMs"], json!(expected), "{timings}");
}

#[tokio::test]
async fn pr31_streaming_stop_overlap_reopen_image_retry_and_async_hold() {
    let dir = TempDir::new("pr31-stream");
    let scenario = Arc::new(AtomicUsize::new(0));
    let sc = Arc::clone(&scenario);
    let attempt_ctr = Arc::new(AtomicUsize::new(0));
    let ac = Arc::clone(&attempt_ctr);
    let seen_req_lens = Arc::new(Mutex::new(Vec::<usize>::new()));
    let srl = Arc::clone(&seen_req_lens);

    let mut overlap_seg = String::new();
    for i in 0..40 {
        let _ = write!(overlap_seg, "seg{i:02} ");
    }
    let seg_for_closure = overlap_seg.clone();

    let (h2_addr, _) = spawn_h2(Arc::new(move |_, req_bytes| {
        let local = ac.fetch_add(1, Ordering::SeqCst);
        srl.lock().unwrap().push(req_bytes.len());
        match sc.load(Ordering::SeqCst) {
            0 => {
                if local == 0 {
                    Action::DropAfter(vec![text_frame("Hello STxyz", Some(3), None)])
                } else {
                    Action::Complete(vec![
                        text_frame("OP forbidden tail after stop", Some(3), None),
                        done_frame(),
                    ])
                }
            }
            1 => {
                if local == 0 {
                    Action::DropAfter(vec![text_frame(&seg_for_closure, Some(3), None)])
                } else {
                    let prefix_160 = format!("\n  {}", seg_for_closure.get(..160).unwrap_or(""));
                    let full_plus = format!("\n  {seg_for_closure}FINAL_NEW_TAIL");
                    Action::Complete(vec![
                        text_frame(&prefix_160, Some(3), None),
                        text_frame(&full_plus, Some(3), None),
                        done_frame(),
                    ])
                }
            }
            2 => match local {
                0 => Action::DropAfter(vec![]),
                1 => Action::ResetBeforeHeaders,
                _ => Action::Complete(vec![
                    text_frame("Recovered on second reopen", Some(3), None),
                    done_frame(),
                ]),
            },
            3 => Action::Complete(vec![
                text_frame(
                    "I'm on it. Responses with Deep Think can take some time, so check back in a bit.",
                    Some(3),
                    None,
                ),
                text_frame(
                    "I'm on it. Responses with Deep Think can take some time, so check back in a bit. https://googleusercontent.com/agentic_processing_chip/999",
                    Some(3),
                    None,
                ),
                done_frame(),
            ]),
            // 4: pre-output drop with image attachment -> retry must send identical attachment payload length.
            _ => {
                if local == 0 {
                    Action::DropAfter(vec![])
                } else {
                    Action::Complete(vec![text_frame("Saw image on retry", Some(3), None), done_frame()])
                }
            }
        }
    }))
    .await;

    // Local mock Scotty upload server for subcase E (same-account streaming image retry).
    let scotty = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let scotty_addr = scotty.local_addr().unwrap();
    tokio::spawn(async move {
        let mut step = 0usize;
        while let Ok((mut s, _)) = scotty.accept().await {
            step += 1;
            let cur = step;
            let addr_str = format!("http://{scotty_addr}/upload/session/{cur}");
            tokio::spawn(async move {
                let mut buf = vec![0u8; 8192];
                let n = s.read(&mut buf).await.unwrap_or(0);
                let head = String::from_utf8_lossy(&buf[..n]);
                if head.starts_with("POST /upload/ ") {
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nX-Goog-Upload-URL: {addr_str}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                    );
                    let _ = s.write_all(resp.as_bytes()).await;
                } else {
                    let body = "/contrib_service/ttl_1d/test_blob_token_abc123";
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = s.write_all(resp.as_bytes()).await;
                }
            });
        }
    });

    let scotty_url = format!("http://{scotty_addr}/upload/");
    let env = EnvSnapshot::from_pairs([
        ("GATEWAY_SCOTTY_UPLOAD_URL", scotty_url.as_str()),
        ("NO_PROXY", "*"),
    ]);
    let (gw, api_key) = make_gw(
        dir.path(),
        h2_addr,
        PoolPolicy {
            allow_failover: false,
            ..PoolPolicy::default()
        },
        &json!({ "timeoutMs": 10_000 }),
        single_account("a1", "tok1"),
        env,
    );

    // Subcase A: cross-boundary stop sequence.
    scenario.store(0, Ordering::SeqCst);
    attempt_ctr.store(0, Ordering::SeqCst);
    let (st, _, body) = post_raw(
        &gw,
        &api_key,
        "/v1/chat/completions",
        &json!({"model": "gemini-neon", "stream": true, "stop": ["STOP"], "messages": [{"role": "user", "content": "hi"}]}),
    )
    .await;
    assert_eq!(st, 200);
    assert!(!body.contains("forbidden tail"), "leaked past STOP: {body}");

    // Subcase B: full overlap window held before committing live offset.
    scenario.store(1, Ordering::SeqCst);
    attempt_ctr.store(0, Ordering::SeqCst);
    let (st, _, body) = post_raw(
        &gw,
        &api_key,
        "/v1/chat/completions",
        &json!({"model": "gemini-neon", "stream": true, "messages": [{"role": "user", "content": "hi"}]}),
    )
    .await;
    assert_eq!(st, 200);
    let mut joined = String::new();
    for line in body.lines() {
        if let Some(d) = line.strip_prefix("data: ")
            && let Ok(v) = serde_json::from_str::<Value>(d)
            && let Some(c) = v
                .pointer("/choices/0/delta/content")
                .and_then(Value::as_str)
        {
            joined.push_str(c);
        }
    }
    assert_eq!(joined, format!("{overlap_seg}FINAL_NEW_TAIL"));

    // Subcase C: transient reopen failure uses remaining retry budget.
    scenario.store(2, Ordering::SeqCst);
    attempt_ctr.store(0, Ordering::SeqCst);
    let (st, _, body) = post_raw(
        &gw,
        &api_key,
        "/v1/chat/completions",
        &json!({"model": "gemini-neon", "stream": true, "messages": [{"role": "user", "content": "hi"}]}),
    )
    .await;
    assert_eq!(st, 200);
    assert!(body.contains("Recovered on second reopen"), "{body}");

    // Subcase D: Deep Think async placeholder prefix held until chip URL triggers error.
    scenario.store(3, Ordering::SeqCst);
    attempt_ctr.store(0, Ordering::SeqCst);
    let (st, _, body) = post_raw(
        &gw,
        &api_key,
        "/v1/chat/completions",
        &json!({"model": "gemini-neon", "stream": true, "messages": [{"role": "user", "content": "hi"}]}),
    )
    .await;
    assert_eq!(st, 200);
    assert!(!body.contains("check back in a bit"), "{body}");
    assert!(body.contains("NATIVE_ASYNC_RESPONSE_UNSUPPORTED"), "{body}");

    // Subcase E: same-account pre-output stream retry preserves uploaded image attachment wire.
    scenario.store(4, Ordering::SeqCst);
    attempt_ctr.store(0, Ordering::SeqCst);
    seen_req_lens.lock().unwrap().clear();
    let img_url = format!(
        "data:image/png;base64,{}",
        STANDARD.encode(minimal_png_1x1())
    );
    let (st, _, body) = post_raw(
        &gw,
        &api_key,
        "/v1/chat/completions",
        &json!({
            "model": "gemini-neon",
            "stream": true,
            "messages": [{"role": "user", "content": [
                {"type": "text", "text": "describe"},
                {"type": "image_url", "image_url": {"url": img_url}}
            ]}]
        }),
    )
    .await;
    assert_eq!(st, 200);
    assert!(body.contains("Saw image on retry"), "{body}");
    let lens = seen_req_lens.lock().unwrap().clone();
    assert_eq!(lens.len(), 2, "expected initial attempt + 1 retry");
    assert_eq!(
        lens[0], lens[1],
        "same-account retry dropped image attachment wire bytes"
    );
}

#[tokio::test]
async fn pr31_limited_listener_closes_128_silent_sockets_and_keeps_active_stream() {
    let tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = tcp.local_addr().unwrap();
    let listener = LimitedListener::with_timeouts(
        tcp,
        128,
        Duration::from_millis(200),
        Duration::from_secs(5),
    );
    let app = Router::new()
        .route("/health", get(|| async { "ok" }))
        .route(
            "/slow-stream",
            get(|| async {
                let (tx, rx) = mpsc::channel::<Result<Bytes, std::io::Error>>(4);
                tokio::spawn(async move {
                    let _ = tx.send(Ok(Bytes::from_static(b"data: start\n\n"))).await;
                    tokio::time::sleep(Duration::from_millis(350)).await;
                    let _ = tx.send(Ok(Bytes::from_static(b"data: end\n\n"))).await;
                });
                http::Response::builder()
                    .status(200)
                    .header("content-type", "text/event-stream")
                    .body(Body::from_stream(RxStream(rx)))
                    .unwrap()
            }),
        );
    let srv = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let mut silent = Vec::with_capacity(128);
    for _ in 0..128 {
        silent.push(TcpStream::connect(addr).await.unwrap());
    }
    let health = tokio::time::timeout(Duration::from_secs(3), async {
        let mut s = TcpStream::connect(addr).await.unwrap();
        s.write_all(b"GET /health HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        let mut resp = String::new();
        s.read_to_string(&mut resp).await.unwrap();
        resp
    })
    .await
    .unwrap();
    assert!(health.starts_with("HTTP/1.1 200 OK"), "health: {health}");
    assert!(health.ends_with("ok"));

    let mut probe = [0u8; 8];
    let n = tokio::time::timeout(Duration::from_secs(2), silent[0].read(&mut probe))
        .await
        .unwrap()
        .unwrap_or(0);
    assert_eq!(n, 0, "silent socket should observe server close");

    let mut ss = TcpStream::connect(addr).await.unwrap();
    ss.write_all(b"GET /slow-stream HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    let mut stream_resp = String::new();
    ss.read_to_string(&mut stream_resp).await.unwrap();
    assert!(stream_resp.contains("data: start"));
    assert!(stream_resp.contains("data: end"));
    srv.abort();
}

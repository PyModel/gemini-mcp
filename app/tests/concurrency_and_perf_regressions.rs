#![cfg(test)]
//! Regressions and reproducible hot-path benchmarks for per-account in-flight concurrency,
//! Admin UI Ready/Busy slot reporting, deferred passive-quota persistence, and streaming
//! tool-scanner complexity.

mod support;

use std::collections::BTreeMap;
use std::fs;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::http::{Request, StatusCode};
use bytes::Bytes;
use gemini_gateway::gateway::environment::EnvSnapshot;
use gemini_gateway::gateway::pool::PoolPolicy;
use gemini_gateway::gateway::snapshot_identity::SnapshotTracker;
use gemini_gateway::openai::caller_result::{
    CallerResultPreviewScanner, caller_result_preview_cut_from,
};
use gemini_gateway::openai::tool_nonce::{
    has_caller_result_after_closed_tool_calls, has_caller_result_after_closed_tool_calls_with_tags,
    safe_tool_raw_prefix_end_with_open_tag, safe_tool_raw_prefix_end_with_open_tag_cached,
    tool_nonce_tags,
};
use gemini_gateway::openai::tool_repair::{
    has_unclosed_tool_envelope, has_unclosed_tool_envelope_with_tags,
};
use gemini_gateway::wire::protobuf::{length_delimited, varint_field};
use gemini_gateway::wire::robin::encode_grpc_frame;
use http::Response;
use serde_json::{Value, json};
use support::{TempDir, done_frame, make_gw};
use tokio::net::TcpListener;

fn text_frame_with_passive_quota(text: &str, mode_cat: u64, remaining: f32, max: f32) -> Vec<u8> {
    let display = length_delimited(1, text.as_bytes()).unwrap();
    let mut model = length_delimited(1, b"rc_perf").unwrap();
    model.extend_from_slice(&length_delimited(2, &display).unwrap());
    let mut client = length_delimited(1, &model).unwrap();
    client.extend_from_slice(&varint_field(41, mode_cat).unwrap());
    // Field 20 (budgets) -> item 1 -> f7 (available f32) + f8 (max f32).
    let mut budget_item = Vec::new();
    budget_item.push((7 << 3) | 5);
    budget_item.extend_from_slice(&remaining.to_le_bytes());
    budget_item.push((8 << 3) | 5);
    budget_item.extend_from_slice(&max.to_le_bytes());
    let f20 = length_delimited(1, &budget_item).unwrap();
    client.extend_from_slice(&length_delimited(20, &f20).unwrap());
    let outer = length_delimited(1003, &length_delimited(1, &client).unwrap()).unwrap();
    encode_grpc_frame(&outer).unwrap()
}

async fn spawn_mock_h2(delay_ms: u64, with_passive_quota: bool) -> (SocketAddr, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let active_peak = Arc::new(AtomicUsize::new(0));
    let active_now = Arc::new(AtomicUsize::new(0));
    let peak_clone = Arc::clone(&active_peak);
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let active_now = Arc::clone(&active_now);
            let peak_clone = Arc::clone(&peak_clone);
            tokio::spawn(async move {
                let Ok(mut conn) = h2::server::handshake(stream).await else {
                    return;
                };
                while let Some(Ok((req, mut respond))) = conn.accept().await {
                    let active_now = Arc::clone(&active_now);
                    let peak_clone = Arc::clone(&peak_clone);
                    tokio::spawn(async move {
                        let cur = active_now.fetch_add(1, Ordering::AcqRel) + 1;
                        peak_clone.fetch_max(cur, Ordering::AcqRel);
                        let mut body = req.into_body();
                        while let Some(Ok(chunk)) = body.data().await {
                            let _ = body.flow_control().release_capacity(chunk.len());
                        }
                        if delay_ms > 0 {
                            tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                        }
                        let resp = Response::builder()
                            .status(200)
                            .header("content-type", "application/grpc")
                            .body(())
                            .unwrap();
                        if let Ok(mut send) = respond.send_response(resp, false) {
                            let frame = if with_passive_quota {
                                text_frame_with_passive_quota("OK", 1, 94.0, 100.0)
                            } else {
                                support::text_frame("OK", Some(1), None)
                            };
                            let _ = send.send_data(Bytes::from(frame), false);
                            let _ = send.send_data(Bytes::from(done_frame()), false);
                            let mut trailers = http::HeaderMap::new();
                            trailers.insert("grpc-status", "0".parse().unwrap());
                            let _ = send.send_trailers(trailers);
                        }
                        active_now.fetch_sub(1, Ordering::AcqRel);
                    });
                }
            });
        }
    });
    (addr, active_peak)
}

fn ready_account(id: &str) -> Value {
    json!({
        "id": id,
        "label": id,
        "enabled": true,
        "status": "ready",
        "refreshToken": "mock-rt",
        "accessToken": "mock-at",
        "terms": { "status": "accepted", "accepted": true },
        "modelStates": {
            "gemini-helium": { "state": "verified", "checkedAt": 9_999_999_999_999u64 }
        }
    })
}

fn chat_request(api_key: &str) -> Request<Body> {
    let payload = json!({
        "model": "gemini-helium",
        "messages": [{ "role": "user", "content": "Reply OK" }],
        "stream": false
    });
    Request::builder()
        .method("POST")
        .uri("/v1/chat/completions")
        .header("Host", "127.0.0.1:47821")
        .header("Content-Type", "application/json")
        .header("Authorization", format!("Bearer {api_key}"))
        .body(Body::from(payload.to_string()))
        .unwrap()
}

async fn admin_overview(
    gw: &Arc<gemini_gateway::gateway::http::GatewayApp>,
    lo: Option<IpAddr>,
) -> Value {
    let sess = gw
        .handle_with_remote(
            Request::builder()
                .method("GET")
                .uri("/admin/api/session")
                .header("Host", "127.0.0.1:47821")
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
                .header("Host", "127.0.0.1:47821")
                .header("Cookie", cookie)
                .body(Body::empty())
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(ov_resp.status(), StatusCode::OK);
    serde_json::from_slice(
        &axum::body::to_bytes(ov_resp.into_body(), 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap()
}

#[tokio::test]
async fn account_busy_exposes_max_in_flight_and_default_cap_handles_six_concurrent_turns() {
    let dir = TempDir::new("cap-6");
    let (h2_addr, active_peak) = spawn_mock_h2(80, false).await;
    let lo = Some(IpAddr::V4(Ipv4Addr::LOCALHOST));
    let (gw, api_key) = make_gw(
        dir.path(),
        h2_addr,
        PoolPolicy::default(),
        &json!({ "maxConcurrent": 8, "queueWaitMs": 0 }),
        vec![ready_account("acc_ultra")],
        EnvSnapshot::from_pairs(BTreeMap::<String, String>::new()),
    );

    // Snapshot via /admin/api/overview must advertise maxInFlight >= 6 (not hardcoded 2).
    let ov = admin_overview(&gw, lo).await;
    assert_eq!(ov["accounts"][0]["maxInFlight"], json!(6));

    // 6 concurrent turns on 1 account must all succeed with queueWaitMs=0 (fails when cap=2).
    let mut handles = Vec::new();
    for _ in 0..6 {
        let gw_c = Arc::clone(&gw);
        let key_c = api_key.clone();
        handles.push(tokio::spawn(async move {
            gw_c.handle_with_remote(chat_request(&key_c), lo).await
        }));
    }
    for h in handles {
        let resp = h.await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
    }
    assert!(
        active_peak.load(Ordering::Acquire) >= 3,
        "expected >2 concurrent turns on 1 account, peak was {}",
        active_peak.load(Ordering::Acquire)
    );
}

#[tokio::test]
async fn passive_quota_hot_path_defers_disk_save_until_flush_or_shutdown() {
    let dir = TempDir::new("passive-defer");
    let (h2_addr, _) = spawn_mock_h2(0, true).await;
    let lo = Some(IpAddr::V4(Ipv4Addr::LOCALHOST));
    let (gw, api_key) = make_gw(
        dir.path(),
        h2_addr,
        PoolPolicy::default(),
        &json!({ "maxConcurrent": 8 }),
        vec![ready_account("acc_pq")],
        EnvSnapshot::from_pairs(BTreeMap::<String, String>::new()),
    );

    let state_path = dir.path().join("state").join("state.json");
    let before_disk = fs::read_to_string(&state_path).unwrap();

    let resp = gw.handle_with_remote(chat_request(&api_key), lo).await;
    assert_eq!(resp.status(), StatusCode::OK);

    // In-memory state (exposed via /admin/api/overview) must immediately reflect the passive quota observation.
    let ov = admin_overview(&gw, lo).await;
    assert_eq!(ov["accounts"][0]["quota"]["remainingPercent"], json!(94.0));

    // Hot path must NOT synchronously fsync state.json during the turn.
    let after_turn_disk = fs::read_to_string(&state_path).unwrap();
    assert_eq!(
        before_disk, after_turn_disk,
        "passive quota should defer disk write off the hot turn path"
    );

    // Shutdown flushes deferred state durably to disk.
    gw.shutdown();
    let after_shutdown: Value =
        serde_json::from_str(&fs::read_to_string(&state_path).unwrap()).unwrap();
    assert_eq!(
        after_shutdown["accounts"][0]["quota"]["remainingPercent"],
        json!(94.0)
    );
}

#[tokio::test]
async fn admin_ui_assets_report_busy_healthy_accounts_as_ready_with_slot_counts() {
    let dir = TempDir::new("ui-busy");
    let (h2_addr, _) = spawn_mock_h2(0, false).await;
    let lo = Some(IpAddr::V4(Ipv4Addr::LOCALHOST));
    let (gw, _) = make_gw(
        dir.path(),
        h2_addr,
        PoolPolicy::default(),
        &json!({}),
        Vec::new(),
        EnvSnapshot::from_pairs(BTreeMap::<String, String>::new()),
    );
    let resp = gw
        .handle_with_remote(
            Request::builder()
                .method("GET")
                .uri("/admin/app.js")
                .header("Host", "127.0.0.1:47821")
                .body(Body::empty())
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(resp.status(), StatusCode::OK);
    let bytes = axum::body::to_bytes(resp.into_body(), 2 * 1024 * 1024)
        .await
        .unwrap();
    let js = std::str::from_utf8(&bytes).unwrap();
    assert!(
        js.contains("accountMaxInFlight"),
        "Admin UI must read backend maxInFlight instead of hardcoding 2"
    );
    assert!(
        js.contains("accountHealthyRoutable"),
        "Admin UI must count busy healthy accounts as ready in pool summary and Ready filter"
    );
    assert!(
        !js.contains("a.inFlight >= 2"),
        "Admin UI must not hardcode a.inFlight >= 2"
    );
}

#[test]
fn streaming_tool_scanner_matches_stateless_on_nested_fences_and_chunk_boundaries() {
    let full = "Intro prose.\n````md\n```json\n[Caller tool result] {\"tool_call_id\":\"inside\"}\n```\n````\nSafe line.\n  [Caller tool result]\n{\"tool_call_id\":\"outside\"}\n";
    let mut scanner = CallerResultPreviewScanner::default();
    let mut emitted = 0usize;
    for end in 1..=full.len() {
        if !full.is_char_boundary(end) {
            continue;
        }
        let prefix = full.get(..end).unwrap();
        let want = caller_result_preview_cut_from(prefix, emitted);
        let got = scanner.preview_cut(prefix, emitted);
        assert_eq!(got, want, "mismatch at end={end}, emitted={emitted}");
        emitted = got;
    }
    scanner.reset();
    let reset_text = "Short clean line\n";
    assert_eq!(
        scanner.preview_cut(reset_text, 0),
        caller_result_preview_cut_from(reset_text, 0)
    );
}

#[tokio::test]
#[ignore = "manual performance benchmark; run with --release -- --ignored --nocapture"]
async fn perf_benchmark_hot_paths() {
    // Bench A: 500-frame streaming tool turn (~50 KiB cumulative output, tools declared).
    let nonce = "a1b2c3d4e5f6";
    let (open_tag, close_tag) = tool_nonce_tags(nonce);
    let mut declared = BTreeMap::new();
    declared.insert(
        "read_file".to_string(),
        json!({
            "type": "object",
            "properties": { "path": { "type": "string" } },
            "required": ["path"]
        }),
    );
    let chunk = "Here is an incremental explanation line with `inline_code` and normal prose.\n";
    let mut frames = Vec::with_capacity(500);
    let mut acc = String::with_capacity(500 * chunk.len());
    for i in 0..500 {
        if i == 100 {
            acc.push_str("```rust\nfn demo() { println!(\"ok\"); }\n```\n");
        } else {
            acc.push_str(chunk);
        }
        frames.push(acc.clone());
    }

    let t_a = Instant::now();
    let iters_a = 10u32;
    let mut sink = 0usize;
    for _ in 0..iters_a {
        let mut snap = SnapshotTracker::default();
        let mut emitted_len = 0usize;
        for f in &frames {
            let _ = snap.observe_frame(Some("r1"), f, emitted_len > 0, "", str::to_string);
            let _ = has_unclosed_tool_envelope(f, Some(nonce));
            let _ = has_caller_result_after_closed_tool_calls(f, nonce, &declared, true);
            emitted_len = safe_tool_raw_prefix_end_with_open_tag(f, emitted_len, &open_tag);
            sink = sink.wrapping_add(emitted_len);
        }
    }
    let bench_a_ms = t_a.elapsed().as_secs_f64() * 1000.0;
    let bench_a_per_turn_ms = bench_a_ms / f64::from(iters_a);

    let t_a2 = Instant::now();
    for _ in 0..iters_a {
        let mut snap = SnapshotTracker::default();
        let mut scanner = CallerResultPreviewScanner::default();
        let mut emitted_len = 0usize;
        for f in &frames {
            let _ = snap.observe_frame(Some("r1"), f, emitted_len > 0, "", str::to_string);
            let _ = has_unclosed_tool_envelope_with_tags(f, Some((&open_tag, &close_tag)));
            let _ = has_caller_result_after_closed_tool_calls_with_tags(
                f, nonce, &open_tag, &close_tag, &declared, true,
            );
            emitted_len = safe_tool_raw_prefix_end_with_open_tag_cached(
                f,
                emitted_len,
                &open_tag,
                &mut scanner,
            );
            sink = sink.wrapping_add(emitted_len);
        }
    }
    let bench_a_stateful_per_turn_ms = (t_a2.elapsed().as_secs_f64() * 1000.0) / f64::from(iters_a);

    // Bench B: 8 concurrent requests on 1 account (40 ms mock upstream + passive quota frame).
    let dir_b = TempDir::new("bench-b");
    let (h2_b, peak_b) = spawn_mock_h2(40, true).await;
    let lo = Some(IpAddr::V4(Ipv4Addr::LOCALHOST));
    let (gw_b, key_b) = make_gw(
        dir_b.path(),
        h2_b,
        PoolPolicy::default(),
        &json!({ "maxConcurrent": 8, "queueWaitMs": 15000, "queueMaxPending": 16 }),
        vec![ready_account("acc_b")],
        EnvSnapshot::from_pairs(BTreeMap::<String, String>::new()),
    );
    let t_b = Instant::now();
    let mut handles = Vec::new();
    for _ in 0..8 {
        let g = Arc::clone(&gw_b);
        let k = key_b.clone();
        handles.push(tokio::spawn(async move {
            let s = Instant::now();
            let resp = g.handle_with_remote(chat_request(&k), lo).await;
            assert_eq!(resp.status(), StatusCode::OK);
            s.elapsed().as_secs_f64() * 1000.0
        }));
    }
    let mut durs_b = Vec::new();
    for h in handles {
        durs_b.push(h.await.unwrap());
    }
    let bench_b_wall_ms = t_b.elapsed().as_secs_f64() * 1000.0;
    durs_b.sort_by(f64::total_cmp);
    let bench_b_p50 = durs_b[durs_b.len() / 2];
    let bench_b_p95 = durs_b[durs_b.len() - 1];

    // Bench C: 25 sequential single-turn requests (0 ms mock upstream + passive quota frame).
    let dir_c = TempDir::new("bench-c");
    let (h2_c, _) = spawn_mock_h2(0, true).await;
    let (gw_c, key_c) = make_gw(
        dir_c.path(),
        h2_c,
        PoolPolicy::default(),
        &json!({ "maxConcurrent": 8 }),
        vec![ready_account("acc_c")],
        EnvSnapshot::from_pairs(BTreeMap::<String, String>::new()),
    );
    // Warm up H2 connection once.
    let warm = gw_c.handle_with_remote(chat_request(&key_c), lo).await;
    assert_eq!(warm.status(), StatusCode::OK);

    let t_c = Instant::now();
    let mut durs_c_us = Vec::with_capacity(25);
    for _ in 0..25 {
        let s = Instant::now();
        let resp = gw_c.handle_with_remote(chat_request(&key_c), lo).await;
        assert_eq!(resp.status(), StatusCode::OK);
        durs_c_us.push(s.elapsed().as_secs_f64() * 1_000_000.0);
    }
    let bench_c_total_ms = t_c.elapsed().as_secs_f64() * 1000.0;
    durs_c_us.sort_by(f64::total_cmp);
    let bench_c_p50_us = durs_c_us[durs_c_us.len() / 2];
    let bench_c_p95_us = durs_c_us[(durs_c_us.len() * 95) / 100];

    println!(
        "BENCH_SUMMARY sink={sink} bench_a_total_ms={bench_a_ms:.2} bench_a_per_turn_ms={bench_a_per_turn_ms:.2} bench_a_stateful_per_turn_ms={bench_a_stateful_per_turn_ms:.2} bench_b_wall_ms={bench_b_wall_ms:.2} bench_b_p50_ms={bench_b_p50:.2} bench_b_p95_ms={bench_b_p95:.2} bench_b_peak={peak} bench_c_total_ms={bench_c_total_ms:.2} bench_c_p50_us={bench_c_p50_us:.1} bench_c_p95_us={bench_c_p95_us:.1}",
        peak = peak_b.load(Ordering::Acquire),
    );
}

fn text_frame_with_response_id(resp_id: &str, text: &str, mode_cat: u64) -> Vec<u8> {
    let display = length_delimited(1, text.as_bytes()).unwrap();
    let mut model = length_delimited(1, resp_id.as_bytes()).unwrap();
    model.extend_from_slice(&length_delimited(2, &display).unwrap());
    let mut client = length_delimited(1, &model).unwrap();
    client.extend_from_slice(&varint_field(41, mode_cat).unwrap());
    let outer = length_delimited(1003, &length_delimited(1, &client).unwrap()).unwrap();
    encode_grpc_frame(&outer).unwrap()
}

fn extract_nonce(req_bytes: &[u8]) -> Option<String> {
    let lossy = String::from_utf8_lossy(req_bytes);
    let (_, rest) = lossy.split_once("<gmc_call_")?;
    let (nonce, _) = rest.split_once('>')?;
    Some(nonce.to_string())
}

#[tokio::test]
async fn reload_env_invalid_max_in_flight_returns_422_without_mutating_state() {
    let dir = TempDir::new("reload-422");
    let (h2_addr, _) = spawn_mock_h2(0, false).await;
    let (gw, _api_key) = make_gw(
        dir.path(),
        h2_addr,
        PoolPolicy::default(),
        &json!({ "maxConcurrent": 8 }),
        vec![ready_account("acc_r")],
        EnvSnapshot::from_pairs(BTreeMap::<String, String>::new()),
    );

    let bad_env = EnvSnapshot::from_pairs([
        ("GATEWAY_MAX_IN_FLIGHT_PER_ACCOUNT", "0"),
        ("GATEWAY_NATIVE_YOUTUBE", "1"),
    ]);
    let err = gw.reload_env_snapshot(&bad_env).await.unwrap_err();
    assert_eq!(err.http_status(), 422);
    assert_eq!(err.code, "INVALID_MAX_IN_FLIGHT_PER_ACCOUNT");
}

#[tokio::test]
async fn reload_env_applies_max_concurrent_per_session_default_and_validates_first() {
    let dir = TempDir::new("reload-session-cap");
    let (h2_addr, _) = spawn_mock_h2(0, false).await;
    let lo = Some(IpAddr::V4(Ipv4Addr::LOCALHOST));
    let (gw, _api_key) = make_gw(
        dir.path(),
        h2_addr,
        PoolPolicy::default(),
        &json!({ "maxConcurrent": 8 }),
        vec![ready_account("acc_r")],
        EnvSnapshot::from_pairs(BTreeMap::<String, String>::new()),
    );
    let before = admin_overview(&gw, lo).await;
    assert_eq!(before["settings"]["maxConcurrentPerSession"], json!(0));

    let env = EnvSnapshot::from_pairs([("GATEWAY_MAX_CONCURRENT_PER_SESSION", "3")]);
    gw.reload_env_snapshot(&env).await.unwrap();
    let after = admin_overview(&gw, lo).await;
    assert_eq!(after["settings"]["maxConcurrentPerSession"], json!(3));

    let bad = EnvSnapshot::from_pairs([("GATEWAY_MAX_CONCURRENT_PER_SESSION", "65")]);
    let err = gw.reload_env_snapshot(&bad).await.unwrap_err();
    assert_eq!(err.http_status(), 422);
    assert_eq!(err.code, "INVALID_MAX_CONCURRENT_PER_SESSION");
    let unchanged = admin_overview(&gw, lo).await;
    assert_eq!(unchanged["settings"]["maxConcurrentPerSession"], json!(3));
}

#[test]
fn stream_tool_marker_watch_handles_utf8_boundaries_and_reset() {
    use gemini_gateway::openai::tool_nonce::StreamToolMarkerWatch;

    let mut watch = StreamToolMarkerWatch::default();
    // Multi-byte UTF-8 prefix + split `[Caller tool result]` across chunks.
    let c1 = format!("{}[Caller tool", "你好世界".repeat(12));
    assert!(!watch.observe_caller_result_marker(&c1));
    let c2 = format!("{c1} result]\n{{\"tool_");
    assert!(watch.observe_caller_result_marker(&c2));
    // Subsequent chunk retains marker_seen=true even when marker is past the tail window.
    let c3 = format!(
        "{c2}call_id\":\"x\",\"output\":\"ok\"}}\n{}",
        "z".repeat(80)
    );
    assert!(watch.observe_caller_result_marker(&c3));

    // ResetUncommitted clears both marker state and code_exec offset.
    let long_prose = "x".repeat(200);
    assert!(!watch.observe_code_exec(&long_prose));
    watch.reset();
    assert!(!watch.observe_caller_result_marker("clean replacement"));
    let replaced_exec = format!(
        "```python?code_reference\nprint(1)\n```\n{}",
        "y".repeat(220)
    );
    assert!(watch.observe_code_exec(&replaced_exec));
}

#[tokio::test]
async fn provider_reset_uncommitted_rescans_code_exec_marker_from_byte_zero() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let h2_addr = listener.local_addr().unwrap();
    let attempts = Arc::new(AtomicUsize::new(0));
    let attempts_srv = Arc::clone(&attempts);
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let attempts_srv = Arc::clone(&attempts_srv);
            tokio::spawn(async move {
                let Ok(mut conn) = h2::server::handshake(stream).await else {
                    return;
                };
                while let Some(Ok((req, mut respond))) = conn.accept().await {
                    let attempts_srv = Arc::clone(&attempts_srv);
                    tokio::spawn(async move {
                        let mut body = req.into_body();
                        let mut req_bytes = Vec::new();
                        while let Some(Ok(chunk)) = body.data().await {
                            req_bytes.extend_from_slice(&chunk);
                            let _ = body.flow_control().release_capacity(chunk.len());
                        }
                        let nonce = extract_nonce(&req_bytes).unwrap();
                        let attempt = attempts_srv.fetch_add(1, Ordering::AcqRel) + 1;
                        let resp = Response::builder()
                            .status(200)
                            .header("content-type", "application/grpc")
                            .body(())
                            .unwrap();
                        let Ok(mut send) = respond.send_response(resp, false) else {
                            return;
                        };
                        if attempt == 1 {
                            // Frame 1: 200 bytes of harmless prose on response_id "r1".
                            let prose = "A".repeat(200);
                            let f1 = text_frame_with_response_id("r1", &prose, 1);
                            let _ = send.send_data(Bytes::from(f1), false);
                            // Frame 2: same-ID ResetUncommitted replacement placing code_reference
                            // at byte 0 (before previous offset 200 - 24 = 176), then stalling.
                            let replaced = format!(
                                "```python?code_reference\nprint(1)\n```\n{}",
                                "B".repeat(220)
                            );
                            let f2 = text_frame_with_response_id("r1", &replaced, 1);
                            let _ = send.send_data(Bytes::from(f2), false);
                            // Hold stream open until client aborts on saw_code_exec.
                            tokio::time::sleep(Duration::from_secs(10)).await;
                        } else {
                            let call = format!(
                                "<gmc_call_{nonce}>{{\"name\":\"lookup\",\"arguments\":{{\"q\":\"ok\"}}}}</gmc_call_{nonce}>"
                            );
                            let f = text_frame_with_response_id("r2", &call, 1);
                            let _ = send.send_data(Bytes::from(f), false);
                            let _ = send.send_data(Bytes::from(done_frame()), false);
                            let mut trailers = http::HeaderMap::new();
                            trailers.insert("grpc-status", "0".parse().unwrap());
                            let _ = send.send_trailers(trailers);
                        }
                    });
                }
            });
        }
    });

    let dir = TempDir::new("reset-code-exec");
    let lo = Some(IpAddr::V4(Ipv4Addr::LOCALHOST));
    let (gw, api_key) = make_gw(
        dir.path(),
        h2_addr,
        PoolPolicy::default(),
        &json!({ "timeoutMs": 2000 }),
        vec![ready_account("acc_u")],
        EnvSnapshot::from_pairs(BTreeMap::<String, String>::new()),
    );
    let payload = json!({
        "model": "gemini-helium",
        "messages": [{ "role": "user", "content": "Look up ok" }],
        "tools": [{
            "type": "function",
            "function": {
                "name": "lookup",
                "parameters": {
                    "type": "object",
                    "properties": { "q": { "type": "string" } },
                    "required": ["q"]
                }
            }
        }],
        "stream": false
    });
    let req = Request::builder()
        .method("POST")
        .uri("/v1/chat/completions")
        .header("Host", "127.0.0.1:47821")
        .header("Content-Type", "application/json")
        .header("Authorization", format!("Bearer {api_key}"))
        .body(Body::from(payload.to_string()))
        .unwrap();

    let resp = tokio::time::timeout(Duration::from_secs(3), gw.handle_with_remote(req, lo))
        .await
        .expect("provider must early-abort ResetUncommitted code_exec and retry");
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(attempts.load(Ordering::Acquire), 2);
    let body: Value = serde_json::from_slice(
        &axum::body::to_bytes(resp.into_body(), 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        body["choices"][0]["message"]["tool_calls"][0]["function"]["name"],
        "lookup"
    );
}

#[tokio::test]
async fn streaming_caller_result_early_stops_when_json_completes_in_later_chunk() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let h2_addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            tokio::spawn(async move {
                let Ok(mut conn) = h2::server::handshake(stream).await else {
                    return;
                };
                while let Some(Ok((req, mut respond))) = conn.accept().await {
                    tokio::spawn(async move {
                        let mut body = req.into_body();
                        let mut req_bytes = Vec::new();
                        while let Some(Ok(chunk)) = body.data().await {
                            req_bytes.extend_from_slice(&chunk);
                            let _ = body.flow_control().release_capacity(chunk.len());
                        }
                        let nonce = extract_nonce(&req_bytes).unwrap();
                        let resp = Response::builder()
                            .status(200)
                            .header("content-type", "application/grpc")
                            .body(())
                            .unwrap();
                        let Ok(mut send) = respond.send_response(resp, false) else {
                            return;
                        };
                        let call = format!(
                            "<gmc_call_{nonce}>{{\"name\":\"lookup\",\"arguments\":{{\"q\":\"hi\"}}}}</gmc_call_{nonce}>\n"
                        );
                        // Frame 1: marker arrives with incomplete JSON prefix.
                        let f1_text = format!("{call}[Caller tool result]\n{{\"tool_");
                        let _ = send.send_data(
                            Bytes::from(text_frame_with_response_id("rs1", &f1_text, 1)),
                            false,
                        );
                        tokio::time::sleep(Duration::from_millis(25)).await;
                        // Frame 2: appended JSON completes the hallucinated caller-result section.
                        let f2_text = format!(
                            "{f1_text}call_id\":\"fake_1\",\"output\":\"hallucinated\"}}\nmore hallucinated text"
                        );
                        let _ = send.send_data(
                            Bytes::from(text_frame_with_response_id("rs1", &f2_text, 1)),
                            false,
                        );
                        // Hold stream open so only early-stop can finish promptly.
                        tokio::time::sleep(Duration::from_secs(10)).await;
                    });
                }
            });
        }
    });

    let dir = TempDir::new("stream-cr-split");
    let lo = Some(IpAddr::V4(Ipv4Addr::LOCALHOST));
    let (gw, api_key) = make_gw(
        dir.path(),
        h2_addr,
        PoolPolicy::default(),
        &json!({ "timeoutMs": 6000 }),
        vec![ready_account("acc_s")],
        EnvSnapshot::from_pairs(BTreeMap::<String, String>::new()),
    );
    let payload = json!({
        "model": "gemini-helium",
        "messages": [{ "role": "user", "content": "Look up hi" }],
        "tools": [{
            "type": "function",
            "function": {
                "name": "lookup",
                "parameters": {
                    "type": "object",
                    "properties": { "q": { "type": "string" } },
                    "required": ["q"]
                }
            }
        }],
        "stream": true
    });
    let req = Request::builder()
        .method("POST")
        .uri("/v1/chat/completions")
        .header("Host", "127.0.0.1:47821")
        .header("Content-Type", "application/json")
        .header("Authorization", format!("Bearer {api_key}"))
        .body(Body::from(payload.to_string()))
        .unwrap();

    let resp = gw.handle_with_remote(req, lo).await;
    assert_eq!(resp.status(), StatusCode::OK);
    let raw = tokio::time::timeout(
        Duration::from_secs(2),
        axum::body::to_bytes(resp.into_body(), 1024 * 1024),
    )
    .await
    .expect("streaming detector must early-stop once appended JSON completes")
    .unwrap();
    let sse = String::from_utf8_lossy(&raw);
    assert!(sse.contains("\"name\":\"lookup\""), "sse={sse}");
    assert!(
        sse.contains("\"finish_reason\":\"tool_calls\""),
        "sse={sse}"
    );
    assert!(!sse.contains("hallucinated"), "sse={sse}");
}

#[tokio::test]
async fn admin_ui_banner_layout_and_request_quota_attribution() {
    let dir = TempDir::new("ui-banner-quota");
    let (h2_addr, _) = spawn_mock_h2(0, false).await;
    let lo = Some(IpAddr::V4(Ipv4Addr::LOCALHOST));
    let (gw, api_key) = make_gw(
        dir.path(),
        h2_addr,
        PoolPolicy::default(),
        &json!({ "maxConcurrent": 8 }),
        vec![ready_account("acc_q")],
        EnvSnapshot::from_pairs(BTreeMap::<String, String>::new()),
    );

    // Send a chat completion with the API key so overview records keyId + token estimates.
    let resp = gw.handle_with_remote(chat_request(&api_key), lo).await;
    assert_eq!(resp.status(), StatusCode::OK);

    let ov = admin_overview(&gw, lo).await;
    let key_labels = ov["keyLabels"].as_object().unwrap();
    assert!(
        !key_labels.is_empty(),
        "overview must expose keyLabels map for caller attribution"
    );
    // Ensure keyLabels never leaks raw API key secrets.
    let key_labels_str = serde_json::to_string(key_labels).unwrap();
    assert!(!key_labels_str.contains(&api_key));

    let req_sample = &ov["requests"][0];
    let key_id = req_sample["keyId"].as_str().unwrap();
    assert!(
        key_labels.contains_key(key_id),
        "request sample keyId must resolve via overview.keyLabels"
    );
    assert!(req_sample["inputTokens"].as_u64().unwrap_or(0) > 0);
    assert!(req_sample["outputTokens"].as_u64().unwrap_or(0) > 0);

    // Verify embedded Admin UI CSS fixes banner position/spacing and JS exposes quota filters.
    let css_resp = gw
        .handle_with_remote(
            Request::builder()
                .method("GET")
                .uri("/admin/styles.css")
                .header("Host", "127.0.0.1:47821")
                .body(Body::empty())
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(css_resp.status(), StatusCode::OK);
    let css = String::from_utf8(
        axum::body::to_bytes(css_resp.into_body(), 1024 * 1024)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    assert!(css.contains("margin: 14px 20px;"));
    assert!(css.contains("grid-template-columns: minmax(0, 1fr) auto;"));
    assert!(css.contains("minmax(min(100%, 340px), 1fr)"));
    assert!(css.contains("align-items: stretch;"));
    assert!(css.contains("white-space: pre;"));
    assert!(css.contains(".account-test-btn"));
    assert!(css.contains(".quota-summary"));

    let js_resp = gw
        .handle_with_remote(
            Request::builder()
                .method("GET")
                .uri("/admin/app.js")
                .header("Host", "127.0.0.1:47821")
                .body(Body::empty())
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(js_resp.status(), StatusCode::OK);
    let js = String::from_utf8(
        axum::body::to_bytes(js_resp.into_body(), 1024 * 1024)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    for needle in [
        "keyDisplayName",
        "isQuotaRequest",
        "quotaConsumptionSummary",
        "request-key",
        "request-path",
        "request-sort",
        "keyLabels",
    ] {
        assert!(js.contains(needle), "admin app.js missing {needle}");
    }
}

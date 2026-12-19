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

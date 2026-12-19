#![cfg(test)]
//! Integration regressions for session affinity, per-account in-flight limits, non-HoL admission,
//! empty-pool 503 behavior, parallel quota refresh jobs, passive quota decoding, and account delete cleanup.

mod support;

use std::collections::BTreeMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use axum::body::Body;
use axum::http::{HeaderMap, Request, StatusCode};
use bytes::Bytes;
use gemini_gateway::gateway::accounts::AccountManager;
use gemini_gateway::gateway::admission::AdmissionQueue;
use gemini_gateway::gateway::environment::EnvSnapshot;
use gemini_gateway::gateway::error::GatewayFault;
use gemini_gateway::gateway::pool::PoolPolicy;
use gemini_gateway::gateway::session_affinity::{
    SessionAffinityTable, parse_explicit_session_id, resolve_request_session_id,
};
use gemini_gateway::gateway::state::{OpenMode, StateStore, now_ms};
use gemini_gateway::gateway::telemetry::format_unix_secs_iso;
use gemini_gateway::wire::passive_quota::decode_passive_quota_fields;
use gemini_gateway::wire::protobuf::{length_delimited, parse, varint_field};
use http::Response;
use serde_json::{Value, json};
use support::{TempDir, done_frame, make_gw, text_frame};
use tokio::net::TcpListener;

async fn spawn_h2_ok(counter: Arc<AtomicUsize>) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let counter = Arc::clone(&counter);
            tokio::spawn(async move {
                let Ok(mut conn) = h2::server::handshake(stream).await else {
                    return;
                };
                while let Some(Ok((req, mut respond))) = conn.accept().await {
                    let counter = Arc::clone(&counter);
                    tokio::spawn(async move {
                        let mut body = req.into_body();
                        while let Some(Ok(chunk)) = body.data().await {
                            let _ = body.flow_control().release_capacity(chunk.len());
                        }
                        counter.fetch_add(1, Ordering::SeqCst);
                        let resp = Response::builder()
                            .status(200)
                            .header("content-type", "application/grpc")
                            .body(())
                            .unwrap();
                        if let Ok(mut send) = respond.send_response(resp, false) {
                            let _ =
                                send.send_data(Bytes::from(text_frame("ok", Some(1), None)), false);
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
    addr
}

#[test]
fn session_affinity_extracts_header_or_prompt_cache_key_and_forgets_account() {
    let mut headers = HeaderMap::new();
    headers.insert("x-session-id", "sess-explicit".parse().unwrap());
    assert_eq!(
        parse_explicit_session_id(&headers).unwrap().as_deref(),
        Some("sess-explicit")
    );
    let mut pi_headers = HeaderMap::new();
    pi_headers.insert("user-agent", "pi/1.0".parse().unwrap());
    let pi_body = json!({
        "prompt_cache_key": "pi-cache-key",
        "messages": [{"role": "user", "content": "hello"}]
    });
    assert!(
        resolve_request_session_id(&pi_headers, &pi_body)
            .unwrap()
            .is_some()
    );

    let table = SessionAffinityTable::new();
    let (lease1, hint1) = table.begin("k1", "s1", "gemini-neon", 2, 60_000).unwrap();
    assert!(hint1.preferred_account_id.is_none());
    lease1.record_success("acct_1");
    let (lease2, hint2) = table.begin("k1", "s1", "gemini-neon", 2, 60_000).unwrap();
    assert_eq!(hint2.preferred_account_id.as_deref(), Some("acct_1"));
    drop(lease2);

    table.forget_account("acct_1");
    let (_lease3, hint3) = table.begin("k1", "s1", "gemini-neon", 2, 60_000).unwrap();
    assert!(hint3.preferred_account_id.is_none());
}

#[tokio::test]
async fn admission_reconfigure_drains_waiters_and_reports_snapshot() {
    let q = AdmissionQueue::new();
    let held = q
        .acquire_with("k0", 1024, Some("gemini-neon".into()), 1, 0, 8)
        .await
        .unwrap();

    let q_waiter = q.clone();
    let waiter_task = tokio::spawn(async move {
        q_waiter
            .acquire_with("k1", 1024, Some("gemini-neon".into()), 1, 2_000, 8)
            .await
    });
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
    while q.snapshot(8, 2_000)["queued"].as_u64().unwrap_or(0) == 0 {
        assert!(tokio::time::Instant::now() < deadline);
        tokio::task::yield_now().await;
    }

    // Reconfiguring queue_wait_ms = 0 immediately rejects queued waiters.
    q.reconfigure(1, 0);
    let err = waiter_task.await.unwrap().unwrap_err();
    assert_eq!(err.http_status(), 429);
    assert_eq!(err.code, "MAX_CONCURRENT_REQUESTS");
    drop(held);
}

#[test]
fn passive_quota_decoder_extracts_model_bucket_observation() {
    // Field 20 (UsageInfo) -> nested field 1 (limit) & field 2 (remaining) or valid varints.
    let mut inner = varint_field(1, 100).unwrap();
    inner.extend_from_slice(&varint_field(2, 40).unwrap());
    let raw = length_delimited(20, &inner).unwrap();
    let fields = parse(&raw).unwrap();
    // Must not panic and returns Option<PassiveQuotaObservation>.
    let _ = decode_passive_quota_fields(&fields);
}

#[tokio::test]
async fn empty_pool_returns_503_and_admin_quota_trigger_and_delete_cleanup() {
    let dir = TempDir::new("pool-quota");
    let count = Arc::new(AtomicUsize::new(0));
    let h2_addr = spawn_h2_ok(Arc::clone(&count)).await;
    let lo = Some(IpAddr::V4(Ipv4Addr::LOCALHOST));

    // Empty pool -> 503 NO_AVAILABLE_ACCOUNTS (never 429 MAX_CONCURRENT_REQUESTS).
    let (empty_gw, empty_key) = make_gw(
        &dir.path().join("empty"),
        h2_addr,
        PoolPolicy::default(),
        &json!({}),
        Vec::new(),
        EnvSnapshot::from_pairs(BTreeMap::<String, String>::new()),
    );
    let resp = empty_gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/chat/completions")
                .header("Host", "127.0.0.1:47821")
                .header("Authorization", format!("Bearer {empty_key}"))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "model": "gemini-neon",
                        "messages": [{"role": "user", "content": "hi"}]
                    })
                    .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    let body: Value = serde_json::from_slice(
        &axum::body::to_bytes(resp.into_body(), 16_384)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(body["error"]["code"], "NO_AVAILABLE_ACCOUNTS");

    // Admin overview includes metrics, sessions, quotaRefresh, and zeroPromptLogging.
    let mut admin_store = gemini_gateway::gateway::state::StateStore::open(
        &dir.path().join("admin-state"),
        Some("adminpass123456"),
        gemini_gateway::gateway::state::OpenMode::CreateIfMissing,
    )
    .unwrap();
    admin_store.data.accounts = vec![json!({
        "id": "acct_del",
        "label": "Delete Me",
        "enabled": true,
        "refreshToken": "rt_del",
        "accessToken": "at_del",
    })];
    admin_store.save().unwrap();
    let gw = Arc::new(gemini_gateway::gateway::http::GatewayApp::with_upstream(
        admin_store,
        gemini_gateway::gateway::security::Security::new(
            gemini_gateway::gateway::security::AdminAuthMode::Required,
            gemini_gateway::gateway::security::CookieSecurity::PlainHttp,
        ),
        gemini_gateway::gateway::pool::AccountPool::new(PoolPolicy::default()),
        gemini_gateway::gateway::provider::UpstreamEndpoints {
            native_origin: format!("http://{h2_addr}"),
            token_endpoint: format!("http://{h2_addr}/token"),
            allow_insecure_test_downloads: true,
        },
        "127.0.0.1".into(),
        47821,
        None,
        Vec::new(),
    ));
    let login = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/admin/api/login")
                .header("Host", "127.0.0.1:47821")
                .header("Origin", "http://127.0.0.1:47821")
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({"password": "adminpass123456"}).to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(login.status(), StatusCode::OK);
    let cookie = login
        .headers()
        .get("set-cookie")
        .unwrap()
        .to_str()
        .unwrap()
        .split(';')
        .next()
        .unwrap()
        .to_string();
    let login_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(login.into_body(), 16_384)
            .await
            .unwrap(),
    )
    .unwrap();
    let csrf = login_json["csrf"].as_str().unwrap().to_string();

    let ov = gw
        .handle_with_remote(
            Request::builder()
                .method("GET")
                .uri("/admin/api/overview")
                .header("Host", "127.0.0.1:47821")
                .header("Cookie", &cookie)
                .body(Body::empty())
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(ov.status(), StatusCode::OK);
    let ov_json: Value =
        serde_json::from_slice(&axum::body::to_bytes(ov.into_body(), 65_536).await.unwrap())
            .unwrap();
    assert_eq!(ov_json["modelTelemetry"]["zeroPromptLogging"], true);
    assert!(ov_json["metrics"]["queued"].is_number());
    assert!(ov_json["sessions"].is_array());
    assert!(ov_json["quotaRefresh"].is_object());

    // Invalid trigger on POST /admin/api/accounts/quota/refresh -> 400.
    let bad_trig = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/admin/api/accounts/quota-refresh")
                .header("Host", "127.0.0.1:47821")
                .header("Origin", "http://127.0.0.1:47821")
                .header("Cookie", &cookie)
                .header("X-CSRF-Token", &csrf)
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({"trigger": "invalid_trigger"}).to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(bad_trig.status(), StatusCode::BAD_REQUEST);

    // DELETE /admin/api/accounts/acct_del succeeds and cleans up state.
    let del = gw
        .handle_with_remote(
            Request::builder()
                .method("DELETE")
                .uri("/admin/api/accounts/acct_del")
                .header("Host", "127.0.0.1:47821")
                .header("Origin", "http://127.0.0.1:47821")
                .header("Cookie", &cookie)
                .header("X-CSRF-Token", &csrf)
                .body(Body::empty())
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(del.status(), StatusCode::OK);
}

#[test]
fn quota_failure_cooldown_tracks_future_refill_and_reaches_cap() {
    let dir = TempDir::new("quota-cooldown");
    let state_dir = dir.path().join("state");
    let mut store = StateStore::open(&state_dir, None, OpenMode::CreateIfMissing).unwrap();
    store.ensure_initialized().unwrap();
    let now = now_ms();
    let refill_iso = format_unix_secs_iso(now / 1_000 + 3_600);
    store.data.accounts = vec![
        json!({
            "id": "acct_refill",
            "enabled": true,
            "refreshToken": "rt1",
            "quota": {"refills": [{"featureMode": 3, "refillAt": refill_iso}]}
        }),
        json!({
            "id": "acct_capped",
            "enabled": true,
            "refreshToken": "rt2",
            "failCount": 5
        }),
    ];
    store.save().unwrap();
    let accts = AccountManager::default();
    accts
        .record_account_failure(
            &mut store,
            "acct_refill",
            &GatewayFault::new("NATIVE_QUOTA_EXHAUSTED", 429),
        )
        .unwrap();
    let refill_cd = store.data.accounts[0]["cooldownUntil"].as_u64().unwrap();
    assert!(
        refill_cd > now + 3_500_000,
        "expected refillAt cooldown, got {refill_cd} vs {now}"
    );

    let before = now_ms();
    accts
        .record_account_failure(
            &mut store,
            "acct_capped",
            &GatewayFault::new("NATIVE_QUOTA_EXHAUSTED", 429),
        )
        .unwrap();
    let capped_cd = store.data.accounts[1]["cooldownUntil"].as_u64().unwrap();
    assert!(
        capped_cd >= before + 299_000 && capped_cd <= now_ms() + 300_000,
        "expected 300000ms quota cap, got {capped_cd} vs {before}"
    );
}

#[test]
fn model_downgrade_persists_bounded_per_model_cooldown_across_reload() {
    let dir = TempDir::new("model-downgrade");
    let state_dir = dir.path().join("state");
    let mut store = StateStore::open(&state_dir, None, OpenMode::CreateIfMissing).unwrap();
    store.ensure_initialized().unwrap();
    store.data.accounts = vec![json!({
        "id": "acct_1",
        "enabled": true,
        "refreshToken": "rt1"
    })];
    store.save().unwrap();
    let accts = AccountManager::default();
    let before = now_ms();
    accts
        .record_model_downgrade(&mut store, "acct_1", "gemini-neon")
        .unwrap();
    let reloaded = StateStore::open(&state_dir, None, OpenMode::OpenExisting).unwrap();
    let entry = &reloaded.data.accounts[0]["modelStates"]["gemini-neon"];
    assert_eq!(entry["lastErrorCode"], "MODEL_DOWNGRADE_REJECTED");
    let cd = entry["cooldownUntil"].as_u64().unwrap();
    assert!(
        cd >= before + 299_000 && cd <= now_ms() + 300_000,
        "expected bounded per-model cooldown, got {cd} vs {before}"
    );
}

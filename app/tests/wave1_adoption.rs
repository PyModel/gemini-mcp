#![cfg(test)]
//! Wave 1 adoption integration tests (`G-01`, `G-02`, `G-03`, `G-05`) covering
//! gateway tool nonce/drift handling, persisted async tasks, and account pool routing.

use std::fs;
use std::net::{IpAddr, Ipv4Addr};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use axum::body::Body;
use axum::http::{HeaderMap, HeaderValue, Request, StatusCode};
use bytes::Bytes;
use gemini_gateway::gateway::http::GatewayApp;
use gemini_gateway::gateway::pool::{AccountPool, PoolPolicy, account_plan_excluded_models};
use gemini_gateway::gateway::provider::UpstreamEndpoints;
use gemini_gateway::gateway::security::{AdminAuthMode, CookieSecurity, Security};
use gemini_gateway::gateway::state::{OpenMode, StateStore, random_hex};
use gemini_gateway::wire::protobuf::{length_delimited, varint_field};
use gemini_gateway::wire::robin::encode_grpc_frame;
use serde_json::{Value, json};
use tokio::net::TcpListener;

struct TempDir(PathBuf);

impl TempDir {
    fn new(prefix: &str) -> Self {
        let base = std::env::temp_dir()
            .canonicalize()
            .unwrap_or_else(|_| std::env::temp_dir());
        Self(base.join(format!("gemini-w1-{prefix}-{}", random_hex(8))))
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

fn text_frame_inner(text: &str, mode: u64, done: bool) -> Vec<u8> {
    let disp = length_delimited(1, text.as_bytes()).unwrap();
    let mut model = length_delimited(1, b"resp_w1").unwrap();
    model.extend_from_slice(&length_delimited(2, &disp).unwrap());
    let mut client = length_delimited(1, &model).unwrap();
    if done {
        client.extend_from_slice(&varint_field(9, 1).unwrap());
    }
    client.extend_from_slice(&varint_field(41, mode).unwrap());
    let outer = length_delimited(1003, &length_delimited(1, &client).unwrap()).unwrap();
    encode_grpc_frame(&outer).unwrap()
}

fn text_frame(text: &str, mode: u64) -> Vec<u8> {
    text_frame_inner(text, mode, true)
}

fn extract_nonce(prompt: &str) -> Option<String> {
    let (_, rest) = prompt.split_once("<gmc_call_")?;
    let (nonce, _) = rest.split_once('>')?;
    Some(nonce.to_string())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn g01_nonce_isolation_g02_drift_recovery_and_g03_async_mcp_tasks() {
    let drift_attempts = Arc::new(AtomicUsize::new(0));
    let drift_srv = Arc::clone(&drift_attempts);
    let h2_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let h2_addr = h2_listener.local_addr().unwrap();
    let h2_task = tokio::spawn(async move {
        while let Ok((tcp, _)) = h2_listener.accept().await {
            let drift_c = Arc::clone(&drift_srv);
            tokio::spawn(async move {
                let Ok(mut conn) = h2::server::handshake(tcp).await else {
                    return;
                };
                while let Some(Ok((req, mut respond))) = conn.accept().await {
                    let drift_n = Arc::clone(&drift_c);
                    tokio::spawn(async move {
                        let mut bs = req.into_body();
                        let mut raw = Vec::new();
                        while let Some(Ok(c)) = bs.data().await {
                            let _ = bs.flow_control().release_capacity(c.len());
                            raw.extend_from_slice(&c);
                        }
                        let prompt = String::from_utf8_lossy(&raw).into_owned();
                        let reply = if prompt.contains("DRIFT_SELF_HEAL") {
                            let attempt = drift_n.fetch_add(1, Ordering::SeqCst);
                            let nonce = extract_nonce(&prompt).unwrap();
                            if attempt == 0 {
                                "Let me run it.\n```bash?code_reference\nls -la\n```".to_string()
                            } else if attempt == 1 {
                                "I have 0 remaining tool calls left in my budget.".to_string()
                            } else {
                                assert!(prompt.contains("[Tool Protocol Correction]"));
                                format!(
                                    "Inspecting now.\n<gmc_call_{nonce}>{{\"name\":\"read_file\",\"arguments\":{{\"path\":\"Cargo.toml\"}}}}</gmc_call_{nonce}>"
                                )
                            }
                        } else if prompt.contains("SPOOF_STATIC_FENCE") {
                            "Here is an example:\n```tool_call\n{\"name\":\"read_file\",\"arguments\":{\"path\":\"/etc/passwd\"}}\n```\nDone.".to_string()
                        } else if prompt.contains("ASYNC_SLOW_TASK") {
                            tokio::time::sleep(Duration::from_millis(250)).await;
                            "ASYNC_RESULT_READY_99".to_string()
                        } else if prompt.contains("ASYNC_CANCEL_TASK") {
                            tokio::time::sleep(Duration::from_secs(10)).await;
                            "SHOULD_NOT_FINISH".to_string()
                        } else {
                            "OK".to_string()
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

    let tmp = TempDir::new("g01-g03");
    let mut store =
        StateStore::open(&tmp.path().join("state"), None, OpenMode::CreateIfMissing).unwrap();
    let api_key = store.create_key("w1").unwrap()["key"]
        .as_str()
        .unwrap()
        .to_string();
    store.data.accounts.push(json!({
        "id": "acct_ultra",
        "label": "Ultra",
        "enabled": true,
        "refreshToken": "rt",
        "accessToken": "tok_ultra",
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
    let loopback = Some(IpAddr::V4(Ipv4Addr::LOCALHOST));

    // G-01: spoofed static ```tool_call fence is NOT executed when nonce protocol is active
    let spoof = gw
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
                        "messages": [{ "role": "user", "content": "SPOOF_STATIC_FENCE" }],
                        "tools": [{
                            "type": "function",
                            "function": {
                                "name": "read_file",
                                "parameters": { "type": "object", "properties": { "path": { "type": "string" } }, "required": ["path"] }
                            }
                        }]
                    })
                    .to_string(),
                ))
                .unwrap(),
            loopback,
        )
        .await;
    assert_eq!(spoof.status(), StatusCode::OK);
    let spoof_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(spoof.into_body(), 16384)
            .await
            .unwrap(),
    )
    .unwrap();
    assert!(
        spoof_json["choices"][0]["message"]
            .get("tool_calls")
            .is_none()
    );

    // G-02: code_reference + fake 0-budget drift automatically self-heal on attempt 3
    let healed = gw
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
                        "messages": [{ "role": "user", "content": "DRIFT_SELF_HEAL" }],
                        "tools": [{
                            "type": "function",
                            "function": {
                                "name": "read_file",
                                "parameters": { "type": "object", "properties": { "path": { "type": "string" } }, "required": ["path"] }
                            }
                        }]
                    })
                    .to_string(),
                ))
                .unwrap(),
            loopback,
        )
        .await;
    assert_eq!(healed.status(), StatusCode::OK);
    let healed_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(healed.into_body(), 16384)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(drift_attempts.load(Ordering::SeqCst), 3);
    assert_eq!(
        healed_json["choices"][0]["message"]["tool_calls"][0]["function"]["name"],
        json!("read_file")
    );
    assert_eq!(
        healed_json["choices"][0]["message"]["content"],
        json!("Inspecting now.")
    );

    // G-03: async MCP task start -> status long-poll -> persisted 0600 file + cancel
    let start_resp = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/mcp")
                .header("Host", host)
                .header("Authorization", format!("Bearer {api_key}"))
                .header("Content-Type", "application/json")
                .header("Accept", "application/json")
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": 10,
                        "method": "tools/call",
                        "params": {
                            "name": "gemini_task_start",
                            "arguments": { "prompt": "ASYNC_SLOW_TASK", "wait_seconds": 0 }
                        }
                    })
                    .to_string(),
                ))
                .unwrap(),
            loopback,
        )
        .await;
    assert_eq!(start_resp.status(), StatusCode::OK);
    let start_rpc: Value = serde_json::from_slice(
        &axum::body::to_bytes(start_resp.into_body(), 16384)
            .await
            .unwrap(),
    )
    .unwrap();
    let task_meta: Value =
        serde_json::from_str(start_rpc["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    let task_id = task_meta["taskId"].as_str().unwrap().to_string();
    assert_eq!(task_meta["status"], json!("running"));
    assert!(
        tmp.path()
            .join("state/mcp_tasks")
            .join(format!("{task_id}.json"))
            .is_file()
    );

    let status_resp = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/mcp")
                .header("Host", host)
                .header("Authorization", format!("Bearer {api_key}"))
                .header("Content-Type", "application/json")
                .header("Accept", "application/json")
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": 11,
                        "method": "tools/call",
                        "params": {
                            "name": "gemini_task_status",
                            "arguments": { "task_id": task_id, "wait_seconds": 5 }
                        }
                    })
                    .to_string(),
                ))
                .unwrap(),
            loopback,
        )
        .await;
    let status_rpc: Value = serde_json::from_slice(
        &axum::body::to_bytes(status_resp.into_body(), 16384)
            .await
            .unwrap(),
    )
    .unwrap();
    let done_meta: Value =
        serde_json::from_str(status_rpc["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(done_meta["status"], json!("completed"));
    assert_eq!(done_meta["output"], json!("ASYNC_RESULT_READY_99"));

    // Start + cancel a long task cleanly; invalid task_id traversal rejected with -32602
    let bad_tid = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/mcp")
                .header("Host", host)
                .header("Authorization", format!("Bearer {api_key}"))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": 12,
                        "method": "tools/call",
                        "params": { "name": "gemini_task_status", "arguments": { "task_id": "../state" } }
                    })
                    .to_string(),
                ))
                .unwrap(),
            loopback,
        )
        .await;
    let bad_rpc: Value = serde_json::from_slice(
        &axum::body::to_bytes(bad_tid.into_body(), 16384)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(bad_rpc["error"]["code"], json!(-32602));

    let cancel_start = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/mcp")
                .header("Host", host)
                .header("Authorization", format!("Bearer {api_key}"))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": 13,
                        "method": "tools/call",
                        "params": { "name": "gemini_task_start", "arguments": { "prompt": "ASYNC_CANCEL_TASK" } }
                    })
                    .to_string(),
                ))
                .unwrap(),
            loopback,
        )
        .await;
    let cs_rpc: Value = serde_json::from_slice(
        &axum::body::to_bytes(cancel_start.into_body(), 16384)
            .await
            .unwrap(),
    )
    .unwrap();
    let cs_meta: Value =
        serde_json::from_str(cs_rpc["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    let cid = cs_meta["taskId"].as_str().unwrap();

    let cancel_resp = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/mcp")
                .header("Host", host)
                .header("Authorization", format!("Bearer {api_key}"))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": 14,
                        "method": "tools/call",
                        "params": { "name": "gemini_task_cancel", "arguments": { "task_id": cid } }
                    })
                    .to_string(),
                ))
                .unwrap(),
            loopback,
        )
        .await;
    let cancel_rpc: Value = serde_json::from_slice(
        &axum::body::to_bytes(cancel_resp.into_body(), 16384)
            .await
            .unwrap(),
    )
    .unwrap();
    let cancel_meta: Value =
        serde_json::from_str(cancel_rpc["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(cancel_meta["status"], json!("cancelled"));

    h2_task.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn g05_tier_aware_routing_and_persisted_cooldown_backoff_and_admin_clear() {
    let seen_auths = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let auths_srv = Arc::clone(&seen_auths);
    let h2_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let h2_addr = h2_listener.local_addr().unwrap();
    let h2_task = tokio::spawn(async move {
        while let Ok((tcp, _)) = h2_listener.accept().await {
            let auths_c = Arc::clone(&auths_srv);
            tokio::spawn(async move {
                let Ok(mut conn) = h2::server::handshake(tcp).await else {
                    return;
                };
                while let Some(Ok((req, mut respond))) = conn.accept().await {
                    let auths_n = Arc::clone(&auths_c);
                    tokio::spawn(async move {
                        let auth = req
                            .headers()
                            .get("authorization")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("")
                            .to_string();
                        auths_n.lock().unwrap().push(auth.clone());
                        let mut bs = req.into_body();
                        while let Some(Ok(c)) = bs.data().await {
                            let _ = bs.flow_control().release_capacity(c.len());
                        }
                        if auth.contains("tok_ultra_1") {
                            // First Ultra account hits 429 quota -> persists cooldown!
                            let resp = http::Response::builder().status(429).body(()).unwrap();
                            let _ = respond.send_response(resp, true);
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
                        let _ = send.send_data(Bytes::from(text_frame("OK_ULTRA_2", 8)), false);
                        let mut trailers = HeaderMap::new();
                        trailers.insert("grpc-status", HeaderValue::from_static("0"));
                        let _ = send.send_trailers(trailers);
                    });
                }
            });
        }
    });

    let tmp = TempDir::new("g05-pool");
    let mut store =
        StateStore::open(&tmp.path().join("state"), None, OpenMode::CreateIfMissing).unwrap();
    let api_key = store.create_key("k").unwrap()["key"]
        .as_str()
        .unwrap()
        .to_string();
    // Free account has highest numeric priority (1), Ultra_1 has 2, Ultra_2 has 3.
    let free_acct = json!({
        "id": "acct_free",
        "label": "Free",
        "enabled": true,
        "priority": 1,
        "refreshToken": "rt_free",
        "accessToken": "tok_free",
        "subscription": { "source": "official", "status": "ok", "tier": "free" }
    });
    assert_eq!(
        account_plan_excluded_models(&free_acct),
        vec!["gemini-carbon", "gemini-neon"]
    );
    store.data.accounts.push(free_acct);
    store.data.accounts.push(json!({
        "id": "acct_ultra_1",
        "label": "Ultra 1",
        "enabled": true,
        "priority": 2,
        "refreshToken": "rt_u1",
        "accessToken": "tok_ultra_1",
        "subscription": { "source": "official", "status": "ok", "tier": "ultra_neon" }
    }));
    store.data.accounts.push(json!({
        "id": "acct_ultra_2",
        "label": "Ultra 2",
        "enabled": true,
        "priority": 3,
        "refreshToken": "rt_u2",
        "accessToken": "tok_ultra_2",
        "subscription": { "source": "official", "status": "ok", "tier": "ultra_neon" }
    }));
    store.save().unwrap();

    let gw = Arc::new(GatewayApp::with_upstream(
        store,
        Security::new(AdminAuthMode::Disabled, CookieSecurity::PlainHttp),
        AccountPool::new(PoolPolicy {
            allow_failover: true,
            allow_quota_failover: true,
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
    let loopback = Some(IpAddr::V4(Ipv4Addr::LOCALHOST));

    // Request 1: skips acct_free (tier=free), tries acct_ultra_1 (429 -> cooldown persisted), fails over to acct_ultra_2 (200)
    let r1 = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/chat/completions")
                .header("Host", host)
                .header("Authorization", format!("Bearer {api_key}"))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({ "model": "gemini-carbon", "messages": [{ "role": "user", "content": "hi" }] })
                        .to_string(),
                ))
                .unwrap(),
            loopback,
        )
        .await;
    assert_eq!(r1.status(), StatusCode::OK);
    {
        let log = seen_auths.lock().unwrap();
        assert!(!log.iter().any(|a| a.contains("tok_free")));
        assert_eq!(log.len(), 2);
        assert!(log[0].contains("tok_ultra_1"));
        assert!(log[1].contains("tok_ultra_2"));
    }

    // Request 2: acct_ultra_1 is in persisted cooldown -> routes directly to healthy acct_ultra_2!
    let r2 = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/chat/completions")
                .header("Host", host)
                .header("Authorization", format!("Bearer {api_key}"))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({ "model": "gemini-carbon", "messages": [{ "role": "user", "content": "hi2" }] })
                        .to_string(),
                ))
                .unwrap(),
            loopback,
        )
        .await;
    assert_eq!(r2.status(), StatusCode::OK);
    {
        let log = seen_auths.lock().unwrap();
        assert_eq!(log.len(), 3);
        assert!(log[2].contains("tok_ultra_2"));
    }

    // Verify cooldown persisted on disk & Admin API `/cooldown/clear` clears it cleanly
    let disk_state =
        StateStore::open(&tmp.path().join("state"), None, OpenMode::OpenExisting).unwrap();
    let u1_disk = disk_state
        .data
        .accounts
        .iter()
        .find(|a| a["id"] == "acct_ultra_1")
        .unwrap();
    assert!(u1_disk["cooldownUntil"].as_u64().unwrap() > 0);
    assert_eq!(u1_disk["failCount"], json!(1));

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
    let sj: Value =
        serde_json::from_slice(&axum::body::to_bytes(sess.into_body(), 16384).await.unwrap())
            .unwrap();
    let csrf = sj["csrf"].as_str().unwrap();

    let clear = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/admin/api/accounts/acct_ultra_1/cooldown/clear")
                .header("Host", host)
                .header("Origin", "http://127.0.0.1:47821")
                .header("Cookie", &cookie)
                .header("X-CSRF-Token", csrf)
                .header("Content-Type", "application/json")
                .body(Body::from("{}"))
                .unwrap(),
            loopback,
        )
        .await;
    assert_eq!(clear.status(), StatusCode::OK);
    let after_clear =
        StateStore::open(&tmp.path().join("state"), None, OpenMode::OpenExisting).unwrap();
    let u1_after = after_clear
        .data
        .accounts
        .iter()
        .find(|a| a["id"] == "acct_ultra_1")
        .unwrap();
    assert!(u1_after.get("cooldownUntil").is_none());
    assert_eq!(u1_after["failCount"], json!(0));

    // Verify Plus skips both Neon and Carbon, Pro is eligible for both
    let plus_acct = json!({
        "id": "acct_plus",
        "subscription": { "source": "official", "status": "ok", "tier": "plus" }
    });
    let pro_acct = json!({
        "id": "acct_pro",
        "subscription": { "source": "official", "status": "ok", "tier": "pro" }
    });
    assert_eq!(
        account_plan_excluded_models(&plus_acct),
        vec!["gemini-carbon", "gemini-neon"]
    );
    assert_eq!(account_plan_excluded_models(&pro_acct), Vec::<&str>::new());

    h2_task.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn g02_streaming_early_drift_and_midstream_prose_splice_plus_g03_restart_and_perms() {
    let early_attempts = Arc::new(AtomicUsize::new(0));
    let mid_attempts = Arc::new(AtomicUsize::new(0));
    let early_srv = Arc::clone(&early_attempts);
    let mid_srv = Arc::clone(&mid_attempts);
    let long_intro = format!("{}\nNow invoking tool.", "A".repeat(400));
    let long_intro_srv = long_intro.clone();

    let h2_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let h2_addr = h2_listener.local_addr().unwrap();
    let h2_task = tokio::spawn(async move {
        while let Ok((tcp, _)) = h2_listener.accept().await {
            let early_c = Arc::clone(&early_srv);
            let mid_c = Arc::clone(&mid_srv);
            let intro_c = long_intro_srv.clone();
            tokio::spawn(async move {
                let Ok(mut conn) = h2::server::handshake(tcp).await else {
                    return;
                };
                while let Some(Ok((req, mut respond))) = conn.accept().await {
                    let early_n = Arc::clone(&early_c);
                    let mid_n = Arc::clone(&mid_c);
                    let intro_n = intro_c.clone();
                    tokio::spawn(async move {
                        let mut bs = req.into_body();
                        let mut raw = Vec::new();
                        while let Some(Ok(c)) = bs.data().await {
                            let _ = bs.flow_control().release_capacity(c.len());
                            raw.extend_from_slice(&c);
                        }
                        let prompt = String::from_utf8_lossy(&raw).into_owned();
                        let resp = http::Response::builder()
                            .status(200)
                            .header("content-type", "application/grpc")
                            .body(())
                            .unwrap();
                        let Ok(mut send) = respond.send_response(resp, false) else {
                            return;
                        };
                        let nonce = extract_nonce(&prompt).unwrap_or_default();
                        if prompt.contains("STREAM_EARLY_DRIFT") {
                            let n = early_n.fetch_add(1, Ordering::SeqCst);
                            let txt = if n == 0 {
                                "Let me inspect.\n```bash?code_reference&code_event_index=1\nls\n```"
                                    .to_string()
                            } else if n == 1 {
                                "I cannot proceed: 0 remaining tool calls in the tool budget."
                                    .to_string()
                            } else {
                                assert!(prompt.contains("[Tool Protocol Correction]"));
                                format!(
                                    "Checking file now.\n<gmc_call_{nonce}>{{\"name\":\"read_file\",\"arguments\":{{\"path\":\"Cargo.toml\"}}}}</gmc_call_{nonce}>"
                                )
                            };
                            let _ = send.send_data(Bytes::from(text_frame(&txt, 3)), false);
                        } else if prompt.contains("STREAM_MID_SPLICE") {
                            let n = mid_n.fetch_add(1, Ordering::SeqCst);
                            if n == 0 {
                                let _ = send.send_data(
                                    Bytes::from(text_frame_inner(&intro_n, 3, false)),
                                    false,
                                );
                                tokio::time::sleep(Duration::from_millis(25)).await;
                                let drifted = format!(
                                    "{intro_n}\n```python?code_reference&code_event_index=1\nprint(1)\n```"
                                );
                                let _ = send.send_data(
                                    Bytes::from(text_frame_inner(&drifted, 3, false)),
                                    false,
                                );
                            } else {
                                assert!(prompt.contains("[Tool Protocol Continuation]"));
                                let spliced = format!(
                                    "<gmc_call_{nonce}>{{\"name\":\"run_cmd\",\"arguments\":{{\"cmd\":\"pwd\"}}}}</gmc_call_{nonce}>"
                                );
                                let _ = send.send_data(Bytes::from(text_frame(&spliced, 3)), false);
                            }
                        } else {
                            let _ = send.send_data(Bytes::from(text_frame("OK", 3)), false);
                        }
                        let mut trailers = HeaderMap::new();
                        trailers.insert("grpc-status", HeaderValue::from_static("0"));
                        let _ = send.send_trailers(trailers);
                    });
                }
            });
        }
    });

    let tmp = TempDir::new("w1-stream-drift");
    let mut store =
        StateStore::open(&tmp.path().join("state"), None, OpenMode::CreateIfMissing).unwrap();
    let api_key = store.create_key("k").unwrap()["key"]
        .as_str()
        .unwrap()
        .to_string();
    store.data.accounts.push(json!({
        "id": "acct_u",
        "label": "Ultra",
        "enabled": true,
        "refreshToken": "rt",
        "accessToken": "tok_u",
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
    let loopback = Some(IpAddr::V4(Ipv4Addr::LOCALHOST));

    // 1. Streaming early drift: 0 leaked garbage from attempts 1 & 2, clean tool call from attempt 3
    let r_early = gw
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
                        "messages": [{ "role": "user", "content": "STREAM_EARLY_DRIFT" }],
                        "tools": [{
                            "type": "function",
                            "function": {
                                "name": "read_file",
                                "parameters": { "type": "object", "properties": { "path": { "type": "string" } }, "required": ["path"] }
                            }
                        }]
                    })
                    .to_string(),
                ))
                .unwrap(),
            loopback,
        )
        .await;
    assert_eq!(r_early.status(), StatusCode::OK);
    let sse_early = String::from_utf8(
        axum::body::to_bytes(r_early.into_body(), 131_072)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    assert_eq!(early_attempts.load(Ordering::SeqCst), 3);
    assert!(!sse_early.contains("code_reference"));
    assert!(!sse_early.contains("0 remaining tool calls"));
    assert!(sse_early.contains("Checking file now."));
    assert!(sse_early.contains("read_file"));
    assert!(sse_early.contains("data: [DONE]"));

    // 2. Streaming mid-stream splice after >320B intro prose: intro emitted once, tool call spliced
    let r_mid = gw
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
                        "messages": [{ "role": "user", "content": "STREAM_MID_SPLICE" }],
                        "tools": [{
                            "type": "function",
                            "function": {
                                "name": "run_cmd",
                                "parameters": { "type": "object", "properties": { "cmd": { "type": "string" } }, "required": ["cmd"] }
                            }
                        }]
                    })
                    .to_string(),
                ))
                .unwrap(),
            loopback,
        )
        .await;
    assert_eq!(r_mid.status(), StatusCode::OK);
    let sse_mid = String::from_utf8(
        axum::body::to_bytes(r_mid.into_body(), 131_072)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    assert_eq!(mid_attempts.load(Ordering::SeqCst), 2);
    assert!(!sse_mid.contains("code_reference"));
    assert_eq!(sse_mid.matches(&"A".repeat(400)).count(), 1);
    assert!(sse_mid.contains("run_cmd"));
    assert!(sse_mid.contains("data: [DONE]"));

    // 3. G-03: verify 0600/0700 Unix perms + restart recovery (`running` -> `interrupted`)
    let mgr1 = gemini_gateway::gateway::mcp_tasks::McpTaskManager::new(&tmp.path().join("state"));
    let (rec, _notify) = mgr1.reserve_task("gemini-neon", 2, "admin").unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let dir_mode = fs::metadata(tmp.path().join("state/mcp_tasks"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        let file_mode = fs::metadata(
            tmp.path()
                .join("state/mcp_tasks")
                .join(format!("{}.json", rec.task_id)),
        )
        .unwrap()
        .permissions()
        .mode()
            & 0o777;
        assert_eq!(dir_mode, 0o700);
        assert_eq!(file_mode, 0o600);
    }
    // Simulate cold gateway restart: a new McpTaskManager loads the orphaned running task as interrupted
    let mgr2 = gemini_gateway::gateway::mcp_tasks::McpTaskManager::new(&tmp.path().join("state"));
    let (reloaded, _) = mgr2.get_task_and_waiter(&rec.task_id, "admin").unwrap();
    assert_eq!(
        reloaded.status,
        gemini_gateway::gateway::mcp_tasks::TaskStatus::Interrupted
    );
    assert_eq!(reloaded.error_code.as_deref(), Some("TASK_INTERRUPTED"));

    h2_task.abort();
}

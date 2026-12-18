#![cfg(test)]
#![expect(
    dead_code,
    reason = "shared harness helpers are used selectively across suites"
)]

//! Wave 2 MCP & ops regression tests: redaction, CORS, `HEAD` probes, telemetry export/explain,
//! CLI `check`/`models`, and MCP sessions/replay/annotations/cancellation/stdio cleanup.

#[path = "key_support/mod.rs"]
mod key_support;
#[path = "support/mod.rs"]
mod support;

use std::io::{BufRead, BufReader, Write};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::routing::post;
use gemini_gateway::gateway::environment::EnvSnapshot;
use gemini_gateway::gateway::http::{CorsConfig, GatewayApp};
use gemini_gateway::gateway::pool::{AccountPool, PoolPolicy};
use gemini_gateway::gateway::provider::UpstreamEndpoints;
use gemini_gateway::gateway::redact::redact_diagnostic;
use gemini_gateway::gateway::security::{AdminAuthMode, CookieSecurity, Security};
use gemini_gateway::gateway::state::{OpenMode, StateStore};
use gemini_gateway::gateway::telemetry_export::no_formula;
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::Barrier;

use key_support::{chat, harness, harness_with_env, two_accounts};
use support::TempDir;

fn isolated_cli_cmd(cwd: &std::path::Path) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_gemini-gateway"));
    cmd.env_clear().current_dir(cwd);
    #[cfg(windows)]
    if let Some(root) = std::env::var_os("SystemRoot") {
        cmd.env("SystemRoot", root);
    }
    cmd
}

#[test]
fn redaction_and_secret_free_debug_and_formula_escape() {
    let diag = redact_diagnostic(
        "Bearer gsk_supersecret123 https://user:pw@example.com/p?tok=x&key=gsk_abc \x1b[31mhi\x1b[0m",
    );
    assert!(!diag.contains("gsk_supersecret123"), "{diag}");
    assert!(!diag.contains("user:pw"), "{diag}");
    assert!(!diag.contains("tok=x"), "{diag}");
    assert!(!diag.contains("gsk_abc"), "{diag}");
    assert!(!diag.contains('\x1b'), "{diag}");
    assert!(diag.contains("https://example.com/p"), "{diag}");

    let env = EnvSnapshot::from_pairs([
        ("GEMINI_GATEWAY_API_KEY", "gsk_env_secret_xyz"),
        ("GATEWAY_ADMIN_PASSWORD", "pw_env_secret_xyz"),
    ]);
    let env_dbg = format!("{env:?}");
    assert!(!env_dbg.contains("gsk_env_secret_xyz"), "{env_dbg}");
    assert!(!env_dbg.contains("pw_env_secret_xyz"), "{env_dbg}");

    let sec = Security::new(AdminAuthMode::Required, CookieSecurity::PlainHttp);
    let sec_dbg = format!("{sec:?}");
    assert!(!sec_dbg.contains("secret"));

    let tmp = TempDir::new("w2-dbg");
    let mut store = StateStore::open(
        &tmp.path().join("state"),
        Some("adminpass123456"),
        OpenMode::CreateIfMissing,
    )
    .unwrap();
    store.data.accounts.push(json!({
        "id": "acct_x",
        "email": "private@example.com",
        "refreshToken": "1//very_secret_rt"
    }));
    let data_dbg = format!("{:?}", store.data);
    assert!(!data_dbg.contains("very_secret_rt"), "{data_dbg}");

    assert_eq!(no_formula("=SUM(1,1)"), "'=SUM(1,1)");
    assert_eq!(no_formula("+cmd"), "'+cmd");
    assert_eq!(no_formula("-1"), "'-1");
    assert_eq!(no_formula("@foo"), "'@foo");
    assert_eq!(no_formula("normal"), "normal");
}

#[tokio::test]
async fn cors_preflight_admin_exclusion_and_head_probes() {
    let tmp = TempDir::new("w2-cors");
    let env = EnvSnapshot::from_pairs([("GATEWAY_CORS_ORIGINS", "https://app.example.com")]);
    let store = StateStore::open(
        &tmp.path().join("state"),
        Some("adminpass123456"),
        OpenMode::CreateIfMissing,
    )
    .unwrap();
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
    gw.cors = CorsConfig::from_env(&env);

    // Allowed origin preflight on API route -> 204 + Vary: Origin + Allow-Origin.
    let pre = gw
        .handle_with_remote(
            axum::http::Request::builder()
                .method("OPTIONS")
                .uri("/v1/chat/completions")
                .header("Host", "127.0.0.1:47821")
                .header("Origin", "https://app.example.com")
                .header("Access-Control-Request-Method", "POST")
                .header(
                    "Access-Control-Request-Headers",
                    "authorization,content-type",
                )
                .body(Body::empty())
                .unwrap(),
            None,
        )
        .await;
    assert_eq!(pre.status(), StatusCode::NO_CONTENT);
    assert_eq!(
        pre.headers().get("access-control-allow-origin").unwrap(),
        "https://app.example.com"
    );
    assert!(
        pre.headers()
            .get("vary")
            .unwrap()
            .to_str()
            .unwrap()
            .to_ascii_lowercase()
            .contains("origin")
    );

    // /admin/* strictly excluded from CORS preflight.
    let adm = gw
        .handle_with_remote(
            axum::http::Request::builder()
                .method("OPTIONS")
                .uri("/admin/api/overview")
                .header("Host", "127.0.0.1:47821")
                .header("Origin", "https://app.example.com")
                .header("Access-Control-Request-Method", "GET")
                .body(Body::empty())
                .unwrap(),
            None,
        )
        .await;
    assert!(adm.headers().get("access-control-allow-origin").is_none());

    // Dot-segment traversal into /admin/* must never receive CORS headers.
    let trav = gw
        .handle_with_remote(
            axum::http::Request::builder()
                .method("GET")
                .uri("/v1/../admin/api/overview")
                .header("Host", "127.0.0.1:47821")
                .header("Origin", "https://app.example.com")
                .body(Body::empty())
                .unwrap(),
            None,
        )
        .await;
    assert!(trav.headers().get("access-control-allow-origin").is_none());

    // HEAD /health -> 200 empty body; HEAD /ready -> 503 empty body (no accounts).
    let hh = gw
        .handle_with_remote(
            axum::http::Request::builder()
                .method("HEAD")
                .uri("/health")
                .header("Host", "127.0.0.1:47821")
                .body(Body::empty())
                .unwrap(),
            None,
        )
        .await;
    assert_eq!(hh.status(), StatusCode::OK);
    assert!(
        axum::body::to_bytes(hh.into_body(), 1024)
            .await
            .unwrap()
            .is_empty()
    );

    let hr = gw
        .handle_with_remote(
            axum::http::Request::builder()
                .method("HEAD")
                .uri("/ready")
                .header("Host", "127.0.0.1:47821")
                .body(Body::empty())
                .unwrap(),
            None,
        )
        .await;
    assert_eq!(hr.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert!(
        axum::body::to_bytes(hr.into_body(), 1024)
            .await
            .unwrap()
            .is_empty()
    );

    // HEAD /ready with rejected Host -> 403 empty body.
    let hr_bad = gw
        .handle_with_remote(
            axum::http::Request::builder()
                .method("HEAD")
                .uri("/ready")
                .header("Host", "evil.example.com")
                .body(Body::empty())
                .unwrap(),
            None,
        )
        .await;
    assert_eq!(hr_bad.status(), StatusCode::FORBIDDEN);
    assert!(
        axum::body::to_bytes(hr_bad.into_body(), 1024)
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn telemetry_export_explain_reload_and_cli_check_models() {
    let tmp = TempDir::new("w2-telem");
    let h = harness_with_env(
        tmp,
        two_accounts(),
        None,
        EnvSnapshot::from_pairs([("GATEWAY_TOKEN_PRICES", "gemini-neon=1.0/2.0")]),
    )
    .await;
    let (_, key) = h.issue_key(&json!({ "label": "k" })).await;

    // One streamed turn + one unary turn.
    let s_resp = h
        .raw(
            "POST",
            "/v1/chat/completions",
            &[("Authorization", &format!("Bearer {key}"))],
            Some(&json!({
                "model": "gemini-neon",
                "stream": true,
                "messages": [{ "role": "user", "content": "hi" }]
            })),
        )
        .await;
    assert_eq!(s_resp.status(), StatusCode::OK);
    let _ = axum::body::to_bytes(s_resp.into_body(), 1 << 20)
        .await
        .unwrap();

    let (st, _) = h
        .call(
            "POST",
            "/v1/chat/completions",
            ("Authorization", &format!("Bearer {key}")),
            Some(&chat("gemini-neon")),
        )
        .await;
    assert_eq!(st, StatusCode::OK);

    let (st, bad_st) = h
        .admin("GET", "/admin/api/requests?status=oops", None)
        .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "{bad_st}");

    let (st, list) = h
        .admin("GET", "/admin/api/requests?status=200&limit=10", None)
        .await;
    assert_eq!(st, StatusCode::OK, "{list}");
    let reqs = list["requests"].as_array().unwrap();
    assert!(reqs.len() >= 2, "{reqs:?}");
    let first_id = reqs[0]["id"].as_str().unwrap();

    let (st, one) = h
        .admin("GET", &format!("/admin/api/requests/{first_id}"), None)
        .await;
    assert_eq!(st, StatusCode::OK, "{one}");
    assert_eq!(one["request"]["id"], first_id);

    let csv_resp = h
        .raw(
            "GET",
            "/admin/api/requests/export?format=csv",
            &[("Cookie", h.cookie.as_str())],
            None,
        )
        .await;
    assert_eq!(csv_resp.status(), StatusCode::OK);
    let csv = String::from_utf8(
        axum::body::to_bytes(csv_resp.into_body(), 1 << 20)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    assert!(csv.starts_with("id,at,path,model,"), "{csv}");

    let (st, exp) = h
        .admin(
            "GET",
            "/admin/api/diagnostics/explain?model=gemini-neon",
            None,
        )
        .await;
    assert_eq!(st, StatusCode::OK, "{exp}");
    assert_eq!(exp["resolvedModel"], "gemini-neon");

    let (st, diag) = h.admin("GET", "/admin/api/diagnostics", None).await;
    assert_eq!(st, StatusCode::OK);
    assert!(diag.get("tokenPrices").is_some());

    let (st, ov) = h.admin("GET", "/admin/api/overview", None).await;
    assert_eq!(st, StatusCode::OK);
    assert!(ov.get("p50TtftMs").is_some() || ov.pointer("/metrics/p50TtftMs").is_some());

    let (st, rel) = h.admin("POST", "/admin/api/reload", Some(&json!({}))).await;
    assert_eq!(st, StatusCode::OK, "{rel}");

    // CLI check --json and models --json against temp GATEWAY_DATA_DIR.
    let chk = isolated_cli_cmd(h.tmp.path())
        .args(["check", "--json"])
        .env("GATEWAY_DATA_DIR", h.tmp.path().join("state"))
        .output()
        .unwrap();
    assert!(chk.status.success(), "{:?}", chk.stderr);
    let chk_j: Value = serde_json::from_slice(&chk.stdout).unwrap();
    assert!(chk_j.is_object());

    let mods = isolated_cli_cmd(h.tmp.path())
        .args(["models", "--json"])
        .env("GATEWAY_DATA_DIR", h.tmp.path().join("state"))
        .output()
        .unwrap();
    assert!(mods.status.success(), "{:?}", mods.stderr);
    let mods_j: Value = serde_json::from_slice(&mods.stdout).unwrap();
    assert!(mods_j.is_object());

    let mods_txt = isolated_cli_cmd(h.tmp.path())
        .args(["models"])
        .env("GATEWAY_DATA_DIR", h.tmp.path().join("state"))
        .env("GATEWAY_TOKEN_PRICES", "gemini-neon=1.0/2.0")
        .output()
        .unwrap();
    assert!(mods_txt.status.success(), "{:?}", mods_txt.stderr);
    let mods_out = String::from_utf8(mods_txt.stdout).unwrap();
    assert!(mods_out.contains("price=$1/2/1M"), "{mods_out}");

    let corrupt_dir = h.tmp.path().join("corrupt-state");
    std::fs::create_dir_all(&corrupt_dir).unwrap();
    std::fs::write(corrupt_dir.join("state.json"), "{not-json").unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&corrupt_dir, std::fs::Permissions::from_mode(0o700)).unwrap();
        std::fs::set_permissions(
            corrupt_dir.join("state.json"),
            std::fs::Permissions::from_mode(0o600),
        )
        .unwrap();
    }
    let corrupt_mods = isolated_cli_cmd(h.tmp.path())
        .args(["models"])
        .env("GATEWAY_DATA_DIR", &corrupt_dir)
        .output()
        .unwrap();
    assert!(!corrupt_mods.status.success());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mcp_sessions_isolation_replay_annotations_cancellation_and_stdio_cleanup() {
    let hold = Arc::new(Barrier::new(2));
    let h = harness("w2-mcp", two_accounts(), Some(Arc::clone(&hold))).await;
    let (_, key1) = h.issue_key(&json!({ "label": "k1" })).await;
    let (_, key2) = h
        .issue_key(&json!({ "label": "k2", "allowedModels": ["gemini-neon"] }))
        .await;

    // Missing Mcp-Session-Id on GET/DELETE -> 400 MCP_SESSION_ID_REQUIRED.
    let g_miss = h
        .raw(
            "GET",
            "/mcp",
            &[("Authorization", &format!("Bearer {key1}"))],
            None,
        )
        .await;
    assert_eq!(g_miss.status(), StatusCode::BAD_REQUEST);
    let d_miss = h
        .raw(
            "DELETE",
            "/mcp",
            &[("Authorization", &format!("Bearer {key1}"))],
            None,
        )
        .await;
    assert_eq!(d_miss.status(), StatusCode::BAD_REQUEST);

    // Initialize session for key1.
    let init = h
        .raw(
            "POST",
            "/mcp",
            &[("Authorization", &format!("Bearer {key1}"))],
            Some(&json!({ "jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {} })),
        )
        .await;
    assert_eq!(init.status(), StatusCode::OK);
    let sid = init
        .headers()
        .get("mcp-session-id")
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();

    // Owner isolation: key2 cannot touch key1's session -> 404.
    let foreign = h
        .raw(
            "POST",
            "/mcp",
            &[
                ("Authorization", &format!("Bearer {key2}")),
                ("Mcp-Session-Id", &sid),
            ],
            Some(&json!({ "jsonrpc": "2.0", "id": 2, "method": "ping" })),
        )
        .await;
    assert_eq!(foreign.status(), StatusCode::NOT_FOUND);

    // 1st GET /mcp succeeds, 2nd concurrent GET /mcp -> 409 MCP_SSE_ALREADY_OPEN.
    let sse1 = h
        .raw(
            "GET",
            "/mcp",
            &[
                ("Authorization", &format!("Bearer {key1}")),
                ("Mcp-Session-Id", &sid),
            ],
            None,
        )
        .await;
    assert_eq!(sse1.status(), StatusCode::OK);
    let sse2 = h
        .raw(
            "GET",
            "/mcp",
            &[
                ("Authorization", &format!("Bearer {key1}")),
                ("Mcp-Session-Id", &sid),
            ],
            None,
        )
        .await;
    assert_eq!(sse2.status(), StatusCode::CONFLICT);
    drop(sse1);

    // Last-Event-ID replay: send message while attached, then reconnect with Last-Event-ID: {sid}:0.
    let (k1_id, _) = h.issue_key(&json!({ "label": "k1_replay" })).await;
    let owner1 = format!("key:{k1_id}");
    let r_sid = h.gw.mcp_sessions.create_session(&owner1).unwrap();
    let (_, shut_rx) = tokio::sync::watch::channel(false);
    let r_rx =
        h.gw.mcp_sessions
            .attach_sse_stream(&r_sid, &owner1, None, shut_rx.clone())
            .unwrap();
    h.gw.mcp_sessions
        .send_sse_message(
            &r_sid,
            &owner1,
            &json!({ "jsonrpc": "2.0", "method": "notifications/tools/list_changed" }),
        )
        .await
        .unwrap();
    drop(r_rx);
    let mut r_rx2 =
        h.gw.mcp_sessions
            .attach_sse_stream(&r_sid, &owner1, Some(&format!("{r_sid}:0")), shut_rx)
            .unwrap();
    let mut replayed = String::new();
    while let Ok(Some(Ok(chunk))) =
        tokio::time::timeout(Duration::from_millis(50), r_rx2.recv()).await
    {
        replayed.push_str(&String::from_utf8_lossy(&chunk));
    }
    assert!(replayed.contains(&format!("id: {r_sid}:1")), "{replayed}");
    assert!(replayed.contains("tools/list_changed"), "{replayed}");
    drop(r_rx2);
    let _ = h.gw.mcp_sessions.close_session(&r_sid, &owner1);

    // tools/list annotations & outputSchema + grant-scoped filtering for key2.
    let (_, tl1) = h
        .call(
            "POST",
            "/mcp",
            ("Authorization", &format!("Bearer {key1}")),
            Some(&json!({ "jsonrpc": "2.0", "id": 3, "method": "tools/list", "params": {} })),
        )
        .await;
    let quota_tool = tl1["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["name"] == "gemini_quota")
        .unwrap();
    assert!(quota_tool.get("title").is_some());
    assert!(quota_tool.get("annotations").is_some());
    assert!(quota_tool.get("outputSchema").is_some());

    let (_, tl2) = h
        .call(
            "POST",
            "/mcp",
            ("Authorization", &format!("Bearer {key2}")),
            Some(&json!({ "jsonrpc": "2.0", "id": 4, "method": "tools/list", "params": {} })),
        )
        .await;
    let ask2 = tl2["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["name"] == "ask_gemini")
        .unwrap();
    assert_eq!(
        ask2["inputSchema"]["properties"]["model"]["enum"],
        json!(["gemini-neon"])
    );

    // gemini_quota returns structuredContent and omits isError.
    let (_, q_res) = h
        .call(
            "POST",
            "/mcp",
            ("Authorization", &format!("Bearer {key1}")),
            Some(&json!({
                "jsonrpc": "2.0",
                "id": 5,
                "method": "tools/call",
                "params": { "name": "gemini_quota", "arguments": {} }
            })),
        )
        .await;
    assert!(q_res["result"].get("isError").is_none(), "{q_res}");
    assert!(
        q_res["result"].get("structuredContent").is_some(),
        "{q_res}"
    );

    // Unknown tool -> JSON-RPC -32602.
    let (_, unk) = h
        .call(
            "POST",
            "/mcp",
            ("Authorization", &format!("Bearer {key1}")),
            Some(&json!({
                "jsonrpc": "2.0",
                "id": 6,
                "method": "tools/call",
                "params": { "name": "does_not_exist", "arguments": {} }
            })),
        )
        .await;
    assert_eq!(unk["error"]["code"], -32602, "{unk}");

    // Start in-flight unary ask_gemini, verify duplicate ID -> -32600, then cancel via notifications/cancelled.
    let gw_bg = Arc::clone(&h.gw);
    let key1_bg = key1.clone();
    let sid_bg = sid.clone();
    let in_flight = tokio::spawn(async move {
        let resp = gw_bg
            .handle_with_remote(
                axum::http::Request::builder()
                    .method("POST")
                    .uri("/mcp")
                    .header("Host", "127.0.0.1:47821")
                    .header("Authorization", format!("Bearer {key1_bg}"))
                    .header("Mcp-Session-Id", &sid_bg)
                    .header("Content-Type", "application/json")
                    .body(Body::from(
                        json!({
                            "jsonrpc": "2.0",
                            "id": 42,
                            "method": "tools/call",
                            "params": { "name": "ask_gemini", "arguments": { "prompt": "slow" } }
                        })
                        .to_string(),
                    ))
                    .unwrap(),
                None,
            )
            .await;
        axum::body::to_bytes(resp.into_body(), 1 << 20)
            .await
            .unwrap()
    });

    // Wait until upstream sees the turn.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while h.upstream.turns().is_empty() {
        assert!(
            !in_flight.is_finished(),
            "in-flight MCP request exited before reaching upstream"
        );
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for upstream turn"
        );
        tokio::task::yield_now().await;
    }

    let dup = h
        .raw(
            "POST",
            "/mcp",
            &[
                ("Authorization", &format!("Bearer {key1}")),
                ("Mcp-Session-Id", &sid),
            ],
            Some(&json!({
                "jsonrpc": "2.0",
                "id": 42,
                "method": "tools/call",
                "params": { "name": "ask_gemini", "arguments": { "prompt": "dup" } }
            })),
        )
        .await;
    let dup_j: Value = serde_json::from_slice(
        &axum::body::to_bytes(dup.into_body(), 1 << 16)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(dup_j["error"]["code"], -32600, "{dup_j}");

    let cancel = h
        .raw(
            "POST",
            "/mcp",
            &[
                ("Authorization", &format!("Bearer {key1}")),
                ("Mcp-Session-Id", &sid),
            ],
            Some(&json!({
                "jsonrpc": "2.0",
                "method": "notifications/cancelled",
                "params": { "requestId": 42 }
            })),
        )
        .await;
    assert_eq!(cancel.status(), StatusCode::ACCEPTED);
    let cancelled_body = tokio::time::timeout(Duration::from_secs(3), in_flight)
        .await
        .unwrap()
        .unwrap();
    assert!(
        String::from_utf8_lossy(&cancelled_body).contains("REQUEST_CANCELLED"),
        "{}",
        String::from_utf8_lossy(&cancelled_body)
    );

    // CLI stdio bridge captures Mcp-Session-Id on initialize and sends DELETE /mcp on EOF.
    let saw_delete = Arc::new(AtomicBool::new(false));
    let saw_delete_bg = Arc::clone(&saw_delete);
    let saw_sid_on_ping = Arc::new(AtomicBool::new(false));
    let saw_sid_bg = Arc::clone(&saw_sid_on_ping);
    let app = Router::new().route(
        "/mcp",
        post(move |hdrs: HeaderMap, axum::Json(req): axum::Json<Value>| {
            let saw_sid = Arc::clone(&saw_sid_bg);
            async move {
                let mut out_hdrs = HeaderMap::new();
                if req["method"] == "initialize" {
                    out_hdrs.insert(
                        "mcp-session-id",
                        HeaderValue::from_static("mcp_stdio_01234567"),
                    );
                    return (
                        StatusCode::OK,
                        out_hdrs,
                        axum::Json(json!({
                            "jsonrpc": "2.0",
                            "id": req["id"],
                            "result": {
                                "protocolVersion": "2025-11-25",
                                "capabilities": {},
                                "serverInfo": { "name": "t", "version": "1" }
                            }
                        })),
                    );
                }
                if hdrs.get("mcp-session-id").and_then(|v| v.to_str().ok())
                    == Some("mcp_stdio_01234567")
                {
                    saw_sid.store(true, Ordering::SeqCst);
                }
                (
                    StatusCode::OK,
                    out_hdrs,
                    axum::Json(json!({ "jsonrpc": "2.0", "id": req["id"], "result": {} })),
                )
            }
        })
        .delete(move |hdrs: HeaderMap| {
            let saw_delete = Arc::clone(&saw_delete_bg);
            async move {
                if hdrs.get("mcp-session-id").and_then(|v| v.to_str().ok())
                    == Some("mcp_stdio_01234567")
                {
                    saw_delete.store(true, Ordering::SeqCst);
                }
                StatusCode::NO_CONTENT
            }
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    let mut child = isolated_cli_cmd(h.tmp.path())
        .arg("mcp")
        .env("GEMINI_GATEWAY_URL", format!("http://{addr}"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    let mut stdout = BufReader::new(child.stdout.take().unwrap());
    writeln!(
        stdin,
        "{}",
        json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25"}})
    )
    .unwrap();
    let mut line = String::new();
    stdout.read_line(&mut line).unwrap();
    assert!(line.contains("protocolVersion"), "{line}");
    writeln!(stdin, "{}", json!({"jsonrpc":"2.0","id":2,"method":"ping"})).unwrap();
    line.clear();
    stdout.read_line(&mut line).unwrap();
    assert!(line.contains("\"id\":2"), "{line}");
    drop(stdin);
    let status = child.wait().unwrap();
    srv.abort();
    assert!(status.success());
    assert!(
        saw_sid_on_ping.load(Ordering::SeqCst),
        "expected Mcp-Session-Id forwarded on ping"
    );
    assert!(
        saw_delete.load(Ordering::SeqCst),
        "expected DELETE /mcp cleanup on EOF"
    );
}

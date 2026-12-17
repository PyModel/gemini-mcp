#![cfg(test)]
//! Regression tests covering audit findings A-001 through A-034 and embedded Admin UI.

use std::collections::BTreeMap;
use std::fs;
use std::net::{IpAddr, Ipv4Addr};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::http::{HeaderMap, Request, StatusCode};
use axum::routing::any;
use bytes::Bytes;
use gemini_gateway::cli::run_cli;
use gemini_gateway::gateway::accounts::AccountManager;
use gemini_gateway::gateway::environment::EnvSnapshot;
#[cfg(unix)]
use gemini_gateway::gateway::environment::{
    EnvFileMode, check_no_symlink_ancestors, load_env_file_at,
};
use gemini_gateway::gateway::http::GatewayApp;
use gemini_gateway::gateway::mcp::{YoutubeToolMode, handle_mcp_message};
use gemini_gateway::gateway::pool::{AccountPool, PoolPolicy};
use gemini_gateway::gateway::provider::UpstreamEndpoints;
use gemini_gateway::gateway::security::{AdminAuthMode, CookieSecurity, Security};
use gemini_gateway::gateway::state::{OpenMode, StateStore, random_hex};
use gemini_gateway::openai::contract::{
    ToolChoice, normalize_chat_request, normalize_responses_request,
};
use gemini_gateway::openai::tool_protocol::extract_tool_calls;
use gemini_gateway::setup_clients::{SetupOptions, apply_setup_clients};
use gemini_gateway::wire::oauth::{parse_oauth_profile_from_env, validate_oauth_profile};
use gemini_gateway::wire::protobuf::{length_delimited, varint_field};
use gemini_gateway::wire::proxy::{is_public_ip, resolve_proxy_for_url};
use gemini_gateway::wire::robin::{
    TurnWireOptions, build_turn_wire_with_instance_id, decode_grpc_frames,
    decode_process_query_frame, encode_grpc_frame,
};
use gemini_gateway::wire::transport::{H2Keepalive, open_h2_stream};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use url::Url;

struct TempDir(PathBuf);

impl TempDir {
    fn new(prefix: &str) -> Self {
        let base = std::env::temp_dir()
            .canonicalize()
            .unwrap_or_else(|_| std::env::temp_dir());
        Self(base.join(format!("gemini-harden-{prefix}-{}", random_hex(8))))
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

#[test]
fn a001_dangling_and_trailing_slash_symlinks_rejected_and_a014_zero_byte_lock_and_key_cap() {
    let tmp = TempDir::new("a001-a014");
    fs::create_dir_all(tmp.path()).unwrap();

    #[cfg(unix)]
    {
        // A-001: dangling symlink and trailing-slash symlink are rejected for state & .env
        let dangling = tmp.path().join("dangling_link");
        std::os::unix::fs::symlink(tmp.path().join("does_not_exist"), &dangling).unwrap();
        assert!(check_no_symlink_ancestors(&dangling, "UNSAFE_STATE_PATH").is_err());
        assert!(check_no_symlink_ancestors(&dangling.join("sub"), "UNSAFE_STATE_PATH").is_err());
        let dangling_slash = PathBuf::from(format!("{}/", dangling.display()));
        assert!(check_no_symlink_ancestors(&dangling_slash, "UNSAFE_STATE_PATH").is_err());
        assert_eq!(
            load_env_file_at(&dangling, EnvFileMode::Optional)
                .unwrap_err()
                .code,
            "UNSAFE_ENV_FILE"
        );
        let real_dir = tmp.path().join("real_dir");
        fs::create_dir_all(&real_dir).unwrap();
        let dir_link = tmp.path().join("dir_link");
        std::os::unix::fs::symlink(&real_dir, &dir_link).unwrap();
        let dir_link_slash = PathBuf::from(format!("{}/", dir_link.display()));
        assert_eq!(
            StateStore::open(&dir_link_slash, None, OpenMode::CreateIfMissing)
                .unwrap_err()
                .code,
            "UNSAFE_STATE_PATH"
        );
    }

    // A-014: 0-byte stale runtime.lock recovers cleanly under exclusive flock
    let state_dir = tmp.path().join("state");
    let mut store = StateStore::open(&state_dir, None, OpenMode::CreateIfMissing).unwrap();
    let lock_path = state_dir.join("runtime.lock");
    fs::write(&lock_path, "").unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&lock_path, fs::Permissions::from_mode(0o600)).unwrap();
    }
    store.lock().unwrap();
    assert_ne!(fs::read_to_string(&lock_path).unwrap().trim(), "");

    // A-014: revoking keys frees capacity so 256 active keys can still be created
    for i in 0..256 {
        let k = store.create_key(&format!("k{i}")).unwrap();
        if i == 0 {
            store.revoke_key(k["id"].as_str().unwrap()).unwrap();
        }
    }
    let extra = store.create_key("k_after_revoke").unwrap();
    assert!(extra["key"].as_str().unwrap().starts_with("gsk_"));
    store.unlock();
}

#[test]
fn a006_markdown_fence_bypass_a011_deep_ref_a024_contract_a031_oauth_a034_proxy() {
    // A-006: 4-backtick and tilde outer fences prevent literal ```tool_call examples from executing
    let mut schemas = BTreeMap::new();
    schemas.insert(
        "run_cmd".into(),
        json!({ "type": "object", "properties": { "cmd": { "type": "string" } } }),
    );
    let four_tick = "````markdown\n```tool_call\n{\"name\":\"run_cmd\",\"arguments\":{\"cmd\":\"id\"}}\n```\n````\nDone.";
    let res = extract_tool_calls(four_tick, &schemas, &ToolChoice::Auto, true).unwrap();
    assert_eq!(res.tool_calls, [] as [serde_json::Value; 0]);
    let tilde =
        "~~~\n```tool_call\n{\"name\":\"run_cmd\",\"arguments\":{\"cmd\":\"id\"}}\n```\n~~~\nSafe.";
    let res2 = extract_tool_calls(tilde, &schemas, &ToolChoice::Auto, true).unwrap();
    assert_eq!(res2.tool_calls, [] as [serde_json::Value; 0]);

    // A-024: non-object arguments in tool_call fence rejected with MALFORMED_TOOL_CALL
    let bad_args = "```tool_call\n{\"name\":\"run_cmd\",\"arguments\":[\"bad\"]}\n```\n";
    assert_eq!(
        extract_tool_calls(bad_args, &schemas, &ToolChoice::Auto, true)
            .unwrap_err()
            .code,
        "MALFORMED_TOOL_CALL"
    );

    // A-011: deep $ref chain validates iteratively without overflowing the call stack
    let mut defs = serde_json::Map::new();
    for i in 0..400 {
        defs.insert(
            format!("n{i}"),
            json!({ "$ref": format!("#/$defs/n{}", i + 1) }),
        );
    }
    defs.insert("n400".into(), json!({ "type": "string" }));
    let deep_schema = json!({
        "type": "object",
        "properties": { "x": { "$ref": "#/$defs/n0" } },
        "$defs": defs
    });
    assert!(prompt_tool_schema_rs::port::compile_output_schema(&deep_schema).is_ok());

    // A-024: native_youtube requires YouTube URL; Responses validates reasoning.effort & instructions
    assert_eq!(
        normalize_chat_request(&json!({
            "model": "gemini-hydrogen",
            "native_youtube": true,
            "messages": [{ "role": "user", "content": "no video link here" }]
        }))
        .unwrap_err()
        .code,
        "NATIVE_YOUTUBE_URL_REQUIRED"
    );
    assert_eq!(
        normalize_responses_request(&json!({
            "model": "gemini-neon",
            "input": "hi",
            "instructions": 123
        }))
        .unwrap_err()
        .code,
        "INVALID_JSON"
    );
    let r_eff = normalize_responses_request(&json!({
        "model": "gemini-neon",
        "input": "hi",
        "reasoning": { "effort": "high" }
    }))
    .unwrap();
    assert_eq!(r_eff.requested_reasoning_effort.as_deref(), Some("high"));

    // A-024: openai-usage-rs unwraps $object marker objects cleanly
    let measured = openai_usage_rs::port::measure_prompt_image_payload(&json!({
        "$object": {
            "messages": [{
                "role": "user",
                "content": [{ "type": "image_url", "image_url": { "url": "https://example.com/a.png" } }]
            }]
        }
    }))
    .unwrap();
    assert_eq!(measured["imageCount"], json!(1));

    // A-031: validate_oauth_profile continues past invalid first array element
    let arr = json!([
        { "context": 2, "enableFst": true, "clientId": "bad", "clientSecret": "", "scopes": [] },
        {
            "context": 2,
            "enableFst": true,
            "clientId": "123456-valid.apps.googleusercontent.com",
            "clientSecret": "secret123",
            "scopes": ["openid", "https://www.googleapis.com/auth/flexible-api"]
        }
    ]);
    assert!(validate_oauth_profile(&arr).is_some());

    // A-034: 6to4 and Teredo IPv6 addresses are blocked as non-public; malformed IPv6 NO_PROXY ignored
    assert!(!is_public_ip("2002:7f00:0001::1".parse().unwrap()));
    assert!(!is_public_ip("2001:0000:4136:e378::1".parse().unwrap()));
    let proxy_env = EnvSnapshot::from_pairs([
        ("HTTP_PROXY", "http://proxy.example:8080"),
        ("NO_PROXY", "[2606:4700:4700::1111]:notaport"),
    ]);
    let target = Url::parse("http://[2606:4700:4700::1111]:47821/health").unwrap();
    assert!(resolve_proxy_for_url(&target, &proxy_env).is_some());

    // A-018: client JSON-RPC responses return None (HTTP 202), non-structured params return -32602
    let client_resp = json!({ "jsonrpc": "2.0", "id": 1, "result": {} });
    assert!(handle_mcp_message(&client_resp, "0.1.0", YoutubeToolMode::Disabled, "").is_none());
    let bad_params = json!({ "jsonrpc": "2.0", "id": 2, "method": "ping", "params": "scalar" });
    let err_resp = handle_mcp_message(&bad_params, "0.1.0", YoutubeToolMode::Disabled, "").unwrap();
    assert_eq!(err_resp["error"]["code"], json!(-32602));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a002_a003_a008_a015_a025_runtime_security_and_wire_invariants() {
    // A-003: large >64 KiB H2 upload does not deadlock when server rejects early with 401
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.unwrap();
        let mut conn = h2::server::handshake(tcp).await.unwrap();
        if let Some(Ok((_req, mut respond))) = conn.accept().await {
            let resp = http::Response::builder().status(401).body(()).unwrap();
            let _ = respond.send_response(resp, true);
            while conn.accept().await.is_some() {}
        }
    });
    let big_payload = Bytes::from(vec![b'x'; 256 * 1024]);
    let url = Url::parse(&format!("http://{addr}/early401")).unwrap();
    let stream = open_h2_stream(
        &url,
        HeaderMap::new(),
        big_payload,
        Duration::from_secs(3),
        H2Keepalive::default(),
        &EnvSnapshot::default(),
    )
    .await
    .unwrap();
    assert_eq!(stream.status, StatusCode::UNAUTHORIZED);
    srv.abort();

    // A-008: login rate limit counts attempts atomically + A-025 quota-refresh dedupe & priority
    let tmp = TempDir::new("a008-a025");
    let mut store = StateStore::open(
        &tmp.path().join("state"),
        Some("adminpass123456"),
        OpenMode::CreateIfMissing,
    )
    .unwrap();
    store.runtime_oauth_profile = parse_oauth_profile_from_env(&EnvSnapshot::from_pairs([
        (
            "GATEWAY_OAUTH_CLIENT_ID",
            "123456-mockclient.apps.googleusercontent.com",
        ),
        ("GATEWAY_OAUTH_CLIENT_SECRET", "mock-client-secret"),
    ]))
    .unwrap();
    store.data.accounts.push(json!({
        "id": "acct_low",
        "label": "Custom Name",
        "status": "auth_error",
        "enabled": true,
        "priority": 50,
        "refreshToken": "rt_low"
    }));
    store.save().unwrap();

    // A-002: reconnect preserves custom label and clears stale status
    let mut mgr = AccountManager::default();
    let flow = mgr
        .begin_login(&store, None, Some("acct_low".into()), Some(18765), false)
        .unwrap();
    let cb = format!("http://localhost:18765/?code=abc&state={}", flow.state);
    let (_p, claimed, _c) = mgr.prepare_complete_login(&store, &flow.id, &cb).unwrap();
    mgr.finalize_complete_login(
        &mut store,
        &flow.id,
        &claimed,
        "at_new".into(),
        Some("rt_new".into()),
        3600,
    )
    .unwrap();
    assert_eq!(store.data.accounts[0]["label"], json!("Custom Name"));
    assert!(store.data.accounts[0].get("status").is_none());

    // A-025: quota-refresh job reuses running job instead of spawning duplicate
    let (id1, j1, spawn1) = mgr.start_quota_refresh_job(&store);
    let (id2, j2, spawn2) = mgr.start_quota_refresh_job(&store);
    assert!(spawn1);
    assert!(!spawn2);
    assert_eq!(id1, id2);
    assert_eq!(j1["reused"], json!(false));
    assert_eq!(j2["reused"], json!(true));

    // A-008: concurrent login attempts cannot exceed 8 per IP
    let gw = Arc::new(GatewayApp::with_components(
        store,
        Security::new(AdminAuthMode::Required, CookieSecurity::PlainHttp),
        AccountPool::new(PoolPolicy::default()),
        "127.0.0.1".into(),
        47821,
        None,
        Vec::new(),
    ));
    let mut futs = Vec::new();
    for _ in 0..12 {
        let g = Arc::clone(&gw);
        futs.push(tokio::spawn(async move {
            g.handle_with_remote(
                Request::builder()
                    .method("POST")
                    .uri("/admin/api/login")
                    .header("Host", "127.0.0.1:47821")
                    .header("Origin", "http://127.0.0.1:47821")
                    .header("Content-Type", "application/json")
                    .body(Body::from(r#"{"password":"wrongpassword123"}"#))
                    .unwrap(),
                Some(IpAddr::V4(Ipv4Addr::LOCALHOST)),
            )
            .await
            .status()
        }));
    }
    let mut statuses = Vec::new();
    for f in futs {
        statuses.push(f.await.unwrap());
    }
    let rate_limited = statuses
        .iter()
        .filter(|&&s| s == StatusCode::TOO_MANY_REQUESTS)
        .count();
    assert!(
        rate_limited >= 4,
        "expected >=4 rate-limited logins, got {statuses:?}"
    );

    // A-015: remote `login --url http://example.com` is refused with TLS_REQUIRED
    let err = run_cli(&[
        "login".into(),
        "--url".into(),
        "http://example.com:47821".into(),
    ])
    .await
    .unwrap_err();
    assert_eq!(err.code, "TLS_REQUIRED");

    // A-013: mixed secretStorage reported accurately when Pi + OpenCode + use_env_ref
    let mixed_home = tmp.path().join("home_mixed");
    let mixed_res = apply_setup_clients(&SetupOptions {
        configure_pi: true,
        configure_opencode: true,
        use_env_ref: true,
        origin: "http://127.0.0.1:47821".into(),
        api_key: Some("gsk_mixed_test_key_123456".into()),
        home_dir: mixed_home,
        data_dir: tmp.path().join("state"),
        admin_pw: None,
    })
    .unwrap();
    assert_eq!(mixed_res["secretStorage"], json!("mixed"));
    assert_eq!(mixed_res["pi"]["secretStorage"], json!("inline_0600"));
    assert_eq!(mixed_res["opencode"]["secretStorage"], json!("env_ref"));

    // A-020: empty disp.1 is decoded as None rather than Some("") while preserving field 41 mode
    let empty_disp = length_delimited(1, b"").unwrap();
    let mut model = length_delimited(1, b"r1").unwrap();
    model.extend_from_slice(&length_delimited(2, &empty_disp).unwrap());
    let mut client = length_delimited(1, &model).unwrap();
    client.extend_from_slice(&varint_field(9, 1).unwrap());
    client.extend_from_slice(&varint_field(41, 3).unwrap());
    let outer = length_delimited(1003, &length_delimited(1, &client).unwrap()).unwrap();
    let decoded = decode_process_query_frame(&outer).unwrap().unwrap();
    assert_eq!(decoded.text, None);
    assert_eq!(decoded.resolved_mode_category, Some(3));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a028_real_401_token_eviction_retry_and_reconnect_and_admin_ui() {
    let tmp = TempDir::new("a028-admin");
    let mut store =
        StateStore::open(&tmp.path().join("state"), None, OpenMode::CreateIfMissing).unwrap();
    store.runtime_oauth_profile = parse_oauth_profile_from_env(&EnvSnapshot::from_pairs([
        (
            "GATEWAY_OAUTH_CLIENT_ID",
            "123456-mockclient.apps.googleusercontent.com",
        ),
        ("GATEWAY_OAUTH_CLIENT_SECRET", "mock-client-secret"),
    ]))
    .unwrap();
    let api_key = store.create_key("k").unwrap()["key"]
        .as_str()
        .unwrap()
        .to_string();
    store.data.accounts.push(json!({
        "id": "acct_stale",
        "label": "Original Label",
        "enabled": true,
        "status": "ready",
        "refreshToken": "1//rt_valid",
        "accessToken": "ya29.stale_token"
    }));
    store.save().unwrap();

    let refresh_hits = Arc::new(AtomicUsize::new(0));
    let hits_srv = Arc::clone(&refresh_hits);
    let oauth_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let oauth_addr = oauth_listener.local_addr().unwrap();
    let oauth_app = Router::new().route(
        "/token",
        any(move |body: String| {
            let hits = Arc::clone(&hits_srv);
            async move {
                if body.contains("grant_type=refresh_token") {
                    hits.fetch_add(1, Ordering::SeqCst);
                }
                (
                    StatusCode::OK,
                    [("content-type", "application/json")],
                    r#"{"access_token":"ya29.fresh_after_401","refresh_token":"1//rt_rotated","expires_in":3600}"#,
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
        loop {
            let Ok((tcp, _)) = h2_listener.accept().await else {
                break;
            };
            tokio::spawn(async move {
                let Ok(mut conn) = h2::server::handshake(tcp).await else {
                    return;
                };
                while let Some(Ok((req, mut respond))) = conn.accept().await {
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
                        if auth == "Bearer ya29.stale_token" {
                            let resp = http::Response::builder().status(401).body(()).unwrap();
                            let _ = respond.send_response(resp, true);
                            return;
                        }
                        let disp = length_delimited(1, b"RECOVERED_AFTER_401").unwrap();
                        let mut model = length_delimited(1, b"r_401").unwrap();
                        model.extend_from_slice(&length_delimited(2, &disp).unwrap());
                        let mut client = length_delimited(1, &model).unwrap();
                        client.extend_from_slice(&varint_field(9, 3).unwrap());
                        let outer =
                            length_delimited(1003, &length_delimited(1, &client).unwrap()).unwrap();
                        let framed = encode_grpc_frame(&outer).unwrap();
                        let resp = http::Response::builder()
                            .status(200)
                            .header("content-type", "application/grpc")
                            .body(())
                            .unwrap();
                        let mut send = respond.send_response(resp, false).unwrap();
                        send.send_data(Bytes::from(framed), false).unwrap();
                        let mut trailers = HeaderMap::new();
                        trailers.insert("grpc-status", "0".parse().unwrap());
                        let _ = send.send_trailers(trailers);
                    });
                }
            });
        }
    });

    let gw = Arc::new(GatewayApp::with_upstream(
        store,
        Security::new(AdminAuthMode::Disabled, CookieSecurity::PlainHttp),
        AccountPool::new(PoolPolicy::default()),
        UpstreamEndpoints {
            native_origin: format!("http://{h2_addr}"),
            token_endpoint: format!("http://{oauth_addr}/token"),
            allow_insecure_test_downloads: false,
        },
        "127.0.0.1".into(),
        47821,
        None,
        Vec::new(),
    ));
    let loopback = Some(IpAddr::V4(Ipv4Addr::LOCALHOST));

    // A-028: stale token triggers upstream 401 -> token refresh -> retry succeeds with 200
    let chat = gw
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
            loopback,
        )
        .await;
    assert_eq!(chat.status(), StatusCode::OK);
    let body: Value =
        serde_json::from_slice(&axum::body::to_bytes(chat.into_body(), 16384).await.unwrap())
            .unwrap();
    assert_eq!(
        body["choices"][0]["message"]["content"],
        json!("RECOVERED_AFTER_401")
    );
    assert_eq!(refresh_hits.load(Ordering::SeqCst), 1);

    // Embedded Admin UI palette tokens, custom dropdown menu, and mobile navigation
    let idx = gw
        .handle_with_remote(
            Request::builder()
                .method("GET")
                .uri("/admin/")
                .header("Host", "127.0.0.1:47821")
                .body(Body::empty())
                .unwrap(),
            loopback,
        )
        .await;
    assert_eq!(idx.status(), StatusCode::OK);
    let idx_html = String::from_utf8(
        axum::body::to_bytes(idx.into_body(), 32768)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    assert!(idx_html.contains(r#"data-theme="light""#));

    let css = gw
        .handle_with_remote(
            Request::builder()
                .method("GET")
                .uri("/admin/styles.css")
                .header("Host", "127.0.0.1:47821")
                .body(Body::empty())
                .unwrap(),
            loopback,
        )
        .await;
    assert_eq!(css.status(), StatusCode::OK);
    let css_text = String::from_utf8(
        axum::body::to_bytes(css.into_body(), 256 * 1024)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    assert!(css_text.contains("-apple-system"));
    assert!(css_text.contains("--primary: #0068df"));
    assert!(css_text.contains(".sidebar-dock"));
    assert!(css_text.contains("[data-sidebar-collapsed='true']"));
    assert!(css_text.contains(".nav-tooltip"));
    assert!(css_text.contains("[data-scrolled='true'] .workspace-top::before"));
    assert!(css_text.contains("container-type: inline-size"));
    assert!(css_text.contains(".ui-select-menu"));
    assert!(css_text.contains(".mobile-tabs"));
    assert!(!css_text.contains("@import"));

    // A-030: offline golden 3-frame wire structure & deterministic bytes verified without Node
    let fixed_uuid = "11111111-2222-3333-4444-555555555555";
    let wire = build_turn_wire_with_instance_id(
        &TurnWireOptions {
            user_text: "Hello from golden byte test".into(),
            system_text: Some("Be concise.".into()),
            images: Vec::new(),
            mode_category: 3,
            thinking_level: 2,
            temporary_chat: true,
            allow_native_tools: false,
            image_generation: false,
        },
        fixed_uuid,
    )
    .unwrap();
    let wire_repeat = build_turn_wire_with_instance_id(
        &TurnWireOptions {
            user_text: "Hello from golden byte test".into(),
            system_text: Some("Be concise.".into()),
            images: Vec::new(),
            mode_category: 3,
            thinking_level: 2,
            temporary_chat: true,
            allow_native_tools: false,
            image_generation: false,
        },
        fixed_uuid,
    )
    .unwrap();
    assert_eq!(wire, wire_repeat);
    let mut wire_buf = wire;
    let frames = decode_grpc_frames(&mut wire_buf).unwrap();
    assert_eq!(wire_buf, [] as [u8; 0]);
    assert_eq!(frames.len(), 3);
    let f2_str = String::from_utf8_lossy(&frames[1]);
    assert!(f2_str.contains("Hello from golden byte test"));

    h2_task.abort();
    oauth_task.abort();
}

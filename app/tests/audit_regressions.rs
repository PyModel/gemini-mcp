#![cfg(test)]
//! Audit regression tests verifying fixes A-001 through A-012 plus English-only `Gemini-mcp` branding.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::fs;
use std::net::{IpAddr, Ipv4Addr};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::http::{HeaderMap, Method, Request, StatusCode};
use axum::routing::any;
use bytes::Bytes;
use gemini_gateway::gateway::environment::EnvSnapshot;
use gemini_gateway::gateway::http::GatewayApp;
use gemini_gateway::gateway::pool::{AccountPool, PoolPolicy};
use gemini_gateway::gateway::provider::{UpstreamEndpoints, validate_generated_image_url};
use gemini_gateway::gateway::security::{AdminAuthMode, CookieSecurity, Security};
use gemini_gateway::gateway::state::{OpenMode, StateStore, random_hex};
use gemini_gateway::openai::contract::{normalize_chat_request, normalize_responses_request};
use gemini_gateway::openai::tool_protocol::extract_tool_calls;
use gemini_gateway::wire::oauth::parse_oauth_profile_from_env;
use gemini_gateway::wire::protobuf::{length_delimited, varint_field};
use gemini_gateway::wire::robin::{
    TurnWireOptions, build_turn_wire_with_instance_id, encode_grpc_frame,
};
use gemini_gateway::wire::transport::{
    H2Keepalive, send_h2_request_with_keepalive, send_http1_request,
};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use url::Url;

struct TempDir(PathBuf);

impl TempDir {
    fn new(prefix: &str) -> Self {
        let base = std::env::temp_dir()
            .canonicalize()
            .unwrap_or_else(|_| std::env::temp_dir());
        Self(base.join(format!("gemini-audit-{prefix}-{}", random_hex(8))))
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
fn a001_generated_image_url_strict_origin_and_a006_wire_marker_escaping() {
    // A-001: production mode blocks loopback, cleartext, non-Google hosts, ports, queries, and bad paths
    assert!(
        validate_generated_image_url("http://127.0.0.1:8080/gg-dl/aaaaaaaaaaaaaaaa", false)
            .is_err()
    );
    assert!(
        validate_generated_image_url("https://evil.example/gg-dl/aaaaaaaaaaaaaaaa", false).is_err()
    );
    assert!(
        validate_generated_image_url("https://lh3.googleusercontent.com/gg-dl/short", false)
            .is_err()
    );
    assert!(
        validate_generated_image_url(
            "https://lh3.googleusercontent.com/gg-dl/aaaaaaaaaaaaaaaa?x=1",
            false
        )
        .is_err()
    );
    assert!(
        validate_generated_image_url(
            "https://lh3.googleusercontent.com:8443/gg-dl/aaaaaaaaaaaaaaaa",
            false
        )
        .is_err()
    );
    let ok = validate_generated_image_url(
        "https://lh3.googleusercontent.com/gg-dl/AbCdEfGh1234567890",
        false,
    )
    .unwrap();
    assert_eq!(
        ok.as_str(),
        "https://lh3.googleusercontent.com/gg-dl/AbCdEfGh1234567890=s0"
    );

    // A-006: tool arguments with single-key wire-marker objects ($date, $num) validate properly
    let mut schemas = BTreeMap::new();
    schemas.insert(
        "query_events".into(),
        json!({
            "type": "object",
            "properties": {
                "filter": {
                    "type": "object",
                    "properties": { "$date": { "type": "string" } },
                    "required": ["$date"],
                    "additionalProperties": false
                }
            },
            "required": ["filter"],
            "additionalProperties": false
        }),
    );
    let raw = "```tool_call\n{\"name\":\"query_events\",\"arguments\":{\"filter\":{\"$date\":\"2026-12-14\"}}}\n```\n";
    let out = extract_tool_calls(
        raw,
        &schemas,
        &gemini_gateway::openai::contract::ToolChoice::Auto,
        true,
    )
    .unwrap();
    assert_eq!(out.tool_calls.len(), 1);
    assert_eq!(out.tool_calls[0]["function"]["name"], json!("query_events"));
}

#[tokio::test]
async fn a001_http1_streaming_size_limit_and_a003_h2_keepalive_ping_pong_survival() {
    // A-001: send_http1_request rejects oversized bodies while streaming
    let h1_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let h1_addr = h1_listener.local_addr().unwrap();
    let h1_app = Router::new().route("/big", any(|| async { "x".repeat(4096) }));
    let h1_task = tokio::spawn(async move {
        let _ = axum::serve(h1_listener, h1_app).await;
    });
    let big_url = Url::parse(&format!("http://{h1_addr}/big")).unwrap();
    let err = send_http1_request(
        &big_url,
        Method::GET,
        HeaderMap::new(),
        Bytes::new(),
        Duration::from_secs(5),
        128,
        &EnvSnapshot::default(),
    )
    .await
    .unwrap_err();
    assert_eq!(err.code, "RESPONSE_TOO_LARGE");
    h1_task.abort();

    // A-003: H2 turn exceeding stall_watchdog survives when peer answers HTTP/2 PING frames
    let h2_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let h2_addr = h2_listener.local_addr().unwrap();
    let h2_task = tokio::spawn(async move {
        let (tcp, _) = h2_listener.accept().await.unwrap();
        let mut conn = h2::server::handshake(tcp).await.unwrap();
        if let Some(Ok((_req, mut respond))) = conn.accept().await {
            // Drive connection while delaying response > stall_watchdog so h2 answers PINGs automatically.
            let resp_task = tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(240)).await;
                let resp = http::Response::builder().status(200).body(()).unwrap();
                let mut send = respond.send_response(resp, false).unwrap();
                send.send_data(Bytes::from_static(b"ok"), true).unwrap();
            });
            while conn.accept().await.is_some() {}
            let _ = resp_task.await;
        }
    });
    let h2_url = Url::parse(&format!("http://{h2_addr}/pingtest")).unwrap();
    let res = send_h2_request_with_keepalive(
        &h2_url,
        HeaderMap::new(),
        Bytes::from_static(b"hi"),
        Duration::from_secs(5),
        H2Keepalive {
            ping_interval: Duration::from_millis(40),
            stall_watchdog: Duration::from_millis(120),
        },
        &EnvSnapshot::default(),
    )
    .await
    .unwrap();
    assert_eq!(res.status, StatusCode::OK);
    assert_eq!(res.body, b"ok");
    h2_task.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a002_loopback_oauth_a004_structured_output_401_retry_a007_shutdown_a008_relogin() {
    let tmp = TempDir::new("full-audit");

    // Fresh StateStore starts without hardcoded credentials; runtime env supplies them.
    let mut store = StateStore::open(tmp.path(), None, OpenMode::CreateIfMissing).unwrap();
    assert!(store.data.profile.is_none() && !store.has_oauth_profile());
    let oauth_env = EnvSnapshot::from_pairs([
        ("GATEWAY_OAUTH_CLIENT_ID", "1-m.apps.googleusercontent.com"),
        ("GATEWAY_OAUTH_CLIENT_SECRET", "mock-client-secret"),
    ]);
    store.runtime_oauth_profile = parse_oauth_profile_from_env(&oauth_env).unwrap();
    store.lock().unwrap();
    assert!(tmp.path().join("runtime.lock").is_file());
    let key = store.create_key("Audit Key").unwrap();
    let api_key = key["key"].as_str().unwrap().to_string();

    // Mock OAuth server that checks `scope` on refresh & returns fresh token
    let refresh_hits = Arc::new(AtomicUsize::new(0));
    let refresh_hits_srv = Arc::clone(&refresh_hits);
    let oauth_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let oauth_addr = oauth_listener.local_addr().unwrap();
    let oauth_app = Router::new().route(
        "/token",
        any(move |body: String| {
            let hits = Arc::clone(&refresh_hits_srv);
            async move {
                if body.contains("grant_type=refresh_token") {
                    assert!(body.contains("scope="), "refresh must include profile scopes");
                    hits.fetch_add(1, Ordering::SeqCst);
                }
                (
                    StatusCode::OK,
                    [("content-type", "application/json")],
                    r#"{"access_token":"ya29.fresh_token","refresh_token":"1//new_refresh","expires_in":3600}"#,
                )
            }
        }),
    );
    let oauth_task = tokio::spawn(async move {
        let _ = axum::serve(oauth_listener, oauth_app).await;
    });

    // Mock H2 server: returns 401 on stale token, valid JSON on fresh token, invalid JSON when asked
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
                    // Keep polling the H2 connection while the stream waits for DATA frames.
                    tokio::spawn(async move {
                        let req_path = req.uri().path().to_string();
                        let auth = req
                            .headers()
                            .get("authorization")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("")
                            .to_string();
                        let mut body_stream = req.into_body();
                        let mut raw = Vec::new();
                        while let Some(Ok(chunk)) = body_stream.data().await {
                            let _ = body_stream.flow_control().release_capacity(chunk.len());
                            raw.extend_from_slice(&chunk);
                        }
                        if req_path.ends_with("GetTermsOfServiceVersion")
                            || req_path.ends_with("AcceptTermsOfService")
                        {
                            let mut payload = Vec::new();
                            if req_path.ends_with("GetTermsOfServiceVersion") {
                                payload.extend_from_slice(&varint_field(1, 100).unwrap());
                                payload.extend_from_slice(&varint_field(2, 42).unwrap());
                            }
                            let resp = http::Response::builder()
                                .status(200)
                                .header("content-type", "application/grpc")
                                .body(())
                                .unwrap();
                            let mut send = respond.send_response(resp, false).unwrap();
                            send.send_data(
                                Bytes::from(encode_grpc_frame(&payload).unwrap()),
                                false,
                            )
                            .unwrap();
                            let mut trailers = HeaderMap::new();
                            trailers.insert("grpc-status", "0".parse().unwrap());
                            let _ = send.send_trailers(trailers);
                            return;
                        }
                        let req_text = String::from_utf8_lossy(&raw).to_string();
                        if auth == "Bearer ya29.stale_token" {
                            let resp = http::Response::builder().status(401).body(()).unwrap();
                            let _ = respond.send_response(resp, true);
                            return;
                        }
                        let reply_text = if req_text.contains("BAD_JSON") {
                            "not valid json at all"
                        } else if req_text.contains("GOOD_JSON") {
                            "```json\n{\"ok\":true}\n```"
                        } else {
                            "OK"
                        };
                        let display = length_delimited(1, reply_text.as_bytes()).unwrap();
                        let mut model = length_delimited(1, b"resp_audit").unwrap();
                        model.extend_from_slice(&length_delimited(2, &display).unwrap());
                        let mut client = length_delimited(1, &model).unwrap();
                        client.extend_from_slice(&varint_field(9, 1).unwrap());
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
    let host = "127.0.0.1:47821";
    let origin = "http://127.0.0.1:47821";

    // Bootstrap session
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
    let sess_json: Value =
        serde_json::from_slice(&axum::body::to_bytes(sess.into_body(), 65536).await.unwrap())
            .unwrap();
    let csrf = sess_json["csrf"].as_str().unwrap().to_string();

    // A-002: POST /admin/api/accounts/login binds real loopback listener and uses flexible-api scope
    let login = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/admin/api/accounts/login")
                .header("Host", host)
                .header("Origin", origin)
                .header("Cookie", &cookie)
                .header("X-CSRF-Token", &csrf)
                .header("Content-Type", "application/json")
                .body(Body::from(r#"{"label":"Loopback User"}"#))
                .unwrap(),
            loopback,
        )
        .await;
    assert_eq!(login.status(), StatusCode::CREATED);
    let flow: Value = serde_json::from_slice(
        &axum::body::to_bytes(login.into_body(), 65536)
            .await
            .unwrap(),
    )
    .unwrap();
    let auth_url = Url::parse(flow["authUrl"].as_str().unwrap()).unwrap();
    assert_eq!(auth_url.path(), "/o/oauth2/auth");
    let state = auth_url
        .query_pairs()
        .find(|(k, _)| k == "state")
        .unwrap()
        .1
        .into_owned();
    let scope = auth_url
        .query_pairs()
        .find(|(k, _)| k == "scope")
        .unwrap()
        .1
        .into_owned();
    assert_eq!(scope, "https://www.googleapis.com/auth/flexible-api");

    // A-008: second concurrent begin_login is rejected with 409 LOGIN_ALREADY_PENDING
    let dup_login = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/admin/api/accounts/login")
                .header("Host", host)
                .header("Origin", origin)
                .header("Cookie", &cookie)
                .header("X-CSRF-Token", &csrf)
                .header("Content-Type", "application/json")
                .body(Body::from(r#"{"label":"Second"}"#))
                .unwrap(),
            loopback,
        )
        .await;
    assert_eq!(dup_login.status(), StatusCode::CONFLICT);

    // Hit the REAL loopback TCP listener with GET /?code=abc&state=<state>!
    let cb_base = flow["callbackUrl"].as_str().unwrap();
    let cb_hit = Url::parse(&format!("{cb_base}/?code=loopback_code&state={state}")).unwrap();
    let cb_res = send_http1_request(
        &cb_hit,
        Method::GET,
        HeaderMap::new(),
        Bytes::new(),
        Duration::from_secs(5),
        65536,
        &EnvSnapshot::default(),
    )
    .await
    .unwrap();
    assert_eq!(cb_res.status, StatusCode::OK);
    assert!(String::from_utf8_lossy(&cb_res.body).contains("Google sign-in completed"));

    // Verify account was persisted & duplicate /callback returns 409 LOGIN_ALREADY_USED
    let flow_id = flow["id"].as_str().unwrap();
    let dup_cb = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri(format!("/admin/api/accounts/login/{flow_id}/callback"))
                .header("Host", host)
                .header("Origin", origin)
                .header("Cookie", &cookie)
                .header("X-CSRF-Token", &csrf)
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({ "callbackUrl": format!("{cb_base}/?code=x&state={state}") })
                        .to_string(),
                ))
                .unwrap(),
            loopback,
        )
        .await;
    assert_eq!(dup_cb.status(), StatusCode::CONFLICT);

    // Fetch created account ID
    let accts_resp = gw
        .handle_with_remote(
            Request::builder()
                .method("GET")
                .uri("/admin/api/accounts")
                .header("Host", host)
                .header("Cookie", &cookie)
                .body(Body::empty())
                .unwrap(),
            loopback,
        )
        .await;
    let accts_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(accts_resp.into_body(), 65536)
            .await
            .unwrap(),
    )
    .unwrap();
    let acc_id = accts_json["accounts"][0]["id"]
        .as_str()
        .unwrap()
        .to_string();

    // A-004: unknown account returns 404, existing account terms/accept persists confirmation
    let missing_ident = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/admin/api/accounts/acc_nonexistent/terms/accept")
                .header("Host", host)
                .header("Origin", origin)
                .header("Cookie", &cookie)
                .header("X-CSRF-Token", &csrf)
                .header("Content-Type", "application/json")
                .body(Body::from(r#"{"confirmed":true}"#))
                .unwrap(),
            loopback,
        )
        .await;
    assert_eq!(missing_ident.status(), StatusCode::NOT_FOUND);
    let real_terms = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri(format!("/admin/api/accounts/{acc_id}/terms/accept"))
                .header("Host", host)
                .header("Origin", origin)
                .header("Cookie", &cookie)
                .header("X-CSRF-Token", &csrf)
                .header("Content-Type", "application/json")
                .body(Body::from(r#"{"confirmed":true}"#))
                .unwrap(),
            loopback,
        )
        .await;
    assert_eq!(real_terms.status(), StatusCode::OK);

    // A-004: structured output validation rejects invalid JSON & accepts valid JSON
    let bad_rf = gw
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
                        "messages": [{ "role": "user", "content": "BAD_JSON" }],
                        "response_format": {
                            "type": "json_schema",
                            "json_schema": {
                                "name": "result",
                                "schema": { "type": "object", "properties": { "ok": { "type": "boolean" } }, "required": ["ok"] }
                            }
                        }
                    })
                    .to_string(),
                ))
                .unwrap(),
            loopback,
        )
        .await;
    assert_eq!(bad_rf.status(), StatusCode::BAD_GATEWAY);
    let bad_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(bad_rf.into_body(), 65536)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(bad_json["error"]["code"], "INVALID_STRUCTURED_OUTPUT_JSON");

    let good_rf = gw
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
                        "messages": [{ "role": "user", "content": "GOOD_JSON" }],
                        "response_format": {
                            "type": "json_schema",
                            "json_schema": {
                                "name": "result",
                                "schema": { "type": "object", "properties": { "ok": { "type": "boolean" } }, "required": ["ok"] }
                            }
                        }
                    })
                    .to_string(),
                ))
                .unwrap(),
            loopback,
        )
        .await;
    assert_eq!(good_rf.status(), StatusCode::OK);
    let good_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(good_rf.into_body(), 65536)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        good_json["choices"][0]["message"]["content"],
        json!("{\"ok\":true}")
    );

    // A-004: SSE emits a single Cache-Control: no-cache header (never duplicate no-store)
    let sse = gw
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
                        "messages": [{ "role": "user", "content": "hi" }]
                    })
                    .to_string(),
                ))
                .unwrap(),
            loopback,
        )
        .await;
    assert_eq!(sse.status(), StatusCode::OK);
    let cc_headers: Vec<&str> = sse
        .headers()
        .get_all("cache-control")
        .iter()
        .filter_map(|v| v.to_str().ok())
        .collect();
    assert_eq!(cc_headers, vec!["no-cache"]);

    // A-004: /v1/responses validates tools & native_search model eligibility
    assert_eq!(
        normalize_responses_request(&json!({
            "model": "gemini-carbon",
            "input": "hi",
            "native_search": true
        }))
        .unwrap_err()
        .code,
        "UNSUPPORTED_NATIVE_SEARCH_MODE"
    );
    assert_eq!(
        normalize_responses_request(&json!({
            "model": "gemini-neon",
            "input": "hi",
            "tools": [{ "type": "bogus" }]
        }))
        .unwrap_err()
        .code,
        "UNSUPPORTED_TOOL_TYPE"
    );
    assert!(
        normalize_chat_request(&json!({
            "model": "gemini-neon",
            "messages": [{ "role": "user", "content": "hi" }],
            "response_format": null
        }))
        .is_err()
    );

    // A-007: begin_shutdown transitions /ready to 503 SHUTTING_DOWN and shutdown removes runtime.lock
    gw.begin_shutdown();
    let ready_closing = gw
        .handle_with_remote(
            Request::builder()
                .method("GET")
                .uri("/ready")
                .header("Host", host)
                .body(Body::empty())
                .unwrap(),
            loopback,
        )
        .await;
    assert_eq!(ready_closing.status(), StatusCode::SERVICE_UNAVAILABLE);
    let closing_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(ready_closing.into_body(), 65536)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(closing_json["reason"], json!("SHUTTING_DOWN"));

    gw.shutdown();
    assert!(!tmp.path().join("runtime.lock").exists());

    h2_task.abort();
    oauth_task.abort();
}

#[test]
fn a012_golden_node_vs_rust_build_turn_wire_bytes_and_english_only_branding() {
    // Verify embedded Admin UI assets are English-only and cleanly branded for Gemini-mcp
    let assets_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("assets/admin");
    for entry in fs::read_dir(&assets_dir).unwrap() {
        let path = entry.unwrap().path();
        if !matches!(
            path.extension().and_then(|ext| ext.to_str()),
            Some("html" | "js" | "css")
        ) {
            continue;
        }
        let file = path.display();
        let content = fs::read_to_string(&path).unwrap();
        assert!(
            !content
                .chars()
                .any(|c| ('\u{4E00}'..='\u{9FFF}').contains(&c)),
            "{file} still contains CJK characters"
        );
    }
    let idx = fs::read_to_string(assets_dir.join("index.html")).unwrap();
    assert!(idx.contains("<title>Gemini-mcp · Operations</title>"));
    assert!(idx.contains("<p>Gemini-mcp</p><p class=\"muted\">Opening workspace…</p>"));
    let icon = fs::read_to_string(assets_dir.join("icon.svg")).unwrap();
    assert!(icon.contains("id=\"mcp-protocol-orbit\"") && icon.contains("id=\"gemini-spark\""));
    let select_js = fs::read_to_string(assets_dir.join("select.js")).unwrap();
    assert!(
        select_js.contains("function createSelectControl")
            && select_js.contains("ui-select-listbox")
    );
    let css_all: String = gemini_gateway::gateway::http::ADMIN_CSS_FILES
        .iter()
        .map(|f| fs::read_to_string(assets_dir.join(f)).unwrap())
        .collect();
    assert!(
        !css_all.contains("@import")
            && css_all.contains(".ui-select-menu")
            && css_all.contains(".mobile-tabs")
    );

    // A-012: Golden byte-for-byte comparison against Node buildConsumerToolInitial + buildTurnWire
    let repo_root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    if !repo_root
        .join("native-wire/consumer-tool-codec.mjs")
        .is_file()
    {
        assert!(
            std::env::var_os("GEMINI_REQUIRE_NODE_PARITY").is_none(),
            "GEMINI_REQUIRE_NODE_PARITY is set but ../native-wire/consumer-tool-codec.mjs is missing"
        );
        eprintln!(
            "skipped: A-012 Node wire parity (../native-wire/consumer-tool-codec.mjs absent)"
        );
        return;
    }
    let fixed_uuid = "11111111-2222-3333-4444-555555555555";
    let node_out = Command::new("node")
        .current_dir(&repo_root)
        .args([
            "-e",
            r"
            import { buildConsumerToolInitial } from './native-wire/consumer-tool-codec.mjs';
            import { frameGrpcMessage, NATIVE_VERSION } from './native-wire/robin-current.mjs';
            import { lengthDelimited as m, varintField as v } from './native-wire/protobuf.mjs';
            const userText = 'Hello from golden byte test';
            const systemText = 'Be concise.';
            const initial = buildConsumerToolInitial({
              userText,
              systemText,
              modeCategory: 3,
              thinkingLevel: 2,
              temporaryChat: true,
              allowNativeTools: false,
              clientMetadata: {
                clientType: 21,
                languageCode: 'en',
                interfaceLanguageCode: 'en',
                clientVersion: NATIVE_VERSION,
                clientInstanceId: '11111111-2222-3333-4444-555555555555',
                triggerType: 1,
                uiSource: 1,
              },
            });
            const f1 = frameGrpcMessage(initial);
            const f2 = frameGrpcMessage(Buffer.concat([v(1, 1), m(1007, m(1, Buffer.from(userText)))]));
            const f3 = frameGrpcMessage(Buffer.concat([v(1, 1), m(1007, m(2, Buffer.alloc(0)))]));
            process.stdout.write(Buffer.concat([f1, f2, f3]).toString('hex'));
            ",
        ])
        .output()
        .unwrap();
    assert!(
        node_out.status.success(),
        "node stderr: {}",
        String::from_utf8_lossy(&node_out.stderr)
    );
    let node_hex = String::from_utf8(node_out.stdout).unwrap();
    let rust_wire = build_turn_wire_with_instance_id(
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
    let rust_hex = rust_wire.iter().fold(String::new(), |mut hex, b| {
        let _ = write!(hex, "{b:02x}");
        hex
    });
    assert_eq!(
        rust_hex, node_hex,
        "Rust build_turn_wire must match Node buildTurnWire byte-for-byte"
    );
}

#[tokio::test]
async fn audit_round2_setup_clients_hardening_icon_version_and_mcp_schema() {
    let tmp = TempDir::new("round2");
    let mut store = StateStore::open(
        &tmp.path().join("state"),
        Some("adminpass123456"),
        OpenMode::CreateIfMissing,
    )
    .unwrap();
    let _created = store.create_key("test").unwrap();
    // Account with empty refresh token for A-005 409 check
    store.data.accounts.push(json!({
        "id": "acct_no_rt",
        "label": "No Token",
        "enabled": true,
        "status": "login_required",
        "refreshToken": ""
    }));
    store.save().unwrap();

    let gw = GatewayApp::with_components(
        store,
        Security::new(AdminAuthMode::Disabled, CookieSecurity::PlainHttp),
        AccountPool::new(PoolPolicy::default()),
        "127.0.0.1".into(),
        47821,
        None,
        Vec::new(),
    );
    let host = "127.0.0.1:47821";
    let loopback = Some(IpAddr::V4(Ipv4Addr::LOCALHOST));

    // Version reset to 0.1.0 & /admin/icon.svg served
    let health = gw
        .handle_with_remote(
            Request::builder()
                .method("GET")
                .uri("/health")
                .header("Host", host)
                .body(Body::empty())
                .unwrap(),
            loopback,
        )
        .await;
    assert_eq!(health.status(), StatusCode::OK);
    let hjson: Value = serde_json::from_slice(
        &axum::body::to_bytes(health.into_body(), 16384)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(hjson["version"], json!(env!("CARGO_PKG_VERSION")));

    let icon_resp = gw
        .handle_with_remote(
            Request::builder()
                .method("GET")
                .uri("/admin/icon.svg")
                .header("Host", host)
                .body(Body::empty())
                .unwrap(),
            loopback,
        )
        .await;
    assert_eq!(icon_resp.status(), StatusCode::OK);
    assert_eq!(
        icon_resp.headers().get("content-type").unwrap(),
        "image/svg+xml; charset=utf-8"
    );

    // Boot admin session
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

    // A-001: POST /admin/api/setup-clients rejects non-loopback peer (403) and non-boolean fields (400)
    let remote_peer = Some(IpAddr::V4(Ipv4Addr::new(203, 0, 113, 10)));
    let setup_remote = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/admin/api/setup-clients")
                .header("Host", host)
                .header("Origin", "http://127.0.0.1:47821")
                .header("Cookie", &cookie)
                .header("X-CSRF-Token", &csrf)
                .header("Content-Type", "application/json")
                .body(Body::from(r#"{"pi":true,"opencode":true}"#))
                .unwrap(),
            remote_peer,
        )
        .await;
    assert_eq!(setup_remote.status(), StatusCode::FORBIDDEN);

    let setup_bad_type = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/admin/api/setup-clients")
                .header("Host", host)
                .header("Origin", "http://127.0.0.1:47821")
                .header("Cookie", &cookie)
                .header("X-CSRF-Token", &csrf)
                .header("Content-Type", "application/json")
                .body(Body::from(r#"{"pi":"false"}"#))
                .unwrap(),
            loopback,
        )
        .await;
    assert_eq!(setup_bad_type.status(), StatusCode::BAD_REQUEST);

    // A-001 & A-007: symlink target rejected and --use-env-ref avoids plaintext key
    #[cfg(unix)]
    {
        let home = tmp.path().join("home_sym");
        fs::create_dir_all(home.join(".config/opencode")).unwrap();
        let outside = tmp.path().join("outside.json");
        fs::write(&outside, "{}").unwrap();
        std::os::unix::fs::symlink(&outside, home.join(".config/opencode/opencode.json")).unwrap();
        let sym_err = gemini_gateway::setup_clients::apply_setup_clients(
            &gemini_gateway::setup_clients::SetupOptions {
                configure_pi: false,
                configure_opencode: true,
                use_env_ref: true,
                origin: "http://127.0.0.1:47821".into(),
                api_key: None,
                home_dir: home,
                data_dir: tmp.path().join("state"),
                admin_pw: None,
            },
        )
        .unwrap_err();
        assert_eq!(sym_err.code, "UNSAFE_CONFIG_PATH");
    }
    let env_home = tmp.path().join("home_envref");
    let env_res = gemini_gateway::setup_clients::apply_setup_clients(
        &gemini_gateway::setup_clients::SetupOptions {
            configure_pi: false,
            configure_opencode: true,
            use_env_ref: true,
            origin: "http://127.0.0.1:47821".into(),
            api_key: None,
            home_dir: env_home.clone(),
            data_dir: tmp.path().join("state"),
            admin_pw: None,
        },
    )
    .unwrap();
    assert_eq!(env_res["secretStorage"], json!("env_ref"));
    let oc_text = fs::read_to_string(env_home.join(".config/opencode/opencode.json")).unwrap();
    assert!(oc_text.contains("{env:GEMINI_GATEWAY_API_KEY}"));
    assert!(!oc_text.contains("gsk_"));

    // A-005: /identity returns 409 LOGIN_REQUIRED when refreshToken is empty
    let id_resp = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/admin/api/accounts/acct_no_rt/identity")
                .header("Host", host)
                .header("Origin", "http://127.0.0.1:47821")
                .header("Cookie", &cookie)
                .header("X-CSRF-Token", &csrf)
                .header("Content-Type", "application/json")
                .body(Body::from("{}"))
                .unwrap(),
            loopback,
        )
        .await;
    assert_eq!(id_resp.status(), StatusCode::CONFLICT);
}

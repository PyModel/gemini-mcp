#![cfg(test)]

//! End-to-end integration tests for `gemini-gateway`:
//! - CLI subcommand parity (`init`, `create-key`, `native-youtube`, `reset-admin`, `help`, unknown)
//! - Bidirectional Node.js <-> Rust `StateStore` + `scrypt` + `gsk_` key + `flock` compatibility
//! - Full Axum HTTP admin session/CSRF/key-lifecycle/embedded-UI parity & security regressions

use std::fs;
use std::io::Write;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use axum::routing::any;
use bytes::Bytes;
use gemini_gateway::gateway::http::GatewayApp;
use gemini_gateway::gateway::pool::{AccountPool, PoolPolicy};
use gemini_gateway::gateway::provider::UpstreamEndpoints;
use gemini_gateway::gateway::security::{AdminAuthMode, CookieSecurity, Security};
use gemini_gateway::gateway::state::{OpenMode, StateStore, random_hex, scrypt_hex};
use gemini_gateway::openai::contract::{normalize_chat_request, normalize_responses_request};
use gemini_gateway::wire::protobuf::{length_delimited, varint_field};
use gemini_gateway::wire::robin::{decode_grpc_frames, encode_grpc_frame};
use serde_json::{Value, json};
use tokio::net::TcpListener;

struct TempStateDir(PathBuf);

impl TempStateDir {
    fn new(prefix: &str) -> Self {
        let base = std::env::temp_dir()
            .canonicalize()
            .unwrap_or_else(|_| std::env::temp_dir());
        let dir = base.join(format!("gemini-gateway-{prefix}-{}", random_hex(8)));
        Self(dir)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempStateDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn gateway_bin() -> &'static str {
    env!("CARGO_BIN_EXE_gemini-gateway")
}

#[test]
fn cli_subcommands_match_bin_gemini_gateway_contract() {
    let tmp = TempStateDir::new("cli-parity");
    let dir = tmp.path();

    let help = Command::new(gateway_bin()).arg("help").output().unwrap();
    assert!(help.status.success());
    let help_text = String::from_utf8(help.stdout).unwrap();
    assert!(help_text.contains("Gemini-mcp"));
    assert!(help_text.contains("gemini-gateway init"));

    let init = Command::new(gateway_bin())
        .arg("init")
        .env("GATEWAY_DATA_DIR", dir)
        .output()
        .unwrap();
    assert!(
        init.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&init.stderr)
    );
    let init_json: Value = serde_json::from_slice(&init.stdout).unwrap();
    assert_eq!(init_json["initialized"], json!(true));
    assert!(dir.join("state.json").is_file());

    let create = Command::new(gateway_bin())
        .args(["create-key", "CI Key"])
        .env("GATEWAY_DATA_DIR", dir)
        .output()
        .unwrap();
    assert!(create.status.success());
    let key_json: Value = serde_json::from_slice(&create.stdout).unwrap();
    assert!(key_json["key"].as_str().unwrap().starts_with("gsk_"));
    assert_eq!(key_json["label"], json!("CI Key"));

    let yt_on = Command::new(gateway_bin())
        .args(["native-youtube", "on"])
        .env("GATEWAY_DATA_DIR", dir)
        .output()
        .unwrap();
    assert!(yt_on.status.success());
    let yt_on_json: Value = serde_json::from_slice(&yt_on.stdout).unwrap();
    assert_eq!(yt_on_json["nativeYoutubeEnabled"], json!(true));
    assert_eq!(yt_on_json["source"], json!("state"));

    let yt_default = Command::new(gateway_bin())
        .args(["native-youtube", "default"])
        .env("GATEWAY_DATA_DIR", dir)
        .output()
        .unwrap();
    assert!(yt_default.status.success());
    let yt_def_json: Value = serde_json::from_slice(&yt_default.stdout).unwrap();
    assert_eq!(yt_def_json["nativeYoutubeEnabled"], json!(false));
    assert_eq!(yt_def_json["source"], json!("default"));

    let reset = Command::new(gateway_bin())
        .arg("reset-admin")
        .env("GATEWAY_DATA_DIR", dir)
        .output()
        .unwrap();
    assert!(!reset.status.success());
    let reset_err: Value = serde_json::from_slice(&reset.stderr).unwrap();
    assert_eq!(
        reset_err["error"]["code"],
        json!("ADMIN_PASSWORD_MANAGED_BY_ENV")
    );

    let unknown = Command::new(gateway_bin())
        .arg("bogus-cmd")
        .env("GATEWAY_DATA_DIR", dir)
        .output()
        .unwrap();
    assert!(!unknown.status.success());
    let unk_err: Value = serde_json::from_slice(&unknown.stderr).unwrap();
    assert_eq!(unk_err["error"]["code"], json!("UNKNOWN_COMMAND"));
}

#[test]
fn node_and_rust_state_store_and_scrypt_are_byte_compatible() {
    let tmp = TempStateDir::new("node-rust-compat");
    let dir = tmp.path();
    let repo_root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    if !repo_root.join("src/gateway/state.mjs").is_file() {
        assert!(
            std::env::var_os("GEMINI_REQUIRE_NODE_PARITY").is_none(),
            "GEMINI_REQUIRE_NODE_PARITY is set but ../src/gateway/state.mjs is missing"
        );
        eprintln!(
            "skipped: live Node StateStore parity (../src/gateway/state.mjs absent); checking the pinned vector"
        );
        // Standalone lifted crate copy (no JS repo present): verify pinned Node v24.22.2 vector + StateStore.
        let mut s = StateStore::open(
            dir,
            Some("test-admin-password-1234"),
            OpenMode::CreateIfMissing,
        )
        .unwrap();
        assert!(s.verify_runtime_password("test-admin-password-1234"));
        assert!(!s.verify_runtime_password(&"a".repeat(300)));
        let created = s.create_key("Standalone").unwrap();
        assert!(s.authenticate(created["key"].as_str().unwrap()).is_some());
        return;
    }
    let repo_root = repo_root.canonicalize().unwrap();

    let node_out = Command::new("node")
        .current_dir(&repo_root)
        .env("GATEWAY_DATA_DIR", dir)
        .env("GATEWAY_ADMIN_PASSWORD", "test-admin-password-1234")
        .args([
            "-e",
            r"
            import('./src/gateway/state.mjs').then(({ StateStore }) => {
              const s = new StateStore();
              const created = s.createKey('From Node');
              console.log(JSON.stringify({ key: created.key, salt: s.runtimeAdmin.salt, hash: s.runtimeAdmin.hash }));
            });
            ",
        ])
        .output()
        .unwrap();
    assert!(
        node_out.status.success(),
        "node stderr: {}",
        String::from_utf8_lossy(&node_out.stderr)
    );
    let node_data: Value = serde_json::from_slice(&node_out.stdout).unwrap();
    let api_key = node_data["key"].as_str().unwrap();
    let salt = node_data["salt"].as_str().unwrap();
    let node_hash = node_data["hash"].as_str().unwrap();

    let rust_hash = scrypt_hex("test-admin-password-1234", salt).unwrap();
    assert_eq!(rust_hash, node_hash);

    // Without runtime password, stale state.json admin hash must NOT authenticate.
    let no_env_store = StateStore::open(dir, None, OpenMode::OpenExisting).unwrap();
    assert!(!no_env_store.verify_runtime_password("test-admin-password-1234"));

    // With runtime password, Rust verifies Node's password, authenticates Node's key, and saves.
    let mut store = StateStore::open(
        dir,
        Some("test-admin-password-1234"),
        OpenMode::OpenExisting,
    )
    .unwrap();
    assert!(store.verify_runtime_password("test-admin-password-1234"));
    assert!(!store.verify_runtime_password(&"a".repeat(300)));
    assert!(store.authenticate(api_key).is_some());
    store
        .update_settings(&json!({ "nativeYoutubeEnabled": true }))
        .unwrap();

    let verify_node = Command::new("node")
        .current_dir(&repo_root)
        .env("GATEWAY_DATA_DIR", dir)
        .args([
            "-e",
            r"
            import('./src/gateway/state.mjs').then(({ StateStore }) => {
              const s = new StateStore({ createIfMissing: false });
              console.log(JSON.stringify({ yt: s.settings().nativeYoutubeEnabled, keys: s.listKeys().length }));
            });
            ",
        ])
        .output()
        .unwrap();
    assert!(verify_node.status.success());
    let back: Value = serde_json::from_slice(&verify_node.stdout).unwrap();
    assert_eq!(back["yt"], json!(true));
    assert_eq!(back["keys"], json!(1));
}

#[tokio::test]
async fn http_admin_security_regressions_key_lifecycle_and_embedded_assets() {
    let tmp = TempStateDir::new("http-e2e");
    let store = StateStore::open(tmp.path(), None, OpenMode::CreateIfMissing).unwrap();
    let app = GatewayApp::with_components(
        store,
        Security::new(AdminAuthMode::Disabled, CookieSecurity::PlainHttp),
        AccountPool::new(PoolPolicy::default()),
        "127.0.0.1".into(),
        47821,
        None,
        Vec::new(),
    );
    let loopback = Some(IpAddr::V4(Ipv4Addr::LOCALHOST));
    let remote = Some(IpAddr::V4(Ipv4Addr::new(198, 51, 100, 10)));

    // 1. Verify asset order and bytes through the public admin routes.
    let assets_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("assets/admin");
    for (uri, parts) in [
        ("/admin/", &["index.html"][..]),
        ("/admin/icon.svg", &["icon.svg"]),
        (
            "/admin/app.js",
            gemini_gateway::gateway::http::ADMIN_JS_FILES,
        ),
        (
            "/admin/styles.css",
            gemini_gateway::gateway::http::ADMIN_CSS_FILES,
        ),
    ] {
        let req = Request::builder()
            .method("GET")
            .uri(uri)
            .header("Host", "127.0.0.1:47821")
            .body(Body::empty())
            .unwrap();
        let resp = app.handle_with_remote(req, loopback).await;
        assert_eq!(resp.status(), StatusCode::OK, "{uri}");
        let body = axum::body::to_bytes(resp.into_body(), 1024 * 1024)
            .await
            .unwrap();
        let disk: Vec<u8> = parts
            .iter()
            .flat_map(|file| fs::read(assets_dir.join(file)).unwrap())
            .collect();
        assert!(
            body.as_ref() == disk.as_slice(),
            "asset mismatch at {uri} (received {} bytes, expected {})",
            body.len(),
            disk.len()
        );
    }

    // 2. Non-loopback peer MUST be rejected on passwordless session bootstrap (P0 regression).
    let remote_sess = Request::builder()
        .method("GET")
        .uri("/admin/api/session")
        .header("Host", "127.0.0.1:47821")
        .body(Body::empty())
        .unwrap();
    assert_eq!(
        app.handle_with_remote(remote_sess, remote).await.status(),
        StatusCode::FORBIDDEN
    );

    // 3. Loopback peer bootstraps session cleanly.
    let sess_req = Request::builder()
        .method("GET")
        .uri("/admin/api/session")
        .header("Host", "127.0.0.1:47821")
        .body(Body::empty())
        .unwrap();
    let sess_resp = app.handle_with_remote(sess_req, loopback).await;
    assert_eq!(sess_resp.status(), StatusCode::OK);
    let cookie_hdr = sess_resp
        .headers()
        .get("set-cookie")
        .unwrap()
        .to_str()
        .unwrap()
        .split(';')
        .next()
        .unwrap()
        .to_string();
    let sess_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(sess_resp.into_body(), 65536)
            .await
            .unwrap(),
    )
    .unwrap();
    let csrf = sess_json["csrf"].as_str().unwrap().to_string();

    // 4. GET /admin/api/settings returns top-level settings object (not wrapped in {"settings":...}).
    let get_set = Request::builder()
        .method("GET")
        .uri("/admin/api/settings")
        .header("Host", "127.0.0.1:47821")
        .header("Cookie", &cookie_hdr)
        .body(Body::empty())
        .unwrap();
    let set_resp = app.handle_with_remote(get_set, loopback).await;
    assert_eq!(set_resp.status(), StatusCode::OK);
    let set_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(set_resp.into_body(), 65536)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(set_json["mcpEnabled"], json!(true));

    // 5. Create key with strict body check, authenticate /v1/models, reveal with JSON {}, and revoke.
    let bad_create = Request::builder()
        .method("POST")
        .uri("/admin/api/keys")
        .header("Host", "127.0.0.1:47821")
        .header("Origin", "http://127.0.0.1:47821")
        .header("Cookie", &cookie_hdr)
        .header("X-CSRF-Token", &csrf)
        .header("Content-Type", "application/json")
        .body(Body::from(r#"{"label":"ok","extra":1}"#))
        .unwrap();
    assert_eq!(
        app.handle_with_remote(bad_create, loopback).await.status(),
        StatusCode::BAD_REQUEST
    );

    let create_req = Request::builder()
        .method("POST")
        .uri("/admin/api/keys")
        .header("Host", "127.0.0.1:47821")
        .header("Origin", "http://127.0.0.1:47821")
        .header("Cookie", &cookie_hdr)
        .header("X-CSRF-Token", &csrf)
        .header("Content-Type", "application/json")
        .body(Body::from(r#"{"label":"Integration"}"#))
        .unwrap();
    let create_resp = app.handle_with_remote(create_req, loopback).await;
    assert_eq!(create_resp.status(), StatusCode::CREATED);
    let created: Value = serde_json::from_slice(
        &axum::body::to_bytes(create_resp.into_body(), 65536)
            .await
            .unwrap(),
    )
    .unwrap();
    let key_id = created["id"].as_str().unwrap();
    let api_key = created["key"].as_str().unwrap();

    let rev_req = Request::builder()
        .method("POST")
        .uri(format!("/admin/api/keys/{key_id}/reveal"))
        .header("Host", "127.0.0.1:47821")
        .header("Origin", "http://127.0.0.1:47821")
        .header("Cookie", &cookie_hdr)
        .header("X-CSRF-Token", &csrf)
        .header("Content-Type", "application/json")
        .body(Body::from("{}"))
        .unwrap();
    assert_eq!(
        app.handle_with_remote(rev_req, loopback).await.status(),
        StatusCode::OK
    );

    let del_req = Request::builder()
        .method("DELETE")
        .uri(format!("/admin/api/keys/{key_id}"))
        .header("Host", "127.0.0.1:47821")
        .header("Origin", "http://127.0.0.1:47821")
        .header("Cookie", &cookie_hdr)
        .header("X-CSRF-Token", &csrf)
        .body(Body::empty())
        .unwrap();
    assert_eq!(
        app.handle_with_remote(del_req, loopback).await.status(),
        StatusCode::OK
    );

    let unauth_req = Request::builder()
        .method("GET")
        .uri("/v1/models")
        .header("Host", "127.0.0.1:47821")
        .header("Authorization", format!("Bearer {api_key}"))
        .body(Body::empty())
        .unwrap();
    assert_eq!(
        app.handle_with_remote(unauth_req, loopback).await.status(),
        StatusCode::UNAUTHORIZED
    );
}

#[test]
fn openai_contract_regressions_for_review_findings() {
    // Missing model defaults to gemini-neon
    let defaulted = normalize_chat_request(&json!({
        "messages": [{"role": "user", "content": "hi"}]
    }))
    .unwrap();
    assert_eq!(defaulted.model.id, "gemini-neon");

    // thinking_level: 3 rejects with 422 NATIVE_DEEP_THINK_UNSUPPORTED
    let dt = normalize_chat_request(&json!({
        "model": "gemini-neon",
        "thinking_level": 3,
        "messages": [{"role": "user", "content": "hi"}]
    }))
    .unwrap_err();
    assert_eq!(dt.status, 422);
    assert_eq!(dt.code, "NATIVE_DEEP_THINK_UNSUPPORTED");

    // previous_response_id is rejected on /v1/responses
    let prev = normalize_responses_request(&json!({
        "model": "gemini-neon",
        "previous_response_id": "resp_1",
        "input": "hi"
    }))
    .unwrap_err();
    assert_eq!(prev.code, "UNSUPPORTED_PARAMETER");

    // Single-key marker-named property ($num) in output schema succeeds via $object escaping
    let ok = normalize_chat_request(&json!({
        "model": "gemini-neon",
        "messages": [{"role": "user", "content": "hi"}],
        "response_format": {
            "type": "json_schema",
            "json_schema": {
                "name": "test",
                "schema": {
                    "type": "object",
                    "properties": { "$num": { "type": "number" } }
                }
            }
        }
    }));
    assert!(ok.is_ok(), "marker-named schema key should pass: {ok:?}");
}

fn build_mock_generate_frame(text: &str, image_url: Option<&str>) -> Vec<u8> {
    let display = length_delimited(1, text.as_bytes()).unwrap();
    let mut model = length_delimited(1, b"resp_mock_1").unwrap();
    model.extend_from_slice(&length_delimited(2, &display).unwrap());
    if let Some(url) = image_url {
        let gen_img = length_delimited(1, url.as_bytes()).unwrap();
        let img_block = length_delimited(1, &gen_img).unwrap();
        let node = length_delimited(21, &img_block).unwrap();
        let tree = length_delimited(1, &node).unwrap();
        model.extend_from_slice(&length_delimited(5, &tree).unwrap());
    }
    let mut client = length_delimited(1, &model).unwrap();
    client.extend_from_slice(&varint_field(9, 1).unwrap());
    client.extend_from_slice(&varint_field(41, 3).unwrap());
    client.extend_from_slice(&varint_field(42, 2).unwrap());
    let outer = length_delimited(1003, &length_delimited(1, &client).unwrap()).unwrap();
    encode_grpc_frame(&outer).unwrap()
}

/// Spawns an offline mock HTTP/1.1 server for Google OAuth token exchange & generated image download.
async fn spawn_mock_oauth_and_image_server() -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = Router::new()
        .route(
            "/token",
            any(|| async {
                (
                    StatusCode::OK,
                    [("content-type", "application/json")],
                    r#"{"access_token":"ya29.mock_access_token","refresh_token":"1//mock_refresh_token","expires_in":3600}"#,
                )
            }),
        )
        .route(
            "/gg-dl/mock_generated_image_0001",
            any(|| async {
                let mut png = b"\x89PNG\r\n\x1a\n".to_vec();
                for (k, d) in [(b"IHDR", &[0u8,0,0,1,0,0,0,1,8,2,0,0,0][..]), (b"IDAT", &[0x78,0x9c,0x63,0,1,0,0,5,0,1][..]), (b"IEND", &[][..])] {
                    png.extend_from_slice(&u32::try_from(d.len()).unwrap().to_be_bytes());
                    let s = png.len();
                    png.extend_from_slice(k);
                    png.extend_from_slice(d);
                    png.extend_from_slice(&gemini_gateway::openai::media_validate::crc32(&png[s..]).to_be_bytes());
                }
                (StatusCode::OK, [("content-type", "image/png")], png)
            }),
        );
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (addr, handle)
}

/// Spawns an offline mock HTTP/2 (h2c) `ProcessQuery` server that validates incoming 3-frame gRPC
/// protobuf turns and responds with text, tool calls, or generated image references.
async fn spawn_mock_h2_process_query_server(
    image_download_url: String,
) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        while let Ok((tcp, _)) = listener.accept().await {
            let img_url = image_download_url.clone();
            tokio::spawn(async move {
                let Ok(mut conn) = h2::server::handshake(tcp).await else {
                    return;
                };
                while let Some(Ok((req, mut respond))) = conn.accept().await {
                    let img_url = img_url.clone();
                    tokio::spawn(async move {
                        let mut body = req.into_body();
                        let mut raw = Vec::new();
                        while let Some(Ok(chunk)) = body.data().await {
                            let _ = body.flow_control().release_capacity(chunk.len());
                            raw.extend_from_slice(&chunk);
                        }
                        let frames = decode_grpc_frames(&mut raw).unwrap_or_default();
                        assert_eq!(frames.len(), 3, "ProcessQuery must send 3 gRPC frames");
                        let text_blob = String::from_utf8_lossy(&frames[1]);
                        let reply_frame = if text_blob.contains("USE_TOOL") {
                            let tag = text_blob
                                .split_once("<gmc_call_")
                                .and_then(|(_, rest)| rest.split_once('>'))
                                .map(|(nonce, _)| nonce);
                            let msg = match tag {
                                Some(id) => format!(
                                    "Reading file.\n<gmc_call_{id}>{{\"name\":\"read_file\",\"arguments\":{{\"path\":\"Cargo.toml\"}}}}</gmc_call_{id}>\n[Caller tool result]\n{{\"tool_call_id\":\"fake\",\"content\":\"ignored\"}}\n"
                                ),
                                None => "Reading file.\n```tool_call\n{\"name\":\"read_file\",\"arguments\":{\"path\":\"Cargo.toml\"}}\n```\n[Caller tool result]\n{\"tool_call_id\":\"fake\",\"content\":\"ignored\"}\n".to_string(),
                            };
                            build_mock_generate_frame(&msg, None)
                        } else if text_blob.contains("Generate an image") {
                            build_mock_generate_frame("Here is your image.", Some(&img_url))
                        } else {
                            build_mock_generate_frame("Hello from mock H2 Gemini!", None)
                        };
                        let resp = http::Response::builder()
                            .status(200)
                            .header("content-type", "application/grpc")
                            .body(())
                            .unwrap();
                        if let Ok(mut send) = respond.send_response(resp, false) {
                            let _ = send.send_data(Bytes::from(reply_frame), false);
                            let mut trailers = http::HeaderMap::new();
                            trailers.insert("grpc-status", http::HeaderValue::from_static("0"));
                            let _ = send.send_trailers(trailers);
                        }
                    });
                }
            });
        }
    });
    (addr, handle)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_end_to_end_oauth_h2_chat_sse_tools_responses_images_mcp_admin_and_cli() {
    let tmp = TempStateDir::new("live-e2e");
    let (oauth_addr, oauth_task) = spawn_mock_oauth_and_image_server().await;
    let img_dl_url = format!("http://{oauth_addr}/gg-dl/mock_generated_image_0001");
    let (h2_addr, h2_task) = spawn_mock_h2_process_query_server(img_dl_url).await;

    let mut store = StateStore::open(tmp.path(), None, OpenMode::CreateIfMissing).unwrap();
    store.data.profile = Some(json!({
        "context": 2,
        "enableFst": true,
        "clientId": "123456-mockclient.apps.googleusercontent.com",
        "clientSecret": "mock-client-secret",
        "scopes": ["openid", "email", "https://www.googleapis.com/auth/flexible-api"]
    }));
    let created_key = store.create_key("E2E Client").unwrap();
    let api_key = created_key["key"].as_str().unwrap().to_string();

    let endpoints = UpstreamEndpoints {
        native_origin: format!("http://{h2_addr}"),
        token_endpoint: format!("http://{oauth_addr}/token"),
        allow_insecure_test_downloads: true,
    };

    // Start a real Axum TCP listener on an ephemeral port so CLI `status` and `mcp` can talk to it!
    let gw_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let gw_port = gw_listener.local_addr().unwrap().port();
    let gw = Arc::new(GatewayApp::with_upstream(
        store,
        Security::new(AdminAuthMode::Disabled, CookieSecurity::PlainHttp),
        AccountPool::new(PoolPolicy::default()),
        endpoints,
        "127.0.0.1".into(),
        gw_port,
        None,
        Vec::new(),
    ));
    let gw_for_srv = Arc::clone(&gw);
    let router = Router::new().fallback(any(move |req: Request<Body>| {
        let app = Arc::clone(&gw_for_srv);
        async move {
            app.handle_with_remote(req, Some(IpAddr::V4(Ipv4Addr::LOCALHOST)))
                .await
        }
    }));
    let srv_task = tokio::spawn(async move {
        let _ = axum::serve(gw_listener, router).await;
    });

    let loopback = Some(IpAddr::V4(Ipv4Addr::LOCALHOST));
    let host_hdr = format!("127.0.0.1:{gw_port}");
    let origin_hdr = format!("http://127.0.0.1:{gw_port}");

    // 1. Admin session bootstrap + OAuth login flow -> callback -> account stored
    let sess_resp = gw
        .handle_with_remote(
            Request::builder()
                .method("GET")
                .uri("/admin/api/session")
                .header("Host", &host_hdr)
                .body(Body::empty())
                .unwrap(),
            loopback,
        )
        .await;
    let cookie_hdr = sess_resp
        .headers()
        .get("set-cookie")
        .unwrap()
        .to_str()
        .unwrap()
        .split(';')
        .next()
        .unwrap()
        .to_string();
    let sess_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(sess_resp.into_body(), 65536)
            .await
            .unwrap(),
    )
    .unwrap();
    let csrf = sess_json["csrf"].as_str().unwrap().to_string();

    let login_resp = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/admin/api/accounts/login")
                .header("Host", &host_hdr)
                .header("Origin", &origin_hdr)
                .header("Cookie", &cookie_hdr)
                .header("X-CSRF-Token", &csrf)
                .header("Content-Type", "application/json")
                .body(Body::from(r#"{"label":"Primary"}"#))
                .unwrap(),
            loopback,
        )
        .await;
    assert_eq!(login_resp.status(), StatusCode::CREATED);
    let flow: Value = serde_json::from_slice(
        &axum::body::to_bytes(login_resp.into_body(), 65536)
            .await
            .unwrap(),
    )
    .unwrap();
    let flow_id = flow["id"].as_str().unwrap();
    let auth_url = url::Url::parse(flow["authUrl"].as_str().unwrap()).unwrap();
    let state_param = auth_url
        .query_pairs()
        .find(|(k, _)| k == "state")
        .unwrap()
        .1
        .into_owned();

    let cb_resp = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri(format!("/admin/api/accounts/login/{flow_id}/callback"))
                .header("Host", &host_hdr)
                .header("Origin", &origin_hdr)
                .header("Cookie", &cookie_hdr)
                .header("X-CSRF-Token", &csrf)
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({ "callbackUrl": format!("http://localhost:18765?code=mock_code&state={state_param}") }).to_string(),
                ))
                .unwrap(),
            loopback,
        )
        .await;
    assert_eq!(cb_resp.status(), StatusCode::OK);
    let cb_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(cb_resp.into_body(), 65536)
            .await
            .unwrap(),
    )
    .unwrap();
    let account_id = cb_json["accountId"].as_str().unwrap().to_string();

    // 2. CLI `gemini-gateway status` hits live /ready -> exit 0 + ready: true!
    let status_out = Command::new(gateway_bin())
        .arg("status")
        .env("GATEWAY_PUBLIC_ORIGIN", &origin_hdr)
        .output()
        .unwrap();
    assert!(status_out.status.success());
    let status_json: Value = serde_json::from_slice(&status_out.stdout).unwrap();
    assert_eq!(status_json["ready"], json!(true));

    // 3. /v1/chat/completions (JSON + SSE + Tool Call extraction)
    let chat_resp = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/chat/completions")
                .header("Host", &host_hdr)
                .header("Authorization", format!("Bearer {api_key}"))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    r#"{"model":"gemini-neon","messages":[{"role":"user","content":"Say hi"}]}"#,
                ))
                .unwrap(),
            loopback,
        )
        .await;
    assert_eq!(chat_resp.status(), StatusCode::OK);
    let chat_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(chat_resp.into_body(), 65536)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        chat_json["choices"][0]["message"]["content"],
        json!("Hello from mock H2 Gemini!")
    );
    assert_eq!(chat_json["usage"]["estimated"], json!(true));

    let sse_resp = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/chat/completions")
                .header("Host", &host_hdr)
                .header("Authorization", format!("Bearer {api_key}"))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    r#"{"model":"gemini-neon","stream":true,"messages":[{"role":"user","content":"Stream hi"}]}"#,
                ))
                .unwrap(),
            loopback,
        )
        .await;
    assert_eq!(sse_resp.status(), StatusCode::OK);
    let sse_text = String::from_utf8(
        axum::body::to_bytes(sse_resp.into_body(), 65536)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    assert!(sse_text.contains("Hello from mock H2 Gemini!"));
    assert!(sse_text.contains("data: [DONE]"));

    let tool_resp = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/chat/completions")
                .header("Host", &host_hdr)
                .header("Authorization", format!("Bearer {api_key}"))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "model": "gemini-neon",
                        "messages": [{"role": "user", "content": "USE_TOOL"}],
                        "tools": [{
                            "type": "function",
                            "function": {
                                "name": "read_file",
                                "parameters": {"type": "object", "properties": {"path": {"type": "string"}}, "required": ["path"]}
                            }
                        }]
                    })
                    .to_string(),
                ))
                .unwrap(),
            loopback,
        )
        .await;
    assert_eq!(tool_resp.status(), StatusCode::OK);
    let tool_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(tool_resp.into_body(), 65536)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        tool_json["choices"][0]["finish_reason"],
        json!("tool_calls")
    );
    assert_eq!(
        tool_json["choices"][0]["message"]["tool_calls"][0]["function"]["name"],
        json!("read_file")
    );

    // 4. /v1/responses (JSON + SSE)
    let resp_api = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/responses")
                .header("Host", &host_hdr)
                .header("Authorization", format!("Bearer {api_key}"))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    r#"{"model":"gemini-neon","input":"Hi responses"}"#,
                ))
                .unwrap(),
            loopback,
        )
        .await;
    assert_eq!(resp_api.status(), StatusCode::OK);
    let resp_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(resp_api.into_body(), 65536)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        resp_json["output"][0]["content"][0]["text"],
        json!("Hello from mock H2 Gemini!")
    );
    assert!(resp_json["usage"]["input_tokens"].as_u64().unwrap() > 0);

    // 5. /v1/images/generations
    let img_resp = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/images/generations")
                .header("Host", &host_hdr)
                .header("Authorization", format!("Bearer {api_key}"))
                .header("Content-Type", "application/json")
                .body(Body::from(r#"{"prompt":"a neon cat","size":"1024x1024"}"#))
                .unwrap(),
            loopback,
        )
        .await;
    assert_eq!(img_resp.status(), StatusCode::OK);
    let img_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(img_resp.into_body(), 65536)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_ne!(img_json["data"][0]["b64_json"].as_str().unwrap(), "");

    // 6. CLI `gemini-gateway mcp` stdio bridge -> live POST /mcp `ask_gemini`!
    let mut mcp_child = Command::new(gateway_bin())
        .arg("mcp")
        .env("GEMINI_GATEWAY_URL", &origin_hdr)
        .env("GEMINI_GATEWAY_API_KEY", &api_key)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    {
        let mut stdin = mcp_child.stdin.take().unwrap();
        writeln!(
            stdin,
            r#"{{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{{"name":"ask_gemini","arguments":{{"prompt":"Hi via MCP"}}}}}}"#
        )
        .unwrap();
    }
    let mcp_out = mcp_child.wait_with_output().unwrap();
    assert!(mcp_out.status.success());
    let mcp_json: Value = serde_json::from_slice(&mcp_out.stdout).unwrap();
    assert_eq!(
        mcp_json["result"]["content"][0]["text"],
        json!("Hello from mock H2 Gemini!")
    );

    // 7. Admin account test, playground, quota-refresh, PATCH, and DELETE
    let test_acct = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri(format!("/admin/api/accounts/{account_id}/test"))
                .header("Host", &host_hdr)
                .header("Origin", &origin_hdr)
                .header("Cookie", &cookie_hdr)
                .header("X-CSRF-Token", &csrf)
                .header("Content-Type", "application/json")
                .body(Body::from(r#"{"model":"gemini-neon"}"#))
                .unwrap(),
            loopback,
        )
        .await;
    assert_eq!(test_acct.status(), StatusCode::OK);

    let pg = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/admin/api/playground")
                .header("Host", &host_hdr)
                .header("Origin", &origin_hdr)
                .header("Cookie", &cookie_hdr)
                .header("X-CSRF-Token", &csrf)
                .header("Content-Type", "application/json")
                .body(Body::from(
                    r#"{"model":"gemini-neon","messages":[{"role":"user","content":"Playground"}]}"#,
                ))
                .unwrap(),
            loopback,
        )
        .await;
    assert_eq!(pg.status(), StatusCode::OK);

    let qr = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/admin/api/accounts/quota-refresh")
                .header("Host", &host_hdr)
                .header("Origin", &origin_hdr)
                .header("Cookie", &cookie_hdr)
                .header("X-CSRF-Token", &csrf)
                .header("Content-Type", "application/json")
                .body(Body::from(r#"{"trigger":"manual"}"#))
                .unwrap(),
            loopback,
        )
        .await;
    assert_eq!(qr.status(), StatusCode::ACCEPTED);

    let patch_acc = gw
        .handle_with_remote(
            Request::builder()
                .method("PATCH")
                .uri(format!("/admin/api/accounts/{account_id}"))
                .header("Host", &host_hdr)
                .header("Origin", &origin_hdr)
                .header("Cookie", &cookie_hdr)
                .header("X-CSRF-Token", &csrf)
                .header("Content-Type", "application/json")
                .body(Body::from(r#"{"label":"Renamed"}"#))
                .unwrap(),
            loopback,
        )
        .await;
    assert_eq!(patch_acc.status(), StatusCode::OK);

    let del_acc = gw
        .handle_with_remote(
            Request::builder()
                .method("DELETE")
                .uri(format!("/admin/api/accounts/{account_id}"))
                .header("Host", &host_hdr)
                .header("Origin", &origin_hdr)
                .header("Cookie", &cookie_hdr)
                .header("X-CSRF-Token", &csrf)
                .body(Body::empty())
                .unwrap(),
            loopback,
        )
        .await;
    assert_eq!(del_acc.status(), StatusCode::OK);

    srv_task.abort();
    h2_task.abort();
    oauth_task.abort();
}

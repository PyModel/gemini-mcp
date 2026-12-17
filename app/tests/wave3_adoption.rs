#![cfg(test)]
//! Wave 3 adoption integration tests (`G-09`, `G-10`, `G-12`, `G-16`, `G-18`):
//! OAuth Scotty resumable multimodal upload + per-account SHA-256 cache + SSRF guard,
//! extended client setup (Codex/Claude/Cursor/Relay + `--remove`), zero-mutation `launch` env,
//! daemon PID/`0600` `gateway.env`/idle-timeout, and one-shot `chat` attachment builder.

use std::fs;
use std::net::{IpAddr, Ipv4Addr};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use axum::body::Body;
use axum::http::{HeaderMap, HeaderValue, Request, StatusCode};
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use bytes::Bytes;
use gemini_gateway::cli_chat::build_chat_cli_payload;
use gemini_gateway::cli_daemon::{
    DaemonPidRecord, parse_start_options, read_pid_record, remove_pid_record,
    write_gateway_env_file, write_pid_record,
};
use gemini_gateway::cli_launch::{LaunchClient, build_launch_env};
use gemini_gateway::gateway::environment::EnvSnapshot;
use gemini_gateway::gateway::http::GatewayApp;
use gemini_gateway::gateway::media_upload::fetch_remote_media_ssrf_safe;
use gemini_gateway::gateway::pool::{AccountPool, PoolPolicy};
use gemini_gateway::gateway::provider::UpstreamEndpoints;
use gemini_gateway::gateway::security::{AdminAuthMode, CookieSecurity, Security};
use gemini_gateway::gateway::state::{OpenMode, StateStore, random_hex};
use gemini_gateway::setup_clients_extra::{
    ClientSyncAction, ExtraSetupRequest, apply_extra_client_setup,
};
use gemini_gateway::wire::protobuf::{length_delimited, varint_field};
use gemini_gateway::wire::robin::encode_grpc_frame;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

struct TempDir(PathBuf);

impl TempDir {
    fn new(prefix: &str) -> Self {
        let base = std::env::temp_dir()
            .canonicalize()
            .unwrap_or_else(|_| std::env::temp_dir());
        Self(base.join(format!("gemini-w3-{prefix}-{}", random_hex(8))))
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

fn text_frame(text: &str, mode: u64) -> Vec<u8> {
    let disp = length_delimited(1, text.as_bytes()).unwrap();
    let mut model = length_delimited(1, b"resp_w3").unwrap();
    model.extend_from_slice(&length_delimited(2, &disp).unwrap());
    let mut client = length_delimited(1, &model).unwrap();
    client.extend_from_slice(&varint_field(9, 1).unwrap());
    client.extend_from_slice(&varint_field(41, mode).unwrap());
    let outer = length_delimited(1003, &length_delimited(1, &client).unwrap()).unwrap();
    encode_grpc_frame(&outer).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn g09_scotty_upload_sha256_account_isolation_multimodal_and_ssrf_guard() {
    let scotty_calls = Arc::new(AtomicUsize::new(0));
    let scotty_calls_srv = Arc::clone(&scotty_calls);
    let scotty_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let scotty_addr = scotty_listener.local_addr().unwrap();
    let scotty_task = tokio::spawn(async move {
        while let Ok((mut sock, _)) = scotty_listener.accept().await {
            let calls_c = Arc::clone(&scotty_calls_srv);
            tokio::spawn(async move {
                let mut buf = vec![0u8; 65_536];
                let n = sock.read(&mut buf).await.unwrap_or(0);
                let head = String::from_utf8_lossy(&buf[..n]).into_owned();
                let seq = calls_c.fetch_add(1, Ordering::SeqCst);
                let resp = if head.starts_with("POST /upload/ ") {
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nX-Goog-Upload-URL: http://{scotty_addr}/upload/sess_{seq}\r\nConnection: close\r\n\r\n"
                    )
                } else {
                    let body = format!("/contrib_service/ttl_1d/blob_{seq}");
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    )
                };
                let _ = sock.write_all(resp.as_bytes()).await;
            });
        }
    });

    let captured_wires = Arc::new(std::sync::Mutex::new(Vec::<Vec<u8>>::new()));
    let wires_srv = Arc::clone(&captured_wires);
    let h2_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let h2_addr = h2_listener.local_addr().unwrap();
    let h2_task = tokio::spawn(async move {
        while let Ok((tcp, _)) = h2_listener.accept().await {
            let wires_c = Arc::clone(&wires_srv);
            tokio::spawn(async move {
                let Ok(mut conn) = h2::server::handshake(tcp).await else {
                    return;
                };
                while let Some(Ok((req, mut respond))) = conn.accept().await {
                    let wires_n = Arc::clone(&wires_c);
                    tokio::spawn(async move {
                        let mut bs = req.into_body();
                        let mut raw = Vec::new();
                        while let Some(Ok(c)) = bs.data().await {
                            let _ = bs.flow_control().release_capacity(c.len());
                            raw.extend_from_slice(&c);
                        }
                        wires_n.lock().unwrap().push(raw);
                        let resp = http::Response::builder()
                            .status(200)
                            .header("content-type", "application/grpc")
                            .body(())
                            .unwrap();
                        let Ok(mut send) = respond.send_response(resp, false) else {
                            return;
                        };
                        let _ =
                            send.send_data(Bytes::from(text_frame("Image+PDF analyzed", 3)), false);
                        let mut trailers = HeaderMap::new();
                        trailers.insert("grpc-status", HeaderValue::from_static("0"));
                        let _ = send.send_trailers(trailers);
                    });
                }
            });
        }
    });

    let tmp = TempDir::new("g09-scotty");
    let mut store =
        StateStore::open(&tmp.path().join("state"), None, OpenMode::CreateIfMissing).unwrap();
    let api_key = store.create_key("w3").unwrap()["key"]
        .as_str()
        .unwrap()
        .to_string();
    store.data.accounts.push(json!({
        "id": "acct_a",
        "label": "A",
        "enabled": true,
        "priority": 1,
        "refreshToken": "rt_a",
        "accessToken": "tok_a",
        "subscription": { "source": "official", "status": "ok", "tier": "ultra_neon" }
    }));
    store.data.accounts.push(json!({
        "id": "acct_b",
        "label": "B",
        "enabled": true,
        "priority": 2,
        "refreshToken": "rt_b",
        "accessToken": "tok_b",
        "subscription": { "source": "official", "status": "ok", "tier": "ultra_neon" }
    }));
    store.save().unwrap();

    let mut gw = GatewayApp::with_upstream(
        store,
        Security::new(AdminAuthMode::Disabled, CookieSecurity::PlainHttp),
        AccountPool::new(PoolPolicy::default()),
        UpstreamEndpoints {
            native_origin: format!("http://{h2_addr}"),
            token_endpoint: format!("http://{h2_addr}/token"),
            allow_insecure_test_downloads: true,
        },
        "127.0.0.1".into(),
        47821,
        None,
        Vec::new(),
    );
    gw.env = EnvSnapshot::from_pairs([
        (
            "GATEWAY_SCOTTY_UPLOAD_URL",
            format!("http://{scotty_addr}/upload/").as_str(),
        ),
        ("NO_PROXY", "*"),
    ]);
    let gw = Arc::new(gw);
    let host = "127.0.0.1:47821";
    let lo = Some(IpAddr::V4(Ipv4Addr::LOCALHOST));

    let mut valid_png = b"\x89PNG\r\n\x1a\n".to_vec();
    for (kind, data) in [
        (b"IHDR", &[0u8, 0, 0, 1, 0, 0, 0, 1, 8, 2, 0, 0, 0][..]),
        (
            b"IDAT",
            &[0x78, 0x9c, 0x63, 0x00, 0x01, 0x00, 0x00, 0x05, 0x00, 0x01][..],
        ),
        (b"IEND", &[][..]),
    ] {
        valid_png.extend_from_slice(&u32::try_from(data.len()).unwrap().to_be_bytes());
        let s = valid_png.len();
        valid_png.extend_from_slice(kind);
        valid_png.extend_from_slice(data);
        let crc = gemini_gateway::openai::media_validate::crc32(&valid_png[s..]);
        valid_png.extend_from_slice(&crc.to_be_bytes());
    }
    let png_b64 = STANDARD.encode(&valid_png);
    let pdf_b64 = STANDARD.encode(b"%PDF-1.4\n1 0 obj\n<<>>\nendobj\n%%EOF\n");
    let txt_b64 = STANDARD.encode(b"inline note body");
    let req_payload = json!({
        "model": "gemini-neon",
        "messages": [{
            "role": "user",
            "content": [
                { "type": "text", "text": "Inspect attachments" },
                { "type": "image_url", "image_url": { "url": format!("data:image/png;base64,{png_b64}") } },
                { "type": "file", "file": { "filename": "spec.pdf", "file_data": format!("data:application/pdf;base64,{pdf_b64}") } },
                { "type": "file", "file": { "filename": "note.txt", "file_data": format!("data:text/plain;base64,{txt_b64}") } }
            ]
        }]
    })
    .to_string();

    // Turn 1 on acct_a: uploads PNG (2 HTTP calls) + PDF (2 HTTP calls) = 4 Scotty calls
    let r1 = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/chat/completions")
                .header("Host", host)
                .header("Authorization", format!("Bearer {api_key}"))
                .header("Content-Type", "application/json")
                .body(Body::from(req_payload.clone()))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(r1.status(), StatusCode::OK);
    assert_eq!(scotty_calls.load(Ordering::SeqCst), 4);
    {
        let wires = captured_wires.lock().unwrap();
        let w0 = String::from_utf8_lossy(&wires[0]);
        assert!(w0.contains("/contrib_service/ttl_1d/blob_"));
        assert!(w0.contains("image/png"));
        assert!(w0.contains("application/pdf"));
        assert!(w0.contains("[Attached File: note.txt]\ninline note body"));
        assert!(!w0.contains(&png_b64));
    }

    // Turn 2 on acct_a with identical media -> 100% SHA-256 cache hit (0 new Scotty calls!)
    let r2 = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/chat/completions")
                .header("Host", host)
                .header("Authorization", format!("Bearer {api_key}"))
                .header("Content-Type", "application/json")
                .body(Body::from(req_payload))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(r2.status(), StatusCode::OK);
    assert_eq!(scotty_calls.load(Ordering::SeqCst), 4);

    // Turn 3 via Anthropic `/v1/messages` with `document` + nested image inside `tool_result` -> hits cache!
    let r3 = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/messages")
                .header("Host", host)
                .header("x-api-key", &api_key)
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "model": "claude-sonnet-4-5",
                        "max_tokens": 256,
                        "messages": [{
                            "role": "user",
                            "content": [
                                { "type": "document", "title": "spec.pdf", "source": { "type": "base64", "media_type": "application/pdf", "data": pdf_b64 } },
                                {
                                    "type": "tool_result",
                                    "tool_use_id": "toolu_1",
                                    "content": [
                                        { "type": "text", "text": "Captured view" },
                                        { "type": "image", "source": { "type": "base64", "media_type": "image/png", "data": png_b64 } }
                                    ]
                                }
                            ]
                        }]
                    })
                    .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(r3.status(), StatusCode::OK);
    assert_eq!(scotty_calls.load(Ordering::SeqCst), 4);

    // Turn 4 on acct_b (via Admin test-account route? Or disable acct_a via Admin API -> acct_b MUST NOT reuse acct_a cache!)
    let sess = gw
        .handle_with_remote(
            Request::builder()
                .method("GET")
                .uri("/admin/api/session")
                .header("Host", host)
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
    let sj: Value =
        serde_json::from_slice(&axum::body::to_bytes(sess.into_body(), 16384).await.unwrap())
            .unwrap();
    let csrf = sj["csrf"].as_str().unwrap();
    let dis = gw
        .handle_with_remote(
            Request::builder()
                .method("PATCH")
                .uri("/admin/api/accounts/acct_a")
                .header("Host", host)
                .header("Origin", "http://127.0.0.1:47821")
                .header("Cookie", &cookie)
                .header("X-CSRF-Token", csrf)
                .header("Content-Type", "application/json")
                .body(Body::from(json!({ "enabled": false }).to_string()))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(dis.status(), StatusCode::OK);
    let r4 = gw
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
                        "messages": [{
                            "role": "user",
                            "content": [
                                { "type": "image_url", "image_url": { "url": format!("data:image/png;base64,{png_b64}") } }
                            ]
                        }]
                    })
                    .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(r4.status(), StatusCode::OK);
    // acct_b uploaded fresh under its own OAuth token & cache namespace (+2 calls: 4 -> 6)
    assert_eq!(scotty_calls.load(Ordering::SeqCst), 6);

    // SSRF guard: remote fetch refuses loopback/private URL when allow_insecure_test_downloads = false
    let ssrf_err = fetch_remote_media_ssrf_safe(
        "https://127.0.0.1/secret.png",
        false,
        Duration::from_secs(2),
        &EnvSnapshot::default(),
    )
    .await
    .unwrap_err();
    assert_eq!(ssrf_err.code, "MEDIA_URL_BLOCKED");

    h2_task.abort();
    scotty_task.abort();
}

#[test]
fn g10_g12_g16_g18_client_setup_launch_daemon_env_and_chat_attachments() {
    let tmp = TempDir::new("cli-w3");
    let home = tmp.path().join("home");
    fs::create_dir_all(home.join(".codex")).unwrap();
    fs::write(
        home.join(".codex/config.toml"),
        "model = \"gpt-5\"\n[user_custom]\nkeep = true\n",
    )
    .unwrap();
    fs::create_dir_all(home.join(".claude")).unwrap();
    fs::write(
        home.join(".claude/settings.json"),
        r#"{"theme":"light","env":{"CUSTOM_FLAG":"1"}}"#,
    )
    .unwrap();

    // G-10: install Codex, Claude, Cursor, Relay cleanly while preserving existing user config
    let install_req = ExtraSetupRequest {
        action: ClientSyncAction::Install,
        codex: true,
        claude: true,
        cursor: true,
        relay: true,
        pi: false,
        opencode: false,
        use_env_ref: true,
        origin: "http://127.0.0.1:47821".into(),
        api_key: None,
        home_dir: home.clone(),
    };
    let res1 = apply_extra_client_setup(&install_req).unwrap();
    assert_eq!(res1["action"], json!("install"));
    // Idempotent second install does not duplicate markers
    apply_extra_client_setup(&install_req).unwrap();
    let codex_toml = fs::read_to_string(home.join(".codex/config.toml")).unwrap();
    assert!(codex_toml.contains("[user_custom]"));
    assert_eq!(codex_toml.matches("# BEGIN GEMINI-MCP").count(), 1);
    let claude_settings: Value =
        serde_json::from_str(&fs::read_to_string(home.join(".claude/settings.json")).unwrap())
            .unwrap();
    assert_eq!(claude_settings["theme"], json!("light"));
    assert_eq!(claude_settings["env"]["CUSTOM_FLAG"], json!("1"));
    assert_eq!(
        claude_settings["env"]["ANTHROPIC_BASE_URL"],
        json!("http://127.0.0.1:47821")
    );
    assert!(home.join(".cursor/mcp.json").is_file());
    assert!(home.join(".claude/agents/gemini-relay.md").is_file());

    // G-10: `--remove` cleanly removes ONLY Gemini-mcp entries while keeping user settings intact
    let remove_req = ExtraSetupRequest {
        action: ClientSyncAction::Remove,
        ..install_req
    };
    apply_extra_client_setup(&remove_req).unwrap();
    let codex_after = fs::read_to_string(home.join(".codex/config.toml")).unwrap();
    assert!(codex_after.contains("[user_custom]"));
    assert!(!codex_after.contains("# BEGIN GEMINI-MCP"));
    let claude_after: Value =
        serde_json::from_str(&fs::read_to_string(home.join(".claude/settings.json")).unwrap())
            .unwrap();
    assert_eq!(claude_after["env"]["CUSTOM_FLAG"], json!("1"));
    assert!(claude_after["env"].get("ANTHROPIC_BASE_URL").is_none());
    assert!(!home.join(".claude/agents/gemini-relay.md").exists());

    // G-12: zero-mutation launch env builder
    let claude_env = build_launch_env(
        LaunchClient::Claude,
        "http://127.0.0.1:47821/",
        Some("gsk_demo"),
        Some("gemini-carbon"),
    );
    assert!(claude_env.contains(&("ANTHROPIC_BASE_URL".into(), "http://127.0.0.1:47821".into())));
    assert!(claude_env.contains(&("ANTHROPIC_AUTH_TOKEN".into(), "gsk_demo".into())));
    assert!(claude_env.contains(&("ANTHROPIC_MODEL".into(), "gemini-carbon".into())));
    let codex_env = build_launch_env(
        LaunchClient::Codex,
        "http://127.0.0.1:47821",
        Some("gsk_demo"),
        None,
    );
    assert!(codex_env.contains(&("OPENAI_BASE_URL".into(), "http://127.0.0.1:47821/v1".into())));

    // G-16: start options, 0600 gateway.pid & 0600 gateway.env
    let sopts = parse_start_options(&[
        "--daemon".into(),
        "--auto-port".into(),
        "--idle-timeout".into(),
        "300".into(),
    ])
    .unwrap();
    assert!(sopts.daemon && sopts.auto_port && sopts.idle_timeout_secs == Some(300));
    let data_dir = tmp.path().join("data");
    write_pid_record(
        &data_dir,
        &DaemonPidRecord {
            pid: 99999,
            host: "127.0.0.1".into(),
            port: 47821,
            url: "http://127.0.0.1:47821".into(),
            log_file: data_dir.join("gateway.log").display().to_string(),
        },
    )
    .unwrap();
    assert_eq!(read_pid_record(&data_dir).unwrap().unwrap().pid, 99999);
    let env_p = write_gateway_env_file(&data_dir, "http://127.0.0.1:47821", 47821).unwrap();
    assert!(env_p.is_file());
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = fs::metadata(&env_p).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
    }
    remove_pid_record(&data_dir);
    assert!(read_pid_record(&data_dir).unwrap().is_none());

    // G-18: chat CLI attachment builder (text + PNG + PDF)
    let txt_p = tmp.path().join("snippet.txt");
    let png_p = tmp.path().join("shot.png");
    let pdf_p = tmp.path().join("doc.pdf");
    let mut valid_png = b"\x89PNG\r\n\x1a\n".to_vec();
    for (kind, data) in [
        (b"IHDR", &[0u8, 0, 0, 1, 0, 0, 0, 1, 8, 2, 0, 0, 0][..]),
        (
            b"IDAT",
            &[0x78, 0x9c, 0x63, 0x00, 0x01, 0x00, 0x00, 0x05, 0x00, 0x01][..],
        ),
        (b"IEND", &[][..]),
    ] {
        valid_png.extend_from_slice(&u32::try_from(data.len()).unwrap().to_be_bytes());
        let s = valid_png.len();
        valid_png.extend_from_slice(kind);
        valid_png.extend_from_slice(data);
        let crc = gemini_gateway::openai::media_validate::crc32(&valid_png[s..]);
        valid_png.extend_from_slice(&crc.to_be_bytes());
    }
    fs::write(&txt_p, "fn main() {}").unwrap();
    fs::write(&png_p, &valid_png).unwrap();
    fs::write(&pdf_p, b"%PDF-1.4\n1 0 obj\n<<>>\nendobj\n%%EOF\n").unwrap();
    let payload = build_chat_cli_payload(
        "Review these",
        Some("Be concise"),
        "gemini-neon-low",
        Some(1),
        &[
            txt_p.display().to_string(),
            png_p.display().to_string(),
            pdf_p.display().to_string(),
        ],
    )
    .unwrap();
    assert_eq!(payload["messages"][0]["role"], json!("system"));
    let user_parts = payload["messages"][1]["content"].as_array().unwrap();
    assert_eq!(user_parts.len(), 4);
    assert_eq!(user_parts[2]["type"], json!("image_url"));
    assert_eq!(user_parts[3]["type"], json!("file"));
}

#[tokio::test]
async fn daemon_start_is_idempotent_preserves_log_and_fails_fast_on_early_exit() {
    use std::process::{Command, ExitStatus, Stdio};
    use std::time::Instant;

    // Capture CLI stdout/stderr to files rather than anonymous pipes because Rust's
    // `Command::spawn` on Windows passes `bInheritHandles = TRUE`, so a detached
    // grandchild daemon inherits pipe write ends and would block `Command::output()`.
    fn run_cli_capture(cmd: &mut Command, dir: &Path, tag: &str) -> (ExitStatus, Vec<u8>, Vec<u8>) {
        let out_path = dir.join(format!("{tag}.stdout"));
        let err_path = dir.join(format!("{tag}.stderr"));
        let out_file = fs::File::create(&out_path).unwrap();
        let err_file = fs::File::create(&err_path).unwrap();
        let status = cmd
            .stdin(Stdio::null())
            .stdout(Stdio::from(out_file))
            .stderr(Stdio::from(err_file))
            .status()
            .unwrap();
        let stdout = fs::read(&out_path).unwrap_or_default();
        let stderr = fs::read(&err_path).unwrap_or_default();
        (status, stdout, stderr)
    }

    struct StopGuard<'a> {
        bin: &'a str,
        dir: PathBuf,
    }
    impl Drop for StopGuard<'_> {
        fn drop(&mut self) {
            let _ = Command::new(self.bin)
                .arg("stop")
                .env("GATEWAY_DATA_DIR", &self.dir)
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status();
        }
    }

    let bin = env!("CARGO_BIN_EXE_gemini-gateway");
    let tmp = TempDir::new("daemon-idempotent");
    let data_dir = tmp.path().join("data");
    fs::create_dir_all(tmp.path()).unwrap();

    let (init_status, _init_out, init_err) = run_cli_capture(
        Command::new(bin)
            .arg("init")
            .env("GATEWAY_DATA_DIR", &data_dir),
        tmp.path(),
        "init",
    );
    assert!(
        init_status.success(),
        "init failed: {}",
        String::from_utf8_lossy(&init_err)
    );

    let _guard = StopGuard {
        bin,
        dir: data_dir.clone(),
    };

    // 1. First `start --daemon --auto-port` starts cleanly.
    let (first_status, first_out, first_err) = run_cli_capture(
        Command::new(bin)
            .args(["start", "--daemon", "--auto-port"])
            .env("GATEWAY_DATA_DIR", &data_dir),
        tmp.path(),
        "first",
    );
    assert!(
        first_status.success(),
        "first start failed: stdout={} stderr={}",
        String::from_utf8_lossy(&first_out),
        String::from_utf8_lossy(&first_err)
    );
    let first_json: Value = serde_json::from_slice(&first_out).unwrap();
    assert_eq!(first_json["started"], json!(true));
    assert_eq!(first_json["alreadyRunning"], json!(false));
    let first_pid = first_json["pid"].as_u64().unwrap();
    // A different state directory can retain both PID files across a VM restart.
    let stale = tmp.path().join("stale");
    let record = read_pid_record(&data_dir).unwrap().unwrap();
    write_pid_record(&stale, &record).unwrap();
    fs::copy(data_dir.join("runtime.lock"), stale.join("runtime.lock")).unwrap();
    let stale_stop = Command::new(bin)
        .arg("stop")
        .env("GATEWAY_DATA_DIR", &stale)
        .output()
        .unwrap();
    let stopped: Value = serde_json::from_slice(&stale_stop.stdout).unwrap();
    assert_eq!(stopped["reason"], "STALE_PID_REMOVED");
    assert!(read_pid_record(&stale).unwrap().is_none());

    #[cfg(unix)]
    {
        let group = Command::new("ps")
            .args(["-o", "pgid=", "-p", &first_pid.to_string()])
            .output()
            .unwrap();
        assert!(group.status.success());
        assert_eq!(
            String::from_utf8(group.stdout).unwrap().trim(),
            first_pid.to_string(),
            "a launcher process-group hangup must not reach the daemon"
        );
    }
    let first_url = first_json["url"].as_str().unwrap().to_string();
    let log_path = data_dir.join("gateway.log");
    let log_before = fs::read_to_string(&log_path).unwrap();
    assert!(
        log_before.contains("gateway.started"),
        "expected startup log entry before second start: {log_before}"
    );

    // 2. Second `start --daemon` detects the already-running daemon quickly without truncating gateway.log.
    let started_second = Instant::now();
    let (second_status, second_out, second_err) = run_cli_capture(
        Command::new(bin)
            .args(["start", "--daemon", "--auto-port"])
            .env("GATEWAY_DATA_DIR", &data_dir),
        tmp.path(),
        "second",
    );
    assert!(
        second_status.success(),
        "second start failed: stdout={} stderr={}",
        String::from_utf8_lossy(&second_out),
        String::from_utf8_lossy(&second_err)
    );
    assert!(
        started_second.elapsed() < Duration::from_secs(2),
        "idempotent second start must not wait the full 4s poll window"
    );
    let second_json: Value = serde_json::from_slice(&second_out).unwrap();
    assert_eq!(second_json["started"], json!(false));
    assert_eq!(second_json["alreadyRunning"], json!(true));
    assert_eq!(second_json["pid"], json!(first_pid));
    assert_eq!(second_json["url"], json!(first_url));
    let log_after = fs::read_to_string(&log_path).unwrap();
    assert!(
        log_after.contains("gateway.started"),
        "second start must not truncate the running daemon's gateway.log"
    );

    // 3. Stop cleans up cleanly.
    let (stop_status, stop_out, stop_err) = run_cli_capture(
        Command::new(bin)
            .arg("stop")
            .env("GATEWAY_DATA_DIR", &data_dir),
        tmp.path(),
        "stop",
    );
    assert!(
        stop_status.success(),
        "stop failed: {}",
        String::from_utf8_lossy(&stop_err)
    );
    let stop_json: Value = serde_json::from_slice(&stop_out).unwrap();
    assert_eq!(stop_json["stopped"], json!(true));

    // 4. Early child exit (occupied port without --auto-port) fails fast with non-zero exit code.
    let blocker = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let blocked_port = blocker.local_addr().unwrap().port();
    let started_fail = Instant::now();
    let (fail_status, fail_out, fail_err) = run_cli_capture(
        Command::new(bin)
            .args(["start", "--daemon"])
            .env("GATEWAY_DATA_DIR", &data_dir)
            .env("PORT", blocked_port.to_string()),
        tmp.path(),
        "fail",
    );
    drop(blocker);
    assert!(
        !fail_status.success(),
        "occupied-port daemon start must exit non-zero, got stdout={}",
        String::from_utf8_lossy(&fail_out)
    );
    assert!(
        started_fail.elapsed() < Duration::from_secs(2),
        "early child exit must fail fast instead of sleeping 4s"
    );
    let err_json: Value = serde_json::from_slice(&fail_err).unwrap();
    assert_eq!(err_json["error"]["code"], json!("DAEMON_START_FAILED"));
}

#[test]
fn stale_daemon_pid_reused_by_another_process_does_not_block_start() {
    use std::process::Command;

    let tmp = TempDir::new("daemon-stale");
    let data_dir = tmp.path().join("data");
    let blocker = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = blocker.local_addr().unwrap().port();
    let stale = DaemonPidRecord {
        pid: std::process::id(),
        host: "127.0.0.1".into(),
        port,
        url: format!("http://127.0.0.1:{port}"),
        log_file: data_dir.join("gateway.log").display().to_string(),
    };
    write_pid_record(&data_dir, &stale).unwrap();
    let result = Command::new(env!("CARGO_BIN_EXE_gemini-gateway"))
        .args(["start", "--daemon"])
        .env("GEMINI_GATEWAY_API_KEY", "test-only-loopback")
        .env("GATEWAY_DATA_DIR", &data_dir)
        .env("PORT", port.to_string())
        .output()
        .unwrap();
    assert!(!result.status.success());
    let error: Value = serde_json::from_slice(&result.stderr).unwrap();
    assert_eq!(error["error"]["code"], "DAEMON_START_FAILED");
    assert!(read_pid_record(&data_dir).unwrap().is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_daemon_start_race_is_idempotent_and_preserves_log() {
    use std::process::{Command, ExitStatus, Stdio};

    // Capture launcher stdout/stderr in files (never pipes) so Windows grandchild
    // handle inheritance cannot keep pipe write ends open and hang `.output()`.
    fn run_cli_capture(cmd: &mut Command, dir: &Path, tag: &str) -> (ExitStatus, Vec<u8>, Vec<u8>) {
        let out_path = dir.join(format!("{tag}.stdout"));
        let err_path = dir.join(format!("{tag}.stderr"));
        let out_file = fs::File::create(&out_path).unwrap();
        let err_file = fs::File::create(&err_path).unwrap();
        let status = cmd
            .stdin(Stdio::null())
            .stdout(Stdio::from(out_file))
            .stderr(Stdio::from(err_file))
            .status()
            .unwrap();
        let stdout = fs::read(&out_path).unwrap_or_default();
        let stderr = fs::read(&err_path).unwrap_or_default();
        (status, stdout, stderr)
    }

    struct StopGuard<'a> {
        bin: &'a str,
        dir: PathBuf,
    }
    impl Drop for StopGuard<'_> {
        fn drop(&mut self) {
            let _ = Command::new(self.bin)
                .arg("stop")
                .env("GATEWAY_DATA_DIR", &self.dir)
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status();
        }
    }

    let tmp = TempDir::new("daemon-race");
    let data_dir = tmp.path().join("data");
    fs::create_dir_all(tmp.path()).unwrap();
    let bin = env!("CARGO_BIN_EXE_gemini-gateway");

    let (init_status, _init_out, init_err) = run_cli_capture(
        Command::new(bin)
            .arg("init")
            .env("GATEWAY_DATA_DIR", &data_dir),
        tmp.path(),
        "init",
    );
    assert!(
        init_status.success(),
        "init failed: {}",
        String::from_utf8_lossy(&init_err)
    );

    let _guard = StopGuard {
        bin,
        dir: data_dir.clone(),
    };

    let log_path = data_dir.join("gateway.log");
    fs::write(&log_path, "{\"event\":\"prior.entry\"}\n").unwrap();

    let d1 = data_dir.clone();
    let d2 = data_dir.clone();
    let t1 = tmp.path().to_path_buf();
    let t2 = tmp.path().to_path_buf();
    let h1 = tokio::task::spawn_blocking(move || {
        run_cli_capture(
            Command::new(bin)
                .args(["start", "--daemon", "--auto-port"])
                .env("GATEWAY_DATA_DIR", &d1),
            &t1,
            "race1",
        )
    });
    let h2 = tokio::task::spawn_blocking(move || {
        run_cli_capture(
            Command::new(bin)
                .args(["start", "--daemon", "--auto-port"])
                .env("GATEWAY_DATA_DIR", &d2),
            &t2,
            "race2",
        )
    });
    let (r1, r2) = tokio::join!(h1, h2);
    let (s1, out1, err1) = r1.unwrap();
    let (s2, out2, err2) = r2.unwrap();
    assert!(
        s1.success(),
        "race1 failed: stdout={} stderr={}",
        String::from_utf8_lossy(&out1),
        String::from_utf8_lossy(&err1)
    );
    assert!(
        s2.success(),
        "race2 failed: stdout={} stderr={}",
        String::from_utf8_lossy(&out2),
        String::from_utf8_lossy(&err2)
    );
    let j1: Value = serde_json::from_slice(&out1).unwrap();
    let j2: Value = serde_json::from_slice(&out2).unwrap();
    assert_eq!(
        j1["pid"], j2["pid"],
        "both racing starts must agree on the single winning daemon pid: {j1} vs {j2}"
    );
    let started_count = [j1["started"].as_bool(), j2["started"].as_bool()]
        .into_iter()
        .filter(|&v| v == Some(true))
        .count();
    let already_count = [
        j1["alreadyRunning"].as_bool(),
        j2["alreadyRunning"].as_bool(),
    ]
    .into_iter()
    .filter(|&v| v == Some(true))
    .count();
    assert_eq!(started_count, 1);
    assert_eq!(already_count, 1);

    let log_text = fs::read_to_string(&log_path).unwrap();
    assert!(
        log_text.contains("prior.entry"),
        "append-only daemon log must never be truncated on startup"
    );

    let (stop_status, _stop_out, stop_err) = run_cli_capture(
        Command::new(bin)
            .arg("stop")
            .env("GATEWAY_DATA_DIR", &data_dir),
        tmp.path(),
        "stop",
    );
    assert!(
        stop_status.success(),
        "stop failed: {}",
        String::from_utf8_lossy(&stop_err)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn losing_daemon_start_waits_for_a_slow_booting_winner() {
    use std::process::{Command, Stdio};
    use std::time::Instant;

    let tmp = TempDir::new("daemon-slow-winner");
    let data_dir = tmp.path().join("data");
    let bin = env!("CARGO_BIN_EXE_gemini-gateway");
    let init = Command::new(bin)
        .arg("init")
        .env("GATEWAY_DATA_DIR", &data_dir)
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert!(init.status.success(), "init failed: {init:?}");

    // This process plays the racing winner: it holds the runtime lock and serves /health,
    // but publishes gateway.pid only after the launcher's own child has lost the lock.
    let mut winner = StateStore::open(&data_dir, None, OpenMode::OpenExisting).unwrap();
    winner.lock().unwrap();
    let health = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = health.local_addr().unwrap().port();
    let app = axum::Router::new().route(
        "/health",
        axum::routing::get(|| async { axum::Json(json!({ "status": "ok" })) }),
    );
    tokio::spawn(async move { axum::serve(health, app).await });

    let launcher_dir = data_dir.clone();
    let launcher = tokio::task::spawn_blocking(move || {
        Command::new(bin)
            .args(["start", "--daemon", "--auto-port"])
            .env("GATEWAY_DATA_DIR", &launcher_dir)
            .stdin(Stdio::null())
            .output()
            .unwrap()
    });

    let log_path = data_dir.join("gateway.log");
    let deadline = Instant::now() + Duration::from_secs(15);
    while !fs::read_to_string(&log_path).is_ok_and(|log| log.contains("STATE_IN_USE")) {
        assert!(
            Instant::now() < deadline,
            "launcher child never lost the lock"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // Model a winner that boots slower than the launcher notices its own child exiting.
    tokio::time::sleep(Duration::from_secs(1)).await;
    let url = format!("http://127.0.0.1:{port}");
    write_pid_record(
        &data_dir,
        &DaemonPidRecord {
            pid: std::process::id(),
            host: "127.0.0.1".into(),
            port,
            url: url.clone(),
            log_file: log_path.display().to_string(),
        },
    )
    .unwrap();

    let output = launcher.await.unwrap();
    assert!(
        output.status.success(),
        "losing launcher must report the winner: stdout={} stderr={}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["alreadyRunning"], json!(true));
    assert_eq!(report["pid"], json!(std::process::id()));
    assert_eq!(report["url"], json!(url));
    winner.unlock();
}

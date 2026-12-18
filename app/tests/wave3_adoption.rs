#![cfg(test)]
//! Wave 3 adoption integration tests (`G-09`, `G-10`, `G-12`, `G-16`, `G-18`):
//! OAuth Scotty resumable multimodal upload + per-account SHA-256 cache + SSRF guard,
//! extended client setup (Codex/Claude/Cursor/Relay + `--remove`), zero-mutation `launch` env,
//! `0600` `gateway.env`/idle-timeout, and one-shot `chat` attachment builder. The daemon
//! lifecycle tests live in `daemon_regressions.rs`.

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
    fs::create_dir_all(home.join(".opencodereview")).unwrap();
    fs::write(
        home.join(".opencodereview/config.json"),
        r#"{"provider":"anthropic","effort":"high","custom_providers":{"mine":{"url":"http://x/v1","protocol":"openai","model":"m"},"gemini-mcp":{"timeout_sec":42}}}"#,
    )
    .unwrap();

    // G-10: install Codex, Claude, Cursor, Relay cleanly while preserving existing user config
    let install_req = ExtraSetupRequest {
        action: ClientSyncAction::Install,
        codex: true,
        claude: true,
        cursor: true,
        relay: true,
        ocr: true,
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
    let ocr_path = home.join(".opencodereview/config.json");
    let ocr: Value = serde_json::from_str(&fs::read_to_string(&ocr_path).unwrap()).unwrap();
    assert_eq!(ocr["provider"], json!("gemini-mcp"));
    assert_eq!(ocr["effort"], json!("high"));
    assert_eq!(ocr["custom_providers"]["mine"]["model"], json!("m"));
    let ocr_entry = &ocr["custom_providers"]["gemini-mcp"];
    assert_eq!(ocr_entry["url"], json!("http://127.0.0.1:47821/v1"));
    assert_eq!(ocr_entry["protocol"], json!("openai"));
    assert_eq!(ocr_entry["model"], json!("gemini-neon-high"));
    assert_eq!(ocr_entry["timeout_sec"], json!(42));
    assert_eq!(
        ocr_entry["api_key_cmd"],
        json!("printenv GEMINI_GATEWAY_API_KEY")
    );
    assert!(ocr_entry.get("api_key").is_none());
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = fs::metadata(&ocr_path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
    }
    let inline = apply_extra_client_setup(&ExtraSetupRequest {
        use_env_ref: false,
        api_key: Some("gsk_demo".into()),
        ..install_req.clone()
    });
    inline.unwrap();
    let ocr_inline: Value = serde_json::from_str(&fs::read_to_string(&ocr_path).unwrap()).unwrap();
    assert_eq!(
        ocr_inline["custom_providers"]["gemini-mcp"]["api_key"],
        json!("gsk_demo")
    );
    assert!(
        ocr_inline["custom_providers"]["gemini-mcp"]
            .get("api_key_cmd")
            .is_none()
    );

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
    let ocr_after: Value = serde_json::from_str(&fs::read_to_string(&ocr_path).unwrap()).unwrap();
    assert!(ocr_after.get("provider").is_none());
    assert!(ocr_after["custom_providers"].get("gemini-mcp").is_none());
    assert_eq!(ocr_after["custom_providers"]["mine"]["model"], json!("m"));
    assert_eq!(ocr_after["effort"], json!("high"));
    // A default the user switched away from gemini-mcp survives removal.
    fs::write(&ocr_path, r#"{"provider":"anthropic"}"#).unwrap();
    apply_extra_client_setup(&remove_req).unwrap();
    let ocr_kept: Value = serde_json::from_str(&fs::read_to_string(&ocr_path).unwrap()).unwrap();
    assert_eq!(ocr_kept["provider"], json!("anthropic"));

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

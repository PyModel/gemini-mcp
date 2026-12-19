#![cfg(test)]
//! Protocol, media, `OpenCode` setup, and Admin UI regressions for PR #31 `CodeRabbit` findings.

mod support;

use std::fs;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use bytes::Bytes;
use gemini_gateway::cli::CliOutcome;
use gemini_gateway::cli_chat::{build_chat_cli_payload_with_media, run_chat_cmd};
use gemini_gateway::gateway::environment::EnvSnapshot;
use gemini_gateway::gateway::http::GatewayApp;
use gemini_gateway::gateway::media_upload::extract_media_items_with_limits;
use gemini_gateway::gateway::pool::PoolPolicy;
use gemini_gateway::openai::contract::normalize_responses_request;
use gemini_gateway::openai::media_parts::{
    decode_inline_image_data_url, validate_responses_media_parts,
};
use gemini_gateway::openai::media_validate::{
    crc32, validate_and_trim_image_bytes, validate_image_bytes,
};
use gemini_gateway::openai::response::{
    TurnResult, build_responses_sse_body, format_responses_terminal_sse,
};
use gemini_gateway::openai::tool_protocol::{build_turn_messages, flatten_messages};
use gemini_gateway::setup_clients::{SetupOptions, apply_setup_clients};
use gemini_gateway::setup_clients_extra::{
    ClientSyncAction, ExtraSetupRequest, apply_extra_client_setup,
};
use gemini_gateway::wire::protobuf::length_delimited;
use gemini_gateway::wire::robin::decode_process_query_frame;
use http::{HeaderMap, HeaderValue, Request};
use serde_json::{Value, json};
use support::{TempDir, done_frame, make_gw, text_frame};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::oneshot;

enum Action {
    Complete(Vec<Vec<u8>>),
    DropAfter(Vec<Vec<u8>>),
}

async fn spawn_h2(script: Arc<dyn Fn() -> Action + Send + Sync>) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((sock, _)) = listener.accept().await {
            let script = Arc::clone(&script);
            tokio::spawn(async move {
                let Ok(mut conn) = h2::server::handshake(sock).await else {
                    return;
                };
                let (kill_tx, mut kill_rx) = oneshot::channel::<()>();
                let kill_tx = Arc::new(std::sync::Mutex::new(Some(kill_tx)));
                loop {
                    tokio::select! {
                        _ = &mut kill_rx => { drop(conn); return; }
                        accepted = conn.accept() => {
                            let Some(Ok((req, mut respond))) = accepted else { return; };
                            let script = Arc::clone(&script);
                            let kill_tx = Arc::clone(&kill_tx);
                            tokio::spawn(async move {
                                let mut body = req.into_body();
                                while let Some(Ok(chunk)) = body.data().await {
                                    let _ = body.flow_control().release_capacity(chunk.len());
                                }
                                let resp = http::Response::builder()
                                    .status(200)
                                    .header("content-type", "application/grpc")
                                    .body(())
                                    .unwrap();
                                let Ok(mut send) = respond.send_response(resp, false) else {
                                    return;
                                };
                                match script() {
                                    Action::Complete(frames) => {
                                        for f in frames {
                                            if send.send_data(Bytes::from(f), false).is_err() {
                                                return;
                                            }
                                        }
                                        let mut tr = HeaderMap::new();
                                        tr.insert("grpc-status", HeaderValue::from_static("0"));
                                        let _ = send.send_trailers(tr);
                                    }
                                    Action::DropAfter(frames) => {
                                        for f in frames {
                                            if send.send_data(Bytes::from(f), false).is_err() {
                                                break;
                                            }
                                        }
                                        tokio::time::sleep(Duration::from_millis(25)).await;
                                        if let Some(tx) = kill_tx.lock().unwrap().take() {
                                            let _ = tx.send(());
                                        }
                                    }
                                }
                            });
                        }
                    }
                }
            });
        }
    });
    addr
}

fn single_account(id: &str, token: &str) -> Vec<Value> {
    vec![json!({
        "id": id,
        "label": id,
        "enabled": true,
        "status": "ready",
        "refreshToken": format!("rt_{id}"),
        "accessToken": token,
        "priority": 1,
        "subscription": { "source": "official", "tier": "ultra_neon" }
    })]
}

async fn post_raw(
    gw: &GatewayApp,
    api_key: &str,
    path: &str,
    body: &Value,
) -> (u16, HeaderMap, String) {
    let req = Request::builder()
        .method("POST")
        .uri(path)
        .header("host", "127.0.0.1:47821")
        .header("authorization", format!("Bearer {api_key}"))
        .header("content-type", "application/json")
        .body(Body::from(serde_json::to_vec(body).unwrap()))
        .unwrap();
    let resp = gw.handle(req).await;
    let st = resp.status().as_u16();
    let hdrs = resp.headers().clone();
    let bytes = axum::body::to_bytes(resp.into_body(), 4 * 1024 * 1024)
        .await
        .unwrap();
    (st, hdrs, String::from_utf8_lossy(&bytes).into_owned())
}

fn minimal_png_1x1() -> Vec<u8> {
    fn chunk(out: &mut Vec<u8>, tag: [u8; 4], data: &[u8]) {
        out.extend_from_slice(&u32::try_from(data.len()).unwrap().to_be_bytes());
        let start = out.len();
        out.extend_from_slice(&tag);
        out.extend_from_slice(data);
        out.extend_from_slice(&crc32(&out[start..]).to_be_bytes());
    }
    let mut out = b"\x89PNG\r\n\x1a\n".to_vec();
    chunk(&mut out, *b"IHDR", &[0, 0, 0, 1, 0, 0, 0, 1, 8, 2, 0, 0, 0]);
    chunk(&mut out, *b"IDAT", &[0x78, 0x9c, 0x63, 0, 1, 0, 0, 5, 0, 1]);
    chunk(&mut out, *b"IEND", &[]);
    out
}

#[tokio::test]
async fn pr31_anthropic_vertex_and_cli_chat_preserve_incomplete_and_canonical_media() {
    let dir = TempDir::new("pr31-adapters");
    let partial_prose = "Anthropic and Vertex incomplete fragment. ".repeat(60);
    let pp = partial_prose.clone();
    let h2_addr = spawn_h2(Arc::new(move || {
        Action::DropAfter(vec![text_frame(&pp, Some(3), None)])
    }))
    .await;

    let (gw, api_key) = make_gw(
        dir.path(),
        h2_addr,
        PoolPolicy {
            allow_failover: false,
            ..PoolPolicy::default()
        },
        &json!({ "timeoutMs": 1_200 }),
        single_account("a1", "tok1"),
        EnvSnapshot::default(),
    );

    let (st, hdrs, raw) = post_raw(
        &gw,
        &api_key,
        "/v1/messages",
        &json!({"model": "gemini-neon", "max_tokens": 256, "messages": [{"role": "user", "content": "hi"}]}),
    )
    .await;
    assert_eq!(st, 200, "anthropic unary: {raw}");
    assert_eq!(
        hdrs.get("x-gemini-incomplete")
            .and_then(|v| v.to_str().ok()),
        Some("true")
    );
    let v: Value = serde_json::from_str(&raw).unwrap();
    assert_eq!(v["stop_reason"], json!("max_tokens"));

    let (st, _, sse_body) = post_raw(
        &gw,
        &api_key,
        "/v1/messages",
        &json!({"model": "gemini-neon", "max_tokens": 256, "stream": true, "messages": [{"role": "user", "content": "hi"}]}),
    )
    .await;
    assert_eq!(st, 200);
    assert!(
        sse_body.contains("\"stop_reason\":\"max_tokens\""),
        "{sse_body}"
    );

    let (st, hdrs, raw) = post_raw(
        &gw,
        &api_key,
        "/v1beta/models/gemini-neon:generateContent",
        &json!({"contents": [{"role": "user", "parts": [{"text": "hi"}]}]}),
    )
    .await;
    assert_eq!(st, 200, "vertex unary: {raw}");
    assert_eq!(
        hdrs.get("x-gemini-incomplete")
            .and_then(|v| v.to_str().ok()),
        Some("true")
    );
    let v: Value = serde_json::from_str(&raw).unwrap();
    assert_eq!(v["candidates"][0]["finishReason"], json!("OTHER"));

    let (st, _, sse_body) = post_raw(
        &gw,
        &api_key,
        "/v1beta/models/gemini-neon:streamGenerateContent?alt=sse",
        &json!({"contents": [{"role": "user", "parts": [{"text": "hi"}]}]}),
    )
    .await;
    assert_eq!(st, 200);
    assert!(
        sse_body.contains("\"finishReason\":\"OTHER\""),
        "{sse_body}"
    );

    let mock_gw = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mock_addr = mock_gw.local_addr().unwrap();
    tokio::spawn(async move {
        if let Ok((mut s, _)) = mock_gw.accept().await {
            let mut b = [0u8; 4096];
            let _ = s.read(&mut b).await;
            let body = r#"{"status":"incomplete","incomplete_details":{"reason":"upstream_stream_closed_early"},"choices":[{"message":{"content":"partial fragment"}}]}"#;
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = s.write_all(resp.as_bytes()).await;
        }
    });
    let outcome = run_chat_cmd(
        &[
            "--url".into(),
            format!("http://{mock_addr}"),
            "--key".into(),
            "k_test".into(),
            "hello".into(),
        ],
        &EnvSnapshot::default(),
        dir.path(),
    )
    .await
    .unwrap();
    assert_eq!(outcome, CliOutcome::ExitFailed);

    let clean_png = minimal_png_1x1();
    let mut dirty_png = clean_png.clone();
    dirty_png.extend_from_slice(&vec![0xdeu8; 256]);
    let dirty_url = format!("data:image/png;base64,{}", STANDARD.encode(&dirty_png));
    let clean_url = format!("data:image/png;base64,{}", STANDARD.encode(&clean_png));
    let payload = build_chat_cli_payload_with_media(
        "describe",
        None,
        "gemini-neon",
        None,
        &[],
        &[dirty_url],
        &[],
    )
    .unwrap();
    assert_eq!(
        payload["messages"][0]["content"][1]["image_url"]["url"],
        json!(clean_url)
    );
}

#[test]
fn pr31_responses_custom_tool_media_alignment_sse_images_and_thoughts() {
    let custom_req = json!({
        "model": "gemini-neon",
        "input": [
            {"type": "custom_tool_call", "call_id": "c1", "name": "shell", "input": "ls -la"},
            {"type": "custom_tool_call_output", "call_id": "c1", "output": "file.txt"},
            {"type": "input_text", "text": "summarize"}
        ]
    });
    let norm = normalize_responses_request(&custom_req).unwrap();
    assert_eq!(norm.model.id, "gemini-neon");
    let msgs = build_turn_messages(&custom_req);
    let flat = flatten_messages(&msgs, None).unwrap();
    assert!(flat.user_text.contains("ls -la"));

    let bad_input_text = json!([{"type": "input_text"}]);
    assert_eq!(
        validate_responses_media_parts(bad_input_text.as_array().unwrap())
            .unwrap_err()
            .code,
        "INVALID_JSON"
    );

    let data_url = format!(
        "data:image/png;base64,{}",
        STANDARD.encode(minimal_png_1x1())
    );
    let aligned_req = json!({
        "model": "gemini-neon",
        "input": [
            {"type": "reasoning", "content": [{"type": "input_image", "image_url": data_url}]},
            {"role": "user", "content": [{"type": "input_image", "image_url": data_url}, {"type": "input_text", "text": "check"}]}
        ]
    });
    assert_eq!(
        validate_responses_media_parts(aligned_req["input"].as_array().unwrap())
            .unwrap()
            .total_count,
        1
    );
    assert_eq!(
        extract_media_items_with_limits(&aligned_req, false, 10)
            .unwrap()
            .len(),
        1
    );

    let turn = TurnResult {
        id: "resp_1".into(),
        created: 1,
        model: "gemini-neon".into(),
        content: "hello".into(),
        calls: Vec::new(),
        annotations: Vec::new(),
        incomplete: false,
        incomplete_details: None,
        output_error: None,
        usage: None,
        thinking_level: 1,
        requested_reasoning_effort: None,
        reasoning_content: None,
        matched_stop_sequence: None,
        native_search: None,
        native_youtube: None,
        parallel_tool_calls: true,
        message_item_id: None,
        reasoning_item_id: None,
    };
    let sse = build_responses_sse_body(&turn);
    assert!(
        sse.contains("\"type\":\"response.output_item.added\"") && sse.contains("\"content\":[]"),
        "{sse}"
    );
    let mut seq = 0u64;
    let term = format_responses_terminal_sse(&turn, "msg_1", false, "", &mut seq).join("");
    assert!(term.contains("\"content\":[]"), "{term}");

    let mut dirty = minimal_png_1x1();
    dirty.extend_from_slice(&vec![0xaa; 64 * 1024]);
    assert!(validate_image_bytes(&dirty, "image/png").is_err());
    assert_eq!(
        validate_and_trim_image_bytes(&dirty, "image/png")
            .unwrap()
            .2,
        minimal_png_1x1().len()
    );
    let decoded = decode_inline_image_data_url(&format!(
        "data:image/png;base64,{}",
        STANDARD.encode(&dirty)
    ))
    .unwrap();
    assert_eq!(decoded.bytes.len(), minimal_png_1x1().len());
    assert!(decoded.bytes.capacity() < 4096);

    let empty_scan_jpeg: Vec<u8> = vec![
        0xff, 0xd8, 0xff, 0xc0, 0x00, 0x0b, 0x08, 0x00, 0x01, 0x00, 0x01, 0x01, 0x01, 0x11, 0x00,
        0xff, 0xda, 0x00, 0x08, 0x01, 0x01, 0x00, 0x00, 0x3f, 0x00, 0xff, 0xd9,
    ];
    assert!(validate_and_trim_image_bytes(&empty_scan_jpeg, "image/jpeg").is_err());

    let sixty_five = "x".repeat(65);
    let inner65 = length_delimited(1, sixty_five.as_bytes()).unwrap();
    let f12_nested = length_delimited(1, &inner65).unwrap();
    let f12_direct = length_delimited(1, b"\nThought step").unwrap();
    let mut m = length_delimited(1, b"rc_t").unwrap();
    m.extend_from_slice(&length_delimited(12, &f12_nested).unwrap());
    m.extend_from_slice(&length_delimited(12, &f12_direct).unwrap());
    let c = length_delimited(1, &m).unwrap();
    let outer = length_delimited(1003, &length_delimited(1, &c).unwrap()).unwrap();
    let decoded_frame = decode_process_query_frame(&outer).unwrap().unwrap();
    assert_eq!(
        decoded_frame.thoughts,
        vec![sixty_five, "\nThought step".into()]
    );
}

#[tokio::test]
async fn pr31_history_generic_reply_opencode_migration_and_admin_ui() {
    let dir = TempDir::new("pr31-hist-outage");
    let outage = "I seem to be encountering an error. Can I try something else for you?";
    let h2_addr = spawn_h2(Arc::new(move || {
        Action::Complete(vec![text_frame(outage, Some(3), None), done_frame()])
    }))
    .await;
    let (gw, api_key) = make_gw(
        dir.path(),
        h2_addr,
        PoolPolicy {
            allow_failover: false,
            ..PoolPolicy::default()
        },
        &json!({}),
        single_account("a1", "tok1"),
        EnvSnapshot::default(),
    );
    let (st, _, raw) = post_raw(
        &gw,
        &api_key,
        "/v1/chat/completions",
        &json!({
            "model": "gemini-neon",
            "messages": [
                {"role": "user", "content": "hi"},
                {"role": "assistant", "content": outage},
                {"role": "user", "content": "what is 2+2?"}
            ]
        }),
    )
    .await;
    assert_eq!(st, 502, "assistant history must not exempt outage: {raw}");
    let v: Value = serde_json::from_str(&raw).unwrap();
    assert_eq!(v["error"]["code"], json!("UPSTREAM_GENERIC_FAILURE"));

    let (st, _, raw) = post_raw(
        &gw,
        &api_key,
        "/v1/chat/completions",
        &json!({
            "model": "gemini-neon",
            "messages": [{"role": "user", "content": format!("Echo literally: {outage}")}]
        }),
    )
    .await;
    assert_eq!(st, 200, "current user quotation should be exempted: {raw}");

    let home = TempDir::new("pr31-oc");
    let data = home.path().join("state");
    let oc_dir = home.path().join(".config/opencode");
    fs::create_dir_all(&oc_dir).unwrap();
    let oc_path = oc_dir.join("opencode.json");
    fs::write(
        &oc_path,
        serde_json::to_string_pretty(&json!({
            "providers": {
                "gemini-mcp": { "options": { "customOpt": 7 }, "models": { "custom-model": { "name": "Keep Me" } } },
                "other-prov": { "apiKey": "keep" }
            },
            "mcp": {
                "servers": {
                    "gemini-mcp": { "url": "http://old:1/mcp" },
                    "other-srv": { "url": "http://other/mcp" }
                }
            }
        }))
        .unwrap(),
    )
    .unwrap();
    apply_setup_clients(&SetupOptions {
        configure_pi: false,
        configure_opencode: true,
        use_env_ref: false,
        origin: "http://127.0.0.1:47821".into(),
        api_key: Some("gsk_new_key_1234567890".into()),
        home_dir: home.path().to_path_buf(),
        data_dir: data.clone(),
        admin_pw: None,
    })
    .unwrap();
    let migrated: Value = serde_json::from_str(&fs::read_to_string(&oc_path).unwrap()).unwrap();
    assert!(migrated["providers"].get("gemini-mcp").is_none());
    assert_eq!(migrated["providers"]["other-prov"]["apiKey"], json!("keep"));
    assert!(migrated["mcp"]["servers"].get("gemini-mcp").is_none());
    assert_eq!(
        migrated["mcp"]["servers"]["other-srv"]["url"],
        json!("http://other/mcp")
    );
    assert_eq!(
        migrated["provider"]["gemini-mcp"]["options"]["baseURL"],
        json!("http://127.0.0.1:47821/v1")
    );
    assert_eq!(
        migrated["provider"]["gemini-mcp"]["options"]["apiKey"],
        json!("gsk_new_key_1234567890")
    );
    assert_eq!(
        migrated["provider"]["gemini-mcp"]["options"]["customOpt"],
        json!(7)
    );
    assert_eq!(
        migrated["provider"]["gemini-mcp"]["models"]["custom-model"]["name"],
        json!("Keep Me")
    );
    assert_eq!(
        migrated["mcp"]["gemini-mcp"]["url"],
        json!("http://127.0.0.1:47821/mcp")
    );

    apply_setup_clients(&SetupOptions {
        configure_pi: false,
        configure_opencode: true,
        use_env_ref: false,
        origin: "http://127.0.0.1:49999".into(),
        api_key: Some("gsk_rotated_9876543210".into()),
        home_dir: home.path().to_path_buf(),
        data_dir: data,
        admin_pw: None,
    })
    .unwrap();
    let updated: Value = serde_json::from_str(&fs::read_to_string(&oc_path).unwrap()).unwrap();
    assert_eq!(
        updated["provider"]["gemini-mcp"]["options"]["baseURL"],
        json!("http://127.0.0.1:49999/v1")
    );
    assert_eq!(
        updated["provider"]["gemini-mcp"]["options"]["apiKey"],
        json!("gsk_rotated_9876543210")
    );
    assert_eq!(
        updated["mcp"]["gemini-mcp"]["url"],
        json!("http://127.0.0.1:49999/mcp")
    );

    apply_extra_client_setup(&ExtraSetupRequest {
        action: ClientSyncAction::Remove,
        codex: false,
        claude: false,
        cursor: false,
        relay: false,
        ocr: false,
        pi: false,
        opencode: true,
        use_env_ref: false,
        origin: "http://127.0.0.1:49999".into(),
        api_key: None,
        home_dir: home.path().to_path_buf(),
    })
    .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = fs::metadata(&oc_path).unwrap().permissions().mode() & 0o777;
        assert_eq!(
            mode, 0o600,
            "remove_opencode must preserve 0600 permissions"
        );
    }

    let js_req = Request::builder()
        .method("GET")
        .uri("/admin/app.js")
        .header("host", "127.0.0.1:47821")
        .body(Body::empty())
        .unwrap();
    let js = String::from_utf8_lossy(
        &axum::body::to_bytes(gw.handle(js_req).await.into_body(), 2 * 1024 * 1024)
            .await
            .unwrap(),
    )
    .into_owned();
    assert!(js.contains("GATEWAY_GENERATE_TIMEOUTS override takes precedence"));

    let css_req = Request::builder()
        .method("GET")
        .uri("/admin/styles.css")
        .header("host", "127.0.0.1:47821")
        .body(Body::empty())
        .unwrap();
    let css = String::from_utf8_lossy(
        &axum::body::to_bytes(gw.handle(css_req).await.into_body(), 2 * 1024 * 1024)
            .await
            .unwrap(),
    )
    .into_owned();
    assert!(css.contains("dialog { padding: 0; }"));
    assert!(css.contains(
        "dialog .dialog-header, dialog .dialog-body, dialog .dialog-actions { padding-left: max(20px, env(safe-area-inset-left));"
    ));
}

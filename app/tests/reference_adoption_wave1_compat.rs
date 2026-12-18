#![cfg(test)]
//! Wave 1 regression suite (Part 2): per-turn tool/thought caps, `ToolChoice::None`, soft-error
//! phrases + prompt-echo exemption, usage bytes, `256_000` context window, OpenAI/Codex compat,
//! trailing PNG/JPEG/WebP byte trimming, 6 disclosure headers, Responses SSE completeness, and
//! OpenCode/Pi `setup-clients` + `--remove`.

mod support;

use std::collections::BTreeMap;
use std::fs;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use axum::body::Body;
use bytes::Bytes;
use gemini_gateway::gateway::environment::EnvSnapshot;
use gemini_gateway::gateway::generic_replies::{GenericReplies, GenericReplyClass};
use gemini_gateway::gateway::http::GatewayApp;
use gemini_gateway::gateway::pool::PoolPolicy;
use gemini_gateway::gateway::streaming::ThoughtAccumulator;
use gemini_gateway::openai::contract::{
    ToolChoice, normalize_chat_request, normalize_responses_request,
};
use gemini_gateway::openai::media_validate::decode_inline_image_data_url;
use gemini_gateway::openai::models::MODEL_SPECS;
use gemini_gateway::openai::tool_nonce::{
    build_tool_instruction_with_nonce, extract_nonce_tool_calls,
};
use gemini_gateway::openai::tool_protocol::{
    build_turn_messages, extract_tool_calls, flatten_messages,
};
use gemini_gateway::setup_clients::{SetupOptions, apply_setup_clients};
use gemini_gateway::setup_clients_extra::{
    ClientSyncAction, ExtraSetupRequest, apply_extra_client_setup,
};
use http::{HeaderMap, HeaderValue, Request};
use serde_json::{Value, json};
use support::{TempDir, done_frame, make_gw, text_frame};
use tokio::net::TcpListener;

type FrameHandler = Arc<dyn Fn(usize, &[u8]) -> Vec<Vec<u8>> + Send + Sync>;

async fn spawn_scripted_h2(handler: FrameHandler) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    tokio::spawn(async move {
        loop {
            let Ok((sock, _)) = listener.accept().await else {
                break;
            };
            let h = Arc::clone(&handler);
            let c = Arc::clone(&calls);
            tokio::spawn(async move {
                let Ok(mut conn) = h2::server::handshake(sock).await else {
                    return;
                };
                while let Some(Ok((req, mut respond))) = conn.accept().await {
                    let h = Arc::clone(&h);
                    let idx = c.fetch_add(1, Ordering::SeqCst);
                    tokio::spawn(async move {
                        let mut body = req.into_body();
                        let mut req_bytes = Vec::new();
                        while let Some(Ok(chunk)) = body.data().await {
                            let _ = body.flow_control().release_capacity(chunk.len());
                            req_bytes.extend_from_slice(&chunk);
                        }
                        let frames = h(idx, &req_bytes);
                        let resp = http::Response::builder()
                            .status(200)
                            .header("content-type", "application/grpc")
                            .body(())
                            .unwrap();
                        let Ok(mut send) = respond.send_response(resp, false) else {
                            return;
                        };
                        for frame in frames {
                            if send.send_data(Bytes::from(frame), false).is_err() {
                                return;
                            }
                        }
                        let mut trailers = HeaderMap::new();
                        trailers.insert("grpc-status", HeaderValue::from_static("0"));
                        let _ = send.send_trailers(trailers);
                    });
                }
            });
        }
    });
    addr
}

fn account_json(id: &str, token: &str) -> Value {
    json!({
        "id": id,
        "label": id,
        "enabled": true,
        "status": "ready",
        "refreshToken": format!("rt_{id}"),
        "accessToken": token,
        "priority": 1,
        "subscription": { "source": "official", "tier": "ultra_neon" }
    })
}

async fn post_json(
    gw: &GatewayApp,
    api_key: &str,
    uri: &str,
    body: &Value,
) -> (u16, HeaderMap, Value) {
    let req = Request::builder()
        .method("POST")
        .uri(uri)
        .header("Host", "127.0.0.1:47821")
        .header("Authorization", format!("Bearer {api_key}"))
        .header("Content-Type", "application/json")
        .body(Body::from(body.to_string()))
        .unwrap();
    let resp = gw
        .handle_with_remote(req, Some(IpAddr::V4(Ipv4Addr::LOCALHOST)))
        .await;
    let status = resp.status().as_u16();
    let headers = resp.headers().clone();
    let bytes = axum::body::to_bytes(resp.into_body(), 4 * 1024 * 1024)
        .await
        .unwrap();
    let parsed = serde_json::from_slice::<Value>(&bytes).unwrap_or(Value::Null);
    (status, headers, parsed)
}

async fn post_sse(
    gw: &GatewayApp,
    api_key: &str,
    uri: &str,
    body: &Value,
) -> (u16, HeaderMap, String) {
    let req = Request::builder()
        .method("POST")
        .uri(uri)
        .header("Host", "127.0.0.1:47821")
        .header("Authorization", format!("Bearer {api_key}"))
        .header("Content-Type", "application/json")
        .body(Body::from(body.to_string()))
        .unwrap();
    let resp = gw
        .handle_with_remote(req, Some(IpAddr::V4(Ipv4Addr::LOCALHOST)))
        .await;
    let status = resp.status().as_u16();
    let headers = resp.headers().clone();
    let bytes = axum::body::to_bytes(resp.into_body(), 4 * 1024 * 1024)
        .await
        .unwrap();
    (status, headers, String::from_utf8(bytes.to_vec()).unwrap())
}

fn minimal_png_1x1() -> Vec<u8> {
    let mut out = b"\x89PNG\r\n\x1a\n".to_vec();
    let ihdr = [0u8, 0, 0, 1, 0, 0, 0, 1, 8, 2, 0, 0, 0];
    let mut chunk = |ctype: &[u8; 4], data: &[u8]| {
        out.extend_from_slice(&u32::try_from(data.len()).unwrap().to_be_bytes());
        let start = out.len();
        out.extend_from_slice(ctype);
        out.extend_from_slice(data);
        let crc = gemini_gateway::openai::media_validate::crc32(&out[start..]);
        out.extend_from_slice(&crc.to_be_bytes());
    };
    chunk(b"IHDR", &ihdr);
    chunk(
        b"IDAT",
        &[0x78, 0x9c, 0x63, 0x00, 0x00, 0x00, 0x02, 0x00, 0x01],
    );
    chunk(b"IEND", &[]);
    out
}

fn minimal_jpeg_1x1() -> Vec<u8> {
    let mut out = vec![0xff, 0xd8];
    out.extend_from_slice(&[0xff, 0xc0, 0x00, 0x0b, 8, 0, 1, 0, 1, 1, 1, 0x11, 0]);
    out.extend_from_slice(&[0xff, 0xda, 0x00, 0x08, 1, 1, 0, 0, 63, 0]);
    out.extend_from_slice(&[0x12, 0xff, 0x00, 0x34]);
    out.extend_from_slice(&[0xff, 0xd9]);
    out
}

fn minimal_webp_vp8l_1x1() -> Vec<u8> {
    let vp8l_payload = [0x2fu8, 0x00, 0x00, 0x00, 0x00, 0x00];
    let mut out = Vec::new();
    out.extend_from_slice(b"RIFF");
    let riff_size = u32::try_from(4 + 8 + vp8l_payload.len()).unwrap();
    out.extend_from_slice(&riff_size.to_le_bytes());
    out.extend_from_slice(b"WEBP");
    out.extend_from_slice(b"VP8L");
    out.extend_from_slice(&u32::try_from(vp8l_payload.len()).unwrap().to_le_bytes());
    out.extend_from_slice(&vp8l_payload);
    out
}

fn b64_std(bytes: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::new();
    for chunk in bytes.chunks(3) {
        let b0 = u32::from(chunk[0]);
        let b1 = u32::from(*chunk.get(1).unwrap_or(&0));
        let b2 = u32::from(*chunk.get(2).unwrap_or(&0));
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((n >> 18) & 63) as usize] as char);
        out.push(TABLE[((n >> 12) & 63) as usize] as char);
        out.push(if chunk.len() > 1 {
            TABLE[((n >> 6) & 63) as usize] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            TABLE[(n & 63) as usize] as char
        } else {
            '='
        });
    }
    out
}

#[test]
fn wave1_turn_caps_tool_choice_none_soft_errors_and_context_window() {
    let mut schemas = BTreeMap::new();
    schemas.insert(
        "ping".into(),
        json!({"type": "object", "properties": {}, "additionalProperties": false}),
    );
    let mut legacy_raw = String::new();
    let mut nonce_raw = String::new();
    for _ in 0..33 {
        legacy_raw.push_str("```tool_call\n{\"name\":\"ping\",\"arguments\":{}}\n```\n");
        nonce_raw.push_str(
            "<gmc_call_abcd1234>{\"name\":\"ping\",\"arguments\":{}}</gmc_call_abcd1234>\n",
        );
    }
    assert_eq!(
        extract_tool_calls(&legacy_raw, &schemas, &ToolChoice::Auto, true)
            .unwrap_err()
            .code,
        "TOOL_SIZE_LIMIT"
    );
    assert_eq!(
        extract_nonce_tool_calls(&nonce_raw, "abcd1234", &schemas, &ToolChoice::Auto, true)
            .unwrap_err()
            .code,
        "TOOL_SIZE_LIMIT"
    );

    let mut acc = ThoughtAccumulator::new();
    let big = "a".repeat(600 * 1024);
    let _ = acc.push(std::slice::from_ref(&big));
    let _ = acc.push(&[format!("{big}{}", "b".repeat(600 * 1024))]);
    assert!(acc.as_str().len() <= 1024 * 1024);

    let tools = vec![
        json!({"type": "function", "function": {"name": "ping", "parameters": {"type": "object"}}}),
    ];
    let instr = build_tool_instruction_with_nonce(&tools, &ToolChoice::None, true, None);
    assert_ne!(instr, "");
    assert!(instr.to_ascii_lowercase().contains("none"));

    let replies = GenericReplies::default();
    assert_eq!(
        replies.classify(
            "I'm having a hard time fulfilling your request. Can I help you with something else instead?"
        ),
        Some(GenericReplyClass::Failure)
    );
    assert_eq!(
        replies.classify("I encountered an error doing what you asked. Could you try again?"),
        Some(GenericReplyClass::Failure)
    );

    for id in ["gemini-neon", "gemini-carbon", "gemini-hydrogen"] {
        let spec = MODEL_SPECS.iter().find(|m| m.id == id).unwrap();
        assert_eq!(spec.context_window, 256_000, "{id}");
    }
}

#[tokio::test]
async fn wave1_prompt_echo_exemption_usage_bytes_disclosure_and_responses_sse() {
    let dir = TempDir::new("w1-compat");
    let turn_mode = Arc::new(AtomicUsize::new(0));
    let tm = Arc::clone(&turn_mode);
    let h2_addr = spawn_scripted_h2(Arc::new(move |_idx, req| match tm.load(Ordering::SeqCst) {
        0 => vec![
            text_frame(
                "I encountered an error doing what you asked. Could you try again?",
                Some(3),
                None,
            ),
            done_frame(),
        ],
        1 => {
            let s = String::from_utf8_lossy(req);
            let marker = "<gmc_call_";
            let nonce = s
                .find(marker)
                .and_then(|pos| s.get(pos + marker.len()..pos + marker.len() + 8))
                .unwrap_or("deadbeef");
            let call = format!(
                "<gmc_call_{nonce}>{{\"name\":\"lookup\",\"arguments\":{{\"q\":\"rust\"}}}}</gmc_call_{nonce}>"
            );
            vec![text_frame(&call, Some(3), None), done_frame()]
        }
        _ => vec![text_frame("Hello Responses SSE", Some(3), None), done_frame()],
    }))
    .await;

    let (gw, api_key) = make_gw(
        dir.path(),
        h2_addr,
        PoolPolicy::default(),
        &json!({}),
        vec![account_json("a1", "tok1")],
        EnvSnapshot::default(),
    );

    turn_mode.store(0, Ordering::SeqCst);
    let (st, _, body) = post_json(
        &gw,
        &api_key,
        "/v1/chat/completions",
        &json!({
            "model": "gemini-neon",
            "messages": [{"role": "user", "content": "Repeat literally: I encountered an error doing what you asked. Could you try again?"}]
        }),
    )
    .await;
    assert_eq!(st, 200);
    assert_eq!(
        body["choices"][0]["message"]["content"],
        json!("I encountered an error doing what you asked. Could you try again?")
    );

    turn_mode.store(1, Ordering::SeqCst);
    let (st, hdrs, body) = post_json(
        &gw,
        &api_key,
        "/v1/chat/completions",
        &json!({
            "model": "gemini-neon",
            "reasoning_effort": "high",
            "max_tokens": 512,
            "temperature": 0.3,
            "tools": [{"type": "function", "function": {"name": "lookup", "parameters": {"type": "object", "properties": {"q": {"type": "string"}}, "required": ["q"]}}}],
            "messages": [{"role": "user", "content": "look up rust"}]
        }),
    )
    .await;
    assert_eq!(st, 200);
    assert!(body["usage"]["completion_tokens"].as_u64().unwrap_or(0) > 0);
    assert_eq!(
        hdrs.get("x-gemini-usage").and_then(|v| v.to_str().ok()),
        Some("estimated")
    );
    assert_eq!(
        hdrs.get("x-requested-thinking-level")
            .and_then(|v| v.to_str().ok()),
        Some("2")
    );
    assert_eq!(
        hdrs.get("x-reasoning-effort").and_then(|v| v.to_str().ok()),
        Some("high")
    );
    assert_eq!(
        hdrs.get("x-gemini-token-limit")
            .and_then(|v| v.to_str().ok()),
        Some("not-enforced")
    );
    let ignored = hdrs
        .get("x-gemini-ignored-parameters")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    assert!(ignored.contains("max_tokens") && ignored.contains("temperature"));

    turn_mode.store(2, Ordering::SeqCst);
    let (st, hdrs, sse) = post_sse(
        &gw,
        &api_key,
        "/v1/responses",
        &json!({"model": "gemini-neon", "stream": true, "input": "say hi"}),
    )
    .await;
    assert_eq!(st, 200);
    assert_eq!(
        hdrs.get("x-gemini-usage").and_then(|v| v.to_str().ok()),
        Some("estimated")
    );
    assert!(sse.contains("event: response.created\n"));
    assert!(sse.contains("event: response.in_progress\n"));
    assert!(sse.contains("event: response.content_part.added\n"));
    assert!(sse.contains("event: response.content_part.done\n"));
    let mut last_seq: Option<u64> = None;
    for line in sse.lines() {
        if let Some(json_str) = line.strip_prefix("data: ")
            && let Ok(v) = serde_json::from_str::<Value>(json_str)
            && let Some(seq) = v.get("sequence_number").and_then(Value::as_u64)
        {
            if let Some(prev) = last_seq {
                assert!(seq > prev, "non-monotonic sequence_number: {prev} -> {seq}");
            }
            last_seq = Some(seq);
        }
    }

    turn_mode.store(1, Ordering::SeqCst);
    let (st, _, sse_tool) = post_sse(
        &gw,
        &api_key,
        "/v1/responses",
        &json!({
            "model": "gemini-neon",
            "stream": true,
            "tools": [{"type": "function", "name": "lookup", "parameters": {"type": "object", "properties": {"q": {"type": "string"}}, "required": ["q"]}}],
            "input": "look up rust"
        }),
    )
    .await;
    assert_eq!(st, 200);
    let found_name = sse_tool.lines().any(|l| {
        l.strip_prefix("data: ")
            .and_then(|s| serde_json::from_str::<Value>(s).ok())
            .is_some_and(|v| {
                v["type"] == json!("response.function_call_arguments.done")
                    && v["name"] == json!("lookup")
            })
    });
    assert!(
        found_name,
        "missing name in function_call_arguments.done: {sse_tool}"
    );
}

#[test]
fn wave1_openai_codex_compat_trailing_image_bytes_and_setup_clients() {
    let err = normalize_chat_request(&json!({
        "model": "gemini-neon",
        "store": true,
        "messages": [{"role": "user", "content": "hi"}]
    }))
    .unwrap_err();
    assert_eq!(err.code, "UNSUPPORTED_STORE");
    normalize_chat_request(&json!({
        "model": "gemini-neon",
        "store": false,
        "messages": [{"role": "user", "content": "hi"}]
    }))
    .unwrap();

    for bad in [
        json!({"model": "gemini-neon", "store": "yes", "messages": [{"role": "user", "content": "hi"}]}),
        json!({"model": "gemini-neon", "stream_options": {"bad_key": true}, "messages": [{"role": "user", "content": "hi"}]}),
        json!({"model": "gemini-neon", "reasoning": {"summary": "invalid"}, "messages": [{"role": "user", "content": "hi"}]}),
        json!({"model": "gemini-neon", "modalities": ["audio"], "messages": [{"role": "user", "content": "hi"}]}),
        json!({"model": "gemini-neon", "service_tier": "ultra", "messages": [{"role": "user", "content": "hi"}]}),
        json!({"model": "gemini-neon", "verbosity": "loud", "messages": [{"role": "user", "content": "hi"}]}),
    ] {
        assert_eq!(
            normalize_chat_request(&bad).unwrap_err().status,
            400,
            "{bad}"
        );
    }
    assert_eq!(
        normalize_responses_request(&json!({
            "model": "gemini-neon",
            "truncation": "bogus",
            "input": "hi"
        }))
        .unwrap_err()
        .status,
        400
    );

    let png_url = format!("data:image/png;base64,{}", b64_std(&minimal_png_1x1()));
    let codex_body = json!({
        "model": "gemini-neon",
        "input": [
            {"type": "input_text", "text": "start"},
            {"type": "reasoning", "id": "rs_1", "summary": [{"type": "summary_text", "text": "thinking"}]},
            {"type": "function_call", "call_id": "c1", "name": "a", "arguments": "{}"},
            {"type": "custom_tool_call", "call_id": "c2", "name": "b", "input": "{\"x\":1}"},
            {"type": "function_call_output", "call_id": "c1", "output": [{"type": "input_image", "image_url": png_url, "detail": "high"}]},
            {"type": "custom_tool_call_output", "call_id": "c2", "output": "done"},
            {"role": "assistant", "phase": "commentary", "content": "ok"}
        ]
    });
    normalize_responses_request(&codex_body).unwrap();
    let msgs = build_turn_messages(&codex_body);
    assert!(
        !msgs
            .iter()
            .any(|m| m["content"] == json!("") && m.get("tool_calls").is_none())
    );
    let assistant_tc = msgs
        .iter()
        .find(|m| m["role"] == json!("assistant") && m.get("tool_calls").is_some())
        .unwrap();
    assert_eq!(assistant_tc["tool_calls"].as_array().unwrap().len(), 2);
    let tool_indices: Vec<usize> = msgs
        .iter()
        .enumerate()
        .filter(|(_, m)| m["role"] == json!("tool"))
        .map(|(i, _)| i)
        .collect();
    assert_eq!(tool_indices.len(), 2);
    assert_eq!(tool_indices[1], tool_indices[0] + 1);
    let flat = flatten_messages(&msgs, None).unwrap();
    assert!(flat.user_text.contains("start"));

    let png = minimal_png_1x1();
    let mut png_trail = png.clone();
    png_trail.extend_from_slice(b"VENDOR_TRAILER_XYZ");
    let dec_png =
        decode_inline_image_data_url(&format!("data:image/png;base64,{}", b64_std(&png_trail)))
            .unwrap();
    assert_eq!(dec_png.bytes, png);

    let jpg = minimal_jpeg_1x1();
    let mut jpg_trail = jpg.clone();
    jpg_trail.extend_from_slice(b"SAMSUNG_MOTION_PHOTO");
    let dec_jpg =
        decode_inline_image_data_url(&format!("data:image/jpeg;base64,{}", b64_std(&jpg_trail)))
            .unwrap();
    assert_eq!(dec_jpg.bytes, jpg);

    let webp = minimal_webp_vp8l_1x1();
    let mut webp_trail = webp.clone();
    webp_trail.extend_from_slice(b"EXTRA_BYTES");
    let dec_webp =
        decode_inline_image_data_url(&format!("data:image/webp;base64,{}", b64_std(&webp_trail)))
            .unwrap();
    assert_eq!(dec_webp.bytes, webp);

    let dir = TempDir::new("w1-setup");
    let home = dir.path().join("home");
    let data = dir.path().join("state");
    fs::create_dir_all(home.join(".config/opencode")).unwrap();
    fs::write(
        home.join(".config/opencode/opencode.json"),
        r#"{"providers":{"gemini-mcp":{"legacy":true}},"mcp":{"servers":{"gemini-mcp":{"legacy":true}}}}"#,
    )
    .unwrap();
    apply_setup_clients(&SetupOptions {
        configure_pi: true,
        configure_opencode: true,
        use_env_ref: false,
        origin: "http://127.0.0.1:47821".into(),
        api_key: Some("gsk_test_wave1_0123456789".into()),
        home_dir: home.clone(),
        data_dir: data,
        admin_pw: None,
    })
    .unwrap();

    let oc: Value = serde_json::from_str(
        &fs::read_to_string(home.join(".config/opencode/opencode.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(
        oc["provider"]["gemini-mcp"]["npm"],
        json!("@ai-sdk/openai-compatible")
    );
    assert_eq!(
        oc["provider"]["gemini-mcp"]["options"]["baseURL"],
        json!("http://127.0.0.1:47821/v1")
    );
    assert_eq!(
        oc["provider"]["gemini-mcp"]["models"]["gemini-neon"]["limit"]["context"],
        json!(256_000)
    );
    assert_eq!(
        oc["mcp"]["gemini-mcp"]["url"],
        json!("http://127.0.0.1:47821/mcp")
    );

    let pi: Value =
        serde_json::from_str(&fs::read_to_string(home.join(".pi/agent/models.json")).unwrap())
            .unwrap();
    let pi_neon = pi["providers"]["gemini-mcp"]["models"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["id"] == json!("gemini-neon"))
        .unwrap();
    assert_eq!(pi_neon["input"], json!(["text", "image"]));
    assert_eq!(pi_neon["contextWindow"], json!(256_000));

    let removed = apply_extra_client_setup(&ExtraSetupRequest {
        action: ClientSyncAction::Remove,
        codex: false,
        claude: false,
        cursor: false,
        relay: false,
        pi: false,
        opencode: true,
        ocr: false,
        use_env_ref: false,
        origin: "http://127.0.0.1:47821".into(),
        api_key: None,
        home_dir: home.clone(),
    })
    .unwrap();
    assert_ne!(
        removed["removedFromFiles"].as_array().unwrap().as_slice(),
        &[] as &[Value]
    );
    let oc_after: Value = serde_json::from_str(
        &fs::read_to_string(home.join(".config/opencode/opencode.json")).unwrap(),
    )
    .unwrap();
    assert!(oc_after["provider"].get("gemini-mcp").is_none());
    assert!(oc_after["mcp"].get("gemini-mcp").is_none());
    assert!(oc_after["providers"].get("gemini-mcp").is_none());
    assert!(oc_after["mcp"]["servers"].get("gemini-mcp").is_none());
}

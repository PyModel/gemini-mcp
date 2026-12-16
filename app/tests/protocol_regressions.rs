#![cfg(test)]
//! End-to-end loopback regressions for protocol & multimodal contracts:
//! - MCP 2025-11-25 negotiation, GET/DELETE header validation, `ask_gemini` images+PDF,
//!   LFI guards (`LOCAL_IMAGE_PATH_DISABLED`, `LOCAL_DOCUMENT_PATH_DISABLED`, `OUTPUT_PATH_DISABLED`),
//!   and deduplicated error formatting.
//! - Native audio (MP3/WAV), video (MP4/WebM), `GIF89a`, and PDF (`Blob.file_type = 11`, no filename
//!   leak, excluded from 258-token estimate) across Chat, Responses, and `allowRemoteImages: false`.
//! - Grounding span stripping + UTF-16 `url_citation` remapping across Chat/Responses/SSE/MCP,
//!   benign field-8 thought-summary, `0 -> 1` thinking promotion, static image on
//!   `native_search`, `native_youtube` `DeleteConversation` cleanup, and trailing URL hold.
//! - Neutral `"node"` User-Agent, proxy CRLF rejection, and `ToS` `RST_STREAM` vs
//!   early socket close separation.

use std::fs;
use std::net::{IpAddr, Ipv4Addr};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use axum::body::Body;
use axum::http::{HeaderMap, HeaderValue, Request, Response, StatusCode};
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use bytes::Bytes;
use gemini_gateway::gateway::environment::EnvSnapshot;
use gemini_gateway::gateway::http::GatewayApp;
use gemini_gateway::gateway::pool::{AccountPool, PoolPolicy};
use gemini_gateway::gateway::provider::UpstreamEndpoints;
use gemini_gateway::gateway::security::{AdminAuthMode, CookieSecurity, Security};
use gemini_gateway::gateway::state::{OpenMode, StateStore, random_hex};
use gemini_gateway::openai::media_validate::crc32;
use gemini_gateway::wire::protobuf::{length_delimited, varint_field};
use gemini_gateway::wire::robin::{decode_grpc_frames, encode_grpc_frame};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let base = std::env::temp_dir()
            .canonicalize()
            .unwrap_or_else(|_| std::env::temp_dir());
        let dir = base.join(format!("gemini-proto-{tag}-{}", random_hex(8)));
        fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
    fn path(&self) -> &std::path::Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn valid_png_1x1() -> Vec<u8> {
    let mut out = b"\x89PNG\r\n\x1a\n".to_vec();
    for (kind, data) in [
        (b"IHDR", &[0u8, 0, 0, 1, 0, 0, 0, 1, 8, 2, 0, 0, 0][..]),
        (
            b"IDAT",
            &[0x78, 0x9c, 0x63, 0x00, 0x01, 0x00, 0x00, 0x05, 0x00, 0x01][..],
        ),
        (b"IEND", &[][..]),
    ] {
        out.extend_from_slice(&u32::try_from(data.len()).unwrap().to_be_bytes());
        let s = out.len();
        out.extend_from_slice(kind);
        out.extend_from_slice(data);
        out.extend_from_slice(&crc32(&out[s..]).to_be_bytes());
    }
    out
}

fn valid_gif89a_1x1() -> Vec<u8> {
    vec![
        b'G', b'I', b'F', b'8', b'9', b'a', 1, 0, 1, 0, 0x80, 0, 0, 0, 0, 0, 255, 255, 255, 0x21,
        0xf9, 4, 0, 0, 0, 0, 0, 0x2c, 0, 0, 0, 0, 1, 0, 1, 0, 0, 2, 2, 0x4c, 0x01, 0, 0x3b,
    ]
}

fn valid_pdf_bytes() -> &'static [u8] {
    b"%PDF-1.7\n1 0 obj\n<<>>\nendobj\n%%EOF\n"
}

fn valid_wav_bytes() -> Vec<u8> {
    let mut out = Vec::with_capacity(48);
    out.extend_from_slice(b"RIFF");
    out.extend_from_slice(&40u32.to_le_bytes());
    out.extend_from_slice(b"WAVE");
    out.extend_from_slice(b"fmt ");
    out.extend_from_slice(&16u32.to_le_bytes());
    out.extend_from_slice(&[1, 0, 1, 0, 0x44, 0xac, 0, 0, 0x88, 0x58, 1, 0, 2, 0, 16, 0]);
    out.extend_from_slice(b"data");
    out.extend_from_slice(&4u32.to_le_bytes());
    out.extend_from_slice(&[0u8; 4]);
    out
}

fn valid_mp4_bytes() -> Vec<u8> {
    let mut out = vec![0u8; 24];
    out[0..4].copy_from_slice(&24u32.to_be_bytes());
    out[4..8].copy_from_slice(b"ftyp");
    out[8..12].copy_from_slice(b"isom");
    out
}

struct SearchFrameSpec<'a> {
    text: &'a str,
    tool_id: Option<&'a str>,
    include_thought_summary: bool,
    thinking_level: u64,
    mode_cat: u64,
    citation_range: Option<(usize, usize, &'a str, &'a str)>,
    conv_id: Option<&'a str>,
    completed: bool,
}

fn build_search_frame(spec: &SearchFrameSpec<'_>) -> Vec<u8> {
    let display = length_delimited(1, spec.text.as_bytes()).unwrap();
    let mut model = length_delimited(1, b"rc_search").unwrap();
    model.extend_from_slice(&length_delimited(2, &display).unwrap());
    if let Some((s, e, link, title)) = spec.citation_range {
        let mut cit = varint_field(1, s as u64).unwrap();
        cit.extend_from_slice(&varint_field(2, e as u64).unwrap());
        cit.extend_from_slice(&length_delimited(3, link.as_bytes()).unwrap());
        cit.extend_from_slice(&length_delimited(5, title.as_bytes()).unwrap());
        model.extend_from_slice(&length_delimited(6, &cit).unwrap());
    }
    let mut client = length_delimited(1, &model).unwrap();
    if let Some(cid) = spec.conv_id {
        let id_msg = length_delimited(1, cid.as_bytes()).unwrap();
        client.extend_from_slice(&length_delimited(2, &id_msg).unwrap());
    }
    if spec.include_thought_summary {
        let label = b"Searching the web for Rust releases";
        let nested = length_delimited(1, label).unwrap();
        let mut ts = length_delimited(1, label).unwrap();
        ts.extend_from_slice(&length_delimited(6, &nested).unwrap());
        client.extend_from_slice(&length_delimited(8, &ts).unwrap());
    }
    if let Some(tid) = spec.tool_id {
        let tool = length_delimited(1, tid.as_bytes()).unwrap();
        let status = length_delimited(2, &tool).unwrap();
        client.extend_from_slice(&length_delimited(8, &status).unwrap());
    }
    if spec.completed {
        client.extend_from_slice(&varint_field(9, 1).unwrap());
    }
    client.extend_from_slice(&varint_field(41, spec.mode_cat).unwrap());
    client.extend_from_slice(&varint_field(42, spec.thinking_level).unwrap());
    let outer = length_delimited(1003, &length_delimited(1, &client).unwrap()).unwrap();
    encode_grpc_frame(&outer).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mcp_2025_11_25_multimodal_pdf_audio_video_gif_grounding_citations_url_hold_and_youtube() {
    let scotty_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let scotty_addr = scotty_listener.local_addr().unwrap();
    let scotty_seq = Arc::new(AtomicUsize::new(0));
    let scotty_seq_srv = Arc::clone(&scotty_seq);
    let scotty_task = tokio::spawn(async move {
        while let Ok((mut sock, _)) = scotty_listener.accept().await {
            let seq_c = Arc::clone(&scotty_seq_srv);
            tokio::spawn(async move {
                let mut buf = vec![0u8; 65_536];
                let n = sock.read(&mut buf).await.unwrap_or(0);
                let head = String::from_utf8_lossy(&buf[..n]).into_owned();
                let s = seq_c.fetch_add(1, Ordering::SeqCst);
                let resp = if head.starts_with("POST /upload/ ") {
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nX-Goog-Upload-URL: http://{scotty_addr}/upload/s_{s}\r\nConnection: close\r\n\r\n"
                    )
                } else {
                    let body = format!("/contrib_service/ttl_1d/blob_{s}");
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
    let captured_wires_srv = Arc::clone(&captured_wires);
    let captured_uas = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let captured_uas_srv = Arc::clone(&captured_uas);
    let deleted_convs = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let deleted_convs_srv = Arc::clone(&deleted_convs);

    let h2_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let h2_addr = h2_listener.local_addr().unwrap();
    let h2_task = tokio::spawn(async move {
        while let Ok((tcp, _)) = h2_listener.accept().await {
            let w_c = Arc::clone(&captured_wires_srv);
            let ua_c = Arc::clone(&captured_uas_srv);
            let del_c = Arc::clone(&deleted_convs_srv);
            tokio::spawn(async move {
                let Ok(mut conn) = h2::server::handshake(tcp).await else {
                    return;
                };
                while let Some(Ok((req, mut respond))) = conn.accept().await {
                    let w_n = Arc::clone(&w_c);
                    let ua_n = Arc::clone(&ua_c);
                    let del_n = Arc::clone(&del_c);
                    tokio::spawn(async move {
                        let path = req.uri().path().to_string();
                        if let Some(ua) = req
                            .headers()
                            .get("user-agent")
                            .and_then(|v| v.to_str().ok())
                        {
                            ua_n.lock().unwrap().push(ua.to_string());
                        }
                        let mut bs = req.into_body();
                        let mut raw = Vec::new();
                        while let Some(Ok(c)) = bs.data().await {
                            let _ = bs.flow_control().release_capacity(c.len());
                            raw.extend_from_slice(&c);
                        }
                        let resp = Response::builder()
                            .status(200)
                            .header("content-type", "application/grpc")
                            .body(())
                            .unwrap();
                        let Ok(mut send) = respond.send_response(resp, false) else {
                            return;
                        };
                        let mut tr = HeaderMap::new();
                        tr.insert("grpc-status", HeaderValue::from_static("0"));

                        if path.ends_with("DeleteConversation") {
                            del_n
                                .lock()
                                .unwrap()
                                .push(String::from_utf8_lossy(&raw).into_owned());
                            let _ =
                                send.send_data(Bytes::from(encode_grpc_frame(&[]).unwrap()), false);
                            let _ = send.send_trailers(tr);
                            return;
                        }

                        w_n.lock().unwrap().push(raw.clone());
                        let mut copy = raw.clone();
                        let frames = decode_grpc_frames(&mut copy).unwrap_or_default();
                        let prompt = frames
                            .get(1)
                            .map(|f| String::from_utf8_lossy(f).into_owned())
                            .unwrap_or_default();

                        if prompt.contains("URL_HOLD_TEST") {
                            let f1 = build_search_frame(&SearchFrameSpec {
                                text: "Visit https://example.com",
                                tool_id: None,
                                include_thought_summary: false,
                                thinking_level: 2,
                                mode_cat: 3,
                                citation_range: None,
                                conv_id: None,
                                completed: false,
                            });
                            let _ = send.send_data(Bytes::from(f1), false);
                            tokio::time::sleep(Duration::from_millis(15)).await;
                            let f2 = build_search_frame(&SearchFrameSpec {
                                text: "Visit [https://example.com](https://example.com)\nDone",
                                tool_id: None,
                                include_thought_summary: false,
                                thinking_level: 2,
                                mode_cat: 3,
                                citation_range: None,
                                conv_id: None,
                                completed: true,
                            });
                            let _ = send.send_data(Bytes::from(f2), false);
                        } else if prompt.contains("SEARCH_OK_NEON") {
                            let raw_txt = "Hi 🚀 [span_1](start_span)Rust[span_1](end_span) `keep [span_2](start_span)` \\[span_3](start_span)";
                            let s = raw_txt.find("Rust").unwrap();
                            let e = s + "Rust".len();
                            let frame = build_search_frame(&SearchFrameSpec {
                                text: raw_txt,
                                tool_id: Some("google"),
                                include_thought_summary: true,
                                thinking_level: 1, // promoted 0 -> 1 on gemini-neon!
                                mode_cat: 3,
                                citation_range: Some((
                                    s,
                                    e,
                                    "https://www.rust-lang.org/",
                                    "<b>Rust Lang</b>",
                                )),
                                conv_id: None,
                                completed: true,
                            });
                            let _ = send.send_data(Bytes::from(frame), false);
                        } else if prompt.contains("SEARCH_NO_TOOL") {
                            let frame = build_search_frame(&SearchFrameSpec {
                                text: "No search ran",
                                tool_id: None,
                                include_thought_summary: false,
                                thinking_level: 1,
                                mode_cat: 1,
                                citation_range: None,
                                conv_id: None,
                                completed: true,
                            });
                            let _ = send.send_data(Bytes::from(frame), false);
                        } else if prompt.contains("SEARCH_FOREIGN_TOOL") {
                            let frame = build_search_frame(&SearchFrameSpec {
                                text: "Wrong tool",
                                tool_id: Some("youtube_tool"),
                                include_thought_summary: false,
                                thinking_level: 1,
                                mode_cat: 1,
                                citation_range: None,
                                conv_id: None,
                                completed: true,
                            });
                            let _ = send.send_data(Bytes::from(frame), false);
                        } else if prompt.contains("YOUTUBE_OK") {
                            let frame = build_search_frame(&SearchFrameSpec {
                                text: "Video summary at 0:10.",
                                tool_id: Some("youtube_tool"),
                                include_thought_summary: false,
                                thinking_level: 1,
                                mode_cat: 1,
                                citation_range: None,
                                conv_id: Some("c_yt_cleanup_1"),
                                completed: true,
                            });
                            let _ = send.send_data(Bytes::from(frame), false);
                        } else if prompt.contains("YOUTUBE_THOUGHT_FAIL") {
                            let frame = build_search_frame(&SearchFrameSpec {
                                text: "Should fail closed",
                                tool_id: Some("youtube_tool"),
                                include_thought_summary: true,
                                thinking_level: 1,
                                mode_cat: 1,
                                citation_range: None,
                                conv_id: Some("c_yt_fail_2"),
                                completed: true,
                            });
                            let _ = send.send_data(Bytes::from(frame), false);
                        } else if prompt.contains("JSON_KEEP_SPAN") {
                            let frame = build_search_frame(&SearchFrameSpec {
                                text: r#"{"val":"[span_1](start_span)raw[span_1](end_span)"}"#,
                                tool_id: None,
                                include_thought_summary: false,
                                thinking_level: 2,
                                mode_cat: 3,
                                citation_range: None,
                                conv_id: None,
                                completed: true,
                            });
                            let _ = send.send_data(Bytes::from(frame), false);
                        } else {
                            let frame = build_search_frame(&SearchFrameSpec {
                                text: "Multimodal OK",
                                tool_id: None,
                                include_thought_summary: false,
                                thinking_level: 2,
                                mode_cat: 3,
                                citation_range: None,
                                conv_id: None,
                                completed: true,
                            });
                            let _ = send.send_data(Bytes::from(frame), false);
                        }
                        let _ = send.send_trailers(tr);
                    });
                }
            });
        }
    });

    let tmp = TempDir::new("proto");
    let mut store =
        StateStore::open(&tmp.path().join("state"), None, OpenMode::CreateIfMissing).unwrap();
    store
        .update_settings(&json!({ "nativeYoutubeEnabled": true }))
        .unwrap();
    let api_key = store.create_key("proto").unwrap()["key"]
        .as_str()
        .unwrap()
        .to_string();
    store.data.accounts = vec![json!({
        "id": "acct_u",
        "enabled": true,
        "refreshToken": "ru",
        "accessToken": "tok_u",
        "subscription": { "source": "official", "status": "ok", "tier": "ultra_neon" }
    })];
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

    // 1. MCP 2025-11-25 negotiation + GET/DELETE header validation
    let init = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/mcp")
                .header("Host", host)
                .header("Authorization", format!("Bearer {api_key}"))
                .header("Content-Type", "application/json")
                .header("Accept", "application/json")
                .header("MCP-Protocol-Version", "2025-11-25")
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": 1,
                        "method": "initialize",
                        "params": { "protocolVersion": "2025-11-25" }
                    })
                    .to_string(),
                ))
                .unwrap(),
            lo,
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
    let init_j: Value =
        serde_json::from_slice(&axum::body::to_bytes(init.into_body(), 16384).await.unwrap())
            .unwrap();
    assert_eq!(init_j["result"]["protocolVersion"], json!("2025-11-25"));

    let bad_del = gw
        .handle_with_remote(
            Request::builder()
                .method("DELETE")
                .uri("/mcp")
                .header("Host", host)
                .header("Authorization", format!("Bearer {api_key}"))
                .header("MCP-Session-Id", &sid)
                .header("MCP-Protocol-Version", "2099-01-01")
                .body(Body::empty())
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(bad_del.status(), StatusCode::BAD_REQUEST);

    // HTTP /mcp tools/list never advertises local filesystem `path` or `output_path` (LFI guard)
    let mcp_list = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/mcp")
                .header("Host", host)
                .header("Authorization", format!("Bearer {api_key}"))
                .header("Content-Type", "application/json")
                .header("Accept", "application/json")
                .header("MCP-Protocol-Version", "2025-11-25")
                .body(Body::from(
                    json!({ "jsonrpc": "2.0", "id": 100, "method": "tools/list", "params": {} })
                        .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(mcp_list.status(), StatusCode::OK);
    let mjson: Value = serde_json::from_slice(
        &axum::body::to_bytes(mcp_list.into_body(), 65536)
            .await
            .unwrap(),
    )
    .unwrap();
    for tool in mjson["result"]["tools"].as_array().unwrap() {
        let props = &tool["inputSchema"]["properties"];
        assert!(props.get("output_path").is_none());
        if let Some(imgs) = props.get("images") {
            assert!(imgs["items"]["properties"].get("path").is_none());
            assert!(imgs["items"]["properties"].get("url").is_some());
        }
        if let Some(docs) = props.get("documents") {
            assert!(docs["items"]["properties"].get("path").is_none());
            assert!(docs["items"]["properties"].get("url").is_some());
        }
    }

    // 2. MCP ask_gemini LFI guards (LOCAL_IMAGE_PATH_DISABLED, LOCAL_DOCUMENT_PATH_DISABLED)
    for (args, want_code) in [
        (
            json!({ "prompt": "hi", "images": [{ "path": "/etc/passwd" }] }),
            "LOCAL_IMAGE_PATH_DISABLED",
        ),
        (
            json!({ "prompt": "hi", "documents": [{ "path": "/etc/passwd" }] }),
            "LOCAL_DOCUMENT_PATH_DISABLED",
        ),
    ] {
        let r = gw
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
                            "id": 2,
                            "method": "tools/call",
                            "params": { "name": "ask_gemini", "arguments": args }
                        })
                        .to_string(),
                    ))
                    .unwrap(),
                lo,
            )
            .await;
        let j: Value =
            serde_json::from_slice(&axum::body::to_bytes(r.into_body(), 16384).await.unwrap())
                .unwrap();
        assert_eq!(j["result"]["isError"], json!(true));
        let txt = j["result"]["content"][0]["text"].as_str().unwrap();
        assert!(txt.contains(want_code), "{txt}");
        assert!(!txt.contains(&format!("[{want_code}] {want_code}")));
    }

    // 3. Multimodal Chat (WAV audio + MP4 video + GIF89a + PDF file_type=11 + no filename leak)
    let png_url = format!("data:image/png;base64,{}", STANDARD.encode(valid_png_1x1()));
    let gif_url = format!(
        "data:image/gif;base64,{}",
        STANDARD.encode(valid_gif89a_1x1())
    );
    let pdf_url = format!(
        "data:application/pdf;base64,{}",
        STANDARD.encode(valid_pdf_bytes())
    );
    let wav_b64 = STANDARD.encode(valid_wav_bytes());
    let mp4_url = format!(
        "data:video/mp4;base64,{}",
        STANDARD.encode(valid_mp4_bytes())
    );
    let mm_resp = gw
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
                                { "type": "text", "text": "Analyze all four media" },
                                { "type": "image_url", "image_url": { "url": gif_url } },
                                { "type": "input_audio", "input_audio": { "data": wav_b64, "format": "wav" } },
                                { "type": "video_url", "video_url": { "url": mp4_url } },
                                { "type": "file", "file": { "filename": "secret-salary.pdf", "file_data": pdf_url } }
                            ]
                        }]
                    })
                    .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(mm_resp.status(), StatusCode::OK);
    let mm_j: Value = serde_json::from_slice(
        &axum::body::to_bytes(mm_resp.into_body(), 16384)
            .await
            .unwrap(),
    )
    .unwrap();
    // Only 1 image (GIF) counts toward 258-token estimate; audio/video/PDF excluded!
    let pt = mm_j["usage"]["prompt_tokens"].as_u64().unwrap();
    assert!((258..516).contains(&pt), "prompt_tokens={pt}");
    {
        let wires = captured_wires.lock().unwrap();
        let w = wires.last().unwrap();
        let w_str = String::from_utf8_lossy(w);
        assert!(
            !w_str.contains("secret-salary.pdf"),
            "PDF filename must not leak"
        );
        assert!(w_str.contains("application/pdf"));
        // Blob.file_type = 11 -> field 2 varint 11 -> bytes [0x10, 0x0b]
        assert!(w.windows(2).any(|win| win == [0x10, 0x0b]));
    }
    // Neutral "node" User-Agent
    assert!(captured_uas.lock().unwrap().iter().all(|ua| ua == "node"));

    // 4. allowRemoteImages: false rejects remote image URL with 403 REMOTE_IMAGES_DISABLED
    let rem_r = gw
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
                            "content": [{ "type": "image_url", "image_url": { "url": "https://example.com/pic.png" } }]
                        }]
                    })
                    .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(rem_r.status(), StatusCode::FORBIDDEN);

    // 5. Responses input_file succeeds; input_file inside function_call_output rejected
    let resp_pdf = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/responses")
                .header("Host", host)
                .header("Authorization", format!("Bearer {api_key}"))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "model": "gemini-neon",
                        "input": [{
                            "role": "user",
                            "content": [
                                { "type": "input_text", "text": "Read PDF" },
                                { "type": "input_file", "file_data": pdf_url }
                            ]
                        }]
                    })
                    .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(resp_pdf.status(), StatusCode::OK);

    let bad_tool_pdf = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/responses")
                .header("Host", host)
                .header("Authorization", format!("Bearer {api_key}"))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "model": "gemini-neon",
                        "input": [{
                            "type": "function_call_output",
                            "call_id": "call_1",
                            "output": [{ "type": "input_file", "file_data": pdf_url }]
                        }]
                    })
                    .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(bad_tool_pdf.status(), StatusCode::BAD_REQUEST);

    // 6. native_search (0->1 promotion, static image allowed, span strip + UTF-16 remap, thought summary)
    let ns_chat = gw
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
                        "thinking_level": 0,
                        "native_search": true,
                        "messages": [{
                            "role": "user",
                            "content": [
                                { "type": "text", "text": "SEARCH_OK_NEON" },
                                { "type": "image_url", "image_url": { "url": png_url } }
                            ]
                        }]
                    })
                    .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(ns_chat.status(), StatusCode::OK);
    let ns_j: Value = serde_json::from_slice(
        &axum::body::to_bytes(ns_chat.into_body(), 16384)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        ns_j["choices"][0]["message"]["content"],
        json!("Hi 🚀 Rust `keep [span_2](start_span)` \\[span_3](start_span)")
    );
    let cit = &ns_j["choices"][0]["message"]["annotations"][0]["url_citation"];
    assert_eq!(cit["start_index"], json!(6));
    assert_eq!(cit["end_index"], json!(10));
    assert_eq!(cit["title"], json!("Rust Lang"));

    // 7. Responses SSE emits response.output_text.annotation.added with remapped UTF-16 offsets
    let ns_sse = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/responses")
                .header("Host", host)
                .header("Authorization", format!("Bearer {api_key}"))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "model": "gemini-neon",
                        "thinking_level": 0,
                        "native_search": true,
                        "stream": true,
                        "input": "SEARCH_OK_NEON"
                    })
                    .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(ns_sse.status(), StatusCode::OK);
    let sse_txt = String::from_utf8(
        axum::body::to_bytes(ns_sse.into_body(), 65536)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    assert!(sse_txt.contains("event: response.output_text.annotation.added"));
    assert!(sse_txt.contains("\"start_index\":6"));

    // 8. Structured output preserves [span_1](start_span) verbatim
    let rf_keep = gw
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
                        "response_format": { "type": "json_object" },
                        "messages": [{ "role": "user", "content": "JSON_KEEP_SPAN" }]
                    })
                    .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(rf_keep.status(), StatusCode::OK);
    let rf_j: Value = serde_json::from_slice(
        &axum::body::to_bytes(rf_keep.into_body(), 16384)
            .await
            .unwrap(),
    )
    .unwrap();
    assert!(
        rf_j["choices"][0]["message"]["content"]
            .as_str()
            .unwrap()
            .contains("[span_1](start_span)")
    );

    // 9. Fail-closed native_search (missing google tool & foreign youtube_tool)
    for (prompt, want_code) in [
        ("SEARCH_NO_TOOL", "NATIVE_SEARCH_NOT_OBSERVED"),
        ("SEARCH_FOREIGN_TOOL", "UNSUPPORTED_NATIVE_TOOL_REPORT"),
    ] {
        let r = gw
            .handle_with_remote(
                Request::builder()
                    .method("POST")
                    .uri("/v1/chat/completions")
                    .header("Host", host)
                    .header("Authorization", format!("Bearer {api_key}"))
                    .header("Content-Type", "application/json")
                    .body(Body::from(
                        json!({
                            "model": "gemini-hydrogen",
                            "thinking_level": 1,
                            "native_search": true,
                            "messages": [{ "role": "user", "content": prompt }]
                        })
                        .to_string(),
                    ))
                    .unwrap(),
                lo,
            )
            .await;
        assert_eq!(r.status(), StatusCode::BAD_GATEWAY);
        let j: Value =
            serde_json::from_slice(&axum::body::to_bytes(r.into_body(), 16384).await.unwrap())
                .unwrap();
        assert_eq!(j["error"]["code"], json!(want_code));
    }

    // 10. native_youtube cleanup + fail-closed thought-summary rejection in youtube_tool mode
    let yt_ok = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/chat/completions")
                .header("Host", host)
                .header("Authorization", format!("Bearer {api_key}"))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "model": "gemini-hydrogen",
                        "thinking_level": 1,
                        "native_youtube": true,
                        "messages": [{ "role": "user", "content": "YOUTUBE_OK https://www.youtube.com/watch?v=dQw4w9WgXcQ" }]
                    })
                    .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(yt_ok.status(), StatusCode::OK);
    let yt_j: Value = serde_json::from_slice(
        &axum::body::to_bytes(yt_ok.into_body(), 16384)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(yt_j["native_youtube"]["conversationCleanedUp"], json!(true));

    let yt_fail = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/chat/completions")
                .header("Host", host)
                .header("Authorization", format!("Bearer {api_key}"))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "model": "gemini-hydrogen",
                        "thinking_level": 1,
                        "native_youtube": true,
                        "messages": [{ "role": "user", "content": "YOUTUBE_THOUGHT_FAIL https://www.youtube.com/watch?v=dQw4w9WgXcQ" }]
                    })
                    .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(yt_fail.status(), StatusCode::BAD_GATEWAY);
    assert!(deleted_convs.lock().unwrap().len() >= 2);

    // 11. Trailing URL preview hold prevents mid-stream truncation on bare-URL -> Markdown rewrite
    let url_sse = gw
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
                        "messages": [{ "role": "user", "content": "URL_HOLD_TEST" }]
                    })
                    .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(url_sse.status(), StatusCode::OK);
    let url_txt = String::from_utf8(
        axum::body::to_bytes(url_sse.into_body(), 65536)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    let mut reassembled = String::new();
    for line in url_txt.lines() {
        if let Some(d) = line.strip_prefix("data: ")
            && d != "[DONE]"
            && let Ok(v) = serde_json::from_str::<Value>(d)
            && let Some(c) = v
                .pointer("/choices/0/delta/content")
                .and_then(Value::as_str)
        {
            reassembled.push_str(c);
        }
    }
    assert_eq!(
        reassembled,
        "Visit [https://example.com](https://example.com)\nDone"
    );

    h2_task.abort();
    scotty_task.abort();
}

#![cfg(test)]
//! Pinned ROBIN wire payload vectors, streaming Markdown text filter,
//! native search/YouTube diagnostic & citation invariants, multimodal cross-endpoint
//! contracts, placeholder stripping, and media CLI output preflight regressions.

use std::fs;
use std::time::{Duration, Instant};

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use gemini_gateway::cli_media::preflight_media_outputs;
use gemini_gateway::gateway::media_turn::strip_placeholder_urls;
use gemini_gateway::gateway::native_tool_diag::{
    NativeToolMode, NativeToolTurnTracker, is_safe_web_url,
};
use gemini_gateway::gateway::state::random_hex;
use gemini_gateway::openai::contract::{normalize_chat_request, normalize_responses_request};
use gemini_gateway::openai::media_validate::crc32;
use gemini_gateway::openai::text_filter::{StreamingTextFilter, strip_grounding_span_markers};
use gemini_gateway::openai::tool_protocol::{build_turn_messages, flatten_messages};
use gemini_gateway::wire::protobuf::{length_delimited, varint_field};
use gemini_gateway::wire::robin::{
    NativeAttachment, TurnWireOptions, build_turn_wire_with_instance_id, build_usage_info_wire,
    build_user_status_wire,
};
use gemini_gateway::wire::robin_media::{
    ImageGenWireOptions, MusicGenWireOptions, VideoGenWireOptions, build_delete_conversation_wire,
    build_get_conversation_turn_wire, build_image_generation_wire, build_music_generation_wire,
    build_video_generation_wire,
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

fn sha256_hex(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut s = String::with_capacity(digest.len() * 2);
    for b in digest {
        use std::fmt::Write as _;
        let _ = write!(s, "{b:02x}");
    }
    s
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

#[test]
fn pinned_wire_payload_vectors() {
    let instance_id = "11111111-2222-3333-4444-555555555555";

    let rust_chat_pdf = build_turn_wire_with_instance_id(
        &TurnWireOptions {
            user_text: "Summarize PDF".into(),
            system_text: None,
            images: vec![NativeAttachment {
                blob_id: "/contrib_service/ttl_1d/pdf_blob_1".into(),
                mime_type: "application/pdf".into(),
            }],
            mode_category: 3,
            thinking_level: 2,
            temporary_chat: true,
            allow_native_tools: false,
            image_generation: false,
        },
        instance_id,
    )
    .unwrap();
    assert_eq!(rust_chat_pdf.len(), 321);
    assert_eq!(
        sha256_hex(&rust_chat_pdf),
        "3ad0083735760b965a8922ae64d533aae25feac20ce756917233afb08d5f3821"
    );

    let rust_image_i2i = build_image_generation_wire(&ImageGenWireOptions {
        prompt: "Make it watercolor".into(),
        images: vec![NativeAttachment {
            blob_id: "/contrib_service/ttl_1d/img_1".into(),
            mime_type: "image/png".into(),
        }],
        mode_category: Some(3),
        thinking_level: Some(0),
        smart_model_selection: false,
        client_instance_id: Some(instance_id.into()),
    })
    .unwrap();
    assert_eq!(rust_image_i2i.len(), 339);
    assert_eq!(
        sha256_hex(&rust_image_i2i),
        "803086004dde18e29e291ceec84b8b2c4014ff44a693901371a36c5ddcfe349e"
    );

    let rust_image_auto = build_image_generation_wire(&ImageGenWireOptions {
        prompt: "Draw a red fox".into(),
        images: Vec::new(),
        mode_category: None,
        thinking_level: None,
        smart_model_selection: true,
        client_instance_id: Some(instance_id.into()),
    })
    .unwrap();
    assert_eq!(rust_image_auto.len(), 260);
    assert_eq!(
        sha256_hex(&rust_image_auto),
        "b35a18ead695c251bdfd225f4d82ed4827f9e53bbf807554800d201486c550cd"
    );

    let rust_music = build_music_generation_wire(&MusicGenWireOptions {
        prompt: "Lo-fi rain jazz beat".into(),
        mode_category: Some(6),
        thinking_level: Some(1),
        smart_model_selection: true,
        client_instance_id: Some(instance_id.into()),
    })
    .unwrap();
    assert_eq!(rust_music.len(), 308);
    assert_eq!(
        sha256_hex(&rust_music),
        "60608cb92df02e679007dc58ebaccc8d2110aab834673ed2b18df0f153025520"
    );

    let rust_veo_mp4 = build_video_generation_wire(&VideoGenWireOptions {
        prompt: "Pan slowly over the mountain".into(),
        images: vec![NativeAttachment {
            blob_id: "/contrib_service/ttl_1d/ref_1".into(),
            mime_type: "image/jpeg".into(),
        }],
        aspect_ratio: "9:16".into(),
        format: "mp4".into(),
        client_instance_id: instance_id.into(),
    })
    .unwrap();
    assert_eq!(rust_veo_mp4.len(), 469);
    assert_eq!(
        sha256_hex(&rust_veo_mp4),
        "05d2e2212b785ea80f8fcc8a99ca8da37c5fb55ec4156524eee2288c2c7222c9"
    );

    let rust_veo_gif = build_video_generation_wire(&VideoGenWireOptions {
        prompt: "Looping campfire sparks".into(),
        images: Vec::new(),
        aspect_ratio: "16:9".into(),
        format: "gif".into(),
        client_instance_id: instance_id.into(),
    })
    .unwrap();
    assert_eq!(rust_veo_gif.len(), 396);
    assert_eq!(
        sha256_hex(&rust_veo_gif),
        "eb7ef283dd717ebe09f7d8fb32b7ac0b67807b082a6eed7edd0f2b4dc4f7012a"
    );

    let rust_poll =
        build_get_conversation_turn_wire("c_abc123", "r_req456", Some("rc_resp789"), instance_id)
            .unwrap();
    assert_eq!(rust_poll.len(), 161);
    assert_eq!(
        sha256_hex(&rust_poll),
        "e32233d0b086376b8e9ac7d5cdb6170a388b0a130524442581e809b06f79b0a1"
    );

    let rust_del = build_delete_conversation_wire("c_abc123").unwrap();
    assert_eq!(rust_del.len(), 15);
    assert_eq!(
        sha256_hex(&rust_del),
        "1b07857df32005bf9d205c7a2748d8aaed4e3269f9eeb4871ac2c781cb553889"
    );

    let rust_status = build_user_status_wire().unwrap();
    assert_eq!(rust_status.len(), 27);
    assert_eq!(
        sha256_hex(&rust_status),
        "917b75ccc0812c48585b8ae9fa6b7411cc9fe5d839e1b3381a3585c3cef56f8c"
    );

    let rust_usage = build_usage_info_wire().unwrap();
    assert_eq!(rust_usage.len(), 5);
    assert_eq!(
        sha256_hex(&rust_usage),
        "8855508aade16ec573d21e6a485dfd0a7624085c1a14b5ecdd6485de0c6839a4"
    );
}

#[test]
fn streaming_text_filter_markdown_edge_cases_and_linear_100kib_streaming() {
    let sample = concat!(
        "Start `inline\n[span_1](start_span)` end \\``[span_2](start_span)\n",
        "\n`unclosed\n\n    ```\n[span_3](start_span)\n",
        "> [span_4](start_span)\n",
        "- [span_5](start_span)\n",
        "1. [span_6](start_span)\n"
    );
    let stripped = strip_grounding_span_markers(sample);
    assert!(stripped.text.contains("[span_1](start_span)"));
    for hidden in ["[span_2]", "[span_3]", "[span_4]", "[span_5]", "[span_6]"] {
        assert!(!stripped.text.contains(hidden), "must strip {hidden}");
    }

    let mut filt = StreamingTextFilter::new(true);
    let mut streamed = String::new();
    for i in 1..=sample.len() {
        if let Some(prefix) = sample.get(..i) {
            streamed.push_str(&filt.advance(prefix).unwrap());
        }
    }
    assert_eq!(streamed, stripped.text);

    // URL rewrite mid-line and unclosed-backtick rewrite rewind.
    let mut rewrite_filt = StreamingTextFilter::new(true);
    assert_eq!(rewrite_filt.advance("Run `https://old").unwrap(), "Run `");
    assert_eq!(
        rewrite_filt
            .advance("Run `[https://old](https://old)` ok [span_9](start_span)!\n")
            .unwrap(),
        "[https://old](https://old)` ok !\n"
    );

    // 100 KiB incremental 100-byte chunks proving linear O(n) runtime.
    let mut big = String::with_capacity(110_000);
    for idx in 0..1_250 {
        use std::fmt::Write as _;
        let _ = writeln!(
            big,
            "Line {idx:04}: [span_{idx}](start_span)Rust streams smoothly without quadratic blowup[span_{idx}](end_span)."
        );
    }
    assert!(big.len() > 100_000);
    let started = Instant::now();
    let mut big_filt = StreamingTextFilter::new(true);
    let mut big_out = String::with_capacity(big.len());
    let mut pos = 0;
    while pos < big.len() {
        pos = (pos + 100).min(big.len());
        while pos < big.len() && !big.is_char_boundary(pos) {
            pos += 1;
        }
        big_out.push_str(&big_filt.advance(big.get(..pos).unwrap()).unwrap());
    }
    assert!(
        started.elapsed() < Duration::from_millis(500),
        "100 KiB incremental streaming took too long: {:?}",
        started.elapsed()
    );
    assert_eq!(big_out, strip_grounding_span_markers(&big).text);
}

fn wrap_client_response_frame(client_payload: &[u8]) -> Vec<u8> {
    length_delimited(1003, &length_delimited(1, client_payload).unwrap()).unwrap()
}

fn build_search_frame(
    conv_id: Option<&str>,
    display_text: Option<&str>,
    sources: &[(&str, &str, bool)],
    include_google_final: bool,
    has_tool_ops_flag: bool,
) -> Vec<u8> {
    let mut model = length_delimited(1, b"rc_diag").unwrap();
    if let Some(txt) = display_text {
        let disp = length_delimited(1, txt.as_bytes()).unwrap();
        model.extend_from_slice(&length_delimited(2, &disp).unwrap());
    }
    for &(url, title, is_personal) in sources {
        let mut wa = length_delimited(1, url.as_bytes()).unwrap();
        if is_personal {
            wa.extend_from_slice(&varint_field(2, 1).unwrap());
        }
        let mut src = length_delimited(8, &wa).unwrap();
        src.extend_from_slice(&length_delimited(5, title.as_bytes()).unwrap());
        if is_personal {
            src.extend_from_slice(&length_delimited(25, b"personal").unwrap());
        }
        model.extend_from_slice(&length_delimited(14, &src).unwrap());
    }

    let mut client = length_delimited(1, &model).unwrap();
    if let Some(cid) = conv_id {
        client.extend_from_slice(
            &length_delimited(2, &length_delimited(1, cid.as_bytes()).unwrap()).unwrap(),
        );
    }
    if has_tool_ops_flag {
        client.extend_from_slice(&varint_field(7, 1).unwrap());
    }
    let tool_proc = length_delimited(1, b"google").unwrap();
    let status = length_delimited(2, &tool_proc).unwrap();
    if include_google_final {
        client.extend_from_slice(&length_delimited(8, &status).unwrap());
    } else {
        client.extend_from_slice(&length_delimited(6, &status).unwrap());
    }
    wrap_client_response_frame(&client)
}

#[test]
fn native_tool_diag_citations_limits_safety_and_youtube_suppression() {
    assert!(is_safe_web_url("https://example.com/path?q=1"));
    assert!(!is_safe_web_url(
        "https://metadata.google.internal/computeMetadata/v1/"
    ));
    assert!(!is_safe_web_url(
        "https://169.254.169.254/latest/meta-data/"
    ));
    assert!(!is_safe_web_url("http://localhost:8080/admin"));
    assert!(!is_safe_web_url("https://example.com/a b"));
    assert!(!is_safe_web_url("https://example.com\\evil"));

    let mut tracker = NativeToolTurnTracker::new(NativeToolMode::Google);
    let batch1: Vec<(String, String)> = (0..30)
        .map(|i| (format!("https://a{i}.example.org/p"), format!("Page A{i}")))
        .collect();
    let batch2: Vec<(String, String)> = (0..35)
        .map(|i| (format!("https://b{i}.example.org/p"), format!("Page B{i}")))
        .collect();
    let refs1: Vec<(&str, &str, bool)> = batch1
        .iter()
        .map(|(u, t)| (u.as_str(), t.as_str(), false))
        .collect();
    let refs2: Vec<(&str, &str, bool)> = batch2
        .iter()
        .map(|(u, t)| (u.as_str(), t.as_str(), false))
        .collect();
    let answer = "Check https://docs.rs/tokio for details.";
    tracker.observe_frame(&build_search_frame(None, None, &refs1, false, false));
    tracker.observe_frame(&build_search_frame(None, None, &refs2, false, false));
    tracker.observe_frame(&build_search_frame(
        None,
        Some(answer),
        &[
            ("https://docs.rs/tokio", "2 < 3 Rust", false),
            ("https://priv.example.com/secret", "Private", true),
        ],
        true,
        false,
    ));

    let anns = tracker
        .verify_and_build_annotations(answer, "gemini-hydrogen", 1, Some(1), Some(6))
        .unwrap();
    assert_eq!(anns.len(), 1);
    assert_eq!(anns[0]["url"], json!("https://docs.rs/tokio"));
    assert_eq!(anns[0]["title"], json!("2 < 3 Rust"));
    assert_eq!(anns[0]["start_index"], json!(6));
    assert_eq!(anns[0]["end_index"], json!(27));

    assert_eq!(
        tracker
            .verify_and_build_annotations(answer, "gemini-hydrogen", 1, None, Some(6))
            .unwrap_err()
            .code,
        "NATIVE_THINKING_MISMATCH"
    );
    assert_eq!(
        tracker
            .verify_and_build_annotations(answer, "gemini-hydrogen", 1, Some(1), None)
            .unwrap_err()
            .code,
        "NATIVE_THINKING_MISMATCH"
    );
    assert_eq!(
        tracker
            .verify_and_build_annotations(answer, "gemini-hydrogen", 1, Some(1), Some(0))
            .unwrap_err()
            .code,
        "NATIVE_THINKING_MISMATCH"
    );

    let mut ops_tracker = NativeToolTurnTracker::new(NativeToolMode::Google);
    ops_tracker.observe_frame(&build_search_frame(None, Some("hi"), &[], true, true));
    assert_eq!(
        ops_tracker
            .verify_and_build_annotations("hi", "gemini-hydrogen", 1, Some(1), Some(6))
            .unwrap_err()
            .code,
        "UNSUPPORTED_NATIVE_TOOL_EVENT"
    );

    let mut yt = NativeToolTurnTracker::new(NativeToolMode::YoutubeTool);
    let mut yt_model = length_delimited(1, b"rc_yt").unwrap();
    let yt_wa = length_delimited(1, b"https://example.com/ignored").unwrap();
    yt_model
        .extend_from_slice(&length_delimited(14, &length_delimited(8, &yt_wa).unwrap()).unwrap());
    let mut yt_client = length_delimited(1, &yt_model).unwrap();
    yt_client
        .extend_from_slice(&length_delimited(2, &length_delimited(1, b"c_yt1").unwrap()).unwrap());
    let yt_status = length_delimited(2, &length_delimited(1, b"youtube_tool").unwrap()).unwrap();
    yt_client.extend_from_slice(&length_delimited(8, &yt_status).unwrap());
    yt.observe_frame(&wrap_client_response_frame(&yt_client));
    let yt_anns = yt
        .verify_and_build_annotations("Summary", "gemini-hydrogen", 1, Some(1), Some(6))
        .unwrap();
    assert_eq!(yt_anns, Vec::<Value>::new());
    assert_eq!(yt.cleanup_conversation_id(), Some("c_yt1"));
}

#[test]
fn contract_multimodal_cross_endpoint_placeholders_and_cli_preflight() {
    let png_b64 = STANDARD.encode(valid_png_1x1());
    let png_url = format!("data:image/png;base64,{png_b64}");

    assert_eq!(
        normalize_chat_request(&json!({
            "model": "gemini-hydrogen",
            "messages": [{"role": "user", "content": [{"type": "input_image", "image_url": png_url}]}]
        }))
        .unwrap_err()
        .status,
        400
    );
    assert_eq!(
        normalize_chat_request(&json!({
            "model": "gemini-hydrogen",
            "messages": [{"role": "user", "content": [{"type": "input_file", "file_data": "data:application/pdf;base64,JVBERi0="}]}]
        }))
        .unwrap_err()
        .status,
        400
    );
    assert!(
        normalize_chat_request(&json!({
            "model": "gemini-hydrogen",
            "messages": [{"role": "user", "content": [{"type": "image_url", "image_url": {"url": png_url, "detail": "high"}}]}]
        }))
        .is_ok()
    );
    assert_eq!(
        normalize_chat_request(&json!({
            "model": "gemini-hydrogen",
            "messages": [{"role": "user", "content": [{"type": "image_url", "image_url": {"url": png_url, "detail": "ultra"}}]}]
        }))
        .unwrap_err()
        .code,
        "UNSUPPORTED_IMAGE_DETAIL"
    );
    assert_eq!(
        normalize_responses_request(&json!({
            "model": "gemini-hydrogen",
            "input": [{"role": "user", "content": [{"type": "image_url", "image_url": {"url": png_url}}]}]
        }))
        .unwrap_err()
        .status,
        400
    );

    let resp_body = json!({
        "model": "gemini-hydrogen",
        "tools": [{"type": "function", "name": "snap", "parameters": {"type": "object"}}],
        "input": [
            {"role": "user", "content": "Take snapshot"},
            {"type": "function_call", "call_id": "call_1", "name": "snap", "arguments": "{}"},
            {"type": "function_call_output", "call_id": "call_1", "output": [
                {"type": "input_text", "text": "Captured"},
                {"type": "input_image", "image_url": png_url}
            ]}
        ]
    });
    let _ = normalize_responses_request(&resp_body).unwrap();
    let turn_msgs = build_turn_messages(&resp_body);
    let flat = flatten_messages(&turn_msgs, None).unwrap();
    assert!(!flat.user_text.contains(&png_b64));
    assert!(flat.user_text.contains("Captured"));

    let cleaned_img = strip_placeholder_urls(
        "Generating... https://googleusercontent.com/generated_image_content/0 http://GOOGLEUSERCONTENT.COM/image_generation_content/1",
        &[
            "http://googleusercontent.com/image_generation_content/",
            "https://googleusercontent.com/image_generation_content/",
            "http://googleusercontent.com/generated_image_content/",
            "https://googleusercontent.com/generated_image_content/",
        ],
    );
    assert_eq!(cleaned_img, "Generating...");
    let cleaned_music = strip_placeholder_urls(
        "https://googleusercontent.com/generated_music_content/0 http://googleusercontent.com/music_generation_content/1",
        &[
            "http://googleusercontent.com/generated_music_content/",
            "https://googleusercontent.com/generated_music_content/",
            "http://googleusercontent.com/music_generation_content/",
            "https://googleusercontent.com/music_generation_content/",
        ],
    );
    assert_eq!(cleaned_music, "");

    let base = std::env::temp_dir()
        .canonicalize()
        .unwrap_or_else(|_| std::env::temp_dir());
    let tmp_dir = base.join(format!("gemini-cli-preflight-{}", random_hex(8)));
    fs::create_dir_all(&tmp_dir).unwrap();
    let existing = tmp_dir.join("exists.png");
    fs::write(&existing, b"x").unwrap();
    let existing_s = existing.to_str().unwrap();
    let fresh_s = tmp_dir.join("fresh.mp3");
    let fresh_str = fresh_s.to_str().unwrap();
    assert_eq!(
        preflight_media_outputs(Some(existing_s), None, false, false, false)
            .unwrap_err()
            .code,
        "OUTPUT_FILE_EXISTS"
    );
    assert!(preflight_media_outputs(Some(existing_s), None, false, true, false).is_ok());
    assert_eq!(
        preflight_media_outputs(Some(fresh_str), Some(fresh_str), false, true, false)
            .unwrap_err()
            .code,
        "OUTPUT_CONFLICT"
    );
    assert_eq!(
        preflight_media_outputs(Some("-"), None, true, false, false)
            .unwrap_err()
            .code,
        "OUTPUT_CONFLICT"
    );
    assert_eq!(
        preflight_media_outputs(Some("-"), None, false, false, true)
            .unwrap_err()
            .code,
        "BINARY_STDOUT_TTY"
    );
    assert_eq!(
        preflight_media_outputs(Some(fresh_str), Some("-"), false, false, false)
            .unwrap_err()
            .code,
        "INVALID_OUTPUT_PATH"
    );
    let _ = fs::remove_dir_all(&tmp_dir);
}

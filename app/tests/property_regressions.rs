#![cfg(test)]
//! Property tests for parsers that read untrusted bytes or model text: no input may panic,
//! and encoders round-trip through their decoders.

use std::collections::BTreeMap;

use bytes::BytesMut;
use gemini_gateway::gateway::environment::parse_dotenv;
use gemini_gateway::gateway::native_tool_diag::{
    NativeToolMode, NativeToolTurnTracker, is_safe_web_url, is_thought_summary_status,
};
use gemini_gateway::gateway::security::parse_host_header;
use gemini_gateway::gateway::streaming::ThoughtAccumulator;
use gemini_gateway::openai::contract::ToolChoice;
use gemini_gateway::openai::media_validate::{
    decode_inline_image_data_url, decode_inline_pdf_data_url, decode_inline_video_data_url,
    decode_strict_base64, validate_image_bytes, validate_media_container,
};
use gemini_gateway::openai::structured_output::{
    StructuredOutputSpec, validate_structured_output_text,
};
use gemini_gateway::openai::text_filter::{
    match_grounding_span_marker, match_url_preview_trigger, safe_streaming_trigger_end,
    strip_grounding_span_markers,
};
use gemini_gateway::openai::tool_nonce::{
    contains_builtin_code_exec_from, extract_nonce_tool_calls, safe_stream_prefix_end_with_nonce,
    strip_builtin_code_exec_tail,
};
use gemini_gateway::openai::tool_protocol::{
    collect_declared_tool_schemas, extract_tool_calls, parse_bounded_json, utf16_len,
};
use gemini_gateway::wire::protobuf::{encode_varint, parse, read_varint, replace_fields};
use gemini_gateway::wire::robin::{
    TurnWireOptions, build_turn_wire_with_instance_id, decode_grpc_frames,
    decode_grpc_frames_bytes, decode_process_query_frame, decode_usage_info, decode_user_status,
    encode_grpc_frame,
};
use gemini_gateway::wire::robin_media::{
    decode_conversation_turn_videos_detailed, decode_generated_images_detailed,
    decode_generated_music_detailed, decode_generated_videos_detailed,
    extract_turn_identifiers_strict, inspect_unexpected_video_tools,
};
use gemini_gateway::wire::terms::decode_terms_version_response;
use gemini_gateway::wire::user_agent::is_valid_user_agent;
use proptest::prelude::*;
use serde_json::{Value, json};

const NONCE: &str = "a1b2c3";

/// Text built from the tokens the tool, fence and nonce parsers branch on, mixed with
/// multi-byte characters so byte offsets can land inside a character.
fn model_text() -> impl Strategy<Value = String> {
    let token = prop_oneof![
        Just("```"),
        Just("```tool_call\n"),
        Just("```json\n"),
        Just("```python\n"),
        Just("<gmc_call_a1b2c3>"),
        Just("</gmc_call_a1b2c3>"),
        Just("<gmc_call_"),
        Just("{\"name\":\"read_file\",\"arguments\":{\"path\":\"x\"}}"),
        Just("{"),
        Just("}"),
        Just("\""),
        Just("\n"),
        Just(" "),
        Just("[Caller tool result]"),
        Just("é"),
        Just("😀"),
        Just("text"),
    ];
    prop::collection::vec(token, 0..24).prop_map(|parts| parts.concat())
}

fn declared() -> BTreeMap<String, Value> {
    collect_declared_tool_schemas(&[json!({
        "type": "function",
        "function": {
            "name": "read_file",
            "parameters": {
                "type": "object",
                "properties": { "path": { "type": "string" } },
                "required": ["path"]
            }
        }
    })])
}

fn tool_choice() -> impl Strategy<Value = ToolChoice> {
    prop_oneof![
        Just(ToolChoice::Auto),
        Just(ToolChoice::None),
        Just(ToolChoice::Required),
        Just(ToolChoice::Function("read_file".into())),
    ]
}

proptest! {
    #[test]
    fn protobuf_parsers_never_panic(bytes in prop::collection::vec(any::<u8>(), 0..256), start in 0usize..300) {
        let _ = parse(&bytes);
        let _ = read_varint(&bytes, start);
        let _ = replace_fields(&bytes, 1, &[b"x"]);
        let _ = decode_process_query_frame(&bytes);
        let _ = decode_user_status(&bytes);
        let _ = decode_usage_info(&bytes);
    }

    #[test]
    fn varint_round_trips(n in any::<u64>()) {
        let encoded = encode_varint(n);
        prop_assert_eq!(read_varint(&encoded, 0).unwrap(), (n, encoded.len()));
    }

    #[test]
    fn grpc_frame_decoder_never_panics(bytes in prop::collection::vec(any::<u8>(), 0..256)) {
        let mut buf = bytes;
        let _ = decode_grpc_frames(&mut buf);
    }

    #[test]
    fn grpc_frames_round_trip(payload in prop::collection::vec(any::<u8>(), 0..512)) {
        let mut buf = encode_grpc_frame(&payload).unwrap();
        prop_assert_eq!(decode_grpc_frames(&mut buf).unwrap(), vec![payload]);
        prop_assert!(buf.is_empty());
    }

    #[test]
    fn tool_parsers_never_panic(text in model_text(), choice in tool_choice(), parallel in any::<bool>()) {
        let schemas = declared();
        let _ = extract_tool_calls(&text, &schemas, &choice, parallel);
        let _ = extract_nonce_tool_calls(&text, NONCE, &schemas, &choice, parallel);
        let _ = parse_bounded_json(&text, 502);
        let _ = validate_structured_output_text(&text, &StructuredOutputSpec::JsonObject);
        let (kept, _) = strip_builtin_code_exec_tail(&text);
        prop_assert!(text.starts_with(kept));
    }

    #[test]
    fn stream_prefix_stays_on_char_boundaries(text in model_text(), pick in any::<prop::sample::Index>()) {
        let boundaries: Vec<usize> = text.char_indices().map(|(i, _)| i).chain([text.len()]).collect();
        let emitted = boundaries[pick.index(boundaries.len())];
        let end = safe_stream_prefix_end_with_nonce(&text, emitted, NONCE);
        prop_assert!(end <= text.len());
        prop_assert!(text.is_char_boundary(end));
    }

    #[test]
    fn header_and_env_parsers_never_panic(text in ".{0,64}") {
        let _ = parse_host_header(&text);
        let _ = parse_dotenv(&text);
        let _ = is_valid_user_agent(&text);
        let _ = is_safe_web_url(&text);
    }

    #[test]
    fn media_and_tos_decoders_never_panic(bytes in prop::collection::vec(any::<u8>(), 0..512)) {
        for mime in ["image/png", "image/jpeg", "image/webp", "image/gif"] {
            let _ = validate_image_bytes(&bytes, mime);
        }
        for mime in [
            "audio/mpeg", "audio/wav", "audio/mp4", "audio/aac", "audio/ogg",
            "audio/flac", "audio/webm", "video/mp4", "video/webm",
            "video/quicktime", "video/mpeg", "application/pdf",
        ] {
            let _ = validate_media_container(&bytes, mime);
        }
        let _ = decode_generated_images_detailed(&bytes);
        let _ = decode_generated_music_detailed(&bytes);
        let _ = decode_generated_videos_detailed(&bytes);
        let _ = decode_conversation_turn_videos_detailed(&bytes);
        let _ = extract_turn_identifiers_strict(&bytes);
        let _ = inspect_unexpected_video_tools(&bytes);
        let _ = decode_terms_version_response(&bytes);
        if let Ok(fields) = parse(&bytes) {
            let _ = is_thought_summary_status(&fields);
        }
        let mut tracker = NativeToolTurnTracker::new(NativeToolMode::Google);
        tracker.observe_frame(&bytes);
    }

    #[test]
    fn data_url_and_grounding_span_filters_never_panic(
        raw in ".{0,160}",
        pick in any::<prop::sample::Index>(),
        strip in any::<bool>(),
    ) {
        let _ = decode_strict_base64(&raw, "BAD", "BIG");
        let _ = decode_inline_image_data_url(&raw);
        let _ = decode_inline_pdf_data_url(&raw);
        let _ = decode_inline_video_data_url(&raw);
        let _ = match_grounding_span_marker(raw.as_bytes(), 0);
        let _ = match_url_preview_trigger(raw.as_bytes(), 0);
        let stripped = strip_grounding_span_markers(&raw);
        prop_assert!(stripped.text.len() <= raw.len());
        let boundaries: Vec<usize> = raw.char_indices().map(|(i, _)| i).chain([raw.len()]).collect();
        let emitted = boundaries[pick.index(boundaries.len())];
        let end = safe_streaming_trigger_end(&raw, emitted, strip);
        prop_assert!(end >= emitted && end <= raw.len());
        prop_assert!(raw.is_char_boundary(end));
    }

    #[test]
    fn thought_accumulator_deltas_always_concat_to_full_text_and_suppress_duplicates(
        frames in prop::collection::vec(prop::collection::vec(".{0,32}", 0..4), 0..24)
    ) {
        let mut acc = ThoughtAccumulator::new();
        let mut emitted = String::new();
        for frame in &frames {
            if let Some(delta) = acc.push(frame) {
                emitted.push_str(&delta);
            }
            // Immediate duplicate frame must never emit again.
            prop_assert_eq!(acc.push(frame), None);
            prop_assert_eq!(emitted.as_str(), acc.as_str());
        }
    }

    #[test]
    fn zero_alloc_code_exec_matches_lowercase_oracle_and_never_panics_mid_utf8(
        text in model_text(),
        extra_fence in prop_oneof![
            Just(""),
            Just("```Python?Code_Reference\nx"),
            Just("```BASH?CODE_REFERENCE\ny"),
            Just("```sh?code_reference\nz"),
            Just("```TOOL_CODE\nw"),
        ],
        offset in 0usize..256,
    ) {
        let combined = format!("{text}{extra_fence}");
        let lower = combined.to_ascii_lowercase();
        let expected_pos = [
            "```python?code_reference",
            "```bash?code_reference",
            "```sh?code_reference",
            "```tool_code",
        ]
        .into_iter()
        .filter_map(|needle| lower.find(needle))
        .min();
        let (got_head, got_found) = strip_builtin_code_exec_tail(&combined);
        if let Some(pos) = expected_pos {
            prop_assert!(got_found);
            let expected_head = combined.get(..pos).map(str::trim_end);
            prop_assert_eq!(Some(got_head), expected_head);
        } else {
            prop_assert!(!got_found);
            prop_assert_eq!(got_head, combined.as_str());
        }
        // Must never panic even when `from_byte` lands inside a multibyte UTF-8 char.
        let _ = contains_builtin_code_exec_from(&combined, offset);
        prop_assert_eq!(utf16_len(&combined), combined.encode_utf16().count());
    }

    #[test]
    fn single_pass_turn_wire_and_bytesmut_decoder_round_trip(
        prompt in ".{0,256}",
        repeat_large in any::<bool>(),
    ) {
        let user_text = if repeat_large {
            prompt.repeat(40)
        } else {
            prompt
        };
        let wire = build_turn_wire_with_instance_id(
            &TurnWireOptions {
                user_text: user_text.clone(),
                system_text: None,
                images: Vec::new(),
                mode_category: 3,
                thinking_level: 2,
                temporary_chat: true,
                allow_native_tools: false,
                image_generation: false,
            },
            "11111111-2222-3333-4444-555555555555",
        )
        .unwrap();
        let mut vec_buf = wire.clone();
        let vec_frames = decode_grpc_frames(&mut vec_buf).unwrap();
        let mut bytes_buf = BytesMut::from(wire.as_slice());
        let bytes_frames = decode_grpc_frames_bytes(&mut bytes_buf).unwrap();
        prop_assert!(vec_buf.is_empty());
        prop_assert!(bytes_buf.is_empty());
        prop_assert_eq!(vec_frames.len(), 3);
        prop_assert_eq!(bytes_frames.len(), 3);
        for (a, b) in vec_frames.iter().zip(bytes_frames.iter()) {
            prop_assert_eq!(a.as_slice(), b.as_ref());
        }
        // Frame 2 must carry exact user_text in 1007.1.
        let f2 = parse(&vec_frames[1]).unwrap();
        let f1007 = f2.iter().find(|f| f.number == 1007 && f.wire == 2).unwrap();
        let inner = parse(f1007.payload).unwrap();
        let text_f = inner.iter().find(|f| f.number == 1 && f.wire == 2).unwrap();
        prop_assert_eq!(text_f.payload, user_text.as_bytes());
    }
}

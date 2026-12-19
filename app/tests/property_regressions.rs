#![cfg(test)]
//! Property tests for parsers that read untrusted bytes or model text: no input may panic,
//! and encoders round-trip through their decoders.

use std::collections::BTreeMap;

use bytes::BytesMut;
use gemini_gateway::gateway::environment::parse_dotenv;
use gemini_gateway::gateway::generate_timeouts::GenerateTimeouts;
use gemini_gateway::gateway::generic_replies::GenericReplies;
use gemini_gateway::gateway::http::{ApiPathAlias, resolve_api_alias};
use gemini_gateway::gateway::native_tool_diag::{
    NativeToolMode, NativeToolTurnTracker, is_safe_web_url, is_thought_summary_status,
};
use gemini_gateway::gateway::security::parse_host_header;
use gemini_gateway::gateway::session_affinity::resolve_concurrency_group;
use gemini_gateway::gateway::state::{
    ClearableField, KeyLimits, MAX_DURATION_DAYS, MAX_KEY_BATCH, ModelMapping, TokenPrices,
    canonical_key_model, map_model, parse_key_create, parse_key_patch, validate_model_alias,
    validate_model_target,
};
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
use gemini_gateway::openai::thinking::{model_carries_thinking_control, split_think_suffix};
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
    encode_grpc_frame, extract_conversation_id_from_grpc_bytes,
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

/// Model names built from the tokens the `@think=` suffix parser branches on, with multi-byte
/// characters so slicing can land inside a character.
fn model_name() -> impl Strategy<Value = String> {
    let token = prop_oneof![
        Just("gemini-neon"),
        Just("-low"),
        Just("@"),
        Just("think="),
        Just("THINK="),
        Just("thi"),
        Just("high"),
        Just("max"),
        Just("é"),
        Just("😀"),
        Just("x"),
    ];
    prop::collection::vec(token, 0..8).prop_map(|parts| parts.concat())
}

/// Values for the key policy fields: in-range, boundary, wrong-typed and nested inputs.
fn policy_value() -> impl Strategy<Value = Value> {
    let edges = prop_oneof![
        Just(0u64),
        Just(1),
        Just(50),
        Just(51),
        Just(36_500),
        Just(36_501),
        Just(9_007_199_254_740_991),
        Just(9_007_199_254_740_992),
        Just(u64::MAX),
    ];
    let names = prop_oneof![
        Just("acct_a"),
        Just(""),
        Just("bad id"),
        Just("expiresAt"),
        Just("durationDays"),
        Just("requestLimit"),
        Just("allowedModels"),
        Just("boundAccountIds"),
        Just("label"),
    ];
    let leaf = prop_oneof![
        Just(Value::Null),
        any::<bool>().prop_map(Value::Bool),
        any::<i64>().prop_map(Value::from),
        any::<f64>().prop_map(Value::from),
        edges.prop_map(Value::from),
        model_name().prop_map(Value::String),
        names.prop_map(|n| Value::String(n.into())),
    ];
    leaf.prop_recursive(2, 24, 6, |inner| {
        prop::collection::vec(inner, 0..6).prop_map(Value::Array)
    })
}

fn policy_body() -> impl Strategy<Value = Value> {
    let field = prop_oneof![
        Just("label"),
        Just("count"),
        Just("enabled"),
        Just("expiresAt"),
        Just("durationDays"),
        Just("requestLimit"),
        Just("allowedModels"),
        Just("boundAccountIds"),
        Just("clear"),
        Just("other"),
    ];
    prop::collection::vec((field, policy_value()), 0..6).prop_map(|pairs| {
        Value::Object(pairs.into_iter().map(|(k, v)| (k.to_string(), v)).collect())
    })
}

/// Bounds every accepted limit must meet, whatever the body held.
fn limits_hold(limits: &KeyLimits, now: u64) -> bool {
    limits
        .duration_days
        .is_none_or(|d| (1..=MAX_DURATION_DAYS).contains(&d))
        && limits.expires_at.is_none_or(|t| t > now)
        && limits.request_limit.is_none_or(|n| n >= 1)
        && limits.allowed_models.as_ref().is_none_or(|models| {
            models
                .iter()
                .all(|m| canonical_key_model(m) == Some(m.as_str()))
        })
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
        let _ = extract_conversation_id_from_grpc_bytes(&bytes);
        let _ = decode_user_status(&bytes);
        let _ = decode_usage_info(&bytes);
    }

    #[test]
    fn varint_round_trips(n in any::<u64>()) {
        let encoded = encode_varint(n);
        prop_assert_eq!(read_varint(&encoded, 0).unwrap(), (n, encoded.len()));
    }

    #[test]
    fn concurrency_group_resolution_never_panics(
        parent in ".{0,160}",
        own in ".{0,160}",
        ua in prop_oneof![Just("pi/1.0"), Just("opencode/2.6"), Just("")],
    ) {
        let mut headers = axum::http::HeaderMap::new();
        for (name, value) in [
            ("x-opencode-parent-session-id", parent.as_str()),
            ("x-session-id", own.as_str()),
            ("user-agent", ua),
        ] {
            if let Ok(v) = axum::http::HeaderValue::from_str(value) {
                headers.insert(name, v);
            }
        }
        let group = resolve_concurrency_group(&headers, &json!({ "prompt_cache_key": own }));
        prop_assert!(group.is_none_or(|g| g.len() == 16));
    }

    #[test]
    fn tool_json_repair_never_rewrites_valid_json(value in policy_value(), key in ".{0,12}") {
        use gemini_gateway::openai::tool_repair::{parse_nonce_tool_payload, repair_tool_json_syntax};
        let doc = json!({ key: value, "s": "a\\d \" \n \u{1} é" });
        let text = doc.to_string();
        prop_assert_eq!(repair_tool_json_syntax(&text), None);
        prop_assert_eq!(parse_nonce_tool_payload(&text).unwrap(), doc);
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
    fn think_suffix_parser_never_panics_and_keeps_the_base_prefix(raw in model_name()) {
        let _ = model_carries_thinking_control(&raw);
        if let Ok((base, suffix)) = split_think_suffix(&raw) {
            prop_assert!(raw.starts_with(base));
            prop_assert!(suffix.is_some() || base == raw);
            prop_assert!(suffix.is_none_or(|s| s.level <= 2));
        }
    }

    #[test]
    fn api_alias_rewrite_only_strips_a_known_prefix(
        prefix in prop_oneof![Just(""), Just("/openai"), Just("/claude"), Just("/gemini")],
        version in prop_oneof![Just("/v1"), Just("/v1beta"), Just("")],
        rest in "[/a-z0-9.%-]{0,24}",
    ) {
        let raw = format!("{prefix}{version}{rest}");
        let (path, alias) = resolve_api_alias(&raw);
        prop_assert!(raw.ends_with(path));
        if alias == ApiPathAlias::Bare {
            prop_assert_eq!(path, raw.as_str());
        } else {
            prop_assert!(path == "/v1" || path == "/v1beta" || path.starts_with("/v1/") || path.starts_with("/v1beta/"));
            prop_assert_eq!(raw.len() - path.len(), prefix.len());
        }
    }

    #[test]
    fn key_policy_parsers_never_panic_and_keep_their_bounds(
        body in policy_body(),
        raw in model_name(),
        now in prop_oneof![Just(1_800_000_000_000u64), Just(u64::MAX), any::<u64>()],
    ) {
        if let Some(id) = canonical_key_model(&raw) {
            prop_assert_eq!(canonical_key_model(id), Some(id));
        }
        if let Ok(req) = parse_key_create(&body, now) {
            prop_assert!(req.count.is_none_or(|n| (1..=MAX_KEY_BATCH).contains(&n)));
            prop_assert!(limits_hold(&req.limits, now));
            prop_assert!(req.limits.expires_at.is_none() || req.limits.duration_days.is_none());
        }
        if let Ok(patch) = parse_key_patch(&body, now) {
            prop_assert!(limits_hold(&patch.set, now));
            for (field, is_set) in [
                (ClearableField::ExpiresAt, patch.set.expires_at.is_some()),
                (ClearableField::DurationDays, patch.set.duration_days.is_some()),
                (ClearableField::RequestLimit, patch.set.request_limit.is_some()),
                (ClearableField::AllowedModels, patch.set.allowed_models.is_some()),
                (ClearableField::BoundAccountIds, patch.set.bound_account_ids.is_some()),
            ] {
                prop_assert!(!(is_set && patch.clear.contains(&field)));
            }
        }
    }

    #[test]
    fn model_mapping_parsers_never_panic_and_never_chain(
        alias in prop_oneof![model_name(), ".{0,140}"],
        target in model_name(),
        request in prop_oneof![model_name(), ".{0,40}"],
    ) {
        let valid_alias = validate_model_alias(&alias);
        if let Ok(ref valid) = valid_alias {
            prop_assert!(!valid.is_empty() && valid.len() <= 128);
            prop_assert!(valid.bytes().all(|b| (0x20..=0x7e).contains(&b)));
            prop_assert!(canonical_key_model(valid).is_none());
        }
        let valid_target = validate_model_target(&target);
        if let Ok(ref valid) = valid_target {
            prop_assert!(canonical_key_model(valid).is_some());
        }
        if let (Ok(alias), Ok(target)) = (valid_alias, valid_target) {
            let table = [ModelMapping { alias, target }];
            if let Some(mapped) = map_model(&table, &request) {
                prop_assert!(canonical_key_model(&mapped.model).is_some(), "{mapped:?}");
                prop_assert!(map_model(&table, &mapped.model).is_none(), "no chaining");
            }
        }
    }

    #[test]
    fn token_price_parser_never_panics_and_keeps_only_valid_prices(
        entries in prop::collection::vec(
            prop_oneof![
                (model_name(), r"-?[0-9]{0,4}(\.[0-9]{0,3})?|inf|NaN|1e400", "[0-9.e+-]{0,8}")
                    .prop_map(|(m, i, o)| format!("{m}={i}/{o}")),
                ".{0,24}",
            ],
            0..6,
        ),
    ) {
        let raw = entries.join(",");
        let (prices, ignored) = TokenPrices::parse(&raw);
        let count = if raw.trim().is_empty() { 0 } else { raw.split(',').count() };
        prop_assert!(ignored.iter().all(|&i| i < count));
        prop_assert!(ignored.windows(2).all(|w| w[0] < w[1]));
        for entry in &entries {
            let Some((model, _)) = entry.split_once('=') else { continue };
            if let Some(price) = prices.get(model.trim()) {
                prop_assert!(price.input.is_finite() && price.input >= 0.0, "{raw}");
                prop_assert!(price.output.is_finite() && price.output >= 0.0, "{raw}");
                prop_assert!(canonical_key_model(model.trim()).is_some());
            }
        }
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

    #[test]
    fn failure_reply_parser_never_panics_and_every_match_is_held_while_it_streams(
        entries in prop::collection::vec("[^|]{0,40}", 0..6),
        text in prop_oneof![
            ".{0,80}",
            Just("I seem to be encountering an error. Can I try something else for you?".to_string()),
            Just(" 我只是一个语言模型，无法提供这方面的帮助。\n".to_string()),
        ],
    ) {
        let raw = entries.join("|");
        let (replies, ignored) = GenericReplies::parse(&raw);
        prop_assert!(ignored.iter().all(|&i| i < entries.len()));
        prop_assert!(ignored.windows(2).all(|w| w[0] < w[1]));
        for entry in entries.iter().map(|e| e.trim()).filter(|e| !e.is_empty()) {
            prop_assert!(replies.classify(entry).is_some(), "{entry:?} in {raw:?}");
        }
        if replies.classify(&text).is_some() {
            for prefix in text.char_indices().filter_map(|(at, _)| text.get(..at)) {
                prop_assert!(replies.holds("", prefix), "{prefix:?} of {text:?} leaks");
            }
            prop_assert!(replies.holds("", &text));
        }
        prop_assert!(!replies.holds("x", &text), "nothing is held after text was sent");
    }

    #[test]
    fn generate_timeout_parser_never_panics_and_keeps_budgets_in_range(
        entries in prop::collection::vec(
            prop_oneof![
                (
                    prop_oneof![model_name(), Just("pro".to_string()), Just("flash-lite".to_string())],
                    "-?[0-9]{0,5}|x",
                )
                    .prop_map(|(m, s)| format!("{m}={s}")),
                ".{0,24}",
            ],
            0..6,
        ),
        model in model_name(),
    ) {
        let raw = entries.join(",");
        let (timeouts, ignored) = GenerateTimeouts::parse(&raw);
        let count = if raw.trim().is_empty() { 0 } else { raw.split(',').count() };
        prop_assert!(ignored.iter().all(|&i| i < count));
        prop_assert!(ignored.windows(2).all(|w| w[0] < w[1]));
        if let Some(budget) = timeouts.get(&model) {
            prop_assert!((1..=3_600).contains(&budget.as_secs()), "{raw}");
            prop_assert!(canonical_key_model(&model).is_some());
        }
    }

    #[test]
    fn sse_event_decoder_never_panics_and_is_chunk_boundary_invariant(
        bytes in prop::collection::vec(any::<u8>(), 0..512),
        split_at in 0usize..512,
    ) {
        use gemini_gateway::wire::http1_stream::SseEventDecoder;

        let mut single = SseEventDecoder::new(2048);
        let mut out_single = single.push(&bytes);
        if let Ok(ref mut evs) = out_single
            && let Ok(Some(tail)) = single.finish()
        {
            evs.push(tail);
        }

        let cut = split_at.min(bytes.len());
        let (left, right) = bytes.split_at(cut);
        let mut chunked = SseEventDecoder::new(2048);
        let out_chunked = chunked.push(left).and_then(|mut evs| {
            evs.extend(chunked.push(right)?);
            if let Some(tail) = chunked.finish()? {
                evs.push(tail);
            }
            Ok(evs)
        });

        match (out_single, out_chunked) {
            (Ok(a), Ok(b)) => prop_assert_eq!(a, b),
            (Err(a), Err(b)) => prop_assert_eq!(a.code, b.code),
            (a, b) => prop_assert!(false, "chunk split changed outcome: {a:?} vs {b:?}"),
        }
    }

    #[test]
    fn tool_repair_parsers_never_panic_and_preserve_object_and_nonce_invariants(
        raw in prop_oneof![
            ".{0,256}",
            "```[a-z]{0,8}\\n.{0,128}\\n```",
            "\\{.{0,128},\\s*\\}",
            "```tool_call\\n\\{\"name\":\"read\",\"arguments\":\\{\"path\":\".{0,40}\"\\}\\}\\n```",
        ],
    ) {
        use gemini_gateway::openai::tool_repair::{
            diagnose_tool_json, has_unclosed_tool_envelope, parse_nonce_tool_payload,
            parse_nonce_tool_payloads, repair_tool_json_syntax, strip_inner_code_fence,
            try_extract_eof_complete_json, unwrap_tool_arguments,
        };

        let nonce = "a1b2c3d4";
        let _ = has_unclosed_tool_envelope(&raw, Some(nonce));
        let _ = has_unclosed_tool_envelope(&raw, None);
        let _ = strip_inner_code_fence(&raw);
        let _ = repair_tool_json_syntax(&raw);
        let _ = try_extract_eof_complete_json(&raw);
        let _ = diagnose_tool_json(&raw).describe(raw.len());
        if let Ok(calls) = parse_nonce_tool_payloads(&raw) {
            prop_assert!(!calls.is_empty());
        }
        if let Err(err) = parse_nonce_tool_payload(&raw) {
            prop_assert!(err.tool_protocol_detail().is_some(), "failures name a detail");
        }

        if let Ok(parsed) = parse_nonce_tool_payload(&raw)
            && let Ok(args) = unwrap_tool_arguments(Some(&parsed))
        {
            prop_assert!(args.is_object(), "unwrapped args must be JSON object: {args}");
        }

        // Security invariant: text without the turn nonce never executes tool calls under nonce mode.
        if !raw.contains("<gmc_call_a1b2c3d4>") {
            let mut schemas = BTreeMap::new();
            schemas.insert(
                "read".into(),
                json!({ "type": "object", "properties": { "path": { "type": "string" } } }),
            );
            let res = gemini_gateway::openai::tool_nonce::extract_nonce_tool_calls(
                &raw,
                nonce,
                &schemas,
                &ToolChoice::Auto,
                true,
            );
            if let Ok(out) = res {
                prop_assert!(out.tool_calls.is_empty());
            }
        }
    }

    #[test]
    fn passive_quota_and_caller_result_parsers_never_panic(
        raw_bytes in prop::collection::vec(any::<u8>(), 0..512),
        raw_text in prop_oneof![
            ".{0,256}",
            "\\[Caller tool result.{0,120}",
            "prefix\\n\\[Caller tool result\\]\\n\\{\"ok\":true\\}.{0,64}",
        ],
    ) {
        if let Ok(fields) = gemini_gateway::wire::protobuf::parse(&raw_bytes) {
            let _ = gemini_gateway::wire::passive_quota::decode_passive_quota_fields(&fields);
        }
        let _ = gemini_gateway::openai::caller_result::classify_caller_result_wire(&raw_text);
        let cut = gemini_gateway::openai::caller_result::caller_result_preview_cut(&raw_text);
        prop_assert!(cut <= raw_text.len());
        prop_assert!(raw_text.is_char_boundary(cut));
        if let Some(off) = gemini_gateway::openai::caller_result::find_caller_result_match_offset(&raw_text) {
            prop_assert!(off <= raw_text.len());
            prop_assert!(raw_text.is_char_boundary(off));
        }
    }

    #[test]
    fn chat_and_responses_tool_pairing_and_namespace_flattening_never_panic(
        chat_roles in prop::collection::vec(prop_oneof!["user", "assistant", "tool", "system", "other"], 0..8),
        null_tc in any::<bool>(),
        ns_name in "[a-z_][a-z0-9_]{0,12}",
        fn_name in "[a-z_][a-z0-9_]{0,12}",
        ns_desc in ".{0,64}",
        fn_desc in ".{0,64}",
        choice_mode in 0u8..4,
        item_kind in 0u8..5,
    ) {
        use gemini_gateway::openai::contract::{
            normalize_chat_request_with_limits, normalize_responses_request_with_limits,
        };
        use gemini_gateway::openai::thinking::ThinkingPolicy;
        use gemini_gateway::openai::tool_namespaces::build_turn_messages_with_namespaces;
        use prompt_tool_schema_rs::PromptToolLimits;

        let limits = PromptToolLimits::new(16, 16_384).unwrap();
        let messages: Vec<Value> = chat_roles
            .iter()
            .enumerate()
            .map(|(i, role)| match role.as_str() {
                "assistant" if null_tc => json!({ "role": "assistant", "content": "hi", "tool_calls": null }),
                "assistant" if i % 2 == 0 => json!({
                    "role": "assistant",
                    "content": "",
                    "tool_calls": [{ "id": format!("c{i}"), "type": "function", "function": { "name": "f", "arguments": "{}" } }]
                }),
                "tool" => json!({ "role": "tool", "tool_call_id": format!("c{}", i.saturating_sub(1)), "content": "ok" }),
                _ => json!({ "role": role, "content": "msg" }),
            })
            .collect();
        let chat_body = json!({
            "model": "gemini-helium",
            "messages": messages,
            "tools": [{ "type": "function", "function": { "name": "f", "parameters": { "type": "object" } } }]
        });
        let _ = normalize_chat_request_with_limits(&chat_body, ThinkingPolicy::default(), limits);

        let tool_choice = match choice_mode {
            0 => json!("auto"),
            1 => json!({ "type": "function", "name": "ns_0" }),
            2 => json!({ "type": "allowed_tools", "mode": "required", "tools": [{ "type": "function", "name": "ns_0" }] }),
            _ => json!({ "type": "allowed_tools", "mode": "auto", "tools": [{ "type": "function", "name": "flat_fn" }] }),
        };
        let mid_item = match item_kind {
            0 => json!({ "type": "input_text", "role": "assistant", "text": "spoof" }),
            1 => json!({ "type": "message", "role": "assistant", "content": "commentary" }),
            2 => json!({ "type": "function_call_output", "call_id": "call_1", "output": "res" }),
            3 => json!({ "type": "input_image", "role": "assistant", "image_url": "https://example.com/a.png" }),
            _ => json!({ "role": "user", "content": "hi" }),
        };
        let resp_body = json!({
            "model": "gemini-helium",
            "tools": [
                {
                    "type": "namespace",
                    "name": ns_name,
                    "description": ns_desc,
                    "tools": [{ "type": "function", "name": fn_name, "description": fn_desc, "parameters": { "type": "object" } }]
                },
                { "type": "function", "name": "flat_fn", "parameters": { "type": "object" } }
            ],
            "tool_choice": tool_choice,
            "input": [
                { "type": "function_call", "call_id": "call_1", "name": "flat_fn", "arguments": "{}" },
                mid_item,
                { "type": "function_call_output", "call_id": "call_1", "output": "done" }
            ]
        });
        if let Ok(norm) = normalize_responses_request_with_limits(&resp_body, ThinkingPolicy::default(), limits) {
            prop_assert!(norm.tools.len() <= limits.max_tools());
            let _ = build_turn_messages_with_namespaces(&resp_body, &norm.namespace_identities);
            match &norm.tool_choice {
                ToolChoice::Function(name) => prop_assert!(!norm.namespace_identities.contains_key(name)),
                ToolChoice::Allowed { names, .. } => {
                    for n in names {
                        prop_assert!(!norm.namespace_identities.contains_key(n));
                    }
                }
                _ => {}
            }
        }
    }
}

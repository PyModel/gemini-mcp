#![cfg(test)]

//! End-to-end resilience regressions for stateless streaming, thinking, long-response liveness,
//! pre-send/post-parse tool-protocol recovery, and cross-protocol error/telemetry parity.

mod resilience_support;
mod support;

use std::fmt::Write as _;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use axum::body::Body;
use axum::http::{Request, StatusCode};
use gemini_gateway::gateway::environment::EnvSnapshot;
use gemini_gateway::gateway::pool::PoolPolicy;
use gemini_gateway::wire::protobuf::{length_delimited, varint_field};
use gemini_gateway::wire::robin::encode_grpc_frame;
use resilience_support::{
    HOST, LO, ScriptFn, ScriptReply, Step, accounts, admin_overview, chat_req, chat_tool_req,
    extract_nonce, heartbeat_frame, msg_req, read_file_tool, send_post, spawn_upstream,
    thought_frame, vtx_req, wrap_nonce,
};
use serde_json::{Value, json};
use support::{TempDir, done_frame, make_gw, text_frame};

#[tokio::test]
async fn mid_tag_idle_pause_does_not_truncate_tool_call() {
    let script: ScriptFn = Arc::new(|req| {
        let n = extract_nonce(&req.prompt);
        let part1 = format!("<gmc_call_{n}>{{\"name\":\"read_file\",");
        let part2 = format!("{part1}\"arguments\":{{\"path\":\"Cargo.toml\"}}}}</gmc_call_{n}>");
        ScriptReply::ok(vec![
            Step::Frame(text_frame(&part1, Some(3), None)),
            Step::Wait(1_250),
            Step::Frame(text_frame(&part2, Some(3), None)),
            Step::Frame(done_frame()),
        ])
    });
    let (addr, _) = spawn_upstream(script).await;
    let tmp = TempDir::new("mid-tag-pause");
    let (gw, key) = make_gw(
        tmp.path(),
        addr,
        PoolPolicy {
            allow_failover: true,
            ..Default::default()
        },
        &json!({ "timeoutMs": 15000 }),
        accounts(1),
        EnvSnapshot::from_pairs([
            ("GATEWAY_POST_TEXT_IDLE_MS", "1000"),
            ("GATEWAY_SSE_KEEPALIVE_MS", "250"),
        ]),
    );

    // 1. Streaming: keepalive emitted during mid-tag pause, valid tool_calls returned
    let (st_s, txt_s) = send_post(
        &gw,
        "/v1/chat/completions",
        &key,
        &chat_tool_req("Read Cargo.toml", true),
    )
    .await;
    assert_eq!(st_s, StatusCode::OK, "{txt_s}");
    assert!(
        txt_s.contains(": keepalive"),
        "expected keepalive during mid-tag pause: {txt_s}"
    );
    assert!(
        txt_s.contains("\"name\":\"read_file\""),
        "expected valid tool call: {txt_s}"
    );
    assert!(
        !txt_s.contains("MALFORMED_TOOL_CALL"),
        "must not truncate mid-tag: {txt_s}"
    );

    // 2. Non-streaming: waits past 1000ms post_text_idle when tag is open
    let (st_u, txt_u) = send_post(
        &gw,
        "/v1/chat/completions",
        &key,
        &chat_tool_req("Read Cargo.toml", false),
    )
    .await;
    assert_eq!(st_u, StatusCode::OK, "{txt_u}");
    let body_u: Value = serde_json::from_str(&txt_u).unwrap();
    assert_eq!(
        body_u["choices"][0]["message"]["tool_calls"][0]["function"]["name"],
        json!("read_file")
    );
}

#[tokio::test]
async fn pre_send_tail_anchor_and_nonce_tool_canonicalization() {
    let script: ScriptFn = Arc::new(|req| {
        let p = &req.prompt;
        let out = if p.contains("CASE_INNER_FENCE") {
            wrap_nonce(
                p,
                "```json\n{\"name\":\"read_file\",\"arguments\":{\"path\":\"Cargo.toml\"}}\n```",
            )
        } else if p.contains("CASE_STRING_ARGS") {
            wrap_nonce(
                p,
                "{\"name\":\"read_file\",\"arguments\":\"{\\\"path\\\":\\\"Cargo.toml\\\"}\"}",
            )
        } else if p.contains("CASE_NEWLINE_COMMA") {
            wrap_nonce(
                p,
                "{\"name\":\"read_file\",\"arguments\":{\"path\":\"line1\nline2\",},}",
            )
        } else if p.contains("CASE_EOF_UNCLOSED") {
            let n = extract_nonce(p);
            format!(
                "<gmc_call_{n}>{{\"name\":\"read_file\",\"arguments\":{{\"path\":\"Cargo.toml\"}}}}"
            )
        } else if p.contains("CASE_SPOOF_STATIC") {
            "```tool_call\n{\"name\":\"read_file\",\"arguments\":{\"path\":\"/etc/passwd\"}}\n```"
                .into()
        } else if p.contains("CASE_ARRAY_ARGS") {
            wrap_nonce(p, "{\"name\":\"read_file\",\"arguments\":[\"bad\"]}")
        } else if p.contains("CASE_BAD_SCHEMA") {
            wrap_nonce(p, "{\"name\":\"read_file\",\"arguments\":{\"wrong\":1}}")
        } else {
            "ok".into()
        };
        ScriptReply::ok(vec![
            Step::Frame(text_frame(&out, Some(3), None)),
            Step::Frame(done_frame()),
        ])
    });
    let (addr, captured) = spawn_upstream(script).await;
    let tmp = TempDir::new("tool-canon");
    let (gw, key) = make_gw(
        tmp.path(),
        addr,
        PoolPolicy::default(),
        &json!({ "timeoutMs": 15000 }),
        accounts(1),
        EnvSnapshot::default(),
    );

    // Multi-turn history + inner fence canonicalization
    let (st, txt) = send_post(
        &gw,
        "/v1/chat/completions",
        &key,
        &json!({
            "model": "gemini-neon",
            "tools": [read_file_tool()],
            "messages": [
                { "role": "user", "content": "First step" },
                {
                    "role": "assistant",
                    "content": "",
                    "tool_calls": [{ "id": "call_1", "type": "function", "function": { "name": "read_file", "arguments": "{\"path\":\"a.txt\"}" } }]
                },
                { "role": "tool", "tool_call_id": "call_1", "content": "contents" },
                { "role": "user", "content": "CASE_INNER_FENCE" }
            ]
        }),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{txt}");
    let first_prompt = captured.lock().unwrap()[0].prompt.clone();
    assert!(
        first_prompt.contains("[Tool Protocol Reminder:"),
        "prompt must include tail nonce reminder"
    );
    assert!(
        !first_prompt.contains("[Prior markdown tool_call fence requests"),
        "history must not prime legacy markdown fence wording"
    );

    for (tag, expected_path) in [
        ("CASE_STRING_ARGS", "Cargo.toml"),
        ("CASE_NEWLINE_COMMA", "line1\nline2"),
        ("CASE_EOF_UNCLOSED", "Cargo.toml"),
    ] {
        let (s, t) = send_post(
            &gw,
            "/v1/chat/completions",
            &key,
            &chat_tool_req(tag, false),
        )
        .await;
        assert_eq!(s, StatusCode::OK, "{tag}: {t}");
        let j: Value = serde_json::from_str(&t).unwrap();
        let args_s = j["choices"][0]["message"]["tool_calls"][0]["function"]["arguments"]
            .as_str()
            .unwrap();
        let args: Value = serde_json::from_str(args_s).unwrap();
        assert_eq!(args["path"], json!(expected_path), "{tag}");
    }

    // Security invariant 1: static fence spoof never executes
    let (s_sp, t_sp) = send_post(
        &gw,
        "/v1/chat/completions",
        &key,
        &chat_tool_req("CASE_SPOOF_STATIC", false),
    )
    .await;
    assert_eq!(s_sp, StatusCode::OK, "{t_sp}");
    let j_sp: Value = serde_json::from_str(&t_sp).unwrap();
    assert!(j_sp["choices"][0]["message"].get("tool_calls").is_none());

    // Security invariant 2: array arguments rejected with typed tool_protocol_reason
    let (s_arr, t_arr) = send_post(
        &gw,
        "/v1/chat/completions",
        &key,
        &chat_tool_req("CASE_ARRAY_ARGS", false),
    )
    .await;
    assert_eq!(s_arr, StatusCode::BAD_GATEWAY, "{t_arr}");
    let j_arr: Value = serde_json::from_str(&t_arr).unwrap();
    assert_eq!(j_arr["error"]["code"], json!("MALFORMED_TOOL_CALL"));
    assert_eq!(
        j_arr["error"]["tool_protocol_reason"],
        json!("non_object_arguments")
    );

    // Security invariant 3: schema mismatch rejected
    let (s_sch, t_sch) = send_post(
        &gw,
        "/v1/chat/completions",
        &key,
        &chat_tool_req("CASE_BAD_SCHEMA", false),
    )
    .await;
    assert_eq!(s_sch, StatusCode::BAD_GATEWAY, "{t_sch}");
    let j_sch: Value = serde_json::from_str(&t_sch).unwrap();
    assert_eq!(
        j_sch["error"]["code"],
        json!("TOOL_ARGUMENT_SCHEMA_MISMATCH")
    );
    assert_eq!(
        j_sch["error"]["tool_protocol_reason"],
        json!("schema_mismatch")
    );
}

#[tokio::test]
async fn streaming_and_unary_malformed_tool_call_corrective_recovery() {
    let attempts = Arc::new(AtomicUsize::new(0));
    let att_srv = Arc::clone(&attempts);
    let script: ScriptFn = Arc::new(move |req| {
        if req.prompt.contains("ALWAYS_BROKEN") {
            let txt = wrap_nonce(&req.prompt, "{not valid json");
            return ScriptReply::ok(vec![
                Step::Frame(text_frame(&txt, Some(3), None)),
                Step::Frame(done_frame()),
            ]);
        }
        let n = att_srv.fetch_add(1, Ordering::SeqCst);
        let txt = if n & 1 == 0 {
            wrap_nonce(&req.prompt, "{not valid json")
        } else {
            assert!(
                req.prompt.contains("[Tool Protocol Correction]")
                    && req.prompt.contains("MALFORMED_TOOL_CALL"),
                "retry prompt must include corrective guidance: {}",
                req.prompt
            );
            wrap_nonce(
                &req.prompt,
                "{\"name\":\"read_file\",\"arguments\":{\"path\":\"Cargo.toml\"}}",
            )
        };
        ScriptReply::ok(vec![
            Step::Frame(text_frame(&txt, Some(3), None)),
            Step::Frame(done_frame()),
        ])
    });
    let (addr, captured) = spawn_upstream(script).await;
    let tmp = TempDir::new("tool-recover");
    // Default policy: allow_automatic_recovery is FALSE!
    let (gw, key) = make_gw(
        tmp.path(),
        addr,
        PoolPolicy {
            allow_failover: true,
            allow_automatic_recovery: false,
            ..Default::default()
        },
        &json!({ "timeoutMs": 15000 }),
        accounts(1),
        EnvSnapshot::default(),
    );

    // 1. Streaming Chat recovery
    let (chat_stream_st, chat_stream_body) = send_post(
        &gw,
        "/v1/chat/completions",
        &key,
        &chat_tool_req("RECOVER_STREAM_CHAT", true),
    )
    .await;
    assert_eq!(chat_stream_st, StatusCode::OK, "{chat_stream_body}");
    assert!(
        chat_stream_body.contains("\"name\":\"read_file\""),
        "{chat_stream_body}"
    );
    assert!(
        !chat_stream_body.contains("MALFORMED_TOOL_CALL"),
        "{chat_stream_body}"
    );

    // 2. Non-streaming Chat recovery
    let (chat_unary_st, chat_unary_body) = send_post(
        &gw,
        "/v1/chat/completions",
        &key,
        &chat_tool_req("RECOVER_UNARY_CHAT", false),
    )
    .await;
    assert_eq!(chat_unary_st, StatusCode::OK, "{chat_unary_body}");
    let ju: Value = serde_json::from_str(&chat_unary_body).unwrap();
    assert_eq!(
        ju["choices"][0]["message"]["tool_calls"][0]["function"]["name"],
        json!("read_file")
    );

    // 3. Streaming Responses recovery
    let (resp_st, resp_body) = send_post(&gw, "/v1/responses", &key, &json!({
        "model": "gemini-neon", "stream": true, "input": "RECOVER_STREAM_RESP",
        "tools": [{ "type": "function", "name": "read_file", "parameters": { "type": "object", "properties": { "path": { "type": "string" } }, "required": ["path"] } }]
    })).await;
    assert_eq!(resp_st, StatusCode::OK, "{resp_body}");
    assert!(
        resp_body.contains("response.function_call_arguments.done"),
        "{resp_body}"
    );

    // 4. Streaming Anthropic recovery
    let (anth_st, anth_body) = send_post(&gw, "/v1/messages", &key, &json!({
        "model": "gemini-neon", "max_tokens": 256, "stream": true,
        "tools": [{ "name": "read_file", "description": "read", "input_schema": { "type": "object", "properties": { "path": { "type": "string" } }, "required": ["path"] } }],
        "messages": [{ "role": "user", "content": "RECOVER_STREAM_ANTH" }]
    })).await;
    assert_eq!(anth_st, StatusCode::OK, "{anth_body}");
    assert!(anth_body.contains("\"type\":\"tool_use\""), "{anth_body}");

    // 5. Streaming Vertex recovery
    let (vtx_st, vtx_body) = send_post(&gw, "/v1beta/models/gemini-neon:streamGenerateContent?alt=sse", &key, &json!({
        "contents": [{ "role": "user", "parts": [{ "text": "RECOVER_STREAM_VTX" }] }],
        "tools": [{ "functionDeclarations": [{ "name": "read_file", "parameters": { "type": "object", "properties": { "path": { "type": "string" } }, "required": ["path"] } }] }]
    })).await;
    assert_eq!(vtx_st, StatusCode::OK, "{vtx_body}");
    assert!(vtx_body.contains("\"functionCall\""), "{vtx_body}");

    // 6. Persistent broken output: bounded to 3 attempts (1 + 2 retries), non-null accountId, protocol error category
    let before_count = captured.lock().unwrap().len();
    let (st_fail, txt_fail) = send_post(
        &gw,
        "/v1/chat/completions",
        &key,
        &chat_tool_req("ALWAYS_BROKEN", false),
    )
    .await;
    assert_eq!(st_fail, StatusCode::BAD_GATEWAY, "{txt_fail}");
    let jf: Value = serde_json::from_str(&txt_fail).unwrap();
    assert_eq!(jf["error"]["code"], json!("MALFORMED_TOOL_CALL"));
    assert_eq!(jf["error"]["tool_protocol_reason"], json!("invalid_json"));
    assert_eq!(captured.lock().unwrap().len() - before_count, 3);

    let ov = admin_overview(&gw).await;
    let failed_req = ov["requests"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["errorCode"] == json!("MALFORMED_TOOL_CALL"))
        .expect("MALFORMED_TOOL_CALL recorded in overview");
    assert_eq!(failed_req["accountId"], json!("acct_1"));
    assert!(
        ov["modelTelemetry"]["byModel"]["gemini-neon"]["errorCategories"]["protocol"]
            .as_u64()
            .unwrap_or(0)
            >= 1,
        "MALFORMED_TOOL_CALL must classify under protocol: {ov}"
    );
}

#[tokio::test]
async fn active_stream_outlives_initial_timeout_and_sends_ceiling_grpc_timeout() {
    let script: ScriptFn = Arc::new(|req| {
        if req.prompt.contains("STALLED_HB") {
            let mut steps = Vec::new();
            for _ in 0..10 {
                steps.push(Step::Frame(heartbeat_frame()));
                steps.push(Step::Wait(250));
            }
            steps.push(Step::Frame(text_frame("too late", Some(3), None)));
            steps.push(Step::Frame(done_frame()));
            return ScriptReply::ok(steps);
        }
        ScriptReply::ok(vec![
            Step::Frame(thought_frame("Thinking 1", None)),
            Step::Wait(400),
            Step::Frame(thought_frame("Thinking 1. Thinking 2", None)),
            Step::Wait(400),
            Step::Frame(text_frame("Hello ", Some(3), None)),
            Step::Wait(400),
            Step::Frame(text_frame("Hello world", Some(3), None)),
            Step::Wait(400),
            Step::Frame(text_frame("Hello world!", Some(3), None)),
            Step::Frame(done_frame()),
        ])
    });
    let (addr, captured) = spawn_upstream(script).await;
    let tmp = TempDir::new("active-progress");
    // No GATEWAY_GENERATE_TIMEOUTS override; timeoutMs = 1200ms
    let (gw, key) = make_gw(
        tmp.path(),
        addr,
        PoolPolicy::default(),
        &json!({ "timeoutMs": 1200 }),
        accounts(1),
        EnvSnapshot::default(),
    );

    let cases: [(&str, Value); 4] = [
        (
            "/v1/chat/completions",
            chat_req("gemini-neon", "LONG_ACTIVE", true),
        ),
        (
            "/v1/responses",
            json!({ "model": "gemini-neon", "stream": true, "input": "LONG_ACTIVE" }),
        ),
        ("/v1/messages", msg_req("LONG_ACTIVE", true)),
        (
            "/v1beta/models/gemini-neon:streamGenerateContent?alt=sse",
            vtx_req("LONG_ACTIVE"),
        ),
    ];
    for (uri, body) in &cases {
        let (st, txt) = send_post(&gw, uri, &key, body).await;
        assert_eq!(st, StatusCode::OK, "{uri}: {txt}");
        assert!(txt.contains("Hello"), "{uri}: {txt}");
        assert!(txt.contains("world") && txt.contains('!'), "{uri}: {txt}");
        assert!(!txt.contains("NATIVE_TURN_TIMEOUT"), "{uri}: {txt}");
    }

    // Verify grpc-timeout header on streaming requests uses ceiling (>= 1_800_000m), not 1200m
    let caps = captured.lock().unwrap().clone();
    assert!(caps.len() >= 4);
    for c in &caps {
        let gt = c.grpc_timeout.as_deref().expect("grpc-timeout header");
        let ms: u64 = gt.trim_end_matches('m').parse().unwrap();
        assert!(
            ms >= 1_800_000,
            "streaming grpc-timeout must use long ceiling, got {gt}"
        );
    }

    // Stalled heartbeat-only stream must still time out promptly under timeoutMs=1200ms
    let t0 = Instant::now();
    let (st_hb, txt_hb) = send_post(
        &gw,
        "/v1/chat/completions",
        &key,
        &json!({ "model": "gemini-neon", "stream": true, "messages": [{ "role": "user", "content": "STALLED_HB" }] }),
    )
    .await;
    assert_eq!(st_hb, StatusCode::OK);
    assert!(t0.elapsed() < Duration::from_millis(2_200));
    assert!(txt_hb.contains("NATIVE_TURN_TIMEOUT"), "{txt_hb}");
}

#[tokio::test]
async fn downgraded_thought_fails_over_cleanly_with_active_keepalives() {
    let script: ScriptFn = Arc::new(|req| {
        if req.token == "tok_1" {
            return ScriptReply::ok(vec![
                Step::Frame(thought_frame("Secret downgraded thought", Some(8))),
                Step::Frame(done_frame()),
            ]);
        }
        let mut r = ScriptReply::ok(vec![
            Step::Frame(text_frame("Recovered from acct 2", Some(3), None)),
            Step::Frame(done_frame()),
        ]);
        r.initial_delay_ms = 350;
        r
    });
    let (addr, _) = spawn_upstream(script).await;
    let tmp = TempDir::new("dg-thought-fo");
    let (gw, key) = make_gw(
        tmp.path(),
        addr,
        PoolPolicy {
            allow_failover: true,
            allow_quota_failover: true,
            ..Default::default()
        },
        &json!({ "timeoutMs": 10000 }),
        accounts(2),
        EnvSnapshot::from_pairs([("GATEWAY_SSE_KEEPALIVE_MS", "100")]),
    );

    let (st, txt) = send_post(
        &gw,
        "/v1/chat/completions",
        &key,
        &json!({
            "model": "gemini-neon",
            "stream": true,
            "messages": [{ "role": "user", "content": "hello" }]
        }),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{txt}");
    assert!(txt.contains("Recovered from acct 2"), "{txt}");
    assert!(
        !txt.contains("Secret downgraded thought"),
        "downgraded thought must not leak before failover: {txt}"
    );
    assert!(
        txt.contains(": keepalive"),
        "keepalives must fire during failover open delay: {txt}"
    );
}

#[tokio::test]
async fn responses_reasoning_deltas_and_vertex_prelude_keepalive() {
    let script: ScriptFn = Arc::new(|_| {
        ScriptReply::ok(vec![
            Step::Frame(thought_frame("Step A.", None)),
            Step::Frame(thought_frame("Step A. Step B.", None)),
            Step::Frame(text_frame("Final answer.", Some(3), None)),
            Step::Frame(done_frame()),
        ])
    });
    let (addr, _) = spawn_upstream(script).await;
    let tmp = TempDir::new("resp-think-vtx");
    let (gw, key) = make_gw(
        tmp.path(),
        addr,
        PoolPolicy::default(),
        &json!({ "timeoutMs": 10000 }),
        accounts(1),
        EnvSnapshot::default(),
    );

    // 1. /v1/responses streaming emits reasoning summary deltas + done with monotonic sequence_number
    let (st_r, txt_r) = send_post(
        &gw,
        "/v1/responses",
        &key,
        &json!({ "model": "gemini-neon", "stream": true, "input": "Explain" }),
    )
    .await;
    assert_eq!(st_r, StatusCode::OK, "{txt_r}");
    assert!(
        txt_r.contains("event: response.reasoning_summary_text.delta"),
        "{txt_r}"
    );
    assert!(
        txt_r.contains("event: response.reasoning_summary_text.done"),
        "{txt_r}"
    );
    assert!(
        txt_r.contains("Step A.") && txt_r.contains("Step B."),
        "{txt_r}"
    );
    assert!(txt_r.contains("event: response.completed"), "{txt_r}");
    let seqs: Vec<u64> = txt_r
        .lines()
        .filter_map(|l| l.strip_prefix("data: "))
        .filter_map(|d| serde_json::from_str::<Value>(d).ok())
        .filter_map(|v| v.get("sequence_number").and_then(Value::as_u64))
        .collect();
    assert!(seqs.len() >= 5);
    for pair in seqs.windows(2) {
        assert_eq!(pair[1], pair[0] + 1, "monotonic sequence_number: {seqs:?}");
    }

    // 2. Vertex SSE begins with : keepalive prelude
    let (st_v, txt_v) = send_post(
        &gw,
        "/v1beta/models/gemini-neon:streamGenerateContent?alt=sse",
        &key,
        &json!({ "contents": [{ "role": "user", "parts": [{ "text": "Hi" }] }] }),
    )
    .await;
    assert_eq!(st_v, StatusCode::OK, "{txt_v}");
    assert!(
        txt_v.starts_with(": keepalive\n\n"),
        "vertex SSE should start with keepalive prelude: {txt_v}"
    );
}

#[tokio::test]
async fn error_telemetry_parity_strict_trailers_anthropic_types_and_sse_send_timeout() {
    let script: ScriptFn = Arc::new(|req| {
        if req.prompt.contains("FAIL_503") {
            return ScriptReply::http_err(503);
        }
        if req.prompt.contains("FAIL_429_TRAILER") {
            let mut r = ScriptReply::ok(vec![Step::Frame(done_frame())]);
            r.trailer_status = "8".into();
            return r;
        }
        if req.prompt.contains("BOGUS_TRAILER") {
            let mut r = ScriptReply::ok(vec![
                Step::Frame(text_frame("partial", Some(3), None)),
                Step::Frame(done_frame()),
            ]);
            r.trailer_status = "bogus".into();
            return r;
        }
        if req.prompt.contains("FLOOD_SSE") {
            let mut steps = Vec::new();
            let mut acc = String::new();
            for i in 0..50 {
                let _ = write!(acc, "chunk-{i:02}-padding-data ");
                steps.push(Step::Frame(text_frame(&acc, Some(3), None)));
            }
            steps.push(Step::Frame(done_frame()));
            return ScriptReply::ok(steps);
        }
        ScriptReply::ok(vec![
            Step::Frame(text_frame("ok", Some(3), None)),
            Step::Frame(done_frame()),
        ])
    });
    let (addr, _) = spawn_upstream(script).await;
    let tmp = TempDir::new("err-parity");
    let (gw, key) = make_gw(
        tmp.path(),
        addr,
        PoolPolicy {
            allow_failover: false,
            ..Default::default()
        },
        &json!({ "timeoutMs": 10000 }),
        accounts(1),
        EnvSnapshot::from_pairs([("GATEWAY_SSE_SEND_TIMEOUT_MS", "100")]),
    );

    // 1. Non-streaming 503 across OpenAI, Anthropic, Vertex, MCP -> all record non-null accountId
    let _ = send_post(
        &gw,
        "/v1/chat/completions",
        &key,
        &chat_req("gemini-neon", "FAIL_503", false),
    )
    .await;
    let _ = send_post(&gw, "/v1/messages", &key, &msg_req("FAIL_503", false)).await;
    let _ = send_post(
        &gw,
        "/v1beta/models/gemini-neon:generateContent",
        &key,
        &vtx_req("FAIL_503"),
    )
    .await;
    let _ = send_post(&gw, "/mcp", &key, &json!({
        "jsonrpc": "2.0", "id": 1, "method": "tools/call",
        "params": { "name": "ask_gemini", "arguments": { "prompt": "FAIL_503", "model": "gemini-neon" } }
    })).await;

    // 2. Pre-stream 503 on OpenAI (with @think=high suffix to verify canonical model), Anthropic, Vertex
    let _ = send_post(
        &gw,
        "/v1/chat/completions",
        &key,
        &chat_req("gemini-neon@think=high", "FAIL_503", true),
    )
    .await;
    let _ = send_post(&gw, "/v1/messages", &key, &msg_req("FAIL_503", true)).await;
    let _ = send_post(
        &gw,
        "/v1beta/models/gemini-neon:streamGenerateContent?alt=sse",
        &key,
        &vtx_req("FAIL_503"),
    )
    .await;

    // 3. Corrupt grpc-status trailer fails with 502 NATIVE_INVALID_STATUS (streaming & unary)
    let (bogus_unary_st, bogus_unary_body) = send_post(
        &gw,
        "/v1/chat/completions",
        &key,
        &chat_req("gemini-neon", "BOGUS_TRAILER", false),
    )
    .await;
    assert_eq!(
        bogus_unary_st,
        StatusCode::BAD_GATEWAY,
        "{bogus_unary_body}"
    );
    assert!(
        bogus_unary_body.contains("NATIVE_INVALID_STATUS"),
        "{bogus_unary_body}"
    );
    let (bogus_stream_st, bogus_stream_body) = send_post(
        &gw,
        "/v1/chat/completions",
        &key,
        &chat_req("gemini-neon", "BOGUS_TRAILER", true),
    )
    .await;
    assert_eq!(bogus_stream_st, StatusCode::OK, "{bogus_stream_body}");
    assert!(
        bogus_stream_body.contains("NATIVE_INVALID_STATUS"),
        "{bogus_stream_body}"
    );

    // 4. Anthropic SSE in-stream 429 uses rate_limit_error (not api_error)
    let (st_a429, txt_a429) = send_post(
        &gw,
        "/v1/messages",
        &key,
        &msg_req("FAIL_429_TRAILER", true),
    )
    .await;
    assert_eq!(st_a429, StatusCode::OK, "{txt_a429}");
    assert!(
        txt_a429.contains("\"type\":\"rate_limit_error\""),
        "Anthropic SSE 429 must use rate_limit_error: {txt_a429}"
    );

    // 5. Slow-consumer SSE backpressure records 504 SSE_SEND_TIMEOUT (not 499 CLIENT_DISCONNECTED)
    let stalled_resp = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/chat/completions")
                .header("Host", HOST)
                .header("Authorization", format!("Bearer {key}"))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "model": "gemini-neon",
                        "stream": true,
                        "messages": [{ "role": "user", "content": "FLOOD_SSE" }]
                    })
                    .to_string(),
                ))
                .unwrap(),
            LO,
        )
        .await;
    assert_eq!(stalled_resp.status(), StatusCode::OK);
    // Poll overview with deadline until SSE_SEND_TIMEOUT is recorded
    let deadline = Instant::now() + Duration::from_secs(3);
    let mut found_send_timeout = false;
    while Instant::now() < deadline {
        let ov = admin_overview(&gw).await;
        if ov["requests"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r["errorCode"] == json!("SSE_SEND_TIMEOUT") && r["status"] == json!(504))
        {
            found_send_timeout = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(40)).await;
    }
    drop(stalled_resp);
    assert!(
        found_send_timeout,
        "expected 504 SSE_SEND_TIMEOUT telemetry"
    );

    let ov = admin_overview(&gw).await;
    let reqs = ov["requests"].as_array().unwrap();
    // Every recorded failure in this test executed against acct_1 and must carry accountId + canonical model
    for r in reqs {
        assert_eq!(r["accountId"], json!("acct_1"), "missing accountId: {r}");
        assert_eq!(r["model"], json!("gemini-neon"), "unmapped model: {r}");
    }
    assert!(
        reqs.iter()
            .any(|r| r["path"] == json!("/v1beta/models/gemini-neon:generateContent"))
    );
    assert!(
        reqs.iter()
            .any(|r| r["path"] == json!("/v1beta/models/gemini-neon:streamGenerateContent"))
    );
    assert!(reqs.iter().any(|r| r["path"] == json!("/v1/messages")));
    assert!(reqs.iter().any(|r| r["path"] == json!("/mcp")));
}

fn rejected_quota_frame(text: &str) -> Vec<u8> {
    let display = length_delimited(1, text.as_bytes()).unwrap();
    let mut model = length_delimited(1, b"rc_rejected_quota").unwrap();
    model.extend_from_slice(&length_delimited(2, &display).unwrap());
    let mut client = length_delimited(1, &model).unwrap();
    client.extend_from_slice(&varint_field(31, 6).unwrap());
    let mut budget_item = Vec::new();
    budget_item.push((7 << 3) | 5);
    budget_item.extend_from_slice(&0.0_f32.to_le_bytes());
    budget_item.push((8 << 3) | 5);
    budget_item.extend_from_slice(&2400.0_f32.to_le_bytes());
    let f20 = length_delimited(1, &budget_item).unwrap();
    client.extend_from_slice(&length_delimited(20, &f20).unwrap());
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
        + 3_600;
    let ts = varint_field(1, secs).unwrap();
    let mut f33_4 = varint_field(1, 1).unwrap();
    f33_4.extend_from_slice(&length_delimited(2, &ts).unwrap());
    let f33 = length_delimited(4, &f33_4).unwrap();
    client.extend_from_slice(&length_delimited(33, &f33).unwrap());
    let outer = length_delimited(1003, &length_delimited(1, &client).unwrap()).unwrap();
    encode_grpc_frame(&outer).unwrap()
}

#[tokio::test]
async fn rejected_quota_unary_persists_passive_quota_and_skips_head_ewma() {
    let script: ScriptFn = Arc::new(|_| {
        ScriptReply::ok(vec![
            Step::Frame(rejected_quota_frame("rejected downgrade")),
            Step::Frame(done_frame()),
        ])
    });
    let (addr, _) = spawn_upstream(script).await;
    let tmp = TempDir::new("quota-unary-persist");
    let (gw, key) = make_gw(
        tmp.path(),
        addr,
        PoolPolicy::default(),
        &json!({}),
        accounts(1),
        EnvSnapshot::default(),
    );
    let (st, body) = send_post(
        &gw,
        "/v1/chat/completions",
        &key,
        &chat_req("gemini-neon", "quota rejection", false),
    )
    .await;
    assert_eq!(st, StatusCode::TOO_MANY_REQUESTS, "{body}");
    let ov = admin_overview(&gw).await;
    let req = &ov["requests"][0];
    assert_eq!(req["errorCode"], "NATIVE_QUOTA_EXHAUSTED");
    assert_eq!(req["status"], 429);
    assert!(
        req["timings"]["totalMs"].is_number(),
        "early error must attach timings: {req}"
    );
    assert!(req["timings"]["attempts"][0]["outcome"].is_string());
    assert_eq!(ov["accounts"][0]["quota"]["refills"][0]["featureMode"], 1);
    assert!(ov["accounts"][0]["ewmaHeadMs"].is_null());
    gw.shutdown();
    let disk: Value = serde_json::from_str(
        &std::fs::read_to_string(tmp.path().join("state/state.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(disk["accounts"][0]["quota"]["refills"][0]["featureMode"], 1);
}

#[tokio::test]
async fn rejected_quota_streaming_persists_passive_quota() {
    let script: ScriptFn = Arc::new(|_| {
        ScriptReply::ok(vec![
            Step::Frame(rejected_quota_frame("rejected downgrade")),
            Step::Frame(done_frame()),
        ])
    });
    let (addr, _) = spawn_upstream(script).await;
    let tmp = TempDir::new("quota-stream-persist");
    let (gw, key) = make_gw(
        tmp.path(),
        addr,
        PoolPolicy::default(),
        &json!({}),
        accounts(1),
        EnvSnapshot::default(),
    );
    let (st, body) = send_post(
        &gw,
        "/v1/chat/completions",
        &key,
        &chat_req("gemini-neon", "stream quota rejection", true),
    )
    .await;
    assert!(
        st == StatusCode::OK || st == StatusCode::TOO_MANY_REQUESTS,
        "unexpected streaming rejection status {st}: {body}"
    );
    let ov = admin_overview(&gw).await;
    assert_eq!(ov["accounts"][0]["quota"]["refills"][0]["featureMode"], 1);
    assert!(ov["accounts"][0]["ewmaHeadMs"].is_null());
}

#[tokio::test]
async fn failover_timings_mark_failed_attempt_and_keep_winner_ttft() {
    let script: ScriptFn = Arc::new(|req| {
        if req.token == "tok_1" {
            let mut reply = ScriptReply::ok(vec![
                Step::Wait(80),
                Step::Frame(text_frame("downgraded", Some(6), Some(6))),
                Step::Frame(done_frame()),
            ]);
            reply.trailer_status = "0".into();
            reply
        } else {
            let mut reply = ScriptReply::ok(vec![
                Step::Wait(20),
                Step::Frame(text_frame("winner", Some(3), None)),
                Step::Frame(done_frame()),
            ]);
            reply.trailer_status = "0".into();
            reply
        }
    });
    let (addr, _) = spawn_upstream(script).await;
    let tmp = TempDir::new("failover-timings");
    let (gw, key) = make_gw(
        tmp.path(),
        addr,
        PoolPolicy {
            allow_failover: true,
            allow_quota_failover: true,
            ..Default::default()
        },
        &json!({ "timeoutMs": 15000 }),
        accounts(2),
        EnvSnapshot::default(),
    );
    let (st, body) = send_post(
        &gw,
        "/v1/chat/completions",
        &key,
        &chat_req("gemini-neon", "failover timings", false),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{body}");
    assert!(body.contains("winner"), "{body}");
    let ov = admin_overview(&gw).await;
    let timings = &ov["requests"][0]["timings"];
    let attempts = timings["attempts"].as_array().unwrap();
    assert!(attempts.len() >= 2, "{timings}");
    assert_eq!(attempts[0]["outcome"], "failover");
    assert_eq!(attempts[1]["outcome"], "ok");
    let winner_text_ms = attempts[1]["startedAtMs"].as_u64().unwrap()
        + attempts[1]["firstVerifiedTextMs"].as_u64().unwrap();
    assert_eq!(timings["firstVerifiedTextMs"], json!(winner_text_ms));
    assert!(winner_text_ms > attempts[1]["firstVerifiedTextMs"].as_u64().unwrap());
    assert_ne!(
        attempts[0]["firstVerifiedTextMs"],
        attempts[1]["firstVerifiedTextMs"]
    );
    let a1 = ov["accounts"]
        .as_array()
        .unwrap()
        .iter()
        .find(|a| a["id"] == "acct_1")
        .unwrap();
    let a2 = ov["accounts"]
        .as_array()
        .unwrap()
        .iter()
        .find(|a| a["id"] == "acct_2")
        .unwrap();
    assert!(
        a1["ewmaHeadMs"].is_null(),
        "rejected acct_1 recorded EWMA: {a1}"
    );
    assert!(
        a2["ewmaHeadMs"].is_number(),
        "accepted acct_2 EWMA missing: {a2}"
    );
}

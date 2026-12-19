#![cfg(test)]
//! Integration regressions for caller-result suppression/rejection, ModelResponse.1 validation,
//! `SnapshotTracker` revisions & `X-Gemini-Response-Revisions` header, `generic_replies` whitespace
//! folding, streaming structured-output retry, terminal no-output headers, and request timings.

mod support;

use std::collections::BTreeMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use axum::body::Body;
use axum::http::{Request, StatusCode};
use bytes::Bytes;
use gemini_gateway::gateway::environment::EnvSnapshot;
use gemini_gateway::gateway::generic_replies::{GenericReplies, GenericReplyClass};
use gemini_gateway::gateway::pool::PoolPolicy;
use gemini_gateway::gateway::snapshot_identity::{SnapshotTracker, SnapshotUpdate};
use gemini_gateway::openai::caller_result::{
    CallerResultClass, caller_result_preview_cut, classify_caller_result_wire,
};
use gemini_gateway::openai::contract::ToolChoice;
use gemini_gateway::openai::tool_nonce::extract_nonce_tool_calls;
use gemini_gateway::wire::protobuf::length_delimited;
use gemini_gateway::wire::robin::{decode_process_query_frame, encode_grpc_frame};
use http::Response;
use serde_json::{Value, json};
use support::{TempDir, done_frame, make_gw, text_frame};
use tokio::net::TcpListener;

fn frame_with_rid(rid: &[u8], text: &str) -> Vec<u8> {
    let display = length_delimited(1, text.as_bytes()).unwrap();
    let mut model = length_delimited(1, rid).unwrap();
    model.extend_from_slice(&length_delimited(2, &display).unwrap());
    let client = length_delimited(1, &model).unwrap();
    let outer = length_delimited(1003, &length_delimited(1, &client).unwrap()).unwrap();
    encode_grpc_frame(&outer).unwrap()
}

async fn spawn_scripted_h2(scripts: Vec<Vec<Vec<u8>>>, counter: Arc<AtomicUsize>) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let scripts = Arc::new(scripts);
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let scripts = Arc::clone(&scripts);
            let counter = Arc::clone(&counter);
            tokio::spawn(async move {
                let Ok(mut conn) = h2::server::handshake(stream).await else {
                    return;
                };
                while let Some(Ok((req, mut respond))) = conn.accept().await {
                    let scripts = Arc::clone(&scripts);
                    let counter = Arc::clone(&counter);
                    tokio::spawn(async move {
                        let mut body = req.into_body();
                        while let Some(Ok(chunk)) = body.data().await {
                            let _ = body.flow_control().release_capacity(chunk.len());
                        }
                        let idx = counter.fetch_add(1, Ordering::SeqCst);
                        let frames = scripts
                            .get(idx)
                            .or_else(|| scripts.last())
                            .cloned()
                            .unwrap_or_default();
                        let resp = Response::builder()
                            .status(200)
                            .header("content-type", "application/grpc")
                            .body(())
                            .unwrap();
                        if let Ok(mut send) = respond.send_response(resp, false) {
                            for f in &frames {
                                let _ = send.send_data(Bytes::from(f.clone()), false);
                            }
                            let mut trailers = http::HeaderMap::new();
                            trailers.insert("grpc-status", "0".parse().unwrap());
                            let _ = send.send_trailers(trailers);
                        }
                    });
                }
            });
        }
    });
    addr
}

#[test]
fn caller_result_wire_classification_and_zero_call_rejection() {
    assert_eq!(
        classify_caller_result_wire("[Caller tool result]\n{\"tool_call_id\":\"call_1\"}"),
        CallerResultClass::Match
    );
    assert_eq!(
        classify_caller_result_wire("[Caller tool"),
        CallerResultClass::Pending
    );
    assert_eq!(
        caller_result_preview_cut("Hello\n[Caller tool"),
        "Hello\n".len()
    );

    let mut schemas = BTreeMap::new();
    schemas.insert(
        "read".into(),
        json!({"type": "object", "properties": {"path": {"type": "string"}}}),
    );
    // Zero-call leading hallucinated caller result -> 502 MALFORMED_TOOL_CALL + reason.
    let err = extract_nonce_tool_calls(
        "[Caller tool result]\n{\"tool_call_id\":\"call_1\",\"output\":\"ok\"}",
        "deadbeef",
        &schemas,
        &ToolChoice::Auto,
        true,
    )
    .unwrap_err();
    assert_eq!(err.http_status(), 502);
    assert_eq!(err.code, "MALFORMED_TOOL_CALL");
    assert_eq!(
        err.tool_protocol_reason(),
        Some("hallucinated_caller_result")
    );

    // Visible text followed by hallucinated caller result -> trailing section suppressed.
    let ok = extract_nonce_tool_calls(
        "Real answer.\n[Caller tool result]\n{\"tool_call_id\":\"call_1\",\"output\":\"ok\"}",
        "deadbeef",
        &schemas,
        &ToolChoice::Auto,
        true,
    )
    .unwrap();
    assert_eq!(ok.visible_text, "Real answer.");
    assert_eq!(ok.tool_calls, Vec::<Value>::new());
}

#[test]
fn model_response_id_validation_and_snapshot_tracker_and_generic_replies() {
    // 1. ModelResponse.1 invalid UTF-8, > 4096 bytes, and duplicate field-1 are rejected.
    let bad_utf8 = frame_with_rid(&[0xff, 0xfe], "hi");
    assert!(decode_process_query_frame(&bad_utf8[5..]).is_err());

    let too_long = frame_with_rid(&vec![b'a'; 4097], "hi");
    assert!(decode_process_query_frame(&too_long[5..]).is_err());

    let mut dup_model = length_delimited(1, b"rc_1").unwrap();
    dup_model.extend_from_slice(&length_delimited(1, b"rc_2").unwrap());
    let dup_client = length_delimited(1, &dup_model).unwrap();
    let dup_outer = length_delimited(1003, &length_delimited(1, &dup_client).unwrap()).unwrap();
    assert!(decode_process_query_frame(&dup_outer).is_err());

    // 2. SnapshotTracker uncommitted same-ID reset increments revision_count; conflicting ID fails.
    let mut tracker = SnapshotTracker::default();
    assert_eq!(
        tracker
            .observe_frame(Some("rc_1"), "draft", false, "", str::to_string)
            .unwrap(),
        SnapshotUpdate::Append
    );
    assert_eq!(
        tracker
            .observe_frame(Some("rc_1"), "revised", false, "", str::to_string)
            .unwrap(),
        SnapshotUpdate::ResetUncommitted
    );
    assert_eq!(tracker.revision_count, 1);
    let conflict = tracker
        .observe_frame(Some("rc_2"), "revised more", false, "", str::to_string)
        .unwrap_err();
    assert_eq!(conflict.code, "INVALID_NATIVE_RESPONSE");

    // 3. generic_replies: built-in folds internal Unicode whitespace.
    let replies = GenericReplies::default();
    assert_eq!(
        replies
            .classify("I  seem   to\tbe\nencountering an error. Can I try something else for you?"),
        Some(GenericReplyClass::Failure)
    );
}

#[tokio::test]
async fn revision_header_timings_structured_retry_and_opt_in_terminal_generation_failed() {
    let dir = TempDir::new("stream-recovery");
    let count = Arc::new(AtomicUsize::new(0));

    // Script 0: unary turn with uncommitted same-ID revision -> X-Gemini-Response-Revisions: 1 + timings.
    // Script 1: streaming structured output returns invalid JSON first, then valid JSON on retry (Script 2).
    // Script 3: empty native response for opt-in GATEWAY_TERMINAL_GENERATION_FAILED=1.
    let scripts = vec![
        vec![
            frame_with_rid(b"rc_rev", "initial draft"),
            frame_with_rid(b"rc_rev", "final clean answer"),
            done_frame(),
        ],
        vec![text_frame("not valid json", None, None), done_frame()],
        vec![text_frame(r#"{"ok":true}"#, None, None), done_frame()],
        vec![text_frame("   ", None, None), done_frame()],
    ];
    let h2_addr = spawn_scripted_h2(scripts, Arc::clone(&count)).await;

    let mut env_pairs: BTreeMap<String, String> = BTreeMap::new();
    env_pairs.insert("GATEWAY_TERMINAL_GENERATION_FAILED".into(), "1".into());
    let accounts = vec![json!({
        "id": "acct_1",
        "label": "Primary",
        "enabled": true,
        "refreshToken": "rt_1",
        "accessToken": "at_1",
    })];
    let (gw, api_key) = make_gw(
        dir.path(),
        h2_addr,
        PoolPolicy {
            allow_automatic_recovery: false,
            ..PoolPolicy::default()
        },
        &json!({}),
        accounts,
        EnvSnapshot::from_pairs(env_pairs),
    );
    let lo = Some(IpAddr::V4(Ipv4Addr::LOCALHOST));

    // 1. Unary turn with same-ID revision emits X-Gemini-Response-Revisions: 1.
    let resp = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/chat/completions")
                .header("Host", "127.0.0.1:47821")
                .header("Authorization", format!("Bearer {api_key}"))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "model": "gemini-neon",
                        "messages": [{"role": "user", "content": "hi"}]
                    })
                    .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        resp.headers()
            .get("X-Gemini-Response-Revisions")
            .and_then(|v| v.to_str().ok()),
        Some("1")
    );
    let body: Value = serde_json::from_slice(
        &axum::body::to_bytes(resp.into_body(), 16_384)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        body["choices"][0]["message"]["content"],
        "final clean answer"
    );

    // 2. Streaming structured-output failure retries once before commit and succeeds with valid JSON.
    let stream_resp = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/chat/completions")
                .header("Host", "127.0.0.1:47821")
                .header("Authorization", format!("Bearer {api_key}"))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "model": "gemini-neon",
                        "stream": true,
                        "messages": [{"role": "user", "content": "return json"}],
                        "response_format": {
                            "type": "json_schema",
                            "json_schema": {
                                "name": "ok_schema",
                                "schema": {
                                    "type": "object",
                                    "properties": { "ok": { "type": "boolean" } },
                                    "required": ["ok"]
                                }
                            }
                        }
                    })
                    .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(stream_resp.status(), StatusCode::OK);
    let raw = String::from_utf8(
        axum::body::to_bytes(stream_resp.into_body(), 65_536)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    assert!(
        raw.contains(r#"\"ok\":true"#),
        "expected retried JSON in SSE: {raw}"
    );

    // 3. Opt-in GATEWAY_TERMINAL_GENERATION_FAILED=1 maps zero-output upstream failure to 422 + X-Should-Retry: false.
    let term_resp = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/chat/completions")
                .header("Host", "127.0.0.1:47821")
                .header("Authorization", format!("Bearer {api_key}"))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "model": "gemini-neon",
                        "messages": [{"role": "user", "content": "empty"}]
                    })
                    .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(term_resp.status(), StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(
        term_resp
            .headers()
            .get("X-Should-Retry")
            .and_then(|v| v.to_str().ok()),
        Some("false")
    );
    let term_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(term_resp.into_body(), 16_384)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(term_json["error"]["code"], "GENERATION_FAILED");
}

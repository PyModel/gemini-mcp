#![cfg(test)]
//! Regression tests for `NATIVE_STREAM_CLOSED_EARLY` transport retry, H2 pool eviction,
//! thinking-phase recovery, late-close salvage, mid-stream prose continuation & partial delivery,
//! and embedded Admin UI modal close + recovery guidance.

mod support;

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::body::Body;
use bytes::Bytes;
use gemini_gateway::gateway::environment::EnvSnapshot;
use gemini_gateway::gateway::http::GatewayApp;
use gemini_gateway::gateway::pool::PoolPolicy;
use gemini_gateway::wire::protobuf::{length_delimited, varint_field};
use gemini_gateway::wire::robin::encode_grpc_frame;
use http::{HeaderMap, HeaderValue, Request};
use serde_json::{Value, json};
use support::{TempDir, done_frame, make_gw, text_frame};
use tokio::net::TcpListener;
use tokio::sync::oneshot;

enum ScriptAction {
    /// Send 200 headers + frames, flush, then drop the TCP/H2 connection abruptly (no trailers).
    SendAndDropConn(Vec<Vec<u8>>),
    /// Send 200 headers + frames + `grpc-status: 0` trailers.
    SendAndComplete(Vec<Vec<u8>>),
}

type ScriptFn = Arc<dyn Fn(usize, usize, &[u8]) -> ScriptAction + Send + Sync>;

async fn spawn_transport_h2(script: ScriptFn) -> (SocketAddr, Arc<AtomicUsize>, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let conn_count = Arc::new(AtomicUsize::new(0));
    let req_count = Arc::new(AtomicUsize::new(0));
    let cc = Arc::clone(&conn_count);
    let rc = Arc::clone(&req_count);
    tokio::spawn(async move {
        loop {
            let Ok((sock, _)) = listener.accept().await else {
                break;
            };
            let conn_id = cc.fetch_add(1, Ordering::SeqCst);
            let script = Arc::clone(&script);
            let rc = Arc::clone(&rc);
            tokio::spawn(async move {
                let Ok(mut conn) = h2::server::handshake(sock).await else {
                    return;
                };
                let (kill_tx, mut kill_rx) = oneshot::channel::<()>();
                let kill_tx = Arc::new(Mutex::new(Some(kill_tx)));
                loop {
                    tokio::select! {
                        _ = &mut kill_rx => {
                            drop(conn);
                            return;
                        }
                        accepted = conn.accept() => {
                            let Some(Ok((req, mut respond))) = accepted else {
                                return;
                            };
                            let req_idx = rc.fetch_add(1, Ordering::SeqCst);
                            let script = Arc::clone(&script);
                            let kill_tx = Arc::clone(&kill_tx);
                            tokio::spawn(async move {
                                let mut body = req.into_body();
                                let mut req_bytes = Vec::new();
                                while let Some(Ok(chunk)) = body.data().await {
                                    let _ = body.flow_control().release_capacity(chunk.len());
                                    req_bytes.extend_from_slice(&chunk);
                                }
                                let action = script(req_idx, conn_id, &req_bytes);
                                let resp = http::Response::builder()
                                    .status(200)
                                    .header("content-type", "application/grpc")
                                    .body(())
                                    .unwrap();
                                let Ok(mut send) = respond.send_response(resp, false) else {
                                    return;
                                };
                                match action {
                                    ScriptAction::SendAndDropConn(frames) => {
                                        for frame in frames {
                                            if send.send_data(Bytes::from(frame), false).is_err() {
                                                break;
                                            }
                                        }
                                        tokio::time::sleep(Duration::from_millis(35)).await;
                                        if let Some(tx) = kill_tx.lock().unwrap().take() {
                                            let _ = tx.send(());
                                        }
                                    }
                                    ScriptAction::SendAndComplete(frames) => {
                                        for frame in frames {
                                            if send.send_data(Bytes::from(frame), false).is_err() {
                                                return;
                                            }
                                        }
                                        let mut trailers = HeaderMap::new();
                                        trailers
                                            .insert("grpc-status", HeaderValue::from_static("0"));
                                        let _ = send.send_trailers(trailers);
                                    }
                                }
                            });
                        }
                    }
                }
            });
        }
    });
    (addr, conn_count, req_count)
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

fn thought_frame(thought: &str, mode_cat: u64) -> Vec<u8> {
    let mut model = length_delimited(1, b"rc_th").unwrap();
    model.extend_from_slice(&length_delimited(37, thought.as_bytes()).unwrap());
    let mut client = length_delimited(1, &model).unwrap();
    client.extend_from_slice(&varint_field(41, mode_cat).unwrap());
    let outer = length_delimited(1003, &length_delimited(1, &client).unwrap()).unwrap();
    encode_grpc_frame(&outer).unwrap()
}

fn candidate_finished_frame(text: &str, mode_cat: u64) -> Vec<u8> {
    let display = length_delimited(1, text.as_bytes()).unwrap();
    let mut model = length_delimited(1, b"rc_fin").unwrap();
    model.extend_from_slice(&length_delimited(2, &display).unwrap());
    model.extend_from_slice(&varint_field(19, 2).unwrap());
    let mut client = length_delimited(1, &model).unwrap();
    client.extend_from_slice(&length_delimited(30, b"Generated by Gemini Neon").unwrap());
    client.extend_from_slice(&varint_field(41, mode_cat).unwrap());
    let outer = length_delimited(1003, &length_delimited(1, &client).unwrap()).unwrap();
    encode_grpc_frame(&outer).unwrap()
}

async fn post_raw(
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
    (status, headers, String::from_utf8_lossy(&bytes).to_string())
}

async fn get_text(gw: &GatewayApp, uri: &str) -> (u16, String) {
    let req = Request::builder()
        .method("GET")
        .uri(uri)
        .header("Host", "127.0.0.1:47821")
        .body(Body::empty())
        .unwrap();
    let resp = gw
        .handle_with_remote(req, Some(IpAddr::V4(Ipv4Addr::LOCALHOST)))
        .await;
    let status = resp.status().as_u16();
    let bytes = axum::body::to_bytes(resp.into_body(), 4 * 1024 * 1024)
        .await
        .unwrap();
    (status, String::from_utf8_lossy(&bytes).to_string())
}

fn parse_sse_chat(raw: &str) -> (String, String, Option<String>, bool, bool) {
    let mut content = String::new();
    let mut reasoning = String::new();
    let mut finish_reason = None;
    let mut saw_done = false;
    let mut saw_error = false;
    for line in raw.lines() {
        let Some(data) = line.strip_prefix("data: ") else {
            continue;
        };
        if data == "[DONE]" {
            saw_done = true;
            continue;
        }
        let Ok(v) = serde_json::from_str::<Value>(data) else {
            continue;
        };
        if v.get("error").is_some_and(|e| !e.is_null()) {
            saw_error = true;
        }
        if let Some(ch) = v.pointer("/choices/0") {
            if let Some(c) = ch.pointer("/delta/content").and_then(Value::as_str) {
                content.push_str(c);
            }
            if let Some(r) = ch
                .pointer("/delta/reasoning_content")
                .and_then(Value::as_str)
            {
                reasoning.push_str(r);
            }
            if let Some(fr) = ch.get("finish_reason").and_then(Value::as_str) {
                finish_reason = Some(fr.to_string());
            }
        }
    }
    (content, reasoning, finish_reason, saw_done, saw_error)
}

#[tokio::test]
async fn single_account_unary_retries_native_stream_closed_early_on_fresh_h2_conn() {
    let dir = TempDir::new("tr-unary");
    let seen_conns = Arc::new(Mutex::new(Vec::<usize>::new()));
    let sc = Arc::clone(&seen_conns);

    let (addr, _conns, reqs) = spawn_transport_h2(Arc::new(move |req_idx, conn_id, _body| {
        sc.lock().unwrap().push(conn_id);
        if req_idx == 0 {
            ScriptAction::SendAndDropConn(vec![])
        } else {
            ScriptAction::SendAndComplete(vec![
                text_frame("Recovered unary answer.", Some(3), None),
                done_frame(),
            ])
        }
    }))
    .await;

    let (gw, api_key) = make_gw(
        dir.path(),
        addr,
        PoolPolicy::default(),
        &json!({ "timeoutMs": 15000 }),
        single_account("solo", "tok_solo"),
        EnvSnapshot::default(),
    );

    let (status, _, raw) = post_raw(
        &gw,
        &api_key,
        "/v1/chat/completions",
        &json!({
            "model": "gemini-neon",
            "messages": [{ "role": "user", "content": "Say ok" }]
        }),
    )
    .await;

    assert_eq!(status, 200, "unexpected body: {raw}");
    let body: Value = serde_json::from_str(&raw).unwrap();
    assert_eq!(
        body["choices"][0]["message"]["content"],
        json!("Recovered unary answer.")
    );
    assert_eq!(reqs.load(Ordering::SeqCst), 2);
    let conns = seen_conns.lock().unwrap().clone();
    assert_eq!(conns.len(), 2);
    assert_ne!(conns[0], conns[1], "retry must dial a fresh H2 connection");
    let persisted = gemini_gateway::gateway::state::StateStore::open(
        &dir.path().join("state"),
        None,
        gemini_gateway::gateway::state::OpenMode::CreateIfMissing,
    )
    .unwrap();
    let cd = persisted.data.accounts[0]["cooldownUntil"]
        .as_u64()
        .unwrap_or(0);
    assert_eq!(cd, 0, "transient retry must not cool down the account");
}

#[tokio::test]
async fn single_account_streaming_retries_closed_early_during_thinking_without_duplicate_thoughts()
{
    let dir = TempDir::new("tr-thinking");
    let seen_conns = Arc::new(Mutex::new(Vec::<usize>::new()));
    let sc = Arc::clone(&seen_conns);

    let (addr, _conns, reqs) = spawn_transport_h2(Arc::new(move |req_idx, conn_id, _body| {
        sc.lock().unwrap().push(conn_id);
        if req_idx == 0 {
            ScriptAction::SendAndDropConn(vec![thought_frame("Planning step 1...", 3)])
        } else {
            ScriptAction::SendAndComplete(vec![
                thought_frame("Planning step 1...", 3),
                text_frame("Final recovered answer.", Some(3), None),
                done_frame(),
            ])
        }
    }))
    .await;

    let (gw, api_key) = make_gw(
        dir.path(),
        addr,
        PoolPolicy::default(),
        &json!({ "timeoutMs": 15000 }),
        single_account("solo", "tok_solo"),
        EnvSnapshot::default(),
    );

    let (status, _, raw) = post_raw(
        &gw,
        &api_key,
        "/v1/chat/completions",
        &json!({
            "model": "gemini-neon",
            "stream": true,
            "messages": [{ "role": "user", "content": "Think then answer" }]
        }),
    )
    .await;

    assert_eq!(status, 200);
    let (content, reasoning, finish_reason, saw_done, saw_error) = parse_sse_chat(&raw);
    assert!(!saw_error, "stream emitted error: {raw}");
    assert!(saw_done, "missing [DONE]: {raw}");
    assert_eq!(finish_reason.as_deref(), Some("stop"));
    assert_eq!(content, "Final recovered answer.");
    assert_eq!(
        reasoning.matches("Planning step 1...").count(),
        1,
        "reasoning duplicated across retry: {reasoning:?}"
    );
    assert_eq!(reqs.load(Ordering::SeqCst), 2);
    let conns = seen_conns.lock().unwrap().clone();
    assert_ne!(conns[0], conns[1]);
}

#[tokio::test]
async fn late_stream_closed_early_after_candidate_finished_salvages_completed_answer() {
    let dir = TempDir::new("tr-salvage");
    let (addr, _conns, reqs) = spawn_transport_h2(Arc::new(move |_req_idx, _conn_id, _body| {
        ScriptAction::SendAndDropConn(vec![candidate_finished_frame(
            "Salvaged finished reply.",
            3,
        )])
    }))
    .await;

    let (gw, api_key) = make_gw(
        dir.path(),
        addr,
        PoolPolicy::default(),
        &json!({ "timeoutMs": 15000 }),
        single_account("solo", "tok_solo"),
        EnvSnapshot::default(),
    );

    let (u_status, _, u_raw) = post_raw(
        &gw,
        &api_key,
        "/v1/chat/completions",
        &json!({
            "model": "gemini-neon",
            "messages": [{ "role": "user", "content": "Answer once" }]
        }),
    )
    .await;
    assert_eq!(u_status, 200, "unary failed: {u_raw}");
    let u_body: Value = serde_json::from_str(&u_raw).unwrap();
    assert_eq!(
        u_body["choices"][0]["message"]["content"],
        json!("Salvaged finished reply.")
    );
    assert_eq!(reqs.load(Ordering::SeqCst), 1);

    let (s_status, _, s_raw) = post_raw(
        &gw,
        &api_key,
        "/v1/chat/completions",
        &json!({
            "model": "gemini-neon",
            "stream": true,
            "messages": [{ "role": "user", "content": "Answer once stream" }]
        }),
    )
    .await;
    assert_eq!(s_status, 200);
    let (content, _, finish_reason, saw_done, saw_error) = parse_sse_chat(&s_raw);
    assert!(!saw_error, "stream emitted error: {s_raw}");
    assert!(saw_done);
    assert_eq!(finish_reason.as_deref(), Some("stop"));
    assert_eq!(content, "Salvaged finished reply.");
    assert_eq!(reqs.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn midstream_closed_early_after_prose_continues_seamlessly_and_strips_overlap() {
    let dir = TempDir::new("tr-continue");
    let second_req_body = Arc::new(Mutex::new(String::new()));
    let srb = Arc::clone(&second_req_body);
    let part1 = format!(
        "{} Part one of the analysis is complete. Next we inspect the pool.",
        "Alpha detail sentence. ".repeat(100)
    );
    let p1 = part1.clone();

    let (addr, _conns, reqs) = spawn_transport_h2(Arc::new(move |req_idx, _conn_id, body| {
        if req_idx == 0 {
            ScriptAction::SendAndDropConn(vec![text_frame(&p1, Some(3), None)])
        } else {
            *srb.lock().unwrap() = String::from_utf8_lossy(body).to_string();
            ScriptAction::SendAndComplete(vec![
                text_frame(
                    "Next we inspect the pool. Part two finishes cleanly.",
                    Some(3),
                    None,
                ),
                done_frame(),
            ])
        }
    }))
    .await;

    let (gw, api_key) = make_gw(
        dir.path(),
        addr,
        PoolPolicy::default(),
        &json!({ "timeoutMs": 15000 }),
        single_account("solo", "tok_solo"),
        EnvSnapshot::default(),
    );

    let (status, _, raw) = post_raw(
        &gw,
        &api_key,
        "/v1/chat/completions",
        &json!({
            "model": "gemini-neon",
            "stream": true,
            "messages": [{ "role": "user", "content": "Analyze the pool" }]
        }),
    )
    .await;

    assert_eq!(status, 200);
    let (content, _, finish_reason, saw_done, saw_error) = parse_sse_chat(&raw);
    assert!(!saw_error, "stream emitted error: {raw}");
    assert!(saw_done);
    assert_eq!(finish_reason.as_deref(), Some("stop"));
    assert_eq!(reqs.load(Ordering::SeqCst), 2);
    assert!(
        second_req_body
            .lock()
            .unwrap()
            .contains("Next we inspect the pool."),
        "continuation prompt must include emitted tail"
    );
    assert_eq!(content, format!("{part1} Part two finishes cleanly."));
}

#[tokio::test]
async fn midstream_closed_early_exhausted_delivers_incomplete_partial_above_threshold() {
    let dir = TempDir::new("tr-partial");
    let big_prose = "Detailed streaming paragraph content for partial recovery check. ".repeat(40);
    assert!(big_prose.len() >= 2_200);
    let bp = big_prose.clone();

    let (addr, _conns, reqs) = spawn_transport_h2(Arc::new(move |req_idx, _conn_id, _body| {
        if req_idx == 0 {
            ScriptAction::SendAndDropConn(vec![text_frame(&bp, Some(3), None)])
        } else {
            ScriptAction::SendAndDropConn(vec![])
        }
    }))
    .await;

    let (gw, api_key) = make_gw(
        dir.path(),
        addr,
        PoolPolicy::default(),
        &json!({ "timeoutMs": 15000 }),
        single_account("solo", "tok_solo"),
        EnvSnapshot::default(),
    );

    let (status, _, raw) = post_raw(
        &gw,
        &api_key,
        "/v1/chat/completions",
        &json!({
            "model": "gemini-neon",
            "stream": true,
            "messages": [{ "role": "user", "content": "Write a long report" }]
        }),
    )
    .await;

    assert_eq!(status, 200);
    let (content, _, _finish_reason, saw_done, saw_error) = parse_sse_chat(&raw);
    assert!(
        !saw_error,
        "exhausted large stream must not emit error: {raw}"
    );
    assert!(
        !saw_done,
        "A-022: incomplete Chat Completions stream must omit [DONE]: {raw}"
    );
    assert!(
        raw.contains("\"incomplete\":true"),
        "expected incomplete marker in stream: {raw}"
    );
    assert_eq!(content, big_prose);
    assert_eq!(reqs.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn embedded_admin_ui_modal_close_and_transport_recovery_guidance() {
    let dir = TempDir::new("tr-admin-ui");
    let (addr, _, _) = spawn_transport_h2(Arc::new(|_, _, _| {
        ScriptAction::SendAndComplete(vec![done_frame()])
    }))
    .await;
    let (gw, _) = make_gw(
        dir.path(),
        addr,
        PoolPolicy::default(),
        &json!({}),
        single_account("solo", "tok_solo"),
        EnvSnapshot::default(),
    );

    let (js_status, js) = get_text(&gw, "/admin/app.js").await;
    assert_eq!(js_status, 200);
    assert!(
        js.contains("dialog-close"),
        "missing top-right dialog-close button"
    );
    assert!(
        js.contains("dialog-body"),
        "missing scrollable dialog-body container"
    );
    assert!(
        js.contains("pointerdown") && js.contains("action-dialog"),
        "missing backdrop click dismissal on action-dialog"
    );
    for code in [
        "NATIVE_STREAM_CLOSED_EARLY",
        "NATIVE_STREAM_RESET",
        "NATIVE_TURN_TIMEOUT",
        "MODEL_DOWNGRADE_REJECTED",
        "MALFORMED_TOOL_CALL",
    ] {
        assert!(
            js.contains(code),
            "missing requestRecovery guidance for {code}"
        );
    }

    let (css_status, css) = get_text(&gw, "/admin/styles.css").await;
    assert_eq!(css_status, 200);
    assert!(css.contains(".dialog-header"), "missing .dialog-header CSS");
    assert!(css.contains(".dialog-close"), "missing .dialog-close CSS");
    assert!(css.contains(".dialog-body"), "missing .dialog-body CSS");
    assert!(
        css.contains("dialog[open]") && css.contains("display: flex"),
        "missing dialog[open] flex layout CSS"
    );
    assert!(
        css.contains("scrollbar-width: thin"),
        "missing thin scrollbar CSS for dialog-body"
    );
    assert!(
        css.contains("dialog > form"),
        "missing dialog > form layout rule"
    );
    let bare_dialog = css
        .split("dialog {")
        .nth(1)
        .and_then(|s| s.split('}').next())
        .unwrap_or("");
    assert!(
        !bare_dialog.contains("display: flex"),
        "bare dialog {{}} must not set display: flex (breaks dialog:not([open]))"
    );
}

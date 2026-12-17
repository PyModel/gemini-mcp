#![cfg(test)]

//! Thinking controls asserted on the native upstream wire level (`ClientGenerate.48`):
//! - `@think=<level>` model suffix on Chat (JSON and SSE), Responses, Anthropic, Vertex and MCP
//! - the suffix beating body controls, effort alias suffixes and Claude alias defaults
//! - `defaultThinkingLevel` applied only to requests without any thinking control
//! - `extendedThinkingEnabled = false` forcing level 0 and hiding reasoning output
//! - settings PATCH validation for both settings

mod support;

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::{Arc, Mutex};

use axum::body::Body;
use axum::http::{HeaderMap, HeaderValue, Request, Response, StatusCode};
use bytes::Bytes;
use gemini_gateway::gateway::environment::EnvSnapshot;
use gemini_gateway::gateway::http::GatewayApp;
use gemini_gateway::gateway::pool::PoolPolicy;
use gemini_gateway::wire::protobuf::{FieldRequirement, length_delimited, singular};
use gemini_gateway::wire::robin::{decode_grpc_frames, decode_scalar_field, encode_grpc_frame};
use serde_json::{Value, json};
use support::{TempDir, done_frame, make_gw, text_frame};
use tokio::net::TcpListener;

const HOST: &str = "127.0.0.1:47821";
const THOUGHT: &str = "Private chain of thought";
const REPLY: &str = "Thinking reply OK";

/// Native thinking levels (`ClientGenerate.48`) of every turn the mock upstream received.
#[derive(Clone, Default)]
struct SeenLevels(Arc<Mutex<Vec<u64>>>);

impl SeenLevels {
    fn last(&self) -> u64 {
        *self
            .0
            .lock()
            .unwrap()
            .last()
            .expect("no upstream turn recorded")
    }
    fn count(&self) -> usize {
        self.0.lock().unwrap().len()
    }
}

/// Decodes `(thinking_level, mode_category)` from a captured `ProcessQuery` request body.
fn native_turn_levels(raw: &[u8]) -> Option<(u64, u64)> {
    let mut buf = raw.to_vec();
    let frames = decode_grpc_frames(&mut buf).ok()?;
    let initial = singular(frames.first()?, 1000, FieldRequirement::Required).ok()??;
    let generate = singular(initial, 1001, FieldRequirement::Required).ok()??;
    let template = singular(generate, 1, FieldRequirement::Required).ok()??;
    let level = decode_scalar_field(template, 48).ok()??;
    let mode = decode_scalar_field(template, 47).ok()??;
    Some((level, mode))
}

fn thought_frame(thought: &str) -> Vec<u8> {
    let mut model = length_delimited(1, b"resp_thinking").unwrap();
    let th_msg = length_delimited(1, thought.as_bytes()).unwrap();
    model.extend_from_slice(&length_delimited(37, &th_msg).unwrap());
    let client = length_delimited(1, &model).unwrap();
    let outer = length_delimited(1003, &length_delimited(1, &client).unwrap()).unwrap();
    encode_grpc_frame(&outer).unwrap()
}

/// Loopback HTTP/2 upstream: records each turn's native level and replies with one thought
/// frame, one text frame echoing the requested mode category, and a done marker.
async fn spawn_upstream() -> (SocketAddr, SeenLevels) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let seen = SeenLevels::default();
    let seen_srv = seen.clone();
    tokio::spawn(async move {
        while let Ok((tcp, _)) = listener.accept().await {
            let seen_conn = seen_srv.clone();
            tokio::spawn(async move {
                let Ok(mut conn) = h2::server::handshake(tcp).await else {
                    return;
                };
                while let Some(Ok((req, mut respond))) = conn.accept().await {
                    let seen_req = seen_conn.clone();
                    tokio::spawn(async move {
                        let mut body = req.into_body();
                        let mut raw = Vec::new();
                        while let Some(Ok(c)) = body.data().await {
                            let _ = body.flow_control().release_capacity(c.len());
                            raw.extend_from_slice(&c);
                        }
                        let mode = native_turn_levels(&raw).map(|(level, mode)| {
                            seen_req.0.lock().unwrap().push(level);
                            mode
                        });
                        let resp = Response::builder()
                            .status(200)
                            .header("content-type", "application/grpc")
                            .body(())
                            .unwrap();
                        let Ok(mut send) = respond.send_response(resp, false) else {
                            return;
                        };
                        let mut payload = thought_frame(THOUGHT);
                        payload.extend_from_slice(&text_frame(REPLY, mode, None));
                        payload.extend_from_slice(&done_frame());
                        let _ = send.send_data(Bytes::from(payload), false);
                        let mut trailers = HeaderMap::new();
                        trailers.insert("grpc-status", HeaderValue::from_static("0"));
                        let _ = send.send_trailers(trailers);
                    });
                }
            });
        }
    });
    (addr, seen)
}

struct Harness {
    gw: Arc<GatewayApp>,
    key: String,
    seen: SeenLevels,
    _tmp: TempDir,
}

async fn harness(tag: &str) -> Harness {
    let (addr, seen) = spawn_upstream().await;
    let tmp = TempDir::new(tag);
    let (gw, key) = make_gw(
        tmp.path(),
        addr,
        PoolPolicy::default(),
        &json!({}),
        vec![json!({
            "id": "acct_pro", "label": "Pro", "enabled": true, "refreshToken": "rt",
            "accessToken": "tok_pro",
            "subscription": { "source": "official", "status": "ok", "tier": "pro" }
        })],
        EnvSnapshot::default(),
    );
    Harness {
        gw,
        key,
        seen,
        _tmp: tmp,
    }
}

impl Harness {
    async fn send(&self, req: Request<Body>) -> (StatusCode, HeaderMap, String) {
        let resp = self
            .gw
            .handle_with_remote(req, Some(IpAddr::V4(Ipv4Addr::LOCALHOST)))
            .await;
        let status = resp.status();
        let headers = resp.headers().clone();
        let bytes = axum::body::to_bytes(resp.into_body(), 1 << 20)
            .await
            .unwrap();
        (status, headers, String::from_utf8(bytes.to_vec()).unwrap())
    }

    async fn post(&self, uri: &str, auth: (&str, String), body: &Value) -> (StatusCode, String) {
        let (status, _, text) = self
            .send(
                Request::builder()
                    .method("POST")
                    .uri(uri)
                    .header("Host", HOST)
                    .header(auth.0, auth.1)
                    .header("Content-Type", "application/json")
                    .body(Body::from(body.to_string()))
                    .unwrap(),
            )
            .await;
        (status, text)
    }

    async fn chat(&self, body: &Value) -> (StatusCode, String) {
        self.post("/v1/chat/completions", self.bearer(), body).await
    }

    async fn responses(&self, body: &Value) -> (StatusCode, String) {
        self.post("/v1/responses", self.bearer(), body).await
    }

    async fn anthropic(&self, body: &Value) -> (StatusCode, String) {
        let auth = ("x-api-key", self.key.clone());
        self.post("/v1/messages", auth, body).await
    }

    async fn vertex(&self, model: &str, body: &Value) -> (StatusCode, String) {
        let uri = format!("/v1beta/models/{model}:generateContent");
        let auth = ("x-goog-api-key", self.key.clone());
        self.post(&uri, auth, body).await
    }

    async fn mcp_ask(&self, arguments: &Value) -> Value {
        let rpc = json!({
            "jsonrpc": "2.0", "id": 41, "method": "tools/call",
            "params": { "name": "ask_gemini", "arguments": arguments }
        });
        let (status, text) = self.post("/mcp", self.bearer(), &rpc).await;
        assert_eq!(status, StatusCode::OK, "{text}");
        serde_json::from_str(&text).unwrap()
    }

    fn bearer(&self) -> (&'static str, String) {
        ("Authorization", format!("Bearer {}", self.key))
    }

    /// Sends a chat turn and returns the native level the upstream received for it.
    async fn chat_level(&self, body: &Value) -> u64 {
        let before = self.seen.count();
        let (status, text) = self.chat(body).await;
        assert_eq!(status, StatusCode::OK, "{body} -> {text}");
        assert_eq!(self.seen.count(), before + 1, "{body}");
        self.seen.last()
    }

    async fn admin_settings(&self, method: &str, patch: Option<&Value>) -> (StatusCode, Value) {
        let (_, session_headers, session) = self
            .send(
                Request::builder()
                    .method("GET")
                    .uri("/admin/api/session")
                    .header("Host", HOST)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await;
        let cookie = session_headers["set-cookie"]
            .to_str()
            .unwrap()
            .split(';')
            .next()
            .unwrap()
            .to_string();
        let csrf = serde_json::from_str::<Value>(&session).unwrap()["csrf"]
            .as_str()
            .unwrap()
            .to_string();
        let body = patch.map_or_else(Body::empty, |p| Body::from(p.to_string()));
        let (status, _, text) = self
            .send(
                Request::builder()
                    .method(method)
                    .uri("/admin/api/settings")
                    .header("Host", HOST)
                    .header("Origin", "http://127.0.0.1:47821")
                    .header("Cookie", cookie)
                    .header("X-CSRF-Token", csrf)
                    .header("Content-Type", "application/json")
                    .body(body)
                    .unwrap(),
            )
            .await;
        (status, serde_json::from_str(&text).unwrap())
    }

    async fn patch_settings(&self, patch: &Value) {
        let (status, body) = self.admin_settings("PATCH", Some(patch)).await;
        assert_eq!(status, StatusCode::OK, "{patch} -> {body}");
    }
}

fn user_msg() -> Value {
    json!([{ "role": "user", "content": "hi" }])
}

fn sse_data(text: &str) -> Vec<Value> {
    text.lines()
        .filter_map(|l| l.strip_prefix("data: "))
        .filter(|d| *d != "[DONE]")
        .filter_map(|d| serde_json::from_str(d).ok())
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn think_suffix_sets_native_level_on_every_protocol_and_beats_body_controls() {
    let h = harness("think-suffix").await;

    // Chat JSON: suffix sets the level and echoes its label; the model echo drops the suffix.
    let (status, text) = h
        .chat(&json!({ "model": "gemini-neon@think=low", "messages": user_msg() }))
        .await;
    assert_eq!(status, StatusCode::OK, "{text}");
    assert_eq!(h.seen.last(), 1);
    let chat: Value = serde_json::from_str(&text).unwrap();
    assert_eq!(chat["reasoning_effort"], json!("low"));
    assert_eq!(chat["model"], json!("gemini-neon"));

    // Chat SSE: the suffix beats the `-low` effort alias suffix and echoes `none`.
    let (status, text) = h
        .chat(&json!({ "model": "gemini-4-neon-low@think=off", "stream": true, "messages": user_msg() }))
        .await;
    assert_eq!(status, StatusCode::OK, "{text}");
    assert_eq!(h.seen.last(), 0);
    let chunks = sse_data(&text);
    assert!(!chunks.is_empty(), "{text}");
    assert!(
        chunks
            .iter()
            .all(|c| c["reasoning_effort"] == json!("none"))
    );

    // Responses: case-insensitive suffix beats a conflicting `reasoning.effort`.
    let (status, text) = h
        .responses(&json!({
            "model": "gemini-neon@THINK=Medium", "reasoning": { "effort": "low" }, "input": "hi"
        }))
        .await;
    assert_eq!(status, StatusCode::OK, "{text}");
    assert_eq!(h.seen.last(), 2);
    let resp: Value = serde_json::from_str(&text).unwrap();
    assert_eq!(resp["reasoning"]["effort"], json!("medium"));

    // Conflicting body controls are a 400 without a suffix and are overridden with one.
    let conflicting = json!({
        "model": "gemini-neon", "reasoning_effort": "high", "thinking_level": 0, "messages": user_msg()
    });
    let (status, text) = h.chat(&conflicting).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(text.contains("CONFLICTING_THINKING_SETTINGS"), "{text}");
    let mut with_suffix = conflicting.clone();
    with_suffix["model"] = json!("gemini-neon@think=low");
    assert_eq!(h.chat_level(&with_suffix).await, 1);
    with_suffix["model"] = json!("gemini-hydrogen@think=max");
    assert_eq!(h.chat_level(&with_suffix).await, 2);

    // Anthropic: the suffix beats `thinking: disabled` and the Haiku alias default (level 1).
    let (status, text) = h
        .anthropic(&json!({
            "model": "claude-haiku-4-5@think=xhigh", "max_tokens": 64,
            "thinking": { "type": "disabled" }, "messages": user_msg()
        }))
        .await;
    assert_eq!(status, StatusCode::OK, "{text}");
    assert_eq!(h.seen.last(), 2);
    assert_eq!(
        serde_json::from_str::<Value>(&text).unwrap()["model"],
        json!("claude-haiku-4-5")
    );

    // Vertex: the suffix in the model path beats `thinkingConfig.thinkingBudget`.
    let (status, text) = h
        .vertex(
            "gemini-hydrogen@think=minimal",
            &json!({
                "contents": [{ "role": "user", "parts": [{ "text": "hi" }] }],
                "generationConfig": { "thinkingConfig": { "thinkingBudget": 8192 } }
            }),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{text}");
    assert_eq!(h.seen.last(), 0);

    // MCP: the suffix in the tool `model` argument beats `thinking_level`.
    let reply = h
        .mcp_ask(&json!({ "prompt": "hi", "model": "gemini-neon@think=low", "thinking_level": 2 }))
        .await;
    assert!(reply.get("error").is_none(), "{reply}");
    assert_eq!(h.seen.last(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unknown_think_suffix_level_is_invalid_reasoning_effort_everywhere() {
    let h = harness("think-invalid").await;
    let model = "gemini-neon@think=turbo";
    let (status, text) = h
        .chat(&json!({ "model": model, "messages": user_msg() }))
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(text.contains("INVALID_REASONING_EFFORT"), "{text}");
    let (status, text) = h.responses(&json!({ "model": model, "input": "hi" })).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(text.contains("INVALID_REASONING_EFFORT"), "{text}");
    let (status, text) = h
        .anthropic(&json!({ "model": model, "max_tokens": 8, "messages": user_msg() }))
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(text.contains("INVALID_REASONING_EFFORT"), "{text}");
    let (status, text) = h
        .vertex(
            model,
            &json!({ "contents": [{ "parts": [{ "text": "hi" }] }] }),
        )
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(text.contains("INVALID_REASONING_EFFORT"), "{text}");
    let reply = h.mcp_ask(&json!({ "prompt": "hi", "model": model })).await;
    assert_eq!(reply["error"]["code"], json!(-32602), "{reply}");
    assert!(reply.to_string().contains("INVALID_REASONING_EFFORT"));
    assert_eq!(
        h.seen.count(),
        0,
        "invalid requests must not reach upstream"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn default_thinking_level_applies_only_without_any_thinking_control() {
    let h = harness("think-default").await;
    let (status, settings) = h.admin_settings("GET", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(settings["defaultThinkingLevel"], json!("auto"));
    assert_eq!(settings["extendedThinkingEnabled"], json!(true));

    let plain = json!({ "model": "gemini-neon", "messages": user_msg() });
    let alias = json!({ "model": "gemini-neon-high", "messages": user_msg() });
    let effort =
        json!({ "model": "gemini-neon", "reasoning_effort": "medium", "messages": user_msg() });
    // `auto` keeps today's levels.
    assert_eq!(h.chat_level(&plain).await, 2);
    assert_eq!(h.chat_level(&alias).await, 2);

    // Takes effect on the next request without a restart.
    h.patch_settings(&json!({ "defaultThinkingLevel": "low" }))
        .await;
    assert_eq!(h.chat_level(&plain).await, 1);
    let (status, text) = h
        .chat(&json!({ "model": "gemini-neon", "stream": true, "messages": user_msg() }))
        .await;
    assert_eq!(status, StatusCode::OK, "{text}");
    assert_eq!(h.seen.last(), 1);
    assert!(
        sse_data(&text)
            .iter()
            .all(|c| c.get("reasoning_effort").is_none()),
        "an operator default is not a requested effort: {text}"
    );
    assert_eq!(h.chat_level(&alias).await, 2, "effort alias suffix wins");
    assert_eq!(h.chat_level(&effort).await, 2, "body control wins");
    let (status, _) = h
        .responses(&json!({ "model": "gemini-neon", "input": "hi" }))
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(h.seen.last(), 1);
    let (status, _) = h
        .anthropic(&json!({ "model": "gemini-neon", "max_tokens": 8, "messages": user_msg() }))
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(h.seen.last(), 1);
    let (status, _) = h
        .anthropic(
            &json!({ "model": "claude-sonnet-4-5", "max_tokens": 8, "messages": user_msg() }),
        )
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(h.seen.last(), 2, "Claude alias default wins");
    let (status, _) = h
        .vertex(
            "gemini-neon",
            &json!({ "contents": [{ "parts": [{ "text": "hi" }] }] }),
        )
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(h.seen.last(), 1);
    h.mcp_ask(&json!({ "prompt": "hi" })).await;
    assert_eq!(h.seen.last(), 1);
    h.mcp_ask(&json!({ "prompt": "hi", "thinking_level": "high" }))
        .await;
    assert_eq!(h.seen.last(), 2);

    h.patch_settings(&json!({ "defaultThinkingLevel": "off" }))
        .await;
    assert_eq!(h.chat_level(&plain).await, 0);
    h.patch_settings(&json!({ "defaultThinkingLevel": "auto" }))
        .await;
    assert_eq!(h.chat_level(&plain).await, 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn extended_thinking_disabled_forces_level_zero_and_hides_reasoning() {
    let h = harness("think-master").await;
    // Enabled (default): Chat returns upstream reasoning even without a thinking control.
    let (status, text) = h
        .chat(&json!({ "model": "gemini-neon", "messages": user_msg() }))
        .await;
    assert_eq!(status, StatusCode::OK);
    let chat: Value = serde_json::from_str(&text).unwrap();
    assert_eq!(
        chat["choices"][0]["message"]["reasoning_content"],
        json!(THOUGHT)
    );

    h.patch_settings(&json!({ "extendedThinkingEnabled": false, "defaultThinkingLevel": "high" }))
        .await;
    let (status, text) = h
        .chat(
            &json!({ "model": "gemini-neon", "reasoning_effort": "high", "messages": user_msg() }),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{text}");
    assert_eq!(h.seen.last(), 0);
    let chat: Value = serde_json::from_str(&text).unwrap();
    assert_eq!(chat["choices"][0]["message"]["content"], json!(REPLY));
    assert!(!text.contains(THOUGHT), "{text}");

    let (status, text) = h
        .chat(&json!({ "model": "gemini-neon@think=high", "stream": true, "messages": user_msg() }))
        .await;
    assert_eq!(status, StatusCode::OK, "{text}");
    assert_eq!(h.seen.last(), 0);
    assert!(
        text.contains(REPLY) && !text.contains("reasoning_content"),
        "{text}"
    );
    assert!(!text.contains(THOUGHT), "{text}");

    let (status, _) = h
        .responses(&json!({ "model": "gemini-neon", "input": "hi" }))
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(h.seen.last(), 0);

    let (status, text) = h
        .anthropic(&json!({
            "model": "claude-opus-4-6", "max_tokens": 64,
            "thinking": { "type": "enabled", "budget_tokens": 8000 }, "messages": user_msg()
        }))
        .await;
    assert_eq!(status, StatusCode::OK, "{text}");
    assert_eq!(h.seen.last(), 0);
    assert!(
        !text.contains("\"thinking\"") && !text.contains(THOUGHT),
        "{text}"
    );

    let (status, text) = h
        .vertex(
            "gemini-neon",
            &json!({
                "contents": [{ "parts": [{ "text": "hi" }] }],
                "generationConfig": { "thinkingConfig": { "includeThoughts": true, "thinkingBudget": 9000 } }
            }),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{text}");
    assert_eq!(h.seen.last(), 0);
    assert!(!text.contains(THOUGHT), "{text}");

    h.mcp_ask(&json!({ "prompt": "hi", "thinking_level": 2 }))
        .await;
    assert_eq!(h.seen.last(), 0);
}

#[tokio::test]
async fn thinking_settings_patch_rejects_unknown_values() {
    let h = harness("think-settings").await;
    for patch in [
        json!({ "defaultThinkingLevel": "turbo" }),
        json!({ "defaultThinkingLevel": "AUTO" }),
        json!({ "defaultThinkingLevel": 2 }),
        json!({ "defaultThinkingLevel": null }),
        json!({ "extendedThinkingEnabled": "false" }),
        json!({ "extendedThinkingEnabled": 0 }),
    ] {
        let (status, body) = h.admin_settings("PATCH", Some(&patch)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{patch}");
        assert_eq!(body["error"]["code"], json!("INVALID_SETTINGS"), "{patch}");
    }
    for level in ["auto", "off", "low", "medium", "high"] {
        let (status, body) = h
            .admin_settings("PATCH", Some(&json!({ "defaultThinkingLevel": level })))
            .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["defaultThinkingLevel"], json!(level));
    }
    let (status, body) = h
        .admin_settings("PATCH", Some(&json!({ "extendedThinkingEnabled": false })))
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["extendedThinkingEnabled"], json!(false));
}

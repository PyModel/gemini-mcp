#![cfg(test)]

//! Upstream failures that arrive as answers or as silence:
//! - Canned generic replies (built-in failure and refusal sentences, `GATEWAY_FAILURE_REPLIES`)
//!   fail over to the next account or end as `502 UPSTREAM_GENERIC_FAILURE`, never as content.
//!   Streams hold text while it could still become one of them.
//! - `GATEWAY_GENERATE_TIMEOUTS` per-family budgets: total for whole turns, per content
//!   progress for streams, where contentless heartbeat frames do not count.

mod support;

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::http::{HeaderMap, HeaderValue, Request, Response, StatusCode};
use bytes::Bytes;
use gemini_gateway::gateway::environment::EnvSnapshot;
use gemini_gateway::gateway::http::GatewayApp;
use gemini_gateway::gateway::pool::PoolPolicy;
use gemini_gateway::wire::protobuf::{length_delimited, varint_field};
use gemini_gateway::wire::robin::encode_grpc_frame;
use serde_json::{Value, json};
use support::{TempDir, done_frame, make_gw, text_frame};
use tokio::net::TcpListener;

const FAILURE: &str = "I seem to be encountering an error. Can I try something else for you?";
const REFUSAL: &str = "I'm just a language model, so I can't help you with that.";
const HOST: &str = "127.0.0.1:47821";

/// One step of a scripted upstream answer.
enum Step {
    Frame(Vec<u8>),
    Wait(u64),
}

/// Picks the steps for one native turn from the account bearer token and the raw request.
type Script = Arc<dyn Fn(&str, &str) -> Vec<Step> + Send + Sync>;

/// A gRPC frame that decodes as a native frame without text or reasoning.
fn heartbeat() -> Vec<u8> {
    let client = length_delimited(1, &varint_field(42, 1).unwrap()).unwrap();
    encode_grpc_frame(&length_delimited(1003, &client).unwrap()).unwrap()
}

fn answer(text: &str) -> Vec<Step> {
    vec![
        Step::Frame(text_frame(text, None, None)),
        Step::Frame(done_frame()),
    ]
}

/// Cumulative text frames, one per prefix, `gap_ms` apart, then the completion frame.
fn growing(prefixes: &[&str], gap_ms: u64) -> Vec<Step> {
    let mut steps = Vec::new();
    for prefix in prefixes {
        steps.push(Step::Frame(text_frame(prefix, None, None)));
        steps.push(Step::Wait(gap_ms));
    }
    steps.push(Step::Frame(done_frame()));
    steps
}

/// Every whole-word prefix of `sentence`, ending with the sentence itself.
fn word_prefixes(sentence: &str) -> Vec<&str> {
    let mut out: Vec<&str> = sentence
        .match_indices(' ')
        .filter_map(|(at, _)| sentence.get(..at))
        .collect();
    out.push(sentence);
    out
}

/// Starts the scripted upstream and returns its address and the tokens it served, in order.
async fn spawn_upstream(script: Script) -> (SocketAddr, Arc<Mutex<Vec<String>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let served = Arc::new(Mutex::new(Vec::new()));
    let served_bg = Arc::clone(&served);
    tokio::spawn(async move {
        while let Ok((tcp, _)) = listener.accept().await {
            let script = Arc::clone(&script);
            let served = Arc::clone(&served_bg);
            tokio::spawn(async move {
                let Ok(mut conn) = h2::server::handshake(tcp).await else {
                    return;
                };
                while let Some(Ok((req, mut respond))) = conn.accept().await {
                    let script = Arc::clone(&script);
                    let served = Arc::clone(&served);
                    tokio::spawn(async move {
                        let token = req
                            .headers()
                            .get("authorization")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("")
                            .trim_start_matches("Bearer ")
                            .to_string();
                        let mut body = req.into_body();
                        let mut raw = Vec::new();
                        while let Some(Ok(c)) = body.data().await {
                            let _ = body.flow_control().release_capacity(c.len());
                            raw.extend_from_slice(&c);
                        }
                        served.lock().unwrap().push(token.clone());
                        let steps = script(&token, &String::from_utf8_lossy(&raw));
                        let resp = Response::builder()
                            .status(200)
                            .header("content-type", "application/grpc")
                            .body(())
                            .unwrap();
                        let Ok(mut send) = respond.send_response(resp, false) else {
                            return;
                        };
                        for step in steps {
                            match step {
                                Step::Frame(bytes) => {
                                    if send.send_data(Bytes::from(bytes), false).is_err() {
                                        return;
                                    }
                                }
                                Step::Wait(ms) => {
                                    tokio::time::sleep(Duration::from_millis(ms)).await;
                                }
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
    (addr, served)
}

fn accounts(count: u64) -> Vec<Value> {
    (1..=count)
        .map(|i| {
            json!({
                "id": format!("acct_{i}"), "enabled": true, "priority": i,
                "refreshToken": format!("rt_{i}"), "accessToken": format!("tok_{i}"),
            })
        })
        .collect()
}

struct Rig {
    gw: Arc<GatewayApp>,
    key: String,
    served: Arc<Mutex<Vec<String>>>,
    _tmp: TempDir,
}

async fn gateway(tag: &str, count: u64, env: &[(&str, &str)], script: Script) -> Rig {
    let (addr, served) = spawn_upstream(script).await;
    let tmp = TempDir::new(tag);
    let env = EnvSnapshot::from_pairs(env.iter().copied());
    let (gw, key) = make_gw(
        tmp.path(),
        addr,
        PoolPolicy::default(),
        &json!({}),
        accounts(count),
        env,
    );
    Rig {
        gw,
        key,
        served,
        _tmp: tmp,
    }
}

impl Rig {
    /// Sends one request and returns its status and whole body text.
    async fn send(&self, uri: &str, body: &Value) -> (StatusCode, String) {
        let credential = if uri.starts_with("/v1/messages") {
            ("x-api-key", self.key.clone())
        } else if uri.starts_with("/v1beta/") {
            ("x-goog-api-key", self.key.clone())
        } else {
            ("Authorization", format!("Bearer {}", self.key))
        };
        let resp = self
            .gw
            .handle_with_remote(
                Request::builder()
                    .method("POST")
                    .uri(uri)
                    .header("Host", HOST)
                    .header(credential.0, credential.1)
                    .header("Content-Type", "application/json")
                    .body(Body::from(body.to_string()))
                    .unwrap(),
                Some(IpAddr::V4(Ipv4Addr::LOCALHOST)),
            )
            .await;
        let status = resp.status();
        let failovers = resp
            .headers()
            .get("X-Gemini-Failover-Count")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("-")
            .to_string();
        let bytes = axum::body::to_bytes(resp.into_body(), 1 << 22)
            .await
            .unwrap();
        let text = String::from_utf8(bytes.to_vec()).unwrap();
        (status, format!("failovers={failovers}\n{text}"))
    }

    async fn overview(&self) -> Value {
        let get = |uri: &str, cookie: Option<&str>| {
            let mut req = Request::builder()
                .method("GET")
                .uri(uri)
                .header("Host", HOST);
            if let Some(c) = cookie {
                req = req.header("Cookie", c);
            }
            req.body(Body::empty()).unwrap()
        };
        let lo = Some(IpAddr::V4(Ipv4Addr::LOCALHOST));
        let session = self
            .gw
            .handle_with_remote(get("/admin/api/session", None), lo)
            .await;
        let cookie = session.headers()["set-cookie"]
            .to_str()
            .unwrap()
            .split(';')
            .next()
            .unwrap()
            .to_string();
        let resp = self
            .gw
            .handle_with_remote(get("/admin/api/overview", Some(&cookie)), lo)
            .await;
        assert_eq!(resp.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(resp.into_body(), 1 << 22)
            .await
            .unwrap();
        serde_json::from_slice(&bytes).unwrap()
    }

    fn served(&self) -> Vec<String> {
        self.served.lock().unwrap().clone()
    }
}

fn chat(model: &str, prompt: &str, stream: bool) -> Value {
    json!({ "model": model, "stream": stream, "messages": [{ "role": "user", "content": prompt }] })
}

fn responses(model: &str, prompt: &str, stream: bool) -> Value {
    json!({ "model": model, "stream": stream, "input": prompt })
}

fn messages(model: &str, prompt: &str, stream: bool) -> Value {
    json!({
        "model": model, "max_tokens": 64, "stream": stream,
        "messages": [{ "role": "user", "content": prompt }]
    })
}

fn contents(prompt: &str) -> Value {
    json!({ "contents": [{ "role": "user", "parts": [{ "text": prompt }] }] })
}

fn json_body(text: &str) -> Value {
    let (_, body) = text.split_once('\n').unwrap();
    serde_json::from_str(body).unwrap_or_else(|_| panic!("not JSON: {text}"))
}

/// SSE `data:` payloads in order, without `[DONE]`.
fn sse_data(text: &str) -> Vec<Value> {
    text.lines()
        .filter_map(|l| l.strip_prefix("data: "))
        .filter(|d| *d != "[DONE]")
        .filter_map(|d| serde_json::from_str(d).ok())
        .collect()
}

/// The visible text deltas a stream carried, per protocol, in order.
fn streamed_deltas(uri: &str, text: &str) -> Vec<String> {
    let events = sse_data(text);
    let pick = |e: &Value| -> Option<String> {
        let found = if uri.starts_with("/v1/chat") {
            e.pointer("/choices/0/delta/content")
        } else if uri.starts_with("/v1/responses") {
            (e["type"] == "response.output_text.delta")
                .then(|| e.get("delta"))
                .flatten()
        } else if uri.starts_with("/v1/messages") {
            (e["type"] == "content_block_delta")
                .then(|| e.pointer("/delta/text"))
                .flatten()
        } else {
            e.pointer("/candidates/0/content/parts/0/text")
        };
        found.and_then(Value::as_str).map(str::to_string)
    };
    events.iter().filter_map(pick).collect()
}

const STREAM_ROUTES: [&str; 4] = [
    "/v1/chat/completions",
    "/v1/responses",
    "/v1/messages",
    "/v1beta/models/gemini-neon:streamGenerateContent?alt=sse",
];

fn stream_body(uri: &str, prompt: &str) -> Value {
    if uri.starts_with("/v1/chat") {
        chat("gemini-neon", prompt, true)
    } else if uri.starts_with("/v1/responses") {
        responses("gemini-neon", prompt, true)
    } else if uri.starts_with("/v1/messages") {
        messages("gemini-neon", prompt, true)
    } else {
        contents(prompt)
    }
}

#[tokio::test]
async fn generic_failure_reply_fails_over_to_the_next_account_without_penalty() {
    let script: Script = Arc::new(|token, _| {
        if token == "tok_1" {
            answer(&format!("  {FAILURE}\n"))
        } else {
            answer("Real answer from the second account.")
        }
    });
    let g = gateway("generic-failover", 2, &[], script).await;
    let (status, text) = g
        .send("/v1/chat/completions", &chat("gemini-neon", "hi", false))
        .await;
    assert_eq!(status, StatusCode::OK, "{text}");
    assert!(text.starts_with("failovers=1\n"), "{text}");
    let reply = json_body(&text);
    assert_eq!(
        reply["choices"][0]["message"]["content"],
        "Real answer from the second account."
    );
    assert_eq!(g.served(), ["tok_1", "tok_2"]);

    let overview = g.overview().await;
    assert!(
        !overview.to_string().contains("encountering"),
        "no reply text in telemetry"
    );
    assert_eq!(
        overview["failovers"][0]["reason"],
        "UPSTREAM_GENERIC_FAILURE"
    );
    assert_eq!(
        overview["metrics"]["genericReplies"],
        json!({ "failure": 1 })
    );
    assert_eq!(
        overview["audit"],
        json!([]),
        "the bounded audit log stays free"
    );
    let first = overview["accounts"]
        .as_array()
        .unwrap()
        .iter()
        .find(|a| a["id"] == "acct_1")
        .unwrap();
    assert_ne!(first["status"], "auth_error", "{first}");
    assert!(
        first.get("cooldownUntil").is_none_or(Value::is_null),
        "{first}"
    );
    assert!(first.get("lastError").is_none_or(Value::is_null), "{first}");
}

#[tokio::test]
async fn single_account_refusal_is_a_502_in_every_protocol_format() {
    let script: Script = Arc::new(|_, _| answer(REFUSAL));
    let g = gateway("generic-refusal", 1, &[], script).await;
    let cases = [
        ("/v1/chat/completions", chat("gemini-neon", "hi", false)),
        ("/v1/responses", responses("gemini-neon", "hi", false)),
        ("/v1/messages", messages("gemini-neon", "hi", false)),
        ("/v1beta/models/gemini-neon:generateContent", contents("hi")),
    ];
    for (uri, body) in &cases {
        let (status, text) = g.send(uri, body).await;
        assert_eq!(status, StatusCode::BAD_GATEWAY, "{uri}: {text}");
        assert!(!text.contains("language model"), "{uri}: {text}");
        let reply = json_body(&text);
        if uri.starts_with("/v1/messages") {
            assert_eq!(reply["type"], "error", "{text}");
            assert_eq!(reply["error"]["type"], "api_error", "{text}");
            assert_eq!(reply["error"]["message"], "UPSTREAM_GENERIC_FAILURE");
        } else if uri.starts_with("/v1beta/") {
            assert_eq!(reply["error"]["code"], 502, "{text}");
            assert_eq!(reply["error"]["message"], "UPSTREAM_GENERIC_FAILURE");
        } else {
            assert_eq!(reply["error"]["code"], "UPSTREAM_GENERIC_FAILURE", "{text}");
        }
    }
    let ask = json!({
        "jsonrpc": "2.0", "id": 7, "method": "tools/call",
        "params": { "name": "ask_gemini", "arguments": { "prompt": "hi", "model": "gemini-neon" } }
    });
    let (status, text) = g.send("/mcp", &ask).await;
    assert_eq!(status, StatusCode::OK, "{text}");
    let rpc = json_body(&text);
    assert_eq!(rpc["result"]["isError"], true, "{text}");
    assert!(text.contains("UPSTREAM_GENERIC_FAILURE"), "{text}");
    assert!(!text.contains("language model"), "{text}");

    // A canned refusal is an upstream failure, not tool drift: no same-account drift retry.
    let mut required = chat("gemini-neon", "use the tool", false);
    required["tools"] = json!([{ "type": "function", "function": {
        "name": "lookup", "parameters": { "type": "object", "properties": {} } } }]);
    required["tool_choice"] = json!("required");
    let before = g.served().len();
    let (status, text) = g.send("/v1/chat/completions", &required).await;
    assert_eq!(status, StatusCode::BAD_GATEWAY, "{text}");
    assert_eq!(
        json_body(&text)["error"]["code"],
        "UPSTREAM_GENERIC_FAILURE"
    );
    assert_eq!(g.served().len(), before + 1, "one upstream turn");

    let metrics = g.overview().await["metrics"].clone();
    assert_eq!(
        metrics["genericReplies"],
        json!({ "refusal": 6 }),
        "{metrics}"
    );
}

#[tokio::test]
async fn operator_failure_replies_join_the_built_in_list() {
    let script: Script = Arc::new(|_, raw| {
        if raw.contains("OPERATOR") {
            answer("Service hiccup, retry later.")
        } else {
            answer("Service hiccup, retry later. Kidding, here is the answer.")
        }
    });
    let env = [(
        "GATEWAY_FAILURE_REPLIES",
        "| Service hiccup, retry later. ||",
    )];
    let g = gateway("generic-operator", 1, &env, script).await;
    let (status, text) = g
        .send(
            "/v1/chat/completions",
            &chat("gemini-neon", "OPERATOR", false),
        )
        .await;
    assert_eq!(status, StatusCode::BAD_GATEWAY, "{text}");
    assert_eq!(
        json_body(&text)["error"]["code"],
        "UPSTREAM_GENERIC_FAILURE"
    );
    let (status, text) = g
        .send("/v1/chat/completions", &chat("gemini-neon", "other", false))
        .await;
    assert_eq!(status, StatusCode::OK, "longer answers pass: {text}");
}

#[tokio::test]
async fn streamed_answer_sharing_a_prefix_is_held_then_released_unchanged() {
    let full = format!("{FAILURE} Just kidding: the answer is 42.");
    let full_bg = full.clone();
    let script: Script = Arc::new(move |_, raw| {
        if raw.contains("SHORT") {
            return growing(&["I seem", "I seem to be"], 30);
        }
        let mut prefixes = word_prefixes(FAILURE);
        prefixes.push(&full_bg);
        growing(&prefixes, 15)
    });
    let g = gateway("generic-stream-release", 1, &[], script).await;
    for uri in STREAM_ROUTES {
        let (status, text) = g.send(uri, &stream_body(uri, "LONG")).await;
        assert_eq!(status, StatusCode::OK, "{uri}: {text}");
        let deltas = streamed_deltas(uri, &text);
        assert_eq!(deltas.concat(), full, "{uri}: {text}");
        assert!(
            deltas.first().is_some_and(|d| d.len() > FAILURE.len()),
            "{uri}: the sentence prefix was held until the text diverged: {deltas:?}"
        );
        let (status, text) = g.send(uri, &stream_body(uri, "SHORT")).await;
        assert_eq!(status, StatusCode::OK, "{uri}: {text}");
        assert_eq!(
            streamed_deltas(uri, &text).concat(),
            "I seem to be",
            "{uri}: a held prefix is released when the turn ends: {text}"
        );
    }
}

#[tokio::test]
async fn stream_ending_in_the_sentence_is_an_in_stream_error_without_content() {
    let script: Script = Arc::new(|_, _| growing(&word_prefixes(FAILURE), 10));
    let g = gateway("generic-stream-error", 1, &[], script).await;
    for uri in STREAM_ROUTES {
        let (status, text) = g.send(uri, &stream_body(uri, "hi")).await;
        assert_eq!(status, StatusCode::OK, "{uri}: committed stream: {text}");
        assert!(streamed_deltas(uri, &text).is_empty(), "{uri}: {text}");
        assert!(
            !text.contains("I seem"),
            "{uri}: no held text leaks: {text}"
        );
        let events = sse_data(&text);
        let last = events.last().unwrap();
        let code_seen = if uri.starts_with("/v1/chat") {
            last["error"]["code"] == "UPSTREAM_GENERIC_FAILURE"
        } else if uri.starts_with("/v1/responses") {
            last["type"] == "response.failed"
                && last["response"]["error"]["code"] == "UPSTREAM_GENERIC_FAILURE"
        } else if uri.starts_with("/v1/messages") {
            last["type"] == "error" && last["error"]["message"] == "UPSTREAM_GENERIC_FAILURE"
        } else {
            last["error"]["code"] == 502 && last["error"]["message"] == "UPSTREAM_GENERIC_FAILURE"
        };
        assert!(code_seen, "{uri}: {text}");
    }
}

#[tokio::test]
async fn streamed_generic_failure_fails_over_before_any_content() {
    let script: Script = Arc::new(|token, _| {
        if token == "tok_1" {
            growing(&word_prefixes(FAILURE), 5)
        } else {
            answer("Second account answer.")
        }
    });
    let g = gateway("generic-stream-failover", 2, &[], script).await;
    for uri in STREAM_ROUTES {
        let (status, text) = g.send(uri, &stream_body(uri, "hi")).await;
        assert_eq!(status, StatusCode::OK, "{uri}: {text}");
        assert_eq!(
            streamed_deltas(uri, &text).concat(),
            "Second account answer.",
            "{uri}: {text}"
        );
        assert!(!text.contains("I seem"), "{uri}: {text}");
    }
    assert_eq!(g.served().len(), 8);
}

/// `pro` names Neon. `bogus` and `hydrogen=0` are ignored, so Hydrogen keeps `timeoutMs`.
const TIMEOUTS: &str = "pro=1,bogus,hydrogen=0,flash-lite=abc";

fn slow_script() -> Script {
    Arc::new(|_, raw| {
        if raw.contains("HEARTBEAT") {
            let mut steps = Vec::new();
            for _ in 0..12 {
                steps.push(Step::Frame(heartbeat()));
                steps.push(Step::Wait(200));
            }
            steps.extend(answer("Late answer."));
            steps
        } else if raw.contains("PROGRESS") {
            growing(
                &[
                    "Step one.",
                    "Step one. Two.",
                    "Step one. Two. Three.",
                    "Step one. Two. Three. Four.",
                    "Step one. Two. Three. Four. Done.",
                ],
                300,
            )
        } else {
            let mut steps = vec![Step::Wait(2_000)];
            steps.extend(answer("Slow answer."));
            steps
        }
    })
}

#[tokio::test]
async fn family_timeout_override_bounds_whole_turns_and_leaves_other_families_alone() {
    let env = [("GATEWAY_GENERATE_TIMEOUTS", TIMEOUTS)];
    let g = gateway("timeout-whole", 1, &env, slow_script()).await;
    let cases = [
        ("/v1/chat/completions", chat("gemini-neon", "slow", false)),
        ("/v1/messages", messages("gemini-neon", "slow", false)),
        (
            "/v1beta/models/gemini-neon:generateContent",
            contents("slow"),
        ),
        (
            "/v1/chat/completions",
            chat("gemini-neon", "PROGRESS", false),
        ),
    ];
    for (uri, body) in &cases {
        let started = Instant::now();
        let (status, text) = g.send(uri, body).await;
        let took = started.elapsed();
        assert_eq!(status, StatusCode::GATEWAY_TIMEOUT, "{uri}: {text}");
        assert!(took < Duration::from_millis(1_800), "{uri}: took {took:?}");
        let reply = json_body(&text);
        if uri.starts_with("/v1/messages") {
            assert_eq!(reply["error"]["message"], "NATIVE_TURN_TIMEOUT", "{text}");
        } else if uri.starts_with("/v1beta/") {
            assert_eq!(reply["error"]["status"], "DEADLINE_EXCEEDED", "{text}");
        } else {
            assert_eq!(reply["error"]["code"], "NATIVE_TURN_TIMEOUT", "{text}");
        }
    }
    let (status, text) = g
        .send(
            "/v1/chat/completions",
            &chat("gemini-hydrogen", "slow", false),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "hydrogen keeps timeoutMs: {text}");
    let accounts = g.overview().await["accounts"].clone();
    assert!(
        accounts[0].get("cooldownUntil").is_none_or(Value::is_null),
        "a timeout does not cool the account down: {accounts}"
    );
}

#[tokio::test]
async fn streaming_budget_counts_content_progress_not_heartbeats() {
    let env = [("GATEWAY_GENERATE_TIMEOUTS", TIMEOUTS)];
    let g = gateway("timeout-stream", 1, &env, slow_script()).await;
    for uri in STREAM_ROUTES {
        let started = Instant::now();
        let (status, text) = g.send(uri, &stream_body(uri, "HEARTBEAT")).await;
        let took = started.elapsed();
        assert_eq!(status, StatusCode::OK, "{uri}: {text}");
        assert!(took < Duration::from_millis(2_000), "{uri}: took {took:?}");
        assert!(streamed_deltas(uri, &text).is_empty(), "{uri}: {text}");
        assert!(text.contains("NATIVE_TURN_TIMEOUT"), "{uri}: {text}");
        if uri.starts_with("/v1beta/") {
            assert!(text.contains("DEADLINE_EXCEEDED"), "{uri}: {text}");
        }

        let (status, text) = g.send(uri, &stream_body(uri, "PROGRESS")).await;
        assert_eq!(status, StatusCode::OK, "{uri}: {text}");
        assert_eq!(
            streamed_deltas(uri, &text).concat(),
            "Step one. Two. Three. Four. Done.",
            "{uri}: each new text resets the 1 s budget over a 1.5 s turn: {text}"
        );
    }
}

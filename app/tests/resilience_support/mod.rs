#![cfg(test)]

//! Scripted loopback HTTP/2 mock upstream and HTTP/admin helpers for
//! `streaming_resilience_regressions.rs`.

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::body::Body;
use axum::http::{HeaderMap, HeaderValue, Request, Response, StatusCode};
use bytes::Bytes;
use gemini_gateway::gateway::http::GatewayApp;
use gemini_gateway::wire::protobuf::{length_delimited, varint_field};
use gemini_gateway::wire::robin::encode_grpc_frame;
use serde_json::{Value, json};
use tokio::net::TcpListener;

pub const HOST: &str = "127.0.0.1:47821";
pub const LO: Option<IpAddr> = Some(IpAddr::V4(Ipv4Addr::LOCALHOST));

pub enum Step {
    Frame(Vec<u8>),
    Wait(u64),
}

pub struct ScriptReply {
    pub status: u16,
    pub steps: Vec<Step>,
    pub trailer_status: String,
    pub initial_delay_ms: u64,
    pub grpc_status_header: Option<String>,
}

impl ScriptReply {
    pub fn ok(steps: Vec<Step>) -> Self {
        Self {
            status: 200,
            steps,
            trailer_status: "0".into(),
            initial_delay_ms: 0,
            grpc_status_header: None,
        }
    }

    pub fn http_err(status: u16) -> Self {
        Self {
            status,
            steps: Vec::new(),
            trailer_status: "0".into(),
            initial_delay_ms: 0,
            grpc_status_header: None,
        }
    }
}

#[derive(Clone, Debug)]
pub struct CapturedReq {
    pub token: String,
    pub grpc_timeout: Option<String>,
    pub prompt: String,
}

pub type ScriptFn = Arc<dyn Fn(&CapturedReq) -> ScriptReply + Send + Sync>;

pub fn heartbeat_frame() -> Vec<u8> {
    let client = length_delimited(1, &varint_field(42, 1).unwrap()).unwrap();
    encode_grpc_frame(&length_delimited(1003, &client).unwrap()).unwrap()
}

pub fn thought_frame(thought: &str, downgrade: Option<u64>) -> Vec<u8> {
    let mut model = length_delimited(1, b"rc_think").unwrap();
    let th_msg = length_delimited(1, thought.as_bytes()).unwrap();
    model.extend_from_slice(&length_delimited(37, &th_msg).unwrap());
    let mut client = length_delimited(1, &model).unwrap();
    if let Some(d) = downgrade {
        client.extend_from_slice(&varint_field(31, d).unwrap());
    }
    let outer = length_delimited(1003, &length_delimited(1, &client).unwrap()).unwrap();
    encode_grpc_frame(&outer).unwrap()
}

pub fn extract_nonce(prompt: &str) -> String {
    let (_, after) = prompt
        .split_once("<gmc_call_")
        .expect("prompt must contain tool nonce");
    let (nonce, _) = after.split_once('>').expect("nonce open tag");
    nonce.to_string()
}

pub fn wrap_nonce(prompt: &str, payload: &str) -> String {
    let n = extract_nonce(prompt);
    format!("<gmc_call_{n}>{payload}</gmc_call_{n}>")
}

pub async fn spawn_upstream(script: ScriptFn) -> (SocketAddr, Arc<Mutex<Vec<CapturedReq>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let captured = Arc::new(Mutex::new(Vec::new()));
    let cap_bg = Arc::clone(&captured);
    tokio::spawn(async move {
        while let Ok((tcp, _)) = listener.accept().await {
            let script = Arc::clone(&script);
            let cap = Arc::clone(&cap_bg);
            tokio::spawn(async move {
                let Ok(mut conn) = h2::server::handshake(tcp).await else {
                    return;
                };
                while let Some(Ok((req, mut respond))) = conn.accept().await {
                    let script = Arc::clone(&script);
                    let cap = Arc::clone(&cap);
                    tokio::spawn(async move {
                        let token = req
                            .headers()
                            .get("authorization")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("")
                            .trim_start_matches("Bearer ")
                            .to_string();
                        let grpc_timeout = req
                            .headers()
                            .get("grpc-timeout")
                            .and_then(|v| v.to_str().ok())
                            .map(str::to_string);
                        let mut body = req.into_body();
                        let mut raw = Vec::new();
                        while let Some(Ok(c)) = body.data().await {
                            let _ = body.flow_control().release_capacity(c.len());
                            raw.extend_from_slice(&c);
                        }
                        let rec = CapturedReq {
                            token,
                            grpc_timeout,
                            prompt: String::from_utf8_lossy(&raw).into_owned(),
                        };
                        cap.lock().unwrap().push(rec.clone());
                        let reply = script(&rec);
                        if reply.initial_delay_ms > 0 {
                            tokio::time::sleep(Duration::from_millis(reply.initial_delay_ms)).await;
                        }
                        if reply.status != 200 {
                            let resp = Response::builder().status(reply.status).body(()).unwrap();
                            let _ = respond.send_response(resp, true);
                            return;
                        }
                        let mut resp = Response::builder()
                            .status(200)
                            .header("content-type", "application/grpc");
                        if let Some(ref code) = reply.grpc_status_header {
                            resp = resp.header("grpc-status", code);
                        }
                        let resp = resp.body(()).unwrap();
                        let Ok(mut send) = respond.send_response(resp, false) else {
                            return;
                        };
                        for step in reply.steps {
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
                        if let Ok(val) = HeaderValue::from_str(&reply.trailer_status) {
                            trailers.insert("grpc-status", val);
                        }
                        let _ = send.send_trailers(trailers);
                    });
                }
            });
        }
    });
    (addr, captured)
}

pub fn accounts(count: u64) -> Vec<Value> {
    (1..=count)
        .map(|i| {
            json!({
                "id": format!("acct_{i}"),
                "enabled": true,
                "priority": i,
                "refreshToken": format!("rt_{i}"),
                "accessToken": format!("tok_{i}"),
            })
        })
        .collect()
}

pub fn read_file_tool() -> Value {
    json!({
        "type": "function",
        "function": {
            "name": "read_file",
            "parameters": {
                "type": "object",
                "properties": { "path": { "type": "string" } },
                "required": ["path"],
                "additionalProperties": false
            }
        }
    })
}

pub fn chat_tool_req(content: &str, stream: bool) -> Value {
    json!({
        "model": "gemini-neon",
        "stream": stream,
        "tools": [read_file_tool()],
        "messages": [{ "role": "user", "content": content }]
    })
}

pub fn chat_req(model: &str, content: &str, stream: bool) -> Value {
    json!({ "model": model, "stream": stream, "messages": [{ "role": "user", "content": content }] })
}

pub fn msg_req(content: &str, stream: bool) -> Value {
    json!({ "model": "gemini-neon", "max_tokens": 64, "stream": stream, "messages": [{ "role": "user", "content": content }] })
}

pub fn vtx_req(text: &str) -> Value {
    json!({ "contents": [{ "role": "user", "parts": [{ "text": text }] }] })
}

pub async fn send_post(
    gw: &GatewayApp,
    uri: &str,
    key: &str,
    body: &Value,
) -> (StatusCode, String) {
    let mut builder = Request::builder()
        .method("POST")
        .uri(uri)
        .header("Host", HOST)
        .header("Content-Type", "application/json");
    if uri.starts_with("/v1beta/") {
        builder = builder.header("x-goog-api-key", key);
    } else if uri.starts_with("/v1/messages") {
        builder = builder.header("x-api-key", key);
    } else {
        builder = builder.header("Authorization", format!("Bearer {key}"));
    }
    if uri == "/mcp" {
        builder = builder.header("Accept", "application/json");
    }
    let resp = gw
        .handle_with_remote(builder.body(Body::from(body.to_string())).unwrap(), LO)
        .await;
    let status = resp.status();
    let bytes = axum::body::to_bytes(resp.into_body(), 1024 * 1024)
        .await
        .unwrap();
    (status, String::from_utf8(bytes.to_vec()).unwrap())
}

pub async fn admin_overview(gw: &GatewayApp) -> Value {
    let sess = gw
        .handle_with_remote(
            Request::builder()
                .method("GET")
                .uri("/admin/api/session")
                .header("Host", HOST)
                .body(Body::empty())
                .unwrap(),
            LO,
        )
        .await;
    let cookie = sess
        .headers()
        .get("set-cookie")
        .unwrap()
        .to_str()
        .unwrap()
        .split(';')
        .next()
        .unwrap()
        .to_string();
    let ov = gw
        .handle_with_remote(
            Request::builder()
                .method("GET")
                .uri("/admin/api/overview")
                .header("Host", HOST)
                .header("Cookie", cookie)
                .body(Body::empty())
                .unwrap(),
            LO,
        )
        .await;
    let bytes = axum::body::to_bytes(ov.into_body(), 512 * 1024)
        .await
        .unwrap();
    serde_json::from_slice(&bytes).unwrap()
}

#![cfg(test)]

//! Regression tests for PR #40 review findings: unary head EWMA gating and quota persistence
//! before finalization rejection.

mod support;

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;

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

const HOST: &str = "127.0.0.1:47821";
const LO: Option<IpAddr> = Some(IpAddr::V4(Ipv4Addr::LOCALHOST));

type Script = Arc<dyn Fn(&str) -> Vec<Vec<u8>> + Send + Sync>;

async fn spawn_script(script: Script) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((tcp, _)) = listener.accept().await {
            let script = Arc::clone(&script);
            tokio::spawn(async move {
                let Ok(mut conn) = h2::server::handshake(tcp).await else {
                    return;
                };
                while let Some(Ok((req, mut respond))) = conn.accept().await {
                    let script = Arc::clone(&script);
                    tokio::spawn(async move {
                        let mut body = req.into_body();
                        let mut raw = Vec::new();
                        while let Some(Ok(chunk)) = body.data().await {
                            let _ = body.flow_control().release_capacity(chunk.len());
                            raw.extend_from_slice(&chunk);
                        }
                        let prompt = String::from_utf8_lossy(&raw).into_owned();
                        let frames = script(&prompt);
                        let resp = Response::builder()
                            .status(200)
                            .header("content-type", "application/grpc")
                            .body(())
                            .unwrap();
                        let Ok(mut send) = respond.send_response(resp, false) else {
                            return;
                        };
                        for frame in frames {
                            if send.send_data(Bytes::from(frame), false).is_err() {
                                return;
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
    addr
}

fn one_account() -> Vec<Value> {
    vec![json!({
        "id": "acct_1",
        "enabled": true,
        "priority": 1,
        "refreshToken": "rt_1",
        "accessToken": "tok_1"
    })]
}

async fn send_post(gw: &GatewayApp, key: &str, body: &Value) -> (StatusCode, String) {
    let resp = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/chat/completions")
                .header("Host", HOST)
                .header("Authorization", format!("Bearer {key}"))
                .header("Content-Type", "application/json")
                .body(Body::from(body.to_string()))
                .unwrap(),
            LO,
        )
        .await;
    let status = resp.status();
    let bytes = axum::body::to_bytes(resp.into_body(), 1 << 20)
        .await
        .unwrap();
    (status, String::from_utf8(bytes.to_vec()).unwrap())
}

async fn admin_overview(gw: &GatewayApp) -> Value {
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
    serde_json::from_slice(
        &axum::body::to_bytes(ov.into_body(), 512 * 1024)
            .await
            .unwrap(),
    )
    .unwrap()
}

fn quota_text_frame(text: &str) -> Vec<u8> {
    let display = length_delimited(1, text.as_bytes()).unwrap();
    let mut model = length_delimited(1, b"rc_quota_finalize").unwrap();
    model.extend_from_slice(&length_delimited(2, &display).unwrap());
    let mut client = length_delimited(1, &model).unwrap();
    client.extend_from_slice(&varint_field(41, 3).unwrap());
    let mut budget_item = Vec::new();
    budget_item.push((7 << 3) | 5);
    budget_item.extend_from_slice(&40.0_f32.to_le_bytes());
    budget_item.push((8 << 3) | 5);
    budget_item.extend_from_slice(&100.0_f32.to_le_bytes());
    let f20 = length_delimited(1, &budget_item).unwrap();
    client.extend_from_slice(&length_delimited(20, &f20).unwrap());
    let outer = length_delimited(1003, &length_delimited(1, &client).unwrap()).unwrap();
    encode_grpc_frame(&outer).unwrap()
}

#[tokio::test]
async fn incomplete_unary_result_does_not_record_head_ewma_but_complete_does() {
    let addr = spawn_script(Arc::new(|prompt| {
        let mut frames = vec![text_frame("valid text", Some(3), None)];
        if prompt.contains("COMPLETE") {
            frames.push(done_frame());
        }
        frames
    }))
    .await;
    let tmp = TempDir::new("incomplete-head-ewma");
    let (gw, key) = make_gw(
        tmp.path(),
        addr,
        PoolPolicy::default(),
        &json!({ "timeoutMs": 15000 }),
        one_account(),
        EnvSnapshot::default(),
    );
    let req = json!({
        "model": "gemini-neon",
        "messages": [{ "role": "user", "content": "no completion marker" }]
    });
    let (st, body) = send_post(&gw, &key, &req).await;
    assert_eq!(st, StatusCode::OK, "{body}");
    let ov = admin_overview(&gw).await;
    assert!(
        ov["accounts"][0]["ewmaHeadMs"].is_null(),
        "incomplete unary result must not set head EWMA: {ov}"
    );
    let req = json!({
        "model": "gemini-neon",
        "messages": [{ "role": "user", "content": "COMPLETE" }]
    });
    let (st, body) = send_post(&gw, &key, &req).await;
    assert_eq!(st, StatusCode::OK, "{body}");
    let ov = admin_overview(&gw).await;
    assert!(
        ov["accounts"][0]["ewmaHeadMs"].is_number(),
        "complete unary result must set head EWMA: {ov}"
    );
}

#[tokio::test]
async fn unary_finalization_rejection_still_persists_observed_quota() {
    let addr = spawn_script(Arc::new(|_| {
        vec![quota_text_frame("not json"), done_frame()]
    }))
    .await;
    let tmp = TempDir::new("finalize-quota-persist");
    let (gw, key) = make_gw(
        tmp.path(),
        addr,
        PoolPolicy::default(),
        &json!({ "timeoutMs": 15000 }),
        one_account(),
        EnvSnapshot::default(),
    );
    let req = json!({
        "model": "gemini-neon",
        "messages": [{ "role": "user", "content": "structured output" }],
        "response_format": {
            "type": "json_schema",
            "json_schema": {
                "name": "result",
                "schema": {
                    "type": "object",
                    "properties": { "ok": { "type": "boolean" } },
                    "required": ["ok"]
                }
            }
        }
    });
    let (st, body) = send_post(&gw, &key, &req).await;
    assert_eq!(st, StatusCode::BAD_GATEWAY, "{body}");
    let err: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(
        err["error"]["code"],
        json!("INVALID_STRUCTURED_OUTPUT_JSON")
    );
    let ov = admin_overview(&gw).await;
    assert_eq!(
        ov["accounts"][0]["quota"]["budgets"][0]["available"],
        json!(40.0),
        "quota observation must persist before finalization rejects output: {ov}"
    );
}

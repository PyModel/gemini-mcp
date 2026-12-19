#![cfg(test)]
//! Opt-in live-provider smoke test. Never run by `./scripts/check.sh`.
//! Use `./scripts/live-smoke.sh` with explicit authorization and real state credentials.

use std::net::{IpAddr, Ipv4Addr};

use axum::body::Body;
use axum::http::{Request, StatusCode};
use gemini_gateway::gateway::http::GatewayApp;
use serde_json::{Value, json};

#[tokio::test]
#[ignore = "opt-in live provider smoke; run ./scripts/live-smoke.sh with GATEWAY_LIVE_SMOKE=1"]
async fn live_provider_grpc_smoke() {
    assert!(
        std::env::var("GATEWAY_LIVE_SMOKE").as_deref() == Ok("1"),
        "Refusing live request: set GATEWAY_LIVE_SMOKE=1 via ./scripts/live-smoke.sh"
    );
    let api_key = std::env::var("GATEWAY_LIVE_API_KEY").expect("GATEWAY_LIVE_API_KEY is required");
    let model = std::env::var("GATEWAY_LIVE_MODEL").unwrap_or_else(|_| "gemini-helium".to_string());
    let gw =
        std::sync::Arc::new(GatewayApp::from_env().expect("open gateway from GATEWAY_DATA_DIR"));
    let origin = gw.public_origin.clone().unwrap_or_else(|| {
        let host = if gw.bind_host.contains(':') && !gw.bind_host.starts_with('[') {
            format!("[{}]", gw.bind_host)
        } else {
            gw.bind_host.clone()
        };
        format!("http://{host}:{}", gw.listen_port)
    });
    let authority = origin
        .split_once("://")
        .map_or(origin.as_str(), |(_, rest)| rest)
        .trim_end_matches('/');
    let response = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/chat/completions")
                .header("Host", authority)
                .header("Authorization", format!("Bearer {api_key}"))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "model": model,
                        "max_tokens": 16,
                        "messages": [{"role": "user", "content": "Reply with exactly: live-smoke-ok"}]
                    })
                    .to_string(),
                ))
                .unwrap(),
            Some(IpAddr::V4(Ipv4Addr::LOCALHOST)),
        )
        .await;
    let status = response.status();
    let headers = response.headers().clone();
    let raw = axum::body::to_bytes(response.into_body(), 1024 * 1024)
        .await
        .unwrap_or_default();
    let body: Value = serde_json::from_slice(&raw).unwrap_or_else(|_| {
        panic!(
            "live response was not JSON: {}",
            String::from_utf8_lossy(&raw)
        )
    });
    let request_id = headers
        .get("x-request-id")
        .and_then(|value| value.to_str().ok())
        .expect("live response missing structured X-Request-Id header");
    assert!(
        request_id.starts_with("req_"),
        "bad X-Request-Id: {request_id}"
    );
    if status != StatusCode::OK {
        assert!(
            body["error"]["code"].is_string(),
            "live error path missing structured error code: {body}"
        );
        panic!("live provider request failed with {status}: {body}");
    }
    assert!(
        body["choices"][0]["message"]["content"].is_string(),
        "live chat response missing assistant content: {body}"
    );
    println!("live provider gRPC smoke ok: request_id={request_id} model={model}");
    gw.shutdown();
}

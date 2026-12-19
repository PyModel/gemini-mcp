#![cfg(test)]
//! Behavioral stderr capture proving every upstream gRPC error path emits structured context.

mod support;

use std::net::SocketAddr;
use std::sync::Arc;

use axum::body::Body;
use axum::http::{HeaderMap, Request, StatusCode};
use bytes::Bytes;
use gemini_gateway::gateway::accounts::AccountManager;
use gemini_gateway::gateway::environment::EnvSnapshot;
use gemini_gateway::gateway::pool::PoolPolicy;
use gemini_gateway::gateway::provider::UpstreamEndpoints;
use gemini_gateway::gateway::state::{OpenMode, StateStore};
use http::Response;
use serde_json::{Value, json};
use support::{TempDir, done_frame, make_gw, text_frame};
use tokio::net::TcpListener;

const CHILD_FLAG: &str = "GM_GRPC_LOG_CHILD";

struct MockReply {
    grpc_header: Option<&'static str>,
    frames: Vec<Vec<u8>>,
    trailer_status: &'static str,
}

type MockScript = Arc<dyn Fn(&str) -> MockReply + Send + Sync>;

async fn spawn_mock(script: MockScript) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let script = Arc::clone(&script);
            tokio::spawn(async move {
                let Ok(mut conn) = h2::server::handshake(stream).await else {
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
                        let reply = script(&prompt);
                        let mut builder = Response::builder()
                            .status(200)
                            .header("content-type", "application/grpc");
                        if let Some(code) = reply.grpc_header {
                            builder = builder.header("grpc-status", code);
                        }
                        let resp = builder.body(()).unwrap();
                        let Ok(mut send) = respond.send_response(resp, false) else {
                            return;
                        };
                        for frame in reply.frames {
                            if send.send_data(Bytes::from(frame), false).is_err() {
                                return;
                            }
                        }
                        let mut trailers = HeaderMap::new();
                        if let Ok(val) = reply.trailer_status.parse() {
                            trailers.insert("grpc-status", val);
                        }
                        let _ = send.send_trailers(trailers);
                    });
                }
            });
        }
    });
    addr
}

async fn send_raw(
    gw: &Arc<gemini_gateway::gateway::http::GatewayApp>,
    path: &str,
    key: &str,
    body: Value,
) -> (StatusCode, HeaderMap) {
    let resp = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri(path)
                .header("Host", "127.0.0.1:47821")
                .header("Authorization", format!("Bearer {key}"))
                .header("Content-Type", "application/json")
                .body(Body::from(body.to_string()))
                .unwrap(),
            Some(std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST)),
        )
        .await;
    let status = resp.status();
    let headers = resp.headers().clone();
    let _ = axum::body::to_bytes(resp.into_body(), 1024 * 1024).await;
    (status, headers)
}

fn single_account(id: &str) -> Vec<Value> {
    vec![json!({
        "id": id,
        "enabled": true,
        "priority": 1,
        "refreshToken": format!("rt_{id}"),
        "accessToken": format!("tok_{id}"),
    })]
}

fn expect(label: &str, account_id: &str, model: &str, request_id: Option<&str>) {
    println!(
        "GM_EXPECT {}",
        json!({
            "label": label,
            "account_id": account_id,
            "model": model,
            "request_id": request_id,
        })
    );
}

async fn emit_grpc_error_paths() {
    let script: MockScript = Arc::new(|prompt| {
        if prompt.contains("OPEN_GRPC_ERR") {
            return MockReply {
                grpc_header: Some("8"),
                frames: vec![],
                trailer_status: "0",
            };
        }
        if prompt.contains("TRAILER_GRPC_ERR") {
            return MockReply {
                grpc_header: None,
                frames: vec![text_frame("partial", Some(3), None), done_frame()],
                trailer_status: "8",
            };
        }
        if prompt.contains("IMAGE_GRPC_ERR")
            || prompt.contains("MUSIC_GRPC_ERR")
            || prompt.contains("VIDEO_GRPC_ERR")
        {
            return MockReply {
                grpc_header: None,
                frames: vec![],
                trailer_status: "8",
            };
        }
        MockReply {
            grpc_header: None,
            frames: vec![],
            trailer_status: "0",
        }
    });
    let addr = spawn_mock(script).await;
    let env = EnvSnapshot::from_pairs([("NO_PROXY", "*")]);

    let cases = [
        (
            "unary_open",
            "acct_unary_open",
            "gemini-neon",
            "/v1/chat/completions",
            json!({"model": "gemini-neon", "messages": [{"role": "user", "content": "OPEN_GRPC_ERR"}]}),
        ),
        (
            "unary_trailer",
            "acct_unary_trailer",
            "gemini-neon",
            "/v1/chat/completions",
            json!({"model": "gemini-neon", "messages": [{"role": "user", "content": "TRAILER_GRPC_ERR"}]}),
        ),
        (
            "stream_open",
            "acct_stream_open",
            "gemini-neon",
            "/v1/chat/completions",
            json!({"model": "gemini-neon", "stream": true, "messages": [{"role": "user", "content": "OPEN_GRPC_ERR"}]}),
        ),
        (
            "stream_trailer",
            "acct_stream_trailer",
            "gemini-neon",
            "/v1/chat/completions",
            json!({"model": "gemini-neon", "stream": true, "messages": [{"role": "user", "content": "TRAILER_GRPC_ERR"}]}),
        ),
        (
            "image",
            "acct_image",
            "gemini-neon",
            "/v1/images/generations",
            json!({"model": "gemini-neon", "prompt": "IMAGE_GRPC_ERR"}),
        ),
        (
            "music",
            "acct_music",
            "gemini-helium",
            "/v1/music/generations",
            json!({"prompt": "MUSIC_GRPC_ERR", "format": "mp3"}),
        ),
        (
            "video",
            "acct_video",
            "gemini-helium",
            "/v1/videos/generations",
            json!({"prompt": "VIDEO_GRPC_ERR", "format": "gif"}),
        ),
    ];
    for (label, account_id, model, path, body) in cases {
        let dir = TempDir::new(&format!("log-{label}"));
        let (gw, key) = make_gw(
            dir.path(),
            addr,
            PoolPolicy::default(),
            &json!({"timeoutMs": 10000}),
            single_account(account_id),
            env.clone(),
        );
        let (_status, headers) = send_raw(&gw, path, &key, body).await;
        let request_id = headers.get("x-request-id").and_then(|v| v.to_str().ok());
        expect(label, account_id, model, request_id);
    }

    let probe_script: MockScript = Arc::new(|_| MockReply {
        grpc_header: None,
        frames: vec![],
        trailer_status: "8",
    });
    let probe_addr = spawn_mock(probe_script).await;
    let probe_dir = TempDir::new("log-probe");
    let mut store = StateStore::open(
        &probe_dir.path().join("state"),
        None,
        OpenMode::CreateIfMissing,
    )
    .unwrap();
    store.ensure_initialized().unwrap();
    store.data.accounts = vec![json!({
        "id": "acct_probe",
        "enabled": true,
        "accessToken": "tok_probe",
    })];
    store.save().unwrap();
    let store_mu = std::sync::Mutex::new(store);
    let accounts_mu = std::sync::Mutex::new(AccountManager::default());
    let endpoints = UpstreamEndpoints {
        native_origin: format!("http://{probe_addr}"),
        token_endpoint: format!("http://{probe_addr}/token"),
        allow_insecure_test_downloads: true,
    };
    let err = gemini_gateway::gateway::account_meta::probe_account_subscription(
        &store_mu,
        &accounts_mu,
        &endpoints,
        &env,
        "acct_probe",
    )
    .await
    .unwrap_err();
    assert_eq!(err.code, "NATIVE_QUOTA_EXHAUSTED");
    expect("probe", "acct_probe", "account-subscription", None);
}

#[tokio::test]
async fn grpc_error_logs_include_full_context_for_all_paths() {
    if std::env::var(CHILD_FLAG).as_deref() == Ok("1") {
        emit_grpc_error_paths().await;
        return;
    }
    let exe = std::env::current_exe().unwrap();
    let out = tokio::task::spawn_blocking(move || {
        std::process::Command::new(exe)
            .args([
                "--exact",
                "grpc_error_logs_include_full_context_for_all_paths",
                "--nocapture",
            ])
            .env(CHILD_FLAG, "1")
            .output()
            .unwrap()
    })
    .await
    .unwrap();
    assert!(
        out.status.success(),
        "child failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    let events: Vec<Value> = stderr
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line.trim()).ok())
        .filter(|v| v["event"] == json!("upstream.grpc_error"))
        .collect();
    let expectations: Vec<Value> = stdout
        .lines()
        .filter_map(|line| line.trim().strip_prefix("GM_EXPECT "))
        .filter_map(|raw| serde_json::from_str::<Value>(raw).ok())
        .collect();
    assert_eq!(expectations.len(), 8, "stdout={stdout} stderr={stderr}");
    for exp in &expectations {
        let label = exp["label"].as_str().unwrap();
        let account_id = exp["account_id"].as_str().unwrap();
        let matched: Vec<&Value> = events
            .iter()
            .filter(|e| e["account_id"] == json!(account_id))
            .collect();
        assert!(
            !matched.is_empty(),
            "missing grpc_error event for {label}; events={events:?}"
        );
        for event in matched {
            assert_eq!(event["model"], exp["model"], "model mismatch for {label}");
            let request_id = event["request_id"].as_str().unwrap_or("");
            assert!(
                request_id.starts_with("req_") && request_id.len() > 4,
                "bad request_id for {label}: {event}"
            );
            if let Some(want) = exp["request_id"].as_str() {
                assert_eq!(request_id, want, "request_id mismatch for {label}");
            }
            assert!(event["fault"].is_string(), "fault missing for {label}");
            assert!(
                event["grpc_status"].as_u64().is_some(),
                "grpc_status missing for {label}"
            );
            assert!(
                event["at"]
                    .as_str()
                    .is_some_and(|s| { s.len() >= 20 && s.contains('T') && s.ends_with('Z') }),
                "bad timestamp for {label}: {event}"
            );
        }
    }
}

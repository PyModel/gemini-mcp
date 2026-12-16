#![cfg(test)]
//! Wave 4 adoption integration tests (`G-08`, `G-13`, `G-14`, `G-15`, `G-17`):
//! Gemini / Vertex AI REST & SSE API, Stateful Streamable HTTP `Mcp-Session-Id` (`GET`/`DELETE /mcp`),
//! Legacy MCP SSE (`/sse` + `/messages`), Scoped Expiring CIDR HMAC tokens (`gskt1.*`),
//! and Global IP `Fail2Ban` + `0600` redacted `audit.jsonl`.

use std::fs;
use std::net::{IpAddr, Ipv4Addr};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{HeaderMap, HeaderValue, Request, StatusCode};
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use bytes::Bytes;
use gemini_gateway::gateway::environment::EnvSnapshot;
use gemini_gateway::gateway::fail2ban::SecurityShield;
use gemini_gateway::gateway::http::GatewayApp;
use gemini_gateway::gateway::pool::{AccountPool, PoolPolicy};
use gemini_gateway::gateway::provider::UpstreamEndpoints;
use gemini_gateway::gateway::security::{AdminAuthMode, CookieSecurity, Security};
use gemini_gateway::gateway::state::{OpenMode, StateStore, random_hex};
use gemini_gateway::gateway::tokens::{TOKEN_PREFIX, hmac_sha256};
use gemini_gateway::wire::protobuf::{length_delimited, varint_field};
use gemini_gateway::wire::robin::encode_grpc_frame;
use serde_json::{Value, json};
use tokio::net::TcpListener;

struct TempDir(PathBuf);

impl TempDir {
    fn new(prefix: &str) -> Self {
        let base = std::env::temp_dir()
            .canonicalize()
            .unwrap_or_else(|_| std::env::temp_dir());
        Self(base.join(format!("gemini-w4-{prefix}-{}", random_hex(8))))
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn frame_with_thought(text: &str, thought: Option<&str>, mode: u64) -> Vec<u8> {
    let disp = length_delimited(1, text.as_bytes()).unwrap();
    let mut model = length_delimited(1, b"resp_w4").unwrap();
    model.extend_from_slice(&length_delimited(2, &disp).unwrap());
    if let Some(th) = thought {
        let th_msg = length_delimited(1, th.as_bytes()).unwrap();
        model.extend_from_slice(&length_delimited(37, &th_msg).unwrap());
    }
    let mut client = length_delimited(1, &model).unwrap();
    client.extend_from_slice(&varint_field(9, 1).unwrap());
    client.extend_from_slice(&varint_field(41, mode).unwrap());
    let outer = length_delimited(1003, &length_delimited(1, &client).unwrap()).unwrap();
    encode_grpc_frame(&outer).unwrap()
}

fn extract_nonce(prompt: &str) -> Option<String> {
    let (_, rest) = prompt.split_once("<gmc_call_")?;
    let (nonce, _) = rest.split_once('>')?;
    Some(nonce.to_string())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn g08_vertex_api_g13_g17_mcp_sessions_sse_g14_scoped_tokens_and_g15_fail2ban() {
    let h2_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let h2_addr = h2_listener.local_addr().unwrap();
    let h2_task = tokio::spawn(async move {
        while let Ok((tcp, _)) = h2_listener.accept().await {
            tokio::spawn(async move {
                let Ok(mut conn) = h2::server::handshake(tcp).await else {
                    return;
                };
                while let Some(Ok((req, mut respond))) = conn.accept().await {
                    tokio::spawn(async move {
                        let mut bs = req.into_body();
                        let mut raw = Vec::new();
                        while let Some(Ok(c)) = bs.data().await {
                            let _ = bs.flow_control().release_capacity(c.len());
                            raw.extend_from_slice(&c);
                        }
                        let prompt = String::from_utf8_lossy(&raw).into_owned();
                        let reply = if prompt.contains("VERTEX_TOOL_CALL") {
                            let nonce = extract_nonce(&prompt).unwrap();
                            format!(
                                "<gmc_call_{nonce}>{{\"name\":\"read_file\",\"arguments\":{{\"path\":\"README.md\"}}}}</gmc_call_{nonce}>"
                            )
                        } else if prompt.contains("[Caller tool result]")
                            && prompt.contains("README_BYTES_OK")
                        {
                            "Verified model-role functionResponse split!".to_string()
                        } else {
                            "Vertex answer CUT_HERE trailing".to_string()
                        };
                        let resp = http::Response::builder()
                            .status(200)
                            .header("content-type", "application/grpc")
                            .body(())
                            .unwrap();
                        let Ok(mut send) = respond.send_response(resp, false) else {
                            return;
                        };
                        let _ = send.send_data(
                            Bytes::from(frame_with_thought(&reply, Some("Vertex reasoning"), 3)),
                            false,
                        );
                        let mut trailers = HeaderMap::new();
                        trailers.insert("grpc-status", HeaderValue::from_static("0"));
                        let _ = send.send_trailers(trailers);
                    });
                }
            });
        }
    });

    let tmp = TempDir::new("w4-all");
    let state_dir = tmp.path().join("state");
    let mut store = StateStore::open(&state_dir.clone(), None, OpenMode::CreateIfMissing).unwrap();
    let api_key = store.create_key("w4").unwrap()["key"]
        .as_str()
        .unwrap()
        .to_string();
    store.data.accounts.push(json!({
        "id": "acct_ultra",
        "label": "Ultra",
        "enabled": true,
        "refreshToken": "rt",
        "accessToken": "tok_ultra",
        "subscription": { "source": "official", "status": "ok", "tier": "ultra_neon" }
    }));
    store.save().unwrap();

    let mut gw = GatewayApp::with_upstream(
        store,
        Security::new(AdminAuthMode::Disabled, CookieSecurity::PlainHttp),
        AccountPool::new(PoolPolicy::default()),
        UpstreamEndpoints {
            native_origin: format!("http://{h2_addr}"),
            token_endpoint: format!("http://{h2_addr}/token"),
            allow_insecure_test_downloads: false,
        },
        "127.0.0.1".into(),
        47821,
        None,
        Vec::new(),
    );
    // Low fail2ban threshold (3) for fast deterministic testing on an isolated test IP.
    let f2b_env = EnvSnapshot::from_pairs([
        ("GATEWAY_FAIL2BAN_THRESHOLD", "3"),
        ("GATEWAY_FAIL2BAN_BAN_SECS", "120"),
    ]);
    gw.shield = Arc::new(SecurityShield::from_env(&state_dir, &f2b_env));
    let gw = Arc::new(gw);
    let host = "127.0.0.1:47821";
    let lo = Some(IpAddr::V4(Ipv4Addr::LOCALHOST));

    // 1. G-08: Gemini / Vertex `GET /v1beta/models`, `:countTokens`, `:generateContent` (tool_call + model-role functionResponse split), `:streamGenerateContent?alt=sse`
    let models_r = gw
        .handle_with_remote(
            Request::builder()
                .method("GET")
                .uri("/v1beta/models")
                .header("Host", host)
                .header("x-goog-api-key", &api_key)
                .body(Body::empty())
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(models_r.status(), StatusCode::OK);
    let mj: Value = serde_json::from_slice(
        &axum::body::to_bytes(models_r.into_body(), 16384)
            .await
            .unwrap(),
    )
    .unwrap();
    assert!(mj["models"].as_array().unwrap().len() >= 4);

    let ct_r = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1beta/models/gemini-4-neon:countTokens")
                .header("Host", host)
                .header("x-goog-api-key", &api_key)
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({ "contents": [{ "role": "user", "parts": [{ "text": "Count me" }] }] })
                        .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(ct_r.status(), StatusCode::OK);
    let ctj: Value =
        serde_json::from_slice(&axum::body::to_bytes(ct_r.into_body(), 8192).await.unwrap())
            .unwrap();
    assert!(ctj["totalTokens"].as_u64().unwrap() >= 1);

    // Vertex `:generateContent` with uppercase schema type `OBJECT` & `STRING` -> emits `functionCall`
    let gen_tc = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/projects/demo/locations/global/publishers/google/models/gemini-4-neon:generateContent")
                .header("Host", host)
                .header("x-goog-api-key", &api_key)
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "contents": [{ "role": "user", "parts": [{ "text": "VERTEX_TOOL_CALL" }] }],
                        "tools": [{
                            "functionDeclarations": [{
                                "name": "read_file",
                                "parameters": {
                                    "type": "OBJECT",
                                    "properties": { "path": { "type": "STRING" } },
                                    "required": ["path"]
                                }
                            }]
                        }],
                        "generationConfig": { "thinkingConfig": { "includeThoughts": true } }
                    })
                    .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(gen_tc.status(), StatusCode::OK);
    let gj: Value = serde_json::from_slice(
        &axum::body::to_bytes(gen_tc.into_body(), 32768)
            .await
            .unwrap(),
    )
    .unwrap();
    let parts = gj["candidates"][0]["content"]["parts"].as_array().unwrap();
    assert_eq!(parts[0]["thought"], json!(true));
    assert_eq!(parts[1]["functionCall"]["name"], json!("read_file"));
    assert_eq!(parts[1]["functionCall"]["args"]["path"], json!("README.md"));

    // Vertex turn 2 with `functionResponse` sent under `role: "model"` (matching agy behavior!)
    let turn2_resp = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1beta/models/gemini-neon:generateContent")
                .header("Host", host)
                .header("x-goog-api-key", &api_key)
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "contents": [
                            { "role": "user", "parts": [{ "text": "Read README" }] },
                            {
                                "role": "model",
                                "parts": [
                                    { "functionCall": { "id": "c1", "name": "read_file", "args": { "path": "README.md" } } },
                                    { "functionResponse": { "id": "c1", "name": "read_file", "response": { "output": "README_BYTES_OK" } } }
                                ]
                            }
                        ]
                    })
                    .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(turn2_resp.status(), StatusCode::OK);
    let g2j: Value = serde_json::from_slice(
        &axum::body::to_bytes(turn2_resp.into_body(), 16384)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        g2j["candidates"][0]["content"]["parts"][0]["text"],
        json!("Verified model-role functionResponse split!")
    );

    // Vertex `:streamGenerateContent?alt=sse` with `stopSequences` + `includeThoughts`
    let vsse = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1beta/models/gemini-neon:streamGenerateContent?alt=sse")
                .header("Host", host)
                .header("x-goog-api-key", &api_key)
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "contents": [{ "role": "user", "parts": [{ "text": "Stream vertex" }] }],
                        "generationConfig": {
                            "stopSequences": ["CUT_HERE"],
                            "thinkingConfig": { "includeThoughts": true }
                        }
                    })
                    .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(vsse.status(), StatusCode::OK);
    let vsse_txt = String::from_utf8(
        axum::body::to_bytes(vsse.into_body(), 65536)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    assert!(vsse_txt.contains("\"thought\":true"));
    assert!(vsse_txt.contains("Vertex answer "));
    assert!(!vsse_txt.contains("CUT_HERE"));
    assert!(!vsse_txt.contains("trailing"));

    // 2. G-13: Stateful Streamable HTTP `Mcp-Session-Id` (`POST initialize` -> `GET /mcp` -> `DELETE /mcp` -> 404)
    let init_r = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/mcp")
                .header("Host", host)
                .header("Authorization", format!("Bearer {api_key}"))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({ "jsonrpc": "2.0", "id": 1, "method": "initialize", "params": { "protocolVersion": "2025-03-26" } })
                        .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(init_r.status(), StatusCode::OK);
    let sid = init_r
        .headers()
        .get("mcp-session-id")
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    assert!(sid.starts_with("mcp_"));

    // GET /mcp attaches an SSE stream emitting `: connected` and closes cleanly upon DELETE /mcp
    let get_mcp = gw
        .handle_with_remote(
            Request::builder()
                .method("GET")
                .uri("/mcp")
                .header("Host", host)
                .header("Authorization", format!("Bearer {api_key}"))
                .header("Mcp-Session-Id", &sid)
                .body(Body::empty())
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(get_mcp.status(), StatusCode::OK);

    let del_r = gw
        .handle_with_remote(
            Request::builder()
                .method("DELETE")
                .uri("/mcp")
                .header("Host", host)
                .header("Authorization", format!("Bearer {api_key}"))
                .header("Mcp-Session-Id", &sid)
                .body(Body::empty())
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(del_r.status(), StatusCode::NO_CONTENT);
    let mcp_sse_bytes = tokio::time::timeout(
        Duration::from_secs(2),
        axum::body::to_bytes(get_mcp.into_body(), 4096),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(String::from_utf8_lossy(&mcp_sse_bytes).contains(": connected"));

    // Reusing a terminated session ID returns 404 MCP_SESSION_NOT_FOUND
    let stale_r = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/mcp")
                .header("Host", host)
                .header("Authorization", format!("Bearer {api_key}"))
                .header("Mcp-Session-Id", &sid)
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({ "jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {} })
                        .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(stale_r.status(), StatusCode::NOT_FOUND);

    // 3. G-17: Legacy SSE (`GET /sse` -> `POST /messages?sessionId=...` initialize + tools/list -> zero duplicate session leak, 410 on disconnected SSE)
    let sse_r = gw
        .handle_with_remote(
            Request::builder()
                .method("GET")
                .uri("/sse")
                .header("Host", host)
                .header("Authorization", format!("Bearer {api_key}"))
                .body(Body::empty())
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(sse_r.status(), StatusCode::OK);
    let sse_sid = sse_r
        .headers()
        .get("mcp-session-id")
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    assert_eq!(gw.mcp_sessions.active_session_count(), 1);
    // Sending `initialize` over Legacy SSE POST /messages must NOT mint a duplicate unused session!
    let post_init = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri(format!("/messages?sessionId={sse_sid}"))
                .header("Host", host)
                .header("Authorization", format!("Bearer {api_key}"))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({ "jsonrpc": "2.0", "id": 6, "method": "initialize", "params": { "protocolVersion": "2025-03-26" } })
                        .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(post_init.status(), StatusCode::ACCEPTED);
    assert_eq!(gw.mcp_sessions.active_session_count(), 1);
    let post_msg = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri(format!("/messages?sessionId={sse_sid}"))
                .header("Host", host)
                .header("Authorization", format!("Bearer {api_key}"))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({ "jsonrpc": "2.0", "id": 7, "method": "tools/list", "params": {} })
                        .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(post_msg.status(), StatusCode::ACCEPTED);
    // Drop SSE response body receiver before closing session -> next POST /messages returns 410 MCP_SSE_DISCONNECTED!
    let sse_r_closed = gw
        .handle_with_remote(
            Request::builder()
                .method("GET")
                .uri("/sse")
                .header("Host", host)
                .header("Authorization", format!("Bearer {api_key}"))
                .body(Body::empty())
                .unwrap(),
            lo,
        )
        .await;
    let dead_sid = sse_r_closed
        .headers()
        .get("mcp-session-id")
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    drop(sse_r_closed);
    let dead_post = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri(format!("/messages?sessionId={dead_sid}"))
                .header("Host", host)
                .header("Authorization", format!("Bearer {api_key}"))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({ "jsonrpc": "2.0", "id": 8, "method": "tools/list", "params": {} })
                        .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(dead_post.status(), StatusCode::GONE);
    let _ = gw.mcp_sessions.close_session(&dead_sid);

    // Close active session so SSE stream terminates cleanly and collect frames
    let _ = gw.mcp_sessions.close_session(&sse_sid);
    let sse_body = tokio::time::timeout(
        Duration::from_secs(2),
        axum::body::to_bytes(sse_r.into_body(), 65536),
    )
    .await
    .unwrap()
    .unwrap();
    let sse_str = String::from_utf8(sse_body.to_vec()).unwrap();
    assert!(sse_str.contains("event: endpoint"));
    assert!(sse_str.contains("event: message"));
    assert!(sse_str.contains("ask_gemini"));

    // 4. G-14: Mint scoped `readonly` HMAC token (`gskt1.*`) via Admin API, enforce scope & revoke
    let admin_sess = gw
        .handle_with_remote(
            Request::builder()
                .method("GET")
                .uri("/admin/api/session")
                .header("Host", host)
                .body(Body::empty())
                .unwrap(),
            lo,
        )
        .await;
    let cookie = admin_sess
        .headers()
        .get("set-cookie")
        .unwrap()
        .to_str()
        .unwrap()
        .split(';')
        .next()
        .unwrap()
        .to_string();
    let sj: Value = serde_json::from_slice(
        &axum::body::to_bytes(admin_sess.into_body(), 16384)
            .await
            .unwrap(),
    )
    .unwrap();
    let csrf = sj["csrf"].as_str().unwrap();

    let mint_r = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/admin/api/tokens")
                .header("Host", host)
                .header("Origin", "http://127.0.0.1:47821")
                .header("Cookie", &cookie)
                .header("X-CSRF-Token", csrf)
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({ "label": "ro-ci", "scope": "readonly", "ttlSeconds": 600, "cidr": "127.0.0.0/8" })
                        .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(mint_r.status(), StatusCode::CREATED);
    let mj_tok: Value = serde_json::from_slice(
        &axum::body::to_bytes(mint_r.into_body(), 16384)
            .await
            .unwrap(),
    )
    .unwrap();
    let ro_token = mj_tok["token"].as_str().unwrap().to_string();
    let ro_jti = mj_tok["claims"]["jti"].as_str().unwrap().to_string();
    assert!(ro_token.starts_with("gskt1."));

    // Readonly token ALLOWS `GET /v1/models` and DENIES `POST /v1/chat/completions` (403)
    let ro_ok = gw
        .handle_with_remote(
            Request::builder()
                .method("GET")
                .uri("/v1/models")
                .header("Host", host)
                .header("Authorization", format!("Bearer {ro_token}"))
                .body(Body::empty())
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(ro_ok.status(), StatusCode::OK);
    let ro_deny = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/chat/completions")
                .header("Host", host)
                .header("Authorization", format!("Bearer {ro_token}"))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({ "model": "gemini-neon", "messages": [{ "role": "user", "content": "hi" }] })
                        .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(ro_deny.status(), StatusCode::FORBIDDEN);
    // Readonly token enforces scope uniformly on Anthropic & Vertex & MCP too
    let ro_anth_ct = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/messages/count_tokens")
                .header("Host", host)
                .header("x-api-key", &ro_token)
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({ "model": "claude-sonnet-4-5", "messages": [{ "role": "user", "content": "hi" }] })
                        .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(ro_anth_ct.status(), StatusCode::OK);
    let ro_anth_gen = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/messages")
                .header("Host", host)
                .header("x-api-key", &ro_token)
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({ "model": "claude-sonnet-4-5", "max_tokens": 64, "messages": [{ "role": "user", "content": "hi" }] })
                        .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(ro_anth_gen.status(), StatusCode::FORBIDDEN);
    let ro_mcp_write = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/mcp")
                .header("Host", host)
                .header("Authorization", format!("Bearer {ro_token}"))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({ "jsonrpc": "2.0", "id": 99, "method": "tools/call", "params": { "name": "ask_gemini", "arguments": { "prompt": "hi" } } })
                        .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(ro_mcp_write.status(), StatusCode::FORBIDDEN);

    // Revoke token via Admin API -> subsequent GET /v1/models returns 401 TOKEN_REVOKED
    let rev_r = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri(format!("/admin/api/tokens/{ro_jti}/revoke"))
                .header("Host", host)
                .header("Origin", "http://127.0.0.1:47821")
                .header("Cookie", &cookie)
                .header("X-CSRF-Token", csrf)
                .header("Content-Type", "application/json")
                .body(Body::from("{}"))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(rev_r.status(), StatusCode::OK);
    let ro_after_rev = gw
        .handle_with_remote(
            Request::builder()
                .method("GET")
                .uri("/v1/models")
                .header("Host", host)
                .header("Authorization", format!("Bearer {ro_token}"))
                .body(Body::empty())
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(ro_after_rev.status(), StatusCode::UNAUTHORIZED);

    // 5. G-15: Global IP Fail2Ban triggers 429 + Retry-After after 3 bad auths, writes 0600 audit.jsonl, and Admin clears bans
    let attacker_ip = Some(IpAddr::V4(Ipv4Addr::new(198, 51, 100, 77)));
    for _ in 0..3 {
        let bad = gw
            .handle_with_remote(
                Request::builder()
                    .method("GET")
                    .uri("/v1/models")
                    .header("Host", host)
                    .header("Authorization", "Bearer gsk_invalid_secret_attempt")
                    .body(Body::empty())
                    .unwrap(),
                attacker_ip,
            )
            .await;
        assert_eq!(bad.status(), StatusCode::UNAUTHORIZED);
    }
    let banned = gw
        .handle_with_remote(
            Request::builder()
                .method("GET")
                .uri("/v1/models")
                .header("Host", host)
                .header("Authorization", format!("Bearer {api_key}"))
                .body(Body::empty())
                .unwrap(),
            attacker_ip,
        )
        .await;
    assert_eq!(banned.status(), StatusCode::TOO_MANY_REQUESTS);
    assert!(banned.headers().get("retry-after").is_some());
    // Banned IP also gets 429 + Retry-After on Anthropic & Vertex routes
    let banned_anth = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/messages")
                .header("Host", host)
                .header("x-api-key", &api_key)
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({ "model": "claude-sonnet-4-5", "max_tokens": 64, "messages": [{ "role": "user", "content": "hi" }] })
                        .to_string(),
                ))
                .unwrap(),
            attacker_ip,
        )
        .await;
    assert_eq!(banned_anth.status(), StatusCode::TOO_MANY_REQUESTS);
    assert!(banned_anth.headers().get("retry-after").is_some());
    // Banned IP WITHOUT ANY auth headers still gets 429 + Retry-After (not 401!) on Anthropic & Vertex
    let banned_anth_nohdr = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/messages")
                .header("Host", host)
                .header("Content-Type", "application/json")
                .body(Body::from("{}"))
                .unwrap(),
            attacker_ip,
        )
        .await;
    assert_eq!(banned_anth_nohdr.status(), StatusCode::TOO_MANY_REQUESTS);
    assert!(banned_anth_nohdr.headers().get("retry-after").is_some());
    let banned_vtx_nohdr = gw
        .handle_with_remote(
            Request::builder()
                .method("GET")
                .uri("/v1beta/models")
                .header("Host", host)
                .body(Body::empty())
                .unwrap(),
            attacker_ip,
        )
        .await;
    assert_eq!(banned_vtx_nohdr.status(), StatusCode::TOO_MANY_REQUESTS);
    assert!(banned_vtx_nohdr.headers().get("retry-after").is_some());

    // 6. G-14: Tampered & expired `gskt1.*` HMAC tokens rejected with 401 over HTTP
    let secret_bytes = fs::read(state_dir.join("token_secret.key")).unwrap();
    let expired_payload = URL_SAFE_NO_PAD.encode(
        serde_json::to_vec(&json!({
            "jti": "tok_expired_1",
            "label": "expired",
            "scope": "full",
            "iat": 1_000_000,
            "exp": 1_000_001
        }))
        .unwrap(),
    );
    let expired_sig =
        URL_SAFE_NO_PAD.encode(hmac_sha256(&secret_bytes, expired_payload.as_bytes()));
    let expired_tok = format!("{TOKEN_PREFIX}{expired_payload}.{expired_sig}");
    let exp_resp = gw
        .handle_with_remote(
            Request::builder()
                .method("GET")
                .uri("/v1/models")
                .header("Host", host)
                .header("Authorization", format!("Bearer {expired_tok}"))
                .body(Body::empty())
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(exp_resp.status(), StatusCode::UNAUTHORIZED);
    let exp_j: Value = serde_json::from_slice(
        &axum::body::to_bytes(exp_resp.into_body(), 4096)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(exp_j["error"]["code"], json!("TOKEN_EXPIRED"));

    let mut tampered_tok = ro_token.clone();
    let last_ch = tampered_tok.pop().unwrap();
    tampered_tok.push(if last_ch == 'A' { 'B' } else { 'A' });
    let tamp_resp = gw
        .handle_with_remote(
            Request::builder()
                .method("GET")
                .uri("/v1/models")
                .header("Host", host)
                .header("Authorization", format!("Bearer {tampered_tok}"))
                .body(Body::empty())
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(tamp_resp.status(), StatusCode::UNAUTHORIZED);
    let tamp_j: Value = serde_json::from_slice(
        &axum::body::to_bytes(tamp_resp.into_body(), 4096)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(tamp_j["error"]["code"], json!("INVALID_API_KEY"));

    // Audit JSONL persisted with 0600 permissions and zero leaked raw secrets
    let audit_path = state_dir.join("audit.jsonl");
    assert!(audit_path.is_file());
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = fs::metadata(&audit_path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
    }
    let audit_txt = fs::read_to_string(&audit_path).unwrap();
    assert!(audit_txt.contains("security.ip_banned"));
    assert!(!audit_txt.contains("gsk_invalid_secret_attempt"));

    let clear_bans = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/admin/api/security/bans/clear")
                .header("Host", host)
                .header("Origin", "http://127.0.0.1:47821")
                .header("Cookie", &cookie)
                .header("X-CSRF-Token", csrf)
                .header("Content-Type", "application/json")
                .body(Body::from("{}"))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(clear_bans.status(), StatusCode::OK);
    let unbanned = gw
        .handle_with_remote(
            Request::builder()
                .method("GET")
                .uri("/v1/models")
                .header("Host", host)
                .header("Authorization", format!("Bearer {api_key}"))
                .body(Body::empty())
                .unwrap(),
            attacker_ip,
        )
        .await;
    assert_eq!(unbanned.status(), StatusCode::OK);

    h2_task.abort();
}

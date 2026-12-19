#![cfg(test)]
//! Integration and contract regressions for tool limits, Responses namespaces, pending tool-call
//! pairing, native search modes & sources, image quality routing & headers, and MCP quota grouping.

mod support;

use std::collections::BTreeMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use axum::body::Body;
use axum::http::{Request, StatusCode};
use bytes::Bytes;
use gemini_gateway::gateway::environment::EnvSnapshot;
use gemini_gateway::gateway::native_tool_diag::{
    NativeToolMode, NativeToolTurnTracker, extract_native_search_sources,
};
use gemini_gateway::gateway::pool::{PoolPolicy, TierOrder};
use gemini_gateway::openai::contract::{
    ImageQuality, NativeSearchMode, normalize_chat_request_with_limits,
    normalize_responses_request_with_limits,
};
use gemini_gateway::openai::thinking::ThinkingPolicy;
use http::Response;
use prompt_tool_schema_rs::limits::PromptToolLimits;
use serde_json::{Value, json};
use support::{TempDir, done_frame, make_gw, text_frame};
use tokio::net::TcpListener;

async fn spawn_h2_static(frames: Vec<Vec<u8>>, counter: Arc<AtomicUsize>) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let frames = frames.clone();
            let counter = Arc::clone(&counter);
            tokio::spawn(async move {
                let Ok(mut conn) = h2::server::handshake(stream).await else {
                    return;
                };
                while let Some(Ok((req, mut respond))) = conn.accept().await {
                    let frames = frames.clone();
                    let counter = Arc::clone(&counter);
                    tokio::spawn(async move {
                        let mut body = req.into_body();
                        while let Some(Ok(chunk)) = body.data().await {
                            let _ = body.flow_control().release_capacity(chunk.len());
                        }
                        counter.fetch_add(1, Ordering::SeqCst);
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
fn tool_limits_schema_err_param_namespaces_and_pending_pairing() {
    let policy = ThinkingPolicy::default();
    let limits = PromptToolLimits::new(2, 16_384).unwrap();

    // Exceeding max_tools fails with 400.
    let too_many = json!({
        "model": "gemini-neon",
        "messages": [{"role": "user", "content": "hi"}],
        "tools": [
            {"type": "function", "function": {"name": "a", "parameters": {"type": "object"}}},
            {"type": "function", "function": {"name": "b", "parameters": {"type": "object"}}},
            {"type": "function", "function": {"name": "c", "parameters": {"type": "object"}}}
        ]
    });
    let err = normalize_chat_request_with_limits(&too_many, policy, limits).unwrap_err();
    assert_eq!(err.http_status(), 400);

    // Invalid structured output schema preserves SchemaErr.param.
    let bad_schema = json!({
        "model": "gemini-neon",
        "messages": [{"role": "user", "content": "hi"}],
        "response_format": {
            "type": "json_schema",
            "json_schema": {
                "name": "bad",
                "schema": { "type": "object", "properties": "not_an_object" }
            }
        }
    });
    let err = normalize_chat_request_with_limits(&bad_schema, policy, PromptToolLimits::default())
        .unwrap_err();
    assert_eq!(err.http_status(), 400);
    assert_eq!(err.code, "UNSUPPORTED_OUTPUT_SCHEMA");

    // Responses `type: "namespace"` flattening/aliasing and rejection of forcing `ns_*` alias.
    let ns_req = json!({
        "model": "gemini-neon",
        "input": "search files",
        "tools": [{
            "type": "namespace",
            "name": "fs",
            "description": "Filesystem tools",
            "tools": [{
                "type": "function",
                "name": "read",
                "description": "Read file",
                "parameters": {"type": "object", "properties": {"path": {"type": "string"}}}
            }]
        }]
    });
    let norm =
        normalize_responses_request_with_limits(&ns_req, policy, PromptToolLimits::default())
            .unwrap();
    assert_eq!(norm.tools.len(), 1);
    assert_eq!(norm.namespace_identities.len(), 1);
    let alias = norm.namespace_identities.keys().next().unwrap().clone();
    assert!(alias.starts_with("ns_"), "expected ns_* alias, got {alias}");

    // Forcing the internal `ns_*` alias in `tool_choice` is rejected with 400 UNDECLARED_TOOL.
    let force_alias = json!({
        "model": "gemini-neon",
        "input": "search files",
        "tools": ns_req["tools"],
        "tool_choice": { "type": "function", "name": alias }
    });
    let err =
        normalize_responses_request_with_limits(&force_alias, policy, PromptToolLimits::default())
            .unwrap_err();
    assert_eq!(err.http_status(), 400);
    assert_eq!(err.code, "UNDECLARED_TOOL");

    // Unpaired assistant tool_calls followed by user message triggers PENDING_TOOL_CALLS.
    let unpaired = json!({
        "model": "gemini-neon",
        "messages": [
            {"role": "user", "content": "check"},
            {
                "role": "assistant",
                "content": null,
                "tool_calls": [{
                    "id": "call_1",
                    "type": "function",
                    "function": {"name": "read", "arguments": "{}"}
                }]
            },
            {"role": "user", "content": "next without tool result"}
        ]
    });
    let err = normalize_chat_request_with_limits(&unpaired, policy, PromptToolLimits::default())
        .unwrap_err();
    assert_eq!(err.http_status(), 400);
    assert_eq!(err.code, "PENDING_TOOL_CALLS");
}

#[test]
fn native_search_modes_sources_and_image_quality_contract() {
    let policy = ThinkingPolicy::default();

    // NativeSearchMode: false -> Off, "auto" -> Auto, true -> Required, invalid -> 400 + param.
    for (val, expected) in [
        (json!(false), NativeSearchMode::Off),
        (json!(true), NativeSearchMode::Required),
        (json!("auto"), NativeSearchMode::Auto),
    ] {
        let req = json!({
            "model": "gemini-neon",
            "messages": [{"role": "user", "content": "hi"}],
            "native_search": val
        });
        let norm =
            normalize_chat_request_with_limits(&req, policy, PromptToolLimits::default()).unwrap();
        assert_eq!(norm.native_search, expected);
    }
    let bad_ns = json!({
        "model": "gemini-neon",
        "messages": [{"role": "user", "content": "hi"}],
        "native_search": "bogus"
    });
    let ns_err = normalize_chat_request_with_limits(&bad_ns, policy, PromptToolLimits::default())
        .unwrap_err();
    assert_eq!(ns_err.code, "INVALID_NATIVE_SEARCH");
    assert_eq!(ns_err.to_error_payload()["error"]["param"], "native_search");

    // extract_native_search_sources handles an empty tracker cleanly.
    let tracker = NativeToolTurnTracker::new(NativeToolMode::Google);
    assert_eq!(extract_native_search_sources(&tracker), Vec::<Value>::new());

    // ImageQuality labels and TierOrder ranking.
    assert_eq!(ImageQuality::High.as_str(), "high");
    assert_eq!(ImageQuality::High.routing_label(), "confirmed_high_res");
    assert_eq!(ImageQuality::Standard.routing_label(), "standard_first");
    assert_eq!(ImageQuality::Auto.routing_label(), "high_first");

    // TierOrder ranks high vs lowest vs standard consistently.
    let ultra = json!({"subscription": {"tier": "ultra"}});
    let free = json!({"subscription": {"tier": "free"}});
    assert!(TierOrder::HighFirst.rank(&ultra) < TierOrder::HighFirst.rank(&free));
    assert!(TierOrder::LowestFirst.rank(&free) < TierOrder::LowestFirst.rank(&ultra));
}

#[tokio::test]
async fn chat_route_omits_image_quality_headers_and_mcp_quota_groups_by_tier() {
    let dir = TempDir::new("tools-media");
    let count = Arc::new(AtomicUsize::new(0));
    let h2_addr = spawn_h2_static(
        vec![text_frame("Hello from chat", None, None), done_frame()],
        Arc::clone(&count),
    )
    .await;

    let accounts = vec![
        json!({
            "id": "acct_pro_1",
            "label": "Pro 1",
            "enabled": true,
            "refreshToken": "rt_pro_1",
            "accessToken": "at_pro_1",
            "subscription": { "tier": "pro" },
            "quota": {
                "checkedAt": "2026-01-01T00:00:00Z",
                "usageRows": [
                    { "label": "Pro 24h", "percentUsed": 40.4 }
                ]
            }
        }),
        json!({
            "id": "acct_disabled",
            "label": "Disabled",
            "enabled": false,
            "refreshToken": "rt_dis",
            "accessToken": "at_dis",
            "subscription": { "tier": "ultra" },
            "quota": {
                "checkedAt": "2026-01-01T00:00:00Z",
                "usageRows": [
                    { "label": "Ultra 24h", "percentUsed": 99.0 }
                ]
            }
        }),
    ];
    let (gw, api_key) = make_gw(
        dir.path(),
        h2_addr,
        PoolPolicy::default(),
        &json!({}),
        accounts,
        EnvSnapshot::from_pairs(BTreeMap::<String, String>::new()),
    );
    let lo = Some(IpAddr::V4(Ipv4Addr::LOCALHOST));

    // Invalid quality on /v1/images/generations -> 400 INVALID_IMAGE_QUALITY.
    let bad_img = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/images/generations")
                .header("Host", "127.0.0.1:47821")
                .header("Authorization", format!("Bearer {api_key}"))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({ "prompt": "a cat", "quality": "ultra_8k" }).to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(bad_img.status(), StatusCode::BAD_REQUEST);
    let bad_img_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(bad_img.into_body(), 16_384)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(bad_img_json["error"]["code"], "INVALID_IMAGE_QUALITY");

    // Chat Completions must NOT carry X-Gemini-Image-Quality headers.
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
    assert!(resp.headers().get("X-Gemini-Image-Quality").is_none());
    assert!(
        resp.headers()
            .get("X-Gemini-Image-Quality-Routing")
            .is_none()
    );

    // MCP `gemini_quota` excludes disabled accounts and aggregates by tier.
    let mcp_resp = gw
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/mcp")
                .header("Host", "127.0.0.1:47821")
                .header("Authorization", format!("Bearer {api_key}"))
                .header("Content-Type", "application/json")
                .header("Accept", "application/json")
                .header("MCP-Protocol-Version", "2025-11-25")
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": 1,
                        "method": "tools/call",
                        "params": { "name": "gemini_quota", "arguments": {} }
                    })
                    .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(mcp_resp.status(), StatusCode::OK);
    let body = axum::body::to_bytes(mcp_resp.into_body(), 65_536)
        .await
        .unwrap();
    let v: Value = serde_json::from_slice(&body).unwrap();
    let structured = &v["result"]["structuredContent"];
    assert_eq!(
        structured["totalAccounts"], 1,
        "disabled account excluded: {v}"
    );
    let tiers = structured["tiers"].as_array().unwrap();
    assert_eq!(tiers.len(), 1);
    assert_eq!(tiers[0]["tier"], "pro");
    assert_eq!(tiers[0]["accountCount"], 1);
}

#[tokio::test]
async fn gemini_helium_canonical_aliases_and_mcp_search_upgrade() {
    use gemini_gateway::wire::protobuf::{length_delimited, varint_field};
    use gemini_gateway::wire::robin::encode_grpc_frame;

    let search_frame_outer = {
        let display = length_delimited(1, b"Helium search answer").unwrap();
        let wa = length_delimited(1, b"https://example.com/helium").unwrap();
        let mut src = length_delimited(8, &wa).unwrap();
        src.extend_from_slice(&length_delimited(5, b"Gemini Helium Release").unwrap());
        let mut m = length_delimited(1, b"rc_hel_search").unwrap();
        m.extend_from_slice(&length_delimited(2, &display).unwrap());
        m.extend_from_slice(&length_delimited(14, &src).unwrap());
        let mut c = length_delimited(1, &m).unwrap();
        let tool_proc = length_delimited(1, b"google").unwrap();
        let status = length_delimited(2, &tool_proc).unwrap();
        c.extend_from_slice(&length_delimited(8, &status).unwrap());
        c.extend_from_slice(&varint_field(41, 1).unwrap());
        c.extend_from_slice(&varint_field(42, 1).unwrap());
        encode_grpc_frame(&length_delimited(1003, &length_delimited(1, &c).unwrap()).unwrap())
            .unwrap()
    };

    let counter = Arc::new(AtomicUsize::new(0));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let counter_srv = Arc::clone(&counter);
    let sf_srv = search_frame_outer.clone();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let counter = Arc::clone(&counter_srv);
            let sf = sf_srv.clone();
            tokio::spawn(async move {
                let Ok(mut conn) = h2::server::handshake(stream).await else {
                    return;
                };
                while let Some(Ok((req, mut respond))) = conn.accept().await {
                    let counter = Arc::clone(&counter);
                    let sf = sf.clone();
                    tokio::spawn(async move {
                        let mut body = req.into_body();
                        let mut raw = Vec::new();
                        while let Some(Ok(chunk)) = body.data().await {
                            raw.extend_from_slice(&chunk);
                            let _ = body.flow_control().release_capacity(chunk.len());
                        }
                        let n = counter.fetch_add(1, Ordering::SeqCst);
                        let resp = Response::builder()
                            .status(200)
                            .header("content-type", "application/grpc")
                            .body(())
                            .unwrap();
                        if let Ok(mut send) = respond.send_response(resp, false) {
                            let frame = if n == 0 {
                                text_frame("Neon auto answer", Some(3), None)
                            } else {
                                sf
                            };
                            let _ = send.send_data(Bytes::from(frame), false);
                            let _ = send.send_data(Bytes::from(done_frame()), false);
                            let mut trailers = http::HeaderMap::new();
                            trailers.insert("grpc-status", "0".parse().unwrap());
                            let _ = send.send_trailers(trailers);
                        }
                    });
                }
            });
        }
    });

    let dir = TempDir::new("helium-mcp");
    let (gw, api_key) = make_gw(
        dir.path(),
        addr,
        PoolPolicy::default(),
        &json!({}),
        vec![json!({
            "id": "acct_hel",
            "enabled": true,
            "refreshToken": "rt_hel",
            "accessToken": "tok_hel"
        })],
        EnvSnapshot::default(),
    );
    let lo = Some(IpAddr::V4(Ipv4Addr::LOCALHOST));

    // /v1/models advertises 4 canonical models including gemini-helium.
    let models_resp = gw
        .handle_with_remote(
            Request::builder()
                .method("GET")
                .uri("/v1/models")
                .header("Host", "127.0.0.1:47821")
                .header("Authorization", format!("Bearer {api_key}"))
                .body(Body::empty())
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(models_resp.status(), StatusCode::OK);
    let models_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(models_resp.into_body(), 65_536)
            .await
            .unwrap(),
    )
    .unwrap();
    let ids: Vec<&str> = models_json["data"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|m| m["id"].as_str())
        .collect();
    assert_eq!(ids.len(), 4, "expected 4 canonical models: {ids:?}");
    assert!(
        ids.contains(&"gemini-helium"),
        "missing gemini-helium: {ids:?}"
    );

    // Aliases resolve to mode_category 1 (gemini-helium).
    let policy = ThinkingPolicy::default();
    let limits = PromptToolLimits::default();
    for alias in [
        "gemini-helium",
        "gemini-4-helium",
        "gemini-hydrogen",
        "gemini-4-hydrogen",
        "gemini-2.5-flash",
    ] {
        let norm = normalize_chat_request_with_limits(
            &json!({
                "model": alias,
                "messages": [{"role": "user", "content": "hi"}]
            }),
            policy,
            limits,
        )
        .unwrap();
        assert_eq!(norm.model.id, "gemini-helium", "alias {alias}");
        assert_eq!(norm.model.mode_category, 1, "alias {alias}");
    }

    // MCP tools/list exposes upgraded ask_gemini, gemini_search, and gemini_task_start schemas.
    let mcp_call = |payload: Value| {
        let gw = Arc::clone(&gw);
        let api_key = api_key.clone();
        async move {
            let resp = gw
                .handle_with_remote(
                    Request::builder()
                        .method("POST")
                        .uri("/mcp")
                        .header("Host", "127.0.0.1:47821")
                        .header("Authorization", format!("Bearer {api_key}"))
                        .header("Content-Type", "application/json")
                        .header("Accept", "application/json")
                        .header("MCP-Protocol-Version", "2025-11-25")
                        .body(Body::from(payload.to_string()))
                        .unwrap(),
                    lo,
                )
                .await;
            assert_eq!(resp.status(), StatusCode::OK);
            serde_json::from_slice::<Value>(
                &axum::body::to_bytes(resp.into_body(), 131_072)
                    .await
                    .unwrap(),
            )
            .unwrap()
        }
    };

    let list = mcp_call(json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/list",
        "params": {}
    }))
    .await;
    let tools = list["result"]["tools"].as_array().unwrap();
    let find_tool = |name: &str| tools.iter().find(|t| t["name"] == name).unwrap();
    let ask = find_tool("ask_gemini");
    assert!(ask["inputSchema"]["properties"]["native_search"].is_object());
    let search = find_tool("gemini_search");
    assert!(search["inputSchema"]["properties"]["model"].is_object());
    assert!(search["inputSchema"]["properties"]["thinking_level"].is_object());
    assert!(search["inputSchema"]["properties"]["mode"].is_object());
    let task_start = find_tool("gemini_task_start");
    assert!(task_start["inputSchema"]["properties"]["native_search"].is_object());

    // Live loopback MCP gemini_search (mode: auto, model: gemini-neon) succeeds.
    let r_auto = mcp_call(json!({
        "jsonrpc": "2.0",
        "id": 2,
        "method": "tools/call",
        "params": {
            "name": "gemini_search",
            "arguments": {
                "query": "latest helium news",
                "model": "gemini-neon",
                "mode": "auto"
            }
        }
    }))
    .await;
    assert_ne!(r_auto["result"]["isError"], json!(true), "{r_auto}");
    assert!(
        r_auto["result"]["_meta"]["nativeSearch"].is_object(),
        "{r_auto}"
    );

    // Live loopback MCP ask_gemini (model: gemini-helium, native_search: true) succeeds with _meta.nativeSearch.
    let r_hel = mcp_call(json!({
        "jsonrpc": "2.0",
        "id": 3,
        "method": "tools/call",
        "params": {
            "name": "ask_gemini",
            "arguments": {
                "prompt": "search helium",
                "model": "gemini-helium",
                "thinking_level": 1,
                "native_search": true
            }
        }
    }))
    .await;
    assert_ne!(r_hel["result"]["isError"], json!(true), "{r_hel}");
    assert!(
        r_hel["result"]["_meta"]["nativeSearch"].is_object(),
        "{r_hel}"
    );
}

#[tokio::test]
async fn model_downgrade_rejected_failover_pacing_and_single_account_backoff() {
    use gemini_gateway::wire::protobuf::{length_delimited, varint_field};
    use gemini_gateway::wire::robin::encode_grpc_frame;

    let fallback_frame = {
        let display = length_delimited(1, b"Downgraded reply").unwrap();
        let mut m = length_delimited(1, b"rc_dg_fb").unwrap();
        m.extend_from_slice(&length_delimited(2, &display).unwrap());
        let mut c = length_delimited(1, &m).unwrap();
        c.extend_from_slice(&varint_field(11, 1).unwrap());
        c.extend_from_slice(&varint_field(41, 3).unwrap());
        encode_grpc_frame(&length_delimited(1003, &length_delimited(1, &c).unwrap()).unwrap())
            .unwrap()
    };

    // Part A: Multi-account quota failover + per-model downgrade cooling (does not block gemini-helium).
    let a1_hits = Arc::new(AtomicUsize::new(0));
    let a2_hits = Arc::new(AtomicUsize::new(0));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let a1_srv = Arc::clone(&a1_hits);
    let a2_srv = Arc::clone(&a2_hits);
    let fb_srv = fallback_frame.clone();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let a1_srv = Arc::clone(&a1_srv);
            let a2_srv = Arc::clone(&a2_srv);
            let fb_srv = fb_srv.clone();
            tokio::spawn(async move {
                let Ok(mut conn) = h2::server::handshake(stream).await else {
                    return;
                };
                while let Some(Ok((req, mut respond))) = conn.accept().await {
                    let a1_srv = Arc::clone(&a1_srv);
                    let a2_srv = Arc::clone(&a2_srv);
                    let fb_srv = fb_srv.clone();
                    let auth = req
                        .headers()
                        .get("authorization")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("")
                        .to_string();
                    tokio::spawn(async move {
                        let mut body = req.into_body();
                        let mut raw = Vec::new();
                        while let Some(Ok(chunk)) = body.data().await {
                            raw.extend_from_slice(&chunk);
                            let _ = body.flow_control().release_capacity(chunk.len());
                        }
                        let is_helium = String::from_utf8_lossy(&raw).contains("HELIUM_CHECK");
                        let resp = Response::builder()
                            .status(200)
                            .header("content-type", "application/grpc")
                            .body(())
                            .unwrap();
                        if let Ok(mut send) = respond.send_response(resp, false) {
                            let frame = if auth.contains("tok_1") {
                                a1_srv.fetch_add(1, Ordering::SeqCst);
                                if is_helium {
                                    text_frame("Helium on a1 ok", Some(1), None)
                                } else {
                                    fb_srv
                                }
                            } else {
                                a2_srv.fetch_add(1, Ordering::SeqCst);
                                text_frame("Neon on a2 ok", Some(3), None)
                            };
                            let _ = send.send_data(Bytes::from(frame), false);
                            let _ = send.send_data(Bytes::from(done_frame()), false);
                            let mut trailers = http::HeaderMap::new();
                            trailers.insert("grpc-status", "0".parse().unwrap());
                            let _ = send.send_trailers(trailers);
                        }
                    });
                }
            });
        }
    });

    let dir = TempDir::new("dg-multi");
    let (gw, api_key) = make_gw(
        dir.path(),
        addr,
        PoolPolicy {
            allow_failover: false,
            allow_quota_failover: true,
            ..Default::default()
        },
        &json!({}),
        vec![
            json!({ "id": "acct_1", "enabled": true, "priority": 0, "refreshToken": "rt1", "accessToken": "tok_1" }),
            json!({ "id": "acct_2", "enabled": true, "priority": 1, "refreshToken": "rt2", "accessToken": "tok_2" }),
        ],
        EnvSnapshot::default(),
    );
    let lo = Some(IpAddr::V4(Ipv4Addr::LOCALHOST));
    let send_chat = |model: &str, prompt: &str| {
        let gw = Arc::clone(&gw);
        let api_key = api_key.clone();
        let body = json!({ "model": model, "messages": [{"role": "user", "content": prompt}] });
        async move {
            let resp = gw
                .handle_with_remote(
                    Request::builder()
                        .method("POST")
                        .uri("/v1/chat/completions")
                        .header("Host", "127.0.0.1:47821")
                        .header("Authorization", format!("Bearer {api_key}"))
                        .header("Content-Type", "application/json")
                        .body(Body::from(body.to_string()))
                        .unwrap(),
                    lo,
                )
                .await;
            let status = resp.status();
            let v: Value = serde_json::from_slice(
                &axum::body::to_bytes(resp.into_body(), 65_536)
                    .await
                    .unwrap(),
            )
            .unwrap();
            (status, v)
        }
    };

    // Request 1: acct_1 returns MODEL_DOWNGRADE_REJECTED -> fails over under allow_quota_failover to acct_2.
    let (st1, b1) = send_chat("gemini-neon", "NEON_1").await;
    assert_eq!(st1, StatusCode::OK, "{b1}");
    assert_eq!(b1["choices"][0]["message"]["content"], "Neon on a2 ok");
    assert_eq!(a1_hits.load(Ordering::SeqCst), 1);
    assert_eq!(a2_hits.load(Ordering::SeqCst), 1);

    // Request 2: acct_1 is downgrade-cooled for gemini-neon -> routes straight to acct_2 without hitting acct_1.
    let (st2, b2) = send_chat("gemini-neon", "NEON_2").await;
    assert_eq!(st2, StatusCode::OK, "{b2}");
    assert_eq!(
        a1_hits.load(Ordering::SeqCst),
        1,
        "acct_1 should be skipped for neon"
    );
    assert_eq!(a2_hits.load(Ordering::SeqCst), 2);

    // Request 3: acct_1 is NOT blocked for gemini-helium (no account-wide cooldownUntil).
    let (st3, b3) = send_chat("gemini-helium", "HELIUM_CHECK").await;
    assert_eq!(st3, StatusCode::OK, "{b3}");
    assert_eq!(b3["choices"][0]["message"]["content"], "Helium on a1 ok");
    assert_eq!(a1_hits.load(Ordering::SeqCst), 2);

    // Part B: Single-account default settings (downgradeBackoffRetries == 1) retries once and recovers.
    let solo_hits = Arc::new(AtomicUsize::new(0));
    let solo_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let solo_addr = solo_listener.local_addr().unwrap();
    let solo_srv = Arc::clone(&solo_hits);
    let fb_solo = fallback_frame;
    tokio::spawn(async move {
        while let Ok((stream, _)) = solo_listener.accept().await {
            let solo_srv = Arc::clone(&solo_srv);
            let fb_solo = fb_solo.clone();
            tokio::spawn(async move {
                let Ok(mut conn) = h2::server::handshake(stream).await else {
                    return;
                };
                while let Some(Ok((req, mut respond))) = conn.accept().await {
                    let solo_srv = Arc::clone(&solo_srv);
                    let fb_solo = fb_solo.clone();
                    tokio::spawn(async move {
                        let mut body = req.into_body();
                        while let Some(Ok(chunk)) = body.data().await {
                            let _ = body.flow_control().release_capacity(chunk.len());
                        }
                        let attempt = solo_srv.fetch_add(1, Ordering::SeqCst);
                        let resp = Response::builder()
                            .status(200)
                            .header("content-type", "application/grpc")
                            .body(())
                            .unwrap();
                        if let Ok(mut send) = respond.send_response(resp, false) {
                            let frame = if attempt == 0 {
                                fb_solo
                            } else {
                                text_frame("Recovered verified Neon", Some(3), None)
                            };
                            let _ = send.send_data(Bytes::from(frame), false);
                            let _ = send.send_data(Bytes::from(done_frame()), false);
                            let mut trailers = http::HeaderMap::new();
                            trailers.insert("grpc-status", "0".parse().unwrap());
                            let _ = send.send_trailers(trailers);
                        }
                    });
                }
            });
        }
    });

    let dir_solo = TempDir::new("dg-solo");
    let (gw_solo, key_solo) = make_gw(
        dir_solo.path(),
        solo_addr,
        PoolPolicy {
            allow_failover: false,
            ..Default::default()
        },
        &json!({ "timeoutMs": 15000 }),
        vec![
            json!({ "id": "solo", "enabled": true, "refreshToken": "rt_s", "accessToken": "tok_s" }),
        ],
        EnvSnapshot::default(),
    );
    let resp_solo = gw_solo
        .handle_with_remote(
            Request::builder()
                .method("POST")
                .uri("/v1/chat/completions")
                .header("Host", "127.0.0.1:47821")
                .header("Authorization", format!("Bearer {key_solo}"))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({ "model": "gemini-neon", "messages": [{"role": "user", "content": "hi"}] })
                        .to_string(),
                ))
                .unwrap(),
            lo,
        )
        .await;
    assert_eq!(resp_solo.status(), StatusCode::OK);
    let body_solo: Value = serde_json::from_slice(
        &axum::body::to_bytes(resp_solo.into_body(), 65_536)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        body_solo["choices"][0]["message"]["content"],
        "Recovered verified Neon"
    );
    assert_eq!(solo_hits.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn non_temporary_chat_honors_explicit_modes_and_cleans_up_late_conversation_id() {
    use gemini_gateway::wire::protobuf::{length_delimited, parse, read_varint, varint_field};
    use gemini_gateway::wire::robin::{decode_grpc_frames_bytes, encode_grpc_frame};
    use std::sync::Mutex;

    fn request_temporary_chat_field(raw: &[u8]) -> Result<Option<u64>, String> {
        let mut buf = bytes::BytesMut::from(raw);
        let frames = decode_grpc_frames_bytes(&mut buf).map_err(|e| format!("grpc: {e}"))?;
        if !buf.is_empty() {
            return Err("trailing undecoded grpc bytes".into());
        }
        let first = frames.first().ok_or("missing grpc frame")?;
        let child = |b: &[u8], num: u32| -> Result<Vec<u8>, String> {
            parse(b)
                .map_err(|e| format!("proto {num}: {e}"))?
                .into_iter()
                .find(|f| f.number == num && f.wire == 2)
                .map(|f| f.payload.to_vec())
                .ok_or_else(|| format!("missing field {num}"))
        };
        let cg = child(&child(&child(first, 1000)?, 1001)?, 1)?;
        let fs = parse(&cg).map_err(|e| format!("cg: {e}"))?;
        match fs.iter().find(|f| f.number == 31) {
            None => Ok(None),
            Some(f) if f.wire == 0 => read_varint(f.payload, 0)
                .map(|(v, _)| Some(v))
                .map_err(|e| format!("f31: {e}")),
            Some(f) => Err(format!("f31 bad wire {}", f.wire)),
        }
    }

    let seen_temp = Arc::new(Mutex::new(Vec::<Result<Option<u64>, String>>::new()));
    let deleted_cids: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let notify_del = Arc::new(tokio::sync::Notify::new());

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let st_srv = Arc::clone(&seen_temp);
    let del_srv = Arc::clone(&deleted_cids);
    let nd_srv = Arc::clone(&notify_del);
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let st_srv = Arc::clone(&st_srv);
            let del_srv = Arc::clone(&del_srv);
            let nd_srv = Arc::clone(&nd_srv);
            tokio::spawn(async move {
                let Ok(mut conn) = h2::server::handshake(stream).await else {
                    return;
                };
                while let Some(Ok((req, mut respond))) = conn.accept().await {
                    let path = req.uri().path().to_string();
                    let st_srv = Arc::clone(&st_srv);
                    let del_srv = Arc::clone(&del_srv);
                    let nd_srv = Arc::clone(&nd_srv);
                    tokio::spawn(async move {
                        let mut body = req.into_body();
                        let mut raw = Vec::new();
                        while let Some(Ok(chunk)) = body.data().await {
                            raw.extend_from_slice(&chunk);
                            let _ = body.flow_control().release_capacity(chunk.len());
                        }
                        let resp = Response::builder()
                            .status(200)
                            .header("content-type", "application/grpc")
                            .body(())
                            .unwrap();
                        if let Ok(mut send) = respond.send_response(resp, false) {
                            if path.ends_with("DeleteConversation") {
                                let mut buf = bytes::BytesMut::from(raw.as_slice());
                                if let Ok(fs) = decode_grpc_frames_bytes(&mut buf)
                                    && let Some(first) = fs.first()
                                    && let Ok(parsed) = parse(first)
                                    && let Some(f1) =
                                        parsed.iter().find(|f| f.number == 1 && f.wire == 2)
                                    && let Ok(cid) = std::str::from_utf8(f1.payload)
                                {
                                    del_srv.lock().unwrap().push(cid.to_string());
                                    nd_srv.notify_waiters();
                                }
                                let _ = send
                                    .send_data(Bytes::from(encode_grpc_frame(&[]).unwrap()), false);
                            } else {
                                let field31 = request_temporary_chat_field(&raw);
                                let is_temp = field31 == Ok(Some(1));
                                st_srv.lock().unwrap().push(field31);
                                let mode = if is_temp { 6 } else { 1 };
                                // Frame 1: completed (c.9=1) with empty c.2, followed by late Frame 2 with c.2.1 = c_latecleanup01.
                                let display = length_delimited(1, b"Verified reply").unwrap();
                                let mut m = length_delimited(1, b"rc_nontemp").unwrap();
                                m.extend_from_slice(&length_delimited(2, &display).unwrap());
                                let mut c1 = length_delimited(1, &m).unwrap();
                                c1.extend_from_slice(&varint_field(9, 1).unwrap());
                                c1.extend_from_slice(&varint_field(41, mode).unwrap());
                                let f1 = encode_grpc_frame(
                                    &length_delimited(1003, &length_delimited(1, &c1).unwrap())
                                        .unwrap(),
                                )
                                .unwrap();
                                let _ = send.send_data(Bytes::from(f1), false);
                                if !is_temp {
                                    let mut c2 = length_delimited(1, &m).unwrap();
                                    let cid_field =
                                        length_delimited(1, b"c_latecleanup01").unwrap();
                                    c2.extend_from_slice(&length_delimited(2, &cid_field).unwrap());
                                    c2.extend_from_slice(&varint_field(9, 1).unwrap());
                                    c2.extend_from_slice(&varint_field(41, mode).unwrap());
                                    let f2 = encode_grpc_frame(
                                        &length_delimited(1003, &length_delimited(1, &c2).unwrap())
                                            .unwrap(),
                                    )
                                    .unwrap();
                                    let _ = send.send_data(Bytes::from(f2), false);
                                }
                                let _ = send.send_data(Bytes::from(done_frame()), false);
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

    let dir = TempDir::new("non-temp-cleanup");
    let (gw, api_key) = make_gw(
        dir.path(),
        addr,
        PoolPolicy::default(),
        &json!({}),
        vec![json!({ "id": "a1", "enabled": true, "refreshToken": "rt1", "accessToken": "tok1" })],
        EnvSnapshot::default(),
    );
    let lo = Some(IpAddr::V4(Ipv4Addr::LOCALHOST));

    let chat_req = |model: &str| {
        Request::builder()
            .method("POST")
            .uri("/v1/chat/completions")
            .header("Host", "127.0.0.1:47821")
            .header("Authorization", format!("Bearer {api_key}"))
            .header("Content-Type", "application/json")
            .body(Body::from(
                json!({ "model": model, "messages": [{"role": "user", "content": "hi"}] })
                    .to_string(),
            ))
            .unwrap()
    };

    // 1. gemini-helium (unary) omits temporary_chat and triggers background DeleteConversation.
    let r1 = gw.handle_with_remote(chat_req("gemini-helium"), lo).await;
    assert_eq!(r1.status(), StatusCode::OK);
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(3);
    while deleted_cids.lock().unwrap().is_empty() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "expected background DeleteConversation"
        );
        let _ =
            tokio::time::timeout(std::time::Duration::from_millis(50), notify_del.notified()).await;
    }
    assert_eq!(*deleted_cids.lock().unwrap(), vec!["c_latecleanup01"]);

    // 2. gemini-flash-lite (mode 6) still sends temporary_chat = true.
    let r2 = gw
        .handle_with_remote(chat_req("gemini-flash-lite"), lo)
        .await;
    assert_eq!(r2.status(), StatusCode::OK);
    assert_eq!(*seen_temp.lock().unwrap(), vec![Ok(None), Ok(Some(1))]);
}

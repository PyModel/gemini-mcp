#![cfg(test)]

//! Prefixed API path aliases (`/openai/v1`, `/claude/v1`, `/gemini/v1beta`), `GET /v1/models/{id}`
//! and the Anthropic-format `GET /claude/v1/models` catalog.

mod support;

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;

use axum::body::Body;
use axum::http::{HeaderMap, HeaderValue, Request, Response, StatusCode};
use bytes::Bytes;
use gemini_gateway::gateway::environment::EnvSnapshot;
use gemini_gateway::gateway::http::GatewayApp;
use gemini_gateway::gateway::pool::PoolPolicy;
use serde_json::{Value, json};
use support::{TempDir, done_frame, make_gw, text_frame};
use tokio::net::TcpListener;

const HOST: &str = "127.0.0.1:47821";
const REPLY: &str = "Alias reply";

/// Loopback HTTP/2 upstream that answers every turn with one text frame and a done marker.
async fn spawn_upstream() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((tcp, _)) = listener.accept().await {
            tokio::spawn(async move {
                let Ok(mut conn) = h2::server::handshake(tcp).await else {
                    return;
                };
                while let Some(Ok((req, mut respond))) = conn.accept().await {
                    tokio::spawn(async move {
                        let mut body = req.into_body();
                        while let Some(Ok(c)) = body.data().await {
                            let _ = body.flow_control().release_capacity(c.len());
                        }
                        let resp = Response::builder()
                            .status(200)
                            .header("content-type", "application/grpc")
                            .body(())
                            .unwrap();
                        let Ok(mut send) = respond.send_response(resp, false) else {
                            return;
                        };
                        let mut payload = text_frame(REPLY, None, None);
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
    addr
}

struct Harness {
    gw: Arc<GatewayApp>,
    key: String,
    _tmp: TempDir,
}

async fn harness(tag: &str) -> Harness {
    let addr = spawn_upstream().await;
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
    Harness { gw, key, _tmp: tmp }
}

/// One request shape: method, URI, credential header and JSON body.
#[derive(Clone)]
struct Call {
    method: &'static str,
    uri: String,
    auth: Option<Credential>,
    body: Option<Value>,
}

impl Harness {
    async fn send_with_hosts(&self, call: &Call, hosts: &[&str]) -> (StatusCode, Value) {
        let mut builder = Request::builder()
            .method(call.method)
            .uri(call.uri.as_str());
        for host in hosts {
            builder = builder.header("Host", *host);
        }
        if let Some((name, value)) = &call.auth {
            builder = builder.header(*name, value.as_str());
        }
        let body = match &call.body {
            Some(b) => {
                builder = builder.header("Content-Type", "application/json");
                Body::from(b.to_string())
            }
            None => Body::empty(),
        };
        let resp = self
            .gw
            .handle_with_remote(
                builder.body(body).unwrap(),
                Some(IpAddr::V4(Ipv4Addr::LOCALHOST)),
            )
            .await;
        let status = resp.status();
        let bytes = axum::body::to_bytes(resp.into_body(), 1 << 20)
            .await
            .unwrap();
        let value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
        (status, value)
    }

    async fn send(&self, call: &Call) -> (StatusCode, Value) {
        self.send_with_hosts(call, &[HOST]).await
    }

    fn bearer(&self) -> Credential {
        ("Authorization", format!("Bearer {}", self.key))
    }

    fn x_api_key(&self) -> Credential {
        ("x-api-key", self.key.clone())
    }

    fn goog_key(&self) -> Credential {
        ("x-goog-api-key", self.key.clone())
    }

    async fn get(&self, uri: &str, auth: Option<Credential>) -> (StatusCode, Value) {
        self.send(&Call {
            method: "GET",
            uri: uri.into(),
            auth,
            body: None,
        })
        .await
    }

    async fn recorded_paths(&self) -> Vec<String> {
        let session = self
            .gw
            .handle_with_remote(
                Request::builder()
                    .uri("/admin/api/session")
                    .header("Host", HOST)
                    .body(Body::empty())
                    .unwrap(),
                Some(IpAddr::V4(Ipv4Addr::LOCALHOST)),
            )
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
            .handle_with_remote(
                Request::builder()
                    .uri("/admin/api/overview")
                    .header("Host", HOST)
                    .header("Cookie", cookie)
                    .body(Body::empty())
                    .unwrap(),
                Some(IpAddr::V4(Ipv4Addr::LOCALHOST)),
            )
            .await;
        let bytes = axum::body::to_bytes(resp.into_body(), 1 << 20)
            .await
            .unwrap();
        let overview: Value = serde_json::from_slice(&bytes).unwrap();
        overview["requests"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| r["path"].as_str().unwrap().to_string())
            .collect()
    }
}

/// A header name and value that authenticate one request.
type Credential = (&'static str, String);

/// Method, alias prefix, bare path, credential and JSON body of one aliased request.
type AliasCase = (
    &'static str,
    &'static str,
    &'static str,
    Option<Credential>,
    Option<Value>,
);

/// Prefixed and bare forms of every API family, with valid credentials.
fn alias_pairs(h: &Harness) -> Vec<(Call, Call)> {
    let chat = json!({ "model": "gemini-neon", "messages": [{ "role": "user", "content": "hi" }] });
    let anthropic = json!({
        "model": "claude-sonnet-4-5", "max_tokens": 32,
        "messages": [{ "role": "user", "content": "hi" }]
    });
    let vertex = json!({ "contents": [{ "role": "user", "parts": [{ "text": "hi" }] }] });
    let cases: Vec<AliasCase> = vec![
        (
            "POST",
            "/openai",
            "/v1/chat/completions",
            Some(h.bearer()),
            Some(chat),
        ),
        (
            "POST",
            "/openai",
            "/v1/responses",
            Some(h.bearer()),
            Some(json!({ "model": "gemini-neon", "input": "hi" })),
        ),
        ("GET", "/openai", "/v1/models", Some(h.bearer()), None),
        (
            "POST",
            "/claude",
            "/v1/messages",
            Some(h.x_api_key()),
            Some(anthropic.clone()),
        ),
        (
            "POST",
            "/claude",
            "/v1/messages/count_tokens",
            Some(h.x_api_key()),
            Some(anthropic),
        ),
        ("GET", "/gemini", "/v1beta/models", Some(h.goog_key()), None),
        (
            "POST",
            "/gemini",
            "/v1beta/models/gemini-neon:generateContent",
            Some(h.goog_key()),
            Some(vertex.clone()),
        ),
        (
            "POST",
            "/gemini",
            "/v1beta/models/gemini-hydrogen:countTokens",
            Some(h.goog_key()),
            Some(vertex),
        ),
    ];
    cases
        .into_iter()
        .map(|(method, prefix, path, auth, body)| {
            let bare = Call {
                method,
                uri: path.into(),
                auth,
                body,
            };
            let prefixed = Call {
                uri: format!("{prefix}{path}"),
                ..bare.clone()
            };
            (prefixed, bare)
        })
        .collect()
}

/// Drops per-request identifiers so two equivalent responses compare equal.
fn stable(value: &Value) -> Value {
    match value {
        Value::Object(map) => Value::Object(
            map.iter()
                .filter(|(k, _)| {
                    !matches!(k.as_str(), "id" | "created" | "created_at" | "responseId")
                })
                .map(|(k, v)| (k.clone(), stable(v)))
                .collect(),
        ),
        Value::Array(items) => Value::Array(items.iter().map(stable).collect()),
        other => other.clone(),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn prefixed_aliases_reach_the_same_handlers_with_identical_checks() {
    let h = harness("alias-same").await;
    for (prefixed, bare) in alias_pairs(&h) {
        let (bare_status, bare_body) = h.send(&bare).await;
        let (alias_status, alias_body) = h.send(&prefixed).await;
        assert_eq!(bare_status, StatusCode::OK, "{} -> {bare_body}", bare.uri);
        assert_eq!(
            alias_status,
            StatusCode::OK,
            "{} -> {alias_body}",
            prefixed.uri
        );
        assert_eq!(stable(&alias_body), stable(&bare_body), "{}", prefixed.uri);

        // Auth applies identically: no credential is the same 401.
        let anonymous = |call: &Call| Call {
            auth: None,
            ..call.clone()
        };
        let (bare_status, bare_err) = h.send(&anonymous(&bare)).await;
        let (alias_status, alias_err) = h.send(&anonymous(&prefixed)).await;
        assert_eq!(bare_status, StatusCode::UNAUTHORIZED, "{}", bare.uri);
        assert_eq!(
            (alias_status, alias_err),
            (bare_status, bare_err),
            "{}",
            prefixed.uri
        );

        // Host checks apply identically: API routes accept a foreign Host, reject a bad one.
        for hosts in [&["evil.example:47821"][..], &["bad host"], &[HOST, HOST]] {
            let bare_result = h.send_with_hosts(&anonymous(&bare), hosts).await;
            let alias_result = h.send_with_hosts(&anonymous(&prefixed), hosts).await;
            assert_eq!(
                alias_result, bare_result,
                "{} with Host {hosts:?}",
                prefixed.uri
            );
        }
    }

    // Query strings survive the rewrite: `?key=` authenticates Gemini, others still reject it.
    let (status, body) = h
        .get(&format!("/gemini/v1beta/models?key={}", h.key), None)
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, body) = h.get("/openai/v1/models?limit=5", Some(h.bearer())).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body["error"]["code"], json!("UNSUPPORTED_QUERY_PARAMETER"));

    // Telemetry records the canonical route for an aliased request.
    let paths = h.recorded_paths().await;
    assert!(
        paths.iter().any(|p| p == "/v1/chat/completions"),
        "{paths:?}"
    );
    assert!(paths.iter().all(|p| !p.starts_with("/openai")), "{paths:?}");

    // Shutdown applies to aliased API routes too.
    h.gw.begin_shutdown();
    for uri in [
        "/v1/models",
        "/openai/v1/models",
        "/claude/v1/models",
        "/gemini/v1beta/models",
    ] {
        let (status, _) = h.get(uri, Some(h.bearer())).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{uri}");
    }
}

#[tokio::test]
async fn unknown_prefixed_paths_404_like_unknown_bare_paths() {
    let h = harness("alias-unknown").await;
    let pairs = [
        ("/openai/v1/nope", "/v1/nope"),
        ("/claude/v1/nope", "/v1/nope"),
        ("/openai/v1", "/v1"),
        ("/openai/v2/models", "/v2/models"),
        ("/gemini/v1beta/nope", "/v1beta/nope"),
        ("/gemini/v1/models", "/nope"),
        ("/openai/v1beta/models", "/nope"),
        ("/claude/v1beta/models", "/nope"),
        ("/openai", "/nope"),
        ("/openai/", "/nope"),
        ("/openaiv1/models", "/nope"),
    ];
    for (prefixed, bare) in pairs {
        let (bare_status, bare_body) = h.get(bare, Some(h.bearer())).await;
        let (alias_status, alias_body) = h.get(prefixed, Some(h.bearer())).await;
        assert_eq!(bare_status, StatusCode::NOT_FOUND, "{bare} -> {bare_body}");
        assert_eq!(
            alias_status,
            StatusCode::NOT_FOUND,
            "{prefixed} -> {alias_body}"
        );
        assert_eq!(
            alias_body["error"]["code"], bare_body["error"]["code"],
            "{prefixed}"
        );
    }
}

#[tokio::test]
async fn get_model_by_id_returns_the_list_entry_or_model_not_found() {
    let h = harness("model-id").await;
    let (status, list) = h.get("/v1/models", Some(h.bearer())).await;
    assert_eq!(status, StatusCode::OK);
    let entries = list["data"].as_array().unwrap();
    assert_ne!(entries.as_slice(), &[] as &[Value]);
    for entry in entries {
        let id = entry["id"].as_str().unwrap();
        for prefix in ["", "/openai"] {
            let (status, model) = h
                .get(&format!("{prefix}/v1/models/{id}"), Some(h.bearer()))
                .await;
            assert_eq!(status, StatusCode::OK, "{prefix} {id}");
            assert_eq!(&model, entry, "{prefix} {id}");
        }
    }
    // The list does not resolve aliases, so neither does the lookup.
    for missing in [
        "gpt-4",
        "gemini-argon",
        "models%2Fgemini-neon",
        "gemini-neon@think=low",
    ] {
        let (status, body) = h
            .get(&format!("/v1/models/{missing}"), Some(h.bearer()))
            .await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{missing}");
        assert_eq!(body["error"]["code"], json!("model_not_found"), "{missing}");
        assert_eq!(body["error"]["type"], json!("invalid_request_error"));
        assert_eq!(body["error"]["param"], json!("model"));
        assert!(
            body["error"]["message"]
                .as_str()
                .unwrap()
                .contains("model_not_found")
        );
    }
    let (status, body) = h.get("/v1/models/gemini-neon", None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(body["error"]["code"], json!("API_KEY_REQUIRED"));
}

#[tokio::test]
async fn claude_models_list_uses_the_anthropic_format() {
    let h = harness("claude-models").await;
    let (_, openai) = h.get("/v1/models", Some(h.bearer())).await;
    assert_eq!(
        openai["object"],
        json!("list"),
        "bare /v1/models stays OpenAI"
    );
    let ids: Vec<&str> = openai["data"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["id"].as_str().unwrap())
        .collect();

    for auth in [Some(h.x_api_key()), Some(h.bearer())] {
        let (status, list) = h.get("/claude/v1/models", auth).await;
        assert_eq!(status, StatusCode::OK, "{list}");
        let data = list["data"].as_array().unwrap();
        let listed: Vec<&str> = data.iter().map(|m| m["id"].as_str().unwrap()).collect();
        assert_eq!(listed, ids);
        for model in data {
            assert_eq!(model["type"], json!("model"));
            assert_eq!(model["display_name"], model["id"]);
            assert_eq!(model["created_at"], json!("1970-01-01T00:00:00Z"));
            assert_eq!(model.as_object().unwrap().len(), 4, "{model}");
        }
        assert_eq!(list["has_more"], json!(false));
        assert_eq!(list["first_id"], json!(ids.first().unwrap()));
        assert_eq!(list["last_id"], json!(ids.last().unwrap()));
    }

    let (status, model) = h
        .get("/claude/v1/models/gemini-carbon", Some(h.x_api_key()))
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        model,
        json!({
            "type": "model", "id": "gemini-carbon", "display_name": "gemini-carbon",
            "created_at": "1970-01-01T00:00:00Z"
        })
    );
    let (status, err) = h
        .get("/claude/v1/models/claude-opus-4-6", Some(h.x_api_key()))
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(err["type"], json!("error"));
    assert_eq!(err["error"]["type"], json!("not_found_error"));

    let (status, err) = h.get("/claude/v1/models", None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(err["type"], json!("error"));
    assert_eq!(err["error"]["type"], json!("authentication_error"));
}

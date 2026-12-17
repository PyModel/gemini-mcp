//! Harness shared by the per-key crates: a loopback HTTP/2 upstream that records which account
//! token each turn used and its native thinking level and mode, two routable accounts, an admin
//! session and request helpers.

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::{Arc, Mutex};

use axum::body::Body;
use axum::http::{HeaderMap, HeaderValue, Request, Response, StatusCode};
use bytes::Bytes;
use gemini_gateway::gateway::environment::EnvSnapshot;
use gemini_gateway::gateway::http::GatewayApp;
use gemini_gateway::gateway::pool::PoolPolicy;
use gemini_gateway::wire::protobuf::{FieldRequirement, singular};
use gemini_gateway::wire::robin::{decode_grpc_frames, decode_scalar_field};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::Barrier;

use super::support::{TempDir, done_frame, make_gw, text_frame};

const HOST: &str = "127.0.0.1:47821";
pub const ORIGIN: &str = "http://127.0.0.1:47821";

/// One native turn the upstream received: the account bearer token and, when the request
/// decoded, its `(thinking_level, mode_category)` (`ClientGenerate.48` and `.47`).
pub type NativeTurn = (String, Option<(u64, u64)>);

/// Native turns the upstream saw, in arrival order.
#[derive(Clone, Default)]
pub struct UpstreamLog(Arc<Mutex<Vec<NativeTurn>>>);

impl UpstreamLog {
    pub fn turns(&self) -> Vec<NativeTurn> {
        self.0.lock().unwrap().clone()
    }

    pub fn tokens(&self) -> Vec<String> {
        self.turns().into_iter().map(|(token, _)| token).collect()
    }
}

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

/// Starts the mock upstream. With `hold`, every turn waits at the barrier before it answers,
/// so callers can keep several requests in flight at once.
async fn spawn_upstream(hold: Option<Arc<Barrier>>) -> (SocketAddr, UpstreamLog) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let log = UpstreamLog::default();
    let log_bg = log.clone();
    tokio::spawn(async move {
        while let Ok((tcp, _)) = listener.accept().await {
            let log = log_bg.clone();
            let hold = hold.clone();
            tokio::spawn(async move {
                let Ok(mut conn) = h2::server::handshake(tcp).await else {
                    return;
                };
                while let Some(Ok((req, mut respond))) = conn.accept().await {
                    let log = log.clone();
                    let hold = hold.clone();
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
                        log.0
                            .lock()
                            .unwrap()
                            .push((token, native_turn_levels(&raw)));
                        if let Some(barrier) = hold {
                            barrier.wait().await;
                        }
                        let resp = Response::builder()
                            .status(200)
                            .header("content-type", "application/grpc")
                            .body(())
                            .unwrap();
                        let Ok(mut send) = respond.send_response(resp, false) else {
                            return;
                        };
                        let mut payload = text_frame("Key reply", None, None);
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
    (addr, log)
}

/// Two signed-in Pro accounts; `acct_a` has the higher routing priority.
pub fn two_accounts() -> Vec<Value> {
    ["a", "b"]
        .iter()
        .zip(1u64..)
        .map(|(name, priority)| {
            json!({
                "id": format!("acct_{name}"), "label": name, "enabled": true,
                "refreshToken": format!("rt_{name}"), "accessToken": format!("tok_{name}"),
                "priority": priority,
                "subscription": { "source": "official", "status": "ok", "tier": "pro" }
            })
        })
        .collect()
}

pub fn chat(model: &str) -> Value {
    json!({ "model": model, "messages": [{ "role": "user", "content": "hi" }] })
}

pub struct Harness {
    pub gw: Arc<GatewayApp>,
    pub upstream: UpstreamLog,
    pub tmp: TempDir,
    pub cookie: String,
    csrf: String,
}

pub async fn harness(tag: &str, accounts: Vec<Value>, hold: Option<Arc<Barrier>>) -> Harness {
    harness_in(TempDir::new(tag), accounts, hold).await
}

/// Builds the gateway on `tmp`, loading any `state/state.json` the test seeded there.
pub async fn harness_in(tmp: TempDir, accounts: Vec<Value>, hold: Option<Arc<Barrier>>) -> Harness {
    harness_with_env(tmp, accounts, hold, EnvSnapshot::default()).await
}

/// [`harness_in`] with the gateway environment `env`, such as `GATEWAY_TOKEN_PRICES`.
pub async fn harness_with_env(
    tmp: TempDir,
    accounts: Vec<Value>,
    hold: Option<Arc<Barrier>>,
    env: EnvSnapshot,
) -> Harness {
    let (addr, upstream) = spawn_upstream(hold).await;
    let (gw, _edge_key) = make_gw(
        tmp.path(),
        addr,
        PoolPolicy::default(),
        &json!({}),
        accounts,
        env,
    );
    let mut h = Harness {
        gw,
        upstream,
        tmp,
        cookie: String::new(),
        csrf: String::new(),
    };
    let resp = h.raw("GET", "/admin/api/session", &[], None).await;
    h.cookie = resp
        .headers()
        .get("set-cookie")
        .unwrap()
        .to_str()
        .unwrap()
        .split(';')
        .next()
        .unwrap()
        .to_string();
    let session: Value = serde_json::from_slice(
        &axum::body::to_bytes(resp.into_body(), 1 << 16)
            .await
            .unwrap(),
    )
    .unwrap();
    h.csrf = session["csrf"].as_str().unwrap().to_string();
    h
}

impl Harness {
    pub async fn raw(
        &self,
        method: &str,
        uri: &str,
        headers: &[(&str, &str)],
        body: Option<&Value>,
    ) -> axum::response::Response {
        let mut builder = Request::builder()
            .method(method)
            .uri(uri)
            .header("Host", HOST);
        for (name, value) in headers {
            builder = builder.header(*name, *value);
        }
        let body = match body {
            Some(b) => {
                builder = builder.header("Content-Type", "application/json");
                Body::from(b.to_string())
            }
            None => Body::empty(),
        };
        self.gw
            .handle_with_remote(
                builder.body(body).unwrap(),
                Some(IpAddr::V4(Ipv4Addr::LOCALHOST)),
            )
            .await
    }

    /// Sends one business request with a single credential header such as
    /// `("Authorization", "Bearer gsk_...")`, `("x-api-key", ..)` or `("x-goog-api-key", ..)`.
    pub async fn call(
        &self,
        method: &str,
        uri: &str,
        credential: (&str, &str),
        body: Option<&Value>,
    ) -> (StatusCode, Value) {
        let resp = self.raw(method, uri, &[credential], body).await;
        let status = resp.status();
        let bytes = axum::body::to_bytes(resp.into_body(), 1 << 22)
            .await
            .unwrap();
        (
            status,
            serde_json::from_slice(&bytes).unwrap_or(Value::Null),
        )
    }

    /// Sends an admin request with the session cookie, CSRF token and same-origin `Origin`.
    pub async fn admin(
        &self,
        method: &str,
        path: &str,
        body: Option<&Value>,
    ) -> (StatusCode, Value) {
        let headers = [
            ("Cookie", self.cookie.as_str()),
            ("X-CSRF-Token", self.csrf.as_str()),
            ("Origin", ORIGIN),
        ];
        let resp = self.raw(method, path, &headers, body).await;
        let status = resp.status();
        let bytes = axum::body::to_bytes(resp.into_body(), 1 << 22)
            .await
            .unwrap();
        (
            status,
            serde_json::from_slice(&bytes).unwrap_or(Value::Null),
        )
    }

    /// Creates one key through the Admin API and returns `(id, plaintext)`.
    pub async fn issue_key(&self, spec: &Value) -> (String, String) {
        let (status, body) = self.admin("POST", "/admin/api/keys", Some(spec)).await;
        assert_eq!(status, StatusCode::CREATED, "{body}");
        (
            body["id"].as_str().unwrap().to_string(),
            body["key"].as_str().unwrap().to_string(),
        )
    }

    /// Returns the Admin API list entry for `id`.
    pub async fn key_entry(&self, id: &str) -> Value {
        let (status, body) = self.admin("GET", "/admin/api/keys", None).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        body["keys"]
            .as_array()
            .unwrap()
            .iter()
            .find(|k| k["id"] == id)
            .cloned()
            .unwrap_or(Value::Null)
    }

    /// Reads `state.json` from disk, bypassing the gateway's in-memory copy.
    pub fn state_file(&self) -> Value {
        let text = std::fs::read_to_string(self.tmp.path().join("state/state.json")).unwrap();
        serde_json::from_str(&text).unwrap()
    }
}

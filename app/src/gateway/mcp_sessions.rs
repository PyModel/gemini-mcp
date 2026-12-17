//! Stateful MCP Streamable HTTP session registry (`Mcp-Session-Id` on `POST`/`GET`/`DELETE /mcp`)
//! and optional Legacy MCP SSE transport (`GET /sse` + `POST /messages?sessionId=...`) (`G-13`, `G-17`).

use std::collections::BTreeMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use bytes::Bytes;
use serde_json::Value;
use tokio::sync::mpsc;

use crate::gateway::error::GatewayFault;
use crate::gateway::state::random_hex;

const MAX_MCP_SESSIONS: usize = 64;
const SESSION_IDLE_TTL: Duration = Duration::from_secs(30 * 60);

struct SessionEntry {
    last_seen: Instant,
    sse_tx: Option<mpsc::Sender<Result<Bytes, std::io::Error>>>,
}

/// Bounded in-memory MCP session registry supporting both Streamable HTTP `Mcp-Session-Id`
/// (`G-13`) and Legacy SSE `/sse` + `/messages` (`G-17`).
#[derive(Default)]
pub struct McpSessionManager {
    sessions: Mutex<BTreeMap<String, SessionEntry>>,
}

impl std::fmt::Debug for McpSessionManager {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("McpSessionManager").finish()
    }
}

/// Validates session IDs strictly against `^[a-z0-9_-]{8,64}$`.
#[must_use]
pub fn is_valid_session_id(raw: &str) -> bool {
    (8..=64).contains(&raw.len())
        && raw
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'-')
}

/// Whether `POST` `initialize` should mint a fresh `Mcp-Session-Id` (`POST /mcp`) or reuse
/// an already-bound Legacy SSE session (`POST /messages?sessionId=...`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum McpSessionMint {
    MintOnInitialize,
    ReuseExisting,
}

impl McpSessionManager {
    /// Creates a new MCP session and returns its `Mcp-Session-Id`.
    pub fn create_session(&self) -> Result<String, GatewayFault> {
        let mut map = self.sessions.lock()?;
        sweep_sessions(&mut map);
        if map.len() >= MAX_MCP_SESSIONS {
            return Err(GatewayFault::new("MCP_SESSION_CAPACITY", 429));
        }
        let id = format!("mcp_{}", random_hex(12));
        map.insert(
            id.clone(),
            SessionEntry {
                last_seen: Instant::now(),
                sse_tx: None,
            },
        );
        Ok(id)
    }

    /// Creates a session attached to a live SSE receiver with its initial `event: endpoint`
    /// frame queued synchronously so no `POST /messages` event can outpace it (`G-17`).
    pub fn create_sse_session(
        &self,
    ) -> Result<(String, mpsc::Receiver<Result<Bytes, std::io::Error>>), GatewayFault> {
        let mut map = self.sessions.lock()?;
        sweep_sessions(&mut map);
        if map.len() >= MAX_MCP_SESSIONS {
            return Err(GatewayFault::new("MCP_SESSION_CAPACITY", 429));
        }
        let id = format!("mcp_{}", random_hex(12));
        let (tx, rx) = mpsc::channel(32);
        let endpoint_ev = Bytes::from(format!(
            "event: endpoint\ndata: /messages?sessionId={id}\n\n"
        ));
        let _ = tx.try_send(Ok(endpoint_ev));
        map.insert(
            id.clone(),
            SessionEntry {
                last_seen: Instant::now(),
                sse_tx: Some(tx),
            },
        );
        Ok((id, rx))
    }

    /// Attaches a `GET /mcp` SSE channel to an existing `Mcp-Session-Id` (`G-13`).
    pub fn attach_sse_stream(
        &self,
        session_id: &str,
    ) -> Result<mpsc::Receiver<Result<Bytes, std::io::Error>>, GatewayFault> {
        if !is_valid_session_id(session_id) {
            return Err(GatewayFault::new("MCP_SESSION_NOT_FOUND", 404));
        }
        let mut map = self.sessions.lock()?;
        sweep_sessions(&mut map);
        let entry = map
            .get_mut(session_id)
            .ok_or_else(|| GatewayFault::new("MCP_SESSION_NOT_FOUND", 404))?;
        entry.last_seen = Instant::now();
        let (tx, rx) = mpsc::channel(32);
        let _ = tx.try_send(Ok(Bytes::from_static(b": connected\n\n")));
        entry.sse_tx = Some(tx);
        Ok(rx)
    }

    /// Verifies that a session exists and refreshes its idle TTL.
    pub fn touch(&self, session_id: &str) -> Result<(), GatewayFault> {
        if !is_valid_session_id(session_id) {
            return Err(GatewayFault::new("MCP_SESSION_NOT_FOUND", 404));
        }
        let mut map = self.sessions.lock()?;
        sweep_sessions(&mut map);
        let entry = map
            .get_mut(session_id)
            .ok_or_else(|| GatewayFault::new("MCP_SESSION_NOT_FOUND", 404))?;
        entry.last_seen = Instant::now();
        Ok(())
    }

    /// Pushes one JSON-RPC message event onto a Legacy SSE or `GET /mcp` session channel.
    pub async fn send_sse_message(
        &self,
        session_id: &str,
        payload: &Value,
    ) -> Result<(), GatewayFault> {
        let tx = {
            let mut map = self.sessions.lock()?;
            let entry = map
                .get_mut(session_id)
                .ok_or_else(|| GatewayFault::new("MCP_SESSION_NOT_FOUND", 404))?;
            entry.last_seen = Instant::now();
            entry
                .sse_tx
                .clone()
                .ok_or_else(|| GatewayFault::new("MCP_SSE_DISCONNECTED", 410))?
        };
        let encoded =
            serde_json::to_string(payload).map_err(|_| GatewayFault::new("INTERNAL_ERROR", 500))?;
        let frame = Bytes::from(format!("event: message\ndata: {encoded}\n\n"));
        tokio::time::timeout(Duration::from_secs(5), tx.send(Ok(frame)))
            .await
            .map_err(|_| GatewayFault::new("MCP_SSE_DISCONNECTED", 410))?
            .map_err(|_| GatewayFault::new("MCP_SSE_DISCONNECTED", 410))
    }

    /// Terminates a session cleanly (dropping any attached SSE sender).
    pub fn close_session(&self, session_id: &str) -> Result<bool, GatewayFault> {
        if !is_valid_session_id(session_id) {
            return Err(GatewayFault::new("MCP_SESSION_NOT_FOUND", 404));
        }
        let mut map = self.sessions.lock()?;
        Ok(map.remove(session_id).is_some())
    }

    /// Returns the number of currently active sessions (used in observability & leak tests).
    #[must_use]
    pub fn active_session_count(&self) -> usize {
        self.sessions.lock().map_or(0, |m| m.len())
    }

    /// Closes all active sessions on graceful gateway shutdown.
    pub fn close_all(&self) {
        if let Ok(mut map) = self.sessions.lock() {
            map.clear();
        }
    }
}

fn sweep_sessions(map: &mut BTreeMap<String, SessionEntry>) {
    let now = Instant::now();
    map.retain(|_, v| now.duration_since(v.last_seen) < SESSION_IDLE_TTL);
}

impl crate::gateway::http::GatewayApp {
    /// Handles optional Legacy MCP SSE transport (`GET /sse` + `POST /messages?sessionId=...`) (`G-17`).
    #[expect(clippy::too_many_arguments, reason = "HTTP route dispatcher")]
    pub(crate) async fn handle_legacy_sse_route(
        &self,
        method: &axum::http::Method,
        path: &str,
        query: Option<&str>,
        headers: &axum::http::HeaderMap,
        body: &mut Option<axum::body::Body>,
        allowed_origins: &std::collections::BTreeSet<String>,
        peer_ip: Option<std::net::IpAddr>,
    ) -> Result<axum::response::Response, GatewayFault> {
        use crate::gateway::http::{empty_response, json_response};
        use crate::gateway::security::single_header_str;
        use crate::gateway::streaming_format::ChannelByteStream;
        use axum::body::Body;
        use axum::http::{Method, StatusCode};
        use axum::response::Response;

        if let Some(orig) = single_header_str(headers, "origin", "ORIGIN_REJECTED", 403)?
            .map(str::trim)
            .filter(|s| !s.is_empty())
            && !allowed_origins.contains(orig)
        {
            return Err(GatewayFault::new("ORIGIN_REJECTED", 403));
        }
        let grant = self.authenticate_bearer_header(headers, peer_ip, path)?;
        let settings = self.store.lock()?.settings();
        if !settings.mcp_enabled {
            return Err(GatewayFault::new("MCP_DISABLED", 403));
        }

        if path == "/sse" {
            if method != Method::GET {
                return Err(GatewayFault::new("METHOD_NOT_ALLOWED", 405));
            }
            let (session_id, rx) = self.mcp_sessions.create_sse_session()?;
            return Response::builder()
                .status(StatusCode::OK)
                .header("Content-Type", "text/event-stream; charset=utf-8")
                .header("Cache-Control", "no-cache")
                .header("Connection", "keep-alive")
                .header("X-Accel-Buffering", "no")
                .header("Mcp-Session-Id", session_id.as_str())
                .body(Body::from_stream(ChannelByteStream(rx)))
                .map_err(|_| GatewayFault::new("INTERNAL_ERROR", 500));
        }

        // POST /messages?sessionId=<id>
        if method != Method::POST {
            return Err(GatewayFault::new("METHOD_NOT_ALLOWED", 405));
        }
        let session_id = query
            .and_then(|q| {
                url::form_urlencoded::parse(q.as_bytes())
                    .find(|(k, _)| k == "sessionId")
                    .map(|(_, v)| v.into_owned())
            })
            .filter(|s| is_valid_session_id(s))
            .ok_or_else(|| GatewayFault::bad_request("INVALID_SESSION_ID"))?;
        self.mcp_sessions.touch(&session_id)?;

        // Reuse the canonical POST /mcp JSON-RPC handler without minting a duplicate session (`G-17`).
        let resp = self
            .execute_mcp_jsonrpc_post(headers, body, &grant, McpSessionMint::ReuseExisting)
            .await?;
        let status = resp.status();
        if status == StatusCode::ACCEPTED {
            return Ok(empty_response(202, &[]));
        }
        let bytes = axum::body::to_bytes(resp.into_body(), 8 * 1024 * 1024)
            .await
            .map_err(|_| GatewayFault::new("INTERNAL_ERROR", 500))?;
        if let Ok(val) = serde_json::from_slice::<Value>(&bytes) {
            self.mcp_sessions
                .send_sse_message(&session_id, &val)
                .await?;
            return Ok(json_response(
                202,
                &serde_json::json!({ "accepted": true }),
                &[],
            ));
        }
        Ok(empty_response(202, &[]))
    }
}

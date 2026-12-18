//! Stateful MCP Streamable HTTP session registry (`Mcp-Session-Id` on `POST`/`GET`/`DELETE /mcp`)
//! and optional Legacy MCP SSE transport (`GET /sse` + `POST /messages?sessionId=...`) (`G-13`, `G-17`, `Wave 2`).

use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use serde_json::Value;
use tokio::sync::{mpsc, oneshot, watch};

use crate::gateway::error::GatewayFault;
use crate::gateway::state::random_hex;

const MAX_MCP_SESSIONS: usize = 64;
const SESSION_IDLE_TTL: Duration = Duration::from_secs(30 * 60);
const MCP_SSE_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(15);
const MAX_RECENT_EVENTS: usize = 32;
const MAX_RECENT_EVENT_BYTES: usize = 256 * 1024;
const LEGACY_MESSAGES_MAX_REPLY_BYTES: usize = 16 * 1024 * 1024;

fn spawn_session_sse_keepalive(
    weak: mpsc::WeakSender<Result<Bytes, std::io::Error>>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    if *shutdown_rx.borrow() {
        return;
    }
    let Ok(handle) = tokio::runtime::Handle::try_current() else {
        return;
    };
    handle.spawn(async move {
        let mut ticker = tokio::time::interval(MCP_SSE_KEEPALIVE_INTERVAL);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        ticker.tick().await;
        loop {
            tokio::select! {
                biased;
                res = shutdown_rx.changed() => {
                    if res.is_err() || *shutdown_rx.borrow() {
                        break;
                    }
                }
                _ = ticker.tick() => {
                    let Some(tx) = weak.upgrade() else {
                        break;
                    };
                    if !matches!(
                        tokio::time::timeout(
                            Duration::from_secs(5),
                            tx.send(Ok(Bytes::from_static(b": keepalive\n\n"))),
                        )
                        .await,
                        Ok(Ok(()))
                    ) {
                        break;
                    }
                }
            }
        }
    });
}

struct SessionEntry {
    owner: String,
    last_seen: Instant,
    is_legacy_sse: bool,
    sse_tx: Option<mpsc::Sender<Result<Bytes, std::io::Error>>>,
    sse_send_lock: Arc<tokio::sync::Mutex<()>>,
    next_gen: u64,
    in_flight: BTreeMap<String, (u64, oneshot::Sender<()>)>,
    next_event_id: u64,
    recent_events: VecDeque<(u64, Bytes)>,
    recent_bytes: usize,
}

impl SessionEntry {
    fn new(
        owner: String,
        is_legacy_sse: bool,
        sse_tx: Option<mpsc::Sender<Result<Bytes, std::io::Error>>>,
    ) -> Self {
        Self {
            owner,
            last_seen: Instant::now(),
            is_legacy_sse,
            sse_tx,
            sse_send_lock: Arc::new(tokio::sync::Mutex::new(())),
            next_gen: 0,
            in_flight: BTreeMap::new(),
            next_event_id: 0,
            recent_events: VecDeque::new(),
            recent_bytes: 0,
        }
    }

    fn cancel_all_in_flight(&mut self) {
        for (_, (_, tx)) in std::mem::take(&mut self.in_flight) {
            let _ = tx.send(());
        }
    }

    fn record_event(&mut self, seq: u64, frame: Bytes) {
        let len = frame.len();
        if len > MAX_RECENT_EVENT_BYTES {
            self.recent_events.clear();
            self.recent_bytes = 0;
            return;
        }
        self.recent_events.push_back((seq, frame));
        self.recent_bytes = self.recent_bytes.saturating_add(len);
        while self.recent_events.len() > MAX_RECENT_EVENTS
            || self.recent_bytes > MAX_RECENT_EVENT_BYTES
        {
            if let Some((_, old)) = self.recent_events.pop_front() {
                self.recent_bytes = self.recent_bytes.saturating_sub(old.len());
            } else {
                break;
            }
        }
    }
}

/// Result of attempting to register an in-flight JSON-RPC request ID on a session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum InFlightError {
    NotFound,
    Duplicate,
    Internal,
}

/// RAII guard unregistering an in-flight JSON-RPC request ID when it finishes or is dropped.
pub(crate) struct InFlightRequestGuard {
    manager: Arc<McpSessionManager>,
    session_id: String,
    id_key: String,
    gen_id: u64,
}

impl Drop for InFlightRequestGuard {
    fn drop(&mut self) {
        let mut map = self
            .manager
            .sessions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(entry) = map.get_mut(&self.session_id)
            && entry
                .in_flight
                .get(&self.id_key)
                .is_some_and(|(g, _)| *g == self.gen_id)
        {
            entry.in_flight.remove(&self.id_key);
        }
    }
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
    /// Creates a new owner-bound MCP session and returns its 128-bit `Mcp-Session-Id`.
    pub fn create_session(&self, owner: &str) -> Result<String, GatewayFault> {
        let mut map = self.sessions.lock()?;
        sweep_sessions(&mut map);
        if map.len() >= MAX_MCP_SESSIONS {
            return Err(GatewayFault::new("MCP_SESSION_CAPACITY", 429));
        }
        let id = format!("mcp_{}", random_hex(16));
        map.insert(
            id.clone(),
            SessionEntry::new(owner.to_string(), false, None),
        );
        Ok(id)
    }

    /// Creates a session attached to a live SSE receiver with its initial `event: endpoint`
    /// frame queued synchronously so no `POST /messages` event can outpace it (`G-17`).
    pub fn create_sse_session(
        &self,
        owner: &str,
        shutdown_rx: watch::Receiver<bool>,
    ) -> Result<(String, mpsc::Receiver<Result<Bytes, std::io::Error>>), GatewayFault> {
        let mut map = self.sessions.lock()?;
        if *shutdown_rx.borrow() {
            return Err(GatewayFault::new("SERVER_SHUTDOWN", 503).with_retry_after_secs(2));
        }
        sweep_sessions(&mut map);
        if map.len() >= MAX_MCP_SESSIONS {
            return Err(GatewayFault::new("MCP_SESSION_CAPACITY", 429));
        }
        let id = format!("mcp_{}", random_hex(16));
        let (tx, rx) = mpsc::channel(64);
        let endpoint_ev = Bytes::from(format!(
            "event: endpoint\ndata: /messages?sessionId={id}\n\n"
        ));
        let _ = tx.try_send(Ok(endpoint_ev));
        spawn_session_sse_keepalive(tx.downgrade(), shutdown_rx);
        map.insert(
            id.clone(),
            SessionEntry::new(owner.to_string(), true, Some(tx)),
        );
        Ok((id, rx))
    }

    /// Attaches a `GET /mcp` SSE channel to an existing `Mcp-Session-Id` (`G-13`, `Wave 2`).
    /// Returns `409 MCP_SSE_ALREADY_OPEN` when a live SSE stream is already attached, and replays
    /// buffered events newer than `last_event_id` (`{sid}:{seq}`) when supplied.
    pub fn attach_sse_stream(
        &self,
        session_id: &str,
        owner: &str,
        last_event_id: Option<&str>,
        shutdown_rx: watch::Receiver<bool>,
    ) -> Result<mpsc::Receiver<Result<Bytes, std::io::Error>>, GatewayFault> {
        if !is_valid_session_id(session_id) {
            return Err(GatewayFault::new("MCP_SESSION_NOT_FOUND", 404));
        }
        let replay_after = last_event_id.map(|raw| parse_last_event_id(session_id, raw));
        let mut map = self.sessions.lock()?;
        if *shutdown_rx.borrow() {
            return Err(GatewayFault::new("SERVER_SHUTDOWN", 503).with_retry_after_secs(2));
        }
        sweep_sessions(&mut map);
        let entry = map
            .get_mut(session_id)
            .filter(|e| e.owner == owner)
            .ok_or_else(|| GatewayFault::new("MCP_SESSION_NOT_FOUND", 404))?;
        if entry.sse_tx.as_ref().is_some_and(|tx| !tx.is_closed()) {
            return Err(GatewayFault::new("MCP_SSE_ALREADY_OPEN", 409));
        }
        entry.last_seen = Instant::now();
        let (tx, rx) = mpsc::channel(64);
        let _ = tx.try_send(Ok(Bytes::from_static(b": connected\n\n")));
        if let Some(Some(after_seq)) = replay_after {
            for (seq, frame) in &entry.recent_events {
                if *seq > after_seq {
                    let _ = tx.try_send(Ok(frame.clone()));
                }
            }
        } else {
            let _ = tx.try_send(Ok(Bytes::from(format!(
                "id: {session_id}:{}\ndata:\n\n",
                entry.next_event_id
            ))));
        }
        spawn_session_sse_keepalive(tx.downgrade(), shutdown_rx);
        entry.sse_tx = Some(tx);
        Ok(rx)
    }

    /// Verifies that a session exists, belongs to `owner`, and refreshes its idle TTL.
    pub fn touch(&self, session_id: &str, owner: &str) -> Result<(), GatewayFault> {
        if !is_valid_session_id(session_id) {
            return Err(GatewayFault::new("MCP_SESSION_NOT_FOUND", 404));
        }
        let mut map = self.sessions.lock()?;
        sweep_sessions(&mut map);
        let entry = map
            .get_mut(session_id)
            .filter(|e| e.owner == owner)
            .ok_or_else(|| GatewayFault::new("MCP_SESSION_NOT_FOUND", 404))?;
        entry.last_seen = Instant::now();
        Ok(())
    }

    /// Registers an in-flight JSON-RPC request ID on `session_id`, returning a cancel receiver and
    /// RAII cleanup guard. Rejects duplicate in-flight IDs with [`InFlightError::Duplicate`].
    pub(crate) fn register_in_flight(
        self: &Arc<Self>,
        session_id: &str,
        owner: &str,
        id_key: String,
    ) -> Result<(InFlightRequestGuard, oneshot::Receiver<()>), InFlightError> {
        if !is_valid_session_id(session_id) {
            return Err(InFlightError::NotFound);
        }
        let mut map = self.sessions.lock().map_err(|_| InFlightError::Internal)?;
        sweep_sessions(&mut map);
        let entry = map
            .get_mut(session_id)
            .filter(|e| e.owner == owner)
            .ok_or(InFlightError::NotFound)?;
        if entry.in_flight.contains_key(&id_key) {
            return Err(InFlightError::Duplicate);
        }
        entry.next_gen = entry.next_gen.wrapping_add(1);
        let gen_id = entry.next_gen;
        let (tx, rx) = oneshot::channel();
        entry.in_flight.insert(id_key.clone(), (gen_id, tx));
        entry.last_seen = Instant::now();
        Ok((
            InFlightRequestGuard {
                manager: Arc::clone(self),
                session_id: session_id.to_string(),
                id_key,
                gen_id,
            },
            rx,
        ))
    }

    /// Cancels an in-flight JSON-RPC request ID on `session_id` (for `notifications/cancelled`).
    pub fn cancel_in_flight(
        &self,
        session_id: &str,
        owner: &str,
        id_key: &str,
    ) -> Result<bool, GatewayFault> {
        if !is_valid_session_id(session_id) {
            return Ok(false);
        }
        let mut map = self.sessions.lock()?;
        let Some(entry) = map.get_mut(session_id).filter(|e| e.owner == owner) else {
            return Ok(false);
        };
        if let Some((_, tx)) = entry.in_flight.remove(id_key) {
            let _ = tx.send(());
            return Ok(true);
        }
        Ok(false)
    }

    /// Verifies that a Legacy SSE session is still connected before running `POST /messages`.
    /// Returns `410 MCP_SSE_DISCONNECTED` (and reclaims the slot) if the `/sse` reader dropped.
    pub fn touch_legacy_sse(&self, session_id: &str, owner: &str) -> Result<(), GatewayFault> {
        if !is_valid_session_id(session_id) {
            return Err(GatewayFault::new("MCP_SESSION_NOT_FOUND", 404));
        }
        let mut map = self.sessions.lock()?;
        let now = Instant::now();
        if let Some(entry) = map.get(session_id)
            && entry.owner == owner
            && now.duration_since(entry.last_seen) < SESSION_IDLE_TTL
            && entry.sse_tx.as_ref().is_none_or(mpsc::Sender::is_closed)
        {
            map.remove(session_id);
            return Err(GatewayFault::new("MCP_SSE_DISCONNECTED", 410));
        }
        sweep_sessions(&mut map);
        let entry = map
            .get_mut(session_id)
            .filter(|e| e.owner == owner)
            .ok_or_else(|| GatewayFault::new("MCP_SESSION_NOT_FOUND", 404))?;
        entry.last_seen = now;
        Ok(())
    }

    /// Pushes one JSON-RPC message event onto a Legacy SSE or `GET /mcp` session channel with a
    /// monotonic `id: {sid}:{seq}` and buffers it for `Last-Event-ID` replay.
    pub async fn send_sse_message(
        &self,
        session_id: &str,
        owner: &str,
        payload: &Value,
    ) -> Result<(), GatewayFault> {
        let encoded =
            serde_json::to_string(payload).map_err(|_| GatewayFault::new("INTERNAL_ERROR", 500))?;
        let send_lock = {
            let map = self.sessions.lock()?;
            let entry = map
                .get(session_id)
                .filter(|e| e.owner == owner)
                .ok_or_else(|| GatewayFault::new("MCP_SESSION_NOT_FOUND", 404))?;
            Arc::clone(&entry.sse_send_lock)
        };
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let _send_guard = tokio::time::timeout_at(deadline, send_lock.lock())
            .await
            .map_err(|_| GatewayFault::new("MCP_SSE_DISCONNECTED", 410))?;
        let (tx, frame) = {
            let mut map = self.sessions.lock()?;
            let entry = map
                .get_mut(session_id)
                .filter(|e| e.owner == owner)
                .ok_or_else(|| GatewayFault::new("MCP_SESSION_NOT_FOUND", 404))?;
            let tx = entry
                .sse_tx
                .clone()
                .ok_or_else(|| GatewayFault::new("MCP_SSE_DISCONNECTED", 410))?;
            entry.last_seen = Instant::now();
            entry.next_event_id = entry.next_event_id.saturating_add(1);
            let seq = entry.next_event_id;
            let frame = Bytes::from(format!(
                "id: {session_id}:{seq}\nevent: message\ndata: {encoded}\n\n"
            ));
            entry.record_event(seq, frame.clone());
            (tx, frame)
        };
        tokio::time::timeout_at(deadline, tx.send(Ok(frame)))
            .await
            .map_err(|_| GatewayFault::new("MCP_SSE_DISCONNECTED", 410))?
            .map_err(|_| GatewayFault::new("MCP_SSE_DISCONNECTED", 410))
    }

    /// Allocates the next monotonic `id: {sid}:{seq}` for an encoded JSON-RPC payload, buffers the
    /// formatted SSE frame for `Last-Event-ID` replay, and returns it.
    pub(crate) fn record_sse_event(
        &self,
        session_id: &str,
        owner: &str,
        encoded_json: &str,
    ) -> Option<Bytes> {
        let mut map = self.sessions.lock().ok()?;
        let entry = map.get_mut(session_id).filter(|e| e.owner == owner)?;
        entry.last_seen = Instant::now();
        entry.next_event_id = entry.next_event_id.saturating_add(1);
        let seq = entry.next_event_id;
        let frame = Bytes::from(format!(
            "id: {session_id}:{seq}\nevent: message\ndata: {encoded_json}\n\n"
        ));
        entry.record_event(seq, frame.clone());
        Some(frame)
    }

    /// Terminates a session cleanly (cancelling in-flight calls and dropping any SSE sender).
    pub fn close_session(&self, session_id: &str, owner: &str) -> Result<bool, GatewayFault> {
        if !is_valid_session_id(session_id) {
            return Err(GatewayFault::new("MCP_SESSION_NOT_FOUND", 404));
        }
        let mut map = self.sessions.lock()?;
        if map.get(session_id).is_none_or(|e| e.owner != owner) {
            return Ok(false);
        }
        if let Some(mut entry) = map.remove(session_id) {
            entry.cancel_all_in_flight();
            Ok(true)
        } else {
            Ok(false)
        }
    }

    /// Returns the number of currently active sessions (used in observability & leak tests).
    #[must_use]
    pub fn active_session_count(&self) -> usize {
        self.sessions.lock().map_or(0, |m| m.len())
    }

    /// Closes all active sessions on graceful gateway shutdown, recovering a poisoned mutex.
    pub fn close_all(&self) {
        let mut map = self
            .sessions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for (_, mut entry) in std::mem::take(&mut *map) {
            entry.cancel_all_in_flight();
        }
    }
}

fn parse_last_event_id(session_id: &str, raw: &str) -> Option<u64> {
    let rest = raw.strip_prefix(session_id)?.strip_prefix(':')?;
    rest.parse::<u64>().ok()
}

fn sweep_sessions(map: &mut BTreeMap<String, SessionEntry>) {
    let now = Instant::now();
    map.retain(|_, v| {
        if v.sse_tx.as_ref().is_some_and(mpsc::Sender::is_closed) {
            if v.is_legacy_sse {
                v.cancel_all_in_flight();
                return false;
            }
            v.sse_tx = None;
        }
        let has_live_sse = v.sse_tx.as_ref().is_some_and(|tx| !tx.is_closed());
        has_live_sse
            || !v.in_flight.is_empty()
            || now.duration_since(v.last_seen) < SESSION_IDLE_TTL
    });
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
        use crate::gateway::http::{empty_response, json_response, sse_security_headers};
        use crate::gateway::security::single_header_str;
        use crate::gateway::streaming_format::ChannelByteStream;
        use axum::body::Body;
        use axum::http::{Method, StatusCode};
        use axum::response::Response;

        if let Some(orig) = single_header_str(headers, "origin", "ORIGIN_REJECTED", 403)?
            .map(str::trim)
            .filter(|s| !s.is_empty())
            && !allowed_origins.contains(orig)
            && !self.cors.allows_origin(orig)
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
            let (session_id, rx) = self
                .mcp_sessions
                .create_sse_session(grant.owner(), self.subscribe_shutdown())?;
            return sse_security_headers(
                Response::builder()
                    .status(StatusCode::OK)
                    .header("Content-Type", "text/event-stream; charset=utf-8")
                    .header("Cache-Control", "no-cache")
                    .header("Connection", "keep-alive")
                    .header("Mcp-Session-Id", session_id.as_str()),
            )
            .body(Body::from_stream(ChannelByteStream::new(rx)))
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
        self.mcp_sessions
            .touch_legacy_sse(&session_id, grant.owner())?;

        // Reuse the canonical POST /mcp JSON-RPC handler without minting a duplicate session (`G-17`).
        let mut forward_headers = headers.clone();
        if let Ok(hv) = axum::http::HeaderValue::from_str(&session_id) {
            forward_headers.insert(
                axum::http::header::HeaderName::from_static("mcp-session-id"),
                hv,
            );
        }
        let resp = Box::pin(self.execute_mcp_jsonrpc_post(
            &forward_headers,
            body,
            &grant,
            McpSessionMint::ReuseExisting,
        ))
        .await?;
        let status = resp.status();
        if status == StatusCode::ACCEPTED {
            return Ok(empty_response(202, &[]));
        }
        let bytes = axum::body::to_bytes(resp.into_body(), LEGACY_MESSAGES_MAX_REPLY_BYTES)
            .await
            .map_err(|_| GatewayFault::new("INTERNAL_ERROR", 500))?;
        if let Ok(val) = serde_json::from_slice::<Value>(&bytes) {
            self.mcp_sessions
                .send_sse_message(&session_id, grant.owner(), &val)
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reclaims_closed_legacy_sse_sessions_while_enforcing_live_capacity() {
        let mgr = McpSessionManager::default();
        let (_tx, rx_stop) = watch::channel(false);
        let mut live_rxs = Vec::new();
        for _ in 0..MAX_MCP_SESSIONS {
            let (_id, rx) = mgr.create_sse_session("key:test", rx_stop.clone()).unwrap();
            live_rxs.push(rx);
        }
        assert_eq!(mgr.active_session_count(), MAX_MCP_SESSIONS);
        let err = mgr
            .create_sse_session("key:test", rx_stop.clone())
            .unwrap_err();
        assert_eq!(err.code, "MCP_SESSION_CAPACITY");
        assert_eq!(err.http_status(), 429);

        // Drop 4 disconnected legacy SSE clients; new sessions must reclaim them immediately.
        live_rxs.truncate(MAX_MCP_SESSIONS - 4);
        for _ in 0..4 {
            let (_id, rx) = mgr.create_sse_session("key:test", rx_stop.clone()).unwrap();
            live_rxs.push(rx);
        }
        assert_eq!(mgr.active_session_count(), MAX_MCP_SESSIONS);
    }
}

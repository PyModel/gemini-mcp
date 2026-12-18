//! Bounded multiplexed HTTP/2 client connection pool with singleflight dial coalescing,
//! atomic active-stream/idle-expiry locking, active-stream PING keepalives, stale-handle
//! eviction, and full-duplex background request-body upload with timeout fault propagation.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use bytes::Bytes;
use http::{HeaderMap, Method, Request, StatusCode};
use hyper_util::rt::TokioIo;
use rustls::pki_types::ServerName;
use sha2::{Digest, Sha256};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;
use tokio::sync::watch;
use tokio_rustls::TlsConnector;
use url::Url;

use crate::gateway::error::GatewayFault;
use crate::wire::proxy::ProxyConfig;
use crate::wire::transport::{
    H2Keepalive, H2Stream, build_h2_tls_config, establish_connect_tunnel, map_h2_error, remaining,
};

const MAX_POOLED_CONNS: usize = 32;
const IDLE_CONN_TTL: Duration = Duration::from_secs(60);
const MAX_CONN_AGE: Duration = Duration::from_secs(120);
pub(super) const H2_INITIAL_STREAM_WINDOW: u32 = 4 * 1024 * 1024;
pub(super) const H2_INITIAL_CONN_WINDOW: u32 = 8 * 1024 * 1024;
pub(super) const H2_MAX_FRAME_SIZE: u32 = 64 * 1024;

/// Ensures a spawned background task is aborted on every exit or unwind path
/// unless explicitly detached after an HTTP upgrade succeeds (`A-029`).
pub(super) struct AbortOnDrop(Option<tokio::task::JoinHandle<()>>);

impl AbortOnDrop {
    pub(super) fn new(handle: tokio::task::JoinHandle<()>) -> Self {
        Self(Some(handle))
    }

    pub(super) fn detach(mut self) {
        self.0 = None;
    }
}

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        if let Some(h) = self.0.take() {
            h.abort();
        }
    }
}

/// Atomic deadline + terminal fault state shared between [`H2Stream`] and `finish_h2_upload`.
struct UploadState {
    deadline: Instant,
    fault: Option<GatewayFault>,
}

/// Shared state between [`H2Stream`] and a background full-duplex `finish_h2_upload` task so
/// dynamic deadline extensions (`ProgressDeadline`) apply to the upload and upload deadline
/// expiry wakes `H2Stream::next_chunk` immediately without a deadline/fault TOCTOU race.
pub(super) struct UploadWatch {
    state: Arc<Mutex<UploadState>>,
    rx: watch::Receiver<bool>,
}

impl UploadWatch {
    pub(super) fn set_deadline(&self, new_deadline: Instant) {
        if let Ok(mut st) = self.state.lock()
            && st.fault.is_none()
        {
            st.deadline = new_deadline;
        }
    }

    pub(super) fn take_fault(&self) -> Option<GatewayFault> {
        self.state.lock().ok().and_then(|st| st.fault.clone())
    }

    pub(super) async fn wait_failed(&mut self) -> Option<GatewayFault> {
        if let Some(f) = self.take_fault() {
            return Some(f);
        }
        while self.rx.changed().await.is_ok() {
            if let Some(f) = self.take_fault() {
                return Some(f);
            }
        }
        self.take_fault()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) struct H2PoolKey {
    scheme: String,
    host: String,
    port: u16,
    proxy_fingerprint: Option<[u8; 32]>,
    ping_interval_ms: u64,
    stall_watchdog_ms: u64,
}

impl H2PoolKey {
    pub(super) fn new(
        scheme: &str,
        host: &str,
        port: u16,
        proxy: Option<&ProxyConfig>,
        keepalive: H2Keepalive,
    ) -> Self {
        let proxy_fingerprint = proxy.map(|p| {
            let mut h = Sha256::new();
            h.update(p.scheme.as_bytes());
            h.update([0]);
            h.update(p.host.as_bytes());
            h.update([0]);
            h.update(p.port.to_be_bytes());
            h.update([0]);
            if let Some(ref auth) = p.auth_header {
                h.update(auth.as_bytes());
            }
            let digest = h.finalize();
            let mut out = [0u8; 32];
            out.copy_from_slice(&digest);
            out
        });
        Self {
            scheme: scheme.to_string(),
            host: host.to_string(),
            port,
            proxy_fingerprint,
            ping_interval_ms: u64::try_from(keepalive.ping_interval.as_millis())
                .unwrap_or(u64::MAX),
            stall_watchdog_ms: u64::try_from(keepalive.stall_watchdog.as_millis())
                .unwrap_or(u64::MAX),
        }
    }
}

/// Decrements active stream count and records last-activity timestamp when a pooled stream drops.
pub(super) struct ActiveStreamGuard {
    active_streams: Arc<AtomicUsize>,
    last_activity_ms: Arc<AtomicU64>,
    opened_at: Instant,
}

impl ActiveStreamGuard {
    fn acquire(
        active_streams: &Arc<AtomicUsize>,
        last_activity_ms: &Arc<AtomicU64>,
        opened_at: Instant,
    ) -> Self {
        active_streams.fetch_add(1, Ordering::AcqRel);
        let now = u64::try_from(opened_at.elapsed().as_millis()).unwrap_or(u64::MAX);
        last_activity_ms.store(now, Ordering::Relaxed);
        Self {
            active_streams: Arc::clone(active_streams),
            last_activity_ms: Arc::clone(last_activity_ms),
            opened_at,
        }
    }
}

impl Drop for ActiveStreamGuard {
    fn drop(&mut self) {
        let now = u64::try_from(self.opened_at.elapsed().as_millis()).unwrap_or(u64::MAX);
        self.last_activity_ms.store(now, Ordering::Relaxed);
        self.active_streams.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Handle cloned out of the pool for opening a multiplexed stream without holding the pool lock.
#[derive(Clone)]
pub(super) struct PooledH2Handle {
    pub(super) id: u64,
    pub(super) send_req: h2::client::SendRequest<Bytes>,
    pub(super) opened_at: Instant,
    pub(super) last_inbound_ms: Arc<AtomicU64>,
    active_streams: Arc<AtomicUsize>,
    last_activity_ms: Arc<AtomicU64>,
    closed: Arc<AtomicBool>,
}

impl PooledH2Handle {
    fn acquire_stream_guard(&self) -> ActiveStreamGuard {
        ActiveStreamGuard::acquire(&self.active_streams, &self.last_activity_ms, self.opened_at)
    }

    fn is_alive(&self) -> bool {
        !self.closed.load(Ordering::Acquire)
    }

    fn is_reusable(&self) -> bool {
        self.is_alive() && self.opened_at.elapsed() < MAX_CONN_AGE
    }

    fn last_activity_elapsed(&self) -> Duration {
        let now = u64::try_from(self.opened_at.elapsed().as_millis()).unwrap_or(u64::MAX);
        let last = self.last_activity_ms.load(Ordering::Relaxed);
        Duration::from_millis(now.saturating_sub(last))
    }
}

pub(super) enum PooledOpenError {
    /// Pooled connection was already closed / GOAWAY before serving this stream; safe to redial.
    Stale,
    /// Real upstream error (reset, timeout, etc.) that must not be silently retried.
    Terminal(GatewayFault),
}

/// Outcome broadcast to tasks waiting on an in-flight singleflight HTTP/2 dial.
#[derive(Debug, Clone)]
pub(super) enum DialOutcome {
    Pending,
    Ready,
    Reelect,
    Failed(GatewayFault),
}

/// Result of attempting to acquire a pooled connection or join an in-flight dial.
pub(super) enum PoolAcquire {
    /// Live pooled handle with an already-acquired `ActiveStreamGuard` (immune to idle expiry).
    Ready(PooledH2Handle, ActiveStreamGuard),
    /// Another task is currently dialing this key; wait on this channel for its [`DialOutcome`].
    WaitForDial(watch::Receiver<DialOutcome>),
    /// Caller owns the singleflight dial slot for this key.
    Dial(DialInflightGuard),
}

/// RAII singleflight dial guard guaranteeing waiters are always woken even on error or cancel.
pub(super) struct DialInflightGuard {
    key: H2PoolKey,
    tx: Option<watch::Sender<DialOutcome>>,
}

impl Drop for DialInflightGuard {
    fn drop(&mut self) {
        if let Some(tx) = self.tx.take() {
            if let Ok(mut state) = pool_state().lock() {
                state.in_flight_dials.remove(&self.key);
            }
            let _ = tx.send(DialOutcome::Reelect);
        }
    }
}

#[derive(Default)]
struct PoolState {
    conns: HashMap<H2PoolKey, PooledH2Handle>,
    in_flight_dials: HashMap<H2PoolKey, watch::Receiver<DialOutcome>>,
}

static NEXT_CONN_ID: AtomicU64 = AtomicU64::new(1);

fn pool_state() -> &'static Mutex<PoolState> {
    static POOL: OnceLock<Mutex<PoolState>> = OnceLock::new();
    POOL.get_or_init(|| Mutex::new(PoolState::default()))
}

/// Atomically acquires a live handle + `ActiveStreamGuard` under the pool lock, joins an in-flight
/// dial for `key`, or claims the singleflight dial slot.
pub(super) fn acquire_or_join_dial(key: &H2PoolKey) -> Option<PoolAcquire> {
    let mut state = pool_state().lock().ok()?;
    if let Some(handle) = state.conns.get(key) {
        if handle.is_reusable() {
            let guard = handle.acquire_stream_guard();
            return Some(PoolAcquire::Ready(handle.clone(), guard));
        }
        state.conns.remove(key);
    }
    if let Some(rx) = state.in_flight_dials.get(key) {
        return Some(PoolAcquire::WaitForDial(rx.clone()));
    }
    let (tx, rx) = watch::channel(DialOutcome::Pending);
    state.in_flight_dials.insert(key.clone(), rx);
    Some(PoolAcquire::Dial(DialInflightGuard {
        key: key.clone(),
        tx: Some(tx),
    }))
}

pub(super) fn evict_pooled_handle(key: &H2PoolKey, handle_id: u64) {
    if let Ok(mut state) = pool_state().lock()
        && state.conns.get(key).is_some_and(|h| h.id == handle_id)
    {
        state.conns.remove(key);
    }
}

/// Evicts all pooled HTTP/2 handles for `target`'s origin so a transport retry dials fresh.
pub(crate) fn evict_all_for_origin(target: &Url) {
    if let (Some(host), Some(port)) = (target.host_str(), target.port_or_known_default())
        && let Ok(mut state) = pool_state().lock()
    {
        let bare = host.trim_start_matches('[').trim_end_matches(']');
        state
            .conns
            .retain(|k, _| !(k.scheme == target.scheme() && k.host == bare && k.port == port));
    }
}

/// Publishes a newly dialed handle into the pool, atomically acquires the leader's
/// `ActiveStreamGuard`, removes the singleflight dial marker, and wakes all waiting peers.
pub(super) fn finish_dial_and_acquire(
    mut dial_guard: DialInflightGuard,
    handle: PooledH2Handle,
) -> ActiveStreamGuard {
    let active_guard = handle.acquire_stream_guard();
    if let Ok(mut state) = pool_state().lock() {
        state.conns.retain(|_, h| h.is_reusable());
        if state.conns.len() >= MAX_POOLED_CONNS && !state.conns.contains_key(&dial_guard.key) {
            let evict_key = state
                .conns
                .iter()
                .filter(|(_, h)| h.active_streams.load(Ordering::Acquire) == 0)
                .max_by_key(|(_, h)| h.last_activity_elapsed())
                .map(|(k, _)| k.clone())
                .or_else(|| state.conns.keys().next().cloned());
            if let Some(k) = evict_key {
                state.conns.remove(&k);
            }
        }
        state.conns.insert(dial_guard.key.clone(), handle);
        state.in_flight_dials.remove(&dial_guard.key);
    }
    if let Some(tx) = dial_guard.tx.take() {
        let _ = tx.send(DialOutcome::Ready);
    }
    active_guard
}

/// Completes a failed singleflight dial, removing the in-flight slot so future callers start fresh
/// while sharing upstream dial faults with currently waiting peers (re-electing on caller-local timeouts).
pub(super) fn fail_dial(mut dial_guard: DialInflightGuard, err: &GatewayFault) {
    if let Ok(mut state) = pool_state().lock() {
        state.in_flight_dials.remove(&dial_guard.key);
    }
    if let Some(tx) = dial_guard.tx.take() {
        let outcome = if err.code == "NATIVE_TURN_TIMEOUT" {
            DialOutcome::Reelect
        } else {
            DialOutcome::Failed(err.clone())
        };
        let _ = tx.send(outcome);
    }
}

pub(super) async fn dial_pooled_h2(
    key: H2PoolKey,
    scheme: &str,
    bare_host: &str,
    port: u16,
    proxy: Option<&ProxyConfig>,
    deadline: Instant,
    keepalive: H2Keepalive,
) -> Result<PooledH2Handle, GatewayFault> {
    if scheme == "http" {
        let tcp = tokio::time::timeout(remaining(deadline)?, TcpStream::connect((bare_host, port)))
            .await
            .map_err(|_| GatewayFault::new("NATIVE_TURN_TIMEOUT", 504))?
            .map_err(|_| GatewayFault::new("NATIVE_CONNECTION_FAILED", 502))?;
        let _ = tcp.set_nodelay(true);
        return handshake_pooled_h2(key, tcp, deadline, keepalive).await;
    }

    let tls_cfg = build_h2_tls_config()?;
    let server_name = ServerName::try_from(bare_host.to_string())
        .map_err(|_| GatewayFault::new("NATIVE_CONNECTION_FAILED", 502))?;
    let connector = TlsConnector::from(tls_cfg);

    if let Some(proxy_cfg) = proxy {
        let upgraded = establish_connect_tunnel(proxy_cfg, bare_host, port, deadline).await?;
        let tls = tokio::time::timeout(
            remaining(deadline)?,
            connector.connect(server_name, TokioIo::new(upgraded)),
        )
        .await
        .map_err(|_| GatewayFault::new("NATIVE_TURN_TIMEOUT", 504))?
        .map_err(|_| GatewayFault::new("NATIVE_CONNECTION_FAILED", 502))?;
        handshake_pooled_h2(key, tls, deadline, keepalive).await
    } else {
        let tcp = tokio::time::timeout(remaining(deadline)?, TcpStream::connect((bare_host, port)))
            .await
            .map_err(|_| GatewayFault::new("NATIVE_TURN_TIMEOUT", 504))?
            .map_err(|_| GatewayFault::new("NATIVE_CONNECTION_FAILED", 502))?;
        let _ = tcp.set_nodelay(true);
        let tls = tokio::time::timeout(remaining(deadline)?, connector.connect(server_name, tcp))
            .await
            .map_err(|_| GatewayFault::new("NATIVE_TURN_TIMEOUT", 504))?
            .map_err(|_| GatewayFault::new("NATIVE_CONNECTION_FAILED", 502))?;
        handshake_pooled_h2(key, tls, deadline, keepalive).await
    }
}

/// Performs an HTTP/2 client handshake and spawns a pooled connection driver that runs
/// PING/PONG stall detection while streams are active and atomically expires idle connections
/// under the pool lock so no caller can observe an idle-closing handle.
pub(super) async fn handshake_pooled_h2<S>(
    key: H2PoolKey,
    stream: S,
    deadline: Instant,
    keepalive: H2Keepalive,
) -> Result<PooledH2Handle, GatewayFault>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let mut builder = h2::client::Builder::new();
    builder
        .initial_window_size(H2_INITIAL_STREAM_WINDOW)
        .initial_connection_window_size(H2_INITIAL_CONN_WINDOW)
        .max_frame_size(H2_MAX_FRAME_SIZE);
    let (send_req, mut conn) =
        tokio::time::timeout(remaining(deadline)?, builder.handshake(stream))
            .await
            .map_err(|_| GatewayFault::new("NATIVE_TURN_TIMEOUT", 504))?
            .map_err(|_| GatewayFault::new("NATIVE_CONNECTION_FAILED", 502))?;

    let conn_id = NEXT_CONN_ID.fetch_add(1, Ordering::Relaxed);
    let opened_at = Instant::now();
    let last_inbound_ms = Arc::new(AtomicU64::new(0));
    let active_streams = Arc::new(AtomicUsize::new(0));
    let last_activity_ms = Arc::new(AtomicU64::new(0));
    let closed = Arc::new(AtomicBool::new(false));

    let ka_inbound = Arc::clone(&last_inbound_ms);
    let ka_active = Arc::clone(&active_streams);
    let ka_activity = Arc::clone(&last_activity_ms);
    let ka_closed = Arc::clone(&closed);
    let ping_pong = conn.ping_pong();

    tokio::spawn(async move {
        let monitor = async {
            let Some(mut pp) = ping_pong else {
                std::future::pending::<()>().await;
                return;
            };
            let ttl_ms = u64::try_from(IDLE_CONN_TTL.as_millis()).unwrap_or(u64::MAX);
            let ping_ms = u64::try_from(keepalive.ping_interval.as_millis()).unwrap_or(u64::MAX);
            let idle_poll = if keepalive.ping_interval.is_zero() {
                IDLE_CONN_TTL.min(Duration::from_secs(15))
            } else {
                keepalive.ping_interval
            };
            loop {
                tokio::time::sleep(idle_poll).await;
                if ka_active.load(Ordering::Acquire) > 0 {
                    if keepalive.ping_interval.is_zero() {
                        continue;
                    }
                    let now_ms = u64::try_from(opened_at.elapsed().as_millis()).unwrap_or(u64::MAX);
                    let before_ms = ka_inbound.load(Ordering::Relaxed);
                    let idle_elapsed = now_ms.saturating_sub(before_ms);
                    if idle_elapsed < ping_ms {
                        let rem = ping_ms.saturating_sub(idle_elapsed);
                        tokio::time::sleep(Duration::from_millis(rem)).await;
                        let recheck_ms =
                            u64::try_from(opened_at.elapsed().as_millis()).unwrap_or(u64::MAX);
                        if ka_active.load(Ordering::Acquire) == 0
                            || recheck_ms.saturating_sub(ka_inbound.load(Ordering::Relaxed))
                                < ping_ms
                        {
                            continue;
                        }
                    }
                    let pre_ping_ms = ka_inbound.load(Ordering::Relaxed);
                    let pong =
                        tokio::time::timeout(keepalive.stall_watchdog, pp.ping(h2::Ping::opaque()))
                            .await;
                    match pong {
                        Ok(Ok(_)) => {}
                        Err(_) if ka_inbound.load(Ordering::Relaxed) != pre_ping_ms => {}
                        _ => break,
                    }
                } else {
                    let now = u64::try_from(opened_at.elapsed().as_millis()).unwrap_or(u64::MAX);
                    let last = ka_activity.load(Ordering::Relaxed);
                    if now.saturating_sub(last) >= ttl_ms
                        && let Ok(mut state) = pool_state().lock()
                    {
                        // Re-check under the pool lock so a concurrent `acquire_or_join_dial`
                        // cannot receive a handle that is about to be idle-dropped.
                        let recheck_now =
                            u64::try_from(opened_at.elapsed().as_millis()).unwrap_or(u64::MAX);
                        let recheck_last = ka_activity.load(Ordering::Relaxed);
                        if ka_active.load(Ordering::Acquire) == 0
                            && recheck_now.saturating_sub(recheck_last) >= ttl_ms
                        {
                            ka_closed.store(true, Ordering::Release);
                            if state.conns.get(&key).is_some_and(|h| h.id == conn_id) {
                                state.conns.remove(&key);
                            }
                            break;
                        }
                    }
                }
            }
        };
        tokio::select! {
            res = &mut conn => {
                let _ = res;
            }
            () = monitor => {}
        }
        ka_closed.store(true, Ordering::Release);
        evict_pooled_handle(&key, conn_id);
    });

    Ok(PooledH2Handle {
        id: conn_id,
        send_req,
        opened_at,
        last_inbound_ms,
        active_streams,
        last_activity_ms,
        closed,
    })
}

#[expect(
    clippy::too_many_arguments,
    reason = "pooled stream opener with pre-acquired active guard"
)]
pub(super) async fn open_stream_on_pooled(
    handle: &PooledH2Handle,
    active_guard: ActiveStreamGuard,
    method: Method,
    target: &Url,
    headers: HeaderMap,
    payload: Bytes,
    deadline: Instant,
    allow_stale_retry: bool,
) -> Result<H2Stream, PooledOpenError> {
    let wait = remaining(deadline).map_err(PooledOpenError::Terminal)?;
    let mut ready_send = match tokio::time::timeout(wait, handle.send_req.clone().ready()).await {
        Ok(Ok(s)) => s,
        Ok(Err(e)) => {
            if allow_stale_retry && !e.is_reset() {
                return Err(PooledOpenError::Stale);
            }
            return Err(PooledOpenError::Terminal(map_h2_error(&e)));
        }
        Err(_) => {
            return Err(PooledOpenError::Terminal(GatewayFault::new(
                "NATIVE_TURN_TIMEOUT",
                504,
            )));
        }
    };
    send_h2_on_sender(
        &mut ready_send,
        method,
        target,
        headers,
        payload,
        deadline,
        handle.opened_at,
        Arc::clone(&handle.last_inbound_ms),
        None,
        Some(active_guard),
        Some(&handle.closed),
        allow_stale_retry,
    )
    .await
}

#[expect(
    clippy::too_many_arguments,
    reason = "shared H2 stream request/upload driver"
)]
pub(super) async fn send_h2_on_sender(
    send_req: &mut h2::client::SendRequest<Bytes>,
    method: Method,
    target: &Url,
    headers: HeaderMap,
    payload: Bytes,
    deadline: Instant,
    opened_at: Instant,
    last_inbound_ms: Arc<AtomicU64>,
    conn_guard: Option<AbortOnDrop>,
    active_stream: Option<ActiveStreamGuard>,
    conn_closed: Option<&AtomicBool>,
    allow_stale_retry: bool,
) -> Result<H2Stream, PooledOpenError> {
    let mut req_builder = Request::builder().method(method).uri(target.as_str());
    for (k, v) in &headers {
        req_builder = req_builder.header(k, v);
    }
    let req = req_builder.body(()).map_err(|_| {
        PooledOpenError::Terminal(GatewayFault::new("NATIVE_CONNECTION_FAILED", 502))
    })?;
    let (mut resp_fut, mut send_stream) = match send_req.send_request(req, payload.is_empty()) {
        Ok(pair) => pair,
        Err(e) => {
            if allow_stale_retry && !e.is_reset() {
                return Err(PooledOpenError::Stale);
            }
            return Err(PooledOpenError::Terminal(map_h2_error(&e)));
        }
    };

    // A-003 + B0: poll response headers concurrently with flow-controlled request upload.
    // Early non-200 / error-grpc-status rejections abort upload immediately (zero deadlock on 401/429),
    // while early 200 OK headers on bidirectional gRPC streams continue uploading the remaining
    // prompt bytes to END_STREAM concurrently in a stream-owned task instead of dropping SendStream.
    let mut early_response = None;
    let mut upload_offset = 0usize;
    if !payload.is_empty() {
        while upload_offset < payload.len() {
            let need = payload.len() - upload_offset;
            send_stream.reserve_capacity(need);
            let wait = remaining(deadline).map_err(PooledOpenError::Terminal)?;
            tokio::select! {
                biased;
                res = &mut resp_fut => {
                    early_response = Some(res);
                    break;
                }
                cap_res = tokio::time::timeout(wait, std::future::poll_fn(|cx| send_stream.poll_capacity(cx))) => {
                    match cap_res {
                        Err(_) => {
                            send_stream.send_reset(h2::Reason::CANCEL);
                            return Err(PooledOpenError::Terminal(GatewayFault::new(
                                "NATIVE_TURN_TIMEOUT",
                                504,
                            )));
                        }
                        Ok(Some(Ok(cap))) => {
                            let take = cap.min(need);
                            let is_end = upload_offset + take == payload.len();
                            if send_stream
                                .send_data(payload.slice(upload_offset..upload_offset + take), is_end)
                                .is_err()
                            {
                                break;
                            }
                            upload_offset += take;
                        }
                        Ok(None | Some(Err(_))) => {
                            // Peer may have sent HEADERS(401/429) + RST_STREAM(NO_ERROR); check resp_fut.
                            break;
                        }
                    }
                }
            }
        }
    }

    let response = if let Some(res) = early_response {
        res
    } else {
        let wait = remaining(deadline).map_err(PooledOpenError::Terminal)?;
        tokio::time::timeout(wait, resp_fut)
            .await
            .map_err(|_| PooledOpenError::Terminal(GatewayFault::new("NATIVE_TURN_TIMEOUT", 504)))?
    }
    .map_err(|e| {
        let dead_conn = conn_closed.is_some_and(|c| c.load(Ordering::Acquire));
        if allow_stale_retry && !e.is_reset() && (e.is_go_away() || e.is_io() || dead_conn) {
            PooledOpenError::Stale
        } else {
            PooledOpenError::Terminal(map_h2_error(&e))
        }
    })?;

    let status = response.status();
    let resp_headers = response.headers().clone();
    let (upload_guard, upload_watch) =
        if upload_offset < payload.len() && !is_early_terminal_rejection(status, &resp_headers) {
            let shared_state = Arc::new(Mutex::new(UploadState {
                deadline,
                fault: None,
            }));
            let (tx, rx) = watch::channel(false);
            let task = tokio::spawn(finish_h2_upload(
                send_stream,
                payload,
                upload_offset,
                Arc::clone(&shared_state),
                tx,
            ));
            (
                Some(AbortOnDrop::new(task)),
                Some(UploadWatch {
                    state: shared_state,
                    rx,
                }),
            )
        } else {
            (None, None)
        };
    let body = response.into_body();
    Ok(H2Stream::from_parts(
        status,
        resp_headers,
        body,
        deadline,
        opened_at,
        last_inbound_ms,
        conn_guard,
        active_stream,
        upload_guard,
        upload_watch,
    ))
}

/// Returns true iff early response headers represent an immediate terminal rejection
/// (non-200 HTTP status or non-zero `grpc-status`), so request-body upload should stop immediately.
fn is_early_terminal_rejection(status: StatusCode, headers: &HeaderMap) -> bool {
    if status != StatusCode::OK {
        return true;
    }
    headers
        .get("grpc-status")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .is_some_and(|s| !s.is_empty() && s != "0")
}

/// Drives the remaining flow-controlled HTTP/2 request body upload to `END_STREAM` after
/// a bidirectional gRPC server returned early `200 OK` response headers (`B0`).
async fn finish_h2_upload(
    mut send_stream: h2::SendStream<Bytes>,
    payload: Bytes,
    mut offset: usize,
    shared_state: Arc<Mutex<UploadState>>,
    notify_tx: watch::Sender<bool>,
) {
    while offset < payload.len() {
        let need = payload.len() - offset;
        send_stream.reserve_capacity(need);
        let wait = {
            let Ok(mut st) = shared_state.lock() else {
                send_stream.send_reset(h2::Reason::CANCEL);
                return;
            };
            if let Ok(rem) = remaining(st.deadline) {
                rem
            } else {
                st.fault = Some(GatewayFault::new("NATIVE_TURN_TIMEOUT", 504));
                drop(st);
                let _ = notify_tx.send(true);
                send_stream.send_reset(h2::Reason::CANCEL);
                return;
            }
        };
        match tokio::time::timeout(
            wait,
            std::future::poll_fn(|cx| send_stream.poll_capacity(cx)),
        )
        .await
        {
            Ok(Some(Ok(cap))) => {
                let take = cap.min(need);
                let is_end = offset + take == payload.len();
                if send_stream
                    .send_data(payload.slice(offset..offset + take), is_end)
                    .is_err()
                {
                    return;
                }
                offset += take;
            }
            Err(_) => {
                // Atomically check extended deadline and record fault under one lock (zero TOCTOU).
                let expired = {
                    let Ok(mut st) = shared_state.lock() else {
                        send_stream.send_reset(h2::Reason::CANCEL);
                        return;
                    };
                    if remaining(st.deadline).is_ok() {
                        false
                    } else {
                        st.fault = Some(GatewayFault::new("NATIVE_TURN_TIMEOUT", 504));
                        true
                    }
                };
                if expired {
                    let _ = notify_tx.send(true);
                    send_stream.send_reset(h2::Reason::CANCEL);
                    return;
                }
            }
            Ok(None | Some(Err(_))) => return,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::{Duration, Instant};

    use bytes::Bytes;
    use http::{HeaderMap, Response};
    use tokio::net::TcpListener;
    use url::Url;

    use super::{DialOutcome, H2PoolKey, PoolAcquire, acquire_or_join_dial, fail_dial};
    use crate::gateway::environment::EnvSnapshot;
    use crate::gateway::error::GatewayFault;
    use crate::wire::transport::{H2Keepalive, open_h2_stream};

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn singleflight_h2_dial_coalesces_concurrent_cold_requests_and_recovers_stale_close() {
        let accepts = Arc::new(AtomicUsize::new(0));
        let accepts_srv = Arc::clone(&accepts);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let srv = tokio::spawn(async move {
            while let Ok((tcp, _)) = listener.accept().await {
                let conn_no = accepts_srv.fetch_add(1, Ordering::SeqCst) + 1;
                tokio::spawn(async move {
                    // Brief delay ensures all 8 cold callers truly race on the dial lock.
                    if conn_no == 1 {
                        tokio::time::sleep(Duration::from_millis(60)).await;
                    }
                    let Ok(mut conn) = h2::server::handshake(tcp).await else {
                        return;
                    };
                    while let Some(Ok((req, mut respond))) = conn.accept().await {
                        let drop_conn = req.uri().path() == "/kill-conn";
                        if drop_conn {
                            // Abruptly close the connection before sending HEADERS to simulate
                            // an idle/stale pooled connection dying mid-reuse.
                            return;
                        }
                        tokio::spawn(async move {
                            let mut body = req.into_body();
                            while let Some(Ok(c)) = body.data().await {
                                let _ = body.flow_control().release_capacity(c.len());
                            }
                            let resp = Response::builder().status(200).body(()).unwrap();
                            if let Ok(mut send) = respond.send_response(resp, false) {
                                let _ = send.send_data(Bytes::from_static(b"ok"), true);
                            }
                        });
                    }
                });
            }
        });

        let url = Url::parse(&format!("http://{addr}/ping")).unwrap();
        let env = EnvSnapshot::default();
        let mut joins = Vec::new();
        for _ in 0..8 {
            let u = url.clone();
            let e = env.clone();
            joins.push(tokio::spawn(async move {
                let mut stream = open_h2_stream(
                    &u,
                    HeaderMap::new(),
                    Bytes::from_static(b"hi"),
                    Duration::from_secs(5),
                    H2Keepalive::default(),
                    &e,
                )
                .await
                .unwrap();
                assert_eq!(stream.status.as_u16(), 200);
                let _ = stream
                    .next_chunk(Some(Duration::from_secs(2)))
                    .await
                    .unwrap();
            }));
        }
        for j in joins {
            j.await.unwrap();
        }
        assert_eq!(
            accepts.load(Ordering::SeqCst),
            1,
            "8 concurrent cold H2 requests must coalesce onto 1 TCP+H2 handshake"
        );

        // Next request triggers abrupt peer close on the pooled connection, then transparently
        // redials once and succeeds on a fresh connection.
        let kill_url = Url::parse(&format!("http://{addr}/kill-conn")).unwrap();
        let _ = open_h2_stream(
            &kill_url,
            HeaderMap::new(),
            Bytes::new(),
            Duration::from_secs(3),
            H2Keepalive::default(),
            &env,
        )
        .await;
        let mut recovered = open_h2_stream(
            &url,
            HeaderMap::new(),
            Bytes::from_static(b"after-close"),
            Duration::from_secs(5),
            H2Keepalive::default(),
            &env,
        )
        .await
        .unwrap();
        assert_eq!(recovered.status.as_u16(), 200);
        let _ = recovered
            .next_chunk(Some(Duration::from_secs(2)))
            .await
            .unwrap();
        assert!(accepts.load(Ordering::SeqCst) >= 2);
        srv.abort();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn stalled_background_upload_propagates_timeout_fault_to_next_chunk() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let srv = tokio::spawn(async move {
            let Ok((tcp, _)) = listener.accept().await else {
                return;
            };
            let Ok(mut conn) = h2::server::handshake(tcp).await else {
                return;
            };
            while let Some(Ok((_req, mut respond))) = conn.accept().await {
                tokio::spawn(async move {
                    // Send early 200 OK headers and NEVER read/release request body window so the
                    // >64 KiB background upload stalls until its deadline expires.
                    let resp = Response::builder().status(200).body(()).unwrap();
                    let _send = respond.send_response(resp, false);
                    tokio::time::sleep(Duration::from_secs(5)).await;
                });
            }
        });

        let url = Url::parse(&format!("http://{addr}/stalled-upload")).unwrap();
        let env = EnvSnapshot::default();
        let big_payload = Bytes::from(vec![b'a'; 256 * 1024]);
        let mut stream = open_h2_stream(
            &url,
            HeaderMap::new(),
            big_payload,
            Duration::from_millis(350),
            H2Keepalive::default(),
            &env,
        )
        .await
        .unwrap();
        assert_eq!(stream.status.as_u16(), 200);
        let t0 = Instant::now();
        let err = stream
            .next_chunk(Some(Duration::from_secs(5)))
            .await
            .expect_err("stalled background upload must surface NATIVE_TURN_TIMEOUT");
        assert_eq!(err.code, "NATIVE_TURN_TIMEOUT");
        assert_eq!(err.http_status(), 504);
        assert!(
            t0.elapsed() < Duration::from_secs(2),
            "must fail promptly on upload timeout instead of waiting idle: {:?}",
            t0.elapsed()
        );
        srv.abort();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn singleflight_shares_upstream_dial_failure_with_waiters_and_allows_fresh_retry() {
        let key = H2PoolKey::new(
            "https",
            "dial-fail-test.invalid",
            443,
            None,
            H2Keepalive::default(),
        );
        let PoolAcquire::Dial(leader_guard) = acquire_or_join_dial(&key).unwrap() else {
            panic!("first caller must own the singleflight dial");
        };
        let PoolAcquire::WaitForDial(mut waiter_rx) = acquire_or_join_dial(&key).unwrap() else {
            panic!("second caller must wait on the in-flight dial");
        };

        let waiter = tokio::spawn(async move {
            waiter_rx.changed().await.unwrap();
            waiter_rx.borrow().clone()
        });

        fail_dial(
            leader_guard,
            &GatewayFault::new("PROXY_CONNECT_TIMEOUT", 504),
        );
        let outcome = waiter.await.unwrap();
        match outcome {
            DialOutcome::Failed(err) => assert_eq!(err.code, "PROXY_CONNECT_TIMEOUT"),
            other => panic!("expected shared Failed(PROXY_CONNECT_TIMEOUT), got {other:?}"),
        }

        // Subsequent caller after failure must start a fresh dial slot.
        let next = acquire_or_join_dial(&key).unwrap();
        assert!(matches!(next, PoolAcquire::Dial(_)));
    }
}

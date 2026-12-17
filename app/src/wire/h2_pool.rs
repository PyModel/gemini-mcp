//! Bounded multiplexed HTTP/2 client connection pool with active-stream PING keepalives,
//! idle connection expiry, stale-handle eviction, and full-duplex background request-body upload.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use bytes::Bytes;
use http::{HeaderMap, Method, Request, StatusCode};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncRead, AsyncWrite};
use url::Url;

use crate::gateway::error::GatewayFault;
use crate::wire::proxy::ProxyConfig;
use crate::wire::transport::{H2Keepalive, H2Stream, map_h2_error, remaining};

const MAX_POOLED_CONNS: usize = 32;
const IDLE_CONN_TTL: Duration = Duration::from_secs(60);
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

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) struct H2PoolKey {
    scheme: String,
    host: String,
    port: u16,
    proxy_fingerprint: Option<[u8; 32]>,
}

impl H2PoolKey {
    pub(super) fn new(scheme: &str, host: &str, port: u16, proxy: Option<&ProxyConfig>) -> Self {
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
    pub(super) fn acquire_stream_guard(&self) -> ActiveStreamGuard {
        ActiveStreamGuard::acquire(&self.active_streams, &self.last_activity_ms, self.opened_at)
    }

    fn is_alive(&self) -> bool {
        !self.closed.load(Ordering::Acquire)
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

static NEXT_CONN_ID: AtomicU64 = AtomicU64::new(1);

fn pool_map() -> &'static Mutex<HashMap<H2PoolKey, PooledH2Handle>> {
    static POOL: OnceLock<Mutex<HashMap<H2PoolKey, PooledH2Handle>>> = OnceLock::new();
    POOL.get_or_init(|| Mutex::new(HashMap::new()))
}

pub(super) fn get_pooled_handle(key: &H2PoolKey) -> Option<PooledH2Handle> {
    let mut map = pool_map().lock().ok()?;
    let alive = map.get(key).is_some_and(PooledH2Handle::is_alive);
    if !alive {
        map.remove(key);
        return None;
    }
    map.get(key).cloned()
}

pub(super) fn evict_pooled_handle(key: &H2PoolKey, handle_id: u64) {
    if let Ok(mut map) = pool_map().lock()
        && map.get(key).is_some_and(|h| h.id == handle_id)
    {
        map.remove(key);
    }
}

pub(super) fn insert_pooled_handle(key: H2PoolKey, handle: PooledH2Handle) {
    let Ok(mut map) = pool_map().lock() else {
        return;
    };
    map.retain(|_, h| h.is_alive());
    if map.len() >= MAX_POOLED_CONNS && !map.contains_key(&key) {
        let evict_key = map
            .iter()
            .filter(|(_, h)| h.active_streams.load(Ordering::Acquire) == 0)
            .max_by_key(|(_, h)| h.last_activity_elapsed())
            .map(|(k, _)| k.clone())
            .or_else(|| map.keys().next().cloned());
        if let Some(k) = evict_key {
            map.remove(&k);
        }
    }
    map.insert(key, handle);
}

/// Performs an HTTP/2 client handshake and spawns a pooled connection driver that runs
/// PING/PONG stall detection while streams are active and closes cleanly after `IDLE_CONN_TTL`.
pub(super) async fn handshake_pooled_h2<S>(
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
            loop {
                tokio::time::sleep(keepalive.ping_interval).await;
                if ka_active.load(Ordering::Acquire) > 0 {
                    let before_ms = ka_inbound.load(Ordering::Relaxed);
                    let pong =
                        tokio::time::timeout(keepalive.stall_watchdog, pp.ping(h2::Ping::opaque()))
                            .await;
                    match pong {
                        Ok(Ok(_)) => {}
                        Err(_) if ka_inbound.load(Ordering::Relaxed) != before_ms => {}
                        _ => break,
                    }
                } else {
                    let now = u64::try_from(opened_at.elapsed().as_millis()).unwrap_or(u64::MAX);
                    let last = ka_activity.load(Ordering::Relaxed);
                    let idle_ms = now.saturating_sub(last);
                    let ttl_ms = u64::try_from(IDLE_CONN_TTL.as_millis()).unwrap_or(u64::MAX);
                    if idle_ms >= ttl_ms {
                        break;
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
    });

    Ok(PooledH2Handle {
        id: NEXT_CONN_ID.fetch_add(1, Ordering::Relaxed),
        send_req,
        opened_at,
        last_inbound_ms,
        active_streams,
        last_activity_ms,
        closed,
    })
}

pub(super) async fn open_stream_on_pooled(
    handle: &PooledH2Handle,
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
            if allow_stale_retry {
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
    let active_guard = handle.acquire_stream_guard();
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
        if allow_stale_retry && (e.is_go_away() || e.is_io()) && !e.is_reset() {
            PooledOpenError::Stale
        } else {
            PooledOpenError::Terminal(map_h2_error(&e))
        }
    })?;

    let status = response.status();
    let resp_headers = response.headers().clone();
    let upload_guard =
        if upload_offset < payload.len() && !is_early_terminal_rejection(status, &resp_headers) {
            Some(AbortOnDrop::new(tokio::spawn(finish_h2_upload(
                send_stream,
                payload,
                upload_offset,
                deadline,
            ))))
        } else {
            None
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
    deadline: Instant,
) {
    while offset < payload.len() {
        let need = payload.len() - offset;
        send_stream.reserve_capacity(need);
        let Ok(wait) = remaining(deadline) else {
            return;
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
            _ => return,
        }
    }
}

//! Native HTTP/2 (`h2`) and HTTP/1.1 (`hyper`) client transports using pure-Rust
//! `tokio-rustls` + `ring` + `webpki-roots`, cached root store, `15s` PING/PONG keepalives,
//! `30s` stall watchdog, flow-controlled HTTP/2 uploads, incremental HTTP/2 response streaming,
//! RAII connection-task abort guards, streaming HTTP/1.1 response-size caps,
//! HTTP/HTTPS proxy support, and loopback `http://` h2c support for offline testing.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use bytes::Bytes;
use http::{HeaderMap, Method, Request, StatusCode};
use http_body_util::{BodyExt, Empty, Full, Limited};
use hyper::client::conn::http1;
use hyper_util::rt::TokioIo;
use rustls::pki_types::ServerName;
use rustls::{ClientConfig, RootCertStore};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;
use url::Url;

use crate::gateway::environment::EnvSnapshot;
use crate::gateway::error::GatewayFault;
use crate::wire::h2_pool::{
    AbortOnDrop, ActiveStreamGuard, DialOutcome, H2_INITIAL_CONN_WINDOW, H2_INITIAL_STREAM_WINDOW,
    H2_MAX_FRAME_SIZE, H2PoolKey, PoolAcquire, PooledOpenError, UploadWatch, acquire_or_join_dial,
    dial_pooled_h2, evict_pooled_handle, fail_dial, finish_dial_and_acquire, open_stream_on_pooled,
    send_h2_on_sender,
};
use crate::wire::protobuf::MAX_MESSAGE_BYTES;
use crate::wire::proxy::{ProxyConfig, resolve_proxy_for_url};
use crate::wire::user_agent::outbound_user_agent_header;

pub const PING_INTERVAL: Duration = Duration::from_secs(15);
pub const STALL_WATCHDOG: Duration = Duration::from_secs(30);
pub const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(15);

pub(super) fn map_h2_error(err: &h2::Error) -> GatewayFault {
    if err.is_reset() && err.is_remote() {
        let fault = GatewayFault::new("NATIVE_STREAM_RESET", 502);
        if let Some(code) = err.reason().map(u32::from).filter(|&c| c > 0) {
            return fault.with_rst_code(code);
        }
        return fault.with_transport_closed_early();
    }
    if err.is_io() || err.is_go_away() || err.is_remote() {
        return GatewayFault::new("NATIVE_STREAM_CLOSED_EARLY", 502).with_transport_closed_early();
    }
    GatewayFault::new("NATIVE_STREAM_FAILED", 502)
}

/// HTTP/2 PING/PONG keepalive timings.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct H2Keepalive {
    pub ping_interval: Duration,
    pub stall_watchdog: Duration,
}

impl Default for H2Keepalive {
    fn default() -> Self {
        Self {
            ping_interval: PING_INTERVAL,
            stall_watchdog: STALL_WATCHDOG,
        }
    }
}

impl H2Keepalive {
    /// Parses `GATEWAY_HTTP2_PING_INTERVAL_MS` (`0` disables PING; `1000..=300000` ms).
    pub fn from_env(env: &EnvSnapshot) -> Result<Self, GatewayFault> {
        let ping_interval = crate::gateway::environment::parse_http2_ping_interval_ms(env)?
            .unwrap_or(PING_INTERVAL);
        Ok(Self {
            ping_interval,
            stall_watchdog: STALL_WATCHDOG,
        })
    }
}

fn build_tls_config(alpn: Vec<Vec<u8>>) -> Result<Arc<ClientConfig>, GatewayFault> {
    let mut roots = RootCertStore::empty();
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    let native = rustls_native_certs::load_native_certs();
    for cert in native.certs {
        let _ = roots.add(cert);
    }
    #[expect(
        deprecated,
        reason = "ADR-005 selects pure-Rust ring CryptoProvider to avoid aws-lc-rs CMake/NASM build deps"
    )]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let mut config = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|_| GatewayFault::new("NATIVE_CONNECTION_FAILED", 502))?
        .with_root_certificates(roots)
        .with_no_client_auth();
    config.alpn_protocols = alpn;
    Ok(Arc::new(config))
}

/// Returns a process-wide cached pure-Rust `rustls::ClientConfig` with ALPN `h2`.
pub fn build_h2_tls_config() -> Result<Arc<ClientConfig>, GatewayFault> {
    static H2_TLS: OnceLock<Result<Arc<ClientConfig>, GatewayFault>> = OnceLock::new();
    H2_TLS
        .get_or_init(|| build_tls_config(vec![b"h2".to_vec()]))
        .clone()
}

pub(super) fn build_http1_tls_config() -> Result<Arc<ClientConfig>, GatewayFault> {
    static H1_TLS: OnceLock<Result<Arc<ClientConfig>, GatewayFault>> = OnceLock::new();
    H1_TLS
        .get_or_init(|| build_tls_config(vec![b"http/1.1".to_vec()]))
        .clone()
}

#[derive(Debug)]
pub struct H2UnaryResponse {
    pub status: StatusCode,
    pub headers: HeaderMap,
    pub trailers: Option<HeaderMap>,
    pub body: Vec<u8>,
}

/// Outcome of polling one chunk from an open [`H2Stream`].
#[derive(Debug)]
pub enum H2ChunkPoll {
    Data(Bytes),
    Eof,
    IdleTimeout,
}

/// Live incremental HTTP/2 response stream with deadline & RAII connection/upload cleanup.
pub struct H2Stream {
    pub status: StatusCode,
    pub headers: HeaderMap,
    body: h2::RecvStream,
    deadline: Instant,
    opened_at: Instant,
    last_inbound_ms: Arc<AtomicU64>,
    _conn_guard: Option<AbortOnDrop>,
    _active_stream: Option<ActiveStreamGuard>,
    _upload_guard: Option<AbortOnDrop>,
    upload_watch: Option<UploadWatch>,
}

impl std::fmt::Debug for H2Stream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Headers are omitted: upstream responses can carry cookies or tokens.
        f.debug_struct("H2Stream")
            .field("status", &self.status)
            .finish_non_exhaustive()
    }
}

impl H2Stream {
    #[expect(clippy::too_many_arguments, reason = "internal stream constructor")]
    pub(super) fn from_parts(
        status: StatusCode,
        headers: HeaderMap,
        body: h2::RecvStream,
        deadline: Instant,
        opened_at: Instant,
        last_inbound_ms: Arc<AtomicU64>,
        conn_guard: Option<AbortOnDrop>,
        active_stream: Option<ActiveStreamGuard>,
        upload_guard: Option<AbortOnDrop>,
        upload_watch: Option<UploadWatch>,
    ) -> Self {
        Self {
            status,
            headers,
            body,
            deadline,
            opened_at,
            last_inbound_ms,
            _conn_guard: conn_guard,
            _active_stream: active_stream,
            _upload_guard: upload_guard,
            upload_watch,
        }
    }

    /// Reads the next HTTP/2 DATA chunk bounded by both `idle_wait` and the overall turn deadline.
    pub async fn next_chunk(
        &mut self,
        idle_wait: Option<Duration>,
    ) -> Result<H2ChunkPoll, GatewayFault> {
        if let Some(fault) = self.upload_watch.as_ref().and_then(UploadWatch::take_fault) {
            return Err(fault);
        }
        let left = remaining(self.deadline)?;
        let (wait, is_idle_bound) = match idle_wait {
            Some(iw) if iw < left => (iw, true),
            _ => (left, false),
        };
        let poll_res = if let Some(ref mut watch) = self.upload_watch {
            tokio::select! {
                biased;
                res = tokio::time::timeout(wait, self.body.data()) => res,
                Some(fault) = watch.wait_failed() => return Err(fault),
            }
        } else {
            tokio::time::timeout(wait, self.body.data()).await
        };
        match poll_res {
            Ok(Some(Ok(chunk))) => {
                let elapsed =
                    u64::try_from(self.opened_at.elapsed().as_millis()).unwrap_or(u64::MAX);
                self.last_inbound_ms.store(elapsed, Ordering::Relaxed);
                self.body
                    .flow_control()
                    .release_capacity(chunk.len())
                    .map_err(|_| GatewayFault::new("NATIVE_STREAM_FAILED", 502))?;
                Ok(H2ChunkPoll::Data(chunk))
            }
            Ok(Some(Err(err))) => {
                if let Some(fault) = self.upload_watch.as_ref().and_then(UploadWatch::take_fault) {
                    return Err(fault);
                }
                Err(map_h2_error(&err))
            }
            Ok(None) => Ok(H2ChunkPoll::Eof),
            Err(_) if is_idle_bound => Ok(H2ChunkPoll::IdleTimeout),
            Err(_) => Err(GatewayFault::new("NATIVE_TURN_TIMEOUT", 504)),
        }
    }

    /// Replaces the turn deadline that bounds later reads and any active background upload.
    pub fn set_deadline(&mut self, deadline: Instant) {
        self.deadline = deadline;
        if let Some(ref watch) = self.upload_watch {
            watch.set_deadline(deadline);
        }
    }

    /// Reads optional HTTP/2 trailers once the body stream reaches EOF (`A-009`).
    /// Preserves remote `RST_STREAM`, early-close, and timeout diagnostics.
    pub async fn trailers(&mut self) -> Result<Option<HeaderMap>, GatewayFault> {
        let wait = remaining(self.deadline)
            .unwrap_or(Duration::from_millis(100))
            .min(Duration::from_secs(2));
        match tokio::time::timeout(wait, self.body.trailers()).await {
            Ok(Ok(trailers)) => Ok(trailers),
            Ok(Err(err)) => Err(map_h2_error(&err)),
            Err(_) => Err(GatewayFault::new("NATIVE_TURN_TIMEOUT", 504)),
        }
    }

    /// Drains any remaining trailing frames up to `max_wait` and a `256 KiB` byte budget after
    /// an application completion frame so terminal `grpc-status` trailers are inspected without
    /// converting drain expiry near the turn deadline into `504` (`A-009`).
    pub async fn drain_terminal_trailers(
        &mut self,
        max_wait: Duration,
    ) -> Result<Option<HeaderMap>, GatewayFault> {
        const MAX_DRAIN_BYTES: usize = 256 * 1024;
        let drain_deadline = Instant::now() + max_wait;
        let mut drained = 0usize;
        loop {
            let now = Instant::now();
            if now >= drain_deadline {
                return Ok(None);
            }
            let step = drain_deadline - now;
            match tokio::time::timeout(step, self.body.data()).await {
                Ok(Some(Ok(chunk))) => {
                    drained = drained.saturating_add(chunk.len());
                    if drained > MAX_DRAIN_BYTES {
                        return Err(GatewayFault::new("NATIVE_TRAILER_DRAIN_LIMIT", 502));
                    }
                    self.body
                        .flow_control()
                        .release_capacity(chunk.len())
                        .map_err(|_| GatewayFault::new("NATIVE_STREAM_FAILED", 502))?;
                }
                Ok(Some(Err(err))) => return Err(map_h2_error(&err)),
                Ok(None) => return self.trailers().await,
                Err(_) => return Ok(None),
            }
        }
    }
}

/// Opens an HTTP/2 POST request stream and resolves as soon as response headers arrive.
pub async fn open_h2_stream(
    target: &Url,
    headers: HeaderMap,
    payload: Bytes,
    timeout: Duration,
    keepalive: H2Keepalive,
    env: &EnvSnapshot,
) -> Result<H2Stream, GatewayFault> {
    open_h2_stream_with_method(
        target,
        Method::POST,
        headers,
        payload,
        timeout,
        keepalive,
        env,
    )
    .await
}

/// Opens an HTTP/2 request stream with an explicit HTTP method (e.g. `POST`, `PUT`).
pub async fn open_h2_stream_with_method(
    target: &Url,
    method: Method,
    mut headers: HeaderMap,
    payload: Bytes,
    timeout: Duration,
    keepalive: H2Keepalive,
    env: &EnvSnapshot,
) -> Result<H2Stream, GatewayFault> {
    if !headers.contains_key(http::header::USER_AGENT) {
        headers.insert(http::header::USER_AGENT, outbound_user_agent_header(env));
    }
    let deadline = Instant::now() + timeout;
    let raw_host = target
        .host_str()
        .ok_or_else(|| GatewayFault::new("NATIVE_CONNECTION_FAILED", 502))?;
    let bare_host = raw_host.trim_matches(['[', ']']).to_string();
    let port = target.port_or_known_default().unwrap_or(443);

    if target.scheme() == "http" && !matches!(bare_host.as_str(), "127.0.0.1" | "localhost" | "::1")
    {
        return Err(GatewayFault::new("TLS_REQUIRED", 502));
    }

    let proxy = if target.scheme() == "http" {
        None
    } else {
        resolve_proxy_for_url(target, env)
    };
    let env_keepalive = H2Keepalive::from_env(env)?;
    let keepalive = if keepalive == H2Keepalive::default() {
        env_keepalive
    } else {
        keepalive
    };
    let use_pool = keepalive == env_keepalive;

    if use_pool {
        let pool_key = H2PoolKey::new(target.scheme(), &bare_host, port, proxy.as_ref(), keepalive);
        let mut stale_retries = 0u8;
        let mut joined_cold_dial = false;
        loop {
            match acquire_or_join_dial(&pool_key) {
                Some(PoolAcquire::Ready(handle, active_guard)) => {
                    // Never replay a POST on a freshly joined cold dial (matches dial owner rule).
                    let allow_retry = !joined_cold_dial && stale_retries < 1;
                    match open_stream_on_pooled(
                        &handle,
                        active_guard,
                        method.clone(),
                        target,
                        headers.clone(),
                        payload.clone(),
                        deadline,
                        allow_retry,
                    )
                    .await
                    {
                        Ok(stream) => return Ok(stream),
                        Err(PooledOpenError::Stale) => {
                            evict_pooled_handle(&pool_key, handle.id);
                            stale_retries += 1;
                            joined_cold_dial = false;
                        }
                        Err(PooledOpenError::Terminal(err)) => return Err(err),
                    }
                }
                Some(PoolAcquire::WaitForDial(mut rx)) => {
                    let wait = remaining(deadline)?;
                    if tokio::time::timeout(wait, rx.changed()).await.is_err() {
                        return Err(GatewayFault::new("NATIVE_TURN_TIMEOUT", 504));
                    }
                    match rx.borrow().clone() {
                        DialOutcome::Failed(err) => return Err(err),
                        DialOutcome::Ready => joined_cold_dial = true,
                        DialOutcome::Reelect | DialOutcome::Pending => joined_cold_dial = false,
                    }
                }
                Some(PoolAcquire::Dial(dial_guard)) => {
                    let handle = match dial_pooled_h2(
                        pool_key.clone(),
                        target.scheme(),
                        &bare_host,
                        port,
                        proxy.as_ref(),
                        deadline,
                        keepalive,
                    )
                    .await
                    {
                        Ok(h) => h,
                        Err(err) => {
                            fail_dial(dial_guard, &err);
                            return Err(err);
                        }
                    };
                    let active_guard = finish_dial_and_acquire(dial_guard, handle.clone());
                    return open_stream_on_pooled(
                        &handle,
                        active_guard,
                        method,
                        target,
                        headers,
                        payload,
                        deadline,
                        false,
                    )
                    .await
                    .map_err(|e| match e {
                        PooledOpenError::Stale => {
                            GatewayFault::new("NATIVE_STREAM_CLOSED_EARLY", 502)
                                .with_transport_closed_early()
                        }
                        PooledOpenError::Terminal(err) => err,
                    });
                }
                None => break,
            }
        }
    }

    if target.scheme() == "http" {
        let tcp = tokio::time::timeout(
            remaining(deadline)?,
            TcpStream::connect((bare_host.as_str(), port)),
        )
        .await
        .map_err(|_| GatewayFault::new("NATIVE_TURN_TIMEOUT", 504))?
        .map_err(|_| GatewayFault::new("NATIVE_CONNECTION_FAILED", 502))?;
        let _ = tcp.set_nodelay(true);
        return open_h2_over_stream(tcp, method, target, headers, payload, deadline, keepalive)
            .await;
    }

    let tls_cfg = build_h2_tls_config()?;
    let server_name = ServerName::try_from(bare_host.clone())
        .map_err(|_| GatewayFault::new("NATIVE_CONNECTION_FAILED", 502))?;
    let connector = TlsConnector::from(tls_cfg);

    if let Some(proxy_cfg) = proxy {
        let upgraded = establish_connect_tunnel(&proxy_cfg, &bare_host, port, deadline).await?;
        let left = remaining(deadline)?;
        let tls =
            tokio::time::timeout(left, connector.connect(server_name, TokioIo::new(upgraded)))
                .await
                .map_err(|_| GatewayFault::new("NATIVE_TURN_TIMEOUT", 504))?
                .map_err(|_| GatewayFault::new("NATIVE_CONNECTION_FAILED", 502))?;
        open_h2_over_stream(tls, method, target, headers, payload, deadline, keepalive).await
    } else {
        let left = remaining(deadline)?;
        let tcp = tokio::time::timeout(left, TcpStream::connect((bare_host.as_str(), port)))
            .await
            .map_err(|_| GatewayFault::new("NATIVE_TURN_TIMEOUT", 504))?
            .map_err(|_| GatewayFault::new("NATIVE_CONNECTION_FAILED", 502))?;
        let _ = tcp.set_nodelay(true);
        let left = remaining(deadline)?;
        let tls = tokio::time::timeout(left, connector.connect(server_name, tcp))
            .await
            .map_err(|_| GatewayFault::new("NATIVE_TURN_TIMEOUT", 504))?
            .map_err(|_| GatewayFault::new("NATIVE_CONNECTION_FAILED", 502))?;
        open_h2_over_stream(tls, method, target, headers, payload, deadline, keepalive).await
    }
}

/// Executes a unary HTTP/2 request with an explicit HTTP method and response byte cap.
pub async fn send_h2_request_with_method(
    target: &Url,
    method: Method,
    headers: HeaderMap,
    payload: Bytes,
    timeout: Duration,
    max_bytes: usize,
    env: &EnvSnapshot,
) -> Result<H2UnaryResponse, GatewayFault> {
    let mut stream = open_h2_stream_with_method(
        target,
        method,
        headers,
        payload,
        timeout,
        H2Keepalive::default(),
        env,
    )
    .await?;
    let mut body = Vec::new();
    while let H2ChunkPoll::Data(chunk) = stream.next_chunk(None).await? {
        if body.len().saturating_add(chunk.len()) > max_bytes {
            return Err(GatewayFault::new("RESPONSE_TOO_LARGE", 502));
        }
        body.extend_from_slice(&chunk);
    }
    let trailers = stream.trailers().await?;
    Ok(H2UnaryResponse {
        status: stream.status,
        headers: stream.headers,
        trailers,
        body,
    })
}

/// Opens a direct or `CONNECT`-tunneled TLS stream (`https://`) or loopback cleartext h2c stream
/// and collects the full unary HTTP/2 response.
pub async fn send_h2_request(
    target: &Url,
    headers: HeaderMap,
    payload: Bytes,
    timeout: Duration,
    env: &EnvSnapshot,
) -> Result<H2UnaryResponse, GatewayFault> {
    send_h2_request_with_keepalive(
        target,
        headers,
        payload,
        timeout,
        H2Keepalive::default(),
        env,
    )
    .await
}

/// Runs a single unary HTTP/2 request with explicit PING/PONG keepalive timings.
pub async fn send_h2_request_with_keepalive(
    target: &Url,
    headers: HeaderMap,
    payload: Bytes,
    timeout: Duration,
    keepalive: H2Keepalive,
    env: &EnvSnapshot,
) -> Result<H2UnaryResponse, GatewayFault> {
    let mut stream = open_h2_stream(target, headers, payload, timeout, keepalive, env).await?;
    let mut body = Vec::new();
    while let H2ChunkPoll::Data(chunk) = stream.next_chunk(None).await? {
        if body.len().saturating_add(chunk.len()) > MAX_MESSAGE_BYTES {
            return Err(GatewayFault::new("NATIVE_STREAM_FAILED", 502));
        }
        body.extend_from_slice(&chunk);
    }
    let trailers = stream.trailers().await?;
    Ok(H2UnaryResponse {
        status: stream.status,
        headers: stream.headers,
        trailers,
        body,
    })
}

/// Executes a bounded HTTP/1.1 request with streaming response-size cap `max_bytes`
/// and `HTTPS_PROXY`/`ALL_PROXY`/`NO_PROXY` support (HTTPS targets only).
pub async fn send_http1_request(
    target: &Url,
    method: Method,
    headers: HeaderMap,
    payload: Bytes,
    timeout: Duration,
    max_bytes: usize,
    env: &EnvSnapshot,
) -> Result<H2UnaryResponse, GatewayFault> {
    send_http1_request_checked(
        target,
        method,
        headers,
        payload,
        timeout,
        max_bytes,
        env,
        None,
        |_, _| Ok(()),
    )
    .await
}

/// Executes a bounded HTTP/1.1 request with optional pinned destination IP (bypassing any proxy
/// to defeat DNS-rebinding TOCTOU and proxy SSRF) and pre-body header validation so rejected
/// responses (`206`, `Content-Range`, wrong MIME, oversize `Content-Length`) never buffer body bytes.
#[expect(
    clippy::too_many_arguments,
    reason = "shared pinned/checked HTTP/1.1 transport"
)]
pub async fn send_http1_request_checked<F>(
    target: &Url,
    method: Method,
    mut headers: HeaderMap,
    payload: Bytes,
    timeout: Duration,
    max_bytes: usize,
    env: &EnvSnapshot,
    pinned_addr: Option<SocketAddr>,
    on_headers: F,
) -> Result<H2UnaryResponse, GatewayFault>
where
    F: FnOnce(StatusCode, &HeaderMap) -> Result<(), GatewayFault>,
{
    if !headers.contains_key(http::header::USER_AGENT) {
        headers.insert(http::header::USER_AGENT, outbound_user_agent_header(env));
    }
    let deadline = Instant::now() + timeout;
    let raw_host = target
        .host_str()
        .ok_or_else(|| GatewayFault::new("NATIVE_CONNECTION_FAILED", 502))?;
    let bare_host = raw_host.trim_matches(['[', ']']).to_string();
    let default_port = if target.scheme() == "https" { 443 } else { 80 };
    let port = target.port().unwrap_or(default_port);
    let host_header = if target.port().is_some() {
        format!("{raw_host}:{port}")
    } else {
        raw_host.to_string()
    };
    let path_and_query = match target.query() {
        Some(q) => format!("{}?{q}", target.path()),
        None => target.path().to_string(),
    };

    if target.scheme() == "https" {
        let tls_cfg = build_http1_tls_config()?;
        let server_name = ServerName::try_from(bare_host.clone())
            .map_err(|_| GatewayFault::new("NATIVE_CONNECTION_FAILED", 502))?;
        let connector = TlsConnector::from(tls_cfg);
        if let Some(addr) = pinned_addr {
            let tcp = tokio::time::timeout(remaining(deadline)?, TcpStream::connect(addr))
                .await
                .map_err(|_| GatewayFault::new("NATIVE_TURN_TIMEOUT", 504))?
                .map_err(|_| GatewayFault::new("NATIVE_CONNECTION_FAILED", 502))?;
            let _ = tcp.set_nodelay(true);
            let tls =
                tokio::time::timeout(remaining(deadline)?, connector.connect(server_name, tcp))
                    .await
                    .map_err(|_| GatewayFault::new("NATIVE_TURN_TIMEOUT", 504))?
                    .map_err(|_| GatewayFault::new("NATIVE_CONNECTION_FAILED", 502))?;
            run_http1_over_stream(
                tls,
                method,
                &path_and_query,
                &host_header,
                headers,
                payload,
                max_bytes,
                deadline,
                on_headers,
            )
            .await
        } else if let Some(proxy_cfg) = resolve_proxy_for_url(target, env) {
            let upgraded = establish_connect_tunnel(&proxy_cfg, &bare_host, port, deadline).await?;
            let tls = tokio::time::timeout(
                remaining(deadline)?,
                connector.connect(server_name, TokioIo::new(upgraded)),
            )
            .await
            .map_err(|_| GatewayFault::new("NATIVE_TURN_TIMEOUT", 504))?
            .map_err(|_| GatewayFault::new("NATIVE_CONNECTION_FAILED", 502))?;
            run_http1_over_stream(
                tls,
                method,
                &path_and_query,
                &host_header,
                headers,
                payload,
                max_bytes,
                deadline,
                on_headers,
            )
            .await
        } else {
            let tcp = tokio::time::timeout(
                remaining(deadline)?,
                TcpStream::connect((bare_host.as_str(), port)),
            )
            .await
            .map_err(|_| GatewayFault::new("NATIVE_TURN_TIMEOUT", 504))?
            .map_err(|_| GatewayFault::new("NATIVE_CONNECTION_FAILED", 502))?;
            let _ = tcp.set_nodelay(true);
            let tls =
                tokio::time::timeout(remaining(deadline)?, connector.connect(server_name, tcp))
                    .await
                    .map_err(|_| GatewayFault::new("NATIVE_TURN_TIMEOUT", 504))?
                    .map_err(|_| GatewayFault::new("NATIVE_CONNECTION_FAILED", 502))?;
            run_http1_over_stream(
                tls,
                method,
                &path_and_query,
                &host_header,
                headers,
                payload,
                max_bytes,
                deadline,
                on_headers,
            )
            .await
        }
    } else {
        // HTTP/1.1 proxy tunnels apply only to `https:` targets.
        let tcp = match pinned_addr {
            Some(addr) => tokio::time::timeout(remaining(deadline)?, TcpStream::connect(addr))
                .await
                .map_err(|_| GatewayFault::new("NATIVE_TURN_TIMEOUT", 504))?
                .map_err(|_| GatewayFault::new("NATIVE_CONNECTION_FAILED", 502))?,
            None => tokio::time::timeout(
                remaining(deadline)?,
                TcpStream::connect((bare_host.as_str(), port)),
            )
            .await
            .map_err(|_| GatewayFault::new("NATIVE_TURN_TIMEOUT", 504))?
            .map_err(|_| GatewayFault::new("NATIVE_CONNECTION_FAILED", 502))?,
        };
        let _ = tcp.set_nodelay(true);
        run_http1_over_stream(
            tcp,
            method,
            &path_and_query,
            &host_header,
            headers,
            payload,
            max_bytes,
            deadline,
            on_headers,
        )
        .await
    }
}

#[expect(clippy::too_many_arguments, reason = "internal HTTP/1.1 runner")]
async fn run_http1_over_stream<S, F>(
    stream: S,
    method: Method,
    request_target: &str,
    host_header: &str,
    headers: HeaderMap,
    payload: Bytes,
    max_bytes: usize,
    deadline: Instant,
    on_headers: F,
) -> Result<H2UnaryResponse, GatewayFault>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    F: FnOnce(StatusCode, &HeaderMap) -> Result<(), GatewayFault>,
{
    let (mut sender, conn) = tokio::time::timeout(
        remaining(deadline)?,
        http1::Builder::new().handshake(TokioIo::new(stream)),
    )
    .await
    .map_err(|_| GatewayFault::new("NATIVE_TURN_TIMEOUT", 504))?
    .map_err(|_| GatewayFault::new("NATIVE_CONNECTION_FAILED", 502))?;
    let _conn_guard = AbortOnDrop::new(tokio::spawn(async move {
        let _ = conn.await;
    }));

    let mut req_builder = Request::builder()
        .method(method)
        .uri(request_target)
        .header(http::header::HOST, host_header);
    for (k, v) in &headers {
        if k != http::header::HOST {
            req_builder = req_builder.header(k, v);
        }
    }
    let req = req_builder
        .body(Full::new(payload))
        .map_err(|_| GatewayFault::new("NATIVE_CONNECTION_FAILED", 502))?;
    let resp = tokio::time::timeout(remaining(deadline)?, sender.send_request(req))
        .await
        .map_err(|_| GatewayFault::new("NATIVE_TURN_TIMEOUT", 504))?
        .map_err(|_| GatewayFault::new("NATIVE_CONNECTION_FAILED", 502))?;
    let status = resp.status();
    let resp_headers = resp.headers().clone();
    on_headers(status, &resp_headers)?;
    if let Some(cl) = resp_headers
        .get(http::header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<usize>().ok())
        && cl > max_bytes
    {
        return Err(GatewayFault::new("RESPONSE_TOO_LARGE", 502));
    }
    let limited = Limited::new(resp.into_body(), max_bytes);
    let collected = tokio::time::timeout(remaining(deadline)?, limited.collect())
        .await
        .map_err(|_| GatewayFault::new("NATIVE_TURN_TIMEOUT", 504))?
        .map_err(|err| {
            if err.is::<http_body_util::LengthLimitError>() {
                GatewayFault::new("RESPONSE_TOO_LARGE", 502)
            } else {
                GatewayFault::new("NATIVE_STREAM_FAILED", 502)
            }
        })?;
    let body = collected.to_bytes();
    Ok(H2UnaryResponse {
        status,
        headers: resp_headers,
        trailers: None,
        body: body.to_vec(),
    })
}

pub(super) fn remaining(deadline: Instant) -> Result<Duration, GatewayFault> {
    let now = Instant::now();
    if now >= deadline {
        return Err(GatewayFault::new("NATIVE_TURN_TIMEOUT", 504));
    }
    Ok(deadline - now)
}

pub(super) async fn establish_connect_tunnel(
    proxy: &ProxyConfig,
    target_host: &str,
    target_port: u16,
    deadline: Instant,
) -> Result<hyper::upgrade::Upgraded, GatewayFault> {
    let connect_deadline = deadline.min(Instant::now() + DEFAULT_CONNECT_TIMEOUT);
    let wait =
        remaining(connect_deadline).map_err(|_| GatewayFault::new("PROXY_CONNECT_TIMEOUT", 502))?;
    let tcp = tokio::time::timeout(wait, TcpStream::connect((proxy.host.as_str(), proxy.port)))
        .await
        .map_err(|_| GatewayFault::new("PROXY_CONNECT_TIMEOUT", 502))?
        .map_err(|_| GatewayFault::new("NATIVE_CONNECTION_FAILED", 502))?;
    let _ = tcp.set_nodelay(true);

    if proxy.scheme == "https" {
        let h1_tls = build_http1_tls_config()?;
        let name = ServerName::try_from(proxy.host.clone())
            .map_err(|_| GatewayFault::new("NATIVE_CONNECTION_FAILED", 502))?;
        let tls_wait = remaining(connect_deadline)
            .map_err(|_| GatewayFault::new("PROXY_CONNECT_TIMEOUT", 502))?;
        let tls = tokio::time::timeout(tls_wait, TlsConnector::from(h1_tls).connect(name, tcp))
            .await
            .map_err(|_| GatewayFault::new("PROXY_CONNECT_TIMEOUT", 502))?
            .map_err(|_| GatewayFault::new("NATIVE_CONNECTION_FAILED", 502))?;
        send_connect_on_stream(tls, proxy, target_host, target_port, connect_deadline).await
    } else {
        send_connect_on_stream(tcp, proxy, target_host, target_port, connect_deadline).await
    }
}

async fn send_connect_on_stream<S>(
    stream: S,
    proxy: &ProxyConfig,
    target_host: &str,
    target_port: u16,
    deadline: Instant,
) -> Result<hyper::upgrade::Upgraded, GatewayFault>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let hs_wait =
        remaining(deadline).map_err(|_| GatewayFault::new("PROXY_CONNECT_TIMEOUT", 502))?;
    let (mut sender, conn) = tokio::time::timeout(
        hs_wait,
        http1::Builder::new()
            .title_case_headers(true)
            .handshake(TokioIo::new(stream)),
    )
    .await
    .map_err(|_| GatewayFault::new("PROXY_CONNECT_TIMEOUT", 502))?
    .map_err(|_| GatewayFault::new("NATIVE_CONNECTION_FAILED", 502))?;
    let conn_guard = AbortOnDrop::new(tokio::spawn(async move {
        let _ = conn.with_upgrades().await;
    }));
    let authority = if target_host.contains(':') {
        format!("[{target_host}]:{target_port}")
    } else {
        format!("{target_host}:{target_port}")
    };
    let mut req = Request::builder()
        .method("CONNECT")
        .uri(&authority)
        .header("Host", &authority);
    if let Some(ref auth) = proxy.auth_header {
        req = req.header("Proxy-Authorization", auth);
    }
    let req = req
        .body(Empty::<Bytes>::new())
        .map_err(|_| GatewayFault::new("NATIVE_CONNECTION_FAILED", 502))?;
    let send_wait =
        remaining(deadline).map_err(|_| GatewayFault::new("PROXY_CONNECT_TIMEOUT", 502))?;
    let resp = tokio::time::timeout(send_wait, sender.send_request(req))
        .await
        .map_err(|_| GatewayFault::new("PROXY_CONNECT_TIMEOUT", 502))?
        .map_err(|_| GatewayFault::new("NATIVE_CONNECTION_FAILED", 502))?;
    if resp.status() != StatusCode::OK {
        return Err(GatewayFault::new("NATIVE_CONNECTION_FAILED", 502));
    }
    let upg_wait =
        remaining(deadline).map_err(|_| GatewayFault::new("PROXY_CONNECT_TIMEOUT", 502))?;
    let upgraded = tokio::time::timeout(upg_wait, hyper::upgrade::on(resp))
        .await
        .map_err(|_| GatewayFault::new("PROXY_CONNECT_TIMEOUT", 502))?
        .map_err(|_| GatewayFault::new("NATIVE_CONNECTION_FAILED", 502))?;
    conn_guard.detach();
    Ok(upgraded)
}

async fn open_h2_over_stream<S>(
    stream: S,
    method: Method,
    target: &Url,
    headers: HeaderMap,
    payload: Bytes,
    deadline: Instant,
    keepalive: H2Keepalive,
) -> Result<H2Stream, GatewayFault>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let mut builder = h2::client::Builder::new();
    builder
        .initial_window_size(H2_INITIAL_STREAM_WINDOW)
        .initial_connection_window_size(H2_INITIAL_CONN_WINDOW)
        .max_frame_size(H2_MAX_FRAME_SIZE);
    let (mut send_req, mut conn) =
        tokio::time::timeout(remaining(deadline)?, builder.handshake(stream))
            .await
            .map_err(|_| GatewayFault::new("NATIVE_TURN_TIMEOUT", 504))?
            .map_err(|_| GatewayFault::new("NATIVE_CONNECTION_FAILED", 502))?;
    let opened_at = Instant::now();
    let last_inbound_ms = Arc::new(AtomicU64::new(0));
    let last_inbound_ka = Arc::clone(&last_inbound_ms);
    let ping_pong = conn.ping_pong();
    let conn_guard = AbortOnDrop::new(tokio::spawn(async move {
        let Some(mut pp) = ping_pong else {
            let _ = conn.await;
            return;
        };
        let keepalive_loop = async {
            if keepalive.ping_interval.is_zero() {
                std::future::pending::<()>().await;
                return;
            }
            let ping_ms = u64::try_from(keepalive.ping_interval.as_millis()).unwrap_or(u64::MAX);
            loop {
                let now_ms = u64::try_from(opened_at.elapsed().as_millis()).unwrap_or(u64::MAX);
                let elapsed = now_ms.saturating_sub(last_inbound_ka.load(Ordering::Relaxed));
                if elapsed < ping_ms {
                    tokio::time::sleep(Duration::from_millis(ping_ms - elapsed)).await;
                    continue;
                }
                let before_ms = last_inbound_ka.load(Ordering::Relaxed);
                match tokio::time::timeout(keepalive.stall_watchdog, pp.ping(h2::Ping::opaque()))
                    .await
                {
                    Ok(Ok(_)) => tokio::time::sleep(keepalive.ping_interval).await,
                    Err(_) if last_inbound_ka.load(Ordering::Relaxed) != before_ms => {}
                    _ => break,
                }
            }
        };
        tokio::select! {
            res = &mut conn => {
                let _ = res;
            }
            () = keepalive_loop => {}
        }
    }));

    send_h2_on_sender(
        &mut send_req,
        method,
        target,
        headers,
        payload,
        deadline,
        opened_at,
        last_inbound_ms,
        Some(conn_guard),
        None,
        None,
        false,
    )
    .await
    .map_err(|e| match e {
        PooledOpenError::Stale => {
            GatewayFault::new("NATIVE_STREAM_CLOSED_EARLY", 502).with_transport_closed_early()
        }
        PooledOpenError::Terminal(err) => err,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builds_cached_pure_rust_h2_tls_config() {
        let a = build_h2_tls_config().expect("TLS config builds");
        let b = build_h2_tls_config().expect("cached TLS config builds");
        assert!(Arc::ptr_eq(&a, &b));
        assert_eq!(a.alpn_protocols, vec![b"h2".to_vec()]);
    }
}

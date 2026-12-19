//! Streaming HTTP/1.1 client response reader and bounded WHATWG SSE event decoder.
//!
//! Used by the `gemini-gateway mcp` stdio bridge so Streamable HTTP `POST /mcp`
//! responses returning `text/event-stream` can forward `notifications/progress`
//! live to stdout and reset idle timeouts on `: keepalive` frames for 10+ minute tasks.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use http::{HeaderMap, Method, Request, StatusCode};
use http_body_util::{BodyExt, Full, Limited};
use hyper::body::Incoming;
use hyper::client::conn::http1;
use hyper_util::rt::TokioIo;
use rustls::pki_types::ServerName;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;
use url::Url;

use crate::gateway::environment::EnvSnapshot;
use crate::gateway::error::GatewayFault;
use crate::wire::h2_pool::AbortOnDrop;
use crate::wire::proxy::resolve_proxy_for_url;
use crate::wire::transport::{
    H2UnaryResponse, build_http1_tls_config, establish_connect_tunnel, remaining,
};
use crate::wire::user_agent::outbound_user_agent_header;

/// Open HTTP/1.1 response stream whose body can be consumed incrementally or collected bounded.
pub struct Http1ResponseStream {
    pub status: StatusCode,
    pub headers: HeaderMap,
    body: Incoming,
    _conn_guard: AbortOnDrop,
}

impl std::fmt::Debug for Http1ResponseStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Http1ResponseStream")
            .field("status", &self.status)
            .field("headers", &self.headers)
            .finish_non_exhaustive()
    }
}

impl Http1ResponseStream {
    /// Returns `true` when `Content-Type` has media type `text/event-stream`.
    #[must_use]
    pub fn is_event_stream(&self) -> bool {
        self.headers
            .get(http::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .and_then(|raw| raw.split(';').next())
            .is_some_and(|media| media.trim().eq_ignore_ascii_case("text/event-stream"))
    }

    /// Reads the next data chunk from the HTTP/1.1 response body, resetting `idle_timeout` per chunk.
    pub async fn next_chunk(
        &mut self,
        idle_timeout: Duration,
    ) -> Result<Option<Bytes>, GatewayFault> {
        loop {
            let next = tokio::time::timeout(idle_timeout, self.body.frame())
                .await
                .map_err(|_| GatewayFault::new("NATIVE_TURN_TIMEOUT", 504))?;
            match next {
                Some(Ok(frame)) => {
                    if let Ok(data) = frame.into_data()
                        && !data.is_empty()
                    {
                        return Ok(Some(data));
                    }
                }
                Some(Err(_)) => return Err(GatewayFault::new("NATIVE_STREAM_FAILED", 502)),
                None => return Ok(None),
            }
        }
    }

    /// Collects the entire remaining body up to `max_bytes` within `timeout`.
    pub async fn collect_limited(
        self,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<Vec<u8>, GatewayFault> {
        if let Some(cl) = self
            .headers
            .get(http::header::CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.trim().parse::<usize>().ok())
            && cl > max_bytes
        {
            return Err(GatewayFault::new("RESPONSE_TOO_LARGE", 502));
        }
        let limited = Limited::new(self.body, max_bytes);
        let collected = tokio::time::timeout(timeout, limited.collect())
            .await
            .map_err(|_| GatewayFault::new("NATIVE_TURN_TIMEOUT", 504))?
            .map_err(|err| {
                if err.is::<http_body_util::LengthLimitError>() {
                    GatewayFault::new("RESPONSE_TOO_LARGE", 502)
                } else {
                    GatewayFault::new("NATIVE_STREAM_FAILED", 502)
                }
            })?;
        Ok(collected.to_bytes().to_vec())
    }
}

/// Opens a streaming HTTP/1.1 request and returns once response headers arrive within `headers_timeout`.
pub async fn send_http1_stream(
    target: &Url,
    method: Method,
    mut headers: HeaderMap,
    payload: Bytes,
    headers_timeout: Duration,
    env: &EnvSnapshot,
) -> Result<Http1ResponseStream, GatewayFault> {
    if !headers.contains_key(http::header::USER_AGENT) {
        headers.insert(http::header::USER_AGENT, outbound_user_agent_header(env));
    }
    let deadline = Instant::now() + headers_timeout;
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
        if let Some(proxy_cfg) = resolve_proxy_for_url(target, env) {
            let upgraded = establish_connect_tunnel(&proxy_cfg, &bare_host, port, deadline).await?;
            let tls = tokio::time::timeout(
                remaining(deadline)?,
                connector.connect(server_name, TokioIo::new(upgraded)),
            )
            .await
            .map_err(|_| GatewayFault::new("NATIVE_TURN_TIMEOUT", 504))?
            .map_err(|_| GatewayFault::new("NATIVE_CONNECTION_FAILED", 502))?;
            open_http1_stream(
                tls,
                method,
                &path_and_query,
                &host_header,
                headers,
                payload,
                deadline,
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
            open_http1_stream(
                tls,
                method,
                &path_and_query,
                &host_header,
                headers,
                payload,
                deadline,
            )
            .await
        }
    } else {
        let tcp = tokio::time::timeout(
            remaining(deadline)?,
            TcpStream::connect((bare_host.as_str(), port)),
        )
        .await
        .map_err(|_| GatewayFault::new("NATIVE_TURN_TIMEOUT", 504))?
        .map_err(|_| GatewayFault::new("NATIVE_CONNECTION_FAILED", 502))?;
        let _ = tcp.set_nodelay(true);
        open_http1_stream(
            tcp,
            method,
            &path_and_query,
            &host_header,
            headers,
            payload,
            deadline,
        )
        .await
    }
}

async fn open_http1_stream<S>(
    stream: S,
    method: Method,
    request_target: &str,
    host_header: &str,
    headers: HeaderMap,
    payload: Bytes,
    deadline: Instant,
) -> Result<Http1ResponseStream, GatewayFault>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let (mut sender, conn) = tokio::time::timeout(
        remaining(deadline)?,
        http1::Builder::new().handshake(TokioIo::new(stream)),
    )
    .await
    .map_err(|_| GatewayFault::new("NATIVE_TURN_TIMEOUT", 504))?
    .map_err(|_| GatewayFault::new("NATIVE_CONNECTION_FAILED", 502))?;
    let conn_guard = AbortOnDrop::new(tokio::spawn(async move {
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
    Ok(Http1ResponseStream {
        status,
        headers: resp_headers,
        body: resp.into_body(),
        _conn_guard: conn_guard,
    })
}

/// Incremental, bounded WHATWG Server-Sent Events (`text/event-stream`) frame decoder.
///
/// Discards `: keepalive` comment lines in O(1) memory while bounding any single line or
/// accumulated event `data:` payload to `max_event_bytes`.
#[derive(Debug)]
pub struct SseEventDecoder {
    line_buf: Vec<u8>,
    data_buf: String,
    has_data: bool,
    max_event_bytes: usize,
}

impl SseEventDecoder {
    #[must_use]
    pub const fn new(max_event_bytes: usize) -> Self {
        Self {
            line_buf: Vec::new(),
            data_buf: String::new(),
            has_data: false,
            max_event_bytes,
        }
    }

    /// Feeds arbitrary bytes from the SSE stream and returns any complete event `data` payloads.
    pub fn push(&mut self, chunk: &[u8]) -> Result<Vec<String>, GatewayFault> {
        let mut events = Vec::new();
        for &byte in chunk {
            if byte == b'\n' {
                if let Some(ev) = self.flush_line()? {
                    events.push(ev);
                }
            } else {
                if self.line_buf.len() >= self.max_event_bytes {
                    return Err(GatewayFault::new("RESPONSE_TOO_LARGE", 502));
                }
                self.line_buf.push(byte);
            }
        }
        Ok(events)
    }

    /// Flushes any trailing buffered line/event when the HTTP stream reaches EOF.
    pub fn finish(&mut self) -> Result<Option<String>, GatewayFault> {
        if !self.line_buf.is_empty()
            && let Some(ev) = self.flush_line()?
        {
            return Ok(Some(ev));
        }
        if self.has_data {
            self.has_data = false;
            return Ok(Some(std::mem::take(&mut self.data_buf)));
        }
        Ok(None)
    }

    fn flush_line(&mut self) -> Result<Option<String>, GatewayFault> {
        if self.line_buf.last() == Some(&b'\r') {
            self.line_buf.pop();
        }
        let result = if self.line_buf.is_empty() {
            if self.has_data {
                self.has_data = false;
                Ok(Some(std::mem::take(&mut self.data_buf)))
            } else {
                Ok(None)
            }
        } else if self.line_buf.first() == Some(&b':') {
            Ok(None)
        } else if let Some(rest) = self.line_buf.strip_prefix(b"data:") {
            let trimmed = rest.strip_prefix(b" ").unwrap_or(rest);
            let text = std::str::from_utf8(trimmed)
                .map_err(|_| GatewayFault::new("INVALID_RESPONSE", 502))?;
            let extra = usize::from(self.has_data).saturating_add(text.len());
            if self.data_buf.len().saturating_add(extra) > self.max_event_bytes {
                return Err(GatewayFault::new("RESPONSE_TOO_LARGE", 502));
            }
            if self.has_data {
                self.data_buf.push('\n');
            }
            self.data_buf.push_str(text);
            self.has_data = true;
            Ok(None)
        } else {
            Ok(None)
        };
        self.line_buf.clear();
        result
    }
}

struct SharedBudgetGuard<'a> {
    budget: &'a AtomicUsize,
    charged: usize,
}

impl<'a> SharedBudgetGuard<'a> {
    const fn new(budget: &'a AtomicUsize) -> Self {
        Self { budget, charged: 0 }
    }

    fn charge(&mut self, n: usize) -> Result<(), GatewayFault> {
        if n == 0 {
            return Ok(());
        }
        let mut cur = self.budget.load(Ordering::Acquire);
        loop {
            let Some(next) = cur.checked_sub(n) else {
                return Err(GatewayFault::new("RESPONSE_TOO_LARGE", 502));
            };
            match self
                .budget
                .compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => {
                    self.charged = self.charged.saturating_add(n);
                    return Ok(());
                }
                Err(actual) => cur = actual,
            }
        }
    }

    fn commit(mut self) {
        self.charged = 0;
    }
}

impl Drop for SharedBudgetGuard<'_> {
    fn drop(&mut self) {
        if self.charged > 0 {
            self.budget.fetch_add(self.charged, Ordering::AcqRel);
        }
    }
}

#[expect(clippy::too_many_arguments, reason = "internal HTTP/1.1 runner")]
pub(super) async fn run_http1_over_stream<S, F>(
    stream: S,
    method: Method,
    request_target: &str,
    host_header: &str,
    headers: HeaderMap,
    payload: Bytes,
    max_bytes: usize,
    shared_budget: Option<&AtomicUsize>,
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
    let body = if let Some(budget) = shared_budget {
        let mut guard = SharedBudgetGuard::new(budget);
        let mut incoming = resp.into_body();
        let mut out = Vec::new();
        while let Some(frame_res) = tokio::time::timeout(remaining(deadline)?, incoming.frame())
            .await
            .map_err(|_| GatewayFault::new("NATIVE_TURN_TIMEOUT", 504))?
        {
            let frame = frame_res.map_err(|_| GatewayFault::new("NATIVE_STREAM_FAILED", 502))?;
            if let Ok(data) = frame.into_data()
                && !data.is_empty()
            {
                if out.len().saturating_add(data.len()) > max_bytes {
                    return Err(GatewayFault::new("RESPONSE_TOO_LARGE", 502));
                }
                guard.charge(data.len())?;
                out.extend_from_slice(&data);
            }
        }
        guard.commit();
        out
    } else {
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
        collected.to_bytes().to_vec()
    };
    Ok(H2UnaryResponse {
        status,
        headers: resp_headers,
        trailers: None,
        body,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sse_decoder_discards_keepalives_and_reassembles_chunked_events() {
        let mut dec = SseEventDecoder::new(256);
        let mut events = Vec::new();
        let stream = b": connected\n\n: keepalive\r\n\r\nevent: message\ndata: {\"a\":1}\n\ndata: line1\ndata: line2\n\n";
        for chunk in stream.chunks(5) {
            events.extend(dec.push(chunk).unwrap());
        }
        if let Some(last) = dec.finish().unwrap() {
            events.push(last);
        }
        assert_eq!(events, vec!["{\"a\":1}", "line1\nline2"]);
    }

    #[test]
    fn sse_decoder_enforces_event_byte_cap_without_counting_keepalives() {
        let mut dec = SseEventDecoder::new(16);
        for _ in 0..100 {
            assert_eq!(dec.push(b": keepalive\n\n").unwrap(), Vec::<String>::new());
        }
        let err = dec.push(b"data: 0123456789abcdef0\n\n").unwrap_err();
        assert_eq!(err.code, "RESPONSE_TOO_LARGE");
    }
}

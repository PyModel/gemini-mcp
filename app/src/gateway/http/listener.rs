//! Connection-limited HTTP listener with bounded header-read and post-response idle timeouts.
//!
//! Prevents silent or slow-header sockets from holding all connection semaphore permits
//! (`CWE-400`) while allowing long unary upstream turns and active SSE streams to run
//! without hitting the header-read limit.

use std::fmt;
use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::{Instant, Sleep};

use crate::gateway::environment::EnvSnapshot;

/// Default maximum time a client may take to transmit a complete HTTP request header block.
pub const DEFAULT_HEADER_READ_TIMEOUT: Duration = Duration::from_secs(15);
/// Default maximum time a keep-alive connection may sit idle after a response write.
pub const DEFAULT_KEEPALIVE_IDLE_TIMEOUT: Duration = Duration::from_secs(60);

const MIN_HEADER_READ_TIMEOUT_MS: u64 = 100;
const MAX_HEADER_READ_TIMEOUT_MS: u64 = 300_000;

/// Resolves the HTTP header-read timeout from `GATEWAY_HEADER_READ_TIMEOUT_MS`
/// (clamped to `100..=300_000` ms, defaulting to 15 seconds).
#[must_use]
pub fn resolve_header_read_timeout(env: &EnvSnapshot) -> Duration {
    let ms = env
        .get("GATEWAY_HEADER_READ_TIMEOUT_MS")
        .and_then(|s| s.trim().parse::<u64>().ok())
        .map_or(
            u64::try_from(DEFAULT_HEADER_READ_TIMEOUT.as_millis()).unwrap_or(15_000),
            |v| v.clamp(MIN_HEADER_READ_TIMEOUT_MS, MAX_HEADER_READ_TIMEOUT_MS),
        );
    Duration::from_millis(ms)
}

#[derive(Default, Clone, Copy)]
struct HeaderEndScanner {
    prev: [u8; 3],
    seen: u8,
}

impl HeaderEndScanner {
    fn feed(&mut self, bytes: &[u8]) -> bool {
        let [mut a, mut b, mut c] = self.prev;
        let mut seen = self.seen;
        let mut done = false;
        for &byte in bytes {
            if (seen >= 1 && c == b'\n' && byte == b'\n')
                || (seen >= 3 && a == b'\r' && b == b'\n' && c == b'\r' && byte == b'\n')
            {
                done = true;
                break;
            }
            a = b;
            b = c;
            c = byte;
            seen = seen.saturating_add(1).min(3);
        }
        self.prev = [a, b, c];
        self.seen = seen;
        done
    }
}

enum ConnPhase {
    ReadingHeaders {
        deadline: Pin<Box<Sleep>>,
        scanner: HeaderEndScanner,
    },
    InRequest,
    PostWriteIdle {
        deadline: Pin<Box<Sleep>>,
    },
}

/// Accepted TCP connection bound to a concurrency permit and per-phase header/idle timeouts.
pub struct PermittedStream {
    stream: TcpStream,
    _permit: OwnedSemaphorePermit,
    header_read_timeout: Duration,
    keepalive_idle_timeout: Duration,
    phase: ConnPhase,
}

impl fmt::Debug for PermittedStream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PermittedStream")
            .field("header_read_timeout", &self.header_read_timeout)
            .field("keepalive_idle_timeout", &self.keepalive_idle_timeout)
            .finish_non_exhaustive()
    }
}

impl PermittedStream {
    fn new(
        stream: TcpStream,
        permit: OwnedSemaphorePermit,
        header_read_timeout: Duration,
        keepalive_idle_timeout: Duration,
    ) -> Self {
        Self {
            stream,
            _permit: permit,
            header_read_timeout,
            keepalive_idle_timeout,
            phase: ConnPhase::ReadingHeaders {
                deadline: Box::pin(tokio::time::sleep(header_read_timeout)),
                scanner: HeaderEndScanner::default(),
            },
        }
    }

    /// Sets `TCP_NODELAY` on the underlying TCP socket.
    pub fn set_nodelay(&self, nodelay: bool) -> io::Result<()> {
        self.stream.set_nodelay(nodelay)
    }
}

impl AsyncRead for PermittedStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.as_mut().get_mut();
        if let ConnPhase::ReadingHeaders { deadline, .. } = &this.phase
            && deadline.is_elapsed()
        {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "http header read timeout",
            )));
        }

        let before = buf.filled().len();
        match Pin::new(&mut this.stream).poll_read(cx, buf) {
            Poll::Ready(Ok(())) => {
                let after = buf.filled().len();
                if after > before
                    && let Some(new_bytes) = buf.filled().get(before..after)
                {
                    match &mut this.phase {
                        ConnPhase::ReadingHeaders { scanner, .. } => {
                            if scanner.feed(new_bytes) {
                                this.phase = ConnPhase::InRequest;
                            }
                        }
                        ConnPhase::InRequest => {}
                        ConnPhase::PostWriteIdle { .. } => {
                            let mut scanner = HeaderEndScanner::default();
                            if scanner.feed(new_bytes) {
                                this.phase = ConnPhase::InRequest;
                            } else {
                                this.phase = ConnPhase::ReadingHeaders {
                                    deadline: Box::pin(tokio::time::sleep(
                                        this.header_read_timeout,
                                    )),
                                    scanner,
                                };
                            }
                        }
                    }
                }
                Poll::Ready(Ok(()))
            }
            Poll::Ready(Err(err)) => Poll::Ready(Err(err)),
            Poll::Pending => {
                match &mut this.phase {
                    ConnPhase::ReadingHeaders { deadline, .. } => {
                        if deadline.as_mut().poll(cx).is_ready() {
                            return Poll::Ready(Err(io::Error::new(
                                io::ErrorKind::TimedOut,
                                "http header read timeout",
                            )));
                        }
                    }
                    ConnPhase::PostWriteIdle { deadline } => {
                        if deadline.as_mut().poll(cx).is_ready() {
                            return Poll::Ready(Err(io::Error::new(
                                io::ErrorKind::TimedOut,
                                "http keep-alive idle timeout",
                            )));
                        }
                    }
                    ConnPhase::InRequest => {}
                }
                Poll::Pending
            }
        }
    }
}

impl AsyncWrite for PermittedStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.as_mut().get_mut();
        let res = Pin::new(&mut this.stream).poll_write(cx, buf);
        if let Poll::Ready(Ok(n)) = res
            && n > 0
        {
            let next_deadline = Instant::now() + this.keepalive_idle_timeout;
            match &mut this.phase {
                ConnPhase::PostWriteIdle { deadline } => {
                    deadline.as_mut().reset(next_deadline);
                }
                ConnPhase::InRequest | ConnPhase::ReadingHeaders { .. } => {
                    this.phase = ConnPhase::PostWriteIdle {
                        deadline: Box::pin(tokio::time::sleep_until(next_deadline)),
                    };
                }
            }
        }
        res
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}

/// Axum listener capping concurrent accepted sockets and enforcing per-connection header/idle timeouts.
#[derive(Debug)]
pub struct LimitedListener {
    inner: TcpListener,
    permits: Arc<Semaphore>,
    header_read_timeout: Duration,
    keepalive_idle_timeout: Duration,
}

impl LimitedListener {
    /// Creates a bounded listener with default header-read (15s) and keep-alive idle (60s) timeouts.
    #[must_use]
    pub fn new(inner: TcpListener, max_connections: usize) -> Self {
        Self::with_timeouts(
            inner,
            max_connections,
            DEFAULT_HEADER_READ_TIMEOUT,
            DEFAULT_KEEPALIVE_IDLE_TIMEOUT,
        )
    }

    /// Creates a bounded listener with explicit header-read and post-response idle timeouts.
    #[must_use]
    pub fn with_timeouts(
        inner: TcpListener,
        max_connections: usize,
        header_read_timeout: Duration,
        keepalive_idle_timeout: Duration,
    ) -> Self {
        Self {
            inner,
            permits: Arc::new(Semaphore::new(max_connections.max(1))),
            header_read_timeout,
            keepalive_idle_timeout,
        }
    }
}

impl axum::serve::Listener for LimitedListener {
    type Io = PermittedStream;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        loop {
            let Ok(permit) = Arc::clone(&self.permits).acquire_owned().await else {
                tokio::time::sleep(Duration::from_millis(50)).await;
                continue;
            };
            if let Ok((stream, addr)) = self.inner.accept().await {
                let _ = stream.set_nodelay(true);
                return (
                    PermittedStream::new(
                        stream,
                        permit,
                        self.header_read_timeout,
                        self.keepalive_idle_timeout,
                    ),
                    addr,
                );
            }
            drop(permit);
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }

    fn local_addr(&self) -> io::Result<Self::Addr> {
        self.inner.local_addr()
    }
}

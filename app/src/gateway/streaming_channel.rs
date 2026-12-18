//! Backpressure-bounded SSE channel (`SseSender`, `ChannelByteStream`) with abnormal-abort
//! detection and `AbortTelemetryGuard` (`A-022`, `Wave 2`).

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures_core::Stream;
use tokio::sync::mpsc;

use crate::gateway::api_auth::UsageCredit;
use crate::gateway::error::GatewayFault;
use crate::gateway::state::{StateStore, TokenTally};
use crate::gateway::telemetry::{RequestSample, TelemetryStore, now_iso};
use crate::openai::response::TurnResult;

/// Records `CLIENT_DISCONNECTED` (499) or `SSE_SEND_TIMEOUT` (504) telemetry if a downstream
/// consumer drops or stalls mid-request (`A-022`).
pub(crate) struct AbortTelemetryGuard {
    pub telemetry_mu: Arc<Mutex<TelemetryStore>>,
    pub total_errors: Arc<AtomicU64>,
    pub request_id: String,
    pub path: String,
    pub model: String,
    pub account_id: String,
    pub started: Instant,
    pub sse_timed_out: Arc<AtomicBool>,
    pub stream_aborted: Option<Arc<AtomicBool>>,
    pub stream: Option<bool>,
    pub ttfb_ms: Option<u64>,
    pub key_id: Option<Box<str>>,
    pub recorded: bool,
}

impl Drop for AbortTelemetryGuard {
    fn drop(&mut self) {
        if self.recorded {
            return;
        }
        if let Some(ref flag) = self.stream_aborted {
            flag.store(true, Ordering::Release);
        }
        self.total_errors.fetch_add(1, Ordering::Relaxed);
        let elapsed_ms = u64::try_from(self.started.elapsed().as_millis()).unwrap_or(u64::MAX);
        let (status, error_code) = if self.sse_timed_out.load(Ordering::Acquire) {
            (504, "SSE_SEND_TIMEOUT")
        } else {
            (499, "CLIENT_DISCONNECTED")
        };
        if let Ok(mut telemetry) = self.telemetry_mu.lock() {
            telemetry.record_request(RequestSample {
                id: self.request_id.clone(),
                at: now_iso(),
                path: self.path.clone(),
                model: self.model.clone(),
                account_id: (!self.account_id.is_empty()).then(|| self.account_id.clone()),
                status,
                duration_ms: elapsed_ms,
                error_code: Some(error_code.into()),
                stream: self.stream,
                ttfb_ms: self.ttfb_ms,
                key_id: self.key_id.clone(),
                ..Default::default()
            });
        }
    }
}

/// Async byte stream wrapping an `mpsc::Receiver` that yields `Err(TimedOut)` instead of a
/// misleading clean HTTP 200 EOF when its paired [`SseSender`] or `AbortTelemetryGuard` aborted.
#[derive(Debug)]
pub struct ChannelByteStream {
    rx: mpsc::Receiver<Result<Bytes, std::io::Error>>,
    aborted: Arc<AtomicBool>,
}

impl ChannelByteStream {
    #[must_use]
    pub fn new(rx: mpsc::Receiver<Result<Bytes, std::io::Error>>) -> Self {
        Self {
            rx,
            aborted: Arc::new(AtomicBool::new(false)),
        }
    }

    #[must_use]
    pub fn with_abort(
        rx: mpsc::Receiver<Result<Bytes, std::io::Error>>,
        aborted: Arc<AtomicBool>,
    ) -> Self {
        Self { rx, aborted }
    }
}

impl Stream for ChannelByteStream {
    type Item = Result<Bytes, std::io::Error>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match self.rx.poll_recv(cx) {
            Poll::Ready(None) if self.aborted.swap(false, Ordering::AcqRel) => {
                Poll::Ready(Some(Err(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "sse stream aborted",
                ))))
            }
            other => other,
        }
    }
}

/// Bounded SSE frame sender with per-write timeout, keepalive helpers, and disconnect/abort flags.
#[derive(Debug)]
pub struct SseSender {
    tx: mpsc::Sender<Result<Bytes, std::io::Error>>,
    timeout: Duration,
    started: Instant,
    last_write_ms: AtomicU64,
    timed_out: Arc<AtomicBool>,
    aborted: Arc<AtomicBool>,
}

impl SseSender {
    #[must_use]
    pub fn channel(cap: usize, timeout: Duration) -> (Self, ChannelByteStream) {
        let (tx, rx) = mpsc::channel(cap);
        let aborted = Arc::new(AtomicBool::new(false));
        let sender = Self {
            tx,
            timeout,
            started: Instant::now(),
            last_write_ms: AtomicU64::new(0),
            timed_out: Arc::new(AtomicBool::new(false)),
            aborted: Arc::clone(&aborted),
        };
        (sender, ChannelByteStream::with_abort(rx, aborted))
    }

    #[must_use]
    pub fn timed_out_flag(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.timed_out)
    }

    #[must_use]
    pub fn aborted_flag(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.aborted)
    }

    pub async fn send(&self, data: Bytes) -> bool {
        match tokio::time::timeout(self.timeout, self.tx.send(Ok(data))).await {
            Ok(Ok(())) => {
                let now_ms = u64::try_from(self.started.elapsed().as_millis()).unwrap_or(u64::MAX);
                self.last_write_ms.store(now_ms, Ordering::Relaxed);
                true
            }
            Ok(Err(_)) => false,
            Err(_) => {
                self.timed_out.store(true, Ordering::Release);
                self.aborted.store(true, Ordering::Release);
                false
            }
        }
    }

    pub fn is_closed(&self) -> bool {
        self.tx.is_closed()
    }

    pub async fn closed(&self) {
        self.tx.closed().await;
    }

    /// Drives `fut` to completion while aborting immediately on client disconnect and emitting
    /// periodic keepalives across multi-second retry/failover/upload awaits.
    pub fn drive_with_keepalive<'a, F, T>(
        &'a self,
        fut: F,
        keepalive_interval: Duration,
        keepalive_frame: &'static [u8],
    ) -> impl Future<Output = Option<T>> + 'a
    where
        F: Future<Output = T> + 'a,
    {
        let mut fut = Box::pin(fut);
        async move {
            loop {
                tokio::select! {
                    biased;
                    () = self.tx.closed() => return None,
                    res = &mut fut => return Some(res),
                    () = tokio::time::sleep(keepalive_interval) => {
                        if !self.maybe_keepalive(keepalive_interval, keepalive_frame).await {
                            return None;
                        }
                    }
                }
            }
        }
    }

    /// Sleeps for the full `wait` duration while aborting immediately on client disconnect and
    /// emitting periodic keepalives so multi-second quota backoffs stay below client idle limits.
    pub async fn sleep_or_disconnect(
        &self,
        wait: Duration,
        keepalive_interval: Duration,
        keepalive_frame: &'static [u8],
    ) -> bool {
        let end = Instant::now() + wait;
        loop {
            let rem = end.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                return !self.tx.is_closed();
            }
            let step = rem.min(keepalive_interval);
            tokio::select! {
                biased;
                () = self.tx.closed() => return false,
                () = tokio::time::sleep(step) => {
                    if Instant::now() < end
                        && !self.maybe_keepalive(keepalive_interval, keepalive_frame).await
                    {
                        return false;
                    }
                }
            }
        }
    }

    /// Emits `keepalive` when at least `interval` elapsed since the last SSE frame write,
    /// keeping downstream clients alive while output is held back for tool tags or retries.
    pub async fn maybe_keepalive(&self, interval: Duration, keepalive: &'static [u8]) -> bool {
        if self.tx.is_closed() {
            return false;
        }
        let now_ms = u64::try_from(self.started.elapsed().as_millis()).unwrap_or(u64::MAX);
        let last_ms = self.last_write_ms.load(Ordering::Relaxed);
        let threshold_ms = u64::try_from(interval.as_millis()).unwrap_or(u64::MAX);
        if now_ms.saturating_sub(last_ms) >= threshold_ms {
            return self.send(Bytes::from_static(keepalive)).await;
        }
        true
    }
}

/// Optional per-turn stream telemetry metadata attached to [`RequestSample`].
#[derive(Debug, Default)]
pub(crate) struct StreamTelemetryMeta {
    pub ttfb_ms: Option<u64>,
    pub input_tokens: Option<u64>,
    pub output_tokens: Option<u64>,
    pub estimated_cost_usd: Option<f64>,
    pub key_id: Option<Box<str>>,
}

/// Records terminal streaming request telemetry and credits key token usage without propagating lock errors.
#[expect(
    clippy::too_many_arguments,
    reason = "shared streaming telemetry and usage recorder"
)]
pub(crate) fn record_stream_telemetry(
    store_mu: &Mutex<StateStore>,
    telemetry_mu: &Mutex<TelemetryStore>,
    credit: &UsageCredit,
    request_id: String,
    path: String,
    model: &str,
    account_id: String,
    elapsed_ms: u64,
    result: &Result<TurnResult, GatewayFault>,
    tokens: Option<TokenTally>,
    total_retries: u64,
    ttfb_ms: Option<u64>,
) {
    let (input_tokens, output_tokens, estimated_cost_usd) = if let Some(t) = tokens {
        let cost = store_mu
            .lock()
            .ok()
            .and_then(|s| s.runtime_token_prices.estimate_one(model, t));
        (Some(t.input), Some(t.output), cost)
    } else {
        (None, None, None)
    };
    let meta = StreamTelemetryMeta {
        ttfb_ms,
        input_tokens,
        output_tokens,
        estimated_cost_usd,
        key_id: credit.key_id().map(Box::from),
    };
    let out_bytes = result.as_ref().map_or(0, TurnResult::output_bytes);
    match telemetry_mu.lock() {
        Ok(mut telemetry) => telemetry.record_request_with_metrics(
            RequestSample {
                id: request_id,
                at: now_iso(),
                path,
                model: model.into(),
                account_id: Some(account_id),
                status: result
                    .as_ref()
                    .map_or_else(GatewayFault::http_status, |_| 200),
                duration_ms: elapsed_ms,
                error_code: result.as_ref().err().map(|err| err.code.clone()),
                stream: Some(true),
                ttfb_ms: meta.ttfb_ms,
                input_tokens: meta.input_tokens,
                output_tokens: meta.output_tokens,
                estimated_cost_usd: meta.estimated_cost_usd,
                key_id: meta.key_id,
            },
            out_bytes,
            total_retries,
        ),
        Err(_) => eprintln!("stream.telemetry_unavailable"),
    }
    if let Some(t) = tokens {
        credit.record(store_mu, model, t);
    }
}

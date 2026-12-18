//! Pure SSE chunk formatting, backpressure sender, and prefix-hold helpers shared by
//! `streaming.rs` (`Chat Completions` and `Responses` streaming).

use std::borrow::Cow;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::http::StatusCode;
use axum::response::Response;
use bytes::Bytes;
use futures_core::Stream;
use serde::Serialize;
use serde_json::{Map, Value, json};
use tokio::sync::mpsc;

use crate::gateway::environment::EnvSnapshot;
use crate::gateway::error::GatewayFault;
use crate::gateway::output_verify::MAX_THOUGHT_BYTES;
use crate::gateway::provider::ExecutionOutcome;
use crate::gateway::telemetry::{RequestSample, TelemetryStore, now_iso};
use crate::openai::response::{
    UsageInclusion, build_chat_sse_body, build_responses_sse_body, format_responses_event,
};
#[cfg(test)]
use crate::openai::text_filter::safe_streaming_trigger_end;

const DEFAULT_SSE_SEND_TIMEOUT_MS: u64 = 15_000;
const DEFAULT_SSE_KEEPALIVE_MS: u64 = 4_000;

pub(crate) fn resolve_sse_send_timeout(env: &EnvSnapshot) -> Duration {
    let ms = env
        .get("GATEWAY_SSE_SEND_TIMEOUT_MS")
        .and_then(|s| s.trim().parse::<u64>().ok())
        .map_or(DEFAULT_SSE_SEND_TIMEOUT_MS, |v| v.clamp(50, 60_000));
    Duration::from_millis(ms)
}

pub(crate) fn resolve_sse_keepalive_interval(env: &EnvSnapshot) -> Duration {
    let ms = env
        .get("GATEWAY_SSE_KEEPALIVE_MS")
        .and_then(|s| s.trim().parse::<u64>().ok())
        .map_or(DEFAULT_SSE_KEEPALIVE_MS, |v| v.clamp(50, 30_000));
    Duration::from_millis(ms)
}

/// Owned active-request counter guard that stays alive for the duration of a request/stream
/// and wakes queued waiters on drop (`A-013`).
pub(crate) struct OwnedActiveGuard {
    active: Arc<AtomicU64>,
    slot_freed: Arc<tokio::sync::Notify>,
}

impl OwnedActiveGuard {
    pub fn new(active: Arc<AtomicU64>, slot_freed: Arc<tokio::sync::Notify>) -> Self {
        Self { active, slot_freed }
    }
}

impl Drop for OwnedActiveGuard {
    fn drop(&mut self) {
        self.active.fetch_sub(1, Ordering::AcqRel);
        self.slot_freed.notify_one();
    }
}

/// Records `CLIENT_DISCONNECTED` (499) or `SSE_SEND_TIMEOUT` (504) telemetry if a downstream SSE
/// consumer drops or stalls mid-stream (`A-022`).
pub(crate) struct AbortTelemetryGuard {
    pub telemetry_mu: Arc<Mutex<TelemetryStore>>,
    pub total_errors: Arc<AtomicU64>,
    pub request_id: String,
    pub path: String,
    pub model: String,
    pub account_id: String,
    pub started: Instant,
    pub sse_timed_out: Arc<AtomicBool>,
    pub recorded: bool,
}

impl Drop for AbortTelemetryGuard {
    fn drop(&mut self) {
        if self.recorded {
            return;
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
                account_id: Some(self.account_id.clone()),
                status,
                duration_ms: elapsed_ms,
                error_code: Some(error_code.into()),
            });
        }
    }
}

pub(crate) struct ChannelByteStream(pub mpsc::Receiver<Result<Bytes, std::io::Error>>);

impl Stream for ChannelByteStream {
    type Item = Result<Bytes, std::io::Error>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.0.poll_recv(cx)
    }
}

pub(crate) struct SseSender {
    tx: mpsc::Sender<Result<Bytes, std::io::Error>>,
    timeout: Duration,
    started: Instant,
    last_write_ms: AtomicU64,
    timed_out: Arc<AtomicBool>,
}

impl SseSender {
    pub fn new(tx: mpsc::Sender<Result<Bytes, std::io::Error>>, timeout: Duration) -> Self {
        Self {
            tx,
            timeout,
            started: Instant::now(),
            last_write_ms: AtomicU64::new(0),
            timed_out: Arc::new(AtomicBool::new(false)),
        }
    }

    pub fn timed_out_flag(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.timed_out)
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

/// Polls one upstream HTTP/2 chunk bounded by `idle_wait`, aborting immediately on client
/// disconnect and emitting periodic keepalives while waiting on quiet held output without
/// shortening the caller's `idle_wait` completion window.
pub(crate) async fn next_chunk_or_disconnect(
    stream: &mut crate::wire::transport::H2Stream,
    idle_wait: Option<Duration>,
    sse: &SseSender,
    keepalive_interval: Duration,
    keepalive_frame: &'static [u8],
) -> Option<Result<crate::wire::transport::H2ChunkPoll, GatewayFault>> {
    let idle_deadline = idle_wait.map(|w| Instant::now() + w);
    loop {
        let (step_wait, hit_full_idle) = match idle_deadline {
            Some(dl) => {
                let rem = dl.saturating_duration_since(Instant::now());
                if rem.is_zero() {
                    return Some(Ok(crate::wire::transport::H2ChunkPoll::IdleTimeout));
                }
                if rem <= keepalive_interval {
                    (Some(rem), true)
                } else {
                    (Some(keepalive_interval), false)
                }
            }
            None => (Some(keepalive_interval), false),
        };
        let chunk_res = tokio::select! {
            biased;
            () = sse.tx.closed() => return None,
            res = stream.next_chunk(step_wait) => res,
        };
        match chunk_res {
            Ok(crate::wire::transport::H2ChunkPoll::IdleTimeout) if !hit_full_idle => {
                if !sse
                    .maybe_keepalive(keepalive_interval, keepalive_frame)
                    .await
                {
                    return None;
                }
            }
            other => return Some(other),
        }
    }
}

pub(crate) fn format_stream_error_event(
    is_chat: bool,
    resp_id: &str,
    created: u64,
    model: &str,
    parallel_tool_calls: bool,
    err: &GatewayFault,
    resp_seq: &mut u64,
) -> String {
    let err_obj = err
        .to_error_payload()
        .get_mut("error")
        .map(Value::take)
        .unwrap_or_default();
    if is_chat {
        let line = json!({ "error": err_obj, "incomplete": true });
        return format!("data: {line}\n\n");
    }
    let mut payload = Map::new();
    payload.insert(
        "response".into(),
        json!({
            "id": resp_id,
            "object": "response",
            "created_at": created,
            "status": "failed",
            "error": err_obj,
            "incomplete_details": Value::Null,
            "model": model,
            "output": [],
            "usage": Value::Null,
            "parallel_tool_calls": parallel_tool_calls,
        }),
    );
    format_responses_event("response.failed", resp_seq, payload)
}

/// Stateful thought/reasoning accumulator shared by streaming and non-streaming turns (`G-04`).
///
/// Supports cumulative prefix frames, growing multi-step blocks, independent non-prefix thought
/// blocks, and duplicate suppression while guaranteeing `concat(deltas) == full_text()`.
#[derive(Debug, Default, Clone)]
pub struct ThoughtAccumulator {
    accumulated: String,
    last_raw: String,
}

impl ThoughtAccumulator {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Resets per-attempt thought state before a fresh retry or account failover.
    pub fn reset(&mut self) {
        self.accumulated.clear();
        self.last_raw.clear();
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.accumulated.is_empty()
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.accumulated
    }

    fn append_capped(&mut self, delta: &str) -> Option<String> {
        let remaining = MAX_THOUGHT_BYTES.saturating_sub(self.accumulated.len());
        if remaining == 0 {
            return None;
        }
        let mut end = delta.len().min(remaining);
        while end > 0 && !delta.is_char_boundary(end) {
            end -= 1;
        }
        let clipped = delta.get(..end)?;
        if clipped.is_empty() {
            return None;
        }
        self.accumulated.push_str(clipped);
        Some(clipped.to_string())
    }

    /// Ingests one frame's decoded thoughts and returns the newly added delta (if any),
    /// silently capping accumulated thoughts at `MAX_THOUGHT_BYTES` (`1 MiB`).
    pub fn push(&mut self, thoughts: &[String]) -> Option<String> {
        if thoughts.is_empty() || self.accumulated.len() >= MAX_THOUGHT_BYTES {
            return None;
        }
        let joined: Cow<'_, str> = match thoughts {
            [only] => Cow::Borrowed(only.as_str()),
            many => Cow::Owned(many.join("\n")),
        };
        if joined.is_empty() {
            return None;
        }
        if self.accumulated.is_empty() {
            self.last_raw.clear();
            self.last_raw.push_str(&joined);
            return self.append_capped(&joined);
        }
        if joined.as_ref() == self.last_raw.as_str() || joined.as_ref() == self.accumulated.as_str()
        {
            return None;
        }
        if let Some(delta) = joined.strip_prefix(&self.accumulated) {
            if delta.is_empty() {
                return None;
            }
            let out = self.append_capped(delta);
            self.last_raw.clear();
            self.last_raw.push_str(&joined);
            return out;
        }
        if !self.last_raw.is_empty()
            && let Some(delta) = joined.strip_prefix(&self.last_raw)
        {
            if delta.is_empty() {
                return None;
            }
            let out = self.append_capped(delta);
            self.last_raw.clear();
            self.last_raw.push_str(&joined);
            return out;
        }
        if self.accumulated.starts_with(joined.as_ref())
            || self.last_raw.starts_with(joined.as_ref())
        {
            return None;
        }
        let needs_nl = !self.accumulated.ends_with('\n') && !joined.starts_with('\n');
        let mut delta = String::with_capacity(joined.len() + usize::from(needs_nl));
        if needs_nl {
            delta.push('\n');
        }
        delta.push_str(&joined);
        let out = self.append_capped(&delta);
        self.last_raw.clear();
        self.last_raw.push_str(&joined);
        out
    }
}

#[derive(Serialize)]
struct ChatChunkChoice<'a, D: Serialize> {
    index: u8,
    delta: D,
    finish_reason: Option<&'a str>,
}

#[derive(Serialize)]
struct ChatChunkEnvelope<'a, D: Serialize> {
    id: &'a str,
    object: &'static str,
    created: u64,
    model: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    reasoning_effort: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    native_search: Option<&'a Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    native_youtube: Option<&'a Value>,
    choices: [ChatChunkChoice<'a, D>; 1],
    #[serde(skip_serializing_if = "Option::is_none")]
    usage: Option<()>,
}

#[derive(Serialize)]
struct ContentDelta<'a> {
    content: &'a str,
}

#[derive(Serialize)]
struct ReasoningDelta<'a> {
    reasoning_content: &'a str,
}

#[derive(Serialize)]
struct RoleDelta {
    role: &'static str,
}

#[derive(Serialize)]
struct EmptyDelta {}

fn serialize_sse_data<T: Serialize>(value: &T, capacity_hint: usize) -> Bytes {
    let mut buf = Vec::with_capacity(capacity_hint);
    buf.extend_from_slice(b"data: ");
    if serde_json::to_writer(&mut buf, value).is_err() {
        return Bytes::new();
    }
    buf.extend_from_slice(b"\n\n");
    Bytes::from(buf)
}

#[expect(
    clippy::too_many_arguments,
    reason = "internal typed SSE chunk formatter"
)]
fn format_chat_chunk_typed<D: Serialize>(
    id: &str,
    created: u64,
    model: &str,
    reasoning_effort: Option<&str>,
    native_search: Option<&Value>,
    native_youtube: Option<&Value>,
    delta: D,
    finish_reason: Option<&str>,
    include_usage: bool,
    extra_hint: usize,
) -> Bytes {
    let env = ChatChunkEnvelope {
        id,
        object: "chat.completion.chunk",
        created,
        model,
        reasoning_effort,
        native_search: finish_reason.and(native_search),
        native_youtube: finish_reason.and(native_youtube),
        choices: [ChatChunkChoice {
            index: 0,
            delta,
            finish_reason,
        }],
        usage: include_usage.then_some(()),
    };
    serialize_sse_data(&env, 192 + extra_hint)
}

pub(crate) fn format_chat_role_chunk(
    id: &str,
    created: u64,
    model: &str,
    reasoning_effort: Option<&str>,
    include_usage: bool,
) -> Bytes {
    format_chat_chunk_typed(
        id,
        created,
        model,
        reasoning_effort,
        None,
        None,
        RoleDelta { role: "assistant" },
        None,
        include_usage,
        16,
    )
}

pub(crate) fn format_chat_content_chunk(
    id: &str,
    created: u64,
    model: &str,
    reasoning_effort: Option<&str>,
    content: &str,
    include_usage: bool,
) -> Bytes {
    format_chat_chunk_typed(
        id,
        created,
        model,
        reasoning_effort,
        None,
        None,
        ContentDelta { content },
        None,
        include_usage,
        content.len(),
    )
}

pub(crate) fn format_chat_reasoning_chunk(
    id: &str,
    created: u64,
    model: &str,
    reasoning_effort: Option<&str>,
    reasoning_content: &str,
    include_usage: bool,
) -> Bytes {
    format_chat_chunk_typed(
        id,
        created,
        model,
        reasoning_effort,
        None,
        None,
        ReasoningDelta { reasoning_content },
        None,
        include_usage,
        reasoning_content.len(),
    )
}

#[expect(clippy::too_many_arguments, reason = "internal SSE chunk formatter")]
pub(crate) fn format_chat_chunk(
    id: &str,
    created: u64,
    model: &str,
    reasoning_effort: Option<&str>,
    native_search: Option<&Value>,
    native_youtube: Option<&Value>,
    delta: Value,
    finish_reason: Option<&str>,
    include_usage: bool,
) -> String {
    let bytes = format_chat_chunk_typed(
        id,
        created,
        model,
        reasoning_effort,
        native_search,
        native_youtube,
        delta,
        finish_reason,
        include_usage,
        64,
    );
    String::from_utf8(bytes.to_vec()).unwrap_or_default()
}

/// Computes the remaining unsent suffix of `final_content` after `emitted` bytes were already
/// streamed, safely accounting for `extract_tool_calls`'s `visible.trim()` without ever slicing
/// inside a multibyte UTF-8 sequence (`A-017`).
pub(crate) fn compute_unsent_suffix<'a>(final_content: &'a str, emitted: &str) -> &'a str {
    if let Some(rest) = final_content.strip_prefix(emitted) {
        return rest;
    }
    let trimmed = emitted.trim_start();
    if let Some(rest) = final_content.strip_prefix(trimmed) {
        return rest;
    }
    ""
}

/// Builds a verified buffered SSE response for `native_search` / `native_youtube` turns so
/// fail-closed tool diagnostics, citation annotations, and cleanup finish before HTTP 200.
pub(crate) fn build_buffered_sse_response(
    route: &str,
    normalized: &crate::openai::contract::NormalizedChatRequest,
    usage_mode: UsageInclusion,
    out: &ExecutionOutcome,
) -> Result<Response, GatewayFault> {
    let body = if route == "responses" {
        build_responses_sse_body(&out.turn)
    } else {
        build_chat_sse_body(&out.turn, usage_mode)
    };
    let mut builder = Response::builder()
        .status(StatusCode::OK)
        .header("Content-Type", "text/event-stream; charset=utf-8")
        .header("Cache-Control", "no-cache")
        .header("Connection", "keep-alive")
        .header("X-Accel-Buffering", "no")
        .header("X-Content-Type-Options", "nosniff")
        .header("Referrer-Policy", "no-referrer")
        .header("X-Frame-Options", "DENY")
        .header("X-Request-Id", out.request_id.as_str())
        .header("X-Native-Mode", normalized.model.mode_category.to_string())
        .header("X-Thinking-Level", out.turn.thinking_level.to_string())
        .header("X-Gemini-Failover-Count", out.failovers.to_string())
        .header("X-Gemini-Provider-Attempts", out.attempts.to_string());
    for (k, v) in
        crate::openai::contract_compat::build_disclosure_headers(normalized, out.turn.incomplete)
    {
        builder = builder.header(k, v);
    }
    builder
        .body(Body::from(body))
        .map_err(|_| GatewayFault::new("INTERNAL_ERROR", 500))
}

/// Computes the single-account transient downgrade backoff delay (`4s`, `9s`) when deadline has
/// at least 5 seconds of headroom beyond the sleep (`A-013`, `A-023`).
pub(crate) fn downgrade_backoff_delay(
    backoff_round: usize,
    max_retries: u64,
    deadline: Instant,
) -> Option<Duration> {
    const SCHEDULE: [u64; 2] = [4, 9];
    if (backoff_round as u64) >= max_retries {
        return None;
    }
    let [.., max_wait] = SCHEDULE;
    let wait = Duration::from_secs(SCHEDULE.get(backoff_round).copied().unwrap_or(max_wait));
    let left = deadline.checked_duration_since(Instant::now())?;
    (left > wait.saturating_add(Duration::from_secs(5))).then_some(wait)
}

/// Returns the raw byte offset (`>= already_emitted`) safe to feed into [`StreamingTextFilter`]
/// while preserving any ```` ```tool_call ```` or `~~~tool_call` fence for structured extraction.
pub(crate) fn safe_tool_raw_prefix_end(
    text: &str,
    already_emitted: usize,
    hold_for_tools: bool,
) -> usize {
    if !hold_for_tools {
        return text.len();
    }
    let Some(tail) = text.get(already_emitted..) else {
        return already_emitted;
    };
    let mut offset = 0usize;
    let mut stop = text.len();
    for line in tail.split_inclusive('\n') {
        let trimmed = line.trim_start_matches([' ', '\t']);
        if trimmed.starts_with("```") || trimmed.starts_with("~~~") {
            let fence_char = if trimmed.starts_with('`') { '`' } else { '~' };
            let info = trimmed.trim_start_matches(fence_char).trim();
            if line.ends_with('\n') && !info.eq_ignore_ascii_case("tool_call") {
                offset += line.len();
                continue;
            }
            stop = already_emitted + offset;
            break;
        }
        // A-032: hold incomplete whitespace-only or partial-fence trailing lines so leading
        // indentation before an incoming ```tool_call fence is not prematurely emitted.
        if !line.ends_with('\n')
            && !line.is_empty()
            && (trimmed.is_empty() || trimmed.bytes().all(|b| b == b'`' || b == b'~'))
        {
            stop = already_emitted + offset;
            break;
        }
        offset += line.len();
    }
    stop
}

/// Returns the byte offset in `text` (`>= already_emitted`) safe to emit immediately while
/// preserving any ```` ```tool_call ```` or `~~~tool_call` fence for structured extraction,
/// unfinished trailing URLs, and partial `[span_N](...)` grounding markers.
#[cfg(test)]
pub(crate) fn safe_stream_prefix_end(
    text: &str,
    already_emitted: usize,
    hold_for_tools: bool,
    strip_grounding_spans: bool,
) -> usize {
    let tool_end = safe_tool_raw_prefix_end(text, already_emitted, hold_for_tools);
    let prefix = text.get(..tool_end).unwrap_or(text);
    safe_streaming_trigger_end(prefix, already_emitted, strip_grounding_spans).min(tool_end)
}

#[expect(clippy::too_many_arguments, reason = "internal SSE delta emitter")]
pub(crate) async fn emit_text_delta(
    sse: &SseSender,
    is_chat: bool,
    chat_id: &str,
    msg_item_id: &str,
    created: u64,
    model_id: &str,
    requested_effort: Option<&str>,
    include_usage: bool,
    resp_seq: &mut u64,
    resp_msg_opened: &mut bool,
    delta: &str,
) -> bool {
    if is_chat {
        let evt = format_chat_content_chunk(
            chat_id,
            created,
            model_id,
            requested_effort,
            delta,
            include_usage,
        );
        return sse.send(evt).await;
    }
    if !*resp_msg_opened {
        let mut added = Map::new();
        added.insert("output_index".into(), Value::from(0));
        added.insert(
            "item".into(),
            json!({
                "id": msg_item_id,
                "type": "message",
                "status": "in_progress",
                "role": "assistant",
                "content": [{
                    "type": "output_text",
                    "text": "",
                    "annotations": [],
                    "logprobs": []
                }]
            }),
        );
        let ev = format_responses_event("response.output_item.added", resp_seq, added);
        if !sse.send(Bytes::from(ev)).await {
            return false;
        }
        let mut part_added = Map::new();
        part_added.insert("item_id".into(), Value::String(msg_item_id.to_string()));
        part_added.insert("output_index".into(), Value::from(0));
        part_added.insert("content_index".into(), Value::from(0));
        part_added.insert(
            "part".into(),
            json!({ "type": "output_text", "text": "", "annotations": [], "logprobs": [] }),
        );
        let part_ev = format_responses_event("response.content_part.added", resp_seq, part_added);
        if !sse.send(Bytes::from(part_ev)).await {
            return false;
        }
        *resp_msg_opened = true;
    }
    let mut d = Map::new();
    d.insert("item_id".into(), Value::String(msg_item_id.to_string()));
    d.insert("output_index".into(), Value::from(0));
    d.insert("content_index".into(), Value::from(0));
    d.insert("delta".into(), Value::String(delta.to_string()));
    let ev = format_responses_event("response.output_text.delta", resp_seq, d);
    sse.send(Bytes::from(ev)).await
}

#[expect(
    clippy::too_many_arguments,
    reason = "internal Chat SSE terminal flush"
)]
pub(crate) async fn emit_chat_terminal_sse(
    sse: &SseSender,
    chat_id: &str,
    created: u64,
    model_id: &str,
    requested_effort: Option<&str>,
    native_search: Option<&Value>,
    native_youtube: Option<&Value>,
    include_usage: bool,
    can_stream_deltas: bool,
    emitted_text: &str,
    turn: &crate::openai::response::TurnResult,
) {
    let tail = if can_stream_deltas {
        compute_unsent_suffix(&turn.content, emitted_text)
    } else {
        turn.content.as_str()
    };
    if !tail.is_empty() {
        let evt = format_chat_content_chunk(
            chat_id,
            created,
            model_id,
            requested_effort,
            tail,
            include_usage,
        );
        if !sse.send(evt).await {
            return;
        }
    }
    for (idx, call) in turn.calls.iter().enumerate() {
        let mut indexed = call.as_object().cloned().unwrap_or_default();
        indexed.insert("index".into(), Value::from(idx));
        let evt = format_chat_chunk(
            chat_id,
            created,
            model_id,
            requested_effort,
            None,
            None,
            json!({ "tool_calls": [Value::Object(indexed)] }),
            None,
            include_usage,
        );
        if !sse.send(Bytes::from(evt)).await {
            return;
        }
    }
    // A-022: incomplete Chat Completions streams emit the incomplete error marker without `[DONE]`.
    if turn.incomplete {
        let err_line = json!({ "error": turn.output_error, "incomplete": true });
        sse.send(Bytes::from(format!("data: {err_line}\n\n"))).await;
        return;
    }
    let finish = if turn.calls.is_empty() {
        "stop"
    } else {
        "tool_calls"
    };
    let end_evt = format_chat_chunk_typed(
        chat_id,
        created,
        model_id,
        requested_effort,
        native_search,
        native_youtube,
        EmptyDelta {},
        Some(finish),
        include_usage,
        16,
    );
    if !sse.send(end_evt).await {
        return;
    }
    if include_usage {
        let usage_chunk = json!({
            "id": chat_id,
            "object": "chat.completion.chunk",
            "created": created,
            "model": model_id,
            "choices": [],
            "usage": turn.usage.clone().unwrap_or(Value::Null),
        });
        if !sse
            .send(Bytes::from(format!("data: {usage_chunk}\n\n")))
            .await
        {
            return;
        }
    }
    sse.send(Bytes::from_static(b"data: [DONE]\n\n")).await;
}

#[cfg(test)]
mod tests {
    use super::{compute_unsent_suffix, safe_stream_prefix_end};

    #[test]
    fn streams_prose_and_code_blocks_while_holding_tool_call_fences() {
        let prose = "Hello world! Checking files.";
        assert_eq!(safe_stream_prefix_end(prose, 0, true, true), prose.len());

        let partial = "Hello\n``";
        assert_eq!(
            safe_stream_prefix_end(partial, 0, true, true),
            "Hello\n".len()
        );

        let tool_fence = "Checking.\n```tool_call\n{\"name\":\"read\"}\n```";
        assert_eq!(
            safe_stream_prefix_end(tool_fence, 0, true, true),
            "Checking.\n".len()
        );

        let rust_fence = "Example:\n```rust\nfn main() {}\n```\n";
        assert_eq!(
            safe_stream_prefix_end(rust_fence, 0, true, true),
            rust_fence.len()
        );

        let trailing_url = "Check https://example.com/path";
        assert_eq!(
            safe_stream_prefix_end(trailing_url, 0, false, true),
            "Check ".len()
        );
    }

    #[test]
    fn handles_trimmed_multibyte_utf8_suffix_without_panicking() {
        // A-017 regression: leading whitespace trimmed by extract_tool_calls before multibyte UTF-8
        assert_eq!(compute_unsent_suffix("a\néé", " a\n"), "éé");
        assert_eq!(compute_unsent_suffix("é!", "a"), "");
        assert_eq!(compute_unsent_suffix("Hello world", "Hello"), " world");
    }
}

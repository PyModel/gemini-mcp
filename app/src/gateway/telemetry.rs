//! Bounded in-memory gateway telemetry ring buffers (metadata only; zero prompts or secrets)
//! powering `/admin/api/overview` latency percentiles, throughput, failovers, audit trail,
//! and per-model / per-account counters.

use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::{Map, Value, json};
use tokio::sync::Notify;

use crate::gateway::error::GatewayFault;
use crate::gateway::streaming::OwnedActiveGuard;

/// Process-wide concurrency admission counters and bounded FIFO queue waiter (`A-007`, `A-013`).
#[derive(Debug, Default)]
pub(crate) struct GatewayMetrics {
    pub active: Arc<AtomicU64>,
    pub pending_queue: AtomicU64,
    pub slot_freed: Arc<Notify>,
    pub shutting_down: Arc<AtomicBool>,
    pub shutdown_notify: Arc<Notify>,
    pub total_requests: AtomicU64,
    pub total_errors: Arc<AtomicU64>,
}

struct PendingQueueGuard<'a>(&'a AtomicU64);

impl Drop for PendingQueueGuard<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

impl GatewayMetrics {
    /// Signals graceful shutdown and wakes all queued waiters immediately.
    pub(crate) fn mark_shutting_down(&self) {
        self.shutting_down.store(true, Ordering::Release);
        self.shutdown_notify.notify_waiters();
    }

    /// Acquires one execution slot immediately or waits up to `queue_wait_ms` inside a
    /// bounded `queue_max_pending` queue (`A-013`). Immediately rejects with `503 SERVER_SHUTDOWN`
    /// if the gateway is draining.
    pub(crate) async fn acquire_slot(
        &self,
        max_concurrent: u64,
        queue_wait_ms: u64,
        queue_max_pending: u64,
    ) -> Result<OwnedActiveGuard, GatewayFault> {
        if self.shutting_down.load(Ordering::Acquire) {
            return Err(GatewayFault::new("SERVER_SHUTDOWN", 503));
        }
        let try_take = || {
            let mut cur = self.active.load(Ordering::Acquire);
            while cur < max_concurrent {
                match self.active.compare_exchange_weak(
                    cur,
                    cur + 1,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                ) {
                    Ok(_) => {
                        self.total_requests.fetch_add(1, Ordering::Relaxed);
                        return Some(OwnedActiveGuard::new(
                            Arc::clone(&self.active),
                            Arc::clone(&self.slot_freed),
                        ));
                    }
                    Err(obs) => cur = obs,
                }
            }
            None
        };
        if self.pending_queue.load(Ordering::Acquire) == 0
            && let Some(guard) = try_take()
        {
            return Ok(guard);
        }
        if queue_wait_ms == 0 {
            return Err(GatewayFault::new("MAX_CONCURRENT_REQUESTS", 429));
        }
        let mut q = self.pending_queue.load(Ordering::Acquire);
        loop {
            if q >= queue_max_pending {
                return Err(GatewayFault::new("MAX_CONCURRENT_REQUESTS", 429));
            }
            match self.pending_queue.compare_exchange_weak(
                q,
                q + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break,
                Err(obs) => q = obs,
            }
        }
        let _pending_guard = PendingQueueGuard(&self.pending_queue);
        let deadline = tokio::time::Instant::now() + Duration::from_millis(queue_wait_ms);
        loop {
            // Register waiter before try_take() so concurrent drops never coalesce into a lost wakeup (`A-004`).
            let notified = self.slot_freed.notified();
            let shutdown_woken = self.shutdown_notify.notified();
            tokio::pin!(notified);
            tokio::pin!(shutdown_woken);
            notified.as_mut().enable();
            shutdown_woken.as_mut().enable();
            if self.shutting_down.load(Ordering::Acquire) {
                return Err(GatewayFault::new("SERVER_SHUTDOWN", 503));
            }
            if let Some(guard) = try_take() {
                return Ok(guard);
            }
            tokio::select! {
                biased;
                () = shutdown_woken => {
                    return Err(GatewayFault::new("SERVER_SHUTDOWN", 503));
                }
                res = tokio::time::timeout_at(deadline, notified) => {
                    if res.is_err() {
                        return Err(GatewayFault::new("MAX_CONCURRENT_REQUESTS", 429));
                    }
                }
            }
        }
    }
}

const MAX_REQUEST_SAMPLES: usize = 200;
const MAX_FAILOVER_SAMPLES: usize = 100;
const MAX_AUDIT_SAMPLES: usize = 100;

/// Formats a Unix epoch timestamp in seconds as an RFC-3339 UTC string (`YYYY-MM-DDTHH:MM:SSZ`).
#[must_use]
pub fn format_unix_secs_iso(secs: u64) -> String {
    let days = secs / 86_400;
    let rem = secs % 86_400;
    let hour = rem / 3_600;
    let min = (rem % 3_600) / 60;
    let sec = rem % 60;
    // Howard Hinnant civil-from-days algorithm (UTC Gregorian calendar). Unsigned input
    // never precedes 1970, so the negative-era branch is unnecessary.
    let z = days + 719_468;
    let era = z / 146_097;
    let doe = z % 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if m <= 2 { y + 1 } else { y };
    format!("{year:04}-{m:02}-{d:02}T{hour:02}:{min:02}:{sec:02}Z")
}

/// Returns the current UTC time as an RFC-3339 string.
#[must_use]
pub fn now_iso() -> String {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    format_unix_secs_iso(secs)
}

#[derive(Debug, Clone)]
pub struct RequestSample {
    pub id: String,
    pub at: String,
    pub path: String,
    pub model: String,
    pub account_id: Option<String>,
    pub status: u16,
    pub duration_ms: u64,
    pub error_code: Option<String>,
}

#[derive(Debug, Clone)]
pub struct FailoverSample {
    pub at: String,
    pub session_id: String,
    pub from: String,
    pub to: String,
    pub reason: String,
}

#[derive(Debug, Clone)]
pub struct AuditSample {
    pub id: String,
    pub at: String,
    pub action: String,
    pub target: String,
}

#[derive(Debug, Default, Clone)]
struct ModelCounter {
    requests: u64,
    successes: u64,
    errors: u64,
    retries: u64,
    output_bytes: u64,
    in_flight: u64,
    total_latency_ms: u64,
    last_used_at: Option<String>,
    error_categories: BTreeMap<String, u64>,
}

impl ModelCounter {
    fn record(
        &mut self,
        ok: bool,
        duration_ms: u64,
        at: &str,
        error_code: Option<&str>,
        output_bytes: u64,
        retries: u64,
    ) {
        self.requests = self.requests.saturating_add(1);
        self.total_latency_ms = self.total_latency_ms.saturating_add(duration_ms);
        self.output_bytes = self.output_bytes.saturating_add(output_bytes);
        self.retries = self.retries.saturating_add(retries);
        self.last_used_at = Some(at.to_string());
        if ok {
            self.successes = self.successes.saturating_add(1);
        } else {
            self.errors = self.errors.saturating_add(1);
            let cat = classify_error_category(error_code.unwrap_or(""));
            *self.error_categories.entry(cat.to_string()).or_insert(0) += 1;
        }
    }

    fn to_json(&self) -> Value {
        let avg = self
            .total_latency_ms
            .checked_div(self.requests)
            .unwrap_or(0);
        let quota_errors = self.error_categories.get("quota").copied().unwrap_or(0);
        let soft_errors = self
            .error_categories
            .get("soft_error")
            .copied()
            .unwrap_or(0);
        json!({
            "requests": self.requests,
            "successes": self.successes,
            "errors": self.errors,
            "failures": self.errors,
            "quotaErrors": quota_errors,
            "softErrors": soft_errors,
            "retries": self.retries,
            "outputBytes": self.output_bytes,
            "inFlight": self.in_flight,
            "lastUsedAt": self.last_used_at,
            "avgLatencyMs": avg,
            "errorCategories": self.error_categories,
            "errorCounts": self.error_categories,
        })
    }
}

/// RAII guard tracking live per-model (and optional per-account) in-flight telemetry counts.
pub(crate) struct ModelInFlightGuard {
    telemetry_mu: Arc<std::sync::Mutex<TelemetryStore>>,
    model: String,
    account_id: Option<String>,
}

impl ModelInFlightGuard {
    pub fn enter(
        telemetry_mu: Arc<std::sync::Mutex<TelemetryStore>>,
        model: impl Into<String>,
        account_id: Option<String>,
    ) -> Self {
        let model = model.into();
        if !model.is_empty()
            && let Ok(mut telem) = telemetry_mu.lock()
        {
            telem.adjust_in_flight(&model, account_id.as_deref(), 1);
        }
        Self {
            telemetry_mu,
            model,
            account_id,
        }
    }

    pub fn set_account(&mut self, next_account_id: String) {
        if self.account_id.as_deref() == Some(next_account_id.as_str()) {
            return;
        }
        if !self.model.is_empty()
            && let Ok(mut telem) = self.telemetry_mu.lock()
        {
            if let Some(prev) = self.account_id.as_deref() {
                telem.adjust_account_in_flight(&self.model, prev, -1);
            }
            telem.adjust_account_in_flight(&self.model, &next_account_id, 1);
        }
        self.account_id = Some(next_account_id);
    }
}

impl Drop for ModelInFlightGuard {
    fn drop(&mut self) {
        if !self.model.is_empty()
            && let Ok(mut telem) = self.telemetry_mu.lock()
        {
            telem.adjust_in_flight(&self.model, self.account_id.as_deref(), -1);
        }
    }
}

fn classify_error_category(code: &str) -> &'static str {
    let up = code.to_ascii_uppercase();
    if up.contains("QUOTA") || up.contains("RATE") {
        "quota"
    } else if up.contains("AUTH") || up.contains("TOKEN") || up.contains("PERMISSION") {
        "auth"
    } else if up.contains("PRECONDITION") || up.contains("TERMS") {
        "precondition"
    } else if up.contains("TIMEOUT") || up.contains("UNAVAILABLE") || up.contains("CONNECTION") {
        "transient"
    } else if up.contains("EMPTY") || up.contains("GENERIC") {
        "soft_error"
    } else if up.contains("INVALID")
        || up.contains("PROTOCOL")
        || up.contains("STREAM")
        || up.contains("TOOL")
        || up.contains("STRUCTURED_OUTPUT")
    {
        "protocol"
    } else {
        "other"
    }
}

#[derive(Debug, Default, Clone)]
struct AccountStats {
    requests: u64,
    failures: u64,
    last_used_at: Option<String>,
    by_model: BTreeMap<String, ModelCounter>,
}

#[derive(Debug, Clone)]
struct StoredRequestSample {
    sample: RequestSample,
    media_diagnostics: Option<Value>,
}

#[derive(Debug, Default)]
pub struct TelemetryStore {
    requests: VecDeque<StoredRequestSample>,
    failovers: VecDeque<FailoverSample>,
    audit: VecDeque<AuditSample>,
    by_model: BTreeMap<String, ModelCounter>,
    by_account: BTreeMap<String, AccountStats>,
    audit_seq: u64,
    /// Canned upstream replies treated as failures, by class. Counters, not samples, so an
    /// outage cannot evict other telemetry.
    generic_replies: BTreeMap<&'static str, u64>,
}

impl TelemetryStore {
    fn adjust_in_flight(&mut self, model: &str, account_id: Option<&str>, delta: i8) {
        let entry = self.by_model.entry(model.to_string()).or_default();
        if delta > 0 {
            entry.in_flight = entry.in_flight.saturating_add(1);
        } else {
            entry.in_flight = entry.in_flight.saturating_sub(1);
        }
        if let Some(acct) = account_id {
            self.adjust_account_in_flight(model, acct, delta);
        }
    }

    fn adjust_account_in_flight(&mut self, model: &str, account_id: &str, delta: i8) {
        if account_id.is_empty() {
            return;
        }
        let acct = self.by_account.entry(account_id.to_string()).or_default();
        let entry = acct.by_model.entry(model.to_string()).or_default();
        if delta > 0 {
            entry.in_flight = entry.in_flight.saturating_add(1);
        } else {
            entry.in_flight = entry.in_flight.saturating_sub(1);
        }
    }

    pub fn record_request(&mut self, sample: RequestSample) {
        self.record_request_full(sample, None, 0, 0);
    }

    pub fn record_request_with_metrics(
        &mut self,
        sample: RequestSample,
        output_bytes: u64,
        retries: u64,
    ) {
        self.record_request_full(sample, None, output_bytes, retries);
    }

    pub fn record_request_with_media_diagnostics(
        &mut self,
        sample: RequestSample,
        media_diagnostics: Option<Value>,
    ) {
        self.record_request_full(sample, media_diagnostics, 0, 0);
    }

    fn record_request_full(
        &mut self,
        sample: RequestSample,
        media_diagnostics: Option<Value>,
        output_bytes: u64,
        retries: u64,
    ) {
        let ok = (200..300).contains(&sample.status) && sample.error_code.is_none();
        if !sample.model.is_empty() {
            self.by_model
                .entry(sample.model.clone())
                .or_default()
                .record(
                    ok,
                    sample.duration_ms,
                    &sample.at,
                    sample.error_code.as_deref(),
                    output_bytes,
                    retries,
                );
        }
        if let Some(ref acct_id) = sample.account_id
            && !acct_id.is_empty()
        {
            let entry = self.by_account.entry(acct_id.clone()).or_default();
            entry.requests = entry.requests.saturating_add(1);
            entry.last_used_at = Some(sample.at.clone());
            if !ok {
                entry.failures = entry.failures.saturating_add(1);
            }
            if !sample.model.is_empty() {
                entry
                    .by_model
                    .entry(sample.model.clone())
                    .or_default()
                    .record(
                        ok,
                        sample.duration_ms,
                        &sample.at,
                        sample.error_code.as_deref(),
                        output_bytes,
                        retries,
                    );
            }
        }
        self.requests.push_front(StoredRequestSample {
            sample,
            media_diagnostics,
        });
        while self.requests.len() > MAX_REQUEST_SAMPLES {
            self.requests.pop_back();
        }
    }

    pub fn record_failover(&mut self, from: &str, to: &str, reason: &str, session_id: &str) {
        self.failovers.push_front(FailoverSample {
            at: now_iso(),
            session_id: session_id.to_string(),
            from: from.to_string(),
            to: to.to_string(),
            reason: reason.to_string(),
        });
        while self.failovers.len() > MAX_FAILOVER_SAMPLES {
            self.failovers.pop_back();
        }
    }

    /// Counts one canned upstream reply of `class` (`failure` or `refusal`).
    pub fn record_generic_reply(&mut self, class: &'static str) {
        let count = self.generic_replies.entry(class).or_insert(0);
        *count = count.saturating_add(1);
    }

    /// Canned upstream reply counts by class, such as `{"failure": 2}`.
    #[must_use]
    pub fn generic_replies_json(&self) -> Value {
        json!(self.generic_replies)
    }

    pub fn record_audit(&mut self, action: &str, target: &str) {
        self.audit_seq = self.audit_seq.saturating_add(1);
        self.audit.push_front(AuditSample {
            id: format!("audit_{}", self.audit_seq),
            at: now_iso(),
            action: action.to_string(),
            target: target.to_string(),
        });
        while self.audit.len() > MAX_AUDIT_SAMPLES {
            self.audit.pop_back();
        }
    }

    #[must_use]
    pub fn requests_json(&self) -> Vec<Value> {
        self.requests
            .iter()
            .map(|entry| {
                let r = &entry.sample;
                let mut obj = Map::new();
                obj.insert("id".into(), Value::String(r.id.clone()));
                obj.insert("at".into(), Value::String(r.at.clone()));
                obj.insert("path".into(), Value::String(r.path.clone()));
                obj.insert("model".into(), Value::String(r.model.clone()));
                obj.insert(
                    "accountId".into(),
                    r.account_id
                        .as_ref()
                        .map_or(Value::Null, |v| Value::String(v.clone())),
                );
                obj.insert("status".into(), Value::from(r.status));
                obj.insert("durationMs".into(), Value::from(r.duration_ms));
                obj.insert(
                    "errorCode".into(),
                    r.error_code
                        .as_ref()
                        .map_or(Value::Null, |v| Value::String(v.clone())),
                );
                if let Some(ref diag) = entry.media_diagnostics {
                    obj.insert("mediaDiagnostics".into(), diag.clone());
                }
                Value::Object(obj)
            })
            .collect()
    }

    #[must_use]
    pub fn failovers_json(&self) -> Vec<Value> {
        self.failovers
            .iter()
            .map(|f| {
                json!({
                    "at": f.at,
                    "sessionId": f.session_id,
                    "from": f.from,
                    "to": f.to,
                    "reason": f.reason,
                })
            })
            .collect()
    }

    #[must_use]
    pub fn audit_json(&self) -> Vec<Value> {
        self.audit
            .iter()
            .map(|a| {
                json!({
                    "id": a.id,
                    "at": a.at,
                    "action": a.action,
                    "target": a.target,
                })
            })
            .collect()
    }

    #[must_use]
    pub fn latency_percentiles(&self) -> (Option<u64>, Option<u64>) {
        if self.requests.is_empty() {
            return (None, None);
        }
        let mut durs: Vec<u64> = self.requests.iter().map(|r| r.sample.duration_ms).collect();
        durs.sort_unstable();
        let last = durs.len() - 1;
        (
            durs.get(last / 2).copied(),
            durs.get(last * 95 / 100).copied(),
        )
    }

    #[must_use]
    pub fn model_telemetry_json(&self) -> Value {
        let mut by_model = Map::new();
        for (model, counter) in &self.by_model {
            by_model.insert(model.clone(), counter.to_json());
        }
        json!({ "byModel": by_model })
    }

    pub fn enrich_account_snapshot(&self, account: &mut Value) {
        let Some(obj) = account.as_object_mut() else {
            return;
        };
        let id = obj
            .get("id")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        if let Some(stats) = self.by_account.get(&id) {
            obj.insert("requests".into(), Value::from(stats.requests));
            obj.insert("failures".into(), Value::from(stats.failures));
            obj.entry("inFlight").or_insert_with(|| Value::from(0));
            if let Some(ref ts) = stats.last_used_at {
                obj.insert("lastUsedAt".into(), Value::String(ts.clone()));
            }
            let mut matrix = Map::new();
            for (model, counter) in &stats.by_model {
                matrix.insert(model.clone(), counter.to_json());
            }
            obj.insert("modelTelemetry".into(), Value::Object(matrix));
        } else {
            obj.entry("requests").or_insert_with(|| Value::from(0));
            obj.entry("failures").or_insert_with(|| Value::from(0));
            obj.entry("inFlight").or_insert_with(|| Value::from(0));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats_unix_epoch_to_iso_and_computes_percentiles() {
        assert_eq!(format_unix_secs_iso(0), "1970-01-01T00:00:00Z");
        assert_eq!(format_unix_secs_iso(1_797_320_212), "2026-12-15T07:36:52Z");
        assert_eq!(format_unix_secs_iso(951_782_400), "2000-02-29T00:00:00Z");
        assert_eq!(format_unix_secs_iso(1_709_164_800), "2024-02-29T00:00:00Z");
        assert_eq!(format_unix_secs_iso(4_107_542_400), "2100-03-01T00:00:00Z");
        assert_eq!(
            format_unix_secs_iso(u64::MAX),
            "584554051223-11-09T07:00:15Z"
        );
        let mut store = TelemetryStore::default();
        for (i, ms) in [100u64, 200, 300, 1000].into_iter().enumerate() {
            store.record_request(RequestSample {
                id: format!("req_{i}"),
                at: now_iso(),
                path: "/v1/chat/completions".into(),
                model: "gemini-neon".into(),
                account_id: Some("acct_1".into()),
                status: 200,
                duration_ms: ms,
                error_code: None,
            });
        }
        assert_eq!(store.latency_percentiles(), (Some(200), Some(300)));
        assert_eq!(store.requests_json().len(), 4);
    }
}

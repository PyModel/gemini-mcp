//! Bounded per-request monotonic timing instrumentation (`MAX_TIMING_ATTEMPTS = 16`).

#![forbid(unsafe_code)]

use std::time::Instant;

use serde::Serialize;

pub const MAX_TIMING_ATTEMPTS: usize = 16;

#[expect(
    clippy::trivially_copy_pass_by_ref,
    reason = "serde skip_serializing_if predicate requires &T"
)]
fn is_zero_usize(v: &usize) -> bool {
    *v == 0
}

pub(crate) fn elapsed_ms(from: Instant, to: Instant) -> u64 {
    u64::try_from(to.saturating_duration_since(from).as_millis()).unwrap_or(u64::MAX)
}

/// Per-attempt monotonic timing breakdown.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AttemptTimingSnapshot {
    pub attempt: usize,
    pub started_at_ms: u64,
    pub duration_ms: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub image_download_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub image_upload_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub open_to_headers_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub first_verified_text_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub first_published_text_ms: Option<u64>,
    pub blob_retries: u32,
    pub outcome: Option<&'static str>,
}

/// Aggregated per-request timing snapshot attached to request telemetry.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RequestTimingsSnapshot {
    pub total_ms: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub image_download_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub image_upload_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub open_to_headers_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub first_verified_text_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub first_published_text_ms: Option<u64>,
    pub attempts: Vec<AttemptTimingSnapshot>,
    #[serde(skip_serializing_if = "is_zero_usize")]
    pub omitted_attempts: usize,
}

impl RequestTimingsSnapshot {
    /// Head latency of the winning attempt, or `None` when that attempt was omitted by the cap.
    #[must_use]
    pub fn winning_head_ms(&self) -> Option<u64> {
        if self.omitted_attempts > 0 {
            return None;
        }
        self.attempts.last().and_then(|a| a.open_to_headers_ms)
    }
}

#[derive(Debug, Clone)]
struct ActiveAttempt {
    attempt: usize,
    started_at: Instant,
    image_download_ms: Option<u64>,
    image_upload_ms: Option<u64>,
    open_to_headers_ms: Option<u64>,
    first_verified_text_ms: Option<u64>,
    first_published_text_ms: Option<u64>,
    blob_retries: u32,
}

/// Monotonic per-request timing collector capped at `MAX_TIMING_ATTEMPTS` stored attempts.
#[derive(Debug, Clone)]
pub struct RequestTimings {
    started_at: Instant,
    image_download_ms: Option<u64>,
    image_upload_ms: Option<u64>,
    open_to_headers_ms: Option<u64>,
    first_verified_text_ms: Option<u64>,
    first_published_text_ms: Option<u64>,
    attempts: Vec<AttemptTimingSnapshot>,
    omitted_attempts: usize,
    total_attempts: usize,
    current: Option<ActiveAttempt>,
    /// Request-relative timing of retained text delivered as partial output.
    partial_text_source_ms: Option<u64>,
}

impl RequestTimings {
    #[must_use]
    pub fn start(started_at: Instant) -> Self {
        Self {
            started_at,
            image_download_ms: None,
            image_upload_ms: None,
            open_to_headers_ms: None,
            first_verified_text_ms: None,
            first_published_text_ms: None,
            attempts: Vec::new(),
            omitted_attempts: 0,
            total_attempts: 0,
            current: None,
            partial_text_source_ms: None,
        }
    }

    pub fn begin_attempt(&mut self) {
        self.begin_attempt_at(Instant::now());
    }

    pub fn begin_attempt_at(&mut self, started_at: Instant) {
        if self.current.is_some() {
            self.finish_attempt(None);
        }
        self.total_attempts = self.total_attempts.saturating_add(1);
        self.current = Some(ActiveAttempt {
            attempt: self.total_attempts,
            started_at,
            image_download_ms: None,
            image_upload_ms: None,
            open_to_headers_ms: None,
            first_verified_text_ms: None,
            first_published_text_ms: None,
            blob_retries: 0,
        });
    }

    pub fn record_media_ms(&mut self, download_ms: Option<u64>, upload_ms: Option<u64>) {
        if let Some(d) = download_ms {
            self.image_download_ms = Some(self.image_download_ms.unwrap_or(0).saturating_add(d));
            if let Some(ref mut cur) = self.current {
                cur.image_download_ms = Some(cur.image_download_ms.unwrap_or(0).saturating_add(d));
            }
        }
        if let Some(u) = upload_ms {
            self.image_upload_ms = Some(self.image_upload_ms.unwrap_or(0).saturating_add(u));
            if let Some(ref mut cur) = self.current {
                cur.image_upload_ms = Some(cur.image_upload_ms.unwrap_or(0).saturating_add(u));
            }
        }
    }

    pub fn record_open_headers(&mut self) {
        self.record_open_headers_at(Instant::now());
    }

    pub fn record_open_headers_at(&mut self, at: Instant) {
        if self.open_to_headers_ms.is_none() {
            self.open_to_headers_ms = Some(elapsed_ms(self.started_at, at));
        }
        if let Some(ref mut cur) = self.current
            && cur.open_to_headers_ms.is_none()
        {
            cur.open_to_headers_ms = Some(elapsed_ms(cur.started_at, at));
        }
    }

    pub fn record_first_verified_text(&mut self) {
        self.record_first_verified_text_at(Instant::now());
    }

    pub fn record_first_verified_text_at(&mut self, now: Instant) {
        if let Some(ref mut cur) = self.current
            && cur.first_verified_text_ms.is_none()
        {
            cur.first_verified_text_ms = Some(elapsed_ms(cur.started_at, now));
        }
    }

    /// Request-relative first-verified-text time of the active attempt, when it produced text.
    #[must_use]
    pub(crate) fn current_first_verified_text_request_ms(&self) -> Option<u64> {
        let cur = self.current.as_ref()?;
        let text_ms = cur.first_verified_text_ms?;
        Some(elapsed_ms(self.started_at, cur.started_at).saturating_add(text_ms))
    }

    /// Records the request-relative timing of text retained from an earlier attempt that is
    /// delivered as partial output when this attempt finishes.
    pub(crate) fn set_partial_text_source_ms(&mut self, source_ms: Option<u64>) {
        self.partial_text_source_ms = source_ms;
    }

    /// Finishes an attempt that already published text (such as a continuation or tool-splice
    /// retry), preserving the first published-text attempt's timing if a later attempt falls back.
    pub(crate) fn finish_attempt_preserving_source(&mut self, outcome: &'static str) {
        if self.partial_text_source_ms.is_none() {
            self.partial_text_source_ms = self.current_first_verified_text_request_ms();
        }
        self.finish_attempt(Some(outcome));
    }

    pub fn record_first_published_text(&mut self) {
        let now = Instant::now();
        if self.first_published_text_ms.is_none() {
            self.first_published_text_ms = Some(elapsed_ms(self.started_at, now));
        }
        if let Some(ref mut cur) = self.current
            && cur.first_published_text_ms.is_none()
        {
            cur.first_published_text_ms = Some(elapsed_ms(cur.started_at, now));
        }
    }

    pub fn record_blob_retry(&mut self) {
        if let Some(ref mut cur) = self.current {
            cur.blob_retries = cur.blob_retries.saturating_add(1);
        }
    }

    pub fn finish_attempt_result(&mut self, ok: bool, partial_fallback: bool) {
        self.finish_attempt(Some(if !ok {
            "error"
        } else if partial_fallback {
            "partial"
        } else {
            "ok"
        }));
    }

    pub fn finish_attempt(&mut self, outcome: Option<&'static str>) {
        let Some(cur) = self.current.take() else {
            return;
        };
        let now = Instant::now();
        let started_at_ms = elapsed_ms(self.started_at, cur.started_at);
        let attempt_text_ms = cur
            .first_verified_text_ms
            .map(|ms| started_at_ms.saturating_add(ms));
        if matches!(outcome, Some("ok" | "partial")) {
            let retained = self.partial_text_source_ms.take();
            let winner = if outcome == Some("partial") {
                // Delivered partial output can come from an earlier, longer retained attempt.
                retained.or(attempt_text_ms)
            } else {
                attempt_text_ms.or(retained)
            };
            self.first_verified_text_ms = winner;
        }
        if self.attempts.len() < MAX_TIMING_ATTEMPTS {
            self.attempts.push(AttemptTimingSnapshot {
                attempt: cur.attempt,
                started_at_ms,
                duration_ms: elapsed_ms(cur.started_at, now),
                image_download_ms: cur.image_download_ms,
                image_upload_ms: cur.image_upload_ms,
                open_to_headers_ms: cur.open_to_headers_ms,
                first_verified_text_ms: cur.first_verified_text_ms,
                first_published_text_ms: cur.first_published_text_ms,
                blob_retries: cur.blob_retries,
                outcome,
            });
        } else {
            self.omitted_attempts = self.omitted_attempts.saturating_add(1);
        }
    }

    #[must_use]
    pub fn snapshot(mut self) -> RequestTimingsSnapshot {
        if self.current.is_some() {
            self.finish_attempt(None);
        }
        let now = Instant::now();
        RequestTimingsSnapshot {
            total_ms: elapsed_ms(self.started_at, now),
            image_download_ms: self.image_download_ms,
            image_upload_ms: self.image_upload_ms,
            open_to_headers_ms: self.open_to_headers_ms,
            first_verified_text_ms: self.first_verified_text_ms,
            first_published_text_ms: self.first_published_text_ms,
            attempts: self.attempts,
            omitted_attempts: self.omitted_attempts,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn winner_ttft_is_request_relative_and_partial_uses_retained_source() {
        let start = Instant::now();
        let mut timings = RequestTimings::start(start);
        timings.begin_attempt_at(start + Duration::from_millis(20));
        timings.record_first_verified_text_at(start + Duration::from_millis(70));
        let source = timings.current_first_verified_text_request_ms();
        assert_eq!(source, Some(70));
        timings.finish_attempt(Some("failover"));
        timings.begin_attempt_at(start + Duration::from_millis(200));
        timings.set_partial_text_source_ms(source);
        timings.finish_attempt(Some("partial"));
        let snap = timings.snapshot();
        assert_eq!(snap.first_verified_text_ms, Some(70));
        assert_eq!(snap.attempts[1].first_verified_text_ms, None);

        // A streaming partial fallback keeps the continuation source timing over continuation text.
        let mut timings = RequestTimings::start(start);
        timings.begin_attempt_at(start + Duration::from_millis(20));
        timings.record_first_verified_text_at(start + Duration::from_millis(70));
        timings.finish_attempt_preserving_source("continuation");
        timings.begin_attempt_at(start + Duration::from_millis(200));
        timings.record_first_verified_text_at(start + Duration::from_millis(240));
        timings.finish_attempt_result(true, true);
        let snap = timings.snapshot();
        assert_eq!(snap.first_verified_text_ms, Some(70));
        assert_eq!(snap.attempts[1].outcome, Some("partial"));

        // A tool-splice partial fallback also retains the published-prose attempt's timing.
        let mut timings = RequestTimings::start(start);
        timings.begin_attempt_at(start + Duration::from_millis(15));
        timings.record_first_verified_text_at(start + Duration::from_millis(55));
        timings.finish_attempt_preserving_source("retry_tool");
        timings.begin_attempt_at(start + Duration::from_millis(180));
        timings.finish_attempt_result(true, true);
        let snap = timings.snapshot();
        assert_eq!(snap.first_verified_text_ms, Some(55));
        assert_eq!(snap.attempts[1].outcome, Some("partial"));

        // Direct partial fallback after a failed attempt must not inherit the failed attempt's text.
        let mut timings = RequestTimings::start(start);
        timings.begin_attempt_at(start + Duration::from_millis(10));
        timings.record_first_verified_text_at(start + Duration::from_millis(15));
        timings.finish_attempt(Some("failover"));
        timings.begin_attempt_at(start + Duration::from_millis(50));
        timings.record_first_verified_text_at(start + Duration::from_millis(120));
        timings.finish_attempt_result(true, true);
        let snap = timings.snapshot();
        assert_eq!(snap.first_verified_text_ms, Some(120));
        assert_eq!(snap.attempts[1].outcome, Some("partial"));

        // A retry that emits shorter text before failing still delivers the first attempt's text.
        let mut timings = RequestTimings::start(start);
        timings.begin_attempt_at(start + Duration::from_millis(20));
        timings.record_first_verified_text_at(start + Duration::from_millis(70));
        let source = timings.current_first_verified_text_request_ms();
        timings.finish_attempt(Some("failover"));
        timings.begin_attempt_at(start + Duration::from_millis(200));
        timings.record_first_verified_text_at(start + Duration::from_millis(240));
        timings.set_partial_text_source_ms(source);
        timings.finish_attempt(Some("partial"));
        let snap = timings.snapshot();
        assert_eq!(snap.first_verified_text_ms, Some(70));
        assert_eq!(snap.attempts[1].first_verified_text_ms, Some(40));

        let mut timings = RequestTimings::start(start);
        timings.begin_attempt_at(start + Duration::from_millis(30));
        timings.record_first_verified_text_at(start + Duration::from_millis(80));
        timings.finish_attempt(Some("ok"));
        let snap = timings.snapshot();
        assert_eq!(snap.first_verified_text_ms, Some(80));
        assert_eq!(
            snap.first_verified_text_ms,
            Some(snap.attempts[0].started_at_ms + 50)
        );
    }

    #[test]
    fn winning_head_ms_skips_when_the_winning_attempt_was_omitted() {
        let start = Instant::now();
        let mut timings = RequestTimings::start(start);
        for i in 0..=MAX_TIMING_ATTEMPTS {
            let attempt_start = start + Duration::from_millis(u64::try_from(i).unwrap() * 10);
            timings.begin_attempt_at(attempt_start);
            timings.record_open_headers_at(attempt_start + Duration::from_millis(5));
            timings.finish_attempt(Some(if i == MAX_TIMING_ATTEMPTS {
                "ok"
            } else {
                "failover"
            }));
        }
        let snap = timings.snapshot();
        assert_eq!(snap.omitted_attempts, 1);
        assert_eq!(snap.winning_head_ms(), None);
    }
}

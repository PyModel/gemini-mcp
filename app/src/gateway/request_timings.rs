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
        let now = Instant::now();
        if let Some(ref mut cur) = self.current
            && cur.first_verified_text_ms.is_none()
        {
            cur.first_verified_text_ms = Some(elapsed_ms(cur.started_at, now));
        }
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

    pub fn finish_attempt(&mut self, outcome: Option<&'static str>) {
        let Some(cur) = self.current.take() else {
            return;
        };
        let now = Instant::now();
        if matches!(outcome, Some("ok" | "partial")) {
            self.first_verified_text_ms = cur.first_verified_text_ms;
        }
        if self.attempts.len() < MAX_TIMING_ATTEMPTS {
            self.attempts.push(AttemptTimingSnapshot {
                attempt: cur.attempt,
                started_at_ms: elapsed_ms(self.started_at, cur.started_at),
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

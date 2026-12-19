//! Concurrent remote media downloads (up to 4 workers, shared 30s batch deadline & byte budget)
//! and concurrent Scotty uploads (up to 8 workers, 4 MiB in-flight byte-budget gate with single-blob
//! deadlock escape, upfront deduplication, and `concurrency: 1` reset retry downgrade).

#![forbid(unsafe_code)]

use std::collections::HashMap;
use std::sync::atomic::AtomicUsize;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use tokio::sync::{Notify, Semaphore};
use tokio::task::JoinSet;
use url::Url;

use crate::gateway::blob_cache::{ScottyBlobCache, ScottyCacheKey, sha256_hex};
use crate::gateway::environment::EnvSnapshot;
use crate::gateway::error::GatewayFault;
use crate::gateway::media_upload::{
    ExtractedMediaItem, MAX_MEDIA_ITEM_BYTES, MAX_TURN_MEDIA_TOTAL_BYTES, MediaSource,
    ResolvedAttachments, sniff_mime_type, upload_resolved_blob,
};
use crate::gateway::remote_media::fetch_remote_media_with_budget;
use crate::wire::robin::{NativeAttachment, attachment_extension_for_mime};

pub const DEFAULT_DOWNLOAD_CONCURRENCY: usize = 4;
pub const DEFAULT_UPLOAD_CONCURRENCY: usize = 8;
pub const DEFAULT_MAX_UPLOAD_IN_FLIGHT_BYTES: usize = 4 * 1024 * 1024;
pub const MAX_UPLOAD_TIMEOUT_CAP: Duration = Duration::from_secs(180);
const REMOTE_BATCH_TIMEOUT_CAP: Duration = Duration::from_secs(30);
const MAX_UPLOAD_RESET_RETRIES: usize = 2;
const UPLOAD_RESET_RETRY_DELAY: Duration = Duration::from_millis(200);

fn prevalidate_remote_url(raw: &str) -> Result<(), GatewayFault> {
    if raw.is_empty()
        || raw.len() > 8192
        || raw.bytes().any(|b| b <= 0x20 || b == 0x7f || b == b'\\')
    {
        return Err(GatewayFault::bad_request("INVALID_MEDIA_URL"));
    }
    let u = Url::parse(raw).map_err(|_| GatewayFault::bad_request("INVALID_MEDIA_URL"))?;
    if !matches!(u.scheme(), "http" | "https")
        || !u.username().is_empty()
        || u.password().is_some()
        || u.fragment().is_some()
        || u.host_str().is_none()
    {
        return Err(GatewayFault::bad_request("INVALID_MEDIA_URL"));
    }
    Ok(())
}

struct UploadByteGate {
    limit: usize,
    state: Mutex<(usize, usize)>, // (active_uploads, in_flight_bytes)
    notify: Notify,
}

struct UploadBytePermit {
    gate: Arc<UploadByteGate>,
    bytes: usize,
}

impl Drop for UploadBytePermit {
    fn drop(&mut self) {
        if let Ok(mut guard) = self.gate.state.lock() {
            guard.0 = guard.0.saturating_sub(1);
            guard.1 = guard.1.saturating_sub(self.bytes);
        }
        self.gate.notify.notify_waiters();
    }
}

impl UploadByteGate {
    fn new(limit: usize) -> Arc<Self> {
        Arc::new(Self {
            limit,
            state: Mutex::new((0, 0)),
            notify: Notify::new(),
        })
    }

    async fn acquire(
        self: &Arc<Self>,
        bytes: usize,
        deadline: Instant,
    ) -> Result<UploadBytePermit, GatewayFault> {
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let mut guard = self
                    .state
                    .lock()
                    .map_err(|_| GatewayFault::new("MEDIA_UPLOAD_FAILED", 502))?;
                // Deadlock-escape: when active_uploads == 0, admit a single >4 MiB blob alone.
                if guard.0 == 0 || guard.1.saturating_add(bytes) <= self.limit {
                    guard.0 = guard.0.saturating_add(1);
                    guard.1 = guard.1.saturating_add(bytes);
                    return Ok(UploadBytePermit {
                        gate: Arc::clone(self),
                        bytes,
                    });
                }
            }
            let rem = deadline
                .checked_duration_since(Instant::now())
                .filter(|d| !d.is_zero())
                .ok_or_else(|| GatewayFault::new("NATIVE_TURN_TIMEOUT", 504))?;
            if tokio::time::timeout(rem, notified).await.is_err() {
                return Err(GatewayFault::new("NATIVE_TURN_TIMEOUT", 504));
            }
        }
    }
}

/// Resolves all inline and remote media items concurrently (up to 4 remote downloads with shared
/// 30s batch deadline & atomic remaining byte budget) and uploads cache misses to Scotty
/// concurrently (up to 8 workers, 4 MiB in-flight byte gate, upfront dedup, `concurrency: 1` retry).
#[expect(clippy::too_many_arguments, reason = "internal media batch pipeline")]
pub(crate) async fn resolve_media_batch_concurrent(
    cache: &ScottyBlobCache,
    account_id: &str,
    access_token: &str,
    upload_endpoint: &str,
    allow_insecure_test_downloads: bool,
    items: &[ExtractedMediaItem],
    bypass_cache: bool,
    deadline: Instant,
    env: &EnvSnapshot,
) -> Result<ResolvedAttachments, GatewayFault> {
    if items.is_empty() {
        return Ok(ResolvedAttachments::default());
    }

    // 1. Pre-validate all remote URLs in deterministic index order and sum inline bytes upfront.
    let mut inline_bytes_sum = 0usize;
    let mut remote_tasks: Vec<(usize, String, String)> = Vec::new();
    for (idx, item) in items.iter().enumerate() {
        match &item.source {
            MediaSource::InlineBytes(b) => {
                if b.is_empty() {
                    return Err(GatewayFault::bad_request("INVALID_MEDIA_BYTES"));
                }
                if b.len() > MAX_MEDIA_ITEM_BYTES {
                    return Err(GatewayFault::new("MEDIA_TOO_LARGE", 413));
                }
                inline_bytes_sum = inline_bytes_sum.saturating_add(b.len());
                if inline_bytes_sum > MAX_TURN_MEDIA_TOTAL_BYTES {
                    return Err(GatewayFault::new("IMAGES_TOO_LARGE", 413));
                }
            }
            MediaSource::RemoteHttpsUrl(u) => {
                prevalidate_remote_url(u)?;
                remote_tasks.push((idx, u.clone(), item.mime_type.clone()));
            }
        }
    }

    // 2. Download remote media concurrently (max 4 workers) with shared 30s batch deadline & byte budget.
    let mut downloaded: HashMap<usize, (Bytes, String)> =
        HashMap::with_capacity(remote_tasks.len());
    if !remote_tasks.is_empty() {
        let rem_for_batch = deadline
            .checked_duration_since(Instant::now())
            .filter(|d| !d.is_zero())
            .ok_or_else(|| GatewayFault::new("IMAGE_DOWNLOAD_TIMEOUT", 504))?;
        let batch_deadline = Instant::now() + rem_for_batch.min(REMOTE_BATCH_TIMEOUT_CAP);
        let remaining_bytes = Arc::new(AtomicUsize::new(
            MAX_TURN_MEDIA_TOTAL_BYTES.saturating_sub(inline_bytes_sum),
        ));
        let sem = Arc::new(Semaphore::new(DEFAULT_DOWNLOAD_CONCURRENCY));
        let mut join_set: JoinSet<Result<(usize, Bytes, String), GatewayFault>> = JoinSet::new();

        for (idx, url_str, fallback_mime) in remote_tasks {
            let sem_c = Arc::clone(&sem);
            let budget_c = Arc::clone(&remaining_bytes);
            let env_c = env.clone();
            join_set.spawn(async move {
                let sem_rem = batch_deadline
                    .checked_duration_since(Instant::now())
                    .filter(|d| !d.is_zero())
                    .ok_or_else(|| GatewayFault::new("IMAGE_DOWNLOAD_TIMEOUT", 504))?;
                let _permit = tokio::time::timeout(sem_rem, sem_c.acquire_owned())
                    .await
                    .map_err(|_| GatewayFault::new("IMAGE_DOWNLOAD_TIMEOUT", 504))?
                    .map_err(|_| GatewayFault::new("MEDIA_FETCH_FAILED", 502))?;
                let (b, ct) = fetch_remote_media_with_budget(
                    &url_str,
                    allow_insecure_test_downloads,
                    batch_deadline,
                    &budget_c,
                    &env_c,
                )
                .await?;
                if b.is_empty() {
                    return Err(GatewayFault::bad_request("INVALID_MEDIA_BYTES"));
                }
                if b.len() > MAX_MEDIA_ITEM_BYTES {
                    return Err(GatewayFault::new("MEDIA_TOO_LARGE", 413));
                }
                let mime = ct
                    .as_deref()
                    .filter(|m| attachment_extension_for_mime(m).is_some())
                    .or_else(|| sniff_mime_type(&b))
                    .unwrap_or(fallback_mime.as_str())
                    .to_string();
                Ok((idx, Bytes::from(b), mime))
            });
        }

        while let Some(res) = join_set.join_next().await {
            match res {
                Ok(Ok((idx, bytes, mime))) => {
                    downloaded.insert(idx, (bytes, mime));
                }
                Ok(Err(e)) => {
                    join_set.abort_all();
                    return Err(e);
                }
                Err(_) => {
                    join_set.abort_all();
                    return Err(GatewayFault::new("MEDIA_FETCH_FAILED", 502));
                }
            }
        }
    }

    // 3. Reassemble in original order and compute scoped cache keys.
    let mut resolved: Vec<(Bytes, String, ScottyCacheKey)> = Vec::with_capacity(items.len());
    let mut total_bytes = 0usize;
    for (idx, item) in items.iter().enumerate() {
        let (bytes, mime) = match &item.source {
            MediaSource::InlineBytes(b) => (b.clone(), item.mime_type.clone()),
            MediaSource::RemoteHttpsUrl(_) => downloaded
                .remove(&idx)
                .ok_or_else(|| GatewayFault::new("MEDIA_FETCH_FAILED", 502))?,
        };
        total_bytes = total_bytes.saturating_add(bytes.len());
        if total_bytes > MAX_TURN_MEDIA_TOTAL_BYTES {
            return Err(GatewayFault::new("IMAGES_TOO_LARGE", 413));
        }
        let digest = sha256_hex(&bytes);
        let key = ScottyCacheKey::new(account_id, access_token, &mime, &digest);
        resolved.push((bytes, mime, key));
    }

    // 4. Populate slots from cache first (unless bypass_cache) and deduplicate unique misses.
    let mut slots: Vec<Option<NativeAttachment>> = vec![None; resolved.len()];
    let mut used_cached_keys: Vec<ScottyCacheKey> = Vec::new();
    let mut batch_blobs: HashMap<ScottyCacheKey, String> = HashMap::new();

    if !bypass_cache {
        for (idx, (_, mime, key)) in resolved.iter().enumerate() {
            if let Some(blob_id) = cache.get_scoped(key) {
                if !used_cached_keys.contains(key) {
                    used_cached_keys.push(key.clone());
                }
                batch_blobs.insert(key.clone(), blob_id.clone());
                if let Some(slot) = slots.get_mut(idx) {
                    *slot = Some(NativeAttachment {
                        blob_id,
                        mime_type: mime.clone(),
                    });
                }
            }
        }
    }

    // 5. Upload unique cache-miss blobs concurrently (8 workers on attempt 0; 1 worker on retry).
    for attempt in 0..=MAX_UPLOAD_RESET_RETRIES {
        // Fill any slots whose key was uploaded in a previous step.
        for (idx, (_, mime, key)) in resolved.iter().enumerate() {
            if slots.get(idx).is_some_and(Option::is_none)
                && let Some(blob_id) = batch_blobs.get(key)
                && let Some(slot) = slots.get_mut(idx)
            {
                *slot = Some(NativeAttachment {
                    blob_id: blob_id.clone(),
                    mime_type: mime.clone(),
                });
            }
        }

        // Collapse remaining misses by unique ScottyCacheKey so duplicate blobs never race.
        let mut unique_misses: Vec<(ScottyCacheKey, Bytes, String)> = Vec::new();
        let mut seen_miss: HashMap<ScottyCacheKey, usize> = HashMap::new();
        for (idx, (bytes, mime, key)) in resolved.iter().enumerate() {
            if slots.get(idx).is_some_and(Option::is_some) {
                continue;
            }
            if !seen_miss.contains_key(key) {
                seen_miss.insert(key.clone(), unique_misses.len());
                unique_misses.push((key.clone(), bytes.clone(), mime.clone()));
            }
        }
        if unique_misses.is_empty() {
            break;
        }

        let concurrency = if attempt == 0 {
            DEFAULT_UPLOAD_CONCURRENCY
        } else {
            1
        };
        let sem = Arc::new(Semaphore::new(concurrency));
        let byte_gate = UploadByteGate::new(DEFAULT_MAX_UPLOAD_IN_FLIGHT_BYTES);
        let mut join_set: JoinSet<Result<(ScottyCacheKey, String), GatewayFault>> = JoinSet::new();

        for (key, bytes, mime) in unique_misses {
            let sem_c = Arc::clone(&sem);
            let gate_c = Arc::clone(&byte_gate);
            let token_c = access_token.to_string();
            let ep_c = upload_endpoint.to_string();
            let env_c = env.clone();
            join_set.spawn(async move {
                let _worker = sem_c
                    .acquire_owned()
                    .await
                    .map_err(|_| GatewayFault::new("MEDIA_UPLOAD_FAILED", 502))?;
                let _budget = gate_c.acquire(bytes.len(), deadline).await?;
                let rem = deadline
                    .checked_duration_since(Instant::now())
                    .filter(|d| !d.is_zero())
                    .ok_or_else(|| GatewayFault::new("NATIVE_TURN_TIMEOUT", 504))?;
                let blob_id = upload_resolved_blob(
                    &token_c,
                    &ep_c,
                    allow_insecure_test_downloads,
                    &mime,
                    bytes,
                    rem,
                    &env_c,
                )
                .await?;
                Ok((key, blob_id))
            });
        }

        let mut reset_err: Option<GatewayFault> = None;
        let mut fatal_err: Option<GatewayFault> = None;
        while let Some(res) = join_set.join_next().await {
            match res {
                Ok(Ok((key, blob_id))) => {
                    cache.put_scoped(key.clone(), blob_id.clone());
                    batch_blobs.insert(key, blob_id);
                }
                Ok(Err(e)) if e.code == "NATIVE_IMAGE_UPLOAD_RESET" => {
                    if reset_err.is_none() {
                        reset_err = Some(e);
                    }
                    join_set.abort_all();
                }
                Ok(Err(e)) => {
                    if fatal_err.is_none() {
                        fatal_err = Some(e);
                    }
                    join_set.abort_all();
                }
                Err(je) if je.is_cancelled() => {}
                Err(_) => {
                    if fatal_err.is_none() {
                        fatal_err = Some(GatewayFault::new("MEDIA_UPLOAD_FAILED", 502));
                    }
                    join_set.abort_all();
                }
            }
        }
        if let Some(err) = fatal_err {
            return Err(err);
        }
        if let Some(err) = reset_err {
            let can_retry = attempt < MAX_UPLOAD_RESET_RETRIES
                && Instant::now() + UPLOAD_RESET_RETRY_DELAY + Duration::from_millis(50) < deadline;
            if !can_retry {
                return Err(err);
            }
            tokio::time::sleep(UPLOAD_RESET_RETRY_DELAY).await;
        }
    }

    // Populate all slots from completed batch_blobs.
    for (idx, (_, mime, key)) in resolved.iter().enumerate() {
        if slots.get(idx).is_some_and(Option::is_none)
            && let Some(blob_id) = batch_blobs.get(key)
            && let Some(slot) = slots.get_mut(idx)
        {
            *slot = Some(NativeAttachment {
                blob_id: blob_id.clone(),
                mime_type: mime.clone(),
            });
        }
    }

    let attachments = slots
        .into_iter()
        .collect::<Option<Vec<_>>>()
        .ok_or_else(|| GatewayFault::new("MEDIA_UPLOAD_FAILED", 502))?;
    Ok(ResolvedAttachments {
        attachments,
        used_cached_keys,
    })
}

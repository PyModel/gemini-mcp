//! Fair per-owner round-robin concurrency admission queue with priority tiers, direct
//! `oneshot` handoff (no barging or cancel-swallowed wakeups), and graceful idle drain (`Wave 2`).

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use serde_json::{Value, json};
use tokio::sync::{Notify, oneshot};

use crate::gateway::error::GatewayFault;

/// Maximum cumulative raw request bytes permitted across all queued admission waiters (16 MiB).
pub const MAX_QUEUED_RAW_BYTES: usize = 16 * 1024 * 1024;
/// Maximum combined `active + queued` requests permitted to enqueue.
pub const MAX_TOTAL_SOCKETS: u64 = 96;

/// Request-scoped routing target evaluated by the admission dispatch predicate.
#[derive(Debug, Clone, Default)]
pub(crate) struct DispatchTarget {
    pub model: Option<String>,
    pub bound_accounts: Option<BTreeSet<String>>,
    pub forced_account: Option<String>,
}

pub(crate) type DispatchPredicate = Arc<dyn Fn(&DispatchTarget) -> bool + Send + Sync>;

/// Owned active-request slot guard that stays alive for the duration of a request/stream
/// and hands its slot directly to the next queued waiter (or decrements `active`) on drop.
#[derive(Debug)]
pub struct OwnedActiveGuard {
    inner: Option<Arc<AdmissionInner>>,
}

impl OwnedActiveGuard {
    fn new(inner: Arc<AdmissionInner>) -> Self {
        Self { inner: Some(inner) }
    }

    fn disarm(&mut self) {
        self.inner = None;
    }
}

impl Drop for OwnedActiveGuard {
    fn drop(&mut self) {
        let Some(inner) = self.inner.take() else {
            return;
        };
        inner.release_slot();
    }
}

#[derive(Debug)]
struct Waiter {
    id: u64,
    raw_bytes: usize,
    target: DispatchTarget,
    tx: oneshot::Sender<OwnedActiveGuard>,
}

#[derive(Debug, Default)]
struct RoundRobinTier {
    order: VecDeque<String>,
    buckets: BTreeMap<String, VecDeque<Waiter>>,
}

impl RoundRobinTier {
    fn push(&mut self, owner: String, waiter: Waiter) {
        if let Some(bucket) = self.buckets.get_mut(&owner) {
            bucket.push_back(waiter);
        } else {
            let mut bucket = VecDeque::new();
            bucket.push_back(waiter);
            self.buckets.insert(owner.clone(), bucket);
            self.order.push_back(owner);
        }
    }

    fn pop_next_matching(&mut self, mut pred: impl FnMut(&Waiter) -> bool) -> Option<Waiter> {
        let len = self.order.len();
        for _ in 0..len {
            let owner = self.order.pop_front()?;
            let match_pos = self
                .buckets
                .get(&owner)
                .and_then(|b| b.iter().position(&mut pred));
            if let Some(pos) = match_pos {
                let waiter = self.buckets.get_mut(&owner).and_then(|b| b.remove(pos));
                let non_empty = self.buckets.get(&owner).is_some_and(|b| !b.is_empty());
                if non_empty {
                    self.order.push_back(owner);
                } else {
                    self.buckets.remove(&owner);
                }
                return waiter;
            }
            // Do not penalize an owner whose waiters are temporarily blocked on another model's
            // account capacity: preserve its relative position by rotating all skipped owners back.
            self.order.push_back(owner);
        }
        None
    }

    fn remove(&mut self, owner: &str, id: u64) -> Option<usize> {
        let bucket = self.buckets.get_mut(owner)?;
        let pos = bucket.iter().position(|w| w.id == id)?;
        let removed = bucket.remove(pos)?;
        if bucket.is_empty() {
            self.buckets.remove(owner);
            if let Some(ord_pos) = self.order.iter().position(|o| o == owner) {
                self.order.remove(ord_pos);
            }
        }
        Some(removed.raw_bytes)
    }

    fn drain_all(&mut self) -> Vec<Waiter> {
        self.order.clear();
        let mut out = Vec::new();
        for (_, mut bucket) in std::mem::take(&mut self.buckets) {
            while let Some(w) = bucket.pop_front() {
                out.push(w);
            }
        }
        out
    }
}

#[derive(Debug, Default)]
struct QueueState {
    next_id: u64,
    total_pending: u64,
    queued_bytes: usize,
    configured_cap: Option<u64>,
    queue_disabled: bool,
    high: RoundRobinTier,
    normal: RoundRobinTier,
}

impl QueueState {
    fn tier_mut(&mut self, owner: &str) -> &mut RoundRobinTier {
        if owner == "admin" {
            &mut self.high
        } else {
            &mut self.normal
        }
    }

    fn pop_next_matching(&mut self, mut pred: impl FnMut(&Waiter) -> bool) -> Option<Waiter> {
        let waiter = self
            .high
            .pop_next_matching(&mut pred)
            .or_else(|| self.normal.pop_next_matching(pred))?;
        self.total_pending = self.total_pending.saturating_sub(1);
        self.queued_bytes = self.queued_bytes.saturating_sub(waiter.raw_bytes);
        Some(waiter)
    }

    fn drain_all(&mut self) -> Vec<Waiter> {
        self.total_pending = 0;
        self.queued_bytes = 0;
        let mut out = self.high.drain_all();
        out.extend(self.normal.drain_all());
        out
    }
}

struct AdmissionInner {
    active: Arc<AtomicU64>,
    pending_queue: Arc<AtomicU64>,
    queued_bytes: Arc<AtomicUsize>,
    total_queued: AtomicU64,
    total_timed_out: AtomicU64,
    total_rejected_full: AtomicU64,
    total_rejected_drained: AtomicU64,
    total_cancelled_while_queued: AtomicU64,
    shutting_down: Arc<AtomicBool>,
    max_concurrent: AtomicU64,
    idle_notify: Notify,
    dispatch_pred: Mutex<Option<DispatchPredicate>>,
    state: Mutex<QueueState>,
}

impl std::fmt::Debug for AdmissionInner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AdmissionInner")
            .field("active", &self.active.load(Ordering::Relaxed))
            .field("pending_queue", &self.pending_queue.load(Ordering::Relaxed))
            .finish_non_exhaustive()
    }
}

impl AdmissionInner {
    fn new() -> Self {
        Self {
            active: Arc::new(AtomicU64::new(0)),
            pending_queue: Arc::new(AtomicU64::new(0)),
            queued_bytes: Arc::new(AtomicUsize::new(0)),
            total_queued: AtomicU64::new(0),
            total_timed_out: AtomicU64::new(0),
            total_rejected_full: AtomicU64::new(0),
            total_rejected_drained: AtomicU64::new(0),
            total_cancelled_while_queued: AtomicU64::new(0),
            shutting_down: Arc::new(AtomicBool::new(false)),
            max_concurrent: AtomicU64::new(1),
            idle_notify: Notify::new(),
            dispatch_pred: Mutex::new(None),
            state: Mutex::new(QueueState::default()),
        }
    }

    fn pred_clone(&self) -> Option<DispatchPredicate> {
        self.dispatch_pred.lock().ok().and_then(|g| g.clone())
    }

    fn dispatch_waiters_locked(self: &Arc<Self>, state: &mut QueueState, cap: u64) {
        if self.shutting_down.load(Ordering::Acquire) {
            return;
        }
        let dispatch_pred = self.pred_clone();
        while self.active.load(Ordering::Acquire) < cap {
            let Some(waiter) = state.pop_next_matching(|w| {
                if w.tx.is_closed() {
                    return true;
                }
                dispatch_pred.as_ref().is_none_or(|f| f(&w.target))
            }) else {
                break;
            };
            self.pending_queue
                .store(state.total_pending, Ordering::Release);
            self.queued_bytes
                .store(state.queued_bytes, Ordering::Release);
            if waiter.tx.is_closed() {
                continue;
            }
            self.active.fetch_add(1, Ordering::AcqRel);
            let guard = OwnedActiveGuard::new(Arc::clone(self));
            if let Err(mut returned) = waiter.tx.send(guard) {
                returned.disarm();
                let prev = self.active.fetch_sub(1, Ordering::AcqRel);
                if prev <= 1 {
                    self.idle_notify.notify_waiters();
                }
            }
        }
    }

    fn release_slot(self: &Arc<Self>) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let shutting_down = self.shutting_down.load(Ordering::Acquire);
        let cap = self.max_concurrent.load(Ordering::Acquire).max(1);
        let cur_active = self.active.load(Ordering::Acquire);
        let dispatch_pred = self.pred_clone();

        if !shutting_down && cur_active <= cap {
            while let Some(waiter) = state.pop_next_matching(|w| {
                if w.tx.is_closed() {
                    return true;
                }
                dispatch_pred.as_ref().is_none_or(|f| f(&w.target))
            }) {
                self.pending_queue
                    .store(state.total_pending, Ordering::Release);
                self.queued_bytes
                    .store(state.queued_bytes, Ordering::Release);
                if waiter.tx.is_closed() {
                    continue;
                }
                let guard = OwnedActiveGuard::new(Arc::clone(self));
                match waiter.tx.send(guard) {
                    Ok(()) => {
                        self.dispatch_waiters_locked(&mut state, cap);
                        return;
                    }
                    Err(mut returned) => returned.disarm(),
                }
            }
        }
        let prev = self.active.fetch_sub(1, Ordering::AcqRel);
        drop(state);

        if prev <= 1 {
            self.idle_notify.notify_waiters();
        }
    }
}

struct WaiterCleanup<'a> {
    inner: &'a AdmissionInner,
    owner: String,
    id: u64,
    armed: bool,
    timed_out: bool,
}

impl Drop for WaiterCleanup<'_> {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let mut state = self
            .inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(bytes) = state.tier_mut(&self.owner).remove(&self.owner, self.id) {
            state.total_pending = state.total_pending.saturating_sub(1);
            state.queued_bytes = state.queued_bytes.saturating_sub(bytes);
            self.inner
                .pending_queue
                .store(state.total_pending, Ordering::Release);
            self.inner
                .queued_bytes
                .store(state.queued_bytes, Ordering::Release);
            if self.timed_out {
                self.inner.total_timed_out.fetch_add(1, Ordering::Relaxed);
            } else {
                self.inner
                    .total_cancelled_while_queued
                    .fetch_add(1, Ordering::Relaxed);
            }
        }
    }
}

/// Weak handle to [`AdmissionQueue`] for breaking `AccountPool` callback ownership cycles.
#[derive(Debug, Clone)]
pub(crate) struct WeakAdmissionQueue(Weak<AdmissionInner>);

impl WeakAdmissionQueue {
    pub(crate) fn pump(&self) {
        if let Some(inner) = self.0.upgrade() {
            AdmissionQueue { inner }.pump();
        }
    }
}

/// Cloneable fair per-owner admission queue.
#[derive(Debug, Clone)]
pub struct AdmissionQueue {
    inner: Arc<AdmissionInner>,
}

impl Default for AdmissionQueue {
    fn default() -> Self {
        Self::new()
    }
}

impl AdmissionQueue {
    #[must_use]
    pub fn new() -> Self {
        Self {
            inner: Arc::new(AdmissionInner::new()),
        }
    }

    #[must_use]
    pub(crate) fn active_counter(&self) -> Arc<AtomicU64> {
        Arc::clone(&self.inner.active)
    }

    /// Registers a model-aware dispatchability predicate (honoring lock order
    /// `AdmissionInner.state` -> `AccountPool.in_flight`).
    pub(crate) fn set_dispatch_predicate(&self, pred: DispatchPredicate) {
        if let Ok(mut guard) = self.inner.dispatch_pred.lock() {
            *guard = Some(pred);
        }
    }

    #[must_use]
    pub(crate) fn downgrade(&self) -> WeakAdmissionQueue {
        WeakAdmissionQueue(Arc::downgrade(&self.inner))
    }

    /// Attempts to dispatch any queued waiters whose model now has capacity.
    pub(crate) fn pump(&self) {
        let mut state = self
            .inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let cap = state
            .configured_cap
            .unwrap_or_else(|| self.inner.max_concurrent.load(Ordering::Acquire))
            .max(1);
        self.inner.dispatch_waiters_locked(&mut state, cap);
    }

    /// Signals graceful shutdown and wakes all queued waiters immediately.
    pub fn mark_shutting_down(&self) {
        let drained = {
            let mut state = self
                .inner
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            self.inner.shutting_down.store(true, Ordering::Release);
            let list = state.drain_all();
            let live = u64::try_from(list.iter().filter(|w| !w.tx.is_closed()).count())
                .unwrap_or(u64::MAX);
            self.inner
                .total_rejected_drained
                .fetch_add(live, Ordering::Relaxed);
            self.inner.pending_queue.store(0, Ordering::Release);
            self.inner.queued_bytes.store(0, Ordering::Release);
            list
        };
        drop(drained);
    }

    /// Updates concurrency settings; when `queue_wait_ms == 0`, immediately rejects queued waiters.
    pub fn reconfigure(&self, max_concurrent: u64, queue_wait_ms: u64) {
        let cap = max_concurrent.max(1);
        let drained = {
            let mut state = self
                .inner
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            state.configured_cap = Some(cap);
            state.queue_disabled = queue_wait_ms == 0;
            self.inner.max_concurrent.store(cap, Ordering::Release);
            if queue_wait_ms == 0 {
                let list = state.drain_all();
                let live = u64::try_from(list.iter().filter(|w| !w.tx.is_closed()).count())
                    .unwrap_or(u64::MAX);
                self.inner
                    .total_rejected_drained
                    .fetch_add(live, Ordering::Relaxed);
                self.inner.pending_queue.store(0, Ordering::Release);
                self.inner.queued_bytes.store(0, Ordering::Release);
                list
            } else {
                self.inner.dispatch_waiters_locked(&mut state, cap);
                Vec::new()
            }
        };
        drop(drained);
    }

    /// Returns queue telemetry snapshot for `/admin/api/overview`.
    #[must_use]
    pub fn snapshot(&self, max_pending: u64, queue_wait_ms: u64) -> Value {
        json!({
            "queued": self.inner.pending_queue.load(Ordering::Acquire),
            "queuedBytes": self.inner.queued_bytes.load(Ordering::Acquire),
            "maxPending": max_pending,
            "queueWaitMs": queue_wait_ms,
            "totalQueued": self.inner.total_queued.load(Ordering::Relaxed),
            "totalTimedOut": self.inner.total_timed_out.load(Ordering::Relaxed),
            "totalRejectedFull": self.inner.total_rejected_full.load(Ordering::Relaxed),
            "totalRejectedDrained": self.inner.total_rejected_drained.load(Ordering::Relaxed),
            "totalCancelledWhileQueued": self.inner.total_cancelled_while_queued.load(Ordering::Relaxed),
        })
    }

    /// Attempts to acquire a slot immediately without waiting or barging ahead of queued callers.
    #[must_use]
    pub(crate) fn try_acquire_now(&self, max_concurrent: u64) -> Option<OwnedActiveGuard> {
        let req_cap = max_concurrent.max(1);
        let mut state = self
            .inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let cap = state.configured_cap.unwrap_or(req_cap).max(1);
        if state.configured_cap.is_none() {
            self.inner.max_concurrent.store(cap, Ordering::Release);
        }
        if self.inner.shutting_down.load(Ordering::Acquire) {
            return None;
        }
        self.inner.dispatch_waiters_locked(&mut state, cap);
        if state.total_pending > 0 {
            return None;
        }
        let active = self.inner.active.load(Ordering::Acquire);
        if active < cap {
            self.inner.active.fetch_add(1, Ordering::AcqRel);
            Some(OwnedActiveGuard::new(Arc::clone(&self.inner)))
        } else {
            None
        }
    }

    /// Acquires one slot immediately or waits fairly in round-robin order per `owner`
    /// (`"admin"` is prioritized ahead of caller keys/tokens).
    pub async fn acquire(
        &self,
        owner: &str,
        max_concurrent: u64,
        queue_wait_ms: u64,
        queue_max_pending: u64,
    ) -> Result<OwnedActiveGuard, GatewayFault> {
        self.acquire_with_target(
            owner,
            0,
            DispatchTarget::default(),
            max_concurrent,
            queue_wait_ms,
            queue_max_pending,
        )
        .await
    }

    /// Model-aware non-HoL admission with `16 MiB` queued raw-byte cap and `active + queued <= 96`.
    pub async fn acquire_with(
        &self,
        owner: &str,
        raw_bytes: usize,
        model: Option<String>,
        max_concurrent: u64,
        queue_wait_ms: u64,
        queue_max_pending: u64,
    ) -> Result<OwnedActiveGuard, GatewayFault> {
        self.acquire_with_target(
            owner,
            raw_bytes,
            DispatchTarget {
                model,
                ..DispatchTarget::default()
            },
            max_concurrent,
            queue_wait_ms,
            queue_max_pending,
        )
        .await
    }

    /// Routing-scope-aware non-HoL admission with `16 MiB` queued raw-byte cap and `active + queued <= 96`.
    pub(crate) async fn acquire_with_target(
        &self,
        owner: &str,
        raw_bytes: usize,
        target: DispatchTarget,
        max_concurrent: u64,
        queue_wait_ms: u64,
        queue_max_pending: u64,
    ) -> Result<OwnedActiveGuard, GatewayFault> {
        let req_cap = max_concurrent.max(1);
        let (waiter_id, rx) = {
            let mut state = self
                .inner
                .state
                .lock()
                .map_err(|_| GatewayFault::new("INTERNAL_ERROR", 500))?;
            let cap = state.configured_cap.unwrap_or(req_cap).max(1);
            if state.configured_cap.is_none() {
                self.inner.max_concurrent.store(cap, Ordering::Release);
            }
            if self.inner.shutting_down.load(Ordering::Acquire) {
                return Err(shutdown_fault());
            }
            self.inner.dispatch_waiters_locked(&mut state, cap);
            let active = self.inner.active.load(Ordering::Acquire);
            let pred = self.inner.pred_clone();
            let model_dispatchable = pred.as_ref().is_none_or(|f| f(&target));
            if active < cap && model_dispatchable {
                self.inner.active.fetch_add(1, Ordering::AcqRel);
                return Ok(OwnedActiveGuard::new(Arc::clone(&self.inner)));
            }
            let fits_sockets = active.saturating_add(state.total_pending) < MAX_TOTAL_SOCKETS;
            let fits_bytes = state.queued_bytes.saturating_add(raw_bytes) <= MAX_QUEUED_RAW_BYTES;
            if queue_wait_ms == 0
                || state.queue_disabled
                || state.total_pending >= queue_max_pending
                || !fits_sockets
                || !fits_bytes
            {
                self.inner
                    .total_rejected_full
                    .fetch_add(1, Ordering::Relaxed);
                return Err(busy_fault());
            }
            state.next_id = state.next_id.wrapping_add(1);
            let id = state.next_id;
            let (tx, rx) = oneshot::channel();
            state.tier_mut(owner).push(
                owner.to_string(),
                Waiter {
                    id,
                    raw_bytes,
                    target,
                    tx,
                },
            );
            state.total_pending = state.total_pending.saturating_add(1);
            state.queued_bytes = state.queued_bytes.saturating_add(raw_bytes);
            self.inner
                .pending_queue
                .store(state.total_pending, Ordering::Release);
            self.inner
                .queued_bytes
                .store(state.queued_bytes, Ordering::Release);
            self.inner.total_queued.fetch_add(1, Ordering::Relaxed);
            (id, rx)
        };

        let mut cleanup = WaiterCleanup {
            inner: &self.inner,
            owner: owner.to_string(),
            id: waiter_id,
            armed: true,
            timed_out: false,
        };
        let res = tokio::time::timeout(Duration::from_millis(queue_wait_ms), rx).await;
        match res {
            Ok(Ok(guard)) => {
                cleanup.armed = false;
                Ok(guard)
            }
            Ok(Err(_)) => {
                cleanup.armed = false;
                if self.inner.shutting_down.load(Ordering::Acquire) {
                    Err(shutdown_fault())
                } else {
                    Err(busy_fault())
                }
            }
            Err(_) => {
                cleanup.timed_out = true;
                drop(cleanup);
                Err(busy_fault())
            }
        }
    }

    /// Waits until all active slots have been released.
    pub async fn wait_idle(&self) {
        loop {
            let notified = self.inner.idle_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.inner.active.load(Ordering::Acquire) == 0 {
                return;
            }
            notified.await;
        }
    }
}

fn shutdown_fault() -> GatewayFault {
    GatewayFault::new("SERVER_SHUTDOWN", 503).with_retry_after_secs(2)
}

fn busy_fault() -> GatewayFault {
    GatewayFault::new("MAX_CONCURRENT_REQUESTS", 429).with_retry_after_secs(1)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn non_hol_dispatch_predicate_allows_ready_model_past_blocked_waiter() {
        let q = AdmissionQueue::new();
        q.set_dispatch_predicate(Arc::new(|t| t.model.as_deref() != Some("blocked-model")));
        let q_blocked = q.clone();
        let blocked = tokio::spawn(async move {
            q_blocked
                .acquire_with("k1", 512, Some("blocked-model".into()), 2, 2_000, 8)
                .await
        });
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while q.snapshot(8, 2_000)["queued"].as_u64().unwrap_or(0) == 0 {
            assert!(tokio::time::Instant::now() < deadline);
            tokio::task::yield_now().await;
        }
        let guard = q
            .acquire_with("k2", 512, Some("fast-model".into()), 2, 0, 8)
            .await
            .unwrap();
        drop(guard);
        q.reconfigure(2, 0);
        let err = blocked.await.unwrap().unwrap_err();
        assert_eq!(err.code, "MAX_CONCURRENT_REQUESTS");
    }
}

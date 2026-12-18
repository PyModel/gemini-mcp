//! Fair per-owner round-robin concurrency admission queue with priority tiers, direct
//! `oneshot` handoff (no barging or cancel-swallowed wakeups), and graceful idle drain (`Wave 2`).

use std::collections::{BTreeMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::{Notify, oneshot};

use crate::gateway::error::GatewayFault;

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

    fn pop_next(&mut self) -> Option<Waiter> {
        let owner = self.order.pop_front()?;
        let waiter = self.buckets.get_mut(&owner).and_then(VecDeque::pop_front);
        let non_empty = self.buckets.get(&owner).is_some_and(|b| !b.is_empty());
        if non_empty {
            self.order.push_back(owner);
        } else {
            self.buckets.remove(&owner);
        }
        waiter
    }

    fn remove(&mut self, owner: &str, id: u64) -> bool {
        let Some(bucket) = self.buckets.get_mut(owner) else {
            return false;
        };
        let Some(pos) = bucket.iter().position(|w| w.id == id) else {
            return false;
        };
        bucket.remove(pos);
        if bucket.is_empty() {
            self.buckets.remove(owner);
            if let Some(ord_pos) = self.order.iter().position(|o| o == owner) {
                self.order.remove(ord_pos);
            }
        }
        true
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

    fn pop_next(&mut self) -> Option<Waiter> {
        let waiter = self.high.pop_next().or_else(|| self.normal.pop_next())?;
        self.total_pending = self.total_pending.saturating_sub(1);
        Some(waiter)
    }

    fn drain_all(&mut self) -> Vec<Waiter> {
        self.total_pending = 0;
        let mut out = self.high.drain_all();
        out.extend(self.normal.drain_all());
        out
    }
}

#[derive(Debug)]
struct AdmissionInner {
    active: Arc<AtomicU64>,
    pending_queue: Arc<AtomicU64>,
    shutting_down: Arc<AtomicBool>,
    max_concurrent: AtomicU64,
    idle_notify: Notify,
    state: Mutex<QueueState>,
}

impl AdmissionInner {
    fn new() -> Self {
        Self {
            active: Arc::new(AtomicU64::new(0)),
            pending_queue: Arc::new(AtomicU64::new(0)),
            shutting_down: Arc::new(AtomicBool::new(false)),
            max_concurrent: AtomicU64::new(1),
            idle_notify: Notify::new(),
            state: Mutex::new(QueueState::default()),
        }
    }

    fn dispatch_waiters_locked(self: &Arc<Self>, state: &mut QueueState, cap: u64) {
        if self.shutting_down.load(Ordering::Acquire) {
            return;
        }
        while self.active.load(Ordering::Acquire) < cap {
            let Some(waiter) = state.pop_next() else {
                break;
            };
            self.pending_queue
                .store(state.total_pending, Ordering::Release);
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

        if !shutting_down && cur_active <= cap {
            while let Some(waiter) = state.pop_next() {
                self.pending_queue
                    .store(state.total_pending, Ordering::Release);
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
        if state.tier_mut(&self.owner).remove(&self.owner, self.id) {
            state.total_pending = state.total_pending.saturating_sub(1);
            self.inner
                .pending_queue
                .store(state.total_pending, Ordering::Release);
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
            self.inner.pending_queue.store(0, Ordering::Release);
            list
        };
        drop(drained);
    }

    /// Updates the concurrency ceiling and wakes queued waiters if capacity increased.
    pub(crate) fn update_max_concurrent(&self, max_concurrent: u64) {
        let cap = max_concurrent.max(1);
        let mut state = self
            .inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.inner.max_concurrent.store(cap, Ordering::Release);
        self.inner.dispatch_waiters_locked(&mut state, cap);
    }

    /// Attempts to acquire a slot immediately without waiting or barging ahead of queued callers.
    #[must_use]
    pub(crate) fn try_acquire_now(&self, max_concurrent: u64) -> Option<OwnedActiveGuard> {
        let cap = max_concurrent.max(1);
        let mut state = self
            .inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.inner.max_concurrent.store(cap, Ordering::Release);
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
        let cap = max_concurrent.max(1);
        let (waiter_id, rx) = {
            let mut state = self
                .inner
                .state
                .lock()
                .map_err(|_| GatewayFault::new("INTERNAL_ERROR", 500))?;
            self.inner.max_concurrent.store(cap, Ordering::Release);
            if self.inner.shutting_down.load(Ordering::Acquire) {
                return Err(shutdown_fault());
            }
            self.inner.dispatch_waiters_locked(&mut state, cap);
            let active = self.inner.active.load(Ordering::Acquire);
            if state.total_pending == 0 && active < cap {
                self.inner.active.fetch_add(1, Ordering::AcqRel);
                return Ok(OwnedActiveGuard::new(Arc::clone(&self.inner)));
            }
            if queue_wait_ms == 0 || state.total_pending >= queue_max_pending {
                return Err(busy_fault());
            }
            state.next_id = state.next_id.wrapping_add(1);
            let id = state.next_id;
            let (tx, rx) = oneshot::channel();
            state
                .tier_mut(owner)
                .push(owner.to_string(), Waiter { id, tx });
            state.total_pending = state.total_pending.saturating_add(1);
            self.inner
                .pending_queue
                .store(state.total_pending, Ordering::Release);
            (id, rx)
        };

        let mut cleanup = WaiterCleanup {
            inner: &self.inner,
            owner: owner.to_string(),
            id: waiter_id,
            armed: true,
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

//! Parallel bounded quota-refresh batch job manager (`concurrency = 2`, `120s` timeout,
//! shutdown cancellation, `600s` TTL pruning, `MAX_QUOTA_JOBS = 16`, live per-account progress,
//! and 30s per-account throttling).

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{Value, json};
use tokio::sync::Semaphore;
use tokio::task::JoinSet;

use crate::gateway::account_meta::{
    fetch_account_subscription, persist_account_quota, probe_account_quota,
};
use crate::gateway::accounts::AccountManager;
use crate::gateway::environment::EnvSnapshot;
use crate::gateway::error::GatewayFault;
use crate::gateway::provider::UpstreamEndpoints;
use crate::gateway::state::{StateStore, now_ms, random_hex};
use crate::gateway::telemetry::TelemetryStore;

pub const QUOTA_REFRESH_CONCURRENCY: usize = 2;
pub const QUOTA_BATCH_TIMEOUT: Duration = Duration::from_secs(120);
pub const QUOTA_JOB_RETENTION_MS: u64 = 600_000;
pub const MAX_QUOTA_JOBS: usize = 16;
pub const PER_ACCOUNT_THROTTLE_MS: u64 = 30_000;

/// Validates `trigger` (`"manual"` or `"auto"`, default `"manual"`).
pub fn parse_quota_refresh_trigger(raw: Option<&Value>) -> Result<&'static str, GatewayFault> {
    match raw {
        None | Some(Value::Null) => Ok("manual"),
        Some(Value::String(s)) if s == "manual" => Ok("manual"),
        Some(Value::String(s)) if s == "auto" => Ok("auto"),
        _ => Err(GatewayFault::bad_request("INVALID_QUOTA_REFRESH_TRIGGER")),
    }
}

/// Validates `GET /admin/api/accounts/quota-refresh/:id` format (`quota_refresh_` + 36 hex/hyphen).
#[must_use]
pub fn is_valid_quota_job_id(id: &str) -> bool {
    let Some(rest) = id.strip_prefix("quota_refresh_") else {
        return false;
    };
    rest.len() == 36
        && rest
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f' | b'-'))
}

fn new_quota_job_id() -> String {
    let h = random_hex(16);
    // Format 32 hex chars as 8-4-4-4-12 UUID shape (36 chars total).
    let p1 = h.get(0..8).unwrap_or("00000000");
    let p2 = h.get(8..12).unwrap_or("0000");
    let p3 = h.get(12..16).unwrap_or("0000");
    let p4 = h.get(16..20).unwrap_or("0000");
    let p5 = h.get(20..32).unwrap_or("000000000000");
    format!("quota_refresh_{p1}-{p2}-{p3}-{p4}-{p5}")
}

#[derive(Debug, Clone)]
struct AccountJobRow {
    account_id: String,
    status: String,
    reason: Option<String>,
    quota: Option<Value>,
    subscription: Option<Value>,
}

#[derive(Debug, Clone)]
struct AccountRefreshInput {
    id: String,
    is_disabled: bool,
    has_rt: bool,
    needs_sub_refresh: bool,
}

#[derive(Debug, Clone)]
struct WorkItem {
    account_id: String,
    refresh_subscription: bool,
}

#[derive(Debug, Clone)]
struct QuotaBatchJob {
    id: String,
    status: String,
    trigger: String,
    total: usize,
    completed: usize,
    updated: usize,
    missing: usize,
    failed: usize,
    skipped: usize,
    started_at: u64,
    finished_at: Option<u64>,
    reason: Option<String>,
    results: Vec<AccountJobRow>,
}

impl QuotaBatchJob {
    fn to_json(&self) -> Value {
        let rows: Vec<Value> = self
            .results
            .iter()
            .map(|r| {
                let mut obj = serde_json::Map::new();
                obj.insert("accountId".into(), Value::String(r.account_id.clone()));
                obj.insert("status".into(), Value::String(r.status.clone()));
                obj.insert(
                    "reason".into(),
                    r.reason.clone().map_or(Value::Null, Value::String),
                );
                if let Some(ref q) = r.quota {
                    obj.insert("quota".into(), q.clone());
                }
                if let Some(ref s) = r.subscription {
                    obj.insert("subscription".into(), s.clone());
                }
                Value::Object(obj)
            })
            .collect();
        json!({
            "id": self.id,
            "status": self.status,
            "trigger": self.trigger,
            "total": self.total,
            "completed": self.completed,
            "refreshed": self.updated,
            "updated": self.updated,
            "missing": self.missing,
            "failed": self.failed,
            "skipped": self.skipped,
            "startedAt": self.started_at,
            "finishedAt": self.finished_at,
            "reason": self.reason,
            "results": rows,
        })
    }
}

#[derive(Debug, Default)]
struct QuotaJobsState {
    jobs: BTreeMap<String, QuotaBatchJob>,
    order: VecDeque<String>,
    active_job_id: Option<String>,
    last_refreshed_at: BTreeMap<String, u64>,
    cancel_tx: Option<tokio::sync::watch::Sender<Option<&'static str>>>,
    closed: bool,
}

impl QuotaJobsState {
    fn prune(&mut self, now: u64) {
        let mut to_remove = Vec::new();
        for (id, job) in &self.jobs {
            if let Some(fin) = job.finished_at
                && now.saturating_sub(fin) >= QUOTA_JOB_RETENTION_MS
            {
                to_remove.push(id.clone());
            }
        }
        for id in to_remove {
            self.jobs.remove(&id);
            if let Some(pos) = self.order.iter().position(|x| x == &id) {
                self.order.remove(pos);
            }
        }
        while self.jobs.len() > MAX_QUOTA_JOBS {
            let pos = self
                .order
                .iter()
                .position(|id| self.jobs.get(id).is_some_and(|j| j.finished_at.is_some()));
            let Some(idx) = pos else {
                break;
            };
            if let Some(old_id) = self.order.remove(idx) {
                self.jobs.remove(&old_id);
            }
        }
    }
}

/// Thread-safe manager for parallel quota refresh batch jobs.
#[derive(Debug, Clone, Default)]
pub struct QuotaJobManager {
    state: Arc<Mutex<QuotaJobsState>>,
}

impl QuotaJobManager {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Cancels any active batch job with `QUOTA_CANCELLED` and rejects future starts.
    pub fn close(&self) {
        let cancel_tx = {
            let mut st = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            st.closed = true;
            if let Some(active_id) = st.active_job_id.take()
                && let Some(job) = st.jobs.get_mut(&active_id)
                && job.status == "running"
            {
                mark_job_aborted(job, "QUOTA_CANCELLED");
            }
            st.cancel_tx.take()
        };
        if let Some(tx) = cancel_tx {
            let _ = tx.send(Some("QUOTA_CANCELLED"));
        }
    }

    /// Returns `{ "running": bool, "jobId": Option<String> }` for `/admin/api/overview`.
    #[must_use]
    pub fn overview_summary(&self) -> Value {
        let st = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let running_id = st
            .active_job_id
            .as_ref()
            .filter(|id| st.jobs.get(*id).is_some_and(|j| j.status == "running"))
            .cloned();
        json!({
            "running": running_id.is_some(),
            "jobId": running_id,
        })
    }

    /// Looks up a job by ID (validating UUID format and pruning expired jobs).
    pub fn get_job(&self, job_id: &str) -> Result<Value, GatewayFault> {
        if !is_valid_quota_job_id(job_id) {
            return Err(GatewayFault::new("QUOTA_REFRESH_JOB_NOT_FOUND", 404));
        }
        let mut st = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        st.prune(now_ms());
        st.jobs
            .get(job_id)
            .map(QuotaBatchJob::to_json)
            .ok_or_else(|| GatewayFault::new("QUOTA_REFRESH_JOB_NOT_FOUND", 404))
    }

    /// Starts or reuses the active quota refresh batch job and spawns the bounded worker pool.
    pub fn start_or_reuse(
        &self,
        trigger: &str,
        store_arc: Arc<Mutex<StateStore>>,
        accounts_arc: Arc<Mutex<AccountManager>>,
        telemetry_arc: Arc<Mutex<TelemetryStore>>,
        endpoints: UpstreamEndpoints,
        env: EnvSnapshot,
    ) -> Result<Value, GatewayFault> {
        let now = now_ms();
        {
            let mut st = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if st.closed {
                return Err(GatewayFault::new("QUOTA_CANCELLED", 503));
            }
            st.prune(now);
            if let Some(active_id) = st.active_job_id.clone()
                && let Some(job) = st.jobs.get(&active_id)
                && job.status == "running"
            {
                return Ok(json!({ "job": job.to_json(), "reused": true }));
            }
        }

        // Snapshot account inputs under `store` and release before taking `self.state`
        // to eliminate lock-order inversion with `/admin/api/overview`.
        let account_inputs: Vec<AccountRefreshInput> = {
            let store = store_arc.lock()?;
            store
                .data
                .accounts
                .iter()
                .filter_map(|acc| {
                    let id = acc.get("id").and_then(Value::as_str)?.to_string();
                    let enabled = acc.get("enabled").and_then(Value::as_bool).unwrap_or(true);
                    let disabled_status = acc
                        .get("status")
                        .and_then(Value::as_str)
                        .is_some_and(|s| s.trim().eq_ignore_ascii_case("disabled"));
                    let has_rt = acc
                        .get("refreshToken")
                        .and_then(Value::as_str)
                        .is_some_and(|s| !s.is_empty());
                    let official_sub = acc.get("subscription").is_some_and(|sub| {
                        sub.get("source").and_then(Value::as_str) == Some("official")
                            && sub
                                .get("tier")
                                .and_then(Value::as_str)
                                .is_some_and(|t| !t.trim().is_empty())
                    });
                    Some(AccountRefreshInput {
                        id,
                        is_disabled: !enabled || disabled_status,
                        has_rt,
                        needs_sub_refresh: !official_sub,
                    })
                })
                .collect()
        };

        let is_manual = trigger == "manual";
        let (job_id, response_json, work_items, cancel_rx) = {
            let mut st = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if st.closed {
                return Err(GatewayFault::new("QUOTA_CANCELLED", 503));
            }
            st.prune(now);
            if let Some(active_id) = st.active_job_id.clone()
                && let Some(job) = st.jobs.get(&active_id)
                && job.status == "running"
            {
                return Ok(json!({ "job": job.to_json(), "reused": true }));
            }

            let mut rows = Vec::new();
            let mut work = Vec::new();
            let mut skipped = 0usize;

            for acc in account_inputs {
                if acc.is_disabled {
                    skipped += 1;
                    rows.push(AccountJobRow {
                        account_id: acc.id,
                        status: "skipped".into(),
                        reason: Some("ACCOUNT_DISABLED".into()),
                        quota: None,
                        subscription: None,
                    });
                    continue;
                }
                if !acc.has_rt {
                    skipped += 1;
                    rows.push(AccountJobRow {
                        account_id: acc.id,
                        status: "skipped".into(),
                        reason: Some("ACCOUNT_LOGIN_REQUIRED".into()),
                        quota: None,
                        subscription: None,
                    });
                    continue;
                }
                if let Some(&last_ts) = st.last_refreshed_at.get(&acc.id)
                    && now.saturating_sub(last_ts) < PER_ACCOUNT_THROTTLE_MS
                {
                    skipped += 1;
                    rows.push(AccountJobRow {
                        account_id: acc.id,
                        status: "skipped".into(),
                        reason: Some("QUOTA_REFRESH_THROTTLED".into()),
                        quota: None,
                        subscription: None,
                    });
                    continue;
                }
                rows.push(AccountJobRow {
                    account_id: acc.id.clone(),
                    status: "queued".into(),
                    reason: None,
                    quota: None,
                    subscription: None,
                });
                work.push(WorkItem {
                    account_id: acc.id,
                    refresh_subscription: is_manual || acc.needs_sub_refresh,
                });
            }

            let job_id = new_quota_job_id();
            let total = rows.len();
            let immediate_done = work.is_empty();
            let job = QuotaBatchJob {
                id: job_id.clone(),
                status: if immediate_done {
                    "completed".into()
                } else {
                    "running".into()
                },
                trigger: trigger.to_string(),
                total,
                completed: skipped,
                updated: 0,
                missing: 0,
                failed: 0,
                skipped,
                started_at: now,
                finished_at: immediate_done.then_some(now),
                reason: None,
                results: rows,
            };
            let snap = job.to_json();
            st.jobs.insert(job_id.clone(), job);
            st.order.push_back(job_id.clone());
            let rx = if immediate_done {
                None
            } else {
                let (tx, rx) = tokio::sync::watch::channel(None);
                st.active_job_id = Some(job_id.clone());
                st.cancel_tx = Some(tx);
                Some(rx)
            };
            st.prune(now);
            (job_id, json!({ "job": snap, "reused": false }), work, rx)
        };

        if let Ok(mut telem) = telemetry_arc.lock() {
            telem.record_audit("quota.batch.started", &format!("{job_id} ({trigger})"));
        }

        let Some(rx) = cancel_rx else {
            if let Ok(mut telem) = telemetry_arc.lock() {
                telem.record_audit("quota.batch.completed", &format!("{job_id} (0 queued)"));
            }
            return Ok(response_json);
        };

        let mgr = self.clone();
        tokio::spawn(async move {
            mgr.run_batch(
                job_id,
                work_items,
                store_arc,
                accounts_arc,
                telemetry_arc,
                endpoints,
                env,
                rx,
            )
            .await;
        });

        Ok(response_json)
    }

    #[expect(clippy::too_many_arguments, reason = "internal batch runner")]
    async fn run_batch(
        self,
        job_id: String,
        work_items: Vec<WorkItem>,
        store_arc: Arc<Mutex<StateStore>>,
        accounts_arc: Arc<Mutex<AccountManager>>,
        telemetry_arc: Arc<Mutex<TelemetryStore>>,
        endpoints: UpstreamEndpoints,
        env: EnvSnapshot,
        mut cancel_rx: tokio::sync::watch::Receiver<Option<&'static str>>,
    ) {
        let sem = Arc::new(Semaphore::new(QUOTA_REFRESH_CONCURRENCY));
        let mut join_set: JoinSet<()> = JoinSet::new();
        for item in work_items {
            let sem_c = Arc::clone(&sem);
            let st_arc = Arc::clone(&self.state);
            let store_c = Arc::clone(&store_arc);
            let accts_c = Arc::clone(&accounts_arc);
            let ep_c = endpoints.clone();
            let env_c = env.clone();
            let jid = job_id.clone();
            let cancel_w = cancel_rx.clone();
            join_set.spawn(async move {
                let Ok(_permit) = sem_c.acquire_owned().await else {
                    return;
                };
                if cancel_w.borrow().is_some() || !is_job_running(&st_arc, &jid) {
                    return;
                }
                update_row_status(&st_arc, &jid, &item.account_id, "running", None);
                let mut sub_opt = None;
                if item.refresh_subscription {
                    if let Ok(sub) = fetch_account_subscription(
                        &store_c,
                        &accts_c,
                        &ep_c,
                        &env_c,
                        &item.account_id,
                    )
                    .await
                    {
                        sub_opt = Some(sub);
                    }
                    if cancel_w.borrow().is_some() || !is_job_running(&st_arc, &jid) {
                        return;
                    }
                }
                let probe_res =
                    probe_account_quota(&store_c, &accts_c, &ep_c, &env_c, &item.account_id).await;
                if cancel_w.borrow().is_some() || !is_job_running(&st_arc, &jid) {
                    return;
                }
                let (status, reason, saved_quota) = match probe_res {
                    Ok(raw_quota) => {
                        let fresh_ok = quota_has_fresh_pct(&raw_quota);
                        match persist_account_quota(&store_c, &accts_c, &item.account_id, raw_quota)
                        {
                            Ok(persisted) => {
                                if fresh_ok {
                                    ("updated", None, Some(persisted))
                                } else {
                                    (
                                        "missing",
                                        Some("QUOTA_DATA_MISSING".to_string()),
                                        Some(persisted),
                                    )
                                }
                            }
                            Err(e) => ("failed", Some(e.code), None),
                        }
                    }
                    Err(e) => ("failed", Some(e.code), None),
                };
                finish_row(
                    &st_arc,
                    &jid,
                    &item.account_id,
                    status,
                    reason,
                    saved_quota,
                    sub_opt,
                );
            });
        }

        let batch_fut = async { while join_set.join_next().await.is_some() {} };
        let abort_reason: Option<&'static str> = tokio::select! {
            () = batch_fut => None,
            () = tokio::time::sleep(QUOTA_BATCH_TIMEOUT) => {
                join_set.abort_all();
                Some("QUOTA_TIMEOUT")
            }
            _ = cancel_rx.changed() => {
                join_set.abort_all();
                *cancel_rx.borrow()
            }
        };

        let final_status = {
            let mut st = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if st.active_job_id.as_deref() == Some(job_id.as_str()) {
                st.active_job_id = None;
                st.cancel_tx = None;
            }
            if let Some(job) = st.jobs.get_mut(&job_id) {
                if let Some(reason) = abort_reason {
                    mark_job_aborted(job, reason);
                } else if job.status == "running" {
                    job.status = "completed".into();
                    job.finished_at = Some(now_ms());
                }
                job.status.clone()
            } else {
                "completed".into()
            }
        };
        if let Ok(mut telem) = telemetry_arc.lock() {
            telem.record_audit(
                &format!("quota.batch.{final_status}"),
                &format!("{job_id} ({})", abort_reason.unwrap_or("completed")),
            );
        }
    }
}

fn update_row_status(
    state: &Arc<Mutex<QuotaJobsState>>,
    job_id: &str,
    account_id: &str,
    status: &str,
    reason: Option<String>,
) {
    let mut st = state
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if let Some(job) = st.jobs.get_mut(job_id)
        && job.status == "running"
        && let Some(row) = job.results.iter_mut().find(|r| r.account_id == account_id)
    {
        row.status = status.to_string();
        row.reason = reason;
    }
}

fn is_job_running(state: &Arc<Mutex<QuotaJobsState>>, job_id: &str) -> bool {
    let st = state
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    !st.closed && st.jobs.get(job_id).is_some_and(|j| j.status == "running")
}

fn quota_has_fresh_pct(quota_val: &Value) -> bool {
    let ok = quota_val.get("status").and_then(Value::as_str) == Some("ok");
    if !ok {
        return false;
    }
    quota_val
        .get("usageRows")
        .and_then(Value::as_array)
        .is_some_and(|rows| {
            rows.iter().any(|r| {
                r.get("providerPercent")
                    .and_then(Value::as_f64)
                    .is_some_and(f64::is_finite)
            })
        })
        || quota_val
            .get("remainingPercent")
            .and_then(Value::as_f64)
            .is_some_and(f64::is_finite)
}

fn finish_row(
    state: &Arc<Mutex<QuotaJobsState>>,
    job_id: &str,
    account_id: &str,
    status: &str,
    reason: Option<String>,
    quota: Option<Value>,
    subscription: Option<Value>,
) {
    let now = now_ms();
    let mut st = state
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if status == "updated" || status == "missing" {
        st.last_refreshed_at.insert(account_id.to_string(), now);
    }
    if let Some(job) = st.jobs.get_mut(job_id)
        && job.status == "running"
        && let Some(row) = job.results.iter_mut().find(|r| r.account_id == account_id)
    {
        row.status = status.to_string();
        row.reason = reason;
        row.quota = quota;
        row.subscription = subscription;
        job.completed = job.completed.saturating_add(1);
        match status {
            "updated" => job.updated = job.updated.saturating_add(1),
            "missing" => job.missing = job.missing.saturating_add(1),
            "skipped" => job.skipped = job.skipped.saturating_add(1),
            _ => job.failed = job.failed.saturating_add(1),
        }
    }
}

fn mark_job_aborted(job: &mut QuotaBatchJob, reason: &'static str) {
    job.status = "cancelled".into();
    job.reason = Some(reason.to_string());
    job.finished_at = Some(now_ms());
    for row in &mut job.results {
        if matches!(row.status.as_str(), "queued" | "running") {
            row.status = "failed".into();
            row.reason = Some(reason.to_string());
            job.failed = job.failed.saturating_add(1);
            job.completed = job.completed.saturating_add(1);
        }
    }
}

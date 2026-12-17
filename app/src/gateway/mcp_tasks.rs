//! Persisted `0600` async MCP background task engine (`G-03`):
//! supports `gemini_task_start`, `gemini_task_status`, and `gemini_task_cancel` so long
//! reasoning turns survive short MCP client timeouts and stay inspectable across requests.

use std::collections::BTreeMap;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::Notify;
use tokio::task::AbortHandle;

use crate::gateway::environment::check_no_symlink_ancestors;
use crate::gateway::error::GatewayFault;
use crate::gateway::state::{now_ms, random_hex};
use crate::gateway::telemetry::now_iso;

const MAX_ACTIVE_TASKS: usize = 16;
const MAX_STORED_TASKS: usize = 128;
const TASK_TTL_MS: u64 = 7 * 24 * 3_600 * 1000;
const MAX_TASK_FILE_BYTES: u64 = 8 * 1024 * 1024;
pub const MAX_WAIT_SECONDS: u64 = 25;

/// Lifecycle state of an asynchronous MCP background task (`G-03`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskStatus {
    Running,
    Completed,
    Failed,
    Cancelled,
    Interrupted,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct McpTaskRecord {
    pub task_id: String,
    pub status: TaskStatus,
    pub model: String,
    pub thinking_level: u8,
    pub created_at: String,
    pub created_at_ms: u64,
    pub updated_at: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub completed_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub account_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub output: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error_code: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error_message: Option<String>,
    pub duration_ms: u64,
}

impl McpTaskRecord {
    #[must_use]
    pub fn to_public_json(&self) -> Value {
        json!({
            "taskId": self.task_id,
            "status": self.status,
            "model": self.model,
            "thinkingLevel": self.thinking_level,
            "createdAt": self.created_at,
            "updatedAt": self.updated_at,
            "completedAt": self.completed_at,
            "accountId": self.account_id,
            "output": self.output,
            "errorCode": self.error_code,
            "errorMessage": self.error_message,
            "durationMs": self.duration_ms,
        })
    }
}

#[derive(Default)]
struct TaskRegistry {
    records: BTreeMap<String, McpTaskRecord>,
    waiters: BTreeMap<String, Arc<Notify>>,
    aborts: BTreeMap<String, AbortHandle>,
}

pub struct McpTaskManager {
    dir: PathBuf,
    inner: Mutex<TaskRegistry>,
}

impl std::fmt::Debug for McpTaskManager {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("McpTaskManager")
            .field("dir", &self.dir)
            .finish_non_exhaustive()
    }
}

/// Validates task IDs strictly against `^[a-z0-9_-]{8,64}$` (CWE-22 path traversal guard).
#[must_use]
pub fn is_valid_task_id(raw: &str) -> bool {
    (8..=64).contains(&raw.len())
        && raw
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'-')
}

/// Redacts credential-like patterns from stored diagnostic text.
#[must_use]
pub fn redact_diagnostic(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for tok in text.split_whitespace() {
        if !out.is_empty() {
            out.push(' ');
        }
        let lower = tok.to_ascii_lowercase();
        if lower.starts_with("gsk_")
            || lower.starts_with("gskt1.")
            || lower.starts_with("ya29.")
            || lower.starts_with("1//")
            || lower.starts_with("bearer")
        {
            out.push_str("[REDACTED]");
        } else {
            out.push_str(tok);
        }
    }
    out
}

impl McpTaskManager {
    #[must_use]
    pub fn new(state_dir: &Path) -> Self {
        Self {
            dir: state_dir.join("mcp_tasks"),
            inner: Mutex::new(TaskRegistry::default()),
        }
    }

    pub fn reserve_task(
        &self,
        model: &str,
        thinking_level: u8,
    ) -> Result<(McpTaskRecord, Arc<Notify>), GatewayFault> {
        let mut reg = self.inner.lock()?;
        self.sweep_locked(&mut reg);
        let running_count = reg
            .records
            .values()
            .filter(|r| r.status == TaskStatus::Running)
            .count();
        if running_count >= MAX_ACTIVE_TASKS {
            return Err(GatewayFault::new("MCP_TASK_CAPACITY", 429));
        }
        let task_id = format!("task_{}", random_hex(12));
        let now_s = now_iso();
        let rec = McpTaskRecord {
            task_id: task_id.clone(),
            status: TaskStatus::Running,
            model: model.to_string(),
            thinking_level,
            created_at: now_s.clone(),
            created_at_ms: now_ms(),
            updated_at: now_s,
            completed_at: None,
            account_id: None,
            output: None,
            error_code: None,
            error_message: None,
            duration_ms: 0,
        };
        let notify = Arc::new(Notify::new());
        persist_task_record(&self.dir, &rec)?;
        reg.waiters.insert(task_id.clone(), Arc::clone(&notify));
        reg.records.insert(task_id, rec.clone());
        Ok((rec, notify))
    }

    pub fn attach_abort(&self, task_id: &str, abort: AbortHandle) {
        if let Ok(mut reg) = self.inner.lock() {
            if reg
                .records
                .get(task_id)
                .is_some_and(|r| r.status == TaskStatus::Running)
            {
                reg.aborts.insert(task_id.to_string(), abort);
            } else {
                abort.abort();
                if let Some(n) = reg.waiters.remove(task_id) {
                    n.notify_waiters();
                }
            }
        }
    }

    pub fn complete_task(
        &self,
        task_id: &str,
        account_id: Option<String>,
        output: String,
        duration_ms: u64,
    ) {
        if let Ok(mut reg) = self.inner.lock() {
            reg.aborts.remove(task_id);
            let waiter = reg.waiters.remove(task_id);
            if let Some(rec) = reg.records.get_mut(task_id)
                && rec.status == TaskStatus::Running
            {
                let ts = now_iso();
                rec.status = TaskStatus::Completed;
                rec.updated_at.clone_from(&ts);
                rec.completed_at = Some(ts);
                rec.account_id = account_id;
                rec.output = Some(output);
                rec.duration_ms = duration_ms;
                let _ = persist_task_record(&self.dir, rec);
            }
            if let Some(n) = waiter {
                n.notify_waiters();
            }
        }
    }

    pub fn fail_task(
        &self,
        task_id: &str,
        error_code: &str,
        error_message: &str,
        duration_ms: u64,
    ) {
        if let Ok(mut reg) = self.inner.lock() {
            reg.aborts.remove(task_id);
            let waiter = reg.waiters.remove(task_id);
            if let Some(rec) = reg.records.get_mut(task_id)
                && rec.status == TaskStatus::Running
            {
                let ts = now_iso();
                rec.status = TaskStatus::Failed;
                rec.updated_at.clone_from(&ts);
                rec.completed_at = Some(ts);
                rec.error_code = Some(error_code.to_string());
                rec.error_message = Some(redact_diagnostic(error_message));
                rec.duration_ms = duration_ms;
                let _ = persist_task_record(&self.dir, rec);
            }
            if let Some(n) = waiter {
                n.notify_waiters();
            }
        }
    }

    pub fn get_task_and_waiter(
        &self,
        task_id: &str,
    ) -> Result<(McpTaskRecord, Option<Arc<Notify>>), GatewayFault> {
        if !is_valid_task_id(task_id) {
            return Err(GatewayFault::bad_request("INVALID_TASK_ID"));
        }
        let mut reg = self.inner.lock()?;
        if let Some(rec) = reg.records.get(task_id) {
            let notify = reg.waiters.get(task_id).map(Arc::clone);
            return Ok((rec.clone(), notify));
        }
        // Reload persisted task from disk if created in an earlier gateway run.
        let mut disk_rec = load_task_record(&self.dir, task_id)?;
        if disk_rec.status == TaskStatus::Running {
            let ts = now_iso();
            disk_rec.status = TaskStatus::Interrupted;
            disk_rec.updated_at.clone_from(&ts);
            disk_rec.completed_at = Some(ts);
            disk_rec.error_code = Some("TASK_INTERRUPTED".into());
            let _ = persist_task_record(&self.dir, &disk_rec);
        }
        reg.records.insert(task_id.to_string(), disk_rec.clone());
        Ok((disk_rec, None))
    }

    /// Long-polls a task up to `wait_seconds` (clamped `0..=25`) using `Notify` (zero busy-wait).
    pub async fn wait_for_task(
        &self,
        task_id: &str,
        wait_seconds: u64,
    ) -> Result<McpTaskRecord, GatewayFault> {
        let clamped = wait_seconds.min(MAX_WAIT_SECONDS);
        let (rec, notify) = self.get_task_and_waiter(task_id)?;
        if clamped == 0 || rec.status != TaskStatus::Running {
            return Ok(rec);
        }
        if let Some(n) = notify {
            let waiter = n.notified();
            tokio::pin!(waiter);
            waiter.as_mut().enable();
            let (latest, _) = self.get_task_and_waiter(task_id)?;
            if latest.status != TaskStatus::Running {
                return Ok(latest);
            }
            let _ = tokio::time::timeout(Duration::from_secs(clamped), waiter).await;
        }
        Ok(self.get_task_and_waiter(task_id)?.0)
    }

    pub fn cancel_task(&self, task_id: &str) -> Result<McpTaskRecord, GatewayFault> {
        if !is_valid_task_id(task_id) {
            return Err(GatewayFault::bad_request("INVALID_TASK_ID"));
        }
        let mut reg = self.inner.lock()?;
        if !reg.records.contains_key(task_id) {
            let disk_rec = load_task_record(&self.dir, task_id)?;
            reg.records.insert(task_id.to_string(), disk_rec);
        }
        if let Some(abort) = reg.aborts.remove(task_id) {
            abort.abort();
        }
        if let Some(waiter) = reg.waiters.remove(task_id) {
            waiter.notify_waiters();
        }
        let rec = reg
            .records
            .get_mut(task_id)
            .ok_or_else(|| GatewayFault::new("TASK_NOT_FOUND", 404))?;
        if rec.status == TaskStatus::Running {
            let ts = now_iso();
            rec.status = TaskStatus::Cancelled;
            rec.updated_at.clone_from(&ts);
            rec.completed_at = Some(ts);
            rec.error_code = Some("TASK_CANCELLED".into());
            let _ = persist_task_record(&self.dir, rec);
        }
        Ok(rec.clone())
    }

    pub fn abort_all(&self) {
        let mut reg = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let aborts = std::mem::take(&mut reg.aborts);
        for (_, abort) in aborts {
            abort.abort();
        }
        let waiters = std::mem::take(&mut reg.waiters);
        for (id, waiter) in waiters {
            waiter.notify_waiters();
            if let Some(rec) = reg.records.get_mut(&id)
                && rec.status == TaskStatus::Running
            {
                let ts = now_iso();
                rec.status = TaskStatus::Interrupted;
                rec.updated_at.clone_from(&ts);
                rec.completed_at = Some(ts);
                rec.error_code = Some("SHUTTING_DOWN".into());
                let _ = persist_task_record(&self.dir, rec);
            }
        }
    }

    fn sweep_locked(&self, reg: &mut TaskRegistry) {
        let cutoff = now_ms().saturating_sub(TASK_TTL_MS);
        let expired: Vec<String> = reg
            .records
            .iter()
            .filter(|(_, r)| r.status != TaskStatus::Running && r.created_at_ms < cutoff)
            .map(|(k, _)| k.clone())
            .collect();
        for id in expired {
            reg.records.remove(&id);
            let _ = fs::remove_file(self.dir.join(format!("{id}.json")));
        }
        while reg.records.len() >= MAX_STORED_TASKS {
            let Some(oldest) = reg
                .records
                .iter()
                .filter(|(_, r)| r.status != TaskStatus::Running)
                .min_by_key(|(_, r)| r.created_at_ms)
                .map(|(k, _)| k.clone())
            else {
                break;
            };
            reg.records.remove(&oldest);
            let _ = fs::remove_file(self.dir.join(format!("{oldest}.json")));
        }
        // Also prune expired disk records accumulated from previous runs.
        if let Ok(entries) = fs::read_dir(&self.dir) {
            for entry in entries.flatten() {
                let path = entry.path();
                if path.extension().and_then(|e| e.to_str()) != Some("json") {
                    continue;
                }
                let Some(stem) = path.file_stem().and_then(|s| s.to_str()) else {
                    continue;
                };
                if reg.records.contains_key(stem) || !is_valid_task_id(stem) {
                    continue;
                }
                if let Ok(rec) = load_task_record(&self.dir, stem)
                    && rec.created_at_ms < cutoff
                {
                    let _ = fs::remove_file(&path);
                }
            }
        }
    }
}

impl Drop for McpTaskManager {
    fn drop(&mut self) {
        self.abort_all();
    }
}

fn ensure_tasks_dir(dir: &Path) -> Result<PathBuf, GatewayFault> {
    let clean = check_no_symlink_ancestors(dir, "UNSAFE_STATE_PATH")?;
    match fs::symlink_metadata(&clean) {
        Ok(meta) => {
            if meta.file_type().is_symlink() || !meta.is_dir() {
                return Err(GatewayFault::new("UNSAFE_STATE_PATH", 503));
            }
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            fs::create_dir_all(&clean).map_err(|_| GatewayFault::new("UNSAFE_STATE_PATH", 503))?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                fs::set_permissions(&clean, fs::Permissions::from_mode(0o700))
                    .map_err(|_| GatewayFault::new("UNSAFE_STATE_PERMISSIONS", 503))?;
            }
        }
        Err(_) => return Err(GatewayFault::new("UNSAFE_STATE_PATH", 503)),
    }
    Ok(clean)
}

fn persist_task_record(dir: &Path, rec: &McpTaskRecord) -> Result<(), GatewayFault> {
    let clean_dir = ensure_tasks_dir(dir)?;
    let target = clean_dir.join(format!("{}.json", rec.task_id));
    if let Ok(meta) = fs::symlink_metadata(&target)
        && (meta.file_type().is_symlink() || !meta.is_file())
    {
        return Err(GatewayFault::new("UNSAFE_STATE_PATH", 503));
    }
    let tmp = clean_dir.join(format!(".{}-{}.tmp", rec.task_id, random_hex(6)));
    let payload =
        serde_json::to_string_pretty(rec).map_err(|_| GatewayFault::new("INTERNAL_ERROR", 500))?;
    let mut opts = OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let mut f = opts
        .open(&tmp)
        .map_err(|_| GatewayFault::new("INTERNAL_ERROR", 500))?;
    f.write_all(payload.as_bytes())
        .and_then(|()| f.sync_all())
        .map_err(|_| {
            let _ = fs::remove_file(&tmp);
            GatewayFault::new("INTERNAL_ERROR", 500)
        })?;
    drop(f);
    fs::rename(&tmp, &target).map_err(|_| {
        let _ = fs::remove_file(&tmp);
        GatewayFault::new("INTERNAL_ERROR", 500)
    })
}

fn load_task_record(dir: &Path, task_id: &str) -> Result<McpTaskRecord, GatewayFault> {
    let clean_dir = check_no_symlink_ancestors(dir, "UNSAFE_STATE_PATH")?;
    let path = clean_dir.join(format!("{task_id}.json"));
    let meta = fs::symlink_metadata(&path).map_err(|err| {
        if err.kind() == std::io::ErrorKind::NotFound {
            GatewayFault::new("TASK_NOT_FOUND", 404)
        } else {
            GatewayFault::new("UNSAFE_STATE_PATH", 503)
        }
    })?;
    if meta.file_type().is_symlink() || !meta.is_file() || meta.len() > MAX_TASK_FILE_BYTES {
        return Err(GatewayFault::new("UNSAFE_STATE_PATH", 503));
    }
    let text =
        fs::read_to_string(&path).map_err(|_| GatewayFault::new("INVALID_TASK_RECORD", 500))?;
    serde_json::from_str(&text).map_err(|_| GatewayFault::new("INVALID_TASK_RECORD", 500))
}

/// MCP `tools/list` definitions for persisted async background tasks (`G-03`).
#[must_use]
pub(crate) fn async_task_tool_definitions() -> Vec<Value> {
    vec![
        json!({
            "name": "gemini_task_start",
            "description": "Start a long-running asynchronous Gemini reasoning task persisted on disk. Returns taskId immediately (or waits up to wait_seconds <= 25 for fast completion).",
            "inputSchema": {
                "type": "object",
                "additionalProperties": false,
                "required": ["prompt"],
                "properties": {
                    "prompt": { "type": "string", "description": "Prompt to execute asynchronously." },
                    "system": { "type": "string", "description": "Optional system instructions." },
                    "model": {
                        "type": "string",
                        "enum": ["gemini-neon", "gemini-carbon", "gemini-hydrogen", "gemini-flash-lite"],
                        "description": "Target Gemini model (default: gemini-neon)."
                    },
                    "thinking_level": {
                        "oneOf": [
                            { "type": "integer", "minimum": 0, "maximum": 2 },
                            { "type": "string", "enum": ["off", "none", "minimal", "low", "medium", "high", "xhigh"] }
                        ]
                    },
                    "native_search": { "type": "boolean", "description": "Enable Google Search grounding (gemini-neon or gemini-hydrogen)." },
                    "wait_seconds": { "type": "integer", "minimum": 0, "maximum": 25, "description": "Optional initial long-poll wait in seconds (0..=25, default 0)." }
                }
            }
        }),
        json!({
            "name": "gemini_task_status",
            "description": "Check status or retrieve the final output of an asynchronous Gemini task created by gemini_task_start.",
            "inputSchema": {
                "type": "object",
                "additionalProperties": false,
                "required": ["task_id"],
                "properties": {
                    "task_id": { "type": "string", "description": "Task ID returned by gemini_task_start." },
                    "wait_seconds": { "type": "integer", "minimum": 0, "maximum": 25, "description": "Optional long-poll wait in seconds (0..=25, default 0)." }
                }
            }
        }),
        json!({
            "name": "gemini_task_cancel",
            "description": "Cancel a running asynchronous Gemini task and mark its persisted record cancelled.",
            "inputSchema": {
                "type": "object",
                "additionalProperties": false,
                "required": ["task_id"],
                "properties": {
                    "task_id": { "type": "string", "description": "Task ID returned by gemini_task_start." }
                }
            }
        }),
    ]
}

impl crate::gateway::http::GatewayApp {
    pub(crate) async fn execute_mcp_task_tool(
        &self,
        tool_name: &str,
        args: &Value,
        max_prompt_bytes: usize,
        thinking: crate::openai::thinking::ThinkingPolicy,
        grant: &crate::gateway::api_auth::ApiGrant,
    ) -> crate::gateway::mcp::McpToolOutcome {
        use std::sync::atomic::Ordering;
        use std::time::Instant;

        use crate::gateway::mcp::McpToolOutcome;
        use crate::gateway::provider::execute_chat_turn;
        use crate::gateway::telemetry::{ModelInFlightGuard, RequestSample};
        use crate::openai::contract::normalize_chat_request_with_policy;
        use crate::openai::models::reasoning_effort_level;
        use crate::openai::thinking::model_carries_thinking_control;

        let Some(ao) = args.as_object() else {
            return McpToolOutcome::InvalidParams(
                "Invalid params: `arguments` must be an object".into(),
            );
        };
        let check_keys = |allowed: &[&str]| -> Result<(), McpToolOutcome> {
            if ao.keys().any(|k| !allowed.contains(&k.as_str())) {
                return Err(McpToolOutcome::InvalidParams(
                    "Invalid params: unexpected tool argument".into(),
                ));
            }
            Ok(())
        };
        let opt_str = |key: &str| -> Result<Option<&str>, McpToolOutcome> {
            match ao.get(key) {
                None => Ok(None),
                Some(Value::String(s)) => Ok(Some(s.as_str())),
                Some(_) => Err(McpToolOutcome::InvalidParams(format!(
                    "Invalid params: `{key}` must be a string"
                ))),
            }
        };
        let opt_wait = || -> Result<u64, McpToolOutcome> {
            match ao.get("wait_seconds") {
                None => Ok(0),
                Some(Value::Number(n)) => {
                    n.as_u64()
                        .filter(|&v| v <= MAX_WAIT_SECONDS)
                        .ok_or_else(|| {
                            McpToolOutcome::InvalidParams(
                                "Invalid params: `wait_seconds` must be 0..=25".into(),
                            )
                        })
                }
                Some(_) => Err(McpToolOutcome::InvalidParams(
                    "Invalid params: `wait_seconds` must be an integer 0..=25".into(),
                )),
            }
        };

        match tool_name {
            "gemini_task_start" => {
                if let Err(e) = check_keys(&[
                    "prompt",
                    "system",
                    "model",
                    "thinking_level",
                    "native_search",
                    "wait_seconds",
                ]) {
                    return e;
                }
                let prompt = match opt_str("prompt") {
                    Ok(Some(s)) if !s.trim().is_empty() => s.trim(),
                    Ok(_) => {
                        return McpToolOutcome::InvalidParams(
                            "Invalid params: `prompt` must be a non-empty string".into(),
                        );
                    }
                    Err(e) => return e,
                };
                let system = match opt_str("system") {
                    Ok(v) => v.filter(|s| !s.trim().is_empty()),
                    Err(e) => return e,
                };
                if max_prompt_bytes > 0
                    && prompt.len().saturating_add(system.map_or(0, str::len)) > max_prompt_bytes
                {
                    return McpToolOutcome::ExecutionError(GatewayFault::new(
                        "PROMPT_TOO_LARGE",
                        413,
                    ));
                }
                let model = match opt_str("model") {
                    Ok(v) => v.unwrap_or("gemini-neon"),
                    Err(e) => return e,
                };
                let thinking_level = match ao.get("thinking_level") {
                    None if model_carries_thinking_control(model) => 2u8,
                    None => thinking.uncontrolled_level(2),
                    Some(Value::Number(n)) => match n
                        .as_u64()
                        .and_then(|v| u8::try_from(v).ok())
                        .filter(|&v| v <= 2)
                    {
                        Some(v) => v,
                        None => {
                            return McpToolOutcome::InvalidParams(
                                "Invalid params: `thinking_level` must be 0..=2".into(),
                            );
                        }
                    },
                    Some(Value::String(s)) => match s.as_str() {
                        "off" => 0,
                        other => match reasoning_effort_level(other) {
                            Some(v) => v,
                            None => {
                                return McpToolOutcome::InvalidParams(
                                    "Invalid params: unsupported `thinking_level`".into(),
                                );
                            }
                        },
                    },
                    Some(_) => {
                        return McpToolOutcome::InvalidParams(
                            "Invalid params: invalid `thinking_level`".into(),
                        );
                    }
                };
                let native_search = match ao.get("native_search") {
                    None => false,
                    Some(Value::Bool(b)) => *b,
                    Some(_) => {
                        return McpToolOutcome::InvalidParams(
                            "Invalid params: `native_search` must be a boolean".into(),
                        );
                    }
                };
                let wait_secs = match opt_wait() {
                    Ok(v) => v,
                    Err(e) => return e,
                };

                let mut msgs = Vec::new();
                if let Some(sys) = system {
                    msgs.push(json!({ "role": "system", "content": sys }));
                }
                msgs.push(json!({ "role": "user", "content": prompt }));
                let chat_body = json!({
                    "model": model,
                    "thinking_level": thinking_level,
                    "native_search": native_search,
                    "messages": msgs
                });
                let norm = match normalize_chat_request_with_policy(&chat_body, thinking) {
                    Ok(n) => n,
                    Err(e) => {
                        return McpToolOutcome::InvalidParams(format!(
                            "Invalid params: {}",
                            e.code
                        ));
                    }
                };
                if let Err(e) = grant.check_model(norm.model.id) {
                    return McpToolOutcome::Refused(e);
                }

                let (rec, notify) = match self
                    .mcp_tasks
                    .reserve_task(norm.model.id, norm.thinking_level)
                {
                    Ok(v) => v,
                    Err(e) if e.http_status() == 500 && e.code == "INTERNAL_ERROR" => {
                        return McpToolOutcome::InternalFault(e);
                    }
                    Err(e) => return McpToolOutcome::ExecutionError(e),
                };

                let task_id = rec.task_id.clone();
                let tasks_arc = Arc::clone(&self.mcp_tasks);
                let store_arc = Arc::clone(&self.store);
                let accounts_arc = Arc::clone(&self.accounts);
                let telemetry_arc = Arc::clone(&self.telemetry);
                let total_errors = Arc::clone(&self.metrics.total_errors);
                let metrics_active = Arc::clone(&self.metrics.active);
                let metrics_notify = Arc::clone(&self.metrics.slot_freed);
                let pool = grant.pool(&self.pool);
                let endpoints = self.endpoints.clone();
                let env = self.env.clone();
                let task_id_bg = task_id.clone();
                let notify_bg = Arc::clone(&notify);

                let handle = tokio::spawn(async move {
                    let started = Instant::now();
                    // Acquire shared admission slot inside background task under configured settings.
                    let settings = match store_arc.lock() {
                        Ok(s) => s.settings(),
                        Err(err) => {
                            let f = GatewayFault::from(err);
                            tasks_arc.fail_task(&task_id_bg, &f.code, &f.to_string(), 0);
                            return;
                        }
                    };
                    let max_c = settings.max_concurrent.max(1);
                    let taken = loop {
                        let cur = metrics_active.load(Ordering::Acquire);
                        if cur >= max_c {
                            break false;
                        }
                        if metrics_active
                            .compare_exchange_weak(
                                cur,
                                cur + 1,
                                Ordering::AcqRel,
                                Ordering::Acquire,
                            )
                            .is_ok()
                        {
                            break true;
                        }
                    };
                    if !taken {
                        tasks_arc.fail_task(
                            &task_id_bg,
                            "MAX_CONCURRENT_REQUESTS",
                            "MAX_CONCURRENT_REQUESTS",
                            0,
                        );
                        return;
                    }
                    let _slot = crate::gateway::streaming::OwnedActiveGuard::new(
                        metrics_active,
                        metrics_notify,
                    );
                    let _model_flight =
                        ModelInFlightGuard::enter(Arc::clone(&telemetry_arc), norm.model.id, None);
                    match execute_chat_turn(
                        &store_arc,
                        &accounts_arc,
                        Some(&telemetry_arc),
                        &pool,
                        &endpoints,
                        &env,
                        &chat_body,
                        &norm,
                        None,
                    )
                    .await
                    {
                        Ok(out) => {
                            let ms =
                                u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
                            if let Ok(mut telem) = telemetry_arc.lock() {
                                for (from_id, to_id, reason) in &out.failover_events {
                                    telem.record_failover(from_id, to_id, reason, &out.request_id);
                                }
                                telem.record_request_with_metrics(
                                    RequestSample {
                                        id: out.request_id,
                                        at: now_iso(),
                                        path: "/mcp".into(),
                                        model: norm.model.id.into(),
                                        account_id: Some(out.account_id.clone()),
                                        status: 200,
                                        duration_ms: ms,
                                        error_code: None,
                                    },
                                    out.turn.output_bytes(),
                                    u64::try_from(out.attempts.saturating_sub(1))
                                        .unwrap_or(u64::MAX),
                                );
                            }
                            tasks_arc.complete_task(
                                &task_id_bg,
                                Some(out.account_id),
                                out.turn.content,
                                ms,
                            );
                        }
                        Err(e) => {
                            total_errors.fetch_add(1, Ordering::Relaxed);
                            let ms =
                                u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
                            if let Ok(mut telem) = telemetry_arc.lock() {
                                for (from_id, to_id, reason) in &e.failover_events {
                                    telem.record_failover(from_id, to_id, reason, &e.request_id);
                                }
                                telem.record_request_with_metrics(
                                    RequestSample {
                                        id: e.request_id,
                                        at: now_iso(),
                                        path: "/mcp".into(),
                                        model: norm.model.id.into(),
                                        account_id: None,
                                        status: e.fault.http_status(),
                                        duration_ms: ms,
                                        error_code: Some(e.fault.code.clone()),
                                    },
                                    0,
                                    u64::try_from(e.attempts.saturating_sub(1)).unwrap_or(u64::MAX),
                                );
                            }
                            tasks_arc.fail_task(
                                &task_id_bg,
                                &e.fault.code,
                                &e.fault.to_string(),
                                ms,
                            );
                        }
                    }
                    notify_bg.notify_waiters();
                });

                self.mcp_tasks.attach_abort(&task_id, handle.abort_handle());
                let final_rec = match self.mcp_tasks.wait_for_task(&task_id, wait_secs).await {
                    Ok(r) => r,
                    Err(e) => return McpToolOutcome::ExecutionError(e),
                };
                let text = serde_json::to_string_pretty(&final_rec.to_public_json())
                    .unwrap_or_else(|_| "{}".into());
                McpToolOutcome::Ok(json!({ "content": [{ "type": "text", "text": text }] }))
            }
            "gemini_task_status" => {
                if let Err(e) = check_keys(&["task_id", "wait_seconds"]) {
                    return e;
                }
                let task_id = match opt_str("task_id") {
                    Ok(Some(s)) if is_valid_task_id(s) => s,
                    _ => {
                        return McpToolOutcome::InvalidParams(
                            "Invalid params: valid `task_id` is required".into(),
                        );
                    }
                };
                let wait_secs = match opt_wait() {
                    Ok(v) => v,
                    Err(e) => return e,
                };
                match self.mcp_tasks.wait_for_task(task_id, wait_secs).await {
                    Ok(rec) => {
                        let text = serde_json::to_string_pretty(&rec.to_public_json())
                            .unwrap_or_else(|_| "{}".into());
                        McpToolOutcome::Ok(json!({ "content": [{ "type": "text", "text": text }] }))
                    }
                    Err(e) if e.http_status() == 500 && e.code == "INTERNAL_ERROR" => {
                        McpToolOutcome::InternalFault(e)
                    }
                    Err(e) => McpToolOutcome::ExecutionError(e),
                }
            }
            "gemini_task_cancel" => {
                if let Err(e) = check_keys(&["task_id"]) {
                    return e;
                }
                let task_id = match opt_str("task_id") {
                    Ok(Some(s)) if is_valid_task_id(s) => s,
                    _ => {
                        return McpToolOutcome::InvalidParams(
                            "Invalid params: valid `task_id` is required".into(),
                        );
                    }
                };
                match self.mcp_tasks.cancel_task(task_id) {
                    Ok(rec) => {
                        let text = serde_json::to_string_pretty(&rec.to_public_json())
                            .unwrap_or_else(|_| "{}".into());
                        McpToolOutcome::Ok(json!({ "content": [{ "type": "text", "text": text }] }))
                    }
                    Err(e) if e.http_status() == 500 && e.code == "INTERNAL_ERROR" => {
                        McpToolOutcome::InternalFault(e)
                    }
                    Err(e) => McpToolOutcome::ExecutionError(e),
                }
            }
            _ => McpToolOutcome::ExecutionError(GatewayFault::bad_request("UNKNOWN_TOOL")),
        }
    }
}

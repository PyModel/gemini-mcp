//! MCP `gemini_task_start`, `gemini_task_status` and `gemini_task_cancel` tool execution over the
//! persisted [`McpTaskManager`](crate::gateway::mcp_tasks::McpTaskManager) (`G-03`).

use std::sync::Arc;

use serde_json::{Value, json};

use crate::gateway::error::GatewayFault;
use crate::gateway::mcp_tasks::{MAX_WAIT_SECONDS, is_valid_task_id};
use crate::gateway::state::TokenTally;
use crate::gateway::telemetry::now_iso;

struct CancelTaskOnDrop {
    tasks: Arc<crate::gateway::mcp_tasks::McpTaskManager>,
    task_id: Option<String>,
    owner: String,
}

impl CancelTaskOnDrop {
    fn disarm(&mut self) {
        self.task_id = None;
    }
}

impl Drop for CancelTaskOnDrop {
    fn drop(&mut self) {
        if let Some(id) = self.task_id.take() {
            let _ = self.tasks.cancel_task(&id, &self.owner);
        }
    }
}

impl crate::gateway::http::GatewayApp {
    pub(crate) async fn execute_mcp_task_tool(
        &self,
        tool_name: &str,
        args: &Value,
        max_prompt_bytes: usize,
        thinking: crate::openai::thinking::ThinkingPolicy,
        grant: &crate::gateway::api_auth::ApiGrant,
        session_group: Option<String>,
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
                    None => Value::Bool(false),
                    Some(Value::Bool(b)) => Value::Bool(*b),
                    Some(Value::String(s)) if s == "auto" => Value::String("auto".into()),
                    Some(_) => {
                        return McpToolOutcome::InvalidParams(
                            "Invalid params: `native_search` must be a boolean or \"auto\"".into(),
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

                let (rec, notify) = match self.mcp_tasks.reserve_task(
                    norm.model.id,
                    norm.thinking_level,
                    grant.owner(),
                ) {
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
                let admission = self.metrics.admission.clone();
                let pool = grant.pool(&self.pool);
                let credit = grant.usage_credit();
                let endpoints = self.endpoints.clone();
                let env = self.env.clone();
                let task_id_bg = task_id.clone();
                let notify_bg = Arc::clone(&notify);
                let owner = grant.owner().to_string();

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
                    let _slot = match admission.try_acquire_now_grouped(
                        &owner,
                        session_group.as_deref(),
                        max_c,
                        settings.max_concurrent_per_session,
                    ) {
                        Ok(slot) => slot,
                        Err(e) => {
                            tasks_arc.fail_task(&task_id_bg, &e.code, &e.to_string(), 0);
                            return;
                        }
                    };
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
                            let tokens = TokenTally::turn(&out.turn);
                            let est_cost = store_arc.lock().ok().and_then(|s| {
                                s.runtime_token_prices.estimate_one(norm.model.id, tokens)
                            });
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
                                        input_tokens: Some(tokens.input),
                                        output_tokens: Some(tokens.output),
                                        estimated_cost_usd: est_cost,
                                        key_id: credit.key_id().map(Box::from),
                                        ..Default::default()
                                    },
                                    out.turn.output_bytes(),
                                    u64::try_from(out.attempts.saturating_sub(1))
                                        .unwrap_or(u64::MAX),
                                );
                            }
                            credit.record(&store_arc, norm.model.id, tokens);
                            tasks_arc.complete_task(
                                &task_id_bg,
                                Some(out.account_id),
                                out.turn.content,
                                out.turn.native_search,
                                ms,
                            );
                        }
                        Err(e) => {
                            total_errors.fetch_add(1, Ordering::Relaxed);
                            let ms =
                                u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
                            if let Ok(mut telem) = telemetry_arc.lock() {
                                for (from_id, to_id, reason) in e.failover_events() {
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
                                        key_id: credit.key_id().map(Box::from),
                                        ..Default::default()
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
                let mut cancel_on_drop = CancelTaskOnDrop {
                    tasks: Arc::clone(&self.mcp_tasks),
                    task_id: Some(task_id.clone()),
                    owner: grant.owner().to_string(),
                };
                let final_rec = match self
                    .mcp_tasks
                    .wait_for_task(&task_id, grant.owner(), wait_secs)
                    .await
                {
                    Ok(r) => {
                        cancel_on_drop.disarm();
                        r
                    }
                    Err(e) => return McpToolOutcome::ExecutionError(e),
                };
                let pub_json = final_rec.to_public_json();
                let text = serde_json::to_string_pretty(&pub_json).unwrap_or_else(|_| "{}".into());
                McpToolOutcome::Ok(json!({
                    "content": [{ "type": "text", "text": text }],
                    "structuredContent": pub_json,
                }))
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
                match self
                    .mcp_tasks
                    .wait_for_task(task_id, grant.owner(), wait_secs)
                    .await
                {
                    Ok(rec) => {
                        let pub_json = rec.to_public_json();
                        let text =
                            serde_json::to_string_pretty(&pub_json).unwrap_or_else(|_| "{}".into());
                        McpToolOutcome::Ok(json!({
                            "content": [{ "type": "text", "text": text }],
                            "structuredContent": pub_json,
                        }))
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
                match self.mcp_tasks.cancel_task(task_id, grant.owner()) {
                    Ok(rec) => {
                        let pub_json = rec.to_public_json();
                        let text =
                            serde_json::to_string_pretty(&pub_json).unwrap_or_else(|_| "{}".into());
                        McpToolOutcome::Ok(json!({
                            "content": [{ "type": "text", "text": text }],
                            "structuredContent": pub_json,
                        }))
                    }
                    Err(e) if e.http_status() == 500 && e.code == "INTERNAL_ERROR" => {
                        McpToolOutcome::InternalFault(e)
                    }
                    Err(e) => McpToolOutcome::ExecutionError(e),
                }
            }
            _ => McpToolOutcome::InvalidParams(format!("Unknown tool: {tool_name}")),
        }
    }
}

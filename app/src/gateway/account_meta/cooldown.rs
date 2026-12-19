use std::sync::Mutex;

use serde_json::{Map, Value, json};

use crate::gateway::accounts::{
    AccountManager, clear_failure_state, persist_account_edit, require_account,
};
use crate::gateway::error::GatewayFault;
use crate::gateway::state::{StateStore, now_ms};
use crate::gateway::telemetry::now_iso;

pub(crate) fn credential_generation_is_live(
    accounts_mu: &Mutex<AccountManager>,
    account_id: &str,
    expected_generation: u64,
) -> bool {
    accounts_mu
        .lock()
        .is_ok_and(|accounts| accounts.credential_generation(account_id) == expected_generation)
}

pub(crate) fn record_account_turn_failure(
    store_mu: &Mutex<StateStore>,
    accounts_mu: &Mutex<AccountManager>,
    account_id: &str,
    fault: &GatewayFault,
) {
    record_account_turn_failure_opt_model(store_mu, accounts_mu, account_id, None, None, fault);
}

pub(crate) fn record_account_turn_failure_for_model(
    store_mu: &Mutex<StateStore>,
    accounts_mu: &Mutex<AccountManager>,
    account_id: &str,
    model_id: &str,
    credential_generation: u64,
    fault: &GatewayFault,
) {
    record_account_turn_failure_opt_model(
        store_mu,
        accounts_mu,
        account_id,
        Some(model_id),
        Some(credential_generation),
        fault,
    );
}

fn record_account_turn_failure_opt_model(
    store_mu: &Mutex<StateStore>,
    accounts_mu: &Mutex<AccountManager>,
    account_id: &str,
    model_id: Option<&str>,
    expected_generation: Option<u64>,
    fault: &GatewayFault,
) {
    let persist = || -> Result<(), GatewayFault> {
        let mut store = store_mu.lock()?;
        let mut acct_mgr = accounts_mu.lock()?;
        if let Err(err) = acct_mgr.flush_rotated_refresh_token(&mut store, account_id) {
            eprintln!("account.rotation_persist_failed {}", err.code);
        }
        if fault.code == "OAUTH_TOKEN_REVOKED" {
            acct_mgr.mark_account_auth_error(&mut store, account_id, "OAUTH_TOKEN_REVOKED");
            return Ok(());
        }
        if let Some(generation) = expected_generation {
            acct_mgr.record_account_failure_for_generation(
                &mut store, account_id, model_id, generation, fault,
            )?;
        } else {
            acct_mgr.record_account_failure_for_model(&mut store, account_id, model_id, fault)?;
        }
        if fault.code == "MODEL_DOWNGRADE_REJECTED"
            && let Some(mid) = model_id
        {
            if let Some(generation) = expected_generation {
                acct_mgr.record_model_downgrade_for_generation(
                    &mut store, account_id, mid, generation,
                )?;
            } else {
                acct_mgr.record_model_downgrade(&mut store, account_id, mid)?;
            }
        }
        Ok(())
    };
    if let Err(err) = persist() {
        eprintln!("account.cooldown_persist_failed {}", err.code);
    }
}

fn set_model_cooldown_ms(acc: &mut Map<String, Value>, model_id: &str, until_ms: u64) {
    let states = acc
        .entry("modelStates")
        .or_insert_with(|| Value::Object(Map::new()));
    if let Some(ms) = states.as_object_mut() {
        let entry = ms
            .entry(model_id.to_string())
            .or_insert_with(|| Value::Object(Map::new()));
        if let Some(obj) = entry.as_object_mut() {
            let prev = obj
                .get("cooldownUntil")
                .and_then(Value::as_u64)
                .unwrap_or(0);
            obj.insert("cooldownUntil".into(), Value::from(prev.max(until_ms)));
        }
    }
}

impl AccountManager {
    /// Persists bounded cooldown / failure metadata on transient quota, upstream, or auth faults (`G-05`).
    pub fn record_account_failure(
        &self,
        store: &mut StateStore,
        id: &str,
        fault: &GatewayFault,
    ) -> Result<(), GatewayFault> {
        self.record_account_failure_for_model(store, id, None, fault)
    }

    /// Model-aware failure recording: feature-specific refill waits extend only the model's
    /// stored cooldown, while the account-wide timer keeps unscoped evidence and backoff.
    pub fn record_account_failure_for_model(
        &self,
        store: &mut StateStore,
        id: &str,
        model_id: Option<&str>,
        fault: &GatewayFault,
    ) -> Result<(), GatewayFault> {
        self.record_account_failure_inner(store, id, model_id, None, fault)
    }

    /// Generation-bound failure recording: stale credentials still record base backoff and
    /// metadata, but cannot add refill-derived account or model cooldown deadlines.
    pub(crate) fn record_account_failure_for_generation(
        &self,
        store: &mut StateStore,
        id: &str,
        model_id: Option<&str>,
        expected_generation: u64,
        fault: &GatewayFault,
    ) -> Result<(), GatewayFault> {
        self.record_account_failure_inner(store, id, model_id, Some(expected_generation), fault)
    }

    fn record_account_failure_inner(
        &self,
        store: &mut StateStore,
        id: &str,
        model_id: Option<&str>,
        expected_generation: Option<u64>,
        fault: &GatewayFault,
    ) -> Result<(), GatewayFault> {
        let generation_live = expected_generation
            .is_none_or(|generation| self.credential_generation(id) == generation);
        let is_quota = matches!(
            fault.code.as_str(),
            "NATIVE_QUOTA_EXHAUSTED" | "NATIVE_QUOTA_INSUFFICIENT"
        );
        let is_auth = fault.code == "NATIVE_PERMISSION_OR_AUTH";
        let is_terms = fault.code == "NATIVE_TERMS_REQUIRED";
        let is_transient = fault.code == "NATIVE_UPSTREAM_UNAVAILABLE";
        if !is_quota && !is_auth && !is_terms && !is_transient {
            return Ok(());
        }
        let feature_mode = model_id.and_then(|mid| {
            crate::openai::models::lookup_native_model(mid).map(|s| s.mode_category)
        });
        let now = now_ms();
        persist_account_edit(store, id, |acc| {
            let prev_fails = acc.get("failCount").and_then(Value::as_u64).unwrap_or(0);
            let next_fails = prev_fails.saturating_add(1);
            acc.insert("failCount".into(), Value::from(next_fails));
            let err_msg = fault.to_string();
            let mut last_err = json!({
                "code": fault.code,
                "status": fault.http_status(),
                "at": now_iso(),
            });
            if is_terms {
                let evidence = json!({
                    "operation": "accept",
                    "upstreamHttpStatus": 200,
                    "grpcStatus": 9,
                    "upstreamMessage": err_msg,
                });
                if let Some(obj) = last_err.as_object_mut() {
                    obj.insert("nativeEvidence".into(), evidence.clone());
                }
                acc.insert(
                    "terms".into(),
                    json!({
                        "status": "error",
                        "accepted": false,
                        "message": err_msg,
                        "evidence": evidence,
                        "updatedAt": now_iso(),
                    }),
                );
            }
            acc.insert("lastError".into(), last_err);
            if is_auth {
                acc.insert("status".into(), Value::String("auth_error".into()));
                acc.remove("cooldownUntil");
            } else if is_terms {
                acc.insert(
                    "cooldownUntil".into(),
                    Value::from(now.saturating_add(300_000)),
                );
            } else {
                let quota_snapshot = generation_live.then(|| acc.get("quota")).flatten();
                let (wait_ms, model_wait_ms) = crate::gateway::pool::failure_cooldown_wait_ms(
                    is_quota,
                    quota_snapshot,
                    feature_mode,
                    fault.retry_after_secs(),
                    prev_fails,
                    now,
                );
                acc.insert(
                    "cooldownUntil".into(),
                    Value::from(now.saturating_add(wait_ms)),
                );
                if let (Some(mid), Some(model_wait)) = (model_id, model_wait_ms) {
                    set_model_cooldown_ms(acc, mid, now.saturating_add(model_wait));
                }
            }
            acc.insert("updatedAt".into(), Value::from(now));
        })?;
        Ok(())
    }

    /// Explicitly clears account failure state and persisted per-model cooldown deadlines;
    /// genuine provider quota observations remain untouched.
    pub fn clear_account_cooldown(
        &self,
        store: &mut StateStore,
        id: &str,
    ) -> Result<(), GatewayFault> {
        require_account(persist_account_edit(store, id, |acc| {
            clear_failure_state(acc);
            if let Some(states) = acc.get_mut("modelStates").and_then(Value::as_object_mut) {
                for entry in states.values_mut() {
                    if let Some(obj) = entry.as_object_mut() {
                        obj.remove("cooldownUntil");
                    }
                }
            }
        })?)
    }

    pub fn record_model_downgrade(
        &self,
        store: &mut StateStore,
        account_id: &str,
        model: &str,
    ) -> Result<(), GatewayFault> {
        Self::persist_model_downgrade(store, account_id, model, true)
    }

    /// Records downgrade metadata for an in-flight attempt; only a live credential generation may
    /// add the persisted five-minute routing cooldown to a reconnected account.
    pub(crate) fn record_model_downgrade_for_generation(
        &self,
        store: &mut StateStore,
        account_id: &str,
        model: &str,
        expected_generation: u64,
    ) -> Result<(), GatewayFault> {
        let include_cooldown = self.credential_generation(account_id) == expected_generation;
        Self::persist_model_downgrade(store, account_id, model, include_cooldown)
    }

    fn persist_model_downgrade(
        store: &mut StateStore,
        account_id: &str,
        model: &str,
        include_cooldown: bool,
    ) -> Result<(), GatewayFault> {
        let now = now_ms();
        persist_account_edit(store, account_id, |acc| {
            let states = acc
                .entry("modelStates")
                .or_insert_with(|| Value::Object(Map::new()));
            if let Some(ms) = states.as_object_mut() {
                let entry = ms
                    .entry(model.to_string())
                    .or_insert_with(|| Value::Object(Map::new()));
                if let Some(obj) = entry.as_object_mut() {
                    obj.insert(
                        "lastErrorCode".into(),
                        Value::String("MODEL_DOWNGRADE_REJECTED".into()),
                    );
                    obj.insert("lastErrorAt".into(), Value::from(now));
                    if include_cooldown {
                        let prev = obj
                            .get("cooldownUntil")
                            .and_then(Value::as_u64)
                            .unwrap_or(0);
                        obj.insert(
                            "cooldownUntil".into(),
                            Value::from(prev.max(now.saturating_add(300_000))),
                        );
                    }
                }
            }
        })?;
        Ok(())
    }
}

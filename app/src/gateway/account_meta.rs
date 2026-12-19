//! Live Google account metadata lookups: OIDC verified email (`userinfo`),
//! `GetUserStatus` subscription tier (`free`/`plus`/`pro`/`ultra`/`ultra_neon`),
//! and `GetUsageInfo` live quota windows (`Current usage`, `Weekly limit`, unit budgets).

use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{Map, Value, json};
use url::Url;

use crate::gateway::accounts::{
    AccountManager, clear_failure_state, persist_account_edit, require_account,
};
use crate::gateway::environment::EnvSnapshot;
use crate::gateway::error::GatewayFault;
use crate::gateway::provider::{
    CandidateAccount, UpstreamEndpoints, resolve_access_token, send_h2_with_token_retry,
};
use crate::gateway::state::{StateStore, now_ms};
use crate::gateway::telemetry::{format_unix_secs_iso, now_iso};
use crate::wire::oauth::OAuthProfile;
use crate::wire::robin::{
    NATIVE_USAGE_INFO_PATH, NATIVE_USER_STATUS_PATH, build_usage_info_wire, build_user_status_wire,
    decode_grpc_frames, decode_usage_info, decode_user_status,
};

#[derive(Debug, Clone)]
pub struct QuotaRefreshJob {
    pub id: String,
    pub status: String,
    pub started_at: u64,
    pub finished_at: Option<u64>,
    pub total: usize,
    pub completed: usize,
    pub refreshed: usize,
    pub failed: usize,
    pub results: Vec<Value>,
}

impl QuotaRefreshJob {
    #[must_use]
    pub fn to_json(&self) -> Value {
        json!({
            "id": self.id,
            "status": self.status,
            "startedAt": self.started_at,
            "finishedAt": self.finished_at,
            "total": self.total,
            "completed": self.completed,
            "updated": self.refreshed,
            "missing": 0,
            "refreshed": self.refreshed,
            "failed": self.failed,
            "skipped": self.completed.saturating_sub(self.refreshed + self.failed),
            "results": self.results,
        })
    }
}

fn flush_rotated_rt(
    store: &mut StateStore,
    accts: &mut AccountManager,
    id: &str,
) -> Result<(), GatewayFault> {
    if let Err(err) = accts.flush_rotated_refresh_token(store, id) {
        eprintln!("account.rotation_persist_failed {}", err.code);
        return Err(err);
    }
    Ok(())
}

/// Fetches verified Google OIDC identity with empty-refresh guard (`409 LOGIN_REQUIRED`)
/// and one `401` token-eviction retry.
pub async fn refresh_account_identity(
    store_mu: &Mutex<StateStore>,
    accounts_mu: &Mutex<AccountManager>,
    endpoints: &UpstreamEndpoints,
    env: &EnvSnapshot,
    id: &str,
) -> Result<(String, String), GatewayFault> {
    let (candidate, profile) = load_account_candidate(store_mu, id)?;
    let mut last_err = GatewayFault::new("GOOGLE_IDENTITY_UNAVAILABLE", 502);
    for force_refresh in [false, true] {
        let token = resolve_access_token(
            accounts_mu,
            profile.as_ref(),
            &candidate,
            &endpoints.token_endpoint,
            force_refresh,
            Duration::from_secs(15),
            env,
        )
        .await?;
        match AccountManager::fetch_google_identity(&token, env).await {
            Ok((email, sub)) => {
                let mut store = store_mu.lock()?;
                let mut accts = accounts_mu.lock()?;
                flush_rotated_rt(&mut store, &mut accts, id)?;
                accts.record_identity(&mut store, id, &email, &sub)?;
                return Ok((email, sub));
            }
            Err(err) => {
                last_err = err;
                if !force_refresh {
                    accounts_mu.lock()?.evict_access_token(id);
                }
            }
        }
    }
    Err(last_err)
}

/// Probes live Google `GetUserStatus` without persisting into `state.json`.
pub async fn probe_account_subscription(
    store_mu: &Mutex<StateStore>,
    accounts_mu: &Mutex<AccountManager>,
    endpoints: &UpstreamEndpoints,
    env: &EnvSnapshot,
    id: &str,
) -> Result<Value, GatewayFault> {
    let (candidate, profile) = load_account_candidate(store_mu, id)?;
    let wire = build_user_status_wire()
        .map_err(|_| GatewayFault::new("SUBSCRIPTION_FETCH_FAILED", 502))?;
    let rpc_url = Url::parse(&format!(
        "{}{}",
        endpoints.native_origin.trim_end_matches('/'),
        NATIVE_USER_STATUS_PATH
    ))
    .map_err(|_| GatewayFault::new("SUBSCRIPTION_FETCH_FAILED", 502))?;
    let resp = send_h2_with_token_retry(
        accounts_mu,
        profile.as_ref(),
        &candidate,
        &endpoints.token_endpoint,
        &rpc_url,
        &wire,
        Duration::from_secs(15),
        env,
    )
    .await?;
    let mut body = resp.body;
    let frames = decode_grpc_frames(&mut body)
        .map_err(|_| GatewayFault::new("SUBSCRIPTION_FETCH_FAILED", 502))?;
    let first = frames
        .first()
        .ok_or_else(|| GatewayFault::new("SUBSCRIPTION_FETCH_FAILED", 502))?;
    let decoded = decode_user_status(first)
        .map_err(|_| GatewayFault::new("SUBSCRIPTION_FETCH_FAILED", 502))?;
    let now = now_iso();
    let now_epoch_ms = now_ms();
    Ok(json!({
        "source": "official",
        "provider": "google-robin",
        "rpc": "GetUserStatus",
        "status": if decoded.tier == "unknown" { "missing" } else { "ok" },
        "tier": decoded.tier,
        "nativeTier": decoded.native_tier,
        "nativeTierName": decoded.native_tier_name,
        "isForced": decoded.is_forced,
        "policy": decoded.policy,
        "updatedAt": now,
        "updatedAtMs": now_epoch_ms,
    }))
}

/// Calls live Google `GetUserStatus` to detect subscription tier (`free`/`plus`/`pro`/`ultra`/`ultra_neon`)
/// and persists the verified snapshot into `state.json`.
pub async fn fetch_account_subscription(
    store_mu: &Mutex<StateStore>,
    accounts_mu: &Mutex<AccountManager>,
    endpoints: &UpstreamEndpoints,
    env: &EnvSnapshot,
    id: &str,
) -> Result<Value, GatewayFault> {
    let sub_val = probe_account_subscription(store_mu, accounts_mu, endpoints, env, id).await?;
    let mut store = store_mu.lock()?;
    let mut accts = accounts_mu.lock()?;
    flush_rotated_rt(&mut store, &mut accts, id)?;
    accts.record_subscription(&mut store, id, sub_val)
}

/// Probes live Google `GetUsageInfo` without persisting into `state.json`.
pub async fn probe_account_quota(
    store_mu: &Mutex<StateStore>,
    accounts_mu: &Mutex<AccountManager>,
    endpoints: &UpstreamEndpoints,
    env: &EnvSnapshot,
    id: &str,
) -> Result<Value, GatewayFault> {
    let (candidate, profile) = load_account_candidate(store_mu, id)?;
    let wire = build_usage_info_wire().map_err(|_| GatewayFault::new("QUOTA_FETCH_FAILED", 502))?;
    let rpc_url = Url::parse(&format!(
        "{}{}",
        endpoints.native_origin.trim_end_matches('/'),
        NATIVE_USAGE_INFO_PATH
    ))
    .map_err(|_| GatewayFault::new("QUOTA_FETCH_FAILED", 502))?;
    let resp = send_h2_with_token_retry(
        accounts_mu,
        profile.as_ref(),
        &candidate,
        &endpoints.token_endpoint,
        &rpc_url,
        &wire,
        Duration::from_secs(15),
        env,
    )
    .await?;
    let mut body = resp.body;
    let frames =
        decode_grpc_frames(&mut body).map_err(|_| GatewayFault::new("QUOTA_FETCH_FAILED", 502))?;
    let first = frames
        .first()
        .ok_or_else(|| GatewayFault::new("QUOTA_FETCH_FAILED", 502))?;
    let decoded =
        decode_usage_info(first).map_err(|_| GatewayFault::new("QUOTA_FETCH_FAILED", 502))?;
    let now = now_iso();
    let usage_rows: Vec<Value> = decoded
        .rows
        .iter()
        .map(|row| {
            let ts = row.window_refresh_secs.map(format_unix_secs_iso);
            json!({
                "label": row.label,
                "percentMeaning": "used",
                "providerPercent": row.used_percent,
                "timestampMeaning": "window_refresh",
                "providerTimestamp": ts,
                "observedAt": now,
            })
        })
        .collect();
    let budgets: Vec<Value> = decoded
        .rows
        .iter()
        .filter(|r| r.remaining.is_some() || r.max_units.is_some())
        .map(|row| {
            let rem_pct = (100.0 - row.used_percent).clamp(0.0, 100.0);
            json!({
                "available": row.remaining,
                "max": row.max_units,
                "remainingPercent": (rem_pct * 10.0).round() / 10.0,
            })
        })
        .collect();
    let primary_remaining = if decoded.rows.len() == 1 {
        decoded
            .rows
            .first()
            .map(|r| ((100.0 - r.used_percent).clamp(0.0, 100.0) * 10.0).round() / 10.0)
    } else {
        None
    };
    Ok(json!({
        "source": "official",
        "provider": "google-robin",
        "status": "ok",
        "remainingPercent": primary_remaining,
        "updatedAt": now,
        "usageUpdatedAt": now,
        "lastAttemptAt": now,
        "usageRows": usage_rows,
        "budgets": budgets,
        "refills": [],
    }))
}

/// Persists a freshly probed `GetUsageInfo` snapshot into `state.json` after flushing any staged
/// rotated refresh token.
pub(crate) fn persist_account_quota(
    store_mu: &Mutex<StateStore>,
    accounts_mu: &Mutex<AccountManager>,
    id: &str,
    quota_val: Value,
) -> Result<Value, GatewayFault> {
    let mut store = store_mu.lock()?;
    let mut accts = accounts_mu.lock()?;
    flush_rotated_rt(&mut store, &mut accts, id)?;
    // GetUsageInfo.user_tier is untrusted (reports TIER1 even for Free accounts);
    // only GetUserStatus may populate official subscription tier.
    accts.record_quota(&mut store, id, quota_val)
}

/// Calls live Google `GetUsageInfo` to retrieve current 5-hour & weekly usage percentages,
/// refresh window timestamps, and unit budgets, persisting the snapshot into `state.json`.
pub async fn fetch_account_quota(
    store_mu: &Mutex<StateStore>,
    accounts_mu: &Mutex<AccountManager>,
    endpoints: &UpstreamEndpoints,
    env: &EnvSnapshot,
    id: &str,
) -> Result<Value, GatewayFault> {
    let quota_val = probe_account_quota(store_mu, accounts_mu, endpoints, env, id).await?;
    persist_account_quota(store_mu, accounts_mu, id, quota_val)
}

/// Calls live Google `GetTermsOfServiceVersion` + `AcceptTermsOfService` for `id`,
/// retrying once on `TOS_AUTH_REJECTED` (401/403) with a forced OAuth refresh, and persists
/// either the accepted receipt or structured `terms` error + `termsEvidence`.
pub async fn accept_account_terms_live(
    store_mu: &Mutex<StateStore>,
    accounts_mu: &Mutex<AccountManager>,
    endpoints: &UpstreamEndpoints,
    env: &EnvSnapshot,
    id: &str,
) -> Result<Value, GatewayFault> {
    let (candidate, profile) = load_account_candidate(store_mu, id)?;
    let overall_deadline =
        std::time::Instant::now() + crate::wire::terms::DEFAULT_TERMS_OVERALL_TIMEOUT;
    let mut last_err: Option<GatewayFault> = None;
    let mut attempted_rpc = false;
    for force_refresh in [false, true] {
        let now = std::time::Instant::now();
        if now >= overall_deadline {
            last_err = Some(GatewayFault::new("TOS_TIMEOUT", 504));
            break;
        }
        let budget = overall_deadline - now;
        let token = match resolve_access_token(
            accounts_mu,
            profile.as_ref(),
            &candidate,
            &endpoints.token_endpoint,
            force_refresh,
            budget,
            env,
        )
        .await
        {
            Ok(tok) => tok,
            Err(err) => {
                if err.code == "OAUTH_TOKEN_REVOKED"
                    && let (Ok(mut st), Ok(mut accts)) = (store_mu.lock(), accounts_mu.lock())
                {
                    accts.mark_account_auth_error(&mut st, id, "OAUTH_TOKEN_REVOKED");
                }
                let mapped = if err.code == "NATIVE_TURN_TIMEOUT" {
                    GatewayFault::new("TOS_TIMEOUT", 504)
                } else {
                    err
                };
                last_err = Some(mapped);
                break;
            }
        };
        let rem = overall_deadline.saturating_duration_since(std::time::Instant::now());
        if rem.is_zero() {
            last_err = Some(GatewayFault::new("TOS_TIMEOUT", 504));
            break;
        }
        attempted_rpc = true;
        match crate::wire::terms::accept_google_main_terms(
            &endpoints.native_origin,
            &token,
            "en",
            rem,
            env,
        )
        .await
        {
            Ok(accepted) => {
                let terms_val = accepted.to_state_json();
                let mut store = store_mu.lock()?;
                let mut accts = accounts_mu.lock()?;
                flush_rotated_rt(&mut store, &mut accts, id)?;
                return accts.record_terms_result(&mut store, id, terms_val);
            }
            Err(err) => {
                if err.code == "TOS_AUTH_REJECTED" && !force_refresh {
                    accounts_mu.lock()?.evict_access_token(&candidate.id);
                    continue;
                }
                last_err = Some(err);
                break;
            }
        }
    }
    let err = last_err.unwrap_or_else(|| GatewayFault::new("TOS_COMPLETION_FAILED", 502));
    if !attempted_rpc {
        return Err(err);
    }
    let safe_code = crate::wire::terms::terms_failure_code(&err.code);
    let evidence = err.terms_evidence().cloned();
    if let (Ok(mut store), Ok(mut accts)) = (store_mu.lock(), accounts_mu.lock()) {
        let _ = flush_rotated_rt(&mut store, &mut accts, id);
        let _ = accts.record_terms_error(&mut store, id, safe_code, evidence.as_ref());
    }
    let mut out = GatewayFault::new(safe_code, err.http_status());
    if let Some(ev) = evidence {
        out = out.with_terms_evidence(ev);
    }
    Err(out)
}

/// Maximum concurrent account metadata refreshes in [`refresh_all_accounts_metadata`].
const METADATA_REFRESH_CONCURRENCY: usize = 4;

/// Refreshes live Google quota + subscription (and missing email) across all eligible accounts
/// with bounded concurrency (`4`).
pub async fn refresh_all_accounts_metadata(
    store_mu: &Arc<Mutex<StateStore>>,
    accounts_mu: &Arc<Mutex<AccountManager>>,
    endpoints: &UpstreamEndpoints,
    env: &EnvSnapshot,
) -> (usize, usize, Vec<Value>) {
    let items: Vec<(String, bool)> = {
        let store = match store_mu.lock() {
            Ok(store) => store,
            Err(err) => {
                let fault = GatewayFault::from(err);
                let failure = json!({"status": "failed", "reason": fault.code, "code": fault.code});
                return (0, 1, vec![failure]);
            }
        };
        store
            .data
            .accounts
            .iter()
            .filter_map(|acc| {
                let id = acc.get("id").and_then(Value::as_str)?;
                let enabled = acc.get("enabled").and_then(Value::as_bool).unwrap_or(true);
                let has_rt = acc
                    .get("refreshToken")
                    .and_then(Value::as_str)
                    .is_some_and(|s| !s.is_empty());
                if !enabled || !has_rt {
                    return None;
                }
                let missing_email = acc
                    .get("email")
                    .and_then(Value::as_str)
                    .is_none_or(str::is_empty);
                Some((id.to_string(), missing_email))
            })
            .collect()
    };
    let sem = Arc::new(tokio::sync::Semaphore::new(METADATA_REFRESH_CONCURRENCY));
    let mut join_set = tokio::task::JoinSet::new();
    for (id, missing_email) in items {
        let sem_c = Arc::clone(&sem);
        let store_c = Arc::clone(store_mu);
        let accounts_c = Arc::clone(accounts_mu);
        let endpoints_c = endpoints.clone();
        let env_c = env.clone();
        join_set.spawn(async move {
            let Ok(_permit) = sem_c.acquire_owned().await else {
                return (
                    false,
                    json!({
                        "accountId": id,
                        "status": "failed",
                        "reason": "INTERNAL_ERROR",
                        "code": "INTERNAL_ERROR",
                    }),
                );
            };
            let refreshed_email =
                if missing_email && endpoints_c.token_endpoint.starts_with("https://") {
                    refresh_account_identity(&store_c, &accounts_c, &endpoints_c, &env_c, &id)
                        .await
                        .ok()
                        .map(|(email, _)| email)
                } else {
                    None
                };
            let refreshed_sub =
                fetch_account_subscription(&store_c, &accounts_c, &endpoints_c, &env_c, &id)
                    .await
                    .ok();
            match fetch_account_quota(&store_c, &accounts_c, &endpoints_c, &env_c, &id).await {
                Ok(quota) => (
                    true,
                    json!({
                        "accountId": id,
                        "status": "updated",
                        "quota": quota,
                        "subscription": refreshed_sub,
                        "email": refreshed_email,
                    }),
                ),
                Err(err) => (
                    false,
                    json!({
                        "accountId": id,
                        "status": "failed",
                        "reason": err.code,
                        "code": err.code,
                    }),
                ),
            }
        });
    }
    let mut refreshed = 0usize;
    let mut failed = 0usize;
    let mut results = Vec::new();
    while let Some(joined) = join_set.join_next().await {
        match joined {
            Ok((true, val)) => {
                refreshed += 1;
                results.push(val);
            }
            Ok((false, val)) => {
                failed += 1;
                results.push(val);
            }
            Err(_) => {
                failed += 1;
                results.push(json!({
                    "status": "failed",
                    "reason": "INTERNAL_ERROR",
                    "code": "INTERNAL_ERROR",
                }));
            }
        }
    }
    (refreshed, failed, results)
}

fn load_account_candidate(
    store_mu: &Mutex<StateStore>,
    id: &str,
) -> Result<(CandidateAccount, Option<OAuthProfile>), GatewayFault> {
    let store = store_mu.lock()?;
    let acc = store
        .data
        .accounts
        .iter()
        .find(|a| a.get("id").and_then(Value::as_str) == Some(id))
        .ok_or_else(|| GatewayFault::new("ACCOUNT_NOT_FOUND", 404))?;
    let rt = acc
        .get("refreshToken")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let direct = acc
        .get("accessToken")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    if rt.is_empty() && direct.is_none() {
        return Err(GatewayFault::new("LOGIN_REQUIRED", 409));
    }
    let prof = AccountManager::profile_from_store(&store).ok();
    Ok((
        CandidateAccount {
            id: id.to_string(),
            refresh_token: rt,
            direct_access_token: direct,
            priority: 0,
            cooldown_until: 0,
        },
        prof,
    ))
}

impl AccountManager {
    /// Persists bounded cooldown / failure metadata on transient quota, upstream, or auth faults (`G-05`).
    pub fn record_account_failure(
        &self,
        store: &mut StateStore,
        id: &str,
        fault: &GatewayFault,
    ) -> Result<(), GatewayFault> {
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
                let shift = u32::try_from(prev_fails.min(4)).unwrap_or(4);
                let base_ms: u64 = if is_quota { 15_000 } else { 10_000 };
                let cap_ms: u64 = if is_quota { 300_000 } else { 60_000 };
                let wait_ms = if let Some(ra_secs) = fault.retry_after_secs() {
                    ra_secs.saturating_mul(1_000).clamp(base_ms, cap_ms)
                } else {
                    base_ms.saturating_mul(1u64 << shift).min(cap_ms)
                };
                acc.insert(
                    "cooldownUntil".into(),
                    Value::from(now.saturating_add(wait_ms)),
                );
            }
            acc.insert("updatedAt".into(), Value::from(now));
        })?;
        Ok(())
    }

    /// Clears cooldown and failure counters after a successful upstream turn (no-op write if clean, `G-05`).
    pub fn record_account_success(
        &self,
        store: &mut StateStore,
        id: &str,
    ) -> Result<(), GatewayFault> {
        self.record_account_success_for_token(store, id, None)
    }

    /// Credential-bound variant: promotes unknown/error terms only when the stored `refreshToken`
    /// still matches the credentials that actually served the turn.
    pub fn record_account_success_for_token(
        &self,
        store: &mut StateStore,
        id: &str,
        expected_refresh_token: Option<&str>,
    ) -> Result<(), GatewayFault> {
        let token_matches = |acc: &Map<String, Value>| {
            expected_refresh_token.is_none_or(|want| {
                !want.is_empty() && acc.get("refreshToken").and_then(Value::as_str) == Some(want)
            })
        };
        let needs_clear = store
            .data
            .accounts
            .iter()
            .find(|a| a.get("id").and_then(Value::as_str) == Some(id))
            .and_then(Value::as_object)
            .is_some_and(|acc| {
                token_matches(acc)
                    && (acc.contains_key("cooldownUntil")
                        || acc.get("failCount").and_then(Value::as_u64).unwrap_or(0) > 0
                        || acc.contains_key("lastError")
                        || acc
                            .get("terms")
                            .and_then(|t| t.get("status"))
                            .and_then(Value::as_str)
                            != Some("accepted"))
            });
        if needs_clear {
            persist_account_edit(store, id, |acc| {
                if !token_matches(acc) {
                    return;
                }
                clear_failure_state(acc);
                if acc
                    .get("terms")
                    .and_then(|t| t.get("status"))
                    .and_then(Value::as_str)
                    != Some("accepted")
                {
                    acc.insert(
                        "terms".into(),
                        json!({
                            "status": "accepted",
                            "accepted": true,
                            "confirmedAt": now_ms(),
                            "source": "upstream_verified",
                        }),
                    );
                }
            })?;
        }
        Ok(())
    }

    /// Explicitly clears cooldown state for an operator-selected account (`G-05`).
    pub fn clear_account_cooldown(
        &self,
        store: &mut StateStore,
        id: &str,
    ) -> Result<(), GatewayFault> {
        require_account(persist_account_edit(store, id, clear_failure_state)?)
    }

    pub fn record_model_downgrade(
        &self,
        store: &mut StateStore,
        account_id: &str,
        model: &str,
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
                }
            }
        })?;
        Ok(())
    }

    pub fn mark_model_verified(
        &self,
        store: &mut StateStore,
        account_id: &str,
        model: &str,
    ) -> Result<(), GatewayFault> {
        const VERIFY_FRESHNESS_MS: u64 = 5 * 60 * 1_000;
        let now = now_ms();
        let already_fresh = store
            .data
            .accounts
            .iter()
            .find(|a| a.get("id").and_then(Value::as_str) == Some(account_id))
            .and_then(|a| a.get("modelStates"))
            .and_then(|ms| ms.get(model))
            .is_some_and(|entry| {
                entry.get("state").and_then(Value::as_str) == Some("verified")
                    && entry.get("lastErrorCode").is_none()
                    && entry.get("lastErrorAt").is_none()
                    && entry
                        .get("checkedAt")
                        .and_then(Value::as_u64)
                        .is_some_and(|ts| now.saturating_sub(ts) < VERIFY_FRESHNESS_MS)
            });
        if already_fresh {
            return Ok(());
        }
        if let Some(acc) = store
            .data
            .accounts
            .iter_mut()
            .find(|a| a.get("id").and_then(Value::as_str) == Some(account_id))
            .and_then(Value::as_object_mut)
        {
            let states = acc
                .entry("modelStates")
                .or_insert_with(|| Value::Object(Map::new()));
            if let Some(ms) = states.as_object_mut() {
                ms.insert(
                    model.to_string(),
                    json!({ "state": "verified", "checkedAt": now }),
                );
            }
            store.mark_deferred_dirty();
        }
        Ok(())
    }

    /// Persists operator-confirmed Gemini terms acceptance in `state.json`.
    pub fn record_terms_accepted(
        &self,
        store: &mut StateStore,
        id: &str,
    ) -> Result<Value, GatewayFault> {
        let now = now_ms();
        let terms_val = json!({
            "status": "accepted",
            "accepted": true,
            "confirmedAt": now,
            "source": "operator_confirmed",
        });
        self.record_terms_result(store, id, terms_val)
    }

    /// Persists a verified Google `ToS` acceptance receipt and clears stale terms cooldown/error.
    pub fn record_terms_result(
        &self,
        store: &mut StateStore,
        id: &str,
        terms_val: Value,
    ) -> Result<Value, GatewayFault> {
        let now = now_ms();
        require_account(persist_account_edit(store, id, |acc| {
            acc.insert("terms".into(), terms_val.clone());
            acc.remove("cooldownUntil");
            acc.insert("failCount".into(), Value::from(0));
            acc.remove("lastError");
            acc.insert("updatedAt".into(), Value::from(now));
        })?)?;
        Ok(terms_val)
    }

    /// Persists a structured `ToS` failure with safe `termsEvidence`,
    /// preserving any prior verified terms metadata fields instead of wiping them.
    pub fn record_terms_error(
        &self,
        store: &mut StateStore,
        id: &str,
        error_code: &str,
        evidence: Option<&Value>,
    ) -> Result<(), GatewayFault> {
        let now = now_ms();
        let updated_iso = now_iso();
        require_account(persist_account_edit(store, id, |acc| {
            let mut merged = acc
                .get("terms")
                .and_then(Value::as_object)
                .cloned()
                .unwrap_or_default();
            merged.insert("status".into(), Value::String("error".into()));
            merged.insert("accepted".into(), Value::Bool(false));
            merged.insert("errorCode".into(), Value::String(error_code.to_string()));
            merged.insert("evidence".into(), evidence.cloned().unwrap_or(Value::Null));
            merged.insert("updatedAt".into(), Value::String(updated_iso.clone()));
            acc.insert("terms".into(), Value::Object(merged));
            acc.insert("updatedAt".into(), Value::from(now));
        })?)
    }

    /// Updates an account's verified Google email & subject in `state.json`.
    pub fn record_identity(
        &self,
        store: &mut StateStore,
        id: &str,
        email: &str,
        subject: &str,
    ) -> Result<(), GatewayFault> {
        let duplicate = store.data.accounts.iter().any(|a| {
            let aid = a.get("id").and_then(Value::as_str);
            let sub = a
                .get("googleSubject")
                .or_else(|| a.get("subject"))
                .and_then(Value::as_str);
            aid != Some(id) && sub == Some(subject)
        });
        if duplicate {
            return Err(GatewayFault::new("DUPLICATE_GOOGLE_ACCOUNT", 409));
        }
        let now = now_ms();
        require_account(persist_account_edit(store, id, |acc| {
            acc.insert("email".into(), Value::String(email.to_string()));
            acc.insert("googleSubject".into(), Value::String(subject.to_string()));
            acc.insert("subject".into(), Value::String(subject.to_string()));
            if acc.get("label").and_then(Value::as_str) == Some("Google Account") {
                acc.insert("label".into(), Value::String(email.to_string()));
            }
            acc.insert("updatedAt".into(), Value::from(now));
        })?)
    }

    /// Persists a normalized Google `GetUserStatus` subscription snapshot in `state.json`.
    pub fn record_subscription(
        &self,
        store: &mut StateStore,
        id: &str,
        subscription: Value,
    ) -> Result<Value, GatewayFault> {
        require_account(persist_account_edit(store, id, |acc| {
            acc.insert("subscription".into(), subscription.clone());
            acc.insert("updatedAt".into(), Value::from(now_ms()));
        })?)?;
        Ok(subscription)
    }

    /// Persists a normalized Google `GetUsageInfo` or passive quota snapshot in `state.json`,
    /// merging non-empty `budgets`, `refills`, and `usageRows` without clobbering existing data.
    pub fn record_quota(
        &self,
        store: &mut StateStore,
        id: &str,
        quota: Value,
    ) -> Result<Value, GatewayFault> {
        let mut merged_out: Option<Value> = None;
        require_account(persist_account_edit(store, id, |acc| {
            let merged =
                crate::wire::passive_quota::merge_quota_observation(acc.get("quota"), &quota);
            merged_out = Some(merged.clone());
            acc.insert("quota".into(), merged);
            acc.insert("updatedAt".into(), Value::from(now_ms()));
        })?)?;
        Ok(merged_out.unwrap_or(quota))
    }

    /// Updates passive quota in memory immediately and marks the store dirty for coalesced
    /// background persistence, avoiding synchronous `fsync()` stalls on the hot turn path.
    pub fn record_quota_deferred(&self, store: &mut StateStore, id: &str, quota: &Value) {
        if let Some(acc) = store
            .data
            .accounts
            .iter_mut()
            .find(|a| a.get("id").and_then(Value::as_str) == Some(id))
            .and_then(Value::as_object_mut)
        {
            let merged =
                crate::wire::passive_quota::merge_quota_observation(acc.get("quota"), quota);
            acc.insert("quota".into(), merged);
            acc.insert("updatedAt".into(), Value::from(now_ms()));
            store.mark_deferred_dirty();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::gateway::state::{OpenMode, random_hex};

    #[tokio::test]
    async fn poisoned_store_reports_failed_refresh_without_reading_accounts() {
        let directory = std::env::temp_dir()
            .canonicalize()
            .unwrap()
            .join(random_hex(16));
        let store = Arc::new(Mutex::new(
            StateStore::open(&directory, None, OpenMode::OpenExisting).unwrap(),
        ));
        let poisoned = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = store.lock().unwrap();
            panic!("simulate an interrupted state update");
        }));
        assert!(poisoned.is_err() && store.is_poisoned());

        let (updated, failed, results) = refresh_all_accounts_metadata(
            &store,
            &Arc::new(Mutex::new(AccountManager::default())),
            &UpstreamEndpoints::default(),
            &EnvSnapshot::default(),
        )
        .await;

        assert_eq!((updated, failed), (0, 1));
        assert_eq!(results.len(), 1);
        assert_eq!(results[0]["status"], "failed");
        assert_eq!(results[0]["code"], "INTERNAL_ERROR");
        assert!(store.is_poisoned());
    }

    #[test]
    fn stale_turn_success_does_not_promote_reconnected_credentials() {
        let dir = std::env::temp_dir()
            .canonicalize()
            .unwrap()
            .join(format!("gm-token-bind-{}", random_hex(8)));
        let mut store = StateStore::open(&dir, None, OpenMode::CreateIfMissing).unwrap();
        store.ensure_initialized().unwrap();
        store.data.accounts.push(json!({
            "id": "acct_reconn",
            "enabled": true,
            "refreshToken": "rt_new",
            "terms": { "status": "unknown" }
        }));
        store.save().unwrap();
        let accts = AccountManager::default();
        // Stale turn using old refresh token must NOT mark new credentials accepted.
        accts
            .record_account_success_for_token(&mut store, "acct_reconn", Some("rt_old"))
            .unwrap();
        assert_eq!(store.data.accounts[0]["terms"]["status"], json!("unknown"));
        // Matching refresh token promotes cleanly.
        accts
            .record_account_success_for_token(&mut store, "acct_reconn", Some("rt_new"))
            .unwrap();
        assert_eq!(store.data.accounts[0]["terms"]["status"], json!("accepted"));
        assert_eq!(
            store.data.accounts[0]["terms"]["source"],
            json!("upstream_verified")
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}

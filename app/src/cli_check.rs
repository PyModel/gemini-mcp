//! Read-only `gemini-gateway check [--online] [--json]` and `gemini-gateway models [--json]`
//! CLI commands (`Wave 2`).

use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{Value, json};
use tokio::sync::Semaphore;
use tokio::task::JoinSet;

use crate::cli::{CliOutcome, write_cli_output};
use crate::gateway::account_meta::{probe_account_quota, probe_account_subscription};
use crate::gateway::accounts::AccountManager;
use crate::gateway::environment::EnvSnapshot;
use crate::gateway::error::GatewayFault;
use crate::gateway::generate_timeouts::GenerateTimeouts;
use crate::gateway::generic_replies::GenericReplies;
use crate::gateway::http::validate_listener_config;
use crate::gateway::provider::UpstreamEndpoints;
use crate::gateway::state::{OpenMode, StateStore, TokenPrices};
use crate::openai::models::MODEL_SPECS;

/// Runs `gemini-gateway check [--online] [--json]`.
pub async fn run_check_cmd(
    args: &[String],
    env: &EnvSnapshot,
    data_dir: &Path,
) -> Result<CliOutcome, GatewayFault> {
    let mut online = false;
    let mut as_json = false;
    for arg in args {
        match arg.as_str() {
            "--online" => online = true,
            "--json" => as_json = true,
            _ => return Err(GatewayFault::bad_request("UNSUPPORTED_ARGUMENT")),
        }
    }

    let admin_pw = env.get("GATEWAY_ADMIN_PASSWORD");
    let mut issues: Vec<Value> = Vec::new();
    let mut warnings: Vec<Value> = Vec::new();

    let state_file = data_dir.join("state.json");
    let state_exists = state_file.exists();
    let store_res = StateStore::open(data_dir, admin_pw.as_deref(), OpenMode::OpenExisting);
    let store = match store_res {
        Ok(mut s) => {
            if let Err(err) = s.reload() {
                issues.push(json!({ "check": "state", "code": err.code }));
                None
            } else {
                Some(s)
            }
        }
        Err(err) => {
            issues.push(json!({ "check": "state", "code": err.code }));
            None
        }
    };

    let env_oauth = match crate::wire::oauth::parse_oauth_profile_from_env(env) {
        Ok(p) => p,
        Err(err) => {
            issues.push(json!({ "check": "oauth_profile", "code": err.code }));
            None
        }
    };
    let has_oauth =
        env_oauth.is_some() || store.as_ref().is_some_and(StateStore::has_oauth_profile);
    if !has_oauth {
        warnings
            .push(json!({ "check": "oauth_profile", "message": "No OAuth profile configured" }));
    }

    let (_, ignored_prices) =
        TokenPrices::parse(&env.get("GATEWAY_TOKEN_PRICES").unwrap_or_default());
    let (_, ignored_timeouts) =
        GenerateTimeouts::parse(&env.get("GATEWAY_GENERATE_TIMEOUTS").unwrap_or_default());
    let (_, ignored_replies) =
        GenericReplies::parse(&env.get("GATEWAY_FAILURE_REPLIES").unwrap_or_default());

    if let Some(ca) = env
        .get("GATEWAY_CA_CERT_FILE")
        .filter(|s| !s.trim().is_empty())
    {
        match crate::wire::proxy::load_ca_certs_from_pem_file(Path::new(ca.trim())) {
            Ok(certs) => crate::wire::transport::register_extra_ca_certs(certs),
            Err(err) => issues.push(json!({ "check": "ca_cert_file", "code": err.code })),
        }
    }

    let (base_host, base_port) = store.as_ref().map_or_else(
        || ("127.0.0.1".to_string(), 47821),
        |s| {
            let st = s.settings();
            (st.host, st.port)
        },
    );
    let admin_required = store.as_ref().map_or_else(
        || admin_pw.as_deref().is_some_and(|s| !s.trim().is_empty()),
        |s| s.runtime_admin_required,
    );
    let (listener, listener_issues) =
        validate_listener_config(env, &base_host, base_port, admin_required);
    for (check, err) in listener_issues {
        issues.push(json!({ "check": check, "code": err.code }));
    }
    let host = listener.host;

    let mut online_results: Vec<Value> = Vec::new();
    let mut online_failed = false;
    if online && let Some(ref st) = store {
        let endpoints = UpstreamEndpoints::default();
        let store_arc = Arc::new(Mutex::new(StateStore::open(
            data_dir,
            admin_pw.as_deref(),
            OpenMode::OpenExisting,
        )?));
        if let Ok(mut guard) = store_arc.lock() {
            let _ = guard.reload();
            guard.runtime_oauth_profile = env_oauth;
        }
        let accts_arc = Arc::new(Mutex::new(AccountManager::new(
            "127.0.0.1".into(),
            0,
            endpoints.token_endpoint.clone(),
        )));
        let ids: Vec<String> = st
            .data
            .accounts
            .iter()
            .filter(|a| a.get("enabled").and_then(Value::as_bool).unwrap_or(true))
            .filter_map(|a| a.get("id").and_then(Value::as_str).map(str::to_string))
            .collect();
        let sem = Arc::new(Semaphore::new(4));
        let mut set = JoinSet::new();
        for id in ids {
            let sem = Arc::clone(&sem);
            let s_arc = Arc::clone(&store_arc);
            let a_arc = Arc::clone(&accts_arc);
            let ep = endpoints.clone();
            let env_c = env.clone();
            set.spawn(async move {
                let _permit = sem.acquire_owned().await.ok();
                let sub = tokio::time::timeout(
                    Duration::from_secs(15),
                    probe_account_subscription(&s_arc, &a_arc, &ep, &env_c, &id),
                )
                .await;
                let quota = tokio::time::timeout(
                    Duration::from_secs(15),
                    probe_account_quota(&s_arc, &a_arc, &ep, &env_c, &id),
                )
                .await;
                let sub_ok = matches!(sub, Ok(Ok(_)));
                let quota_ok = matches!(quota, Ok(Ok(_)));
                json!({
                    "id": id,
                    "ok": sub_ok && quota_ok,
                    "subscriptionOk": sub_ok,
                    "quotaOk": quota_ok,
                })
            });
        }
        while let Some(res) = set.join_next().await {
            if let Ok(entry) = res {
                if entry.get("ok").and_then(Value::as_bool) != Some(true) {
                    online_failed = true;
                }
                online_results.push(entry);
            } else {
                online_failed = true;
            }
        }
    }

    let account_count = store.as_ref().map_or(0, |s| s.data.accounts.len());
    let key_count = store.as_ref().map_or(0, |s| s.data.keys.len());
    let ok = issues.is_empty() && !online_failed;
    let report = json!({
        "ok": ok,
        "online": online,
        "dataDir": data_dir.display().to_string(),
        "stateExists": state_exists,
        "bindHost": host,
        "hasOAuthProfile": has_oauth,
        "accountCount": account_count,
        "keyCount": key_count,
        "ignoredEnvEntries": {
            "tokenPrices": ignored_prices.len(),
            "generateTimeouts": ignored_timeouts.len(),
            "failureReplies": ignored_replies.len(),
        },
        "issues": issues,
        "warnings": warnings,
        "onlineProbes": if online { Value::Array(online_results) } else { Value::Null },
    });

    if as_json {
        write_cli_output(report)?;
    } else {
        write_cli_output(format!(
            "check: {} (accounts={}, keys={}, issues={}, warnings={})",
            if ok { "OK" } else { "FAILED" },
            account_count,
            key_count,
            issues.len(),
            warnings.len()
        ))?;
    }
    Ok(if ok {
        CliOutcome::ExitOk
    } else {
        CliOutcome::ExitFailed
    })
}

/// Runs `gemini-gateway models [--json]`.
pub fn run_models_cmd(
    args: &[String],
    env: &EnvSnapshot,
    data_dir: &Path,
) -> Result<CliOutcome, GatewayFault> {
    let mut as_json = false;
    for arg in args {
        match arg.as_str() {
            "--json" => as_json = true,
            _ => return Err(GatewayFault::bad_request("UNSUPPORTED_ARGUMENT")),
        }
    }
    let prices = TokenPrices::from_env(env);
    let store = StateStore::open(data_dir, None, OpenMode::OpenExisting)?;
    let mappings = store.data.model_mappings.clone();

    let native: Vec<Value> = MODEL_SPECS
        .iter()
        .map(|s| {
            let price = prices
                .get(s.id)
                .map(|p| json!({ "inputPerMillion": p.input, "outputPerMillion": p.output }));
            json!({
                "id": s.id,
                "modeCategory": s.mode_category,
                "contextWindow": s.context_window,
                "price": price,
            })
        })
        .collect();
    let payload = json!({
        "models": native,
        "modelMappings": mappings,
        "tokenPrices": prices.to_json(),
    });
    if as_json {
        write_cli_output(payload)?;
    } else {
        for s in MODEL_SPECS {
            let price_suffix = prices.get(s.id).map_or_else(String::new, |p| {
                format!(", price=${}/{}/1M", p.input, p.output)
            });
            write_cli_output(format!(
                "{} (mode={}, context={}{})",
                s.id, s.mode_category, s.context_window, price_suffix
            ))?;
        }
        for m in &mappings {
            write_cli_output(format!("alias {} -> {}", m.alias, m.target))?;
        }
    }
    Ok(CliOutcome::ExitOk)
}

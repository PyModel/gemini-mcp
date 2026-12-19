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

#[test]
fn stale_model_downgrade_generation_skips_routing_cooldown() {
    let dir = std::env::temp_dir()
        .canonicalize()
        .unwrap()
        .join(format!("gm-downgrade-gen-{}", random_hex(8)));
    let mut store = StateStore::open(&dir, None, OpenMode::CreateIfMissing).unwrap();
    store.ensure_initialized().unwrap();
    store.data.accounts.push(json!({
        "id": "acct_reconn",
        "enabled": true,
        "refreshToken": "rt_new"
    }));
    store.save().unwrap();
    let accts = AccountManager::default();
    // Current generation is 0; a stale downgrade still records metadata but no cooldown.
    accts
        .record_model_downgrade_for_generation(&mut store, "acct_reconn", "gemini-neon", 7)
        .unwrap();
    let entry = &store.data.accounts[0]["modelStates"]["gemini-neon"];
    assert_eq!(entry["lastErrorCode"], json!("MODEL_DOWNGRADE_REJECTED"));
    assert!(entry.get("cooldownUntil").is_none(), "{entry}");
    accts
        .record_model_downgrade_for_generation(&mut store, "acct_reconn", "gemini-neon", 0)
        .unwrap();
    let entry = &store.data.accounts[0]["modelStates"]["gemini-neon"];
    assert!(entry["cooldownUntil"].is_number(), "{entry}");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn stale_generation_quota_failure_skips_refill_timers() {
    let dir = std::env::temp_dir()
        .canonicalize()
        .unwrap()
        .join(format!("gm-quota-gen-{}", random_hex(8)));
    let mut store = StateStore::open(&dir, None, OpenMode::CreateIfMissing).unwrap();
    store.ensure_initialized().unwrap();
    let now = crate::gateway::state::now_ms();
    store.data.accounts.push(json!({
        "id": "acct_reconn",
        "enabled": true,
        "refreshToken": "rt_new",
        "quota": {
            "refillsUpdatedAt": crate::gateway::telemetry::format_unix_secs_iso(now / 1_000),
            "refills": [{
                "featureMode": 3,
                "refillAt": crate::gateway::telemetry::format_unix_secs_iso(now / 1_000 + 3_600)
            }]
        }
    }));
    store.save().unwrap();
    let accts = AccountManager::default();
    let fault = GatewayFault::new("NATIVE_QUOTA_EXHAUSTED", 429);
    accts
        .record_account_failure_for_generation(
            &mut store,
            "acct_reconn",
            Some("gemini-neon"),
            7,
            &fault,
        )
        .unwrap();
    let account = &store.data.accounts[0];
    assert!(
        account["modelStates"].get("gemini-neon").is_none(),
        "{account}"
    );
    let cd = account["cooldownUntil"].as_u64().unwrap();
    assert!(
        cd <= now + 16_000,
        "stale quota must keep base backoff: {cd}"
    );
    accts
        .record_account_failure_for_generation(
            &mut store,
            "acct_reconn",
            Some("gemini-neon"),
            0,
            &fault,
        )
        .unwrap();
    assert!(
        store.data.accounts[0]["modelStates"]["gemini-neon"]["cooldownUntil"].is_number(),
        "{:?}",
        store.data.accounts[0]
    );
    let _ = std::fs::remove_dir_all(&dir);
}

use super::*;
use crate::gateway::environment::EnvSnapshot;
use crate::gateway::state::{OpenMode, random_hex};
use crate::wire::oauth::parse_oauth_profile_from_env;

#[test]
fn query_only_callbacks_read_the_query_after_the_first_question_mark() {
    let base = std::env::temp_dir()
        .canonicalize()
        .unwrap_or_else(|_| std::env::temp_dir());
    let dir = base.join(format!("gateway-callback-test-{}", random_hex(8)));
    let mut store = StateStore::open(&dir, None, OpenMode::CreateIfMissing).unwrap();
    let mut mgr = AccountManager::default();
    assert_eq!(
        mgr.begin_login(&store, Some("T"), None, Some(18765), false)
            .unwrap_err()
            .code,
        "OAUTH_PROFILE_REQUIRED"
    );
    store.runtime_oauth_profile = parse_oauth_profile_from_env(&EnvSnapshot::from_pairs([
        (
            "GATEWAY_OAUTH_CLIENT_ID",
            "123456-mockclient.apps.googleusercontent.com",
        ),
        ("GATEWAY_OAUTH_CLIENT_SECRET", "mock-client-secret"),
    ]))
    .unwrap();
    for prefix in ["", "?", "x?", "é/cb?"] {
        let flow = mgr
            .begin_login(&store, Some("T"), None, Some(18765), false)
            .unwrap();
        let cb = format!("{prefix}code=abc&state={}", flow.state);
        let (_, _, code) = mgr.prepare_complete_login(&store, &flow.id, &cb).unwrap();
        assert_eq!(code, "abc", "{prefix}");
        mgr.cancel_flow(&flow.id).unwrap();
    }
    drop(store);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn update_account_checks_existence_first_and_rolls_back_on_save_failure() {
    let base = std::env::temp_dir()
        .canonicalize()
        .unwrap_or_else(|_| std::env::temp_dir());
    let dir = base.join(format!("gateway-update-account-test-{}", random_hex(8)));
    let mut store = StateStore::open(&dir, None, OpenMode::CreateIfMissing).unwrap();
    let original = json!({ "id": "acct_1", "label": "Initial", "enabled": true, "priority": 10 });
    store.data.accounts.push(original.clone());
    let mut mgr = AccountManager::default();
    let err = mgr
        .update_account(&mut store, "acct_missing", &json!({ "priority": 1001 }))
        .unwrap_err();
    assert_eq!(
        (err.code.as_str(), err.http_status()),
        ("ACCOUNT_NOT_FOUND", 404)
    );
    // A closed store refuses to save; the edit must not survive in memory.
    store.unlock();
    let err = mgr
        .update_account(&mut store, "acct_1", &json!({ "label": "Renamed" }))
        .unwrap_err();
    assert_eq!(err.code, "STATE_CLOSED");
    assert_eq!(store.data.accounts, vec![original]);
    drop(store);
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn replace_pending_login_releases_fixed_loopback_port_and_abandoned_listener_does_not_wedge()
{
    let base = std::env::temp_dir()
        .canonicalize()
        .unwrap_or_else(|_| std::env::temp_dir());
    let dir = base.join(format!("gateway-replace-port-test-{}", random_hex(8)));
    let mut store = StateStore::open(&dir, None, OpenMode::CreateIfMissing).unwrap();
    store.runtime_oauth_profile = parse_oauth_profile_from_env(&EnvSnapshot::from_pairs([
        (
            "GATEWAY_OAUTH_CLIENT_ID",
            "123456-mockclient.apps.googleusercontent.com",
        ),
        ("GATEWAY_OAUTH_CLIENT_SECRET", "mock-client-secret"),
    ]))
    .unwrap();
    let probe = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let fixed_port = probe.local_addr().unwrap().port();
    drop(probe);

    let store_mu = Arc::new(Mutex::new(store));
    let accounts_mu = Arc::new(Mutex::new(AccountManager::new(
        "127.0.0.1".into(),
        fixed_port,
        "http://127.0.0.1:9/token".into(),
    )));

    let first = start_login_with_loopback_opts(
        Arc::clone(&store_mu),
        Arc::clone(&accounts_mu),
        EnvSnapshot::default(),
        Some("First"),
        None,
        false,
        false,
        None,
    )
    .await
    .unwrap();
    let first_id = first["id"].as_str().unwrap().to_string();
    assert_eq!(
        first["callbackUrl"],
        format!("http://localhost:{fixed_port}")
    );

    // Replacing must await the aborted task so the same fixed port can be rebound immediately.
    let second = start_login_with_loopback_opts(
        Arc::clone(&store_mu),
        Arc::clone(&accounts_mu),
        EnvSnapshot::default(),
        Some("Second"),
        None,
        false,
        true,
        None,
    )
    .await
    .unwrap();
    let second_id = second["id"].as_str().unwrap().to_string();
    assert_ne!(first_id, second_id);
    assert_eq!(
        second["callbackUrl"],
        format!("http://localhost:{fixed_port}")
    );
    assert_eq!(
        accounts_mu.lock().unwrap().get_flow(&first_id).unwrap()["status"],
        "cancelled"
    );

    // If a listener exits unexpectedly while its flow is still pending, it must not wedge logins.
    let second_handle = accounts_mu
        .lock()
        .unwrap()
        .flow_listeners
        .remove(&second_id);
    if let Some(h) = second_handle {
        h.abort();
        let _ = h.await;
    }
    accounts_mu
        .lock()
        .unwrap()
        .finish_abandoned_listener(&second_id);
    let after = accounts_mu.lock().unwrap().get_flow(&second_id).unwrap();
    assert_eq!(after["status"], "failed");
    assert_eq!(after["errorCode"], "OAUTH_LISTENER_UNAVAILABLE");

    // A fresh non-replace login succeeds immediately once the abandoned listener cleaned up.
    let third = start_login_with_loopback_opts(
        Arc::clone(&store_mu),
        Arc::clone(&accounts_mu),
        EnvSnapshot::default(),
        Some("Third"),
        None,
        false,
        false,
        None,
    )
    .await
    .unwrap();
    let third_id = third["id"].as_str().unwrap().to_string();
    let handle = accounts_mu
        .lock()
        .unwrap()
        .take_flow_cancel(&third_id)
        .unwrap();
    if let Some(h) = handle {
        h.abort();
        let _ = h.await;
    }

    drop(store_mu);
    std::fs::remove_dir_all(dir).unwrap();
}

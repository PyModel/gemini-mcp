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

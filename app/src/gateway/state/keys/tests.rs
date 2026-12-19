use super::*;
use crate::gateway::state::OpenMode;
use crate::gateway::state::key_policy::{parse_key_create, parse_key_patch};

const T0: u64 = 1_800_000_000_000;

struct TempStore {
    store: StateStore,
    dir: std::path::PathBuf,
}

impl Drop for TempStore {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn temp_store() -> TempStore {
    let base = std::env::temp_dir()
        .canonicalize()
        .unwrap_or_else(|_| std::env::temp_dir());
    let dir = base.join(format!("gemini-keys-{}", random_hex(8)));
    let mut store = StateStore::open(&dir, None, OpenMode::CreateIfMissing).unwrap();
    store.data.accounts = vec![json!({ "id": "acct_a" }), json!({ "id": "acct_b" })];
    TempStore { store, dir }
}

fn issue(store: &mut StateStore, body: &Value) -> String {
    let req = parse_key_create(body, T0).unwrap();
    store.create_keys(&req).unwrap()[0]["key"]
        .as_str()
        .unwrap()
        .to_string()
}

fn record(store: &StateStore, secret: &str) -> ApiKeyRecord {
    let hash = sha256_hex(secret);
    store
        .data
        .keys
        .iter()
        .find(|k| k.hash == hash)
        .cloned()
        .unwrap()
}

fn on_disk(store: &StateStore) -> Value {
    serde_json::from_str(&std::fs::read_to_string(&store.file).unwrap()).unwrap()
}

#[test]
fn state_short_circuits_in_declared_order() {
    let (base, _) = ApiKeyRecord::new("k".into(), &KeyLimits::default(), T0);
    let with = |edit: &dyn Fn(&mut ApiKeyRecord)| {
        let mut rec = base.clone();
        edit(&mut rec);
        rec
    };
    let all_bad = with(&|r| {
        r.enabled = false;
        r.expires_at = Some(T0);
        r.request_limit = Some(1);
        r.request_count = 1;
        r.duration_days = None;
    });
    assert_eq!(all_bad.state_at(T0), KeyState::Disabled);
    let expired_quota = with(&|r| {
        r.expires_at = Some(T0);
        r.request_limit = Some(1);
        r.request_count = 3;
    });
    assert_eq!(expired_quota.state_at(T0 - 1), KeyState::QuotaExceeded);
    assert_eq!(expired_quota.state_at(T0), KeyState::Expired);
    let pending_quota = with(&|r| {
        r.duration_days = Some(1);
        r.request_limit = Some(2);
        r.request_count = 2;
    });
    assert_eq!(pending_quota.state_at(T0), KeyState::QuotaExceeded);
    let pending = with(&|r| r.duration_days = Some(1));
    assert_eq!(
        pending.state_at(u64::MAX),
        KeyState::Pending,
        "pending never expires"
    );
    let active = with(&|r| {
        r.duration_days = Some(2);
        r.activated_at = Some(T0);
    });
    assert_eq!(active.effective_expires_at(), Some(T0 + 2 * DAY_MS));
    assert_eq!(active.state_at(T0 + 2 * DAY_MS - 1), KeyState::Valid);
    assert_eq!(active.state_at(T0 + 2 * DAY_MS), KeyState::Expired);
    assert_eq!(base.state_at(u64::MAX), KeyState::Valid);
    for (state, code) in [
        (KeyState::Disabled, Some("API_KEY_DISABLED")),
        (KeyState::Expired, Some("API_KEY_EXPIRED")),
        (KeyState::QuotaExceeded, Some("API_KEY_QUOTA_EXCEEDED")),
        (KeyState::Pending, None),
        (KeyState::Valid, None),
    ] {
        let denial = state.denial();
        assert_eq!(denial.as_ref().map(|f| f.code.as_str()), code);
        assert!(denial.is_none_or(|f| f.http_status() == 401));
    }
}

#[test]
fn lazy_activation_is_saved_at_first_use_and_expires_from_it() {
    let mut t = temp_store();
    let secret = issue(
        &mut t.store,
        &json!({ "label": "trial", "durationDays": 3 }),
    );
    let first_use = T0 + 5 * DAY_MS;
    t.store.authenticate_at(&secret, first_use).unwrap();
    let saved = on_disk(&t.store);
    let saved_key = saved["keys"]
        .as_array()
        .unwrap()
        .iter()
        .find(|k| k["hash"] == sha256_hex(&secret))
        .cloned()
        .unwrap();
    assert_eq!(saved_key["activatedAt"], json!(first_use), "{saved_key}");
    let expiry = first_use + 3 * DAY_MS;
    assert!(t.store.authenticate_at(&secret, expiry - 1).is_ok());
    let err = t.store.authenticate_at(&secret, expiry).unwrap_err();
    assert_eq!(
        (err.code.as_str(), err.http_status()),
        ("API_KEY_EXPIRED", 401)
    );
    let rec = record(&t.store, &secret);
    assert_eq!((rec.activated_at, rec.request_count), (Some(first_use), 2));
}

#[test]
fn failed_activation_save_rejects_the_request_and_restores_the_record() {
    let mut t = temp_store();
    let secret = issue(
        &mut t.store,
        &json!({ "label": "trial", "durationDays": 1 }),
    );
    t.store.unlock();
    let err = t.store.authenticate_at(&secret, T0).unwrap_err();
    assert_eq!(err.code, "STATE_CLOSED");
    let rec = record(&t.store, &secret);
    assert_eq!(
        (rec.activated_at, rec.request_count, rec.last_used_at),
        (None, 0, None)
    );
}

#[test]
fn request_limit_admits_until_the_count_reaches_it_and_denials_do_not_count() {
    let mut t = temp_store();
    let secret = issue(
        &mut t.store,
        &json!({ "label": "metered", "requestLimit": 2 }),
    );
    let grant = t.store.authenticate_at(&secret, T0).unwrap();
    assert_eq!(
        (grant.allowed_models, grant.bound_account_ids),
        (None, None)
    );
    t.store.authenticate_at(&secret, T0).unwrap();
    for _ in 0..3 {
        let err = t.store.authenticate_at(&secret, T0).unwrap_err();
        assert_eq!(err.code, "API_KEY_QUOTA_EXCEEDED");
    }
    assert_eq!(record(&t.store, &secret).request_count, 2);
    assert_eq!(
        t.store.authenticate_at("gsk_unknown", T0).unwrap_err().code,
        "INVALID_API_KEY"
    );
    let id = record(&t.store, &secret).id;
    t.store.reset_key_usage(&id).unwrap();
    assert!(t.store.authenticate_at(&secret, T0).is_ok());
}

#[test]
fn grants_carry_canonical_models_and_bound_accounts() {
    let mut t = temp_store();
    let secret = issue(
        &mut t.store,
        &json!({ "label": "scoped", "allowedModels": ["gemini-4-neon"], "boundAccountIds": ["acct_b"] }),
    );
    let grant = t.store.authenticate_at(&secret, T0).unwrap();
    assert_eq!(grant.allowed_models, Some(vec!["gemini-neon".to_string()]));
    assert_eq!(
        grant.bound_account_ids,
        Some(BTreeSet::from(["acct_b".to_string()]))
    );
}

#[test]
fn flush_writes_pending_usage_once() {
    let mut t = temp_store();
    let secret = issue(&mut t.store, &json!({ "label": "busy" }));
    t.store.authenticate_at(&secret, T0).unwrap();
    t.store.authenticate_at(&secret, T0 + 1).unwrap();
    let hash = sha256_hex(&secret);
    let count_on_disk = |store: &StateStore| {
        on_disk(store)["keys"]
            .as_array()
            .unwrap()
            .iter()
            .find(|k| k["hash"] == hash)
            .map(|k| k["requestCount"].clone())
            .unwrap()
    };
    assert_eq!(
        count_on_disk(&t.store),
        Value::Null,
        "counts wait for the flush"
    );
    t.store.flush_key_usage().unwrap();
    assert_eq!(count_on_disk(&t.store), json!(2));
    assert!(
        !t.store
            .key_usage_dirty
            .load(std::sync::atomic::Ordering::Acquire)
    );
    t.store.unlock();
    t.store.flush_key_usage().unwrap();
    t.store.authenticate_at(&secret, T0 + 2).unwrap();
    assert_eq!(t.store.flush_key_usage().unwrap_err().code, "STATE_CLOSED");
    assert!(
        t.store
            .key_usage_dirty
            .load(std::sync::atomic::Ordering::Acquire),
        "a failed flush retries later"
    );
}

#[test]
fn batch_create_numbers_labels_and_rolls_back_every_key_when_the_save_fails() {
    let mut t = temp_store();
    let req = parse_key_create(&json!({ "label": "ci", "count": 3 }), T0).unwrap();
    let issued = t.store.create_keys(&req).unwrap();
    let labels: Vec<&str> = issued
        .iter()
        .map(|k| k["label"].as_str().unwrap())
        .collect();
    assert_eq!(labels, ["ci-1", "ci-2", "ci-3"]);
    let single = parse_key_create(&json!({ "label": "solo", "count": 1 }), T0).unwrap();
    assert_eq!(t.store.create_keys(&single).unwrap()[0]["label"], "solo");

    let before = t.store.data.keys.len();
    t.store.unlock();
    assert_eq!(t.store.create_keys(&req).unwrap_err().code, "STATE_CLOSED");
    assert_eq!(
        t.store.data.keys.len(),
        before,
        "no key is issued when the save fails"
    );
}

#[test]
fn batch_create_enforces_the_active_key_cap_and_known_accounts() {
    let mut t = temp_store();
    let fifty = parse_key_create(&json!({ "label": "bulk", "count": 50 }), T0).unwrap();
    for _ in 0..5 {
        t.store.create_keys(&fifty).unwrap();
    }
    let seven = parse_key_create(&json!({ "label": "more", "count": 7 }), T0).unwrap();
    assert_eq!(t.store.create_keys(&seven).unwrap_err().code, "KEY_LIMIT");
    let six = parse_key_create(&json!({ "label": "more", "count": 6 }), T0).unwrap();
    assert_eq!(t.store.create_keys(&six).unwrap().len(), 6);
    let ghost =
        parse_key_create(&json!({ "label": "g", "boundAccountIds": ["acct_x"] }), T0).unwrap();
    let err = t.store.create_keys(&ghost).unwrap_err();
    assert_eq!(
        (err.code.as_str(), err.http_status()),
        ("UNKNOWN_ACCOUNT_ID", 400)
    );
}

#[test]
fn patch_clears_activation_with_duration_and_rejects_resulting_conflicts() {
    let mut t = temp_store();
    let secret = issue(&mut t.store, &json!({ "label": "edit", "durationDays": 2 }));
    t.store.authenticate_at(&secret, T0).unwrap();
    let id = record(&t.store, &secret).id;
    let conflict = parse_key_patch(&json!({ "expiresAt": T0 + DAY_MS }), T0).unwrap();
    assert_eq!(
        t.store.patch_key(&id, &conflict).unwrap_err().code,
        "KEY_EXPIRY_CONFLICT"
    );
    assert_eq!(record(&t.store, &secret).activated_at, Some(T0), "restored");
    let swap = parse_key_patch(
        &json!({ "expiresAt": T0 + DAY_MS, "clear": ["durationDays"] }),
        T0,
    )
    .unwrap();
    let entry = t.store.patch_key(&id, &swap).unwrap();
    assert_eq!(
        (
            &entry["durationDays"],
            &entry["activatedAt"],
            &entry["expiresAt"]
        ),
        (&Value::Null, &Value::Null, &json!(T0 + DAY_MS))
    );
    let missing = t.store.patch_key("key_missing", &swap).unwrap_err();
    assert_eq!(missing.code, "KEY_NOT_FOUND");
}

#[test]
fn automatic_client_setup_picks_only_unrestricted_keys() {
    let mut t = temp_store();
    issue(
        &mut t.store,
        &json!({ "label": "limited", "requestLimit": 5 }),
    );
    issue(&mut t.store, &json!({ "label": "off", "enabled": false }));
    assert_eq!(t.store.first_unrestricted_key_secret(), None);
    let open = issue(&mut t.store, &json!({ "label": "open" }));
    assert_eq!(t.store.first_unrestricted_key_secret(), Some(open));
}

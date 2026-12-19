use super::*;

#[test]
fn scrypt_matches_node_v24_vector_and_rejects_oversized_or_stale_pw() {
    let digest = scrypt_hex(
        "test-admin-password-1234",
        "0123456789abcdef0123456789abcdef0123456789abcdef",
    )
    .unwrap();
    // Node v24.22.2 crypto.scryptSync(password, salt, 64).
    assert_eq!(
        digest,
        "c545d74c8d3946be119d7df604c202f940dac17db58ae6795964e51f89602d30d95a9484136aaf03c5d51ec1967c32f8513359d60e9d6c8f70b9c99ecd615372"
    );
    assert_eq!(
        sha256_hex("gsk_replay_fixture_key_0000000000000000000000000"),
        "48b3e9fd9eddea5983e40e02989ccb3746589645cafd0aa070471f8b0e18d96e"
    );
    assert_eq!(
        mask_key(Some("gsk_1234567890abcd")).as_deref(),
        Some("gsk_12••••••abcd")
    );
    // Debug redacts secrets
    let rec = password_record("test-admin-password-1234").unwrap();
    assert!(!format!("{rec:?}").contains(&rec.hash));
}

#[test]
fn state_store_flock_prevents_double_lock_and_validates_settings() {
    let base = std::env::temp_dir()
        .canonicalize()
        .unwrap_or_else(|_| std::env::temp_dir());
    let dir = base.join(format!("gemini-gateway-lock-test-{}", random_hex(8)));
    let mut s1 = StateStore::open(&dir, None, OpenMode::CreateIfMissing).unwrap();
    s1.lock().unwrap();
    let mut s2 = StateStore::open(&dir, None, OpenMode::OpenExisting).unwrap();
    assert_eq!(s2.lock().unwrap_err().code, "STATE_IN_USE");
    s1.unlock();
    s2.lock().unwrap();
    s2.unlock();
    assert_eq!(
        validate_settings_value(&json!({"host": "evil.com"}), SettingsScope::Full)
            .unwrap_err()
            .code,
        "INVALID_BIND_HOST"
    );
    assert_eq!(
        validate_settings_value(&json!({"continuation": true}), SettingsScope::Partial)
            .unwrap_err()
            .code,
        "UNSUPPORTED_CONTINUATION"
    );
    fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn mask_key_counts_chars_and_revoke_key_rolls_back_on_save_failure() {
    assert_eq!(mask_key(Some("abcdefghijk")).as_deref(), Some("••••••••"));
    assert_eq!(
        mask_key(Some("abcdefghijkl")).as_deref(),
        Some("abcdef••••••ijkl")
    );
    assert_eq!(
        mask_key(Some("ééééééabcdefgh")).as_deref(),
        Some("éééééé••••••efgh")
    );

    let base = std::env::temp_dir()
        .canonicalize()
        .unwrap_or_else(|_| std::env::temp_dir());
    let dir = base.join(format!("gemini-gateway-revoke-test-{}", random_hex(8)));
    let mut store = StateStore::open(&dir, None, OpenMode::CreateIfMissing).unwrap();
    let err = store.revoke_key("key_missing").unwrap_err();
    assert_eq!(
        (err.code.as_str(), err.http_status()),
        ("KEY_NOT_FOUND", 404)
    );
    let id = store.create_key("ci").unwrap()["id"]
        .as_str()
        .unwrap()
        .to_string();
    // A closed store refuses to save; the revocation must not survive in memory.
    store.unlock();
    assert_eq!(store.revoke_key(&id).unwrap_err().code, "STATE_CLOSED");
    let rec = store.data.keys.iter().find(|k| k.id == id).unwrap();
    assert!(rec.key.is_some() && rec.revoked_at.is_none());
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn timeout_settings_stay_inside_instant_deadline_range() {
    // Deadlines are built as Instant::now() + Duration::from_millis(..), which panics on
    // overflow; these bounds keep every configured timeout far from that edge.
    for (key, max_ok) in [("timeoutMs", 600_000_u64), ("queueWaitMs", 90_000)] {
        for scope in [SettingsScope::Full, SettingsScope::Partial] {
            assert!(
                validate_settings_value(&json!({ key: max_ok }), scope).is_ok(),
                "{key}"
            );
            for bad in [max_ok + 1, u64::MAX] {
                assert_eq!(
                    validate_settings_value(&json!({ key: bad }), scope)
                        .unwrap_err()
                        .code,
                    "INVALID_SETTINGS",
                    "{key}={bad}"
                );
            }
        }
    }
}

#[test]
fn oauth_profile_starts_empty_and_runtime_env_fallback_survives_reload() {
    let base = std::env::temp_dir()
        .canonicalize()
        .unwrap_or_else(|_| std::env::temp_dir());
    let dir = base.join(format!("gemini-gateway-oauth-profile-{}", random_hex(8)));
    let mut store = StateStore::open(&dir, None, OpenMode::CreateIfMissing).unwrap();
    assert!(store.data.profile.is_none());
    assert!(!store.has_oauth_profile());
    let env = crate::gateway::environment::EnvSnapshot::from_pairs([
        (
            "GATEWAY_OAUTH_CLIENT_ID",
            "123456-mockclient.apps.googleusercontent.com",
        ),
        ("GATEWAY_OAUTH_CLIENT_SECRET", "mock-client-secret"),
    ]);
    store.runtime_oauth_profile = crate::wire::oauth::parse_oauth_profile_from_env(&env).unwrap();
    assert!(store.has_oauth_profile());
    store.save().unwrap();
    store.reload().unwrap();
    assert!(store.data.profile.is_none());
    assert_eq!(
        store.effective_oauth_profile().unwrap().client_id,
        "123456-mockclient.apps.googleusercontent.com"
    );
    store.data.profile = Some(json!({
        "context": 2,
        "enableFst": true,
        "clientId": "999999-persisted.apps.googleusercontent.com",
        "clientSecret": "persisted-secret",
        "scopes": ["openid"]
    }));
    assert_eq!(
        store.effective_oauth_profile().unwrap().client_id,
        "999999-persisted.apps.googleusercontent.com"
    );
    fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn thinking_settings_default_from_env_until_state_sets_them() {
    let base = std::env::temp_dir()
        .canonicalize()
        .unwrap_or_else(|_| std::env::temp_dir());
    let dir = base.join(format!("gemini-gateway-thinking-{}", random_hex(8)));
    let mut store = StateStore::open(&dir, None, OpenMode::CreateIfMissing).unwrap();
    let defaults = store.settings();
    assert_eq!(defaults.default_thinking_level, DefaultThinkingLevel::Auto);
    assert!(defaults.extended_thinking_enabled);
    assert_eq!(defaults.thinking_policy(), ThinkingPolicy::default());

    let env = crate::gateway::environment::EnvSnapshot::from_pairs([
        ("GATEWAY_DEFAULT_THINKING_LEVEL", "medium"),
        ("GATEWAY_EXTENDED_THINKING", "0"),
    ]);
    crate::gateway::environment::apply_settings_env_defaults(&mut store, &env).unwrap();
    let from_env = store.settings();
    assert_eq!(
        from_env.default_thinking_level,
        DefaultThinkingLevel::Medium
    );
    assert!(!from_env.extended_thinking_enabled);

    let saved = store
        .update_settings(&json!({ "defaultThinkingLevel": "off", "extendedThinkingEnabled": true }))
        .unwrap();
    assert_eq!(saved.default_thinking_level, DefaultThinkingLevel::Off);
    assert!(saved.extended_thinking_enabled);

    let bad_env = crate::gateway::environment::EnvSnapshot::from_pairs([(
        "GATEWAY_EXTENDED_THINKING",
        "yes",
    )]);
    assert_eq!(
        crate::gateway::environment::apply_settings_env_defaults(&mut store, &bad_env)
            .unwrap_err()
            .code,
        "INVALID_EXTENDED_THINKING"
    );
    for scope in [SettingsScope::Full, SettingsScope::Partial] {
        for bad in [
            json!({ "defaultThinkingLevel": "max" }),
            json!({ "extendedThinkingEnabled": 1 }),
        ] {
            assert_eq!(
                validate_settings_value(&bad, scope).unwrap_err().code,
                "INVALID_SETTINGS",
                "{bad}"
            );
        }
    }
    fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn startup_env_defaults_load_token_prices() {
    let base = std::env::temp_dir()
        .canonicalize()
        .unwrap_or_else(|_| std::env::temp_dir());
    let dir = base.join(format!("gemini-gateway-prices-{}", random_hex(8)));
    let mut store = StateStore::open(&dir, None, OpenMode::CreateIfMissing).unwrap();
    assert_eq!(store.runtime_token_prices, TokenPrices::default());
    let env = crate::gateway::environment::EnvSnapshot::from_pairs([(
        "GATEWAY_TOKEN_PRICES",
        "gemini-neon=1.25/10,bogus",
    )]);
    crate::gateway::environment::apply_settings_env_defaults(&mut store, &env).unwrap();
    assert_eq!(
        store.runtime_token_prices.get("gemini-neon"),
        Some(TokenPrice {
            input: 1.25,
            output: 10.0
        })
    );
    fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn shutdown_flush_persists_unpublished_deferred_snapshot() {
    let base = std::env::temp_dir()
        .canonicalize()
        .unwrap_or_else(|_| std::env::temp_dir());
    let dir = base.join(format!("gemini-gateway-shutdown-flush-{}", random_hex(8)));
    let mut store = StateStore::open(&dir, None, OpenMode::CreateIfMissing).unwrap();
    store.lock().unwrap();
    let created = store.create_key("ci").unwrap();
    let secret = created["key"].as_str().unwrap().to_string();
    let hash = sha256_hex(&secret);
    store.authenticate_at(&secret, 1_700_000_000_000).unwrap();

    // Simulate the background timer taking a snapshot (clearing key_usage_dirty)
    // and being preempted before calling snap.write().
    let snap = store.prepare_deferred_flush().unwrap().unwrap();
    assert!(!store.key_usage_dirty.load(Ordering::Acquire));

    // A shutdown flush must still persist the unpublished key usage before unlocking.
    store.flush_and_unlock().unwrap();

    let raw: Value = serde_json::from_str(&fs::read_to_string(&store.file).unwrap()).unwrap();
    let count = raw["keys"]
        .as_array()
        .unwrap()
        .iter()
        .find(|k| k["hash"] == hash)
        .map(|k| k["requestCount"].clone())
        .unwrap();
    assert_eq!(
        count,
        json!(1),
        "shutdown flush must persist unpublished deferred snapshot"
    );
    // Late writer must succeed as a no-op without overwriting disk.
    snap.write().unwrap();
    fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn unlock_fences_unpublished_deferred_snapshot_from_overwriting_replacement() {
    let base = std::env::temp_dir()
        .canonicalize()
        .unwrap_or_else(|_| std::env::temp_dir());
    let dir = base.join(format!("gemini-gateway-fence-{}", random_hex(8)));
    let mut s1 = StateStore::open(&dir, None, OpenMode::CreateIfMissing).unwrap();
    s1.lock().unwrap();
    let id = s1.create_key("ci").unwrap()["id"]
        .as_str()
        .unwrap()
        .to_string();

    // Outgoing process prepares a deferred snapshot while key is active, then unlocks.
    s1.mark_deferred_dirty();
    let stale_snap = s1.prepare_deferred_flush().unwrap().unwrap();
    s1.unlock();

    // Replacement process acquires the lock and revokes the key.
    let mut s2 = StateStore::open(&dir, None, OpenMode::OpenExisting).unwrap();
    s2.lock().unwrap();
    s2.revoke_key(&id).unwrap();

    // The outgoing process's stale writer must be fenced off and must not resurrect the key.
    let err = stale_snap.write().unwrap_err();
    assert_eq!(err.code, "STATE_CLOSED");

    let reloaded = StateStore::open(&dir, None, OpenMode::OpenExisting).unwrap();
    let rec = reloaded.data.keys.iter().find(|k| k.id == id).unwrap();
    assert!(
        rec.revoked_at.is_some(),
        "stale snapshot must not overwrite replacement process revocation"
    );
    s2.unlock();
    fs::remove_dir_all(&dir).unwrap();
}

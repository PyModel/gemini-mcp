#![cfg(test)]

//! Per-key limits on gateway API keys: derived state and its short-circuit order, denial codes in
//! each protocol's error format, request counting, lazy activation, restart persistence, the
//! legacy `state.json` round trip and the Admin API create/patch/reset contract.

mod key_support;
mod support;

use std::sync::Arc;

use axum::http::StatusCode;
use gemini_gateway::gateway::state::{OpenMode, StateStore, now_ms};
use key_support::{Harness, ORIGIN, chat, harness, harness_in, two_accounts};
use serde_json::{Value, json};
use support::TempDir;
use tokio::sync::Barrier;

const DAY_MS: u64 = 86_400_000;

/// Seeds `state/state.json` with one key carrying raw policy fields, as a stored file or an
/// earlier gateway run could hold them, and returns the key's plaintext.
fn seed_key(tmp: &TempDir, label: &str, fields: &Value) -> String {
    let mut store = StateStore::open(
        &tmp.path().join("state"),
        Some("adminpass123456"),
        OpenMode::CreateIfMissing,
    )
    .unwrap();
    let secret = store.create_key(label).unwrap()["key"]
        .as_str()
        .unwrap()
        .to_string();
    let mut records = serde_json::to_value(&store.data.keys).unwrap();
    let rec = records.as_array_mut().unwrap().last_mut().unwrap();
    for (k, v) in fields.as_object().unwrap() {
        rec[k.as_str()] = v.clone();
    }
    store.data.keys = serde_json::from_value(records).unwrap();
    store.save().unwrap();
    secret
}

fn bearer(secret: &str) -> String {
    format!("Bearer {secret}")
}

async fn chat_status(h: &Harness, secret: &str) -> (StatusCode, Value) {
    let auth = bearer(secret);
    h.call(
        "POST",
        "/v1/chat/completions",
        ("Authorization", auth.as_str()),
        Some(&chat("gemini-neon")),
    )
    .await
}

const LEGACY_STATE: &str = r#"{
  "version": 1,
  "admin": null,
  "settings": {
    "host": "127.0.0.1",
    "port": 47821
  },
  "accounts": [],
  "keys": [
    {
      "id": "key_0123456789abcdef0123",
      "label": "Legacy",
      "key": "gsk_legacy0000000000000000000000000000000000",
      "hash": "48b3e9fd9eddea5983e40e02989ccb3746589645cafd0aa070471f8b0e18d96e",
      "createdAt": 1700000000000,
      "lastUsedAt": null,
      "revokedAt": null
    },
    {
      "id": "key_fedcba9876543210fedc",
      "label": "Retired",
      "hash": "0000000000000000000000000000000000000000000000000000000000000000",
      "createdAt": 1700000000000,
      "lastUsedAt": 1700000001000,
      "revokedAt": 1700000002000
    }
  ],
  "profile": null
}"#;

#[test]
fn state_json_round_trips_legacy_keys_unchanged_and_keeps_policy_fields() {
    let tmp = TempDir::new("keys-legacy");
    let dir = tmp.path().join("state");
    drop(StateStore::open(&dir, None, OpenMode::CreateIfMissing).unwrap());
    std::fs::write(dir.join("state.json"), LEGACY_STATE).unwrap();
    let store = StateStore::open(&dir, None, OpenMode::OpenExisting).unwrap();
    store.save().unwrap();
    let after = std::fs::read_to_string(dir.join("state.json")).unwrap();
    assert_eq!(
        after, LEGACY_STATE,
        "an untouched legacy file must round-trip byte for byte"
    );
    drop(store);

    let mut doc: Value = serde_json::from_str(LEGACY_STATE).unwrap();
    let policy = json!({
        "enabled": false, "expiresAt": 4_102_444_800_000u64, "requestLimit": 9,
        "requestCount": 4, "allowedModels": ["gemini-neon"], "boundAccountIds": ["acct_a"]
    });
    for (k, v) in policy.as_object().unwrap() {
        doc["keys"][0][k.as_str()] = v.clone();
    }
    doc["keys"][1]["durationDays"] = json!(30);
    doc["keys"][1]["activatedAt"] = json!(1_700_000_001_000u64);
    std::fs::write(
        dir.join("state.json"),
        serde_json::to_string_pretty(&doc).unwrap(),
    )
    .unwrap();
    let store = StateStore::open(&dir, None, OpenMode::OpenExisting).unwrap();
    store.save().unwrap();
    let reread: Value =
        serde_json::from_str(&std::fs::read_to_string(dir.join("state.json")).unwrap()).unwrap();
    assert_eq!(reread, doc, "policy fields must survive load and save");
}

#[tokio::test]
async fn request_limit_counts_each_authenticated_request_and_reset_usage_restores_access() {
    let h = harness("keys-limit", two_accounts(), None).await;
    let (id, secret) = h
        .issue_key(&json!({ "label": "metered", "requestLimit": 4 }))
        .await;
    let auth = bearer(&secret);
    let cred = ("Authorization", auth.as_str());
    let entry = h.key_entry(&id).await;
    assert_eq!(
        (
            &entry["state"],
            &entry["requestCount"],
            &entry["requestLimit"]
        ),
        (&json!("valid"), &json!(0), &json!(4)),
        "{entry}"
    );
    assert!(
        entry.get("key").is_none() && !entry.to_string().contains(&secret),
        "the list never returns plaintext: {entry}"
    );

    assert_eq!(
        h.call("GET", "/v1/models", cred, None).await.0,
        StatusCode::OK
    );
    let (status, _) = h
        .call(
            "POST",
            "/v1/chat/completions",
            cred,
            Some(&json!({ "model": 7 })),
        )
        .await;
    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "a rejected body still counts"
    );
    assert_eq!(chat_status(&h, &secret).await.0, StatusCode::OK);
    assert_eq!(h.key_entry(&id).await["requestCount"], 3);
    let (status, body) = chat_status(&h, &secret).await;
    assert_eq!(
        status,
        StatusCode::OK,
        "count = limit - 1 is admitted: {body}"
    );

    let entry = h.key_entry(&id).await;
    assert_eq!(
        (&entry["requestCount"], &entry["state"]),
        (&json!(4), &json!("quota_exceeded"))
    );
    let (status, body) = h.call("GET", "/v1/models", cred, None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{body}");
    assert_eq!(body["error"]["code"], "API_KEY_QUOTA_EXCEEDED");
    assert_eq!(body["error"]["type"], "authentication_error");
    assert!(
        body["error"]["message"]
            .as_str()
            .unwrap()
            .contains("request limit"),
        "{body}"
    );
    assert_eq!(
        h.key_entry(&id).await["requestCount"],
        4,
        "denials are not counted"
    );

    let reset = format!("/admin/api/keys/{id}/reset-usage");
    let (status, body) = h.admin("POST", &reset, Some(&json!({}))).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        (&body["requestCount"], &body["state"]),
        (&json!(0), &json!("valid"))
    );
    assert_eq!(chat_status(&h, &secret).await.0, StatusCode::OK);
    assert_eq!(h.key_entry(&id).await["requestCount"], 1);
}

#[tokio::test]
async fn disabled_toggle_rejects_every_protocol_in_its_own_format_without_banning_the_ip() {
    let h = harness("keys-disabled", two_accounts(), None).await;
    let (id, secret) = h.issue_key(&json!({ "label": "toggle" })).await;
    let path = format!("/admin/api/keys/{id}");
    let (status, body) = h
        .admin("PATCH", &path, Some(&json!({ "enabled": false })))
        .await;
    assert_eq!(
        (status, &body["state"]),
        (StatusCode::OK, &json!("disabled")),
        "{body}"
    );

    let auth = bearer(&secret);
    let openai_routes = [
        ("GET", "/v1/models", None),
        ("GET", "/openai/v1/models", None),
        ("GET", "/v1/models/gemini-neon", None),
        ("POST", "/v1/chat/completions", Some(chat("gemini-neon"))),
        (
            "POST",
            "/v1/responses",
            Some(json!({ "model": "gemini-neon", "input": "hi" })),
        ),
        (
            "POST",
            "/v1/images/generations",
            Some(json!({ "prompt": "a cat" })),
        ),
        (
            "POST",
            "/mcp",
            Some(json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list" })),
        ),
        ("GET", "/sse", None),
    ];
    for (method, uri, body) in &openai_routes {
        let (status, reply) = h
            .call(method, uri, ("Authorization", auth.as_str()), body.as_ref())
            .await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{uri}: {reply}");
        assert_eq!(reply["error"]["code"], "API_KEY_DISABLED", "{uri}: {reply}");
        assert!(
            reply["error"]["message"]
                .as_str()
                .unwrap()
                .contains("disabled"),
            "{uri}: {reply}"
        );
    }
    for (uri, body) in [
        (
            "/v1/messages",
            Some(
                json!({ "model": "gemini-neon", "max_tokens": 8, "messages": [{ "role": "user", "content": "hi" }] }),
            ),
        ),
        ("/claude/v1/models", None),
    ] {
        let method = if body.is_some() { "POST" } else { "GET" };
        let (status, reply) = h
            .call(method, uri, ("x-api-key", secret.as_str()), body.as_ref())
            .await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{uri}: {reply}");
        assert_eq!(reply["type"], "error", "{uri}: {reply}");
        assert_eq!(
            reply["error"]["type"], "authentication_error",
            "{uri}: {reply}"
        );
        assert!(
            reply["error"]["message"]
                .as_str()
                .unwrap()
                .starts_with("API_KEY_DISABLED"),
            "{uri}: {reply}"
        );
    }
    for (method, uri) in [
        ("GET", "/v1beta/models"),
        ("POST", "/v1beta/models/gemini-neon:generateContent"),
    ] {
        let body = json!({ "contents": [{ "role": "user", "parts": [{ "text": "hi" }] }] });
        let (status, reply) = h
            .call(
                method,
                uri,
                ("x-goog-api-key", secret.as_str()),
                (method == "POST").then_some(&body),
            )
            .await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{uri}: {reply}");
        assert_eq!(
            reply["error"]["status"], "UNAUTHENTICATED",
            "{uri}: {reply}"
        );
        assert!(
            reply["error"]["message"]
                .as_str()
                .unwrap()
                .starts_with("API_KEY_DISABLED"),
            "{uri}: {reply}"
        );
    }
    assert!(
        h.upstream.tokens().is_empty(),
        "denied keys never reach upstream"
    );

    let (status, body) = h
        .admin("PATCH", &path, Some(&json!({ "enabled": true })))
        .await;
    assert_eq!(
        (status, &body["state"]),
        (StatusCode::OK, &json!("valid")),
        "{body}"
    );
    let (status, body) = chat_status(&h, &secret).await;
    assert_eq!(
        status,
        StatusCode::OK,
        "more denials than the Fail2Ban threshold must not ban: {body}"
    );
    let (status, body) = chat_status(&h, "gsk_unknown_key_value").await;
    assert_eq!(
        (status, &body["error"]["code"]),
        (StatusCode::UNAUTHORIZED, &json!("INVALID_API_KEY"))
    );
}

#[tokio::test]
async fn derived_state_short_circuits_disabled_expired_quota_pending_valid() {
    let tmp = TempDir::new("keys-states");
    let now = now_ms();
    let past = now - DAY_MS;
    let cases = [
        (
            "all",
            json!({ "enabled": false, "expiresAt": past, "requestLimit": 1, "requestCount": 5 }),
            "disabled",
            Some("API_KEY_DISABLED"),
        ),
        (
            "expired_quota",
            json!({ "expiresAt": past, "requestLimit": 1, "requestCount": 5 }),
            "expired",
            Some("API_KEY_EXPIRED"),
        ),
        (
            "lapsed",
            json!({ "durationDays": 1, "activatedAt": now - 2 * DAY_MS }),
            "expired",
            Some("API_KEY_EXPIRED"),
        ),
        (
            "quota",
            json!({ "requestLimit": 2, "requestCount": 2, "durationDays": 3 }),
            "quota_exceeded",
            Some("API_KEY_QUOTA_EXCEEDED"),
        ),
        ("pending", json!({ "durationDays": 2 }), "pending", None),
        (
            "live",
            json!({ "durationDays": 1, "activatedAt": now - 3_600_000 }),
            "valid",
            None,
        ),
    ];
    let secrets: Vec<String> = cases
        .iter()
        .map(|(label, fields, _, _)| seed_key(&tmp, label, fields))
        .collect();
    let h = harness_in(tmp, two_accounts(), None).await;
    let (_, listed) = h.admin("GET", "/admin/api/keys", None).await;
    for ((label, _, state, code), secret) in cases.iter().zip(&secrets) {
        let entry = listed["keys"]
            .as_array()
            .unwrap()
            .iter()
            .find(|k| k["label"] == *label)
            .unwrap();
        assert_eq!(entry["state"], *state, "{label}: {entry}");
        let (status, body) = chat_status(&h, secret).await;
        match code {
            Some(code) => {
                assert_eq!(status, StatusCode::UNAUTHORIZED, "{label}: {body}");
                assert_eq!(body["error"]["code"], *code, "{label}");
            }
            None => assert_eq!(status, StatusCode::OK, "{label}: {body}"),
        }
    }
}

#[tokio::test]
async fn lazy_activation_is_persisted_before_the_first_response() {
    let h = harness("keys-activation", two_accounts(), None).await;
    let (id, secret) = h
        .issue_key(&json!({ "label": "trial", "durationDays": 7 }))
        .await;
    let entry = h.key_entry(&id).await;
    assert_eq!(
        (
            &entry["state"],
            &entry["durationDays"],
            &entry["activatedAt"]
        ),
        (&json!("pending"), &json!(7), &Value::Null),
        "{entry}"
    );
    let before = now_ms();
    assert_eq!(chat_status(&h, &secret).await.0, StatusCode::OK);
    let after = now_ms();

    let on_disk = h.state_file()["keys"]
        .as_array()
        .unwrap()
        .iter()
        .find(|k| k["id"] == id.as_str())
        .cloned()
        .unwrap();
    let activated = on_disk["activatedAt"]
        .as_u64()
        .expect("activatedAt written to state.json");
    assert!((before..=after).contains(&activated), "{on_disk}");
    let entry = h.key_entry(&id).await;
    assert_eq!(entry["state"], "valid");
    assert_eq!(entry["activatedAt"], activated);
    assert_eq!(entry["effectiveExpiresAt"], activated + 7 * DAY_MS);
    assert_eq!(chat_status(&h, &secret).await.0, StatusCode::OK);
    assert_eq!(
        h.key_entry(&id).await["activatedAt"],
        activated,
        "activation happens once"
    );
}

#[tokio::test]
async fn counts_and_activation_survive_a_graceful_restart() {
    let h = harness("keys-restart", two_accounts(), None).await;
    let (id, secret) = h
        .issue_key(&json!({ "label": "durable", "requestLimit": 10, "durationDays": 5 }))
        .await;
    for _ in 0..3 {
        assert_eq!(chat_status(&h, &secret).await.0, StatusCode::OK);
    }
    let activated = h.key_entry(&id).await["activatedAt"].clone();
    assert!(activated.is_u64(), "{activated}");
    let Harness { gw, tmp, .. } = h;
    gw.shutdown();
    drop(gw);

    let h = harness_in(tmp, two_accounts(), None).await;
    let entry = h.key_entry(&id).await;
    assert_eq!(
        (&entry["requestCount"], &entry["activatedAt"]),
        (&json!(3), &activated),
        "{entry}"
    );
    assert_eq!(chat_status(&h, &secret).await.0, StatusCode::OK);
    assert_eq!(h.key_entry(&id).await["requestCount"], 4);
}

#[tokio::test]
async fn two_in_flight_requests_both_count() {
    let barrier = Arc::new(Barrier::new(2));
    let h = harness("keys-concurrent", two_accounts(), Some(barrier)).await;
    let (id, secret) = h
        .issue_key(&json!({ "label": "parallel", "requestLimit": 2 }))
        .await;
    let (a, b) = tokio::join!(chat_status(&h, &secret), chat_status(&h, &secret));
    assert_eq!(
        (a.0, b.0),
        (StatusCode::OK, StatusCode::OK),
        "{} {}",
        a.1,
        b.1
    );
    assert_eq!(
        h.upstream.tokens().len(),
        2,
        "both turns were in flight together"
    );
    assert_eq!(h.key_entry(&id).await["requestCount"], 2);
    let (status, body) = chat_status(&h, &secret).await;
    assert_eq!(
        (status, &body["error"]["code"]),
        (StatusCode::UNAUTHORIZED, &json!("API_KEY_QUOTA_EXCEEDED"))
    );
}

#[tokio::test]
async fn admin_create_validates_policy_fields_and_issues_numbered_batches() {
    let h = harness("keys-create", two_accounts(), None).await;
    let future = now_ms() + 30 * DAY_MS;
    let rejected = [
        (json!({ "label": "x", "count": 0 }), "INVALID_KEY_COUNT"),
        (json!({ "label": "x", "count": 51 }), "INVALID_KEY_COUNT"),
        (json!({ "label": "x", "count": "2" }), "INVALID_KEY_COUNT"),
        (
            json!({ "label": "x", "expiresAt": future, "durationDays": 3 }),
            "KEY_EXPIRY_CONFLICT",
        ),
        (
            json!({ "label": "x", "expiresAt": now_ms() - 1 }),
            "INVALID_KEY_POLICY",
        ),
        (
            json!({ "label": "x", "durationDays": 0 }),
            "INVALID_KEY_POLICY",
        ),
        (
            json!({ "label": "x", "durationDays": 36_501 }),
            "INVALID_KEY_POLICY",
        ),
        (
            json!({ "label": "x", "requestLimit": 0 }),
            "INVALID_KEY_POLICY",
        ),
        (
            json!({ "label": "x", "requestLimit": -1 }),
            "INVALID_KEY_POLICY",
        ),
        (
            json!({ "label": "x", "enabled": "no" }),
            "INVALID_KEY_POLICY",
        ),
        (
            json!({ "label": "x", "allowedModels": [] }),
            "INVALID_KEY_POLICY",
        ),
        (
            json!({ "label": "x", "allowedModels": ["gpt-4"] }),
            "INVALID_KEY_POLICY",
        ),
        (
            json!({ "label": "x", "allowedModels": ["gemini-neon", "gemini-4-neon"] }),
            "INVALID_KEY_POLICY",
        ),
        (
            json!({ "label": "x", "boundAccountIds": ["acct_a", "acct_a"] }),
            "INVALID_KEY_POLICY",
        ),
        (
            json!({ "label": "x", "boundAccountIds": ["acct_missing"] }),
            "UNKNOWN_ACCOUNT_ID",
        ),
        (
            json!({ "label": "x", "requestCount": 3 }),
            "UNSUPPORTED_PARAMETER",
        ),
        (
            json!({ "label": "x".repeat(79), "count": 2 }),
            "INVALID_KEY_LABEL",
        ),
    ];
    for (spec, code) in &rejected {
        let (status, body) = h.admin("POST", "/admin/api/keys", Some(spec)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{spec}: {body}");
        assert_eq!(body["error"]["code"], *code, "{spec}: {body}");
    }

    let (status, legacy) = h
        .admin("POST", "/admin/api/keys", Some(&json!({ "label": "one" })))
        .await;
    assert_eq!(status, StatusCode::CREATED);
    let mut fields: Vec<&str> = legacy
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    fields.sort_unstable();
    assert_eq!(
        fields,
        ["copyable", "id", "key", "label", "preview"],
        "{legacy}"
    );

    let spec = json!({
        "label": "ci", "count": 3, "requestLimit": 5, "expiresAt": future,
        "allowedModels": ["gemini-4-neon", "gemini-hydrogen-high"], "boundAccountIds": ["acct_b"]
    });
    let (status, batch) = h.admin("POST", "/admin/api/keys", Some(&spec)).await;
    assert_eq!(status, StatusCode::CREATED, "{batch}");
    let issued = batch["keys"].as_array().unwrap();
    let labels: Vec<&str> = issued
        .iter()
        .map(|k| k["label"].as_str().unwrap())
        .collect();
    assert_eq!(labels, ["ci-1", "ci-2", "ci-3"]);
    let secrets: Vec<&str> = issued.iter().map(|k| k["key"].as_str().unwrap()).collect();
    let distinct: std::collections::BTreeSet<&&str> = secrets.iter().collect();
    assert!(distinct.len() == 3 && secrets.iter().all(|s| s.starts_with("gsk_")));
    let entry = h.key_entry(issued[1]["id"].as_str().unwrap()).await;
    assert_eq!(
        entry["allowedModels"],
        json!(["gemini-neon", "gemini-hydrogen"]),
        "{entry}"
    );
    assert_eq!(entry["boundAccountIds"], json!(["acct_b"]));
    assert_eq!(
        (&entry["requestLimit"], &entry["expiresAt"]),
        (&json!(5), &json!(future))
    );
    assert_eq!(chat_status(&h, secrets[2]).await.0, StatusCode::OK);
    let (_, listed) = h.admin("GET", "/admin/api/keys", None).await;
    assert!(
        secrets.iter().all(|s| !listed.to_string().contains(s)),
        "the list never returns plaintext"
    );
}

#[tokio::test]
async fn admin_patch_keeps_null_fields_clears_named_fields_and_checks_conflicts() {
    let h = harness("keys-patch", two_accounts(), None).await;
    let future = now_ms() + 30 * DAY_MS;
    let (id, _) = h
        .issue_key(&json!({
            "label": "edit", "requestLimit": 5, "expiresAt": future,
            "allowedModels": ["gemini-neon"], "boundAccountIds": ["acct_a"]
        }))
        .await;
    let path = format!("/admin/api/keys/{id}");
    let (status, body) = h
        .admin(
            "PATCH",
            &path,
            Some(&json!({ "requestLimit": null, "allowedModels": null, "enabled": null })),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        (
            &body["requestLimit"],
            &body["allowedModels"],
            &body["enabled"]
        ),
        (&json!(5), &json!(["gemini-neon"]), &json!(true)),
        "null leaves a field unchanged: {body}"
    );

    let (status, body) = h
        .admin("PATCH", &path, Some(&json!({ "clear": ["requestLimit", "boundAccountIds"], "allowedModels": ["gemini-carbon"] })))
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        (
            &body["requestLimit"],
            &body["boundAccountIds"],
            &body["allowedModels"],
            &body["expiresAt"]
        ),
        (
            &Value::Null,
            &Value::Null,
            &json!(["gemini-carbon"]),
            &json!(future)
        ),
        "{body}"
    );

    let rejected = [
        (
            json!({ "clear": ["enabled"] }),
            StatusCode::BAD_REQUEST,
            "INVALID_CLEAR_FIELD",
        ),
        (
            json!({ "clear": ["requestCount"] }),
            StatusCode::BAD_REQUEST,
            "INVALID_CLEAR_FIELD",
        ),
        (
            json!({ "clear": ["expiresAt", "expiresAt"] }),
            StatusCode::BAD_REQUEST,
            "INVALID_CLEAR_FIELD",
        ),
        (
            json!({ "clear": "expiresAt" }),
            StatusCode::BAD_REQUEST,
            "INVALID_CLEAR_FIELD",
        ),
        (
            json!({ "requestLimit": 3, "clear": ["requestLimit"] }),
            StatusCode::BAD_REQUEST,
            "INVALID_CLEAR_FIELD",
        ),
        (
            json!({ "durationDays": 3 }),
            StatusCode::BAD_REQUEST,
            "KEY_EXPIRY_CONFLICT",
        ),
        (
            json!({ "boundAccountIds": ["acct_missing"] }),
            StatusCode::BAD_REQUEST,
            "UNKNOWN_ACCOUNT_ID",
        ),
        (
            json!({ "label": "renamed" }),
            StatusCode::BAD_REQUEST,
            "UNSUPPORTED_PARAMETER",
        ),
    ];
    for (patch, status, code) in &rejected {
        let (got, body) = h.admin("PATCH", &path, Some(patch)).await;
        assert_eq!(
            (got, &body["error"]["code"]),
            (*status, &json!(code)),
            "{patch}: {body}"
        );
    }
    let (status, body) = h
        .admin(
            "PATCH",
            "/admin/api/keys/key_missing",
            Some(&json!({ "enabled": false })),
        )
        .await;
    assert_eq!(
        (status, &body["error"]["code"]),
        (StatusCode::NOT_FOUND, &json!("KEY_NOT_FOUND"))
    );

    let (status, body) = h
        .admin(
            "PATCH",
            &path,
            Some(&json!({ "durationDays": 3, "clear": ["expiresAt"] })),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        (&body["state"], &body["durationDays"], &body["expiresAt"]),
        (&json!("pending"), &json!(3), &Value::Null),
        "{body}"
    );
}

#[tokio::test]
async fn key_admin_routes_need_the_admin_session_and_csrf_and_never_count_usage() {
    let h = harness("keys-csrf", two_accounts(), None).await;
    let (id, secret) = h.issue_key(&json!({ "label": "guarded" })).await;
    let bearer = format!("Bearer {secret}");
    let key_count = || async {
        h.admin("GET", "/admin/api/keys", None).await.1["keys"]
            .as_array()
            .unwrap()
            .len()
    };
    let before = key_count().await;
    let routes = [
        (
            "PATCH",
            format!("/admin/api/keys/{id}"),
            json!({ "enabled": false }),
        ),
        (
            "POST",
            format!("/admin/api/keys/{id}/reset-usage"),
            json!({}),
        ),
        (
            "POST",
            "/admin/api/keys".to_string(),
            json!({ "label": "x", "count": 2 }),
        ),
    ];
    for (method, path, body) in &routes {
        let no_csrf = h
            .raw(
                method,
                path,
                &[("Cookie", h.cookie.as_str()), ("Origin", ORIGIN)],
                Some(body),
            )
            .await;
        assert_eq!(
            no_csrf.status(),
            StatusCode::FORBIDDEN,
            "{method} {path} without CSRF"
        );
        let with_key = h
            .raw(
                method,
                path,
                &[("Authorization", bearer.as_str()), ("Origin", ORIGIN)],
                Some(body),
            )
            .await;
        assert_eq!(
            with_key.status(),
            StatusCode::UNAUTHORIZED,
            "{method} {path} with an API key"
        );
    }
    let entry = h.key_entry(&id).await;
    assert_eq!(entry["enabled"], true, "{entry}");
    assert_eq!(
        entry["requestCount"], 0,
        "admin routes never count against a key: {entry}"
    );
    assert_eq!(key_count().await, before, "no key was issued");
}

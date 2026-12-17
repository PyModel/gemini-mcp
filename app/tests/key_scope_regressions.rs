#![cfg(test)]

//! Per-key model allowlists and bound accounts: disallowed models fail with `MODEL_NOT_ALLOWED`
//! before any upstream call on every protocol, model lists hide models the key may not use, and
//! bound keys route only to their accounts. MCP async tasks answer only the key that started
//! them.

mod key_support;
mod support;

use std::sync::Arc;

use axum::http::StatusCode;
use gemini_gateway::gateway::state::now_ms;
use key_support::{Harness, chat, harness, harness_in, two_accounts};
use serde_json::{Value, json};
use support::TempDir;
use tokio::sync::Barrier;

fn bearer(secret: &str) -> String {
    format!("Bearer {secret}")
}

fn mcp_call(tool: &str, arguments: &Value) -> Value {
    json!({
        "jsonrpc": "2.0", "id": 7, "method": "tools/call",
        "params": { "name": tool, "arguments": arguments }
    })
}

fn listed_ids(body: &Value, list: &str, field: &str) -> Vec<String> {
    body[list]
        .as_array()
        .unwrap_or(&Vec::new())
        .iter()
        .map(|m| m[field].as_str().unwrap().to_string())
        .collect()
}

#[tokio::test]
async fn disallowed_models_fail_before_upstream_on_every_protocol() {
    let h = harness("scope-models", two_accounts(), None).await;
    let (id, secret) = h
        .issue_key(&json!({ "label": "neon-only", "allowedModels": ["gemini-4-neon"] }))
        .await;
    let stored = h.state_file()["keys"]
        .as_array()
        .unwrap()
        .iter()
        .find(|k| k["id"] == id.as_str())
        .cloned()
        .unwrap();
    assert_eq!(
        stored["allowedModels"],
        json!(["gemini-neon"]),
        "stored canonical: {stored}"
    );

    let auth = bearer(&secret);
    let openai = [
        ("/v1/chat/completions", chat("gemini-carbon")),
        ("/v1/chat/completions", chat("gemini-4-hydrogen")),
        ("/v1/chat/completions", chat("gemini-flash-lite@think=low")),
        (
            "/v1/responses",
            json!({ "model": "gemini-carbon-high", "input": "hi" }),
        ),
        (
            "/v1/images/generations",
            json!({ "prompt": "a cat", "model": "nano-banana" }),
        ),
        (
            "/v1/music/generations",
            json!({ "prompt": "a tune", "model": "lyria" }),
        ),
        (
            "/v1/videos/generations",
            json!({ "prompt": "a clip", "model": "veo" }),
        ),
        (
            "/mcp",
            mcp_call(
                "ask_gemini",
                &json!({ "prompt": "hi", "model": "gemini-carbon" }),
            ),
        ),
        (
            "/mcp",
            mcp_call(
                "gemini_task_start",
                &json!({ "prompt": "hi", "model": "gemini-hydrogen" }),
            ),
        ),
        (
            "/mcp",
            mcp_call("gemini_search", &json!({ "query": "news" })),
        ),
        (
            "/mcp",
            mcp_call("gemini_generate_image", &json!({ "prompt": "a cat" })),
        ),
    ];
    for (uri, body) in &openai {
        let (status, reply) = h
            .call("POST", uri, ("Authorization", auth.as_str()), Some(body))
            .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{uri} {body}: {reply}");
        assert_eq!(
            reply["error"]["code"], "MODEL_NOT_ALLOWED",
            "{uri}: {reply}"
        );
    }
    let messages = json!({
        "model": "claude-haiku-4", "max_tokens": 8,
        "messages": [{ "role": "user", "content": "hi" }]
    });
    for uri in ["/v1/messages", "/v1/messages/count_tokens"] {
        let (status, reply) = h
            .call("POST", uri, ("x-api-key", secret.as_str()), Some(&messages))
            .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{uri}: {reply}");
        assert_eq!(reply["error"]["type"], "permission_error", "{uri}: {reply}");
        assert!(
            reply["error"]["message"]
                .as_str()
                .unwrap()
                .starts_with("MODEL_NOT_ALLOWED")
        );
    }
    let contents = json!({ "contents": [{ "role": "user", "parts": [{ "text": "hi" }] }] });
    for action in ["generateContent", "streamGenerateContent", "countTokens"] {
        let uri = format!("/v1beta/models/gemini-carbon:{action}");
        let (status, reply) = h
            .call(
                "POST",
                &uri,
                ("x-goog-api-key", secret.as_str()),
                Some(&contents),
            )
            .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{uri}: {reply}");
        assert_eq!(
            reply["error"]["status"], "PERMISSION_DENIED",
            "{uri}: {reply}"
        );
        assert!(
            reply["error"]["message"]
                .as_str()
                .unwrap()
                .starts_with("MODEL_NOT_ALLOWED")
        );
    }
    assert!(
        h.upstream.tokens().is_empty(),
        "no upstream call for a disallowed model"
    );

    for model in [
        "gemini-neon",
        "gemini-argon",
        "gemini-4-neon-high",
        "gemini-neon@think=low",
    ] {
        let (status, reply) = h
            .call(
                "POST",
                "/v1/chat/completions",
                ("Authorization", auth.as_str()),
                Some(&chat(model)),
            )
            .await;
        assert_eq!(status, StatusCode::OK, "{model}: {reply}");
    }
    let (status, reply) = h
        .call(
            "POST",
            "/v1beta/models/gemini-4-neon:generateContent",
            ("x-goog-api-key", secret.as_str()),
            Some(&contents),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{reply}");
    assert_eq!(h.upstream.tokens().len(), 5);
}

#[tokio::test]
async fn model_lists_show_only_allowed_models_and_hide_their_lookups() {
    let h = harness("scope-lists", two_accounts(), None).await;
    let (_, secret) = h
        .issue_key(
            &json!({ "label": "two", "allowedModels": ["gemini-argon", "gemini-flash-lite"] }),
        )
        .await;
    let auth = bearer(&secret);
    let cred = ("Authorization", auth.as_str());
    for uri in ["/v1/models", "/openai/v1/models"] {
        let (status, body) = h.call("GET", uri, cred, None).await;
        assert_eq!(status, StatusCode::OK, "{uri}");
        assert_eq!(
            listed_ids(&body, "data", "id"),
            ["gemini-neon", "gemini-flash-lite"],
            "{uri}"
        );
    }
    assert_eq!(
        h.call("GET", "/v1/models/gemini-neon", cred, None).await.0,
        StatusCode::OK
    );
    let (status, body) = h.call("GET", "/v1/models/gemini-carbon", cred, None).await;
    assert_eq!(
        (status, &body["error"]["code"]),
        (StatusCode::NOT_FOUND, &json!("model_not_found"))
    );

    let anthropic = ("x-api-key", secret.as_str());
    let (_, body) = h.call("GET", "/claude/v1/models", anthropic, None).await;
    assert_eq!(
        listed_ids(&body, "data", "id"),
        ["gemini-neon", "gemini-flash-lite"]
    );
    assert_eq!(
        (&body["first_id"], &body["last_id"]),
        (&json!("gemini-neon"), &json!("gemini-flash-lite"))
    );
    let (status, _) = h
        .call("GET", "/claude/v1/models/gemini-hydrogen", anthropic, None)
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(
        h.call(
            "GET",
            "/claude/v1/models/gemini-flash-lite",
            anthropic,
            None
        )
        .await
        .0,
        StatusCode::OK
    );

    let (_, body) = h
        .call(
            "GET",
            "/v1beta/models",
            ("x-goog-api-key", secret.as_str()),
            None,
        )
        .await;
    assert_eq!(
        listed_ids(&body, "models", "name"),
        ["models/gemini-neon", "models/gemini-flash-lite"]
    );

    let (_, open) = h.issue_key(&json!({ "label": "open" })).await;
    let auth = bearer(&open);
    let (_, body) = h
        .call("GET", "/v1/models", ("Authorization", auth.as_str()), None)
        .await;
    assert_eq!(
        listed_ids(&body, "data", "id").len(),
        4,
        "an unrestricted key sees every model"
    );
}

#[tokio::test]
async fn bound_keys_route_only_to_their_accounts() {
    let h = harness("scope-bound", two_accounts(), None).await;
    let (_, open) = h.issue_key(&json!({ "label": "open" })).await;
    let (_, bound) = h
        .issue_key(&json!({ "label": "b-only", "boundAccountIds": ["acct_b"] }))
        .await;
    let open_auth = bearer(&open);
    let bound_auth = bearer(&bound);
    let (status, _) = h
        .call(
            "POST",
            "/v1/chat/completions",
            ("Authorization", open_auth.as_str()),
            Some(&chat("gemini-neon")),
        )
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        h.upstream.tokens(),
        ["tok_a"],
        "the unbound key uses the priority account"
    );

    for _ in 0..2 {
        let (status, reply) = h
            .call(
                "POST",
                "/v1/chat/completions",
                ("Authorization", bound_auth.as_str()),
                Some(&chat("gemini-neon")),
            )
            .await;
        assert_eq!(status, StatusCode::OK, "{reply}");
    }
    let messages = json!({
        "model": "gemini-neon", "max_tokens": 8,
        "messages": [{ "role": "user", "content": "hi" }]
    });
    let (status, reply) = h
        .call(
            "POST",
            "/v1/messages",
            ("x-api-key", bound.as_str()),
            Some(&messages),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{reply}");
    let contents = json!({ "contents": [{ "role": "user", "parts": [{ "text": "hi" }] }] });
    let (status, reply) = h
        .call(
            "POST",
            "/v1beta/models/gemini-neon:generateContent",
            ("x-goog-api-key", bound.as_str()),
            Some(&contents),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{reply}");
    let (status, reply) = h
        .call(
            "POST",
            "/mcp",
            ("Authorization", bound_auth.as_str()),
            Some(&mcp_call(
                "ask_gemini",
                &json!({ "prompt": "hi", "model": "gemini-neon" }),
            )),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{reply}");
    assert!(reply["result"]["isError"].is_null(), "{reply}");
    assert_eq!(
        h.upstream.tokens(),
        ["tok_a", "tok_b", "tok_b", "tok_b", "tok_b", "tok_b"]
    );
}

#[tokio::test]
async fn bound_keys_without_a_usable_account_get_the_pool_fault_and_unknown_ids_are_rejected() {
    let mut accounts = two_accounts();
    accounts.push(json!({ "id": "acct_signed_out", "label": "out", "enabled": true }));
    let h = harness("scope-unusable", accounts.clone(), None).await;
    let (id, bound) = h
        .issue_key(&json!({ "label": "stranded", "boundAccountIds": ["acct_signed_out"] }))
        .await;
    let auth = bearer(&bound);
    let (status, reply) = h
        .call(
            "POST",
            "/v1/chat/completions",
            ("Authorization", auth.as_str()),
            Some(&chat("gemini-neon")),
        )
        .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{reply}");
    assert_eq!(reply["error"]["code"], "NO_AVAILABLE_ACCOUNTS");
    assert_eq!(h.upstream.tokens(), Vec::<String>::new());
    assert_eq!(
        h.key_entry(&id).await["boundAccountIds"],
        json!(["acct_signed_out"])
    );

    let empty_pool = harness_in(TempDir::new("scope-empty"), Vec::new(), None).await;
    let (_, any) = empty_pool.issue_key(&json!({ "label": "any" })).await;
    let any_auth = bearer(&any);
    let (pool_status, pool_reply) = empty_pool
        .call(
            "POST",
            "/v1/chat/completions",
            ("Authorization", any_auth.as_str()),
            Some(&chat("gemini-neon")),
        )
        .await;
    assert_eq!(
        (pool_status, &pool_reply["error"]["code"]),
        (status, &reply["error"]["code"]),
        "the same fault the pool returns with no usable account"
    );

    for (method, path, body) in [
        (
            "POST",
            "/admin/api/keys".to_string(),
            json!({ "label": "ghost", "boundAccountIds": ["acct_ghost"] }),
        ),
        (
            "PATCH",
            format!("/admin/api/keys/{id}"),
            json!({ "boundAccountIds": ["acct_a", "acct_ghost"] }),
        ),
    ] {
        let (status, reply) = h.admin(method, &path, Some(&body)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{path}: {reply}");
        assert_eq!(
            reply["error"]["code"], "UNKNOWN_ACCOUNT_ID",
            "{path}: {reply}"
        );
        assert_eq!(
            reply["error"]["param"], "boundAccountIds",
            "{path}: {reply}"
        );
    }
}

/// Runs one MCP task tool with `secret` and returns the JSON-RPC reply.
async fn task_tool(h: &Harness, secret: &str, tool: &str, arguments: &Value) -> Value {
    let auth = bearer(secret);
    let (status, reply) = h
        .call(
            "POST",
            "/mcp",
            ("Authorization", auth.as_str()),
            Some(&mcp_call(tool, arguments)),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{tool}: {reply}");
    reply
}

/// The task record a successful task tool reply carries as text.
fn task_record(reply: &Value) -> Value {
    assert!(reply["result"]["isError"].is_null(), "{reply}");
    serde_json::from_str(reply["result"]["content"][0]["text"].as_str().unwrap()).unwrap()
}

fn seed_task(tmp: &TempDir, task_id: &str, status: &str, owner: Option<&str>) {
    let dir = tmp.path().join("state/mcp_tasks");
    std::fs::create_dir_all(&dir).unwrap();
    let mut rec = json!({
        "taskId": task_id, "status": status, "model": "gemini-neon", "thinkingLevel": 2,
        "createdAt": "2026-12-16T00:00:00.000Z", "createdAtMs": now_ms(),
        "updatedAt": "2026-12-16T00:00:00.000Z", "durationMs": 0
    });
    if let Some(owner) = owner {
        rec["owner"] = json!(owner);
    }
    std::fs::write(dir.join(format!("{task_id}.json")), rec.to_string()).unwrap();
}

#[tokio::test]
async fn mcp_tasks_answer_only_the_key_that_started_them() {
    let hold = Arc::new(Barrier::new(2));
    let h = harness("scope-tasks", two_accounts(), Some(hold)).await;
    let (a_id, a) = h.issue_key(&json!({ "label": "owner" })).await;
    let (_, b) = h.issue_key(&json!({ "label": "other" })).await;
    let start = json!({ "prompt": "hi" });
    let started = task_record(&task_tool(&h, &a, "gemini_task_start", &start).await);
    assert_eq!(started["status"], "running", "{started}");
    assert!(
        started.get("owner").is_none(),
        "owner stays private: {started}"
    );
    let task_id = started["taskId"].as_str().unwrap().to_string();
    let unknown = "task_0123456789ab";

    for (tool, wait) in [
        ("gemini_task_status", Some(2)),
        ("gemini_task_cancel", None),
    ] {
        let args = |id: &str| match wait {
            Some(secs) => json!({ "task_id": id, "wait_seconds": secs }),
            None => json!({ "task_id": id }),
        };
        let foreign = task_tool(&h, &b, tool, &args(&task_id)).await;
        let missing = task_tool(&h, &b, tool, &args(unknown)).await;
        assert_eq!(missing["result"]["isError"], true, "{tool}: {missing}");
        assert_eq!(foreign, missing, "{tool}: a foreign task looks unknown");
    }
    let own_args = json!({ "task_id": task_id });
    let own = task_record(&task_tool(&h, &a, "gemini_task_status", &own_args).await);
    assert_eq!(
        own["status"], "running",
        "B's cancel left A's task running: {own}"
    );
    let cancelled = task_record(&task_tool(&h, &a, "gemini_task_cancel", &own_args).await);
    assert_eq!(cancelled["status"], "cancelled", "{cancelled}");

    let owned = "task_ownedbya0001";
    let legacy = "task_legacy000001";
    seed_task(&h.tmp, owned, "running", Some(&format!("key:{a_id}")));
    seed_task(&h.tmp, legacy, "completed", None);
    let Harness { gw, tmp, .. } = h;
    gw.shutdown();
    drop(gw);
    let h = harness_in(tmp, two_accounts(), None).await;
    let owned_args = json!({ "task_id": owned });
    let unknown_args = json!({ "task_id": unknown });
    for tool in ["gemini_task_status", "gemini_task_cancel"] {
        let foreign = task_tool(&h, &b, tool, &owned_args).await;
        let missing = task_tool(&h, &b, tool, &unknown_args).await;
        assert_eq!(foreign, missing, "{tool} after restart");
    }
    let path = h.tmp.path().join(format!("state/mcp_tasks/{owned}.json"));
    let on_disk: Value = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    assert_eq!(
        on_disk["status"], "running",
        "a foreign read leaves the record alone"
    );
    let reloaded = task_record(&task_tool(&h, &a, "gemini_task_status", &owned_args).await);
    assert_eq!(reloaded["status"], "interrupted", "{reloaded}");
    let legacy_args = json!({ "task_id": legacy });
    for secret in [&a, &b] {
        let rec = task_record(&task_tool(&h, secret, "gemini_task_status", &legacy_args).await);
        assert_eq!(
            rec["status"], "completed",
            "an ownerless task stays shared: {rec}"
        );
    }
}

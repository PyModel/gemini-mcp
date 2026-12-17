#![cfg(test)]

//! Admin model mapping: an alias resolves once, before model resolution, to its target on every
//! protocol (the upstream sees the target's native mode and thinking level), responses echo the
//! alias, key allowlists apply to the target, model lists show visible aliases, and the Admin
//! API validates, persists and deletes mappings.

mod key_support;
mod support;

use axum::http::StatusCode;
use key_support::{Harness, ORIGIN, chat, harness, harness_in, two_accounts};
use serde_json::{Value, json};

const CARBON: u64 = 8;
const NEON: u64 = 3;

fn bearer(secret: &str) -> String {
    format!("Bearer {secret}")
}

fn mcp_call(tool: &str, arguments: &Value) -> Value {
    json!({
        "jsonrpc": "2.0", "id": 9, "method": "tools/call",
        "params": { "name": tool, "arguments": arguments }
    })
}

fn sse_data(text: &str) -> Vec<Value> {
    text.lines()
        .filter_map(|l| l.strip_prefix("data: "))
        .filter(|d| *d != "[DONE]")
        .filter_map(|d| serde_json::from_str(d).ok())
        .collect()
}

async fn put_mapping(h: &Harness, encoded_alias: &str, target: &Value) -> (StatusCode, Value) {
    let path = format!("/admin/api/model-mappings/{encoded_alias}");
    h.admin("PUT", &path, Some(&json!({ "target": target })))
        .await
}

/// `(thinking_level, mode_category)` of the newest native turn.
fn last_native(h: &Harness) -> (u64, u64) {
    h.upstream
        .turns()
        .last()
        .and_then(|(_, levels)| *levels)
        .expect("no decoded upstream turn")
}

async fn raw_text(h: &Harness, uri: &str, credential: (&str, &str), body: &Value) -> String {
    let resp = h.raw("POST", uri, &[credential], Some(body)).await;
    assert_eq!(resp.status(), StatusCode::OK, "{uri}");
    let bytes = axum::body::to_bytes(resp.into_body(), 1 << 22)
        .await
        .unwrap();
    String::from_utf8(bytes.to_vec()).unwrap()
}

#[tokio::test]
async fn aliases_reach_the_target_on_every_protocol_and_echo_the_alias() {
    let h = harness("map-protocols", two_accounts(), None).await;
    let (status, body) = put_mapping(&h, "my-coder", &json!("gemini-carbon@think=low")).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body,
        json!({ "alias": "my-coder", "target": "gemini-carbon@think=low" })
    );
    let (status, body) = put_mapping(&h, "dall-e-3", &json!("gemini-neon")).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (key_id, secret) = h.issue_key(&json!({ "label": "client" })).await;
    let auth = bearer(&secret);
    let cred = ("Authorization", auth.as_str());

    let (status, reply) = h
        .call(
            "POST",
            "/v1/chat/completions",
            cred,
            Some(&chat("my-coder")),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{reply}");
    assert_eq!(reply["model"], "my-coder", "{reply}");
    assert_eq!(last_native(&h), (1, CARBON));

    let (status, reply) = h
        .call(
            "POST",
            "/v1/chat/completions",
            cred,
            Some(&chat("My-Coder@think=off")),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{reply}");
    assert_eq!(reply["model"], "My-Coder", "{reply}");
    assert_eq!(
        last_native(&h),
        (0, CARBON),
        "the request suffix beats the target's"
    );

    let responses = json!({ "model": "my-coder", "input": "hi" });
    let (status, reply) = h
        .call("POST", "/v1/responses", cred, Some(&responses))
        .await;
    assert_eq!(status, StatusCode::OK, "{reply}");
    assert_eq!(reply["model"], "my-coder", "{reply}");
    assert_eq!(last_native(&h), (1, CARBON));

    let mut stream = chat("my-coder");
    stream["stream"] = json!(true);
    let text = raw_text(&h, "/v1/chat/completions", cred, &stream).await;
    let chunks = sse_data(&text);
    assert!(!chunks.is_empty(), "{text}");
    assert!(chunks.iter().all(|c| c["model"] == "my-coder"), "{text}");
    assert_eq!(last_native(&h), (1, CARBON));

    let messages = json!({
        "model": "my-coder", "max_tokens": 16,
        "messages": [{ "role": "user", "content": "hi" }]
    });
    let anthropic = ("x-api-key", secret.as_str());
    let (status, reply) = h
        .call("POST", "/v1/messages", anthropic, Some(&messages))
        .await;
    assert_eq!(status, StatusCode::OK, "{reply}");
    assert_eq!(reply["model"], "my-coder", "{reply}");
    assert_eq!(last_native(&h), (1, CARBON));
    let turns = h.upstream.turns().len();
    let (status, reply) = h
        .call(
            "POST",
            "/v1/messages/count_tokens",
            anthropic,
            Some(&messages),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{reply}");
    assert!(reply["input_tokens"].is_u64(), "{reply}");
    assert_eq!(h.upstream.turns().len(), turns);

    let contents = json!({ "contents": [{ "role": "user", "parts": [{ "text": "hi" }] }] });
    let vertex = ("x-goog-api-key", secret.as_str());
    let (status, reply) = h
        .call(
            "POST",
            "/v1beta/models/my-coder:generateContent",
            vertex,
            Some(&contents),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{reply}");
    assert_eq!(reply["modelVersion"], "my-coder", "{reply}");
    assert_eq!(last_native(&h), (1, CARBON));

    let (status, reply) = h
        .call(
            "POST",
            "/mcp",
            cred,
            Some(&mcp_call(
                "ask_gemini",
                &json!({ "prompt": "hi", "model": "my-coder" }),
            )),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{reply}");
    assert!(reply["result"]["isError"].is_null(), "{reply}");
    assert_eq!(last_native(&h), (1, CARBON));

    let start = json!({ "prompt": "hi", "model": "my-coder", "wait_seconds": 10 });
    let (status, reply) = h
        .call(
            "POST",
            "/mcp",
            cred,
            Some(&mcp_call("gemini_task_start", &start)),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{reply}");
    let task: Value =
        serde_json::from_str(reply["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(task["status"], "completed", "{task}");
    assert_eq!(last_native(&h), (1, CARBON));

    let image = json!({ "prompt": "a cat", "model": "dall-e-3" });
    let (_, reply) = h
        .call("POST", "/v1/images/generations", cred, Some(&image))
        .await;
    assert_ne!(reply["error"]["code"], "UNSUPPORTED_MODEL", "{reply}");
    assert_eq!(
        last_native(&h).1,
        NEON,
        "the image route runs on the target: {reply}"
    );
    assert_eq!(
        h.key_entry(&key_id).await["requestCount"],
        10,
        "aliased requests count like any other"
    );
}

#[tokio::test]
async fn invalid_aliases_and_targets_are_rejected() {
    let h = harness("map-validate", two_accounts(), None).await;
    let long = "a".repeat(129);
    let cases: [(&str, Value, &str); 10] = [
        (
            "gemini-neon",
            json!("gemini-carbon"),
            "MODEL_ALIAS_RESERVED",
        ),
        (
            "Gemini-4-Neon-High",
            json!("gemini-carbon"),
            "MODEL_ALIAS_RESERVED",
        ),
        (
            "gemini-2.5-pro",
            json!("gemini-carbon"),
            "MODEL_ALIAS_RESERVED",
        ),
        ("veo", json!("gemini-carbon"), "MODEL_ALIAS_RESERVED"),
        (
            "x%40think%3Dlow",
            json!("gemini-carbon"),
            "INVALID_MODEL_ALIAS",
        ),
        (long.as_str(), json!("gemini-carbon"), "INVALID_MODEL_ALIAS"),
        ("tab%09name", json!("gemini-carbon"), "INVALID_MODEL_ALIAS"),
        ("gpt-4o", json!("gpt-5"), "INVALID_MODEL_TARGET"),
        (
            "gpt-4o",
            json!("gemini-neon@think=turbo"),
            "INVALID_MODEL_TARGET",
        ),
        ("gpt-4o", json!(7), "INVALID_MODEL_TARGET"),
    ];
    for (alias, target, code) in cases {
        let (status, body) = put_mapping(&h, alias, &target).await;
        assert_eq!(
            status,
            StatusCode::BAD_REQUEST,
            "{alias} -> {target}: {body}"
        );
        assert_eq!(body["error"]["code"], code, "{alias} -> {target}: {body}");
    }
    let (status, body) = h
        .admin(
            "PUT",
            "/admin/api/model-mappings/gpt-4o",
            Some(&json!({ "target": "gemini-neon", "extra": 1 })),
        )
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");

    assert_eq!(
        put_mapping(&h, "gpt-4o", &json!("gemini-neon")).await.0,
        StatusCode::OK
    );
    let (status, body) = put_mapping(&h, "chained", &json!("gpt-4o")).await;
    assert_eq!(
        (status, &body["error"]["code"]),
        (StatusCode::BAD_REQUEST, &json!("INVALID_MODEL_TARGET")),
        "no chaining"
    );
    let (status, body) = put_mapping(&h, "GPT-4o", &json!("gemini-hydrogen")).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (_, list) = h.admin("GET", "/admin/api/model-mappings", None).await;
    assert_eq!(
        list,
        json!({ "mappings": [{ "alias": "GPT-4o", "target": "gemini-hydrogen" }] }),
        "aliases are unique without regard to case"
    );

    let (status, body) = put_mapping(&h, "team%2Fcoder%20v2", &json!("gemini-neon")).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["alias"], "team/coder v2");
    let (_, secret) = h.issue_key(&json!({ "label": "client" })).await;
    let auth = bearer(&secret);
    let (status, model) = h
        .call(
            "GET",
            "/v1/models/team%2Fcoder%20v2",
            ("Authorization", auth.as_str()),
            None,
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{model}");
    assert_eq!(model["id"], "team/coder v2");

    let (status, body) = h
        .admin("DELETE", "/admin/api/model-mappings/gpt-4o", None)
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, body) = h
        .admin("DELETE", "/admin/api/model-mappings/gpt-4o", None)
        .await;
    assert_eq!(
        (status, &body["error"]["code"]),
        (StatusCode::NOT_FOUND, &json!("MODEL_MAPPING_NOT_FOUND"))
    );
    let put = json!({ "target": "gemini-neon" });
    let guarded = [
        (vec![], StatusCode::FORBIDDEN),
        (vec![("Origin", ORIGIN)], StatusCode::UNAUTHORIZED),
        (
            vec![("Origin", ORIGIN), ("Cookie", h.cookie.as_str())],
            StatusCode::FORBIDDEN,
        ),
    ];
    for (headers, expected) in guarded {
        let resp = h
            .raw("PUT", "/admin/api/model-mappings/x", &headers, Some(&put))
            .await;
        assert_eq!(
            resp.status(),
            expected,
            "Origin, session and CSRF: {headers:?}"
        );
    }
    let (_, list) = h.admin("GET", "/admin/api/model-mappings", None).await;
    assert_eq!(list["mappings"].as_array().unwrap().len(), 1, "{list}");

    for n in 1..256 {
        let (status, body) = put_mapping(&h, &format!("alias-{n}"), &json!("gemini-neon")).await;
        assert_eq!(status, StatusCode::OK, "{n}: {body}");
    }
    let (status, body) = put_mapping(&h, "one-too-many", &json!("gemini-neon")).await;
    assert_eq!(
        (status, &body["error"]["code"]),
        (StatusCode::CONFLICT, &json!("MODEL_MAPPING_LIMIT"))
    );
    assert_eq!(
        put_mapping(&h, "alias-7", &json!("gemini-carbon")).await.0,
        StatusCode::OK,
        "updating an existing alias at the limit still works"
    );
}

#[tokio::test]
async fn keys_see_and_use_only_aliases_whose_target_they_may_use() {
    let h = harness("map-visibility", two_accounts(), None).await;
    put_mapping(&h, "fast", &json!("gemini-hydrogen")).await;
    put_mapping(&h, "smart", &json!("gemini-carbon@think=high")).await;
    let (_, secret) = h
        .issue_key(&json!({ "label": "fast-only", "allowedModels": ["gemini-hydrogen"] }))
        .await;
    let auth = bearer(&secret);
    let cred = ("Authorization", auth.as_str());
    let (_, list) = h.call("GET", "/v1/models", cred, None).await;
    let ids: Vec<&str> = list["data"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["id"].as_str().unwrap())
        .collect();
    assert_eq!(ids, ["gemini-hydrogen", "fast"], "{list}");
    let (_, claude) = h
        .call(
            "GET",
            "/claude/v1/models",
            ("x-api-key", secret.as_str()),
            None,
        )
        .await;
    let ids: Vec<&str> = claude["data"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["id"].as_str().unwrap())
        .collect();
    assert_eq!(ids, ["gemini-hydrogen", "fast"], "{claude}");
    assert_eq!(claude["last_id"], "fast");
    assert_eq!(
        h.call("GET", "/v1/models/fast", cred, None).await.0,
        StatusCode::OK
    );
    assert_eq!(
        h.call("GET", "/v1/models/smart", cred, None).await.0,
        StatusCode::NOT_FOUND
    );

    let (status, reply) = h
        .call("POST", "/v1/chat/completions", cred, Some(&chat("smart")))
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{reply}");
    assert_eq!(reply["error"]["code"], "MODEL_NOT_ALLOWED");
    assert_eq!(h.upstream.tokens(), Vec::<String>::new());
    let (status, reply) = h
        .call("POST", "/v1/chat/completions", cred, Some(&chat("fast")))
        .await;
    assert_eq!(status, StatusCode::OK, "{reply}");

    let (_, open) = h.issue_key(&json!({ "label": "open" })).await;
    let auth = bearer(&open);
    let (_, list) = h
        .call("GET", "/v1/models", ("Authorization", auth.as_str()), None)
        .await;
    assert_eq!(list["data"].as_array().unwrap().len(), 6, "{list}");
}

#[tokio::test]
async fn mappings_persist_across_restart_and_are_omitted_while_empty() {
    let h = harness("map-persist", two_accounts(), None).await;
    assert!(
        h.state_file().get("modelMappings").is_none(),
        "no mappings, no field"
    );
    put_mapping(&h, "gpt-4o", &json!("gemini-carbon@think=low")).await;
    assert_eq!(
        h.state_file()["modelMappings"],
        json!([{ "alias": "gpt-4o", "target": "gemini-carbon@think=low" }])
    );
    let (_, secret) = h.issue_key(&json!({ "label": "client" })).await;
    let Harness { gw, tmp, .. } = h;
    gw.shutdown();
    drop(gw);

    let h = harness_in(tmp, two_accounts(), None).await;
    let (_, list) = h.admin("GET", "/admin/api/model-mappings", None).await;
    assert_eq!(
        list["mappings"],
        json!([{ "alias": "gpt-4o", "target": "gemini-carbon@think=low" }])
    );
    let auth = bearer(&secret);
    let (status, reply) = h
        .call(
            "POST",
            "/v1/chat/completions",
            ("Authorization", auth.as_str()),
            Some(&chat("gpt-4o")),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{reply}");
    assert_eq!(last_native(&h), (1, CARBON));
    let (status, _) = h
        .admin("DELETE", "/admin/api/model-mappings/GPT-4O", None)
        .await;
    assert_eq!(status, StatusCode::OK);
    assert!(h.state_file().get("modelMappings").is_none());
}

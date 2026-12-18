#![cfg(test)]

//! Per-key token usage and estimated cost: every successful generation adds the tokens its
//! response reports to the key, per canonical model, for streaming and non-streaming turns;
//! `GATEWAY_TOKEN_PRICES` prices them; `reset-usage` clears them with the request count.

mod key_support;
mod support;

use axum::http::StatusCode;
use gemini_gateway::gateway::environment::EnvSnapshot;
use key_support::{Harness, chat, harness, harness_with_env, two_accounts};
use serde_json::{Value, json};
use support::TempDir;

/// Neon and Hydrogen (named by an old ID) are priced; Carbon is not. Entries 2 and 3 are
/// malformed and ignored.
const PRICES: &str = "gemini-neon=1/4, gemini-2.5-flash=0.5/2,bogus,gemini-carbon=x/1";

fn sse_data(text: &str) -> Vec<Value> {
    text.lines()
        .filter_map(|l| l.strip_prefix("data: "))
        .filter(|d| *d != "[DONE]")
        .filter_map(|d| serde_json::from_str(d).ok())
        .collect()
}

async fn priced(tag: &str) -> Harness {
    let env = EnvSnapshot::from_pairs([("GATEWAY_TOKEN_PRICES", PRICES)]);
    harness_with_env(TempDir::new(tag), two_accounts(), None, env).await
}

async fn stream_text(h: &Harness, uri: &str, credential: (&str, &str), body: &Value) -> String {
    let resp = h.raw("POST", uri, &[credential], Some(body)).await;
    assert_eq!(resp.status(), StatusCode::OK, "{uri}");
    let bytes = axum::body::to_bytes(resp.into_body(), 1 << 22)
        .await
        .unwrap();
    String::from_utf8(bytes.to_vec()).unwrap()
}

fn u(value: &Value) -> u64 {
    value
        .as_u64()
        .unwrap_or_else(|| panic!("not a count: {value}"))
}

/// Sends one turn per protocol and stream mode and returns the `(input, output)` tokens each
/// response reported, summed per model: `(neon, hydrogen)`.
async fn run_turns(h: &Harness, secret: &str) -> ((u64, u64), (u64, u64)) {
    let auth = format!("Bearer {secret}");
    let bearer = ("Authorization", auth.as_str());
    let anthropic = ("x-api-key", secret);
    let (mut neon, mut hydrogen) = ((0, 0), (0, 0));

    let (status, reply) = h
        .call(
            "POST",
            "/v1/chat/completions",
            bearer,
            Some(&chat("gemini-neon")),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{reply}");
    neon.0 += u(&reply["usage"]["prompt_tokens"]);
    neon.1 += u(&reply["usage"]["completion_tokens"]);

    let mut stream = chat("gemini-neon");
    stream["stream"] = json!(true);
    stream["stream_options"] = json!({ "include_usage": true });
    let text = stream_text(h, "/v1/chat/completions", bearer, &stream).await;
    let usage = sse_data(&text)
        .into_iter()
        .find_map(|c| c.get("usage").filter(|u| u.is_object()).cloned())
        .unwrap_or_else(|| panic!("no usage chunk: {text}"));
    neon.0 += u(&usage["prompt_tokens"]);
    neon.1 += u(&usage["completion_tokens"]);

    let responses = json!({ "model": "gemini-neon", "input": "hello there" });
    let (status, reply) = h
        .call("POST", "/v1/responses", bearer, Some(&responses))
        .await;
    assert_eq!(status, StatusCode::OK, "{reply}");
    neon.0 += u(&reply["usage"]["input_tokens"]);
    neon.1 += u(&reply["usage"]["output_tokens"]);

    let mut stream = responses.clone();
    stream["stream"] = json!(true);
    let text = stream_text(h, "/v1/responses", bearer, &stream).await;
    let done = sse_data(&text)
        .into_iter()
        .find(|e| e["type"] == "response.completed")
        .unwrap_or_else(|| panic!("no completion event: {text}"));
    neon.0 += u(&done["response"]["usage"]["input_tokens"]);
    neon.1 += u(&done["response"]["usage"]["output_tokens"]);

    let messages = json!({
        "model": "gemini-hydrogen", "max_tokens": 32,
        "messages": [{ "role": "user", "content": "hello there" }]
    });
    let (status, reply) = h
        .call("POST", "/v1/messages", anthropic, Some(&messages))
        .await;
    assert_eq!(status, StatusCode::OK, "{reply}");
    hydrogen.0 += u(&reply["usage"]["input_tokens"]);
    hydrogen.1 += u(&reply["usage"]["output_tokens"]);

    let mut stream = messages.clone();
    stream["stream"] = json!(true);
    let text = stream_text(h, "/v1/messages", anthropic, &stream).await;
    let events = sse_data(&text);
    let start = events
        .iter()
        .find(|e| e["type"] == "message_start")
        .unwrap_or_else(|| panic!("{text}"));
    let delta = events
        .iter()
        .find(|e| e["type"] == "message_delta")
        .unwrap_or_else(|| panic!("{text}"));
    hydrogen.0 += u(&start["message"]["usage"]["input_tokens"]);
    hydrogen.1 += u(&delta["usage"]["output_tokens"]);
    (neon, hydrogen)
}

#[tokio::test]
async fn tokens_accumulate_per_model_for_streamed_and_whole_turns() {
    let h = priced("usage-accumulate").await;
    let (id, secret) = h.issue_key(&json!({ "label": "metered" })).await;
    let ((neon_in, neon_out), (hyd_in, hyd_out)) = Box::pin(run_turns(&h, &secret)).await;
    assert!(neon_in > 0 && neon_out > 0 && hyd_in > 0 && hyd_out > 0);

    let entry = h.key_entry(&id).await;
    assert_eq!(
        entry["tokenUsage"],
        json!({
            "gemini-hydrogen": { "input": hyd_in, "output": hyd_out },
            "gemini-neon": { "input": neon_in, "output": neon_out },
        }),
        "{entry}"
    );
    assert_eq!(entry["inputTokens"], neon_in + hyd_in);
    assert_eq!(entry["outputTokens"], neon_out + hyd_out);
    assert_eq!(entry["requestCount"], 6);

    let usd = |n: u64, per_million: f64| f64::from(u32::try_from(n).unwrap()) * per_million;
    let expected = (usd(neon_in, 1.0) + usd(neon_out, 4.0) + usd(hyd_in, 0.5) + usd(hyd_out, 2.0))
        / 1_000_000.0;
    let cost = entry["estimatedCostUsd"].as_f64().unwrap();
    assert!((cost - expected).abs() < 1e-6, "{cost} vs {expected}");

    h.gw.shutdown();
    let saved = h.state_file();
    let stored = saved["keys"]
        .as_array()
        .unwrap()
        .iter()
        .find(|k| k["id"] == id.as_str())
        .unwrap();
    assert_eq!(
        stored["tokenUsage"], entry["tokenUsage"],
        "flushed at shutdown"
    );
    let untouched = saved["keys"]
        .as_array()
        .unwrap()
        .iter()
        .find(|k| k["label"] == "edge")
        .unwrap();
    assert!(
        untouched.get("tokenUsage").is_none(),
        "omitted while empty: {untouched}"
    );
}

#[tokio::test]
async fn unpriced_usage_makes_the_cost_null_and_reset_clears_tokens() {
    let h = priced("usage-unpriced").await;
    let (id, secret) = h.issue_key(&json!({ "label": "carbon" })).await;
    let (idle, _) = h.issue_key(&json!({ "label": "idle" })).await;
    let auth = format!("Bearer {secret}");
    let (status, reply) = h
        .call(
            "POST",
            "/v1/chat/completions",
            ("Authorization", auth.as_str()),
            Some(&chat("gemini-4-carbon")),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{reply}");
    let entry = h.key_entry(&id).await;
    assert_eq!(
        entry["tokenUsage"]["gemini-carbon"]["input"],
        reply["usage"]["prompt_tokens"]
    );
    assert!(entry["estimatedCostUsd"].is_null(), "unpriced: {entry}");
    let idle_entry = h.key_entry(&idle).await;
    assert_eq!(
        (&idle_entry["inputTokens"], &idle_entry["estimatedCostUsd"]),
        (&json!(0), &json!(0.0)),
        "{idle_entry}"
    );
    assert_eq!(idle_entry["tokenUsage"], json!({}));

    let (status, reset) = h
        .admin(
            "POST",
            &format!("/admin/api/keys/{id}/reset-usage"),
            Some(&json!({})),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{reset}");
    assert_eq!(reset["requestCount"], 0);
    assert_eq!(reset["tokenUsage"], json!({}));
    assert_eq!(
        (
            &reset["inputTokens"],
            &reset["outputTokens"],
            &reset["estimatedCostUsd"]
        ),
        (&json!(0), &json!(0), &json!(0.0))
    );
}

#[tokio::test]
async fn vertex_and_mcp_text_turns_count_and_unpriced_gateways_report_null() {
    let h = harness("usage-other", two_accounts(), None).await;
    let (id, secret) = h.issue_key(&json!({ "label": "mixed" })).await;
    let contents = json!({ "contents": [{ "role": "user", "parts": [{ "text": "hi" }] }] });
    let (status, reply) = h
        .call(
            "POST",
            "/v1beta/models/gemini-flash-lite:generateContent",
            ("x-goog-api-key", secret.as_str()),
            Some(&contents),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{reply}");
    let meta = &reply["usageMetadata"];
    let text = stream_text(
        &h,
        "/v1beta/models/gemini-flash-lite:streamGenerateContent?alt=sse",
        ("x-goog-api-key", secret.as_str()),
        &contents,
    )
    .await;
    let streamed = sse_data(&text)
        .into_iter()
        .rev()
        .find_map(|c| c.get("usageMetadata").cloned())
        .unwrap_or_else(|| panic!("no usage metadata: {text}"));
    let auth = format!("Bearer {secret}");
    let ask = json!({
        "jsonrpc": "2.0", "id": 3, "method": "tools/call",
        "params": { "name": "ask_gemini", "arguments": { "prompt": "hi", "model": "gemini-flash-lite" } }
    });
    let (status, rpc) = h
        .call("POST", "/mcp", ("Authorization", auth.as_str()), Some(&ask))
        .await;
    assert_eq!(status, StatusCode::OK, "{rpc}");
    let mcp_usage = &rpc["result"]["_meta"]["usage"];
    let task = json!({
        "jsonrpc": "2.0", "id": 4, "method": "tools/call",
        "params": { "name": "gemini_task_start", "arguments": {
            "prompt": "hi", "model": "gemini-flash-lite", "wait_seconds": 10 } }
    });
    let (status, rpc) = h
        .call(
            "POST",
            "/mcp",
            ("Authorization", auth.as_str()),
            Some(&task),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{rpc}");
    let entry = h.key_entry(&id).await;
    let lite = &entry["tokenUsage"]["gemini-flash-lite"];
    let mcp_in = u(&mcp_usage["prompt_tokens"]);
    let mcp_out = u(&mcp_usage["completion_tokens"]);
    assert_eq!(
        u(&lite["input"]),
        u(&meta["promptTokenCount"]) + u(&streamed["promptTokenCount"]) + 2 * mcp_in,
        "vertex whole and SSE, ask_gemini and the task turn: {entry}"
    );
    assert_eq!(
        u(&lite["output"]),
        u(&meta["candidatesTokenCount"]) + u(&streamed["candidatesTokenCount"]) + 2 * mcp_out,
        "{entry}"
    );
    assert!(
        entry["estimatedCostUsd"].is_null(),
        "no price table: {entry}"
    );
    assert_eq!(h.upstream.tokens().len(), 4);
}

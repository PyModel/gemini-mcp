#![cfg(test)]
//! Process tests for the `gemini-gateway mcp` stdio bridge: closed-stdout failures,
//! ID-scoped cancellation, silent notifications and malformed gateway replies.

use std::io::{self, Write};
use std::process::{Child, Command, Stdio};
use std::sync::Mutex;

use axum::{Json, Router, routing::post};
use serde_json::Value;

// Serialize child spawns in this test binary so macOS pipe()+FD_CLOEXEC cannot leak
// a closed-stdout test's pipe read end into another parallel test's child process.
static SPAWN_LOCK: Mutex<()> = Mutex::new(());

// Drain any concurrent sibling posix_spawn on macOS XNU so its transient FD-table copy
// finishes closing FD_CLOEXEC pipe read-ends before a closed-stdout test expects EPIPE.
fn wait_for_spawns_to_close_cloexec() {
    drop(
        SPAWN_LOCK
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner),
    );
}

fn bridge(origin: &str) -> io::Result<Child> {
    let _guard = SPAWN_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_gemini-gateway"));
    cmd.arg("mcp")
        .env_clear()
        .env("GEMINI_GATEWAY_URL", origin)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    // Windows Winsock2 needs SystemRoot to load TCP/IP providers; env_clear() strips it.
    #[cfg(windows)]
    if let Some(root) = std::env::var_os("SystemRoot") {
        cmd.env("SystemRoot", root);
    }
    cmd.spawn()
}

fn assert_closed_pipe_failure(mut child: Child, line: &str) -> io::Result<()> {
    drop(child.stdout.take());
    wait_for_spawns_to_close_cloexec();
    let input = child
        .stdin
        .take()
        .ok_or_else(|| io::Error::other("missing stdin pipe"))?;
    writeln!(&input, "{line}")?;
    drop(input);
    let output = child.wait_with_output()?;
    assert_eq!(output.status.code(), Some(1));
    let diagnostic: Value = serde_json::from_slice(&output.stderr)?;
    assert_eq!(diagnostic["error"]["code"], "MCP_STDOUT_FAILED");
    Ok(())
}

#[test]
fn parse_error_on_closed_stdout_fails_the_bridge() -> io::Result<()> {
    assert_closed_pipe_failure(bridge("http://127.0.0.1:1")?, "{")
}

async fn bridge_with_mock(
    app: Router,
) -> io::Result<(Child, tokio::task::JoinHandle<io::Result<()>>)> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let origin = format!("http://{}", listener.local_addr()?);
    let server = tokio::spawn(async move { axum::serve(listener, app).await });
    Ok((bridge(&origin)?, server))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn task_reply_on_closed_stdout_fails_the_bridge() {
    let app = Router::new().route("/mcp", post(|| async { http::StatusCode::BAD_REQUEST }));
    let (child, server) = bridge_with_mock(app).await.unwrap();
    assert_closed_pipe_failure(child, r#"{"jsonrpc":"2.0","method":"ping","id":1}"#).unwrap();
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancellation_is_scoped_to_the_typed_id_and_notifications_are_silent() {
    use serde_json::json;
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::sync::{Barrier, Semaphore};

    let both_started = Arc::new(Barrier::new(3));
    let started = both_started.clone();
    let replies = Arc::new(Semaphore::new(0));
    let app = Router::new().route(
        "/mcp",
        post(move |Json(request): Json<Value>| {
            let started = started.clone();
            let replies = replies.clone();
            async move {
                let id = &request["id"];
                if id.is_null() {
                    replies.add_permits(2);
                    return (http::StatusCode::ACCEPTED, Json(Value::Null));
                }
                started.wait().await;
                let _reply = tokio::time::timeout(Duration::from_secs(10), replies.acquire())
                    .await
                    .unwrap()
                    .unwrap();
                (
                    http::StatusCode::OK,
                    Json(json!({"jsonrpc":"2.0","id":id,"result":{}})),
                )
            }
        }),
    );
    let (mut child, server) = bridge_with_mock(app).await.unwrap();
    let mut input = child.stdin.take().unwrap();
    for id in [json!(7), json!("7")] {
        writeln!(
            input,
            "{}",
            json!({"jsonrpc":"2.0","id":id,"method":"ping"})
        )
        .unwrap();
    }
    tokio::time::timeout(Duration::from_secs(10), both_started.wait())
        .await
        .unwrap();
    writeln!(
        input,
        "{}",
        json!({"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":7}})
    )
    .unwrap();
    writeln!(
        input,
        "{}",
        json!({"jsonrpc":"2.0","method":"notifications/initialized"})
    )
    .unwrap();
    drop(input);
    let out = child.wait_with_output().unwrap();
    server.abort();
    assert!(out.status.success(), "{:?}", out.stderr);
    assert!(out.stdout.ends_with(b"\n"));
    let reply: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(reply, json!({"jsonrpc":"2.0","id":"7","result":{}}));
}

#[test]
fn version_on_closed_stdout_reports_a_cli_fault() {
    let child = {
        let _guard = SPAWN_LOCK
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (reader, writer) = std::io::pipe().unwrap();
        drop(reader);
        Command::new(env!("CARGO_BIN_EXE_gemini-gateway"))
            .arg("--version")
            .env_clear()
            .stdout(writer)
            .stderr(Stdio::piped())
            .spawn()
            .unwrap()
    };
    let output = child.wait_with_output().unwrap();
    assert_eq!(output.status.code(), Some(1));
    let diagnostic: Value = serde_json::from_slice(&output.stderr).unwrap();
    assert_eq!(diagnostic["error"]["code"], "CLI_STDOUT_FAILED");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn malformed_gateway_replies_fail_only_the_original_request() -> io::Result<()> {
    use serde_json::json;
    let app = Router::new().route(
        "/mcp",
        post(|Json(request): Json<Value>| async move {
            let reply = match request["id"].as_u64() {
                Some(1) => return (http::StatusCode::ACCEPTED, Json(Value::Null)),
                Some(2) => json!({"jsonrpc":"2.0","id":"2","result":{}}),
                Some(3) => {
                    json!({"jsonrpc":"2.0","id":3,"result":{},"error":{"code":1,"message":"bad"}})
                }
                Some(4) => json!({"jsonrpc":"2.0","id":4,"error":{"code":"invalid"}}),
                Some(5) => json!({"jsonrpc":"2.0","id":5,"result":{"protocolVersion":"unknown"}}),
                Some(6) => {
                    json!({"jsonrpc":"2.0","id":6,"error":{"code":-32601,"message":"Unknown"}})
                }
                _ => json!({"jsonrpc":"2.0","id":request["id"],"result":{}}),
            };
            (http::StatusCode::OK, Json(reply))
        }),
    );
    let (mut child, server) = bridge_with_mock(app).await?;
    let mut input = child.stdin.take().expect("bridge stdin");
    for id in 1..=7 {
        let method = if id == 5 { "initialize" } else { "ping" };
        writeln!(
            input,
            "{}",
            json!({"jsonrpc":"2.0","id":id,"method":method})
        )?;
    }
    drop(input);
    let out = child.wait_with_output()?;
    server.abort();
    assert!(out.status.success(), "{:?}", out.stderr);
    let mut replies = serde_json::Deserializer::from_slice(&out.stdout)
        .into_iter::<Value>()
        .collect::<Result<Vec<_>, _>>()?;
    replies.sort_by_key(|v| v["id"].as_u64());
    assert_eq!(replies.len(), 7, "{replies:?}");
    for (index, reply) in replies.iter().enumerate() {
        assert_eq!(reply["id"], index + 1);
        match index + 1 {
            6 => assert_eq!(reply["error"]["code"], -32601),
            7 => assert_eq!(reply["result"], json!({})),
            _ => assert_eq!(reply["error"]["code"], -32603),
        }
    }
    Ok(())
}

#[test]
fn invalid_input_is_never_a_notification_or_a_lossy_request() -> io::Result<()> {
    let mut child = bridge("http://127.0.0.1:1")?;
    let mut input = child.stdin.take().expect("bridge stdin");
    input.write_all(b"{\"jsonrpc\":\"2.0\",\"method\":\"ping\",\"id\":\"\xff\"}\n")?;
    input.write_all(
        br#"{"jsonrpc":"1.0","method":"notifications/cancelled"}
{"jsonrpc":"2.0","method":"ping","id":false}
"#,
    )?;
    drop(input);
    let out = child.wait_with_output()?;
    assert!(out.status.success());
    let replies = serde_json::Deserializer::from_slice(&out.stdout)
        .into_iter::<Value>()
        .collect::<Result<Vec<_>, _>>()?;
    assert_eq!(replies.len(), 3, "{replies:?}");
    for (reply, code) in replies.iter().zip([-32700, -32600, -32600]) {
        assert_eq!(reply.get("id"), Some(&Value::Null));
        assert_eq!(reply["error"]["code"], code);
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn duplicate_in_flight_id_cannot_replace_the_original_request() -> io::Result<()> {
    use serde_json::json;
    use std::sync::Arc;
    use tokio::sync::Notify;
    let release = Arc::new(Notify::new());
    let app = Router::new().route(
        "/mcp",
        post(move |Json(request): Json<Value>| {
            let release = release.clone();
            async move {
                match request["method"].as_str() {
                    Some("ping") => {
                        tokio::time::timeout(std::time::Duration::from_secs(5), release.notified())
                            .await
                            .expect("initialized notification");
                        Json(json!({"jsonrpc":"2.0","id":1,"result":{"first":true}}))
                    }
                    Some("notifications/initialized") => {
                        release.notify_one();
                        Json(Value::Null)
                    }
                    _ => Json(json!({"jsonrpc":"2.0","id":1,"result":{"first":false}})),
                }
            }
        }),
    );
    let (mut child, server) = bridge_with_mock(app).await?;
    child.stdin.take().expect("bridge stdin").write_all(
        br#"{"jsonrpc":"2.0","id":1,"method":"ping"}
{"jsonrpc":"2.0","id":1,"method":"tools/list"}
{"jsonrpc":"2.0","method":"notifications/initialized"}
"#,
    )?;
    let out = child.wait_with_output()?;
    server.abort();
    assert!(out.status.success());
    let replies = serde_json::Deserializer::from_slice(&out.stdout)
        .into_iter::<Value>()
        .collect::<Result<Vec<_>, _>>()?;
    assert_eq!(replies.len(), 2, "{replies:?}");
    assert!(
        replies
            .iter()
            .any(|v| v["id"] == 1 && v["result"]["first"] == true)
    );
    assert!(
        replies
            .iter()
            .any(|v| v.get("id") == Some(&Value::Null) && v["error"]["code"] == -32600),
        "{replies:?}"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stdio_bridge_streams_sse_progress_notifications_and_final_reply() -> io::Result<()> {
    use axum::body::Body;
    use axum::response::Response;
    use serde_json::json;

    let app = Router::new().route(
        "/mcp",
        post(|Json(request): Json<Value>| async move {
            let id = request["id"].clone();
            let sse = format!(
                ": connected\n\n: keepalive\n\nevent: message\ndata: {}\n\nevent: message\ndata: {}\n\n",
                json!({
                    "jsonrpc": "2.0",
                    "method": "notifications/progress",
                    "params": { "progressToken": "tok-1", "progress": 1, "message": "working" }
                }),
                json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": { "content": [{ "type": "text", "text": "SSE_STDIO_OK" }] }
                }),
            );
            Response::builder()
                .status(http::StatusCode::OK)
                .header("Content-Type", "text/event-stream; charset=utf-8")
                .body(Body::from(sse))
                .unwrap()
        }),
    );
    let (mut child, server) = bridge_with_mock(app).await?;
    child.stdin.take().expect("bridge stdin").write_all(
        br#"{"jsonrpc":"2.0","id":42,"method":"tools/call","params":{"name":"ask_gemini","arguments":{"prompt":"hi"},"_meta":{"progressToken":"tok-1"}}}
"#,
    )?;
    let out = child.wait_with_output()?;
    server.abort();
    assert!(out.status.success(), "{:?}", out.stderr);
    let messages = serde_json::Deserializer::from_slice(&out.stdout)
        .into_iter::<Value>()
        .collect::<Result<Vec<_>, _>>()?;
    assert_eq!(messages.len(), 2, "{messages:?}");
    assert_eq!(messages[0]["method"], "notifications/progress");
    assert_eq!(messages[0]["params"]["progressToken"], "tok-1");
    assert_eq!(messages[1]["id"], 42);
    assert_eq!(messages[1]["result"]["content"][0]["text"], "SSE_STDIO_OK");
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn initialize_error_does_not_store_session_id() -> io::Result<()> {
    use axum::http::HeaderMap;
    use serde_json::json;
    use std::io::{BufRead, BufReader};
    use std::sync::Arc;

    let ping_sids: Arc<Mutex<Vec<Option<String>>>> = Arc::new(Mutex::new(Vec::new()));
    let deleted: Arc<Mutex<Vec<Option<String>>>> = Arc::new(Mutex::new(Vec::new()));
    let ps = ping_sids.clone();
    let ds = deleted.clone();
    let app = Router::new().route(
        "/mcp",
        post(move |headers: HeaderMap, Json(req): Json<Value>| {
            let ps = ps.clone();
            async move {
                if req["method"] == "initialize" {
                    let body = json!({"jsonrpc":"2.0","id":req["id"],"error":{"code":-32600,"message":"bad init"}});
                    (
                        http::StatusCode::OK,
                        [("mcp-session-id", "mcp_shouldnotstore1")],
                        Json(body),
                    )
                } else {
                    let sid = headers
                        .get("mcp-session-id")
                        .and_then(|v| v.to_str().ok())
                        .map(str::to_string);
                    ps.lock().unwrap().push(sid);
                    (
                        http::StatusCode::OK,
                        [("mcp-session-id", "")],
                        Json(json!({"jsonrpc":"2.0","id":req["id"],"result":{}})),
                    )
                }
            }
        })
        .delete(move |headers: HeaderMap| {
            let ds = ds.clone();
            async move {
                let sid = headers
                    .get("mcp-session-id")
                    .and_then(|v| v.to_str().ok())
                    .map(str::to_string);
                ds.lock().unwrap().push(sid);
                http::StatusCode::NO_CONTENT
            }
        }),
    );
    let (mut child, server) = bridge_with_mock(app).await?;
    let mut input = child.stdin.take().expect("bridge stdin");
    let mut stdout = BufReader::new(child.stdout.take().expect("bridge stdout"));
    writeln!(input, r#"{{"jsonrpc":"2.0","id":1,"method":"initialize"}}"#)?;
    let mut line = String::new();
    stdout.read_line(&mut line)?;
    let init_reply: Value = serde_json::from_str(&line)?;
    assert_eq!(init_reply["error"]["code"], -32600);
    writeln!(input, r#"{{"jsonrpc":"2.0","id":2,"method":"ping"}}"#)?;
    drop(input);
    line.clear();
    stdout.read_line(&mut line)?;
    let status = child.wait()?;
    server.abort();
    assert!(status.success());
    assert_eq!(*ping_sids.lock().unwrap(), vec![None]);
    assert!(deleted.lock().unwrap().is_empty());
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn closed_stdout_after_initialize_deletes_mcp_session() -> io::Result<()> {
    use axum::http::HeaderMap;
    use serde_json::json;
    use std::io::{BufRead, BufReader};
    use std::sync::Arc;

    let deleted: Arc<Mutex<Vec<Option<String>>>> = Arc::new(Mutex::new(Vec::new()));
    let ds = deleted.clone();
    let app = Router::new().route(
        "/mcp",
        post(|Json(req): Json<Value>| async move {
            let body = if req["method"] == "initialize" {
                json!({"jsonrpc":"2.0","id":req["id"],"result":{"protocolVersion":"2025-11-25","capabilities":{},"serverInfo":{"name":"mock","version":"0.1"}}})
            } else {
                json!({"jsonrpc":"2.0","id":req["id"],"result":{}})
            };
            (
                http::StatusCode::OK,
                [("mcp-session-id", "mcp_cleanupafter01")],
                Json(body),
            )
        })
        .delete(move |headers: HeaderMap| {
            let ds = ds.clone();
            async move {
                let sid = headers
                    .get("mcp-session-id")
                    .and_then(|v| v.to_str().ok())
                    .map(str::to_string);
                ds.lock().unwrap().push(sid);
                http::StatusCode::NO_CONTENT
            }
        }),
    );
    let (mut child, server) = bridge_with_mock(app).await?;
    let mut input = child.stdin.take().expect("bridge stdin");
    let mut stdout = BufReader::new(child.stdout.take().expect("bridge stdout"));
    writeln!(input, r#"{{"jsonrpc":"2.0","id":1,"method":"initialize"}}"#)?;
    let mut line = String::new();
    stdout.read_line(&mut line)?;
    drop(stdout);
    wait_for_spawns_to_close_cloexec();
    writeln!(input, r#"{{"jsonrpc":"2.0","id":2,"method":"ping"}}"#)?;
    drop(input);
    let output = child.wait_with_output()?;
    server.abort();
    assert_eq!(output.status.code(), Some(1));
    let diagnostic: Value = serde_json::from_slice(&output.stderr)?;
    assert_eq!(diagnostic["error"]["code"], "MCP_STDOUT_FAILED");
    assert_eq!(
        *deleted.lock().unwrap(),
        vec![Some("mcp_cleanupafter01".to_string())]
    );
    Ok(())
}

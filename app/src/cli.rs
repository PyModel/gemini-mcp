//! Full CLI subcommand dispatcher matching `bin/gemini-gateway`
//! (`start`, `init`, `import-profile`, `create-key`, `native-youtube`, `reset-admin`,
//! `status`, `mcp` concurrent async stdio bridge, `login` with `--url` & loopback support, `help`).

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use http::{HeaderMap, HeaderValue, Method};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::sync::Semaphore;
use url::Url;

use crate::cli_login::run_login_cmd;
use crate::gateway::environment::{EnvSnapshot, load_local_environment, parse_bool_env};
use crate::gateway::error::GatewayFault;
use crate::gateway::mcp::{
    DEFAULT_MCP_PROTOCOL_VERSION, McpRequest, SUPPORTED_MCP_PROTOCOL_VERSIONS, json_rpc_error,
    rpc_id_key,
};
use crate::gateway::state::{OpenMode, StateStore};
use crate::wire::http1_stream::{SseEventDecoder, send_http1_stream};
use crate::wire::transport::send_http1_request;

const MAX_MCP_LINE_BYTES: usize = 32 * 1024 * 1024;
/// Sized to match `MAX_MCP_LINE_BYTES` so 20 MiB generated images (~26.7 MiB base64) succeed over stdio (`A-028`).
const MAX_MCP_RESPONSE_BYTES: usize = 32 * 1024 * 1024;
const MAX_BRIDGE_CONCURRENT: usize = 8;
pub(crate) const MAX_ADMIN_RESPONSE_BYTES: usize = 64 * 1024;

const HELP_TEXT: &str = r"Gemini-mcp · Native Direct Gateway

  gemini-gateway init           Initialize private state; admin password comes from .env / environment
  gemini-gateway login          Print Google OAuth URL; paste redirect URL (use --url ORIGIN from another host or docker exec inside container)
  gemini-gateway import-profile Configure Google OAuth client profile JSON on stdin (server stopped)
  gemini-gateway start [--daemon] [--auto-port] [--idle-timeout SECS]  Start gateway (foreground or background daemon)
  gemini-gateway stop           Stop background daemon via gateway.pid
  gemini-gateway restart        Restart background daemon
  gemini-gateway env [--shell|--json|--write]  Print or write 0600 gateway.env
  gemini-gateway chat [PROMPT] [-m MODEL] [-f FILE] [-i IMG] [--pdf PDF] [--json]  One-shot chat request via local gateway
  gemini-gateway image [PROMPT] [-r REF]... [-a RATIO] [-m MODEL] [-o PATH|-] [--json]  Generate/edit image via Nano Banana
  gemini-gateway music [PROMPT] [--format mp3|mp4] [--cover PATH] [-o PATH|-] [--json]  Generate music via Lyria 3.5
  gemini-gateway video [PROMPT] [--format mp4|gif] [-r REF]... [-a 16:9|9:16] [-o PATH|-] [--json]  Generate video/GIF via Veo
  gemini-gateway launch <claude|codex|opencode|pi> [--model M] [-- args...]  Zero-mutation client launcher
  gemini-gateway health         Process liveness probe (local /health; safe for Docker HEALTHCHECK)
  gemini-gateway status         Readiness check (/ready; never invokes a model)
  gemini-gateway check [--online] [--json]  Validate config, state, and optional account probes
  gemini-gateway models [--json]  List native models, aliases, and configured token prices
  gemini-gateway mcp            Stdio MCP bridge to the local gateway's POST /mcp endpoint
  gemini-gateway create-key LABEL  Print a new API key ONCE (server stopped)
  gemini-gateway setup-clients [--pi] [--opencode] [--codex] [--claude] [--cursor] [--relay] [--ocr] [--all] [--remove] [--use-env-ref] [--url ORIGIN] [--key KEY]  Auto-configure or clean up clients
  gemini-gateway native-youtube [on|off|default|status]  Inspect or set Native YouTube toggle (mutations require server stopped)
  gemini-gateway --version      Print package version
  Admin password: edit untracked .env GATEWAY_ADMIN_PASSWORD and restart (no state-password reset)

State: GATEWAY_DATA_DIR (default ~/.gemini-mcp), private and independent of legacy config.
Google login: open /admin or run `gemini-gateway login` (supports both localhost loopback and remote callback URL paste). You perform Google/MFA.
No App, dylib, IPC or tool executor. Tools use an explicitly disclosed prompt protocol.";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CliOutcome {
    StartServer,
    ExitOk,
    ExitFailed,
}

pub(crate) fn write_cli_output(value: impl std::fmt::Display) -> Result<(), GatewayFault> {
    let mut out = std::io::stdout().lock();
    writeln!(out, "{value}")
        .and_then(|()| out.flush())
        .map_err(|_| GatewayFault::new("CLI_STDOUT_FAILED", 500))
}

/// Runs a CLI subcommand when arguments are present.
pub async fn run_cli(args: &[String]) -> Result<CliOutcome, GatewayFault> {
    let Some((cmd, rest)) = args.split_first() else {
        return Ok(CliOutcome::StartServer);
    };
    let env = if cmd == "mcp" {
        EnvSnapshot::default()
    } else {
        load_local_environment()?
    };
    let resolve_dir = || {
        env.get("GATEWAY_DATA_DIR")
            .filter(|s| !s.is_empty())
            .map_or_else(StateStore::default_directory, std::path::PathBuf::from)
    };
    let admin_pw = env.get("GATEWAY_ADMIN_PASSWORD");
    match cmd.as_str() {
        "start" => {
            let opts = crate::cli_daemon::parse_start_options(rest)?;
            if opts.daemon {
                return crate::cli_daemon::run_daemon_start(&opts, &env, &resolve_dir()).await;
            }
            Ok(CliOutcome::StartServer)
        }
        "stop" => {
            if !rest.is_empty() {
                return Err(GatewayFault::bad_request("UNSUPPORTED_ARGUMENT"));
            }
            crate::cli_daemon::run_daemon_stop(&resolve_dir()).await
        }
        "restart" => {
            let opts = crate::cli_daemon::parse_start_options(rest)?;
            let dir = resolve_dir();
            crate::cli_daemon::run_daemon_stop(&dir).await?;
            crate::cli_daemon::run_daemon_start(&opts, &env, &dir).await
        }
        "env" => crate::cli_daemon::run_env_cmd(rest, &env, &resolve_dir()),
        "check" => crate::cli_check::run_check_cmd(rest, &env, &resolve_dir()).await,
        "models" => crate::cli_check::run_models_cmd(rest, &env, &resolve_dir()),
        "launch" => crate::cli_launch::run_launch_cmd(rest, &env, &resolve_dir()),
        "chat" => crate::cli_chat::run_chat_cmd(rest, &env, &resolve_dir()).await,
        "image" => crate::cli_media::run_image_cmd(rest, &env, &resolve_dir()).await,
        "music" => crate::cli_media::run_music_cmd(rest, &env, &resolve_dir()).await,
        "video" => crate::cli_media::run_video_cmd(rest, &env, &resolve_dir()).await,
        "init" => {
            if !rest.is_empty() {
                return Err(GatewayFault::bad_request("UNSUPPORTED_ARGUMENT"));
            }
            // A-014: lock state directory before initializing so `init` cannot race a running server.
            let mut store =
                StateStore::open(&resolve_dir(), admin_pw.as_deref(), OpenMode::OpenExisting)?;
            store.lock()?;
            store.reload()?;
            store.ensure_initialized()?;
            let dir_str = store.directory.display().to_string();
            store.unlock();
            write_cli_output(json!({
                "initialized": true,
                "directory": dir_str,
            }))?;
            Ok(CliOutcome::ExitOk)
        }
        "import-profile" => {
            if !rest.is_empty() {
                return Err(GatewayFault::bad_request("UNSUPPORTED_ARGUMENT"));
            }
            let mut raw = Vec::new();
            std::io::stdin()
                .take(1024 * 1024 + 1)
                .read_to_end(&mut raw)
                .map_err(|_| GatewayFault::bad_request("INVALID_JSON"))?;
            if raw.len() > 1024 * 1024 {
                return Err(GatewayFault::bad_request("INPUT_TOO_LARGE"));
            }
            let parsed: Value = serde_json::from_slice(&raw)
                .map_err(|_| GatewayFault::bad_request("INVALID_JSON"))?;
            let profile = crate::wire::oauth::validate_oauth_profile(&parsed)
                .ok_or_else(|| GatewayFault::bad_request("INVALID_OAUTH_PROFILE"))?;
            let mut store =
                StateStore::open(&resolve_dir(), admin_pw.as_deref(), OpenMode::OpenExisting)?;
            store.lock()?;
            store.reload()?;
            if !store.data.accounts.is_empty() {
                store.unlock();
                return Err(GatewayFault::new(
                    "PROFILE_CHANGE_REQUIRES_EMPTY_ACCOUNTS",
                    409,
                ));
            }
            store.data.profile = Some(
                serde_json::to_value(profile)
                    .map_err(|_| GatewayFault::new("INTERNAL_ERROR", 500))?,
            );
            store.save()?;
            store.unlock();
            write_cli_output(json!({ "profileImported": true }))?;
            Ok(CliOutcome::ExitOk)
        }
        "create-key" => {
            let mut store =
                StateStore::open(&resolve_dir(), admin_pw.as_deref(), OpenMode::OpenExisting)?;
            store.lock()?;
            store.reload()?;
            let label = if rest.is_empty() {
                "CLI key".to_string()
            } else {
                rest.join(" ")
            };
            let created = store.create_key(&label)?;
            store.unlock();
            write_cli_output(created)?;
            Ok(CliOutcome::ExitOk)
        }
        "native-youtube" => {
            if rest.len() > 1 {
                return Err(GatewayFault::bad_request("UNSUPPORTED_ARGUMENT"));
            }
            let action = rest.first().map_or("status", String::as_str);
            if !matches!(action, "status" | "on" | "off" | "default") {
                return Err(GatewayFault::bad_request("UNSUPPORTED_ARGUMENT"));
            }
            let env_default = parse_bool_env(
                env.get("GATEWAY_NATIVE_YOUTUBE").as_deref(),
                "INVALID_NATIVE_YOUTUBE",
            )?;
            let mut store =
                StateStore::open(&resolve_dir(), admin_pw.as_deref(), OpenMode::OpenExisting)?;
            store.native_youtube_default = env_default;
            if action == "status" {
                write_cli_output(json!({
                    "nativeYoutubeEnabled": store.settings().native_youtube_enabled,
                    "source": store.native_youtube_source(),
                    "envDefault": env_default,
                }))?;
            } else {
                store.lock()?;
                store.reload()?;
                let next = if action == "default" {
                    store.clear_native_youtube_override()?
                } else {
                    store.update_settings(&json!({ "nativeYoutubeEnabled": action == "on" }))?
                };
                store.unlock();
                write_cli_output(json!({
                    "nativeYoutubeEnabled": next.native_youtube_enabled,
                    "source": store.native_youtube_source(),
                    "envDefault": env_default,
                }))?;
            }
            Ok(CliOutcome::ExitOk)
        }
        "health" => run_health_cmd(&env).await,
        "status" => run_status_cmd(&env).await,
        "version" | "--version" | "-V" => {
            write_cli_output(format_args!(
                "gemini-gateway {}",
                crate::gateway::http::PACKAGE_VERSION
            ))?;
            Ok(CliOutcome::ExitOk)
        }
        "mcp" => {
            if !rest.is_empty() {
                return Err(GatewayFault::bad_request("UNSUPPORTED_ARGUMENT"));
            }
            run_mcp_stdio_bridge(&env).await
        }
        "login" => run_login_cmd(rest, &env, resolve_dir(), admin_pw.as_deref()).await,
        "setup-clients" => {
            let res = crate::setup_clients::run_setup_clients(rest, &env, resolve_dir(), admin_pw)?;
            write_cli_output(res)?;
            Ok(CliOutcome::ExitOk)
        }
        "reset-admin" => Err(GatewayFault::new("ADMIN_PASSWORD_MANAGED_BY_ENV", 409)),
        "help" | "--help" | "-h" => {
            write_cli_output(HELP_TEXT)?;
            Ok(CliOutcome::ExitOk)
        }
        _ => Err(GatewayFault::bad_request("UNKNOWN_COMMAND")),
    }
}

fn local_loopback_origin(env: &EnvSnapshot) -> String {
    let host = env
        .get("GATEWAY_HOST")
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "127.0.0.1".into());
    let url_host = if host == "::1" { "[::1]" } else { "127.0.0.1" };
    let port = env
        .get("PORT")
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "47821".into());
    format!("http://{url_host}:{port}")
}

pub(crate) fn is_loopback_url(url: &Url) -> bool {
    let host = url.host_str().unwrap_or("").to_ascii_lowercase();
    matches!(host.as_str(), "127.0.0.1" | "localhost" | "[::1]")
}

async fn run_health_cmd(env: &EnvSnapshot) -> Result<CliOutcome, GatewayFault> {
    let url = Url::parse(&format!("{}/health", local_loopback_origin(env)))
        .map_err(|_| GatewayFault::bad_request("INVALID_GATEWAY_URL"))?;
    // Loopback health probes bypass outbound HTTP_PROXY (`A-027`).
    let no_proxy_env = EnvSnapshot::from_pairs([("NO_PROXY", "*")]);
    let resp = send_http1_request(
        &url,
        Method::GET,
        HeaderMap::new(),
        Bytes::new(),
        Duration::from_secs(3),
        MAX_ADMIN_RESPONSE_BYTES,
        &no_proxy_env,
    )
    .await?;
    let parsed: Value = serde_json::from_slice(&resp.body)
        .map_err(|_| GatewayFault::new("INVALID_RESPONSE", 502))?;
    write_cli_output(parsed)?;
    if resp.status.is_success() {
        Ok(CliOutcome::ExitOk)
    } else {
        Ok(CliOutcome::ExitFailed)
    }
}

async fn run_status_cmd(env: &EnvSnapshot) -> Result<CliOutcome, GatewayFault> {
    let origin = env
        .get("GATEWAY_PUBLIC_ORIGIN")
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| local_loopback_origin(env));
    let url = Url::parse(&origin)
        .and_then(|u| u.join("/ready"))
        .map_err(|_| GatewayFault::bad_request("INVALID_GATEWAY_URL"))?;
    let probe_env = if is_loopback_url(&url) {
        EnvSnapshot::from_pairs([("NO_PROXY", "*")])
    } else {
        env.clone()
    };
    let resp = send_http1_request(
        &url,
        Method::GET,
        HeaderMap::new(),
        Bytes::new(),
        Duration::from_secs(3),
        MAX_ADMIN_RESPONSE_BYTES,
        &probe_env,
    )
    .await?;
    let parsed: Value = serde_json::from_slice(&resp.body)
        .map_err(|_| GatewayFault::new("INVALID_RESPONSE", 502))?;
    write_cli_output(parsed)?;
    if resp.status.is_success() {
        Ok(CliOutcome::ExitOk)
    } else {
        Ok(CliOutcome::ExitFailed)
    }
}

type ActiveBridgeMap = Arc<Mutex<BTreeMap<String, (u64, bool, Option<tokio::task::AbortHandle>)>>>;

/// Removes a request's in-flight entry on every task exit, unless a newer request reused its ID.
struct ActiveIdCleanup {
    map: ActiveBridgeMap,
    key: Option<String>,
    gen_id: u64,
}

impl Drop for ActiveIdCleanup {
    fn drop(&mut self) {
        if let Some(ref k) = self.key
            && let Ok(mut guard) = self.map.lock()
            && guard.get(k).is_some_and(|(g, _, _)| *g == self.gen_id)
        {
            guard.remove(k);
        }
    }
}

enum BoundedLine {
    Eof,
    Line(Vec<u8>),
    TooLong,
}

async fn read_bounded_line<R: tokio::io::AsyncBufRead + Unpin>(
    reader: &mut R,
    max_bytes: usize,
) -> std::io::Result<BoundedLine> {
    let mut buf = Vec::new();
    let mut exceeded = false;
    loop {
        let available = reader.fill_buf().await?;
        if available.is_empty() {
            if exceeded {
                return Ok(BoundedLine::TooLong);
            }
            if buf.is_empty() {
                return Ok(BoundedLine::Eof);
            }
            return Ok(BoundedLine::Line(buf));
        }
        if let Some(chunk) = available
            .iter()
            .position(|&b| b == b'\n')
            .and_then(|nl_pos| available.get(..=nl_pos))
        {
            let consumed = chunk.len();
            if !exceeded && buf.len().saturating_add(consumed) <= max_bytes {
                buf.extend_from_slice(chunk);
            } else {
                exceeded = true;
            }
            reader.consume(consumed);
            if exceeded {
                return Ok(BoundedLine::TooLong);
            }
            return Ok(BoundedLine::Line(buf));
        }
        let len = available.len();
        if !exceeded && buf.len().saturating_add(len) <= max_bytes {
            buf.extend_from_slice(available);
        } else {
            exceeded = true;
            buf.clear();
        }
        reader.consume(len);
    }
}

fn header_session_id(headers: &HeaderMap) -> Option<String> {
    headers
        .get("mcp-session-id")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

fn replace_session_id(
    slot: &Arc<Mutex<Option<String>>>,
    next: &str,
) -> Result<Option<String>, GatewayFault> {
    let mut guard = slot.lock()?;
    if guard.as_deref() == Some(next) {
        return Ok(None);
    }
    Ok(guard.replace(next.to_string()))
}

fn commit_init_session(
    reply: &Value,
    is_initialize: bool,
    resp_sid: Option<&str>,
    proto: &Arc<Mutex<String>>,
    session: &Arc<Mutex<Option<String>>>,
) -> Result<Option<String>, GatewayFault> {
    if !is_initialize {
        return Ok(None);
    }
    let Some(ver) = reply
        .pointer("/result/protocolVersion")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
    else {
        return Ok(None);
    };
    *proto.lock()? = ver.to_string();
    resp_sid.map_or(Ok(None), |sid| replace_session_id(session, sid))
}

fn set_session_auth_headers(h: &mut HeaderMap, sid: &str, api_key: Option<&str>) {
    if let Ok(v) = HeaderValue::from_str(sid) {
        h.insert(http::header::HeaderName::from_static("mcp-session-id"), v);
    }
    if let Some(key) = api_key
        && let Ok(v) = HeaderValue::from_str(&format!("Bearer {key}"))
    {
        h.insert(http::header::AUTHORIZATION, v);
    }
}

async fn delete_mcp_session(mcp_url: &Url, sid: &str, api_key: Option<&str>, env: &EnvSnapshot) {
    let mut h = HeaderMap::new();
    set_session_auth_headers(&mut h, sid, api_key);
    let _ = send_http1_request(
        mcp_url,
        Method::DELETE,
        h,
        Bytes::new(),
        Duration::from_secs(2),
        MAX_ADMIN_RESPONSE_BYTES,
        env,
    )
    .await;
}

async fn write_reply_and_retire(
    stdout: &tokio::sync::Mutex<()>,
    msg: &Value,
    displaced: Option<String>,
    mcp_url: &Url,
    api_key: Option<&str>,
    env: &EnvSnapshot,
) -> Result<(), GatewayFault> {
    let res = write_stdout_json(stdout, msg).await;
    if let Some(old_sid) = displaced {
        delete_mcp_session(mcp_url, &old_sid, api_key, env).await;
    }
    res
}

async fn write_stdout_json(
    stdout: &tokio::sync::Mutex<()>,
    value: &Value,
) -> Result<(), GatewayFault> {
    let mut line =
        serde_json::to_vec(value).map_err(|_| GatewayFault::new("INTERNAL_ERROR", 500))?;
    line.push(b'\n');
    let _guard = stdout.lock().await;
    tokio::task::spawn_blocking(move || {
        let mut out = std::io::stdout().lock();
        out.write_all(&line)?;
        out.flush()
    })
    .await
    .map_err(|_| GatewayFault::new("MCP_STDOUT_FAILED", 500))?
    .map_err(|_| GatewayFault::new("MCP_STDOUT_FAILED", 500))
}

fn valid_mcp_reply(reply: &Value, id: &Value, initialize: bool) -> bool {
    if reply.get("jsonrpc").and_then(Value::as_str) != Some("2.0")
        || reply.get("id") != Some(id)
        || reply.get("method").is_some()
    {
        return false;
    }
    match (reply.get("result"), reply.get("error")) {
        (Some(Value::Object(result)), None) => {
            !initialize
                || result
                    .get("protocolVersion")
                    .and_then(Value::as_str)
                    .is_some_and(|version| SUPPORTED_MCP_PROTOCOL_VERSIONS.contains(&version))
        }
        (None, Some(Value::Object(error))) => {
            error.get("code").is_some_and(Value::is_i64)
                && error.get("message").is_some_and(Value::is_string)
        }
        _ => false,
    }
}

async fn handle_sse_mcp_payload(
    payload: &str,
    req_id: &Value,
    is_initialize: bool,
    stdout_clone: &tokio::sync::Mutex<()>,
) -> Result<Option<Value>, GatewayFault> {
    let Ok(msg) = serde_json::from_str::<Value>(payload) else {
        return Ok(None);
    };
    if msg.get("jsonrpc").and_then(Value::as_str) == Some("2.0")
        && msg.get("method").and_then(Value::as_str).is_some()
        && msg.get("id").is_none()
    {
        write_stdout_json(stdout_clone, &msg).await?;
        return Ok(None);
    }
    Ok(valid_mcp_reply(&msg, req_id, is_initialize).then_some(msg))
}

fn check_bridge_task(
    joined: Result<Result<(), GatewayFault>, tokio::task::JoinError>,
) -> Result<(), GatewayFault> {
    match joined {
        Ok(result) => result,
        Err(err) if err.is_cancelled() => Ok(()),
        Err(_) => Err(GatewayFault::new("MCP_TASK_FAILED", 500)),
    }
}

async fn run_mcp_stdio_bridge(env: &EnvSnapshot) -> Result<CliOutcome, GatewayFault> {
    let origin = env
        .get("GEMINI_GATEWAY_URL")
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .or_else(|| {
            env.get("GATEWAY_PUBLIC_ORIGIN")
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
        })
        .unwrap_or_else(|| local_loopback_origin(env));
    let mcp_url = Url::parse(origin.trim())
        .and_then(|u| u.join("/mcp"))
        .map_err(|_| GatewayFault::bad_request("INVALID_GATEWAY_URL"))?;
    if !matches!(mcp_url.scheme(), "http" | "https")
        || !mcp_url.username().is_empty()
        || mcp_url.password().is_some()
    {
        return Err(GatewayFault::bad_request("INVALID_GATEWAY_URL"));
    }
    if mcp_url.scheme() == "http" && !is_loopback_url(&mcp_url) {
        return Err(GatewayFault::bad_request("INVALID_GATEWAY_URL"));
    }
    let api_key = env
        .get("GEMINI_GATEWAY_API_KEY")
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());

    let mut reader = BufReader::new(tokio::io::stdin());
    let stdout = Arc::new(tokio::sync::Mutex::new(()));
    let sem = Arc::new(Semaphore::new(MAX_BRIDGE_CONCURRENT));
    // Track (generation, is_initialize, Option<AbortHandle>); `None` marks a cancelling ID (`A-019`).
    let active_by_id: ActiveBridgeMap = Arc::new(Mutex::new(BTreeMap::new()));
    let mut next_gen = 0u64;
    let negotiated_protocol: Arc<Mutex<String>> =
        Arc::new(Mutex::new(DEFAULT_MCP_PROTOCOL_VERSION.into()));
    let mcp_session_id: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
    let mut handles = tokio::task::JoinSet::new();

    let loop_res: Result<(), GatewayFault> = async {
    loop {
        // A completed task must wake an idle bridge. Keep the read alive across
        // completions because it may already have consumed a partial line.
        let next_line = read_bounded_line(&mut reader, MAX_MCP_LINE_BYTES);
        tokio::pin!(next_line);
        let input = loop {
            tokio::select! {
                biased;
                Some(done) = handles.join_next(), if !handles.is_empty() => check_bridge_task(done)?,
                input = &mut next_line => break input,
            }
        };
        let raw_line = match input {
            Ok(BoundedLine::Eof) => break,
            Ok(BoundedLine::TooLong) => {
                let err = json_rpc_error(Value::Null, -32600, "Request line exceeds maximum size");
                write_stdout_json(&stdout, &err).await?;
                continue;
            }
            Ok(BoundedLine::Line(l)) => l,
            Err(_) => return Err(GatewayFault::new("MCP_STDIN_FAILED", 500)),
        };
        if raw_line.iter().all(u8::is_ascii_whitespace) {
            continue;
        }
        let parsed: Value = if let Ok(v) = serde_json::from_slice(&raw_line) {
            v
        } else {
            let err = json_rpc_error(Value::Null, -32700, "Parse error");
            write_stdout_json(&stdout, &err).await?;
            continue;
        };
        let request = match McpRequest::parse_envelope(&parsed) {
            Ok(crate::gateway::mcp::McpEnvelope::Request(request)) => request,
            Ok(crate::gateway::mcp::McpEnvelope::ClientResponse) => continue,
            Err(error) => {
                write_stdout_json(&stdout, &error).await?;
                continue;
            }
        };
        let has_id = request.id.is_some();
        let req_id = request.id.cloned().unwrap_or(Value::Null);

        if !has_id && request.method == "notifications/cancelled" {
            let sid_opt = mcp_session_id.lock()?.clone();
            if let Some(target_key) = request
                .params
                .and_then(|p| p.get("requestId"))
                .and_then(rpc_id_key)
            {
                let mut guard = active_by_id.lock()?;
                let Some((_, false, abort_opt)) = guard.get_mut(&target_key) else {
                    continue;
                };
                let Some(abort_handle) = abort_opt.take() else {
                    continue;
                };
                abort_handle.abort();
                if let Some(sid) = sid_opt {
                    next_gen = next_gen.wrapping_add(1);
                    let cancel_gen = next_gen;
                    let map_c = Arc::clone(&active_by_id);
                    let key_c = target_key.clone();
                    let url_c = mcp_url.clone();
                    let api_c = api_key.clone();
                    let env_c = env.clone();
                    let proto_c = Arc::clone(&negotiated_protocol);
                    let body_c = serde_json::to_vec(&parsed).unwrap_or_default();
                    guard.insert(target_key, (cancel_gen, false, None));
                    drop(guard);
                    handles.spawn(async move {
                        let _cleanup = ActiveIdCleanup {
                            map: map_c,
                            key: Some(key_c),
                            gen_id: cancel_gen,
                        };
                        let mut h = HeaderMap::new();
                        h.insert(
                            http::header::CONTENT_TYPE,
                            HeaderValue::from_static("application/json"),
                        );
                        if let Some(pv) = proto_c.lock().ok().as_deref().cloned()
                            && let Ok(v) = HeaderValue::from_str(&pv)
                        {
                            h.insert(
                                http::header::HeaderName::from_static("mcp-protocol-version"),
                                v,
                            );
                        }
                        set_session_auth_headers(&mut h, &sid, api_c.as_deref());
                        let _ = send_http1_request(
                            &url_c,
                            Method::POST,
                            h,
                            Bytes::from(body_c),
                            Duration::from_secs(2),
                            MAX_ADMIN_RESPONSE_BYTES,
                            &env_c,
                        )
                        .await;
                        Ok(())
                    });
                } else {
                    guard.remove(&target_key);
                }
            }
            continue;
        }

        // Only this reader inserts IDs. Completed requests remove only their own generation.
        let id_key = request.id.and_then(rpc_id_key);
        if let Some(key) = &id_key
            && active_by_id.lock()?.contains_key(key)
        {
            let error = json_rpc_error(Value::Null, -32600, "Duplicate in-flight request ID");
            write_stdout_json(&stdout, &error).await?;
            continue;
        }

        let Ok(permit) = Arc::clone(&sem).try_acquire_owned() else {
            if has_id {
                let err = json_rpc_error(
                    req_id,
                    -32000,
                    format!(
                        "Bridge concurrency limit ({MAX_BRIDGE_CONCURRENT}) reached; retry later"
                    ),
                );
                write_stdout_json(&stdout, &err).await?;
            }
            continue;
        };

        let is_initialize = request.method == "initialize";
        next_gen = next_gen.wrapping_add(1);
        let gen_id = next_gen;
        let url_clone = mcp_url.clone();
        let key_clone = api_key.clone();
        let env_clone = env.clone();
        let stdout_clone = Arc::clone(&stdout);
        let active_clone = Arc::clone(&active_by_id);
        let proto_clone = Arc::clone(&negotiated_protocol);
        let session_clone = Arc::clone(&mcp_session_id);
        let id_key_for_task = id_key.clone();
        // Register before the task can finish and remove its own ID.
        let mut active_guard = active_by_id.lock()?;
        let abort_handle = handles.spawn(async move {
            let _permit = permit;
            let active_cleanup = ActiveIdCleanup {
                map: Arc::clone(&active_clone),
                key: id_key_for_task.clone(),
                gen_id,
            };

            let mut headers = HeaderMap::new();
            headers.insert(
                http::header::CONTENT_TYPE,
                HeaderValue::from_static("application/json"),
            );
            headers.insert(
                http::header::ACCEPT,
                HeaderValue::from_static("application/json, text/event-stream"),
            );
            // A-018: omit MCP-Protocol-Version on `initialize` per Streamable HTTP 2025-06-18.
            if !is_initialize {
                let proto_ver = proto_clone.lock()?.clone();
                headers.insert(
                    http::header::HeaderName::from_static("mcp-protocol-version"),
                    HeaderValue::from_str(&proto_ver)
                        .map_err(|_| GatewayFault::new("INVALID_RESPONSE", 502))?,
                );
                if let Some(sid) = session_clone.lock()?.clone()
                    && let Ok(val) = HeaderValue::from_str(&sid)
                {
                    headers.insert(http::header::HeaderName::from_static("mcp-session-id"), val);
                }
            }
            if let Some(ref key) = key_clone {
                let val = HeaderValue::from_str(&format!("Bearer {key}"))
                    .map_err(|_| GatewayFault::bad_request("INVALID_API_KEY"))?;
                headers.insert(http::header::AUTHORIZATION, val);
            }
            let body = serde_json::to_vec(&parsed)
                .map_err(|_| GatewayFault::new("INTERNAL_ERROR", 500))?;
            let unary_deadline = std::time::Instant::now() + Duration::from_secs(300);
            let result = send_http1_stream(
                &url_clone,
                Method::POST,
                headers,
                Bytes::from(body),
                Duration::from_secs(300),
                &env_clone,
            )
            .await;

            match result {
                Ok(mut resp) => {
                    if !has_id {
                        drop(active_cleanup);
                        return Ok(());
                    }
                    let resp_sid = header_session_id(&resp.headers);
                    if resp.status.is_success() && resp.is_event_stream() {
                        let mut decoder = SseEventDecoder::new(MAX_MCP_RESPONSE_BYTES);
                        let mut reply_msg: Option<Value> = None;
                        let mut stream_err: Option<GatewayFault> = None;
                        loop {
                            match resp.next_chunk(Duration::from_secs(300)).await {
                                Ok(Some(chunk)) => match decoder.push(&chunk) {
                                    Ok(events) => {
                                        for payload in events {
                                            if let Some(msg) = handle_sse_mcp_payload(
                                                &payload,
                                                &req_id,
                                                is_initialize,
                                                &stdout_clone,
                                            )
                                            .await?
                                            {
                                                reply_msg = Some(msg);
                                                break;
                                            }
                                        }
                                        if reply_msg.is_some() {
                                            break;
                                        }
                                    }
                                    Err(err) => {
                                        stream_err = Some(err);
                                        break;
                                    }
                                },
                                Ok(None) => {
                                    match decoder.finish() {
                                        Ok(Some(payload)) => {
                                            reply_msg = handle_sse_mcp_payload(
                                                &payload,
                                                &req_id,
                                                is_initialize,
                                                &stdout_clone,
                                            )
                                            .await?;
                                        }
                                        Ok(None) => {}
                                        Err(err) => stream_err = Some(err),
                                    }
                                    break;
                                }
                                Err(err) => {
                                    stream_err = Some(err);
                                    break;
                                }
                            }
                        }
                        drop(active_cleanup);
                        if let Some(reply) = reply_msg {
                            let displaced = commit_init_session(
                                &reply,
                                is_initialize,
                                resp_sid.as_deref(),
                                &proto_clone,
                                &session_clone,
                            )?;
                            write_reply_and_retire(
                                &stdout_clone,
                                &reply,
                                displaced,
                                &url_clone,
                                key_clone.as_deref(),
                                &env_clone,
                            )
                            .await?;
                        } else {
                            let msg = stream_err.map_or_else(
                                || "Invalid JSON-RPC response from gateway /mcp".to_string(),
                                |e| e.to_string(),
                            );
                            let err = json_rpc_error(req_id, -32603, msg);
                            write_stdout_json(&stdout_clone, &err).await?;
                        }
                    } else {
                        let status = resp.status;
                        let body_budget =
                            unary_deadline.saturating_duration_since(std::time::Instant::now());
                        let body_res = if body_budget.is_zero() {
                            Err(GatewayFault::new("NATIVE_TURN_TIMEOUT", 504))
                        } else {
                            resp.collect_limited(MAX_MCP_RESPONSE_BYTES, body_budget)
                                .await
                        };
                        drop(active_cleanup);
                        let body = match body_res {
                            Ok(b) => b,
                            Err(e) => {
                                let err = json_rpc_error(req_id, -32603, e.to_string());
                                write_stdout_json(&stdout_clone, &err).await?;
                                return Ok(());
                            }
                        };
                        let parsed_reply: Option<Value> = serde_json::from_slice(&body).ok();
                        if !status.is_success() {
                            let rpc_code = parsed_reply
                                .as_ref()
                                .and_then(|v| v.pointer("/error/code"))
                                .and_then(Value::as_i64)
                                .unwrap_or(-32000);
                            let code = parsed_reply
                                .as_ref()
                                .and_then(|v| v.pointer("/error/code"))
                                .and_then(Value::as_str)
                                .map_or_else(
                                    || format!("HTTP_{}", status.as_u16()),
                                    str::to_string,
                                );
                            let msg = parsed_reply
                                .as_ref()
                                .and_then(|v| v.pointer("/error/message"))
                                .and_then(Value::as_str)
                                .map_or_else(
                                    || format!("Gateway /mcp returned HTTP {}", status.as_u16()),
                                    str::to_string,
                                );
                            let text = if msg.is_empty() {
                                code
                            } else if msg.contains(&code) {
                                msg
                            } else {
                                format!("{code}: {msg}")
                            };
                            let err = json_rpc_error(req_id, rpc_code, text);
                            write_stdout_json(&stdout_clone, &err).await?;
                        } else if status != http::StatusCode::ACCEPTED
                            && let Some(reply) = parsed_reply
                            && valid_mcp_reply(&reply, &req_id, is_initialize)
                        {
                            // Retain negotiated MCP protocolVersion and session only on valid init (`A-043`).
                            let displaced = commit_init_session(
                                &reply,
                                is_initialize,
                                resp_sid.as_deref(),
                                &proto_clone,
                                &session_clone,
                            )?;
                            write_reply_and_retire(
                                &stdout_clone,
                                &reply,
                                displaced,
                                &url_clone,
                                key_clone.as_deref(),
                                &env_clone,
                            )
                            .await?;
                        } else {
                            let err = json_rpc_error(
                                req_id,
                                -32603,
                                "Invalid JSON-RPC response from gateway /mcp",
                            );
                            write_stdout_json(&stdout_clone, &err).await?;
                        }
                    }
                }
                Err(e) => {
                    drop(active_cleanup);
                    if has_id {
                        let err = json_rpc_error(req_id, -32603, e.to_string());
                        write_stdout_json(&stdout_clone, &err).await?;
                    }
                }
            }
            Ok(())
        });
        if let Some(k) = id_key {
            active_guard.insert(k, (gen_id, is_initialize, Some(abort_handle)));
        }
    }

    while let Some(done) = handles.join_next().await {
        check_bridge_task(done)?;
    }
    Ok(())
    }
    .await;
    if loop_res.is_err() {
        handles.abort_all();
    }
    let final_sid = mcp_session_id
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .take();
    if let Some(sid) = final_sid {
        delete_mcp_session(&mcp_url, &sid, api_key.as_deref(), env).await;
    }
    loop_res.map(|()| CliOutcome::ExitOk)
}

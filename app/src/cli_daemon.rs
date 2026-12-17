//! Daemon lifecycle (`start --daemon`, `stop`, `restart`, `--auto-port`, `--idle-timeout`)
//! and `0600` environment file export (`gemini-gateway env`) (`G-16`).

use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Duration;

use bytes::Bytes;
use http::{HeaderMap, Method};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use url::Url;

use crate::cli::{CliOutcome, write_cli_output};
use crate::gateway::environment::{EnvSnapshot, check_no_symlink_ancestors};
use crate::gateway::error::GatewayFault;
use crate::gateway::state::{OpenMode, StateStore, random_hex};
use crate::wire::transport::send_http1_request;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DaemonPidRecord {
    pub pid: u32,
    pub host: String,
    pub port: u16,
    pub url: String,
    pub log_file: String,
}

/// How long `start --daemon` waits for a booting server, or for its own child, to answer `/health`.
const DAEMON_START_BUDGET: Duration = Duration::from_secs(6);
/// How long a launcher waits for another launcher: its two start budgets plus probe slack.
const DAEMON_LAUNCHER_WAIT: Duration = Duration::from_secs(15);
const DAEMON_POLL_INTERVAL: Duration = Duration::from_millis(100);

/// Options parsed for `gemini-gateway start`.
#[derive(Debug, Clone, Default)]
pub struct StartOptions {
    pub daemon: bool,
    pub auto_port: bool,
    pub idle_timeout_secs: Option<u64>,
}

pub fn parse_start_options(args: &[String]) -> Result<StartOptions, GatewayFault> {
    let mut opts = StartOptions::default();
    let mut rest = args;
    while let Some((flag, tail)) = rest.split_first() {
        rest = match (flag.as_str(), tail) {
            ("--daemon" | "-d", _) => {
                opts.daemon = true;
                tail
            }
            ("--auto-port", _) => {
                opts.auto_port = true;
                tail
            }
            ("--idle-timeout", [value, tail @ ..]) => {
                let secs = value
                    .trim()
                    .parse::<u64>()
                    .ok()
                    .filter(|&v| v > 0 && v <= 86_400)
                    .ok_or_else(|| GatewayFault::bad_request("INVALID_IDLE_TIMEOUT"))?;
                opts.idle_timeout_secs = Some(secs);
                tail
            }
            _ => return Err(GatewayFault::bad_request("UNSUPPORTED_ARGUMENT")),
        };
    }
    Ok(opts)
}

#[must_use]
pub fn pid_file_path(data_dir: &Path) -> PathBuf {
    data_dir.join("gateway.pid")
}

#[must_use]
pub fn env_file_path(data_dir: &Path) -> PathBuf {
    data_dir.join("gateway.env")
}

#[must_use]
pub fn log_file_path(data_dir: &Path) -> PathBuf {
    data_dir.join("gateway.log")
}

fn write_private_file(path: &Path, content: &str) -> Result<(), GatewayFault> {
    if let Some(parent) = path.parent() {
        let clean = check_no_symlink_ancestors(parent, "UNSAFE_STATE_PATH")?;
        if !clean.exists() {
            fs::create_dir_all(&clean).map_err(|_| GatewayFault::new("UNSAFE_STATE_PATH", 503))?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let _ = fs::set_permissions(&clean, fs::Permissions::from_mode(0o700));
            }
        }
    }
    if let Ok(meta) = fs::symlink_metadata(path)
        && (meta.file_type().is_symlink() || !meta.is_file())
    {
        return Err(GatewayFault::new("UNSAFE_STATE_PATH", 503));
    }
    let parent = path
        .parent()
        .ok_or_else(|| GatewayFault::new("UNSAFE_STATE_PATH", 503))?;
    let name = path.file_name().and_then(|s| s.to_str()).unwrap_or("state");
    let tmp = parent.join(format!(".{name}.{}.tmp", random_hex(6)));
    let mut opts = OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let mut f = opts
        .open(&tmp)
        .map_err(|_| GatewayFault::new("INTERNAL_ERROR", 500))?;
    f.write_all(content.as_bytes())
        .and_then(|()| f.sync_all())
        .map_err(|_| {
            let _ = fs::remove_file(&tmp);
            GatewayFault::new("INTERNAL_ERROR", 500)
        })?;
    drop(f);
    fs::rename(&tmp, path).map_err(|_| {
        let _ = fs::remove_file(&tmp);
        GatewayFault::new("INTERNAL_ERROR", 500)
    })
}

pub fn write_pid_record(data_dir: &Path, rec: &DaemonPidRecord) -> Result<(), GatewayFault> {
    let payload = serde_json::to_string_pretty(rec)
        .map_err(|_| GatewayFault::new("INTERNAL_ERROR", 500))?
        + "\n";
    write_private_file(&pid_file_path(data_dir), &payload)
}

pub fn read_pid_record(data_dir: &Path) -> Result<Option<DaemonPidRecord>, GatewayFault> {
    let path = pid_file_path(data_dir);
    let clean_dir = check_no_symlink_ancestors(data_dir, "UNSAFE_STATE_PATH")?;
    let clean_path = clean_dir.join("gateway.pid");
    if !clean_path.exists() {
        return Ok(None);
    }
    if let Ok(meta) = fs::symlink_metadata(&path)
        && (meta.file_type().is_symlink() || !meta.is_file() || meta.len() > 16 * 1024)
    {
        return Err(GatewayFault::new("UNSAFE_STATE_PATH", 503));
    }
    let text =
        fs::read_to_string(&clean_path).map_err(|_| GatewayFault::new("INVALID_PID_FILE", 500))?;
    let rec: DaemonPidRecord =
        serde_json::from_str(&text).map_err(|_| GatewayFault::new("INVALID_PID_FILE", 500))?;
    Ok(Some(rec))
}

pub fn remove_pid_record(data_dir: &Path) {
    let _ = fs::remove_file(pid_file_path(data_dir));
}

/// Removes `gateway.pid` only when it still points to `expected_pid`, so a shutting-down
/// process cannot delete a newer daemon's PID record.
pub fn remove_pid_record_if_pid(data_dir: &Path, expected_pid: u32) {
    if let Ok(Some(rec)) = read_pid_record(data_dir)
        && rec.pid == expected_pid
    {
        remove_pid_record(data_dir);
    }
}

async fn probe_daemon_health(url: &str, env: &EnvSnapshot) -> bool {
    let Ok(u) = Url::parse(&format!("{}/health", url.trim_end_matches('/'))) else {
        return false;
    };
    let Ok(resp) = send_http1_request(
        &u,
        Method::GET,
        HeaderMap::new(),
        Bytes::new(),
        Duration::from_millis(400),
        16 * 1024,
        env,
    )
    .await
    else {
        return false;
    };
    resp.status.is_success()
        && serde_json::from_slice::<Value>(&resp.body).is_ok_and(|v| is_health_ok(&v))
}

/// Formats and optionally writes `0600` `<data_dir>/gateway.env` (`G-16`).
#[must_use]
pub fn format_gateway_env_shell(origin: &str, port: u16) -> String {
    let clean = origin.trim_end_matches('/');
    format!(
        "export GEMINI_GATEWAY_URL=\"{clean}\"\n\
export GEMINI_GATEWAY_PORT=\"{port}\"\n\
export OPENAI_BASE_URL=\"{clean}/v1\"\n\
export ANTHROPIC_BASE_URL=\"{clean}\"\n"
    )
}

pub fn write_gateway_env_file(
    data_dir: &Path,
    origin: &str,
    port: u16,
) -> Result<PathBuf, GatewayFault> {
    let path = env_file_path(data_dir);
    write_private_file(&path, &format_gateway_env_shell(origin, port))?;
    Ok(path)
}

pub fn run_env_cmd(
    args: &[String],
    env: &EnvSnapshot,
    data_dir: &Path,
) -> Result<CliOutcome, GatewayFault> {
    let mut mode = "shell";
    let mut write_file = false;
    for a in args {
        match a.as_str() {
            "--shell" => mode = "shell",
            "--json" => mode = "json",
            "--write" => write_file = true,
            _ => return Err(GatewayFault::bad_request("UNSUPPORTED_ARGUMENT")),
        }
    }
    let (origin, port) = if let Ok(Some(rec)) = read_pid_record(data_dir) {
        (rec.url, rec.port)
    } else {
        let port = env
            .get("PORT")
            .and_then(|s| s.trim().parse::<u16>().ok())
            .or_else(|| {
                StateStore::open(data_dir, None, OpenMode::OpenExisting)
                    .ok()
                    .map(|s| s.settings().port)
            })
            .unwrap_or(47821);
        let origin = env
            .get("GEMINI_GATEWAY_URL")
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| format!("http://127.0.0.1:{port}"));
        (origin, port)
    };
    let written = if write_file {
        Some(
            write_gateway_env_file(data_dir, &origin, port)?
                .display()
                .to_string(),
        )
    } else {
        None
    };
    if mode == "json" {
        write_cli_output(json!({
            "url": origin,
            "port": port,
            "openaiBaseUrl": format!("{}/v1", origin.trim_end_matches('/')),
            "anthropicBaseUrl": origin.trim_end_matches('/'),
            "envFile": written,
        }))?;
    } else {
        write_cli_output(format_gateway_env_shell(&origin, port).trim_end())?;
    }
    Ok(CliOutcome::ExitOk)
}

/// How `open_private` opens a `0600` file in the data directory.
#[derive(Clone, Copy)]
enum PrivateOpen {
    /// Append-only, for the daemon log.
    Append,
    /// Read and write without truncation. Windows `LockFileEx` needs generic read or write
    /// access, which an append-only handle lacks.
    Lock,
}

fn open_private(path: &Path, mode: PrivateOpen) -> Result<fs::File, GatewayFault> {
    if let Some(parent) = path.parent() {
        let clean = check_no_symlink_ancestors(parent, "UNSAFE_STATE_PATH")?;
        if !clean.exists() {
            fs::create_dir_all(&clean).map_err(|_| GatewayFault::new("UNSAFE_STATE_PATH", 503))?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let _ = fs::set_permissions(&clean, fs::Permissions::from_mode(0o700));
            }
        }
    }
    if let Ok(meta) = fs::symlink_metadata(path)
        && (meta.file_type().is_symlink() || !meta.is_file())
    {
        return Err(GatewayFault::new("UNSAFE_STATE_PATH", 503));
    }
    let mut opts = OpenOptions::new();
    opts.create(true);
    match mode {
        PrivateOpen::Append => opts.append(true),
        PrivateOpen::Lock => opts.read(true).write(true).truncate(false),
    };
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    opts.open(path)
        .map_err(|_| GatewayFault::new("INTERNAL_ERROR", 500))
}

/// The data directory's server runtime, as `start --daemon` observes it.
enum RuntimeState {
    /// No process holds the runtime lock. A stale `gateway.pid` has been removed.
    Stopped,
    /// A process holds the runtime lock but has not yet published a healthy `gateway.pid`.
    /// This state is transient while a server boots, so callers re-observe it.
    Booting,
    Healthy(DaemonPidRecord),
}

/// Classifies the runtime once. Path and PID file faults propagate unchanged.
async fn observe_runtime(data_dir: &Path, env: &EnvSnapshot) -> Result<RuntimeState, GatewayFault> {
    let Some(rec) = read_pid_record(data_dir)? else {
        return Ok(if StateStore::runtime_locked(data_dir)? {
            RuntimeState::Booting
        } else {
            RuntimeState::Stopped
        });
    };
    match StateStore::runtime_owns_pid(data_dir, rec.pid) {
        Ok(true) if probe_daemon_health(&rec.url, env).await => Ok(RuntimeState::Healthy(rec)),
        Ok(true) => Ok(RuntimeState::Booting),
        Ok(false) => {
            remove_pid_record_if_pid(data_dir, rec.pid);
            Ok(RuntimeState::Stopped)
        }
        // Another process holds the lock and has not yet replaced this stale record.
        Err(err) if err.code == "STATE_IN_USE" => Ok(RuntimeState::Booting),
        Err(err) => Err(err),
    }
}

/// Re-observes the runtime until it leaves `Booting` or `deadline` passes.
async fn settle_runtime(
    data_dir: &Path,
    env: &EnvSnapshot,
    deadline: tokio::time::Instant,
) -> Result<RuntimeState, GatewayFault> {
    loop {
        let state = observe_runtime(data_dir, env).await?;
        if !matches!(state, RuntimeState::Booting) || tokio::time::Instant::now() >= deadline {
            return Ok(state);
        }
        tokio::time::sleep(DAEMON_POLL_INTERVAL).await;
    }
}

fn report_daemon(rec: &DaemonPidRecord, started: bool) -> Result<CliOutcome, GatewayFault> {
    write_cli_output(json!({
        "started": started,
        "alreadyRunning": !started,
        "pid": rec.pid,
        "url": rec.url,
        "port": rec.port,
        "logFile": rec.log_file,
    }))?;
    Ok(CliOutcome::ExitOk)
}

/// Serializes `start --daemon` launchers on one data directory, so a launcher never spawns a
/// child that must lose the runtime lock and never probes that lock while another child boots.
/// The lock is released when the returned file is dropped; spawned children do not inherit it.
async fn acquire_launcher_lock(
    data_dir: &Path,
    deadline: tokio::time::Instant,
) -> Result<fs::File, GatewayFault> {
    use std::fs::TryLockError;

    let file = open_private(&data_dir.join("daemon-start.lock"), PrivateOpen::Lock)?;
    loop {
        match file.try_lock() {
            Ok(()) => return Ok(file),
            Err(TryLockError::WouldBlock) if tokio::time::Instant::now() < deadline => {
                tokio::time::sleep(DAEMON_POLL_INTERVAL).await;
            }
            Err(TryLockError::WouldBlock) => {
                return Err(GatewayFault::new("DAEMON_START_IN_PROGRESS", 409));
            }
            Err(TryLockError::Error(_)) => {
                return Err(GatewayFault::new("STATE_LOCK_UNAVAILABLE", 503));
            }
        }
    }
}

pub async fn run_daemon_start(
    opts: &StartOptions,
    env: &EnvSnapshot,
    data_dir: &Path,
) -> Result<CliOutcome, GatewayFault> {
    let _launcher =
        acquire_launcher_lock(data_dir, tokio::time::Instant::now() + DAEMON_LAUNCHER_WAIT).await?;
    // A server that is still booting gets the full budget to become healthy; spawning beside
    // it would only start a duplicate that must lose the runtime lock.
    let deadline = tokio::time::Instant::now() + DAEMON_START_BUDGET;
    match settle_runtime(data_dir, env, deadline).await? {
        RuntimeState::Healthy(rec) => return report_daemon(&rec, false),
        RuntimeState::Booting => return Err(GatewayFault::new("DAEMON_ALREADY_RUNNING", 409)),
        RuntimeState::Stopped => {}
    }

    let exe = std::env::current_exe().map_err(|_| GatewayFault::new("INTERNAL_ERROR", 500))?;
    let log_path = log_file_path(data_dir);
    let log_out = open_private(&log_path, PrivateOpen::Append)?;
    let log_err = log_out
        .try_clone()
        .map_err(|_| GatewayFault::new("INTERNAL_ERROR", 500))?;

    let mut cmd = Command::new(exe);
    cmd.arg("start");
    if opts.auto_port {
        cmd.arg("--auto-port");
    }
    if let Some(secs) = opts.idle_timeout_secs {
        cmd.arg("--idle-timeout").arg(secs.to_string());
    }
    cmd.env("GATEWAY_DATA_DIR", data_dir);
    cmd.stdin(Stdio::null())
        .stdout(Stdio::from(log_out))
        .stderr(Stdio::from(log_err));
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        // Keep launcher process-group hangups out of the daemon's shutdown handler.
        cmd.process_group(0);
    }
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        const DETACHED_PROCESS: u32 = 0x0000_0008;
        const CREATE_NEW_PROCESS_GROUP: u32 = 0x0000_0200;
        cmd.creation_flags(DETACHED_PROCESS | CREATE_NEW_PROCESS_GROUP);
    }

    let mut child = cmd
        .spawn()
        .map_err(|_| GatewayFault::new("DAEMON_SPAWN_FAILED", 500))?;
    let pid = child.id();

    // Wait for the child to write gateway.pid and answer /health. This loop does not probe the
    // runtime lock, so it cannot make the child's own lock attempt fail. A child that exits
    // early fails fast when no process holds the lock; if another process does (a server
    // started outside this launcher), report that server once it is healthy.
    let deadline = tokio::time::Instant::now() + DAEMON_START_BUDGET;
    loop {
        if child.try_wait().ok().flatten().is_some() {
            return match settle_runtime(data_dir, env, deadline).await? {
                RuntimeState::Healthy(rec) => report_daemon(&rec, false),
                RuntimeState::Stopped => Err(GatewayFault::new("DAEMON_START_FAILED", 500)),
                RuntimeState::Booting => Err(GatewayFault::new("DAEMON_START_TIMEOUT", 504)),
            };
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(GatewayFault::new("DAEMON_START_TIMEOUT", 504));
        }
        tokio::time::sleep(DAEMON_POLL_INTERVAL).await;
        if let Ok(Some(rec)) = read_pid_record(data_dir)
            && rec.pid == pid
            && probe_daemon_health(&rec.url, env).await
        {
            return report_daemon(&rec, true);
        }
    }
}

pub async fn run_daemon_stop(data_dir: &Path) -> Result<CliOutcome, GatewayFault> {
    let Some(rec) = read_pid_record(data_dir)? else {
        write_cli_output(json!({ "stopped": false, "reason": "NOT_RUNNING" }))?;
        return Ok(CliOutcome::ExitOk);
    };
    if rec.pid <= 1 {
        remove_pid_record(data_dir);
        return Err(GatewayFault::bad_request("INVALID_PID_FILE"));
    }
    if !StateStore::runtime_owns_pid(data_dir, rec.pid)? {
        remove_pid_record_if_pid(data_dir, rec.pid);
        write_cli_output(json!({
            "stopped": false,
            "reason": "STALE_PID_REMOVED",
            "pid": rec.pid,
        }))?;
        return Ok(CliOutcome::ExitOk);
    }
    let pid_str = rec.pid.to_string();
    #[cfg(unix)]
    let termination = ("kill", &["-TERM", pid_str.as_str()][..]);
    #[cfg(windows)]
    let termination = ("taskkill", &["/PID", pid_str.as_str(), "/T", "/F"][..]);
    #[cfg(any(unix, windows))]
    let _ = Command::new(termination.0)
        .args(termination.1)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while StateStore::runtime_locked(data_dir)? {
        if tokio::time::Instant::now() >= deadline {
            return Err(GatewayFault::new("DAEMON_STOP_TIMEOUT", 504));
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    remove_pid_record_if_pid(data_dir, rec.pid);
    write_cli_output(json!({
        "stopped": true,
        "pid": rec.pid,
        "url": rec.url,
    }))?;
    Ok(CliOutcome::ExitOk)
}

/// Validates a parsed JSON response from `/health` for daemon status checks.
#[must_use]
pub fn is_health_ok(val: &Value) -> bool {
    val.get("status").and_then(Value::as_str) == Some("ok")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(args: &[&str]) -> Result<StartOptions, GatewayFault> {
        let args: Vec<String> = args.iter().map(ToString::to_string).collect();
        parse_start_options(&args)
    }

    #[test]
    fn start_options_parse_flags_and_reject_missing_or_bad_values() {
        let opts = parse(&["-d", "--auto-port", "--idle-timeout", " 600 "]).unwrap();
        assert!(opts.daemon && opts.auto_port);
        assert_eq!(opts.idle_timeout_secs, Some(600));
        assert_eq!(parse(&[]).unwrap().idle_timeout_secs, None);

        for (args, code) in [
            (&["--idle-timeout"][..], "UNSUPPORTED_ARGUMENT"),
            (&["--daemon", "--idle-timeout"], "UNSUPPORTED_ARGUMENT"),
            (&["--bogus"], "UNSUPPORTED_ARGUMENT"),
            (&["--idle-timeout", "0"], "INVALID_IDLE_TIMEOUT"),
            (&["--idle-timeout", "86401"], "INVALID_IDLE_TIMEOUT"),
            (&["--idle-timeout", "soon"], "INVALID_IDLE_TIMEOUT"),
        ] {
            assert_eq!(parse(args).unwrap_err().code, code, "{args:?}");
        }
    }
}

#![cfg(test)]
//! `start --daemon` / `stop` lifecycle (`G-16`): idempotent starts, append-only logs, stale PID
//! records, racing launchers and servers that are still booting.

use std::fs;
#[cfg(unix)]
use std::io::Write;
#[cfg(unix)]
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitStatus, Stdio};
#[cfg(unix)]
use std::sync::Arc;
#[cfg(unix)]
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use gemini_gateway::cli_daemon::{DaemonPidRecord, read_pid_record, write_pid_record};
use gemini_gateway::gateway::state::{OpenMode, StateStore, random_hex};
use serde_json::{Value, json};

struct TempDir(PathBuf);

impl TempDir {
    fn new(prefix: &str) -> Self {
        let base = std::env::temp_dir()
            .canonicalize()
            .unwrap_or_else(|_| std::env::temp_dir());
        Self(base.join(format!("gemini-daemon-{prefix}-{}", random_hex(8))))
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

const BIN: &str = env!("CARGO_BIN_EXE_gemini-gateway");

// Capture CLI stdout/stderr to files rather than anonymous pipes because Rust's
// `Command::spawn` on Windows passes `bInheritHandles = TRUE`, so a detached
// grandchild daemon inherits pipe write ends and would block `Command::output()`.
fn run_cli_capture(cmd: &mut Command, dir: &Path, tag: &str) -> (ExitStatus, Vec<u8>, Vec<u8>) {
    let out_path = dir.join(format!("{tag}.stdout"));
    let err_path = dir.join(format!("{tag}.stderr"));
    let out_file = fs::File::create(&out_path).unwrap();
    let err_file = fs::File::create(&err_path).unwrap();
    let status = cmd
        .stdin(Stdio::null())
        .stdout(Stdio::from(out_file))
        .stderr(Stdio::from(err_file))
        .status()
        .unwrap();
    let stdout = fs::read(&out_path).unwrap_or_default();
    let stderr = fs::read(&err_path).unwrap_or_default();
    (status, stdout, stderr)
}

fn init_data_dir(tmp: &TempDir) -> PathBuf {
    let data_dir = tmp.path().join("data");
    fs::create_dir_all(tmp.path()).unwrap();
    let (status, _out, err) = run_cli_capture(
        Command::new(BIN)
            .arg("init")
            .env("GATEWAY_DATA_DIR", &data_dir),
        tmp.path(),
        "init",
    );
    assert!(
        status.success(),
        "init failed: {}",
        String::from_utf8_lossy(&err)
    );
    data_dir
}

struct StopGuard(PathBuf);

impl Drop for StopGuard {
    fn drop(&mut self) {
        let _ = Command::new(BIN)
            .arg("stop")
            .env("GATEWAY_DATA_DIR", &self.0)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    }
}

#[tokio::test]
async fn daemon_start_is_idempotent_preserves_log_and_fails_fast_on_early_exit() {
    let tmp = TempDir::new("idempotent");
    let data_dir = init_data_dir(&tmp);
    let _guard = StopGuard(data_dir.clone());

    // 1. First `start --daemon --auto-port` starts cleanly.
    let (first_status, first_out, first_err) = run_cli_capture(
        Command::new(BIN)
            .args(["start", "--daemon", "--auto-port"])
            .env("GATEWAY_DATA_DIR", &data_dir),
        tmp.path(),
        "first",
    );
    assert!(
        first_status.success(),
        "first start failed: stdout={} stderr={}",
        String::from_utf8_lossy(&first_out),
        String::from_utf8_lossy(&first_err)
    );
    let first_json: Value = serde_json::from_slice(&first_out).unwrap();
    assert_eq!(first_json["started"], json!(true));
    assert_eq!(first_json["alreadyRunning"], json!(false));
    let first_pid = first_json["pid"].as_u64().unwrap();
    // A different state directory can retain both PID files across a VM restart.
    let stale = tmp.path().join("stale");
    let record = read_pid_record(&data_dir).unwrap().unwrap();
    write_pid_record(&stale, &record).unwrap();
    fs::copy(data_dir.join("runtime.lock"), stale.join("runtime.lock")).unwrap();
    let stale_stop = Command::new(BIN)
        .arg("stop")
        .env("GATEWAY_DATA_DIR", &stale)
        .output()
        .unwrap();
    let stopped: Value = serde_json::from_slice(&stale_stop.stdout).unwrap();
    assert_eq!(stopped["reason"], "STALE_PID_REMOVED");
    assert!(read_pid_record(&stale).unwrap().is_none());

    #[cfg(unix)]
    {
        let group = Command::new("ps")
            .args(["-o", "pgid=", "-p", &first_pid.to_string()])
            .output()
            .unwrap();
        assert!(group.status.success());
        assert_eq!(
            String::from_utf8(group.stdout).unwrap().trim(),
            first_pid.to_string(),
            "a launcher process-group hangup must not reach the daemon"
        );
    }
    let first_url = first_json["url"].as_str().unwrap().to_string();
    let log_path = data_dir.join("gateway.log");
    let log_before = fs::read_to_string(&log_path).unwrap();
    assert!(
        log_before.contains("gateway.started"),
        "expected startup log entry before second start: {log_before}"
    );

    // 2. Second `start --daemon` detects the already-running daemon quickly without truncating gateway.log.
    let started_second = Instant::now();
    let (second_status, second_out, second_err) = run_cli_capture(
        Command::new(BIN)
            .args(["start", "--daemon", "--auto-port"])
            .env("GATEWAY_DATA_DIR", &data_dir),
        tmp.path(),
        "second",
    );
    assert!(
        second_status.success(),
        "second start failed: stdout={} stderr={}",
        String::from_utf8_lossy(&second_out),
        String::from_utf8_lossy(&second_err)
    );
    assert!(
        started_second.elapsed() < Duration::from_secs(2),
        "idempotent second start must not wait out the start budget"
    );
    let second_json: Value = serde_json::from_slice(&second_out).unwrap();
    assert_eq!(second_json["started"], json!(false));
    assert_eq!(second_json["alreadyRunning"], json!(true));
    assert_eq!(second_json["pid"], json!(first_pid));
    assert_eq!(second_json["url"], json!(first_url));
    let log_after = fs::read_to_string(&log_path).unwrap();
    assert!(
        log_after.contains("gateway.started"),
        "second start must not truncate the running daemon's gateway.log"
    );

    // 3. Stop cleans up cleanly.
    let (stop_status, stop_out, stop_err) = run_cli_capture(
        Command::new(BIN)
            .arg("stop")
            .env("GATEWAY_DATA_DIR", &data_dir),
        tmp.path(),
        "stop",
    );
    assert!(
        stop_status.success(),
        "stop failed: {}",
        String::from_utf8_lossy(&stop_err)
    );
    let stop_json: Value = serde_json::from_slice(&stop_out).unwrap();
    assert_eq!(stop_json["stopped"], json!(true));

    // 4. Early child exit (occupied port without --auto-port) fails fast with non-zero exit code.
    let blocker = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let blocked_port = blocker.local_addr().unwrap().port();
    let started_fail = Instant::now();
    let (fail_status, fail_out, fail_err) = run_cli_capture(
        Command::new(BIN)
            .args(["start", "--daemon"])
            .env("GATEWAY_DATA_DIR", &data_dir)
            .env("PORT", blocked_port.to_string()),
        tmp.path(),
        "fail",
    );
    drop(blocker);
    assert!(
        !fail_status.success(),
        "occupied-port daemon start must exit non-zero, got stdout={}",
        String::from_utf8_lossy(&fail_out)
    );
    assert!(
        started_fail.elapsed() < Duration::from_secs(2),
        "early child exit must fail fast instead of waiting out the start budget"
    );
    let err_json: Value = serde_json::from_slice(&fail_err).unwrap();
    assert_eq!(err_json["error"]["code"], json!("DAEMON_START_FAILED"));
}

#[test]
fn stale_daemon_pid_reused_by_another_process_does_not_block_start() {
    let tmp = TempDir::new("stale");
    let data_dir = tmp.path().join("data");
    let blocker = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = blocker.local_addr().unwrap().port();
    let stale = DaemonPidRecord {
        pid: std::process::id(),
        host: "127.0.0.1".into(),
        port,
        url: format!("http://127.0.0.1:{port}"),
        log_file: data_dir.join("gateway.log").display().to_string(),
    };
    write_pid_record(&data_dir, &stale).unwrap();
    let result = Command::new(BIN)
        .args(["start", "--daemon"])
        .env("GEMINI_GATEWAY_API_KEY", "test-only-loopback")
        .env("GATEWAY_DATA_DIR", &data_dir)
        .env("PORT", port.to_string())
        .output()
        .unwrap();
    assert!(!result.status.success());
    let error: Value = serde_json::from_slice(&result.stderr).unwrap();
    assert_eq!(error["error"]["code"], "DAEMON_START_FAILED");
    assert!(read_pid_record(&data_dir).unwrap().is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn racing_daemon_starts_agree_on_one_daemon_and_preserve_log() {
    const LAUNCHERS: usize = 3;
    let tmp = TempDir::new("race");
    let data_dir = init_data_dir(&tmp);
    let _guard = StopGuard(data_dir.clone());
    let log_path = data_dir.join("gateway.log");
    fs::write(&log_path, "{\"event\":\"prior.entry\"}\n").unwrap();

    let launchers: Vec<_> = (0..LAUNCHERS)
        .map(|i| {
            let dir = data_dir.clone();
            let cwd = tmp.path().to_path_buf();
            tokio::task::spawn_blocking(move || {
                run_cli_capture(
                    Command::new(BIN)
                        .args(["start", "--daemon", "--auto-port"])
                        .env("GATEWAY_DATA_DIR", &dir),
                    &cwd,
                    &format!("race{i}"),
                )
            })
        })
        .collect();
    let mut reports = Vec::new();
    for (i, launcher) in launchers.into_iter().enumerate() {
        let (status, out, err) = launcher.await.unwrap();
        assert!(
            status.success(),
            "race{i} failed: stdout={} stderr={}",
            String::from_utf8_lossy(&out),
            String::from_utf8_lossy(&err)
        );
        reports.push(serde_json::from_slice::<Value>(&out).unwrap());
    }
    assert!(
        reports.iter().all(|r| r["pid"] == reports[0]["pid"]),
        "racing starts must agree on the single winning daemon pid: {reports:?}"
    );
    let started = reports
        .iter()
        .filter(|r| r["started"] == json!(true))
        .count();
    let already = reports
        .iter()
        .filter(|r| r["alreadyRunning"] == json!(true))
        .count();
    assert_eq!((started, already), (1, LAUNCHERS - 1), "{reports:?}");

    let log_text = fs::read_to_string(&log_path).unwrap();
    assert!(
        log_text.contains("prior.entry"),
        "append-only daemon log must never be truncated on startup"
    );
    assert!(
        !log_text.contains("STATE_IN_USE"),
        "serialized launchers must not spawn a duplicate that loses the runtime lock: {log_text}"
    );
}

/// This test process plays a server that holds the runtime lock and serves `/health`, but
/// publishes its own `gateway.pid` only after `publish_after`.
async fn assert_start_reports_booting_server(prefix: &str, stale_record: bool) {
    let tmp = TempDir::new(prefix);
    let data_dir = init_data_dir(&tmp);
    let mut server = StateStore::open(&data_dir, None, OpenMode::OpenExisting).unwrap();
    server.lock().unwrap();
    let health = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = health.local_addr().unwrap().port();
    let app = axum::Router::new().route(
        "/health",
        axum::routing::get(|| async { axum::Json(json!({ "status": "ok" })) }),
    );
    tokio::spawn(async move { axum::serve(health, app).await });
    let record = |pid: u32| DaemonPidRecord {
        pid,
        host: "127.0.0.1".into(),
        port,
        url: format!("http://127.0.0.1:{port}"),
        log_file: data_dir.join("gateway.log").display().to_string(),
    };
    if stale_record {
        // A record left by an earlier server, which the booting server has not yet replaced.
        write_pid_record(&data_dir, &record(u32::MAX)).unwrap();
    }

    let launcher_dir = data_dir.clone();
    let cwd = tmp.path().to_path_buf();
    let launcher = tokio::task::spawn_blocking(move || {
        run_cli_capture(
            Command::new(BIN)
                .args(["start", "--daemon", "--auto-port"])
                .env("GATEWAY_DATA_DIR", &launcher_dir),
            &cwd,
            "launcher",
        )
    });
    // Model a server that boots slower than the old 2s pre-spawn wait.
    let publish_after = Duration::from_millis(2_500);
    tokio::time::sleep(publish_after).await;
    write_pid_record(&data_dir, &record(std::process::id())).unwrap();

    let (status, out, err) = launcher.await.unwrap();
    assert!(
        status.success(),
        "start must report the booting server: stdout={} stderr={}",
        String::from_utf8_lossy(&out),
        String::from_utf8_lossy(&err)
    );
    let report: Value = serde_json::from_slice(&out).unwrap();
    assert_eq!(report["alreadyRunning"], json!(true));
    assert_eq!(report["pid"], json!(std::process::id()));
    let log = fs::read_to_string(data_dir.join("gateway.log")).unwrap_or_default();
    assert!(
        !log.contains("STATE_IN_USE"),
        "start must not spawn a duplicate beside a booting server: {log}"
    );
    server.unlock();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn start_waits_for_a_booting_server_instead_of_spawning_a_duplicate() {
    assert_start_reports_booting_server("booting", false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn start_waits_for_a_booting_server_behind_a_stale_pid_record() {
    assert_start_reports_booting_server("booting-stale", true).await;
}

/// Unix signal shutdown drains the active turn and logs `SHUTDOWN_TIMEOUT`; Windows stop uses `taskkill /F`.
#[cfg(unix)]
#[test]
fn daemon_shutdown_timeout_reports_active_turn_and_cleans_pid() {
    let tmp = TempDir::new("shutdown-active");
    let data_dir = init_data_dir(&tmp);
    let _guard = StopGuard(data_dir.clone());
    let mut store = StateStore::open(&data_dir, None, OpenMode::OpenExisting).unwrap();
    let api_key = store.create_key("shutdown-test").unwrap()["key"]
        .as_str()
        .unwrap()
        .to_string();
    store.data.settings["timeoutMs"] = json!(30_000);
    store.data.accounts = vec![json!({
        "id": "acct_slow",
        "enabled": true,
        "priority": 1,
        "refreshToken": "rt_slow",
        "accessToken": "tok_slow"
    })];
    store.save().unwrap();
    drop(store);

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let proxy_addr = listener.local_addr().unwrap();
    let stop_proxy = Arc::new(AtomicBool::new(false));
    let stop_proxy_bg = Arc::clone(&stop_proxy);
    let (tx, rx) = std::sync::mpsc::channel::<()>();
    let proxy_thread = std::thread::spawn(move || {
        let mut held = Vec::new();
        while !stop_proxy_bg.load(Ordering::Acquire) {
            match listener.accept() {
                Ok((stream, _)) => {
                    held.push(stream);
                    let _ = tx.send(());
                }
                Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                    std::thread::sleep(Duration::from_millis(10));
                }
                Err(_) => break,
            }
        }
        drop(held);
    });

    let proxy_url = format!("http://{proxy_addr}");
    let (start_status, start_out, start_err) = run_cli_capture(
        Command::new(BIN)
            .args(["start", "--daemon", "--auto-port"])
            .env("GATEWAY_DATA_DIR", &data_dir)
            .env("GATEWAY_SHUTDOWN_GRACE_SECS", "1")
            .env("HTTPS_PROXY", &proxy_url)
            .env("https_proxy", &proxy_url)
            .env("NO_PROXY", "")
            .env("no_proxy", "")
            .env(
                "GATEWAY_OAUTH_CLIENT_ID",
                "123456-mockclient.apps.googleusercontent.com",
            )
            .env("GATEWAY_OAUTH_CLIENT_SECRET", "mock-client-secret"),
        tmp.path(),
        "start",
    );
    assert!(
        start_status.success(),
        "start failed: stdout={} stderr={}",
        String::from_utf8_lossy(&start_out),
        String::from_utf8_lossy(&start_err)
    );
    let start_json: Value = serde_json::from_slice(&start_out).unwrap();
    let port = start_json["port"].as_u64().unwrap();
    let url_host = "127.0.0.1";

    // Background metadata refresh opens the first outbound connection to the proxy.
    rx.recv_timeout(Duration::from_secs(3))
        .expect("background metadata refresh did not reach loopback proxy");
    while rx.try_recv().is_ok() {}

    let mut client =
        std::net::TcpStream::connect((url_host, u16::try_from(port).unwrap())).unwrap();
    let body = json!({
        "model": "gemini-neon",
        "messages": [{ "role": "user", "content": "hold during shutdown" }]
    })
    .to_string();
    let req = format!(
        "POST /v1/chat/completions HTTP/1.1\r\nHost: {url_host}:{port}\r\nAuthorization: Bearer {api_key}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    client.write_all(req.as_bytes()).unwrap();
    client.flush().unwrap();

    // The active turn reaches the hanging proxy and stays in flight.
    rx.recv_timeout(Duration::from_secs(3))
        .expect("active turn did not reach loopback proxy");

    let stop_started = Instant::now();
    let (stop_status, stop_out, stop_err) = run_cli_capture(
        Command::new(BIN)
            .arg("stop")
            .env("GATEWAY_DATA_DIR", &data_dir),
        tmp.path(),
        "stop",
    );
    assert!(
        stop_status.success(),
        "stop failed: stdout={} stderr={}",
        String::from_utf8_lossy(&stop_out),
        String::from_utf8_lossy(&stop_err)
    );
    assert!(
        stop_started.elapsed() < Duration::from_secs(5),
        "shutdown took {:?}",
        stop_started.elapsed()
    );
    let stop_json: Value = serde_json::from_slice(&stop_out).unwrap();
    assert_eq!(stop_json["stopped"], json!(true));
    assert!(read_pid_record(&data_dir).unwrap().is_none());

    let deadline = Instant::now() + Duration::from_secs(5);
    let timeout_event = loop {
        let log = fs::read_to_string(data_dir.join("gateway.log")).unwrap_or_default();
        if let Some(ev) = log
            .lines()
            .filter_map(|line| serde_json::from_str::<Value>(line).ok())
            .find(|v| {
                v["event"] == json!("gateway.shutdown_failed")
                    && v["code"] == json!("SHUTDOWN_TIMEOUT")
            })
        {
            break ev;
        }
        assert!(
            Instant::now() < deadline,
            "missing SHUTDOWN_TIMEOUT event in log: {log}"
        );
        std::thread::sleep(Duration::from_millis(25));
    };
    assert!(
        timeout_event["active"].as_u64().unwrap_or(0) > 0,
        "expected active > 0: {timeout_event}"
    );

    stop_proxy.store(true, Ordering::Release);
    drop(client);
    let _ = proxy_thread.join();
}

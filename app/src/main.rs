//! `gemini-gateway` binary: runs a CLI subcommand, or serves the HTTP gateway until a shutdown signal.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use axum::serve::ListenerExt;
use gemini_gateway::{cli, cli_daemon, gateway};
use tokio::sync::oneshot;

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let start_opts = if args.is_empty() {
        cli_daemon::StartOptions::default()
    } else {
        let parsed_start = match args.split_first() {
            Some((cmd, rest)) if cmd == "start" => {
                cli_daemon::parse_start_options(rest).unwrap_or_default()
            }
            _ => cli_daemon::StartOptions::default(),
        };
        match cli::run_cli(&args).await {
            Ok(cli::CliOutcome::StartServer) => parsed_start,
            Ok(cli::CliOutcome::ExitOk) => return,
            Ok(cli::CliOutcome::ExitFailed) => std::process::exit(1),
            Err(err) => {
                let mut inner = serde_json::Map::new();
                inner.insert("code".into(), serde_json::Value::String(err.code.clone()));
                inner.insert(
                    "message".into(),
                    serde_json::Value::String(err.public_message_text()),
                );
                if let Some(param) = err.extra.as_deref().and_then(|e| e.param.as_deref()) {
                    inner.insert("param".into(), serde_json::Value::String(param.to_string()));
                }
                eprintln!("{}", serde_json::json!({ "error": inner }));
                std::process::exit(1);
            }
        }
    };

    let mut os_signals = match OsSignals::register() {
        Ok(sig) => sig,
        Err(error) => {
            eprintln!(
                "{}",
                serde_json::json!({
                    "event": "gateway.start_failed",
                    "code": "SIGNAL_REGISTRATION_FAILED",
                    "kind": format!("{:?}", error.kind())
                })
            );
            std::process::exit(1);
        }
    };

    let mut runtime = match gateway::http::GatewayApp::from_env() {
        Ok(app) => app,
        Err(err) => {
            eprintln!(
                "{}",
                serde_json::json!({ "event": "gateway.start_failed", "code": err.code })
            );
            std::process::exit(1);
        }
    };
    let bind_addr = runtime.bind_addr();
    let listener = match tokio::net::TcpListener::bind(bind_addr).await {
        Ok(l) => l,
        Err(_) if start_opts.auto_port => {
            let fallback_addr = SocketAddr::new(bind_addr.ip(), 0);
            match tokio::net::TcpListener::bind(fallback_addr).await {
                Ok(l) => {
                    if let Ok(local) = l.local_addr() {
                        runtime.set_listen_port(local.port());
                    }
                    l
                }
                Err(bind_err) => {
                    runtime.shutdown();
                    log_bind_failure(&bind_err, fallback_addr);
                    std::process::exit(1);
                }
            }
        }
        Err(bind_err) => {
            runtime.shutdown();
            log_bind_failure(&bind_err, bind_addr);
            std::process::exit(1);
        }
    };
    let actual_port = listener
        .local_addr()
        .map_or(runtime.listen_port(), |a| a.port());
    let header_timeout = gateway::http::resolve_header_read_timeout(&runtime.env);
    let listener = gateway::http::LimitedListener::with_timeouts(
        listener,
        128,
        header_timeout,
        gateway::http::DEFAULT_KEEPALIVE_IDLE_TIMEOUT,
    )
    .tap_io(|io| {
        let _ = io.set_nodelay(true);
    });
    runtime.set_listen_port(actual_port);

    let data_dir = runtime.data_dir();
    let bind_host = runtime.bind_host().to_string();
    let url_host = if bind_host == "::1" {
        "[::1]"
    } else if bind_host == "0.0.0.0" {
        "127.0.0.1"
    } else {
        bind_host.as_str()
    };
    let origin = format!("http://{url_host}:{actual_port}");
    let _ = cli_daemon::write_pid_record(
        &data_dir,
        &cli_daemon::DaemonPidRecord {
            pid: std::process::id(),
            host: bind_host,
            port: actual_port,
            url: origin.clone(),
            log_file: cli_daemon::log_file_path(&data_dir).display().to_string(),
        },
    );
    let _ = cli_daemon::write_gateway_env_file(&data_dir, &origin, actual_port);

    let idle_timeout_secs = start_opts.idle_timeout_secs.or_else(|| {
        runtime
            .env
            .get("GATEWAY_IDLE_TIMEOUT_SECS")
            .and_then(|s| s.trim().parse::<u64>().ok())
            .filter(|&v| v > 0)
    });

    let runtime = Arc::new(runtime);
    runtime.spawn_initial_metadata_refresh();
    runtime.spawn_key_usage_flusher();

    // Signal handlers are already registered above so immediate post-start signals never leak
    // `runtime.lock` or `gateway.pid`.
    println!(
        "{}",
        serde_json::json!({
            "event": "gateway.started",
            "url": origin,
            "port": actual_port,
            "pid": std::process::id(),
        })
    );

    let app = gateway::http::router(Arc::clone(&runtime));
    let service = app.into_make_service_with_connect_info::<SocketAddr>();

    // A one-shot signal stays pending until the server starts draining (A-037).
    let (shutdown_tx, shutdown_rx) = oneshot::channel();
    let serving = axum::serve(listener, service).with_graceful_shutdown(async move {
        let _ = shutdown_rx.await;
    });
    let serving = std::future::IntoFuture::into_future(serving);
    tokio::pin!(serving);

    let idle_runtime = Arc::clone(&runtime);
    let wait_idle = async move {
        let Some(secs) = idle_timeout_secs else {
            std::future::pending::<()>().await;
            return;
        };
        let dur = Duration::from_secs(secs);
        let mut tick = tokio::time::interval(Duration::from_secs(1));
        loop {
            tick.tick().await;
            if idle_runtime.is_idle_for(dur) {
                return;
            }
        }
    };

    let grace_secs = runtime
        .env
        .get("GATEWAY_SHUTDOWN_GRACE_SECS")
        .and_then(|s| s.trim().parse::<u64>().ok())
        .map_or(15, |v| v.clamp(1, 300));
    let grace = Duration::from_secs(grace_secs);
    tokio::pin!(wait_idle);

    let result = loop {
        tokio::select! {
            served = &mut serving => break served.map_err(|e| ("gateway.server_failed", format!("{:?}", e.kind()), None)),
            sig = os_signals.wait_event() => {
                match sig {
                    SignalEvent::Reload => {
                        match runtime.reload_env().await {
                            Ok(report) => eprintln!("{}", serde_json::json!({ "event": "gateway.reloaded", "report": report })),
                            Err(err) => eprintln!("{}", serde_json::json!({ "event": "gateway.reload_failed", "code": err.code })),
                        }
                    }
                    SignalEvent::Shutdown(signal) => {
                        let drain_start = tokio::time::Instant::now();
                        runtime.begin_shutdown();
                        let _ = shutdown_tx.send(());
                        let r = match (signal, tokio::time::timeout(grace, serving).await) {
                            (Ok(()), Ok(Ok(()))) => Ok(()),
                            (Err(e), _) | (Ok(()), Ok(Err(e))) => Err(("gateway.shutdown_failed", format!("{:?}", e.kind()), None)),
                            (Ok(()), Err(_)) => Err(("gateway.shutdown_failed", "SHUTDOWN_TIMEOUT".to_string(), Some(runtime.active_requests()))),
                        };
                        let rem = grace.saturating_sub(drain_start.elapsed());
                        if !rem.is_zero() {
                            let _ = tokio::time::timeout(rem, runtime.wait_idle()).await;
                        }
                        break r;
                    }
                }
            }
            () = &mut wait_idle => {
                let drain_start = tokio::time::Instant::now();
                runtime.begin_shutdown();
                let _ = shutdown_tx.send(());
                let r = match tokio::time::timeout(grace, serving).await {
                    Ok(Ok(())) => Ok(()),
                    Ok(Err(e)) => Err(("gateway.shutdown_failed", format!("{:?}", e.kind()), None)),
                    Err(_) => Err(("gateway.shutdown_failed", "SHUTDOWN_TIMEOUT".to_string(), Some(runtime.active_requests()))),
                };
                let rem = grace.saturating_sub(drain_start.elapsed());
                if !rem.is_zero() {
                    let _ = tokio::time::timeout(rem, runtime.wait_idle()).await;
                }
                break r;
            }
        }
    };

    cli_daemon::remove_pid_record_if_pid(&data_dir, std::process::id());
    runtime.shutdown();
    if let Err((event, code, active)) = result {
        eprintln!("{}", shutdown_failed_payload(event, &code, active));
        std::process::exit(1);
    }
    std::process::exit(0);
}

fn shutdown_failed_payload(event: &str, code: &str, active: Option<u64>) -> serde_json::Value {
    let mut payload = serde_json::Map::new();
    payload.insert("event".into(), serde_json::Value::from(event));
    payload.insert("code".into(), serde_json::Value::from(code));
    if let Some(active) = active {
        payload.insert("active".into(), serde_json::Value::from(active));
    }
    serde_json::Value::Object(payload)
}

struct OsSignals {
    #[cfg(unix)]
    int: tokio::signal::unix::Signal,
    #[cfg(unix)]
    term: tokio::signal::unix::Signal,
    #[cfg(unix)]
    hup: tokio::signal::unix::Signal,
    #[cfg(windows)]
    ctrl_c: tokio::signal::windows::CtrlC,
    #[cfg(windows)]
    ctrl_break: tokio::signal::windows::CtrlBreak,
}

impl OsSignals {
    fn register() -> std::io::Result<Self> {
        #[cfg(unix)]
        {
            use tokio::signal::unix::{SignalKind, signal};
            let int = signal(SignalKind::interrupt())?;
            let term = signal(SignalKind::terminate())?;
            let hup = signal(SignalKind::hangup())?;
            Ok(Self { int, term, hup })
        }
        #[cfg(windows)]
        {
            let ctrl_c = tokio::signal::windows::ctrl_c()?;
            let ctrl_break = tokio::signal::windows::ctrl_break()?;
            Ok(Self { ctrl_c, ctrl_break })
        }
        #[cfg(not(any(unix, windows)))]
        {
            Ok(Self {})
        }
    }

    async fn wait_event(&mut self) -> SignalEvent {
        #[cfg(unix)]
        {
            tokio::select! {
                event = self.int.recv() => SignalEvent::Shutdown(event.ok_or_else(|| std::io::Error::other("SIGINT stream closed"))),
                event = self.term.recv() => SignalEvent::Shutdown(event.ok_or_else(|| std::io::Error::other("SIGTERM stream closed"))),
                event = self.hup.recv() => match event {
                    Some(()) => SignalEvent::Reload,
                    None => SignalEvent::Shutdown(Err(std::io::Error::other("SIGHUP stream closed"))),
                },
            }
        }
        #[cfg(windows)]
        {
            tokio::select! {
                event = self.ctrl_c.recv() => SignalEvent::Shutdown(event.ok_or_else(|| std::io::Error::other("CTRL_C stream closed"))),
                event = self.ctrl_break.recv() => SignalEvent::Shutdown(event.ok_or_else(|| std::io::Error::other("CTRL_BREAK stream closed"))),
            }
        }
        #[cfg(not(any(unix, windows)))]
        {
            SignalEvent::Shutdown(tokio::signal::ctrl_c().await)
        }
    }
}

enum SignalEvent {
    #[cfg_attr(not(unix), expect(dead_code, reason = "SIGHUP reload is Unix-only"))]
    Reload,
    Shutdown(std::io::Result<()>),
}

fn log_bind_failure(err: &std::io::Error, addr: SocketAddr) {
    let hint = match err.kind() {
        std::io::ErrorKind::AddrInUse => {
            "Port is already in use; stop the existing process or pass --auto-port / PORT=<free>."
        }
        std::io::ErrorKind::PermissionDenied => {
            "Permission denied binding port; use a port >= 1024 or grant bind privileges."
        }
        std::io::ErrorKind::AddrNotAvailable => {
            "Bind address is not available on this host; check GATEWAY_HOST."
        }
        _ => "Check GATEWAY_HOST and PORT configuration.",
    };
    eprintln!(
        "{}",
        serde_json::json!({
            "event": "gateway.start_failed",
            "code": "STARTUP_FAILED",
            "kind": format!("{:?}", err.kind()),
            "addr": addr.to_string(),
            "hint": hint,
        })
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shutdown_timeout_payload_reports_active_requests() {
        let payload =
            shutdown_failed_payload("gateway.shutdown_failed", "SHUTDOWN_TIMEOUT", Some(2));
        assert_eq!(payload["code"], "SHUTDOWN_TIMEOUT");
        assert_eq!(payload["active"], 2);
        let other = shutdown_failed_payload("gateway.server_failed", "Other", None);
        assert!(other.get("active").is_none());
    }
}

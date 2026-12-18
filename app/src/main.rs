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
                eprintln!("{}", serde_json::json!({ "error": { "code": err.code } }));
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
            if let Ok(l) = tokio::net::TcpListener::bind(fallback_addr).await {
                if let Ok(local) = l.local_addr() {
                    runtime.set_listen_port(local.port());
                }
                l
            } else {
                runtime.shutdown();
                eprintln!(
                    "{}",
                    serde_json::json!({ "event": "gateway.start_failed", "code": "STARTUP_FAILED" })
                );
                std::process::exit(1);
            }
        }
        Err(_) => {
            runtime.shutdown();
            eprintln!(
                "{}",
                serde_json::json!({ "event": "gateway.start_failed", "code": "STARTUP_FAILED" })
            );
            std::process::exit(1);
        }
    };
    let actual_port = listener
        .local_addr()
        .map_or(runtime.listen_port(), |a| a.port());
    let listener = LimitedListener::new(listener, 128).tap_io(|io| {
        let _ = io.stream.set_nodelay(true);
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

    let result = tokio::select! {
        served = &mut serving => served.map_err(|e| ("gateway.server_failed", format!("{:?}", e.kind()))),
        () = wait_idle => {
            runtime.begin_shutdown();
            let _ = shutdown_tx.send(());
            match tokio::time::timeout(Duration::from_secs(7), serving).await {
                Ok(Ok(())) => Ok(()),
                Ok(Err(e)) => Err(("gateway.shutdown_failed", format!("{:?}", e.kind()))),
                Err(_) => Err(("gateway.shutdown_failed", "SHUTDOWN_TIMEOUT".to_string())),
            }
        }
        signal = os_signals.wait() => {
            runtime.begin_shutdown();
            let _ = shutdown_tx.send(());
            match (signal, tokio::time::timeout(Duration::from_secs(7), serving).await) {
                (Ok(()), Ok(Ok(()))) => Ok(()),
                (Err(e), _) | (Ok(()), Ok(Err(e))) => Err(("gateway.shutdown_failed", format!("{:?}", e.kind()))),
                (Ok(()), Err(_)) => Err(("gateway.shutdown_failed", "SHUTDOWN_TIMEOUT".to_string())),
            }
        }
    };

    cli_daemon::remove_pid_record_if_pid(&data_dir, std::process::id());
    runtime.shutdown();
    if let Err((event, code)) = result {
        eprintln!(
            "{}",
            serde_json::json!({
                "event": event, "code": code
            })
        );
        std::process::exit(1);
    }
    std::process::exit(0);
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

    async fn wait(&mut self) -> std::io::Result<()> {
        #[cfg(unix)]
        {
            tokio::select! {
                event = self.int.recv() => event.ok_or_else(|| std::io::Error::other("SIGINT stream closed")),
                event = self.term.recv() => event.ok_or_else(|| std::io::Error::other("SIGTERM stream closed")),
                event = self.hup.recv() => event.ok_or_else(|| std::io::Error::other("SIGHUP stream closed")),
            }
        }
        #[cfg(windows)]
        {
            tokio::select! {
                event = self.ctrl_c.recv() => event.ok_or_else(|| std::io::Error::other("CTRL_C stream closed")),
                event = self.ctrl_break.recv() => event.ok_or_else(|| std::io::Error::other("CTRL_BREAK stream closed")),
            }
        }
        #[cfg(not(any(unix, windows)))]
        {
            tokio::signal::ctrl_c().await
        }
    }
}

struct PermittedStream {
    stream: tokio::net::TcpStream,
    _permit: tokio::sync::OwnedSemaphorePermit,
}

impl tokio::io::AsyncRead for PermittedStream {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.stream).poll_read(cx, buf)
    }
}

impl tokio::io::AsyncWrite for PermittedStream {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        std::pin::Pin::new(&mut self.stream).poll_write(cx, buf)
    }

    fn poll_flush(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.stream).poll_flush(cx)
    }

    fn poll_shutdown(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}

struct LimitedListener {
    inner: tokio::net::TcpListener,
    permits: Arc<tokio::sync::Semaphore>,
}

impl LimitedListener {
    fn new(inner: tokio::net::TcpListener, max_connections: usize) -> Self {
        Self {
            inner,
            permits: Arc::new(tokio::sync::Semaphore::new(max_connections.max(1))),
        }
    }
}

impl axum::serve::Listener for LimitedListener {
    type Io = PermittedStream;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        loop {
            let Ok(permit) = Arc::clone(&self.permits).acquire_owned().await else {
                tokio::time::sleep(Duration::from_millis(50)).await;
                continue;
            };
            if let Ok((stream, addr)) = self.inner.accept().await {
                let _ = stream.set_nodelay(true);
                return (
                    PermittedStream {
                        stream,
                        _permit: permit,
                    },
                    addr,
                );
            }
            drop(permit);
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }

    fn local_addr(&self) -> std::io::Result<Self::Addr> {
        self.inner.local_addr()
    }
}

//! Core Axum HTTP dispatcher for `gemini-gateway` with embedded `app/assets/admin/` assets,
//! Host/Origin/CSRF security headers, peer-IP loopback & rate-limit enforcement,
//! concurrency cap, live `ProcessQuery` execution, Admin API, `/v1/*`, and `/mcp`.

use std::fmt;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::Router;
use axum::body::Body;
use axum::extract::{ConnectInfo, Request, State};
use axum::http::Method;
use axum::http::header;
use axum::response::Response;
use serde_json::{Value, json};

use crate::gateway::account_meta::refresh_all_accounts_metadata;
use crate::gateway::accounts::AccountManager;
use crate::gateway::environment::{
    EnvSnapshot, apply_settings_env_defaults, load_local_environment, parse_routing_account_ids,
    parse_strict_01_env,
};
use crate::gateway::error::GatewayFault;
use crate::gateway::fail2ban::SecurityShield;
use crate::gateway::mcp_sessions::McpSessionManager;
use crate::gateway::mcp_tasks::McpTaskManager;
use crate::gateway::pool::{AccountPool, PoolPolicy, ShutdownPhase};
use crate::gateway::provider::UpstreamEndpoints;
use crate::gateway::security::{
    AdminAuthMode, CookieSecurity, ParsedHost, Security, is_internal_probe_host, parse_host_header,
};
use crate::gateway::state::{OpenMode, StateStore};
use crate::gateway::streaming::OwnedActiveGuard;
use crate::gateway::telemetry::{GatewayMetrics, TelemetryStore};
use crate::gateway::tokens::ScopedTokenManager;

pub const PACKAGE_VERSION: &str = env!("CARGO_PKG_VERSION");

mod admin_assets;
pub mod cors;
mod helpers;
pub mod listener;
mod media_routes;
mod model_routes;
mod openai_routes;
#[cfg(test)]
mod tests;

use admin_assets::static_admin_asset;
pub use admin_assets::{ADMIN_CSS_FILES, ADMIN_JS_FILES};
pub use cors::CorsConfig;
pub use helpers::{ApiPathAlias, resolve_api_alias};
use helpers::{
    BODY_READ_TIMEOUT, InFlightBodyTracker, MIN_IN_FLIGHT_BODY_CAP_BYTES, bytes_response,
    has_bad_uri_encoding, read_json_object_with_len_and_options, read_json_object_with_options,
};
pub(super) use helpers::{
    empty_response, fault_response_headers, json_response, json_response_owned, only_keys,
    read_json_object, sse_security_headers,
};
pub(crate) use helpers::{
    is_remote_bind_host, is_remote_origin, parse_public_origin, validate_listener_config,
};
pub use listener::{
    DEFAULT_HEADER_READ_TIMEOUT, DEFAULT_KEEPALIVE_IDLE_TIMEOUT, LimitedListener, PermittedStream,
    resolve_header_read_timeout,
};

pub struct GatewayApp {
    pub(super) store: Arc<Mutex<StateStore>>,
    pub(super) security: Mutex<Security>,
    pub(super) accounts: Arc<Mutex<AccountManager>>,
    pub(super) telemetry: Arc<Mutex<TelemetryStore>>,
    pub(super) mcp_tasks: Arc<McpTaskManager>,
    pub mcp_sessions: Arc<McpSessionManager>,
    pub(super) tokens: Arc<ScopedTokenManager>,
    pub shield: Arc<SecurityShield>,
    pub pool: AccountPool,
    pub endpoints: UpstreamEndpoints,
    pub env: EnvSnapshot,
    pub bind_host: String,
    pub listen_port: u16,
    pub public_origin: Option<String>,
    pub probe_hosts: Mutex<Vec<ParsedHost>>,
    pub(super) started_at: Instant,
    pub(super) last_activity_ms: AtomicU64,
    pub(super) closing: AtomicBool,
    pub(super) stopping_tx: tokio::sync::watch::Sender<bool>,
    pub(super) metrics: GatewayMetrics,
    pub(super) scrypt_permits: Arc<tokio::sync::Semaphore>,
    pub(super) in_flight_body: Arc<InFlightBodyTracker>,
    pub(super) body_read_timeout: Duration,
    pub cors: CorsConfig,
    pub(crate) startup_h2_keepalive: crate::wire::transport::H2Keepalive,
    pub(crate) startup_ca_cert_state: Option<(String, [u8; 32])>,
    pub(crate) reload_lock: tokio::sync::Mutex<()>,
    pub(crate) sessions: crate::gateway::session_affinity::SessionAffinityTable,
    pub(crate) quota_jobs: crate::gateway::quota_jobs::QuotaJobManager,
    pub(super) cached_origin: Option<helpers::CachedOriginPolicy>,
}

impl fmt::Debug for GatewayApp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GatewayApp")
            .field("bind_host", &self.bind_host)
            .field("listen_port", &self.listen_port)
            .field("public_origin", &self.public_origin)
            .field("pool", &self.pool)
            .field("closing", &self.closing.load(Ordering::Acquire))
            .finish_non_exhaustive()
    }
}

/// Builds the Axum router backed by an explicit `Arc<GatewayApp>` state (no global static).
pub fn router(app: Arc<GatewayApp>) -> Router {
    Router::new()
        .fallback(
            |State(gw): State<Arc<GatewayApp>>, req: Request| async move { gw.handle(req).await },
        )
        .with_state(app)
}

impl GatewayApp {
    /// Constructs a `GatewayApp` for tests or embedding with explicit components.
    #[must_use]
    pub fn with_components(
        store: StateStore,
        security: Security,
        pool: AccountPool,
        bind_host: String,
        listen_port: u16,
        public_origin: Option<String>,
        probe_hosts: Vec<ParsedHost>,
    ) -> Self {
        Self::with_upstream(
            store,
            security,
            pool,
            UpstreamEndpoints::default(),
            bind_host,
            listen_port,
            public_origin,
            probe_hosts,
        )
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "explicit test/embedding constructor"
    )]
    #[must_use]
    pub fn with_upstream(
        store: StateStore,
        security: Security,
        pool: AccountPool,
        endpoints: UpstreamEndpoints,
        bind_host: String,
        listen_port: u16,
        public_origin: Option<String>,
        probe_hosts: Vec<ParsedHost>,
    ) -> Self {
        let acct_mgr = AccountManager::new("127.0.0.1".into(), 0, endpoints.token_endpoint.clone());
        let mcp_tasks = Arc::new(McpTaskManager::new(&store.directory));
        let mcp_sessions = Arc::new(McpSessionManager::default());
        let env = EnvSnapshot::default();
        let tokens = Arc::new(ScopedTokenManager::open(&store.directory, None));
        let shield = Arc::new(SecurityShield::from_env(&store.directory, &env));
        let cap = MIN_IN_FLIGHT_BODY_CAP_BYTES.max(
            usize::try_from(store.settings().max_body_bytes)
                .unwrap_or(0)
                .saturating_mul(2),
        );
        let origin_str = public_origin.clone().unwrap_or_else(|| {
            let host = if bind_host.contains(':') && !bind_host.starts_with('[') {
                format!("[{bind_host}]")
            } else {
                bind_host.clone()
            };
            format!("http://{host}:{listen_port}")
        });
        let cached_origin = helpers::CachedOriginPolicy::from_origin_str(origin_str);
        let store_arc = Arc::new(Mutex::new(store));
        let metrics = GatewayMetrics::default();
        wire_admission_pool(&store_arc, &pool, &metrics);
        Self {
            store: store_arc,
            security: Mutex::new(security),
            accounts: Arc::new(Mutex::new(acct_mgr)),
            telemetry: Arc::new(Mutex::new(TelemetryStore::default())),
            mcp_tasks,
            mcp_sessions,
            tokens,
            shield,
            pool,
            endpoints,
            env,
            bind_host,
            listen_port,
            public_origin,
            probe_hosts: Mutex::new(probe_hosts),
            started_at: Instant::now(),
            last_activity_ms: AtomicU64::new(crate::gateway::state::now_ms()),
            closing: AtomicBool::new(false),
            stopping_tx: tokio::sync::watch::channel(false).0,
            metrics,
            scrypt_permits: Arc::new(tokio::sync::Semaphore::new(4)),
            in_flight_body: Arc::new(InFlightBodyTracker::new(cap)),
            body_read_timeout: BODY_READ_TIMEOUT,
            cors: CorsConfig::default(),
            startup_h2_keepalive: crate::wire::transport::H2Keepalive::default(),
            startup_ca_cert_state: None,
            reload_lock: tokio::sync::Mutex::new(()),
            sessions: crate::gateway::session_affinity::SessionAffinityTable::new(),
            quota_jobs: crate::gateway::quota_jobs::QuotaJobManager::new(),
            cached_origin,
        }
    }

    pub fn from_env() -> Result<Self, GatewayFault> {
        let env = load_local_environment()?;
        let dir = env
            .get("GATEWAY_DATA_DIR")
            .filter(|s| !s.is_empty())
            .map_or_else(StateStore::default_directory, std::path::PathBuf::from);
        let admin_pw = env.get("GATEWAY_ADMIN_PASSWORD");
        let mut store = StateStore::open(&dir, admin_pw.as_deref(), OpenMode::OpenExisting)?;
        store.lock()?;
        store.reload()?;

        store.runtime_oauth_profile = crate::wire::oauth::parse_oauth_profile_from_env(&env)?;
        let startup_h2_keepalive = crate::wire::transport::H2Keepalive::from_env(&env)?;
        let startup_ca_cert_state = if let Some(ca_raw) = env
            .get("GATEWAY_CA_CERT_FILE")
            .filter(|s| !s.trim().is_empty())
        {
            let trimmed = ca_raw.trim().to_string();
            let certs =
                crate::wire::proxy::load_ca_certs_from_pem_file(std::path::Path::new(&trimmed))?;
            let fp = crate::wire::proxy::ca_certs_fingerprint(&certs);
            crate::wire::transport::register_extra_ca_certs(certs);
            Some((trimmed, fp))
        } else {
            None
        };
        let cors = CorsConfig::from_env(&env);
        apply_settings_env_defaults(&mut store, &env)?;

        let settings = store.settings();
        let (listener, listener_issues) = validate_listener_config(
            &env,
            &settings.host,
            settings.port,
            store.runtime_admin_required,
        );
        if let Some((_, err)) = listener_issues.into_iter().next() {
            return Err(err);
        }
        let allow_remote = listener.allow_remote;
        let public_origin = listener.public_origin;

        let callback_host = match env.get("GATEWAY_CALLBACK_HOST").filter(|s| !s.is_empty()) {
            Some(h) if h == "127.0.0.1" => h,
            Some(h) if h == "0.0.0.0" => {
                if !allow_remote {
                    return Err(GatewayFault::bad_request(
                        "EXPLICIT_REMOTE_CONFIGURATION_REQUIRED",
                    ));
                }
                h
            }
            Some(_) => return Err(GatewayFault::bad_request("INVALID_CALLBACK_HOST")),
            None => "127.0.0.1".into(),
        };
        let callback_port = match env.get("GATEWAY_CALLBACK_PORT") {
            Some(raw) => raw
                .parse::<u16>()
                .ok()
                .filter(|&p| p >= 1)
                .ok_or_else(|| GatewayFault::bad_request("INVALID_CALLBACK_PORT"))?,
            None => 18765,
        };
        let allow_failover = env.get("GATEWAY_LIVE_VALIDATION").as_deref() != Some("1");
        let allow_quota_failover = parse_strict_01_env(
            env.get("GATEWAY_QUOTA_FAILOVER").as_deref(),
            "INVALID_QUOTA_FAILOVER",
        )?;
        let allow_empty_failover = parse_strict_01_env(
            env.get("GATEWAY_EMPTY_RESPONSE_FAILOVER").as_deref(),
            "INVALID_EMPTY_RESPONSE_FAILOVER",
        )?;
        let allow_auto_recovery = parse_strict_01_env(
            env.get("GATEWAY_AUTOMATIC_RECOVERY").as_deref(),
            "INVALID_AUTOMATIC_RECOVERY",
        )?;
        let routing_ids =
            parse_routing_account_ids(env.get("GATEWAY_ROUTING_ACCOUNT_IDS").as_deref())?;
        let probe_hosts = match env.get("GATEWAY_ALLOWED_PROBE_HOSTS") {
            Some(raw) if !raw.trim().is_empty() => {
                let mut list = Vec::new();
                for entry in raw.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                    let parsed = parse_host_header(entry)
                        .ok_or_else(|| GatewayFault::bad_request("INVALID_PROBE_HOST"))?;
                    list.push(parsed);
                }
                list
            }
            _ => Vec::new(),
        };

        store.ensure_initialized()?;

        let auth_mode = if store.runtime_admin_required {
            AdminAuthMode::Required
        } else {
            AdminAuthMode::Disabled
        };
        let cookie_sec = if public_origin
            .as_deref()
            .is_some_and(|o| o.starts_with("https:"))
        {
            CookieSecurity::SecureHttps
        } else {
            CookieSecurity::PlainHttp
        };
        let security = Security::new(auth_mode, cookie_sec);
        let max_in_flight_per_account =
            crate::gateway::environment::parse_max_in_flight_per_account_env(&env)?;
        let pool = AccountPool::new(PoolPolicy {
            allow_failover,
            allow_quota_failover,
            allow_empty_response_failover: allow_empty_failover,
            allow_automatic_recovery: allow_auto_recovery,
            routing_account_ids: routing_ids,
            max_in_flight_per_account,
        });
        let endpoints = UpstreamEndpoints::default();
        let accounts = AccountManager::new(
            callback_host,
            callback_port,
            endpoints.token_endpoint.clone(),
        );
        let mcp_tasks = Arc::new(McpTaskManager::new(&store.directory));
        let mcp_sessions = Arc::new(McpSessionManager::default());
        let tok_secret = env.get("GATEWAY_TOKEN_SECRET");
        let tokens = Arc::new(ScopedTokenManager::open(
            &store.directory,
            tok_secret.as_deref(),
        ));
        let shield = Arc::new(SecurityShield::from_env(&store.directory, &env));

        let body_cap = MIN_IN_FLIGHT_BODY_CAP_BYTES.max(
            usize::try_from(settings.max_body_bytes)
                .unwrap_or(0)
                .saturating_mul(2),
        );
        let telemetry_cap = TelemetryStore::capacity_from_env(&env);
        let origin_str = public_origin.clone().unwrap_or_else(|| {
            let host = if listener.host.contains(':') && !listener.host.starts_with('[') {
                format!("[{}]", listener.host)
            } else {
                listener.host.clone()
            };
            format!("http://{host}:{}", listener.port)
        });
        let cached_origin = helpers::CachedOriginPolicy::from_origin_str(origin_str);
        let app = Self {
            store: Arc::new(Mutex::new(store)),
            security: Mutex::new(security),
            accounts: Arc::new(Mutex::new(accounts)),
            telemetry: Arc::new(Mutex::new(TelemetryStore::with_capacity(telemetry_cap))),
            mcp_tasks,
            mcp_sessions,
            tokens,
            shield,
            pool,
            endpoints,
            env,
            bind_host: listener.host,
            listen_port: listener.port,
            public_origin,
            probe_hosts: Mutex::new(probe_hosts),
            started_at: Instant::now(),
            last_activity_ms: AtomicU64::new(crate::gateway::state::now_ms()),
            closing: AtomicBool::new(false),
            stopping_tx: tokio::sync::watch::channel(false).0,
            metrics: GatewayMetrics::default(),
            scrypt_permits: Arc::new(tokio::sync::Semaphore::new(4)),
            in_flight_body: Arc::new(InFlightBodyTracker::new(body_cap)),
            body_read_timeout: BODY_READ_TIMEOUT,
            cors,
            startup_h2_keepalive,
            startup_ca_cert_state,
            reload_lock: tokio::sync::Mutex::new(()),
            sessions: crate::gateway::session_affinity::SessionAffinityTable::new(),
            quota_jobs: crate::gateway::quota_jobs::QuotaJobManager::new(),
            cached_origin,
        };
        wire_admission_pool(&app.store, &app.pool, &app.metrics);
        Ok(app)
    }

    /// Reads and parses a JSON object body while enforcing this gateway's body-read timeout and
    /// aggregate in-flight body memory ceiling.
    pub(in crate::gateway) async fn read_json_body(
        &self,
        headers: &axum::http::HeaderMap,
        body: &mut Option<Body>,
        limit: usize,
        distinguish_non_object: bool,
    ) -> Result<Value, GatewayFault> {
        read_json_object_with_options(
            headers,
            body,
            limit,
            distinguish_non_object,
            self.body_read_timeout,
            Some(&self.in_flight_body),
        )
        .await
    }

    pub(in crate::gateway) async fn read_json_body_with_len(
        &self,
        headers: &axum::http::HeaderMap,
        body: &mut Option<Body>,
        limit: usize,
        distinguish_non_object: bool,
    ) -> Result<(Value, usize), GatewayFault> {
        read_json_object_with_len_and_options(
            headers,
            body,
            limit,
            distinguish_non_object,
            self.body_read_timeout,
            Some(&self.in_flight_body),
        )
        .await
    }

    /// Overrides the body-read timeout and aggregate in-flight body cap for testing.
    pub fn set_body_limits_for_test(&mut self, timeout: Duration, in_flight_cap: usize) {
        self.body_read_timeout = timeout;
        self.in_flight_body = Arc::new(InFlightBodyTracker::new(in_flight_cap));
    }

    /// Spawns a non-blocking startup refresh of verified Google email, subscription tier,
    /// and live quota snapshots so the Admin UI shows live account status immediately.
    pub fn spawn_initial_metadata_refresh(self: &Arc<Self>) {
        if !self.endpoints.native_origin.starts_with("https://") {
            return;
        }
        let store = Arc::clone(&self.store);
        let accounts = Arc::clone(&self.accounts);
        let endpoints = self.endpoints.clone();
        let env = self.env.clone();
        tokio::spawn(async move {
            let (_, failed, _) =
                refresh_all_accounts_metadata(&store, &accounts, &endpoints, &env).await;
            if failed > 0 {
                eprintln!(
                    "{}",
                    json!({"event": "metadata_refresh.failed", "count": failed})
                );
            }
        });
    }

    /// Marks the gateway as draining so `/ready` immediately returns `503 SHUTTING_DOWN`
    /// and stops any pending OAuth loopback callback listeners.
    pub fn begin_shutdown(&self) {
        self.closing.store(true, Ordering::Release);
        self.stopping_tx.send_replace(true);
        self.metrics.mark_shutting_down();
        self.quota_jobs.close();
        self.mcp_tasks.abort_all();
        self.mcp_sessions.close_all();
        // Only teardown may recover poisoned guards to stop listeners and release the file lock.
        self.accounts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .abort_all_listeners();
    }

    /// Writes pending key usage, fences out deferred writers, then releases the exclusive
    /// `StateStore` POSIX lock and removes `runtime.lock` cleanly. A poisoned store is fenced and
    /// released without writing.
    pub fn shutdown(&self) {
        self.begin_shutdown();
        match self.store.lock() {
            Ok(mut store) => {
                if let Err(err) = store.flush_and_unlock() {
                    eprintln!(
                        "{}",
                        json!({ "event": "key_usage.flush_failed", "code": err.code })
                    );
                }
            }
            Err(poisoned) => {
                poisoned.into_inner().unlock();
            }
        }
    }

    /// Subscribes to the graceful-shutdown watch channel (flipped to `true` in `begin_shutdown`).
    pub(crate) fn subscribe_shutdown(&self) -> tokio::sync::watch::Receiver<bool> {
        let mut rx = self.stopping_tx.subscribe();
        if *rx.borrow() {
            rx.mark_changed();
        }
        rx
    }

    /// Creates a drop guard that records `499 CLIENT_DISCONNECTED` if a unary turn future is
    /// cancelled before returning.
    pub(crate) fn unary_abort_guard(
        &self,
        path: &str,
        model: &str,
        started: Instant,
        key_id: Option<&str>,
    ) -> crate::gateway::streaming_format::AbortTelemetryGuard {
        crate::gateway::streaming_format::AbortTelemetryGuard {
            telemetry_mu: Arc::clone(&self.telemetry),
            total_errors: Arc::clone(&self.metrics.total_errors),
            request_id: format!("req_{}", crate::gateway::state::random_hex(10)),
            path: path.to_string(),
            model: model.to_string(),
            account_id: String::new(),
            started,
            sse_timed_out: Arc::new(AtomicBool::new(false)),
            stream_aborted: None,
            stream: Some(false),
            ttfb_ms: None,
            key_id: key_id.map(Box::from),
            native_response_revisions: None,
            timings: None,
            recorded: false,
        }
    }

    pub(super) fn shutdown_phase(&self) -> ShutdownPhase {
        if self.closing.load(Ordering::Acquire) {
            ShutdownPhase::Closing
        } else {
            ShutdownPhase::Running
        }
    }

    pub fn set_listen_port(&mut self, port: u16) {
        self.listen_port = port;
    }

    #[must_use]
    pub fn listen_port(&self) -> u16 {
        self.listen_port
    }

    #[must_use]
    pub fn bind_host(&self) -> &str {
        &self.bind_host
    }

    #[must_use]
    pub fn data_dir(&self) -> std::path::PathBuf {
        self.store
            .lock()
            .map_or_else(|_| StateStore::default_directory(), |s| s.directory.clone())
    }

    /// Returns the number of requests currently holding an admission slot.
    #[must_use]
    pub fn active_requests(&self) -> u64 {
        self.metrics.active.load(Ordering::Acquire)
    }

    /// Returns `true` when there are zero in-flight requests and no non-probe activity has
    /// occurred for at least `idle_for` (`G-16` `--idle-timeout`).
    #[must_use]
    pub fn is_idle_for(&self, idle_for: Duration) -> bool {
        if self.metrics.active.load(Ordering::Acquire) > 0 {
            return false;
        }
        let last = self.last_activity_ms.load(Ordering::Acquire);
        let now = crate::gateway::state::now_ms();
        now.saturating_sub(last) >= u64::try_from(idle_for.as_millis()).unwrap_or(u64::MAX)
    }

    pub fn bind_addr(&self) -> SocketAddr {
        let ip: IpAddr = self
            .bind_host
            .parse()
            .unwrap_or(IpAddr::V4(Ipv4Addr::LOCALHOST));
        SocketAddr::new(ip, self.listen_port)
    }

    fn expected_origin(&self) -> String {
        self.public_origin.clone().unwrap_or_else(|| {
            if self.bind_host == "::1" {
                format!("http://[::1]:{}", self.listen_port)
            } else {
                format!("http://127.0.0.1:{}", self.listen_port)
            }
        })
    }

    /// Waits until all active admission slots have been released.
    pub async fn wait_idle(&self) {
        self.metrics.wait_idle().await;
    }

    pub(crate) async fn acquire_concurrency_slot_for(
        &self,
        owner: &str,
        raw_bytes: usize,
        target: crate::gateway::admission::DispatchTarget,
    ) -> Result<OwnedActiveGuard, GatewayFault> {
        let s = self.store.lock()?.settings();
        self.acquire_concurrency_slot_with_settings(owner, raw_bytes, target, None, &s)
            .await
    }

    /// Acquires an admission slot. With `maxConcurrentPerSession > 0`, a request carrying a
    /// `session_group` counts against that group's cap.
    pub(crate) async fn acquire_concurrency_slot_with_settings(
        &self,
        owner: &str,
        raw_bytes: usize,
        mut target: crate::gateway::admission::DispatchTarget,
        session_group: Option<String>,
        s: &crate::gateway::state::GatewaySettings,
    ) -> Result<OwnedActiveGuard, GatewayFault> {
        if s.max_concurrent_per_session > 0
            && let Some(group) = session_group
        {
            target.session_limit = Some(crate::gateway::admission::SessionLimit {
                group,
                cap: s.max_concurrent_per_session,
            });
        }
        let eff_wait = s.queue_wait_ms.min(s.timeout_ms);
        let guard = self
            .metrics
            .admission
            .acquire_with_target(
                owner,
                raw_bytes,
                target,
                s.max_concurrent,
                eff_wait,
                s.queue_max_pending,
            )
            .await?;
        self.metrics.total_requests.fetch_add(1, Ordering::Relaxed);
        Ok(guard)
    }

    pub async fn handle(&self, req: Request) -> Response {
        let peer_ip = req
            .extensions()
            .get::<ConnectInfo<SocketAddr>>()
            .map(|ci| ci.0.ip());
        self.handle_with_remote(req, peer_ip).await
    }

    pub async fn handle_with_remote(&self, req: Request, peer_ip: Option<IpAddr>) -> Response {
        let (parts, body) = req.into_parts();
        let small_cl = parts
            .headers
            .get(header::CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.trim().parse::<usize>().ok())
            .is_some_and(|n| n > 0 && n <= 65_536);
        let mut body_slot = Some(body);
        let mut cors_path: Option<String> = None;
        let mut response = match self
            .dispatch(&parts, &mut body_slot, peer_ip, &mut cors_path)
            .await
        {
            Ok(resp) => resp,
            Err(fault) => {
                let status = fault.http_status();
                let ban_secs = (fault.code == "IP_TEMPORARILY_BANNED")
                    .then(|| self.shield.check_ban_secs(peer_ip))
                    .flatten();
                let hdrs = fault_response_headers(&fault, ban_secs, None);
                json_response_owned(status, &fault.to_error_payload(), &hdrs)
            }
        };
        if parts.method != Method::OPTIONS
            && let Some(norm_path) = cors_path.as_deref()
        {
            self.cors
                .apply_to_response(norm_path, &parts.headers, &mut response);
        }
        if parts.method == Method::HEAD {
            *response.body_mut() = Body::empty();
        }
        // Drain small unread request bodies under a strict timeout (`A-016`) so HTTP/1.1 peers
        // do not see TCP RST while slowloris senders cannot pin handler tasks.
        if small_cl && let Some(unread) = body_slot.take() {
            let _ = tokio::time::timeout(
                Duration::from_millis(250),
                axum::body::to_bytes(unread, 65_536),
            )
            .await;
        }
        response
    }

    async fn dispatch(
        &self,
        parts: &axum::http::request::Parts,
        body: &mut Option<Body>,
        peer_ip: Option<IpAddr>,
        cors_path: &mut Option<String>,
    ) -> Result<Response, GatewayFault> {
        let headers = &parts.headers;
        let method = &parts.method;

        if headers.get_all(header::HOST).iter().count() > 1 {
            return Err(GatewayFault::new("HOST_REJECTED", 403));
        }
        let raw_host = headers
            .get(header::HOST)
            .and_then(|v| v.to_str().ok())
            .ok_or_else(|| GatewayFault::new("HOST_REJECTED", 403))?;
        let parsed_host =
            parse_host_header(raw_host).ok_or_else(|| GatewayFault::new("HOST_REJECTED", 403))?;

        let raw_uri = parts.uri.path_and_query().map_or("/", |pq| pq.as_str());
        if !raw_uri.starts_with('/')
            || raw_uri.starts_with("//")
            || raw_uri.contains('\\')
            || raw_uri.contains('#')
            || has_bad_uri_encoding(raw_uri)
        {
            return Err(GatewayFault::new("ENDPOINT_NOT_FOUND", 404));
        }

        let origin_str = self.expected_origin();
        let fallback_policy;
        let origin_policy = match self.cached_origin.as_ref() {
            Some(cached) if cached.origin_str == origin_str => cached,
            _ => {
                fallback_policy = helpers::CachedOriginPolicy::from_origin_str(origin_str)
                    .ok_or_else(|| GatewayFault::new("ENDPOINT_NOT_FOUND", 404))?;
                &fallback_policy
            }
        };
        let full_url = origin_policy
            .expected_url
            .join(raw_uri)
            .map_err(|_| GatewayFault::new("ENDPOINT_NOT_FOUND", 404))?;
        if full_url.origin() != origin_policy.expected_url.origin() {
            return Err(GatewayFault::new("ENDPOINT_NOT_FOUND", 404));
        }
        let is_admin_host = origin_policy.is_admin_host(&parsed_host);
        let allowed_origins = &origin_policy.allowed_origins;

        let (path, alias) = resolve_api_alias(full_url.path());
        if path != "/health" && path != "/ready" {
            self.last_activity_ms
                .store(crate::gateway::state::now_ms(), Ordering::Release);
        }
        let is_api_route = path.starts_with("/v1/")
            || path.starts_with("/v1beta/")
            || path == "/mcp"
            || path == "/sse"
            || path == "/messages";
        let is_probe_route = (method == Method::GET || method == Method::HEAD)
            && (path == "/health" || path == "/ready");

        if is_probe_route {
            let probes = self.probe_hosts.lock()?;
            if !is_admin_host && !is_internal_probe_host(&parsed_host, &probes) {
                return Err(GatewayFault::new("HOST_REJECTED", 403));
            }
        } else if !is_api_route && !is_admin_host {
            return Err(GatewayFault::new("HOST_REJECTED", 403));
        }

        *cors_path = Some(full_url.path().to_string());
        if let Some(preflight) = self.cors.maybe_preflight(method, full_url.path(), headers) {
            return Ok(preflight);
        }

        if is_api_route && self.closing.load(Ordering::Acquire) {
            return Err(GatewayFault::new("SERVER_SHUTDOWN", 503));
        }

        if (method == Method::GET || method == Method::HEAD) && path == "/health" {
            let p = &self.pool.policy;
            let live_validation = !p.allow_failover
                && !p.allow_quota_failover
                && !p.allow_empty_response_failover
                && !p.allow_automatic_recovery;
            let body = json!({
                "status": "ok",
                "version": PACKAGE_VERSION,
                "mode": "native-direct",
                "toolProtocol": "prompt",
                "liveValidation": live_validation,
                "generalFailoverDisabled": !p.allow_failover,
                "quotaFailoverEnabled": p.allow_quota_failover,
                "emptyResponseFailoverEnabled": p.allow_empty_response_failover,
                "automaticRecoveryEnabled": p.allow_automatic_recovery,
            });
            return Ok(json_response(200, &body, &[]));
        }

        if (method == Method::GET || method == Method::HEAD) && path == "/ready" {
            let store = self.store.lock()?;
            let phase = self.shutdown_phase();
            let ready = self.pool.ready(&store, phase);
            let avail = self.pool.availability(&store);
            let reason = self.pool.ready_reason(&store, phase);
            let mut body = avail.to_json();
            if let Some(obj) = body.as_object_mut() {
                let mut ordered = serde_json::Map::new();
                ordered.insert("ready".into(), Value::Bool(ready));
                ordered.append(obj);
                ordered.insert(
                    "reason".into(),
                    reason.map_or(Value::Null, |r| Value::String(r.into())),
                );
                body = Value::Object(ordered);
            }
            return Ok(json_response(if ready { 200 } else { 503 }, &body, &[]));
        }

        if method == Method::GET && (path == "/" || path == "/admin") {
            let search = full_url
                .query()
                .map(|q| format!("?{q}"))
                .unwrap_or_default();
            let loc = format!("/admin/{search}");
            return Ok(empty_response(302, &[("Location", loc.as_str())]));
        }

        if method == Method::GET
            && let Some((content_type, bytes)) = static_admin_asset(path)
        {
            return Ok(bytes_response(200, content_type, bytes));
        }

        if path.starts_with("/admin/api/") {
            return Box::pin(self.handle_admin_api(
                method,
                path,
                full_url.query(),
                headers,
                body,
                allowed_origins,
                is_admin_host,
                peer_ip,
            ))
            .await;
        }

        if path == "/v1/messages" || path == "/v1/messages/count_tokens" {
            return Ok(
                Box::pin(self.handle_anthropic_api(method, path, headers, body, peer_ip)).await,
            );
        }

        if Self::is_vertex_path(path) {
            return Ok(Box::pin(self.handle_vertex_api(
                method,
                path,
                full_url.query(),
                headers,
                body,
                peer_ip,
            ))
            .await);
        }

        if (alias == ApiPathAlias::Claude
            || (alias == ApiPathAlias::Bare && headers.contains_key("anthropic-version")))
            && let Some(route) = model_routes::model_route(path)
        {
            let query = full_url.query();
            return Ok(self.handle_claude_models(method, path, route, query, headers, peer_ip));
        }

        if path.starts_with("/v1/") {
            return Box::pin(self.handle_v1_api(
                method,
                path,
                full_url.query(),
                headers,
                body,
                peer_ip,
            ))
            .await;
        }

        if path == "/mcp" {
            return Box::pin(self.handle_mcp_route(
                method,
                full_url.query(),
                headers,
                body,
                allowed_origins,
                peer_ip,
            ))
            .await;
        }

        if path == "/sse" || path == "/messages" {
            return Box::pin(self.handle_legacy_sse_route(
                method,
                path,
                full_url.query(),
                headers,
                body,
                allowed_origins,
                peer_ip,
            ))
            .await;
        }

        Err(GatewayFault::new("ENDPOINT_NOT_FOUND", 404))
    }
}

fn wire_admission_pool(
    store: &Arc<Mutex<StateStore>>,
    pool: &AccountPool,
    metrics: &GatewayMetrics,
) {
    let store_pred = Arc::clone(store);
    let pool_pred = pool.clone();
    metrics
        .admission
        .set_dispatch_predicate(Arc::new(move |target| {
            // Non-blocking try_lock prevents any lock-order cycle if a caller holds `store`.
            match store_pred.try_lock() {
                Ok(s) => pool_pred.has_dispatchable_account_for(&s, target),
                Err(_) => true,
            }
        }));
    let adm_weak = metrics.admission.downgrade();
    pool.set_capacity_callback(Arc::new(move || adm_weak.pump()));
}

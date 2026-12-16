//! Core Axum HTTP dispatcher for `gemini-gateway` with embedded `app/assets/admin/` assets,
//! Host/Origin/CSRF security headers, peer-IP loopback & rate-limit enforcement,
//! concurrency cap, live `ProcessQuery` execution, Admin API, `/v1/*`, and `/mcp`.

use std::collections::BTreeSet;
use std::fmt;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::Router;
use axum::body::Body;
use axum::extract::{ConnectInfo, Request, State};
use axum::http::header;
use axum::http::{HeaderMap, Method};
use axum::response::Response;
use serde_json::{Value, json};
use url::Url;

use crate::gateway::account_meta::refresh_all_accounts_metadata;
use crate::gateway::accounts::AccountManager;
use crate::gateway::environment::{
    EnvSnapshot, load_local_environment, parse_bool_env, parse_downgrade_backoff_retries_env,
    parse_queue_max_pending_env, parse_queue_wait_ms_env, parse_routing_account_ids,
    parse_strict_01_env,
};
use crate::gateway::error::GatewayFault;
use crate::gateway::fail2ban::SecurityShield;
use crate::gateway::mcp_sessions::McpSessionManager;
use crate::gateway::mcp_tasks::McpTaskManager;
use crate::gateway::pool::{AccountPool, PoolPolicy, ShutdownPhase};
use crate::gateway::provider::{UpstreamEndpoints, execute_chat_turn};
use crate::gateway::security::{
    AdminAuthMode, CookieSecurity, ParsedHost, Security, is_internal_probe_host, parse_host_header,
};
use crate::gateway::state::{OpenMode, SettingsScope, StateStore, validate_settings_value};
use crate::gateway::streaming::{OwnedActiveGuard, start_streaming_chat_or_responses};
use crate::gateway::telemetry::{GatewayMetrics, RequestSample, TelemetryStore, now_iso};
use crate::gateway::tokens::ScopedTokenManager;
use crate::openai::contract::{normalize_chat_request, normalize_responses_request};
use crate::openai::models::models_list_json;
use crate::openai::response::{build_chat_completion_json, build_responses_json};

pub const PACKAGE_VERSION: &str = env!("CARGO_PKG_VERSION");

mod admin_assets;
mod helpers;
mod media_routes;
#[cfg(test)]
mod tests;

use admin_assets::static_admin_asset;
pub use admin_assets::{ADMIN_CSS_FILES, ADMIN_JS_FILES};
use helpers::{bytes_response, has_bad_uri_encoding};
pub(super) use helpers::{empty_response, json_response, only_keys, read_json_object};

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
    pub probe_hosts: Vec<ParsedHost>,
    pub(super) started_at: Instant,
    pub(super) last_activity_ms: AtomicU64,
    pub(super) closing: AtomicBool,
    pub(super) metrics: GatewayMetrics,
    pub(super) scrypt_permits: Arc<tokio::sync::Semaphore>,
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
        Self {
            store: Arc::new(Mutex::new(store)),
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
            probe_hosts,
            started_at: Instant::now(),
            last_activity_ms: AtomicU64::new(crate::gateway::state::now_ms()),
            closing: AtomicBool::new(false),
            metrics: GatewayMetrics::default(),
            scrypt_permits: Arc::new(tokio::sync::Semaphore::new(4)),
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
        store.native_youtube_default = parse_bool_env(
            env.get("GATEWAY_NATIVE_YOUTUBE").as_deref(),
            "INVALID_NATIVE_YOUTUBE",
        )?;
        store.prefix_cache_default = parse_bool_env(
            env.get("GATEWAY_PREFIX_CACHE").as_deref(),
            "INVALID_PREFIX_CACHE",
        )?;
        store.queue_wait_ms_default =
            parse_queue_wait_ms_env(env.get("GATEWAY_QUEUE_WAIT_MS").as_deref())?;
        store.queue_max_pending_default =
            parse_queue_max_pending_env(env.get("GATEWAY_QUEUE_MAX_PENDING").as_deref())?;
        store.downgrade_backoff_retries_default = parse_downgrade_backoff_retries_env(
            env.get("GATEWAY_DOWNGRADE_BACKOFF_RETRIES").as_deref(),
        )?;

        let mut settings = store.settings();
        if let Some(h) = env.get("GATEWAY_HOST") {
            settings.host = h;
        }
        if let Some(p_raw) = env.get("PORT") {
            let parsed_port = p_raw
                .parse::<u16>()
                .map_err(|_| GatewayFault::bad_request("INVALID_SETTINGS"))?;
            settings.port = parsed_port;
        }
        validate_settings_value(
            &json!({ "host": settings.host, "port": settings.port }),
            SettingsScope::Full,
        )?;

        let external = !matches!(settings.host.as_str(), "127.0.0.1" | "::1");
        let allow_remote = env.get("GATEWAY_ALLOW_REMOTE").as_deref() == Some("1");
        let public_origin = match env.get("GATEWAY_PUBLIC_ORIGIN").filter(|s| !s.is_empty()) {
            Some(raw) => {
                let u = Url::parse(&raw)
                    .map_err(|_| GatewayFault::bad_request("INVALID_PUBLIC_ORIGIN"))?;
                if !matches!(u.scheme(), "http" | "https")
                    || !u.username().is_empty()
                    || u.password().is_some()
                    || u.path() != "/"
                    || u.query().is_some()
                    || u.fragment().is_some()
                {
                    return Err(GatewayFault::bad_request("INVALID_PUBLIC_ORIGIN"));
                }
                let host = u.host_str().unwrap_or("");
                if u.scheme() == "http" && !matches!(host, "127.0.0.1" | "localhost" | "[::1]") {
                    return Err(GatewayFault::bad_request("TLS_REQUIRED"));
                }
                Some(u.origin().ascii_serialization())
            }
            None => None,
        };
        if external && (!allow_remote || public_origin.is_none()) {
            return Err(GatewayFault::bad_request(
                "EXPLICIT_REMOTE_CONFIGURATION_REQUIRED",
            ));
        }
        let remote_origin = public_origin.as_deref().is_some_and(|o| {
            Url::parse(o)
                .ok()
                .and_then(|u| u.host_str().map(str::to_string))
                .is_some_and(|h| !matches!(h.as_str(), "127.0.0.1" | "localhost" | "[::1]"))
        });
        if !store.runtime_admin_required && (external || remote_origin) {
            return Err(GatewayFault::new("ADMIN_PASSWORD_REQUIRED_FOR_REMOTE", 503));
        }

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
        let pool = AccountPool::new(PoolPolicy {
            allow_failover,
            allow_quota_failover,
            allow_empty_response_failover: allow_empty_failover,
            allow_automatic_recovery: allow_auto_recovery,
            routing_account_ids: routing_ids,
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

        Ok(Self {
            store: Arc::new(Mutex::new(store)),
            security: Mutex::new(security),
            accounts: Arc::new(Mutex::new(accounts)),
            telemetry: Arc::new(Mutex::new(TelemetryStore::default())),
            mcp_tasks,
            mcp_sessions,
            tokens,
            shield,
            pool,
            endpoints,
            env,
            bind_host: settings.host,
            listen_port: settings.port,
            public_origin,
            probe_hosts,
            started_at: Instant::now(),
            last_activity_ms: AtomicU64::new(crate::gateway::state::now_ms()),
            closing: AtomicBool::new(false),
            metrics: GatewayMetrics::default(),
            scrypt_permits: Arc::new(tokio::sync::Semaphore::new(4)),
        })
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
        self.metrics.mark_shutting_down();
        self.mcp_tasks.abort_all();
        self.mcp_sessions.close_all();
        // Only teardown may recover poisoned guards to stop listeners and release the file lock.
        self.accounts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .abort_all_listeners();
    }

    /// Releases the exclusive `StateStore` POSIX lock and removes `runtime.lock` cleanly.
    pub fn shutdown(&self) {
        self.begin_shutdown();
        self.store
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .unlock();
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

    pub(crate) async fn acquire_concurrency_slot(&self) -> Result<OwnedActiveGuard, GatewayFault> {
        let s = self.store.lock()?.settings();
        self.metrics
            .acquire_slot(s.max_concurrent, s.queue_wait_ms, s.queue_max_pending)
            .await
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
        let response = match self.dispatch(&parts, &mut body_slot, peer_ip).await {
            Ok(resp) => resp,
            Err(fault) => {
                let status = fault.http_status();
                let ban_retry = if fault.code == "IP_TEMPORARILY_BANNED" {
                    self.shield.check_ban_secs(peer_ip).map(|s| s.to_string())
                } else {
                    None
                };
                if let Some(ref secs) = ban_retry {
                    json_response(
                        status,
                        &fault.to_error_payload(),
                        &[("Retry-After", secs.as_str())],
                    )
                } else if fault.code == "SERVER_SHUTDOWN" {
                    json_response(status, &fault.to_error_payload(), &[("Retry-After", "2")])
                } else if status == 413 || fault.is_generation_committed() {
                    json_response(
                        status,
                        &fault.to_error_payload(),
                        &[("X-Should-Retry", "false")],
                    )
                } else {
                    json_response(status, &fault.to_error_payload(), &[])
                }
            }
        };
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
        let expected =
            Url::parse(&origin_str).map_err(|_| GatewayFault::new("ENDPOINT_NOT_FOUND", 404))?;
        let full_url = expected
            .join(raw_uri)
            .map_err(|_| GatewayFault::new("ENDPOINT_NOT_FOUND", 404))?;
        if full_url.origin() != expected.origin() {
            return Err(GatewayFault::new("ENDPOINT_NOT_FOUND", 404));
        }

        let default_port = if expected.scheme() == "https" {
            "443"
        } else {
            "80"
        };
        let expected_port = expected
            .port()
            .map_or_else(|| default_port.to_string(), |p| p.to_string());
        let expected_host = expected
            .host_str()
            .unwrap_or("127.0.0.1")
            .to_ascii_lowercase();
        let loopback_hosts = ["127.0.0.1", "localhost", "[::1]"];
        let is_loopback_http =
            expected.scheme() == "http" && loopback_hosts.contains(&expected_host.as_str());
        let admin_host_ok = if is_loopback_http {
            loopback_hosts.contains(&parsed_host.hostname.as_str())
        } else {
            parsed_host.hostname == expected_host
        };
        let req_port = if parsed_host.port.is_empty() {
            default_port
        } else {
            parsed_host.port.as_str()
        };
        let is_admin_host = admin_host_ok && req_port == expected_port;

        let port_suffix = if expected_port == default_port {
            String::new()
        } else {
            format!(":{expected_port}")
        };
        let mut allowed_origins = BTreeSet::new();
        if is_loopback_http {
            for h in loopback_hosts {
                allowed_origins.insert(format!("http://{h}{port_suffix}"));
            }
        } else {
            allowed_origins.insert(expected.origin().ascii_serialization());
        }

        let path = full_url.path();
        if path != "/health" && path != "/ready" {
            self.last_activity_ms
                .store(crate::gateway::state::now_ms(), Ordering::Release);
        }
        let is_api_route = path.starts_with("/v1/")
            || path.starts_with("/v1beta/")
            || path == "/mcp"
            || path == "/sse"
            || path == "/messages";
        let is_probe_route = method == Method::GET && (path == "/health" || path == "/ready");

        if is_probe_route {
            if !is_admin_host && !is_internal_probe_host(&parsed_host, &self.probe_hosts) {
                return Err(GatewayFault::new("HOST_REJECTED", 403));
            }
        } else if !is_api_route && !is_admin_host {
            return Err(GatewayFault::new("HOST_REJECTED", 403));
        }

        if is_api_route && self.closing.load(Ordering::Acquire) {
            return Err(GatewayFault::new("SERVER_SHUTDOWN", 503));
        }

        if method == Method::GET && path == "/health" {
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

        if method == Method::GET && path == "/ready" {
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
            return self
                .handle_admin_api(
                    method,
                    path,
                    headers,
                    body,
                    &allowed_origins,
                    is_admin_host,
                    peer_ip,
                )
                .await;
        }

        if path == "/v1/messages" || path == "/v1/messages/count_tokens" {
            return Ok(self
                .handle_anthropic_api(method, path, headers, body, peer_ip)
                .await);
        }

        if Self::is_vertex_path(path) {
            return Ok(self
                .handle_vertex_api(method, path, full_url.query(), headers, body, peer_ip)
                .await);
        }

        if path.starts_with("/v1/") {
            return self
                .handle_v1_api(method, path, full_url.query(), headers, body, peer_ip)
                .await;
        }

        if path == "/mcp" {
            return self
                .handle_mcp_route(
                    method,
                    full_url.query(),
                    headers,
                    body,
                    &allowed_origins,
                    peer_ip,
                )
                .await;
        }

        if path == "/sse" || path == "/messages" {
            return self
                .handle_legacy_sse_route(
                    method,
                    path,
                    full_url.query(),
                    headers,
                    body,
                    &allowed_origins,
                    peer_ip,
                )
                .await;
        }

        Err(GatewayFault::new("ENDPOINT_NOT_FOUND", 404))
    }

    pub(super) async fn render_chat_or_responses(
        &self,
        route: &str,
        telemetry_path: &str,
        raw_body: &Value,
        forced_account_id: Option<&str>,
    ) -> Result<Response, GatewayFault> {
        let settings = self.store.lock()?.settings();
        if raw_body.get("native_youtube") == Some(&Value::Bool(true))
            && !settings.native_youtube_enabled
        {
            return Err(GatewayFault::new("NATIVE_YOUTUBE_DISABLED", 403));
        }
        let normalized = if route == "responses" {
            normalize_responses_request(raw_body)?
        } else {
            normalize_chat_request(raw_body)?
        };
        if normalized.native_youtube && !settings.native_youtube_enabled {
            return Err(GatewayFault::new("NATIVE_YOUTUBE_DISABLED", 403));
        }
        if normalized.has_remote_image && !settings.allow_remote_images {
            return Err(GatewayFault::new("REMOTE_IMAGES_DISABLED", 403));
        }
        let max_images = if settings.max_request_images == 0 {
            256
        } else {
            usize::try_from(settings.max_request_images).unwrap_or(256)
        };
        if normalized.total_media_count > max_images {
            return Err(GatewayFault::new("IMAGE_COUNT_EXCEEDED", 413));
        }

        let slot = self.acquire_concurrency_slot().await?;
        let started = Instant::now();

        if normalized.stream {
            return match start_streaming_chat_or_responses(
                route.to_string(),
                telemetry_path.to_string(),
                Arc::clone(&self.store),
                Arc::clone(&self.accounts),
                Arc::clone(&self.telemetry),
                Arc::clone(&self.metrics.total_errors),
                &self.pool,
                &self.endpoints,
                &self.env,
                raw_body.clone(),
                normalized,
                forced_account_id,
                slot,
            )
            .await
            {
                Ok(resp) => Ok(resp),
                Err(err) => {
                    self.metrics.total_errors.fetch_add(1, Ordering::Relaxed);
                    let elapsed_ms =
                        u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
                    {
                        let mut telem = self.telemetry.lock()?;
                        for (from_id, to_id, reason) in &err.failover_events {
                            telem.record_failover(from_id, to_id, reason, &err.request_id);
                        }
                        telem.record_request(RequestSample {
                            id: err.request_id.clone(),
                            at: now_iso(),
                            path: telemetry_path.into(),
                            model: raw_body
                                .get("model")
                                .and_then(Value::as_str)
                                .unwrap_or("gemini-neon")
                                .into(),
                            account_id: forced_account_id.map(str::to_string),
                            status: err.fault.http_status(),
                            duration_ms: elapsed_ms,
                            error_code: Some(err.fault.code.clone()),
                        });
                    }
                    let fc = err.failovers.to_string();
                    let att = err.attempts.to_string();
                    let status = err.fault.http_status();
                    let mut hdrs = vec![
                        ("X-Request-Id", err.request_id.as_str()),
                        ("X-Gemini-Failover-Count", fc.as_str()),
                        ("X-Gemini-Provider-Attempts", att.as_str()),
                    ];
                    if status == 413 || err.fault.is_generation_committed() {
                        hdrs.push(("X-Should-Retry", "false"));
                    } else if err.fault.code == "SERVER_SHUTDOWN" {
                        hdrs.push(("Retry-After", "2"));
                    }
                    Ok(json_response(status, &err.fault.to_error_payload(), &hdrs))
                }
            };
        }

        let outcome = match execute_chat_turn(
            &self.store,
            &self.accounts,
            Some(&self.telemetry),
            &self.pool,
            &self.endpoints,
            &self.env,
            raw_body,
            &normalized,
            forced_account_id,
        )
        .await
        {
            Ok(out) => out,
            Err(err) => {
                self.metrics.total_errors.fetch_add(1, Ordering::Relaxed);
                let elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
                {
                    let mut telem = self.telemetry.lock()?;
                    for (from_id, to_id, reason) in &err.failover_events {
                        telem.record_failover(from_id, to_id, reason, &err.request_id);
                    }
                    telem.record_request(RequestSample {
                        id: err.request_id.clone(),
                        at: now_iso(),
                        path: telemetry_path.into(),
                        model: normalized.model.id.into(),
                        account_id: forced_account_id.map(str::to_string),
                        status: err.fault.http_status(),
                        duration_ms: elapsed_ms,
                        error_code: Some(err.fault.code.clone()),
                    });
                }
                let fc = err.failovers.to_string();
                let att = err.attempts.to_string();
                let status = err.fault.http_status();
                let mut hdrs = vec![
                    ("X-Request-Id", err.request_id.as_str()),
                    ("X-Gemini-Failover-Count", fc.as_str()),
                    ("X-Gemini-Provider-Attempts", att.as_str()),
                ];
                if status == 413 || err.fault.is_generation_committed() {
                    hdrs.push(("X-Should-Retry", "false"));
                } else if err.fault.code == "SERVER_SHUTDOWN" {
                    hdrs.push(("Retry-After", "2"));
                }
                return Ok(json_response(status, &err.fault.to_error_payload(), &hdrs));
            }
        };

        let elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
        {
            let mut telem = self.telemetry.lock()?;
            for (from_id, to_id, reason) in &outcome.failover_events {
                telem.record_failover(from_id, to_id, reason, &outcome.request_id);
            }
            telem.record_request(RequestSample {
                id: outcome.request_id.clone(),
                at: now_iso(),
                path: telemetry_path.into(),
                model: normalized.model.id.into(),
                account_id: Some(outcome.account_id.clone()),
                status: 200,
                duration_ms: elapsed_ms,
                error_code: None,
            });
        }
        drop(slot);

        let tl = outcome.turn.thinking_level.to_string();
        let mode = normalized.model.mode_category.to_string();
        let fc = outcome.failovers.to_string();
        let att = outcome.attempts.to_string();
        let extra = [
            ("X-Request-Id", outcome.request_id.as_str()),
            ("X-Native-Mode", mode.as_str()),
            ("X-Thinking-Level", tl.as_str()),
            ("X-Gemini-Failover-Count", fc.as_str()),
            ("X-Gemini-Provider-Attempts", att.as_str()),
        ];

        let payload = if route == "responses" {
            build_responses_json(&outcome.turn)
        } else {
            build_chat_completion_json(&outcome.turn)
        };
        Ok(json_response(200, &payload, &extra))
    }

    async fn handle_v1_api(
        &self,
        method: &Method,
        path: &str,
        query: Option<&str>,
        headers: &HeaderMap,
        body: &mut Option<Body>,
        peer_ip: Option<IpAddr>,
    ) -> Result<Response, GatewayFault> {
        let scope = self.authenticate_bearer_header(headers, peer_ip, path)?;
        if query.is_some() {
            return Err(GatewayFault::bad_request("UNSUPPORTED_QUERY_PARAMETER"));
        }
        if method == Method::GET && path == "/v1/models" {
            return Ok(json_response(200, &models_list_json(), &[]));
        }
        if !scope.allows_write() {
            return Err(GatewayFault::new("TOKEN_SCOPE_INSUFFICIENT", 403));
        }

        if method == Method::POST && (path == "/v1/chat/completions" || path == "/v1/responses") {
            let limit = {
                let s = self.store.lock()?.settings();
                usize::try_from(s.max_body_bytes).unwrap_or(usize::MAX)
            };
            let parsed = read_json_object(headers, body, limit, false).await?;
            let route = if path == "/v1/responses" {
                "responses"
            } else {
                "chat"
            };
            return self
                .render_chat_or_responses(route, path, &parsed, None)
                .await;
        }

        if method == Method::POST && path == "/v1/images/generations" {
            return self.handle_image_generations(headers, body).await;
        }
        if method == Method::POST && path == "/v1/music/generations" {
            return self.handle_music_generations(headers, body).await;
        }
        if method == Method::POST && path == "/v1/videos/generations" {
            return self.handle_video_generations(headers, body).await;
        }

        Err(GatewayFault::new("UNSUPPORTED_ENDPOINT", 404))
    }
}

//! Admin API filtered request telemetry, JSONL/CSV export (CWE-1236 formula-safe), and dry-run
//! routing diagnostics (`/admin/api/diagnostics/explain`) (`Wave 2`).

use axum::body::Body;
use axum::http::{StatusCode, header};
use axum::response::Response;
use serde_json::{Value, json};

use crate::gateway::error::GatewayFault;
use crate::gateway::http::{
    GatewayApp, is_remote_bind_host, is_remote_origin, json_response, parse_public_origin,
};
use crate::gateway::model_mapping::MappedTarget;
use crate::gateway::pool::account_supports_model;
use crate::gateway::state::{canonical_key_model, now_ms};
use crate::gateway::telemetry::RequestSample;
use crate::openai::models::lookup_native_model;
use crate::openai::thinking::split_think_suffix;
use crate::wire::proxy::percent_decode;

const DEFAULT_LIMIT: usize = 200;
const MAX_LIMIT: usize = 5_000;

/// Prefixes a single quote when `field` begins with a spreadsheet formula trigger character
/// (`=`, `+`, `-`, `@`, `\t`, `\r`) to prevent CWE-1236 CSV formula injection.
#[must_use]
pub fn no_formula(field: &str) -> String {
    let starts_formula = field
        .chars()
        .next()
        .is_some_and(|c| matches!(c, '=' | '+' | '-' | '@' | '\t' | '\r'));
    if starts_formula {
        format!("'{field}")
    } else {
        field.to_string()
    }
}

fn csv_escape(field: &str) -> String {
    let safe = no_formula(field);
    if safe.contains([',', '"', '\n', '\r']) {
        format!("\"{}\"", safe.replace('"', "\"\""))
    } else {
        safe
    }
}

#[derive(Default)]
struct RequestFilter {
    status: Option<u16>,
    model: Option<String>,
    account_id: Option<String>,
    key_id: Option<String>,
    query_text: Option<String>,
    since: Option<String>,
    limit: usize,
}

impl RequestFilter {
    fn from_query(query: Option<&str>) -> Result<Self, GatewayFault> {
        let mut f = Self {
            limit: DEFAULT_LIMIT,
            ..Self::default()
        };
        let Some(q) = query else {
            return Ok(f);
        };
        for (k, v) in url::form_urlencoded::parse(q.as_bytes()) {
            let val = v.trim();
            if val.is_empty() {
                continue;
            }
            match k.as_ref() {
                "status" => {
                    let parsed = val
                        .parse::<u16>()
                        .ok()
                        .filter(|code| (100..=599).contains(code))
                        .ok_or_else(|| {
                            GatewayFault::bad_request("INVALID_STATUS_FILTER").with_param("status")
                        })?;
                    f.status = Some(parsed);
                }
                "model" => f.model = Some(val.to_ascii_lowercase()),
                "accountId" => f.account_id = Some(val.to_string()),
                "keyId" => f.key_id = Some(val.to_string()),
                "q" => f.query_text = Some(val.to_ascii_lowercase()),
                "since" => f.since = Some(val.to_string()),
                "limit" => {
                    if let Ok(n) = val.parse::<usize>() {
                        f.limit = n.clamp(1, MAX_LIMIT);
                    }
                }
                _ => {}
            }
        }
        Ok(f)
    }

    fn matches(&self, s: &RequestSample) -> bool {
        if let Some(st) = self.status
            && s.status != st
        {
            return false;
        }
        if let Some(ref m) = self.model
            && !s.model.to_ascii_lowercase().contains(m)
        {
            return false;
        }
        if let Some(ref a) = self.account_id
            && s.account_id.as_deref() != Some(a.as_str())
        {
            return false;
        }
        if let Some(ref k) = self.key_id
            && s.key_id.as_deref() != Some(k.as_str())
        {
            return false;
        }
        if let Some(ref since) = self.since
            && s.at.as_str() < since.as_str()
        {
            return false;
        }
        if let Some(ref q) = self.query_text {
            let hit = s.id.to_ascii_lowercase().contains(q)
                || s.path.to_ascii_lowercase().contains(q)
                || s.model.to_ascii_lowercase().contains(q)
                || s.account_id
                    .as_deref()
                    .is_some_and(|a| a.to_ascii_lowercase().contains(q))
                || s.error_code
                    .as_deref()
                    .is_some_and(|e| e.to_ascii_lowercase().contains(q))
                || s.key_id
                    .as_deref()
                    .is_some_and(|k| k.to_ascii_lowercase().contains(q));
            if !hit {
                return false;
            }
        }
        true
    }
}

impl GatewayApp {
    pub(super) fn handle_admin_requests_list(
        &self,
        query: Option<&str>,
    ) -> Result<Response, GatewayFault> {
        let filter = RequestFilter::from_query(query)?;
        let samples = self.telemetry.lock()?.request_samples();
        let total = samples.len();
        let items: Vec<Value> = samples
            .into_iter()
            .filter(|(s, _)| filter.matches(s))
            .take(filter.limit)
            .map(|(s, diag)| s.to_json(diag.as_ref()))
            .collect();
        Ok(json_response(
            200,
            &json!({ "requests": items, "total": total }),
            &[],
        ))
    }

    pub(super) fn handle_admin_request_by_id(
        &self,
        raw_id: &str,
    ) -> Result<Response, GatewayFault> {
        let id = percent_decode(raw_id);
        let samples = self.telemetry.lock()?.request_samples();
        let Some((sample, diag)) = samples.into_iter().find(|(s, _)| s.id == id) else {
            return Err(GatewayFault::new("REQUEST_NOT_FOUND", 404));
        };
        Ok(json_response(
            200,
            &json!({ "request": sample.to_json(diag.as_ref()) }),
            &[],
        ))
    }

    pub(super) fn handle_admin_requests_export(
        &self,
        query: Option<&str>,
    ) -> Result<Response, GatewayFault> {
        let filter = RequestFilter::from_query(query)?;
        let format = query
            .and_then(|q| {
                url::form_urlencoded::parse(q.as_bytes())
                    .find(|(k, _)| k == "format")
                    .map(|(_, v)| v.trim().to_ascii_lowercase())
            })
            .unwrap_or_else(|| "jsonl".to_string());
        if !matches!(format.as_str(), "jsonl" | "csv") {
            return Err(GatewayFault::bad_request("INVALID_EXPORT_FORMAT"));
        }
        let samples: Vec<(RequestSample, Option<Value>)> = self
            .telemetry
            .lock()?
            .request_samples()
            .into_iter()
            .filter(|(s, _)| filter.matches(s))
            .take(filter.limit)
            .collect();

        let (content_type, filename, body_text) = if format == "csv" {
            let mut out = String::from(
                "id,at,path,model,accountId,status,durationMs,errorCode,stream,ttfbMs,inputTokens,outputTokens,estimatedCostUsd,keyId\n",
            );
            for (s, _) in &samples {
                let row = [
                    csv_escape(&s.id),
                    csv_escape(&s.at),
                    csv_escape(&s.path),
                    csv_escape(&s.model),
                    csv_escape(s.account_id.as_deref().unwrap_or("")),
                    s.status.to_string(),
                    s.duration_ms.to_string(),
                    csv_escape(s.error_code.as_deref().unwrap_or("")),
                    s.stream.map_or(String::new(), |b| b.to_string()),
                    s.ttfb_ms.map_or(String::new(), |v| v.to_string()),
                    s.input_tokens.map_or(String::new(), |v| v.to_string()),
                    s.output_tokens.map_or(String::new(), |v| v.to_string()),
                    s.estimated_cost_usd
                        .map_or(String::new(), |v| format!("{v:.8}")),
                    csv_escape(s.key_id.as_deref().unwrap_or("")),
                ];
                out.push_str(&row.join(","));
                out.push('\n');
            }
            ("text/csv; charset=utf-8", "requests.csv", out)
        } else {
            let mut out = String::new();
            for (s, diag) in &samples {
                if let Ok(line) = serde_json::to_string(&s.to_json(diag.as_ref())) {
                    out.push_str(&line);
                    out.push('\n');
                }
            }
            ("application/x-ndjson; charset=utf-8", "requests.jsonl", out)
        };

        Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, content_type)
            .header(
                header::CONTENT_DISPOSITION,
                format!("attachment; filename=\"{filename}\""),
            )
            .header(header::CACHE_CONTROL, "no-store")
            .header("X-Content-Type-Options", "nosniff")
            .body(Body::from(body_text))
            .map_err(|_| GatewayFault::new("INTERNAL_ERROR", 500))
    }

    pub(super) fn handle_admin_diagnostics_explain(
        &self,
        query: Option<&str>,
    ) -> Result<Response, GatewayFault> {
        let mut raw_model = String::new();
        let mut key_id: Option<String> = None;
        if let Some(q) = query {
            for (k, v) in url::form_urlencoded::parse(q.as_bytes()) {
                match k.as_ref() {
                    "model" => raw_model = v.trim().to_string(),
                    "keyId" if !v.trim().is_empty() => key_id = Some(v.trim().to_string()),
                    _ => {}
                }
            }
        }
        if raw_model.is_empty() {
            return Err(GatewayFault::bad_request("MODEL_REQUIRED").with_param("model"));
        }
        let body_probe = json!({ "model": raw_model });
        let mapped = self.map_body_model(&body_probe, MappedTarget::WithThinking)?;
        let effective_raw = mapped
            .as_ref()
            .and_then(|(b, _)| b.get("model").and_then(Value::as_str))
            .unwrap_or(&raw_model);
        let (base_name, think_suffix) = split_think_suffix(effective_raw)?;
        let spec = lookup_native_model(base_name)
            .ok_or_else(|| GatewayFault::bad_request("UNSUPPORTED_MODEL").with_param("model"))?;

        let store = self.store.lock()?;
        let settings = store.settings();
        let policy = settings.thinking_policy();
        let effective_thinking = policy.resolve_level(think_suffix, None, None, 2);

        let key_info = if let Some(ref kid) = key_id {
            let Some(rec) = store.data.keys.iter().find(|k| &k.id == kid) else {
                return Err(GatewayFault::new("KEY_NOT_FOUND", 404));
            };
            let allowed = rec.allowed_models.as_ref().is_none_or(|list| {
                canonical_key_model(spec.id).is_some_and(|c| {
                    list.iter()
                        .any(|a| canonical_key_model(a).unwrap_or(a.as_str()) == c)
                })
            });
            Some((rec.clone(), allowed))
        } else {
            None
        };

        let now = now_ms();
        let mut candidates = Vec::new();
        for acc in &store.data.accounts {
            let Some(id) = acc.get("id").and_then(Value::as_str) else {
                continue;
            };
            let mut reasons: Vec<&'static str> = Vec::new();
            let enabled = acc.get("enabled").and_then(Value::as_bool).unwrap_or(true);
            if !enabled {
                reasons.push("disabled");
            }
            if !self.pool.is_account_routable(acc, false) && enabled {
                reasons.push("not_routable");
            }
            if !account_supports_model(acc, spec.id) {
                reasons.push("plan_excludes_model");
            }
            if let Some((ref rec, _)) = key_info
                && let Some(ref bound) = rec.bound_account_ids
                && !bound.iter().any(|b| b == id)
            {
                reasons.push("not_bound_to_key");
            }
            let signals = crate::gateway::failover_select::model_cooldown_signals(
                acc,
                spec.id,
                Some(spec.mode_category),
                now,
            );
            reasons.extend(signals.reasons(now));
            if self.pool.stats().is_paced(id, spec.id) {
                reasons.push("paced");
            }
            if self.pool.stats().is_downgrade_cooling(id, spec.id) {
                reasons.push("downgrade_cooling");
            }
            if acc.pointer("/terms/status").and_then(Value::as_str) == Some("error") {
                reasons.push("terms_required");
            }
            if self.pool.stats().is_soft_cooling(id, spec.id) {
                reasons.push("soft_cooling");
            }
            let eligible = reasons.iter().all(|r| {
                matches!(
                    *r,
                    "soft_cooling"
                        | "cooling_down"
                        | "model_cooldown"
                        | "quota_refill"
                        | "quota_exhausted"
                        | "paced"
                        | "downgrade_cooling"
                        | "terms_required"
                )
            });
            let is_fallback = reasons.iter().any(|r| {
                matches!(
                    *r,
                    "cooling_down"
                        | "model_cooldown"
                        | "quota_refill"
                        | "quota_exhausted"
                        | "paced"
                        | "downgrade_cooling"
                        | "terms_required"
                )
            });
            let at_cap = self.pool.in_flight_count(id) >= self.pool.max_in_flight_per_account();
            let tier = if !eligible {
                "excluded"
            } else if at_cap {
                "busy"
            } else if is_fallback {
                "fallback"
            } else {
                "healthy"
            };
            candidates.push(json!({
                "id": id,
                "eligible": eligible,
                "tier": tier,
                "skipReasons": reasons,
                "inFlight": self.pool.in_flight_count(id),
                "ewmaHeadMs": self.pool.stats().ewma_head_ms(id, spec.id),
            }));
        }

        let key_json = key_info.map(|(rec, allowed)| {
            json!({
                "id": rec.id,
                "enabled": rec.enabled,
                "revoked": rec.revoked_at.is_some(),
                "modelAllowed": allowed,
            })
        });

        Ok(json_response(
            200,
            &json!({
                "requestedModel": raw_model,
                "aliasRewritten": mapped.is_some(),
                "resolvedModel": effective_raw,
                "canonicalModel": spec.id,
                "modeCategory": spec.mode_category,
                "effectiveThinkingLevel": effective_thinking,
                "key": key_json,
                "candidates": candidates,
            }),
            &[],
        ))
    }

    /// Atomically reloads `.env` and validates runtime configuration tables without dropping live
    /// traffic; rejects invalid config with `422` leaving existing state untouched (`Wave 2`).
    pub async fn reload_env(&self) -> Result<Value, GatewayFault> {
        let to_422 = |e: GatewayFault| {
            let mut f = GatewayFault::new(e.code, 422);
            if let Some(m) = e.extra.as_deref().and_then(|x| x.public_message.clone()) {
                f = f.with_public_message(m);
            }
            f
        };
        let next_env = crate::gateway::environment::load_local_environment().map_err(to_422)?;
        self.reload_env_snapshot(&next_env).await
    }

    /// Validates and applies a preloaded [`crate::gateway::environment::EnvSnapshot`], rejecting
    /// invalid configuration with HTTP `422` before mutating live state.
    pub async fn reload_env_snapshot(
        &self,
        next_env: &crate::gateway::environment::EnvSnapshot,
    ) -> Result<Value, GatewayFault> {
        let _reload_guard = self.reload_lock.lock().await;
        let to_422 = |e: GatewayFault| {
            let mut f = GatewayFault::new(e.code, 422);
            if let Some(m) = e.extra.as_deref().and_then(|x| x.public_message.clone()) {
                f = f.with_public_message(m);
            }
            f
        };
        let oauth_profile =
            crate::wire::oauth::parse_oauth_profile_from_env(next_env).map_err(to_422)?;
        let next_keepalive =
            crate::wire::transport::H2Keepalive::from_env(next_env).map_err(to_422)?;
        let next_probes = match next_env.get("GATEWAY_ALLOWED_PROBE_HOSTS") {
            Some(raw) if !raw.trim().is_empty() => {
                let mut list = Vec::new();
                for entry in raw.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                    let parsed = crate::gateway::security::parse_host_header(entry)
                        .ok_or_else(|| GatewayFault::new("INVALID_PROBE_HOST", 422))?;
                    list.push(parsed);
                }
                list
            }
            _ => Vec::new(),
        };
        let next_pw_raw = next_env
            .get("GATEWAY_ADMIN_PASSWORD")
            .filter(|s| !s.is_empty());
        let admin_required = next_pw_raw.is_some();
        if !admin_required
            && (is_remote_bind_host(&self.bind_host)
                || self.public_origin.as_deref().is_some_and(is_remote_origin))
        {
            return Err(GatewayFault::new("ADMIN_PASSWORD_REQUIRED_FOR_REMOTE", 422));
        }
        let next_origin = match next_env
            .get("GATEWAY_PUBLIC_ORIGIN")
            .filter(|s| !s.trim().is_empty())
        {
            Some(raw) => Some(parse_public_origin(raw.trim()).map_err(to_422)?),
            None => None,
        };
        let next_ca_state = if let Some(ca_raw) = next_env
            .get("GATEWAY_CA_CERT_FILE")
            .filter(|s| !s.trim().is_empty())
        {
            let trimmed = ca_raw.trim().to_string();
            let certs =
                crate::wire::proxy::load_ca_certs_from_pem_file(std::path::Path::new(&trimmed))
                    .map_err(to_422)?;
            let fp = crate::wire::proxy::ca_certs_fingerprint(&certs);
            Some((trimmed, fp))
        } else {
            None
        };
        let next_native_yt = crate::gateway::environment::parse_bool_env(
            next_env.get("GATEWAY_NATIVE_YOUTUBE").as_deref(),
            "INVALID_NATIVE_YOUTUBE",
        )
        .map_err(to_422)?;
        let next_prefix_cache = crate::gateway::environment::parse_bool_env(
            next_env.get("GATEWAY_PREFIX_CACHE").as_deref(),
            "INVALID_PREFIX_CACHE",
        )
        .map_err(to_422)?;
        let next_q_wait = crate::gateway::environment::parse_queue_wait_ms_env(
            next_env.get("GATEWAY_QUEUE_WAIT_MS").as_deref(),
        )
        .map_err(to_422)?;
        let next_q_max = crate::gateway::environment::parse_queue_max_pending_env(
            next_env.get("GATEWAY_QUEUE_MAX_PENDING").as_deref(),
        )
        .map_err(to_422)?;
        let next_mcps = crate::gateway::environment::parse_max_concurrent_per_session_env(
            next_env
                .get("GATEWAY_MAX_CONCURRENT_PER_SESSION")
                .as_deref(),
        )
        .map_err(to_422)?;
        let next_dg = crate::gateway::environment::parse_downgrade_backoff_retries_env(
            next_env.get("GATEWAY_DOWNGRADE_BACKOFF_RETRIES").as_deref(),
        )
        .map_err(to_422)?;
        let next_dtl = crate::gateway::environment::parse_default_thinking_level_env(
            next_env.get("GATEWAY_DEFAULT_THINKING_LEVEL").as_deref(),
        )
        .map_err(to_422)?;
        let next_ext = crate::gateway::environment::parse_bool_env(
            next_env.get("GATEWAY_EXTENDED_THINKING").as_deref(),
            "INVALID_EXTENDED_THINKING",
        )
        .map_err(to_422)?;
        let next_max_in_flight =
            crate::gateway::environment::parse_max_in_flight_per_account_env(next_env)
                .map_err(to_422)?;
        let prices_raw = next_env.get("GATEWAY_TOKEN_PRICES").unwrap_or_default();
        let (next_prices, ignored_prices) = crate::gateway::state::TokenPrices::parse(&prices_raw);
        if !ignored_prices.is_empty() {
            return Err(GatewayFault::new("INVALID_TOKEN_PRICES", 422));
        }
        let timeouts_raw = next_env
            .get("GATEWAY_GENERATE_TIMEOUTS")
            .unwrap_or_default();
        let (next_timeouts, ignored_timeouts) =
            crate::gateway::generate_timeouts::GenerateTimeouts::parse(&timeouts_raw);
        if !ignored_timeouts.is_empty() {
            return Err(GatewayFault::new("INVALID_GENERATE_TIMEOUTS", 422));
        }
        let next_replies = crate::gateway::generic_replies::GenericReplies::from_env(next_env);
        let next_telem_cap = crate::gateway::telemetry::TelemetryStore::capacity_from_env(next_env);

        let (next_admin_update, credentials_changed) = if let Some(pw) = next_pw_raw {
            if pw.trim().is_empty() || !(12..=256).contains(&pw.len()) {
                return Err(GatewayFault::new("ADMIN_PASSWORD_MIN_12_CHARS", 422));
            }
            let (unchanged, next_fp) = {
                let store = self.store.lock()?;
                (
                    store.runtime_admin.is_some() && store.admin_password_matches_fingerprint(&pw),
                    store.fingerprint_admin_password(&pw),
                )
            };
            if unchanged {
                (None, false)
            } else {
                let _permit = self
                    .scrypt_permits
                    .acquire()
                    .await
                    .map_err(|_| GatewayFault::new("INTERNAL_ERROR", 500))?;
                let record = tokio::task::spawn_blocking(move || {
                    crate::gateway::state::password_record(&pw)
                })
                .await
                .map_err(|_| GatewayFault::new("INTERNAL_ERROR", 500))?
                .map_err(to_422)?;
                (Some((Some(record), Some(next_fp))), true)
            }
        } else {
            let had_admin = {
                let store = self.store.lock()?;
                store.runtime_admin.is_some() || store.runtime_admin_required
            };
            (Some((None, None)), had_admin)
        };

        let mut restart_required: Vec<&'static str> = Vec::new();
        if next_env
            .get("GATEWAY_HOST")
            .as_deref()
            .is_some_and(|h| !h.is_empty() && h != self.bind_host)
        {
            restart_required.push("bindHost");
        }
        if next_env
            .get("PORT")
            .and_then(|p| p.trim().parse::<u16>().ok())
            .is_some_and(|p| p != self.listen_port)
        {
            restart_required.push("listenPort");
        }
        if next_origin != self.public_origin {
            restart_required.push("publicOrigin");
        }
        if next_ca_state != self.startup_ca_cert_state {
            restart_required.push("caCertFile");
        }
        if next_keepalive != self.startup_h2_keepalive {
            restart_required.push("http2PingIntervalMs");
        }
        if next_max_in_flight != self.pool.max_in_flight_per_account() {
            restart_required.push("maxInFlightPerAccount");
        }

        let (eff_max_concurrent, eff_queue_wait_ms, eff_max_concurrent_per_session) = {
            let mut store = self.store.lock()?;
            let mut sec = self.security.lock()?;
            let mut telem = self.telemetry.lock()?;
            let mut probes = self.probe_hosts.lock()?;
            store.runtime_oauth_profile = oauth_profile;
            if let Some((next_admin, next_fp)) = next_admin_update {
                store.runtime_admin = next_admin;
                store.runtime_admin_fp = next_fp;
            }
            store.runtime_admin_required = admin_required;
            store.native_youtube_default = next_native_yt;
            store.prefix_cache_default = next_prefix_cache;
            store.queue_wait_ms_default = next_q_wait;
            store.queue_max_pending_default = next_q_max;
            store.max_concurrent_per_session_default = next_mcps;
            store.downgrade_backoff_retries_default = next_dg;
            store.default_thinking_level_default = next_dtl;
            store.extended_thinking_default = next_ext;
            store.runtime_token_prices = next_prices;
            store.runtime_generate_timeouts = next_timeouts;
            store.runtime_generic_replies = next_replies;
            let eff = store.settings();
            sec.apply_admin_auth_reload(admin_required, credentials_changed);
            telem.set_capacity(next_telem_cap);
            telem.record_audit(
                "gateway.reload",
                if restart_required.is_empty() {
                    "ok"
                } else {
                    "restart_required"
                },
            );
            *probes = next_probes;
            (
                eff.max_concurrent,
                eff.queue_wait_ms,
                eff.max_concurrent_per_session,
            )
        };
        self.metrics.admission.reconfigure_with_session_cap(
            eff_max_concurrent,
            eff_queue_wait_ms,
            eff_max_concurrent_per_session,
        );
        Ok(json!({
            "ok": true,
            "reloadedAt": crate::gateway::telemetry::now_iso(),
            "restartRequired": restart_required,
        }))
    }
}

//! Credential checks for business routes: static `gsk_` API keys with their per-key limits and
//! scoped `gskt1.*` tokens, with `Fail2Ban` accounting. A successful check yields the request's
//! [`ApiGrant`]; the timer in [`GatewayApp::spawn_key_usage_flusher`] persists key usage.

use std::net::IpAddr;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::json;

use crate::gateway::error::GatewayFault;
use crate::gateway::http::GatewayApp;
use crate::gateway::pool::AccountPool;
use crate::gateway::state::{KeyGrant, StateStore, TokenTally, canonical_key_model};
use crate::gateway::tokens::{TOKEN_PREFIX, TokenScope};
use crate::openai::models::{MODEL_SPECS, ModelSpec};

/// Longest time admitted-request counts stay only in memory: a crash loses at most this
/// window plus one save. Graceful shutdown flushes before it releases the state lock.
const KEY_USAGE_FLUSH_INTERVAL: Duration = Duration::from_secs(5);

/// Owner of everything the admin session starts; no API credential can present it.
const ADMIN_OWNER: &str = "admin";

/// What one authenticated business request may do: its scope and, for a `gsk_` key, the key's
/// model allowlist and bound accounts.
#[derive(Debug, Clone)]
pub(crate) struct ApiGrant {
    scope: TokenScope,
    key: Option<KeyGrant>,
    owner: String,
}

/// The `gsk_` key a request's successful generations are credited to, if any. Cheap to clone
/// into the tasks that finish streams and background turns.
#[derive(Debug, Clone, Default)]
pub(crate) struct UsageCredit {
    key_id: Option<String>,
}

impl UsageCredit {
    pub(crate) fn key_id(&self) -> Option<&str> {
        self.key_id.as_deref()
    }

    /// Adds `tokens` on `model` to the key; scoped tokens and admin turns record nothing.
    pub(crate) fn record(&self, store: &Mutex<StateStore>, model: &str, tokens: TokenTally) {
        let Some(id) = self.key_id.as_deref() else {
            return;
        };
        match store.lock() {
            Ok(mut store) => store.record_key_tokens(id, model, tokens),
            Err(_) => eprintln!("{}", json!({ "event": "key_usage.tokens_unrecorded" })),
        }
    }
}

impl ApiGrant {
    /// Full access with no key limits, for admin-initiated turns.
    pub(crate) fn unrestricted() -> Self {
        Self {
            scope: TokenScope::Full,
            key: None,
            owner: ADMIN_OWNER.to_string(),
        }
    }

    pub(crate) fn usage_credit(&self) -> UsageCredit {
        UsageCredit {
            key_id: self.key.as_ref().map(|k| k.key_id.clone()),
        }
    }

    /// Stable identity of the credential: `key:<id>` for a `gsk_` key, `token:<jti>` for a
    /// scoped token and `admin` for the admin session. MCP tasks answer only their owner.
    pub(crate) fn owner(&self) -> &str {
        &self.owner
    }

    pub(crate) const fn allows_write(&self) -> bool {
        self.scope.allows_write()
    }

    /// Whether the key may use `model`, compared by canonical catalog ID.
    pub(crate) fn allows_model(&self, model: &str) -> bool {
        let Some(allowed) = self.key.as_ref().and_then(|k| k.allowed_models.as_ref()) else {
            return true;
        };
        canonical_key_model(model).is_some_and(|id| {
            allowed
                .iter()
                .any(|a| canonical_key_model(a).unwrap_or(a.as_str()) == id)
        })
    }

    /// # Errors
    ///
    /// `MODEL_NOT_ALLOWED` (403) when the key's allowlist excludes `model`.
    pub(crate) fn check_model(&self, model: &str) -> Result<(), GatewayFault> {
        if self.allows_model(model) {
            return Ok(());
        }
        let named = canonical_key_model(model).unwrap_or("the requested model");
        Err(GatewayFault::new("MODEL_NOT_ALLOWED", 403)
            .with_param("model")
            .with_public_message(format!("this API key may not use {named}")))
    }

    /// Catalog models the key may use, in catalog order.
    pub(crate) fn visible_models(&self) -> Vec<&'static ModelSpec> {
        MODEL_SPECS
            .iter()
            .filter(|spec| self.allows_model(spec.id))
            .collect()
    }

    /// `base` narrowed to the key's bound accounts.
    pub(crate) fn pool(&self, base: &AccountPool) -> AccountPool {
        base.restricted_to(self.bound_account_ids())
    }

    pub(crate) fn bound_account_ids(&self) -> Option<&std::collections::BTreeSet<String>> {
        self.key.as_ref().and_then(|k| k.bound_account_ids.as_ref())
    }
}

impl GatewayApp {
    /// Unified credential verifier for static `gsk_*` keys and scoped HMAC `gskt1.*` tokens,
    /// enforcing global IP `Fail2Ban` (`G-15`) and recording redacted security audit events (`G-14`).
    ///
    /// A known key refused by its own limits is audited but never counts toward a ban.
    pub(crate) fn authenticate_raw_credential(
        &self,
        raw_token: &str,
        peer_ip: Option<IpAddr>,
        path: &str,
    ) -> Result<ApiGrant, GatewayFault> {
        if self.shield.check_ban_secs(peer_ip).is_some() {
            return Err(GatewayFault::new("IP_TEMPORARILY_BANNED", 429));
        }
        if raw_token.starts_with(TOKEN_PREFIX) {
            match self.tokens.verify(raw_token, peer_ip) {
                Ok(claims) => {
                    self.shield.record_auth_success(peer_ip);
                    return Ok(ApiGrant {
                        scope: claims.scope,
                        key: None,
                        owner: format!("token:{}", claims.jti),
                    });
                }
                Err(fault) => {
                    if fault.http_status() == 401 {
                        self.shield.record_auth_failure(peer_ip, path, &fault.code);
                    }
                    return Err(fault);
                }
            }
        }
        let outcome = self.store.lock()?.authenticate(raw_token);
        match outcome {
            Ok(key) => {
                self.shield.record_auth_success(peer_ip);
                Ok(ApiGrant {
                    scope: TokenScope::Full,
                    owner: format!("key:{}", key.key_id),
                    key: Some(key),
                })
            }
            Err(fault) if fault.code == "INVALID_API_KEY" => {
                self.shield.record_auth_failure(peer_ip, path, &fault.code);
                Err(fault)
            }
            Err(fault) => {
                if fault.http_status() == 401 {
                    let detail = format!("{path} {}", fault.code);
                    self.shield
                        .append_audit("auth.key_refused", peer_ip, 401, &detail);
                }
                Err(fault)
            }
        }
    }

    /// Extracts `Authorization: Bearer <token>` and verifies it via [`Self::authenticate_raw_credential`].
    pub(crate) fn authenticate_bearer_header(
        &self,
        headers: &axum::http::HeaderMap,
        peer_ip: Option<IpAddr>,
        path: &str,
    ) -> Result<ApiGrant, GatewayFault> {
        if self.shield.check_ban_secs(peer_ip).is_some() {
            return Err(GatewayFault::new("IP_TEMPORARILY_BANNED", 429));
        }
        let raw = crate::gateway::security::single_header_str(
            headers,
            "authorization",
            "INVALID_API_KEY",
            401,
        )?
        .ok_or_else(|| GatewayFault::new("API_KEY_REQUIRED", 401))?;
        let mut parts = raw.split_whitespace();
        let (Some(scheme), Some(tok), None) = (parts.next(), parts.next(), parts.next()) else {
            self.shield
                .record_auth_failure(peer_ip, path, "INVALID_API_KEY");
            return Err(GatewayFault::new("INVALID_API_KEY", 401));
        };
        if !scheme.eq_ignore_ascii_case("bearer") || tok.is_empty() {
            self.shield
                .record_auth_failure(peer_ip, path, "INVALID_API_KEY");
            return Err(GatewayFault::new("INVALID_API_KEY", 401));
        }
        self.authenticate_raw_credential(tok, peer_ip, path)
    }

    /// Spawns the timer that writes key usage to `state.json` every five seconds until shutdown
    /// begins.
    pub fn spawn_key_usage_flusher(self: &Arc<Self>) {
        let app = Arc::downgrade(self);
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(KEY_USAGE_FLUSH_INTERVAL);
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tick.tick().await;
                let Some(app) = app.upgrade() else {
                    return;
                };
                if app.closing.load(Ordering::Acquire) {
                    return;
                }
                app.flush_key_usage();
            }
        });
    }

    /// Writes pending key usage and deferred metadata outside the `StateStore` mutex;
    /// a failure restores the dirty flag and retries on the next flush.
    pub(crate) fn flush_key_usage(&self) {
        let prepared = match self.store.lock() {
            Ok(mut store) => store.prepare_deferred_flush(),
            Err(poisoned) => Err(poisoned.into()),
        };
        let result = match prepared {
            Ok(Some(snap)) => {
                let res = snap.write();
                if let Err(ref err) = res
                    && err.code != "STATE_CLOSED"
                    && let Ok(mut store) = self.store.lock()
                {
                    store.mark_deferred_flush_failed();
                }
                res
            }
            Ok(None) => Ok(()),
            Err(err) => Err(err),
        };
        if let Err(err) = result
            && !(err.code == "STATE_CLOSED" && self.closing.load(Ordering::Acquire))
        {
            eprintln!(
                "{}",
                json!({ "event": "key_usage.flush_failed", "code": err.code })
            );
        }
    }
}

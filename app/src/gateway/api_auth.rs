//! Credential checks for business routes: static `gsk_` API keys and scoped `gskt1.*` tokens,
//! with `Fail2Ban` accounting.

use std::net::IpAddr;

use crate::gateway::error::GatewayFault;
use crate::gateway::http::GatewayApp;
use crate::gateway::tokens::{TOKEN_PREFIX, TokenScope};

impl GatewayApp {
    /// Unified credential verifier for static `gsk_*` keys and scoped HMAC `gskt1.*` tokens,
    /// enforcing global IP `Fail2Ban` (`G-15`) and recording redacted security audit events (`G-14`).
    pub(crate) fn authenticate_raw_credential(
        &self,
        raw_token: &str,
        peer_ip: Option<IpAddr>,
        path: &str,
    ) -> Result<TokenScope, GatewayFault> {
        if self.shield.check_ban_secs(peer_ip).is_some() {
            return Err(GatewayFault::new("IP_TEMPORARILY_BANNED", 429));
        }
        if raw_token.starts_with(TOKEN_PREFIX) {
            match self.tokens.verify(raw_token, peer_ip) {
                Ok(claims) => {
                    self.shield.record_auth_success(peer_ip);
                    return Ok(claims.scope);
                }
                Err(fault) => {
                    if fault.http_status() == 401 {
                        self.shield.record_auth_failure(peer_ip, path, &fault.code);
                    }
                    return Err(fault);
                }
            }
        }
        let ok = {
            let mut store = self.store.lock()?;
            store.authenticate(raw_token).is_some()
        };
        if ok {
            self.shield.record_auth_success(peer_ip);
            Ok(TokenScope::Full)
        } else {
            self.shield
                .record_auth_failure(peer_ip, path, "INVALID_API_KEY");
            Err(GatewayFault::new("INVALID_API_KEY", 401))
        }
    }

    /// Extracts `Authorization: Bearer <token>` and verifies it via [`Self::authenticate_raw_credential`].
    pub(crate) fn authenticate_bearer_header(
        &self,
        headers: &axum::http::HeaderMap,
        peer_ip: Option<IpAddr>,
        path: &str,
    ) -> Result<TokenScope, GatewayFault> {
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
}

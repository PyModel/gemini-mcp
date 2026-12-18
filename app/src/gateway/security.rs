//! Admin session/CSRF security, Host/Origin validation, and API key bearer auth.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use axum::http::HeaderMap;
use url::Url;

use crate::gateway::error::GatewayFault;
use crate::gateway::state::{ct_eq, now_ms, random_base64url};

const SESSION_TTL_MS: u64 = 8 * 3_600_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CookieAction {
    Set,
    Clear,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdminAuthMode {
    Disabled,
    Required,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CookieSecurity {
    PlainHttp,
    SecureHttps,
}

#[derive(Clone)]
pub struct AdminSession {
    pub token: String,
    pub csrf: String,
    pub expires_at: u64,
}

impl fmt::Debug for AdminSession {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AdminSession")
            .field("token", &"[redacted]")
            .field("csrf", &"[redacted]")
            .field("expires_at", &self.expires_at)
            .finish()
    }
}

#[derive(Debug, Clone)]
struct LoginAttempt {
    count: u32,
    until: u64,
}

#[derive(Default)]
pub struct Security {
    pub secure_cookies: bool,
    pub admin_auth_required: bool,
    credential_generation: u64,
    sessions: BTreeMap<String, AdminSession>,
    session_order: VecDeque<String>,
    attempts: BTreeMap<String, LoginAttempt>,
    attempt_order: VecDeque<String>,
}

impl fmt::Debug for Security {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Security")
            .field("secure_cookies", &self.secure_cookies)
            .field("admin_auth_required", &self.admin_auth_required)
            .field("session_count", &self.sessions.len())
            .field("attempt_count", &self.attempts.len())
            .finish_non_exhaustive()
    }
}

impl Security {
    #[must_use]
    pub fn new(auth_mode: AdminAuthMode, cookie_security: CookieSecurity) -> Self {
        Self {
            secure_cookies: cookie_security == CookieSecurity::SecureHttps,
            admin_auth_required: auth_mode == AdminAuthMode::Required,
            credential_generation: 0,
            sessions: BTreeMap::new(),
            session_order: VecDeque::new(),
            attempts: BTreeMap::new(),
            attempt_order: VecDeque::new(),
        }
    }

    pub fn issue_session(&mut self) -> AdminSession {
        let now = now_ms();
        self.sweep(now);
        if self.sessions.len() >= 256
            && let Some(oldest) = self.session_order.pop_front()
        {
            self.sessions.remove(&oldest);
        }
        let token = random_base64url(32);
        let csrf = random_base64url(24);
        let sess = AdminSession {
            token: token.clone(),
            csrf,
            expires_at: now + SESSION_TTL_MS,
        };
        self.session_order.push_back(token.clone());
        self.sessions.insert(token, sess.clone());
        sess
    }

    /// Atomically checks and reserves a login rate-limit attempt before out-of-lock `scrypt`
    /// so concurrent requests cannot race past the per-IP cap (`A-008`), using LRU eviction at
    /// 1,024 tracked IPs instead of failing closed globally.
    pub fn begin_login_attempt(&mut self, remote: &str) -> Result<(), GatewayFault> {
        let now = now_ms();
        self.attempts.retain(|_, v| v.until > now);
        self.attempt_order.retain(|k| self.attempts.contains_key(k));
        if let Some(prior) = self.attempts.get(remote)
            && prior.count >= 8
        {
            return Err(GatewayFault::new("LOGIN_RATE_LIMITED", 429));
        }
        if !self.attempts.contains_key(remote) {
            while self.attempts.len() >= 1024 {
                let Some(oldest) = self.attempt_order.pop_front() else {
                    break;
                };
                self.attempts.remove(&oldest);
            }
        }
        self.attempt_order.retain(|k| k != remote);
        self.attempt_order.push_back(remote.to_string());
        let entry = self
            .attempts
            .entry(remote.to_string())
            .or_insert(LoginAttempt {
                count: 0,
                until: now.saturating_add(60_000),
            });
        entry.count = entry.count.saturating_add(1);
        Ok(())
    }

    #[must_use]
    pub const fn credential_generation(&self) -> u64 {
        self.credential_generation
    }

    /// Updates admin-auth state on reload, rotating `credential_generation` and clearing active
    /// sessions whenever credentials change or auth transitions from disabled to required.
    pub fn apply_admin_auth_reload(
        &mut self,
        admin_auth_required: bool,
        credentials_changed: bool,
    ) {
        let newly_enabled = !self.admin_auth_required && admin_auth_required;
        self.admin_auth_required = admin_auth_required;
        if credentials_changed || newly_enabled {
            self.credential_generation = self.credential_generation.wrapping_add(1);
            self.sessions.clear();
            self.session_order.clear();
        }
    }

    /// Completes login after out-of-lock password verification.
    pub fn finish_login(
        &mut self,
        remote: &str,
        valid: bool,
        expected_generation: u64,
    ) -> Result<AdminSession, GatewayFault> {
        if !valid || !self.admin_auth_required || self.credential_generation != expected_generation
        {
            return Err(GatewayFault::new("INVALID_ADMIN_LOGIN", 401));
        }
        self.attempts.remove(remote);
        self.attempt_order.retain(|k| k != remote);
        Ok(self.issue_session())
    }

    pub fn sweep(&mut self, now: u64) {
        self.sessions.retain(|_, s| s.expires_at > now);
        self.session_order.retain(|t| self.sessions.contains_key(t));
    }

    pub fn session(&mut self, headers: &HeaderMap) -> Option<AdminSession> {
        self.sweep(now_ms());
        let mut total_len = 0usize;
        let mut matched = None;
        for val in headers.get_all("cookie") {
            let raw = val.to_str().ok()?;
            total_len = total_len.saturating_add(raw.len());
            if total_len > 4096 {
                return None;
            }
            if matched.is_none() {
                for part in raw.split(';') {
                    if let Some(token) = part.trim().strip_prefix("gateway_admin=")
                        && let Some(sess) = self.sessions.get(token)
                    {
                        matched = Some(sess.clone());
                        break;
                    }
                }
            }
        }
        matched
    }

    pub fn require_admin(&mut self, headers: &HeaderMap) -> Result<AdminSession, GatewayFault> {
        self.session(headers)
            .ok_or_else(|| GatewayFault::new("ADMIN_LOGIN_REQUIRED", 401))
    }

    pub fn require_mutation(
        &mut self,
        headers: &HeaderMap,
        allowed_origins: &BTreeSet<String>,
    ) -> Result<AdminSession, GatewayFault> {
        check_origin(headers, allowed_origins)?;
        let sess = self.require_admin(headers)?;
        let csrf = single_header_str(headers, "x-csrf-token", "CSRF_REJECTED", 403)?.unwrap_or("");
        if !ct_eq(csrf, &sess.csrf) {
            return Err(GatewayFault::new("CSRF_REJECTED", 403));
        }
        Ok(sess)
    }

    pub fn logout(&mut self, token: &str) {
        self.sessions.remove(token);
        self.session_order.retain(|t| t != token);
    }

    #[must_use]
    pub fn cookie(&self, token: &str, action: CookieAction) -> String {
        let (val, max_age) = match action {
            CookieAction::Clear => ("", 0),
            CookieAction::Set => (token, 8 * 3600),
        };
        let sec = if self.secure_cookies { "; Secure" } else { "" };
        format!(
            "gateway_admin={val}; HttpOnly; SameSite=Strict; Path=/admin; Max-Age={max_age}{sec}"
        )
    }
}

/// Reads a single security-sensitive header, failing closed on duplicates or non-UTF-8 (`A-016`).
pub fn single_header_str<'a>(
    headers: &'a HeaderMap,
    name: &str,
    code: &str,
    status: u16,
) -> Result<Option<&'a str>, GatewayFault> {
    let mut iter = headers.get_all(name).iter();
    let Some(first) = iter.next() else {
        return Ok(None);
    };
    if iter.next().is_some() {
        return Err(GatewayFault::new(code, status));
    }
    let text = first
        .to_str()
        .map_err(|_| GatewayFault::new(code, status))?;
    Ok(Some(text))
}

pub fn check_origin(
    headers: &HeaderMap,
    allowed_origins: &BTreeSet<String>,
) -> Result<(), GatewayFault> {
    let origin = single_header_str(headers, "origin", "ORIGIN_REJECTED", 403)?
        .ok_or_else(|| GatewayFault::new("ORIGIN_REJECTED", 403))?;
    if !allowed_origins.contains(origin) {
        return Err(GatewayFault::new("ORIGIN_REJECTED", 403));
    }
    if let Some(site) = single_header_str(headers, "sec-fetch-site", "ORIGIN_REJECTED", 403)?
        && site != "same-origin"
        && site != "none"
    {
        return Err(GatewayFault::new("ORIGIN_REJECTED", 403));
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedHost {
    pub hostname: String,
    pub bare_host: String,
    pub port: String,
    pub family: u8,
}

#[must_use]
pub fn parse_host_header(raw: &str) -> Option<ParsedHost> {
    if raw.is_empty() || raw.len() > 255 {
        return None;
    }
    if let Some(bracketed) = raw.strip_prefix('[') {
        let (inner, rest) = bracketed.split_once(']')?;
        let port = if rest.is_empty() {
            String::new()
        } else {
            let p = rest.strip_prefix(':')?;
            validate_port_str(p)?;
            p.to_string()
        };
        let ip: Ipv6Addr = inner.parse().ok()?;
        let parsed = Url::parse(&format!("http://[{ip}]")).ok()?;
        let hostname = parsed.host_str()?.to_ascii_lowercase();
        let bare = hostname
            .trim_start_matches('[')
            .trim_end_matches(']')
            .to_string();
        return Some(ParsedHost {
            hostname,
            bare_host: bare,
            port,
            family: 6,
        });
    }
    let (host_part, port) = match raw.rsplit_once(':') {
        Some((h, p)) => {
            validate_port_str(p)?;
            (h, p.to_string())
        }
        None => (raw, String::new()),
    };
    if host_part.is_empty()
        || !host_part
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
    {
        return None;
    }
    let parsed = Url::parse(&format!("http://{host_part}")).ok()?;
    if !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.path() != "/"
        || parsed.query().is_some()
        || parsed.fragment().is_some()
        || parsed.port().is_some()
    {
        return None;
    }
    let hostname = parsed.host_str()?.to_ascii_lowercase();
    if host_part.to_ascii_lowercase() != hostname {
        return None;
    }
    let family = match hostname.parse::<IpAddr>() {
        Ok(IpAddr::V4(_)) => 4,
        Ok(IpAddr::V6(_)) => 6,
        Err(_) => 0,
    };
    Some(ParsedHost {
        bare_host: hostname.clone(),
        hostname,
        port,
        family,
    })
}

fn validate_port_str(p: &str) -> Option<u16> {
    if p.is_empty() || p.len() > 5 || p.starts_with('0') || !p.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let n: u16 = p.parse().ok()?;
    (n >= 1).then_some(n)
}

#[must_use]
pub fn is_private_ipv4(ip: Ipv4Addr) -> bool {
    let [a, b, _, _] = ip.octets();
    a == 127
        || a == 10
        || (a == 172 && (16..=31).contains(&b))
        || (a == 192 && b == 168)
        || (a == 169 && b == 254)
        || (a == 100 && (64..=127).contains(&b))
}

/// Private DNS suffixes. `parse_host_header` lowercases `hostname`, so plain suffix matching is exact.
const INTERNAL_SUFFIXES: [&str; 6] = [
    ".internal",
    ".local",
    ".localhost",
    ".home.arpa",
    ".svc",
    ".svc.cluster.local",
];

pub fn is_internal_probe_host(parsed: &ParsedHost, allowlist: &[ParsedHost]) -> bool {
    let req_port = if parsed.port.is_empty() {
        "80"
    } else {
        parsed.port.as_str()
    };
    if allowlist
        .iter()
        .any(|a| a.hostname == parsed.hostname && (a.port.is_empty() || a.port == req_port))
    {
        return true;
    }
    if parsed.family == 4 {
        return parsed
            .bare_host
            .parse::<Ipv4Addr>()
            .is_ok_and(is_private_ipv4);
    }
    if parsed.family == 6 {
        return parsed.bare_host.parse::<Ipv6Addr>().is_ok_and(|ip| {
            let s = ip.segments();
            ip.is_loopback()
                || ip.to_ipv4_mapped().is_some_and(is_private_ipv4)
                || (s[0] & 0xfe00) == 0xfc00
                || (s[0] & 0xffc0) == 0xfe80
        });
    }
    parsed.hostname == "localhost"
        || is_single_label_host(&parsed.hostname)
        || INTERNAL_SUFFIXES
            .iter()
            .any(|suffix| parsed.hostname.ends_with(suffix))
}

fn is_single_label_host(h: &str) -> bool {
    let b = h.as_bytes();
    (1..=63).contains(&b.len())
        && b.first().is_some_and(u8::is_ascii_alphanumeric)
        && b.last().is_some_and(u8::is_ascii_alphanumeric)
        && b.iter()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || *c == b'_' || *c == b'-')
}

#[must_use]
pub fn is_loopback_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => v4.is_loopback(),
        IpAddr::V6(v6) => {
            v6.is_loopback() || v6.to_ipv4_mapped().is_some_and(|v4| v4.is_loopback())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn host_header_parsing_and_probe_port_80_matching() {
        let h = parse_host_header("127.0.0.1:47821").unwrap();
        assert_eq!(h.hostname, "127.0.0.1");
        assert_eq!(h.port, "47821");
        assert!(parse_host_header("127.1:47821").is_none());
        assert!(parse_host_header("localhost:0").is_none());
        assert!(parse_host_header("[::1]:47821").is_some());

        let allow = vec![parse_host_header("probe.example.com:80").unwrap()];
        let req = parse_host_header("probe.example.com").unwrap();
        assert!(is_internal_probe_host(&req, &allow));
    }

    #[test]
    fn bracketed_hosts_and_internal_suffixes() {
        let v6 = parse_host_header("[::1]:8080").unwrap();
        assert_eq!(
            (v6.hostname.as_str(), v6.port.as_str(), v6.family),
            ("[::1]", "8080", 6)
        );
        for bad in ["[::1", "[]", "[::1]x", "[::1]:0", "[é]", "[::1]:é"] {
            assert!(parse_host_header(bad).is_none(), "{bad}");
        }
        let internal = |raw: &str| is_internal_probe_host(&parse_host_header(raw).unwrap(), &[]);
        for host in [
            "a",
            "box-1",
            "db.internal",
            "Printer.LOCAL",
            "x.svc",
            "x.svc.cluster.local",
        ] {
            assert!(internal(host), "{host}");
        }
        for host in ["-a", "a-", "example.com", "x.localdomain"] {
            assert!(!internal(host), "{host}");
        }
    }
}

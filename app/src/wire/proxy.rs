//! Outbound `HTTP_PROXY`/`HTTPS_PROXY`/`NO_PROXY` resolver and SSRF IP filter.

use std::fmt;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use url::Url;

use crate::gateway::environment::EnvSnapshot;

#[derive(Clone, PartialEq, Eq)]
pub struct ProxyConfig {
    pub scheme: String,
    pub host: String,
    pub port: u16,
    pub auth_header: Option<String>,
}

impl fmt::Debug for ProxyConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ProxyConfig")
            .field("scheme", &self.scheme)
            .field("host", &self.host)
            .field("port", &self.port)
            .field(
                "auth_header",
                &self.auth_header.as_ref().map(|_| "[redacted]"),
            )
            .finish()
    }
}

/// Resolves proxy configuration for `target`.
/// Malformed or unsupported proxy URLs fall back to direct connection cleanly.
#[must_use]
pub fn resolve_proxy_for_url(target: &Url, env: &EnvSnapshot) -> Option<ProxyConfig> {
    let host = target.host_str()?;
    let port = target.port_or_known_default().unwrap_or(443);
    if is_no_proxy_match(host, port, env) {
        return None;
    }
    let raw = match target.scheme() {
        "https" => first_non_empty_env(
            env,
            &["HTTPS_PROXY", "https_proxy", "ALL_PROXY", "all_proxy"],
        ),
        "http" => first_non_empty_env(env, &["HTTP_PROXY", "http_proxy", "ALL_PROXY", "all_proxy"]),
        _ => None,
    }?;
    if raw.bytes().any(|b| matches!(b, b'\r' | b'\n' | b'\0')) {
        return None;
    }
    let parsed = Url::parse(&raw).ok()?;
    if parsed.scheme() != "http" && parsed.scheme() != "https" {
        return None;
    }
    let p_host = parsed.host_str()?.trim_matches(['[', ']']).to_string();
    let p_port = parsed.port_or_known_default()?;
    let auth_header = if !parsed.username().is_empty() || parsed.password().is_some() {
        let user = percent_decode(parsed.username());
        let pass = percent_decode(parsed.password().unwrap_or(""));
        Some(format!(
            "Basic {}",
            STANDARD.encode(format!("{user}:{pass}"))
        ))
    } else {
        None
    };
    Some(ProxyConfig {
        scheme: parsed.scheme().to_string(),
        host: p_host,
        port: p_port,
        auth_header,
    })
}

fn first_non_empty_env(env: &EnvSnapshot, keys: &[&str]) -> Option<String> {
    for &key in keys {
        if let Some(val) = env.get(key) {
            let trimmed = val.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_string());
            }
        }
    }
    None
}

fn is_no_proxy_match(target_host: &str, target_port: u16, env: &EnvSnapshot) -> bool {
    let Some(raw) = first_non_empty_env(env, &["NO_PROXY", "no_proxy"]) else {
        return false;
    };
    let host_lc = target_host.trim_matches(['[', ']']).to_ascii_lowercase();
    for entry in raw.split(',').map(str::trim).filter(|e| !e.is_empty()) {
        if entry == "*" {
            return true;
        }
        let Some((rule_host, rule_port)) = split_no_proxy_entry(entry) else {
            continue;
        };
        if let Some(rp) = rule_port
            && rp != target_port
        {
            continue;
        }
        if rule_host.is_empty() {
            continue;
        }
        let pattern = rule_host
            .trim_matches(['[', ']'])
            .trim_start_matches('.')
            .to_ascii_lowercase();
        if host_lc == pattern || host_lc.ends_with(&format!(".{pattern}")) {
            return true;
        }
    }
    false
}

fn split_no_proxy_entry(entry: &str) -> Option<(&str, Option<u16>)> {
    if let Some(rest) = entry.strip_prefix('[') {
        let (ip, after) = rest.split_once(']')?;
        if after.is_empty() {
            return Some((ip, None));
        }
        let port = after.strip_prefix(':')?.parse::<u16>().ok()?;
        return Some((ip, Some(port)));
    }
    if let Some((h, p)) = entry.rsplit_once(':')
        && !h.contains(':')
        && let Ok(port) = p.parse::<u16>()
    {
        return Some((h, Some(port)));
    }
    Some((entry, None))
}

pub(crate) fn percent_decode(s: &str) -> String {
    let mut out = Vec::with_capacity(s.len());
    let mut rest = s.as_bytes();
    while let Some((&byte, tail)) = rest.split_first() {
        if byte == b'%'
            && let Some((hex, after)) = tail.split_first_chunk::<2>()
            && hex.iter().all(u8::is_ascii_hexdigit)
            && let Ok(hex) = std::str::from_utf8(hex)
            && let Ok(val) = u8::from_str_radix(hex, 16)
        {
            out.push(val);
            rest = after;
            continue;
        }
        out.push(byte);
        rest = tail;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Checks whether an IP address is publicly routable (SSRF guard).
#[must_use]
pub fn is_public_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => is_public_ipv4(v4),
        IpAddr::V6(v6) => is_public_ipv6(v6),
    }
}

fn is_public_ipv4(ip: Ipv4Addr) -> bool {
    let [a, b, c, _] = ip.octets();
    !(a == 0
        || a == 10
        || a == 127
        || (a == 100 && (64..=127).contains(&b))
        || (a == 169 && b == 254)
        || (a == 172 && (16..=31).contains(&b))
        || (a == 192 && b == 0 && (c == 0 || c == 2))
        || (a == 192 && b == 88 && c == 99)
        || (a == 192 && b == 168)
        || (a == 198 && (b == 18 || b == 19))
        || (a == 198 && b == 51 && c == 100)
        || (a == 203 && b == 0 && c == 113)
        || a >= 224)
}

fn is_public_ipv6(ip: Ipv6Addr) -> bool {
    if let Some(v4) = ip.to_ipv4_mapped() {
        return is_public_ipv4(v4);
    }
    let s = ip.segments();
    // Reject documentation (2001:db8::/32, 3fff::/20), IETF protocol assignments/Teredo (2001::/23),
    // and 6to4 (2002::/16) (`A-034`).
    (s[0] & 0xe000) == 0x2000
        && !(s[0] == 0x2001 && (s[1] == 0x0db8 || (s[1] & 0xfe00) == 0x0000))
        && !(s[0] == 0x3fff && (s[1] & 0xf000) == 0x0000)
        && s[0] != 0x2002
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ssrf_ip_filter_and_redacted_proxy_debug() {
        assert!(!is_public_ip(IpAddr::V4(Ipv4Addr::LOCALHOST)));
        assert!(!is_public_ip(IpAddr::V4(Ipv4Addr::new(169, 254, 169, 254))));
        assert!(is_public_ip(IpAddr::V4(Ipv4Addr::new(8, 8, 8, 8))));
        assert!(!is_public_ip(IpAddr::V6(
            "::ffff:127.0.0.1".parse().unwrap()
        )));
        assert!(!is_public_ip(IpAddr::V6("2001:db8::1".parse().unwrap())));
        assert!(is_public_ip(IpAddr::V6(
            "2606:4700:4700::1111".parse().unwrap()
        )));
        let cfg = ProxyConfig {
            scheme: "https".into(),
            host: "proxy.example".into(),
            port: 8443,
            auth_header: Some("Basic c2VjcmV0".into()),
        };
        assert!(!format!("{cfg:?}").contains("c2VjcmV0"));
    }

    #[test]
    fn percent_decode_keeps_incomplete_or_invalid_escapes() {
        for (raw, decoded) in [
            ("%", "%"),
            ("%4", "%4"),
            ("a%4", "a%4"),
            ("%zz", "%zz"),
            ("%%41", "%A"),
            ("é%41", "éA"),
            ("%41%42", "AB"),
            ("%C3%A9", "é"),
            ("%+f", "%+f"),
            ("a%+41", "a%+41"),
        ] {
            assert_eq!(percent_decode(raw), decoded, "{raw}");
        }
    }
}

//! Outbound `HTTP_PROXY`/`HTTPS_PROXY`/`NO_PROXY` resolver and SSRF IP filter.

use std::fmt;
use std::fs;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::path::Path;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use rustls::pki_types::CertificateDer;
use sha2::{Digest, Sha256};
use url::Url;

use crate::gateway::environment::{EnvSnapshot, check_no_symlink_ancestors};
use crate::gateway::error::GatewayFault;
use crate::gateway::tokens::ip_matches_cidr;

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
    let Ok(parsed) = Url::parse(&raw) else {
        eprintln!("{}", serde_json::json!({ "event": "proxy.invalid_config" }));
        return None;
    };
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
        if rule_host.contains('/')
            && let Ok(ip) = host_lc.parse::<IpAddr>()
            && ip_matches_cidr(ip, rule_host).unwrap_or(false)
        {
            return true;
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

const MAX_CA_CERT_FILE_BYTES: u64 = 1024 * 1024;
const PEM_CERT_BEGIN: &str = "-----BEGIN CERTIFICATE-----";
const PEM_CERT_END: &str = "-----END CERTIFICATE-----";

/// Loads one or more X.509 PEM certificates from `path` (checking ancestor symlinks and size cap)
/// for inclusion in outbound `rustls::RootCertStore` trust roots (`Wave 2`).
pub fn load_ca_certs_from_pem_file(
    path: &Path,
) -> Result<Vec<CertificateDer<'static>>, GatewayFault> {
    let invalid = || GatewayFault::bad_request("INVALID_CA_CERT_FILE");
    let parent = path.parent().filter(|p| !p.as_os_str().is_empty());
    let clean_path = match (parent, path.file_name()) {
        (Some(p), Some(name)) => check_no_symlink_ancestors(p, "INVALID_CA_CERT_FILE")?.join(name),
        _ => path.to_path_buf(),
    };
    let meta = fs::symlink_metadata(&clean_path).map_err(|_| invalid())?;
    if !meta.file_type().is_file() || meta.len() == 0 || meta.len() > MAX_CA_CERT_FILE_BYTES {
        return Err(invalid());
    }
    let text = fs::read_to_string(&clean_path).map_err(|_| invalid())?;
    let mut certs = Vec::new();
    let mut roots = rustls::RootCertStore::empty();
    let mut in_block = false;
    let mut b64 = String::new();
    for raw_line in text.lines() {
        let line = raw_line.trim();
        if line == PEM_CERT_BEGIN {
            if in_block {
                return Err(invalid());
            }
            in_block = true;
            b64.clear();
        } else if line == PEM_CERT_END {
            if !in_block {
                return Err(invalid());
            }
            let der = STANDARD.decode(&b64).map_err(|_| invalid())?;
            if der.is_empty() {
                return Err(invalid());
            }
            let cert = CertificateDer::from(der);
            roots.add(cert.clone()).map_err(|_| invalid())?;
            certs.push(cert);
            in_block = false;
            b64.clear();
        } else if in_block && !line.is_empty() {
            b64.push_str(line);
        }
    }
    if in_block || certs.is_empty() {
        return Err(invalid());
    }
    Ok(certs)
}

/// Computes a length-prefixed SHA-256 fingerprint over DER-encoded CA certificates.
#[must_use]
pub fn ca_certs_fingerprint(certs: &[CertificateDer<'_>]) -> [u8; 32] {
    let mut hasher = Sha256::new();
    for cert in certs {
        let bytes = cert.as_ref();
        hasher.update(u64::try_from(bytes.len()).unwrap_or(u64::MAX).to_le_bytes());
        hasher.update(bytes);
    }
    hasher.finalize().into()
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

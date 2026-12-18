//! Secret redaction, URL scrubbing, and control-character escaping for diagnostics and logs
//! (`Wave 2`).

use std::fmt::Write as _;

/// Strips `userinfo@`, `?query`, and `#fragment` from a URL string without panicking on
/// non-ASCII boundaries or malformed inputs.
#[must_use]
pub fn redact_url(raw: &str) -> String {
    let without_frag = raw.split('#').next().unwrap_or(raw);
    let without_query = without_frag.split('?').next().unwrap_or(without_frag);
    let Some((scheme, rest)) = without_query.split_once("://") else {
        return without_query.to_string();
    };
    let (authority, path) = match rest.find('/') {
        Some(idx) => rest.split_at_checked(idx).unwrap_or((rest, "")),
        None => (rest, ""),
    };
    let host_part = match authority.rsplit_once('@') {
        Some((_, after)) => after,
        None => authority,
    };
    format!("{scheme}://{host_part}{path}")
}

/// Escapes every Unicode control character (`c.is_control()`) via `char::escape_default` to
/// prevent terminal escape or newline log injection.
#[must_use]
pub fn escape_controls(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        if ch.is_control() {
            let _ = write!(out, "{}", ch.escape_default());
        } else {
            out.push(ch);
        }
    }
    out
}

fn contains_secret_marker(token: &str) -> bool {
    const MARKERS: [&str; 6] = ["gsk_", "gskt1.", "ya29.", "1//", "gocspx-", "sk-"];
    let lower = token.to_ascii_lowercase();
    MARKERS.iter().any(|m| lower.contains(m))
}

fn is_url_like(token: &str) -> bool {
    let lower = token.to_ascii_lowercase();
    lower.starts_with("http://")
        || lower.starts_with("https://")
        || lower.contains('@') && lower.contains('/')
}

enum AuthTokenKind {
    None,
    RedactSelf,
    RedactSelfAndNext,
}

fn classify_auth_token(trimmed_lower: &str) -> AuthTokenKind {
    let candidate = trimmed_lower
        .strip_prefix("authorization:")
        .or_else(|| trimmed_lower.strip_prefix("authorization="))
        .unwrap_or(trimmed_lower);
    if matches!(candidate, "bearer" | "basic") {
        return AuthTokenKind::RedactSelfAndNext;
    }
    if let Some(rest) = candidate.strip_prefix("bearer") {
        return if rest == "=" || rest == ":" {
            AuthTokenKind::RedactSelfAndNext
        } else {
            AuthTokenKind::RedactSelf
        };
    }
    if let Some(rest) = candidate.strip_prefix("basic") {
        if rest == "=" || rest == ":" {
            return AuthTokenKind::RedactSelfAndNext;
        }
        if rest.starts_with('=') || rest.starts_with(':') {
            return AuthTokenKind::RedactSelf;
        }
    }
    AuthTokenKind::None
}

/// Redacts credential-like tokens, auth-header values (`Bearer <tok>`, `Basic <tok>`), URL
/// userinfo/query/fragments, and inline punctuated secrets, then escapes control characters.
#[must_use]
pub fn redact_diagnostic(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut redact_next = false;
    for tok in text.split_whitespace() {
        if !out.is_empty() {
            out.push(' ');
        }
        if redact_next {
            out.push_str("[REDACTED]");
            redact_next = false;
            continue;
        }
        let lower = tok.to_ascii_lowercase();
        let trimmed_lower = lower.trim_matches(|c: char| {
            matches!(c, '"' | '\'' | '(' | ')' | ',' | ';' | ':' | '[' | ']')
        });
        match classify_auth_token(trimmed_lower) {
            AuthTokenKind::RedactSelfAndNext => {
                out.push_str("[REDACTED]");
                redact_next = true;
                continue;
            }
            AuthTokenKind::RedactSelf => {
                out.push_str("[REDACTED]");
                continue;
            }
            AuthTokenKind::None => {}
        }
        if let Some(idx) = [lower.find("http://"), lower.find("https://")]
            .into_iter()
            .flatten()
            .min()
            && let Some((prefix, url_and_suffix)) = tok.split_at_checked(idx)
        {
            let trimmed = url_and_suffix.trim_end_matches([')', ']', '>', '"', '\'', ',', ';']);
            let (_, suffix) = url_and_suffix
                .split_at_checked(trimmed.len())
                .unwrap_or((trimmed, ""));
            let scrubbed = redact_url(trimmed);
            let prefix_lower = prefix.to_ascii_lowercase();
            let scrubbed_lower = scrubbed.to_ascii_lowercase();
            if contains_secret_marker(prefix)
                || contains_secret_query_param(&prefix_lower)
                || contains_secret_marker(&scrubbed)
                || contains_secret_query_param(&scrubbed_lower)
            {
                out.push_str("[REDACTED]");
            } else {
                out.push_str(prefix);
                out.push_str(&scrubbed);
                out.push_str(suffix);
            }
            continue;
        }
        if is_url_like(tok) {
            let after_lead = tok.trim_start_matches(['(', '[', '<', '"', '\'']);
            let lead_len = tok.len().saturating_sub(after_lead.len());
            let (lead, _) = tok.split_at_checked(lead_len).unwrap_or(("", after_lead));
            let core = after_lead.trim_end_matches([')', ']', '>', '"', '\'', ',', ';']);
            let (_, trail) = after_lead
                .split_at_checked(core.len())
                .unwrap_or((core, ""));
            let scrubbed = redact_url(&format!("https://{core}"));
            let stripped = scrubbed.strip_prefix("https://").unwrap_or(&scrubbed);
            let stripped_lower = stripped.to_ascii_lowercase();
            if contains_secret_marker(stripped) || contains_secret_query_param(&stripped_lower) {
                out.push_str("[REDACTED]");
            } else {
                out.push_str(lead);
                out.push_str(stripped);
                out.push_str(trail);
            }
            continue;
        }
        if contains_secret_marker(tok) || contains_secret_query_param(&lower) {
            out.push_str("[REDACTED]");
        } else {
            out.push_str(tok);
        }
    }
    escape_controls(&out)
}

fn contains_secret_query_param(lower: &str) -> bool {
    const KEYS: [&str; 9] = [
        "key=",
        "api_key=",
        "apikey=",
        "token=",
        "access_token=",
        "refresh_token=",
        "authorization=",
        "bearer=",
        "basic=",
    ];
    KEYS.iter().any(|k| {
        lower.starts_with(k) || lower.contains(&format!("?{k}")) || lower.contains(&format!("&{k}"))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redacts_bearer_urls_inline_secrets_and_controls() {
        assert_eq!(
            redact_diagnostic("Bearer sk-secret123 ok"),
            "[REDACTED] [REDACTED] ok"
        );
        assert_eq!(
            redact_diagnostic("Basic dXNlcjpwYXNz"),
            "[REDACTED] [REDACTED]"
        );
        assert_eq!(
            redact_diagnostic("https://user:pass@example.com/v1?key=gsk_abc#frag"),
            "https://example.com/v1"
        );
        assert_eq!(redact_diagnostic("?key=gsk_12345"), "[REDACTED]");
        assert_eq!(
            redact_diagnostic("hi\x1b[31mred\nline"),
            "hi\\u{1b}[31mred line"
        );
        assert_eq!(escape_controls("a\nb\x1bc"), "a\\nb\\u{1b}c");
    }

    #[test]
    fn redacts_wrapped_urls_and_attached_auth_tokens() {
        assert_eq!(
            redact_diagnostic("(https://user:pass@example.com/v1)"),
            "(https://example.com/v1)"
        );
        assert_eq!(
            redact_diagnostic("url=https://u:p@host/p?k=1"),
            "url=https://host/p"
        );
        assert_eq!(redact_diagnostic("Bearer=secret"), "[REDACTED]");
        assert_eq!(redact_diagnostic("Bearer:secret"), "[REDACTED]");
        assert_eq!(redact_diagnostic("BearerSecret"), "[REDACTED]");
        assert_eq!(
            redact_diagnostic("Authorization:Bearer=secret"),
            "[REDACTED]"
        );
        assert_eq!(redact_diagnostic("Basic=dXNlcjpwYXNz"), "[REDACTED]");
        assert_eq!(redact_diagnostic("basically fine"), "basically fine");
    }
}

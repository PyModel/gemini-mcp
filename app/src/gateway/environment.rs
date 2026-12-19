//! Operator-owned `.env` loader and `GATEWAY_*` environment variable parsers.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::fs;
use std::path::{Path, PathBuf};
#[cfg(unix)]
use std::sync::OnceLock;

use crate::gateway::error::GatewayFault;
use crate::gateway::generate_timeouts::GenerateTimeouts;
use crate::gateway::generic_replies::GenericReplies;
use crate::gateway::state::{StateStore, TokenPrices};
use crate::openai::thinking::DefaultThinkingLevel;

const MAX_ENV_FILE_BYTES: u64 = 64 * 1024;

/// Whether a `.env` file path must exist on disk when loading local configuration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EnvFileMode {
    Optional,
    Required,
}

/// Resolves the current user's home directory (`HOME`, falling back to `USERPROFILE` on Windows).
#[must_use]
pub fn user_home_dir() -> Option<String> {
    if let Ok(home) = std::env::var("HOME") {
        let trimmed = home.trim();
        if !trimmed.is_empty() {
            return Some(trimmed.to_string());
        }
    }
    #[cfg(windows)]
    if let Ok(profile) = std::env::var("USERPROFILE") {
        let trimmed = profile.trim();
        if !trimmed.is_empty() {
            return Some(trimmed.to_string());
        }
    }
    None
}

/// Returns the current effective Unix UID (cached once, zero `unsafe`).
/// Reads `/proc/self/status` directly on Linux (no external binary required in minimal containers)
/// and falls back to `/usr/bin/id -u` on macOS / other Unix systems.
#[cfg(unix)]
pub fn current_euid() -> Option<u32> {
    static EUID: OnceLock<Option<u32>> = OnceLock::new();
    *EUID.get_or_init(|| {
        #[cfg(target_os = "linux")]
        if let Ok(status) = fs::read_to_string("/proc/self/status") {
            for line in status.lines() {
                if let Some(rest) = line.strip_prefix("Uid:")
                    && let Some(euid) = rest.split_whitespace().nth(1)
                    && let Ok(parsed) = euid.parse::<u32>()
                {
                    return Some(parsed);
                }
            }
        }
        let out = std::process::Command::new("/usr/bin/id")
            .arg("-u")
            .output()
            .ok()?;
        if !out.status.success() {
            return None;
        }
        String::from_utf8(out.stdout)
            .ok()?
            .trim()
            .parse::<u32>()
            .ok()
    })
}

/// Environment lookup combining process environment (highest precedence) with `.env` overrides.
#[derive(Clone, Default)]
pub struct EnvSnapshot {
    dotenv: BTreeMap<String, String>,
    isolated: bool,
}

impl fmt::Debug for EnvSnapshot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let keys: Vec<&str> = self.dotenv.keys().map(String::as_str).collect();
        f.debug_struct("EnvSnapshot")
            .field("keys", &keys)
            .field("isolated", &self.isolated)
            .finish()
    }
}

impl EnvSnapshot {
    /// Builds an isolated `EnvSnapshot` from explicit key/value overrides (primarily for testing).
    #[must_use]
    pub fn from_pairs<I, K, V>(pairs: I) -> Self
    where
        I: IntoIterator<Item = (K, V)>,
        K: Into<String>,
        V: Into<String>,
    {
        let mut dotenv = BTreeMap::new();
        for (k, v) in pairs {
            dotenv.insert(k.into(), v.into());
        }
        Self {
            dotenv,
            isolated: true,
        }
    }

    /// Returns process env value if present (unless isolated), otherwise `.env` value.
    #[must_use]
    pub fn get(&self, key: &str) -> Option<String> {
        if !self.isolated
            && let Ok(val) = std::env::var(key)
        {
            return Some(val);
        }
        self.dotenv.get(key).cloned()
    }
}

/// Loads an optional operator-owned `.env` file (`GATEWAY_ENV_FILE` or `./.env`),
/// verifying no symlink ancestors, regular file, single link, owner UID, and `0600` mode.
pub fn load_local_environment() -> Result<EnvSnapshot, GatewayFault> {
    let env_file = std::env::var("GATEWAY_ENV_FILE").ok();
    let mode = if env_file.as_deref().is_some_and(|s| !s.is_empty()) {
        EnvFileMode::Required
    } else {
        EnvFileMode::Optional
    };
    let path = match env_file.filter(|s| !s.is_empty()) {
        Some(p) => resolve_abs(Path::new(&p), "UNSAFE_ENV_FILE")?,
        None => resolve_abs(Path::new(".env"), "UNSAFE_ENV_FILE")?,
    };
    load_env_file_at(&path, mode)
}

pub fn load_env_file_at(path: &Path, mode: EnvFileMode) -> Result<EnvSnapshot, GatewayFault> {
    let abs = resolve_abs(path, "UNSAFE_ENV_FILE")?;
    let clean = strip_trailing_and_cur(&abs);
    let meta = match fs::symlink_metadata(&clean) {
        Ok(meta) => meta,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            if mode == EnvFileMode::Required {
                if let Some(parent) = clean.parent() {
                    check_no_symlink_ancestors(parent, "UNSAFE_ENV_FILE")?;
                }
                return Err(GatewayFault::new("ENV_FILE_NOT_FOUND", 503));
            }
            return Ok(EnvSnapshot::default());
        }
        Err(_) => return Err(GatewayFault::new("UNSAFE_ENV_FILE", 503)),
    };
    if meta.file_type().is_symlink() {
        return Err(GatewayFault::new("UNSAFE_ENV_FILE", 503));
    }
    if let Some(parent) = clean.parent() {
        check_no_symlink_ancestors(parent, "UNSAFE_ENV_FILE")?;
    }
    if !meta.is_file() || meta.len() > MAX_ENV_FILE_BYTES {
        return Err(GatewayFault::new("UNSAFE_ENV_FILE", 503));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if meta.nlink() != 1 || (meta.mode() & 0o077) != 0 {
            return Err(GatewayFault::new("UNSAFE_ENV_FILE", 503));
        }
        let Some(uid) = current_euid() else {
            return Err(GatewayFault::new("UNSAFE_ENV_FILE", 503));
        };
        if meta.uid() != uid {
            return Err(GatewayFault::new("UNSAFE_ENV_FILE", 503));
        }
    }
    let text =
        fs::read_to_string(&clean).map_err(|_| GatewayFault::new("INVALID_ENV_FILE", 503))?;
    let pairs = parse_dotenv(&text)?;
    let mut dotenv = BTreeMap::new();
    for (k, v) in pairs {
        dotenv.insert(k, v);
    }
    Ok(EnvSnapshot {
        dotenv,
        isolated: false,
    })
}

/// Parses `.env` content matching Node `process.loadEnvFile` (preserving `#` in values).
pub fn parse_dotenv(text: &str) -> Result<Vec<(String, String)>, GatewayFault> {
    let mut out = Vec::new();
    for raw_line in text.lines() {
        let line = raw_line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let line = line.strip_prefix("export ").unwrap_or(line).trim_start();
        let Some((k, raw_v)) = line.split_once('=') else {
            continue;
        };
        let key = k.trim();
        if key.is_empty() || !key.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') {
            return Err(GatewayFault::new("INVALID_ENV_FILE", 503));
        }
        let val = raw_v.trim();
        let unquoted = ['"', '\'']
            .into_iter()
            .find_map(|q| val.strip_prefix(q)?.strip_suffix(q))
            .unwrap_or(val);
        out.push((key.to_string(), unquoted.to_string()));
    }
    Ok(out)
}

/// Resolves `dir` against `cwd`, strips trailing separators and `.` components, and checks
/// every lexical prefix (including dangling symlinks and paths before `..`) via `symlink_metadata`
/// (`A-001`). Returns the normalized absolute path.
pub fn check_no_symlink_ancestors(dir: &Path, code: &str) -> Result<PathBuf, GatewayFault> {
    use std::path::Component;

    let abs = resolve_abs(dir, code)?;
    let mut cur = PathBuf::new();
    let mut missing = false;
    for comp in abs.components() {
        match comp {
            Component::Prefix(p) => cur.push(p.as_os_str()),
            Component::RootDir => cur.push(comp.as_os_str()),
            Component::CurDir => {}
            Component::ParentDir => {
                if missing || !cur.pop() {
                    return Err(GatewayFault::new(code, 503));
                }
            }
            Component::Normal(seg) => {
                cur.push(seg);
                if missing {
                    continue;
                }
                match fs::symlink_metadata(&cur) {
                    Ok(meta) => {
                        if meta.file_type().is_symlink() {
                            return Err(GatewayFault::new(code, 503));
                        }
                    }
                    Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                        missing = true;
                    }
                    Err(_) => return Err(GatewayFault::new(code, 503)),
                }
            }
        }
    }
    Ok(cur)
}

fn resolve_abs(path: &Path, code: &str) -> Result<PathBuf, GatewayFault> {
    if path.as_os_str().is_empty() {
        return Err(GatewayFault::new(code, 503));
    }
    if path.is_absolute() {
        Ok(path.to_path_buf())
    } else {
        std::env::current_dir()
            .map(|cwd| cwd.join(path))
            .map_err(|_| GatewayFault::new(code, 503))
    }
}

fn strip_trailing_and_cur(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for comp in path.components() {
        if !matches!(comp, std::path::Component::CurDir) {
            out.push(comp.as_os_str());
        }
    }
    out
}

pub fn parse_bool_env(raw: Option<&str>, code: &str) -> Result<Option<bool>, GatewayFault> {
    match raw {
        None | Some("") => Ok(None),
        Some("1") => Ok(Some(true)),
        Some("0") => Ok(Some(false)),
        _ => Err(GatewayFault::bad_request(code)),
    }
}

pub fn parse_strict_01_env(raw: Option<&str>, code: &str) -> Result<bool, GatewayFault> {
    match raw {
        None | Some("0") => Ok(false),
        Some("1") => Ok(true),
        _ => Err(GatewayFault::bad_request(code)),
    }
}

fn parse_strict_int(raw: Option<&str>, code: &str) -> Result<Option<u64>, GatewayFault> {
    let Some(s) = raw.filter(|s| !s.is_empty()) else {
        return Ok(None);
    };
    if !s.bytes().all(|b| b.is_ascii_digit()) {
        return Err(GatewayFault::bad_request(code));
    }
    s.parse::<u64>()
        .map(Some)
        .map_err(|_| GatewayFault::bad_request(code))
}

pub fn parse_bounded_usize_env(
    raw: Option<&str>,
    default: usize,
    min: usize,
    max: usize,
    code: &str,
) -> Result<usize, GatewayFault> {
    let Some(s) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(default);
    };
    if !s.bytes().all(|b| b.is_ascii_digit()) {
        return Err(GatewayFault::bad_request(code));
    }
    let val = s
        .parse::<usize>()
        .map_err(|_| GatewayFault::bad_request(code))?;
    if !(min..=max).contains(&val) {
        return Err(GatewayFault::bad_request(code));
    }
    Ok(val)
}

pub fn parse_max_in_flight_per_account_env(env: &EnvSnapshot) -> Result<usize, GatewayFault> {
    parse_bounded_usize_env(
        env.get("GATEWAY_MAX_IN_FLIGHT_PER_ACCOUNT").as_deref(),
        crate::gateway::pool::DEFAULT_MAX_IN_FLIGHT_PER_ACCOUNT,
        1,
        64,
        "INVALID_MAX_IN_FLIGHT_PER_ACCOUNT",
    )
}

pub fn parse_max_tools_env(env: &EnvSnapshot) -> Result<usize, GatewayFault> {
    parse_bounded_usize_env(
        env.get("GATEWAY_MAX_TOOLS").as_deref(),
        prompt_tool_schema_rs::port::LIMIT_TOOLS,
        prompt_tool_schema_rs::limits::MIN_MAX_TOOLS,
        prompt_tool_schema_rs::limits::MAX_MAX_TOOLS,
        "INVALID_MAX_TOOLS",
    )
}

pub fn parse_max_tool_declaration_bytes_env(env: &EnvSnapshot) -> Result<usize, GatewayFault> {
    parse_bounded_usize_env(
        env.get("GATEWAY_MAX_TOOL_DECLARATION_BYTES").as_deref(),
        prompt_tool_schema_rs::port::LIMIT_DECLARATION_BYTES,
        prompt_tool_schema_rs::limits::MIN_TOOL_DECLARATION_BYTES,
        prompt_tool_schema_rs::limits::MAX_TOOL_DECLARATION_BYTES,
        "INVALID_MAX_TOOL_DECLARATION_BYTES",
    )
}

pub fn prompt_tool_limits_from_env(
    env: &EnvSnapshot,
) -> Result<prompt_tool_schema_rs::PromptToolLimits, GatewayFault> {
    let max_tools = parse_max_tools_env(env)?;
    let max_bytes = parse_max_tool_declaration_bytes_env(env)?;
    prompt_tool_schema_rs::PromptToolLimits::new(max_tools, max_bytes)
        .map_err(|e| GatewayFault::new(e.code, e.status))
}

pub fn parse_native_search_max_prompt_bytes_env(env: &EnvSnapshot) -> Result<usize, GatewayFault> {
    parse_bounded_usize_env(
        env.get("GATEWAY_NATIVE_SEARCH_MAX_PROMPT_BYTES").as_deref(),
        16 * 1024,
        16 * 1024,
        4 * 1024 * 1024,
        "INVALID_NATIVE_SEARCH_MAX_PROMPT_BYTES",
    )
}

pub fn parse_terminal_generation_failed_env(env: &EnvSnapshot) -> Result<bool, GatewayFault> {
    parse_strict_01_env(
        env.get("GATEWAY_TERMINAL_GENERATION_FAILED").as_deref(),
        "INVALID_TERMINAL_GENERATION_FAILED",
    )
}

pub fn parse_queue_wait_ms_env(raw: Option<&str>) -> Result<Option<u64>, GatewayFault> {
    let Some(n) = parse_strict_int(raw, "INVALID_QUEUE_WAIT_MS")? else {
        return Ok(None);
    };
    if n != 0 && !(100..=90_000).contains(&n) {
        return Err(GatewayFault::bad_request("INVALID_QUEUE_WAIT_MS"));
    }
    Ok(Some(n))
}

pub fn parse_queue_max_pending_env(raw: Option<&str>) -> Result<Option<u64>, GatewayFault> {
    let Some(n) = parse_strict_int(raw, "INVALID_QUEUE_MAX_PENDING")? else {
        return Ok(None);
    };
    if !(1..=32).contains(&n) {
        return Err(GatewayFault::bad_request("INVALID_QUEUE_MAX_PENDING"));
    }
    Ok(Some(n))
}

/// Parses `GATEWAY_MAX_CONCURRENT_PER_SESSION` (`0` = off, `1..=64` active slots per session).
pub fn parse_max_concurrent_per_session_env(
    raw: Option<&str>,
) -> Result<Option<u64>, GatewayFault> {
    let Some(n) = parse_strict_int(raw, "INVALID_MAX_CONCURRENT_PER_SESSION")? else {
        return Ok(None);
    };
    if n > 64 {
        return Err(GatewayFault::bad_request(
            "INVALID_MAX_CONCURRENT_PER_SESSION",
        ));
    }
    Ok(Some(n))
}

pub fn parse_downgrade_backoff_retries_env(raw: Option<&str>) -> Result<Option<u64>, GatewayFault> {
    let Some(n) = parse_strict_int(raw, "INVALID_DOWNGRADE_BACKOFF_RETRIES")? else {
        return Ok(None);
    };
    if n > 2 {
        return Err(GatewayFault::bad_request(
            "INVALID_DOWNGRADE_BACKOFF_RETRIES",
        ));
    }
    Ok(Some(n))
}

/// Parses `GATEWAY_HTTP2_PING_INTERVAL_MS` (`0` disables PING; `1000..=300000` ms).
pub fn parse_http2_ping_interval_ms(
    env: &EnvSnapshot,
) -> Result<Option<std::time::Duration>, GatewayFault> {
    let Some(raw) = env.get("GATEWAY_HTTP2_PING_INTERVAL_MS") else {
        return Ok(None);
    };
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    let Ok(ms) = trimmed.parse::<u64>() else {
        return Err(GatewayFault::new("INVALID_HTTP2_PING_INTERVAL", 500));
    };
    if ms == 0 {
        return Ok(Some(std::time::Duration::ZERO));
    }
    if (1_000..=300_000).contains(&ms) {
        return Ok(Some(std::time::Duration::from_millis(ms)));
    }
    Err(GatewayFault::new("INVALID_HTTP2_PING_INTERVAL", 500))
}

/// Parses `GATEWAY_DEFAULT_THINKING_LEVEL` (`auto`, `off`, `low`, `medium` or `high`).
pub fn parse_default_thinking_level_env(
    raw: Option<&str>,
) -> Result<Option<DefaultThinkingLevel>, GatewayFault> {
    match raw.filter(|s| !s.is_empty()) {
        None => Ok(None),
        Some(s) => DefaultThinkingLevel::parse(s)
            .map(Some)
            .ok_or_else(|| GatewayFault::bad_request("INVALID_DEFAULT_THINKING_LEVEL")),
    }
}

/// Loads the `GATEWAY_*` defaults for settings that `state.json` does not set itself, and the
/// `GATEWAY_TOKEN_PRICES`, `GATEWAY_GENERATE_TIMEOUTS` and `GATEWAY_FAILURE_REPLIES` tables,
/// whose bad entries are logged by index and ignored.
pub fn apply_settings_env_defaults(
    store: &mut StateStore,
    env: &EnvSnapshot,
) -> Result<(), GatewayFault> {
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
    store.max_concurrent_per_session_default = parse_max_concurrent_per_session_env(
        env.get("GATEWAY_MAX_CONCURRENT_PER_SESSION").as_deref(),
    )?;
    store.downgrade_backoff_retries_default = parse_downgrade_backoff_retries_env(
        env.get("GATEWAY_DOWNGRADE_BACKOFF_RETRIES").as_deref(),
    )?;
    store.default_thinking_level_default =
        parse_default_thinking_level_env(env.get("GATEWAY_DEFAULT_THINKING_LEVEL").as_deref())?;
    store.extended_thinking_default = parse_bool_env(
        env.get("GATEWAY_EXTENDED_THINKING").as_deref(),
        "INVALID_EXTENDED_THINKING",
    )?;
    let _ = prompt_tool_limits_from_env(env)?;
    let _ = parse_native_search_max_prompt_bytes_env(env)?;
    let _ = parse_terminal_generation_failed_env(env)?;
    store.runtime_token_prices = TokenPrices::from_env(env);
    store.runtime_generate_timeouts = GenerateTimeouts::from_env(env);
    store.runtime_generic_replies = GenericReplies::from_env(env);
    Ok(())
}

/// Account ID syntax accepted in routing allowlists: 1 to 128 ASCII letters, digits, `_` or `-`.
#[must_use]
pub fn is_valid_account_id(id: &str) -> bool {
    (1..=128).contains(&id.len())
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

/// Parses the `GATEWAY_ROUTING_ACCOUNT_IDS` JSON array allowlist.
pub fn parse_routing_account_ids(
    raw: Option<&str>,
) -> Result<Option<BTreeSet<String>>, GatewayFault> {
    const MAX_RAW_BYTES: usize = 16 * 1024;
    const MAX_IDS: usize = 128;
    let Some(raw) = raw else {
        return Ok(None);
    };
    if raw.len() > MAX_RAW_BYTES {
        return Err(GatewayFault::bad_request("INVALID_ROUTING_ACCOUNT_IDS"));
    }
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(GatewayFault::bad_request("INVALID_ROUTING_ACCOUNT_IDS"));
    }
    let parsed: serde_json::Value = serde_json::from_str(trimmed)
        .map_err(|_| GatewayFault::bad_request("INVALID_ROUTING_ACCOUNT_IDS"))?;
    let Some(arr) = parsed.as_array() else {
        return Err(GatewayFault::bad_request("INVALID_ROUTING_ACCOUNT_IDS"));
    };
    if arr.len() > MAX_IDS {
        return Err(GatewayFault::bad_request("INVALID_ROUTING_ACCOUNT_IDS"));
    }
    let mut set = BTreeSet::new();
    for item in arr {
        let Some(id) = item.as_str().filter(|s| is_valid_account_id(s)) else {
            return Err(GatewayFault::bad_request("INVALID_ROUTING_ACCOUNT_IDS"));
        };
        if !set.insert(id.to_string()) {
            return Err(GatewayFault::bad_request("INVALID_ROUTING_ACCOUNT_IDS"));
        }
    }
    Ok(Some(set))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_gateway_env_controls_and_preserves_hash_in_values() {
        let pairs = parse_dotenv("GATEWAY_ADMIN_PASSWORD=abc#123456789\n# comment\n").unwrap();
        assert_eq!(
            pairs,
            vec![("GATEWAY_ADMIN_PASSWORD".into(), "abc#123456789".into())]
        );
        let quoted = parse_dotenv("A=\"é x\"\nB='q'\nC=\"\nD=\"'\nE=''\n").unwrap();
        let values: Vec<&str> = quoted.iter().map(|(_, v)| v.as_str()).collect();
        assert_eq!(values, ["é x", "q", "\"", "\"'", ""]);
        assert!(!parse_strict_01_env(None, "ERR").unwrap());
        assert!(!parse_strict_01_env(Some("0"), "ERR").unwrap());
        assert_eq!(parse_bool_env(Some("1"), "ERR").unwrap(), Some(true));
        assert_eq!(parse_bool_env(Some("0"), "ERR").unwrap(), Some(false));
        assert_eq!(parse_bool_env(Some(""), "ERR").unwrap(), None);
        assert!(parse_bool_env(Some("yes"), "ERR").is_err());
        assert!(parse_strict_01_env(Some("invalid"), "ERR").is_err());
        assert_eq!(parse_queue_wait_ms_env(Some("500")).unwrap(), Some(500));
        assert!(parse_queue_wait_ms_env(Some("50")).is_err());
        assert_eq!(
            parse_routing_account_ids(Some("[]")).unwrap(),
            Some(BTreeSet::new())
        );
        assert_eq!(parse_default_thinking_level_env(None).unwrap(), None);
        assert_eq!(parse_default_thinking_level_env(Some("")).unwrap(), None);
        assert_eq!(
            parse_default_thinking_level_env(Some("low")).unwrap(),
            Some(DefaultThinkingLevel::Low)
        );
        assert_eq!(
            parse_default_thinking_level_env(Some("max"))
                .unwrap_err()
                .code,
            "INVALID_DEFAULT_THINKING_LEVEL"
        );
        assert_eq!(
            parse_max_in_flight_per_account_env(&EnvSnapshot::from_pairs(std::iter::empty::<(
                &str,
                &str
            )>()))
            .unwrap(),
            6
        );
        assert_eq!(
            parse_max_in_flight_per_account_env(&EnvSnapshot::from_pairs([(
                "GATEWAY_MAX_IN_FLIGHT_PER_ACCOUNT",
                "4"
            )]))
            .unwrap(),
            4
        );
        assert_eq!(
            parse_max_in_flight_per_account_env(&EnvSnapshot::from_pairs([(
                "GATEWAY_MAX_IN_FLIGHT_PER_ACCOUNT",
                "0"
            )]))
            .unwrap_err()
            .code,
            "INVALID_MAX_IN_FLIGHT_PER_ACCOUNT"
        );
        assert_eq!(
            parse_max_in_flight_per_account_env(&EnvSnapshot::from_pairs([(
                "GATEWAY_MAX_IN_FLIGHT_PER_ACCOUNT",
                "65"
            )]))
            .unwrap_err()
            .code,
            "INVALID_MAX_IN_FLIGHT_PER_ACCOUNT"
        );
    }
}

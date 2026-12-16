//! Zero-mutation single-session client launcher (`gemini-gateway launch <client>`) (`G-12`).
//!
//! Spawns `claude`, `codex`, `opencode`, or `pi` with scoped child-process environment
//! variables pointing at the local Gemini-mcp gateway without editing any global dotfiles.

use std::process::Command;

use crate::cli::CliOutcome;
use crate::gateway::environment::EnvSnapshot;
use crate::gateway::error::GatewayFault;
use crate::gateway::state::{OpenMode, StateStore};

/// Supported CLI clients for `gemini-gateway launch`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LaunchClient {
    Claude,
    Codex,
    OpenCode,
    Pi,
}

impl LaunchClient {
    #[must_use]
    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "claude" | "claude-code" => Some(Self::Claude),
            "codex" => Some(Self::Codex),
            "opencode" => Some(Self::OpenCode),
            "pi" => Some(Self::Pi),
            _ => None,
        }
    }

    #[must_use]
    pub const fn binary_name(self) -> &'static str {
        match self {
            Self::Claude => "claude",
            Self::Codex => "codex",
            Self::OpenCode => "opencode",
            Self::Pi => "pi",
        }
    }
}

/// Computes the exact scoped child environment variables for launching `client` against `origin`
/// without mutating any user config files (`G-12`).
#[must_use]
pub fn build_launch_env(
    client: LaunchClient,
    origin: &str,
    api_key: Option<&str>,
    model: Option<&str>,
) -> Vec<(String, String)> {
    let clean = origin.trim_end_matches('/');
    let mut vars = vec![("GEMINI_GATEWAY_URL".to_string(), clean.to_string())];
    if let Some(k) = api_key.filter(|s| !s.trim().is_empty()) {
        vars.push(("GEMINI_GATEWAY_API_KEY".into(), k.to_string()));
    }
    match client {
        LaunchClient::Claude => {
            vars.push(("ANTHROPIC_BASE_URL".into(), clean.to_string()));
            if let Some(k) = api_key.filter(|s| !s.trim().is_empty()) {
                vars.push(("ANTHROPIC_AUTH_TOKEN".into(), k.to_string()));
                vars.push(("ANTHROPIC_API_KEY".into(), k.to_string()));
            }
            vars.push((
                "ANTHROPIC_MODEL".into(),
                model.unwrap_or("gemini-neon").to_string(),
            ));
        }
        LaunchClient::Codex => {
            vars.push(("OPENAI_BASE_URL".into(), format!("{clean}/v1")));
            if let Some(k) = api_key.filter(|s| !s.trim().is_empty()) {
                vars.push(("OPENAI_API_KEY".into(), k.to_string()));
            }
            if let Some(m) = model.filter(|s| !s.trim().is_empty()) {
                vars.push(("OPENAI_MODEL".into(), m.to_string()));
            }
        }
        LaunchClient::OpenCode | LaunchClient::Pi => {
            vars.push(("OPENAI_BASE_URL".into(), format!("{clean}/v1")));
            if let Some(k) = api_key.filter(|s| !s.trim().is_empty()) {
                vars.push(("OPENAI_API_KEY".into(), k.to_string()));
            }
        }
    }
    vars
}

/// Executes `gemini-gateway launch <client> [--model MODEL] [--url ORIGIN] [--key KEY] [-- <args...>]`.
pub fn run_launch_cmd(
    args: &[String],
    env: &EnvSnapshot,
    data_dir: &std::path::Path,
) -> Result<CliOutcome, GatewayFault> {
    let Some((raw_client, rest)) = args.split_first() else {
        return Err(GatewayFault::bad_request("LAUNCH_CLIENT_REQUIRED"));
    };
    let client = LaunchClient::parse(raw_client)
        .ok_or_else(|| GatewayFault::bad_request("UNSUPPORTED_LAUNCH_CLIENT"))?;

    let mut model: Option<String> = None;
    let mut origin = env
        .get("GEMINI_GATEWAY_URL")
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| {
            let port = StateStore::open(data_dir, None, OpenMode::OpenExisting)
                .ok()
                .map_or(47821, |s| s.settings().port);
            format!("http://127.0.0.1:{port}")
        });
    let mut api_key = env
        .get("GEMINI_GATEWAY_API_KEY")
        .filter(|s| !s.trim().is_empty());
    let mut passthrough: Vec<String> = Vec::new();

    let mut remaining = rest;
    while let Some((arg, tail)) = remaining.split_first() {
        remaining = match (arg.as_str(), tail) {
            ("--", _) => {
                passthrough.extend_from_slice(tail);
                break;
            }
            ("--model" | "-m", [value, tail @ ..]) => {
                model = Some(value.clone());
                tail
            }
            ("--url", [value, tail @ ..]) => {
                origin.clone_from(value);
                tail
            }
            ("--key", [value, tail @ ..]) => {
                api_key = Some(value.clone());
                tail
            }
            (other, _) => {
                passthrough.push(other.to_string());
                tail
            }
        };
    }

    let child_env = build_launch_env(client, &origin, api_key.as_deref(), model.as_deref());
    let mut cmd = Command::new(client.binary_name());
    cmd.args(&passthrough);
    for (k, v) in child_env {
        cmd.env(k, v);
    }
    let status = cmd
        .status()
        .map_err(|_| GatewayFault::new("LAUNCH_BINARY_NOT_FOUND", 404))?;
    Ok(if status.success() {
        CliOutcome::ExitOk
    } else {
        CliOutcome::ExitFailed
    })
}

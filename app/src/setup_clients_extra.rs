//! Extended client auto-configuration (`G-10`): Codex (`~/.codex/config.toml`),
//! Claude Code (`~/.claude/settings.json` + `~/.claude.json`), Cursor (`~/.cursor/mcp.json`),
//! Gemini relay subagent pack (`--relay`), Open Code Review (`~/.opencodereview/config.json`,
//! `--ocr`), and clean `--remove` rollback across all clients.

use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};

use serde_json::{Map, Value, json};

use crate::gateway::environment::{EnvSnapshot, check_no_symlink_ancestors};
use crate::gateway::error::GatewayFault;
use crate::gateway::state::{OpenMode, StateStore, random_hex};
use crate::setup_clients::{SetupOptions, apply_setup_clients};

const CODEX_BEGIN_MARKER: &str = "# BEGIN GEMINI-MCP";
const CODEX_END_MARKER: &str = "# END GEMINI-MCP";
/// OCR provider name; `--remove` deletes only this entry and the default it set.
const OCR_PROVIDER: &str = "gemini-mcp";
/// Neon at high effort: the `-high` alias carries the default thinking level (`G-11`).
const OCR_MODEL: &str = "gemini-neon-high";
/// Long reviews at high effort outlast OCR's default request timeout.
const OCR_TIMEOUT_SECS: u64 = 900;
const RELAY_AGENT_MD: &str = r"---
name: gemini-relay
description: Delegate heavy reasoning, large-context synthesis, or web search to the local Gemini-mcp gateway via ask_gemini and async gemini_task_* tools.
---

Use the `gemini-mcp` MCP server tools:
- `ask_gemini` for fast synchronous answers (`gemini-neon`, `gemini-carbon`, `gemini-hydrogen`).
- `gemini_search` for Google Search grounded lookups.
- `gemini_task_start` / `gemini_task_status` / `gemini_task_cancel` for long-running Deep Think tasks that may exceed standard tool call timeouts.
";

/// Mode for `setup_clients_extra` operations.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClientSyncAction {
    Install,
    Remove,
}

/// Selected extra clients for `gemini-gateway setup-clients`.
#[derive(Debug, Clone)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "each flag selects one independent client configuration to write"
)]
pub struct ExtraSetupRequest {
    pub action: ClientSyncAction,
    pub codex: bool,
    pub claude: bool,
    pub cursor: bool,
    pub relay: bool,
    pub ocr: bool,
    pub pi: bool,
    pub opencode: bool,
    pub use_env_ref: bool,
    pub origin: String,
    pub api_key: Option<String>,
    pub home_dir: PathBuf,
}

/// Parses `gemini-gateway setup-clients [--pi] [--opencode] [--codex] [--claude] [--cursor] [--relay] [--ocr] [--all] [--remove] [--use-env-ref] [--url ORIGIN] [--key KEY]`
/// and updates or cleans up the target client configuration files atomically (`G-10`).
pub fn run_setup_clients(
    args: &[String],
    env: &EnvSnapshot,
    data_dir: PathBuf,
    admin_pw: Option<String>,
) -> Result<Value, GatewayFault> {
    let mut pi = false;
    let mut opencode = false;
    let mut codex = false;
    let mut claude = false;
    let mut cursor = false;
    let mut relay = false;
    let mut ocr = false;
    let mut remove_mode = false;
    let mut use_env_ref = false;
    let state_settings = StateStore::open(&data_dir, admin_pw.as_deref(), OpenMode::OpenExisting)
        .ok()
        .map(|s| s.settings());
    let mut origin = env
        .get("GEMINI_GATEWAY_URL")
        .or_else(|| env.get("GATEWAY_PUBLIC_ORIGIN"))
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| {
            let host = env
                .get("GATEWAY_HOST")
                .filter(|s| !s.trim().is_empty())
                .or_else(|| state_settings.as_ref().map(|s| s.host.clone()))
                .unwrap_or_else(|| "127.0.0.1".into());
            let url_host = if host.trim() == "::1" {
                "[::1]"
            } else {
                "127.0.0.1"
            };
            let port = env
                .get("PORT")
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| {
                    state_settings
                        .as_ref()
                        .map_or(47821, |s| s.port)
                        .to_string()
                });
            format!("http://{url_host}:{port}")
        });
    let mut api_key = env
        .get("GEMINI_GATEWAY_API_KEY")
        .filter(|s| !s.trim().is_empty());

    let mut rest = args;
    while let Some((flag, tail)) = rest.split_first() {
        rest = match (flag.as_str(), tail) {
            ("--pi", _) => {
                pi = true;
                tail
            }
            ("--opencode", _) => {
                opencode = true;
                tail
            }
            ("--codex", _) => {
                codex = true;
                tail
            }
            ("--claude", _) => {
                claude = true;
                tail
            }
            ("--cursor", _) => {
                cursor = true;
                tail
            }
            ("--relay", _) => {
                relay = true;
                tail
            }
            ("--ocr", _) => {
                ocr = true;
                tail
            }
            ("--remove", _) => {
                remove_mode = true;
                tail
            }
            ("--all", _) => {
                pi = true;
                opencode = true;
                codex = true;
                claude = true;
                cursor = true;
                ocr = true;
                tail
            }
            ("--use-env-ref", _) => {
                use_env_ref = true;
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
            _ => return Err(GatewayFault::bad_request("UNSUPPORTED_ARGUMENT")),
        };
    }
    if !pi && !opencode && !codex && !claude && !cursor && !relay && !ocr {
        pi = true;
        opencode = true;
    }
    let home = crate::gateway::environment::user_home_dir()
        .map(PathBuf::from)
        .ok_or_else(|| GatewayFault::bad_request("HOME_DIRECTORY_REQUIRED"))?;
    if remove_mode {
        return apply_extra_client_setup(&ExtraSetupRequest {
            action: ClientSyncAction::Remove,
            codex,
            claude,
            cursor,
            relay,
            ocr,
            pi,
            opencode,
            use_env_ref,
            origin,
            api_key,
            home_dir: home,
        });
    }
    let mut base_out = if pi || opencode {
        apply_setup_clients(&SetupOptions {
            configure_pi: pi,
            configure_opencode: opencode,
            use_env_ref,
            origin: origin.clone(),
            api_key: api_key.clone(),
            home_dir: home.clone(),
            data_dir,
            admin_pw,
        })?
    } else {
        json!({ "ok": true, "origin": origin })
    };
    if codex || claude || cursor || relay || ocr {
        let extra = apply_extra_client_setup(&ExtraSetupRequest {
            action: ClientSyncAction::Install,
            codex,
            claude,
            cursor,
            relay,
            ocr,
            pi: false,
            opencode: false,
            use_env_ref,
            origin,
            api_key,
            home_dir: home,
        })?;
        if let Some(obj) = base_out.as_object_mut() {
            obj.insert("extra".into(), extra);
        }
    }
    Ok(base_out)
}

/// Applies non-destructive install or surgical `--remove` updates across selected clients (`G-10`).
pub fn apply_extra_client_setup(req: &ExtraSetupRequest) -> Result<Value, GatewayFault> {
    let origin = req.origin.trim_end_matches('/');
    let mut updated: Vec<String> = Vec::new();
    let mut removed: Vec<String> = Vec::new();

    match req.action {
        ClientSyncAction::Install => {
            if req.codex {
                let p = install_codex(
                    &req.home_dir,
                    origin,
                    req.api_key.as_deref(),
                    req.use_env_ref,
                )?;
                updated.push(p.display().to_string());
            }
            if req.claude {
                let paths = install_claude(
                    &req.home_dir,
                    origin,
                    req.api_key.as_deref(),
                    req.use_env_ref,
                )?;
                updated.extend(paths.into_iter().map(|p| p.display().to_string()));
            }
            if req.cursor {
                let p = install_cursor(
                    &req.home_dir,
                    origin,
                    req.api_key.as_deref(),
                    req.use_env_ref,
                )?;
                updated.push(p.display().to_string());
            }
            if req.relay {
                let paths = install_relay_agents(&req.home_dir)?;
                updated.extend(paths.into_iter().map(|p| p.display().to_string()));
            }
            if req.ocr {
                let p = install_ocr(
                    &req.home_dir,
                    origin,
                    req.api_key.as_deref(),
                    req.use_env_ref,
                )?;
                updated.push(p.display().to_string());
            }
        }
        ClientSyncAction::Remove => {
            if req.codex
                && let Some(p) = remove_codex(&req.home_dir)?
            {
                removed.push(p.display().to_string());
            }
            if req.claude {
                removed.extend(
                    remove_claude(&req.home_dir)?
                        .into_iter()
                        .map(|p| p.display().to_string()),
                );
            }
            if req.cursor
                && let Some(p) = remove_cursor(&req.home_dir)?
            {
                removed.push(p.display().to_string());
            }
            if req.relay {
                removed.extend(
                    remove_relay_agents(&req.home_dir)?
                        .into_iter()
                        .map(|p| p.display().to_string()),
                );
            }
            if req.pi {
                removed.extend(
                    remove_pi(&req.home_dir)?
                        .into_iter()
                        .map(|p| p.display().to_string()),
                );
            }
            if req.opencode
                && let Some(p) = remove_opencode(&req.home_dir)?
            {
                removed.push(p.display().to_string());
            }
            if req.ocr
                && let Some(p) = remove_ocr(&req.home_dir)?
            {
                removed.push(p.display().to_string());
            }
        }
    }

    Ok(json!({
        "action": match req.action {
            ClientSyncAction::Install => "install",
            ClientSyncAction::Remove => "remove",
        },
        "updatedFiles": updated,
        "removedFromFiles": removed,
    }))
}

fn ensure_safe_parent(path: &Path) -> Result<(), GatewayFault> {
    if let Some(parent) = path.parent() {
        let clean = check_no_symlink_ancestors(parent, "UNSAFE_CLIENT_PATH")?;
        if !clean.exists() {
            fs::create_dir_all(&clean)
                .map_err(|_| GatewayFault::new("CLIENT_WRITE_FAILED", 500))?;
        }
    }
    if let Ok(meta) = fs::symlink_metadata(path)
        && (meta.file_type().is_symlink() || !meta.is_file())
    {
        return Err(GatewayFault::new("UNSAFE_CLIENT_PATH", 400));
    }
    Ok(())
}

fn atomic_write_text(path: &Path, content: &str, private: bool) -> Result<(), GatewayFault> {
    ensure_safe_parent(path)?;
    let parent = path
        .parent()
        .ok_or_else(|| GatewayFault::new("UNSAFE_CLIENT_PATH", 400))?;
    let name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("config");
    let tmp = parent.join(format!(".{name}.{}.tmp", random_hex(6)));
    let mut opts = OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(if private { 0o600 } else { 0o644 });
    }
    #[cfg(not(unix))]
    let _ = private;
    let mut f = opts
        .open(&tmp)
        .map_err(|_| GatewayFault::new("CLIENT_WRITE_FAILED", 500))?;
    f.write_all(content.as_bytes())
        .and_then(|()| f.sync_all())
        .map_err(|_| {
            let _ = fs::remove_file(&tmp);
            GatewayFault::new("CLIENT_WRITE_FAILED", 500)
        })?;
    drop(f);
    fs::rename(&tmp, path).map_err(|_| {
        let _ = fs::remove_file(&tmp);
        GatewayFault::new("CLIENT_WRITE_FAILED", 500)
    })
}

fn read_json_map(path: &Path) -> Result<Map<String, Value>, GatewayFault> {
    if !path.exists() {
        return Ok(Map::new());
    }
    ensure_safe_parent(path)?;
    let text =
        fs::read_to_string(path).map_err(|_| GatewayFault::new("CLIENT_READ_FAILED", 500))?;
    if text.trim().is_empty() {
        return Ok(Map::new());
    }
    let val: Value = serde_json::from_str(&text)
        .map_err(|_| GatewayFault::bad_request("INVALID_CLIENT_JSON"))?;
    val.as_object()
        .cloned()
        .ok_or_else(|| GatewayFault::bad_request("INVALID_CLIENT_JSON"))
}

fn strip_marker_block(text: &str) -> String {
    let mut out = Vec::new();
    let mut skipping = false;
    for line in text.lines() {
        if line.trim() == CODEX_BEGIN_MARKER {
            skipping = true;
            continue;
        }
        if skipping {
            if line.trim() == CODEX_END_MARKER {
                skipping = false;
            }
            continue;
        }
        out.push(line);
    }
    let mut joined = out.join("\n");
    while joined.ends_with("\n\n\n") {
        joined.pop();
    }
    if !joined.is_empty() && !joined.ends_with('\n') {
        joined.push('\n');
    }
    joined
}

fn install_codex(
    home: &Path,
    origin: &str,
    api_key: Option<&str>,
    use_env_ref: bool,
) -> Result<PathBuf, GatewayFault> {
    let path = home.join(".codex").join("config.toml");
    let existing = if path.exists() {
        ensure_safe_parent(&path)?;
        fs::read_to_string(&path).map_err(|_| GatewayFault::new("CLIENT_READ_FAILED", 500))?
    } else {
        String::new()
    };
    let clean = strip_marker_block(&existing);
    let q_v1 = serde_json::to_string(&format!("{origin}/v1"))
        .map_err(|_| GatewayFault::bad_request("INVALID_ORIGIN"))?;
    let q_mcp = serde_json::to_string(&format!("{origin}/mcp"))
        .map_err(|_| GatewayFault::bad_request("INVALID_ORIGIN"))?;
    let bearer_header = if use_env_ref || api_key.is_none() {
        "env_http_headers = { Authorization = \"GEMINI_GATEWAY_BEARER\" }".to_string()
    } else {
        let q_auth = serde_json::to_string(&format!("Bearer {}", api_key.unwrap_or_default()))
            .map_err(|_| GatewayFault::bad_request("INVALID_API_KEY"))?;
        format!("http_headers = {{ Authorization = {q_auth} }}")
    };
    let block = format!(
        "{CODEX_BEGIN_MARKER}\n\
[model_providers.gemini_mcp]\n\
name = \"Gemini-mcp (local Rust)\"\n\
base_url = {q_v1}\n\
env_key = \"GEMINI_GATEWAY_API_KEY\"\n\
wire_api = \"responses\"\n\n\
[mcp_servers.gemini_mcp]\n\
url = {q_mcp}\n\
{bearer_header}\n\
{CODEX_END_MARKER}\n"
    );
    let next = if clean.trim().is_empty() {
        block
    } else {
        format!("{}\n{block}", clean.trim_end())
    };
    atomic_write_text(&path, &next, !use_env_ref && api_key.is_some())?;
    Ok(path)
}

fn remove_codex(home: &Path) -> Result<Option<PathBuf>, GatewayFault> {
    let path = home.join(".codex").join("config.toml");
    if !path.exists() {
        return Ok(None);
    }
    ensure_safe_parent(&path)?;
    let existing =
        fs::read_to_string(&path).map_err(|_| GatewayFault::new("CLIENT_READ_FAILED", 500))?;
    if !existing.contains(CODEX_BEGIN_MARKER) {
        return Ok(None);
    }
    let clean = strip_marker_block(&existing);
    atomic_write_text(&path, &clean, false)?;
    Ok(Some(path))
}

fn install_claude(
    home: &Path,
    origin: &str,
    api_key: Option<&str>,
    use_env_ref: bool,
) -> Result<Vec<PathBuf>, GatewayFault> {
    let settings_path = home.join(".claude").join("settings.json");
    let mut settings = read_json_map(&settings_path)?;
    let env_val = settings
        .entry("env".to_string())
        .or_insert_with(|| Value::Object(Map::new()));
    let env_obj = env_val
        .as_object_mut()
        .ok_or_else(|| GatewayFault::bad_request("INVALID_CLIENT_JSON"))?;
    env_obj.insert(
        "ANTHROPIC_BASE_URL".into(),
        Value::String(origin.to_string()),
    );
    let token_val = if use_env_ref || api_key.is_none() {
        "${GEMINI_GATEWAY_API_KEY}".to_string()
    } else {
        api_key.unwrap_or_default().to_string()
    };
    env_obj.insert(
        "ANTHROPIC_AUTH_TOKEN".into(),
        Value::String(token_val.clone()),
    );
    env_obj.insert(
        "ANTHROPIC_MODEL".into(),
        Value::String("gemini-neon".into()),
    );
    let settings_str = serde_json::to_string_pretty(&Value::Object(settings))
        .map_err(|_| GatewayFault::new("INTERNAL_ERROR", 500))?
        + "\n";
    atomic_write_text(
        &settings_path,
        &settings_str,
        !use_env_ref && api_key.is_some(),
    )?;

    let mcp_path = home.join(".claude.json");
    let mut mcp_doc = read_json_map(&mcp_path)?;
    let servers = mcp_doc
        .entry("mcpServers".to_string())
        .or_insert_with(|| Value::Object(Map::new()))
        .as_object_mut()
        .ok_or_else(|| GatewayFault::bad_request("INVALID_CLIENT_JSON"))?;
    servers.insert(
        "gemini-mcp".into(),
        json!({
            "type": "http",
            "url": format!("{origin}/mcp"),
            "headers": { "Authorization": format!("Bearer {token_val}") }
        }),
    );
    let mcp_str = serde_json::to_string_pretty(&Value::Object(mcp_doc))
        .map_err(|_| GatewayFault::new("INTERNAL_ERROR", 500))?
        + "\n";
    atomic_write_text(&mcp_path, &mcp_str, !use_env_ref && api_key.is_some())?;
    Ok(vec![settings_path, mcp_path])
}

fn remove_claude(home: &Path) -> Result<Vec<PathBuf>, GatewayFault> {
    let mut changed = Vec::new();
    let settings_path = home.join(".claude").join("settings.json");
    if settings_path.exists() {
        let mut doc = read_json_map(&settings_path)?;
        if let Some(env_obj) = doc.get_mut("env").and_then(Value::as_object_mut) {
            let mut touched = false;
            for k in [
                "ANTHROPIC_BASE_URL",
                "ANTHROPIC_AUTH_TOKEN",
                "ANTHROPIC_MODEL",
            ] {
                if env_obj.remove(k).is_some() {
                    touched = true;
                }
            }
            if touched {
                let txt = serde_json::to_string_pretty(&Value::Object(doc))
                    .map_err(|_| GatewayFault::new("INTERNAL_ERROR", 500))?
                    + "\n";
                atomic_write_text(&settings_path, &txt, false)?;
                changed.push(settings_path);
            }
        }
    }
    let mcp_path = home.join(".claude.json");
    if mcp_path.exists() {
        let mut doc = read_json_map(&mcp_path)?;
        if let Some(servers) = doc.get_mut("mcpServers").and_then(Value::as_object_mut)
            && servers.remove("gemini-mcp").is_some()
        {
            let txt = serde_json::to_string_pretty(&Value::Object(doc))
                .map_err(|_| GatewayFault::new("INTERNAL_ERROR", 500))?
                + "\n";
            atomic_write_text(&mcp_path, &txt, false)?;
            changed.push(mcp_path);
        }
    }
    Ok(changed)
}

fn install_cursor(
    home: &Path,
    origin: &str,
    api_key: Option<&str>,
    use_env_ref: bool,
) -> Result<PathBuf, GatewayFault> {
    let path = home.join(".cursor").join("mcp.json");
    let mut doc = read_json_map(&path)?;
    let servers = doc
        .entry("mcpServers".to_string())
        .or_insert_with(|| Value::Object(Map::new()))
        .as_object_mut()
        .ok_or_else(|| GatewayFault::bad_request("INVALID_CLIENT_JSON"))?;
    let token_val = if use_env_ref || api_key.is_none() {
        "${env:GEMINI_GATEWAY_API_KEY}".to_string()
    } else {
        api_key.unwrap_or_default().to_string()
    };
    servers.insert(
        "gemini-mcp".into(),
        json!({
            "url": format!("{origin}/mcp"),
            "headers": { "Authorization": format!("Bearer {token_val}") }
        }),
    );
    let txt = serde_json::to_string_pretty(&Value::Object(doc))
        .map_err(|_| GatewayFault::new("INTERNAL_ERROR", 500))?
        + "\n";
    atomic_write_text(&path, &txt, !use_env_ref && api_key.is_some())?;
    Ok(path)
}

fn remove_cursor(home: &Path) -> Result<Option<PathBuf>, GatewayFault> {
    let path = home.join(".cursor").join("mcp.json");
    if !path.exists() {
        return Ok(None);
    }
    let mut doc = read_json_map(&path)?;
    if let Some(servers) = doc.get_mut("mcpServers").and_then(Value::as_object_mut)
        && servers.remove("gemini-mcp").is_some()
    {
        let txt = serde_json::to_string_pretty(&Value::Object(doc))
            .map_err(|_| GatewayFault::new("INTERNAL_ERROR", 500))?
            + "\n";
        atomic_write_text(&path, &txt, false)?;
        return Ok(Some(path));
    }
    Ok(None)
}

fn install_relay_agents(home: &Path) -> Result<Vec<PathBuf>, GatewayFault> {
    let claude_agent = home.join(".claude").join("agents").join("gemini-relay.md");
    let codex_agent = home.join(".codex").join("agents").join("gemini-relay.md");
    atomic_write_text(&claude_agent, RELAY_AGENT_MD, false)?;
    atomic_write_text(&codex_agent, RELAY_AGENT_MD, false)?;
    Ok(vec![claude_agent, codex_agent])
}

fn remove_relay_agents(home: &Path) -> Result<Vec<PathBuf>, GatewayFault> {
    let mut out = Vec::new();
    for p in [
        home.join(".claude").join("agents").join("gemini-relay.md"),
        home.join(".codex").join("agents").join("gemini-relay.md"),
    ] {
        if p.exists() {
            ensure_safe_parent(&p)?;
            let _ = fs::remove_file(&p);
            out.push(p);
        }
    }
    Ok(out)
}

fn remove_pi(home: &Path) -> Result<Vec<PathBuf>, GatewayFault> {
    let mut out = Vec::new();
    let dir = home.join(".pi").join("agent");
    for (file, container) in [("models.json", "providers"), ("mcp.json", "mcpServers")] {
        let p = dir.join(file);
        if p.exists() {
            let mut doc = read_json_map(&p)?;
            if let Some(c) = doc.get_mut(container).and_then(Value::as_object_mut)
                && c.remove("gemini-mcp").is_some()
            {
                let txt = serde_json::to_string_pretty(&Value::Object(doc))
                    .map_err(|_| GatewayFault::new("INTERNAL_ERROR", 500))?
                    + "\n";
                atomic_write_text(&p, &txt, false)?;
                out.push(p);
            }
        }
    }
    Ok(out)
}

fn remove_opencode(home: &Path) -> Result<Option<PathBuf>, GatewayFault> {
    let p = home.join(".config").join("opencode").join("opencode.json");
    if !p.exists() {
        return Ok(None);
    }
    let mut doc = read_json_map(&p)?;
    let mut touched = false;
    if let Some(provs) = doc.get_mut("provider").and_then(Value::as_object_mut)
        && provs.remove("gemini-mcp").is_some()
    {
        touched = true;
    }
    if let Some(legacy_provs) = doc.get_mut("providers").and_then(Value::as_object_mut)
        && legacy_provs.remove("gemini-mcp").is_some()
    {
        touched = true;
    }
    if let Some(mcp) = doc.get_mut("mcp").and_then(Value::as_object_mut) {
        if mcp.remove("gemini-mcp").is_some() {
            touched = true;
        }
        if let Some(servers) = mcp.get_mut("servers").and_then(Value::as_object_mut)
            && servers.remove("gemini-mcp").is_some()
        {
            touched = true;
        }
    }
    if touched {
        let txt = serde_json::to_string_pretty(&Value::Object(doc))
            .map_err(|_| GatewayFault::new("INTERNAL_ERROR", 500))?
            + "\n";
        atomic_write_text(&p, &txt, false)?;
        return Ok(Some(p));
    }
    Ok(None)
}

fn ocr_config_path(home: &Path) -> PathBuf {
    home.join(".opencodereview").join("config.json")
}

/// Adds the `gemini-mcp` OCR custom provider (`OpenAI` protocol, Neon at high effort) and makes
/// it OCR's default. Keeps every other provider and any extra field of the managed entry, such as
/// a user-chosen `timeout_sec`. Without an inline key, OCR reads `GEMINI_GATEWAY_API_KEY` from
/// its environment through `api_key_cmd`.
fn install_ocr(
    home: &Path,
    origin: &str,
    api_key: Option<&str>,
    use_env_ref: bool,
) -> Result<PathBuf, GatewayFault> {
    let path = ocr_config_path(home);
    let mut doc = read_json_map(&path)?;
    let providers = doc
        .entry("custom_providers".to_string())
        .or_insert_with(|| Value::Object(Map::new()))
        .as_object_mut()
        .ok_or_else(|| GatewayFault::bad_request("INVALID_CLIENT_JSON"))?;
    let entry = providers
        .entry(OCR_PROVIDER.to_string())
        .or_insert_with(|| Value::Object(Map::new()))
        .as_object_mut()
        .ok_or_else(|| GatewayFault::bad_request("INVALID_CLIENT_JSON"))?;
    entry.insert("url".into(), Value::String(format!("{origin}/v1")));
    entry.insert("protocol".into(), Value::String("openai".into()));
    entry.insert("model".into(), Value::String(OCR_MODEL.into()));
    entry
        .entry("timeout_sec".to_string())
        .or_insert_with(|| Value::from(OCR_TIMEOUT_SECS));
    let inline_key = api_key.filter(|k| !use_env_ref && !k.trim().is_empty());
    if let Some(key) = inline_key {
        entry.remove("api_key_cmd");
        entry.insert("api_key".into(), Value::String(key.trim().to_string()));
    } else {
        entry.remove("api_key");
        entry.insert(
            "api_key_cmd".into(),
            Value::String("printenv GEMINI_GATEWAY_API_KEY".into()),
        );
    }
    doc.insert("provider".into(), Value::String(OCR_PROVIDER.into()));
    let txt = serde_json::to_string_pretty(&Value::Object(doc))
        .map_err(|_| GatewayFault::new("INTERNAL_ERROR", 500))?
        + "\n";
    // OCR keeps provider credentials in this file, so it stays private whatever the key source.
    atomic_write_text(&path, &txt, true)?;
    Ok(path)
}

/// Removes the `gemini-mcp` OCR provider, and the default provider only when it still names it.
fn remove_ocr(home: &Path) -> Result<Option<PathBuf>, GatewayFault> {
    let path = ocr_config_path(home);
    if !path.exists() {
        return Ok(None);
    }
    let mut doc = read_json_map(&path)?;
    let mut touched = false;
    if let Some(providers) = doc
        .get_mut("custom_providers")
        .and_then(Value::as_object_mut)
        && providers.remove(OCR_PROVIDER).is_some()
    {
        touched = true;
    }
    if doc.get("provider").and_then(Value::as_str) == Some(OCR_PROVIDER) {
        doc.remove("provider");
        touched = true;
    }
    if !touched {
        return Ok(None);
    }
    let txt = serde_json::to_string_pretty(&Value::Object(doc))
        .map_err(|_| GatewayFault::new("INTERNAL_ERROR", 500))?
        + "\n";
    atomic_write_text(&path, &txt, true)?;
    Ok(Some(path))
}

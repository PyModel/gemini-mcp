//! Auto-setup for Pi (`~/.pi/agent/{models,mcp,settings}.json`) and
//! `OpenCode` (`~/.config/opencode/opencode.json`) with upfront preflight validation (`A-024`),
//! non-destructive deep merging of managed properties (`A-003`), symlink rejection (`A-001`),
//! and staged atomic commits.

use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};

use serde_json::{Map, Value, json};
use url::Url;

use crate::gateway::error::GatewayFault;
use crate::gateway::state::{OpenMode, StateStore, random_hex};

/// Options for `gemini-gateway setup-clients`.
#[derive(Debug, Clone)]
pub struct SetupOptions {
    pub configure_pi: bool,
    pub configure_opencode: bool,
    pub use_env_ref: bool,
    pub origin: String,
    pub api_key: Option<String>,
    pub home_dir: PathBuf,
    pub data_dir: PathBuf,
    pub admin_pw: Option<String>,
}

struct PlannedWrite {
    path: PathBuf,
    doc: Value,
    private_mode: bool,
}

struct SetupPlan {
    pi_files: Vec<String>,
    oc_files: Vec<String>,
    planned: Vec<PlannedWrite>,
}

pub use crate::setup_clients_extra::run_setup_clients;

/// Validates origin, symlinks, and compatibility of every selected target config file without
/// mutating disk or creating caller keys (`A-003`, `A-024`).
pub fn preflight_setup_clients(opts: &SetupOptions) -> Result<String, GatewayFault> {
    let base_origin = validate_origin(&opts.origin)?;
    let _ = plan_writes(opts, &base_origin, "gsk_preflight_placeholder")?;
    Ok(base_origin)
}

/// Applies Pi and/or `OpenCode` configuration updates using an explicit home directory (testable).
/// Preflights all destination configs before creating any caller key or writing any file (`A-024`).
pub fn apply_setup_clients(opts: &SetupOptions) -> Result<Value, GatewayFault> {
    let base_origin = preflight_setup_clients(opts)?;
    let api_key = if opts.use_env_ref && !opts.configure_pi {
        String::new()
    } else {
        resolve_or_create_key(opts)?
    };
    let plan = plan_writes(opts, &base_origin, &api_key)?;
    commit_planned_writes(&opts.home_dir, &plan.planned)?;

    let oc_storage = if opts.use_env_ref {
        "env_ref"
    } else {
        "inline_0600"
    };
    let top_storage = if opts.configure_pi && opts.configure_opencode && opts.use_env_ref {
        "mixed"
    } else if opts.use_env_ref && !opts.configure_pi {
        "env_ref"
    } else {
        "inline_0600"
    };

    let mut out = Map::new();
    out.insert("url".into(), Value::String(base_origin));
    out.insert("secretStorage".into(), Value::String(top_storage.into()));

    if opts.configure_pi {
        out.insert(
            "pi".into(),
            json!({
                "configured": true,
                "secretStorage": "inline_0600",
                "files": plan.pi_files,
                "provider": "gemini-mcp",
                "defaultModel": "gemini-mcp/gemini-neon",
                "mcpServer": "gemini-mcp",
            }),
        );
    }
    if opts.configure_opencode {
        out.insert(
            "opencode".into(),
            json!({
                "configured": true,
                "secretStorage": oc_storage,
                "files": plan.oc_files,
                "provider": "gemini-mcp",
                "defaultModel": "gemini-mcp/gemini-neon",
                "mcpServer": "gemini-mcp",
            }),
        );
    }
    Ok(Value::Object(out))
}

fn validate_origin(raw: &str) -> Result<String, GatewayFault> {
    let parsed_url =
        Url::parse(raw.trim()).map_err(|_| GatewayFault::bad_request("INVALID_GATEWAY_URL"))?;
    if !matches!(parsed_url.scheme(), "http" | "https")
        || !parsed_url.username().is_empty()
        || parsed_url.password().is_some()
        || parsed_url.path() != "/"
        || parsed_url.query().is_some()
        || parsed_url.fragment().is_some()
    {
        return Err(GatewayFault::bad_request("INVALID_GATEWAY_URL"));
    }
    let host = parsed_url.host_str().unwrap_or("").to_ascii_lowercase();
    if parsed_url.scheme() == "http"
        && !matches!(host.as_str(), "127.0.0.1" | "localhost" | "[::1]")
    {
        return Err(GatewayFault::bad_request("TLS_REQUIRED"));
    }
    Ok(parsed_url.origin().ascii_serialization())
}

fn plan_writes(
    opts: &SetupOptions,
    origin: &str,
    api_key: &str,
) -> Result<SetupPlan, GatewayFault> {
    let mut planned = Vec::new();
    let mut pi_files = Vec::new();
    let mut oc_files = Vec::new();

    if opts.configure_pi {
        let writes = build_pi_writes(&opts.home_dir, origin, api_key)?;
        for w in writes {
            pi_files.push(w.path.display().to_string());
            planned.push(w);
        }
    }
    if opts.configure_opencode {
        let oc_key = if opts.use_env_ref {
            "{env:GEMINI_GATEWAY_API_KEY}"
        } else {
            api_key
        };
        let w = build_opencode_write(&opts.home_dir, origin, oc_key)?;
        oc_files.push(w.path.display().to_string());
        planned.push(w);
    }
    Ok(SetupPlan {
        pi_files,
        oc_files,
        planned,
    })
}

fn resolve_or_create_key(opts: &SetupOptions) -> Result<String, GatewayFault> {
    if let Some(ref k) = opts.api_key {
        let trimmed = k.trim();
        if !trimmed.is_empty() {
            return Ok(trimmed.to_string());
        }
    }
    let mut store = StateStore::open(
        &opts.data_dir.clone(),
        opts.admin_pw.as_deref(),
        OpenMode::CreateIfMissing,
    )?;
    if let Some(existing) = store.first_unrestricted_key_secret() {
        return Ok(existing);
    }
    if let Err(err) = store.lock() {
        if err.code == "STATE_IN_USE" {
            return Err(GatewayFault::new("STATE_IN_USE", 503).with_public_message(
                "Gateway is running and has no unrestricted API key yet. Create a key in /admin/ (or click Auto-setup Pi & OpenCode there), or pass --key gsk_...",
            ));
        }
        return Err(err);
    }
    store.reload()?;
    // Re-check after acquiring the exclusive lock in case another process created a key (`A-013`).
    if let Some(existing) = store.first_unrestricted_key_secret() {
        store.unlock();
        return Ok(existing);
    }
    let created = store.create_key("Pi & OpenCode")?;
    store.unlock();
    created
        .get("key")
        .and_then(Value::as_str)
        .map(str::to_string)
        .ok_or_else(|| GatewayFault::new("INTERNAL_ERROR", 500))
}

fn merge_model_defaults(
    entry: &mut Map<String, Value>,
    defaults: Value,
) -> Result<(), GatewayFault> {
    let Value::Object(fields) = defaults else {
        return Err(GatewayFault::new("INTERNAL_ERROR", 500));
    };
    for (key, value) in fields {
        entry.entry(key).or_insert(value);
    }
    Ok(())
}

fn build_pi_writes(
    home: &Path,
    origin: &str,
    api_key: &str,
) -> Result<Vec<PlannedWrite>, GatewayFault> {
    let pi_dir = home.join(".pi").join("agent");
    let models_path = pi_dir.join("models.json");
    let mcp_path = pi_dir.join("mcp.json");
    let settings_path = pi_dir.join("settings.json");

    ensure_no_symlink_inside_home(home, &models_path)?;
    ensure_no_symlink_inside_home(home, &mcp_path)?;
    ensure_no_symlink_inside_home(home, &settings_path)?;

    // 1. ~/.pi/agent/models.json (merge managed keys into existing gemini-mcp provider, `A-003`)
    let mut models_doc = read_json_object_or_empty(&models_path)?;
    let providers = require_object_field(&mut models_doc, "providers")?;
    let entry = require_object_field_in_map(providers, "gemini-mcp")?;
    entry
        .entry("name".to_string())
        .or_insert_with(|| Value::String("Gemini-mcp (local Rust)".into()));
    entry.insert("baseUrl".into(), Value::String(format!("{origin}/v1")));
    entry.insert("api".into(), Value::String("openai-completions".into()));
    entry.insert("apiKey".into(), Value::String(api_key.to_string()));
    let compat = require_object_field_in_map(entry, "compat")?;
    for (k, v) in [
        ("supportsStore", json!(false)),
        ("supportsDeveloperRole", json!(false)),
        ("supportsReasoningEffort", json!(true)),
        ("supportsUsageInStreaming", json!(true)),
        ("maxTokensField", json!("max_tokens")),
        ("thinkingFormat", json!("openai")),
    ] {
        compat.entry(k.to_string()).or_insert(v);
    }
    let thinking_map = json!({
        "off": "none",
        "minimal": "minimal",
        "low": "low",
        "medium": "medium",
        "high": "high",
        "xhigh": "xhigh",
        "max": "xhigh"
    });
    let managed_models = vec![
        json!({
            "id": "gemini-neon",
            "name": "Gemini Neon (Gemini-mcp Rust)",
            "reasoning": true,
            "thinkingLevelMap": thinking_map,
            "input": ["text", "image"],
            "contextWindow": 256_000,
            "maxTokens": 65_536,
            "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0 }
        }),
        json!({
            "id": "gemini-carbon",
            "name": "Gemini Carbon (Gemini-mcp Rust)",
            "reasoning": true,
            "thinkingLevelMap": thinking_map,
            "input": ["text", "image"],
            "contextWindow": 256_000,
            "maxTokens": 65_536,
            "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0 }
        }),
        json!({
            "id": "gemini-hydrogen",
            "name": "Gemini Hydrogen (Gemini-mcp Rust)",
            "reasoning": true,
            "thinkingLevelMap": thinking_map,
            "input": ["text", "image"],
            "contextWindow": 256_000,
            "maxTokens": 65_536,
            "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0 }
        }),
        json!({
            "id": "gemini-flash-lite",
            "name": "Gemini Flash Lite (Gemini-mcp Rust)",
            "reasoning": false,
            "input": ["text", "image"],
            "contextWindow": 128_000,
            "maxTokens": 32_768,
            "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0 }
        }),
    ];
    let models_arr = require_array_field_in_map(entry, "models")?;
    for managed in managed_models {
        let mid = managed
            .get("id")
            .and_then(Value::as_str)
            .ok_or_else(|| GatewayFault::new("INTERNAL_ERROR", 500))?;
        if let Some(existing) = models_arr
            .iter_mut()
            .find(|m| m.get("id").and_then(Value::as_str) == Some(mid))
        {
            if let Some(mo) = existing.as_object_mut() {
                merge_model_defaults(mo, managed)?;
            } else {
                return Err(GatewayFault::bad_request("INVALID_CONFIG"));
            }
        } else {
            models_arr.push(managed);
        }
    }

    // 2. ~/.pi/agent/mcp.json (merge managed keys into existing gemini-mcp server entry)
    let mut mcp_doc = read_json_object_or_empty(&mcp_path)?;
    let servers = require_object_field(&mut mcp_doc, "mcpServers")?;
    let srv = require_object_field_in_map(servers, "gemini-mcp")?;
    srv.insert("type".into(), Value::String("http".into()));
    srv.insert("url".into(), Value::String(format!("{origin}/mcp")));
    let headers = require_object_field_in_map(srv, "headers")?;
    headers.insert(
        "Authorization".into(),
        Value::String(format!("Bearer {api_key}")),
    );
    srv.entry("exposure".to_string())
        .or_insert_with(|| Value::String("direct".into()));
    srv.entry("timeout".to_string())
        .or_insert_with(|| json!(300));

    // 3. ~/.pi/agent/settings.json
    let mut settings_doc = read_json_object_or_empty(&settings_path)?;
    let root = settings_doc
        .as_object_mut()
        .ok_or_else(|| GatewayFault::bad_request("INVALID_CONFIG"))?;
    let list = require_array_field_in_map(root, "enabledModels")?;
    for model in [
        "gemini-mcp/gemini-neon",
        "gemini-mcp/gemini-carbon",
        "gemini-mcp/gemini-hydrogen",
        "gemini-mcp/gemini-flash-lite",
    ] {
        let val = Value::String(model.into());
        if !list.contains(&val) {
            list.push(val);
        }
    }

    Ok(vec![
        PlannedWrite {
            path: models_path,
            doc: models_doc,
            private_mode: true,
        },
        PlannedWrite {
            path: mcp_path,
            doc: mcp_doc,
            private_mode: true,
        },
        PlannedWrite {
            path: settings_path,
            doc: settings_doc,
            private_mode: false,
        },
    ])
}

fn build_opencode_write(
    home: &Path,
    origin: &str,
    api_key: &str,
) -> Result<PlannedWrite, GatewayFault> {
    let oc_path = home.join(".config").join("opencode").join("opencode.json");
    ensure_no_symlink_inside_home(home, &oc_path)?;
    let mut doc = read_json_object_or_empty(&oc_path)?;

    if let Some(root) = doc.as_object_mut() {
        root.entry("$schema")
            .or_insert_with(|| Value::String("https://opencode.ai/config.json".into()));
    }

    // 1. mcp["gemini-mcp"] (OpenCode standard schema; migrate any legacy mcp.servers["gemini-mcp"])
    let mcp_obj = require_object_field(&mut doc, "mcp")?;
    if let Some(legacy_servers) = mcp_obj.get_mut("servers").and_then(Value::as_object_mut) {
        legacy_servers.remove("gemini-mcp");
        if legacy_servers.is_empty() {
            mcp_obj.remove("servers");
        }
    }
    let srv = require_object_field_in_map(mcp_obj, "gemini-mcp")?;
    srv.insert("type".into(), Value::String("remote".into()));
    srv.insert("url".into(), Value::String(format!("{origin}/mcp")));
    let headers = require_object_field_in_map(srv, "headers")?;
    headers.insert(
        "Authorization".into(),
        Value::String(format!("Bearer {api_key}")),
    );

    // 2. provider["gemini-mcp"] (migrate any legacy providers["gemini-mcp"] and preserve custom models)
    let legacy_provider = doc
        .as_object_mut()
        .and_then(|root| {
            let removed = root
                .get_mut("providers")
                .and_then(Value::as_object_mut)
                .and_then(|m| m.remove("gemini-mcp"));
            if root
                .get("providers")
                .and_then(Value::as_object)
                .is_some_and(Map::is_empty)
            {
                root.remove("providers");
            }
            removed
        })
        .and_then(|v| match v {
            Value::Object(map) => Some(map),
            _ => None,
        });
    let providers = require_object_field(&mut doc, "provider")?;
    let prov = require_object_field_in_map(providers, "gemini-mcp")?;
    if let Some(mut old) = legacy_provider {
        if let Some(Value::Object(old_models)) = old.remove("models") {
            let dst_models = require_object_field_in_map(prov, "models")?;
            for (k, v) in old_models {
                dst_models.entry(k).or_insert(v);
            }
        }
        if let Some(old_name) = old.remove("name").filter(Value::is_string) {
            prov.entry("name".to_string()).or_insert(old_name);
        }
        if let Some(Value::Object(old_opts)) = old.remove("options") {
            let dst_opts = require_object_field_in_map(prov, "options")?;
            for (k, v) in old_opts {
                dst_opts.entry(k).or_insert(v);
            }
        }
    }
    prov.entry("name".to_string())
        .or_insert_with(|| Value::String("Gemini-mcp (local Rust)".into()));
    prov.insert(
        "npm".into(),
        Value::String("@ai-sdk/openai-compatible".into()),
    );
    let options = require_object_field_in_map(prov, "options")?;
    options.insert("baseURL".into(), Value::String(format!("{origin}/v1")));
    options.insert("apiKey".into(), Value::String(api_key.to_string()));

    let modalities = json!({
        "input": ["text", "image", "audio", "video", "pdf"],
        "output": ["text"]
    });
    let models = require_object_field_in_map(prov, "models")?;
    for (id, def) in [
        (
            "gemini-neon",
            json!({
                "name": "Gemini Neon (Gemini-mcp)",
                "modalities": modalities,
                "cost": { "input": 0, "output": 0 },
                "limit": { "context": 256_000, "output": 65_536 }
            }),
        ),
        (
            "gemini-carbon",
            json!({
                "name": "Gemini Carbon (Gemini-mcp)",
                "modalities": modalities,
                "cost": { "input": 0, "output": 0 },
                "limit": { "context": 256_000, "output": 65_536 }
            }),
        ),
        (
            "gemini-hydrogen",
            json!({
                "name": "Gemini Hydrogen (Gemini-mcp)",
                "modalities": modalities,
                "cost": { "input": 0, "output": 0 },
                "limit": { "context": 256_000, "output": 65_536 }
            }),
        ),
        (
            "gemini-flash-lite",
            json!({
                "name": "Gemini Flash Lite (Gemini-mcp)",
                "modalities": modalities,
                "cost": { "input": 0, "output": 0 },
                "limit": { "context": 128_000, "output": 32_768 }
            }),
        ),
    ] {
        let entry = require_object_field_in_map(models, id)?;
        merge_model_defaults(entry, def)?;
    }

    Ok(PlannedWrite {
        path: oc_path,
        doc,
        private_mode: true,
    })
}

fn read_json_object_or_empty(path: &Path) -> Result<Value, GatewayFault> {
    if !path.exists() {
        return Ok(Value::Object(Map::new()));
    }
    let text = fs::read_to_string(path).map_err(|_| GatewayFault::bad_request("INVALID_CONFIG"))?;
    if text.trim().is_empty() {
        return Ok(Value::Object(Map::new()));
    }
    let val: Value =
        serde_json::from_str(&text).map_err(|_| GatewayFault::bad_request("INVALID_CONFIG"))?;
    if !val.is_object() {
        return Err(GatewayFault::bad_request("INVALID_CONFIG"));
    }
    Ok(val)
}

fn require_object_field<'a>(
    doc: &'a mut Value,
    key: &str,
) -> Result<&'a mut Map<String, Value>, GatewayFault> {
    let root = doc
        .as_object_mut()
        .ok_or_else(|| GatewayFault::bad_request("INVALID_CONFIG"))?;
    require_object_field_in_map(root, key)
}

fn require_object_field_in_map<'a>(
    map: &'a mut Map<String, Value>,
    key: &str,
) -> Result<&'a mut Map<String, Value>, GatewayFault> {
    let entry = map
        .entry(key.to_string())
        .or_insert_with(|| Value::Object(Map::new()));
    entry
        .as_object_mut()
        .ok_or_else(|| GatewayFault::bad_request("INVALID_CONFIG"))
}

fn require_array_field_in_map<'a>(
    map: &'a mut Map<String, Value>,
    key: &str,
) -> Result<&'a mut Vec<Value>, GatewayFault> {
    let entry = map
        .entry(key.to_string())
        .or_insert_with(|| Value::Array(Vec::new()));
    entry
        .as_array_mut()
        .ok_or_else(|| GatewayFault::bad_request("INVALID_CONFIG"))
}

fn ensure_no_symlink_inside_home(home: &Path, target: &Path) -> Result<(), GatewayFault> {
    if home.as_os_str().is_empty() {
        return Err(GatewayFault::bad_request("UNSAFE_CONFIG_PATH"));
    }
    let rel = target
        .strip_prefix(home)
        .map_err(|_| GatewayFault::bad_request("UNSAFE_CONFIG_PATH"))?;
    let comps: Vec<_> = rel.components().collect();
    let mut cur = home.to_path_buf();
    for (idx, comp) in comps.iter().enumerate() {
        let is_leaf = idx + 1 == comps.len();
        cur.push(comp);
        match fs::symlink_metadata(&cur) {
            Ok(meta) => {
                if meta.file_type().is_symlink() {
                    return Err(GatewayFault::bad_request("UNSAFE_CONFIG_PATH"));
                }
                if is_leaf && !meta.is_file() {
                    return Err(GatewayFault::bad_request("UNSAFE_CONFIG_PATH"));
                }
                if !is_leaf && !meta.is_dir() {
                    return Err(GatewayFault::bad_request("UNSAFE_CONFIG_PATH"));
                }
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => break,
            Err(_) => return Err(GatewayFault::bad_request("UNSAFE_CONFIG_PATH")),
        }
    }
    Ok(())
}

struct FileBackup {
    path: PathBuf,
    prior: Option<(Vec<u8>, Option<u32>)>,
}

fn read_unix_mode(path: &Path) -> Option<u32> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::symlink_metadata(path)
            .ok()
            .map(|m| m.permissions().mode() & 0o777)
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        None
    }
}

fn restore_backups(backups: &[FileBackup]) {
    for bk in backups.iter().rev() {
        match &bk.prior {
            Some((bytes, mode)) => {
                if let Some(parent) = bk.path.parent() {
                    let tmp = parent.join(format!(".gemini-restore-{}.tmp", random_hex(8)));
                    let mut opts = OpenOptions::new();
                    opts.write(true).create_new(true);
                    #[cfg(unix)]
                    {
                        use std::os::unix::fs::OpenOptionsExt;
                        opts.mode(mode.unwrap_or(0o600));
                    }
                    #[cfg(not(unix))]
                    let _ = mode;
                    if let Ok(mut f) = opts.open(&tmp)
                        && f.write_all(bytes).and_then(|()| f.sync_all()).is_ok()
                    {
                        drop(f);
                        #[cfg(unix)]
                        if let Some(m) = mode {
                            use std::os::unix::fs::PermissionsExt;
                            let _ = fs::set_permissions(&tmp, fs::Permissions::from_mode(*m));
                        }
                        if fs::rename(&tmp, &bk.path).is_err() {
                            let _ = fs::remove_file(&tmp);
                        }
                    } else {
                        let _ = fs::remove_file(&tmp);
                    }
                }
            }
            None => {
                let _ = fs::remove_file(&bk.path);
            }
        }
    }
}

/// Stages all temporary files first, enforces `0600` (or preserves existing non-secret mode),
/// then renames atomically with rollback on failure (`A-013`, `A-024`).
fn commit_planned_writes(home: &Path, planned: &[PlannedWrite]) -> Result<(), GatewayFault> {
    let mut staged: Vec<(PathBuf, PathBuf)> = Vec::with_capacity(planned.len());
    for item in planned {
        ensure_no_symlink_inside_home(home, &item.path)?;
        let parent = item
            .path
            .parent()
            .ok_or_else(|| GatewayFault::new("INTERNAL_ERROR", 500))?;
        fs::create_dir_all(parent).map_err(|_| GatewayFault::new("INTERNAL_ERROR", 500))?;
        ensure_no_symlink_inside_home(home, &item.path)?;

        #[cfg(unix)]
        let desired_mode = if item.private_mode {
            0o600
        } else {
            read_unix_mode(&item.path).unwrap_or(0o644)
        };
        #[cfg(not(unix))]
        let _ = item.private_mode;
        let tmp = parent.join(format!(".gemini-setup-{}.tmp", random_hex(8)));
        let mut text = serde_json::to_string_pretty(&item.doc)
            .map_err(|_| GatewayFault::new("INTERNAL_ERROR", 500))?;
        text.push('\n');
        let mut opts = OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(desired_mode);
        }
        let write_res = opts
            .open(&tmp)
            .and_then(|mut f| f.write_all(text.as_bytes()).and_then(|()| f.sync_all()));
        #[cfg(unix)]
        let perm_ok = {
            use std::os::unix::fs::PermissionsExt;
            write_res.is_ok()
                && fs::set_permissions(&tmp, fs::Permissions::from_mode(desired_mode)).is_ok()
        };
        #[cfg(not(unix))]
        let perm_ok = write_res.is_ok();
        if !perm_ok {
            let _ = fs::remove_file(&tmp);
            for (t, _) in &staged {
                let _ = fs::remove_file(t);
            }
            return Err(GatewayFault::new("INTERNAL_ERROR", 500));
        }
        staged.push((tmp, item.path.clone()));
    }

    let mut backups: Vec<FileBackup> = Vec::with_capacity(staged.len());
    for (idx, (tmp, target)) in staged.iter().enumerate() {
        let prior = match fs::symlink_metadata(target) {
            Ok(_) => {
                if let Ok(bytes) = fs::read(target) {
                    Some((bytes, read_unix_mode(target)))
                } else {
                    for (rem_tmp, _) in staged.iter().skip(idx) {
                        let _ = fs::remove_file(rem_tmp);
                    }
                    restore_backups(&backups);
                    return Err(GatewayFault::new("INTERNAL_ERROR", 500));
                }
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => None,
            Err(_) => {
                for (rem_tmp, _) in staged.iter().skip(idx) {
                    let _ = fs::remove_file(rem_tmp);
                }
                restore_backups(&backups);
                return Err(GatewayFault::new("INTERNAL_ERROR", 500));
            }
        };
        if ensure_no_symlink_inside_home(home, target).is_err() || fs::rename(tmp, target).is_err()
        {
            for (rem_tmp, _) in staged.iter().skip(idx) {
                let _ = fs::remove_file(rem_tmp);
            }
            restore_backups(&backups);
            return Err(GatewayFault::new("INTERNAL_ERROR", 500));
        }
        backups.push(FileBackup {
            path: target.clone(),
            prior,
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::gateway::environment::EnvSnapshot;

    #[test]
    fn setup_clients_rejects_unknown_flags_and_missing_values() {
        let missing_dir = std::env::temp_dir().join(format!("gemini-setup-args-{}", random_hex(8)));
        for args in [
            &["--url"][..],
            &["--key"],
            &["--pi", "--url"],
            &["--all", "--bogus"],
        ] {
            let args: Vec<String> = args.iter().map(ToString::to_string).collect();
            let err = run_setup_clients(&args, &EnvSnapshot::default(), missing_dir.clone(), None)
                .unwrap_err();
            assert_eq!(err.code, "UNSUPPORTED_ARGUMENT", "{args:?}");
        }
        assert!(!missing_dir.exists());
    }

    #[test]
    fn setup_clients_merges_and_preserves_custom_models_and_rejects_bad_containers() {
        let base = std::env::temp_dir()
            .canonicalize()
            .unwrap_or_else(|_| std::env::temp_dir());
        let root = base.join(format!("gemini-setup-test-{}", random_hex(8)));
        let home = root.join("home");
        let data = root.join("state");
        fs::create_dir_all(home.join(".pi/agent")).unwrap();
        fs::create_dir_all(home.join(".config/opencode")).unwrap();
        fs::write(
            home.join(".pi/agent/models.json"),
            r#"{
              "providers": {
                "existing": { "baseUrl": "http://localhost:9999/v1" },
                "gemini-mcp": {
                  "customSetting": "keep-me",
                  "models": [{ "id": "custom-model", "name": "Keep Custom" }]
                }
              }
            }"#,
        )
        .unwrap();
        fs::write(
            home.join(".config/opencode/opencode.json"),
            r#"{
              "mcp": { "keep": { "type": "local", "command": ["echo"] }, "gemini-mcp": { "customHeader": true } },
              "provider": { "keep_p": {}, "gemini-mcp": { "options": { "customTimeout": 42 }, "models": { "my-custom": { "name": "My Custom" } } } }
            }"#,
        )
        .unwrap();

        let opts = SetupOptions {
            configure_pi: true,
            configure_opencode: true,
            use_env_ref: false,
            origin: "http://127.0.0.1:47821".into(),
            api_key: Some("gsk_test_setup_key_0123456789".into()),
            home_dir: home.clone(),
            data_dir: data,
            admin_pw: None,
        };
        let res = apply_setup_clients(&opts).unwrap();
        assert_eq!(res["pi"]["configured"], json!(true));
        assert_eq!(res["opencode"]["configured"], json!(true));
        // Idempotent second run preserves all custom entries (`A-003`)
        apply_setup_clients(&opts).unwrap();

        let pi_models: Value =
            serde_json::from_str(&fs::read_to_string(home.join(".pi/agent/models.json")).unwrap())
                .unwrap();
        assert_eq!(
            pi_models["providers"]["existing"]["baseUrl"],
            json!("http://localhost:9999/v1")
        );
        assert_eq!(
            pi_models["providers"]["gemini-mcp"]["customSetting"],
            json!("keep-me")
        );
        assert_eq!(
            pi_models["providers"]["gemini-mcp"]["baseUrl"],
            json!("http://127.0.0.1:47821/v1")
        );
        assert!(
            pi_models["providers"]["gemini-mcp"]["models"]
                .as_array()
                .unwrap()
                .iter()
                .any(|m| m["id"] == json!("custom-model"))
        );

        let oc: Value = serde_json::from_str(
            &fs::read_to_string(home.join(".config/opencode/opencode.json")).unwrap(),
        )
        .unwrap();
        assert_eq!(oc["mcp"]["gemini-mcp"]["customHeader"], json!(true));
        assert_eq!(
            oc["provider"]["gemini-mcp"]["options"]["customTimeout"],
            json!(42)
        );
        assert_eq!(
            oc["provider"]["gemini-mcp"]["models"]["my-custom"]["name"],
            json!("My Custom")
        );

        // A-024: malformed final config leaves earlier files untouched and creates no key
        let bad_home = root.join("home_bad");
        let bad_data = root.join("state_bad");
        fs::create_dir_all(bad_home.join(".pi/agent")).unwrap();
        fs::create_dir_all(bad_home.join(".config/opencode")).unwrap();
        fs::write(
            bad_home.join(".pi/agent/models.json"),
            r#"{"providers":{}}"#,
        )
        .unwrap();
        fs::write(
            bad_home.join(".config/opencode/opencode.json"),
            r#"{"mcp":"not-an-object"}"#,
        )
        .unwrap();
        let err = apply_setup_clients(&SetupOptions {
            configure_pi: true,
            configure_opencode: true,
            use_env_ref: false,
            origin: "http://127.0.0.1:47821".into(),
            api_key: None,
            home_dir: bad_home.clone(),
            data_dir: bad_data.clone(),
            admin_pw: None,
        })
        .unwrap_err();
        assert_eq!(err.code, "INVALID_CONFIG");
        assert_eq!(
            fs::read_to_string(bad_home.join(".pi/agent/models.json")).unwrap(),
            r#"{"providers":{}}"#
        );
        assert!(!bad_data.join("state.json").exists());

        let _ = fs::remove_dir_all(&root);
    }
}

//! Private state persistence (`~/.gemini-mcp/state.json`), Node-compatible `scrypt`
//! admin auth, SHA-256 `gsk_` API keys, atomic saves with directory fsync, and POSIX locking.

use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use rand::RngCore;
use scrypt::{Params, scrypt};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

use crate::gateway::environment::check_no_symlink_ancestors;
use crate::gateway::error::GatewayFault;
use crate::gateway::generate_timeouts::GenerateTimeouts;
use crate::gateway::generic_replies::GenericReplies;
use crate::openai::thinking::{DefaultThinkingLevel, ExtendedThinking, ThinkingPolicy};
use crate::wire::oauth::OAuthProfile;

mod fs_guard;
mod key_policy;
mod key_usage;
mod keys;
mod model_mappings;

pub use key_policy::{
    ClearableField, DAY_MS, KeyCreateRequest, KeyLimits, KeyPatch, MAX_DURATION_DAYS,
    MAX_KEY_BATCH, canonical_key_model, parse_key_create, parse_key_patch,
};
pub use key_usage::{TokenPrice, TokenPrices, TokenTally};
pub use keys::{ApiKeyRecord, KeyGrant, KeyState};
pub use model_mappings::{
    MAX_MODEL_MAPPINGS, MappedModel, ModelMapping, map_model, validate_model_alias,
    validate_model_target,
};

#[cfg(unix)]
use fs_guard::{FileIdentity, file_identity, meta_identity};
use fs_guard::{check_private_path, ensure_private_dir, verify_and_remove_stale_pid_file};

const MAX_STATE_BYTES: u64 = 4 * 1024 * 1024;
const LEGACY_DEFAULT_MAX_BODY_BYTES: u64 = 4 * 1024 * 1024;
const DEFAULT_MAX_BODY_BYTES: u64 = 128 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OpenMode {
    OpenExisting,
    CreateIfMissing,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SettingsScope {
    Full,
    Partial,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct AdminPasswordRecord {
    pub salt: String,
    pub hash: String,
}

impl fmt::Debug for AdminPasswordRecord {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AdminPasswordRecord")
            .field("salt", &"[redacted]")
            .field("hash", &"[redacted]")
            .finish()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[expect(
    clippy::struct_excessive_bools,
    reason = "mirrors the persisted state.json settings; enums would break stored files"
)]
pub struct GatewaySettings {
    #[serde(default = "default_host")]
    pub host: String,
    #[serde(default = "default_port")]
    pub port: u16,
    #[serde(default = "default_timeout_ms")]
    pub timeout_ms: u64,
    #[serde(default = "default_max_concurrent")]
    pub max_concurrent: u64,
    #[serde(default = "default_max_body_bytes")]
    pub max_body_bytes: u64,
    #[serde(default)]
    pub max_prompt_bytes: u64,
    #[serde(default = "default_max_request_images")]
    pub max_request_images: u64,
    #[serde(default)]
    pub continuation: bool,
    #[serde(default)]
    pub allow_remote_images: bool,
    #[serde(default = "default_true")]
    pub mcp_enabled: bool,
    #[serde(default)]
    pub native_youtube_enabled: bool,
    #[serde(default)]
    pub prefix_cache_enabled: bool,
    #[serde(default)]
    pub queue_wait_ms: u64,
    #[serde(default = "default_queue_max_pending")]
    pub queue_max_pending: u64,
    #[serde(default = "default_downgrade_backoff_retries")]
    pub downgrade_backoff_retries: u64,
    #[serde(default = "default_session_ttl_ms")]
    pub session_ttl_ms: u64,
    #[serde(default = "default_max_sessions")]
    pub max_sessions: u64,
    #[serde(default)]
    pub default_thinking_level: DefaultThinkingLevel,
    #[serde(default = "default_true")]
    pub extended_thinking_enabled: bool,
}

fn default_host() -> String {
    "127.0.0.1".into()
}
fn default_port() -> u16 {
    47821
}
fn default_timeout_ms() -> u64 {
    180_000
}
fn default_max_concurrent() -> u64 {
    8
}
fn default_max_body_bytes() -> u64 {
    DEFAULT_MAX_BODY_BYTES
}
fn default_max_request_images() -> u64 {
    24
}
fn default_true() -> bool {
    true
}
fn default_queue_max_pending() -> u64 {
    16
}
fn default_downgrade_backoff_retries() -> u64 {
    1
}
fn default_session_ttl_ms() -> u64 {
    3_600_000
}
fn default_max_sessions() -> u64 {
    256
}

impl Default for GatewaySettings {
    fn default() -> Self {
        Self {
            host: default_host(),
            port: default_port(),
            timeout_ms: default_timeout_ms(),
            max_concurrent: default_max_concurrent(),
            max_body_bytes: default_max_body_bytes(),
            max_prompt_bytes: 0,
            max_request_images: default_max_request_images(),
            continuation: false,
            allow_remote_images: false,
            mcp_enabled: true,
            native_youtube_enabled: false,
            prefix_cache_enabled: false,
            queue_wait_ms: 0,
            queue_max_pending: default_queue_max_pending(),
            downgrade_backoff_retries: default_downgrade_backoff_retries(),
            session_ttl_ms: default_session_ttl_ms(),
            max_sessions: default_max_sessions(),
            default_thinking_level: DefaultThinkingLevel::Auto,
            extended_thinking_enabled: true,
        }
    }
}

impl GatewaySettings {
    /// Operator thinking policy applied to every chat turn.
    #[must_use]
    pub fn thinking_policy(&self) -> ThinkingPolicy {
        ThinkingPolicy {
            default_level: self.default_thinking_level,
            extended_thinking: if self.extended_thinking_enabled {
                ExtendedThinking::Enabled
            } else {
                ExtendedThinking::Disabled
            },
        }
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub struct StateData {
    pub version: u32,
    pub admin: Option<AdminPasswordRecord>,
    pub settings: Value,
    pub accounts: Vec<Value>,
    pub keys: Vec<ApiKeyRecord>,
    pub profile: Option<Value>,
    #[serde(
        default,
        rename = "modelMappings",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub model_mappings: Vec<ModelMapping>,
}

impl fmt::Debug for StateData {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StateData")
            .field("version", &self.version)
            .field("has_admin", &self.admin.is_some())
            .field("account_count", &self.accounts.len())
            .field("key_count", &self.keys.len())
            .field("has_profile", &self.profile.is_some())
            .field("model_mapping_count", &self.model_mappings.len())
            .finish_non_exhaustive()
    }
}

impl Default for StateData {
    fn default() -> Self {
        // Omit the 5 env-defaulted keys from fresh state so GATEWAY_* env defaults take effect
        // unless explicitly overridden in Admin Settings or CLI.
        let settings = json!({
            "host": "127.0.0.1",
            "port": 47821,
            "timeoutMs": 180_000,
            "maxConcurrent": 8,
            "maxBodyBytes": DEFAULT_MAX_BODY_BYTES,
            "maxPromptBytes": 0,
            "maxRequestImages": 24,
            "continuation": false,
            "allowRemoteImages": false,
            "mcpEnabled": true,
            "sessionTtlMs": 3_600_000,
            "maxSessions": 256,
        });
        Self {
            version: 1,
            admin: None,
            settings,
            accounts: Vec::new(),
            keys: Vec::new(),
            profile: None,
            model_mappings: Vec::new(),
        }
    }
}

/// Node-compatible `crypto.scryptSync(password, salt, 64)` (`N=16384/log_n=14`, r=8, p=1).
pub fn scrypt_hex(password: &str, salt: &str) -> Result<String, GatewayFault> {
    let params = Params::new(14, 8, 1).map_err(|_| GatewayFault::new("INTERNAL_ERROR", 500))?;
    let mut out = [0u8; 64];
    scrypt(password.as_bytes(), salt.as_bytes(), &params, &mut out)
        .map_err(|_| GatewayFault::new("INTERNAL_ERROR", 500))?;
    Ok(hex_encode(&out))
}

pub fn password_record(password: &str) -> Result<AdminPasswordRecord, GatewayFault> {
    if !(12..=256).contains(&password.len()) {
        return Err(GatewayFault::bad_request("ADMIN_PASSWORD_MIN_12_CHARS"));
    }
    let salt = random_hex(24);
    let hash = scrypt_hex(password, &salt)?;
    Ok(AdminPasswordRecord { salt, hash })
}

#[must_use]
pub fn sha256_hex(input: &str) -> String {
    hex_encode(&Sha256::digest(input.as_bytes()))
}

#[must_use]
pub fn ct_eq(a: &str, b: &str) -> bool {
    a.as_bytes().ct_eq(b.as_bytes()).into()
}

#[must_use]
pub fn random_hex(bytes: usize) -> String {
    let mut buf = vec![0u8; bytes];
    rand::rng().fill_bytes(&mut buf);
    hex_encode(&buf)
}

#[must_use]
pub fn random_base64url(bytes: usize) -> String {
    let mut buf = vec![0u8; bytes];
    rand::rng().fill_bytes(&mut buf);
    URL_SAFE_NO_PAD.encode(&buf)
}

#[must_use]
pub fn hex_encode(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        // Writing to a String cannot fail.
        let _ = write!(out, "{b:02x}");
    }
    out
}

#[must_use]
pub fn mask_key(secret: Option<&str>) -> Option<String> {
    let s = secret.filter(|s| !s.is_empty())?;
    let len = s.chars().count();
    if len >= 12 {
        let head: String = s.chars().take(6).collect();
        let tail: String = s.chars().skip(len - 4).collect();
        Some(format!("{head}••••••{tail}"))
    } else {
        Some("••••••••".into())
    }
}

#[must_use]
pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

pub struct StateStore {
    pub directory: PathBuf,
    pub file: PathBuf,
    pub data: StateData,
    pub runtime_admin: Option<AdminPasswordRecord>,
    pub runtime_admin_required: bool,
    admin_fp_key: [u8; 32],
    pub(crate) runtime_admin_fp: Option<[u8; 32]>,
    pub runtime_oauth_profile: Option<OAuthProfile>,
    pub native_youtube_default: Option<bool>,
    pub prefix_cache_default: Option<bool>,
    pub queue_wait_ms_default: Option<u64>,
    pub queue_max_pending_default: Option<u64>,
    pub downgrade_backoff_retries_default: Option<u64>,
    pub default_thinking_level_default: Option<DefaultThinkingLevel>,
    pub extended_thinking_default: Option<bool>,
    /// `GATEWAY_TOKEN_PRICES`, used to estimate key costs in the key list.
    pub runtime_token_prices: TokenPrices,
    /// `GATEWAY_GENERATE_TIMEOUTS`, per-family overrides of `timeoutMs` for text turns.
    pub runtime_generate_timeouts: GenerateTimeouts,
    /// Built-in canned replies plus `GATEWAY_FAILURE_REPLIES`.
    pub runtime_generic_replies: GenericReplies,
    lock_file: Option<File>,
    #[cfg(unix)]
    pid_identity: Option<FileIdentity>,
    closed: bool,
    /// Admitted key usage and deferred hot-path metadata not yet written; see [`StateStore::flush_key_usage`].
    key_usage_dirty: AtomicBool,
    save_io: Arc<Mutex<SaveIoState>>,
    state_gen: AtomicU64,
}

#[derive(Default)]
struct SaveIoState {
    closed: bool,
    last_persisted_gen: u64,
}

/// Serialized state snapshot flushed to disk outside the `StateStore` mutex.
pub(crate) struct DeferredFlushSnapshot {
    directory: PathBuf,
    file: PathBuf,
    serialized: String,
    gen_id: u64,
    save_io: Arc<Mutex<SaveIoState>>,
}

impl DeferredFlushSnapshot {
    pub(crate) fn write(self) -> Result<(), GatewayFault> {
        let mut io = self
            .save_io
            .lock()
            .map_err(|_| GatewayFault::new("INTERNAL_ERROR", 500))?;
        if io.last_persisted_gen >= self.gen_id {
            return Ok(());
        }
        if io.closed {
            return Err(GatewayFault::new("STATE_CLOSED", 503));
        }
        fs_guard::write_state_file_atomic(&self.directory, &self.file, &self.serialized)?;
        io.last_persisted_gen = io.last_persisted_gen.max(self.gen_id);
        Ok(())
    }
}

impl fmt::Debug for StateStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StateStore")
            .field("directory", &self.directory)
            .field("runtime_admin_required", &self.runtime_admin_required)
            .field("has_oauth_profile", &self.has_oauth_profile())
            .field("locked", &self.lock_file.is_some())
            .field("keys", &self.data.keys.len())
            .field("accounts", &self.data.accounts.len())
            .finish_non_exhaustive()
    }
}

fn compute_admin_fp(key: &[u8; 32], pw: &str) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(key);
    hasher.update(pw.as_bytes());
    hasher.finalize().into()
}

impl StateStore {
    #[must_use]
    pub(crate) fn fingerprint_admin_password(&self, pw: &str) -> [u8; 32] {
        compute_admin_fp(&self.admin_fp_key, pw)
    }

    #[must_use]
    pub(crate) fn admin_password_matches_fingerprint(&self, pw: &str) -> bool {
        let candidate = self.fingerprint_admin_password(pw);
        self.runtime_admin_fp
            .is_some_and(|fp| fp.ct_eq(&candidate).into())
    }

    #[must_use]
    pub fn default_directory() -> PathBuf {
        if let Ok(dir) = std::env::var("GATEWAY_DATA_DIR")
            && !dir.is_empty()
        {
            return PathBuf::from(dir);
        }
        let home = crate::gateway::environment::user_home_dir().unwrap_or_else(|| ".".to_string());
        PathBuf::from(home).join(".gemini-mcp")
    }

    pub fn open(
        directory: &Path,
        admin_password: Option<&str>,
        mode: OpenMode,
    ) -> Result<Self, GatewayFault> {
        let configured_pw = admin_password.filter(|s| !s.is_empty());
        if let Some(pw) = configured_pw
            && pw.trim().is_empty()
        {
            return Err(GatewayFault::bad_request("ADMIN_PASSWORD_MIN_12_CHARS"));
        }
        let runtime_admin = match configured_pw {
            Some(pw) => Some(password_record(pw)?),
            None => None,
        };
        let runtime_admin_required = runtime_admin.is_some();
        let mut admin_fp_key = [0u8; 32];
        rand::rng().fill_bytes(&mut admin_fp_key);
        let runtime_admin_fp = configured_pw.map(|pw| compute_admin_fp(&admin_fp_key, pw));

        let directory = check_no_symlink_ancestors(directory, "UNSAFE_STATE_PATH")?;
        if mode == OpenMode::CreateIfMissing {
            ensure_private_dir(&directory)?;
        } else {
            match fs::symlink_metadata(&directory) {
                Ok(_) => check_private_path(&directory, true)?,
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                Err(_) => return Err(GatewayFault::new("UNSAFE_STATE_PATH", 503)),
            }
        }

        let file = directory.join("state.json");
        let mut store = Self {
            directory,
            file,
            data: StateData::default(),
            runtime_admin,
            runtime_admin_required,
            admin_fp_key,
            runtime_admin_fp,
            runtime_oauth_profile: None,
            native_youtube_default: None,
            prefix_cache_default: None,
            queue_wait_ms_default: None,
            queue_max_pending_default: None,
            downgrade_backoff_retries_default: None,
            default_thinking_level_default: None,
            extended_thinking_default: None,
            runtime_token_prices: TokenPrices::default(),
            runtime_generate_timeouts: GenerateTimeouts::default(),
            runtime_generic_replies: GenericReplies::default(),
            lock_file: None,
            #[cfg(unix)]
            pid_identity: None,
            closed: false,
            key_usage_dirty: AtomicBool::new(false),
            save_io: Arc::new(Mutex::new(SaveIoState::default())),
            state_gen: AtomicU64::new(0),
        };
        store.data.admin = store.runtime_admin.clone();
        match fs::symlink_metadata(&store.file) {
            Ok(_) => store.load_from_disk()?,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                if mode == OpenMode::CreateIfMissing {
                    store.save()?;
                }
            }
            Err(_) => return Err(GatewayFault::new("UNSAFE_STATE_PATH", 503)),
        }
        Ok(store)
    }

    pub fn reload(&mut self) -> Result<(), GatewayFault> {
        match fs::symlink_metadata(&self.file) {
            Ok(_) => self.load_from_disk(),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                self.data = StateData::default();
                self.data.admin = self.runtime_admin.clone();
                Ok(())
            }
            Err(_) => Err(GatewayFault::new("UNSAFE_STATE_PATH", 503)),
        }
    }

    pub fn ensure_initialized(&self) -> Result<(), GatewayFault> {
        match fs::symlink_metadata(&self.file) {
            Ok(_) => check_private_path(&self.file, false),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => self.save(),
            Err(_) => Err(GatewayFault::new("UNSAFE_STATE_PATH", 503)),
        }
    }

    pub fn load_from_disk(&mut self) -> Result<(), GatewayFault> {
        check_private_path(&self.file, false)?;
        let meta = fs::metadata(&self.file).map_err(|_| GatewayFault::new("INVALID_STATE", 503))?;
        if meta.len() > MAX_STATE_BYTES {
            return Err(GatewayFault::new("INVALID_STATE", 503));
        }
        let text =
            fs::read_to_string(&self.file).map_err(|_| GatewayFault::new("INVALID_STATE", 503))?;
        let mut loaded: StateData =
            serde_json::from_str(&text).map_err(|_| GatewayFault::new("INVALID_STATE", 503))?;
        if loaded.version != 1 {
            return Err(GatewayFault::new("INVALID_STATE", 503));
        }
        if let Some(ref adm) = loaded.admin
            && (adm.hash.is_empty() || adm.salt.is_empty())
        {
            return Err(GatewayFault::new("INVALID_STATE", 503));
        }
        if let Some(obj) = loaded.settings.as_object_mut() {
            obj.remove("contextCompaction");
            obj.remove("compactionThresholdBytes");
            if obj.get("maxBodyBytes").and_then(Value::as_u64)
                == Some(LEGACY_DEFAULT_MAX_BODY_BYTES)
            {
                obj.insert("maxBodyBytes".into(), Value::from(DEFAULT_MAX_BODY_BYTES));
            }
        } else {
            return Err(GatewayFault::bad_request("INVALID_SETTINGS"));
        }
        validate_settings_value(&loaded.settings, SettingsScope::Full)?;
        for key in &mut loaded.keys {
            key_usage::canonicalize_usage(&mut key.token_usage);
        }
        self.data = loaded;
        Ok(())
    }

    /// Returns the active validated OAuth profile from persisted state or runtime env fallback.
    #[must_use]
    pub fn effective_oauth_profile(&self) -> Option<OAuthProfile> {
        self.data
            .profile
            .as_ref()
            .and_then(crate::wire::oauth::validate_oauth_profile)
            .or_else(|| self.runtime_oauth_profile.clone())
    }

    /// Returns `true` when persisted state or runtime env provides a valid OAuth client profile.
    #[must_use]
    pub fn has_oauth_profile(&self) -> bool {
        self.effective_oauth_profile().is_some()
    }

    #[must_use]
    pub fn settings(&self) -> GatewaySettings {
        let mut parsed: GatewaySettings =
            GatewaySettings::deserialize(&self.data.settings).unwrap_or_default();
        if let Some(obj) = self.data.settings.as_object() {
            if !obj.contains_key("nativeYoutubeEnabled")
                && let Some(d) = self.native_youtube_default
            {
                parsed.native_youtube_enabled = d;
            }
            if !obj.contains_key("prefixCacheEnabled")
                && let Some(d) = self.prefix_cache_default
            {
                parsed.prefix_cache_enabled = d;
            }
            if !obj.contains_key("queueWaitMs")
                && let Some(d) = self.queue_wait_ms_default
            {
                parsed.queue_wait_ms = d;
            }
            if !obj.contains_key("queueMaxPending")
                && let Some(d) = self.queue_max_pending_default
            {
                parsed.queue_max_pending = d;
            }
            if !obj.contains_key("downgradeBackoffRetries")
                && let Some(d) = self.downgrade_backoff_retries_default
            {
                parsed.downgrade_backoff_retries = d;
            }
            if !obj.contains_key("defaultThinkingLevel")
                && let Some(d) = self.default_thinking_level_default
            {
                parsed.default_thinking_level = d;
            }
            if !obj.contains_key("extendedThinkingEnabled")
                && let Some(d) = self.extended_thinking_default
            {
                parsed.extended_thinking_enabled = d;
            }
        }
        parsed
    }

    #[must_use]
    pub fn native_youtube_source(&self) -> &'static str {
        if self
            .data
            .settings
            .as_object()
            .is_some_and(|o| o.contains_key("nativeYoutubeEnabled"))
        {
            "state"
        } else if self.native_youtube_default.is_some() {
            "env"
        } else {
            "default"
        }
    }

    pub fn update_settings(&mut self, patch: &Value) -> Result<GatewaySettings, GatewayFault> {
        validate_settings_value(patch, SettingsScope::Partial)?;
        let Some(patch_obj) = patch.as_object() else {
            return Err(GatewayFault::bad_request("INVALID_SETTINGS"));
        };
        let prev = self.data.settings.clone();
        if !self.data.settings.is_object() {
            self.data.settings = Value::Object(Map::new());
        }
        if let Some(cur) = self.data.settings.as_object_mut() {
            for (k, v) in patch_obj {
                cur.insert(k.clone(), v.clone());
            }
        }
        if let Err(err) = self.save() {
            self.data.settings = prev;
            return Err(err);
        }
        Ok(self.settings())
    }

    pub fn clear_native_youtube_override(&mut self) -> Result<GatewaySettings, GatewayFault> {
        let prev = self.data.settings.clone();
        if let Some(cur) = self.data.settings.as_object_mut() {
            cur.remove("nativeYoutubeEnabled");
        }
        if let Err(err) = self.save() {
            self.data.settings = prev;
            return Err(err);
        }
        Ok(self.settings())
    }

    /// Checks env-managed `runtime_admin` ONLY (never stale `state.json` admin hash)
    /// and enforces the 256-byte cap before running `scrypt`.
    #[must_use]
    pub fn verify_runtime_password(&self, value: &str) -> bool {
        if value.len() > 256 {
            return false;
        }
        let Some(ref rt) = self.runtime_admin else {
            return false;
        };
        scrypt_hex(value, &rt.salt).is_ok_and(|h| ct_eq(&h, &rt.hash))
    }

    pub(crate) fn mark_deferred_dirty(&mut self) {
        self.key_usage_dirty.store(true, Ordering::Release);
    }

    pub(crate) fn prepare_deferred_flush(
        &mut self,
    ) -> Result<Option<DeferredFlushSnapshot>, GatewayFault> {
        if !self.key_usage_dirty.load(Ordering::Acquire) {
            return Ok(None);
        }
        if self.closed {
            return Err(GatewayFault::new("STATE_CLOSED", 503));
        }
        let serialized = serde_json::to_string_pretty(&self.data)
            .map_err(|_| GatewayFault::new("INTERNAL_ERROR", 500))?;
        let gen_id = self.state_gen.fetch_add(1, Ordering::AcqRel) + 1;
        self.key_usage_dirty.store(false, Ordering::Release);
        Ok(Some(DeferredFlushSnapshot {
            directory: self.directory.clone(),
            file: self.file.clone(),
            serialized,
            gen_id,
            save_io: Arc::clone(&self.save_io),
        }))
    }

    pub(crate) fn has_unpersisted_changes(&self) -> bool {
        if self.key_usage_dirty.load(Ordering::Acquire) {
            return true;
        }
        let io = self
            .save_io
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.state_gen.load(Ordering::Acquire) > io.last_persisted_gen
    }

    pub(crate) fn mark_deferred_flush_failed(&mut self) {
        if !self.closed {
            self.key_usage_dirty.store(true, Ordering::Release);
        }
    }

    fn write_under_io_lock(&self, io: &mut SaveIoState) -> Result<(), GatewayFault> {
        let serialized = serde_json::to_string_pretty(&self.data)
            .map_err(|_| GatewayFault::new("INTERNAL_ERROR", 500))?;
        fs_guard::write_state_file_atomic(&self.directory, &self.file, &serialized)?;
        let gen_id = self.state_gen.fetch_add(1, Ordering::AcqRel) + 1;
        io.last_persisted_gen = io.last_persisted_gen.max(gen_id);
        self.key_usage_dirty.store(false, Ordering::Release);
        Ok(())
    }

    pub fn save(&self) -> Result<(), GatewayFault> {
        if self.closed {
            return Err(GatewayFault::new("STATE_CLOSED", 503));
        }
        let mut io = self
            .save_io
            .lock()
            .map_err(|_| GatewayFault::new("INTERNAL_ERROR", 500))?;
        if io.closed {
            return Err(GatewayFault::new("STATE_CLOSED", 503));
        }
        self.write_under_io_lock(&mut io)
    }

    pub(crate) fn runtime_locked(directory: &Path) -> Result<bool, GatewayFault> {
        match fs_guard::acquire_dir_flock(directory) {
            Ok(_) => Ok(false),
            Err(err) if err.code == "STATE_IN_USE" => Ok(true),
            Err(err) => Err(err),
        }
    }

    /// A VM restart can leave both PID files behind and reuse the PID for another process.
    pub(crate) fn runtime_owns_pid(directory: &Path, pid: u32) -> Result<bool, GatewayFault> {
        if !Self::runtime_locked(directory)? {
            return Ok(false);
        }
        let path = directory.join("runtime.lock");
        check_private_path(&path, false)?;
        if fs::metadata(&path).is_ok_and(|meta| meta.len() <= 10)
            && fs::read_to_string(path).is_ok_and(|owner| owner == pid.to_string())
        {
            return Ok(true);
        }
        // A different command may hold the lock or a new server may still be starting.
        Err(GatewayFault::new("STATE_IN_USE", 503))
    }

    /// Acquires exclusive `std::fs::File::try_lock()` on the state directory + validates
    /// any stale `runtime.lock` before replacing it, storing `(dev, ino)` for safe unlock.
    pub fn lock(&mut self) -> Result<(), GatewayFault> {
        if self.lock_file.is_some() {
            return Err(GatewayFault::new("STATE_IN_USE", 503));
        }
        ensure_private_dir(&self.directory)?;
        let dir_file = fs_guard::acquire_dir_flock(&self.directory)?;
        let pid_path = self.directory.join("runtime.lock");
        match fs::symlink_metadata(&pid_path) {
            Ok(_) => verify_and_remove_stale_pid_file(&pid_path)?,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(_) => return Err(GatewayFault::new("STATE_IN_USE", 503)),
        }
        let mut opts = OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        let mut f = opts
            .open(&pid_path)
            .map_err(|_| GatewayFault::new("STATE_IN_USE", 503))?;
        write!(f, "{}", std::process::id())
            .and_then(|()| f.sync_all())
            .map_err(|_| {
                let _ = fs::remove_file(&pid_path);
                GatewayFault::new("STATE_IN_USE", 503)
            })?;
        #[cfg(unix)]
        {
            self.pid_identity = file_identity(&f);
        }
        self.lock_file = Some(dir_file);
        self.closed = false;
        self.save_io
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .closed = false;
        Ok(())
    }

    fn release_lock_file(&mut self) {
        if let Some(f) = self.lock_file.take() {
            let pid_path = self.directory.join("runtime.lock");
            #[cfg(unix)]
            if let Some(expected) = self.pid_identity.take()
                && let Ok(meta) = fs::symlink_metadata(&pid_path)
                && meta_identity(&meta) == expected
            {
                let _ = fs::remove_file(&pid_path);
            }
            #[cfg(not(unix))]
            {
                let _ = fs::remove_file(&pid_path);
            }
            drop(f);
        }
    }

    /// Flushes any dirty state or unpublished deferred snapshot, fences out deferred writers,
    /// and releases the exclusive directory lock.
    pub(crate) fn flush_and_unlock(&mut self) -> Result<(), GatewayFault> {
        let mut write_err = None;
        if !self.closed {
            let mut io = self
                .save_io
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let needs_write = self.key_usage_dirty.load(Ordering::Acquire)
                || self.state_gen.load(Ordering::Acquire) > io.last_persisted_gen;
            if needs_write && !io.closed {
                write_err = self.write_under_io_lock(&mut io).err();
            }
            io.closed = true;
        }
        self.closed = true;
        self.release_lock_file();
        write_err.map_or(Ok(()), Err)
    }

    pub fn unlock(&mut self) {
        self.closed = true;
        {
            let mut io = self
                .save_io
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            io.closed = true;
        }
        self.release_lock_file();
    }
}

impl Drop for StateStore {
    fn drop(&mut self) {
        self.unlock();
    }
}

pub fn validate_settings_value(input: &Value, scope: SettingsScope) -> Result<(), GatewayFault> {
    const ALL: &[&str] = &[
        "host",
        "port",
        "timeoutMs",
        "maxConcurrent",
        "maxBodyBytes",
        "maxPromptBytes",
        "maxRequestImages",
        "continuation",
        "allowRemoteImages",
        "mcpEnabled",
        "nativeYoutubeEnabled",
        "prefixCacheEnabled",
        "queueWaitMs",
        "queueMaxPending",
        "downgradeBackoffRetries",
        "sessionTtlMs",
        "maxSessions",
        "defaultThinkingLevel",
        "extendedThinkingEnabled",
    ];
    const PARTIAL: &[&str] = &[
        "timeoutMs",
        "maxConcurrent",
        "continuation",
        "allowRemoteImages",
        "mcpEnabled",
        "nativeYoutubeEnabled",
        "prefixCacheEnabled",
        "queueWaitMs",
        "queueMaxPending",
        "downgradeBackoffRetries",
        "sessionTtlMs",
        "maxSessions",
        "maxPromptBytes",
        "maxRequestImages",
        "defaultThinkingLevel",
        "extendedThinkingEnabled",
    ];
    let Some(obj) = input.as_object() else {
        return Err(GatewayFault::bad_request("INVALID_SETTINGS"));
    };
    let allowed = match scope {
        SettingsScope::Full => ALL,
        SettingsScope::Partial => PARTIAL,
    };
    for (k, v) in obj {
        if !allowed.contains(&k.as_str()) {
            return Err(GatewayFault::bad_request("UNSUPPORTED_SETTING"));
        }
        match k.as_str() {
            "host" => {
                if !matches!(v.as_str(), Some("127.0.0.1" | "0.0.0.0" | "::1" | "::")) {
                    return Err(GatewayFault::bad_request("INVALID_BIND_HOST"));
                }
            }
            "continuation" => match v.as_bool() {
                Some(false) => {}
                Some(true) => return Err(GatewayFault::bad_request("UNSUPPORTED_CONTINUATION")),
                None => return Err(GatewayFault::bad_request("INVALID_SETTINGS")),
            },
            "allowRemoteImages"
            | "mcpEnabled"
            | "nativeYoutubeEnabled"
            | "prefixCacheEnabled"
            | "extendedThinkingEnabled" => {
                if !v.is_boolean() {
                    return Err(GatewayFault::bad_request("INVALID_SETTINGS"));
                }
            }
            "defaultThinkingLevel" => {
                if v.as_str().and_then(DefaultThinkingLevel::parse).is_none() {
                    return Err(GatewayFault::bad_request("INVALID_SETTINGS"));
                }
            }
            "queueWaitMs" => {
                let Some(n) = v.as_u64() else {
                    return Err(GatewayFault::bad_request("INVALID_SETTINGS"));
                };
                if n != 0 && !(100..=90_000).contains(&n) {
                    return Err(GatewayFault::bad_request("INVALID_SETTINGS"));
                }
            }
            other => {
                let Some(n) = v.as_u64() else {
                    return Err(GatewayFault::bad_request("INVALID_SETTINGS"));
                };
                let (lo, hi) = match other {
                    "port" => (0, 65535),
                    "timeoutMs" => (1000, 600_000),
                    "maxConcurrent" => (1, 64),
                    "maxBodyBytes" => (1024, 256 * 1024 * 1024),
                    "maxPromptBytes" => (0, 16 * 1024 * 1024),
                    "maxRequestImages" => (0, 256),
                    "queueMaxPending" => (1, 32),
                    "downgradeBackoffRetries" => (0, 2),
                    "sessionTtlMs" => (1000, 86_400_000),
                    "maxSessions" => (1, 4096),
                    _ => return Err(GatewayFault::bad_request("UNSUPPORTED_SETTING")),
                };
                if !(lo..=hi).contains(&n) {
                    return Err(GatewayFault::bad_request("INVALID_SETTINGS"));
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;

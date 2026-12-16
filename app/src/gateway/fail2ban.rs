//! Global IP `Fail2Ban` authentication brute-force shield and persisted `0600` redacted JSONL
//! security audit log with automatic size-based rotation (`G-15`).

use std::collections::HashMap;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::net::IpAddr;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use serde_json::{Value, json};

use crate::gateway::environment::{EnvSnapshot, check_no_symlink_ancestors};
use crate::gateway::mcp_tasks::redact_diagnostic;
use crate::gateway::telemetry::now_iso;

const DEFAULT_FAIL2BAN_THRESHOLD: u32 = 10;
const DEFAULT_FAIL2BAN_WINDOW_SECS: u64 = 300;
const DEFAULT_FAIL2BAN_BAN_SECS: u64 = 900;
const MAX_TRACKED_IPS: usize = 2048;
const MAX_AUDIT_FILE_BYTES: u64 = 10 * 1024 * 1024;

#[derive(Debug, Clone)]
struct IpRecord {
    failures: u32,
    window_start: Instant,
    banned_until: Option<Instant>,
}

/// Configurable in-memory IP `Fail2Ban` tracker + `0600` rotating JSONL audit writer (`G-15`).
pub struct SecurityShield {
    enabled: bool,
    threshold: u32,
    window: Duration,
    ban_duration: Duration,
    ips: Mutex<HashMap<IpAddr, IpRecord>>,
    audit_path: PathBuf,
    audit_lock: Mutex<()>,
    poison_reported: AtomicBool,
}

impl std::fmt::Debug for SecurityShield {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SecurityShield")
            .field("enabled", &self.enabled)
            .field("threshold", &self.threshold)
            .field("audit_path", &self.audit_path)
            .finish_non_exhaustive()
    }
}

impl SecurityShield {
    #[must_use]
    pub fn from_env(state_dir: &Path, env: &EnvSnapshot) -> Self {
        let enabled = env.get("GATEWAY_FAIL2BAN_ENABLED").is_none_or(|s| {
            !matches!(
                s.trim().to_ascii_lowercase().as_str(),
                "0" | "false" | "off"
            )
        });
        let threshold = env
            .get("GATEWAY_FAIL2BAN_THRESHOLD")
            .and_then(|s| s.trim().parse::<u32>().ok())
            .filter(|v| (2..=1000).contains(v))
            .unwrap_or(DEFAULT_FAIL2BAN_THRESHOLD);
        let ban_secs = env
            .get("GATEWAY_FAIL2BAN_BAN_SECS")
            .and_then(|s| s.trim().parse::<u64>().ok())
            .filter(|v| (5..=86_400).contains(v))
            .unwrap_or(DEFAULT_FAIL2BAN_BAN_SECS);
        Self {
            enabled,
            threshold,
            window: Duration::from_secs(DEFAULT_FAIL2BAN_WINDOW_SECS),
            ban_duration: Duration::from_secs(ban_secs),
            ips: Mutex::new(HashMap::new()),
            audit_path: state_dir.join("audit.jsonl"),
            audit_lock: Mutex::new(()),
            poison_reported: AtomicBool::new(false),
        }
    }

    /// Returns remaining ban seconds if `ip` is currently banned (`G-15`), or the full ban
    /// duration for every known IP once the IP table lock is poisoned.
    #[must_use]
    pub fn check_ban_secs(&self, ip: Option<IpAddr>) -> Option<u64> {
        if !self.enabled {
            return None;
        }
        let ip = ip?;
        let now = Instant::now();
        // A poisoned table cannot prove the IP is unbanned, so reject rather than fail open.
        let Ok(mut map) = self.ips.lock() else {
            if !self.poison_reported.swap(true, Ordering::Relaxed) {
                self.append_audit(
                    "security.shield_poisoned",
                    None,
                    429,
                    "IP table lock poisoned; rejecting every client until restart",
                );
            }
            return Some(self.ban_duration.as_secs());
        };
        if let Some(rec) = map.get_mut(&ip)
            && let Some(until) = rec.banned_until
        {
            if until > now {
                return Some(until.duration_since(now).as_secs().max(1));
            }
            rec.banned_until = None;
            rec.failures = 0;
            rec.window_start = now;
        }
        None
    }

    /// Records a failed authentication attempt for `ip` and activates a timed ban once the
    /// configured threshold is reached. Returns `Some(ban_secs)` if the IP was just banned.
    pub fn record_auth_failure(&self, ip: Option<IpAddr>, path: &str, code: &str) -> Option<u64> {
        self.append_audit("auth.failure", ip, 401, &format!("{path} {code}"));
        if !self.enabled {
            return None;
        }
        let ip = ip?;
        let now = Instant::now();
        let mut map = self.ips.lock().ok()?;
        if map.len() >= MAX_TRACKED_IPS && !map.contains_key(&ip) {
            map.retain(|_, r| {
                r.banned_until.is_some_and(|u| u > now)
                    || now.duration_since(r.window_start) < self.window
            });
            if map.len() >= MAX_TRACKED_IPS
                && let Some(victim) = map
                    .iter()
                    .min_by_key(|(_, r)| r.window_start)
                    .map(|(k, _)| *k)
            {
                map.remove(&victim);
            }
        }
        let entry = map.entry(ip).or_insert_with(|| IpRecord {
            failures: 0,
            window_start: now,
            banned_until: None,
        });
        if now.duration_since(entry.window_start) > self.window {
            entry.failures = 0;
            entry.window_start = now;
        }
        entry.failures = entry.failures.saturating_add(1);
        if entry.failures >= self.threshold {
            entry.banned_until = Some(now + self.ban_duration);
            let secs = self.ban_duration.as_secs();
            drop(map);
            self.append_audit(
                "security.ip_banned",
                Some(ip),
                429,
                &format!("ban_secs={secs} path={path}"),
            );
            return Some(secs);
        }
        None
    }

    /// Resets failure count for `ip` after a valid authentication.
    pub fn record_auth_success(&self, ip: Option<IpAddr>) {
        if let Some(ip) = ip
            && let Ok(mut map) = self.ips.lock()
            && let Some(rec) = map.get_mut(&ip)
            && rec.banned_until.is_none()
        {
            rec.failures = 0;
        }
    }

    /// Clears all active IP bans (operator override via Admin API).
    pub fn clear_all_bans(&self) -> usize {
        let Ok(mut map) = self.ips.lock() else {
            return 0;
        };
        let count = map.values().filter(|r| r.banned_until.is_some()).count();
        map.clear();
        drop(map);
        self.append_audit(
            "security.bans_cleared",
            None,
            200,
            &format!("cleared={count}"),
        );
        count
    }

    /// Returns a JSON snapshot of active IP bans for the Admin API.
    #[must_use]
    pub fn snapshot_bans(&self) -> Value {
        let now = Instant::now();
        let active: Vec<Value> = self
            .ips
            .lock()
            .map(|map| {
                map.iter()
                    .filter_map(|(ip, rec)| {
                        let until = rec.banned_until?;
                        if until <= now {
                            return None;
                        }
                        Some(json!({
                            "ip": ip.to_string(),
                            "failures": rec.failures,
                            "remainingSeconds": until.duration_since(now).as_secs().max(1),
                        }))
                    })
                    .collect()
            })
            .unwrap_or_default();
        json!({
            "enabled": self.enabled,
            "threshold": self.threshold,
            "banSeconds": self.ban_duration.as_secs(),
            "activeBans": active,
        })
    }

    /// Appends one redacted JSONL audit event to `<data_dir>/audit.jsonl` (`0600`, auto-rotated
    /// at 10 MiB to `audit.jsonl.1`) (`G-15`).
    pub fn append_audit(&self, event: &str, ip: Option<IpAddr>, status: u16, detail: &str) {
        let Ok(_guard) = self.audit_lock.lock() else {
            return;
        };
        let Some(parent) = self.audit_path.parent() else {
            return;
        };
        let Ok(clean_parent) = check_no_symlink_ancestors(parent, "UNSAFE_STATE_PATH") else {
            return;
        };
        if !clean_parent.exists() && fs::create_dir_all(&clean_parent).is_err() {
            return;
        }
        let target = clean_parent.join("audit.jsonl");
        if let Ok(meta) = fs::symlink_metadata(&target) {
            if meta.file_type().is_symlink() || !meta.is_file() {
                return;
            }
            if meta.len() >= MAX_AUDIT_FILE_BYTES {
                let rotated = clean_parent.join("audit.jsonl.1");
                let _ = fs::rename(&target, &rotated);
            }
        }
        let line = json!({
            "at": now_iso(),
            "event": event,
            "ip": ip.map(|a| a.to_string()),
            "status": status,
            "detail": redact_diagnostic(detail),
        });
        let Ok(mut serialized) = serde_json::to_string(&line) else {
            return;
        };
        serialized.push('\n');
        let mut opts = OpenOptions::new();
        opts.create(true).append(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        if let Ok(mut f) = opts.open(&target) {
            let _ = f.write_all(serialized.as_bytes());
        }
    }
}

#[cfg(test)]
mod tests {
    use std::net::Ipv4Addr;

    use super::*;

    #[test]
    fn poisoned_ip_table_rejects_instead_of_failing_open() {
        let base = std::env::temp_dir()
            .canonicalize()
            .unwrap_or_else(|_| std::env::temp_dir());
        let dir = base.join(format!(
            "gemini-f2b-{}",
            crate::gateway::state::random_hex(6)
        ));
        let shield = SecurityShield::from_env(&dir, &EnvSnapshot::default());
        let ip = Some(IpAddr::V4(Ipv4Addr::new(203, 0, 113, 7)));
        assert_eq!(shield.check_ban_secs(ip), None);

        std::thread::scope(|s| {
            let holder = s.spawn(|| {
                let _guard = shield.ips.lock();
                panic!("poison the IP table");
            });
            assert!(holder.join().is_err());
        });
        assert!(shield.ips.is_poisoned());

        assert_eq!(shield.check_ban_secs(ip), Some(DEFAULT_FAIL2BAN_BAN_SECS));
        assert_eq!(shield.check_ban_secs(ip), Some(DEFAULT_FAIL2BAN_BAN_SECS));
        assert_eq!(
            shield.check_ban_secs(None),
            None,
            "unknown peers are never banned"
        );

        let audit = fs::read_to_string(dir.join("audit.jsonl")).unwrap_or_default();
        let _ = fs::remove_dir_all(&dir);
        assert_eq!(
            audit.matches("\"security.shield_poisoned\"").count(),
            1,
            "the poisoned table is reported once: {audit}"
        );
    }
}

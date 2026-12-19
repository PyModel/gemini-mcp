//! Operator settings validation for `PUT`/`PATCH /admin/api/settings` and `state.json` updates.

use serde_json::Value;

use super::SettingsScope;
use crate::gateway::error::GatewayFault;
use crate::openai::thinking::DefaultThinkingLevel;

pub fn validate_settings_value(input: &Value, scope: SettingsScope) -> Result<(), GatewayFault> {
    const ALL: &[&str] = &[
        "host",
        "port",
        "timeoutMs",
        "maxConcurrent",
        "maxConcurrentPerSession",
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
        "maxConcurrentPerSession",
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
                    "maxConcurrentPerSession" => (0, 64),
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

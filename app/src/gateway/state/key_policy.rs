//! Admin input for per-key limits: strict parsing of the create and patch bodies, and the model
//! canonicalizer shared by stored allowlists and request checks.

use std::collections::BTreeSet;

use serde_json::{Map, Value};

use crate::gateway::environment::is_valid_account_id;
use crate::gateway::error::GatewayFault;
use crate::openai::models::resolve_native_model_alias;
use crate::openai::thinking::split_think_suffix;

pub const DAY_MS: u64 = 86_400_000;
pub const MAX_DURATION_DAYS: u32 = 36_500;
/// Most keys one create request may issue.
pub const MAX_KEY_BATCH: u8 = 50;
/// Largest integer a browser `Number` holds exactly; the Admin UI edits these values.
const MAX_JSON_SAFE_INTEGER: u64 = 9_007_199_254_740_991;
const MAX_MODEL_NAME_BYTES: usize = 128;
const MAX_ALLOWED_MODELS: usize = 16;
const MAX_BOUND_ACCOUNTS: usize = 128;

const CREATE_FIELDS: [&str; 8] = [
    "label",
    "count",
    "enabled",
    "expiresAt",
    "durationDays",
    "requestLimit",
    "allowedModels",
    "boundAccountIds",
];
const PATCH_FIELDS: [&str; 7] = [
    "enabled",
    "expiresAt",
    "durationDays",
    "requestLimit",
    "allowedModels",
    "boundAccountIds",
    "clear",
];

/// Canonical catalog ID for a model name: drops an `@think=` suffix and an effort suffix, then
/// resolves aliases, so `gemini-4-neon-high@think=low` is `gemini-neon`.
#[must_use]
pub fn canonical_key_model(raw: &str) -> Option<&'static str> {
    let (base, _) = split_think_suffix(raw.trim()).ok()?;
    resolve_native_model_alias(base).map(|alias| alias.spec.id)
}

/// Optional limits named in a create or patch body. `None` means the body did not set the field.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct KeyLimits {
    pub enabled: Option<bool>,
    pub expires_at: Option<u64>,
    pub duration_days: Option<u32>,
    pub request_limit: Option<u64>,
    pub allowed_models: Option<Vec<String>>,
    pub bound_account_ids: Option<Vec<String>>,
}

/// A validated `POST /admin/api/keys` body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyCreateRequest {
    pub label: String,
    /// `None` when the body omitted `count`; such a request keeps the single-key response.
    pub count: Option<u8>,
    pub limits: KeyLimits,
}

/// A limit that `PATCH /admin/api/keys/{id}` can remove through its `clear` list.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum ClearableField {
    ExpiresAt,
    DurationDays,
    RequestLimit,
    AllowedModels,
    BoundAccountIds,
}

impl ClearableField {
    fn parse(name: &str) -> Option<Self> {
        match name {
            "expiresAt" => Some(Self::ExpiresAt),
            "durationDays" => Some(Self::DurationDays),
            "requestLimit" => Some(Self::RequestLimit),
            "allowedModels" => Some(Self::AllowedModels),
            "boundAccountIds" => Some(Self::BoundAccountIds),
            _ => None,
        }
    }
}

/// A validated `PATCH /admin/api/keys/{id}` body: fields to set and fields to clear.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct KeyPatch {
    pub set: KeyLimits,
    pub clear: BTreeSet<ClearableField>,
}

fn policy_error(field: &str, message: &str) -> GatewayFault {
    GatewayFault::bad_request("INVALID_KEY_POLICY")
        .with_param(field)
        .with_public_message(format!("`{field}` {message}"))
}

fn object(body: &Value, allowed: &[&str]) -> Result<Map<String, Value>, GatewayFault> {
    let Some(obj) = body.as_object() else {
        return Err(GatewayFault::bad_request("INVALID_JSON"));
    };
    if obj.keys().any(|k| !allowed.contains(&k.as_str())) {
        return Err(GatewayFault::bad_request("UNSUPPORTED_PARAMETER"));
    }
    Ok(obj.clone())
}

/// Reads an optional field; JSON `null` and absence both mean "not set".
fn present<'a>(obj: &'a Map<String, Value>, field: &str) -> Option<&'a Value> {
    obj.get(field).filter(|v| !v.is_null())
}

fn bounded_u64(value: &Value, field: &str, min: u64, max: u64) -> Result<u64, GatewayFault> {
    value
        .as_u64()
        .filter(|n| (min..=max).contains(n))
        .ok_or_else(|| policy_error(field, &format!("must be an integer from {min} to {max}")))
}

fn string_list(
    value: &Value,
    field: &str,
    max: usize,
    canonical: impl Fn(&str) -> Option<String>,
) -> Result<Vec<String>, GatewayFault> {
    let items = value
        .as_array()
        .filter(|items| (1..=max).contains(&items.len()))
        .ok_or_else(|| policy_error(field, &format!("must be a list of 1 to {max} strings")))?;
    let mut seen = BTreeSet::new();
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        let raw = item
            .as_str()
            .ok_or_else(|| policy_error(field, "must contain only strings"))?;
        let entry = canonical(raw)
            .ok_or_else(|| policy_error(field, "contains an unknown or malformed entry"))?;
        if !seen.insert(entry.clone()) {
            return Err(policy_error(field, "contains a duplicate entry"));
        }
        out.push(entry);
    }
    Ok(out)
}

fn parse_limits(obj: &Map<String, Value>, now: u64) -> Result<KeyLimits, GatewayFault> {
    let enabled = match present(obj, "enabled") {
        None => None,
        Some(v) => Some(
            v.as_bool()
                .ok_or_else(|| policy_error("enabled", "must be true or false"))?,
        ),
    };
    let expires_at = present(obj, "expiresAt")
        .map(|v| bounded_u64(v, "expiresAt", now.saturating_add(1), MAX_JSON_SAFE_INTEGER))
        .transpose()?;
    let duration_days = present(obj, "durationDays")
        .map(|v| {
            bounded_u64(v, "durationDays", 1, u64::from(MAX_DURATION_DAYS)).and_then(|n| {
                u32::try_from(n).map_err(|_| policy_error("durationDays", "is out of range"))
            })
        })
        .transpose()?;
    let request_limit = present(obj, "requestLimit")
        .map(|v| bounded_u64(v, "requestLimit", 1, MAX_JSON_SAFE_INTEGER))
        .transpose()?;
    let allowed_models = present(obj, "allowedModels")
        .map(|v| {
            string_list(v, "allowedModels", MAX_ALLOWED_MODELS, |raw| {
                (raw.len() <= MAX_MODEL_NAME_BYTES)
                    .then(|| canonical_key_model(raw))
                    .flatten()
                    .map(str::to_string)
            })
        })
        .transpose()?;
    let bound_account_ids = present(obj, "boundAccountIds")
        .map(|v| {
            string_list(v, "boundAccountIds", MAX_BOUND_ACCOUNTS, |raw| {
                is_valid_account_id(raw).then(|| raw.to_string())
            })
        })
        .transpose()?;
    Ok(KeyLimits {
        enabled,
        expires_at,
        duration_days,
        request_limit,
        allowed_models,
        bound_account_ids,
    })
}

/// Parses a create body. `now` (ms epoch) bounds `expiresAt`, which must lie in the future.
///
/// # Errors
///
/// `UNSUPPORTED_PARAMETER` for unknown fields, `INVALID_KEY_LABEL`, `INVALID_KEY_COUNT`,
/// `INVALID_KEY_POLICY` (with the field as `param`) and `KEY_EXPIRY_CONFLICT` (all 400).
pub fn parse_key_create(body: &Value, now: u64) -> Result<KeyCreateRequest, GatewayFault> {
    let obj = object(body, &CREATE_FIELDS)?;
    let label = obj
        .get("label")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let count = match present(&obj, "count") {
        None => None,
        Some(v) => Some(
            v.as_u64()
                .filter(|n| (1..=u64::from(MAX_KEY_BATCH)).contains(n))
                .and_then(|n| u8::try_from(n).ok())
                .ok_or_else(|| {
                    GatewayFault::bad_request("INVALID_KEY_COUNT").with_public_message(format!(
                        "`count` must be an integer from 1 to {MAX_KEY_BATCH}"
                    ))
                })?,
        ),
    };
    let limits = parse_limits(&obj, now)?;
    if limits.expires_at.is_some() && limits.duration_days.is_some() {
        return Err(expiry_conflict());
    }
    Ok(KeyCreateRequest {
        label,
        count,
        limits,
    })
}

/// Parses a patch body: JSON `null` leaves a field unchanged and `clear` names limits to remove.
///
/// # Errors
///
/// `UNSUPPORTED_PARAMETER`, `INVALID_KEY_POLICY`, and `INVALID_CLEAR_FIELD` when `clear` is not
/// a list of distinct clearable names or names a field the same body sets (all 400).
pub fn parse_key_patch(body: &Value, now: u64) -> Result<KeyPatch, GatewayFault> {
    let obj = object(body, &PATCH_FIELDS)?;
    let set = parse_limits(&obj, now)?;
    let mut clear = BTreeSet::new();
    if let Some(list) = present(&obj, "clear") {
        let invalid = || {
            GatewayFault::bad_request("INVALID_CLEAR_FIELD")
                .with_param("clear")
                .with_public_message(
                    "`clear` must list distinct names from expiresAt, durationDays, requestLimit, allowedModels, boundAccountIds",
                )
        };
        for item in list.as_array().ok_or_else(invalid)? {
            let field = item
                .as_str()
                .and_then(ClearableField::parse)
                .ok_or_else(invalid)?;
            if !clear.insert(field) {
                return Err(invalid());
            }
        }
    }
    let set_and_cleared = [
        (ClearableField::ExpiresAt, set.expires_at.is_some()),
        (ClearableField::DurationDays, set.duration_days.is_some()),
        (ClearableField::RequestLimit, set.request_limit.is_some()),
        (ClearableField::AllowedModels, set.allowed_models.is_some()),
        (
            ClearableField::BoundAccountIds,
            set.bound_account_ids.is_some(),
        ),
    ]
    .iter()
    .any(|(field, is_set)| *is_set && clear.contains(field));
    if set_and_cleared {
        return Err(GatewayFault::bad_request("INVALID_CLEAR_FIELD")
            .with_param("clear")
            .with_public_message("a field cannot be both set and cleared"));
    }
    Ok(KeyPatch { set, clear })
}

pub(super) fn expiry_conflict() -> GatewayFault {
    GatewayFault::bad_request("KEY_EXPIRY_CONFLICT")
        .with_public_message("set either `expiresAt` or `durationDays`, not both")
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const NOW: u64 = 1_800_000_000_000;

    #[test]
    fn canonical_key_model_strips_think_and_effort_suffixes_and_aliases() {
        for (raw, want) in [
            ("gemini-neon", Some("gemini-neon")),
            ("gemini-4-neon", Some("gemini-neon")),
            ("gemini-argon", Some("gemini-neon")),
            ("models/gemini-carbon", Some("gemini-carbon")),
            ("gemini-4-hydrogen-high@think=low", Some("gemini-helium")),
            ("gemini-4-helium-high@think=low", Some("gemini-helium")),
            ("gemini-flash-lite@THINK=max", Some("gemini-flash-lite")),
            ("gemini-neon@think=bogus", None),
            ("gpt-4", None),
            ("claude-sonnet-4", None),
            ("", None),
        ] {
            assert_eq!(canonical_key_model(raw), want, "{raw}");
        }
    }

    #[test]
    fn create_accepts_every_limit_and_canonicalizes_models() {
        let req = parse_key_create(
            &json!({
                "label": "ci", "count": 3, "enabled": false, "expiresAt": NOW + 1,
                "requestLimit": 9_007_199_254_740_991u64,
                "allowedModels": ["gemini-4-neon", "gemini-hydrogen-low"],
                "boundAccountIds": ["acct_a", "acct-b"]
            }),
            NOW,
        )
        .unwrap();
        assert_eq!(req.label, "ci");
        assert_eq!(req.count, Some(3));
        assert_eq!(
            req.limits,
            KeyLimits {
                enabled: Some(false),
                expires_at: Some(NOW + 1),
                duration_days: None,
                request_limit: Some(9_007_199_254_740_991),
                allowed_models: Some(vec!["gemini-neon".into(), "gemini-helium".into()]),
                bound_account_ids: Some(vec!["acct_a".into(), "acct-b".into()]),
            }
        );
        let plain = parse_key_create(&json!({ "label": "x", "count": null }), NOW).unwrap();
        assert_eq!((plain.count, plain.limits), (None, KeyLimits::default()));
    }

    #[test]
    fn create_rejects_out_of_range_malformed_and_conflicting_fields() {
        for (body, code, param) in [
            (json!({ "count": 0 }), "INVALID_KEY_COUNT", None),
            (json!({ "count": 51 }), "INVALID_KEY_COUNT", None),
            (json!({ "count": 1.5 }), "INVALID_KEY_COUNT", None),
            (json!({ "count": "2" }), "INVALID_KEY_COUNT", None),
            (
                json!({ "expiresAt": NOW }),
                "INVALID_KEY_POLICY",
                Some("expiresAt"),
            ),
            (
                json!({ "expiresAt": 9_007_199_254_740_992u64 }),
                "INVALID_KEY_POLICY",
                Some("expiresAt"),
            ),
            (
                json!({ "durationDays": 0 }),
                "INVALID_KEY_POLICY",
                Some("durationDays"),
            ),
            (
                json!({ "durationDays": 36_501 }),
                "INVALID_KEY_POLICY",
                Some("durationDays"),
            ),
            (
                json!({ "requestLimit": 0 }),
                "INVALID_KEY_POLICY",
                Some("requestLimit"),
            ),
            (
                json!({ "requestLimit": -3 }),
                "INVALID_KEY_POLICY",
                Some("requestLimit"),
            ),
            (
                json!({ "enabled": 1 }),
                "INVALID_KEY_POLICY",
                Some("enabled"),
            ),
            (
                json!({ "allowedModels": "gemini-neon" }),
                "INVALID_KEY_POLICY",
                Some("allowedModels"),
            ),
            (
                json!({ "allowedModels": [] }),
                "INVALID_KEY_POLICY",
                Some("allowedModels"),
            ),
            (
                json!({ "allowedModels": [7] }),
                "INVALID_KEY_POLICY",
                Some("allowedModels"),
            ),
            (
                json!({ "allowedModels": ["gemini-neon", "gemini-argon"] }),
                "INVALID_KEY_POLICY",
                Some("allowedModels"),
            ),
            (
                json!({ "allowedModels": ["x".repeat(129)] }),
                "INVALID_KEY_POLICY",
                Some("allowedModels"),
            ),
            (
                json!({ "boundAccountIds": ["bad id"] }),
                "INVALID_KEY_POLICY",
                Some("boundAccountIds"),
            ),
            (
                json!({ "boundAccountIds": vec!["a"; 129] }),
                "INVALID_KEY_POLICY",
                Some("boundAccountIds"),
            ),
            (
                json!({ "expiresAt": NOW + 5, "durationDays": 1 }),
                "KEY_EXPIRY_CONFLICT",
                None,
            ),
            (json!({ "requestCount": 1 }), "UNSUPPORTED_PARAMETER", None),
            (json!([]), "INVALID_JSON", None),
        ] {
            let err = parse_key_create(&body, NOW).unwrap_err();
            assert_eq!(err.code, code, "{body}");
            let got_param = err.to_error_payload()["error"]["param"]
                .as_str()
                .map(str::to_string);
            assert_eq!(got_param.as_deref(), param, "{body}");
        }
    }

    #[test]
    fn patch_treats_null_as_unchanged_and_validates_clear() {
        let patch = parse_key_patch(
            &json!({ "enabled": null, "requestLimit": null, "durationDays": 4, "clear": ["expiresAt", "boundAccountIds"] }),
            NOW,
        )
        .unwrap();
        assert_eq!(patch.set.enabled, None);
        assert_eq!(patch.set.request_limit, None);
        assert_eq!(patch.set.duration_days, Some(4));
        assert_eq!(
            patch.clear.into_iter().collect::<Vec<_>>(),
            [ClearableField::ExpiresAt, ClearableField::BoundAccountIds]
        );
        assert_eq!(
            parse_key_patch(&json!({}), NOW).unwrap(),
            KeyPatch::default()
        );
        for body in [
            json!({ "clear": ["enabled"] }),
            json!({ "clear": ["requestCount"] }),
            json!({ "clear": ["label"] }),
            json!({ "clear": [1] }),
            json!({ "clear": "expiresAt" }),
            json!({ "clear": ["requestLimit", "requestLimit"] }),
            json!({ "requestLimit": 2, "clear": ["requestLimit"] }),
        ] {
            assert_eq!(
                parse_key_patch(&body, NOW).unwrap_err().code,
                "INVALID_CLEAR_FIELD",
                "{body}"
            );
        }
        assert_eq!(
            parse_key_patch(&json!({ "label": "x" }), NOW)
                .unwrap_err()
                .code,
            "UNSUPPORTED_PARAMETER"
        );
    }
}

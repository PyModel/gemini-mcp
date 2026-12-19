//! Passive quota decoder for `ClientGenerateResponse` fields `20` (budgets), `29` (refills),
//! and `33` (timestamp + feature-mode refills), with strict bounds, error isolation, and
//! non-destructive quota snapshot merging.

#![forbid(unsafe_code)]

use serde_json::{Map, Value, json};

use crate::gateway::telemetry::now_iso;
use crate::wire::protobuf::{WireField, parse, read_varint};

const MAX_RESPONSE_BYTES: usize = 1024 * 1024;
const MAX_FIELD_BYTES: usize = 64 * 1024;
const MAX_BUDGET_ITEM_BYTES: usize = 4_096;
const MAX_REFILL_ITEM_BYTES: usize = 2_048;
const MAX_ITEMS: usize = 32;
const MAX_TIMESTAMP_SECONDS: u64 = 253_402_300_799;
const MAX_TIMESTAMP_NANOS: u64 = 999_999_999;
const MAX_INT32: u64 = 0x7fff_ffff;

fn invalid_quota_metadata() -> Value {
    json!({
        "source": "unknown",
        "status": "error",
        "errorCode": "INVALID_QUOTA_METADATA",
        "budgets": [],
        "refills": [],
        "usageRows": [],
        "provider": "google-robin",
        "updatedAt": now_iso(),
    })
}

fn format_timestamp_iso(secs: u64, nanos: u64) -> Result<String, ()> {
    if secs > MAX_TIMESTAMP_SECONDS || nanos > MAX_TIMESTAMP_NANOS {
        return Err(());
    }
    let days = i64::try_from(secs / 86_400).map_err(|_| ())?;
    let rem = secs % 86_400;
    let hh = rem / 3_600;
    let mm = (rem % 3_600) / 60;
    let ss = rem % 60;
    // Howard Hinnant civil-from-days (Gregorian UTC).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = y + i64::from(m <= 2);
    let ms = nanos / 1_000_000;
    Ok(format!(
        "{year:04}-{m:02}-{d:02}T{hh:02}:{mm:02}:{ss:02}.{ms:03}Z"
    ))
}

fn decode_timestamp(payload: &[u8]) -> Result<String, ()> {
    if payload.len() > 128 {
        return Err(());
    }
    let fields = parse(payload).map_err(|_| ())?;
    let mut secs: Option<u64> = None;
    let mut nanos: Option<u64> = None;
    for f in fields {
        match f.number {
            1 => {
                if f.wire != 0 || secs.is_some() {
                    return Err(());
                }
                let (v, n) = read_varint(f.payload, 0).map_err(|_| ())?;
                if n != f.payload.len() {
                    return Err(());
                }
                secs = Some(v);
            }
            2 => {
                if f.wire != 0 || nanos.is_some() {
                    return Err(());
                }
                let (v, n) = read_varint(f.payload, 0).map_err(|_| ())?;
                if n != f.payload.len() {
                    return Err(());
                }
                nanos = Some(v);
            }
            _ => {}
        }
    }
    format_timestamp_iso(secs.unwrap_or(0), nanos.unwrap_or(0))
}

fn decode_f32_le(payload: &[u8]) -> Result<f64, ()> {
    let arr: [u8; 4] = payload.try_into().map_err(|_| ())?;
    let val = f64::from(f32::from_le_bytes(arr));
    if !val.is_finite() || val < 0.0 {
        return Err(());
    }
    Ok(val)
}

fn decode_varint_exact(payload: &[u8], max: u64) -> Result<u64, ()> {
    let (v, n) = read_varint(payload, 0).map_err(|_| ())?;
    if n != payload.len() || v > max {
        return Err(());
    }
    Ok(v)
}

fn decode_field_20(payload: &[u8], budgets: &mut Vec<Value>) -> Result<(), ()> {
    if payload.len() > MAX_FIELD_BYTES {
        return Err(());
    }
    let fields = parse(payload).map_err(|_| ())?;
    let mut idx = 0usize;
    for f in fields {
        if f.number != 1 {
            continue;
        }
        if f.wire != 2 || f.payload.len() > MAX_BUDGET_ITEM_BYTES || budgets.len() >= MAX_ITEMS {
            return Err(());
        }
        let sub = parse(f.payload).map_err(|_| ())?;
        let mut seen_opaque = false;
        let mut unit: Option<u64> = None;
        let mut provider_percent: Option<u64> = None;
        let mut refill_at: Option<String> = None;
        let mut available: Option<f64> = None;
        let mut max_val: Option<f64> = None;
        for sf in sub {
            match sf.number {
                1 => {
                    if sf.wire != 2 || seen_opaque {
                        return Err(());
                    }
                    seen_opaque = true;
                }
                2 => {
                    if sf.wire != 0 || unit.is_some() {
                        return Err(());
                    }
                    unit = Some(decode_varint_exact(sf.payload, MAX_INT32)?);
                }
                4 => {
                    if sf.wire != 0 || provider_percent.is_some() {
                        return Err(());
                    }
                    provider_percent = Some(decode_varint_exact(sf.payload, 100)?);
                }
                5 => {
                    if sf.wire != 2 || refill_at.is_some() {
                        return Err(());
                    }
                    refill_at = Some(decode_timestamp(sf.payload)?);
                }
                7 => {
                    if sf.wire != 5 || available.is_some() {
                        return Err(());
                    }
                    available = Some(decode_f32_le(sf.payload)?);
                }
                8 => {
                    if sf.wire != 5 || max_val.is_some() {
                        return Err(());
                    }
                    max_val = Some(decode_f32_le(sf.payload)?);
                }
                _ => {}
            }
        }
        if unit.is_none()
            && provider_percent.is_none()
            && refill_at.is_none()
            && available.is_none()
            && max_val.is_none()
        {
            idx += 1;
            continue;
        }
        let remaining_percent = match (available, max_val) {
            (Some(a), Some(m)) if m > 0.0 && a <= m => Some(((a / m) * 10_000.0).round() / 100.0),
            _ => None,
        };
        budgets.push(json!({
            "unit": unit,
            "providerPercent": provider_percent,
            "refillAt": refill_at,
            "available": available,
            "max": max_val,
            "remainingPercent": remaining_percent,
            "sourcePath": format!("clientGenerateResponse.20.1[{idx}]"),
            "scope": "unknown",
        }));
        idx += 1;
    }
    Ok(())
}

fn decode_field_29(payload: &[u8], refills: &mut Vec<Value>) -> Result<(), ()> {
    if payload.len() > MAX_FIELD_BYTES {
        return Err(());
    }
    let fields = parse(payload).map_err(|_| ())?;
    let mut idx = 0usize;
    for f in fields {
        if f.number != 2 {
            continue;
        }
        if f.wire != 2 || f.payload.len() > MAX_REFILL_ITEM_BYTES || refills.len() >= MAX_ITEMS {
            return Err(());
        }
        let sub = parse(f.payload).map_err(|_| ())?;
        let mut refill_at: Option<String> = None;
        let mut action: Option<u64> = None;
        for sf in sub {
            match sf.number {
                1 => {
                    if sf.wire != 2 || refill_at.is_some() {
                        return Err(());
                    }
                    refill_at = Some(decode_timestamp(sf.payload)?);
                }
                2 => {
                    if sf.wire != 0 || action.is_some() {
                        return Err(());
                    }
                    action = Some(decode_varint_exact(sf.payload, MAX_INT32)?);
                }
                _ => {}
            }
        }
        if let Some(ra) = refill_at {
            refills.push(json!({
                "refillAt": ra,
                "action": action,
                "sourcePath": format!("clientGenerateResponse.29.2[{idx}]"),
            }));
        }
        idx += 1;
    }
    Ok(())
}

fn decode_field_33(payload: &[u8], refills: &mut Vec<Value>) -> Result<(), ()> {
    if payload.len() > MAX_FIELD_BYTES {
        return Err(());
    }
    let fields = parse(payload).map_err(|_| ())?;
    let mut seen_six = false;
    for f in fields {
        match f.number {
            6 => {
                if f.wire != 2 || seen_six || refills.len() >= MAX_ITEMS {
                    return Err(());
                }
                seen_six = true;
                let ra = decode_timestamp(f.payload)?;
                refills.push(json!({
                    "sourcePath": "clientGenerateResponse.33.6",
                    "refillAt": ra,
                }));
            }
            4 => {
                if f.wire != 2
                    || f.payload.len() > MAX_REFILL_ITEM_BYTES
                    || refills.len() >= MAX_ITEMS
                {
                    return Err(());
                }
                let sub = parse(f.payload).map_err(|_| ())?;
                let mut feature_mode: Option<u64> = None;
                let mut refill_at: Option<String> = None;
                for sf in sub {
                    match sf.number {
                        1 => {
                            if sf.wire != 0 || feature_mode.is_some() {
                                return Err(());
                            }
                            feature_mode = Some(decode_varint_exact(sf.payload, MAX_INT32)?);
                        }
                        2 => {
                            if sf.wire != 2 || refill_at.is_some() {
                                return Err(());
                            }
                            refill_at = Some(decode_timestamp(sf.payload)?);
                        }
                        _ => {}
                    }
                }
                if let Some(ra) = refill_at {
                    refills.push(json!({
                        "featureMode": feature_mode,
                        "refillAt": ra,
                        "sourcePath": "clientGenerateResponse.33.4.2",
                    }));
                }
            }
            _ => {}
        }
    }
    Ok(())
}

/// Decodes passive quota fields `20`, `29`, and `33` from a `ClientGenerateResponse` payload.
/// Returns `None` when none of those fields are present or both decoded lists are empty.
/// Any parse/bound error is isolated into an `INVALID_QUOTA_METADATA` observation.
#[must_use]
pub fn decode_passive_quota(payload: &[u8]) -> Option<Value> {
    if payload.len() > MAX_RESPONSE_BYTES {
        return Some(invalid_quota_metadata());
    }
    let Ok(fields) = parse(payload) else {
        return Some(invalid_quota_metadata());
    };
    decode_passive_quota_fields(&fields)
}

/// Decodes passive quota fields `20`, `29`, `33` from pre-parsed `ClientGenerateResponse` fields.
#[must_use]
pub fn decode_passive_quota_fields(fields: &[WireField<'_>]) -> Option<Value> {
    let mut f20: Option<&[u8]> = None;
    let mut f29: Option<&[u8]> = None;
    let mut f33: Option<&[u8]> = None;

    for f in fields {
        match f.number {
            20 => {
                if f.wire != 2 || f20.is_some() {
                    return Some(invalid_quota_metadata());
                }
                f20 = Some(f.payload);
            }
            29 => {
                if f.wire != 2 || f29.is_some() {
                    return Some(invalid_quota_metadata());
                }
                f29 = Some(f.payload);
            }
            33 => {
                if f.wire != 2 || f33.is_some() {
                    return Some(invalid_quota_metadata());
                }
                f33 = Some(f.payload);
            }
            _ => {}
        }
    }

    if f20.is_none() && f29.is_none() && f33.is_none() {
        return None;
    }

    let mut budgets = Vec::new();
    let mut refills = Vec::new();
    if let Some(p) = f20
        && decode_field_20(p, &mut budgets).is_err()
    {
        return Some(invalid_quota_metadata());
    }
    if let Some(p) = f29
        && decode_field_29(p, &mut refills).is_err()
    {
        return Some(invalid_quota_metadata());
    }
    if let Some(p) = f33
        && decode_field_33(p, &mut refills).is_err()
    {
        return Some(invalid_quota_metadata());
    }
    if budgets.is_empty() && refills.is_empty() {
        return None;
    }
    let now = now_iso();
    let remaining_percent = if budgets.len() == 1 {
        budgets
            .first()
            .and_then(|b| b.get("remainingPercent"))
            .cloned()
            .unwrap_or(Value::Null)
    } else {
        Value::Null
    };
    let mut out = Map::new();
    out.insert("source".into(), Value::String("official".into()));
    out.insert("status".into(), Value::String("ok".into()));
    out.insert("provider".into(), Value::String("google-robin".into()));
    out.insert("updatedAt".into(), Value::String(now.clone()));
    if !budgets.is_empty() {
        out.insert("budgetsUpdatedAt".into(), Value::String(now.clone()));
    }
    if !refills.is_empty() {
        out.insert("refillsUpdatedAt".into(), Value::String(now));
    }
    out.insert("remainingPercent".into(), remaining_percent);
    out.insert("budgets".into(), Value::Array(budgets));
    out.insert("refills".into(), Value::Array(refills));
    out.insert("usageRows".into(), Value::Array(Vec::new()));
    Some(Value::Object(out))
}

fn preserved_refill_key(entry: &Value) -> Option<(u8, u64)> {
    match entry.get("featureMode") {
        None | Some(Value::Null) => Some((0, 0)),
        Some(v) => v.as_u64().map(|mode| (1, mode)),
    }
}

/// Retains the earliest in-window prior refill per mode absent from `incoming` when a refill-only
/// update preserves a zero budget, stamping the original refill observation time onto each
/// preserved entry so its 24h routing cap cannot be renewed by a newer `refillsUpdatedAt`.
fn preserve_refill_evidence(
    incoming: &mut Vec<Value>,
    prior: &[Value],
    observed_ms: u64,
    prior_refills_observed_iso: Option<&str>,
) {
    let incoming_keys: std::collections::BTreeSet<(u8, u64)> =
        incoming.iter().filter_map(preserved_refill_key).collect();
    let max_at = observed_ms.saturating_add(crate::gateway::pool::QUOTA_REFILL_MAX_COOLDOWN_MS);
    let mut earliest: std::collections::BTreeMap<(u8, u64), (u64, Value)> =
        std::collections::BTreeMap::new();
    for entry in prior {
        let Some(key) = preserved_refill_key(entry) else {
            continue;
        };
        if incoming_keys.contains(&key) {
            continue;
        }
        let Some(at) = entry
            .get("refillAt")
            .and_then(Value::as_str)
            .and_then(crate::gateway::pool::parse_iso_timestamp_ms)
            .filter(|at| *at > observed_ms && *at <= max_at)
        else {
            continue;
        };
        match earliest.get(&key) {
            Some((prev_at, _)) if *prev_at <= at => {}
            _ => {
                let mut cloned = entry.clone();
                if let (Some(obj), Some(orig_iso)) =
                    (cloned.as_object_mut(), prior_refills_observed_iso)
                    && obj.get("observedAt").and_then(Value::as_str).is_none()
                {
                    obj.insert("observedAt".into(), Value::String(orig_iso.to_string()));
                }
                earliest.insert(key, (at, cloned));
            }
        }
    }
    for (_, (_, entry)) in earliest {
        incoming.push(entry);
    }
}

/// Merges an incoming quota observation into an existing account `quota` snapshot without
/// clobbering non-empty `budgets`, `refills`, or `usageRows` with empty arrays.
#[must_use]
pub fn merge_quota_observation(prior: Option<&Value>, incoming: &Value) -> Value {
    let prior_budget_observed_ms = prior
        .and_then(Value::as_object)
        .and_then(|p| p.get("budgetsUpdatedAt").or_else(|| p.get("updatedAt")))
        .and_then(Value::as_str)
        .and_then(crate::gateway::pool::parse_iso_timestamp_ms);
    let prior_refills_observed_iso = prior
        .and_then(Value::as_object)
        .and_then(|p| p.get("refillsUpdatedAt").or_else(|| p.get("updatedAt")))
        .and_then(Value::as_str)
        .map(str::to_string);
    let mut merged = prior
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    let Some(inc) = incoming.as_object() else {
        return Value::Object(merged);
    };
    let now = inc
        .get("updatedAt")
        .and_then(Value::as_str)
        .map_or_else(now_iso, str::to_string);

    for key in [
        "source",
        "status",
        "provider",
        "rpc",
        "errorCode",
        "errorMessage",
    ] {
        if let Some(v) = inc.get(key) {
            merged.insert(key.into(), v.clone());
        }
    }
    merged.insert("updatedAt".into(), Value::String(now.clone()));
    if let Some(la) = inc.get("lastAttemptAt") {
        merged.insert("lastAttemptAt".into(), la.clone());
    }

    let mut budgets_replaced = false;
    for (arr_key, ts_key) in [
        ("budgets", "budgetsUpdatedAt"),
        ("refills", "refillsUpdatedAt"),
        ("usageRows", "usageRowsUpdatedAt"),
    ] {
        let incoming_non_empty = inc
            .get(arr_key)
            .and_then(Value::as_array)
            .is_some_and(|a| !a.is_empty());
        if incoming_non_empty {
            let inc_ts_val = inc
                .get(ts_key)
                .or_else(|| inc.get("updatedAt"))
                .cloned()
                .unwrap_or_else(|| Value::String(now.clone()));
            let existing_ms = merged
                .get(ts_key)
                .and_then(Value::as_str)
                .and_then(crate::gateway::pool::parse_iso_timestamp_ms);
            let incoming_ms = inc_ts_val
                .as_str()
                .and_then(crate::gateway::pool::parse_iso_timestamp_ms);
            let newer_or_equal = match (existing_ms, incoming_ms) {
                (Some(ex), Some(im)) => im >= ex,
                (None, _) | (Some(_), None) => true,
            };
            if newer_or_equal {
                if arr_key == "refills" {
                    let mut refills = inc
                        .get(arr_key)
                        .and_then(Value::as_array)
                        .cloned()
                        .unwrap_or_default();
                    let retained_zero_budget = !budgets_replaced
                        && merged
                            .get("budgets")
                            .and_then(Value::as_array)
                            .and_then(|a| a.first())
                            .is_some_and(crate::gateway::pool::budget_is_zero);
                    if retained_zero_budget
                        && let Some(observed_ms) = prior_budget_observed_ms
                        && incoming_ms.is_none_or(|im| {
                            im < observed_ms
                                .saturating_add(crate::gateway::pool::QUOTA_REFILL_MAX_COOLDOWN_MS)
                        })
                        && let Some(prior_refills) =
                            merged.get("refills").and_then(Value::as_array).cloned()
                    {
                        preserve_refill_evidence(
                            &mut refills,
                            &prior_refills,
                            observed_ms,
                            prior_refills_observed_iso.as_deref(),
                        );
                    }
                    merged.insert(arr_key.into(), Value::Array(refills));
                } else if let Some(arr) = inc.get(arr_key) {
                    merged.insert(arr_key.into(), arr.clone());
                }
                merged.insert(ts_key.into(), inc_ts_val);
                if arr_key == "budgets" {
                    budgets_replaced = true;
                }
            }
        } else {
            merged
                .entry(arr_key.to_string())
                .or_insert_with(|| Value::Array(Vec::new()));
        }
    }

    let budgets_len = merged
        .get("budgets")
        .and_then(Value::as_array)
        .map_or(0, Vec::len);
    if budgets_len == 1 {
        let pct = merged
            .get("budgets")
            .and_then(Value::as_array)
            .and_then(|a| a.first())
            .and_then(|b| b.get("remainingPercent"))
            .cloned()
            .unwrap_or(Value::Null);
        merged.insert("remainingPercent".into(), pct);
    } else if let Some(p) = inc.get("remainingPercent").filter(|v| !v.is_null()) {
        merged.insert("remainingPercent".into(), p.clone());
    } else if budgets_replaced {
        merged.insert("remainingPercent".into(), Value::Null);
    } else {
        merged
            .entry("remainingPercent".to_string())
            .or_insert(Value::Null);
    }

    Value::Object(merged)
}

/// Per-turn passive quota frame collector enforcing the 16-frame cap and merging official
/// observations for persistence on turn success.
#[derive(Debug, Default)]
pub struct PassiveQuotaCollector {
    frames: usize,
    merged: Option<Value>,
}

impl PassiveQuotaCollector {
    pub fn observe(&mut self, obs: Option<Value>) {
        let Some(obs) = obs else {
            return;
        };
        self.frames = self.frames.saturating_add(1);
        if self.frames > 16 {
            self.merged = None;
            return;
        }
        if obs.get("source").and_then(Value::as_str) == Some("official") {
            self.merged = Some(merge_quota_observation(self.merged.as_ref(), &obs));
        }
    }

    pub fn persist(
        &mut self,
        store_mu: &std::sync::Mutex<crate::gateway::state::StateStore>,
        accounts_mu: &std::sync::Mutex<crate::gateway::accounts::AccountManager>,
        account_id: &str,
        expected_cred_gen: u64,
    ) {
        let Some(obs) = self.merged.take() else {
            return;
        };
        if let (Ok(mut st), Ok(accts)) = (store_mu.lock(), accounts_mu.lock())
            && accts.credential_generation(account_id) == expected_cred_gen
        {
            accts.record_quota_deferred(&mut st, account_id, &obs);
        }
    }
}

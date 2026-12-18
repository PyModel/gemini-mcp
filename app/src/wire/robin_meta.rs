//! ROBIN metadata codecs: `GetUserStatus` (subscription tier) and `GetUsageInfo` (multi-window
//! quota & refresh windows).

use crate::wire::protobuf::{ProtoError, length_delimited, parse};
use crate::wire::robin::{
    RequestMetadataOptions, build_request_metadata, decode_scalar_from_fields, encode_grpc_frame,
};

#[derive(Debug, Clone, PartialEq)]
pub struct DecodedSubscription {
    pub tier: String,
    pub policy: Option<String>,
    pub native_tier: Option<u64>,
    pub native_tier_name: Option<&'static str>,
    pub is_forced: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct DecodedUsageRow {
    pub label: String,
    pub used_percent: f64,
    pub window_refresh_secs: Option<u64>,
    pub remaining: Option<u64>,
    pub max_units: Option<u64>,
    pub help_title: Option<String>,
    pub help_items: Vec<String>,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct DecodedUsageInfo {
    pub plan_tier: Option<String>,
    pub rows: Vec<DecodedUsageRow>,
}

/// Builds a gRPC `GetUserStatus` request payload (requesting capability `529` for subscription tier).
pub fn build_user_status_wire() -> Result<Vec<u8>, ProtoError> {
    let meta = build_request_metadata(&RequestMetadataOptions {
        client_type: 21,
        language_code: Some("en".into()),
        interface_language_code: Some("en".into()),
        ui_source: Some(1),
        subscription_tier_capability: true,
        ..Default::default()
    })?;
    let body = length_delimited(1, &meta)?;
    encode_grpc_frame(&body)
}

/// Builds a gRPC `GetUsageInfo` request payload (empty framed protobuf).
pub fn build_usage_info_wire() -> Result<Vec<u8>, ProtoError> {
    encode_grpc_frame(&[])
}

fn native_tier_name(code: u64) -> Option<&'static str> {
    match code {
        0 => Some("TIER_UNSPECIFIED"),
        1 => Some("BASIC_USER"),
        2 => Some("TIER1"),
        3 => Some("TIER2"),
        4 => Some("LITE_USER"),
        5 => Some("TIER_NEON"),
        _ => None,
    }
}

fn map_plan_tier(code: u64, policy: Option<&str>) -> String {
    if let Some(p) = policy {
        let lc = p.to_ascii_lowercase();
        if lc.contains("ultra") && lc.contains("neon") && matches!(code, 0 | 3 | 5) {
            return "ultra_neon".into();
        }
    }
    match code {
        1 => return "free".into(),
        2 => return "pro".into(),
        3 => return "ultra".into(),
        4 => return "plus".into(),
        5 => return "ultra_neon".into(),
        _ => {}
    }
    if let Some(p) = policy {
        let lc = p.to_ascii_lowercase();
        if lc.contains("ultra") && lc.contains("neon") {
            return "ultra_neon".into();
        }
        if lc.contains("ultra") {
            return "ultra".into();
        }
        if lc.contains("pro") {
            return "pro".into();
        }
        if lc.contains("plus") {
            return "plus".into();
        }
    }
    "unknown".into()
}

/// Decodes a `GetUserStatus` protobuf response into the normalized subscription tier.
pub fn decode_user_status(bytes: &[u8]) -> Result<DecodedSubscription, ProtoError> {
    let fields = parse(bytes)?;
    let tier_code = decode_scalar_from_fields(&fields, 21)?;
    let is_forced = decode_scalar_from_fields(&fields, 29)?.is_some_and(|v| v != 0);
    let mut policy = None;
    for f in fields.iter().filter(|f| f.number == 34 && f.wire == 2) {
        if let Ok(sub) = parse(f.payload)
            && let Some(p) = sub.iter().find(|sf| sf.number == 1 && sf.wire == 2)
            && let Ok(s) = std::str::from_utf8(p.payload)
            && !s.is_empty()
        {
            policy = Some(s.to_string());
            break;
        }
    }
    let code = tier_code.unwrap_or(0);
    let tier = map_plan_tier(code, policy.as_deref());
    Ok(DecodedSubscription {
        tier,
        policy,
        native_tier: tier_code,
        native_tier_name: tier_code.and_then(native_tier_name),
        is_forced,
    })
}

fn decode_usage_help(payload: &[u8]) -> (Option<String>, Vec<String>) {
    let Ok(hf) = parse(payload) else {
        return (None, Vec::new());
    };
    let title = hf
        .iter()
        .find(|f| f.number == 1 && f.wire == 2)
        .and_then(|f| std::str::from_utf8(f.payload).ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let items: Vec<String> = hf
        .iter()
        .filter(|f| f.number == 2 && f.wire == 2)
        .filter_map(|f| std::str::from_utf8(f.payload).ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect();
    (title, items)
}

/// Decodes a `GetUsageInfo` protobuf response into live usage percentage & refresh-window rows.
/// Iterates every `row.2` window inside each `root.3` pool group and rejects out-of-range
/// fractions (`> 1.0` or negative/non-finite) instead of silently clamping.
pub fn decode_usage_info(bytes: &[u8]) -> Result<DecodedUsageInfo, ProtoError> {
    let fields = parse(bytes)?;
    let plan_tier = decode_scalar_from_fields(&fields, 2)?
        .map(|code| map_plan_tier(code, None))
        .filter(|t| t != "unknown");
    let mut rows = Vec::new();
    for entry in fields.iter().filter(|f| f.number == 3 && f.wire == 2) {
        let Ok(ef) = parse(entry.payload) else {
            continue;
        };
        for window in ef.iter().filter(|f| f.number == 2 && f.wire == 2) {
            let Ok(wf) = parse(window.payload) else {
                continue;
            };
            let label = wf
                .iter()
                .find(|f| f.number == 3 && f.wire == 2)
                .and_then(|f| std::str::from_utf8(f.payload).ok())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string);
            let mut used_frac = None;
            for f in wf.iter().filter(|f| f.number == 2 && f.wire == 5) {
                if let Ok(arr) = <[u8; 4]>::try_from(f.payload) {
                    let val = f64::from(f32::from_le_bytes(arr));
                    if !val.is_finite() || !(0.0..=1.0).contains(&val) {
                        return Err(ProtoError::new("Usage fraction out of range"));
                    }
                    used_frac = Some(val);
                    break;
                }
            }
            let refresh_secs = wf
                .iter()
                .find(|f| f.number == 1 && f.wire == 2)
                .and_then(|f| parse(f.payload).ok())
                .and_then(|tf| decode_scalar_from_fields(&tf, 1).ok().flatten());
            let remaining = decode_scalar_from_fields(&wf, 5).ok().flatten();
            let max_units = decode_scalar_from_fields(&wf, 6).ok().flatten();
            let (help_title, help_items) = wf
                .iter()
                .find(|f| f.number == 4 && f.wire == 2)
                .map_or((None, Vec::new()), |f| decode_usage_help(f.payload));
            if let (Some(label), Some(frac)) = (label, used_frac) {
                let pct = ((frac * 1000.0).round() / 10.0).clamp(0.0, 100.0);
                rows.push(DecodedUsageRow {
                    label,
                    used_percent: pct,
                    window_refresh_secs: refresh_secs,
                    remaining,
                    max_units,
                    help_title,
                    help_items,
                });
            }
        }
    }
    rows.sort_by_key(|r| match r.label.to_ascii_lowercase().as_str() {
        "current usage" => 0u8,
        "weekly limit" => 1u8,
        _ => 2u8,
    });
    Ok(DecodedUsageInfo { plan_tier, rows })
}

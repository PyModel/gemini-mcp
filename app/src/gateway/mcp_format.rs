//! HTTP `/mcp` inline media result formatters (size-capped) and sanitized pool-level
//! `gemini_quota` summary.

use std::collections::BTreeMap;

use serde_json::{Map, Value, json};

use crate::gateway::error::GatewayFault;
use crate::gateway::image_gen::GeneratedImage;
use crate::gateway::music_gen::GeneratedMusic;
use crate::gateway::pool::AvailabilitySummary;
use crate::gateway::video_gen::GeneratedVideo;

pub const MAX_HTTP_MCP_INLINE_IMAGE_BYTES: usize = 10 * 1024 * 1024;
pub const MAX_HTTP_MCP_INLINE_MUSIC_BYTES: usize = 5 * 1024 * 1024;
pub const MAX_HTTP_MCP_INLINE_VIDEO_BYTES: usize = 5_767_168;
pub const MAX_HTTP_MCP_TOTAL_RESPONSE_BYTES: usize = 8 * 1024 * 1024 - 64 * 1024;

/// RFC 3986 path-segment percent encoding (encodes space as `%20`, never `+`).
fn percent_encode_uri_segment(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for &b in input.as_bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~') {
            out.push(char::from(b));
        } else {
            use std::fmt::Write;
            let _ = write!(out, "%{b:02X}");
        }
    }
    out
}

fn measure_json_rpc_envelope_bytes(rpc_id: &Value, content: &[Value], meta: &Value) -> usize {
    serde_json::to_vec(&json!({
        "jsonrpc": "2.0",
        "id": rpc_id,
        "result": { "content": content, "_meta": meta },
    }))
    .map_or(usize::MAX, |v| v.len())
}

const MAX_WINDOWS_PER_TIER: usize = 16;

fn is_account_disabled_for_quota(acc: &Value) -> bool {
    if acc.get("enabled").and_then(Value::as_bool) == Some(false) {
        return true;
    }
    acc.get("status")
        .and_then(Value::as_str)
        .is_some_and(|s| s.trim().eq_ignore_ascii_case("disabled"))
}

fn quota_tier_sort_rank(tier: &str) -> u8 {
    match tier {
        "ultra_neon" => 0,
        "ultra" => 1,
        "pro" => 2,
        "plus" => 3,
        "free" => 4,
        "unknown" => 5,
        _ => 99,
    }
}

fn normalize_window_key(raw: &str) -> String {
    let mut out = String::new();
    let mut prev_sep = false;
    for ch in raw.trim().chars() {
        if ch.is_whitespace() || ch == '_' || ch == '-' {
            if !out.is_empty() && !prev_sep {
                out.push(' ');
                prev_sep = true;
            }
        } else {
            for lc in ch.to_lowercase() {
                out.push(lc);
            }
            prev_sep = false;
        }
    }
    out.trim().to_string()
}

fn clamp_pct_i64(v: f64) -> i64 {
    #[expect(
        clippy::cast_possible_truncation,
        reason = "v is clamped to 0.0..=100.0 before rounding"
    )]
    let n = v.clamp(0.0, 100.0).round() as i64;
    n.clamp(0, 100)
}

#[derive(Default)]
struct WindowAgg {
    label: String,
    sort_group: u8,
    order: usize,
    count: usize,
    sum: f64,
    min: f64,
    max: f64,
}

struct TierQuotaSummary {
    tier: String,
    account_count: usize,
    snapshot_count: usize,
    windows: Vec<Value>,
    remaining_avg: Option<i64>,
    remaining_min: Option<i64>,
    remaining_count: usize,
}

fn collect_per_tier_quota(accounts: &[Value]) -> (usize, usize, Vec<TierQuotaSummary>) {
    let mut by_tier: BTreeMap<String, Vec<&Value>> = BTreeMap::new();
    let mut enabled_total = 0usize;
    let mut total_snapshots = 0usize;

    for acc in accounts {
        if is_account_disabled_for_quota(acc) {
            continue;
        }
        enabled_total += 1;
        let tier = acc
            .pointer("/subscription/tier")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map_or_else(|| "unknown".to_string(), str::to_lowercase);
        by_tier.entry(tier).or_default().push(acc);
    }

    let mut tier_keys: Vec<String> = by_tier.keys().cloned().collect();
    tier_keys.sort_by(|a, b| {
        quota_tier_sort_rank(a)
            .cmp(&quota_tier_sort_rank(b))
            .then_with(|| a.cmp(b))
    });

    let mut summaries = Vec::with_capacity(tier_keys.len());
    for tier in tier_keys {
        let Some(group) = by_tier.get(&tier) else {
            continue;
        };
        let mut snap_count = 0usize;
        let mut rem_count = 0usize;
        let mut rem_sum = 0.0_f64;
        let mut rem_min = f64::INFINITY;
        let mut win_map: BTreeMap<String, WindowAgg> = BTreeMap::new();
        let mut unknown_counter = 0usize;
        let mut next_order = 0usize;

        for acc in group {
            let Some(q) = acc.get("quota") else {
                continue;
            };
            let pct = q.get("remainingPercent").and_then(Value::as_f64);
            let rows = q.get("usageRows").and_then(Value::as_array);
            let has_rows = rows.is_some_and(|a| !a.is_empty());
            let has_budgets = q
                .get("budgets")
                .and_then(Value::as_array)
                .is_some_and(|a| !a.is_empty());
            let is_official = q.get("source").and_then(Value::as_str) == Some("official");
            if pct.is_some() || has_rows || has_budgets || is_official {
                snap_count += 1;
                total_snapshots += 1;
            }
            if let Some(p) = pct
                && p.is_finite()
                && (0.0..=100.0).contains(&p)
            {
                rem_count += 1;
                rem_sum += p;
                if p < rem_min {
                    rem_min = p;
                }
            }
            if let Some(rows) = rows {
                let mut acct_windows: BTreeMap<String, f64> = BTreeMap::new();
                for row in rows {
                    let Some(raw_pct) = row.get("providerPercent").and_then(Value::as_f64) else {
                        continue;
                    };
                    if !raw_pct.is_finite() || !(0.0..=100.0).contains(&raw_pct) {
                        continue;
                    }
                    let meaning = row
                        .get("percentMeaning")
                        .and_then(Value::as_str)
                        .unwrap_or("remaining");
                    let remaining = match meaning {
                        "remaining" => raw_pct,
                        "used" => 100.0 - raw_pct,
                        _ => continue,
                    };
                    let raw_label = row.get("label").and_then(Value::as_str).unwrap_or("");
                    let key = normalize_window_key(raw_label);
                    acct_windows
                        .entry(key)
                        .and_modify(|v| *v = v.min(remaining))
                        .or_insert(remaining);
                }
                for (key, remaining) in acct_windows {
                    if !win_map.contains_key(&key) {
                        let is_canonical = matches!(key.as_str(), "current usage" | "weekly limit");
                        if !is_canonical && unknown_counter >= MAX_WINDOWS_PER_TIER {
                            continue;
                        }
                        let (label, sort_group) = match key.as_str() {
                            "current usage" => ("Current usage".to_string(), 0u8),
                            "weekly limit" => ("Weekly limit".to_string(), 1u8),
                            _ => {
                                unknown_counter += 1;
                                (format!("Usage window {unknown_counter}"), 2u8)
                            }
                        };
                        let order = next_order;
                        next_order += 1;
                        win_map.insert(
                            key.clone(),
                            WindowAgg {
                                label,
                                sort_group,
                                order,
                                count: 0,
                                sum: 0.0,
                                min: f64::INFINITY,
                                max: f64::NEG_INFINITY,
                            },
                        );
                    }
                    if let Some(agg) = win_map.get_mut(&key) {
                        agg.count += 1;
                        agg.sum += remaining;
                        if remaining < agg.min {
                            agg.min = remaining;
                        }
                        if remaining > agg.max {
                            agg.max = remaining;
                        }
                    }
                }
            }
        }

        let mut aggs: Vec<WindowAgg> = win_map.into_values().collect();
        aggs.sort_by_key(|a| (a.sort_group, a.order));
        aggs.truncate(MAX_WINDOWS_PER_TIER);
        let windows: Vec<Value> = aggs
            .into_iter()
            .filter(|a| a.count > 0)
            .map(|a| {
                let denom = f64::from(u32::try_from(a.count).unwrap_or(u32::MAX));
                let min_v = clamp_pct_i64(a.min);
                let max_v = clamp_pct_i64(a.max).max(min_v);
                let avg_v = clamp_pct_i64(a.sum / denom).clamp(min_v, max_v);
                json!({
                    "label": a.label,
                    "accountCount": a.count,
                    "avgRemainingPercent": avg_v,
                    "minRemainingPercent": min_v,
                    "maxRemainingPercent": max_v,
                })
            })
            .collect();

        let (remaining_avg, remaining_min) = if rem_count > 0 {
            let denom = f64::from(u32::try_from(rem_count).unwrap_or(u32::MAX));
            let min_v = clamp_pct_i64(rem_min);
            let avg_v = clamp_pct_i64(rem_sum / denom).max(min_v);
            (Some(avg_v), Some(min_v))
        } else {
            (None, None)
        };

        summaries.push(TierQuotaSummary {
            tier,
            account_count: group.len(),
            snapshot_count: snap_count,
            windows,
            remaining_avg,
            remaining_min,
            remaining_count: rem_count,
        });
    }

    (enabled_total, total_snapshots, summaries)
}

/// Sanitized pool-level quota summary for Gateway `POST /mcp`.
/// Never exposes emails, labels, tokens, or account IDs.
#[must_use]
pub fn format_gateway_pool_quota_summary(
    version: &str,
    ready: bool,
    avail: &AvailabilitySummary,
    accounts: &[Value],
) -> String {
    let (enabled_total, snapshot_count, tiers) = collect_per_tier_quota(accounts);
    let mut lines = vec![
        format!("Gemini Gateway Pool Status (v{version})"),
        format!("- Ready: {}", if ready { "yes" } else { "no" }),
        format!(
            "- Eligible accounts: {} / {} total ({} verified)",
            avail.eligible_accounts, enabled_total, avail.verified_accounts
        ),
    ];
    if !tiers.is_empty() {
        let tier_list = tiers
            .iter()
            .map(|t| format!("{}: {}", t.tier, t.account_count))
            .collect::<Vec<_>>()
            .join(", ");
        lines.push(format!("- Subscription tiers: {tier_list}"));
    }
    if snapshot_count > 0 {
        lines.push(format!(
            "- Saved quota snapshots: {snapshot_count} account(s) recorded"
        ));
        for t in &tiers {
            if !t.windows.is_empty() {
                let parts: Vec<String> = t
                    .windows
                    .iter()
                    .filter_map(|w| {
                        let label = w.get("label").and_then(Value::as_str)?;
                        let w_cnt = w.get("accountCount").and_then(Value::as_u64)?;
                        let avg = w.get("avgRemainingPercent").and_then(Value::as_i64)?;
                        let min = w.get("minRemainingPercent").and_then(Value::as_i64)?;
                        let scope = if usize::try_from(w_cnt).ok() == Some(t.account_count) {
                            String::new()
                        } else {
                            format!(" [{w_cnt}/{}]", t.account_count)
                        };
                        if w_cnt == 1 {
                            Some(format!("{label}{scope} {avg}% left"))
                        } else {
                            Some(format!("{label}{scope} avg {avg}% (min {min}%)"))
                        }
                    })
                    .collect();
                let snap_tag = if t.snapshot_count == t.account_count {
                    format!("{} acc", t.snapshot_count)
                } else {
                    format!("{}/{} acc", t.snapshot_count, t.account_count)
                };
                lines.push(format!(
                    "- Quota [{}] ({snap_tag}): {}",
                    t.tier,
                    parts.join(", ")
                ));
            } else if let (Some(avg), Some(min)) = (t.remaining_avg, t.remaining_min) {
                let snap_tag = if t.remaining_count == t.account_count {
                    format!("{} acc", t.remaining_count)
                } else {
                    format!("{}/{} acc", t.remaining_count, t.account_count)
                };
                if t.remaining_count == 1 {
                    lines.push(format!("- Quota [{}] ({snap_tag}): {avg}% left", t.tier));
                } else {
                    lines.push(format!(
                        "- Quota [{}] ({snap_tag}): avg {avg}% (min {min}%)",
                        t.tier
                    ));
                }
            }
        }
    } else {
        lines.push(
            "- Saved quota snapshots: none recorded yet (refresh in /admin Accounts to fetch live Google usage)"
                .into(),
        );
    }
    lines.join("\n")
}

/// Sanitized pool-level quota JSON for `gemini_quota` `structuredContent`.
/// Never exposes emails, labels, tokens, or account IDs.
#[must_use]
pub(crate) fn format_gateway_pool_quota_structured(
    version: &str,
    ready: bool,
    avail: &AvailabilitySummary,
    accounts: &[Value],
) -> Value {
    let (enabled_total, snapshot_count, tiers) = collect_per_tier_quota(accounts);
    let tiers_json: Vec<Value> = tiers
        .into_iter()
        .map(|t| {
            json!({
                "tier": t.tier,
                "accountCount": t.account_count,
                "snapshotCount": t.snapshot_count,
                "windows": t.windows,
                "remainingPercentAvg": t.remaining_avg,
                "remainingPercentMin": t.remaining_min,
                "remainingPercentCount": t.remaining_count,
            })
        })
        .collect();
    json!({
        "version": version,
        "ready": ready,
        "eligibleAccounts": avail.eligible_accounts,
        "totalAccounts": enabled_total,
        "verifiedAccounts": avail.verified_accounts,
        "snapshotCount": snapshot_count,
        "tiers": tiers_json,
    })
}

/// Formats `gemini_generate_image` MCP result enforcing the 10 MiB inline limit.
pub(crate) fn format_mcp_image_result(img: &GeneratedImage) -> Result<Value, GatewayFault> {
    if img.bytes_len > MAX_HTTP_MCP_INLINE_IMAGE_BYTES {
        return Err(GatewayFault::new("MCP_IMAGE_RESPONSE_TOO_LARGE", 502)
            .with_generation_committed(true)
            .with_public_message(format!(
                "Generated image ({} bytes) exceeds HTTP /mcp inline delivery limit ({MAX_HTTP_MCP_INLINE_IMAGE_BYTES} bytes).",
                img.bytes_len
            )));
    }
    let meta_line = match img.attribution.as_deref().filter(|s| !s.is_empty()) {
        Some(attr) => format!(
            "Generated image ({}x{}, {}, {} bytes) | {attr}",
            img.width, img.height, img.mime_type, img.bytes_len
        ),
        None => format!(
            "Generated image ({}x{}, {}, {} bytes)",
            img.width, img.height, img.mime_type, img.bytes_len
        ),
    };
    let mut meta = Map::new();
    meta.insert("model".into(), Value::String(img.model.clone()));
    meta.insert("quality".into(), Value::String(img.quality.as_str().into()));
    meta.insert("mimeType".into(), Value::String(img.mime_type.into()));
    meta.insert("width".into(), Value::from(img.width));
    meta.insert("height".into(), Value::from(img.height));
    meta.insert("bytes".into(), Value::from(img.bytes_len));
    if let Some(ref attr) = img.attribution {
        meta.insert("attribution".into(), Value::String(attr.clone()));
    }
    Ok(json!({
        "content": [
            { "type": "text", "text": meta_line },
            { "type": "image", "data": img.b64_json, "mimeType": img.mime_type }
        ],
        "_meta": Value::Object(meta),
    }))
}

/// Formats `gemini_generate_music` MCP result enforcing 5 MiB track & 8 MiB - 64 KiB JSON budget.
pub(crate) fn format_mcp_music_result(
    music: &GeneratedMusic,
    rpc_id: &Value,
) -> Result<Value, GatewayFault> {
    if music.bytes_len > MAX_HTTP_MCP_INLINE_MUSIC_BYTES {
        return Err(GatewayFault::new("MCP_MUSIC_RESPONSE_TOO_LARGE", 502)
            .with_generation_committed(true)
            .with_public_message(format!(
                "Generated music track ({} bytes) exceeds HTTP /mcp inline delivery limit ({MAX_HTTP_MCP_INLINE_MUSIC_BYTES} bytes).",
                music.bytes_len
            )));
    }
    let dur = music
        .duration_ms
        .map(|ms| {
            let tenths = ms.saturating_add(50) / 100;
            format!(", {}.{}s", tenths / 10, tenths % 10)
        })
        .unwrap_or_default();
    let base_meta_line = match music.attribution.as_deref().filter(|s| !s.is_empty()) {
        Some(attr) => format!(
            "Generated music track ({}, {}, {} bytes{dur}) | {attr}",
            music.filename, music.mime_type, music.bytes_len
        ),
        None => format!(
            "Generated music track ({}, {}, {} bytes{dur})",
            music.filename, music.mime_type, music.bytes_len
        ),
    };
    let track_block = if music.format == "mp3" {
        json!({ "type": "audio", "data": music.b64_json, "mimeType": music.mime_type })
    } else {
        let encoded_name = percent_encode_uri_segment(&music.filename);
        json!({
            "type": "resource",
            "resource": {
                "uri": format!("gemini-music://generated/{encoded_name}"),
                "mimeType": music.mime_type,
                "blob": music.b64_json,
            }
        })
    };
    let mut meta = Map::new();
    meta.insert("model".into(), Value::String(music.model.clone()));
    meta.insert("format".into(), Value::String(music.format.clone()));
    meta.insert("mimeType".into(), Value::String(music.mime_type.into()));
    meta.insert("filename".into(), Value::String(music.filename.clone()));
    meta.insert("bytes".into(), Value::from(music.bytes_len));
    if let Some(ms) = music.duration_ms {
        meta.insert("durationMs".into(), Value::from(ms));
    }
    if let Some(ref attr) = music.attribution {
        meta.insert("attribution".into(), Value::String(attr.clone()));
    }
    let meta_val = Value::Object(meta);
    let mut content = vec![
        json!({ "type": "text", "text": base_meta_line }),
        track_block,
    ];
    let track_only_bytes = measure_json_rpc_envelope_bytes(rpc_id, &content, &meta_val);
    if track_only_bytes > MAX_HTTP_MCP_TOTAL_RESPONSE_BYTES {
        return Err(GatewayFault::new("MCP_MUSIC_RESPONSE_TOO_LARGE", 502)
            .with_generation_committed(true)
            .with_public_message(format!(
                "Generated music response ({track_only_bytes} JSON bytes) exceeds HTTP /mcp transport budget ({MAX_HTTP_MCP_TOTAL_RESPONSE_BYTES} bytes)."
            )));
    }
    if let (Some(cb64), Some(cmime)) = (&music.cover_b64_json, music.cover_mime_type) {
        let cover_block = json!({ "type": "image", "data": cb64, "mimeType": cmime });
        let mut with_cover = content.clone();
        with_cover.push(cover_block.clone());
        let with_cover_bytes = measure_json_rpc_envelope_bytes(rpc_id, &with_cover, &meta_val);
        if with_cover_bytes <= MAX_HTTP_MCP_TOTAL_RESPONSE_BYTES {
            content.push(cover_block);
        } else if let Some(first) = content.first_mut() {
            *first = json!({
                "type": "text",
                "text": format!("{base_meta_line} (optional cover art omitted to stay within MCP response size budget)")
            });
        }
    }
    Ok(json!({ "content": content, "_meta": meta_val }))
}

/// Formats `gemini_generate_video` MCP result enforcing 5.5 MiB inline & 8 MiB - 64 KiB JSON budget.
pub(crate) fn format_mcp_video_result(
    video: &GeneratedVideo,
    rpc_id: &Value,
) -> Result<Value, GatewayFault> {
    if video.bytes_len > MAX_HTTP_MCP_INLINE_VIDEO_BYTES {
        return Err(GatewayFault::new("MCP_VIDEO_RESPONSE_TOO_LARGE", 502)
            .with_generation_committed(true)
            .with_public_message(format!(
                "Generated video ({} bytes) exceeds HTTP /mcp inline delivery limit ({MAX_HTTP_MCP_INLINE_VIDEO_BYTES} bytes).",
                video.bytes_len
            )));
    }
    let dims = match (video.width, video.height) {
        (Some(w), Some(h)) => format!(", {w}x{h}"),
        _ => String::new(),
    };
    let dur = video
        .duration_ms
        .map(|ms| {
            let tenths = ms.saturating_add(50) / 100;
            format!(", {}.{}s", tenths / 10, tenths % 10)
        })
        .unwrap_or_default();
    let base_meta_line = match video.attribution.as_deref().filter(|s| !s.is_empty()) {
        Some(attr) => format!(
            "Generated video ({}, {}, {} bytes{dims}{dur}) | {attr}",
            video.filename, video.mime_type, video.bytes_len
        ),
        None => format!(
            "Generated video ({}, {}, {} bytes{dims}{dur})",
            video.filename, video.mime_type, video.bytes_len
        ),
    };
    let encoded_name = percent_encode_uri_segment(&video.filename);
    let video_block = json!({
        "type": "resource",
        "resource": {
            "uri": format!("gemini-video://generated/{encoded_name}"),
            "mimeType": video.mime_type,
            "blob": video.b64_json,
        }
    });
    let mut meta = Map::new();
    meta.insert("model".into(), Value::String(video.model.clone()));
    meta.insert("format".into(), Value::String(video.format.clone()));
    meta.insert("mimeType".into(), Value::String(video.mime_type.into()));
    meta.insert("filename".into(), Value::String(video.filename.clone()));
    meta.insert("bytes".into(), Value::from(video.bytes_len));
    if let Some(w) = video.width {
        meta.insert("width".into(), Value::from(w));
    }
    if let Some(h) = video.height {
        meta.insert("height".into(), Value::from(h));
    }
    if let Some(ms) = video.duration_ms {
        meta.insert("durationMs".into(), Value::from(ms));
    }
    if let Some(ref attr) = video.attribution {
        meta.insert("attribution".into(), Value::String(attr.clone()));
    }
    if let Some(cleaned) = video.conversation_cleaned_up {
        meta.insert("conversationCleanedUp".into(), Value::Bool(cleaned));
    }
    let meta_val = Value::Object(meta);
    let mut content = vec![
        json!({ "type": "text", "text": base_meta_line }),
        video_block,
    ];
    let video_only_bytes = measure_json_rpc_envelope_bytes(rpc_id, &content, &meta_val);
    if video_only_bytes > MAX_HTTP_MCP_TOTAL_RESPONSE_BYTES {
        return Err(GatewayFault::new("MCP_VIDEO_RESPONSE_TOO_LARGE", 502)
            .with_generation_committed(true)
            .with_public_message(format!(
                "Generated video response ({video_only_bytes} JSON bytes) exceeds HTTP /mcp transport budget ({MAX_HTTP_MCP_TOTAL_RESPONSE_BYTES} bytes)."
            )));
    }
    if let (Some(tb64), Some(tmime)) = (&video.thumbnail_b64_json, video.thumbnail_mime_type) {
        let thumb_block = json!({ "type": "image", "data": tb64, "mimeType": tmime });
        let mut with_thumb = content.clone();
        with_thumb.push(thumb_block.clone());
        let with_thumb_bytes = measure_json_rpc_envelope_bytes(rpc_id, &with_thumb, &meta_val);
        if with_thumb_bytes <= MAX_HTTP_MCP_TOTAL_RESPONSE_BYTES {
            content.push(thumb_block);
        } else if let Some(first) = content.first_mut() {
            *first = json!({
                "type": "text",
                "text": format!("{base_meta_line} (optional thumbnail omitted to stay within MCP response size budget)")
            });
        }
    }
    Ok(json!({ "content": content, "_meta": meta_val }))
}

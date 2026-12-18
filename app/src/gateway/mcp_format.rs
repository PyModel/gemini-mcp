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

/// Sanitized pool-level quota summary and structured JSON for Gateway `POST /mcp`.
/// Never exposes emails, labels, tokens, or account IDs.
fn collect_pool_quota_stats(
    accounts: &[Value],
) -> (BTreeMap<String, usize>, usize, f64, usize, usize) {
    let mut tier_counts: BTreeMap<String, usize> = BTreeMap::new();
    let mut remaining_known = 0usize;
    let mut remaining_sum = 0.0_f64;
    let mut snapshot_count = 0usize;
    let mut usage_rows_accounts = 0usize;

    for acc in accounts {
        let tier = acc
            .pointer("/subscription/tier")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .unwrap_or("unknown");
        *tier_counts.entry(tier.to_string()).or_insert(0) += 1;

        if let Some(q) = acc.get("quota") {
            let pct = q.get("remainingPercent").and_then(Value::as_f64);
            let has_rows = q
                .get("usageRows")
                .and_then(Value::as_array)
                .is_some_and(|a| !a.is_empty());
            let has_budgets = q
                .get("budgets")
                .and_then(Value::as_array)
                .is_some_and(|a| !a.is_empty());
            let is_official = q.get("source").and_then(Value::as_str) == Some("official");
            if pct.is_some() || has_rows || has_budgets || is_official {
                snapshot_count += 1;
            }
            if has_rows || has_budgets {
                usage_rows_accounts += 1;
            }
            if let Some(p) = pct
                && p.is_finite()
            {
                remaining_known += 1;
                remaining_sum += p;
            }
        }
    }
    (
        tier_counts,
        remaining_known,
        remaining_sum,
        snapshot_count,
        usage_rows_accounts,
    )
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
    let (tier_counts, remaining_known, remaining_sum, snapshot_count, usage_rows_accounts) =
        collect_pool_quota_stats(accounts);

    let mut lines = vec![
        format!("Gemini Gateway Pool Status (v{version})"),
        format!("- Ready: {}", if ready { "yes" } else { "no" }),
        format!(
            "- Eligible accounts: {} / {} total ({} verified)",
            avail.eligible_accounts,
            accounts.len(),
            avail.verified_accounts
        ),
    ];
    if !tier_counts.is_empty() {
        let tiers = tier_counts
            .iter()
            .map(|(k, n)| format!("{k}: {n}"))
            .collect::<Vec<_>>()
            .join(", ");
        lines.push(format!("- Subscription tiers: {tiers}"));
    }
    if remaining_known > 0 {
        let denom = f64::from(u32::try_from(remaining_known).unwrap_or(u32::MAX));
        let avg = (remaining_sum / denom).round();
        lines.push(format!(
            "- Saved remaining quota (avg across {remaining_known} account(s)): {avg:.0}%"
        ));
    } else if snapshot_count > 0 {
        let detail = if usage_rows_accounts > 0 {
            format!(
                " ({usage_rows_accounts} with detailed usage windows/budgets, not reducible to a single percentage; inspect in /admin Accounts)"
            )
        } else {
            String::new()
        };
        lines.push(format!(
            "- Saved quota snapshots: {snapshot_count} account(s) recorded{detail}"
        ));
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
    let (tier_counts, remaining_known, remaining_sum, snapshot_count, _) =
        collect_pool_quota_stats(accounts);
    let remaining_percent = (remaining_known > 0).then(|| {
        let denom = f64::from(u32::try_from(remaining_known).unwrap_or(u32::MAX));
        (remaining_sum / denom).round()
    });
    let tiers: Map<String, Value> = tier_counts
        .into_iter()
        .map(|(k, n)| (k, Value::from(n)))
        .collect();
    json!({
        "version": version,
        "ready": ready,
        "eligibleAccounts": avail.eligible_accounts,
        "totalAccounts": accounts.len(),
        "verifiedAccounts": avail.verified_accounts,
        "tiers": tiers,
        "remainingPercent": remaining_percent,
        "snapshotCount": snapshot_count,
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

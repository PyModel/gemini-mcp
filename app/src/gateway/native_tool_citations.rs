//! Bounded citation/source HTML cleaning, 3-state UTF-8 -> UTF-16 `url_citation` offset
//! remapping, and MCP `### Sources` Markdown appendix formatting.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::{Value, json};
use url::Url;

use crate::gateway::native_tool_diag::{
    MAX_CITATION_ANNOTATIONS, MAX_CITATION_TITLE_CHARS, MAX_FRAME_BYTES, MAX_TITLE_BYTES,
    MAX_URL_BYTES, NativeToolMode, NativeToolTurnTracker, RawCitation, RawWebSource,
    is_safe_web_url,
};
use crate::openai::text_filter::strip_grounding_span_markers;
use crate::wire::protobuf::{parse, read_varint};

pub(crate) fn canonical_web_url_key(raw: &str, strip_hash: bool) -> String {
    let trimmed = raw.trim();
    if let Ok(mut parsed) = Url::parse(trimmed) {
        let _ = parsed.set_username("");
        let _ = parsed.set_password(None);
        if let Some(h) = parsed.host_str().map(str::to_string)
            && h.ends_with('.')
        {
            let _ = parsed.set_host(Some(h.trim_end_matches('.')));
        }
        if strip_hash {
            parsed.set_fragment(None);
        }
        return parsed.to_string();
    }
    trimmed.to_string()
}

pub(crate) fn clean_plain_title(raw: &str, strip_html: bool) -> String {
    let mut stripped = String::with_capacity(raw.len());
    if strip_html {
        let mut rest = raw;
        while let Some(open) = rest.find('<') {
            if let Some(before) = rest.get(..open) {
                stripped.push_str(before);
            }
            let after_open = rest.get(open + 1..).unwrap_or("");
            if let Some(close) = after_open.find('>') {
                rest = after_open.get(close + 1..).unwrap_or("");
            } else {
                if let Some(tail) = rest.get(open..) {
                    stripped.push_str(tail);
                }
                rest = "";
                break;
            }
        }
        stripped.push_str(rest);
    } else {
        stripped.push_str(raw);
    }
    let mut out = String::with_capacity(stripped.len().min(MAX_CITATION_TITLE_CHARS));
    let mut last_ws = false;
    let mut u16_len = 0usize;
    for ch in stripped.chars() {
        let cp = u32::from(ch);
        let is_ctrl = cp <= 0x1f || (0x7f..=0x9f).contains(&cp);
        let mapped = if is_ctrl || ch.is_whitespace() {
            ' '
        } else {
            ch
        };
        if mapped == ' ' {
            if !last_ws && !out.is_empty() {
                if u16_len + 1 > MAX_CITATION_TITLE_CHARS {
                    break;
                }
                out.push(' ');
                u16_len += 1;
                last_ws = true;
            }
        } else {
            let need = mapped.len_utf16();
            if u16_len + need > MAX_CITATION_TITLE_CHARS {
                break;
            }
            out.push(mapped);
            u16_len += need;
            last_ws = false;
        }
    }
    out.trim().to_string()
}

fn hostname_fallback(url: &str) -> String {
    Url::parse(url)
        .ok()
        .and_then(|u| u.host_str().map(str::to_string))
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "source".to_string())
}

enum SpanMapper<'a> {
    Identity,
    Mapped {
        raw_answer: &'a str,
        ranges: Vec<(usize, usize)>,
    },
    Unmappable,
}

impl<'a> SpanMapper<'a> {
    fn build(answer_text: &str, raw_answer: Option<&'a str>) -> Self {
        let Some(raw) = raw_answer else {
            return Self::Identity;
        };
        if raw == answer_text {
            return Self::Identity;
        }
        let stripped = strip_grounding_span_markers(raw);
        if stripped.text == answer_text && !stripped.stripped_utf16_ranges.is_empty() {
            Self::Mapped {
                raw_answer: raw,
                ranges: stripped.stripped_utf16_ranges,
            }
        } else {
            Self::Unmappable
        }
    }

    fn remap(
        &self,
        answer_text: &str,
        start_byte: usize,
        end_byte: usize,
    ) -> Option<(usize, usize)> {
        let answer_u16_len = answer_text.encode_utf16().count();
        match self {
            Self::Unmappable => None,
            Self::Identity => {
                if end_byte > answer_text.len()
                    || !answer_text.is_char_boundary(start_byte)
                    || !answer_text.is_char_boundary(end_byte)
                {
                    return None;
                }
                let s = answer_text.get(..start_byte)?.encode_utf16().count();
                let e = answer_text.get(..end_byte)?.encode_utf16().count();
                (s <= e && e <= answer_u16_len).then_some((s, e))
            }
            Self::Mapped { raw_answer, ranges } => {
                if end_byte > raw_answer.len()
                    || !raw_answer.is_char_boundary(start_byte)
                    || !raw_answer.is_char_boundary(end_byte)
                {
                    return None;
                }
                let raw_s = raw_answer.get(..start_byte)?.encode_utf16().count();
                let raw_e = raw_answer.get(..end_byte)?.encode_utf16().count();
                let map_idx = |raw_idx: usize| -> usize {
                    let mut removed = 0usize;
                    for &(rs, re) in ranges {
                        if rs >= raw_idx {
                            break;
                        }
                        removed += raw_idx.min(re).saturating_sub(rs);
                    }
                    raw_idx.saturating_sub(removed)
                };
                let s = map_idx(raw_s);
                let e = map_idx(raw_e);
                (s <= e && e <= answer_u16_len).then_some((s, e))
            }
        }
    }
}

/// Builds deduplicated, 3-state offset-remapped `url_citation` annotation objects.
#[must_use]
pub fn build_url_citations(answer_text: &str, tracker: &NativeToolTurnTracker) -> Vec<Value> {
    if tracker.mode == NativeToolMode::YoutubeTool {
        return Vec::new();
    }
    let min_frame = tracker.last_text_frame_index;
    let mut excluded_exact = BTreeSet::new();
    let mut excluded_base = BTreeSet::new();
    for url in &tracker.excluded_urls {
        excluded_exact.insert(canonical_web_url_key(url, false));
        if Url::parse(url.trim()).is_ok_and(|u| u.fragment().is_none()) {
            excluded_base.insert(canonical_web_url_key(url, true));
        }
    }
    let is_excluded = |url: &str| {
        excluded_exact.contains(&canonical_web_url_key(url, false))
            || excluded_base.contains(&canonical_web_url_key(url, true))
    };

    let mut source_titles: BTreeMap<String, String> = BTreeMap::new();
    let mut valid_sources: Vec<&RawWebSource> = Vec::new();
    for src in &tracker.web_sources {
        if src.frame_index < min_frame || src.force_account || is_excluded(&src.url) {
            continue;
        }
        if !is_safe_web_url(&src.url) {
            continue;
        }
        let key = canonical_web_url_key(&src.url, false);
        if let std::collections::btree_map::Entry::Vacant(entry) = source_titles.entry(key) {
            let title = src
                .source_title
                .as_deref()
                .map(|t| clean_plain_title(t, false))
                .filter(|t| !t.is_empty())
                .or_else(|| {
                    src.attribution_title
                        .as_deref()
                        .map(|t| clean_plain_title(t, false))
                        .filter(|t| !t.is_empty())
                });
            if let Some(t) = title {
                entry.insert(t);
            }
        }
        valid_sources.push(src);
    }

    let mapper = SpanMapper::build(answer_text, tracker.last_raw_text.as_deref());
    let answer_u16_len = answer_text.encode_utf16().count();
    let mut out = Vec::new();
    let mut seen_keys = BTreeSet::new();

    for cit in &tracker.citations {
        if out.len() >= MAX_CITATION_ANNOTATIONS {
            break;
        }
        if cit.frame_index < min_frame || !is_safe_web_url(&cit.link) || is_excluded(&cit.link) {
            continue;
        }
        let fallback = if let Some(byte_pos) = answer_text.find(&cit.link) {
            let s = answer_text
                .get(..byte_pos)
                .map_or(answer_u16_len, |p| p.encode_utf16().count());
            let e = s.saturating_add(cit.link.encode_utf16().count());
            (s, e)
        } else {
            (answer_u16_len, answer_u16_len)
        };
        let (start_u16, end_u16) = match (cit.start_index, cit.end_index) {
            (Some(s), Some(e)) if e >= s => mapper.remap(answer_text, s, e).unwrap_or(fallback),
            _ => fallback,
        };
        let url_key = canonical_web_url_key(&cit.link, false);
        let dedupe_key = format!("{url_key}|{start_u16}|{end_u16}");
        if !seen_keys.insert(dedupe_key) {
            continue;
        }
        let title = source_titles
            .get(&url_key)
            .cloned()
            .or_else(|| {
                cit.untrusted_html_title
                    .as_deref()
                    .map(|t| clean_plain_title(t, true))
                    .filter(|t| !t.is_empty())
            })
            .unwrap_or_else(|| hostname_fallback(&cit.link));
        out.push(json!({
            "type": "url_citation",
            "url": cit.link,
            "title": title,
            "start_index": start_u16,
            "end_index": end_u16,
        }));
    }

    // Include remaining valid web_sources not already cited inline.
    let mut cited_urls: BTreeSet<String> = out
        .iter()
        .filter_map(|a| a.get("url").and_then(Value::as_str))
        .map(|u| canonical_web_url_key(u, false))
        .collect();
    for src in valid_sources {
        if out.len() >= MAX_CITATION_ANNOTATIONS {
            break;
        }
        let key = canonical_web_url_key(&src.url, false);
        if !cited_urls.insert(key.clone()) {
            continue;
        }
        let title = source_titles
            .get(&key)
            .cloned()
            .unwrap_or_else(|| hostname_fallback(&src.url));
        let (start_u16, end_u16) = if let Some(byte_pos) = answer_text.find(&src.url) {
            let s = answer_text
                .get(..byte_pos)
                .map_or(answer_u16_len, |p| p.encode_utf16().count());
            let e = s.saturating_add(src.url.encode_utf16().count());
            (s, e)
        } else {
            (answer_u16_len, answer_u16_len)
        };
        out.push(json!({
            "type": "url_citation",
            "url": src.url,
            "title": title,
            "start_index": start_u16,
            "end_index": end_u16,
        }));
    }
    out
}

/// Extracts up to `MAX_CITATION_ANNOTATIONS` (64) unique canonical-URL `{ url, title }` items
/// (citations first, then web sources), respecting `min_frame`, `force_account`, and `excluded_urls`.
#[must_use]
pub fn extract_native_search_sources(tracker: &NativeToolTurnTracker) -> Vec<Value> {
    if tracker.mode == NativeToolMode::YoutubeTool {
        return Vec::new();
    }
    let min_frame = tracker.last_text_frame_index;
    let mut excluded_exact = BTreeSet::new();
    let mut excluded_base = BTreeSet::new();
    for url in &tracker.excluded_urls {
        excluded_exact.insert(canonical_web_url_key(url, false));
        if Url::parse(url.trim()).is_ok_and(|u| u.fragment().is_none()) {
            excluded_base.insert(canonical_web_url_key(url, true));
        }
    }
    let is_excluded = |url: &str| {
        excluded_exact.contains(&canonical_web_url_key(url, false))
            || excluded_base.contains(&canonical_web_url_key(url, true))
    };

    let mut source_titles: BTreeMap<String, String> = BTreeMap::new();
    for src in &tracker.web_sources {
        if src.frame_index < min_frame
            || src.force_account
            || is_excluded(&src.url)
            || !is_safe_web_url(&src.url)
        {
            continue;
        }
        let key = canonical_web_url_key(&src.url, false);
        if let std::collections::btree_map::Entry::Vacant(entry) = source_titles.entry(key) {
            let title = src
                .source_title
                .as_deref()
                .map(|t| clean_plain_title(t, false))
                .filter(|t| !t.is_empty())
                .or_else(|| {
                    src.attribution_title
                        .as_deref()
                        .map(|t| clean_plain_title(t, false))
                        .filter(|t| !t.is_empty())
                });
            if let Some(t) = title {
                entry.insert(t);
            }
        }
    }

    let mut seen = BTreeSet::new();
    let mut sources = Vec::new();
    for cit in &tracker.citations {
        if sources.len() >= MAX_CITATION_ANNOTATIONS {
            break;
        }
        if cit.frame_index < min_frame || !is_safe_web_url(&cit.link) || is_excluded(&cit.link) {
            continue;
        }
        let key = canonical_web_url_key(&cit.link, false);
        if !seen.insert(key.clone()) {
            continue;
        }
        let title = source_titles
            .get(&key)
            .cloned()
            .or_else(|| {
                cit.untrusted_html_title
                    .as_deref()
                    .map(|t| clean_plain_title(t, true))
                    .filter(|t| !t.is_empty())
            })
            .unwrap_or_else(|| hostname_fallback(&cit.link));
        sources.push(json!({ "url": cit.link, "title": title }));
    }
    for src in &tracker.web_sources {
        if sources.len() >= MAX_CITATION_ANNOTATIONS {
            break;
        }
        if src.frame_index < min_frame
            || src.force_account
            || is_excluded(&src.url)
            || !is_safe_web_url(&src.url)
        {
            continue;
        }
        let key = canonical_web_url_key(&src.url, false);
        if !seen.insert(key.clone()) {
            continue;
        }
        let title = source_titles
            .get(&key)
            .cloned()
            .unwrap_or_else(|| hostname_fallback(&src.url));
        sources.push(json!({ "url": src.url, "title": title }));
    }
    sources
}

fn decode_int32_offset(payload: &[u8]) -> Option<usize> {
    let (val, next) = read_varint(payload, 0).ok()?;
    if next != payload.len() || val > 0x7fff_ffff {
        return None;
    }
    usize::try_from(val).ok()
}

pub(crate) fn decode_citation(
    payload: &[u8],
    frame_index: usize,
) -> Result<Option<RawCitation>, &'static str> {
    if payload.len() > MAX_FRAME_BYTES {
        return Err("METADATA_INPUT_TOO_LARGE");
    }
    let fields = parse(payload).map_err(|_| "MALFORMED_SEARCH_METADATA")?;
    let mut start_index = None;
    let mut end_index = None;
    let mut link = None;
    let mut seen_field_3 = false;
    let mut untrusted_html_title = None;
    let mut citation_type = None;
    let mut citation_id = None;
    let mut favicon_url = None;
    for f in fields {
        match f.number {
            1 => {
                if f.wire != 0 {
                    return Err("METADATA_INVALID_WIRE_TYPE");
                }
                if start_index.is_some() {
                    return Err("METADATA_DUPLICATE_FIELD");
                }
                start_index = Some(decode_int32_offset(f.payload).ok_or("METADATA_INVALID_RANGE")?);
            }
            2 => {
                if f.wire != 0 {
                    return Err("METADATA_INVALID_WIRE_TYPE");
                }
                if end_index.is_some() {
                    return Err("METADATA_DUPLICATE_FIELD");
                }
                end_index = Some(decode_int32_offset(f.payload).ok_or("METADATA_INVALID_RANGE")?);
            }
            3 => {
                if f.wire != 2 {
                    return Err("METADATA_INVALID_WIRE_TYPE");
                }
                if f.payload.len() > MAX_URL_BYTES {
                    return Err("METADATA_STRING_TOO_LONG");
                }
                if seen_field_3 {
                    return Err("METADATA_DUPLICATE_FIELD");
                }
                seen_field_3 = true;
                let s = std::str::from_utf8(f.payload).map_err(|_| "METADATA_INVALID_UTF8")?;
                if is_safe_web_url(s) {
                    link = Some(s.to_string());
                }
            }
            4 => {
                if f.wire != 0 {
                    return Err("METADATA_INVALID_WIRE_TYPE");
                }
                if citation_type.is_some() {
                    return Err("METADATA_DUPLICATE_FIELD");
                }
                let (v, n) = read_varint(f.payload, 0).map_err(|_| "MALFORMED_SEARCH_METADATA")?;
                if n != f.payload.len() {
                    return Err("MALFORMED_SEARCH_METADATA");
                }
                citation_type = Some(v);
            }
            5 => {
                if f.wire != 2 {
                    return Err("METADATA_INVALID_WIRE_TYPE");
                }
                if f.payload.len() > MAX_TITLE_BYTES {
                    return Err("METADATA_STRING_TOO_LONG");
                }
                if untrusted_html_title.is_some() {
                    return Err("METADATA_DUPLICATE_FIELD");
                }
                let s = std::str::from_utf8(f.payload).map_err(|_| "METADATA_INVALID_UTF8")?;
                untrusted_html_title = Some(s.to_string());
            }
            6 => {
                if f.wire != 2 {
                    return Err("METADATA_INVALID_WIRE_TYPE");
                }
                if f.payload.len() > 512 {
                    return Err("METADATA_STRING_TOO_LONG");
                }
                if citation_id.is_some() {
                    return Err("METADATA_DUPLICATE_FIELD");
                }
                let s = std::str::from_utf8(f.payload).map_err(|_| "METADATA_INVALID_UTF8")?;
                citation_id = Some(s.to_string());
            }
            7 => {
                if f.wire != 2 {
                    return Err("METADATA_INVALID_WIRE_TYPE");
                }
                if f.payload.len() > MAX_URL_BYTES {
                    return Err("METADATA_STRING_TOO_LONG");
                }
                if favicon_url.is_some() {
                    return Err("METADATA_DUPLICATE_FIELD");
                }
                let s = std::str::from_utf8(f.payload).map_err(|_| "METADATA_INVALID_UTF8")?;
                favicon_url = Some(s.to_string());
            }
            _ => {}
        }
    }
    if let (Some(s), Some(e)) = (start_index, end_index)
        && e < s
    {
        return Err("METADATA_INVALID_RANGE");
    }
    let Some(link) = link else {
        return Ok(None);
    };
    Ok(Some(RawCitation {
        frame_index,
        start_index,
        end_index,
        link,
        untrusted_html_title,
        citation_type,
        citation_id,
        favicon_url,
    }))
}

pub(crate) fn decode_renderable_source(
    payload: &[u8],
    frame_index: usize,
) -> Result<Option<RawWebSource>, &'static str> {
    if payload.len() > MAX_FRAME_BYTES {
        return Err("METADATA_INPUT_TOO_LARGE");
    }
    let fields = parse(payload).map_err(|_| "MALFORMED_SEARCH_METADATA")?;
    let mut web_action_payload = None;
    let mut has_non_web_action = false;
    let mut source_id = None;
    let mut icon_url = None;
    let mut attribution_title = None;
    let mut attribution_subtitle = None;
    let mut source_title = None;
    let mut snippet = None;
    let mut category_name = None;
    for f in fields {
        match f.number {
            1 => {
                if f.wire != 2 {
                    return Err("METADATA_INVALID_WIRE_TYPE");
                }
                if f.payload.len() > 512 {
                    return Err("METADATA_STRING_TOO_LONG");
                }
                if source_id.is_some() {
                    return Err("METADATA_DUPLICATE_FIELD");
                }
                source_id = Some(
                    std::str::from_utf8(f.payload)
                        .map_err(|_| "METADATA_INVALID_UTF8")?
                        .to_string(),
                );
            }
            2 => {
                if f.wire != 2 {
                    return Err("METADATA_INVALID_WIRE_TYPE");
                }
                if f.payload.len() > MAX_URL_BYTES {
                    return Err("METADATA_STRING_TOO_LONG");
                }
                if icon_url.is_some() {
                    return Err("METADATA_DUPLICATE_FIELD");
                }
                icon_url = Some(
                    std::str::from_utf8(f.payload)
                        .map_err(|_| "METADATA_INVALID_UTF8")?
                        .to_string(),
                );
            }
            3 => {
                if f.wire != 2 {
                    return Err("METADATA_INVALID_WIRE_TYPE");
                }
                if f.payload.len() > MAX_TITLE_BYTES {
                    return Err("METADATA_STRING_TOO_LONG");
                }
                if attribution_title.is_some() {
                    return Err("METADATA_DUPLICATE_FIELD");
                }
                attribution_title = Some(
                    std::str::from_utf8(f.payload)
                        .map_err(|_| "METADATA_INVALID_UTF8")?
                        .to_string(),
                );
            }
            4 => {
                if f.wire != 2 {
                    return Err("METADATA_INVALID_WIRE_TYPE");
                }
                if f.payload.len() > MAX_TITLE_BYTES {
                    return Err("METADATA_STRING_TOO_LONG");
                }
                if attribution_subtitle.is_some() {
                    return Err("METADATA_DUPLICATE_FIELD");
                }
                attribution_subtitle = Some(
                    std::str::from_utf8(f.payload)
                        .map_err(|_| "METADATA_INVALID_UTF8")?
                        .to_string(),
                );
            }
            5 => {
                if f.wire != 2 {
                    return Err("METADATA_INVALID_WIRE_TYPE");
                }
                if f.payload.len() > MAX_TITLE_BYTES {
                    return Err("METADATA_STRING_TOO_LONG");
                }
                if source_title.is_some() {
                    return Err("METADATA_DUPLICATE_FIELD");
                }
                source_title = Some(
                    std::str::from_utf8(f.payload)
                        .map_err(|_| "METADATA_INVALID_UTF8")?
                        .to_string(),
                );
            }
            6 => {
                if f.wire != 2 {
                    return Err("METADATA_INVALID_WIRE_TYPE");
                }
                if f.payload.len() > 4096 {
                    return Err("METADATA_STRING_TOO_LONG");
                }
                if snippet.is_some() {
                    return Err("METADATA_DUPLICATE_FIELD");
                }
                snippet = Some(
                    std::str::from_utf8(f.payload)
                        .map_err(|_| "METADATA_INVALID_UTF8")?
                        .to_string(),
                );
            }
            7 => {
                if f.wire != 2 {
                    return Err("METADATA_INVALID_WIRE_TYPE");
                }
                if f.payload.len() > 256 {
                    return Err("METADATA_STRING_TOO_LONG");
                }
                if category_name.is_some() {
                    return Err("METADATA_DUPLICATE_FIELD");
                }
                category_name = Some(
                    std::str::from_utf8(f.payload)
                        .map_err(|_| "METADATA_INVALID_UTF8")?
                        .to_string(),
                );
            }
            8 => {
                if f.wire != 2 {
                    return Err("METADATA_INVALID_WIRE_TYPE");
                }
                if web_action_payload.is_some() {
                    return Err("METADATA_DUPLICATE_FIELD");
                }
                web_action_payload = Some(f.payload);
            }
            9..=12 | 18 | 25 => has_non_web_action = true,
            _ => {}
        }
    }
    let Some(wa_bytes) = web_action_payload else {
        return Ok(None);
    };
    let wa_fields = parse(wa_bytes).map_err(|_| "MALFORMED_SEARCH_METADATA")?;
    let mut raw_url = None;
    let mut force_account = false;
    let mut seen_force_account = false;
    for f in wa_fields {
        match f.number {
            1 => {
                if f.wire != 2 {
                    return Err("METADATA_INVALID_WIRE_TYPE");
                }
                if f.payload.len() > MAX_URL_BYTES {
                    return Err("METADATA_STRING_TOO_LONG");
                }
                if raw_url.is_some() {
                    return Err("METADATA_DUPLICATE_FIELD");
                }
                raw_url = Some(
                    std::str::from_utf8(f.payload)
                        .map_err(|_| "METADATA_INVALID_UTF8")?
                        .to_string(),
                );
            }
            2 => {
                if f.wire != 0 {
                    return Err("METADATA_INVALID_WIRE_TYPE");
                }
                if seen_force_account {
                    return Err("METADATA_DUPLICATE_FIELD");
                }
                seen_force_account = true;
                let (v, n) = read_varint(f.payload, 0).map_err(|_| "MALFORMED_SEARCH_METADATA")?;
                if n != f.payload.len() || v > 1 {
                    return Err("METADATA_INVALID_RANGE");
                }
                force_account = v == 1;
            }
            _ => {}
        }
    }
    let Some(url) = raw_url else {
        return Ok(None);
    };
    if has_non_web_action || force_account {
        if force_account {
            return Ok(Some(RawWebSource {
                frame_index,
                url,
                source_title: None,
                attribution_title: None,
                force_account: true,
                source_id: None,
                icon_url: None,
                attribution_subtitle: None,
                snippet: None,
                category_name: None,
            }));
        }
        return Ok(None);
    }
    if !is_safe_web_url(&url) {
        return Ok(None);
    }
    Ok(Some(RawWebSource {
        frame_index,
        url,
        source_title,
        attribution_title,
        force_account: false,
        source_id,
        icon_url,
        attribution_subtitle,
        snippet,
        category_name,
    }))
}

/// Formats `### Sources` Markdown appendix for MCP `gemini_search` matching `formatMcpCitationsMarkdown`.
#[must_use]
pub fn format_mcp_citations_markdown(annotations: &[Value]) -> String {
    if annotations.is_empty() {
        return String::new();
    }
    let mut seen = BTreeSet::new();
    let mut lines = Vec::new();
    for item in annotations {
        let cit = item.get("url_citation").unwrap_or(item);
        let Some(url) = cit
            .get("url")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            continue;
        };
        if !seen.insert(url.to_string()) {
            continue;
        }
        let title = cit
            .get("title")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(url);
        lines.push(format!("- [{title}]({url})"));
    }
    if lines.is_empty() {
        String::new()
    } else {
        format!("\n\n### Sources\n{}", lines.join("\n"))
    }
}

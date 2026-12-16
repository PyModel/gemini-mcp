//! Bounded citation/source HTML cleaning, 3-state UTF-8 -> UTF-16 `url_citation` offset
//! remapping, and MCP `### Sources` Markdown appendix formatting.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::{Value, json};
use url::Url;

use crate::gateway::native_tool_diag::{
    MAX_CITATION_ANNOTATIONS, MAX_CITATION_TITLE_CHARS, NativeToolMode, NativeToolTurnTracker,
    RawWebSource, is_safe_web_url,
};
use crate::openai::text_filter::strip_grounding_span_markers;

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

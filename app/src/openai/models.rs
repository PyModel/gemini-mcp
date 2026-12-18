//! Native Gemini model catalog, mode mapping, thinking controls, and `YouTube` URL parser.

use serde_json::{Map, Value, json};
use url::Url;

pub const NATIVE_MODELS: [&str; 4] = [
    "gemini-neon",
    "gemini-carbon",
    "gemini-helium",
    "gemini-flash-lite",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ModelSpec {
    pub id: &'static str,
    pub mode_category: u8,
    pub context_window: u64,
    pub advertise_context_window: bool,
}

pub const MODEL_SPECS: [ModelSpec; 4] = [
    ModelSpec {
        id: "gemini-neon",
        mode_category: 3,
        context_window: 256_000,
        advertise_context_window: true,
    },
    ModelSpec {
        id: "gemini-carbon",
        mode_category: 8,
        context_window: 256_000,
        advertise_context_window: true,
    },
    ModelSpec {
        id: "gemini-helium",
        mode_category: 1,
        context_window: 256_000,
        advertise_context_window: true,
    },
    ModelSpec {
        id: "gemini-flash-lite",
        mode_category: 6,
        context_window: 128_000,
        advertise_context_window: false,
    },
];

/// Resolved native Gemini model plus optional effort default carried by a model alias suffix (`G-11`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResolvedModelAlias {
    pub spec: ModelSpec,
    pub default_thinking_level: Option<u8>,
    pub default_effort_label: Option<&'static str>,
    pub adaptive_tier: Option<ExternalTier>,
}

/// Abstract capability tier for cross-protocol external model names (e.g. Claude / Anthropic clients).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExternalTier {
    Flagship,
    Coding,
    Fast,
}

const EFFORT_SUFFIXES: [(&str, &str, u8); 10] = [
    ("-deep-think", "xhigh", 2),
    ("-xhigh", "xhigh", 2),
    ("-max", "xhigh", 2),
    ("-extended", "high", 2),
    ("-high", "high", 2),
    ("-medium", "medium", 2),
    ("-standard", "low", 1),
    ("-low", "low", 1),
    ("-minimal", "minimal", 0),
    ("-off", "none", 0),
];

#[must_use]
pub fn canonical_model(raw: &str) -> &str {
    let stripped = raw.strip_prefix("models/").unwrap_or(raw);
    match stripped {
        "gemini-argon" | "gemini-4-neon" | "gemini-2.5-pro" | "gemini-auto" => "gemini-neon",
        "gemini-4-carbon" => "gemini-carbon",
        "gemini-hydrogen" | "gemini-4-hydrogen" | "gemini-4-helium" | "gemini-2.5-flash" => {
            "gemini-helium"
        }
        "gemini-2.5-flash-lite" => "gemini-flash-lite",
        other => other,
    }
}

/// Resolves a native Gemini model name with optional effort suffix (`-max`, `-xhigh`, `-high`,
/// `-medium`, `-low`, `-minimal`, `-off`, `-deep-think`, `-extended`, `-standard`) (`G-11`).
/// Preserves strict `OpenAI` validation (`gpt-4` returns `None`).
#[must_use]
pub fn resolve_native_model_alias(raw: &str) -> Option<ResolvedModelAlias> {
    let stripped = raw.trim().strip_prefix("models/").unwrap_or(raw.trim());
    let direct_id = canonical_model(stripped);
    if let Some(spec) = MODEL_SPECS.iter().copied().find(|m| m.id == direct_id) {
        return Some(ResolvedModelAlias {
            spec,
            default_thinking_level: None,
            default_effort_label: None,
            adaptive_tier: None,
        });
    }
    let lower = stripped.to_ascii_lowercase();
    for (suffix, effort_label, level) in EFFORT_SUFFIXES {
        if let Some(base) = lower.strip_suffix(suffix) {
            let base_id = canonical_model(base);
            if let Some(spec) = MODEL_SPECS.iter().copied().find(|m| m.id == base_id) {
                return Some(ResolvedModelAlias {
                    spec,
                    default_thinking_level: Some(level),
                    default_effort_label: Some(effort_label),
                    adaptive_tier: None,
                });
            }
        }
    }
    None
}

/// Resolves native Gemini aliases PLUS cross-protocol Anthropic/Claude model names (`claude-opus*`,
/// `claude-sonnet*`, `claude-haiku*`) for `/v1/messages` (`G-07`, `G-11`).
#[must_use]
pub fn resolve_anthropic_model_alias(raw: &str) -> Option<ResolvedModelAlias> {
    if let Some(native) = resolve_native_model_alias(raw) {
        return Some(native);
    }
    let lower = raw.trim().to_ascii_lowercase();
    if lower.starts_with("claude-") {
        if lower.contains("opus") {
            return Some(ResolvedModelAlias {
                spec: MODEL_SPECS[1], // gemini-carbon (adaptive fallback to neon if no Ultra slot)
                default_thinking_level: Some(2),
                default_effort_label: Some("xhigh"),
                adaptive_tier: Some(ExternalTier::Flagship),
            });
        }
        if lower.contains("haiku") {
            return Some(ResolvedModelAlias {
                spec: MODEL_SPECS[2], // gemini-hydrogen
                default_thinking_level: Some(1),
                default_effort_label: Some("low"),
                adaptive_tier: Some(ExternalTier::Fast),
            });
        }
        // claude-sonnet* or other claude-* -> coding tier (gemini-neon)
        return Some(ResolvedModelAlias {
            spec: MODEL_SPECS[0], // gemini-neon
            default_thinking_level: Some(2),
            default_effort_label: Some("high"),
            adaptive_tier: Some(ExternalTier::Coding),
        });
    }
    None
}

#[must_use]
pub fn lookup_native_model(raw: &str) -> Option<ModelSpec> {
    resolve_native_model_alias(raw).map(|r| r.spec)
}

/// Creation time (Unix seconds) every model catalog format reports for the native models.
pub const MODEL_CREATED_UNIX: u64 = 0;

/// Returns the catalog entry whose ID matches `id` exactly; aliases are not resolved.
#[must_use]
pub fn listed_model(id: &str) -> Option<&'static ModelSpec> {
    MODEL_SPECS.iter().find(|spec| spec.id == id)
}

/// Builds one `OpenAI` model object as listed by `GET /v1/models`.
#[must_use]
pub fn openai_model_json(spec: &ModelSpec) -> Value {
    let mut m = Map::new();
    m.insert("id".into(), Value::String(spec.id.into()));
    m.insert("object".into(), Value::String("model".into()));
    m.insert("created".into(), Value::from(MODEL_CREATED_UNIX));
    m.insert("owned_by".into(), Value::String("google".into()));
    if spec.advertise_context_window {
        m.insert("context_window".into(), Value::from(spec.context_window));
    }
    Value::Object(m)
}

/// Builds the `GET /v1/models` list of `specs`.
#[must_use]
pub fn models_list_json(specs: &[&ModelSpec]) -> Value {
    let data: Vec<Value> = specs.iter().copied().map(openai_model_json).collect();
    json!({
        "object": "list",
        "data": data,
    })
}

#[must_use]
pub fn reasoning_effort_level(effort: &str) -> Option<u8> {
    match effort {
        "none" | "minimal" => Some(0),
        "low" => Some(1),
        "medium" | "high" | "xhigh" => Some(2),
        _ => None,
    }
}

#[must_use]
pub fn is_native_search_allowed(model: &str, thinking_level: u8) -> bool {
    matches!(canonical_model(model), "gemini-neon" | "gemini-helium") && thinking_level <= 2
}

#[must_use]
pub fn is_native_youtube_allowed(model: &str, thinking_level: u8) -> bool {
    let canon = canonical_model(model);
    (canon == "gemini-neon" && thinking_level == 2)
        || (canon == "gemini-helium" && thinking_level <= 2)
}

/// Whether a native ROBIN chat turn should send `temporary_chat` (`field 31 = 1`).
///
/// Google's ROBIN policy overrides explicit model tiers (`1` Helium, `3` Neon, `8` Carbon)
/// to Auto (`6`) when `temporary_chat` is set, and `native_youtube` also requires a
/// non-temporary conversation. Only `mode_category == 6` (`gemini-flash-lite`) uses
/// `temporary_chat = true`; non-temporary turns run best-effort background
/// `DeleteConversation` cleanup once the response conversation ID is observed.
#[must_use]
pub const fn use_temporary_chat(mode_category: u8, native_youtube: bool) -> bool {
    !native_youtube && mode_category == 6
}

/// Extracts an 11-character public `YouTube` video ID.
#[must_use]
pub fn extract_public_youtube_video_id(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || raw.len() > 2048 {
        return None;
    }
    let u = Url::parse(trimmed).ok()?;
    if !matches!(u.scheme(), "https" | "http")
        || !u.username().is_empty()
        || u.password().is_some()
        || u.port().is_some()
    {
        return None;
    }
    let host = u.host_str()?.to_ascii_lowercase();
    if !matches!(
        host.as_str(),
        "youtube.com" | "www.youtube.com" | "m.youtube.com" | "music.youtube.com" | "youtu.be"
    ) {
        return None;
    }
    if host == "youtu.be" {
        let id = u.path().strip_prefix('/')?.trim_end_matches('/');
        return is_yt_id(id).then(|| id.to_string());
    }
    if u.path() == "/watch" {
        let id = u.query_pairs().find(|(k, _)| k == "v")?.1;
        return is_yt_id(&id).then(|| id.into_owned());
    }
    for prefix in ["/shorts/", "/live/", "/embed/"] {
        if let Some(rest) = u.path().strip_prefix(prefix) {
            let id = rest.trim_end_matches('/');
            if is_yt_id(id) {
                return Some(id.to_string());
            }
        }
    }
    None
}

fn is_yt_id(s: &str) -> bool {
    s.len() == 11
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

/// Returns true iff `text` contains a public `YouTube` video URL (including inside Markdown/punctuation).
#[must_use]
pub fn text_contains_youtube_url(text: &str) -> bool {
    let bytes = text.as_bytes();
    let mut pos = 0usize;
    while pos < bytes.len() {
        let Some(rest) = text.get(pos..) else {
            break;
        };
        let next = rest
            .find("https://")
            .into_iter()
            .chain(rest.find("http://"))
            .min();
        let Some(rel) = next else {
            break;
        };
        let start = pos + rel;
        let slice = text.get(start..).unwrap_or("");
        let end_rel = slice
            .find(|c: char| {
                c.is_whitespace() || matches!(c, '<' | '>' | '"' | '\'' | ')' | ']' | '{' | '}')
            })
            .unwrap_or(slice.len());
        let raw_url = slice
            .get(..end_rel)
            .unwrap_or("")
            .trim_end_matches(['.', ',', '!', '?', ';', ':']);
        if extract_public_youtube_video_id(raw_url).is_some() {
            return true;
        }
        pos = start + end_rel.max(1);
    }
    false
}

fn value_contains_youtube_url(val: &Value) -> bool {
    match val {
        Value::String(s) => text_contains_youtube_url(s),
        Value::Array(items) => items.iter().any(value_contains_youtube_url),
        Value::Object(map) => {
            map.get("text").is_some_and(value_contains_youtube_url)
                || map.get("content").is_some_and(value_contains_youtube_url)
        }
        _ => false,
    }
}

/// Returns true iff any user-role message in Chat Completions or Responses carries a public `YouTube` URL.
#[must_use]
pub fn has_youtube_url_in_user_content(body: &Value) -> bool {
    if let Some(msgs) = body.get("messages").and_then(Value::as_array) {
        for m in msgs {
            if m.get("role").and_then(Value::as_str) == Some("user")
                && m.get("content").is_some_and(value_contains_youtube_url)
            {
                return true;
            }
        }
    }
    match body.get("input") {
        Some(Value::String(s)) => text_contains_youtube_url(s),
        Some(Value::Array(items)) => items.iter().any(|item| {
            let role = item.get("role").and_then(Value::as_str);
            role == Some("user")
                && (item.get("content").is_some_and(value_contains_youtube_url)
                    || item.get("text").is_some_and(value_contains_youtube_url))
        }),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonicalizes_aliases_and_extracts_youtube_ids() {
        assert_eq!(canonical_model("models/gemini-argon"), "gemini-neon");
        assert_eq!(canonical_model("gemini-helium"), "gemini-helium");
        assert_eq!(canonical_model("gemini-hydrogen"), "gemini-helium");
        assert_eq!(canonical_model("gemini-4-hydrogen"), "gemini-helium");
        assert_eq!(canonical_model("gemini-4-helium"), "gemini-helium");
        assert_eq!(canonical_model("gemini-2.5-flash"), "gemini-helium");
        assert!(lookup_native_model("gemini-carbon").is_some());
        assert!(lookup_native_model("gpt-4").is_none());
        let alias = resolve_native_model_alias("gemini-4-carbon-max").unwrap();
        assert_eq!(alias.spec.id, "gemini-carbon");
        assert_eq!(alias.default_thinking_level, Some(2));
        let low = resolve_native_model_alias("gemini-neon-low").unwrap();
        assert_eq!(low.spec.id, "gemini-neon");
        assert_eq!(low.default_thinking_level, Some(1));
        let claude = resolve_anthropic_model_alias("claude-opus-4-6").unwrap();
        assert_eq!(claude.spec.id, "gemini-carbon");
        assert_eq!(claude.adaptive_tier, Some(ExternalTier::Flagship));
        assert_eq!(
            extract_public_youtube_video_id("https://youtu.be/dQw4w9WgXcQ"),
            Some("dQw4w9WgXcQ".into())
        );
        assert_eq!(
            extract_public_youtube_video_id("https://www.youtube.com/watch?v=dQw4w9WgXcQ"),
            Some("dQw4w9WgXcQ".into())
        );
        assert_eq!(
            extract_public_youtube_video_id("https://evil.example/watch?v=dQw4w9WgXcQ"),
            None
        );
        assert!(!use_temporary_chat(1, false));
        assert!(!use_temporary_chat(3, false));
        assert!(!use_temporary_chat(8, false));
        assert!(use_temporary_chat(6, false));
        assert!(!use_temporary_chat(6, true));
    }
}

//! Operator model mappings: an incoming model alias that every protocol rewrites once, before
//! model resolution, to a native target model. Stored in `state.json` as `modelMappings` and
//! omitted while empty.
//!
//! Targets are validated with the native resolver, which knows no aliases, so one mapping can
//! never lead to another.

use serde::{Deserialize, Serialize};

use super::StateStore;
use crate::gateway::error::GatewayFault;
use crate::openai::models::resolve_native_model_alias;
use crate::openai::thinking::split_think_suffix;

/// Most mappings a gateway holds.
pub const MAX_MODEL_MAPPINGS: usize = 256;
const MAX_ALIAS_BYTES: usize = 128;
/// Room for the longest native alias plus a `@think=` suffix.
const MAX_TARGET_BYTES: usize = 160;

/// Model names the image, music and video routes accept besides native chat IDs. An alias may
/// not shadow them, or media requests naming them would be rewritten. Kept in step with the
/// media normalizers by `media_model_names_are_accepted_by_their_routes`.
pub(crate) const MEDIA_MODEL_NAMES: [&str; 7] = [
    "nano-banana",
    "nano-banana-pro",
    "nano-banana-3",
    "lyria",
    "lyria-3.5",
    "veo",
    "veo-3",
];

/// One alias and the native model name it stands for.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelMapping {
    pub alias: String,
    pub target: String,
}

/// A request model rewritten by a mapping.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MappedModel {
    /// Name to resolve: the target, with the request's `@think=` suffix in place of the
    /// target's own.
    pub model: String,
    /// The target without any `@think=` suffix, for routes without thinking control.
    pub target_base: String,
    /// The alias as the client sent it, without its suffix; responses echo it.
    pub echo: String,
}

fn invalid_alias(message: &str) -> GatewayFault {
    GatewayFault::bad_request("INVALID_MODEL_ALIAS")
        .with_param("alias")
        .with_public_message(message.to_string())
}

fn invalid_target(message: &str) -> GatewayFault {
    GatewayFault::bad_request("INVALID_MODEL_TARGET")
        .with_param("target")
        .with_public_message(message.to_string())
}

/// Validates an alias and returns it trimmed.
///
/// # Errors
///
/// `INVALID_MODEL_ALIAS` (400) unless the alias is 1 to 128 printable ASCII characters without
/// a `@think=` suffix; `MODEL_ALIAS_RESERVED` (400) when it names a native model, a native
/// alias or a media model, without regard to case.
pub fn validate_model_alias(raw: &str) -> Result<String, GatewayFault> {
    let alias = raw.trim();
    if alias.is_empty()
        || alias.len() > MAX_ALIAS_BYTES
        || !alias.bytes().all(|b| (0x20..=0x7e).contains(&b))
    {
        return Err(invalid_alias(
            "an alias is 1 to 128 printable ASCII characters",
        ));
    }
    if !matches!(split_think_suffix(alias), Ok((base, None)) if base == alias) {
        return Err(invalid_alias("an alias may not end in a @think= suffix"));
    }
    let lower = alias.to_ascii_lowercase();
    if resolve_native_model_alias(alias).is_some()
        || resolve_native_model_alias(&lower).is_some()
        || MEDIA_MODEL_NAMES.contains(&lower.as_str())
    {
        return Err(GatewayFault::bad_request("MODEL_ALIAS_RESERVED")
            .with_param("alias")
            .with_public_message(format!("{alias} is a model name this gateway serves")));
    }
    Ok(alias.to_string())
}

/// Validates a target with the resolver requests use (`@think=` allowed) and returns it trimmed.
///
/// # Errors
///
/// `INVALID_MODEL_TARGET` (400) when the target does not resolve to a native model.
pub fn validate_model_target(raw: &str) -> Result<String, GatewayFault> {
    let target = raw.trim();
    if target.is_empty() || target.len() > MAX_TARGET_BYTES {
        return Err(invalid_target(
            "the target must name a model this gateway serves",
        ));
    }
    let resolves = split_think_suffix(target)
        .ok()
        .and_then(|(base, _)| resolve_native_model_alias(base))
        .is_some();
    if resolves {
        Ok(target.to_string())
    } else {
        Err(invalid_target(
            "the target must name a model this gateway serves, optionally with @think=<level>",
        ))
    }
}

/// Rewrites `raw` when its name, without any `@think=` suffix, matches an alias without regard
/// to case. A request suffix replaces the target's; a name that is not an alias gives `None`.
#[must_use]
pub fn map_model(mappings: &[ModelMapping], raw: &str) -> Option<MappedModel> {
    let requested = raw.trim();
    let (base, suffix) = split_think_suffix(requested).ok()?;
    let mapping = mappings
        .iter()
        .find(|m| m.alias.eq_ignore_ascii_case(base))?;
    let (target_base, _) = split_think_suffix(&mapping.target).ok()?;
    let model = match suffix {
        Some(_) => format!("{target_base}{}", requested.strip_prefix(base)?),
        None => mapping.target.clone(),
    };
    Some(MappedModel {
        model,
        target_base: target_base.to_string(),
        echo: base.to_string(),
    })
}

impl StateStore {
    #[must_use]
    pub fn model_mappings(&self) -> &[ModelMapping] {
        &self.data.model_mappings
    }

    /// Adds or replaces the mapping for `alias` (matched without regard to case) and saves.
    /// A replaced mapping keeps its place and takes the new spelling of the alias.
    ///
    /// # Errors
    ///
    /// The alias and target validation faults, `MODEL_MAPPING_LIMIT` (409) past 256 mappings,
    /// or the save fault (the change is undone).
    pub fn put_model_mapping(
        &mut self,
        alias: &str,
        target: &str,
    ) -> Result<ModelMapping, GatewayFault> {
        let mapping = ModelMapping {
            alias: validate_model_alias(alias)?,
            target: validate_model_target(target)?,
        };
        let prev = self.data.model_mappings.clone();
        let existing = self
            .data
            .model_mappings
            .iter_mut()
            .find(|m| m.alias.eq_ignore_ascii_case(&mapping.alias));
        match existing {
            Some(slot) => slot.clone_from(&mapping),
            None if prev.len() >= MAX_MODEL_MAPPINGS => {
                return Err(GatewayFault::new("MODEL_MAPPING_LIMIT", 409));
            }
            None => self.data.model_mappings.push(mapping.clone()),
        }
        if let Err(err) = self.save() {
            self.data.model_mappings = prev;
            return Err(err);
        }
        Ok(mapping)
    }

    /// Removes the mapping for `alias` (matched without regard to case) and saves.
    ///
    /// # Errors
    ///
    /// `MODEL_MAPPING_NOT_FOUND` (404) or the save fault (the change is undone).
    pub fn delete_model_mapping(&mut self, alias: &str) -> Result<(), GatewayFault> {
        let alias = alias.trim();
        let idx = self
            .data
            .model_mappings
            .iter()
            .position(|m| m.alias.eq_ignore_ascii_case(alias))
            .ok_or_else(|| GatewayFault::new("MODEL_MAPPING_NOT_FOUND", 404))?;
        let prev = self.data.model_mappings.clone();
        self.data.model_mappings.remove(idx);
        if let Err(err) = self.save() {
            self.data.model_mappings = prev;
            return Err(err);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mappings() -> Vec<ModelMapping> {
        vec![
            ModelMapping {
                alias: "My-Coder".into(),
                target: "gemini-carbon@think=high".into(),
            },
            ModelMapping {
                alias: "gpt-4o".into(),
                target: "gemini-neon-low".into(),
            },
        ]
    }

    #[test]
    fn maps_case_insensitively_and_the_request_suffix_wins() {
        let table = mappings();
        let mapped = map_model(&table, " my-coder ").unwrap();
        assert_eq!(mapped.model, "gemini-carbon@think=high");
        assert_eq!(mapped.target_base, "gemini-carbon");
        assert_eq!(mapped.echo, "my-coder");
        let mapped = map_model(&table, "MY-CODER@Think=off").unwrap();
        assert_eq!(mapped.model, "gemini-carbon@Think=off");
        assert_eq!(mapped.echo, "MY-CODER");
        let mapped = map_model(&table, "gpt-4o@think=high").unwrap();
        assert_eq!(mapped.model, "gemini-neon-low@think=high");
        for unmapped in [
            "gemini-neon",
            "gpt-4",
            "gpt-4o@think=turbo",
            "",
            "my-coder-x",
        ] {
            assert_eq!(map_model(&table, unmapped), None, "{unmapped:?}");
        }
    }

    #[test]
    fn validates_aliases_and_targets() {
        assert_eq!(
            validate_model_alias("  team/coder v2 ").unwrap(),
            "team/coder v2"
        );
        for (raw, code) in [
            ("", "INVALID_MODEL_ALIAS"),
            ("tab\tname", "INVALID_MODEL_ALIAS"),
            ("caf\u{e9}", "INVALID_MODEL_ALIAS"),
            ("x@think=low", "INVALID_MODEL_ALIAS"),
            ("x@think=bogus", "INVALID_MODEL_ALIAS"),
            ("gemini-neon", "MODEL_ALIAS_RESERVED"),
            ("GEMINI-ARGON", "MODEL_ALIAS_RESERVED"),
            ("models/gemini-carbon-max", "MODEL_ALIAS_RESERVED"),
            ("Nano-Banana-Pro", "MODEL_ALIAS_RESERVED"),
        ] {
            assert_eq!(validate_model_alias(raw).unwrap_err().code, code, "{raw:?}");
        }
        assert!(validate_model_alias(&"a".repeat(128)).is_ok());
        assert!(validate_model_alias(&"a".repeat(129)).is_err());
        assert!(validate_model_alias("claude-sonnet-4").is_ok());
        for ok in [
            "gemini-neon",
            "gemini-4-carbon-max",
            "gemini-hydrogen@think=low",
        ] {
            assert!(validate_model_target(ok).is_ok(), "{ok}");
        }
        for bad in [
            "",
            "gpt-4o",
            "claude-opus-4",
            "nano-banana",
            "gemini-neon@think=x",
        ] {
            assert_eq!(
                validate_model_target(bad).unwrap_err().code,
                "INVALID_MODEL_TARGET",
                "{bad:?}"
            );
        }
    }

    #[test]
    fn media_model_names_are_accepted_by_their_routes() {
        use crate::gateway::music_gen::normalize_music_generation_request;
        use crate::gateway::video_gen::normalize_video_generation_request;
        use crate::openai::contract::normalize_image_generation_request_with_limits;
        use serde_json::json;

        for name in MEDIA_MODEL_NAMES {
            let body = json!({ "prompt": "a cat", "model": name });
            let accepted = normalize_image_generation_request_with_limits(&body, 0, 0).is_ok()
                || normalize_music_generation_request(&body, 0).is_ok()
                || normalize_video_generation_request(&body, 0, 0).is_ok();
            assert!(accepted, "{name} is no longer a media model name");
        }
    }
}

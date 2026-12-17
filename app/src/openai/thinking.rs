//! Thinking controls shared by every protocol: the `@think=<level>` model-name suffix, the
//! operator `defaultThinkingLevel` setting and the `extendedThinkingEnabled` master switch.
//!
//! Precedence for the native level: `@think=` suffix, then explicit body control, then the
//! model alias default, then `defaultThinkingLevel`, then the built-in default. The master
//! switch overrides all of them with level 0.

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::gateway::error::GatewayFault;
use crate::openai::models::{
    ResolvedModelAlias, reasoning_effort_level, resolve_native_model_alias,
};

const THINK_KEY: &str = "think=";

/// Accepted `@think=` levels and the effort label each one echoes (`off` and `max` reuse the
/// `-off` and `-max` effort alias labels).
const THINK_LEVEL_LABELS: [(&str, &str); 8] = [
    ("none", "none"),
    ("off", "none"),
    ("minimal", "minimal"),
    ("low", "low"),
    ("medium", "medium"),
    ("high", "high"),
    ("xhigh", "xhigh"),
    ("max", "xhigh"),
];

/// Native thinking level and echoed effort label forced by a `@think=<level>` model suffix.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ThinkSuffix {
    pub level: u8,
    pub effort_label: &'static str,
}

/// Splits a trailing case-insensitive `@think=<level>` suffix from a model name.
///
/// Returns the model name before the suffix and the parsed suffix. A model without the suffix
/// is returned unchanged.
///
/// # Errors
///
/// `INVALID_REASONING_EFFORT` (400) when the suffix names an unknown level.
pub fn split_think_suffix(raw: &str) -> Result<(&str, Option<ThinkSuffix>), GatewayFault> {
    let Some((base, tail)) = raw.rsplit_once('@') else {
        return Ok((raw, None));
    };
    let Some(level) = tail
        .get(..THINK_KEY.len())
        .filter(|key| key.eq_ignore_ascii_case(THINK_KEY))
        .and_then(|_| tail.get(THINK_KEY.len()..))
    else {
        return Ok((raw, None));
    };
    let suffix = THINK_LEVEL_LABELS
        .iter()
        .find(|(name, _)| name.eq_ignore_ascii_case(level))
        .and_then(|&(_, label)| {
            reasoning_effort_level(label).map(|level| ThinkSuffix {
                level,
                effort_label: label,
            })
        })
        .ok_or_else(|| GatewayFault::bad_request("INVALID_REASONING_EFFORT").with_param("model"))?;
    Ok((base, Some(suffix)))
}

/// Returns `true` when a model name carries its own thinking control: a `@think=` suffix or
/// an effort alias suffix such as `-low`.
#[must_use]
pub fn model_carries_thinking_control(raw: &str) -> bool {
    match split_think_suffix(raw) {
        Ok((_, Some(_))) | Err(_) => true,
        Ok((base, None)) => resolve_native_model_alias(base)
            .is_some_and(|alias| alias.default_thinking_level.is_some()),
    }
}

/// Operator default for requests without any thinking control (`defaultThinkingLevel`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DefaultThinkingLevel {
    /// Keeps the built-in per-route default.
    #[default]
    Auto,
    Off,
    Low,
    Medium,
    High,
}

impl DefaultThinkingLevel {
    /// Parses the exact lowercase setting value.
    #[must_use]
    pub fn parse(raw: &str) -> Option<Self> {
        match raw {
            "auto" => Some(Self::Auto),
            "off" => Some(Self::Off),
            "low" => Some(Self::Low),
            "medium" => Some(Self::Medium),
            "high" => Some(Self::High),
            _ => None,
        }
    }

    /// Native level this default forces, or `None` for `auto`.
    #[must_use]
    pub const fn native_level(self) -> Option<u8> {
        match self {
            Self::Auto => None,
            Self::Off => Some(0),
            Self::Low => Some(1),
            Self::Medium | Self::High => Some(2),
        }
    }
}

/// Whether upstream reasoning or thinking text may reach the client.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReasoningOutput {
    Return,
    Suppress,
}

/// Whether the `extendedThinkingEnabled` master switch allows thinking at all.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExtendedThinking {
    Enabled,
    Disabled,
}

/// Operator thinking settings applied to every chat turn.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ThinkingPolicy {
    pub default_level: DefaultThinkingLevel,
    pub extended_thinking: ExtendedThinking,
}

impl Default for ThinkingPolicy {
    fn default() -> Self {
        Self {
            default_level: DefaultThinkingLevel::Auto,
            extended_thinking: ExtendedThinking::Enabled,
        }
    }
}

impl ThinkingPolicy {
    /// Level for a request that carries no thinking control: the operator default, else `builtin`.
    #[must_use]
    pub fn uncontrolled_level(self, builtin: u8) -> u8 {
        self.default_level.native_level().unwrap_or(builtin)
    }

    /// Applies the master switch to a resolved level.
    #[must_use]
    pub const fn effective_level(self, level: u8) -> u8 {
        match self.extended_thinking {
            ExtendedThinking::Enabled => level,
            ExtendedThinking::Disabled => 0,
        }
    }

    #[must_use]
    pub const fn reasoning_output(self) -> ReasoningOutput {
        match self.extended_thinking {
            ExtendedThinking::Enabled => ReasoningOutput::Return,
            ExtendedThinking::Disabled => ReasoningOutput::Suppress,
        }
    }

    /// Resolves the effective level from the precedence chain documented on this module.
    #[must_use]
    pub fn resolve_level(
        self,
        suffix: Option<ThinkSuffix>,
        explicit: Option<u8>,
        alias_default: Option<u8>,
        builtin: u8,
    ) -> u8 {
        let level = suffix
            .map(|s| s.level)
            .or(explicit)
            .or(alias_default)
            .unwrap_or_else(|| self.uncontrolled_level(builtin));
        self.effective_level(level)
    }
}

/// Native level and echoed effort label resolved for an `OpenAI` Chat or Responses body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ResolvedThinking {
    pub level: u8,
    pub requested_effort: Option<String>,
}

/// Validates `reasoning_effort`, `reasoning.effort` and `thinking_level`, then resolves the
/// level. A `@think=` suffix wins without a conflict check; body controls still type-check.
pub(crate) fn resolve_openai_thinking(
    obj: &Map<String, Value>,
    alias: &ResolvedModelAlias,
    suffix: Option<ThinkSuffix>,
    policy: ThinkingPolicy,
) -> Result<ResolvedThinking, GatewayFault> {
    let mut controls = Vec::new();
    let mut requested_effort = None;
    if let Some(eff) = obj.get("reasoning_effort") {
        let s = eff
            .as_str()
            .ok_or_else(|| GatewayFault::bad_request("INVALID_REASONING_EFFORT"))?;
        let level = reasoning_effort_level(s)
            .ok_or_else(|| GatewayFault::bad_request("INVALID_REASONING_EFFORT"))?;
        controls.push(level);
        requested_effort = Some(s.to_string());
    }
    if let Some(r_val) = obj.get("reasoning")
        && !r_val.is_null()
    {
        let r_obj = r_val
            .as_object()
            .ok_or_else(|| GatewayFault::bad_request("INVALID_REASONING_EFFORT"))?;
        if let Some(eff) = r_obj.get("effort")
            && !eff.is_null()
        {
            let s = eff
                .as_str()
                .ok_or_else(|| GatewayFault::bad_request("INVALID_REASONING_EFFORT"))?;
            let level = reasoning_effort_level(s)
                .ok_or_else(|| GatewayFault::bad_request("INVALID_REASONING_EFFORT"))?;
            controls.push(level);
            if requested_effort.is_none() {
                requested_effort = Some(s.to_string());
            }
        }
    }
    if let Some(tl) = obj.get("thinking_level") {
        let n = tl
            .as_u64()
            .and_then(|v| u8::try_from(v).ok())
            .filter(|&v| v <= 4)
            .ok_or_else(|| GatewayFault::bad_request("INVALID_THINKING_LEVEL"))?;
        if n == 3 {
            return Err(GatewayFault::new("NATIVE_DEEP_THINK_UNSUPPORTED", 422));
        }
        controls.push(n);
    }
    if let Some(s) = suffix {
        return Ok(ResolvedThinking {
            level: policy.effective_level(s.level),
            requested_effort: Some(s.effort_label.to_string()),
        });
    }
    if let Some((first, rest)) = controls.split_first()
        && rest.iter().any(|c| c != first)
    {
        return Err(GatewayFault::bad_request("CONFLICTING_THINKING_SETTINGS"));
    }
    if requested_effort.is_none() && controls.is_empty() {
        requested_effort = alias.default_effort_label.map(str::to_string);
    }
    Ok(ResolvedThinking {
        level: policy.resolve_level(
            None,
            controls.first().copied(),
            alias.default_thinking_level,
            2,
        ),
        requested_effort,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn suffix(raw: &str) -> Option<(u8, &'static str)> {
        split_think_suffix(raw)
            .unwrap()
            .1
            .map(|s| (s.level, s.effort_label))
    }

    #[test]
    fn splits_case_insensitive_think_suffix_with_effort_mapping() {
        let table = [
            ("none", 0, "none"),
            ("OFF", 0, "none"),
            ("Minimal", 0, "minimal"),
            ("low", 1, "low"),
            ("medium", 2, "medium"),
            ("HIGH", 2, "high"),
            ("xhigh", 2, "xhigh"),
            ("max", 2, "xhigh"),
        ];
        for (level, native, label) in table {
            let raw = format!("gemini-neon@Think={level}");
            assert_eq!(split_think_suffix(&raw).unwrap().0, "gemini-neon", "{raw}");
            assert_eq!(suffix(&raw), Some((native, label)), "{raw}");
        }
        for plain in [
            "gemini-neon",
            "gemini-neon@",
            "gemini-neon@other=1",
            "a@thin",
            "@",
        ] {
            assert_eq!(split_think_suffix(plain).unwrap(), (plain, None), "{plain}");
        }
        for bad in [
            "gemini-neon@think=",
            "gemini-neon@think=turbo",
            "x@think=high ",
        ] {
            let err = split_think_suffix(bad).unwrap_err();
            assert_eq!(
                (err.code.as_str(), err.http_status()),
                ("INVALID_REASONING_EFFORT", 400)
            );
        }
        // Only the last `@` segment is the suffix.
        assert_eq!(
            split_think_suffix("a@think=low@think=high").unwrap().0,
            "a@think=low"
        );
    }

    #[test]
    fn model_controls_and_policy_precedence() {
        assert!(model_carries_thinking_control("gemini-neon@think=low"));
        assert!(model_carries_thinking_control("gemini-neon-low"));
        assert!(model_carries_thinking_control("gemini-neon@think=bogus"));
        assert!(!model_carries_thinking_control("gemini-neon"));
        assert!(!model_carries_thinking_control("gemini-4-neon"));

        let low = ThinkingPolicy {
            default_level: DefaultThinkingLevel::Low,
            extended_thinking: ExtendedThinking::Enabled,
        };
        let forced = Some(ThinkSuffix {
            level: 0,
            effort_label: "none",
        });
        assert_eq!(low.resolve_level(forced, Some(2), Some(2), 2), 0);
        assert_eq!(low.resolve_level(None, Some(2), Some(1), 2), 2);
        assert_eq!(low.resolve_level(None, None, Some(2), 2), 2);
        assert_eq!(low.resolve_level(None, None, None, 2), 1);
        assert_eq!(
            ThinkingPolicy::default().resolve_level(None, None, None, 2),
            2
        );
        let off = ThinkingPolicy {
            default_level: DefaultThinkingLevel::High,
            extended_thinking: ExtendedThinking::Disabled,
        };
        let high = Some(ThinkSuffix {
            level: 2,
            effort_label: "high",
        });
        assert_eq!(off.resolve_level(high, Some(2), Some(2), 2), 0);
        assert_eq!(off.reasoning_output(), ReasoningOutput::Suppress);
        for (raw, level) in [
            ("off", Some(0)),
            ("low", Some(1)),
            ("medium", Some(2)),
            ("high", Some(2)),
        ] {
            assert_eq!(
                DefaultThinkingLevel::parse(raw).and_then(DefaultThinkingLevel::native_level),
                level
            );
        }
        assert_eq!(
            DefaultThinkingLevel::parse("auto"),
            Some(DefaultThinkingLevel::Auto)
        );
        assert_eq!(DefaultThinkingLevel::parse("Auto"), None);
    }
}

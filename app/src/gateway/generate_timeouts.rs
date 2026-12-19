//! Per-family text turn budgets from `GATEWAY_GENERATE_TIMEOUTS`. A family override replaces
//! the `timeoutMs` setting for that model's turns: whole turns get it as a total budget, and
//! streams get it per content progress, so a stream may run longer while it keeps producing.
//! Families without an override keep `timeoutMs` as a total budget for both.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use serde_json::json;

use crate::gateway::environment::EnvSnapshot;
use crate::gateway::state::canonical_key_model;
use crate::wire::transport::H2Stream;

const MIN_TIMEOUT_SECS: u64 = 1;
const MAX_TIMEOUT_SECS: u64 = 3_600;

/// Override budgets by canonical model ID. The gateway ships none.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GenerateTimeouts(BTreeMap<&'static str, Duration>);

/// Resolves a family name the way model names resolve elsewhere: `neon`, `gemini-neon` and old
/// names such as `pro` (`gemini-2.5-pro`), `flash` (`gemini-2.5-flash`) or `argon` all name
/// the canonical model that `canonical_key_model` maps them to.
fn canonical_family(name: &str) -> Option<&'static str> {
    let name = name.trim().to_ascii_lowercase();
    if name.is_empty() {
        return None;
    }
    canonical_key_model(&name)
        .or_else(|| canonical_key_model(&format!("gemini-{name}")))
        .or_else(|| canonical_key_model(&format!("gemini-2.5-{name}")))
}

fn parse_entry(entry: &str) -> Option<(&'static str, Duration)> {
    let (family, secs) = entry.split_once('=')?;
    let secs = secs
        .trim()
        .parse::<u64>()
        .ok()
        .filter(|s| (MIN_TIMEOUT_SECS..=MAX_TIMEOUT_SECS).contains(s))?;
    Some((canonical_family(family)?, Duration::from_secs(secs)))
}

impl GenerateTimeouts {
    /// Parses `family=seconds[,family=seconds...]` with seconds in `1..=3600`. Returns the table
    /// and the zero-based indexes it ignored: malformed entries, unknown families, values out of
    /// range and repeats of an earlier family.
    #[must_use]
    pub fn parse(raw: &str) -> (Self, Vec<usize>) {
        let mut table = BTreeMap::new();
        let mut ignored = Vec::new();
        if raw.trim().is_empty() {
            return (Self(table), ignored);
        }
        for (index, entry) in raw.split(',').enumerate() {
            match parse_entry(entry) {
                Some((model, budget)) if !table.contains_key(model) => {
                    table.insert(model, budget);
                }
                _ => ignored.push(index),
            }
        }
        (Self(table), ignored)
    }

    /// Reads `GATEWAY_GENERATE_TIMEOUTS` and logs each ignored entry by index only.
    #[must_use]
    pub fn from_env(env: &EnvSnapshot) -> Self {
        let raw = env.get("GATEWAY_GENERATE_TIMEOUTS").unwrap_or_default();
        let (timeouts, ignored) = Self::parse(&raw);
        for index in ignored {
            eprintln!(
                "{}",
                json!({ "event": "generate_timeouts.entry_ignored", "index": index })
            );
        }
        timeouts
    }

    /// The override budget for `model`, if its family has one.
    #[must_use]
    pub fn get(&self, model: &str) -> Option<Duration> {
        canonical_key_model(model).and_then(|id| self.0.get(id).copied())
    }
}

/// Computes the upstream `grpc-timeout` / absolute ceiling for a streamed turn so active
/// streams are not terminated prematurely by the initial per-progress budget.
#[must_use]
pub(crate) fn stream_grpc_timeout_ceiling(progress_budget: Duration) -> Duration {
    progress_budget
        .saturating_mul(10)
        .clamp(Duration::from_secs(1_800), Duration::from_secs(3_600))
}

/// Moves a streamed turn's deadline forward whenever new answer or reasoning text arrives.
/// Frames that change neither, such as upstream heartbeats, leave it where it is.
#[derive(Debug)]
pub(crate) struct ProgressDeadline {
    budget: Option<Duration>,
    ceiling: Option<Instant>,
    seen: (usize, usize),
}

impl ProgressDeadline {
    /// `budget` is the per-progress window; `ceiling` caps total wall-clock duration.
    pub(crate) fn with_ceiling(budget: Option<Duration>, ceiling: Option<Instant>) -> Self {
        Self {
            budget,
            ceiling,
            seen: (0, 0),
        }
    }

    /// Records the current answer and reasoning lengths after a data chunk. When either grew,
    /// sets `deadline` and the stream's deadline to one budget from now (bounded by `ceiling`).
    /// Lengths that shrink, as when a retry starts a new attempt, only reset the baseline.
    pub(crate) fn observe(
        &mut self,
        text_len: usize,
        thought_len: usize,
        deadline: &mut Instant,
        stream: &mut H2Stream,
    ) {
        let Some(budget) = self.budget else {
            return;
        };
        let grew = text_len > self.seen.0 || thought_len > self.seen.1;
        self.seen = (text_len, thought_len);
        if grew {
            let next = Instant::now() + budget;
            *deadline = match self.ceiling {
                Some(cap) => next.min(cap),
                None => next,
            };
            stream.set_deadline(*deadline);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_families_synonyms_and_ignores_bad_entries_by_index() {
        let (t, ignored) = GenerateTimeouts::parse(
            "neon=300, hydrogen=120,flash-lite=60,carbon=300,bogus=5,pro=9,neon,x=,flash-lite=0,carbon=3601",
        );
        assert_eq!(ignored, [4, 5, 6, 7, 8, 9]);
        assert_eq!(t.get("gemini-neon"), Some(Duration::from_secs(300)));
        assert_eq!(t.get("gemini-2.5-flash"), Some(Duration::from_secs(120)));
        assert_eq!(t.get("gemini-flash-lite"), Some(Duration::from_secs(60)));
        assert_eq!(
            t.get("models/gemini-carbon"),
            Some(Duration::from_secs(300))
        );
        assert_eq!(t.get("gpt-4"), None);
    }

    #[test]
    fn old_names_follow_the_model_catalog() {
        for (name, want) in [
            ("pro", "gemini-neon"),
            ("PRO", "gemini-neon"),
            ("flash", "gemini-helium"),
            ("helium", "gemini-helium"),
            ("hydrogen", "gemini-helium"),
            ("gemini-flash-lite", "gemini-flash-lite"),
            ("argon", "gemini-neon"),
            ("carbon", "gemini-carbon"),
        ] {
            assert_eq!(canonical_family(name), Some(want), "{name}");
        }
        assert_eq!(canonical_family(""), None);
        assert_eq!(canonical_family("lite"), None);
        let (t, _) = GenerateTimeouts::parse("hydrogen=1");
        assert_eq!(t.get("gemini-neon"), None, "no built-in budgets");
        assert_eq!(
            GenerateTimeouts::parse(" "),
            (GenerateTimeouts::default(), vec![])
        );
    }
}

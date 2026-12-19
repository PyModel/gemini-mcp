//! Canned sentences the upstream sends in place of an answer during outages. A finished turn
//! whose whole answer is one of them is an upstream failure (`UPSTREAM_GENERIC_FAILURE`), not
//! content: it fails over like an empty response and is never returned or stored. Streams hold
//! text while it could still become one of them.

use std::sync::Mutex;

use serde_json::json;

use crate::gateway::environment::EnvSnapshot;
use crate::gateway::error::GatewayFault;
use crate::gateway::telemetry::TelemetryStore;

/// Fault code for a turn that answered with a canned failure or refusal sentence.
pub const UPSTREAM_GENERIC_FAILURE: &str = "UPSTREAM_GENERIC_FAILURE";

/// Most `GATEWAY_FAILURE_REPLIES` entries kept; later ones are ignored.
const MAX_OPERATOR_REPLIES: usize = 32;
/// Longest operator sentence in bytes. A longer reply is a real answer, not a canned sentence.
const MAX_REPLY_BYTES: usize = 512;

const BUILT_IN_FAILURES: [&str; 3] = [
    "I seem to be encountering an error. Can I try something else for you?",
    "I'm having a hard time fulfilling your request. Can I help you with something else instead?",
    "I encountered an error doing what you asked. Could you try again?",
];

const BUILT_IN_REFUSALS: [&str; 3] = [
    "I'm just a language model, so I can't help you with that.",
    "I'm a language model and don't have the capacity to help with that.",
    "我只是一个语言模型，无法提供这方面的帮助。",
];

/// Which list a canned reply came from. Telemetry records this, never the text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GenericReplyClass {
    /// An outage sentence, built in or from `GATEWAY_FAILURE_REPLIES`.
    Failure,
    /// A "language model" refusal sentence.
    Refusal,
}

impl GenericReplyClass {
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Failure => "failure",
            Self::Refusal => "refusal",
        }
    }
}

/// The built-in sentences plus the operator's `GATEWAY_FAILURE_REPLIES`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GenericReplies {
    operator: Vec<String>,
}

impl GenericReplies {
    /// Parses `sentence|sentence|...`. Entries are trimmed and empty ones skipped. Returns the
    /// list and the zero-based indexes it ignored: entries over 512 bytes, repeats of a known
    /// sentence and entries past the 32nd.
    #[must_use]
    pub fn parse(raw: &str) -> (Self, Vec<usize>) {
        let mut operator: Vec<String> = Vec::new();
        let mut ignored = Vec::new();
        for (index, entry) in raw.split('|').enumerate() {
            let entry = entry.trim();
            if entry.is_empty() {
                continue;
            }
            let known = BUILT_IN_FAILURES
                .iter()
                .chain(&BUILT_IN_REFUSALS)
                .any(|s| *s == entry)
                || operator.iter().any(|s| s == entry);
            if known || entry.len() > MAX_REPLY_BYTES || operator.len() >= MAX_OPERATOR_REPLIES {
                ignored.push(index);
            } else {
                operator.push(entry.to_string());
            }
        }
        (Self { operator }, ignored)
    }

    /// Reads `GATEWAY_FAILURE_REPLIES` and logs each ignored entry by index only.
    #[must_use]
    pub fn from_env(env: &EnvSnapshot) -> Self {
        let raw = env.get("GATEWAY_FAILURE_REPLIES").unwrap_or_default();
        let (replies, ignored) = Self::parse(&raw);
        for index in ignored {
            eprintln!(
                "{}",
                json!({ "event": "failure_replies.entry_ignored", "index": index })
            );
        }
        replies
    }

    /// The class of `text` when, without surrounding whitespace, it is exactly one sentence.
    /// Built-in sentences fold internal Unicode whitespace (capped at 1,024 bytes); operator
    /// sentences require an exact trimmed match. Case and punctuation must match.
    #[must_use]
    pub fn classify(&self, text: &str) -> Option<GenericReplyClass> {
        let trimmed = text.trim();
        if let Some((_, class)) = self
            .operator
            .iter()
            .find(|s| s.as_str() == trimmed)
            .map(|s| (s.as_str(), GenericReplyClass::Failure))
        {
            return Some(class);
        }
        if trimmed.len() > 1_024 {
            return None;
        }
        let folded = trimmed.split_whitespace().collect::<Vec<_>>().join(" ");
        if BUILT_IN_FAILURES.contains(&folded.as_str()) {
            return Some(GenericReplyClass::Failure);
        }
        if BUILT_IN_REFUSALS.contains(&folded.as_str()) {
            return Some(GenericReplyClass::Refusal);
        }
        None
    }

    /// Whether streamed `text` could still grow into one sentence, so it must not be sent yet.
    #[must_use]
    pub fn may_become(&self, text: &str) -> bool {
        let trimmed = text.trim();
        if self.operator.iter().any(|s| s.starts_with(trimmed)) {
            return true;
        }
        if trimmed.len() > 1_024 {
            return false;
        }
        let folded = trimmed.split_whitespace().collect::<Vec<_>>().join(" ");
        let trailing_ws = text
            .trim_start()
            .chars()
            .last()
            .is_some_and(char::is_whitespace);
        BUILT_IN_FAILURES
            .iter()
            .chain(BUILT_IN_REFUSALS.iter())
            .any(|sentence| {
                if folded.is_empty() || folded == *sentence {
                    return true;
                }
                if trailing_ws {
                    sentence.starts_with(folded.as_str())
                        && sentence.as_bytes().get(folded.len()).copied() == Some(b' ')
                } else {
                    sentence.starts_with(folded.as_str())
                }
            })
    }

    /// Whether a stream must hold `text`: nothing of the answer has been sent and the text
    /// could still become a sentence.
    #[must_use]
    pub fn holds(&self, emitted: &str, text: &str) -> bool {
        emitted.is_empty() && self.may_become(text)
    }

    /// The fault for a finished turn's raw answer text: `EMPTY_NATIVE_RESPONSE` when empty,
    /// `UPSTREAM_GENERIC_FAILURE` when it is a canned sentence (counted in telemetry by class),
    /// otherwise none.
    #[cfg(test)]
    pub(crate) fn finished_text_fault(
        &self,
        text: &str,
        telemetry: Option<&Mutex<TelemetryStore>>,
    ) -> Option<GatewayFault> {
        self.finished_text_fault_for_prompt(text, None, telemetry)
    }

    /// Like [`Self::finished_text_fault`], exempting a canned sentence that already appeared
    /// literally in the caller's prompt (`prompt_text`).
    pub(crate) fn finished_text_fault_for_prompt(
        &self,
        text: &str,
        prompt_text: Option<&str>,
        telemetry: Option<&Mutex<TelemetryStore>>,
    ) -> Option<GatewayFault> {
        if text.trim().is_empty() {
            return Some(GatewayFault::new("EMPTY_NATIVE_RESPONSE", 502));
        }
        let class = self.classify(text)?;
        let folded = text.split_whitespace().collect::<Vec<_>>().join(" ");
        if prompt_text.is_some_and(|p| p.contains(text.trim()) || p.contains(folded.as_str())) {
            return None;
        }
        if let Some(Ok(mut telem)) = telemetry.map(Mutex::lock) {
            telem.record_generic_reply(class.as_str());
        }
        Some(GatewayFault::new(UPSTREAM_GENERIC_FAILURE, 502))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classifies_built_in_sentences_after_trimming_only() {
        let replies = GenericReplies::default();
        for (text, want) in [
            (
                "I seem to be encountering an error. Can I try something else for you?",
                Some(GenericReplyClass::Failure),
            ),
            (
                "\n  I'm just a language model, so I can't help you with that.  ",
                Some(GenericReplyClass::Refusal),
            ),
            (
                "I'm a language model and don't have the capacity to help with that.",
                Some(GenericReplyClass::Refusal),
            ),
            (
                "我只是一个语言模型，无法提供这方面的帮助。",
                Some(GenericReplyClass::Refusal),
            ),
            (
                "I seem to be encountering an error. Can I try something else for you",
                None,
            ),
            (
                "i seem to be encountering an error. Can I try something else for you?",
                None,
            ),
            (
                "I'm just a language model, so I can't help you with that. But",
                None,
            ),
            ("", None),
        ] {
            assert_eq!(replies.classify(text), want, "{text:?}");
        }
    }

    #[test]
    fn parse_trims_skips_empty_and_ignores_long_repeated_and_excess_entries() {
        let long = "x".repeat(MAX_REPLY_BYTES + 1);
        let raw = format!(
            " Busy now. || {long} |Busy now.| I'm just a language model, so I can't help you with that.|ok"
        );
        let (replies, ignored) = GenericReplies::parse(&raw);
        assert_eq!(replies.operator, ["Busy now.", "ok"]);
        assert_eq!(ignored, [2, 3, 4]);
        assert_eq!(
            replies.classify("Busy now."),
            Some(GenericReplyClass::Failure)
        );
        assert_eq!(
            GenericReplies::parse("  "),
            (GenericReplies::default(), vec![])
        );

        let many: Vec<String> = (0..40).map(|i| format!("s{i}")).collect();
        let (replies, ignored) = GenericReplies::parse(&many.join("|"));
        assert_eq!(replies.operator.len(), MAX_OPERATOR_REPLIES);
        assert_eq!(ignored, (32..40).collect::<Vec<_>>());
    }

    #[test]
    fn holds_prefixes_until_the_text_diverges_or_something_was_sent() {
        let replies = GenericReplies::default();
        for prefix in ["", "  ", "I", "I seem to be ", "I  seem", "I'm", "我只是"] {
            assert!(replies.holds("", prefix), "{prefix:?}");
        }
        for text in ["Hello", "I seem to bee", "我们"] {
            assert!(!replies.holds("", text), "{text:?}");
        }
        let (custom, _) = GenericReplies::parse("Busy now.");
        assert!(custom.holds("", "Busy "));
        assert!(!custom.holds("", "Busy  now"));
        assert!(!replies.holds("sent", "I"));
    }

    #[test]
    fn finished_text_fault_maps_empty_and_canned_text() {
        let replies = GenericReplies::default();
        let telem = Mutex::new(TelemetryStore::default());
        let code = |text: &str| {
            replies
                .finished_text_fault(text, Some(&telem))
                .map(|f| (f.code, f.status))
        };
        assert_eq!(code(""), Some(("EMPTY_NATIVE_RESPONSE".into(), 502)));
        assert_eq!(
            code("   \n\t  "),
            Some(("EMPTY_NATIVE_RESPONSE".into(), 502))
        );
        assert_eq!(
            code("I'm a language model and don't have the capacity to help with that."),
            Some((UPSTREAM_GENERIC_FAILURE.into(), 502))
        );
        assert_eq!(code("A real answer."), None);
        let telem = telem.lock().unwrap();
        assert_eq!(
            telem.generic_replies_json(),
            serde_json::json!({ "refusal": 1 })
        );
        assert_eq!(
            telem.audit_json(),
            Vec::<serde_json::Value>::new(),
            "audit log stays free"
        );
    }
}

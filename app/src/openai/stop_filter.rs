//! UTF-8-safe incremental streaming stop-sequence detector and truncator (`G-06`).
//!
//! Handles stop sequences split across arbitrary streaming chunks without ever slicing inside
//! a multibyte UTF-8 codepoint. Supports both `OpenAI` `stop` (`string | string[]`) and Anthropic
//! `stop_sequences` (`string[]`).

use serde_json::Value;

use crate::gateway::error::GatewayFault;

const MAX_STOP_SEQUENCES: usize = 16;
const MAX_STOP_SEQUENCE_BYTES: usize = 256;

/// Parses and validates `OpenAI` `stop` (`null | string | string[]`) or Anthropic `stop_sequences`.
pub fn parse_stop_sequences(raw: Option<&Value>) -> Result<Vec<String>, GatewayFault> {
    let Some(val) = raw else {
        return Ok(Vec::new());
    };
    if val.is_null() {
        return Ok(Vec::new());
    }
    let mut out = Vec::new();
    match val {
        Value::String(s) => {
            if s.is_empty() || s.len() > MAX_STOP_SEQUENCE_BYTES {
                return Err(GatewayFault::bad_request("INVALID_STOP_SEQUENCE"));
            }
            out.push(s.clone());
        }
        Value::Array(items) => {
            if items.len() > MAX_STOP_SEQUENCES {
                return Err(GatewayFault::bad_request("INVALID_STOP_SEQUENCE"));
            }
            for item in items {
                let Some(s) = item.as_str() else {
                    return Err(GatewayFault::bad_request("INVALID_STOP_SEQUENCE"));
                };
                if s.is_empty() || s.len() > MAX_STOP_SEQUENCE_BYTES {
                    return Err(GatewayFault::bad_request("INVALID_STOP_SEQUENCE"));
                }
                if !out.contains(&s.to_string()) {
                    out.push(s.to_string());
                }
            }
        }
        _ => return Err(GatewayFault::bad_request("INVALID_STOP_SEQUENCE")),
    }
    Ok(out)
}

/// Incremental streaming stop-sequence filter holding at most `max_seq_len - 1` trailing bytes
/// so matches split across chunk boundaries are detected deterministically (`G-06`).
#[derive(Debug, Clone)]
pub struct StopSequenceFilter {
    stops: Vec<String>,
    max_len: usize,
    buf: String,
    seeded_len: usize,
    stopped: bool,
    matched_sequence: Option<String>,
}

impl StopSequenceFilter {
    #[must_use]
    pub fn new(stop_sequences: &[String]) -> Self {
        let stops: Vec<String> = stop_sequences
            .iter()
            .filter(|s| !s.is_empty())
            .cloned()
            .collect();
        let max_len = stops.iter().map(String::len).max().unwrap_or(0);
        Self {
            stops,
            max_len,
            buf: String::new(),
            seeded_len: 0,
            stopped: false,
            matched_sequence: None,
        }
    }

    /// Seeds the filter with up to `max_len - 1` trailing bytes of already-emitted text so a
    /// stop sequence split across a mid-stream continuation boundary is detected without
    /// re-emitting any previously delivered bytes.
    pub fn seed_boundary_tail(&mut self, emitted: &str) {
        self.buf.clear();
        self.seeded_len = 0;
        self.stopped = false;
        self.matched_sequence = None;
        let keep = self.max_len.saturating_sub(1);
        if keep == 0 || emitted.is_empty() {
            return;
        }
        let mut start = emitted.len().saturating_sub(keep);
        while start < emitted.len() && !emitted.is_char_boundary(start) {
            start += 1;
        }
        if let Some(tail) = emitted.get(start..) {
            self.buf.push_str(tail);
            self.seeded_len = tail.len();
        }
    }

    #[must_use]
    pub fn is_active(&self) -> bool {
        !self.stops.is_empty()
    }

    #[must_use]
    pub fn is_stopped(&self) -> bool {
        self.stopped
    }

    #[must_use]
    pub fn matched_sequence(&self) -> Option<&str> {
        self.matched_sequence.as_deref()
    }

    /// Feeds the next text delta and returns the safe prefix ready for immediate emission.
    pub fn push(&mut self, delta: &str) -> String {
        if self.stopped || delta.is_empty() {
            return String::new();
        }
        if self.stops.is_empty() {
            return delta.to_string();
        }
        self.buf.push_str(delta);

        let mut earliest: Option<(usize, &str)> = None;
        for seq in &self.stops {
            if let Some(idx) = self.buf.find(seq.as_str()) {
                let replace = match earliest {
                    None => true,
                    Some((cur_idx, cur_seq)) => {
                        idx < cur_idx || (idx == cur_idx && seq.len() > cur_seq.len())
                    }
                };
                if replace {
                    earliest = Some((idx, seq.as_str()));
                }
            }
        }
        if let Some((idx, seq)) = earliest {
            let matched = seq.to_string();
            // idx comes from str::find, so it is a char boundary; never re-emit seeded bytes.
            let out = if idx > self.seeded_len {
                self.buf
                    .get(self.seeded_len..idx)
                    .unwrap_or_default()
                    .to_string()
            } else {
                String::new()
            };
            self.buf.clear();
            self.seeded_len = 0;
            self.stopped = true;
            self.matched_sequence = Some(matched);
            return out;
        }

        let keep = self.max_len.saturating_sub(1);
        if self.buf.len() <= keep {
            return String::new();
        }
        // Step down to the nearest UTF-8 character boundary so multibyte characters never split.
        let mut emit_len = self.buf.len() - keep;
        while emit_len > 0 && !self.buf.is_char_boundary(emit_len) {
            emit_len -= 1;
        }
        if emit_len == 0 {
            return String::new();
        }
        let drained: String = self.buf.drain(..emit_len).collect();
        let skip = self.seeded_len.min(drained.len());
        self.seeded_len -= skip;
        if skip == 0 {
            drained
        } else {
            drained.get(skip..).unwrap_or_default().to_string()
        }
    }

    /// Flushes any remaining buffered text when the upstream stream ends without a stop match.
    pub fn flush(&mut self) -> String {
        if self.stopped || self.buf.is_empty() {
            self.buf.clear();
            self.seeded_len = 0;
            return String::new();
        }
        let out = self
            .buf
            .get(self.seeded_len..)
            .unwrap_or_default()
            .to_string();
        self.buf.clear();
        self.seeded_len = 0;
        out
    }

    /// Applies stop-sequence truncation to a complete response in one pass.
    #[must_use]
    pub fn apply_complete(text: &str, stop_sequences: &[String]) -> (String, Option<String>) {
        if stop_sequences.is_empty() {
            return (text.to_string(), None);
        }
        let mut filter = Self::new(stop_sequences);
        let mut out = filter.push(text);
        out.push_str(&filter.flush());
        (out, filter.matched_sequence)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn stop_filter_handles_cross_chunk_boundaries_and_multibyte_utf8() {
        let stops = vec!["END_TOKEN".to_string(), "。停".to_string()];
        let mut sf = StopSequenceFilter::new(&stops);

        let mut emitted = String::new();
        for chunk in ["Hello ", "wor", "ld END", "_TOK", "EN trailing"] {
            emitted.push_str(&sf.push(chunk));
        }
        emitted.push_str(&sf.flush());
        assert_eq!(emitted, "Hello world ");
        assert!(sf.is_stopped());
        assert_eq!(sf.matched_sequence(), Some("END_TOKEN"));

        // Multibyte UTF-8 sequence split cleanly across chunks without panicking
        let mut sf2 = StopSequenceFilter::new(&stops);
        let mut out2 = String::new();
        for chunk in ["你好世界", "。", "停", "后面不要"] {
            out2.push_str(&sf2.push(chunk));
        }
        out2.push_str(&sf2.flush());
        assert_eq!(out2, "你好世界");
        assert_eq!(sf2.matched_sequence(), Some("。停"));

        // Validation rejects empty strings, non-strings, and > 16 items
        assert_eq!(
            parse_stop_sequences(Some(&json!("STOP"))).unwrap(),
            vec!["STOP"]
        );
        assert!(parse_stop_sequences(Some(&json!(""))).is_err());
        assert!(parse_stop_sequences(Some(&json!(42))).is_err());
        let too_many: Vec<Value> = (0..17).map(|i| json!(format!("s{i}"))).collect();
        assert!(parse_stop_sequences(Some(&Value::Array(too_many))).is_err());

        // Seeded boundary catches stop sequences split across a continuation reset without re-emitting tail
        let mut cross = StopSequenceFilter::new(&["STOP".to_string()]);
        cross.seed_boundary_tail("Hello ST");
        assert_eq!(cross.push("OP trailing prose"), "");
        assert!(cross.is_stopped());
        assert_eq!(cross.matched_sequence(), Some("STOP"));
        assert_eq!(cross.flush(), "");

        // Non-matching continuation after seeded tail emits only the new continuation bytes
        let mut cont_ok = StopSequenceFilter::new(&["STOP".to_string()]);
        cont_ok.seed_boundary_tail("Hello ST");
        let mut cont_out = cont_ok.push("AR continues cleanly");
        cont_out.push_str(&cont_ok.flush());
        assert_eq!(cont_out, "AR continues cleanly");
        assert!(!cont_ok.is_stopped());
    }
}

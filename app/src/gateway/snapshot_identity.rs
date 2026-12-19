//! Same-ID response snapshot identity tracking, uncommitted revision resets
//! (`X-Gemini-Response-Revisions`), and post-commit non-monotonic prefix rebasing.

#![forbid(unsafe_code)]

use crate::gateway::error::GatewayFault;

pub const MAX_RESPONSE_REVISIONS: u32 = 4_096;

/// Result of observing a decoded response frame against the current snapshot state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SnapshotUpdate {
    /// Text grew monotonically (or stayed identical) under the same snapshot identity.
    Append,
    /// Same `response_id` replaced text *before* any output was committed to the client.
    ResetUncommitted,
    /// Same `response_id` rewrote raw text *after* commit, but visible text still preserves
    /// the already-published prefix.
    Rebased,
}

/// Tracks `ModelResponse.1` (`response_id`) consistency and monotonic/revision transitions.
#[derive(Debug, Default, Clone)]
pub struct SnapshotTracker {
    pub snapshot_id: Option<String>,
    pub raw_text: String,
    pub revision_count: u32,
}

impl SnapshotTracker {
    /// Validates `response_id` identity and checks whether `text` is monotonic, an uncommitted
    /// same-ID reset, or a valid post-commit rebase.
    pub fn observe_frame(
        &mut self,
        response_id: Option<&str>,
        text: &str,
        committed: bool,
        published_content: &str,
        visible_fn: impl FnOnce(&str) -> String,
    ) -> Result<SnapshotUpdate, GatewayFault> {
        let incoming_id = response_id.filter(|s| !s.is_empty());
        if let (Some(existing), Some(rid)) = (self.snapshot_id.as_deref(), incoming_id)
            && existing != rid
        {
            return Err(GatewayFault::new("INVALID_NATIVE_RESPONSE", 502));
        }

        if self.raw_text.is_empty() || text.starts_with(&self.raw_text) {
            if let Some(delta) = text.get(self.raw_text.len()..) {
                self.raw_text.push_str(delta);
            }
            if self.snapshot_id.is_none()
                && let Some(rid) = incoming_id
            {
                self.snapshot_id = Some(rid.to_string());
            }
            return Ok(SnapshotUpdate::Append);
        }

        // Non-monotonic replacement: requires verified matching `response_id` already bound
        // before this frame arrived.
        let same_id = incoming_id.is_some_and(|rid| self.snapshot_id.as_deref() == Some(rid));
        if !same_id {
            return Err(GatewayFault::new("NON_MONOTONIC_NATIVE_RESPONSE", 502));
        }

        if !committed {
            self.raw_text.clear();
            self.raw_text.push_str(text);
            self.revision_count = self
                .revision_count
                .saturating_add(1)
                .min(MAX_RESPONSE_REVISIONS);
            return Ok(SnapshotUpdate::ResetUncommitted);
        }

        // Post-commit rebase: allowed only if visible output still starts with published_content.
        let visible = visible_fn(text);
        if visible.starts_with(published_content) {
            self.raw_text.clear();
            self.raw_text.push_str(text);
            self.revision_count = self
                .revision_count
                .saturating_add(1)
                .min(MAX_RESPONSE_REVISIONS);
            Ok(SnapshotUpdate::Rebased)
        } else {
            Err(GatewayFault::new("NON_MONOTONIC_NATIVE_RESPONSE", 502))
        }
    }

    /// Validates `response_id` on a frame that carries no text update.
    pub fn observe_id_only(&mut self, response_id: Option<&str>) -> Result<(), GatewayFault> {
        if let Some(rid) = response_id.filter(|s| !s.is_empty()) {
            if let Some(ref existing) = self.snapshot_id {
                if existing != rid {
                    return Err(GatewayFault::new("INVALID_NATIVE_RESPONSE", 502));
                }
            } else {
                self.snapshot_id = Some(rid.to_string());
            }
        }
        Ok(())
    }
}

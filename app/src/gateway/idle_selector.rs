//! Multi-condition idle deadline selector (`PostToolError`, `PostComplete`, `PostTool`,
//! `PostOutput` with `45s` `awaiting_optional_tool` floor and `135s` thought-hold cap)
//! and split text/generation progress tracking with one-shot post-text thought rebase.

#![forbid(unsafe_code)]

use std::time::{Duration, Instant};

pub const POST_COMPLETE_GRACE_MS: u64 = 500;
pub const POST_TOOL_IDLE_MS: u64 = 6_000;
pub const POST_OUTPUT_TOOL_IDLE_FLOOR_MS: u64 = 45_000;
pub const MAX_IDLE_CEILING_MS: u64 = 600_000;

/// Selected idle-timeout branch in strict priority order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IdleKind {
    PostToolError,
    PostComplete,
    PostTool,
    PostOutput,
}

/// Snapshot of turn streaming facts evaluated by [`select_idle_deadline`].
#[derive(Debug, Clone, Copy)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "flat snapshot of independent streaming loop flags"
)]
pub struct IdleFacts {
    pub verified: bool,
    pub has_live_tool_error: bool,
    pub has_closed_tool_error: bool,
    pub live_tool_error_deadline: Option<Instant>,
    pub model_complete: bool,
    pub model_complete_at: Option<Instant>,
    pub has_text: bool,
    pub has_live_calls: bool,
    pub streaming_tool: bool,
    pub clean_output: bool,
    pub awaiting_optional_tool: bool,
    pub last_text_progress_at: Option<Instant>,
    pub last_gen_progress_at: Option<Instant>,
    pub post_complete_grace: Duration,
    pub post_tool_idle: Duration,
    pub post_text_idle: Duration,
}

fn remaining_since(origin: Option<Instant>, budget: Duration, now: Instant) -> Option<Duration> {
    let start = origin?;
    let elapsed = now.saturating_duration_since(start);
    Some(budget.saturating_sub(elapsed))
}

/// Evaluates the 5-tier priority idle selector, returning `None` when `!facts.verified` or
/// when no idle condition applies.
#[must_use]
pub fn select_idle_deadline(facts: &IdleFacts, now: Instant) -> Option<(IdleKind, Duration)> {
    if !facts.verified {
        return None;
    }

    // 1. Live or closed tool error.
    if facts.has_live_tool_error || facts.has_closed_tool_error {
        let tool_rem = facts
            .live_tool_error_deadline
            .map(|d| d.saturating_duration_since(now))
            .or_else(|| remaining_since(facts.last_text_progress_at, facts.post_tool_idle, now));
        let complete_rem = if facts.model_complete {
            remaining_since(facts.model_complete_at, facts.post_complete_grace, now)
        } else {
            None
        };
        let dur = match (tool_rem, complete_rem) {
            (Some(a), Some(b)) => a.min(b),
            (Some(a), None) | (None, Some(a)) => a,
            (None, None) => return None,
        };
        return Some((IdleKind::PostToolError, dur));
    }

    // 2. Model complete with text (never preempt an open tool envelope).
    if facts.model_complete && facts.has_text && !facts.streaming_tool {
        let dur = remaining_since(facts.model_complete_at, facts.post_complete_grace, now)?;
        return Some((IdleKind::PostComplete, dur));
    }

    // 3. Live tool calls completed and no tool fence currently streaming.
    if facts.has_live_calls && !facts.streaming_tool {
        let dur = remaining_since(facts.last_text_progress_at, facts.post_tool_idle, now)?;
        return Some((IdleKind::PostTool, dur));
    }

    // 4. Clean output (either awaiting optional tool or standard prose).
    if facts.clean_output {
        if facts.awaiting_optional_tool {
            let floor = Duration::from_millis(POST_OUTPUT_TOOL_IDLE_FLOOR_MS);
            let tool_idle = facts.post_text_idle.max(floor);
            let max_thought_hold = tool_idle
                .saturating_mul(3)
                .min(Duration::from_millis(MAX_IDLE_CEILING_MS));
            let gen_origin = facts.last_gen_progress_at.or(facts.last_text_progress_at);
            let gen_rem = remaining_since(gen_origin, tool_idle, now);
            let hold_rem = remaining_since(facts.last_text_progress_at, max_thought_hold, now);
            let dur = match (gen_rem, hold_rem) {
                (Some(a), Some(b)) => a.min(b),
                (Some(a), None) | (None, Some(a)) => a,
                (None, None) => return None,
            };
            return Some((IdleKind::PostOutput, dur));
        }
        let dur = remaining_since(facts.last_text_progress_at, facts.post_text_idle, now)?;
        return Some((IdleKind::PostOutput, dur));
    }

    None
}

/// Tracks separate text-progress vs generation-progress timestamps and one-shot post-text
/// thought-block high-water rebasing.
#[derive(Debug, Default, Clone)]
pub struct IdleProgressTracker {
    pub last_text_progress_at: Option<Instant>,
    pub last_gen_progress_at: Option<Instant>,
    pub thought_high_water_bytes: usize,
    pub allow_thought_rebase: bool,
}

impl IdleProgressTracker {
    /// Records new visible text growth (advances both text and generation progress clocks).
    pub fn on_text_progress(&mut self, now: Instant) {
        self.last_text_progress_at = Some(now);
        self.last_gen_progress_at = Some(now);
        self.allow_thought_rebase = true;
    }

    /// Records post-text thought frame byte length: advances `last_gen_progress_at` only when
    /// `frame_thought_bytes > thought_high_water_bytes`, with one-shot rebasing when a smaller
    /// restarted post-text thought block arrives.
    pub fn on_thought_bytes(&mut self, frame_thought_bytes: usize, now: Instant) {
        if frame_thought_bytes == 0 {
            return;
        }
        if frame_thought_bytes > self.thought_high_water_bytes {
            self.thought_high_water_bytes = frame_thought_bytes;
            self.allow_thought_rebase = false;
            self.last_gen_progress_at = Some(now);
        } else if self.allow_thought_rebase && frame_thought_bytes < self.thought_high_water_bytes {
            // One-shot rebase without advancing `last_gen_progress_at`.
            self.thought_high_water_bytes = frame_thought_bytes;
            self.allow_thought_rebase = false;
        }
    }

    /// Resets thought high-water state on an uncommitted same-ID snapshot revision.
    pub fn reset_on_revision(&mut self) {
        self.thought_high_water_bytes = 0;
        self.allow_thought_rebase = false;
    }
}

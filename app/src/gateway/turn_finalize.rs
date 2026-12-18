//! Finalizes a completed native turn into a [`TurnResult`]: grounding-span stripping,
//! prompt-tool extraction & schema validation, stop-sequence truncation, structured-output
//! validation, and usage estimation.

use std::collections::BTreeMap;
use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::{Value, json};

use crate::gateway::error::GatewayFault;
use crate::gateway::state::random_hex;
use crate::openai::contract::{NormalizedChatRequest, validate_structured_output_text};
use crate::openai::response::TurnResult;
use crate::openai::stop_filter::StopSequenceFilter;
use crate::openai::text_filter::strip_grounding_span_markers;
use crate::openai::thinking::ReasoningOutput;
use crate::openai::tool_nonce::extract_nonce_tool_calls;
use crate::openai::tool_protocol::extract_tool_calls;

pub(crate) fn finalize_turn_result(
    final_text: &str,
    reasoning_content: Option<&str>,
    completed: bool,
    declared_schemas: &BTreeMap<String, Value>,
    tool_nonce: Option<&str>,
    normalized: &NormalizedChatRequest,
    prompt_chars: usize,
) -> Result<TurnResult, GatewayFault> {
    // Strip upstream `[span_N](start_span|end_span)` grounding markers from prose while
    // preserving structured outputs (`response_format`), inline code, code fences, and tool JSON args.
    let strip_spans = normalized.response_format.is_none();
    let (mut extracted, matched_stop_sequence, output_bytes) = if declared_schemas.is_empty() {
        let pre_stop = if strip_spans {
            strip_grounding_span_markers(final_text).text
        } else {
            final_text.to_string()
        };
        let (stopped, matched) =
            StopSequenceFilter::apply_complete(&pre_stop, &normalized.stop_sequences);
        let bytes = stopped.len();
        (
            crate::openai::tool_protocol::ExtractedToolOutput {
                visible_text: stopped,
                tool_calls: Vec::new(),
            },
            matched,
            bytes,
        )
    } else {
        let mut ext = match tool_nonce {
            Some(nonce) => extract_nonce_tool_calls(
                final_text,
                nonce,
                declared_schemas,
                &normalized.tool_choice,
                normalized.parallel_tool_calls,
            )?,
            None => extract_tool_calls(
                final_text,
                declared_schemas,
                &normalized.tool_choice,
                normalized.parallel_tool_calls,
            )?,
        };
        if strip_spans {
            ext.visible_text = strip_grounding_span_markers(&ext.visible_text).text;
        }
        let matched = if ext.tool_calls.is_empty() {
            let (stopped, m) =
                StopSequenceFilter::apply_complete(&ext.visible_text, &normalized.stop_sequences);
            ext.visible_text = stopped;
            m
        } else {
            None
        };
        let bytes = ext.visible_text.len();
        (ext, matched, bytes)
    };
    if extracted.tool_calls.is_empty()
        && let Some(ref rf) = normalized.response_format
    {
        extracted.visible_text = validate_structured_output_text(&extracted.visible_text, rf)?;
    }

    let reasoning_bytes = reasoning_content
        .filter(|_| normalized.reasoning_output == ReasoningOutput::Return)
        .map_or(0, |s| s.trim().len());
    let tool_bytes: usize = extracted
        .tool_calls
        .iter()
        .map(|c| {
            let name_len = c
                .pointer("/function/name")
                .and_then(Value::as_str)
                .map_or(0, str::len);
            let args_len = c
                .pointer("/function/arguments")
                .and_then(Value::as_str)
                .map_or(0, str::len);
            name_len.saturating_add(args_len)
        })
        .sum();
    let total_output_bytes = output_bytes
        .saturating_add(reasoning_bytes)
        .saturating_add(tool_bytes);
    let usage = openai_usage_rs::port::estimate_usage(&json!({
        "promptChars": prompt_chars,
        "imageCount": normalized.image_count,
        "outputBytes": total_output_bytes,
    }))
    .ok();

    let no_calls = extracted.tool_calls.is_empty();
    let created = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    Ok(TurnResult {
        id: format!("chatcmpl-{}", random_hex(12)),
        created,
        model: normalized.echo_model().to_string(),
        content: extracted.visible_text,
        calls: extracted.tool_calls,
        annotations: Vec::new(),
        incomplete: !completed,
        incomplete_details: (!completed).then(|| json!({ "reason": "stream_incomplete" })),
        output_error: None,
        usage,
        thinking_level: normalized.thinking_level,
        requested_reasoning_effort: normalized.requested_reasoning_effort.clone(),
        reasoning_content: reasoning_content
            .filter(|_| normalized.reasoning_output == ReasoningOutput::Return)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string),
        matched_stop_sequence: no_calls.then_some(matched_stop_sequence).flatten(),
        native_search: normalized.native_search.then(|| json!({ "enabled": true })),
        native_youtube: normalized
            .native_youtube
            .then(|| json!({ "enabled": true })),
        parallel_tool_calls: normalized.parallel_tool_calls,
        message_item_id: None,
    })
}

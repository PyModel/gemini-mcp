//! Protocol-specific SSE framing adapters (`OpenAI` Chat Completions, `OpenAI` Responses,
//! Anthropic Messages, and Gemini / Vertex AI SSE) consumed by [`crate::gateway::streaming_engine`].

use bytes::Bytes;
use serde_json::{Map, Value, json};

use crate::gateway::anthropic_codec::{
    ActiveBlock, close_anthropic_block, emit_anthropic_text, emit_anthropic_thinking,
    format_anthropic_sse, to_anthropic_tool_id,
};
use crate::gateway::error::GatewayFault;
use crate::gateway::streaming_format::{
    SseSender, compute_unsent_suffix, emit_chat_terminal_sse, emit_text_delta,
    format_chat_reasoning_chunk, format_chat_role_chunk, format_stream_error_event,
};
use crate::openai::response::{TurnResult, format_responses_event, format_responses_terminal_sse};

pub(crate) const SSE_KEEPALIVE_FRAME: &[u8] = b": keepalive\n\n";
pub(crate) const ANTHROPIC_PING_FRAME: &[u8] = b"event: ping\ndata: {\"type\":\"ping\"}\n\n";

/// Protocol-specific framing adapter driven by `spawn_streaming_engine`.
pub(crate) enum StreamProtocol {
    OpenAiChat {
        chat_id: String,
        created: u64,
        model_id: &'static str,
        requested_effort: Option<String>,
        native_search: Option<Value>,
        native_youtube: Option<Value>,
        include_usage: bool,
    },
    OpenAiResponses {
        resp_id: String,
        msg_item_id: String,
        created: u64,
        model_id: &'static str,
        parallel_tool_calls: bool,
        resp_seq: u64,
        resp_msg_opened: bool,
    },
    Anthropic {
        msg_id: String,
        response_model: String,
        input_tokens: u64,
        include_thinking: bool,
        next_block_idx: usize,
        active_block: Option<ActiveBlock>,
    },
    Vertex {
        response_model: String,
        input_tokens: u64,
        include_thoughts: bool,
    },
}

impl StreamProtocol {
    pub(crate) const fn keepalive_frame(&self) -> &'static [u8] {
        match self {
            Self::Anthropic { .. } => ANTHROPIC_PING_FRAME,
            Self::OpenAiChat { .. } | Self::OpenAiResponses { .. } | Self::Vertex { .. } => {
                SSE_KEEPALIVE_FRAME
            }
        }
    }

    pub(crate) const fn can_failover_before_output(&self) -> bool {
        match self {
            Self::Anthropic { active_block, .. } => active_block.is_none(),
            Self::OpenAiChat { .. } | Self::OpenAiResponses { .. } | Self::Vertex { .. } => true,
        }
    }

    pub(crate) const fn hold_legacy_tool_fences(&self) -> bool {
        matches!(self, Self::OpenAiChat { .. } | Self::OpenAiResponses { .. })
    }

    pub(crate) const fn emits_thoughts(&self) -> bool {
        match self {
            Self::OpenAiChat { .. } => true,
            Self::OpenAiResponses { .. } => false,
            Self::Anthropic {
                include_thinking, ..
            } => *include_thinking,
            Self::Vertex {
                include_thoughts, ..
            } => *include_thoughts,
        }
    }

    pub(crate) async fn emit_prelude(&mut self, sse: &SseSender) -> bool {
        match self {
            Self::OpenAiChat {
                chat_id,
                created,
                model_id,
                requested_effort,
                include_usage,
                ..
            } => {
                let role_evt = format_chat_role_chunk(
                    chat_id,
                    *created,
                    model_id,
                    requested_effort.as_deref(),
                    *include_usage,
                );
                sse.send(role_evt).await
            }
            Self::OpenAiResponses {
                resp_id,
                created,
                model_id,
                parallel_tool_calls,
                resp_seq,
                ..
            } => {
                let mut created_ev = Map::new();
                created_ev.insert(
                    "response".into(),
                    json!({
                        "id": resp_id,
                        "object": "response",
                        "created_at": created,
                        "status": "in_progress",
                        "error": Value::Null,
                        "incomplete_details": Value::Null,
                        "model": model_id,
                        "output": [],
                        "usage": Value::Null,
                        "parallel_tool_calls": parallel_tool_calls,
                    }),
                );
                let evt = format_responses_event("response.created", resp_seq, created_ev);
                sse.send(Bytes::from(evt)).await
            }
            Self::Anthropic {
                msg_id,
                response_model,
                input_tokens,
                ..
            } => {
                let start_ev = format_anthropic_sse(
                    "message_start",
                    &json!({
                        "type": "message_start",
                        "message": {
                            "id": msg_id,
                            "type": "message",
                            "role": "assistant",
                            "model": response_model,
                            "content": [],
                            "stop_reason": Value::Null,
                            "stop_sequence": Value::Null,
                            "usage": { "input_tokens": input_tokens, "output_tokens": 1 }
                        }
                    }),
                );
                sse.send(Bytes::from(start_ev)).await
                    && sse.send(Bytes::from_static(ANTHROPIC_PING_FRAME)).await
            }
            Self::Vertex { .. } => true,
        }
    }

    pub(crate) async fn emit_thought_delta(&mut self, sse: &SseSender, delta: &str) -> bool {
        match self {
            Self::OpenAiChat {
                chat_id,
                created,
                model_id,
                requested_effort,
                include_usage,
                ..
            } => {
                let evt = format_chat_reasoning_chunk(
                    chat_id,
                    *created,
                    model_id,
                    requested_effort.as_deref(),
                    delta,
                    *include_usage,
                );
                sse.send(evt).await
            }
            Self::OpenAiResponses { .. } => true,
            Self::Anthropic {
                include_thinking,
                active_block,
                next_block_idx,
                ..
            } => {
                if !*include_thinking {
                    return true;
                }
                emit_anthropic_thinking(sse, active_block, next_block_idx, delta).await
            }
            Self::Vertex {
                response_model,
                include_thoughts,
                ..
            } => {
                if !*include_thoughts {
                    return true;
                }
                let chunk_json = json!({
                    "candidates": [{
                        "index": 0,
                        "content": { "role": "model", "parts": [{ "thought": true, "text": delta }] }
                    }],
                    "modelVersion": response_model
                });
                sse.send(Bytes::from(format!("data: {chunk_json}\n\n")))
                    .await
            }
        }
    }

    pub(crate) async fn emit_text_delta(&mut self, sse: &SseSender, delta: &str) -> bool {
        match self {
            Self::OpenAiChat {
                chat_id,
                created,
                model_id,
                requested_effort,
                include_usage,
                ..
            } => {
                let mut dummy_seq = 0;
                let mut dummy_opened = false;
                emit_text_delta(
                    sse,
                    true,
                    chat_id,
                    "",
                    *created,
                    model_id,
                    requested_effort.as_deref(),
                    *include_usage,
                    &mut dummy_seq,
                    &mut dummy_opened,
                    delta,
                )
                .await
            }
            Self::OpenAiResponses {
                msg_item_id,
                created,
                model_id,
                resp_seq,
                resp_msg_opened,
                ..
            } => {
                emit_text_delta(
                    sse,
                    false,
                    "",
                    msg_item_id,
                    *created,
                    model_id,
                    None,
                    false,
                    resp_seq,
                    resp_msg_opened,
                    delta,
                )
                .await
            }
            Self::Anthropic {
                active_block,
                next_block_idx,
                ..
            } => emit_anthropic_text(sse, active_block, next_block_idx, delta).await,
            Self::Vertex { response_model, .. } => {
                let chunk_json = json!({
                    "candidates": [{
                        "index": 0,
                        "content": { "role": "model", "parts": [{ "text": delta }] }
                    }],
                    "modelVersion": response_model
                });
                sse.send(Bytes::from(format!("data: {chunk_json}\n\n")))
                    .await
            }
        }
    }

    pub(crate) async fn emit_error(&mut self, sse: &SseSender, err: &GatewayFault) {
        match self {
            Self::OpenAiChat {
                created, model_id, ..
            } => {
                let mut dummy_seq = 0;
                let payload = format_stream_error_event(
                    true,
                    "",
                    *created,
                    model_id,
                    true,
                    err,
                    &mut dummy_seq,
                );
                sse.send(Bytes::from(payload)).await;
            }
            Self::OpenAiResponses {
                resp_id,
                created,
                model_id,
                parallel_tool_calls,
                resp_seq,
                ..
            } => {
                let payload = format_stream_error_event(
                    false,
                    resp_id,
                    *created,
                    model_id,
                    *parallel_tool_calls,
                    err,
                    resp_seq,
                );
                sse.send(Bytes::from(payload)).await;
            }
            Self::Anthropic { .. } => {
                let ev = format_anthropic_sse(
                    "error",
                    &json!({
                        "type": "error",
                        "error": { "type": "api_error", "message": err.to_string() }
                    }),
                );
                sse.send(Bytes::from(ev)).await;
            }
            Self::Vertex { .. } => {
                let err_json = json!({
                    "error": {
                        "code": err.http_status(),
                        "message": err.to_string(),
                        "status": "INTERNAL"
                    }
                });
                sse.send(Bytes::from(format!("data: {err_json}\n\n"))).await;
            }
        }
    }

    pub(crate) async fn emit_terminal(
        &mut self,
        sse: &SseSender,
        mut turn: TurnResult,
        emitted_text: &str,
        can_stream_deltas: bool,
    ) {
        match self {
            Self::OpenAiChat {
                chat_id,
                created,
                model_id,
                requested_effort,
                native_search,
                native_youtube,
                include_usage,
            } => {
                emit_chat_terminal_sse(
                    sse,
                    chat_id,
                    *created,
                    model_id,
                    requested_effort.as_deref(),
                    native_search.as_ref(),
                    native_youtube.as_ref(),
                    *include_usage,
                    can_stream_deltas,
                    emitted_text,
                    &turn,
                )
                .await;
            }
            Self::OpenAiResponses {
                resp_id,
                msg_item_id,
                resp_seq,
                resp_msg_opened,
                ..
            } => {
                turn.id.clone_from(resp_id);
                turn.message_item_id = Some(msg_item_id.clone());
                let unsent = compute_unsent_suffix(&turn.content, emitted_text);
                for frame in format_responses_terminal_sse(
                    &turn,
                    msg_item_id,
                    *resp_msg_opened,
                    unsent,
                    resp_seq,
                ) {
                    if !sse.send(Bytes::from(frame)).await {
                        return;
                    }
                }
            }
            Self::Anthropic {
                active_block,
                next_block_idx,
                ..
            } => {
                let tail = compute_unsent_suffix(&turn.content, emitted_text);
                if !tail.is_empty()
                    && !emit_anthropic_text(sse, active_block, next_block_idx, tail).await
                {
                    return;
                }
                if !close_anthropic_block(sse, active_block).await {
                    return;
                }
                for call in &turn.calls {
                    let idx = *next_block_idx;
                    *next_block_idx += 1;
                    let cid =
                        to_anthropic_tool_id(call.get("id").and_then(Value::as_str).unwrap_or(""));
                    let name = call
                        .pointer("/function/name")
                        .and_then(Value::as_str)
                        .unwrap_or("");
                    let args_str = call
                        .pointer("/function/arguments")
                        .and_then(Value::as_str)
                        .unwrap_or("{}");
                    let start_b = format_anthropic_sse(
                        "content_block_start",
                        &json!({
                            "type": "content_block_start",
                            "index": idx,
                            "content_block": { "type": "tool_use", "id": cid, "name": name, "input": {} }
                        }),
                    );
                    let delta_b = format_anthropic_sse(
                        "content_block_delta",
                        &json!({
                            "type": "content_block_delta",
                            "index": idx,
                            "delta": { "type": "input_json_delta", "partial_json": args_str }
                        }),
                    );
                    let stop_b = format_anthropic_sse(
                        "content_block_stop",
                        &json!({ "type": "content_block_stop", "index": idx }),
                    );
                    if !sse.send(Bytes::from(start_b)).await
                        || !sse.send(Bytes::from(delta_b)).await
                        || !sse.send(Bytes::from(stop_b)).await
                    {
                        return;
                    }
                }
                let (stop_reason, stop_seq) = if !turn.calls.is_empty() {
                    ("tool_use", Value::Null)
                } else if let Some(ref seq) = turn.matched_stop_sequence {
                    ("stop_sequence", Value::String(seq.clone()))
                } else {
                    ("end_turn", Value::Null)
                };
                let output_tokens = turn
                    .usage
                    .as_ref()
                    .and_then(|u| u.get("completion_tokens").and_then(Value::as_u64))
                    .unwrap_or(1)
                    .max(1);
                let md = format_anthropic_sse(
                    "message_delta",
                    &json!({
                        "type": "message_delta",
                        "delta": { "stop_reason": stop_reason, "stop_sequence": stop_seq },
                        "usage": { "output_tokens": output_tokens }
                    }),
                );
                let ms_ev =
                    format_anthropic_sse("message_stop", &json!({ "type": "message_stop" }));
                let _ = sse.send(Bytes::from(md)).await;
                let _ = sse.send(Bytes::from(ms_ev)).await;
            }
            Self::Vertex {
                response_model,
                input_tokens,
                ..
            } => {
                let mut final_parts: Vec<Value> = Vec::new();
                let tail = compute_unsent_suffix(&turn.content, emitted_text);
                if !tail.is_empty() {
                    final_parts.push(json!({ "text": tail }));
                }
                for call in &turn.calls {
                    let cid = call.get("id").and_then(Value::as_str).unwrap_or("");
                    let name = call
                        .pointer("/function/name")
                        .and_then(Value::as_str)
                        .unwrap_or("");
                    let args = call
                        .pointer("/function/arguments")
                        .and_then(Value::as_str)
                        .and_then(|s| serde_json::from_str::<Value>(s).ok())
                        .filter(Value::is_object)
                        .unwrap_or_else(|| json!({}));
                    final_parts.push(json!({
                        "functionCall": { "id": cid, "name": name, "args": args }
                    }));
                }
                let out_toks = turn
                    .usage
                    .as_ref()
                    .and_then(|u| u.get("completion_tokens").and_then(Value::as_u64))
                    .unwrap_or(1)
                    .max(1);
                let final_ev = json!({
                    "candidates": [{
                        "index": 0,
                        "content": { "role": "model", "parts": final_parts },
                        "finishReason": "STOP"
                    }],
                    "usageMetadata": {
                        "promptTokenCount": input_tokens,
                        "candidatesTokenCount": out_toks,
                        "totalTokenCount": input_tokens.saturating_add(out_toks)
                    },
                    "modelVersion": response_model
                });
                let _ = sse.send(Bytes::from(format!("data: {final_ev}\n\n"))).await;
            }
        }
    }
}

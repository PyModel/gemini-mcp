//! Protocol-specific SSE framing adapters (`OpenAI` Chat Completions, `OpenAI` Responses,
//! Anthropic Messages, and Gemini / Vertex AI SSE) consumed by [`crate::gateway::streaming_engine`].

use std::collections::BTreeMap;
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use serde_json::{Map, Value, json};
use url::Url;

use crate::gateway::accounts::AccountManager;
use crate::gateway::anthropic_codec::{
    ActiveBlock, ActiveBlockKind, anthropic_error_type, emit_anthropic_text,
    emit_anthropic_thinking, finish_anthropic_stream, format_anthropic_sse,
};
use crate::gateway::api_auth::UsageCredit;
use crate::gateway::environment::EnvSnapshot;
use crate::gateway::error::GatewayFault;
use crate::gateway::generic_replies::GenericReplies;
use crate::gateway::media_upload::ExtractedMediaItem;
use crate::gateway::pool::AccountPool;
use crate::gateway::provider::{CandidateAccount, OpenedCandidateStream};
use crate::gateway::state::{StateStore, TokenTally};
use crate::gateway::streaming_format::{
    OwnedActiveGuard, SseSender, compute_unsent_suffix, emit_chat_terminal_sse, emit_text_delta,
    format_chat_reasoning_chunk, format_chat_role_chunk, format_stream_error_event,
};
use crate::gateway::telemetry::TelemetryStore;
use crate::gateway::vertex_codec::vertex_error_json;
use crate::openai::contract::NormalizedChatRequest;
use crate::openai::response::{TurnResult, format_responses_event, format_responses_terminal_sse};
use crate::wire::oauth::OAuthProfile;

pub(crate) const SSE_KEEPALIVE_FRAME: &[u8] = b": keepalive\n\n";
pub(crate) const ANTHROPIC_PING_FRAME: &[u8] = b"event: ping\ndata: {\"type\":\"ping\"}\n\n";

pub(crate) struct StreamEngineContext {
    pub request_id: String,
    pub telemetry_path: String,
    pub store_mu: Arc<Mutex<StateStore>>,
    pub accounts_mu: Arc<Mutex<AccountManager>>,
    pub telemetry_mu: Arc<Mutex<TelemetryStore>>,
    pub total_errors: Arc<AtomicU64>,
    pub pool: AccountPool,
    pub token_endpoint: String,
    pub allow_insecure_test_downloads: bool,
    pub env: EnvSnapshot,
    pub started: Instant,
    pub deadline: Instant,
    pub progress_budget: Duration,
    pub progress_ceiling: Instant,
    pub grpc_timeout: Duration,
    pub generic_replies: GenericReplies,
    pub credit: UsageCredit,
    pub post_text_idle: Duration,
    pub keepalive_interval: Duration,
    pub sse: SseSender,
    pub active_guard: OwnedActiveGuard,
    pub normalized: NormalizedChatRequest,
    pub declared_schemas: BTreeMap<String, Value>,
    pub tool_nonce: Option<String>,
    pub base_user_text: String,
    pub current_user_text: String,
    pub wire_bytes: Bytes,
    pub media_items: Vec<ExtractedMediaItem>,
    pub rpc_url: Url,
    pub profile: Option<OAuthProfile>,
    pub prompt_chars: usize,
    pub downgrade_backoff_retries: u64,
    pub selected_candidates: Vec<CandidateAccount>,
    pub opened: OpenedCandidateStream,
    pub allow_native_tools: bool,
    pub temporary_chat: bool,
}

/// Protocol-specific framing adapter driven by `spawn_streaming_engine`.
pub(crate) enum StreamProtocol {
    OpenAiChat {
        chat_id: String,
        created: u64,
        model_id: String,
        requested_effort: Option<String>,
        native_search: Option<Value>,
        native_youtube: Option<Value>,
        include_usage: bool,
        include_reasoning: bool,
    },
    OpenAiResponses {
        resp_id: String,
        msg_item_id: String,
        created: u64,
        model_id: String,
        parallel_tool_calls: bool,
        include_reasoning: bool,
        reasoning_item_id: String,
        reasoning_buf: String,
        reasoning_closed: bool,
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
            Self::Anthropic { active_block, .. } => matches!(
                active_block,
                None | Some(ActiveBlock {
                    kind: ActiveBlockKind::Thinking,
                    ..
                })
            ),
            Self::OpenAiChat { .. } | Self::OpenAiResponses { .. } | Self::Vertex { .. } => true,
        }
    }

    pub(crate) const fn hold_legacy_tool_fences(&self) -> bool {
        matches!(self, Self::OpenAiChat { .. } | Self::OpenAiResponses { .. })
    }

    pub(crate) const fn emits_thoughts(&self) -> bool {
        match self {
            Self::OpenAiChat {
                include_reasoning, ..
            }
            | Self::OpenAiResponses {
                include_reasoning, ..
            } => *include_reasoning,
            Self::Anthropic {
                include_thinking, ..
            } => *include_thinking,
            Self::Vertex {
                include_thoughts, ..
            } => *include_thoughts,
        }
    }

    pub(crate) fn tokens(&self, turn: &TurnResult) -> TokenTally {
        match self {
            Self::OpenAiChat { .. } | Self::OpenAiResponses { .. } => TokenTally::turn(turn),
            Self::Anthropic { input_tokens, .. } | Self::Vertex { input_tokens, .. } => {
                TokenTally::reported(*input_tokens, turn)
            }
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
                let resp_obj = json!({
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
                });
                let mut created_ev = Map::new();
                created_ev.insert("response".into(), resp_obj.clone());
                let evt = format_responses_event("response.created", resp_seq, created_ev);
                if !sse.send(Bytes::from(evt)).await {
                    return false;
                }
                let mut in_prog_ev = Map::new();
                in_prog_ev.insert("response".into(), resp_obj);
                let prog_evt = format_responses_event("response.in_progress", resp_seq, in_prog_ev);
                sse.send(Bytes::from(prog_evt)).await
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
            Self::Vertex { .. } => sse.send(Bytes::from_static(SSE_KEEPALIVE_FRAME)).await,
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
            Self::OpenAiResponses {
                include_reasoning,
                reasoning_item_id,
                reasoning_buf,
                reasoning_closed,
                resp_seq,
                ..
            } => {
                if !*include_reasoning || *reasoning_closed {
                    return true;
                }
                reasoning_buf.push_str(delta);
                let mut ev_map = Map::new();
                ev_map.insert("item_id".into(), Value::String(reasoning_item_id.clone()));
                ev_map.insert("output_index".into(), Value::from(0));
                ev_map.insert("summary_index".into(), Value::from(0));
                ev_map.insert("delta".into(), Value::String(delta.to_string()));
                let evt = format_responses_event(
                    "response.reasoning_summary_text.delta",
                    resp_seq,
                    ev_map,
                );
                sse.send(Bytes::from(evt)).await
            }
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
                reasoning_item_id,
                reasoning_buf,
                reasoning_closed,
                resp_seq,
                resp_msg_opened,
                ..
            } => {
                if !reasoning_buf.is_empty() && !*reasoning_closed {
                    *reasoning_closed = true;
                    let mut done = Map::new();
                    done.insert("item_id".into(), Value::String(reasoning_item_id.clone()));
                    done.insert("output_index".into(), Value::from(0));
                    done.insert("summary_index".into(), Value::from(0));
                    done.insert("text".into(), Value::String(reasoning_buf.clone()));
                    let evt = format_responses_event(
                        "response.reasoning_summary_text.done",
                        resp_seq,
                        done,
                    );
                    if !sse.send(Bytes::from(evt)).await {
                        return false;
                    }
                }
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
                let err_type = anthropic_error_type(err.http_status());
                let ev = format_anthropic_sse(
                    "error",
                    &json!({
                        "type": "error",
                        "error": { "type": err_type, "message": err.to_string() }
                    }),
                );
                sse.send(Bytes::from(ev)).await;
            }
            Self::Vertex { .. } => {
                let err_json = vertex_error_json(err);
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
                ..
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
                reasoning_item_id,
                reasoning_buf,
                reasoning_closed,
                resp_seq,
                resp_msg_opened,
                ..
            } => {
                if !reasoning_buf.is_empty() && !*reasoning_closed {
                    *reasoning_closed = true;
                    let mut done = Map::new();
                    done.insert("item_id".into(), Value::String(reasoning_item_id.clone()));
                    done.insert("output_index".into(), Value::from(0));
                    done.insert("summary_index".into(), Value::from(0));
                    done.insert("text".into(), Value::String(reasoning_buf.clone()));
                    let evt = format_responses_event(
                        "response.reasoning_summary_text.done",
                        resp_seq,
                        done,
                    );
                    if !sse.send(Bytes::from(evt)).await {
                        return;
                    }
                }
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
                finish_anthropic_stream(sse, active_block, next_block_idx, emitted_text, &turn)
                    .await;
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
                let finish_reason = if turn.incomplete { "OTHER" } else { "STOP" };
                let final_ev = json!({
                    "candidates": [{
                        "index": 0,
                        "content": { "role": "model", "parts": final_parts },
                        "finishReason": finish_reason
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

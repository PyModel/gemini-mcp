//! `OpenAI` Chat Completions and Responses JSON & SSE response builders
//! backed by the gated Wave 0 `openai_usage_rs::port` functions.

use std::fmt::Write as _;

use serde_json::{Map, Value, json};

use crate::gateway::state::random_hex;

#[derive(Debug, Clone)]
pub struct TurnResult {
    pub id: String,
    pub created: u64,
    pub model: String,
    pub content: String,
    pub calls: Vec<Value>,
    pub annotations: Vec<Value>,
    pub incomplete: bool,
    pub incomplete_details: Option<Value>,
    pub output_error: Option<Value>,
    pub usage: Option<Value>,
    pub thinking_level: u8,
    pub requested_reasoning_effort: Option<String>,
    pub reasoning_content: Option<String>,
    pub matched_stop_sequence: Option<String>,
    pub native_search: Option<Value>,
    pub native_youtube: Option<Value>,
    pub parallel_tool_calls: bool,
    pub message_item_id: Option<String>,
    pub reasoning_item_id: Option<String>,
}

impl TurnResult {
    /// Total generated output bytes (visible prose + reasoning + serialized tool-call arguments).
    #[must_use]
    pub fn output_bytes(&self) -> u64 {
        let mut total = self.content.len();
        if let Some(ref r) = self.reasoning_content {
            total = total.saturating_add(r.len());
        }
        for call in &self.calls {
            total = total.saturating_add(
                call.pointer("/function/arguments")
                    .and_then(Value::as_str)
                    .map_or(0, str::len),
            );
        }
        u64::try_from(total).unwrap_or(u64::MAX)
    }
}

fn to_chat_annotations(annotations: &[Value]) -> Vec<Value> {
    annotations
        .iter()
        .map(|a| {
            json!({
                "type": "url_citation",
                "url_citation": {
                    "url": a.get("url").cloned().unwrap_or(Value::Null),
                    "title": a.get("title").cloned().unwrap_or(Value::Null),
                    "start_index": a.get("start_index").cloned().unwrap_or(Value::Null),
                    "end_index": a.get("end_index").cloned().unwrap_or(Value::Null),
                }
            })
        })
        .collect()
}

/// Builds a Chat Completions JSON response from a completed turn result.
#[must_use]
pub fn build_chat_completion_json(result: &TurnResult) -> Value {
    let finish = if result.incomplete {
        Value::Null
    } else if !result.calls.is_empty() {
        Value::String("tool_calls".into())
    } else {
        Value::String("stop".into())
    };
    let mut message = Map::new();
    message.insert("role".into(), Value::String("assistant".into()));
    message.insert(
        "content".into(),
        if !result.calls.is_empty() && result.content.is_empty() {
            Value::Null
        } else {
            Value::String(result.content.clone())
        },
    );
    if let Some(ref reasoning) = result.reasoning_content
        && !reasoning.is_empty()
    {
        message.insert("reasoning_content".into(), Value::String(reasoning.clone()));
    }
    if !result.calls.is_empty() {
        message.insert("tool_calls".into(), Value::Array(result.calls.clone()));
    }
    if !result.incomplete && !result.annotations.is_empty() {
        message.insert(
            "annotations".into(),
            Value::Array(to_chat_annotations(&result.annotations)),
        );
    }

    let mut out = Map::new();
    out.insert("id".into(), Value::String(result.id.clone()));
    out.insert("object".into(), Value::String("chat.completion".into()));
    out.insert("created".into(), Value::from(result.created));
    out.insert("model".into(), Value::String(result.model.clone()));
    if let Some(ref eff) = result.requested_reasoning_effort {
        out.insert("reasoning_effort".into(), Value::String(eff.clone()));
    }
    if let Some(ref ns) = result.native_search {
        out.insert("native_search".into(), ns.clone());
    }
    if let Some(ref ny) = result.native_youtube {
        out.insert("native_youtube".into(), ny.clone());
    }
    if result.incomplete {
        out.insert("status".into(), Value::String("incomplete".into()));
        if let Some(ref det) = result.incomplete_details {
            out.insert("incomplete_details".into(), det.clone());
        }
        if let Some(ref err) = result.output_error {
            out.insert("error".into(), err.clone());
        }
    }
    out.insert(
        "choices".into(),
        json!([{
            "index": 0,
            "message": Value::Object(message),
            "finish_reason": finish,
        }]),
    );
    out.insert("usage".into(), result.usage.clone().unwrap_or(Value::Null));
    Value::Object(out)
}

/// Builds a Responses API JSON response from a completed turn result,
/// converting usage via `openai_usage_rs::port::to_responses_usage`.
#[must_use]
pub fn build_responses_json(result: &TurnResult) -> Value {
    let status = if result.incomplete {
        "incomplete"
    } else {
        "completed"
    };
    let mut output = Vec::new();
    if let Some(ref reasoning) = result.reasoning_content
        && !reasoning.is_empty()
    {
        output.push(json!({
            "id": result
                .reasoning_item_id
                .clone()
                .unwrap_or_else(|| format!("rs_{}", random_hex(12))),
            "type": "reasoning",
            "status": status,
            "summary": [{
                "type": "summary_text",
                "text": reasoning
            }]
        }));
    }
    if !result.content.is_empty() {
        let anns = if result.incomplete {
            Vec::new()
        } else {
            result.annotations.clone()
        };
        output.push(json!({
            "id": result
                .message_item_id
                .clone()
                .unwrap_or_else(|| format!("msg_{}", random_hex(12))),
            "type": "message",
            "status": status,
            "role": "assistant",
            "content": [{
                "type": "output_text",
                "text": result.content,
                "annotations": anns,
                "logprobs": []
            }]
        }));
    }
    for call in &result.calls {
        let call_id = call.get("id").and_then(Value::as_str).unwrap_or("");
        let name = call
            .get("function")
            .and_then(|f| f.get("name"))
            .and_then(Value::as_str)
            .unwrap_or("");
        let arguments = call
            .get("function")
            .and_then(|f| f.get("arguments"))
            .and_then(Value::as_str)
            .unwrap_or("{}");
        let mut fc = json!({
            "id": format!("fc_{}", random_hex(12)),
            "type": "function_call",
            "status": status,
            "call_id": call_id,
            "name": name,
            "arguments": arguments,
        });
        if let Some(ns) = call
            .get("function")
            .and_then(|f| f.get("namespace"))
            .and_then(Value::as_str)
            && let Some(fc_obj) = fc.as_object_mut()
        {
            fc_obj.insert("namespace".into(), Value::String(ns.to_string()));
        }
        output.push(fc);
    }
    let resp_id = if result.id.starts_with("resp_") {
        result.id.clone()
    } else {
        format!(
            "resp_{}",
            result.id.strip_prefix("chatcmpl-").unwrap_or(&result.id)
        )
    };
    let mut usage = match &result.usage {
        Some(u) => openai_usage_rs::port::to_responses_usage(u).unwrap_or(Value::Null),
        None => Value::Null,
    };
    if let Some(u_obj) = usage.as_object_mut() {
        u_obj
            .entry("input_tokens_details")
            .or_insert_with(|| json!({ "cached_tokens": 0 }));
        let reasoning_tokens = result
            .reasoning_content
            .as_deref()
            .filter(|r| !r.is_empty())
            .map_or(0, |r| {
                u64::try_from(r.len().div_ceil(4)).unwrap_or(u64::MAX)
            });
        u_obj
            .entry("output_tokens_details")
            .or_insert_with(|| json!({ "reasoning_tokens": reasoning_tokens }));
    }
    let mut out = Map::new();
    out.insert("id".into(), Value::String(resp_id));
    out.insert("object".into(), Value::String("response".into()));
    out.insert("created_at".into(), Value::from(result.created));
    out.insert(
        "completed_at".into(),
        if result.incomplete {
            Value::Null
        } else {
            Value::from(result.created)
        },
    );
    out.insert("status".into(), Value::String(status.into()));
    out.insert(
        "error".into(),
        result.output_error.clone().unwrap_or(Value::Null),
    );
    out.insert(
        "incomplete_details".into(),
        result.incomplete_details.clone().unwrap_or(Value::Null),
    );
    out.insert("model".into(), Value::String(result.model.clone()));
    out.insert("output".into(), Value::Array(output));
    out.insert("usage".into(), usage);
    out.insert(
        "parallel_tool_calls".into(),
        Value::Bool(result.parallel_tool_calls),
    );
    if let Some(ref ns) = result.native_search {
        out.insert("native_search".into(), ns.clone());
    }
    if let Some(ref ny) = result.native_youtube {
        out.insert("native_youtube".into(), ny.clone());
    }
    if let Some(ref eff) = result.requested_reasoning_effort {
        out.insert("reasoning".into(), json!({ "effort": eff }));
    }
    Value::Object(out)
}

/// Whether to include a trailing usage chunk in Chat Completions SSE output.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UsageInclusion {
    Omit,
    Include,
}

/// Builds a Chat Completions SSE stream body (`text/event-stream`) matching `writeChatResponse`.
#[must_use]
pub fn build_chat_sse_body(result: &TurnResult, usage: UsageInclusion) -> String {
    let include_usage = usage == UsageInclusion::Include;
    let mut out = String::new();
    let finish = if result.incomplete {
        Value::Null
    } else if !result.calls.is_empty() {
        Value::String("tool_calls".into())
    } else {
        Value::String("stop".into())
    };
    let push_chunk = |out: &mut String, delta: Value, finish_reason: Value| {
        let mut chunk = Map::new();
        chunk.insert("id".into(), Value::String(result.id.clone()));
        chunk.insert(
            "object".into(),
            Value::String("chat.completion.chunk".into()),
        );
        chunk.insert("created".into(), Value::from(result.created));
        chunk.insert("model".into(), Value::String(result.model.clone()));
        if let Some(ref eff) = result.requested_reasoning_effort {
            chunk.insert("reasoning_effort".into(), Value::String(eff.clone()));
        }
        if !finish_reason.is_null() {
            if let Some(ref ns) = result.native_search {
                chunk.insert("native_search".into(), ns.clone());
            }
            if let Some(ref ny) = result.native_youtube {
                chunk.insert("native_youtube".into(), ny.clone());
            }
        }
        chunk.insert(
            "choices".into(),
            json!([{ "index": 0, "delta": delta, "finish_reason": finish_reason }]),
        );
        if include_usage {
            chunk.insert("usage".into(), Value::Null);
        }
        if let Ok(line) = serde_json::to_string(&Value::Object(chunk)) {
            out.push_str("data: ");
            out.push_str(&line);
            out.push_str("\n\n");
        }
    };

    push_chunk(&mut out, json!({ "role": "assistant" }), Value::Null);
    if let Some(ref reasoning) = result.reasoning_content
        && !reasoning.is_empty()
    {
        push_chunk(
            &mut out,
            json!({ "reasoning_content": reasoning }),
            Value::Null,
        );
    }
    if !result.content.is_empty() {
        push_chunk(&mut out, json!({ "content": result.content }), Value::Null);
    }
    for (idx, call) in result.calls.iter().enumerate() {
        let mut indexed = call.as_object().cloned().unwrap_or_default();
        indexed.insert("index".into(), Value::from(idx));
        push_chunk(
            &mut out,
            json!({ "tool_calls": [Value::Object(indexed)] }),
            Value::Null,
        );
    }
    if result.incomplete {
        let err_line = json!({ "error": result.output_error, "incomplete": true });
        let _ = write!(out, "data: {err_line}\n\n");
        return out;
    }
    let final_delta = if result.annotations.is_empty() {
        json!({})
    } else {
        json!({ "annotations": to_chat_annotations(&result.annotations) })
    };
    push_chunk(&mut out, final_delta, finish);
    if include_usage {
        let usage_chunk = json!({
            "id": result.id,
            "object": "chat.completion.chunk",
            "created": result.created,
            "model": result.model,
            "choices": [],
            "usage": result.usage.clone().unwrap_or(Value::Null),
        });
        let _ = write!(out, "data: {usage_chunk}\n\n");
    }
    out.push_str("data: [DONE]\n\n");
    out
}

/// Builds a Responses API SSE stream body (`text/event-stream`) matching `writeResponsesResponse`.
#[must_use]
pub fn build_responses_sse_body(result: &TurnResult) -> String {
    let response = build_responses_json(result);
    let mut out = String::new();
    let mut seq = 0u64;
    let mut emit = |event: &str, mut payload: Map<String, Value>| {
        payload.insert("type".into(), Value::String(event.into()));
        payload.insert("sequence_number".into(), Value::from(seq));
        seq += 1;
        if let Ok(line) = serde_json::to_string(&Value::Object(payload)) {
            let _ = write!(out, "event: {event}\ndata: {line}\n\n");
        }
    };

    let mut created_resp = response.clone();
    if let Some(o) = created_resp.as_object_mut() {
        o.insert("status".into(), Value::String("in_progress".into()));
        o.insert("completed_at".into(), Value::Null);
        o.insert("output".into(), Value::Array(Vec::new()));
        o.insert("usage".into(), Value::Null);
    }
    let mut m = Map::new();
    m.insert("response".into(), created_resp.clone());
    emit("response.created", m);
    let mut in_prog = Map::new();
    in_prog.insert("response".into(), created_resp);
    emit("response.in_progress", in_prog);

    if let Some(items) = response.get("output").and_then(Value::as_array) {
        for (idx, item) in items.iter().enumerate() {
            let mut added_item = item.clone();
            let item_type = item.get("type").and_then(Value::as_str);
            if item_type == Some("message")
                && let Some(obj) = added_item.as_object_mut()
            {
                obj.insert("status".into(), Value::String("in_progress".into()));
                obj.insert("content".into(), Value::Array(Vec::new()));
            } else if item_type == Some("function_call")
                && let Some(obj) = added_item.as_object_mut()
            {
                obj.insert("status".into(), Value::String("in_progress".into()));
                obj.insert("arguments".into(), Value::String(String::new()));
            } else if item_type == Some("reasoning")
                && let Some(obj) = added_item.as_object_mut()
            {
                obj.insert("status".into(), Value::String("in_progress".into()));
                obj.insert("summary".into(), Value::Array(Vec::new()));
            }
            let mut added = Map::new();
            added.insert("output_index".into(), Value::from(idx));
            added.insert("item".into(), added_item);
            emit("response.output_item.added", added);

            if item_type == Some("reasoning")
                && let Some(text) = item.pointer("/summary/0/text").and_then(Value::as_str)
            {
                let item_id = item
                    .get("id")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                let mut sp_added = Map::new();
                sp_added.insert("item_id".into(), Value::String(item_id.clone()));
                sp_added.insert("output_index".into(), Value::from(idx));
                sp_added.insert("summary_index".into(), Value::from(0));
                sp_added.insert("part".into(), json!({ "type": "summary_text", "text": "" }));
                emit("response.reasoning_summary_part.added", sp_added);

                let mut r_delta = Map::new();
                r_delta.insert("item_id".into(), Value::String(item_id.clone()));
                r_delta.insert("output_index".into(), Value::from(idx));
                r_delta.insert("summary_index".into(), Value::from(0));
                r_delta.insert("delta".into(), Value::String(text.into()));
                emit("response.reasoning_summary_text.delta", r_delta);

                let mut r_done = Map::new();
                r_done.insert("item_id".into(), Value::String(item_id.clone()));
                r_done.insert("output_index".into(), Value::from(idx));
                r_done.insert("summary_index".into(), Value::from(0));
                r_done.insert("text".into(), Value::String(text.into()));
                emit("response.reasoning_summary_text.done", r_done);

                let mut sp_done = Map::new();
                sp_done.insert("item_id".into(), Value::String(item_id));
                sp_done.insert("output_index".into(), Value::from(idx));
                sp_done.insert("summary_index".into(), Value::from(0));
                sp_done.insert(
                    "part".into(),
                    json!({ "type": "summary_text", "text": text }),
                );
                emit("response.reasoning_summary_part.done", sp_done);
            } else if item_type == Some("message")
                && let Some(text) = item
                    .get("content")
                    .and_then(|c| c.get(0))
                    .and_then(|p| p.get("text"))
                    .and_then(Value::as_str)
            {
                let item_id = item
                    .get("id")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                let mut part_added = Map::new();
                part_added.insert("item_id".into(), Value::String(item_id.clone()));
                part_added.insert("output_index".into(), Value::from(idx));
                part_added.insert("content_index".into(), Value::from(0));
                part_added.insert(
                    "part".into(),
                    json!({ "type": "output_text", "text": "", "annotations": [], "logprobs": [] }),
                );
                emit("response.content_part.added", part_added);

                let mut delta = Map::new();
                delta.insert("item_id".into(), Value::String(item_id.clone()));
                delta.insert("output_index".into(), Value::from(idx));
                delta.insert("content_index".into(), Value::from(0));
                delta.insert("delta".into(), Value::String(text.into()));
                delta.insert("logprobs".into(), Value::Array(Vec::new()));
                emit("response.output_text.delta", delta);

                let anns_for_part = if !result.incomplete
                    && let Some(anns) = item
                        .get("content")
                        .and_then(|c| c.get(0))
                        .and_then(|p| p.get("annotations"))
                        .and_then(Value::as_array)
                {
                    for (ann_idx, ann) in anns.iter().enumerate() {
                        let mut a_ev = Map::new();
                        a_ev.insert("item_id".into(), Value::String(item_id.clone()));
                        a_ev.insert("output_index".into(), Value::from(idx));
                        a_ev.insert("content_index".into(), Value::from(0));
                        a_ev.insert("annotation_index".into(), Value::from(ann_idx));
                        a_ev.insert("annotation".into(), ann.clone());
                        emit("response.output_text.annotation.added", a_ev);
                    }
                    anns.clone()
                } else {
                    Vec::new()
                };

                let mut done = Map::new();
                done.insert("item_id".into(), Value::String(item_id.clone()));
                done.insert("output_index".into(), Value::from(idx));
                done.insert("content_index".into(), Value::from(0));
                done.insert("text".into(), Value::String(text.into()));
                done.insert("logprobs".into(), Value::Array(Vec::new()));
                emit("response.output_text.done", done);

                let mut part_done = Map::new();
                part_done.insert("item_id".into(), Value::String(item_id));
                part_done.insert("output_index".into(), Value::from(idx));
                part_done.insert("content_index".into(), Value::from(0));
                part_done.insert(
                    "part".into(),
                    json!({
                        "type": "output_text",
                        "text": text,
                        "annotations": anns_for_part,
                        "logprobs": []
                    }),
                );
                emit("response.content_part.done", part_done);
            } else if item.get("type").and_then(Value::as_str) == Some("function_call") {
                let item_id = item
                    .get("id")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                let fn_name = item
                    .get("name")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                let args = item
                    .get("arguments")
                    .and_then(Value::as_str)
                    .unwrap_or("{}")
                    .to_string();
                let mut arg_delta = Map::new();
                arg_delta.insert("item_id".into(), Value::String(item_id.clone()));
                arg_delta.insert("output_index".into(), Value::from(idx));
                arg_delta.insert("delta".into(), Value::String(args.clone()));
                emit("response.function_call_arguments.delta", arg_delta);

                let mut arg_done = Map::new();
                arg_done.insert("item_id".into(), Value::String(item_id));
                arg_done.insert("output_index".into(), Value::from(idx));
                arg_done.insert("name".into(), Value::String(fn_name));
                arg_done.insert("arguments".into(), Value::String(args));
                emit("response.function_call_arguments.done", arg_done);
            }

            let mut item_done = Map::new();
            item_done.insert("output_index".into(), Value::from(idx));
            item_done.insert("item".into(), item.clone());
            emit("response.output_item.done", item_done);
        }
    }

    let mut done_ev = Map::new();
    done_ev.insert("response".into(), response);
    emit(
        if result.incomplete {
            "response.incomplete"
        } else {
            "response.completed"
        },
        done_ev,
    );
    out
}

/// Formats a single Responses API SSE event frame (`event: <name>\ndata: {...}\n\n`).
#[must_use]
pub fn format_responses_event(
    event: &str,
    seq: &mut u64,
    mut payload: Map<String, Value>,
) -> String {
    payload.insert("type".into(), Value::String(event.into()));
    payload.insert("sequence_number".into(), Value::from(*seq));
    *seq += 1;
    match serde_json::to_string(&Value::Object(payload)) {
        Ok(line) => format!("event: {event}\ndata: {line}\n\n"),
        Err(_) => String::new(),
    }
}

/// Formats the terminal Responses API SSE frames (remaining text tail, `output_text.done`,
/// `function_call` argument delta/done events, and `response.completed` / `response.incomplete`).
#[must_use]
pub fn format_responses_terminal_sse(
    turn: &TurnResult,
    msg_item_id: &str,
    msg_opened: bool,
    unsent_text: &str,
    seq: &mut u64,
) -> Vec<String> {
    let msg_output_index = usize::from(
        turn.reasoning_content
            .as_deref()
            .is_some_and(|r| !r.is_empty()),
    );
    format_responses_terminal_sse_at(
        turn,
        msg_item_id,
        msg_opened,
        unsent_text,
        seq,
        msg_output_index,
    )
}

/// Like [`format_responses_terminal_sse`], placing the assistant message at `msg_output_index`
/// so a preceding `reasoning` item at index `0` never collides with it.
#[must_use]
pub fn format_responses_terminal_sse_at(
    turn: &TurnResult,
    msg_item_id: &str,
    msg_opened: bool,
    unsent_text: &str,
    seq: &mut u64,
    msg_output_index: usize,
) -> Vec<String> {
    let mut frames = Vec::new();
    let final_resp = build_responses_json(turn);
    let mut next_idx = msg_output_index;
    if !turn.content.is_empty() || msg_opened {
        if !msg_opened {
            let mut added = Map::new();
            added.insert("output_index".into(), Value::from(msg_output_index));
            added.insert(
                "item".into(),
                json!({
                    "id": msg_item_id,
                    "type": "message",
                    "status": "in_progress",
                    "role": "assistant",
                    "content": []
                }),
            );
            frames.push(format_responses_event(
                "response.output_item.added",
                seq,
                added,
            ));
            let mut part_added = Map::new();
            part_added.insert("item_id".into(), Value::String(msg_item_id.to_string()));
            part_added.insert("output_index".into(), Value::from(msg_output_index));
            part_added.insert("content_index".into(), Value::from(0));
            part_added.insert(
                "part".into(),
                json!({ "type": "output_text", "text": "", "annotations": [], "logprobs": [] }),
            );
            frames.push(format_responses_event(
                "response.content_part.added",
                seq,
                part_added,
            ));
        }
        if !unsent_text.is_empty() {
            let mut d = Map::new();
            d.insert("item_id".into(), Value::String(msg_item_id.to_string()));
            d.insert("output_index".into(), Value::from(msg_output_index));
            d.insert("content_index".into(), Value::from(0));
            d.insert("delta".into(), Value::String(unsent_text.to_string()));
            d.insert("logprobs".into(), Value::Array(Vec::new()));
            frames.push(format_responses_event("response.output_text.delta", seq, d));
        }
        let anns = if turn.incomplete {
            Vec::new()
        } else {
            turn.annotations.clone()
        };
        for (ann_idx, ann) in anns.iter().enumerate() {
            let mut a_ev = Map::new();
            a_ev.insert("item_id".into(), Value::String(msg_item_id.to_string()));
            a_ev.insert("output_index".into(), Value::from(msg_output_index));
            a_ev.insert("content_index".into(), Value::from(0));
            a_ev.insert("annotation_index".into(), Value::from(ann_idx));
            a_ev.insert("annotation".into(), ann.clone());
            frames.push(format_responses_event(
                "response.output_text.annotation.added",
                seq,
                a_ev,
            ));
        }

        let mut done = Map::new();
        done.insert("item_id".into(), Value::String(msg_item_id.to_string()));
        done.insert("output_index".into(), Value::from(msg_output_index));
        done.insert("content_index".into(), Value::from(0));
        done.insert("text".into(), Value::String(turn.content.clone()));
        done.insert("logprobs".into(), Value::Array(Vec::new()));
        frames.push(format_responses_event(
            "response.output_text.done",
            seq,
            done,
        ));

        let mut part_done = Map::new();
        part_done.insert("item_id".into(), Value::String(msg_item_id.to_string()));
        part_done.insert("output_index".into(), Value::from(msg_output_index));
        part_done.insert("content_index".into(), Value::from(0));
        part_done.insert(
            "part".into(),
            json!({ "type": "output_text", "text": turn.content, "annotations": anns, "logprobs": [] }),
        );
        frames.push(format_responses_event(
            "response.content_part.done",
            seq,
            part_done,
        ));

        let mut item_done = Map::new();
        item_done.insert("output_index".into(), Value::from(msg_output_index));
        item_done.insert(
            "item".into(),
            json!({
                "id": msg_item_id,
                "type": "message",
                "status": if turn.incomplete { "incomplete" } else { "completed" },
                "role": "assistant",
                "content": [{ "type": "output_text", "text": turn.content, "annotations": anns, "logprobs": [] }]
            }),
        );
        frames.push(format_responses_event(
            "response.output_item.done",
            seq,
            item_done,
        ));
        next_idx = msg_output_index.saturating_add(1);
    }
    if let Some(items) = final_resp.get("output").and_then(Value::as_array) {
        for item in items
            .iter()
            .filter(|i| i.get("type").and_then(Value::as_str) == Some("function_call"))
        {
            let idx = next_idx;
            next_idx += 1;
            let fc_id = item
                .get("id")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            let fn_name = item
                .get("name")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            let args = item
                .get("arguments")
                .and_then(Value::as_str)
                .unwrap_or("{}")
                .to_string();
            let mut added_fc = item.clone();
            if let Some(obj) = added_fc.as_object_mut() {
                obj.insert("status".into(), Value::String("in_progress".into()));
                obj.insert("arguments".into(), Value::String(String::new()));
            }
            let mut added = Map::new();
            added.insert("output_index".into(), Value::from(idx));
            added.insert("item".into(), added_fc);
            frames.push(format_responses_event(
                "response.output_item.added",
                seq,
                added,
            ));

            let mut arg_d = Map::new();
            arg_d.insert("item_id".into(), Value::String(fc_id.clone()));
            arg_d.insert("output_index".into(), Value::from(idx));
            arg_d.insert("delta".into(), Value::String(args.clone()));
            frames.push(format_responses_event(
                "response.function_call_arguments.delta",
                seq,
                arg_d,
            ));

            let mut arg_done = Map::new();
            arg_done.insert("item_id".into(), Value::String(fc_id));
            arg_done.insert("output_index".into(), Value::from(idx));
            arg_done.insert("name".into(), Value::String(fn_name));
            arg_done.insert("arguments".into(), Value::String(args));
            frames.push(format_responses_event(
                "response.function_call_arguments.done",
                seq,
                arg_done,
            ));

            let mut item_done = Map::new();
            item_done.insert("output_index".into(), Value::from(idx));
            item_done.insert("item".into(), item.clone());
            frames.push(format_responses_event(
                "response.output_item.done",
                seq,
                item_done,
            ));
        }
    }
    let mut term = Map::new();
    term.insert("response".into(), final_resp);
    let ev_name = if turn.incomplete {
        "response.incomplete"
    } else {
        "response.completed"
    };
    frames.push(format_responses_event(ev_name, seq, term));
    frames
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builds_chat_and_responses_payloads_with_wave0_usage_conversion() {
        let usage = openai_usage_rs::port::estimate_usage(&json!({
            "promptChars": 70,
            "outputBytes": 35,
        }))
        .unwrap();
        let turn = TurnResult {
            id: "chatcmpl-test123".into(),
            created: 1_700_000_000,
            model: "gemini-neon".into(),
            content: "Hello!".into(),
            calls: vec![
                json!({"id": "call_1", "type": "function", "function": {"name": "read", "arguments": "{}"}}),
            ],
            annotations: vec![
                json!({"url": "https://example.com", "title": "Example", "start_index": 0, "end_index": 5}),
            ],
            incomplete: false,
            incomplete_details: None,
            output_error: None,
            usage: Some(usage),
            thinking_level: 2,
            requested_reasoning_effort: Some("high".into()),
            reasoning_content: Some("Plan first.".into()),
            matched_stop_sequence: None,
            native_search: None,
            native_youtube: None,
            parallel_tool_calls: true,
            message_item_id: None,
            reasoning_item_id: None,
        };
        let chat = build_chat_completion_json(&turn);
        assert_eq!(chat["choices"][0]["finish_reason"], json!("tool_calls"));
        assert_eq!(
            chat["choices"][0]["message"]["annotations"][0]["type"],
            json!("url_citation")
        );
        let resp = build_responses_json(&turn);
        assert_eq!(resp["id"], json!("resp_test123"));
        assert_eq!(resp["output"][0]["type"], json!("reasoning"));
        assert_eq!(resp["output"][1]["type"], json!("message"));
        assert_eq!(resp["output"][2]["type"], json!("function_call"));
        assert_eq!(resp["usage"]["input_tokens"], json!(20));
    }
}

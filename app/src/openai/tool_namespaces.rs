//! Responses `type: "namespace"` tool flattening, aliasing, and tool-call/result pairing.

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, HashMap, HashSet};

use prompt_tool_schema_rs::PromptToolLimits;
use serde::Serialize;
use serde_json::{Map, Value, json};

use crate::gateway::error::GatewayFault;

const MAX_TOOL_CALLS_PER_MESSAGE: usize = 32;

/// Original `(namespace, name)` identity behind a generated `ns_*` internal tool alias.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct NamespaceIdentity {
    pub namespace: String,
    pub name: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CallKind {
    Function,
    Custom,
}

#[must_use]
pub(crate) fn is_valid_tool_ident(s: &str) -> bool {
    (1..=64).contains(&s.len())
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

#[must_use]
pub(crate) fn is_valid_call_id(s: &str) -> bool {
    (1..=256).contains(&s.len())
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

fn check_object_keys(obj: &Map<String, Value>, allowed: &[&str]) -> Result<(), GatewayFault> {
    for k in obj.keys() {
        if !allowed.contains(&k.as_str()) {
            return Err(GatewayFault::bad_request("UNSUPPORTED_PARAMETER"));
        }
    }
    Ok(())
}

fn alloc_alias(
    ns: &str,
    name: &str,
    reserved: &mut HashSet<String>,
    pair_to_alias: &mut HashMap<(String, String), String>,
    identities: &mut BTreeMap<String, NamespaceIdentity>,
    next_idx: &mut usize,
) -> String {
    let key = (ns.to_string(), name.to_string());
    if let Some(existing) = pair_to_alias.get(&key) {
        return existing.clone();
    }
    loop {
        let candidate = format!("ns_{}", *next_idx);
        *next_idx = next_idx.saturating_add(1);
        if reserved.insert(candidate.clone()) {
            pair_to_alias.insert(key, candidate.clone());
            identities.insert(
                candidate.clone(),
                NamespaceIdentity {
                    namespace: ns.to_string(),
                    name: name.to_string(),
                },
            );
            return candidate;
        }
    }
}

fn json_escaped_str_len(s: &str) -> usize {
    s.bytes()
        .map(|b| match b {
            b'"' | b'\\' | 0x08 | 0x0c | b'\n' | b'\r' | b'\t' => 2,
            0x00..=0x1f => 6,
            _ => 1,
        })
        .sum()
}

fn effective_responses_message_role<'a>(
    etype: Option<&str>,
    io: &'a Map<String, Value>,
) -> &'a str {
    if matches!(etype, Some("input_text" | "input_image" | "input_file")) {
        "user"
    } else {
        io.get("role").and_then(Value::as_str).unwrap_or("user")
    }
}

/// Flattens Responses `type: "namespace"` tool declarations and flat `{ type: "function", name }`
/// items into canonical Chat-style `{ type: "function", function: { ... } }` declarations.
pub(crate) fn flatten_responses_tools(
    tools: &Value,
    input: Option<&Value>,
    limits: PromptToolLimits,
) -> Result<(Value, BTreeMap<String, NamespaceIdentity>), GatewayFault> {
    let Some(arr) = tools.as_array() else {
        return Err(GatewayFault::bad_request("INVALID_TOOL_DECLARATION"));
    };
    if arr.len() > limits.max_tools() {
        return Err(GatewayFault::bad_request("TOOL_SIZE_LIMIT").with_param("tools.count"));
    }
    let mut expanded_bytes = 2usize;
    let max_decl_bytes = limits.max_declaration_bytes();
    let mut charge_bytes = |add: usize| -> Result<(), GatewayFault> {
        let next = expanded_bytes.saturating_add(add);
        if next > max_decl_bytes {
            return Err(GatewayFault::bad_request("TOOL_SIZE_LIMIT").with_param("tools.bytes"));
        }
        expanded_bytes = next;
        Ok(())
    };

    let mut reserved = HashSet::new();
    for item in arr {
        if let Some(obj) = item.as_object()
            && obj.get("type").and_then(Value::as_str) == Some("function")
            && let Some(name) = obj
                .get("function")
                .and_then(|f| f.get("name"))
                .or_else(|| obj.get("name"))
                .and_then(Value::as_str)
        {
            reserved.insert(name.to_string());
        }
    }
    if let Some(Value::Array(items)) = input {
        for item in items {
            if let Some(obj) = item.as_object()
                && matches!(
                    obj.get("type").and_then(Value::as_str),
                    Some("function_call" | "custom_tool_call")
                )
                && obj.get("namespace").is_none_or(Value::is_null)
                && let Some(name) = obj.get("name").and_then(Value::as_str)
            {
                reserved.insert(name.to_string());
            }
        }
    }

    let mut seen_namespaces = HashSet::new();
    let mut pair_to_alias = HashMap::new();
    let mut identities = BTreeMap::new();
    let mut next_idx = 0usize;
    let mut out = Vec::with_capacity(arr.len());

    for item in arr {
        let Some(obj) = item.as_object() else {
            out.push(item.clone());
            continue;
        };
        match obj.get("type").and_then(Value::as_str) {
            Some("namespace") => {
                check_object_keys(obj, &["type", "name", "description", "tools"])?;
                let Some(ns_name) = obj
                    .get("name")
                    .and_then(Value::as_str)
                    .filter(|n| is_valid_tool_ident(n))
                else {
                    return Err(GatewayFault::bad_request("INVALID_TOOL_DECLARATION"));
                };
                if !seen_namespaces.insert(ns_name.to_string()) {
                    return Err(GatewayFault::bad_request("INVALID_TOOL_DECLARATION"));
                }
                let Some(ns_desc) = obj.get("description").and_then(Value::as_str) else {
                    return Err(GatewayFault::bad_request("INVALID_TOOL_DECLARATION"));
                };
                let ns_desc_json_len = json_escaped_str_len(ns_desc);
                let Some(children) = obj
                    .get("tools")
                    .and_then(Value::as_array)
                    .filter(|c| !c.is_empty())
                else {
                    return Err(GatewayFault::bad_request("INVALID_TOOL_DECLARATION"));
                };
                for child in children {
                    let Some(co) = child.as_object() else {
                        return Err(GatewayFault::bad_request("UNSUPPORTED_TOOL_TYPE"));
                    };
                    if co.get("type").and_then(Value::as_str) != Some("function") {
                        return Err(GatewayFault::bad_request("UNSUPPORTED_TOOL_TYPE"));
                    }
                    check_object_keys(
                        co,
                        &["type", "name", "description", "parameters", "strict"],
                    )?;
                    let Some(fn_name) = co
                        .get("name")
                        .and_then(Value::as_str)
                        .filter(|n| is_valid_tool_ident(n))
                    else {
                        return Err(GatewayFault::bad_request("INVALID_TOOL_DECLARATION"));
                    };
                    let fn_desc = match co.get("description") {
                        None => "",
                        Some(Value::String(s)) => s.as_str(),
                        Some(_) => {
                            return Err(GatewayFault::bad_request("INVALID_TOOL_DECLARATION"));
                        }
                    };
                    if out.len() >= limits.max_tools() {
                        return Err(
                            GatewayFault::bad_request("TOOL_SIZE_LIMIT").with_param("tools.count")
                        );
                    }
                    let min_child_bytes = usize::from(!out.is_empty())
                        .saturating_add(116)
                        .saturating_add(ns_name.len())
                        .saturating_add(fn_name.len())
                        .saturating_add(ns_desc_json_len)
                        .saturating_add(json_escaped_str_len(fn_desc));
                    charge_bytes(min_child_bytes)?;
                    let alias = alloc_alias(
                        ns_name,
                        fn_name,
                        &mut reserved,
                        &mut pair_to_alias,
                        &mut identities,
                        &mut next_idx,
                    );
                    let meta = json!({ "namespace": ns_name, "name": fn_name });
                    let full_desc = format!("Namespace tool {meta}. {ns_desc}\n{fn_desc}");
                    let mut fn_map = Map::new();
                    fn_map.insert("name".into(), Value::String(alias));
                    fn_map.insert("description".into(), Value::String(full_desc));
                    for key in ["parameters", "strict"] {
                        if let Some(v) = co.get(key) {
                            fn_map.insert(key.into(), v.clone());
                        }
                    }
                    out.push(json!({ "type": "function", "function": Value::Object(fn_map) }));
                }
            }
            Some("function") if !obj.contains_key("function") => {
                if out.len() >= limits.max_tools() {
                    return Err(
                        GatewayFault::bad_request("TOOL_SIZE_LIMIT").with_param("tools.count")
                    );
                }
                let name_len = obj
                    .get("name")
                    .and_then(Value::as_str)
                    .map_or(0, json_escaped_str_len);
                let desc_len = obj
                    .get("description")
                    .and_then(Value::as_str)
                    .map_or(0, json_escaped_str_len);
                charge_bytes(
                    usize::from(!out.is_empty())
                        .saturating_add(34)
                        .saturating_add(name_len)
                        .saturating_add(desc_len),
                )?;
                let mut fn_map = Map::new();
                for key in ["name", "description", "parameters", "strict"] {
                    if let Some(v) = obj.get(key) {
                        fn_map.insert(key.into(), v.clone());
                    }
                }
                let mut wrapper = Map::new();
                wrapper.insert("type".into(), Value::String("function".into()));
                wrapper.insert("function".into(), Value::Object(fn_map));
                for (k, v) in obj {
                    if !matches!(
                        k.as_str(),
                        "type" | "name" | "description" | "parameters" | "strict"
                    ) {
                        wrapper.insert(k.clone(), v.clone());
                    }
                }
                out.push(Value::Object(wrapper));
            }
            _ => {
                if out.len() >= limits.max_tools() {
                    return Err(
                        GatewayFault::bad_request("TOOL_SIZE_LIMIT").with_param("tools.count")
                    );
                }
                let fn_obj = obj.get("function").and_then(Value::as_object);
                let name_len = fn_obj
                    .and_then(|f| f.get("name"))
                    .and_then(Value::as_str)
                    .map_or(0, json_escaped_str_len);
                let desc_len = fn_obj
                    .and_then(|f| f.get("description"))
                    .and_then(Value::as_str)
                    .map_or(0, json_escaped_str_len);
                charge_bytes(
                    usize::from(!out.is_empty())
                        .saturating_add(2)
                        .saturating_add(name_len)
                        .saturating_add(desc_len),
                )?;
                out.push(item.clone());
            }
        }
    }

    // Register undeclared historical namespaced calls from Responses input so prompt replay maps them.
    if let Some(Value::Array(items)) = input {
        for item in items {
            if let Some(obj) = item.as_object()
                && matches!(
                    obj.get("type").and_then(Value::as_str),
                    Some("function_call" | "custom_tool_call")
                )
                && let Some(ns) = obj.get("namespace").and_then(Value::as_str)
                && let Some(name) = obj.get("name").and_then(Value::as_str)
                && is_valid_tool_ident(ns)
                && is_valid_tool_ident(name)
            {
                let _ = alloc_alias(
                    ns,
                    name,
                    &mut reserved,
                    &mut pair_to_alias,
                    &mut identities,
                    &mut next_idx,
                );
            }
        }
    }

    Ok((Value::Array(out), identities))
}

/// Builds the canonical prompt preamble mapping generated `ns_*` aliases to `(namespace, name)`.
#[must_use]
pub(crate) fn namespace_prompt_preamble(
    identities: &BTreeMap<String, NamespaceIdentity>,
) -> Option<String> {
    if identities.is_empty() {
        return None;
    }
    serde_json::to_string(identities).ok().map(|s| {
        format!("Namespace identities for internal tool names (including historical calls):\n{s}")
    })
}

/// Looks up the generated alias for a historical `(namespace, name)` call.
#[must_use]
pub(crate) fn lookup_namespace_alias<'a>(
    identities: &'a BTreeMap<String, NamespaceIdentity>,
    namespace: &str,
    name: &str,
) -> Option<&'a str> {
    identities.iter().find_map(|(alias, id)| {
        (id.namespace == namespace && id.name == name).then_some(alias.as_str())
    })
}

/// Validates Chat Completions tool-call / tool-result pairing (`PENDING_TOOL_CALLS`).
pub(crate) fn validate_chat_tool_pairing(messages: &[Value]) -> Result<(), GatewayFault> {
    let mut pending: HashSet<String> = HashSet::new();
    let mut seen: HashSet<String> = HashSet::new();

    for msg in messages {
        let Some(mo) = msg.as_object() else {
            return Err(GatewayFault::bad_request("INVALID_JSON"));
        };
        let role = mo.get("role").and_then(Value::as_str).unwrap_or("");
        if !pending.is_empty() && role != "tool" {
            return Err(GatewayFault::bad_request("PENDING_TOOL_CALLS"));
        }
        if role != "assistant" && mo.contains_key("tool_calls") {
            return Err(GatewayFault::bad_request("INVALID_TOOL_CALL"));
        }
        if role != "tool" && mo.contains_key("tool_call_id") {
            return Err(GatewayFault::bad_request("INVALID_TOOL_RESULT"));
        }

        if role == "assistant"
            && let Some(tc_val) = mo.get("tool_calls").filter(|v| !v.is_null())
        {
            let Some(calls) = tc_val.as_array() else {
                return Err(GatewayFault::bad_request("INVALID_TOOL_CALL"));
            };
            if calls.is_empty() || calls.len() > MAX_TOOL_CALLS_PER_MESSAGE {
                return Err(GatewayFault::bad_request("INVALID_TOOL_CALL"));
            }
            for call in calls {
                let Some(co) = call.as_object() else {
                    return Err(GatewayFault::bad_request("INVALID_TOOL_CALL"));
                };
                let Some(call_id) = co
                    .get("id")
                    .and_then(Value::as_str)
                    .filter(|id| is_valid_call_id(id))
                else {
                    return Err(GatewayFault::bad_request("INVALID_TOOL_CALL_ID"));
                };
                let ctype = co.get("type").and_then(Value::as_str);
                if !matches!(ctype, Some("function" | "custom")) {
                    return Err(GatewayFault::bad_request("INVALID_TOOL_CALL"));
                }
                if !seen.insert(call_id.to_string()) {
                    return Err(GatewayFault::bad_request("INVALID_TOOL_CALL"));
                }
                pending.insert(call_id.to_string());
            }
        }

        if role == "tool" {
            let Some(call_id) = mo
                .get("tool_call_id")
                .and_then(Value::as_str)
                .filter(|id| is_valid_call_id(id))
            else {
                return Err(GatewayFault::bad_request("INVALID_TOOL_RESULT"));
            };
            if !pending.remove(call_id) {
                return Err(GatewayFault::bad_request("INVALID_TOOL_RESULT"));
            }
        }
    }

    if !pending.is_empty() {
        return Err(GatewayFault::bad_request("PENDING_TOOL_CALLS"));
    }
    Ok(())
}

/// Validates Responses `input` item tool-call / tool-output pairing and optional `name`/`namespace`.
pub(crate) fn validate_responses_tool_pairing(items: &[Value]) -> Result<(), GatewayFault> {
    let mut open_calls: HashMap<String, (CallKind, String, Option<String>)> = HashMap::new();
    let mut seen_calls: HashSet<String> = HashSet::new();

    for item in items {
        let Some(io) = item.as_object() else {
            return Err(GatewayFault::bad_request("INVALID_JSON").with_param("input"));
        };
        let etype = io.get("type").and_then(Value::as_str);
        match etype {
            Some("reasoning") => {}
            Some("function_call" | "custom_tool_call") => {
                let kind = if etype == Some("custom_tool_call") {
                    CallKind::Custom
                } else {
                    CallKind::Function
                };
                let Some(call_id) = io
                    .get("call_id")
                    .or_else(|| io.get("id"))
                    .and_then(Value::as_str)
                    .filter(|id| is_valid_call_id(id))
                else {
                    return Err(GatewayFault::bad_request("INVALID_TOOL_CALL_ID"));
                };
                let name = io.get("name").and_then(Value::as_str).unwrap_or("");
                if name.is_empty() {
                    return Err(GatewayFault::bad_request("INVALID_TOOL_CALL"));
                }
                let ns = match io.get("namespace") {
                    None | Some(Value::Null) => None,
                    Some(Value::String(s)) if is_valid_tool_ident(s) => Some(s.clone()),
                    Some(_) => {
                        return Err(GatewayFault::bad_request("INVALID_TOOL_CALL")
                            .with_param("input.namespace"));
                    }
                };
                if !seen_calls.insert(call_id.to_string()) {
                    return Err(GatewayFault::bad_request("INVALID_TOOL_CALL"));
                }
                if open_calls.len() >= MAX_TOOL_CALLS_PER_MESSAGE {
                    return Err(GatewayFault::bad_request("INVALID_TOOL_CALL"));
                }
                open_calls.insert(call_id.to_string(), (kind, name.to_string(), ns));
            }
            Some("function_call_output" | "custom_tool_call_output") => {
                let expected_kind = if etype == Some("custom_tool_call_output") {
                    CallKind::Custom
                } else {
                    CallKind::Function
                };
                let Some(call_id) = io
                    .get("call_id")
                    .and_then(Value::as_str)
                    .filter(|id| is_valid_call_id(id))
                else {
                    return Err(GatewayFault::bad_request("INVALID_TOOL_RESULT"));
                };
                let Some((kind, open_name, open_ns)) = open_calls.remove(call_id) else {
                    return Err(GatewayFault::bad_request("INVALID_TOOL_RESULT"));
                };
                if kind != expected_kind {
                    return Err(GatewayFault::bad_request("INVALID_TOOL_RESULT"));
                }
                if expected_kind == CallKind::Function {
                    if let Some(name_val) = io.get("name").filter(|v| !v.is_null()) {
                        let Some(name_str) = name_val.as_str().filter(|s| is_valid_tool_ident(s))
                        else {
                            return Err(GatewayFault::bad_request("INVALID_TOOL_RESULT")
                                .with_param("input.name"));
                        };
                        if name_str != open_name {
                            return Err(GatewayFault::bad_request("INVALID_TOOL_RESULT")
                                .with_param("input.name"));
                        }
                    }
                    if let Some(ns_val) = io.get("namespace").filter(|v| !v.is_null()) {
                        let Some(ns_str) = ns_val.as_str().filter(|s| is_valid_tool_ident(s))
                        else {
                            return Err(GatewayFault::bad_request("INVALID_TOOL_RESULT")
                                .with_param("input.namespace"));
                        };
                        if open_ns.as_deref() != Some(ns_str) {
                            return Err(GatewayFault::bad_request("INVALID_TOOL_RESULT")
                                .with_param("input.namespace"));
                        }
                    }
                }
            }
            _ => {
                // Interleaved assistant text while open_calls is non-empty is allowed (preserved in replay order);
                // any other non-tool item (including input_text/input_image/input_file that replay as user) is rejected.
                if !open_calls.is_empty()
                    && effective_responses_message_role(etype, io) != "assistant"
                {
                    return Err(GatewayFault::bad_request("PENDING_TOOL_CALLS"));
                }
            }
        }
    }

    if !open_calls.is_empty() {
        return Err(GatewayFault::bad_request("PENDING_TOOL_CALLS"));
    }
    Ok(())
}

/// Converts Chat `messages` or Responses `instructions` + `input` into a shared Chat-message list,
/// rewriting historical namespaced tool calls to their internal aliases.
#[must_use]
pub fn build_turn_messages_with_namespaces(
    raw_body: &Value,
    identities: &BTreeMap<String, NamespaceIdentity>,
) -> Vec<Value> {
    if let Some(msgs) = raw_body.get("messages").and_then(Value::as_array) {
        return msgs.clone();
    }
    let mut out = Vec::new();
    if let Some(instr) = raw_body.get("instructions").and_then(Value::as_str)
        && !instr.is_empty()
    {
        out.push(json!({ "role": "system", "content": instr }));
    }
    match raw_body.get("input") {
        Some(Value::String(s)) => out.push(json!({ "role": "user", "content": s })),
        Some(Value::Array(items)) => {
            let mut pending_tool_images: Vec<Value> = Vec::new();
            let flush_tool_images = |out: &mut Vec<Value>, imgs: &mut Vec<Value>| {
                if !imgs.is_empty() {
                    out.push(json!({
                        "role": "user",
                        "content": std::mem::take(imgs)
                    }));
                }
            };
            for item in items {
                let etype = item.get("type").and_then(Value::as_str);
                if etype == Some("reasoning") {
                    continue;
                }
                if !matches!(
                    etype,
                    Some("function_call_output" | "custom_tool_call_output")
                ) {
                    flush_tool_images(&mut out, &mut pending_tool_images);
                }
                match etype {
                    Some("function_call" | "custom_tool_call") => {
                        let call_id = item
                            .get("call_id")
                            .or_else(|| item.get("id"))
                            .and_then(Value::as_str)
                            .unwrap_or("");
                        let raw_name = item.get("name").and_then(Value::as_str).unwrap_or("");
                        let name = item
                            .get("namespace")
                            .and_then(Value::as_str)
                            .and_then(|ns| lookup_namespace_alias(identities, ns, raw_name))
                            .unwrap_or(raw_name);
                        let call_obj = if etype == Some("custom_tool_call") {
                            let input_val = item
                                .get("input")
                                .or_else(|| item.get("arguments"))
                                .cloned()
                                .unwrap_or_else(|| Value::String(String::new()));
                            json!({
                                "id": call_id,
                                "type": "custom",
                                "custom": { "name": name, "input": input_val }
                            })
                        } else {
                            let args = match item.get("arguments") {
                                Some(Value::String(s)) => s.clone(),
                                Some(v) => serde_json::to_string(v).unwrap_or_else(|_| "{}".into()),
                                None => "{}".into(),
                            };
                            json!({
                                "id": call_id,
                                "type": "function",
                                "function": { "name": name, "arguments": args }
                            })
                        };
                        if let Some(last) = out.last_mut().and_then(Value::as_object_mut)
                            && last.get("role").and_then(Value::as_str) == Some("assistant")
                            && let Some(arr) =
                                last.get_mut("tool_calls").and_then(Value::as_array_mut)
                        {
                            arr.push(call_obj);
                        } else {
                            out.push(json!({
                                "role": "assistant",
                                "content": "",
                                "tool_calls": [call_obj]
                            }));
                        }
                    }
                    Some("function_call_output" | "custom_tool_call_output") => {
                        let call_id = item.get("call_id").and_then(Value::as_str).unwrap_or("");
                        let mut item_image_idx = 0usize;
                        let output = match item.get("output") {
                            Some(Value::String(s)) => s.clone(),
                            Some(Value::Array(parts)) => {
                                let mut chunks = Vec::new();
                                for p in parts {
                                    let ptype = p.get("type").and_then(Value::as_str).unwrap_or("");
                                    if ptype == "input_image" {
                                        item_image_idx += 1;
                                        pending_tool_images.push(p.clone());
                                        chunks.push(format!(
                                            "[Tool image {item_image_idx} for {call_id}]"
                                        ));
                                    } else if let Some(t) = p.get("text").and_then(Value::as_str) {
                                        chunks.push(t.to_string());
                                    } else {
                                        chunks.push(serde_json::to_string(p).unwrap_or_default());
                                    }
                                }
                                chunks.join("\n")
                            }
                            Some(v) => serde_json::to_string(v).unwrap_or_default(),
                            None => String::new(),
                        };
                        out.push(json!({
                            "role": "tool",
                            "tool_call_id": call_id,
                            "content": output
                        }));
                    }
                    Some("input_text") => {
                        let text = item.get("text").and_then(Value::as_str).unwrap_or("");
                        out.push(json!({ "role": "user", "content": text }));
                    }
                    Some("input_image" | "input_file") => {
                        out.push(json!({ "role": "user", "content": [item] }));
                    }
                    _ => {
                        let role = item.get("role").and_then(Value::as_str).unwrap_or("user");
                        let content = item
                            .get("content")
                            .or_else(|| item.get("text"))
                            .cloned()
                            .unwrap_or_else(|| Value::String(String::new()));
                        out.push(json!({ "role": role, "content": content }));
                    }
                }
            }
            flush_tool_images(&mut out, &mut pending_tool_images);
        }
        _ => {}
    }
    out
}

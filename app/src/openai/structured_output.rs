//! Structured JSON / JSON-Schema output format validation and prompt instructions.

use serde_json::{Map, Value};

use crate::gateway::error::GatewayFault;
use crate::openai::contract::{escape_wire_markers, unescape_wire_markers};

#[derive(Debug, Clone)]
pub enum StructuredOutputSpec {
    JsonObject,
    JsonSchema {
        name: String,
        description: Option<String>,
        strict: Option<bool>,
        schema: Value,
    },
}

fn validate_output_schema_via_wave0(schema: &Value) -> Result<Value, GatewayFault> {
    let mut seen = prompt_tool_schema_rs::js::undefined();
    let stripped = prompt_tool_schema_rs::port::strip_schema_annotations(
        escape_wire_markers(schema),
        &mut seen,
    )
    .map_err(|_| GatewayFault::bad_request("INVALID_RESPONSE_FORMAT"))?;
    prompt_tool_schema_rs::port::compile_output_schema(&stripped)
        .map(|compiled| unescape_wire_markers(&compiled))
        .map_err(|msg| {
            if msg.contains("256 KiB") || msg == "TOOL_SIZE_LIMIT" {
                GatewayFault::bad_request("OUTPUT_SCHEMA_SIZE_LIMIT")
            } else if msg.starts_with("Output schema must be")
                || msg.starts_with("Non-finite")
                || msg.starts_with("Value is not plain JSON")
            {
                GatewayFault::bad_request("INVALID_RESPONSE_FORMAT")
            } else {
                GatewayFault::bad_request("UNSUPPORTED_OUTPUT_SCHEMA")
            }
        })
}

fn parse_json_schema_spec(spec: &Map<String, Value>) -> Result<StructuredOutputSpec, GatewayFault> {
    let name = spec
        .get("name")
        .and_then(Value::as_str)
        .filter(|s| {
            (1..=64).contains(&s.len())
                && s.bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
        })
        .ok_or_else(|| GatewayFault::bad_request("INVALID_RESPONSE_FORMAT"))?;
    let description = match spec.get("description") {
        None => None,
        Some(Value::String(s)) if s.len() <= 4096 => Some(s.clone()),
        Some(_) => return Err(GatewayFault::bad_request("INVALID_RESPONSE_FORMAT")),
    };
    let strict = match spec.get("strict") {
        None => None,
        Some(Value::Bool(b)) => Some(*b),
        Some(_) => return Err(GatewayFault::bad_request("INVALID_RESPONSE_FORMAT")),
    };
    let schema = spec
        .get("schema")
        .filter(|s| s.is_object())
        .ok_or_else(|| GatewayFault::bad_request("INVALID_RESPONSE_FORMAT"))?;
    let compiled = validate_output_schema_via_wave0(schema)?;
    Ok(StructuredOutputSpec::JsonSchema {
        name: name.to_string(),
        description,
        strict,
        schema: compiled,
    })
}

fn assert_format_keys(
    obj: &Map<String, Value>,
    allowed: &[&str],
    code: &str,
) -> Result<(), GatewayFault> {
    if obj.keys().any(|k| !allowed.contains(&k.as_str())) {
        return Err(GatewayFault::bad_request(code));
    }
    Ok(())
}

pub(crate) fn validate_chat_response_format(
    rf: &Value,
) -> Result<Option<StructuredOutputSpec>, GatewayFault> {
    let Some(obj) = rf.as_object() else {
        return Err(GatewayFault::bad_request("INVALID_RESPONSE_FORMAT"));
    };
    match obj.get("type").and_then(Value::as_str) {
        Some("text") => {
            assert_format_keys(obj, &["type"], "INVALID_RESPONSE_FORMAT")?;
            Ok(None)
        }
        Some("json_object") => {
            assert_format_keys(obj, &["type"], "INVALID_RESPONSE_FORMAT")?;
            Ok(Some(StructuredOutputSpec::JsonObject))
        }
        Some("json_schema") => {
            assert_format_keys(obj, &["type", "json_schema"], "INVALID_RESPONSE_FORMAT")?;
            let spec = obj
                .get("json_schema")
                .and_then(Value::as_object)
                .ok_or_else(|| GatewayFault::bad_request("INVALID_RESPONSE_FORMAT"))?;
            assert_format_keys(
                spec,
                &["name", "description", "schema", "strict"],
                "INVALID_RESPONSE_FORMAT",
            )?;
            Ok(Some(parse_json_schema_spec(spec)?))
        }
        _ => Err(GatewayFault::bad_request("INVALID_RESPONSE_FORMAT")),
    }
}

pub(crate) fn validate_responses_text(
    text: &Value,
) -> Result<Option<StructuredOutputSpec>, GatewayFault> {
    let Some(obj) = text.as_object() else {
        return Err(GatewayFault::bad_request("INVALID_RESPONSE_FORMAT"));
    };
    assert_format_keys(obj, &["format", "verbosity"], "UNSUPPORTED_PARAMETER")?;
    if let Some(v) = obj.get("verbosity")
        && !matches!(v.as_str(), Some("low" | "medium" | "high"))
    {
        return Err(GatewayFault::bad_request("INVALID_RESPONSE_FORMAT"));
    }
    let Some(fmt) = obj.get("format") else {
        return Ok(None);
    };
    let Some(fobj) = fmt.as_object() else {
        return Err(GatewayFault::bad_request("INVALID_RESPONSE_FORMAT"));
    };
    match fobj.get("type").and_then(Value::as_str) {
        Some("text") => {
            assert_format_keys(fobj, &["type"], "INVALID_RESPONSE_FORMAT")?;
            Ok(None)
        }
        Some("json_object") => {
            assert_format_keys(fobj, &["type"], "INVALID_RESPONSE_FORMAT")?;
            Ok(Some(StructuredOutputSpec::JsonObject))
        }
        Some("json_schema") => {
            assert_format_keys(
                fobj,
                &["type", "name", "description", "schema", "strict"],
                "INVALID_RESPONSE_FORMAT",
            )?;
            Ok(Some(parse_json_schema_spec(fobj)?))
        }
        _ => Err(GatewayFault::bad_request("INVALID_RESPONSE_FORMAT")),
    }
}

/// Builds prompt instructions enforcing structured JSON outputs.
#[must_use]
pub fn build_structured_output_instruction(spec: &StructuredOutputSpec) -> String {
    match spec {
        StructuredOutputSpec::JsonObject => [
            "# Output Format Constraint (response_format: json_object)",
            "When providing your final assistant answer (not emitting a tool_call fence), output ONLY a single valid UTF-8 JSON object.",
            "Do not include surrounding prose, explanations, or markdown code fences.",
        ]
        .join("\n"),
        StructuredOutputSpec::JsonSchema {
            name,
            description,
            strict,
            schema,
        } => {
            let mut lines = vec![
                "# Output Format Constraint (response_format: json_schema)".to_string(),
                format!("Schema name: {name}"),
            ];
            if let Some(desc) = description.as_deref().filter(|s| !s.is_empty()) {
                lines.push(format!("Description: {desc}"));
            }
            if let Some(st) = strict {
                lines.push(format!("Strict: {st}"));
            }
            lines.push("When providing your final assistant answer (not emitting a tool_call fence), output ONLY a single valid UTF-8 JSON value strictly conforming to this JSON Schema.".to_string());
            lines.push(
                "Do not include surrounding prose, explanations, or markdown code fences:".to_string(),
            );
            lines.push(serde_json::to_string(schema).unwrap_or_else(|_| "{}".into()));
            lines.join("\n")
        }
    }
}

fn strip_sole_top_level_json_fence(text: &str) -> &str {
    let trimmed = text.trim();
    // The opening and closing fences must not overlap, and the body starts after the first newline.
    let Some((header, before_close)) = trimmed
        .strip_prefix("```")
        .and_then(|rest| rest.strip_suffix("```"))
        .and_then(|body| body.split_once('\n'))
    else {
        return trimmed;
    };
    let header = header.trim_end_matches('\r');
    if !header.is_empty() && header != "json" {
        return trimmed;
    }
    if !before_close.ends_with('\n') {
        return trimmed;
    }
    let inner = before_close
        .strip_suffix("\r\n")
        .or_else(|| before_close.strip_suffix('\n'))
        .unwrap_or(before_close);
    inner.trim()
}

/// Validates assistant text against `StructuredOutputSpec` using bounded JSON parsing and Wave 0 schema validation.
pub fn validate_structured_output_text(
    content: &str,
    spec: &StructuredOutputSpec,
) -> Result<String, GatewayFault> {
    let candidate = strip_sole_top_level_json_fence(content);
    let parsed = crate::openai::tool_protocol::parse_bounded_json(candidate, 502)
        .map_err(|_| GatewayFault::new("INVALID_STRUCTURED_OUTPUT_JSON", 502))?;
    match spec {
        StructuredOutputSpec::JsonObject => {
            if !parsed.is_object() {
                return Err(GatewayFault::new("STRUCTURED_OUTPUT_SCHEMA_MISMATCH", 502));
            }
            Ok(candidate.to_string())
        }
        StructuredOutputSpec::JsonSchema { schema, .. } => {
            prompt_tool_schema_rs::port::validate_output_value(
                &escape_wire_markers(&parsed),
                &escape_wire_markers(schema),
            )
            .map_err(|_| GatewayFault::new("STRUCTURED_OUTPUT_SCHEMA_MISMATCH", 502))?;
            Ok(candidate.to_string())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::strip_sole_top_level_json_fence as strip;

    #[test]
    fn strips_only_a_sole_json_fence() {
        assert_eq!(strip(" ```json\n{\"a\":1}\n``` "), "{\"a\":1}");
        assert_eq!(strip("```\r\n[1]\r\n```"), "[1]");
        assert_eq!(strip("```json\r\n{}\r\n```"), "{}");
        for kept in [
            "``````",
            "```\n```",
            "````",
            "```é\n{}\n```",
            "```json\n{}```",
            "é",
        ] {
            assert_eq!(strip(kept), kept, "{kept:?}");
        }
    }
}

//! Rust port of `src/prompt-tool-schema.mjs`.

#![forbid(unsafe_code)]

use std::collections::HashSet;

mod validation;

use serde_json::{Map, Value};
pub use validation::{validate_output_value, validate_prompt_tool_arguments};

use crate::js;

/// Byte budget for one schema, schema literal or validated value.
pub const LIMIT_BYTES: usize = 256 * 1024;
/// Byte budget for a whole tools declaration array.
pub const LIMIT_DECLARATION_BYTES: usize = 512 * 1024;
/// Maximum nesting depth of a schema walk or a validated value.
pub const LIMIT_DEPTH: usize = 16;
/// Maximum JSON node count of one schema, schema literal or validated value.
pub const LIMIT_NODES: usize = 4096;
/// Maximum JSON node count of a whole tools declaration array.
pub const LIMIT_DECLARATION_NODES: usize = 16384;
/// Maximum number of tools in one declaration array.
pub const LIMIT_TOOLS: usize = 256;
/// Work units one validation call may spend before it fails as a mismatch.
pub const LIMIT_WORK: i64 = 65536;

const MAX_SAFE_INT: f64 = 9_007_199_254_740_991.0;
const MARKERS: &str = "$undefined,$utf16,$num,$bigint,$date,$regexp,$bytes,$buffer,$map,$set";
const ALL_MARKERS: &str =
    "$undefined,$utf16,$num,$bigint,$date,$regexp,$bytes,$buffer,$map,$set,$object";
const ANNOTATIONS: &str = "$schema,$id,title,default,examples,deprecated,readOnly,writeOnly,format";
const OUTPUT_KEYS: &str = "$ref,$defs,definitions,type,nullable,const,enum,allOf,anyOf,oneOf,\
not,minLength,maxLength,minimum,maximum,exclusiveMinimum,exclusiveMaximum,multipleOf,minItems,\
maxItems,uniqueItems,items,prefixItems,additionalItems,minProperties,maxProperties,required,\
properties,additionalProperties,patternProperties,description,$comment";

fn in_list(list: &str, k: &str) -> bool {
    list.split(',').any(|m| m == k)
}

/// Structured schema/tool validation error preserving JS `code`, HTTP `status`, and `param`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchemaErr {
    /// Machine-readable JS error code, such as `UNSUPPORTED_TOOL_SCHEMA`.
    pub code: &'static str,
    /// Human-readable message; the public functions return only this text.
    pub message: String,
    /// HTTP status the JS module attaches to the error.
    pub status: u16,
    /// Request parameter that exceeded a limit, such as `tools.depth`.
    pub param: Option<&'static str>,
}

impl SchemaErr {
    fn new(
        code: &'static str,
        msg: impl Into<String>,
        status: u16,
        param: Option<&'static str>,
    ) -> Self {
        Self {
            code,
            message: msg.into(),
            status,
            param,
        }
    }
    fn decl(msg: impl Into<String>) -> Self {
        Self::new("INVALID_TOOL_DECLARATION", msg, 400, None)
    }
    fn bad(msg: impl Into<String>) -> Self {
        Self::new("UNSUPPORTED_TOOL_SCHEMA", msg, 400, None)
    }
    fn into_js(self) -> String {
        self.message
    }
}

fn map_output_error(e: SchemaErr) -> SchemaErr {
    let (code, fb) = match e.code {
        "TOOL_SIZE_LIMIT" => (
            "OUTPUT_SCHEMA_SIZE_LIMIT",
            "Output schema exceeds size limit",
        ),
        "UNSUPPORTED_TOOL_SCHEMA" => ("UNSUPPORTED_OUTPUT_SCHEMA", "Unsupported output schema"),
        _ => ("INVALID_RESPONSE_FORMAT", "Invalid output schema"),
    };
    let msg = if e.message.is_empty() {
        fb.into()
    } else {
        e.message
    };
    SchemaErr::new(code, msg, 400, None)
}

fn single_key_in(o: &Map<String, Value>, list: &str) -> bool {
    o.len() == 1 && o.keys().next().is_some_and(|k| in_list(list, k))
}

fn plain_object(v: &Value) -> Option<&Map<String, Value>> {
    let o = v.as_object()?;
    if o.len() == 1
        && let Some(Value::Object(inner)) = o.get("$object")
        && single_key_in(inner, ALL_MARKERS)
    {
        return Some(inner);
    }
    (!single_key_in(o, MARKERS)).then_some(o)
}

fn escape_plain(o: Map<String, Value>) -> Value {
    let val = Value::Object(o);
    if let Value::Object(ref map) = val
        && single_key_in(map, ALL_MARKERS)
    {
        let mut wrap = Map::new();
        wrap.insert("$object".into(), val);
        return Value::Object(wrap);
    }
    val
}

fn escape_output(v: &Value) -> Value {
    match v {
        Value::Array(items) => Value::Array(items.iter().map(escape_output).collect()),
        Value::Object(_) => match plain_object(v) {
            Some(o) => escape_plain(
                o.iter()
                    .map(|(k, x)| (k.clone(), escape_output(x)))
                    .collect(),
            ),
            None => v.clone(),
        },
        _ => v.clone(),
    }
}

#[expect(
    clippy::cast_possible_truncation,
    reason = "the cast runs only on a finite integer with |n| <= 2^53 - 1, so it is exact"
)]
fn as_safe_int(v: &Value) -> Option<i64> {
    let n = js::as_number(v)?;
    (n.is_finite() && n.fract() == 0.0 && n.abs() <= MAX_SAFE_INT).then_some(n as i64)
}

fn utf16_len(v: &Value) -> Option<usize> {
    match v {
        Value::String(s) => Some(s.encode_utf16().count()),
        _ => js::string_units(v).map(|u| u.len()),
    }
}

/// Computes exact `Buffer.byteLength(JSON.stringify(v), 'utf8')` matching V8's number formatting.
fn js_json_byte_len(v: &Value) -> Result<usize, ()> {
    if let Some(n) = js::as_number(v) {
        return Ok(if n.is_finite() {
            js::number_to_string(n).len()
        } else {
            4
        });
    }
    match v {
        Value::Null | Value::Bool(true) | Value::Number(_) => Ok(4),
        Value::Bool(false) => Ok(5),
        Value::String(s) => serde_json::to_string(s).map(|t| t.len()).map_err(|_| ()),
        Value::Array(items) => {
            let mut n = 2 + items.len().saturating_sub(1);
            for item in items {
                n += js_json_byte_len(item)?;
            }
            Ok(n)
        }
        Value::Object(_) => {
            let o = plain_object(v).ok_or(())?;
            let mut n = 2 + o.len().saturating_sub(1);
            for (k, x) in o {
                n += serde_json::to_string(k).map_err(|_| ())?.len() + 1 + js_json_byte_len(x)?;
            }
            Ok(n)
        }
    }
}

fn json_tree(
    value: &Value,
    nodes: &mut usize,
    bytes: &mut usize,
    depth: usize,
    max: (usize, usize, usize),
) -> Result<(), SchemaErr> {
    *nodes += 1;
    if *nodes > max.1 {
        return Err(SchemaErr::new(
            "TOOL_SIZE_LIMIT",
            "TOOL_SIZE_LIMIT",
            400,
            Some("tools.nodes"),
        ));
    }
    if depth > max.0 {
        return Err(SchemaErr::new(
            "TOOL_SIZE_LIMIT",
            "TOOL_SIZE_LIMIT",
            400,
            Some("tools.depth"),
        ));
    }
    let add = |b: &mut usize, n: usize| {
        *b += n;
        if *b > max.2 {
            return Err(SchemaErr::new(
                "TOOL_SIZE_LIMIT",
                "TOOL_SIZE_LIMIT",
                400,
                Some("tools.bytes"),
            ));
        }
        Ok(())
    };
    match value {
        Value::String(s) => add(bytes, s.len()),
        Value::Null | Value::Bool(_) => add(bytes, 4),
        Value::Number(n) if n.as_f64().is_some_and(f64::is_finite) => add(bytes, 8),
        Value::Number(_) => Err(SchemaErr::decl("Non-finite JSON number")),
        Value::Array(items) => {
            for item in items {
                json_tree(item, nodes, bytes, depth + 1, max)?;
            }
            Ok(())
        }
        Value::Object(raw) => {
            if let Some(o) = plain_object(value) {
                for (k, v) in o {
                    add(bytes, k.len())?;
                    json_tree(v, nodes, bytes, depth + 1, max)?;
                }
                return Ok(());
            }
            if js::string_units(value).is_some() {
                return Err(SchemaErr::new(
                    "INVALID_TOOL_STRING",
                    "INVALID_TOOL_STRING",
                    400,
                    None,
                ));
            }
            if let Some(n) = js::as_number(value) {
                return if n.is_finite() {
                    add(bytes, 8)
                } else {
                    Err(SchemaErr::decl("Non-finite JSON number"))
                };
            }
            if single_key_in(raw, "$date,$regexp,$bytes,$buffer,$map,$set") {
                return Err(SchemaErr::decl("Non-plain JSON object"));
            }
            Err(SchemaErr::decl("Value is not plain JSON"))
        }
    }
}

fn check_tree(
    v: &Value,
    max_depth: usize,
    max_nodes: usize,
    max_bytes: usize,
) -> Result<(), SchemaErr> {
    let (mut nodes, mut bytes) = (0, 0);
    json_tree(
        v,
        &mut nodes,
        &mut bytes,
        0,
        (max_depth, max_nodes, max_bytes),
    )
}

fn strip_inner(value: &Value, seen: Option<&mut Vec<Value>>) -> Value {
    let Some(obj) = plain_object(value) else {
        return value.clone();
    };
    // Children record into this buffer so this node's entry precedes theirs, as in the JS `Map`.
    let mut nested = seen.is_some().then(Vec::new);
    let mut out = Map::new();
    for (key, child) in obj {
        if in_list(ANNOTATIONS, key) {
            continue;
        }
        let next = match key.as_str() {
            "properties" | "$defs" | "definitions" | "patternProperties" => {
                match plain_object(child) {
                    Some(co) => escape_plain(
                        co.iter()
                            .map(|(k, s)| (k.clone(), strip_inner(s, nested.as_mut())))
                            .collect(),
                    ),
                    None => child.clone(),
                }
            }
            "items"
            | "additionalProperties"
            | "additionalItems"
            | "not"
            | "if"
            | "then"
            | "else" => match child.as_array() {
                Some(arr) => Value::Array(
                    arr.iter()
                        .map(|i| strip_inner(i, nested.as_mut()))
                        .collect(),
                ),
                None => strip_inner(child, nested.as_mut()),
            },
            "anyOf" | "oneOf" | "allOf" | "prefixItems" => match child.as_array() {
                Some(arr) => Value::Array(
                    arr.iter()
                        .map(|i| strip_inner(i, nested.as_mut()))
                        .collect(),
                ),
                None => child.clone(),
            },
            _ => child.clone(),
        };
        out.insert(key.clone(), next);
    }
    let result = escape_plain(out);
    if let (Some(v), Some(nested)) = (seen, nested) {
        v.push(Value::Array(vec![value.clone(), result.clone()]));
        v.extend(nested);
    }
    result
}

/// Port of `stripSchemaAnnotations` (`src/prompt-tool-schema.mjs:57`).
///
/// Removes annotation keywords from a plain-object schema and returns other values unchanged.
/// When `seen` is a `$map` marker, each stripped object is appended to it as an
/// `[original, stripped]` pair, parent first; JS `undefined` skips the record.
///
/// # Errors
///
/// Returns the JS `TypeError` message when `value` is a plain object and `seen` is
/// JSON `null` or neither JS `undefined` nor a `$map` marker.
pub fn strip_schema_annotations(value: Value, seen: &mut Value) -> Result<Value, String> {
    if plain_object(&value).is_none() {
        return Ok(value);
    }
    if js::is_undefined(seen) {
        return Ok(strip_inner(&value, None));
    }
    if seen.is_null() {
        return Err("TypeError: Cannot read properties of null (reading 'has')".into());
    }
    let Some(entries) = seen
        .as_object_mut()
        .filter(|o| o.len() == 1)
        .and_then(|o| o.get_mut("$map"))
        .and_then(Value::as_array_mut)
    else {
        return Err("TypeError: seen.has is not a function".into());
    };
    Ok(strip_inner(&value, Some(entries)))
}

fn schema_type(s: &Map<String, Value>) -> Result<Option<Vec<&str>>, SchemaErr> {
    let Some(raw) = s.get("type") else {
        return Ok(None);
    };
    let valid = |t: &str| in_list("null,boolean,object,array,number,integer,string", t);
    let mut ts = Vec::new();
    match raw {
        Value::Array(arr) => {
            for item in arr {
                let Some(t) = item.as_str().filter(|t| valid(t) && !ts.contains(t)) else {
                    return Err(SchemaErr::bad("Invalid schema type"));
                };
                ts.push(t);
            }
        }
        Value::String(t) if valid(t) => ts.push(t.as_str()),
        _ => return Err(SchemaErr::bad("Invalid schema type")),
    }
    if ts.is_empty() {
        return Err(SchemaErr::bad("Invalid schema type"));
    }
    Ok(Some(ts))
}

fn parse_canonical_index(parts: &[String], idx: usize) -> Option<usize> {
    let p = parts.get(idx)?;
    let ok =
        p == "0" || (!p.is_empty() && !p.starts_with('0') && p.bytes().all(|b| b.is_ascii_digit()));
    ok.then(|| p.parse().ok()).flatten()
}

fn definition<'a>(root: &'a Value, ref_val: &Value, strict: bool) -> Result<&'a Value, SchemaErr> {
    let Some(rest) = ref_val.as_str().and_then(|s| s.strip_prefix("#/")) else {
        return Err(SchemaErr::bad("External references are unsupported"));
    };
    let parts: Vec<String> = rest
        .split('/')
        .map(|x| x.replace("~1", "/").replace("~0", "~"))
        .collect();
    let unknown = || SchemaErr::bad("Unknown local reference");
    if !matches!(
        parts.first().map(String::as_str),
        Some("$defs" | "definitions")
    ) || !(2..=36).contains(&parts.len())
    {
        return Err(unknown());
    }
    let mut target = root;
    let mut i = 0usize;
    while let Some(part) = parts.get(i).map(String::as_str) {
        let child = plain_object(target)
            .and_then(|o| o.get(part))
            .ok_or_else(unknown)?;
        if i == 0 {
            target = plain_object(child)
                .zip(parts.get(1))
                .and_then(|(c, key)| c.get(key))
                .ok_or_else(unknown)?;
            i = 2;
        } else if in_list("not,additionalProperties,additionalItems", part) {
            target = child;
            i += 1;
        } else if part == "items" {
            if let Some(arr) = child.as_array() {
                let k = parse_canonical_index(&parts, i + 1).ok_or_else(unknown)?;
                target = arr.get(k).ok_or_else(unknown)?;
                i += 2;
            } else {
                target = child;
                i += 1;
            }
        } else if in_list("properties,$defs,definitions,patternProperties", part) {
            let key = parts.get(i + 1).ok_or_else(unknown)?.as_str();
            if part == "patternProperties" && strict && key != "^(.*)$" && key != "^.*$" {
                return Err(SchemaErr::bad("Unsupported patternProperties pattern"));
            }
            target = plain_object(child)
                .and_then(|m| m.get(key))
                .ok_or_else(unknown)?;
            i += 2;
        } else if in_list("anyOf,oneOf,allOf,prefixItems", part) {
            let arr = child.as_array().ok_or_else(unknown)?;
            let k = parse_canonical_index(&parts, i + 1).ok_or_else(unknown)?;
            target = arr.get(k).ok_or_else(unknown)?;
            i += 2;
        } else {
            return Err(SchemaErr::bad("Invalid reference target"));
        }
    }
    if !target.is_boolean() && plain_object(target).is_none() {
        return Err(SchemaErr::bad("Invalid reference target"));
    }
    Ok(target)
}

fn is_safe_ident(s: &str, dollar: bool) -> bool {
    (1..=64).contains(&s.len())
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-' || (dollar && b == b'$'))
}

fn for_each_child<'a>(
    obj: &'a Map<String, Value>,
    strict_pat: bool,
    f: &mut impl FnMut(&'a Value) -> Result<(), SchemaErr>,
) -> Result<(), SchemaErr> {
    for k in ["properties", "$defs", "definitions"] {
        if let Some(m) = obj.get(k).and_then(plain_object) {
            for child in m.values() {
                f(child)?;
            }
        }
    }
    for k in ["items", "additionalProperties", "additionalItems", "not"] {
        if let Some(v) = obj.get(k) {
            if k == "items"
                && let Some(arr) = v.as_array()
            {
                for child in arr {
                    f(child)?;
                }
            } else {
                f(v)?;
            }
        }
    }
    for k in ["prefixItems", "anyOf", "oneOf", "allOf"] {
        if let Some(arr) = obj.get(k).and_then(Value::as_array) {
            for child in arr {
                f(child)?;
            }
        }
    }
    if let Some(pp) = obj.get("patternProperties").and_then(plain_object) {
        for (p, child) in pp {
            if p != "^(.*)$" && p != "^.*$" {
                if strict_pat {
                    return Err(SchemaErr::bad("Unsupported patternProperties pattern"));
                }
                continue;
            }
            f(child)?;
        }
    }
    Ok(())
}

fn check_schema(root: &Value, strict: bool) -> Result<(), SchemaErr> {
    fn walk(
        s: &Value,
        depth: usize,
        strict: bool,
        walked: &mut HashSet<usize>,
    ) -> Result<(), SchemaErr> {
        if depth > LIMIT_DEPTH {
            return Err(SchemaErr::new(
                "TOOL_SIZE_LIMIT",
                "TOOL_SIZE_LIMIT",
                400,
                Some("tools.depth"),
            ));
        }
        if s.is_boolean() {
            return Ok(());
        }
        let Some(obj) = plain_object(s) else {
            return Err(SchemaErr::bad("Schema must be an object"));
        };
        walked.insert(std::ptr::from_ref(s) as usize);
        if strict {
            for k in obj.keys() {
                if !in_list(OUTPUT_KEYS, k) && !in_list(ANNOTATIONS, k) {
                    let name = if is_safe_ident(k, true) {
                        k.as_str()
                    } else {
                        "unknown"
                    };
                    return Err(SchemaErr::bad(format!(
                        "Unsupported output schema keyword: {name}"
                    )));
                }
            }
            if obj.get("description").is_some_and(|v| !v.is_string()) {
                return Err(SchemaErr::bad("Invalid schema description"));
            }
            if obj.get("$comment").is_some_and(|v| !v.is_string()) {
                return Err(SchemaErr::bad("Invalid schema $comment"));
            }
            let tuple_items = obj.get("items").is_some_and(Value::is_array);
            if obj.contains_key("additionalItems") && !tuple_items {
                return Err(SchemaErr::bad("additionalItems requires tuple items array"));
            }
            if obj.contains_key("prefixItems") && tuple_items {
                return Err(SchemaErr::bad(
                    "Cannot combine prefixItems with tuple items array",
                ));
            }
        }
        schema_type(obj)?;
        if obj.get("nullable").is_some_and(|v| !v.is_boolean()) {
            return Err(SchemaErr::bad("Invalid nullable"));
        }
        let lit_bad = |v: &Value| check_tree(v, LIMIT_DEPTH, LIMIT_NODES, LIMIT_BYTES).is_err();
        if obj.get("const").is_some_and(lit_bad) {
            return Err(SchemaErr::bad("Invalid const"));
        }
        if obj.get("enum").is_some_and(|v| {
            v.as_array()
                .is_none_or(|a| a.is_empty() || a.iter().any(lit_bad))
        }) {
            return Err(SchemaErr::bad("Invalid enum"));
        }
        for k in [
            "minLength",
            "maxLength",
            "minItems",
            "maxItems",
            "minProperties",
            "maxProperties",
        ] {
            if obj
                .get(k)
                .is_some_and(|v| as_safe_int(v).is_none_or(|n| n < 0))
            {
                return Err(SchemaErr::bad(format!("Invalid {k}")));
            }
        }
        for k in [
            "minimum",
            "maximum",
            "exclusiveMinimum",
            "exclusiveMaximum",
            "multipleOf",
        ] {
            if obj
                .get(k)
                .is_some_and(|v| js::as_number(v).is_none_or(|n| !n.is_finite()))
            {
                return Err(SchemaErr::bad(format!("Invalid {k}")));
            }
        }
        if obj
            .get("multipleOf")
            .and_then(js::as_number)
            .is_some_and(|n| n <= 0.0)
        {
            return Err(SchemaErr::bad("Invalid multipleOf"));
        }
        if obj.get("uniqueItems").is_some_and(|v| !v.is_boolean()) {
            return Err(SchemaErr::bad("Invalid uniqueItems"));
        }
        if let Some(v) = obj.get("required") {
            let Some(arr) = v.as_array() else {
                return Err(SchemaErr::bad("Invalid required"));
            };
            let mut seen = HashSet::with_capacity(arr.len());
            if arr
                .iter()
                .any(|x| x.as_str().is_none_or(|s| !seen.insert(s)))
            {
                return Err(SchemaErr::bad("Invalid required"));
            }
        }
        if obj
            .get("properties")
            .is_some_and(|v| plain_object(v).is_none())
        {
            return Err(SchemaErr::bad("Invalid properties"));
        }
        if obj
            .get("additionalProperties")
            .is_some_and(|v| !v.is_boolean() && plain_object(v).is_none())
        {
            return Err(SchemaErr::bad("Invalid additionalProperties"));
        }
        for k in ["anyOf", "oneOf", "allOf"] {
            if obj
                .get(k)
                .is_some_and(|v| v.as_array().is_none_or(Vec::is_empty))
            {
                return Err(SchemaErr::bad(format!("Invalid {k}")));
            }
        }
        if obj
            .get("items")
            .is_some_and(|v| !v.is_boolean() && !v.is_array() && plain_object(v).is_none())
        {
            return Err(SchemaErr::bad("Invalid items"));
        }
        if obj.get("prefixItems").is_some_and(|v| !v.is_array()) {
            return Err(SchemaErr::bad("Invalid prefixItems"));
        }
        for (k, msg) in [
            ("$defs", "Invalid definitions"),
            ("definitions", "Invalid definitions"),
            ("patternProperties", "Invalid patternProperties"),
        ] {
            if obj.get(k).is_some_and(|v| plain_object(v).is_none()) {
                return Err(SchemaErr::bad(msg));
            }
        }
        for_each_child(obj, strict, &mut |child| {
            walk(child, depth + 1, strict, walked)
        })
    }

    // Iterative heap worklist prevents call-stack overflow on deep `$ref` chains (`A-011`).
    fn refs(
        root: &Value,
        start: &Value,
        strict: bool,
        walked: &mut HashSet<usize>,
    ) -> Result<(), SchemaErr> {
        let mut seen = HashSet::new();
        let mut stack = vec![start];
        while let Some(s) = stack.pop() {
            let Some(obj) = plain_object(s) else {
                continue;
            };
            if !seen.insert(std::ptr::from_ref(s) as usize) {
                continue;
            }
            if let Some(r) = obj.get("$ref") {
                let target = definition(root, r, strict)?;
                if plain_object(target).is_some()
                    && !walked.contains(&(std::ptr::from_ref(target) as usize))
                {
                    walk(target, 0, strict, walked)?;
                }
                stack.push(target);
            }
            let _ = for_each_child(obj, false, &mut |child| {
                stack.push(child);
                Ok(())
            });
        }
        Ok(())
    }

    let mut walked = HashSet::new();
    walk(root, 0, strict, &mut walked)?;
    refs(root, root, strict, &mut walked)
}

fn compile_prompt_tools_inner(tools: &Value) -> Result<Value, SchemaErr> {
    let empty = Value::Array(Vec::new());
    let tools_ref = if js::is_undefined(tools) {
        &empty
    } else {
        tools
    };
    let Some(items) = tools_ref.as_array() else {
        return Err(SchemaErr::decl("Tools must be an array"));
    };
    if items.len() > LIMIT_TOOLS {
        return Err(SchemaErr::new(
            "TOOL_SIZE_LIMIT",
            "TOOL_SIZE_LIMIT",
            400,
            Some("tools.count"),
        ));
    }
    check_tree(
        tools_ref,
        LIMIT_DEPTH * 3 + 4,
        LIMIT_DECLARATION_NODES,
        LIMIT_DECLARATION_BYTES,
    )?;
    let bytes = js_json_byte_len(tools_ref)
        .map_err(|()| SchemaErr::decl("Tools are not JSON serializable"))?;
    if bytes > LIMIT_DECLARATION_BYTES {
        return Err(SchemaErr::new(
            "TOOL_SIZE_LIMIT",
            "TOOL_SIZE_LIMIT",
            400,
            Some("tools.bytes"),
        ));
    }

    let mut seen_names = HashSet::with_capacity(items.len());
    let mut entries = Vec::with_capacity(items.len());
    for tool in items {
        let Some(to) = plain_object(tool)
            .filter(|t| t.get("type").and_then(Value::as_str) == Some("function"))
        else {
            return Err(SchemaErr::new(
                "UNSUPPORTED_TOOL_TYPE",
                "UNSUPPORTED_TOOL_TYPE",
                400,
                None,
            ));
        };
        if let Some(bad) = to.keys().find(|k| !in_list("type,function", k)) {
            return Err(SchemaErr::decl(format!("Unexpected tool key {bad}")));
        }
        let Some(fn_obj) = to.get("function").and_then(plain_object) else {
            return Err(SchemaErr::decl("Invalid function declaration"));
        };
        if let Some(bad) = fn_obj
            .keys()
            .find(|k| !in_list("name,description,parameters,strict", k))
        {
            return Err(SchemaErr::decl(format!("Unexpected function key {bad}")));
        }
        let Some(name) = fn_obj
            .get("name")
            .and_then(Value::as_str)
            .filter(|n| is_safe_ident(n, false))
        else {
            return Err(SchemaErr::decl("Invalid function name"));
        };
        if !seen_names.insert(name.to_string()) {
            return Err(SchemaErr::decl("Duplicate function name"));
        }
        if fn_obj.get("description").is_some_and(|d| !d.is_string()) {
            return Err(SchemaErr::decl("Invalid description"));
        }
        if fn_obj.get("strict").is_some_and(|s| !s.is_boolean()) {
            return Err(SchemaErr::decl("Invalid strict hint"));
        }
        let params = fn_obj
            .get("parameters")
            .cloned()
            .unwrap_or_else(|| serde_json::json!({ "type": "object" }));
        check_tree(&params, LIMIT_DEPTH * 3 + 4, LIMIT_NODES, LIMIT_BYTES)?;
        check_schema(&params, false)?;
        entries.push(
            serde_json::json!([name, { "name": name, "parameters": escape_output(&params) }]),
        );
    }
    Ok(serde_json::json!({ "$map": entries }))
}

/// Port of `compilePromptTools` (`src/prompt-tool-schema.mjs:247`).
///
/// Validates `function` tool declarations and returns a `$map` marker from each tool
/// name to `{ name, parameters }`. JS `undefined` compiles as an empty array.
///
/// # Errors
///
/// Returns the JS error message when `tools` is not an array, exceeds a `LIMIT_*`
/// budget, or holds an invalid declaration or unsupported parameter schema.
pub fn compile_prompt_tools(tools: &Value) -> Result<Value, String> {
    compile_prompt_tools_inner(tools).map_err(SchemaErr::into_js)
}

fn compile_output_schema_inner(schema: &Value) -> Result<Value, SchemaErr> {
    if plain_object(schema).is_none() {
        return Err(SchemaErr::new(
            "INVALID_RESPONSE_FORMAT",
            "Output schema must be a plain JSON object",
            400,
            None,
        ));
    }
    check_tree(schema, LIMIT_DEPTH * 3 + 4, LIMIT_NODES, LIMIT_BYTES).map_err(map_output_error)?;
    let bytes = js_json_byte_len(schema).map_err(|()| {
        SchemaErr::new(
            "INVALID_RESPONSE_FORMAT",
            "Output schema is not JSON serializable",
            400,
            None,
        )
    })?;
    if bytes > LIMIT_BYTES {
        return Err(SchemaErr::new(
            "OUTPUT_SCHEMA_SIZE_LIMIT",
            "Output schema exceeds 256 KiB budget",
            400,
            None,
        ));
    }
    check_schema(schema, true).map_err(|e| {
        let code = if e.code == "TOOL_SIZE_LIMIT" {
            "OUTPUT_SCHEMA_SIZE_LIMIT"
        } else {
            "UNSUPPORTED_OUTPUT_SCHEMA"
        };
        let msg = if e.message.is_empty() {
            "Unsupported output schema".into()
        } else {
            e.message
        };
        SchemaErr::new(code, msg, 400, None)
    })?;
    Ok(escape_output(schema))
}

/// Port of `compileOutputSchema` (`src/prompt-tool-schema.mjs:294`).
///
/// Checks a structured-output schema against the strict keyword subset and returns it
/// with plain objects that look like JS value markers escaped.
///
/// # Errors
///
/// Returns the JS error message when `schema` is not a plain object, exceeds a size
/// budget, or uses an unsupported keyword, type or reference.
pub fn compile_output_schema(schema: &Value) -> Result<Value, String> {
    compile_output_schema_inner(schema).map_err(SchemaErr::into_js)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use validation::is_exact_multiple_of;

    #[test]
    fn compiles_tools_and_validates_arguments() {
        let tools = compile_prompt_tools(&json!([
            {"type": "function", "function": {"name": "hello", "parameters": {"type": "object", "properties": {"x": {"type": "integer"}}, "required": ["x"]}}},
            {"type": "function", "function": {"name": "bare", "strict": true}}
        ])).unwrap();
        assert_eq!(tools["$map"].as_array().unwrap().len(), 2);
        let schema = &tools["$map"][0][1]["parameters"];
        assert_eq!(
            validate_prompt_tool_arguments(&json!({"x": 7}), schema).unwrap(),
            json!(true)
        );
        assert!(validate_prompt_tool_arguments(&json!({"x": "no"}), schema).is_err());
    }

    #[test]
    fn validates_exact_decimal_multiple_of_and_strict_output() {
        assert!(is_exact_multiple_of(0.3, 0.1));
        assert!(!is_exact_multiple_of(0.35, 0.1));
        assert!(is_exact_multiple_of(1e21, 1e-7));
        assert!(is_exact_multiple_of(1.5e-7, 5e-8));
        assert!(!is_exact_multiple_of(1.5e-7, 4e-8));
        let schema = compile_output_schema(&json!({
            "type": "object", "properties": {"v": {"type": "number", "multipleOf": 0.1}},
            "required": ["v"], "additionalProperties": false
        }))
        .unwrap();
        assert_eq!(
            validate_output_value(&json!({"v": 0.3}), &schema).unwrap(),
            json!(true)
        );
        assert!(validate_output_value(&json!({"v": 0.35}), &schema).is_err());
        let err =
            compile_output_schema_inner(&json!({"type": "string", "pattern": "^a+$"})).unwrap_err();
        assert_eq!(err.code, "UNSUPPORTED_OUTPUT_SCHEMA");
        assert_eq!(err.status, 400);
    }

    #[test]
    fn handles_review_edge_cases_work_markers_order_and_byte_budget() {
        let big = Value::Array(vec![json!(1); 1000]);
        let schema = json!({"$defs": {"big": {"const": big}}, "allOf": vec![json!({"$ref": "#/$defs/big"}); 70]});
        assert!(validate_prompt_tool_arguments(&big, &schema).is_err());
        let order_err =
            compile_output_schema(&json!({"additionalProperties": 123, "$defs": 123})).unwrap_err();
        assert_eq!(order_err, "Invalid additionalProperties");
        let mut seen = json!({"$map": []});
        let stripped =
            strip_schema_annotations(json!({"title": "T", "$num": "NaN"}), &mut seen).unwrap();
        assert_eq!(stripped, json!({"$object": {"$num": "NaN"}}));
        assert_eq!(js_json_byte_len(&json!({"$num": "-0"})).unwrap(), 1);
        assert_eq!(js_json_byte_len(&json!(1e20)).unwrap(), 21);
    }

    #[test]
    fn resolves_local_references_through_nested_keywords() {
        let defs = json!({
            "obj": {"type": "object", "properties": {"x": {"type": "string"}}},
            "tuple": {"type": "array", "items": [{"type": "integer"}, {"type": "boolean"}]},
            "alt": {"anyOf": [{"type": "null"}, {"type": "number"}]},
            "list": {"type": "array", "items": {"type": "string"}}
        });
        let schema = json!({"$defs": defs, "type": "object", "properties": {
            "a": {"$ref": "#/$defs/obj/properties/x"},
            "b": {"$ref": "#/$defs/tuple/items/1"},
            "c": {"$ref": "#/$defs/alt/anyOf/1"},
            "d": {"$ref": "#/$defs/list/items"}
        }});
        let check = |v: Value| validate_prompt_tool_arguments(&v, &schema);
        assert!(check(json!({"a": "s", "b": true, "c": 1.5, "d": "t"})).is_ok());
        for bad in [
            json!({"a": 1}),
            json!({"b": 1}),
            json!({"c": "x"}),
            json!({"d": 1}),
        ] {
            assert!(check(bad.clone()).is_err(), "{bad}");
        }
        let resolve = |r: &str| {
            let s = json!({"$defs": defs, "properties": {"z": {"$ref": r}}});
            validate_prompt_tool_arguments(&json!({}), &s).unwrap_err()
        };
        for r in [
            "#/$defs",
            "#/$defs/missing",
            "#/$defs/tuple/items/01",
            "#/$defs/tuple/items/2",
            "#/properties/a",
        ] {
            assert_eq!(resolve(r), "Unknown local reference", "{r}");
        }
        assert_eq!(resolve("#/$defs/obj/type"), "Invalid reference target");
        assert_eq!(
            resolve("other#/$defs/obj"),
            "External references are unsupported"
        );
    }

    #[test]
    fn strip_records_seen_entries_parent_first() {
        let a = json!({"title": "A", "type": "string"});
        let item = json!({"title": "I"});
        let b = json!({"items": item});
        let root = json!({"title": "root", "properties": {"a": a, "b": b}});
        let mut seen = json!({"$map": []});
        let out = strip_schema_annotations(root.clone(), &mut seen).unwrap();
        let (a_out, b_out) = (json!({"type": "string"}), json!({"items": {}}));
        assert_eq!(out, json!({"properties": {"a": a_out, "b": b_out}}));
        assert_eq!(
            seen,
            json!({"$map": [[root, out], [a, a_out], [b, b_out], [item, {}]]})
        );
    }
}

//! Rust port of `src/openai-usage.mjs`.

#![forbid(unsafe_code)]

use serde_json::{Map, Value};

use crate::js;

/// Prompt or output characters counted as one estimated token.
pub const CHARS_PER_TOKEN: f64 = 3.5;
/// Estimated prompt tokens charged for each image.
pub const TOKENS_PER_IMAGE: f64 = 258.0;

fn plain_object(v: &Value) -> Option<&Map<String, Value>> {
    const M: &str = "$undefined,$utf16,$num,$bigint,$date,$regexp,$bytes,$buffer,$map,$set";
    let o = v.as_object()?;
    if o.len() == 1
        && let Some(inner) = o.get("$object").and_then(Value::as_object)
    {
        return Some(inner);
    }
    let marker = o.len() == 1
        && o.keys()
            .next()
            .is_some_and(|k| M.split(',').any(|m| m == k));
    (!marker).then_some(o)
}

fn utf16_len(v: &Value) -> Option<usize> {
    match v {
        Value::String(s) => Some(s.encode_utf16().count()),
        _ => js::string_units(v).map(|u| u.len()),
    }
}

fn scan_parts(parts: Option<&Value>, count: &mut usize, chars: &mut usize) {
    let Some(items) = parts.and_then(Value::as_array) else {
        return;
    };
    for part in items {
        let Some(o) = plain_object(part) else {
            continue;
        };
        let len = match o.get("type").and_then(Value::as_str) {
            Some("image_url") => o
                .get("image_url")
                .and_then(plain_object)
                .and_then(|i| i.get("url"))
                .and_then(utf16_len),
            Some("input_image") => o.get("image_url").and_then(utf16_len),
            _ => None,
        };
        if let Some(n) = len {
            *count += 1;
            *chars += n;
        }
    }
}

/// Port of `measurePromptImagePayload` (`src/openai-usage.mjs:13`).
///
/// Counts image parts in Chat Completions `messages` and Responses `input`, and returns
/// `{ imageCount, imageUrlChars }` with URL lengths in UTF-16 code units.
///
/// # Errors
///
/// Never returns an error; the `Result` keeps the binding's uniform signature.
pub fn measure_prompt_image_payload(body: &Value) -> Result<Value, String> {
    let (mut count, mut chars) = (0, 0);
    if let Some(o) = plain_object(body) {
        if let Some(msgs) = o.get("messages").and_then(Value::as_array) {
            for msg in msgs {
                let c = plain_object(msg).and_then(|m| m.get("content"));
                scan_parts(c, &mut count, &mut chars);
            }
        }
        if let Some(input) = o.get("input").and_then(Value::as_array) {
            for item in input {
                let Some(io) = plain_object(item) else {
                    continue;
                };
                if io.get("type").and_then(Value::as_str) == Some("input_image")
                    && let Some(n) = io.get("image_url").and_then(utf16_len)
                {
                    count += 1;
                    chars += n;
                } else {
                    scan_parts(io.get("content"), &mut count, &mut chars);
                    scan_parts(io.get("output"), &mut count, &mut chars);
                }
            }
        }
    }
    Ok(serde_json::json!({ "imageCount": count, "imageUrlChars": chars }))
}

fn num_field(obj: Option<&Map<String, Value>>, key: &str) -> f64 {
    match obj.and_then(|m| m.get(key)) {
        None => 0.0,
        Some(v) if js::is_undefined(v) => 0.0,
        Some(v) => js::as_number(v).unwrap_or(f64::NAN),
    }
}

fn pos_finite(v: f64) -> f64 {
    if v.is_finite() && v > 0.0 { v } else { 0.0 }
}

/// Port of `estimateUsage` (`src/openai-usage.mjs:46`).
///
/// Estimates Chat Completions token usage from character, image and output counts,
/// treating missing, invalid or negative counts as zero, and marks it `estimated`.
///
/// # Errors
///
/// Returns the JS `TypeError` message when the argument is JSON `null`.
pub fn estimate_usage(arg0: &Value) -> Result<Value, String> {
    if arg0.is_null() {
        return Err("TypeError: Cannot read properties of null (reading 'promptChars')".into());
    }
    let obj = plain_object(arg0);
    let safe_prompt = pos_finite(num_field(obj, "promptChars"));
    let imgs = num_field(obj, "imageCount");
    let safe_images = if imgs.is_finite() && imgs.fract() == 0.0 && imgs > 0.0 {
        imgs
    } else {
        0.0
    };
    let safe_output = pos_finite(num_field(obj, "outputBytes"));
    let safe_cached = pos_finite(num_field(obj, "cachedPromptChars"));

    let prompt = (safe_prompt / CHARS_PER_TOKEN).ceil() + safe_images * TOKENS_PER_IMAGE;
    let completion = (safe_output / CHARS_PER_TOKEN).ceil();
    let cached = if safe_cached > 0.0 {
        prompt.min((safe_cached / CHARS_PER_TOKEN).floor())
    } else {
        0.0
    };

    let mut out = Map::new();
    out.insert("prompt_tokens".into(), js::number(prompt));
    out.insert("completion_tokens".into(), js::number(completion));
    out.insert("total_tokens".into(), js::number(prompt + completion));
    if cached > 0.0 {
        let d = serde_json::json!({ "cached_tokens": js::number(cached) });
        out.insert("prompt_tokens_details".into(), d);
    }
    out.insert("estimated".into(), Value::Bool(true));
    Ok(Value::Object(out))
}

fn is_nullish(v: &Value) -> bool {
    v.is_null() || js::is_undefined(v)
}

fn is_truthy(v: &Value) -> bool {
    match v {
        Value::Null => false,
        Value::Bool(b) => *b,
        Value::String(s) => !s.is_empty(),
        Value::Number(n) => n.as_f64().is_some_and(|x| x != 0.0 && !x.is_nan()),
        Value::Array(_) => true,
        Value::Object(o) => {
            !js::is_undefined(v)
                && js::as_number(v).is_none_or(|x| x != 0.0 && !x.is_nan())
                && js::string_units(v).is_none_or(|u| !u.is_empty())
                && !(o.len() == 1 && o.get("$bigint").and_then(Value::as_str) == Some("0"))
        }
    }
}

fn spread_object(v: &Value) -> Value {
    if let Some(o) = plain_object(v) {
        return Value::Object(o.clone());
    }
    let mut map = Map::new();
    let bytes = v
        .as_object()
        .filter(|o| o.len() == 1)
        .and_then(|o| o.get("$bytes").or_else(|| o.get("$buffer")))
        .and_then(Value::as_array);
    if let Some(items) = v.as_array().or(bytes) {
        for (i, x) in items.iter().enumerate() {
            map.insert(i.to_string(), x.clone());
        }
    } else if let Some(units) = js::string_units(v) {
        for (i, u) in units.into_iter().enumerate() {
            map.insert(i.to_string(), js::utf16_string(&[u]));
        }
    }
    Value::Object(map)
}

fn prop(obj: Option<&Map<String, Value>>, key: &str) -> Value {
    obj.and_then(|m| m.get(key))
        .cloned()
        .unwrap_or_else(js::undefined)
}

fn coalesce(obj: Option<&Map<String, Value>>, a: &str, b: &str) -> Value {
    let v = prop(obj, a);
    if is_nullish(&v) { prop(obj, b) } else { v }
}

/// Port of `toResponsesUsage` (`src/openai-usage.mjs:63`).
///
/// Converts a Chat Completions usage object to the Responses usage shape. JSON `null`
/// and JS `undefined` map to JSON `null`.
///
/// # Errors
///
/// Never returns an error; the `Result` keeps the binding's uniform signature.
pub fn to_responses_usage(usage: &Value) -> Result<Value, String> {
    if is_nullish(usage) {
        return Ok(Value::Null);
    }
    let obj = plain_object(usage);
    let in_det = prop(obj, "input_tokens_details");
    let input_details = if is_nullish(&in_det) {
        let p = prop(obj, "prompt_tokens_details");
        if is_truthy(&p) {
            spread_object(&p)
        } else {
            Value::Null
        }
    } else {
        in_det
    };
    let out_det = prop(obj, "output_tokens_details");

    let mut out = Map::new();
    out.insert(
        "input_tokens".into(),
        coalesce(obj, "input_tokens", "prompt_tokens"),
    );
    out.insert(
        "output_tokens".into(),
        coalesce(obj, "output_tokens", "completion_tokens"),
    );
    out.insert("total_tokens".into(), prop(obj, "total_tokens"));
    if obj.and_then(|m| m.get("estimated")) == Some(&Value::Bool(true)) {
        out.insert("estimated".into(), Value::Bool(true));
    }
    if !is_nullish(&input_details) {
        out.insert("input_tokens_details".into(), input_details);
    }
    if !is_nullish(&out_det) {
        out.insert("output_tokens_details".into(), out_det);
    }
    Ok(Value::Object(out))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn usage_ports_match_contract() {
        let img = measure_prompt_image_payload(&json!({
            "messages": [{"content": [{"type": "image_url", "image_url": {"url": "https://x/😀"}}, {"type": "input_image", "image_url": "abc"}]}],
            "input": [{"type": "input_image", "image_url": "1234"}, {"output": [{"type": "input_image", "image_url": "56"}]}]
        }))
        .unwrap();
        assert_eq!(img, json!({"imageCount": 4, "imageUrlChars": 21}));
        let est = estimate_usage(&json!({"promptChars": 100, "imageCount": 2, "outputBytes": 35, "cachedPromptChars": 99999})).unwrap();
        assert_eq!(est["prompt_tokens"], json!(545));
        assert_eq!(est["prompt_tokens_details"]["cached_tokens"], json!(545));
        let err = estimate_usage(&Value::Null).unwrap_err();
        assert!(err.starts_with("TypeError:"));
        let undef = estimate_usage(&js::undefined()).unwrap();
        assert_eq!(undef["total_tokens"], json!(0));
        assert_eq!(to_responses_usage(&Value::Null).unwrap(), Value::Null);
        assert_eq!(to_responses_usage(&js::undefined()).unwrap(), Value::Null);
        let r = to_responses_usage(&json!({"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15, "prompt_tokens_details": {"cached_tokens": 4}, "estimated": true})).unwrap();
        assert_eq!(r["input_tokens"], json!(10));
        assert_eq!(r["input_tokens_details"]["cached_tokens"], json!(4));
        assert_eq!(r["estimated"], json!(true));
        let b =
            to_responses_usage(&json!({"prompt_tokens_details": {"$bytes": [10, 20]}})).unwrap();
        assert_eq!(b["input_tokens_details"], json!({"0": 10, "1": 20}));
        let p =
            to_responses_usage(&json!({"prompt_tokens_details": {"$num|$bigint": 42}})).unwrap();
        assert_eq!(p["input_tokens_details"], json!({"$num|$bigint": 42}));
    }
}

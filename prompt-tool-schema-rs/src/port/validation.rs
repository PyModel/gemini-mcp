use super::{
    HashSet, LIMIT_BYTES, LIMIT_DEPTH, LIMIT_NODES, LIMIT_WORK, SchemaErr, Value, as_safe_int,
    check_schema, check_tree, definition, js, map_output_error, plain_object, schema_type,
    utf16_len,
};
use num_bigint::BigUint;

fn parse_finite_decimal(num: f64) -> Option<(BigUint, i64)> {
    if num == 0.0 {
        return Some((BigUint::from(0u32), 0));
    }
    let raw = js::number_to_string(num.abs());
    let (m, exp) = match raw.split_once('e') {
        Some((m, e)) => (m, e.parse::<i64>().unwrap_or(0)),
        None => (raw.as_str(), 0),
    };
    let (digits, frac) = match m.split_once('.') {
        Some((int, frac)) => (format!("{int}{frac}"), i64::try_from(frac.len()).ok()?),
        None => (m.to_string(), 0),
    };
    Some((
        BigUint::parse_bytes(digits.as_bytes(), 10).unwrap_or_default(),
        exp - frac,
    ))
}

pub(super) fn is_exact_multiple_of(value: f64, multiple: f64) -> bool {
    if value == 0.0 {
        return true;
    }
    if !value.is_finite() || !multiple.is_finite() || multiple <= 0.0 {
        return false;
    }
    let (Some((vc, ve)), Some((mc, me))) =
        (parse_finite_decimal(value), parse_finite_decimal(multiple))
    else {
        return false;
    };
    // Exponent gaps beyond 1000 are rejected rather than scaled.
    let Some(diff) = u32::try_from(ve.abs_diff(me)).ok().filter(|d| *d <= 1000) else {
        return false;
    };
    let scale = BigUint::from(10u32).pow(diff);
    let (vs, ms) = if ve > me {
        (vc * &scale, mc)
    } else {
        (vc, mc * &scale)
    };
    let zero = BigUint::from(0u32);
    ms != zero && (vs % ms) == zero
}

/// Converts a length for comparison with a schema bound from `as_safe_int`.
/// Saturation keeps the comparison exact because such bounds are below 2^53.
fn bound_len(len: usize) -> i64 {
    i64::try_from(len).unwrap_or(i64::MAX)
}

struct Validator<'a> {
    root: &'a Value,
    work: i64,
    exhausted: bool,
    code: &'static str,
    msg: &'static str,
    strict: bool,
}

impl<'a> Validator<'a> {
    fn mismatch(&self) -> SchemaErr {
        SchemaErr::new(self.code, self.msg, 502, None)
    }

    fn take(&mut self, n: i64) -> Result<(), SchemaErr> {
        self.work -= n;
        if self.work < 0 {
            self.exhausted = true;
            return Err(self.mismatch());
        }
        Ok(())
    }

    /// Charges one work unit per started block of 64 UTF-16 code units.
    fn take_units(&mut self, units: usize) -> Result<(), SchemaErr> {
        if let Ok(n) = i64::try_from(units.div_ceil(64)) {
            self.take(n)
        } else {
            self.exhausted = true;
            Err(self.mismatch())
        }
    }

    fn equal(&mut self, a: &Value, b: &Value) -> Result<bool, SchemaErr> {
        self.take(1)?;
        if let (Some(al), Some(bl)) = (utf16_len(a), utf16_len(b)) {
            self.take_units(al + bl)?;
            return Ok(a == b);
        }
        if let (Some(an), Some(bn)) = (js::as_number(a), js::as_number(b)) {
            #[expect(
                clippy::float_cmp,
                reason = "JS `===` compares numbers exactly: NaN is unequal and -0 equals 0"
            )]
            return Ok(an == bn);
        }
        match (a, b) {
            (Value::Null, Value::Null) => Ok(true),
            (Value::Bool(x), Value::Bool(y)) => Ok(x == y),
            (Value::Array(aa), Value::Array(bb)) if aa.len() == bb.len() => {
                for (x, y) in aa.iter().zip(bb) {
                    if !self.equal(x, y)? {
                        return Ok(false);
                    }
                }
                Ok(true)
            }
            (Value::Object(_), Value::Object(_)) => {
                let (Some(ao), Some(bo)) = (plain_object(a), plain_object(b)) else {
                    return Ok(false);
                };
                if ao.len() != bo.len() {
                    return Ok(false);
                }
                for (k, av) in ao {
                    let Some(bv) = bo.get(k) else {
                        return Ok(false);
                    };
                    if !self.equal(av, bv)? {
                        return Ok(false);
                    }
                }
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    fn canonical(&mut self, v: &Value) -> Result<String, SchemaErr> {
        self.take(1)?;
        if let Some(len) = utf16_len(v) {
            self.take_units(len)?;
            return serde_json::to_string(v).map_err(|_| self.mismatch());
        }
        if let Some(n) = js::as_number(v) {
            return Ok(if n.is_finite() {
                js::number_to_string(n)
            } else {
                "null".into()
            });
        }
        if let Some(arr) = v.as_array() {
            let parts = arr
                .iter()
                .map(|i| self.canonical(i))
                .collect::<Result<Vec<_>, _>>()?;
            return Ok(format!("[{}]", parts.join(",")));
        }
        if let Some(obj) = plain_object(v) {
            let mut keys: Vec<&String> = obj.keys().collect();
            keys.sort_by(|a, b| a.encode_utf16().cmp(b.encode_utf16()));
            let mut parts = Vec::with_capacity(keys.len());
            for k in keys {
                let ks = serde_json::to_string(k).map_err(|_| self.mismatch())?;
                parts.push(format!("{ks}:{}", self.canonical(&obj[k])?));
            }
            return Ok(format!("{{{}}}", parts.join(",")));
        }
        serde_json::to_string(v).map_err(|_| self.mismatch())
    }

    fn visit(&mut self, v: &Value, s: &'a Value, depth: usize) -> Result<(), SchemaErr> {
        self.take(1)?;
        if depth > LIMIT_DEPTH {
            self.exhausted = true;
            return Err(self.mismatch());
        }
        if s == &Value::Bool(true) {
            return Ok(());
        }
        let Some(so) = plain_object(s) else {
            return Err(self.mismatch());
        };
        if v.is_null() && so.get("nullable") == Some(&Value::Bool(true)) {
            return Ok(());
        }
        if let Some(r) = so.get("$ref") {
            let target = definition(self.root, r, self.strict)?;
            self.visit(v, target, depth + 1)?;
        }
        if let Some(c) = so.get("const")
            && !self.equal(v, c)?
        {
            return Err(self.mismatch());
        }
        if let Some(en) = so.get("enum").and_then(Value::as_array) {
            let mut ok = false;
            for x in en {
                if self.equal(v, x)? {
                    ok = true;
                    break;
                }
            }
            if !ok {
                return Err(self.mismatch());
            }
        }
        if let Some(all) = so.get("allOf").and_then(Value::as_array) {
            for x in all {
                self.visit(v, x, depth + 1)?;
            }
        }
        if let Some(not_s) = so.get("not") {
            let matched = match self.visit(v, not_s, depth + 1) {
                Ok(()) => true,
                Err(e) if e.code == self.code && !self.exhausted => false,
                Err(e) => return Err(e),
            };
            if matched {
                return Err(self.mismatch());
            }
        }
        for k in ["anyOf", "oneOf"] {
            if let Some(branches) = so.get(k).and_then(Value::as_array) {
                let mut n = 0usize;
                for x in branches {
                    match self.visit(v, x, depth + 1) {
                        Ok(()) => {
                            n += 1;
                            if k == "anyOf" {
                                break;
                            }
                        }
                        Err(e) if e.code == self.code && !self.exhausted => {}
                        Err(e) => return Err(e),
                    }
                }
                if (k == "anyOf" && n < 1) || (k == "oneOf" && n != 1) {
                    return Err(self.mismatch());
                }
            }
        }
        let mut ts = schema_type(so)?;
        if ts.is_none()
            && !self.strict
            && [
                "properties",
                "required",
                "additionalProperties",
                "patternProperties",
            ]
            .iter()
            .any(|k| so.contains_key(*k))
        {
            ts = Some(vec!["object"]);
        }
        if let Some(types) = ts {
            let ok = types.iter().any(|&t| match t {
                "null" => v.is_null(),
                "boolean" => v.is_boolean(),
                "string" => v.is_string(),
                "number" => js::as_number(v).is_some_and(f64::is_finite),
                "integer" => as_safe_int(v).is_some(),
                "array" => v.is_array(),
                "object" => plain_object(v).is_some(),
                _ => false,
            });
            if !ok {
                return Err(self.mismatch());
            }
        }
        if let Some(sv) = v.as_str() {
            let n = bound_len(sv.chars().count());
            if so
                .get("minLength")
                .and_then(as_safe_int)
                .is_some_and(|m| n < m)
                || so
                    .get("maxLength")
                    .and_then(as_safe_int)
                    .is_some_and(|m| n > m)
            {
                return Err(self.mismatch());
            }
        }
        if let Some(num) = js::as_number(v)
            && (so
                .get("minimum")
                .and_then(js::as_number)
                .is_some_and(|m| num < m)
                || so
                    .get("maximum")
                    .and_then(js::as_number)
                    .is_some_and(|m| num > m)
                || so
                    .get("exclusiveMinimum")
                    .and_then(js::as_number)
                    .is_some_and(|m| num <= m)
                || so
                    .get("exclusiveMaximum")
                    .and_then(js::as_number)
                    .is_some_and(|m| num >= m)
                || so
                    .get("multipleOf")
                    .and_then(js::as_number)
                    .is_some_and(|m| !is_exact_multiple_of(num, m)))
        {
            return Err(self.mismatch());
        }
        if let Some(arr) = v.as_array() {
            let len = bound_len(arr.len());
            if so
                .get("minItems")
                .and_then(as_safe_int)
                .is_some_and(|m| len < m)
                || so
                    .get("maxItems")
                    .and_then(as_safe_int)
                    .is_some_and(|m| len > m)
            {
                return Err(self.mismatch());
            }
            if so.get("uniqueItems") == Some(&Value::Bool(true)) {
                let mut seen = HashSet::with_capacity(arr.len());
                for item in arr {
                    seen.insert(self.canonical(item)?);
                }
                if seen.len() != arr.len() {
                    return Err(self.mismatch());
                }
            }
            let prefix = so
                .get("prefixItems")
                .and_then(Value::as_array)
                .or_else(|| so.get("items").and_then(Value::as_array));
            let prefix_len = prefix.map_or(0, Vec::len);
            if let Some(pref) = prefix {
                for (item, ps) in arr.iter().zip(pref) {
                    self.visit(item, ps, depth + 1)?;
                }
            }
            let rest = if so.get("items").is_some_and(Value::is_array) {
                so.get("additionalItems")
            } else {
                so.get("items")
            };
            if let Some(rs) = rest {
                for item in arr.iter().skip(prefix_len) {
                    self.visit(item, rs, depth + 1)?;
                }
            }
        }
        if let Some(vo) = plain_object(v) {
            let len = bound_len(vo.len());
            if so
                .get("minProperties")
                .and_then(as_safe_int)
                .is_some_and(|m| len < m)
                || so
                    .get("maxProperties")
                    .and_then(as_safe_int)
                    .is_some_and(|m| len > m)
            {
                return Err(self.mismatch());
            }
            if let Some(req) = so.get("required").and_then(Value::as_array) {
                for r in req {
                    if r.as_str().is_none_or(|rk| !vo.contains_key(rk)) {
                        return Err(self.mismatch());
                    }
                }
            }
            for (k, x) in vo {
                let mut covered = false;
                if let Some(ps) = so
                    .get("properties")
                    .and_then(plain_object)
                    .and_then(|p| p.get(k))
                {
                    self.visit(x, ps, depth + 1)?;
                    covered = true;
                }
                if let Some(pp) = so.get("patternProperties").and_then(plain_object) {
                    for (p, ps) in pp {
                        if p == "^(.*)$" || p == "^.*$" {
                            self.visit(x, ps, depth + 1)?;
                            covered = true;
                        }
                    }
                }
                if !covered && let Some(ap) = so.get("additionalProperties") {
                    self.visit(x, ap, depth + 1)?;
                }
            }
        }
        Ok(())
    }
}

fn validate_against(
    value: &Value,
    schema: &Value,
    code: &'static str,
    msg: &'static str,
    strict: bool,
) -> Result<Value, SchemaErr> {
    if check_tree(value, LIMIT_DEPTH, LIMIT_NODES, LIMIT_BYTES).is_err() {
        return Err(SchemaErr::new(code, msg, 502, None));
    }
    let mut v = Validator {
        root: schema,
        work: LIMIT_WORK,
        exhausted: false,
        code,
        msg,
        strict,
    };
    v.visit(value, schema, 0)?;
    Ok(Value::Bool(true))
}

/// Port of `validatePromptToolArguments` (`src/prompt-tool-schema.mjs:401`).
///
/// Checks tool-call arguments against a compiled parameter schema and returns JSON `true`.
///
/// # Errors
///
/// Returns the JS error message when `schema` exceeds a size budget or is unsupported,
/// or `Tool arguments do not match schema` when `value` fails it or the work budget runs out.
pub fn validate_prompt_tool_arguments(value: &Value, schema: &Value) -> Result<Value, String> {
    check_tree(schema, LIMIT_DEPTH * 3 + 4, LIMIT_NODES, LIMIT_BYTES)
        .map_err(SchemaErr::into_js)?;
    check_schema(schema, false).map_err(SchemaErr::into_js)?;
    validate_against(
        value,
        schema,
        "TOOL_ARGUMENT_SCHEMA_MISMATCH",
        "Tool arguments do not match schema",
        false,
    )
    .map_err(SchemaErr::into_js)
}

/// Port of `validateOutputValue` (`src/prompt-tool-schema.mjs:410`).
///
/// Checks a structured-output value against a compiled output schema and returns JSON `true`.
///
/// # Errors
///
/// Returns the JS error message when `schema` exceeds a size budget or is unsupported, or
/// `Structured output does not match schema` when `value` fails it or the work budget runs out.
pub fn validate_output_value(value: &Value, schema: &Value) -> Result<Value, String> {
    check_tree(schema, LIMIT_DEPTH * 3 + 4, LIMIT_NODES, LIMIT_BYTES)
        .and_then(|()| check_schema(schema, true))
        .map_err(|e| map_output_error(e).into_js())?;
    validate_against(
        value,
        schema,
        "STRUCTURED_OUTPUT_SCHEMA_MISMATCH",
        "Structured output does not match schema",
        true,
    )
    .map_err(SchemaErr::into_js)
}

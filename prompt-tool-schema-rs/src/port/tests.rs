use super::*;
use serde_json::json;
use validation::is_exact_multiple_of;

#[test]
fn compiles_tools_and_validates_arguments() {
    let tools = compile_prompt_tools(&json!([
        {"type": "function", "function": {"name": "hello", "parameters": {"type": "object", "properties": {"x": {"type": "integer"}}, "required": ["x"]}}},
        {"type": "function", "function": {"name": "bare", "strict": true}}
    ]))
    .unwrap();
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

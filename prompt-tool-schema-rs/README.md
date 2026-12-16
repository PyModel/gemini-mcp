# prompt-tool-schema-rs

Pure Rust JSON Schema annotation stripping, prompt-tool compilation, and strict argument/output validation crate for `gemini-gateway`.

## Functions

- `strip_schema_annotations` — strips non-semantic JSON Schema metadata keywords before compilation.
- `compile_prompt_tools` — validates declared tool schemas under bounded size, depth, and node caps.
- `compile_output_schema` — validates structured output JSON Schemas.
- `validate_prompt_tool_arguments` — validates model-emitted tool call arguments against declared schemas.
- `validate_output_value` — validates parsed structured output JSON against compiled output schemas.

## Verification

```sh
cargo test -p prompt-tool-schema-rs
cargo clippy -p prompt-tool-schema-rs --all-targets -- -D warnings
```

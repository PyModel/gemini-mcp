# openai-usage-rs

Pure Rust usage estimation and OpenAI Responses usage conversion crate for `gemini-gateway`.

## Functions

- `measure_prompt_image_payload` — counts prompt characters and embedded image attachments.
- `estimate_usage` — computes estimated `prompt_tokens`, `completion_tokens`, and `total_tokens`.
- `to_responses_usage` — converts Chat Completions usage objects to OpenAI Responses usage shape.

## Verification

```sh
cargo test -p openai-usage-rs
cargo clippy -p openai-usage-rs --all-targets -- -D warnings
```

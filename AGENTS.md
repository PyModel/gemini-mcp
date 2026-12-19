# Gemini MCP

This repository builds `gemini-gateway`, a single pure-Rust binary that serves Google Gemini over an OpenAI-compatible API, a Streamable HTTP MCP server at `POST /mcp`, a stdio MCP bridge and an embedded Admin UI. It is a Cargo workspace of three crates: `app/` (the gateway, crate `gemini-gateway`), and two helper libraries ported from JavaScript, `openai-usage-rs/` and `prompt-tool-schema-rs/`. There is no Node.js runtime and no OpenSSL (TLS is `rustls` with `ring`).

## Building and Running

### Setup

Install both minimum toolchains once with rustup. `rust-toolchain.toml` pins Rust 1.100.1 with Clippy and rustfmt.

```sh
rustup toolchain install 1.88.0 1.89.0 --profile minimal
brew install cargo-deny        # or: cargo install --locked cargo-deny@0.22.3
brew install cargo-dist        # optional: preview/regenerate .github/workflows/release.yml
```

### Build Commands

- **Full gate**: `./scripts/check.sh`. CI runs the same script. Run it before you submit a Rust change.
  - **No short timeout**: it runs the workspace three times plus the 1.88 and 1.89 MSRV tests sequentially.
  - The script puts rustup's `cargo` ahead of Homebrew's. Call it from any shell.
  - **Offline**: when `cargo deny` cannot fetch the advisory database and `CI` is unset, the script warns and checks against the cached copy (`--frozen`). In CI a failed fetch fails the gate.
- **Debug build**: `cargo build --workspace --locked`
- **Release binary** (the Dockerfile's build): `cargo build --release --locked --bin gemini-gateway` (or `--profile dist` for stripped `cargo-dist` artifacts). Release and `dist` builds keep overflow checks on.
- **Release workflow (`cargo-dist` + `release-please` + Homebrew tap)**: `.github/workflows/release-please.yml` (`release-please-config.json`, `.release-please-manifest.json`) opens Release PRs on pushes to `main` and creates draft GitHub Releases + tags on merge, minting a token from `pymodel-release-bot` (`vars.RELEASE_BOT_CLIENT_ID` + `secrets.RELEASE_BOT_PRIVATE_KEY`) so Release PRs trigger CI and release tags trigger `release.yml`. When `release.yml` (`Release`) completes, `.github/workflows/homebrew-tap.yml` triggers via `workflow_run` (plus `release: published` / `workflow_dispatch`) and updates `Formula/gemini-gateway.rb` in `PyModel/homebrew-tap` via `pymodel-release-bot` (`scripts/update-homebrew-formula.py`). Edit `dist-workspace.toml` (`create-release = false`), then run `dist generate` and `dist plan`; never hand-edit `.github/workflows/release.yml`.
- **Multi-platform CI**: `.github/workflows/ci.yml` runs `Workspace Gate & MSRV` on `ubuntu-26.04`, native `fmt`/`clippy`/`test` across `ubuntu-26.04`, `macos-26-intel`, and `windows-2025`, and the PowerShell 5.1 & 7 installer suite on `windows-2025`.
- **Run the gateway**: `cargo run --locked --bin gemini-gateway -- <subcommand>`. Run `help` for the list (`init`, `start`, `login`, `mcp`, `setup-clients`, `create-key` and more).

`./scripts/check.sh` runs these checks in order. Each one must pass.

```sh
# file cap: every maintained .rs/.sh/.py/.html/.css/.js file has 1,000 lines or fewer
cargo fmt --all -- --check
cargo build --workspace --locked
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
cargo deny --locked check            # advisories, licenses, duplicate versions, sources (deny.toml)
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --all-features --no-deps --locked
cargo test --workspace --locked      # then --no-default-features, then --all-features
cargo +1.88.0 test --locked -p openai-usage-rs -p prompt-tool-schema-rs
cargo +1.89.0 test --locked -p gemini-gateway   # own target dir
```

### Changes that need a rebuild

- **Admin UI** (`app/assets/admin/`): Rust embeds the files at compile time and joins the JS and CSS fragments for `/admin/app.js` and `/admin/styles.css`. Rebuild after each edit. Keep the fragment order in `app/src/gateway/http/admin_assets.rs`.
- **Docs only** (`README.md`, this file): no build. Run the file-cap check if you added lines.

## Testing

### Running Tests

- **One package**: `cargo test --locked -p gemini-gateway` (or `-p openai-usage-rs`, `-p prompt-tool-schema-rs`)
- **One integration file**: `cargo test --locked -p gemini-gateway --test cli_stdio`
- **One test**: add the name and `-- --exact`. Check that the filter runs exactly one test.

```sh
cargo test --locked -p gemini-gateway --test gateway_integration live_end_to_end_oauth_h2_chat_sse_tools_responses_images_mcp_admin_and_cli -- --exact
cargo test --locked -p gemini-gateway --test edge_regressions --test admission_regressions --test robustness_regressions
```

The live end-to-end test runs the CLI and the HTTP gateway on loopback with mock OAuth, HTTP/2 and image servers.

### Test Organization

**Default: add your test next to the coverage that already exists for the code you change.** Do not create a new file without a reason.

- **Unit behavior**: the `#[cfg(test)] mod tests` at the bottom of the module (`state.rs` keeps its tests in `state/tests.rs`).
- `app/tests/gateway_integration.rs`: CLI subcommands, `StateStore` and `scrypt` compatibility with Node, admin session, CSRF and key lifecycle, embedded UI.
- `app/tests/cli_stdio.rs`: the `gemini-gateway mcp` stdio bridge (framing, IDs, closed stdout).
- `app/tests/edge_regressions.rs`: `tool_choice`, Responses tool round trips, multi-account failover, deadlines, image failure telemetry.
- `app/tests/admission_regressions.rs`: queue admission and expiry, downgrade backoff, SSE write timeouts, `gemini_quota` arguments. It shares the mock upstream helpers in `app/tests/support/mod.rs` with `edge_regressions.rs`.
- `app/tests/robustness_regressions.rs`: gRPC trailers, schema round trips, MCP admission and validation, account patch rollback, OAuth edge cases, telemetry contracts.
- `app/tests/audit_regressions.rs` and `app/tests/hardening_regressions.rs`: regressions for audit findings, named by finding ID (`A-001` and later).
- `app/tests/wave1_adoption.rs` to `wave4_adoption.rs` and `wave4_edge_cases.rs`: the `G-01` to `G-18` gateway features (nonce tool calls, drift recovery, ROBIN thoughts, multimodal upload, Vertex and Anthropic routes, MCP sessions, scoped tokens, `Fail2Ban`).
- `app/tests/daemon_regressions.rs`: `start --daemon` and `stop`. Idempotent starts, append-only logs, stale PID records, racing launchers (serialized by `daemon-start.lock`) and servers that are still booting.
- `app/tests/gateway_hardening_regressions.rs`, `app/tests/media_regressions.rs`, `app/tests/protocol_regressions.rs`, `app/tests/transport_regressions.rs`, and `app/tests/wire_and_filter_regressions.rs`: HTTP hardening, native media generation, multimodal and MCP `2025-11-25` contracts, proxy/Terms RPC diagnostics, and pinned ROBIN wire payload vectors.
- `app/tests/thinking_regressions.rs`: the `@think=` model suffix, `defaultThinkingLevel` and `extendedThinkingEnabled`, asserted on the encoded native thinking level across Chat, Responses, Anthropic, Vertex and MCP.
- `app/tests/path_alias_regressions.rs`: `/openai/v1`, `/claude/v1` and `/gemini/v1beta` prefix aliases, `GET /v1/models/{id}` and the Anthropic-format `/claude/v1/models`.
- `app/tests/session_concurrency_regressions.rs`: the `maxConcurrentPerSession` cap. Subagents share their parent's group, over-cap requests queue or get `429 SESSION_CONCURRENCY_LIMIT`, and other sessions keep a slot.
- `app/tests/tool_json_repair_regressions.rs`: nonce tool-call JSON recovery. Invalid string escapes keep their backslash, several calls in one tag are released, and unrepairable payloads name the problem in the error and the corrective retry.
- `app/tests/key_limit_regressions.rs` and `app/tests/key_scope_regressions.rs`: per-key limits. The first covers derived states, counting, activation, persistence and the key Admin API. The second covers allowed models, filtered model lists, bound accounts and MCP task ownership. Both use the recording upstream and admin harness in `app/tests/key_support/mod.rs`.
- `app/tests/key_usage_regressions.rs`: per-key token usage on every text protocol (streamed and whole), `GATEWAY_TOKEN_PRICES` costs, null cost for unpriced models, persistence and `reset-usage`. Uses `key_support`.
- `app/tests/model_mapping_regressions.rs`: model aliases on every protocol, asserted on the native mode and thinking level the upstream receives; alias validation, per-key alias visibility and persistence. Uses `key_support`.
- `app/tests/upstream_failure_regressions.rs`: canned failure and refusal replies (`UPSTREAM_GENERIC_FAILURE`, `GATEWAY_FAILURE_REPLIES`) across Chat, Responses, Anthropic, Vertex and MCP, streamed hold and release, failover; `GATEWAY_GENERATE_TIMEOUTS` total and per-progress budgets with heartbeat frames. Uses its own scripted mock upstream.
- `app/tests/property_regressions.rs`: `proptest` properties. Parsers of untrusted bytes or model text never panic, and encoders round-trip.
- `openai-usage-rs/tests/js_properties.rs`: `proptest` properties of the JavaScript shim, and the check that both `js.rs` copies are identical.

The integration files are close to the 1,000-line cap. When one would go over, split it by area (for example, `mcp_regressions.rs`). Do not cut coverage to fit.

### Writing Tests

- **Fail first**: reproduce a bug with a failing test. Show that it fails or panics before the fix and passes after it. A test that passes without your fix is not valid. Verify the fix through the affected public interface.
- Start each integration test crate with `#![cfg(test)]`. Then `clippy.toml` allows `unwrap`, `expect`, `panic!` and indexing in it. Production code gets none of these.
- Bind every listener to `127.0.0.1:0`. Do not hard-code ports.
- Use loopback mocks only. Never contact Google, GitHub or any public host unless the user authorizes live requests.
- Use a temporary `GATEWAY_DATA_DIR` per test. Supply a test-only `GEMINI_GATEWAY_API_KEY` through the environment. Keep credentials and private state out of logs, snapshots and commits.
- A mock server may sleep to model a slow upstream. A test must not sleep to wait for a condition, such as a request taking a slot: await the event, or poll with a deadline.
- In HTTP/2 mocks, keep polling the connection while separate tasks read request bodies.
- For wire changes, assert the encoded bytes and framing, not only the decoded output.
- When you add or change a parser of untrusted input, add it to the no-panic properties in `property_regressions.rs`. Add a round-trip property for each encoder and decoder pair.
- For OpenAI changes, cover Chat Completions and Responses, with streaming when the change affects it.
- **Node parity**: the parity tests compare against `../src/gateway/state.mjs` and `../native-wire/consumer-tool-codec.mjs`. Without those files they print `skipped:` and pass, so they compare nothing (the state test still checks a pinned Node vector). Set `GEMINI_REQUIRE_NODE_PARITY=1` to make a missing file fail them. Check that the files exist before you report parity.

## Code Architecture

### Crates

- `app/` (`gemini-gateway`, MSRV 1.89): binary in `src/main.rs`; library in `src/lib.rs`. Only the binary and the tests use the library (`publish = false`).
- `openai-usage-rs/` (MSRV 1.88): token and image usage accounting. Port of `src/openai-usage.mjs`.
- `prompt-tool-schema-rs/` (MSRV 1.88): prompt-tool JSON Schema compilation and validation. Port of `src/prompt-tool-schema.mjs`.
  - Both ports keep JavaScript semantics. `src/js.rs` is a byte-identical JavaScript built-ins shim in each crate. Edit the `openai-usage-rs` copy, then copy it over the other; `js_properties.rs` fails when they differ.

### Gateway Source Organization (`app/src/`)

- `main.rs`, `cli.rs`, `cli_login.rs`: process entry, subcommand dispatch, `login`.
- `setup_clients.rs`: writes client configs for Pi and OpenCode (`setup-clients`).
- `gateway/http.rs`, `gateway/http/`: the Axum router, request parsing, security headers, embedded admin assets.
- `gateway/mcp.rs`, `gateway/mcp_tasks.rs`: the `/mcp` JSON-RPC dispatcher and the persisted async task engine.
- `gateway/provider.rs`, `gateway/streaming.rs`, `gateway/image_gen.rs`: upstream turns, SSE streaming, image generation.
- `gateway/generic_replies.rs`, `gateway/generate_timeouts.rs`: canned upstream replies treated as failures (with the stream hold), and per-family turn budgets with the stream progress deadline. The four text loops (`provider.rs`, `streaming.rs`, `anthropic.rs`, `vertex.rs`) call them; keep them in step.
- `gateway/pool.rs`: multi-account routing, cooldowns and failover.
- `gateway/accounts.rs`, `gateway/accounts_loopback.rs`, `gateway/account_meta.rs`: OAuth login flows, the loopback callback, account metadata.
- `gateway/state.rs`: `state.json` persistence, `scrypt`. Writes roll back in memory when the save fails. `state/keys.rs` holds API key records and their counted admission; `state/key_policy.rs` parses per-key limits; `state/model_mappings.rs` validates and stores model aliases.
- `gateway/api_auth.rs`: bearer key and scoped token checks for business routes. Each yields an `ApiGrant` that carries the key's model allowlist and bound accounts.
- `gateway/model_mapping.rs`: applies a model alias once per request, before model resolution, and serves `/admin/api/model-mappings`.
- `gateway/security.rs`: admin session, CSRF, Host and Origin checks.
- `gateway/admin_api.rs`, `gateway/telemetry.rs`, `gateway/environment.rs`, `gateway/error.rs`: admin routes, bounded telemetry, `.env` and `GATEWAY_*` parsing, `GatewayFault`.
- `openai/`: request normalization (`contract.rs`), model catalog, response builders, tool protocols (`tool_protocol.rs`, `tool_nonce.rs`), structured output.
- `wire/`: the native Gemini protocol. Protobuf and ROBIN codecs, OAuth PKCE, proxy resolution with the SSRF filter, the `h2` and `hyper` transports.

## Rust Contracts

- Use Rust 2024. Check the member's `rust-version` before you use a newer API or dependency. A newer compiler cannot verify an MSRV: run the `+1.88.0` and `+1.89.0` tests.
- Inherit `serde` and `serde_json` from `[workspace.dependencies]`. Keep features additive. The gateway disables both helpers' default features. Keep their empty `global-allocator` compatibility flags.
- Review each intentional `Cargo.lock` change, then rerun the locked checks and `cargo deny --locked check`.
- Borrow request data (`&str`, `&[T]`, `&Value`). Clone only where ownership must cross a boundary, such as a spawned task. Do not use `Arc`, `RefCell` or `Box::leak` to quiet the borrow checker.
- Release synchronous store locks before `.await`. Keep each stdio reply and its newline under one async output lock.
- Propagate errors with `?`. Preserve `GatewayFault` codes and HTTP status at the gateway boundary. Reject operations on poisoned state; recover a lock only for shutdown cleanup.
- Use `openai-usage-rs` for image and token accounting and `prompt-tool-schema-rs` for schema compilation and validation. Preserve the JavaScript `undefined` versus JSON `null` distinction in both ports.

### Lint and Dependency Policy

The policy lives in the root `Cargo.toml` (`[workspace.lints.*]`), `clippy.toml` and `deny.toml`, not in CI flags. Every member inherits it with `[lints] workspace = true`.

- Clippy `correctness` denies; `suspicious`, `complexity`, `perf`, `style` and `pedantic` warn, and `-D warnings` makes every warning fail the gate.
- Production code may not `unwrap`, `expect`, `panic!`, `todo!`, `unimplemented!` or `dbg!`, and may not index or slice where that can panic (`indexing_slicing`, `string_slice`). Use `get`, `split_first`, `split_at_checked`, `strip_prefix`, slice patterns and iterators, and return the function's existing error.
- Convert numbers with `From` or `try_from`. Keep an `as` cast only where truncation is the specified behavior, and say why in the `expect` reason.
- Suppress a lint only with `#[expect(lint, reason = "...")]` on the smallest item. `#[allow]` fails the gate. The `expect` must hold under the default and `--all-features` runs.
- Decided exceptions: `too_many_lines` is off, because the 1,000-line file cap and responsibility boundaries govern size. `missing_docs` and `missing_errors_doc` apply to the two helper libraries but not to `app/`, whose library is internal. `app/src/lib.rs` records this.
- `cargo::unused_dependencies` denies unused `[dependencies]` and `[build-dependencies]` when a build compiles all of a package's targets, such as `cargo build --workspace`. It never checks `[dev-dependencies]`, so remove an unused test dependency by hand ([Cargo lints](https://doc.rust-lang.org/cargo/reference/lints.html#unused_dependencies)). The 1.88 and 1.89 toolchains ignore that table with a warning.
- `deny.toml` allows only permissive licenses and crates.io, denies duplicate versions and OpenSSL, and fails on RustSec advisories, including unmaintained and unsound crates.
- `unsafe_code` is forbidden, so Miri does not apply.

## MCP and Gateway Changes

- Keep `gemini-gateway mcp` a bridge to `POST /mcp`. Write only newline-delimited JSON-RPC to stdout and diagnostics to stderr. Match replies by ID and type. Keep string and integer IDs distinct.
- Check both `handle_mcp_route` and `handle_mcp_message` in `app/src/gateway/mcp.rs`. The route dispatches provider tools separately. Keep `tools/list`, argument checks, settings and `tools/call` consistent.
- Test a successful call, invalid arguments and a valid notification without an ID. Expect HTTP 202 with an empty body and no stdio reply for the notification. Distinguish JSON-RPC errors from tool failures reported with `result.isError`.
- Preserve the origin, API key, protocol version and body size checks. When you change concurrency, test cancellation with two in-flight IDs.
- For manual tests, point `GEMINI_GATEWAY_URL` at the test listener. Do not change a real client's configuration unless the user asks.

## Landing Changes

- In the PR, name the changed contracts, list each command with its result, and name each skipped check.
- Separate loopback-mock evidence from live-provider evidence. Keep release and deployment separate from verification.
- `scripts/release.sh` is the manual fallback for cutting a local SemVer release commit and tag without pushing. Because `dist-workspace.toml` sets `create-release = false` for Release Please, publish manually in three steps: push `main` first (`git push origin main`), create the draft release targeting that commit (`gh release create vX.Y.Z --draft --target <sha> --generate-notes`), then push the tag (`git push origin vX.Y.Z`) so `cargo-dist` uploads artifacts and undrafts it. Run it only when the user asks for a release.

## Important Development Notes

1. **Run `./scripts/check.sh` before you report Rust work as done.** If you did not run the checks, the change does not work.
2. **Never weaken a check to pass it.** Do not lower a lint level, add an `#[expect]` without a true reason, skip a test or relax an assertion. Fix the code.
3. **Keep each maintained source file at 1,000 lines or fewer.** Split along a real responsibility boundary, not mechanically.
4. **Follow the neighboring code.** Reuse the module's helpers, error codes and test fixtures before you add new ones.
5. **Comments state intent, invariants and contracts only.** If a workaround needs a paragraph of justification, the code is wrong: fix the code.
6. **Be honest in reports.** Never overstate what you did or verified. Label mock evidence, skipped checks and parity tests that compared nothing.
7. **Keep this file canonical and `CLAUDE.md` a single `@AGENTS.md` import.** When a failure repeats, add a type, lint or regression test instead of prose. Remove rules that do not change outcomes.

# Changelog

All notable changes to `gemini-mcp` (`gemini-gateway`) are documented in this file.
Releases follow Semantic Versioning (`0.Y.Z` pre-1.0) automated via Release Please and `cargo-dist`.

> **Disclaimer:** Independent open-source software provided "AS IS" without warranty. Use at your own risk.

## [0.3.0](https://github.com/PyModel/gemini-mcp/compare/v0.2.0...v0.3.0) (2026-12-17)


### Features

* **admin:** keep sidebar visible with DS4-style icon rail collapse ([89de465](https://github.com/PyModel/gemini-mcp/commit/89de465ab32dce29e5dd1e69d98fe8f66e768828))


### Bug Fixes

* **ci:** run MSRV 1.89 tests sequentially to avoid deadline-test contention ([fd57f80](https://github.com/PyModel/gemini-mcp/commit/fd57f80589a915c8a3d58b618b8e9a4b8ae43f9c))
* **ci:** trigger homebrew-tap via workflow_run and stage formula before diff check ([061c1b2](https://github.com/PyModel/gemini-mcp/commit/061c1b26312c17018605db70231b81d52bc9d5f4))
* surface Accept Terms on main screen and harden SSE keepalives ([5ecb491](https://github.com/PyModel/gemini-mcp/commit/5ecb49186d126ed1595553622774397c63c7172b))
* surface Accept Terms, persistent icon-rail sidebar, and SSE keepalives ([5ed8536](https://github.com/PyModel/gemini-mcp/commit/5ed85368fde0f2f597e8514259b7f996202901cd))
* track real model telemetry and resolve PR review edge cases ([f11f388](https://github.com/PyModel/gemini-mcp/commit/f11f388aeb202acafecac25472592714539b8df9))

## [0.2.0](https://github.com/PyModel/gemini-mcp/compare/v0.1.0...v0.2.0) (2026-12-16)


### Features

* add GitHub Pages docs site, cross-platform installers, and Homebrew formula ([3cec763](https://github.com/PyModel/gemini-mcp/commit/3cec76367f877426d899beb36a7d1232851dd95d))
* **docs:** replace GitHub header button with github.svg icon and live star count ([aae3cdf](https://github.com/PyModel/gemini-mcp/commit/aae3cdf7ad388b2a9671235d7dce46dd561e2ac8))
* **install:** add verified shell, Windows PowerShell, and Homebrew installers ([e42c478](https://github.com/PyModel/gemini-mcp/commit/e42c478fa9450ca5f989aa2d89cd8a23ec7ab1d8))


### Bug Fixes

* **auth:** allow recovering stale pending Google login flows ([751149b](https://github.com/PyModel/gemini-mcp/commit/751149b2fc3f5f556b404e87c1d414dd7ed25dbe))
* **auth:** allow recovering stale pending Google login flows ([b7dab6e](https://github.com/PyModel/gemini-mcp/commit/b7dab6e1c3b3073835ce77a696b2839fcf377c5f))
* **ci:** canonicalize macOS temp dirs and fix Windows daemon check and test capture ([3755083](https://github.com/PyModel/gemini-mcp/commit/37550834c35547525881c3eda84a606e9ff39543))
* **ci:** fix macOS temp dir symlink and Windows daemon CI tests ([842c8b9](https://github.com/PyModel/gemini-mcp/commit/842c8b92672f8bcf45f3ec0bb937963c1abc319c))
* **daemon:** make start --daemon idempotent and fail fast on early exit ([a2db31a](https://github.com/PyModel/gemini-mcp/commit/a2db31af2b705d7969208f8bcc3741c21cda04ee))
* **daemon:** make start --daemon idempotent and fail fast on early exit ([137a612](https://github.com/PyModel/gemini-mcp/commit/137a61246e901e7a987a320dadeb3b1fb86958de))
* **docs:** wrap architecture SVG label and add GitHub icon with live stars ([405be6d](https://github.com/PyModel/gemini-mcp/commit/405be6d35136465a53180a4b90ba73079e4537e7))
* **docs:** wrap architecture SVG transport label inside gateway box ([f16877c](https://github.com/PyModel/gemini-mcp/commit/f16877c785dc0fc681bd745a4fa2cdba2becade5))
* **install:** address review security and test findings ([64e6347](https://github.com/PyModel/gemini-mcp/commit/64e6347006f5d9435d2452d1fa31f769152d3fd6))
* **install:** harden Windows PowerShell 5.1 and WSL2 installers ([8ca3e74](https://github.com/PyModel/gemini-mcp/commit/8ca3e744d1d89e1962a3e8d7e5145e8d313ff4c8))
* **install:** harden Windows PowerShell 5.1 and WSL2 installers ([4212f0f](https://github.com/PyModel/gemini-mcp/commit/4212f0ffefd122581df2711feb471efbde645124))
* **release:** align release.sh with SemVer and draft-release handoff ([8f53d43](https://github.com/PyModel/gemini-mcp/commit/8f53d43e36d94f9b48a47f272201fe0109de3b49))
* **release:** pass explicit --target SHA in manual draft-release steps ([91fdfcc](https://github.com/PyModel/gemini-mcp/commit/91fdfcc32a89cf5e6ab97043d061d7b8c635d6ca))
* **tests:** gate unix-only imports and assert env file on Windows ([2545704](https://github.com/PyModel/gemini-mcp/commit/2545704ef89d92975458e8a9c7a1be05c517023e))
* **tests:** keep SystemRoot on Windows stdio bridge and set dist pr-run-mode=plan ([f559588](https://github.com/PyModel/gemini-mcp/commit/f559588b0126501a4634aa7537d06648d7433d09))

## [0.1.0] - 2026-12-15

Initial public pure-Rust release (`#![forbid(unsafe_code)]`, zero Node.js runtime, zero OpenSSL).

### Highlights
- **Multi-Protocol Gateway APIs:**
  - OpenAI Chat Completions (`POST /v1/chat/completions`) and Responses API (`POST /v1/responses`) with JSON, SSE streaming, structured outputs, nonce-isolated prompt tools, reasoning/thought deltas, and stop sequences.
  - Native Anthropic Messages API (`POST /v1/messages`, `/v1/messages/count_tokens`) with `x-api-key`, SSE streaming, `tool_use`, and adaptive thinking tiers.
  - Gemini / Vertex AI REST & SSE endpoints (`GET /v1beta/models`, `:generateContent`, `:streamGenerateContent?alt=sse`, `:countTokens`).
- **Native Multimodal Input & Media Generation:**
  - Zero-dependency structural validation for PNG, JPEG, WebP, GIF87a/GIF89a, audio (7 formats), short video (4 formats), and PDF (`application/pdf`), with OAuth Scotty resumable uploads and per-account LRU SHA-256 blob caching.
  - Native Nano Banana image generation & I2I editing (`POST /v1/images/generations`), Lyria 3.5 music generation (`POST /v1/music/generations`), and Veo MP4 video & animated GIF generation with I2V/R2V (`POST /v1/videos/generations`), stream stall recovery, and irreversible post-commit retry boundaries.
- **MCP Server & Stdio Bridge:**
  - Stateful Streamable HTTP MCP (`POST`/`GET`/`DELETE /mcp`) supporting protocol revisions up to `2025-11-25`, optional legacy SSE transport (`GET /sse`, `POST /messages`), persisted `0600` async tasks, and concurrent stdio bridge (`gemini-gateway mcp`).
- **Multi-Account Pool, Security & CLI:**
  - Official Google OAuth 2.0 PKCE loopback login (configured at runtime via `GATEWAY_OAUTH_CLIENT_ID` / `GATEWAY_OAUTH_CLIENT_SECRET` or `gemini-gateway import-profile` with no embedded credentials), subscription-tier-aware routing, persisted cooldown backoff, live in-flight load balancing, scoped expiring HMAC tokens (`gskt1.*`), global IP Fail2Ban, and `0600` redacted audit logs.
  - Single-binary CLI (`init`, `start --daemon`, `stop`, `restart`, `login`, `create-key`, `setup-clients`, `launch`, `chat`, `image`, `music`, `video`, `mcp`, `health`, `status`, `env`).
- **Embedded Operations Console (`GET /admin/`):**
  - Zero-dependency embedded web console with rounded surfaces, dark/light themes, thinner hover-reveal sidebar, sticky frosted-glass scroll header, custom keyboard-accessible dropdown controls, and fluid responsive layouts.

# Changelog

All notable changes to `gemini-mcp` (`gemini-gateway`) are documented in this file.
Releases follow Semantic Versioning (`0.Y.Z` pre-1.0) automated via Release Please and `cargo-dist`.

> **Disclaimer:** Independent open-source software provided "AS IS" without warranty. Use at your own risk.

## [0.9.1](https://github.com/PyModel/gemini-mcp/compare/v0.9.0...v0.9.1) (2026-12-19)


### Bug Fixes

* **gateway:** address PR [#42](https://github.com/PyModel/gemini-mcp/issues/42) review findings ([f8572a1](https://github.com/PyModel/gemini-mcp/commit/f8572a14c4d7a8796a2ea59c7205f67f7bdfa60c))
* **gateway:** harden quota refill merge, partial TTFT, and admission edge cases ([74648e5](https://github.com/PyModel/gemini-mcp/commit/74648e54c7a731ce7650c6c41bf4337a980913b3))
* **gateway:** harden quota refill merge, partial TTFT, and admission edge cases ([70c3b29](https://github.com/PyModel/gemini-mcp/commit/70c3b295d591d7e5f3a9baab17ff14b9492812cd))

## [0.9.0](https://github.com/PyModel/gemini-mcp/compare/v0.8.0...v0.9.0) (2026-12-19)


### Features

* **admission:** cap concurrent requests per client session ([c9b748c](https://github.com/PyModel/gemini-mcp/commit/c9b748c7daca089fc0a2d70ec0ba26b6b30cd1ef))


### Bug Fixes

* **gateway:** address CodeRabbit review findings ([9452c1e](https://github.com/PyModel/gemini-mcp/commit/9452c1e63ab0a7b0eb501ea19cb5f8b9cb5cb9ce))
* **gateway:** address second CodeRabbit review round ([bb517ec](https://github.com/PyModel/gemini-mcp/commit/bb517eccf28aed2eb0f91311bca33623adb1c377))
* **gateway:** bound quota observations and partial TTFT source ([e80870a](https://github.com/PyModel/gemini-mcp/commit/e80870a6b53ffc618ff952e16821583796a16d91))
* **gateway:** harden runtime telemetry, shutdown coverage, and log context ([e965e32](https://github.com/PyModel/gemini-mcp/commit/e965e32dde6e9f4a05517e3da08404204b9d3be0))
* **gateway:** harden runtime telemetry, shutdown coverage, and log context ([cc6a027](https://github.com/PyModel/gemini-mcp/commit/cc6a027a2d2a4aa7a87f178c2c1d15fb77975514))
* **tools:** repair invalid tool-call JSON and name unrepairable faults ([0f8512c](https://github.com/PyModel/gemini-mcp/commit/0f8512c064fcf40b3a51eede27799e3f701756e9))

## [0.8.0](https://github.com/PyModel/gemini-mcp/compare/v0.7.0...v0.8.0) (2026-12-19)


### Features

* **admin:** refine account layout and add request quota filters ([65f1d70](https://github.com/PyModel/gemini-mcp/commit/65f1d704416034a951a18ce3d640cade7e8f891b))

## [0.7.0](https://github.com/PyModel/gemini-mcp/compare/v0.6.0...v0.7.0) (2026-12-19)


### Features

* **gateway:** fix explicit-tier downgrades, harden recovery, helium MCP, and Admin UI ([d8efed3](https://github.com/PyModel/gemini-mcp/commit/d8efed3fc08d16fd9c67ca55d0449b6485ab3fdb))
* **gateway:** harden routing, streaming recovery, helium MCP, and UI ([27f84d0](https://github.com/PyModel/gemini-mcp/commit/27f84d0e49f5e148ef604836fb015272b6ab5f4f))


### Bug Fixes

* **gateway:** fence shutdown state writes and fix streaming scan edges ([bbba456](https://github.com/PyModel/gemini-mcp/commit/bbba456615805faf8af72b1d8eb3238aa23cda5f))
* **gateway:** resolve PR [#34](https://github.com/PyModel/gemini-mcp/issues/34) review findings in routing and streaming ([41ec345](https://github.com/PyModel/gemini-mcp/commit/41ec3451f7b0e81286222332fe67afe07d19fc9a))


### Performance Improvements

* **gateway:** raise per-account concurrency and defer hot-path fsyncs ([589ab69](https://github.com/PyModel/gemini-mcp/commit/589ab698db448f1c3bdcc87315387977cc1acc33))

## [0.6.0](https://github.com/PyModel/gemini-mcp/compare/v0.5.0...v0.6.0) (2026-12-18)


### Features

* adopt wave 2 gateway reliability, protocol, MCP, and ops designs ([458704c](https://github.com/PyModel/gemini-mcp/commit/458704c20b0fb47de3645a3137f0fc60f8b468b0))


### Bug Fixes

* resolve Windows large_futures and PR [#32](https://github.com/PyModel/gemini-mcp/issues/32) review findings ([fb4c43c](https://github.com/PyModel/gemini-mcp/commit/fb4c43c0ef331af21c9cb8caa95eef6499bc4170))

## [0.5.0](https://github.com/PyModel/gemini-mcp/compare/v0.4.0...v0.5.0) (2026-12-18)


### Features

* adopt wave 1 hardening, transport recovery, and modal close UX ([988485e](https://github.com/PyModel/gemini-mcp/commit/988485e2a0e324810e283e044e618ed9a3493aba))
* adopt wave 1 hardening, transport recovery, and modal close UX ([86d3ea0](https://github.com/PyModel/gemini-mcp/commit/86d3ea08fd89ae67b5f5eabc5c94a468dc563641))
* **setup-clients:** add --ocr target for Open Code Review ([ab164aa](https://github.com/PyModel/gemini-mcp/commit/ab164aad8fe40a4c272efb7b238b71cfca434f6c))
* **setup-clients:** add --ocr target for Open Code Review ([602de1e](https://github.com/PyModel/gemini-mcp/commit/602de1ed6dc09baf0a685cac34d610bace0f9957))


### Bug Fixes

* **gateway:** harden OAuth rotation, transport recovery, and media checks ([961cc8e](https://github.com/PyModel/gemini-mcp/commit/961cc8ef977494ca5c449da77db58b162b680970))

## [0.4.0](https://github.com/PyModel/gemini-mcp/compare/v0.3.0...v0.4.0) (2026-12-17)


### Features

* **http:** add provider path aliases and model lookup routes ([20ddd87](https://github.com/PyModel/gemini-mcp/commit/20ddd87e14c93fd142cb07f44729a1104e81aab9))
* **keys:** per-key limits on gateway API keys ([95b0a6f](https://github.com/PyModel/gemini-mcp/commit/95b0a6fad02d59e9e916f547a94c0203733421e2))
* **keys:** per-key token usage and estimated cost ([ada9922](https://github.com/PyModel/gemini-mcp/commit/ada9922d636da1a7e58c0773ff049c88e4dce5d3))
* **mcp:** stream Streamable HTTP SSE progress and keepalives ([43f8909](https://github.com/PyModel/gemini-mcp/commit/43f8909236b0eca9c700669ba66dff4253de9e77))
* **models:** admin model mapping from client aliases to served models ([8e8ef72](https://github.com/PyModel/gemini-mcp/commit/8e8ef72c4ebe585c2e99718e9e1ced4e9828d76b))
* **provider:** treat canned upstream replies as failures; per-family turn timeouts ([5d13a0c](https://github.com/PyModel/gemini-mcp/commit/5d13a0c3736887adb44ed97097dff99a223d2ea1))
* **thinking:** add [@think](https://github.com/think) model suffix, default level and master switch ([4012c5c](https://github.com/PyModel/gemini-mcp/commit/4012c5c5e3548df579403c652f7f5ffe5d81c13f))


### Bug Fixes

* **admin:** fit the API keys table without clipping its actions ([3192e25](https://github.com/PyModel/gemini-mcp/commit/3192e251e0d44b8fdeb6501d676e8ac09f825ef3))
* **admin:** keep the API key and its Show button on one line ([fe5dcb1](https://github.com/PyModel/gemini-mcp/commit/fe5dcb16765acd352734d8eac311dad519e4d9e2))
* **daemon:** open the launcher lock with read/write access ([b4b6663](https://github.com/PyModel/gemini-mcp/commit/b4b666351447eac999c20531b52bd23d2d967525))
* **daemon:** serialize concurrent startup and preserve append logs ([f2c15f1](https://github.com/PyModel/gemini-mcp/commit/f2c15f117ff83140773c11f7a05f92be0f4ba267))
* **daemon:** serialize launchers and settle booting servers on start ([bdc4c33](https://github.com/PyModel/gemini-mcp/commit/bdc4c337d43166c6a9cb8bd453d0e7e4cd575290))
* **daemon:** serialize launchers and settle booting servers on start ([76038f2](https://github.com/PyModel/gemini-mcp/commit/76038f2d89cd3a4921b818f1d0517324ccc77286))
* **daemon:** wait for a racing winner after the launcher's child loses the lock ([cb7c8e7](https://github.com/PyModel/gemini-mcp/commit/cb7c8e7e261e5ca12f2b4fa6922b8b05b6b6c455))
* **gateway:** harden H2 pool/daemon concurrency and stream MCP SSE keepalives & progress ([aee8154](https://github.com/PyModel/gemini-mcp/commit/aee8154ddbe88fb821b59aedcab839c9a30b2781))
* **mcp:** bind async tasks to the credential that started them ([a99b610](https://github.com/PyModel/gemini-mcp/commit/a99b610004a2a2363468bb06c8f9fe1f2824dac0))
* **review:** harden cold-dial failure sharing, unary deadline, and Windows test capture ([49cc489](https://github.com/PyModel/gemini-mcp/commit/49cc48970cd8a7b4d3c89036470acac71c9720f9))
* **telemetry:** count canned upstream replies instead of auditing them ([c8c4ba2](https://github.com/PyModel/gemini-mcp/commit/c8c4ba238fe07f2ca65f259d8f35e8c67ef9f2fd))
* **wire:** coalesce H2 dials atomically and propagate upload timeouts ([5b4f4c2](https://github.com/PyModel/gemini-mcp/commit/5b4f4c291a480620d979cde836e99cb473379ddd))
* **wire:** finish long-prompt H2 uploads on early 200 and add multiplexed H2 pool ([046a663](https://github.com/PyModel/gemini-mcp/commit/046a663ba135f09d97c7a31af2ef753f83d8a66c))


### Performance Improvements

* **gateway:** optimize long prompts, live thinking, OAuth singleflight, and unify streaming ([cad9a0e](https://github.com/PyModel/gemini-mcp/commit/cad9a0e7481a16c08b1b684864f6ea23d63dbbce))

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

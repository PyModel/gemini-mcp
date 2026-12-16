# Changelog

All notable changes to `gemini-mcp` (`gemini-gateway`) are documented in this file.
Releases follow Semantic Versioning (`0.Y.Z` pre-1.0) automated via Release Please and `cargo-dist`.

> **Disclaimer:** Independent open-source software provided "AS IS" without warranty. Use at your own risk.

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

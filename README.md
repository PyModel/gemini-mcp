<p align="center">
  <img src="assets/banner.svg" alt="Gemini-mcp — Standalone Pure Rust HTTP/2 Gateway, Multi-Protocol AI APIs, Native Media, and MCP Server" width="100%">
</p>

<p align="center">
  <img src="https://img.shields.io/badge/Version-v0.1.0-3b82f6?style=flat-square" alt="Version v0.1.0">
  <a href="https://pymodel.github.io/gemini-mcp/"><img src="https://img.shields.io/badge/Docs-GitHub%20Pages-0068df?style=flat-square" alt="Documentation"></a>
  <img src="https://img.shields.io/badge/Rust-1.89%2B-f74c00?style=flat-square&logo=rust&logoColor=white" alt="Rust 1.89+">
  <img src="https://img.shields.io/badge/unsafe__code-forbid-10b981?style=flat-square" alt="unsafe_code = forbid">
  <img src="https://img.shields.io/badge/TLS-rustls%20%2B%20ring%20(Zero%20OpenSSL)-6366f1?style=flat-square" alt="Zero OpenSSL">
  <img src="https://img.shields.io/badge/Protocol-HTTP%2F2%20%7C%20OpenAI%20%7C%20Anthropic%20%7C%20Vertex%20%7C%20MCP%202025--11--25-02b8cc?style=flat-square" alt="HTTP/2 | OpenAI | Anthropic | Vertex | MCP 2025-11-25">
  <img src="https://img.shields.io/badge/License-MIT-8b5cf6?style=flat-square" alt="MIT License">
</p>

---

**Gemini-mcp** is a single-binary pure Rust gateway (`gemini-gateway`) that exposes Google Gemini over **OpenAI-compatible**, **Anthropic Messages**, and **Vertex / Gemini** APIs, native **image / music / video / animated GIF** generation endpoints, a **Streamable HTTP (`2025-11-25`) & legacy SSE MCP server**, a **concurrent stdio MCP bridge**, and an **embedded Operations Console** — with zero Node.js runtime and zero OpenSSL C dependencies.

**Interactive Documentation & Dashboard Tour:** [https://pymodel.github.io/gemini-mcp/](https://pymodel.github.io/gemini-mcp/) · **Prebuilt Releases:** [v0.1.0](https://github.com/PyModel/gemini-mcp/releases/tag/v0.1.0)

> **Disclaimer — Use at Your Own Risk**
>
> This is an independent open-source project and is **not affiliated with, endorsed by, or sponsored by Google LLC, OpenAI, or Anthropic**. This software is provided **"AS IS"**, without warranty of any kind, express or implied. **Use it entirely at your own risk.**
>
> You are solely responsible for complying with Google's Terms of Service, usage policies, rate limits, privacy obligations, and applicable laws in your jurisdiction. Upstream protocols, account eligibility, and quotas may change or stop working without notice, and misuse may result in rate-limiting or account restrictions. Review all security settings (authentication, loopback binding, TLS/reverse-proxy setup, and API key scoping) before exposing this gateway beyond localhost.

---

## Simple User Workflow

```text
1. Build        cargo build --release --locked --bin gemini-gateway
                    │
2. Configure    cp .env.example .env && chmod 600 .env
                Set GATEWAY_OAUTH_CLIENT_ID & GATEWAY_OAUTH_CLIENT_SECRET (or import-profile)
                    │
3. Initialize   ./target/release/gemini-gateway init
                    │
4. Start        ./target/release/gemini-gateway start        (or: start --daemon)
                    │
5. Sign in      Open http://127.0.0.1:47821/admin/  →  Click "+ Add account"
                    │
6. Mint key     API keys → Create key  →  Copy gsk_...
                    │
7. Connect      Run setup-clients --all, launch <client>, or point any SDK / MCP client at :47821
```

---

## Operations Console Screenshots

> 2× Retina captures from the embedded Operations Console (`http://127.0.0.1:47821/admin/?demo=1`) using synthetic preview fixtures (zero real account emails or secrets).
>
> **UI highlights:** Hover-reveal slim sidebar (`214px` edge dock + header toggle), sticky frosted-glass breadcrumb bar on scroll, keyboard-accessible custom dropdowns, light and dark themes, live quota inspector drawer, and 8 operational views.

### Multi-Account Pool & Live Quota Bars (Light Theme)
<p align="center">
  <img src="assets/admin-accounts.png" alt="Gemini-mcp Operations Console — Multi-account pool with Google AI Pro/Plus badges, live usage bars, custom dropdown filters, and collapsed hover-reveal sidebar hint" width="100%">
</p>

### Dark Theme & Sticky Frosted-Glass Breadcrumb Header on Scroll
<p align="center">
  <img src="assets/admin-accounts-dark.png" alt="Gemini-mcp Operations Console — Dark mode scrolled view showcasing the sticky frosted-glass breadcrumb bar, collapsed sidebar edge handle, and usage cards" width="100%">
</p>

### Account Inspector Drawer (Usage Windows & Per-Model Telemetry)
<p align="center">
  <img src="assets/admin-account-drawer.png" alt="Gemini-mcp Operations Console — Account detail drawer showing live usage windows, official tier status, routing status, and account controls" width="100%">
</p>

<details>
<summary>All remaining Operations Console views (Overview, Requests, Sessions, API Keys, Client Setup, Test Request, Settings)</summary>

#### Overview & Per-Model Reliability
<p align="center">
  <img src="assets/admin-overview.png" alt="Gemini-mcp Operations Console — Gateway summary and per-model traffic and reliability cards" width="100%">
</p>

#### Requests & Errors Feed
<p align="center">
  <img src="assets/admin-requests.png" alt="Gemini-mcp Operations Console — Request metadata feed with status, model, and account filters" width="100%">
</p>

#### Sessions & Failovers
<p align="center">
  <img src="assets/admin-sessions.png" alt="Gemini-mcp Operations Console — Session routing preferences and failover visibility" width="100%">
</p>

#### API Keys & Copyable Endpoint Bar
<p align="center">
  <img src="assets/admin-keys.png" alt="Gemini-mcp Operations Console — API keys lifecycle management and OpenAI / MCP endpoint bar" width="100%">
</p>

#### Client Setup Reference
<p align="center">
  <img src="assets/admin-clients.png" alt="Gemini-mcp Operations Console — Client setup snippets for cURL, Python, JavaScript, HTTP MCP, and stdio MCP" width="100%">
</p>

#### Interactive Test Request Playground
<p align="center">
  <img src="assets/admin-playground.png" alt="Gemini-mcp Operations Console — Interactive test request runner with completed response card" width="100%">
</p>

#### Gateway Settings & Traffic Shaping
<p align="center">
  <img src="assets/admin-settings.png" alt="Gemini-mcp Operations Console — Resource limits, queue shaping, downgrade backoff, and runtime settings" width="100%">
</p>

</details>

---

## Current Capabilities & Workspace Status

| Crate | MSRV | Role |
|---|---|---|
| `app` (`gemini-gateway`) | `1.89` | Pure Rust HTTP/2 gateway binary, multi-protocol APIs, native media pipelines, Streamable/SSE/stdio MCP, CLI, and embedded Operations Console |
| `openai-usage-rs` | `1.88` | Pure Rust token and image usage accounting library |
| `prompt-tool-schema-rs` | `1.88` | Pure Rust prompt-tool JSON Schema compiler and strict argument validator |

**Security & Reliability Guarantees**
- `#![forbid(unsafe_code)]` workspace-wide, `rustls` + `ring` TLS (zero OpenSSL), and `cargo-deny` license/advisory/source enforcement.
- Zero hardcoded OAuth credentials in source or binaries; configure credentials at runtime via `GATEWAY_OAUTH_CLIENT_ID` / `GATEWAY_OAUTH_CLIENT_SECRET` (kept in memory, never written to `state.json`) or `gemini-gateway import-profile`.
- Private `0700` state directory, `0600` `state.json` and audit logs, POSIX `flock` locking, atomic rollback on save failure, global IP Fail2Ban, and scoped expiring HMAC tokens (`gskt1.*`).
- Zero-dependency structural validation for PNG, JPEG, WebP, GIF87a/GIF89a, PDF (`application/pdf`), 7 audio formats, and 4 short-video formats, paired with per-account SHA-256 Scotty blob caching and SSRF-checked origin-pinned downloads.
- Grounding span marker stripping with UTF-8 citation offset remapping, unfinished trailing URL preview holds, `complete_grace` / `asset_idle` stalled media stream recovery, and irreversible post-commit retry boundaries (`X-Should-Retry: false`).

---

## Quick Install (Prebuilt Binaries)

Download verified standalone binaries with zero Rust toolchain required:

- **macOS & Linux (SHA-256 verified installer):**
  ```bash
  curl -fsSL https://pymodel.github.io/gemini-mcp/install.sh | sh
  # macOS combined arm64 + x86_64 universal binary:
  curl -fsSL https://pymodel.github.io/gemini-mcp/install.sh | sh -s -- --universal
  ```
- **macOS & Linux (Homebrew Tap):**
  ```bash
  brew tap PyModel/tap
  brew install gemini-gateway
  ```
- **Windows (PowerShell — auto-detects WSL2 or Docker Desktop):**
  ```powershell
  irm https://pymodel.github.io/gemini-mcp/install.ps1 | iex
  ```

Every archive on [GitHub Releases](https://github.com/PyModel/gemini-mcp/releases) ships with `SHA256SUMS.txt` and GitHub SLSA build provenance attestations (`gh attestation verify`).

---

## Running on macOS, Linux, and Windows

- **Minimum Rust toolchain:** `1.89.0` (`rust-toolchain.toml` pins `1.100.1` with `clippy` and `rustfmt`).
- **Default gateway address:** `http://127.0.0.1:47821`
- **OAuth loopback callback port:** `127.0.0.1:18765`
- **Default private state directory:** `~/.gemini-mcp` (`0700` dir, `0600` `state.json`; override with `GATEWAY_DATA_DIR`).

### macOS (Apple Silicon & Intel)

1. Install Xcode Command Line Tools (linker) and Rust via `rustup`:
   ```bash
   xcode-select --install
   curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh
   source "$HOME/.cargo/env"
   ```
2. Build, configure OAuth in `.env`, initialize, and start:
   ```bash
   git clone https://github.com/PyModel/gemini-mcp.git
   cd gemini-mcp

   cp .env.example .env && chmod 600 .env
   # Set GATEWAY_OAUTH_CLIENT_ID and GATEWAY_OAUTH_CLIENT_SECRET in .env

   cargo build --release --locked --bin gemini-gateway
   ./target/release/gemini-gateway init

   # Foreground (Ctrl+C drains cleanly)
   ./target/release/gemini-gateway start

   # Or background daemon (writes ~/.gemini-mcp/gateway.pid and gateway.log)
   ./target/release/gemini-gateway start --daemon
   ```
3. Optional: install into `PATH` and manage the daemon:
   ```bash
   install -m 0755 ./target/release/gemini-gateway /usr/local/bin/gemini-gateway
   gemini-gateway health    # Liveness probe (/health)
   gemini-gateway status    # Readiness & account pool summary (/ready)
   gemini-gateway restart   # Restart background daemon
   gemini-gateway stop      # Stop background daemon
   ```

### Linux (Ubuntu / Debian / Fedora / Arch — x86_64 & arm64)

1. Install a C linker and system root CA certificates:
   ```bash
   # Ubuntu / Debian
   sudo apt-get update && sudo apt-get install -y build-essential ca-certificates curl

   # Fedora / RHEL
   sudo dnf install -y gcc ca-certificates curl

   # Arch Linux
   sudo pacman -S --needed base-devel ca-certificates curl
   ```
2. Install Rust, configure `.env`, build, initialize, and start:
   ```bash
   curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh
   source "$HOME/.cargo/env"

   git clone https://github.com/PyModel/gemini-mcp.git
   cd gemini-mcp
   cp .env.example .env && chmod 600 .env
   # Set GATEWAY_OAUTH_CLIENT_ID and GATEWAY_OAUTH_CLIENT_SECRET in .env

   cargo build --release --locked --bin gemini-gateway
   ./target/release/gemini-gateway init
   ./target/release/gemini-gateway start --daemon
   ```
3. **Headless Linux server over SSH (two sign-in options):**
   - **SSH tunnel (easiest):**
     ```bash
     ssh -L 47821:127.0.0.1:47821 -L 18765:127.0.0.1:18765 user@your-linux-host
     ```
     Then open `http://127.0.0.1:47821/admin/` in your local browser and click **+ Add account**.
   - **CLI callback URL paste (no tunnel needed):**
     ```bash
     ./target/release/gemini-gateway login --url http://127.0.0.1:47821
     ```
     Open the printed Google OAuth URL on any machine, finish sign-in, and paste the redirected `http://localhost:18765/?code=...&state=...` URL back into the terminal.
4. **Optional `systemd` user service** (`~/.config/systemd/user/gemini-gateway.service`):
   ```ini
   [Unit]
   Description=Gemini-mcp Gateway
   After=network-online.target

   [Service]
   ExecStart=/usr/local/bin/gemini-gateway start
   Restart=on-failure
   RestartSec=3
   Environment=GATEWAY_DATA_DIR=%h/.gemini-mcp

   [Install]
   WantedBy=default.target
   ```
   ```bash
   systemctl --user daemon-reload
   systemctl --user enable --now gemini-gateway
   ```

### Windows

#### Option A: WSL2 (Recommended)
WSL2 provides full POSIX `0700`/`0600` secret file permissions, `flock` state locking, `--daemon`/`stop`/`restart`, `setup-clients`, and automatic `localhost:47821` + `localhost:18765` forwarding to your Windows browser.

1. In an Administrator PowerShell window, install Ubuntu on WSL2:
   ```powershell
   wsl --install -d Ubuntu
   ```
2. Open the **Ubuntu** terminal and build/run:
   ```bash
   sudo apt-get update && sudo apt-get install -y build-essential ca-certificates curl
   curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh
   source "$HOME/.cargo/env"

   git clone https://github.com/PyModel/gemini-mcp.git ~/gemini-mcp
   cd ~/gemini-mcp
   cp .env.example .env && chmod 600 .env
   # Set GATEWAY_OAUTH_CLIENT_ID and GATEWAY_OAUTH_CLIENT_SECRET in .env

   cargo build --release --locked --bin gemini-gateway
   ./target/release/gemini-gateway init
   ./target/release/gemini-gateway start --daemon
   ```
3. Open `http://127.0.0.1:47821/admin/` in Chrome, Edge, or Brave on Windows.

#### Option B: Docker Compose (Windows, Linux, or macOS)
Use the included `Dockerfile` and hardened `compose.yaml` (`read_only: true`, `cap_drop: [ALL]`):

```bash
cp .env.example .env && chmod 600 .env
# Edit .env and set:
#   GATEWAY_ADMIN_PASSWORD (12-256 characters; required for container bind)
#   GATEWAY_OAUTH_CLIENT_ID and GATEWAY_OAUTH_CLIENT_SECRET
docker compose up --build -d
```
On Windows PowerShell:
```powershell
Copy-Item .env.example .env
# Edit .env and set GATEWAY_ADMIN_PASSWORD, GATEWAY_OAUTH_CLIENT_ID, and GATEWAY_OAUTH_CLIENT_SECRET
docker compose up --build -d
```
Then open `http://127.0.0.1:47821/admin/` (or run `docker compose exec gateway gemini-gateway login --url http://127.0.0.1:47821`).

> **Native Win32 note:** Native Windows builds without WSL2 or Docker currently hit three Unix-only paths: `app/src/gateway/state/fs_guard.rs` opens the state directory handle directly for locking, `state.rs` / `setup_clients_extra.rs` read `HOME` instead of `USERPROFILE`, and `cli_daemon.rs` stops PIDs only on `#[cfg(unix)]`. Use **WSL2** or **Docker** on Windows.

---

## First-Time Setup & Multi-Account Pool

1. Configure your Google OAuth client profile using either method:
   - **Environment / `.env` (recommended):** copy `.env.example` to `.env`, run `chmod 600 .env`, and set `GATEWAY_OAUTH_CLIENT_ID` and `GATEWAY_OAUTH_CLIENT_SECRET` (optionally `GATEWAY_OAUTH_SCOPES`), then start or restart the gateway.
   - **Persisted state JSON (server stopped):** pipe a validated profile object (`context: 2`, `enableFst: true`, `clientId`, `clientSecret`, `scopes`) into `./target/release/gemini-gateway import-profile < profile.json`.
2. Open **`http://127.0.0.1:47821/admin/`** (opens directly to **Accounts**).
3. Click **+ Add account** and complete Google login/MFA in the browser tab.
4. Click **Test model** on the account card (or inspect live usage windows via **Details**) to verify live upstream connectivity.
   - If Google returns `403 NATIVE_TERMS_REQUIRED` (`grpc-status: 9`), accept Gemini Terms from the account card or open `https://gemini.google.com/` signed into that account, then test again.
5. Repeat **+ Add account** to add multiple accounts:
   - Equal-priority healthy accounts spread concurrent requests automatically via live `inFlight` tracking.
   - Confirmed Free and Plus tiers are kept out of `gemini-neon` and `gemini-carbon` routing while remaining eligible for `gemini-hydrogen` and `gemini-flash-lite`.
   - Quota, terms, auth, and transient upstream failures fail over cleanly across streaming and non-streaming routes and persist cooldown backoff.
6. Go to **API keys → Create key** (or run `./target/release/gemini-gateway create-key "My Client"` while stopped) and copy your `gsk_...` caller key.

---

## Connect Your Clients

### Automatic Setup or Zero-Mutation Launch

Configure saved client configs atomically while preserving existing entries:

```bash
./target/release/gemini-gateway setup-clients --all
# Or target specific clients:
# ./target/release/gemini-gateway setup-clients --pi --opencode --codex --claude --cursor --relay
# ./target/release/gemini-gateway setup-clients --opencode --use-env-ref
# Cleanly remove managed entries:
# ./target/release/gemini-gateway setup-clients --all --remove
```

Or launch a client for a single session without editing any dotfiles:

```bash
./target/release/gemini-gateway launch pi
./target/release/gemini-gateway launch claude
./target/release/gemini-gateway launch codex
./target/release/gemini-gateway launch opencode
```

### Pi Coding Agent (Manual)

Add to `~/.pi/agent/models.json` under `"providers"`:

```json
"gemini-mcp": {
  "name": "Gemini-mcp (local Rust)",
  "baseUrl": "http://127.0.0.1:47821/v1",
  "api": "openai-completions",
  "apiKey": "gsk_YOUR_KEY",
  "compat": {
    "supportsStore": false,
    "supportsDeveloperRole": false,
    "supportsReasoningEffort": true,
    "supportsUsageInStreaming": true,
    "maxTokensField": "max_tokens",
    "thinkingFormat": "openai"
  },
  "models": [
    {
      "id": "gemini-neon",
      "name": "Gemini Neon",
      "reasoning": true,
      "thinkingLevelMap": {
        "off": "none", "minimal": "minimal", "low": "low",
        "medium": "medium", "high": "high", "xhigh": "xhigh", "max": "xhigh"
      },
      "input": ["text"],
      "contextWindow": 512000,
      "maxTokens": 65536,
      "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0 }
    }
  ]
}
```

And add MCP tools in `~/.pi/agent/mcp.json` under `"mcpServers"`:

```json
"gemini-mcp": {
  "type": "http",
  "url": "http://127.0.0.1:47821/mcp",
  "headers": { "Authorization": "Bearer gsk_YOUR_KEY" },
  "exposure": "direct",
  "timeout": 300
}
```

Run Pi with `gemini-neon`:

```bash
pi --provider gemini-mcp --model gemini-neon --thinking high
```

### OpenCode

Add MCP tools in `~/.config/opencode/opencode.json` under `"mcp.servers"`:

```json
"gemini-mcp": {
  "type": "remote",
  "url": "http://127.0.0.1:47821/mcp",
  "headers": { "Authorization": "Bearer {env:GEMINI_GATEWAY_API_KEY}" }
}
```

Or add the OpenAI-compatible provider under `"providers"`:

```json
"gemini-mcp": {
  "name": "Gemini-mcp (local)",
  "package": "@opencode/ai/providers/openai-compatible",
  "settings": {
    "baseURL": "http://127.0.0.1:47821/v1",
    "apiKey": "{env:GEMINI_GATEWAY_API_KEY}"
  },
  "models": {
    "gemini-neon": {
      "modelID": "gemini-neon",
      "name": "Gemini Neon",
      "capabilities": {
        "input": ["text"],
        "output": ["text"],
        "tools": true,
        "reasoning": { "supported": true, "effort": ["none", "low", "medium", "high", "xhigh"] }
      },
      "cost": { "input": 0, "output": 0 },
      "limit": { "context": 512000, "output": 65536 }
    }
  }
}
```

### Stdio MCP Clients (Claude Desktop, Cursor, etc.)

```json
{
  "mcpServers": {
    "gemini-mcp": {
      "command": "/absolute/path/to/gemini-mcp/target/release/gemini-gateway",
      "args": ["mcp"],
      "env": {
        "GEMINI_GATEWAY_URL": "http://127.0.0.1:47821",
        "GEMINI_GATEWAY_API_KEY": "gsk_YOUR_KEY"
      }
    }
  }
}
```

### cURL / OpenAI SDK / One-Shot CLI

```bash
curl http://127.0.0.1:47821/v1/chat/completions \
  -H "Authorization: Bearer $GEMINI_GATEWAY_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
    "model": "gemini-neon",
    "thinking_level": 2,
    "messages": [{"role": "user", "content": "Reply with OK."}]
  }'

# Built-in CLI (supports stdin, text files, images, PDFs, and native media generation)
./target/release/gemini-gateway chat "Reply with OK." -m gemini-hydrogen
./target/release/gemini-gateway image "Minimal geometric lighthouse at dawn" -a 16:9 -o lighthouse.png
./target/release/gemini-gateway music "Ambient synthwave arpeggio" --format mp3 -o track.mp3
./target/release/gemini-gateway video "Ocean waves at golden hour" --format gif -o waves.gif
```

---

## Models, Media & Endpoints

### Chat & Reasoning Models

| Model ID | Context | Notes |
|---|---:|---|
| `gemini-neon` | 512K | Default flagship (`gemini-argon`, `gemini-4-neon`, `gemini-2.5-pro`, `gemini-auto`, `claude-sonnet*`, effort suffixes `-off`..`-max`); supports `native_search` (levels 0–2) and `native_youtube` (level 2) |
| `gemini-carbon` | 512K | Code & complex tasks (`gemini-4-carbon`, `claude-opus*`; eligible Pro/Ultra accounts) |
| `gemini-hydrogen` | 512K | Fast general model (`gemini-4-hydrogen`, `gemini-2.5-flash`, `claude-haiku*`); supports `native_search` & `native_youtube` (levels 0–2) |
| `gemini-flash-lite` | 128K | Lightweight fast model (`gemini-2.5-flash-lite`) |

### Native Media Models

| Endpoint / Tool | Models | Output & Input Capabilities |
|---|---|---|
| `POST /v1/images/generations` · `gemini_generate_image` | `nano-banana`, `nano-banana-pro`, `gemini-auto` | Image generation & I2I editing (`b64_json`, aspect ratios / OpenAI sizes, up to 4 reference images, shared blob cache) |
| `POST /v1/music/generations` · `gemini_generate_music` | `lyria`, `lyria-3.5`, `gemini-auto` | Native music generation (`mp3` audio or `mp4` track + optional `1024×1024` cover art) |
| `POST /v1/videos/generations` · `gemini_generate_video` | `veo`, `veo-3` | Native MP4 video & animated GIF (`16:9` / `9:16`, optional up to 3 reference images for I2V/R2V, paid Plus/Pro/Ultra accounts) |

### HTTP & MCP Endpoints

| Endpoint | Purpose |
|---|---|
| `GET /admin/` | Embedded Operations Console (8 views, hover-reveal sidebar, sticky frosted-glass breadcrumb header, light & dark themes, `?demo=1` preview) |
| `POST /v1/chat/completions` | OpenAI Chat Completions (JSON, SSE, structured outputs, nonce-isolated prompt tools, image/GIF/PDF/audio/short-video attachments) |
| `POST /v1/responses` | OpenAI Responses API (JSON & SSE, inline image/GIF & PDF `input_file`, `native_search` with citations) |
| `POST /v1/images/generations` | Native Nano Banana image generation & reference-image editing |
| `POST /v1/music/generations` | Native Lyria 3.5 music generation (`mp3`/`mp4`) |
| `POST /v1/videos/generations` | Native Veo MP4 video & animated GIF generation |
| `POST /v1/messages`, `/v1/messages/count_tokens` | Native Anthropic Messages API (`x-api-key`, SSE, `tool_use`, thinking deltas, image/PDF blocks) |
| `GET /v1beta/models`, `POST /v1beta/models/*:generateContent` | Gemini / Vertex AI REST & `:streamGenerateContent?alt=sse` (`x-goog-api-key`) |
| `GET /v1/models` | Advertised model catalog |
| `POST /mcp`, `GET /mcp`, `DELETE /mcp` | Stateful Streamable HTTP MCP (`2025-11-25`, `2025-06-18`, `2025-03-26`, `2024-11-05`): `ask_gemini`, `gemini_search`, `gemini_youtube`, `gemini_generate_image`, `gemini_generate_music`, `gemini_generate_video`, `gemini_quota`, `gemini_task_start` / `status` / `cancel` |
| `GET /sse`, `POST /messages` | Optional legacy MCP SSE transport |
| `GET /health`, `GET /ready` | Liveness and pool readiness probes |

---

## CLI Reference

| Command | Description |
|---|---|
| `gemini-gateway init` | Initialize private state directory (`~/.gemini-mcp`) |
| `gemini-gateway start [--daemon] [--auto-port] [--idle-timeout SECS]` | Start HTTP/2 gateway in foreground or background daemon mode |
| `gemini-gateway stop` / `restart` | Stop or restart background daemon via `gateway.pid` |
| `gemini-gateway login [--label NAME] [--url ORIGIN] [--accept-terms\|--no-accept-terms]` | Interactive Google OAuth sign-in (loopback or remote callback URL paste) |
| `gemini-gateway create-key [LABEL]` | Create and print a caller `gsk_` API key (server stopped) |
| `gemini-gateway setup-clients [--pi\|--opencode\|--codex\|--claude\|--cursor\|--relay\|--all] [--remove] [--use-env-ref]` | Auto-configure or clean up client configs atomically |
| `gemini-gateway launch <claude\|codex\|opencode\|pi> [--model M] [-- args...]` | Zero-mutation single-session client launcher |
| `gemini-gateway chat [PROMPT] [-m MODEL] [-f FILE] [-i IMG] [--pdf PDF] [--json]` | One-shot chat request with optional file, image, or PDF attachments |
| `gemini-gateway image [PROMPT] [-r/-i IMAGE]... [-a RATIO] [-m MODEL] [-o PATH\|-] [--force] [--json]` | Native Nano Banana image generation and editing via `/v1/images/generations` |
| `gemini-gateway music [PROMPT] [--format mp3\|mp4] [--cover PATH] [-o PATH\|-] [--force] [--json]` | Native Lyria 3.5 music generation via `/v1/music/generations` |
| `gemini-gateway video [PROMPT] [-r/-i IMAGE]... [-a 16:9\|9:16] [--format mp4\|gif] [--thumbnail PATH] [-o PATH\|-] [--force] [--json]` | Native Veo video and animated GIF generation via `/v1/videos/generations` |
| `gemini-gateway env [--shell\|--json\|--write]` | Print or write `0600` `gateway.env` |
| `gemini-gateway health` / `status` | Probe local `/health` (Docker `HEALTHCHECK`) or `/ready` |
| `gemini-gateway mcp` | Async concurrent stdio MCP bridge (`POST /mcp`, supports `notifications/cancelled`) |
| `gemini-gateway native-youtube [status\|on\|off\|default]` | Inspect or toggle Native YouTube analysis |
| `gemini-gateway import-profile` | Configure Google OAuth client profile JSON from stdin (server stopped) |
| `gemini-gateway --version` | Print package version (`0.1.0`) |

---

## Release Versioning & Automated Prebuilt Binaries

Prebuilt single-binary archives (macOS Universal arm64+x86_64 via `lipo`, macOS Apple Silicon, macOS Intel, Linux x86_64, Linux ARM64), `SHA256SUMS.txt`, and SLSA build provenance attestations are built and published automatically by [`.github/workflows/release.yml`](.github/workflows/release.yml) whenever a `vX.Y.Z` tag is pushed.

```bash
# Verify downloaded release archive checksum and SLSA build provenance
sha256sum -c SHA256SUMS.txt --ignore-missing
gh attestation verify gemini-gateway-v0.1.0-*.tar.gz --repo PyModel/gemini-mcp
```

Releases follow a sequential `0.Y.0` minor cadence: **`0.1.0` → `0.2.0` → `0.3.0` → `0.4.0` → …**

```bash
# Preview next release version (0.1.0 -> 0.2.0 -> 0.3.0 ...)
./scripts/release.sh --dry-run

# Bump workspace crates + badge, run fmt/clippy/test gates, and create local tag v0.Y.0
./scripts/release.sh --next

# Push commit and tag to trigger the automated cross-platform GitHub Release workflow
git push origin main --follow-tags
```

---

## Development

Use rustup from the workspace root. `rust-toolchain.toml` selects Rust 1.100.1, rustfmt and Clippy.
Install the minimum supported toolchains once, then run the same checks as CI.

```bash
rustup toolchain install 1.88.0 1.89.0 --profile minimal
./scripts/check.sh
cargo build --release --locked --bin gemini-gateway
```

The script checks source size (1,000-line cap), formatting, compilation, Clippy (`-D warnings` on default and `--all-features`), `cargo-deny`, rustdoc, and workspace tests across default, `--no-default-features`, and `--all-features`, then verifies MSRV `1.88.0` on the helper crates and `1.89.0` on `gemini-gateway`.
See [AGENTS.md](AGENTS.md) for focused test targets and development contracts.

## License

[MIT](LICENSE)

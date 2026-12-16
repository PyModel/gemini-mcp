<p align="center">
  <img src="assets/banner.svg" alt="Gemini-mcp — Standalone Pure Rust HTTP/2 Gateway, OpenAI API, and MCP Server" width="100%">
</p>

<p align="center">
  <img src="https://img.shields.io/badge/Version-v0.1.0-3b82f6?style=flat-square" alt="Version v0.1.0">
  <img src="https://img.shields.io/badge/Rust-1.89%2B-f74c00?style=flat-square&logo=rust&logoColor=white" alt="Rust 1.89+">
  <img src="https://img.shields.io/badge/unsafe__code-forbid-10b981?style=flat-square" alt="unsafe_code = forbid">
  <img src="https://img.shields.io/badge/TLS-rustls%20%2B%20ring%20(Zero%20OpenSSL)-6366f1?style=flat-square" alt="Zero OpenSSL">
  <img src="https://img.shields.io/badge/Protocol-HTTP%2F2%20%7C%20OpenAI%20%7C%20Anthropic%20%7C%20Vertex%20%7C%20MCP-02b8cc?style=flat-square" alt="HTTP/2 | OpenAI | Anthropic | Vertex | MCP">
  <img src="https://img.shields.io/badge/License-MIT-8b5cf6?style=flat-square" alt="MIT License">
</p>

---

**Gemini-mcp** is a single-binary pure Rust gateway (`gemini-gateway`) that exposes Google Gemini over **OpenAI-compatible**, **Anthropic Messages**, and **Vertex / Gemini** APIs, a **Streamable HTTP & legacy SSE MCP server**, a **concurrent stdio MCP bridge**, and an **embedded Admin UI** — with zero Node.js runtime and zero OpenSSL C dependencies.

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
2. Initialize   ./target/release/gemini-gateway init
                    │
3. Start        ./target/release/gemini-gateway start        (or: start --daemon)
                    │
4. Sign in      Open http://127.0.0.1:47821/admin/  →  Click "Google sign-in"
                    │
5. Mint key     API keys → Create key  →  Copy gsk_...
                    │
6. Connect      Run setup-clients --all, launch <client>, or point any SDK at :47821
```

---

## Admin Console Screenshots

> Real captures from the embedded Operations Console (`http://127.0.0.1:47821/admin/`) with account emails blurred.

### Multi-Account Pool & Live Google Quota Snapshots
<p align="center">
  <img src="assets/admin-accounts.png" alt="Gemini-mcp Admin UI — Multi-account pool, official Ultra tier badges, live quota bars, terms status, and failover banner" width="100%">
</p>

### Account Inspector Drawer (Live Quota Windows & Unit Budgets)
<p align="center">
  <img src="assets/admin-account-drawer.png" alt="Gemini-mcp Admin UI — Account detail drawer with live Google usage windows and remaining budgets" width="100%">
</p>

<details>
<summary>More Admin UI views (Overview, API Keys, Live Test Request Playground, Settings)</summary>

#### Operations Overview & Per-Model Reliability
<p align="center">
  <img src="assets/admin-overview.png" alt="Gemini-mcp Admin UI — Operations overview and per-model traffic and reliability cards" width="100%">
</p>

#### API Keys & Endpoint Copy Bar
<p align="center">
  <img src="assets/admin-keys.png" alt="Gemini-mcp Admin UI — API keys management and OpenAI / MCP endpoint bar" width="100%">
</p>

#### Live Test Request Playground
<p align="center">
  <img src="assets/admin-playground.png" alt="Gemini-mcp Admin UI — Live test request playground with gemini-neon HTTP 200 completion" width="100%">
</p>

#### Resource Limits & Gateway Settings
<p align="center">
  <img src="assets/admin-settings.png" alt="Gemini-mcp Admin UI — Resource limits, queue, and retry settings" width="100%">
</p>

</details>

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
2. Build, initialize, and start:
   ```bash
   git clone <repo-url> gemini-mcp
   cd gemini-mcp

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
2. Install Rust, build, initialize, and start:
   ```bash
   curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh
   source "$HOME/.cargo/env"

   git clone <repo-url> gemini-mcp
   cd gemini-mcp

   cargo build --release --locked --bin gemini-gateway
   ./target/release/gemini-gateway init
   ./target/release/gemini-gateway start --daemon
   ```
3. **Headless Linux server over SSH (two sign-in options):**
   - **SSH tunnel (easiest):**
     ```bash
     ssh -L 47821:127.0.0.1:47821 -L 18765:127.0.0.1:18765 user@your-linux-host
     ```
     Then open `http://127.0.0.1:47821/admin/` in your local browser and click **Google sign-in**.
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

   git clone <repo-url> ~/gemini-mcp
   cd ~/gemini-mcp
   cargo build --release --locked --bin gemini-gateway
   ./target/release/gemini-gateway init
   ./target/release/gemini-gateway start --daemon
   ```
3. Open `http://127.0.0.1:47821/admin/` in Chrome, Edge, or Brave on Windows.

#### Option B: Docker Compose (Windows, Linux, or macOS)
Use the included `Dockerfile` and hardened `compose.yaml` (`read_only: true`, `cap_drop: [ALL]`):

```bash
cp .env.example .env && chmod 600 .env
# Edit .env and set GATEWAY_ADMIN_PASSWORD (12-256 characters; required for container bind)
docker compose up --build -d
```
On Windows PowerShell:
```powershell
Copy-Item .env.example .env
# Edit .env and set GATEWAY_ADMIN_PASSWORD (12-256 characters)
docker compose up --build -d
```
Then open `http://127.0.0.1:47821/admin/` (or run `docker compose exec gateway gemini-gateway login --url http://127.0.0.1:47821`).

> **Native Win32 note:** Native Windows builds without WSL2 or Docker currently hit three Unix-only paths: `app/src/gateway/state/fs_guard.rs` opens the state directory handle directly for locking, `state.rs` / `setup_clients_extra.rs` read `HOME` instead of `USERPROFILE`, and `cli_daemon.rs` stops PIDs only on `#[cfg(unix)]`. Use **WSL2** or **Docker** on Windows.

---

## First-Time Setup & Multi-Account Pool

1. Configure your Google OAuth client profile using either method:
   - **Environment / `.env` (recommended):** copy `.env.example` to `.env`, run `chmod 600 .env`, and set `GATEWAY_OAUTH_CLIENT_ID` and `GATEWAY_OAUTH_CLIENT_SECRET` (optionally `GATEWAY_OAUTH_SCOPES`), then start or restart the gateway.
   - **Persisted state JSON (server stopped):** pipe a validated profile object (`context: 2`, `enableFst: true`, `clientId`, `clientSecret`, `scopes`) into `./target/release/gemini-gateway import-profile < profile.json`.
2. Open **`http://127.0.0.1:47821/admin/`** and go to **Accounts**.
3. Click **Google sign-in** and complete Google login/MFA in the browser tab.
4. Click **Test** on the account card to verify live upstream connectivity.
   - If Google returns `403 NATIVE_TERMS_REQUIRED` (`grpc-status: 9`), open `https://gemini.google.com/` signed into that Google account, accept Google's Gemini Terms once, and click **Test** again.
5. Repeat **Google sign-in** to add multiple accounts:
   - Equal-priority healthy accounts spread concurrent requests automatically via live `inFlight` tracking.
   - Quota, terms, auth, and transient upstream failures automatically fail over across both non-streaming and streaming endpoints (OpenAI, Anthropic, Vertex, MCP) and record persisted cooldowns.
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

# Or via the built-in CLI (supports stdin and --file text/image/PDF attachments)
./target/release/gemini-gateway chat "Reply with OK." -m gemini-hydrogen
```

---

## Models & Endpoints

| Model ID | Context | Notes |
|---|---:|---|
| `gemini-neon` | 512K | Default flagship (`gemini-argon` alias and effort suffixes `-off`..`-max` supported) |
| `gemini-carbon` | 512K | Code & complex tasks (eligible Pro/Ultra accounts) |
| `gemini-hydrogen` | 512K | Fast general model; supports `native_search` & `native_youtube` |
| `gemini-flash-lite` | 128K | Lightweight fast model |

| Endpoint | Purpose |
|---|---|
| `GET /admin/` | Embedded English-only Operations Console |
| `POST /v1/chat/completions` | OpenAI Chat Completions (JSON, SSE, structured outputs, nonce-isolated prompt tools, image/GIF/PDF/audio/video attachments) |
| `POST /v1/responses` | OpenAI Responses API (JSON & SSE, inline image/GIF & PDF `input_file`) |
| `POST /v1/images/generations` | Native Nano Banana image generation & I2I editing (up to 4 reference images, `b64_json`, origin-pinned downloads) |
| `POST /v1/music/generations` | Native Lyria 3.5 music generation (`mp3`/`mp4`, optional `1024x1024` cover art) |
| `POST /v1/videos/generations` | Native Veo MP4 video & animated GIF generation (`16:9`/`9:16`, up to 3 reference images, paid Plus/Pro/Ultra accounts) |
| `POST /v1/messages`, `/v1/messages/count_tokens` | Native Anthropic Messages API (`x-api-key`, SSE, `tool_use`, thinking deltas, image/PDF blocks) |
| `GET /v1beta/models`, `POST /v1beta/models/*:generateContent` | Gemini / Vertex AI REST & `:streamGenerateContent?alt=sse` (`x-goog-api-key`) |
| `GET /v1/models` | Advertised model catalog |
| `POST /mcp`, `GET /mcp`, `DELETE /mcp` | Stateful Streamable HTTP MCP (protocol revisions up to `2025-11-25`: `ask_gemini`, `gemini_search`, `gemini_generate_image`, `gemini_generate_music`, `gemini_generate_video`, `gemini_youtube`, `gemini_quota`, `gemini_task_start`/`status`/`cancel`) |
| `GET /sse`, `POST /messages` | Optional legacy MCP SSE transport |
| `GET /health`, `GET /ready` | Liveness and pool readiness probes |

---

## CLI Reference

| Command | Description |
|---|---|
| `gemini-gateway init` | Initialize private state directory (`~/.gemini-mcp`) |
| `gemini-gateway start [--daemon] [--auto-port] [--idle-timeout SECS]` | Start HTTP/2 gateway in foreground or background daemon mode |
| `gemini-gateway stop` / `restart` | Stop or restart background daemon via `gateway.pid` |
| `gemini-gateway login [--label NAME] [--url ORIGIN]` | Interactive Google OAuth sign-in (loopback or remote callback URL paste) |
| `gemini-gateway create-key [LABEL]` | Create and print a caller `gsk_` API key (server stopped) |
| `gemini-gateway setup-clients [--pi\|--opencode\|--codex\|--claude\|--cursor\|--relay\|--all] [--remove] [--use-env-ref]` | Auto-configure or clean up client configs atomically |
| `gemini-gateway launch <claude\|codex\|opencode\|pi> [--model M] [-- args...]` | Zero-mutation single-session client launcher |
| `gemini-gateway chat [PROMPT] [-m MODEL] [-f FILE] [--json]` | One-shot chat request via the local gateway |
| `gemini-gateway image [PROMPT] [-r/-i IMAGE]... [-a RATIO] [-o PATH] [--force] [--json]` | Native Nano Banana image generation and editing via `/v1/images/generations` |
| `gemini-gateway music [PROMPT] [--format mp3\|mp4] [--cover PATH] [-o PATH] [--force] [--json]` | Native Lyria 3.5 music generation via `/v1/music/generations` |
| `gemini-gateway video [PROMPT] [-r/-i IMAGE]... [-a 16:9\|9:16] [--format mp4\|gif] [--thumbnail PATH] [-o PATH] [--force] [--json]` | Native Veo video and animated GIF generation via `/v1/videos/generations` |
| `gemini-gateway env [--shell\|--json\|--write]` | Print or write `0600` `gateway.env` |
| `gemini-gateway health` / `status` | Probe local `/health` (Docker `HEALTHCHECK`) or `/ready` |
| `gemini-gateway mcp` | Async concurrent stdio MCP bridge (`POST /mcp`, supports `notifications/cancelled`) |
| `gemini-gateway native-youtube [status\|on\|off\|default]` | Inspect or toggle Native YouTube analysis |
| `gemini-gateway import-profile` | Configure Google OAuth client profile JSON from stdin (server stopped) |
| `gemini-gateway --version` | Print package version (`0.1.0`) |

---

## Release Versioning

Releases follow a sequential `0.Y.0` minor cadence: **`0.1.0` → `0.2.0` → `0.3.0` → `0.4.0` → …**

```bash
# Preview next release version (0.1.0 -> 0.2.0 -> 0.3.0 ...)
./scripts/release.sh --dry-run

# Bump workspace crates + badge, run fmt/clippy/test gates, and create local tag v0.Y.0
./scripts/release.sh --next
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

The script checks source size, formatting, compilation and Clippy. It tests default, disabled and all features,
then tests the helpers on Rust 1.88 and the gateway on Rust 1.89.
See [AGENTS.md](AGENTS.md) for focused tests and optional Node comparisons.

## License

[MIT](LICENSE)

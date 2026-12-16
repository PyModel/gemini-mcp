<p align="center">
  <img src="assets/banner.svg" alt="Gemini-mcp" width="100%">
</p>

<p align="center">
  <img src="https://img.shields.io/badge/Version-v0.1.0-3b82f6?style=flat-square" alt="Version v0.1.0">
  <a href="https://pymodel.github.io/gemini-mcp/"><img src="https://img.shields.io/badge/Docs-GitHub%20Pages-0068df?style=flat-square" alt="Documentation"></a>
  <img src="https://img.shields.io/badge/Rust-1.89%2B-f74c00?style=flat-square&logo=rust&logoColor=white" alt="Rust 1.89+">
  <img src="https://img.shields.io/badge/unsafe__code-forbid-10b981?style=flat-square" alt="unsafe_code = forbid">
  <img src="https://img.shields.io/badge/TLS-rustls%20%2B%20ring-6366f1?style=flat-square" alt="rustls + ring">
  <img src="https://img.shields.io/badge/License-MIT-8b5cf6?style=flat-square" alt="MIT License">
</p>

<p align="center">
  <img src="https://img.shields.io/badge/Gemini-Neon-2563eb?style=flat-square" alt="Gemini Neon">
  <img src="https://img.shields.io/badge/Gemini-Argon-0284c7?style=flat-square" alt="Gemini Argon">
  <img src="https://img.shields.io/badge/Gemini-Carbon-7c3aed?style=flat-square" alt="Gemini Carbon">
  <img src="https://img.shields.io/badge/Gemini-Hydrogen-059669?style=flat-square" alt="Gemini Hydrogen">
  <img src="https://img.shields.io/badge/Gemini-Flash%20Lite-0d9488?style=flat-square" alt="Gemini Flash Lite">
  <img src="https://img.shields.io/badge/Media-Nano%20Banana%20%7C%20Lyria%203.5%20%7C%20Veo-d97706?style=flat-square" alt="Nano Banana | Lyria 3.5 | Veo">
  <img src="https://img.shields.io/badge/APIs-OpenAI%20%7C%20Anthropic%20%7C%20Vertex%20%7C%20MCP%202025--11--25-4f46e5?style=flat-square" alt="OpenAI | Anthropic | Vertex | MCP 2025-11-25">
</p>

---

If you pay for Google AI Plus, Pro, or Ultra, your **Gemini web app quota** sits in a separate bucket from Antigravity and developer API limits. When Antigravity runs dry, that web app quota usually sits idle.

**Gemini-mcp** lets you use your Gemini web app quota down to the last drop from your coding agents, editors, scripts, and MCP tools. It compiles into one pure-Rust binary (`gemini-gateway`) with no Node.js runtime and no OpenSSL. Connect one or more Google accounts, track live remaining quota in the local dashboard, spread concurrent requests across accounts, and fail over automatically when an account cools down.

Every connected account is exposed locally over **OpenAI** (`/v1/chat/completions`, `/v1/responses`), **Anthropic** (`/v1/messages`), **Vertex / Gemini** (`/v1beta/models`), **native media** (Nano Banana images, Lyria 3.5 music, Veo video and animated GIFs), and **MCP** (`2025-11-25` Streamable HTTP, SSE, and stdio).

**Docs:** [pymodel.github.io/gemini-mcp](https://pymodel.github.io/gemini-mcp/) · **Releases:** [v0.1.0](https://github.com/PyModel/gemini-mcp/releases/tag/v0.1.0)

> **Disclaimer — Use at Your Own Risk**
>
> This is an independent open-source project and is not affiliated with, endorsed by, or sponsored by Google LLC, OpenAI, or Anthropic. The software is provided "AS IS" without warranty of any kind. Use it at your own risk.
>
> You are responsible for following Google's Terms of Service, usage limits, privacy rules, and local laws. Upstream protocols, model access, and quotas can change or break without notice, and misuse can lead to rate limits or account restrictions. Check your authentication, loopback binding, TLS proxy, and API key settings before exposing the gateway outside localhost.

---

## How It Works

```text
1. Install      Download a verified binary (Homebrew, install.sh, install.ps1) or build with Cargo
                    │
2. Configure    Set GATEWAY_OAUTH_CLIENT_ID & GATEWAY_OAUTH_CLIENT_SECRET in a 0600 .env file
                (or pipe a profile JSON into `gemini-gateway import-profile`)
                    │
3. Start        gemini-gateway init
                gemini-gateway start  (leave this window open)
                    │
4. Sign in      Open http://127.0.0.1:47821/admin/ → click "+ Add account"
                    │
5. Create key   Go to API keys → Create key → copy gsk_...
                    │
6. Connect      Run `gemini-gateway setup-clients --all`, `launch <client>`, or point any SDK at :47821
```

---

## Admin Dashboard

The binary embeds a local web console at `http://127.0.0.1:47821/admin/` (previewable with synthetic data at `?demo=1`).

<p align="center">
  <img src="assets/admin-accounts.png" alt="Admin Dashboard" width="100%">
</p>

<details>
<summary>More views (Overview, Requests, Sessions, API keys, Client setup, Test request, Settings)</summary>

#### Overview
<p align="center">
  <img src="assets/admin-overview.png" alt="Overview view" width="100%">
</p>

#### Requests
<p align="center">
  <img src="assets/admin-requests.png" alt="Requests view" width="100%">
</p>

#### Sessions
<p align="center">
  <img src="assets/admin-sessions.png" alt="Sessions view" width="100%">
</p>

#### API keys
<p align="center">
  <img src="assets/admin-keys.png" alt="API keys view" width="100%">
</p>

#### Client setup
<p align="center">
  <img src="assets/admin-clients.png" alt="Client setup view" width="100%">
</p>

#### Test request
<p align="center">
  <img src="assets/admin-playground.png" alt="Test request view" width="100%">
</p>

#### Settings
<p align="center">
  <img src="assets/admin-settings.png" alt="Settings view" width="100%">
</p>

</details>

---

## Quick Install

Prebuilt binaries are published on [GitHub Releases](https://github.com/PyModel/gemini-mcp/releases) with SHA-256 checksums (`sha256.sum` for `v0.2.0+` via `cargo-dist`; `SHA256SUMS.txt` for `v0.1.0`) and SLSA build provenance attestations. No Rust toolchain is required.

### macOS & Linux

```bash
# Verified one-line installer (checks SHA256SUMS.txt automatically)
curl -fsSL https://pymodel.github.io/gemini-mcp/install.sh | sh

# macOS combined Apple Silicon + Intel universal binary:
curl -fsSL https://pymodel.github.io/gemini-mcp/install.sh | sh -s -- --universal
```

Or install with Homebrew (macOS and Linuxbrew):

```bash
brew tap PyModel/tap
brew install gemini-gateway
```

### Windows

For Windows without WSL or Docker, see [Native Windows x64](#native-windows-x64). The v0.1.0 release has no Windows binary.

```powershell
# Works in Windows PowerShell 5.1 and PowerShell 7+.
# Auto-selects a user glibc WSL2 distro (skipping docker-desktop and nod-<12 hex digits>) or prepares Docker Compose.
# Downloads and SHA-256 verifies on Windows, so WSL does not need curl.
irm https://pymodel.github.io/gemini-mcp/install.ps1 | iex
```

To pass options with the one-liner, use a scriptblock or environment variables (`GEMINI_GATEWAY_INSTALL_MODE`, `GEMINI_GATEWAY_WSL_DISTRO`, `GEMINI_GATEWAY_VERSION`):

```powershell
& ([scriptblock]::Create((irm https://pymodel.github.io/gemini-mcp/install.ps1))) -Mode wsl -Distro Ubuntu
```

For the first WSL2 start, [configure Google sign-in](#oauth-setup--multi-account-pool) and follow the printed commands. Run `start` in the foreground and leave that window open.
Check `Invoke-RestMethod http://127.0.0.1:47821/health` from another Windows PowerShell window before opening the Admin UI.
A successful daemon start confirms that the gateway answered inside Linux at that time. A WSL shutdown stops the gateway.

### Verify Release Downloads

```bash
# v0.2.0+ (cargo-dist)
sha256sum -c sha256.sum --ignore-missing
gh attestation verify gemini-gateway-*.tar.gz --repo PyModel/gemini-mcp

# v0.1.0
sha256sum -c SHA256SUMS.txt --ignore-missing
gh attestation verify gemini-gateway-v0.1.0-*.tar.gz --repo PyModel/gemini-mcp
```

---

## Building from Source & Docker

- **Minimum Rust:** `1.89.0` (`rust-toolchain.toml` pins `1.100.1` with `clippy` and `rustfmt`)
- **Default gateway address:** `http://127.0.0.1:47821`
- **OAuth loopback callback port:** `127.0.0.1:18765`
- **Private state directory:** `~/.gemini-mcp` (`0700` dir, `0600` `state.json`; override with `GATEWAY_DATA_DIR`)

### Native Windows x64

Install Git and Rust with the MSVC toolchain. Select **Desktop development with C++** in Visual Studio Build Tools, including the Windows SDK.
Run each command separately in Windows PowerShell 5.1 or PowerShell 7. Stop if any command fails.

```powershell
git clone https://github.com/PyModel/gemini-mcp.git
Set-Location gemini-mcp
cargo build --release --locked --bin gemini-gateway
.\target\release\gemini-gateway.exe init
.\target\release\gemini-gateway.exe start
```

Keep that window open. Run `Invoke-RestMethod http://127.0.0.1:47821/health` in another PowerShell window.
When the status is `ok`, open <http://127.0.0.1:47821/admin/>. [Configure the OAuth profile](#oauth-setup--multi-account-pool) before signing in.

### macOS & Linux

```bash
git clone https://github.com/PyModel/gemini-mcp.git
cd gemini-mcp

cp .env.example .env && chmod 600 .env
# Add GATEWAY_OAUTH_CLIENT_ID and GATEWAY_OAUTH_CLIENT_SECRET to .env

cargo build --release --locked --bin gemini-gateway
./target/release/gemini-gateway init

# Foreground (Ctrl+C drains cleanly) or background daemon
./target/release/gemini-gateway start --daemon
```

On a headless Linux server over SSH, either forward ports locally (`ssh -L 47821:127.0.0.1:47821 -L 18765:127.0.0.1:18765 user@host`) or run `./target/release/gemini-gateway login --url http://127.0.0.1:47821` and paste the callback URL into your terminal.

Optional `systemd` user service (`~/.config/systemd/user/gemini-gateway.service`):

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

### Docker Compose (Windows, Linux, macOS)

The included `Dockerfile` and `compose.yaml` run read-only with `cap_drop: [ALL]`:

```bash
cp .env.example .env && chmod 600 .env
# Set GATEWAY_ADMIN_PASSWORD (12-256 chars), GATEWAY_OAUTH_CLIENT_ID, and GATEWAY_OAUTH_CLIENT_SECRET
docker compose up --build -d
```

Then open `http://127.0.0.1:47821/admin/` or sign in via `docker compose exec gateway gemini-gateway login --url http://127.0.0.1:47821`.

> **Native Windows note:** `gemini-gateway` also compiles and tests natively on `x86_64-pc-windows-msvc` using `USERPROFILE` home resolution, safe Rust `File::try_lock` (`LockFileEx`) state locking, and detached Win32 daemon spawning. For strict POSIX `0700`/`0600` secret permissions, use WSL2 or Docker on Windows.

---

## OAuth Setup & Multi-Account Pool

The installer and `init` do not provision an OAuth client. If the gateway returns `OAUTH_PROFILE_REQUIRED` (HTTP 409), it has not started Google sign-in. Use a client authorized for the gateway’s `https://www.googleapis.com/auth/flexible-api` scope and loopback callback. A Gemini API key cannot replace this profile.

For WSL, use a distribution you control. After `init`, create a private `~/.gemini-mcp/.env` inside that distribution with mode `0600`. Set `GATEWAY_OAUTH_CLIENT_ID` and `GATEWAY_OAUTH_CLIENT_SECRET` in this file. Stop the foreground gateway with Ctrl+C. Start it from PowerShell with the same distribution and Linux user. Replace `Ubuntu` with your distribution name.

```powershell
wsl.exe -d Ubuntu -e sh -c 'GATEWAY_ENV_FILE=~/.gemini-mcp/.env ~/.local/bin/gemini-gateway start'
```

Without `GATEWAY_ENV_FILE`, the gateway looks for `.env` in its working directory. Keep credentials out of shell commands and chat.

Other ways to configure the gateway are listed below.

1. Choose one OAuth profile source:
   - **Environment / `.env`:** Copy `.env.example` to `.env`, run `chmod 600 .env`, set `GATEWAY_OAUTH_CLIENT_ID` and `GATEWAY_OAUTH_CLIENT_SECRET` (plus optional `GATEWAY_OAUTH_SCOPES`), and start or restart the gateway. Runtime env credentials stay in memory and are never written to `state.json`.
   - **Persisted state JSON (server stopped):** Pipe a profile JSON (`context: 2`, `enableFst: true`, `clientId`, `clientSecret`, `scopes`) into `gemini-gateway import-profile < profile.json`.
2. Open `http://127.0.0.1:47821/admin/` and click **+ Add account** to complete Google sign-in and MFA.
3. Click **Test model** on the account card (or open **Details** to check live quota windows). If Google returns `403 NATIVE_TERMS_REQUIRED` (`grpc-status: 9`), accept Gemini Terms from the account card or on `https://gemini.google.com/` and test again.
4. Add as many accounts as you want. Healthy accounts with the same priority split concurrent traffic automatically using live `inFlight` counts. Confirmed Free and Plus accounts stay out of `gemini-neon` and `gemini-carbon` routing while remaining available for `gemini-hydrogen` and `gemini-flash-lite`. Quota errors, auth errors, and transient upstream failures trigger automatic failover and persisted cooldowns.
5. Open **API keys → Create key** (or run `gemini-gateway create-key "My Client"` while stopped) to get your `gsk_...` bearer key.

---

## Connect Your Clients

### Automatic Config or One-Session Launch

Write client configs atomically without wiping your existing entries:

```bash
gemini-gateway setup-clients --all
# Or pick specific clients:
# gemini-gateway setup-clients --pi --opencode --codex --claude --cursor --relay
# gemini-gateway setup-clients --opencode --use-env-ref
# Remove managed entries cleanly:
# gemini-gateway setup-clients --all --remove
```

Or launch a single session without touching any dotfiles:

```bash
gemini-gateway launch pi
gemini-gateway launch claude
gemini-gateway launch codex
gemini-gateway launch opencode
```

### Pi Coding Agent (Manual)

Add under `"providers"` in `~/.pi/agent/models.json`:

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

Add under `"mcpServers"` in `~/.pi/agent/mcp.json`:

```json
"gemini-mcp": {
  "type": "http",
  "url": "http://127.0.0.1:47821/mcp",
  "headers": { "Authorization": "Bearer gsk_YOUR_KEY" },
  "exposure": "direct",
  "timeout": 300
}
```

### OpenCode

Add under `"mcp.servers"` in `~/.config/opencode/opencode.json`:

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
      "command": "/absolute/path/to/gemini-gateway",
      "args": ["mcp"],
      "env": {
        "GEMINI_GATEWAY_URL": "http://127.0.0.1:47821",
        "GEMINI_GATEWAY_API_KEY": "gsk_YOUR_KEY"
      }
    }
  }
}
```

### cURL & One-Shot CLI

```bash
curl http://127.0.0.1:47821/v1/chat/completions \
  -H "Authorization: Bearer $GEMINI_GATEWAY_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
    "model": "gemini-neon",
    "thinking_level": 2,
    "messages": [{"role": "user", "content": "Reply with OK."}]
  }'

# One-shot CLI for chat, PDFs, images, music, and video/GIF
gemini-gateway chat "Summarize this file" --pdf report.pdf -m gemini-hydrogen
gemini-gateway image "Minimal geometric lighthouse at dawn" -a 16:9 -o lighthouse.png
gemini-gateway music "Ambient synthwave arpeggio" --format mp3 --cover cover.png -o track.mp3
gemini-gateway video "Ocean waves at golden hour" --format gif -o waves.gif
```

---

## Models, Media & Endpoints

### Chat & Reasoning Models

| Model ID | Context | Notes |
|---|---:|---|
| `gemini-neon` | 512K | Default flagship (`gemini-argon`, `gemini-4-neon`, `gemini-2.5-pro`, `gemini-auto`, `claude-sonnet*`, effort suffixes `-off`..`-max`); supports `native_search` (levels 0–2) and `native_youtube` (level 2) |
| `gemini-carbon` | 512K | Coding and harder reasoning (`gemini-4-carbon`, `claude-opus*`; eligible Pro/Ultra accounts) |
| `gemini-hydrogen` | 512K | Fast everyday model (`gemini-4-hydrogen`, `gemini-2.5-flash`, `claude-haiku*`); default for `gemini_search` and `native_youtube` (levels 0–2) |
| `gemini-flash-lite` | 128K | Low-latency lightweight model (`gemini-2.5-flash-lite`) |

### Native Media Models

| Endpoint / MCP Tool | Models | Output & Input |
|---|---|---|
| `POST /v1/images/generations` · `gemini_generate_image` | `nano-banana`, `nano-banana-pro`, `gemini-auto` | Image generation and I2I editing (`b64_json`, aspect ratios or OpenAI sizes, up to 4 reference images, shared blob cache) |
| `POST /v1/music/generations` · `gemini_generate_music` | `lyria`, `lyria-3.5`, `gemini-auto` | MP3 audio or MP4 tracks with optional 1024×1024 cover art |
| `POST /v1/videos/generations` · `gemini_generate_video` | `veo`, `veo-3` | MP4 video or animated GIF89a (`16:9` / `9:16`, up to 3 reference images for I2V/R2V, paid Plus/Pro/Ultra accounts) |

### HTTP & MCP Routes

| Endpoint | Purpose |
|---|---|
| `GET /admin/` | Embedded local dashboard (8 views, light and dark themes, `?demo=1` preview) |
| `POST /v1/chat/completions` | OpenAI Chat Completions (JSON, SSE, structured outputs, nonce-isolated tools, image/GIF/PDF/audio/short-video inputs) |
| `POST /v1/responses` | OpenAI Responses API (JSON & SSE, inline images/GIFs, PDF `input_file`, `native_search` with citations) |
| `POST /v1/images/generations` | Nano Banana image generation and editing |
| `POST /v1/music/generations` | Lyria 3.5 music generation (`mp3` / `mp4`) |
| `POST /v1/videos/generations` | Veo MP4 video and animated GIF generation |
| `POST /v1/messages`, `/v1/messages/count_tokens` | Anthropic Messages API (`x-api-key`, SSE, `tool_use`, thinking deltas, image/PDF blocks) |
| `GET /v1beta/models`, `POST /v1beta/models/*:generateContent` | Gemini / Vertex AI REST and `:streamGenerateContent?alt=sse` (`x-goog-api-key`) |
| `GET /v1/models` | Advertised model list |
| `POST /mcp`, `GET /mcp`, `DELETE /mcp` | Streamable HTTP MCP (`2025-11-25`, `2025-06-18`, `2025-03-26`, `2024-11-05`): `ask_gemini`, `gemini_search`, `gemini_youtube`, `gemini_generate_image`, `gemini_generate_music`, `gemini_generate_video`, `gemini_quota`, `gemini_task_start` / `status` / `cancel` |
| `GET /sse`, `POST /messages` | Legacy MCP SSE transport |
| `GET /health`, `GET /ready` | Liveness and pool readiness probes |

---

## CLI Reference

| Command | Description |
|---|---|
| `gemini-gateway init` | Initialize private state directory (`~/.gemini-mcp`) |
| `gemini-gateway start [--daemon] [--auto-port] [--idle-timeout SECS]` | Start gateway in foreground or background daemon mode |
| `gemini-gateway stop` / `restart` | Stop or restart background daemon via `gateway.pid` |
| `gemini-gateway login [--label NAME] [--url ORIGIN] [--accept-terms\|--no-accept-terms]` | Interactive Google OAuth sign-in (loopback or callback URL paste) |
| `gemini-gateway create-key [LABEL]` | Create and print a caller `gsk_` API key (server stopped) |
| `gemini-gateway setup-clients [--pi\|--opencode\|--codex\|--claude\|--cursor\|--relay\|--all] [--remove] [--use-env-ref]` | Write or remove client configs atomically |
| `gemini-gateway launch <claude\|codex\|opencode\|pi> [--model M] [-- args...]` | One-session client launcher without modifying dotfiles |
| `gemini-gateway chat [PROMPT] [-m MODEL] [-f FILE] [-i IMG] [--pdf PDF] [--json]` | One-shot chat request with optional file, image, or PDF attachments |
| `gemini-gateway image [PROMPT] [-r/-i IMAGE]... [-a RATIO] [-m MODEL] [-o PATH\|-] [--force] [--json]` | Nano Banana image generation and editing |
| `gemini-gateway music [PROMPT] [--format mp3\|mp4] [--cover PATH] [-o PATH\|-] [--force] [--json]` | Lyria 3.5 music generation |
| `gemini-gateway video [PROMPT] [-r/-i IMAGE]... [-a 16:9\|9:16] [--format mp4\|gif] [--thumbnail PATH] [-o PATH\|-] [--force] [--json]` | Veo video and animated GIF generation |
| `gemini-gateway env [--shell\|--json\|--write]` | Print or write `0600` `gateway.env` |
| `gemini-gateway health` / `status` | Probe `/health` or `/ready` |
| `gemini-gateway mcp` | Concurrent stdio MCP bridge to `POST /mcp` |
| `gemini-gateway native-youtube [status\|on\|off\|default]` | Inspect or toggle Native YouTube analysis |
| `gemini-gateway import-profile` | Configure Google OAuth client profile JSON from stdin (server stopped) |
| `gemini-gateway --version` | Print package version (`0.1.0`) |

---

## Workspace & Security

| Crate | MSRV | Role |
|---|---|---|
| `app` (`gemini-gateway`) | `1.89` | HTTP/2 gateway binary, protocol translators, media pipelines, MCP server, CLI, and embedded dashboard |
| `openai-usage-rs` | `1.88` | Token and image usage accounting |
| `prompt-tool-schema-rs` | `1.88` | Prompt-tool JSON Schema compiler and strict argument validator |

The workspace forbids `unsafe` code (`#![forbid(unsafe_code)]`), uses `rustls` + `ring` instead of OpenSSL, checks dependencies and licenses with `cargo-deny`, stores state in `0700`/`0600` paths locked with `flock`, validates all media bytes before upload, pins media download origins against SSRF, and supports global IP Fail2Ban plus expiring HMAC tokens (`gskt1.*`).

---

## Release Cadence & Development

Releases advance in `0.Y.0` steps (`0.1.0` → `0.2.0` → `0.3.0` ...). Multi-platform CI runs in `.github/workflows/ci.yml` across `ubuntu-24.04`, `macos-15`, and `windows-latest` with `dtolnay/rust-toolchain` and `Swatinem/rust-cache`. Pushing a `vX.Y.Z` tag runs the `cargo-dist`-generated `.github/workflows/release.yml` (`dist-workspace.toml`) to build macOS (`aarch64`/`x86_64`), static Linux `musl` and `gnu` (`x86_64`/`aarch64`), and native Windows (`x86_64-pc-windows-msvc`) archives, generate shell/PowerShell/Homebrew installers and `sha256.sum`, sign GitHub SLSA attestations, and publish the GitHub Release.

```bash
# Preview the cargo-dist release plan locally
dist plan

# Preview or cut the next local release commit + tag
./scripts/release.sh --dry-run
./scripts/release.sh --next
git push origin main --follow-tags
```

Run the full local gate (identical to CI):

```bash
rustup toolchain install 1.88.0 1.89.0 --profile minimal
./scripts/check.sh
cargo build --profile dist --locked --bin gemini-gateway
```

`./scripts/check.sh` enforces the 1,000-line file cap, `rustfmt`, Clippy (`-D warnings` on default and `--all-features`), `cargo-deny`, rustdoc, workspace tests across default/`--no-default-features`/`--all-features`, and MSRV `1.88.0`/`1.89.0`. See [AGENTS.md](AGENTS.md) for targeted test commands.

## License

[MIT](LICENSE)

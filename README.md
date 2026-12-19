<p align="center">
  <img src="assets/banner.svg" alt="Gemini-mcp" width="100%">
</p>

<p align="center">
  <!-- x-release-please-start-version -->
  <a href="https://github.com/PyModel/gemini-mcp/releases/latest"><img src="https://img.shields.io/badge/Version-v0.9.0?style=flat-square"
       alt="Version v0.9.0"></a>
  <!-- x-release-please-end -->
  <a href="https://github.com/PyModel/gemini-mcp/releases"><img src="https://img.shields.io/github/downloads/PyModel/gemini-mcp/total?style=flat-square&label=Downloads&color=0ea5e9" alt="GitHub Downloads"></a>
  <a href="https://github.com/PyModel/gemini-mcp/actions/workflows/ci.yml"><img src="https://img.shields.io/github/actions/workflow/status/PyModel/gemini-mcp/ci.yml?branch=main&style=flat-square&label=CI" alt="CI"></a>
  <a href="https://pymodel.github.io/gemini-mcp/"><img src="https://img.shields.io/badge/Docs-GitHub%20Pages-0068df?style=flat-square" alt="Documentation"></a>
  <img src="https://img.shields.io/badge/Rust-1.89%2B-f74c00?style=flat-square&logo=rust&logoColor=white" alt="Rust 1.89+">
  <img src="https://img.shields.io/badge/AGY-Antigravity-0f172a?style=flat-square" alt="AGY Antigravity">
  <img src="https://img.shields.io/badge/unsafe__code-forbid-10b981?style=flat-square" alt="unsafe_code = forbid">
  <img src="https://img.shields.io/badge/TLS-rustls%20%2B%20ring-6366f1?style=flat-square" alt="rustls + ring">
  <img src="https://img.shields.io/badge/License-MIT-8b5cf6?style=flat-square" alt="MIT License">
</p>

<p align="center">
  <img src="https://img.shields.io/badge/Gemini-Neon-2563eb?style=flat-square" alt="Gemini Neon">
  <img src="https://img.shields.io/badge/Gemini-Carbon-7c3aed?style=flat-square" alt="Gemini Carbon">
  <img src="https://img.shields.io/badge/Gemini-Argon-0284c7?style=flat-square" alt="Gemini Argon">
  <img src="https://img.shields.io/badge/Gemini-Helium-059669?style=flat-square" alt="Gemini Helium">
  <img src="https://img.shields.io/badge/Gemini-Flash%20Lite-0d9488?style=flat-square" alt="Gemini Flash Lite">
  <img src="https://img.shields.io/badge/Media-Nano%20Banana%20%7C%20Lyria%203.5%20%7C%20Veo-d97706?style=flat-square" alt="Nano Banana | Lyria 3.5 | Veo">
  <img src="https://img.shields.io/badge/APIs-OpenAI%20%7C%20Anthropic%20%7C%20Vertex%20%7C%20MCP%202025--11--25-4f46e5?style=flat-square" alt="OpenAI | Anthropic | Vertex | MCP 2025-11-25">
</p>

---

If you pay for Google AI Plus, Pro, or Ultra, your **Gemini web app quota** sits in a separate bucket from Antigravity and developer API limits. When Antigravity runs dry, that web app quota usually sits idle.

**Gemini-mcp** lets you use your Gemini web app quota down to the last drop from your coding agents, editors, scripts, and MCP tools. It compiles into one pure-Rust binary (`gemini-gateway`) with no Node.js runtime and no OpenSSL. Connect one or more Google accounts, track live remaining quota in the local dashboard, spread concurrent requests across accounts, and fail over automatically when an account cools down.

Every connected account is exposed locally over **OpenAI** (`/v1/chat/completions`, `/v1/responses`), **Anthropic** (`/v1/messages`), **Vertex / Gemini** (`/v1beta/models`), **native media** (Nano Banana images, Lyria 3.5 music, Veo video and animated GIFs), and **MCP** (`2025-11-25` Streamable HTTP, SSE, and stdio).

**Docs:** [pymodel.github.io/gemini-mcp](https://pymodel.github.io/gemini-mcp/) · **Releases:** [Latest](https://github.com/PyModel/gemini-mcp/releases/latest)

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
2. Initialize   gemini-gateway init
                    │
3. Configure    Set GATEWAY_OAUTH_CLIENT_ID and GATEWAY_OAUTH_CLIENT_SECRET in a private .env file
                (or pipe a profile JSON into `gemini-gateway import-profile`)
                    │
4. Start        gemini-gateway start  (leave this window open)
                    │
5. Sign in      Open http://127.0.0.1:47821/admin/ → click "+ Add account"
                    │
6. Create key   Go to API keys → Create key → copy gsk_...
                    │
7. Connect      Run `gemini-gateway setup-clients --all`, `launch <client>`, or point any SDK at :47821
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

Prebuilt binaries are published on [GitHub Releases](https://github.com/PyModel/gemini-mcp/releases) with SHA-256 checksums (`sha256.sum` for `v0.2.0+` via `cargo-dist`; `SHA256SUMS.txt` for `v0.1.0`) and SLSA build provenance attestations. Only source builds require Rust. [Windows setup](#windows) covers native builds, WSL2 and Docker.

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

Choose **one** path in Windows PowerShell 5.1 or PowerShell 7. Run each line separately. Stop if a command fails.

- [Native Windows x64](#native-windows-x64) builds an executable without WSL or Docker. The v0.1.0 release has no Windows executable.
- [WSL2 with Ubuntu](#wsl2-with-ubuntu) installs a verified Linux binary without Rust. The PowerShell installer supports WSL2 and Docker only.
- [Docker Compose](#docker-compose-windows-linux-macos) requires Docker Desktop and an admin password.

**Before you start**, obtain a Google OAuth client ID and secret from the operator who manages your OAuth client.
The client must support `https://www.googleapis.com/auth/flexible-api` and a loopback callback (default `http://localhost:18765`).
The installer and `init` supply no credentials. A Gemini API key cannot replace this client.

When the editor opens, put these two lines in the private `.env` file. Replace both placeholders. Keep the values out of PowerShell, chat and Git.

```dotenv
GATEWAY_OAUTH_CLIENT_ID=<your-client-id>
GATEWAY_OAUTH_CLIENT_SECRET=<your-client-secret>
```

#### Native Windows x64

Install Git, Rust with the MSVC toolchain and Visual Studio Build Tools. Select **Desktop development with C++** and the Windows SDK.
Use a normal PowerShell window in a directory you own.

```powershell
git clone https://github.com/PyModel/gemini-mcp.git
Set-Location gemini-mcp
cargo build --release --locked --bin gemini-gateway
.\target\release\gemini-gateway.exe init
notepad.exe "$HOME\.gemini-mcp\.env"
```

Save the two OAuth settings as UTF-8 without a BOM. Select **All files** to keep the name `.env` instead of `.env.txt`.
Restrict access to your Windows account. Run both lines from the repository directory each time you start the gateway.

```powershell
$env:GATEWAY_ENV_FILE = "$HOME\.gemini-mcp\.env"
.\target\release\gemini-gateway.exe start
```

Keep this window open. Continue with [Check Windows access and connect MCP](#check-windows-access-and-connect-mcp).

#### WSL2 with Ubuntu

List the distributions on your PC.

```powershell
wsl.exe -l -v
```

Use your own glibc distribution with **VERSION 2**, such as Ubuntu or Debian. Avoid `docker-desktop` and generated `nod-…` distributions.
If Ubuntu is missing, run this once in **PowerShell as Administrator**.

```powershell
wsl.exe --install -d Ubuntu
```

Restart Windows if prompted. Open Ubuntu once to create your Linux user. Check the version again.
Return to normal PowerShell. Use the same distribution and Linux user throughout. Replace `Ubuntu` in every command if needed.

```powershell
& ([scriptblock]::Create((Invoke-RestMethod https://pymodel.github.io/gemini-mcp/install.ps1))) -Mode wsl -Distro Ubuntu
wsl.exe -d Ubuntu -e sh -c '~/.local/bin/gemini-gateway init'
wsl.exe -d Ubuntu -e sh -c 'set -e; umask 077; touch ~/.gemini-mcp/.env; chmod 600 ~/.gemini-mcp/.env; nano ~/.gemini-mcp/.env'
```

Enter the two OAuth settings in Ubuntu. In nano, press Ctrl+O, Enter, then Ctrl+X.
Start the gateway in the foreground. Keep this window open.

```powershell
wsl.exe -d Ubuntu -e sh -c 'GATEWAY_ENV_FILE=~/.gemini-mcp/.env ~/.local/bin/gemini-gateway start'
```

#### Check Windows access and connect MCP

Open a **second PowerShell window** on Windows.

```powershell
Invoke-RestMethod http://127.0.0.1:47821/health
```

1. Wait for `status` to show `ok`. Open <http://127.0.0.1:47821/admin/>.
2. Select **+ Add account**. Complete Google sign-in, then select **Test model**.
3. Select **API keys → Create key**. Save the gateway key privately.
4. In your MCP client, select **Streamable HTTP**. Set the URL to `http://127.0.0.1:47821/mcp` and use the gateway key as the bearer token.

| Symptom | What to do |
| --- | --- |
| `InvalidEndOfLine` | PowerShell 5.1 rejects `&&`. Run the commands above on separate lines. |
| `ERR_CONNECTION_REFUSED` | Check the first window for errors. A WSL shutdown stops the gateway. Run the foreground start command again in the same distribution and repeat the Windows health check. A daemon startup message only confirms the initial check inside Linux. |
| `OAUTH_PROFILE_REQUIRED` (HTTP 409) | Google sign-in has not started. Stop the foreground gateway with Ctrl+C. Check both settings in the file named by `GATEWAY_ENV_FILE`. Restart with the commands for your path before adding the account again. |

### Verify Release Downloads

These optional commands use a Unix shell with GNU tools.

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

Start in the repository root. If you need a fresh copy on Windows, run these commands from the parent directory.

```powershell
git clone https://github.com/PyModel/gemini-mcp.git
Set-Location gemini-mcp
```

The included `Dockerfile` and `compose.yaml` run read-only with `cap_drop: [ALL]`.
Create a private `.env` file next to `compose.yaml`. Preserve any existing settings.

- **Windows PowerShell** — Run `notepad.exe .env`. Save as UTF-8 without a BOM using **All files**.
- **Linux and macOS** — Run `touch .env && chmod 600 .env`, then open it in your editor.

Set `GATEWAY_ADMIN_PASSWORD` (12–256 characters) and both OAuth settings from the [Windows guide](#windows).
Start the container from the same directory.

```sh
docker compose up --build -d
```

On Windows, [check access and connect MCP](#check-windows-access-and-connect-mcp). For later configuration changes, run `docker compose up --build -d` again.

You can also sign in via `docker compose exec gateway gemini-gateway login --url http://127.0.0.1:47821`.

> **Native Windows note:** `gemini-gateway` also compiles and tests natively on `x86_64-pc-windows-msvc` using `USERPROFILE` home resolution, safe Rust `File::try_lock` (`LockFileEx`) state locking, and detached Win32 daemon spawning. For strict POSIX `0700`/`0600` secret permissions, use WSL2 or Docker on Windows.

---

## OAuth Setup & Multi-Account Pool

The installer and `init` do not provision an OAuth client. If the gateway returns `OAUTH_PROFILE_REQUIRED` (HTTP 409), it has not started Google sign-in. Use a client authorized for the gateway’s `https://www.googleapis.com/auth/flexible-api` scope and loopback callback. A Gemini API key cannot replace this profile.

On Windows, follow the [native or WSL2 instructions](#windows) to set the file path and start the gateway.
Without `GATEWAY_ENV_FILE`, the gateway looks for `.env` in its working directory. Keep credentials out of shell commands and chat.

Other ways to configure the gateway are listed below.

1. Choose one OAuth profile source:
   - **Environment / `.env`:** Create a private `.env` file (mode `0600` on Unix) and set `GATEWAY_OAUTH_CLIENT_ID` and `GATEWAY_OAUTH_CLIENT_SECRET` (plus optional `GATEWAY_OAUTH_SCOPES`), and start or restart the gateway. Runtime env credentials stay in memory and are never written to `state.json`.
   - **Persisted state JSON (after `init`, server stopped, no accounts):** Pipe a profile JSON (`context: 2`, `enableFst: true`, `clientId`, `clientSecret`, `scopes`) into `gemini-gateway import-profile < profile.json`.
2. Open `http://127.0.0.1:47821/admin/` and click **+ Add account** to complete Google sign-in and MFA.
3. Click **Test model** on the account card (or open **Details** to check live quota windows). If Google returns `403 NATIVE_TERMS_REQUIRED` (`grpc-status: 9`), accept Gemini Terms from the account card or on `https://gemini.google.com/` and test again.
4. Add as many accounts as you want. Healthy accounts with the same priority split concurrent traffic automatically using live `inFlight` counts. Confirmed Free and Plus accounts stay out of `gemini-neon` and `gemini-carbon` routing while remaining available for `gemini-helium` and `gemini-flash-lite`. Quota errors, model downgrade rejections, and transient upstream failures trigger automatic failover, per-model pacing, and single-account backoff recovery; authentication failures (`NATIVE_PERMISSION_OR_AUTH` / `OAUTH_TOKEN_REVOKED`) fail over when another account is available and mark the failing account `auth_error` (excluded from routing until re-authenticated).
5. Open **API keys → Create key** (or run `gemini-gateway create-key "My Client"` while stopped) to get your `gsk_...` bearer key.

---

## Connect Your Clients

### Automatic Config or One-Session Launch

Write client configs atomically without wiping your existing entries:

```bash
gemini-gateway setup-clients --all
# Or pick specific clients:
# gemini-gateway setup-clients --pi --opencode --codex --claude --cursor --relay --ocr
# gemini-gateway setup-clients --opencode --use-env-ref
# Open Code Review: add the gemini-mcp provider (gemini-neon-high) and make it OCR's default:
# gemini-gateway setup-clients --ocr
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
gemini-gateway chat "Summarize this file" --pdf report.pdf -m gemini-helium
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
| `gemini-helium` | 512K | Fast everyday model (`gemini-4-helium`, `gemini-hydrogen`, `gemini-4-hydrogen`, `gemini-2.5-flash`, `claude-haiku*`); default for `gemini_search` and `native_youtube` (levels 0–2) |
| `gemini-flash-lite` | 128K | Low-latency lightweight model (`gemini-2.5-flash-lite`) |

Add `@think=<level>` to a chat model name (for example `gemini-neon@think=high` or `claude-sonnet-4-5@think=off`) to set the thinking level on the OpenAI, Anthropic, Vertex and MCP routes. `none`, `off` and `minimal` select level 0, `low` selects level 1, and `medium`, `high`, `xhigh` and `max` select level 2. The suffix overrides `reasoning_effort`, `reasoning.effort`, `thinking_level`, Anthropic `thinking`, Vertex `thinkingConfig` and effort suffixes such as `-low`. An unknown level returns HTTP 400 `INVALID_REASONING_EFFORT`.

Two Admin settings control thinking for all clients. `defaultThinkingLevel` (`auto`, `off`, `low`, `medium` or `high`; env default `GATEWAY_DEFAULT_THINKING_LEVEL`) applies only to requests without a thinking control. `auto` keeps the model default. `extendedThinkingEnabled: false` (env default `GATEWAY_EXTENDED_THINKING=0`) sends every chat turn at level 0 and returns no reasoning or thinking text.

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
| `GET /v1/models`, `GET /v1/models/{id}` | Advertised model list plus visible model aliases, or one listed model or alias (`404 model_not_found` otherwise) |
| `GET /claude/v1/models`, `GET /claude/v1/models/{id}` | The same models in Anthropic list format (`x-api-key` or Bearer) |
| `/openai/v1/*`, `/claude/v1/*`, `/gemini/v1beta/*` | Prefix aliases for `/v1/*` and `/v1beta/*`, for clients that need a provider base URL. Same handlers, checks and query string |
| `POST /mcp`, `GET /mcp`, `DELETE /mcp` | Streamable HTTP MCP (`2025-11-25`, `2025-06-18`, `2025-03-26`, `2024-11-05`): `ask_gemini` (optional `native_search`), `gemini_search` (`gemini-helium`/`gemini-neon`, `thinking_level`, `mode: required\|auto`, `_meta.nativeSearch`), `gemini_youtube`, `gemini_generate_image`, `gemini_generate_music`, `gemini_generate_video`, `gemini_quota`, `gemini_task_start` / `status` / `cancel` |
| `GET /sse`, `POST /messages` | Legacy MCP SSE transport |
| `GET /health`, `GET /ready` | Liveness and pool readiness probes |

### Per-key limits

Each `gsk_` key can carry optional limits. Set them in **API keys → Create key** or **Edit limits**, or through `POST /admin/api/keys`, `PATCH /admin/api/keys/{id}` and `POST /admin/api/keys/{id}/reset-usage`:

- `enabled`, `expiresAt` (ms epoch) or `durationDays` (counted from the first request), and `requestLimit`. Every authenticated business request counts, including model lists. A refused key gets HTTP 401 `API_KEY_DISABLED`, `API_KEY_EXPIRED` or `API_KEY_QUOTA_EXCEEDED` in the route's own error format.
- `allowedModels`: other models get HTTP 403 `MODEL_NOT_ALLOWED` before any upstream call, and model lists hide them. Aliases and effort suffixes of an allowed model are allowed. Media routes check the native model they run on.
- `boundAccountIds`: the key routes only through these accounts.

Counts are written to `state.json` every 5 seconds and at shutdown. Scoped `gskt1.*` tokens carry no key limits.

MCP async tasks (`gemini_task_start`) belong to the key or scoped token that started them. `gemini_task_status` and `gemini_task_cancel` from any other credential get `TASK_NOT_FOUND`, the same as an unknown task ID. Tasks stored before this change stay visible to every caller.

### Token usage and estimated cost

Each key counts the input and output tokens of every successful text generation, per model: Chat Completions, Responses, Anthropic messages, the Vertex routes and MCP text tools, streamed or not. The counts are the gateway's own estimates (about 3.5 bytes per token), not Google's billing. Output includes reasoning and tool-call arguments. `GET /admin/api/keys` returns `tokenUsage` (per model), `inputTokens`, `outputTokens` and `estimatedCostUsd`. `reset-usage` clears tokens with the request count.

The gateway ships no prices. Set `GATEWAY_TOKEN_PRICES` to USD per million input and output tokens, for example `GATEWAY_TOKEN_PRICES=gemini-neon=1.25/10,gemini-helium=0.3/2.5`. Model names match after canonicalization. The gateway ignores malformed, unknown, negative and repeated entries and logs only their zero-based index at startup. `estimatedCostUsd` is `null` when any model with usage has no price. The cost is an estimate (shown as "≈" in **API keys**) and never affects admission.

### Model mapping

Map a model name that clients already send to a model this gateway serves, for example `gpt-4o` to `gemini-neon` or `my-coder` to `gemini-carbon@think=high`. Use **Models → Model mapping**, or `GET /admin/api/model-mappings`, `PUT /admin/api/model-mappings/{alias}` with `{"target": "..."}` and `DELETE /admin/api/model-mappings/{alias}` (percent-encode the alias).

- An alias is 1 to 128 printable ASCII characters, matched without regard to case. It may not end in `@think=` or name a native model, a native alias or a media model (`MODEL_ALIAS_RESERVED`). The target must resolve to a native chat model and may carry `@think=` (`INVALID_MODEL_TARGET`). A gateway holds at most 256 mappings.
- Every protocol applies the mapping once, before model resolution: Chat Completions, Responses, Anthropic messages and `count_tokens`, the Vertex model path, the media routes (the target without its `@think=` suffix) and MCP tool `model` arguments. Mappings never chain. A `@think=` suffix on the request, such as `gpt-4o@think=low`, replaces the target's.
- Responses name the alias the client sent. `allowedModels` checks the target. Model lists show an alias only to keys that may use its target. The MCP `tools/list` schemas still advertise only native model IDs.

### Upstream failure replies and timeouts

During outages the upstream can answer with a canned sentence, such as "I seem to be encountering an error. Can I try something else for you?" or a "language model" refusal. When a whole text answer is exactly one of these (case-sensitive, surrounding whitespace ignored), the gateway treats it as a failure. It tries the next account like an empty response, without a cooldown or auth mark. With no other account, it returns `502 UPSTREAM_GENERIC_FAILURE` in the protocol's error format, or as the in-stream error event for streams. The sentence is never returned. Streams hold text back while it could still become one of the sentences and send it as soon as it differs. `GET /admin/api/overview` counts them by class in `metrics.genericReplies` (`failure`, `refusal`), never the text. Add sentences with `GATEWAY_FAILURE_REPLIES` (`|`-separated, up to 32 entries of 512 bytes; empty entries are skipped and others ignored by index).

`GATEWAY_GENERATE_TIMEOUTS` sets text turn budgets per model family in seconds (1 to 3600), for example `neon=300,helium=120,flash-lite=60,carbon=300`. Family names match after canonicalization, so `pro` names Neon and `flash` or `hydrogen` names Helium. An override replaces `timeoutMs` for that family: whole turns get it as a total budget, and streams get it for the first and each next new text or reasoning, so heartbeat frames do not extend a stream. Expiry returns `504 NATIVE_TURN_TIMEOUT`. Families without an override keep `timeoutMs` as a total budget. Bad entries are ignored and logged by index.

---

## CLI Reference

| Command | Description |
|---|---|
| `gemini-gateway init` | Initialize private state directory (`~/.gemini-mcp`) |
| `gemini-gateway start [--daemon] [--auto-port] [--idle-timeout SECS]` | Start gateway in foreground or background daemon mode |
| `gemini-gateway stop` / `restart` | Stop or restart background daemon via `gateway.pid` |
| `gemini-gateway login [--label NAME] [--url ORIGIN] [--accept-terms\|--no-accept-terms]` | Interactive Google OAuth sign-in (loopback or callback URL paste) |
| `gemini-gateway create-key [LABEL]` | Create and print a caller `gsk_` API key (server stopped) |
| `gemini-gateway setup-clients [--pi\|--opencode\|--codex\|--claude\|--cursor\|--relay\|--ocr\|--all] [--remove] [--use-env-ref]` | Write or remove client configs atomically |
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
| `gemini-gateway --version` | Print package version (`0.9.0`) | <!-- x-release-please-version -->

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

Multi-platform CI runs in `.github/workflows/ci.yml` across `ubuntu-26.04`, `macos-26-intel`, and `windows-2025` with `dtolnay/rust-toolchain` and `Swatinem/rust-cache`. Releases are automated with **Release Please** (`.github/workflows/release-please.yml`, `release-please-config.json`) + **`cargo-dist`** (`dist-workspace.toml`, `.github/workflows/release.yml`):

1. Merging Conventional Commits (`feat:`, `fix:`, etc.) into `main` opens or updates a **Release PR** that bumps `app/Cargo.toml`, `openai-usage-rs/Cargo.toml`, `prompt-tool-schema-rs/Cargo.toml`, `Cargo.lock`, `CHANGELOG.md`, and `README.md`.
2. Merging the Release PR creates a draft GitHub Release and pushes the `vX.Y.Z` tag.
3. With the `pymodel-release-bot` GitHub App enabled on `PyModel/gemini-mcp` and `PyModel/homebrew-tap` (`RELEASE_BOT_CLIENT_ID` variable and `RELEASE_BOT_PRIVATE_KEY` secret), Release PRs trigger CI, the `vX.Y.Z` tag automatically triggers `cargo-dist` (`.github/workflows/release.yml`) to build macOS (`aarch64`/`x86_64`), static Linux `musl` and `gnu` (`x86_64`/`aarch64`), and native Windows (`x86_64-pc-windows-msvc`) archives, generate installers and `sha256.sum`, sign GitHub SLSA attestations, upload artifacts to the draft release, and publish it; completing `Release` then triggers `.github/workflows/homebrew-tap.yml` (`workflow_run`) to update `PyModel/homebrew-tap` automatically.

```bash
# Preview the cargo-dist release plan locally
dist plan
```

Run the full local gate (identical to CI):

```bash
rustup toolchain install 1.88.0 1.89.0 --profile minimal
./scripts/check.sh
cargo build --profile dist --locked --bin gemini-gateway
```

`./scripts/check.sh` enforces the 1,000-line file cap, `rustfmt`, Clippy (`-D warnings` on default and `--all-features`), `cargo-deny`, rustdoc, workspace tests across default/`--no-default-features`/`--all-features`, and MSRV `1.88.0`/`1.89.0`. See [AGENTS.md](AGENTS.md) for targeted test commands.

### Live provider smoke (opt-in)

Real upstream requests never run in `./scripts/check.sh`. To validate the production gRPC chat path with an authorized account and API key:

```bash
GATEWAY_LIVE_SMOKE=1 GATEWAY_DATA_DIR=/path/to/state GATEWAY_LIVE_API_KEY=gsk_... ./scripts/live-smoke.sh
```

Run `./scripts/live-smoke.sh --help` for options (`GATEWAY_LIVE_MODEL` defaults to `gemini-helium`). The command refuses to run without explicit `GATEWAY_LIVE_SMOKE=1` authorization.

## License

[MIT](LICENSE)

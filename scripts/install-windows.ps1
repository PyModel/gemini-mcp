<#
.SYNOPSIS
Clean Windows installer helper for Gemini-mcp (`gemini-gateway`).

.DESCRIPTION
Gemini-mcp uses POSIX 0700/0600 secret permissions, flock state locking, and Unix daemon
signal handling. On Windows, this script installs `gemini-gateway` cleanly inside WSL2
(recommended) or prepares a hardened Docker Compose deployment.

.EXAMPLE
irm https://pymodel.github.io/gemini-mcp/install.ps1 | iex

.EXAMPLE
.\install-windows.ps1 -Mode docker -Dir "$HOME\gemini-mcp"
#>
[CmdletBinding()]
param(
  [ValidateSet('auto', 'wsl', 'docker')]
  [string]$Mode = 'auto',
  [string]$Version = '',
  [string]$Dir = (Join-Path $HOME 'gemini-mcp')
)

$ErrorActionPreference = 'Stop'
$Repo = 'PyModel/gemini-mcp'
$RawBase = "https://raw.githubusercontent.com/$Repo/main"
$InstallShUrl = "https://pymodel.github.io/gemini-mcp/install.sh"

function Test-WslReady {
  $wsl = Get-Command wsl.exe -ErrorAction SilentlyContinue
  if (-not $wsl) { return $false }
  try {
    $null = & wsl.exe -e sh -c "command -v curl >/dev/null && command -v tar >/dev/null" 2>$null
    return ($LASTEXITCODE -eq 0)
  } catch {
    return $false
  }
}

function Test-DockerReady {
  $docker = Get-Command docker.exe -ErrorAction SilentlyContinue
  if (-not $docker) { return $false }
  try {
    $null = & docker.exe compose version 2>$null
    return ($LASTEXITCODE -eq 0)
  } catch {
    return $false
  }
}

if ($Mode -eq 'auto') {
  if (Test-WslReady) {
    $Mode = 'wsl'
  } elseif (Test-DockerReady) {
    $Mode = 'docker'
  } else {
    Write-Host "Gemini-mcp on Windows requires WSL2 (recommended) or Docker Desktop." -ForegroundColor Yellow
    Write-Host ""
    Write-Host "Option 1 — Install WSL2 Ubuntu (run in an elevated PowerShell window):" -ForegroundColor Cyan
    Write-Host "  wsl --install -d Ubuntu"
    Write-Host "Then re-run this script to install the verified Linux binary inside WSL2."
    Write-Host ""
    Write-Host "Option 2 — Install Docker Desktop, then re-run with -Mode docker:" -ForegroundColor Cyan
    Write-Host "  .\install-windows.ps1 -Mode docker"
    exit 1
  }
}

if ($Mode -eq 'wsl') {
  if (-not (Test-WslReady)) {
    throw "WSL2 with curl and tar is not ready. Run 'wsl --install -d Ubuntu' first, or pass -Mode docker."
  }
  $versionArg = ''
  if ($Version -ne '') {
    if ($Version -notmatch '^v?[0-9]+\.[0-9]+\.[0-9]+([-.][0-9A-Za-z.]+)?$') {
      throw "Invalid version format: $Version"
    }
    $versionArg = " --version '$Version'"
  }
  Write-Host "Installing gemini-gateway inside WSL2 (SHA-256 verified)..." -ForegroundColor Cyan
  & wsl.exe -e sh -c "curl --proto '=https' --tlsv1.2 -fsSL '$InstallShUrl' | sh -s --$versionArg"
  if ($LASTEXITCODE -ne 0) {
    throw "WSL2 installation exited with code $LASTEXITCODE."
  }
  Write-Host ""
  Write-Host "Done. Start inside WSL2 with:" -ForegroundColor Green
  Write-Host "  wsl ~/.local/bin/gemini-gateway init"
  Write-Host "  wsl ~/.local/bin/gemini-gateway start --daemon"
  Write-Host "Then open http://127.0.0.1:47821/admin/ in your Windows browser."
  exit 0
}

if ($Mode -eq 'docker') {
  if (-not (Test-DockerReady)) {
    throw "Docker Compose was not found. Install Docker Desktop first, or pass -Mode wsl."
  }
  New-Item -ItemType Directory -Force -Path $Dir | Out-Null
  Write-Host "Preparing hardened Docker Compose workspace in $Dir ..." -ForegroundColor Cyan
  foreach ($file in @('Dockerfile', 'compose.yaml', '.env.example')) {
    Invoke-WebRequest -Uri "$RawBase/$file" -OutFile (Join-Path $Dir $file) -UseBasicParsing
  }
  $envPath = Join-Path $Dir '.env'
  if (-not (Test-Path $envPath)) {
    Copy-Item (Join-Path $Dir '.env.example') $envPath
  }
  Write-Host ""
  Write-Host "Prepared $Dir" -ForegroundColor Green
  Write-Host "Next steps:"
  Write-Host "  1. Edit $envPath and set GATEWAY_ADMIN_PASSWORD, GATEWAY_OAUTH_CLIENT_ID, and GATEWAY_OAUTH_CLIENT_SECRET."
  Write-Host "  2. Clone the repository or run: git clone https://github.com/$Repo.git `"$Dir\src`""
  Write-Host "  3. Copy .env into `"$Dir\src\.env`" and run: docker compose up --build -d"
  Write-Host "  4. Open http://127.0.0.1:47821/admin/"
}

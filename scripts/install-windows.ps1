<#
.SYNOPSIS
Windows installer helper for Gemini-mcp (gemini-gateway).

.DESCRIPTION
Gemini-mcp uses POSIX 0700/0600 secret permissions, flock state locking, and Unix daemon
signal handling. On Windows, this script installs the SHA-256 verified Linux binary inside
WSL2 (recommended) or prepares a hardened Docker Compose deployment.

When run via `irm ... | iex`, named parameters are not forwarded by Invoke-Expression.
Configure options with environment variables instead (GEMINI_GATEWAY_INSTALL_MODE,
GEMINI_GATEWAY_VERSION, GEMINI_GATEWAY_DIR, GEMINI_GATEWAY_WSL_DISTRO), or pass named
parameters via `& ([scriptblock]::Create((irm ...))) -Mode docker`.

.EXAMPLE
irm https://pymodel.github.io/gemini-mcp/install.ps1 | iex

.EXAMPLE
& ([scriptblock]::Create((irm https://pymodel.github.io/gemini-mcp/install.ps1))) -Mode docker

.EXAMPLE
.\install-windows.ps1 -Mode wsl -Distro Ubuntu -Version v0.1.0
#>
param(
  [ValidateSet('auto', 'wsl', 'docker')]
  [string]$Mode = 'auto',
  [string]$Version = '',
  [string]$Dir = '',
  [string]$Distro = ''
)

# Run inside an isolated child scope so ErrorActionPreference, ProgressPreference,
# helper functions, and variables never leak into an interactive `irm | iex` session.
& {
  param(
    [string]$Mode,
    [string]$Version,
    [string]$Dir,
    [string]$Distro,
    [hashtable]$BoundParams
  )

  $ErrorActionPreference = 'Stop'
  $ProgressPreference = 'SilentlyContinue'

  # Windows PowerShell 5.1 (.NET Framework) may not enable TLS 1.2 by default.
  if ($PSVersionTable.PSVersion.Major -lt 6) {
    try {
      [Net.ServicePointManager]::SecurityProtocol = [Net.ServicePointManager]::SecurityProtocol -bor [Net.SecurityProtocolType]::Tls12
    } catch {
      # Keep runtime TLS policy when the host manages protocol selection strictly.
    }
  }

  if (-not $BoundParams.ContainsKey('Mode') -and $env:GEMINI_GATEWAY_INSTALL_MODE) {
    $Mode = $env:GEMINI_GATEWAY_INSTALL_MODE.Trim().ToLowerInvariant()
  }
  if ($Mode -notin @('auto', 'wsl', 'docker')) {
    throw "Invalid install mode '$Mode'. Expected one of: auto, wsl, docker."
  }
  if (-not $BoundParams.ContainsKey('Version') -and $env:GEMINI_GATEWAY_VERSION) {
    $Version = $env:GEMINI_GATEWAY_VERSION.Trim()
  }
  if (-not $BoundParams.ContainsKey('Dir')) {
    if ($env:GEMINI_GATEWAY_DIR) {
      $Dir = $env:GEMINI_GATEWAY_DIR.Trim()
    } else {
      $Dir = Join-Path $HOME 'gemini-mcp'
    }
  }
  if (-not $BoundParams.ContainsKey('Distro') -and $env:GEMINI_GATEWAY_WSL_DISTRO) {
    $Distro = $env:GEMINI_GATEWAY_WSL_DISTRO.Trim()
  }

  $Repo = if ($env:GEMINI_GATEWAY_REPO) { $env:GEMINI_GATEWAY_REPO.Trim() } else { 'PyModel/gemini-mcp' }
  if ($Repo -notmatch '^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$') {
    throw "Invalid repository format: $Repo"
  }
  $RawBase = "https://raw.githubusercontent.com/$Repo/main"
  $InstallPs1Url = 'https://pymodel.github.io/gemini-mcp/install.ps1'
  $UserAgent = 'gemini-mcp-windows-installer'
  $ApiHeaders = @{
    Accept = 'application/vnd.github+json'
  }

  function Format-Win32Arg {
    param([string]$Value)
    if ($null -eq $Value -or $Value.Length -eq 0) {
      return '""'
    }
    if ($Value -notmatch '[\s"]') {
      return $Value
    }
    $escaped = [regex]::Replace($Value, '(\\*)"', '$1$1\"')
    $escaped = [regex]::Replace($escaped, '(\\+)$', '$1$1')
    return '"' + $escaped + '"'
  }

  function Decode-NativeBytes {
    param([byte[]]$Bytes)
    if ($null -eq $Bytes -or $Bytes.Length -eq 0) {
      return ''
    }
    # Older wsl.exe versions emit UTF-16LE even when WSL_UTF8=1 is set.
    $hasNull = $false
    foreach ($b in $Bytes) {
      if ($b -eq 0) {
        $hasNull = $true
        break
      }
    }
    $text = if ($hasNull) {
      [System.Text.Encoding]::Unicode.GetString($Bytes)
    } else {
      [System.Text.Encoding]::UTF8.GetString($Bytes)
    }
    return ($text -replace "`0", '' -replace '^\uFEFF', '')
  }

  function Invoke-ExternalCapture {
    param(
      [string]$FilePath,
      [string[]]$ArgList,
      [hashtable]$ExtraEnv = @{}
    )
    $psi = New-Object System.Diagnostics.ProcessStartInfo
    $psi.FileName = $FilePath
    $psi.Arguments = (($ArgList | ForEach-Object { Format-Win32Arg $_ }) -join ' ')
    $psi.UseShellExecute = $false
    $psi.RedirectStandardOutput = $true
    $psi.RedirectStandardError = $true
    $psi.CreateNoWindow = $true
    foreach ($key in $ExtraEnv.Keys) {
      $psi.EnvironmentVariables[$key] = [string]$ExtraEnv[$key]
    }
    $proc = New-Object System.Diagnostics.Process
    $proc.StartInfo = $psi
    try {
      [void]$proc.Start()
      $stderrTask = $proc.StandardError.ReadToEndAsync()
      $ms = New-Object System.IO.MemoryStream
      try {
        $proc.StandardOutput.BaseStream.CopyTo($ms)
        $proc.WaitForExit()
        $stdoutBytes = $ms.ToArray()
      } finally {
        $ms.Dispose()
      }
      $stderrText = ($stderrTask.GetAwaiter().GetResult() -replace "`0", '')
      return [pscustomobject]@{
        ExitCode = $proc.ExitCode
        Stdout   = Decode-NativeBytes $stdoutBytes
        Stderr   = $stderrText
      }
    } finally {
      $proc.Dispose()
    }
  }

  function Invoke-ExternalWithStdinFile {
    param(
      [string]$FilePath,
      [string[]]$ArgList,
      [string]$StdinFilePath
    )
    $psi = New-Object System.Diagnostics.ProcessStartInfo
    $psi.FileName = $FilePath
    $psi.Arguments = (($ArgList | ForEach-Object { Format-Win32Arg $_ }) -join ' ')
    $psi.UseShellExecute = $false
    $psi.RedirectStandardInput = $true
    $psi.RedirectStandardOutput = $false
    $psi.RedirectStandardError = $false
    $proc = New-Object System.Diagnostics.Process
    $proc.StartInfo = $psi
    try {
      [void]$proc.Start()
      $pipeErr = $null
      $fs = [System.IO.File]::OpenRead($StdinFilePath)
      try {
        try {
          $fs.CopyTo($proc.StandardInput.BaseStream)
          $proc.StandardInput.BaseStream.Flush()
        } catch [System.IO.IOException] {
          # Child exited before draining stdin; defer to WaitForExit so the real exit code surfaces.
          $pipeErr = $_
        }
      } finally {
        $fs.Dispose()
        try { $proc.StandardInput.Close() } catch { }
      }
      $proc.WaitForExit()
      if ($proc.ExitCode -eq 0 -and $pipeErr) {
        throw $pipeErr.Exception
      }
      return $proc.ExitCode
    } finally {
      $proc.Dispose()
    }
  }

  function Test-InternalWslDistro {
    param([string]$Name)
    return ($Name -match '^(docker-desktop(-data)?|rancher-desktop(-data)?|podman-machine(-.*)?|nod-[0-9a-f]{12})$')
  }

  function Get-WslProbe {
    param(
      [string]$WslPath,
      [string]$DistroName
    )
    $probeSh = 'os=$(uname -s 2>/dev/null || echo unknown); ' +
      'arch=$(uname -m 2>/dev/null || echo unknown); ' +
      'if [ -e /lib64/ld-linux-x86-64.so.2 ] || [ -e /lib/ld-linux-aarch64.so.1 ] || ' +
      '[ -e /lib/x86_64-linux-gnu/ld-linux-x86-64.so.2 ] || [ -e /lib/aarch64-linux-gnu/ld-linux-aarch64.so.1 ]; then libc=glibc; ' +
      'elif command -v getconf >/dev/null 2>&1 && getconf GNU_LIBC_VERSION >/dev/null 2>&1; then libc=glibc; ' +
      'elif command -v ldd >/dev/null 2>&1 && ldd --version 2>&1 | grep -qiE "glibc|gnu libc"; then libc=glibc; ' +
      'elif command -v ldd >/dev/null 2>&1 && ldd --version 2>&1 | grep -qi "musl"; then libc=musl; ' +
      'else libc=unknown; fi; ' +
      'tar_ok=0; if command -v tar >/dev/null 2>&1 && command -v gzip >/dev/null 2>&1; then tar_ok=1; fi; ' +
      'printf "OS=%s\nARCH=%s\nLIBC=%s\nTAR=%s\nDISTRO=%s\n" "$os" "$arch" "$libc" "$tar_ok" "$WSL_DISTRO_NAME"'
    $probeArgs = if ($DistroName) {
      @('-d', $DistroName, '-e', 'sh', '-c', $probeSh)
    } else {
      @('-e', 'sh', '-c', $probeSh)
    }
    try {
      $res = Invoke-ExternalCapture -FilePath $WslPath -ArgList $probeArgs
    } catch {
      return $null
    }
    if ($res.ExitCode -ne 0) {
      return $null
    }
    $kv = @{}
    foreach ($line in ($res.Stdout -split "\r?\n")) {
      if ($line -match '^([A-Z_]+)=(.*)$') {
        $kv[$Matches[1]] = $Matches[2].Trim()
      }
    }
    if ($kv['OS'] -ne 'Linux' -or (-not $DistroName -and (Test-InternalWslDistro $kv['DISTRO']))) {
      return $null
    }
    $target = switch ($kv['ARCH']) {
      'x86_64'  { 'x86_64-unknown-linux-gnu' }
      'amd64'   { 'x86_64-unknown-linux-gnu' }
      'aarch64' { 'aarch64-unknown-linux-gnu' }
      'arm64'   { 'aarch64-unknown-linux-gnu' }
      default   { $null }
    }
    return [pscustomobject]@{
      Distro = $DistroName
      Arch   = $kv['ARCH']
      Target = $target
      Libc   = $kv['LIBC']
      TarOk  = ($kv['TAR'] -eq '1')
    }
  }

  function Find-WslTarget {
    param([string]$RequestedDistro)
    $wslCmd = Get-Command wsl.exe -ErrorAction SilentlyContinue
    if (-not $wslCmd) {
      return [pscustomobject]@{ Ready = $false; Reason = 'wsl.exe was not found.' }
    }
    $wslPath = $wslCmd.Source
    if ($RequestedDistro) {
      if ($RequestedDistro -match '[\r\n\0]') {
        throw 'Invalid WSL distribution name.'
      }
      $probe = Get-WslProbe -WslPath $wslPath -DistroName $RequestedDistro
      if (-not $probe) {
        return [pscustomobject]@{
          Ready  = $false
          Reason = "WSL distribution '$RequestedDistro' could not run 'sh'. Verify the name with 'wsl --list --quiet'."
        }
      }
      if ($probe.Libc -eq 'musl') {
        return [pscustomobject]@{
          Ready  = $false
          Reason = "WSL distribution '$RequestedDistro' uses musl libc, while prebuilt Linux binaries require glibc (for example Ubuntu or Debian)."
        }
      }
      if (-not $probe.Target) {
        return [pscustomobject]@{
          Ready  = $false
          Reason = "WSL distribution '$RequestedDistro' reported unsupported Linux architecture '$($probe.Arch)'."
        }
      }
      return [pscustomobject]@{
        Ready         = $true
        WslPath       = $wslPath
        Distro        = $RequestedDistro
        DefaultDistro = ''
        Target        = $probe.Target
        TarOk         = $probe.TarOk
      }
    }

    $allDistros = @()
    $defaultDistro = ''
    try {
      # Read the default distribution from --all so transient (e.g. exporting) defaults
      # are still recognized and printed commands do not drop `-d <Distro>`.
      $allRes = Invoke-ExternalCapture -FilePath $wslPath -ArgList @('--list', '--all', '--quiet') -ExtraEnv @{ WSL_UTF8 = '1' }
      if ($allRes.ExitCode -eq 0) {
        $allWithTransient = @(
          $allRes.Stdout -split "\r?\n" |
            ForEach-Object { $_.Trim() } |
            Where-Object { $_ -ne '' }
        )
        if ($allWithTransient.Count -gt 0) {
          $defaultDistro = $allWithTransient[0]
        }
      }
    } catch {
      $defaultDistro = ''
    }
    try {
      $listRes = Invoke-ExternalCapture -FilePath $wslPath -ArgList @('--list', '--quiet') -ExtraEnv @{ WSL_UTF8 = '1' }
      if ($listRes.ExitCode -eq 0) {
        $allDistros = @(
          $listRes.Stdout -split "\r?\n" |
            ForEach-Object { $_.Trim() } |
            Where-Object { $_ -ne '' }
        )
        if (-not $defaultDistro -and $allDistros.Count -gt 0) {
          $defaultDistro = $allDistros[0]
        }
      }
    } catch {
      $allDistros = @()
    }

    $candidates = @()
    $skippedInternal = @()
    $skippedMusl = @()
    foreach ($name in $allDistros) {
      if (Test-InternalWslDistro $name) {
        $skippedInternal += $name
      } else {
        $candidates += $name
      }
    }

    # If `wsl --list --quiet` yielded nothing (e.g. redirected-stdout WSL quirks),
    # still probe the default distribution directly.
    if ($allDistros.Count -eq 0 -and -not (Test-InternalWslDistro $defaultDistro)) {
      $probe = Get-WslProbe -WslPath $wslPath -DistroName ''
      if ($probe -and $probe.Target -and $probe.Libc -ne 'musl') {
        return [pscustomobject]@{
          Ready         = $true
          WslPath       = $wslPath
          Distro        = ''
          DefaultDistro = ''
          Target        = $probe.Target
          TarOk         = $probe.TarOk
        }
      }
      if ($probe -and $probe.Libc -eq 'musl') {
        return [pscustomobject]@{
          Ready  = $false
          Reason = 'Default WSL distribution uses musl libc (or is an internal VM such as docker-desktop). Install Ubuntu with: wsl --install -d Ubuntu'
        }
      }
      return [pscustomobject]@{
        Ready  = $false
        Reason = 'No runnable WSL2 Linux distribution was found. Install Ubuntu with: wsl --install -d Ubuntu'
      }
    }

    foreach ($name in $candidates) {
      $probe = Get-WslProbe -WslPath $wslPath -DistroName $name
      if (-not $probe) {
        continue
      }
      if ($probe.Libc -eq 'musl') {
        $skippedMusl += $name
        continue
      }
      if (-not $probe.Target) {
        continue
      }
      return [pscustomobject]@{
        Ready         = $true
        WslPath       = $wslPath
        Distro        = $name
        DefaultDistro = $defaultDistro
        Target        = $probe.Target
        TarOk         = $probe.TarOk
      }
    }

    if ($candidates.Count -eq 0) {
      if ($skippedInternal.Count -eq 0) { $skippedInternal += $defaultDistro }
      return [pscustomobject]@{
        Ready  = $false
        Reason = "Only internal container-engine WSL distributions were found ($($skippedInternal -join ', ')). Install a user Linux distribution with: wsl --install -d Ubuntu"
      }
    }
    if ($skippedMusl.Count -gt 0) {
      return [pscustomobject]@{
        Ready  = $false
        Reason = "Found WSL distribution(s) with musl libc ($($skippedMusl -join ', ')); prebuilt Linux binaries require glibc (for example Ubuntu or Debian)."
      }
    }
    return [pscustomobject]@{
      Ready  = $false
      Reason = "Found WSL distribution(s) ($($candidates -join ', ')), but none could run a supported glibc Linux environment."
    }
  }

  function Test-DockerReady {
    $docker = Get-Command docker.exe -ErrorAction SilentlyContinue
    if (-not $docker) { return $false }
    try {
      $res = Invoke-ExternalCapture -FilePath $docker.Source -ArgList @('compose', 'version')
      return ($res.ExitCode -eq 0)
    } catch {
      return $false
    }
  }

  function Resolve-LatestVersion {
    param([string]$RepoSlug)
    $apiUrl = "https://api.github.com/repos/$RepoSlug/releases/latest"
    try {
      $release = Invoke-RestMethod -Uri $apiUrl -Headers $ApiHeaders -UserAgent $UserAgent
      if ($release -and $release.tag_name) {
        return [string]$release.tag_name
      }
    } catch {
      # Fall back to the GitHub releases redirect when the unauthenticated API is rate-limited.
    }

    $redirectUrl = "https://github.com/$RepoSlug/releases/latest"
    $req = [System.Net.HttpWebRequest]::Create($redirectUrl)
    $req.Method = 'HEAD'
    $req.AllowAutoRedirect = $false
    $req.UserAgent = $UserAgent
    $resp = $null
    try {
      $resp = $req.GetResponse()
    } catch [System.Net.WebException] {
      $resp = $_.Exception.Response
    }
    if ($resp) {
      try {
        $loc = $resp.Headers['Location']
        if ($loc -and $loc -match '/releases/tag/(v?[^/?#]+)$') {
          return $Matches[1]
        }
      } finally {
        $resp.Close()
      }
    }
    throw "Could not resolve latest release tag for $RepoSlug. Pass -Version vX.Y.Z (or set GEMINI_GATEWAY_VERSION) and retry."
  }

  function Get-ExpectedSha256 {
    param(
      [string]$SumsContent,
      [string]$ArchiveName
    )
    foreach ($line in ($SumsContent -split "\r?\n")) {
      if ($line -match '^\s*([0-9a-fA-F]{64})\s+\*?(.+?)\s*$') {
        if ($Matches[2] -eq $ArchiveName) {
          return $Matches[1].ToLowerInvariant()
        }
      }
    }
    return $null
  }

  $wslTarget = $null
  if ($Mode -eq 'auto') {
    $wslTarget = Find-WslTarget -RequestedDistro $Distro
    if ($wslTarget.Ready) {
      $Mode = 'wsl'
    } elseif (Test-DockerReady) {
      Write-Host "WSL2 Linux distro check: $($wslTarget.Reason)" -ForegroundColor Yellow
      Write-Host 'Switching to Docker Compose mode (use -Mode wsl after installing Ubuntu to use WSL2).' -ForegroundColor Cyan
      $Mode = 'docker'
    } else {
      Write-Host 'This helper needs a glibc WSL2 distribution or Docker Desktop. For native Windows, use the source build in the README.' -ForegroundColor Yellow
      Write-Host "  Detail: $($wslTarget.Reason)"
      Write-Host ''
      Write-Host 'Option 1 - Install WSL2 Ubuntu (run in an elevated PowerShell window):' -ForegroundColor Cyan
      Write-Host '  wsl --install -d Ubuntu'
      Write-Host 'Then re-run:'
      Write-Host "  irm $InstallPs1Url | iex"
      Write-Host ''
      Write-Host 'Option 2 - Install Docker Desktop, then run:' -ForegroundColor Cyan
      Write-Host "  & ([scriptblock]::Create((irm $InstallPs1Url))) -Mode docker"
      throw 'Neither a runnable glibc WSL2 Linux distribution nor Docker Compose was detected.'
    }
  }

  if ($Mode -eq 'wsl') {
    if (-not $wslTarget) {
      $wslTarget = Find-WslTarget -RequestedDistro $Distro
    }
    if (-not $wslTarget.Ready) {
      throw "$($wslTarget.Reason) Install Ubuntu with 'wsl --install -d Ubuntu', or pass -Mode docker."
    }

    if ($Version -eq '') {
      $Version = Resolve-LatestVersion -RepoSlug $Repo
    }
    if ($Version -notmatch '^v') {
      $Version = "v$Version"
    }
    if ($Version -notmatch '^v[0-9]+\.[0-9]+\.[0-9]+([-.][0-9A-Za-z.]+)?$') {
      throw "Invalid version format: $Version"
    }

    $target = $wslTarget.Target
    $baseUrl = "https://github.com/$Repo/releases/download/$Version"
    $distroLabel = if ($wslTarget.Distro) { "WSL2 ($($wslTarget.Distro))" } else { 'WSL2' }

    $tmpDir = Join-Path ([System.IO.Path]::GetTempPath()) ('gemini-gateway-install-' + [System.Guid]::NewGuid().ToString('N'))
    New-Item -ItemType Directory -Force -Path $tmpDir | Out-Null
    try {
      $sumsPath = Join-Path $tmpDir 'checksums.txt'
      $sumsName = ''
      $archive = ''
      $extractName = ''
      $expectedSha = $null

      $distSumsLoaded = $false
      try {
        Invoke-WebRequest -Uri "$baseUrl/sha256.sum" -OutFile $sumsPath -UserAgent $UserAgent -UseBasicParsing
        $distSumsLoaded = $true
      } catch {
        $distSumsLoaded = $false
      }

      if ($distSumsLoaded) {
        $sumsName = 'sha256.sum'
        $archive = "gemini-gateway-$target.tar.gz"
        $extractName = "gemini-gateway-$target"
        $sumsText = [System.IO.File]::ReadAllText($sumsPath)
        $expectedSha = Get-ExpectedSha256 -SumsContent $sumsText -ArchiveName $archive
      } else {
        $sumsName = 'SHA256SUMS.txt'
        $archive = "gemini-gateway-$Version-$target.tar.gz"
        $extractName = "gemini-gateway-$Version-$target"
        Invoke-WebRequest -Uri "$baseUrl/SHA256SUMS.txt" -OutFile $sumsPath -UserAgent $UserAgent -UseBasicParsing
        $sumsText = [System.IO.File]::ReadAllText($sumsPath)
        $expectedSha = Get-ExpectedSha256 -SumsContent $sumsText -ArchiveName $archive
      }
      if (-not $expectedSha) {
        throw "Checksum entry for $archive was not found in $sumsName."
      }

      $archivePath = Join-Path $tmpDir $archive
      Write-Host "Downloading $archive from $Repo ($Version) on Windows..." -ForegroundColor Cyan
      Invoke-WebRequest -Uri "$baseUrl/$archive" -OutFile $archivePath -UserAgent $UserAgent -UseBasicParsing

      $actualSha = (Get-FileHash -LiteralPath $archivePath -Algorithm SHA256).Hash.ToLowerInvariant()
      if ($actualSha -ne $expectedSha) {
        throw "SHA-256 verification failed for $archive (expected $expectedSha, actual $actualSha)."
      }
      Write-Host "Verified SHA-256: $actualSha" -ForegroundColor Green

      Write-Host "Installing gemini-gateway into $distroLabel..." -ForegroundColor Cyan
      $wslPrefixArgs = if ($wslTarget.Distro) { @('-d', $wslTarget.Distro) } else { @() }

      if ($wslTarget.TarOk) {
        $relBin = "$extractName/gemini-gateway"
        $installSh = 'tmp=$(mktemp -d "${TMPDIR:-/tmp}/gemini-gateway-install.XXXXXXXX"); ' +
          'trap ''rm -rf "$tmp"'' EXIT INT TERM; ' +
          'tar -xzf - -C "$tmp"; ' +
          "bin=""`$tmp/$relBin""; " +
          '[ -f "$bin" ] || { echo "error: extracted archive did not contain gemini-gateway" >&2; exit 1; }; ' +
          'dir="$HOME/.local/bin"; mkdir -p "$dir"; ' +
          'tmpbin="$dir/.gemini-gateway.tmp.$$"; ' +
          'cp "$bin" "$tmpbin"; chmod 0755 "$tmpbin"; mv -f "$tmpbin" "$dir/gemini-gateway"; ' +
          'echo "Installed: $dir/gemini-gateway"; "$dir/gemini-gateway" --version'
        $exitCode = Invoke-ExternalWithStdinFile -FilePath $wslTarget.WslPath -ArgList ($wslPrefixArgs + @('-e', 'sh', '-eu', '-c', $installSh)) -StdinFilePath $archivePath
      } else {
        $tarCmd = Get-Command tar.exe -ErrorAction SilentlyContinue
        if (-not $tarCmd) {
          throw "Neither WSL tar+gzip nor Windows tar.exe is available. Install tar and gzip in $distroLabel and retry."
        }
        $extractDir = Join-Path $tmpDir 'extract'
        New-Item -ItemType Directory -Force -Path $extractDir | Out-Null
        $tarRes = Invoke-ExternalCapture -FilePath $tarCmd.Source -ArgList @('-xzf', $archivePath, '-C', $extractDir)
        if ($tarRes.ExitCode -ne 0) {
          throw "Windows tar.exe failed to extract $archive (exit $($tarRes.ExitCode)): $($tarRes.Stderr)"
        }
        $binPath = Join-Path (Join-Path $extractDir $extractName) 'gemini-gateway'
        if (-not (Test-Path -LiteralPath $binPath)) {
          throw "Extracted archive did not contain expected binary: $binPath"
        }
        $installSh = 'dir="$HOME/.local/bin"; mkdir -p "$dir"; ' +
          'tmpbin="$dir/.gemini-gateway.tmp.$$"; ' +
          'trap ''rm -f "$tmpbin"'' EXIT INT TERM; ' +
          'cat > "$tmpbin"; chmod 0755 "$tmpbin"; mv -f "$tmpbin" "$dir/gemini-gateway"; ' +
          'echo "Installed: $dir/gemini-gateway"; "$dir/gemini-gateway" --version'
        $exitCode = Invoke-ExternalWithStdinFile -FilePath $wslTarget.WslPath -ArgList ($wslPrefixArgs + @('-e', 'sh', '-eu', '-c', $installSh)) -StdinFilePath $binPath
      }

      if ($exitCode -ne 0) {
        throw "$distroLabel installation exited with code $exitCode."
      }
    } finally {
      if ($tmpDir -and (Test-Path -LiteralPath $tmpDir)) {
        Remove-Item -LiteralPath $tmpDir -Recurse -Force -ErrorAction SilentlyContinue
      }
    }

    $runPrefix = if ($wslTarget.Distro -and ((-not $wslTarget.DefaultDistro) -or ($wslTarget.Distro -ne $wslTarget.DefaultDistro))) {
      'wsl -d ' + (Format-Win32Arg $wslTarget.Distro)
    } else {
      'wsl'
    }
    Write-Host ''
    Write-Host "Done. Start inside $distroLabel with:" -ForegroundColor Green
    Write-Host "  $runPrefix -e sh -c `"~/.local/bin/gemini-gateway init`""
    Write-Host 'Before Google sign-in, configure an authorized OAuth client in this WSL distribution.'
    Write-Host 'Set GATEWAY_OAUTH_CLIENT_ID and GATEWAY_OAUTH_CLIENT_SECRET in ~/.gemini-mcp/.env (mode 0600).'
    Write-Host 'Start with that file:'
    Write-Host "  $runPrefix -e sh -c `"GATEWAY_ENV_FILE=~/.gemini-mcp/.env ~/.local/bin/gemini-gateway start`""
    Write-Host 'Or start without the file for a health check or an already imported profile:'
    Write-Host "  $runPrefix -e sh -c `"~/.local/bin/gemini-gateway start`""
    Write-Host 'Leave this window open. In another PowerShell window, check Windows access:'
    Write-Host '  Invoke-RestMethod http://127.0.0.1:47821/health'
    Write-Host 'If healthy, open http://127.0.0.1:47821/admin/ in your Windows browser.'
    return
  }

  if ($Mode -eq 'docker') {
    if (-not (Test-DockerReady)) {
      throw "Docker Compose was not found. Install Docker Desktop first, or pass -Mode wsl."
    }
    New-Item -ItemType Directory -Force -Path $Dir | Out-Null
    Write-Host "Preparing hardened Docker Compose workspace in $Dir ..." -ForegroundColor Cyan
    foreach ($file in @('Dockerfile', 'compose.yaml', '.env.example')) {
      Invoke-WebRequest -Uri "$RawBase/$file" -OutFile (Join-Path $Dir $file) -UserAgent $UserAgent -UseBasicParsing
    }
    $envPath = Join-Path $Dir '.env'
    if (-not (Test-Path -LiteralPath $envPath)) {
      Copy-Item -LiteralPath (Join-Path $Dir '.env.example') -Destination $envPath
    }
    Write-Host ''
    Write-Host "Prepared $Dir" -ForegroundColor Green
    Write-Host 'Next steps:'
    Write-Host "  1. Edit $envPath and set GATEWAY_ADMIN_PASSWORD, GATEWAY_OAUTH_CLIENT_ID, and GATEWAY_OAUTH_CLIENT_SECRET."
    Write-Host "  2. Clone the repository or run: git clone https://github.com/$Repo.git `"$Dir\src`""
    Write-Host "  3. Copy .env into `"$Dir\src\.env`" and run: docker compose up --build -d"
    Write-Host '  4. Open http://127.0.0.1:47821/admin/'
    return
  }
} -Mode $Mode -Version $Version -Dir $Dir -Distro $Distro -BoundParams $PSBoundParameters

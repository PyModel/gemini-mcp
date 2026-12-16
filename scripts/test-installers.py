#!/usr/bin/env python3
"""Regression tests for scripts/install-windows.ps1, scripts/install.sh, and Windows docs."""

from __future__ import annotations

import hashlib
import html
import http.server
import os
import platform
import re
import shutil
import stat
import subprocess
import sys
import tarfile
import tempfile
import threading
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PS1_PATH = ROOT / "scripts" / "install-windows.ps1"
SH_PATH = ROOT / "scripts" / "install.sh"
DOCS_HTML_PATH = ROOT / "docs" / "index.html"


def clean_env(overrides: dict[str, str] | None = None) -> dict[str, str]:
    """Return a copy of os.environ with ambient GEMINI_GATEWAY_* overrides removed."""
    env = {k: v for k, v in os.environ.items() if not k.startswith("GEMINI_GATEWAY_")}
    if overrides:
        env.update(overrides)
    return env


def run(cmd: list[str], *, env: dict[str, str] | None = None, cwd: Path | None = None) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        cmd,
        env=env,
        cwd=str(cwd or ROOT),
        capture_output=True,
        text=True,
        check=False,
    )


def assert_ps1_bytes_and_static_invariants() -> None:
    raw = PS1_PATH.read_bytes()
    assert not raw.startswith(b"\xef\xbb\xbf"), "scripts/install-windows.ps1 must not have a UTF-8 BOM (breaks irm | iex)"
    assert not raw.startswith((b"\xff\xfe", b"\xfe\xff")), "scripts/install-windows.ps1 must not have a UTF-16 BOM"
    non_ascii = [(i, b) for i, b in enumerate(raw) if b >= 128]
    assert not non_ascii, f"scripts/install-windows.ps1 must be pure 7-bit ASCII; found non-ASCII bytes: {non_ascii[:5]}"
    text = raw.decode("ascii")
    assert "[CmdletBinding()]" not in text, "Avoid top-level [CmdletBinding()] in irm | iex installer scripts"
    assert "'User-Agent'" not in text and '"User-Agent"' not in text, (
        "Windows PowerShell 5.1 rejects User-Agent in -Headers; use -UserAgent parameter instead"
    )
    wsl_steps = text.split("Done. Start inside", 1)[1].split("    return", 1)[0]
    for key in ("GATEWAY_OAUTH_CLIENT_ID", "GATEWAY_OAUTH_CLIENT_SECRET"):
        assert key in wsl_steps, f"WSL instructions omit {key}"
    assert "GATEWAY_ENV_FILE" in wsl_steps and "0600" in wsl_steps
    print("PASS: install-windows.ps1 byte invariants (pure 7-bit ASCII, no BOM)")


def assert_source_copy() -> None:
    page = DOCS_HTML_PATH.read_text(encoding="utf-8")
    source = page.split('id="install-source"', 1)[1].split("</pre>", 1)[0]
    copied = html.unescape(source.split('data-copy="', 1)[1].split('"', 1)[0])
    shown = html.unescape(source.split("<pre><code>", 1)[1].split("</code>", 1)[0])
    assert "&&" not in copied and copied == shown, f"PowerShell 5.1 needs the displayed commands on separate lines: {copied}"
    assert "cargo build --release --locked --bin gemini-gateway" in copied.splitlines()


def windows_setup_commands() -> list[str]:
    page = DOCS_HTML_PATH.read_text(encoding="utf-8")
    panel = page.split('id="install-windows"', 1)[1].split('id="install-source"', 1)[0]
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    guide = readme.split("### Windows\n", 1)[1].split("### Verify Release Downloads", 1)[0]
    for doc in (guide, panel):
        for setting in ("GATEWAY_OAUTH_CLIENT_ID=", "GATEWAY_OAUTH_CLIENT_SECRET="):
            assert 0 <= doc.find(setting) < doc.find("GATEWAY_ENV_FILE"), f"Missing setup before startup: {setting}"
        for step in ("-Mode wsl -Distro Ubuntu", "http://127.0.0.1:47821/health",
                     "OAUTH_PROFILE_REQUIRED", "ERR_CONNECTION_REFUSED", "http://127.0.0.1:47821/mcp"):
            assert step in doc, f"Windows instructions omit {step}"

    blocks = re.findall(r"```powershell\n(.*?)\n```", guide, re.S)
    copied = [html.unescape(value) for value in re.findall(r'data-copy="([^"]+)"', panel)]
    assert copied == blocks, "Windows Copy commands must match the README PowerShell blocks"
    for cmd in copied:
        assert "&&" not in cmd and f"<pre><code>{cmd}</code></pre>" in html.unescape(panel), cmd
    return blocks


def assert_docs_wsl_oneliner() -> None:
    html = DOCS_HTML_PATH.read_text(encoding="utf-8")
    m = re.search(r"data-copy='(wsl [^']+)'", html)
    assert m, "Expected single-quoted data-copy attribute for direct WSL2 one-liner in docs/index.html"
    cmd = m.group(1)
    assert "-d Ubuntu" in cmd, f"Direct WSL2 one-liner should target -d Ubuntu: {cmd}"
    assert "command -v curl" in cmd and "command -v wget" in cmd, f"Direct WSL2 one-liner must handle curl and wget: {cmd}"
    assert "--secure-protocol=TLSv1_2" in cmd and "--https-only" in cmd, (
        f"Direct WSL2 one-liner wget fallback must enforce GNU wget TLS 1.2 + HTTPS-only: {cmd}"
    )
    inner_m = re.search(r'-c "([^"]+)"$', cmd)
    assert inner_m, f"Expected double-quoted sh -c payload in WSL2 one-liner: {cmd}"
    payload = inner_m.group(1)
    for forbidden in ("$", "`", "%", '"', "'"):
        assert forbidden not in payload, (
            f"WSL2 one-liner payload must not contain {forbidden!r} (unsafe across PowerShell 5.1/7 and cmd.exe): {payload}"
        )
    if os.name != "nt":
        res = run(["/bin/sh", "-n", "-c", payload])
        assert res.returncode == 0, f"WSL2 one-liner payload failed sh -n: {res.stderr}"
    print("PASS: docs/index.html direct WSL2 one-liner syntax and Windows quoting safety")


def run_powershell_checks(shell_bin: str, commands: list[str]) -> None:
    label = Path(shell_bin).name
    is_win = os.name == "nt"

    # 1. Verify raw bytes parse cleanly under BOTH ISO-8859-1 (Windows PS 5.1 irm) and UTF-8 (PS 7 irm),
    #    with zero ExitStatementAst nodes and zero assignments to automatic variable $args.
    parse_and_ast_script = r"""
$ErrorActionPreference = 'Stop'
[void][scriptblock]::Create($env:TEST_WINDOWS_COMMANDS)
$bytes = [System.IO.File]::ReadAllBytes($env:TEST_PS1_PATH)
foreach ($encName in @('ISO-8859-1', 'UTF-8')) {
  $enc = if ($encName -eq 'UTF-8') { [System.Text.Encoding]::UTF8 } else { [System.Text.Encoding]::GetEncoding('ISO-8859-1') }
  $text = $enc.GetString($bytes)
  $tokens = $null
  $errors = $null
  $ast = [System.Management.Automation.Language.Parser]::ParseInput($text, [ref]$tokens, [ref]$errors)
  if ($errors.Count -ne 0) {
    $msg = ($errors | ForEach-Object { "Line $($_.Extent.StartLineNumber) Col $($_.Extent.StartColumnNumber): $($_.Message)" }) -join "`n"
    throw "$encName parse failed:`n$msg"
  }
  $exits = @($ast.FindAll({ param($n) $n -is [System.Management.Automation.Language.ExitStatementAst] }, $true))
  if ($exits.Count -ne 0) {
    throw "Found $($exits.Count) PowerShell ExitStatementAst node(s); irm | iex scripts must use return/throw, not exit."
  }
  $badArgs = @($ast.FindAll({
    param($n)
    $n -is [System.Management.Automation.Language.AssignmentStatementAst] -and
    $n.Left -is [System.Management.Automation.Language.VariableExpressionAst] -and
    $n.Left.VariablePath.UserPath -ieq 'args'
  }, $true))
  if ($badArgs.Count -ne 0) {
    throw "Found assignment to automatic variable `$args."
  }
}
Write-Output 'AST_OK'
"""
    env = clean_env({"TEST_PS1_PATH": str(PS1_PATH), "TEST_WINDOWS_COMMANDS": "\n".join(commands)})
    res = run([shell_bin, "-NoProfile", "-Command", parse_and_ast_script], env=env)
    assert res.returncode == 0 and "AST_OK" in res.stdout, (
        f"{label} parse/AST check failed:\nstdout={res.stdout}\nstderr={res.stderr}"
    )

    # 2. Serve scripts/install-windows.ps1 on loopback HTTP (Content-Type: text/plain, NO charset — exact PS 5.1 irm case)
    #    and run `irm http://127.0.0.1:<port>/install.ps1 | iex` with no wsl/docker on PATH.
    ps1_bytes = PS1_PATH.read_bytes()

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self) -> None:  # noqa: N802
            if self.path == "/release.json":
                body = b'{"tag_name":"v0.1.0"}'
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return
            self.send_response(200)
            self.send_header("Content-Type", "text/plain")
            self.send_header("Content-Length", str(len(ps1_bytes)))
            self.end_headers()
            self.wfile.write(ps1_bytes)

        def log_message(self, format: str, *args: object) -> None:  # noqa: A002
            return

    server = http.server.HTTPServer(("127.0.0.1", 0), Handler)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        with tempfile.TemporaryDirectory() as empty_dir:
            iex_script = r"""
$ErrorActionPreference = 'Continue'
$ProgressPreference = 'Continue'
$env:PATH = $env:TEST_EMPTY_DIR
$port = $env:TEST_PORT
$caught = ''
try {
  irm "http://127.0.0.1:$port/install.ps1" | iex
} catch {
  $caught = $_.Exception.Message
}
if ($caught -notmatch 'Neither a runnable glibc WSL2 Linux distribution nor Docker Compose was detected') {
  throw "Unexpected irm | iex outcome: '$caught'"
}
if ($ErrorActionPreference -ne 'Continue') {
  throw "irm | iex leaked ErrorActionPreference=$ErrorActionPreference"
}
if ($ProgressPreference -ne 'Continue') {
  throw "irm | iex leaked ProgressPreference=$ProgressPreference"
}
if (Get-Command Find-WslTarget -ErrorAction SilentlyContinue) {
  throw 'irm | iex leaked internal helper function Find-WslTarget'
}
# Verify PS 5.1/7 compatible Invoke-RestMethod and Invoke-WebRequest -UserAgent calls
$rel = Invoke-RestMethod -Uri "http://127.0.0.1:$port/release.json" -Headers @{ Accept = 'application/vnd.github+json' } -UserAgent 'gemini-mcp-windows-installer'
if ($rel.tag_name -ne 'v0.1.0') {
  throw "Unexpected release JSON tag_name: $($rel.tag_name)"
}
$tmpFile = Join-Path $env:TEST_EMPTY_DIR 'downloaded.ps1'
Invoke-WebRequest -Uri "http://127.0.0.1:$port/install.ps1" -OutFile $tmpFile -UserAgent 'gemini-mcp-windows-installer' -UseBasicParsing
if ((Get-Item -LiteralPath $tmpFile).Length -ne [int]$env:TEST_EXPECTED_LEN) {
  throw 'Downloaded byte length mismatch'
}
Write-Output 'IEX_ISOLATION_OK'
"""
            iex_env = clean_env(
                {
                    "TEST_EMPTY_DIR": empty_dir,
                    "TEST_PORT": str(port),
                    "TEST_EXPECTED_LEN": str(len(ps1_bytes)),
                }
            )
            res = run([shell_bin, "-NoProfile", "-Command", iex_script], env=iex_env)
            assert res.returncode == 0 and "IEX_ISOLATION_OK" in res.stdout, (
                f"{label} loopback irm | iex test failed:\nstdout={res.stdout}\nstderr={res.stderr}"
            )
    finally:
        server.shutdown()
        server.server_close()

    # 3. Load pure helper functions directly from scripts/install-windows.ps1 AST and unit-test them.
    helper_unit_script = r"""
$ErrorActionPreference = 'Stop'
$text = [System.IO.File]::ReadAllText($env:TEST_PS1_PATH)
$tokens = $null; $errors = $null
$ast = [System.Management.Automation.Language.Parser]::ParseInput($text, [ref]$tokens, [ref]$errors)
if ($errors.Count -ne 0) { throw 'Parse error' }
$wanted = @('Format-Win32Arg', 'Decode-NativeBytes', 'Get-ExpectedSha256', 'Test-InternalWslDistro', 'Invoke-ExternalWithStdinFile',
            'Find-WslTarget', 'Get-WslProbe')
foreach ($fn in $ast.FindAll({ param($n) $n -is [System.Management.Automation.Language.FunctionDefinitionAst] }, $true)) {
  if ($wanted -contains $fn.Name) {
    Invoke-Expression $fn.Extent.Text
  }
}

if ((Format-Win32Arg 'Ubuntu') -ne 'Ubuntu') { throw 'Format-Win32Arg plain failed' }
if ((Format-Win32Arg '') -ne '""') { throw 'Format-Win32Arg empty failed' }
if ((Format-Win32Arg 'a b') -ne '"a b"') { throw 'Format-Win32Arg space failed' }
if ((Format-Win32Arg 'a "b" c\') -ne '"a \"b\" c\\"') { throw 'Format-Win32Arg quote/slash failed' }

$u16 = [System.Text.Encoding]::Unicode.GetBytes([char]0xFEFF + "docker-desktop`r`nUbuntu`r`n")
if ((Decode-NativeBytes $u16) -ne "docker-desktop`r`nUbuntu`r`n") { throw 'Decode-NativeBytes UTF-16LE failed' }
$u8 = [byte[]]@(0xEF, 0xBB, 0xBF) + [System.Text.Encoding]::UTF8.GetBytes("Ubuntu`n")
if ((Decode-NativeBytes $u8) -ne "Ubuntu`n") { throw 'Decode-NativeBytes UTF-8 BOM failed' }

if (-not (Test-InternalWslDistro 'docker-desktop')) { throw 'docker-desktop should be internal' }
if (-not (Test-InternalWslDistro 'docker-desktop-data')) { throw 'docker-desktop-data should be internal' }
if (-not (Test-InternalWslDistro 'podman-machine-default')) { throw 'podman-machine-default should be internal' }
if (Test-InternalWslDistro 'Ubuntu') { throw 'Ubuntu should not be internal' }
if (Test-InternalWslDistro 'nod-dev') { throw 'Do not exclude custom distro names' }

function Get-Command { return @{ Source = 'mock-wsl.exe' } }
function Invoke-ExternalCapture {
  param($FilePath, $ArgList, $ExtraEnv)
  if ($ArgList[0] -eq '--list') { return @{ ExitCode = 0; Stdout = $distros } }
  $script:probes += $ArgList[1]
  return @{ ExitCode = 0; Stdout = "OS=Linux`nARCH=x86_64`nLIBC=glibc`nTAR=1`nDISTRO=$generated`n" }
}
$generated = 'nod-012345abcdef'
$distros = $generated
$script:probes = @()
if ((Find-WslTarget).Ready -or $script:probes.Count) { throw 'Auto-selected a generated nod distro' }
$distros = "$generated`nUbuntu"
if ((Find-WslTarget).Distro -ne 'Ubuntu' -or ($script:probes -join ',') -ne 'Ubuntu') {
  throw 'Expected to probe only Ubuntu'
}
$distros = ''
if ((Find-WslTarget).Ready) { throw 'Empty listing bypassed the default distro filter' }
if ((Find-WslTarget -RequestedDistro $generated).Distro -ne $generated) { throw 'Explicit distro ignored' }

$sha = 'A' * 64
$sums = "$sha  *gemini-gateway-v0.1.0-x86_64-unknown-linux-gnu.tar.gz`n"
if ((Get-ExpectedSha256 -SumsContent $sums -ArchiveName 'gemini-gateway-v0.1.0-x86_64-unknown-linux-gnu.tar.gz') -ne ('a' * 64)) {
  throw 'Get-ExpectedSha256 failed'
}
if ($null -ne (Get-ExpectedSha256 -SumsContent $sums -ArchiveName 'other.tar.gz')) {
  throw 'Get-ExpectedSha256 missing should be null'
}
Write-Output 'HELPERS_OK'
"""
    res_helpers = run([shell_bin, "-NoProfile", "-Command", helper_unit_script], env=env)
    assert res_helpers.returncode == 0 and "HELPERS_OK" in res_helpers.stdout, (
        f"{label} helper unit tests failed:\nstdout={res_helpers.stdout}\nstderr={res_helpers.stderr}"
    )

    # 4. Mocked WSL2 discovery + binary stdin-streaming tests on POSIX pwsh.
    if not is_win:
        run_posix_pwsh_wsl_mock_tests(shell_bin)

    print(f"PASS: {label} parse (ISO-8859-1 + UTF-8), AST, helpers, and loopback irm | iex isolation")


def make_exec(path: Path, body: str) -> None:
    path.write_text(body, encoding="utf-8")
    path.chmod(path.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)


def run_posix_pwsh_wsl_mock_tests(pwsh_bin: str) -> None:
    with tempfile.TemporaryDirectory() as tmp:
        mock_bin = Path(tmp) / "bin"
        mock_bin.mkdir()
        log_file = Path(tmp) / "wsl.log"

        # Case A: UTF-16LE output with transient default in --all and docker-desktop/Alpine/Ubuntu in --quiet.
        make_exec(
            mock_bin / "wsl.exe",
            """#!/usr/bin/env python3
import os, sys
with open(os.environ["TEST_WSL_LOG"], "a", encoding="utf-8") as f:
    f.write("ARGS:" + "|".join(sys.argv[1:]) + "\\n")
args = sys.argv[1:]
if args == ["--list", "--all", "--quiet"]:
    payload = "\\ufeffExportingDefault\\r\\ndocker-desktop\\r\\ndocker-desktop-data\\r\\nAlpine\\r\\nUbuntu\\r\\n"
    sys.stdout.buffer.write(payload.encode("utf-16-le"))
    sys.exit(0)
if args == ["--list", "--quiet"]:
    payload = "\\ufeffdocker-desktop\\r\\ndocker-desktop-data\\r\\nAlpine\\r\\nUbuntu\\r\\n"
    sys.stdout.buffer.write(payload.encode("utf-16-le"))
    sys.exit(0)
if len(args) >= 4 and args[0] == "-d" and args[1] == "Alpine":
    sys.stdout.write("OS=Linux\\nARCH=x86_64\\nLIBC=musl\\nTAR=1\\n")
    sys.exit(0)
if len(args) >= 4 and args[0] == "-d" and args[1] == "Ubuntu":
    sys.stdout.write("OS=Linux\\nARCH=x86_64\\nLIBC=glibc\\nTAR=1\\n")
    sys.exit(0)
sys.exit(1)
""",
        )
        env = clean_env(
            {
                "PATH": f"{mock_bin}:{os.environ.get('PATH', '')}",
                "TEST_WSL_LOG": str(log_file),
            }
        )
        res = run(
            [
                pwsh_bin,
                "-NoProfile",
                "-File",
                str(PS1_PATH),
                "-Mode",
                "wsl",
                "-Version",
                "invalid!version",
            ],
            env=env,
        )
        assert res.returncode != 0
        combined = res.stdout + res.stderr
        assert "Invalid version format" in combined, f"Expected Ubuntu selection then version error, got:\n{combined}"
        logged = log_file.read_text(encoding="utf-8")
        assert "docker-desktop" not in logged, f"Installer must never probe docker-desktop:\n{logged}"
        assert "ExportingDefault" not in logged, f"Installer must not probe transient default from --all:\n{logged}"
        assert "-d|Alpine|-e|sh|-c|" in logged and "-d|Ubuntu|-e|sh|-c|" in logged, f"Expected Alpine skip then Ubuntu probe:\n{logged}"

        # Case B: Only docker-desktop installed -> must explain internal VM distros and not install into it.
        make_exec(
            mock_bin / "wsl.exe",
            """#!/usr/bin/env python3
import sys
if sys.argv[1:] in (["--list", "--quiet"], ["--list", "--all", "--quiet"]):
    sys.stdout.buffer.write("docker-desktop\\r\\ndocker-desktop-data\\r\\n".encode("utf-16-le"))
    sys.exit(0)
sys.exit(1)
""",
        )
        res_b = run([pwsh_bin, "-NoProfile", "-File", str(PS1_PATH), "-Mode", "wsl"], env=env)
        assert res_b.returncode != 0
        combined_b = res_b.stdout + res_b.stderr
        assert "Only internal container-engine WSL distributions were found" in combined_b, (
            f"Expected internal container-engine WSL message, got:\n{combined_b}"
        )

        # Case C: Empty `wsl --list --quiet` (microsoft/WSL#41937 quirk) falls back to probing default distro.
        make_exec(
            mock_bin / "wsl.exe",
            """#!/usr/bin/env python3
import sys
if sys.argv[1:] in (["--list", "--quiet"], ["--list", "--all", "--quiet"]):
    sys.exit(0)
if sys.argv[1:4] == ["-e", "sh", "-c"]:
    sys.stdout.write("OS=Linux\\nARCH=aarch64\\nLIBC=glibc\\nTAR=0\\n")
    sys.exit(0)
sys.exit(1)
""",
        )
        res_c = run(
            [
                pwsh_bin,
                "-NoProfile",
                "-File",
                str(PS1_PATH),
                "-Mode",
                "wsl",
                "-Version",
                "invalid!version",
            ],
            env=env,
        )
        assert res_c.returncode != 0
        combined_c = res_c.stdout + res_c.stderr
        assert "Invalid version format" in combined_c, f"Expected default-distro fallback to succeed probe, got:\n{combined_c}"

        # Case D: Test Invoke-ExternalWithStdinFile streaming a real .tar.gz AND raw binary into real `/bin/sh`
        #         plus a genuine broken-pipe test (>256 KiB payload into a child that closes stdin immediately).
        stage_dir = Path(tmp) / "stage" / "gemini-gateway-v0.1.0-x86_64-unknown-linux-gnu"
        stage_dir.mkdir(parents=True)
        fake_bin = stage_dir / "gemini-gateway"
        make_exec(fake_bin, "#!/bin/sh\necho 'gemini-gateway 0.1.0-streamed'\n")
        tar_path = Path(tmp) / "release.tar.gz"
        with tarfile.open(tar_path, "w:gz") as tf:
            tf.add(stage_dir, arcname="gemini-gateway-v0.1.0-x86_64-unknown-linux-gnu")

        large_payload = Path(tmp) / "large.bin"
        large_payload.write_bytes(b"X" * (512 * 1024))

        fake_home_tar = Path(tmp) / "home_tar"
        fake_home_cat = Path(tmp) / "home_cat"
        fake_home_tar.mkdir()
        fake_home_cat.mkdir()

        stream_script = r"""
$ErrorActionPreference = 'Stop'
$text = [System.IO.File]::ReadAllText($env:TEST_PS1_PATH)
$tokens = $null; $errors = $null
$ast = [System.Management.Automation.Language.Parser]::ParseInput($text, [ref]$tokens, [ref]$errors)
foreach ($fn in $ast.FindAll({ param($n) $n -is [System.Management.Automation.Language.FunctionDefinitionAst] }, $true)) {
  if (@('Format-Win32Arg', 'Invoke-ExternalWithStdinFile') -contains $fn.Name) {
    Invoke-Expression $fn.Extent.Text
  }
}

$relBin = 'gemini-gateway-v0.1.0-x86_64-unknown-linux-gnu/gemini-gateway'
$tarInstallSh = 'tmp=$(mktemp -d "${TMPDIR:-/tmp}/gemini-gateway-install.XXXXXXXX"); ' +
  'trap ''rm -rf "$tmp"'' EXIT INT TERM; ' +
  'tar -xzf - -C "$tmp"; ' +
  "bin=""`$tmp/$relBin""; " +
  '[ -f "$bin" ] || { echo "error: extracted archive did not contain gemini-gateway" >&2; exit 1; }; ' +
  'dir="$HOME/.local/bin"; mkdir -p "$dir"; ' +
  'tmpbin="$dir/.gemini-gateway.tmp.$$"; ' +
  'cp "$bin" "$tmpbin"; chmod 0755 "$tmpbin"; mv -f "$tmpbin" "$dir/gemini-gateway"; ' +
  'echo "Installed: $dir/gemini-gateway"; "$dir/gemini-gateway" --version'

$env:HOME = $env:TEST_HOME_TAR
$code1 = Invoke-ExternalWithStdinFile -FilePath '/bin/sh' -ArgList @('-eu', '-c', $tarInstallSh) -StdinFilePath $env:TEST_TAR_PATH
if ($code1 -ne 0) { throw "tar stream install exited $code1" }

$catInstallSh = 'dir="$HOME/.local/bin"; mkdir -p "$dir"; ' +
  'tmpbin="$dir/.gemini-gateway.tmp.$$"; ' +
  'trap ''rm -f "$tmpbin"'' EXIT INT TERM; ' +
  'cat > "$tmpbin"; chmod 0755 "$tmpbin"; mv -f "$tmpbin" "$dir/gemini-gateway"; ' +
  'echo "Installed: $dir/gemini-gateway"; "$dir/gemini-gateway" --version'

$env:HOME = $env:TEST_HOME_CAT
$code2 = Invoke-ExternalWithStdinFile -FilePath '/bin/sh' -ArgList @('-eu', '-c', $catInstallSh) -StdinFilePath $env:TEST_FAKE_BIN
if ($code2 -ne 0) { throw "cat stream install exited $code2" }

# Close stdin immediately without draining so writing 512 KiB hits EPIPE / IOException.
$code3 = Invoke-ExternalWithStdinFile -FilePath '/bin/sh' -ArgList @('-c', 'exec <&-; exit 42') -StdinFilePath $env:TEST_LARGE_PATH
if ($code3 -ne 42) { throw "expected exit 42 on broken pipe, got $code3" }
Write-Output 'STREAM_INSTALL_OK'
"""
        stream_env = clean_env(
            {
                "TEST_PS1_PATH": str(PS1_PATH),
                "TEST_HOME_TAR": str(fake_home_tar),
                "TEST_HOME_CAT": str(fake_home_cat),
                "TEST_TAR_PATH": str(tar_path),
                "TEST_FAKE_BIN": str(fake_bin),
                "TEST_LARGE_PATH": str(large_payload),
            }
        )
        res_d = run([pwsh_bin, "-NoProfile", "-Command", stream_script], env=stream_env)
        assert res_d.returncode == 0 and "STREAM_INSTALL_OK" in res_d.stdout, (
            f"Case D (stdin streaming install) failed:\nstdout={res_d.stdout}\nstderr={res_d.stderr}"
        )
        assert (fake_home_tar / ".local" / "bin" / "gemini-gateway").is_file()
        assert (fake_home_cat / ".local" / "bin" / "gemini-gateway").is_file()
        assert "gemini-gateway 0.1.0-streamed" in res_d.stdout


def run_posix_install_sh_tests() -> None:
    if os.name == "nt":
        print("SKIP: POSIX install.sh functional tests on Windows")
        return

    for sh_cmd in ("/bin/sh", shutil.which("bash"), shutil.which("dash")):
        if sh_cmd:
            res = run([sh_cmd, "-n", str(SH_PATH)])
            assert res.returncode == 0, f"{sh_cmd} -n failed: {res.stderr}"

    shellcheck = shutil.which("shellcheck")
    if shellcheck:
        res = run([shellcheck, str(SH_PATH)])
        assert res.returncode == 0, f"shellcheck failed:\n{res.stdout}\n{res.stderr}"

    sys_name = platform.system()
    machine = platform.machine()
    if sys_name == "Darwin":
        target = "aarch64-apple-darwin" if machine in ("arm64", "aarch64") else "x86_64-apple-darwin"
    elif sys_name == "Linux":
        target = "aarch64-unknown-linux-gnu" if machine in ("arm64", "aarch64") else "x86_64-unknown-linux-gnu"
    else:
        raise AssertionError(f"Unsupported test OS: {sys_name}")

    version = "v0.1.0"
    archive_name = f"gemini-gateway-{version}-{target}.tar.gz"

    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        stage_dir = tmp_path / "stage" / f"gemini-gateway-{version}-{target}"
        stage_dir.mkdir(parents=True)
        fake_bin = stage_dir / "gemini-gateway"
        make_exec(fake_bin, "#!/bin/sh\necho 'gemini-gateway 0.1.0-mock'\n")

        archive_path = tmp_path / archive_name
        with tarfile.open(archive_path, "w:gz") as tf:
            tf.add(stage_dir, arcname=f"gemini-gateway-{version}-{target}")

        digest = hashlib.sha256(archive_path.read_bytes()).hexdigest()
        sums_path = tmp_path / "SHA256SUMS.txt"
        sums_path.write_text(f"{digest}  {archive_name}\n", encoding="utf-8")
        bad_sums_path = tmp_path / "BAD_SHA256SUMS.txt"
        bad_sums_path.write_text(f"{'0' * 64}  {archive_name}\n", encoding="utf-8")

        def setup_base_tools(bin_dir: Path, *, include_sha: bool = True) -> None:
            bin_dir.mkdir(parents=True, exist_ok=True)
            needed = ["sh", "tar", "gzip", "uname", "mktemp", "awk", "sed", "grep", "head", "mkdir", "cp", "chmod", "mv", "rm"]
            if include_sha:
                needed.extend(["sha256sum", "shasum"])
            for tool in needed:
                found = shutil.which(tool)
                if found:
                    dst = bin_dir / tool
                    if not dst.exists():
                        dst.symlink_to(found)

        base_fixture_env = {
            "HOME": str(tmp_path),
            "TEST_VERSION": version,
            "TEST_ARCHIVE_NAME": archive_name,
            "TEST_ARCHIVE_PATH": str(archive_path),
            "TEST_SUMS_PATH": str(sums_path),
            "TEST_BAD_SUMS_PATH": str(bad_sums_path),
        }

        # Case S1: curl happy path (also resolves latest tag via API JSON)
        s1_bin = tmp_path / "s1_bin"
        setup_base_tools(s1_bin)
        make_exec(
            s1_bin / "curl",
            """#!/bin/sh
set -eu
out=""
url=""
for arg in "$@"; do
  case "$arg" in
    https://*) url="$arg" ;;
  esac
done
while [ $# -gt 0 ]; do
  if [ "$1" = "-o" ]; then out="$2"; shift 2; else shift; fi
done
case "$url" in
  https://api.github.com/repos/*/releases/latest)
    printf '{"tag_name":"%s"}\\n' "$TEST_VERSION"
    ;;
  "https://github.com/"*"/releases/download/${TEST_VERSION}/${TEST_ARCHIVE_NAME}")
    cp "$TEST_ARCHIVE_PATH" "$out"
    ;;
  "https://github.com/"*"/releases/download/${TEST_VERSION}/SHA256SUMS.txt")
    cp "$TEST_SUMS_PATH" "$out"
    ;;
  *)
    echo "unexpected curl url: $url" >&2
    exit 1
    ;;
esac
""",
        )
        s1_install = tmp_path / "s1_out"
        res = run(
            ["/bin/sh", str(SH_PATH), "--dir", str(s1_install)],
            env={**base_fixture_env, "PATH": str(s1_bin), "WSL_DISTRO_NAME": "Ubuntu"},
        )
        assert res.returncode == 0, f"Case S1 (curl) failed:\nstdout={res.stdout}\nstderr={res.stderr}"
        assert "via curl" in res.stdout and "gemini-gateway 0.1.0-mock" in res.stdout

        assert "start --daemon" not in res.stdout and "Invoke-RestMethod http://127.0.0.1:47821/health" in res.stdout

        # Case S2: curl absent, GNU wget present (enforces TLS 1.2 + HTTPS-only)
        s2_bin = tmp_path / "s2_bin"
        setup_base_tools(s2_bin)
        make_exec(
            s2_bin / "wget",
            """#!/bin/sh
set -eu
if [ "${1:-}" = "--help" ]; then
  echo "GNU Wget mock --https-only --secure-protocol=TLSv1_2"
  exit 0
fi
has_tls=0
has_https=0
out=""
url=""
while [ $# -gt 0 ]; do
  case "$1" in
    --secure-protocol=TLSv1_2) has_tls=1; shift ;;
    --https-only) has_https=1; shift ;;
    -O) out="$2"; shift 2 ;;
    https://*) url="$1"; shift ;;
    *) shift ;;
  esac
done
[ "$has_tls" -eq 1 ] && [ "$has_https" -eq 1 ] || { echo "missing TLS 1.2 / https-only flags on GNU wget" >&2; exit 1; }
case "$url" in
  "https://github.com/"*"/releases/download/${TEST_VERSION}/${TEST_ARCHIVE_NAME}")
    cp "$TEST_ARCHIVE_PATH" "$out"
    ;;
  "https://github.com/"*"/releases/download/${TEST_VERSION}/SHA256SUMS.txt")
    cp "$TEST_SUMS_PATH" "$out"
    ;;
  *)
    echo "unexpected wget url: $url" >&2
    exit 1
    ;;
esac
""",
        )
        s2_install = tmp_path / "s2_out"
        res = run(
            ["/bin/sh", str(SH_PATH), "--version", version, "--dir", str(s2_install)],
            env={**base_fixture_env, "PATH": str(s2_bin)},
        )
        assert res.returncode == 0, f"Case S2 (GNU wget) failed:\nstdout={res.stdout}\nstderr={res.stderr}"
        assert "via wget" in res.stdout and "gemini-gateway 0.1.0-mock" in res.stdout

        # Case S3: BusyBox wget ONLY (lacks GNU TLS verification flags) -> MUST fail closed (CWE-295).
        s3_bin = tmp_path / "s3_bin"
        setup_base_tools(s3_bin)
        make_exec(
            s3_bin / "wget",
            """#!/bin/sh
if [ "${1:-}" = "--help" ]; then
  echo "BusyBox wget mock: -q -O FILE URL"
  exit 0
fi
echo "error: BusyBox wget must never be executed" >&2
exit 99
""",
        )
        s3_install = tmp_path / "s3_out"
        res = run(
            ["/bin/sh", str(SH_PATH), "--version", version, "--dir", str(s3_install)],
            env={**base_fixture_env, "PATH": str(s3_bin)},
        )
        assert res.returncode != 0 and "no verified HTTPS download tool found" in res.stderr, (
            f"Case S3 (BusyBox wget fail-closed) failed:\nstdout={res.stdout}\nstderr={res.stderr}"
        )
        assert not (s3_install / "gemini-gateway").exists()

        # Case S4: BusyBox wget + real python3 (no curl, no GNU wget, no sha256sum/shasum).
        # Executes the REAL installer Python heredocs (download + SHA-256) using a /bin/sh wrapper
        # safe for interpreter paths containing spaces and an offline sitecustomize urlopen hook.
        s4_bin = tmp_path / "s4_bin"
        setup_base_tools(s4_bin, include_sha=False)
        shutil.copy2(s3_bin / "wget", s4_bin / "wget")
        site_dir = tmp_path / "s4_site"
        site_dir.mkdir()
        (site_dir / "sitecustomize.py").write_text(
            """import io, os, ssl, urllib.request

def _fake_urlopen(req, context=None, timeout=None):
    url = req.full_url if hasattr(req, "full_url") else str(req)
    assert url.startswith("https://"), f"non-HTTPS url: {url}"
    assert isinstance(context, ssl.SSLContext), "missing SSLContext"
    assert context.verify_mode == ssl.CERT_REQUIRED, "TLS cert verification must be required"
    if hasattr(ssl, "TLSVersion"):
        assert context.minimum_version >= ssl.TLSVersion.TLSv1_2, "TLS 1.2 minimum required"
    if url.endswith("/" + os.environ["TEST_ARCHIVE_NAME"]):
        data = open(os.environ["TEST_ARCHIVE_PATH"], "rb").read()
    elif url.endswith("/SHA256SUMS.txt"):
        data = open(os.environ["TEST_SUMS_PATH"], "rb").read()
    else:
        raise AssertionError(f"unexpected python3 urlopen URL: {url}")
    buf = io.BytesIO(data)
    buf.geturl = lambda: url
    return buf

urllib.request.urlopen = _fake_urlopen
""",
            encoding="utf-8",
        )
        make_exec(
            s4_bin / "python3",
            '#!/bin/sh\nexec "$TEST_REAL_PY" "$@"\n',
        )
        s4_install = tmp_path / "s4_out"
        res = run(
            ["/bin/sh", str(SH_PATH), "--version", version, "--dir", str(s4_install)],
            env={
                **base_fixture_env,
                "PATH": str(s4_bin),
                "PYTHONPATH": str(site_dir),
                "TEST_REAL_PY": sys.executable,
            },
        )
        assert res.returncode == 0, f"Case S4 (real python3 heredocs) failed:\nstdout={res.stdout}\nstderr={res.stderr}"
        assert "via python3" in res.stdout and "gemini-gateway 0.1.0-mock" in res.stdout

        # Case S5: no curl, no GNU wget, no python3 -> actionable error
        s5_bin = tmp_path / "s5_bin"
        setup_base_tools(s5_bin)
        res = run(
            ["/bin/sh", str(SH_PATH), "--version", version, "--dir", str(tmp_path / "s5_out")],
            env={**base_fixture_env, "PATH": str(s5_bin)},
        )
        assert res.returncode != 0
        assert "tried: curl, GNU wget, python3" in res.stderr and "install.ps1" in res.stderr, (
            f"Case S5 missing actionable error:\n{res.stderr}"
        )

        # Case S6: SHA-256 mismatch fails closed without installing binary
        s6_bin = tmp_path / "s6_bin"
        setup_base_tools(s6_bin)
        make_exec(
            s6_bin / "curl",
            """#!/bin/sh
set -eu
out=""; url=""
for arg in "$@"; do case "$arg" in https://*) url="$arg" ;; esac; done
while [ $# -gt 0 ]; do if [ "$1" = "-o" ]; then out="$2"; shift 2; else shift; fi; done
case "$url" in
  *"/${TEST_ARCHIVE_NAME}") cp "$TEST_ARCHIVE_PATH" "$out" ;;
  */SHA256SUMS.txt) cp "$TEST_BAD_SUMS_PATH" "$out" ;;
  *) exit 1 ;;
esac
""",
        )
        s6_install = tmp_path / "s6_out"
        res = run(
            ["/bin/sh", str(SH_PATH), "--version", version, "--dir", str(s6_install)],
            env={**base_fixture_env, "PATH": str(s6_bin)},
        )
        assert res.returncode != 0 and "SHA-256 verification failed" in res.stderr
        assert not (s6_install / "gemini-gateway").exists()

        # Case S7: invalid version tag rejected
        res = run(
            ["/bin/sh", str(SH_PATH), "--version", "v0.1.0;id", "--dir", str(tmp_path / "s7_out")],
            env={**base_fixture_env, "PATH": str(s1_bin)},
        )
        assert res.returncode != 0 and "invalid release version tag" in res.stderr

        # Case S8: musl Linux detection (run when host does not expose host glibc loaders, e.g. macOS)
        glibc_loaders = (
            "/lib64/ld-linux-x86-64.so.2",
            "/lib/ld-linux-aarch64.so.1",
            "/lib/x86_64-linux-gnu/ld-linux-x86-64.so.2",
            "/lib/aarch64-linux-gnu/ld-linux-aarch64.so.1",
        )
        if not any(Path(p).exists() for p in glibc_loaders):
            s8_bin = tmp_path / "s8_bin"
            setup_base_tools(s8_bin)
            (s8_bin / "uname").unlink()
            make_exec(
                s8_bin / "uname",
                '#!/bin/sh\nif [ "$1" = "-s" ]; then echo Linux; else echo x86_64; fi\n',
            )
            make_exec(s8_bin / "ldd", "#!/bin/sh\necho 'musl libc (x86_64)' >&2\n")
            make_exec(s8_bin / "curl", "#!/bin/sh\nexit 1\n")
            res = run(
                ["/bin/sh", str(SH_PATH), "--version", version, "--dir", str(tmp_path / "s8_out")],
                env={**base_fixture_env, "PATH": str(s8_bin)},
            )
            assert res.returncode != 0 and "require glibc" in res.stderr and "musl" in res.stderr, (
                f"Case S8 (musl detection) failed:\nstderr={res.stderr}"
            )

        # Case S9: cargo-dist v0.2.0+ layout (sha256.sum + gemini-gateway-<target>.tar.gz)
        dist_version = "v0.2.0"
        dist_archive_name = f"gemini-gateway-{target}.tar.gz"
        dist_stage_dir = tmp_path / "dist_stage" / f"gemini-gateway-{target}"
        dist_stage_dir.mkdir(parents=True)
        make_exec(dist_stage_dir / "gemini-gateway", "#!/bin/sh\necho 'gemini-gateway 0.2.0-dist'\n")
        dist_archive_path = tmp_path / dist_archive_name
        with tarfile.open(dist_archive_path, "w:gz") as tf:
            tf.add(dist_stage_dir, arcname=f"gemini-gateway-{target}")
        dist_digest = hashlib.sha256(dist_archive_path.read_bytes()).hexdigest()
        dist_sums_path = tmp_path / "sha256.sum"
        dist_sums_path.write_text(f"{dist_digest}  {dist_archive_name}\n", encoding="utf-8")

        s9_bin = tmp_path / "s9_bin"
        setup_base_tools(s9_bin)
        make_exec(
            s9_bin / "curl",
            """#!/bin/sh
set -eu
out=""; url=""
for arg in "$@"; do case "$arg" in https://*) url="$arg" ;; esac; done
while [ $# -gt 0 ]; do if [ "$1" = "-o" ]; then out="$2"; shift 2; else shift; fi; done
case "$url" in
  "https://github.com/"*"/releases/download/${TEST_DIST_VERSION}/sha256.sum")
    cp "$TEST_DIST_SUMS_PATH" "$out"
    ;;
  "https://github.com/"*"/releases/download/${TEST_DIST_VERSION}/${TEST_DIST_ARCHIVE_NAME}")
    cp "$TEST_DIST_ARCHIVE_PATH" "$out"
    ;;
  *)
    echo "unexpected curl url: $url" >&2
    exit 1
    ;;
esac
""",
        )
        s9_install = tmp_path / "s9_out"
        res = run(
            ["/bin/sh", str(SH_PATH), "--version", dist_version, "--dir", str(s9_install)],
            env={
                "HOME": str(tmp_path),
                "PATH": str(s9_bin),
                "TEST_DIST_VERSION": dist_version,
                "TEST_DIST_ARCHIVE_NAME": dist_archive_name,
                "TEST_DIST_ARCHIVE_PATH": str(dist_archive_path),
                "TEST_DIST_SUMS_PATH": str(dist_sums_path),
            },
        )
        assert res.returncode == 0, f"Case S9 (cargo-dist sha256.sum) failed:\nstdout={res.stdout}\nstderr={res.stderr}"
        assert "gemini-gateway 0.2.0-dist" in res.stdout

    print("PASS: install.sh curl, GNU wget, BusyBox fail-closed, real python3 heredocs, SHA-256, cargo-dist, and syntax checks")


def main() -> int:
    assert_ps1_bytes_and_static_invariants()
    assert_source_copy()
    assert_docs_wsl_oneliner()
    commands = windows_setup_commands()

    ps_shells: list[str] = []
    if os.name == "nt":
        for name in ("powershell.exe", "pwsh.exe"):
            found = shutil.which(name)
            if found:
                ps_shells.append(found)
        assert ps_shells, "Expected powershell.exe or pwsh.exe on Windows"
    else:
        for candidate in (shutil.which("pwsh"), "/opt/homebrew/bin/pwsh", "/usr/local/bin/pwsh"):
            if candidate and Path(candidate).is_file() and candidate not in ps_shells:
                ps_shells.append(candidate)
                break

    if ps_shells:
        for shell_bin in ps_shells:
            run_powershell_checks(shell_bin, commands)
    else:
        print("NOTE: pwsh not installed; ran static PowerShell byte/ASCII checks (Windows CI runs PS 5.1 + PS 7)")

    run_posix_install_sh_tests()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

#!/usr/bin/env python3
"""Unit tests for scripts/update-homebrew-formula.py."""

from __future__ import annotations

import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SCRIPT = ROOT / "scripts" / "update-homebrew-formula.py"

SAMPLE_CHECKSUMS = "\n".join(
    [
        "1" * 64 + " *gemini-gateway-aarch64-apple-darwin.tar.gz",
        "2" * 64 + "  gemini-gateway-x86_64-apple-darwin.tar.gz",
        "3" * 64 + " *gemini-gateway-aarch64-unknown-linux-gnu.tar.gz",
        "4" * 64 + " *gemini-gateway-x86_64-unknown-linux-gnu.tar.gz",
        "5" * 64 + " *gemini-gateway-x86_64-pc-windows-msvc.zip",
    ]
) + "\n"


def run_cli(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, str(SCRIPT), *args],
        capture_output=True,
        text=True,
        check=False,
    )


def test_render_idempotent_and_ruby_syntax() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        sums = tmp_path / "sha256.sum"
        out = tmp_path / "Formula" / "gemini-gateway.rb"
        sums.write_text(SAMPLE_CHECKSUMS, encoding="utf-8")

        res = run_cli("--tag", "v0.2.0", "--checksums", str(sums), "--output", str(out))
        assert res.returncode == 0, res.stderr
        assert "updated:" in res.stdout
        formula = out.read_text(encoding="utf-8")
        # Homebrew scans the version from the URL; `brew audit` rejects a repeat.
        assert '  version "' not in formula
        assert "releases/download/v0.2.0/gemini-gateway-aarch64-apple-darwin.tar.gz" in formula
        assert f'sha256 "{"1" * 64}"' in formula
        assert f'sha256 "{"2" * 64}"' in formula
        assert f'sha256 "{"3" * 64}"' in formula
        assert f'sha256 "{"4" * 64}"' in formula
        assert 'doc.install "README.md", "CHANGELOG.md", "LICENSE", ".env.example"' in formula
        assert "def caveats" in formula
        assert "test do" in formula

        res2 = run_cli("--tag", "v0.2.0", "--checksums", str(sums), "--output", str(out))
        assert res2.returncode == 0, res2.stderr
        assert "unchanged:" in res2.stdout

        if shutil.which("ruby"):
            ruby_check = subprocess.run(["ruby", "-c", str(out)], capture_output=True, text=True, check=False)
            assert ruby_check.returncode == 0, ruby_check.stderr


def test_rejects_bad_inputs() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        out = tmp_path / "gemini-gateway.rb"

        sums = tmp_path / "valid.sum"
        sums.write_text(SAMPLE_CHECKSUMS, encoding="utf-8")
        bad_tag = run_cli("--tag", "0.2.0", "--checksums", str(sums), "--output", str(out))
        assert bad_tag.returncode != 0

        missing_sums = tmp_path / "missing.sum"
        missing_sums.write_text("a" * 64 + " *gemini-gateway-aarch64-apple-darwin.tar.gz\n", encoding="utf-8")
        missing_res = run_cli("--tag", "v0.2.0", "--checksums", str(missing_sums), "--output", str(out))
        assert missing_res.returncode != 0
        assert "missing required Homebrew archive" in missing_res.stderr

        bad_sha = tmp_path / "badsha.sum"
        bad_sha.write_text("deadbeef *gemini-gateway-aarch64-apple-darwin.tar.gz\n", encoding="utf-8")
        bad_sha_res = run_cli("--tag", "v0.2.0", "--checksums", str(bad_sha), "--output", str(out))
        assert bad_sha_res.returncode != 0
        assert "invalid sha256 digest" in bad_sha_res.stderr


def main() -> int:
    test_render_idempotent_and_ruby_syntax()
    test_rejects_bad_inputs()
    print("OK: update-homebrew-formula tests passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

#!/usr/bin/env bash
set -euo pipefail

# Sequential 0.Y.0 release helper: 0.1.0 -> 0.2.0 -> 0.3.0 -> 0.4.0 ...
# Validates exact sequential progression, restores mutated files on any failure (`A-008`, `A-045`),
# and never pushes commits or tags automatically.

usage() {
  cat <<'EOF'
Usage: scripts/release.sh [--dry-run] [--next | --version 0.Y.0]

Bumps all workspace crates (app, openai-usage-rs, prompt-tool-schema-rs) and README
version labels in strict sequential 0.Y.0 steps (0.1.0 -> 0.2.0 -> 0.3.0 -> 0.4.0 ...),
syncs Cargo.lock, runs scripts/check.sh, and creates a local release commit + v0.Y.0 tag.

Options:
  --next             Bump minor version by +1 (default: 0.1.0 -> 0.2.0 -> 0.3.0 ...)
  --version 0.Y.0    Explicit next sequential version (must equal 0.(current_minor+1).0)
  --dry-run          Print planned version and files without mutating git or disk
  -h, --help         Show this help
EOF
}

DRY_RUN=0
EXPLICIT_VERSION=""

while [[ $# -gt 0 ]]; do
  case "$1" in
    --dry-run)
      DRY_RUN=1
      shift
      ;;
    --next)
      EXPLICIT_VERSION=""
      shift
      ;;
    --version)
      if [[ $# -lt 2 ]]; then
        echo "error: --version requires a value (e.g. 0.2.0)" >&2
        exit 2
      fi
      EXPLICIT_VERSION="$2"
      shift 2
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "error: unknown argument: $1" >&2
      usage >&2
      exit 2
      ;;
  esac
done

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

# Keep rustup ahead of Homebrew so cargo check & scripts/check.sh run the pinned toolchain (`A-028`).
if [[ -d "${HOME}/.cargo/bin" ]]; then
  export PATH="${HOME}/.cargo/bin:${PATH}"
fi

CURRENT="$(sed -nE 's/^version = "([0-9]+\.[0-9]+\.[0-9]+)"$/\1/p' app/Cargo.toml | head -n1)"
if [[ ! "$CURRENT" =~ ^0\.([0-9]+)\.0$ ]]; then
  echo "error: expected app/Cargo.toml version in 0.Y.0 format, found '${CURRENT}'" >&2
  exit 1
fi
CUR_MINOR="${BASH_REMATCH[1]}"
NEXT_MINOR=$((CUR_MINOR + 1))
EXPECTED_NEXT="0.${NEXT_MINOR}.0"

if [[ -n "$EXPLICIT_VERSION" ]]; then
  if [[ "$EXPLICIT_VERSION" != "$EXPECTED_NEXT" ]]; then
    echo "error: release version must advance sequentially (${CURRENT} -> ${EXPECTED_NEXT}), got '${EXPLICIT_VERSION}'" >&2
    exit 2
  fi
  TARGET="$EXPLICIT_VERSION"
else
  TARGET="$EXPECTED_NEXT"
fi

if git rev-parse "refs/tags/v${TARGET}" >/dev/null 2>&1; then
  echo "error: git tag v${TARGET} already exists" >&2
  exit 1
fi

echo "Release progression: ${CURRENT} -> ${TARGET} (tag: v${TARGET})"
if [[ "$DRY_RUN" -eq 1 ]]; then
  echo "[dry-run] Would update: app/Cargo.toml, openai-usage-rs/Cargo.toml, prompt-tool-schema-rs/Cargo.toml, README.md, Cargo.lock"
  echo "[dry-run] Would run: cargo check --workspace --quiet && ./scripts/check.sh"
  echo "[dry-run] Would commit: release: v${TARGET} and tag v${TARGET} (no push)"
  exit 0
fi

if [[ -n "$(git status --porcelain)" ]]; then
  echo "error: git working tree is dirty; commit or clean changes before releasing" >&2
  exit 1
fi

RELEASE_FILES=(app/Cargo.toml openai-usage-rs/Cargo.toml prompt-tool-schema-rs/Cargo.toml Cargo.lock README.md)
COMMITTED=0
cleanup_on_error() {
  if [[ "$COMMITTED" -eq 0 ]]; then
    echo "Release gate failed; restoring original workspace files..." >&2
    git checkout -- "${RELEASE_FILES[@]}" 2>/dev/null || true
  fi
}
trap cleanup_on_error EXIT

python3 - "$CURRENT" "$TARGET" <<'PYEOF'
import re, sys
from pathlib import Path

cur, target = sys.argv[1], sys.argv[2]
for rel in ("app/Cargo.toml", "openai-usage-rs/Cargo.toml", "prompt-tool-schema-rs/Cargo.toml"):
    p = Path(rel)
    txt = p.read_text()
    updated, count = re.subn(r'^version = "[^"]+"$', f'version = "{target}"', txt, count=1, flags=re.M)
    if count != 1:
        raise SystemExit(f"failed to update version in {rel}")
    p.write_text(updated)

readme = Path("README.md")
rtxt = readme.read_text()
rtxt, c1 = re.subn(r'badge/Version-v[0-9]+\.[0-9]+\.[0-9]+-', f'badge/Version-v{target}-', rtxt, count=1)
rtxt, c2 = re.subn(r'alt="Version v[0-9]+\.[0-9]+\.[0-9]+"', f'alt="Version v{target}"', rtxt, count=1)
rtxt, c3 = re.subn(
    r'Print package version \(`[0-9]+\.[0-9]+\.[0-9]+`\)',
    f'Print package version (`{target}`)',
    rtxt,
    count=1,
)
if c1 != 1 or c2 != 1 or c3 != 1:
    raise SystemExit(f"failed to update all README version references ({c1}, {c2}, {c3})")
readme.write_text(rtxt)
PYEOF

cargo check --workspace --quiet
./scripts/check.sh

git add "${RELEASE_FILES[@]}"
git commit -m "release: v${TARGET}"
COMMITTED=1
git tag -a "v${TARGET}" -m "Gemini-mcp v${TARGET}"

echo "Created local release commit and tag v${TARGET}. Review and push explicitly when ready."

#!/usr/bin/env bash
set -euo pipefail

# SemVer release helper (manual fallback to Release Please).
# Validates exact next patch/minor/major progression, restores mutated files on any failure
# (`A-008`, `A-045`), and never pushes commits or tags automatically.

usage() {
  cat <<'EOF'
Usage: scripts/release.sh [--dry-run] [--next | --version X.Y.Z]

Bumps all workspace crates (app, openai-usage-rs, prompt-tool-schema-rs),
.release-please-manifest.json, and README version labels in SemVer steps,
syncs Cargo.lock, runs scripts/check.sh, and creates a local release commit + vX.Y.Z tag.

Options:
  --next             Bump minor version by +1 (default: X.Y.Z -> X.(Y+1).0)
  --version X.Y.Z    Explicit next SemVer (next patch, minor, or major)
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
if [[ ! "$CURRENT" =~ ^([0-9]+)\.([0-9]+)\.([0-9]+)$ ]]; then
  echo "error: expected app/Cargo.toml version in X.Y.Z SemVer format, found '${CURRENT}'" >&2
  exit 1
fi
CUR_MAJOR="${BASH_REMATCH[1]}"
CUR_MINOR="${BASH_REMATCH[2]}"
CUR_PATCH="${BASH_REMATCH[3]}"
NEXT_PATCH="${CUR_MAJOR}.${CUR_MINOR}.$((CUR_PATCH + 1))"
NEXT_MINOR="${CUR_MAJOR}.$((CUR_MINOR + 1)).0"
NEXT_MAJOR="$((CUR_MAJOR + 1)).0.0"

if [[ -n "$EXPLICIT_VERSION" ]]; then
  if [[ "$EXPLICIT_VERSION" != "$NEXT_PATCH" && "$EXPLICIT_VERSION" != "$NEXT_MINOR" && "$EXPLICIT_VERSION" != "$NEXT_MAJOR" ]]; then
    echo "error: release version must advance to ${NEXT_PATCH}, ${NEXT_MINOR}, or ${NEXT_MAJOR}, got '${EXPLICIT_VERSION}'" >&2
    exit 2
  fi
  TARGET="$EXPLICIT_VERSION"
else
  TARGET="$NEXT_MINOR"
fi

if git rev-parse "refs/tags/v${TARGET}" >/dev/null 2>&1; then
  echo "error: git tag v${TARGET} already exists" >&2
  exit 1
fi

echo "Release progression: ${CURRENT} -> ${TARGET} (tag: v${TARGET})"
if [[ "$DRY_RUN" -eq 1 ]]; then
  echo "[dry-run] Would update: app/Cargo.toml, openai-usage-rs/Cargo.toml, prompt-tool-schema-rs/Cargo.toml, .release-please-manifest.json, README.md, Cargo.lock"
  echo "[dry-run] Would run: cargo check --workspace --quiet && ./scripts/check.sh"
  echo "[dry-run] Would commit: release: v${TARGET} and tag v${TARGET} (no push)"
  exit 0
fi

if [[ -n "$(git status --porcelain)" ]]; then
  echo "error: git working tree is dirty; commit or clean changes before releasing" >&2
  exit 1
fi

RELEASE_FILES=(app/Cargo.toml openai-usage-rs/Cargo.toml prompt-tool-schema-rs/Cargo.toml .release-please-manifest.json Cargo.lock README.md)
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

manifest = Path(".release-please-manifest.json")
if manifest.is_file():
    mtxt = manifest.read_text()
    mtxt, mc = re.subn(r'("\."\s*:\s*")[0-9]+\.[0-9]+\.[0-9]+(")', rf'\g<1>{target}\g<2>', mtxt, count=1)
    if mc != 1:
        raise SystemExit("failed to update .release-please-manifest.json")
    manifest.write_text(mtxt)
PYEOF

cargo check --workspace --quiet
./scripts/check.sh

git add "${RELEASE_FILES[@]}"
git commit -m "release: v${TARGET}"
COMMITTED=1
git tag -a "v${TARGET}" -m "Gemini-mcp v${TARGET}"

RELEASE_SHA="$(git rev-parse HEAD)"
echo "Created local release commit (${RELEASE_SHA}) and tag v${TARGET}."
echo "To publish manually with dist-workspace.toml (create-release = false):"
echo "  1. Push the release commit first: git push origin main"
echo "  2. Create the draft release targeting that commit:"
echo "     gh release create \"v${TARGET}\" --draft --target \"${RELEASE_SHA}\" --title \"Gemini-mcp v${TARGET}\" --generate-notes"
echo "  3. Push the tag to trigger cargo-dist: git push origin \"v${TARGET}\""

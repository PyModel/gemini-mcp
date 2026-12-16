#!/usr/bin/env sh
# Gemini-mcp installer for macOS (Apple Silicon / Intel) and Linux (x86_64 / ARM64).
# Downloads the matching prebuilt release archive, verifies its SHA-256 digest against
# sha256.sum (cargo-dist v0.2.0+) or SHA256SUMS.txt (v0.1.0), and installs
# `gemini-gateway` into ~/.local/bin (or --dir DIR).
set -eu

REPO="${GEMINI_GATEWAY_REPO:-PyModel/gemini-mcp}"
VERSION="${GEMINI_GATEWAY_VERSION:-}"
INSTALL_DIR="${GEMINI_GATEWAY_INSTALL_DIR:-$HOME/.local/bin}"
UNIVERSAL=0

usage() {
  cat <<'EOF'
Usage: install.sh [--version vX.Y.Z] [--dir PATH] [--universal] [-h|--help]

Installs the standalone pure-Rust `gemini-gateway` binary from GitHub Releases
with strict SHA-256 checksum verification against SHA256SUMS.txt.

Options:
  --version TAG   Install a specific release tag (default: latest release)
  --dir PATH      Install directory (default: ~/.local/bin)
  --universal     On macOS, download the combined arm64+x86_64 universal binary
  -h, --help      Show this help message
EOF
}

while [ $# -gt 0 ]; do
  case "$1" in
    --version)
      [ $# -ge 2 ] || { echo "error: --version requires a tag (e.g. v0.1.0)" >&2; exit 2; }
      VERSION="$2"
      shift 2
      ;;
    --dir)
      [ $# -ge 2 ] || { echo "error: --dir requires a path" >&2; exit 2; }
      INSTALL_DIR="$2"
      shift 2
      ;;
    --universal)
      UNIVERSAL=1
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "error: unknown option: $1" >&2
      usage >&2
      exit 2
      ;;
  esac
done

need_cmd() {
  if ! command -v "$1" >/dev/null 2>&1; then
    echo "error: required command '$1' was not found in PATH" >&2
    exit 1
  fi
}

require_https_url() {
  case "$1" in
    https://*) ;;
    *)
      echo "error: refusing non-HTTPS download URL: $1" >&2
      exit 1
      ;;
  esac
}

if ! printf '%s\n' "$REPO" | grep -Eq '^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$'; then
  echo "error: invalid repository format '${REPO}'" >&2
  exit 1
fi

DOWNLOADER=""
if command -v curl >/dev/null 2>&1; then
  DOWNLOADER="curl"
elif command -v wget >/dev/null 2>&1 \
  && wget --help 2>&1 | grep -q -- '--secure-protocol' \
  && wget --help 2>&1 | grep -q -- '--https-only'; then
  # Only select GNU wget (strict TLS cert verification + TLS 1.2). Refuse BusyBox wget,
  # whose built-in TLS client can skip server certificate verification (CWE-295).
  DOWNLOADER="wget"
elif command -v python3 >/dev/null 2>&1; then
  DOWNLOADER="python3"
else
  echo "error: no verified HTTPS download tool found in PATH (tried: curl, GNU wget, python3)." >&2
  echo "Install curl or GNU wget (for example: sudo apt-get update && sudo apt-get install -y curl) and re-run." >&2
  echo "On Windows WSL2, prefer the PowerShell helper (downloads and verifies on Windows): irm https://pymodel.github.io/gemini-mcp/install.ps1 | iex" >&2
  exit 1
fi

need_cmd tar
need_cmd uname
need_cmd mktemp

fetch_stdout() {
  url="$1"
  accept="${2:-}"
  require_https_url "$url"
  case "$DOWNLOADER" in
    curl)
      if [ -n "$accept" ]; then
        curl --proto '=https' --tlsv1.2 -fsSL -H "Accept: ${accept}" "$url"
      else
        curl --proto '=https' --tlsv1.2 -fsSL "$url"
      fi
      ;;
    wget)
      if [ -n "$accept" ]; then
        wget --https-only --secure-protocol=TLSv1_2 -q --header="Accept: ${accept}" -O - "$url"
      else
        wget --https-only --secure-protocol=TLSv1_2 -q -O - "$url"
      fi
      ;;
    python3)
      python3 - "$url" "$accept" <<'PY'
import ssl
import sys
import urllib.request

url, accept = sys.argv[1], sys.argv[2]
if not url.startswith("https://"):
    raise SystemExit(f"refusing non-HTTPS URL: {url}")
headers = {"User-Agent": "gemini-mcp-installer"}
if accept:
    headers["Accept"] = accept
ctx = ssl.create_default_context()
if hasattr(ssl, "TLSVersion"):
    ctx.minimum_version = ssl.TLSVersion.TLSv1_2
req = urllib.request.Request(url, headers=headers)
with urllib.request.urlopen(req, context=ctx, timeout=60) as resp:
    sys.stdout.buffer.write(resp.read())
PY
      ;;
  esac
}

fetch_file() {
  url="$1"
  dest="$2"
  require_https_url "$url"
  case "$DOWNLOADER" in
    curl)
      curl --proto '=https' --tlsv1.2 -fsSL "$url" -o "$dest"
      ;;
    wget)
      wget --https-only --secure-protocol=TLSv1_2 -q -O "$dest" "$url"
      ;;
    python3)
      python3 - "$url" "$dest" <<'PY'
import shutil
import ssl
import sys
import urllib.request

url, dest = sys.argv[1], sys.argv[2]
if not url.startswith("https://"):
    raise SystemExit(f"refusing non-HTTPS URL: {url}")
ctx = ssl.create_default_context()
if hasattr(ssl, "TLSVersion"):
    ctx.minimum_version = ssl.TLSVersion.TLSv1_2
req = urllib.request.Request(url, headers={"User-Agent": "gemini-mcp-installer"})
with urllib.request.urlopen(req, context=ctx, timeout=120) as resp, open(dest, "wb") as out:
    shutil.copyfileobj(resp, out)
PY
      ;;
  esac
}

resolve_latest_tag_redirect() {
  latest_url="https://github.com/${REPO}/releases/latest"
  case "$DOWNLOADER" in
    curl)
      final_url="$(curl --proto '=https' --tlsv1.2 -fsSL -o /dev/null -w '%{url_effective}' "$latest_url" 2>/dev/null || true)"
      printf '%s\n' "$final_url" | sed -nE 's#.*/releases/tag/(v?[^/?#]+).*#\1#p' | head -n 1
      ;;
    python3)
      python3 - "$latest_url" <<'PY' 2>/dev/null || true
import re
import ssl
import sys
import urllib.request

url = sys.argv[1]
ctx = ssl.create_default_context()
if hasattr(ssl, "TLSVersion"):
    ctx.minimum_version = ssl.TLSVersion.TLSv1_2
req = urllib.request.Request(url, headers={"User-Agent": "gemini-mcp-installer"})
with urllib.request.urlopen(req, context=ctx, timeout=30) as resp:
    m = re.search(r"/releases/tag/(v?[^/?#]+)", resp.geturl())
    if m:
        print(m.group(1))
PY
      ;;
    wget)
      wget --https-only --secure-protocol=TLSv1_2 --server-response --max-redirect=0 "$latest_url" 2>&1 \
        | sed -nE 's#^[[:space:]]*[Ll]ocation:[[:space:]]*.*/releases/tag/(v?[^/?#[:space:]]+).*#\1#p' | head -n 1 || true
      ;;
  esac
}

compute_sha256() {
  file_path="$1"
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum "$file_path" | awk '{ print tolower($1) }'
  elif command -v shasum >/dev/null 2>&1; then
    shasum -a 256 "$file_path" | awk '{ print tolower($1) }'
  elif command -v python3 >/dev/null 2>&1; then
    python3 - "$file_path" <<'PY'
import hashlib
import sys

h = hashlib.sha256()
with open(sys.argv[1], "rb") as f:
    for chunk in iter(lambda: f.read(65536), b""):
        h.update(chunk)
print(h.hexdigest().lower())
PY
  else
    echo "error: none of sha256sum, shasum, or python3 is available to verify download integrity" >&2
    exit 1
  fi
}

OS="$(uname -s)"
ARCH="$(uname -m)"
IS_MUSL=0
FALLBACK_TARGET=""

case "$OS" in
  Darwin)
    case "$ARCH" in
      arm64|aarch64) NATIVE_MAC_TARGET="aarch64-apple-darwin" ;;
      x86_64)        NATIVE_MAC_TARGET="x86_64-apple-darwin" ;;
      *)
        echo "error: unsupported macOS architecture: $ARCH" >&2
        exit 1
        ;;
    esac
    if [ "$UNIVERSAL" -eq 1 ]; then
      TARGET="universal-apple-darwin"
      FALLBACK_TARGET="$NATIVE_MAC_TARGET"
    else
      TARGET="$NATIVE_MAC_TARGET"
    fi
    ;;
  Linux)
    if [ ! -e /lib64/ld-linux-x86-64.so.2 ] \
      && [ ! -e /lib/ld-linux-aarch64.so.1 ] \
      && [ ! -e /lib/x86_64-linux-gnu/ld-linux-x86-64.so.2 ] \
      && [ ! -e /lib/aarch64-linux-gnu/ld-linux-aarch64.so.1 ] \
      && ! (command -v getconf >/dev/null 2>&1 && getconf GNU_LIBC_VERSION >/dev/null 2>&1) \
      && command -v ldd >/dev/null 2>&1 \
      && ldd --version 2>&1 | grep -qi 'musl'; then
      IS_MUSL=1
    fi
    case "$ARCH" in
      x86_64|amd64)
        if [ "$IS_MUSL" -eq 1 ]; then
          TARGET="x86_64-unknown-linux-musl"
        else
          TARGET="x86_64-unknown-linux-gnu"
          FALLBACK_TARGET="x86_64-unknown-linux-musl"
        fi
        ;;
      aarch64|arm64)
        if [ "$IS_MUSL" -eq 1 ]; then
          TARGET="aarch64-unknown-linux-musl"
        else
          TARGET="aarch64-unknown-linux-gnu"
          FALLBACK_TARGET="aarch64-unknown-linux-musl"
        fi
        ;;
      *)
        echo "error: unsupported Linux architecture: $ARCH" >&2
        exit 1
        ;;
    esac
    ;;
  *)
    echo "error: unsupported OS '$OS'. On Windows, use WSL2 or scripts/install-windows.ps1." >&2
    exit 1
    ;;
esac

if [ -z "$VERSION" ]; then
  API_URL="https://api.github.com/repos/${REPO}/releases/latest"
  VERSION="$(fetch_stdout "$API_URL" 'application/vnd.github+json' 2>/dev/null \
    | sed -nE 's/.*"tag_name"[[:space:]]*:[[:space:]]*"([^"]+)".*/\1/p' | head -n 1 || true)"
  if [ -z "$VERSION" ]; then
    VERSION="$(resolve_latest_tag_redirect || true)"
  fi
  if [ -z "$VERSION" ]; then
    echo "error: could not resolve latest release tag from $API_URL (pass --version vX.Y.Z to install a specific release)" >&2
    exit 1
  fi
fi

case "$VERSION" in
  v*) ;;
  *) VERSION="v${VERSION}" ;;
esac

if ! printf '%s\n' "$VERSION" | grep -Eq '^v[0-9]+\.[0-9]+\.[0-9]+([-.][0-9A-Za-z.]+)?$'; then
  echo "error: invalid release version tag '${VERSION}'" >&2
  exit 1
fi

BASE_URL="https://github.com/${REPO}/releases/download/${VERSION}"

TMP_DIR="$(mktemp -d "${TMPDIR:-/tmp}/gemini-gateway-install.XXXXXXXX")"
cleanup() {
  rm -rf "$TMP_DIR"
}
trap cleanup EXIT INT TERM

lookup_sha256() {
  sums_file="$1"
  archive_name="$2"
  awk -v file="$archive_name" '{ f = $2; sub(/^\*/, "", f); if (f == file) { print tolower($1); exit } }' "$sums_file"
}

SUMS_FILE="${TMP_DIR}/checksums.txt"
SUMS_NAME=""
ARCHIVE=""
EXTRACT_DIR=""
EXPECTED_SHA=""

if fetch_file "${BASE_URL}/sha256.sum" "$SUMS_FILE" 2>/dev/null; then
  SUMS_NAME="sha256.sum"
  ARCHIVE="gemini-gateway-${TARGET}.tar.gz"
  EXTRACT_DIR="gemini-gateway-${TARGET}"
  EXPECTED_SHA="$(lookup_sha256 "$SUMS_FILE" "$ARCHIVE")"
  if [ -z "$EXPECTED_SHA" ] && [ -n "$FALLBACK_TARGET" ]; then
    ARCHIVE="gemini-gateway-${FALLBACK_TARGET}.tar.gz"
    EXTRACT_DIR="gemini-gateway-${FALLBACK_TARGET}"
    EXPECTED_SHA="$(lookup_sha256 "$SUMS_FILE" "$ARCHIVE")"
  fi
else
  if [ "$IS_MUSL" -eq 1 ]; then
    echo "error: prebuilt Linux binaries for ${VERSION} require glibc (for example Ubuntu or Debian); detected musl libc." >&2
    echo "Use a newer release with static musl builds (v0.2.0+), target a glibc WSL2 distro (for example: wsl -d Ubuntu), or build from source." >&2
    exit 1
  fi
  SUMS_NAME="SHA256SUMS.txt"
  ARCHIVE="gemini-gateway-${VERSION}-${TARGET}.tar.gz"
  EXTRACT_DIR="gemini-gateway-${VERSION}-${TARGET}"
  fetch_file "${BASE_URL}/SHA256SUMS.txt" "$SUMS_FILE"
  EXPECTED_SHA="$(lookup_sha256 "$SUMS_FILE" "$ARCHIVE")"
fi

if [ -z "$EXPECTED_SHA" ]; then
  echo "error: checksum entry for ${ARCHIVE} not found in ${SUMS_NAME}" >&2
  exit 1
fi

echo "Downloading ${ARCHIVE} from ${REPO} (${VERSION}) via ${DOWNLOADER}..."
fetch_file "${BASE_URL}/${ARCHIVE}" "${TMP_DIR}/${ARCHIVE}"

ACTUAL_SHA="$(compute_sha256 "${TMP_DIR}/${ARCHIVE}")"
if [ "$EXPECTED_SHA" != "$ACTUAL_SHA" ]; then
  echo "error: SHA-256 verification failed for ${ARCHIVE}" >&2
  echo "  expected: ${EXPECTED_SHA}" >&2
  echo "  actual:   ${ACTUAL_SHA}" >&2
  exit 1
fi
echo "Verified SHA-256: ${ACTUAL_SHA}"

tar -xzf "${TMP_DIR}/${ARCHIVE}" -C "$TMP_DIR"
BIN_SRC="${TMP_DIR}/${EXTRACT_DIR}/gemini-gateway"
if [ ! -f "$BIN_SRC" ]; then
  echo "error: extracted archive did not contain expected binary ${BIN_SRC}" >&2
  exit 1
fi

mkdir -p "$INSTALL_DIR"
BIN_TMP="${INSTALL_DIR}/.gemini-gateway.tmp.$$"
cp "$BIN_SRC" "$BIN_TMP"
chmod 0755 "$BIN_TMP"
mv -f "$BIN_TMP" "${INSTALL_DIR}/gemini-gateway"

echo "Installed: ${INSTALL_DIR}/gemini-gateway"
"${INSTALL_DIR}/gemini-gateway" --version

case ":${PATH}:" in
  *":${INSTALL_DIR}:"*) ;;
  *)
    echo ""
    echo "Add ${INSTALL_DIR} to your PATH to run \`gemini-gateway\` from any shell:"
    echo "  export PATH=\"${INSTALL_DIR}:\$PATH\""
    ;;
esac

echo ""
echo "Next steps:"
echo "  1. Configure GATEWAY_OAUTH_CLIENT_ID and GATEWAY_OAUTH_CLIENT_SECRET in a 0600 .env file (or run \`gemini-gateway import-profile\`)."
if [ -n "${WSL_DISTRO_NAME:-}" ]; then
  echo "  2. In WSL, run \`gemini-gateway init\`, then \`gemini-gateway start\`. Leave that window open."
  echo "     In Windows PowerShell, run \`Invoke-RestMethod http://127.0.0.1:47821/health\`."
else
  echo "  2. Run \`gemini-gateway init && gemini-gateway start --daemon\`."
fi
echo "  3. Open http://127.0.0.1:47821/admin/ to connect Google accounts and create API keys."

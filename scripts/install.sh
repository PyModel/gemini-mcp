#!/usr/bin/env sh
# Gemini-mcp installer for macOS (Apple Silicon / Intel) and Linux (x86_64 / ARM64).
# Downloads the matching prebuilt release archive, verifies its SHA-256 digest against
# SHA256SUMS.txt, and installs `gemini-gateway` into ~/.local/bin (or --dir DIR).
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

need_cmd curl
need_cmd tar
need_cmd uname

OS="$(uname -s)"
ARCH="$(uname -m)"

case "$OS" in
  Darwin)
    if [ "$UNIVERSAL" -eq 1 ]; then
      TARGET="universal-apple-darwin"
    else
      case "$ARCH" in
        arm64|aarch64) TARGET="aarch64-apple-darwin" ;;
        x86_64)        TARGET="x86_64-apple-darwin" ;;
        *)
          echo "error: unsupported macOS architecture: $ARCH" >&2
          exit 1
          ;;
      esac
    fi
    ;;
  Linux)
    case "$ARCH" in
      x86_64|amd64)  TARGET="x86_64-unknown-linux-gnu" ;;
      aarch64|arm64) TARGET="aarch64-unknown-linux-gnu" ;;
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
  VERSION="$(curl --proto '=https' --tlsv1.2 -fsSL -H 'Accept: application/vnd.github+json' "$API_URL" \
    | sed -nE 's/.*"tag_name"[[:space:]]*:[[:space:]]*"([^"]+)".*/\1/p' | head -n 1)"
  if [ -z "$VERSION" ]; then
    echo "error: could not resolve latest release tag from $API_URL" >&2
    exit 1
  fi
fi

case "$VERSION" in
  v*) ;;
  *) VERSION="v${VERSION}" ;;
esac

ARCHIVE="gemini-gateway-${VERSION}-${TARGET}.tar.gz"
BASE_URL="https://github.com/${REPO}/releases/download/${VERSION}"

TMP_DIR="$(mktemp -d "${TMPDIR:-/tmp}/gemini-gateway-install.XXXXXXXX")"
cleanup() {
  rm -rf "$TMP_DIR"
}
trap cleanup EXIT INT TERM

echo "Downloading ${ARCHIVE} from ${REPO} (${VERSION})..."
curl --proto '=https' --tlsv1.2 -fsSL "${BASE_URL}/${ARCHIVE}" -o "${TMP_DIR}/${ARCHIVE}"
curl --proto '=https' --tlsv1.2 -fsSL "${BASE_URL}/SHA256SUMS.txt" -o "${TMP_DIR}/SHA256SUMS.txt"

EXPECTED_SHA="$(awk -v file="$ARCHIVE" '$2 == file { print $1; exit }' "${TMP_DIR}/SHA256SUMS.txt")"
if [ -z "$EXPECTED_SHA" ]; then
  echo "error: checksum entry for ${ARCHIVE} not found in SHA256SUMS.txt" >&2
  exit 1
fi

if command -v sha256sum >/dev/null 2>&1; then
  ACTUAL_SHA="$(sha256sum "${TMP_DIR}/${ARCHIVE}" | awk '{ print $1 }')"
elif command -v shasum >/dev/null 2>&1; then
  ACTUAL_SHA="$(shasum -a 256 "${TMP_DIR}/${ARCHIVE}" | awk '{ print $1 }')"
else
  echo "error: neither sha256sum nor shasum is available to verify download integrity" >&2
  exit 1
fi

if [ "$EXPECTED_SHA" != "$ACTUAL_SHA" ]; then
  echo "error: SHA-256 verification failed for ${ARCHIVE}" >&2
  echo "  expected: ${EXPECTED_SHA}" >&2
  echo "  actual:   ${ACTUAL_SHA}" >&2
  exit 1
fi
echo "Verified SHA-256: ${ACTUAL_SHA}"

tar -xzf "${TMP_DIR}/${ARCHIVE}" -C "$TMP_DIR"
BIN_SRC="${TMP_DIR}/gemini-gateway-${VERSION}-${TARGET}/gemini-gateway"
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
echo "  2. Run \`gemini-gateway init && gemini-gateway start --daemon\`."
echo "  3. Open http://127.0.0.1:47821/admin/ to connect Google accounts and create API keys."

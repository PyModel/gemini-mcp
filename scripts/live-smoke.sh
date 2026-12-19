#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

usage() {
  cat <<'EOF'
Usage: GATEWAY_LIVE_SMOKE=1 GATEWAY_DATA_DIR=... GATEWAY_LIVE_API_KEY=gsk_... ./scripts/live-smoke.sh

Makes one real authorized request to Google through the production gateway gRPC path.
Options:
  --help, -h          Show this help and exit without making a request.
Environment:
  GATEWAY_LIVE_SMOKE  Must be set to 1 to authorize a live request.
  GATEWAY_DATA_DIR    State directory containing the signed-in account and API key.
  GATEWAY_LIVE_API_KEY API key configured in that state directory.
  GATEWAY_LIVE_MODEL  Optional model ID (default: gemini-helium).

This command is never run by scripts/check.sh. Missing opt-in or credentials fail clearly.
EOF
}

if [[ "${1:-}" == "--help" || "${1:-}" == "-h" ]]; then
  usage
  exit 0
fi
if [[ "$#" -ne 0 ]]; then
  echo "unsupported argument: $*" >&2
  usage >&2
  exit 2
fi
if [[ "${GATEWAY_LIVE_SMOKE:-}" != "1" ]]; then
  echo "Refusing live request: set GATEWAY_LIVE_SMOKE=1 to authorize." >&2
  exit 2
fi
if [[ -z "${GATEWAY_DATA_DIR:-}" || -z "${GATEWAY_LIVE_API_KEY:-}" ]]; then
  echo "GATEWAY_DATA_DIR and GATEWAY_LIVE_API_KEY are required." >&2
  exit 2
fi
exec cargo test --locked -p gemini-gateway --test live_provider_smoke live_provider_grpc_smoke -- --ignored --nocapture

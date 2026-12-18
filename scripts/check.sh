#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

# Select rustup proxies even when Homebrew Cargo comes first on PATH.
export PATH="${CARGO_HOME:-$HOME/.cargo}/bin:$PATH"

# Exclude build output, vendor, generated, binary and minified assets.
find app/src app/tests app/assets docs openai-usage-rs/src prompt-tool-schema-rs/src scripts \
  \( -type d \( -name vendor -o -name generated -o -name target -o -name node_modules \) -prune \) -o \
  -type f \( -name '*.rs' -o -name '*.sh' -o -name '*.ps1' -o -name '*.py' -o -name '*.html' -o -name '*.css' -o -name '*.js' \) \
  ! -name '*.min.js' ! -name '*.min.css' -exec awk '
    FNR == 1001 { print FILENAME " exceeds 1000 lines" > "/dev/stderr"; failed=1 }
    END { exit failed }
  ' {} +

python3 scripts/test-installers.py
python3 scripts/test-homebrew-formula.py

cargo fmt --all -- --check
cargo build --workspace --locked
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
# A local run without network may check advisories against the cached database; CI must fetch it.
deny_log=$(mktemp "${TMPDIR:-/tmp}/cargo-deny.XXXXXXXX")
deny_status=0
cargo deny --locked check 2>"$deny_log" || deny_status=$?
cat "$deny_log" >&2
if ((deny_status != 0)); then
  if [[ -n "${CI:-}" ]] || ! grep -q 'failed to fetch advisory database' "$deny_log"; then
    rm -f "$deny_log"
    exit "$deny_status"
  fi
  echo "WARN advisory database fetch failed; checking against the cached copy" >&2
  cargo deny --frozen check
fi
rm -f "$deny_log"
RUSTDOCFLAGS="${RUSTDOCFLAGS:-} -D warnings" cargo doc --workspace --all-features --no-deps --locked
for reference in ../src/gateway/state.mjs ../native-wire/consumer-tool-codec.mjs; do
  if [[ ! -f "$reference" ]]; then
    echo "SKIP Node comparison missing $reference" >&2
  fi
done
# Scrub inherited proxy and gateway/gemini env vars before running tests so host settings
# cannot leak into loopback fixtures (preserving explicit GEMINI_REQUIRE_NODE_PARITY).
unset HTTP_PROXY HTTPS_PROXY ALL_PROXY NO_PROXY http_proxy https_proxy all_proxy no_proxy
while IFS= read -r var; do
  unset "$var"
done < <(compgen -e GATEWAY_ || true)
while IFS= read -r var; do
  if [[ "$var" != "GEMINI_REQUIRE_NODE_PARITY" ]]; then
    unset "$var"
  fi
done < <(compgen -e GEMINI_ || true)

# Keep MSRV 1.89 in its own target dir and run sequentially so parallel
# compilation/test runs cannot starve real-deadline loopback tests on CI runners.
cargo test --workspace --locked
cargo test --workspace --locked --no-default-features
cargo test --workspace --locked --all-features
cargo +1.88.0 test --locked -p openai-usage-rs -p prompt-tool-schema-rs
cargo +1.89.0 test --locked -p gemini-gateway --target-dir "${CARGO_TARGET_DIR:-target}/msrv-1.89"

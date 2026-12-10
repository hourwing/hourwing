#!/usr/bin/env bash
# Hourwing repository check: rustfmt, clippy and tests for the engine workspace.
# Usage: tools/check.sh [--tla]
#   --tla  also run the bounded TLC suite (needs Java and .cache/tla2tools.jar, about 3 minutes).
# Some engine tests bind 127.0.0.1, so run outside sandboxes that block loopback networking.
# Avoid running this concurrently with active local benchmarks on the same host.
# Set CARGO_BUILD_JOBS=1 to limit parallel compilation.
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
run_tla=0

for arg in "$@"; do
  case "$arg" in
    --tla) run_tla=1 ;;
    -h|--help)
      sed -n '2,7p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'
      exit 0
      ;;
    *)
      echo "unknown argument: $arg" >&2
      exit 2
      ;;
  esac
done

step() {
  echo "==> $*"
}

cd "$repo_root/engine"
step "cargo fmt --all --check"
cargo fmt --all --check
step "cargo clippy --workspace --all-targets --locked -- -D warnings"
cargo clippy --workspace --all-targets --locked -- -D warnings
step "cargo test --workspace --locked"
cargo test --workspace --locked

if [ "$run_tla" -eq 1 ]; then
  cd "$repo_root"
  step "python3 -B specs/tla/run_tlc.py"
  python3 -B specs/tla/run_tlc.py
fi

step "all checks passed"

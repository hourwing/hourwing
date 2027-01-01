#!/usr/bin/env bash
# Hourwing repository check: rustfmt, clippy, engine tests, and capture checks.
# Usage: tools/check.sh [--tla] [--capture-checks]
#   --tla             also run the bounded TLC suite (needs Java and .cache/tla2tools.jar, about 3 minutes).
#   --capture-checks  run only the lightweight Python capture static checks and unit tests.
# Some engine tests bind 127.0.0.1, so run outside sandboxes that block loopback networking.
# Avoid running this concurrently with active local benchmarks on the same host.
# Set CARGO_BUILD_JOBS=1 to limit parallel compilation.
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
run_tla=0
capture_only=0

for arg in "$@"; do
  case "$arg" in
    --tla) run_tla=1 ;;
    --capture-checks) capture_only=1 ;;
    -h|--help)
      sed -n '2,8p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'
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

run_capture_checks() {
  cd "$repo_root"
  step "python3 -B tools/check_capture_scripts.py tests/functional bench/product-path tools"
  python3 -B tools/check_capture_scripts.py tests/functional bench/product-path tools
  step "python3 -B tools/test_check_capture_scripts.py"
  python3 -B tools/test_check_capture_scripts.py
  step "python3 -B -m unittest discover -s tests/functional -p 'test_*.py'"
  python3 -B -m unittest discover -s tests/functional -p 'test_*.py'
  step "python3 -B -m unittest discover -s bench/product-path -p 'test_capture_common.py'"
  python3 -B -m unittest discover -s bench/product-path -p 'test_capture_common.py'
}

if [ "$capture_only" -eq 1 ]; then
  run_capture_checks
  step "all checks passed"
  exit 0
fi

cd "$repo_root/engine"
step "cargo fmt --all --check"
cargo fmt --all --check
step "cargo clippy --workspace --all-targets --locked -- -D warnings"
cargo clippy --workspace --all-targets --locked -- -D warnings
step "cargo test --workspace --locked"
cargo test --workspace --locked

run_capture_checks

if [ "$run_tla" -eq 1 ]; then
  cd "$repo_root"
  step "python3 -B specs/tla/run_tlc.py"
  python3 -B specs/tla/run_tlc.py
fi

step "all checks passed"

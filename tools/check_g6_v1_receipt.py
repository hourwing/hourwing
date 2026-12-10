#!/usr/bin/env python3
"""Compare every deterministic field of a legacy G6 receipt with a fresh v1 run."""

import argparse
import hashlib
import json
from pathlib import Path

LEGACY_FIELDS = {
    "acked_samples", "criterion", "elapsed_seconds", "failures", "gate", "harness_errors",
    "invariant_violations", "ops", "passed", "seed_start", "seeds", "steps_per_seed",
}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("legacy", type=Path)
    parser.add_argument("rerun", type=Path)
    args = parser.parse_args()
    original = json.loads(args.legacy.read_bytes())
    result = json.loads(args.rerun.read_bytes())
    if result.get("profile") != "v1":
        parser.exit(1, "expected a v1 matrix run\n")
    if set(original) != LEGACY_FIELDS:
        parser.exit(1, "legacy reference has missing or unexpected fields\n")
    if not original["passed"] or original["invariant_violations"] or original["harness_errors"]:
        parser.exit(1, "expected a passing legacy reference\n")

    # The original format recorded a new wall-clock duration on every run.
    # Check every other old field, including the entire operation histogram.
    keys = sorted(original.keys() - {"elapsed_seconds"})
    differing = [key for key in keys if key not in result or result[key] != original[key]]
    if differing:
        parser.exit(1, f"v1 replay differs in {', '.join(differing)}\n")
    projected = {key: result[key] for key in keys}
    historical = {key: original[key] for key in keys}
    canonical = json.dumps(projected, sort_keys=True, indent=2).encode()
    if canonical != json.dumps(historical, sort_keys=True, indent=2).encode():
        parser.exit(1, "v1 replay differs in the serialized deterministic fields\n")
    print(f"{len(keys)} fields match byte for byte, sha256={hashlib.sha256(canonical).hexdigest()}")
    print(f"Measured seconds: original={original['elapsed_seconds']} rerun={result['elapsed_seconds']}")


if __name__ == "__main__":
    main()

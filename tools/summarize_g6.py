#!/usr/bin/env python3
"""Combine contiguous, successful runs of one G6 matrix profile."""

import argparse
from collections import Counter
import hashlib
import json
from pathlib import Path


COUNTS = ("ops", "effective_ops", "noop_ops", "rejected_ops")


def count(value):
    return type(value) is int and value >= 0


def combine(paths, profile, start, seeds, steps):
    if start < 0 or seeds < 1 or steps < 1:
        raise ValueError("expected a nonempty seed interval and a positive step count")
    rows = []
    for path in paths:
        data = path.read_bytes()
        row = json.loads(data)
        if not isinstance(row, dict) or not count(row.get("seed_start")):
            raise ValueError(f"{path.name}: invalid seed start")
        rows.append((row, path.name, hashlib.sha256(data).hexdigest()))

    totals = {field: Counter() for field in COUNTS}
    disk_bytes = disk_inodes = attempts = acks = 0
    inputs = []
    next_seed = start
    for row, filename, digest in sorted(rows, key=lambda item: item[0]["seed_start"]):
        if row["gate"] != "M1-G6" or row["criterion"] != "G6-3":
            raise ValueError(f"{filename}: wrong gate")
        if row["profile"] != profile or not count(row["steps_per_seed"]) or row["steps_per_seed"] != steps:
            raise ValueError(f"{filename}: profile or step count differs")
        if row["seed_start"] != next_seed or not count(row["seeds"]) or not row["seeds"]:
            raise ValueError(f"{filename}: interval must start at {next_seed} and be nonempty")
        errors = (row["invariant_violations"], row["harness_errors"])
        if row["passed"] is not True or row["failures"] != [] or not all(count(n) and n == 0 for n in errors):
            raise ValueError(f"{filename}: contains a failed seed")
        for field in COUNTS:
            if not isinstance(row[field], dict) or not all(count(n) for n in row[field].values()):
                raise ValueError(f"{filename}: invalid count in {field}")
            totals[field].update(row[field])
        outcomes = Counter(row["effective_ops"])
        outcomes.update(row["noop_ops"])
        outcomes.update(row["rejected_ops"])
        if dict(outcomes) != row["ops"]:
            raise ValueError(f"{filename}: selected operations have unaccounted outcomes")
        # The stale-router attempt is an additional observation after a top-level step.
        steps_run = sum(row["ops"].values()) - row["ops"].get("stale_router_write", 0)
        if steps_run != steps * row["seeds"]:
            raise ValueError(f"{filename}: incomplete schedule")
        metrics = ("acked_samples", "attempted_samples", "max_disk_bytes", "max_disk_inodes")
        if not all(count(row[k]) for k in metrics) or row["acked_samples"] > row["attempted_samples"]:
            raise ValueError(f"{filename}: invalid client or disk counts")
        acks += row["acked_samples"]
        attempts += row["attempted_samples"]
        disk_bytes = max(disk_bytes, row["max_disk_bytes"])
        disk_inodes = max(disk_inodes, row["max_disk_inodes"])
        inputs.append({"file": filename, "sha256": digest, "seed_start": next_seed, "seeds": row["seeds"]})
        next_seed += row["seeds"]
    if next_seed != start + seeds:
        raise ValueError(f"expected {seeds} contiguous seeds, got {next_seed - start}")

    operations = {}
    for name, selected in sorted(totals["ops"].items()):
        values = {"selected": selected}
        for outcome in ("effective", "noop", "rejected"):
            n = totals[outcome + "_ops"][name]
            values[outcome] = n
            values[outcome + "_pct"] = round(100 * n / selected, 3) if selected else None
        operations[name] = values
    return {
        "profile": profile, "seed_start": start, "seeds": seeds, "steps_per_seed": steps,
        "invariant_violations": 0, "harness_errors": 0,
        "acked_samples": acks, "attempted_samples": attempts,
        "max_disk_bytes": disk_bytes, "max_disk_inodes": disk_inodes,
        "operations": operations, "receipts": inputs,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", choices=("v1", "v2"), required=True)
    parser.add_argument("--start", type=int, required=True)
    parser.add_argument("--seeds", type=int, required=True)
    parser.add_argument("--steps", type=int, required=True)
    parser.add_argument("receipt", type=Path, nargs="+")
    args = parser.parse_args()
    try:
        result = combine(args.receipt, args.profile, args.start, args.seeds, args.steps)
    except (KeyError, TypeError, ValueError) as exc:
        parser.exit(1, f"invalid receipt: {exc}\n")
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()

#!/usr/bin/env python3
"""Judge M1-G3 shared WAL benchmark receipts against the confirmed gate thresholds.

Usage: python3 -B tools/g3_gate.py [--baseline SCENARIO] RECEIPT.json [RECEIPT.json ...]

Each receipt comes from engine/crates/hourwing-engine/examples/shared_wal_bench.rs and already holds
the median of its measured rounds. For concurrency 1 and 8, shared_wal_16_coalesced and
shared_wal_32_coalesced are compared with the baseline (default 1_wal_baseline):
  throughput  samples/s >= G3-1 min (0.95) times the baseline
  p99         p99 latency <= G3-2 max (1.10) times the baseline
  fsync       fsync per request <= the baseline plus one group commit per round
The throughput and p99 limits are read from the M1-G3 entry in docs/gates.json.
With several receipts (one per machine), the verdict uses the median ratio across receipts.
The gate baseline is 1_wal_baseline, the same write path without tablet framing (owner decision,
2026-12-02). 1_store_head_baseline also pays for label hashing and Head inserts, which the shared
WAL scenarios skip, so it is kept only as a reference (--baseline 1_store_head_baseline).
Exit status is 0 when every check passes and 1 otherwise.
"""
import json
import statistics
import sys
from pathlib import Path

DEFAULT_BASELINE = "1_wal_baseline"
BASELINES = ("1_wal_baseline", "1_store_head_baseline")
CANDIDATES = ("shared_wal_16_coalesced", "shared_wal_32_coalesced")
GATES = Path(__file__).resolve().parent.parent / "docs" / "gates.json"


def limits():
    gates = json.loads(GATES.read_text())["gates"]
    criteria = {c["id"]: c for g in gates if g["id"] == "M1-G3" for c in g["criteria"]}
    return criteria["G3-1"]["min"], criteria["G3-2"]["max"]


MIN_THROUGHPUT_RATIO, MAX_P99_RATIO = limits()


def checks(receipt, baseline):
    requests = receipt["parameters"]["requests_per_round"]
    rows = {(r["concurrency"], r["scenario"]): r["median"] for r in receipt["results"]}
    for concurrency in (1, 8):
        base = rows[(concurrency, baseline)]
        for scenario in CANDIDATES:
            cand = rows[(concurrency, scenario)]
            yield (concurrency, scenario, "throughput"), cand["samples_per_sec"] / base["samples_per_sec"]
            yield (concurrency, scenario, "p99"), cand["latency_us"]["p99"] / base["latency_us"]["p99"]
            yield (concurrency, scenario, "fsync"), cand["fsync_per_req"] - base["fsync_per_req"] - 1 / requests


def passed(kind, value):
    if kind == "throughput":
        return value >= MIN_THROUGHPUT_RATIO
    if kind == "p99":
        return value <= MAX_P99_RATIO
    return value <= 1e-12


def main(paths):
    baseline = DEFAULT_BASELINE
    if paths[:1] == ["--baseline"]:
        if len(paths) < 2 or paths[1] not in BASELINES:
            print(f"--baseline must be one of: {', '.join(BASELINES)}", file=sys.stderr)
            return 2
        baseline, paths = paths[1], paths[2:]
    if not paths:
        print(__doc__.strip(), file=sys.stderr)
        return 2
    per_receipt = []
    for path in paths:
        with open(path) as handle:
            receipt = json.load(handle)
        env = receipt["environment"]
        print(f"{path}: {env['os']}/{env['arch']} {env['cpu_brand']} @ {env['git_head'][:12]}")
        per_receipt.append(dict(checks(receipt, baseline)))
    print(f"baseline: {baseline}")
    keys = list(per_receipt[0])
    ok = True
    print(f"{'c':>2} {'scenario':<26} {'check':<10} {'per receipt':<28} {'median':>8}  verdict")
    for key in keys:
        values = [r[key] for r in per_receipt]
        median = statistics.median(values)
        verdict = passed(key[2], median)
        ok &= verdict
        shown = " ".join(f"{v:.3f}" for v in values)
        print(f"{key[0]:>2} {key[1]:<26} {key[2]:<10} {shown:<28} {median:>8.3f}  {'PASS' if verdict else 'FAIL'}")
    print("throughput and p99 are ratios to the baseline; fsync is the excess over the allowance (<= 0 passes)")
    print("M1-G3:", "PASS" if ok else "FAIL")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

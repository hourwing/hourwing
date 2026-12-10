#!/usr/bin/env python3
"""Compare two complete fixed-host M1-P1 probe receipts."""

import hashlib
import json
from pathlib import Path
import sys


def read(path):
    raw = path.read_bytes()
    r = json.loads(raw)
    curve = r["part_a_scaling_curve"]
    expected = [1_000_000, 2_000_000, 4_000_000, 6_000_000, 8_000_000, 10_000_000]
    if ([pt["active_series"] for pt in curve] != expected
            or r["os"] != "linux" or r["worker_threads"] != 4 or r["tablets"] != 16):
        raise ValueError(f"{path.name}: workload differs")
    cold = r["part_b_cold_return_probe"]
    query = r["part_c_pushdown_benchmark"]
    oracle = query["oracle_verification"]
    if (len(r["part_b_churn_curve"]) != 7 or len(query["rounds"]) != 3
            or cold["recovered_exact_series_id"] != cold["probed_historical_series"]
            or cold["probed_historical_series"] != 1000
            or max(oracle["max_relative_error"], oracle["full_node_analytical_max_rel_error"]) > 1e-12):
        raise ValueError(f"{path.name}: incomplete run or failed correctness check")
    return {
        "sha256": hashlib.sha256(raw).hexdigest(),
        "sampled_peak_rss_bytes": r["peak_os_rss_bytes"],
        "ingest_samples_per_sec_10m": curve[-1]["ingest_samples_per_sec"],
        "query_median_p99_ms": query["median_p99_ms"],
        "post_churn_query_p99_ms": query["post_churn_verification"]["p99_ms"],
        "cold_return_p99_us": cold["p99_us"],
    }


def compare(system_path, jemalloc_path):
    system = read(system_path)
    jemalloc = read(jemalloc_path)
    changes = {key: (jemalloc[key] / value - 1) * 100 for key, value in system.items() if key != "sha256"}
    meets = (
        changes["sampled_peak_rss_bytes"] <= -25
        and changes["ingest_samples_per_sec_10m"] >= -5
        and changes["query_median_p99_ms"] <= 5
    )
    return {"system": system, "jemalloc": jemalloc, "change_pct": changes,
            "meets_rss_throughput_query_thresholds": meets}


if __name__ == "__main__":
    print(json.dumps(compare(Path(sys.argv[1]), Path(sys.argv[2])), indent=2))

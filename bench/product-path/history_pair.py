"""Compare a fixed-ID control to a fresh-cold-ID run of churn.py."""

import argparse
import json
import math
import statistics
from pathlib import Path

SAME = (
    "binary_sha256", "series", "cold_per_period", "rounds", "period", "batch",
    "writers", "plateau_mib", "node_target_mib", "rss_mib", "reserve_disk_mib",
    "swap_growth_mib", "probe_ids", "planned_points", "groups", "tenant_cap_per_primary",
)
AUDITS = ("live", "restarted", "late_live", "late_restarted")


def checked_samples(run, reuse):
    if not run["completed"] or run["reuse_cold_ids"] is not reuse:
        raise ValueError("need two completed runs, fixed IDs first")
    rounds, hot, cold = run["rounds"], run["series"], run["cold_per_period"]
    if rounds < 8 or not cold:
        raise ValueError("need at least eight rounds with cold IDs in every period")
    total = (hot + cold) * (rounds + 1) + run["probe_ids"]
    ids = hot + cold * (1 if reuse else rounds) + run["probe_ids"]
    if (run["unique_ids"], run["planned_points"], run["acknowledged_points"]) != (ids, total, total):
        raise ValueError("wrong identity count or incomplete writes")
    audits = run["stages"] if "stages" in run else run["audits"]
    for name in AUDITS:
        audit = audits[name]
        expected = total if name.startswith("late_") else total - hot - cold
        if (not audit["completed"] or audit["pairs"] != 64 or audit["verified_points"] != expected
                or len(audit["active"]) != 3 or sum(audit["active"]) != hot
                or audit["page_failures_total"] != [0] * 3):
            raise ValueError(f"incomplete data or replica audit at {name}")
    # Saved evidence can carry the round-end samples instead of every hot batch.
    nodes = ([v["rss_mib"] for v in run["waves"] if v["kind"] == "cold"]
             if "waves" in run else run["round_end_nodes_mib"])
    if len(nodes) != rounds or any(len(row) != 3 or any(not math.isfinite(x) or x < 0 for x in row)
                                   for row in nodes):
        raise ValueError("missing round or invalid process RSS")
    samples = [round(sum(row), 1) for row in nodes]
    tail = samples[-(rounds // 2):]
    span = round(max(tail) - min(tail), 1)
    memory = run["memory"]
    if samples != memory["round_end_mib"] or span != memory["tail_span_mib"]:
        raise ValueError("RSS observations and reported tail disagree")
    return samples, span


def compare(fixed, rotating, block):
    for name in SAME:
        if fixed[name] != rotating[name]:
            raise ValueError(f"different {name}")
    if fixed.get("dashboard_qps", 0) != rotating.get("dashboard_qps", 0):
        raise ValueError("different dashboard load")
    if not 1 <= block <= fixed["rounds"]:
        raise ValueError("block size must be in 1..rounds")
    stable, fixed_span = checked_samples(fixed, True)
    fresh, rotating_span = checked_samples(rotating, False)
    blocks = []
    for start in range(0, len(fresh), block):
        stop = min(start + block, len(fresh))
        control = statistics.median(stable[start:stop])
        actual = statistics.median(fresh[start:stop])
        blocks.append(dict(first=start + 1, last=stop, fixed_mib=round(control, 2),
                           rotating_mib=round(actual, 2), difference_mib=round(actual - control, 2)))
    # A flat difference never overrides either absolute memory or deadline gate.
    passed = all(r["passed"] and not r["failure_reasons"] and r["within_deadlines"]
                 and r["memory"]["tail_span_mib"] <= r["plateau_mib"] for r in (fixed, rotating))
    return dict(passed=passed, fixed_span_mib=fixed_span, rotating_span_mib=rotating_span,
                fixed_failures=fixed["failure_reasons"], rotating_failures=rotating["failure_reasons"],
                median_blocks=blocks)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("fixed", type=Path)
    parser.add_argument("rotating", type=Path)
    parser.add_argument("--block", type=int, default=8, help="rounds per median")
    args = parser.parse_args()
    try:
        result = compare(json.loads(args.fixed.read_text()), json.loads(args.rotating.read_text()), args.block)
    except (OSError, ValueError, KeyError, TypeError) as exc:
        parser.error(str(exc))
    print(json.dumps(result, indent=2))
    if not result["passed"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()

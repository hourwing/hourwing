"""Explain five-second capacity receipts without changing how the probe runs."""

import argparse
import json
import math
import re
import sys
from pathlib import Path


def duration(value):
    if isinstance(value, bool) or not math.isfinite(value) or value < 0:
        raise ValueError("invalid duration")
    return value


def analyze(run):
    waves = run["waves"]
    if run["completed"] is not True or len(waves) < 3 or run["period_s"] != 5:
        raise ValueError("expected a completed five-second capacity run")
    if any(type(run[key]) is not int or run[key] < 1 for key in ("series", "batch")):
        raise ValueError("series and batch must be positive integers")
    width, remainder = divmod(run["series"], run["batch"])
    if width < 1 or remainder:
        raise ValueError("incomplete batches")
    period = 1000 * run["period_s"]
    summaries = []
    for number, wave in enumerate(waves):
        if (wave["wave"] != number or wave["warmup"] is not (number < 2)
                or wave["batches"] != width):
            raise ValueError(f"invalid batch count or wave order at wave {number}")
        if number < 2:
            continue
        timings = wave["write_batches_ms"]
        keys = ("scheduled_to_ack", "dispatch_delay", "encode", "http")
        if any(len(timings[key]) != width for key in keys):
            raise ValueError(f"missing batch timings at wave {number}")
        for values in zip(*(timings[key] for key in keys)):
            total, *parts = map(duration, values)
            if abs(total - sum(parts)) > 0.020001:
                raise ValueError("dispatch, encoding and HTTP durations do not add up")
        # Batches may finish out of order. A slow earlier batch can be the
        # last acknowledgement even when the final submission was on time.
        ends = [period * i / width + elapsed
                for i, elapsed in enumerate(timings["scheduled_to_ack"])]
        last = max(range(width), key=ends.__getitem__)
        lag = duration(wave["lag_ms"])
        # Batch durations round to hundredths of a millisecond. The wave
        # includes collecting all results, so its lag can be larger.
        if ends[last] > period + lag + 0.005001:
            raise ValueError("last ACK is later than the recorded wave end")
        summaries.append(dict(wave=number, lag_ms=round(lag, 3), late=lag > 0,
                              ack_slack_ms=round(period - ends[last], 3),
                              last_ack_batch=last, **{key + "_ms": timings[key][last] for key in keys}))
    late = sum(row["late"] for row in summaries)
    if run["within_deadlines"] is not (late == 0) or (run["passed"] and late):
        raise ValueError("inconsistent deadline verdict")
    return dict(passed=run["passed"], failure_reasons=run["failure_reasons"],
                last_dispatch_budget_ms=round(period / width, 3), late_waves=late, timed=summaries)


def checked_step(run):
    """Cross-check the original deadline verdict against the workload and both raw audits."""
    summary = analyze(run)
    series = run["series"]
    if (run["hot_metric"] != 200_000 or series % run["hot_metric"] or run["hot_metric"] % run["batch"]
            or run["tenant_cap_per_primary"] != max(2_000_000, math.ceil(series * 0.60))):
        raise ValueError("wrong metric width or tenant limit")
    if (not re.fullmatch("[0-9a-f]{64}", run["binary_sha256"])
            or any(type(run[key]) is not int or run[key] < 1 for key in (
                "writers", "node_target_mib", "rss_limit_mib", "reserve_disk_mib"))
            or any(type(run[key]) is not int or run[key] < 0 for key in ("warmup_rate", "swap_growth_mib"))):
        raise ValueError("invalid build or resource limits")
    if (type(run["ack_samples_s"]) is not int or not 0 < run["ack_samples_s"] <= series / run["period_s"]
            or not summary["timed"][-1]["late"] and run["ack_samples_s"] != series // run["period_s"]):
        raise ValueError("invalid acknowledged rate")
    if run["queries"] != 10 * len(summary["timed"]) or run["query_errors"]:
        raise ValueError("incomplete dashboard workload")
    for name in ("live", "restarted"):
        audit = run[name]
        if (audit["pairs"] != 64 or audit["verified_points"] != series * len(run["waves"])
                or len(audit["active"]) != 3 or sum(audit["active"]) != series
                or any(type(n) is not int or n < 0 for n in audit["active"])):
            raise ValueError(f"missing samples or replica pairs at {name}")
    times = sorted(ms for wave in run["waves"][2:]
                   for ms in wave["write_batches_ms"]["scheduled_to_ack"])
    for pct in (50, 99):
        key = f"p{pct}_ms"
        if duration(run["write"][key]) != times[math.ceil(len(times) * pct / 100) - 1]:
            raise ValueError(f"write {key} disagrees with batch observations")
    if (not isinstance(run["failure_reasons"], list)
            or run["passed"] is not (not run["failure_reasons"])
            or bool(summary["late_waves"]) != ("write deadline missed" in run["failure_reasons"])
            or run["passed"] and any(run.get(k) for k in ("invalid_metrics", "missing_metrics", "stop_error", "error"))):
        raise ValueError("inconsistent capacity verdict")
    return dict(series=series, offered_samples_s=series // run["period_s"],
                ack_samples_s=run["ack_samples_s"], write_p99_ms=run["write"]["p99_ms"],
                read_p99_ms=duration(run["read"]["p99_ms"]), passed=run["passed"],
                late_waves=summary["late_waves"], failure_reasons=run["failure_reasons"],
                last_dispatch_budget_ms=summary["last_dispatch_budget_ms"],
                worst_lag_ms=max(w["lag_ms"] for w in run["waves"][2:]))


def ladder(runs):
    """Only claim a passing prefix of the measured loads, with no interpolation."""
    if not runs:
        raise ValueError("missing capacity receipts")
    same = ("binary_sha256", "batch", "writers", "node_target_mib", "period_s",
            "warmup_rate", "rss_limit_mib", "swap_growth_mib", "reserve_disk_mib")
    first = runs[0]
    steps = []
    passing = True
    through = None
    for run in runs:
        if steps and run["series"] <= steps[-1]["series"]:
            raise ValueError("supply one receipt per load in increasing series order")
        if len(run["waves"]) != len(first["waves"]):
            raise ValueError("different timed wave counts")
        for key in same:
            if run[key] != first[key]:
                raise ValueError(f"different {key}")
        step = checked_step(run)
        steps.append(step)
        passing = passing and step["passed"]
        if passing:
            through = step["series"]
    return dict(passed=passing, measured_through_series=through,
                timed_waves=len(first["waves"]) - 2, steps=steps)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("receipt", type=Path, nargs="+",
                        help="one run, or a series of matched runs in increasing load order")
    args = parser.parse_args()
    try:
        runs = [json.loads(path.read_text()) for path in args.receipt]
        result = analyze(runs[0]) if len(runs) == 1 else ladder(runs)
    except (KeyError, TypeError, ValueError, OSError, ZeroDivisionError, OverflowError) as exc:
        print(f"Cannot analyze capacity receipt: {exc}", file=sys.stderr)
        return 2
    print(json.dumps(result, indent=2, allow_nan=False))
    return 0 if result["passed"] else 1


if __name__ == "__main__":
    sys.exit(main())

"""Explain five-second capacity receipts without changing how the probe runs."""

import argparse
import json
import math
import sys
from pathlib import Path


def duration(value):
    if isinstance(value, bool) or not math.isfinite(value) or value < 0:
        raise ValueError("invalid duration")
    return value


def analyze(run):
    waves = run["waves"]
    if not run["completed"] or len(waves) < 3 or run["period_s"] != 5:
        raise ValueError("expected a completed five-second capacity run")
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


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("receipt", type=Path)
    args = parser.parse_args()
    try:
        result = analyze(json.loads(args.receipt.read_text()))
    except (KeyError, TypeError, ValueError, OSError, ZeroDivisionError, OverflowError) as exc:
        print(f"Cannot analyze capacity receipt: {exc}", file=sys.stderr)
        return 2
    print(json.dumps(result, indent=2, allow_nan=False))
    return 0 if result["passed"] else 1


if __name__ == "__main__":
    sys.exit(main())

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
    expiry = run["stages"]["expiry"] if "stages" in run else run["expiry"]
    if (not expiry["completed"]
            or any(len(expiry[name]) != 3 for name in ("baseline", "before", "after"))
            or sum(expiry["baseline"]) != hot or sum(expiry["after"]) != hot
            or sum(expiry["before"]) != hot + run["probe_ids"]
            or not expiry["before_unix_s"] < expiry["expires_unix_s"] <= expiry["after_unix_s"]):
        raise ValueError("missing or inconsistent active expiry")
    audits = run["stages"] if "stages" in run else run["audits"]
    for name in AUDITS:
        audit = audits[name]
        expected = total if name.startswith("late_") else total - hot - cold
        if (not audit["completed"] or audit["pairs"] != 64 or audit["verified_points"] != expected
                or len(audit["active"]) != 3 or sum(audit["active"]) != hot
                or len(audit["directory"]) != 3 or sum(audit["directory"]) != 2 * ids
                or audit["page_failures_total"] != [0] * 3):
            raise ValueError(f"incomplete data or replica audit at {name}")
    if "waves" in run:
        timed = [wave for wave in run["waves"] if wave["kind"] in ("hot", "cold")]
        if [wave["kind"] for wave in timed] != ["hot", "cold"] * rounds:
            raise ValueError("missing or out-of-order hot and cold observations")
        hot_nodes = [wave["rss_mib"] for wave in timed[::2]]
        cold_nodes = [wave["rss_mib"] for wave in timed[1::2]]
    else:
        # Older compact receipts only kept the last sample of each period.
        hot_nodes = run.get("hot_end_nodes_mib")
        cold_nodes = run["round_end_nodes_mib"]
    samples, span = phase_samples(cold_nodes, rounds)
    memory = run["memory"]
    if samples != memory["round_end_mib"] or span != memory["tail_span_mib"]:
        raise ValueError("RSS observations and reported tail disagree")
    return (samples, span), None if hot_nodes is None else phase_samples(hot_nodes, rounds)


def phase_samples(nodes, rounds):
    def valid_row(row):
        return (isinstance(row, list) and len(row) == 3
                and all(type(x) in (int, float) and math.isfinite(x) and x > 0 for x in row))

    if not isinstance(nodes, list) or len(nodes) != rounds or not all(map(valid_row, nodes)):
        raise ValueError("missing round or invalid process RSS")
    samples = [round(sum(row), 1) for row in nodes]
    tail = samples[-(rounds // 2):]
    return samples, round(max(tail) - min(tail), 1)


def tail_difference(stable, fresh, cold):
    """Descriptive trend over the same final rounds as the absolute RSS gate."""
    count = len(fresh) // 2
    differences = [actual - control for control, actual in zip(stable[-count:], fresh[-count:])]
    center = (count - 1) / 2
    slope = (sum((i - center) * value for i, value in enumerate(differences))
             / sum((i - center) ** 2 for i in range(count)))
    # Use two equal windows and omit the middle sample from the medians for odd tails.
    half = count // 2
    first, last = statistics.median(differences[:half]), statistics.median(differences[-half:])
    return dict(rounds=count, first_median_mib=round(first, 2), last_median_mib=round(last, 2),
                change_mib=round(last - first, 2), slope_mib_per_round=round(slope, 4),
                slope_mib_per_10k_new_ids=round(slope * 10_000 / cold, 4))


def phase_summary(fixed, rotating, block, cold):
    stable, fixed_span = fixed
    fresh, rotating_span = rotating
    blocks = []
    for start in range(0, len(fresh), block):
        stop = min(start + block, len(fresh))
        control = statistics.median(stable[start:stop])
        actual = statistics.median(fresh[start:stop])
        blocks.append(dict(first=start + 1, last=stop, fixed_mib=round(control, 2),
                           fixed_min_mib=min(stable[start:stop]),
                           rotating_min_mib=min(fresh[start:stop]),
                           rotating_mib=round(actual, 2), difference_mib=round(actual - control, 2)))
    return dict(fixed_span_mib=fixed_span, rotating_span_mib=rotating_span,
                tail_difference=tail_difference(stable, fresh, cold), median_blocks=blocks)


def verify_schedule(run):
    """Recompute the mixed probe's work and shared deadline from a full receipt."""
    if "waves" not in run or "stages" not in run:
        raise ValueError("schedule verification needs the raw churn receipts")
    hot, cold, rounds, probe = (run[k] for k in ("series", "cold_per_period", "rounds", "probe_ids"))
    period = run["period"]
    if (any(type(value) is not int or value <= 0 for value in (hot, cold, rounds, probe))
            or type(period) not in (float, int) or not math.isfinite(period) or period <= 0):
        raise ValueError("invalid population or period")
    period_ms = period * 1000
    waves = run["waves"]
    kinds = ["hot", "cold"] * rounds + ["expiry", "late_hot", "late_cold"]
    if [wave["kind"] for wave in waves] != kinds:
        raise ValueError("incomplete schedule")
    # The sample timestamps advance independently of the pacing period.
    hot_step, cold_step, active_window = 5, 3 * 3600, 2 * 3600
    oldest_hot = waves[0]["seconds"]
    oldest_cold = oldest_hot + rounds * (hot_step - cold_step)
    expiry = run["stages"]["expiry"]["expires_unix_s"] - active_window
    fresh = hot + cold * rounds + probe
    budget = period_ms * cold / (hot + cold)
    late, cold_ms = {}, []
    for index, wave in enumerate(waves):
        turn = index // 2
        kind = wave["kind"]
        first, count, timestamp, start_value = {
            "hot": (0, hot, oldest_hot + turn * hot_step, 0),
            "cold": (hot if run["reuse_cold_ids"] else hot + turn * cold,
                     cold, oldest_cold + turn * cold_step, hot + turn * cold),
            "expiry": (run["unique_ids"] - probe, probe, expiry, fresh - probe),
            "late_hot": (0, hot, oldest_cold - 2, 0),
            "late_cold": (hot, cold, oldest_cold - 1, hot),
        }[kind]
        # Values are identical under both layouts, even when their IDs differ.
        expected = (first, count, count, timestamp, index * fresh + start_value - first)
        actual = tuple(wave[k] for k in ("first", "count", "acknowledged", "seconds", "value_base"))
        if any(type(value) is not int for value in actual) or actual != expected:
            raise ValueError(f"wrong wave inputs or ACK count at wave {index}")
        if index >= 2 * rounds:
            continue
        elapsed, start, lag = (wave[k] for k in ("elapsed_s", "start_lag_ms", "lag_ms"))
        if any(type(x) not in (float, int) or not math.isfinite(x) or x < 0
               for x in (elapsed, start, lag)):
            raise ValueError(f"invalid timing at wave {index}")
        allowed = budget if kind == "cold" else period_ms
        calculated = max(0, start + 1000 * elapsed - allowed)
        # Elapsed time is rounded to one microsecond in churn.py.
        if abs(calculated - lag) > 0.001 or wave["missed_deadline"] is not (lag > 0):
            raise ValueError(f"inconsistent deadline at wave {index}")
        if lag:
            late[turn] = max(lag, late.get(turn, 0))
        if kind == "cold":
            cold_ms.append(1000 * elapsed)
    if run["within_deadlines"] is not (not late):
        raise ValueError("deadline summary does not match individual waves")
    return dict(late_periods=len(late), max_lag_ms=round(max(late.values(), default=0), 3),
                cold_budget_ms=round(budget, 3),
                cold_p99_ms=round(sorted(cold_ms)[math.ceil(.99 * rounds) - 1], 2))


def compare(fixed, rotating, block, *, require_both_phases=False, check_schedule=False):
    for name in SAME:
        if fixed[name] != rotating[name]:
            raise ValueError(f"different {name}")
    if fixed.get("dashboard_qps", 0) != rotating.get("dashboard_qps", 0):
        raise ValueError("different dashboard load")
    if not 1 <= block <= fixed["rounds"]:
        raise ValueError("block size must be in 1..rounds")
    stable, stable_hot = checked_samples(fixed, True)
    fresh, fresh_hot = checked_samples(rotating, False)
    cold = rotating["cold_per_period"]
    if (stable_hot is None) != (fresh_hot is None):
        raise ValueError("different hot-phase sampling")
    if require_both_phases and stable_hot is None:
        raise ValueError("both receipts need hot-phase RSS observations")
    hot_phase = both_phases_within_band = None
    if stable_hot is not None:
        hot_phase = phase_summary(stable_hot, fresh_hot, block, cold)
        spans = [stable[1], fresh[1], stable_hot[1], fresh_hot[1]]
        both_phases_within_band = max(spans) <= fixed["plateau_mib"]
    # The diagnostic does not redefine the probe's round-end memory and deadline gates.
    run_gates = all(r["passed"] and not r["failure_reasons"] and r["within_deadlines"]
                    and r["memory"]["tail_span_mib"] <= r["plateau_mib"] for r in (fixed, rotating))
    passed = run_gates and (not require_both_phases or both_phases_within_band)
    extra = {}
    if check_schedule:
        extra["schedule"] = dict(fixed=verify_schedule(fixed), rotating=verify_schedule(rotating))
    return dict(**extra, passed=passed, run_gates_passed=run_gates, require_both_phases=require_both_phases,
                hot_phase=hot_phase, both_phases_within_band=both_phases_within_band,
                fixed_failures=fixed["failure_reasons"], rotating_failures=rotating["failure_reasons"],
                **phase_summary(stable, fresh, block, cold))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("fixed", type=Path)
    parser.add_argument("rotating", type=Path)
    parser.add_argument("--block", type=int, default=8, help="rounds per minimum and median")
    parser.add_argument("--require-both-phases", action="store_true",
                        help="also require both hot-write RSS spans to fit the same band")
    parser.add_argument("--check-schedule", action="store_true",
                        help="check raw wave IDs, timestamps, values, ACK counts and shared deadlines")
    args = parser.parse_args()
    try:
        result = compare(json.loads(args.fixed.read_text()), json.loads(args.rotating.read_text()),
                         args.block, require_both_phases=args.require_both_phases,
                         check_schedule=args.check_schedule)
    except (OSError, ValueError, KeyError, TypeError, OverflowError) as exc:
        parser.error(str(exc))
    print(json.dumps(result, indent=2))
    if not result["passed"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()

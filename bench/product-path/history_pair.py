"""Compare fixed and rotating cold IDs in churn.py or w1b_diag_soak.py receipts."""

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
SOAK_GENERATIONS = {
    "fresh": ("soak", "final_probe_expiry", "live"),
    "restart": ("restarted", "late_writes", "late_live"),
    "late_restart": ("late_restarted",),
}
ACCEPTANCE_PLATEAU_MIB = 64
WINDOW, BUCKET = 2 * 3600, 60


def is_soak(run):
    return any(k in run for k in ("num_probes", "window_probes", "probe_mode"))


def exact(row, **fields):
    return isinstance(row, dict) and all(type(row.get(k)) is int and row[k] == v for k, v in fields.items())


def nodes_sum_to(nodes, total):
    return (isinstance(nodes, list) and len(nodes) == 3
            and all(type(n) is int and n >= 0 for n in nodes) and sum(nodes) == total)


def verify_soak_restarts(run):
    # churn.stage inserts entries on start. The raw receipt preserves this order.
    stages = run.get("stages")
    order = [name for gen, work in SOAK_GENERATIONS.items()
             for name in (f"{gen}_preflight", f"{gen}_launch", f"{gen}_ready", *work, f"{gen}_stop")]
    if not isinstance(stages, dict) or list(stages) != order:
        raise ValueError("missing or out-of-order soak restart stages")
    for name, entry in stages.items():
        elapsed = entry.get("elapsed_s") if isinstance(entry, dict) else None
        if (type(elapsed) not in (int, float) or not math.isfinite(elapsed) or elapsed < 0
                or entry.get("completed") is not True):
            raise ValueError(f"incomplete or invalid soak stage: {name}")

    nodes = ["1", "2", "3"]
    generations = run.get("process_generations")
    if (run.get("rss_node_order") != nodes or not isinstance(generations, dict)
            or generations.keys() != SOAK_GENERATIONS.keys()):
        raise ValueError("invalid soak nodes or process generations")
    for gen, work in SOAK_GENERATIONS.items():
        record = generations[gen]
        pids = record.get("pids") if isinstance(record, dict) else None
        # Processes must be distinct while running. The OS can reuse PIDs after stop.
        if (not isinstance(pids, dict) or pids.keys() != set(nodes)
                or any(type(pid) is not int or pid <= 0 for pid in pids.values())
                or len(set(pids.values())) != len(nodes)):
            raise ValueError(f"invalid process IDs for {gen}")
        expected = [pids[node] for node in nodes]
        for name in work:
            if name in AUDITS:
                observed = stages[name].get("pids")
                if observed != expected or any(type(pid) is not int for pid in observed):
                    raise ValueError(f"audit PIDs at {name} disagree with {gen}")


def soak_probe_count(run):
    count = run.get("num_probes")
    stages = run["stages"]
    expiry = stages["final_probe_expiry"]
    elapsed = stages["soak"]["wall_elapsed_s"]
    if (type(count) is not int or count < 3 or len(run["window_probes"]) != count
            or run["mode"] != ("fixed" if run["reuse_cold_ids"] else "rotating")
            or run["probe_mode"] != "real_2h_wall_clock" or run["skip_audits"] is not False
            or run["formal_eligible"] is not True or not exact(run, restarts_completed=2)
            or not math.isfinite(elapsed) or elapsed < round(run["rounds"] * run["period"], 3)
            or stages["soak"]["completed"] is not True or stages["late_writes"]["completed"] is not True
            or expiry["completed"] is not True or not exact(expiry, probes_expired=count)
            or not nodes_sum_to(expiry["active"], run["series"])):
        raise ValueError("incomplete real-time windows, expiry or restart audits")
    return count


def checked_samples(run, reuse):
    if run["completed"] is not True or run["reuse_cold_ids"] is not reuse:
        raise ValueError("need two completed runs, fixed IDs first")
    rounds, hot, cold = run["rounds"], run["series"], run["cold_per_period"]
    if rounds < 8 or not cold:
        raise ValueError("need at least eight rounds with cold IDs in every period")
    soak = is_soak(run)
    probes = run["probe_ids"] * (soak_probe_count(run) if soak else 1)
    total = (hot + cold) * (rounds + 1) + probes
    ids = hot + cold * (1 if reuse else rounds) + probes
    if not exact(run, unique_ids=ids, planned_points=total, acknowledged_points=total):
        raise ValueError("wrong identity count or incomplete writes")
    audits = run["stages"] if "stages" in run else run["audits"]
    if not soak:
        expiry = audits["expiry"] if "stages" in run else run["expiry"]
        if (not expiry["completed"] or not nodes_sum_to(expiry["baseline"], hot)
                or not nodes_sum_to(expiry["after"], hot) or not nodes_sum_to(expiry["before"], hot + probes)
                or not expiry["before_unix_s"] < expiry["expires_unix_s"] <= expiry["after_unix_s"]):
            raise ValueError("missing or inconsistent active expiry")
    for name in AUDITS:
        audit = audits[name]
        expected = total if name.startswith("late_") else total - hot - cold
        if (audit["completed"] is not True or not exact(audit, pairs=64, verified_points=expected)
                or not nodes_sum_to(audit["active"], hot) or not nodes_sum_to(audit["directory"], 2 * ids)
                or not nodes_sum_to(audit["page_failures_total"], 0)
                or (soak and (not nodes_sum_to(audit["bounds_failures_total"], 0)
                              or not nodes_sum_to(audit["maintenance_failed"], 0)))):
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
    hot_phase = None if hot_nodes is None else phase_samples(hot_nodes, rounds)
    if soak and hot_phase != (run["hot_memory"]["round_end_mib"], run["hot_memory"]["tail_span_mib"]):
        raise ValueError("hot RSS observations and reported tail disagree")
    return (samples, span), hot_phase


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


def verify_churn_waves(run):
    hot, cold, rounds, probe = (run[k] for k in ("series", "cold_per_period", "rounds", "probe_ids"))
    waves = run["waves"]
    kinds = ["hot", "cold"] * rounds + ["expiry", "late_hot", "late_cold"]
    if [wave["kind"] for wave in waves] != kinds:
        raise ValueError("incomplete schedule")
    # The sample timestamps advance independently of the pacing period.
    hot_step, cold_step = 5, 3 * 3600
    oldest_hot = waves[0]["seconds"]
    oldest_cold = oldest_hot + rounds * (hot_step - cold_step)
    expiry = run["stages"]["expiry"]["expires_unix_s"] - WINDOW
    fresh = hot + cold * rounds + probe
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


def verify_window(p, wave, number, first, size, hot, timed):
    turn, end = p["injected_at_round"], p["expired_at_round"]
    sample, written = p["sample_unix_s"], p["written_unix_s"]
    boundary = (sample + WINDOW + BUCKET - 1) // BUCKET * BUCKET
    if (not exact(p, window=number, first=first, count=size, expected_expires_unix_s=boundary)
            or type(end) is not int or not turn < end <= len(timed) // 2
            or type(sample) is not int or wave["elapsed_s"] != p["wave_elapsed_s"]
            or sample < math.floor(timed[2 * turn - 1]["wall_unix_s"] - 0.0005)
            or not sample <= wave["wall_unix_s"] <= written <= timed[2 * turn]["wall_unix_s"]):
        raise ValueError(f"inconsistent probe write at window {number}")
    pre = p.get("pre_expiry_active_check")
    if (not nodes_sum_to(p["baseline"], hot) or not nodes_sum_to(p["before"], hot + size)
            or not pre or not nodes_sum_to(pre["active"], hot + size)
            or not max(written, boundary - BUCKET) <= pre["read_start_unix_s"]
            or not pre["read_start_unix_s"] <= pre["read_end_unix_s"] < boundary):
        raise ValueError(f"missing or inconsistent pre-expiry observation at window {number}")
    after_start, after_end = p["expired_read_start_unix_s"], p["expired_read_end_unix_s"]
    if (p["expired"] is not True or not nodes_sum_to(p["after"], hot)
            or not boundary <= after_start <= after_end == p["expired_observed_unix_s"]
            or after_start < timed[2 * end - 1]["wall_unix_s"]
            or (2 * end < len(timed) and after_end > timed[2 * end]["wall_unix_s"])
            or p["sample_lived_s"] != round(after_start - sample, 3)
            or p["lived_s"] != round(after_start - written, 3)):
        raise ValueError(f"missing or inconsistent active expiry at window {number}")


def verify_soak_waves(run, timed):
    hot, cold, rounds, size = (run[k] for k in ("series", "cold_per_period", "rounds", "probe_ids"))
    start, gap = run["start_wall_unix_s"], run["cold_gap_s"]
    oldest = start - 3 * 3600 - (rounds - 1) * gap
    probes, waves = run["window_probes"], run["waves"]
    fresh = hot + cold * rounds + len(probes) * size
    batch = run["batch"]
    if type(batch) is not int or batch <= 0:
        raise ValueError("invalid batch size")
    batches = sum((n + batch - 1) // batch for n in (hot, cold))
    if (type(start) is not int or type(gap) is not int or gap <= 0 or size != min(1000, hot, cold)
            or not exact(run, oldest_cold_unix_s=oldest, fresh_total_ids=fresh)
            or len(timed) != 2 * rounds or len(waves) != len(timed) + len(probes) + 2
            or not exact(run["timed_writes"], count=rounds * batches)):
        raise ValueError("incomplete real-time schedule or inconsistent population")

    # Every interleaved probe advances the value sequence, even for fixed IDs.
    def check(index, kind, first, count, seconds):
        wave = waves[index]
        if (wave["kind"] != kind or not exact(wave, first=first, count=count, seconds=seconds,
                                             acknowledged=count, value_base=index * fresh)):
            raise ValueError(f"wrong wave inputs or ACK count at wave {index}")

    previous_hot, expired, launched = start - 1, 0, 0
    for turn in range(1, rounds + 1):
        index = 2 * (turn - 1) + launched
        hot_wave, cold_wave = waves[index:index + 2]
        # Bound max(int(time.time()), previous + 1) using the millisecond wall
        # samples bracketing the write and the microsecond elapsed time.
        lower = start if not index else math.floor(waves[index - 1]["wall_unix_s"] - 0.0005)
        upper = math.floor(hot_wave["wall_unix_s"] - hot_wave["elapsed_s"] + 0.000501)
        seconds = hot_wave["seconds"]
        if (not exact(hot_wave, round_index=turn) or not exact(cold_wave, round_index=turn)
                or not max(previous_hot + 1, lower) <= seconds <= max(previous_hot + 1, upper)):
            raise ValueError(f"wrong real-time round or hot timestamp at round {turn}")
        previous_hot = seconds
        check(index, "hot", 0, hot, seconds)
        check(index + 1, "cold", hot if run["reuse_cold_ids"] else hot + (turn - 1) * cold,
              cold, oldest + (turn - 1) * gap)
        if launched < len(probes) and probes[launched]["injected_at_round"] == turn:
            p = probes[launched]
            if not exact(p, injected_at_round=turn) or turn <= expired:
                raise ValueError("overlapping or misplaced window probes")
            first = run["unique_ids"] - (len(probes) - launched) * size
            launched += 1
            check(index + 2, f"probe_w{launched}", first, size, p["sample_unix_s"])
            verify_window(p, waves[index + 2], launched, first, size, hot, timed)
            expired = p["expired_at_round"]
    if launched != len(probes):
        raise ValueError("incomplete window probe schedule")
    check(len(waves) - 2, "late_hot", 0, hot, oldest - 2)
    check(len(waves) - 1, "late_cold", hot, cold, oldest - 1)


def verify_schedule(run):
    """Recompute the mixed probe's work and shared deadline from a full receipt."""
    if "waves" not in run or "stages" not in run:
        raise ValueError("schedule verification needs the raw churn receipts")
    hot, cold, rounds, probe = (run[k] for k in ("series", "cold_per_period", "rounds", "probe_ids"))
    period = run["period"]
    if (any(type(value) is not int or value <= 0 for value in (hot, cold, rounds, probe))
            or type(period) not in (float, int) or not math.isfinite(period) or period <= 0):
        raise ValueError("invalid population or period")
    timed = [(i, w) for i, w in enumerate(run["waves"]) if w["kind"] in ("hot", "cold")]
    soak = is_soak(run)
    if soak:
        verify_soak_waves(run, [w for _, w in timed])
    else:
        verify_churn_waves(run)
    period_ms = period * 1000
    budget = period_ms * cold / (hot + cold)
    late, cold_ms, epochs = {}, [], []
    for position, (index, wave) in enumerate(timed):
        turn, kind = position // 2, wave["kind"]
        elapsed, start, lag = (wave[k] for k in ("elapsed_s", "start_lag_ms", "lag_ms"))
        if any(type(x) not in (float, int) or not math.isfinite(x) or x < 0
               for x in (elapsed, start, lag)):
            raise ValueError(f"invalid timing at wave {index}")
        allowed = budget if kind == "cold" else period_ms
        if soak:
            due = wave["mono_finish_s"] - elapsed - start / 1000
            epochs.append(due - turn * period - (period_ms - allowed) / 1000)
        calculated = max(0, start + 1000 * elapsed - allowed)
        # Elapsed time is rounded to one microsecond in churn.py.
        if abs(calculated - lag) > 0.001 or wave["missed_deadline"] is not (lag > 0):
            raise ValueError(f"inconsistent deadline at wave {index}")
        if lag:
            late[turn] = max(lag, late.get(turn, 0))
        if kind == "cold":
            cold_ms.append(1000 * elapsed)
    # Monotonic finish and elapsed are each rounded to one microsecond.
    if soak and (not all(map(math.isfinite, epochs)) or round((max(epochs) - min(epochs)) * 1e6, 3) > 2
                 or not exact(run, overdue_rounds=sum(w["missed_deadline"] for _, w in timed))):
        raise ValueError("inconsistent real-time schedule or overdue count")
    if run["within_deadlines"] is not (not late):
        raise ValueError("deadline summary does not match individual waves")
    return dict(late_periods=len(late), max_lag_ms=round(max(late.values(), default=0), 3),
                cold_budget_ms=round(budget, 3),
                cold_p99_ms=round(sorted(cold_ms)[math.ceil(.99 * rounds) - 1], 2))


def compare(fixed, rotating, block, *, require_both_phases=False, check_schedule=False):
    soak = is_soak(fixed)
    if soak != is_soak(rotating):
        raise ValueError("different probe formats")
    if require_both_phases:
        from churn import validate_resource_limits

        validate_resource_limits(fixed)
        validate_resource_limits(rotating)
    for name in SAME + (("num_probes", "cold_gap_s") if soak else ()):
        if fixed[name] != rotating[name]:
            raise ValueError(f"different {name}")
    if fixed.get("dashboard_qps", 0) != rotating.get("dashboard_qps", 0):
        raise ValueError("different dashboard load")
    if not 1 <= block <= fixed["rounds"]:
        raise ValueError("block size must be in 1..rounds")
    if soak and require_both_phases:
        verify_soak_restarts(fixed)
        verify_soak_restarts(rotating)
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
        band = fixed["plateau_mib"]
        if require_both_phases:
            band = min(band, ACCEPTANCE_PLATEAU_MIB)
        both_phases_within_band = max(spans) <= band
    # The diagnostic does not redefine the probe's round-end memory and deadline gates.
    run_gates = all(r["passed"] is True and not r["failure_reasons"] and r["within_deadlines"] is True
                    and r["memory"]["tail_span_mib"] <= r["plateau_mib"] for r in (fixed, rotating))
    if soak:
        run_gates = run_gates and both_phases_within_band and all(
            r["memory"]["plateau"] is True and r["hot_memory"]["plateau"] is True
            and not any(r.get(k) for k in ("error", "stop_error", "missing_metrics", "invalid_metrics"))
            for r in (fixed, rotating))
    passed = run_gates and (not require_both_phases or both_phases_within_band)
    extra = {}
    if check_schedule or soak:
        schedule = dict(fixed=verify_schedule(fixed), rotating=verify_schedule(rotating))
        if check_schedule:
            extra["schedule"] = schedule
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
                        help="require hot and cold spans within the configured band capped at 64 MiB, "
                             "and verify process generations for real-time soaks")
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

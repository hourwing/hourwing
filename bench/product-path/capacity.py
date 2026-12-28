#!/usr/bin/env python3
"""Bounded-client, one-host RF=2 capacity ladder with ledger and resource guards.

The number of metrics grows with total cardinality. One dashboard always scans
one complete 200k-series metric. Every wave refreshes every ID in every metric.

For an existing three-host cluster use --external --help. That live preflight
has its own receipt and does not perform the local restart or judge G7.
"""
import argparse
import hashlib
import importlib.util
import json
import math
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from collections import deque

spec = importlib.util.spec_from_file_location("online", Path(__file__).with_name("online-scale.py"))
online = importlib.util.module_from_spec(spec)
spec.loader.exec_module(online)
mixed = online.mixed
latency = online.latency
mixed.STEP = 5
COHORT = 200_000
MIB = 1 << 20
REQUIRED_METRICS = (
    "hourwing_memory_target_bytes", "hourwing_tablet_maintenance_failed",
    "hourwing_tablet_maintenance_pending_durable_staging_rows",
    "hourwing_identity_heap_buffer_bytes", "hourwing_identity_mapped_bytes",
    "hourwing_identity_touched_bytes", "hourwing_identity_page_failures_total",
    "hourwing_identity_directory_paged_series", "hourwing_identity_allocator_paged_series",
    "hourwing_series_bounds_heap_bytes", "hourwing_series_bounds_failures_total",
)


def result_fields():
    return dict(completed=False, passed=False, failure_reasons=[], within_deadlines=None,
                rss_peaks_mib={}, rss_peak_note=(
                    "Per node and process generation. Running uses guard samples and can miss spikes. "
                    "Lifetime uses ru_maxrss at stop. Node peaks need not coincide. Diagnostic only."))


def check_metrics(report, cluster, snapshots, stage):
    # Use existing scrapes. Defer receipt failure so every scheduled wave still runs.
    if len(cluster.http) != len(snapshots):
        raise ValueError("expected one metrics snapshot per node")
    for node, values in zip(cluster.http, snapshots):
        missing = [key for key in REQUIRED_METRICS if not math.isfinite(values.get(key, math.nan))]
        if missing:
            report.setdefault("missing_metrics", {}).setdefault(stage, {})[str(node)] = missing
        unhealthy = {name: values[name] for name in (
            "hourwing_identity_page_failures_total", "hourwing_series_bounds_failures_total",
            "hourwing_tablet_maintenance_failed") if name not in missing and values[name] != 0}
        target = "hourwing_memory_target_bytes"
        if "node_target_mib" in report and target not in missing and values[target] != report["node_target_mib"] * MIB:
            unhealthy[target] = values[target]
        if unhealthy:
            report.setdefault("invalid_metrics", {}).setdefault(stage, {})[str(node)] = unhealthy


def finish_report(report):
    reasons = report["failure_reasons"]
    if not report["completed"]:
        reasons.append(report.get("error", "incomplete run"))
    if report.get("stop_error"):
        reasons.append("shutdown failed: " + report["stop_error"])
    if report["within_deadlines"] is False or any(w.get("lag_ms") for w in report["waves"]):
        reasons.append("write deadline missed")
    elif report["completed"] and report["within_deadlines"] is not True:
        reasons.append("missing deadline result")
    if report.get("missing_metrics"):
        reasons.append("missing or non-finite required metrics (see missing_metrics)")
    if report.get("invalid_metrics"):
        reasons.append("unexpected memory target or storage failure (see invalid_metrics)")
    report["passed"] = report["completed"] and not reasons


def record_lifetime(report, phase, peaks):
    phase_peaks = report["rss_peaks_mib"].setdefault(phase, {})
    phase_peaks["lifetime"] = {str(node): round(value / MIB, 2) for node, value in peaks.items()}


def rss_trend(ends, cold=None):
    """One sample per cold round or timed capacity wave. No warmup or restart samples."""
    totals = [round(sum(nodes), 1) for nodes in ends]
    tail = totals[-max(1, len(totals) // 2):]
    if any(len(sample) != len(ends[0]) for sample in ends):
        raise ValueError("node count changed during the run")
    nodes = list(zip(*ends))
    tails = [v[-len(tail):] for v in nodes]
    result = dict(round_end_mib=totals, growth_mib=round(totals[-1] - totals[0], 1),
                  node_growth_mib=[round(v[-1] - v[0], 1) for v in nodes],
                  tail_rounds=len(tail), tail_span_mib=round(max(tail) - min(tail), 1),
                  node_tail_span_mib=[round(max(v) - min(v), 1) for v in tails],
                  low_water_8_rounds=[], trend_note=(
                      "Diagnostic RSS at cold round ends, scaled by new logical IDs." if cold is not None else
                      "Diagnostic RSS at timed wave ends, excluding warmup. No new cold IDs."))
    result["trend_note"] += (" Tail slopes use least squares. Minima use complete non-overlapping "
                             "8-round blocks. Neither establishes an absolute memory bound.")
    for i in range(0, len(ends) - 7, 8):
        result["low_water_8_rounds"].append(dict(
            first_round=i + 1, total_mib=min(totals[i:i + 8]),
            node_mib=[min(v[i:i + 8]) for v in nodes]))
    if len(tail) >= 2:
        x = [i - (len(tail) - 1) / 2 for i in range(len(tail))]
        denom = sum(t * t for t in x)

        def slope(values):
            return sum(t * y for t, y in zip(x, values)) / denom

        total, per_node = slope(tail), [slope(v) for v in tails]
        result["tail_slope_mib_per_round"] = round(total, 3)
        result["node_tail_slope_mib_per_round"] = [round(v, 3) for v in per_node]
        if cold:
            result["tail_slope_mib_per_10k_cold_ids"] = round(total * 10_000 / cold, 3)
            result["node_tail_slope_mib_per_10k_cold_ids"] = [round(v * 10_000 / cold, 3) for v in per_node]
    return result


def swap_mib():
    if sys.platform == "darwin":
        line = subprocess.check_output(["sysctl", "vm.swapusage"], text=True)
        return float(re.search(r"used =\s*([0-9.]+)M", line).group(1))
    entries = dict(re.findall(r"^(Swap(?:Total|Free)):\s*(\d+)", Path("/proc/meminfo").read_text(), re.M))
    return (int(entries["SwapTotal"]) - int(entries["SwapFree"])) / 1024


def metric(index):
    return f"bulk_{index:013d}_total" if index else "dashboard_requests_total"


def write(port, prefixes, index, point, due):
    started = time.monotonic()
    payload = point.join(prefixes) + point
    if index:
        # Equal-length names preserve both nested protobuf length prefixes.
        payload = payload.replace(metric(0).encode(), metric(index).encode())
    body = mixed.wire.snappy_literal(payload)
    sent = time.monotonic()
    code, body = latency.post(port, mixed.API + "/write", body, timeout=30)
    if code != 204:
        raise RuntimeError(f"write returned HTTP {code}: {body[:160]!r}")
    finished = time.monotonic()
    return (round(1000 * (finished - due), 2), round(1000 * (started - due), 2),
            round(1000 * (sent - started), 2), round(1000 * (finished - sent), 2))


class Guard:
    def __init__(self, args, cluster, report):
        self.args = args
        self.cluster = cluster
        self.report = report
        self.swap = swap_mib()
        self.last = 0
        self.peak = [0] * 3
        self.phase = "fresh"
        report["swap_start_mib"] = self.swap

    def check(self, force=False):
        now = time.monotonic()
        if not force and now - self.last < 0.75:
            return
        self.last = now
        free = shutil.disk_usage(self.cluster.work).free // MIB
        growth = swap_mib() - self.swap
        if sys.platform == "darwin":
            pressure = int(subprocess.check_output(
                ["sysctl", "-n", "kern.memorystatus_vm_pressure_level"], text=True))
            if pressure > 1:
                raise RuntimeError(f"resource guard: host memory pressure level {pressure}")
        rss = [latency.rss_bytes(proc.pid) for proc in self.cluster.procs.values()]
        if not all(rss):
            raise RuntimeError("cannot measure every storage process")
        rss = [round(value / MIB, 1) for value in rss]
        self.peak = [max(high, current) for high, current in zip(self.peak, rss)]
        self.report["last_rss_mib"] = rss
        self.report["peak_sampled_rss_mib"] = self.peak
        if rss:
            if "rss_node_order" not in self.report:
                self.report["rss_node_order"] = list(map(str, self.cluster.procs))
            peaks = self.report.setdefault("rss_peaks_mib", {}).setdefault(self.phase, {})
            running = peaks.setdefault("running", {})
            for node, value in zip(self.cluster.procs, rss):
                key = str(node)
                running[key] = max(running.get(key, 0), value)
        self.report["max_swap_growth_mib"] = max(self.report.get("max_swap_growth_mib", 0), growth)
        if free < self.args.reserve_disk_mib or growth > self.args.swap_growth_mib or sum(rss) > self.args.rss_mib:
            raise RuntimeError(f"resource guard: {free} MiB disk free, swap delta {growth} MiB, RSS {rss}")


def run(args, cluster, report):
    ports = list(cluster.http.values())
    guard = Guard(args, cluster, report)
    guard.check(True)
    start = int(time.time()) - 3600
    prefixes = ("hourwing_operation_max_seconds", "hourwing_operation_seconds_count",
                "hourwing_operation_seconds_sum", "hourwing_storage_slow_syncs_total",
                "hourwing_storage_wal_late_batches_total",
                "hourwing_storage_compact_staging_rows", "hourwing_storage_l0_parts",
                "hourwing_storage_l1_parts", "hourwing_storage_retry_ledger_",
                "hourwing_identity_", "hourwing_series_bounds_", "hourwing_memory_",
                "hourwing_label_", "hourwing_part_pages_cache_", "hourwing_tablet_maintenance_",
                "hourwing_pagefile_", "hourwing_page_trim_", "hourwing_primary_write_",
                "hourwing_storage_scheduler_")
    def scrape_metrics():
        return [
            {name: value for name, value in latency.metrics(port).items()
             if name.startswith(prefixes) and math.isfinite(value)}
            for port in ports]
    chunks = list(mixed.batches(COHORT, start, args.batch))
    metrics = args.series // COHORT
    width = len(chunks) * metrics
    writes, queries = [], []
    pre_timed_metrics = None
    with ThreadPoolExecutor(args.writers) as workers, ThreadPoolExecutor(4) as readers:
        for wave in range(args.waves + 2):
            point = mixed.sample(wave, start)
            report["in_progress"] = dict(wave=wave, submitted_batches=0)
            if wave == 2:
                pre_timed_metrics = scrape_metrics()
                epoch = time.monotonic()
            begin = time.monotonic() if wave < 2 else epoch + (wave - 2) * 5
            if wave >= 2:
                for tick in range(10):
                    kind = ("single", "instance", "range")[tick % 3]
                    queries.append(readers.submit(mixed.read, ports[tick % 3], COHORT, start,
                                                  wave - 1, kind, begin + tick / 2))
            pending = deque()
            times = []
            for number in range(width):
                if len(pending) == args.writers:
                    times.append(pending.popleft().result())
                guard.check()
                due = time.monotonic() if wave < 2 else begin + number * 5 / width
                if wave < 2 and args.warmup_rate:
                    due = begin + number * args.batch / args.warmup_rate
                mixed.pause(due)
                group, chunk = divmod(number, len(chunks))
                pending.append(workers.submit(write, ports[number % 3], chunks[chunk], group, point, due))
                report["in_progress"]["submitted_batches"] = number + 1
            times.extend(request.result() for request in pending)
            finish = time.monotonic()
            guard.check(True)
            summary = dict(wave=wave, warmup=wave < 2, seconds=round(finish - begin, 3),
                           lag_ms=None if wave < 2 else 1000 * max(0, finish - begin - 5),
                           rss_mib=report["last_rss_mib"], batches=len(times))
            print(summary, flush=True)
            report["waves"].append(summary)
            del report["in_progress"]
            if wave >= 2:
                writes.extend(duration for duration, *_ in times)
                # Retain order so a slow tail request can be traced to its
                # actual scheduling, serialization or HTTP round trip.
                summary["write_batches_ms"] = dict(zip(
                    ("scheduled_to_ack", "dispatch_delay", "encode", "http"),
                    zip(*times)))
        elapsed = max(finish - epoch, args.waves * 5)
        mixed.pause(epoch + args.waves * 5)
    answers = [query.result() for query in queries]
    report["queries"] = len(answers)
    report["query_errors"] = [error for _, _, error in answers if error]
    report["read"] = mixed.percentiles([ms for _, ms, error in answers if not error])
    report["write"] = mixed.percentiles(writes)
    report["ack_samples_s"] = round(args.series * args.waves / elapsed)
    report["within_deadlines"] = not any(w["lag_ms"] for w in report["waves"])
    report["memory"] = rss_trend([w["rss_mib"] for w in report["waves"] if not w["warmup"]])
    report["storage_metrics"] = scrape_metrics()
    if pre_timed_metrics is not None:
        report["timed_metric_deltas"] = [
            {name: round(post[name] - pre.get(name, 0.0), 6)
             for name in post
             if name.split("{", 1)[0].endswith(("_total", "_sum", "_count"))}
            for pre, post in zip(pre_timed_metrics, report["storage_metrics"])]
    check_metrics(report, cluster, report["storage_metrics"], "timed")
    for label in ("live", "restarted"):
        if label == "restarted":
            peaks = cluster.stop()
            record_lifetime(report, "fresh", peaks)
            report["peak_before_restart_mib"] = [round(value / MIB, 2) for value in peaks.values()]
            guard.phase = "restart"
            cluster.launch(False, "restart")
            cluster.wait_ready(timeout_s=150)
        deadline = time.monotonic() + 140
        while True:
            guard.check()
            state = online.status(cluster)
            if online.ready(state, 3):
                break
            if time.monotonic() >= deadline:
                raise RuntimeError("replicas not ready")
            time.sleep(0.5)
        pairs = online.verify_replicas(cluster, state)
        active = [node["active_series"] for node in state["nodes"]]
        if sum(active) != args.series:
            raise RuntimeError(f"wrong active counts: {active}")
        checked = 0
        for group in range(metrics):
            guard.check()
            checked += online.verify_history(ports[group % 3], COHORT, start, args.waves + 2,
                                             metric=metric(group))
        report[label] = dict(active=active, pairs=pairs, verified_points=checked)
        guard.check(True)
        report[label]["rss_mib"] = report["last_rss_mib"]
        print(label, report[label], flush=True)
    if report["query_errors"]:
        raise RuntimeError(f"incorrect query results: {report['query_errors'][:2]}")


def main(argv=None):
    argv = sys.argv[1:] if argv is None else argv
    if any(arg.split("=", 1)[0] in ("--external", "--endpoint") for arg in argv):
        from capacity_external import main as external_main
        return external_main(argv)

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--series", type=int, default=COHORT)
    parser.add_argument("--batch", type=int, default=20_000)
    parser.add_argument("--writers", type=int, default=4)
    parser.add_argument("--warmup-rate", type=int, default=0,
                        help="pace only the two untimed waves in samples/s (0 runs at full speed)")
    parser.add_argument("--waves", type=int, default=2)
    parser.add_argument("--node-target-mib", type=int, default=1024)
    parser.add_argument("--rss-mib", type=int, default=6144)
    parser.add_argument("--swap-growth-mib", type=int, default=512)
    parser.add_argument("--reserve-disk-mib", type=int, default=12288)
    args = parser.parse_args(argv)
    if (args.series <= 0 or args.series % COHORT or args.batch <= 0 or COHORT % args.batch
            or args.waves < 1 or args.writers < 1 or args.warmup_rate < 0):
        parser.error("series must be a multiple of 200000, batch must divide 200000, waves and writers positive")
    report = dict(series=args.series, batch=args.batch, hot_metric=COHORT, writers=args.writers,
                  node_target_mib=args.node_target_mib, period_s=5, waves=[],
                  warmup_rate=args.warmup_rate,
                  rss_limit_mib=args.rss_mib, swap_growth_mib=args.swap_growth_mib,
                  reserve_disk_mib=args.reserve_disk_mib, **result_fields())
    try:
        report["binary_sha256"] = hashlib.sha256(args.binary.read_bytes()).hexdigest()
        run_cluster(args, report)
        report["completed"] = True
    except BaseException as error:
        report["error"] = str(error) or type(error).__name__
        raise
    finally:
        finish_report(report)
        args.out.write_text(json.dumps(report, indent=2) + "\n")
    print("timed", report["ack_samples_s"], report["read"], report["write"], report["within_deadlines"])
    if not report["passed"]:
        raise SystemExit(", ".join(report["failure_reasons"]))


def compute_sharded_quota(series: int, tablets: int = 64, skew_factor: float = 1.15) -> dict:
    """Cluster-wide quota with per-tablet skew headroom under static 64-tablet splitting.

    Hourwing divides `cardinality_quotas` statically across reachable physical tablets.
    At 2,000,000 series across 64 tablets, uniform share is 31,250/tablet while actual
    xxh3 hashing puts ~31,794 on the hottest tablet; applying `skew_factor` (default 1.15)
    keeps quota enforcement enabled with deterministic headroom (35,938/tablet at 2M).
    """
    if series <= 0 or tablets <= 0 or skew_factor < 1.0:
        raise ValueError("series and tablets must be positive and skew_factor >= 1.0")
    effective = max(2_000_000, series)
    per_tablet = math.ceil((effective / tablets) * skew_factor)
    cap = per_tablet * tablets
    return {
        "cap": cap,
        "tablets": tablets,
        "per_tablet": per_tablet,
        "skew_factor": skew_factor,
    }


def run_cluster(args, report):
    with tempfile.TemporaryDirectory(prefix="hw-capacity-") as path:
        root = Path(path)
        tablets = 64
        latency.Cluster.create(root, tablets=tablets, route_key_shared_k={"large": 32})
        manifest = root / "cluster.json"
        config = json.loads(manifest.read_text())
        # Only the test tenant receives an explicit cap. Retain all production defaults.
        quota = compute_sharded_quota(args.series, tablets=tablets)
        cap = quota["cap"]
        limits = {"max_active_series": cap, "new_series_burst": cap,
                  "max_new_series_per_hour": max(2_000_000, cap)}
        config["cardinality_quotas"] = {kind: {"large": limits} for kind in ("scopes", "tenants")}
        report["tenant_cap_per_primary"] = cap
        report["quota_per_tablet"] = quota["per_tablet"]
        manifest.write_text(json.dumps(config))
        cluster = latency.Cluster(root, args.binary.resolve(), 2,
                                  server_args=["--memory-budget-mib", str(args.node_target_mib)])
        failed = True
        try:
            cluster.start(True, "fresh")
            run(args, cluster, report)
            failed = False
        finally:
            phase = "restart" if "peak_before_restart_mib" in report else "fresh"
            try:
                record_lifetime(report, phase, cluster.stop())
            except Exception as error:
                if not failed:
                    raise
                report["stop_error"] = str(error)


if __name__ == "__main__":
    main()

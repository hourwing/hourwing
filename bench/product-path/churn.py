#!/usr/bin/env python3
"""Local RF=2 hot/cold churn, active expiry, restart and raw history benchmark."""

import argparse
import hashlib
import json
import math
import sys
import tempfile
import threading
import time
from collections import defaultdict, deque
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path
from typing import NamedTuple
from urllib.parse import urlencode

import capacity

online, latency, mixed = capacity.online, capacity.latency, capacity.mixed
WINDOW = 2 * 3600
GAP = 3 * 3600
BUCKET = 60
METRIC = capacity.metric(0)
EXPORT_POINTS = 20_000


class Wave(NamedTuple):
    kind: str
    first: int
    count: int
    seconds: int


def churn_waves(series, rounds, anchor, cold=None, reuse_cold_ids=False):
    cold = cold or series
    for generation in range(rounds):
        age = rounds - generation
        yield Wave("hot", 0, series, anchor - age * mixed.STEP)
        first = series if reuse_cold_ids else series + generation * cold
        yield Wave("cold", first, cold, anchor - age * GAP)


def late_waves(series, oldest, cold=None):
    # Older than even the first cold generation. Touch both active and inactive IDs.
    yield Wave("late_hot", 0, series, oldest - 2)
    yield Wave("late_cold", series, cold or series, oldest - 1)


def labels(index, groups, series_per_pod=None):
    row = {"__name__": METRIC, "id": str(index), "instance": str(index % groups),
           "namespace": str(index % 4)}
    if series_per_pod:
        row["pod"] = str(index // series_per_pod)
    return row


def write_batch(port, indices, groups, seconds, base, series_per_pod, scheduled):
    payload = mixed.wire.write_payload(
        (labels(index, groups, series_per_pod), seconds, base + index) for index in indices)
    begin = time.monotonic()
    code, body = latency.post(port, mixed.API + "/write", payload, timeout=30)
    end = time.monotonic()
    if code != 204:
        raise RuntimeError(f"write HTTP {code}: {body[:160]!r}")
    return len(indices), (end - scheduled) * 1000, (end - begin) * 1000


def history_block(index, series, cold):
    return 0 if index < series else 1 + (index - series) // (cold or series)


def verify_group(body, group, groups, series, total, histories, cold=None, series_per_pod=None):
    seen = set()
    points = 0
    for line in body.splitlines():
        row = json.loads(line)
        index = int(row["metric"]["id"])
        if (not 0 <= index < total or index % groups != group or index in seen
                or row["metric"] != labels(index, groups, series_per_pod)):
            raise RuntimeError(f"unexpected labels or duplicate ID {index} in group {group}")
        history = histories.get(history_block(index, series, cold))
        if (not history or row["timestamps"] != [stamp for stamp, _ in history]
                or row["values"] != [base + index for _, base in history]
                or any(type(value) not in (float, int) for value in row["values"])):
            raise RuntimeError(f"wrong raw history for ID {index}: {line[:240]!r}")
        seen.add(index)
        points += len(history)
    expected = len(range(group, total, groups))
    if len(seen) != expected:
        raise RuntimeError(f"group {group}: expected {expected} IDs, found {len(seen)}")
    return points


def verify_history(ports, report):
    # Every write covers a complete ID block, including the short final probe.
    # Keep one history per block and one set of IDs per export partition.
    series, total, groups = report["series"], report["unique_ids"], report["groups"]
    cold = report.get("cold_per_period")
    histories = defaultdict(list)
    blocks = None
    if report.get("reuse_cold_ids"):
        # The cold and expiry blocks must stay disjoint even when both fit
        # in one request or have identical sizes.
        blocks = {"hot": (0, series), "cold": (series, cold),
                  "expiry": (series + cold, report["probe_ids"])}
    for wave in report["waves"]:
        if blocks is not None:
            block = blocks[wave["kind"].removeprefix("late_")]
            if (wave["first"], wave["count"]) != block:
                raise RuntimeError(f"unexpected ID block for {wave['kind']}")
        key = history_block(wave["first"], series, cold)
        histories[key].append((wave["seconds"] * 1000, wave["value_base"]))
    for history in histories.values():
        history.sort()
        if any(a[0] == b[0] for a, b in zip(history, history[1:])):
            raise RuntimeError("duplicate sample timestamp in expected history")
    checked = 0
    for group in range(groups):
        match = f'{METRIC}{{instance="{group}"}}'
        path = mixed.API + "/export?" + urlencode({"match[]": match})
        code, body = latency.get(ports[group % len(ports)], path, timeout=60)
        if code != 200:
            raise RuntimeError(f"export HTTP {code}: {body[:160]!r}")
        checked += verify_group(body, group, groups, series, total, histories, cold,
                                report.get("series_per_pod"))
    if checked != report["acknowledged_points"]:
        raise RuntimeError(f"checked {checked} points, expected {report['acknowledged_points']}")
    return checked


def memory_summary(waves, band, reuse_cold_ids=False):
    cold = [wave for wave in waves if wave["kind"] == "cold"]
    new_ids = None if reuse_cold_ids else cold[0].get("count", 0)
    result = capacity.rss_trend([w["rss_mib"] for w in cold], new_ids)
    # The existing gate is the aggregate cold-end tail span alone.
    result["plateau"] = result["tail_span_mib"] <= band if result["tail_rounds"] >= 4 else None
    return result


@contextmanager
def stage(report, name):
    entry = report["stages"][name] = {"completed": False}
    begin = time.monotonic()
    try:
        yield entry
        entry["completed"] = True
    finally:
        entry["elapsed_s"] = round(time.monotonic() - begin, 4)
        print(name, entry, flush=True)


class Guard(capacity.Guard):
    """Keep sampling during blocking HTTP, readiness, export and expiry waits."""

    def __init__(self, args, cluster, report):
        super().__init__(args, cluster, report)
        self.lock = threading.Lock()
        self.done = threading.Event()
        self.error = None

    def sample(self):
        with self.lock:
            if self.error:
                raise self.error
            if sys.platform.startswith("linux"):
                info = Path("/proc/meminfo").read_text().splitlines()
                available = next(int(line.split()[1]) for line in info if line.startswith("MemAvailable:"))
                if available < 1024 * 1024:
                    raise RuntimeError("resource guard: less than 1 GiB available memory")
            # A pre-launch check has no PIDs. Preserve the previous per-node peaks.
            peak = self.peak
            try:
                self.check(force=True)
            finally:
                if not self.cluster.procs:
                    self.peak = self.report["peak_sampled_rss_mib"] = peak
                # Include a reading that trips the RSS limit in the failure receipt.
                rss = self.report.get("last_rss_mib", [])
                previous = self.report.get("peak_total_mib", 0)
                self.report["peak_total_mib"] = max(previous, round(sum(rss), 1))
            return rss

    def watch(self):
        while not self.done.wait(0.75):
            try:
                self.sample()
            except Exception as error:
                self.error = error
                self.done.set()
                for proc in self.cluster.procs.values():
                    proc.terminate()

    def pause(self, seconds):
        if self.done.wait(max(0, seconds)) and self.error:
            raise self.error

    @contextmanager
    def monitoring(self):
        self.done.clear()
        worker = threading.Thread(target=self.watch)
        worker.start()
        try:
            yield
        finally:
            self.done.set()
            worker.join()
            if self.error:
                raise self.error


def write_wave(args, report, guard, writers, wave, due=None, span=None, deadline=None, timings=None):
    ports = list(guard.cluster.http.values())
    number = len(report["waves"])
    base = number * report["unique_ids"]
    if args.reuse_cold_ids:
        # Match the fresh-ID run's values, including the probe and late writes.
        skipped = (args.rounds - 1) * args.cold_per_period
        base += number * skipped
        if wave.kind == "cold":
            base += (number // 2) * args.cold_per_period
        elif wave.kind == "expiry":
            base += skipped
    entry = dict(wave._asdict(), value_base=base, acknowledged=0)
    report["waves"].append(entry)
    pending = deque()

    def collect():
        count, total_ms, http_ms = pending.popleft().result()
        if timings is not None:
            timings.append((total_ms, http_ms))
        entry["acknowledged"] += count
        report["acknowledged_points"] += count

    begin = time.monotonic()
    end = wave.first + wave.count
    for number, start in enumerate(range(wave.first, end, args.batch)):
        if len(pending) == args.writers:
            collect()
        target = due + (start - wave.first) * (span or args.period) / wave.count if due is not None else begin
        guard.pause(target - time.monotonic())
        indices = range(start, min(start + args.batch, end))
        pending.append(writers.submit(write_batch, ports[number % len(ports)], indices,
                                      report["groups"], wave.seconds, base, args.series_per_pod, target))
    while pending:
        collect()
    finish = time.monotonic()
    entry["elapsed_s"] = round(finish - begin, 6)
    if due is not None:
        lag = finish - (deadline if deadline is not None else due + args.period)
        entry.update(lag_ms=max(0, lag * 1000), missed_deadline=lag > 0,
                     start_lag_ms=max(0, (begin - due) * 1000))
    entry["rss_mib"] = guard.sample()
    if wave.kind == "cold":
        metrics = [latency.metrics(port) for port in guard.cluster.http.values()]
        capacity.check_metrics(report, guard.cluster, metrics, f"cold_{len(report['waves']) // 2}")
        entry["memory_counters"] = {
            name: sum(int(node[name]) for node in metrics)
            for name in ("hourwing_identity_mapped_bytes", "hourwing_identity_heap_buffer_bytes",
                         "hourwing_identity_touched_bytes", "hourwing_identity_released_bytes_total",
                         "hourwing_identity_directory_paged_series",
                         "hourwing_identity_allocator_paged_series",
                         "hourwing_identity_seal_written_bytes_total",
                         "hourwing_identity_seal_replaced_bytes_total",
                         "hourwing_identity_seal_reused_bytes_total",
                         "hourwing_tablet_maintenance_pending_durable_staging_rows",
                         "hourwing_storage_compact_staging_rows",
                         "hourwing_label_cache_eager_charge_bytes", "hourwing_label_cache_hot_charge_bytes",
                         "hourwing_identity_overlay_series", "hourwing_identity_dirty_definitions",
                         "hourwing_series_bounds_packed_bytes", "hourwing_series_bounds_heap_bytes",
                         "hourwing_series_bounds_header_bytes",
                         "hourwing_series_bounds_paged_bytes_total", "hourwing_series_bounds_failures_total",
                         "hourwing_storage_l0_parts", "hourwing_storage_l1_parts",
                         "hourwing_storage_retry_ledger_entries", "hourwing_storage_retry_ledger_charge_bytes",
                         "hourwing_storage_retry_ledger_paged_entries",
                         "hourwing_tablet_maintenance_l0_splits_total",
                         "hourwing_tablet_maintenance_l1_merges_total",
                         "hourwing_tablet_maintenance_checkpoint_rows_total",
                         "hourwing_tablet_maintenance_busy_steps_total",
                         "hourwing_label_index_heap_bytes", "hourwing_label_index_paged_images",
                         "hourwing_part_pages_cache_bytes",
                         "hourwing_query_label_page_probes_total",
                         "hourwing_query_label_page_skipped_total",
                         "hourwing_query_label_page_faults_total",
                         "hourwing_query_candidates_examined_total",
                         "hourwing_query_part_pages_read_total",
                         "hourwing_series_bounds_indexes", "hourwing_series_bounds_unsupported_total",
                         "hourwing_memory_target_bytes", "hourwing_identity_page_failures_total",
                         "hourwing_tablet_maintenance_failed")
            if all(math.isfinite(node.get(name, math.nan)) for node in metrics)
        }
    print(entry, flush=True)


def dashboard_panels(report):
    # Called before the next hot write. Freeze the targets even if reads queue.
    waves = report["waves"]
    hot, cold = waves[-2], waves[1]
    n, groups = report["series"], report["groups"]
    index = (len(waves) // 2 - 1) % n
    # Hot counters start at id and increase by twice the fresh ID space
    # every 5s (also in reuse mode). Until 5m, extrapolation stops at zero
    # for every id since id < half a step's increase. Then the window is full.
    if hot["seconds"] - waves[0]["seconds"] < 300:
        rate = (n * hot["value_base"] + n * (n - 1) // 2) / 300
    else:
        rate = n * waves[2]["value_base"] / mixed.STEP
    return (
        ("hot", f'{METRIC}{{id="{index}"}}', hot["seconds"], labels(index, groups, report.get("series_per_pod")),
         hot["value_base"] + index),
        ("rate", f"sum(rate({METRIC}[5m]))", hot["seconds"], {}, rate),
        ("cold", f'{METRIC}{{id="{n}"}}', cold["seconds"], labels(n, groups, report.get("series_per_pod")),
         cold["value_base"] + n),
    )


def dashboard_read(guard, port, due, kind, expr, stamp, metric, expected):
    error = None
    try:
        guard.pause(due - time.monotonic())
        path = mixed.API + "/query?" + urlencode({"query": expr, "time": stamp})
        code, body = latency.get(port, path, timeout=30)
        if code != 200:
            raise RuntimeError(f"HTTP {code}: {body[:160]!r}")
        reply = json.loads(body)
        data = reply["data"]
        rows = data["result"]
        if (reply["status"] != "success" or data["resultType"] != "vector"
                or not isinstance(rows, list) or len(rows) != 1 or rows[0]["metric"] != metric):
            raise ValueError(f"unexpected vector: {body[:200]!r}")
        pair = rows[0]["value"]
        if (not isinstance(pair, list) or len(pair) != 2 or type(pair[0]) not in (int, float)
                or pair[0] != stamp or not isinstance(pair[1], str)
                or not math.isclose(float(pair[1]), expected, rel_tol=1e-9 if kind == "rate" else 0)):
            raise ValueError(f"expected [{stamp}, {expected}], got {str(pair)[:160]}")
    except Exception as exc:
        error = f"{kind} at {stamp} on {port}: {type(exc).__name__}: {exc}"
    return kind, (time.monotonic() - due) * 1000, error


def timed_churn(args, report, guard, writers):
    if not args.dashboard_qps:
        return write_periods(args, report, guard, writers)

    ports = list(guard.cluster.http.values())
    ticks = mixed.STEP * args.dashboard_qps
    planned = (args.rounds - 2) * ticks
    pending = []

    def schedule(start):
        panels = dashboard_panels(report)
        for tick in range(ticks):
            panel = panels[len(pending) % len(panels)]
            port = ports[(tick + len(report["waves"]) // 2) % len(ports)]
            due = start + tick / args.dashboard_qps
            pending.append(readers.submit(dashboard_read, guard, port, due, *panel))

    with ThreadPoolExecutor(4) as readers:
        try:
            return write_periods(args, report, guard, writers, schedule)
        finally:
            # Drain even after a write failure. Query errors fail the receipt
            # without cutting short the scheduled writes or the four audits.
            times, errors = defaultdict(list), []
            for query in pending:
                kind, ms, error = query.result()
                times[kind].append(ms)
                if error:
                    errors.append(error)
            report["dashboard"] = dict(planned=planned, count=len(pending), errors=errors,
                                       panels={kind: dict(count=len(ms), **mixed.percentiles(ms))
                                               for kind, ms in times.items()})
            if errors or len(pending) != planned:
                report["failure_reasons"].append("failed or missing dashboard queries")


def write_periods(args, report, guard, writers, schedule=None):
    anchor = int(time.time())
    epoch = time.monotonic()
    cold = args.cold_per_period
    periods = args.rounds if cold else 2 * args.rounds
    waves = churn_waves(args.series, args.rounds, anchor, cold, args.reuse_cold_ids)
    timings = []
    for number, wave in enumerate(waves):
        start = epoch + (number // 2 if cold else number) * args.period
        deadline = start + args.period
        if cold:
            split = start + args.period * args.series / (args.series + cold)
            due, end = (start, split) if wave.kind == "hot" else (split, deadline)
        else:
            due, end = start, deadline
        if schedule and wave.kind == "hot" and number >= 4:
            schedule(start)
        guard.pause(due - time.monotonic())
        write_wave(args, report, guard, writers, wave, due, end - due, deadline, timings)
        if schedule and report["waves"][-1]["acknowledged"] != wave.count:
            raise RuntimeError("incomplete wave before dashboard read")
    guard.pause(epoch + periods * args.period - time.monotonic())
    report["ack_samples_s"] = round(report["acknowledged_points"] / (time.monotonic() - epoch), 2)
    report["timed_writes"] = dict(count=len(timings),
                                   scheduled_to_ack=mixed.percentiles([t for t, _ in timings]),
                                   http=mixed.percentiles([t for _, t in timings]))
    report["within_deadlines"] = not any(w["missed_deadline"] for w in report["waves"])
    report["memory"] = memory_summary(report["waves"], args.plateau_mib, args.reuse_cold_ids)
    return anchor - args.rounds * GAP


def active_counts(cluster):
    return [int(latency.metrics(port)["hourwing_active_series"]) for port in cluster.http.values()]


def expiry_probe(args, report, guard, writers, entry):
    # Expiration uses real wall time, not the highest timestamp in the input.
    entry["baseline"] = active_counts(guard.cluster)
    if sum(entry["baseline"]) != args.series:
        raise RuntimeError("expected exactly the hot set before the expiry probe")
    count = report["probe_ids"]
    expires = (int(time.time() + 20) // BUCKET + 1) * BUCKET
    entry["expires_unix_s"] = expires
    wave = Wave("expiry", report["unique_ids"] - count, count, expires - WINDOW)
    write_wave(args, report, guard, writers, wave)
    entry["before"] = active_counts(guard.cluster)
    entry["before_unix_s"] = time.time()
    if sum(entry["before"]) != args.series + count or entry["before_unix_s"] >= expires:
        raise RuntimeError("did not observe the active probe before its expiry")
    guard.pause(expires - time.time())
    deadline = time.monotonic() + 30
    while True:
        entry["after"] = active_counts(guard.cluster)
        if sum(entry["after"]) == args.series:
            entry["after_unix_s"] = time.time()
            if entry["after_unix_s"] < expires:
                raise RuntimeError("probe disappeared before its expiry")
            return
        if time.monotonic() >= deadline:
            raise RuntimeError("active count did not return to the hot set after expiry")
        guard.pause(0.5)


def wait_ready(guard):
    cluster = guard.cluster
    cluster.wait_ready(timeout_s=150)
    deadline = time.monotonic() + 120
    while True:
        data = online.status(cluster)
        if online.ready(data, 3):
            return data
        if time.monotonic() >= deadline:
            raise RuntimeError("replicas not ready")
        guard.pause(0.5)


def audit(report, guard, name):
    cluster = guard.cluster
    with stage(report, name) as entry:
        expected = report["planned_points"]
        if name in ("live", "restarted"):
            expected -= report["series"] + (report.get("cold_per_period") or report["series"])
        if report["acknowledged_points"] != expected:
            raise RuntimeError(f"expected {expected} acknowledged points in {name}")
        entry["pairs"] = online.verify_replicas(cluster, wait_ready(guard))
        ports = list(cluster.http.values())
        metrics = [latency.metrics(port) for port in ports]
        capacity.check_metrics(report, cluster, metrics, name)
        entry["active"] = [int(m["hourwing_active_series"]) for m in metrics]
        entry["directory"] = [int(m["hourwing_series_directory_entries"]) for m in metrics]
        for counter in ("directory_paged_series", "allocator_paged_series",
                        "mapped_bytes", "page_failures_total"):
            if all(math.isfinite(m.get("hourwing_identity_" + counter, math.nan)) for m in metrics):
                entry[counter] = [int(m["hourwing_identity_" + counter]) for m in metrics]
        if any(m.get("hourwing_identity_page_failures_total", 0) for m in metrics):
            raise RuntimeError("identity paging fell back to the in-memory index")
        if (sum(entry["active"]) != report["series"]
                or sum(entry["directory"]) != 2 * report["unique_ids"]
                or any(m["hourwing_tablet_maintenance_failed"] for m in metrics)):
            raise RuntimeError(f"cardinality or maintenance failure in {name}")
        entry["verified_points"] = verify_history(ports, report)
        entry["rss_mib"] = guard.sample()


@contextmanager
def running(report, guard, label):
    cluster = guard.cluster
    with stage(report, label + "_preflight"):
        guard.sample()
    guard.phase = label
    try:
        with stage(report, label + "_launch"):
            cluster.launch(label == "fresh", label)
        with guard.monitoring():
            with stage(report, label + "_ready") as entry:
                wait_ready(guard)
                entry["rss_mib"] = guard.sample()
            yield
    finally:
        failed = sys.exc_info()[0] is not None
        try:
            with stage(report, label + "_stop") as entry:
                # Popen.terminate() polls first. After the guard has sent
                # SIGTERM, a second call can consume the child's wait status
                # and leave wait4 without its peak RSS or exit code.
                peaks = cluster.stop(signalled=guard.error is not None)
                capacity.record_lifetime(report, label, peaks)
                entry["peak_mib"] = [round(value / capacity.MIB, 1) for value in peaks.values()]
        except Exception as error:
            # Cluster.stop can exit early on a failed or already reaped child.
            report["stop_error"] = str(error)
            for proc in cluster.procs.values():
                if proc.poll() is None:
                    proc.kill()
                proc.wait()
            if not failed:
                raise


def run(args, cluster, report):
    guard = Guard(args, cluster, report)
    with ThreadPoolExecutor(args.writers) as writers:
        with running(report, guard, "fresh"):
            with stage(report, "churn"):
                oldest = timed_churn(args, report, guard, writers)
            with stage(report, "expiry") as entry:
                expiry_probe(args, report, guard, writers, entry)
            audit(report, guard, "live")
        with running(report, guard, "restart"):
            audit(report, guard, "restarted")
            with stage(report, "late_writes"):
                for wave in late_waves(args.series, oldest, args.cold_per_period):
                    write_wave(args, report, guard, writers, wave)
            audit(report, guard, "late_live")
        with running(report, guard, "late_restart"):
            audit(report, guard, "late_restarted")


def validate_resource_limits(settings):
    """Check the resource options shared by churn and real-time receipts."""
    positive = (settings["node_target_mib"], settings["rss_mib"], settings["reserve_disk_mib"])
    swap, plateau = settings["swap_growth_mib"], settings["plateau_mib"]
    # JSON inputs must also satisfy the numeric types enforced by argparse.
    if (any(type(value) is not int for value in (*positive, swap))
            or type(plateau) not in (int, float) or min(positive) <= 0
            or swap < 0 or not math.isfinite(plateau) or plateau < 0):
        raise ValueError("node, RSS and disk limits must be positive, swap and plateau limits nonnegative")


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--series", type=int, default=100_000, help="hot IDs and default cold wave size")
    parser.add_argument("--cold-per-period", type=int,
                        help="include this many historical samples in each hot scrape instead of alternating")
    parser.add_argument("--reuse-cold-ids", action="store_true",
                        help="reuse one fixed cold cohort across periods (requires --cold-per-period)")
    parser.add_argument("--dashboard-qps", type=int, default=0,
                        help="total hot/rate/cold queries per second after two warmup rounds (0..20, default off)")
    parser.add_argument("--rounds", type=int, default=8, help="pairs of hot and cold waves")
    parser.add_argument("--period", type=float, default=5,
                        help="seconds per wave, shared by both waves with --cold-per-period")
    parser.add_argument("--batch", type=int, default=10_000)
    parser.add_argument("--series-per-pod", type=int,
                        help="add a pod label shared by this many consecutive IDs before routing")
    parser.add_argument("--writers", type=int, default=2)
    parser.add_argument("--plateau-mib", type=float, default=64, help="aggregate tail RSS span limit")
    parser.add_argument("--node-target-mib", type=int, default=1024)
    parser.add_argument("--rss-mib", type=int, default=4096)
    parser.add_argument("--reserve-disk-mib", type=int, default=12288)
    parser.add_argument("--swap-growth-mib", type=int, default=128)
    args = parser.parse_args(argv)
    if args.series_per_pod is not None and args.series_per_pod < 1:
        parser.error("--series-per-pod must be positive")
    if not 1 <= args.batch <= 20_000 or not 1 <= args.writers <= 8:
        parser.error("batch must be 1..20000 and writers 1..8")
    if args.cold_per_period is not None and not 1 <= args.cold_per_period <= args.series:
        parser.error("cold-per-period must be between one and the hot set size")
    if args.reuse_cold_ids and args.cold_per_period is None:
        parser.error("--reuse-cold-ids requires --cold-per-period")
    if args.dashboard_qps and (not 1 <= args.dashboard_qps <= 20 or not args.cold_per_period
                               or args.period != mixed.STEP or args.rounds < 3):
        parser.error("--dashboard-qps needs 1..20, --cold-per-period, --period 5 and at least 3 rounds")
    periods = 1 if args.cold_per_period else 2
    if (args.series < 1 or not 1 <= args.rounds <= 256 or not math.isfinite(args.period)
            or args.period <= 0 or periods * args.period * args.rounds + args.rounds * mixed.STEP >= WINDOW):
        parser.error("use positive series and period, 1..256 rounds and keep hot samples within two hours")
    try:
        validate_resource_limits(vars(args))
    except ValueError as exc:
        parser.error(str(exc))
    return args


def export_groups(args, points, fresh_total, probe):
    # The final ledger is a sum of ID prefixes. Every ID has one point,
    # hot and first-cold IDs get a late point, and the repeated IDs have
    # rounds - 1 more points. Group zero is largest for every prefix.
    pair = args.series + (args.cold_per_period or args.series)

    def largest_group(groups):
        def size(ids):
            return len(range(0, ids, groups))

        largest = size(fresh_total) + size(pair) + (args.rounds - 1) * size(args.series)
        if args.cold_per_period:
            # Use the same instance labels in the paired runs.
            largest = max(largest, size(pair + probe) + args.rounds * size(pair))
        return largest

    low, high = (points + EXPORT_POINTS - 1) // EXPORT_POINTS, fresh_total
    if largest_group(low) <= EXPORT_POINTS:
        return low
    while low < high:
        groups = (low + high) // 2
        if largest_group(groups) > EXPORT_POINTS:
            low = groups + 1
        else:
            high = groups
    return low


def new_report(args):
    cold = args.cold_per_period or args.series
    probe = min(1000, args.series, cold)
    fresh_total = args.series + args.rounds * cold + probe
    total = args.series + cold + probe if args.reuse_cold_ids else fresh_total
    points = (args.rounds + 1) * (args.series + cold) + probe
    if fresh_total * (2 * args.rounds + 3) > 2**53:
        raise ValueError("sample values would exceed exact float64 integers")
    groups = export_groups(args, points, fresh_total, probe)
    settings = {k: v for k, v in vars(args).items() if k not in ("binary", "out")}
    if not args.dashboard_qps:
        settings.pop("dashboard_qps")
    if args.series_per_pod is None:
        settings.pop("series_per_pod")
    return dict(**settings, probe_ids=probe, unique_ids=total, planned_points=points,
                groups=groups, tenant_cap_per_primary=max(2_000_000, fresh_total),
                acknowledged_points=0, stages={}, waves=[], memory=None, **capacity.result_fields())


def local_cluster(root, args, report):
    latency.Cluster.create(root, tablets=64, route_key_shared_k={"large": 32})
    path = root / "cluster.json"
    config = json.loads(path.read_text())
    cap = report["tenant_cap_per_primary"]
    limits = {"max_active_series": cap, "new_series_burst": cap, "max_new_series_per_hour": cap}
    config["cardinality_quotas"] = {kind: {"large": limits} for kind in ("scopes", "tenants")}
    path.write_text(json.dumps(config))
    return latency.Cluster(root, args.binary.resolve(), 2,
                           server_args=["--memory-budget-mib", str(args.node_target_mib)])


def main(argv=None):
    args = parse_args(argv)
    report = new_report(args)
    with args.out.open("x") as output:
        try:
            digest = hashlib.sha256()
            with args.binary.open("rb") as binary:
                for chunk in iter(lambda: binary.read(capacity.MIB), b""):
                    digest.update(chunk)
            report["binary_sha256"] = digest.hexdigest()
            with tempfile.TemporaryDirectory(prefix="hw-churn-") as path:
                cluster = local_cluster(Path(path), args, report)
                run(args, cluster, report)
            plateau = report["memory"]["plateau"]
            if plateau is not True:
                report["failure_reasons"].append(
                    "too few rounds to assess RSS" if plateau is None else "RSS tail band exceeded")
            report["completed"] = True
        except BaseException as error:
            report["error"] = f"{type(error).__name__}: {error}"
            raise
        finally:
            capacity.finish_report(report)
            json.dump(report, output, indent=2)
            output.write("\n")
    print("within_deadlines", report["within_deadlines"], "memory", report["memory"])
    if not report["passed"]:
        raise SystemExit(", ".join(report["failure_reasons"]))


if __name__ == "__main__":
    main()

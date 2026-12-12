#!/usr/bin/env python3
"""Bounded-client, one-host RF=2 capacity ladder with ledger and resource guards.

The number of metrics grows with total cardinality. One dashboard always scans
one complete 200k-series metric. Every wave refreshes every ID in every metric.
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


def swap_mib():
    if sys.platform == "darwin":
        line = subprocess.check_output(["sysctl", "vm.swapusage"], text=True)
        return float(re.search(r"used =\s*([0-9.]+)M", line).group(1))
    entries = dict(re.findall(r"^(Swap(?:Total|Free)):\s*(\d+)", Path("/proc/meminfo").read_text(), re.M))
    return (int(entries["SwapTotal"]) - int(entries["SwapFree"])) / 1024


def metric(index):
    return f"bulk_{index:013d}_total" if index else "dashboard_requests_total"


def write(port, prefixes, index, point, due):
    payload = point.join(prefixes) + point
    if index:
        # Equal-length names preserve both nested protobuf length prefixes.
        payload = payload.replace(metric(0).encode(), metric(index).encode())
    code, body = latency.post(port, mixed.API + "/write", mixed.wire.snappy_literal(payload), timeout=30)
    if code != 204:
        raise RuntimeError(f"write returned HTTP {code}: {body[:160]!r}")
    return round(1000 * (time.monotonic() - due), 2)


class Guard:
    def __init__(self, args, cluster, report):
        self.args = args
        self.cluster = cluster
        self.report = report
        self.swap = swap_mib()
        self.last = 0
        self.peak = [0] * 3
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
        self.report["max_swap_growth_mib"] = max(self.report.get("max_swap_growth_mib", 0), growth)
        if free < self.args.reserve_disk_mib or growth > self.args.swap_growth_mib or sum(rss) > self.args.rss_mib:
            raise RuntimeError(f"resource guard: {free} MiB disk free, swap delta {growth} MiB, RSS {rss}")


def run(args, cluster, report):
    ports = list(cluster.http.values())
    guard = Guard(args, cluster, report)
    guard.check(True)
    start = int(time.time()) - 3600
    chunks = list(mixed.batches(COHORT, start, args.batch))
    metrics = args.series // COHORT
    width = len(chunks) * metrics
    writes, queries = [], []
    with ThreadPoolExecutor(args.writers) as workers, ThreadPoolExecutor(4) as readers:
        for wave in range(args.waves + 2):
            point = mixed.sample(wave, start)
            report["in_progress"] = dict(wave=wave, submitted_batches=0)
            if wave == 2:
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
                           lag_ms=None if wave < 2 else round(1000 * max(0, finish - begin - 5), 2),
                           rss_mib=report["last_rss_mib"], batches=len(times))
            print(summary, flush=True)
            report["waves"].append(summary)
            del report["in_progress"]
            if wave >= 2:
                writes.extend(times)
        elapsed = max(finish - epoch, args.waves * 5)
        mixed.pause(epoch + args.waves * 5)
    answers = [query.result() for query in queries]
    report["queries"] = len(answers)
    report["query_errors"] = [error for _, _, error in answers if error]
    report["read"] = mixed.percentiles([ms for _, ms, error in answers if not error])
    report["write"] = mixed.percentiles(writes)
    report["ack_samples_s"] = round(args.series * args.waves / elapsed)
    report["within_deadlines"] = not any(w["lag_ms"] for w in report["waves"])
    report["storage_metrics"] = [
        {name: value for name, value in latency.metrics(port).items()
         if name.startswith(("hourwing_operation_max_seconds", "hourwing_storage_slow_syncs_total",
                             "hourwing_identity_", "hourwing_memory_query_"))}
        for port in ports]
    for label in ("live", "restarted"):
        if label == "restarted":
            report["peak_before_restart_mib"] = [round(value / MIB, 2) for value in cluster.stop().values()]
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


def main():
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
    args = parser.parse_args()
    if (args.series <= 0 or args.series % COHORT or args.batch <= 0 or COHORT % args.batch
            or args.waves < 1 or args.writers < 1 or args.warmup_rate < 0):
        parser.error("series must be a multiple of 200000, batch must divide 200000, waves and writers positive")
    report = dict(series=args.series, batch=args.batch, hot_metric=COHORT, writers=args.writers,
                  node_target_mib=args.node_target_mib, period_s=5, waves=[], completed=False,
                  warmup_rate=args.warmup_rate,
                  rss_limit_mib=args.rss_mib, swap_growth_mib=args.swap_growth_mib,
                  reserve_disk_mib=args.reserve_disk_mib,
                  binary_sha256=hashlib.sha256(args.binary.read_bytes()).hexdigest())
    with tempfile.TemporaryDirectory(prefix="hw-capacity-") as path:
        root = Path(path)
        latency.Cluster.create(root, tablets=64, route_key_shared_k={"large": 32})
        manifest = root / "cluster.json"
        config = json.loads(manifest.read_text())
        # Only the test tenant receives an explicit cap. Retain all production defaults.
        cap = max(2_000_000, math.ceil(args.series * 0.60))
        limits = {"max_active_series": cap, "new_series_burst": cap,
                  "max_new_series_per_hour": max(2_000_000, cap)}
        config["cardinality_quotas"] = {kind: {"large": limits} for kind in ("scopes", "tenants")}
        report["tenant_cap_per_primary"] = cap
        manifest.write_text(json.dumps(config))
        cluster = latency.Cluster(root, args.binary.resolve(), 2,
                                  server_args=["--memory-budget-mib", str(args.node_target_mib)])
        try:
            cluster.start(True, "fresh")
            run(args, cluster, report)
            report["completed"] = True
        except Exception as error:
            report["error"] = str(error)
            raise
        finally:
            try:
                cluster.stop()
            finally:
                args.out.write_text(json.dumps(report, indent=2) + "\n")
    print("timed", report["ack_samples_s"], report["read"], report["write"], report["within_deadlines"])


if __name__ == "__main__":
    main()

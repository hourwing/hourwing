#!/usr/bin/env python3
"""Compare hot and historical requests under different local cache and admission targets."""

import argparse
import hashlib
import importlib.util
import json
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

spec = importlib.util.spec_from_file_location("online", Path(__file__).with_name("online-scale.py"))
online = importlib.util.module_from_spec(spec)
spec.loader.exec_module(online)
mixed = online.mixed
latency = online.latency

AGE = 3 * 3600
PERIOD = mixed.STEP = 5
PANELS = ("single", "instance", "range") * 3 + ("archive",)


def snapshot(cluster, active, series):
    samples = [latency.metrics(port) for port in cluster.http.values()]
    keys = ("memory_capacity_bytes", "memory_capacity_detected", "memory_percent",
            "memory_target_bytes", "memory_http_query_slots", "memory_http_read_slots",
            "memory_primary_write_credits_bytes", "memory_http_write_credits_bytes",
            "series_directory_entries", "active_series", "label_index_heap_bytes",
            "label_cache_budget_bytes", "label_cache_eager_charge_bytes",
            "label_cache_hot_charge_bytes", "label_cache_demotions_total",
            "label_cache_hits_total", "label_cache_misses_total", "label_cache_evictions_total",
            "label_cache_scans_total", "part_pages_cache_budget_bytes", "part_pages_cache_bytes",
            "tablet_maintenance_pending_durable_staging_rows", "tablet_maintenance_failed")
    result = {key: [int(node["hourwing_" + key]) for node in samples] for key in keys}
    for index in range(len(samples)):
        def get(key):
            return result[key][index]
        if (get("label_cache_hot_charge_bytes") + get("label_cache_eager_charge_bytes")
                > get("label_cache_budget_bytes") or get("part_pages_cache_bytes")
                > get("part_pages_cache_budget_bytes") or get("tablet_maintenance_failed")):
            raise RuntimeError(f"cache or maintenance failure {result}")
    if (sum(result["series_directory_entries"]) != series * 2
            or sum(result["active_series"]) != active):
        raise RuntimeError(f"wrong cardinality {result}")
    return result


def verify(cluster, series, active, start, waves, rotate, *, reopened=False):
    points = online.verify_history(cluster.http[3], series, start, waves,
                                   archive_from=active, archive_age=AGE, rotate=rotate)
    data = online.status(cluster)
    started = time.monotonic()
    while reopened and not online.ready(data, 3) and time.monotonic() - started < 60:
        time.sleep(0.25)
        data = online.status(cluster)
    if not online.ready(data, 3):
        raise RuntimeError(f"cluster lacks full coverage: {data['raft']}")
    identities = active + (series - active) * waves if rotate else series
    return {"points": points, "coverage_wait_s": round(time.monotonic() - started, 3),
            "pairs": online.verify_replicas(cluster, data),
            "metrics": snapshot(cluster, active, identities)}


def run(root, args, target, cap):
    root.mkdir()
    latency.Cluster.create(root, tablets=64, route_key_shared_k={"large": 32})
    options = ["--memory-budget-mib", str(target)]
    if cap is not None:
        options.extend(("--label-cache-mib", str(cap)))
    cluster = latency.Cluster(root, args.binary.resolve(), 2, server_args=options)
    start = int(time.time()) - (args.waves + 3) * PERIOD
    active = args.series * 9 // 10
    batch = args.series // 10
    chunks = list(mixed.batches(args.series, start, batch))
    if args.rotate_archive:
        chunks.extend(mixed.batches(batch * (args.waves + 1), start, batch, first_id=args.series))
    initial = args.series + (batch if args.rotate_archive else 0)
    final = initial + (batch * args.waves if args.rotate_archive else 0)
    writes, queries, late = [], [], []
    ports = list(cluster.http.values())

    def write(wave, tick, due):
        point = mixed.sample(wave, start - (AGE if tick == 9 else 0))
        chunk = tick + wave if tick == 9 and args.rotate_archive else tick
        return mixed.write(ports[(tick + wave) % 3], chunks[chunk], point, due)

    try:
        cluster.start(True, "initial")
        for wave in (0, 1):
            for tick in range(10):
                write(wave, tick, time.monotonic())
        before = snapshot(cluster, active, initial)
        if any(n != target << 20 for n in before["memory_target_bytes"]):
            raise RuntimeError("requested target exceeds detected percentage share")
        with ThreadPoolExecutor(8) as writers, ThreadPoolExecutor(8) as readers:
            epoch = time.monotonic()
            for offset in range(args.waves):
                begin = epoch + offset * PERIOD
                pending = []
                for tick, panel in enumerate(PANELS):
                    due = begin + PERIOD * tick / 10
                    mixed.pause(due)
                    pending.append(writers.submit(write, offset + 2, tick, due))
                    old = panel == "archive"
                    kind = ("single" if args.rotate_archive else "instance") if old else panel
                    query = readers.submit(mixed.read, ports[(offset + tick + 1) % 3],
                                           batch if old else active, start - (AGE if old else 0),
                                           offset + 1, kind, due, single_id=active + (offset + 1) * batch if old else 0)
                    queries.append((panel, query))
                writes.extend(job.result() for job in pending)
                late.append(round(1000 * max(0, time.monotonic() - begin - PERIOD), 2))
            mixed.pause(epoch + args.waves * PERIOD)
        results = [(kind, job.result()) for kind, job in queries]
        for kind, (_, _, error) in results:
            if error:
                raise RuntimeError(f"{kind}: {error}")
        report = {"target_mib": target, "label_cap_mib": cap, "before": before, "lag_ms": late,
                  "write": mixed.percentiles(writes), "write_count": len(writes),
                  "read": mixed.percentiles([item[1] for _, item in results]),
                  "read_count": len(results),
                  "panels": {kind: mixed.percentiles([item[1] for name, item in results if kind == name])
                             for kind in sorted(set(PANELS))},
                  "request_errors": 0, "after": snapshot(cluster, active, final)}
        audit = (cluster, args.series, active, start, args.waves + 2, args.rotate_archive)
        report["verified"] = verify(*audit)
        report["peak_rss_bytes"] = cluster.stop()
        cluster.start(False, "reopen")
        report["reopened"] = verify(*audit, reopened=True)
        return report
    finally:
        if cluster.procs:
            cluster.stop()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--series", type=int, default=200000)
    parser.add_argument("--waves", type=int, default=10)
    parser.add_argument("--rotate-archive", action="store_true",
                        help="use fresh identities for every historical batch and query one old ID")
    parser.add_argument("--targets", nargs="+", default=["512", "256:4", "256:0"],
                        help="one or more process budgets in MiB, optionally followed by :label_cap_MiB")
    args = parser.parse_args()
    if args.series <= 0 or args.series % 200 or not 1 <= args.waves <= 600:
        parser.error("series must be a positive multiple of 200 and waves in 1..600")
    runs = []
    receipt = {"binary_sha256": hashlib.sha256(args.binary.read_bytes()).hexdigest(),
               "series": args.series, "waves": args.waves, "period_s": PERIOD,
               "archived_share": 0.1, "age_s": AGE, "rotate_archive": args.rotate_archive, "runs": runs}
    with tempfile.TemporaryDirectory(prefix="memory-tiers-") as temp:
        for ordinal, setting in enumerate(args.targets):
            target, separator, cap = setting.partition(":")
            report = run(Path(temp) / str(ordinal), args, int(target), int(cap) if separator else None)
            runs.append(report)
            args.out.write_text(json.dumps(receipt, indent=2) + "\n")
            print({key: report[key] for key in ("target_mib", "lag_ms", "write", "read", "panels")})
    if any(any(report["lag_ms"]) for report in runs):
        raise SystemExit("late writes, see receipt")


if __name__ == "__main__":
    main()

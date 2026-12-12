#!/usr/bin/env python3
"""Run one hot counter through a fresh, fixed-size RF=2 cluster while refreshing dashboards."""

import argparse
import importlib.util
import json
import math
import struct
import tempfile
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.parse import urlencode

import wire

spec = importlib.util.spec_from_file_location("latency", Path(__file__).with_name("query-latency.py"))
latency = importlib.util.module_from_spec(spec)
spec.loader.exec_module(latency)

API = "/r/large/api/v1"
GROUPS = 20
STEP = 15


def sample(wave, start):
    return wire.field(2, b"\x09" + struct.pack("<d", wave * STEP)
                      + b"\x10" + wire.varint((start + wave * STEP) * 1000))


def batches(series, start, batch, *, first_id=0):
    """Pre-encode static label bytes. Only the sample at the end of each series changes."""
    size = len(sample(0, start))
    for base in range(first_id, first_id + series, batch):
        prefixes = []
        for index in range(base, base + batch):
            labels = (("__name__", "dashboard_requests_total"), ("id", str(index)),
                      ("instance", str(index % GROUPS)), ("namespace", str(index % 4)))
            encoded = b"".join(wire.field(1, wire.field(1, key.encode()) +
                                         wire.field(2, value.encode())) for key, value in labels)
            prefixes.append(b"\x0a" + wire.varint(len(encoded) + size) + encoded)
        yield prefixes


def pause(deadline):
    time.sleep(max(0, deadline - time.monotonic()))


def write(port, prefixes, point, due):
    body = wire.snappy_literal(point.join(prefixes) + point)
    code, reply = latency.post(port, API + "/write", body, timeout=30)
    if code != 204:
        raise RuntimeError(f"write HTTP {code}: {reply[:240]!r}")
    return (time.monotonic() - due) * 1000


def read(port, series, start, wave, kind, due, *, single_id=0):
    pause(due)
    timestamp = start + wave * STEP
    path = "/query"
    if kind == "single":
        expr = f'dashboard_requests_total{{id="{single_id}"}}'
        expected = {str(single_id): wave * STEP}
        key = "id"
    elif kind == "range":
        expr = "sum(rate(dashboard_requests_total[5m]))"
        path = "/query_range"
        first = max(0, wave - 5)
    else:
        key = kind
        expr = f"sum by ({key}) (rate(dashboard_requests_total[5m]))"
        groups = GROUPS if kind == "instance" else 4
        # The counter starts at zero, so rate cannot extrapolate before the first scrape.
        expected = {str(group): series / groups * min(wave * STEP / 300, 1)
                    for group in range(groups)}
    try:
        params = {"query": expr, "time": timestamp}
        if kind == "range":
            params = {"query": expr, "start": start + first * STEP, "end": timestamp, "step": STEP}
        code, body = latency.get(port, API + path + "?" + urlencode(params), timeout=30)
        if code != 200:
            return kind, None, f"HTTP {code} {body[:160]!r}"
        data = json.loads(body)["data"]
        result = data["result"]
        if kind == "range":
            indices = range(max(1, first), wave + 1)
            valid = (data["resultType"] == "matrix" and len(result) == 1 and result[0]["metric"] == {}
                     and len(result[0]["values"]) == len(indices)
                     and all(pair[0] == start + index * STEP and math.isclose(
                         float(pair[1]), series * min(index * STEP / 300, 1), rel_tol=1e-8)
                             for index, pair in zip(indices, result[0]["values"])))
            if not valid:
                return kind, None, f"incorrect range at wave {wave}: {body[:160]!r}"
        elif (data["resultType"] != "vector" or len(result) != len(expected)
                or {row["metric"][key] for row in result} != expected.keys()
                or any(row["value"][0] != timestamp or not math.isclose(
                    float(row["value"][1]), expected[row["metric"][key]], rel_tol=1e-8)
                       for row in result)):
            return kind, None, f"incorrect result at wave {wave}: {body[:160]!r}"
        return kind, (time.monotonic() - due) * 1000, None
    except (OSError, ValueError, KeyError, TypeError) as error:
        return kind, None, str(error)


def percentiles(values):
    ordered = sorted(values)
    return {f"p{pct}_ms": round(ordered[math.ceil(len(ordered) * pct / 100) - 1], 2)
            for pct in (50, 99)} if ordered else {}


def telemetry(ports):
    metrics = [latency.metrics(port) for port in ports]
    return {"hourwing_series_directory_entries": [
        int(node.get("hourwing_series_directory_entries", node["hourwing_label_index_series"]))
        for node in metrics]} | {key: [int(node[key]) for node in metrics] for key in (
        "hourwing_active_series", "hourwing_primary_write_queue_bytes", "hourwing_label_index_series",
        "hourwing_tablet_maintenance_checkpoint_rows_total", "hourwing_primary_write_replica_calls_total",
        "hourwing_tablet_maintenance_pending_durable_staging_rows",
        "hourwing_tablet_maintenance_closed_wal_segments", "hourwing_tablet_maintenance_failed"
    )} | {key: [int(node.get(key, 0)) for node in metrics] for key in (
        "hourwing_storage_rate_queries_total", "hourwing_tablet_maintenance_steps_total",
        "hourwing_tablet_maintenance_busy_steps_total",
        "hourwing_tablet_maintenance_expansion_deferrals_total")}


def run(cluster, args):
    ports = list(cluster.http.values())
    panels = ("single", "instance", "namespace") + (("range",) if args.range_panel else ())
    start = int(time.time()) - STEP * (args.waves + 1)
    chunks = list(batches(args.series, start, args.batch))
    write_ms, reads, snapshots, late_ms = [], [], [], []
    with (ThreadPoolExecutor(12) as writers, ThreadPoolExecutor(8) as readers):
        for wave in (0, 1):
            requests = [writers.submit(write, ports[index % len(ports)], chunk, sample(wave, start),
                                       time.monotonic()) for index, chunk in enumerate(chunks)]
            for request in requests:
                request.result()
        snapshots.append(telemetry(ports))
        epoch = time.monotonic()
        for index in range(args.waves):
            begin = epoch + index * args.period
            point = sample(index + 2, start)
            requests = []
            # Deadlines remain anchored to the first wave, including any client queueing.
            for tick in range(len(chunks)):
                due = begin + tick * args.period / len(chunks)
                pause(due)
                requests.append(writers.submit(write, ports[tick % len(ports)], chunks[tick], point, due))
                while len(reads) * len(chunks) < (index * len(chunks) + tick + 1) * args.period * args.qps:
                    number = len(reads)
                    scheduled = epoch + number / args.qps
                    kind = panels[number % len(panels)]
                    port = ports[(number // len(panels) + number % len(panels)) % len(ports)]
                    reads.append(readers.submit(read, port, args.series, start, index + 1, kind, scheduled))
            write_ms.extend(request.result() for request in requests)
            finished = time.monotonic()
            late_ms.append(round(max(0, finished - begin - args.period) * 1000, 2))
            snapshots.append(telemetry(ports))
        elapsed = max(finished - epoch, args.waves * args.period)
        pause(epoch + args.waves * args.period)
    answers = [future.result() for future in reads]
    expected_rows = 2 * args.series * (args.waves + 2)
    checkpointed = "hourwing_tablet_maintenance_checkpoint_rows_total"
    pending = "hourwing_tablet_maintenance_pending_durable_staging_rows"
    drain_started = time.monotonic()
    while True:
        last = telemetry(ports)
        drained = sum(last[checkpointed]) == expected_rows and sum(last[pending]) == 0
        if drained or time.monotonic() - drain_started > 60:
            break
        time.sleep(0.5)
    drain_s = round(time.monotonic() - drain_started, 2)
    final = [read(port, args.series, start, args.waves + 1, "instance", time.monotonic())
             for port in ports]
    snapshots.append(telemetry(ports))
    report = {"nodes": len(ports), "series": args.series, "waves": args.waves, "period_s": args.period,
              "batch": args.batch, "drain_s": drain_s, "drained": drained, "expected_rows": expected_rows,
              "target_samples_s": args.series / args.period, "target_qps": args.qps,
              "acked_samples_s": round(args.waves * args.series / elapsed),
              "write_batches": len(write_ms), "write": percentiles(write_ms),
              "wave_late_ms": late_ms, "telemetry": snapshots}
    for kind in panels:
        times = [ms for name, ms, error in answers if name == kind and error is None]
        failures = Counter(error for name, _, error in answers if name == kind and error is not None)
        report[kind] = {"ok": len(times), **percentiles(times), "errors": dict(failures)}
    report["final_errors"] = [error for _, _, error in final if error is not None]
    active = snapshots[-1]["hourwing_active_series"]
    report["max_imbalance_pct"] = round(max(abs(count * len(ports) / args.series - 1)
                                           for count in active) * 100, 2)
    report["passed"] = (drained and not any(late_ms) and sum(active) == args.series
                        and sum(snapshots[-1]["hourwing_series_directory_entries"]) == 2 * args.series
                        and all(ms is not None and ms < args.period * 1000 for _, ms, _ in answers)
                        and report["max_imbalance_pct"] <= 10 and not report["final_errors"]
                        and all(error is None for _, _, error in answers)
                        and not any(any(row["hourwing_tablet_maintenance_failed"]) for row in snapshots))
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("--nodes", type=int, choices=range(3, 7), required=True)
    parser.add_argument("--series", type=int, default=200_000)
    parser.add_argument("--batch", type=int, default=2000)
    parser.add_argument("--waves", type=int, default=6)
    parser.add_argument("--period", type=int, default=15)
    parser.add_argument("--qps", type=int, default=2)
    parser.add_argument("--range-panel", action="store_true", help="include a rolling rate graph")
    args = parser.parse_args()
    if (args.batch < 1 or args.series < args.batch or args.series % args.batch or args.series % GROUPS
            or min(args.period, args.qps, args.waves) < 1
            or args.period * args.qps * args.waves < 3 + int(args.range_panel)):
        parser.error("series must be divisible by the batch and 20, schedule at least one read per panel")
    with tempfile.TemporaryDirectory(prefix="mixed-scale-") as directory:
        root = Path(directory)
        latency.Cluster.create(root, node_count=args.nodes, tablets=64, route_key_shared_k={"large": 32})
        cluster = latency.Cluster(root, args.binary.resolve(), 2)
        try:
            cluster.launch(True, "mixed")
            cluster.wait_ready(timeout_s=45, poll_s=0.1)
            report = run(cluster, args)
        finally:
            peaks = cluster.stop()
        report["peak_rss_bytes"] = peaks
        print(json.dumps(report))
        return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())

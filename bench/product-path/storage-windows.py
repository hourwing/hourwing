#!/usr/bin/env python3
"""Measure peer read bodies and verify shifted windows on a fresh local RF=2 cluster."""

import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import math
from pathlib import Path
import runpy
import statistics
import tempfile
import time
from urllib.parse import urlencode

import psutil

from wire import write_payload

rf = runpy.run_path(str(Path(__file__).with_name("replicated-history.py")))
guard, call, latency = rf["guard"], rf["call"], rf["latency"]
ROUTE = "/r/acme:checkout/api/v1/"
FILTER = 'probe_gauge{env="prod",host=~"h[0-7]",missing!="skip"}'
STEP = 10
WINDOW = 6
NAMED = ("cloud", "host", "device")
TOTAL = "hourwing_storage_window_queries_total"


def labels(i):
    return dict(
        __name__="probe_gauge",
        cloud=str(i % 2),
        host=f"h{i // 2 % 8}",
        device=f"d{i // 16 % 4}",
        id=str(i),
        env="prod" if i // 64 % 5 else "dev",
    )


def sample(i, j):
    # Distinct maxima across series, and different answers at either boundary.
    return i - 256 + j * 100000


def load(cluster, start, count, tablets):
    for first in range(0, count, 128):
        guard()
        data = write_payload(
            (labels(i), start + j * STEP, sample(i, j))
            for i in range(first, min(count, first + 128))
            for j in range(2 * WINDOW)
        )
        call(cluster.http[1], ROUTE + "write", data)
    return rf["ready"](cluster, tablets)


def fixture(start, count, kind, all_ids=False):
    names = ("id",) if kind == "unique" else NAMED
    selector = 'probe_gauge{id="129"}' if kind == "selective" else FILTER
    if all_ids:
        assert kind == "unique"
        selector = 'probe_gauge{host=~"h[0-7]",missing!="skip"}'
    expression = (
        f"max by ({','.join(names)}) (max_over_time({selector}[1m] offset -59s999ms))"
    )
    matrix = kind in ("range", "mixed")
    params = dict(query=expression)
    if matrix:
        params.update(start=start, end=start + (WINDOW - 1) * STEP, step=STEP)
    else:
        params.update(time=start)
    url = ROUTE + ("query_range" if matrix else "query") + "?" + urlencode(params)
    maxima = {}
    for i in range(count):
        row = labels(i)
        if all_ids or (row["env"] == "prod" and (kind != "selective" or i == 129)):
            maxima[tuple(sorted((k, row[k]) for k in names))] = i
    expected = {
        (key, start + j * STEP): sample(i, j + WINDOW - 1)
        for key, i in maxima.items()
        for j in range(WINDOW if matrix else 1)
    }

    def verify(response):
        doc = json.loads(response)
        assert (
            doc["status"] == "success"
            and not doc.get("warnings")
            and not doc.get("infos")
        )
        assert doc["data"]["resultType"] == ("matrix" if matrix else "vector")
        seen = set()
        for row in doc["data"]["result"]:
            key = tuple(sorted(row["metric"].items()))
            for ts, value in row["values"] if matrix else [row["value"]]:
                point = (key, ts)
                assert point not in seen and expected[point] == float(value), (
                    point,
                    value,
                )
                seen.add(point)
        assert len(seen) == len(expected), (len(seen), len(expected))

    return expression, url, verify, len(expected)


def counters(port):
    keys = {
        f'hourwing_peer_read_body_bytes_total{{kind="{k}"}}': k
        for k in ("raw", "partial", "verify")
    }
    keys[TOTAL] = "pushed"
    keys["hourwing_memory_query_rejections_total"] = "rejected"
    keys["hourwing_window_declines_total"] = "declined"
    for name in ("node_batches", "node_merges", "first_raw"):
        keys[f"hourwing_window_{name}_total"] = name
    for plan in ("storage", "sample_raw", "raw_bytes", "raw_groups"):
        keys[f'hourwing_window_plans_total{{placement="{plan}"}}'] = "plan_" + plan
    readings = {}
    for line in call(port, "/metrics").decode().splitlines():
        pair = line.split()
        if len(pair) == 2 and pair[0] in keys:
            readings[keys[pair[0]]] = int(pair[1])
    assert set(readings) >= {"raw", "partial", "verify", "rejected"}
    return readings


def summarize(times):
    us = [round(t * 1000) for t in times]
    return dict(
        p50_ms=statistics.median(us) / 1000,
        p99_ms=sorted(us)[math.ceil(0.99 * len(us)) - 1] / 1000,
        us=us,
    )


def verify_writes(port, start, count):
    # Read through a different coordinator. A missing write cannot be hidden
    # by instantaneous lookback because every value changes every second.
    first = start + 120
    params = urlencode(
        dict(query="probe_write", start=first, end=first + 4 * count - 1, step=1)
    )
    guard()
    doc = json.loads(call(port, ROUTE + "query_range?" + params))
    assert doc["status"] == "success" and doc["data"]["resultType"] == "matrix"
    ids = set(range(64))
    for row in doc["data"]["result"]:
        key = int(row["metric"]["id"])
        ids.remove(key)
        assert len(row["values"]) == 4 * count
        for i, (ts, value) in enumerate(row["values"]):
            assert ts == first + i and float(value) == i % (2 * count) + key
    assert not ids
    return 64 * 4 * count


def phase(cluster, start, args, kind, report):
    port = cluster.http[1]
    count = args.trials if kind != "unique" else min(args.unique_trials, args.trials)
    expression, url, verify, points = fixture(start, args.series, kind, args.all_ids)
    writes = kind in ("mixed", "writes")
    warmup = None
    if kind != "writes":
        guard()
        initial = counters(port)
        started = time.monotonic()
        response = call(port, url)
        elapsed_us = round((time.monotonic() - started) * 1e6)
        verify(response)
        warmup = {"us": elapsed_us}
    counters_before = counters(port)
    if warmup is not None:
        warmup["changes"] = {k: v - initial[k] for k, v in counters_before.items()}
    processes = [psutil.Process(p.pid) for p in cluster.procs.values()]

    def cpu():
        return sum(t.user + t.system for t in (p.cpu_times() for p in processes))

    def rss():
        return sum(p.memory_info().rss for p in processes)

    before_cpu = cpu()
    before_rss = rss()
    tick = time.monotonic() + 0.05

    def writer():
        samples = []
        for i in range(2 * count):
            guard()
            data = write_payload(
                (
                    {"__name__": "probe_write", "id": str(k)},
                    start + i + 120 + (2 * count if kind == "mixed" else 0),
                    i + k,
                )
                for k in range(64)
            )
            due = tick + i * args.interval_ms / 2000
            time.sleep(max(0, due - time.monotonic()))
            call(port, ROUTE + "write", data)
            samples.append(1000 * (time.monotonic() - due))
        return {
            **summarize(samples),
            "completed": len(samples),
            "elapsed_s": time.monotonic() - tick,
        }

    queries = []
    result = {}
    with ThreadPoolExecutor(max_workers=1) as executor:
        future = executor.submit(writer) if writes else None
        if kind != "writes":
            for i in range(count):
                guard()
                if writes:
                    due = tick + i * args.interval_ms / 1000
                    time.sleep(max(0, due - time.monotonic()))
                else:
                    due = time.monotonic()
                response = call(port, url)
                queries.append(1000 * (time.monotonic() - due))
                verify(response)
            result.update(expr=expression, points=points, queries=summarize(queries))
        if future:
            result["writes"] = future.result()
    result.update(
        cpu_seconds=round(cpu() - before_cpu, 5), rss_start=before_rss, rss_end=rss()
    )
    changes = {k: v - counters_before[k] for k, v in counters(port).items()}
    assert changes["rejected"] == 0, changes
    if kind != "writes":
        result["warmup"] = warmup
        result["completed"] = len(queries)
        result["body_bytes_per_query"] = sum(
            changes[k] for k in ("raw", "partial", "verify")
        ) / len(queries)
        assert result["body_bytes_per_query"] > 0, changes
        if "plan_storage" in changes:
            assert sum(v for k, v in changes.items() if k.startswith("plan_")) == count
            assert changes["pushed"] + changes["declined"] == changes["plan_storage"]
        if args.prior_readers:
            # The first refusal may teach a newer coordinator to use
            # ordinary reads without repeating the declined request.
            assert (
                changes["pushed"] == warmup["changes"]["pushed"] == 0
                and changes["raw"] > 0
                and warmup["changes"]["raw"] > 0
                and warmup["changes"]["partial"] > 0
            ), changes
        elif (
            "pushed" in changes
            and args.series >= 1024
            and kind in ("instant", "range", "mixed")
        ):
            assert (
                changes["pushed"] == count
                and changes["partial"] > 0
                and changes["raw"] == 0
            ), changes
        elif kind == "unique" and args.series >= 1024:
            if args.expect_id_plan:
                for phase_counts, size in ((warmup["changes"], 1), (changes, count)):
                    if args.expect_id_plan == "storage":
                        assert (
                            phase_counts["pushed"] == size
                            and phase_counts["raw"] == 0
                            and phase_counts["partial"] > 0
                            and phase_counts["declined"] == 0
                        ), phase_counts
                    else:
                        assert (
                            phase_counts["pushed"] == 0 and phase_counts["raw"] > 0
                        ), phase_counts
            elif args.all_ids and args.scope_width == 4:
                # Concentrated inputs may legitimately exceed the per-tablet
                # partial budget. Still require complete, independently verified results.
                assert changes["pushed"] == count or changes["raw"] > 0, changes
            elif "node_batches" in changes and not args.compat_readers:
                assert (
                    changes["pushed"] == count
                    and changes["raw"] == 0
                    and changes["partial"] > 0
                ), changes
            else:
                assert not changes.get("pushed") and changes["raw"] > 0, changes
    result["changes"] = changes
    report[kind] = result
    print(
        kind,
        changes,
        "query ms",
        round(statistics.median(queries), 2) if queries else "-",
        flush=True,
    )


def run(args):
    guard()
    report = dict(
        binary_sha256=rf["history"]["digest"](args.binary),
        series=args.series,
        start=args.start,
        trials=args.trials,
        unique_trials=min(args.unique_trials, args.trials),
        tablets=32 if args.all_ids else rf["TABLETS"],
        scope_width=args.scope_width if args.all_ids else 4,
        expected_id_plan=args.expect_id_plan,
        interval_ms=args.interval_ms,
    )
    with tempfile.TemporaryDirectory(prefix="hw-window-") as td:
        root = Path(td)
        latency.Cluster.create(
            root,
            tablets=report["tablets"],
            route_key_shared_k={"acme:checkout": report["scope_width"], "other": 4},
        )
        cluster = latency.Cluster(
            root, args.binary.resolve(), 1, server_args=["--memory-budget-mib", "512"]
        )
        try:
            readers = args.prior_readers or args.compat_readers
            if readers:
                report["reader_sha256"] = rf["history"]["digest"](readers)
                cluster.launch(True, "window", nodes=[1])
                cluster.binary = readers.resolve()
                cluster.launch(True, "prior", nodes=[2, 3])
            else:
                cluster.launch(True, "window")
            rf["ready"](cluster, report["tablets"])
            loaded = load(cluster, args.start, args.series, report["tablets"])
            if args.all_ids:
                until = time.monotonic() + 30
                while True:
                    seen = sum(
                        t["primary_committed_seq"] > 0
                        and t["secondary_committed_seq"] > 0
                        for t in loaded["tablets"]
                    )
                    if seen == report["scope_width"]:
                        report["tablets_with_writes"] = seen
                        break
                    if time.monotonic() > until:
                        raise RuntimeError(
                            f"expected {report['scope_width']} tablets with writes, found {seen}"
                        )
                    time.sleep(0.2)
                    loaded = rf["ready"](cluster, report["tablets"])
            for kind in (
                ["unique"]
                if args.all_ids
                else ["instant", "range", "unique", "selective"]
            ):
                phase(cluster, args.start, args, kind, report)
            if args.interval_ms:
                phase(cluster, args.start, args, "writes", report)
                phase(cluster, args.start, args, "mixed", report)
                report["verified_write_points"] = verify_writes(
                    cluster.http[2], args.start, args.trials
                )
            rf["ready"](cluster, report["tablets"])
        finally:
            for p in cluster.procs.values():
                if p.poll() is None:
                    p.terminate()
            exits = [
                latency.reap(p, 45)[0] if p.returncode is None else p.returncode
                for p in cluster.procs.values()
            ]
            assert all(code == 0 for code in exits), exits
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("out", type=Path)
    parser.add_argument("--start", type=int, required=True)
    parser.add_argument("--series", type=int, default=8192)
    parser.add_argument("--trials", type=int, default=100)
    parser.add_argument("--unique-trials", type=int, default=5)
    parser.add_argument("--interval-ms", type=int, default=0)
    parser.add_argument(
        "--scope-width",
        type=int,
        choices=(4, 32),
        default=32,
        help="route width for --all-ids, verified on both replicas",
    )
    parser.add_argument(
        "--all-ids",
        action="store_true",
        help="only return all series grouped by ID across 32 tablets",
    )
    parser.add_argument(
        "--expect-id-plan",
        choices=("storage", "raw"),
        help="require the selected path for every --all-ids lookup including the first",
    )
    parser.add_argument(
        "--compat-readers",
        type=Path,
        help="use earlier per-tablet window readers on nodes 2 and 3",
    )
    parser.add_argument(
        "--prior-readers",
        type=Path,
        help="run nodes 2 and 3 on an older binary and require raw retries",
    )
    args = parser.parse_args()
    if (
        not __debug__
        or not 256 <= args.series <= 65536
        or not 1 <= args.trials <= 500
        or not 1 <= args.unique_trials <= 500
        or args.interval_ms < 0
        or (args.all_ids and args.interval_ms)
        or (
            args.expect_id_plan
            and (not args.all_ids or args.series < 1024 or args.prior_readers)
        )
        or (args.prior_readers and args.compat_readers)
        or args.out.exists()
    ):
        parser.error("enable assertions, choose a new output and bounded load")
    result = run(args)
    with args.out.open("x") as out:
        json.dump(result, out)
        out.write("\n")

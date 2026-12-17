#!/usr/bin/env python3
"""Bounded three-process RF=2 counterpart to history-memory.py. See churn.md."""

import argparse
import json
import math
import runpy
import statistics
import tempfile
import threading
import time
from pathlib import Path
from urllib.parse import urlencode

import psutil

import capacity
from wire import write_payload

history = runpy.run_path(str(Path(__file__).with_name("history-memory.py")))
guard, labels = history["guard"], history["labels"]
online, latency = capacity.online, capacity.latency
SCOPE = ("acme:checkout", "other:checkout")
TABLETS = 8
NODE_MIB = 512
PENDING = "tablet_maintenance_pending_durable_staging_rows"
KEYS = (
    "series_directory_entries",
    "active_series",
    "identity_mapped_bytes",
    "identity_touched_bytes",
    "identity_heap_buffer_bytes",
    "identity_unpaged_bytes",
    "identity_seal_written_bytes_total",
    "identity_filter_bytes",
    "label_index_heap_bytes",
    "label_index_series",
    "label_index_paged_series",
    "label_index_page_bytes",
    "series_bounds_heap_bytes",
    "cardinality_buffer_bytes",
    "storage_retry_ledger_charge_bytes",
    PENDING,
)
ERRORS = (
    "identity_admission_paused",
    "identity_page_failures_total",
    "tablet_maintenance_failed",
    "series_bounds_failures_total",
    "label_cache_demotions_total",
)


def ready(cluster, tablets=TABLETS):
    cluster.wait_ready(timeout_s=45)
    until = time.monotonic() + 45
    while time.monotonic() < until:
        guard()
        data = online.status(cluster)
        if (
            len(data["nodes"]) == 3
            and all(n["healthy"] for n in data["nodes"])
            and len(data["tablets"]) == tablets
            and all(
                t["primary_lease_valid"]
                and t["primary_caught_up"]
                and t["secondary_caught_up"]
                and t["primary_node"] != t["secondary_node"]
                for t in data["tablets"]
            )
        ):
            return data
        time.sleep(0.25)
    raise RuntimeError("RF=2 replica readiness timed out")


def snapshot(cluster, ids):
    result = {}
    for node, port in cluster.http.items():
        m = latency.metrics(port)
        assert m["hourwing_memory_target_bytes"] == NODE_MIB * 2**20
        result[node] = {k: int(m["hourwing_" + k]) for k in (*KEYS, *ERRORS)}
        assert not any(result[node][k] for k in ERRORS), result[node]
    assert sum(m["series_directory_entries"] for m in result.values()) == 2 * ids, (
        result
    )
    assert sum(m["active_series"] for m in result.values()) == 2048, result
    return result


def call(port, path, data=None):
    code, response = history["single"]["call"](
        port, "GET" if data is None else "POST", path, data, timeout=30
    )
    assert code == (200 if data is None else 204), (code, response[:180])
    return response


def value(tenant, r, i):
    return tenant * 10000000000 + r * 3000000 + i


def verify(cluster, start, mode, checkpoints):
    count = 0
    for checkpoint in checkpoints:
        r = checkpoint["round"]
        for tenant, scope in enumerate(SCOPE):
            for cohort in (0, 1, r):
                guard()
                first = (min(cohort, 1) if mode == "fixed" else cohort) * 1024
                when = cohort or r
                params = urlencode(
                    {
                        "query": 'hw_generation{pod="' + str(first // 8) + '"}',
                        "time": start + when - (10800 if cohort else 0),
                    }
                )
                body = json.loads(
                    call(
                        cluster.http[1 + count % 3], f"/r/{scope}/api/v1/query?{params}"
                    )
                )
                assert body["status"] == "success"
                rows = body["data"]["result"]
                assert len(rows) == 8
                assert all(
                    row["metric"] == labels(int(row["metric"]["id"])) for row in rows
                )
                assert {
                    int(row["metric"]["id"]): float(row["value"][1]) for row in rows
                } == {i: value(tenant, when, i) for i in range(first, first + 8)}
                count += 1
    return count


def p99(items):
    return sorted(items)[math.ceil(0.99 * len(items)) - 1]


def measure(cluster, report):
    processes = [psutil.Process(cluster.procs[n].pid) for n in (1, 2, 3)]
    trace = []
    stop = threading.Event()
    begin = time.monotonic()
    start = int(time.time()) - report["rounds"] - 60

    def sample():
        while not stop.wait(0.010):
            row = [process.memory_info().rss // 1024 for process in processes]
            trace.append([round(1000 * (time.monotonic() - begin)), *row])

    thread = threading.Thread(target=sample)
    thread.start()
    durations = []
    elapsed, offset = 0, 0
    mode = report["mode"]
    try:
        tic = time.monotonic()
        for r in range(1, report["rounds"] + 1):
            new = 1 if mode == "fixed" else r
            first = new * 1024
            for tenant, scope in enumerate(SCOPE):
                guard()
                payload = write_payload(
                    (
                        labels(i),
                        start + r - (10800 if i >= 1024 else 0),
                        value(tenant, r, i),
                    )
                    for i in (*range(1024), *range(first, first + 1024))
                )
                then = time.monotonic()
                call(cluster.http[1], f"/r/{scope}/api/v1/write", payload)
                durations.append(1000 * (time.monotonic() - then))
            if r not in (16, report["rounds"]) and r % 64:
                continue
            elapsed += time.monotonic() - tic
            end = len(trace)
            assert end > offset and thread.is_alive()
            ids = (new + 1) * 2048
            metrics = snapshot(cluster, ids)
            totals = [sum(x[1:]) for x in trace[offset:end]]
            frame = dict(
                round=r,
                ids=ids,
                nodes=metrics,
                trace_end=end,
                p50_kib=statistics.median(totals),
                p99_kib=p99(totals),
                max_kib=max(totals),
                points_per_sec=round(4096 * r / elapsed),
                p99_ms=round(p99(durations), 3),
            )
            print(
                mode,
                r,
                ids,
                round(frame["p50_kib"] / 1024, 2),
                round(max(totals) / 1024, 2),
                frame["points_per_sec"],
                frame["p99_ms"],
                flush=True,
            )
            report["checkpoints"].append(frame)
            offset = end
            tic = time.monotonic()
    finally:
        stop.set()
        thread.join()
    report["trace_ms_and_node_kib"] = trace[:offset]
    report["requests"] = len(durations)
    report["queries"] = verify(cluster, start, mode, report["checkpoints"])
    time.sleep(2)
    guard()
    report["pairs"] = online.verify_replicas(cluster, ready(cluster), expected=TABLETS)
    report["idle"] = snapshot(cluster, ids)
    report["idle_kib"] = [p.memory_info().rss // 1024 for p in processes]


def run(args):
    guard()
    report = dict(
        mode=args.mode,
        rounds=args.rounds,
        binary_sha256=history["digest"](args.binary),
        tablets=TABLETS,
        node_mib=NODE_MIB,
        checkpoints=[],
    )
    with tempfile.TemporaryDirectory(prefix="hw-rf2-residency-") as td:
        root = Path(td)
        latency.Cluster.create(
            root, tablets=TABLETS, route_key_shared_k={"acme": 4, "other": 4}
        )
        cluster = latency.Cluster(
            root,
            args.binary.resolve(),
            1,
            server_args=["--memory-budget-mib", str(NODE_MIB)],
        )
        try:
            cluster.launch(True, "history")
            ready(cluster)
            measure(cluster, report)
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


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("mode", choices=("fixed", "history"))
    parser.add_argument("out", type=Path)
    parser.add_argument("rounds", type=int, nargs="?", default=384)
    args = parser.parse_args()
    if not __debug__ or not 1 <= args.rounds <= 1536 or args.out.exists():
        parser.error("enable assertions, use 1..1536 rounds and choose a new file")
    report = run(args)
    with args.out.open("x") as out:
        json.dump(report, out)
        out.write("\n")


if __name__ == "__main__":
    main()

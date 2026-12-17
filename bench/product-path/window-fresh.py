#!/usr/bin/env python3
"""Check newly acknowledged samples under concurrent writes on fresh RF=2 clusters."""

import argparse
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import runpy
import threading
import time
from urllib.parse import urlencode

import psutil

from wire import write_payload

history = runpy.run_path(str(Path(__file__).with_name("window-history.py")))
bench = history["bench"]
call, guard, counters = bench["call"], bench["guard"], bench["counters"]
labels, route, summarize = bench["labels"], bench["ROUTE"], bench["summarize"]
# Exactly one advancing series per output group. Other matching series stay
# within the five-minute read window for the entire trial.
ACTIVE = range(64, 128)
SERIES = 8192
BY = bench["NAMED"]


def value(i, tick):
    return tick * 100000 + i


def expected(tick):
    return sorted(
        (tuple(sorted((k, labels(i)[k]) for k in BY)), value(i, tick)) for i in ACTIVE
    )


def check_writes(port, start, n):
    spec = dict(
        scope="acme:checkout",
        metric="probe_gauge",
        match=("env", "prod"),
        by=BY,
        identity="id",
        end=start + n,
        seconds=n - 1,
    )
    rows = history["export"](port, spec)
    unseen = set(ACTIVE)
    for row, points in rows:
        i = int(row["id"])
        unseen.remove(i)
        assert row == labels(i)
        assert points == [((start + t) * 1000, value(i, t)) for t in range(1, n + 1)]
    assert not unseen
    return n * len(ACTIVE)


def phase(cluster, args, mixed):
    writer, reader = cluster.http[4], cluster.http[5]
    n = 2 * args.trials
    for first in range(0, SERIES, 128):
        guard()
        data = write_payload(
            (labels(i), args.start, value(i, 0)) for i in range(first, first + 128)
        )
        call(writer, route + "write", data)
    history["healthy"](cluster)
    expr = f"max by ({','.join(BY)}) (max_over_time({bench['FILTER']}[5m]))"
    schedule = []
    for tick in range(1, n, 2):
        params = dict(query=expr, time=args.start + tick)
        schedule.append((route + "query?" + urlencode(params), expected(tick)))
    assert len(dict(schedule[0][1])) == 64
    payloads = [
        write_payload((labels(i), args.start + t, value(i, t)) for i in ACTIVE)
        for t in range(1, n + 1)
    ]
    processes = [psutil.Process(p.pid) for p in cluster.procs.values()]

    def cpu():
        return sum(c.user + c.system for c in (p.cpu_times() for p in processes))

    events = [threading.Event() for _ in schedule]
    acknowledgements = []
    interval = args.interval_ms / 2000
    before = counters(reader)
    cpu_start = cpu()
    origin = time.monotonic() + 0.05

    def write():
        latencies = []
        for i, data in enumerate(payloads):
            guard()
            due = origin + i * interval
            time.sleep(max(0, due - time.monotonic()))
            call(writer, route + "write", data)
            done = time.monotonic()
            latencies.append((done - due) * 1000)
            if i % 2 == 0:
                acknowledgements.append(done)
                events[i // 2].set()
        return dict(**summarize(latencies), completed=n, elapsed_s=done - origin)

    result = {}
    with ThreadPoolExecutor(max_workers=1) as pool:
        writes = pool.submit(write)
        if mixed:
            latencies, service, delayed = [], [], []
            for i, (url, answer) in enumerate(schedule):
                # Evaluate the odd event-time tick while the next write is due.
                # Later writes can finish first but lie beyond the right boundary.
                guard()
                due = origin + (2 * i + 1) * interval
                time.sleep(max(0, due - time.monotonic()))
                if not events[i].wait(30):
                    writes.result(timeout=1)
                    raise TimeoutError("write acknowledgement missing")
                begin = time.monotonic()
                assert begin >= acknowledgements[i]
                body = call(reader, url)
                done = time.monotonic()
                history["verify"](body, answer, args.start + 2 * i + 1)
                latencies.append((done - due) * 1000)
                service.append((done - begin) * 1000)
                delayed.append(max(0, acknowledgements[i] - due) * 1000)
            result.update(
                queries=summarize(latencies),
                http=summarize(service),
                ack_delay=summarize(delayed),
                missed=sum(t > args.interval_ms for t in latencies),
                completed=len(schedule),
                checked_outputs=len(schedule) * len(ACTIVE),
            )
        result["writes"] = writes.result()
    result["cpu_seconds"] = round(cpu() - cpu_start, 6)
    changes = {k: v - before[k] for k, v in counters(reader).items()}
    assert changes["rejected"] == 0 and all(v >= 0 for v in changes.values())
    if mixed:
        assert changes["pushed"] == changes["plan_storage"] == args.trials
        assert changes["raw"] == changes["declined"] == 0
        result["body_bytes_per_query"] = (
            sum(changes[k] for k in ("partial", "raw", "verify")) / args.trials
        )
    result["changes"] = changes
    result["checked_writes"] = check_writes(reader, args.start, n)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("out", type=Path)
    parser.add_argument("--start", type=int, required=True)
    parser.add_argument("--trials", type=int, default=100)
    parser.add_argument("--interval-ms", type=int, default=100)
    parser.add_argument("--mixed-first", action="store_true")
    args = parser.parse_args()
    if (
        not __debug__
        or args.out.exists()
        or not 1 <= args.trials <= 140
        or not 50 <= args.interval_ms <= 1000
        or args.start + 2 * args.trials > time.time()
    ):
        parser.error("enable assertions, use a fresh output and bounded, past interval")
    binary = args.binary.resolve()
    report = dict(
        binary_sha256=bench["rf"]["history"]["digest"](binary),
        start=args.start,
        trials=args.trials,
        interval_ms=args.interval_ms,
        series=SERIES,
        mixed_first=args.mixed_first,
    )
    for mixed in (args.mixed_first, not args.mixed_first):
        with history["isolated"](binary) as cluster:
            report["mixed" if mixed else "writes"] = phase(cluster, args, mixed)
    with args.out.open("x") as f:
        json.dump(report, f, allow_nan=False)
        f.write("\n")


if __name__ == "__main__":
    main()

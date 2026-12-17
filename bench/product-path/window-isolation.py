#!/usr/bin/env python3
"""Replay point and large reads on shared storage, with one or two query gateways."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
from itertools import count
import json
from pathlib import Path
import runpy
from threading import Barrier
import time

import psutil

history = runpy.run_path(str(Path(__file__).with_name("window-history.py")))
bench = history["bench"]
guard = history["guard"]
digest = history["digest"]
LARGE = "unique"
SMALL = "selective"


def counters(port):
    metrics = history["counters"](port)
    for line in bench["call"](port, "/metrics").decode().splitlines():
        pair = line.split()
        if len(pair) == 2 and pair[0] in (
            "hourwing_promql_queued_total",
            "hourwing_promql_prioritized_total",
            "hourwing_promql_slot_holds_total",
            "hourwing_promql_slot_reuses_total",
        ):
            metrics[pair[0]] = int(pair[1])
        if len(pair) == 2 and pair[0].startswith("hourwing_promql_queue_"):
            metrics[pair[0]] = int(pair[1])
    return metrics


def run(cluster, fixture, trials, reverse, lead, separate_lookups, moving):
    spec, rows, info = (fixture[k] for k in ("spec", "rows", "info"))
    assert digest(rows) == info["rows_sha256"] and digest(spec) == info["spec_sha256"]
    writer, reader = cluster.http[4], cluster.http[5]
    lookup = writer if separate_lookups else reader

    def snapshot():
        totals = counters(reader)
        if separate_lookups:
            for key, value in counters(lookup).items():
                totals[key] = totals.get(key, 0) + value
        for node in (1, 2, 3):
            for line in (
                bench["call"](cluster.http[node], "/metrics").decode().splitlines()
            ):
                pair = line.split()
                if len(pair) == 2 and pair[0] in (
                    "hourwing_storage_lookup_offered_total",
                    "hourwing_storage_lookup_served_total",
                    "hourwing_storage_lookup_queue_grants_total",
                    "hourwing_storage_lookup_queue_wait_nanoseconds_total",
                ):
                    totals[pair[0]] = totals.get(pair[0], 0) + int(pair[1])
        return totals

    for i in range(0, len(rows), 64):
        guard()
        bench["call"](
            writer,
            history["route"](spec) + "write",
            history["payload"](rows[i : i + 64]),
        )
    history["healthy"](cluster)
    assert digest(history["export"](reader, spec)) == info["rows_sha256"]
    processes = [psutil.Process(child.pid) for child in cluster.procs.values()]

    def cpu():
        return sum(t.user + t.system for t in (p.cpu_times() for p in processes))

    queries = {}
    sizes = {}
    for kind, path, expected in history["cases"](spec, rows):
        assert digest(expected) == info["reference"][kind]["sha256"]
        port = lookup if kind == SMALL else reader
        body = history["read"](port, path)
        history["verify"](body, expected, spec["end"])
        queries[kind] = (port, path, expected, sha256(body).digest())
        sizes[kind] = len(body)
    assert len(queries[SMALL][2]) == 1 and len(queries[LARGE][2]) > 1

    ticks = count(1)
    if moving:
        # The test cluster contains only the imported rows. Advance the
        # left edge while keeping the same point identity and duration.
        first = next(
            row
            for row in rows
            if row[1][-1][0] > (spec["end"] - spec["seconds"]) * 1000
        )
        identity = first[0][spec["identity"]]
        if first[1][-1][0] <= (spec["end"] + trials / 2 - spec["seconds"]) * 1000:
            raise ValueError(
                "use fewer trials or a snapshot with a more recent first ID"
            )

    def query(kind):
        guard()
        port, path, expected, reference = queries[kind]
        end = spec["end"]
        if moving and kind == SMALL:
            end += next(ticks) / 8
            _, path, expected = next(
                history["cases"](
                    dict(spec, end=end), [first], kind_filter=SMALL, fixed_id=identity
                )
            )
            assert len(expected) == 1
            reference = None
        start = time.monotonic_ns()
        body = history["read"](port, path)
        stop = time.monotonic_ns()
        # Validate every distinct representation, allowing arbitrary vector order.
        # Do not repeatedly parse a large, already verified response under the GIL.
        if reference is None or sha256(body).digest() != reference:
            history["verify"](body, expected, end)
        return kind, start, stop

    def worker(kind, count, barrier):
        barrier.wait(timeout=20)
        return [query(kind) for _ in range(count)]

    def phase(name, executor):
        before = snapshot()
        begin_cpu = cpu()
        start = time.monotonic()
        results = []
        if name in ("alone", "after"):
            results = [query(SMALL) for _ in range(trials)]
        elif name == "serial":
            for kind in ("grouped", LARGE):
                results.extend(query(kind) for _ in range(trials))
        elif name == "steady":
            # All five clients start together. The four large readers remain
            # active for the same number of calls each even if the probe finishes.
            barrier = Barrier(5)
            tasks = [
                executor.submit(worker, k, trials, barrier)
                for k in [LARGE] * 4 + [SMALL]
            ]
            for f in tasks:
                results.extend(f.result())
        else:
            for _ in range(trials // 2):
                barrier = Barrier(5)
                batch = [executor.submit(worker, LARGE, 1, barrier) for _ in range(4)]
                barrier.wait(timeout=20)
                if name == "burst":
                    time.sleep(lead / 1000)
                    batch.extend(
                        executor.submit(worker, SMALL, 1, Barrier(1)) for _ in range(2)
                    )
                for f in batch:
                    results.extend(f.result())
        elapsed = time.monotonic() - start
        spent = cpu() - begin_cpu
        delta = {key: n - before[key] for key, n in snapshot().items()}
        assert min(delta.values()) >= 0 and delta["rejected"] == 0
        assert sum(v for k, v in delta.items() if k.startswith("plan_")) == len(results)
        summary = {}
        for kind in queries:
            times = sorted((a, b) for k, a, b in results if k == kind)
            if times:
                summary[kind] = bench["summarize"]([(b - a) / 1e6 for a, b in times])
        report = dict(
            elapsed_s=elapsed, cpu_s=round(spent, 6), queries=summary, changes=delta
        )
        if name in ("burst", "steady"):
            # Use actual client intervals. A barrier does not guarantee that
            # each large request has reached the server before a small one.
            from bisect import bisect_right

            starts = sorted(a for k, a, _ in results if k == LARGE)
            stops = sorted(b for k, _, b in results if k == LARGE)
            small = sorted(a for k, a, _ in results if k == SMALL)
            report["large_in_flight_at_small_start"] = [
                bisect_right(starts, t) - bisect_right(stops, t) for t in small
            ]
        return report

    phases = {}
    with ThreadPoolExecutor(max_workers=6) as executor:
        block = ["bulk", "burst", "steady"]
        if reverse:
            block.reverse()
        for name in ["alone", "serial", "after", *block]:
            phases[name] = phase(name, executor)
            print(name, round(phases[name]["elapsed_s"], 2), flush=True)
    return dict(snapshot=info, reply_bytes=sizes, phases=phases)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("snapshot", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--trials", type=int, default=500)
    parser.add_argument("--lead-ms", type=float, default=2)
    parser.add_argument("--reverse", action="store_true")
    parser.add_argument(
        "--moving-lookups",
        action="store_true",
        help="advance the point evaluation by 125 ms per lookup after importing the frozen slice",
    )
    parser.add_argument(
        "--separate-lookups",
        action="store_true",
        help="send lookups to the idle ingest gateway after the import",
    )
    args = parser.parse_args()
    if (
        not __debug__
        or args.trials < 2
        or args.trials % 2
        or not 0 <= args.lead_ms <= 100
    ):
        parser.error("use assertions, an even trial count >= 2 and a lead of 0–100 ms")
    if args.output.exists():
        parser.error("choose a new output path")
    binary = args.binary.resolve()
    fixture = json.loads(args.snapshot.read_text())
    guard()
    with history["isolated"](binary) as cluster:
        result = run(
            cluster,
            fixture,
            args.trials,
            args.reverse,
            args.lead_ms,
            args.separate_lookups,
            args.moving_lookups,
        )
    result.update(
        binary_sha256=bench["rf"]["history"]["digest"](binary),
        trials=args.trials,
        lead_ms=args.lead_ms,
        reverse=args.reverse,
        separate_lookups=args.separate_lookups,
        moving_lookups=args.moving_lookups,
    )
    with args.output.open("x") as f:
        json.dump(result, f, allow_nan=False)


if __name__ == "__main__":
    main()

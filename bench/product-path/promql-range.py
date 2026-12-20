#!/usr/bin/env python3
"""Write a three-hour fixture to a fresh local Hourwing and check every range point.

Run against an isolated server. Give all builds the same --end (whole UTC seconds,
aligned to 30 s). A different tenant is used for each run. The output includes
refusals, with latency statistics restricted to verified complete responses.
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import http.client
import json
import math
from pathlib import Path
import statistics
import struct
from threading import Event
import time
from urllib.parse import urlencode
import uuid

from wire import field, snappy_literal, varint, write_payload

SERIES = 32
INTERVAL = 15
STEPS = 720
QUERIES = [
    ("rate_30s", "rate(hw_bench_total[2h])", 30),
    ("rate_15s", "rate(hw_bench_total[2h])", 15),
    ("sum", "sum_over_time(hw_bench_total[1h])", 10),
    ("matching", "hw_bench_total / on(instance) hw_bench_scale", 30),
    ("classic", "histogram_quantile(0.9, sum by(le, instance) (rate(hw_bench_bucket[1h])))", 15),
    ("native", "sum(hw_bench_native)", 30),
]


def payload(instance, start):
    """Per instance, a counter, its scale, three classic buckets and a native histogram."""
    raw = bytearray()
    for metric, multiplier, bound in [
        ("total", instance, None), ("scale", 0, None),
        ("bucket", 1, "1"), ("bucket", 2, "2"), ("bucket", 2, "+Inf"),
        ("native", None, None),
    ]:
        labels = {"__name__": "hw_bench_" + metric, "instance": str(instance)}
        if bound:
            labels["le"] = bound
        series = bytearray()
        for key, value in sorted(labels.items()):
            series += field(1, field(1, key.encode()) + field(2, value.encode()))
        for i in range(STEPS + 1):
            ts = varint((start + i * INTERVAL) * 1000)
            if metric == "native":
                # Schema 0, one positive bucket (1, 2], all observations 1.5.
                count = i + 1
                series += field(4, b"\x08" + varint(count) + b"\x19" + struct.pack("<d", 1.5 * count)
                                + field(11, b"\x08\x02\x10\x01") + field(12, varint(2 * count))
                                + b"\x78" + ts)
            else:
                value = instance if multiplier == 0 else (i + 1) * multiplier
                series += field(2, b"\x09" + struct.pack("<d", value) + b"\x10" + ts)
        raw += field(1, series)
    return snappy_literal(raw)


def verify(response, name, start, step):
    if response["status"] != "success" or response["data"]["resultType"] != "matrix":
        raise ValueError("expected a matrix")
    native = name == "native"
    expected = {0} if native else set(range(1, SERIES + 1))
    times = range(start + 7200, start + 10801, step)
    for row in response["data"]["result"]:
        instance = 0 if native else int(row["metric"]["instance"])
        if instance not in expected or row["metric"] != ({} if native else {"instance": str(instance)}):
            raise ValueError(f"unexpected or duplicate labels {row['metric']}")
        expected.remove(instance)
        points = row["histograms" if native else "values"]
        if len(points) != len(times) or row.get("values" if native else "histograms"):
            raise ValueError("incorrect point count or type")
        for ts, (received, value) in zip(times, points):
            if received != ts:
                raise ValueError(f"expected {ts}, got {received}")
            n = (ts - start) // INTERVAL + 1
            if native:
                count = n * SERIES
                buckets = [[kind, float(left), float(right), float(num)]
                           for kind, left, right, num in value["buckets"]]
                if (float(value["count"]) != count or float(value["sum"]) != count * 1.5
                        or buckets != [[0, 1.0, 2.0, count]]):
                    raise ValueError(f"incorrect histogram at {ts}: {value}")
                continue
            want = {"matching": n, "classic": 1.8, "sum": instance * 120 * (2*n - 239)}.get(
                name, instance / INTERVAL)
            if not math.isclose(float(value), want, rel_tol=1e-10, abs_tol=1e-12):
                raise ValueError(f"{instance} at {ts}: {value} vs {want}")
    if expected:
        raise ValueError(f"missing series {sorted(expected)}")


def _percentile(ordered, pct):
    if not ordered:
        return None
    rank = max(1, math.ceil(pct * len(ordered)))
    return round(ordered[rank - 1], 3)


def ingest(request, start, period_ms, stop, mode="closed", max_inflight=16):
    """Background writer to independent series in the same tenant.

    `closed` waits for each acknowledgement before scheduling the next write
    (original behavior). `fixed` schedules writes at a fixed arrival period
    (open-loop up to `max_inflight` concurrent writers) and measures
    `scheduled_to_ack_ms` so query interference cannot hide behind reduced
    offered write rate.
    """
    acks = []
    http_ms = []
    failures = []
    started_at = time.monotonic()
    if mode == "closed":
        while not stop.is_set():
            index = len(acks) + len(failures)
            body = write_payload(({"__name__": "hw_bench_load", "instance": str(i)}, start + index, index)
                                 for i in range(SERIES))
            before = time.monotonic()
            code, _ = request("/api/v1/write", body)
            elapsed = time.monotonic() - before
            if 200 <= code < 300:
                acks.append(elapsed * 1000)
                http_ms.append(elapsed * 1000)
            else:
                failures.append(code)
            stop.wait(max(0, period_ms / 1000 - elapsed))
    elif mode == "fixed":
        period_s = max(period_ms, 1) / 1000.0
        index = 0
        pending = []

        def send_one(idx, scheduled_at):
            body = write_payload(
                ({"__name__": "hw_bench_load", "instance": str(i)}, start + idx, idx)
                for i in range(SERIES)
            )
            send_start = time.monotonic()
            code, _ = request("/api/v1/write", body)
            done = time.monotonic()
            return code, (done - scheduled_at) * 1000.0, (done - send_start) * 1000.0

        with ThreadPoolExecutor(max_workers=max_inflight) as writers:
            while not stop.is_set():
                due = started_at + index * period_s
                wait_s = due - time.monotonic()
                if wait_s > 0:
                    if stop.wait(wait_s):
                        break
                # Keep bounded concurrency without silently dropping arrivals.
                while len(pending) >= max_inflight:
                    code, sched_ms, req_ms = pending.pop(0).result()
                    if 200 <= code < 300:
                        acks.append(sched_ms)
                        http_ms.append(req_ms)
                    else:
                        failures.append(code)
                pending.append(writers.submit(send_one, index, due))
                index += 1
            for fut in pending:
                code, sched_ms, req_ms = fut.result()
                if 200 <= code < 300:
                    acks.append(sched_ms)
                    http_ms.append(req_ms)
                else:
                    failures.append(code)
    else:
        raise ValueError(f"unsupported write mode: {mode}")

    duration_s = max(time.monotonic() - started_at, 1e-6)
    ordered = sorted(acks)
    ordered_http = sorted(http_ms)
    offered = len(acks) + len(failures)
    return dict(
        mode=mode,
        period_ms=period_ms,
        batch_samples=SERIES,
        duration_s=round(duration_s, 3),
        offered=offered,
        acknowledged=len(acks),
        offered_rate_req_s=round(offered / duration_s, 2),
        ack_rate_req_s=round(len(acks) / duration_s, 2),
        failures=failures,
        p50_ms=_percentile(ordered, 0.50),
        p95_ms=_percentile(ordered, 0.95),
        p99_ms=_percentile(ordered, 0.99),
        max_ms=round(ordered[-1], 3) if ordered else None,
        http_p50_ms=_percentile(ordered_http, 0.50),
        http_p99_ms=_percentile(ordered_http, 0.99),
    )


def run(port, end, rounds, write_period_ms, write_mode="closed", write_only_seconds=0.0):
    start = end - STEPS * INTERVAL
    headers = {"X-Scope-OrgID": "range-" + uuid.uuid4().hex}

    def request(path, body=None):
        with closing(http.client.HTTPConnection("127.0.0.1", port, timeout=60)) as conn:
            if body is None:
                conn.request("GET", path, headers=headers)
            else:
                conn.request("POST", path, body, {**headers, "Content-Encoding": "snappy",
                             "Content-Type": "application/x-protobuf", "X-Prometheus-Remote-Write-Version": "0.1.0"})
            response = conn.getresponse()
            return response.status, response.read()

    for instance in range(1, SERIES + 1):
        code, data = request("/api/v1/write", payload(instance, start))
        if not 200 <= code < 300:
            raise RuntimeError(f"fixture write {code}: {data[:200]}")
    report = {"end": end, "instances": SERIES, "rounds": rounds, "write_mode": write_mode}
    stop = Event()
    with ThreadPoolExecutor(max_workers=1) as pool:
        writes = (
            pool.submit(ingest, request, start, write_period_ms, stop, write_mode)
            if write_period_ms
            else None
        )
        try:
            if write_only_seconds > 0:
                report["write_only_seconds"] = write_only_seconds
                report["queries"] = {}
                time.sleep(write_only_seconds)
            else:
                report["queries"] = measure(request, start, end, rounds)
        finally:
            stop.set()
        if writes is not None:
            report["writes"] = writes.result()
    code, data = request("/metrics")
    keys = {"hourwing_self_rss_bytes", "hourwing_memory_query_peak_bytes",
            "hourwing_memory_query_retained_bytes", "hourwing_memory_query_rejections_total",
            "hourwing_self_pushdown_queries_total"}
    if code == 200:
        report["server_metrics"] = {parts[0]: float(parts[1]) for line in data.decode().splitlines()
                                    if len(parts := line.split()) >= 2 and parts[0] in keys}
    return report


def measure(request, start, end, rounds):
    queries = {}
    for name, expr, step in QUERIES:
        url = "/api/v1/query_range?" + urlencode(dict(query=expr, start=end-3600, end=end, step=step))
        trials = []
        for _ in range(rounds + 1):
            before = time.monotonic()
            status, body = request(url)
            trial = {"status": status, "ms": round((time.monotonic() - before) * 1000, 3)}
            if status != 200:
                trial["error"] = body[:250].decode(errors="replace")
            else:
                verify(json.loads(body), name, start, step)
            trials.append(trial)
        completed = [t["ms"] for t in trials[1:] if "error" not in t]
        queries[name] = dict(expr=expr, step=step, warmup=trials[0], trials=trials[1:],
                             completed=len(completed),
                             median_ms=statistics.median(completed) if completed else None,
                             p99_ms=_percentile(sorted(completed), 0.99))
    return queries


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--end", type=int, default=int(time.time()) // 30 * 30)
    parser.add_argument("--rounds", type=int, default=5)
    parser.add_argument("--write-period-ms", type=int, default=0,
                        help="issue a concurrent 32-sample write at this interval (0 disables)")
    parser.add_argument("--write-mode", choices=("closed", "fixed"), default="closed",
                        help="writer scheduling mode: closed-loop or fixed arrival rate")
    parser.add_argument("--write-only-seconds", type=float, default=0.0,
                        help="run a write-only control for N seconds instead of queries")
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    if args.rounds < 1 or args.end < 10800 or args.end % 30 or args.write_period_ms < 0 or args.write_only_seconds < 0:
        parser.error("need at least one round, a 30-second aligned end and nonnegative write options")
    if args.write_only_seconds > 0 and args.write_period_ms <= 0:
        parser.error("--write-only-seconds requires --write-period-ms > 0")
    report = run(args.port, args.end, args.rounds, args.write_period_ms,
                 write_mode=args.write_mode, write_only_seconds=args.write_only_seconds)
    args.out.write_text(json.dumps(report, indent=2) + "\n")
    for name, record in report["queries"].items():
        print(name, record["completed"], "/", args.rounds, "median ms", record["median_ms"])
    if "writes" in report:
        w = report["writes"]
        print("writes", w["mode"], "ack", w["acknowledged"], "rate", w["ack_rate_req_s"],
              "req/s p50", w["p50_ms"], "p99", w["p99_ms"], "ms")
    if ("writes" in report and (not report["writes"]["acknowledged"] or report["writes"]["failures"])
            or (args.write_only_seconds == 0 and any(record["completed"] != args.rounds for record in report["queries"].values()))):
        raise SystemExit(1)

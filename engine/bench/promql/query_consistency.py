"""Check single-node query snapshots and series budgets through loopback HTTP."""
import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from http.client import HTTPConnection
import json
from pathlib import Path
import subprocess
import tempfile
from threading import Event
import time
from urllib.parse import urlencode

from native_histogram import PIN, WRITE, save, server, sha
from native_histogram_wire import write_request
from replay import seconds


def post(connection, rows):
    body = write_request(rows)
    connection.request("POST", "/api/v1/write", body, WRITE)
    response = connection.getresponse()
    payload = response.read()
    if response.status != 204:
        raise ValueError(f"write returned {response.status}: {payload!r}")


def query(connection, expression, at, *, ranged=False, **options):
    params = {"query": expression, **options}
    if ranged:
        path = "/api/v1/query_range"
        params.update(start=seconds(at), end=seconds(at + 1000), step="1")
    else:
        path = "/api/v1/query"
        params["time"] = seconds(at)
    connection.request("GET", path + "?" + urlencode(params))
    response = connection.getresponse()
    return response.status, json.loads(response.read())


def values(status, body, at, ranged):
    if status != 200 or body.get("status") != "success" or body.get("warnings") or body.get("infos"):
        raise ValueError(f"unexpected query response {status}: {body}")
    data = body["data"]
    row, = data["result"]
    expected_type = "matrix" if ranged else "vector"
    if row["metric"] or data["resultType"] != expected_type:
        raise ValueError(f"unexpected result type or labels: {body}")
    points = row["values"] if ranged else [row["value"]]
    timestamps = [round(ts * 1000) for ts, _ in points]
    if timestamps != ([at, at + 1000] if ranged else [at]):
        raise ValueError(f"unexpected timestamps: {body}")
    return [float(value) for _, value in points]


def paired(port, slots, batches, ranged, at):
    reader_ready = Event()
    done = Event()
    batch_times = []
    observed = Counter()
    queries = []
    first_wrong = None
    expression = "sum(left) - sum(right)"

    def rows(slot, timestamp, value):
        return [{"labels": {"__name__": name, "slot": str(slot)}, "samples": [(timestamp, value)]}
                for name in ("left", "right")]

    def read():
        nonlocal first_wrong
        with closing(HTTPConnection("127.0.0.1", port, timeout=30)) as client:
            while not done.is_set():
                begin = time.monotonic_ns()
                status, body = query(client, expression, at, ranged=ranged)
                queries.append((begin, time.monotonic_ns()))
                points = values(status, body, at, ranged)
                correct = all(value == 0 for value in points)
                observed["zero" if correct else "nonzero"] += 1
                if not correct and first_wrong is None:
                    first_wrong = body
                reader_ready.set()

    with closing(HTTPConnection("127.0.0.1", port, timeout=30)) as writer:
        base = at - batches - 1
        post(writer, [row for slot in range(slots) for row in rows(slot, base, 1)])
        with ThreadPoolExecutor(max_workers=1) as pool:
            reading = pool.submit(read)
            try:
                if not reader_ready.wait(10):
                    raise RuntimeError("reader did not complete its first query")
                for i in range(batches):
                    begin = time.monotonic_ns()
                    post(writer, rows(i % slots, base + i + 1, 2 + i // slots))
                    batch_times.append((begin, time.monotonic_ns()))
                    if reading.done():
                        reading.result()
                    time.sleep(0.002)
            finally:
                done.set()
            reading.result()
        final = [values(*query(writer, expr, at), at, False)[0]
                 for expr in ("sum(left)", "sum(right)")]
    # Both interval lists are already in time order.
    overlaps = 0
    batch = 0
    for start, end in queries:
        while batch < len(batch_times) and batch_times[batch][1] <= start:
            batch += 1
        if batch < len(batch_times) and batch_times[batch][0] < end:
            overlaps += 1
    return {"queries": len(queries), "overlapping_writes": overlaps, "nonzero": observed["nonzero"],
            "first_wrong_response": first_wrong, "final_sums": final, "slots": slots, "batches": batches,
            "passed": overlaps > 0 and not observed["nonzero"] and final == [slots + batches] * 2}


def retired(port, reference, at):
    metric = "query_budget_pods"

    def pod(identity, ts, value):
        return {"labels": {"__name__": metric, "pod": identity}, "samples": [(ts, value)]}

    with closing(HTTPConnection("127.0.0.1", port, timeout=40)) as client:
        post(client, [pod("active", at - 1000, 7)])
        for start in range(0, 100_000, 2_000):
            post(client, [pod(str(i), at - 360_000, 1) for i in range(start, start + 2_000)])
        recent = query(client, f"sum({metric})", at)
        wider = query(client, f"count({metric})", at, lookback_delta="10m")
    wide_status, wide_body = wider
    if reference:
        wide_ok = values(wide_status, wide_body, at, False) == [100_001]
    else:
        wide_ok = (wide_status == 422 and wide_body.get("errorType") == "cost_limit"
                   and wide_body.get("error") == "too many selected series")
    return {"five_minutes": recent, "ten_minutes": wider,
            "passed": recent[0] == 200 and values(*recent, at, False) == [7] and wide_ok}


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    for name in ("binary", "prometheus", "output"):
        cli.add_argument("--" + name, type=Path, required=True)
    args = cli.parse_args()
    version = subprocess.check_output([args.prometheus, "--version"], text=True, stderr=subprocess.STDOUT)
    if "version 3.16.0 " not in version or PIN not in version:
        cli.error("expected the official Prometheus 3.16.0 binary")
    out = args.output.resolve()
    out.mkdir()
    at = int(time.time()) * 1000
    result = {"time_ms": at, "reference_version": version, "cases": {}}
    for reference, binary in ((False, args.binary), (True, args.prometheus)):
        name = "prometheus" if reference else "hourwing"
        result[name + "_sha256"] = sha(binary)
        for label, slots, batches in (("instant-1", 1, 384), ("instant-512", 512, 384),
                                      ("range-1", 1, 192), ("retired", 0, 0)):
            case = f"{name}-{label}"
            with tempfile.TemporaryDirectory() as tmp, server(
                binary.resolve(), Path(tmp) / "data", out / (case + ".log"), reference
            ) as (_, port):
                report = (retired(port, reference, at) if label == "retired" else
                          paired(port, slots, batches, label == "range-1", at))
            result["cases"][case] = report
            save(out / "receipt.json", result)
            print(case, "pass" if report["passed"] else "fail", flush=True)
    return int(not all(row["passed"] for row in result["cases"].values()))


if __name__ == "__main__":
    raise SystemExit(main())

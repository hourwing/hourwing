#!/usr/bin/env python3
"""Freeze one finite gauge slice via GET, then replay it on fresh storage and gateway processes."""

import argparse
from contextlib import contextmanager
import hashlib
import http.client
import json
import math
import os
from pathlib import Path
import re
import runpy
import struct
import subprocess
import tempfile
import time
from urllib.parse import urlencode

from wire import field, snappy_literal, varint

bench = runpy.run_path(str(Path(__file__).with_name("storage-windows.py")))
latency, guard, counters = (bench[k] for k in ("latency", "guard", "counters"))
LIMIT = 16 * 1024**2


def digest(x):
    encoded = json.dumps(x, sort_keys=True, separators=(",", ":"), allow_nan=False)
    return hashlib.sha256(encoded.encode()).hexdigest()


def read(port, path):
    guard()
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=15)
    try:
        conn.request("GET", path)
        response = conn.getresponse()
        if response.status != 200:
            raise RuntimeError(f"GET failed with HTTP {response.status}")
        data = response.read(LIMIT + 1)
        if len(data) > LIMIT:
            raise RuntimeError("response exceeds 16 MiB")
        return data
    finally:
        conn.close()


def route(spec):
    scope = spec["scope"]
    if not re.fullmatch(r"[a-zA-Z0-9_:-]+", scope):
        raise ValueError("invalid scope")
    return f"/r/{scope}/api/v1/"


def selector(spec, extra=None):
    terms = [spec["match"]]
    if extra is not None:
        terms.append((spec["identity"], extra))
    filters = ",".join(f"{k}={json.dumps(v, ensure_ascii=False)}" for k, v in terms)
    return spec["metric"] + "{" + filters + "}"


def export(port, spec):
    params = {
        "match[]": selector(spec),
        "start": spec["end"] - spec["seconds"],
        "end": spec["end"],
    }
    data = read(port, route(spec) + "export?" + urlencode(params))
    series = {}
    for line in data.splitlines():
        d = json.loads(line)
        labels = d["metric"]
        key = tuple(sorted(labels.items()))
        assert labels["__name__"] == spec["metric"]
        assert labels.get(spec["match"][0]) == spec["match"][1]
        assert all(labels[k] for k in [*spec["by"], spec["identity"]])
        points = series.setdefault(key, {})
        for ts, value in zip(d["timestamps"], d["values"], strict=True):
            assert isinstance(ts, int) and ts not in points and math.isfinite(value)
            assert params["start"] * 1000 <= ts <= params["end"] * 1000
            points[ts] = float(value)
    rows = [[dict(k), sorted(v.items())] for k, v in sorted(series.items()) if v]
    if not 1 <= len(rows) <= 16384:
        raise ValueError(f"expected 1..16384 series, got {len(rows)}")
    return rows


def cases(spec, rows, *, kind_filter=None, fixed_id=None):
    # PromQL range selectors exclude the exact left boundary.
    start = (spec["end"] - spec["seconds"]) * 1000
    active = [
        (labels, max(v for ts, v in points if ts > start))
        for labels, points in rows
        if points[-1][0] > start
    ]
    ids = [labels[spec["identity"]] for labels, _ in active]
    if (not active and fixed_id is None) or len(set(ids)) != len(ids):
        raise ValueError("choose a label that uniquely identifies the selected series")
    for kind in ("grouped", "unique", "selective"):
        if kind_filter and kind_filter != kind:
            continue
        by = [spec["identity"]] if kind == "unique" else spec["by"]
        only = (fixed_id or ids[0]) if kind == "selective" else None
        expr = f"max by ({','.join(by)}) (max_over_time({selector(spec, only)}[{spec['seconds']}s]))"
        url = route(spec) + "query?" + urlencode(dict(query=expr, time=spec["end"]))
        groups = {}
        for labels, value in active:
            if only is None or labels[spec["identity"]] == only:
                key = tuple(sorted((k, labels[k]) for k in by))
                groups[key] = max(groups.get(key, value), value)
        yield kind, url, [(key, v) for key, v in sorted(groups.items())]


def verify(data, expected, end):
    response = json.loads(data)
    assert (
        response["status"] == "success"
        and not response.get("warnings")
        and not response.get("infos")
    )
    assert response["data"]["resultType"] == "vector"
    actual = []
    for row in response["data"]["result"]:
        ts, value = row["value"]
        assert ts == end
        actual.append((tuple(sorted(row["metric"].items())), float(value)))
    assert sorted(actual) == expected, "wrong labels, values or multiplicity"


def capture(args):
    match = args.match.split("=", 1)
    by = args.by.split(",")
    if (
        len(match) != 2
        or not match[1]
        or args.identity == match[0]
        or len(set(by)) != len(by)
    ):
        raise ValueError(
            "supply an exact non-empty match, unique grouping labels and a separate ID"
        )
    for name in (args.metric, match[0], args.identity, *by):
        if not re.fullmatch("[a-zA-Z_][a-zA-Z_0-9]*", name):
            raise ValueError("invalid metric or label name")
    if not 1 <= args.seconds <= 86400 or not args.seconds < args.end < time.time():
        raise ValueError("select a completed interval of at most one day")
    spec = dict(
        scope=args.scope,
        metric=args.metric,
        match=match,
        by=by,
        identity=args.identity,
        seconds=args.seconds,
        end=args.end,
    )
    rows = export(args.port, spec)
    reference = {}
    for kind, url, expected in cases(spec, rows):
        verify(read(args.port, url), expected, args.end)
        reference[kind] = dict(outputs=len(expected), sha256=digest(expected))
    if export(args.port, spec) != rows:
        raise RuntimeError("input changed during capture")
    info = dict(
        end=args.end,
        seconds=args.seconds,
        series=len(rows),
        points=sum(len(p) for _, p in rows),
        rows_sha256=digest(rows),
        spec_sha256=digest(spec),
        reference=reference,
    )
    with args.snapshot.open("x") as out:
        json.dump(dict(spec=spec, rows=rows, info=info), out, allow_nan=False)
    return info


def payload(rows):
    # Keep the original millisecond timestamps. The synthetic fixture uses whole seconds.
    raw = bytearray()
    for labels, points in rows:
        series = bytearray()
        for k, v in sorted(labels.items()):
            series += field(1, field(1, k.encode()) + field(2, v.encode()))
        for ts, value in points:
            series += field(
                2, b"\x09" + struct.pack("<d", value) + b"\x10" + varint(ts)
            )
        raw += field(1, series)
    return snappy_literal(raw)


def healthy(cluster):
    cluster.wait_ready(timeout_s=45)
    deadline = time.monotonic() + 45
    while time.monotonic() < deadline:
        guard()
        status = bench["rf"]["online"].status(cluster)
        if (
            len(status["nodes"]) == 3
            and all(n["healthy"] for n in status["nodes"])
            and len(status["tablets"]) == 32
            and all(
                t["primary_lease_valid"]
                and t["primary_caught_up"]
                and t["secondary_caught_up"]
                and t["primary_node"] != t["secondary_node"]
                for t in status["tablets"]
            )
        ):
            return
        time.sleep(0.25)
    raise RuntimeError("incomplete replica coverage")


@contextmanager
def isolated(binary):
    with tempfile.TemporaryDirectory(prefix="hw-frozen-") as td:
        root = Path(td)
        latency.Cluster.create(root, tablets=32)
        cluster = latency.Cluster(
            root,
            binary,
            2,
            server_args=["--role", "storage", "--memory-budget-mib", "512"],
        )
        try:
            cluster.launch(True, "history")
            healthy(cluster)
            for key, threads, port in zip(
                (4, 5), (2, 4), latency.free_ports(2), strict=True
            ):
                cmd = [
                    str(binary),
                    "--role",
                    "gateway",
                    "--tablet-config",
                    str(root / "cluster.json"),
                    "--peer-tls-dir",
                    str(root / "tls/gateway"),
                    "--listen",
                    f"127.0.0.1:{port}",
                    "--threads",
                    str(threads),
                    "--memory-budget-mib",
                    "512",
                ]
                with (root / f"gateway-{key}.log").open("wb") as log:
                    cluster.procs[key] = subprocess.Popen(
                        cmd, stdin=subprocess.DEVNULL, stdout=log, stderr=log
                    )
                cluster.http[key] = port
            healthy(cluster)
            yield cluster
            healthy(cluster)
        finally:
            for p in cluster.procs.values():
                if p.poll() is None:
                    p.terminate()
            codes = [
                latency.reap(p, 45)[0] if p.returncode is None else p.returncode
                for p in cluster.procs.values()
            ]
            assert not any(codes), codes


def sliding_cases(spec, rows, kind, trials, advance):
    # Hold the expression (including the selected ID) fixed, even if an
    # evaluation returns no samples. Only the event time moves.
    width = spec["seconds"] - trials * advance
    lower = (spec["end"] - spec["seconds"]) * 1000
    fixed_id = next(
        labels[spec["identity"]] for labels, points in rows if points[-1][0] > lower
    )
    for i in range(trials + 1):
        end = spec["end"] - (trials - i) * advance
        current = dict(spec, end=end, seconds=width)
        clipped = []
        for labels, points in rows:
            within = [
                (ts, v) for ts, v in points if (end - width) * 1000 < ts <= end * 1000
            ]
            if within:
                clipped.append((labels, within))
        _, url, expected = next(
            cases(current, clipped, kind_filter=kind, fixed_id=fixed_id)
        )
        yield url, expected, end


def measure(port, url, expected, end, trials, moving=None):
    outputs = []
    references = []

    def sample():
        path, answer, timestamp = next(moving) if moving else (url, expected, end)
        guard()
        started = time.monotonic()
        data = read(port, path)
        elapsed = (time.monotonic() - started) * 1000
        verify(data, answer, timestamp)
        if moving:
            outputs.append(len(answer))
            references.append(digest(answer))
        return elapsed

    def delta(after, before):
        changes = {k: v - before[k] for k, v in after.items()}
        assert changes["rejected"] == 0 and all(v >= 0 for v in changes.values())
        return changes

    initial = counters(port)
    first = sample()
    before = counters(port)
    samples = [sample() for _ in range(trials)]
    changes = delta(counters(port), before)
    if "plan_storage" in changes:
        assert sum(v for k, v in changes.items() if k.startswith("plan_")) == trials
        assert changes["pushed"] + changes["declined"] == changes["plan_storage"]
    total = sum(changes[k] for k in ("partial", "verify", "raw"))
    assert total > 0
    result = dict(
        warmup=dict(us=round(first * 1000), changes=delta(before, initial)),
        completed=trials,
        queries=bench["summarize"](samples),
        changes=changes,
        body_bytes_per_query=total / trials,
    )
    if moving:
        result.update(
            outputs_including_first=outputs,
            distinct_answers=len(set(references)),
            answers_sha256=digest(references),
        )
    return result


def replay(args):
    guard()
    work = json.loads(args.snapshot.read_text())
    spec, rows, info = work["spec"], work["rows"], work["info"]
    assert digest(rows) == info["rows_sha256"] and digest(spec) == info["spec_sha256"]
    if (
        args.advance_seconds < 0
        or args.advance_seconds * args.trials >= spec["seconds"]
    ):
        raise ValueError("the initial window must fit inside the snapshot")
    binary = args.binary.resolve()
    report = dict(
        snapshot=info,
        binary_sha256=bench["rf"]["history"]["digest"](binary),
        trials=args.trials,
    )
    if args.advance_seconds:
        report.update(
            advance_seconds=args.advance_seconds,
            window_seconds=spec["seconds"] - args.trials * args.advance_seconds,
        )
    with isolated(binary) as cluster:
        writer, reader = cluster.http[4], cluster.http[5]
        for first in range(0, len(rows), 64):
            guard()
            bench["call"](
                writer, route(spec) + "write", payload(rows[first : first + 64])
            )
        healthy(cluster)
        assert digest(export(reader, spec)) == info["rows_sha256"], (
            "reimport changed sample data"
        )
        for kind, url, expected in cases(spec, rows):
            assert digest(expected) == info["reference"][kind]["sha256"]
            moving = (
                sliding_cases(spec, rows, kind, args.trials, args.advance_seconds)
                if args.advance_seconds
                else None
            )
            report[kind] = measure(
                reader, url, expected, spec["end"], args.trials, moving
            )
    return report


def main():
    if not __debug__:
        raise RuntimeError("run with assertions enabled")
    parser = argparse.ArgumentParser(description=__doc__)
    actions = parser.add_subparsers(required=True)
    fetch = actions.add_parser("capture", help="GET only. Keep the snapshot private.")
    fetch.set_defaults(run=capture)
    fetch.add_argument("port", type=int)
    fetch.add_argument("snapshot", type=Path)
    for name in ("scope", "metric", "match", "by", "identity"):
        fetch.add_argument("--" + name, required=True)
    for name in ("end", "seconds"):
        fetch.add_argument("--" + name, required=True, type=int)
    play = actions.add_parser("replay", help="reimport on new loopback nodes only")
    play.set_defaults(run=replay)
    play.add_argument("binary", type=Path)
    play.add_argument("snapshot", type=Path)
    play.add_argument("--trials", type=int, default=100)
    play.add_argument(
        "--advance-seconds",
        type=int,
        default=0,
        help="advance event time per query, using the remaining interval as the window",
    )
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    if getattr(args, "trials", 1) < 1:
        parser.error("trials must be positive")
    os.umask(0o077)
    with args.out.open("x") as f:
        json.dump(args.run(args), f, allow_nan=False)
        f.write("\n")


if __name__ == "__main__":
    main()

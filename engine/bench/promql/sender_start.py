#!/usr/bin/env python3
"""Use official Prometheus RW2 to verify storage and query of start timestamps."""
import argparse
from contextlib import contextmanager
from decimal import Decimal
from pathlib import Path
import re
import socket
import subprocess
import sys
import time
from urllib.parse import urlencode

from native_histogram import PIN, READ, checkpoint, exchange, identity, keep_image, layout, request, require, save, server, sha
import native_histogram_wire as wire
from replay import number, seconds
from sender_acceptance import (
    IGNORED_TRANSPORT_HEADERS, OFFICIAL_SHA, Transfer, compare, handler, listening,
)
import sender_fixture as base
from sender_recovery import (
    DAY_MS, MERGE_PATH, Batch, deliver, parse_json, part_names, split_batches, stop, wal_bytes,
)
import sender_start_fixture as fixture


@contextmanager
def prometheus(binary, out, config, receiver=False):
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    argv = [binary, f"--config.file={config}", f"--storage.tsdb.path={out / 'tsdb'}",
            f"--web.listen-address=127.0.0.1:{port}", f"--enable-feature={fixture.FEATURES}"]
    if receiver:
        argv += ["--web.enable-remote-write-receiver",
                 f"--web.remote-write-receiver.accepted-protobuf-messages={base.PROTOS['rw2']}"]
    save(out / "argv.json", list(map(str, argv)))
    with (out / "prometheus.log").open("wb") as log:
        proc = subprocess.Popen(argv, stdout=log, stderr=log)
        try:
            deadline = time.monotonic() + 15
            while time.monotonic() < deadline:
                require(proc.poll() is None, f"Prometheus exited, see {log.name}")
                try:
                    if request(port, "GET", "/-/ready")[0] == 200:
                        break
                except OSError:
                    pass
                time.sleep(0.025)
            else:
                raise ValueError(f"Prometheus readiness timeout, see {log.name}")
            yield port
        finally:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=5)
            require(proc.returncode == 0, f"Prometheus exited {proc.returncode}, see {log.name}")


class StartTransfer(Transfer):
    def __init__(self, out, times, target):
        super().__init__(out, "rw2", times, target)
        self.expected = {(name, None) for name in fixture.NAMES}

    def check_payload(self, rows):
        points = []
        for row in rows:
            labels = tuple(map(tuple, row["labels"]))
            name = dict(labels)["__name__"]
            require(name in fixture.NAMES, f"unexpected outbound series {dict(labels)}; check custom fallback")
            job = "sender-classic" if name == fixture.CUSTOM else "sender-native"
            require(dict(labels) == {"__name__": name, "instance": "fixture", "job": job},
                    f"unexpected outbound labels {labels}")
            for kind in ("samples", "histograms"):
                for point in row[kind]:
                    fixture.check(name, kind, point, self.times)
                    points.append((labels, kind, point))
        return points


SHORT_RANGE_MS = 950
DISABLE_START = {"X-Prometheus-Use-Start-Timestamps": "false"}


def expressions():
    for name in fixture.NAMES:
        yield f"select-{name}", name
        yield f"start-{name}", f"start_timestamp({name})"
        yield f"rate-{name}", f"rate({name}[4s])"
        yield f"short-rate-{name}", f"rate({name}[{SHORT_RANGE_MS}ms])"
        yield f"increase-{name}", f"increase({name}[4s])"
        yield f"resets-{name}", f"resets({name}[4s])"
        if name != fixture.COUNTER:
            yield f"count-{name}", f"histogram_count({name})"
            yield f"quantile-{name}", f"histogram_quantile(0.65, {name})"


def query_variants():
    for label, expression in expressions():
        yield label, expression, None
        if label.startswith(("start-", "rate-", "short-rate-", "increase-")):
            yield f"st-disabled-{label}", expression, DISABLE_START


def observe(out, port, times):
    out.mkdir()
    names = (*fixture.NAMES, *(fixture.CUSTOM + suffix for suffix in base.CLASSIC_SUFFIXES))
    queries = [(times[0], times[-1], name) for name in names]
    queries += [(ts, ts, name) for ts in times for name in fixture.NAMES]
    rr = wire.read_request(queries)
    (out / "remote-read.request.snappy").write_bytes(rr)
    save(out / "read-queries.json", queries)
    status, headers, data = exchange(out, "remote-read", port, "POST", "/api/v1/read", rr, READ)
    remote = {"status": status, "content_type": headers.get("content-type"),
              "content_encoding": headers.get("content-encoding")}
    try:
        if status == 200:
            remote["results"] = wire.read_response(data)
        else:
            remote["body"] = data.decode(errors="replace")
    except ValueError as exc:
        remote["decode_error"] = str(exc)
    observed = {"remote-read": remote}
    for label, expression, query_headers in query_variants():
        for ranged in (False, True):
            key = ("range-" if ranged else "instant-") + label
            params = {"query": expression}
            if ranged:
                params.update(start=seconds(times[0]), end=seconds(times[-1]), step=seconds(base.STEP_MS))
            else:
                params["time"] = seconds(times[-1])
            endpoint = "query_range" if ranged else "query"
            status, _, body = exchange(out, key, port, "GET", f"/api/v1/{endpoint}?{urlencode(params)}",
                                       headers=query_headers)
            try:
                value = parse_json(out / f"{key}.body")
            except ValueError:
                value = body.decode(errors="replace")
            observed[key] = {"status": status, "body": value}
    save(out / "observed.json", observed)
    return observed


def outbound_read(transfer, out):
    queries = parse_json(out / "read-queries.json")
    result = []
    for lo, hi, name in queries:
        grouped = {}
        for (labels, ts), (kind, point) in sorted(transfer.points.items()):
            if lo <= ts <= hi and dict(labels)["__name__"] == name:
                row = grouped.setdefault(labels, {"labels": list(map(list, labels)),
                                                  "samples": [], "histograms": []})
                row[kind].append({k: v for k, v in point.items() if k != "start_timestamp_ms"})
        result.append(list(grouped.values()))
    return result


def check_st(observed, times):
    errors = {}
    for name in fixture.NAMES:
        for kind, key, expected_stages in (
            ("values", f"range-start-{name}", range(len(times))),
            ("value", f"instant-start-{name}", (len(times) - 1,)),
        ):
            expected = [(times[i], fixture.start(name, times, i)) for i in expected_stages]
            try:
                rows = observed[key]["body"]["data"]["result"]
                require(len(rows) == 1, "expected one series")
                values = rows[0][kind] if kind == "values" else [rows[0][kind]]
                actual = [(Decimal(str(t)) * 1000, Decimal(st) * 1000) for t, st in values]
                require(actual == expected, f"millisecond mismatch: expected {expected}, got {actual}")
            except (ValueError, KeyError, TypeError, ArithmeticError) as exc:
                errors[key] = str(exc)
    return errors


def validate_oracle(oracle, times):
    for key, result in oracle.items():
        if key == "remote-read":
            continue
        value = result["body"]
        require(result["status"] == 200 and value["status"] == "success", f"oracle failed {key}: {value}")
        require(value["data"]["resultType"] == ("matrix" if key.startswith("range-") else "vector"),
                f"oracle type differs for {key}")
    require(not (errors := check_st(oracle, times)), f"official start_timestamp oracle: {errors}")
    for name in fixture.NAMES:
        key = "range-short-rate-" + name
        series, = oracle[key]["body"]["data"]["result"]
        points = series["values" if name == fixture.COUNTER else "histograms"]
        require([Decimal(str(t)) * 1000 for t, _ in points] == [times[0], times[2]],
                f"{key} did not distinguish single-sample windows with a usable start time")
        per_step = 11 if name == fixture.CUSTOM else 10
        for stage, (_, point) in zip((0, 2), points):
            value = point if name == fixture.COUNTER else point["count"]
            number(value, str(per_step * (stage + 1) * 1000 / SHORT_RANGE_MS))
        resets, = oracle["instant-resets-" + name]["body"]["data"]["result"]
        require(Decimal(resets["value"][1]) == 1, f"oracle did not detect the start-time reset for {name}")
        for endpoint in ("instant", "range"):
            for expression in ("start", "short-rate"):
                key = f"{endpoint}-st-disabled-{expression}-{name}"
                require(oracle[key]["body"]["data"]["result"] == [],
                        f"{key} did not suppress the start-dependent result")
        # A monotonic four-point series extrapolates one additional step
        # over the four-second window when start timestamps are disabled.
        for expression, scale in (("rate", 1), ("increase", 4)):
            key = f"instant-st-disabled-{expression}-{name}"
            row, = oracle[key]["body"]["data"]["result"]
            point = row["value"][1] if name == fixture.COUNTER else row["histogram"][1]["count"]
            number(point, str(per_step * scale))


def send(args, out, target, times):
    out.mkdir()
    for name in ("outbound", "exposition", "sender"):
        (out / name).mkdir()
    start_rows = [{"timestamp_ms": ts, "start_timestamps_ms": {
        name: fixture.start(name, times, stage) for name in fixture.NAMES}}
                  for stage, ts in enumerate(times)]
    save(out / "exposition" / "expected-timestamps.json", start_rows)
    for stage in range(len(times)):
        for path in ("/native", "/classic"):
            (out / "exposition" / f"{stage}-{path[1:]}.pb").write_bytes(fixture.scrape(path, times, stage))
    transfer = StartTransfer(out, times, target)
    try:
        with listening(handler(transfer)) as relay:
            config = out / "sender" / "prometheus.yml"
            config.write_text(base.config("rw2", relay, relay))
            with prometheus(args.prometheus, out / "sender", config) as port:
                transfer.wait()
                oracle = observe(out / "sender-local", port, times)
    finally:
        save(out / "transfer-summary.json", transfer.summary())
    require(not transfer.failures, f"sender failed: {transfer.failures}")
    expected_count = len(times) * len(fixture.NAMES)
    require(len(transfer.points) == expected_count, "sender point count differs")
    raw = outbound_read(transfer, out / "sender-local")
    save(out / "outbound-as-sampled-read.json", raw)
    save(out / "outbound-start-timestamps.json", [
        {"labels": labels, "timestamp_ms": ts, "start_timestamp_ms": point["start_timestamp_ms"], "kind": kind}
        for (labels, ts), (kind, point) in sorted(transfer.points.items())
    ])
    return oracle, raw


def verify(out, port, times, oracle, raw, strict):
    seen = observe(out, port, times)
    errors = compare(out, oracle, seen, raw, strict)
    exact = check_st(seen, times)
    if exact:
        errors["exact-start-milliseconds"] = exact
    save(out / "comparisons.json", errors)
    return errors



def captured_batches(out, times):
    decoder = StartTransfer(out, times, None)
    batches = []
    for capture in sorted((out / "outbound").iterdir()):
        body_file = capture / "request.snappy"
        body = body_file.read_bytes()
        digest = sha(body_file)
        ack = parse_json(capture / "receiver.http.json")
        require(ack["status"] == 204 and ack["request_sha256"] == digest,
                f"unacknowledged captured bytes: {capture}")
        headers = parse_json(capture / "request.headers.json")
        headers = {key: val for key, val in headers.items() if key.lower() not in IGNORED_TRANSPORT_HEADERS}
        decoded = base.decode_request("rw2", body)
        points = {(labels, point["timestamp_ms"]): (kind, point)
                  for labels, kind, point in decoder.check_payload(decoded["series"])}
        batches.append(Batch(str(capture.relative_to(out)), headers, body, digest, points))
    return batches


def reopen(out, binary, db, times, oracle, raw, parts, wal):
    keep_image(db, out, "stopped-image")
    log = out / "reopen.log"
    with server(binary, db, log) as (_, port):
        stats = re.search(r"(\d+) disk parts, (\d+) staged rows replayed", log.read_text())
        require(stats is not None, f"missing reopen counters: {log}")
        seen = tuple(map(int, stats.groups()))
        save(out / "reopen-counters.json", {"disk_parts": seen[0], "staged_rows_replayed": seen[1]})
        require(seen == (parts, wal), f"reopen parts/WAL rows {seen}, expected {(parts, wal)}")
        return verify(out / "reopen", port, times, oracle, raw, strict=True)


def checkpoint_case(out, binary, batches, times, oracle, raw):
    out.mkdir()
    db = out / "db"
    with server(binary, db, out / "first.log") as (proc, port):
        deliver(out / "replay", port, "rw2", batches)
        before = layout(db)
        save(out / "disk-before-checkpoint.json", before)
        require(not part_names(before), "unexpected part before explicit checkpoint")
        after = checkpoint(out, port, db, before)
        require(len(part_names(after)) == 1, "checkpoint must produce exactly one part")
        stop(proc, out)
    require(layout(db) == after, "disk layout changed before SIGKILL")
    return {"reopen": reopen(out, binary, db, times, oracle, raw, 1, 0)}


def wal_case(out, binary, batches, times, oracle, raw):
    out.mkdir()
    db = out / "db"
    with server(binary, db, out / "first.log") as (proc, port):
        before = layout(db)
        save(out / "disk-before-write.json", before)
        deliver(out / "replay", port, "rw2", batches)
        acked = layout(db)
        save(out / "disk-after-ack.json", acked)
        require("MANIFEST" in before and before["MANIFEST"] == acked.get("MANIFEST")
                and not part_names(before) and not part_names(acked) and wal_bytes(acked) > wal_bytes(before),
                "expected acknowledged WAL growth, unchanged manifest, and no parts")
        stop(proc, out)
    require(layout(db) == acked, "disk layout changed before SIGKILL")
    return {"reopen": reopen(out, binary, db, times, oracle, raw, 0, len(times) * len(fixture.NAMES))}


def merge_case(out, binary, batches, times, oracle, raw):
    out.mkdir()
    db = out / "db"
    boundary, groups = split_batches(batches, times)
    save(out / "replay-plan.json", {"boundary_ms": boundary, "groups": [
        [{"source": batch.source, "sha256": batch.digest, "timestamps_ms": batch.bounds()}
         for batch in group] for group in groups
    ]})
    with server(binary, db, out / "first.log") as (proc, port):
        inputs = set()
        for i, group in enumerate(groups, 1):
            step = out / f"group-{i}"
            step.mkdir()
            deliver(step / "replay", port, "rw2", group)
            before = layout(db)
            save(step / "disk-before-checkpoint.json", before)
            require(part_names(before) == inputs, "unexpected parts before checkpoint")
            after = checkpoint(step, port, db, before)
            new_parts = part_names(after)
            require(len(new_parts) == i and inputs < new_parts
                    and all(before[name] == after[name] for name in inputs),
                    "checkpoint must add exactly one part")
            inputs = new_parts
        errors = {"before-merge": verify(out / "before-merge", port, times, oracle, raw, strict=True)}
        status, _, body = exchange(out, "merge", port, "POST", MERGE_PATH)
        merged = layout(db)
        save(out / "disk-after-merge.json", merged)
        require(status == 200, f"POST {MERGE_PATH} returned HTTP {status}: {body!r}")
        final = part_names(merged)
        require(len(final) == 1 and not final & inputs and merged.get("MANIFEST") != after.get("MANIFEST"),
                "merge did not replace the two checkpoint parts")
        errors["after-merge"] = verify(out / "after-merge", port, times, oracle, raw, strict=True)
        stop(proc, out)
    require(layout(db) == merged, "disk layout changed before SIGKILL")
    errors["reopen"] = reopen(out, binary, db, times, oracle, raw, 1, 0)
    return errors


def record(results, phase, work):
    try:
        comparisons = work()
        results[phase] = {"status": "mismatch" if any(comparisons.values()) else "pass",
                          "comparisons": comparisons}
    except (OSError, RuntimeError, ValueError, KeyError, TypeError, IndexError, subprocess.SubprocessError) as exc:
        results[phase] = {"status": "failed", "error": str(exc)}


def candidate_cases(args, results, times):
    root = args.output
    direct = root / "direct"
    direct.mkdir()
    db = direct / "db"
    with server(args.binary, db, direct / "first.log") as (_, port):
        sent = root / "sent"
        oracle, raw = send(args, sent, port, times)
        validate_oracle(oracle, times)
        live = verify(direct / "live", port, times, oracle, raw, strict=True)
    closed = layout(db)
    save(direct / "disk-after-graceful-close.json", closed)

    def direct_results():
        parts = len(part_names(closed))
        require(parts > 0, "the real sender database has no parts after graceful close")
        return {"live": live, "reopen": reopen(direct, args.binary, db, times, oracle, raw, parts, 0)}

    record(results, "direct", direct_results)
    batches = captured_batches(sent, times)
    # The real scrape run can outlast Hourwing's background checkpoint interval.
    # Each replay starts from an empty store so its recovery checks can identify
    # the disk state created by the explicit operations.
    record(results, "captured-checkpoint", lambda: checkpoint_case(
        root / "captured-checkpoint", args.binary, batches, times, oracle, raw))
    record(results, "captured-wal", lambda: wal_case(root / "captured-wal", args.binary, batches, times, oracle, raw))
    record(results, "captured-merge", lambda: merge_case(root / "captured-merge", args.binary, batches, times, oracle, raw))

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--prometheus", type=Path, required=True)
    parser.add_argument("--prometheus-sha256", default=OFFICIAL_SHA)
    parser.add_argument("--binary", type=Path, help="omit for the official preparation control")
    parser.add_argument("--binary-sha256")
    parser.add_argument("--commit", help="full candidate revision or source snapshot base")
    parser.add_argument("--source-snapshot", type=Path, help="sealed source artifact or build manifest")
    parser.add_argument("--output", type=Path, required=True, help="new evidence directory")
    args = parser.parse_args()
    if len({bool(args.binary), bool(args.binary_sha256), bool(args.commit)}) != 1:
        parser.error("--binary, --binary-sha256 and --commit must be supplied together")
    if args.source_snapshot and not args.binary:
        parser.error("--source-snapshot requires --binary")
    args.prometheus = args.prometheus.resolve(strict=True)
    args.output = args.output.resolve()
    prom = identity(args.prometheus, PIN, args.prometheus_sha256)
    candidate = None
    if args.binary:
        args.binary = args.binary.resolve(strict=True)
        candidate = identity(args.binary, args.commit, args.binary_sha256)
        if args.source_snapshot:
            source = args.source_snapshot.resolve(strict=True)
            candidate["source_snapshot"] = {"path": str(source), "sha256": sha(source)}
    version = subprocess.check_output([args.prometheus, "--version"], stderr=subprocess.STDOUT, text=True)
    require("version 3.16.0 " in version and PIN in version, "wrong Prometheus version")
    anchor = (int(time.time()) + 60) * 1000 + 123
    if anchor // DAY_MS != (anchor + (base.STAGES - 1) * base.STEP_MS) // DAY_MS:
        anchor = (anchor // DAY_MS + 1) * DAY_MS + 123
    times = [anchor + i * base.STEP_MS for i in range(base.STAGES)]
    args.output.mkdir()
    (args.output / "prometheus-version.txt").write_text(version)
    results = {}
    try:
        if args.binary:
            candidate_cases(args, results, times)
        else:
            reference = args.output / "reference"
            reference.mkdir()
            config = reference / "prometheus.yml"
            config.write_text("{}\n")
            with prometheus(args.prometheus, reference, config, receiver=True) as port:
                sent = args.output / "sent"
                oracle, raw = send(args, sent, port, times)
                validate_oracle(oracle, times)
                record(results, "official-receiver", lambda: {
                    "live": verify(args.output / "official-receiver", port, times, oracle, raw, strict=False),
                })
    except (OSError, RuntimeError, ValueError, KeyError, TypeError, IndexError, subprocess.SubprocessError) as exc:
        results["candidate-run" if args.binary else "oracle"] = {"status": "failed", "error": str(exc)}
    src = Path(__file__).resolve().parent
    scripts = ("sender_start.py", "sender_start_fixture.py", "sender_fixture.py", "sender_acceptance.py",
               "sender_recovery.py", "native_histogram.py", "native_histogram_wire.py", "replay.py", "compatibility.py")
    save(args.output / "receipt.json", {
        "kind": "official-rw2-start-timestamp-acceptance" if args.binary else "official-rw2-start-timestamp-preparation",
        "prometheus": prom, "candidate": candidate, "features": fixture.FEATURES,
        "query_override": DISABLE_START, "timestamps_ms": times, "results": results,
        "scripts": {name: sha(src / name) for name in scripts},
        "files": layout(args.output),
    })
    for phase, result in results.items():
        print(f"{phase}: {result}")
    return int(any(result["status"] != "pass" for result in results.values()))


if __name__ == "__main__":
    sys.exit(main())

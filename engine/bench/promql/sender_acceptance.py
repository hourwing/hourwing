#!/usr/bin/env python3
"""Exercise Hourwing with actual Prometheus v3.16.0 scrapes and remote_write."""
import argparse
from collections import Counter
from contextlib import contextmanager, nullcontext
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import re
import signal
import socket
import subprocess
import sys
from threading import Condition, Thread
import time
from urllib.parse import urlencode

from native_histogram import (
    PIN, READ, checkpoint, exchange, identity, keep_image, layout,
    request, require, save, server, sha, wire_differences,
)
import native_histogram_wire as wire
from replay import compare_result, seconds
import sender_fixture as fixture


WRITE_PATH = "/api/v1/write"
OFFICIAL_SHA = "e960a36cda925c12880efdc162de79cc47d6be63f4c18e6b16a8dfb5c86c437e"
IGNORED_TRANSPORT_HEADERS = {"host", "connection", "content-length", "transfer-encoding"}


@contextmanager
def listening(handler):
    with ThreadingHTTPServer(("127.0.0.1", 0), handler) as httpd:
        worker = Thread(target=httpd.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
        worker.start()
        try:
            yield httpd.server_port
        finally:
            httpd.shutdown()
            worker.join()


@contextmanager
def prometheus(binary, out, config, receiver_mode=None, *, features=()):
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    argv = [binary, f"--config.file={config}", f"--storage.tsdb.path={out / 'tsdb'}",
            f"--web.listen-address=127.0.0.1:{port}"]
    if receiver_mode is not None:
        argv += ["--web.enable-remote-write-receiver",
                 f"--web.remote-write-receiver.accepted-protobuf-messages={fixture.PROTOS[receiver_mode]}"]
    if features:
        argv.append("--enable-feature=" + ",".join(features))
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


class Transfer:
    def __init__(self, out, mode, times, target):
        self.out, self.mode, self.times, self.target = out, mode, times, target
        self.stage = 0
        self.cv = Condition()
        self.capture_count = 0
        self.failures = []
        self.expected = fixture.expected_series(mode)
        self.points = {}
        self.scrapes = Counter()

    def expose(self, path, accept):
        require("proto=io.prometheus.client.MetricFamily" in accept, f"unexpected scrape Accept: {accept}")
        with self.cv:
            stage = self.stage
            self.scrapes[(path, stage)] += 1
            if self.scrapes[(path, stage)] > 1:
                return b""
        return (self.out / "exposition" / f"{stage}-{path[1:]}.pb").read_bytes()

    def relay(self, body, headers):
        with self.cv:
            self.capture_count += 1
            capture = self.out / "outbound" / f"{self.capture_count:03}"
            capture.mkdir()
        (capture / "request.snappy").write_bytes(body)
        save(capture / "request.headers.json", headers)
        expected_type = "application/x-protobuf"
        if self.mode == "rw2":
            expected_type += ";proto=" + fixture.PROTOS[self.mode]
        lower = {name.lower(): value for name, value in headers.items()}
        require((lower.get("content-type"), lower.get("content-encoding"),
                 lower.get("x-prometheus-remote-write-version")) ==
                (expected_type, "snappy", fixture.VERSIONS[self.mode]), f"unexpected write headers in {capture}")
        require(lower.get("user-agent") == "Prometheus/3.16.0", f"unexpected sender in {capture}")
        decoded = fixture.decode_request(self.mode, body)
        save(capture / "decoded.json", decoded)
        points = self.check_payload(decoded["series"])
        forwarded = {name: value for name, value in headers.items()
                     if name.lower() not in IGNORED_TRANSPORT_HEADERS}
        status, received, reply = exchange(capture, "receiver", self.target, "POST", WRITE_PATH, body, forwarded)
        require(status == 204, f"receiver returned HTTP {status} for {capture}: {reply.decode(errors='replace')}")
        counts = Counter(kind for _, kind, _ in points)
        if self.mode == "rw2":
            for category in ("samples", "histograms", "exemplars"):
                header = f"x-prometheus-remote-write-{category}-written"
                require(received.get(header) == str(counts[category]),
                        f"{capture} reports {header}={received.get(header)!r}, wanted {counts[category]}")
        with self.cv:
            for labels, kind, point in points:
                key = (labels, point["timestamp_ms"])
                require(key not in self.points, f"duplicate outbound point: {key}")
                self.points[key] = (kind, point)
            self.cv.notify_all()
        return status, received, reply

    def check_payload(self, rows):
        points = []
        for row in rows:
            labels = tuple(map(tuple, row["labels"]))
            name, bound = fixture.series_selector(labels)
            require((name, bound) in self.expected,
                    f"unexpected outbound series {dict(labels)} in {self.mode}; check for classic fallback")
            label_map = dict(labels)
            wanted_job = "sender-classic" if name.startswith(fixture.CLASSIC) else "sender-native"
            wanted_keys = {"__name__", "job", "instance"} | ({"le"} if bound is not None else set())
            require(label_map.keys() == wanted_keys and label_map["job"] == wanted_job
                    and label_map["instance"] == "fixture", f"unexpected outbound labels: {label_map}")
            for kind in ("samples", "histograms"):
                for point in row[kind]:
                    require(point["timestamp_ms"] in self.times, f"unexpected scrape timestamp: {point}")
                    stage = self.times.index(point["timestamp_ms"])
                    fixture.check_point(name, bound, stage, kind, point)
                    require(point.get("start_timestamp_ms", 0) == 0, "unexpected start timestamp")
                    points.append((labels, kind, {k: v for k, v in point.items() if k != "start_timestamp_ms"}))
        return points

    def fail(self, error):
        with self.cv:
            self.failures.append(str(error))
            self.cv.notify_all()

    def wait(self):
        with self.cv:
            for stage, ts in enumerate(self.times):
                self.cv.wait_for(lambda: self.failures or self.selectors(ts) == self.expected, timeout=12)
                require(not self.failures, "; ".join(self.failures))
                seen = self.selectors(ts)
                missing = sorted(self.expected - seen)
                require(not missing, f"stage {stage} missing outbound {missing}; check for classic fallback")
                self.stage = min(stage + 1, len(self.times) - 1)

    def selectors(self, ts):
        return {fixture.series_selector(labels) for labels, point_ts in self.points if point_ts == ts}

    def summary(self):
        with self.cv:
            return {"batches": self.capture_count, "points": dict(Counter(kind for kind, _ in self.points.values())),
                    "failures": list(self.failures), "scrapes": [
                        {"path": path, "stage": stage, "count": count}
                        for (path, stage), count in sorted(self.scrapes.items())
                    ]}


def handler(transfer):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def reply(self, status, headers, body):
            self.send_response(status)
            for name, value in headers.items():
                if name.lower() not in IGNORED_TRANSPORT_HEADERS | {"date", "server"}:
                    self.send_header(name, value)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            if self.path not in ("/native", "/classic"):
                self.send_error(404)
                return
            try:
                body = transfer.expose(self.path, self.headers.get("Accept", ""))
                self.reply(200, {"Content-Type": fixture.EXPOSITION}, body)
            except ValueError as exc:
                transfer.fail(exc)
                self.send_error(500, str(exc))

        def do_POST(self):
            if self.path != WRITE_PATH:
                self.send_error(404)
                return
            try:
                length = int(self.headers.get("Content-Length", "0"))
                require(0 < length <= 1 << 20, f"unexpected outbound body length: {length}")
                status, headers, reply = transfer.relay(self.rfile.read(length), dict(self.headers))
                self.reply(status, headers, reply)
            except (OSError, ValueError, IndexError, KeyError) as exc:
                transfer.fail(exc)
                self.send_error(400, str(exc))
    return Handler


def read_queries(mode, times):
    names = fixture.names(mode)
    absent = ("sender_absent",)
    if mode == "rw1":
        absent += (fixture.CLASSIC,)
    else:
        absent += tuple(fixture.CLASSIC + suffix for suffix in fixture.CLASSIC_SUFFIXES)
    broad = [(times[0], times[-1], name) for name in (*names, *absent)]
    exact = [(ts, ts, name) for ts in (times[0], times[-1]) for name in names]
    return broad + exact


def queries(mode):
    names = fixture.names(mode)
    for name in names:
        yield f"selector-{name}", name
    native = (fixture.EXP, fixture.FLOAT) + ((fixture.CLASSIC,) if mode == "rw2" else ())
    for name in native:
        yield f"count-{name}", f"histogram_count({name})"
        yield f"sum-{name}", f"histogram_sum({name})"
        yield f"quantile-{name}", f"histogram_quantile(0.65, {name})"
        yield f"fraction-{name}", f"histogram_fraction(-2, 1.25, {name})"
        yield f"rate-count-{name}", f"histogram_count(rate({name}[4s]))"
    if mode == "rw1":
        yield "classic-quantile", f"histogram_quantile(0.65, {fixture.CLASSIC}_bucket)"
    yield "mixed-warning", f"sum_over_time({fixture.MIXED}[4s])"
    yield "mixed-info", f"min_over_time({fixture.MIXED}[4s])"


def observe(out, port, mode, times):
    out.mkdir()
    read_set = read_queries(mode, times)
    save(out / "read-queries.json", read_set)
    read = wire.read_request(read_set)
    (out / "remote-read.request.snappy").write_bytes(read)
    status, headers, body = exchange(out, "remote-read", port, "POST", "/api/v1/read", read, READ)
    remote = {"status": status, "content_type": headers.get("content-type"),
              "content_encoding": headers.get("content-encoding")}
    try:
        remote["results"] = wire.read_response(body) if status == 200 else body.decode(errors="replace")
    except ValueError as exc:
        remote["decode_error"] = str(exc)
    result = {"remote-read": remote}
    for label, expression in queries(mode):
        for ranged in (False, True):
            key = ("range-" if ranged else "instant-") + label
            params = {"query": expression}
            if ranged:
                params.update(start=seconds(times[0]), end=seconds(times[-1]),
                              step=seconds(fixture.STEP_MS))
            else:
                params["time"] = seconds(times[-1])
            route = "query_range" if ranged else "query"
            status, _, body = exchange(out, key, port, "GET", f"/api/v1/{route}?{urlencode(params)}")
            try:
                payload = json.loads(body)
            except ValueError:
                payload = body.decode(errors="replace")
            result[key] = {"status": status, "body": payload}
    save(out / "observed.json", result)
    return result


def as_read_results(points, mode, times):
    results = []
    for start, end, name in read_queries(mode, times):
        grouped = {}
        for (labels, ts), (kind, point) in sorted(points.items()):
            if start <= ts <= end and dict(labels)["__name__"] == name:
                series = grouped.setdefault(labels, {"labels": list(map(list, labels)),
                                                      "samples": [], "histograms": []})
                series[kind].append(point)
        results.append(list(grouped.values()))
    return results


def read_errors(out, presence, expected, actual, require_reset_hint):
    if "results" not in actual or actual["status"] != 200:
        return {"response": actual}
    if (actual["content_type"], actual["content_encoding"]) != ("application/x-protobuf", "snappy"):
        return {"headers": actual}
    differences = wire_differences(expected, actual["results"])
    reset = [diff for diff in differences if diff["field"].endswith(".reset_hint")]
    save(out / f"{presence}-reset-hints.json", reset)
    # The reference TSDB can derive a reset hint when reading a stored chunk.
    # For Hourwing, check the original hint in the separate outbound comparison.
    remaining = differences if require_reset_hint else [
        diff for diff in differences if not diff["field"].endswith(".reset_hint")
    ]
    return {"fields": remaining} if remaining else {}


def validate_reference(expected, mode):
    for key, result in expected.items():
        if key == "remote-read":
            continue
        body = result["body"]
        require(result["status"] == 200 and body["status"] == "success", f"reference failed {key}")
        data = body["data"]
        require(data["resultType"] == ("vector" if key.startswith("instant-") else "matrix"),
                f"reference result type changed for {key}")
        if "mixed-warning" not in key:
            require(data["result"], f"reference query yielded no values for {key}")
        if key.endswith("mixed-warning"):
            require(body.get("warnings"), f"reference emitted no warning for {key}")
        if key.endswith("mixed-info"):
            require(body.get("infos"), f"reference emitted no info for {key}")
    if mode == "rw2":
        rows = expected["instant-selector-" + fixture.CLASSIC]["body"]["data"]["result"]
        histogram = rows[0]["histogram"][1]
        require(histogram == {
            "count": "44", "sum": "61",
            "buckets": [[3, "-Inf", "-2", "4"], [0, "-2", "0", "8"], [0, "0.3", "1.25", "12"],
                        [0, "1.25", "4.5", "16"], [0, "4.5", "+Inf", "4"]],
        }, f"unexpected custom histogram in reference PromQL: {histogram}")


def compare(out, expected, actual, outbound, strict):
    errors = {}
    for key, want in expected.items():
        if key == "remote-read":
            continue
        got = actual[key]
        try:
            require(got["status"] == want["status"], f"HTTP {got['status']}, expected {want['status']}")
            w, g = want["body"], got["body"]
            require(g["status"] == w["status"], f"PromQL status {g['status']}, expected {w['status']}")
            kind = w["data"]["resultType"]
            require(g["data"]["resultType"] == kind, f"expected PromQL resultType {kind}, got {g['data']['resultType']}")
            compare_result(g["data"]["result"], w["data"]["result"], kind, ordered=False)
            for field in ("warnings", "infos"):
                require(sorted(g.get(field, [])) == sorted(w.get(field, [])),
                        f"{field} differ: expected {w.get(field, [])}, got {g.get(field, [])}")
        except (ValueError, KeyError, TypeError, IndexError) as exc:
            errors[key] = str(exc)
    for label, rows, hints in (
        ("sender-local", expected["remote-read"]["results"], False),
        ("outbound", outbound, strict),
    ):
        difference = read_errors(out, label, rows, actual["remote-read"], hints)
        if difference:
            errors[label] = difference
    return errors


def write_fixture(out, times):
    exposition = out / "exposition"
    exposition.mkdir()
    save(exposition / "fixture.json", {
        "timestamps_ms": times, "custom_bounds": fixture.CUSTOM_BOUNDS,
        "custom_bucket_counts_at_stage_zero": fixture.CUSTOM_COUNTS,
        "custom_sum_at_stage_zero": fixture.CUSTOM_SUM,
        "exponential_sum_at_stage_zero": fixture.EXP_SUM,
    })
    for stage, ts in enumerate(times):
        for path in ("/native", "/classic"):
            (exposition / f"{stage}-{path[1:]}.pb").write_bytes(fixture.exposition(path, ts, stage))
    (out / "outbound").mkdir()


def send(args, out, mode, times, target):
    transfer = Transfer(out, mode, times, target)
    sender = out / "sender"
    sender.mkdir()
    try:
        with listening(handler(transfer)) as relay:
            config = sender / "prometheus.yml"
            config.write_text(fixture.config(mode, relay, relay))
            with prometheus(args.prometheus, sender, config) as sender_port:
                transfer.wait()
                expected = observe(out / "sender-local", sender_port, mode, times)
                validate_reference(expected, mode)
    finally:
        save(out / "transfer-summary.json", transfer.summary())
    require(not transfer.failures, "; ".join(transfer.failures))
    outbound = as_read_results(transfer.points, mode, times)
    save(out / "outbound-as-sampled-read.json", outbound)
    errors = read_errors(out, "outbound-vs-sender-local", outbound, expected["remote-read"], False)
    return expected, outbound, errors


def run_mode(args, out, mode, times):
    out.mkdir()
    write_fixture(out, times)
    candidate = bool(args.binary)
    target = out / "target"
    target.mkdir()
    db = target / "db"
    if candidate:
        receiver = server(args.binary, db, target / "first.log")
    else:
        config = target / "prometheus.yml"
        config.write_text("{}\n")
        receiver = prometheus(args.prometheus, target, config, mode)
    with receiver as opened:
        proc, port = opened if candidate else (None, opened)
        expected, outbound, reference_errors = send(args, out, mode, times, port)
        live = out / "live"
        errors = {"sender-local": reference_errors,
                  "live": compare(live, expected, observe(live, port, mode, times), outbound, candidate)}
        save(out / "comparisons.json", errors)
        if not candidate or reference_errors or {"sender-local", "outbound"} & errors["live"].keys():
            return errors
        before = layout(db)
        save(target / "disk-before-checkpoint.json", before)
        checkpoint(target, port, db, before)
        proc.kill()
        require(proc.wait(timeout=5) == -signal.SIGKILL, "checkpointed process did not exit by SIGKILL")
        save(target / "first-exit.json", {"pid": proc.pid, "returncode": proc.returncode})
    keep_image(db, target, "checkpoint-image")
    with server(args.binary, db, target / "reopen.log") as (_, port):
        reopen = out / "reopen"
        errors["reopen"] = compare(reopen, expected, observe(reopen, port, mode, times), outbound, True)
    opened = re.search(r"(\d+) disk parts, (\d+) staged rows replayed", (target / "reopen.log").read_text())
    require(opened is not None, "missing Hourwing restart counters")
    parts, wal = map(int, opened.groups())
    save(target / "reopen-counters.json", {"disk_parts": parts, "staged_rows_replayed": wal})
    require(parts > 0 and wal == 0, f"checkpoint reopen had {parts} parts and {wal} staged rows")
    save(out / "comparisons.json", errors)
    return errors


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--prometheus", type=Path, required=True)
    parser.add_argument("--prometheus-sha256", default=OFFICIAL_SHA)
    parser.add_argument("--binary", type=Path, help="omit to verify both actual sends against an official receiver")
    parser.add_argument("--binary-sha256")
    parser.add_argument("--commit", help="full candidate source revision or base of a sealed snapshot")
    parser.add_argument("--source-snapshot", type=Path, help="sealed source artifact or build manifest")
    parser.add_argument("--anchor-ms", type=int, help="first explicit sample timestamp, Unix milliseconds")
    parser.add_argument("--mode", choices=("rw1", "rw2"), action="append")
    parser.add_argument("--output", type=Path, required=True, help="new evidence directory")
    args = parser.parse_args()
    if len({bool(args.binary), bool(args.binary_sha256), bool(args.commit)}) != 1:
        parser.error("--binary, --commit and --binary-sha256 must be supplied together")
    if args.source_snapshot and not args.binary:
        parser.error("--source-snapshot requires --binary")
    for attr in ("prometheus", "binary", "output", "source_snapshot"):
        value = getattr(args, attr)
        if value is not None:
            setattr(args, attr, value.resolve())
    evidence = {"prometheus": identity(args.prometheus, PIN, args.prometheus_sha256)}
    version = subprocess.check_output([args.prometheus, "--version"], stderr=subprocess.STDOUT, text=True)
    require(f"version 3.16.0 (branch: HEAD, revision: {PIN})" in version, "wrong Prometheus build")
    if args.binary:
        evidence["candidate"] = identity(args.binary, args.commit, args.binary_sha256)
    if args.source_snapshot:
        evidence["candidate"]["source_snapshot"] = {
            "path": str(args.source_snapshot), "sha256": sha(args.source_snapshot),
        }
    from_here = Path(__file__).resolve().parent
    scripts = ["sender_acceptance.py", "sender_fixture.py", "native_histogram.py", "native_histogram_wire.py", "replay.py"]
    if (from_here / "compatibility.py").is_file():
        scripts.append("compatibility.py")
    evidence["scripts"] = {name: sha(from_here / name) for name in scripts}
    anchor = args.anchor_ms if args.anchor_ms is not None else (int(time.time()) + 60) * 1000 + 123
    # The official WAL sender skips timestamps before it started. Prometheus
    # also limits future scrape timestamps, so use a fresh, near-future anchor.
    require(anchor > 0, "--anchor-ms must be a positive Unix timestamp")
    times = [anchor + index * fixture.STEP_MS for index in range(fixture.STAGES)]
    evidence["timestamps_ms"] = times
    evidence["kind"] = "hourwing-acceptance" if args.binary else "official-sender-preparation"
    args.output.mkdir()
    (args.output / "prometheus-version.txt").write_text(version)
    outcomes = {}
    for mode in dict.fromkeys(args.mode or fixture.PROTOS):
        out = args.output / mode
        try:
            errors = run_mode(args, out, mode, times)
            outcomes[mode] = {"status": "mismatch" if any(errors.values()) else "pass", "comparisons": errors}
        except (OSError, RuntimeError, ValueError, IndexError, KeyError, subprocess.SubprocessError) as exc:
            outcomes[mode] = {"status": "failed", "error": str(exc)}
            comparisons_path = out / "comparisons.json"
            if comparisons_path.exists():
                outcomes[mode]["comparisons"] = json.loads(comparisons_path.read_bytes())
    evidence["results"] = outcomes
    evidence["files"] = layout(args.output)
    save(args.output / "receipt.json", evidence)
    print(json.dumps(outcomes, indent=2, sort_keys=True))
    return 0 if all(result["status"] == "pass" for result in outcomes.values()) else 1


if __name__ == "__main__":
    sys.exit(main())

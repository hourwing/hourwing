#!/usr/bin/env python3
"""Black-box native histogram acceptance against an official Prometheus v3.16.0."""
import argparse
import contextlib
import datetime
import hashlib
import http.client
import json
from pathlib import Path
import re
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
from urllib.parse import urlencode

import native_histogram_wire as wire
from replay import compare_result, Difference, seconds

PIN = "e2e28adeee2c5883d000fc82aca6008cfbf7e96d"
EARLY, AT = 1700000000123, 1700000030123
SCALAR, INTEGER, FLOAT, LEGACY = ("accept_scalar", "accept_integer", "accept_float", "accept_legacy")
NAMES = (SCALAR, INTEGER, FLOAT)
HTTP_PROTO = {"Content-Type": "application/x-protobuf", "Content-Encoding": "snappy"}
WRITE = {**HTTP_PROTO, "X-Prometheus-Remote-Write-Version": "0.1.0"}
READ = {**HTTP_PROTO, "X-Prometheus-Remote-Read-Version": "0.1.0"}


def sha(path):
    digest = hashlib.sha256()
    with path.open("rb") as src:
        for block in iter(lambda: src.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def save(path, value):
    path.write_text(json.dumps(value, indent=2, ensure_ascii=False) + "\n")


def inputs():
    def series(name, **values):
        return {"labels": {"__name__": name, "job": "wire-acceptance"}, **values}

    integer = {
        "kind": "integer", "schema": 1, "zero_threshold": 0.125,
        "count": 14, "zero_count": 2, "sum": 11.375, "reset_hint": 0,
        "negative_spans": [(-1, 2)], "negative": [2, -1],
        "positive_spans": [(0, 2), (1, 1)], "positive": [3, 1, -2],
    }
    floating = {
        "kind": "float", "schema": -1, "zero_threshold": 0.0625,
        "count": 10.5, "zero_count": 1.25, "sum": 5.625, "reset_hint": 3,
        "negative_spans": [(0, 2)], "negative": [0.75, 1.5],
        "positive_spans": [(-1, 2)], "positive": [2.0, 5.0],
    }
    return {
        "mixed": [
            series(SCALAR, samples=[(EARLY, 7.25), (AT, -0.125)]),
            series(INTEGER, histograms=[(AT, integer)]),
            series(FLOAT, histograms=[(AT, floating)]),
        ],
        "legacy": [series(LEGACY, samples=[(EARLY, -3.5), (AT, 9.125)])],
    }


def request(port, method, path, body=None, headers=None):
    with contextlib.closing(http.client.HTTPConnection("127.0.0.1", port, timeout=5)) as conn:
        conn.request(method, path, body, headers or {})
        response = conn.getresponse()
        return response.status, dict(response.getheaders()), response.read()


def exchange(out, name, port, method, path, body=None, headers=None):
    status, response_headers, result = request(port, method, path, body, headers)
    (out / f"{name}.body").write_bytes(result)
    meta = {"method": method, "path": path, "request_headers": headers,
            "request_sha256": hashlib.sha256(body).hexdigest() if body is not None else None,
            "status": status, "response_headers": response_headers}
    save(out / f"{name}.http.json", meta)
    return status, {key.lower(): val for key, val in response_headers.items()}, result


@contextlib.contextmanager
def server(binary, db, logfile, prometheus=False, *, features=()):
    if prometheus:
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            port = listener.getsockname()[1]
        config = logfile.with_suffix(".yml")
        config.write_text("{}\n")
        argv = [binary, f"--config.file={config}", f"--storage.tsdb.path={db}",
                f"--web.listen-address=127.0.0.1:{port}", "--web.enable-remote-write-receiver"]
        if features:
            argv.append("--enable-feature=" + ",".join(features))
    else:
        argv = [binary, "--data-dir", db, "--listen", "127.0.0.1:0", "--threads", "1"]
        port = None
    with logfile.open("wb") as log:
        proc = subprocess.Popen(argv, stdout=log, stderr=log)
        try:
            deadline = time.monotonic() + 15
            while time.monotonic() < deadline:
                if proc.poll() is not None:
                    raise RuntimeError(f"server exited {proc.returncode}, see {logfile.name}")
                if not prometheus:
                    listening = re.search(r"hourwing: listening on 127\.0\.0\.1:(\d+)", logfile.read_text())
                    if listening:
                        port = int(listening[1])
                        break
                else:
                    try:
                        if request(port, "GET", "/-/ready")[0] == 200:
                            break
                    except (OSError, http.client.HTTPException):
                        pass
                time.sleep(0.025)
            else:
                raise RuntimeError(f"server readiness timeout, see {logfile.name}")
            yield proc, port
        finally:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=5)
                    raise RuntimeError(f"server needed forced shutdown, see {logfile.name}")
                if proc.returncode != 0:
                    raise RuntimeError(f"server close exited {proc.returncode}, see {logfile.name}")


def queries(names):
    query = [(f"selector-{name}", name, False) for name in names]
    for name in (INTEGER, FLOAT):
        if name in names:
            for key, expr in (("count", f"histogram_count({name})"),
                              ("sum", f"histogram_sum({name})"),
                              ("p95", f"histogram_quantile(0.95, {name})")):
                query.append((f"{key}-{name}", expr, False))
            query.append((f"range-{name}", name, True))
    return query


def observe(out, port, names, read):
    results = {}
    for key, expr, ranged in queries(names):
        args = {"query": expr}
        if ranged:
            args.update(start=seconds(EARLY), end=seconds(AT), step="30")
        else:
            args["time"] = seconds(AT)
        route = "query_range" if ranged else "query"
        status, _, body = exchange(out, key, port, "GET", f"/api/v1/{route}?{urlencode(args)}")
        try:
            value = json.loads(body)
        except ValueError:
            value = body.decode(errors="replace")
        results[key] = {"status": status, "body": value}
    status, headers, body = exchange(out, "remote-read", port, "POST", "/api/v1/read", read, READ)
    remote = {"status": status, "content_type": headers.get("content-type"),
              "content_encoding": headers.get("content-encoding")}
    try:
        if status == 200:
            remote["results"] = wire.read_response(body)
        else:
            remote["body"] = body.decode(errors="replace")
    except ValueError as exc:
        remote["decode_error"] = str(exc)
    results["remote-read"] = remote
    save(out / "observed.json", results)
    return results


def comparisons(expected, actual):
    errors = {}
    for key, want in expected.items():
        got = actual[key]
        try:
            if key == "remote-read":
                if got != want:
                    errors[key] = wire_differences(want, got)
                continue
            if got["status"] != want["status"]:
                raise Difference("HTTP", f"{got['status']} vs {want['status']}")
            w, g = want["body"], got["body"]
            if w["status"] != g["status"] or w["data"]["resultType"] != g["data"]["resultType"]:
                raise Difference("result type", "PromQL status or type changed")
            compare_result(g["data"]["result"], w["data"]["result"], w["data"]["resultType"], False)
            for annotation in ("warnings", "infos"):
                if sorted(w.get(annotation, [])) != sorted(g.get(annotation, [])):
                    raise Difference(annotation, f"expected {w.get(annotation, [])}, got {g.get(annotation, [])}")
        except (Difference, KeyError, TypeError, ValueError, IndexError) as exc:
            errors[key] = str(exc)
    return errors


def wire_differences(want, got, path=""):
    if type(want) is type(got):
        if isinstance(want, dict) and want.keys() == got.keys():
            return [finding for key in want
                    for finding in wire_differences(want[key], got[key], f"{path}.{key}")]
        if isinstance(want, list) and len(want) == len(got):
            return [finding for i, (w, g) in enumerate(zip(want, got))
                    for finding in wire_differences(w, g, f"{path}[{i}]")]
        if want == got:
            return []
    return [{"field": path.lstrip("."), "expected": want, "actual": got}]


def require(condition, message):
    if not condition:
        raise ValueError(message)


def view(out, label, port, names, read, expected):
    path = out / label
    path.mkdir()
    return comparisons(expected, observe(path, port, names, read))


def oracle_check(out, actual, rows, names):
    """Prevent a silently empty or lossy reference from becoming expected output."""
    remote = actual["remote-read"]
    require(remote["status"] == 200 and remote.get("content_encoding") == "snappy" and
            remote.get("content_type") == "application/x-protobuf", f"bad oracle Remote Read: {remote}")
    original = wire.read_result(wire.unsnappy(wire.write_request(rows)))
    by_name = {dict(row["labels"])["__name__"]: row for row in original}
    names_expected = [[by_name[name]] for name in names] + [[]]
    require(remote.get("results") == names_expected,
            f"upstream Remote Read changed the fixture's fields; inspect {out}")
    for key, _, _ in queries(names):
        result = actual[key]
        require(result["status"] == 200 and result["body"]["data"]["result"],
                f"oracle query did not return samples: {key}, inspect {out}")
    for name, count, total in ((INTEGER, 14, 11.375), (FLOAT, 10.5, 5.625)):
        if name not in names:
            continue
        for key, value in (("count", count), ("sum", total)):
            require(float(actual[f"{key}-{name}"]["body"]["data"]["result"][0]["value"][1]) == value,
                    f"unexpected oracle {key} for {name}")
        p95 = float(actual[f"p95-{name}"]["body"]["data"]["result"][0]["value"][1])
        require(p95 > 0, f"oracle P95 for {name} did not reach the positive buckets")


def layout(db):
    return {str(p.relative_to(db)): {"bytes": p.stat().st_size, "sha256": sha(p)}
            for p in sorted(db.rglob("*")) if p.is_file()}


def checkpoint(out, port, db, before):
    status, _, _ = exchange(out, "checkpoint", port, "POST", "/internal/checkpoint")
    after = layout(db)
    save(out / "disk-after-checkpoint.json", after)
    require(status == 200 and before.get("MANIFEST") != after.get("MANIFEST") and
            any(path.endswith(".cdp") for path in after),
            "checkpoint did not produce a changed manifest and a disk part")
    return after


def write(out, port, body):
    status, _, result = exchange(out, "write", port, "POST", "/api/v1/write", body, WRITE)
    return {"status": status, "body": result.decode(errors="replace")}


def keep_image(db, out, name):
    image = out / name
    shutil.copytree(db, image)
    files = layout(image)
    require(files == layout(db), f"copy of stopped DB diverged: {name}")
    save(out / f"{name}.json", files)


def seed_legacy(out, tmp, old, payload, read, expected):
    db = tmp / "old"
    with server(old, db, out / "writer.log") as (proc, port):
        ack = write(out, port, payload)
        require(ack["status"] == 204, f"legacy writer rejected scalar fixture: {ack}")
        errors = view(out, "old-read", port, (LEGACY,), read, expected)
        require(not errors, f"old reader differs from Prometheus: {errors}")
        checkpoint(out, port, db, layout(db))
    require(proc.returncode == 0, "old writer did not close cleanly")
    keep_image(db, out, "old-float-image")
    return db


def acceptance(out, tmp, binary, mode, payload, reads, expected, legacy):
    db = tmp / mode
    errors = {}
    seed = layout(legacy) if mode == "upgrade" else None
    if seed is not None:
        shutil.copytree(legacy, db)
        require(layout(db) == seed, "copied legacy input differs from sealed seed")
        save(out / "legacy-input.json", seed)
    with server(binary, db, out / "first.log") as (proc, port):
        if mode == "upgrade":
            errors["old-float-read"] = view(out, "old-float-read", port, (LEGACY,),
                                            reads["legacy"], expected["legacy"])
        before = layout(db)
        save(out / "disk-before-write.json", before)
        ack = write(out, port, payload)
        after = layout(db)
        save(out / "disk-after-ack.json", after)
        group = "combined" if mode == "upgrade" else "mixed"
        names = NAMES + ((LEGACY,) if mode == "upgrade" else ())
        if ack["status"] != 204:
            # Check if a rejected mixed request exposed any partial write.
            observed = out / "after-rejection"
            observed.mkdir()
            response = observe(observed, port, names, reads[group])
            remote = response["remote-read"]
            empty = [[], [], []] + (expected["legacy"]["remote-read"]["results"][:1]
                                    if mode == "upgrade" else []) + [[]]
            if remote.get("results") != empty:
                errors["after-rejection"] = wire_differences(empty, remote)
            blocked = ["mixed WAL recovery"] if mode == "wal" else ["mixed live and checkpoint reads"]
            return {"status": "mismatch" if any(errors.values()) else "blocked", "write": ack,
                    "read_comparisons": errors, "blocked": blocked}
        if mode == "wal":
            require(before.get("MANIFEST") == after.get("MANIFEST") and
                    not any(path.endswith(".cdp") for path in after) and
                    any(after[path]["bytes"] > before.get(path, {}).get("bytes", 0)
                        for path in after if path.startswith("wal/")),
                    "SIGKILL image lacks a growing WAL and an untouched checkpoint")
        else:
            errors["live"] = view(out, "live", port, names, reads[group], expected[group])
            checkpoint(out, port, db, after)
        # Termination is abrupt in both cases. The checkpoint run must read the
        # explicit checkpoint, and cannot depend on Store::close publishing it.
        proc.kill()
        require(proc.wait(timeout=5) == -signal.SIGKILL, "did not observe SIGKILL")
        save(out / "first-exit.json", {"pid": proc.pid, "returncode": proc.returncode})
    keep_image(db, out, "first-cold-image")
    with server(binary, db, out / "reopen.log") as (_, port):
        errors["reopen"] = view(out, "reopen", port, names, reads[group], expected[group])
    if seed is not None:
        require(layout(legacy) == seed, "legacy seed was mutated")
    opened = re.search(r"(\d+) disk parts, (\d+) staged rows replayed",
                       (out / "reopen.log").read_text())
    require(opened is not None, "missing Hourwing reopen counters")
    disk_parts, staged_rows = map(int, opened.groups())
    if mode == "wal":
        rows = wire.read_result(wire.unsnappy(payload))
        wanted = sum(len(row["samples"]) + len(row["histograms"]) for row in rows)
        require(disk_parts == 0 and staged_rows == wanted,
                f"expected exactly {wanted} staged WAL rows and no disk parts; "
                f"got {staged_rows} rows and {disk_parts} parts")
    else:
        require(disk_parts >= 1 and staged_rows == 0, "reopen did not confirm checkpoint-only recovery")
    return {"status": "mismatch" if any(errors.values()) else "pass", "write": ack,
            "reopen": {"disk_parts": disk_parts, "staged_rows": staged_rows},
            "read_comparisons": errors}


def subdir(parent, name):
    out = parent / name
    out.mkdir()
    return out


def identity(path, commit, digest):
    actual = sha(path)
    require(actual == digest, f"binary hash mismatch: {path}")
    require(re.fullmatch("[0-9a-f]{40}", commit), f"expected full commit for {path}")
    return {"path": str(path), "commit": commit, "sha256": digest}


def run(args):
    binary = identity(args.binary, args.commit, args.binary_sha256)
    if args.source_snapshot is not None:
        binary["commit_role"] = "working snapshot base"
        binary["source_snapshot"] = {
            "path": str(args.source_snapshot.resolve(strict=True)), "sha256": sha(args.source_snapshot)}
    old = identity(args.old_binary, args.old_commit, args.old_binary_sha256)
    prom = identity(args.prometheus, PIN, args.prometheus_sha256)
    version = subprocess.check_output([args.prometheus, "--version"], stderr=subprocess.STDOUT).decode()
    require("version 3.16.0 " in version and PIN in version, f"wrong Prometheus: {version}")
    out = args.output
    out.mkdir()
    fixture = inputs()
    save(out / "fixture.json", fixture)
    (out / "prometheus-version.txt").write_text(version)
    groups = {"mixed": NAMES, "legacy": (LEGACY,), "combined": NAMES + (LEGACY,)}
    payloads = {group: wire.write_request(rows) for group, rows in fixture.items()}
    reads = {group: wire.read_request([(EARLY, AT, name) for name in names] +
                                      [(EARLY, AT, "accept_missing")])
             for group, names in groups.items()}
    for group, payload in payloads.items():
        (out / f"{group}.write.snappy").write_bytes(payload)
    for group, payload in reads.items():
        (out / f"{group}.read.snappy").write_bytes(payload)
    summaries, expected = {}, {}
    with tempfile.TemporaryDirectory(prefix="hourwing-native-histogram-") as work:
        tmp = Path(work)
        oracle = subdir(out, "prometheus")
        with server(args.prometheus, tmp / "prometheus", oracle / "server.log", True) as (_, port):
            for group, payload in payloads.items():
                ack = write(subdir(oracle, group + "-seed"), port, payload)
                require(ack["status"] == 204, f"Prometheus rejected {group}: {ack}")
            for group, names in groups.items():
                phase = subdir(oracle, group)
                expected[group] = observe(phase, port, names, reads[group])
                rows = fixture[group] if group in fixture else fixture["mixed"] + fixture["legacy"]
                oracle_check(phase, expected[group], rows, names)
        save(out / "expected.json", expected)
        old_out = subdir(out, "legacy")
        try:
            legacy = seed_legacy(old_out, tmp, args.old_binary, payloads["legacy"],
                                 reads["legacy"], expected["legacy"])
        except (ValueError, RuntimeError, OSError, http.client.HTTPException) as exc:
            summaries["legacy_seed"] = {"status": "error", "reason": str(exc)}
            legacy = None
        for mode in ("checkpoint", "wal", "upgrade"):
            phase = subdir(out, mode)
            try:
                if mode == "upgrade" and legacy is None:
                    summaries[mode] = {"status": "blocked", "reason": "legacy seed setup failed"}
                    continue
                summaries[mode] = acceptance(phase, tmp, args.binary, mode, payloads["mixed"],
                                             reads, expected, legacy)
            except (ValueError, RuntimeError, OSError, http.client.HTTPException) as exc:
                summaries[mode] = {"status": "error", "reason": str(exc)}
    report = {"utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
              "binary": binary, "old_binary": old, "prometheus": prom,
              "sources": {name: sha(Path(__file__).with_name(name)) for name in
                          ("native_histogram.py", "native_histogram_wire.py", "replay.py",
                           "compatibility.py", "export.py")},
              "results": summaries, "artifacts": layout(out)}
    save(out / "receipt.json", report)
    print(json.dumps(summaries, ensure_ascii=False, indent=2))
    return 0 if all(result["status"] == "pass" for result in summaries.values()) else 1


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    for name in ("binary", "old-binary", "prometheus", "output"):
        cli.add_argument("--" + name, type=Path, required=True)
    for name in ("commit", "binary-sha256", "old-commit", "old-binary-sha256", "prometheus-sha256"):
        cli.add_argument("--" + name, required=True)
    cli.add_argument("--source-snapshot", type=Path,
                     help="sealed source artifact or build manifest for an uncommitted binary")
    args = cli.parse_args()
    for name in ("binary", "old_binary", "prometheus"):
        setattr(args, name, getattr(args, name).resolve(strict=True))
    return run(args)


if __name__ == "__main__":
    sys.exit(main())

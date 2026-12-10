#!/usr/bin/env python3
"""Replay sealed official sender bytes for WAL and merged-part recovery."""
import argparse
from collections import Counter
from dataclasses import dataclass
import json
from pathlib import Path
import re
import signal
import sys

from native_histogram import checkpoint, exchange, identity, keep_image, layout, require, save, server, sha
from sender_acceptance import (
    IGNORED_TRANSPORT_HEADERS, WRITE_PATH, as_read_results, compare, observe, validate_reference,
)
import sender_fixture as fixture


DAY_MS = 86_400_000
MERGE_PATH = "/internal/force_merge"


@dataclass
class Batch:
    source: str
    headers: dict
    body: bytes
    digest: str
    points: dict

    def counts(self):
        return Counter(kind for kind, _ in self.points.values())

    def bounds(self):
        ts = [timestamp for _, timestamp in self.points]
        return (min(ts), max(ts)) if ts else None


def parse_json(path):
    return json.loads(path.read_bytes())


def capture_file(root, receipt, relative):
    entry = receipt["files"][relative]
    path = root / relative
    require(path.stat().st_size == entry["bytes"] and sha(path) == entry["sha256"],
            f"capture digest mismatch: {path}")
    return path


def load_batch(root, receipt, mode, relative, times):
    headers = parse_json(capture_file(root, receipt, relative + "/request.headers.json"))
    lower = {name.lower(): value for name, value in headers.items()}
    content_type = "application/x-protobuf"
    if mode == "rw2":
        content_type += ";proto=" + fixture.PROTOS[mode]
    require((lower.get("content-type"), lower.get("content-encoding"),
             lower.get("x-prometheus-remote-write-version"), lower.get("user-agent")) ==
            (content_type, "snappy", fixture.VERSIONS[mode], "Prometheus/3.16.0"),
            f"unexpected captured sender headers: {relative}")
    name = relative + "/request.snappy"
    body = capture_file(root, receipt, name).read_bytes()
    digest = receipt["files"][name]["sha256"]
    accepted = parse_json(capture_file(root, receipt, relative + "/receiver.http.json"))
    require(accepted["status"] == 204 and accepted["request_sha256"] == digest,
            f"capture does not show acknowledgement of the original bytes: {relative}")
    decoded = fixture.decode_request(mode, body)
    points = {}
    for row in decoded["series"]:
        labels = tuple(map(tuple, row["labels"]))
        name, bound = fixture.series_selector(labels)
        require((name, bound) in fixture.expected_series(mode), f"unexpected capture series {labels}")
        for kind in ("samples", "histograms"):
            for point in row[kind]:
                ts = point["timestamp_ms"]
                key = (labels, ts)
                require(ts in times and key not in points, f"unexpected or duplicate captured point {key}")
                fixture.check_point(name, bound, times.index(ts), kind, point)
                require(point.get("start_timestamp_ms", 0) == 0, "unexpected start timestamp")
                points[key] = (kind, {k: v for k, v in point.items() if k != "start_timestamp_ms"})
    forwarded = {key: value for key, value in headers.items() if key.lower() not in IGNORED_TRANSPORT_HEADERS}
    return Batch(relative, forwarded, body, digest, points)


def load_mode(root, receipt, mode, times):
    require(receipt["results"][mode]["status"] == "pass", f"capture did not pass direct send: {mode}")
    prefix = f"{mode}/outbound/"
    suffix = "/request.snappy"
    paths = sorted(name[:-len(suffix)] for name in receipt["files"]
                   if name.startswith(prefix) and name.endswith(suffix))
    require(paths, f"capture has no original requests for {mode}")
    batches = [load_batch(root, receipt, mode, relative, times) for relative in paths]
    points = {}
    for batch in batches:
        require(not points.keys() & batch.points.keys(), f"duplicate capture point in {batch.source}")
        points.update(batch.points)
    for ts in times:
        actual = {fixture.series_selector(labels) for labels, point_ts in points if point_ts == ts}
        require(actual == fixture.expected_series(mode), f"incomplete capture at {ts} in {mode}")
    oracle = parse_json(capture_file(root, receipt, f"{mode}/sender-local/observed.json"))
    validate_reference(oracle, mode)
    outbound = parse_json(capture_file(root, receipt, f"{mode}/outbound-as-sampled-read.json"))
    require(outbound == as_read_results(points, mode, times), f"captured bytes disagree with the outbound ledger: {mode}")
    return batches, oracle, outbound, len(points)


def split_batches(batches, times):
    boundary = times[len(times) // 2]
    groups = [[], []]
    group = 0
    for batch in batches:
        bounds = batch.bounds()
        if bounds:
            lo, hi = bounds
            require(not lo < boundary <= hi, f"batch crosses the checkpoint boundary: {batch.source}")
            desired = int(lo >= boundary)
            require(desired >= group, f"capture has an early batch after a late batch: {batch.source}")
            group = desired
        groups[group].append(batch)
    for i, group in enumerate(groups):
        stamps = {ts for batch in group for _, ts in batch.points}
        wanted = {ts for ts in times if (ts >= boundary) == bool(i)}
        require(stamps == wanted, f"checkpoint group {i + 1} is incomplete")
    return boundary, groups


def deliver(out, port, mode, batches):
    out.mkdir()
    for batch in batches:
        label = batch.source.rsplit("/", 1)[1]
        status, headers, body = exchange(out, label, port, "POST", WRITE_PATH, batch.body, batch.headers)
        require(status == 204, f"captured {batch.source}: replay returned HTTP {status}: {body!r}")
        if mode == "rw2":
            counts = batch.counts()
            for kind in ("samples", "histograms", "exemplars"):
                header = f"x-prometheus-remote-write-{kind}-written"
                require(headers.get(header) == str(counts[kind]),
                        f"captured {batch.source}: replay {header}={headers.get(header)!r}, expected {counts[kind]}")


def part_names(files):
    return {name for name in files if name.endswith(".cdp")}


def wal_bytes(files):
    return sum(info["bytes"] for name, info in files.items() if name.startswith("wal/"))


def stop(proc, out):
    proc.kill()
    status = proc.wait(timeout=5)
    save(out / "first-exit.json", {"pid": proc.pid, "returncode": status})
    require(status == -signal.SIGKILL, "Hourwing did not exit by SIGKILL")


def verify(out, port, mode, times, oracle, outbound):
    seen = observe(out, port, mode, times)
    errors = compare(out, oracle, seen, outbound, strict=True)
    save(out / "comparisons.json", errors)
    return errors


def reopen(out, binary, db, mode, times, oracle, outbound, expected_parts, expected_wal):
    keep_image(db, out, "stopped-image")
    log = out / "reopen.log"
    with server(binary, db, log) as (_, port):
        stats = re.search(r"(\d+) disk parts, (\d+) staged rows replayed", log.read_text())
        require(stats is not None, f"missing reopen counters: {log}")
        parts, rows = map(int, stats.groups())
        save(out / "reopen-counters.json", {"disk_parts": parts, "staged_rows_replayed": rows})
        require((parts, rows) == (expected_parts, expected_wal),
                f"{mode} reopen has {parts} parts and {rows} WAL rows, expected {expected_parts} and {expected_wal}")
        return verify(out / "reopen", port, mode, times, oracle, outbound)


def wal_case(out, args, mode, times, batches, oracle, outbound, points):
    out.mkdir()
    db = out / "db"
    with server(args.binary, db, out / "first.log") as (proc, port):
        before = layout(db)
        save(out / "disk-before-write.json", before)
        deliver(out / "replay", port, mode, batches)
        acked = layout(db)
        save(out / "disk-after-ack.json", acked)
        require("MANIFEST" in before and before["MANIFEST"] == acked.get("MANIFEST"),
                "manifest changed before the WAL kill")
        require(not part_names(before) and not part_names(acked), "part exists before the WAL kill")
        require(wal_bytes(acked) > wal_bytes(before), "WAL did not grow after acknowledged writes")
        stop(proc, out)
    require(layout(db) == acked, "disk layout changed between the WAL check and SIGKILL")
    errors = reopen(out, args.binary, db, mode, times, oracle, outbound, 0, points)
    return {"wal_bytes_before": wal_bytes(before), "wal_bytes_after": wal_bytes(acked),
            "reopen": errors, "expected_wal_rows": points}


def merge_case(out, args, mode, times, groups, oracle, outbound):
    out.mkdir()
    db = out / "db"
    with server(args.binary, db, out / "first.log") as (proc, port):
        saved_parts = set()
        for i, batches in enumerate(groups, 1):
            group = out / f"group-{i}"
            group.mkdir()
            deliver(group / "replay", port, mode, batches)
            before = layout(db)
            save(group / "disk-before-checkpoint.json", before)
            require(part_names(before) == saved_parts, f"unexpected disk parts before checkpoint {i}")
            after = checkpoint(group, port, db, before)
            new_parts = part_names(after)
            require(len(new_parts) == i and saved_parts < new_parts
                    and all(before[name] == after[name] for name in saved_parts),
                    f"checkpoint {i} did not add exactly one new part")
            saved_parts = new_parts
        before_merge = verify(out / "before-merge", port, mode, times, oracle, outbound)
        save(out / "disk-before-merge.json", after)
        status, _, body = exchange(out, "merge", port, "POST", MERGE_PATH)
        merged = layout(db)
        save(out / "disk-after-merge.json", merged)
        require(status == 200, f"POST {MERGE_PATH} returned HTTP {status}: {body!r}")
        merged_parts = part_names(merged)
        require(len(merged_parts) == 1 and not saved_parts & merged_parts
                and merged.get("MANIFEST") != after.get("MANIFEST"),
                f"merge did not replace the two input parts: {sorted(saved_parts)} -> {sorted(merged_parts)}")
        after_merge = verify(out / "after-merge", port, mode, times, oracle, outbound)
        stop(proc, out)
    require(layout(db) == merged, "disk layout changed between merge and SIGKILL")
    after_reopen = reopen(out, args.binary, db, mode, times, oracle, outbound, 1, 0)
    return {"input_parts": sorted(saved_parts), "merged_parts": sorted(merged_parts),
            "before_merge": before_merge, "after_merge": after_merge, "reopen": after_reopen}


def run_mode(out, args, capture, times, mode):
    out.mkdir()
    batches, oracle, outbound, points = load_mode(args.capture_receipt.parent, capture, mode, times)
    boundary, groups = split_batches(batches, times)
    save(out / "replay-plan.json", {
        "capture_order": [batch.source for batch in batches],
        "checkpoint_boundary_ms": boundary,
        "groups": [[{"capture": batch.source, "request_sha256": batch.digest,
                     "timestamps_ms": batch.bounds(), "counts": dict(batch.counts())}
                    for batch in group] for group in groups],
    })
    results = {}
    for name, run in (
        ("wal", lambda: wal_case(out / "wal", args, mode, times, batches, oracle, outbound, points)),
        ("merge", lambda: merge_case(out / "merge", args, mode, times, groups, oracle, outbound)),
    ):
        try:
            value = run()
            failed = any(value.get(stage) for stage in ("before_merge", "after_merge", "reopen"))
            results[name] = {"status": "mismatch" if failed else "pass", **value}
        except (OSError, RuntimeError, ValueError, KeyError, IndexError) as exc:
            results[name] = {"status": "failed", "error": str(exc)}
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--capture-receipt", type=Path, required=True, help="successful direct sender receipt.json")
    parser.add_argument("--capture-sha256", required=True)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--binary-sha256", required=True)
    parser.add_argument("--commit", required=True, help="full candidate revision or source snapshot base")
    parser.add_argument("--source-snapshot", type=Path, help="sealed source artifact or build manifest")
    parser.add_argument("--mode", choices=("rw1", "rw2"), action="append")
    parser.add_argument("--output", type=Path, required=True, help="new evidence directory")
    args = parser.parse_args()
    for name in ("capture_receipt", "binary", "output", "source_snapshot"):
        value = getattr(args, name)
        if value is not None:
            setattr(args, name, value.resolve())
    require(sha(args.capture_receipt) == args.capture_sha256, "direct capture receipt SHA-256 differs")
    capture = parse_json(args.capture_receipt)
    require(capture["kind"] in ("hourwing-acceptance", "official-sender-preparation"),
            "capture must come from a directly running official sender")
    times = capture["timestamps_ms"]
    require(len(times) == fixture.STAGES and times == sorted(set(times)) and
            times[0] // DAY_MS == times[-1] // DAY_MS,
            "the capture must have four increasing timestamps within the same UTC day")
    candidate = identity(args.binary, args.commit, args.binary_sha256)
    if args.source_snapshot:
        candidate["source_snapshot"] = {"path": str(args.source_snapshot), "sha256": sha(args.source_snapshot)}
    scripts = Path(__file__).resolve().parent
    source_paths = ["sender_recovery.py", "sender_acceptance.py", "sender_fixture.py",
                    "native_histogram.py", "native_histogram_wire.py", "replay.py", "compatibility.py"]
    args.output.mkdir()
    outcomes = {}
    for mode in dict.fromkeys(args.mode or fixture.PROTOS):
        try:
            outcomes[mode] = run_mode(args.output / mode, args, capture, times, mode)
        except (OSError, RuntimeError, ValueError, KeyError, IndexError) as exc:
            outcomes[mode] = {"capture": {"status": "failed", "error": str(exc)}}
    receipt = {
        "kind": "captured-official-sender-replay", "candidate": candidate, "prometheus": capture["prometheus"],
        "capture_receipt": {"path": str(args.capture_receipt), "sha256": args.capture_sha256, "kind": capture["kind"]},
        "merge_path": MERGE_PATH, "timestamps_ms": times, "results": outcomes,
        "scripts": {name: sha(scripts / name) for name in source_paths if (scripts / name).is_file()},
        "files": layout(args.output),
    }
    save(args.output / "receipt.json", receipt)
    print(json.dumps(outcomes, indent=2, sort_keys=True))
    return int(any(result["status"] != "pass" for mode in outcomes.values() for result in mode.values()))


if __name__ == "__main__":
    sys.exit(main())

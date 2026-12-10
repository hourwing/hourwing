#!/usr/bin/env python3
"""Offline replay of the pilot oracle against recorded requests and full exports."""
from collections import Counter
import gzip
from itertools import pairwise
import json
import lzma
from pathlib import Path
import math
import statistics
import struct

import pilot
import linux_stats


def points_from_export(path):
    if path.suffix == ".xz":
        with lzma.open(path, "rb") as stream:
            body = stream.read(32 * 1024**2 + 1)
        pilot.require(len(body) <= 32 * 1024**2, f"decoded export too large: {path}")
    else:
        body = gzip.decompress(path.read_bytes())
    points = {}
    for line in body.splitlines():
        result = json.loads(line)
        identity = tuple(sorted(result["metric"].items()))
        for t, value in zip(result["timestamps"], result["values"], strict=True):
            key = identity, t
            pilot.require(key not in points, f"duplicate exported point: {path}")
            points[key] = struct.pack("<d", value)
    return body, points


def logical(points):
    rows = {}
    for (identity, t), bits in points.items():
        slot = dict(identity)["series_id"]
        key = slot, t
        pilot.require(key not in rows, f"slot {slot} reported more than once at {t}")
        rows[key] = tuple((k, v) for k, v in identity if k != "cycle_id"), bits
    return rows


def cpu_evidence(run, plan, receipts, *, legacy):
    reported = run["server_cpu_s_over_measured_window"]
    if legacy:
        pilot.require(reported is None or
                      (type(reported) in (int, float) and math.isfinite(reported) and reported >= 0),
                      "invalid legacy CPU counter")
        return None, {"status": "unknown_timebase", "raw_value": reported,
                      "raw_unit": "mach_absolute_ticks_divided_by_1e9"}

    timebase = run["mach_timebase"]
    pilot.require(isinstance(timebase, dict) and timebase.keys() == {"numer", "denom"}
                  and all(type(n) is int and 0 < n < 2**32 for n in timebase.values())
                  and timebase == plan["mach_timebase"], "invalid or mismatched Darwin CPU timebase")
    start, end = (run["server_cpu_ticks"][key] for key in ("start", "end"))
    sampled = [receipt["db"]["cpu_ticks"] for receipt in receipts]
    counters = [*sampled[:pilot.WARMUP], start, *sampled[pilot.WARMUP:], end]
    for counter in counters:
        pilot.require(isinstance(counter, dict) and counter.keys() == {"user", "system"}
                      and all(type(n) is int and 0 <= n < 2**64 for n in counter.values()),
                      "invalid Darwin CPU tick counters")
    for before, after in pairwise(counters):
        pilot.require(all(after[key] >= before[key] for key in ("user", "system")), "Darwin CPU counters went backwards")
    seconds = pilot.cpu_seconds(start, end, timebase)
    pilot.require(type(reported) in (int, float) and reported == seconds,
                  "reported CPU seconds differ from the raw counters and recorded timebase")
    return seconds, {"status": "converted", "mach_timebase": timebase, "start_ticks": start, "end_ticks": end}


def verify(directory, frames, expected, churn, *, legacy_pilot_sha256=None, recorded_pilot_sha256=None,
           seconds=pilot.SECONDS, linux=False):
    run = json.loads((directory / "result.json").read_text())
    plan = json.loads((directory / "plan.json").read_text())
    pilot.require(run["expected_digest"] == plan["expected_digest"] == pilot.digest_points(expected),
                  f"failed or mismatched plan: {directory}")
    harness = run["harness_sha256"]
    source = recorded_pilot_sha256 or pilot.sha(Path(pilot.__file__).read_bytes())
    pilot.require(harness == plan["harness_sha256"] and isinstance(harness, str)
                  and harness in (source, legacy_pilot_sha256), f"unrecognized pilot source for {directory}")
    receipts = [json.loads(line) for line in (directory / "writes.ndjson").read_text().splitlines()]
    hashes = (directory / "input-sha256.tsv").read_text().splitlines()
    pilot.require(hashes == ["tick\tbytes\tsha256"] + [
        f"{i}\t{len(frame)}\t{pilot.sha(frame)}" for i, frame in enumerate(frames)
    ] and plan["wire_sha256"] == pilot.sha(b"".join(frames)), f"wire fixture differs: {directory}")
    pilot.require(len(receipts) == len(frames), f"incomplete requests: {directory}")
    original = receipts[0]["scheduled_ns"]
    measured_acks = measured_replacements = 0
    measured = []
    for tick, receipt in enumerate(receipts):
        active = tick >= pilot.WARMUP
        pilot.require(receipt["tick"] == tick and receipt["phase"] == ("measure" if active else "warmup")
                      and abs(receipt["scheduled_ns"] - original - 10**9 * tick) <= 2
                      and receipt["scheduled_ns"] <= receipt["send_ns"] <= receipt["ack_ns"]
                      and receipt["ack_ns"] - receipt["scheduled_ns"] < 10**9
                      and receipt["sent_points"] == receipt["acked_points"] == pilot.POINTS_PER_SECOND
                      and receipt["status"] == 204
                      and receipt["logical_replacements"] == (pilot.POINTS_PER_SECOND if churn and active else 0),
                      f"wire ACK or cadence differs at {directory} tick {tick}")
        if active:
            measured_acks += receipt["acked_points"]
            measured_replacements += receipt["logical_replacements"]
            measured.append(receipt)
    if linux:
        cpu_s, cpu = linux_stats.cpu_evidence(run, plan, receipts, pilot.WARMUP)
    else:
        cpu_s, cpu = cpu_evidence(run, plan, receipts, legacy=harness == legacy_pilot_sha256)
    observed = {}
    live_missing = Counter()
    for point in ("live", "reopen"):
        export = directory / f"{point}.ndjson.gz"
        if linux and not export.exists():
            export = export.with_suffix(".xz")
        body, rows = points_from_export(export)
        evidence = run["live_readback"] if point == "live" else run["reopened_readback"]
        pilot.require(pilot.sha(body) == evidence["body_sha256"], f"export bytes changed: {directory} {point}")
        pilot.require(all(expected.get(key) == value for key, value in rows.items()),
                      f"extra or incorrect points at {directory} {point}")
        missing = expected.keys() - rows.keys()
        if point == "reopen":
            pilot.require(not missing, f"data missing after clean reopen: {directory}")
        else:
            live_missing.update((t - pilot.LOGICAL_START_MS) // 1000 for _, t in missing)
        observed[point] = len(rows)
    pilot.require(run["ok"] == (not live_missing), f"live read flag differs: {directory}")
    duration = run["actual_measured_window_s"]
    pilot.require(abs(duration - seconds) <= 0.15, f"window duration differs: {directory}")
    latency = [(r["ack_ns"] - r["send_ns"]) / 1e6 for r in measured]
    return {
        "mode": run["mode"], "listener": json.loads((directory / "listener.json").read_text()),
        "window_begin_utc": run["measurement_started_at_utc"], "window_end_utc": run["measurement_finished_at_utc"],
        "window_s": duration, "expected_total_points": len(expected), "ack_total_points": sum(r["acked_points"] for r in receipts),
        "ack_measurement_points": measured_acks, "ack_measurement_points_per_s": measured_acks / duration,
        "replacements": measured_replacements, "replacements_per_s": measured_replacements / duration,
        "identities_over_warmup_and_measurement": len({identity for identity, _ in expected}),
        "binary_sha256": run["binary_sha256"], "harness_sha256": harness, "wire_sha256": plan["wire_sha256"],
        "wire_bytes": plan["wire_bytes"], "point_sha256": pilot.digest_points(expected),
        "readback": observed, "live_missing_by_logical_tick": dict(sorted(live_missing.items())),
        "live_read_s": run["live_readback"]["seconds"],
        "reopened_read_s": run["reopened_readback"]["seconds"],
        "ack_p50_ms": statistics.median(latency), "ack_p99_ms": sorted(latency)[math.ceil(0.99 * len(latency)) - 1],
        "ack_max_ms": max(latency),
        "rss_peak_mib": run["measured_rss_max_bytes"] / 1024**2,
        "measured_server_cpu_s": cpu_s, "server_cpu": cpu,
        "live_allocated_kib": run["live_store_bytes_before_reads"] // 1024,
        "clean_stop_allocated_kib": run["stopped_store_bytes"] // 1024,
        "reopened_allocated_kib": run["reopened_store_bytes_before_read"] // 1024,
        "reopened_allocated_bytes_per_acked_sample": run["reopened_store_bytes_before_read"] / len(expected),
    }

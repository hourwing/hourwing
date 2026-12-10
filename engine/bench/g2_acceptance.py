#!/usr/bin/env python3
"""Workload plan and evidence requirements for formal Linux G2 results."""

import csv
import json
import math
from pathlib import Path
import statistics
import sys

INGEST = {"s250k-r80": (250_000, 80), "s1m-r40": (1_000_000, 40), "s250k-r1440": (250_000, 1440)}
RSS = {f"s{n}-r120": (n, 120) for n in (100_000, 250_000, 1_000_000)}
SCRAPE_S = 15
RSS_SAMPLE_S = 5
BATCH = 2000
MANIFEST_FORMATS = ("hourwing-loadgen/1", "cdb-loadgen/1")


def need(ok, reason):
    if not ok:
        raise ValueError(reason)


def read_json(path):
    with open(path, encoding="utf-8") as f:
        return json.load(f)


def check_manifest(name, manifest, kind=None):
    need(isinstance(manifest, dict), f"{name}: manifest must be a JSON object")
    plan = {"ingest": INGEST, "rss-steady": RSS, None: {**INGEST, **RSS}}[kind]
    need(name in plan, f"{name} is not in the G2 {kind or 'workload'} plan")
    series, rounds = plan[name]
    targets = series // 50_000
    per_round = (series + BATCH - 1) // BATCH
    dataset_format = manifest.get("format")
    need(dataset_format in MANIFEST_FORMATS,
         f"{name}: manifest format={dataset_format!r}, G2 expects one of {MANIFEST_FORMATS}")
    expected = {
        "workload": "avalanche-v0.7.0-scraped",
        "active_series": series, "unique_series": series, "rounds": rounds,
        "targets": targets, "gauges": 400, "counters": 100, "series_per_metric": 100,
        "label_count": 10, "labels_per_series": 15, "batch": BATCH, "seed": 1, "churn": None,
        "scrape_interval_ms": SCRAPE_S * 1000, "target_offset_step_ms": SCRAPE_S * 1000 // targets,
        "total_samples": series * rounds, "requests_per_round": per_round, "requests": per_round * rounds,
        "crosses_utc_day": False,
    }
    for key, value in expected.items():
        need(key in manifest and type(manifest[key]) is type(value) and manifest[key] == value,
             f"{name}: manifest {key}={manifest.get(key)!r}, G2 expects {value!r}")
    start, end = manifest.get("start_ms"), manifest.get("end_ms")
    need(type(start) is int and type(end) is int
         and end == start + (rounds - 1) * SCRAPE_S * 1000 + (targets - 1) * expected["target_offset_step_ms"]
         and start // 86_400_000 == end // 86_400_000,
         f"{name}: manifest start_ms/end_ms do not describe the planned rounds within one UTC day")


def positive(value):
    return type(value) in (int, float) and math.isfinite(value) and value > 0


def complete_replay(replay, manifest):
    need(replay.get("complete") is True and replay.get("acked_samples") == manifest["total_samples"]
         and replay.get("samples_planned") == manifest["total_samples"]
         and replay.get("requests_ok") == replay.get("requests_planned") == manifest["requests"]
         and replay.get("first_request") == 0, "replay did not acknowledge the full planned workload")
    need(replay.get("requests_failed_after_retries") == 0 and replay.get("requests_dropped_4xx") == 0,
         "replay lost requests or lacks request-loss counters")
    need(replay.get("manifest_sha256") == manifest["payloads_sha256"], "replay payload digest differs from the manifest")


def parameters(concurrency, threads, order, preload, progress):
    return {"concurrency": int(concurrency), "client_threads": int(threads), "order": order,
            "preload": preload, "progress_interval_s": float(progress)}


def check_peak_replay(replay, settings, manifest):
    complete_replay(replay, manifest)
    need(replay.get("rate_target_samples_per_s") is None and replay.get("duration_limit_s") is None,
         "throughput replay must be unpaced and run to completion")
    need(settings.get("order") == "shards" and all(replay.get(k) == settings.get(k)
         for k in ("concurrency", "client_threads", "order")), "throughput replay differs from the planned client parameters")
    mode = replay.get("preload") or {}
    need(type(mode.get("done")) is bool and (not mode["done"] or mode.get("sha256_ok") is True),
         "throughput replay lacks verified actual preload mode")
    command = replay.get("command") or []
    options = dict(zip(command[2::2], command[3::2]))
    need(options.get("--preload") == settings.get("preload")
         and float(options.get("--progress-interval", "nan")) == settings.get("progress_interval_s"),
         "actual replay command differs from planned preload or progress cadence")
    need(positive(replay.get("wall_seconds")) and positive(replay.get("acked_samples_per_s")),
         "throughput replay lacks a positive measured rate and duration")


def check_sink(sink, provenance, settings, manifest):
    need(sink.get("g2") is True and sink.get("sink_command") and sink.get("kind") == "replay",
         "missing successful G2 sink evidence (run step 3 with the matching settings)")
    need(sink.get("loadgen") == provenance, "sink host pair, client binary or data digest differs from this run")
    need(sink.get("replay_settings") == settings, "sink replay settings differ from this run")
    need(sink.get("dataset_manifest") == manifest, "sink data manifest differs from this run")
    check_peak_replay(sink, settings, manifest)
    need(sink.get("requests_err") == 0, "sink replay had errors or lacks an error counter")


def ingest_headroom(record):
    replay, manifest = record["replay"], record["dataset_manifest"]
    settings = record["replay_settings"]
    check_peak_replay(replay, settings, manifest)
    sink = record.get("sink_evidence") or {}
    check_sink(sink, record["loadgen"], settings, manifest)
    need(replay["preload"]["done"] == sink["preload"]["done"], "sink and database replay used different actual preload modes")
    ceiling, measured = sink["acked_samples_per_s"], replay["acked_samples_per_s"]
    return {"sink_samples_per_s": ceiling, "database_samples_per_s": measured,
            "headroom_samples_per_s": ceiling - measured, "sink_over_database": ceiling / measured}


def clean_first_stop(record):
    stop = record.get("first_stop") or {}
    need(stop.get("forced_kill") == 0 and stop.get("exit_code") == 0,
         f"first_stop was not graceful (forced_kill={stop.get('forced_kill')}, exit_code={stop.get('exit_code')})")


def clock_window(replay, period_ms):
    """Return intervals guaranteed to be inside native first-send to last-ACK time.

    Clock offset is remote minus database. The worker's clock marks occur strictly
    inside the controller's SSH time envelope. The native start precedes the first
    send and its finish follows the last ACK. Wall duration is first send to last ACK.
    """
    timing = replay.get("split_timing") or {}
    try:
        db_before, db_after = timing["database"]
        peer_before, peer_after = timing["client"]
        marks = (db_before, db_after, peer_before, peer_after)
        need(all(isinstance(mark, list) and len(mark) == 2 and all(type(t) is int for t in mark) for mark in marks),
             "invalid paired RSS clock marks")
        local_start, local_finish = (t[0] for t in (db_before, db_after))
        peer_start, peer_finish = (t[0] for t in (peer_before, peer_after))
        started, finished = (replay[key] for key in ("started_at_unix_ms", "finished_at_unix_ms"))
    except (KeyError, ValueError, TypeError):
        raise ValueError("RSS replay is missing native send timing or SSH clock bounds") from None
    drift = 0
    for before, after in ((db_before, db_after), (peer_before, peer_after)):
        wall, elapsed = after[0] - before[0], after[1] - before[1]
        need(0 <= elapsed and abs(wall - elapsed) <= period_ms,
             "RSS host clock changed by more than one sampling interval")
        drift += abs(wall - elapsed)
    low = peer_finish - local_finish - drift - 1
    high = peer_start - local_start + drift + 1
    need(0 <= high - low <= period_ms,
         f"RSS clock offset uncertainty {high - low} ms exceeds one {period_ms} ms sampling interval")
    need(peer_start <= started <= finished <= peer_finish, "native RSS replay timestamps fall outside the client timing envelope")
    # Native seconds are rounded to milliseconds; use the lower bound.
    wall_ms = math.floor(replay["wall_seconds"] * 1000) - 1
    need(0 < wall_ms <= finished - started, "native RSS wall duration disagrees with its timestamps")
    begin = finished - wall_ms - low
    middle = math.ceil(finished - wall_ms / 2 - low)
    end = started + wall_ms - high
    need(end - middle >= 2 * period_ms, "verified RSS second-half window is too short to sample")
    return {"from_unix_ms": begin, "last_half_from_unix_ms": middle, "to_unix_ms": end,
            "clock_offset_min_ms": low, "clock_offset_max_ms": high}


def rss_pacing(record):
    manifest, replay = record["dataset_manifest"], record["replay"]
    complete_replay(replay, manifest)
    duration = manifest["rounds"] * SCRAPE_S
    target = manifest["active_series"] / SCRAPE_S
    sample_s = record.get("sample_interval_s")
    need(type(sample_s) is int and 0 < sample_s <= RSS_SAMPLE_S, f"G2 RSS sampling interval must be 1–{RSS_SAMPLE_S} s")
    need(record.get("duration_s") == replay.get("duration_limit_s") == duration,
         f"G2 RSS replay must be paced for the full {duration} s")
    need(record.get("active_series") == manifest["active_series"], "RSS active series differs from the G2 manifest")
    need(record.get("rate_samples_per_s") == replay.get("rate_target_samples_per_s") == target,
         f"G2 RSS target must be {target:g} samples/s")
    # A perfect replay sends the last batch before the end of the interval. Allow
    # that batch's pacing slot plus one configured sampling tick at the boundary.
    tolerance = manifest["batch"] / target + sample_s
    wall = replay.get("wall_seconds")
    need(positive(wall) and abs(wall - duration) <= tolerance,
         f"RSS actual send window {wall!r} s misses {duration} s by more than {tolerance:g} s")
    achieved = replay.get("acked_samples_per_s")
    need(positive(achieved) and manifest["total_samples"] / (duration + tolerance) - 1 <= achieved
         <= manifest["total_samples"] / (duration - tolerance) + 1,
         f"RSS achieved rate {achieved!r} samples/s is outside the paced window at target {target:g}")
    lag = replay.get("max_pacing_lag_ms")
    need(type(lag) in (int, float) and 0 <= lag <= 1000 * tolerance,
         f"RSS pacing lag {lag!r} ms exceeds the {1000 * tolerance:g} ms pacing allowance")
    return {"expected_samples": manifest["total_samples"], "acked_samples": replay["acked_samples"],
            "target_samples_per_s": target, "achieved_samples_per_s": achieved, "target_duration_s": duration,
            "actual_send_s": wall, "pacing_allowance_s": tolerance}


def check_rss_coverage(window, period_ms):
    count, gap = window["samples"], window["max_gap_ms"]
    need(type(count) is int and count >= 2 and type(gap) is int and 0 < gap <= 2 * period_ms,
         f"RSS second-half coverage too sparse ({count} samples, largest gap {gap} ms; limit {2 * period_ms} ms)")
    begin, end = window["last_half_from_unix_ms"], window["to_unix_ms"]
    first, last = window["first_sample_ms"], window["last_sample_ms"]
    need(begin <= first < last <= end and max(first - begin, end - last) <= gap
         and end - begin <= gap * (count + 1), "RSS sample bounds are inconsistent with window coverage")


def rss_window(record, csv_path):
    pacing = rss_pacing(record)
    period = 1000 * record["sample_interval_s"]
    window = clock_window(record["replay"], period)
    with open(csv_path, newline="", encoding="utf-8") as f:
        rows = [(int(r["unix_ms"]), int(r["rss_kib"])) for r in csv.DictReader(f) if r["phase"] in ("paced", "client")]
    need(all(a[0] < b[0] for a, b in zip(rows, rows[1:])), "RSS sampling timestamps are not strictly increasing")
    timed = [(t, rss) for t, rss in rows if window["from_unix_ms"] <= t <= window["to_unix_ms"]]
    latter = [(t, rss) for t, rss in timed if t >= window["last_half_from_unix_ms"]]
    boundaries = [window["last_half_from_unix_ms"], *(t for t, _ in latter), window["to_unix_ms"]]
    out = {**window, **pacing, "samples": len(latter), "timed_samples": len(timed),
           "first_sample_ms": latter[0][0] if latter else None,
           "last_sample_ms": latter[-1][0] if latter else None,
           "max_gap_ms": max(b - a for a, b in zip(boundaries, boundaries[1:])),
           "rss_median_last_half_kib": statistics.median(rss for _, rss in latter) if latter else None,
           "rss_peak_kib": max((rss for _, rss in timed), default=None)}
    return out


def measured_series_count(probe, manifest, field, phase):
    observed = probe.get("series_count") if isinstance(probe, dict) else None
    planned = manifest[field]
    need(type(observed) is int, f"{phase} database series_count is missing or is not an integer")
    need(observed == planned,
         f"{phase} database series_count {observed} differs from the manifest {field} {planned}")
    return observed


def validate_rss(record):
    pacing = rss_pacing(record)
    observed = measured_series_count(record, record["dataset_manifest"], "active_series", "RSS")
    window = record.get("rss_window") or {}
    period = record["sample_interval_s"] * 1000
    expected = {**pacing, **clock_window(record["replay"], period)}
    need(all(window.get(k) == v for k, v in expected.items()), "missing or inconsistent aligned RSS evidence")
    check_rss_coverage(window, period)
    median = window.get("rss_median_last_half_kib")
    need(positive(median), "aligned RSS window lacks a memory median")
    summary = record.get("summary") or {}
    need(summary.get("rss_median_last_half_kib") == median
         and summary.get("rss_peak_kib") == window.get("rss_peak_kib")
         and summary.get("rss_bytes_per_active_series") == round(median * 1024 / observed, 1),
         "RSS summary does not use the aligned window")
    return window


def run_problems(record):
    try:
        if record.get("kind") == "ingest":
            clean_first_stop(record)
        check_manifest(record["dataset"], record["dataset_manifest"], record["kind"])
        need(record["loadgen"]["dataset_sha256"]["payloads.bin"] == record["dataset_manifest"]["payloads_sha256"],
             "loadgen provenance payload digest differs from the manifest")
        if record["kind"] == "ingest":
            verify = record.get("verify")
            measured_series_count(verify, record["dataset_manifest"], "unique_series", "reopened")
            need(verify.get("export_ok") is True, "reopened sample export verification did not pass")
            headroom = ingest_headroom(record)
            need(headroom["headroom_samples_per_s"] > 0,
                 "matching sink rate must exceed the database rate (observed ratio "
                 f"{headroom['sink_over_database']:.3f}x)")
            summary = record.get("summary") or {}
            need(summary.get("acked_samples_per_s") == headroom["database_samples_per_s"]
                 and all(summary.get(key) == value for key, value in headroom.items()),
                 "ingest summary does not match the checked sink and database rates")
        else:
            validate_rss(record)
    except (OSError, KeyError, TypeError, ValueError) as e:
        return [f"G2: {e}"]
    return []


def main(argv):
    command, *args = argv
    try:
        if command == "plan":
            print(" ".join({"ingest": INGEST, "rss-steady": RSS}[args[0]]))
        elif command == "manifest":
            path, kind = args
            check_manifest(Path(path).name, read_json(Path(path) / "manifest.json"), kind)
        elif command == "settings":
            print(json.dumps(parameters(*args)))
        elif command == "sink-proof":
            path, proof_path, manifest_path, opts = args
            need(Path(path).is_file(), f"missing G2 sink evidence {path}; run step 3 first")
            sink = read_json(path)
            check_sink(sink, read_json(proof_path)["provenance"], json.loads(opts), read_json(manifest_path))
            print(json.dumps(sink))
        elif command == "sink-result":
            r = read_json(args[0])
            check_sink(r, r["loadgen"], r["replay_settings"], r["dataset_manifest"])
        elif command == "headroom":
            print(json.dumps(ingest_headroom(read_json(args[0]))))
        elif command == "rss-window":
            record_path, csv_path = args
            r = read_json(record_path)
            result = rss_window(r, csv_path)
            print(json.dumps(result))
            check_rss_coverage(result, r["sample_interval_s"] * 1000)
        elif command == "check-run":
            problems = run_problems(read_json(args[0]))
            need(not problems, "; ".join(problems))
        else:
            raise ValueError(f"unknown acceptance command {command}")
    except (OSError, ValueError, KeyError, TypeError) as e:
        print(f"g2: {e}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

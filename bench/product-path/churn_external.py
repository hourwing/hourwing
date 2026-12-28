#!/usr/bin/env python3
r"""External V5 workload for existing isolated test clusters. No lifecycle operations.

    churn_external.py plan --start-ms MS --out PLAN
    churn_external.py run --plan PLAN --loadgen BIN --backend hourwing --cluster ID \
        --build REV --tenant KEY --write-origin HTTP --read-origin HTTP --out HW
    churn_external.py run --plan PLAN --loadgen BIN --backend vm --cluster ID \
        --build v1.158.0-cluster --tenant ACCOUNT --write-origin INSERT --read-origin SELECT --out VM
    churn_external.py compare --hourwing HW --vm VM

Use the same past, whole-second origin, retention, RF=2 and dedicated empty
tenants. Origins are explicit http://IP:PORT. VM needs logical read deduplication
(e.g. vmselect -dedup.minScrapeInterval=1ms). Writes remain even on failure.
Cluster names, builds, topology and durability contracts are operator declarations.
Each five-minute window offers 20 scrapes over 299 s, leaving one second for
process turnover. The 24-hour denominator includes all intervening delays.
Optional --storage-origin and --storage-dir each take three storage nodes in
node order. Use only dedicated, read-only mounted data roots for disk accounting.
Keep receipts private. They contain addresses, paths and benchmark selectors.

Only run writes to the target. It keeps at most two generator windows. After
the timed phase it checks the count distribution of every metric in every
window and exact labels/timestamps/values for deterministic export probes.
This does not certify every value, crash durability, saturation or a gate.
"""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
import gzip
import hashlib
import http.client
import importlib.util
import ipaddress
import json
import math
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess
import tempfile
import time
from urllib.parse import urlencode, urlsplit

SPEC = importlib.util.spec_from_file_location("churn_bench", Path(__file__).with_name("churn-bench.py"))
bench = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(bench)

STEP = 15
HOUR = 3600 // STEP
ROUNDS = 24 * HOUR
WINDOW = 20  # Five minutes, entirely within one generation.
TARGETS, GAUGES, COUNTERS, SERIES = 200, 400, 100, 100
ACTIVE = TARGETS * (GAUGES + COUNTERS) * SERIES
ROTATING = SERIES // 10
BATCH = 2000
PERIOD = WINDOW * STEP
# One second per period for client turnover. The clock never restarts at a boundary.
RATE = WINDOW * ACTIVE / (PERIOD - 1)
PROBES = 32
ACK = {
    "hourwing": "HTTP 204, RF=2 synchronous WAL contract on both replicas",
    "vm": "HTTP 200/204, vminsert acceptance only, asynchronous storage",
}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def encode(obj):
    return json.dumps(obj, sort_keys=True, allow_nan=False, separators=(",", ":"))


def decode(text):
    return json.loads(text, object_pairs_hook=bench.unique_keys, parse_constant=reject_number)


def reject_number(value):
    raise ValueError(f"invalid number {value}")


def read(path):
    return decode(path.read_bytes())


def save(path, obj):
    with path.open("x", encoding="utf-8") as stream:
        stream.write(encode(obj) + "\n")


def fingerprint(obj):
    return hashlib.sha256(encode(obj).encode()).hexdigest()


def digest(value):
    require(isinstance(value, str) and re.fullmatch("[a-f0-9]{64}", value), "invalid SHA-256")
    return value


def plan(start_ms, seed=1, concurrency=32):
    require(type(start_ms) is int and 10**12 <= start_ms < 10**13 and start_ms % 1000 == 0,
            "expected a whole-second Unix millisecond origin")
    require(type(seed) is int and 0 <= seed < 2**64, "invalid seed")
    require(type(concurrency) is int and 1 <= concurrency <= ACTIVE // BATCH, "invalid concurrency")
    return dict(format="hourwing-external-v5/1", start_ms=start_ms, seed=seed, concurrency=concurrency,
                targets=TARGETS, gauges=GAUGES, counters=COUNTERS, series_per_metric=SERIES,
                active_series=ACTIVE, step_ms=1000 * STEP, churn_every=HOUR, churn=0.1,
                rounds=ROUNDS, window_rounds=WINDOW, batch=BATCH, duration_s=ROUNDS * STEP,
                new_series_per_transition=ACTIVE // 10, unique_series=ACTIVE + 23 * (ACTIVE // 10),
                total_samples=ROUNDS * ACTIVE, period_s=PERIOD, replay_samples_per_s=RATE,
                order="series", max_retries=0, timeout_s=30, threads=4, probes=PROBES,
                probe_seed="seed XOR absolute round offset")


def check_plan(p):
    require(encode(p) == encode(plan(p["start_ms"], p["seed"], p["concurrency"])), "not the V5 plan")


def origin(url):
    parsed = urlsplit(url)
    ip = ipaddress.ip_address(parsed.hostname)
    host = f"[{ip}]" if ip.version == 6 else str(ip)
    addr = getattr(ip, "ipv4_mapped", None) or ip
    require(parsed.port and "%" not in url and url == f"http://{host}:{parsed.port}"
            and not (addr.is_loopback or addr.is_unspecified or addr.is_link_local or addr.is_multicast),
            "expected an explicit external http://IP:PORT")
    return url


def target(backend, cluster, build, tenant, write_origin, read_origin, storage_origins=()):
    require(backend in ACK and cluster.strip() and build.strip(), "missing target identity")
    if backend == "hourwing":
        parts = tenant.split(":")
        require(len(tenant) <= 128 and len(parts) <= 2 and ".." not in tenant
                and parts[0].lower() not in {"default", "platform"}
                and all(re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_.-]{0,63}", s)
                        and not s.endswith(".") for s in parts), "invalid user RouteKey")
        write_path = read_path = f"/r/{tenant}"
    else:
        require(build == "v1.158.0-cluster", "expected VM v1.158.0-cluster")
        parts = tenant.split(":")
        require(len(parts) <= 2 and all(re.fullmatch(r"0|[1-9][0-9]{0,9}", s)
                                        and int(s) < 2**32 for s in parts), "invalid VM account[:project]")
        write_path = f"/insert/{tenant}/prometheus"
        read_path = f"/select/{tenant}/prometheus"
    storage = [origin(url) for url in storage_origins]
    hosts = [ipaddress.ip_address(urlsplit(u).hostname) for u in storage]
    require(not storage or len(storage) == len({getattr(ip, "ipv4_mapped", None) or ip for ip in hosts}) == 3,
            "provide three distinct storage hosts")
    return dict(backend=backend, cluster=cluster, build=build, tenant=tenant, ack_contract=ACK[backend],
                write_origin=write_origin, read_origin=read_origin, storage_origins=storage,
                write_url=origin(write_origin) + write_path + "/api/v1/write",
                read_base=origin(read_origin) + read_path)


def expected_manifest(p, offset):
    require(type(offset) is int and offset in range(0, ROUNDS, WINDOW), "invalid V5 window")
    start = p["start_ms"] + offset * STEP * 1000
    delta = STEP * 1000 // TARGETS
    return dict(format="hourwing-loadgen/1", workload="avalanche-v0.7.0-scraped",
                targets=TARGETS, gauges=GAUGES, counters=COUNTERS, series_per_metric=SERIES,
                label_count=10, labels_per_series=15, seed=p["seed"], batch=BATCH,
                start_ms=start, end_ms=start + (WINDOW - 1) * STEP * 1000 + (TARGETS - 1) * delta,
                round_offset=offset, rounds=WINDOW, scrape_interval_ms=STEP * 1000,
                target_offset_step_ms=delta, active_series=ACTIVE, unique_series=ACTIVE,
                total_samples=ACTIVE * WINDOW, requests_per_round=ACTIVE // BATCH,
                requests=ACTIVE * WINDOW // BATCH,
                churn=dict(every_rounds=HOUR, fraction=0.1, churning_series_per_metric=ROTATING, cycles=1))


def check_manifest(p, offset, m):
    bench.require_fields(m, expected_manifest(p, offset), "manifest")
    require(type(m["payload_file_bytes"]) is int and m["payload_file_bytes"] > 0, "empty payload")
    digest(m["payloads_sha256"])
    state = m["counter_state"]
    digest(state["sha256"])
    bench.require_fields(state, dict(format="hourwing-counter-state/1", through_round=offset + WINDOW - 1,
                                     origin_ms=p["start_ms"], seed=p["seed"], batch=BATCH,
                                     file_bytes=TARGETS * COUNTERS * SERIES * 8,
                                     scrape_interval_ms=STEP * 1000), "counter_state")
    require(m["generator"]["crate"] == "hourwing-loadgen", "wrong generator")


def invoke(binary, folder, command, args, timeout):
    with (folder / f"{command}.log").open("xb") as log:
        proc = subprocess.run([str(binary), command, *map(str, args)], stdin=subprocess.DEVNULL,
                              stdout=subprocess.DEVNULL, stderr=log, timeout=timeout)
    return proc.returncode


def generate(binary, p, offset, folder, dataset, previous):
    folder.mkdir()
    args = ["--targets", TARGETS, "--gauges", GAUGES, "--counters", COUNTERS,
            "--series-per-metric", SERIES, "--start-ms", p["start_ms"], "--seed", p["seed"],
            "--step-ms", p["step_ms"], "--round-offset", offset, "--rounds", WINDOW,
            "--churn-every", HOUR, "--churn", p["churn"], "--batch", BATCH, "--threads", p["threads"],
            "--out", dataset, "--counter-state"]
    if offset:
        args.extend(["--previous-window", previous])
    code = invoke(binary, folder, "gen", args, 2 * PERIOD)
    require(code == 0, f"gen exit {code} at round {offset}")
    shutil.copyfile(dataset / "manifest.json", folder / "manifest.json")
    m = read(folder / "manifest.json")
    check_manifest(p, offset, m)
    bench.check_payload(dataset, m)
    state = dataset / "counter-state.bin"
    require(state.stat().st_size == m["counter_state"]["file_bytes"]
            and bench.sha256_file(state) == m["counter_state"]["sha256"], "counter checkpoint mismatch")
    return m


def write_errors(r):
    # Rust groups transport failures, retaining at most 20 example lines (including give-ups).
    # A truncated list cannot establish an exact timeout count.
    counts = r["status_counts"]
    transport = counts.get("transport_error", 0)
    logged = sum(bool(re.fullmatch(r"t=[0-9.]+s request=\d+: timeout after \S+", line))
                 for line in r["first_errors"])
    http_errors = {k: n for k, n in counts.items() if k.isdigit() and not 200 <= int(k) < 300}
    return dict(status_counts=counts, http_errors=http_errors, transport_errors=transport,
                observed_timeouts=logged,
                other_or_unclassified_transport=transport - logged, requests_err=r["requests_err"],
                acked_samples=r["acked_samples"],
                unacknowledged_samples=r["samples_planned"] - r["acked_samples"],
                dropped=r["requests_dropped_4xx"], failed=r["requests_failed_after_retries"])


def check_replay(p, dest, m, r):
    bench.validate_replay(r, m, 0, m["requests"], vm=dest["backend"] == "vm")
    bench.require_fields(r, dict(kind="replay", url=dest["write_url"], order=p["order"],
                                 concurrency=p["concurrency"], client_threads=p["threads"],
                                 rate_target_samples_per_s=RATE, duration_limit_s=None, first_errors=[]),
                         "replay")
    require(not {"alternate_url", "urls", "route_acks"}.intersection(r), "unexpected extra destination")
    require(r["latency_ms"]["count"] == m["requests"] and 0 < r["wall_seconds"]
            and r["finished_at_unix_ms"] > r["started_at_unix_ms"], "incomplete replay timing")
    for value in (r["latency_ms"]["p99"], r["max_pacing_lag_ms"], r["wall_seconds"]):
        require(type(value) in (float, int) and math.isfinite(value) and value >= 0, "invalid timing")


def replay(binary, p, dest, folder, dataset, m, report):
    result = folder / "replay.json"
    code = invoke(binary, folder, "replay", [
        "--dir", dataset, "--url", dest["write_url"], "--concurrency", p["concurrency"],
        "--rate", RATE, "--threads", p["threads"], "--order", p["order"], "--max-retries", 0,
        "--timeout", p["timeout_s"], "--preload", "false", "--progress", folder / "progress.csv",
        "--result", result], PERIOD + 2 * p["timeout_s"])
    # Incomplete replays write a useful result before exiting nonzero.
    report["replay_exit"] = code
    r = read(result)
    report["last_write"] = dict(round_offset=m["round_offset"], **write_errors(r))
    require(code == 0, f"replay exit {code}")
    check_replay(p, dest, m, r)
    return r


def fetch(url, timeout=60, limit=2 << 20):
    # Both this client and loadgen use origin-form requests without proxies or redirects.
    u = urlsplit(url)
    conn = http.client.HTTPConnection(u.netloc, timeout=timeout)
    try:
        conn.request("GET", u.path + (("?" + u.query) if u.query else ""))
        reply = conn.getresponse()
        body = reply.read(limit + 1)
        require(len(body) <= limit, "read response exceeds size bound")
        return reply.status, body.decode()
    finally:
        conn.close()


def api(dest, method, **params):
    if dest["backend"] == "vm":
        params.update(nocache=1, deny_partial_response=1)
    return dest["read_base"] + "/api/v1/" + method + "?" + urlencode(params)


def response(row, url):
    request, status, body = row
    require(request == url, "wrong readback request")
    require(status == 200, f"readback HTTP {status}")
    data = decode(body)
    require(data["status"] == "success" and data.get("isPartial", False) is False
            and not data.get("warnings"), "partial or unsuccessful readback")
    return data["data"]


def fresh_route(folder, p, dest, live):
    start = p["start_ms"] // 1000
    url = api(dest, "series", **{"match[]": '{job="avalanche"}', "start": start,
                                 "end": start + p["duration_s"], "limit": 1})
    path = folder / "before.json"
    if live:
        save(path, [url, *fetch(url)])
    require(response(read(path), url) == [], "existing avalanche series in test tenant")


class MissingSamples(ValueError):
    """Read succeeded but expected samples are absent."""


def probe_seed(m):
    # loadgen always selects the same two anchors. Vary only the remaining
    # selections. Expected values still use the workload seed in the manifest.
    return m["seed"] ^ m["round_offset"]


def check_probes(dest, m, receipt):
    bench.require_fields(receipt, dict(kind="verify", url=dest["read_base"], seed=probe_seed(m),
                                       series_checked=PROBES), "verify")
    checks = receipt["checks"]
    require(len(checks) == PROBES and len({c["selector"] for c in checks}) == PROBES,
            "missing or repeated verification probe")
    for i, c in enumerate(checks):
        problem = c["problem"]
        if problem and (problem == "expected exactly 1 series, got 0"
                        or (re.fullmatch(r"expected \d+ samples, got \d+", problem)
                            and c["got_samples"] < WINDOW)):
            raise MissingSamples(f"probe {i} after ACK: {problem}")
        bench.require_fields(c, dict(expected_samples=WINDOW, got_samples=WINDOW, ok=True, problem=None),
                             f"probe {i}")
        sel = c["selector"]
        found = re.search(r'instance="avalanche-(\d+):9001".*series_id="(\d+)"', sel)
        require(found, "missing probe identity")
        t, s = map(int, found.groups())
        cycle = m["round_offset"] // HOUR if s < ROTATING else 0
        require(t < TARGETS and s < SERIES and f'cycle_id="{cycle}"' in sel, "wrong probe generation")
        first = m["start_ms"] + t * m["target_offset_step_ms"]
        require(c["first_ts"] == first and c["last_ts"] == first + (WINDOW - 1) * STEP * 1000,
                "wrong probe interval")
        if i < 2:
            anchor = (0, 0, 0) if i == 0 else (TARGETS - 1, GAUGES + COUNTERS - 1, SERIES - 1)
            require((t, s) == (anchor[0], anchor[2])
                    and f'__name__="{bench.metric_name(anchor[1], GAUGES)}"' in sel,
                    "missing rotating gauge or stable counter")
    bench.require_fields(receipt, dict(ok=True, series_ok=PROBES), "verify")


def check_distribution(data, offset, at_ms):
    """One bin per series ID, containing all targets in the expected cycle.

    Grouping by sample count prevents extra samples on one series from hiding
    missing samples on another. The exact export probes check values separately.
    """
    require(data["resultType"] == "vector" and isinstance(data["result"], list), "not a vector")
    seen = set()
    for row in data["result"]:
        labels = row["metric"]
        ts, count = row["value"]
        require(type(ts) in (int, float) and round(ts * 1000) == at_ms, "wrong evaluation time")
        sid = labels["series_id"]
        require(isinstance(sid, str) and re.fullmatch(r"0|[1-9][0-9]?", sid), "wrong series ID")
        cycle = offset // HOUR if int(sid) < ROTATING else 0
        require(set(labels) == {"series_id", "cycle_id", "samples"} and labels["cycle_id"] == str(cycle),
                "unexpected generation in readback")
        require(isinstance(count, str) and count.isdigit()
                and isinstance(labels["samples"], str) and labels["samples"].isdigit(), "invalid bin")
        if int(labels["samples"]) < WINDOW or int(count) < TARGETS:
            raise MissingSamples(f"series_id={sid}: {count} targets at {labels['samples']} points")
        require(labels["samples"] == str(WINDOW) and count == str(TARGETS) and sid not in seen,
                "extra points, series or duplicate bin")
        seen.add(sid)
    if len(seen) != SERIES:
        raise MissingSamples(f"expected {SERIES} series IDs, saw {len(seen)}")


def count_url(dest, m, metric):
    # Place both endpoints strictly between adjacent target scrapes, even across a churn boundary.
    at = m["end_ms"] + m["target_offset_step_ms"] // 2
    name = bench.metric_name(metric, GAUGES)
    query = f'count_values by (cycle_id,series_id) ("samples",count_over_time({name}[{PERIOD}s]))'
    return api(dest, "query", query=query, time=f"{at / 1000:.3f}"), at


def readback(folder, dest, m, binary=None):
    # The verify command reconstructs expected samples from manifest.json alone.
    result = folder / "verify.json"
    if binary:
        code = invoke(binary, folder, "verify", [
            "--dir", folder, "--url", dest["read_base"], "--series", PROBES,
            "--seed", probe_seed(m), "--result", result], 180)
        require(result.is_file(), f"verify exit {code}, no receipt")
    check_probes(dest, m, read(result))
    if binary:
        require(code == 0, f"verify exit {code}")
    # Bound each query to one metric (20k series x 20 rounds). Store the original
    # responses, including any unsuccessful response, outside the timed write path.
    with gzip.open(folder / "counts.jsonl.gz", "xt" if binary else "rt",
                   encoding="utf-8", compresslevel=1) as rows:
        for metric in range(GAUGES + COUNTERS):
            url, at = count_url(dest, m, metric)
            if binary:
                row = [url, *fetch(url)]
                rows.write(encode(row) + "\n")
            else:
                row = decode(rows.readline())
            try:
                check_distribution(response(row, url), m["round_offset"], at)
            except ValueError as exc:
                raise type(exc)(f"metric {metric}: {exc}") from exc
        if not binary:
            require(not rows.readline(), "extra count queries")


# Resource collection is observational. Never substitute client RSS, filesystem
# free space, compressed request sizes or partially sampled nodes.
def sample_rss(origins):
    samples = []
    for url in origins:
        item = {"origin": url, "unix_ms": time.time_ns() // 1_000_000}
        try:
            status, body = fetch(url + "/metrics", timeout=5, limit=16 << 20)
            item.update(status=status, lines=[line for line in body.splitlines()
                                              if line.startswith("process_resident_memory_bytes ")])
        except (OSError, ValueError, http.client.HTTPException) as exc:
            item["error"] = str(exc)
        samples.append(item)
    return samples


def rss_total(samples, origins):
    require(len(origins) == 3 and [s["origin"] for s in samples] == origins, "missing RSS nodes")
    total = 0
    for node in samples:
        require(node["status"] == 200 and len(node["lines"]) == 1, "missing or ambiguous RSS")
        name, value = node["lines"][0].split()
        n = float(value)
        require(name == "process_resident_memory_bytes" and n.is_integer() and n > 0, "invalid RSS")
        total += int(n)
    return total


def storage_roots(paths, out):
    if not paths:
        return []
    roots = [path.resolve(strict=True) for path in paths]
    require(len(roots) == len({(p.stat().st_dev, p.stat().st_ino) for p in roots}) == 3
            and all(p.is_dir() and p.parent != p and out != p and p not in out.parents
                    and not set(roots).intersection(p.parents) for p in roots),
            "need three distinct, non-overlapping storage data roots outside the output")
    return roots


def allocated(root):
    # Match disk-bytes.py's file allocation unit. Fail closed on unreadable
    # subtrees, concurrent removal and links instead of silently undercounting.
    def failed(error):
        raise error

    size = files = 0
    for directory, dirs, names in os.walk(root, onerror=failed):
        here = Path(directory)
        require(not any((here / d).is_symlink() for d in dirs), "linked storage directory")
        for name in names:
            info = (here / name).lstat()
            require(stat.S_ISREG(info.st_mode) and info.st_nlink == 1, "ambiguous storage file")
            size += info.st_blocks * 512
            files += 1
    require(size > 0 and files, "empty storage directory")
    return dict(files=files, allocated_bytes=size)


def sample_disk(roots):
    samples = []
    for root in roots:
        item = {"root": str(root), "unix_ms": time.time_ns() // 1_000_000}
        try:
            item.update(allocated(root))
        except (OSError, ValueError) as exc:
            item["error"] = str(exc)
        samples.append(item)
    return samples


def window_dir(out, offset):
    return out / f"round-{offset:04d}"


def sleep_until(deadline):
    delay = deadline - time.monotonic()
    if delay > 0:
        time.sleep(delay)


def ingest(out, binary, report):
    p, dest = report["plan"], report["target"]
    with tempfile.TemporaryDirectory(dir=out) as cache, ThreadPoolExecutor(max_workers=2) as pool:
        def prepare(offset, previous):
            return pool.submit(generate, binary, p, offset, window_dir(out, offset),
                               Path(cache) / str(offset), previous)

        pending = prepare(0, None)
        previous = None
        prior_return = 0
        for offset in range(0, ROUNDS, WINDOW):
            report.update(phase="generate", round_offset=offset)
            folder = window_dir(out, offset)
            current = Path(cache) / str(offset)
            m = pending.result()
            # The next checkpoint has been validated and the previous replay is over.
            if previous:
                shutil.rmtree(previous)
            if offset + WINDOW < ROUNDS:
                pending = prepare(offset + WINDOW, current)
            if offset == 0:
                start = time.monotonic()
                report["started_unix_ms"] = time.time_ns() // 1_000_000
            due = start + offset * STEP
            sleep_until(due)
            report.update(phase="replay", replay_exit=None)
            report.pop("last_write", None)
            launched = time.monotonic()
            require(launched - due < STEP, "client missed a full scrape interval")
            rss = pool.submit(sample_rss, dest["storage_origins"])
            r = replay(binary, p, dest, folder, current, m, report)
            finished = time.monotonic()
            report["acked_samples"] += r["acked_samples"]
            timing = dict(launch_s=launched - start, return_s=finished - start,
                          round_offset=offset, rss=rss.result())
            save(folder / "timing.json", timing)
            check_timing(timing, r, offset, prior_return)
            prior_return = timing["return_s"]
            previous = current
        sleep_until(start + p["duration_s"])
        report["write_elapsed_s"] = time.monotonic() - start


def check_timing(timing, r, offset, previous):
    launched, finished = timing["launch_s"], timing["return_s"]
    require(timing["round_offset"] == offset and previous <= launched < finished
            and 0 <= launched - offset * STEP < STEP, "missing or overlapping replay interval")
    # The rate clock starts before the runtime and workers. Only the whole
    # invocation must cover the final scheduled request. First-send to last-ACK
    # excludes worker startup, and cannot be shorter by a full scrape.
    minimum = (WINDOW * ACTIVE - BATCH) / RATE
    require(finished - launched >= minimum
            and minimum - STEP <= r["wall_seconds"] <= finished - launched + 0.001
            and r["finished_at_unix_ms"] - r["started_at_unix_ms"] >= int(minimum * 1000) - 1
            and r["max_pacing_lag_ms"] < STEP * 1000
            and finished < (offset + WINDOW + 1) * STEP, "missed scrape or truncated replay")


def resources(report, rss, disk):
    result = {}
    missing = []
    if len(rss) == ROUNDS // WINDOW:
        result["peak_sampled_rss_bytes_per_active_series"] = max(rss) / ACTIVE
    else:
        missing.append("G7-5: need process RSS from all three storage nodes for every window")
    if (len(disk) == len(report["storage_dirs"]) == 3
            and [node["root"] for node in disk] == report["storage_dirs"]
            and len(set(report["storage_dirs"])) == 3
            and all(type(node.get("allocated_bytes")) is int and node["allocated_bytes"] > 0
                    and type(node.get("files")) is int and node["files"] > 0
                    and node["unix_ms"] >= report["started_unix_ms"] + ROUNDS * STEP * 1000 - 1
                    for node in disk)):
        result["end_of_writes_allocated_bytes_per_logical_sample"] = (
            sum(node["allocated_bytes"] for node in disk) / (ROUNDS * ACTIVE))
    else:
        missing.append("G7-6: need allocated file bytes for all three storage data roots")
    result["missing"] = missing
    return result


def audit(out, report, binary=None):
    """Check every raw window in order. Only the live run supplies a verifier binary."""
    p, dest = report["plan"], report["target"]
    check_plan(p)
    require(report["plan_sha256"] == fingerprint(p), "plan digest mismatch")
    digest(report["loadgen_sha256"])
    require(dest == target(**{key: dest[key] for key in (
        "backend", "cluster", "build", "tenant", "write_origin", "read_origin", "storage_origins")}),
        "inconsistent target")
    fresh_route(out, p, dest, live=False)
    elapsed = report["write_elapsed_s"]
    require(p["duration_s"] <= elapsed < p["duration_s"] + STEP, "not a full 24-hour schedule")
    expected = range(0, ROUNDS, WINDOW)
    require(set(out.glob("round-*")) == {window_dir(out, n) for n in expected}, "wrong window inventory")
    rss, payloads = [], []
    acked = 0
    previous = max_lag = max_start_delay = max_p99 = 0
    last_finish_ms = report["started_unix_ms"]
    for offset in expected:
        if binary:
            report.update(phase="audit", round_offset=offset)
        folder = window_dir(out, offset)
        m = read(folder / "manifest.json")
        check_manifest(p, offset, m)
        payloads.append([offset, m["payloads_sha256"], m["counter_state"]["sha256"]])
        r = read(folder / "replay.json")
        check_replay(p, dest, m, r)
        t = read(folder / "timing.json")
        check_timing(t, r, offset, previous)
        require(last_finish_ms <= r["started_at_unix_ms"] and t["return_s"] <= elapsed
                and abs((r["started_at_unix_ms"] - report["started_unix_ms"]) / 1000 - t["launch_s"]) < STEP,
                "inconsistent replay sequence")
        previous = t["return_s"]
        last_finish_ms = r["finished_at_unix_ms"]
        max_start_delay = max(max_start_delay, t["launch_s"] - offset * STEP)
        max_lag = max(max_lag, r["max_pacing_lag_ms"])
        max_p99 = max(max_p99, r["latency_ms"]["p99"])
        acked += r["acked_samples"]
        if dest["storage_origins"]:
            try:
                require(all(r["started_at_unix_ms"] - STEP * 1000 <= item["unix_ms"] <= last_finish_ms
                            for item in t["rss"]), "RSS outside write window")
                rss.append(rss_total(t["rss"], dest["storage_origins"]))
            except (KeyError, TypeError, ValueError):
                pass  # The raw sample remains in timing.json. No partial peak or ratio.
        if binary:
            report["phase"] = "readback"
        readback(folder, dest, m, binary)
    require(acked == p["total_samples"] == report["acked_samples"], "incomplete ACK coverage")
    require(len({row[1] for row in payloads}) == len(expected), "repeated payload window")
    disk = read(out / "disk.json")
    return dict(payload_sequence_sha256=fingerprint(payloads), windows=len(expected),
                acked_samples=acked, counted_samples=p["total_samples"],
                exact_probe_points=len(expected) * PROBES * WINDOW,
                acked_samples_per_wall_s=acked / elapsed, write_elapsed_s=elapsed,
                max_launch_delay_s=max_start_delay, max_pacing_lag_ms=max_lag, max_window_ack_p99_ms=max_p99,
                **resources(report, rss, disk))


def run(args):
    p = read(args.plan)
    check_plan(p)
    require(p["start_ms"] <= time.time_ns() // 1_000_000, "origin is in the future")
    dest = target(args.backend, args.cluster, args.build, args.tenant, args.write_origin,
                  args.read_origin, args.storage_origin)
    binary = args.loadgen.resolve(strict=True)
    require(binary.is_file() and os.access(binary, os.X_OK), "expected executable loadgen")
    out = args.out.absolute()
    roots = storage_roots(args.storage_dir, out.resolve())
    report = dict(plan=p, plan_sha256=fingerprint(p), target=dest, loadgen_sha256=bench.sha256_file(binary),
                  scope="Declared cluster/build and ACK contract. Active series are per offered scrape. "
                        "Storage disk allocation is measured live before readback, without forced settlement.",
                  storage_dirs=list(map(str, roots)), gate_evaluated=False, write_readback_complete=False,
                  acked_samples=0, phase="empty_tenant")
    out.mkdir(mode=0o700)
    save(out / "input.json", report)
    try:
        fresh_route(out, p, dest, live=True)
        ingest(out, binary, report)
        report["phase"] = "disk"
        save(out / "disk.json", sample_disk(roots))
        report["phase"] = "audit"
        report["summary"] = audit(out, report, binary)
        require(bench.sha256_file(binary) == report["loadgen_sha256"], "loadgen changed during run")
        report.update(phase="finished", write_readback_complete=True)
    except Exception as exc:
        report["error"] = dict(kind=type(exc).__name__, message=str(exc))
        raise
    finally:
        save(out / "result.json", report)
    return report


def checked_run(out, backend):
    report = read(out / "result.json")
    require(report["target"]["backend"] == backend and report["write_readback_complete"] is True
            and report["phase"] == "finished" and report["gate_evaluated"] is False
            and "error" not in report, f"incomplete {backend} run")
    before = read(out / "input.json")
    bench.require_fields(report, {k: before[k] for k in (
        "target", "storage_dirs", "plan", "plan_sha256", "loadgen_sha256")}, "input")
    require(encode(audit(out, report)) == encode(report["summary"]), "raw evidence differs from summary")
    return report


def compare(hw, vm):
    require(hw["plan_sha256"] == vm["plan_sha256"] and hw["plan"] == vm["plan"]
            and hw["loadgen_sha256"] == vm["loadgen_sha256"]
            and hw["summary"]["payload_sequence_sha256"] == vm["summary"]["payload_sequence_sha256"],
            "different plan, loadgen or payload sequence")
    ratios = {}
    for key in ("acked_samples_per_wall_s", "peak_sampled_rss_bytes_per_active_series",
                "end_of_writes_allocated_bytes_per_logical_sample"):
        if key in hw["summary"] and key in vm["summary"]:
            ratios[key] = hw["summary"][key] / vm["summary"][key]
    return dict(gate_evaluated=False, plan_sha256=hw["plan_sha256"], hourwing_over_vm=ratios,
                hourwing=dict(target=hw["target"], **hw["summary"]),
                vm=dict(target=vm["target"], **vm["summary"]),
                scope="Paced ACK rates under distinct contracts. Disk is live, without forced settlement.")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="action", required=True)
    create = sub.add_parser("plan", help="write a small immutable plan, no payloads or network")
    create.add_argument("--start-ms", type=int, required=True)
    create.add_argument("--seed", type=int, default=1)
    create.add_argument("--concurrency", type=int, default=32)
    create.add_argument("--out", type=Path, required=True)
    live = sub.add_parser("run", help="write one isolated target and verify all windows")
    for name in ("plan", "loadgen", "out"):
        live.add_argument("--" + name, type=Path, required=True)
    live.add_argument("--backend", choices=tuple(ACK), required=True)
    for name in ("cluster", "build", "tenant", "write-origin", "read-origin"):
        live.add_argument("--" + name, required=True)
    live.add_argument("--storage-origin", nargs=3, default=[], help="three storage HTTP origins for RSS")
    live.add_argument("--storage-dir", nargs=3, type=Path, default=[], help="three mounted data roots")
    pair = sub.add_parser("compare", help="offline audit and descriptive ratios of two run directories")
    pair.add_argument("--hourwing", type=Path, required=True)
    pair.add_argument("--vm", type=Path, required=True)
    args = parser.parse_args(argv)
    try:
        if args.action == "plan":
            value = plan(args.start_ms, args.seed, args.concurrency)
            save(args.out, value)
        elif args.action == "run":
            value = run(args)
        else:
            value = compare(checked_run(args.hourwing, "hourwing"), checked_run(args.vm, "vm"))
        print(encode(value))
    except (OSError, EOFError, ValueError, TypeError, ArithmeticError, LookupError, RuntimeError,
            http.client.HTTPException, subprocess.TimeoutExpired) as exc:
        parser.exit(1, f"{type(exc).__name__}: {exc}\n")


if __name__ == "__main__":
    main()

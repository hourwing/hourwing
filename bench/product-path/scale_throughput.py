#!/usr/bin/env python3
"""G8-4 measurement aid for existing isolated RF=2 clusters. No lifecycle operations.

Run collect once with --nodes 3 and once with --nodes 6, each on a fresh /r/large
route. Supply all ID=http://IP:PORT endpoints, the same loadgen gen corpus and
the same settings. Writes remain on the servers even on failure. Use a separate
load driver. --independent-hosts is an operator declaration, not proof of isolation.
--profile-sha256 identifies the common server binary, quotas, disk and client
resource settings supplied by the operator. Keep that source record separately.

Levels are increasing numbers of full scrapes per window. For example, --waves 3
--levels 1 2 3 4 needs 31 corpus rounds (one warmup plus 3 * 10), >=6 batches
per round. Each window paces writes over --duration-s with concurrent, exact
queries on node 1 at the previous completed scrape. --max-lag-ms bounds client
lag and reserves the same extra time for startup and final drain in every window.
Charge the entire window, including idle time, to the verified ACK count.

compare --three three.json --six six.json --out comparison.json is offline.
Bounds bracket the tested ladder under a monotone response assumption. Only a
fully audited, on-time latency miss can bound a level from above. No extrapolation,
formal verdict, A/A noise estimate, host attestation or restart/disk audit.
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
from fractions import Fraction
import hashlib
import json
import math
from pathlib import Path
import re
import subprocess
import tempfile
import time

import capacity_external as external
from capacity_external import Failure, bench, positive, require


FORMAT = "hourwing-scale-throughput/1"
MANIFEST_KEYS = (
    "format workload targets gauges counters series_per_metric seed start_ms end_ms "
    "scrape_interval_ms target_offset_step_ms churn active_series unique_series rounds "
    "requests_per_round requests batch total_samples payload_file_bytes payloads_sha256"
).split()
TIMEOUT = 30


def digest(value):
    data = json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)
    return hashlib.sha256(data.encode()).hexdigest()


def sha(value):
    return isinstance(value, str) and re.fullmatch("[0-9a-f]{64}", value)


def number(value):
    return type(value) in (float, int) and math.isfinite(value) and value >= 0


def plan_for(args):
    args.loadgen = args.loadgen.resolve(strict=True)
    m = external.dataset(args.dataset)
    return dict(dataset={k: m[k] for k in MANIFEST_KEYS}, loadgen_sha256=bench.sha256_file(args.loadgen),
                profile_sha256=args.profile_sha256, release=args.release, writers=args.writers,
                levels=args.levels, waves=args.waves, duration_s=args.duration_s,
                max_lag_ms=args.max_lag_ms, write_p99_ms=args.write_p99_ms,
                read_p99_ms=args.read_p99_ms, qps=args.qps, timeout_s=TIMEOUT,
                query_node=1, route=bench.ROUTE, max_errors=0, max_retries=0)


def check_plan(plan):
    m, levels = plan["dataset"], plan["levels"]
    external.check_dimensions(m)
    bench.require_fields(plan, dict(timeout_s=TIMEOUT, query_node=1, route=bench.ROUTE,
                                    max_errors=0, max_retries=0), "plan")
    require(set(m) == set(MANIFEST_KEYS) and positive(m["payload_file_bytes"])
            and sha(m["payloads_sha256"]) and sha(plan["loadgen_sha256"]) and sha(plan["profile_sha256"])
            and re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+", plan["release"]), "invalid corpus or build")
    require(all(positive(plan[k]) for k in ("duration_s", "writers", "qps", "waves", "max_lag_ms"))
            and all(number(plan[k]) and plan[k] > 0 for k in ("write_p99_ms", "read_p99_ms"))
            and plan["max_lag_ms"] < plan["duration_s"] * 1000
            and plan["waves"] >= 2 and plan["duration_s"] * plan["qps"] >= 2,
            "invalid bounds or insufficient repeated load")
    require(isinstance(levels, list) and levels and all(positive(n) for n in levels)
            and sorted(set(levels)) == levels and m["requests_per_round"] >= 6
            and m["rounds"] == 1 + plan["waves"] * sum(levels),
            "need increasing levels and exactly the planned corpus rounds")


def inspect(args, urls, report, active=None):
    """Require matching host specs, storage IPs, route isolation and memory limits."""
    profiles = []
    scopes = []

    def observe(data, metrics):
        nodes, summary, raft = data["nodes"], data["summary"], data["raft"]
        require(type(data["replication_factor"]) is int and positive(data["self"]["pid"])
                and all(positive(i) for group in (raft["storage_nodes"], raft["members"], raft["learners"],
                                                 *raft["applied_voter_configs"]) for i in group),
                "invalid storage or voter identity")
        # Storage RPC addresses can be on a different network from HTTP.
        external.endpoints([f'{n["node_id"]}=http://{n["peer_addr"]}' for n in nodes], len(urls))
        require(type(summary["total_active_series"]) is int and summary["total_active_series"] == (active or 0)
                and len(summary["active_series_by_route"]) == int(active is not None)
                and sum(n["active_series"] for n in nodes) == (active or 0),
                "expected an isolated benchmark tenant")
        if active is not None:
            scopes.append(summary["active_series_by_route"][0]["scope_id"])
        for n in nodes:
            host = n["host"]
            require(positive(host["vcpus"]) and positive(host["memory_total_bytes"]) and host["arch"]
                    and data["allocator"] and (n["retention_period_ms"] is None or positive(n["retention_period_ms"]))
                    and type(n["active_series"]) is int and n["active_series"] >= 0,
                    "incomplete host telemetry")
            profiles.append(digest([host, n["retention_period_ms"], data["allocator"],
                                    metrics["hourwing_memory_target_bytes"]]))

    view = external.inspect_cluster(args, urls, report, active, observe=observe)
    require(len(set(profiles)) == 1 and len(set(scopes)) <= 1, "inconsistent node settings or tenant")
    version, build, leader, term, peers, layout = view
    require(set(build) == {"release", "cluster_versions", "peer_protocol"}
            and all(set(build[key]) == {"min", "max"} for key in ("cluster_versions", "peer_protocol")),
            "unexpected build metadata")
    report[report["stage"]] = dict(
        node_ids=list(urls), voters=list(external.NODES), learners=list(urls)[3:],
        replication_factor=2, cluster_version=version, build=build, leader=leader, term=term,
        layout=[[key, *layout[key]] for key in sorted(layout)], resources_sha256=profiles[0],
        scope_id=scopes[0] if scopes else None, active_series=active or 0)
    return peers


def check_topology(report):
    ids = external.storage_ids(report["nodes"])
    before, after = report["preflight"], report["postflight"]
    bench.require_fields(before, dict(node_ids=ids, voters=list(external.NODES), learners=ids[3:],
                                     replication_factor=2, scope_id=None, active_series=0), "topology")
    build, version = before["build"], before["cluster_version"]
    require(positive(version) and build["release"] == report["plan"]["release"]
            and build["cluster_versions"]["min"] <= version <= build["cluster_versions"]["max"]
            and positive(before["term"]) and positive(before["leader"]) and before["leader"] in external.NODES
            and all(positive(n) for field in ("node_ids", "voters", "learners") for n in before[field])
            and sha(before["resources_sha256"]), "missing build or host evidence")
    for key in ("cluster_versions", "peer_protocol"):
        low, high = build[key]["min"], build[key]["max"]
        require(positive(low) and positive(high) and low <= high, "invalid version range")
    layout = before["layout"]
    require([row[0] for row in layout] == list(range(1, 65)) and {row[1] for row in layout} == set(ids)
            and all(all(positive(n) for n in row) and len(row) == 4 and row[2] in ids
                    and row[1] != row[2] for row in layout), "incomplete RF=2 layout")
    expected = dict(before, scope_id=after["scope_id"], active_series=report["plan"]["dataset"]["active_series"])
    require(positive(after["scope_id"]) and digest(after) == digest(expected), "cluster changed during load")
    return dict(build=build, cluster_version=version, resources_sha256=before["resources_sha256"],
                scope_id=after["scope_id"])


def windows(plan):
    first = 1  # Scrape zero was the untimed warmup.
    for level in plan["levels"]:
        for wave in range(1, plan["waves"] + 1):
            yield dict(level=level, wave=wave, first_round=first)
            first += level


def window_ns(plan):
    return (plan["duration_s"] * 1000 + plan["max_lag_ms"]) * 1_000_000


def query_tip(m, first):
    return (m["start_ms"] + (first - 1) * bench.SCRAPE_MS) / 1000


def pick_numbers(data, keys):
    # Never copy URLs, commands, paths, labels or server error text into a receipt.
    return {k: data[k] for k in keys.split() if number(data.get(k))}


def counts(cell):
    return {k: n for k, n in cell.items()
            if re.fullmatch(r"[1-5][0-9]{2}|error|transport_error", k) and type(n) is int}


def invoke(args, dest, start, command, *flags):
    dest["launch_lag_ns"] = time.monotonic_ns() - start
    try:
        proc = subprocess.run([str(args.loadgen), command, *flags], capture_output=True,
                              timeout=args.duration_s + TIMEOUT + 120)
    except subprocess.TimeoutExpired:
        dest["timeout"] = True
        raise
    finally:
        dest["elapsed_ns"] = time.monotonic_ns() - start
    dest["exit_code"] = proc.returncode
    return json.loads(proc.stdout, object_pairs_hook=bench.unique_keys)


def write(args, urls, plan, row, start):
    m, dest = plan["dataset"], row["write"]
    targets = [url + bench.HW_API + "/write" for url in urls.values()]
    first = row["first_round"] * m["requests_per_round"]
    requests = row["level"] * m["requests_per_round"]
    rate = row["level"] * m["active_series"] / plan["duration_s"]
    raw = invoke(args, dest, start, "replay", "--dir", str(args.dataset), "--urls", ",".join(targets),
                 "--order", "shards", "--concurrency", str(args.writers), "--max-retries", "0",
                 "--timeout", str(TIMEOUT), "--preload", "false", "--first-request", str(first),
                 "--requests", str(requests), "--rate", str(rate))
    # replay emits useful counters even on nonzero exit. Record them before validation.
    dest.update(pick_numbers(raw, "first_request requests_planned requests_ok requests_err retries "
                             "requests_dropped_4xx requests_failed_after_retries samples_planned acked_samples "
                             "acked_samples_per_s wall_seconds max_pacing_lag_ms started_at_unix_ms "
                             "finished_at_unix_ms concurrency rate_target_samples_per_s"))
    dest.update(complete=raw.get("complete") is True, stopped_by_duration=raw.get("stopped_by_duration") is not False,
                status_counts=counts(raw.get("status_counts", {})), first_error_count=len(raw["first_errors"]),
                latency_ms=pick_numbers(raw["latency_ms"], "count p50 p90 p99 max mean"),
                nodes={str(i): pick_numbers(raw["route_acks"].get(target, {}), "requests_ok acked_samples")
                       for i, target in enumerate(targets, 1)})
    external.check_replay(raw, m, targets, args.writers, rate, first, requests)
    require(dest["exit_code"] == 0 and raw["duration_limit_s"] is None
            and raw["preload"]["done"] is False, "failed or inconsistent loadgen replay")
    dest["manifest_sha256"] = raw["manifest_sha256"]


def read(args, url, plan, row, start, path):
    m, dest = plan["dataset"], row["read"]
    tip = query_tip(m, row["first_round"])
    raw = invoke(args, dest, start, "query", "--url", url, "--queries", str(path),
                 "--check-results", "exact", "--qps", str(args.qps), "--warmup", "0",
                 "--duration", str(args.duration_s), "--timeout", str(TIMEOUT), "--concurrency", "64")
    dest.update(pick_numbers(raw, "started_unix_ms duration_s qps_target wall_s max_schedule_lag_ms concurrency"))
    cell = raw["overall"]
    dest.update(pick_numbers(cell, "requests results_checked"))
    dest.update(statuses=counts(cell["statuses"]), errors=len(cell["errors"]),
                latency_ms=pick_numbers(cell["latency_ms"], "p50 p90 p99 p999 max"))
    external.check_query(raw, url, m, tip, args.qps, args.duration_s)
    entry = raw["queries"][external.count_query(m, tip)["name"]]
    ref = entry["reference"]
    require(dest["exit_code"] == 0 and entry["latency_ms"] == cell["latency_ms"]
            and set(ref) == {"resultType", "result"} and set(ref["result"][0]) == {"metric", "value"},
            "failed or inconsistent loadgen query")
    dest.update(reference=ref, result_sha256=entry["first_result"]["sha256"])


def check_timing(cell, wall, lag, plan):
    require(positive(cell["elapsed_ns"]) and "timeout" not in cell and "error" not in cell
            and type(cell["launch_lag_ns"]) is int and 0 <= cell["launch_lag_ns"] <= plan["max_lag_ms"] * 1_000_000
            and number(lag) and lag <= plan["max_lag_ms"]
            and number(wall) and 0 < wall <= (cell["elapsed_ns"] - cell["launch_lag_ns"]) / 1e9 + 0.0005
            and cell["elapsed_ns"] <= window_ns(plan), "late or inconsistent client timing")
    latency = cell["latency_ms"]
    times = [latency[k] for k in ("p50", "p90", "p99", "max")]
    require(all(number(t) for t in times) and sorted(times) == times
            and times[-1] <= wall * 1000 + 0.5, "inconsistent latency observations")


def check_write(row, plan, nodes):
    m, w = plan["dataset"], row["write"]
    requests = row["level"] * m["requests_per_round"]
    samples = row["level"] * m["active_series"]
    rate = samples / plan["duration_s"]
    bench.require_fields(w, dict(
        exit_code=0, manifest_sha256=m["payloads_sha256"], concurrency=plan["writers"],
        first_request=row["first_round"] * m["requests_per_round"], requests_planned=requests,
        rate_target_samples_per_s=rate, requests_ok=requests, requests_err=0, retries=0,
        requests_dropped_4xx=0, requests_failed_after_retries=0, first_error_count=0,
        samples_planned=samples, acked_samples=samples, complete=True, stopped_by_duration=False,
        status_counts={"204": requests}), "write")
    bench.require_fields(w["latency_ms"], {"count": requests}, "ACK timings")
    external.check_route_acks(w["nodes"], list(map(str, external.storage_ids(nodes))), m, requests)
    wall, observed = w["wall_seconds"], w["acked_samples_per_s"]
    require(number(wall) and wall > 0 and number(observed) and observed > 0 and "timeout" not in w
            and positive(w["started_at_unix_ms"]) and positive(w["finished_at_unix_ms"])
            and wall * 1000 - 1.5 <= w["finished_at_unix_ms"] - w["started_at_unix_ms"]
            <= w["elapsed_ns"] / 1e6 + 1,
            "missing write interval")
    # loadgen rounds first-send to last-ACK time to ms and throughput to whole samples/s.
    require((wall - 0.0005) * (observed - 0.5) <= samples <= (wall + 0.0005) * (observed + 0.5),
            "reported ACK rate contradicts count or elapsed time")
    if row["first_round"]:
        check_timing(w, wall, w["max_pacing_lag_ms"], plan)
        last_batch = (m["active_series"] - 1) % m["batch"] + 1
        require(wall + 0.0005 + plan["max_lag_ms"] / 1000 >= (samples - last_batch) / rate,
                "replay too short for paced load")


def check_window(row, plan, nodes):
    check_write(row, plan, nodes)
    m, w, r = plan["dataset"], row["write"], row["read"]
    total = plan["qps"] * plan["duration_s"]
    bench.require_fields(r, dict(exit_code=0, duration_s=float(plan["duration_s"]),
                                qps_target=float(plan["qps"]), concurrency=64, requests=total,
                                results_checked=total, errors=0, statuses={"200": total}), "read")
    tip = query_tip(m, row["first_round"])
    require(r["query_sha256"] == digest(external.count_query(m, tip)), "different query workload")
    snapshot = r["reference"]
    ts, value = snapshot["result"][0]["value"]
    require(snapshot == dict(resultType="vector", result=[dict(metric={}, value=[tip, value])])
            and ts == tip and isinstance(value, str) and float(value) == m["series_per_metric"]
            and r["result_sha256"] == bench.result_digest(snapshot), "wrong query answer or digest")
    check_timing(r, r["wall_s"], r["max_schedule_lag_ms"], plan)
    # query.rs schedules its first request 50 ms after started_unix_ms.
    skew = r["started_unix_ms"] + 50 - w["started_at_unix_ms"]
    require(positive(r["started_unix_ms"]) and abs(skew) <= plan["max_lag_ms"]
            and r["wall_s"] + 0.0005 >= (total - 1) / plan["qps"]
            and -r["wall_s"] * 1000 < skew < w["wall_seconds"] * 1000,
            "missing concurrent query load")
    return (w["latency_ms"]["p99"] <= plan["write_p99_ms"]
            and r["latency_ms"]["p99"] <= plan["read_p99_ms"])


def measure(args, urls, report):
    plan = report["plan"]
    warm = dict(level=1, first_round=0, write={})
    report.update(stage="warmup", warmup=warm)
    write(args, urls, plan, warm, time.monotonic_ns())
    check_write(warm, plan, args.nodes)
    report["stage"] = "windows"
    with tempfile.TemporaryDirectory(prefix="hw-scale-") as tmp, ThreadPoolExecutor(2) as pool:
        path = Path(tmp) / "count.jsonl"
        epoch = time.monotonic_ns()
        for index, window in enumerate(windows(plan)):
            row = dict(**window, write={}, read={})
            report["rows"].append(row)
            tip = query_tip(plan["dataset"], row["first_round"])
            spec = external.count_query(plan["dataset"], tip)
            path.write_text(json.dumps(spec) + "\n")
            row["read"]["query_sha256"] = digest(spec)
            start = epoch + index * window_ns(plan)
            time.sleep(max(0, start - time.monotonic_ns()) / 1e9)
            writer = pool.submit(write, args, urls, plan, row, start)
            reader = pool.submit(read, args, urls[1], plan, row, start, path)
            writer.result()
            reader.result()
            row["within_latency"] = check_window(row, plan, args.nodes)
        end = epoch + len(report["rows"]) * window_ns(plan)
        time.sleep(max(0, end - time.monotonic_ns()) / 1e9)


def collect(args, report):
    urls = external.endpoints(args.endpoint, args.nodes)
    require(args.independent_hosts and args.cluster.strip(), "missing host declaration or cluster")
    report.update(format=FORMAT, independent_hosts_declared=True, nodes=args.nodes, rows=[], stage="dataset")
    plan = plan_for(args)
    check_plan(plan)
    report["plan"] = plan
    report["stage"] = "preflight"
    peers = inspect(args, urls, report)
    measure(args, urls, report)
    report["stage"] = "export"
    m = plan["dataset"]
    report["verified_points"] = bench.verify_chunk_export(urls[1], m)
    require(report["verified_points"] == m["total_samples"], "incomplete point audit")
    report["stage"] = "postflight"
    require(peers == inspect(args, urls, report, m["active_series"]), "peer changed during load")
    check_topology(report)
    require(plan == plan_for(args), "corpus or loadgen changed during load")


def bounds(report, nodes):
    """Recompute from the raw windows, never take a saved verdict or the offered rate."""
    bench.require_fields(report, dict(format=FORMAT, nodes=nodes, gate_evaluated=False, completed=True,
                                     stage="done", independent_hosts_declared=True), "collection")
    require("error" not in report, "collection failed")
    plan, rows, warm = report["plan"], report["rows"], report["warmup"]
    check_plan(plan)
    profile = check_topology(report)
    bench.require_fields(report, {"verified_points": plan["dataset"]["total_samples"]}, "export")
    bench.require_fields(warm, dict(level=1, first_round=0), "warmup")
    check_write(warm, plan, nodes)
    require(len(rows) == len(plan["levels"]) * plan["waves"], "missing or extra windows")
    previous = warm["write"]["finished_at_unix_ms"]
    steps = []
    first_start = rows[0]["write"]["started_at_unix_ms"]
    for index, (row, expected) in enumerate(zip(rows, windows(plan))):
        bench.require_fields(row, expected, "window")
        within = check_window(row, plan, nodes)
        w, r = row["write"], row["read"]
        scheduled = first_start + index * (window_ns(plan) // 1_000_000)
        require(row["within_latency"] is within and w["started_at_unix_ms"] >= previous
                and abs(w["started_at_unix_ms"] - scheduled) <= plan["max_lag_ms"]
                and "error" not in row, "inconsistent or overlapping windows")
        previous = w["finished_at_unix_ms"]
        if row["wave"] == 1:
            steps.append(dict(level=row["level"], acked_samples=0, waves=[]))
        step = steps[-1]
        step["acked_samples"] += w["acked_samples"]
        step["waves"].append(dict(write_p99_ms=w["latency_ms"]["p99"], read_p99_ms=r["latency_ms"]["p99"],
                                  within_latency=within))
    lower = upper = None
    consistent = True
    elapsed = window_ns(plan) * plan["waves"] / 1e9
    for step in steps:
        ok = [wave["within_latency"] for wave in step["waves"]]
        acked = step["acked_samples"]
        step["verified_samples_per_s"] = acked / elapsed
        if all(ok):
            if upper is not None:
                consistent = False
            lower = acked
        elif any(ok):
            consistent = False
        elif upper is None:
            upper = acked
    if not consistent:
        lower = upper = None
    return profile, dict(steps=steps, consistent=consistent, seconds_per_level=elapsed,
                         lower_samples_per_s=lower / elapsed if lower else None,
                         upper_samples_per_s=upper / elapsed if upper else None), lower, upper


def criterion():
    path = Path(__file__).resolve().parents[2] / "docs" / "gates.json"
    gates = json.loads(path.read_text(), object_pairs_hook=bench.unique_keys)
    gate, = (g for g in gates["gates"] if g["id"] == "M1-G8")
    rule, = (r for r in gate["criteria"] if r["id"] == "G8-4")
    bench.require_fields(rule, dict(kind="ratio", threshold_status="confirmed", min=1.7), "G8-4")
    return rule["min"]


def compare(args, report):
    report.update(stage="compare", criterion="G8-4", minimum=criterion(), sources={})
    inputs = {}
    for nodes, path in ((3, args.three), (6, args.six)):
        raw = path.read_bytes()
        report["sources"][str(nodes)] = hashlib.sha256(raw).hexdigest()
        inputs[nodes] = json.loads(raw, object_pairs_hook=bench.unique_keys)
    three, report["three"], lo3, hi3 = bounds(inputs[3], 3)
    six, report["six"], lo6, hi6 = bounds(inputs[6], 6)
    require(three == six and digest(inputs[3]["plan"]) == digest(inputs[6]["plan"]),
            "different build, resources, corpus, load or bounds")
    # Common denominators cancel. Compare exact counts, including equality at 1.7.
    low = Fraction(lo6, hi3) if lo3 and lo6 and hi3 else None
    high = Fraction(hi6, lo3) if hi6 and lo3 else None
    target = Fraction(str(report["minimum"]))
    report.update(ratio_lower=float(low) if low else None, ratio_upper=float(high) if high else None,
                  evidence="insufficient")
    if low and low >= target:
        report["evidence"] = "lower_bound_meets_minimum"
    elif high and high < target:
        report["evidence"] = "upper_bound_below_minimum"


class Parser(argparse.ArgumentParser):
    def error(self, message):
        super().error("invalid scale arguments (see --help)")


def main(argv=None):
    parser = Parser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter,
                    allow_abbrev=False)
    modes = parser.add_subparsers(required=True)
    live = modes.add_parser("collect", allow_abbrev=False, help="write to an existing isolated cluster")
    live.set_defaults(action=collect)
    live.add_argument("--nodes", required=True, type=int, choices=[3, 6])
    live.add_argument("--independent-hosts", required=True, action="store_true",
                      help="declare one independently verified host per node")
    live.add_argument("--endpoint", required=True, action="append", metavar="ID=http://IP:PORT")
    live.add_argument("--cluster", required=True)
    live.add_argument("--release", required=True)
    live.add_argument("--profile-sha256", required=True, help="common build and resource profile digest")
    live.add_argument("--loadgen", required=True, type=Path)
    live.add_argument("--dataset", required=True, type=Path)
    live.add_argument("--levels", required=True, type=int, nargs="+", help="scrapes per timed window")
    for key in ("waves", "writers", "duration-s", "max-lag-ms", "qps"):
        live.add_argument("--" + key, type=int, required=True)
    for key in ("write-p99-ms", "read-p99-ms"):
        live.add_argument("--" + key, type=float, required=True)
    offline = modes.add_parser("compare", allow_abbrev=False, help="compare two receipts offline")
    offline.set_defaults(action=compare)
    offline.add_argument("--three", type=Path, required=True)
    offline.add_argument("--six", type=Path, required=True)
    for mode in (live, offline):
        mode.add_argument("--out", type=Path, required=True, help="create a new local receipt")
    args = parser.parse_args(argv)
    report = dict(gate_evaluated=False, completed=False, stage="configuration")
    try:
        with args.out.open("x") as output:
            try:
                args.action(args, report)
                report.update(completed=True, stage="done")
            except Failure as error:
                report["error"] = str(error)
            except (TimeoutError, subprocess.TimeoutExpired):
                report["error"] = "timeout"
            except (Exception, KeyboardInterrupt) as error:
                report["error"] = type(error).__name__
            output.write(json.dumps(report, indent=2, allow_nan=False) + "\n")
    except OSError:
        raise SystemExit("cannot create or write a new local receipt") from None
    if not report["completed"]:
        raise SystemExit(f"scale {report['stage']} failed: {report['error']}")
    if args.action is compare:
        print("G8-4 measurement only", report["evidence"])
        if report["evidence"] != "lower_bound_meets_minimum":
            raise SystemExit(1)
    else:
        print("collected", len(report["rows"]), "windows and verified", report["verified_points"], "points")


if __name__ == "__main__":
    main()

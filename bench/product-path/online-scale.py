#!/usr/bin/env python3
"""Exercise an actual 3 -> 4 -> 5 -> 6 join on one machine. No client request retries.

With --new-series N, write N fresh IDs once after each joined steady stage, outside
the timed waves. Report local G8-3 observations separately from the fixed load.
"""

import argparse
import importlib.util
import json
import subprocess
import tempfile
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.parse import urlencode

from cluster import peer_status

spec = importlib.util.spec_from_file_location("mixed", Path(__file__).with_name("mixed-scale.py"))
mixed = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mixed)
latency = mixed.latency


def join(cluster, node):
    if node != len(cluster.http) + 1 or not 4 <= node <= 6:
        raise ValueError("add one storage node at a time")
    root = cluster.work
    subprocess.run([str(cluster.binary), "cert", "--out", str(root / "tls"), "--nodes", str(node)],
                   check=True, stdout=subprocess.DEVNULL)
    port, peer = latency.free_ports(2)
    (root / f"data-{node}").mkdir()
    config_path = root / "cluster.json"
    config = json.loads(config_path.read_text())
    config.setdefault("join_peers", {})[str(node)] = f"127.0.0.1:{peer}"
    staging = root / "cluster.tmp"
    staging.write_text(json.dumps(config))
    staging.replace(config_path)
    layout_path = root / "layout.json"
    layout = json.loads(layout_path.read_text())
    layout["http"][str(node)] = port
    layout["peer"][str(node)] = peer
    layout_path.write_text(json.dumps(layout))
    cluster.http[node] = port
    cluster.launch(True, "join", nodes=[node])


def status(cluster):
    code, body = latency.get(cluster.http[1], "/api/v1/status/cluster")
    if code != 200:
        raise RuntimeError(f"status HTTP {code}: {body[:180]!r}")
    return json.loads(body)["data"]


def ready(data, count):
    raft = data["raft"]
    return (raft["storage_nodes"] == list(range(1, count + 1)) and raft["expansion"] is None
            and raft["members"] == [1, 2, 3] and raft["learners"] == list(range(4, count + 1))
            and len(data["nodes"]) == count
            and all(node["healthy"] and node["primary_tablets"] for node in data["nodes"])
            and len(data["tablets"]) == 64 and all(
                tablet["primary_lease_valid"] and tablet["primary_caught_up"]
                and tablet["secondary_caught_up"] and tablet["primary_node"] != tablet["secondary_node"]
                for tablet in data["tablets"]))


def verify_replicas(cluster, data, expected=64, *, active_scope=None):
    """Inspect both disks' local watermarks between stages, after the last write ACK."""
    peers = json.loads((cluster.work / "layout.json").read_text())["peer"]
    copies = {}
    if active_scope is not None:
        active = {n["node_id"]: n["active_series"] for n in data["nodes"]}
    for node, proc in cluster.procs.items():
        storage = peer_status(cluster.work / "tls", node, peers[str(node)])["storage"]
        if storage["node"] != node or storage["pid"] != proc.pid or storage["poisoned"]:
            raise RuntimeError(f"storage identity or durability failure on {node}")
        if active_scope is not None:
            # HTTP cluster status can substitute zero for a missing storage counter.
            # STATUS omits zero-count scopes, but must supply the map and the total.
            count = active[node]
            scopes = {str(active_scope): count} if count else {}
            if (storage["active_series"] != count or storage["active_series_by_scope"] != scopes):
                raise RuntimeError(f"G8-3 inconsistent peer active counts on node {node}")
        for tablet in storage["tablets"]:
            role = tablet["role"].lower()
            if role not in ("primary", "secondary"):
                continue
            key = (tablet["tablet"], role)
            if key in copies or tablet["durable"] != tablet["committed"]:
                raise RuntimeError(f"duplicate role or uncommitted write on {node}: {tablet}")
            copies[key] = node, tablet["epoch"], tablet["committed"]
    verified = {}
    for route in data["tablets"]:
        tablet = route["tablet_id"]
        primary, epoch, committed = copies[tablet, "primary"]
        if (primary != route["primary_node"] or primary == route["secondary_node"]
                or epoch != route["epoch"]
                or copies[tablet, "secondary"] != (route["secondary_node"], epoch, committed)):
            raise RuntimeError(f"divergent replica watermarks on tablet {tablet}")
        verified[tablet] = committed
    if len(verified) != expected or len(copies) != 2 * expected:
        raise RuntimeError(f"expected {expected} distinct primary and secondary pairs")
    return len(verified)


def primary_snapshot(cluster, count, expected):
    """Sample a quiescent, single-tenant cluster. Only primaries own active counts."""
    try:
        data = status(cluster)
        if (data["mode"] != "product" or data["replication_factor"] != 2
                or not ready(data, count)):
            raise RuntimeError("G8-3 missing converged RF=2 coverage")
        nodes = sorted(data["nodes"], key=lambda n: n["node_id"])
        ids = [n["node_id"] for n in nodes]
        if ids != list(range(1, count + 1)) or any(type(i) is not int for i in ids):
            raise RuntimeError(f"G8-3 missing or duplicate node: {ids}")
        active = [n["active_series"] for n in nodes]
        summary = data["summary"]
        routes = summary["active_series_by_route"]
        if (any(type(n) is not int or n < 0 for n in active) or sum(active) != expected
                or summary["total_active_series"] != expected or len(routes) != 1
                or routes[0]["route_key"] != "large" or routes[0]["active_series"] != expected
                or type(routes[0]["scope_id"]) is not int):
            raise RuntimeError(f"G8-3 expected {expected} active IDs on large, observed {active}")
        tablets = data["tablets"]
        for role in ("primary", "secondary"):
            assigned = Counter(t[role + "_node"] for t in tablets)
            if (assigned.keys() - set(ids)
                    or any(n[role + "_tablets"] != assigned[n["node_id"]] for n in nodes)):
                raise RuntimeError(f"G8-3 inconsistent {role} assignments")
        # Counts by node alone cannot rule out a swap between two tablets.
        placement = sorted((t["tablet_id"], t["epoch"], t["primary_node"], t["secondary_node"],
                            t["scope_group"], t["slot_start"], t["slot_end"]) for t in tablets)
        pairs = verify_replicas(cluster, data, active_scope=routes[0]["scope_id"])
        return active, (routes[0]["scope_id"], placement), pairs
    except (KeyError, TypeError, IndexError, ValueError) as exc:
        raise RuntimeError(f"G8-3 incomplete cluster or peer status: {exc}") from exc


def distribution(active):
    total = sum(active)
    size = len(active)
    if not size or total <= 0 or any(n < 0 for n in active):
        raise RuntimeError(f"G8-3 cannot attribute active counts: {active}")
    # Compare exact integers at both inclusive thresholds, before any display rounding.
    return {"active_series": active, "total": total, "mean": total / size,
            "ratios": [n * size / total for n in active],
            "within_bounds": all(9 * total <= 10 * n * size <= 11 * total for n in active)}


def cohort_distributions(before, after):
    """All earlier IDs, including previous additions, belong to this step's existing set."""
    if len(before) != len(after):
        raise RuntimeError("G8-3 membership changed between observations")
    existing = distribution(before)
    added = distribution([end - begin for begin, end in zip(before, after)])
    return {"existing": existing, "new": added, "after_active_series": after,
            "within_bounds": existing["within_bounds"] and added["within_bounds"]}


def measure_addition(cluster, count, first_id, new_series, batch, start, wave):
    """Between stages only this disjoint ID range writes. No rates use a single point."""
    if new_series <= 0 or new_series % batch:
        raise ValueError("new series must fill whole batches")
    before, placement, pairs = primary_snapshot(cluster, count, first_id)
    point = mixed.sample(wave, start)
    for index, chunk in enumerate(mixed.batches(new_series, start, batch, first_id=first_id)):
        mixed.write(cluster.http[1 + index % count], chunk, point, time.monotonic())
    end_id = first_id + new_series
    after, final_placement, final_pairs = primary_snapshot(cluster, count, end_id)
    if placement != final_placement:
        raise RuntimeError("G8-3 placement changed during the new writes; repeat with stable owners")
    # In fresh test directories all earlier IDs were active before the first ACK.
    # The exact totals on both sides exclude expiry or missing IDs during the delta.
    return {"nodes": count, "node_ids": list(range(1, count + 1)), "scope_id": placement[0],
            "verified_pairs_before": pairs, "verified_pairs_after": final_pairs,
            "first_id": first_id, "end_id_exclusive": end_id, "sample_wave": wave,
            "timestamp_ms": (start + wave * mixed.STEP) * 1000, "write_batches": new_series // batch,
            **cohort_distributions(before, after)}


def unique_keys(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise RuntimeError("duplicate JSON field")
    return result


def verify_history(port, series, start, waves, *, archive_from=None, archive_age=0, rotate=False,
                   metric="dashboard_requests_total", new_series=0, added_waves=(), through_node=None):
    """Read raw timestamps and values, including every wave before and during each move."""
    if new_series or added_waves or through_node is not None:
        # External checkpoints can include later fixed-load waves. The local
        # probe still requires the third addition on the very last wave.
        count = 6 if through_node is None else through_node
        if (new_series <= 0 or archive_from is not None or count not in (4, 5, 6)
                or len(added_waves) != count - 3
                or any(type(w) is not int or not 0 <= w < waves for w in added_waves)
                or sorted(set(added_waves)) != list(added_waves)
                or (through_node is None and added_waves[-1] != waves - 1)):
            raise RuntimeError("G8-3 requires distinct first-write waves for every completed addition")
    seen = set()
    times = [(start + wave * mixed.STEP) * 1000 for wave in range(waves)]
    previous = [stamp - archive_age * 1000 for stamp in times]
    values = [wave * mixed.STEP for wave in range(waves)]
    total = archive_from + (series - archive_from) * waves if rotate else series
    extra = new_series * len(added_waves)
    total += extra
    for group in range(mixed.GROUPS):
        match = f'{metric}{{instance="{group}"}}'
        params = urlencode({"match[]": match, "start": start - archive_age, "end": times[-1] // 1000})
        code, body = latency.get(port, mixed.API + "/export?" + params, timeout=60)
        if code != 200:
            raise RuntimeError(f"history HTTP {code}: {body[:180]!r}")
        for line in body.splitlines():
            row = json.loads(line, object_pairs_hook=unique_keys)
            index = int(row["metric"]["id"])
            expected_times = previous if archive_from is not None and index >= archive_from else times
            expected_values = values
            if extra and series <= index < total:
                first_wave = added_waves[(index - series) // new_series]
                expected_times = [times[first_wave]]
                expected_values = [values[first_wave]]
            elif rotate and archive_from <= index < total:
                generation = (index - archive_from) // (series - archive_from)
                expected_times = [previous[generation]]
                expected_values = [values[generation]]
            if extra:
                if row["metric"] != {"__name__": metric, "id": str(index),
                                     "instance": str(group), "namespace": str(index % 4)}:
                    raise RuntimeError(f"wrong labels for series {index}")
                if (any(type(t) is not int for t in row["timestamps"])
                        or any(type(v) not in (int, float) for v in row["values"])):
                    raise RuntimeError(f"wrong sample type for series {index}")
            if (row["metric"]["__name__"] != metric or index in seen
                    or not 0 <= index < total or index % mixed.GROUPS != group
                    or row["timestamps"] != expected_times or row["values"] != expected_values):
                raise RuntimeError(f"wrong history or duplicate for series {index}, wave count {waves}")
            seen.add(index)
    if len(seen) != total:
        raise RuntimeError(f"expected {total} histories, found {len(seen)}")
    return series * waves + extra


def wait_join(cluster, count):
    begin = time.monotonic()
    join(cluster, count)
    while time.monotonic() - begin < 180:
        if any(proc.poll() is not None for proc in cluster.procs.values()):
            raise RuntimeError("storage process exited during join")
        if ready(status(cluster), count):
            cluster.wait_ready(30, 0.2)
            return round(time.monotonic() - begin, 3)
        time.sleep(0.4)
    raise RuntimeError(f"storage node {count} did not converge")


def stage(cluster, args, start, chunks, first, target, expanding, writers, readers, control,
          *, expected_active=None):
    ports = list(cluster.http.values())
    panels = ("single", "instance", "range")
    started = time.monotonic()
    joining = control.submit(wait_join, cluster, target) if expanding else None
    writes, queries, lag = [], [], []
    wave = first
    while True:
        offset = wave - first
        begin = started + offset * args.period
        if start + wave * mixed.STEP > time.time():
            raise RuntimeError("test exceeded its timestamp budget")
        point = mixed.sample(wave, start)
        for tick in range(args.period * args.qps):
            number = offset * args.period * args.qps + tick
            port = ports[(number + number // len(panels)) % len(ports)]
            queries.append(readers.submit(mixed.read, port, args.series, start, wave - 1,
                                          panels[number % len(panels)], begin + tick / args.qps))
        batch = []
        for index, chunk in enumerate(chunks):
            due = begin + index * args.period / len(chunks)
            mixed.pause(due)
            port = ports[(index + offset) % len(ports)]
            batch.append(writers.submit(mixed.write, port, chunk, point, due))
        writes.extend(request.result() for request in batch)
        end = begin + args.period
        lag.append(round(max(0, time.monotonic() - end) * 1000, 2))
        mixed.pause(end)
        wave += 1
        if (joining is None and wave - first >= args.waves) or (joining and joining.done()):
            break
    elapsed = time.monotonic() - started
    join_s = joining.result() if joining else None
    answers = [future.result() for future in queries]
    for name, _, error in answers:
        if error is not None:
            raise RuntimeError(f"{name} during {target} nodes: {error}")
    data = status(cluster)
    if not ready(data, target):
        raise RuntimeError(f"stage ended without full coverage at {target} nodes")
    active = [node["active_series"] for node in data["nodes"]]
    primary = [node["primary_tablets"] for node in data["nodes"]]
    expected = args.series if expected_active is None else expected_active
    if sum(active) != expected or sum(primary) != 64 or not min(active):
        raise RuntimeError(f"unexpected distribution: {primary=} {active=}")
    report = {
        "nodes": target, "join_s": join_s, "duration_s": round(elapsed, 3),
        "first_wave": first, "waves": wave - first, "late_waves": sum(ms > 0 for ms in lag),
        "max_lag_ms": max(lag), "write_batches": len(writes), "write": mixed.percentiles(writes),
        "acked_samples_s": round(len(writes) * args.batch / elapsed), "queries": len(answers),
        "read": mixed.percentiles([ms for _, ms, _ in answers]),
        "panels": {kind: mixed.percentiles([ms for name, ms, _ in answers if name == kind])
                   for kind in panels},
        "active_series": active, "primaries": primary,
        "secondaries": [node["secondary_tablets"] for node in data["nodes"]],
        "max_imbalance_pct": round(100 * max(abs(n * target / expected - 1) for n in active), 2),
        "telemetry": mixed.telemetry(cluster.http.values()),
        "verified_pairs": verify_replicas(cluster, data),
    }
    if any(report["telemetry"]["hourwing_tablet_maintenance_failed"]):
        raise RuntimeError("storage maintenance failure")
    report["lag_ms"] = lag
    report["write_ms"] = [round(ms, 2) for ms in writes]
    report["read_ms"] = [round(ms, 2) for _, ms, _ in answers]
    print({key: value for key, value in report.items()
           if key not in ("telemetry", "write_ms", "read_ms")}, flush=True)
    return report, wave


def run(cluster, args):
    start = int(time.time()) - 5400
    chunks = list(mixed.batches(args.series, start, args.batch))
    stages = []
    new_series = getattr(args, "new_series", 0)
    expected_active = args.series
    additions = []
    with (ThreadPoolExecutor(12) as writers, ThreadPoolExecutor(12) as readers,
          ThreadPoolExecutor(1) as control):
        for wave in (0, 1):
            requests = [writers.submit(mixed.write, cluster.http[1 + index % 3], chunk,
                                       mixed.sample(wave, start), time.monotonic())
                        for index, chunk in enumerate(chunks)]
            for request in requests:
                request.result()
        wave = 2
        original = [cluster.procs[node].pid for node in (1, 2, 3)]
        for target in range(3, 7):
            for expanding in ([True, False] if target > 3 else [False]):
                report, wave = stage(cluster, args, start, chunks, wave, target, expanding,
                                     writers, readers, control, expected_active=expected_active)
                stages.append(report)
            if target > 3 and new_series:
                additions.append(measure_addition(cluster, target, expected_active, new_series,
                                                  args.batch, start, wave - 1))
                expected_active += new_series
            if original != [cluster.procs[node].pid for node in (1, 2, 3)]:
                raise RuntimeError("a genesis process restarted")
    points = verify_history(cluster.http[6], args.series, start, wave, new_series=new_series,
                            added_waves=[step["sample_wave"] for step in additions])
    balance = {"new_series_per_addition": new_series, "min": 0.9, "max": 1.1,
               "additions": additions, "within_bounds": None}
    if new_series:
        if [step["nodes"] for step in additions] != [4, 5, 6]:
            raise RuntimeError("G8-3 missing an addition")
        balance.update(route_key="large", replication_factor=2,
                       within_bounds=all(step["within_bounds"] for step in additions))
    else:
        balance["missing_evidence"] = ("Fixed IDs only. Rerun with --new-series N, "
                                       "a positive multiple of --batch, to measure G8-3.")
    transitions = [stage for stage in stages if stage["join_s"] is not None]
    return {"series": args.series, "step_s": mixed.STEP, "period_s": args.period,
            "batch": args.batch, "tablets": 64,
            "during_joins": {kind: mixed.percentiles(
                [ms for phase in transitions for ms in phase[kind + "_ms"]])
                for kind in ("read", "write")},
            "offered_samples_s": args.series / args.period, "qps": args.qps, "stages": stages,
            "g8_3": balance, "acknowledged_points": args.series * wave + new_series * len(additions),
            "verified_points": points,
            "query_errors": 0, "write_errors": 0,
            "within_deadlines": all(stage["late_waves"] == 0 for stage in stages)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("--series", type=int, default=20_000)
    parser.add_argument("--batch", type=int, default=5_000)
    parser.add_argument("--new-series", type=int, default=0,
                        help="new IDs per completed addition, in whole batches (0 keeps fixed IDs); "
                             "save the receipt and fail if either G8-3 cohort exceeds ±10%%")
    parser.add_argument("--waves", type=int, default=6)
    parser.add_argument("--period", type=int, default=2)
    parser.add_argument("--sample-step", type=int, default=mixed.STEP, choices=(5, 15),
                        help="logical seconds per sample, independent of the wall-clock period")
    parser.add_argument("--qps", type=int, default=3)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--work", type=Path, help="new directory to retain node logs and disks")
    parser.add_argument("--fail-on-late", action="store_true",
                        help="write the receipt and exit with failure if a wave missed its deadline")
    args = parser.parse_args()
    mixed.STEP = args.sample_step
    if (min(args.period, args.waves, args.qps, args.batch, args.series) < 1
            or args.series % args.batch or args.series % mixed.GROUPS):
        parser.error("use positive parameters and a series count divisible by batch and 20")
    if args.new_series < 0 or args.new_series % args.batch:
        parser.error("--new-series must be zero or a positive multiple of --batch")
    with tempfile.TemporaryDirectory(prefix="online-scale-") as scratch:
        root = args.work or Path(scratch)
        if args.work:
            root.mkdir()
        latency.Cluster.create(root, node_count=3, tablets=64, route_key_shared_k={"large": 32})
        cluster = latency.Cluster(root, args.binary.resolve(), 2)
        try:
            cluster.start(True, "initial")
            result = run(cluster, args)
        finally:
            cluster.stop()
        args.out.write_text(json.dumps(result, indent=2) + "\n")
        if result["g8_3"]["within_bounds"] is False:
            raise SystemExit("G8-3 local series distribution outside [0.9, 1.1]; see receipt")
        if result["g8_3"]["within_bounds"] is None:
            print(result["g8_3"]["missing_evidence"])
        if args.fail_on_late and not result["within_deadlines"]:
            raise SystemExit("write wave missed its scheduled deadline")
        print(f'Verified {result["verified_points"]} acknowledged points')


if __name__ == "__main__":
    main()

#!/usr/bin/env python3
"""Exercise an actual 3 -> 4 -> 5 -> 6 join on one machine. No client request retries."""

import argparse
import importlib.util
import json
import subprocess
import tempfile
import time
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


def verify_replicas(cluster, data, expected=64):
    """Inspect both disks' local watermarks between stages, after the last write ACK."""
    peers = json.loads((cluster.work / "layout.json").read_text())["peer"]
    copies = {}
    for node, proc in cluster.procs.items():
        storage = peer_status(cluster.work / "tls", node, peers[str(node)])["storage"]
        if storage["node"] != node or storage["pid"] != proc.pid or storage["poisoned"]:
            raise RuntimeError(f"storage identity or durability failure on {node}")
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


def verify_history(port, series, start, waves, *, archive_from=None, archive_age=0, rotate=False,
                   metric="dashboard_requests_total"):
    """Read raw timestamps and values, including every wave before and during each move."""
    seen = set()
    times = [(start + wave * mixed.STEP) * 1000 for wave in range(waves)]
    previous = [stamp - archive_age * 1000 for stamp in times]
    values = [wave * mixed.STEP for wave in range(waves)]
    total = archive_from + (series - archive_from) * waves if rotate else series
    for group in range(mixed.GROUPS):
        match = f'{metric}{{instance="{group}"}}'
        params = urlencode({"match[]": match, "start": start - archive_age, "end": times[-1] // 1000})
        code, body = latency.get(port, mixed.API + "/export?" + params, timeout=60)
        if code != 200:
            raise RuntimeError(f"history HTTP {code}: {body[:180]!r}")
        for line in body.splitlines():
            row = json.loads(line)
            index = int(row["metric"]["id"])
            expected_times = previous if archive_from is not None and index >= archive_from else times
            expected_values = values
            if rotate and archive_from <= index < total:
                generation = (index - archive_from) // (series - archive_from)
                expected_times = [previous[generation]]
                expected_values = [values[generation]]
            if (row["metric"]["__name__"] != metric or index in seen
                    or not 0 <= index < total or index % mixed.GROUPS != group
                    or row["timestamps"] != expected_times or row["values"] != expected_values):
                raise RuntimeError(f"wrong history or duplicate for series {index}, wave count {waves}")
            seen.add(index)
    if len(seen) != total:
        raise RuntimeError(f"expected {total} histories, found {len(seen)}")
    return series * waves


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


def stage(cluster, args, start, chunks, first, target, expanding, writers, readers, control):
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
    if sum(active) != args.series or sum(primary) != 64 or not min(active):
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
        "max_imbalance_pct": round(100 * max(abs(n * target / args.series - 1) for n in active), 2),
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
                                     writers, readers, control)
                stages.append(report)
            if original != [cluster.procs[node].pid for node in (1, 2, 3)]:
                raise RuntimeError("a genesis process restarted")
    points = verify_history(cluster.http[6], args.series, start, wave)
    transitions = [stage for stage in stages if stage["join_s"] is not None]
    return {"series": args.series, "step_s": mixed.STEP, "period_s": args.period,
            "batch": args.batch, "tablets": 64,
            "during_joins": {kind: mixed.percentiles(
                [ms for phase in transitions for ms in phase[kind + "_ms"]])
                for kind in ("read", "write")},
            "offered_samples_s": args.series / args.period, "qps": args.qps, "stages": stages,
            "acknowledged_points": args.series * wave, "verified_points": points,
            "query_errors": 0, "write_errors": 0,
            "within_deadlines": all(stage["late_waves"] == 0 for stage in stages)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("--series", type=int, default=20_000)
    parser.add_argument("--batch", type=int, default=5_000)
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
        if args.fail_on_late and not result["within_deadlines"]:
            raise SystemExit("write wave missed its scheduled deadline")
        print(f'Verified {result["verified_points"]} acknowledged points')


if __name__ == "__main__":
    main()

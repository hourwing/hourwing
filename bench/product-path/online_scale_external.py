#!/usr/bin/env python3
"""Observe operator-managed 3 -> 4 -> 5 -> 6 expansion under continuous writes.

Pass --external, --cluster NAME, --release X.Y.Z, --out NEW_JSON and six
--endpoint ID=http://IP:PORT arguments. Use a dedicated test cluster with
fresh /r/large (shared_k=32), self-monitoring disabled, 64 tablets, RF=2
and direct all-role ingresses on the peer IPs. Keep other writers out.
Start with three voters. Add one node ONLY when prompted, following
docs/configuration.md. The probe never manages nodes or changes membership.

Each checkpoint audits an acknowledged prefix through the new ingress.
A missed transition, refusal, late wave or imbalance fails the observation.
Distinct addresses do not prove physical independence. HTTP cluster status
does not audit the two local durable watermarks. This is not a gate verdict.
"""

import argparse
from concurrent.futures import ThreadPoolExecutor, wait
import hashlib
import http.client
import importlib.util
import ipaddress
import json
from pathlib import Path
import re
import threading
import time
from urllib.parse import urlsplit

spec = importlib.util.spec_from_file_location("external_online", Path(__file__).with_name("online-scale.py"))
online = importlib.util.module_from_spec(spec)
spec.loader.exec_module(online)
mixed = online.mixed
NS = 1_000_000_000


class Failure(RuntimeError):
    """Fixed diagnostics only. Do not copy URLs or response bodies into receipts."""


def require(ok, reason):
    if not ok:
        raise Failure(reason)


def uint(n, minimum=0):
    return type(n) is int and n >= minimum


def socket_address(origin):
    try:
        parts = urlsplit(origin)
        host = ipaddress.ip_address(parts.hostname)
        port = parts.port
    except (TypeError, ValueError):
        raise Failure("expected HTTP IP and port") from None
    literal = f"[{parts.hostname}]" if host.version == 6 else parts.hostname
    require(port and "%" not in origin and origin.lower() == f"http://{literal}:{port}",
            "expected a bare HTTP IP origin")
    host = getattr(host, "ipv4_mapped", None) or host
    require(not (host.is_loopback or host.is_unspecified or host.is_multicast or host.is_link_local
                 or host.is_reserved or (host.version == 4 and host.packed[0] == 0)),
            "expected a remote unicast IP")
    return str(host), port


def endpoints(items):
    result = {}
    for item in items:
        key, _, origin = item.partition("=")
        require(key in ("1", "2", "3", "4", "5", "6") and int(key) not in result,
                "invalid or repeated node ID")
        result[int(key)] = socket_address(origin)
    require(len(result) == len({host for host, _ in result.values()}) == 6,
            "need six distinct hosts")
    return result


def request(address, path, timeout, body=None):
    # No proxies, DNS names, redirects or retries. The sole POST is remote write.
    conn = http.client.HTTPConnection(*address, timeout=timeout)
    try:
        if body is None:
            conn.request("GET", path)
        else:
            require(path == mixed.API + "/write", "unexpected POST")
            conn.request("POST", path, body, {"Content-Encoding": "snappy",
                                              "Content-Type": "application/x-protobuf"})
        reply = conn.getresponse()
        return reply.status, reply.read()
    finally:
        conn.close()


def get(address, path, timeout=10):
    code, body = request(address, path, timeout)
    require(code == 200, f"GET HTTP {code}")
    return code, body


def post(destination, path, body, timeout=30):
    address, result = destination
    result["start_ns"] = time.monotonic_ns()
    code, _ = request(address, path, timeout, body)
    result["http"] = code
    return code, b""


# Only the private import above uses these transports. Keep the product payload,
# success code and raw history verifier shared with the loopback probe.
mixed.latency.get = get
mixed.latency.post = post


def membership(raft, ids, target, joining):
    """An advertised address can precede learner admission and storage placement."""
    voters = [1, 2, 3]
    storage, learners = raft["storage_nodes"], raft["learners"]
    require(all(uint(i, 1) for row in (raft["members"], *raft["applied_voter_configs"],
                                        storage, learners, ids) for i in row)
            and raft["members"] == voters and raft["applied_voter_configs"] == [voters]
            and uint(raft["leader"], 1) and raft["leader"] in voters and uint(raft["term"], 1)
            and raft["draining_nodes"] == raft["removed_nodes"] == raft["pending_removals"] == []
            and raft["pending_handoff"] is False and raft["blocked_reason"] is None,
            "unexpected membership, drain or placement blocker")
    full = list(range(1, target + 1))
    plan = raft["expansion"]
    if joining and storage == full[:-1]:
        require(plan is None and ids in (storage, full) and learners in (storage[3:], ids[3:]),
                "unexpected prospective member")
        if learners == full[3:]:
            return "learner"
        return "advertised" if ids == full else "waiting"
    require(storage == ids == full and learners == full[3:], "skipped or invalid storage member")
    if plan is None:
        return "settled"
    require(joining and plan["kind"] == "expansion" and uint(plan["node"], 1)
            and plan["node"] == target, "wrong expansion")
    moves = plan["primaries"] + plan["secondaries"]
    require(len(plan["primaries"]) == len(plan["secondaries"]) == 64 // target
            and all(uint(i, 1) and i <= 64 for i in moves) and len(set(moves)) == len(moves),
            "invalid expansion placement")
    return "expanding"


def placement(data, nodes, plan):
    members = data["raft"]["storage_nodes"]
    tablets = sorted(data["tablets"], key=lambda t: t["tablet_id"])
    require(len(tablets) == 64, "missing tablets")
    moves = set(plan["primaries"] + plan["secondaries"]) if plan else set()
    layout = []
    for i, t in enumerate(tablets, 1):
        p, s = t["primary_node"], t["secondary_node"]
        start = (i - 1) * 64
        require(all(uint(t[k]) for k in ("tablet_id", "scope_group", "slot_start", "slot_end"))
                and (t["tablet_id"], t["scope_group"], t["slot_start"], t["slot_end"])
                == (i, 0, start, start + 63) and uint(t["epoch"], 1)
                and uint(p, 1) and uint(s, 1) and p in members and s in members and p != s
                and t["primary_healthy"] is True and t["secondary_healthy"] is True
                and t["primary_caught_up"] is True, "invalid RF=2 tablet or replica")
        # Handoff revokes a lease, and the replacement may still be backfilling.
        # Permit these transients only for tablets named in the live plan.
        for key in ("primary_lease_valid", "secondary_caught_up"):
            require(type(t[key]) is bool and (t[key] or i in moves), "incomplete coverage")
        layout.append((p, s, t["epoch"]))
    for n in nodes:
        for role in ("primary", "secondary"):
            value = n[role + "_tablets"]
            require(uint(value) and value == sum(t[role + "_node"] == n["node_id"] for t in tablets),
                    "tablet counts disagree with owners")
    return layout


def active_scope(data, active, expected, moving):
    summary = data["summary"]
    require(type(data["routes"]) is list and type(summary["active_series_by_route"]) is list,
            "missing tenant counters")
    routes = [r["scope_id"] for r in data["routes"] if r["route_key"] == "large"]
    counts = summary["active_series_by_route"]
    total = summary["total_active_series"]
    require(uint(total) and all(uint(n) for n in active) and sum(active) == total,
            "missing or inconsistent active counts")
    if expected == 0:
        require(not routes and not counts and total == 0, "need unused large and idle cluster")
        return None
    require(len(routes) == 1 and uint(routes[0], 2) and len(counts) == 1
            and sum(r["scope_id"] == routes[0] for r in data["routes"]) == 1
            and counts[0]["route_key"] == "large" and uint(counts[0]["scope_id"], 2)
            and counts[0]["scope_id"] == routes[0] and uint(counts[0]["active_series"])
            and counts[0]["active_series"] == total and (moving or total == expected),
            "unexpected tenant or active series count")
    return routes[0]


class Observer:
    def __init__(self, args, addresses, report):
        self.args, self.addresses, self.report = args, addresses, report
        self.peers = {}
        self.uptimes = {}
        self.leadership = None
        self.scope = None
        self.stop = threading.Event()

    def inspect(self, node, target, expected, joining=False):
        address = self.addresses[node]
        if not joining:
            get(address, "/-/ready")
        _, body = get(address, "/api/v1/status/cluster")
        reply = json.loads(body, object_pairs_hook=online.unique_keys)
        require(reply["status"] == "success", "cluster status failed")
        data = reply["data"]
        me, raft = data["self"], data["raft"]
        version = raft["cluster_version"]
        require(data["mode"] == "product" and data["cluster"] == self.args.cluster
                and uint(data["replication_factor"]) and data["replication_factor"] == 2
                and uint(version, 1) and version == self.args.cluster_version,
                "wrong cluster, version or RF")
        require(uint(me["node_id"], 1) and me["node_id"] == node and me["role"] == "all"
                and uint(me["pid"], 1) and me["healthy"] is True and me["storage_poisoned"] is False
                and me["self_monitoring"]["enabled"] is False, "wrong or unhealthy ingress")
        nodes = sorted(data["nodes"], key=lambda n: n["node_id"])
        phase = membership(raft, [n["node_id"] for n in nodes], target, joining)
        leadership = (raft["leader"], raft["term"])
        require(self.leadership in (None, leadership), "leader or term changed")
        self.leadership = leadership
        for n in nodes:
            i = n["node_id"]
            host, port = socket_address("http://" + n["peer_addr"])
            require(host == self.addresses[i][0], "peer and HTTP hosts disagree")
            if phase == "advertised" and i == target and n["reachable"] is False:
                # A manifest may be installed before that process starts.
                require(n["pid"] is None and i not in self.peers, "lost prospective member")
                continue
            require(n["role"] == "all" and n["healthy"] is True and n["reachable"] is True
                    and n["poisoned"] is False and n["draining"] is False
                    and n["maintenance"]["failed"] is False and n["disk"]["state"] == "ok"
                    and uint(n["disk"]["available_bytes"], 1), "unhealthy member")
            build = n["build"]
            versions, protocol = build["cluster_versions"], build["peer_protocol"]
            require(build["release"] == self.args.release
                    and all(uint(r[k], 1) for r in (versions, protocol) for k in ("min", "max"))
                    and versions["min"] <= version <= versions["max"]
                    and protocol["min"] <= 1 <= protocol["max"]
                    and self.report.setdefault("build", build) == build, "wrong or inconsistent build")
            peer = (host, port, n["pid"])
            require(uint(n["pid"], 1) and self.peers.setdefault(i, peer) == peer
                    and (i != node or me["pid"] == n["pid"]), "unstable process or peer identity")
            uptime = n["uptime_seconds"]
            require(uint(uptime) and uptime >= self.uptimes.get(i, 0), "member restarted")
            self.uptimes[i] = uptime

        plan = raft["expansion"]
        layout = placement(data, nodes, plan)
        active = [n["active_series"] for n in nodes]
        scope = active_scope(data, active, expected, phase == "expanding")
        require(self.scope is None or self.scope == scope, "tenant identity changed")
        self.scope = scope
        if phase == "settled":
            require(online.ready(data, target), "missing converged coverage")
            # Status substitutes zero for absent peer telemetry. Check the local
            # counter on every ingress as well as the cluster's per-scope total.
            _, metrics = get(address, "/metrics")
            values = [line.split()[1:] for line in metrics.splitlines()
                      if line.startswith(b"hourwing_active_series ")]
            require(values == [[str(active[node - 1]).encode()]], "missing or stale local active count")
        return dict(phase=phase, layout=layout, active=active, plan=plan,
                    primaries=[n["primary_tablets"] for n in nodes],
                    leader=raft["leader"], term=raft["term"], scope_id=scope)

    def snapshot(self, count, expected):
        view = self.inspect(1, count, expected)
        for i in range(2, count + 1):
            require(self.inspect(i, count, expected) == view, "ingresses disagree on cluster snapshot")
        view["peers"] = [dict(node=i, pid=pid, address_sha256=hashlib.sha256(
            f"{host}:{port}".encode()).hexdigest()) for i, (host, port, pid) in sorted(self.peers.items())]
        return view

    def follow(self, step, previous):
        target = step["nodes"]
        print(f"Loaded {target - 1} nodes. Operator may now add node {target} only.", flush=True)
        deadline = time.monotonic_ns() + self.args.join_timeout * NS
        phases = ("waiting", "advertised", "learner", "expanding", "settled")
        rank = 0
        last = previous["layout"]
        while not self.stop.is_set() and time.monotonic_ns() < deadline:
            started = time.monotonic_ns()
            view = self.inspect(1, target, step["first_id"], joining=True)
            observed = time.monotonic_ns()
            phase = view["phase"]
            require(phases.index(phase) >= rank, "membership went backwards")
            rank = phases.index(phase)
            step["observations"].append(dict(start_ns=started, end_ns=observed, phase=phase,
                                             primaries=view["primaries"], active=view["active"]))
            require(observed <= deadline, "join timed out")
            require(all(old == new or old[2] < new[2] for old, new in zip(last, view["layout"])),
                    "tablet epoch went backwards or owners changed without an epoch")
            last = view["layout"]
            if phase == "expanding":
                require(step.setdefault("plan", view["plan"]) == view["plan"], "expansion plan changed")
                check_move(previous["layout"], view["layout"], target, step["plan"], moving=True)
            elif phase == "settled":
                require("plan" in step, "no observed expansion")
                check_move(previous["layout"], view["layout"], target, step["plan"])
                return view
            else:
                require(view["layout"] == previous["layout"]
                        and view["active"][:target - 1] == previous["active"],
                        "placement or existing IDs changed before expansion")
            self.stop.wait(0.4)
        raise Failure("join timed out or write stopped")


def check_move(before, after, target, plan, *, moving=False):
    for i, ((p, s, epoch), current) in enumerate(zip(before, after), 1):
        if moving and (current == (p, s, epoch)
                       or (i in plan["primaries"] and current[:2] == (p, target) and current[2] > epoch)):
            continue
        if i in plan["primaries"]:
            require(current[:2] == (target, p) and current[2] > epoch, "missing primary handoff")
        elif i in plan["secondaries"]:
            require(current[:2] == (p, target) and current[2] > epoch, "missing secondary move")
        else:
            require(current == (p, s, epoch), "unplanned tablet move")


def send(address, result, chunk, point):
    mixed.pause(result["due_ns"] / NS)
    try:
        mixed.write((address, result), chunk, point, result["due_ns"] / NS)
    except (OSError, http.client.HTTPException, RuntimeError) as error:
        result["error"] = type(error).__name__
    finally:
        result["end_ns"] = time.monotonic_ns()
        result["latency_ns"] = result["end_ns"] - result["due_ns"]


def lag_ns(record):
    last = max(b["end_ns"] for b in record["batches"])
    return max(0, last - record["deadline_ns"])


def write_wave(pool, addresses, args, start, record, chunks, due=None):
    """One result per scheduled batch, including siblings of a failed request."""
    wave, count = record["wave"], record["nodes"]
    require(start + wave * mixed.STEP <= time.time(), "logical timestamp budget exhausted")
    point = mixed.sample(wave, start)
    record["timestamp_ms"] = (start + wave * mixed.STEP) * 1000
    record["batches"] = []
    period = args.period * NS
    jobs = []
    for i, chunk in enumerate(chunks):
        node = (wave + i) % count + 1
        scheduled = time.monotonic_ns() if due is None else due + i * period // len(chunks)
        batch = dict(node=node, first_id=record["first_id"] + i * args.batch, due_ns=scheduled)
        record["batches"].append(batch)
        jobs.append(pool.submit(send, addresses[node], batch, chunk, point))
    for job in jobs:
        job.result()
    if due is not None:
        record["deadline_ns"] = due + period
        record["lag_ns"] = lag_ns(record)
        record["lag_ms"] = record["lag_ns"] / 1_000_000
    require(all(b.get("http") == 204 and "error" not in b for b in record["batches"]),
            "write refused or unacknowledged")


class Load:
    """Keep the original IDs on one clock during joins, snapshots and prefix exports."""

    def __init__(self, args, observer, writers, control):
        self.args, self.observer = args, observer
        self.writers, self.control = writers, control
        self.waves = observer.report["waves"]
        self.count = 3
        self.start = int(time.time()) - 5400
        self.chunks = list(mixed.batches(args.series, self.start, args.batch))
        self.due = time.monotonic_ns()

    def fixed(self):
        record = dict(nodes=self.count, wave=len(self.waves), first_id=0)
        self.waves.append(record)
        write_wave(self.writers, self.observer.addresses, self.args, self.start,
                   record, self.chunks, self.due)
        self.due += self.args.period * NS
        return record["wave"]

    def during(self, operation, *args):
        job = self.control.submit(operation, *args)
        while not job.done():
            remaining = (self.due - time.monotonic_ns()) / NS
            if remaining > 0:
                wait([job], timeout=remaining)
            if not job.done():
                self.fixed()
        return job.result()

    def add(self, step):
        first = step["first_id"]
        chunks = list(mixed.batches(self.args.new_series, self.start, self.args.batch, first_id=first))
        # One untimed point per new ID, distinct from the continuously offered load.
        record = dict(nodes=self.count, wave=step["sample_wave"], first_id=first)
        step["insertion"] = record
        write_wave(self.writers, self.observer.addresses, self.args, self.start, record, chunks)

    def audit(self, waves, added):
        try:
            points = online.verify_history(self.observer.addresses[self.count], self.args.series,
                                           self.start, waves, new_series=self.args.new_series,
                                           added_waves=added, through_node=self.count)
        except Failure:
            raise
        except (RuntimeError, ValueError, KeyError, IndexError, TypeError) as exc:
            raise Failure(f"raw history mismatch through node {self.count}") from exc
        require(points == self.args.series * waves + self.args.new_series * len(added),
                "incomplete readback")
        return points


def overlapping_writes(step, waves):
    # Require a request issued between two observations of the *active* plan.
    # Loading before admission and then seeing only settled membership is insufficient.
    observed = [s for s in step["observations"] if s["phase"] == "expanding"]
    require(len(observed) >= 2, "missing in-flight expansion observations")
    first, last = observed[0]["end_ns"], observed[-1]["start_ns"]
    writes = [[w["wave"], b["first_id"]] for w in waves for b in w["batches"]
              if first <= b["start_ns"] <= last and b.get("http") == 204
              and w["nodes"] == step["nodes"] - 1]
    require(writes, "no acknowledged write observed during expansion")
    return writes


def exercise(args, observer, load):
    report = observer.report
    report["start"] = load.start
    load.fixed()
    load.fixed()
    previous = report["loaded"] = load.during(observer.snapshot, 3, args.series)
    require(previous["layout"] == report["preflight"]["layout"], "placement changed during seeding")
    added = []
    for target in (4, 5, 6):
        first = args.series + len(added) * args.new_series
        end = first + args.new_series
        step = dict(nodes=target, first_id=first, end_id_exclusive=end, observations=[])
        report["additions"].append(step)
        settled = load.during(observer.follow, step, previous)
        step["overlapping_writes"] = overlapping_writes(step, load.waves)
        before = step["before"] = load.during(observer.snapshot, target, first)
        require(before["layout"] == settled["layout"] and before["active"] == settled["active"],
                "inconsistent settled placement")
        step["primary"] = online.distribution(before["primaries"])
        step["primary"]["primaries"] = step["primary"].pop("active_series")
        # Do not send any writes to the new address until its own self identity
        # and complete view have been checked against every previous ingress.
        load.count = target
        step["sample_wave"] = load.fixed()
        load.during(load.add, step)
        after = step["after"] = load.during(observer.snapshot, target, end)
        require(before["layout"] == after["layout"], "placement changed during new writes")
        step.update(online.cohort_distributions(before["active"], after["active"]))
        step["within_bounds"] = step["primary"]["within_bounds"] and step["within_bounds"]
        added.append(step["sample_wave"])
        # Read only a completed prefix. Later fixed waves have greater timestamps.
        step["audited_waves"] = len(load.waves)
        step["verified_points"] = load.during(load.audit, step["audited_waves"], list(added))
        previous = load.during(observer.snapshot, target, end)
        require(previous == after, "cluster changed during checkpoint")
    # No more writes: include any waves sent during the last checkpoint.
    report["verified_points"] = load.audit(len(load.waves), added)
    report["postflight"] = observer.snapshot(6, end)
    require(report["postflight"] == previous, "cluster changed during final export")


def summarize(report):
    report.update(completed=False, passed=False)
    waves, steps = report["waves"], report["additions"]
    writes = [*waves, *(s["insertion"] for s in steps if "insertion" in s)]
    batches = [b for w in writes for b in w.get("batches", ())]
    acked = sum(b.get("http") == 204 and "error" not in b for b in batches)
    report["write_errors"] = len(batches) - acked
    report["acknowledged_points"] = acked * report["batch"]
    report["within_deadlines"] = bool(waves) and all(w.get("lag_ns") == 0 for w in waves)
    report["max_lag_ms"] = max((w["lag_ms"] for w in waves if "lag_ms" in w), default=None)
    if "error" in report:
        return

    def complete(record, first, size):
        return ([b["first_id"] for b in record["batches"]]
                == list(range(first, first + size, report["batch"]))
                and record["timestamp_ms"] == (report["start"] + record["wave"] * report["step_s"]) * 1000
                and all(1 <= b["node"] <= record["nodes"] and b["start_ns"] <= b["end_ns"]
                        and b["latency_ns"] == b["end_ns"] - b["due_ns"] for b in record["batches"]))

    series, new = report["series"], report["new_series_per_addition"]
    require([s["nodes"] for s in steps] == [4, 5, 6] and len(waves) >= 5
            and all(w["wave"] == i and complete(w, 0, series)
                    and w["deadline_ns"] == waves[0]["batches"][0]["due_ns"] + (i + 1) * report["period_s"] * NS
                    and w["lag_ns"] == lag_ns(w) and w["lag_ms"] == w["lag_ns"] / 1_000_000
                    for i, w in enumerate(waves))
            and report["verified_points"] == report["acknowledged_points"] == len(waves) * series + 3 * new,
            "incomplete waves, joins or final audit")
    for i, step in enumerate(steps):
        first, audited = series + i * new, step["audited_waves"]
        sample = step["sample_wave"]
        require(complete(step["insertion"], first, new)
                and step["first_id"] == first and step["end_id_exclusive"] == first + new
                and step["insertion"]["wave"] == sample and 2 <= sample < audited <= len(waves)
                and waves[sample]["nodes"] == step["insertion"]["nodes"] == step["nodes"]
                and step["verified_points"] == series * audited + (i + 1) * new
                and step["overlapping_writes"] == overlapping_writes(step, waves)
                and step["primary"]["total"] == 64
                and step["existing"]["total"] == first and step["new"]["total"] == new,
                "missing per-step evidence")
    report.update(completed=True,
                  primaries_within_bounds=all(s["primary"]["within_bounds"] for s in steps),
                  cohorts_within_bounds=all(s[group]["within_bounds"] for s in steps
                                            for group in ("existing", "new")))
    report["passed"] = (report["write_errors"] == 0 and report["within_deadlines"]
                        and report["primaries_within_bounds"] and report["cohorts_within_bounds"])


def run(args, report):
    require(args.external and args.cluster.strip() and re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+", args.release)
            and min(args.cluster_version, args.join_timeout, args.series, args.new_series,
                    args.batch, args.period) > 0
            and args.series % args.batch == args.new_series % args.batch == args.series % mixed.GROUPS == 0,
            "invalid parameters")
    observer = Observer(args, endpoints(args.endpoint), report)
    report["preflight"] = observer.snapshot(3, 0)
    with ThreadPoolExecutor(12) as writers, ThreadPoolExecutor(1) as control:
        try:
            exercise(args, observer, Load(args, observer, writers, control))
        finally:
            observer.stop.set()


class Parser(argparse.ArgumentParser):
    def error(self, message):
        super().error("invalid external arguments (see --help)")


def main(argv=None):
    parser = Parser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--external", action="store_true", required=True)
    parser.add_argument("--endpoint", metavar="ID=http://IP:PORT", action="append", required=True)
    parser.add_argument("--cluster", required=True)
    parser.add_argument("--release", required=True)
    parser.add_argument("--cluster-version", type=int, default=1)
    parser.add_argument("--join-timeout", type=int, default=180, help="seconds per operator addition")
    parser.add_argument("--series", type=int, default=20_000)
    parser.add_argument("--new-series", type=int, default=5_000, help="fresh IDs per addition")
    parser.add_argument("--batch", type=int, default=5_000)
    parser.add_argument("--period", type=int, default=2)
    parser.add_argument("--sample-step", type=int, default=mixed.STEP, choices=(5, 15))
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args(argv)
    result = dict(passed=False, completed=False, waves=[], additions=[], client_retries=0,
                  replication_factor=2, tablets=64, durable_watermarks_audited=False,
                  independent_hosts_verified=False, series=args.series, batch=args.batch,
                  cluster_version=args.cluster_version, new_series_per_addition=args.new_series,
                  step_s=args.sample_step, period_s=args.period, route_key="large")
    # Reserve a new receipt before any network access. Never replace earlier evidence.
    with args.out.open("x") as out:
        original = mixed.STEP
        mixed.STEP = args.sample_step
        try:
            try:
                run(args, result)
            except (Exception, KeyboardInterrupt) as exc:
                result["error"] = str(exc) if isinstance(exc, Failure) else type(exc).__name__
            summarize(result)
        except (KeyError, IndexError, TypeError, Failure) as exc:
            result["error"] = str(exc) if isinstance(exc, Failure) else "incomplete evidence"
        finally:
            mixed.STEP = original
            json.dump(result, out, indent=2, allow_nan=False)
            out.write("\n")
    return 0 if result["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())

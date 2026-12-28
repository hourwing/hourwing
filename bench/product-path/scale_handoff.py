#!/usr/bin/env python3
r"""G8-6 observations only. No launch, admission, writes to Hourwing, or gate verdict.

Pick a unique experiment ID before starting the external online-scale probe.
On each Linux storage host, as the process owner, run one local sample per
desired checkpoint. Use the HTTP port on loopback and --tablet-cluster-dir.
For example, while the operator prompt is waiting to add node 4, on node 2:

    python3 -B scale_handoff.py sample --experiment trial-17 --cluster isolated \
        --target 4 --phase pre_join --node 2 --http-port 8428 \
        --data-dir "$DATA" --out sample-4-pre-2.json

pre_join matches loaded (or the previous addition's after). settled matches
the addition's before, after convergence but BEFORE new IDs. post_insert
matches after, including new IDs. These are distinct checkpoints, even if
the next pre_join has identical topology. A missed checkpoint stays empty.
The local scan is not atomic. It never times a remote handoff.

Offline, bind the exact external receipt digest to that experiment and cluster
explicitly. This is an operator declaration: the observer omits both labels.
Never reuse a run ID. Without this binding only timing is reported.

    python3 -B scale_handoff.py report --online run.json --experiment trial-17 \
        --cluster isolated --online-sha256 "$DIGEST" --sample sample-4-pre-2.json \
        --out handoff.json

For historical stages use report --online FILE [--section steady_15s] --out FILE.
Their join_s includes setup and readiness. They have no peer/process binding.
"""
import argparse
import hashlib
import http.client
import importlib.util
import ipaddress
import json
import math
import os
from pathlib import Path
import re
import stat
import struct
import time

import cluster

# Share disk-bytes' categories, but never its best-effort walk (it skips ENOENT).
spec = importlib.util.spec_from_file_location("disk_bytes", Path(__file__).with_name("disk-bytes.py"))
disk = importlib.util.module_from_spec(spec)
spec.loader.exec_module(disk)

TARGETS = (4, 5, 6)
CHECKPOINTS = ("pre_join", "settled", "post_insert")
PHASES = ("waiting", "advertised", "learner", "expanding", "settled")
CATEGORIES = ("parts", "wal", "catalog")
FIELDS = ("files", "apparent", "allocated")
SAMPLE_FORMAT = "hourwing-scale-handoff-sample-v1"
BASIS = {
    "retained_bytes": "allocated bytes of node-N L0/L1 parts, WAL, MANIFEST and catalog packs",
    "accounting": "st_blocks * 512 allocated, st_size apparent; both replicas counted where stored",
    "excludes": "Raft, locks, other directories, filesystem capacity and free space",
    "limits": "physical file inventory including retained copies, not logical history, transfer bytes "
              "or a manifest integrity audit; WAL can grow during sampling",
}


class Gap(ValueError):
    """Only fixed, non-sensitive diagnostics go into reports."""


def require(condition, reason):
    if not condition:
        raise Gap(reason)


def uint(value, minimum=0):
    return type(value) is int and value >= minimum


def unique(pairs):
    result = {}
    for key, value in pairs:
        require(key not in result, "duplicate JSON key")
        result[key] = value
    return result


def decode(raw):
    return json.loads(raw, object_pairs_hook=unique, parse_constant=reject_constant)


def reject_constant(_):
    raise Gap("nonfinite JSON number")


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def fingerprint(value):
    return sha(json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode())


def diagnostic(exc):
    if isinstance(exc, KeyError) and re.fullmatch("[a-z_]{1,40}", str(exc.args[0])):
        return f"missing {exc.args[0]}"
    return str(exc) if isinstance(exc, Gap) else type(exc).__name__


INVALID = (ValueError, KeyError, TypeError, IndexError, OverflowError, OSError, http.client.HTTPException)


def peer_hash(address):
    # Same normalized host:port bytes as the external observer (including IPv6).
    require(isinstance(address, str), "missing peer address")
    host, _, port = address.rpartition(":")
    ip = ipaddress.ip_address(host.strip("[]"))
    require(port.isdecimal() and 0 < int(port) <= 65535, "invalid peer port")
    return sha(f"{getattr(ip, 'ipv4_mapped', None) or ip}:{int(port)}".encode())


def checkpoint_id(view, build, version):
    return fingerprint([version, build, view["leader"], view["term"], view["scope_id"],
                        view["peers"], view["layout"], view["active"], view["primaries"]])


def sample_id(row, checkpoint):
    # Adjacent post_insert and pre_join can have identical topology and IDs.
    return fingerprint([row["experiment"], row["cluster_sha256"], row["target"],
                        row["phase"], row["node"], checkpoint])


def local_parts(port):
    code, body = cluster.http_request(port, "GET", "/metrics")
    require(code == 200, "local storage metrics unavailable")
    counts = {}
    for level in ("l0", "l1"):
        prefix = f"hourwing_storage_{level}_parts ".encode()
        values = [line[len(prefix):] for line in body.splitlines() if line.startswith(prefix)]
        require(len(values) == 1 and values[0].isdigit(), "missing or ambiguous part gauge")
        counts[level] = int(values[0])
    return counts


def local_view(args):
    code, body = cluster.http_request(args.http_port, "GET", "/api/v1/status/cluster")
    require(code == 200, "local cluster status unavailable")
    reply = decode(body)
    data = reply["data"]
    me, raft = data["self"], data["raft"]
    count = args.target - (args.phase == "pre_join")
    ids = list(range(1, count + 1))
    nodes = sorted(data["nodes"], key=lambda n: n["node_id"])
    require(reply["status"] == "success" and data["mode"] == "product"
            and data["cluster"] == args.cluster and data["replication_factor"] == 2
            and uint(me["node_id"], 1) and me["node_id"] == args.node in ids
            and me["role"] == "all" and me["healthy"] is True and me["storage_poisoned"] is False
            and uint(me["pid"], 1), "wrong cluster or local process")
    require(raft["storage_nodes"] == ids == [n["node_id"] for n in nodes]
            and all(uint(n["node_id"], 1) for n in nodes)
            and raft["members"] == ids[:3] and raft["learners"] == ids[3:]
            and raft["expansion"] is None and not raft["draining_nodes"] and not raft["removed_nodes"],
            "not at the requested storage checkpoint")
    local = nodes[args.node - 1]
    require(local["pid"] == me["pid"] and all(
        n["healthy"] is True and n["reachable"] is True and n["maintenance"]["failed"] is False
        and n["build"] == local["build"] and uint(n["pid"], 1) for n in nodes),
        "unhealthy or inconsistent peers")
    peers = [dict(node=n["node_id"], pid=n["pid"], address_sha256=peer_hash(n["peer_addr"]))
             for n in nodes]
    tablets = sorted(data["tablets"], key=lambda t: t["tablet_id"])
    require([t["tablet_id"] for t in tablets] == list(range(1, 65)) and all(
        all(t[key] is True for key in ("primary_healthy", "secondary_healthy", "primary_lease_valid",
                                       "primary_caught_up", "secondary_caught_up"))
        for t in tablets), "missing settled RF2 coverage")
    routes = [r["scope_id"] for r in data["routes"] if r["route_key"] == "large"]
    require(len(routes) == 1 and uint(routes[0], 2), "missing large cohort")
    view = dict(leader=raft["leader"], term=raft["term"], scope_id=routes[0], peers=peers,
                layout=[[t["primary_node"], t["secondary_node"], t["epoch"]] for t in tablets],
                active=[n["active_series"] for n in nodes], primaries=[n["primary_tablets"] for n in nodes])
    snapshot(dict(view, phase="settled", plan=None), count, data["summary"]["total_active_series"])
    return dict(checkpoint=checkpoint_id(view, local["build"], raft["cluster_version"]),
                peer=peers[args.node - 1], genesis=[p["address_sha256"] for p in peers[:3]],
                active_wal=local["active_wal_segment"], closed_wals=local["closed_wal_segments"],
                part_counts=local_parts(args.http_port))


def regular(path):
    info = path.lstat()
    require(stat.S_ISREG(info.st_mode) and info.st_nlink == 1, "nonregular or linked storage file")
    return info


def read_small(path, limit):
    require(0 < regular(path).st_size <= limit, "missing or oversized storage metadata")
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as stream:
        return stream.read(limit + 1)


def process_owns(pid, paths):
    # Both locks live for the lifetime of a serving product process. Matching
    # their open inodes excludes a stale copy of a perfectly valid node tree.
    pending = {str(p): regular(p) for p in paths}
    for fd in (Path("/proc") / str(pid) / "fd").iterdir():
        try:
            name = os.readlink(fd)
            if name in pending and os.path.samestat(fd.stat(), pending[name]):
                del pending[name]
                if not pending:
                    return
        except FileNotFoundError:  # Unrelated, short-lived descriptor.
            continue
    raise Gap("local process does not own this data directory")


def check_directory(args, view):
    root = args.data_dir
    store = root / f"node-{args.node}"
    require(root.is_absolute() and root.resolve(strict=True) == root and stat.S_ISDIR(store.lstat().st_mode),
            "expected a canonical node directory")
    process_owns(view["peer"]["pid"], [root / "tablet-process.lock", store / "tablet-pool.lock"])
    identity = decode(read_small(root / "tablet-identity.json", 1 << 20))
    manifest = identity["manifest"]
    require(identity["format"] == 1 and uint(identity["node"], 1) and identity["node"] == args.node
            and manifest["cluster"] == args.cluster and manifest["tablets"] == 64
            and set(manifest["peers"]) == {"1", "2", "3"}
            and [peer_hash(manifest["peers"][str(i)]) for i in (1, 2, 3)] == view["genesis"],
            "disk identity disagrees with local status")
    require(read_small(root / "tablet-enrolled", 64) == b"hourwing-tablet-v1\n"
            and regular(root / "raft-state.json").st_size > 0
            and not os.path.lexists(root / "tablet-genesis-pending"), "incomplete node enrollment")
    return store


def check_catalog(raw, files):
    # The V2 root lists every catalog pack and length (manifest/v2.rs).
    # Do not try to decode data packs, WAL records or part payloads here.
    require(len(raw) >= 68 and raw[:8] == b"HWTBMAN2", "missing or unsupported V2 MANIFEST")
    generation, _, roots, packs, meta_generation, meta_id = struct.unpack_from("<QQIIQQ", raw, 8)
    offset = 64 + roots * 40
    require(packs > 0 and len(raw) == offset + packs * 32 + 4
            and generation == meta_generation and generation > 0
            and f"catalog-{generation:016x}-{meta_id:016x}.hwc" in files,
            "incomplete V2 pack inventory")
    seen = set()
    for gen, ordinal, length, refs in struct.iter_unpack("<QQQQ", raw[offset:-4]):
        name = f"catalog-{gen:016x}-{ordinal:016x}.hwc"
        require(0 < gen <= generation and ordinal and length and refs and name not in seen
                and name in files and files[name].st_size == length, "missing or incomplete catalog pack")
        seen.add(name)
    require(seen == {name for name in files if name.startswith("catalog-")}, "catalog changed during scan")


def inventory(store, view):
    active, closed = view["active_wal"], view["closed_wals"]
    require(uint(active, 1) and uint(closed), "missing local WAL status")
    wal = f"wal-{active:016x}.log"
    files = {p.name: regular(p) for p in store.iterdir() if p.name != "tablet-pool.lock"}
    wals = [info for name, info in files.items() if name.startswith("wal-")]
    require(wal in files and len(wals) == closed + 1 and all(w.st_size >= 32 for w in wals),
            "active or closed WAL missing")
    for level, expected in view["part_counts"].items():
        require(sum(name.startswith(level + "-") for name in files) == expected,
                "directory disagrees with referenced part counts")
    check_catalog(read_small(store / "MANIFEST", 4 << 20), files)
    categories = {key: dict.fromkeys(FIELDS, 0) for key in CATEGORIES}
    for name, info in files.items():
        require(info.st_size > 0 and re.fullmatch(
            r"MANIFEST|catalog-[0-9a-f]{16}-[0-9a-f]{16}\.hwc|wal-[0-9a-f]{16}\.log|l[01]-[0-9a-f]{16}\.part",
            name), "empty or unexpected store entry")
        group = categories[disk.hourwing_category(name)]
        group["files"] += 1
        group["allocated"] += info.st_blocks * 512
        group["apparent"] += info.st_size
    # Re-check set and identity. A growing active WAL is expected under load.
    require({p.name for p in store.iterdir()} == set(files) | {"tablet-pool.lock"}, "store files changed")
    for name, info in files.items():
        now = regular(store / name)
        require(os.path.samestat(now, info) and (now.st_size >= info.st_size if name == wal else
                (now.st_size, now.st_mtime_ns) == (info.st_size, info.st_mtime_ns)),
                "store changed during scan")
    return categories


def sample(args):
    row = dict(format=SAMPLE_FORMAT, experiment=args.experiment, cluster_sha256=sha(args.cluster.encode()),
               target=args.target, phase=args.phase, node=args.node, categories=None,
               local_started_unix_ms=cluster.utc_ms())
    started = time.monotonic_ns()
    operation = "status"
    try:
        before = local_view(args)
        operation = "directory binding"
        store = check_directory(args, before)
        operation = "inventory"
        categories = inventory(store, before)
        operation = "recheck"
        after = local_view(args)
        require(before == after, "identity, placement, cohort or WAL changed during scan")
        check_directory(args, after)
        row.update(checkpoint=sample_id(row, before["checkpoint"]), peer=before["peer"], categories=categories)
    except INVALID as exc:
        row["failed_at"] = operation
        row["gap"] = diagnostic(exc)
    row["local_window_ns"] = time.monotonic_ns() - started
    return row


def snapshot(view, count, total):
    """Validate an external checkpoint, including peer order used by primaries."""
    layout, peers = view["layout"], view["peers"]
    require(view["phase"] == "settled" and view["plan"] is None
            and uint(view["leader"], 1) and view["leader"] <= 3 and uint(view["term"], 1)
            and uint(view["scope_id"], 2), "missing settled checkpoint")
    require(len(peers) == count and len({p["address_sha256"] for p in peers}) == count
            and all(uint(p["node"], 1) and p["node"] == i and uint(p["pid"], 1)
                    and re.fullmatch("[0-9a-f]{64}", p["address_sha256"])
                    for i, p in enumerate(peers, 1)), "missing or ambiguous peer identity")
    require(len(layout) == 64 and all(uint(p, 1) and uint(s, 1) and p != s
            and max(p, s) <= count and uint(epoch, 1) for p, s, epoch in layout),
            "invalid RF2 layout")
    require(len(view["active"]) == count and all(uint(n) for n in view["active"])
            and sum(view["active"]) == total and all(uint(n, 1) for n in view["primaries"])
            and view["primaries"] == [sum(p == i for p, _, _ in layout) for i in range(1, count + 1)],
            "checkpoint cohort or primary counts disagree")
    return view


def move(previous, current, plan, target):
    primaries, secondaries = plan["primaries"], plan["secondaries"]
    ids = primaries + secondaries
    require(plan["kind"] == "expansion" and uint(plan["node"], 1) and plan["node"] == target
            and len(primaries) == len(secondaries) == 64 // target
            and all(uint(i, 1) and i <= 64 for i in ids) and len(set(ids)) == len(ids),
            "wrong or incomplete expansion plan")
    require(previous["peers"] == current["peers"][:-1] and all(
        previous[k] == current[k] for k in ("leader", "term", "scope_id")),
        "process, leader or scope changed")
    for i, (old, new) in enumerate(zip(previous["layout"], current["layout"]), 1):
        p, s, epoch = old
        if i in primaries:
            require(new[:2] == [target, p] and new[2] > epoch, "missing planned handoff")
        elif i in secondaries:
            require(new[:2] == [p, target] and new[2] > epoch, "missing planned secondary")
        else:
            require(new == old, "unplanned tablet change")


def interval(lo, hi):
    return dict(lower_ns=lo, upper_ns=hi, uncertainty_ns=None if lo is None or hi is None else hi - lo)


def elapsed(begin, end):
    lo = None if end["lower_ns"] is None else max(0, end["lower_ns"] - begin["upper_ns"])
    hi = None if begin["lower_ns"] is None else end["upper_ns"] - begin["lower_ns"]
    return interval(lo, hi)


def timing(observations, previous, settled, floor):
    """All timestamps here are from ONE external observer's monotonic clock.

    STATUS can take time. A negative poll proves absence at some instant
    during that poll, not at response time. Use request start for the lower
    bound and the first positive response end for the upper bound.
    """
    target = len(settled["peers"])
    last = previous["primaries"] + [0]
    final = settled["primaries"]
    rank = 0
    for poll in observations:
        start, end = poll["start_ns"], poll["end_ns"]
        phase = poll["phase"]
        require(uint(start) and uint(end) and floor <= start <= end
                and rank <= PHASES.index(phase) and rank < 4, "poll order or clock mismatch")
        floor, rank = end, PHASES.index(phase)
        counts = poll["primaries"]
        if phase == "waiting":
            counts = counts + [0]
        require(len(poll["active"]) == len(poll["primaries"]) and all(uint(n) for n in poll["active"]),
                "missing poll node counts")
        require(len(counts) == target and all(uint(n) for n in counts) and sum(counts) == 64
                and all(lo <= n <= hi for lo, n, hi in zip(final[:-1], counts[:-1], last[:-1]))
                and last[-1] <= counts[-1] <= final[-1] and (rank >= 3 or counts[-1] == 0),
                "unexpected primary movement")
        last = counts
    phases = [p["phase"] for p in observations]
    require("expanding" in phases and rank == 4 and last == final
            and observations[-1]["active"] == settled["active"], "no verified expansion and settled poll")

    def poll_window(i):
        return interval(observations[i]["start_ns"], observations[i]["end_ns"])

    def transition(i):
        return interval(observations[i - 1]["start_ns"] if i else None, observations[i]["end_ns"])

    seen = next(i for i, phase in enumerate(phases) if phase != "waiting")
    admitted = next(i for i, phase in enumerate(phases) if phase in ("learner", "expanding"))
    handed = next(i for i, p in enumerate(observations) if p["primaries"] == final)
    handoff, admission = transition(handed), transition(admitted)
    # Expanding may already have full coverage. It is negative evidence
    # for plan clearance only, not for the instant RF2 became complete.
    dual = interval(handoff["lower_ns"], observations[-1]["end_ns"])
    return dict(
        startup_ns=None, startup_gap="operator launch not timestamped",
        polls=len(phases), first_poll=poll_window(0), first_seen_phase=phases[seen],
        first_seen_poll=poll_window(seen), learner_admission=admission,
        expansion_visible=transition(phases.index("expanding")),
        last_primary_handoff=handoff, final_primary_count=final[-1],
        last_incomplete_primary_poll=poll_window(handed - 1) if handed else None,
        first_complete_primary_poll=poll_window(handed),
        plan_cleared=transition(len(phases) - 1), settled_poll=poll_window(-1),
        final_dual_coverage=dual, durable_watermarks_audited=False,
        admission_to_last_primary=elapsed(admission, handoff),
        admission_to_final_dual=elapsed(admission, dual),
        first_seen_to_last_primary=elapsed(poll_window(seen), handoff) if handed > seen else None,
        max_poll_gap_ns=max(b["start_ns"] - a["end_ns"] for a, b in zip(observations, observations[1:])),
        max_poll_duration_ns=max(p["end_ns"] - p["start_ns"] for p in observations))


def paired(row, view, source, node):
    require(row["format"] == SAMPLE_FORMAT and row["experiment"] == source["experiment"]
            and row["cluster_sha256"] == source["cluster_sha256"], "experiment or cluster mismatch")
    if row.get("failed_at") in ("status", "directory binding", "inventory", "recheck"):
        raise Gap("node sample failed at " + row["failed_at"])
    require("gap" not in row and "failed_at" not in row and isinstance(row["categories"], dict),
            "incomplete node sample")
    peer = view["peers"][node - 1]
    checkpoint = checkpoint_id(view, source["build"], source["cluster_version"])
    require(row["peer"] == peer and uint(row["peer"]["node"], 1) and uint(row["peer"]["pid"], 1)
            and row["checkpoint"] == sample_id(row, checkpoint),
            "peer, layout, cohort or checkpoint mismatch")
    groups = row["categories"]
    require(uint(row["local_started_unix_ms"], 1) and uint(row["local_window_ns"])
            and set(groups) == set(CATEGORIES), "incomplete local sample")
    for group in groups.values():
        require(isinstance(group, dict) and set(group) == set(FIELDS) and all(uint(n) for n in group.values())
                and group["allocated"] % 512 == 0
                and (group["apparent"] >= group["files"] > 0 or not any(group.values())),
                "invalid byte statistics")
    require(groups["wal"]["files"] and groups["catalog"]["files"] >= 2, "missing WAL or catalog")
    return dict(peer=peer, local_window_ns=row["local_window_ns"], categories=groups,
                checkpoint=row["checkpoint"], local_started_unix_ms=row["local_started_unix_ms"],
                retained_bytes=sum(group["allocated"] for group in groups.values()),
                apparent_bytes=sum(group["apparent"] for group in groups.values()))


def per_node(target, phase, view, source, samples):
    result = []
    for node in range(1, target + (phase != "pre_join")):
        entry = dict(node=node, retained_bytes=None)
        result.append(entry)
        try:
            require(source is not None, "no explicit run and peer binding")
            require(view is not None, "missing checkpoint")
            rows = samples.get((target, phase, node), [])
            require(rows, "missing sample")
            require(len(rows) == 1, "ambiguous duplicate samples")
            entry.update(paired(rows[0], view, source, node))
        except INVALID as exc:
            entry["gap"] = diagnostic(exc)
    return result


def index_samples(rows, gaps):
    samples = {}
    for i, row in enumerate(rows):
        try:
            target, phase, node = row["target"], row["phase"], row["node"]
            require(uint(target) and target in TARGETS and phase in CHECKPOINTS
                    and uint(node, 1) and node <= target - (phase == "pre_join"), "invalid sample key")
            samples.setdefault((target, phase, node), []).append(row)
        except INVALID as exc:
            gaps.append(f"sample {i + 1}: {diagnostic(exc)}")
    return samples


def historical(receipt, target):
    stages = receipt["stages"]
    matches = [(i, s) for i, s in enumerate(stages) if s["nodes"] == target and s["join_s"] is not None]
    require(len(matches) == 1, "missing or duplicate join_s")
    i, stage = matches[0]
    seconds = stage["join_s"]
    require(i > 0 and uint(stage["nodes"]) and uint(stages[i - 1]["nodes"])
            and stages[i - 1]["nodes"] == target - 1 and stages[i - 1]["join_s"] is None
            and type(seconds) in (float, int) and math.isfinite(seconds) and seconds > 0,
            "invalid historical transition")
    return dict(join_s=seconds, nominal_poll_s=0.4, rounded_to_s=0.001,
                basis="certificate setup through admission, handoff, dual coverage and readiness",
                last_primary_handoff=None, final_dual_coverage=None,
                admission_to_last_primary=interval(None, math.ceil((seconds + 0.0005) * 1e9)),
                gap="whole-operation upper bound only; no timestamped polls or peer IDs")


def report(raw, rows=(), *, experiment=None, cluster_name=None, online_sha256=None, section=None):
    receipt = decode(raw)
    if section is not None:
        receipt = receipt[section]
    external = "additions" in receipt
    require(external != ("stages" in receipt), "select exactly one external or historical run")
    gaps, steps = [], []
    indexed = index_samples(rows, gaps)
    digest = sha(raw)
    source = None
    if external:
        try:
            require(section is None and experiment and experiment.strip() and cluster_name
                    and cluster_name.strip() and digest == online_sha256
                    and receipt.get("experiment", experiment) == experiment
                    and receipt.get("cluster", cluster_name) == cluster_name,
                    "missing or conflicting operator binding to the external receipt")
            require(uint(receipt["cluster_version"], 1) and receipt["build"]["release"],
                    "missing build identity")
            source = dict(experiment=experiment, cluster_sha256=sha(cluster_name.encode()),
                          build=receipt["build"], cluster_version=receipt["cluster_version"])
        except INVALID as exc:
            gaps.append(diagnostic(exc))
    elif rows:
        gaps.append("historical stages lack process and checkpoint identities; samples not attached")

    floor = 0
    for i, target in enumerate(TARGETS):
        step = dict(from_nodes=target - 1, to_nodes=target, timing=None)
        steps.append(step)
        views = {}
        try:
            if external:
                additions = receipt["additions"]
                require(receipt["replication_factor"] == 2 and receipt["tablets"] == 64
                        and receipt["route_key"] == "large"
                        and all(uint(a["nodes"]) for a in additions)
                        and [a["nodes"] for a in additions] == list(TARGETS[:len(additions)])
                        and i < len(additions), "missing, repeated or out-of-order expansion")
                addition = additions[i]
                new = receipt["new_series_per_addition"]
                require(uint(new, 1) and uint(receipt["series"], 1), "unknown cohort")
                first = receipt["series"] + i * new
                require(addition["first_id"] == first and addition["end_id_exclusive"] == first + new,
                        "wrong expansion cohort")
                prev = receipt["loaded"] if i == 0 else additions[i - 1]["after"]
                views["pre_join"] = snapshot(prev, target - 1, first)
                current = snapshot(addition["before"], target, first)
                move(prev, current, addition["plan"], target)
                observed = timing(addition["observations"], prev, current, floor)
                floor = observed["settled_poll"]["upper_ns"]
                step["timing"] = observed
                views["settled"] = current
                after = snapshot(addition["after"], target, first + new)
                require(all(current[k] == after[k] for k in ("layout", "peers", "scope_id", "term", "leader"))
                        and all(a <= b for a, b in zip(current["active"], after["active"])),
                        "placement or identity changed after insertion")
                views["post_insert"] = after
            else:
                step["timing"] = historical(receipt, target)
        except INVALID as exc:
            step["gap"] = diagnostic(exc)
        step["samples"] = {phase: per_node(target, phase, views.get(phase), source, indexed)
                           for phase in CHECKPOINTS}
    return dict(criterion="G8-6", record_only=True, online_sha256=digest, section=section,
                operator_binding=source, byte_basis=BASIS, steps=steps, gaps=gaps,
                clock="online observer monotonic ns only; local_window_ns is node-local duration",
                timing_basis="first_seen includes advertisement, learner admission is not process launch; "
                             "last primary follows planned counts, RF2 is confirmed by settled HTTP status "
                             "without local watermark audit; bounds use negative request start and positive "
                             "response end; null means unobserved")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    modes = parser.add_subparsers(dest="mode", required=True)
    local = modes.add_parser("sample", allow_abbrev=False, help="one read-only Linux node inventory")
    local.add_argument("--target", required=True, type=int, choices=TARGETS)
    local.add_argument("--phase", required=True, choices=CHECKPOINTS)
    local.add_argument("--node", required=True, type=int, choices=range(1, 7))
    local.add_argument("--http-port", required=True, type=int)
    local.add_argument("--data-dir", required=True, type=Path)
    offline = modes.add_parser("report", allow_abbrev=False, help="offline correlation")
    offline.add_argument("--online", required=True, type=Path)
    offline.add_argument("--online-sha256", help="bind this receipt to --experiment and --cluster")
    offline.add_argument("--section", help="named historical run in a published receipt")
    offline.add_argument("--sample", action="append", type=Path, default=[])
    for mode in (local, offline):
        mode.add_argument("--out", type=Path, required=True, help="new JSON file outside node directories")
        mode.add_argument("--experiment", required=mode is local)
        mode.add_argument("--cluster", required=mode is local)
    args = parser.parse_args(argv)
    if args.mode == "sample":
        require(args.experiment.strip() and args.cluster.strip() and 0 < args.http_port <= 65535
                and args.node <= args.target - (args.phase == "pre_join"), "invalid sample arguments")
        require(args.data_dir.resolve() not in args.out.resolve().parents, "output inside data directory")
        result = sample(args)
    else:
        rows = []
        for path in args.sample:
            try:
                rows.append(decode(path.read_bytes()))
            except INVALID:
                rows.append({})  # Preserve index and expose missing evidence.
        result = report(args.online.read_bytes(), rows, experiment=args.experiment,
                        cluster_name=args.cluster, online_sha256=args.online_sha256, section=args.section)
    cluster.save(args.out, result)
    return int("gap" in result)


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except INVALID as error:
        raise SystemExit(diagnostic(error)) from None

#!/usr/bin/env python3
"""Live 3-process slow-disk evacuation, 5-minute sustained-fault hold, and probe-recovery check.

Verifies W6 slow-disk F1/F2 guarantees end-to-end against a compiled `hourwing` binary:
1. Healthy baseline writes across 3 storage nodes (RF=2, 32 tablets by default).
2. Injects sustained sync delay (default 85 ms) on node 1 via `HOURWING_TEST_SYNC_DELAY_FILE`
   and verifies full evacuation (0 primaries, 0 secondaries on node 1).
3. Holds the 85 ms delay continuously for at least 5 minutes (`--sustained-hold-seconds 300`):
   asserts on every poll that node 1 keeps 0 tablets, stays in `raft.slow_disk.suspect_nodes`,
   no new expansion/rebalance plan starts, and `migrations_triggered` never increases.
4. Clears the delay (0 ms) and verifies local recovery probes clear suspicion and rebalance
   tablets evenly across all 3 nodes.
5. Reads back every acknowledged sample across all series and asserts zero data loss.
"""

import argparse
from collections import Counter
from copy import deepcopy
import importlib.util
import json
import math
import os
import shutil
import statistics
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path
from urllib.parse import urlencode

BENCH_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(BENCH_DIR))
from wire import write_payload  # noqa: E402

_QL_SPEC = importlib.util.spec_from_file_location("ql", BENCH_DIR / "query-latency.py")
ql = importlib.util.module_from_spec(_QL_SPEC)
_QL_SPEC.loader.exec_module(ql)


def get_status(status_port):
    code, body = ql.get(status_port, "/api/v1/status/cluster", timeout=5)
    if code != 200:
        raise RuntimeError(f"/api/v1/status/cluster returned HTTP {code}")
    return json.loads(body)["data"]


def tablet_counts(st):
    tabs = st["tablets"]
    p1 = sum(1 for t in tabs if t["primary_node"] == 1)
    s1 = sum(1 for t in tabs if t["secondary_node"] == 1)
    p = [sum(1 for t in tabs if t["primary_node"] == n) for n in (1, 2, 3)]
    s = [sum(1 for t in tabs if t["secondary_node"] == n) for n in (1, 2, 3)]
    return p1, s1, p, s


def win_stats(records, lo, hi):
    rows = [r for r in records if lo <= r[0] < hi]
    oks = sorted(r[1] for r in rows if r[2] == 204)
    errs = sum(1 for r in rows if r[2] != 204)
    p50 = round(statistics.median(oks), 2) if oks else None
    p99 = round(oks[min(len(oks) - 1, int(len(oks) * 0.99))], 2) if oks else None
    rate = round(len(oks) / max(hi - lo, 0.001), 2)
    return {
        "attempts": len(rows),
        "acked": len(oks),
        "errors": errs,
        "ack_rate_req_s": rate,
        "p50_ms": p50,
        "p99_ms": p99,
    }


def placement(st):
    return {
        t["tablet_id"]: (t["scope_group"], t["primary_node"], t["secondary_node"], t["epoch"])
        for t in st["tablets"]
    }


def caught_up(st):
    return bool(st["tablets"]) and all(
        t.get("primary_caught_up") is True and t.get("secondary_caught_up") is True
        for t in st["tablets"]
    )


def is_pos_int(value):
    return type(value) is int and 0 < value < 2**64


def valid_node(value):
    return type(value) is int and value in (1, 2, 3)


def valid_plan_nodes(plan):
    sources = plan.get("source_nodes")
    return valid_node(plan.get("node")) and isinstance(sources, list) and all(map(valid_node, sources))


def is_nonneg_int(value):
    return isinstance(value, int) and not isinstance(value, bool) and value >= 0


def valid_log_id(value):
    if not isinstance(value, dict):
        return False
    leader_id = value.get("leader_id")
    return (
        isinstance(leader_id, dict)
        and is_pos_int(leader_id.get("term"))
        and valid_node(leader_id.get("node_id"))
        and is_pos_int(value.get("index"))
    )


def log_id_le(lhs, rhs):
    """Order Raft LogIds: lhs must not exceed rhs in index or term (and equal index requires equality)."""
    if not (valid_log_id(lhs) and valid_log_id(rhs)):
        return False
    lt, rt = lhs["leader_id"]["term"], rhs["leader_id"]["term"]
    li, ri = lhs["index"], rhs["index"]
    if li > ri or lt > rt or (lt == rt and lhs["leader_id"] != rhs["leader_id"]):
        return False
    if li == ri:
        return lhs == rhs
    return True


def plan_snapshot_bound(raft):
    """Require routing tablets and plan metadata to share one valid version and exact LogId."""
    version = raft.get("catalog_version")
    plan_version = raft.get("plan_catalog_version")
    consistent = raft.get("plan_snapshot_consistent")
    metadata_present = raft.get("plan_metadata_present")
    routing_log_id = raft.get("routing_applied_log_id")
    plan_log_id = raft.get("plan_applied_log_id")
    leader = raft.get("leader")
    term = raft.get("term")
    if not (
        is_pos_int(version)
        and is_pos_int(plan_version)
        and metadata_present is True
        and consistent is True
        and plan_version == version
        and valid_log_id(routing_log_id)
        and valid_log_id(plan_log_id)
        and routing_log_id == plan_log_id
        and valid_node(leader)
        and is_pos_int(term)
        and valid_node(raft.get("plan_source_node"))
        and raft["plan_source_node"] == leader
        and plan_log_id["leader_id"] == {"term": term, "node_id": leader}
    ):
        return False
    history = raft.get("plan_history")
    if not isinstance(history, list) or (history[-1] if history else None) != raft.get("last_completed_plan"):
        return False
    return all(
        isinstance(item, dict)
        and valid_plan_nodes(item)
        and log_id_le(item.get("admitted_log_id"), item.get("completed_log_id"))
        and log_id_le(item.get("completed_log_id"), plan_log_id)
        for item in history
    )


def valid_active_plan(plan, raft):
    """Validate an in-flight placement plan carrying a deterministic checkpoint-independent plan_id."""
    if not isinstance(plan, dict):
        return False
    plan_id = plan.get("plan_id")
    admitted = plan.get("admitted_catalog_version")
    admitted_log_id = plan.get("admitted_log_id")
    applied_log_id = raft.get("plan_applied_log_id")
    last_plan_id = raft.get("last_plan_id")
    version = raft.get("catalog_version")
    return (
        is_pos_int(plan_id)
        and is_pos_int(admitted)
        and is_pos_int(last_plan_id)
        and is_pos_int(version)
        and plan_id == admitted
        and plan_id == last_plan_id
        and admitted <= version
        and plan.get("legacy_untracked") is False
        and valid_log_id(admitted_log_id)
        and log_id_le(admitted_log_id, applied_log_id)
        and plan.get("status") == "active"
        and plan.get("kind") in ("rebalance", "expansion")
        and valid_plan_nodes(plan)
        and isinstance(plan.get("primaries"), list)
        and isinstance(plan.get("secondaries"), list)
    )


def valid_completed_plan(
    record,
    expected_plan_id,
    *,
    expected_plan=None,
    min_ver=0,
    max_ver=None,
    applied_log_id=None,
):
    """Validate `raft.last_completed_plan` for an authoritative completed placement plan."""
    if not isinstance(record, dict):
        return False
    plan_id = record.get("plan_id")
    admitted = record.get("admitted_catalog_version")
    completed_ver = record.get("completed_catalog_version")
    admitted_log_id = record.get("admitted_log_id")
    completed_log_id = record.get("completed_log_id")
    if (
        not is_pos_int(plan_id)
        or not is_pos_int(admitted)
        or plan_id != admitted
        or plan_id != expected_plan_id
        or not valid_plan_nodes(record)
        or record.get("outcome") != "completed"
        or not is_pos_int(completed_ver)
        or completed_ver <= admitted
        or completed_ver < min_ver
        or (max_ver is not None and completed_ver > max_ver)
        or not valid_log_id(admitted_log_id)
        or not valid_log_id(completed_log_id)
        or not log_id_le(admitted_log_id, completed_log_id)
        or (applied_log_id is not None and not log_id_le(completed_log_id, applied_log_id))
    ):
        return False
    if expected_plan is not None:
        return same_plan_identity(record, expected_plan)
    return True


def verify_write_ledger(records):
    """Audit every write attempt and surface any non-204 status (including network errors)."""
    non_204 = [r for r in records if r[2] != 204]
    return len(records), non_204


def verify_query_range_multiset(expected_metric, expected_points, result):
    """Verify strict response shape and full `(series, timestamp_ms, value)` multiset equality."""
    expected_key = tuple(sorted(expected_metric.items()))
    expected_counter = Counter()
    for ts_ms, val in expected_points:
        expected_counter[(expected_key, int(ts_ms), float(val))] += 1

    actual_counter = Counter()
    malformed = 0
    unexpected_series = 0
    seen_series_keys = set()
    if not isinstance(result, list):
        return {
            "checked": sum(expected_counter.values()),
            "missing": sum(expected_counter.values()),
            "extra": 0,
            "malformed": 1,
            "unexpected_series": 0,
            "series_count": 0,
        }

    for series in result:
        if (
            not isinstance(series, dict)
            or not isinstance(series.get("metric"), dict)
            or not all(isinstance(v, str) for v in series["metric"].values())
            or not isinstance(series.get("values"), list)
        ):
            malformed += 1
            continue
        series_key = tuple(sorted(series["metric"].items()))
        if series_key != expected_key:
            unexpected_series += 1
            malformed += 1
        elif series_key in seen_series_keys:
            malformed += 1
        seen_series_keys.add(series_key)
        for entry in series["values"]:
            if not isinstance(entry, (list, tuple)) or len(entry) != 2:
                malformed += 1
                continue
            raw_t, raw_v = entry[0], entry[1]
            if isinstance(raw_t, bool) or isinstance(raw_v, bool):
                malformed += 1
                continue
            try:
                t_float = float(raw_t)
                v_float = float(raw_v)
            except (TypeError, ValueError):
                malformed += 1
                continue
            if not (math.isfinite(t_float) and math.isfinite(v_float)):
                malformed += 1
                continue
            ts_ms = round(t_float * 1000.0)
            if abs(t_float * 1000.0 - ts_ms) >= 1e-3:
                malformed += 1
                continue
            actual_counter[(series_key, ts_ms, v_float)] += 1

    missing = sum((expected_counter - actual_counter).values())
    extra = sum((actual_counter - expected_counter).values())
    return {
        "checked": sum(expected_counter.values()),
        "missing": missing,
        "extra": extra,
        "malformed": malformed,
        "unexpected_series": unexpected_series,
        "series_count": len(result),
    }


def same_plan_identity(lhs, rhs):
    if not isinstance(lhs, dict) or not isinstance(rhs, dict):
        return False
    return (
        lhs.get("plan_id") == rhs.get("plan_id")
        and lhs.get("admitted_catalog_version") == rhs.get("admitted_catalog_version")
        and lhs.get("admitted_log_id") == rhs.get("admitted_log_id")
        and lhs.get("kind") == rhs.get("kind")
        and lhs.get("reason") == rhs.get("reason")
        and lhs.get("source_nodes") == rhs.get("source_nodes")
        and lhs.get("node") == rhs.get("node")
        and lhs.get("primaries") == rhs.get("primaries")
        and lhs.get("secondaries") == rhs.get("secondaries")
    )


def witnessed_final_batch(history, evac):
    """Verify via authoritative plan_id that an in-flight tail at `evac` was admitted before evacuation."""
    raft = evac["raft"]
    plan = raft.get("expansion")
    if (
        not plan_snapshot_bound(raft)
        or not valid_active_plan(plan, raft)
        or plan.get("kind") != "rebalance"
        or plan.get("primaries") != []
        or not plan.get("secondaries")
        or plan.get("node") not in (2, 3)
        or not history
    ):
        return False

    plan_id = plan["plan_id"]
    admitted = plan["admitted_catalog_version"]
    migrations = raft["slow_disk"]["migrations_triggered"]
    leader_key = (raft.get("term"), raft.get("leader"))
    if not all(leader_key):
        return False

    # Confirm the exact same plan_id was already admitted prior to `evac` while node 1 still
    # held tablets or copies were still catching up (no version-delta guessing).
    saw_same_plan_in_flight = False
    before = None
    prev_version = 0
    for st in history:
        r = st["raft"]
        if (
            not plan_snapshot_bound(r)
            or (r.get("term"), r.get("leader")) != leader_key
            or 1 not in r["slow_disk"]["suspect_nodes"]
            or len(st["tablets"]) != len(evac["tablets"])
            or r["catalog_version"] < prev_version
        ):
            return False
        prev_version = r["catalog_version"]
        hist_plan = r.get("expansion")
        if hist_plan is None:
            if saw_same_plan_in_flight:
                return False
            prev_last_id = r.get("last_plan_id")
            if not is_nonneg_int(prev_last_id) or prev_last_id >= plan_id or r["catalog_version"] >= admitted:
                return False
            before = st
            continue
        if (
            not valid_active_plan(hist_plan, r)
            or not same_plan_identity(hist_plan, plan)
            or r["slow_disk"]["migrations_triggered"] != migrations
        ):
            return False
        p1, s1, _, _ = tablet_counts(st)
        if p1 > 0 or s1 > 0 or not caught_up(st):
            saw_same_plan_in_flight = True

    if not saw_same_plan_in_flight or raft["catalog_version"] < prev_version:
        return False

    if before is not None:
        old = placement(before)
        moving = {tid for tid, (_, _, s, _) in old.items() if s == 1}
        if (
            not moving
            or sorted(moving) != plan["secondaries"]
            or before["raft"]["slow_disk"]["migrations_triggered"] + 1 != migrations
        ):
            return False
        expected = dict(old)
        target = plan["node"]
        for tid in moving:
            scope, primary, _, epoch = old[tid]
            if primary == target:
                return False
            expected[tid] = (scope, primary, target, epoch + 1)
        if placement(evac) != expected:
            return False

    last_done = raft.get("last_completed_plan")
    if last_done is not None:
        if (
            not isinstance(last_done, dict)
            or not is_pos_int(last_done.get("plan_id"))
            or last_done["plan_id"] >= plan_id
            or not log_id_le(last_done.get("admitted_log_id"), last_done.get("completed_log_id"))
            or not log_id_le(last_done.get("completed_log_id"), raft.get("plan_applied_log_id"))
        ):
            return False
    return True


class EvacuationHold:
    def __init__(self, history, evac, now, deadline, tablets, target_seconds):
        raft = evac["raft"]
        self.leader = (raft.get("term"), raft.get("leader"))
        self.layout = placement(evac)
        self.tablets = tablets
        self.migrations = raft["slow_disk"]["migrations_triggered"]
        self.version = raft.get("catalog_version", 0)
        self.evac_version = self.version
        self.pending = None
        self.pending_plan_id = None
        self.baseline_plan_id = None
        self.completed_plan = None
        self.settled_catalog_version = None
        self.deadline = deadline
        self.target_seconds = target_seconds
        self.first_violation = None
        self.first_expansion = None
        self.max_p = self.max_s = self.polls = 0
        self.max_migrations = self.migrations
        self.suspect_held = True

        last_plan_id = raft.get("last_plan_id")
        if plan_snapshot_bound(raft) and is_pos_int(last_plan_id):
            self.baseline_plan_id = last_plan_id
            if raft.get("expansion") is not None:
                if witnessed_final_batch(history, evac):
                    self.pending = dict(raft["expansion"])
                    self.pending_plan_id = raft["expansion"]["plan_id"]
            else:
                last_done = raft.get("last_completed_plan")
                if valid_completed_plan(
                    last_done,
                    last_plan_id,
                    max_ver=self.version,
                    applied_log_id=raft.get("plan_applied_log_id"),
                ):
                    self.completed_plan = deepcopy(last_done)
                    self.settled_catalog_version = self.version
        self.observe(evac, now)

    def check_plan(self, raft, now, end=False):
        plan = raft.get("expansion")
        version = raft.get("catalog_version")
        last_plan_id = raft.get("last_plan_id")
        last_done = raft.get("last_completed_plan")
        applied_log_id = raft.get("plan_applied_log_id")

        if not all(self.leader) or (raft.get("term"), raft.get("leader")) != self.leader:
            return "leadership changed or unknown"
        if not plan_snapshot_bound(raft):
            return "inconsistent plan/routing snapshot"
        if not is_pos_int(last_plan_id) or self.baseline_plan_id is None:
            return "missing authoritative plan_id"
        if version < self.version:
            return "unexpected catalog change"
        if last_plan_id != self.baseline_plan_id:
            return "new plan admitted during hold"

        if self.pending_plan_id is not None:
            if self.deadline is not None and now > self.deadline:
                return "evacuation exceeded original deadline"
            if plan is not None:
                if not valid_active_plan(plan, raft) or not same_plan_identity(plan, self.pending):
                    return "new or unproven plan"
                if last_done is not None and (
                    not isinstance(last_done, dict)
                    or not is_pos_int(last_done.get("plan_id"))
                    or last_done["plan_id"] >= self.pending_plan_id
                    or not log_id_le(last_done.get("admitted_log_id"), last_done.get("completed_log_id"))
                    or not log_id_le(last_done.get("completed_log_id"), applied_log_id)
                ):
                    return "unexpected completed plan transition"
                if end:
                    return "evacuation plan did not finish"
                self.version = version
                return None
            # Tail plan finished: require authoritative completion record for the exact plan_id.
            if not valid_completed_plan(
                last_done,
                self.pending_plan_id,
                expected_plan=self.pending,
                min_ver=self.evac_version + 1,
                max_ver=version,
                applied_log_id=applied_log_id,
            ):
                return "unverified plan completion"
            self.completed_plan = deepcopy(last_done)
            self.settled_catalog_version = version
            self.pending = None
            self.pending_plan_id = None
            self.deadline = None
            self.version = version
            return None

        # Settled hold phase: zero new plans and stable authoritative completion state.
        if self.deadline is not None and now > self.deadline:
            return "evacuation exceeded original deadline"
        if plan is not None:
            return "new or unproven plan"
        if (
            self.completed_plan is None
            or last_done != self.completed_plan
            or not valid_completed_plan(
                last_done,
                self.baseline_plan_id,
                max_ver=version,
                applied_log_id=applied_log_id,
            )
        ):
            return "unverified plan completion"
        if self.settled_catalog_version is None or version != self.settled_catalog_version:
            return "unexpected catalog change"
        self.deadline = None
        self.version = version
        return None

    def observe(self, st, now, elapsed=None, *, end=False):
        """Check both boundary reads as well as every timed poll."""
        raft = st["raft"]
        sd = raft["slow_disk"]
        p1, s1, p, s = tablet_counts(st)
        migs = sd["migrations_triggered"]
        suspects = sd["suspect_nodes"]
        plan = raft["expansion"]
        self.max_p = max(self.max_p, p1)
        self.max_s = max(self.max_s, s1)
        self.max_migrations = max(self.max_migrations, migs)
        self.suspect_held &= 1 in suspects
        sample = {
            "elapsed_hold_s": round(elapsed or 0.0, 2),
            "primaries": p,
            "secondaries": s,
            "migrations_triggered": migs,
            "migrations_at_evac": self.migrations,
            "suspect_nodes": suspects,
            "expansion": plan,
            "last_plan_id": raft.get("last_plan_id"),
            "last_completed_plan": raft.get("last_completed_plan"),
            "plan_metadata_present": raft.get("plan_metadata_present"),
            "plan_catalog_version": raft.get("plan_catalog_version"),
            "routing_applied_log_id": raft.get("routing_applied_log_id"),
            "plan_applied_log_id": raft.get("plan_applied_log_id"),
            "plan_snapshot_consistent": raft.get("plan_snapshot_consistent"),
        }
        if elapsed is not None:
            if not end:
                self.polls += 1
            if plan is not None and self.first_expansion is None:
                self.first_expansion = sample

        reason = self.check_plan(raft, now, end)
        if p1 or s1 or migs < 1 or migs != self.migrations or 1 not in suspects:
            reason = "node returned, migration counter changed or suspicion cleared"
        elif (
            len(st["tablets"]) != self.tablets
            or len(self.layout) != self.tablets
            or not all({p, s} == {2, 3} and epoch > 0 for _, p, s, epoch in self.layout.values())
            or placement(st) != self.layout
            or not caught_up(st)
        ):
            reason = "placement, epoch or coverage changed"
        elif end and (not self.polls or elapsed < self.target_seconds):
            reason = "incomplete sustained hold"
        if reason and self.first_violation is None:
            self.first_violation = {**sample, "reason": reason, "catalog_version": raft["catalog_version"]}


def routing_keys(st, count):
    """Return the complete RF2 tablet identity set, or None for invalid routing evidence."""
    tabs = st.get("tablets")
    if not isinstance(tabs, list) or not tabs or len(tabs) != count or st.get("replication_factor") != 2:
        return None
    keys = {}
    for t in tabs:
        if not isinstance(t, dict):
            return None
        tid, scope = t.get("tablet_id"), t.get("scope_group")
        p, s = t.get("primary_node"), t.get("secondary_node")
        if not (
            is_pos_int(tid) and tid not in keys and is_nonneg_int(scope)
            and is_pos_int(t.get("epoch")) and valid_node(p) and valid_node(s) and p != s
        ):
            return None
        keys[tid] = scope
    return keys


def recovery_state(st, baseline):
    """None means invalid evidence. False means a valid snapshot is still converging."""
    raft = st.get("raft")
    if not isinstance(raft, dict) or not isinstance(raft.get("slow_disk"), dict):
        return None
    suspects = raft["slow_disk"].get("suspect_nodes")
    if not (
        baseline
        and routing_keys(st, len(baseline)) == baseline
        and plan_snapshot_bound(raft)
        and isinstance(suspects, list)
    ):
        return None
    if suspects or not caught_up(st):
        return False
    _, _, p, s = tablet_counts(st)
    return max(p) - min(p) <= 1 and max(s) - min(s) <= 1


def wait_for_recovery(port, baseline, timeout):
    started = time.monotonic()
    deadline = started + timeout
    elapsed = None
    while time.monotonic() < deadline:
        st = get_status(port)
        received = time.monotonic()
        if received > deadline:
            break
        state = recovery_state(st, baseline)
        if state is None:
            break
        if state:
            elapsed = round(received - started, 2)
            break
        time.sleep(0.5)
    final = get_status(port)
    return (elapsed if recovery_state(final, baseline) else None), final


def run(args, work):
    hw = args.binary.resolve()
    delay_file = work / "node1-delay-ms"
    delay_file.write_text("0")

    ql.Cluster.create(work, route_key_shared_k={"large": args.tablets})
    tls = work / "tls"
    subprocess.run([str(hw), "cert", "--out", str(tls)], check=True, stdout=subprocess.DEVNULL)
    layout = json.loads((work / "layout.json").read_text())

    procs = {}
    logs = {}
    try:
        for node_s in sorted(layout["http"]):
            n = int(node_s)
            env = os.environ.copy()
            if n == 1:
                env["HOURWING_TEST_SYNC_DELAY_FILE"] = str(delay_file)
            logf = open(work / f"node-{n}.log", "wb")
            logs[n] = logf
            cmd = [
                str(hw),
                "--tablet-cluster-dir", str(work / f"data-{n}"),
                "--tablet-config", str(work / "cluster.json"),
                "--peer-tls-dir", str(tls / f"node-{n}"),
                "--tablet-node", str(n),
                "--listen", f"127.0.0.1:{layout['http'][node_s]}",
                "--threads", "2",
                "--allow-anonymous",
                "--tablet-bootstrap",
            ]
            procs[n] = subprocess.Popen(cmd, stdout=logf, stderr=logf, env=env)

        for node_s, port in layout["http"].items():
            deadline = time.monotonic() + 30.0
            while time.monotonic() < deadline:
                try:
                    if ql.get(port, "/-/ready", timeout=2)[0] == 200:
                        break
                except OSError:
                    pass
                time.sleep(0.2)
            else:
                raise RuntimeError(f"node {node_s} never became ready")

        ports = [layout["http"]["2"], layout["http"]["3"]]
        status_port = layout["http"]["2"]
        code, _ = ql.post(status_port, "/r/large/api/v1/write", write_payload([]), timeout=10)
        if code != 204:
            raise RuntimeError(f"route registration returned HTTP {code}")

        stop = threading.Event()
        records = []
        acked = []
        writer_errors = []
        lock = threading.Lock()
        origin = time.monotonic()
        base_s = int(time.time()) - 3600

        def writer(wid):
            seq = 0
            try:
                while not stop.is_set():
                    ts_s = base_s + seq
                    rows = [
                        ({"__name__": "w6_sd", "w": str(wid), "s": str(s)}, ts_s, float(seq))
                        for s in range(args.series_per_writer)
                    ]
                    body = write_payload(rows)
                    p = ports[(wid + seq) % len(ports)]
                    t0 = time.monotonic()
                    err_detail = None
                    try:
                        code, _ = ql.post(p, "/r/large/api/v1/write", body, timeout=15)
                    except Exception as exc:
                        code = -1
                        err_detail = f"{type(exc).__name__}: {exc}"
                    dt_ms = (time.monotonic() - t0) * 1000.0
                    with lock:
                        records.append((t0 - origin, dt_ms, code, wid, seq))
                        if err_detail is not None:
                            writer_errors.append(
                                {
                                    "wid": wid,
                                    "seq": seq,
                                    "t_rel_s": round(t0 - origin, 3),
                                    "error": err_detail,
                                }
                            )
                        if code == 204:
                            acked.append((wid, seq, ts_s))
                    seq += 1
                    time.sleep(0.025)
            except BaseException as exc:
                with lock:
                    writer_errors.append(
                        {
                            "wid": wid,
                            "seq": seq,
                            "fatal": True,
                            "error": f"{type(exc).__name__}: {exc}",
                        }
                    )

        threads = [
            threading.Thread(target=writer, args=(k,), daemon=True)
            for k in range(args.writers)
        ]
        for th in threads:
            th.start()

        # Phase 1: healthy baseline
        time.sleep(args.baseline_seconds)
        t_inject = time.monotonic() - origin
        st_before = get_status(status_port)
        baseline = routing_keys(st_before, args.tablets)
        if not baseline or not plan_snapshot_bound(st_before["raft"]):
            raise RuntimeError("invalid baseline routing or plan snapshot")

        # Phase 2: inject sustained slow-disk delay on node 1 and wait for full evacuation
        delay_file.write_text(str(args.delay_ms))

        t_primaries_zero = None
        t_fully_evacuated = None
        history = [st_before]
        deadline = time.monotonic() + args.evac_timeout
        while time.monotonic() < deadline:
            st = get_status(status_port)
            p1, s1, _, _ = tablet_counts(st)
            now = time.monotonic()
            now_rel = now - origin
            if p1 == 0 and t_primaries_zero is None:
                t_primaries_zero = round(now_rel - t_inject, 2)
            if p1 == 0 and s1 == 0 and caught_up(st):
                t_fully_evacuated = round(now_rel - t_inject, 2)
                st_evac = st
                break
            # Keep only the current batch and its last plan-free predecessor.
            if st["raft"]["expansion"] is None:
                history.clear()
            history.append(st)
            time.sleep(0.3)
        if t_fully_evacuated is None:
            st_fail = get_status(status_port)
            raise RuntimeError(
                f"slow disk node 1 did not evacuate within {args.evac_timeout}s: "
                f"counts={tablet_counts(st_fail)} raft={st_fail['raft']}"
            )

        hold = EvacuationHold(history, st_evac, now, deadline, args.tablets, args.sustained_hold_seconds)
        del history
        hold.observe(get_status(status_port), time.monotonic())

        # Phase 2b (F1 regression): hold delay at 85 ms for >= 5 minutes (300 s by default).
        # Node 1 must stay at 0 tablets, remain suspect, and never trigger new migrations.
        t_hold_start = time.monotonic() - origin
        hold_deadline = time.monotonic() + args.sustained_hold_seconds
        while time.monotonic() < hold_deadline:
            st = get_status(status_port)
            now = time.monotonic()
            hold.observe(st, now, (now - origin) - t_hold_start)
            time.sleep(1.0)

        t_heal = time.monotonic() - origin
        st_hold_end = get_status(status_port)
        hold.observe(st_hold_end, time.monotonic(), t_heal - t_hold_start, end=True)
        migrations_at_hold_end = st_hold_end["raft"]["slow_disk"]["migrations_triggered"]

        # Phase 3: clear slow disk -> verify local recovery probes clear suspicion & rebalance
        delay_file.write_text("0")
        t_rebalanced, st_after = wait_for_recovery(status_port, baseline, args.rebalance_timeout)

        stop.set()
        for th in threads:
            th.join()

        with lock:
            records_snap = list(records)
            acked_snap = list(acked)
            writer_errors_snap = list(writer_errors)

        # Phase 4: strict 0 non-204 write audit, per-writer >0 acked coverage, and full multiset readback
        total_write_attempts, non_204_writes = verify_write_ledger(records_snap)
        acked_per_writer = {wid: 0 for wid in range(args.writers)}
        for wid, _, _ in acked_snap:
            if wid in acked_per_writer:
                acked_per_writer[wid] += 1
        zero_acked_writers = [wid for wid, cnt in acked_per_writer.items() if cnt <= 0]

        missing = 0
        extra = 0
        malformed = 0
        checked = 0
        for wid in range(args.writers):
            w_acked = [(seq, ts_s) for w, seq, ts_s in acked_snap if w == wid]
            if not w_acked:
                continue
            lo_s = min(ts_s for _, ts_s in w_acked)
            hi_s = max(ts_s for _, ts_s in w_acked)
            expected_points = [(ts_s * 1000, float(seq)) for seq, ts_s in w_acked]
            for s_idx in range(args.series_per_writer):
                expected_metric = {"__name__": "w6_sd", "w": str(wid), "s": str(s_idx)}
                q = f'w6_sd{{w="{wid}",s="{s_idx}"}}'
                code, body = ql.get(
                    status_port,
                    "/r/large/api/v1/query_range?"
                    + urlencode({"query": q, "start": lo_s, "end": hi_s, "step": 1}),
                    timeout=30,
                )
                if code != 200:
                    raise RuntimeError(f"query_range for {q} returned HTTP {code}")
                res = json.loads(body)["data"]["result"]
                audit = verify_query_range_multiset(expected_metric, expected_points, res)
                checked += audit["checked"]
                missing += audit["missing"]
                extra += audit["extra"]
                malformed += audit["malformed"]

        report = {
            "binary_sha256": subprocess.check_output(
                ["shasum", "-a", "256", str(hw)], text=True
            ).split()[0],
            "delay_ms": args.delay_ms,
            "tablets": args.tablets,
            "before_placement": list(tablet_counts(st_before)[2:]),
            "evacuated_placement": list(tablet_counts(st_evac)[2:]),
            "hold_end_placement": list(tablet_counts(st_hold_end)[2:]),
            "after_recovery_placement": list(tablet_counts(st_after)[2:]),
            "time_to_zero_primaries_s": t_primaries_zero,
            "time_to_full_evacuation_s": t_fully_evacuated,
            "time_to_rebalance_after_heal_s": t_rebalanced,
            "slow_disk_status_at_evac": st_evac["raft"].get("slow_disk"),
            "slow_disk_status_at_hold_end": st_hold_end["raft"].get("slow_disk"),
            "slow_disk_status_after_heal": st_after["raft"].get("slow_disk"),
            "sustained_hold": {
                "target_seconds": args.sustained_hold_seconds,
                "actual_seconds": round(t_heal - t_hold_start, 2),
                "polls": hold.polls,
                "max_node1_primaries": hold.max_p,
                "max_node1_secondaries": hold.max_s,
                "migrations_at_evac": hold.migrations,
                "migrations_at_hold_end": migrations_at_hold_end,
                "max_migrations_during_hold": hold.max_migrations,
                "migrations_delta": hold.max_migrations - hold.migrations,
                "baseline_plan_id": hold.baseline_plan_id,
                "last_plan_id_at_hold_end": st_hold_end["raft"].get("last_plan_id"),
                "last_completed_plan_at_hold_end": st_hold_end["raft"].get("last_completed_plan"),
                "suspect_held_all_polls": hold.suspect_held,
                "expansion_seen_during_hold": hold.first_expansion is not None,
                "first_expansion": hold.first_expansion,
                "first_violation": hold.first_violation,
            },
            "phases": {
                "healthy_baseline": win_stats(records_snap, 1.0, t_inject),
                "slow_before_evac": win_stats(
                    records_snap, t_inject + 0.5, min(t_inject + 4.0, t_hold_start)
                ),
                "sustained_evacuated_while_slow": win_stats(records_snap, t_hold_start, t_heal),
            },
            "write_ledger": {
                "total_attempts": total_write_attempts,
                "non_204_count": len(non_204_writes),
                "writer_error_count": len(writer_errors_snap),
                "writer_errors": writer_errors_snap[:10],
                "acked_per_writer": acked_per_writer,
                "non_204_samples": [
                    {"t_rel_s": round(r[0], 3), "dt_ms": round(r[1], 2), "code": r[2], "wid": r[3], "seq": r[4]}
                    for r in non_204_writes[:10]
                ],
            },
            "ledger_checked": checked,
            "ledger_missing": missing,
            "ledger_extra": extra,
            "ledger_malformed": malformed,
        }
        if args.out is not None:
            args.out.parent.mkdir(parents=True, exist_ok=True)
            args.out.write_text(json.dumps(report, indent=2) + "\n")
        print(json.dumps(report, indent=2))

        # Explicit runtime checks (never `assert`, so `python3 -O` cannot strip failure gates).
        if writer_errors_snap:
            raise RuntimeError(
                f"writer thread error(s) observed ({len(writer_errors_snap)}): {writer_errors_snap[:5]}"
            )
        if non_204_writes:
            raise RuntimeError(
                f"expected 0 non-204 writes across {total_write_attempts} attempts, "
                f"got {len(non_204_writes)}: {non_204_writes[:5]}"
            )
        if zero_acked_writers or total_write_attempts <= 0 or checked <= 0:
            raise RuntimeError(
                f"insufficient write/readback coverage: total_attempts={total_write_attempts}, "
                f"checked={checked}, zero_acked_writers={zero_acked_writers}, "
                f"acked_per_writer={acked_per_writer}"
            )
        if missing != 0 or extra != 0 or malformed != 0:
            raise RuntimeError(
                f"readback multiset mismatch out of {checked}: "
                f"missing={missing}, extra={extra}, malformed={malformed}"
            )
        if hold.first_violation is not None:
            raise RuntimeError(f"sustained 85ms hold failed: {hold.first_violation}")
        if hold.max_p != 0 or hold.max_s != 0:
            raise RuntimeError(
                f"node 1 received tablets during sustained slow hold: "
                f"p1_max={hold.max_p}, s1_max={hold.max_s}"
            )
        if hold.max_migrations != hold.migrations:
            raise RuntimeError(
                f"migrations_triggered grew during sustained slow hold: "
                f"{hold.migrations} -> {hold.max_migrations}"
            )
        if not hold.suspect_held:
            raise RuntimeError("node 1 dropped out of suspect_nodes during sustained hold")
        if t_rebalanced is None:
            raise RuntimeError(
                f"node 1 did not recover and rebalance within {args.rebalance_timeout}s: "
                f"placement={tablet_counts(st_after)[2:]} slow_disk={st_after['raft'].get('slow_disk')}"
            )
    finally:
        for p in procs.values():
            p.terminate()
        for p in procs.values():
            try:
                p.wait(timeout=10)
            except subprocess.TimeoutExpired:
                p.kill()
                p.wait()
        for f in logs.values():
            f.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path, help="path to compiled hourwing binary")
    parser.add_argument("--delay-ms", type=int, default=85)
    parser.add_argument("--tablets", type=int, default=32)
    parser.add_argument("--writers", type=int, default=4)
    parser.add_argument("--series-per-writer", type=int, default=8)
    parser.add_argument("--baseline-seconds", type=float, default=6.0)
    parser.add_argument(
        "--sustained-hold-seconds",
        type=float,
        default=300.0,
        help="seconds to keep delay active after evacuation (default: 300 = 5 minutes)",
    )
    parser.add_argument(
        "--allow-short-hold",
        action="store_true",
        help="allow --sustained-hold-seconds < 300 for quick local smoke runs",
    )
    parser.add_argument("--evac-timeout", type=float, default=90.0)
    parser.add_argument("--rebalance-timeout", type=float, default=120.0)
    parser.add_argument("--out", type=Path, default=None, help="optional JSON report path")
    args = parser.parse_args()
    if args.sustained_hold_seconds < 300.0 and not args.allow_short_hold:
        parser.error(
            "--sustained-hold-seconds must be >= 300 (5 minutes) for F1 verification "
            "(pass --allow-short-hold only for local smoke tests)"
        )
    with tempfile.TemporaryDirectory(prefix="slow-disk-probe-") as tmp:
        work = Path(tmp)
        try:
            run(args, work)
        finally:
            shutil.rmtree(work, ignore_errors=True)


if __name__ == "__main__":
    main()

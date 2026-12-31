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
import importlib.util
import json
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
    return all(t["primary_caught_up"] and t["secondary_caught_up"] for t in st["tablets"])


def witnessed_final_batch(history, evac):
    """Require a plan-free predecessor, admission, actual copy and then coverage."""
    raft = evac["raft"]
    plan = raft["expansion"]
    if len(history) < 3 or plan.get("kind") != "rebalance" or plan.get("primaries") != []:
        return False
    before, opened = history[:2]
    source = before["raft"]
    target = plan.get("node")
    old = placement(before)
    moving = {tid for tid, (_, _, s, _) in old.items() if s == 1}
    migrations = raft["slow_disk"]["migrations_triggered"]
    admitted = opened["raft"]["catalog_version"]
    if (
        source["expansion"] is not None
        or target not in (2, 3)
        or not moving
        or sorted(moving) != plan.get("secondaries")
        or source["slow_disk"]["migrations_triggered"] + 1 != migrations
        or admitted != source["catalog_version"] + 1
    ):
        return False

    expected = dict(old)
    for tid in moving:
        scope, primary, _, epoch = old[tid]
        if primary == target:
            return False
        expected[tid] = (scope, primary, target, epoch + 1)
    if placement(evac) != expected:
        return False

    # A routing snapshot and the leader's plan are collected separately. Never
    # infer continuity from an equal plan, counter or catalog version alone.
    version = source["catalog_version"]
    for index, st in enumerate(history):
        r = st["raft"]
        if (
            (r["term"], r["leader"]) != (raft["term"], raft["leader"])
            or 1 not in r["slow_disk"]["suspect_nodes"]
            or len(st["tablets"]) != len(expected)
            or r["catalog_version"] < version
        ):
            return False
        version = r["catalog_version"]
        if index and (r["expansion"] != plan or r["slow_disk"]["migrations_triggered"] != migrations):
            return False
        if version <= admitted:
            if placement(st) != old or not caught_up(st):
                return False
            continue
        # Per tablet, one reconfiguration and at most one primary coverage
        # report while every new secondary is still copying.
        copying = {
            t["tablet_id"] for t in st["tablets"]
            if t["secondary_backfill_started"] and not t["secondary_caught_up"]
        }
        if not len(moving) <= version - admitted <= 2 * len(moving):
            return False
        if placement(st) != expected or copying != moving:
            return False
    # Each newly covered secondary accounts for one version. Its old donor
    # cannot have been retired before coverage, or in those same increments.
    return version > admitted and raft["catalog_version"] == version + len(moving)


class EvacuationHold:
    def __init__(self, history, evac, now, deadline, tablets, target_seconds):
        raft = evac["raft"]
        self.leader = (raft["term"], raft["leader"])
        self.layout = placement(evac)
        self.tablets = tablets
        self.migrations = raft["slow_disk"]["migrations_triggered"]
        self.version = raft["catalog_version"]
        self.pending = None
        self.deadline = deadline
        self.target_seconds = target_seconds
        self.finish_version = self.version
        self.first_violation = None
        self.first_expansion = None
        self.max_p = self.max_s = self.polls = 0
        self.max_migrations = self.migrations
        self.suspect_held = True
        if raft["expansion"] is not None and witnessed_final_batch(history, evac):
            # One RetireRetainedDonor per moved tablet, then FinishExpansion.
            self.pending = raft["expansion"]
            self.finish_version += len(self.pending["secondaries"]) + 1
        self.observe(evac, now)

    def check_plan(self, raft, now, end=False):
        plan = raft["expansion"]
        version = raft["catalog_version"]
        if not all(self.leader) or (raft["term"], raft["leader"]) != self.leader:
            return "leadership changed or unknown"
        if version < self.version or version > self.finish_version:
            return "unexpected catalog change"
        self.version = version
        if self.deadline is not None and now > self.deadline:
            return "evacuation exceeded original deadline"
        if plan is not None:
            if plan != self.pending or version == self.finish_version:
                return "new or unproven plan"
            if end:
                return "evacuation plan did not finish"
        elif version != self.finish_version:
            return "unverified plan completion"
        else:
            self.pending = None
            self.deadline = None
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
        lock = threading.Lock()
        origin = time.monotonic()
        base_s = int(time.time()) - 3600

        def writer(wid):
            seq = 0
            while not stop.is_set():
                ts_s = base_s + seq
                rows = [
                    ({"__name__": "w6_sd", "w": str(wid), "s": str(s)}, ts_s, float(seq))
                    for s in range(args.series_per_writer)
                ]
                body = write_payload(rows)
                p = ports[(wid + seq) % len(ports)]
                t0 = time.monotonic()
                try:
                    code, _ = ql.post(p, "/r/large/api/v1/write", body, timeout=15)
                except OSError:
                    code = -1
                dt_ms = (time.monotonic() - t0) * 1000.0
                with lock:
                    records.append((t0 - origin, dt_ms, code, wid, seq))
                    if code == 204:
                        acked.append((wid, seq, ts_s))
                seq += 1
                time.sleep(0.025)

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
        t_rebalanced = None
        deadline = time.monotonic() + args.rebalance_timeout
        while time.monotonic() < deadline:
            st = get_status(status_port)
            _, _, p, s = tablet_counts(st)
            suspects = st["raft"].get("slow_disk", {}).get("suspect_nodes", [])
            if (
                caught_up(st)
                and (1 not in suspects)
                and (max(p) - min(p) <= 1)
                and (max(s) - min(s) <= 1)
            ):
                t_rebalanced = round((time.monotonic() - origin) - t_heal, 2)
                break
            time.sleep(0.5)
        st_after = get_status(status_port)

        stop.set()
        for th in threads:
            th.join()

        with lock:
            records_snap = list(records)
            acked_snap = list(acked)

        # Phase 4: verify every acknowledged sample across all series
        missing = 0
        checked = 0
        for wid in range(args.writers):
            w_acked = [(seq, ts_s) for w, seq, ts_s in acked_snap if w == wid]
            if not w_acked:
                continue
            lo_s = min(ts_s for _, ts_s in w_acked)
            hi_s = max(ts_s for _, ts_s in w_acked)
            for s_idx in range(args.series_per_writer):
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
                got = (
                    {int(round(float(t))): float(v) for t, v in res[0]["values"]} if res else {}
                )
                for seq, ts_s in w_acked:
                    checked += 1
                    if got.get(ts_s) != float(seq):
                        missing += 1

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
            "ledger_checked": checked,
            "ledger_missing": missing,
        }
        if args.out is not None:
            args.out.parent.mkdir(parents=True, exist_ok=True)
            args.out.write_text(json.dumps(report, indent=2) + "\n")
        print(json.dumps(report, indent=2))

        assert missing == 0, f"missing {missing} acknowledged samples out of {checked}"
        assert hold.first_violation is None, f"sustained 85ms hold failed: {hold.first_violation}"
        assert hold.max_p == 0 and hold.max_s == 0, (
            f"node 1 received tablets during sustained slow hold: "
            f"p1_max={hold.max_p}, s1_max={hold.max_s}"
        )
        assert hold.max_migrations == hold.migrations, (
            f"migrations_triggered grew during sustained slow hold: "
            f"{hold.migrations} -> {hold.max_migrations}"
        )
        assert hold.suspect_held, "node 1 dropped out of suspect_nodes during sustained hold"
        assert t_rebalanced is not None, (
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

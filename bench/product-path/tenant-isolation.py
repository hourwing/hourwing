#!/usr/bin/env python3
"""W5 multi-tenant and cross-product isolation benchmarks on a 3-node RF=2 cluster.

Subcommands:
  tenfold    G7-7 single-host 10x write isolation (3 balanced Latin-square triplets:
             A-alone, B1, B10) with pre-filled 5m history, exact sum verification,
             and RF=2 WAL watermark checks.
  wide-scan  Heavy concurrent wide scans from noisy tenant/product B while quiet A
             runs alerting queries and writes (3 alternating pairs, cross-tenant or
             same-tenant cross-product via --same-tenant).
  reserved   Storage-side saturation check verifying dedicated capacity for control /
             heartbeat, replication, and WAL writes under heavy scan + write pressure.
  aa         Three-pair baseline-vs-baseline A/A noise-floor measurement.
"""

import argparse
from collections import Counter
import concurrent.futures
import contextlib
import hashlib
import http.client
import json
import math
import multiprocessing
import os
from pathlib import Path
import socket
import statistics
import subprocess
import sys
import tempfile
import threading
import time
from urllib.parse import urlencode

from cluster import NODES, WRITE_HEADERS, http_request, peer_status, poll, require, sha256
from wire import write_payload


ALERT_METRIC = "hourwing_w5_alert_gauge"
ALERT_COUNTER = "hourwing_w5_alert_requests_total"
NOISY_METRIC = "hourwing_w5_noisy_gauge"
SCAN_METRIC = "hourwing_w5_wide_scan_gauge"


def percentile(values, pct):
    if not values:
        return None
    ordered = sorted(values)
    idx = min(len(ordered) - 1, max(0, math.ceil(len(ordered) * pct) - 1))
    return round(ordered[idx], 3)


def summarize_latencies(values_ms):
    if not values_ms:
        return {"count": 0, "p50_ms": None, "p95_ms": None, "p99_ms": None, "max_ms": None}
    return {
        "count": len(values_ms),
        "p50_ms": percentile(values_ms, 0.50),
        "p95_ms": percentile(values_ms, 0.95),
        "p99_ms": percentile(values_ms, 0.99),
        "max_ms": round(max(values_ms), 3),
    }


def balanced_triplets(rounds=3):
    orders = (
        ("alone", "b1", "b10"),
        ("b1", "b10", "alone"),
        ("b10", "alone", "b1"),
    )
    return [orders[i % len(orders)] for i in range(rounds)]


def alternating_pairs(pairs=3):
    return [("alone", "noisy") if i % 2 == 0 else ("noisy", "alone") for i in range(pairs)]


def parse_prom_metrics(text):
    out = {}
    for line in text.splitlines():
        if not line or line.startswith("#"):
            continue
        parts = line.split()
        if len(parts) == 2:
            try:
                out[parts[0]] = float(parts[1])
            except ValueError:
                pass
    return out


def extract_isolation_metrics(node_metrics):
    keys = (
        "hourwing_promql_queued_total",
        "hourwing_promql_prioritized_total",
        "hourwing_promql_tenant_rejections_total",
        "hourwing_primary_write_queue_bytes",
        "hourwing_storage_scheduler_control_executed_total",
        "hourwing_storage_scheduler_replication_executed_total",
        "hourwing_storage_scheduler_read_executed_total",
        "hourwing_storage_scheduler_read_queued_total",
        "hourwing_storage_scheduler_read_fair_grants_total",
        "hourwing_storage_scheduler_read_throttled_total",
        "hourwing_storage_scheduler_maintenance_executed_total",
        "hourwing_storage_scheduler_write_fair_grants_total",
        "hourwing_storage_scheduler_write_tenant_throttled_total",
    )
    agg = {}
    for key in keys:
        total = sum(m.get(key, 0.0) for m in node_metrics.values())
        if total != 0.0 or any(key in m for m in node_metrics.values()):
            agg[key] = round(total, 3)
    for stage in (
        "query",
        "write",
        "primary_queue",
        "primary_group",
        "primary_prepare_wait",
        "primary_resolve",
        "primary_flush",
        "replica_rpc",
        "replica_prepare_wait",
        "replica_flush",
        "commit_flush",
        "wal_gate",
        "wal_prefix_wait",
        "session_write_wait",
        "session_sync_wait",
        "sync_data",
        "sync_all",
    ):
        s = sum(m.get(f'hourwing_operation_seconds_sum{{stage="{stage}"}}', 0.0) for m in node_metrics.values())
        c = sum(m.get(f'hourwing_operation_seconds_count{{stage="{stage}"}}', 0.0) for m in node_metrics.values())
        if c > 0:
            # Keep the unrounded sum. A lifetime mean includes prefill and earlier windows.
            agg[f"stage_{stage}_sum_s"] = s
            agg[f"stage_{stage}_count"] = int(c)
    return agg


def delta_metrics(before, after):
    out = {}
    for key, val in after.items():
        if key.startswith("stage_") and key.endswith("_sum_s"):
            stage = key.removesuffix("_sum_s")
            count_key = f"{stage}_count"
            count = after[count_key] - before.get(count_key, 0)
            elapsed = val - before.get(key, 0.0)
            if count > 0 and elapsed >= 0:
                out[key] = elapsed
                out[f"{stage}_avg_ms"] = round(elapsed * 1000 / count, 3)
        elif key.endswith("_total") or key.endswith("_count"):
            out[key] = round(val - before.get(key, 0.0), 3)
        else:
            out[key] = val
    return out


class W5Cluster:
    def __init__(self, root: Path, binary: str, threads: int, memory_budget_mib: int, tablets: int = 32):
        self.root = root
        self.binary = binary
        self.threads = threads
        self.memory_budget_mib = memory_budget_mib
        self.tablets = tablets
        self.children = {}
        with contextlib.ExitStack() as stack:
            sockets = [stack.enter_context(socket.socket()) for _ in range(6)]
            for sock in sockets:
                sock.bind(("127.0.0.1", 0))
            ports = [sock.getsockname()[1] for sock in sockets]
        self.http_ports = dict(zip(NODES, ports[:3]))
        self.peer_ports = dict(zip(NODES, ports[3:]))
        self.tls = root / "tls"
        self.config = root / "cluster.json"
        root.mkdir(parents=True, exist_ok=True)
        self.config.write_text(
            json.dumps(
                {
                    "cluster": "w5-isolation",
                    "tablets": tablets,
                    "peers": {str(i): f"127.0.0.1:{p}" for i, p in self.peer_ports.items()},
                },
                indent=2,
            )
            + "\n"
        )
        for node in NODES:
            (root / f"data-{node}").mkdir()
        subprocess.run([binary, "cert", "--out", str(self.tls)], check=True, stdout=subprocess.DEVNULL)

    def spawn(self, node: int, bootstrap: bool = True):
        cmd = [
            self.binary,
            "--tablet-cluster-dir",
            str(self.root / f"data-{node}"),
            "--tablet-config",
            str(self.config),
            "--peer-tls-dir",
            str(self.tls / f"node-{node}"),
            "--tablet-node",
            str(node),
            "--listen",
            f"127.0.0.1:{self.http_ports[node]}",
            "--threads",
            str(self.threads),
            "--memory-budget-mib",
            str(self.memory_budget_mib),
        ]
        if bootstrap:
            cmd.append("--tablet-bootstrap")
        log_path = self.root / f"node-{node}.log"
        with log_path.open("ab") as out:
            proc = subprocess.Popen(cmd, stdin=subprocess.DEVNULL, stdout=out, stderr=out)
        self.children[node] = proc

    def status(self, node: int):
        return peer_status(self.tls, node, self.peer_ports[node], timeout=5)

    def wait_ready(self):
        def all_ready():
            states = {}
            for node in NODES:
                proc = self.children[node]
                require(proc.poll() is None, f"node {node} exited with {proc.returncode}")
                st, _ = http_request(self.http_ports[node], "GET", "/-/ready", timeout=3)
                if st != 200:
                    return None
                states[node] = self.status(node)
            raft = [s["raft"] for s in states.values()]
            leaders = {r["leader"] for r in raft}
            if len(leaders) != 1 or not leaders.issubset(NODES):
                return None
            if any((r.get("catalog_version") or 0) < 2 for r in raft):
                return None
            placements = {}
            for node, st in states.items():
                for row in st["storage"]["tablets"]:
                    placements.setdefault(row["tablet"], []).append((node, row))
            if len(placements) != self.tablets:
                return None
            for replicas in placements.values():
                if {r["role"] for _, r in replicas} != {"Primary", "Secondary"} or len(replicas) != 2:
                    return None
            return states

        return poll("3-node RF=2 cluster ready", all_ready, seconds=60)

    def watermarks(self):
        states = {node: self.status(node) for node in NODES}
        out = {}
        for node, st in states.items():
            for row in st["storage"]["tablets"]:
                out[(node, row["tablet"], row["role"])] = (row["committed"], row["durable"])
        return out

    def scrape_metrics(self):
        out = {}
        for node in NODES:
            st, body = http_request(self.http_ports[node], "GET", "/metrics", timeout=10)
            require(st == 200, f"node {node} /metrics returned {st}")
            out[node] = parse_prom_metrics(body.decode("utf-8", errors="replace"))
        return out

    def register_routes(self, routes):
        for route in routes:
            def ready():
                st, body = http_request(self.http_ports[1], "POST", f"/r/{route}/api/v1/write", b"\x00", timeout=5)
                if st == 503:
                    return False
                require(st == 204, f"route registration {route} failed: HTTP {st} {body!r}")
                return True

            poll(f"register route {route}", ready, seconds=30)

    def __enter__(self):
        try:
            for node in NODES:
                self.spawn(node, bootstrap=True)
            self.wait_ready()
        except BaseException:
            self.__exit__(None, None, None)
            raise
        return self

    def __exit__(self, *exc):
        for proc in self.children.values():
            if proc.poll() is None:
                proc.terminate()
        deadline = time.monotonic() + 10
        for proc in self.children.values():
            if proc.poll() is None:
                rem = max(0.1, deadline - time.monotonic())
                try:
                    proc.wait(timeout=rem)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()


def make_series_labels(metric, count, prefix, groups=10):
    return [
        {
            "__name__": metric,
            "service": f"{prefix}-svc-{i % groups}",
            "pod": f"{prefix}-pod-{i:05d}",
            "env": "prod",
        }
        for i in range(count)
    ]


def build_batches(series_labels, batch_size, ts_sec, value):
    batches = []
    for i in range(0, len(series_labels), batch_size):
        chunk = series_labels[i : i + batch_size]
        batches.append(write_payload([(lbl, ts_sec, value) for lbl in chunk]))
    return batches


def post_write(port, route, payload, timeout=10):
    started = time.monotonic_ns()
    status, body = http_request(port, "POST", f"/r/{route}/api/v1/write", payload, timeout=timeout)
    elapsed_ms = (time.monotonic_ns() - started) / 1e6
    return status, elapsed_ms, body


def get_promql_instant(port, route, expr, query_ts, timeout=10):
    path = f"/r/{route}/api/v1/query?" + urlencode({"query": expr, "time": f"{query_ts:.3f}"})
    started = time.monotonic_ns()
    status, body = http_request(port, "GET", path, timeout=timeout)
    elapsed_ms = (time.monotonic_ns() - started) / 1e6
    return status, elapsed_ms, body


def get_promql_range(port, route, expr, start_ts, end_ts, step_s, timeout=15):
    path = f"/r/{route}/api/v1/query_range?" + urlencode(
        {
            "query": expr,
            "start": f"{start_ts:.3f}",
            "end": f"{end_ts:.3f}",
            "step": str(step_s),
        }
    )
    started = time.monotonic_ns()
    status, body = http_request(port, "GET", path, timeout=timeout)
    elapsed_ms = (time.monotonic_ns() - started) / 1e6
    return status, elapsed_ms, body


def verify_scalar_sum(body, expected, tol=1e-6):
    parsed = json.loads(body)
    if parsed.get("status") != "success":
        return False, f"query status != success: {parsed}"
    res = parsed.get("data", {}).get("result", [])
    if len(res) != 1:
        return False, f"expected 1 result series, got {len(res)}"
    val = float(res[0]["value"][1])
    if abs(val - expected) > tol:
        return False, f"sum mismatch: got {val}, expected {expected}"
    return True, None


def verify_grouped_rate(body, expected_groups, expected_per_group, rel_tol=0.02):
    parsed = json.loads(body)
    if parsed.get("status") != "success":
        return False, f"query status != success: {parsed}"
    res = parsed.get("data", {}).get("result", [])
    if len(res) != expected_groups:
        return False, f"expected {expected_groups} groups, got {len(res)}"
    for item in res:
        val = float(item["value"][1])
        if abs(val - expected_per_group) > max(1e-6, abs(expected_per_group) * rel_tol):
            return False, f"group {item.get('metric')} rate {val} != expected {expected_per_group}"
    return True, None


def prefill_gauge_history(cluster, route, series_labels, base_ts, slices=6, spacing_s=40, batch_size=500, value=2.0):
    for s in range(slices):
        ts = base_ts - (slices - 1 - s) * spacing_s
        batches = build_batches(series_labels, batch_size, ts, value)
        for idx, payload in enumerate(batches):
            st, _, body = post_write(cluster.http_ports[NODES[idx % 3]], route, payload, timeout=15)
            require(st == 204, f"prefill {route} slice {s} batch {idx} failed: HTTP {st} {body!r}")


def run_tenfold_window(
    cluster,
    route_a,
    route_b,
    labels_a,
    labels_b,
    condition,
    window_s,
    base_ts,
    a_write_rps=10,
    a_batch_size=50,
    a_query_rps=3,
    b1_rps=5,
    b10_rps=50,
    b_batch_size=100,
    b_workers=4,
    query_value=2.0,
):
    """Run one paced window for tenfold isolation (alone, b1, or b10)."""
    a_write_count = int(window_s * a_write_rps)
    a_query_count = int(window_s * a_query_rps)
    b_rps = 0 if condition == "alone" else (b1_rps if condition == "b1" else b10_rps)
    b_write_count = int(window_s * b_rps)

    # Pre-encode payloads outside measurement window so client CPU never biases p99.
    a_payloads = []
    for i in range(a_write_count):
        start = (i * a_batch_size) % len(labels_a)
        chunk = [labels_a[(start + j) % len(labels_a)] for j in range(a_batch_size)]
        a_payloads.append(write_payload([(lbl, base_ts + i // max(1, a_write_rps), query_value) for lbl in chunk]))

    b_payloads = []
    for i in range(b_write_count):
        start = (i * b_batch_size) % len(labels_b)
        chunk = [labels_b[(start + j) % len(labels_b)] for j in range(b_batch_size)]
        b_payloads.append(write_payload([(lbl, base_ts + i // max(1, b_rps), 1.0) for lbl in chunk]))

    start_barrier = threading.Barrier(2 + (b_workers if b_write_count > 0 else 0))
    t0_holder = [0.0]

    a_write_lat = []
    a_write_err = Counter()
    a_query_lat = []
    a_query_err = Counter()
    a_verify_err = []
    b_write_lat = []
    b_write_err = Counter()
    b_lock = threading.Lock()

    def a_writer():
        start_barrier.wait()
        t0 = t0_holder[0]
        for i, payload in enumerate(a_payloads):
            due = t0 + (i + 0.5) / a_write_rps
            wait = due - time.monotonic()
            if wait > 0:
                time.sleep(wait)
            port = cluster.http_ports[NODES[i % 3]]
            st, ms, _ = post_write(port, route_a, payload, timeout=10)
            if st == 204:
                a_write_lat.append(ms)
            else:
                a_write_err[str(st)] += 1

    def a_querier():
        start_barrier.wait()
        t0 = t0_holder[0]
        expected = query_value * len(labels_a)
        for i in range(a_query_count):
            due = t0 + (i + 0.5) / a_query_rps
            wait = due - time.monotonic()
            if wait > 0:
                time.sleep(wait)
            port = cluster.http_ports[NODES[i % 3]]
            st, ms, body = get_promql_instant(port, route_a, f"sum({ALERT_METRIC})", base_ts + window_s + 5, timeout=10)
            if st == 200:
                ok, err = verify_scalar_sum(body, expected)
                if ok:
                    a_query_lat.append(ms)
                else:
                    a_verify_err.append(err)
            else:
                a_query_err[str(st)] += 1

    def b_writer(worker_idx):
        start_barrier.wait()
        t0 = t0_holder[0]
        local_lat = []
        local_err = Counter()
        for i in range(worker_idx, b_write_count, b_workers):
            due = t0 + (i + 0.5) / b_rps
            wait = due - time.monotonic()
            if wait > 0:
                time.sleep(wait)
            port = cluster.http_ports[NODES[(i + 1) % 3]]
            st, ms, _ = post_write(port, route_b, b_payloads[i], timeout=10)
            if st == 204:
                local_lat.append(ms)
            else:
                local_err[str(st)] += 1
        with b_lock:
            b_write_lat.extend(local_lat)
            b_write_err.update(local_err)

    before_metrics = extract_isolation_metrics(cluster.scrape_metrics())
    before_wm = cluster.watermarks()

    def run_all():
        threads = [
            threading.Thread(target=a_writer, daemon=True),
            threading.Thread(target=a_querier, daemon=True),
        ]
        if b_write_count > 0:
            for w in range(b_workers):
                threads.append(threading.Thread(target=b_writer, args=(w,), daemon=True))
        t0_holder[0] = time.monotonic() + 0.05
        for t in threads:
            t.start()
        for t in threads:
            t.join()

    started = time.monotonic()
    run_all()
    elapsed_s = round(time.monotonic() - started, 3)

    after_wm = cluster.watermarks()
    after_metrics = extract_isolation_metrics(cluster.scrape_metrics())
    wm_primary_adv = sum(
        after_wm[k][0] - before_wm[k][0]
        for k in before_wm
        if k[2] == "Primary" and after_wm[k][0] > before_wm[k][0]
    )
    wm_secondary_adv = sum(
        after_wm[k][1] - before_wm[k][1]
        for k in before_wm
        if k[2] == "Secondary" and after_wm[k][1] > before_wm[k][1]
    )
    b_confirmed_samples = len(b_write_lat) * b_batch_size
    return {
        "condition": condition,
        "elapsed_s": elapsed_s,
        "a_write": summarize_latencies(a_write_lat),
        "a_write_errors": dict(a_write_err),
        "a_query": summarize_latencies(a_query_lat),
        "a_query_errors": dict(a_query_err),
        "a_verify_errors": a_verify_err[:5],
        "b_write": summarize_latencies(b_write_lat),
        "b_write_errors": dict(b_write_err),
        "b_confirmed_samples": b_confirmed_samples,
        "b_confirmed_sps": round(b_confirmed_samples / max(0.001, elapsed_s), 1),
        "wal_primary_committed_advances": wm_primary_adv,
        "wal_secondary_durable_advances": wm_secondary_adv,
        "metrics_delta": delta_metrics(before_metrics, after_metrics),
    }


def cmd_tenfold(args):
    route_a = "acme:alerts" if args.same_tenant else args.route_a
    route_b = "acme:batch" if args.same_tenant else args.route_b
    labels_a = make_series_labels(ALERT_METRIC, args.series_a, "a", groups=10)
    labels_b = make_series_labels(NOISY_METRIC, args.series_b, "b", groups=20)
    base_ts = int(time.time()) - 600

    with tempfile.TemporaryDirectory(prefix="hw-w5-tenfold-") as td:
        with W5Cluster(Path(td) / "cluster", args.binary, args.threads, args.memory_budget_mib) as cluster:
            cluster.register_routes([route_a, route_b])
            prefill_gauge_history(cluster, route_a, labels_a, base_ts, slices=6, spacing_s=40, batch_size=500, value=2.0)
            prefill_gauge_history(cluster, route_b, labels_b, base_ts, slices=6, spacing_s=40, batch_size=1000, value=1.0)
            # Warmup query + write so caches and TLS connections are primed before W1.
            st, _, body = get_promql_instant(cluster.http_ports[1], route_a, f"sum({ALERT_METRIC})", base_ts + 5)
            require(st == 200, f"warmup query failed: HTTP {st}")
            ok, err = verify_scalar_sum(body, 2.0 * len(labels_a))
            require(ok, f"warmup verify failed: {err}")

            windows = []
            ts_cursor = base_ts + 10
            for t_idx, triplet in enumerate(balanced_triplets(args.triplets), start=1):
                for cond in triplet:
                    row = run_tenfold_window(
                        cluster,
                        route_a,
                        route_b,
                        labels_a,
                        labels_b,
                        cond,
                        args.window_seconds,
                        ts_cursor,
                        a_write_rps=args.a_write_rps,
                        a_batch_size=args.a_batch_size,
                        a_query_rps=args.a_query_rps,
                        b1_rps=args.b1_rps,
                        b10_rps=args.b10_rps,
                        b_batch_size=args.b_batch_size,
                        b_workers=args.b_workers,
                    )
                    row["triplet"] = t_idx
                    windows.append(row)
                    ts_cursor += args.window_seconds + 2
                    time.sleep(1.0)

    def med_p99(cond, field):
        vals = [w[field]["p99_ms"] for w in windows if w["condition"] == cond and w[field]["p99_ms"] is not None]
        return round(statistics.median(vals), 3) if vals else None

    def med_p50(cond, field):
        vals = [w[field]["p50_ms"] for w in windows if w["condition"] == cond and w[field]["p50_ms"] is not None]
        return round(statistics.median(vals), 3) if vals else None

    aw_alone, aw_b1, aw_b10 = med_p99("alone", "a_write"), med_p99("b1", "a_write"), med_p99("b10", "a_write")
    aq_alone, aq_b1, aq_b10 = med_p99("alone", "a_query"), med_p99("b1", "a_query"), med_p99("b10", "a_query")
    aw_ratio = round(aw_b10 / aw_alone, 4) if aw_alone and aw_b10 else None
    aq_ratio = round(aq_b10 / aq_alone, 4) if aq_alone and aq_b10 else None
    b1_med_sps = statistics.median(w["b_confirmed_sps"] for w in windows if w["condition"] == "b1")
    b10_med_sps = statistics.median(w["b_confirmed_sps"] for w in windows if w["condition"] == "b10")
    total_errors = sum(
        sum(w["a_write_errors"].values())
        + sum(w["a_query_errors"].values())
        + len(w["a_verify_errors"])
        + sum(w["b_write_errors"].values())
        for w in windows
    )
    rf2_ok = all(w["wal_secondary_durable_advances"] >= w["wal_primary_committed_advances"] for w in windows)
    passed = (
        total_errors == 0
        and rf2_ok
        and aw_ratio is not None
        and aq_ratio is not None
        and aw_ratio <= 1.10
        and aq_ratio <= 1.10
        and (b10_med_sps / max(1.0, b1_med_sps)) >= 9.0
    )
    return {
        "subcommand": "tenfold",
        "binary_sha256": sha256(Path(args.binary)),
        "route_a": route_a,
        "route_b": route_b,
        "same_tenant": args.same_tenant,
        "series_a": args.series_a,
        "series_b": args.series_b,
        "memory_budget_mib": args.memory_budget_mib,
        "threads": args.threads,
        "window_seconds": args.window_seconds,
        "triplets": args.triplets,
        "a_write_p99_ms": {"alone": aw_alone, "b1": aw_b1, "b10": aw_b10},
        "a_write_p50_ms": {"alone": med_p50("alone", "a_write"), "b1": med_p50("b1", "a_write"), "b10": med_p50("b10", "a_write")},
        "a_write_b10_ratio": aw_ratio,
        "a_query_p99_ms": {"alone": aq_alone, "b1": aq_b1, "b10": aq_b10},
        "a_query_p50_ms": {"alone": med_p50("alone", "a_query"), "b1": med_p50("b1", "a_query"), "b10": med_p50("b10", "a_query")},
        "a_query_b10_ratio": aq_ratio,
        "b_scale_ratio": round(b10_med_sps / max(1.0, b1_med_sps), 3),
        "total_errors": total_errors,
        "rf2_watermarks_ok": rf2_ok,
        "g7_7_limit": 1.10,
        "passed": passed,
        "windows": windows,
    }


def _run_noisy_scan_process(ports, route_b, scan_expr, start_ts, end_ts, step_s, workers, stop_evt, result_q):
    """Run noisy wide-scan traffic in an isolated child process so large JSON
    responses never cause Python GIL/GC stalls in Tenant A's measurement loop."""
    lat = []
    statuses = Counter()
    lock = threading.Lock()

    def worker(idx):
        local_lat = []
        local_st = Counter()
        cursor = idx
        while not stop_evt.is_set():
            port = ports[cursor % len(ports)]
            cursor += 1
            try:
                st, ms, _ = get_promql_range(port, route_b, scan_expr, start_ts, end_ts, step_s, timeout=15)
                local_st[str(st)] += 1
                if st == 200:
                    local_lat.append(ms)
            except Exception:
                local_st["err"] += 1
        with lock:
            lat.extend(local_lat)
            statuses.update(local_st)

    threads = [threading.Thread(target=worker, args=(w,), daemon=True) for w in range(workers)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=20)
    result_q.put((lat, dict(statuses)))


def cmd_wide_scan(args):
    route_a = "acme:alerts" if args.same_tenant else args.route_a
    route_b = "acme:scans" if args.same_tenant else args.route_b
    a_groups = 10
    labels_a = make_series_labels(ALERT_COUNTER, args.series_a, "alert", groups=a_groups)
    labels_b = make_series_labels(SCAN_METRIC, args.series_b, "scan", groups=20)
    base_ts = int(time.time()) - 900

    with tempfile.TemporaryDirectory(prefix="hw-w5-widescan-") as td:
        with W5Cluster(Path(td) / "cluster", args.binary, args.threads, args.memory_budget_mib) as cluster:
            cluster.register_routes([route_a, route_b])
            # Pre-fill A with a clean linear counter (rate = +1.0/sec per series over 10m).
            slices = 10
            spacing_s = 60
            for s in range(slices):
                ts = base_ts + s * spacing_s
                counter_val = float((s + 1) * spacing_s)
                for idx, payload in enumerate(build_batches(labels_a, 250, ts, counter_val)):
                    st, _, body = post_write(cluster.http_ports[NODES[idx % 3]], route_a, payload, timeout=15)
                    require(st == 204, f"prefill A slice {s} failed: HTTP {st} {body!r}")
                for idx, payload in enumerate(build_batches(labels_b, 1000, ts, float(s + 1))):
                    st, _, body = post_write(cluster.http_ports[NODES[idx % 3]], route_b, payload, timeout=15)
                    require(st == 204, f"prefill B slice {s} failed: HTTP {st} {body!r}")

            end_ts = base_ts + (slices - 1) * spacing_s
            alert_expr = f"sum by (service) (rate({ALERT_COUNTER}[5m]))"
            expected_per_group = float(args.series_a // a_groups) * 1.0
            # Wide raw scan over all B series and 10m range (forces heavy storage read & decode).
            scan_expr = f"sum by (pod) (avg_over_time({SCAN_METRIC}[10m]))"

            st, _, body = get_promql_instant(cluster.http_ports[1], route_a, alert_expr, end_ts)
            require(st == 200, f"warmup alert query failed: HTTP {st} {body!r}")
            ok, err = verify_grouped_rate(body, a_groups, expected_per_group)
            require(ok, f"warmup alert verify failed: {err}")

            st, _, body = get_promql_range(cluster.http_ports[2], route_b, scan_expr, base_ts + 120, end_ts, 60)
            require(st == 200, f"warmup B wide scan failed: HTTP {st} {body[:200]!r}")

            windows = []
            ts_cursor = end_ts + 5
            for p_idx, pair in enumerate(alternating_pairs(args.pairs), start=1):
                for cond in pair:
                    stop = threading.Event()
                    a_write_lat, a_query_lat, ctrl_lat = [], [], []
                    a_write_err, a_query_err, b_scan_status = Counter(), Counter(), Counter()
                    a_verify_err = []
                    b_scan_lat = []
                    b_lock = threading.Lock()
                    a_write_count = int(args.window_seconds * args.a_write_rps)
                    a_query_count = int(args.window_seconds * args.a_query_rps)

                    a_payloads = []
                    for i in range(a_write_count):
                        start = (i * 50) % len(labels_a)
                        chunk = [labels_a[(start + j) % len(labels_a)] for j in range(50)]
                        # Keep counter monotonic (+1.0 per second) at ts_cursor + offset.
                        step_ts = ts_cursor + i // max(1, args.a_write_rps)
                        val = float((slices * spacing_s) + (step_ts - end_ts))
                        a_payloads.append(write_payload([(lbl, step_ts, val) for lbl in chunk]))

                    before_metrics = extract_isolation_metrics(cluster.scrape_metrics())
                    t0 = time.monotonic() + 0.05

                    def a_writer():
                        for i, payload in enumerate(a_payloads):
                            due = t0 + (i + 0.5) / args.a_write_rps
                            wait = due - time.monotonic()
                            if wait > 0:
                                time.sleep(wait)
                            # Always send A via Node 1 when testing separate-gateway storage isolation,
                            # or round-robin across nodes when --shared-gateway is set.
                            port = cluster.http_ports[NODES[i % 3] if args.shared_gateway else 1]
                            st, ms, _ = post_write(port, route_a, payload, timeout=10)
                            if st == 204:
                                a_write_lat.append(ms)
                            else:
                                a_write_err[str(st)] += 1

                    def a_querier():
                        for i in range(a_query_count):
                            due = t0 + (i + 0.5) / args.a_query_rps
                            wait = due - time.monotonic()
                            if wait > 0:
                                time.sleep(wait)
                            port = cluster.http_ports[NODES[i % 3] if args.shared_gateway else 1]
                            st, ms, body = get_promql_instant(port, route_a, alert_expr, end_ts, timeout=10)
                            if st == 200:
                                ok, err = verify_grouped_rate(body, a_groups, expected_per_group)
                                if ok:
                                    a_query_lat.append(ms)
                                else:
                                    a_verify_err.append(err)
                            else:
                                a_query_err[str(st)] += 1

                    def ctrl_prober():
                        while not stop.is_set():
                            started_ns = time.monotonic_ns()
                            try:
                                st_obj = cluster.status(1)
                                require(st_obj["raft"]["leader"] in NODES, "missing Raft leader")
                                ctrl_lat.append((time.monotonic_ns() - started_ns) / 1e6)
                            except Exception as exc:
                                a_verify_err.append(f"control probe: {exc}")
                            stop.wait(0.25)

                    mp_ctx = multiprocessing.get_context("spawn")
                    scan_stop = None
                    scan_proc = None
                    scan_q = None
                    if cond == "noisy":
                        ports = [cluster.http_ports[n] for n in ((1, 2, 3) if args.shared_gateway else (2, 3))]
                        scan_stop = mp_ctx.Event()
                        scan_q = mp_ctx.Queue()
                        scan_proc = mp_ctx.Process(
                            target=_run_noisy_scan_process,
                            args=(
                                ports,
                                route_b,
                                scan_expr,
                                base_ts + 120,
                                end_ts,
                                60,
                                args.b_scan_workers,
                                scan_stop,
                                scan_q,
                            ),
                            daemon=True,
                        )
                        scan_proc.start()
                        # Let B saturate storage read lanes before A's timed window starts.
                        time.sleep(0.5)
                        t0 = time.monotonic() + 0.05

                    t_ctrl = threading.Thread(target=ctrl_prober, daemon=True)
                    t_ctrl.start()
                    tw = threading.Thread(target=a_writer, daemon=True)
                    tq = threading.Thread(target=a_querier, daemon=True)
                    tw.start()
                    tq.start()
                    tw.join()
                    tq.join()
                    stop.set()
                    if scan_stop is not None:
                        scan_stop.set()
                    t_ctrl.join(timeout=5)
                    if scan_proc is not None:
                        scan_proc.join(timeout=20)
                        if not scan_q.empty():
                            b_scan_lat, b_st_dict = scan_q.get_nowait()
                            b_scan_status.update(b_st_dict)

                    after_metrics = extract_isolation_metrics(cluster.scrape_metrics())
                    windows.append(
                        {
                            "pair": p_idx,
                            "condition": cond,
                            "a_write": summarize_latencies(a_write_lat),
                            "a_write_errors": dict(a_write_err),
                            "a_query": summarize_latencies(a_query_lat),
                            "a_query_errors": dict(a_query_err),
                            "a_verify_errors": a_verify_err[:5],
                            "control_status": summarize_latencies(ctrl_lat),
                            "b_scan": summarize_latencies(b_scan_lat),
                            "b_scan_status": dict(b_scan_status),
                            "metrics_delta": delta_metrics(before_metrics, after_metrics),
                        }
                    )
                    ts_cursor += args.window_seconds + 2
                    time.sleep(1.0)

    def med_p99(cond, field):
        vals = [w[field]["p99_ms"] for w in windows if w["condition"] == cond and w[field]["p99_ms"] is not None]
        return round(statistics.median(vals), 3) if vals else None

    def med_p50(cond, field):
        vals = [w[field]["p50_ms"] for w in windows if w["condition"] == cond and w[field]["p50_ms"] is not None]
        return round(statistics.median(vals), 3) if vals else None

    aw_alone, aw_noisy = med_p99("alone", "a_write"), med_p99("noisy", "a_write")
    aq_alone, aq_noisy = med_p99("alone", "a_query"), med_p99("noisy", "a_query")
    aw_ratio = round(aw_noisy / aw_alone, 4) if aw_alone and aw_noisy else None
    aq_ratio = round(aq_noisy / aq_alone, 4) if aq_alone and aq_noisy else None
    b_scans_ok = sum(w["b_scan"]["count"] for w in windows if w["condition"] == "noisy")
    a_errors = sum(
        sum(w["a_write_errors"].values()) + sum(w["a_query_errors"].values()) + len(w["a_verify_errors"])
        for w in windows
    )
    ctrl_p99 = med_p99("noisy", "control_status")
    passed = (
        a_errors == 0
        and b_scans_ok >= args.pairs * 3
        and aw_ratio is not None
        and aq_ratio is not None
        and aw_ratio <= 1.10
        and aq_ratio <= 1.10
    )
    return {
        "subcommand": "wide-scan",
        "binary_sha256": sha256(Path(args.binary)),
        "route_a": route_a,
        "route_b": route_b,
        "same_tenant": args.same_tenant,
        "shared_gateway": args.shared_gateway,
        "series_a": args.series_a,
        "series_b": args.series_b,
        "memory_budget_mib": args.memory_budget_mib,
        "threads": args.threads,
        "window_seconds": args.window_seconds,
        "pairs": args.pairs,
        "b_scan_workers": args.b_scan_workers,
        "a_write_p99_ms": {"alone": aw_alone, "noisy": aw_noisy},
        "a_write_p50_ms": {"alone": med_p50("alone", "a_write"), "noisy": med_p50("noisy", "a_write")},
        "a_write_ratio": aw_ratio,
        "a_query_p99_ms": {"alone": aq_alone, "noisy": aq_noisy},
        "a_query_p50_ms": {"alone": med_p50("alone", "a_query"), "noisy": med_p50("noisy", "a_query")},
        "a_query_ratio": aq_ratio,
        "b_scans_completed": b_scans_ok,
        "control_status_p99_ms": ctrl_p99,
        "a_errors": a_errors,
        "g7_7_limit": 1.10,
        "passed": passed,
        "windows": windows,
    }


def cmd_reserved(args):
    """Saturate storage read lanes with heavy wide scans while verifying reserved
    capacity for control/heartbeat, RF=2 replication, and WAL writes."""
    route_a = args.route_a
    route_b = args.route_b
    labels_a = make_series_labels(ALERT_METRIC, args.series_a, "res_a", groups=10)
    labels_b = make_series_labels(SCAN_METRIC, args.series_b, "res_b", groups=20)
    base_ts = int(time.time()) - 900

    with tempfile.TemporaryDirectory(prefix="hw-w5-reserved-") as td:
        with W5Cluster(Path(td) / "cluster", args.binary, args.threads, args.memory_budget_mib) as cluster:
            cluster.register_routes([route_a, route_b])
            slices = 8
            spacing_s = 60
            for s in range(slices):
                ts = base_ts + s * spacing_s
                for idx, payload in enumerate(build_batches(labels_a, 250, ts, 2.0)):
                    st, _, body = post_write(cluster.http_ports[NODES[idx % 3]], route_a, payload, timeout=15)
                    require(st == 204, f"prefill A failed: HTTP {st} {body!r}")
                for idx, payload in enumerate(build_batches(labels_b, 1000, ts, float(s + 1))):
                    st, _, body = post_write(cluster.http_ports[NODES[idx % 3]], route_b, payload, timeout=15)
                    require(st == 204, f"prefill B failed: HTTP {st} {body!r}")

            end_ts = base_ts + (slices - 1) * spacing_s
            scan_expr = f"sum by (pod) (avg_over_time({SCAN_METRIC}[10m]))"
            mp_ctx = multiprocessing.get_context("spawn")
            scan_stop = mp_ctx.Event()
            scan_q = mp_ctx.Queue()
            ports = [cluster.http_ports[n] for n in NODES]
            scan_proc = mp_ctx.Process(
                target=_run_noisy_scan_process,
                args=(ports, route_b, scan_expr, base_ts + 120, end_ts, 60, args.b_scan_workers, scan_stop, scan_q),
                daemon=True,
            )

            before_raw = cluster.scrape_metrics()
            before_m = extract_isolation_metrics(before_raw)
            before_wm = cluster.watermarks()
            scan_proc.start()
            time.sleep(0.5)

            ctrl_lat = []
            ctrl_err = 0
            write_lat = []
            write_err = Counter()
            stop = threading.Event()
            t0 = time.monotonic()

            def ctrl_loop():
                nonlocal ctrl_err
                idx = 0
                while not stop.is_set():
                    node = NODES[idx % 3]
                    idx += 1
                    started_ns = time.monotonic_ns()
                    try:
                        st_obj = cluster.status(node)
                        require(st_obj["raft"]["leader"] in NODES, "missing Raft leader")
                        ctrl_lat.append((time.monotonic_ns() - started_ns) / 1e6)
                    except Exception:
                        ctrl_err += 1
                    stop.wait(0.1)

            t_ctrl = threading.Thread(target=ctrl_loop, daemon=True)
            t_ctrl.start()
            write_count = int(args.window_seconds * 10)
            for i in range(write_count):
                due = t0 + (i + 0.5) / 10.0
                wait = due - time.monotonic()
                if wait > 0:
                    time.sleep(wait)
                chunk = [labels_a[(i * 50 + j) % len(labels_a)] for j in range(50)]
                payload = write_payload([(lbl, end_ts + 10 + i // 10, 2.0) for lbl in chunk])
                st, ms, _ = post_write(cluster.http_ports[NODES[i % 3]], route_a, payload, timeout=10)
                if st == 204:
                    write_lat.append(ms)
                else:
                    write_err[str(st)] += 1

            stop.set()
            scan_stop.set()
            t_ctrl.join(timeout=5)
            scan_proc.join(timeout=20)
            b_scan_lat, b_st = scan_q.get_nowait() if not scan_q.empty() else ([], {})
            after_raw = cluster.scrape_metrics()
            after_m = extract_isolation_metrics(after_raw)
            after_wm = cluster.watermarks()

    delta = delta_metrics(before_m, after_m)
    reserved_gauges = {
        k: round(min(m.get(k, 0.0) for m in after_raw.values()), 3)
        for k in (
            "hourwing_storage_scheduler_control_reserved_workers",
            "hourwing_storage_scheduler_replication_reserved_workers",
            "hourwing_storage_scheduler_wal_decode_reserved_workers",
            "hourwing_storage_scheduler_read_capacity",
            "hourwing_storage_scheduler_maintenance_reserved_workers",
        )
    }
    prim_adv = sum(
        after_wm[k][0] - before_wm[k][0]
        for k in before_wm
        if k[2] == "Primary" and after_wm[k][0] > before_wm[k][0]
    )
    sec_adv = sum(
        after_wm[k][1] - before_wm[k][1]
        for k in before_wm
        if k[2] == "Secondary" and after_wm[k][1] > before_wm[k][1]
    )
    ctrl_summary = summarize_latencies(ctrl_lat)
    write_summary = summarize_latencies(write_lat)
    passed = (
        ctrl_err == 0
        and sum(write_err.values()) == 0
        and len(b_scan_lat) >= 10
        and sec_adv >= prim_adv > 0
        and reserved_gauges["hourwing_storage_scheduler_control_reserved_workers"] >= 2
        and reserved_gauges["hourwing_storage_scheduler_replication_reserved_workers"] >= 4
        and reserved_gauges["hourwing_storage_scheduler_wal_decode_reserved_workers"] >= 2
        and delta.get("hourwing_storage_scheduler_control_executed_total", 0) > 0
        and delta.get("hourwing_storage_scheduler_replication_executed_total", 0) > 0
        and delta.get("hourwing_storage_scheduler_read_executed_total", 0) > 0
        and (ctrl_summary["p99_ms"] or 9999.0) < 100.0
    )
    return {
        "subcommand": "reserved",
        "binary_sha256": sha256(Path(args.binary)),
        "window_seconds": args.window_seconds,
        "b_scan_workers": args.b_scan_workers,
        "control_status": ctrl_summary,
        "control_errors": ctrl_err,
        "wal_rf2_write": write_summary,
        "wal_rf2_write_errors": dict(write_err),
        "wal_primary_committed_advances": prim_adv,
        "wal_secondary_durable_advances": sec_adv,
        "b_scans_completed": len(b_scan_lat),
        "b_scan_status": b_st,
        "reserved_gauges_min_per_node": reserved_gauges,
        "metrics_delta": delta,
        "passed": passed,
    }


def cmd_aa(args):
    """Run 3 baseline-vs-baseline A-alone pairs to measure single-host A/A noise floor."""
    labels_a = make_series_labels(ALERT_METRIC, args.series_a, "aa", groups=10)
    labels_b = make_series_labels(NOISY_METRIC, 100, "unused", groups=10)
    base_ts = int(time.time()) - 600

    with tempfile.TemporaryDirectory(prefix="hw-w5-aa-") as td:
        with W5Cluster(Path(td) / "cluster", args.binary, args.threads, args.memory_budget_mib) as cluster:
            cluster.register_routes([args.route_a, args.route_b])
            prefill_gauge_history(cluster, args.route_a, labels_a, base_ts, slices=6, spacing_s=40, batch_size=500, value=2.0)
            windows = []
            ts_cursor = base_ts + 10
            for idx in range(args.pairs * 2):
                row = run_tenfold_window(
                    cluster,
                    args.route_a,
                    args.route_b,
                    labels_a,
                    labels_b,
                    "alone",
                    args.window_seconds,
                    ts_cursor,
                    a_write_rps=args.a_write_rps,
                    a_batch_size=args.a_batch_size,
                    a_query_rps=args.a_query_rps,
                )
                row["arm"] = idx + 1
                windows.append(row)
                ts_cursor += args.window_seconds + 2
                time.sleep(0.5)

    w_p99s = [w["a_write"]["p99_ms"] for w in windows]
    q_p99s = [w["a_query"]["p99_ms"] for w in windows]
    w_spread = round((max(w_p99s) - min(w_p99s)) / statistics.median(w_p99s) * 100.0, 2)
    q_spread = round((max(q_p99s) - min(q_p99s)) / statistics.median(q_p99s) * 100.0, 2)
    return {
        "subcommand": "aa",
        "binary_sha256": sha256(Path(args.binary)),
        "windows": len(windows),
        "a_write_p99_ms": w_p99s,
        "a_write_median_ms": round(statistics.median(w_p99s), 3),
        "a_write_aa_spread_pct": w_spread,
        "a_query_p99_ms": q_p99s,
        "a_query_median_ms": round(statistics.median(q_p99s), 3),
        "a_query_aa_spread_pct": q_spread,
        "details": windows,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", help="Path to hourwing release binary")
    sub = parser.add_subparsers(dest="cmd", required=True)

    def add_common(p):
        p.add_argument("--route-a", default="alpha:alerts")
        p.add_argument("--route-b", default="beta:batch")
        p.add_argument("--same-tenant", action="store_true")
        p.add_argument("--threads", type=int, default=4)
        p.add_argument("--memory-budget-mib", type=int, default=1024)
        p.add_argument("--window-seconds", type=int, default=15)
        p.add_argument("--out", type=Path, default=None)

    p_tf = sub.add_parser("tenfold")
    add_common(p_tf)
    p_tf.add_argument("--series-a", type=int, default=2000)
    p_tf.add_argument("--series-b", type=int, default=10000)
    p_tf.add_argument("--triplets", type=int, default=3)
    p_tf.add_argument("--a-write-rps", type=int, default=10)
    p_tf.add_argument("--a-batch-size", type=int, default=50)
    p_tf.add_argument("--a-query-rps", type=int, default=3)
    p_tf.add_argument("--b1-rps", type=int, default=5)
    p_tf.add_argument("--b10-rps", type=int, default=50)
    p_tf.add_argument("--b-batch-size", type=int, default=100)
    p_tf.add_argument("--b-workers", type=int, default=8)

    p_ws = sub.add_parser("wide-scan")
    add_common(p_ws)
    p_ws.add_argument("--series-a", type=int, default=500)
    p_ws.add_argument("--series-b", type=int, default=10000)
    p_ws.add_argument("--pairs", type=int, default=3)
    p_ws.add_argument("--a-write-rps", type=int, default=10)
    p_ws.add_argument("--a-query-rps", type=int, default=10)
    p_ws.add_argument("--b-scan-workers", type=int, default=6)
    p_ws.add_argument("--shared-gateway", action="store_true")

    p_res = sub.add_parser("reserved")
    add_common(p_res)
    p_res.add_argument("--series-a", type=int, default=500)
    p_res.add_argument("--series-b", type=int, default=10000)
    p_res.add_argument("--b-scan-workers", type=int, default=12)

    p_aa = sub.add_parser("aa")
    add_common(p_aa)
    p_aa.add_argument("--series-a", type=int, default=2000)
    p_aa.add_argument("--pairs", type=int, default=3)
    p_aa.add_argument("--a-write-rps", type=int, default=10)
    p_aa.add_argument("--a-batch-size", type=int, default=50)
    p_aa.add_argument("--a-query-rps", type=int, default=3)

    args = parser.parse_args()
    handlers = {
        "tenfold": cmd_tenfold,
        "wide-scan": cmd_wide_scan,
        "reserved": cmd_reserved,
        "aa": cmd_aa,
    }
    result = handlers[args.cmd](args)
    if args.out is not None:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(json.dumps(result, indent=2, allow_nan=False) + "\n")
    summary = {k: v for k, v in result.items() if k not in ("windows", "details")}
    print(json.dumps(summary, indent=2))
    if "passed" in result and not result["passed"]:
        sys.exit(1)


if __name__ == "__main__":
    main()

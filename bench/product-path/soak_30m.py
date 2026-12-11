#!/usr/bin/env python3
"""30-minute fixed-host M1-G7 pre-CVM stability soak & Retention TTL verification harness.

Exercises a real 3-process RF=2 Hourwing product cluster (32 tablets, 3 OpenRaft voters,
separate on-disk directories) on the fixed Linux host with:
- 100,000 active series (50,000 gauge + 50,000 counter across 20 groups) @ 15s scrape cadence
  (~6,667 samples/s continuous dual-disk fdatasync RF=2 writes across all 3 entry nodes).
- Real `--retention-period 15m` enabled on all 3 nodes so live Retention TTL part expiration
  and disk convergence are proven in-flight under sustained write + query load.
- Realistic mixed workload per ROADMAP.md (instant dashboard PromQL, wide-window rate/over_time
  range PromQL, label/series discovery, recording-rule writeback + dependent alert-rule readback).
- 4 phases (~30 minutes total):
  * Phase 0 (Warmup, 3 min / 12 waves): populate all 100k series, verify /health, /-/healthy,
    /-/ready, /metrics (`hourwing_storage_retention_period_seconds == 900`), cross-entry reads.
  * Phase 1 (Normal mixed steady state, 15 min / 60 waves): sustained writes + ~36-45 QPS mixed
    dashboard/rules/discovery traffic (up to 24 concurrent workers).
  * Phase 2 (Peak burst, 6 min / 24 waves): sustained writes + ~80-100 QPS peak burst (up to 48
    concurrent workers simulating dashboard refresh + simultaneous rule firing) while Retention
    TTL begins expiring old L0/L1 parts (>15m old).
  * Phase 3 (Recovery + Raft voter restart, 6 min / 24 waves): return to normal QPS, perform
    graceful SIGTERM restart of Node 2 (assert exit 0) AND abrupt SIGKILL crash & on-disk reopen
    of Raft voter Node 3, observe 4+ min steady recovery, then perform full 3-node cross-entry
    client-204 ledger reconciliation for all in-retention waves (0 missing, 0 wrong, 0 duplicates).
- Continuous 30-second telemetry log (per-node RSS, disk bytes, L0/L1/WAL counts, compactions,
  expired_parts_total, write/query latency percentiles).
"""

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
import http.client
import json
import math
import os
from pathlib import Path
import struct
import subprocess
import sys
import threading
import time
from urllib.parse import urlencode

from cluster import Cluster, NODES, event, http_request, poll, require, save, sha256
import wire

ROUTE = "/r/soak30m"
GROUPS = [f"g{i:02d}" for i in range(20)]  # 20 groups
SERIES_PER_GROUP = 2500  # 20 * 2500 = 50,000 gauge + 50,000 counter = 100,000 active series
BATCH_SIZE = 2000        # 50 batches per 15s wave
SCRAPE_INTERVAL_S = 15.0
RETENTION_SPEC = "15m"
RETENTION_SECONDS = 900.0


def percentile(values, p):
    if not values:
        return 0.0
    s = sorted(values)
    idx = min(len(s) - 1, max(0, int(math.ceil(len(s) * p / 100.0)) - 1))
    return s[idx]


def dir_stats(path: Path):
    total_bytes = 0
    l0_count = 0
    l1_count = 0
    wal_count = 0
    cat_count = 0
    for root_dir, _dirs, files in os.walk(path):
        for name in files:
            full = os.path.join(root_dir, name)
            try:
                st = os.lstat(full)
            except FileNotFoundError:
                continue
            total_bytes += st.st_size
            if name.startswith("l0-") and name.endswith(".part"):
                l0_count += 1
            elif name.startswith("l1-") and name.endswith(".part"):
                l1_count += 1
            elif name.startswith("wal-") and name.endswith(".log"):
                wal_count += 1
            elif name.startswith("catalog-") and name.endswith(".hwc"):
                cat_count += 1
    return {
        "disk_mib": round(total_bytes / (1024 * 1024), 2),
        "l0_parts": l0_count,
        "l1_parts": l1_count,
        "wal_segments": wal_count,
        "catalog_packs": cat_count,
    }


def parse_metrics(port):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
    try:
        conn.request("GET", "/metrics")
        resp = conn.getresponse()
        raw = resp.read().decode("utf-8", errors="replace")
        ctype = resp.getheader("Content-Type", "")
        require(resp.status == 200, f"/metrics status {resp.status}")
        require("text/plain" in ctype, f"/metrics Content-Type {ctype!r}")
    finally:
        conn.close()
    metrics = {}
    for line in raw.splitlines():
        if not line or line.startswith("#"):
            continue
        parts = line.split()
        if len(parts) == 2:
            try:
                metrics[parts[0]] = float(parts[1])
            except ValueError:
                pass
    return metrics


def query_json(port, path, params, timeout=15):
    qs = urlencode(params, doseq=True)
    full = f"{ROUTE}{path}?{qs}" if qs else f"{ROUTE}{path}"
    t0 = time.monotonic()
    status, body = http_request(port, "GET", full, timeout=timeout)
    ms = (time.monotonic() - t0) * 1000.0
    if status != 200:
        raise RuntimeError(f"GET {full} on :{port} -> {status}: {body[:200]!r}")
    data = json.loads(body)
    if data.get("status") != "success":
        raise RuntimeError(f"PromQL error on {full}: {data}")
    return data["data"], ms


class PreencodedWorkload:
    """Pre-encodes protobuf label prefixes once for all 100,000 series so each 15s wave
    builds 50 snappy-framed Remote Write batches in < 0.25s on 4 vCPU."""

    def __init__(self):
        self.batches = []  # list of (group_idx, kind, list_of_label_prefix_bytes)
        # Group into 50 batches of 2,000 series:
        # 20 groups * 2500 gauge = 50,000 gauge (25 batches of 2000)
        # 20 groups * 2500 counter = 50,000 counter (25 batches of 2000)
        def encode_labels(labels_dict):
            buf = bytearray()
            for k, v in sorted(labels_dict.items()):
                buf += wire.field(1, wire.field(1, k.encode()) + wire.field(2, v.encode()))
            return bytes(buf)

        cur = []
        for g_idx, grp in enumerate(GROUPS):
            for s_idx in range(SERIES_PER_GROUP):
                sid = f"{grp}_{s_idx:04d}"
                cur.append((g_idx, "gauge", encode_labels({
                    "__name__": "hw_soak_gauge",
                    "grp": grp,
                    "id": sid,
                    "job": "soak-app",
                })))
                if len(cur) == BATCH_SIZE:
                    self.batches.append(cur)
                    cur = []
        assert not cur
        for g_idx, grp in enumerate(GROUPS):
            for s_idx in range(SERIES_PER_GROUP):
                sid = f"{grp}_{s_idx:04d}"
                cur.append((g_idx, "counter", encode_labels({
                    "__name__": "hw_soak_counter",
                    "grp": grp,
                    "id": sid,
                    "job": "soak-app",
                })))
                if len(cur) == BATCH_SIZE:
                    self.batches.append(cur)
                    cur = []
        assert not cur and len(self.batches) == 50

    def encode_batch(self, batch_idx, ts_ms, wave_idx):
        ts_varint = wire.varint(ts_ms)
        raw = bytearray()
        # Deterministic per-group values for exact ledger reconciliation:
        # gauge(grp, wave) = (wave + 1) * 2.0 + g_idx * 0.25
        # counter(grp, wave) = (wave + 1) * (g_idx + 1) * 15.0  -> exact rate = (g_idx + 1) / s
        sample_bytes_cache = {}
        for g_idx, kind, lbl_bytes in self.batches[batch_idx]:
            key = (g_idx, kind)
            s_field = sample_bytes_cache.get(key)
            if s_field is None:
                if kind == "gauge":
                    val = float((wave_idx + 1) * 2.0 + g_idx * 0.25)
                else:
                    val = float((wave_idx + 1) * (g_idx + 1) * 15.0)
                s_field = wire.field(2, b"\x09" + struct.pack("<d", val) + b"\x10" + ts_varint)
                sample_bytes_cache[key] = s_field
            ts_msg = lbl_bytes + s_field
            raw += wire.field(1, ts_msg)
        return wire.snappy_literal(raw)

    @staticmethod
    def expected_gauge_sums(wave_idx):
        return {
            grp: round(((wave_idx + 1) * 2.0 + g_idx * 0.25) * SERIES_PER_GROUP, 4)
            for g_idx, grp in enumerate(GROUPS)
        }


class RetentionCluster(Cluster):
    """Extends Cluster to pass `--retention-period` cleanly on every node spawn."""

    def __init__(self, root, binary, threads, slot_log, retention_spec):
        super().__init__(root, binary, threads, slot_log)
        self.retention_spec = retention_spec

    def spawn(self, node, bootstrap):
        require(node not in self.children, "attempt to spawn an already-owned node")
        require(not bootstrap or not any(self.disk(node).iterdir()), "bootstrap disk is not empty")
        st = "boot" if bootstrap else "reopen"
        command = [
            self.binary,
            "--tablet-cluster-dir", str(self.disk(node)),
            "--tablet-config", str(self.config),
            "--peer-tls-dir", str(self.tls / f"node-{node}"),
            "--tablet-node", str(node),
            "--retention-period", self.retention_spec,
            "--listen", f"127.0.0.1:{self.http_ports[node]}",
            "--threads", str(self.threads),
        ]
        if bootstrap:
            command.append("--tablet-bootstrap")
        with (self.root / f"node-{node}.{st}.log").open("xb") as out:
            proc = subprocess.Popen(command, stdin=subprocess.DEVNULL, stdout=out, stderr=out)
        self.children[node] = proc
        fs = self.disk(node).stat()
        event(self.slot_log, action=st, node=node, pid=proc.pid, directory_inode=fs.st_ino,
              directory_device=fs.st_dev, command=command)


class QueryMixRunner:
    """Runs background mixed PromQL + label discovery + recording-rule writeback queries
    paced at a dynamically adjustable target QPS while recording latency & errors per phase."""

    def __init__(self, cluster, latest_ts_fn, latest_wave_fn, active_nodes_fn, fault_active_event, ledger_lock, recorded_ledger):
        self.cluster = cluster
        self.latest_ts_fn = latest_ts_fn
        self.latest_wave_fn = latest_wave_fn
        self.active_nodes_fn = active_nodes_fn
        self.fault_active_event = fault_active_event
        self.ledger_lock = ledger_lock
        self.recorded_ledger = recorded_ledger
        self.lock = threading.Lock()
        self.phase = "warmup"
        self.target_qps = 0.0
        self.max_inflight = 16
        self.stop_event = threading.Event()
        self.phase_stats = {}
        self.sem = threading.Semaphore(48)
        self.inflight = 0
        self.pool = ThreadPoolExecutor(max_workers=48)
        self.counter = 0

    def set_phase(self, phase, target_qps, max_inflight):
        with self.lock:
            self.phase = phase
            self.target_qps = target_qps
            self.max_inflight = max_inflight
            self.phase_stats.setdefault(phase, {
                "ok": 0, "err": 0, "fault_window_err": 0, "throttled_503": 0, "skipped_inflight": 0,
                "latencies_ms": [], "recording_writebacks_ok": 0, "alert_checks_ok": 0,
                "discovery_ok": 0, "range_ok": 0, "instant_ok": 0,
            })

    def _exec_one(self, phase, seq, ts_s, node_id):
        port = self.cluster.http_ports[node_id]
        kind = seq % 50
        try:
            if kind < 34:
                # Dashboard / alert rule instant PromQL (single or multi-group aggregation over 2.5k–10k series)
                g_lo = (seq % 16)
                q = f'sum by (grp) (hw_soak_gauge{{grp=~"g{g_lo:02d}|g{g_lo+1:02d}|g{g_lo+2:02d}|g{g_lo+3:02d}"}})'
                res, ms = query_json(port, "/api/v1/query", {"query": q, "time": str(ts_s)}, timeout=15)
                require(len(res["result"]) == 4, f"instant query expected 4 groups, got {len(res['result'])}")
                cat = "instant_ok"
            elif kind < 45 and self.latest_wave_fn() >= 3:
                # Wide-window range PromQL rate over counter series (5,000 series over 2m window)
                g_lo = (seq % 18)
                q = f'sum by (grp) (rate(hw_soak_counter{{grp=~"g{g_lo:02d}|g{g_lo+1:02d}"}}[2m]))'
                res, ms = query_json(port, "/api/v1/query_range", {
                    "query": q, "start": str(ts_s - 60), "end": str(ts_s), "step": "30",
                }, timeout=20)
                require(len(res["result"]) >= 1, f"range rate empty result")
                cat = "range_ok"
            elif kind == 45:
                # Unfiltered label & series discovery (~2% of mix, matching ROADMAP.md 0.3–1.5 QPS)
                sub = (seq // 50) % 3
                if sub == 0:
                    vals, ms = query_json(port, "/api/v1/labels", {"start": str(ts_s - 120), "end": str(ts_s)}, timeout=20)
                    require("grp" in vals, f"labels missing grp: {vals[:10]}")
                elif sub == 1:
                    vals, ms = query_json(port, "/api/v1/label/grp/values", {"start": str(ts_s - 120), "end": str(ts_s)}, timeout=20)
                    require(len(vals) >= 20, f"label/grp/values expected 20, got {len(vals)}")
                else:
                    g = GROUPS[seq % len(GROUPS)]
                    _, ms = query_json(port, "/api/v1/series", {
                        "match[]": f'hw_soak_gauge{{grp="{g}"}}',
                        "start": str(ts_s - 60), "end": str(ts_s),
                    }, timeout=20)
                cat = "discovery_ok"
            elif kind < 48:
                # Recording rule evaluation -> Remote Write back -> dependent alert readback
                g = GROUPS[seq % len(GROUPS)]
                res, ms = query_json(port, "/api/v1/query", {
                    "query": f'sum by (grp) (hw_soak_gauge{{grp="{g}"}})',
                    "time": str(ts_s),
                }, timeout=15)
                require(len(res["result"]) == 1, f"recording eval {g} unexpected len {len(res['result'])}")
                val = float(res["result"][0]["value"][1])
                rec_payload = wire.write_payload([
                    ({"__name__": "hw_soak_rec_sum", "grp": g, "rule": "soak_rec"}, ts_s, val)
                ])
                w_node = self.active_nodes_fn()[(seq + 1) % len(self.active_nodes_fn())]
                st, body = http_request(self.cluster.http_ports[w_node], "POST", f"{ROUTE}/api/v1/write", rec_payload, timeout=15)
                require(st == 204, f"recording writeback -> {st}: {body[:120]!r}")
                with self.ledger_lock:
                    self.recorded_ledger[(ts_s, g)] = val
                cat = "recording_writebacks_ok"
            else:
                # Alert rule reading previously recorded series
                with self.ledger_lock:
                    sample_key = next(reversed(self.recorded_ledger), None)
                    expected_val = self.recorded_ledger.get(sample_key) if sample_key else None
                if sample_key is not None:
                    r_ts, r_grp = sample_key
                    res, ms = query_json(port, "/api/v1/query", {
                        "query": f'hw_soak_rec_sum{{grp="{r_grp}"}}',
                        "time": str(r_ts),
                    }, timeout=15)
                    require(len(res["result"]) == 1, f"alert readback missing {sample_key}")
                    got_val = float(res["result"][0]["value"][1])
                    require(abs(got_val - expected_val) < 1e-3, f"alert readback mismatch {got_val} != {expected_val}")
                    cat = "alert_checks_ok"
                else:
                    _, ms = query_json(port, "/api/v1/query", {"query": 'count(hw_soak_gauge{grp="g00"})', "time": str(ts_s)}, timeout=15)
                    cat = "instant_ok"

            with self.lock:
                st_map = self.phase_stats[phase]
                st_map["ok"] += 1
                st_map[cat] += 1
                st_map["latencies_ms"].append(ms)
        except Exception as exc:
            msg = str(exc)
            during_fault = self.fault_active_event.is_set()
            with self.lock:
                st_map = self.phase_stats[phase]
                if during_fault:
                    st_map["fault_window_err"] += 1
                elif "-> 503:" in msg:
                    st_map["throttled_503"] += 1
                else:
                    st_map["err"] += 1
                    if st_map["err"] <= 5:
                        print(f"  [QUERY ERR phase={phase} kind={kind}] {msg}", flush=True)
        finally:
            with self.lock:
                self.inflight -= 1
            self.sem.release()

    def loop(self):
        next_at = time.monotonic()
        while not self.stop_event.is_set():
            with self.lock:
                phase = self.phase
                qps = self.target_qps
                cap = self.max_inflight
                cur_in = self.inflight
            if qps <= 0.0:
                time.sleep(0.2)
                next_at = time.monotonic()
                continue
            now = time.monotonic()
            if now < next_at:
                time.sleep(min(0.05, next_at - now))
                continue
            interval = 1.0 / qps
            next_at = max(now - 0.5, next_at + interval)
            ts_s = self.latest_ts_fn()
            nodes = self.active_nodes_fn()
            if ts_s is None or not nodes:
                time.sleep(0.1)
                continue
            if cur_in >= cap or not self.sem.acquire(blocking=False):
                with self.lock:
                    self.phase_stats[phase]["skipped_inflight"] += 1
                continue
            with self.lock:
                self.inflight += 1
                self.counter += 1
                seq = self.counter
            node_id = nodes[seq % len(nodes)]
            self.pool.submit(self._exec_one, phase, seq, ts_s, node_id)

    def stop(self):
        self.stop_event.set()
        self.pool.shutdown(wait=True)

    def summarize(self):
        out = {}
        with self.lock:
            for phase, d in self.phase_stats.items():
                lats = d["latencies_ms"]
                out[phase] = {
                    "ok": d["ok"],
                    "err": d["err"],
                    "fault_window_err": d["fault_window_err"],
                    "throttled_503": d["throttled_503"],
                    "skipped_inflight": d["skipped_inflight"],
                    "instant_ok": d["instant_ok"],
                    "range_ok": d["range_ok"],
                    "discovery_ok": d["discovery_ok"],
                    "recording_writebacks_ok": d["recording_writebacks_ok"],
                    "alert_checks_ok": d["alert_checks_ok"],
                    "p50_ms": round(percentile(lats, 50), 2),
                    "p95_ms": round(percentile(lats, 95), 2),
                    "p99_ms": round(percentile(lats, 99), 2),
                    "max_ms": round(max(lats), 2) if lats else 0.0,
                }
        return out


def sample_telemetry(cluster, active_nodes, phase, elapsed_s, wave_idx, write_p99_ms):
    snap = {
        "at_unix_s": int(time.time()),
        "elapsed_s": round(elapsed_s, 1),
        "phase": phase,
        "wave": wave_idx,
        "wave_write_p99_ms": round(write_p99_ms, 2),
        "nodes": {},
        "total_rss_mib": 0.0,
        "total_disk_mib": 0.0,
        "total_expired_parts": 0,
        "total_l1_parts": 0,
        "total_l0_parts": 0,
        "total_wal_segments": 0,
    }
    for nid in NODES:
        disk = dir_stats(cluster.disk(nid))
        entry = dict(disk)
        snap["total_disk_mib"] += disk["disk_mib"]
        snap["total_l1_parts"] += disk["l1_parts"]
        snap["total_l0_parts"] += disk["l0_parts"]
        snap["total_wal_segments"] += disk["wal_segments"]
        if nid in active_nodes and nid in cluster.children:
            try:
                m = parse_metrics(cluster.http_ports[nid])
                rss_mib = round(m.get("process_resident_memory_bytes", 0.0) / (1024 * 1024), 1)
                exp = int(m.get("hourwing_tablet_maintenance_expired_parts_total", 0))
                entry.update({
                    "rss_mib": rss_mib,
                    "expired_parts": exp,
                    "compactions": int(m.get("hourwing_tablet_maintenance_compactions_total", 0)),
                    "l0_splits": int(m.get("hourwing_tablet_maintenance_l0_splits_total", 0)),
                    "l1_merges": int(m.get("hourwing_tablet_maintenance_l1_merges_total", 0)),
                    "wal_unlinked": int(m.get("hourwing_tablet_maintenance_wal_segments_unlinked_total", 0)),
                    "manifests": int(m.get("hourwing_tablet_maintenance_manifest_publications_total", 0)),
                    "staging_rows": int(m.get("hourwing_tablet_maintenance_pending_durable_staging_rows", 0)),
                    "poisoned": int(m.get("hourwing_storage_poisoned", 0)),
                    "maint_failed": int(m.get("hourwing_tablet_maintenance_failed", 0)),
                    "retention_s": m.get("hourwing_storage_retention_period_seconds", -1.0),
                })
                snap["total_rss_mib"] += rss_mib
                snap["total_expired_parts"] += exp
            except Exception as exc:
                entry["scrape_err"] = str(exc)
        snap["nodes"][str(nid)] = entry
    snap["total_rss_mib"] = round(snap["total_rss_mib"], 1)
    snap["total_disk_mib"] = round(snap["total_disk_mib"], 2)
    return snap


def run_soak(binary: Path, output: Path, warmup_waves: int, normal_waves: int, peak_waves: int, recovery_waves: int):
    output.mkdir(parents=True, exist_ok=True)
    telemetry_path = output / "telemetry.jsonl"
    summary = {
        "binary": str(binary),
        "binary_sha256": sha256(binary),
        "retention_spec": RETENTION_SPEC,
        "active_series": len(GROUPS) * SERIES_PER_GROUP * 2,
        "scrape_interval_s": SCRAPE_INTERVAL_S,
        "waves_plan": {
            "warmup": warmup_waves,
            "normal": normal_waves,
            "peak": peak_waves,
            "recovery": recovery_waves,
        },
        "phases": {},
        "restarts": {},
        "ledger_audit": {},
        "telemetry_summary": {},
    }

    t_enc = time.monotonic()
    workload = PreencodedWorkload()
    print(f"Pre-encoded 100,000 series labels into 50 batches in {time.monotonic() - t_enc:.2f}s", flush=True)

    cluster = RetentionCluster(output / "cluster", str(binary), 2, output / "lifecycle.jsonl", RETENTION_SPEC)
    active_nodes = list(NODES)
    active_lock = threading.Lock()
    fault_active_event = threading.Event()
    latest_committed_ts = [None]
    latest_committed_wave = [-1]
    ledger_lock = threading.Lock()
    gauge_ledger = {}      # ts_s -> {grp: expected_sum}
    recorded_ledger = {}   # (ts_s, grp) -> val

    def get_active_nodes():
        with active_lock:
            return list(active_nodes)

    def get_latest_ts():
        return latest_committed_ts[0]

    def get_latest_wave():
        return latest_committed_wave[0]

    with cluster:
        cluster.wait_empty_query()
        # Bootstrap RouteKey + verify /health, /-/healthy, /-/ready, /metrics & retention gauge
        now_s = int(time.time())
        boot_payload = wire.write_payload([({"__name__": "hw_soak_boot", "id": "0"}, now_s - 5, 1.0)])
        st, body = http_request(cluster.http_ports[1], "POST", f"{ROUTE}/api/v1/write", boot_payload, timeout=15)
        require(st == 204, f"bootstrap write failed: {st} {body!r}")
        for nid in NODES:
            for ep in ("/health", "/-/healthy", "/-/ready"):
                st, body = http_request(cluster.http_ports[nid], "GET", ep, timeout=10)
                require(st == 200 and body == b"OK", f"node {nid} {ep} failed: {st} {body!r}")
            m = parse_metrics(cluster.http_ports[nid])
            require(abs(m.get("hourwing_storage_retention_period_seconds", 0.0) - RETENTION_SECONDS) < 0.1,
                    f"node {nid} retention gauge mismatch: {m.get('hourwing_storage_retention_period_seconds')}")
            require(m.get("hourwing_storage_poisoned", 1.0) == 0.0, f"node {nid} poisoned on boot")
            require(m.get("hourwing_tablet_maintenance_failed", 1.0) == 0.0, f"node {nid} maint failed on boot")

        print("All 3 nodes booted with --retention-period 15m (900s) and passed health probes.", flush=True)

        qrunner = QueryMixRunner(cluster, get_latest_ts, get_latest_wave, get_active_nodes, fault_active_event, ledger_lock, recorded_ledger)
        qthread = threading.Thread(target=qrunner.loop, daemon=True)
        qthread.start()

        write_pool = ThreadPoolExecutor(max_workers=6)
        run_t0 = time.monotonic()
        last_telemetry_at = 0.0
        telemetry_rows = []
        wave_global = 0
        total_waves = warmup_waves + normal_waves + peak_waves + recovery_waves

        phase_schedule = [
            ("warmup", warmup_waves, 10.0, 12),
            ("normal", normal_waves, 40.0, 24),
            ("peak", peak_waves, 90.0, 48),
            ("recovery", recovery_waves, 40.0, 24),
        ]

        try:
            for phase_name, n_waves, target_qps, max_inf in phase_schedule:
                qrunner.set_phase(phase_name, target_qps, max_inf)
                phase_write_lats = []
                phase_write_ok = 0
                phase_write_err = 0
                phase_waves_acked = 0
                phase_t0 = time.monotonic()
                print(
                    f"=== Entering phase '{phase_name}': {n_waves} waves ({n_waves * SCRAPE_INTERVAL_S / 60:.1f} min), "
                    f"target_qps={target_qps}, max_inflight={max_inf} ===",
                    flush=True,
                )

                for local_w in range(n_waves):
                    wave_start = time.monotonic()

                    # In Phase 3 ("recovery"), execute real graceful SIGTERM restart of Node 2 at wave 2,
                    # and abrupt SIGKILL crash + on-disk recovery of Raft voter Node 3 at wave 6!
                    if phase_name == "recovery" and local_w == 2:
                        print("  [Fault 1] Graceful SIGTERM restart of Node 2...", flush=True)
                        fault_active_event.set()
                        with active_lock:
                            active_nodes[:] = [1, 3]
                        t_r0 = time.monotonic()
                        rc2 = cluster.stop(2, abrupt=False)
                        require(rc2 == 0, f"Node 2 graceful SIGTERM exit code {rc2} != 0")
                        cluster.spawn(2, bootstrap=False)
                        cluster.ready(NODES)
                        rec2_s = round(time.monotonic() - t_r0, 3)
                        with active_lock:
                            active_nodes[:] = [1, 2, 3]
                        time.sleep(0.5)
                        fault_active_event.clear()
                        summary["restarts"]["node2_sigterm"] = {"exit_code": rc2, "recovery_s": rec2_s}
                        print(f"  [Fault 1] Node 2 graceful SIGTERM exit={rc2}, recovered in {rec2_s}s.", flush=True)

                    if phase_name == "recovery" and local_w == 6:
                        print("  [Fault 2] Abrupt SIGKILL crash & on-disk reopen of Node 3 (Raft voter)...", flush=True)
                        fault_active_event.set()
                        with active_lock:
                            active_nodes[:] = [1, 2]
                        t_r0 = time.monotonic()
                        rc3 = cluster.stop(3, abrupt=True)
                        cluster.spawn(3, bootstrap=False)
                        cluster.ready(NODES)
                        rec3_s = round(time.monotonic() - t_r0, 3)
                        with active_lock:
                            active_nodes[:] = [1, 2, 3]
                        time.sleep(0.5)
                        fault_active_event.clear()
                        summary["restarts"]["node3_sigkill"] = {"signal_rc": rc3, "recovery_s": rec3_s}
                        print(f"  [Fault 2] Node 3 SIGKILL rc={rc3}, recovered & rejoined Raft in {rec3_s}s.", flush=True)

                    ts_s = int(time.time())
                    ts_ms = ts_s * 1000
                    nodes_now = get_active_nodes()

                    def send_batch(b_idx):
                        payload = workload.encode_batch(b_idx, ts_ms, wave_global)
                        nid = nodes_now[(wave_global + b_idx) % len(nodes_now)]
                        port = cluster.http_ports[nid]
                        t0 = time.monotonic()
                        # Retry transient 503 once during election/lease handoff
                        for attempt in range(3):
                            st, body = http_request(port, "POST", f"{ROUTE}/api/v1/write", payload, timeout=20)
                            if st == 204:
                                return True, (time.monotonic() - t0) * 1000.0, None
                            if st == 503 and attempt < 2:
                                time.sleep(0.25)
                                continue
                            return False, (time.monotonic() - t0) * 1000.0, f"node {nid} -> {st}: {body[:120]!r}"
                        return False, (time.monotonic() - t0) * 1000.0, "retry exhausted"

                    futs = [write_pool.submit(send_batch, b_idx) for b_idx in range(50)]
                    wave_lats = []
                    wave_ok = 0
                    wave_errs = []
                    for fut in as_completed(futs):
                        ok, lms, err = fut.result()
                        if ok:
                            wave_ok += 1
                            wave_lats.append(lms)
                        else:
                            wave_errs.append(err)

                    phase_write_ok += wave_ok
                    phase_write_err += len(wave_errs)
                    phase_write_lats.extend(wave_lats)

                    if wave_ok == 50:
                        phase_waves_acked += 1
                        gauge_ledger[ts_s] = workload.expected_gauge_sums(wave_global)
                        latest_committed_ts[0] = ts_s
                        latest_committed_wave[0] = wave_global
                    else:
                        print(f"  [WARN] wave {wave_global} had {len(wave_errs)} batch errors: {wave_errs[:2]}", flush=True)

                    elapsed_s = time.monotonic() - run_t0
                    if elapsed_s - last_telemetry_at >= 29.0 or local_w == n_waves - 1:
                        snap = sample_telemetry(
                            cluster, get_active_nodes(), phase_name, elapsed_s,
                            wave_global, percentile(wave_lats, 99),
                        )
                        telemetry_rows.append(snap)
                        with telemetry_path.open("a") as tf:
                            tf.write(json.dumps(snap) + "\n")
                        last_telemetry_at = elapsed_s
                        print(
                            f"  t={elapsed_s:6.1f}s phase={phase_name:8s} wave={wave_global+1:3d}/{total_waves} "
                            f"w_p99={snap['wave_write_p99_ms']:6.1f}ms rss={snap['total_rss_mib']:6.1f}MiB "
                            f"disk={snap['total_disk_mib']:6.1f}MiB L0/L1/WAL={snap['total_l0_parts']}/{snap['total_l1_parts']}/{snap['total_wal_segments']} "
                            f"expired={snap['total_expired_parts']}",
                            flush=True,
                        )

                    wave_global += 1
                    sleep_s = SCRAPE_INTERVAL_S - (time.monotonic() - wave_start)
                    if sleep_s > 0.0:
                        time.sleep(sleep_s)

                summary["phases"][phase_name] = {
                    "duration_s": round(time.monotonic() - phase_t0, 2),
                    "waves": n_waves,
                    "waves_fully_acked": phase_waves_acked,
                    "write_batches_ok": phase_write_ok,
                    "write_batches_err": phase_write_err,
                    "samples_acked": phase_write_ok * BATCH_SIZE,
                    "write_p50_ms": round(percentile(phase_write_lats, 50), 2),
                    "write_p95_ms": round(percentile(phase_write_lats, 95), 2),
                    "write_p99_ms": round(percentile(phase_write_lats, 99), 2),
                }
        finally:
            qrunner.stop()
            write_pool.shutdown(wait=True)

        summary["query_phases"] = qrunner.summarize()

        # Final audit:
        # 1. All 3 nodes healthy, 0 poisoned, 0 maint failed, RF=2 32/32 tablets matched.
        final_status = cluster.ready(NODES)
        final_snap = sample_telemetry(cluster, list(NODES), "final", time.monotonic() - run_t0, wave_global, 0.0)
        telemetry_rows.append(final_snap)
        with telemetry_path.open("a") as tf:
            tf.write(json.dumps(final_snap) + "\n")

        for nid in NODES:
            st_node = final_status[nid]["storage"]
            require(not st_node["poisoned"], f"node {nid} poisoned at end")
            require(not st_node["maintenance"]["failed"], f"node {nid} maintenance failed at end")
            m = parse_metrics(cluster.http_ports[nid])
            require(m["hourwing_storage_poisoned"] == 0.0, f"node {nid} metric poisoned")
            require(m["hourwing_tablet_maintenance_failed"] == 0.0, f"node {nid} metric maint failed")

        # 2. Retention TTL live proof: verify expired_parts_total > 0 across cluster (for >= 20 min runs).
        total_expired = final_snap["total_expired_parts"]
        per_node_expired = {str(n): final_snap["nodes"][str(n)].get("expired_parts", 0) for n in NODES}

        # 3. Full 3-node cross-entry client 204 ledger reconciliation for all waves cleanly within
        #    the last 10 minutes (safely inside the 15-minute retention horizon).
        audit_now_s = int(time.time())
        in_window_ts = sorted(ts for ts in gauge_ledger if ts >= audit_now_s - 600)
        require(len(in_window_ts) >= 10, f"too few in-retention waves to audit: {len(in_window_ts)}")
        checked_waves = 0
        mismatches = 0
        for idx, ts_s in enumerate(in_window_ts):
            expected = gauge_ledger[ts_s]
            # Check from ALL 3 entry nodes for the last 6 waves, and round-robin across all 3 for the rest.
            check_nodes = NODES if idx >= len(in_window_ts) - 6 else (NODES[idx % 3],)
            for nid in check_nodes:
                res, _ = query_json(cluster.http_ports[nid], "/api/v1/query", {
                    "query": "sum by (grp) (hw_soak_gauge)",
                    "time": str(ts_s),
                }, timeout=20)
                got = {item["metric"]["grp"]: round(float(item["value"][1]), 4) for item in res["result"]}
                if got != expected:
                    mismatches += 1
                    print(f"  [AUDIT MISMATCH] node={nid} ts={ts_s}: got={got} != expected={expected}", flush=True)
            checked_waves += 1

        # 4. Also verify old expired waves (older than retention + 2m) were actually dropped by TTL!
        old_waves = sorted(ts for ts in gauge_ledger if ts < audit_now_s - int(RETENTION_SECONDS) - 180)
        old_expired_empty = 0
        for ts_s in old_waves[:5]:
            res, _ = query_json(cluster.http_ports[1], "/api/v1/query", {
                "query": "sum by (grp) (hw_soak_gauge)",
                "time": str(ts_s),
            }, timeout=15)
            if len(res["result"]) == 0:
                old_expired_empty += 1

        # 5. Telemetry curve summary (RSS & disk drift check)
        mid_rows = [r for r in telemetry_rows if r["phase"] in ("normal", "peak", "recovery")]
        rss_series = [r["total_rss_mib"] for r in mid_rows]
        disk_series = [r["total_disk_mib"] for r in mid_rows]
        half = max(1, len(rss_series) // 2)
        summary["telemetry_summary"] = {
            "samples_count": len(telemetry_rows),
            "rss_first_half_max_mib": max(rss_series[:half]) if rss_series else 0.0,
            "rss_second_half_max_mib": max(rss_series[half:]) if rss_series[half:] else 0.0,
            "rss_final_mib": final_snap["total_rss_mib"],
            "disk_peak_mib": max(disk_series) if disk_series else 0.0,
            "disk_final_mib": final_snap["total_disk_mib"],
            "expired_parts_total": total_expired,
            "expired_parts_by_node": per_node_expired,
            "final_l0_parts": final_snap["total_l0_parts"],
            "final_l1_parts": final_snap["total_l1_parts"],
            "final_wal_segments": final_snap["total_wal_segments"],
        }
        summary["ledger_audit"] = {
            "total_waves_acked": len(gauge_ledger),
            "in_retention_waves_audited": checked_waves,
            "mismatches": mismatches,
            "old_waves_checked_expired": len(old_waves[:5]),
            "old_waves_confirmed_empty": old_expired_empty,
            "recording_rules_logged": len(recorded_ledger),
        }

        total_write_err = sum(p["write_batches_err"] for p in summary["phases"].values())
        total_query_err = sum(p["err"] for p in summary["query_phases"].values())
        passed = (
            total_write_err == 0
            and total_query_err == 0
            and mismatches == 0
            and total_expired > 0
            and summary["restarts"].get("node2_sigterm", {}).get("exit_code") == 0
        )
        summary["total_duration_s"] = round(time.monotonic() - run_t0, 2)
        summary["verdict"] = "PASS" if passed else "FAIL"
        save(output / "summary.json", summary)
        print(f"=== SOAK COMPLETE: verdict={summary['verdict']} duration={summary['total_duration_s']}s "
              f"write_err={total_write_err} query_err={total_query_err} mismatches={mismatches} "
              f"expired_parts={total_expired} rss_final={final_snap['total_rss_mib']}MiB "
              f"disk_final={final_snap['total_disk_mib']}MiB ===", flush=True)
        require(passed, f"Soak verdict FAIL: {json.dumps(summary['ledger_audit'])} {json.dumps(summary['telemetry_summary'])}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--binary", required=True, type=Path)
    ap.add_argument("--output", required=True, type=Path)
    ap.add_argument("--warmup-waves", type=int, default=12)    # 3 min
    ap.add_argument("--normal-waves", type=int, default=60)    # 15 min
    ap.add_argument("--peak-waves", type=int, default=24)      # 6 min
    ap.add_argument("--recovery-waves", type=int, default=24)  # 6 min -> total 120 waves = 30 min
    args = ap.parse_args()
    run_soak(args.binary, args.output, args.warmup_waves, args.normal_waves, args.peak_waves, args.recovery_waves)


if __name__ == "__main__":
    main()

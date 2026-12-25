#!/usr/bin/env python3
"""Single-host 10M-series ascending ladder (W1a) and churn benchmarks vs VictoriaMetrics v1.158.0 (B1-B3).

Subcommands:
  w1      Single ascending RF=2 Hourwing cluster (default 1M..10M active series) with full
          partitioned /api/v1/export verification, RSS/counter attribution and jemalloc exit stats.
  b1b2    Run B1a (same-day) or B1b (multi-day) at scale 1 or 10, then B2 fixed-window queries
          (and optional cold-restart / cache-disabled pass) on the same settled cluster.
  b3      Run one B3 sustainable new-series rate rung (100% fresh cycle_id + recurring anchor)
          against strict per-period write deadlines.
  compare Compare 1x vs 10x b1b2 receipts (optionally pairing Hourwing against VictoriaMetrics).

See docs/design-proposals/high-cardinality.md#frozen-single-host-churn-benchmarks-2026-12-17.
"""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import datetime, timezone
import hashlib
import http.client
import importlib.util
import json
import math
import os
from pathlib import Path
import re
import shutil
import struct
import subprocess
import sys
import tempfile
import threading
import time
from urllib.parse import urlencode

HERE = Path(__file__).resolve().parent
MIB = 1 << 20
SCRAPE_MS = 15_000
MASK64 = (1 << 64) - 1
ROUTE = "/r/large"
HW_API = f"{ROUTE}/api/v1"
VM_API = "/select/0/prometheus/api/v1"

HW_METRIC_PREFIXES = (
    "hourwing_memory_",
    "hourwing_identity_",
    "hourwing_label_index_",
    "hourwing_series_bounds_",
    "hourwing_part_pages_cache_",
    "hourwing_storage_retry_ledger_",
    "hourwing_storage_compact_staging_rows",
    "hourwing_storage_l0_parts",
    "hourwing_storage_l1_parts",
    "hourwing_tablet_maintenance_",
    "hourwing_storage_window_queries_total",
    "hourwing_peer_read_body_bytes_total",
    "hourwing_window_plans_total",
    "hourwing_window_declines_total",
    "hourwing_query_",
    "hourwing_promql_",
)
HW_METRIC_WORDS = ("candidate", "page_read", "pages_read", "series_read")
VM_METRIC_PREFIXES = (
    "vm_cache_",
    "vm_rows_",
    "vm_part_",
    "vm_active_merges",
    "vm_indexdb_",
    "vm_memory_",
    "vm_new_timeseries_created_total",
    "vm_data_size_bytes",
    "go_memstats_heap_",
    "process_resident_memory_bytes",
)


def _load(name: str, filename: str):
    spec = importlib.util.spec_from_file_location(name, HERE / filename)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


ql = _load("hw_ql", "query-latency.py")
cap = _load("hw_cap", "capacity.py")
db = _load("hw_db", "disk-bytes.py")


# --- Pure workload math (mirrors engine/crates/hourwing-loadgen/src/workload.rs) ---

def splitmix64(x: int) -> int:
    z = (x + 0x9E37_79B9_7F4A_7C15) & MASK64
    z = ((z ^ (z >> 30)) * 0xBF58_476D_1CE4_E5B9) & MASK64
    z = ((z ^ (z >> 27)) * 0x94D0_49BB_1331_11EB) & MASK64
    return (z ^ (z >> 31)) & MASK64


def series_hash(seed: int, target: int, metric: int, series: int, cycle: int) -> int:
    h = splitmix64(seed)
    for x in (target, metric, series, cycle):
        h = splitmix64(h ^ x)
    return h


def uniform100(sh: int, epoch: int) -> int:
    h = splitmix64(sh ^ ((epoch * 0xD1B5_4A32_D192_ED03) & MASK64))
    return (h * 100) >> 64


def expected_value(
    seed: int, target: int, metric: int, series: int, cycle: int,
    gauges: int, abs_round: int, churn_every: int | None,
) -> float:
    sh = series_hash(seed, target, metric, series, cycle)
    epoch = abs_round // 2
    if metric < gauges:
        return float(uniform100(sh, epoch))
    first = 0 if churn_every is None else cycle * churn_every
    return float(sum(uniform100(sh, e) for e in range(first // 2, epoch + 1)))


def metric_name(metric: int, gauges: int) -> str:
    if metric < gauges:
        return f"avalanche_gauge_metric_mmmmm_0_{metric}"
    return f"avalanche_counter_metric_mmmmm_0_{metric - gauges}_total"


def offset_step_ms(targets: int, step_ms: int = SCRAPE_MS) -> int:
    return step_ms // targets


def gen_start_ms_arg(desired_first_ms: int, round_offset: int, step_ms: int = SCRAPE_MS) -> int:
    """`hourwing-loadgen gen` adds `round_offset * step_ms` to `--start-ms`."""
    return desired_first_ms - round_offset * step_ms


def utc_date_str(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000.0, tz=timezone.utc).strftime("%Y-%m-%d")


def b1_wave_starts(mode: str, scale: int, active_tip_ms: int) -> list[int]:
    """Return retired wave start timestamps (oldest-first) for B1a/B1b."""
    if scale not in (1, 10):
        raise ValueError(f"scale must be 1 or 10, got {scale}")
    tip_dt = datetime.fromtimestamp(active_tip_ms / 1000.0, tz=timezone.utc)
    if mode == "same-day":
        starts = [active_tip_ms - (165 + 15 * (w - 1)) * 60_000 for w in range(1, scale + 1)]
        starts.sort()
        min_date = utc_date_str(starts[0])
        tip_date = tip_dt.strftime("%Y-%m-%d")
        if min_date != tip_date:
            raise ValueError(
                f"same-day B1a requires UTC hour >= 06:00: earliest wave {min_date} != tip {tip_date}"
            )
        return starts
    if mode == "multi-day":
        noon_today = datetime(tip_dt.year, tip_dt.month, tip_dt.day, 12, 0, 0, tzinfo=timezone.utc)
        noon_ms = int(noon_today.timestamp() * 1000)
        return [noon_ms - d * 86_400_000 for d in range(scale, 0, -1)]
    raise ValueError(f"unknown B1 mode: {mode}")


def ratio_delta(base: float | None, cand: float | None) -> float | None:
    if base is None or cand is None or base == 0:
        return None
    return (cand - base) / base


# --- System / HTTP helpers ---

def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def post_empty(port: int, path: str, timeout: float = 120.0) -> tuple[int, bytes]:
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)
    try:
        conn.request("POST", path, b"")
        resp = conn.getresponse()
        return resp.status, resp.read()
    finally:
        conn.close()


def pressure_level() -> int:
    if sys.platform != "darwin":
        return 1
    out = subprocess.check_output(["sysctl", "-n", "kern.memorystatus_vm_pressure_level"], text=True)
    return int(out.strip())


def footprint_bytes(pid: int) -> int | None:
    if sys.platform != "darwin" or shutil.which("footprint") is None:
        return None
    try:
        out = subprocess.check_output(
            ["footprint", "--pid", str(pid), "--bytes"],
            stderr=subprocess.DEVNULL, text=True, timeout=5,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    m = re.search(r"phys_footprint:\s*(\d+)\s*B", out) or re.search(r"Footprint:\s*(\d+)\s*B", out)
    return int(m.group(1)) if m else None


def check_guards(work: Path, swap0: float, rss_sum: int, max_rss_mib: int, max_swap_mib: int,
                 reserve_disk_mib: int) -> dict:
    free_mib = shutil.disk_usage(work).free // MIB
    swap_delta = round(cap.swap_mib() - swap0, 2)
    pres = pressure_level()
    if pres > 1:
        raise RuntimeError(f"resource guard: macOS memory pressure level {pres}")
    if swap_delta > max_swap_mib:
        raise RuntimeError(f"resource guard: swap grew {swap_delta} MiB > {max_swap_mib} MiB")
    if free_mib < reserve_disk_mib:
        raise RuntimeError(f"resource guard: free disk {free_mib} MiB < {reserve_disk_mib} MiB")
    if rss_sum > max_rss_mib * MIB:
        raise RuntimeError(f"resource guard: summed RSS {rss_sum / MIB:.1f} MiB > {max_rss_mib} MiB")
    return {"free_disk_mib": free_mib, "swap_delta_mib": swap_delta, "pressure_level": pres}


@contextmanager
def extra_env(overrides: dict[str, str]):
    old = {k: os.environ.get(k) for k in overrides}
    os.environ.update(overrides)
    try:
        yield
    finally:
        for k, v in old.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v


def filter_metrics(raw: dict[str, float], prefixes: tuple[str, ...], words: tuple[str, ...] = ()) -> dict[str, float]:
    out = {}
    for k, v in raw.items():
        if not math.isfinite(v):
            continue
        if k.startswith(prefixes) or any(w in k for w in words):
            out[k] = v
    return out


def sample_pids(pids: dict[str, int], with_footprint: bool = False) -> dict:
    nodes = {}
    total = 0
    for name, pid in sorted(pids.items()):
        rss = ql.rss_bytes(pid)
        if rss is None:
            raise RuntimeError(f"cannot read RSS for {name} (pid {pid})")
        entry = {"rss_bytes": rss}
        if with_footprint:
            fp = footprint_bytes(pid)
            if fp is not None:
                entry["footprint_bytes"] = fp
        nodes[name] = entry
        total += rss
    return {"sum_rss_bytes": total, "nodes": nodes}


def require_fields(actual: dict, expected: dict, label: str):
    for key, value in expected.items():
        if key not in actual or type(actual[key]) is not type(value) or actual[key] != value:
            raise RuntimeError(f"{label}.{key}: expected {value!r}, got {actual.get(key)!r}")


def check_payload(out: Path, manifest: dict):
    payload = out / "payloads.bin"
    if (payload.stat().st_size != manifest["payload_file_bytes"]
            or sha256_file(payload) != manifest["payloads_sha256"]):
        raise RuntimeError(f"payload checksum or size mismatch in {out}")
    index = (out / "index.bin").read_bytes()
    if len(index) != manifest["requests"] * 16:
        raise RuntimeError(f"index length mismatch in {out}")
    cursor = 0
    with payload.open("rb") as stream:
        for i, (offset, size, count) in enumerate(struct.iter_unpack("<QII", index)):
            remaining = manifest["active_series"] - i % manifest["requests_per_round"] * manifest["batch"]
            stream.seek(cursor)
            if (offset != cursor or size == 0 or stream.read(4) != struct.pack("<I", size)
                    or count != min(remaining, manifest["batch"])):
                raise RuntimeError(f"index mismatch in {out} request {i}")
            cursor = offset + 4 + size
    if cursor != manifest["payload_file_bytes"]:
        raise RuntimeError(f"index coverage mismatch in {out}")


def run_loadgen_gen(loadgen: Path, out: Path, *, targets: int, gauges: int, counters: int, spm: int,
                    rounds: int, desired_start_ms: int, round_offset: int = 0,
                    churn_every: int | None = None, churn: float | None = None,
                    batch: int = 2000, seed: int = 1, threads: int = 4,
                    step_ms: int = SCRAPE_MS) -> dict:
    if min(targets, gauges + counters, spm, rounds, batch, step_ms) <= 0 or min(gauges, counters, round_offset) < 0:
        raise ValueError("invalid workload dimensions")
    out.parent.mkdir(parents=True, exist_ok=True)
    cmd = [
        str(loadgen), "gen",
        "--targets", str(targets), "--gauges", str(gauges), "--counters", str(counters),
        "--series-per-metric", str(spm), "--rounds", str(rounds),
        "--start-ms", str(gen_start_ms_arg(desired_start_ms, round_offset, step_ms)),
        "--round-offset", str(round_offset), "--batch", str(batch),
        "--seed", str(seed), "--threads", str(threads), "--out", str(out),
    ]
    if step_ms != SCRAPE_MS:
        cmd.extend(["--step-ms", str(step_ms)])
    if churn_every is not None:
        cmd.extend(["--churn-every", str(churn_every), "--churn", str(churn)])
    if not (out / "manifest.json").exists():
        subprocess.run(cmd, check=True, stdout=subprocess.DEVNULL)
    manifest = json.loads((out / "manifest.json").read_text(), object_pairs_hook=unique_keys)
    active = targets * (gauges + counters) * spm
    per_round = (active + batch - 1) // batch
    step = offset_step_ms(targets, step_ms)
    unique = active
    churn_spec = None
    if churn_every is not None:
        cycles = (round_offset + rounds - 1) // churn_every - round_offset // churn_every + 1
        rotating = max(1, math.floor(churn * spm + 0.5))
        unique += (cycles - 1) * targets * (gauges + counters) * rotating
        churn_spec = {"every_rounds": churn_every, "fraction": churn,
                      "churning_series_per_metric": rotating, "cycles": cycles}
    require_fields({"round_offset": 0, **manifest}, {
        "format": "hourwing-loadgen/1", "workload": "avalanche-v0.7.0-scraped",
        "targets": targets, "gauges": gauges, "counters": counters, "series_per_metric": spm,
        "rounds": rounds, "start_ms": desired_start_ms, "round_offset": round_offset,
        "end_ms": desired_start_ms + (rounds - 1) * step_ms + (targets - 1) * step,
        "seed": seed, "batch": batch, "churn": churn_spec, "scrape_interval_ms": step_ms,
        "target_offset_step_ms": step, "active_series": active, "unique_series": unique,
        "requests_per_round": per_round, "requests": rounds * per_round, "total_samples": rounds * active,
        "label_count": 10, "labels_per_series": 15,
    }, str(out))
    check_payload(out, manifest)
    return manifest


def validate_replay(result: dict, manifest: dict, first: int, requests: int, *, vm: bool):
    per_round = manifest["requests_per_round"]
    if (first < 0 or requests <= 0 or first % per_round or requests % per_round
            or first + requests > manifest["requests"]):
        raise RuntimeError("replay must cover complete rounds within the manifest")
    samples = requests // per_round * manifest["active_series"]
    require_fields(result, {
        "manifest_sha256": manifest["payloads_sha256"], "first_request": first,
        "requests_planned": requests, "requests_ok": requests, "requests_err": 0, "retries": 0,
        "requests_dropped_4xx": 0, "requests_failed_after_retries": 0, "stopped_by_duration": False,
        "complete": True, "samples_planned": samples, "acked_samples": samples,
    }, "replay")
    require_fields(result["dataset"], {k: manifest[k] for k in (
        "active_series", "unique_series", "rounds", "requests", "total_samples",
        "start_ms", "end_ms", "batch", "payload_file_bytes")}, "replay.dataset")
    counts = result.get("status_counts")
    allowed = {"204", "200"} if vm else {"204"}
    if (not isinstance(counts, dict) or not set(counts) <= allowed
            or any(type(n) is not int or n <= 0 for n in counts.values()) or sum(counts.values()) != requests):
        raise RuntimeError(f"invalid write status_counts: {counts!r}")


def run_replay(loadgen: Path, url: str, dataset: Path, result: Path, *, concurrency: int = 32,
               rate: int = 0, first_request: int | None = None, requests: int | None = None,
               max_retries: int = 50, order: str = "shards", timeout: int = 60,
               threads: int = 4, urls: list[str] | None = None) -> dict:
    cmd = [
        str(loadgen), "replay", "--dir", str(dataset),
        "--concurrency", str(concurrency), "--max-retries", str(max_retries),
        "--order", order, "--timeout", str(timeout), "--threads", str(threads),
        "--result", str(result),
    ]
    if urls:
        cmd.extend(["--urls", ",".join(urls)])
    else:
        cmd.extend(["--url", url])
    if rate > 0:
        cmd.extend(["--rate", str(rate)])
    if first_request is not None:
        cmd.extend(["--first-request", str(first_request)])
    if requests is not None:
        cmd.extend(["--requests", str(requests)])
    proc = subprocess.run(cmd, capture_output=True, text=True)
    if proc.returncode != 0:
        raise RuntimeError(f"replay failed ({proc.returncode}): {proc.stderr[-400:]}")
    return json.loads(result.read_text(), object_pairs_hook=unique_keys)


def run_verify(loadgen: Path, base_url: str, dataset: Path, series: int, result: Path, seed: int = 1) -> dict:
    if series <= 0:
        raise ValueError("verification requires a positive sample count")
    cmd = [
        str(loadgen), "verify", "--url", base_url, "--dir", str(dataset),
        "--series", str(series), "--seed", str(seed), "--result", str(result),
    ]
    proc = subprocess.run(cmd, capture_output=True, text=True)
    if proc.returncode != 0:
        raise RuntimeError(f"verify failed ({proc.returncode}): {proc.stderr[-400:]}")
    receipt = json.loads(result.read_text(), object_pairs_hook=unique_keys)
    expected = min(series, json.loads((dataset / "manifest.json").read_text())["unique_series"])
    require_fields(receipt, {"ok": True, "series_checked": expected, "series_ok": expected}, "verify")
    checks = receipt["checks"]
    if (len(checks) != expected or len({c["selector"] for c in checks}) != expected
            or any(c["ok"] is not True or c["got_samples"] != c["expected_samples"]
                   or c["got_samples"] <= 0 for c in checks)):
        raise RuntimeError("incomplete or duplicate verify checks")
    return receipt


# --- Engines ---

def create_hourwing(work: Path, binary: Path, *, tablets: int, memory_mib: int, threads: int,
                    quota_series: int, retention: str = "30d", jemalloc_stats: bool = False):
    work.mkdir(parents=True, exist_ok=True)
    shared_k = min(tablets, 32)
    ql.Cluster.create(work, tablets=tablets, route_key_shared_k={"large": shared_k})
    cfg_path = work / "cluster.json"
    cfg = json.loads(cfg_path.read_text())
    cap_val = max(2_000_000, quota_series)
    limits = {"max_active_series": cap_val, "new_series_burst": cap_val * 2,
              "max_new_series_per_hour": cap_val * 4}
    cfg["cardinality_quotas"] = {"scopes": {"large": limits}, "tenants": {"large": limits}}
    cfg_path.write_text(json.dumps(cfg))
    args = ("--memory-budget-mib", str(memory_mib), "--retention-period", retention)
    cluster = ql.Cluster(work, binary.resolve(), threads, server_args=args)
    env = {}
    if jemalloc_stats:
        env["_RJEM_MALLOC_CONF"] = (
            "narenas_ratio:0.25,dirty_decay_ms:800,muzzy_decay_ms:0,"
            "stats_print:true,stats_print_opts:adblxe"
        )
    return cluster, env


def hw_active_series(cluster) -> dict:
    code, body = ql.get(cluster.http[1], "/api/v1/status/cluster", timeout=30)
    if code != 200:
        raise RuntimeError(f"cluster status returned {code}: {body[:200]!r}")
    payload = json.loads(body)
    state = payload.get("data", payload)
    nodes = {str(n.get("id", n.get("node_id", i))): n.get("active_series", 0)
             for i, n in enumerate(state["nodes"], 1)}
    return {"sum": sum(nodes.values()), "nodes": nodes}


def hw_accounted_bytes(m: dict[str, float]) -> dict[str, float]:
    keys = (
        "hourwing_identity_heap_buffer_bytes",
        "hourwing_identity_filter_bytes",
        "hourwing_identity_shared_filter_bytes",
        "hourwing_identity_overlay_payload_bytes",
        "hourwing_identity_slot_patch_bytes",
        "hourwing_identity_unpaged_bytes",
        "hourwing_label_index_heap_bytes",
        "hourwing_series_bounds_heap_bytes",
        "hourwing_part_pages_cache_bytes",
        "hourwing_storage_retry_ledger_charge_bytes",
        "hourwing_memory_query_retained_bytes",
    )
    parts = {k: m[k] for k in keys if k in m}
    return {"sum_bytes": sum(parts.values()), "parts": parts}


class VmCluster:
    def __init__(self, work: Path, vm_bin: Path, memory_mib: int, retention: str = "30d"):
        self.work = work
        self.vm_bin = vm_bin.resolve()
        self.memory_mib = memory_mib
        self.retention = retention
        self.logs = work / "vm-logs"
        self.logs.mkdir(parents=True, exist_ok=True)
        ports = ql.free_ports(11)
        self.storage = [
            {"http": ports[3 * k], "insert": ports[3 * k + 1], "select": ports[3 * k + 2],
             "dir": work / "vm" / f"storage-{k + 1}"}
            for k in range(3)
        ]
        self.vminsert_port = ports[9]
        self.vmselect_port = ports[10]
        self.procs: dict[str, subprocess.Popen] = {}
        self.peaks: dict[str, int] = {}

    def _spawn(self, name: str, cmd: list[str], tag: str):
        with (self.logs / f"{name}.{tag}.log").open("ab") as log:
            self.procs[name] = subprocess.Popen(cmd, stdin=subprocess.DEVNULL, stdout=log, stderr=log)

    def start(self, tag: str = "boot", *, disable_cache: bool = False):
        for k, node in enumerate(self.storage, 1):
            self._spawn(f"vmstorage-{k}", [
                str(self.vm_bin / "vmstorage-prod"),
                f"-storageDataPath={node['dir']}",
                f"-httpListenAddr=127.0.0.1:{node['http']}",
                f"-vminsertAddr=127.0.0.1:{node['insert']}",
                f"-vmselectAddr=127.0.0.1:{node['select']}",
                f"-retentionPeriod={self.retention}",
                f"-memory.allowedBytes={self.memory_mib}MiB",
                "-loggerLevel=WARN",
            ], tag)
        inserts = ",".join(f"127.0.0.1:{n['insert']}" for n in self.storage)
        selects = ",".join(f"127.0.0.1:{n['select']}" for n in self.storage)
        self._spawn("vminsert", [
            str(self.vm_bin / "vminsert-prod"),
            f"-httpListenAddr=127.0.0.1:{self.vminsert_port}",
            f"-storageNode={inserts}", "-replicationFactor=2",
            f"-memory.allowedBytes={min(1024, self.memory_mib)}MiB",
            "-loggerLevel=WARN",
        ], tag)
        sel_cmd = [
            str(self.vm_bin / "vmselect-prod"),
            f"-httpListenAddr=127.0.0.1:{self.vmselect_port}",
            f"-storageNode={selects}", "-replicationFactor=2",
            "-dedup.minScrapeInterval=1ms",
            "-search.latencyOffset=1ms",
            f"-cacheDataPath={self.work / 'vm' / 'select-cache'}",
            f"-memory.allowedBytes={min(2048, self.memory_mib)}MiB",
            "-loggerLevel=WARN",
        ]
        if disable_cache:
            sel_cmd.append("-search.disableCache")
        self._spawn("vmselect", sel_cmd, tag)
        for p in [n["http"] for n in self.storage] + [self.vminsert_port, self.vmselect_port]:
            db.wait_http(p, "/health", timeout=60)

    def storage_pids(self) -> dict[str, int]:
        return {f"vmstorage-{k}": self.procs[f"vmstorage-{k}"].pid for k in (1, 2, 3)}

    def all_pids(self) -> dict[str, int]:
        return {name: proc.pid for name, proc in self.procs.items()}

    def settle(self, quiet_s: int = 15, timeout_s: int = 600, force_merge: bool = False,
               expected_rows: int | None = None) -> dict:
        t0 = time.monotonic()
        deadline = t0 + timeout_s
        if expected_rows is not None:
            added = 0.0
            while time.monotonic() < deadline:
                added = sum(db.metric_sum(n["http"], "vm_rows_added_to_storage_total")
                            for n in self.storage)
                if added >= expected_rows:
                    break
                time.sleep(0.1)
            else:
                raise RuntimeError(
                    f"vmstorage received {added} rows < expected {expected_rows} within {timeout_s}s"
                )
        for node in self.storage:
            code, body = post_empty(node["http"], "/internal/force_flush", timeout=120)
            if code not in (200, 204):
                raise RuntimeError(f"vmstorage force_flush returned {code}: {body[:160]!r}")
            if force_merge:
                code, body = post_empty(node["http"], "/internal/force_merge", timeout=120)
                if code not in (200, 204):
                    raise RuntimeError(f"vmstorage force_merge returned {code}: {body[:160]!r}")
        quiet_since = time.monotonic()
        while time.monotonic() < deadline:
            active = sum(db.metric_sum(n["http"], "vm_active_merges") for n in self.storage)
            if active > 0:
                quiet_since = time.monotonic()
            elif time.monotonic() - quiet_since >= quiet_s:
                return {"settle_s": round(time.monotonic() - t0, 2), "active_merges": active}
            time.sleep(1)
        raise RuntimeError("vmstorage merges did not settle")

    def metrics_snapshot(self) -> dict:
        return {
            f"vmstorage-{k}": filter_metrics(ql.metrics(n["http"]), VM_METRIC_PREFIXES)
            for k, n in enumerate(self.storage, 1)
        }

    def stop(self) -> dict[str, int]:
        peaks = {}
        for name, proc in list(self.procs.items()):
            proc.terminate()
        for name, proc in list(self.procs.items()):
            status, usage = ql.reap(proc, timeout=120)
            peaks[name] = usage.ru_maxrss * (1 if sys.platform == "darwin" else 1024)
            if status != 0:
                raise RuntimeError(f"{name} exited with status {status}")
        self.procs.clear()
        self.peaks = peaks
        return peaks


# --- Full point-by-point export verification for W1a ---

def export_match_batches(mname: str, cycle: int, targets: int, spm: int,
                         max_series: int = 10_000) -> list[list[str]]:
    """Split a chunk's metric export into disjoint exact-equality selector batches under 16 MiB."""
    if targets * spm <= max_series:
        return [[f'{mname}{{cycle_id="{cycle}"}}']]
    step = max(1, max_series // spm)
    return [
        [f'{mname}{{cycle_id="{cycle}",instance="avalanche-{t}:9001"}}'
         for t in range(t0, min(targets, t0 + step))]
        for t0 in range(0, targets, step)
    ]


def w1_representative_queries(gauges: int, last_cycle: int) -> list[tuple[str, str]]:
    """Scoped representative queries that stay below Hourwing's 16 MiB PROMQL_MAX_LABEL_BYTES cap."""
    g0 = metric_name(0, gauges)
    c0 = metric_name(gauges, gauges)
    qs = [
        ("count_g0_last_inst0", f'count({g0}{{cycle_id="{last_cycle}",instance="avalanche-0:9001"}})'),
        ("max_g0_last_t0_9", f'max by (instance) (max_over_time({g0}{{cycle_id="{last_cycle}",instance=~"avalanche-[0-9]:9001"}}[30m]))'),
        ("sum_c0_last_inst0", f'sum({c0}{{cycle_id="{last_cycle}",instance="avalanche-0:9001"}})'),
    ]
    if last_cycle > 0:
        qs.append(("count_g0_first_inst0", f'count(last_over_time({g0}{{cycle_id="0",instance="avalanche-0:9001"}}[30m]))'))
    return qs


def verify_chunk_export(port: int, manifest: dict) -> int:
    """Verify every point of one single-cycle chunk via per-metric /api/v1/export slices."""
    targets = manifest["targets"]
    gauges = manifest["gauges"]
    counters = manifest["counters"]
    spm = manifest["series_per_metric"]
    rounds = manifest["rounds"]
    seed = manifest["seed"]
    start_ms = manifest["start_ms"]
    end_ms = manifest["end_ms"]
    round_offset = manifest.get("round_offset", 0)
    churn_info = manifest.get("churn")
    churn_every = churn_info["every_rounds"] if churn_info else None
    cycle = 0 if churn_every is None else round_offset // churn_every
    step_ms = offset_step_ms(targets)
    expected_series = targets * spm
    static_labels = {f"label_key_kkkkk_{i}": f"label_val_vvvvv_{i}" for i in range(10)}
    static_labels["job"] = "avalanche"
    total_points = 0
    for m in range(gauges + counters):
        mname = metric_name(m, gauges)
        seen: dict[tuple[int, int], list[tuple[int, float]]] = {}
        batches = export_match_batches(mname, cycle, targets, spm)
        first_target = 0
        for batch_sels in batches:
            end_target = targets if len(batches) == 1 else first_target + len(batch_sels)
            q = urlencode({
                "match[]": batch_sels,
                "start": f"{(start_ms - 1) / 1000.0:.3f}",
                "end": f"{(end_ms + 1) / 1000.0:.3f}",
            }, doseq=True)
            code, body = ql.get(port, f"{HW_API}/export?{q}", timeout=300)
            if code != 200:
                raise RuntimeError(f"export {mname} cycle={cycle} returned {code}: {body[:200]!r}")
            for raw_line in body.splitlines():
                if not raw_line.strip():
                    continue
                row = json.loads(raw_line, object_pairs_hook=unique_keys)
                labels = row["metric"]
                inst = labels.get("instance")
                sid = labels.get("series_id")
                match = re.fullmatch(r"avalanche-(0|[1-9][0-9]*):9001", inst) if isinstance(inst, str) else None
                if not match or not isinstance(sid, str) or not re.fullmatch(r"0|[1-9][0-9]*", sid):
                    raise RuntimeError(f"invalid series identity: {labels}")
                t, s = int(match[1]), int(sid)
                if not first_target <= t < end_target or not 0 <= s < spm:
                    raise RuntimeError(f"series outside expected export batch: {(t, s)}")
                if labels != {**static_labels, "__name__": mname, "cycle_id": str(cycle),
                              "instance": inst, "series_id": sid}:
                    raise RuntimeError(f"unexpected series labels: {labels}")
                times, values = row.get("timestamps"), row.get("values")
                if (not isinstance(times, list) or not isinstance(values, list)
                        or not times or len(times) != len(values)):
                    raise RuntimeError("invalid export array lengths")
                pts = seen.setdefault((t, s), [])
                for ts, val in zip(times, values):
                    if type(ts) is not int or type(val) not in (int, float) or not math.isfinite(val):
                        raise RuntimeError(f"invalid point: {(ts, val)}")
                    pts.append((ts, val))
            first_target = end_target
        if len(seen) != expected_series:
            raise RuntimeError(
                f"{mname} cycle={cycle}: got {len(seen)} series, expected {expected_series}"
            )
        for (t, s), pts in seen.items():
            pts.sort(key=lambda p: p[0])
            exp = [
                (start_ms + t * step_ms + k * SCRAPE_MS,
                 expected_value(seed, t, m, s, cycle, gauges, round_offset + k, churn_every))
                for k in range(rounds)
            ]
            if pts != exp:
                raise RuntimeError(f"{mname} cycle={cycle} ({t},{s}): got {pts}, expected {exp}")
            total_points += len(pts)
    return total_points


def parse_jemalloc_summary(log_path: Path) -> str | None:
    if not log_path.exists():
        return None
    text = log_path.read_text(errors="replace")
    m = re.search(r"(Allocated:.*?)(?:\n--- End jemalloc statistics ---|\Z)", text, re.S)
    if m:
        return m.group(1).strip()[:2000]
    if "config.stats: false" in text:
        return "config.stats: false (rebuild with tikv-jemallocator stats feature for allocation counters)"
    return None


# --- Subcommand: w1 ---

def check_restart_queries(live: dict, restarted: dict):
    if not live or live != restarted or any(not re.fullmatch("[0-9a-f]{64}", digest) for digest in live.values()):
        raise RuntimeError("representative query digests missing or changed after restart")


def cmd_w1(args):
    rungs = [int(x) for x in args.rungs.split(",") if x.strip()]
    if sorted(rungs) != rungs or rungs[0] < 1:
        raise SystemExit("--rungs must be strictly/non-decreasing positive integers (e.g. 1,2,4,6,8,10)")
    max_chunks = rungs[-1]
    chunk_series = args.chunk_targets * (args.gauges + args.counters) * args.spm
    total_series = max_chunks * chunk_series
    out_path = Path(args.out)
    if out_path.exists():
        raise SystemExit(f"refusing to overwrite {out_path}")
    work = Path(args.work) if args.work else Path(tempfile.mkdtemp(prefix="hw-w1-"))
    work.mkdir(parents=True, exist_ok=True)
    corpus_root = work / "corpus"
    anchor_ms = (int(time.time() * 1000) // SCRAPE_MS) * SCRAPE_MS - 15 * 60_000
    swap0 = cap.swap_mib()
    report = {
        "benchmark": "w1a",
        "binary": str(args.binary),
        "binary_sha256": sha256_file(args.binary),
        "loadgen": str(args.loadgen), "loadgen_sha256": sha256_file(args.loadgen),
        "replays": [],
        "chunk_series": chunk_series,
        "rungs": rungs,
        "shape": {"targets": args.chunk_targets, "gauges": args.gauges, "counters": args.counters,
                  "spm": args.spm, "rounds": args.rounds},
        "tablets": args.tablets,
        "memory_budget_mib": args.memory_mib,
        "threads": args.threads,
        "rate_samples_s": args.rate,
        "swap_start_mib": swap0,
        "steps": [],
        "passed": False,
    }
    cluster, env = create_hourwing(
        work / "cluster", args.binary, tablets=args.tablets, memory_mib=args.memory_mib,
        threads=args.threads, quota_series=int(total_series * 1.2), jemalloc_stats=args.jemalloc_stats,
    )
    (work / "cluster").mkdir(exist_ok=True)
    manifests = []
    try:
        with extra_env(env):
            cluster.start(True, "fresh")
        base_rss = sample_pids({str(n): p.pid for n, p in cluster.procs.items()}, with_footprint=True)
        report["empty_cluster_rss"] = base_rss
        loaded = 0
        for rung in rungs:
            t_rung = time.monotonic()
            while loaded < rung:
                c = loaded
                c_dir = corpus_root / f"chunk-{c}"
                c_start = anchor_ms + c * args.rounds * SCRAPE_MS
                m = run_loadgen_gen(
                    args.loadgen, c_dir, targets=args.chunk_targets, gauges=args.gauges,
                    counters=args.counters, spm=args.spm, rounds=args.rounds,
                    desired_start_ms=c_start, round_offset=c * args.rounds,
                    churn_every=args.rounds, churn=1.0, batch=args.batch, seed=args.seed,
                )
                receipt = run_replay(
                    args.loadgen, f"http://127.0.0.1:{cluster.http[1]}{HW_API}/write",
                    c_dir, work / f"replay-{c}.json", concurrency=args.concurrency, rate=args.rate,
                )
                validate_replay(receipt, m, 0, m["requests"], vm=False)
                report["replays"].append(receipt)
                manifests.append((c, m, c_dir))
                loaded += 1
                rss_now = sample_pids({str(n): p.pid for n, p in cluster.procs.items()})
                check_guards(work, swap0, rss_now["sum_rss_bytes"], args.rss_mib,
                             args.swap_growth_mib, args.reserve_disk_mib)
            settle = cluster.settle(quiet_s=args.settle_quiet, timeout_s=1800)
            rss = sample_pids({str(n): p.pid for n, p in cluster.procs.items()}, with_footprint=True)
            guard = check_guards(work, swap0, rss["sum_rss_bytes"], args.rss_mib,
                                 args.swap_growth_mib, args.reserve_disk_mib)
            check_drained(settle)
            active = hw_active_series(cluster)
            node_metrics = {
                str(n): filter_metrics(ql.metrics(port), HW_METRIC_PREFIXES, HW_METRIC_WORDS)
                for n, port in sorted(cluster.http.items())
            }
            accounted = {n: hw_accounted_bytes(m) for n, m in node_metrics.items()}
            acc_sum = sum(a["sum_bytes"] for a in accounted.values())
            step = {
                "rung": rung,
                "expected_active_series": rung * chunk_series,
                "observed_active_series": active,
                "elapsed_s": round(time.monotonic() - t_rung, 2),
                "settle": settle,
                "rss": rss,
                "accounted": accounted,
                "accounted_sum_bytes": acc_sum,
                "unaccounted_rss_bytes": rss["sum_rss_bytes"] - acc_sum,
                "disk": db.usage([work / "cluster" / f"data-{n}" for n in (1, 2, 3)],
                                 lambda rel, name: db.hourwing_category(name)),
                "guard": guard,
                "metrics": node_metrics,
            }
            report["steps"].append(step)
            print(json.dumps({
                "rung": rung, "series": rung * chunk_series, "active_sum": active["sum"],
                "rss_mib": round(rss["sum_rss_bytes"] / MIB, 1),
                "accounted_mib": round(acc_sum / MIB, 1),
                "unaccounted_mib": round((rss["sum_rss_bytes"] - acc_sum) / MIB, 1),
                "elapsed_s": step["elapsed_s"],
            }), flush=True)
            if active["sum"] != rung * chunk_series:
                raise RuntimeError(f"active_series {active['sum']} != expected {rung * chunk_series}")

        # Representative query + point verification on final rung (scoped under 16 MiB label cap)
        last_m = manifests[-1][1]
        end_s = (last_m["end_ms"] + 1) / 1000.0
        last_cycle = max_chunks - 1

        def run_rep_queries() -> dict[str, str]:
            q_checks = {}
            for qname, expr in w1_representative_queries(args.gauges, last_cycle):
                code, body = ql.get(
                    cluster.http[1],
                    f"{HW_API}/query?{urlencode({'query': expr, 'time': f'{end_s:.3f}'})}",
                    timeout=120,
                )
                if code != 200:
                    raise RuntimeError(f"query {qname} failed: {code} {body[:200]!r}")
                response = json.loads(body)
                if response.get("status") != "success" or not response["data"]["result"]:
                    raise RuntimeError(f"invalid or empty representative query {qname}")
                q_checks[qname] = hashlib.sha256(body).hexdigest()
            return q_checks

        report["queries_live"] = run_rep_queries()

        def do_verify(label: str):
            t0 = time.monotonic()
            if args.verify_all:
                pts = sum(verify_chunk_export(cluster.http[(c % 3) + 1], m) for c, m, _ in manifests)
                expected_pts = total_series * args.rounds
                if pts != expected_pts:
                    raise RuntimeError(f"{label} verified {pts} != {expected_pts}")
                return {"mode": "all", "verified_points": pts, "elapsed_s": round(time.monotonic() - t0, 2)}
            res = [run_verify(args.loadgen, f"http://127.0.0.1:{cluster.http[1]}{ROUTE}", c_dir,
                              args.verify_samples, work / f"verify-{label}-{c}.json")
                   for c, _, c_dir in manifests]
            return {"mode": "sampled", "chunks": len(res), "elapsed_s": round(time.monotonic() - t0, 2)}

        report["verify_live"] = do_verify("live")
        peaks_fresh = cluster.stop()
        report["peak_rss_fresh_bytes"] = peaks_fresh
        if args.jemalloc_stats:
            report["jemalloc_stats_fresh"] = {
                str(n): parse_jemalloc_summary(work / "cluster" / f"node-{n}.fresh.log")
                for n in (1, 2, 3)
            }
        if args.verify_restart:
            t_rs = time.monotonic()
            cluster.start(False, "restart")
            report["restart_ready_s"] = round(time.monotonic() - t_rs, 2)
            report["rss_after_restart"] = sample_pids({str(n): p.pid for n, p in cluster.procs.items()}, with_footprint=True)
            report["queries_restart"] = run_rep_queries()
            check_restart_queries(report["queries_live"], report["queries_restart"])
            report["verify_restart"] = do_verify("restart")
            report["peak_rss_restart_bytes"] = cluster.stop()
        report["passed"] = True
    except BaseException as err:
        report["error"] = str(err) or type(err).__name__
        if cluster.procs:
            try:
                report["peak_rss_on_error_bytes"] = cluster.stop()
            except Exception as stop_err:
                report["stop_error"] = str(stop_err)
        tails = {}
        cdir = work / "cluster"
        if cdir.is_dir():
            for lp in sorted(cdir.glob("node-*.log")):
                lines = lp.read_text(errors="replace").splitlines()
                if lines:
                    tails[lp.name] = "\n".join(lines[-40:])[-4000:]
        if tails:
            report["node_logs_tail"] = tails
        raise
    finally:
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(json.dumps(report, indent=2) + "\n")
        if not args.keep_work and not args.work:
            shutil.rmtree(work, ignore_errors=True)


# --- Subcommand: b1b2 ---

def build_b2_queries(api_prefix: str, active_tip_ms: int, gauges: int, targets: int, moving: bool) -> list[dict]:
    g0 = metric_name(0, gauges)
    c0 = metric_name(gauges, gauges)
    inst0 = f"avalanche-{0}:9001"
    tip_s = active_tip_ms / 1000.0
    if not moving:
        return [
            {"name": "Q1", "path": f"{api_prefix}/query",
             "params": {"query": f'{g0}{{instance="{inst0}",series_id="0"}}', "time": f"{tip_s:.3f}"}},
            {"name": "Q2", "path": f"{api_prefix}/query",
             "params": {"query": f"max by (instance) (max_over_time({g0}[5m]))", "time": f"{tip_s:.3f}"}},
            {"name": "Q3", "path": f"{api_prefix}/query_range",
             "params": {"query": f"sum by (instance) (rate({c0}[5m]))",
                        "start": f"{tip_s - 180:.3f}", "end": f"{tip_s:.3f}", "step": "30"}},
        ]
    out = []
    for k in range(4):
        ts = tip_s - k * 15.0
        out.append({"name": f"Q2_m{k}", "path": f"{api_prefix}/query",
                    "params": {"query": f"max by (instance) (max_over_time({g0}[5m]))", "time": f"{ts:.3f}"}})
        out.append({"name": f"Q3_m{k}", "path": f"{api_prefix}/query_range",
                    "params": {"query": f"sum by (instance) (rate({c0}[5m]))",
                               "start": f"{ts - 180:.3f}", "end": f"{ts:.3f}", "step": "30"}})
    return out


def run_b2_pass(loadgen: Path, host_port: int, api_prefix: str, active_tip_ms: int, gauges: int,
                targets: int, work: Path, label: str, qps: float, warmup: int, duration: int) -> dict:
    res = {}
    for kind, moving in [("fixed", False), ("moving", True)]:
        qfile = work / f"b2-{label}-{kind}.jsonl"
        rfile = work / f"b2-{label}-{kind}.json"
        qs = build_b2_queries(api_prefix, active_tip_ms, gauges, targets, moving)
        qfile.write_text("".join(json.dumps(q) + "\n" for q in qs))
        dur = duration if not moving else max(10, duration // 2)
        proc = subprocess.run([
            str(loadgen), "query", "--url", f"http://127.0.0.1:{host_port}",
            "--queries", str(qfile), "--qps", str(qps), "--duration", str(dur),
            "--warmup", str(warmup), "--result", str(rfile),
            "--check-results", "exact" if api_prefix == HW_API else "vm",
        ], capture_output=True, text=True)
        if proc.returncode != 0:
            raise RuntimeError(f"b2 {label} {kind} query failed: {proc.stderr[-400:]}")
        res[kind] = json.loads(rfile.read_text(), object_pairs_hook=unique_keys)
        require_fields(res[kind], {"qps_target": float(qps), "warmup_s": float(warmup),
                                   "duration_s": float(dur)}, f"{label}.{kind}")
    res["snapshots"] = {name: entry.pop("reference") for kind in ("fixed", "moving")
                        for name, entry in res[kind]["queries"].items()}
    validate_pass(res, "hourwing" if api_prefix == HW_API else "vm", targets, active_tip_ms)
    return res


def cmd_b1b2(args):
    out_path = Path(args.out)
    if out_path.exists():
        raise SystemExit(f"refusing to overwrite {out_path}")
    active_series = args.targets * (args.gauges + args.counters) * args.spm
    active_rounds = args.warmup_rounds + args.steady_rounds
    corpus_dir = Path(args.corpus_dir)
    meta_path = corpus_dir / "b1_meta.json"
    shared = {"mode": args.mode, "active_series": active_series, "targets": args.targets,
              "gauges": args.gauges, "counters": args.counters, "spm": args.spm, "seed": args.seed,
              "batch": args.batch, "retired_rounds": args.retired_rounds,
              "warmup_rounds": args.warmup_rounds, "steady_rounds": args.steady_rounds}
    cached = json.loads(meta_path.read_text(), object_pairs_hook=unique_keys) if meta_path.exists() else None
    ref = None
    if args.anchor_from:
        ref_path = Path(args.anchor_from)
        ref = json.loads((ref_path / "b1_meta.json" if ref_path.is_dir() else ref_path).read_text())
        require_fields(ref, shared, "anchor_from")
    source = ref if ref is not None else cached
    if args.anchor_ms is not None or source is None:
        anchor = args.anchor_ms if args.anchor_ms is not None else int(time.time() * 1000) // SCRAPE_MS * SCRAPE_MS
        active_start_ms = anchor - (active_rounds - 1) * SCRAPE_MS
    else:
        active_start_ms = source["active_start_ms"]
    active_tip_ms = active_start_ms + (args.targets - 1) * offset_step_ms(args.targets) + (active_rounds - 1) * SCRAPE_MS
    if ref is not None:
        require_fields(ref, {"active_start_ms": active_start_ms, "active_tip_ms": active_tip_ms}, "anchor_from")
    wave_starts = b1_wave_starts(args.mode, args.scale, active_tip_ms)
    meta = {**shared, "scale": args.scale, "active_start_ms": active_start_ms, "active_tip_ms": active_tip_ms,
            "active_tip_utc_date": utc_date_str(active_tip_ms), "wave_starts": wave_starts,
            "min_retired_utc_date": utc_date_str(wave_starts[0])}
    if cached is not None:
        require_fields(cached, meta, "b1_meta")
    else:
        corpus_dir.mkdir(parents=True, exist_ok=True)
        meta_path.write_text(json.dumps(meta, indent=2) + "\n")

    retired_dirs = []
    for idx, ws in enumerate(wave_starts, 1):
        wdir = corpus_dir / f"retired-{idx}"
        retired_manifest = run_loadgen_gen(
            args.loadgen, wdir, targets=args.targets, gauges=args.gauges, counters=args.counters,
            spm=args.spm, rounds=args.retired_rounds, desired_start_ms=ws,
            round_offset=idx * args.retired_rounds, churn_every=args.retired_rounds,
            churn=1.0, batch=args.batch, seed=args.seed,
        )
        retired_dirs.append((wdir, retired_manifest))
    active_dir = corpus_dir / "active"
    active_manifest = run_loadgen_gen(
        args.loadgen, active_dir, targets=args.targets, gauges=args.gauges, counters=args.counters,
        spm=args.spm, rounds=active_rounds, desired_start_ms=active_start_ms,
        round_offset=0, batch=args.batch, seed=args.seed,
    )

    work = Path(args.work) if args.work else Path(tempfile.mkdtemp(prefix=f"hw-b1b2-{args.engine}-"))
    work.mkdir(parents=True, exist_ok=True)
    swap0 = cap.swap_mib()
    total_retained = active_series * (1 + args.scale)
    report = {
        "benchmark": f"b1b2-{args.mode}", "loadgen_sha256": sha256_file(args.loadgen),
        "retired_replays": [], "cold_b2": args.cold_b2,
        "engine": args.engine,
        "scale": args.scale,
        "durability_note": (
            "Hourwing syncs both replicas' WAL before HTTP 204; VictoriaMetrics acks asynchronously "
            "in memory/OS buffers. macOS has no cgroup v2 hard cap or /proc RssAnon/RssFile split."
        ),
        "meta": meta,
        "memory_budget_mib": args.memory_mib,
        "swap_start_mib": swap0,
        "passed": False,
    }
    hw_cluster = None
    vm_cluster = None
    try:
        if args.engine == "hourwing":
            if not args.binary:
                raise SystemExit("--binary is required for hourwing")
            report["binary_sha256"] = sha256_file(args.binary)
            report["version"] = db.version(args.binary, "--version")
            hw_cluster, _ = create_hourwing(
                work / "cluster", args.binary, tablets=args.tablets, memory_mib=args.memory_mib,
                threads=args.threads, quota_series=int(total_retained * 1.5),
            )
            (work / "cluster").mkdir(exist_ok=True)
            hw_cluster.start(True, "fresh")
            write_url = f"http://127.0.0.1:{hw_cluster.http[1]}{HW_API}/write"
            query_port = hw_cluster.http[1]
            api_prefix = HW_API
            verify_base = f"http://127.0.0.1:{hw_cluster.http[1]}{ROUTE}"
            pids_fn = lambda: {str(n): p.pid for n, p in hw_cluster.procs.items()}
        else:
            if not args.vm_bin:
                raise SystemExit("--vm-bin is required for vm")
            report["version"] = db.version(args.vm_bin / "vmstorage-prod", "-version")
            report["binary_sha256"] = vm_hashes(args.vm_bin)
            vm_cluster = VmCluster(work, args.vm_bin, args.memory_mib)
            vm_cluster.start("fresh")
            write_url = f"http://127.0.0.1:{vm_cluster.vminsert_port}/insert/0/prometheus/api/v1/write"
            query_port = vm_cluster.vmselect_port
            api_prefix = VM_API
            verify_base = f"http://127.0.0.1:{vm_cluster.vmselect_port}/select/0/prometheus"
            pids_fn = vm_cluster.storage_pids

        report["empty_cluster_rss"] = sample_pids(pids_fn(), with_footprint=True)
        for idx, (wdir, manifest) in enumerate(retired_dirs, 1):
            report["retired_replays"].append(run_replay(
                args.loadgen, write_url, wdir, work / f"replay-ret-{idx}.json",
                concurrency=args.concurrency, rate=args.rate))
            validate_replay(report["retired_replays"][-1], manifest, 0, manifest["requests"], vm=not hw_cluster)
            check_guards(work, swap0, sample_pids(pids_fn())["sum_rss_bytes"],
                         args.rss_mib, args.swap_growth_mib, args.reserve_disk_mib)

        # Sample peak RSS during active warm-up + steady write phase
        peak_rss = [0]
        stop_evt = threading.Event()

        def sampler():
            while not stop_evt.is_set():
                try:
                    s = sample_pids(pids_fn())["sum_rss_bytes"]
                    if s > peak_rss[0]:
                        peak_rss[0] = s
                except Exception:
                    pass
                stop_evt.wait(0.25)

        th = threading.Thread(target=sampler, daemon=True)
        th.start()
        try:
            report["active_replay"] = run_replay(
                args.loadgen, write_url, active_dir, work / "replay-active.json",
                concurrency=args.concurrency, rate=args.rate,
            )
        finally:
            stop_evt.set()
            th.join(timeout=2)
        validate_replay(report["active_replay"], active_manifest, 0, active_manifest["requests"], vm=not hw_cluster)

        if hw_cluster:
            report["settle"] = hw_cluster.settle(quiet_s=args.settle_quiet, timeout_s=1800)
            check_drained(report["settle"])
            active = hw_active_series(hw_cluster)
            report["observed_active_series"] = active
            if active["sum"] != active_series:
                raise RuntimeError(f"active_series {active['sum']} != expected {active_series}")
            report["disk"] = db.usage([work / "cluster" / f"data-{n}" for n in (1, 2, 3)],
                                      lambda rel, name: db.hourwing_category(name))
            m_before = {str(n): filter_metrics(ql.metrics(p), HW_METRIC_PREFIXES, HW_METRIC_WORDS)
                        for n, p in sorted(hw_cluster.http.items())}
        else:
            expected_vm_rows = 2 * active_series * (args.scale * args.retired_rounds + active_rounds)
            report["settle"] = vm_cluster.settle(quiet_s=args.settle_quiet, timeout_s=1800,
                                                 expected_rows=expected_vm_rows)
            report["disk"] = db.usage([n["dir"] for n in vm_cluster.storage],
                                      lambda rel, name: db.vm_category(rel))
            report["all_pids_rss_settled"] = sample_pids(vm_cluster.all_pids())
            m_before = vm_cluster.metrics_snapshot()

        report["replica_counts"] = replica_counts(m_before, args.engine, total_retained)
        settled_rss = sample_pids(pids_fn(), with_footprint=True)
        base_sum = report["empty_cluster_rss"]["sum_rss_bytes"]
        peak_val = max(peak_rss[0], settled_rss["sum_rss_bytes"])
        report["settled_rss"] = settled_rss
        report["active_phase_peak_rss_bytes"] = peak_val
        report["rss_per_active_bytes"] = {
            "steady": round(settled_rss["sum_rss_bytes"] / active_series, 2),
            "net_steady": round((settled_rss["sum_rss_bytes"] - base_sum) / active_series, 2),
            "peak": round(peak_val / active_series, 2),
        }
        report["verify_active"] = run_verify(
            args.loadgen, verify_base, active_dir, args.verify_samples, work / "verify-active.json"
        )
        report["b2_warm"] = run_b2_pass(
            args.loadgen, query_port, api_prefix, active_tip_ms, args.gauges, args.targets,
            work, "warm", args.qps, args.query_warmup, args.query_duration,
        )
        m_after = ({str(n): filter_metrics(ql.metrics(p), HW_METRIC_PREFIXES, HW_METRIC_WORDS)
                    for n, p in sorted(hw_cluster.http.items())}
                   if hw_cluster else vm_cluster.metrics_snapshot())
        report["metrics_before_b2"] = m_before
        report["metrics_after_b2"] = m_after

        if args.cold_b2:
            if hw_cluster:
                report["peak_rss_warm_bytes"] = hw_cluster.stop()
                hw_cluster.start(False, "cold")
                check_drained(hw_cluster.settle(quiet_s=min(10, args.settle_quiet)))
                query_port = hw_cluster.http[1]
            else:
                report["peak_rss_warm_bytes"] = vm_cluster.stop()
                vm_cluster.start("cold", disable_cache=True)
                query_port = vm_cluster.vmselect_port
            report["metrics_before_b2_cold"] = (
                {str(n): filter_metrics(ql.metrics(p), HW_METRIC_PREFIXES, HW_METRIC_WORDS)
                 for n, p in sorted(hw_cluster.http.items())}
                if hw_cluster else vm_cluster.metrics_snapshot()
            )
            report["b2_cold"] = run_b2_pass(
                args.loadgen, query_port, api_prefix, active_tip_ms, args.gauges, args.targets,
                work, "cold", args.qps, max(2, args.query_warmup // 2), args.query_duration,
            )
            report["metrics_after_b2_cold"] = (
                {str(n): filter_metrics(ql.metrics(p), HW_METRIC_PREFIXES, HW_METRIC_WORDS)
                 for n, p in sorted(hw_cluster.http.items())}
                if hw_cluster else vm_cluster.metrics_snapshot()
            )

        validate_run(report, args.engine, args.scale)
        report["peak_rss_final_bytes"] = hw_cluster.stop() if hw_cluster else vm_cluster.stop()
        report["passed"] = True
    except BaseException as err:
        report["error"] = str(err) or type(err).__name__
        if hw_cluster and hw_cluster.procs:
            try:
                hw_cluster.stop()
            except Exception:
                pass
        if vm_cluster and vm_cluster.procs:
            try:
                vm_cluster.stop()
            except Exception:
                pass
        raise
    finally:
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(json.dumps(report, indent=2) + "\n")
        if not args.keep_work and not args.work:
            shutil.rmtree(work, ignore_errors=True)
    print(json.dumps({
        "engine": args.engine, "mode": args.mode, "scale": args.scale,
        "rss_per_active_bytes": report["rss_per_active_bytes"],
        "passed": True,
    }), flush=True)


# --- Subcommand: b3 ---

def replica_counts(metrics: dict, engine: str, expected_series: int) -> dict:
    key = "hourwing_label_index_series" if engine == "hourwing" else "vm_new_timeseries_created_total"
    counts = {node: data.get(key) for node, data in metrics.items()}
    if (len(counts) != 3 or any(type(n) not in (float, int) or n <= 0 or not float(n).is_integer()
                                for n in counts.values()) or sum(counts.values()) != 2 * expected_series):
        raise RuntimeError(f"{key}: expected {2 * expected_series} replica series, observed {counts}")
    return {"metric": key, "nodes": counts, "sum": int(sum(counts.values())), "replication_factor": 2}


def check_drained(settle: dict):
    if type(settle.get("pending_staging_rows")) not in (int, float) or settle["pending_staging_rows"] != 0:
        raise RuntimeError(f"staging not drained: {settle!r}")


def vm_hashes(directory: Path) -> dict:
    return {name: sha256_file(directory / name) for name in ("vmstorage-prod", "vmselect-prod", "vminsert-prod")}


def cmd_b3(args):
    out_path = Path(args.out)
    if out_path.exists():
        raise SystemExit(f"refusing to overwrite {out_path}")
    if (args.periods < 1 or args.warmup_periods < 0 or args.verify_samples < 1
            or not math.isfinite(args.period_s) or args.period_s <= 0):
        raise ValueError("B3 needs a positive duration, measured periods and verification samples")
    total_periods = args.warmup_periods + args.periods
    new_per_period = args.targets * (args.gauges + args.counters) * args.spm
    anchor_series = args.anchor_targets * (args.gauges + args.counters) * args.spm
    offered_rate = new_per_period / args.period_s
    corpus_dir = Path(args.corpus_dir)
    anchor_ms = (int(time.time() * 1000) // SCRAPE_MS) * SCRAPE_MS - total_periods * SCRAPE_MS
    meta_path = corpus_dir / "b3_meta.json"
    spec = {"new_per_period": new_per_period, "anchor_series": anchor_series,
            "targets": args.targets, "anchor_targets": args.anchor_targets,
            "gauges": args.gauges, "counters": args.counters, "spm": args.spm, "batch": args.batch,
            "seed": args.seed, "rounds": total_periods, "period_s": args.period_s}
    if meta_path.exists():
        meta = json.loads(meta_path.read_text(), object_pairs_hook=unique_keys)
        require_fields(meta, spec, "b3_meta")
        anchor_ms = meta["start_ms"]
        if type(anchor_ms) is not int or anchor_ms % SCRAPE_MS:
            raise RuntimeError("invalid B3 anchor timestamp")
    else:
        corpus_dir.mkdir(parents=True, exist_ok=True)
        meta_path.write_text(json.dumps({"start_ms": anchor_ms, **spec}) + "\n")

    anchor_m = run_loadgen_gen(
        args.loadgen, corpus_dir / "anchor", targets=args.anchor_targets, gauges=args.gauges,
        counters=args.counters, spm=args.spm, rounds=total_periods, desired_start_ms=anchor_ms,
        round_offset=0, batch=args.batch, seed=args.seed,
    )
    churn_m = run_loadgen_gen(
        args.loadgen, corpus_dir / "churn", targets=args.targets, gauges=args.gauges,
        counters=args.counters, spm=args.spm, rounds=total_periods, desired_start_ms=anchor_ms,
        round_offset=1, churn_every=1, churn=1.0, batch=args.batch, seed=args.seed,
    )
    a_rpr = anchor_m["requests_per_round"]
    c_rpr = churn_m["requests_per_round"]

    work = Path(args.work) if args.work else Path(tempfile.mkdtemp(prefix=f"hw-b3-{args.engine}-"))
    work.mkdir(parents=True, exist_ok=True)
    swap0 = cap.swap_mib()
    total_unique = anchor_series + total_periods * new_per_period
    report = {
        "benchmark": "b3", "loadgen_sha256": sha256_file(args.loadgen),
        "corpus": {"start_ms": anchor_ms, **spec},
        "engine": args.engine,
        "offered_new_series_per_s": round(offered_rate, 2),
        "new_per_period": new_per_period,
        "anchor_series": anchor_series,
        "warmup_periods": args.warmup_periods,
        "periods": args.periods,
        "period_s": args.period_s,
        "total_unique_series": total_unique,
        "durability_note": (
            "Hourwing syncs both replicas' WAL before HTTP 204; VictoriaMetrics acks asynchronously."
        ),
        "waves": [],
        "passed": False,
    }
    hw_cluster = None
    vm_cluster = None
    try:
        if args.engine == "hourwing":
            if not args.binary:
                raise SystemExit("--binary is required for hourwing")
            report["binary_sha256"] = sha256_file(args.binary)
            hw_cluster, _ = create_hourwing(
                work / "cluster", args.binary, tablets=args.tablets, memory_mib=args.memory_mib,
                threads=args.threads, quota_series=int(total_unique * 1.3),
            )
            hw_cluster.start(True, "fresh")
            write_url = f"http://127.0.0.1:{hw_cluster.http[1]}{HW_API}/write"
            verify_base = f"http://127.0.0.1:{hw_cluster.http[1]}{ROUTE}"
            pids_fn = lambda: {str(n): p.pid for n, p in hw_cluster.procs.items()}
        else:
            if not args.vm_bin:
                raise SystemExit("--vm-bin is required for vm")
            report["binary_sha256"] = vm_hashes(args.vm_bin)
            vm_cluster = VmCluster(work, args.vm_bin, args.memory_mib)
            vm_cluster.start("fresh")
            write_url = f"http://127.0.0.1:{vm_cluster.vminsert_port}/insert/0/prometheus/api/v1/write"
            verify_base = f"http://127.0.0.1:{vm_cluster.vmselect_port}/select/0/prometheus"
            pids_fn = vm_cluster.storage_pids

        epoch = None
        for p in range(total_periods):
            is_warmup = p < args.warmup_periods
            if p == args.warmup_periods:
                epoch = time.monotonic()
            due = time.monotonic() if is_warmup else epoch + (p - args.warmup_periods) * args.period_s
            wait = due - time.monotonic()
            if wait > 0:
                time.sleep(wait)
            t0 = time.monotonic()
            with ThreadPoolExecutor(max_workers=2) as pool:
                futures = {
                    name: pool.submit(run_replay, args.loadgen, write_url, corpus_dir / name,
                                      work / f"b3-{name}-{p}.json", concurrency=args.concurrency,
                                      first_request=p * rpr, requests=rpr, max_retries=0,
                                      timeout=max(30, int(args.period_s * 2)))
                    for name, rpr in (("anchor", a_rpr), ("churn", c_rpr))
                }
                receipts = {name: task.result() for name, task in futures.items()}
            finished = time.monotonic()
            for name, manifest in (("anchor", anchor_m), ("churn", churn_m)):
                rpr = manifest["requests_per_round"]
                validate_replay(receipts[name], manifest, p * rpr, rpr, vm=args.engine == "vm")
            elapsed = finished - due
            lag_ms = 0.0 if is_warmup else max(0.0, elapsed - args.period_s) * 1000.0
            rss = sample_pids(pids_fn())
            guard = check_guards(work, swap0, rss["sum_rss_bytes"],
                                 args.rss_mib, args.swap_growth_mib, args.reserve_disk_mib)
            report["waves"].append({
                "period": p, "warmup": is_warmup, "elapsed_s": elapsed, "replays": receipts,
                "dispatch_delay_ms": round((t0 - due) * 1000.0, 2), "lag_ms": lag_ms,
                "sum_rss_mib": round(rss["sum_rss_bytes"] / MIB, 1), "guard": guard,
            })

        late = sum(1 for w in report["waves"] if not w["warmup"] and w["lag_ms"] > 0)
        report["late_periods"] = late
        drain_t0 = time.monotonic()
        if hw_cluster:
            report["drain"] = hw_cluster.settle(quiet_s=min(5, args.settle_quiet), timeout_s=args.drain_timeout)
        else:
            expected_vm_rows = 2 * total_periods * (anchor_series + new_per_period)
            report["drain"] = vm_cluster.settle(quiet_s=min(5, args.settle_quiet), timeout_s=args.drain_timeout,
                                                expected_rows=expected_vm_rows)
        report["drain_s"] = time.monotonic() - drain_t0
        if hw_cluster:
            check_drained(report["drain"])
        metrics = ({str(n): ql.metrics(port) for n, port in hw_cluster.http.items()}
                   if hw_cluster else vm_cluster.metrics_snapshot())
        report["replica_counts"] = replica_counts(metrics, args.engine, total_unique)
        measured = [w for w in report["waves"] if not w["warmup"]]
        acked = sum(w["replays"]["churn"]["acked_samples"] for w in measured)
        if len(measured) != args.periods or acked != args.periods * new_per_period:
            raise RuntimeError("B3 measured ACK total does not match requested load")
        report["acked_churn_samples"] = acked
        report["acked_churn_samples_per_scheduled_s"] = acked / (args.periods * args.period_s)
        report["verify_anchor"] = run_verify(
            args.loadgen, verify_base, corpus_dir / "anchor", args.verify_samples, work / "verify-a.json"
        )
        report["verify_churn"] = run_verify(
            args.loadgen, verify_base, corpus_dir / "churn", args.verify_samples, work / "verify-c.json"
        )
        report["peak_rss_bytes"] = hw_cluster.stop() if hw_cluster else vm_cluster.stop()
        if late or report["drain_s"] > args.drain_timeout:
            raise RuntimeError(f"B3 deadline missed: {late} late periods, drain={report['drain_s']}s")
        report["passed"] = True
    except BaseException as err:
        report["error"] = str(err) or type(err).__name__
        if hw_cluster and hw_cluster.procs:
            try:
                hw_cluster.stop()
            except Exception:
                pass
        if vm_cluster and vm_cluster.procs:
            try:
                vm_cluster.stop()
            except Exception:
                pass
        raise
    finally:
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(json.dumps(report, indent=2) + "\n")
        if not args.keep_work and not args.work:
            shutil.rmtree(work, ignore_errors=True)
    print(json.dumps({
        "engine": args.engine, "offered_new_series_per_s": report["offered_new_series_per_s"],
        "late_periods": report["late_periods"], "drain_s": report["drain_s"],
        "passed": report["passed"],
    }), flush=True)


# --- Subcommand: compare ---

QUERY_NAMES = {
    "fixed": ("Q1", "Q2", "Q3"),
    "moving": tuple(f"Q{i}_m{k}" for k in range(4) for i in (2, 3)),
}


def _q_index(pass_data: dict, kind: str = "fixed") -> dict[str, dict]:
    items = pass_data[kind]["queries"]
    if isinstance(items, list):
        by_name = {q["name"]: q for q in items}
        if len(by_name) != len(items):
            raise RuntimeError(f"{kind}: duplicate query")
        items = by_name
    if not isinstance(items, dict) or set(items) != set(QUERY_NAMES[kind]):
        raise RuntimeError(f"{kind}: expected exactly {QUERY_NAMES[kind]}")
    return items


def result_digest(snapshot: dict) -> str:
    # Matches the load generator's compact, label-sorted serde_json representation.
    def encode(data):
        return json.dumps(data, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)
    ordered = sorted(snapshot["result"], key=lambda row: encode(row["metric"]))
    return hashlib.sha256(encode({"type": snapshot["resultType"], "result": ordered}).encode()).hexdigest()


def validate_snapshot(snapshot: dict, name: str, targets: int, tip_ms: int):
    matrix = name.startswith("Q3")
    expected_type = "matrix" if matrix else "vector"
    if snapshot["resultType"] != expected_type:
        raise RuntimeError(f"{name}: wrong result type")
    rows = snapshot["result"]
    count = 1 if name == "Q1" else targets
    if len(rows) != count or {row["metric"]["instance"] for row in rows} != {
            f"avalanche-{i}:9001" for i in range(count)}:
        raise RuntimeError(f"{name}: incomplete instance set")
    end = tip_ms - (int(name[-1]) * SCRAPE_MS if "_m" in name else 0)
    expected_times = list(range(end - 180_000, end + 1, 30_000)) if matrix else [end]
    for row in rows:
        points = row["values"] if matrix else [row["value"]]
        if len(points) != len(expected_times):
            raise RuntimeError(f"{name}: wrong point count")
        for (ts, value), expected in zip(points, expected_times):
            if ts != expected / 1000 or not isinstance(value, str) or not math.isfinite(float(value)):
                raise RuntimeError(f"{name}: invalid timestamp or non-finite value")


def validate_pass(data: dict, engine: str, targets: int, tip_ms: int) -> dict:
    queries = {}
    for kind, names in QUERY_NAMES.items():
        run = data[kind]
        require_fields(run, {"check_results": "exact" if engine == "hourwing" else "vm"}, kind)
        qps, warm, duration = run["qps_target"], run["warmup_s"], run["duration_s"]
        if not (qps > 0 and duration > 0 and warm >= 0):
            raise RuntimeError(f"{kind}: invalid query schedule")
        start, end = math.ceil(warm * qps), math.ceil((warm + duration) * qps)
        indexed = _q_index(data, kind)
        for i, name in enumerate(names):
            entry = indexed[name]
            n = len(range(start + (i - start) % len(names), end, len(names)))
            if n <= 0:
                raise RuntimeError(f"{name}: no measured responses")
            require_fields(entry, {"requests": n, "results_checked": n, "statuses": {"200": n},
                                   "errors": []}, name)
            limit = 1e-12 if engine == "vm" and name.startswith("Q3") else 0.0
            p99 = entry["latency_ms"]["p99"]
            if not (math.isfinite(p99) and p99 > 0 and 0 <= entry["max_rel_diff"] <= limit):
                raise RuntimeError(f"{name}: invalid latency or result drift")
            snap = data["snapshots"][name]
            validate_snapshot(snap, name, targets, tip_ms)
            require_fields(entry["first_result"], {"sha256": result_digest(snap),
                           "result_type": snap["resultType"], "entries": len(snap["result"])}, name)
        require_fields(run["overall"], {"requests": end - start, "results_checked": end - start,
                       "statuses": {"200": end - start}, "errors": []}, f"{kind}.overall")
        queries.update(indexed)
    if set(data["snapshots"]) != set(queries):
        raise RuntimeError("unexpected snapshot set")
    return queries


def max_rel_diff(a: dict | None, b: dict | None) -> float | None:
    if not a or not b or a.get("resultType") != b.get("resultType"):
        return None
    def index_rows(data):
        rows = {}
        for item in data.get("result", []):
            key = tuple(sorted((item.get("metric") or {}).items()))
            pts = item["values"] if "values" in item else [item["value"]]
            rows[key] = [(float(t), float(v)) for t, v in pts]
        return rows
    ra, rb = index_rows(a), index_rows(b)
    if set(ra) != set(rb):
        return float("inf")
    worst = 0.0
    for k in ra:
        if len(ra[k]) != len(rb[k]):
            return float("inf")
        for (ta, va), (tb, vb) in zip(ra[k], rb[k]):
            if ta != tb:
                return float("inf")
            if math.isnan(va) or math.isnan(vb):
                if not (math.isnan(va) and math.isnan(vb)):
                    return float("inf")
                continue
            if math.isinf(va) or math.isinf(vb):
                if va != vb:
                    return float("inf")
                continue
            denom = max(1.0, abs(va), abs(vb))
            worst = max(worst, abs(va - vb) / denom)
    return worst


def query_schedule(run: dict) -> dict:
    return {(phase, kind): tuple(run[phase][kind][k] for k in ("qps_target", "warmup_s", "duration_s"))
            for phase in ("b2_warm", "b2_cold") if phase in run for kind in QUERY_NAMES}


def check_b1_measurement(run: dict):
    meta = run["meta"]
    active, batch = meta["active_series"], meta["batch"]
    if min(active, batch, meta["targets"], meta["spm"], meta["retired_rounds"]) <= 0:
        raise RuntimeError("invalid B1 dimensions")
    retired = run["retired_replays"]
    if len(retired) != meta["scale"]:
        raise RuntimeError("missing retired wave")
    waves = list(zip(retired, meta["wave_starts"], [meta["retired_rounds"]] * len(retired)))
    waves.append((run["active_replay"], meta["active_start_ms"], meta["warmup_rounds"] + meta["steady_rounds"]))
    for receipt, start, rounds in waves:
        digest = receipt["manifest_sha256"]
        if not re.fullmatch(r"[0-9a-f]{64}", digest):
            raise RuntimeError("invalid corpus digest")
        per_round = (active + batch - 1) // batch
        span = (meta["targets"] - 1) * offset_step_ms(meta["targets"])
        manifest = dict(active_series=active, unique_series=active, rounds=rounds, batch=batch,
                        requests_per_round=per_round, requests=per_round * rounds, total_samples=active * rounds,
                        start_ms=start, end_ms=start + (rounds - 1) * SCRAPE_MS + span,
                        payload_file_bytes=receipt["dataset"]["payload_file_bytes"], payloads_sha256=digest)
        validate_replay(receipt, manifest, 0, manifest["requests"], vm=run["engine"] == "vm")
    for key in ("settled_rss", "empty_cluster_rss"):
        rss = run[key]
        if len(rss["nodes"]) != 3 or sum(v["rss_bytes"] for v in rss["nodes"].values()) != rss["sum_rss_bytes"]:
            raise RuntimeError(f"{key}: inconsistent per-node RSS")
    settled = run["settled_rss"]["sum_rss_bytes"]
    baseline = run["empty_cluster_rss"]["sum_rss_bytes"]
    peak = run["active_phase_peak_rss_bytes"]
    if not (0 < baseline < settled <= peak):
        raise RuntimeError("invalid storage RSS totals")
    require_fields(run["rss_per_active_bytes"], {
        "steady": round(settled / active, 2), "net_steady": round((settled - baseline) / active, 2),
        "peak": round(peak / active, 2),
    }, "rss_per_active_bytes")


def validate_run(run: dict, engine: str, scale: int):
    meta = run["meta"]
    require_fields(run, {"engine": engine, "scale": scale,
                         "benchmark": f"b1b2-{meta['mode']}"}, "run")
    if run.get("error") or run.get("cold_b2") is not ("b2_cold" in run):
        raise RuntimeError("failed run or missing cold pass")
    targets = meta["targets"]
    active = targets * (meta["gauges"] + meta["counters"]) * meta["spm"]
    rounds = meta["warmup_rounds"] + meta["steady_rounds"]
    tip = meta["active_start_ms"] + (rounds - 1) * SCRAPE_MS + (targets - 1) * offset_step_ms(targets)
    starts = b1_wave_starts(meta["mode"], scale, tip)
    require_fields(meta, {"scale": scale, "active_tip_ms": tip, "active_series": active,
                          "wave_starts": starts, "active_tip_utc_date": utc_date_str(tip),
                          "min_retired_utc_date": utc_date_str(starts[0])}, "meta")
    check_b1_measurement(run)
    passes = {}
    for phase in ("b2_warm", "b2_cold"):
        if phase == "b2_cold" and not run["cold_b2"]:
            continue
        passes[phase] = validate_pass(run[phase], engine, targets, tip)
        snapshots = run[phase]["snapshots"]
        for name, data in snapshots.items():
            # The first moving window repeats the fixed query. Restart must preserve answers too.
            reference = run["b2_warm"]["snapshots"][name.removesuffix("_m0")]
            if not same_answer(engine, name, reference, data):
                raise RuntimeError(f"{phase}.{name}: inconsistent within run")
    return passes


def same_answer(engine: str, name: str, first: dict, second: dict) -> bool:
    if engine == "vm" and name.startswith("Q3"):
        diff = max_rel_diff(first, second)
        return diff is not None and diff <= 1e-12
    return result_digest(first) == result_digest(second)


def match_inputs(a: dict, b: dict):
    for key in ("mode", "targets", "gauges", "counters", "spm", "seed", "batch", "active_series",
                "warmup_rounds", "steady_rounds", "retired_rounds", "active_start_ms", "active_tip_ms"):
        if a["meta"][key] != b["meta"][key]:
            raise RuntimeError(f"mismatched {key}")
    if a["loadgen_sha256"] != b["loadgen_sha256"] or (
            a["engine"] == b["engine"] and a["binary_sha256"] != b["binary_sha256"]):
        raise RuntimeError("mismatched binaries")
    if a["active_replay"]["manifest_sha256"] != b["active_replay"]["manifest_sha256"]:
        raise RuntimeError("different active payloads")
    if query_schedule(a) != query_schedule(b):
        raise RuntimeError("different query phases or schedules")


def compare_pair(r1: dict, r10: dict) -> dict:
    engine = r1.get("engine")
    res = {"engine": engine, "digest_mismatches": [], "queries": {}, "rss_growth": {},
           "active_tip_match": False, "roundoff": []}
    try:
        if engine not in ("hourwing", "vm"):
            raise RuntimeError("unknown engine")
        res["active_tip_match"] = r1["meta"]["active_tip_ms"] == r10["meta"]["active_tip_ms"]
        if r1.get("passed") is not True or r10.get("passed") is not True:
            raise RuntimeError("missing or failed run")
        p1, p10 = validate_run(r1, engine, 1), validate_run(r10, engine, 10)
        match_inputs(r1, r10)
        res["rss_growth"] = {k: ratio_delta(r1["rss_per_active_bytes"][k], r10["rss_per_active_bytes"][k])
                             for k in ("steady", "net_steady", "peak")}
        if engine == "hourwing":
            def metric_sum(snap: dict | None, key: str) -> float | None:
                if not isinstance(snap, dict):
                    return None
                vals = [node.get(key) for node in snap.values() if isinstance(node, dict)]
                if not vals or any(v is None for v in vals):
                    return None
                return float(sum(vals))

            qw = {}
            for phase, before_key, after_key in (
                ("b2_warm", "metrics_before_b2", "metrics_after_b2"),
                ("b2_cold", "metrics_before_b2_cold", "metrics_after_b2_cold"),
            ):
                if phase not in p1:
                    continue
                phase_work = {}
                for short, mname in (
                    ("candidates_examined", "hourwing_query_candidates_examined_total"),
                    ("part_pages_read", "hourwing_query_part_pages_read_total"),
                    ("label_page_probes", "hourwing_query_label_page_probes_total"),
                    ("label_page_skipped", "hourwing_query_label_page_skipped_total"),
                    ("label_page_faults", "hourwing_query_label_page_faults_total"),
                ):
                    a1 = metric_sum(r1.get(after_key), mname)
                    a10 = metric_sum(r10.get(after_key), mname)
                    if a1 is None or a10 is None:
                        continue
                    b1 = metric_sum(r1.get(before_key), mname) or 0.0
                    b10 = metric_sum(r10.get(before_key), mname) or 0.0
                    d1, d10 = max(0.0, a1 - b1), max(0.0, a10 - b10)
                    phase_work[short] = {
                        "1x": int(round(d1)),
                        "10x": int(round(d10)),
                        "growth": ratio_delta(d1, d10) if d1 > 0 else (0.0 if d10 == 0 else None),
                    }
                for short, mname in (
                    ("paged_images", "hourwing_label_index_paged_images"),
                    ("retry_ledger_paged_entries", "hourwing_storage_retry_ledger_paged_entries"),
                ):
                    v1 = metric_sum(r1.get(after_key), mname)
                    v10 = metric_sum(r10.get(after_key), mname)
                    if v1 is not None and v10 is not None:
                        phase_work[short] = {"1x": int(round(v1)), "10x": int(round(v10))}
                if phase_work:
                    qw[phase] = phase_work
            if qw:
                res["query_work"] = qw
        for phase, queries in p1.items():
            res["queries"][phase] = {}
            for name, item in queries.items():
                other = p10[phase][name]
                a, b = r1[phase]["snapshots"][name], r10[phase]["snapshots"][name]
                diff = max_rel_diff(a, b)
                h1, h10 = item["first_result"]["sha256"], other["first_result"]["sha256"]
                if h1 != h10:
                    key = "roundoff" if same_answer(engine, name, a, b) else "digest_mismatches"
                    res[key].append(f"{phase}:{name}: {h1[:12]} != {h10[:12]} (rel={diff})")
                low, high = item["latency_ms"]["p99"], other["latency_ms"]["p99"]
                res["queries"][phase][name] = {
                    "p99_1x": low, "p99_10x": high, "p99_growth": ratio_delta(low, high),
                    "sha256": h1, "max_rel_diff": diff,
                }
    except (KeyError, TypeError, ValueError, IndexError, ArithmeticError, RuntimeError) as exc:
        res["digest_mismatches"].append(f"invalid or incomplete evidence: {exc}")
    return res


def unique_keys(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"duplicate JSON key: {key}")
        result[key] = value
    return result


def cmd_compare(args):
    def read(path):
        return json.loads(Path(path).read_text(), object_pairs_hook=unique_keys)

    if bool(args.vm1) != bool(args.vm10):
        raise SystemExit("both --vm1 and --vm10 are required for a VM comparison")
    h1, h10 = read(args.hw1), read(args.hw10)
    out = {"hourwing": compare_pair(h1, h10)}
    errors = []
    if out["hourwing"]["engine"] != "hourwing" or out["hourwing"]["digest_mismatches"]:
        errors.append("invalid Hourwing pair")
    if args.vm1:
        v1, v10 = read(args.vm1), read(args.vm10)
        out["vm"] = compare_pair(v1, v10)
        if out["vm"]["engine"] != "vm" or out["vm"]["digest_mismatches"]:
            errors.append("invalid VM pair")
        cross = []
        if not errors:
            for hw, vm in ((h1, v1), (h10, v10)):
                try:
                    match_inputs(hw, vm)
                except RuntimeError as exc:
                    errors.append(str(exc))
                    continue
                for phase in out["hourwing"]["queries"]:
                    for name, a in hw[phase]["snapshots"].items():
                        b = vm[phase]["snapshots"][name]
                        if result_digest(a) != result_digest(b):
                            diff = max_rel_diff(a, b)
                            cross.append({"scale": hw["scale"], "pass": phase, "query": name,
                                          "hw": result_digest(a), "vm": result_digest(b), "max_rel_diff": diff})
                            if not name.startswith("Q3") or diff is None or not math.isfinite(diff):
                                errors.append(f"cross-engine mismatch: {phase}.{name}")
        out["cross_engine_digest_diffs"] = cross
    out["errors"] = errors
    print(json.dumps(out, indent=2))
    if errors:
        raise SystemExit(1)


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    sub = p.add_subparsers(dest="cmd", required=True)

    pw = sub.add_parser("w1")
    pw.add_argument("--binary", type=Path, required=True)
    pw.add_argument("--loadgen", type=Path, required=True)
    pw.add_argument("--out", required=True)
    pw.add_argument("--work", default=None)
    pw.add_argument("--keep-work", action="store_true")
    pw.add_argument("--rungs", default="1,2,4,6,8,10")
    pw.add_argument("--chunk-targets", type=int, default=50)
    pw.add_argument("--gauges", type=int, default=16)
    pw.add_argument("--counters", type=int, default=4)
    pw.add_argument("--spm", type=int, default=1000)
    pw.add_argument("--rounds", type=int, default=2)
    pw.add_argument("--batch", type=int, default=2000)
    pw.add_argument("--rate", type=int, default=200_000)
    pw.add_argument("--concurrency", type=int, default=32)
    pw.add_argument("--seed", type=int, default=1)
    pw.add_argument("--tablets", type=int, default=64)
    pw.add_argument("--memory-mib", type=int, default=8192)
    pw.add_argument("--threads", type=int, default=4)
    pw.add_argument("--settle-quiet", type=int, default=15)
    pw.add_argument("--rss-mib", type=int, default=34_000)
    pw.add_argument("--swap-growth-mib", type=int, default=512)
    pw.add_argument("--reserve-disk-mib", type=int, default=16_384)
    pw.add_argument("--verify-all", action="store_true")
    pw.add_argument("--verify-samples", type=int, default=100)
    pw.add_argument("--verify-restart", action="store_true")
    pw.add_argument("--jemalloc-stats", action="store_true")

    pb = sub.add_parser("b1b2")
    pb.add_argument("--engine", choices=("hourwing", "vm"), required=True)
    pb.add_argument("--mode", choices=("same-day", "multi-day"), required=True)
    pb.add_argument("--scale", type=int, choices=(1, 10), required=True)
    pb.add_argument("--loadgen", type=Path, required=True)
    pb.add_argument("--corpus-dir", required=True)
    pb.add_argument("--out", required=True)
    pb.add_argument("--binary", type=Path, default=None)
    pb.add_argument("--vm-bin", type=Path, default=None)
    pb.add_argument("--work", default=None)
    pb.add_argument("--keep-work", action="store_true")
    pb.add_argument("--targets", type=int, default=10)
    pb.add_argument("--gauges", type=int, default=16)
    pb.add_argument("--counters", type=int, default=4)
    pb.add_argument("--spm", type=int, default=1000)
    pb.add_argument("--retired-rounds", type=int, default=4)
    pb.add_argument("--warmup-rounds", type=int, default=20)
    pb.add_argument("--steady-rounds", type=int, default=20)
    pb.add_argument("--batch", type=int, default=2000)
    pb.add_argument("--rate", type=int, default=50_000)
    pb.add_argument("--concurrency", type=int, default=32)
    pb.add_argument("--seed", type=int, default=1)
    pb.add_argument("--anchor-ms", type=int, default=None)
    pb.add_argument("--anchor-from", default=None,
                    help="reuse active_start_ms/active_tip_ms from an existing b1b2 corpus dir or b1_meta.json")
    pb.add_argument("--tablets", type=int, default=32)
    pb.add_argument("--memory-mib", type=int, default=4096)
    pb.add_argument("--threads", type=int, default=4)
    pb.add_argument("--settle-quiet", type=int, default=30)
    pb.add_argument("--qps", type=float, default=20.0)
    pb.add_argument("--query-warmup", type=int, default=10)
    pb.add_argument("--query-duration", type=int, default=60)
    pb.add_argument("--cold-b2", action="store_true")
    pb.add_argument("--verify-samples", type=int, default=1000)
    pb.add_argument("--rss-mib", type=int, default=32_768)
    pb.add_argument("--swap-growth-mib", type=int, default=512)
    pb.add_argument("--reserve-disk-mib", type=int, default=16_384)

    p3 = sub.add_parser("b3")
    p3.add_argument("--engine", choices=("hourwing", "vm"), required=True)
    p3.add_argument("--loadgen", type=Path, required=True)
    p3.add_argument("--corpus-dir", required=True)
    p3.add_argument("--out", required=True)
    p3.add_argument("--binary", type=Path, default=None)
    p3.add_argument("--vm-bin", type=Path, default=None)
    p3.add_argument("--work", default=None)
    p3.add_argument("--keep-work", action="store_true")
    p3.add_argument("--targets", type=int, default=3)
    p3.add_argument("--anchor-targets", type=int, default=1)
    p3.add_argument("--gauges", type=int, default=20)
    p3.add_argument("--counters", type=int, default=5)
    p3.add_argument("--spm", type=int, default=1000)
    p3.add_argument("--warmup-periods", type=int, default=2)
    p3.add_argument("--periods", type=int, default=8)
    p3.add_argument("--period-s", type=float, default=15.0)
    p3.add_argument("--batch", type=int, default=2000)
    p3.add_argument("--concurrency", type=int, default=32)
    p3.add_argument("--seed", type=int, default=1)
    p3.add_argument("--tablets", type=int, default=32)
    p3.add_argument("--memory-mib", type=int, default=4096)
    p3.add_argument("--threads", type=int, default=4)
    p3.add_argument("--settle-quiet", type=int, default=5)
    p3.add_argument("--drain-timeout", type=int, default=60)
    p3.add_argument("--verify-samples", type=int, default=1000)
    p3.add_argument("--rss-mib", type=int, default=32_768)
    p3.add_argument("--swap-growth-mib", type=int, default=512)
    p3.add_argument("--reserve-disk-mib", type=int, default=16_384)

    pc = sub.add_parser("compare")
    pc.add_argument("--hw1", required=True)
    pc.add_argument("--hw10", required=True)
    pc.add_argument("--vm1", default=None)
    pc.add_argument("--vm10", default=None)

    args = p.parse_args(argv)
    {"w1": cmd_w1, "b1b2": cmd_b1b2, "b3": cmd_b3, "compare": cmd_compare}[args.cmd](args)


if __name__ == "__main__":
    main()

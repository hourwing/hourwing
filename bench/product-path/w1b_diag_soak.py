#!/usr/bin/env python3
"""Diagnostic copy of the W1(b) real-time soak harness with §5.0 telemetry.

Leaves `.hourwing-scratch/w1-soak-20261222/w1b_realtime_soak.py` completely
untouched. Preserves the exact hot/cold wave cadence and original RSS sample
points while adding optional low-perturbation diagnostic snapshots around
hot-write and cold-write boundaries, full §5.0 metric collection (per-kind
PageFile counters, trim stats, label active/sealed/meta heap split, label
builder row/byte stats, unique/shared identity filters, bounds files), and
macOS `vmmap -summary` / Linux `smaps_rollup` resident-page classification.

Use `--diag-off` to run an A/A baseline check with diagnostic snapshots
disabled on the same binary.
"""

import argparse
from bisect import bisect_right
from collections import deque
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import math
import os
from pathlib import Path
import re
import statistics
import subprocess
import sys
import tempfile
import time
from urllib.parse import urlencode

# Bound explicitly via `--bench-dir` (or `HOURWING_BENCH_DIR`) before running soak.
# Never silently falls back to `hourwing/` or a stale same-directory checkout.
capacity = None
churn = None
online = None
latency = None
mixed = None
BOUND_BENCH_DIR: Path | None = None

WINDOW_S = 2 * 3600
BUCKET_S = 60
METRIC = "churn_hot_series_total"
EXPORT_POINTS = 1_000_000
PAGE_KINDS = ("directory", "allocator", "label", "bounds", "retry", "other")


def bind_bench_dir(bench_dir: Path) -> Path:
    """Explicitly binds `capacity`, `churn`, `online`, `latency`, `mixed` from the target RC7 bench dir."""
    global capacity, churn, online, latency, mixed, METRIC, EXPORT_POINTS, BOUND_BENCH_DIR
    resolved = Path(bench_dir).resolve()
    if not (resolved / "capacity.py").is_file() or not (resolved / "churn.py").is_file():
        raise FileNotFoundError(
            f"--bench-dir must point to candidate bench/product-path containing capacity.py & churn.py: {resolved}"
        )
    if str(resolved) not in sys.path:
        sys.path.insert(0, str(resolved))
    import importlib.util as _ilu

    def _load_local(mod_name: str, file_name: str):
        spec = _ilu.spec_from_file_location(mod_name, resolved / file_name)
        mod = _ilu.module_from_spec(spec)
        sys.modules[mod_name] = mod
        spec.loader.exec_module(mod)
        return mod

    capacity = _load_local("capacity", "capacity.py")
    churn = _load_local("churn", "churn.py")
    online = capacity.online
    latency = capacity.latency
    mixed = capacity.mixed
    METRIC = churn.METRIC
    EXPORT_POINTS = churn.EXPORT_POINTS
    BOUND_BENCH_DIR = resolved
    return resolved


def host_snapshot(work_dir: Path):
    st = os.statvfs(work_dir)
    snap = {
        "unix_s": round(time.time(), 3),
        "mono_s": round(time.monotonic(), 6),
        "loadavg": list(os.getloadavg()),
        "swap_used_mib": capacity.swap_mib(),
        "disk_free_mib": st.f_bavail * st.f_frsize // capacity.MIB,
    }
    if sys.platform == "darwin":
        try:
            snap["vm_pressure_level"] = int(
                subprocess.check_output(
                    ["sysctl", "-n", "kern.memorystatus_vm_pressure_level"], text=True
                ).strip()
            )
        except Exception:
            snap["vm_pressure_level"] = None
    return snap


def _parse_vmmap_size_bytes(token: str) -> int:
    m = re.match(r"^([0-9]+(?:\.[0-9]+)?)([KMGTPE]?)(?:i?B)?$", token.strip(), re.I)
    if not m:
        return 0
    val = float(m.group(1))
    unit = m.group(2).upper()
    scale = {
        "": 1,
        "K": 1024,
        "M": 1024**2,
        "G": 1024**3,
        "T": 1024**4,
        "P": 1024**5,
        "E": 1024**6,
    }.get(unit, 1)
    return int(round(val * scale))


def process_residency_breakdown(pid: int) -> dict:
    """Classify per-process resident memory into file-backed vs anonymous/malloc."""
    out = {
        "pid": pid,
        "platform": sys.platform,
        "mono_s": round(time.monotonic(), 6),
        "rss_bytes": None,
        "file_backed_bytes": None,
        "anon_bytes": None,
        "malloc_resident_bytes": None,
        "malloc_dirty_bytes": None,
        "physical_footprint_bytes": None,
        "source": None,
    }
    if sys.platform == "darwin":
        try:
            ps_out = subprocess.check_output(
                ["ps", "-o", "rss=", "-p", str(pid)], text=True, timeout=2
            ).strip()
            if ps_out:
                out["rss_bytes"] = int(ps_out) * 1024
        except Exception:
            pass
        try:
            raw = subprocess.check_output(
                ["vmmap", "-summary", str(pid)],
                text=True,
                stderr=subprocess.DEVNULL,
                timeout=5,
            )
            file_res = 0
            anon_res = 0
            malloc_res = 0
            malloc_dirty = 0
            for line in raw.splitlines():
                if line.startswith("Physical footprint:"):
                    parts = line.split(":", 1)[1].strip().split()
                    if parts:
                        out["physical_footprint_bytes"] = _parse_vmmap_size_bytes(parts[0])
                    continue
                # Region summary rows look like:
                # REGION TYPE   VIRTUAL   RESIDENT   DIRTY   SWAPPED   VOLATILE   NONEMPTY   REGION COUNT
                # mapped file    512.0M      48.0M      0K        0K         0K         0K           42
                m = re.match(
                    r"^([A-Za-z0-9_ ()/.-]+?)\s+([0-9.]+[KMGTPE]?)\s+([0-9.]+[KMGTPE]?)\s+([0-9.]+[KMGTPE]?)\s+",
                    line,
                )
                if not m:
                    continue
                rtype = m.group(1).strip()
                if rtype in ("REGION TYPE", "TOTAL", "TOTAL, minus reserved VM space"):
                    continue
                resident = _parse_vmmap_size_bytes(m.group(3))
                dirty = _parse_vmmap_size_bytes(m.group(4))
                lower = rtype.lower()
                if "mapped file" in lower or "__text" in lower or "__linkedit" in lower:
                    file_res += resident
                elif "malloc" in lower:
                    malloc_res += resident
                    malloc_dirty += dirty
                    anon_res += resident
                elif "vm_allocate" in lower or "stack" in lower or "dirty" in lower:
                    anon_res += resident
            out["file_backed_bytes"] = file_res
            out["anon_bytes"] = anon_res
            out["malloc_resident_bytes"] = malloc_res
            out["malloc_dirty_bytes"] = malloc_dirty
            out["source"] = "vmmap_summary"
        except Exception:
            out["source"] = "ps_only"
    elif sys.platform.startswith("linux"):
        smaps = Path(f"/proc/{pid}/smaps_rollup")
        if smaps.exists():
            try:
                vals = {}
                for line in smaps.read_text().splitlines():
                    parts = line.split()
                    if len(parts) >= 2 and parts[0].endswith(":"):
                        vals[parts[0][:-1]] = int(parts[1]) * 1024
                out["rss_bytes"] = vals.get("Rss")
                out["anon_bytes"] = vals.get("RssAnon")
                out["file_backed_bytes"] = vals.get("RssFile")
                out["physical_footprint_bytes"] = vals.get("Pss")
                out["source"] = "smaps_rollup"
            except Exception:
                out["source"] = "error"
    return out


def parse_prometheus_metrics_text(raw_body: bytes | str) -> dict[str, float]:
    """Decode UTF-8 bytes/str Prometheus exposition text and parse both scalar & labeled metrics."""
    text = raw_body.decode("utf-8") if isinstance(raw_body, (bytes, bytearray)) else str(raw_body)
    parsed: dict[str, float] = {}
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        parts = line.rsplit(None, 1)
        if len(parts) != 2:
            continue
        key, val_s = parts
        try:
            val = float(val_s)
        except ValueError:
            continue
        if not math.isfinite(val):
            raise RuntimeError(f"non-finite metric value for {key}: {val_s!r}")
        parsed[key] = val
    return parsed


def scrape_raw_metrics(port: int) -> dict[str, float]:
    """Fetch and parse both scalar and labeled Prometheus metrics from a node (handles bytes body)."""
    code, body = latency.get(port, "/metrics", timeout=10)
    if code != 200:
        raise RuntimeError(f"/metrics HTTP {code} on port {port}")
    return parse_prometheus_metrics_text(body)


SCALAR_COUNTERS = (
    "hourwing_active_series",
    "hourwing_series_directory_entries",
    "hourwing_identity_mapped_bytes",
    "hourwing_identity_heap_buffer_bytes",
    "hourwing_identity_filter_bytes",
    "hourwing_identity_shared_filter_bytes",
    "hourwing_identity_unpaged_bytes",
    "hourwing_identity_touched_bytes",
    "hourwing_identity_released_bytes_total",
    "hourwing_identity_directory_paged_series",
    "hourwing_identity_allocator_paged_series",
    "hourwing_identity_seal_written_bytes_total",
    "hourwing_identity_seal_replaced_bytes_total",
    "hourwing_identity_seal_reused_bytes_total",
    "hourwing_tablet_maintenance_pending_durable_staging_rows",
    "hourwing_storage_compact_staging_rows",
    "hourwing_label_cache_eager_charge_bytes",
    "hourwing_label_cache_hot_charge_bytes",
    "hourwing_label_cache_demotions_total",
    "hourwing_identity_overlay_series",
    "hourwing_identity_overlay_payload_bytes",
    "hourwing_identity_slot_patch_bytes",
    "hourwing_identity_dirty_definitions",
    "hourwing_series_bounds_packed_bytes",
    "hourwing_series_bounds_heap_bytes",
    "hourwing_series_bounds_header_bytes",
    "hourwing_series_bounds_paged_bytes_total",
    "hourwing_series_bounds_files_created_total",
    "hourwing_series_bounds_failures_total",
    "hourwing_storage_l0_parts",
    "hourwing_storage_l1_parts",
    "hourwing_storage_retry_ledger_entries",
    "hourwing_storage_retry_ledger_charge_bytes",
    "hourwing_storage_retry_ledger_paged_entries",
    "hourwing_tablet_maintenance_l0_splits_total",
    "hourwing_tablet_maintenance_l1_merges_total",
    "hourwing_tablet_maintenance_checkpoint_rows_total",
    "hourwing_tablet_maintenance_busy_steps_total",
    "hourwing_label_index_heap_bytes",
    "hourwing_label_index_active_heap_bytes",
    "hourwing_label_index_sealed_heap_bytes",
    "hourwing_label_index_meta_heap_bytes",
    "hourwing_label_index_sealed_generations",
    "hourwing_label_index_max_sealed_wait_ms",
    "hourwing_label_index_demoted",
    "hourwing_label_index_page_bytes",
    "hourwing_label_index_paged_images",
    "hourwing_label_page_build_active",
    "hourwing_label_page_build_peak",
    "hourwing_label_page_build_started_total",
    "hourwing_label_page_build_published_total",
    "hourwing_label_page_build_stale_total",
    "hourwing_label_page_build_failed_total",
    "hourwing_label_page_build_source_rows_total",
    "hourwing_label_page_build_merged_old_rows_total",
    "hourwing_label_page_build_total_input_rows_total",
    "hourwing_label_page_build_max_single_input_rows",
    "hourwing_label_page_build_scratch_charge_bytes_total",
    "hourwing_label_page_build_peak_scratch_charge_bytes",
    "hourwing_label_page_build_image_charge_bytes_total",
    "hourwing_label_page_build_output_page_bytes_total",
    "hourwing_label_page_build_merged_runs_total",
    "hourwing_label_page_build_wait_age_ms_sum",
    "hourwing_label_page_build_wait_age_ms_max",
    "hourwing_pagefile_live_fds",
    "hourwing_pagefile_fd_limit",
    "hourwing_page_trim_calls_total",
    "hourwing_page_trim_stopped_exclusive_waiting_total",
    "hourwing_page_trim_lock_busy_total",
    "hourwing_page_trim_skipped_maintenance_total",
    "hourwing_page_trim_tablets_visited_total",
    "hourwing_page_trim_shared_directory_skipped_total",
    "hourwing_page_trim_shared_allocator_skipped_total",
    "hourwing_page_trim_candidates_total",
    "hourwing_page_trim_unpin_attempted_total",
    "hourwing_page_trim_unpin_succeeded_total",
    "hourwing_page_trim_early_exit_total",
    "hourwing_part_pages_cache_bytes",
    "hourwing_series_bounds_indexes",
    "hourwing_memory_target_bytes",
    "hourwing_identity_page_failures_total",
    "hourwing_tablet_maintenance_failed",
)

PAGEFILE_KIND_METRICS = (
    "mappings",
    "peak_mappings",
    "mapped_bytes",
    "peak_mapped_bytes",
    "touched_bytes",
    "peak_touched_bytes",
    "released_bytes_total",
    "captured_fds",
    "peak_captured_fds",
    "uncaptured_total",
    "copy_at_ok_total",
    "copy_at_short_read_total",
    "copy_at_no_fd_fallback_total",
    "pin_as_ref_total",
    "pin_copy_fallback_total",
    "pin_retouch_total",
    "pin_since_retire_ms_sum",
    "pin_since_retire_ms_min",
    "pin_since_retire_ms_max",
    "retire_not_last_reader_total",
    "retire_remap_ok_total",
    "retire_remap_err_total",
    "retire_hint_ok_total",
    "retire_hint_err_total",
    "drop_total",
    "drop_while_touched_total",
    "drop_touched_bytes_total",
)


def collect_memory_counters(cluster):
    """Collect full 3-node scalar & all-6-kind PageFile diagnostics; FAIL CLOSED on any missing metric."""
    t0 = time.monotonic()
    node_items = sorted(cluster.http.items())
    if len(node_items) != 3:
        raise RuntimeError(f"W1(b) requires exactly 3 storage nodes, got {len(node_items)}")
    raw_nodes = [scrape_raw_metrics(port) for _, port in node_items]
    for (nid, _), node in zip(node_items, raw_nodes):
        missing_scalars = [name for name in SCALAR_COUNTERS if name not in node]
        if missing_scalars:
            raise RuntimeError(
                f"node {nid} missing required scalar metrics ({len(missing_scalars)}): {missing_scalars[:8]}"
            )
        missing_pf = [
            f'hourwing_pagefile_{metric}{{kind="{pk}"}}'
            for pk in PAGE_KINDS
            for metric in PAGEFILE_KIND_METRICS
            if f'hourwing_pagefile_{metric}{{kind="{pk}"}}' not in node
        ]
        if missing_pf:
            raise RuntimeError(
                f"node {nid} missing required PageFile metrics ({len(missing_pf)}): {missing_pf[:8]}"
            )

    counters = {
        name: sum(int(node[name]) for node in raw_nodes)
        for name in SCALAR_COUNTERS
    }
    by_kind = {}
    per_node_pagefile = {}
    for (nid, _), node in zip(node_items, raw_nodes):
        per_node_pagefile[str(nid)] = {
            "live_fds": int(node["hourwing_pagefile_live_fds"]),
            "fd_limit": int(node["hourwing_pagefile_fd_limit"]),
            "bounds_files_created_total": int(node["hourwing_series_bounds_files_created_total"]),
            "bounds_failures_total": int(node["hourwing_series_bounds_failures_total"]),
            "bounds_heap_bytes": int(node["hourwing_series_bounds_heap_bytes"]),
            "bounds_paged_bytes_total": int(node["hourwing_series_bounds_paged_bytes_total"]),
            "by_kind": {
                pk: {
                    metric: int(node[f'hourwing_pagefile_{metric}{{kind="{pk}"}}'])
                    for metric in PAGEFILE_KIND_METRICS
                }
                for pk in PAGE_KINDS
            },
        }
    for pk in PAGE_KINDS:
        kind_entry = {}
        for metric in PAGEFILE_KIND_METRICS:
            key = f'hourwing_pagefile_{metric}{{kind="{pk}"}}'
            if metric.endswith("_min"):
                vals = [int(node[key]) for node in raw_nodes if int(node[key]) > 0]
                kind_entry[metric] = min(vals) if vals else 0
            elif metric.endswith("_max"):
                kind_entry[metric] = max(int(node[key]) for node in raw_nodes)
            else:
                kind_entry[metric] = sum(int(node[key]) for node in raw_nodes)
        by_kind[pk] = kind_entry
    scrape_ms = round((time.monotonic() - t0) * 1000.0, 2)
    return raw_nodes, counters, by_kind, per_node_pagefile, scrape_ms


def capture_diag_snapshot(cluster, guard, round_idx: int, phase_tag: str, include_vmmap: bool):
    """Low-perturbation per-node snapshot with monotonic timestamps."""
    mono_start = time.monotonic()
    rss_mib = guard.sample()
    raw_nodes, counters, by_kind, per_node_pagefile, _ = collect_memory_counters(cluster)
    per_node = []
    procs = getattr(cluster, "procs", {})
    for (node_id, port), node_metrics, node_rss in zip(
        cluster.http.items(), raw_nodes, rss_mib
    ):
        proc = procs.get(node_id)
        pid = getattr(proc, "pid", None)
        entry = {
            "node": node_id,
            "port": port,
            "pid": pid,
            "rss_mib": node_rss,
            "live_fds": int(node_metrics.get("hourwing_pagefile_live_fds", 0)),
            "fd_limit": int(node_metrics.get("hourwing_pagefile_fd_limit", 0)),
            "touched_bytes": int(node_metrics.get("hourwing_identity_touched_bytes", 0)),
            "mapped_bytes": int(node_metrics.get("hourwing_identity_mapped_bytes", 0)),
            "label_heap_bytes": int(node_metrics.get("hourwing_label_index_heap_bytes", 0)),
            "label_active_heap_bytes": int(
                node_metrics.get("hourwing_label_index_active_heap_bytes", 0)
            ),
            "label_sealed_heap_bytes": int(
                node_metrics.get("hourwing_label_index_sealed_heap_bytes", 0)
            ),
            "label_meta_heap_bytes": int(
                node_metrics.get("hourwing_label_index_meta_heap_bytes", 0)
            ),
            "label_sealed_gens": int(
                node_metrics.get("hourwing_label_index_sealed_generations", 0)
            ),
            "staging_rows": int(
                node_metrics.get(
                    "hourwing_tablet_maintenance_pending_durable_staging_rows", 0
                )
            ),
            "compact_staging_rows": int(
                node_metrics.get("hourwing_storage_compact_staging_rows", 0)
            ),
        }
        if include_vmmap and pid is not None:
            entry["residency"] = process_residency_breakdown(pid)
        per_node.append(entry)
    return {
        "round": round_idx,
        "tag": phase_tag,
        "mono_s": round(mono_start, 6),
        "wall_unix_s": round(time.time(), 3),
        "capture_ms": round((time.monotonic() - mono_start) * 1000.0, 3),
        "rss_mib": rss_mib,
        "rss_total_mib": round(sum(rss_mib), 1),
        "per_node": per_node,
        "per_node_pagefile": per_node_pagefile,
        "counters": counters,
        "pagefile_by_kind": by_kind,
    }


def append_jsonl(path: Path, obj):
    with path.open("a") as f:
        f.write(json.dumps(obj, separators=(",", ":")) + "\n")
        f.flush()


def write_status(path: Path, obj):
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(obj, indent=2) + "\n")
    tmp.replace(path)


def build_block_index(waves):
    blocks = {}
    for w in waves:
        key = (w["first"], w["count"])
        blocks.setdefault(key, []).append((w["seconds"] * 1000, w["value_base"]))
    sorted_keys = sorted(blocks.keys())
    starts = []
    intervals = []
    for first, count in sorted_keys:
        if intervals and first < intervals[-1][1]:
            raise RuntimeError(
                f"overlapping ID blocks: {intervals[-1]} and {(first, first + count)}"
            )
        hist = sorted(blocks[(first, count)])
        if any(a[0] == b[0] for a, b in zip(hist, hist[1:])):
            raise RuntimeError(f"duplicate timestamp in block {(first, count)}")
        starts.append(first)
        intervals.append((first, first + count, hist))
    return starts, intervals


def verify_history_exact(ports, report):
    total = report["unique_ids"]
    groups = report["groups"]
    series_per_pod = report.get("series_per_pod")
    starts, intervals = build_block_index(report["waves"])

    def lookup(idx):
        pos = bisect_right(starts, idx) - 1
        if pos < 0:
            return None
        lo, hi, hist = intervals[pos]
        return hist if lo <= idx < hi else None

    checked = 0
    for group in range(groups):
        match = f'{METRIC}{{instance="{group}"}}'
        path = mixed.API + "/export?" + urlencode({"match[]": match})
        code, body = latency.get(ports[group % len(ports)], path, timeout=120)
        if code != 200:
            raise RuntimeError(f"export HTTP {code}: {body[:200]!r}")
        seen = set()
        for line in body.splitlines():
            row = json.loads(line)
            idx = int(row["metric"]["id"])
            if (
                not 0 <= idx < total
                or idx % groups != group
                or idx in seen
                or row["metric"] != churn.labels(idx, groups, series_per_pod)
            ):
                raise RuntimeError(
                    f"unexpected labels or duplicate ID {idx} in group {group}"
                )
            hist = lookup(idx)
            if (
                not hist
                or row["timestamps"] != [s for s, _ in hist]
                or row["values"] != [b + idx for _, b in hist]
                or any(type(v) not in (float, int) for v in row["values"])
            ):
                raise RuntimeError(f"wrong raw history for ID {idx}: {line[:240]!r}")
            seen.add(idx)
            checked += len(hist)
        expected_ids = len(range(group, total, groups))
        if len(seen) != expected_ids:
            raise RuntimeError(
                f"group {group}: expected {expected_ids} IDs, found {len(seen)}"
            )
    if checked != report["acknowledged_points"]:
        raise RuntimeError(
            f"checked {checked} points, expected {report['acknowledged_points']}"
        )
    return checked


def compute_export_groups(series, cold, rounds, num_probes, probe_ids, reuse_cold_ids):
    fresh_total = series + rounds * cold + num_probes * probe_ids
    total = series + cold + num_probes * probe_ids if reuse_cold_ids else fresh_total
    pair = series + cold
    points = (rounds + 1) * pair + num_probes * probe_ids

    def largest_group(g):
        def sz(n):
            return len(range(0, n, g))

        rot_largest = sz(fresh_total) + sz(pair) + (rounds - 1) * sz(series)
        fix_largest = sz(pair + num_probes * probe_ids) + rounds * sz(pair)
        return max(rot_largest, fix_largest)

    low, high = max(1, (points + EXPORT_POINTS - 1) // EXPORT_POINTS), fresh_total
    if largest_group(low) <= EXPORT_POINTS:
        return low, total, fresh_total, points
    while low < high:
        mid = (low + high) // 2
        if largest_group(mid) > EXPORT_POINTS:
            low = mid + 1
        else:
            high = mid
    return low, total, fresh_total, points


def write_wave(
    args, report, guard, writers, wave, value_base, due=None, span=None, deadline=None, timings=None
):
    ports = list(guard.cluster.http.values())
    entry = dict(wave._asdict(), value_base=value_base, acknowledged=0)
    report["waves"].append(entry)
    pending = deque()

    def collect():
        count, total_ms, http_ms = pending.popleft().result()
        if timings is not None:
            timings.append((total_ms, http_ms))
        entry["acknowledged"] += count
        report["acknowledged_points"] += count

    begin = time.monotonic()
    end = wave.first + wave.count
    for idx_num, start in enumerate(range(wave.first, end, args.batch)):
        if len(pending) == args.writers:
            collect()
        target = (
            due + (start - wave.first) * (span or args.period) / wave.count
            if due is not None
            else begin
        )
        guard.pause(target - time.monotonic())
        indices = range(start, min(start + args.batch, end))
        pending.append(
            writers.submit(
                churn.write_batch,
                ports[idx_num % len(ports)],
                indices,
                report["groups"],
                wave.seconds,
                value_base,
                args.series_per_pod,
                target,
            )
        )
    while pending:
        collect()
    finish = time.monotonic()
    entry["elapsed_s"] = round(finish - begin, 6)
    entry["wall_unix_s"] = round(time.time(), 3)
    entry["mono_finish_s"] = round(finish, 6)
    if due is not None:
        lag = finish - (deadline if deadline is not None else due + args.period)
        entry.update(
            lag_ms=max(0.0, lag * 1000.0),
            missed_deadline=lag > 0,
            start_lag_ms=max(0.0, (begin - due) * 1000.0),
        )
    entry["rss_mib"] = guard.sample()
    return entry


def summarize_phase(node_rows, band, cold_ids=None, rounds_per_window=120):
    trend = capacity.rss_trend(node_rows, cold_ids)
    trend["plateau"] = trend["tail_span_mib"] <= band if trend["tail_rounds"] >= 4 else None
    totals = trend["round_end_mib"]
    windows = []
    for w_idx in range(0, len(totals), rounds_per_window):
        chunk = totals[w_idx : w_idx + rounds_per_window]
        windows.append(
            {
                "window": (w_idx // rounds_per_window) + 1,
                "first_round": w_idx + 1,
                "last_round": w_idx + len(chunk),
                "count": len(chunk),
                "min_mib": min(chunk),
                "median_mib": round(statistics.median(chunk), 2),
                "max_mib": max(chunk),
                "span_mib": round(max(chunk) - min(chunk), 1),
            }
        )
    trend["window_blocks"] = windows
    return trend


def audit_exact(report, guard, name, expected_points):
    cluster = guard.cluster
    with churn.stage(report, name) as entry:
        if report["acknowledged_points"] != expected_points:
            raise RuntimeError(
                f"expected {expected_points} acknowledged points in {name}, got {report['acknowledged_points']}"
            )
        entry["pairs"] = online.verify_replicas(cluster, churn.wait_ready(guard))
        node_items = sorted(cluster.http.items())
        if len(node_items) != 3:
            raise RuntimeError(f"audit {name} requires 3 nodes, got {len(node_items)}")
        ports = [port for _, port in node_items]
        metrics = [latency.metrics(port) for port in ports]
        capacity.check_metrics(report, cluster, metrics, name)
        entry["active"] = [int(m["hourwing_active_series"]) for m in metrics]
        entry["directory"] = [int(m["hourwing_series_directory_entries"]) for m in metrics]
        entry["directory_paged_series"] = [
            int(m["hourwing_identity_directory_paged_series"]) for m in metrics
        ]
        entry["allocator_paged_series"] = [
            int(m["hourwing_identity_allocator_paged_series"]) for m in metrics
        ]
        entry["mapped_bytes"] = [int(m["hourwing_identity_mapped_bytes"]) for m in metrics]
        entry["page_failures_total"] = [
            int(m["hourwing_identity_page_failures_total"]) for m in metrics
        ]
        entry["bounds_failures_total"] = [
            int(m["hourwing_series_bounds_failures_total"]) for m in metrics
        ]
        entry["bounds_files_created_total"] = [
            int(m["hourwing_series_bounds_files_created_total"]) for m in metrics
        ]
        entry["maintenance_failed"] = [
            int(m["hourwing_tablet_maintenance_failed"]) for m in metrics
        ]
        entry["pids"] = [
            getattr(cluster.procs.get(nid), "pid", None) for nid, _ in node_items
        ]
        if any(entry["page_failures_total"]):
            raise RuntimeError(f"identity paging failure in {name}: {entry['page_failures_total']}")
        if any(entry["bounds_failures_total"]):
            raise RuntimeError(f"series bounds failure in {name}: {entry['bounds_failures_total']}")
        if (
            sum(entry["active"]) != report["series"]
            or sum(entry["directory"]) != 2 * report["unique_ids"]
            or any(entry["maintenance_failed"])
        ):
            raise RuntimeError(
                f"cardinality or maintenance failure in {name}: active={entry['active']} "
                f"dir={entry['directory']} maint={entry['maintenance_failed']}"
            )
        entry["verified_points"] = verify_history_exact(ports, report)
        entry["rss_mib"] = guard.sample()
        entry["disk_bytes"] = {
            str(n): latency.du_bytes(cluster.work / f"data-{n}") for n in cluster.http
        }


def should_diag_round(round_1based: int, args, diag_set: set) -> bool:
    if args.diag_off:
        return False
    if round_1based in diag_set:
        return True
    if args.diag_every > 0 and (round_1based == 1 or round_1based % args.diag_every == 0):
        return True
    return False


def run_soak(args):
    num_probes = args.num_probes
    probe_ids = min(1000, args.series, args.cold_per_period)
    groups, unique_ids, fresh_total, planned_points = compute_export_groups(
        args.series,
        args.cold_per_period,
        args.rounds,
        num_probes,
        probe_ids,
        args.reuse_cold_ids,
    )
    if fresh_total * (2 * args.rounds + num_probes + 5) > 2**53:
        raise ValueError("sample values would exceed exact float64 integers")

    diag_rounds = set()
    if args.diag_rounds:
        for tok in args.diag_rounds.split(","):
            tok = tok.strip()
            if "-" in tok:
                lo, hi = tok.split("-", 1)
                diag_rounds.update(range(int(lo), int(hi) + 1))
            elif tok:
                diag_rounds.add(int(tok))
    diag_offsets_ms = [
        int(x.strip()) for x in args.diag_offsets_ms.split(",") if x.strip()
    ]

    report = dict(
        mode="fixed" if args.reuse_cold_ids else "rotating",
        diag_enabled=not args.diag_off,
        diag_every=args.diag_every,
        diag_offsets_ms=diag_offsets_ms,
        reuse_cold_ids=args.reuse_cold_ids,
        series=args.series,
        cold_per_period=args.cold_per_period,
        rounds=args.rounds,
        period=args.period,
        cold_gap_s=args.cold_gap_s,
        batch=args.batch,
        writers=args.writers,
        plateau_mib=args.plateau_mib,
        node_target_mib=args.node_target_mib,
        rss_mib=args.rss_mib,
        reserve_disk_mib=args.reserve_disk_mib,
        swap_growth_mib=args.swap_growth_mib,
        num_probes=num_probes,
        probe_ids=probe_ids,
        probe_mode="real_2h_wall_clock" if not args.quick_probe else "quick_expiry_sanity",
        skip_audits=bool(args.skip_audits),
        formal_eligible=(not args.quick_probe) and (not args.skip_audits),
        bench_dir=str(BOUND_BENCH_DIR) if BOUND_BENCH_DIR is not None else None,
        binary_path=str(args.binary.resolve()),
        source_head=args.source_head,
        tracked_diff_sha256=args.tracked_diff_sha256,
        process_generations={},
        restarts_completed=0,
        overdue_rounds=0,
        unique_ids=unique_ids,
        fresh_total_ids=fresh_total,
        planned_points=planned_points,
        groups=groups,
        tenant_cap_per_primary=max(2_000_000, fresh_total),
        acknowledged_points=0,
        stages={},
        waves=[],
        window_probes=[],
        memory=None,
        hot_memory=None,
        **capacity.result_fields(),
    )

    progress_path = args.out.with_name(args.out.stem + "-progress.jsonl")
    diag_path = args.out.with_name(args.out.stem + "-diag.jsonl")
    status_path = args.out.with_name(args.out.stem + "-status.json")
    if args.out.exists():
        raise FileExistsError(f"refusing to overwrite existing receipt: {args.out}")
    progress_path.unlink(missing_ok=True)
    diag_path.unlink(missing_ok=True)

    digest = hashlib.sha256()
    with args.binary.open("rb") as f:
        for chunk in iter(lambda: f.read(capacity.MIB), b""):
            digest.update(chunk)
    report["binary_sha256"] = digest.hexdigest()

    args.out.parent.mkdir(parents=True, exist_ok=True)
    tmp_base = Path(args.work_parent) if args.work_parent else None
    if tmp_base:
        tmp_base.mkdir(parents=True, exist_ok=True)

    with args.out.open("x") as output:
        try:
            with tempfile.TemporaryDirectory(
                prefix=f"hw-w1b-diag-{report['mode']}-", dir=tmp_base
            ) as tmpdir:
                work = Path(tmpdir)
                report["host_start"] = host_snapshot(work)
                cluster = churn.local_cluster(work, args, report)
                guard = churn.Guard(args, cluster, report)
                wave_seq = 0

                def next_base():
                    nonlocal wave_seq
                    b = wave_seq * fresh_total
                    wave_seq += 1
                    return b

                with ThreadPoolExecutor(args.writers) as writers:
                    with churn.running(report, guard, "fresh"):
                        report["process_generations"]["fresh"] = {
                            "pids": {
                                str(n): p.pid for n, p in sorted(cluster.procs.items())
                            }
                        }
                        with churn.stage(report, "soak") as soak_stage:
                            start_wall = int(time.time())
                            epoch = time.monotonic()
                            oldest_cold = (
                                start_wall - 3 * 3600 - (args.rounds - 1) * args.cold_gap_s
                            )
                            report["start_wall_unix_s"] = start_wall
                            report["oldest_cold_unix_s"] = oldest_cold
                            probe_base_id = args.series + (
                                args.cold_per_period
                                if args.reuse_cold_ids
                                else args.rounds * args.cold_per_period
                            )

                            timings = []
                            prev_hot_ts = start_wall - 1
                            hot_rss_rows = []
                            cold_rss_rows = []
                            active_probe = None
                            probes_launched = 0
                            rounds_per_window = max(1, int(round(WINDOW_S / args.period)))

                            for g in range(args.rounds):
                                r_num = g + 1
                                is_diag = should_diag_round(r_num, args, diag_rounds)
                                period_start = epoch + g * args.period
                                period_deadline = period_start + args.period
                                split = period_start + args.period * args.series / (
                                    args.series + args.cold_per_period
                                )

                                if active_probe is not None and not active_probe["expired"]:
                                    exp_boundary = active_probe["expected_expires_unix_s"]
                                    if time.time() >= exp_boundary - BUCKET_S:
                                        read_start = time.time()
                                        cur_active = churn.active_counts(cluster)
                                        read_end = time.time()
                                        if read_end < exp_boundary:
                                            # Before natural sample_ts+7200s minute-aligned boundary:
                                            # probe MUST still be active; dropping early is a bug!
                                            if sum(cur_active) == args.series:
                                                if not args.quick_probe:
                                                    raise RuntimeError(
                                                        f"probe_w{active_probe['window']} expired BEFORE "
                                                        f"natural boundary: read_end={read_end:.3f} < "
                                                        f"expected_expires_unix_s={exp_boundary}"
                                                    )
                                            else:
                                                active_probe["pre_expiry_active_check"] = {
                                                    "read_start_unix_s": round(read_start, 3),
                                                    "read_end_unix_s": round(read_end, 3),
                                                    "active": cur_active,
                                                }
                                        elif read_start >= exp_boundary and sum(cur_active) == args.series:
                                            lived = round(
                                                read_start - active_probe["written_unix_s"], 3
                                            )
                                            sample_lived = round(
                                                read_start - active_probe["sample_unix_s"], 3
                                            )
                                            active_probe["after"] = cur_active
                                            active_probe["expired_read_start_unix_s"] = round(
                                                read_start, 3
                                            )
                                            active_probe["expired_read_end_unix_s"] = round(
                                                read_end, 3
                                            )
                                            active_probe["expired_observed_unix_s"] = round(
                                                read_end, 3
                                            )
                                            active_probe["expired_at_round"] = g
                                            active_probe["lived_s"] = lived
                                            active_probe["sample_lived_s"] = sample_lived
                                            active_probe["expired"] = True

                                guard.pause(period_start - time.monotonic())
                                if is_diag:
                                    append_jsonl(
                                        diag_path,
                                        capture_diag_snapshot(
                                            cluster, guard, r_num, "pre_hot", False
                                        ),
                                    )

                                hot_ts = max(int(time.time()), prev_hot_ts + 1)
                                prev_hot_ts = hot_ts
                                hot_wave = churn.Wave("hot", 0, args.series, hot_ts)
                                hot_entry = write_wave(
                                    args,
                                    report,
                                    guard,
                                    writers,
                                    hot_wave,
                                    next_base(),
                                    due=period_start,
                                    span=split - period_start,
                                    deadline=period_deadline,
                                    timings=timings,
                                )
                                hot_entry["round_index"] = r_num
                                hot_entry["wall_unix_s"] = round(time.time(), 3)
                                hot_rss_rows.append(hot_entry["rss_mib"])
                                (
                                    hot_raw_nodes,
                                    hot_counters,
                                    hot_by_kind,
                                    hot_per_node_pf,
                                    hot_scrape_ms,
                                ) = collect_memory_counters(cluster)
                                capacity.check_metrics(
                                    report, cluster, hot_raw_nodes, f"hot_{r_num}"
                                )
                                hot_entry["memory_counters"] = hot_counters
                                hot_entry["pagefile_by_kind"] = hot_by_kind
                                hot_entry["per_node_pagefile"] = hot_per_node_pf
                                hot_entry["diag_scrape_ms"] = hot_scrape_ms
                                if hot_entry.get("lag_ms", 0):
                                    report["overdue_rounds"] += 1

                                if is_diag:
                                    hot_ack_mono = time.monotonic()
                                    append_jsonl(
                                        diag_path,
                                        capture_diag_snapshot(
                                            cluster,
                                            guard,
                                            r_num,
                                            "hot_ack",
                                            args.diag_vmmap,
                                        ),
                                    )
                                    for off_ms in diag_offsets_ms:
                                        target_t = hot_ack_mono + off_ms / 1000.0
                                        if target_t >= split - 0.25:
                                            break
                                        sleep_s = target_t - time.monotonic()
                                        if sleep_s > 0:
                                            guard.pause(sleep_s)
                                        append_jsonl(
                                            diag_path,
                                            capture_diag_snapshot(
                                                cluster,
                                                guard,
                                                r_num,
                                                f"hot_ack_plus_{off_ms}ms",
                                                False,
                                            ),
                                        )

                                guard.pause(split - time.monotonic())
                                if is_diag:
                                    append_jsonl(
                                        diag_path,
                                        capture_diag_snapshot(
                                            cluster, guard, r_num, "pre_cold", False
                                        ),
                                    )

                                cold_first = (
                                    args.series
                                    if args.reuse_cold_ids
                                    else args.series + g * args.cold_per_period
                                )
                                cold_ts = oldest_cold + g * args.cold_gap_s
                                cold_wave = churn.Wave(
                                    "cold", cold_first, args.cold_per_period, cold_ts
                                )
                                cold_entry = write_wave(
                                    args,
                                    report,
                                    guard,
                                    writers,
                                    cold_wave,
                                    next_base(),
                                    due=split,
                                    span=period_deadline - split,
                                    deadline=period_deadline,
                                    timings=timings,
                                )
                                cold_entry["round_index"] = r_num
                                cold_entry["wall_unix_s"] = round(time.time(), 3)
                                cold_rss_rows.append(cold_entry["rss_mib"])

                                (
                                    raw_nodes,
                                    counters,
                                    by_kind,
                                    per_node_pf,
                                    cold_scrape_ms,
                                ) = collect_memory_counters(cluster)
                                capacity.check_metrics(
                                    report, cluster, raw_nodes, f"cold_{r_num}"
                                )
                                cold_entry["memory_counters"] = counters
                                cold_entry["pagefile_by_kind"] = by_kind
                                cold_entry["per_node_pagefile"] = per_node_pf
                                cold_entry["diag_scrape_ms"] = cold_scrape_ms
                                if cold_entry.get("lag_ms", 0):
                                    report["overdue_rounds"] += 1

                                if is_diag:
                                    append_jsonl(
                                        diag_path,
                                        capture_diag_snapshot(
                                            cluster,
                                            guard,
                                            r_num,
                                            "cold_ack",
                                            args.diag_vmmap,
                                        ),
                                    )

                                if probes_launched < num_probes and (
                                    active_probe is None or active_probe["expired"]
                                ):
                                    cur_active = churn.active_counts(cluster)
                                    if sum(cur_active) == args.series:
                                        p_idx = probes_launched
                                        p_first = probe_base_id + p_idx * probe_ids
                                        if args.quick_probe:
                                            exp_s = (
                                                int(time.time() + 15) // BUCKET_S + 1
                                            ) * BUCKET_S
                                            p_ts = exp_s - WINDOW_S
                                        else:
                                            p_ts = int(time.time())
                                            exp_s = (
                                                (p_ts + WINDOW_S + BUCKET_S - 1) // BUCKET_S
                                            ) * BUCKET_S
                                        p_wave = churn.Wave(
                                            f"probe_w{p_idx + 1}", p_first, probe_ids, p_ts
                                        )
                                        p_entry = write_wave(
                                            args, report, guard, writers, p_wave, next_base()
                                        )
                                        before_active = churn.active_counts(cluster)
                                        p_rec = {
                                            "window": p_idx + 1,
                                            "injected_at_round": r_num,
                                            "first": p_first,
                                            "count": probe_ids,
                                            "sample_unix_s": p_ts,
                                            "written_unix_s": round(time.time(), 3),
                                            "expected_expires_unix_s": exp_s,
                                            "baseline": cur_active,
                                            "before": before_active,
                                            "after": None,
                                            "expired_observed_unix_s": None,
                                            "expired_at_round": None,
                                            "lived_s": None,
                                            "expired": False,
                                            "wave_elapsed_s": p_entry["elapsed_s"],
                                        }
                                        if sum(before_active) != args.series + probe_ids:
                                            raise RuntimeError(
                                                f"probe_w{p_idx + 1} did not increment active series: {before_active}"
                                            )
                                        report["window_probes"].append(p_rec)
                                        active_probe = p_rec
                                        probes_launched += 1

                                tot_cold = round(sum(cold_entry["rss_mib"]), 1)
                                tot_hot = round(sum(hot_entry["rss_mib"]), 1)
                                tail_n = max(1, len(cold_rss_rows) // 2)
                                tail_vals = [
                                    round(sum(r), 1) for r in cold_rss_rows[-tail_n:]
                                ]
                                cur_tail_span = round(max(tail_vals) - min(tail_vals), 1)
                                rec = {
                                    "round": r_num,
                                    "of": args.rounds,
                                    "wall_unix_s": round(time.time(), 3),
                                    "elapsed_s": round(time.monotonic() - epoch, 2),
                                    "hot_rss_mib": hot_entry["rss_mib"],
                                    "hot_total_mib": tot_hot,
                                    "cold_rss_mib": cold_entry["rss_mib"],
                                    "cold_total_mib": tot_cold,
                                    "gap_mib": round(tot_hot - tot_cold, 1),
                                    "cur_tail_span_mib": cur_tail_span,
                                    "hot_lag_ms": round(hot_entry["lag_ms"], 3),
                                    "cold_lag_ms": round(cold_entry["lag_ms"], 3),
                                    "active_series": counters.get("hourwing_active_series"),
                                    "directory_entries": counters.get(
                                        "hourwing_series_directory_entries"
                                    ),
                                    "l1_parts": counters.get("hourwing_storage_l1_parts"),
                                    "label_paged_images": counters.get(
                                        "hourwing_label_index_paged_images"
                                    ),
                                    "label_active_heap_bytes": counters.get(
                                        "hourwing_label_index_active_heap_bytes"
                                    ),
                                    "label_sealed_heap_bytes": counters.get(
                                        "hourwing_label_index_sealed_heap_bytes"
                                    ),
                                    "label_meta_heap_bytes": counters.get(
                                        "hourwing_label_index_meta_heap_bytes"
                                    ),
                                    "live_fds": counters.get("hourwing_pagefile_live_fds"),
                                    "touched_bytes": counters.get(
                                        "hourwing_identity_touched_bytes"
                                    ),
                                    "swap_used_mib": capacity.swap_mib(),
                                }
                                append_jsonl(progress_path, rec)
                                if r_num % 10 == 0 or g == 0 or r_num == args.rounds:
                                    write_status(
                                        status_path,
                                        {
                                            "mode": report["mode"],
                                            "diag_enabled": not args.diag_off,
                                            "round": r_num,
                                            "total_rounds": args.rounds,
                                            "elapsed_s": rec["elapsed_s"],
                                            "cold_total_mib": tot_cold,
                                            "hot_total_mib": tot_hot,
                                            "cur_tail_span_mib": cur_tail_span,
                                            "plateau_mib": args.plateau_mib,
                                            "host": host_snapshot(work),
                                        },
                                    )

                            guard.pause(epoch + args.rounds * args.period - time.monotonic())
                            soak_stage["wall_elapsed_s"] = round(time.monotonic() - epoch, 3)
                            report["ack_samples_s"] = round(
                                report["acknowledged_points"]
                                / max(0.001, time.monotonic() - epoch),
                                2,
                            )
                            report["timed_writes"] = dict(
                                count=len(timings),
                                scheduled_to_ack=mixed.percentiles([t for t, _ in timings]),
                                http=mixed.percentiles([t for _, t in timings]),
                            )
                            report["within_deadlines"] = not any(
                                w.get("missed_deadline") for w in report["waves"]
                            )
                            report["overdue_rounds"] = sum(
                                1 for w in report["waves"] if w.get("missed_deadline")
                            )
                            report["memory"] = summarize_phase(
                                cold_rss_rows,
                                args.plateau_mib,
                                None if args.reuse_cold_ids else args.cold_per_period,
                                rounds_per_window=rounds_per_window,
                            )
                            report["hot_memory"] = summarize_phase(
                                hot_rss_rows,
                                args.plateau_mib,
                                None if args.reuse_cold_ids else args.cold_per_period,
                                rounds_per_window=rounds_per_window,
                            )

                        if not args.skip_audits:
                            with churn.stage(report, "final_probe_expiry") as exp_stage:
                                if probes_launched != num_probes:
                                    raise RuntimeError(
                                        f"expected {num_probes} window probes, only launched {probes_launched}"
                                    )
                                if active_probe is not None and not active_probe["expired"]:
                                    wait_until = (
                                        max(
                                            time.time(),
                                            active_probe["expected_expires_unix_s"],
                                        )
                                        + 300
                                    )
                                    while time.time() < wait_until:
                                        read_start = time.time()
                                        cur_active = churn.active_counts(cluster)
                                        read_end = time.time()
                                        if (
                                            read_start
                                            >= active_probe["expected_expires_unix_s"]
                                            and sum(cur_active) == args.series
                                        ):
                                            active_probe["after"] = cur_active
                                            active_probe["expired_read_start_unix_s"] = round(
                                                read_start, 3
                                            )
                                            active_probe["expired_read_end_unix_s"] = round(
                                                read_end, 3
                                            )
                                            active_probe["expired_observed_unix_s"] = round(
                                                read_end, 3
                                            )
                                            active_probe["expired_at_round"] = args.rounds
                                            active_probe["lived_s"] = round(
                                                read_start - active_probe["written_unix_s"], 3
                                            )
                                            active_probe["sample_lived_s"] = round(
                                                read_start - active_probe["sample_unix_s"], 3
                                            )
                                            active_probe["expired"] = True
                                            break
                                        guard.pause(1.0)
                                    if not active_probe["expired"]:
                                        raise RuntimeError(
                                            f"final probe_w{active_probe['window']} did not expire"
                                        )
                                exp_stage["probes_expired"] = sum(
                                    1 for p in report["window_probes"] if p["expired"]
                                )
                                exp_stage["active"] = churn.active_counts(cluster)

                            pre_late_points = planned_points - (
                                args.series + args.cold_per_period
                            )
                            audit_exact(report, guard, "live", pre_late_points)

                    if not args.skip_audits:
                        with churn.running(report, guard, "restart"):
                            report["process_generations"]["restart"] = {
                                "pids": {
                                    str(n): p.pid for n, p in sorted(cluster.procs.items())
                                }
                            }
                            audit_exact(report, guard, "restarted", pre_late_points)
                            report["restarts_completed"] += 1
                            with churn.stage(report, "late_writes"):
                                for lw in churn.late_waves(
                                    args.series, oldest_cold, args.cold_per_period
                                ):
                                    write_wave(args, report, guard, writers, lw, next_base())
                            audit_exact(report, guard, "late_live", planned_points)

                        with churn.running(report, guard, "late_restart"):
                            report["process_generations"]["late_restart"] = {
                                "pids": {
                                    str(n): p.pid for n, p in sorted(cluster.procs.items())
                                }
                            }
                            audit_exact(report, guard, "late_restarted", planned_points)
                            report["restarts_completed"] += 1

                report["host_end"] = host_snapshot(work)

            if report["memory"]["plateau"] is not True:
                report["failure_reasons"].append(
                    f"cold-end RSS tail band exceeded (> {args.plateau_mib} MiB)"
                )
            if report["hot_memory"]["plateau"] is not True:
                report["failure_reasons"].append(
                    f"hot-end RSS tail band exceeded (> {args.plateau_mib} MiB)"
                )
            report["completed"] = True
        except BaseException as exc:
            report["error"] = f"{type(exc).__name__}: {exc}"
            raise
        finally:
            capacity.finish_report(report)
            json.dump(report, output, indent=2)
            output.write("\n")
            write_status(
                status_path,
                {
                    "mode": report["mode"],
                    "completed": report["completed"],
                    "passed": report["passed"],
                    "failure_reasons": report["failure_reasons"],
                    "error": report.get("error"),
                    "cold_tail_span_mib": (report["memory"] or {}).get("tail_span_mib"),
                    "hot_tail_span_mib": (report["hot_memory"] or {}).get("tail_span_mib"),
                    "plateau_mib": args.plateau_mib,
                },
            )


def main():
    p = argparse.ArgumentParser(description="W1(b) diagnostic soak runner (§5.0)")
    p.add_argument("--binary", type=Path, required=True)
    p.add_argument(
        "--bench-dir",
        type=Path,
        default=Path(__file__).resolve().parent,
        help="Candidate bench/product-path directory (defaults to this script's directory)",
    )
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--work-parent", type=Path, default=None)
    p.add_argument("--series", type=int, default=90_000)
    p.add_argument("--cold-per-period", type=int, default=10_000)
    p.add_argument("--rounds", type=int, default=368)
    p.add_argument("--period", type=float, default=60.0)
    p.add_argument("--cold-gap-s", type=int, default=3600)
    p.add_argument("--batch", type=int, default=10_000)
    p.add_argument("--writers", type=int, default=2)
    p.add_argument("--series-per-pod", type=int, default=None)
    p.add_argument("--reuse-cold-ids", action="store_true")
    p.add_argument("--num-probes", type=int, default=3)
    p.add_argument("--quick-probe", action="store_true")
    p.add_argument("--plateau-mib", type=float, default=64.0)
    p.add_argument("--node-target-mib", type=int, default=256)
    p.add_argument("--rss-mib", type=int, default=4096)
    p.add_argument("--reserve-disk-mib", type=int, default=12288)
    p.add_argument("--swap-growth-mib", type=int, default=128)
    p.add_argument("--diag-off", action="store_true", help="Disable diagnostic snapshots for A/A")
    p.add_argument("--diag-every", type=int, default=20, help="Capture diag snapshots every N rounds")
    p.add_argument(
        "--diag-rounds",
        type=str,
        default="1,46,99,151,185,204-206,257,310-312,318,324,330,337,351,355-365,368",
        help="Comma-separated rounds or ranges (e.g. 310-312,351,355-365) for diagnostic capture",
    )
    p.add_argument(
        "--diag-offsets-ms",
        type=str,
        default="10,50,250,1000",
        help="Post-hot-ACK offset snapshots in milliseconds",
    )
    p.add_argument(
        "--diag-vmmap",
        action="store_true",
        help="Collect macOS vmmap -summary / Linux smaps_rollup at hot_ack and cold_ack on diag rounds",
    )
    p.add_argument(
        "--source-head",
        type=str,
        default=None,
        help="Optional 40-char git HEAD provenance recorded in receipt",
    )
    p.add_argument(
        "--tracked-diff-sha256",
        type=str,
        default=None,
        help="Optional 64-char tracked_diff_sha256 provenance recorded in receipt",
    )
    p.add_argument(
        "--skip-audits",
        action="store_true",
        help="Skip restart/export audits for short diagnostic-only runs",
    )
    args = p.parse_args()
    bind_bench_dir(args.bench_dir)
    run_soak(args)


if __name__ == "__main__":
    main()

#!/usr/bin/env python3
"""W3 distributed alerting query benchmarks, mixed-version checks, and isolation probes.

Subcommands:
  bytes      W3(a): cross-node peer read body bytes and parity (W3 pushdown vs baseline).
  mixed      W3(b): sustained mixed-load write protection at equal completed query work.
  freshness  W3(d): continuous churn alerting with independent ledger, freshness, and
                    deadline hit rate (Hourwing W3 vs Hourwing ordinary vs VictoriaMetrics).
  compat     W3(e): forward/reverse mixed-version rolling upgrade compatibility.
  isolation  W3(e): live multi-tenant fair queuing (429 isolation) and disconnect cancel.
"""
from __future__ import annotations

import argparse
import base64
from concurrent.futures import ThreadPoolExecutor
from contextlib import suppress
import hashlib
import http.client
import importlib.util
import json
import math
from pathlib import Path
import socket
import statistics
import sys
import tempfile
import threading
import time
from urllib.parse import urlencode

HERE = Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))

from wire import write_payload  # noqa: E402


def _load(name: str, filename: str):
    spec = importlib.util.spec_from_file_location(name, HERE / filename)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


ql = _load("hw_alerts_ql", "query-latency.py")
cb = _load("hw_alerts_cb", "churn-bench.py")

ROUTE = "/r/large"
HW_API = f"{ROUTE}/api/v1"
VM_API = "/select/0/prometheus/api/v1"
SCRAPE_S = 15
WINDOW_S = 300
SERVICES = ("api", "billing", "checkout", "search")
STATUSES = ("200", "500")
LE_BUCKETS = (("0.1", 0.1), ("0.5", 0.5), ("1.0", 1.0), ("+Inf", math.inf))

PEER_BYTE_KEYS = (
    'hourwing_peer_read_body_bytes_total{kind="partial"}',
    'hourwing_peer_read_body_bytes_total{kind="raw"}',
    'hourwing_peer_read_body_bytes_total{kind="verify"}',
)


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def percentile(values: list[float], p: float) -> float:
    if not values:
        return 0.0
    xs = sorted(values)
    idx = min(len(xs) - 1, max(0, int(math.ceil(len(xs) * p) - 1)))
    return round(xs[idx], 3)


def summarize_ms(values: list[float]) -> dict:
    if not values:
        return {"count": 0, "p50_ms": 0.0, "p95_ms": 0.0, "p99_ms": 0.0, "max_ms": 0.0}
    return {
        "count": len(values),
        "p50_ms": percentile(values, 0.50),
        "p95_ms": percentile(values, 0.95),
        "p99_ms": percentile(values, 0.99),
        "max_ms": round(max(values), 3),
    }


# ---------------------------------------------------------------------------
# Independent PromQL 3.16 Reference Ledger (pure Python, zero engine dependency)
# ---------------------------------------------------------------------------

def promql_extrapolated(
    samples: list[tuple[int, float]],
    window_start_s: int,
    window_end_s: int,
    *,
    is_counter: bool,
    is_rate: bool,
) -> float | None:
    """Exact Prometheus 3.16 rate/increase/delta extrapolation over (window_start_s, window_end_s]."""
    win = [(t, v) for (t, v) in samples if window_start_s < t <= window_end_s]
    if len(win) < 2:
        return None
    first_t, first_v = win[0]
    last_t, last_v = win[-1]
    interval = float(last_t - first_t)
    if interval <= 0.0:
        return None
    result = last_v - first_v
    if is_counter:
        prev_v = first_v
        for _, cur_v in win[1:]:
            if cur_v < prev_v:
                result += prev_v
            prev_v = cur_v
    average = interval / float(len(win) - 1)
    threshold = average * 1.1
    to_start = float(first_t - window_start_s)
    to_end = float(window_end_s - last_t)
    if to_start >= threshold:
        to_start = average / 2.0
    if to_end >= threshold:
        to_end = average / 2.0
    if is_counter and result > 0.0 and first_v >= 0.0:
        to_start = min(to_start, interval * (first_v / result))
    factor = (interval + to_start + to_end) / interval
    if is_rate:
        factor /= float(window_end_s - window_start_s)
    return result * factor


def promql_classic_histogram_quantile(q: float, buckets: list[tuple[float, float]]) -> float:
    """Exact Prometheus classic histogram_quantile interpolation over sorted (le_bound, count)."""
    if q < 0.0:
        return -math.inf
    if q > 1.0:
        return math.inf
    if len(buckets) < 2:
        return math.nan
    ordered = sorted(buckets, key=lambda pair: pair[0])
    if not math.isinf(ordered[-1][0]) or ordered[-1][0] < 0:
        return math.nan
    # Enforce monotonicity across buckets (Prometheus ensureMonotonic).
    repaired: list[tuple[float, float]] = []
    running_max = ordered[0][1]
    for bound, count in ordered:
        if count > running_max:
            running_max = count
        repaired.append((bound, running_max))
    total = repaired[-1][1]
    if total == 0.0:
        return math.nan
    rank = q * total
    idx = 0
    while idx < len(repaired) - 1 and repaired[idx][1] < rank:
        idx += 1
    if idx == len(repaired) - 1:
        return repaired[-2][0]
    if idx == 0 and repaired[0][0] <= 0.0:
        return repaired[0][0]
    bucket_start = 0.0 if idx == 0 else repaired[idx - 1][0]
    bucket_end = repaired[idx][0]
    count = repaired[idx][1]
    if idx > 0:
        count -= repaired[idx - 1][1]
        rank -= repaired[idx - 1][1]
    if count <= 0.0:
        return bucket_end
    return bucket_start + (bucket_end - bucket_start) * (rank / count)


class AlertLedger:
    """Independent client-side ground truth ledger for alerting queries under series churn."""

    def __init__(self) -> None:
        # metric_name -> {tuple(sorted(labels.items())): [(ts_s, val), ...]}
        self.series: dict[str, dict[tuple[tuple[str, str], ...], list[tuple[int, float]]]] = {}

    def record(self, rows: list[tuple[dict[str, str], int, float]]) -> None:
        for labels, ts_s, value in rows:
            metric = labels["__name__"]
            key = tuple(sorted(labels.items()))
            pts = self.series.setdefault(metric, {}).setdefault(key, [])
            if pts and pts[-1][0] == ts_s:
                pts[-1] = (ts_s, value)
            else:
                pts.append((ts_s, value))

    def _matching(
        self, metric: str, eq_filters: dict[str, str]
    ) -> list[tuple[dict[str, str], list[tuple[int, float]]]]:
        out = []
        for key, pts in self.series.get(metric, {}).items():
            lbl = dict(key)
            if all(lbl.get(k) == v for k, v in eq_filters.items()):
                out.append((lbl, pts))
        return out

    def expected_sum_rate(
        self,
        metric: str,
        eq_filters: dict[str, str],
        by_labels: tuple[str, ...],
        eval_s: int,
        window_s: int = WINDOW_S,
        *,
        is_rate: bool = True,
    ) -> dict[tuple[tuple[str, str], ...], float]:
        groups: dict[tuple[tuple[str, str], ...], float] = {}
        start_s = eval_s - window_s
        for lbl, pts in self._matching(metric, eq_filters):
            val = promql_extrapolated(pts, start_s, eval_s, is_counter=True, is_rate=is_rate)
            if val is None:
                continue
            gkey = tuple(sorted((k, lbl[k]) for k in by_labels if k in lbl))
            groups[gkey] = groups.get(gkey, 0.0) + val
        return groups

    def expected_histogram_quantile(
        self,
        q: float,
        metric: str,
        eq_filters: dict[str, str],
        by_labels: tuple[str, ...],
        eval_s: int,
        window_s: int = WINDOW_S,
        *,
        is_rate: bool = True,
        scale: float = 1.0,
        round_to: float | None = None,
    ) -> dict[tuple[tuple[str, str], ...], float]:
        sum_by = tuple(sorted(set(by_labels) | {"le"}))
        bucket_sums = self.expected_sum_rate(
            metric, eq_filters, sum_by, eval_s, window_s, is_rate=is_rate
        )
        per_group: dict[tuple[tuple[str, str], ...], list[tuple[float, float]]] = {}
        for gkey, val in bucket_sums.items():
            gdict = dict(gkey)
            le_raw = gdict.pop("le")
            bound = math.inf if le_raw == "+Inf" else float(le_raw)
            outer_key = tuple(sorted(gdict.items()))
            per_group.setdefault(outer_key, []).append((bound, val))
        out: dict[tuple[tuple[str, str], ...], float] = {}
        for outer_key, buckets in per_group.items():
            qv = promql_classic_histogram_quantile(q, buckets) * scale
            if round_to is not None and math.isfinite(qv):
                qv = math.floor(qv / round_to + 0.5) * round_to
            out[outer_key] = qv
        return out

    def expected_max_over_time(
        self,
        metric: str,
        eq_filters: dict[str, str],
        by_labels: tuple[str, ...],
        eval_s: int,
        window_s: int = WINDOW_S,
    ) -> dict[tuple[tuple[str, str], ...], float]:
        groups: dict[tuple[tuple[str, str], ...], float] = {}
        start_s = eval_s - window_s
        for lbl, pts in self._matching(metric, eq_filters):
            vals = [v for (t, v) in pts if start_s < t <= eval_s]
            if not vals:
                continue
            m = max(vals)
            gkey = tuple(sorted((k, lbl[k]) for k in by_labels if k in lbl))
            groups[gkey] = m if gkey not in groups else max(groups[gkey], m)
        return groups

    def expected_instant_count(
        self,
        metric: str,
        eq_filters: dict[str, str],
        by_labels: tuple[str, ...],
        eval_s: int,
        lookback_s: int = WINDOW_S,
    ) -> dict[tuple[tuple[str, str], ...], float]:
        groups: dict[tuple[tuple[str, str], ...], float] = {}
        start_s = eval_s - lookback_s
        for lbl, pts in self._matching(metric, eq_filters):
            if any(start_s < t <= eval_s for (t, _) in pts):
                gkey = tuple(sorted((k, lbl[k]) for k in by_labels if k in lbl))
                groups[gkey] = groups.get(gkey, 0.0) + 1.0
        return groups


# ---------------------------------------------------------------------------
# Deterministic Churning Alert Workload Generator
# ---------------------------------------------------------------------------

class AlertWorkload:
    """Deterministic generator for counter, classic histogram, and gauge series with churn."""

    def __init__(
        self,
        *,
        counter_slots: int = 2000,
        hist_pods: int = 250,
        gauge_slots: int = 1000,
        churn_pct: float = 0.20,
    ) -> None:
        self.counter_slots = counter_slots
        self.hist_pods = hist_pods
        self.gauge_slots = gauge_slots
        self.churn_pct = churn_pct
        self.counter_state = {i: (0, 100.0 + (i % 17)) for i in range(counter_slots)}
        self.hist_state = {
            i: (0, [10.0, 45.0, 90.0, 100.0]) for i in range(hist_pods)
        }
        self.gauge_cycle = {i: 0 for i in range(gauge_slots)}

    def _should_churn(self, tick: int, slot: int, total: int) -> bool:
        if tick <= 0 or self.churn_pct <= 0.0:
            return False
        band = max(1, int(total * self.churn_pct))
        start = ((tick - 1) * band) % total
        return (slot - start) % total < band

    def generate_tick(
        self,
        tick: int,
        ts_s: int,
        *,
        allow_churn: bool = True,
        allow_reset: bool = True,
    ) -> list[tuple[dict[str, str], int, float]]:
        rows: list[tuple[dict[str, str], int, float]] = []

        # 1. Counter metric: alert_requests_total (4 services x 2 statuses, env=prod/staging)
        for slot in range(self.counter_slots):
            cycle, val = self.counter_state[slot]
            if allow_churn and self._should_churn(tick, slot, self.counter_slots):
                cycle = tick
                val = 50.0 + (slot % 13)
            else:
                svc_idx = slot % len(SERVICES)
                st_idx = (slot // len(SERVICES)) % len(STATUSES)
                # Deterministic per-tick increment; slot < 8 carries unique tick pulse for freshness.
                inc = 15.0 * (1 + (slot % 5))
                if slot < len(SERVICES) * len(STATUSES):
                    inc += 15.0 * (tick + 1) * (1 + svc_idx + st_idx)
                if allow_reset and tick > 2 and slot % 97 == tick % 97 and slot >= 16:
                    val = 5.0
                else:
                    val += inc
            self.counter_state[slot] = (cycle, val)
            svc = SERVICES[slot % len(SERVICES)]
            status = STATUSES[(slot // len(SERVICES)) % len(STATUSES)]
            env = "staging" if (slot >= 16 and slot % 10 == 0) else "prod"
            rows.append((
                {
                    "__name__": "alert_requests_total",
                    "env": env,
                    "service": svc,
                    "status": status,
                    "cycle": str(cycle),
                    "pod": f"pod-{slot}-c{cycle}",
                },
                ts_s,
                val,
            ))

        # 2. Classic histogram metric: alert_latency_bucket (4 services x 4 le buckets)
        for pod in range(self.hist_pods):
            cycle, counts = self.hist_state[pod]
            if allow_churn and self._should_churn(tick, pod, self.hist_pods):
                cycle = tick
                counts = [10.0, 45.0, 90.0, 100.0]
            else:
                # Vary the tail on anchor pods. Both quantiles can still hit the last finite bound.
                tail_shift = float((tick % 7) * 3) if pod < len(SERVICES) else 0.0
                deltas = [15.0, 60.0, 120.0 + tail_shift, 150.0 + tail_shift * 2.0]
                counts = [c + d for c, d in zip(counts, deltas)]
            self.hist_state[pod] = (cycle, counts)
            svc = SERVICES[pod % len(SERVICES)]
            env = "staging" if (pod >= len(SERVICES) and pod % 10 == 0) else "prod"
            for (le_str, _), cval in zip(LE_BUCKETS, counts):
                rows.append((
                    {
                        "__name__": "alert_latency_bucket",
                        "env": env,
                        "service": svc,
                        "le": le_str,
                        "cycle": str(cycle),
                        "pod": f"hpod-{pod}-c{cycle}",
                    },
                    ts_s,
                    cval,
                ))

        # 3. Gauge metric: alert_cpu_temp (4 services; anchor pods set strict monotonic max per tick)
        for slot in range(self.gauge_slots):
            cycle = self.gauge_cycle[slot]
            if allow_churn and self._should_churn(tick, slot, self.gauge_slots):
                cycle = tick
                self.gauge_cycle[slot] = cycle
            svc_idx = slot % len(SERVICES)
            svc = SERVICES[svc_idx]
            env = "staging" if (slot >= len(SERVICES) and slot % 10 == 0) else "prod"
            if slot < len(SERVICES):
                # Strict per-tick max pulse guarantees exact freshness detection on both HW & VM.
                gval = 1000.0 + tick * 25.0 + svc_idx * 3.0
            else:
                gval = 20.0 + float((slot + tick * 7) % 60)
            rows.append((
                {
                    "__name__": "alert_cpu_temp",
                    "env": env,
                    "service": svc,
                    "cycle": str(cycle),
                    "pod": f"gpod-{slot}-c{cycle}",
                },
                ts_s,
                gval,
            ))

        return rows


# ---------------------------------------------------------------------------
# HTTP & Cluster Helpers
# ---------------------------------------------------------------------------

def send_write_batches(
    port: int, path: str, rows: list[tuple[dict[str, str], int, float]], batch_size: int = 400,
    *, evidence: _CompatEvidence | None = None,
) -> int:
    """Write rows in Snappy-compressed Prometheus Remote Write batches; returns HTTP request count."""
    sent = 0
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=60)
    headers = {
        "Content-Encoding": "snappy",
        "Content-Type": "application/x-protobuf",
        "X-Prometheus-Remote-Write-Version": "0.1.0",
    }
    try:
        for i in range(0, len(rows), batch_size):
            payload = write_payload(rows[i : i + batch_size])
            if evidence:
                evidence.record(
                    "write_request", port=port, method="POST", path=path, batch=sent,
                    ts_s=rows[i][1], samples=min(batch_size, len(rows) - i), body=payload,
                )
            conn.request("POST", path, body=payload, headers=headers)
            resp = conn.getresponse()
            body = resp.read()
            if evidence:
                evidence.record("write_response", ts_s=rows[i][1], batch=sent, status=resp.status, body=body)
            if resp.status not in (200, 204):
                raise RuntimeError(f"write {path} failed {resp.status}: {body[:200]!r}")
            sent += 1
    finally:
        conn.close()
    return sent


def _unique_fields(pairs: list[tuple[str, object]]) -> dict:
    fields = {}
    for name, value in pairs:
        if name in fields:
            raise RuntimeError(f"duplicate JSON field {name!r}")
        fields[name] = value
    return fields


def _query_series(body: bytes, expr: str):
    data = json.loads(body, object_pairs_hook=_unique_fields)
    if data.get("status") != "success":
        raise RuntimeError(f"query {expr!r} non-success: {data}")
    seen = set()
    for row in data["data"]["result"]:
        key = tuple(sorted(row["metric"].items()))
        if key in seen:
            raise RuntimeError(f"query {expr!r}: duplicate series {key}")
        seen.add(key)
        yield key, row


def _instant_values(body: bytes, expr: str, ts_s: int) -> dict[tuple[tuple[str, str], ...], float]:
    out = {}
    for key, row in _query_series(body, expr):
        ts, value = row["value"]
        if ts != ts_s:
            raise RuntimeError(f"query {expr!r} {key}: got time {ts}, expected {ts_s}")
        out[key] = float(value)
    return out


def promql_instant(
    port: int, api_prefix: str, expr: str, ts_s: int, timeout: int = 30,
    *, evidence: _CompatEvidence | None = None,
) -> dict[tuple[tuple[str, str], ...], float]:
    qs = urlencode({"query": expr, "time": str(ts_s)})
    path = f"{api_prefix}/query?{qs}"
    if evidence:
        evidence.record("query_request", port=port, method="GET", path=path, eval_s=ts_s)
    code, body = ql.get(port, path, timeout=timeout)
    if evidence:
        evidence.record("query_response", status=code, body=body)
    if code != 200:
        raise RuntimeError(f"query {expr!r} failed {code}: {body[:240]!r}")
    return _instant_values(body, expr, ts_s)


def promql_range(
    port: int, api_prefix: str, expr: str, start_s: int, end_s: int, step_s: int, timeout: int = 30
) -> dict[tuple[tuple[tuple[str, str], ...], int], float]:
    qs = urlencode({"query": expr, "start": str(start_s), "end": str(end_s), "step": str(step_s)})
    code, body = ql.get(port, f"{api_prefix}/query_range?{qs}", timeout=timeout)
    if code != 200:
        raise RuntimeError(f"query_range {expr!r} failed {code}: {body[:240]!r}")
    out: dict[tuple[tuple[tuple[str, str], ...], int], float] = {}
    for key, row in _query_series(body, expr):
        for ts, value in row["values"]:
            if not start_s <= ts <= end_s or (ts - start_s) % step_s != 0:
                raise RuntimeError(f"query_range {expr!r} {key}: off-grid time {ts}")
            point = (key, int(ts))
            if point in out:
                raise RuntimeError(f"query_range {expr!r}: duplicate point {point}")
            out[point] = float(value)
    return out


def check_map_close(
    actual: dict, expected: dict, label: str, *, rtol: float = 1e-5, atol: float = 1e-6
) -> tuple[bool, str]:
    if actual.keys() != expected.keys():
        missing = next((k for k in expected if k not in actual), None)
        extra = next((k for k in actual if k not in expected), None)
        return False, (
            f"{label}: keys mismatch actual={len(actual)} expected={len(expected)} "
            f"missing={missing} extra={extra}"
        )
    for k, exp in expected.items():
        act = actual[k]
        if math.isnan(exp) and math.isnan(act):
            continue
        if not (math.isfinite(act) and math.isfinite(exp)) or abs(act - exp) > atol + rtol * abs(exp):
            return False, f"{label} {k}: got {act} != expected {exp}"
    return True, ""


def hw_query_counters(port: int) -> dict[str, int]:
    m = ql.metrics(port)
    keys = (
        *PEER_BYTE_KEYS,
        "hourwing_storage_rate_queries_total",
        "hourwing_storage_window_queries_total",
        "hourwing_pushdown_queries_executed",
        "hourwing_fallback_queries_executed",
        "hourwing_window_node_batches_total",
        "hourwing_window_node_merges_total",
        "hourwing_window_declines_total",
        "hourwing_promql_queued_total",
        "hourwing_promql_tenant_rejections_total",
        "hourwing_promql_cancelled_total",
    )
    return {k: int(m.get(k, 0)) for k in keys}


def delta_counters(before: dict[str, int], after: dict[str, int]) -> dict[str, int]:
    return {k: after.get(k, 0) - before.get(k, 0) for k in after}


def total_peer_body_bytes(delta: dict[str, int]) -> int:
    return sum(delta.get(k, 0) for k in PEER_BYTE_KEYS)


def start_hw_cluster(
    work: Path,
    binary: Path,
    *,
    tablets: int = 16,
    memory_mib: int = 1024,
    threads: int = 4,
    extra_routes: tuple[str, ...] = (),
):
    work.mkdir(parents=True, exist_ok=True)
    widths = {"large": tablets}
    for r in extra_routes:
        widths[r] = tablets
    ql.Cluster.create(work, tablets=tablets, route_key_shared_k=widths)
    cfg_path = work / "cluster.json"
    cfg = json.loads(cfg_path.read_text())
    limits = {
        "max_active_series": 2_000_000,
        "new_series_burst": 4_000_000,
        "max_new_series_per_hour": 8_000_000,
    }
    cfg["cardinality_quotas"] = {
        "scopes": {k: limits for k in widths},
        "tenants": {k: limits for k in widths},
    }
    cfg_path.write_text(json.dumps(cfg))
    args = ("--memory-budget-mib", str(memory_mib), "--retention-period", "30d")
    cluster = ql.Cluster(work, binary.resolve(), threads, server_args=args)
    cluster.start(True, "boot")
    return cluster


def alert_query_suite(eval_s: int, ledger: AlertLedger) -> list[dict]:
    return [
        {
            "name": "Q1_rate_multi",
            "expr": 'sum by (service, status) (rate(alert_requests_total{env="prod"}[5m]))',
            "raw_expr": 'sum by (service, status) (rate({__name__=~"alert_requests_total",env="prod"}[5m]))',
            "kind": "instant",
            "expected": ledger.expected_sum_rate(
                "alert_requests_total", {"env": "prod"}, ("service", "status"), eval_s, is_rate=True
            ),
        },
        {
            "name": "Q2_increase_multi",
            "expr": 'sum by (service, status) (increase(alert_requests_total{env="prod"}[5m]))',
            "raw_expr": 'sum by (service, status) (increase({__name__=~"alert_requests_total",env="prod"}[5m]))',
            "kind": "instant",
            "expected": ledger.expected_sum_rate(
                "alert_requests_total", {"env": "prod"}, ("service", "status"), eval_s, is_rate=False
            ),
        },
        {
            "name": "Q3_hist_p99",
            "expr": 'histogram_quantile(0.99, sum by (le, service) (rate(alert_latency_bucket{env="prod"}[5m])))',
            "raw_expr": 'histogram_quantile(0.99, sum by (le, service) (rate({__name__=~"alert_latency_bucket",env="prod"}[5m])))',
            "kind": "instant",
            "expected": ledger.expected_histogram_quantile(
                0.99, "alert_latency_bucket", {"env": "prod"}, ("service",), eval_s, is_rate=True
            ),
        },
        {
            "name": "Q4_hist_inc_p95",
            "expr": 'round(histogram_quantile(0.95, sum by (le, service) (increase(alert_latency_bucket{env="prod"}[5m]))) * 1000, 1)',
            "raw_expr": 'round(histogram_quantile(0.95, sum by (le, service) (increase({__name__=~"alert_latency_bucket",env="prod"}[5m]))) * 1000, 1)',
            "kind": "instant",
            "expected": ledger.expected_histogram_quantile(
                0.95,
                "alert_latency_bucket",
                {"env": "prod"},
                ("service",),
                eval_s,
                is_rate=False,
                scale=1000.0,
                round_to=1.0,
            ),
        },
        {
            "name": "Q5_count_inst",
            "expr": 'count by (service, status) (alert_requests_total{env="prod"})',
            "raw_expr": 'count by (service, status) ({__name__=~"alert_requests_total",env="prod"})',
            "kind": "instant",
            "expected": ledger.expected_instant_count(
                "alert_requests_total", {"env": "prod"}, ("service", "status"), eval_s
            ),
        },
        {
            "name": "Q6_max_window",
            "expr": 'max by (service) (max_over_time(alert_cpu_temp{env="prod"}[5m]))',
            "raw_expr": 'max by (service) (max_over_time({__name__=~"alert_cpu_temp",env="prod"}[5m]))',
            "kind": "instant",
            "expected": ledger.expected_max_over_time(
                "alert_cpu_temp", {"env": "prod"}, ("service",), eval_s
            ),
        },
    ]


def check_bucket_sums(
    port: int, ledger: AlertLedger, eval_s: int, *, use_raw_expr: bool,
    is_rate: bool = True, start_s: int | None = None,
) -> int:
    """Check each (le, service) after measurement. A quantile cannot detect uniform scaling."""
    selector = (
        '{__name__=~"alert_latency_bucket",env="prod"}'
        if use_raw_expr
        else 'alert_latency_bucket{env="prod"}'
    )
    op = "rate" if is_rate else "increase"
    expr = f"sum by (le, service) ({op}({selector}[5m]))"

    def expected_at(ts: int) -> dict:
        return ledger.expected_sum_rate(
            "alert_latency_bucket", {"env": "prod"}, ("le", "service"), ts, is_rate=is_rate
        )

    if start_s is None:
        expected = expected_at(eval_s)
        actual = promql_instant(port, HW_API, expr, eval_s)
    else:
        expected = {
            (k, ts): v for ts in range(start_s, eval_s + 1, SCRAPE_S) for k, v in expected_at(ts).items()
        }
        actual = promql_range(port, HW_API, expr, start_s, eval_s, SCRAPE_S)
    ok, msg = check_map_close(actual, expected, f"bucket sums {expr} at {eval_s}")
    if not ok:
        raise RuntimeError(msg)
    return len(expected)


# ---------------------------------------------------------------------------
# Subcommand 1: W3(a) Cross-Node Peer Body Byte Reduction
# ---------------------------------------------------------------------------

def cmd_bytes(args) -> dict:
    start_s = args.start
    ledger = AlertLedger()
    wl = AlertWorkload(
        counter_slots=args.counter_series,
        hist_pods=args.hist_pods,
        gauge_slots=args.gauge_series,
        churn_pct=0.0,
    )
    ticks_rows: list[list[tuple[dict[str, str], int, float]]] = []
    for t in range(args.scrapes):
        ts_s = start_s + t * SCRAPE_S
        rows = wl.generate_tick(t, ts_s, allow_churn=False, allow_reset=True)
        ledger.record(rows)
        ticks_rows.append(rows)
    eval_s = start_s + (args.scrapes - 1) * SCRAPE_S
    suite = alert_query_suite(eval_s, ledger)
    range_start = eval_s - 3 * SCRAPE_S
    range_queries = (("Q1_rate_range", "Q1_rate_multi"), ("Q3_hist_range", "Q3_hist_p99"))
    range_expected = {source: {} for _, source in range_queries}
    for ts in range(range_start, eval_s + 1, SCRAPE_S):
        step_suite = suite if ts == eval_s else alert_query_suite(ts, ledger)
        for q in step_suite:
            if q["name"] in range_expected:
                range_expected[q["name"]].update({(k, ts): v for k, v in q["expected"].items()})

    def run_one(binary: Path, label: str, *, use_raw_expr: bool = False) -> dict:
        with tempfile.TemporaryDirectory(prefix=f"hw-w3-bytes-{label}-") as td:
            cluster = start_hw_cluster(
                Path(td), binary, tablets=args.tablets, memory_mib=args.memory_mib, threads=args.threads
            )
            try:
                for rows in ticks_rows:
                    send_write_batches(cluster.http[1], f"{HW_API}/write", rows)
                reader_port = cluster.http[2]
                per_query = {}
                total_bytes = 0
                total_batches = 0
                for q in suite:
                    expr = q["raw_expr"] if use_raw_expr else q["expr"]
                    # Warm 1 call (verifies exact ledger parity), then measure args.trials calls.
                    ans = promql_instant(reader_port, HW_API, expr, eval_s)
                    ok, msg = check_map_close(ans, q["expected"], f"{label}:{q['name']}")
                    if not ok:
                        raise RuntimeError(msg)
                    before = hw_query_counters(reader_port)
                    lats = []
                    for _ in range(args.trials):
                        t0 = time.monotonic()
                        ans = promql_instant(reader_port, HW_API, expr, eval_s)
                        lats.append((time.monotonic() - t0) * 1000.0)
                        ok, msg = check_map_close(ans, q["expected"], f"{label}:{q['name']}")
                        if not ok:
                            raise RuntimeError(msg)
                    after = hw_query_counters(reader_port)
                    d = delta_counters(before, after)
                    q_bytes = total_peer_body_bytes(d)
                    total_bytes += q_bytes
                    total_batches += d["hourwing_window_node_batches_total"]
                    per_query[q["name"]] = {
                        "trials": args.trials,
                        "latency": summarize_ms(lats),
                        "peer_body_bytes_total": q_bytes,
                        "peer_body_bytes_per_query": round(q_bytes / args.trials, 1),
                        "partial_bytes": d['hourwing_peer_read_body_bytes_total{kind="partial"}'],
                        "raw_bytes": d['hourwing_peer_read_body_bytes_total{kind="raw"}'],
                        "verify_bytes": d['hourwing_peer_read_body_bytes_total{kind="verify"}'],
                        "node_batches": d["hourwing_window_node_batches_total"],
                        "storage_rate": d["hourwing_storage_rate_queries_total"],
                        "storage_window": d["hourwing_storage_window_queries_total"],
                    }
                # Also test range query on Q1_rate_multi and Q3_hist_p99 (4 steps).
                range_results = {}
                for qname, expr_k in range_queries:
                    q = next(x for x in suite if x["name"] == expr_k)
                    expr = q["raw_expr"] if use_raw_expr else q["expr"]
                    before = hw_query_counters(reader_port)
                    lats = []
                    for _ in range(max(2, args.trials // 2)):
                        t0 = time.monotonic()
                        rmap = promql_range(reader_port, HW_API, expr, range_start, eval_s, SCRAPE_S)
                        lats.append((time.monotonic() - t0) * 1000.0)
                        if not rmap:
                            raise RuntimeError(f"empty range result for {label}:{qname}")
                        ok, msg = check_map_close(rmap, range_expected[expr_k], f"{label}:{qname}")
                        if not ok:
                            raise RuntimeError(msg)
                    after = hw_query_counters(reader_port)
                    d = delta_counters(before, after)
                    q_bytes = total_peer_body_bytes(d)
                    range_results[qname] = {
                        "trials": len(lats),
                        "latency": summarize_ms(lats),
                        "peer_body_bytes_total": q_bytes,
                        "peer_body_bytes_per_query": round(q_bytes / len(lats), 1),
                        "partial_bytes": d['hourwing_peer_read_body_bytes_total{kind="partial"}'],
                        "raw_bytes": d['hourwing_peer_read_body_bytes_total{kind="raw"}'],
                        "node_batches": d["hourwing_window_node_batches_total"],
                    }
                # Finish all timed requests and peer counter snapshots before the extra reads.
                bucket_points = {
                    "rate": check_bucket_sums(reader_port, ledger, eval_s, use_raw_expr=use_raw_expr),
                    "increase": check_bucket_sums(
                        reader_port, ledger, eval_s, use_raw_expr=use_raw_expr, is_rate=False
                    ),
                    "rate_range": check_bucket_sums(
                        reader_port, ledger, eval_s, use_raw_expr=use_raw_expr, start_s=range_start
                    ),
                }
                return {
                    "binary_sha256": sha256_file(binary),
                    "use_raw_expr": use_raw_expr,
                    "bucket_points_checked": bucket_points,
                    "per_query": per_query,
                    "range_queries": range_results,
                    "total_instant_peer_body_bytes": total_bytes,
                    "total_node_batches": total_batches,
                }
            finally:
                cluster.stop()

    w3_res = run_one(args.binary, "w3", use_raw_expr=False)
    ord_bin = args.baseline_binary or args.binary
    ord_res = run_one(ord_bin, "ordinary", use_raw_expr=True)
    # Also compare directly against pre-W3 binary with the SAME unmodified queries when provided.
    pre_w3_res = None
    if args.baseline_binary:
        pre_w3_res = run_one(args.baseline_binary, "pre_w3", use_raw_expr=False)

    reduction = {}
    for q in suite:
        name = q["name"]
        w3_b = w3_res["per_query"][name]["peer_body_bytes_per_query"]
        ord_b = ord_res["per_query"][name]["peer_body_bytes_per_query"]
        pct = (1.0 - (w3_b / ord_b)) * 100.0 if ord_b > 0 else 0.0
        reduction[name] = {
            "w3_bytes_per_query": w3_b,
            "ordinary_bytes_per_query": ord_b,
            "reduction_pct": round(pct, 2),
        }
    tot_w3 = w3_res["total_instant_peer_body_bytes"]
    tot_ord = ord_res["total_instant_peer_body_bytes"]
    overall_pct = (1.0 - (tot_w3 / tot_ord)) * 100.0 if tot_ord > 0 else 0.0
    range_reduction = {}
    for qname in w3_res["range_queries"]:
        w3_b = w3_res["range_queries"][qname]["peer_body_bytes_per_query"]
        ord_b = ord_res["range_queries"][qname]["peer_body_bytes_per_query"]
        pct = (1.0 - (w3_b / ord_b)) * 100.0 if ord_b > 0 else 0.0
        range_reduction[qname] = {
            "w3_bytes_per_query": w3_b,
            "ordinary_bytes_per_query": ord_b,
            "reduction_pct": round(pct, 2),
        }

    report = {
        "subcommand": "bytes",
        "durability_mode": "rf2_sync_wal_fsync",
        "series_config": {
            "counter_series": args.counter_series,
            "hist_bucket_series": args.hist_pods * len(LE_BUCKETS),
            "gauge_series": args.gauge_series,
            "total_series": args.counter_series + args.hist_pods * len(LE_BUCKETS) + args.gauge_series,
            "scrapes": args.scrapes,
            "tablets": args.tablets,
        },
        "w3": w3_res,
        "ordinary_raw_control": ord_res,
        "pre_w3_baseline": pre_w3_res,
        "instant_reduction": reduction,
        "range_reduction": range_reduction,
        "overall_instant_reduction_pct": round(overall_pct, 2),
        "pass_w3a_80pct": overall_pct >= 80.0 and all(
            v["reduction_pct"] >= 80.0 for v in reduction.values()
        ),
    }
    return report


# ---------------------------------------------------------------------------
# Subcommand 2: W3(b) Saturated Mixed-Load Write Protection
# ---------------------------------------------------------------------------

def cmd_mixed(args) -> dict:
    start_s = args.start
    ledger = AlertLedger()
    wl = AlertWorkload(
        counter_slots=args.counter_series,
        hist_pods=args.hist_pods,
        gauge_slots=args.gauge_series,
        churn_pct=0.0,
    )
    seed_batches: list[list[tuple[dict[str, str], int, float]]] = []
    for t in range(args.scrapes):
        ts_s = start_s + t * SCRAPE_S
        rows = wl.generate_tick(t, ts_s, allow_churn=False, allow_reset=False)
        ledger.record(rows)
        seed_batches.append(rows)
    eval_s = start_s + (args.scrapes - 1) * SCRAPE_S
    suite = alert_query_suite(eval_s, ledger)
    # 4 representative alerting queries run in mixed mode (counter rate, histogram p99, count, max_over_time).
    mixed_queries = [q for q in suite if q["name"] in ("Q1_rate_multi", "Q3_hist_p99", "Q5_count_inst", "Q6_max_window")]

    # Pre-build write payloads for sustained write saturation (separate series namespace so eval_s answers stay exact).
    write_payloads = []
    for b in range(args.write_workers * 8):
        rows = []
        for s in range(args.write_batch_size):
            rows.append((
                {
                    "__name__": "bg_ingest_samples_total",
                    "env": "prod",
                    "service": SERVICES[s % len(SERVICES)],
                    "worker": str(b % args.write_workers),
                    "id": str(b * args.write_batch_size + s),
                },
                eval_s + SCRAPE_S + (b // args.write_workers) * SCRAPE_S,
                float(b * 10 + s),
            ))
        write_payloads.append(write_payload(rows))

    def run_phase(cluster, mode: str, *, use_raw_expr: bool = False) -> dict:
        writer_ports = [cluster.http[1], cluster.http[3]]
        reader_port = cluster.http[2]
        stop_flag = threading.Event()
        write_errors: list[str] = []
        write_samples = [0] * args.write_workers
        write_lats: list[list[float]] = [[] for _ in range(args.write_workers)]

        def writer_fn(wid: int):
            conn = http.client.HTTPConnection("127.0.0.1", writer_ports[wid % len(writer_ports)], timeout=30)
            headers = {
                "Content-Encoding": "snappy",
                "Content-Type": "application/x-protobuf",
                "X-Prometheus-Remote-Write-Version": "0.1.0",
            }
            seq = 0
            try:
                while not stop_flag.is_set():
                    body = write_payloads[(wid + seq * args.write_workers) % len(write_payloads)]
                    seq += 1
                    t0 = time.monotonic()
                    conn.request("POST", f"{HW_API}/write", body=body, headers=headers)
                    resp = conn.getresponse()
                    rbody = resp.read()
                    dt = (time.monotonic() - t0) * 1000.0
                    if resp.status != 204:
                        write_errors.append(f"w{wid} status={resp.status}: {rbody[:120]!r}")
                        return
                    write_samples[wid] += args.write_batch_size
                    write_lats[wid].append(dt)
            except Exception as exc:  # noqa: BLE001
                write_errors.append(f"w{wid}: {exc}")
            finally:
                conn.close()

        before = hw_query_counters(reader_port)
        t_start = time.monotonic()
        query_lats: list[float] = []
        query_errors: list[str] = []
        completed_queries = 0

        with ThreadPoolExecutor(max_workers=args.write_workers + args.query_workers) as pool:
            wfuts = [pool.submit(writer_fn, w) for w in range(args.write_workers)]
            if mode == "write_only":
                time.sleep(args.duration_s)
            else:
                q_lock = threading.Lock()
                q_workers = max(1, args.query_workers)
                total_per_worker = args.query_rounds * len(mixed_queries)
                interval = args.duration_s / max(1, total_per_worker)

                def query_worker(qid: int):
                    local_lats: list[float] = []
                    local_done = 0
                    idx = 0
                    for _ in range(args.query_rounds):
                        for q in mixed_queries:
                            due = t_start + (idx + qid / q_workers) * interval
                            rem = due - time.monotonic()
                            if rem > 0:
                                time.sleep(rem)
                            expr = q["raw_expr"] if use_raw_expr else q["expr"]
                            qt0 = time.monotonic()
                            try:
                                ans = promql_instant(reader_port, HW_API, expr, eval_s)
                                ok, msg = check_map_close(ans, q["expected"], f"{mode}:{q['name']}")
                                if ok:
                                    local_done += 1
                                else:
                                    with q_lock:
                                        query_errors.append(msg)
                            except Exception as exc:  # noqa: BLE001
                                with q_lock:
                                    query_errors.append(f"{q['name']}: {exc}")
                            local_lats.append((time.monotonic() - qt0) * 1000.0)
                            idx += 1
                    with q_lock:
                        query_lats.extend(local_lats)
                    return local_done

                qfuts = [pool.submit(query_worker, qid) for qid in range(q_workers)]
                completed_queries = sum(f.result() for f in qfuts)
                # Keep writers running until full duration_s so window length matches control.
                rem = (t_start + args.duration_s) - time.monotonic()
                if rem > 0:
                    time.sleep(rem)
            stop_flag.set()
            for f in wfuts:
                f.result()

        elapsed_s = time.monotonic() - t_start
        after = hw_query_counters(reader_port)
        d = delta_counters(before, after)
        if write_errors:
            raise RuntimeError(f"{mode} write errors: {write_errors[:3]}")
        if query_errors:
            raise RuntimeError(f"{mode} query errors: {query_errors[:3]}")
        total_written = sum(write_samples)
        all_wlats = [x for sub in write_lats for x in sub]
        return {
            "mode": mode,
            "elapsed_s": round(elapsed_s, 3),
            "total_samples_written": total_written,
            "write_samples_per_sec": round(total_written / elapsed_s, 1),
            "write_latency": summarize_ms(all_wlats),
            "completed_queries": completed_queries,
            "query_latency": summarize_ms(query_lats),
            "peer_body_bytes": total_peer_body_bytes(d),
            "node_batches": d["hourwing_window_node_batches_total"],
            "storage_rate": d["hourwing_storage_rate_queries_total"],
            "storage_window": d["hourwing_storage_window_queries_total"],
        }

    order = (
        ("mixed_pushdown", "write_only", "mixed_ordinary")
        if args.mixed_first
        else ("write_only", "mixed_pushdown", "mixed_ordinary")
    )
    results = {}
    for phase_name in order:
        with tempfile.TemporaryDirectory(prefix=f"hw-w3-mixed-{phase_name}-") as td:
            cluster = start_hw_cluster(
                Path(td), args.binary, tablets=args.tablets, memory_mib=args.memory_mib, threads=args.threads
            )
            try:
                for rows in seed_batches:
                    send_write_batches(cluster.http[1], f"{HW_API}/write", rows)
                # Warm reader so cluster routes/caches are uniform across all phases.
                for q in mixed_queries:
                    expr = q["raw_expr"] if phase_name == "mixed_ordinary" else q["expr"]
                    promql_instant(cluster.http[2], HW_API, expr, eval_s)
                results[phase_name] = run_phase(
                    cluster, phase_name, use_raw_expr=(phase_name == "mixed_ordinary")
                )
                if phase_name != "write_only":
                    results[phase_name]["bucket_points_checked"] = check_bucket_sums(
                        cluster.http[2], ledger, eval_s, use_raw_expr=(phase_name == "mixed_ordinary")
                    )
            finally:
                cluster.stop()

    return {
        "subcommand": "mixed",
        "durability_mode": "rf2_sync_wal_fsync",
        "binary_sha256": sha256_file(args.binary),
        "mixed_first": args.mixed_first,
        "phases": results,
        **mixed_comparison(results, args.query_workers * args.query_rounds * len(mixed_queries)),
    }


def mixed_comparison(results: dict, expected_queries: int) -> dict:
    ctrl_sps = results["write_only"]["write_samples_per_sec"]
    push_sps = results["mixed_pushdown"]["write_samples_per_sec"]
    ord_sps = results["mixed_ordinary"]["write_samples_per_sec"]
    push_done = results["mixed_pushdown"]["completed_queries"]
    ord_done = results["mixed_ordinary"]["completed_queries"]
    full_work = expected_queries > 0 and push_done == ord_done == expected_queries

    def drop_pct(baseline: float, actual: float) -> float | None:
        if baseline <= 0 or not (math.isfinite(baseline) and math.isfinite(actual)):
            return None
        return round((baseline - actual) / baseline * 100.0, 2)

    return {
        "expected_queries_per_phase": expected_queries,
        "equal_completed_queries": push_done == ord_done,
        "full_query_work": full_work,
        # Keep both historical write-only comparisons separate from the W3(b) denominator.
        "pushdown_write_drop_pct": drop_pct(ctrl_sps, push_sps),
        "ordinary_write_drop_pct": drop_pct(ctrl_sps, ord_sps),
        "pushdown_vs_ordinary_drop_pct": drop_pct(ord_sps, push_sps),
        "pass_w3b_5pct": (
            full_work
            and all(math.isfinite(sps) and sps > 0 for sps in (ctrl_sps, push_sps, ord_sps))
            and push_sps >= 0.95 * ord_sps
        ),
    }


# ---------------------------------------------------------------------------
# Subcommand 3: W3(d) Live Churn Alerting Freshness & Deadline Hit Rate
# ---------------------------------------------------------------------------

def _vm_relative_diff(actual: dict, expected: dict) -> float | None:
    # MetricsQL rate is not extrapolated. Check keys and finite values, report numeric drift.
    if actual.keys() != expected.keys():
        return None
    largest = 0.0
    for key, value in expected.items():
        if not (math.isfinite(actual[key]) and math.isfinite(value)):
            return None
        largest = max(largest, abs(actual[key] - value) / max(1.0, abs(value)))
    return largest


def cmd_freshness(args) -> dict:
    start_s = args.start
    ledger = AlertLedger()
    wl = AlertWorkload(
        counter_slots=args.counter_series,
        hist_pods=args.hist_pods,
        gauge_slots=args.gauge_series,
        churn_pct=args.churn_pct,
    )
    use_raw = args.mode == "ordinary"
    q_rate = (
        'sum by (service, status) (rate({__name__=~"alert_requests_total",env="prod"}[5m]))'
        if use_raw
        else 'sum by (service, status) (rate(alert_requests_total{env="prod"}[5m]))'
    )
    q_hist = (
        'histogram_quantile(0.95, sum by (le, service) (rate({__name__=~"alert_latency_bucket",env="prod"}[5m])))'
        if use_raw
        else 'histogram_quantile(0.95, sum by (le, service) (rate(alert_latency_bucket{env="prod"}[5m])))'
    )
    q_max = (
        'max by (service) (max_over_time({__name__=~"alert_cpu_temp",env="prod"}[5m]))'
        if use_raw
        else 'max by (service) (max_over_time(alert_cpu_temp{env="prod"}[5m]))'
    )

    with tempfile.TemporaryDirectory(prefix=f"hw-w3-fresh-{args.engine}-{args.mode}-") as td:
        work = Path(td)
        vm = None
        hw = None
        if args.engine == "hourwing":
            hw = start_hw_cluster(
                work, args.binary, tablets=args.tablets, memory_mib=args.memory_mib, threads=args.threads
            )
            write_port = hw.http[1]
            write_path = f"{HW_API}/write"
            query_port = hw.http[2]
            api_prefix = HW_API
            durability = "rf2_sync_wal_fsync"
            bin_sha = sha256_file(args.binary)
        else:
            vm = cb.VmCluster(work, args.vm_bin, memory_mib=args.memory_mib)
            vm.start(tag="boot", disable_cache=False)
            write_port = vm.vminsert_port
            write_path = "/insert/0/prometheus/api/v1/write"
            query_port = vm.vmselect_port
            api_prefix = VM_API
            durability = "rf2_async_memory_ack"
            bin_sha = sha256_file(args.vm_bin / "vmstorage-prod")

        try:
            # Warmup scrapes so every series has >= 2 samples in the 5m window before live cycles begin.
            for t in range(args.warmup_ticks):
                ts_s = start_s + t * SCRAPE_S
                rows = wl.generate_tick(t, ts_s, allow_churn=False, allow_reset=False)
                ledger.record(rows)
                send_write_batches(write_port, write_path, rows)
            if vm is not None:
                # Ensure warmup data is flushed before timing live cycles (never flush during live cycles!).
                vm.settle(quiet_s=2, timeout_s=60)

            before = hw_query_counters(query_port) if hw is not None else {}
            write_lats = []
            eval_lats = []
            freshness_lats = []
            first_read_stale = 0
            missing_updates = 0
            wrong_answers = 0
            vm_rate_max_rel_diff = 0.0
            vm_hist_max_rel_diff = 0.0
            cycle_details = []

            origin = time.monotonic()
            for c in range(args.cycles):
                tick = args.warmup_ticks + c
                ts_s = start_s + tick * SCRAPE_S
                rows = wl.generate_tick(tick, ts_s, allow_churn=True, allow_reset=True)
                ledger.record(rows)

                exp_rate = ledger.expected_sum_rate(
                    "alert_requests_total", {"env": "prod"}, ("service", "status"), ts_s, is_rate=True
                )
                exp_hist = ledger.expected_histogram_quantile(
                    0.95, "alert_latency_bucket", {"env": "prod"}, ("service",), ts_s, is_rate=True
                )
                exp_max = ledger.expected_max_over_time(
                    "alert_cpu_temp", {"env": "prod"}, ("service",), ts_s
                )

                # Pace cycle starts cleanly by period_ms.
                due = origin + c * (args.period_ms / 1000.0)
                rem = due - time.monotonic()
                if rem > 0:
                    time.sleep(rem)

                # 1. Write tick batch and record ACK timestamp.
                wt0 = time.monotonic()
                send_write_batches(write_port, write_path, rows)
                ack_ts = time.monotonic()
                write_lats.append((ack_ts - wt0) * 1000.0)

                # 2. Immediately evaluate alerts at moving window timestamp ts_s & measure ACK->visible freshness.
                et0 = time.monotonic()
                polls = 0
                stale_this_cycle = False
                while True:
                    polls += 1
                    act_max = promql_instant(query_port, api_prefix, q_max, ts_s)
                    ok_max, msg_max = check_map_close(act_max, exp_max, f"c{c}:max")
                    if ok_max:
                        max_done = time.monotonic()
                        break
                    stale_this_cycle = True
                    if args.engine == "hourwing":
                        # Hourwing sync RF=2 commit MUST be visible on the very first read after ACK!
                        missing_updates += 1
                        wrong_answers += 1
                        raise RuntimeError(f"Hourwing stale/wrong immediately after ACK: {msg_max}")
                    if time.monotonic() - ack_ts > 10.0:
                        missing_updates += 1
                        max_done = time.monotonic()
                        break
                    time.sleep(0.05)

                if stale_this_cycle:
                    first_read_stale += 1

                act_rate = promql_instant(query_port, api_prefix, q_rate, ts_s)
                act_hist = promql_instant(query_port, api_prefix, q_hist, ts_s)
                eval_done = time.monotonic()

                if args.engine == "hourwing":
                    ok_r, msg_r = check_map_close(act_rate, exp_rate, f"c{c}:rate")
                    ok_h, msg_h = check_map_close(act_hist, exp_hist, f"c{c}:hist")
                    if not ok_r:
                        wrong_answers += 1
                        raise RuntimeError(msg_r)
                    if not ok_h:
                        wrong_answers += 1
                        raise RuntimeError(msg_h)
                else:
                    rate_diff = _vm_relative_diff(act_rate, exp_rate)
                    hist_diff = _vm_relative_diff(act_hist, exp_hist)
                    ok_r, ok_h = rate_diff is not None, hist_diff is not None
                    wrong_answers += int(not ok_r) + int(not ok_h)
                    if rate_diff is not None:
                        vm_rate_max_rel_diff = max(vm_rate_max_rel_diff, rate_diff)
                    if hist_diff is not None:
                        vm_hist_max_rel_diff = max(vm_hist_max_rel_diff, hist_diff)

                fresh_ms = (max_done - ack_ts) * 1000.0 if ok_max else None
                eval_ms = (eval_done - et0) * 1000.0
                if fresh_ms is not None:
                    freshness_lats.append(fresh_ms)
                eval_lats.append(eval_ms)
                # Offsets share the monotonic origin. Credit the last response only if all three pass.
                correct = ok_max and ok_r and ok_h
                cycle_details.append({
                    "cycle": c,
                    "ts_s": ts_s,
                    "polls": polls,
                    "max_ok": ok_max,
                    "rate_ok": ok_r,
                    "hist_ok": ok_h,
                    "due_ms": round((due - origin) * 1000.0, 3),
                    "write_start_ms": round((wt0 - origin) * 1000.0, 3),
                    "ack_ms": round((ack_ts - origin) * 1000.0, 3),
                    "eval_start_ms": round((et0 - origin) * 1000.0, 3),
                    "eval_done_ms": round((eval_done - origin) * 1000.0, 3),
                    "write_ms": round((ack_ts - wt0) * 1000.0, 2),
                    "freshness_ms": round(fresh_ms, 2) if fresh_ms is not None else None,
                    "eval_ms": round(eval_ms, 2),
                    "ack_to_correct_ms": round((eval_done - ack_ts) * 1000.0, 3) if correct else None,
                    "start_to_correct_ms": round((eval_done - wt0) * 1000.0, 3) if correct else None,
                    "due_to_correct_ms": round((eval_done - due) * 1000.0, 3) if correct else None,
                    "eval_deadline_hit": correct and eval_done <= et0 + args.period_ms / 1000.0,
                    "deadline_hit": correct and eval_done <= due + args.period_ms / 1000.0,
                })

            after = hw_query_counters(query_port) if hw is not None else {}
            d = delta_counters(before, after) if hw is not None else {}
            if hw is not None:
                for cycle in cycle_details:
                    cycle["bucket_points_checked"] = check_bucket_sums(
                        query_port, ledger, cycle["ts_s"], use_raw_expr=use_raw
                    )
            deadline_hits = sum(c["deadline_hit"] for c in cycle_details)
            eval_deadline_hits = sum(c["eval_deadline_hit"] for c in cycle_details)
            total_series_seen = sum(len(v) for v in ledger.series.values())
            report = {
                "subcommand": "freshness",
                "engine": args.engine,
                "mode": args.mode,
                "durability_mode": durability,
                "binary_sha256": bin_sha,
                "cycles": args.cycles,
                "period_ms": args.period_ms,
                "churn_pct": args.churn_pct,
                "distinct_series_written": total_series_seen,
                "write_latency": summarize_ms(write_lats),
                "eval_latency": summarize_ms(eval_lats),
                "freshness_latency": summarize_ms(freshness_lats),
                "first_read_stale_cycles": first_read_stale,
                "missing_updates": missing_updates,
                "wrong_answers": wrong_answers,
                "eval_deadline_hits": eval_deadline_hits,
                "eval_deadline_hit_pct": round(eval_deadline_hits / max(1, args.cycles) * 100.0, 2),
                "deadline_basis": "scheduled_start_to_correct_response",
                "deadline_hits": deadline_hits,
                "deadline_hit_pct": round(deadline_hits / max(1, args.cycles) * 100.0, 2),
                "peer_body_bytes": total_peer_body_bytes(d) if hw is not None else None,
                "peer_body_bytes_per_cycle": (
                    round(total_peer_body_bytes(d) / max(1, args.cycles), 1)
                    if hw is not None
                    else None
                ),
                "node_batches": d.get("hourwing_window_node_batches_total") if hw is not None else None,
                "storage_rate_queries": d.get("hourwing_storage_rate_queries_total") if hw is not None else None,
                "storage_window_queries": d.get("hourwing_storage_window_queries_total") if hw is not None else None,
                "vm_metricsql_vs_promql_max_rel_diff": (
                    {"rate": round(vm_rate_max_rel_diff, 4), "hist_p95": round(vm_hist_max_rel_diff, 4)}
                    if vm is not None
                    else None
                ),
                "cycle_details": cycle_details,
                "sample_cycles": cycle_details if len(cycle_details) <= 5 else cycle_details[:3] + cycle_details[-2:],
            }
            return report
        finally:
            if hw is not None:
                hw.stop()
            if vm is not None:
                vm.stop()


# ---------------------------------------------------------------------------
# Subcommand 4: W3(e) Forward & Reverse Mixed-Version Rolling Compatibility
# ---------------------------------------------------------------------------

class _CompatEvidence:
    """Append each exchange before validation, outside the disposable cluster directory."""

    def __init__(self, stream):
        self.stream = stream
        self.direction = self.node = self.query = None

    def record(self, event: str, *, body: bytes | None = None, **fields) -> None:
        if body is not None:
            fields.update(
                body_base64=base64.b64encode(body).decode("ascii"),
                body_len=len(body), body_sha256=hashlib.sha256(body).hexdigest(),
            )
        entry = dict(event=event, direction=self.direction, node=self.node, query=self.query, **fields)
        print(json.dumps(entry, allow_nan=False), file=self.stream, flush=True)

    def counters(self, port: int, phase: str) -> dict[str, int]:
        # Read the same /metrics once. Keep the source lines before float conversion or zero filling.
        keys = {
            *PEER_BYTE_KEYS[:2], "hourwing_storage_rate_queries_total", "hourwing_storage_window_queries_total"
        }
        status, body = ql.get(port, "/metrics")
        if status != 200:
            self.record(phase, port=port, method="GET", path="/metrics", status=status, body=body)
            raise RuntimeError(f"/metrics returned {status}")
        lines = [line for line in body.decode().splitlines() if line.rpartition(" ")[0] in keys]
        self.record(phase, port=port, method="GET", path="/metrics", status=status, lines=lines)
        counters = {k: int(float(v)) for k, v in (line.rsplit(" ", 1) for line in lines)}
        if counters.keys() != keys or len(lines) != len(keys):
            raise RuntimeError(f"{phase}: missing or duplicate compatibility counters")
        return counters


def cmd_compat(args) -> dict:
    directory = getattr(args, "evidence_dir", None)
    if directory is None:
        return _run_compat(args, None)
    events = directory / "events.jsonl"
    summary = args.out.resolve()
    if args.out.exists() or args.out.is_symlink() or summary == events.resolve() or summary in events.resolve().parents:
        raise FileExistsError(f"compat requires a separate new summary file: {args.out}")
    directory.mkdir(mode=0o700, parents=True)
    with events.open("x", encoding="utf-8") as stream:
        evidence = _CompatEvidence(stream)
        try:
            report = _run_compat(args, evidence)
        except BaseException as exc:
            # Exception text can contain command lines and response excerpts.
            with suppress(OSError):
                evidence.record("error", exception=type(exc).__name__)
            raise
        evidence.direction = evidence.node = evidence.query = None
        evidence.record("complete", forward=report["forward"]["queries_verified"],
                        reverse=report["reverse"]["queries_verified"])
        return report


def _compat_anchor_gauge(tick: int, svc_idx: int) -> float:
    peak_tick = 1 + svc_idx
    return 1000.0 + (5 - abs(tick - peak_tick)) * 25.0 + svc_idx * 3.0


def _compat_q6_last_values(
    ledger: AlertLedger, eval_s: int
) -> dict[tuple[tuple[str, str], ...], float]:
    groups: dict[tuple[tuple[str, str], ...], float] = {}
    for lbl, pts in ledger._matching("alert_cpu_temp", {"env": "prod"}):
        at_eval = [v for (t, v) in pts if t == eval_s]
        if not at_eval:
            continue
        gkey = (("service", lbl["service"]),)
        val = at_eval[-1]
        groups[gkey] = val if gkey not in groups else max(groups[gkey], val)
    return groups


def _assert_compat_q6_distinguishable(
    ledger: AlertLedger, suite: list[dict], eval_s: int
) -> None:
    q6 = next(q for q in suite if q["name"] == "Q6_max_window")
    expected = q6["expected"]
    last_only = _compat_q6_last_values(ledger, eval_s)
    if not expected or expected.keys() != last_only.keys():
        raise RuntimeError(
            f"compat Q6 last-value coverage mismatch: expected={sorted(expected)} last={sorted(last_only)}"
        )
    for gkey, peak in expected.items():
        last_val = last_only[gkey]
        if not (peak > last_val) or check_map_close({gkey: last_val}, {gkey: peak}, "Q6_last")[0]:
            raise RuntimeError(
                f"compat Q6 group {gkey} peak {peak} is not distinguishable from last value {last_val}"
            )


def _run_compat(args, evidence: _CompatEvidence | None) -> dict:
    start_s = args.start
    ledger = AlertLedger()
    wl = AlertWorkload(counter_slots=400, hist_pods=64, gauge_slots=200, churn_pct=0.0)
    anchor_pods = {f"gpod-{i}-c0": i for i in range(len(SERVICES))}
    ticks_rows = []
    for t in range(6):
        ts_s = start_s + t * SCRAPE_S
        rows = wl.generate_tick(t, ts_s, allow_churn=False, allow_reset=True)
        for idx, (labels, row_ts, _) in enumerate(rows):
            if labels["__name__"] == "alert_cpu_temp":
                svc_idx = anchor_pods.get(labels["pod"])
                if svc_idx is not None:
                    rows[idx] = (labels, row_ts, _compat_anchor_gauge(t, svc_idx))
        ledger.record(rows)
        ticks_rows.append(rows)
    eval_s = start_s + 5 * SCRAPE_S
    suite = alert_query_suite(eval_s, ledger)
    _assert_compat_q6_distinguishable(ledger, suite, eval_s)

    def run_mixed(name: str, node1_bin: Path, peers_bin: Path) -> dict:
        if evidence:
            evidence.direction, evidence.node, evidence.query = name, None, None
            node1_sha, peers_sha = sha256_file(node1_bin), sha256_file(peers_bin)
            evidence.record(
                "direction", node1_sha256=node1_sha, peers_sha256=peers_sha,
                start_s=start_s, eval_s=eval_s, tablets=8, threads=args.threads, memory_mib=args.memory_mib,
            )
        with tempfile.TemporaryDirectory(prefix=f"hw-w3-compat-{name}-") as td:
            work = Path(td)
            ql.Cluster.create(work, tablets=8, route_key_shared_k={"large": 8})
            server_args = ("--memory-budget-mib", str(args.memory_mib), "--retention-period", "30d")
            c1 = ql.Cluster(work, node1_bin.resolve(), args.threads, server_args=server_args)
            c2 = ql.Cluster(work, peers_bin.resolve(), args.threads, server_args=server_args)
            if evidence:
                evidence.record("launch", http_ports=c1.http, node1=[1], peers=[2, 3])
            try:
                c1.launch(True, "n1", nodes=[1])
                c2.launch(True, "n23", nodes=[2, 3])
                c1.procs.update(c2.procs)
                c1.wait_ready()
                if evidence:
                    evidence.record("ready")
                    evidence.node = "node1"
                for rows in ticks_rows:
                    send_write_batches(c1.http[1], f"{HW_API}/write", rows, evidence=evidence)
                per_q = {}
                for q in suite:
                    for coord_label, port in (("node1", c1.http[1]), ("node2", c1.http[2])):
                        if evidence:
                            evidence.node, evidence.query = coord_label, q["name"]
                        before = evidence.counters(port, "before") if evidence else hw_query_counters(port)
                        ans = promql_instant(port, HW_API, q["expr"], eval_s, evidence=evidence)
                        ok, msg = check_map_close(ans, q["expected"], f"{name}:{coord_label}:{q['name']}")
                        if not ok:
                            raise RuntimeError(msg)
                        after = evidence.counters(port, "after") if evidence else hw_query_counters(port)
                        d = delta_counters(before, after)
                        per_q[f"{coord_label}:{q['name']}"] = {
                            "raw_bytes": d['hourwing_peer_read_body_bytes_total{kind="raw"}'],
                            "partial_bytes": d['hourwing_peer_read_body_bytes_total{kind="partial"}'],
                            "storage_rate": d["hourwing_storage_rate_queries_total"],
                            "storage_window": d["hourwing_storage_window_queries_total"],
                        }
                return {
                    "direction": name,
                    "node1_sha256": node1_sha if evidence else sha256_file(node1_bin),
                    "peers_sha256": peers_sha if evidence else sha256_file(peers_bin),
                    "queries_verified": len(per_q),
                    "details": per_q,
                }
            finally:
                failed = sys.exc_info()[0] is not None
                if failed:
                    c1.procs.update(c2.procs)
                try:
                    c1.stop()
                except Exception as exc:
                    if not (failed and evidence):
                        raise
                    with suppress(OSError):
                        evidence.record("cleanup_error", exception=type(exc).__name__)

    fwd = run_mixed("forward_w3_coord_old_peers", args.binary, args.older_binary)
    rev = run_mixed("reverse_old_coord_w3_peers", args.older_binary, args.binary)
    if evidence:
        evidence.direction, evidence.node, evidence.query = fwd["direction"], "node1", "Q1_rate_multi"
        evidence.record("assert_raw_fallback")
    # In forward mode, Q1_rate_multi on W3 node1 must cleanly fall back to raw when peers are older.
    fwd_q1 = fwd["details"]["node1:Q1_rate_multi"]
    if fwd_q1["raw_bytes"] <= 0:
        raise RuntimeError(f"expected clean raw fallback on older peers for Q1_rate_multi: {fwd_q1}")
    # Meanwhile Q6_max_window (already supported by older peers) stays pushed!
    if evidence:
        evidence.query = "Q6_max_window"
        evidence.record("assert_storage_window")
    fwd_q6 = fwd["details"]["node1:Q6_max_window"]
    if fwd_q6["storage_window"] != 1:
        raise RuntimeError(f"expected Q6_max_window to stay pushed on compatible peers: {fwd_q6}")
    return {
        "subcommand": "compat",
        "forward": fwd,
        "reverse": rev,
        "pass_mixed_version": True,
    }


# ---------------------------------------------------------------------------
# Subcommand 5: W3(e) Live Multi-Tenant Fairness & Client-Disconnect Cancel
# ---------------------------------------------------------------------------

def cmd_isolation(args) -> dict:
    start_s = args.start
    ledger = AlertLedger()
    wl = AlertWorkload(counter_slots=1200, hist_pods=64, gauge_slots=400, churn_pct=0.0)
    ticks_rows = []
    for t in range(6):
        ts_s = start_s + t * SCRAPE_S
        rows = wl.generate_tick(t, ts_s, allow_churn=False, allow_reset=False)
        ledger.record(rows)
        ticks_rows.append(rows)
    eval_s = start_s + 5 * SCRAPE_S
    exp_rate = ledger.expected_sum_rate(
        "alert_requests_total", {"env": "prod"}, ("service", "status"), eval_s, is_rate=True
    )

    with tempfile.TemporaryDirectory(prefix="hw-w3-isolation-") as td:
        cluster = start_hw_cluster(
            Path(td),
            args.binary,
            tablets=8,
            memory_mib=256,
            threads=2,
            extra_routes=("noisy", "quiet"),
        )
        try:
            for route_name in ("noisy", "quiet"):
                for rows in ticks_rows:
                    send_write_batches(cluster.http[1], f"/r/{route_name}/api/v1/write", rows)

            port = cluster.http[2]
            before = hw_query_counters(port)

            # 1. Flood tenant "noisy" with 24 concurrent heavy range queries while "quiet" runs instant alerts.
            noisy_statuses: list[int] = []
            quiet_statuses: list[int] = []
            quiet_lats: list[float] = []
            heavy_qs = urlencode({
                "query": 'sum by (pod, service, status) (rate({__name__=~"alert_requests_total"}[5m]))',
                "start": str(start_s),
                "end": str(eval_s),
                "step": "1",
                "timeout": "15s",
            })
            alert_qs = urlencode({
                "query": 'sum by (service, status) (rate(alert_requests_total{env="prod"}[5m]))',
                "time": str(eval_s),
                "timeout": "15s",
            })

            def noisy_worker():
                code, _ = ql.get(port, f"/r/noisy/api/v1/query_range?{heavy_qs}", timeout=20)
                return code

            def quiet_worker():
                t0 = time.monotonic()
                code, body = ql.get(port, f"/r/quiet/api/v1/query?{alert_qs}", timeout=20)
                dt = (time.monotonic() - t0) * 1000.0
                if code == 200:
                    ans = _instant_values(body, "isolation:quiet", eval_s)
                    ok, msg = check_map_close(ans, exp_rate, "isolation:quiet")
                    if not ok:
                        raise RuntimeError(msg)
                return code, dt

            with ThreadPoolExecutor(max_workers=28) as pool:
                nfuts = [pool.submit(noisy_worker) for _ in range(24)]
                time.sleep(0.02)
                qfuts = [pool.submit(quiet_worker) for _ in range(8)]
                for f in qfuts:
                    code, dt = f.result()
                    quiet_statuses.append(code)
                    quiet_lats.append(dt)
                for f in nfuts:
                    noisy_statuses.append(f.result())

            # 2. Active client TCP disconnect mid-query cancellation probe (real multi-series range query).
            for _ in range(6):
                sock = socket.create_connection(("127.0.0.1", port), timeout=5)
                req = (
                    f"GET /r/quiet/api/v1/query_range?{heavy_qs} HTTP/1.1\r\n"
                    f"Host: 127.0.0.1:{port}\r\nConnection: keep-alive\r\n\r\n"
                ).encode()
                sock.sendall(req)
                time.sleep(0.02)
                sock.close()

            time.sleep(0.5)
            after = hw_query_counters(port)
            d = delta_counters(before, after)
            _, metrics_raw = ql.get(port, "/metrics", timeout=10)
            metrics_text = metrics_raw.decode()
            m_now = ql.metrics(port)
            retained = int(m_now.get("hourwing_memory_query_retained_bytes", -1))
            no_tenant_label_leak = ("noisy" not in metrics_text) and ("quiet" not in metrics_text)

            noisy_429 = sum(1 for c in noisy_statuses if c == 429)
            quiet_200 = sum(1 for c in quiet_statuses if c == 200)
            return {
                "subcommand": "isolation",
                "binary_sha256": sha256_file(args.binary),
                "noisy_requests": len(noisy_statuses),
                "noisy_429_count": noisy_429,
                "quiet_requests": len(quiet_statuses),
                "quiet_200_count": quiet_200,
                "quiet_latency": summarize_ms(quiet_lats),
                "tenant_rejections_metric": d["hourwing_promql_tenant_rejections_total"],
                "cancelled_metric": d["hourwing_promql_cancelled_total"],
                "retained_query_bytes_after": retained,
                "no_tenant_label_leak": no_tenant_label_leak,
                "pass_w3e": (
                    noisy_429 > 0
                    and d["hourwing_promql_tenant_rejections_total"] > 0
                    and quiet_200 == len(quiet_statuses)
                    and d["hourwing_promql_cancelled_total"] > 0
                    and retained == 0
                    and no_tenant_label_leak
                ),
            }
        finally:
            cluster.stop()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_bytes = sub.add_parser("bytes")
    p_bytes.add_argument("--binary", type=Path, required=True)
    p_bytes.add_argument("--baseline-binary", type=Path)
    p_bytes.add_argument("--out", type=Path, required=True)
    p_bytes.add_argument("--start", type=int, default=None)
    p_bytes.add_argument("--counter-series", type=int, default=6000)
    p_bytes.add_argument("--hist-pods", type=int, default=1000)
    p_bytes.add_argument("--gauge-series", type=int, default=4000)
    p_bytes.add_argument("--scrapes", type=int, default=10)
    p_bytes.add_argument("--trials", type=int, default=10)
    p_bytes.add_argument("--tablets", type=int, default=16)
    p_bytes.add_argument("--memory-mib", type=int, default=1024)
    p_bytes.add_argument("--threads", type=int, default=4)

    p_mixed = sub.add_parser("mixed")
    p_mixed.add_argument("--binary", type=Path, required=True)
    p_mixed.add_argument("--out", type=Path, required=True)
    p_mixed.add_argument("--start", type=int, default=None)
    p_mixed.add_argument("--counter-series", type=int, default=6000)
    p_mixed.add_argument("--hist-pods", type=int, default=1000)
    p_mixed.add_argument("--gauge-series", type=int, default=4000)
    p_mixed.add_argument("--scrapes", type=int, default=10)
    p_mixed.add_argument("--duration-s", type=float, default=18.0)
    p_mixed.add_argument("--query-rounds", type=int, default=8)
    p_mixed.add_argument("--query-workers", type=int, default=1)
    p_mixed.add_argument("--write-workers", type=int, default=6)
    p_mixed.add_argument("--write-batch-size", type=int, default=200)
    p_mixed.add_argument("--tablets", type=int, default=16)
    p_mixed.add_argument("--memory-mib", type=int, default=1024)
    p_mixed.add_argument("--threads", type=int, default=4)
    p_mixed.add_argument("--mixed-first", action="store_true")

    p_fresh = sub.add_parser("freshness")
    p_fresh.add_argument("--engine", choices=("hourwing", "vm"), required=True)
    p_fresh.add_argument("--mode", choices=("pushdown", "ordinary"), default="pushdown")
    p_fresh.add_argument("--binary", type=Path)
    p_fresh.add_argument("--vm-bin", type=Path)
    p_fresh.add_argument("--out", type=Path, required=True)
    p_fresh.add_argument("--start", type=int, default=None)
    p_fresh.add_argument("--counter-series", type=int, default=2000)
    p_fresh.add_argument("--hist-pods", type=int, default=250)
    p_fresh.add_argument("--gauge-series", type=int, default=1000)
    p_fresh.add_argument("--warmup-ticks", type=int, default=6)
    p_fresh.add_argument("--cycles", type=int, default=20)
    p_fresh.add_argument("--period-ms", type=int, default=1000)
    p_fresh.add_argument("--churn-pct", type=float, default=0.20)
    p_fresh.add_argument("--tablets", type=int, default=16)
    p_fresh.add_argument("--memory-mib", type=int, default=1024)
    p_fresh.add_argument("--threads", type=int, default=4)

    p_compat = sub.add_parser("compat")
    p_compat.add_argument("--binary", type=Path, required=True)
    p_compat.add_argument("--older-binary", type=Path, required=True)
    p_compat.add_argument("--out", type=Path, required=True)
    p_compat.add_argument(
        "--evidence-dir", type=Path,
        help="Write events.jsonl with base64 HTTP bodies and counter lines. Both directory and --out must be new.",
    )
    p_compat.add_argument("--start", type=int, default=None)
    p_compat.add_argument("--memory-mib", type=int, default=512)
    p_compat.add_argument("--threads", type=int, default=2)

    p_iso = sub.add_parser("isolation")
    p_iso.add_argument("--binary", type=Path, required=True)
    p_iso.add_argument("--out", type=Path, required=True)
    p_iso.add_argument("--start", type=int, default=None)

    args = parser.parse_args()
    if args.start is None:
        # Keep default synthetic timestamps recent (within 30d retention, strictly in the past).
        args.start = int(time.time()) - 3600
    if args.cmd == "freshness":
        if args.engine == "hourwing" and args.binary is None:
            parser.error("--binary is required for --engine hourwing")
        if args.engine == "vm" and args.vm_bin is None:
            parser.error("--vm-bin is required for --engine vm")

    fn = {
        "bytes": cmd_bytes,
        "mixed": cmd_mixed,
        "freshness": cmd_freshness,
        "compat": cmd_compat,
        "isolation": cmd_isolation,
    }[args.cmd]
    report = fn(args)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    serialized = json.dumps(report, indent=2, allow_nan=False)
    if getattr(args, "evidence_dir", None) is not None:
        with args.out.open("x", encoding="utf-8") as output:
            output.write(serialized + "\n")
    else:
        args.out.write_text(serialized + "\n")
    print(serialized)


if __name__ == "__main__":
    main()

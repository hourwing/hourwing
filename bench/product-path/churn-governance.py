#!/usr/bin/env python3
"""W8 user-visible churn governance verification and B2 low-noise write-overhead framework.

Subcommands:
  truth     W8(a)+(b)+(c): independent client-side GovernanceLedger ground-truth
            verification of active series, new-series counts, exact per-series changing-label
            attribution (pure churn, initial distribution, recombination), tenant isolation,
            and per-product HTTP 429 contributor explanations.
  overhead  W8(d) B2 pre-registered low-noise benchmark:
            - Four independent evaluation units:
              1. steady_20k (fixed 20k active series)
              2. churn_20pct_20k (20k active series, 20% replacement per round)
              3. multi_tenant_8x4_20k_20pct (8 tenants x 4 products = 32 RouteKeys, 20k, 20% churn)
              4. multi_tenant_8x4_console_10s (unit 3 + 10s console polling of cluster & cardinality)
            - Pre-generated workloads outside timed windows with per-segment timestamp re-anchoring
              and zero-backfill / zero-future validation.
            - Generous pre-generated quota ceilings (identical for product & tenant) with strict
              ban on counting 429/non-2xx writes as throughput.
            - 3+3 pilot A/A noise baseline (OFF/OFF + ON/ON) and 16/32-pair ABBA/BAAB interleaved
              blocks with two-sided 95% paired t-interval (plus block-level and Bonferroni CIs).
            - Pass bar requires ALL THREE simultaneously:
              median(d) <= 3.0%, CI width < 3.0 pp, and CI upper bound <= 3.0%.
"""
from __future__ import annotations

import argparse
from fractions import Fraction
import hashlib
import http.client
import importlib.util
import json
import math
from pathlib import Path
import random
import statistics
import sys
import tempfile
import threading
import time

HERE = Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))

from wire import write_payload  # noqa: E402


def _load(name: str, filename: str):
    spec = importlib.util.spec_from_file_location(name, HERE / filename)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


ql = _load("hw_gov_ql", "query-latency.py")
cb = _load("hw_gov_cb", "churn-bench.py")

EVALUATION_UNITS: tuple[str, ...] = (
    "steady_20k",
    "churn_20pct_20k",
    "multi_tenant_8x4_20k_20pct",
    "multi_tenant_8x4_console_10s",
)

MULTI_TENANT_ROUTES: tuple[str, ...] = tuple(
    f"t{tenant}:p{prod}" for tenant in range(8) for prod in range(4)
)

# Exact two-sided 95% (p=0.975) and 4-unit Bonferroni 98.75% (p=0.99375) Student-t critical values.
_T_CRIT_975: dict[int, float] = {
    1: 12.7062047364,
    2: 4.3026527299,
    3: 3.1824463053,
    4: 2.7764451052,
    5: 2.5705818366,
    6: 2.4469118488,
    7: 2.3646242510,
    8: 2.3060041350,
    9: 2.2621571627,
    10: 2.2281388520,
    11: 2.2009851601,
    12: 2.1788128297,
    13: 2.1603686565,
    14: 2.1447866879,
    15: 2.1314495456,
    16: 2.1199052992,
    17: 2.1098155778,
    18: 2.1009220402,
    19: 2.0930240544,
    20: 2.0859634473,
    21: 2.0796138447,
    22: 2.0738730679,
    23: 2.0686576104,
    24: 2.0638985616,
    25: 2.0595385528,
    26: 2.0555294386,
    27: 2.0518305165,
    28: 2.0484071418,
    29: 2.0452296421,
    30: 2.0422724563,
    31: 2.0395134464,
    32: 2.0369333435,
    40: 2.0210753830,
    47: 2.0117405137,
    60: 2.0002978211,
    63: 1.9983405418,
    120: 1.9799304051,
}

_T_CRIT_99375: dict[int, float] = {
    1: 50.9233463721,
    2: 8.8599941628,
    3: 5.3676407170,
    4: 4.3147228541,
    5: 3.8100180268,
    6: 3.5211920593,
    7: 3.3352809106,
    8: 3.2058821244,
    9: 3.1108785772,
    10: 3.0382315386,
    11: 2.9808926520,
    12: 2.9345258843,
    13: 2.8962614231,
    14: 2.8641428629,
    15: 2.8367780914,
    16: 2.8131639507,
    17: 2.7925673308,
    18: 2.7744374175,
    19: 2.7583576174,
    20: 2.7439971019,
    23: 2.7087570545,
    24: 2.6990831234,
    30: 2.6535963876,
    31: 2.6476161306,
    32: 2.6420297236,
    47: 2.5831942416,
    63: 2.5535941279,
    120: 2.5177225537,
}


def student_t_critical(df: int, *, bonferroni_units: int = 1) -> float:
    """Two-sided 95% Student-t critical value (with optional 4-unit Bonferroni adjustment)."""
    if df < 1:
        raise ValueError(f"degrees of freedom must be >= 1, got {df}")
    if bonferroni_units == 1:
        table = _T_CRIT_975
        z = 1.959963984540054
    elif bonferroni_units == 4:
        table = _T_CRIT_99375
        z = 2.497705474410229
    else:
        # General Bonferroni two-sided alpha = 0.05 / k via normal quantile + Cornish-Fisher expansion.
        p = 1.0 - (0.025 / bonferroni_units)
        z = statistics.NormalDist().inv_cdf(p)
        table = {}
    if df in table:
        return table[df]
    if table:
        keys = sorted(table)
        if df < keys[-1]:
            lo = max(k for k in keys if k < df)
            hi = min(k for k in keys if k > df)
            # Linear interpolation in 1/df is accurate to < 1e-4 for Student-t.
            w = (1.0 / df - 1.0 / lo) / (1.0 / hi - 1.0 / lo)
            return table[lo] + w * (table[hi] - table[lo])
    # Cornish-Fisher expansion for large df.
    g1 = (z**3 + z) / 4.0
    g2 = (5.0 * z**5 + 16.0 * z**3 + 3.0 * z) / 96.0
    g3 = (3.0 * z**7 + 19.0 * z**5 + 17.0 * z**3 - 15.0 * z) / 384.0
    return z + g1 / df + g2 / (df**2) + g3 / (df**3)


def build_abba_schedule(pairs: int, seed: int = 1) -> list[dict]:
    """Builds balanced ABBA/BAAB interleaved 2-pair blocks (A=OFF, B=ON).

    Requires an even number of pairs >= 2 (recommended: 16 pairs / 8 blocks or 32 pairs / 16 blocks).
    """
    if pairs < 2 or pairs % 2 != 0:
        raise ValueError(f"ABBA/BAAB schedule requires an even pairs >= 2, got {pairs}")
    blocks = pairs // 2
    patterns = ["ABBA" if i % 2 == 0 else "BAAB" for i in range(blocks)]
    rng = random.Random(seed)
    rng.shuffle(patterns)
    schedule: list[dict] = []
    pair_idx = 0
    for block_idx, pattern in enumerate(patterns):
        # ABBA -> pair 0: (OFF, ON), pair 1: (ON, OFF)
        # BAAB -> pair 0: (ON, OFF), pair 1: (OFF, ON)
        orders = (("off", "on"), ("on", "off")) if pattern == "ABBA" else (("on", "off"), ("off", "on"))
        for slot, order in enumerate(orders):
            pair_idx += 1
            schedule.append(
                {
                    "pair": pair_idx,
                    "block": block_idx + 1,
                    "block_pattern": pattern,
                    "block_slot": slot,
                    "order": order,
                    "order_label": f"{order[0].upper()}->{order[1].upper()}",
                }
            )
    return schedule


def paired_drop_pct(off_sps: float, on_sps: float) -> float:
    """Unrounded paired throughput drop d_i = 100 * (1 - on_sps / off_sps)."""
    if off_sps <= 0.0:
        raise ValueError(f"off_sps must be > 0, got {off_sps}")
    return 100.0 * (1.0 - (on_sps / off_sps))


def evaluate_paired_verdict(
    drops_pct: list[float],
    *,
    bonferroni_units: int = 1,
    max_drop_pct: float = 3.0,
    max_ci_width_pct: float = 3.0,
) -> dict:
    """Evaluates B2 pre-registered verdict on unrounded paired drops d_i.

    Passing requires ALL THREE simultaneously:
      1. median(d) <= 3.0%
      2. two-sided 95% paired t-CI full width < 3.0 percentage points
      3. two-sided 95% paired t-CI upper bound <= 3.0%
    """
    n = len(drops_pct)
    if n < 2:
        raise ValueError(f"paired t-interval requires at least 2 pairs, got {n}")
    med = statistics.median(drops_pct)
    mean = statistics.fmean(drops_pct)
    sd = statistics.stdev(drops_pct)
    se = sd / math.sqrt(n)
    t_crit = student_t_critical(n - 1, bonferroni_units=1)
    half = t_crit * se
    ci_low = mean - half
    ci_high = mean + half
    ci_width = ci_high - ci_low

    passed = (med <= max_drop_pct) and (ci_width < max_ci_width_pct) and (ci_high <= max_drop_pct)
    if passed:
        verdict = "pass"
    elif ci_low > max_drop_pct:
        verdict = "fail_regression"
    else:
        verdict = "inconclusive"

    out: dict = {
        "n_pairs": n,
        "median_drop_pct": med,
        "mean_drop_pct": mean,
        "sd_drop_pct": sd,
        "se_drop_pct": se,
        "t_crit_95": t_crit,
        "ci95_low_pct": ci_low,
        "ci95_high_pct": ci_high,
        "ci95_width_pct": ci_width,
        "pass_median": med <= max_drop_pct,
        "pass_width": ci_width < max_ci_width_pct,
        "pass_upper": ci_high <= max_drop_pct,
        "passed": passed,
        "verdict": verdict,
    }

    # Block-level ABBA/BAAB summary (average of each adjacent 2-pair block) to guard against
    # within-block autocorrelation.
    if n >= 4 and n % 2 == 0:
        block_means = [0.5 * (drops_pct[i] + drops_pct[i + 1]) for i in range(0, n, 2)]
        nb = len(block_means)
        b_mean = statistics.fmean(block_means)
        b_sd = statistics.stdev(block_means)
        b_se = b_sd / math.sqrt(nb)
        b_t = student_t_critical(nb - 1, bonferroni_units=1)
        b_half = b_t * b_se
        out["block_level"] = {
            "n_blocks": nb,
            "block_means_pct": block_means,
            "mean_drop_pct": b_mean,
            "sd_drop_pct": b_sd,
            "ci95_low_pct": b_mean - b_half,
            "ci95_high_pct": b_mean + b_half,
            "ci95_width_pct": 2.0 * b_half,
        }

    if bonferroni_units > 1:
        tb = student_t_critical(n - 1, bonferroni_units=bonferroni_units)
        hb = tb * se
        out["bonferroni"] = {
            "units": bonferroni_units,
            "t_crit": tb,
            "ci_low_pct": mean - hb,
            "ci_high_pct": mean + hb,
            "ci_width_pct": 2.0 * hb,
        }

    return out


def evaluate_aa_pilot(
    off_off_pairs: list[tuple[float, float]],
    on_on_pairs: list[tuple[float, float]],
    *,
    sd_threshold_pct: float = 2.5,
) -> dict:
    """Summarizes 3+3 pilot A/A noise baseline (OFF/OFF and ON/ON) per REPORT.md §5.3."""
    def _summarize(pairs: list[tuple[float, float]]) -> dict:
        if len(pairs) < 2:
            raise ValueError("A/A pilot group requires at least 2 pairs")
        diffs = [paired_drop_pct(a, b) for a, b in pairs]
        all_sps = [x for pair in pairs for x in pair]
        med = statistics.median(all_sps)
        spread_pct = (max(all_sps) - min(all_sps)) / max(med, 1.0) * 100.0
        sd = statistics.stdev(diffs)
        return {
            "pairs": [{"first_sps": a, "second_sps": b, "diff_pct": d} for (a, b), d in zip(pairs, diffs)],
            "median_sps": med,
            "range_over_median_pct": spread_pct,
            "sd_diff_pct": sd,
        }

    off_summary = _summarize(off_off_pairs)
    on_summary = _summarize(on_on_pairs)
    max_sd = max(off_summary["sd_diff_pct"], on_summary["sd_diff_pct"])
    return {
        "off_off": off_summary,
        "on_on": on_summary,
        "max_sd_pct": max_sd,
        "noise_ok": max_sd <= sd_threshold_pct,
        "recommended_warmup_seconds": 60 if max_sd <= sd_threshold_pct else 120,
        "recommended_measure_seconds": 180 if max_sd <= sd_threshold_pct else 300,
    }


def compute_perf_quota_bounds(
    unique_series_upper_bound: int,
    tablets: int,
    *,
    safety_factor: float = 2.0,
) -> dict[str, int]:
    """Computes generous, identical cluster-wide quota ceilings for performance segments.

    Accounts for static per-shard allocation and hot-shard skew (`* max(tablets, 1) * safety_factor`)
    so quota enforcement stays enabled throughout B2 benchmarks with ZERO HTTP 429 rejections.
    """
    if unique_series_upper_bound < 1:
        raise ValueError("unique_series_upper_bound must be >= 1")
    scale = max(tablets, 1) * max(safety_factor, 1.0)
    cap = int(math.ceil(unique_series_upper_bound * scale))
    return {
        "max_active_series": cap,
        "new_series_burst": cap * 2,
        "max_new_series_per_hour": cap * 4,
    }


def compute_reanchored_start_ms(
    segment_now_ms: int,
    total_rounds: int,
    *,
    step_ms: int = 15_000,
    targets: int = 1,
    safety_margin_ms: int = 10_000,
    active_window_ms: int = 2 * 60 * 60 * 1000,
) -> int:
    """Computes a segment-anchored start timestamp keeping all rounds inside the live 2h window.

    Accounts for both round span `(total_rounds - 1) * step_ms` and target scrape offset
    `(targets - 1) * (step_ms // targets)` so no target produces future or backfill timestamps.
    """
    if targets < 1 or step_ms < 1:
        raise ValueError("targets and step_ms must be >= 1")
    target_span_ms = (targets - 1) * (step_ms // targets)
    span_ms = max(total_rounds - 1, 0) * step_ms + target_span_ms
    max_span = active_window_ms - 60_000 - safety_margin_ms
    if span_ms > max_span:
        raise ValueError(
            f"segment logical span {span_ms}ms exceeds safe live window {max_span}ms; "
            "compress logical step_ms before re-anchoring"
        )
    return segment_now_ms - safety_margin_ms - span_ms


def validate_zero_backfill_and_future(
    start_ms: int,
    total_rounds: int,
    step_ms: int,
    segment_now_ms: int,
    *,
    targets: int = 1,
    active_window_ms: int = 2 * 60 * 60 * 1000,
) -> dict[str, int]:
    """Verifies every logical (target, round) timestamp falls strictly in `(now - 2h, now]`."""
    backfill_rounds = 0
    future_rounds = 0
    cutoff_ms = segment_now_ms - active_window_ms + 60_000
    target_span_ms = max(targets - 1, 0) * (step_ms // max(targets, 1))
    for r in range(total_rounds):
        first_ts = start_ms + r * step_ms
        last_ts = first_ts + target_span_ms
        if first_ts <= cutoff_ms:
            backfill_rounds += 1
        if last_ts > segment_now_ms:
            future_rounds += 1
    if backfill_rounds > 0 or future_rounds > 0:
        raise ValueError(
            f"re-anchored timestamps failed zero-backfill/future check: "
            f"backfill_rounds={backfill_rounds}, future_rounds={future_rounds}"
        )
    return {"backfill_rounds": backfill_rounds, "future_rounds": future_rounds}


def validate_route_acks(
    replay_res: dict,
    expected_urls: list[str],
    expected_samples_per_route: int,
) -> dict[str, dict[str, int]]:
    """Verify multi-route replay delivered non-empty, exact sample counts to EVERY route."""
    if len(expected_urls) <= 1:
        return {}
    route_acks = replay_res.get("route_acks")
    if not isinstance(route_acks, dict):
        raise RuntimeError("multi-route replay missing route_acks breakdown")
    missing = [u for u in expected_urls if u not in route_acks]
    if missing:
        raise RuntimeError(f"multi-route replay missing routes: {missing[:4]}")
    summary: dict[str, dict[str, int]] = {}
    for u in expected_urls:
        entry = route_acks[u]
        reqs = int(entry.get("requests_ok", 0))
        samples = int(entry.get("acked_samples", 0))
        if reqs <= 0 or samples != expected_samples_per_route:
            raise RuntimeError(
                f"route {u} ack mismatch: requests_ok={reqs}, acked_samples={samples} "
                f"(expected {expected_samples_per_route})"
            )
        summary[u] = {"requests_ok": reqs, "acked_samples": samples}
    return summary


def validate_perf_replay_no_rejects(replay_res: dict) -> None:
    """Strictly bans counting HTTP 429, non-2xx, or timed-out writes as performance throughput."""
    for field in ("http_429", "status_429", "rejected_samples", "non_2xx", "errors", "timeouts"):
        val = replay_res.get(field, 0)
        if isinstance(val, (int, float)) and val > 0:
            raise RuntimeError(
                f"performance segment had {field}={val}; rejected writes may never count toward throughput"
            )
    status_counts = replay_res.get("status_counts")
    if isinstance(status_counts, dict):
        bad = {k: v for k, v in status_counts.items() if str(k) not in ("200", "204") and v}
        if bad:
            raise RuntimeError(f"performance segment recorded non-2xx HTTP statuses: {bad}")


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


class GovernanceLedger:
    """Independent ground-truth tracker for multi-tenant active series and exact per-series attribution."""

    def __init__(self) -> None:
        # (product, metric, tuple(sorted(labels))) -> True
        self.series: set[tuple[str, str, tuple[tuple[str, str], ...]]] = set()

    @staticmethod
    def tenant_of(product: str) -> str:
        return product.split(":", 1)[0]

    def record(self, product: str, rows: list[tuple[dict[str, str], int, float]]) -> int:
        added = 0
        for labels, _ts_s, _val in rows:
            metric = labels["__name__"]
            rest = tuple(sorted((k, v) for k, v in labels.items() if k != "__name__"))
            key = (product, metric, rest)
            if key not in self.series:
                self.series.add(key)
                added += 1
        return added

    def expected_counts(self) -> dict:
        by_tenant: dict[str, int] = {}
        by_product: dict[str, int] = {}
        by_metric: dict[tuple[str, str], int] = {}
        by_label: dict[str, int] = {}
        metric_label_vals: dict[tuple[str, str], dict[str, set[str]]] = {}
        metric_series_cnt: dict[tuple[str, str], int] = {}

        for product, metric, labels in self.series:
            tenant = self.tenant_of(product)
            by_tenant[tenant] = by_tenant.get(tenant, 0) + 1
            by_product[product] = by_product.get(product, 0) + 1
            by_metric[(product, metric)] = by_metric.get((product, metric), 0) + 1
            metric_series_cnt[(product, metric)] = metric_series_cnt.get((product, metric), 0) + 1
            lvals = metric_label_vals.setdefault((product, metric), {})
            for k, v in labels:
                by_label[k] = by_label.get(k, 0) + 1
                lvals.setdefault(k, set()).add(v)

        changing_labels: set[str] = set()
        static_labels: set[str] = set()
        for (_prod, _metric), lvals in metric_label_vals.items():
            for k, vals in lvals.items():
                if len(vals) > 1:
                    changing_labels.add(k)
        for k in by_label:
            if k not in changing_labels:
                static_labels.add(k)

        return {
            "total": len(self.series),
            "by_tenant": by_tenant,
            "by_product": by_product,
            "by_metric": by_metric,
            "by_label": by_label,
            "changing_labels": sorted(changing_labels),
            "static_labels": sorted(static_labels),
        }

    @staticmethod
    def attribute_exact_window(
        baseline_rows: list[tuple[str, dict[str, str]]],
        created_rows: list[tuple[str, dict[str, str]]],
    ) -> dict:
        """Independent §2.1/§2.4 per-series attribution oracle (zero D-1 heuristic).

        Computes exact cross-primary baseline value sets B per `(product, metric, label)`,
        finds C_i = {label | v_i not in B} for each newly created series i, routes C_i == empty
        to `recombination_new_series`, routes metrics with empty baseline to `initial_distribution`,
        and splits votes equally across C_i with deterministic Hamilton largest-remainder rounding.
        """
        baseline_vals: dict[tuple[str, str], dict[str, set[str]]] = {}
        baseline_metrics: set[tuple[str, str]] = set()
        for prod, labels in baseline_rows:
            metric = labels["__name__"]
            pm = (prod, metric)
            baseline_metrics.add(pm)
            lmap = baseline_vals.setdefault(pm, {})
            for k, v in labels.items():
                if k != "__name__":
                    lmap.setdefault(k, set()).add(v)

        pure_votes: dict[str, Fraction] = {}
        init_votes: dict[str, Fraction] = {}
        recombination = 0
        initial_total = 0
        pure_total = 0

        # Group created rows by (product, metric) for initial-distribution multi-value check.
        created_by_pm: dict[tuple[str, str], list[dict[str, str]]] = {}
        for prod, labels in created_rows:
            created_by_pm.setdefault((prod, labels["__name__"]), []).append(labels)

        for pm, rows in created_by_pm.items():
            if pm not in baseline_metrics:
                # Known empty baseline -> initial_distribution (never masquerades as pure churn).
                initial_total += len(rows)
                vals_by_label: dict[str, set[str]] = {}
                for labels in rows:
                    for k, v in labels.items():
                        if k != "__name__":
                            vals_by_label.setdefault(k, set()).add(v)
                multi = sorted(k for k, vs in vals_by_label.items() if len(vs) > 1)
                if multi:
                    share = Fraction(len(rows), len(multi))
                    for k in multi:
                        init_votes[k] = init_votes.get(k, Fraction(0)) + share
                continue

            bmap = baseline_vals.get(pm, {})
            for labels in rows:
                changed = sorted(
                    k
                    for k, v in labels.items()
                    if k != "__name__" and v not in bmap.get(k, set())
                )
                if not changed:
                    recombination += 1
                else:
                    pure_total += 1
                    share = Fraction(1, len(changed))
                    for k in changed:
                        pure_votes[k] = pure_votes.get(k, Fraction(0)) + share

        def _hamilton_round(votes: dict[str, Fraction], target: int) -> dict[str, int]:
            floors = {k: int(v) for k, v in votes.items()}
            rems = sorted(
                ((v - floors[k], k) for k, v in votes.items()),
                key=lambda item: (-item[0], item[1]),
            )
            leftover = target - sum(floors.values())
            for _, k in rems[: max(leftover, 0)]:
                floors[k] += 1
            return {k: v for k, v in floors.items() if v > 0}

        return {
            "pure_churn_total": pure_total,
            "recombination_new_series": recombination,
            "initial_new_series": initial_total,
            "pure_churn_by_label": _hamilton_round(pure_votes, pure_total),
            "initial_distribution": _hamilton_round(init_votes, initial_total),
        }


class _ConsolePoller:
    """Periodic 10s console poller hitting cluster & cardinality status identically on OFF/ON runs."""

    def __init__(self, port: int, *, interval_s: float = 10.0, window: str = "15m") -> None:
        self.port = port
        self.interval_s = interval_s
        self.window = window
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self.cluster_latencies_ms: list[float] = []
        self.cardinality_latencies_ms: list[float] = []
        self.errors: int = 0
        self.partial_responses: int = 0
        self.consistency_errors: int = 0
        self.first_consistency_error: str | None = None
        self.max_cut_age_ms: int = 0

    def start(self) -> None:
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def stop(self) -> dict:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=5.0)
        def _pct(vals: list[float], q: float) -> float:
            if not vals:
                return 0.0
            s = sorted(vals)
            idx = min(int(math.ceil(q * len(s))) - 1, len(s) - 1)
            return round(s[max(idx, 0)], 3)
        return {
            "polls": len(self.cardinality_latencies_ms),
            "errors": self.errors,
            "partial_responses": self.partial_responses,
            "consistency_errors": self.consistency_errors,
            "first_consistency_error": self.first_consistency_error,
            "cluster_p50_ms": _pct(self.cluster_latencies_ms, 0.50),
            "cluster_p99_ms": _pct(self.cluster_latencies_ms, 0.99),
            "cardinality_p50_ms": _pct(self.cardinality_latencies_ms, 0.50),
            "cardinality_p99_ms": _pct(self.cardinality_latencies_ms, 0.99),
            "max_cut_age_ms": self.max_cut_age_ms,
        }

    def _run(self) -> None:
        while not self._stop.is_set():
            t0 = time.monotonic()
            try:
                code, _ = ql.get(self.port, "/api/v1/status/cluster", timeout=10)
                self.cluster_latencies_ms.append((time.monotonic() - t0) * 1000.0)
                if code != 200:
                    self.errors += 1
            except Exception:
                self.errors += 1

            t1 = time.monotonic()
            try:
                code, body = ql.get(
                    self.port,
                    f"/api/v1/status/cardinality?window={self.window}&limit=10",
                    timeout=10,
                )
                self.cardinality_latencies_ms.append((time.monotonic() - t1) * 1000.0)
                if code != 200:
                    self.errors += 1
                else:
                    data = json.loads(body).get("data", {})
                    if data.get("partial"):
                        self.partial_responses += 1
                    else:
                        c_errs = validate_cardinality_response_consistency(data)
                        if c_errs:
                            self.consistency_errors += 1
                            self.errors += 1
                            if self.first_consistency_error is None:
                                self.first_consistency_error = c_errs[0]
                    cov = data.get("coverage", {})
                    as_of = cov.get("as_of_ms")
                    if isinstance(as_of, int):
                        age = max(int(time.time() * 1000) - as_of, 0)
                        self.max_cut_age_ms = max(self.max_cut_age_ms, age)
            except Exception:
                self.errors += 1

            self._stop.wait(self.interval_s)


def send_batch(port: int, path: str, rows: list[tuple[dict[str, str], int, float]]) -> tuple[int, bytes]:
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=30)
    headers = {
        "Content-Encoding": "snappy",
        "Content-Type": "application/x-protobuf",
        "X-Prometheus-Remote-Write-Version": "0.1.0",
    }
    try:
        payload = write_payload(rows)
        conn.request("POST", path, body=payload, headers=headers)
        resp = conn.getresponse()
        return resp.status, resp.read()
    finally:
        conn.close()


def send_all(port: int, path: str, rows: list[tuple[dict[str, str], int, float]], batch_size: int = 400) -> None:
    for i in range(0, len(rows), batch_size):
        code, body = send_batch(port, path, rows[i : i + batch_size])
        if code not in (200, 204):
            raise RuntimeError(f"POST {path} failed HTTP {code}: {body[:240]!r}")


def get_json(port: int, path: str) -> dict:
    code, body = ql.get(port, path, timeout=30)
    if code != 200:
        raise RuntimeError(f"GET {path} failed HTTP {code}: {body[:240]!r}")
    return json.loads(body)


def start_cluster(
    work: Path,
    binary: Path,
    *,
    tablets: int,
    routes: tuple[str, ...],
    quotas: dict,
    governance_enabled: bool = True,
    memory_mib: int = 1024,
    threads: int = 4,
):
    work.mkdir(parents=True, exist_ok=True)
    widths = {r: tablets for r in routes}
    ql.Cluster.create(work, tablets=tablets, route_key_shared_k=widths)
    cfg_path = work / "cluster.json"
    cfg = json.loads(cfg_path.read_text())
    cfg["cardinality_quotas"] = {
        "scopes": quotas.get("scopes", {}),
        "tenants": quotas.get("tenants", {}),
        "governance_enabled": governance_enabled,
    }
    cfg_path.write_text(json.dumps(cfg))
    args = ("--memory-budget-mib", str(memory_mib), "--retention-period", "30d")
    cluster = ql.Cluster(work, binary.resolve(), threads, server_args=args)
    cluster.start(True, "boot")
    return cluster


def parse_metric_value(metrics_text: str, name: str) -> float | None:
    prefix = name + " "
    for line in metrics_text.splitlines():
        if line.startswith(prefix):
            return float(line[len(prefix) :].strip())
    return None


_MUTUALLY_EXCLUSIVE_NEW_SERIES_KEYS: tuple[str, ...] = (
    "pure_churn_attributed_new_series",
    "initial_new_series",
    "recombination_new_series",
    "incomplete_new_series",
)


def _is_nonneg_int(value: object) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value >= 0


def validate_cardinality_response_consistency(response_or_data: dict) -> list[str]:
    """Validate exact new-series conservation within one `/api/v1/status/cardinality` response.

    Enforces exact conservation only when the response guarantees complete v2 semantics:
    `enabled` is not False, `partial` is not True, no active-only fallback or node failures,
    `coverage.baseline_complete` is True, `overflow_active_series == 0`, and all four mutually
    exclusive new-series partition fields are present.

    Does not assume Top-N sums or share percentages total 100% (truncation, rounding,
    multi-label overlap, absent mandatory labels, or single-label initial metrics) and does
    not constrain HLL `distinct_new_values` estimates or reject valid cross-minute responses
    whose counts remain conserved.
    """
    if not isinstance(response_or_data, dict):
        return ["cardinality response payload must be a JSON object"]
    api_data = (
        response_or_data["data"]
        if isinstance(response_or_data.get("data"), dict) and "totals" not in response_or_data
        else response_or_data
    )
    if api_data.get("enabled") is False:
        return []
    if api_data.get("partial") is True:
        return []
    if int(api_data.get("active_only_fallback_nodes") or 0) > 0:
        return []
    if api_data.get("failure_reasons"):
        return []

    coverage = api_data.get("coverage")
    if not isinstance(coverage, dict) or coverage.get("baseline_complete") is not True:
        return []

    totals = api_data.get("totals")
    if not isinstance(totals, dict):
        return ["cardinality response missing totals object"]
    if int(totals.get("overflow_active_series") or 0) > 0:
        return []
    if "new_series_in_window" not in totals or not all(
        k in totals for k in _MUTUALLY_EXCLUSIVE_NEW_SERIES_KEYS
    ):
        return []

    errors: list[str] = []
    for k in ("new_series_in_window", *_MUTUALLY_EXCLUSIVE_NEW_SERIES_KEYS):
        if not _is_nonneg_int(totals[k]):
            errors.append(f"totals.{k}={totals[k]!r} must be a non-negative integer")
    if errors:
        return errors

    new_in_window = totals["new_series_in_window"]
    pure_churn = totals["pure_churn_attributed_new_series"]
    initial_new = totals["initial_new_series"]
    recomb = totals["recombination_new_series"]
    incomplete = totals["incomplete_new_series"]
    partition_sum = pure_churn + initial_new + recomb + incomplete

    timing_ctx = (
        f"as_of_ms={coverage.get('as_of_ms')}, "
        f"generated_at_ms={api_data.get('generated_at_ms')}, "
        f"bucket_start_ms={coverage.get('bucket_start_ms')}"
    )
    if new_in_window != partition_sum:
        errors.append(
            "totals.new_series_in_window conservation mismatch: "
            f"new_series_in_window={new_in_window} != "
            f"pure_churn({pure_churn}) + initial({initial_new}) + "
            f"recombination({recomb}) + incomplete({incomplete}) = {partition_sum} "
            f"(delta={new_in_window - partition_sum}; {timing_ctx})"
        )

    if "attributed_new_series" in totals:
        attributed = totals["attributed_new_series"]
        if not _is_nonneg_int(attributed):
            errors.append(f"totals.attributed_new_series={attributed!r} must be a non-negative integer")
        else:
            if attributed < pure_churn:
                errors.append(
                    f"totals.attributed_new_series={attributed} < "
                    f"pure_churn_attributed_new_series={pure_churn} ({timing_ctx})"
                )
            if attributed > pure_churn + initial_new:
                errors.append(
                    f"totals.attributed_new_series={attributed} > "
                    f"pure_churn({pure_churn}) + initial({initial_new}) ({timing_ctx})"
                )
            if attributed > new_in_window:
                errors.append(
                    f"totals.attributed_new_series={attributed} > "
                    f"new_series_in_window={new_in_window} ({timing_ctx})"
                )

    for array_name in ("top_tenants", "top_products", "top_metrics", "top_labels"):
        rows = api_data.get(array_name)
        if not isinstance(rows, list):
            continue
        for idx, row in enumerate(rows):
            if not isinstance(row, dict) or "new_series" not in row:
                continue
            val = row["new_series"]
            if not _is_nonneg_int(val):
                errors.append(f"{array_name}[{idx}].new_series={val!r} must be a non-negative integer")
            elif val > new_in_window:
                errors.append(
                    f"{array_name}[{idx}].new_series={val} > "
                    f"totals.new_series_in_window={new_in_window} ({timing_ctx})"
                )

    return errors


def compare_against_ledger(api_data: dict, expected: dict) -> list[str]:
    """Compare `/api/v1/status/cardinality` response against independent GovernanceLedger truth."""
    errors: list[str] = []
    if api_data.get("partial") is True:
        errors.append("API returned partial=True; incomplete results cannot satisfy ground-truth check")
    errors.extend(validate_cardinality_response_consistency(api_data))
    totals = api_data.get("totals", {})
    if totals.get("overflow_active_series", 0) > 0:
        errors.append(f"totals.overflow_active_series={totals.get('overflow_active_series')} > 0")
    if totals.get("active_series") != expected["total"]:
        errors.append(f"totals.active_series={totals.get('active_series')} != {expected['total']}")
    if totals.get("new_series_in_window") != expected["total"]:
        errors.append(
            f"totals.new_series_in_window={totals.get('new_series_in_window')} != {expected['total']}"
        )
    if totals.get("attributed_new_series") != expected["total"]:
        errors.append(
            f"totals.attributed_new_series={totals.get('attributed_new_series')} != {expected['total']}"
        )

    got_tenants = {r["tenant"]: (r["active_series"], r["new_series"]) for r in api_data["top_tenants"]}
    for t, exp in expected["by_tenant"].items():
        if got_tenants.get(t) != (exp, exp):
            errors.append(f"tenant {t}: got {got_tenants.get(t)} != ({exp}, {exp})")

    got_products = {r["product"]: (r["active_series"], r["new_series"]) for r in api_data["top_products"]}
    for p, exp in expected["by_product"].items():
        if got_products.get(p) != (exp, exp):
            errors.append(f"product {p}: got {got_products.get(p)} != ({exp}, {exp})")

    got_metrics = {
        (r["product"], r["metric"]): (r["active_series"], r["new_series"])
        for r in api_data["top_metrics"]
    }
    for key, exp in expected["by_metric"].items():
        if got_metrics.get(key) != (exp, exp):
            errors.append(f"metric {key}: got {got_metrics.get(key)} != ({exp}, {exp})")

    got_labels = {r["label"]: (r["active_series"], r["new_series"]) for r in api_data["top_labels"]}
    for l, exp in expected["by_label"].items():
        if got_labels.get(l) != (exp, exp):
            errors.append(f"label {l}: got {got_labels.get(l)} != ({exp}, {exp})")

    attr_labels = [r["label"] for r in api_data["churn_attribution"]["by_label"]]
    if set(attr_labels) != set(expected["changing_labels"]):
        errors.append(
            f"attributed changing labels {attr_labels} != expected {expected['changing_labels']}"
        )
    for static_lbl in expected["static_labels"]:
        if static_lbl in attr_labels:
            errors.append(f"static label {static_lbl!r} wrongly attributed churn")
    return errors


def run_truth(args: argparse.Namespace) -> dict:
    binary = Path(args.binary).resolve()
    now_s = int(time.time()) - 30
    routes = (
        "acme:payments",
        "acme:orders",
        "beta:search",
        "acme:limited-active",
        "acme:limited-rate",
    )
    quotas = {
        "scopes": {
            "acme:payments": {"max_active_series": 50_000, "new_series_burst": 50_000, "max_new_series_per_hour": 100_000},
            "acme:orders": {"max_active_series": 50_000, "new_series_burst": 50_000, "max_new_series_per_hour": 100_000},
            "beta:search": {"max_active_series": 50_000, "new_series_burst": 50_000, "max_new_series_per_hour": 100_000},
            "acme:limited-active": {"max_active_series": 50, "new_series_burst": 500, "max_new_series_per_hour": 1000},
            "acme:limited-rate": {"max_active_series": 5000, "new_series_burst": 40, "max_new_series_per_hour": 0},
        },
        "tenants": {
            "acme": {"max_active_series": 200_000, "new_series_burst": 200_000, "max_new_series_per_hour": 400_000},
            "beta": {"max_active_series": 200_000, "new_series_burst": 200_000, "max_new_series_per_hour": 400_000},
        },
    }
    ledger = GovernanceLedger()

    with tempfile.TemporaryDirectory(prefix="hw-w8-truth-") as td:
        work = Path(td)
        cluster = start_cluster(work, binary, tablets=args.tablets, routes=routes, quotas=quotas)
        try:
            ports = list(cluster.http.values())
            for r in routes:
                for _ in range(30):
                    code, _ = send_batch(ports[0], f"/r/{r}/api/v1/write", [])
                    if code == 204:
                        break
                    time.sleep(0.1)

            pay_rows = [
                (
                    {"__name__": "http_requests_total", "env": "prod", "pod": f"checkout-pod-{i:04d}", "service": "checkout"},
                    now_s,
                    float(i + 1),
                )
                for i in range(1500)
            ]
            send_all(ports[0], "/r/acme:payments/api/v1/write", pay_rows)
            ledger.record("acme:payments", pay_rows)

            pay_refresh = [
                (
                    {"__name__": "http_requests_total", "env": "prod", "pod": f"checkout-pod-{i:04d}", "service": "checkout"},
                    now_s + 15,
                    float(i + 2),
                )
                for i in range(200)
            ]
            send_all(ports[1], "/r/acme:payments/api/v1/write", pay_refresh)
            ledger.record("acme:payments", pay_refresh)

            ord_rows = [
                (
                    {
                        "__name__": "order_latency_seconds",
                        "instance": f"10.0.{i // 256}.{i % 256}:8080",
                        "pod": f"orders-pod-{i:04d}",
                        "region": "us-east",
                    },
                    now_s,
                    float(i + 1),
                )
                for i in range(600)
            ]
            ord_err_rows = [
                (
                    {"__name__": "order_errors_total", "error_code": f"e-{i:03d}", "region": "us-east"},
                    now_s,
                    1.0,
                )
                for i in range(100)
            ]
            send_all(ports[1], "/r/acme:orders/api/v1/write", ord_rows + ord_err_rows)
            ledger.record("acme:orders", ord_rows + ord_err_rows)

            search_rows = [
                (
                    {"__name__": "search_qps", "cluster": "main", "env": "prod", "shard": f"s-{i:03d}"},
                    now_s,
                    1.0,
                )
                for i in range(300)
            ]
            send_all(ports[2], "/r/beta:search/api/v1/write", search_rows)
            ledger.record("beta:search", search_rows)

            expected = ledger.expected_counts()
            global_resp = get_json(ports[0], "/api/v1/status/cardinality?window=15m&limit=20")
            truth_errors = compare_against_ledger(global_resp["data"], expected)

            scoped_resp = get_json(ports[2], "/r/beta:search/api/v1/status/cardinality?window=15m&limit=20")
            scoped_consistency_errors = validate_cardinality_response_consistency(scoped_resp["data"])
            truth_errors.extend(f"scoped(beta:search): {e}" for e in scoped_consistency_errors)
            scoped_text = json.dumps(scoped_resp)
            isolation_ok = (
                "acme" not in scoped_text
                and "http_requests_total" not in scoped_text
                and scoped_resp["data"]["totals"]["active_series"] == 300
                and [r["label"] for r in scoped_resp["data"]["churn_attribution"]["by_label"]] == ["shard"]
                and not scoped_consistency_errors
            )

            over_active = [
                (
                    {"__name__": "quota_active_metric", "env": "prod", "pod": f"q-pod-{i:03d}"},
                    now_s,
                    1.0,
                )
                for i in range(120)
            ]
            st_active, body_active = send_batch(ports[0], "/r/acme:limited-active/api/v1/write", over_active)
            msg_active = body_active.decode("utf-8", errors="replace")
            active_429_ok = (
                st_active == 429
                and "active_series" in msg_active
                and "max_active_series=50" in msg_active
                and "acme:limited-active" in msg_active
                and "quota_active_metric" in msg_active
                and "pod(" in msg_active
                and "env(" not in msg_active
            )

            over_rate = [
                (
                    {"__name__": "quota_rate_metric", "env": "prod", "instance": f"10.8.0.{i}:9090"},
                    now_s,
                    1.0,
                )
                for i in range(100)
            ]
            st_rate, body_rate = send_batch(ports[1], "/r/acme:limited-rate/api/v1/write", over_rate)
            msg_rate = body_rate.decode("utf-8", errors="replace")
            rate_429_ok = (
                st_rate == 429
                and "new_series_rate" in msg_rate
                and "new_series_burst=40" in msg_rate
                and "acme:limited-rate" in msg_rate
                and "quota_rate_metric" in msg_rate
                and "instance(" in msg_rate
                and "env(" not in msg_rate
            )

            healthy_code, _ = send_batch(ports[2], "/r/beta:search/api/v1/write", search_rows[:5])
            healthy_ok = healthy_code == 204

            m_code, m_body = ql.get(ports[0], "/metrics", timeout=10)
            m_text = m_body.decode("utf-8", errors="replace") if m_code == 200 else ""
            metrics_ok = (
                m_code == 200
                and parse_metric_value(m_text, "hourwing_governance_enabled") == 1.0
                and "acme:payments" not in m_text
            )

            passed = (
                not truth_errors
                and isolation_ok
                and active_429_ok
                and rate_429_ok
                and healthy_ok
                and metrics_ok
            )
            return {
                "subcommand": "truth",
                "binary_sha256": sha256_file(binary),
                "tablets": args.tablets,
                "passed": passed,
                "truth_errors": truth_errors,
                "isolation_ok": isolation_ok,
                "active_429_ok": active_429_ok,
                "active_429_message": msg_active,
                "rate_429_ok": rate_429_ok,
                "rate_429_message": msg_rate,
                "healthy_tenant_204_ok": healthy_ok,
                "metrics_ok": metrics_ok,
                "expected_totals": {
                    "total_series": expected["total"],
                    "by_tenant": expected["by_tenant"],
                    "by_product": expected["by_product"],
                    "changing_labels": expected["changing_labels"],
                    "static_labels": expected["static_labels"],
                },
                "api_totals": global_resp["data"]["totals"],
                "api_churn_by_label": global_resp["data"]["churn_attribution"]["by_label"],
            }
        finally:
            cluster.stop()


def _unit_spec(unit_name: str, args: argparse.Namespace) -> dict:
    if unit_name == "steady_20k":
        return {
            "name": unit_name,
            "routes": ("large",),
            "targets": 2,
            "gauges": 8,
            "counters": 2,
            "spm": 1000,
            "batch": 2000,
            "warmup_rounds": args.warmup_rounds,
            "measured_rounds": args.steady_rounds,
            "churn_every": None,
            "churn": None,
            "console_poll": False,
        }
    if unit_name == "churn_20pct_20k":
        return {
            "name": unit_name,
            "routes": ("large",),
            "targets": 2,
            "gauges": 8,
            "counters": 2,
            "spm": 1000,
            "batch": 2000,
            "warmup_rounds": args.warmup_rounds,
            "measured_rounds": args.churn_rounds,
            "churn_every": 1,
            "churn": 0.2,
            "console_poll": False,
        }
    if unit_name in ("multi_tenant_8x4_20k_20pct", "multi_tenant_8x4_console_10s"):
        # Deterministic 32-product split keeping total active series = 20,000/round
        # (625 series/product, 125 rotating/product at 20% churn, 1 request/product/round).
        return {
            "name": unit_name,
            "routes": MULTI_TENANT_ROUTES,
            "targets": len(MULTI_TENANT_ROUTES),
            "gauges": 4,
            "counters": 1,
            "spm": 125,
            "batch": 625,
            "warmup_rounds": args.warmup_rounds,
            "measured_rounds": args.churn_rounds,
            "churn_every": 1,
            "churn": 0.2,
            "console_poll": unit_name == "multi_tenant_8x4_console_10s",
        }
    raise ValueError(f"unknown evaluation unit: {unit_name}")


def _measure_write_run(
    binary: Path,
    loadgen: Path,
    wl: dict,
    *,
    governance_enabled: bool,
    tablets: int,
    concurrency: int,
    step_ms: int,
    seed: int,
    memory_mib: int,
    unique_series_upper_bound: int,
    console_window: str = "15m",
) -> dict:
    routes = wl["routes"]
    warmup_rounds = wl["warmup_rounds"]
    measured_rounds = wl["measured_rounds"]
    total_rounds = warmup_rounds + measured_rounds
    console_poll = wl["console_poll"]
    perf_bounds = compute_perf_quota_bounds(unique_series_upper_bound, tablets)
    tenants = sorted({GovernanceLedger.tenant_of(r) for r in routes})
    quotas = {
        "scopes": {r: dict(perf_bounds) for r in routes},
        "tenants": {t: dict(perf_bounds) for t in tenants},
    }
    with tempfile.TemporaryDirectory(prefix=f"hw-w8-ovh-{'on' if governance_enabled else 'off'}-") as td:
        work = Path(td)
        # Re-anchor timestamps fresh for this segment, accounting for target scrape offsets,
        # and generate the segment dataset inside `work` so it is reclaimed immediately after.
        seg_now_ms = int(time.time() * 1000)
        start_ms = compute_reanchored_start_ms(
            seg_now_ms,
            total_rounds,
            step_ms=step_ms,
            targets=wl["targets"],
        )
        time_check_pre = validate_zero_backfill_and_future(
            start_ms,
            total_rounds,
            step_ms,
            seg_now_ms,
            targets=wl["targets"],
        )
        dataset_dir = work / "dataset"
        manifest = cb.run_loadgen_gen(
            loadgen,
            dataset_dir,
            targets=wl["targets"],
            gauges=wl["gauges"],
            counters=wl["counters"],
            spm=wl["spm"],
            rounds=total_rounds,
            desired_start_ms=start_ms,
            churn_every=wl["churn_every"],
            churn=wl["churn"],
            batch=wl["batch"],
            seed=seed,
            threads=4,
            step_ms=step_ms,
        )
        per_round = manifest["requests_per_round"]
        active_per_round = manifest["active_series"]
        cluster = start_cluster(
            work,
            binary,
            tablets=tablets,
            routes=routes,
            quotas=quotas,
            governance_enabled=governance_enabled,
            memory_mib=memory_mib,
        )
        poller: _ConsolePoller | None = None
        try:
            ports = list(cluster.http.values())
            for r in routes:
                for _ in range(30):
                    code, _ = send_batch(ports[0], f"/r/{r}/api/v1/write", [])
                    if code == 204:
                        break
                    time.sleep(0.1)

            route_urls = [f"http://127.0.0.1:{ports[0]}/r/{r}/api/v1/write" for r in routes]
            multi_urls = route_urls if len(route_urls) > 1 else None
            primary_url = route_urls[0]
            if warmup_rounds > 0:
                warm_res = cb.run_replay(
                    loadgen,
                    primary_url,
                    dataset_dir,
                    work / "warmup.json",
                    concurrency=concurrency,
                    first_request=0,
                    requests=warmup_rounds * per_round,
                    threads=4,
                    urls=multi_urls,
                )
                cb.validate_replay(warm_res, manifest, 0, warmup_rounds * per_round, vm=False)
                validate_perf_replay_no_rejects(warm_res)
                if multi_urls:
                    validate_route_acks(
                        warm_res,
                        multi_urls,
                        (active_per_round // len(multi_urls)) * warmup_rounds,
                    )

            pre_gov = get_json(ports[0], f"/api/v1/status/cardinality?window={console_window}&limit=10")["data"]
            pre_gov_errors = validate_cardinality_response_consistency(pre_gov)
            if pre_gov_errors:
                raise RuntimeError(f"pre-segment cardinality status inconsistent: {pre_gov_errors}")
            pre_new = int(pre_gov["totals"].get("new_series_in_window", 0))

            if console_poll:
                poller = _ConsolePoller(ports[0], interval_s=10.0, window=console_window)
                poller.start()

            meas_res = cb.run_replay(
                loadgen,
                primary_url,
                dataset_dir,
                work / "measured.json",
                concurrency=concurrency,
                first_request=warmup_rounds * per_round,
                requests=measured_rounds * per_round,
                threads=4,
                urls=multi_urls,
            )
            console_stats = poller.stop() if poller is not None else None
            poller = None
            cb.validate_replay(
                meas_res,
                manifest,
                warmup_rounds * per_round,
                measured_rounds * per_round,
                vm=False,
            )
            validate_perf_replay_no_rejects(meas_res)
            route_acks = (
                validate_route_acks(
                    meas_res,
                    multi_urls,
                    (active_per_round // len(multi_urls)) * measured_rounds,
                )
                if multi_urls
                else {}
            )
            end_now_ms = int(time.time() * 1000)
            time_check_post = validate_zero_backfill_and_future(
                start_ms,
                total_rounds,
                step_ms,
                end_now_ms,
                targets=wl["targets"],
            )
            if console_stats is not None and (
                console_stats["errors"] > 0 or console_stats["partial_responses"] > 0
            ):
                raise RuntimeError(f"console poller encountered errors/partial responses: {console_stats}")

            post_gov = get_json(ports[0], f"/api/v1/status/cardinality?window={console_window}&limit=10")["data"]
            if post_gov.get("partial"):
                raise RuntimeError("post-segment cardinality status returned partial=True")
            post_gov_errors = validate_cardinality_response_consistency(post_gov)
            if post_gov_errors:
                raise RuntimeError(f"post-segment cardinality status inconsistent: {post_gov_errors}")
            post_new = int(post_gov["totals"].get("new_series_in_window", 0))
            return {
                "governance_enabled": governance_enabled,
                "samples_per_sec": float(meas_res["acked_samples_per_s"]),
                "wall_seconds": round(float(meas_res["wall_seconds"]), 3),
                "write_p50_ms": round(float(meas_res["latency_ms"]["p50"]), 3),
                "write_p99_ms": round(float(meas_res["latency_ms"]["p99"]), 3),
                "acked_samples": int(meas_res["acked_samples"]),
                "routes_acked": len(route_acks) if multi_urls else 1,
                "time_reanchor": {
                    "start_ms": start_ms,
                    "end_ms": manifest["end_ms"],
                    "step_ms": step_ms,
                    "pre": time_check_pre,
                    "post": time_check_post,
                },
                "active_series": post_gov["totals"]["active_series"],
                "warmup_new_series": pre_new,
                "measured_new_series_delta": max(post_new - pre_new, 0),
                "tracked_schemas": post_gov["totals"].get("tracked_schemas"),
                "sketch_bytes": post_gov["totals"].get("sketch_bytes", 0),
                "partial": bool(post_gov.get("partial", False)),
                "console_poll": console_stats,
            }
        finally:
            if poller is not None:
                poller.stop()
            cluster.stop()


def run_overhead(args: argparse.Namespace) -> dict:
    binary = Path(args.binary).resolve()
    loadgen = Path(args.loadgen).resolve()
    selected_units = tuple(args.units) if args.units else EVALUATION_UNITS
    schedule = build_abba_schedule(args.pairs, seed=args.seed)

    results = {}
    all_pass = True
    for unit_name in selected_units:
        wl = _unit_spec(unit_name, args)
        total_rounds = wl["warmup_rounds"] + wl["measured_rounds"]
        step_ms = args.logical_step_ms
        base_series = wl["targets"] * (wl["gauges"] + wl["counters"]) * wl["spm"]
        churn_frac = wl["churn"] or 0.0
        unique_upper = int(math.ceil(base_series * (1.0 + churn_frac * total_rounds)))

        pilot_summary = None
        if args.pilot_aa:
            aa_off: list[tuple[float, float]] = []
            aa_on: list[tuple[float, float]] = []
            for _ in range(3):
                a = _measure_write_run(
                    binary, loadgen, wl,
                    governance_enabled=False, tablets=args.tablets,
                    concurrency=args.concurrency, step_ms=step_ms, seed=args.seed,
                    memory_mib=args.memory_mib, unique_series_upper_bound=unique_upper,
                    console_window=args.console_window,
                )
                b = _measure_write_run(
                    binary, loadgen, wl,
                    governance_enabled=False, tablets=args.tablets,
                    concurrency=args.concurrency, step_ms=step_ms, seed=args.seed,
                    memory_mib=args.memory_mib, unique_series_upper_bound=unique_upper,
                    console_window=args.console_window,
                )
                aa_off.append((a["samples_per_sec"], b["samples_per_sec"]))
            for _ in range(3):
                a = _measure_write_run(
                    binary, loadgen, wl,
                    governance_enabled=True, tablets=args.tablets,
                    concurrency=args.concurrency, step_ms=step_ms, seed=args.seed,
                    memory_mib=args.memory_mib, unique_series_upper_bound=unique_upper,
                    console_window=args.console_window,
                )
                b = _measure_write_run(
                    binary, loadgen, wl,
                    governance_enabled=True, tablets=args.tablets,
                    concurrency=args.concurrency, step_ms=step_ms, seed=args.seed,
                    memory_mib=args.memory_mib, unique_series_upper_bound=unique_upper,
                    console_window=args.console_window,
                )
                aa_on.append((a["samples_per_sec"], b["samples_per_sec"]))
            pilot_summary = evaluate_aa_pilot(aa_off, aa_on)

        pairs = []
        off_sps = []
        on_sps = []
        drops_pct = []
        for item in schedule:
            run_pair: dict[str, dict] = {}
            for mode in item["order"]:
                enabled = mode == "on"
                res = _measure_write_run(
                    binary,
                    loadgen,
                    wl,
                    governance_enabled=enabled,
                    tablets=args.tablets,
                    concurrency=args.concurrency,
                    step_ms=step_ms,
                    seed=args.seed,
                    memory_mib=args.memory_mib,
                    unique_series_upper_bound=unique_upper,
                    console_window=args.console_window,
                )
                run_pair[mode] = res
            drop_pct = paired_drop_pct(run_pair["off"]["samples_per_sec"], run_pair["on"]["samples_per_sec"])
            off_sps.append(run_pair["off"]["samples_per_sec"])
            on_sps.append(run_pair["on"]["samples_per_sec"])
            drops_pct.append(drop_pct)
            pairs.append(
                {
                    "pair": item["pair"],
                    "block": item["block"],
                    "block_pattern": item["block_pattern"],
                    "order": item["order_label"],
                    "drop_pct": drop_pct,
                    **run_pair,
                }
            )
            print(
                f"[{wl['name']}] pair {item['pair']}/{args.pairs} ({item['block_pattern']} {item['order_label']}): "
                f"OFF={run_pair['off']['samples_per_sec']:.1f} sps "
                f"ON={run_pair['on']['samples_per_sec']:.1f} sps drop={drop_pct:+.3f}% "
                f"routes={run_pair['on']['routes_acked']} sketch={run_pair['on']['sketch_bytes']}B",
                flush=True,
            )

        stats = evaluate_paired_verdict(drops_pct, bonferroni_units=len(selected_units))
        all_pass = all_pass and stats["passed"]
        results[wl["name"]] = {
            "routes_count": len(wl["routes"]),
            "console_poll": wl["console_poll"],
            "logical_step_ms": step_ms,
            "per_segment_reanchored": True,
            "unique_series_upper_bound": unique_upper,
            "pilot_aa": pilot_summary,
            "pairs": pairs,
            "off_sps_median": round(statistics.median(off_sps), 1),
            "on_sps_median": round(statistics.median(on_sps), 1),
            "drop_pct_per_pair": drops_pct,
            "stats": stats,
            "max_sketch_bytes": max(p["on"]["sketch_bytes"] for p in pairs),
            "any_partial": any(p["on"]["partial"] or p["off"]["partial"] for p in pairs),
            "pass_3pct": stats["passed"],
        }

    return {
        "subcommand": "overhead",
        "binary_sha256": sha256_file(binary),
        "loadgen_sha256": sha256_file(loadgen),
        "pairs": args.pairs,
        "seed": args.seed,
        "tablets": args.tablets,
        "concurrency": args.concurrency,
        "units": list(selected_units),
        "passed": all_pass,
        "workloads": results,
    }


def run_check_response(args: argparse.Namespace) -> dict:
    checks = []
    all_pass = True
    for resp_path in args.response:
        payload = json.loads(resp_path.read_text(encoding="utf-8"))
        errors = validate_cardinality_response_consistency(payload)
        ok = not errors
        all_pass = all_pass and ok
        checks.append({
            "path": str(resp_path),
            "passed": ok,
            "errors": errors,
        })
    return {
        "subcommand": "check-response",
        "passed": all_pass,
        "checks": checks,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_truth = sub.add_parser("truth", help="Independent GovernanceLedger ground-truth & 429 verification")
    p_truth.add_argument("--binary", required=True)
    p_truth.add_argument("--tablets", type=int, default=16)
    p_truth.add_argument("--out", type=Path)

    p_check = sub.add_parser(
        "check-response",
        help="Offline within-response consistency validation for saved /api/v1/status/cardinality JSON payloads",
    )
    p_check.add_argument("--response", type=Path, action="append", required=True)
    p_check.add_argument("--out", type=Path)

    p_ovh = sub.add_parser("overhead", help="B2 pre-registered low-noise ABBA/BAAB ON vs OFF overhead benchmark")
    p_ovh.add_argument("--binary", required=True)
    p_ovh.add_argument("--loadgen", required=True)
    p_ovh.add_argument("--units", nargs="+", choices=EVALUATION_UNITS)
    p_ovh.add_argument("--pairs", type=int, default=16, help="Even number of pairs (default 16; 32 for 16 ABBA blocks)")
    p_ovh.add_argument("--pilot-aa", action="store_true", help="Run 3+3 OFF/OFF & ON/ON noise baseline pilot first")
    p_ovh.add_argument("--seed", type=int, default=1)
    p_ovh.add_argument("--tablets", type=int, default=16)
    p_ovh.add_argument("--concurrency", type=int, default=16)
    p_ovh.add_argument("--warmup-rounds", type=int, default=40)
    p_ovh.add_argument("--steady-rounds", type=int, default=180)
    p_ovh.add_argument("--churn-rounds", type=int, default=120)
    p_ovh.add_argument("--logical-step-ms", type=int, default=15_000)
    p_ovh.add_argument("--console-window", default="15m", choices=("15m", "60m"))
    p_ovh.add_argument("--memory-mib", type=int, default=1024)
    p_ovh.add_argument("--out", type=Path)

    args = parser.parse_args()
    if args.cmd == "truth":
        result = run_truth(args)
    elif args.cmd == "check-response":
        result = run_check_response(args)
    else:
        result = run_overhead(args)
    text = json.dumps(result, indent=2)
    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(text + "\n")
    print(text)
    return 0 if result.get("passed") else 1


if __name__ == "__main__":
    raise SystemExit(main())

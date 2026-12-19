#!/usr/bin/env python3
"""Unit tests for the independent PromQL alerting ledger and workload in churn-alerts.py."""
from __future__ import annotations

import importlib.util
import math
from pathlib import Path
import unittest

HERE = Path(__file__).resolve().parent


def _load(name: str, filename: str):
    spec = importlib.util.spec_from_file_location(name, HERE / filename)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


ca = _load("hw_test_ca", "churn-alerts.py")


class ChurnAlertsLedgerTests(unittest.TestCase):
    def test_extrapolated_rate_and_increase_handle_resets_and_boundaries(self):
        # Regular 15s grid over 60s window with counter reset at t=45.
        samples = [(0, 100.0), (15, 20.0), (30, 50.0), (45, 10.0), (60, 40.0)]
        # Window (0, 60] includes (15,20), (30,50), (45,10), (60,40):
        # raw delta = 40 - 20 = 20; reset at 45 adds prev=50 => 70 over 45s.
        # average = 15s, to_start = min(15, 45*(20/70)=12.857142857), to_end = 0.
        expected_inc = 70.0 * (45.0 + 45.0 * (20.0 / 70.0)) / 45.0
        actual_inc = ca.promql_extrapolated(samples, 0, 60, is_counter=True, is_rate=False)
        self.assertIsNotNone(actual_inc)
        self.assertAlmostEqual(actual_inc, expected_inc, places=9)
        actual_rate = ca.promql_extrapolated(samples, 0, 60, is_counter=True, is_rate=True)
        self.assertAlmostEqual(actual_rate, expected_inc / 60.0, places=9)

    def test_classic_histogram_quantile_interpolates_and_repairs_monotonicity(self):
        buckets = [(0.1, 10.0), (0.5, 50.0), (1.0, 90.0), (math.inf, 100.0)]
        # p50 hits rank 50 -> exact upper bound 0.5.
        self.assertAlmostEqual(ca.promql_classic_histogram_quantile(0.5, buckets), 0.5, places=9)
        # p95 hits rank 95 -> in +Inf bucket, returns last finite bound 1.0.
        self.assertAlmostEqual(ca.promql_classic_histogram_quantile(0.95, buckets), 1.0, places=9)
        # p70 hits rank 70 -> halfway between 0.5 (50) and 1.0 (90) => 0.75.
        self.assertAlmostEqual(ca.promql_classic_histogram_quantile(0.70, buckets), 0.75, places=9)
        # Non-monotonic bucket repaired monotonically before interpolation.
        noisy = [(0.1, 20.0), (0.5, 15.0), (1.0, 80.0), (math.inf, 100.0)]
        self.assertAlmostEqual(ca.promql_classic_histogram_quantile(0.5, noisy), 0.75, places=9)

    def test_workload_churn_advances_ledger_and_unique_tick_pulses(self):
        ledger = ca.AlertLedger()
        wl = ca.AlertWorkload(counter_slots=32, hist_pods=8, gauge_slots=16, churn_pct=0.25)
        start = 1700000000
        prev_max = None
        for tick in range(8):
            ts = start + tick * ca.SCRAPE_S
            rows = wl.generate_tick(tick, ts, allow_churn=(tick >= 2), allow_reset=(tick >= 2))
            ledger.record(rows)
            cur_max = ledger.expected_max_over_time(
                "alert_cpu_temp", {"env": "prod"}, ("service",), ts
            )
            self.assertEqual(len(cur_max), len(ca.SERVICES))
            if prev_max is not None:
                for key, val in cur_max.items():
                    self.assertGreater(val, prev_max[key])
            prev_max = cur_max
            if tick >= 2:
                rates = ledger.expected_sum_rate(
                    "alert_requests_total", {"env": "prod"}, ("service", "status"), ts
                )
                self.assertEqual(len(rates), len(ca.SERVICES) * len(ca.STATUSES))
                h = ledger.expected_histogram_quantile(
                    0.95, "alert_latency_bucket", {"env": "prod"}, ("service",), ts
                )
                self.assertEqual(len(h), len(ca.SERVICES))
                for val in h.values():
                    self.assertTrue(math.isfinite(val))
        # Churn must have created strictly more series than initial slots.
        self.assertGreater(len(ledger.series["alert_requests_total"]), 32)
        self.assertGreater(len(ledger.series["alert_latency_bucket"]), 8 * len(ca.LE_BUCKETS))

    def test_check_map_close_and_summary_helpers(self):
        ok, _ = ca.check_map_close({("a",): 1.000001}, {("a",): 1.0}, "t")
        self.assertTrue(ok)
        ok, msg = ca.check_map_close({("a",): 2.0}, {("a",): 1.0}, "t")
        self.assertFalse(ok)
        self.assertIn("got 2.0", msg)
        s = ca.summarize_ms([1.0, 2.0, 3.0, 4.0, 10.0])
        self.assertEqual(s["count"], 5)
        self.assertEqual(s["p50_ms"], 3.0)
        self.assertEqual(s["max_ms"], 10.0)


if __name__ == "__main__":
    unittest.main()

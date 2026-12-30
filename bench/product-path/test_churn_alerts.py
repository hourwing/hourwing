#!/usr/bin/env python3
"""Unit tests for the independent PromQL alerting ledger and workload in churn-alerts.py."""
from __future__ import annotations

import importlib.util
import json
import math
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import patch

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


class ChurnAlertsCheckerTests(unittest.TestCase):
    def test_nonfinite_values_do_not_match_finite_ledger(self):
        for value in (math.nan, math.inf, -math.inf):
            with self.subTest(value=value):
                self.assertFalse(ca.check_map_close({"api": value}, {"api": 1.0}, "q")[0])
        self.assertTrue(ca.check_map_close({"api": math.nan}, {"api": math.nan}, "q")[0])
        self.assertTrue(ca.check_map_close({"api": 1.0000109}, {"api": 1.0}, "q")[0])
        self.assertFalse(ca.check_map_close({"api": 1.0000111}, {"api": 1.0}, "q")[0])

    def test_instant_rejects_duplicate_labels_and_wrong_time(self):
        ts = 1700000000
        row = {"metric": {"service": "api"}, "value": [ts, "1"]}
        body = json.dumps({"status": "success", "data": {"resultType": "vector", "result": [row]}})
        with patch.object(ca.ql, "get", return_value=(200, body)) as get:
            self.assertEqual(ca.promql_instant(0, ca.HW_API, "q", ts), {(("service", "api"),): 1})
            for invalid in (
                body.replace('"service": "api"', '"service": "bad", "service": "api"'),
                body.replace(json.dumps(row), json.dumps(dict(row, value=[ts, "7"])) + "," + json.dumps(row)),
                body.replace(str(ts), str(ts - 1)),
            ):
                with self.subTest(body=invalid), self.assertRaises(RuntimeError):
                    get.return_value = (200, invalid)
                    ca.promql_instant(0, ca.HW_API, "q", ts)

    def test_range_rejects_duplicate_series_points_and_off_grid_times(self):
        ts = 1700000000
        for values in (
            [[[ts, "1"]], [[ts + 15, "2"]]],
            [[[ts, "7"], [ts, "1"]]],
            [[[ts + 0.2, "1"]]],
            [[[ts + 1, "1"]]],
            [[[ts + 30, "1"]]],
        ):
            rows = [{"metric": {"service": "api"}, "values": points} for points in values]
            body = json.dumps({"status": "success", "data": {"resultType": "matrix", "result": rows}})
            with self.subTest(values=values), patch.object(ca.ql, "get", return_value=(200, body)):
                with self.assertRaises(RuntimeError):
                    ca.promql_range(0, ca.HW_API, "q", ts, ts + 15, 15)

    def test_mixed_protects_writes_against_ordinary_at_full_work(self):
        for control, push, ordinary, p_count, o_count, passed in (
            (100, 96, 102, 128, 128, False),
            (110, 95, 100, 128, 128, True),
            (100, 99, 100, 127, 127, False),
            (100, 99, 100, 128, 127, False),
            (100, 99, 100, 0, 0, False),
            (100, 99, 0, 128, 128, False),
            (0, 99, 100, 128, 128, False),
            (100, 94.999, 100, 128, 128, False),
            (553972.7, 557112.6, 549291.7, 128, 128, True),
        ):
            phases = {
                "write_only": {"write_samples_per_sec": control, "completed_queries": 0},
                "mixed_pushdown": {"write_samples_per_sec": push, "completed_queries": p_count},
                "mixed_ordinary": {"write_samples_per_sec": ordinary, "completed_queries": o_count},
            }
            with self.subTest(phases=phases):
                report = ca.mixed_comparison(phases, 128)
                self.assertEqual(report["pass_w3b_5pct"], passed)
                self.assertEqual(report["equal_completed_queries"], p_count == o_count)
                if control:
                    self.assertEqual(report["pushdown_write_drop_pct"], round((control - push) / control * 100, 2))
                    self.assertEqual(report["ordinary_write_drop_pct"], round((control - ordinary) / control * 100, 2))
                drop = round((ordinary - push) / ordinary * 100, 2) if ordinary else None
                self.assertEqual(report.get("pushdown_vs_ordinary_drop_pct"), drop)

    def test_empty_mixed_work_cannot_pass(self):
        args = SimpleNamespace(
            start=1700000000, counter_series=0, hist_pods=0, gauge_series=0, scrapes=0,
            write_workers=0, query_workers=1, query_rounds=0, duration_s=0, mixed_first=False,
            binary=Path(__file__), tablets=16, memory_mib=1024, threads=4,
        )
        with (patch.object(ca, "start_hw_cluster"), patch.object(ca.ql, "metrics", return_value={}),
              patch.object(ca, "promql_instant", return_value={})):
            report = ca.cmd_mixed(args)
        self.assertFalse(report["pass_w3b_5pct"])

    def _freshness(self, engine, period, times, answers, cycles=1):
        args = SimpleNamespace(
            start=1700000000, counter_series=16, hist_pods=8, gauge_series=8, warmup_ticks=2,
            churn_pct=0.2, cycles=cycles, engine=engine, period_ms=period, mode="pushdown",
            tablets=16, memory_mib=1024, threads=4,
            binary=Path(__file__), vm_bin=Path("."),
        )
        with (patch.object(ca, "time") as clock, patch.object(ca, "start_hw_cluster"),
              patch.object(ca.cb, "VmCluster"), patch.object(ca, "send_write_batches"),
              patch.object(ca, "sha256_file", return_value="offline"),
              patch.object(ca.ql, "metrics", return_value={}),
              patch.object(ca, "promql_instant", side_effect=answers)):
            clock.monotonic.side_effect = times
            return ca.cmd_freshness(args)

    def test_freshness_uses_scheduled_start_and_requires_correct_answers(self):
        wl = ca.AlertWorkload(counter_slots=16, hist_pods=8, gauge_slots=8, churn_pct=0.2)
        ledger = ca.AlertLedger()
        for tick in range(3):
            ts = 1700000000 + tick * ca.SCRAPE_S
            ledger.record(wl.generate_tick(tick, ts, allow_churn=tick >= 2, allow_reset=tick >= 2))
        maximum = ledger.expected_max_over_time("alert_cpu_temp", {"env": "prod"}, ("service",), ts)
        rate = ledger.expected_sum_rate("alert_requests_total", {"env": "prod"}, ("service", "status"), ts)
        hist = ledger.expected_histogram_quantile(0.95, "alert_latency_bucket", {"env": "prod"}, ("service",), ts)
        sums = ledger.expected_sum_rate("alert_latency_bucket", {"env": "prod"}, ("le", "service"), ts)
        normal = [100, 100, 100, 100.6, 100.6, 100.615, 100.63]
        late = [100, 100.5, 100.5, 101.1, 101.1, 101.115, 101.13]
        timeout = [100, 100, 100, 100.6, 100.6, 110.7, 110.7, 110.8]
        for name, engine, period, times, answers, hits in (
            ("late", "hourwing", 1000, late, [maximum, rate, hist, sums], 0),
            ("on_time", "hourwing", 1000, normal, [maximum, rate, hist, sums], 1),
            ("wrong_rate", "vm", 1000, normal, [maximum, {}, hist], 0),
            ("nonfinite", "vm", 1000, normal, [maximum, rate, dict.fromkeys(hist, math.nan)], 0),
            ("missing", "vm", 12000, timeout, [{}, rate, hist], 0),
        ):
            with self.subTest(name=name):
                report = self._freshness(engine, period, times, answers)
                self.assertEqual(report["deadline_hits"], hits)
                self.assertEqual(len(report["sample_cycles"]), 1)
                cycle, = report["cycle_details"]
                self.assertEqual(cycle["deadline_hit"], bool(hits))
                if engine == "hourwing":
                    self.assertEqual(report["eval_deadline_hits"], 1)
                    self.assertEqual(cycle["due_ms"], 0)
                    self.assertEqual(cycle["write_start_ms"], 500 if name == "late" else 0)
                    self.assertEqual(cycle["ack_ms"], 1100 if name == "late" else 600)
                    self.assertEqual(cycle["freshness_ms"], 15)
                    self.assertEqual(cycle["eval_ms"], 30)
                    self.assertEqual(cycle["ack_to_correct_ms"], 30)
                    self.assertEqual(cycle["start_to_correct_ms"], 630)
                    self.assertEqual(cycle["due_to_correct_ms"], 1130 if name == "late" else 630)
                else:
                    self.assertEqual(report["eval_deadline_hits"], 0)
                    self.assertIsNone(cycle["due_to_correct_ms"])
                    if name == "missing":
                        self.assertEqual(report["missing_updates"], 1)
                        self.assertIsNone(cycle["freshness_ms"])
                        self.assertEqual(report["freshness_latency"]["count"], 0)
                    else:
                        self.assertEqual(report["wrong_answers"], 1)

        with self.assertRaisesRegex(RuntimeError, "bucket"):
            self._freshness("hourwing", 1000, normal, [maximum, rate, hist, {k: 2 * v for k, v in sums.items()}])
        with self.assertRaisesRegex(RuntimeError, "c0:rate"):
            self._freshness("hourwing", 1000, normal, [maximum, {}, hist])

    def test_freshness_keeps_all_cycles_and_checks_buckets_after_the_last_alert(self):
        wl = ca.AlertWorkload(counter_slots=16, hist_pods=8, gauge_slots=8, churn_pct=0.2)
        ledger = ca.AlertLedger()
        answers, buckets, times = [], [], [100]
        for tick in range(8):
            ts = 1700000000 + tick * ca.SCRAPE_S
            ledger.record(wl.generate_tick(tick, ts, allow_churn=tick >= 2, allow_reset=tick >= 2))
            if tick < 2:
                continue
            due = 100 + tick - 2
            times.extend([due, due, due + 0.5, due + 0.55, due + 0.6, due + 1])
            answers.extend([
                ledger.expected_max_over_time("alert_cpu_temp", {"env": "prod"}, ("service",), ts),
                ledger.expected_sum_rate("alert_requests_total", {"env": "prod"}, ("service", "status"), ts),
                ledger.expected_histogram_quantile(0.95, "alert_latency_bucket", {"env": "prod"}, ("service",), ts),
            ])
            buckets.append(ledger.expected_sum_rate("alert_latency_bucket", {"env": "prod"}, ("le", "service"), ts))
        report = self._freshness("hourwing", 1000, times, answers + buckets, cycles=6)
        self.assertEqual(report["deadline_hits"], 6)
        self.assertEqual([c["cycle"] for c in report["sample_cycles"]], [0, 1, 2, 4, 5])
        self.assertEqual([c["due_ms"] for c in report["cycle_details"]], list(range(0, 6000, 1000)))
        for cycle in report["cycle_details"]:
            self.assertEqual(cycle["eval_ms"], 450)
            self.assertEqual(cycle["ack_to_correct_ms"], 500)
            self.assertEqual(cycle["due_to_correct_ms"], 1000)
            self.assertEqual(cycle["bucket_points_checked"], 16)

    def test_bytes_checks_every_range_point_and_unscaled_bucket_sum_after_measurement(self):
        args = SimpleNamespace(
            start=1700000000, counter_series=16, hist_pods=8, gauge_series=8, scrapes=6, trials=1,
            binary=Path(__file__), baseline_binary=None, tablets=16, memory_mib=1024, threads=4,
        )
        wl = ca.AlertWorkload(counter_slots=16, hist_pods=8, gauge_slots=8, churn_pct=0)
        ledger = ca.AlertLedger()
        for tick in range(args.scrapes):
            end = args.start + tick * ca.SCRAPE_S
            ledger.record(wl.generate_tick(tick, end))
        suite = ca.alert_query_suite(end, ledger)
        instant = [q["expected"] for q in suite for _ in range(2)]
        ranges = []
        for i in (0, 2):
            points = {(k, t): v for t in range(end - 45, end + 1, 15)
                      for k, v in ca.alert_query_suite(t, ledger)[i]["expected"].items()}
            ranges.extend([points, points])
        rate, inc = [ledger.expected_sum_rate("alert_latency_bucket", {"env": "prod"},
                                              ("le", "service"), end, is_rate=r) for r in (True, False)]
        range_sums = {
            (k, t): v for t in range(end - 45, end + 1, 15)
            for k, v in ledger.expected_sum_rate("alert_latency_bucket", {"env": "prod"}, ("le", "service"), t).items()
        }
        for bad in ("range", "rate", "increase", "range_bucket", None):
            matrices = list(ranges)
            if bad == "range":
                matrices[0] = dict(list(matrices[0].items())[:1])
            matrices.append({k: v * 2 for k, v in range_sums.items()} if bad == "range_bucket" else range_sums)
            buckets = [{k: v * 2 for k, v in s.items()} if op == bad else s
                       for op, s in (("rate", rate), ("increase", inc))]
            with (self.subTest(bad=bad), patch.object(ca, "start_hw_cluster") as cluster,
                  patch.object(ca, "send_write_batches"), patch.object(ca.ql, "metrics", return_value={}) as counters,
                  patch.object(ca, "promql_instant", side_effect=(instant + buckets) * 2) as query,
                  patch.object(ca, "promql_range", side_effect=matrices * 2) as query_range):
                if bad is None:
                    report = ca.cmd_bytes(args)
                    for mode in ("w3", "ordinary_raw_control"):
                        self.assertEqual(report[mode]["bucket_points_checked"],
                                         {"rate": 16, "increase": 16, "rate_range": 64})
                    self.assertIn('__name__=~"alert_latency_bucket"', query.call_args.args[2])
                    self.assertIn('__name__=~"alert_latency_bucket"', query_range.call_args.args[2])
                    continue
                cluster.side_effect = [cluster.return_value, AssertionError(f"accepted invalid {bad} result")]
                with self.assertRaisesRegex(RuntimeError, "range" if bad == "range" else "bucket"):
                    ca.cmd_bytes(args)
                if bad in ("rate", "increase"):
                    self.assertEqual(counters.call_count, 16)
                    self.assertEqual(query_range.call_count, 4)
                    self.assertIn(f"sum by (le, service) ({bad}(", query.call_args.args[2])


if __name__ == "__main__":
    unittest.main()

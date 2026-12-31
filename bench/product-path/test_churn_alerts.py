#!/usr/bin/env python3
"""Unit tests for the independent PromQL alerting ledger and workload in churn-alerts.py."""
from __future__ import annotations

import base64
from contextlib import ExitStack, redirect_stdout
import hashlib
import importlib.util
import io
import json
import math
from pathlib import Path
import struct
import tempfile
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


class CompatEvidenceTests(unittest.TestCase):
    # Historical forward node1 deltas for Q1 and Q6, applied to nonzero starting counters.
    @staticmethod
    def metrics(raw=0, partial=0, window=0):
        return (200, (
            f'hourwing_peer_read_body_bytes_total{{kind="raw"}} {10 + raw}\n'
            f'hourwing_peer_read_body_bytes_total{{kind="partial"}} {20 + partial}\n'
            'hourwing_storage_rate_queries_total 30\n'
            f'hourwing_storage_window_queries_total {40 + window}\n'
            'unrelated_metric 50\n'
        ).encode())

    @classmethod
    def setUpClass(cls):
        ledger = ca.AlertLedger()
        wl = ca.AlertWorkload(counter_slots=400, hist_pods=64, gauge_slots=200, churn_pct=0)
        for tick in range(6):
            ts = 1700000000 + tick * ca.SCRAPE_S
            ledger.record(wl.generate_tick(tick, ts, allow_churn=False, allow_reset=True))
        cls.replies = []
        for q in ca.alert_query_suite(ts, ledger):
            result = [{"metric": dict(k), "value": [ts, str(v)]} for k, v in q["expected"].items()]
            body = json.dumps({"status": "success", "data": {"resultType": "vector", "result": result}}).encode()
            after = {"Q1_rate_multi": cls.metrics(43676, 787), "Q6_max_window": cls.metrics(0, 1956, 1)}
            cls.replies.extend([cls.metrics(), (200, body), after.get(q["name"], cls.metrics())] * 2)

    def setUp(self):
        stack = ExitStack()
        self.addCleanup(stack.close)
        root = Path(stack.enter_context(tempfile.TemporaryDirectory()))
        self.args = SimpleNamespace(
            start=1700000000, binary=Path(ca.__file__), older_binary=Path(__file__), threads=2,
            memory_mib=512, out=root / "compat.json", evidence_dir=root / "proof",
        )
        self.cluster = stack.enter_context(patch.object(ca.ql, "Cluster")).return_value
        self.cluster.http = {1: 101, 2: 102, 3: 103}
        self.get = stack.enter_context(patch.object(ca.ql, "get"))
        self.conn = stack.enter_context(patch.object(ca.http.client, "HTTPConnection")).return_value
        self.reply = self.conn.getresponse.return_value
        self.reply.status = 204
        self.reply.read.return_value = b""

    def events(self):
        return [json.loads(line) for line in (self.args.evidence_dir / "events.jsonl").read_text().splitlines()]

    def test_opt_in_preserves_summary_order_and_exact_http_bytes(self):
        self.get.side_effect = self.replies * 2
        with patch.object(self.args, "evidence_dir", None):
            default = ca.cmd_compat(self.args)
        self.assertFalse(self.args.evidence_dir.exists())
        original_gets = self.get.call_args_list[:]
        original_posts = self.conn.request.call_args_list[:]
        self.get.reset_mock()
        self.conn.request.reset_mock()
        self.get.side_effect = self.replies * 2
        args = self.args
        argv = ["probe", "compat", "--binary", str(args.binary), "--older-binary", str(args.older_binary),
                "--out", str(args.out), "--start", str(args.start), "--evidence-dir", str(args.evidence_dir)]
        with patch.object(ca.sys, "argv", argv), redirect_stdout(io.StringIO()) as stdout:
            ca.main()
        self.assertEqual(json.loads(args.out.read_bytes()), default)
        self.assertEqual(stdout.getvalue(), args.out.read_text())
        self.assertEqual(self.get.call_args_list, original_gets)
        self.assertEqual(self.conn.request.call_args_list, original_posts)
        self.assertEqual((len(original_posts), len(original_gets)), (36, 72))
        rows = self.events()
        self.assertEqual(rows[-1]["event"], "complete")
        self.assertNotIn("unrelated_metric", str(rows))
        directions = [r for r in rows if r["event"] == "direction"]
        self.assertEqual(len(directions), 2)
        for meta, arm in zip(directions, (default["forward"], default["reverse"])):
            for key in ("direction", "node1_sha256", "peers_sha256"):
                self.assertEqual(meta[key], arm[key])
            arm_rows = [r for r in rows if r["direction"] == arm["direction"]]
            writes = [r for r in arm_rows if r["event"] == "write_request"]
            receipts = [r for r in arm_rows if r["event"] == "write_response"]
            self.assertEqual([(r["ts_s"], r["batch"], r["status"]) for r in receipts],
                             [(w["ts_s"], w["batch"], 204) for w in writes])
            queries = [r for r in arm_rows if r["event"] == "query_request"]
            self.assertEqual([r["node"] + ":" + r["query"] for r in queries], list(arm["details"]))
            self.assertEqual([r["eval_s"] for r in queries], [1700000075] * 12)
        writes = [r for r in rows if r["event"] == "write_request"]
        self.assertEqual([r["samples"] for r in writes], [400, 400, 56] * 12)
        for row, call in zip(writes, original_posts):
            self.assertEqual(base64.b64decode(row["body_base64"]), call.kwargs["body"])
        gets = [r for r in rows if r.get("method") == "GET"]
        self.assertEqual([(r["port"], r["path"]) for r in gets], [call.args for call in original_gets])
        self.assertEqual([r["event"] for r in gets], ["before", "query_request", "after"] * 24)
        self.assertIn('hourwing_peer_read_body_bytes_total{kind="raw"} 43686', gets[2]["lines"])
        answers = [r for r in rows if r["event"] == "query_response"]
        self.assertEqual([base64.b64decode(r["body_base64"]) for r in answers],
                         [body for _, body in self.replies[1::3]] * 2)

    def test_first_failed_answer_survives_cleanup_and_does_not_trigger_another_get(self):
        # The first 400 counters match the query-memory probe at this start time.
        self.args.start = 1798697338
        # Replay that probe's rejection body as a failed instant query.
        body = b'{"error":"node query memory budget exhausted","errorType":"query_memory","status":"error"}'
        self.get.side_effect = [self.metrics(), (503, body)]
        self.cluster.stop.side_effect = RuntimeError("secondary cleanup failure")
        with self.assertRaisesRegex(RuntimeError, "failed 503"):
            ca.cmd_compat(self.args)
        self.assertEqual(self.get.call_count, 2)
        events = self.events()
        first = next(r for r in events if r["event"] == "write_request")
        payload = base64.b64decode(first["body_base64"])
        self.assertEqual(len(payload), 53129)
        self.assertEqual(first["body_sha256"], hashlib.sha256(payload).hexdigest())
        self.assertEqual(first["body_sha256"], "6272278da1ebb55935f324844ec7f9d81a3a8bbd7c8b3c1e14c6386a83398b9c")
        response, cleanup, error = events[-3:]
        self.assertEqual((response["event"], response["status"], response["query"]),
                         ("query_response", 503, "Q1_rate_multi"))
        self.assertEqual(base64.b64decode(response["body_base64"]), body)
        self.assertEqual(response["body_sha256"], "5553b9f5c22e067c1022bb1e48e5f7780c36d7872b7268a550a101ae9df82da3")
        self.assertEqual((cleanup["event"], error["event"]), ("cleanup_error", "error"))

    def test_wrong_success_body_is_saved_before_ledger_failure(self):
        wrong = b'{"status":"success","data":{"resultType":"vector","result":[]}}'
        self.get.side_effect = self.replies[:4] + [(200, wrong)]
        with self.assertRaisesRegex(RuntimeError, "node2:Q1_rate_multi: keys mismatch"):
            ca.cmd_compat(self.args)
        events = self.events()
        answers = [r for r in events if r["event"] == "query_response"]
        self.assertEqual([base64.b64decode(r["body_base64"]) for r in answers], [self.replies[1][1], wrong])
        self.assertEqual([r["event"] for r in events[-2:]], ["query_response", "error"])
        self.assertEqual(self.get.call_count, 5)

    def test_startup_failed_write_and_missing_counter_leave_incomplete_records(self):
        root = self.args.evidence_dir
        with patch.object(self.cluster, "wait_ready", side_effect=RuntimeError("startup failed")):
            with self.assertRaisesRegex(RuntimeError, "startup failed"):
                ca.cmd_compat(self.args)
        self.assertEqual([r["event"] for r in self.events()], ["direction", "launch", "error"])
        self.conn.request.assert_not_called()
        self.args.evidence_dir = root / "rejection"
        with patch.object(self.reply, "status", 400):
            self.reply.read.return_value = b"bad write"
            with self.assertRaisesRegex(RuntimeError, "failed 400"):
                ca.cmd_compat(self.args)
        response = self.events()[-2]
        self.assertEqual((response["status"], base64.b64decode(response["body_base64"])), (400, b"bad write"))
        self.get.assert_not_called()
        self.args.evidence_dir = root / "incomplete"
        self.reply.read.return_value = b""
        self.get.return_value = (200, b"hourwing_storage_rate_queries_total 0\n")
        with self.assertRaisesRegex(RuntimeError, "missing or duplicate"):
            ca.cmd_compat(self.args)
        self.assertEqual([r["event"] for r in self.events()[-2:]], ["before", "error"])

    def test_original_forward_assertions_still_fail_after_both_directions(self):
        for i, reason in ((2, "clean raw fallback"), (32, "stay pushed")):
            with self.subTest(reason=reason):
                replies = self.replies * 2
                replies[i] = self.metrics()
                self.get.side_effect = replies
                self.args.evidence_dir = self.args.out.parent / f"case-{i}"
                with self.assertRaisesRegex(RuntimeError, reason):
                    ca.cmd_compat(self.args)
                events = self.events()
                self.assertEqual(sum(r["event"] == "query_response" for r in events), 24)
                self.assertEqual(events[-1]["event"], "error")

    def test_existing_evidence_or_summary_is_never_replaced(self):
        self.args.evidence_dir.mkdir()
        original = self.args.evidence_dir / "events.jsonl"
        original.write_bytes(b"retained")
        with self.assertRaises(FileExistsError):
            ca.cmd_compat(self.args)
        self.assertEqual(original.read_bytes(), b"retained")
        self.args.evidence_dir = self.args.out.parent / "other"
        self.args.out.write_bytes(b"summary")
        with self.assertRaises(FileExistsError):
            ca.cmd_compat(self.args)
        self.assertEqual(self.args.out.read_bytes(), b"summary")
        self.cluster.launch.assert_not_called()

    @staticmethod
    def _decode_write_payload(raw_snappy: bytes) -> list[tuple[dict[str, str], int, float]]:
        def read_varint(buf: bytes, pos: int) -> tuple[int, int]:
            shift = val = 0
            while True:
                b = buf[pos]
                pos += 1
                val |= (b & 0x7F) << shift
                if not (b & 0x80):
                    return val, pos
                shift += 7

        pos = 0
        uncomp_len, pos = read_varint(raw_snappy, pos)
        raw = bytearray()
        while pos < len(raw_snappy):
            tag = raw_snappy[pos]
            pos += 1
            ttype = tag & 0x03
            if ttype == 0:
                lit = tag >> 2
                if lit < 60:
                    lit += 1
                else:
                    extra = lit - 59
                    lit = int.from_bytes(raw_snappy[pos : pos + extra], "little") + 1
                    pos += extra
                raw.extend(raw_snappy[pos : pos + lit])
                pos += lit
            else:
                if ttype == 1:
                    length = ((tag >> 2) & 0x07) + 4
                    offset = ((tag & 0xE0) << 3) | raw_snappy[pos]
                    pos += 1
                elif ttype == 2:
                    length = (tag >> 2) + 1
                    offset = int.from_bytes(raw_snappy[pos : pos + 2], "little")
                    pos += 2
                else:
                    length = (tag >> 2) + 1
                    offset = int.from_bytes(raw_snappy[pos : pos + 4], "little")
                    pos += 4
                for _ in range(length):
                    raw.append(raw[-offset])
        if len(raw) != uncomp_len:
            raise AssertionError(f"snappy length mismatch {len(raw)} != {uncomp_len}")
        buf = bytes(raw)
        pos, rows = 0, []
        while pos < len(buf):
            tag, pos = read_varint(buf, pos)
            if (tag >> 3) != 1 or (tag & 7) != 2:
                raise AssertionError(f"unexpected WriteRequest tag {tag}")
            slen, pos = read_varint(buf, pos)
            sbuf = buf[pos : pos + slen]
            pos += slen
            spos, labels, samples = 0, {}, []
            while spos < len(sbuf):
                stag, spos = read_varint(sbuf, spos)
                sf, sw = stag >> 3, stag & 7
                mlen, spos = read_varint(sbuf, spos)
                mbuf = sbuf[spos : spos + mlen]
                spos += mlen
                if sf == 1 and sw == 2:
                    mpos, k, v = 0, None, None
                    while mpos < len(mbuf):
                        mtag, mpos = read_varint(mbuf, mpos)
                        blen, mpos = read_varint(mbuf, mpos)
                        text = mbuf[mpos : mpos + blen].decode("utf-8")
                        mpos += blen
                        if (mtag >> 3) == 1:
                            k = text
                        else:
                            v = text
                    labels[k] = v
                elif sf == 2 and sw == 2:
                    mpos, val, ts_ms = 0, None, None
                    while mpos < len(mbuf):
                        mtag, mpos = read_varint(mbuf, mpos)
                        if (mtag >> 3) == 1:
                            (val,) = struct.unpack("<d", mbuf[mpos : mpos + 8])
                            mpos += 8
                        else:
                            ts_ms, mpos = read_varint(mbuf, mpos)
                    samples.append((ts_ms // 1000, val))
            for ts_s, val in samples:
                rows.append((labels, ts_s, val))
        return rows

    def test_compat_q6_input_distinguishes_peak_from_last_value_and_rejects_last_only(self):
        self.get.side_effect = self.replies * 2
        ca.cmd_compat(self.args)
        rows = self.events()
        eval_s = self.args.start + 5 * ca.SCRAPE_S

        # Reference counters and histograms from unmodified AlertWorkload must stay identical.
        ref_wl = ca.AlertWorkload(counter_slots=400, hist_pods=64, gauge_slots=200, churn_pct=0.0)
        ref_non_gauge = []
        for tick in range(6):
            ts_s = self.args.start + tick * ca.SCRAPE_S
            for labels, row_ts, val in ref_wl.generate_tick(tick, ts_s, allow_churn=False, allow_reset=True):
                if labels["__name__"] != "alert_cpu_temp":
                    ref_non_gauge.append((tuple(sorted(labels.items())), row_ts, val))

        q6_expected_by_dir = {}
        q6_last_by_dir = {}
        for direction in ("forward_w3_coord_old_peers", "reverse_old_coord_w3_peers"):
            writes = [r for r in rows if r["direction"] == direction and r["event"] == "write_request"]
            self.assertEqual(len(writes), 18)
            decoded = []
            for w in writes:
                decoded.extend(self._decode_write_payload(base64.b64decode(w["body_base64"])))
            self.assertEqual(len(decoded), 5136)
            got_non_gauge = [
                (tuple(sorted(lbl.items())), ts_s, val)
                for lbl, ts_s, val in decoded
                if lbl["__name__"] != "alert_cpu_temp"
            ]
            self.assertEqual(got_non_gauge, ref_non_gauge)

            # Verify histogram bucket monotonicity per series and across le bounds.
            hist_pts = {}
            for lbl, ts_s, val in decoded:
                if lbl["__name__"] == "alert_latency_bucket":
                    hist_pts.setdefault(tuple(sorted(lbl.items())), []).append((ts_s, val))
            for pts in hist_pts.values():
                vals = [v for _, v in sorted(pts)]
                self.assertEqual(vals, sorted(vals))

            # Verify Q6 earlier peak vs last value for every prod service group.
            ledger = ca.AlertLedger()
            ledger.record(decoded)
            q6_exp = ledger.expected_max_over_time("alert_cpu_temp", {"env": "prod"}, ("service",), eval_s)
            q6_last = ca._compat_q6_last_values(ledger, eval_s)
            self.assertEqual(set(q6_exp), {(("service", svc),) for svc in ca.SERVICES})
            self.assertEqual(q6_exp.keys(), q6_last.keys())
            for gkey, peak in q6_exp.items():
                last_val = q6_last[gkey]
                self.assertGreater(peak, last_val)
                self.assertFalse(ca.check_map_close({gkey: last_val}, {gkey: peak}, "q6_last")[0])
                # Confirm the winning peak occurs strictly before eval_s.
                svc = dict(gkey)["service"]
                peak_times = [
                    ts_s for lbl, ts_s, val in decoded
                    if lbl["__name__"] == "alert_cpu_temp"
                    and lbl["env"] == "prod"
                    and lbl["service"] == svc
                    and val == peak
                ]
                self.assertTrue(peak_times and all(ts_s < eval_s for ts_s in peak_times))
            q6_expected_by_dir[direction] = q6_exp
            q6_last_by_dir[direction] = q6_last

        q6_exp = q6_expected_by_dir["forward_w3_coord_old_peers"]
        q6_last = q6_last_by_dir["forward_w3_coord_old_peers"]
        self.assertEqual(q6_exp, q6_expected_by_dir["reverse_old_coord_w3_peers"])
        self.assertEqual(q6_last, q6_last_by_dir["reverse_old_coord_w3_peers"])

        def vector_body(values: dict) -> bytes:
            result = [{"metric": dict(k), "value": [eval_s, str(v)]} for k, v in values.items()]
            return json.dumps({"status": "success", "data": {"resultType": "vector", "result": result}}).encode()

        # Real-entrypoint guard: returning last values for Q6 must fail on every gateway in both directions.
        q6_reply_slots = (31, 34, 67, 70)
        last_body = vector_body(q6_last)
        for slot in q6_reply_slots:
            with self.subTest(gateway_slot=slot):
                replies = list(self.replies * 2)
                replies[slot] = (200, last_body)
                self.get.side_effect = replies
                self.args.evidence_dir = self.args.out.parent / f"q6-last-slot-{slot}"
                with self.assertRaisesRegex(RuntimeError, "Q6_max_window"):
                    ca.cmd_compat(self.args)

        # Even if only a single service group regresses to its last value, cmd_compat must reject it.
        for gkey in sorted(q6_exp):
            svc = dict(gkey)["service"]
            with self.subTest(single_group_last=svc):
                corrupted = dict(q6_exp)
                corrupted[gkey] = q6_last[gkey]
                replies = list(self.replies * 2)
                replies[31] = (200, vector_body(corrupted))
                self.get.side_effect = replies
                self.args.evidence_dir = self.args.out.parent / f"q6-single-last-{svc}"
                with self.assertRaisesRegex(RuntimeError, f"Q6_max_window.*{svc}"):
                    ca.cmd_compat(self.args)

        # Pre-fix monotonic gauge input must be rejected by the compat input guard itself.
        mono_ledger = ca.AlertLedger()
        mono_wl = ca.AlertWorkload(counter_slots=400, hist_pods=64, gauge_slots=200, churn_pct=0.0)
        for tick in range(6):
            ts_s = self.args.start + tick * ca.SCRAPE_S
            mono_ledger.record(mono_wl.generate_tick(tick, ts_s, allow_churn=False, allow_reset=True))
        mono_suite = ca.alert_query_suite(eval_s, mono_ledger)
        with self.assertRaisesRegex(RuntimeError, "not distinguishable from last value"):
            ca._assert_compat_q6_distinguishable(mono_ledger, mono_suite, eval_s)


if __name__ == "__main__":
    unittest.main()

"""Unit tests for bench/product-path/tenant-isolation.py helpers."""

import importlib.util
import json
from pathlib import Path
import sys
import unittest

BENCH_DIR = Path(__file__).resolve().parent
if str(BENCH_DIR) not in sys.path:
    sys.path.insert(0, str(BENCH_DIR))

SPEC = importlib.util.spec_from_file_location("tenant_isolation", BENCH_DIR / "tenant-isolation.py")
MOD = importlib.util.module_from_spec(SPEC)
assert SPEC.loader is not None
SPEC.loader.exec_module(MOD)


class TenantIsolationTests(unittest.TestCase):
    def test_balanced_triplets_cover_latin_square(self):
        triplets = MOD.balanced_triplets(3)
        self.assertEqual(len(triplets), 3)
        for col in range(3):
            self.assertEqual({t[col] for t in triplets}, {"alone", "b1", "b10"})

    def test_alternating_pairs_alternate_order(self):
        self.assertEqual(
            MOD.alternating_pairs(3),
            [("alone", "noisy"), ("noisy", "alone"), ("alone", "noisy")],
        )

    def test_verify_scalar_sum_and_grouped_rate(self):
        ok_body = json.dumps({"status": "success", "data": {"result": [{"metric": {}, "value": [1, "4000"]}]}}).encode()
        self.assertEqual(MOD.verify_scalar_sum(ok_body, 4000.0), (True, None))
        bad, msg = MOD.verify_scalar_sum(ok_body, 3999.0)
        self.assertFalse(bad)
        self.assertIn("mismatch", msg)

        rate_body = json.dumps(
            {
                "status": "success",
                "data": {
                    "result": [
                        {"metric": {"service": "s0"}, "value": [1, "50.0"]},
                        {"metric": {"service": "s1"}, "value": [1, "50.2"]},
                    ]
                },
            }
        ).encode()
        self.assertEqual(MOD.verify_grouped_rate(rate_body, 2, 50.0), (True, None))
        bad_rate, _ = MOD.verify_grouped_rate(rate_body, 3, 50.0)
        self.assertFalse(bad_rate)

    def test_delta_metrics_computes_counter_deltas(self):
        before = {
            "hourwing_storage_scheduler_read_queued_total": 10.0,
            "stage_primary_group_sum_s": 1.2,
            "stage_primary_group_count": 100,
        }
        after = {
            "hourwing_storage_scheduler_read_queued_total": 25.0,
            "stage_primary_group_sum_s": 1.61,
            "stage_primary_group_count": 140,
        }
        delta = MOD.delta_metrics(before, after)
        self.assertEqual(delta["hourwing_storage_scheduler_read_queued_total"], 15.0)
        self.assertEqual(delta["stage_primary_group_count"], 40)
        self.assertAlmostEqual(delta["stage_primary_group_sum_s"], 0.41)
        self.assertEqual(delta["stage_primary_group_avg_ms"], 10.25)

    def test_maintenance_reports_wait_delta_and_end_backlog(self):
        wait = "hourwing_primary_write_maintenance_yield_microseconds_total"
        rows = "hourwing_tablet_maintenance_pending_durable_staging_rows"
        before = MOD.extract_isolation_metrics({1: {wait: 200, rows: 35}})
        after = MOD.extract_isolation_metrics({1: {wait: 210, rows: 4}, 2: {wait: 12, rows: 7}})
        delta = MOD.delta_metrics(before, after)
        self.assertEqual((delta[wait], delta[rows]), (22, 11))

    def test_stage_window_weights_nodes_by_count_and_excludes_idle_stages(self):
        def node(seconds, count):
            return {
                'hourwing_operation_seconds_sum{stage="query"}': seconds,
                'hourwing_operation_seconds_count{stage="query"}': count,
            }

        before = MOD.extract_isolation_metrics({1: node(0.2, 20), 2: node(0, 0)})
        after = MOD.extract_isolation_metrics({1: node(0.204, 21), 2: node(0.024, 3)})
        self.assertEqual(MOD.delta_metrics(before, after)["stage_query_avg_ms"], 7.0)
        self.assertEqual(MOD.delta_metrics({}, before)["stage_query_avg_ms"], 10.0)
        self.assertNotIn("stage_query_avg_ms", MOD.delta_metrics(after, after))
        self.assertNotIn("stage_query_avg_ms", MOD.delta_metrics(after, before))

    @staticmethod
    def _tenfold_window(
        cond,
        *,
        aw_ns=40_000_000,
        aq_ns=10_000_000,
        a_write_count=120,
        a_query_count=36,
        b_write_count=None,
        b_batch_size=100,
        elapsed_ns=12_000_000_000,
        p_adv=480,
        s_adv=480,
    ):
        if b_write_count is None:
            b_write_count = {"alone": 0, "b1": 60, "b10": 600}[cond]
        return MOD.format_tenfold_window(
            cond,
            elapsed_ns,
            [aw_ns] * a_write_count,
            {},
            [aq_ns] * a_query_count,
            {},
            [],
            [50_000_000] * b_write_count,
            {},
            b_batch_size,
            p_adv,
            s_adv,
            {},
        )

    @staticmethod
    def _wide_scan_window(
        cond,
        *,
        aw_ns=40_000_000,
        aq_ns=10_000_000,
        a_write_count=100,
        a_query_count=100,
        ctrl_count=35,
        b_scan_count=None,
        b_scan_status=None,
        pair=1,
    ):
        if b_scan_count is None:
            b_scan_count = 0 if cond == "alone" else 150
        if b_scan_status is None:
            b_scan_status = {} if cond == "alone" else {"200": b_scan_count}
        return MOD.format_wide_scan_window(
            pair,
            cond,
            [aw_ns] * a_write_count,
            {},
            [aq_ns] * a_query_count,
            {},
            [],
            [5_000_000] * ctrl_count,
            [100_000_000] * b_scan_count,
            b_scan_status,
            {},
        )

    def test_tenfold_exact_ratio_boundary_and_per_window_rf2_checks(self):
        # Exact 1.10x boundary passes for both write (44ms/40ms) and query (11ms/10ms),
        # and exact 9.0x B throughput scale (54,000/12s vs 6,000/12s) passes.
        exact_windows = []
        for _ in range(3):
            exact_windows.append(self._tenfold_window("alone", aw_ns=40_000_000, aq_ns=10_000_000))
            exact_windows.append(self._tenfold_window("b1", aw_ns=41_000_000, aq_ns=10_000_000, b_write_count=60))
            exact_windows.append(self._tenfold_window("b10", aw_ns=44_000_000, aq_ns=11_000_000, b_write_count=540))
        res = MOD.evaluate_tenfold_windows(exact_windows, triplets=3)
        self.assertTrue(res["passed"])
        self.assertEqual(res["a_write_b10_ratio"], 1.1)
        self.assertEqual(res["a_query_b10_ratio"], 1.1)
        self.assertEqual(res["b_scale_ratio"], 9.0)

        # Full-chain sub-microsecond rounding guard: 44.0004 ms (44_000_400 ns) rounds to 44.0 ms
        # in p99_ms display, yet MUST fail in both raw-ns and summarize_latencies(ms) paths.
        over_write_ns = [dict(w) for w in exact_windows]
        for w in over_write_ns:
            if w["condition"] == "b10":
                w["a_write"] = MOD.summarize_latencies_ns([44_000_400] * 120)
        res_over_w = MOD.evaluate_tenfold_windows(over_write_ns, triplets=3)
        self.assertEqual(res_over_w["a_write_p99_ms"]["b10"], 44.0)
        self.assertEqual(res_over_w["a_write_b10_ratio"], 1.1)
        self.assertFalse(res_over_w["passed"])

        # Direct summarize_latencies([44.0004]*120) against 40.0 ms MUST also fail (write and query).
        over_write_ms = [dict(w) for w in exact_windows]
        over_query_ms = [dict(w) for w in exact_windows]
        for w in over_write_ms:
            if w["condition"] == "alone":
                w["a_write"] = MOD.summarize_latencies([40.0] * 120)
            elif w["condition"] == "b10":
                w["a_write"] = MOD.summarize_latencies([44.0004] * 120)
        self.assertFalse(MOD.evaluate_tenfold_windows(over_write_ms, triplets=3)["passed"])

        for w in over_query_ms:
            if w["condition"] == "alone":
                w["a_query"] = MOD.summarize_latencies([40.0] * 36)
            elif w["condition"] == "b10":
                w["a_query"] = MOD.summarize_latencies([44.0004] * 36)
        self.assertFalse(MOD.evaluate_tenfold_windows(over_query_ms, triplets=3)["passed"])

        # Single-nanosecond overshoot (44_000_001 ns / 40_000_000 ns) MUST fail.
        one_ns_over = [dict(w) for w in exact_windows]
        for w in one_ns_over:
            if w["condition"] == "b10":
                w["a_write"] = MOD.summarize_latencies_ns([44_000_001] * 120)
        self.assertFalse(MOD.evaluate_tenfold_windows(one_ns_over, triplets=3)["passed"])

        # Full-chain B scale rounding reproducer:
        # B1 = 6,000 samples / 12.0s (500 sps), B10 = 60,000 samples / 13.3334s (8.999955x < 9.0x).
        # Rounded elapsed_s (13.333) / b_confirmed_sps would misreport >= 9.0x; exact ns/samples MUST fail.
        b_scale_under = []
        for _ in range(3):
            b_scale_under.append(self._tenfold_window("alone", aw_ns=40_000_000, aq_ns=10_000_000))
            b_scale_under.append(
                self._tenfold_window("b1", aw_ns=40_000_000, aq_ns=10_000_000, b_write_count=60, elapsed_ns=12_000_000_000)
            )
            b_scale_under.append(
                self._tenfold_window("b10", aw_ns=40_000_000, aq_ns=10_000_000, b_write_count=600, elapsed_ns=13_333_400_000)
            )
        res_scale = MOD.evaluate_tenfold_windows(b_scale_under, triplets=3)
        self.assertEqual(res_scale["b_scale_ratio"], 9.0)
        self.assertFalse(res_scale["passed"])

        # Single-nanosecond B10 duration overshoot (54,000 / 12_000_000_001 ns) MUST fail.
        b_scale_1ns = [dict(w) for w in exact_windows]
        for w in b_scale_1ns:
            if w["condition"] == "b10":
                w["elapsed_ns"] = 12_000_000_001
        self.assertFalse(MOD.evaluate_tenfold_windows(b_scale_1ns, triplets=3)["passed"])

        # Zero primary+secondary watermark advances (0 >= 0) in any single window MUST fail.
        zero_wm = [dict(w) for w in exact_windows]
        zero_wm[2]["wal_primary_committed_advances"] = 0
        zero_wm[2]["wal_secondary_durable_advances"] = 0
        res_zero = MOD.evaluate_tenfold_windows(zero_wm, triplets=3)
        self.assertFalse(res_zero["rf2_watermarks_ok"])
        self.assertFalse(res_zero["passed"])

        # Secondary lagging behind primary in any single window MUST fail.
        lag_wm = [dict(w) for w in exact_windows]
        lag_wm[5]["wal_primary_committed_advances"] = 480
        lag_wm[5]["wal_secondary_durable_advances"] = 479
        res_lag = MOD.evaluate_tenfold_windows(lag_wm, triplets=3)
        self.assertFalse(res_lag["rf2_watermarks_ok"])
        self.assertFalse(res_lag["passed"])

        # Missing B10 write measurement in one window MUST fail (cannot be hidden by median).
        missing_b10 = [dict(w) for w in exact_windows]
        missing_b10[2]["a_write"] = MOD.summarize_latencies_ns([])
        self.assertFalse(MOD.evaluate_tenfold_windows(missing_b10, triplets=3)["passed"])

        # Strict mode refuses rounded-only summaries lacking raw p99_ns / elapsed_ns.
        rounded_only = [dict(w) for w in exact_windows]
        rounded_only[2] = dict(rounded_only[2])
        rounded_only[2].pop("elapsed_ns")
        self.assertFalse(MOD.evaluate_tenfold_windows(rounded_only, triplets=3)["passed"])

    def test_wide_scan_exact_ratio_boundary_and_per_window_scan_checks(self):
        # Exact 1.10x boundary passes when every noisy window has >= 3 HTTP 200 scans and 0 errors.
        exact_windows = []
        for p in range(1, 4):
            exact_windows.append(self._wide_scan_window("alone", aw_ns=40_000_000, aq_ns=10_000_000, pair=p))
            exact_windows.append(self._wide_scan_window("noisy", aw_ns=44_000_000, aq_ns=11_000_000, pair=p))
        res = MOD.evaluate_wide_scan_windows(exact_windows, pairs=3)
        self.assertTrue(res["passed"])
        self.assertEqual(res["b_scan_errors"], 0)

        # Full-chain sub-microsecond rounding guard: 44.0004 ms vs 40.0 ms MUST fail for BOTH write and query.
        over_w = [dict(w) for w in exact_windows]
        over_q = [dict(w) for w in exact_windows]
        for w in over_w:
            if w["condition"] == "alone":
                w["a_write"] = MOD.summarize_latencies([40.0] * 100)
            else:
                w["a_write"] = MOD.summarize_latencies([44.0004] * 100)
        res_over_w = MOD.evaluate_wide_scan_windows(over_w, pairs=3)
        self.assertEqual(res_over_w["a_write_p99_ms"]["noisy"], 44.0)
        self.assertEqual(res_over_w["a_write_ratio"], 1.1)
        self.assertFalse(res_over_w["passed"])

        for w in over_q:
            if w["condition"] == "alone":
                w["a_query"] = MOD.summarize_latencies([40.0] * 100)
            else:
                w["a_query"] = MOD.summarize_latencies([44.0004] * 100)
        res_over_q = MOD.evaluate_wide_scan_windows(over_q, pairs=3)
        self.assertEqual(res_over_q["a_query_p99_ms"]["noisy"], 44.0)
        self.assertEqual(res_over_q["a_query_ratio"], 1.1)
        self.assertFalse(res_over_q["passed"])

        # One noisy window with 0 successful scans and all errors MUST NOT be masked by other windows.
        dead_noisy = [dict(w) for w in exact_windows]
        dead_noisy[1] = self._wide_scan_window("noisy", aw_ns=40_000_000, aq_ns=10_000_000, b_scan_count=0, b_scan_status={"503": 25})
        res_dead = MOD.evaluate_wide_scan_windows(dead_noisy, pairs=3)
        self.assertGreater(res_dead["b_scans_completed"], 200)
        self.assertEqual(res_dead["b_scan_errors"], 25)
        self.assertFalse(res_dead["passed"])

        # One noisy window with mixed 200s and a single non-200 error MUST fail.
        partial_err = [dict(w) for w in exact_windows]
        partial_err[3] = self._wide_scan_window(
            "noisy", aw_ns=40_000_000, aq_ns=10_000_000, b_scan_count=150, b_scan_status={"200": 150, "err": 1}
        )
        self.assertFalse(MOD.evaluate_wide_scan_windows(partial_err, pairs=3)["passed"])

        # One noisy window below per-window minimum (2 < 3) MUST NOT be masked by other windows.
        sparse_noisy = [dict(w) for w in exact_windows]
        sparse_noisy[1] = self._wide_scan_window("noisy", aw_ns=40_000_000, aq_ns=10_000_000, b_scan_count=2)
        self.assertFalse(MOD.evaluate_wide_scan_windows(sparse_noisy, pairs=3)["passed"])

        # Missing a_query measurement in one window MUST NOT be masked by median over remaining windows.
        missing_q = [dict(w) for w in exact_windows]
        missing_q[5] = self._wide_scan_window("noisy", aw_ns=40_000_000, aq_ns=10_000_000, a_query_count=0)
        self.assertFalse(MOD.evaluate_wide_scan_windows(missing_q, pairs=3)["passed"])

        # Exact expected per-window A counts catch partial/truncated windows cleanly.
        short_a = [dict(w) for w in exact_windows]
        short_a[0] = self._wide_scan_window("alone", aw_ns=40_000_000, aq_ns=10_000_000, a_write_count=99)
        self.assertFalse(
            MOD.evaluate_wide_scan_windows(short_a, pairs=3, expected_a_writes=100, expected_a_queries=100)["passed"]
        )

        # Even-pair unrounded exact rational median guard: (44_000_000 + 44_000_001) / 2 > 44_000_000.
        even_windows = [
            self._wide_scan_window("alone", aw_ns=40_000_000, aq_ns=10_000_000, pair=1),
            self._wide_scan_window("noisy", aw_ns=44_000_000, aq_ns=11_000_000, pair=1),
            self._wide_scan_window("alone", aw_ns=40_000_000, aq_ns=10_000_000, pair=2),
            self._wide_scan_window("noisy", aw_ns=44_000_001, aq_ns=11_000_000, pair=2),
        ]
        res_even = MOD.evaluate_wide_scan_windows(even_windows, pairs=2)
        self.assertEqual(res_even["a_write_ratio"], 1.1)
        self.assertFalse(res_even["passed"])

        # Strict mode refuses rounded-only summaries lacking raw p99_ns.
        rounded_only = [dict(w) for w in exact_windows]
        rounded_only[1] = dict(rounded_only[1], a_write={"count": 100, "p50_ms": 20.0, "p99_ms": 44.0})
        self.assertFalse(MOD.evaluate_wide_scan_windows(rounded_only, pairs=3)["passed"])


if __name__ == "__main__":
    unittest.main()

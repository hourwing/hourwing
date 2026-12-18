"""Offline unit tests for churn-bench.py (no server binary or network required)."""
from datetime import datetime, timezone
import importlib.util
from pathlib import Path
import unittest

HERE = Path(__file__).resolve().parent
SPEC = importlib.util.spec_from_file_location("churn_bench", HERE / "churn-bench.py")
cb = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(cb)


class ChurnBenchTests(unittest.TestCase):
    def test_gen_start_ms_compensates_round_offset(self):
        desired = 1_797_500_000_000
        arg = cb.gen_start_ms_arg(desired, round_offset=12)
        self.assertEqual(arg + 12 * cb.SCRAPE_MS, desired)

    def test_b1_same_day_waves_stay_in_utc_day_and_past_active_window(self):
        tip = int(datetime(2026, 12, 17, 10, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)
        w1 = cb.b1_wave_starts("same-day", 1, tip)
        w10 = cb.b1_wave_starts("same-day", 10, tip)
        self.assertEqual(len(w1), 1)
        self.assertEqual(len(w10), 10)
        self.assertEqual(w10, sorted(w10))
        self.assertEqual(w1[0], tip - 165 * 60_000)
        self.assertEqual(w10[0], tip - 300 * 60_000)
        self.assertEqual(w10[-1], tip - 165 * 60_000)
        for ts in w10:
            self.assertEqual(cb.utc_date_str(ts), "2026-12-17")
            self.assertGreaterEqual(tip - ts, 165 * 60_000)

    def test_b1_same_day_rejects_early_utc_hour(self):
        tip = int(datetime(2026, 12, 17, 3, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)
        with self.assertRaises(ValueError):
            cb.b1_wave_starts("same-day", 10, tip)

    def test_b1_multi_day_waves_cross_ten_prior_utc_days(self):
        tip = int(datetime(2026, 12, 17, 1, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)
        w10 = cb.b1_wave_starts("multi-day", 10, tip)
        dates = [cb.utc_date_str(ts) for ts in w10]
        self.assertEqual(len(set(dates)), 10)
        self.assertEqual(dates[0], "2026-12-07")
        self.assertEqual(dates[-1], "2026-12-16")

    def test_compare_pair_and_digest_mismatch(self):
        r1 = {
            "engine": "hourwing",
            "rss_per_active_bytes": {"steady": 1000.0, "net_steady": 800.0, "peak": 1200.0},
            "b2_warm": {"fixed": {"queries": [
                {"name": "Q1", "latency_ms": {"p99": 2.0}, "first_result": {"sha256": "aaa"}},
                {"name": "Q2", "latency_ms": {"p99": 10.0}, "first_result": {"sha256": "bbb"}},
            ]}},
        }
        r10 = {
            "engine": "hourwing",
            "rss_per_active_bytes": {"steady": 1050.0, "net_steady": 880.0, "peak": 1320.0},
            "b2_warm": {"fixed": {"queries": [
                {"name": "Q1", "latency_ms": {"p99": 2.2}, "first_result": {"sha256": "aaa"}},
                {"name": "Q2", "latency_ms": {"p99": 12.0}, "first_result": {"sha256": "ccc"}},
            ]}},
        }
        cmp = cb.compare_pair(r1, r10)
        self.assertAlmostEqual(cmp["rss_growth"]["steady"], 0.05)
        self.assertAlmostEqual(cmp["rss_growth"]["net_steady"], 0.10)
        self.assertAlmostEqual(cmp["queries"]["b2_warm"]["Q1"]["p99_growth"], 0.10)
        self.assertEqual(len(cmp["digest_mismatches"]), 1)

    def test_b2_queries_cover_fixed_and_moving(self):
        fixed = cb.build_b2_queries("/r/large/api/v1", 1_797_500_000_000, 16, 10, False)
        self.assertEqual([q["name"] for q in fixed], ["Q1", "Q2", "Q3"])
        self.assertIn("avalanche_gauge_metric_mmmmm_0_0", fixed[0]["params"]["query"])
        self.assertIn("avalanche_counter_metric_mmmmm_0_0_total", fixed[2]["params"]["query"])
        moving = cb.build_b2_queries("/select/0/prometheus/api/v1", 1_797_500_000_000, 16, 10, True)
        self.assertEqual(len(moving), 8)
        self.assertTrue(all(q["path"].startswith("/select/0/prometheus/api/v1") for q in moving))

    def test_max_rel_diff_and_dict_queries_and_tip_mismatch(self):
        snap_a = {"resultType": "matrix", "result": [
            {"metric": {"instance": "a"}, "values": [[100, "10.0"], [130, "20.0"]]},
        ]}
        snap_b = {"resultType": "matrix", "result": [
            {"metric": {"instance": "a"}, "values": [[100, "10.0"], [130, "20.000000000000004"]]},
        ]}
        snap_ts = {"resultType": "matrix", "result": [
            {"metric": {"instance": "a"}, "values": [[100, "10.0"], [131, "20.0"]]},
        ]}
        snap_nan = {"resultType": "vector", "result": [
            {"metric": {"instance": "a"}, "value": [100, "NaN"]},
        ]}
        snap_num = {"resultType": "vector", "result": [
            {"metric": {"instance": "a"}, "value": [100, "1.0"]},
        ]}
        self.assertEqual(cb.max_rel_diff(snap_a, snap_a), 0.0)
        self.assertLess(cb.max_rel_diff(snap_a, snap_b), 1e-12)
        self.assertEqual(cb.max_rel_diff(snap_a, snap_ts), float("inf"))
        self.assertEqual(cb.max_rel_diff(snap_nan, snap_nan), 0.0)
        self.assertEqual(cb.max_rel_diff(snap_nan, snap_num), float("inf"))
        self.assertIsNone(cb.max_rel_diff(snap_a, snap_nan))

        r1 = {
            "engine": "vm",
            "meta": {"active_tip_ms": 1_000},
            "rss_per_active_bytes": {"steady": 500.0, "net_steady": 400.0, "peak": 600.0},
            "b2_warm": {
                "fixed": {"queries": {"Q1": {"latency_ms": {"p99": 1.0}, "first_result": {"sha256": "aaa"}}}},
                "snapshots": {"Q1": snap_a},
            },
        }
        r10 = {
            "engine": "vm",
            "meta": {"active_tip_ms": 2_000},
            "rss_per_active_bytes": {"steady": 500.0, "net_steady": 400.0, "peak": 600.0},
            "b2_warm": {
                "fixed": {"queries": {"Q1": {"latency_ms": {"p99": 1.5}, "first_result": {"sha256": "aaa"}}}},
                "snapshots": {"Q1": snap_b},
            },
        }
        cmp = cb.compare_pair(r1, r10)
        self.assertFalse(cmp["active_tip_match"])
        self.assertEqual(len(cmp["digest_mismatches"]), 1)
        self.assertIn("active_tip_ms", cmp["digest_mismatches"][0])
        self.assertAlmostEqual(cmp["queries"]["b2_warm"]["Q1"]["p99_growth"], 0.5)
        self.assertLess(cmp["queries"]["b2_warm"]["Q1"]["max_rel_diff"], 1e-12)

    def test_create_hourwing_clamps_shared_k_to_32(self):
        import json, tempfile
        with tempfile.TemporaryDirectory() as td:
            work = Path(td) / "cluster"
            cb.create_hourwing(work, Path("/bin/true"), tablets=64, memory_mib=8192, threads=4, quota_series=12_000_000)
            cfg = json.loads((work / "cluster.json").read_text())
            self.assertEqual(cfg["tablets"], 64)
            self.assertEqual(cfg["route_key_shared_k"], {"large": 32})

    def test_export_match_batches_and_w1_queries_stay_scoped(self):
        small = cb.export_match_batches("m", 0, targets=2, spm=50)
        self.assertEqual(small, [['m{cycle_id="0"}']])
        large = cb.export_match_batches("m", 9, targets=50, spm=1000)
        self.assertEqual(len(large), 5)
        self.assertEqual(sum(len(b) for b in large), 50)
        self.assertIn('instance="avalanche-0:9001"', large[0][0])
        self.assertIn('instance="avalanche-49:9001"', large[-1][-1])
        qs = dict(cb.w1_representative_queries(16, 9))
        self.assertEqual(set(qs), {"count_g0_last_inst0", "max_g0_last_t0_9", "sum_c0_last_inst0", "count_g0_first_inst0"})
        for expr in qs.values():
            self.assertIn("cycle_id=", expr)
            self.assertIn("instance", expr)


if __name__ == "__main__":
    unittest.main()

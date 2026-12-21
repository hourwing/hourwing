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


if __name__ == "__main__":
    unittest.main()

"""Timing analysis is independent of the acceptance decision in capacity.py."""

import importlib.util
from pathlib import Path
import unittest

from capacity_deadlines import analyze, ladder

_CAP_SPEC = importlib.util.spec_from_file_location(
    "capacity_mod", Path(__file__).resolve().with_name("capacity.py")
)
_CAP = importlib.util.module_from_spec(_CAP_SPEC)
_CAP_SPEC.loader.exec_module(_CAP)


def receipt():
    waves = [dict(wave=n, batches=2, warmup=n < 2) for n in range(3)]
    waves[2].update(lag_ms=0, write_batches_ms=dict(
        scheduled_to_ack=[3200, 800], dispatch_delay=[100, 50],
        encode=[10, 20], http=[3090, 730]))
    return dict(series=40000, batch=20000, period_s=5, completed=True,
                passed=True, failure_reasons=[], within_deadlines=True, waves=waves)


class DeadlineTest(unittest.TestCase):
    def test_earlier_batch_can_hold_up_the_ack(self):
        run = receipt()
        last = run["waves"][-1]
        last["write_batches_ms"]["scheduled_to_ack"][0] = 5138
        last["write_batches_ms"]["http"][0] = 5028
        last["lag_ms"] = 138.4
        run.update(passed=False, within_deadlines=False, failure_reasons=["write deadline missed"])
        result = analyze(run)
        self.assertEqual(result["late_waves"], 1)
        self.assertEqual(result["timed"][0]["last_ack_batch"], 0)
        self.assertEqual(result["timed"][0]["ack_slack_ms"], -138)
        self.assertFalse(result["passed"])

    def test_use_scheduled_offsets_and_preserve_non_latency_failures(self):
        run = receipt()
        run.update(passed=False, failure_reasons=["missing metrics"])
        result = analyze(run)
        self.assertEqual(result["last_dispatch_budget_ms"], 2500)
        self.assertEqual(result["timed"][0]["ack_slack_ms"], 1700)
        self.assertEqual(result["timed"][0]["last_ack_batch"], 1)
        self.assertFalse(result["passed"])

    def test_result_collection_can_miss_after_an_on_time_ack(self):
        run = receipt()
        run["waves"][-1]["lag_ms"] = 0.0001
        run.update(passed=False, within_deadlines=False)
        self.assertTrue(analyze(run)["timed"][0]["late"])

    def test_reject_inconsistent_timings(self):
        for bad in ([-1, 20], [float("nan"), 20], [10], [11, 20]):
            run = receipt()
            run["waves"][-1]["write_batches_ms"]["encode"] = bad
            with self.assertRaises(ValueError):
                analyze(run)
        run = receipt()
        run["waves"][-1]["lag_ms"] = 1
        with self.assertRaises(ValueError):
            analyze(run)


def step(series):
    run = receipt()
    run.update(series=series, batch=20_000, hot_metric=200_000, tenant_cap_per_primary=2_000_000,
               writers=4, binary_sha256="a" * 64, node_target_mib=1024, warmup_rate=0,
               rss_limit_mib=6144, swap_growth_mib=512, reserve_disk_mib=12288,
               queries=10, query_errors=[], ack_samples_s=series // 5,
               read=dict(p99_ms=33.0), write=dict(p50_ms=24.0, p99_ms=24.0))
    width = series // run["batch"]
    for wave in run["waves"]:
        wave["batches"] = width
    run["waves"][2]["write_batches_ms"] = dict(scheduled_to_ack=[24.0] * width,
                                                dispatch_delay=[1.0] * width,
                                                encode=[3.0] * width, http=[20.0] * width)
    for name in ("live", "restarted"):
        part = series // 3
        run[name] = dict(pairs=64, verified_points=3 * series, active=[part, part, series - 2 * part])
    return run


class LadderTest(unittest.TestCase):
    def test_invalid_receipts_cannot_certify_a_load(self):
        for key, bad in (("series", -200_000), ("batch", 0), ("writers", True), ("warmup_rate", -1),
                         ("node_target_mib", 0), ("binary_sha256", "abc"), ("swap_growth_mib", -1),
                         ("ack_samples_s", 199_999), ("ack_samples_s", 200_001), ("completed", 1),
                         ("failure_reasons", ["write deadline missed"]), ("error", "write failed")):
            damaged = step(1_000_000)
            damaged[key] = bad
            with self.subTest(field=key), self.assertRaises(ValueError):
                ladder([damaged])
        with self.assertRaises(ValueError):
            ladder([])

    def test_partial_deadline_failure_cannot_be_relabelled(self):
        run = step(1_000_000)
        run.update(passed=False, failure_reasons=["write deadline missed"])
        with self.assertRaises(ValueError):
            ladder([run])
        run["waves"][2]["lag_ms"] = 20
        run.update(within_deadlines=False, failure_reasons=["metrics"], ack_samples_s=199203)
        with self.assertRaises(ValueError):
            ladder([run])

    def test_faster_later_load_cannot_override_a_failure(self):
        runs = [step(n) for n in (1_000_000, 1_200_000, 2_000_000)]
        self.assertEqual(ladder(runs)["measured_through_series"], 2_000_000)
        runs[1]["waves"][2]["lag_ms"] = 0.0001
        runs[1].update(passed=False, within_deadlines=False, failure_reasons=["write deadline missed"])
        result = ladder(runs)
        self.assertFalse(result["passed"])
        self.assertEqual(result["measured_through_series"], 1_000_000)
        self.assertEqual([s["late_waves"] for s in result["steps"]], [0, 1, 0])
        self.assertEqual(result["steps"][-1]["last_dispatch_budget_ms"], 50)
        self.assertIsNone(ladder(runs[1:])["measured_through_series"])

    def test_rejects_different_conditions_and_missing_proof(self):
        first = step(1_000_000)
        for other in (step(800_000), step(1_000_000)):
            with self.assertRaisesRegex(ValueError, "increasing"):
                ladder([first, other])
        for key, value in (("binary_sha256", "b" * 64), ("node_target_mib", 2048), ("writers", 8),
                           ("warmup_rate", 30000), ("queries", 9), ("hot_metric", 100000),
                           ("invalid_metrics", {"failed": 1}), ("query_errors", ["missing result"])):
            other = step(1_200_000)
            other[key] = value
            with self.subTest(field=key), self.assertRaises(ValueError):
                ladder([first, other])
        for parent, key in (("restarted", "pairs"), ("live", "verified_points"), ("write", "p99_ms")):
            other = step(1_200_000)
            other[parent][key] -= 1
            with self.subTest(field=key), self.assertRaises(ValueError):
                ladder([first, other])


class ShardedQuotaTest(unittest.TestCase):
    def test_2m_quota_includes_per_tablet_skew_headroom(self):
        q = _CAP.compute_sharded_quota(2_000_000, tablets=64)
        self.assertEqual(q["cap"] % 64, 0)
        # Uniform share is 31,250; hottest xxh3 shard at 2M is 31,794.
        self.assertGreater(q["per_tablet"], 31_794)
        self.assertEqual(q["cap"], 2_300_032)
        self.assertEqual(q["per_tablet"], 35_938)
        q4m = _CAP.compute_sharded_quota(4_000_000, tablets=64)
        self.assertGreater(q4m["per_tablet"], 4_000_000 // 64)

"""Timing analysis is independent of the acceptance decision in capacity.py."""

import unittest

from capacity_deadlines import analyze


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

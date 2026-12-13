"""Paired churn evidence must preserve the individual acceptance gates."""

import unittest

import churn
import history_pair


def report(reuse, offset=0):
    args = ["hourwing", "--out", "unused", "--series", "90000", "--cold-per-period",
            "10000", "--rounds", "9", "--period", "5", "--batch", "10000"]
    if reuse:
        args.append("--reuse-cold-ids")
    run = churn.new_report(churn.parse_args(args))
    run.update(completed=True, passed=True, within_deadlines=True, binary_sha256="a" * 64,
               acknowledged_points=run["planned_points"])
    run["stages"]["expiry"] = dict(completed=True, baseline=[30000] * 3, after=[30000] * 3,
                                    before=[31000, 30000, 30000], before_unix_s=9,
                                    expires_unix_s=10, after_unix_s=11)
    copies = 2 * run["unique_ids"]
    for name in history_pair.AUDITS:
        points = run["planned_points"] - (0 if name.startswith("late_") else 100000)
        run["stages"][name] = dict(verified_points=points, completed=True, pairs=64,
                                   directory=[copies // 3, copies // 3, copies - 2 * (copies // 3)],
                                   active=[30000] * 3, page_failures_total=[0] * 3)
    for index in range(9):
        run["waves"].append(dict(kind="hot", rss_mib=[999] * 3))
        run["waves"].append(dict(kind="cold", rss_mib=[100, 100, 100 + index + offset]))
    run["memory"] = churn.memory_summary(run["waves"], run["plateau_mib"], reuse)
    return run


class PairedHistory(unittest.TestCase):
    def test_equal_load_and_odd_tail_match_compact_receipts(self):
        fixed, fresh = report(True), report(False, 15)
        result = history_pair.compare(fixed, fresh, 4)
        self.assertTrue(result["passed"])
        self.assertEqual(result["fixed_span_mib"], 3)
        self.assertEqual([v["difference_mib"] for v in result["median_blocks"]], [15] * 3)
        self.assertEqual(result["median_blocks"][-1]["last"], 9)
        self.assertEqual([v["fixed_min_mib"] for v in result["median_blocks"]], [300, 304, 308])
        self.assertEqual([v["rotating_min_mib"] for v in result["median_blocks"]], [315, 319, 323])
        self.assertEqual(result["tail_difference"]["change_mib"], 0)
        self.assertEqual(result["tail_difference"]["slope_mib_per_round"], 0)
        fresh["hot_end_nodes_mib"] = [v["rss_mib"] for v in fresh["waves"] if v["kind"] == "hot"]
        fresh["round_end_nodes_mib"] = [v["rss_mib"] for v in fresh.pop("waves") if v["kind"] == "cold"]
        fresh["audits"] = fresh.pop("stages")
        fresh["expiry"] = fresh["audits"].pop("expiry")
        self.assertEqual(history_pair.compare(fixed, fresh, 4), result)

    def test_hot_drift_cannot_hide_behind_steady_cold_round_ends(self):
        fixed, fresh = report(True), report(False)
        for index, wave in enumerate(fresh["waves"][::2]):
            wave["rss_mib"][0] += 32 * index
        result = history_pair.compare(fixed, fresh, 3)
        self.assertTrue(result["passed"])
        self.assertFalse(result["both_phases_within_band"])
        self.assertEqual(result["rotating_span_mib"], 3)
        self.assertEqual(result["hot_phase"]["rotating_span_mib"], 96)
        self.assertEqual(result["hot_phase"]["tail_difference"]["slope_mib_per_round"], 32)
        self.assertEqual(result["hot_phase"]["median_blocks"][-1]["difference_mib"], 224)
        strict = history_pair.compare(fixed, fresh, 3, require_both_phases=True)
        self.assertTrue(strict["run_gates_passed"])
        self.assertFalse(strict["passed"])
        self.assertFalse(strict["both_phases_within_band"])

    def test_strict_pair_checks_the_exact_boundary_and_preserves_a_missed_write(self):
        fixed, fresh = report(True), report(False)
        fixed["waves"][-2]["rss_mib"][0] += fixed["plateau_mib"]
        self.assertTrue(history_pair.compare(fixed, fresh, 3, require_both_phases=True)["passed"])
        fresh.update(within_deadlines=False, passed=False, failure_reasons=["write deadline missed"])
        strict = history_pair.compare(fixed, fresh, 3, require_both_phases=True)
        self.assertTrue(strict["both_phases_within_band"])
        self.assertFalse(strict["run_gates_passed"])
        self.assertFalse(strict["passed"])

    def test_hot_samples_must_be_ordered_complete_and_present_on_both_sides(self):
        fixed, fresh = report(True), report(False)
        for bad in (None, False, 0, float("inf"), float("nan")):
            fresh["waves"][2]["rss_mib"][1] = bad
            with self.assertRaisesRegex(ValueError, "RSS"):
                history_pair.compare(fixed, fresh, 4)
        fresh = report(False)
        fresh["waves"][0:2] = reversed(fresh["waves"][0:2])
        with self.assertRaisesRegex(ValueError, "out-of-order"):
            history_pair.compare(fixed, fresh, 4)
        fixed["round_end_nodes_mib"] = [v["rss_mib"] for v in fixed.pop("waves") if v["kind"] == "cold"]
        with self.assertRaisesRegex(ValueError, "sampling"):
            history_pair.compare(fixed, report(False), 4)
        fresh["round_end_nodes_mib"] = [v["rss_mib"] for v in fresh.pop("waves") if v["kind"] == "cold"]
        result = history_pair.compare(fixed, fresh, 4)
        self.assertIsNone(result["hot_phase"])
        self.assertIsNone(result["both_phases_within_band"])
        with self.assertRaisesRegex(ValueError, "hot-phase"):
            history_pair.compare(fixed, fresh, 4, require_both_phases=True)

    def test_minimum_uses_simultaneous_nodes_and_does_not_hide_a_higher_floor(self):
        fixed, fresh = report(True), report(False)
        for index, sample in enumerate(v for v in fresh["waves"] if v["kind"] == "cold"):
            sample["rss_mib"] = ([50 + index, 100, 150 - index] if index % 4
                                  else [90, 100, 90 + index])
        fresh["memory"] = churn.memory_summary(fresh["waves"], fresh["plateau_mib"], False)
        blocks = history_pair.compare(fixed, fresh, 4)["median_blocks"]
        self.assertEqual([b["rotating_min_mib"] for b in blocks], [280, 284, 288])
        self.assertEqual(blocks[0]["rotating_mib"], blocks[1]["rotating_mib"])

    def test_history_slope_subtracts_common_drift_and_ignores_warmup(self):
        fixed = [300 + 5 * i for i in range(11)]
        rotating = [0] * 6 + [fixed[i] + 2 * i for i in range(6, 11)]
        result = history_pair.tail_difference(fixed, rotating, 20000)
        self.assertEqual(result, dict(rounds=5, first_median_mib=13, last_median_mib=19,
                                      change_mib=6, slope_mib_per_round=2,
                                      slope_mib_per_10k_new_ids=1))

    def test_rejects_different_conditions_incomplete_or_inconsistent_evidence(self):
        fixed = report(True)
        for field, value in (("period", 15), ("binary_sha256", "b" * 64), ("reuse_cold_ids", True),
                             ("waves", []), ("completed", False), ("dashboard_qps", 2),
                             ("acknowledged_points", 100), ("unique_ids", 0)):
            with self.subTest(field=field), self.assertRaises(ValueError):
                history_pair.compare(fixed, {**report(False), field: value}, 4)
        fresh = report(False)
        fresh["stages"]["late_restarted"]["pairs"] = 63
        with self.assertRaisesRegex(ValueError, "late_restarted"):
            history_pair.compare(fixed, fresh, 4)
        fresh = report(False)
        fresh["stages"]["live"]["directory"][1] -= 1
        with self.assertRaisesRegex(ValueError, "live"):
            history_pair.compare(fixed, fresh, 4)
        fresh = report(False)
        fresh["stages"]["expiry"]["after_unix_s"] = 8
        with self.assertRaisesRegex(ValueError, "expiry"):
            history_pair.compare(fixed, fresh, 4)
        fresh = report(False)
        fresh["waves"][-1]["rss_mib"][1] = 102
        with self.assertRaisesRegex(ValueError, "disagree"):
            history_pair.compare(fixed, fresh, 4)

    def test_flat_difference_does_not_rescue_a_failed_run(self):
        fixed, fresh = report(True), report(False)
        fixed["plateau_mib"] = fresh["plateau_mib"] = 1
        self.assertFalse(history_pair.compare(fixed, fresh, 3)["passed"])
        fixed, fresh = report(True), report(False)
        fixed.update(passed=False, within_deadlines=False, failure_reasons=["write deadline missed"])
        result = history_pair.compare(fixed, fresh, 3)
        self.assertFalse(result["passed"])
        self.assertEqual(result["fixed_failures"], ["write deadline missed"])

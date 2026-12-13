"""Paired churn evidence must preserve the individual acceptance gates."""

import unittest
from copy import deepcopy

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


def timed_report(reuse):
    run = report(reuse)
    hot, cold, rounds = run["series"], run["cold_per_period"], run["rounds"]
    fresh = hot + cold * rounds + run["probe_ids"]
    anchor = 2_000_000
    cohorts = list(churn.churn_waves(hot, rounds, anchor, cold, reuse))
    cohorts += [churn.Wave("expiry", run["unique_ids"] - run["probe_ids"],
                           run["probe_ids"], 10 - churn.WINDOW)]
    cohorts += list(churn.late_waves(hot, anchor - rounds * churn.GAP, cold))
    for index, cohort in enumerate(cohorts):
        if index == len(run["waves"]):
            run["waves"].append({})
        wave = run["waves"][index]
        offset = fresh - run["unique_ids"] if cohort.kind == "expiry" else 0
        if cohort.kind == "cold" and reuse:
            offset = index // 2 * cold
        wave.update(cohort._asdict(), value_base=index * fresh + offset, acknowledged=cohort.count)
        if index < rounds * 2:
            wave.update(elapsed_s=4.1 if cohort.kind == "hot" else 0.25, start_lag_ms=0,
                        lag_ms=0, missed_deadline=False)
    return run


class PairedHistory(unittest.TestCase):
    def test_schedule_recomputes_cold_budget_and_counts_late_periods_once(self):
        fixed, fresh = timed_report(True), timed_report(False)
        result = history_pair.compare(fixed, fresh, 3, check_schedule=True)
        self.assertEqual(result["schedule"]["fixed"]["cold_budget_ms"], 500)
        self.assertEqual(result["schedule"]["rotating"]["cold_p99_ms"], 250)
        fresh["waves"][0].update(elapsed_s=5.25, lag_ms=250, missed_deadline=True)
        fresh["waves"][1].update(start_lag_ms=750, lag_ms=500, missed_deadline=True)
        fresh.update(within_deadlines=False, passed=False, failure_reasons=["write deadline missed"])
        result = history_pair.compare(fixed, fresh, 3, check_schedule=True)
        self.assertFalse(result["passed"])
        self.assertEqual(result["schedule"]["rotating"]["late_periods"], 1)
        self.assertEqual(result["schedule"]["rotating"]["max_lag_ms"], 500)

    def test_schedule_rejects_mismatched_acks_ids_values_and_deadline_flags(self):
        fixed, fresh = timed_report(True), timed_report(False)
        for index, key in [(0, "count"), (3, "first"), (5, "value_base"), (-1, "seconds"),
                           (-2, "acknowledged"), (-3, "first"), (0, "lag_ms"),
                           (0, "missed_deadline"), (3, "start_lag_ms"), (3, "elapsed_s")]:
            changed = deepcopy(fixed)
            wave = changed["waves"][index]
            wave[key] += 1000
            with self.subTest(index=index, key=key), self.assertRaises(ValueError):
                history_pair.compare(changed, fresh, 3, check_schedule=True)
        fresh["waves"][1].update(elapsed_s=0.6, lag_ms=100, missed_deadline=True)
        with self.assertRaisesRegex(ValueError, "deadline"):
            history_pair.compare(fixed, fresh, 3, check_schedule=True)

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

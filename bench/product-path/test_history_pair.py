"""Paired churn evidence must preserve the individual acceptance gates."""

import unittest
from copy import deepcopy

import churn
import history_pair
import w1b_diag_soak as soak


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


def soak_report(reuse, windows=3):
    """Ten-minute rounds, with a probe still active after 12 rounds and gone after 13."""
    run = report(reuse)
    hot, cold, probe = run["series"], run["cold_per_period"], run["probe_ids"]
    rounds, period, start = 14 * windows + 1, 600, 1_800_000
    groups, ids, fresh, points = soak.compute_export_groups(hot, cold, rounds, windows, probe, reuse)
    oldest = start - 3 * 3600 - (rounds - 1) * 3600
    run.update(mode="fixed" if reuse else "rotating", rounds=rounds, period=period,
               start_wall_unix_s=start, oldest_cold_unix_s=oldest, cold_gap_s=3600,
               num_probes=windows, probe_mode="real_2h_wall_clock", window_probes=[],
               formal_eligible=True, skip_audits=False, restarts_completed=2, overdue_rounds=0,
               groups=groups, unique_ids=ids, fresh_total_ids=fresh, planned_points=points,
               acknowledged_points=points, waves=[], timed_writes=dict(count=10 * rounds))
    stages = run["stages"]
    del stages["expiry"]
    stages.update(soak=dict(completed=True, wall_elapsed_s=rounds * period, elapsed_s=rounds * period),
                  final_probe_expiry=dict(completed=True, probes_expired=windows, active=[30000] * 3),
                  late_writes=dict(completed=True))
    run["rss_node_order"] = ["1", "2", "3"]
    run["process_generations"] = {
        "fresh": dict(pids={"1": 11, "2": 12, "3": 13}),
        "restart": dict(pids={"1": 21, "2": 22, "3": 23}),
        "late_restart": dict(pids={"1": 31, "2": 32, "3": 33}),
    }
    for name, base in zip(history_pair.AUDITS, (10, 20, 20, 30)):
        stages[name].update(verified_points=points if name.startswith("late_") else points - hot - cold,
                            directory=[ids, ids, 0], bounds_failures_total=[0] * 3,
                            maintenance_failed=[0] * 3, pids=[base + 1, base + 2, base + 3])
    order = (
        "fresh_preflight", "fresh_launch", "fresh_ready", "soak", "final_probe_expiry", "live", "fresh_stop",
        "restart_preflight", "restart_launch", "restart_ready", "restarted", "late_writes", "late_live",
        "restart_stop", "late_restart_preflight", "late_restart_launch", "late_restart_ready",
        "late_restarted", "late_restart_stop",
    )
    run["stages"] = {name: {"completed": True, "elapsed_s": 0.1, **stages.get(name, {})} for name in order}

    def write(kind, first, count, seconds, finish, elapsed, **timing):
        run["waves"].append(dict(kind=kind, first=first, count=count, seconds=seconds,
                                 value_base=len(run["waves"]) * fresh, acknowledged=count,
                                 wall_unix_s=finish, mono_finish_s=finish - start + 100,
                                 elapsed_s=elapsed, rss_mib=[100] * 3, **timing))

    for turn in range(rounds):
        now = start + turn * period
        timing = dict(round_index=turn + 1, start_lag_ms=0, lag_ms=0, missed_deadline=False)
        write("hot", 0, hot, now, now + 480, 480, **timing)
        write("cold", hot if reuse else hot + turn * cold, cold, oldest + turn * 3600,
              now + 541, 1, **timing)
        if turn % 14 == 0 and turn + 1 < rounds:
            window = turn // 14 + 1
            first = ids - (windows - window + 1) * probe
            sample = now + 542
            write(f"probe_w{window}", first, probe, sample, sample + 1, 1)
            before = [31000, 30000, 30000]
            pre = sample + 7200
            after = pre + period
            run["window_probes"].append(dict(
                window=window, injected_at_round=turn + 1, first=first, count=probe,
                sample_unix_s=sample, written_unix_s=sample + 2, wave_elapsed_s=1,
                expected_expires_unix_s=now + 7800, baseline=[30000] * 3, before=before,
                pre_expiry_active_check=dict(read_start_unix_s=pre, read_end_unix_s=pre + 1,
                                             active=before.copy()),
                expired=True, after=[30000] * 3, expired_at_round=turn + 14,
                expired_read_start_unix_s=after, expired_read_end_unix_s=after + 1,
                expired_observed_unix_s=after + 1, lived_s=7798, sample_lived_s=7800))
    for i, wave in enumerate(churn.late_waves(hot, oldest, cold)):
        write(*wave, start + rounds * period + 10 + i, 1)
    run["memory"] = churn.memory_summary(run["waves"], run["plateau_mib"], reuse)
    run["hot_memory"] = deepcopy(run["memory"])
    return run


class WindowHistory(unittest.TestCase):
    def compare(self, fixed, fresh):
        return history_pair.compare(fixed, fresh, 3, require_both_phases=True, check_schedule=True)

    def test_interleaved_probes_count_once_each_and_share_the_period_deadline(self):
        for count in (3, 4):
            result = self.compare(soak_report(True, count), soak_report(False, count))
            self.assertTrue(result["passed"])
            self.assertEqual(result["schedule"]["fixed"]["cold_budget_ms"], 60000)
            self.assertEqual(result["schedule"]["rotating"]["cold_p99_ms"], 1000)
        with self.assertRaises(ValueError):
            self.compare(soak_report(True, 2), soak_report(False, 2))

    def test_acceptance_requires_valid_resource_limits_on_both_sides(self):
        fixed, fresh = soak_report(True), soak_report(False)
        for key, value in (("plateau_mib", float("inf")), ("plateau_mib", -0.1), ("rss_mib", 0),
                           ("node_target_mib", 0), ("reserve_disk_mib", 0), ("swap_growth_mib", -1)):
            with self.subTest(key=key, value=value), self.assertRaisesRegex(ValueError, "limits"):
                self.compare({**fixed, key: value}, {**fresh, key: value})
        # Numeric equality alone cannot distinguish a JSON boolean or float from an integer.
        for left, right in ((True, 1), (1, 1.0)):
            with self.subTest(left=left, right=right), self.assertRaisesRegex(ValueError, "limits"):
                self.compare({**fixed, "rss_mib": left}, {**fresh, "rss_mib": right})
        for run in (fixed, fresh):
            run.update(plateau_mib=0.0, swap_growth_mib=0)
        self.assertTrue(self.compare(fixed, fresh)["passed"])
        for run in (fixed, fresh):
            run["plateau_mib"] = float("inf")
        self.assertTrue(history_pair.compare(fixed, fresh, 3, check_schedule=True)["passed"])

    def test_acceptance_caps_the_reported_band_but_diagnostics_keep_it(self):
        for kind, band, span, passed in (("cold", 65, 64.1, False), ("hot", 65, 64.1, False),
                                         ("cold", 65, 64, True), ("hot", 63, 63.1, False)):
            with self.subTest(kind=kind, band=band, span=span):
                fixed, fresh = soak_report(True), soak_report(False)
                self.assertEqual(fixed["plateau_mib"], 64)
                fixed["plateau_mib"] = fresh["plateau_mib"] = band
                run = fixed if kind == "hot" else fresh
                rows = [w["rss_mib"] for w in run["waves"] if w["kind"] == kind]
                rows[-1][0] += span
                phase = churn.capacity.rss_trend(rows)
                phase["plateau"] = phase["tail_span_mib"] <= band
                run["hot_memory" if kind == "hot" else "memory"] = phase
                self.assertEqual(phase["tail_span_mib"], span)
                result = self.compare(fixed, fresh)
                self.assertEqual(result["both_phases_within_band"], passed)
                self.assertEqual(result["passed"], passed)
                diagnostic = history_pair.compare(fixed, fresh, 3, check_schedule=True)
                self.assertEqual(diagnostic["passed"], span <= band)

    def test_acceptance_needs_completed_stops_and_launches_in_order(self):
        fixed, fresh = soak_report(True), soak_report(False)
        for name in ("fresh_launch", "fresh_stop", "restart_ready", "restart_stop",
                     "late_restart_launch", "late_restart_stop"):
            changed = deepcopy(fixed)
            changed["stages"][name]["completed"] = False
            with self.subTest(name=name), self.assertRaisesRegex(ValueError, name):
                self.compare(changed, fresh)
        stages = deepcopy(fresh["stages"])
        stages["fresh_stop"] = stages.pop("fresh_stop")
        with self.assertRaisesRegex(ValueError, "order"):
            self.compare(fixed, {**fresh, "stages": stages})
        fresh["stages"]["restart_ready"]["elapsed_s"] = -1
        with self.assertRaisesRegex(ValueError, "restart_ready"):
            self.compare(fixed, fresh)
        del fresh["stages"]["restart_ready"]
        with self.assertRaises(ValueError):
            self.compare(fixed, fresh)

    def test_acceptance_checks_audits_by_node_and_generation(self):
        fixed, fresh = soak_report(True), soak_report(False)
        for name in history_pair.AUDITS:
            changed = deepcopy(fixed)
            changed["stages"][name]["pids"].reverse()
            with self.subTest(name=name), self.assertRaisesRegex(ValueError, name):
                self.compare(changed, fresh)
        with self.assertRaises(ValueError):
            self.compare({**fixed, "rss_node_order": ["2", "1", "3"]}, fresh)
        changed = deepcopy(fixed)
        pids = changed["process_generations"]["fresh"]["pids"]
        pids["4"] = pids.pop("3")
        with self.assertRaises(ValueError):
            self.compare(changed, fresh)
        generations = fresh["process_generations"]
        generations["late_restart"]["pids"]["1"] = generations["restart"]["pids"]["1"]
        with self.assertRaisesRegex(ValueError, "late_restarted"):
            history_pair.compare(fixed, fresh, 3, require_both_phases=True)
        fresh["stages"]["late_restarted"]["pids"][0] = 21
        self.assertTrue(self.compare(fixed, fresh)["passed"])  # PID reused after a completed stop.
        for invalid in (0, True, 21.0, 32):
            generations["late_restart"]["pids"]["1"] = invalid
            fresh["stages"]["late_restarted"]["pids"][0] = invalid
            with self.subTest(pid=invalid), self.assertRaises(ValueError):
                self.compare(fixed, fresh)

    def test_missing_process_evidence_is_diagnostic_only(self):
        fixed, fresh = soak_report(True), soak_report(False)
        for key in ("rss_node_order", "process_generations"):
            changed = deepcopy(fresh)
            del changed[key]
            with self.subTest(key=key), self.assertRaises(ValueError):
                self.compare(fixed, changed)
            self.assertTrue(history_pair.compare(fixed, changed, 3)["passed"])
        del fresh["stages"]["restarted"]["pids"]
        with self.assertRaisesRegex(ValueError, "restarted"):
            self.compare(fixed, fresh)

    def test_rejects_bad_population_missing_or_misplaced_probe_and_bad_writes(self):
        fixed, fresh = soak_report(True), soak_report(False)
        for field in ("unique_ids", "acknowledged_points", "fresh_total_ids"):
            with self.subTest(field=field), self.assertRaises(ValueError):
                self.compare({**fixed, field: fixed[field] - 2 * fixed["probe_ids"]}, fresh)
        for old in (fixed, fresh):
            old["planned_points"] -= 2 * old["probe_ids"]
            old["acknowledged_points"] = old["planned_points"]
            old["unique_ids"] -= 2 * old["probe_ids"]
        with self.assertRaisesRegex(ValueError, "identity count"):
            self.compare(fixed, fresh)
        fixed, fresh = soak_report(True), soak_report(False)
        for index, key in [(0, "seconds"), (1, "seconds"), (2, "first"), (2, "acknowledged"),
                           (3, "round_index"), (4, "first"), (4, "value_base"), (4, "start_lag_ms"),
                           (-2, "seconds"), (-1, "acknowledged")]:
            changed = deepcopy(fixed)
            changed["waves"][index][key] += 1
            with self.subTest(index=index, key=key), self.assertRaises(ValueError):
                self.compare(changed, fresh)
        for field in ("waves", "window_probes"):
            changed = deepcopy(fixed)
            changed[field].pop(2)
            with self.subTest(field=field), self.assertRaises(ValueError):
                self.compare(changed, fresh)
        fixed["waves"][2:4] = reversed(fixed["waves"][2:4])
        with self.assertRaises(ValueError):
            self.compare(fixed, fresh)

    def test_rejects_incomplete_expiry_or_audits_despite_passed_flag(self):
        fixed, fresh = soak_report(True), soak_report(False)
        for field, value in (("window", 1), ("first", 0), ("count", 1000.0), ("expired", False),
                             ("injected_at_round", 1), ("expired_at_round", 16), ("after", [0] * 3),
                             ("baseline", [0] * 3), ("before", [30000] * 3),
                             ("expected_expires_unix_s", 0), ("expired_read_start_unix_s", 0),
                             ("sample_unix_s", 0), ("pre_expiry_active_check", {})):
            changed = deepcopy(fresh)
            changed["window_probes"][1][field] = value
            with self.subTest(field=field), self.assertRaises(ValueError):
                self.compare(fixed, changed)
        for name, key, value in (("live", "verified_points", fresh["planned_points"]),
                                 ("restarted", "pairs", 63), ("late_live", "directory", [0] * 3),
                                 ("late_restarted", "maintenance_failed", [0, 1, 0]),
                                 ("live", "bounds_failures_total", [1, 0, 0]),
                                 ("final_probe_expiry", "probes_expired", 2),
                                 ("late_writes", "completed", False)):
            changed = deepcopy(fresh)
            changed["stages"][name][key] = value
            with self.subTest(name=name, key=key), self.assertRaises(ValueError):
                self.compare(fixed, changed)
        for key, value in (("skip_audits", True), ("probe_mode", "quick_expiry_sanity"),
                           ("formal_eligible", False), ("restarts_completed", 1)):
            with self.subTest(key=key), self.assertRaises(ValueError):
                self.compare(fixed, {**fresh, key: value})
        probe = fresh["window_probes"][1]
        probe["pre_expiry_active_check"]["read_end_unix_s"] = probe["expected_expires_unix_s"]
        with self.assertRaisesRegex(ValueError, "pre-expiry"):
            self.compare(fixed, fresh)
        del probe["pre_expiry_active_check"]
        with self.assertRaisesRegex(ValueError, "pre-expiry"):
            history_pair.compare(fixed, fresh, 3)

    def test_real_deadline_miss_or_rss_breach_still_fails(self):
        fixed, fresh = soak_report(True), soak_report(False)
        cold = fresh["waves"][-3]
        cold.update(elapsed_s=60.25, lag_ms=250, missed_deadline=True,
                    wall_unix_s=cold["wall_unix_s"] + 59.25, mono_finish_s=cold["mono_finish_s"] + 59.25)
        fresh["stages"]["soak"]["wall_elapsed_s"] += 0.25
        with self.assertRaises(ValueError):
            self.compare(fixed, fresh)
        fresh.update(within_deadlines=False, overdue_rounds=1)
        result = self.compare(fixed, fresh)
        self.assertFalse(result["passed"])
        self.assertEqual(result["schedule"]["rotating"]["late_periods"], 1)
        fresh = soak_report(False)
        fresh["waves"][-4]["rss_mib"][0] += 65
        rows = [w["rss_mib"] for w in fresh["waves"] if w["kind"] == "hot"]
        fresh["hot_memory"] = churn.capacity.rss_trend(rows)
        fresh["hot_memory"]["plateau"] = False
        self.assertFalse(self.compare(fixed, fresh)["passed"])
        fresh = soak_report(False)
        fresh["waves"][-3]["rss_mib"][0] += 65
        fresh["memory"] = churn.memory_summary(fresh["waves"], fresh["plateau_mib"])
        self.assertFalse(self.compare(fixed, fresh)["passed"])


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

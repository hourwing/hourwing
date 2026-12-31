"""Offline unit & counterexample checks for the slow-disk probe's authoritative plan_id hold."""

import importlib.util
import json
import subprocess
import sys
import tempfile
import unittest
from copy import deepcopy
from pathlib import Path


PROBE_PATH = Path(__file__).with_name("slow-disk-probe.py")
spec = importlib.util.spec_from_file_location("slow_disk_probe", PROBE_PATH)
probe = importlib.util.module_from_spec(spec)
spec.loader.exec_module(probe)


def make_log_id(term=1, node_id=1, index=40):
    return {"leader_id": {"term": term, "node_id": node_id}, "index": index}


def active_plan(
    plan_id,
    node,
    secondaries,
    *,
    primaries=None,
    admitted=None,
    admitted_log_id=None,
    kind="rebalance",
    reason="rebalance",
    legacy_untracked=False,
):
    admitted_ver = plan_id if admitted is None else admitted
    return {
        "plan_id": plan_id,
        "legacy_untracked": legacy_untracked,
        "kind": kind,
        "reason": reason,
        "status": "active",
        "node": node,
        "primaries": list(primaries or []),
        "secondaries": list(secondaries),
        "source_nodes": [1],
        "admitted_catalog_version": admitted_ver,
        "admitted_log_id": make_log_id(index=37) if admitted_log_id is None else admitted_log_id,
    }


def completed_plan(
    plan_id,
    node,
    secondaries,
    *,
    primaries=None,
    admitted=None,
    completed=125,
    kind="rebalance",
    reason="rebalance",
    outcome="completed",
):
    admitted_ver = plan_id if admitted is None else admitted
    return {
        "plan_id": plan_id,
        "kind": kind,
        "reason": reason,
        "outcome": outcome,
        "node": node,
        "primaries": list(primaries or []),
        "secondaries": list(secondaries),
        "source_nodes": [1],
        "admitted_catalog_version": admitted_ver,
        "admitted_log_id": make_log_id(index=37),
        "completed_catalog_version": completed,
        "completed_log_id": make_log_id(index=42),
    }


def status(
    version,
    plan,
    secondary,
    *,
    copying=False,
    migrations=7,
    last_plan_id=112,
    last_completed=None,
    term=1,
    leader=1,
    plan_metadata_present=True,
    plan_catalog_version=None,
    routing_applied_log_id=None,
    plan_applied_log_id=None,
    plan_snapshot_consistent=True,
    tablets=None,
):
    def tablet(tid, primary, backup, epoch, pending=False):
        return dict(
            scope_group=0,
            tablet_id=tid,
            primary_node=primary,
            secondary_node=backup,
            epoch=epoch,
            primary_caught_up=True,
            secondary_caught_up=not pending,
            secondary_backfill_started=pending,
        )

    if tablets is None:
        tablets = [
            tablet(16, 2, secondary, 2 if secondary == 1 else 3, copying),
            tablet(22, 2, secondary, 2 if secondary == 1 else 3, copying),
            tablet(28, 2, secondary, 2 if secondary == 1 else 3, copying),
            tablet(9, 3, 2, 2),
        ]

    default_log = make_log_id(term=term, node_id=leader, index=max(version, 1))
    r_log = default_log if routing_applied_log_id is None else routing_applied_log_id
    p_log = default_log if plan_applied_log_id is None else plan_applied_log_id

    return {
        "raft": {
            "leader": leader,
            "term": term,
            "catalog_version": version,
            "routing_applied_log_id": deepcopy(r_log),
            "plan_metadata_present": plan_metadata_present,
            "plan_catalog_version": version if plan_catalog_version is None else plan_catalog_version,
            "plan_applied_log_id": deepcopy(p_log),
            "plan_snapshot_consistent": plan_snapshot_consistent,
            "expansion": deepcopy(plan),
            "last_plan_id": last_plan_id,
            "last_completed_plan": deepcopy(last_completed),
            "slow_disk": {"migrations_triggered": migrations, "suspect_nodes": [1]},
        },
        "tablets": tablets,
    }


class SlowDiskHoldTest(unittest.TestCase):
    def setUp(self):
        # Checkpoint-independent deterministic plan IDs equal admitted_catalog_version:
        # prior plan admitted at v97 (completed v111); tail plan admitted at v112 (completed v125).
        self.prev_done = completed_plan(97, 3, [7, 10, 13, 19], admitted=97, completed=111)
        self.tail_plan = active_plan(112, 3, [16, 22, 28], admitted=112)
        self.tail_done = completed_plan(112, 3, [16, 22, 28], admitted=112, completed=125)
        self.history = [
            status(111, None, 1, migrations=6, last_plan_id=97, last_completed=self.prev_done),
            status(112, self.tail_plan, 1, migrations=7, last_plan_id=112, last_completed=self.prev_done),
            status(
                115,
                self.tail_plan,
                3,
                copying=True,
                migrations=7,
                last_plan_id=112,
                last_completed=self.prev_done,
            ),
        ]
        self.evac = status(
            121,
            self.tail_plan,
            3,
            copying=False,
            migrations=7,
            last_plan_id=112,
            last_completed=self.prev_done,
        )
        self.clear = status(
            125,
            None,
            3,
            copying=False,
            migrations=7,
            last_plan_id=112,
            last_completed=self.tail_done,
        )

    def hold(self):
        return probe.EvacuationHold(self.history, self.evac, 30.0, 90.0, 4, 300.0)

    def test_v115_to_v121_to_v125_same_plan_id_tail_passes_300s_hold(self):
        hold = self.hold()
        hold.observe(self.evac, 30.2)
        hold.observe(self.evac, 30.3, 0.1)
        hold.observe(self.clear, 31.4, 1.2)
        hold.observe(self.clear, 180.0, 150.0)
        hold.observe(self.clear, 330.2, 300.0, end=True)
        self.assertIsNone(hold.first_violation)
        self.assertEqual(hold.polls, 3)
        self.assertEqual(hold.baseline_plan_id, 112)
        self.assertEqual(hold.first_expansion["expansion"], self.evac["raft"]["expansion"])
        self.assertEqual(hold.first_expansion["elapsed_hold_s"], 0.1)

    def test_no_tail_settled_at_evac_passes_300s_hold(self):
        hold = probe.EvacuationHold([], self.clear, 30.0, 90.0, 4, 300.0)
        hold.observe(self.clear, 31.0, 1.0)
        hold.observe(self.clear, 330.0, 300.0, end=True)
        self.assertIsNone(hold.first_expansion)
        self.assertIsNone(hold.first_violation)
        self.assertEqual(hold.baseline_plan_id, 112)

    def test_same_version_same_counter_new_plan_id_is_rejected(self):
        # Same catalog_version=121, same migrations=7, same node/tablets, but new plan_id=120!
        impostor = active_plan(120, 3, [16, 22, 28], admitted=120)
        bad_evac = status(
            121,
            impostor,
            3,
            migrations=7,
            last_plan_id=120,
            last_completed=self.tail_done,
        )
        hold = probe.EvacuationHold(self.history, bad_evac, 30.0, 90.0, 4, 300.0)
        self.assertIsNotNone(hold.first_violation)
        self.assertEqual(hold.first_violation["reason"], "new or unproven plan")

        hold2 = self.hold()
        hold2.observe(bad_evac, 31.0, 1.0)
        self.assertIsNotNone(hold2.first_violation)
        self.assertEqual(hold2.first_violation["reason"], "new plan admitted during hold")

    def test_missing_or_legacy_untracked_plan_id_is_rejected(self):
        no_plan_id = deepcopy(self.tail_plan)
        no_plan_id.pop("plan_id")
        bad_active = status(121, no_plan_id, 3, migrations=7, last_plan_id=112, last_completed=self.prev_done)
        self.assertFalse(probe.witnessed_final_batch(self.history, bad_active))
        hold_missing_active = probe.EvacuationHold(self.history, bad_active, 30.0, 90.0, 4, 300.0)
        self.assertIsNotNone(hold_missing_active.first_violation)

        untracked = active_plan(112, 3, [16, 22, 28], admitted=112, legacy_untracked=True)
        bad_untracked = status(121, untracked, 3, migrations=7, last_plan_id=112, last_completed=self.prev_done)
        self.assertFalse(probe.witnessed_final_batch(self.history, bad_untracked))

        no_last_id = deepcopy(self.clear)
        no_last_id["raft"].pop("last_plan_id")
        hold_no_last = probe.EvacuationHold([], no_last_id, 30.0, 90.0, 4, 300.0)
        self.assertIsNotNone(hold_no_last.first_violation)
        self.assertEqual(hold_no_last.first_violation["reason"], "missing authoritative plan_id")

    def test_mid_hold_new_plan_or_completed_plan_advance_is_rejected(self):
        hold = probe.EvacuationHold([], self.clear, 30.0, 90.0, 4, 300.0)
        recovery_plan = active_plan(126, 1, [], primaries=[16, 22, 28], admitted=126)
        st_recovery = status(
            126,
            recovery_plan,
            3,
            migrations=7,
            last_plan_id=126,
            last_completed=self.tail_done,
        )
        hold.observe(st_recovery, 60.0, 30.0)
        self.assertIsNotNone(hold.first_violation)
        self.assertEqual(hold.first_violation["reason"], "new plan admitted during hold")

        hold2 = probe.EvacuationHold([], self.clear, 30.0, 90.0, 4, 300.0)
        sneaky_done = completed_plan(126, 2, [9], admitted=126, completed=128)
        st_sneaky = status(
            128,
            None,
            3,
            migrations=7,
            last_plan_id=126,
            last_completed=sneaky_done,
        )
        hold2.observe(st_sneaky, 60.0, 30.0)
        self.assertIsNotNone(hold2.first_violation)
        self.assertEqual(hold2.first_violation["reason"], "new plan admitted during hold")

        hold3 = self.hold()
        hold3.observe(self.clear, 31.0, 1.0)
        hold3.observe(
            status(125, self.tail_plan, 3, migrations=7, last_plan_id=112, last_completed=self.tail_done),
            32.0,
            2.0,
        )
        self.assertIsNotNone(hold3.first_violation)
        self.assertEqual(hold3.first_violation["reason"], "new or unproven plan")

    def test_cancelled_outcome_and_consistency_negatives_are_rejected(self):
        # Cancelled outcome on tail plan must fail completion verification.
        hold = self.hold()
        cancelled = completed_plan(112, 3, [16, 22, 28], admitted=112, completed=125, outcome="cancelled")
        hold.observe(status(125, None, 3, migrations=7, last_plan_id=112, last_completed=cancelled), 31.0, 1.0)
        self.assertIsNotNone(hold.first_violation)
        self.assertEqual(hold.first_violation["reason"], "unverified plan completion")

        # Negative #1: plan_metadata_present == False even if plan_snapshot_consistent were spoofed.
        hold_meta = self.hold()
        no_meta = status(
            121,
            self.tail_plan,
            3,
            migrations=7,
            last_plan_id=112,
            last_completed=self.prev_done,
            plan_metadata_present=False,
            plan_snapshot_consistent=True,
        )
        hold_meta.observe(no_meta, 31.0, 1.0)
        self.assertIsNotNone(hold_meta.first_violation)
        self.assertEqual(hold_meta.first_violation["reason"], "inconsistent plan/routing snapshot")

        # Negative #2: same catalog_version=121 but mismatched applied_log_id index/term.
        hold_log = self.hold()
        mismatched_log = status(
            121,
            self.tail_plan,
            3,
            migrations=7,
            last_plan_id=112,
            last_completed=self.prev_done,
            routing_applied_log_id=make_log_id(term=1, node_id=1, index=40),
            plan_applied_log_id=make_log_id(term=1, node_id=1, index=41),
            plan_snapshot_consistent=True,
        )
        hold_log.observe(mismatched_log, 31.0, 1.0)
        self.assertIsNotNone(hold_log.first_violation)
        self.assertEqual(hold_log.first_violation["reason"], "inconsistent plan/routing snapshot")

        # Negative #3: double-zero catalog_version must fail plan_snapshot_bound.
        zero_st = status(
            0,
            None,
            3,
            migrations=7,
            last_plan_id=112,
            last_completed=self.tail_done,
            plan_catalog_version=0,
            plan_snapshot_consistent=True,
        )
        self.assertFalse(probe.plan_snapshot_bound(zero_st["raft"]))

    def test_write_ledger_rejects_any_non_204_write(self):
        clean = [
            (0.1, 1.2, 204, 0, 0),
            (0.2, 1.5, 204, 1, 0),
        ]
        total, bad = probe.verify_write_ledger(clean)
        self.assertEqual(total, 2)
        self.assertEqual(bad, [])

        dirty = [
            (0.1, 1.2, 204, 0, 0),
            (0.2, 12.0, 503, 1, 0),
            (0.3, 15000.0, -1, 2, 0),
        ]
        total, bad = probe.verify_write_ledger(dirty)
        self.assertEqual(total, 3)
        self.assertEqual(len(bad), 2)
        self.assertEqual([r[2] for r in bad], [503, -1])

    def test_query_range_multiset_catches_duplicates_extra_series_and_label_mismatch(self):
        metric = {"__name__": "w6_sd", "w": "0", "s": "1"}
        expected = [(1798738782000, 0.0), (1798738783000, 1.0)]

        # Exact match passes with 0 missing, 0 extra, 0 malformed.
        exact_res = [{"metric": metric, "values": [[1798738782, "0"], [1798738783, "1"]]}]
        audit = probe.verify_query_range_multiset(metric, expected, exact_res)
        self.assertEqual((audit["checked"], audit["missing"], audit["extra"], audit["malformed"]), (2, 0, 0, 0))

        # Duplicate point at same timestamp (a naive dict overwrite would hide this!).
        dup_res = [
            {
                "metric": metric,
                "values": [[1798738782, "0"], [1798738782, "0"], [1798738783, "1"]],
            }
        ]
        dup_audit = probe.verify_query_range_multiset(metric, expected, dup_res)
        self.assertEqual(dup_audit["missing"], 0)
        self.assertEqual(dup_audit["extra"], 1)

        # Extra second series in result (a naive res[0]-only check would hide this!).
        extra_series_res = [
            {"metric": metric, "values": [[1798738782, "0"], [1798738783, "1"]]},
            {"metric": {"__name__": "w6_sd", "w": "0", "s": "2"}, "values": [[1798738782, "0"]]},
        ]
        extra_audit = probe.verify_query_range_multiset(metric, expected, extra_series_res)
        self.assertEqual(extra_audit["missing"], 0)
        self.assertEqual(extra_audit["extra"], 1)

        # Wrong label on returned series.
        wrong_label_res = [
            {"metric": {"__name__": "w6_sd", "w": "9", "s": "1"}, "values": [[1798738782, "0"], [1798738783, "1"]]}
        ]
        label_audit = probe.verify_query_range_multiset(metric, expected, wrong_label_res)
        self.assertEqual(label_audit["missing"], 2)
        self.assertEqual(label_audit["extra"], 2)

        # Sub-millisecond timestamp drift is flagged as malformed instead of silently rounded.
        drift_res = [{"metric": metric, "values": [[1798738782.0004, "0"], [1798738783, "1"]]}]
        drift_audit = probe.verify_query_range_multiset(metric, expected, drift_res)
        self.assertEqual(drift_audit["malformed"], 1)
        self.assertEqual(drift_audit["missing"], 1)

    def test_unwitnessed_tail_without_prior_history_is_rejected(self):
        for history in ([], [self.history[0]], [self.evac]):
            with self.subTest(length=len(history)):
                hold = probe.EvacuationHold(history, self.evac, 30.0, 90.0, 4, 300.0)
                self.assertIsNotNone(hold.first_violation)

    def test_first_boundary_timed_polls_and_end_all_reject_layout_or_suspect_changes(self):
        for change in (
            lambda s: s["raft"].update(term=3),
            lambda s: s["raft"].update(leader=2),
            lambda s: s["raft"]["slow_disk"].update(migrations_triggered=8),
            lambda s: s["raft"]["slow_disk"].update(migrations_triggered=6),
            lambda s: s["raft"]["slow_disk"].update(suspect_nodes=[]),
            lambda s: s["tablets"][0].update(primary_node=1),
            lambda s: s["tablets"][0].update(secondary_node=1),
            lambda s: s["tablets"][0].update(primary_node=3, secondary_node=2),
            lambda s: s["tablets"][0].update(epoch=9),
            lambda s: s["tablets"][0].update(secondary_caught_up=False),
            lambda s: s["tablets"].pop(),
        ):
            for elapsed in (None, 0.1, 2.0, 300.0):
                with self.subTest(change=change, elapsed=elapsed):
                    hold = self.hold()
                    end = elapsed == 300.0
                    if elapsed in (2.0, 300.0):
                        hold.observe(self.clear, 31.0, 1.0)
                    sample = deepcopy(self.clear if elapsed in (2.0, 300.0) else self.evac)
                    change(sample)
                    hold.observe(sample, 30.0 + (elapsed or 0.0), elapsed, end=end)
                    self.assertIsNotNone(hold.first_violation)
                    self.assertEqual(hold.first_violation["elapsed_hold_s"], elapsed or 0.0)

    def test_deadline_is_not_extended_for_cleanup(self):
        for st in (self.clear, self.evac):
            hold = self.hold()
            hold.observe(st, 90.001, 60.001)
            self.assertIn("deadline", hold.first_violation["reason"])
        late = probe.EvacuationHold([], self.clear, 90.001, 90.0, 4, 300.0)
        self.assertIsNotNone(late.first_violation)
        self.assertIn("deadline", late.first_violation["reason"])
        unfinished = probe.EvacuationHold(self.history, self.evac, 30.0, 400.0, 4, 300.0)
        unfinished.observe(self.evac, 31.0, 1.0)
        unfinished.observe(self.evac, 330.0, 300.0, end=True)
        self.assertIn("did not finish", unfinished.first_violation["reason"])

    def test_short_or_unsampled_hold_cannot_pass_and_cli_exits_nonzero(self):
        for elapsed, sampled in ((299.999, True), (300.0, False)):
            hold = self.hold()
            hold.observe(self.clear, 30.0)
            if sampled:
                hold.observe(self.clear, 31.0, 1.0)
            hold.observe(self.clear, 30.0 + elapsed, elapsed, end=True)
            self.assertIn("incomplete", hold.first_violation["reason"])

        proc = subprocess.run(
            [sys.executable, str(PROBE_PATH), "unused-bin", "--sustained-hold-seconds", "299.999"],
            capture_output=True,
            text=True,
        )
        self.assertNotEqual(proc.returncode, 0)
        self.assertIn("must be >= 300", proc.stderr)

    def test_subprocess_exit_codes_for_positive_and_counterexample_replays(self):
        cases = {
            "positive_v115_v121_v125": (0, self.history, self.evac, [self.evac, self.clear, self.clear], 300.0),
            "counterexample_new_plan_id_same_ver_cnt": (
                1,
                self.history,
                status(121, active_plan(120, 3, [16, 22, 28], admitted=120), 3, migrations=7, last_plan_id=120, last_completed=self.tail_done),
                [self.clear],
                300.0,
            ),
            "counterexample_missing_plan_id": (
                1,
                self.history,
                status(121, {k: v for k, v in self.tail_plan.items() if k != "plan_id"}, 3, migrations=7, last_plan_id=112, last_completed=self.prev_done),
                [self.clear],
                300.0,
            ),
            "counterexample_mid_hold_new_plan": (
                1,
                [],
                self.clear,
                [
                    status(126, active_plan(126, 1, [], primaries=[16], admitted=126), 3, migrations=7, last_plan_id=126, last_completed=self.tail_done),
                    self.clear,
                ],
                300.0,
            ),
            "counterexample_short_hold_299s": (
                1,
                self.history,
                self.evac,
                [self.clear, self.clear],
                299.0,
            ),
        }
        harness = """
import importlib.util, json, sys
from pathlib import Path
payload = json.loads(Path(sys.argv[1]).read_text())
spec = importlib.util.spec_from_file_location("p", payload["probe"])
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)
hold = mod.EvacuationHold(payload["history"], payload["evac"], 30.0, 90.0, 4, 300.0)
polls = payload["polls"]
for i, st in enumerate(polls):
    is_end = (i == len(polls) - 1)
    elapsed = payload["end_elapsed"] if is_end else float(i + 1)
    hold.observe(st, 30.0 + elapsed, elapsed, end=is_end)
assert hold.first_violation is None, f"hold failed: {hold.first_violation}"
"""
        with tempfile.TemporaryDirectory() as tmp:
            for name, (expected_rc, hist, evac, polls, end_elapsed) in cases.items():
                with self.subTest(case=name):
                    data_path = Path(tmp) / f"{name}.json"
                    data_path.write_text(
                        json.dumps(
                            {
                                "probe": str(PROBE_PATH),
                                "history": hist,
                                "evac": evac,
                                "polls": polls,
                                "end_elapsed": end_elapsed,
                            }
                        )
                    )
                    res = subprocess.run(
                        [sys.executable, "-c", harness, str(data_path)],
                        capture_output=True,
                        text=True,
                    )
                    self.assertEqual(
                        res.returncode,
                        expected_rc,
                        f"case {name}: rc={res.returncode} stderr={res.stderr}",
                    )


if __name__ == "__main__":
    unittest.main()

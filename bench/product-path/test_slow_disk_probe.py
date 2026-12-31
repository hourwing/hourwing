"""Offline unit & counterexample checks for the slow-disk probe's authoritative plan_id hold."""

import importlib.util
import io
import json
import subprocess
import sys
import tempfile
import unittest
from contextlib import redirect_stderr
from copy import deepcopy
from pathlib import Path
from unittest.mock import patch


PROBE_PATH = Path(__file__).with_name("slow-disk-probe.py")
spec = importlib.util.spec_from_file_location("slow_disk_probe", PROBE_PATH)
probe = importlib.util.module_from_spec(spec)
spec.loader.exec_module(probe)


def active_plan(plan_id, node, secondaries, *, primaries=None, admitted=16, kind="rebalance", reason="rebalance"):
    return {
        "plan_id": plan_id,
        "kind": kind,
        "reason": reason,
        "status": "active",
        "node": node,
        "primaries": list(primaries or []),
        "secondaries": list(secondaries),
        "source_nodes": [1],
        "admitted_catalog_version": admitted,
    }


def completed_plan(
    plan_id,
    node,
    secondaries,
    *,
    primaries=None,
    admitted=16,
    completed=25,
    kind="rebalance",
    reason="rebalance",
    outcome="completed",
):
    return {
        "plan_id": plan_id,
        "kind": kind,
        "reason": reason,
        "outcome": outcome,
        "node": node,
        "primaries": list(primaries or []),
        "secondaries": list(secondaries),
        "source_nodes": [1],
        "admitted_catalog_version": admitted,
        "completed_catalog_version": completed,
    }


def status(
    version,
    plan,
    secondary,
    *,
    copying=False,
    migrations=7,
    last_plan_id=7,
    last_completed=None,
    term=1,
    leader=1,
    plan_catalog_version=None,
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

    return {
        "raft": {
            "leader": leader,
            "term": term,
            "catalog_version": version,
            "plan_catalog_version": version if plan_catalog_version is None else plan_catalog_version,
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
        self.prev_done = completed_plan(6, 3, [7, 10, 13, 19], admitted=97, completed=111)
        self.tail_plan = active_plan(7, 3, [16, 22, 28], admitted=112)
        self.tail_done = completed_plan(7, 3, [16, 22, 28], admitted=112, completed=125)
        # Replays the real 0485fe3f timeline: v111 -> v112 (admit plan 7) -> v115 (copying)
        # -> v121 (+6: 3P+3S coverage, first evacuated & caught up) -> v125 (3D+F completed).
        self.history = [
            status(111, None, 1, migrations=6, last_plan_id=6, last_completed=self.prev_done),
            status(112, self.tail_plan, 1, migrations=7, last_plan_id=7, last_completed=self.prev_done),
            status(
                115,
                self.tail_plan,
                3,
                copying=True,
                migrations=7,
                last_plan_id=7,
                last_completed=self.prev_done,
            ),
        ]
        self.evac = status(
            121,
            self.tail_plan,
            3,
            copying=False,
            migrations=7,
            last_plan_id=7,
            last_completed=self.prev_done,
        )
        self.clear = status(
            125,
            None,
            3,
            copying=False,
            migrations=7,
            last_plan_id=7,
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
        self.assertEqual(hold.baseline_plan_id, 7)
        self.assertEqual(hold.first_expansion["expansion"], self.evac["raft"]["expansion"])
        self.assertEqual(hold.first_expansion["elapsed_hold_s"], 0.1)

    def test_no_tail_settled_at_evac_passes_300s_hold(self):
        hold = probe.EvacuationHold([], self.clear, 30.0, 90.0, 4, 300.0)
        hold.observe(self.clear, 31.0, 1.0)
        hold.observe(self.clear, 330.0, 300.0, end=True)
        self.assertIsNone(hold.first_expansion)
        self.assertIsNone(hold.first_violation)
        self.assertEqual(hold.baseline_plan_id, 7)

    def test_same_version_same_counter_new_plan_id_is_rejected(self):
        # Same catalog_version=121, same migrations=7, same node/tablets, but new plan_id=8!
        impostor = active_plan(8, 3, [16, 22, 28], admitted=112)
        bad_evac = status(
            121,
            impostor,
            3,
            migrations=7,
            last_plan_id=8,
            last_completed=self.tail_done,
        )
        hold = probe.EvacuationHold(self.history, bad_evac, 30.0, 90.0, 4, 300.0)
        self.assertIsNotNone(hold.first_violation)
        self.assertEqual(hold.first_violation["reason"], "new or unproven plan")

        # Mid-tail replacement with new plan_id=8 at same version & counter.
        hold2 = self.hold()
        hold2.observe(bad_evac, 31.0, 1.0)
        self.assertIsNotNone(hold2.first_violation)
        self.assertEqual(hold2.first_violation["reason"], "new plan admitted during hold")

    def test_missing_plan_id_or_last_plan_id_is_rejected(self):
        no_plan_id = deepcopy(self.tail_plan)
        no_plan_id.pop("plan_id")
        bad_active = status(121, no_plan_id, 3, migrations=7, last_plan_id=7, last_completed=self.prev_done)
        self.assertFalse(probe.witnessed_final_batch(self.history, bad_active))
        hold_missing_active = probe.EvacuationHold(self.history, bad_active, 30.0, 90.0, 4, 300.0)
        self.assertIsNotNone(hold_missing_active.first_violation)

        null_plan_id = deepcopy(self.tail_plan)
        null_plan_id["plan_id"] = None
        bad_null = status(121, null_plan_id, 3, migrations=7, last_plan_id=7, last_completed=self.prev_done)
        self.assertFalse(probe.witnessed_final_batch(self.history, bad_null))

        no_last_id = deepcopy(self.clear)
        no_last_id["raft"].pop("last_plan_id")
        hold_no_last = probe.EvacuationHold([], no_last_id, 30.0, 90.0, 4, 300.0)
        self.assertIsNotNone(hold_no_last.first_violation)
        self.assertEqual(hold_no_last.first_violation["reason"], "missing authoritative plan_id")

    def test_mid_hold_new_plan_or_completed_plan_advance_is_rejected(self):
        # Case A: live plan appears mid-hold even at same version and migration count (#452->#453).
        hold = probe.EvacuationHold([], self.clear, 30.0, 90.0, 4, 300.0)
        recovery_plan = active_plan(8, 1, [], primaries=[16, 22, 28], admitted=125)
        st_recovery = status(
            125,
            recovery_plan,
            3,
            migrations=7,
            last_plan_id=8,
            last_completed=self.tail_done,
        )
        hold.observe(st_recovery, 60.0, 30.0)
        self.assertIsNotNone(hold.first_violation)
        self.assertEqual(hold.first_violation["reason"], "new plan admitted during hold")

        # Case B: new plan starts & completes between two polls (expansion is None both times,
        # but last_plan_id and last_completed_plan.plan_id advance from 7 -> 8).
        hold2 = probe.EvacuationHold([], self.clear, 30.0, 90.0, 4, 300.0)
        sneaky_done = completed_plan(8, 2, [9], admitted=126, completed=128)
        st_sneaky = status(
            128,
            None,
            3,
            migrations=7,
            last_plan_id=8,
            last_completed=sneaky_done,
        )
        hold2.observe(st_sneaky, 60.0, 30.0)
        self.assertIsNotNone(hold2.first_violation)
        self.assertEqual(hold2.first_violation["reason"], "new plan admitted during hold")

        # Case C: expansion reappears with old plan_id=7 after plan 7 already settled.
        hold3 = self.hold()
        hold3.observe(self.clear, 31.0, 1.0)
        hold3.observe(
            status(125, self.tail_plan, 3, migrations=7, last_plan_id=7, last_completed=self.tail_done),
            32.0,
            2.0,
        )
        self.assertIsNotNone(hold3.first_violation)
        self.assertEqual(hold3.first_violation["reason"], "new or unproven plan")

    def test_cancelled_outcome_or_inconsistent_snapshot_is_rejected(self):
        # Cancelled outcome on tail plan must fail completion verification.
        hold = self.hold()
        cancelled = completed_plan(7, 3, [16, 22, 28], admitted=112, completed=125, outcome="cancelled")
        hold.observe(status(125, None, 3, migrations=7, last_plan_id=7, last_completed=cancelled), 31.0, 1.0)
        self.assertIsNotNone(hold.first_violation)
        self.assertEqual(hold.first_violation["reason"], "unverified plan completion")

        # Cross-version routing/plan mismatch must fail immediately.
        hold2 = self.hold()
        mismatched = status(
            121,
            self.tail_plan,
            3,
            migrations=7,
            last_plan_id=7,
            last_completed=self.prev_done,
            plan_catalog_version=125,
            plan_snapshot_consistent=False,
        )
        hold2.observe(mismatched, 31.0, 1.0)
        self.assertIsNotNone(hold2.first_violation)
        self.assertEqual(hold2.first_violation["reason"], "inconsistent plan/routing snapshot")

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
        # Verify end-to-end exit code 0 on positive replay and non-zero on each strict counterexample.
        cases = {
            "positive_v115_v121_v125": (0, self.history, self.evac, [self.evac, self.clear, self.clear], 300.0),
            "counterexample_new_plan_id_same_ver_cnt": (
                1,
                self.history,
                status(121, active_plan(8, 3, [16, 22, 28], admitted=112), 3, migrations=7, last_plan_id=8, last_completed=self.tail_done),
                [self.clear],
                300.0,
            ),
            "counterexample_missing_plan_id": (
                1,
                self.history,
                status(121, {k: v for k, v in self.tail_plan.items() if k != "plan_id"}, 3, migrations=7, last_plan_id=7, last_completed=self.prev_done),
                [self.clear],
                300.0,
            ),
            "counterexample_mid_hold_new_plan": (
                1,
                [],
                self.clear,
                [
                    status(125, active_plan(8, 1, [], primaries=[16], admitted=125), 3, migrations=7, last_plan_id=8, last_completed=self.tail_done),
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

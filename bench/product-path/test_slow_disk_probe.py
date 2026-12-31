"""Offline checks of the slow-disk probe's evacuation/hold boundary."""

import importlib.util
import io
import sys
import unittest
from contextlib import redirect_stderr
from copy import deepcopy
from pathlib import Path
from unittest.mock import patch


spec = importlib.util.spec_from_file_location(
    "slow_disk_probe", Path(__file__).with_name("slow-disk-probe.py")
)
probe = importlib.util.module_from_spec(spec)
spec.loader.exec_module(probe)


def status(version, plan, secondary, *, copying=False, migrations=4):
    def tablet(tid, primary, backup, epoch, pending=False):
        return dict(
            scope_group=0, tablet_id=tid, primary_node=primary, secondary_node=backup, epoch=epoch,
            primary_caught_up=True, secondary_caught_up=not pending, secondary_backfill_started=pending,
        )

    return {
        "raft": {
            "leader": 1, "term": 2, "catalog_version": version, "expansion": deepcopy(plan),
            "slow_disk": {"migrations_triggered": migrations, "suspect_nodes": [1]},
        },
        "tablets": [
            tablet(3, 2, secondary, 5 if secondary == 1 else 6, copying),
            tablet(8, 2, secondary, 7 if secondary == 1 else 8, copying),
            tablet(9, 3, 2, 4),
        ],
    }


class SlowDiskHoldTest(unittest.TestCase):
    def setUp(self):
        plan = dict(kind="rebalance", node=3, primaries=[], secondaries=[3, 8])
        self.history = [
            status(15, None, 1, migrations=3),
            status(16, plan, 1),
            status(18, plan, 3, copying=True),
            status(20, plan, 3, copying=True),
        ]
        self.evac = status(22, plan, 3)
        self.clear = status(25, None, 3)

    def hold(self):
        return probe.EvacuationHold(self.history, self.evac, 30, 90, 3, 300)

    def test_completed_batch_remains_visible_at_first_poll(self):
        hold = self.hold()
        hold.observe(self.evac, 30.2)
        hold.observe(self.evac, 30.3, 0.1)
        hold.observe(self.clear, 31.4, 1.2)
        hold.observe(self.clear, 330.2, 300, end=True)
        self.assertIsNone(hold.first_violation)
        self.assertEqual(hold.polls, 2)
        self.assertEqual(hold.first_expansion["expansion"], self.evac["raft"]["expansion"])
        self.assertEqual(hold.first_expansion["elapsed_hold_s"], 0.1)

    def test_no_tail_needs_no_exception(self):
        hold = probe.EvacuationHold([], self.clear, 30, 90, 3, 300)
        hold.observe(self.clear, 31, 1)
        hold.observe(self.clear, 330, 300, end=True)
        self.assertIsNone(hold.first_expansion)
        self.assertIsNone(hold.first_violation)

    def test_recovery_plan_can_start_without_catalog_or_counter_change(self):
        # Projected leader fields from consecutive live recovery responses.
        # Check the plan directly, independently of the cleared suspicion.
        before = dict(leader=1, term=1, catalog_version=125, expansion=None,
                      slow_disk=dict(evacuating_nodes=[], migrations_triggered=7, suspect_nodes=[]))
        after = dict(before, expansion=dict(kind="rebalance", node=1, secondaries=[],
                                           primaries=[1, 2, 4, 5, 7, 10, 13, 14, 19, 29, 32]))
        cleared = status(125, None, 3, migrations=7)
        cleared["raft"]["term"] = 1
        hold = probe.EvacuationHold([], cleared, 30, 90, 3, 300)
        self.assertIsNone(hold.first_violation)
        self.assertIsNone(hold.check_plan(before, 31))
        self.assertEqual(hold.check_plan(after, 32), "new or unproven plan")

    def test_equal_plan_without_admission_copy_and_coverage_is_not_proof(self):
        for history in ([], self.history[1:], self.history[:2], [self.evac] * 3):
            with self.subTest(length=len(history)):
                hold = probe.EvacuationHold(history, self.evac, 30, 90, 3, 300)
                self.assertIsNotNone(hold.first_violation)

    def test_broken_history_cannot_certify_a_tail(self):
        for index, change in (
            (0, lambda s: s["raft"].update(term=1)),
            (1, lambda s: s["raft"].update(leader=2)),
            (1, lambda s: s["raft"]["slow_disk"].update(migrations_triggered=3)),
            (1, lambda s: s["raft"].update(catalog_version=15)),
            (2, lambda s: s["raft"].update(expansion=None)),
            (2, lambda s: s["tablets"][0].update(epoch=9)),
            (2, lambda s: s["tablets"][0].update(secondary_backfill_started=False)),
            (3, lambda s: s["raft"].update(catalog_version=19)),
        ):
            with self.subTest(index=index, change=change):
                history = deepcopy(self.history)
                change(history[index])
                self.assertFalse(probe.witnessed_final_batch(history, self.evac))

    def test_no_replacement_reappearance_or_unexplained_version(self):
        for version, plan in (
            (22, dict(kind="expansion", node=4, primaries=[3], secondaries=[8])),
            (22, dict(kind="rebalance", node=3, primaries=[], secondaries=[8])),
            (21, self.evac["raft"]["expansion"]),
            (25, self.evac["raft"]["expansion"]),
            (24, None),
            (26, None),
        ):
            with self.subTest(version=version, plan=plan):
                hold = self.hold()
                hold.observe(status(version, plan, 3), 31, 1)
                self.assertIsNotNone(hold.first_violation)
        hold = self.hold()
        hold.observe(self.clear, 31, 1)
        hold.observe(status(25, self.evac["raft"]["expansion"], 3), 32, 2)
        self.assertEqual(hold.first_violation["elapsed_hold_s"], 2)

    def test_first_boundary_timed_polls_and_end_all_reject_changes(self):
        for change in (
            lambda s: s["raft"].update(term=3),
            lambda s: s["raft"].update(leader=2),
            lambda s: s["raft"]["slow_disk"].update(migrations_triggered=5),
            lambda s: s["raft"]["slow_disk"].update(migrations_triggered=3),
            lambda s: s["raft"]["slow_disk"].update(suspect_nodes=[]),
            lambda s: s["tablets"][0].update(primary_node=1),
            lambda s: s["tablets"][0].update(secondary_node=1),
            lambda s: s["tablets"][0].update(primary_node=3, secondary_node=2),
            lambda s: s["tablets"][0].update(epoch=7),
            lambda s: s["tablets"][0].update(secondary_caught_up=False),
            lambda s: s["tablets"].pop(),
        ):
            for elapsed in (None, 0.1, 2, 300):
                with self.subTest(change=change, elapsed=elapsed):
                    hold = self.hold()
                    end = elapsed == 300
                    if elapsed in (2, 300):
                        hold.observe(self.clear, 31, 1)
                    sample = deepcopy(self.clear if elapsed in (2, 300) else self.evac)
                    change(sample)
                    hold.observe(sample, 30 + (elapsed or 0), elapsed, end=end)
                    self.assertIsNotNone(hold.first_violation)
                    self.assertEqual(hold.first_violation["elapsed_hold_s"], elapsed or 0)

    def test_first_failure_cannot_be_reset_by_second_read_or_later_success(self):
        no_migration = status(25, None, 3, migrations=0)
        initial = probe.EvacuationHold([], no_migration, 30, 90, 3, 300)
        self.assertIsNotNone(initial.first_violation)
        hold = self.hold()
        hold.observe(status(25, None, 3, migrations=5), 31)
        hold.observe(self.clear, 32, 1)
        hold.observe(self.clear, 331, 300, end=True)
        self.assertEqual(hold.first_violation["migrations_at_evac"], 4)
        self.assertEqual(hold.first_violation["migrations_triggered"], 5)

    def test_deadline_is_not_extended_for_cleanup(self):
        for st in (self.clear, self.evac):
            hold = self.hold()
            hold.observe(st, 90.001, 60.001)
            self.assertIn("deadline", hold.first_violation["reason"])
        late = probe.EvacuationHold([], self.clear, 90.001, 90, 3, 300)
        self.assertIsNotNone(late.first_violation)
        unfinished = probe.EvacuationHold(self.history, self.evac, 30, 400, 3, 300)
        unfinished.observe(self.evac, 31, 1)
        unfinished.observe(self.evac, 330, 300, end=True)
        self.assertIn("did not finish", unfinished.first_violation["reason"])

    def test_short_or_unsampled_hold_cannot_pass(self):
        for elapsed, sampled in ((299.999, True), (300, False)):
            hold = self.hold()
            hold.observe(self.clear, 30)
            if sampled:
                hold.observe(self.clear, 31, 1)
            hold.observe(self.clear, 30 + elapsed, elapsed, end=True)
            self.assertIn("incomplete", hold.first_violation["reason"])
        argv = ["probe", "unused", "--sustained-hold-seconds", "299.999"]
        with patch.object(sys, "argv", argv), patch.object(probe, "run") as run, redirect_stderr(
            io.StringIO()
        ):
            with self.assertRaises(SystemExit) as error:
                probe.main()
            self.assertEqual(error.exception.code, 2)
            run.assert_not_called()


if __name__ == "__main__":
    unittest.main()

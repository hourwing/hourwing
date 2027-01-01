"""Offline unit & counterexample checks for the slow-disk probe's authoritative plan_id hold."""

import importlib.util
import json
import subprocess
import sys
import tempfile
import unittest
from copy import deepcopy
from pathlib import Path
from unittest.mock import patch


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
        "replication_factor": 2,
        "raft": {
            "leader": leader,
            "plan_source_node": leader,
            "plan_history": [] if last_completed is None else [deepcopy(last_completed)],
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

    def test_query_range_multiset_rejects_empty_extra_series_and_json_booleans(self):
        metric = {"__name__": "w6_sd", "w": "0", "s": "1"}
        expected = [(1798738782000, 0.0), (1798738783000, 1.0)]

        # Extra series with empty values must be flagged as malformed/unexpected_series.
        empty_extra_res = [
            {"metric": metric, "values": [[1798738782, "0"], [1798738783, "1"]]},
            {"metric": {"w": "other"}, "values": []},
        ]
        empty_extra = probe.verify_query_range_multiset(metric, expected, empty_extra_res)
        self.assertEqual(empty_extra["unexpected_series"], 1)
        self.assertGreaterEqual(empty_extra["malformed"], 1)

        # Duplicate series object for the same metric with empty values must be flagged as malformed.
        dup_series_res = [
            {"metric": metric, "values": [[1798738782, "0"], [1798738783, "1"]]},
            {"metric": metric, "values": []},
        ]
        dup_series = probe.verify_query_range_multiset(metric, expected, dup_series_res)
        self.assertGreaterEqual(dup_series["malformed"], 1)

        # JSON booleans (`True` == 1, `False` == 0) must be strictly rejected before float conversion.
        bool_val_res = [{"metric": metric, "values": [[1798738782, False], [1798738783, True]]}]
        bool_val = probe.verify_query_range_multiset(metric, expected, bool_val_res)
        self.assertEqual(bool_val["malformed"], 2)
        self.assertEqual(bool_val["missing"], 2)

        bool_ts_res = [{"metric": metric, "values": [[True, "0"], [1798738783, "1"]]}]
        bool_ts = probe.verify_query_range_multiset(metric, expected, bool_ts_res)
        self.assertEqual(bool_ts["malformed"], 1)
        self.assertEqual(bool_ts["missing"], 1)

    def test_forged_out_of_bounds_plan_log_ids_and_missing_legacy_flag_are_rejected(self):
        # 1. Forged active plan admitted_log_id.index > applied_log_id.index (e.g. 136 vs 39).
        bad_active = active_plan(
            112,
            3,
            [16, 22, 28],
            admitted=112,
            admitted_log_id=make_log_id(index=136),
        )
        evac_bad_adm = status(
            121,
            bad_active,
            3,
            migrations=7,
            last_plan_id=112,
            last_completed=self.prev_done,
            routing_applied_log_id=make_log_id(index=39),
            plan_applied_log_id=make_log_id(index=39),
        )
        self.assertFalse(probe.valid_active_plan(bad_active, evac_bad_adm["raft"]))
        hold_bad_adm = probe.EvacuationHold(self.history, evac_bad_adm, 30.0, 90.0, 4, 300.0)
        self.assertIsNotNone(hold_bad_adm.first_violation)

        # 2. Active plan missing `legacy_untracked` (must strictly be False, not merely != True).
        missing_legacy = deepcopy(self.tail_plan)
        missing_legacy.pop("legacy_untracked")
        self.assertFalse(probe.valid_active_plan(missing_legacy, self.evac["raft"]))
        none_legacy = deepcopy(self.tail_plan)
        none_legacy["legacy_untracked"] = None
        self.assertFalse(probe.valid_active_plan(none_legacy, self.evac["raft"]))

        # 3. Forged completed_log_id.index > applied_log_id.index (e.g. 141 vs 41).
        forged_done = deepcopy(self.tail_done)
        forged_done["completed_log_id"] = make_log_id(index=141)
        clear_forged_done = status(
            125,
            None,
            3,
            migrations=7,
            last_plan_id=112,
            last_completed=forged_done,
            routing_applied_log_id=make_log_id(index=41),
            plan_applied_log_id=make_log_id(index=41),
        )
        self.assertFalse(
            probe.valid_completed_plan(
                forged_done,
                112,
                applied_log_id=clear_forged_done["raft"]["plan_applied_log_id"],
            )
        )
        hold_forged_done = self.hold()
        hold_forged_done.observe(clear_forged_done, 31.0, 1.0)
        self.assertIsNotNone(hold_forged_done.first_violation)
        self.assertEqual(hold_forged_done.first_violation["reason"], "inconsistent plan/routing snapshot")

        # 4. Inverted admitted_log_id > completed_log_id on completed plan.
        inverted_done = deepcopy(self.tail_done)
        inverted_done["admitted_log_id"] = make_log_id(index=45)
        inverted_done["completed_log_id"] = make_log_id(index=42)
        self.assertFalse(
            probe.valid_completed_plan(
                inverted_done,
                112,
                applied_log_id=make_log_id(index=125),
            )
        )

        # 5. Out-of-bounds plan_history LogId rejected by plan_snapshot_bound.
        bad_hist_st = deepcopy(self.clear)
        bad_hist_st["raft"]["plan_history"] = [forged_done]
        bad_hist_st["raft"]["routing_applied_log_id"] = make_log_id(index=41)
        bad_hist_st["raft"]["plan_applied_log_id"] = make_log_id(index=41)
        self.assertFalse(probe.plan_snapshot_bound(bad_hist_st["raft"]))

    def test_settled_record_matches_history_and_first_completion(self):
        for tail in (True, False):
            for drift in ("record", "history", "both", "missing"):
                with self.subTest(tail=tail, drift=drift):
                    hold = self.hold() if tail else probe.EvacuationHold([], self.clear, 30, 90, 4, 300)
                    hold.observe(self.clear, 31, 1)
                    self.assertIsNone(hold.first_violation)
                    sample = deepcopy(self.clear)
                    raft = sample["raft"]
                    if drift in ("record", "both"):
                        raft["last_completed_plan"]["admitted_log_id"]["index"] -= 1
                    if drift in ("history", "both"):
                        raft["plan_history"][-1]["admitted_log_id"]["index"] -= 1
                    if drift == "missing":
                        raft.pop("plan_history")
                    hold.observe(sample, 330, 300, end=True)
                    self.assertIsNotNone(hold.first_violation)

    def test_snapshot_checks_source_term_and_log_id_domain(self):
        for node in (0, True, 4, 2**64):
            self.assertFalse(probe.valid_log_id(make_log_id(node_id=node)))
            self.assertFalse(probe.valid_plan_nodes(dict(self.tail_done, source_nodes=[node])))
        self.assertFalse(probe.valid_log_id(make_log_id(index=2**64)))
        self.assertFalse(probe.valid_log_id(make_log_id(term=2**64)))
        self.assertFalse(probe.log_id_le(make_log_id(node_id=2), make_log_id(index=41)))
        for source, term, node in ((2, 1, 1), (True, 1, 1), (1, 2, 1), (1, 1, 2)):
            with self.subTest(source=source, term=term, node=node):
                raft = deepcopy(self.clear["raft"])
                raft["plan_source_node"] = source
                for key in ("plan_applied_log_id", "routing_applied_log_id"):
                    raft[key] = make_log_id(term, node, index=126)
                self.assertFalse(probe.plan_snapshot_bound(raft))

    def test_recovery_requires_complete_rf2_and_on_time_observation(self):
        good = deepcopy(self.clear)
        good["raft"]["slow_disk"]["suspect_nodes"] = []
        for t, p, s in zip(good["tablets"], (1, 2, 3, 1), (2, 3, 1, 3)):
            t.update(primary_node=p, secondary_node=s)
        baseline = probe.routing_keys(good, 4)
        self.assertEqual(baseline, {16: 0, 22: 0, 28: 0, 9: 0})

        def elapsed(first, final, received):
            with patch.object(probe, "get_status", side_effect=[first, final]), patch.object(
                probe.time, "monotonic", side_effect=[10, 129.5, 10 + received]
            ):
                return probe.wait_for_recovery(1, baseline, 120)[0]

        self.assertEqual(elapsed(good, good, 120), 120)
        self.assertIsNone(elapsed(good, good, 120.001))
        self.assertIsNone(elapsed(good, good, 121))
        for change in (
            lambda st: st.update(tablets=[]),
            lambda st: st.update(replication_factor=1),
            lambda st: st["tablets"][0].update(tablet_id=22),
            lambda st: st["tablets"][0].update(tablet_id=17),
            lambda st: st["tablets"][0].update(scope_group=1),
            lambda st: st["tablets"][0].update(primary_node=True),
            lambda st: st["tablets"][0].update(primary_node=4),
            lambda st: st["tablets"][0].update(secondary_node=1),
            lambda st: st["tablets"][0].update(epoch=0),
            lambda st: st["raft"].update(plan_source_node=2),
            lambda st: st["raft"].update(plan_snapshot_consistent=False),
            lambda st: st["raft"]["slow_disk"].pop("suspect_nodes"),
        ):
            with self.subTest(line=change.__code__.co_firstlineno):
                bad = deepcopy(good)
                change(bad)
                self.assertIsNone(elapsed(bad, good, 10))
                self.assertIsNone(elapsed(good, bad, 10))
        for key in ("primary_caught_up", "secondary_caught_up"):
            bad = deepcopy(good)
            bad["tablets"][0][key] = 1
            self.assertIsNone(elapsed(good, bad, 10))

    def test_query_range_rejects_numeric_label_matching_string(self):
        audit = probe.verify_query_range_multiset(
            {"w": "0"}, [(1000, 0)], [{"metric": {"w": 0}, "values": [[1, "0"]]}]
        )
        self.assertEqual(audit["malformed"], 1)
        self.assertEqual(audit["missing"], 1)

    def test_truncated_503_incomplete_read_fails_in_normal_and_optimized_mode(self):
        # Reproduce a real http.client.HTTPResponse decoding a truncated 503 (`IncompleteRead`,
        # which is NOT an OSError) as well as a complete 503, verifying `probe.run()` hard-fails
        # under BOTH `python3` and `python3 -O`.
        harness = """
import argparse, http.client, importlib.util, io, json, sys, tempfile
from pathlib import Path

mode = sys.argv[1]
probe_path = Path(sys.argv[2])
spec = importlib.util.spec_from_file_location("p_run", probe_path)
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)

class _BytesSock:
    def __init__(self, raw):
        self._buf = io.BytesIO(raw)
    def makefile(self, *_a, **_kw):
        return self._buf

def truncated_503():
    resp = http.client.HTTPResponse(_BytesSock(b"HTTP/1.1 503 Service Unavailable\\r\\nContent-Length: 1\\r\\n\\r\\n"))
    resp.begin()
    return resp.status, resp.read()

log_id = {"leader_id": {"term": 1, "node_id": 1}, "index": 41}
done = {
    "plan_id": 112, "kind": "rebalance", "reason": "rebalance", "outcome": "completed",
    "node": 3, "primaries": [], "secondaries": [16], "source_nodes": [1],
    "admitted_catalog_version": 112, "admitted_log_id": {"leader_id": {"term": 1, "node_id": 1}, "index": 36},
    "completed_catalog_version": 125, "completed_log_id": log_id,
}
def mk_tab(tid, p, s, epoch=2):
    return {
        "scope_group": 0, "tablet_id": tid, "primary_node": p, "secondary_node": s,
        "epoch": epoch, "primary_caught_up": True, "secondary_caught_up": True,
        "secondary_backfill_started": False,
    }
balanced = [mk_tab(3, 1, 2), mk_tab(1, 2, 3), mk_tab(2, 3, 1)]
evacuated = [mk_tab(3, 2, 3, 3), mk_tab(1, 2, 3, 3), mk_tab(2, 3, 2, 3)]
def mk_st(tabs, suspects):
    return {
        "replication_factor": 2,
        "raft": {
            "plan_source_node": 1, "plan_history": [done],
            "leader": 1, "term": 1, "catalog_version": 125,
            "routing_applied_log_id": log_id, "plan_metadata_present": True,
            "plan_catalog_version": 125, "plan_applied_log_id": log_id,
            "plan_snapshot_consistent": True, "expansion": None,
            "last_plan_id": 112, "last_completed_plan": done,
            "slow_disk": {"migrations_triggered": 7, "suspect_nodes": suspects},
        },
        "tablets": tabs,
    }

class _DummyProc:
    def terminate(self): pass
    def wait(self, timeout=None): return 0
    def kill(self): pass

def fake_create(work, **_kw):
    (work / "layout.json").write_text(json.dumps({"http": {"1": 1, "2": 2, "3": 3}}))
    (work / "cluster.json").write_text("{}")

mod.ql.Cluster.create = staticmethod(fake_create)
mod.subprocess.run = lambda *a, **kw: None
mod.subprocess.Popen = lambda *a, **kw: _DummyProc()
mod.subprocess.check_output = lambda *a, **kw: "deadbeef  bin\\n"
mod.time.sleep = lambda _s: None

t_state = [0.0]
def fake_mono():
    t_state[0] += 0.5
    return t_state[0]
mod.time.monotonic = fake_mono

phase = {"healed": False}
def fake_get(_port, path, timeout=5):
    if path == "/-/ready":
        return 200, b"ok"
    if path == "/api/v1/status/cluster":
        if phase["healed"]:
            return 200, json.dumps({"data": mk_st(balanced, [])}).encode()
        return 200, json.dumps({"data": mk_st(evacuated, [1])}).encode()
    return 200, json.dumps({"status": "success", "data": {"result": []}}).encode()

def fake_post(_port, _path, body, timeout=10):
    if body == mod.write_payload([]):
        return 204, b""
    if mode == "truncated_503":
        return truncated_503()
    if mode == "full_503":
        return 503, b"x"
    raise AssertionError(f"unknown mode {mode}")

mod.ql.get = fake_get
mod.ql.post = fake_post

orig_write_text = Path.write_text
def hooked_write_text(self, text, *a, **kw):
    if self.name == "node1-delay-ms" and text == "0" and t_state[0] > 5.0:
        phase["healed"] = True
    return orig_write_text(self, text, *a, **kw)
Path.write_text = hooked_write_text

with tempfile.TemporaryDirectory() as td:
    work = Path(td)
    dummy_bin = work / "hourwing"
    dummy_bin.write_bytes(b"")
    args = argparse.Namespace(
        binary=dummy_bin, delay_ms=85, tablets=3, writers=1, series_per_writer=1,
        baseline_seconds=0.1, sustained_hold_seconds=1.0, evac_timeout=20.0,
        rebalance_timeout=20.0, out=None,
    )
    mod.run(args, work)
"""
        for opt_flag in ([], ["-O"]):
            for mode in ("truncated_503", "full_503"):
                with self.subTest(opt=opt_flag, mode=mode):
                    res = subprocess.run(
                        [sys.executable, *opt_flag, "-B", "-c", harness, mode, str(PROBE_PATH)],
                        capture_output=True,
                        text=True,
                    )
                    self.assertNotEqual(
                        res.returncode,
                        0,
                        f"expected hard failure for opt={opt_flag} mode={mode}; stdout={res.stdout} stderr={res.stderr}",
                    )
                    if mode == "truncated_503":
                        self.assertIn("IncompleteRead", res.stderr)
                    else:
                        self.assertIn("non-204", res.stderr)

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
if hold.first_violation is not None:
    raise SystemExit(f"hold failed: {hold.first_violation}")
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

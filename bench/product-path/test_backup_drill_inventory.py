# SPDX-License-Identifier: Apache-2.0
"""Offline cleanup observations with real V2 directories and both inventory tools."""

import hashlib
import importlib.util
import json
from pathlib import Path
import sys
import tempfile
import time
import unittest


spec = importlib.util.spec_from_file_location("drill", Path(__file__).with_name("online-backup-drill.py"))
drill = importlib.util.module_from_spec(spec)
spec.loader.exec_module(drill)
previous = sys.path[:]
try:
    sys.path.insert(0, str(drill.CLI.parent))
    from test_online_backup import _make_v2_fixture
finally:
    sys.path[:] = previous


class BackupDrillInventory(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.work = Path(tmp.name).resolve()
        self.out = self.work / "evidence"
        self.out.mkdir(mode=0o700)
        self.runbook = drill.Drill(None, self.work, self.out, {}, check_cleanup_inventory=True)
        self.check = self.runbook.report["cleanup_inventory"]
        receipt, self.r, self.doc, sources, _ = _make_v2_fixture(self.work)
        drill.retain(self.runbook.receipt, receipt.read_bytes())
        self.cut = self.doc["cut_id"]
        self.roots = {}
        for node, snapshot in sources.items():
            root = self.work / "source" / f"data-{node}" / "backups-v2"
            root.mkdir(parents=True)
            # Deliberately leave snapshot_dir in the receipt pointing elsewhere.
            snapshot.rename(root / self.cut)
            self.roots[node] = root

    def move_out(self, *nodes):
        for node in nodes:
            (self.roots[node] / self.cut).rename(self.work / f"removed-{node}")

    def comparison(self):
        return json.loads((self.out / self.check["comparison"]).read_bytes())

    def assert_uncovered(self):
        self.assertFalse(self.check["covered"])
        self.assertEqual(self.runbook.drill_verdict("covered"), "incomplete")
        self.assertEqual(self.runbook.report["audit_verdict"], "covered")
        self.assertEqual(self.runbook.drill_verdict("violation"), "violation")

    def test_default_does_not_collect_or_change_verdict(self):
        runbook = drill.Drill(None, self.work, self.out, {})
        with runbook.cleanup_inventory(self.r):
            self.move_out(1, 2, 3)
        self.assertEqual(runbook.drill_verdict("covered"), "covered")
        self.assertEqual(runbook.report, {})
        self.assertEqual(list(self.out.iterdir()), [runbook.receipt])

    def test_same_receipt_three_transitions_private_replayable_reports(self):
        with self.runbook.cleanup_inventory(self.r):
            start = time.monotonic_ns()
            self.move_out(1, 2, 3)
            end = time.monotonic_ns()
        self.assertLessEqual(self.check["before"]["completed_ns"], start)
        self.assertLessEqual(end, self.check["after"]["start_ns"])
        self.assertTrue(self.check["covered"])
        self.assertEqual(self.runbook.drill_verdict("covered"), "covered")
        self.assertEqual(self.runbook.drill_verdict("incomplete"), "incomplete")
        result = self.comparison()
        self.assertTrue(result["strict_receipt_binding"])
        self.assertEqual(result["receipt"]["receipt_sha256"], self.r)
        self.assertEqual(result["comparison_summary"]["complete_to_absent_node_ids"], [1, 2, 3])
        self.assertEqual(result["comparison_summary"]["after_trash_residual_node_ids"], [])
        self.assertFalse(result["restore_verified"])
        self.assertFalse(result["cleanup_authorized"])
        for phase, state in (("before", "complete"), ("after", "missing")):
            self.assertTrue(self.check[phase]["reports_match"])
            for node in (1, 2, 3):
                raw = (self.out / f"inventory-{phase}-{node}.json").read_bytes()
                reading = json.loads(raw)
                self.assertEqual(reading["node_id"], node)
                self.assertTrue(reading["scan_complete"])
                self.assertEqual(reading["receipt_snapshot"]["receipt_sha256"], self.r)
                self.assertEqual(reading["receipt_snapshot"]["state"], state)
                report, = result[phase]["nodes"][node - 1]["reports"]
                self.assertEqual(report["report_sha256"], hashlib.sha256(raw).hexdigest())
                self.assertEqual(report["receipt_binding"], "report_full_receipt_digest_matched")
        for path in self.out.glob("inventory-*.json"):
            self.assertEqual(path.stat().st_mode & 0o077, 0)
            raw = path.read_text()
            for secret in (str(self.work), self.cut, self.doc["attempt"], "owner_nonce"):
                self.assertNotIn(secret, raw)

    def test_successful_command_with_active_and_trashed_targets(self):
        with self.runbook.cleanup_inventory(self.r):
            self.move_out(1)
            trash = self.roots[3] / ".trash"
            trash.mkdir()
            target = trash / f"{self.cut}-{self.doc['attempt']}-{'f' * 32}"
            (self.roots[3] / self.cut).rename(target)
        self.assertTrue(self.check["command_succeeded"])
        self.assert_uncovered()
        summary = self.comparison()["comparison_summary"]
        self.assertEqual(summary["complete_to_absent_node_ids"], [1])
        self.assertEqual(summary["after_active_residual_node_ids"], [2])
        self.assertEqual(summary["after_trash_residual_node_ids"], [3])
        self.assertTrue((self.roots[2] / self.cut).is_dir())
        self.assertTrue(target.is_dir())

    def test_unrelated_trash_blocks_even_three_absent_targets(self):
        with self.runbook.cleanup_inventory(self.r):
            self.move_out(1, 2, 3)
            (self.roots[1] / ".trash" / f"other-{'b' * 32}-{'c' * 32}").mkdir(parents=True)
        self.assert_uncovered()
        after = self.comparison()["after"]["summary"]
        self.assertEqual(after["absent_in_scan_node_ids"], [1, 2, 3])
        self.assertEqual(after["other_cut_trash_residual_node_ids"], [1])

    def test_absent_and_incomplete_before_are_not_complete_transitions(self):
        self.move_out(1)
        marker = self.roots[2] / self.cut / "complete.json"
        marker.rename(marker.with_suffix(".json.tmp"))
        with self.runbook.cleanup_inventory(self.r):
            self.move_out(2, 3)
        self.assert_uncovered()
        summary = self.comparison()["comparison_summary"]
        self.assertEqual(summary["before_not_observed_present_node_ids"], [1, 2])
        self.assertEqual(summary["complete_to_absent_node_ids"], [3])

    def test_missing_root_and_partial_scan_do_not_hide_other_readings(self):
        with self.runbook.cleanup_inventory(self.r):
            self.move_out(1, 2, 3)
            self.roots[1].rename(self.work / "missing-root")
            (self.roots[2] / "link").symlink_to(self.work / "removed-2")
        self.assert_uncovered()
        self.assertFalse(self.roots[1].exists())
        self.assertFalse((self.out / "inventory-after-1.json").exists())
        self.assertEqual(self.check["after"]["nodes"][0], {"node_id": 1, "error": "FileNotFoundError"})
        result = self.comparison()
        self.assertEqual(result["after"]["summary"]["missing_report_node_ids"], [1])
        self.assertIn("symlink_or_special_file", result["after"]["nodes"][1]["scan_issues"])
        self.assertEqual(result["comparison_summary"]["complete_to_absent_node_ids"], [3])

    def test_no_readable_roots_cannot_fabricate_empty_reports(self):
        with self.runbook.cleanup_inventory(self.r):
            for node, root in self.roots.items():
                root.rename(self.work / f"missing-{node}")
        self.assert_uncovered()
        self.assertEqual(self.check["error"], "missing_after_reports")
        self.assertEqual(list(self.out.glob("inventory-after-*.json")), [])
        self.assertTrue(all(not root.exists() for root in self.roots.values()))

    def test_failed_evidence_write_cannot_reuse_an_existing_report(self):
        reading = self.runbook.snapshot_inventory.inventory(
            self.roots[1], 1, receipt=self.runbook.receipt, receipt_sha256=self.r,
            include_receipt_binding=True)
        path = self.out / "inventory-before-1.json"
        original = drill.document(path, reading)
        with self.runbook.cleanup_inventory(self.r):
            self.move_out(1, 2, 3)
        self.assert_uncovered()
        self.assertEqual(path.read_bytes(), original)
        self.assertEqual(self.check["before"]["nodes"][0]["error"], "FileExistsError")
        self.assertEqual(self.comparison()["before"]["summary"]["missing_report_node_ids"], [1])

    def test_changed_receipt_bytes_do_not_replace_independent_pin(self):
        with self.runbook.cleanup_inventory(self.r):
            self.move_out(1, 2, 3)
            path = self.runbook.receipt
            path.write_bytes(path.read_bytes() + b"\n")
        self.assert_uncovered()
        self.assertEqual(self.check["receipt_sha256"], self.r)
        self.assertEqual(self.check["error"], "receipt_digest_mismatch")
        self.assertEqual([n["error"] for n in self.check["after"]["nodes"]],
                         ["receipt_digest_mismatch"] * 3)

    def test_same_cut_same_stats_report_from_other_receipt_is_rejected(self):
        other = self.work / "other"
        other.mkdir()
        receipt, other_r, _, _, _ = _make_v2_fixture(other, cut_id=self.cut)
        self.assertNotEqual(other_r, self.r)
        with self.runbook.cleanup_inventory(self.r):
            foreign = self.runbook.snapshot_inventory.inventory(
                self.roots[2], 2, receipt=receipt, receipt_sha256=other_r, include_receipt_binding=True)
            self.assertEqual(foreign["receipt_snapshot"]["state"], "complete")
            (self.out / "inventory-before-2.json").write_text(json.dumps(foreign))
            self.move_out(1, 2, 3)
        self.assert_uncovered()
        self.assertEqual(self.comparison()["before"]["summary"]["same_cut_different_receipt_node_ids"], [2])

    def test_an_earlier_complete_report_bound_to_same_r_cannot_replace_this_scan(self):
        earlier = self.runbook.snapshot_inventory.inventory(
            self.roots[2], 2, receipt=self.runbook.receipt, receipt_sha256=self.r,
            include_receipt_binding=True)
        self.move_out(2)
        with self.runbook.cleanup_inventory(self.r):
            (self.out / "inventory-before-2.json").write_text(json.dumps(earlier))
            self.move_out(1, 3)
        self.assertEqual(self.comparison()["reconciliation_status"], "clean_verified_receipt")
        self.assertFalse(self.check["before"]["reports_match"])
        self.assertTrue(self.check["after"]["reports_match"])
        self.assert_uncovered()

    def test_three_transitions_alone_do_not_cover_an_unbound_report(self):
        with self.runbook.cleanup_inventory(self.r):
            legacy = self.runbook.snapshot_inventory.inventory(
                self.roots[1], 1, receipt=self.runbook.receipt, receipt_sha256=self.r)
            (self.out / "inventory-before-1.json").write_text(json.dumps(legacy))
            self.move_out(1, 2, 3)
        self.assert_uncovered()
        result = self.comparison()
        self.assertEqual(result["comparison_summary"]["complete_to_absent_node_ids"], [1, 2, 3])
        self.assertEqual(result["before"]["summary"]["unverified_receipt_binding_node_ids"], [1])
        self.assertEqual(result["reconciliation_status"], "findings_detected")

    def test_command_error_propagates_even_if_all_targets_disappear(self):
        with self.assertRaises(TimeoutError), self.runbook.cleanup_inventory(self.r):
            self.move_out(1, 2, 3)
            raise TimeoutError("private failure")
        self.assertFalse(self.check["command_succeeded"])
        self.assert_uncovered()
        self.assertEqual(self.comparison()["comparison_summary"]["complete_to_absent_node_ids"], [1, 2, 3])
        self.assertNotIn("private failure", json.dumps(self.check))


if __name__ == "__main__":
    unittest.main()

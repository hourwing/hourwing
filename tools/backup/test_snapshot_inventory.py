# SPDX-License-Identifier: Apache-2.0
"""Offline regressions for the node-local V2 snapshot inventory."""

from __future__ import annotations

from contextlib import redirect_stderr, redirect_stdout
import io
import json
import os
from pathlib import Path
import shutil
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))
import online  # noqa: E402
import snapshot_inventory as inv  # noqa: E402
from test_online_backup import _make_v2_fixture  # noqa: E402


class SnapshotInventoryTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.work = Path(tmp.name).resolve()
        self.receipt, self.digest, self.doc, sources, _ = _make_v2_fixture(self.work)
        self.root = self.work / "cluster" / "backups-v2"
        self.root.mkdir(parents=True)
        self.cut = self.doc["cut_id"]
        self.snapshot = sources[1].rename(self.root / self.cut)
        self.trash = self.root / ".trash"
        self.destination = self.trash / f"{self.cut}-{self.doc['attempt']}-{'f' * 32}"
        self.owner = self.snapshot / "owner.json"
        self.marker = self.snapshot / "complete.json"
        self.payload = self.snapshot / "payload"
        self.args = ["--root", str(self.root), "--node", "1"]
        self.proof = ["--receipt", str(self.receipt), "--receipt-sha256", self.digest]

    def scan(self, node=1, **kwargs):
        return inv.inventory(self.root, node, receipt=self.receipt, receipt_sha256=self.digest, **kwargs)

    def cli(self, args, expected):
        stdout, stderr = io.StringIO(), io.StringIO()
        with redirect_stdout(stdout), redirect_stderr(stderr):
            status = inv.main(args)
        self.assertEqual(status, expected)
        self.assertEqual(stderr.getvalue(), "")
        for secret in (str(self.work), self.cut, self.digest, self.doc["attempt"], "f" * 32,
                       "1" * 32, "nonce", "snapshot_dir", "tablet-identity.json", "do-not-print"):
            self.assertNotIn(secret, stdout.getvalue())
        return json.loads(stdout.getvalue())

    def test_local_read_only_cli_never_follows_receipt_paths_or_reads_payload(self):
        def fingerprints():
            return {p: inv._fingerprint(p.lstat()) for p in [self.work, *self.work.rglob("*")]}

        before = fingerprints()
        # The original snapshot_dir in the receipt is stale. Other nodes are outside this root.
        with mock.patch.object(online, "read_regular_bytes", wraps=online.read_regular_bytes) as reads, \
                mock.patch.object(online, "request_json", side_effect=AssertionError), \
                mock.patch.object(online, "sha256_file_fd", side_effect=AssertionError):
            report = self.cli(self.args + self.proof, 0)
        self.assertCountEqual([call.args[1] for call in reads.call_args_list],
                              ["cut.json", "owner.json", "complete.json"])
        self.assertEqual(before, fingerprints())
        self.assertTrue(report["scan_complete"])
        self.assertEqual(report["receipt_snapshot"]["state"], "complete")
        self.assertEqual(report["receipt_snapshot"]["cut_id_sha256"], online.sha256_bytes(self.cut.encode()))
        active, = report["active"]["snapshots"]
        self.assertEqual(active["ownership"], "matched")
        self.assertEqual(active["complete_marker"], "matched")
        self.assertEqual(active["usage"]["logical_bytes"], self.doc["nodes"][0]["bytes"]
                         + self.owner.stat().st_size + self.marker.stat().st_size)
        self.assertEqual(report["trash"]["snapshots"], [])
        self.assertEqual(self.scan(2)["active"]["snapshots"][0]["reason"], "owner_mismatch")
        self.assertEqual(self.scan(2)["receipt_snapshot"]["state"], "unknown")
        self.cli(self.args[:-1] + ["2"], 1)

    def test_before_during_and_after_cleanup_and_missing_evidence(self):
        self.trash.mkdir()
        self.snapshot.rename(self.destination)
        during = self.cli(self.args + self.proof, 0)
        self.assertEqual(during["receipt_snapshot"]["state"], "trashed")
        self.assertEqual(during["active"]["snapshots"], [])
        self.assertEqual(during["usage"], during["trash"]["usage"])
        (self.destination / "complete.json").unlink()
        residual, = self.scan()["trash"]["snapshots"]
        self.assertEqual((residual["state"], residual["complete_marker"]), ("trashed", "absent"))
        (self.destination / "owner.json").unlink()
        unowned = self.scan()
        self.assertEqual(unowned["receipt_snapshot"]["state"], "unknown")
        self.assertEqual(unowned["trash"]["snapshots"][0]["reason"], "missing_owner")
        self.destination.rename(self.work / "out-of-scope")
        after = self.scan()
        self.assertTrue(after["scan_complete"])
        self.assertEqual(after["receipt_snapshot"]["state"], "missing")
        self.assertEqual(after["usage"]["logical_bytes"], 0)

    def test_unverified_marker_is_never_complete_and_tmp_is_not_a_marker(self):
        report = self.cli(self.args, 0)
        self.assertIsNone(report["receipt_snapshot"])
        row, = report["active"]["snapshots"]
        self.assertEqual((row["state"], row["ownership"]), ("unknown", "unverified"))
        self.assertEqual(row["reason"], "no_matching_receipt")
        self.marker.rename(self.snapshot / "complete.json.tmp")
        self.assertEqual(self.scan()["receipt_snapshot"]["state"], "incomplete")
        self.assertEqual(inv.inventory(self.root, 1)["active"]["snapshots"][0]["ownership"], "unverified")
        self.owner.unlink()
        row, = self.scan()["active"]["snapshots"]
        self.assertEqual((row["state"], row["reason"]), ("unknown", "missing_owner"))

    def test_owner_conflicts_and_invalid_owner_documents(self):
        owner = json.loads(self.owner.read_bytes())
        for changes in ({"attempt": "9" * 32}, {"nonce": "e" * 32}, {"cut_id": "other"},
                        {"node_id": 2}, {"coordinator_node_id": 2}):
            with self.subTest(changes=changes):
                self.owner.write_text(json.dumps(dict(owner, **changes)))
                row, = self.scan()["active"]["snapshots"]
                self.assertEqual((row["state"], row["ownership"]), ("unknown", "conflict"))
        for raw in (b'{"do-not-print":1,"do-not-print":2}', b"{",
                    json.dumps(dict(owner, node_id=True)).encode(), json.dumps(dict(owner, extra=1)).encode()):
            self.owner.write_bytes(raw)
            row, = self.cli(self.args + self.proof, 1)["active"]["snapshots"]
            self.assertEqual(row["reason"], "invalid_owner")

    def test_duplicate_candidates_and_misnamed_snapshot_are_not_clean_absence(self):
        self.trash.mkdir()
        shutil.copytree(self.snapshot, self.destination)
        report = self.scan()
        self.assertEqual(report["receipt_snapshot"]["state"], "unknown")
        for area in ("active", "trash"):
            self.assertEqual(report[area]["snapshots"][0]["reason"], "multiple_receipt_candidates")
        self.destination.rename(self.work / "outside")
        self.snapshot.rename(self.root / "wrong-name")
        report = self.scan()
        self.assertEqual(report["receipt_snapshot"]["state"], "unknown")
        self.assertEqual(report["active"]["snapshots"][0]["reason"], "owner_mismatch")

    def test_earlier_trash_attempt_does_not_match_a_reused_cut_id(self):
        self.trash.mkdir()
        previous = "d" * 32
        self.marker.unlink()
        self.owner.write_text(json.dumps(dict(json.loads(self.owner.read_bytes()), attempt=previous)))
        self.snapshot.rename(self.trash / f"{self.cut}-{previous}-{'e' * 32}")
        report = self.scan()
        self.assertEqual(report["receipt_snapshot"]["state"], "missing")
        self.assertEqual(report["trash"]["snapshots"][0]["reason"], "no_matching_receipt")

    def test_complete_digest_semantics_and_payload_size_or_name_conflicts(self):
        raw = self.marker.read_bytes()
        self.marker.write_bytes(raw + b"\n")
        self.assertEqual(self.scan()["active"]["snapshots"][0]["complete_marker"], "conflict")
        self.marker.write_bytes(raw)
        enrolled = self.payload / "tablet-enrolled"
        enrolled.write_bytes(b"x")
        report = self.scan()
        self.assertEqual(report["receipt_snapshot"]["state"], "unknown")
        self.assertEqual(report["active"]["snapshots"][0]["reason"], "payload_names_or_sizes_mismatch")
        enrolled.rename(self.payload / "do-not-print")
        self.cli(self.args + self.proof, 1)
        # A matching digest cannot substitute for the product manifest validator.
        for changes in ({"generation": 2}, {"node_id": True}, {"owner_nonce": "0" * 32}):
            manifest = json.dumps(dict(json.loads(raw), **changes)).encode()
            self.marker.write_bytes(manifest)
            self.doc["nodes"][0]["complete_sha256"] = online.sha256_bytes(manifest)
            self.receipt.write_text(json.dumps(self.doc))
            self.digest = online.sha256_bytes(self.receipt.read_bytes())
            self.assertEqual(self.scan()["active"]["snapshots"][0]["complete_marker"], "conflict")

    def test_reject_unpaired_bad_or_non_v2_receipts_without_echoing_values(self):
        for args, reason in (
            (self.args + self.proof[:2], "receipt_and_digest_required_together"),
            (self.args + self.proof[2:], "receipt_and_digest_required_together"),
            (self.args + self.proof[:-1] + ["0" * 64], "receipt_digest_mismatch"),
            (self.args[:-1] + ["4"] + self.proof, "node_missing_from_receipt"),
        ):
            result = self.cli(args, 2)
            self.assertFalse(result["scan_complete"])
            self.assertEqual(result["issues"], [reason])
        for raw in (b'{"do-not-print":1,"do-not-print":2}',
                    json.dumps(dict(self.doc, format=online.FORMAT_V1)).encode(),
                    json.dumps(dict(self.doc, check_passed=False)).encode()):
            self.receipt.write_bytes(raw)
            self.cli(self.args + self.proof[:-1] + [online.sha256_bytes(raw)], 2)
        with self.receipt.open("wb") as output:
            output.truncate(inv.MAX_RECEIPT_BYTES + 1)
        self.assertEqual(self.cli(self.args + self.proof, 2)["issues"], ["receipt_size_limit"])

    def test_path_rejections_and_sanitized_argument_errors(self):
        alias = self.work / "do-not-print"
        alias.symlink_to(self.root.parent, target_is_directory=True)
        for path in (self.root.parent, alias / "backups-v2", self.root / ".." / "backups-v2",
                     "https://do-not-print/backups-v2", self.work / "absent" / "backups-v2"):
            self.cli(["--node", "1", "--root", str(path)], 2)
        self.assertFalse((self.work / "absent").exists())
        link = self.work / "receipt-link"
        link.symlink_to(self.receipt)
        self.cli(self.args + ["--receipt", str(link), *self.proof[2:]], 2)
        for args in (["--node", "1"], self.args + ["--do-not-print"], self.args[:-1] + ["do-not-print"]):
            stderr = io.StringIO()
            with redirect_stderr(stderr), self.assertRaises(SystemExit) as error:
                inv.main(args)
            self.assertEqual(error.exception.code, 2)
            self.assertNotIn("do-not-print", stderr.getvalue())

    def test_no_follow_special_entries_and_unexpected_directories(self):
        (self.payload / "do-not-print").symlink_to(self.work, target_is_directory=True)
        os.mkfifo(self.payload / "pipe")
        self.trash.symlink_to(self.work, target_is_directory=True)
        (self.root / "bad..cut").mkdir()
        report = self.cli(self.args + self.proof, 1)
        self.assertFalse(report["scan_complete"])
        self.assertEqual(report["receipt_snapshot"]["state"], "unknown")
        self.assertIn("symlink_or_special_file", report["issues"])
        self.assertIn("unexpected_directory", report["issues"])
        self.assertEqual(report["trash"]["usage"]["files"], 0)
        self.assertEqual(report["usage"]["files"], self.doc["nodes"][0]["files"] + 2)

    def test_entry_depth_snapshot_and_document_limits_never_imply_absence(self):
        for kwargs, issue in (({"max_entries": 1}, "entry_limit"), ({"max_depth": 1}, "depth_limit")):
            report = self.scan(**kwargs)
            self.assertFalse(report["scan_complete"])
            self.assertIn(issue, report["issues"])
            self.assertEqual(report["receipt_snapshot"]["state"], "unknown")
        with mock.patch.object(inv, "MAX_SNAPSHOTS", 1):
            (self.root / "other").mkdir()
            self.assertIn("snapshot_limit", self.scan()["issues"])
        with mock.patch.object(inv, "MAX_METADATA_BYTES", self.owner.stat().st_size):
            self.assertIn("metadata_limit", self.scan()["issues"])
        with self.owner.open("wb") as output:
            output.truncate(inv.MAX_OWNER_BYTES + 1)
        self.assertIn("metadata_limit", self.scan()["issues"])
        for option, value in (("--max-depth", 0), ("--max-entries", inv.MAX_ENTRIES + 1)):
            self.cli(self.args + [option, str(value)], 2)

    def test_metadata_read_error_and_hard_linked_marker_fail_closed(self):
        read = online.read_regular_bytes

        def fail_marker(fd, name, **kwargs):
            if name == "complete.json":
                raise PermissionError("do-not-print")
            return read(fd, name, **kwargs)

        with mock.patch.object(online, "read_regular_bytes", side_effect=fail_marker):
            report = self.cli(self.args + self.proof, 1)
        self.assertIn("metadata_unreadable_or_changed", report["issues"])
        self.assertEqual(report["receipt_snapshot"]["state"], "unknown")
        os.link(self.owner, self.work / "outside-owner")
        self.assertFalse(self.scan()["scan_complete"])

    def test_mutation_before_recheck_invalidates_even_a_previously_matched_cut(self):
        recheck = inv._recheck
        changed = False

        def change_once(fd, tree):
            nonlocal changed
            if not changed:
                changed = True
                (self.payload / "tablet-enrolled").write_bytes(b"changed")
            recheck(fd, tree)

        with mock.patch.object(inv, "_recheck", side_effect=change_once):
            report = self.scan()
        self.assertIn("changed_or_unreadable_on_recheck", report["issues"])
        self.assertFalse(report["scan_complete"])
        self.assertEqual(report["receipt_snapshot"]["state"], "unknown")
        self.assertEqual(report["active"]["snapshots"][0]["state"], "unknown")

    def test_root_replacement_cannot_turn_a_partial_scan_into_missing(self):
        self.snapshot.rename(self.work / "outside")
        recheck = inv._recheck

        def replace_empty_root(fd, tree):
            self.root.rename(self.work / "old")
            self.root.mkdir()
            recheck(fd, tree)

        with mock.patch.object(inv, "_recheck", side_effect=replace_empty_root):
            report = self.scan()
        self.assertIn("root_changed", report["issues"])
        self.assertEqual(report["receipt_snapshot"]["state"], "unknown")

    def test_sparse_files_and_links_across_snapshots_trash_and_outside_root(self):
        self.snapshot.rename(self.work / "outside")
        first = self.root / "one" / "payload"
        second = self.root / "two" / "payload"
        debris = self.destination / "payload"
        for directory in (first, second, debris):
            directory.mkdir(parents=True)
        sparse = first / "sparse"
        with sparse.open("wb") as output:
            output.seek(4 * 1024 * 1024)
            output.write(b"x")
        os.link(sparse, second / "alias")
        os.link(sparse, debris / "remaining")
        external = first / "external"
        external.write_bytes(b"outside link")
        os.link(external, self.work / "outside-link")
        report = inv.inventory(self.root, 1)
        self.assertTrue(report["scan_complete"])
        total = report["usage"]
        self.assertEqual(total["files"], 4)
        self.assertEqual(total["unique_inodes"], 2)
        self.assertEqual(total["hard_linked_inodes"], 2)
        a, b = sparse.stat(), external.stat()
        self.assertEqual(total["logical_bytes"], 3 * a.st_size + b.st_size)
        self.assertEqual(total["unique_logical_bytes"], a.st_size + b.st_size)
        self.assertIsNone(total["reclaimable_bytes"])
        if hasattr(a, "st_blocks"):
            self.assertEqual(total["allocated_bytes"], (a.st_blocks + b.st_blocks) * 512)
            self.assertEqual(total["all_links_observed_allocated_bytes"], a.st_blocks * 512)
            self.assertEqual(total["other_links_allocated_bytes"], b.st_blocks * 512)
            self.assertEqual(report["active"]["usage"]["all_links_observed_allocated_bytes"], 0)
            self.assertEqual(report["trash"]["usage"]["other_links_allocated_bytes"], a.st_blocks * 512)

    def test_unavailable_physical_allocation_is_not_computed_from_length(self):
        info = SimpleNamespace(st_dev=2, st_ino=3, st_size=1234567, st_mtime_ns=0,
                               st_ctime_ns=0, st_mode=0o100600, st_nlink=1)
        stats = inv._usage({"regular": inv.Entry(info, None)}, set())
        self.assertEqual(stats["logical_bytes"], info.st_size)
        for field in ("allocated_bytes", "all_links_observed_allocated_bytes",
                      "other_links_allocated_bytes", "reclaimable_bytes"):
            self.assertIsNone(stats[field])


if __name__ == "__main__":
    unittest.main()

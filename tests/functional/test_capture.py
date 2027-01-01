#!/usr/bin/env python3
"""Unit tests for `tests/functional/capture.py` facade and end-to-end offline flows."""

from __future__ import annotations

import json
from pathlib import Path
import sys
import tempfile
import unittest

FUNC_DIR = Path(__file__).resolve().parent
REPO_ROOT = FUNC_DIR.parents[1]
if str(FUNC_DIR) not in sys.path:
    sys.path.insert(0, str(FUNC_DIR))
BENCH_DIR = REPO_ROOT / "bench" / "product-path"
if str(BENCH_DIR) not in sys.path:
    sys.path.insert(0, str(BENCH_DIR))

import capture
import capture_common
import selfcheck_single_node


class FunctionalCaptureFacadeTests(unittest.TestCase):
    def test_facade_reexports_canonical_single_source_of_truth(self):
        self.assertIs(capture.CaptureSession, capture_common.CaptureSession)
        self.assertIs(capture.AckLedger, capture_common.AckLedger)
        self.assertIs(capture.FirstErrorRecorder, capture_common.FirstErrorRecorder)
        self.assertIs(capture.SingleNodeFixture, capture_common.SingleNodeFixture)
        self.assertIs(capture.reconcile_ledger, capture_common.reconcile_ledger)
        self.assertIs(capture.append_event, capture_common.append_event)

    def test_bind_process_image_matches_current_python_and_rejects_mismatch(self):
        me = Path(sys.executable).resolve()
        binding = capture.bind_process_image(pid=capture_common.os.getpid(), expected_binary=me)
        self.assertEqual(binding["pid"], capture_common.os.getpid())
        self.assertEqual(len(binding["binary_sha256"]), 64)

        with tempfile.TemporaryDirectory() as tmp:
            fake_bin = Path(tmp) / "other"
            fake_bin.write_bytes(b"not-this-process")
            with self.assertRaisesRegex(RuntimeError, "image mismatch"):
                capture.bind_process_image(pid=capture_common.os.getpid(), expected_binary=fake_bin)

    def test_single_node_fixture_missing_binary_records_first_error_and_cleans_up(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            work = root / "work"
            evidence = root / "evidence"
            fixture = capture.SingleNodeFixture(
                binary=root / "missing-hourwing",
                work_dir=work,
                evidence_dir=evidence,
                cleanup_work=True,
            )
            with self.assertRaises(FileNotFoundError):
                with fixture:
                    pass
            first_error = json.loads((evidence / "first_error.json").read_text(encoding="utf-8"))
            self.assertEqual(first_error["stage"], "fixture.start")
            self.assertEqual(first_error["error_type"], "FileNotFoundError")
            cleanup = json.loads((evidence / "cleanup.json").read_text(encoding="utf-8"))
            self.assertTrue(cleanup["ports_released"]["http_free"])
            self.assertTrue(cleanup["ports_released"]["peer_free"])

    def test_selfcheck_first_error_drill_and_nonempty_evidence_rejection(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            drill = selfcheck_single_node._exercise_first_error_drill(root / "drill")
            self.assertTrue(drill["passed"])
            self.assertEqual(drill["secondary_errors"], 1)
            self.assertEqual(drill["cleanup_errors"], 1)

            nonempty = root / "nonempty"
            nonempty.mkdir()
            (nonempty / "existing.txt").write_text("keep", encoding="utf-8")
            with self.assertRaisesRegex(RuntimeError, "must be empty"):
                selfcheck_single_node.run_selfcheck(
                    binary=root / "hourwing",
                    evidence_dir=nonempty,
                )


if __name__ == "__main__":
    unittest.main()

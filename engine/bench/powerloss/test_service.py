# SPDX-License-Identifier: Apache-2.0
"""Portable fixtures for the single-node power-loss driver."""
import contextlib
import json
import os
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "tools/powerloss"))
import powerloss as driver
import service
from service import oracle


class ServiceChecks(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.out = Path(tmp.name)
        self.c = service.Campaign(SimpleNamespace(binary=None, ledger_dir=self.out,
                                                  fixture="churn", batches=2))
        self.stub = patch.object(service, "service", side_effect=lambda *a: contextlib.nullcontext(("127.0.0.1", 1)))
        self.stub.start()
        self.addCleanup(self.stub.stop)

    def test_ack_protocol_and_partial_or_torn_ledger(self):
        conn = Mock()
        replies = [(200, b""), (204, b""), (204, b"")]
        with patch.object(oracle, "request", side_effect=replies) as request, \
                patch.object(service.http.client, "HTTPConnection", return_value=conn):
            marks = []
            self.assertEqual(self.c.capture(self.out, 2, "capture", marks.append), 2)
            self.assertEqual(marks, ["begin-1", "reply-1", "ack-1", "begin-2", "reply-2", "ack-2", "begin-3"])
            sent = [call.args[3] for call in request.call_args_list[1:]] + [conn.request.call_args.args[2]]
            self.assertEqual([oracle.digest(b) for b in sent], [b["sha256"] for b in self.c.plan[:3]])
            conn.getresponse.assert_not_called()
        ledger = self.out / "capture/acks.ndjson"
        original = ledger.read_bytes()
        for invalid in (b"", original[:-1], original.replace(b'"status":204', b'"status":200'),
                        original.replace(b'"batch":2', b'"batch":1')):
            ledger.write_bytes(invalid)
            with self.assertRaises(ValueError):
                self.c.ledger_digest(ledger, 2)

    def test_invalid_ack_never_advances_mark(self):
        for idx, bad in enumerate([(200, b""), (204, b"x"), TimeoutError("lost reply")]):
            capture = f"capture-{idx}"
            with patch.object(oracle, "request", side_effect=[(200, b""), bad]):
                marks = []
                with self.assertRaises((TimeoutError, ValueError)):
                    self.c.capture(self.out, 2, capture, marks.append)
                self.assertEqual(marks, ["begin-1"])
                self.assertEqual((self.out / capture / "acks.ndjson").read_bytes(),
                                 oracle.line(oracle.event(self.c.plan[0], "prepared")))

    def capture_one(self):
        with patch.object(oracle, "request", side_effect=[(200, b""), (204, b"")]), \
                patch.object(service.http.client, "HTTPConnection"):
            self.c.capture(self.out, 1, "capture")

    def test_cold_cut_requires_intact_capture_ledger(self):
        point = {"ack_count": 0, "issued": 0}
        with self.assertRaisesRegex(ValueError, "no matching"):
            self.c.check(self.out, point, "missing")
        self.capture_one()
        (self.out / "capture/acks.ndjson").write_bytes(b"")
        with patch.object(oracle, "request", return_value=(200, b"")), self.assertRaisesRegex(ValueError, "ledger"):
            self.c.check(self.out, point, "damaged")

    def test_cold_export_fails_closed(self):
        self.capture_one()
        with patch.object(oracle, "request", return_value=(200, b"")):
            result = self.c.check(self.out, {"ack_count": 1, "issued": 2}, "cold")
            self.assertFalse(result["passed"])
            self.assertEqual(result["missing"], 8)
        for i, reply in enumerate([(500, b""), (200, b"bad json")]):
            with patch.object(oracle, "request", return_value=reply), self.assertRaises(ValueError):
                self.c.check(self.out, {"ack_count": 1, "issued": 2}, f"cold-{i}")

    def test_prefix_allows_only_correct_in_flight_rows(self):
        rows = self.c.rows
        def check(actual):
            return service.reconcile_cut(rows, actual, 1, 2)
        for n in (8, 11, 16):
            self.assertFalse(any(check(rows[:n]).values()))
        self.assertEqual(check(rows[1:8])["missing"], 1)
        self.assertEqual(check(rows[:17])["extra"], 1)
        self.assertEqual(check(rows[:8] + rows[:1])["duplicates"], 1)
        for i in (0, 8):
            actual = rows[:16]
            actual[i] = dict(actual[i], value_bits="8000000000000000")
            self.assertEqual(check(actual)["wrong_bits"], 1)
        changed = dict(rows[0], labels=dict(rows[0]["labels"], job="alien"))
        self.assertEqual(check([changed] + rows[1:8]),
                         dict(missing=1, extra=1, duplicates=0, wrong_bits=0))

    def test_dm_prefix_marks_and_barriers(self):
        marks = ["ready", "begin-1", "reply-1", "", "ack-1", "begin-2", "capture-end"]
        entries = [driver.LogEntry(i, 0, 0, driver.MARK if m else driver.FUA, m)
                   for i, m in enumerate(marks)]
        points = driver.enumerate_points(entries, 1)
        self.assertEqual([(p["ack_count"], p["issued"]) for p in points],
                         [(0, 0), (0, 1), (1, 1), (1, 1), (1, 1), (1, 2), (1, 2)])
        for i in range(len(entries)):
            with self.assertRaises(ValueError):
                driver.enumerate_points(entries[:i] + entries[i + 1:], 1)

    def test_lazy_completion_without_live_cache_loss_fails(self):
        front, back = self.out / "front", self.out / "back"
        front.write_bytes(b"B" * 4096)
        back.write_bytes(b"A" * 4096)
        with patch.object(driver, "clear_lazy"), self.assertRaisesRegex(ValueError, "did not discard"):
            driver.verify_lazy_clear(front, back, None, None)
        with patch.object(driver, "clear_lazy", side_effect=lambda *_: front.write_bytes(back.read_bytes())):
            driver.verify_lazy_clear(front, back, None, None)

    def test_lazyfs_loads_config_from_a_scratch_path_containing_dash_o(self):
        scratch = self.out / "xfs-Offline"
        backend = scratch / "backend"
        backend.mkdir(parents=True)
        args = SimpleNamespace(scratch=scratch, lazyfs=self.out / "lazyfs", batches=1)
        linux = Mock()
        linux.mount.return_value = backend

        def check_invocation(argv, *, cwd, stdout, stderr):
            name = argv[argv.index("--config-path") + 1]
            self.assertNotIn("-o", name.lower())
            self.assertEqual(cwd / name, scratch / "lazy-1.toml")
            self.assertIn(str(scratch / "faults-1.fifo"), (cwd / name).read_text())
            self.assertIn(f"subdir={backend / 'cut-1'}", argv)
            raise RuntimeError("checked LazyFS launch")

        with patch.object(driver, "Linux", return_value=linux), \
                patch.object(driver.subprocess, "Popen", side_effect=check_invocation), \
                self.assertRaisesRegex(RuntimeError, "checked LazyFS launch"):
            driver.lazy_driver(args, {}, self.c)

    def test_dm_replay_requires_opposite_witness_states(self):
        path = self.out / "after-capture"
        driver.verify_dm_witness(path, b"control", False)
        with self.assertRaisesRegex(ValueError, "omitted"):
            driver.verify_dm_witness(path, b"control", True)
        path.write_bytes(b"control")
        driver.verify_dm_witness(path, b"control", True)
        with self.assertRaisesRegex(ValueError, "unexpected"):
            driver.verify_dm_witness(path, b"control", False)

    def test_scratch_cannot_share_a_disk_with_ledger_or_root(self):
        driver.check_scratch_disks({"8:16"}, {"8:32"}, {"8:0"})
        for scratch in ({"8:32"}, {"8:16", "8:0"}):
            with self.assertRaisesRegex(ValueError, "shares a disk"):
                driver.check_scratch_disks(scratch, {"8:32"}, {"8:0"})

    def test_no_partially_known_disk_ancestry(self):
        disk = {"type":"disk", "maj:min":"8:0"}
        self.assertEqual(driver.disk_leaves([{"type":"part", "children":[disk]}]), {"8:0"})
        with self.assertRaises(ValueError):
            driver.disk_leaves([disk, {"type":"loop", "maj:min":"7:0"}])


POWERLOSS_TEST_BINARY = os.environ.get("HOURWING_POWERLOSS_TEST_BINARY") or os.environ.get("CDB_POWERLOSS_TEST_BINARY")


@unittest.skipUnless(POWERLOSS_TEST_BINARY, "requires a prebuilt hourwing")
class RealRecoveryChecks(unittest.TestCase):
    def test_same_ledger_against_recovered_and_empty_store(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp)
            binary = Path(POWERLOSS_TEST_BINARY).resolve()
            c = service.Campaign(SimpleNamespace(binary=binary, ledger_dir=out, fixture="churn", batches=2))
            live, empty = out / "live", out / "empty"
            live.mkdir()
            empty.mkdir()
            count = c.capture(live, 2, "capture")
            point = {"ack_count": count, "issued": count + 1}
            positive = c.check(live, point, "recovered")
            self.assertTrue(positive["passed"])
            writer, reader = [json.loads((out / positive[k]).read_bytes())
                              for k in ("writer_process", "reader_process")]
            self.assertLessEqual(writer["exited_ns"], reader["started_ns"])
            self.assertEqual(writer["argv"][2], reader["argv"][2])
            self.assertEqual(writer["exit_status"], -9)
            self.assertEqual(reader["exit_status"], -9)
            self.assertEqual(positive["ledger_sha256"], oracle.digest((out / positive["ledger"]).read_bytes()))
            negative = c.check(empty, point, "negative")
            self.assertFalse(negative["passed"])
            self.assertEqual(negative["missing"], 16)


if __name__ == "__main__":
    unittest.main()

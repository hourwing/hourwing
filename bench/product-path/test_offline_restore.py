# SPDX-License-Identifier: Apache-2.0
"""Offline unit tests for bench/product-path/offline-restore.py archive staging."""

from contextlib import contextmanager, redirect_stdout
import importlib.util
import io
import os
from pathlib import Path
import stat
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

BENCH = Path(__file__).resolve().parent
REPO = BENCH.parents[1]

_RESTORE_SPEC = importlib.util.spec_from_file_location(
    "offline_restore", BENCH / "offline-restore.py"
)
offline_restore = importlib.util.module_from_spec(_RESTORE_SPEC)
_RESTORE_SPEC.loader.exec_module(offline_restore)

_OFFLINE_SPEC = importlib.util.spec_from_file_location(
    "offline_backup", REPO / "tools" / "backup" / "offline.py"
)
offline = importlib.util.module_from_spec(_OFFLINE_SPEC)
_OFFLINE_SPEC.loader.exec_module(offline)

EXPECTED_VERSION = b"hourwing " + offline.RELEASE + b" (peer protocol 1, cluster versions 1)\n"


class OfflineRestoreArchiveTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()
        self.host = self.root / "host"
        self.host.mkdir(mode=0o700)
        self.binary = self.root / "hourwing-bin"
        self.binary.write_bytes(b"\x7fELF-offline-restore-fixture")
        self.binary.chmod(0o755)

    def test_staged_archive_layout_permissions_and_cleanup(self):
        for source_mode in (0o755, 0o775):
            with self.subTest(source_mode=oct(source_mode)):
                self.binary.chmod(source_mode)
                with offline_restore.staged_archive(self.binary) as script:
                    archive = script.parent.parent.parent
                    self.assertEqual(script, archive / "tools" / "backup" / "offline.py")
                    self.assertNotEqual(script.resolve(), offline_restore.BACKUP.resolve())
                    entries = sorted(p.relative_to(archive).as_posix() for p in archive.rglob("*"))
                    self.assertEqual(
                        entries,
                        ["hourwing", "tools", "tools/backup", "tools/backup/offline.py"],
                    )
                    for folder in (archive, archive / "tools", script.parent):
                        self.assertEqual(stat.S_IMODE(folder.lstat().st_mode), 0o700)
                    script_stat = script.lstat()
                    self.assertTrue(stat.S_ISREG(script_stat.st_mode))
                    self.assertEqual(script_stat.st_nlink, 1)
                    self.assertEqual(stat.S_IMODE(script_stat.st_mode), 0o600)
                    self.assertEqual(script.read_bytes(), offline_restore.BACKUP.read_bytes())

                    staged_bin = archive / "hourwing"
                    bin_stat = staged_bin.lstat()
                    self.assertTrue(stat.S_ISREG(bin_stat.st_mode))
                    self.assertEqual(bin_stat.st_nlink, 1)
                    self.assertEqual(stat.S_IMODE(bin_stat.st_mode), 0o700)
                    self.assertEqual(staged_bin.read_bytes(), self.binary.read_bytes())

                    with patch.object(offline, "__file__", str(script)), \
                            patch.object(
                                offline.subprocess,
                                "run",
                                return_value=subprocess.CompletedProcess(
                                    [staged_bin, "--version"], 0, EXPECTED_VERSION
                                ),
                            ) as run_mock:
                        resolved_bin, _ = offline.archive_binary(self.host)
                    self.assertEqual(resolved_bin, staged_bin)
                    run_mock.assert_called_once()
                    self.assertEqual(run_mock.call_args.args[0], [staged_bin, "--version"])
                    self.assertEqual(run_mock.call_args.kwargs["cwd"], archive)
                self.assertFalse(archive.exists())

        with self.assertRaises(RuntimeError):
            with offline_restore.staged_archive(self.binary) as script:
                archive = script.parent.parent.parent
                self.assertTrue(archive.is_dir())
                raise RuntimeError("abort")
        self.assertFalse(archive.exists())

    def test_repo_script_without_archive_binary_fails_closed_and_no_path_fallback(self):
        fake_path_dir = self.root / "path-bin"
        fake_path_dir.mkdir(mode=0o700)
        path_bin = fake_path_dir / "hourwing"
        path_bin.write_bytes(b"\x7fELF-path-binary")
        path_bin.chmod(0o755)
        self.assertFalse((REPO / "hourwing").exists())

        with patch.dict(os.environ, {"PATH": str(fake_path_dir), "HOURWING_BIN": str(path_bin)}), \
                patch.object(offline.subprocess, "run") as run_mock:
            with self.assertRaisesRegex(offline.BackupError, offline.ARCHIVE_ERROR):
                offline.archive_binary(self.host)
            run_mock.assert_not_called()

            with self.assertRaises(FileNotFoundError):
                with offline_restore.staged_archive(self.root / "missing-hourwing"):
                    pass

    def test_staged_archive_preserves_fail_closed_for_non_executable_or_non_native_binary(self):
        cases = [
            ("non_executable_elf", b"\x7fELF-not-exec", 0o644),
            ("shell_script", b"#!/bin/sh\nexit 0\n", 0o755),
        ]
        for label, payload, mode in cases:
            with self.subTest(label=label):
                bad = self.root / label
                bad.write_bytes(payload)
                bad.chmod(mode)
                with offline_restore.staged_archive(bad) as script:
                    staged_bin = script.parent.parent.parent / "hourwing"
                    if mode == 0o644:
                        self.assertEqual(stat.S_IMODE(staged_bin.lstat().st_mode), 0o600)
                    with patch.object(offline, "__file__", str(script)), \
                            patch.object(offline.subprocess, "run") as run_mock:
                        with self.assertRaisesRegex(offline.BackupError, offline.ARCHIVE_ERROR):
                            offline.archive_binary(self.host)
                        run_mock.assert_not_called()

    def test_run_uses_staged_archive_for_backup_commands_and_cleans_up(self):
        run_root = self.root / "work"
        run_root.mkdir(mode=0o700)
        seen_scripts = []
        seen_archives = []

        @contextmanager
        def fake_serving(*_args, **_kwargs):
            yield

        def fake_run(cmd, **kwargs):
            self.assertEqual(cmd[:2], [sys.executable, "-B"])
            script = Path(cmd[2])
            archive = script.parent.parent.parent
            self.assertNotEqual(script.resolve(), offline_restore.BACKUP.resolve())
            self.assertEqual((archive / "hourwing").read_bytes(), self.binary.read_bytes())
            seen_scripts.append((cmd[3], script))
            seen_archives.append(archive)
            if cmd[3] == "create":
                return subprocess.CompletedProcess(cmd, 1, b"", b"cluster lock busy")
            return subprocess.CompletedProcess(cmd, 0, b"", b"")

        def fake_check_output(cmd, **kwargs):
            self.assertEqual(cmd[:2], [sys.executable, "-B"])
            script = Path(cmd[2])
            archive = script.parent.parent.parent
            self.assertNotEqual(script.resolve(), offline_restore.BACKUP.resolve())
            self.assertEqual((archive / "hourwing").read_bytes(), self.binary.read_bytes())
            seen_scripts.append((cmd[3], script))
            seen_archives.append(archive)
            return "hourwing-managed-offline-v1 sha256=" + ("a" * 64) + "\n"

        with patch.object(offline_restore, "listeners", return_value=(15000, 15001)), \
                patch.object(offline_restore, "serving", fake_serving), \
                patch.object(offline_restore, "reconcile"), \
                patch.object(offline_restore.online.mixed, "write"), \
                patch.object(offline_restore.subprocess, "run", side_effect=fake_run), \
                patch.object(offline_restore.subprocess, "check_output", side_effect=fake_check_output), \
                redirect_stdout(io.StringIO()):
            offline_restore.run(self.binary, run_root, 3, 20)

        self.assertEqual([action for action, _ in seen_scripts], ["create", "create", "verify", "restore"])
        self.assertEqual(len({s for _, s in seen_scripts}), 1)
        self.assertTrue(all(not archive.exists() for archive in seen_archives))
        self.assertFalse((REPO / "hourwing").exists())

    def test_verify_replicas_converged_retries_transient_watermarks_until_settled(self):
        live = self.root / "source"
        live.mkdir(mode=0o700)
        status_payload = b'{"data":{"nodes":[{"node_id":1,"pid":101}]}}'
        attempts = [
            RuntimeError("duplicate role or uncommitted write on 1: {'committed': 4, 'durable': 5, 'tablet': 22}"),
            RuntimeError("divergent replica watermarks on tablet 22"),
            64,
        ]
        calls = 0

        def fake_verify(_group, _info):
            nonlocal calls
            result = attempts[calls]
            calls += 1
            if isinstance(result, Exception):
                raise result
            return result

        with patch.object(offline_restore.online.latency, "get", return_value=(200, status_payload)), \
                patch.object(offline_restore.online, "ready", return_value=True), \
                patch.object(offline_restore.online, "verify_replicas", side_effect=fake_verify), \
                patch.object(offline_restore.time, "sleep") as sleep_mock:
            pairs = offline_restore.verify_replicas_converged(15000, live, 3, timeout_s=3.0, poll_s=0.1)

        self.assertEqual(pairs, 64)
        self.assertEqual(calls, 3)
        self.assertEqual(sleep_mock.call_count, 2)

    def test_verify_replicas_converged_reraises_stuck_uncommitted_write_after_deadline(self):
        live = self.root / "source"
        live.mkdir(mode=0o700)
        (self.root / "supervisor.log").write_text("sup-line-1\nsup-line-2\n", encoding="utf-8")
        (live / "node-3.log").write_text("node3-tablet21-warn\n", encoding="utf-8")
        status_payload = (
            b'{"data":{"nodes":[{"node_id":3,"pid":103}],'
            b'"tablets":[{"tablet_id":21,"primary_node":3,"primary_committed_seq":6}]}}'
        )
        stuck = RuntimeError("duplicate role or uncommitted write on 3: {'committed': 6, 'durable': 7, 'tablet': 21}")
        clock = iter([100.0, 100.5, 102.9, 103.1])
        diag = io.StringIO()

        with patch.object(offline_restore.online.latency, "get", return_value=(200, status_payload)), \
                patch.object(offline_restore.online, "ready", return_value=True), \
                patch.object(offline_restore.online, "verify_replicas", side_effect=stuck), \
                patch.object(offline_restore.time, "monotonic", side_effect=lambda: next(clock)), \
                patch.object(offline_restore.time, "sleep") as sleep_mock:
            with self.assertRaisesRegex(RuntimeError, "duplicate role or uncommitted write on 3"):
                offline_restore.verify_replicas_converged(
                    15000, live, 3, timeout_s=3.0, poll_s=0.1, diag_stream=diag
                )

        self.assertEqual(sleep_mock.call_count, 2)
        output = diag.getvalue()
        self.assertIn('"tablet_id": 21', output)
        self.assertIn("sup-line-2", output)
        self.assertIn("node3-tablet21-warn", output)

    def test_verify_replicas_converged_fails_immediately_on_non_transient_error(self):
        live = self.root / "source"
        live.mkdir(mode=0o700)
        status_payload = b'{"data":{"nodes":[{"node_id":1,"pid":101}],"tablets":[]}}'
        fatal = RuntimeError("storage identity or durability failure on 1")
        diag = io.StringIO()

        with patch.object(offline_restore.online.latency, "get", return_value=(200, status_payload)), \
                patch.object(offline_restore.online, "ready", return_value=True), \
                patch.object(offline_restore.online, "verify_replicas", side_effect=fatal) as verify_mock, \
                patch.object(offline_restore.time, "sleep") as sleep_mock:
            with self.assertRaisesRegex(RuntimeError, "storage identity or durability failure on 1"):
                offline_restore.verify_replicas_converged(
                    15000, live, 3, timeout_s=3.0, poll_s=0.1, diag_stream=diag
                )

        verify_mock.assert_called_once()
        sleep_mock.assert_not_called()
        self.assertIn("storage identity or durability failure on 1", diag.getvalue())


if __name__ == "__main__":
    unittest.main()

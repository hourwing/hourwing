# SPDX-License-Identifier: Apache-2.0
"""Offline controls for the power-loss Store snapshot and exact-ACK replay."""
from contextlib import contextmanager
import json
import os
from pathlib import Path
import shutil
import struct
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

TOOLS = Path(__file__).resolve().parents[3] / "tools/powerloss"
sys.path.insert(0, str(TOOLS))
import cold_replay as replay
import service
from service import oracle


def hashes(root):
    return {p.relative_to(root).as_posix(): replay.digest(p) for p in root.rglob("*") if p.is_file()}


class SnapshotChecks(unittest.TestCase):
    def test_round_trip_empty_directory_bad_header_and_changed_archive(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            source, evidence, restored = (root / name for name in ("source", "evidence", "restored"))
            (source / "store/wal").mkdir(parents=True)
            (source / "store/data").mkdir()
            (source / "store/MANIFEST").write_bytes(b"manifest")
            (source / "store/wal/0000000000000001.wal").write_bytes(b"invalid header")
            evidence.mkdir()
            restored.mkdir()
            pin = replay.preserve(source / "store", evidence, "a" * 64, "cold")
            saved, members, headers = replay.inspect(evidence, "a" * 64, "cold", restore=restored)
            self.assertEqual(saved, pin)
            self.assertEqual(hashes(source), hashes(restored))
            self.assertTrue((restored / "store/data").is_dir())
            self.assertEqual(replay.layout(members, headers, {})["status"], "unreadable")
            with (evidence / replay.ARCHIVE).open("ab") as archive:
                archive.write(b"x")
            with self.assertRaisesRegex(ValueError, "archive/receipt"):
                replay.inspect(evidence, "a" * 64, "cold")

    def test_rejects_links(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            store, evidence = root / "store", root / "evidence"
            store.mkdir()
            evidence.mkdir()
            unrelated = root / "unrelated"
            unrelated.write_bytes(b"outside store")
            for make_link in (os.symlink, os.link):
                path = store / "link"
                make_link(unrelated, path)
                with self.assertRaisesRegex(ValueError, "unsupported Store file"):
                    replay.preserve(store, evidence, "a" * 64, "cold")
                path.unlink()
            self.assertEqual(list(evidence.iterdir()), [])

    def test_layout_accepts_hwwal001_and_legacy_cdbwal01_headers(self):
        def make_header(magic, seq, first_lsn):
            return magic + struct.pack("<QQII", seq, first_lsn, 0, 0)

        for case, seg_specs in (
            ("new_only", [(b"HWWAL001", 0, 0)]),
            ("legacy_only", [(b"CDBWAL01", 0, 0)]),
            ("mixed", [(b"CDBWAL01", 0, 0), (b"HWWAL001", 1, 8)]),
        ):
            with self.subTest(case=case), tempfile.TemporaryDirectory() as directory:
                root = Path(directory).resolve()
                source, evidence = root / "source", root / "evidence"
                (source / "store/wal").mkdir(parents=True)
                manifest = source / "store/MANIFEST"
                manifest.write_bytes(b"HWMAN001\x00\x00\x00\x00\x00\x00\x00\x00")
                expected_segments = {}
                for magic, seq, first_lsn in seg_specs:
                    name = f"{seq:016x}.wal"
                    payload = make_header(magic, seq, first_lsn) + b"\x00" * 16
                    (source / "store/wal" / name).write_bytes(payload)
                    expected_segments[name] = {"sequence": seq, "first_lsn": first_lsn, "bytes": len(payload)}
                evidence.mkdir()
                replay.preserve(source / "store", evidence, "b" * 64, "cold")
                _, members, headers = replay.inspect(evidence, "b" * 64, "cold")
                expected = {"manifest_sha256": replay.digest(manifest), "segments": expected_segments}
                observed = replay.layout(members, headers, expected)
                self.assertEqual(observed["status"], "matched")
                self.assertEqual(observed["differences"], [])

        for bad_magic in (b"HWWAL00\x00", b"CDBWAL0\x00", b"BADMAGIC"):
            members = {
                "store/MANIFEST": {"sha256": "c" * 64},
                "store/wal/0000000000000000.wal": {"bytes": 32},
            }
            headers = {"store/wal/0000000000000000.wal": make_header(bad_magic, 0, 0)}
            observed = replay.layout(members, headers, {})
            self.assertEqual(observed["status"], "unreadable")
            self.assertEqual(observed["differences"], ["invalid_wal_header:0000000000000000.wal"])


@unittest.skipUnless(os.getenv("HOURWING_POWERLOSS_TEST_BINARY"), "supply a local hourwing executable")
class ReplayControls(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        self.scratch = self.root / "scratch"
        self.evidence = self.root / "evidence"
        self.scratch.mkdir()
        self.evidence.mkdir()
        self.binary = Path(os.environ["HOURWING_POWERLOSS_TEST_BINARY"]).resolve(strict=True)

    def snapshot_layout(self):
        store = self.scratch / "store"
        segments = {}
        for wal in (store / "wal").glob("*.wal"):
            header = wal.read_bytes()[:32]
            self.assertEqual(header[:8], b"HWWAL001")
            sequence, first_lsn = struct.unpack_from("<QQ", header, 8)
            segments[wal.name] = {"sequence": sequence, "first_lsn": first_lsn, "bytes": wal.stat().st_size}
        return {"manifest_sha256": replay.digest(store / "MANIFEST"), "segments": segments}

    def seal_fixture(self, *, rotate_again=False, short=False, wrong_value=False):
        campaign = service.Campaign(replay.RecoveryArguments(self.binary, self.evidence))
        service_start = service.service
        snapshots = {}
        address = None

        @contextmanager
        def writer(*args):
            nonlocal address
            with service_start(*args) as live:
                address = live
                yield live

        def checkpoint():
            self.assertEqual(oracle.request(address, "POST", "/internal/checkpoint", None, 4096), (200, b"ok"))

        def mark(name):
            if name == "ack-3":
                checkpoint()
            elif name == "ack-4":
                snapshots["replacement-acked"] = self.snapshot_layout()
            elif name == "begin-6":
                if rotate_again:
                    checkpoint()
                if wrong_value:
                    row = dict(campaign.rows[0], value_bits=struct.pack(">d", 12345.0).hex())
                    self.assertEqual(oracle.request(address, "POST", oracle.WRITE,
                                                    oracle.remote_write([row]), 4096), (204, b""))

        with patch.object(service, "service", writer):
            campaign.capture(self.scratch, replay.COUNT, "capture", mark)
        if short:
            alternate = self.root / "alternate"
            alternate.mkdir()
            shorter = service.Campaign(replay.RecoveryArguments(self.binary, alternate, batches=3))
            shorter.capture(alternate, 3, "capture")
            (self.scratch / "store").rename(self.root / "full")
            shutil.move(alternate / "store", self.scratch / "store")

        oracle.save(self.evidence / "capture/rotation.json", oracle.line(snapshots))
        pins = {"candidate": "c" * 40, "binary_sha256": replay.digest(self.binary), "instance": "fixture",
                "scratch_uuid": "fixture-scratch", "ledger_uuid": "fixture-ledger",
                "scratch": str(self.scratch), "ledger_dir": str(self.evidence)}
        arm_files = {"requests_sha256": "requests.snappy", "plan_sha256": "plan.json",
                     "rotation_sha256": "capture/rotation.json", "ledger_sha256": "capture/acks.ndjson"}
        armed = self.evidence / "armed.json"
        oracle.save(armed, oracle.line({**pins, "confirmed_batches": replay.COUNT, "boot_id": "arm",
                                      **{key: replay.digest(self.evidence / name) for key, name in arm_files.items()}}))
        arm_sha = replay.digest(armed)
        store = self.scratch / "store"
        disk = replay.preserve(store, self.evidence, arm_sha, "cold")
        _, members, headers = replay.inspect(self.evidence, arm_sha, "cold")
        self.assertEqual(hashes(store), {name.removeprefix("store/"): row["sha256"]
                                        for name, row in members.items() if row["kind"] == "file"})
        observed = replay.layout(members, headers, snapshots["replacement-acked"])
        self.assertEqual(observed["observed"], self.snapshot_layout())
        oracle.save(self.evidence / "cold-start.json", oracle.line({"boot_id": "cold", "armed_sha256": arm_sha}))
        oracle.save(self.evidence / "hard-result.json", oracle.line({
            **pins, "schema": 2, "boot_id_before": "arm", "boot_id_after": "cold",
            "armed_sha256": arm_sha, "cold_disk": disk, "layout": observed,
        }))
        return arm_sha, disk["archive_sha256"]

    def run_replay(self, arm_sha, cold_sha, expected_exit, out="replay"):
        before = hashes(self.evidence)
        dst = self.root / out
        proc = subprocess.run([sys.executable, "-IB", str(TOOLS / "cold_replay.py"),
                               "--evidence", str(self.evidence), "--armed-sha256", arm_sha,
                               "--cold-archive-sha256", cold_sha, "--binary", str(self.binary), "--out", str(dst)],
                              timeout=30, capture_output=True, text=True, check=False)
        self.assertEqual(proc.returncode, expected_exit, proc.stdout + proc.stderr)
        self.assertEqual(before, hashes(self.evidence))
        return proc

    def replay_control(self, exit_code, layout, matching, *, wrong_bits=0, **fixture):
        arm_sha, cold_sha = self.seal_fixture(**fixture)
        proc = self.run_replay(arm_sha, cold_sha, exit_code)
        result = json.loads(proc.stdout)
        self.assertEqual(result, json.loads((self.root / "replay/replay-result.json").read_bytes()))
        self.assertEqual(result["layout"]["status"], layout)
        self.assertEqual(result["point_recovery"]["confirmed_points_matching_exact_value_bits"], matching)
        self.assertEqual(result["point_recovery"]["wrong_bits"], wrong_bits)
        self.assertEqual(result["passed"], exit_code == 0)
        return arm_sha, cold_sha, result

    def test_same_layout_and_wrong_archive_pin_refused(self):
        arm_sha, _, _ = self.replay_control(0, "matched", 40)
        failed = self.run_replay(arm_sha, "0" * 64, 1, out="bad-pin")
        self.assertIn("independently pinned SHA", failed.stderr)
        self.assertFalse((self.root / "bad-pin").exists())

    def test_rotated_layout_still_recovers_40(self):
        _, _, result = self.replay_control(0, "different", 40, rotate_again=True)
        self.assertIn("wal_segment_names", result["layout"]["differences"])

    def test_short_store_still_fails(self):
        # The fourth request is unconfirmed in the short fixture and may survive.
        arm_sha, cold_sha = self.seal_fixture(short=True)
        result = json.loads(self.run_replay(arm_sha, cold_sha, 1).stdout)
        self.assertEqual(result["layout"]["status"], "different")
        self.assertGreaterEqual(result["point_recovery"]["missing"], 8)
        self.assertFalse(result["passed"])

    def test_matched_layout_with_wrong_bits_still_fails(self):
        self.replay_control(1, "matched", 39, wrong_value=True, wrong_bits=1)


if __name__ == "__main__":
    unittest.main()

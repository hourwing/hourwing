# SPDX-License-Identifier: Apache-2.0
"""Offline unit tests for tools/backup/online.py cut-receipt validation and tamper checks."""

from __future__ import annotations

import json
import os
from pathlib import Path
import struct
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import offline  # noqa: E402
import online  # noqa: E402


def _make_v2_manifest_and_catalog(store_dir: Path) -> None:
    """Create a minimal valid V2 MANIFEST + metadata/data catalog packs."""
    store_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    # 1 metadata pack + 1 tablet data pack.
    meta_pack = store_dir / "catalog-0000000000000001-0000000000000001.hwc"
    data_pack = store_dir / "catalog-0000000000000001-0000000000000002.hwc"
    meta_bytes = b"HWMCAT02" + b"\x00" * 64
    data_bytes = b"HWMCAT02" + b"\x00" * 64
    meta_pack.write_bytes(meta_bytes)
    data_pack.write_bytes(data_bytes)
    os.chmod(meta_pack, 0o600)
    os.chmod(data_pack, 0o600)

    # Header (32B) + metadata ref (32B) + 1 tablet entry (40B) + 2 pack entries (64B) + CRC32C (4B)
    header = b"HWTBMAN2" + struct.pack("<QQII", 1, 0, 1, 2)
    meta_ref = struct.pack("<4Q", 1, 1, 0, len(meta_bytes))
    tablet_entry = struct.pack("<5Q", 1, 1, 2, 0, len(data_bytes))
    pack_meta = struct.pack("<4Q", 1, 1, len(meta_bytes), 1)
    pack_data = struct.pack("<4Q", 1, 2, len(data_bytes), 1)
    body = header + meta_ref + tablet_entry + pack_meta + pack_data
    crc = struct.pack("<I", offline.crc32c(body))
    manifest_path = store_dir / "MANIFEST"
    manifest_path.write_bytes(body + crc)
    os.chmod(manifest_path, 0o600)


def _make_node_snapshot(node_dir: Path, node_id: int) -> None:
    node_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    (node_dir / "tablet-enrolled").write_bytes(b"hourwing-tablet-v1\n")
    os.chmod(node_dir / "tablet-enrolled", 0o600)
    (node_dir / "tablet-identity.json").write_text(
        json.dumps({"format": 1, "node": node_id, "manifest": {"cluster": "t"}}),
        encoding="utf-8",
    )
    os.chmod(node_dir / "tablet-identity.json", 0o600)
    (node_dir / "raft-state.json").write_text(
        json.dumps(
            {
                "log": {},
                "last_membership": {},
                "catalog": {},
                "snapshots_built": 0,
                "snapshots_installed": 0,
            }
        ),
        encoding="utf-8",
    )
    os.chmod(node_dir / "raft-state.json", 0o600)
    _make_v2_manifest_and_catalog(node_dir / f"node-{node_id}")


class OnlineBackupTests(unittest.TestCase):
    def test_validate_cut_receipt_enforces_rf2_sequence_parity(self):
        good = {
            "cut_id": "cut-1700000000-aa",
            "nodes": [
                {
                    "node_id": 1,
                    "tablets": [
                        {"tablet_id": 1, "epoch": 2, "role": "primary", "durable_seq": 10, "committed_seq": 10},
                    ],
                },
                {
                    "node_id": 2,
                    "tablets": [
                        {"tablet_id": 1, "epoch": 2, "role": "secondary", "durable_seq": 10, "committed_seq": 10},
                    ],
                },
            ],
        }
        self.assertEqual([n["node_id"] for n in online.validate_cut_receipt(good)], [1, 2])

        # Skewed secondary committed_seq fails closed.
        skewed = json.loads(json.dumps(good))
        skewed["nodes"][1]["tablets"][0]["durable_seq"] = 9
        skewed["nodes"][1]["tablets"][0]["committed_seq"] = 9
        with self.assertRaises(offline.BackupError):
            online.validate_cut_receipt(skewed)

        # Uncommitted primary tail (durable != committed) fails closed.
        dirty = json.loads(json.dumps(good))
        dirty["nodes"][0]["tablets"][0]["durable_seq"] = 11
        with self.assertRaises(offline.BackupError):
            online.validate_cut_receipt(dirty)

    def test_bundle_verify_restore_and_tamper_detection(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            os.chmod(root, 0o700)
            bundle = root / "bundle"
            bundle.mkdir(mode=0o700)
            data = bundle / "data"
            data.mkdir(mode=0o700)

            _make_node_snapshot(data / "node-1", 1)
            _make_node_snapshot(data / "node-2", 2)
            (data / "cluster.json").write_text('{"cluster":"t","tablets":2}', encoding="utf-8")
            os.chmod(data / "cluster.json", 0o600)
            receipt = {
                "cut_id": "cut-test-01",
                "nodes": [
                    {
                        "node_id": 1,
                        "tablets": [
                            {"tablet_id": 1, "epoch": 1, "role": "primary", "durable_seq": 5, "committed_seq": 5},
                        ],
                    },
                    {
                        "node_id": 2,
                        "tablets": [
                            {"tablet_id": 1, "epoch": 1, "role": "secondary", "durable_seq": 5, "committed_seq": 5},
                        ],
                    },
                ],
            }
            (data / "cut-receipt.json").write_text(json.dumps(receipt), encoding="utf-8")
            os.chmod(data / "cut-receipt.json", 0o600)

            with offline.directory(None, bundle, private=True) as bfd, \
                    offline.regular(bfd, "manifest.jsonl", create=True) as m_out, \
                    offline.directory(bfd, "data", private=True) as dfd:
                checksum, files, _ = online.inventory_online(dfd, write=m_out, private=True)
            self.assertGreater(files, 0)

            # Verify CLI succeeds with matching SHA-256 and fails with wrong SHA-256.
            self.assertEqual(online.main(["verify", "--backup", str(bundle), "--sha256", checksum]), 0)
            self.assertEqual(online.main(["verify", "--backup", str(bundle), "--sha256", "0" * 64]), 1)

            # Restore CLI succeeds and reproduces identical contents.
            restored = root / "restored"
            self.assertEqual(
                online.main(["restore", "--backup", str(bundle), "--out", str(restored), "--sha256", checksum]),
                0,
            )
            self.assertTrue((restored / "node-1" / "raft-state.json").is_file())
            self.assertTrue((restored / "node-2" / "node-2" / "MANIFEST").is_file())

            # Tampering one byte inside a catalog pack is rejected fail-closed.
            tampered = data / "node-1" / "node-1" / "catalog-0000000000000001-0000000000000002.hwc"
            raw = bytearray(tampered.read_bytes())
            raw[-1] ^= 0xFF
            tampered.write_bytes(bytes(raw))
            self.assertEqual(online.main(["verify", "--backup", str(bundle), "--sha256", checksum]), 1)

    def test_create_skips_cleanup_on_failure_and_does_not_swallow_cleanup_error(self):
        import argparse
        from unittest import mock

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            os.chmod(root, 0o700)
            cfg = root / "cluster.json"
            cfg.write_text('{"cluster":"t","tablets":1}\n', encoding="utf-8")

            # Case 1: packaging fails (missing node-2 snapshot dir) -> MUST NOT trigger cleanup.
            snap1 = root / "snap-1"
            _make_node_snapshot(snap1, 1)
            missing_snap2 = root / "snap-2-missing"
            receipt_missing = {
                "cut_id": "cut-b3-fail",
                "nodes": [
                    {
                        "node_id": 1,
                        "snapshot_dir": str(snap1),
                        "tablets": [
                            {"tablet_id": 1, "epoch": 1, "role": "primary", "durable_seq": 1, "committed_seq": 1},
                        ],
                    },
                    {
                        "node_id": 2,
                        "snapshot_dir": str(missing_snap2),
                        "tablets": [
                            {"tablet_id": 1, "epoch": 1, "role": "secondary", "durable_seq": 1, "committed_seq": 1},
                        ],
                    },
                ],
            }
            calls: list[str] = []

            def fake_post_fail(_url, endpoint, _payload, _token):
                calls.append(endpoint)
                if endpoint == "/api/v1/cluster/backup/cut":
                    return receipt_missing
                raise AssertionError(f"unexpected call {endpoint}")

            args = argparse.Namespace(
                url="http://127.0.0.1:9999",
                config=cfg,
                tls_dir=None,
                backup=root / "bundle-fail",
                cut_id="cut-b3-fail",
                bearer_token_file=None,
                keep_node_snapshots=False,
            )
            with mock.patch.object(online, "post_json", side_effect=fake_post_fail):
                with self.assertRaises(offline.BackupError):
                    online.create_online_backup(args)
            self.assertEqual(calls, ["/api/v1/cluster/backup/cut"])
            self.assertFalse((root / "bundle-fail").exists())

            # Case 2: packaging + verify succeed, cleanup fails -> bundle preserved & error NOT swallowed.
            snap2 = root / "snap-2"
            _make_node_snapshot(snap2, 2)
            receipt_ok = json.loads(json.dumps(receipt_missing))
            receipt_ok["cut_id"] = "cut-b3-cleanup-err"
            receipt_ok["nodes"][1]["snapshot_dir"] = str(snap2)

            def fake_post_cleanup_err(_url, endpoint, _payload, _token):
                if endpoint == "/api/v1/cluster/backup/cut":
                    return receipt_ok
                if endpoint == "/api/v1/cluster/backup/cleanup":
                    raise offline.BackupError("node-2 unreachable during cleanup")
                raise AssertionError(f"unexpected call {endpoint}")

            bundle_ok = root / "bundle-ok"
            args_ok = argparse.Namespace(
                url="http://127.0.0.1:9999",
                config=cfg,
                tls_dir=None,
                backup=bundle_ok,
                cut_id="cut-b3-cleanup-err",
                bearer_token_file=None,
                keep_node_snapshots=False,
            )
            with mock.patch.object(online, "post_json", side_effect=fake_post_cleanup_err):
                with self.assertRaises(offline.BackupError):
                    online.create_online_backup(args_ok)
            self.assertTrue(bundle_ok.is_dir(), "published bundle must not be revoked on cleanup error")

    def test_v2_verify_rejects_v1_bundle_by_default_and_requires_legacy_flag(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            os.chmod(root, 0o700)
            bundle = root / "v1-bundle"
            bundle.mkdir(mode=0o700)
            data = bundle / "data"
            data.mkdir(mode=0o700)
            _make_node_snapshot(data / "node-1", 1)
            _make_node_snapshot(data / "node-2", 2)
            (data / "cluster.json").write_text('{"cluster":"t","tablets":2}', encoding="utf-8")
            os.chmod(data / "cluster.json", 0o600)
            receipt = {
                "cut_id": "cut-v1-legacy",
                "nodes": [
                    {
                        "node_id": 1,
                        "tablets": [
                            {"tablet_id": 1, "epoch": 1, "role": "primary", "durable_seq": 5, "committed_seq": 5},
                        ],
                    },
                    {
                        "node_id": 2,
                        "tablets": [
                            {"tablet_id": 1, "epoch": 1, "role": "secondary", "durable_seq": 5, "committed_seq": 5},
                        ],
                    },
                ],
            }
            (data / "cut-receipt.json").write_text(json.dumps(receipt), encoding="utf-8")
            os.chmod(data / "cut-receipt.json", 0o600)
            with offline.directory(None, bundle, private=True) as bfd, \
                    offline.regular(bfd, "manifest.jsonl", create=True) as m_out, \
                    offline.directory(bfd, "data", private=True) as dfd:
                checksum, _, _ = online.inventory_online(dfd, write=m_out, private=True)

            # Default verify MUST reject legacy hourwing-online-v1 bundles.
            self.assertEqual(
                online.main(["verify", "--backup", str(bundle), "--sha256", checksum]),
                1,
                "verify must refuse V1 bundle by default",
            )
            # Explicit --legacy-integrity-only succeeds for file integrity only.
            self.assertEqual(
                online.main([
                    "verify",
                    "--backup",
                    str(bundle),
                    "--sha256",
                    checksum,
                    "--legacy-integrity-only",
                ]),
                0,
                "verify --legacy-integrity-only should report file integrity for V1 bundle",
            )


if __name__ == "__main__":
    unittest.main()

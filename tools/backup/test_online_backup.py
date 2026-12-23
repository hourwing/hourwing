# SPDX-License-Identifier: Apache-2.0
"""Offline unit tests for tools/backup/online.py V2 backup, verification, cleanup, and restore."""

from __future__ import annotations

import argparse
import base64
import json
import os
from pathlib import Path
import struct
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))
import offline  # noqa: E402
import online  # noqa: E402


def _der_tlv(tag: int, value: bytes) -> bytes:
    n = len(value)
    if n < 0x80:
        length = bytes([n])
    else:
        lb = n.to_bytes((n.bit_length() + 7) // 8, "big")
        length = bytes([0x80 | len(lb)]) + lb
    return bytes([tag]) + length + value


def _der_pem(label: str, der: bytes) -> bytes:
    b64 = base64.b64encode(der).decode("ascii")
    lines = [b64[i : i + 64] for i in range(0, len(b64), 64)]
    return (f"-----BEGIN {label}-----\n" + "\n".join(lines) + f"\n-----END {label}-----\n").encode("ascii")


def _make_synthetic_cert_der(dns_name: str, key_seed: bytes) -> tuple[bytes, str]:
    """Minimal structurally valid X.509 DER carrying SubjectPublicKeyInfo and DNS SAN."""
    spki = _der_tlv(0x30, _der_tlv(0x04, key_seed))
    tbs_parts = [
        _der_tlv(0xA0, _der_tlv(0x02, b"\x02")),  # v3
        _der_tlv(0x02, b"\x01"),  # serial
        _der_tlv(0x30, b""),  # sig alg
        _der_tlv(0x30, b""),  # issuer
        _der_tlv(0x30, b""),  # validity
        _der_tlv(0x30, b""),  # subject
        spki,  # SubjectPublicKeyInfo
        _der_tlv(0xA3, _der_tlv(0x30, _der_tlv(0x82, dns_name.encode("ascii")))),  # SAN extension
    ]
    tbs = _der_tlv(0x30, b"".join(tbs_parts))
    cert = _der_tlv(0x30, tbs + _der_tlv(0x30, b"") + _der_tlv(0x03, b"\x00"))
    return cert, online.sha256_bytes(spki)


def _make_synthetic_tls_dir(tls_root: Path, ca_seed: bytes, node_ids: tuple[int, ...] = (1, 2, 3)) -> tuple[str, dict[int, str]]:
    tls_root.mkdir(mode=0o700, parents=True, exist_ok=True)
    ca_der, _ = _make_synthetic_cert_der("hourwing-ca", ca_seed)
    ca_sha = online.sha256_bytes(ca_der)
    ca_pem = _der_pem("CERTIFICATE", ca_der)
    (tls_root / "ca.pem").write_bytes(ca_pem)
    (tls_root / "ca.key").write_bytes(b"-----BEGIN PRIVATE KEY-----\nCAKEY\n-----END PRIVATE KEY-----\n")
    os.chmod(tls_root / "ca.key", 0o600)
    spkis: dict[int, str] = {}
    for nid in node_ids:
        nd = tls_root / f"node-{nid}"
        nd.mkdir(mode=0o700)
        cert_der, spki_sha = _make_synthetic_cert_der(f"node-{nid}.hourwing", ca_seed + f"-n{nid}".encode("ascii"))
        spkis[nid] = spki_sha
        (nd / "ca.pem").write_bytes(ca_pem)
        (nd / "cert.pem").write_bytes(_der_pem("CERTIFICATE", cert_der))
        (nd / "key.pem").write_bytes(b"-----BEGIN PRIVATE KEY-----\nNODEKEY\n-----END PRIVATE KEY-----\n")
        os.chmod(nd / "key.pem", 0o600)
    return ca_sha, spkis


def _make_v2_manifest_and_catalog(store_dir: Path) -> None:
    """Create a minimal valid V2 MANIFEST + metadata/data catalog packs."""
    store_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    meta_pack = store_dir / "catalog-0000000000000001-0000000000000001.hwc"
    data_pack = store_dir / "catalog-0000000000000001-0000000000000002.hwc"
    meta_bytes = b"HWMCAT02" + b"\x00" * 64
    data_bytes = b"HWMCAT02" + b"\x00" * 64
    meta_pack.write_bytes(meta_bytes)
    data_pack.write_bytes(data_bytes)
    os.chmod(meta_pack, 0o600)
    os.chmod(data_pack, 0o600)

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


def _make_v2_fixture(root: Path, *, cut_id: str = "cut-v2-01") -> tuple[Path, str, dict, dict[int, Path], Path]:
    """Create a complete 3-node V2 source snapshot fixture + matching receipt + fake inspect oracle."""
    attempt = "a" * 32
    ca_sha = "1" * 64
    cut_point = {
        "cluster_identity_digest": "2" * 64,
        "cluster_version": 1,
        "catalog_version": 3,
        "barrier_log_id": {"term": 1, "node_id": 1, "index": 10},
        "membership_log_id": {"term": 1, "node_id": 1, "index": 1},
        "membership_digest": "3" * 64,
        "catalog_digest": "4" * 64,
        "active_node_ids": [1, 2, 3],
        "topology_digest": "5" * 64,
    }
    cut_point_sha = "6" * 64
    expected_tablets_sha = "7" * 64
    spki_map = {"1": "a" * 64, "2": "b" * 64, "3": "c" * 64}
    nonces = {1: "11" * 16, 2: "22" * 16, 3: "33" * 16}

    snap_dirs: dict[int, Path] = {}
    receipt_nodes: list[dict] = []
    meta_by_node = {
        1: {"routes": [], "metadata_by_scope": {"10": {"m_a": [{"kind": "counter", "help": "h1", "unit": ""}]}}},
        2: {"routes": [], "metadata_by_scope": {"10": {"m_b": [{"kind": "gauge", "help": "h2", "unit": "s"}]}}},
        3: None,
    }
    for nid in (1, 2, 3):
        sdir = root / f"src-node-{nid}"
        sdir.mkdir(mode=0o700)
        payload = sdir / "payload"
        _make_node_snapshot(payload, nid)
        has_meta = False
        meta_sha = None
        if meta_by_node[nid] is not None:
            meta_bytes = (json.dumps(meta_by_node[nid], sort_keys=True) + "\n").encode("utf-8")
            mp = payload / "cluster_meta.json"
            mp.write_bytes(meta_bytes)
            os.chmod(mp, 0o600)
            has_meta = True
            meta_sha = online.sha256_bytes(meta_bytes)

        owner = {
            "format": online.OWNER_FORMAT_V2,
            "cut_id": cut_id,
            "attempt": attempt,
            "node_id": nid,
            "nonce": nonces[nid],
            "coordinator_node_id": 1,
            "created_at_ms": 1000,
        }
        (sdir / "owner.json").write_text(json.dumps(owner), encoding="utf-8")
        os.chmod(sdir / "owner.json", 0o600)

        files = []
        total_bytes = 0
        for p in sorted(payload.rglob("*")):
            if p.is_file():
                rel = p.relative_to(payload).as_posix()
                raw = p.read_bytes()
                files.append({"path": rel, "bytes": len(raw), "sha256": online.sha256_bytes(raw)})
                total_bytes += len(raw)

        tablet_table_sha = "8" * 64
        complete = {
            "format": online.NODE_COMPLETE_FORMAT_V2,
            "cut_id": cut_id,
            "attempt": attempt,
            "node_id": nid,
            "owner_nonce": nonces[nid],
            "generation": 1,
            "cut_point": cut_point,
            "cut_point_sha256": cut_point_sha,
            "ca_sha256": ca_sha,
            "leaf_spki_sha256": spki_map[str(nid)],
            "metadata_snapshot": {
                "has_file": has_meta,
                "sha256": meta_sha,
                "bytes": len((payload / "cluster_meta.json").read_bytes()) if has_meta else 0,
                "scopes": 1 if has_meta else 0,
            },
            "tablets": [],
            "tablet_table_sha256": tablet_table_sha,
            "files": files,
            "total_files": len(files),
            "total_bytes": total_bytes,
        }
        complete_bytes = json.dumps(complete, sort_keys=True).encode("utf-8")
        (sdir / "complete.json").write_bytes(complete_bytes)
        os.chmod(sdir / "complete.json", 0o600)
        snap_dirs[nid] = sdir
        receipt_nodes.append(
            {
                "node_id": nid,
                "snapshot_dir": str(sdir),
                "generation": 1,
                "cut_point_sha256": cut_point_sha,
                "owner": {"node_id": nid, "nonce": nonces[nid]},
                "complete_sha256": online.sha256_bytes(complete_bytes),
                "files": len(files),
                "bytes": total_bytes,
                "tablet_table_sha256": tablet_table_sha,
                "has_cluster_meta": has_meta,
                "cluster_meta_sha256": meta_sha,
            }
        )

    receipt = {
        "format": online.FORMAT_V2,
        "cut_id": cut_id,
        "attempt": attempt,
        "cluster": "t",
        "cluster_identity_sha256": "2" * 64,
        "source_ca_sha256": ca_sha,
        "source_leaf_spki_sha256_by_node": spki_map,
        "rf": 2,
        "cut_point": cut_point,
        "cut_point_sha256": cut_point_sha,
        "leader_node_id": 1,
        "leader_term": 1,
        "t_observed_ms": 1000,
        "unfrozen_at_ms": 1010,
        "completed_at_ms": 1020,
        "freeze_ms": 10,
        "check_passed": True,
        "expected_tablets_sha256": expected_tablets_sha,
        "nodes": receipt_nodes,
    }
    receipt_bytes = (json.dumps(receipt, sort_keys=True, indent=2) + "\n").encode("utf-8")
    receipt_path = root / "cut.json"
    receipt_path.write_bytes(receipt_bytes)
    os.chmod(receipt_path, 0o600)
    cfg_path = root / "cluster.json"
    cfg_path.write_text('{"cluster":"t","tablets":1}\n', encoding="utf-8")
    os.chmod(cfg_path, 0o600)
    return receipt_path, online.sha256_bytes(receipt_bytes), receipt, snap_dirs, cfg_path


def _fake_inspect_for(receipt: dict):
    node_meta = {n["node_id"]: (n["has_cluster_meta"], n["cluster_meta_sha256"]) for n in receipt["nodes"]}
    expected_tablets = [
        {
            "scope_group": 0,
            "tablet_id": 1,
            "epoch": 2,
            "allocated_epoch": 2,
            "primary": 1,
            "secondary": 2,
            "committed_seq": 5,
        }
    ]

    def _inspect(_bin: Path, node_dir: Path) -> dict:
        nid = int(node_dir.name.split("-", 1)[1])
        actual = []
        if nid == 1:
            actual.append(
                {
                    "scope_group": 0,
                    "tablet_id": 1,
                    "epoch": 2,
                    "fenced_epoch": 2,
                    "role": "primary",
                    "durable_seq": 10,
                    "committed_seq": 10,
                    "checkpoint_cut_seq": 10,
                }
            )
        elif nid == 2:
            actual.append(
                {
                    "scope_group": 0,
                    "tablet_id": 1,
                    "epoch": 2,
                    "fenced_epoch": 2,
                    "role": "secondary",
                    "durable_seq": 10,
                    "committed_seq": 10,
                    "checkpoint_cut_seq": 10,
                }
            )
        has_m, m_sha = node_meta[nid]
        return {
            "format": online.INSPECT_FORMAT_V2,
            "node_id": nid,
            "cluster_name": receipt["cluster"],
            "tablets": 1,
            "rf": receipt["rf"],
            "genesis_peers": {"1": "127.0.0.1:9301", "2": "127.0.0.1:9302", "3": "127.0.0.1:9303"},
            "cut_point": receipt["cut_point"],
            "cut_point_sha256": receipt["cut_point_sha256"],
            "expected_tablets": expected_tablets,
            "expected_tablets_sha256": receipt["expected_tablets_sha256"],
            "actual_tablets": actual,
            "manifest_seq": 1,
            "is_v2_catalog": True,
            "active_wal_segment_seq": 1,
            "closed_wal_segments": [],
            "referenced_store_files": ["MANIFEST"],
            "has_cluster_meta": has_m,
            "cluster_meta_sha256": m_sha,
        }

    return _inspect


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

        skewed = json.loads(json.dumps(good))
        skewed["nodes"][1]["tablets"][0]["durable_seq"] = 9
        skewed["nodes"][1]["tablets"][0]["committed_seq"] = 9
        with self.assertRaises(offline.BackupError):
            online.validate_cut_receipt(skewed)

        dirty = json.loads(json.dumps(good))
        dirty["nodes"][0]["tablets"][0]["durable_seq"] = 11
        with self.assertRaises(offline.BackupError):
            online.validate_cut_receipt(dirty)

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

    def test_v2_export_assemble_verify_restore_single_node_and_metadata_merge(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            os.chmod(root, 0o700)
            fake_bin = root / "hourwing"
            fake_bin.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
            os.chmod(fake_bin, 0o700)

            receipt_path, receipt_sha, receipt, snap_dirs, cfg_path = _make_v2_fixture(root)
            exported: dict[int, Path] = {}
            for nid in (1, 2, 3):
                out_dir = root / f"export-{nid}"
                rc = online.main([
                    "export-node",
                    "--receipt", str(receipt_path),
                    "--receipt-sha256", receipt_sha,
                    "--node", str(nid),
                    "--snapshot", str(snap_dirs[nid]),
                    "--out", str(out_dir),
                ])
                self.assertEqual(rc, 0)
                exported[nid] = out_dir

            # Wrong --receipt-sha256 fails closed.
            self.assertEqual(
                online.main([
                    "export-node",
                    "--receipt", str(receipt_path),
                    "--receipt-sha256", "0" * 64,
                    "--node", "1",
                    "--snapshot", str(snap_dirs[1]),
                    "--out", str(root / "export-bad"),
                ]),
                1,
            )

            bundle = root / "bundle-v2"
            with mock.patch.object(online, "run_backup_inspect", side_effect=_fake_inspect_for(receipt)):
                _, checksum, _, _ = online.assemble_v2_bundle(
                    receipt_path=receipt_path,
                    receipt_sha256=receipt_sha,
                    node_dirs=exported,
                    config_path=cfg_path,
                    backup_path=bundle,
                    hourwing_bin=fake_bin,
                )
                self.assertEqual(len(checksum), 64)
                # Verify succeeds with matching D and rejects wrong D.
                self.assertEqual(
                    online.main(["verify", "--backup", str(bundle), "--sha256", checksum, "--hourwing-bin", str(fake_bin)]),
                    0,
                )
                self.assertEqual(
                    online.main(["verify", "--backup", str(bundle), "--sha256", "0" * 64, "--hourwing-bin", str(fake_bin)]),
                    1,
                )

                # Full restore merges node-1 + node-2 cluster_meta.json into all founding nodes
                # and emits separate derived-metadata-manifest.json without modifying bundle.
                new_tls = root / "fresh-ca"
                new_ca_sha, _ = _make_synthetic_tls_dir(new_tls, b"fresh-independent-ca-seed")
                restored_all = root / "restored-all"
                self.assertEqual(
                    online.main([
                        "restore",
                        "--backup", str(bundle),
                        "--sha256", checksum,
                        "--out", str(restored_all),
                        "--isolation", "isolated-network",
                        "--new-tls-dir", str(new_tls),
                        "--hourwing-bin", str(fake_bin),
                    ]),
                    0,
                )
                dm = json.loads((restored_all / "derived-metadata-manifest.json").read_text(encoding="utf-8"))
                self.assertEqual(dm["isolation"], "isolated-network")
                self.assertEqual(dm["new_ca_sha256"], new_ca_sha)
                self.assertFalse((restored_all / "tls" / "ca.key").exists())
                for nid in (1, 2, 3):
                    merged = json.loads((restored_all / f"node-{nid}" / "cluster_meta.json").read_text(encoding="utf-8"))
                    self.assertEqual(set(merged["metadata_by_scope"]["10"].keys()), {"m_a", "m_b"})
                    self.assertTrue((restored_all / "tls" / f"node-{nid}" / "cert.pem").is_file())
                    self.assertFalse((restored_all / "tls" / f"node-{nid}" / "ca.key").exists())

                # Single-node restore publishes ONLY node-3 + its own TLS + cluster.json + derived manifest.
                restored_3 = root / "restored-3"
                self.assertEqual(
                    online.main([
                        "restore",
                        "--backup", str(bundle),
                        "--sha256", checksum,
                        "--node", "3",
                        "--out", str(restored_3),
                        "--isolation", "source-stopped",
                        "--new-tls-dir", str(new_tls / "node-3"),
                        "--hourwing-bin", str(fake_bin),
                    ]),
                    0,
                )
                self.assertTrue((restored_3 / "node-3" / "cluster_meta.json").is_file())
                self.assertTrue((restored_3 / "tls" / "node-3" / "key.pem").is_file())
                self.assertFalse((restored_3 / "node-1").exists())
                self.assertFalse((restored_3 / "tls" / "node-1").exists())

                # Source bundle remains byte-for-byte valid after restore.
                self.assertEqual(
                    online.main(["verify", "--backup", str(bundle), "--sha256", checksum, "--hourwing-bin", str(fake_bin)]),
                    0,
                )

    def test_v2_rejects_malicious_inputs_dup_keys_bool_int_traversal_and_swapped_nodes(self):
        # Duplicate JSON key rejected.
        with self.assertRaises(offline.BackupError):
            online.parse_json_strict(b'{"a":1,"a":2}', "dup")
        # Path traversal rejected.
        for bad in ("../etc/passwd", "/abs/path", "a/../b", "a\\b", "a\x00b"):
            with self.assertRaises(offline.BackupError):
                online.validate_relative_path(bad)
        # Bool masquerading as int rejected in V2 receipt.
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            os.chmod(root, 0o700)
            _, _, receipt, snap_dirs, _ = _make_v2_fixture(root)
            bad_receipt = json.loads(json.dumps(receipt))
            bad_receipt["rf"] = True
            with self.assertRaises(offline.BackupError):
                online.validate_v2_receipt(bad_receipt)

            # Swapped node directories rejected by owner.json / complete.json check.
            with self.assertRaises(offline.BackupError):
                online._validate_source_node_snapshot_dir(snap_dirs[2], receipt, receipt["nodes"][0])

    def test_create_skips_cleanup_on_failure_and_does_not_swallow_cleanup_error(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            os.chmod(root, 0o700)
            fake_bin = root / "hourwing"
            fake_bin.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
            os.chmod(fake_bin, 0o700)

            _, _, receipt, snap_dirs, cfg = _make_v2_fixture(root, cut_id="cut-b3-v2")
            # Case 1: missing snapshot_dir -> packaging fails and NEVER triggers cleanup.
            bad_receipt = json.loads(json.dumps(receipt))
            bad_receipt["nodes"][1]["snapshot_dir"] = str(root / "missing-snap")
            calls: list[str] = []

            def fake_post_fail(_url, endpoint, _payload, _token):
                calls.append(endpoint)
                if endpoint == "/api/v1/cluster/backup/v2/cut":
                    return {"state": "complete", "attempt": bad_receipt["attempt"], "receipt": bad_receipt}
                raise AssertionError(f"unexpected call {endpoint}")

            args = argparse.Namespace(
                url="http://127.0.0.1:9999",
                config=cfg,
                tls_dir=None,
                backup=root / "bundle-fail",
                cut_id="cut-b3-v2",
                snapshot_root=None,
                hourwing_bin=fake_bin,
                bearer_token_file=None,
                timeout=30,
                keep_node_snapshots=False,
            )
            with mock.patch.object(online, "post_json", side_effect=fake_post_fail):
                with self.assertRaises(offline.BackupError):
                    online.create_online_backup(args)
            self.assertEqual(calls, ["/api/v1/cluster/backup/v2/cut"])
            self.assertFalse((root / "bundle-fail").exists())

            # Case 2: bundle succeeds, cleanup fails -> bundle preserved & error NOT swallowed.
            def fake_post_cleanup_err(_url, endpoint, _payload, _token):
                if endpoint == "/api/v1/cluster/backup/v2/cut":
                    return {"state": "complete", "attempt": receipt["attempt"], "receipt": receipt}
                if endpoint == "/api/v1/cluster/backup/v2/cleanup":
                    raise offline.BackupError("node-2 unreachable during cleanup")
                raise AssertionError(f"unexpected call {endpoint}")

            bundle_ok = root / "bundle-ok"
            args_ok = argparse.Namespace(
                url="http://127.0.0.1:9999",
                config=cfg,
                tls_dir=None,
                backup=bundle_ok,
                cut_id="cut-b3-v2",
                snapshot_root=None,
                hourwing_bin=fake_bin,
                bearer_token_file=None,
                timeout=30,
                keep_node_snapshots=False,
            )
            with mock.patch.object(online, "post_json", side_effect=fake_post_cleanup_err), \
                    mock.patch.object(online, "run_backup_inspect", side_effect=_fake_inspect_for(receipt)):
                with self.assertRaises(offline.BackupError):
                    online.create_online_backup(args_ok)
            self.assertTrue(bundle_ok.is_dir(), "published bundle must not be revoked on cleanup error")

    def test_b2_restore_refuses_missing_isolation_and_new_tls_dir(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            os.chmod(root, 0o700)
            fake_bin = root / "hourwing"
            fake_bin.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
            os.chmod(fake_bin, 0o700)
            receipt_path, receipt_sha, receipt, snap_dirs, cfg_path = _make_v2_fixture(root, cut_id="cut-b2-guard")
            bundle = root / "bundle-b2"
            with mock.patch.object(online, "run_backup_inspect", side_effect=_fake_inspect_for(receipt)):
                _, checksum, _, _ = online.assemble_v2_bundle(
                    receipt_path=receipt_path,
                    receipt_sha256=receipt_sha,
                    node_dirs=snap_dirs,
                    config_path=cfg_path,
                    backup_path=bundle,
                    hourwing_bin=fake_bin,
                )
                # B2: restore without --isolation and --new-tls-dir MUST be rejected.
                out_dir = root / "restored-no-isolation"
                try:
                    rc = online.main([
                        "restore",
                        "--backup", str(bundle),
                        "--sha256", checksum,
                        "--out", str(out_dir),
                        "--hourwing-bin", str(fake_bin),
                    ])
                except SystemExit as exc:
                    rc = exc.code if isinstance(exc.code, int) else 2
                self.assertNotEqual(
                    rc,
                    0,
                    "B2: restore must reject omitting --isolation and --new-tls-dir",
                )
                self.assertFalse(out_dir.exists())

                # B2: reusing source CA fingerprint fails closed.
                same_ca_dir = root / "reused-source-ca"
                same_ca_sha, _ = _make_synthetic_tls_dir(same_ca_dir, b"reused-src")
                receipt_same = json.loads(json.dumps(receipt))
                receipt_same["source_ca_sha256"] = same_ca_sha
                with self.assertRaises(offline.BackupError):
                    online.validate_new_tls_dir_for_restore(
                        same_ca_dir, [1, 2, 3], receipt_same, single_node_mode=False
                    )

                # B2: ca.key copied into a node directory fails closed.
                bad_ca_key_dir = root / "bad-cakey"
                _make_synthetic_tls_dir(bad_ca_key_dir, b"cakey-leak")
                (bad_ca_key_dir / "node-1" / "ca.key").write_bytes(b"LEAKED")
                with self.assertRaises(offline.BackupError):
                    online.validate_new_tls_dir_for_restore(
                        bad_ca_key_dir, [1, 2, 3], receipt, single_node_mode=False
                    )

                # B2: mixed CA across node-1 and node-2 fails closed.
                mix_a = root / "mix-a"
                mix_b = root / "mix-b"
                _make_synthetic_tls_dir(mix_a, b"mix-a-seed")
                _make_synthetic_tls_dir(mix_b, b"mix-b-seed")
                for fname in ("ca.pem", "cert.pem", "key.pem"):
                    (mix_a / "node-2" / fname).write_bytes((mix_b / "node-2" / fname).read_bytes())
                with self.assertRaises(offline.BackupError):
                    online.validate_new_tls_dir_for_restore(
                        mix_a, [1, 2, 3], receipt, single_node_mode=False
                    )

                # B2: swapped node certificate (node-1 cert in node-2) fails closed.
                swap_dir = root / "swap-node-cert"
                _make_synthetic_tls_dir(swap_dir, b"swap-seed")
                (swap_dir / "node-2" / "cert.pem").write_bytes((swap_dir / "node-1" / "cert.pem").read_bytes())
                with self.assertRaises(offline.BackupError):
                    online.validate_new_tls_dir_for_restore(
                        swap_dir, [1, 2, 3], receipt, single_node_mode=False
                    )


if __name__ == "__main__":
    unittest.main()

# SPDX-License-Identifier: Apache-2.0
"""Offline regressions for tools/backup/cluster_inventory.py."""

from __future__ import annotations

from contextlib import redirect_stderr, redirect_stdout
import io
import json
import os
from pathlib import Path
import shutil
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))
import cluster_inventory as ci  # noqa: E402
import online  # noqa: E402
import snapshot_inventory as inv  # noqa: E402
from test_online_backup import _make_v2_fixture  # noqa: E402


class ClusterInventoryTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.work = Path(tmp.name).resolve()

    def _build_cluster(
        self,
        name: str,
        *,
        active_ids: tuple[int, ...] = (1, 2, 3),
        cut_id: str = "cut-v2-01",
    ) -> dict:
        base = self.work / name
        base.mkdir(parents=True)
        receipt, digest, doc, sources, _ = _make_v2_fixture(base, cut_id=cut_id, active_ids=active_ids)
        roots: dict[int, Path] = {}
        for nid in active_ids:
            root = base / f"host-{nid}" / "backups-v2"
            root.mkdir(parents=True)
            sources[nid].rename(root / cut_id)
            roots[nid] = root
        return {
            "base": base,
            "receipt": receipt,
            "digest": digest,
            "doc": doc,
            "cut_id": cut_id,
            "active_ids": list(active_ids),
            "roots": roots,
        }

    def _write_report(self, path: Path, report: dict) -> Path:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(report, sort_keys=True, indent=2) + "\n", encoding="utf-8")
        return path

    def _scan_to_file(
        self,
        cluster: dict,
        nid: int,
        out_path: Path,
        *,
        with_receipt: bool = True,
        **kwargs,
    ) -> Path:
        if with_receipt:
            report = inv.inventory(
                cluster["roots"][nid],
                nid,
                receipt=cluster["receipt"],
                receipt_sha256=cluster["digest"],
                **kwargs,
            )
        else:
            report = inv.inventory(cluster["roots"][nid], nid, **kwargs)
        return self._write_report(out_path, report)

    def _run_cli(self, args: list[str], expected_code: int, *, secrets: tuple[str, ...] = ()) -> dict:
        stdout, stderr = io.StringIO(), io.StringIO()
        with redirect_stdout(stdout), redirect_stderr(stderr):
            status = ci.main(args)
        self.assertEqual(status, expected_code, stdout.getvalue())
        self.assertEqual(stderr.getvalue(), "")
        out = stdout.getvalue()
        for secret in (
            str(self.work),
            "snapshot_dir",
            "tablet-identity.json",
            "do-not-print",
            *secrets,
        ):
            self.assertNotIn(secret, out)
        return json.loads(out)

    def _cluster_secrets(self, cluster: dict) -> tuple[str, ...]:
        public_digests = (
            cluster["digest"],
            cluster["doc"]["cut_point_sha256"],
            cluster["doc"]["cluster_identity_sha256"],
        )
        nonces = tuple(
            n["owner"]["nonce"]
            for n in cluster["doc"]["nodes"]
            if not any(n["owner"]["nonce"] in d for d in public_digests)
        )
        return (cluster["cut_id"], cluster["doc"]["attempt"], *nonces)

    def _re_sign_second_receipt_same_cut(
        self,
        name: str,
        *,
        active_ids: tuple[int, ...] = (1, 2, 3),
        cut_id: str = "cut-v2-01",
        attempt: str = "b" * 32,
        extra_files_on_node: int | None = None,
    ) -> dict:
        """Create a distinct V2 receipt and snapshots sharing the exact same cut_id."""
        cluster = self._build_cluster(name, active_ids=active_ids, cut_id=cut_id)
        doc = cluster["doc"]
        doc["attempt"] = attempt
        doc["cut_point_sha256"] = "9" * 64
        doc["cut_point"]["catalog_version"] = 99
        for node_entry in doc["nodes"]:
            nid = node_entry["node_id"]
            snap = cluster["roots"][nid] / cut_id
            new_nonce = f"ba5e{nid:04d}{'e' * 24}"
            node_entry["owner"]["nonce"] = new_nonce
            node_entry["cut_point_sha256"] = doc["cut_point_sha256"]

            owner = json.loads((snap / "owner.json").read_text(encoding="utf-8"))
            owner["attempt"] = attempt
            owner["nonce"] = new_nonce
            (snap / "owner.json").write_text(json.dumps(owner), encoding="utf-8")

            if extra_files_on_node == nid:
                for idx in (1, 2):
                    extra = snap / "payload" / f"extra-segment-{idx}.part"
                    extra.write_bytes(b"extra-payload-bytes-for-second-receipt")
                    os.chmod(extra, 0o600)

            files = []
            total_bytes = 0
            payload = snap / "payload"
            for p in sorted(payload.rglob("*")):
                if p.is_file():
                    rel = p.relative_to(payload).as_posix()
                    raw = p.read_bytes()
                    files.append({"path": rel, "bytes": len(raw), "sha256": online.sha256_bytes(raw)})
                    total_bytes += len(raw)

            complete = json.loads((snap / "complete.json").read_text(encoding="utf-8"))
            complete["attempt"] = attempt
            complete["owner_nonce"] = new_nonce
            complete["cut_point"] = doc["cut_point"]
            complete["cut_point_sha256"] = doc["cut_point_sha256"]
            complete["files"] = files
            complete["total_files"] = len(files)
            complete["total_bytes"] = total_bytes
            complete_bytes = json.dumps(complete, sort_keys=True).encode("utf-8")
            (snap / "complete.json").write_bytes(complete_bytes)
            node_entry["complete_sha256"] = online.sha256_bytes(complete_bytes)
            node_entry["files"] = len(files)
            node_entry["bytes"] = total_bytes

        raw = (json.dumps(doc, sort_keys=True, indent=2) + "\n").encode("utf-8")
        cluster["receipt"].write_bytes(raw)
        cluster["digest"] = online.sha256_bytes(raw)
        return cluster

    def test_three_and_six_node_before_after_reconciliation_and_read_only(self):
        for active_ids in ((1, 2, 3), (1, 2, 3, 4, 5, 6)):
            with self.subTest(nodes=len(active_ids)):
                cluster = self._build_cluster(f"ba-{len(active_ids)}", active_ids=active_ids)
                rep_dir = cluster["base"] / "reports"
                before_args: list[str] = []
                after_args: list[str] = []

                for nid in active_ids:
                    bp = self._scan_to_file(cluster, nid, rep_dir / f"before-{nid}.json")
                    before_args.extend(["--before-report", f"{nid}={bp}"])

                # Move snapshots out of each node's backups-v2 root to represent post-cleanup state.
                archived = cluster["base"] / "removed-out-of-scope"
                archived.mkdir()
                for nid in active_ids:
                    (cluster["roots"][nid] / cluster["cut_id"]).rename(archived / f"node-{nid}")
                    ap = self._scan_to_file(cluster, nid, rep_dir / f"after-{nid}.json")
                    after_args.extend(["--after-report", f"{nid}={ap}"])

                def fingerprints():
                    return {p: inv._fingerprint(p.lstat()) for p in [cluster["base"], *cluster["base"].rglob("*")]}

                before_fs = fingerprints()
                proof = ["--receipt", str(cluster["receipt"]), "--receipt-sha256", cluster["digest"]]
                with mock.patch.object(online, "request_json", side_effect=AssertionError), \
                        mock.patch.object(online, "sha256_file_fd", side_effect=AssertionError):
                    result = self._run_cli(
                        proof + before_args + after_args,
                        0,
                        secrets=self._cluster_secrets(cluster),
                    )
                self.assertEqual(before_fs, fingerprints())
                self.assertEqual(result["format"], ci.FORMAT_VERSION)
                self.assertEqual(result["mode"], "before_after_reports")
                self.assertFalse(result["cleanup_authorized"])
                self.assertFalse(result["restore_verified"])
                self.assertEqual(result["reconciliation_status"], "clean_with_evidence_boundaries")
                self.assertEqual(result["receipt"]["expected_node_ids"], list(active_ids))
                self.assertEqual(result["receipt"]["receipt_sha256"], cluster["digest"])
                self.assertEqual(result["receipt"]["cut_point_sha256"], cluster["doc"]["cut_point_sha256"])

                # Legacy 120 reports never count as full-receipt confirmed.
                self.assertEqual(result["before"]["summary"]["confirmed_present_node_ids"], [])
                self.assertEqual(result["before"]["summary"]["cut_id_only_present_node_ids"], list(active_ids))
                self.assertEqual(result["before"]["summary"]["unverified_receipt_binding_node_ids"], list(active_ids))
                self.assertEqual(result["after"]["summary"]["absent_in_scan_node_ids"], list(active_ids))
                self.assertEqual(result["after"]["summary"]["trash_residual_node_ids"], [])
                for boundary in (
                    "report_missing_receipt_sha256",
                    "report_missing_attempt_binding",
                    "report_missing_cut_point_sha256",
                    "report_missing_node_attestation",
                    "report_missing_experiment_attribution",
                    "payload_hashes_not_checked",
                    "physical_host_identity_unverified",
                ):
                    self.assertIn(boundary, result["evidence_boundaries"])

                comp = result["comparison_summary"]
                self.assertEqual(comp["complete_to_absent_node_ids"], list(active_ids))
                self.assertEqual(comp["after_active_residual_node_ids"], [])
                self.assertEqual(comp["after_trash_residual_node_ids"], [])
                self.assertIsNone(comp["reclaimable_bytes"])
                self.assertFalse(comp["cleanup_authorized"])
                self.assertFalse(comp["restore_verified"])

                self.assertTrue(result["before"]["usage_summary"]["additive_only_complete_expected_nodes"]["all_expected_nodes_complete"])
                self.assertEqual(result["before"]["usage_summary"]["non_additive_fields_not_aggregated"], ci.NON_ADDITIVE_USAGE_FIELDS)
                self.assertIsNone(result["before"]["usage_summary"]["reclaimable_bytes"])
                self.assertEqual(result["after"]["usage_summary"]["additive_only_complete_expected_nodes"]["total_files"], 0)

                # Strict mode rejects unproven cut_id_only reports with exit 1.
                strict = self._run_cli(
                    proof + before_args + after_args + ["--strict-receipt-binding"],
                    1,
                    secrets=self._cluster_secrets(cluster),
                )
                self.assertEqual(strict["reconciliation_status"], "findings_detected")

    def test_single_report_set_three_and_six_nodes_and_mixed_presence(self):
        cluster = self._build_cluster("single-6", active_ids=(1, 2, 3, 4, 5, 6))
        rep_dir = cluster["base"] / "reports"
        args = ["--receipt", str(cluster["receipt"]), "--receipt-sha256", cluster["digest"]]
        paths = {}
        for nid in cluster["active_ids"]:
            paths[nid] = self._scan_to_file(cluster, nid, rep_dir / f"n-{nid}.json")
            args.extend(["--report", f"{nid}={paths[nid]}"])
        result = self._run_cli(args, 0, secrets=self._cluster_secrets(cluster))
        self.assertEqual(result["mode"], "single_reports")
        self.assertEqual(result["summary"]["cut_id_only_present_node_ids"], [1, 2, 3, 4, 5, 6])
        self.assertFalse(result["summary"]["mixed_presence"])

        # Remove node 6's snapshot so 5 nodes are complete and 1 is absent: mixed presence must fail closed.
        (cluster["roots"][6] / cluster["cut_id"]).rename(cluster["base"] / "removed-6")
        paths[6] = self._scan_to_file(cluster, 6, rep_dir / "n-6-absent.json")
        mixed_args = ["--receipt", str(cluster["receipt"]), "--receipt-sha256", cluster["digest"]]
        for nid in cluster["active_ids"]:
            mixed_args.extend(["--report", f"{nid}={paths[nid]}"])
        mixed = self._run_cli(mixed_args, 1, secrets=self._cluster_secrets(cluster))
        self.assertTrue(mixed["summary"]["mixed_presence"])
        self.assertEqual(mixed["summary"]["cut_id_only_present_node_ids"], [1, 2, 3, 4, 5])
        self.assertEqual(mixed["summary"]["absent_in_scan_node_ids"], [6])

    def test_live_roots_three_and_six_nodes_verified_receipt_and_duplicate_root(self):
        for active_ids in ((1, 2, 3), (1, 2, 3, 4, 5, 6)):
            with self.subTest(nodes=len(active_ids)):
                cluster = self._build_cluster(f"live-{len(active_ids)}", active_ids=active_ids)
                args = ["--receipt", str(cluster["receipt"]), "--receipt-sha256", cluster["digest"]]
                for nid in active_ids:
                    args.extend(["--node-root", f"{nid}={cluster['roots'][nid]}"])
                with mock.patch.object(online, "request_json", side_effect=AssertionError), \
                        mock.patch.object(online, "sha256_file_fd", side_effect=AssertionError):
                    result = self._run_cli(
                        args + ["--strict-receipt-binding"],
                        0,
                        secrets=self._cluster_secrets(cluster),
                    )
                self.assertEqual(result["mode"], "live_roots")
                self.assertEqual(result["reconciliation_status"], "clean_verified_receipt")
                self.assertEqual(result["summary"]["confirmed_present_node_ids"], list(active_ids))
                self.assertEqual(result["summary"]["cut_id_only_present_node_ids"], [])
                self.assertEqual(result["summary"]["unverified_receipt_binding_node_ids"], [])
                self.assertFalse(result["cleanup_authorized"])
                self.assertFalse(result["restore_verified"])

        # Sharing the exact same empty backups-v2 directory across two nodes must be caught as duplicate.
        c3 = self._build_cluster("live-dup-root", active_ids=(1, 2, 3))
        empty_root = c3["base"] / "empty" / "backups-v2"
        empty_root.mkdir(parents=True)
        dup = self._run_cli(
            [
                "--receipt", str(c3["receipt"]),
                "--receipt-sha256", c3["digest"],
                "--node-root", f"1={empty_root}",
                "--node-root", f"2={empty_root}",
                "--node-root", f"3={c3['roots'][3]}",
            ],
            1,
            secrets=self._cluster_secrets(c3),
        )
        self.assertEqual(dup["summary"]["duplicate_node_ids"], [1, 2])
        self.assertIn(1, dup["summary"]["conflict_node_ids"])
        self.assertIn(2, dup["summary"]["conflict_node_ids"])

        # Unexpected node root in live mode must surface in unexpected_node_ids without crashing.
        extra_root = c3["base"] / "extra-host" / "backups-v2"
        (extra_root / ".trash" / f"oldcut-{'c' * 32}-{'d' * 32}").mkdir(parents=True)
        unexp = self._run_cli(
            [
                "--receipt", str(c3["receipt"]),
                "--receipt-sha256", c3["digest"],
                "--node-root", f"1={c3['roots'][1]}",
                "--node-root", f"2={c3['roots'][2]}",
                "--node-root", f"3={c3['roots'][3]}",
                "--node-root", f"4={extra_root}",
            ],
            1,
            secrets=self._cluster_secrets(c3),
        )
        self.assertEqual(unexp["summary"]["unexpected_node_ids"], [4])
        self.assertIn(4, unexp["summary"]["trash_residual_node_ids"])

    def test_missing_duplicate_mismatched_and_unexpected_nodes_never_masked(self):
        cluster = self._build_cluster("anomalies-6", active_ids=(1, 2, 3, 4, 5, 6))
        rep_dir = cluster["base"] / "reports"
        reports = {nid: self._scan_to_file(cluster, nid, rep_dir / f"n-{nid}.json") for nid in cluster["active_ids"]}
        proof = ["--receipt", str(cluster["receipt"]), "--receipt-sha256", cluster["digest"]]

        # Missing node 6 cannot be masked by 5 healthy nodes.
        missing = self._run_cli(
            proof + [item for nid in (1, 2, 3, 4, 5) for item in ("--report", f"{nid}={reports[nid]}")],
            1,
            secrets=self._cluster_secrets(cluster),
        )
        self.assertEqual(missing["summary"]["missing_report_node_ids"], [6])
        self.assertEqual(missing["summary"]["missing_evidence_node_ids"], [6])
        self.assertFalse(missing["usage_summary"]["additive_only_complete_expected_nodes"]["all_expected_nodes_complete"])

        # Duplicate report for node 2 (distinct copy file) cannot be masked.
        dup_copy = rep_dir / "n-2-copy.json"
        shutil.copyfile(reports[2], dup_copy)
        dup_args = [item for nid in cluster["active_ids"] for item in ("--report", f"{nid}={reports[nid]}")]
        dup_args.extend(["--report", f"2={dup_copy}"])
        dup = self._run_cli(proof + dup_args, 1, secrets=self._cluster_secrets(cluster))
        self.assertEqual(dup["summary"]["duplicate_node_ids"], [2])
        self.assertEqual(dup["summary"]["conflict_node_ids"], [2])
        node2 = next(n for n in dup["nodes"] if n["node_id"] == 2)
        self.assertEqual(node2["report_count"], 2)
        self.assertIsNone(node2["usage"])

        # Swapped node 2 and node 3 reports -> mismatch caught on both.
        swap_args = [
            "--report", f"1={reports[1]}",
            "--report", f"2={reports[3]}",
            "--report", f"3={reports[2]}",
            "--report", f"4={reports[4]}",
            "--report", f"5={reports[5]}",
            "--report", f"6={reports[6]}",
        ]
        swap = self._run_cli(proof + swap_args, 1, secrets=self._cluster_secrets(cluster))
        self.assertEqual(swap["summary"]["mismatched_node_ids"], [2, 3])
        self.assertEqual(swap["summary"]["conflict_node_ids"], [2, 3])

        # Unexpected node 7 alongside 6 healthy nodes.
        node7_root = cluster["base"] / "host-7" / "backups-v2"
        node7_root.mkdir(parents=True)
        rep7 = self._write_report(rep_dir / "n-7.json", inv.inventory(node7_root, 7))
        extra_args = [item for nid in cluster["active_ids"] for item in ("--report", f"{nid}={reports[nid]}")]
        extra_args.extend(["--report", f"7={rep7}"])
        extra = self._run_cli(proof + extra_args, 1, secrets=self._cluster_secrets(cluster))
        self.assertEqual(extra["summary"]["unexpected_node_ids"], [7])
        self.assertEqual(extra["summary"]["conflict_node_ids"], [7])

        # Claimed expected node 6 given unexpected node 7's report.
        claim_unexp_args = [item for nid in (1, 2, 3, 4, 5) for item in ("--report", f"{nid}={reports[nid]}")]
        claim_unexp_args.extend(["--report", f"6={rep7}"])
        claim_unexp = self._run_cli(proof + claim_unexp_args, 1, secrets=self._cluster_secrets(cluster))
        self.assertEqual(claim_unexp["summary"]["mismatched_node_ids"], [6])
        self.assertEqual(claim_unexp["summary"]["unexpected_node_ids"], [7])
        self.assertEqual(claim_unexp["summary"]["conflict_node_ids"], [6, 7])

        # Claimed unexpected node 7 given expected node 6's report must NOT mark 6 as unexpected.
        unexp_claim_args = [item for nid in (1, 2, 3, 4, 5) for item in ("--report", f"{nid}={reports[nid]}")]
        unexp_claim_args.extend(["--report", f"7={reports[6]}"])
        unexp_claim = self._run_cli(proof + unexp_claim_args, 1, secrets=self._cluster_secrets(cluster))
        self.assertEqual(unexp_claim["summary"]["unexpected_node_ids"], [7])
        self.assertEqual(unexp_claim["summary"]["mismatched_node_ids"], [7])
        self.assertEqual(unexp_claim["summary"]["missing_report_node_ids"], [6])

    def test_same_cut_different_receipt_detection_and_legacy_boundary(self):
        c_a = self._build_cluster("same-cut-a", active_ids=(1, 2, 3), cut_id="shared-cut")
        c_b_diff_files = self._re_sign_second_receipt_same_cut(
            "same-cut-b-files", active_ids=(1, 2, 3), cut_id="shared-cut", attempt="b" * 32, extra_files_on_node=3,
        )
        c_b_same_size = self._re_sign_second_receipt_same_cut(
            "same-cut-b-same-size", active_ids=(1, 2, 3), cut_id="shared-cut", attempt="c" * 32, extra_files_on_node=None,
        )
        proof_a = ["--receipt", str(c_a["receipt"]), "--receipt-sha256", c_a["digest"]]
        secrets = self._cluster_secrets(c_a) + self._cluster_secrets(c_b_diff_files) + self._cluster_secrets(c_b_same_size)

        # 1. Live mode: node 3 has Receipt B's snapshot (same cut_id, different attempt/nonce/complete.json).
        live_conflict = self._run_cli(
            proof_a + [
                "--node-root", f"1={c_a['roots'][1]}",
                "--node-root", f"2={c_a['roots'][2]}",
                "--node-root", f"3={c_b_same_size['roots'][3]}",
            ],
            1,
            secrets=secrets,
        )
        self.assertEqual(live_conflict["summary"]["same_cut_different_receipt_node_ids"], [3])
        self.assertEqual(live_conflict["summary"]["conflict_node_ids"], [3])

        # 2. Report mode: node 3 report generated against Receipt B with different payload file count.
        rep_dir = c_a["base"] / "reports"
        r1 = self._scan_to_file(c_a, 1, rep_dir / "a-1.json")
        r2 = self._scan_to_file(c_a, 2, rep_dir / "a-2.json")
        r3_b_files = self._scan_to_file(c_b_diff_files, 3, rep_dir / "b-3-files.json")
        metrics_conflict = self._run_cli(
            proof_a + ["--report", f"1={r1}", "--report", f"2={r2}", "--report", f"3={r3_b_files}"],
            1,
            secrets=secrets,
        )
        self.assertEqual(metrics_conflict["summary"]["same_cut_different_receipt_node_ids"], [3])
        node3 = next(n for n in metrics_conflict["nodes"] if n["node_id"] == 3)
        self.assertIn("same_cut_receipt_metrics_conflict", node3["conflicts"])

        # 3. Report mode: legacy report from Receipt B with identical cut_id & file/byte count.
        # Must NEVER be promoted to confirmed_present; strict binding must reject it.
        r3_b_same = self._scan_to_file(c_b_same_size, 3, rep_dir / "b-3-same.json")
        legacy_boundary = self._run_cli(
            proof_a + ["--report", f"1={r1}", "--report", f"2={r2}", "--report", f"3={r3_b_same}"],
            0,
            secrets=secrets,
        )
        self.assertEqual(legacy_boundary["summary"]["confirmed_present_node_ids"], [])
        self.assertEqual(legacy_boundary["summary"]["unverified_receipt_binding_node_ids"], [1, 2, 3])
        self.assertIn("report_missing_receipt_sha256", legacy_boundary["evidence_boundaries"])
        self._run_cli(
            proof_a + ["--report", f"1={r1}", "--report", f"2={r2}", "--report", f"3={r3_b_same}", "--strict-receipt-binding"],
            1,
            secrets=secrets,
        )

        # 4. Report mode with optional provenance digest fields present and mismatched for same cut_id.
        r3_enriched_doc = json.loads(r3_b_same.read_text(encoding="utf-8"))
        r3_enriched_doc["receipt_snapshot"]["receipt_sha256"] = c_b_same_size["digest"]
        r3_enriched_doc["receipt_snapshot"]["cut_point_sha256"] = c_b_same_size["doc"]["cut_point_sha256"]
        r3_enriched_doc["receipt_snapshot"]["attempt_sha256"] = online.sha256_bytes(
            c_b_same_size["doc"]["attempt"].encode("ascii")
        )
        r3_enriched = self._write_report(rep_dir / "b-3-enriched.json", r3_enriched_doc)
        digest_conflict = self._run_cli(
            proof_a + ["--report", f"1={r1}", "--report", f"2={r2}", "--report", f"3={r3_enriched}"],
            1,
            secrets=secrets,
        )
        self.assertEqual(digest_conflict["summary"]["same_cut_different_receipt_node_ids"], [3])
        node3_e = next(n for n in digest_conflict["nodes"] if n["node_id"] == 3)
        self.assertIn("receipt_sha256_mismatch", node3_e["conflicts"])
        self.assertIn("cut_point_sha256_mismatch", node3_e["conflicts"])
        self.assertIn("attempt_sha256_mismatch", node3_e["conflicts"])

        # 5. Earlier attempt of the same cut_id lingering in .trash/ must not be masked by missing target.
        trash_dir = c_a["roots"][3] / ".trash"
        trash_dir.mkdir()
        (c_a["roots"][3] / "shared-cut").rename(c_a["base"] / "removed-a3")
        prev_attempt = "d" * 32
        old_snap = c_b_same_size["roots"][3] / "shared-cut"
        old_owner = json.loads((old_snap / "owner.json").read_text(encoding="utf-8"))
        old_owner["attempt"] = prev_attempt
        (old_snap / "owner.json").write_text(json.dumps(old_owner), encoding="utf-8")
        (old_snap / "complete.json").unlink()
        old_snap.rename(trash_dir / f"shared-cut-{prev_attempt}-{'e' * 32}")
        r3_old_trash = self._scan_to_file(c_a, 3, rep_dir / "a-3-old-trash.json")
        # Move node 1 & 2 out as well so only node 3's earlier-attempt trash remains.
        (c_a["roots"][1] / "shared-cut").rename(c_a["base"] / "removed-a1")
        (c_a["roots"][2] / "shared-cut").rename(c_a["base"] / "removed-a2")
        r1_abs = self._scan_to_file(c_a, 1, rep_dir / "a-1-abs.json")
        r2_abs = self._scan_to_file(c_a, 2, rep_dir / "a-2-abs.json")
        old_trash = self._run_cli(
            proof_a + ["--report", f"1={r1_abs}", "--report", f"2={r2_abs}", "--report", f"3={r3_old_trash}"],
            1,
            secrets=secrets,
        )
        self.assertEqual(old_trash["summary"]["same_cut_different_receipt_node_ids"], [3])
        self.assertEqual(old_trash["summary"]["same_cut_trash_residual_node_ids"], [3])
        self.assertEqual(old_trash["summary"]["trash_residual_node_ids"], [3])

        # 6. Report generated against a completely different cut_id must be flagged as cut_id_mismatch.
        c_other = self._build_cluster("other-cut", active_ids=(1, 2, 3), cut_id="unrelated-cut-99")
        r3_other = self._scan_to_file(c_other, 3, rep_dir / "other-3.json")
        cut_mismatch = self._run_cli(
            proof_a + ["--report", f"1={r1}", "--report", f"2={r2}", "--report", f"3={r3_other}"],
            1,
            secrets=secrets + self._cluster_secrets(c_other),
        )
        self.assertEqual(cut_mismatch["summary"]["conflict_node_ids"], [3])
        node3_other = next(n for n in cut_mismatch["nodes"] if n["node_id"] == 3)
        self.assertIn("cut_id_mismatch", node3_other["conflicts"])

    def test_incomplete_scan_unverified_scan_and_trash_or_after_residuals_never_masked(self):
        cluster = self._build_cluster("residuals-6", active_ids=(1, 2, 3, 4, 5, 6))
        rep_dir = cluster["base"] / "reports"
        proof = ["--receipt", str(cluster["receipt"]), "--receipt-sha256", cluster["digest"]]
        secrets = self._cluster_secrets(cluster)

        before_paths = {nid: self._scan_to_file(cluster, nid, rep_dir / f"b-{nid}.json") for nid in cluster["active_ids"]}

        # 1. Incomplete scan on node 4 (max_entries=1) cannot be masked by 5 complete nodes.
        partial4 = self._scan_to_file(cluster, 4, rep_dir / "partial-4.json", max_entries=1)
        partial_args = [
            item for nid in cluster["active_ids"]
            for item in ("--report", f"{nid}={partial4 if nid == 4 else before_paths[nid]}")
        ]
        partial = self._run_cli(proof + partial_args, 1, secrets=secrets)
        self.assertEqual(partial["summary"]["incomplete_scan_node_ids"], [4])
        self.assertEqual(partial["summary"]["missing_evidence_node_ids"], [4])
        self.assertFalse(partial["usage_summary"]["additive_only_complete_expected_nodes"]["all_expected_nodes_complete"])

        # 2. Report scanned without receipt on node 2 cannot pass as confirmed.
        no_receipt2 = self._scan_to_file(cluster, 2, rep_dir / "no-receipt-2.json", with_receipt=False)
        nr_args = [
            item for nid in cluster["active_ids"]
            for item in ("--report", f"{nid}={no_receipt2 if nid == 2 else before_paths[nid]}")
        ]
        no_rec = self._run_cli(proof + nr_args, 1, secrets=secrets)
        self.assertEqual(no_rec["summary"]["missing_evidence_node_ids"], [2])
        node2 = next(n for n in no_rec["nodes"] if n["node_id"] == 2)
        self.assertIn("report_scanned_without_receipt", node2["evidence_gaps"])

        # 3. Before/after where nodes 1..4 clean up, node 5 is stuck in .trash/, node 6 stays active.
        archived = cluster["base"] / "archived"
        archived.mkdir()
        for nid in (1, 2, 3, 4):
            (cluster["roots"][nid] / cluster["cut_id"]).rename(archived / f"n-{nid}")
        # Add an unrelated cut in node 1's .trash/ to ensure other-cut trash is also surfaced.
        (cluster["roots"][1] / ".trash" / f"older-cut-{'c' * 32}-{'d' * 32}").mkdir(parents=True)
        # Move node 5's target snapshot into .trash/ and remove complete.json (partial cleanup).
        trash5 = cluster["roots"][5] / ".trash"
        trash5.mkdir()
        dst5 = trash5 / f"{cluster['cut_id']}-{cluster['doc']['attempt']}-{'f' * 32}"
        (cluster["roots"][5] / cluster["cut_id"]).rename(dst5)
        (dst5 / "complete.json").unlink()
        # Leave node 6's snapshot active (cleanup did not remove it).

        after_paths = {nid: self._scan_to_file(cluster, nid, rep_dir / f"a-{nid}.json") for nid in cluster["active_ids"]}
        ba_args = (
            [item for nid in cluster["active_ids"] for item in ("--before-report", f"{nid}={before_paths[nid]}")]
            + [item for nid in cluster["active_ids"] for item in ("--after-report", f"{nid}={after_paths[nid]}")]
        )
        ba = self._run_cli(proof + ba_args, 1, secrets=secrets)
        comp = ba["comparison_summary"]
        self.assertEqual(comp["complete_to_absent_node_ids"], [2, 3, 4])
        self.assertEqual(comp["after_active_residual_node_ids"], [6])
        self.assertEqual(comp["after_trash_residual_node_ids"], [1, 5])
        self.assertEqual(ba["after"]["summary"]["other_cut_trash_residual_node_ids"], [1])
        self.assertEqual(ba["after"]["summary"]["same_cut_trash_residual_node_ids"], [5])

        # 4. Anomalous transition: node 2 absent before cleanup, present after cleanup.
        anom_before = [
            item for nid in cluster["active_ids"]
            for item in ("--before-report", f"{nid}={after_paths[2] if nid == 2 else before_paths[nid]}")
        ]
        anom_after = [
            item for nid in cluster["active_ids"]
            for item in ("--after-report", f"{nid}={before_paths[2] if nid == 2 else after_paths[nid]}")
        ]
        anom = self._run_cli(proof + anom_before + anom_after, 1, secrets=secrets)
        self.assertIn(2, anom["comparison_summary"]["anomalous_transition_node_ids"])

    def test_per_node_active_trash_shared_inode_and_non_additive_usage_accounting(self):
        cluster = self._build_cluster("usage-3", active_ids=(1, 2, 3))
        rep_dir = cluster["base"] / "reports"
        # Hard-link a sparse file between active and .trash on node 1.
        extra_active = cluster["roots"][1] / "other-active" / "payload"
        extra_trash = cluster["roots"][1] / ".trash" / f"other-trash-{'b' * 32}-{'c' * 32}" / "payload"
        extra_active.mkdir(parents=True)
        extra_trash.mkdir(parents=True)
        sparse = extra_active / "sparse.part"
        with sparse.open("wb") as output:
            output.seek(2 * 1024 * 1024)
            output.write(b"x")
        os.link(sparse, extra_trash / "same-inode.part")

        paths = {nid: self._scan_to_file(cluster, nid, rep_dir / f"u-{nid}.json") for nid in (1, 2, 3)}
        args = ["--receipt", str(cluster["receipt"]), "--receipt-sha256", cluster["digest"]]
        for nid in (1, 2, 3):
            args.extend(["--report", f"{nid}={paths[nid]}"])
        result = self._run_cli(args, 1, secrets=self._cluster_secrets(cluster))
        self.assertEqual(result["summary"]["shared_active_trash_inode_node_ids"], [1])
        self.assertEqual(result["summary"]["other_cut_trash_residual_node_ids"], [1])

        node1 = next(n for n in result["nodes"] if n["node_id"] == 1)
        overlap = node1["usage"]["active_trash_overlap"]
        st = sparse.stat()
        self.assertEqual(overlap["shared_inodes"], 1)
        self.assertEqual(overlap["shared_unique_logical_bytes"], st.st_size)
        if hasattr(st, "st_blocks"):
            self.assertEqual(overlap["shared_allocated_bytes"], st.st_blocks * 512)
        self.assertIsNone(node1["usage"]["reclaimable_bytes"])
        self.assertIsNone(result["usage_summary"]["reclaimable_bytes"])
        self.assertEqual(
            result["usage_summary"]["non_additive_fields_not_aggregated"],
            ci.NON_ADDITIVE_USAGE_FIELDS,
        )
        # Cluster usage summary must never fabricate unique_inodes or allocated_bytes totals.
        additive = result["usage_summary"]["additive_only_complete_expected_nodes"]
        for forbidden in ci.NON_ADDITIVE_USAGE_FIELDS:
            self.assertNotIn(forbidden, additive)

        # Tampered report with non-null reclaimable_bytes is rejected with exit 2.
        bad_reclaim = json.loads(paths[2].read_text(encoding="utf-8"))
        bad_reclaim["usage"]["reclaimable_bytes"] = 123
        bad_reclaim_path = self._write_report(rep_dir / "bad-reclaim.json", bad_reclaim)
        err = self._run_cli(
            [
                "--receipt", str(cluster["receipt"]),
                "--receipt-sha256", cluster["digest"],
                "--report", f"1={paths[1]}",
                "--report", f"2={bad_reclaim_path}",
                "--report", f"3={paths[3]}",
            ],
            2,
            secrets=self._cluster_secrets(cluster),
        )
        self.assertEqual(err["issues"], ["invalid_report_schema"])

        # Tampered report with active.files + trash.files != total.files is flagged as conflict.
        bad_sum = json.loads(paths[2].read_text(encoding="utf-8"))
        bad_sum["usage"]["files"] += 5
        bad_sum_path = self._write_report(rep_dir / "bad-sum.json", bad_sum)
        inconsistent = self._run_cli(
            [
                "--receipt", str(cluster["receipt"]),
                "--receipt-sha256", cluster["digest"],
                "--report", f"1={paths[1]}",
                "--report", f"2={bad_sum_path}",
                "--report", f"3={paths[3]}",
            ],
            1,
            secrets=self._cluster_secrets(cluster),
        )
        node2 = next(n for n in inconsistent["nodes"] if n["node_id"] == 2)
        self.assertIn("inconsistent_usage_accounting", node2["conflicts"])
        self.assertFalse(
            inconsistent["usage_summary"]["additive_only_complete_expected_nodes"]["all_expected_nodes_complete"]
        )

    def test_input_validation_limits_symlinks_and_sanitized_errors(self):
        cluster = self._build_cluster("inputs-3", active_ids=(1, 2, 3))
        rep_dir = cluster["base"] / "reports"
        r1 = self._scan_to_file(cluster, 1, rep_dir / "n-1.json")
        proof = ["--receipt", str(cluster["receipt"]), "--receipt-sha256", cluster["digest"]]

        # Receipt digest mismatch, invalid digest, non-V2 receipt, check_passed=False, oversized receipt.
        self.assertEqual(
            self._run_cli(["--receipt", str(cluster["receipt"]), "--receipt-sha256", "0" * 64, "--report", f"1={r1}"], 2)["issues"],
            ["receipt_digest_mismatch"],
        )
        self.assertEqual(
            self._run_cli(["--receipt", str(cluster["receipt"]), "--receipt-sha256", "not-hex", "--report", f"1={r1}"], 2)["issues"],
            ["invalid_receipt_digest"],
        )
        v1_receipt = cluster["base"] / "v1.json"
        v1_bytes = json.dumps(dict(cluster["doc"], format=online.FORMAT_V1)).encode("utf-8")
        v1_receipt.write_bytes(v1_bytes)
        self.assertEqual(
            self._run_cli(
                ["--receipt", str(v1_receipt), "--receipt-sha256", online.sha256_bytes(v1_bytes), "--report", f"1={r1}"],
                2,
            )["issues"],
            ["invalid_or_unreadable_receipt"],
        )
        bad_check = cluster["base"] / "bad-check.json"
        bad_check_bytes = json.dumps(dict(cluster["doc"], check_passed=False)).encode("utf-8")
        bad_check.write_bytes(bad_check_bytes)
        self.assertEqual(
            self._run_cli(
                ["--receipt", str(bad_check), "--receipt-sha256", online.sha256_bytes(bad_check_bytes), "--report", f"1={r1}"],
                2,
            )["issues"],
            ["invalid_or_unreadable_receipt"],
        )
        big_receipt = cluster["base"] / "big-receipt.json"
        with big_receipt.open("wb") as out:
            out.truncate(ci.MAX_RECEIPT_BYTES + 1)
        self.assertEqual(
            self._run_cli(["--receipt", str(big_receipt), "--receipt-sha256", "0" * 64, "--report", f"1={r1}"], 2)["issues"],
            ["receipt_size_limit"],
        )

        # Mode conflicts and missing mode.
        self.assertEqual(self._run_cli(proof, 2)["issues"], ["missing_input_mode"])
        self.assertEqual(
            self._run_cli(proof + ["--before-report", f"1={r1}"], 2)["issues"],
            ["before_and_after_reports_required_together"],
        )
        self.assertEqual(
            self._run_cli(proof + ["--report", f"1={r1}", "--node-root", f"1={cluster['roots'][1]}"], 2)["issues"],
            ["conflicting_input_modes"],
        )
        self.assertEqual(
            self._run_cli(proof + ["--report", f"1={r1}", "--max-depth", "4"], 2)["issues"],
            ["scan_limits_only_valid_for_live_roots"],
        )

        # Symlinked receipt, symlinked report, hard-linked report, bad path, duplicate JSON key, unknown key.
        link_receipt = cluster["base"] / "link-receipt.json"
        link_receipt.symlink_to(cluster["receipt"])
        self._run_cli(["--receipt", str(link_receipt), "--receipt-sha256", cluster["digest"], "--report", f"1={r1}"], 2)

        link_rep = rep_dir / "link-rep.json"
        link_rep.symlink_to(r1)
        self._run_cli(proof + ["--report", f"1={link_rep}"], 2)

        hard_rep = rep_dir / "hard-rep.json"
        os.link(r1, hard_rep)
        self._run_cli(proof + ["--report", f"1={hard_rep}"], 2)
        hard_rep.unlink()

        for bad_spec in ("no-equals", "01=/tmp/a", "0=/tmp/a", f"1={rep_dir}/../reports/n-1.json", "1=https://do-not-print/x"):
            self._run_cli(proof + ["--report", bad_spec], 2)

        dup_key_rep = rep_dir / "dup-key.json"
        dup_key_rep.write_bytes(b'{"do-not-print":1,"do-not-print":2}')
        self._run_cli(proof + ["--report", f"1={dup_key_rep}"], 2)

        extra_key = json.loads(r1.read_text(encoding="utf-8"))
        extra_key["do-not-print"] = "secret"
        extra_key_path = self._write_report(rep_dir / "extra-key.json", extra_key)
        self._run_cli(proof + ["--report", f"1={extra_key_path}"], 2)

        # Scale limits: report size, total report bytes, and report count.
        with mock.patch.object(ci, "MAX_REPORT_BYTES", 16):
            self.assertEqual(
                self._run_cli(proof + ["--report", f"1={r1}"], 2)["issues"],
                ["report_size_limit"],
            )
        with mock.patch.object(ci, "MAX_TOTAL_REPORT_BYTES", r1.stat().st_size):
            r2 = self._scan_to_file(cluster, 2, rep_dir / "n-2.json")
            self.assertEqual(
                self._run_cli(proof + ["--report", f"1={r1}", "--report", f"2={r2}"], 2)["issues"],
                ["total_report_size_limit"],
            )
        with mock.patch.object(ci, "MAX_REPORTS_PER_SET", 1):
            self.assertEqual(
                self._run_cli(proof + ["--report", f"1={r1}", "--report", f"2={r2}"], 2)["issues"],
                ["report_count_limit"],
            )

        # Sanitized argparse errors never echo raw argument values.
        for bad_argv in (
            ["--receipt", str(cluster["receipt"])],
            proof + ["--do-not-print"],
            proof + ["--node-root", f"1={cluster['roots'][1]}", "--max-depth", "do-not-print"],
        ):
            stderr = io.StringIO()
            with redirect_stderr(stderr), self.assertRaises(SystemExit) as exc:
                ci.main(bad_argv)
            self.assertEqual(exc.exception.code, 2)
            self.assertNotIn("do-not-print", stderr.getvalue())

    def test_incomplete_scan_with_real_conflict_and_complete_missing_owner(self):
        cluster = self._build_cluster("partial-vs-conflict-3", active_ids=(1, 2, 3))
        rep_dir = cluster["base"] / "reports"
        proof = ["--receipt", str(cluster["receipt"]), "--receipt-sha256", cluster["digest"]]
        secrets = self._cluster_secrets(cluster)

        r1 = self._scan_to_file(cluster, 1, rep_dir / "n-1.json")
        r2 = self._scan_to_file(cluster, 2, rep_dir / "n-2.json")

        # 1. Pure incomplete scan (max_entries=1) must report missing_evidence, not a spurious missing_owner conflict.
        r3_partial = self._scan_to_file(cluster, 3, rep_dir / "n-3-partial.json", max_entries=1)
        res_partial = self._run_cli(
            proof + ["--report", f"1={r1}", "--report", f"2={r2}", "--report", f"3={r3_partial}"],
            1,
            secrets=secrets,
        )
        self.assertEqual(res_partial["summary"]["incomplete_scan_node_ids"], [3])
        self.assertEqual(res_partial["summary"]["missing_evidence_node_ids"], [3])
        self.assertEqual(res_partial["summary"]["conflict_node_ids"], [])
        self.assertEqual(res_partial["summary"]["confirmed_present_node_ids"], [])
        self.assertEqual(res_partial["summary"]["cut_id_only_present_node_ids"], [1, 2])
        self.assertEqual(res_partial["summary"]["absent_in_scan_node_ids"], [])
        node3_partial = next(n for n in res_partial["nodes"] if n["node_id"] == 3)
        self.assertEqual(node3_partial["snapshot_presence"], "missing_evidence")
        self.assertEqual(node3_partial["conflicts"], [])

        # 2. Tampered incomplete report claiming complete or missing must remain both conflict and missing_evidence.
        for forged_state in ("complete", "missing"):
            tampered_doc = json.loads(r3_partial.read_text(encoding="utf-8"))
            tampered_doc["receipt_snapshot"]["state"] = forged_state
            tampered_path = self._write_report(rep_dir / f"n-3-forged-{forged_state}.json", tampered_doc)
            res_forged = self._run_cli(
                proof + ["--report", f"1={r1}", "--report", f"2={r2}", "--report", f"3={tampered_path}"],
                1,
                secrets=secrets,
            )
            self.assertEqual(res_forged["summary"]["incomplete_scan_node_ids"], [3])
            self.assertEqual(res_forged["summary"]["missing_evidence_node_ids"], [3])
            self.assertEqual(res_forged["summary"]["conflict_node_ids"], [3])
            self.assertNotIn(3, res_forged["summary"]["confirmed_present_node_ids"])
            self.assertNotIn(3, res_forged["summary"]["cut_id_only_present_node_ids"])
            self.assertNotIn(3, res_forged["summary"]["absent_in_scan_node_ids"])
            node3_forged = next(n for n in res_forged["nodes"] if n["node_id"] == 3)
            self.assertEqual(node3_forged["snapshot_presence"], "conflict")
            self.assertIn("inconsistent_partial_scan_state", node3_forged["conflicts"])

        # 3. Incomplete scan combined with a real owner mismatch must preserve BOTH real conflict and missing_evidence.
        snap3 = cluster["roots"][3] / cluster["cut_id"]
        owner3 = snap3 / "owner.json"
        orig_owner3 = owner3.read_bytes()
        bad_owner3 = json.loads(orig_owner3)
        bad_owner3["attempt"] = "f" * 32
        owner3.write_text(json.dumps(bad_owner3), encoding="utf-8")
        bad_link = snap3 / "payload" / "bad-link"
        bad_link.symlink_to(cluster["base"], target_is_directory=True)
        r3_both = self._scan_to_file(cluster, 3, rep_dir / "n-3-both.json")
        res_both = self._run_cli(
            proof + ["--report", f"1={r1}", "--report", f"2={r2}", "--report", f"3={r3_both}"],
            1,
            secrets=secrets,
        )
        self.assertEqual(res_both["summary"]["incomplete_scan_node_ids"], [3])
        self.assertEqual(res_both["summary"]["missing_evidence_node_ids"], [3])
        self.assertEqual(res_both["summary"]["conflict_node_ids"], [3])
        self.assertEqual(res_both["summary"]["same_cut_different_receipt_node_ids"], [3])
        self.assertNotIn(3, res_both["summary"]["confirmed_present_node_ids"])
        self.assertNotIn(3, res_both["summary"]["cut_id_only_present_node_ids"])
        self.assertNotIn(3, res_both["summary"]["absent_in_scan_node_ids"])
        node3_both = next(n for n in res_both["nodes"] if n["node_id"] == 3)
        self.assertEqual(node3_both["snapshot_presence"], "conflict")
        self.assertIn("active_owner_conflict", node3_both["conflicts"])

        # 4. Complete scan where owner.json is genuinely absent still reports active_missing_owner conflict.
        bad_link.unlink()
        owner3.unlink()
        r3_missing_owner = self._scan_to_file(cluster, 3, rep_dir / "n-3-missing-owner.json")
        res_missing_owner = self._run_cli(
            proof + ["--report", f"1={r1}", "--report", f"2={r2}", "--report", f"3={r3_missing_owner}"],
            1,
            secrets=secrets,
        )
        self.assertEqual(res_missing_owner["summary"]["incomplete_scan_node_ids"], [])
        self.assertEqual(res_missing_owner["summary"]["conflict_node_ids"], [3])
        node3_mo = next(n for n in res_missing_owner["nodes"] if n["node_id"] == 3)
        self.assertEqual(node3_mo["snapshot_presence"], "conflict")
        self.assertIn("active_missing_owner", node3_mo["conflicts"])


if __name__ == "__main__":
    unittest.main()

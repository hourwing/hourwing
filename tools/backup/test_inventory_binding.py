# SPDX-License-Identifier: Apache-2.0
"""Offline regressions for receipt-bound snapshot_inventory.py reports with cluster_inventory.py."""

from __future__ import annotations

from contextlib import redirect_stderr, redirect_stdout
import io
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))
import cluster_inventory as ci  # noqa: E402
import offline  # noqa: E402
import online  # noqa: E402
import snapshot_inventory as inv  # noqa: E402
from test_online_backup import _make_v2_fixture  # noqa: E402


class InventoryReceiptBindingTests(unittest.TestCase):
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

    def _resign_cluster_same_cut_and_stats(
        self,
        name: str,
        *,
        active_ids: tuple[int, ...] = (1, 2, 3),
        cut_id: str = "cut-v2-01",
        attempt: str | None = None,
        cut_point_sha256: str | None = None,
        catalog_version: int | None = None,
        freeze_ms: int | None = None,
        cluster_name: str | None = None,
        nonces: dict[int, str] | None = None,
    ) -> dict:
        """Create a distinct valid V2 receipt/snapshots preserving cut_id and payload file/byte stats."""
        cluster = self._build_cluster(name, active_ids=active_ids, cut_id=cut_id)
        doc = cluster["doc"]
        if cluster_name is not None:
            doc["cluster"] = cluster_name
        if freeze_ms is not None:
            doc["freeze_ms"] = freeze_ms
        if attempt is not None:
            doc["attempt"] = attempt
        if catalog_version is not None:
            doc["cut_point"]["catalog_version"] = catalog_version
        if cut_point_sha256 is not None:
            doc["cut_point_sha256"] = cut_point_sha256

        need_manifest_resign = any(
            v is not None for v in (attempt, cut_point_sha256, catalog_version, nonces)
        )
        if need_manifest_resign:
            for node_entry in doc["nodes"]:
                nid = node_entry["node_id"]
                snap = cluster["roots"][nid] / cut_id
                if cut_point_sha256 is not None:
                    node_entry["cut_point_sha256"] = cut_point_sha256
                owner = json.loads((snap / "owner.json").read_text(encoding="utf-8"))
                complete = json.loads((snap / "complete.json").read_text(encoding="utf-8"))
                if attempt is not None:
                    owner["attempt"] = attempt
                    complete["attempt"] = attempt
                if nonces is not None and nid in nonces:
                    node_entry["owner"]["nonce"] = nonces[nid]
                    owner["nonce"] = nonces[nid]
                    complete["owner_nonce"] = nonces[nid]
                if catalog_version is not None:
                    complete["cut_point"] = doc["cut_point"]
                if cut_point_sha256 is not None:
                    complete["cut_point_sha256"] = cut_point_sha256
                (snap / "owner.json").write_text(json.dumps(owner), encoding="utf-8")
                complete_bytes = json.dumps(complete, sort_keys=True).encode("utf-8")
                (snap / "complete.json").write_bytes(complete_bytes)
                node_entry["complete_sha256"] = online.sha256_bytes(complete_bytes)

        raw = (json.dumps(doc, sort_keys=True, indent=2) + "\n").encode("utf-8")
        cluster["receipt"].write_bytes(raw)
        cluster["digest"] = online.sha256_bytes(raw)
        return cluster

    def _cluster_secrets(self, cluster: dict, *, include_receipt_digest: bool) -> tuple[str, ...]:
        public_digests: tuple[str, ...] = (cluster["doc"]["cluster_identity_sha256"],)
        if include_receipt_digest:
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
        base_secrets = [cluster["cut_id"], cluster["doc"]["attempt"], *nonces]
        if not include_receipt_digest:
            base_secrets.extend([
                cluster["digest"],
                cluster["doc"]["cut_point_sha256"],
                online.sha256_bytes(cluster["doc"]["attempt"].encode("ascii")),
            ])
        return tuple(base_secrets)

    def _run_inv_cli(
        self,
        args: list[str],
        expected_code: int,
        *,
        secrets: tuple[str, ...] = (),
    ) -> tuple[str, dict]:
        stdout, stderr = io.StringIO(), io.StringIO()
        with redirect_stdout(stdout), redirect_stderr(stderr):
            status = inv.main(args)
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
        return out, json.loads(out)

    def _run_ci_cli(
        self,
        args: list[str],
        expected_code: int,
        *,
        secrets: tuple[str, ...] = (),
    ) -> dict:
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

    def _scan_cli_to_file(
        self,
        cluster: dict,
        nid: int,
        out_path: Path,
        *,
        include_receipt_binding: bool = False,
        extra_args: list[str] | None = None,
        expected_code: int = 0,
    ) -> tuple[Path, dict]:
        args = [
            "--root", str(cluster["roots"][nid]),
            "--node", str(nid),
            "--receipt", str(cluster["receipt"]),
            "--receipt-sha256", cluster["digest"],
        ]
        if include_receipt_binding:
            args.append("--include-receipt-binding")
        if extra_args:
            args.extend(extra_args)
        raw, doc = self._run_inv_cli(
            args,
            expected_code,
            secrets=self._cluster_secrets(cluster, include_receipt_digest=include_receipt_binding),
        )
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(raw, encoding="utf-8")
        return out_path, doc

    def test_default_output_unchanged_and_legacy_strict_mode_rejected(self):
        cluster = self._build_cluster("legacy-3", active_ids=(1, 2, 3))
        rep_dir = cluster["base"] / "reports"
        legacy_paths: dict[int, Path] = {}
        for nid in cluster["active_ids"]:
            path, report = self._scan_cli_to_file(
                cluster,
                nid,
                rep_dir / f"legacy-{nid}.json",
                include_receipt_binding=False,
            )
            legacy_paths[nid] = path
            self.assertEqual(set(report["receipt_snapshot"].keys()), {"cut_id_sha256", "state"})
            self.assertEqual(report["receipt_snapshot"]["state"], "complete")
            self.assertEqual(len(report["limitations"]), 7)
            # Legacy Python call without new parameter produces the exact same report.
            py_default = inv.inventory(
                cluster["roots"][nid],
                nid,
                receipt=cluster["receipt"],
                receipt_sha256=cluster["digest"],
            )
            py_explicit_false = inv.inventory(
                cluster["roots"][nid],
                nid,
                receipt=cluster["receipt"],
                receipt_sha256=cluster["digest"],
                include_receipt_binding=False,
            )
            self.assertEqual(py_default, report)
            self.assertEqual(py_explicit_false, report)

        proof = ["--receipt", str(cluster["receipt"]), "--receipt-sha256", cluster["digest"]]
        rep_args = [item for nid in cluster["active_ids"] for item in ("--report", f"{nid}={legacy_paths[nid]}")]
        ci_secrets = self._cluster_secrets(cluster, include_receipt_digest=True)

        non_strict = self._run_ci_cli(proof + rep_args, 0, secrets=ci_secrets)
        self.assertEqual(non_strict["reconciliation_status"], "clean_with_evidence_boundaries")
        self.assertEqual(non_strict["summary"]["confirmed_present_node_ids"], [])
        self.assertEqual(non_strict["summary"]["cut_id_only_present_node_ids"], [1, 2, 3])
        self.assertEqual(non_strict["summary"]["unverified_receipt_binding_node_ids"], [1, 2, 3])
        for boundary in (
            "report_missing_receipt_sha256",
            "report_missing_attempt_binding",
            "report_missing_cut_point_sha256",
        ):
            self.assertIn(boundary, non_strict["evidence_boundaries"])

        strict = self._run_ci_cli(proof + rep_args + ["--strict-receipt-binding"], 1, secrets=ci_secrets)
        self.assertEqual(strict["reconciliation_status"], "findings_detected")
        self.assertEqual(strict["summary"]["unverified_receipt_binding_node_ids"], [1, 2, 3])

        # Mixed cluster: nodes 1 and 2 bound, node 3 legacy -> strict mode still rejects.
        bound1, _ = self._scan_cli_to_file(cluster, 1, rep_dir / "bound-1.json", include_receipt_binding=True)
        bound2, _ = self._scan_cli_to_file(cluster, 2, rep_dir / "bound-2.json", include_receipt_binding=True)
        mixed_args = ["--report", f"1={bound1}", "--report", f"2={bound2}", "--report", f"3={legacy_paths[3]}"]
        mixed_non_strict = self._run_ci_cli(proof + mixed_args, 0, secrets=ci_secrets)
        self.assertEqual(mixed_non_strict["summary"]["confirmed_present_node_ids"], [1, 2])
        self.assertEqual(mixed_non_strict["summary"]["cut_id_only_present_node_ids"], [3])
        self.assertEqual(mixed_non_strict["summary"]["unverified_receipt_binding_node_ids"], [3])
        mixed_strict = self._run_ci_cli(proof + mixed_args + ["--strict-receipt-binding"], 1, secrets=ci_secrets)
        self.assertEqual(mixed_strict["reconciliation_status"], "findings_detected")

    def test_opt_in_binding_single_read_and_strict_before_after_reconciliation(self):
        for active_ids in ((1, 2, 3), (1, 2, 3, 4, 5, 6)):
            with self.subTest(nodes=len(active_ids)):
                cluster = self._build_cluster(f"bound-ba-{len(active_ids)}", active_ids=active_ids)
                rep_dir = self.work / f"reports-ba-{len(active_ids)}"
                expected_attempt_sha = online.sha256_bytes(cluster["doc"]["attempt"].encode("ascii"))
                expected_cut_id_sha = online.sha256_bytes(cluster["cut_id"].encode("ascii"))

                def fingerprints():
                    return {
                        p: inv._fingerprint(p.lstat())
                        for p in [cluster["base"], *cluster["base"].rglob("*")]
                    }

                before_fs = fingerprints()
                before_paths: dict[int, Path] = {}
                for nid in active_ids:
                    with mock.patch.object(online, "read_regular_bytes", wraps=online.read_regular_bytes) as reads, \
                            mock.patch.object(online, "validate_v2_receipt", wraps=online.validate_v2_receipt) as validates, \
                            mock.patch.object(online, "request_json", side_effect=AssertionError), \
                            mock.patch.object(online, "sha256_file_fd", side_effect=AssertionError):
                        path, report = self._scan_cli_to_file(
                            cluster,
                            nid,
                            rep_dir / f"before-{nid}.json",
                            include_receipt_binding=True,
                        )
                    self.assertCountEqual(
                        [call.args[1] for call in reads.call_args_list],
                        ["cut.json", "owner.json", "complete.json"],
                    )
                    self.assertEqual(validates.call_count, 1)
                    before_paths[nid] = path
                    rs = report["receipt_snapshot"]
                    self.assertEqual(
                        rs,
                        {
                            "cut_id_sha256": expected_cut_id_sha,
                            "state": "complete",
                            "receipt_sha256": cluster["digest"],
                            "attempt_sha256": expected_attempt_sha,
                            "cut_point_sha256": cluster["doc"]["cut_point_sha256"],
                        },
                    )
                    self.assertTrue(
                        any("not node attestation or payload verification" in item for item in report["limitations"])
                    )
                self.assertEqual(before_fs, fingerprints())

                # Single-pass strict reconciliation passes with confirmed_present_node_ids.
                proof = ["--receipt", str(cluster["receipt"]), "--receipt-sha256", cluster["digest"]]
                ci_secrets = self._cluster_secrets(cluster, include_receipt_digest=True)
                single_args = [item for nid in active_ids for item in ("--report", f"{nid}={before_paths[nid]}")]
                single = self._run_ci_cli(proof + single_args + ["--strict-receipt-binding"], 0, secrets=ci_secrets)
                self.assertEqual(single["reconciliation_status"], "clean_verified_receipt")
                self.assertEqual(single["summary"]["confirmed_present_node_ids"], list(active_ids))
                self.assertEqual(single["summary"]["cut_id_only_present_node_ids"], [])
                self.assertEqual(single["summary"]["unverified_receipt_binding_node_ids"], [])
                self.assertFalse(single["cleanup_authorized"])
                self.assertFalse(single["restore_verified"])

                # Simulate real local cleanup on every node and rescan with binding enabled.
                archived = cluster["base"] / "removed-out-of-scope"
                archived.mkdir()
                after_paths: dict[int, Path] = {}
                after_legacy_paths: dict[int, Path] = {}
                for nid in active_ids:
                    (cluster["roots"][nid] / cluster["cut_id"]).rename(archived / f"node-{nid}")
                    after_path, after_report = self._scan_cli_to_file(
                        cluster,
                        nid,
                        rep_dir / f"after-{nid}.json",
                        include_receipt_binding=True,
                    )
                    after_paths[nid] = after_path
                    self.assertEqual(
                        after_report["receipt_snapshot"],
                        {
                            "cut_id_sha256": expected_cut_id_sha,
                            "state": "missing",
                            "receipt_sha256": cluster["digest"],
                            "attempt_sha256": expected_attempt_sha,
                            "cut_point_sha256": cluster["doc"]["cut_point_sha256"],
                        },
                    )
                    legacy_after_path, _ = self._scan_cli_to_file(
                        cluster,
                        nid,
                        rep_dir / f"after-legacy-{nid}.json",
                        include_receipt_binding=False,
                    )
                    after_legacy_paths[nid] = legacy_after_path

                before_args = [item for nid in active_ids for item in ("--before-report", f"{nid}={before_paths[nid]}")]
                after_args = [item for nid in active_ids for item in ("--after-report", f"{nid}={after_paths[nid]}")]
                ba = self._run_ci_cli(
                    proof + before_args + after_args + ["--strict-receipt-binding"],
                    0,
                    secrets=ci_secrets,
                )
                self.assertEqual(ba["reconciliation_status"], "clean_verified_receipt")
                self.assertFalse(ba["cleanup_authorized"])
                self.assertFalse(ba["restore_verified"])
                self.assertEqual(ba["before"]["summary"]["confirmed_present_node_ids"], list(active_ids))
                self.assertEqual(ba["before"]["summary"]["unverified_receipt_binding_node_ids"], [])
                self.assertEqual(ba["after"]["summary"]["absent_in_scan_node_ids"], list(active_ids))
                self.assertEqual(ba["after"]["summary"]["unverified_receipt_binding_node_ids"], [])
                for phase_name in ("before", "after"):
                    for rec in ba[phase_name]["nodes"]:
                        self.assertEqual(rec["receipt_binding"], "report_full_receipt_digest_matched")
                comp = ba["comparison_summary"]
                self.assertEqual(comp["complete_to_absent_node_ids"], list(active_ids))
                self.assertEqual(comp["after_active_residual_node_ids"], [])
                self.assertEqual(comp["after_trash_residual_node_ids"], [])
                self.assertIsNone(comp["reclaimable_bytes"])
                self.assertFalse(comp["cleanup_authorized"])
                self.assertFalse(comp["restore_verified"])

                # Report binding removes the three missing-digest gaps, NOT node attestation or payload checks.
                for cleared in (
                    "report_missing_receipt_sha256",
                    "report_missing_attempt_binding",
                    "report_missing_cut_point_sha256",
                ):
                    self.assertNotIn(cleared, ba["evidence_boundaries"])
                for retained in (
                    "report_missing_node_attestation",
                    "report_missing_experiment_attribution",
                    "payload_hashes_not_checked",
                    "physical_host_identity_unverified",
                ):
                    self.assertIn(retained, ba["evidence_boundaries"])

                # Bound before-reports paired with legacy after-reports still fail strict binding.
                after_legacy_args = [
                    item for nid in active_ids for item in ("--after-report", f"{nid}={after_legacy_paths[nid]}")
                ]
                ba_legacy_after = self._run_ci_cli(
                    proof + before_args + after_legacy_args + ["--strict-receipt-binding"],
                    1,
                    secrets=ci_secrets,
                )
                self.assertEqual(ba_legacy_after["reconciliation_status"], "findings_detected")
                self.assertEqual(ba_legacy_after["after"]["summary"]["unverified_receipt_binding_node_ids"], list(active_ids))

    def test_same_cut_and_identical_file_stats_cannot_spoof_receipt_attempt_or_cut_point(self):
        c_a = self._build_cluster("spoof-a", active_ids=(1, 2, 3), cut_id="shared-cut")
        c_receipt_only = self._resign_cluster_same_cut_and_stats(
            "spoof-receipt-only",
            active_ids=(1, 2, 3),
            cut_id="shared-cut",
            freeze_ms=c_a["doc"]["freeze_ms"] + 7,
        )
        c_attempt = self._resign_cluster_same_cut_and_stats(
            "spoof-attempt",
            active_ids=(1, 2, 3),
            cut_id="shared-cut",
            attempt="b" * 32,
        )
        c_cut_point = self._resign_cluster_same_cut_and_stats(
            "spoof-cut-point",
            active_ids=(1, 2, 3),
            cut_id="shared-cut",
            catalog_version=99,
            cut_point_sha256="9" * 64,
        )

        # Confirm identical file and byte counts on node 3 across all four clusters.
        a_node3 = next(n for n in c_a["doc"]["nodes"] if n["node_id"] == 3)
        for other in (c_receipt_only, c_attempt, c_cut_point):
            other_node3 = next(n for n in other["doc"]["nodes"] if n["node_id"] == 3)
            self.assertEqual(other_node3["files"], a_node3["files"])
            self.assertEqual(other_node3["bytes"], a_node3["bytes"])
            self.assertNotEqual(other["digest"], c_a["digest"])

        rep_dir = c_a["base"] / "reports"
        r1, _ = self._scan_cli_to_file(c_a, 1, rep_dir / "a-1.json", include_receipt_binding=True)
        r2, _ = self._scan_cli_to_file(c_a, 2, rep_dir / "a-2.json", include_receipt_binding=True)
        proof_a = ["--receipt", str(c_a["receipt"]), "--receipt-sha256", c_a["digest"]]

        cases = (
            ("receipt_only", c_receipt_only, {"receipt_sha256_mismatch"}, {"attempt_sha256_mismatch", "cut_point_sha256_mismatch"}),
            ("attempt_changed", c_attempt, {"receipt_sha256_mismatch", "attempt_sha256_mismatch"}, {"cut_point_sha256_mismatch"}),
            ("cut_point_changed", c_cut_point, {"receipt_sha256_mismatch", "cut_point_sha256_mismatch"}, {"attempt_sha256_mismatch"}),
        )
        for label, other, expected_conflicts, unexpected_conflicts in cases:
            with self.subTest(case=label):
                r3_other, _ = self._scan_cli_to_file(
                    other, 3, rep_dir / f"{label}-3.json", include_receipt_binding=True,
                )
                secrets = (
                    self._cluster_secrets(c_a, include_receipt_digest=True)
                    + self._cluster_secrets(other, include_receipt_digest=True)
                )
                for extra in ([], ["--strict-receipt-binding"]):
                    res = self._run_ci_cli(
                        proof_a + ["--report", f"1={r1}", "--report", f"2={r2}", "--report", f"3={r3_other}", *extra],
                        1,
                        secrets=secrets,
                    )
                    self.assertEqual(res["reconciliation_status"], "findings_detected")
                    self.assertEqual(res["summary"]["same_cut_different_receipt_node_ids"], [3])
                    self.assertEqual(res["summary"]["conflict_node_ids"], [3])
                    node3 = next(n for n in res["nodes"] if n["node_id"] == 3)
                    self.assertEqual(node3["receipt_binding"], "conflict")
                    self.assertEqual(node3["snapshot_presence"], "conflict")
                    for code in expected_conflicts:
                        self.assertIn(code, node3["conflicts"])
                    for code in unexpected_conflicts:
                        self.assertNotIn(code, node3["conflicts"])

        # Post-cleanup after-report scanned with another receipt also cannot spoof absence for c_a.
        r3_a, _ = self._scan_cli_to_file(c_a, 3, rep_dir / "a-3.json", include_receipt_binding=True)
        removed = c_a["base"] / "removed"
        removed.mkdir()
        for nid in (1, 2, 3):
            (c_a["roots"][nid] / "shared-cut").rename(removed / f"a-{nid}")
        (c_attempt["roots"][3] / "shared-cut").rename(removed / "attempt-3")
        a1_after, _ = self._scan_cli_to_file(c_a, 1, rep_dir / "a-1-after.json", include_receipt_binding=True)
        a2_after, _ = self._scan_cli_to_file(c_a, 2, rep_dir / "a-2-after.json", include_receipt_binding=True)
        b3_after, _ = self._scan_cli_to_file(c_attempt, 3, rep_dir / "b-3-after.json", include_receipt_binding=True)
        ba_spoof = self._run_ci_cli(
            proof_a + [
                "--before-report", f"1={r1}", "--before-report", f"2={r2}", "--before-report", f"3={r3_a}",
                "--after-report", f"1={a1_after}", "--after-report", f"2={a2_after}", "--after-report", f"3={b3_after}",
                "--strict-receipt-binding",
            ],
            1,
            secrets=(
                self._cluster_secrets(c_a, include_receipt_digest=True)
                + self._cluster_secrets(c_attempt, include_receipt_digest=True)
            ),
        )
        self.assertEqual(ba_spoof["after"]["summary"]["same_cut_different_receipt_node_ids"], [3])
        self.assertIn(3, ba_spoof["comparison_summary"]["unresolved_node_ids"])

    def test_reject_missing_unpaired_invalid_receipt_and_bad_python_args(self):
        cluster = self._build_cluster("reject-3", active_ids=(1, 2, 3))
        base_args = ["--root", str(cluster["roots"][1]), "--node", "1"]
        proof = ["--receipt", str(cluster["receipt"]), "--receipt-sha256", cluster["digest"]]

        for args, reason in (
            (base_args + ["--include-receipt-binding"], "receipt_binding_requires_receipt"),
            (base_args + proof[:2] + ["--include-receipt-binding"], "receipt_and_digest_required_together"),
            (base_args + proof[2:] + ["--include-receipt-binding"], "receipt_and_digest_required_together"),
            (base_args + proof[:-1] + ["0" * 64, "--include-receipt-binding"], "receipt_digest_mismatch"),
            (base_args + proof[:-1] + ["do-not-print", "--include-receipt-binding"], "invalid_or_unreadable_receipt"),
            (["--root", str(cluster["roots"][1]), "--node", "4", *proof, "--include-receipt-binding"], "node_missing_from_receipt"),
        ):
            _, err = self._run_inv_cli(args, 2)
            self.assertFalse(err["scan_complete"])
            self.assertEqual(err["issues"], [reason])

        # Symlinked receipt and corrupted/disagreeing receipt fields are rejected.
        link = cluster["base"] / "receipt-link.json"
        link.symlink_to(cluster["receipt"])
        _, link_err = self._run_inv_cli(
            base_args + ["--receipt", str(link), "--receipt-sha256", cluster["digest"], "--include-receipt-binding"],
            2,
        )
        self.assertEqual(link_err["issues"], ["invalid_or_unreadable_receipt"])

        bad_doc = json.loads(cluster["receipt"].read_text(encoding="utf-8"))
        bad_doc["nodes"][0]["cut_point_sha256"] = "0" * 64
        bad_raw = json.dumps(bad_doc).encode("utf-8")
        bad_path = cluster["base"] / "bad-cut-point.json"
        bad_path.write_bytes(bad_raw)
        _, bad_err = self._run_inv_cli(
            base_args + [
                "--receipt", str(bad_path),
                "--receipt-sha256", online.sha256_bytes(bad_raw),
                "--include-receipt-binding",
            ],
            2,
        )
        self.assertEqual(bad_err["issues"], ["invalid_or_unreadable_receipt"])

        # Abbreviated CLI flag is rejected without echoing raw values.
        stderr = io.StringIO()
        with redirect_stderr(stderr), self.assertRaises(SystemExit) as exc:
            inv.main(base_args + proof + ["--include-receipt"])
        self.assertEqual(exc.exception.code, 2)
        self.assertNotIn("include-receipt", stderr.getvalue())

        # Python API rejects missing receipt, non-bool include_receipt_binding, and forged Scan bindings.
        with self.assertRaises(inv.ReceiptError) as err_ctx:
            inv.inventory(cluster["roots"][1], 1, include_receipt_binding=True)
        self.assertEqual(err_ctx.exception.reason, "receipt_binding_requires_receipt")

        with self.assertRaises(offline.BackupError):
            inv.inventory(
                cluster["roots"][1],
                1,
                receipt=cluster["receipt"],
                receipt_sha256=cluster["digest"],
                include_receipt_binding="yes",
            )

        selected1 = next(n for n in cluster["doc"]["nodes"] if n["node_id"] == 1)
        valid_binding = {
            "receipt_sha256": cluster["digest"],
            "attempt_sha256": online.sha256_bytes(cluster["doc"]["attempt"].encode("ascii")),
            "cut_point_sha256": selected1["cut_point_sha256"],
        }
        with self.assertRaises(inv.ReceiptError):
            inv.Scan(1, None, None, inv.MAX_ENTRIES, inv.MAX_DEPTH, receipt_binding=valid_binding)
        for bad_binding in (
            {"receipt_sha256": cluster["digest"]},
            dict(valid_binding, attempt_sha256="0" * 64),
            dict(valid_binding, cut_point_sha256="0" * 64),
            dict(valid_binding, receipt_sha256="not-hex"),
        ):
            with self.assertRaises(offline.BackupError):
                inv.Scan(
                    1,
                    cluster["doc"],
                    selected1,
                    inv.MAX_ENTRIES,
                    inv.MAX_DEPTH,
                    receipt_binding=bad_binding,
                )

    def test_incomplete_scan_and_local_conflicts_never_produce_false_success_with_binding(self):
        cluster = self._build_cluster("partial-conflict-3", active_ids=(1, 2, 3))
        rep_dir = cluster["base"] / "reports"
        proof = ["--receipt", str(cluster["receipt"]), "--receipt-sha256", cluster["digest"]]
        ci_secrets = self._cluster_secrets(cluster, include_receipt_digest=True)

        r1, _ = self._scan_cli_to_file(cluster, 1, rep_dir / "n-1.json", include_receipt_binding=True)
        r2, _ = self._scan_cli_to_file(cluster, 2, rep_dir / "n-2.json", include_receipt_binding=True)

        # 1. Incomplete scan (max_entries=1) with binding still exits 1 and cannot pass strict cluster reconciliation.
        r3_partial, partial_doc = self._scan_cli_to_file(
            cluster,
            3,
            rep_dir / "n-3-partial.json",
            include_receipt_binding=True,
            extra_args=["--max-entries", "1"],
            expected_code=1,
        )
        self.assertFalse(partial_doc["scan_complete"])
        self.assertIn("entry_limit", partial_doc["issues"])
        self.assertEqual(partial_doc["receipt_snapshot"]["state"], "unknown")
        self.assertEqual(partial_doc["receipt_snapshot"]["receipt_sha256"], cluster["digest"])
        ci_partial = self._run_ci_cli(
            proof + ["--report", f"1={r1}", "--report", f"2={r2}", "--report", f"3={r3_partial}", "--strict-receipt-binding"],
            1,
            secrets=ci_secrets,
        )
        self.assertEqual(ci_partial["summary"]["incomplete_scan_node_ids"], [3])
        self.assertEqual(ci_partial["summary"]["missing_evidence_node_ids"], [3])
        self.assertEqual(ci_partial["summary"]["confirmed_present_node_ids"], [1, 2])

        # 2. Local owner conflict on node 3 scanned with binding exits 1 locally and in strict cluster reconciliation.
        owner3_path = cluster["roots"][3] / cluster["cut_id"] / "owner.json"
        orig_owner3 = owner3_path.read_bytes()
        bad_owner3 = json.loads(orig_owner3)
        bad_owner3["attempt"] = "f" * 32
        owner3_path.write_text(json.dumps(bad_owner3), encoding="utf-8")
        r3_conflict, conflict_doc = self._scan_cli_to_file(
            cluster,
            3,
            rep_dir / "n-3-conflict.json",
            include_receipt_binding=True,
            expected_code=1,
        )
        self.assertEqual(conflict_doc["receipt_snapshot"]["state"], "unknown")
        self.assertEqual(conflict_doc["active"]["snapshots"][0]["ownership"], "conflict")
        ci_conflict = self._run_ci_cli(
            proof + ["--report", f"1={r1}", "--report", f"2={r2}", "--report", f"3={r3_conflict}", "--strict-receipt-binding"],
            1,
            secrets=ci_secrets,
        )
        self.assertEqual(ci_conflict["summary"]["conflict_node_ids"], [3])
        node3 = next(n for n in ci_conflict["nodes"] if n["node_id"] == 3)
        self.assertEqual(node3["receipt_binding"], "conflict")
        owner3_path.write_bytes(orig_owner3)

        # 3. Before/after where node 3 stays in .trash/ fails strict reconciliation despite full receipt binding.
        r3_before, _ = self._scan_cli_to_file(cluster, 3, rep_dir / "n-3-before.json", include_receipt_binding=True)
        removed = cluster["base"] / "removed"
        removed.mkdir()
        (cluster["roots"][1] / cluster["cut_id"]).rename(removed / "n-1")
        (cluster["roots"][2] / cluster["cut_id"]).rename(removed / "n-2")
        trash3 = cluster["roots"][3] / ".trash"
        trash3.mkdir()
        (cluster["roots"][3] / cluster["cut_id"]).rename(
            trash3 / f"{cluster['cut_id']}-{cluster['doc']['attempt']}-{'e' * 32}"
        )
        a1, _ = self._scan_cli_to_file(cluster, 1, rep_dir / "a-1.json", include_receipt_binding=True)
        a2, _ = self._scan_cli_to_file(cluster, 2, rep_dir / "a-2.json", include_receipt_binding=True)
        a3, a3_doc = self._scan_cli_to_file(cluster, 3, rep_dir / "a-3.json", include_receipt_binding=True)
        self.assertEqual(a3_doc["receipt_snapshot"]["state"], "trashed")
        ci_trash = self._run_ci_cli(
            proof + [
                "--before-report", f"1={r1}", "--before-report", f"2={r2}", "--before-report", f"3={r3_before}",
                "--after-report", f"1={a1}", "--after-report", f"2={a2}", "--after-report", f"3={a3}",
                "--strict-receipt-binding",
            ],
            1,
            secrets=ci_secrets,
        )
        self.assertEqual(ci_trash["comparison_summary"]["complete_to_absent_node_ids"], [1, 2])
        self.assertEqual(ci_trash["comparison_summary"]["after_trash_residual_node_ids"], [3])

    def test_distinct_secrets_never_leaked_in_binding_output(self):
        nonces = {
            1: "c0ffee01112233445566778899aabbcc",
            2: "c0ffee02112233445566778899aabbcc",
            3: "c0ffee03112233445566778899aabbcc",
        }
        attempt = "feedface0123456789abcdefdeadbeef"
        cluster = self._resign_cluster_same_cut_and_stats(
            "secret-leak-check",
            active_ids=(1, 2, 3),
            cut_id="secret-cut-unique-42",
            attempt=attempt,
            cluster_name="prod-secret-cluster-name",
            nonces=nonces,
        )
        rep_dir = cluster["base"] / "reports"
        secrets = (
            "secret-cut-unique-42",
            attempt,
            "prod-secret-cluster-name",
            *nonces.values(),
        )
        paths: dict[int, Path] = {}
        for nid in (1, 2, 3):
            raw, doc = self._run_inv_cli(
                [
                    "--root", str(cluster["roots"][nid]),
                    "--node", str(nid),
                    "--receipt", str(cluster["receipt"]),
                    "--receipt-sha256", cluster["digest"],
                    "--include-receipt-binding",
                ],
                0,
                secrets=secrets,
            )
            self.assertEqual(
                doc["receipt_snapshot"]["attempt_sha256"],
                online.sha256_bytes(attempt.encode("ascii")),
            )
            out_path = rep_dir / f"s-{nid}.json"
            out_path.parent.mkdir(parents=True, exist_ok=True)
            out_path.write_text(raw, encoding="utf-8")
            paths[nid] = out_path

        res = self._run_ci_cli(
            [
                "--receipt", str(cluster["receipt"]),
                "--receipt-sha256", cluster["digest"],
                "--report", f"1={paths[1]}",
                "--report", f"2={paths[2]}",
                "--report", f"3={paths[3]}",
                "--strict-receipt-binding",
            ],
            0,
            secrets=secrets,
        )
        self.assertEqual(res["reconciliation_status"], "clean_verified_receipt")
        self.assertEqual(res["summary"]["confirmed_present_node_ids"], [1, 2, 3])


if __name__ == "__main__":
    unittest.main()

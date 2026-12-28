#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Offline read-only cluster reconciliation of per-node V2 snapshot inventories.

Reconciles per-node read-only reports from tools/backup/snapshot_inventory.py
against a verified V2 cut receipt and its independently recorded SHA-256 digest.

Modes:
  1. Primary (before/after cleanup for the same cut):
     python3 -B tools/backup/cluster_inventory.py \\
       --receipt cut.json --receipt-sha256 "$R" \\
       --before-report 1=before-1.json --before-report 2=before-2.json --before-report 3=before-3.json \\
       --after-report 1=after-1.json --after-report 2=after-2.json --after-report 3=after-3.json
  2. Single-pass report reconciliation:
     python3 -B tools/backup/cluster_inventory.py \\
       --receipt cut.json --receipt-sha256 "$R" \\
       --report 1=node-1.json --report 2=node-2.json --report 3=node-3.json
  3. Live read-only local directory scan via snapshot_inventory.inventory():
     python3 -B tools/backup/cluster_inventory.py \\
       --receipt cut.json --receipt-sha256 "$R" \\
       --node-root 1=/path/node1/backups-v2 --node-root 2=/path/node2/backups-v2 --node-root 3=/path/node3/backups-v2

Legacy snapshot_inventory.py reports record cut_id_sha256 only and omit full
receipt_sha256, attempt binding, cut_point_sha256, node attestation, and
experiment attribution. Matching cut_id_sha256 alone never proves the exact
same receipt. No result executes cleanup, estimates reclaimable space, proves
physical host identity, or verifies restore readiness.
Exit 0 when no findings or residuals are detected (unless --strict-receipt-binding
rejects unproven report binding), 1 when anomalies, conflicts, missing evidence,
or trash residuals are detected, 2 for invalid inputs.
"""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import sys
from typing import Sequence

if __name__ == "__main__":
    sys.dont_write_bytecode = True
_SCRIPT_DIR = str(Path(__file__).resolve().parent)
if _SCRIPT_DIR not in sys.path:
    sys.path.insert(0, _SCRIPT_DIR)
import offline  # noqa: E402
import online  # noqa: E402
import snapshot_inventory as inv  # noqa: E402


FORMAT_VERSION = "hourwing-cluster-inventory-v1"
MAX_RECEIPT_BYTES = inv.MAX_RECEIPT_BYTES
MAX_REPORT_BYTES = 16 * 1024 * 1024
MAX_TOTAL_REPORT_BYTES = 64 * 1024 * 1024
MAX_REPORTS_PER_SET = 64
MAX_NODE_ROOTS = 32
MAX_SNAPSHOTS_PER_AREA = inv.MAX_SNAPSHOTS
MAX_ISSUES_PER_REPORT = 64
MAX_LIMITATIONS_PER_REPORT = 32
MAX_LIMITS_KEYS = 16
INVALID_DOCUMENT = inv.INVALID_DOCUMENT

KNOWN_SCAN_ISSUES = frozenset({
    "inconsistent_inode",
    "metadata_limit",
    "metadata_unreadable_or_changed",
    "entry_limit",
    "cross_device",
    "unexpected_file",
    "symlink_or_special_file",
    "entry_unreadable_or_changed",
    "directory_unreadable",
    "snapshot_limit",
    "depth_limit",
    "root_changed",
    "changed_or_unreadable_on_recheck",
})

KNOWN_ROW_REASONS = frozenset({
    "missing_owner",
    "invalid_owner",
    "owner_mismatch",
    "no_matching_receipt",
    "missing_complete_marker",
    "invalid_complete_marker",
    "payload_names_or_sizes_mismatch",
    "multiple_receipt_candidates",
    "scan_incomplete",
})

VALID_OWNERSHIP = frozenset({"matched", "unverified", "conflict", "unknown"})
VALID_ROW_STATES = frozenset({"complete", "incomplete", "trashed", "unknown"})
VALID_TARGET_STATES = frozenset({"complete", "incomplete", "trashed", "missing", "unknown"})
VALID_COMPLETE_MARKERS = frozenset({"matched", "unverified", "conflict", "absent"})

REQUIRED_REPORT_KEYS = frozenset({
    "node_id",
    "scan_complete",
    "issues",
    "receipt_snapshot",
    "active",
    "trash",
    "usage",
})
ALLOWED_REPORT_KEYS = REQUIRED_REPORT_KEYS | frozenset({"limits", "limitations"})

REQUIRED_ROW_KEYS = frozenset({
    "cut_id_sha256",
    "receipt_candidate",
    "ownership",
    "state",
    "complete_marker",
    "usage",
})
ALLOWED_ROW_KEYS = REQUIRED_ROW_KEYS | frozenset({"reason"})

REQUIRED_RECEIPT_SNAPSHOT_KEYS = frozenset({"cut_id_sha256", "state"})
OPTIONAL_RECEIPT_SNAPSHOT_KEYS = frozenset({"receipt_sha256", "cut_point_sha256", "attempt_sha256"})
ALLOWED_RECEIPT_SNAPSHOT_KEYS = REQUIRED_RECEIPT_SNAPSHOT_KEYS | OPTIONAL_RECEIPT_SNAPSHOT_KEYS

USAGE_INT_KEYS = ("files", "logical_bytes")
USAGE_OPT_INT_KEYS = (
    "unique_inodes",
    "unique_logical_bytes",
    "hard_linked_inodes",
    "allocated_bytes",
    "all_links_observed_allocated_bytes",
    "other_links_allocated_bytes",
)
USAGE_ALL_KEYS = frozenset(USAGE_INT_KEYS) | frozenset(USAGE_OPT_INT_KEYS) | frozenset({"reclaimable_bytes"})
NON_ADDITIVE_USAGE_FIELDS = list(USAGE_OPT_INT_KEYS)

LIMITATIONS = [
    "Offline read-only reconciliation only. No result authorizes cleanup or verifies restore readiness.",
    "Payload SHA-256 hashes, backup-inspect checks, and restore isolation are not performed.",
    "Node entries are keyed by logical node_id from the V2 receipt; offline aggregation cannot prove physical host identity.",
    "Legacy snapshot_inventory.py reports record cut_id_sha256 only and omit receipt_sha256, attempt binding, cut_point_sha256, node attestation, and experiment attribution; matching cut_id_sha256 does not prove the exact same receipt.",
    "Point-in-time scans are not atomic. Absence in a scan describes that root only and does not prove cleanup.",
    "Per-node usage keeps active, trash, and total scopes separate because inodes can be shared across active and trash.",
    "Inode counts, hard-linked counts, unique logical bytes, and allocated bytes are non-additive across scopes and nodes and are never summed across nodes.",
    "Reclaimable or freed bytes are always null because open files, hard links, clones, deduplication, and filesystem snapshots prevent predicting freed space.",
]


class InputError(Exception):
    """Only constant operator-safe reason codes from this module may be shown."""

    def __init__(self, reason: str):
        super().__init__(reason)
        self.reason = reason


def _is_uint(value: object, minimum: int = 0) -> bool:
    return online.is_strict_int(value) and minimum <= value < 2**64


def _validate_local_file_path(path: Path) -> Path:
    offline.require(
        path.name not in ("", "..")
        and ":" not in str(path)
        and path.anchor in ("", "/")
        and ".." not in path.parts
        and len(path.parts) <= 64,
        "invalid local path",
    )
    return path


def _parse_node_spec(spec: str) -> tuple[int, Path]:
    if not isinstance(spec, str) or "=" not in spec:
        raise InputError("invalid_node_spec")
    id_str, raw_path = spec.split("=", 1)
    if not id_str.isdigit() or str(int(id_str)) != id_str:
        raise InputError("invalid_node_id")
    node_id = int(id_str)
    if not _is_uint(node_id, 1):
        raise InputError("invalid_node_id")
    if not raw_path or ":" in raw_path:
        raise InputError("invalid_local_path")
    path = Path(raw_path)
    try:
        _validate_local_file_path(path)
    except offline.BackupError:
        raise InputError("invalid_local_path") from None
    return node_id, path


def _normalize_node_pairs(
    pairs: Sequence[tuple[int, Path | str]],
    *,
    max_items: int,
    empty_reason: str,
    limit_reason: str,
) -> list[tuple[int, Path]]:
    if not pairs:
        raise InputError(empty_reason)
    if len(pairs) > max_items:
        raise InputError(limit_reason)
    out: list[tuple[int, Path]] = []
    for item in pairs:
        if not isinstance(item, tuple) or len(item) != 2:
            raise InputError("invalid_node_spec")
        node_id, raw_path = item
        if not _is_uint(node_id, 1):
            raise InputError("invalid_node_id")
        if not isinstance(raw_path, (Path, str)) or not str(raw_path):
            raise InputError("invalid_local_path")
        path = Path(raw_path)
        try:
            _validate_local_file_path(path)
        except offline.BackupError:
            raise InputError("invalid_local_path") from None
        out.append((node_id, path))
    return out


def _read_local_file(path: Path, max_bytes: int, size_reason: str) -> tuple[bytes, tuple[int, int]]:
    _validate_local_file_path(path)
    with inv._local_directory(path.parent) as fd:
        info = inv._stat(fd, path.name)
        if info.st_size > max_bytes:
            raise InputError(size_reason)
        raw = inv._read(fd, path.name, info, max_bytes)
        return raw, (info.st_dev, info.st_ino)


def _load_verified_receipt(receipt_path: Path | str | None, receipt_sha256: str | None) -> tuple[dict, list[dict], str]:
    if receipt_path is None or receipt_sha256 is None:
        raise inv.ReceiptError("receipt_and_digest_required_together")
    try:
        online.require_hex64(receipt_sha256, "receipt digest")
    except INVALID_DOCUMENT:
        raise inv.ReceiptError("invalid_receipt_digest") from None
    path = Path(receipt_path)
    try:
        raw, _ = _read_local_file(path, MAX_RECEIPT_BYTES, "receipt_size_limit")
    except InputError as err:
        raise inv.ReceiptError(err.reason) from None
    except (OSError, *INVALID_DOCUMENT):
        raise inv.ReceiptError("invalid_or_unreadable_receipt") from None
    if online.sha256_bytes(raw) != receipt_sha256:
        raise inv.ReceiptError("receipt_digest_mismatch")
    try:
        receipt = online.parse_json_strict(raw, "receipt")
        nodes = online.validate_v2_receipt(receipt)
        offline.require(
            inv._cut(receipt["cut_id"])
            and _is_uint(receipt["leader_node_id"], 1)
            and all(_is_uint(n["owner"]["node_id"], 1) for n in nodes),
            "invalid receipt",
        )
    except INVALID_DOCUMENT:
        raise inv.ReceiptError("invalid_or_unreadable_receipt") from None
    return receipt, nodes, receipt_sha256


def _validate_usage_block(doc: object) -> tuple[dict, list[str]]:
    offline.require(isinstance(doc, dict) and doc.keys() == USAGE_ALL_KEYS, "invalid usage block")
    out: dict[str, int | None] = {}
    for key in USAGE_INT_KEYS:
        value = doc[key]
        offline.require(_is_uint(value, 0), f"invalid usage {key}")
        out[key] = value
    for key in USAGE_OPT_INT_KEYS:
        value = doc[key]
        offline.require(value is None or _is_uint(value, 0), f"invalid usage {key}")
        out[key] = value
    offline.require(doc["reclaimable_bytes"] is None, "reclaimable_bytes must be null")
    out["reclaimable_bytes"] = None

    conflicts: list[str] = []
    if out["unique_inodes"] is not None and out["unique_inodes"] > out["files"]:
        conflicts.append("inconsistent_usage_accounting")
    if (out["hard_linked_inodes"] is not None and out["unique_inodes"] is not None
            and out["hard_linked_inodes"] > out["unique_inodes"]):
        conflicts.append("inconsistent_usage_accounting")
    if out["unique_logical_bytes"] is not None and out["unique_logical_bytes"] > out["logical_bytes"]:
        conflicts.append("inconsistent_usage_accounting")
    alloc = out["allocated_bytes"]
    all_seen = out["all_links_observed_allocated_bytes"]
    other_links = out["other_links_allocated_bytes"]
    if (alloc is None) != (all_seen is None) or (alloc is None) != (other_links is None):
        conflicts.append("inconsistent_usage_accounting")
    elif alloc is not None and alloc != all_seen + other_links:
        conflicts.append("inconsistent_usage_accounting")
    return out, sorted(set(conflicts))


def _compute_active_trash_overlap(active_u: dict, trash_u: dict, total_u: dict) -> tuple[dict, list[str]]:
    conflicts: list[str] = []
    if active_u["files"] + trash_u["files"] != total_u["files"]:
        conflicts.append("inconsistent_usage_accounting")
    if active_u["logical_bytes"] + trash_u["logical_bytes"] != total_u["logical_bytes"]:
        conflicts.append("inconsistent_usage_accounting")
    overlap: dict[str, int | None] = {}
    for src_key, dst_key in (
        ("unique_inodes", "shared_inodes"),
        ("unique_logical_bytes", "shared_unique_logical_bytes"),
        ("allocated_bytes", "shared_allocated_bytes"),
    ):
        a, t, tot = active_u[src_key], trash_u[src_key], total_u[src_key]
        if a is not None and t is not None and tot is not None:
            if tot < max(a, t) or tot > a + t:
                conflicts.append("inconsistent_usage_accounting")
                overlap[dst_key] = None
            else:
                overlap[dst_key] = a + t - tot
        else:
            overlap[dst_key] = None
    return overlap, sorted(set(conflicts))


def _validate_snapshot_row(row: object) -> tuple[dict, list[str]]:
    offline.require(
        isinstance(row, dict) and REQUIRED_ROW_KEYS <= row.keys() <= ALLOWED_ROW_KEYS,
        "invalid snapshot row",
    )
    online.require_hex64(row["cut_id_sha256"], "row cut_id_sha256")
    offline.require(type(row["receipt_candidate"]) is bool, "invalid receipt_candidate")
    offline.require(row["ownership"] in VALID_OWNERSHIP, "invalid ownership")
    offline.require(row["state"] in VALID_ROW_STATES, "invalid row state")
    offline.require(row["complete_marker"] in VALID_COMPLETE_MARKERS, "invalid complete_marker")
    usage, conflicts = _validate_usage_block(row["usage"])
    clean = {
        "cut_id_sha256": row["cut_id_sha256"],
        "receipt_candidate": row["receipt_candidate"],
        "ownership": row["ownership"],
        "state": row["state"],
        "complete_marker": row["complete_marker"],
        "usage": usage,
    }
    if "reason" in row:
        reason = row["reason"]
        offline.require(isinstance(reason, str) and reason in KNOWN_ROW_REASONS, "invalid row reason")
        clean["reason"] = reason
    return clean, conflicts


def _validate_area(area: object) -> tuple[dict, list[str]]:
    offline.require(isinstance(area, dict) and area.keys() == {"snapshots", "usage"}, "invalid area")
    snaps = area["snapshots"]
    offline.require(isinstance(snaps, list) and len(snaps) <= MAX_SNAPSHOTS_PER_AREA, "invalid snapshots list")
    rows: list[dict] = []
    conflicts: set[str] = set()
    for item in snaps:
        row, row_conflicts = _validate_snapshot_row(item)
        rows.append(row)
        conflicts.update(row_conflicts)
    usage, usage_conflicts = _validate_usage_block(area["usage"])
    conflicts.update(usage_conflicts)
    return {"snapshots": rows, "usage": usage}, sorted(conflicts)


def _validate_report_doc(doc: object) -> tuple[dict, list[str]]:
    offline.require(
        isinstance(doc, dict) and REQUIRED_REPORT_KEYS <= doc.keys() <= ALLOWED_REPORT_KEYS,
        "invalid report schema",
    )
    node_id = doc["node_id"]
    offline.require(_is_uint(node_id, 1), "invalid report node_id")
    scan_complete = doc["scan_complete"]
    offline.require(type(scan_complete) is bool, "invalid scan_complete")
    issues = doc["issues"]
    offline.require(
        isinstance(issues, list)
        and len(issues) <= MAX_ISSUES_PER_REPORT
        and all(isinstance(x, str) and x in KNOWN_SCAN_ISSUES for x in issues),
        "invalid report issues",
    )
    if "limits" in doc:
        limits = doc["limits"]
        offline.require(
            isinstance(limits, dict)
            and len(limits) <= MAX_LIMITS_KEYS
            and all(isinstance(k, str) and _is_uint(v, 0) for k, v in limits.items()),
            "invalid report limits",
        )
    if "limitations" in doc:
        lims = doc["limitations"]
        offline.require(
            isinstance(lims, list)
            and len(lims) <= MAX_LIMITATIONS_PER_REPORT
            and all(isinstance(x, str) for x in lims),
            "invalid report limitations",
        )

    rs_raw = doc["receipt_snapshot"]
    receipt_snapshot = None
    if rs_raw is not None:
        offline.require(
            isinstance(rs_raw, dict)
            and REQUIRED_RECEIPT_SNAPSHOT_KEYS <= rs_raw.keys() <= ALLOWED_RECEIPT_SNAPSHOT_KEYS,
            "invalid receipt_snapshot",
        )
        online.require_hex64(rs_raw["cut_id_sha256"], "receipt_snapshot cut_id_sha256")
        offline.require(rs_raw["state"] in VALID_TARGET_STATES, "invalid receipt_snapshot state")
        receipt_snapshot = {
            "cut_id_sha256": rs_raw["cut_id_sha256"],
            "state": rs_raw["state"],
        }
        for opt_key in OPTIONAL_RECEIPT_SNAPSHOT_KEYS:
            if opt_key in rs_raw:
                online.require_hex64(rs_raw[opt_key], f"receipt_snapshot {opt_key}")
                receipt_snapshot[opt_key] = rs_raw[opt_key]

    active, active_conflicts = _validate_area(doc["active"])
    trash, trash_conflicts = _validate_area(doc["trash"])
    total_usage, total_conflicts = _validate_usage_block(doc["usage"])
    overlap, overlap_conflicts = _compute_active_trash_overlap(active["usage"], trash["usage"], total_usage)

    conflicts = sorted(set(active_conflicts) | set(trash_conflicts) | set(total_conflicts) | set(overlap_conflicts))
    clean = {
        "node_id": node_id,
        "scan_complete": scan_complete,
        "issues": sorted(set(issues)),
        "receipt_snapshot": receipt_snapshot,
        "active": active,
        "trash": trash,
        "usage": total_usage,
        "active_trash_overlap": overlap,
    }
    return clean, conflicts


def _load_report_entries(
    pairs: Sequence[tuple[int, Path]],
    budget: list[int],
) -> list[dict]:
    entries: list[dict] = []
    for claimed_node_id, path in pairs:
        limit = min(MAX_REPORT_BYTES, budget[0])
        if limit <= 0:
            raise InputError("total_report_size_limit")
        try:
            raw, source_key = _read_local_file(path, limit, "report_size_limit")
        except InputError as err:
            if err.reason == "report_size_limit" and budget[0] < MAX_REPORT_BYTES:
                raise InputError("total_report_size_limit") from None
            raise
        except (OSError, *INVALID_DOCUMENT):
            raise InputError("invalid_or_unreadable_report") from None
        budget[0] -= len(raw)
        try:
            doc = online.parse_json_strict(raw, "report")
            clean, accounting_conflicts = _validate_report_doc(doc)
        except INVALID_DOCUMENT:
            raise InputError("invalid_report_schema") from None
        entries.append({
            "claimed_node_id": claimed_node_id,
            "report": clean,
            "accounting_conflicts": accounting_conflicts,
            "report_sha256": online.sha256_bytes(raw),
            "source_key": source_key,
        })
    return entries


def _evaluate_single_report(
    entry: dict,
    *,
    receipt: dict,
    receipt_sha256: str,
    expected_cut_id_sha256: str,
    expected_attempt_sha256: str,
    receipt_nodes_by_id: dict[int, dict],
    is_live: bool,
) -> dict:
    claimed_id = entry["claimed_node_id"]
    rep = entry["report"]
    report_id = rep["node_id"]
    conflicts: set[str] = set(entry["accounting_conflicts"])
    evidence_gaps: set[str] = set()
    same_cut_different_receipt = False
    node_mismatch = False
    unexpected_node = False

    claimed_node_unexpected = claimed_id not in receipt_nodes_by_id
    report_node_unexpected = report_id not in receipt_nodes_by_id
    if claimed_id != report_id:
        node_mismatch = True
        conflicts.add("claimed_node_id_mismatch")
    if claimed_node_unexpected:
        unexpected_node = True
        conflicts.add("node_not_in_receipt")
    if report_node_unexpected:
        unexpected_node = True
        if not claimed_node_unexpected:
            conflicts.add("report_node_not_in_receipt")
    receipt_node = receipt_nodes_by_id.get(claimed_id) if claimed_id == report_id else None

    scan_complete = rep["scan_complete"]
    scan_issues = list(rep["issues"])
    if scan_complete and scan_issues:
        conflicts.add("inconsistent_scan_complete_flag")
        scan_complete = False
    elif (not scan_complete) and (not scan_issues):
        conflicts.add("incomplete_scan_without_issues")
    if not scan_complete:
        evidence_gaps.add("scan_incomplete")

    rs = rep["receipt_snapshot"]
    if is_live:
        if claimed_id in receipt_nodes_by_id:
            if rs is None or rs["cut_id_sha256"] != expected_cut_id_sha256:
                receipt_binding = "conflict"
                conflicts.add("live_scan_receipt_mismatch")
            else:
                receipt_binding = "direct_inventory_verified"
        else:
            receipt_binding = "conflict"
    else:
        evidence_gaps.add("report_missing_node_attestation")
        evidence_gaps.add("report_missing_experiment_attribution")
        if rs is None:
            receipt_binding = "unverified_no_receipt"
            evidence_gaps.update({
                "report_scanned_without_receipt",
                "report_missing_receipt_sha256",
                "report_missing_attempt_binding",
                "report_missing_cut_point_sha256",
            })
        elif rs["cut_id_sha256"] != expected_cut_id_sha256:
            receipt_binding = "conflict"
            conflicts.add("cut_id_mismatch")
        else:
            has_r = "receipt_sha256" in rs
            has_cp = "cut_point_sha256" in rs
            has_att = "attempt_sha256" in rs
            digest_conflict = False
            if has_r and rs["receipt_sha256"] != receipt_sha256:
                conflicts.add("receipt_sha256_mismatch")
                same_cut_different_receipt = True
                digest_conflict = True
            if has_cp and rs["cut_point_sha256"] != receipt["cut_point_sha256"]:
                conflicts.add("cut_point_sha256_mismatch")
                same_cut_different_receipt = True
                digest_conflict = True
            if has_att and rs["attempt_sha256"] != expected_attempt_sha256:
                conflicts.add("attempt_sha256_mismatch")
                same_cut_different_receipt = True
                digest_conflict = True
            if not has_r:
                evidence_gaps.add("report_missing_receipt_sha256")
            if not has_att:
                evidence_gaps.add("report_missing_attempt_binding")
            if not has_cp:
                evidence_gaps.add("report_missing_cut_point_sha256")
            if digest_conflict:
                receipt_binding = "conflict"
            elif has_r and has_cp and has_att:
                receipt_binding = "report_full_receipt_digest_matched"
            else:
                receipt_binding = "cut_id_only_unproven"

    active_rows = rep["active"]["snapshots"]
    trash_rows = rep["trash"]["snapshots"]
    active_candidates = [row for row in active_rows if row["receipt_candidate"]]
    trash_candidates = [row for row in trash_rows if row["receipt_candidate"]]
    all_candidates = active_candidates + trash_candidates
    active_same_cut_other = [
        row for row in active_rows
        if row["cut_id_sha256"] == expected_cut_id_sha256 and not row["receipt_candidate"]
    ]
    trash_same_cut_other = [
        row for row in trash_rows
        if row["cut_id_sha256"] == expected_cut_id_sha256 and not row["receipt_candidate"]
    ]
    active_other_cut = [row for row in active_rows if row["cut_id_sha256"] != expected_cut_id_sha256]
    trash_other_cut = [row for row in trash_rows if row["cut_id_sha256"] != expected_cut_id_sha256]

    if rs is None:
        if all_candidates or any(
            row["ownership"] == "matched" or row["complete_marker"] == "matched"
            for row in active_rows + trash_rows
        ):
            conflicts.add("inconsistent_receipt_candidate_without_receipt")
    if len(all_candidates) > 1:
        conflicts.add("multiple_receipt_candidates")

    metadata_read_issue = bool({"metadata_limit", "metadata_unreadable_or_changed"} & set(scan_issues))
    for area_name, rows in (("active", active_rows), ("trash", trash_rows)):
        for row in rows:
            reason = row.get("reason")
            is_target_cut = row["cut_id_sha256"] == expected_cut_id_sha256
            if row["ownership"] == "conflict" or reason == "owner_mismatch":
                conflicts.add(f"{area_name}_owner_conflict")
                if is_target_cut:
                    same_cut_different_receipt = True
            if (row["complete_marker"] == "conflict" or reason == "invalid_complete_marker") and (
                scan_complete or not metadata_read_issue
            ):
                conflicts.add(f"{area_name}_complete_marker_conflict")
                if is_target_cut:
                    same_cut_different_receipt = True
            if scan_complete and reason == "payload_names_or_sizes_mismatch":
                conflicts.add(f"{area_name}_payload_names_or_sizes_mismatch")
            if reason == "multiple_receipt_candidates":
                conflicts.add("multiple_receipt_candidates")
            if row["receipt_candidate"] and reason == "missing_owner" and scan_complete:
                conflicts.add(f"{area_name}_missing_owner")
            if row["receipt_candidate"] and reason == "invalid_owner" and (
                scan_complete or not metadata_read_issue
            ):
                conflicts.add(f"{area_name}_invalid_owner")

    if rs is not None and rs["cut_id_sha256"] == expected_cut_id_sha256:
        if active_same_cut_other:
            conflicts.add("active_same_cut_other_receipt_snapshot")
            same_cut_different_receipt = True
        if trash_same_cut_other:
            conflicts.add("trash_same_cut_other_receipt_snapshot")
            same_cut_different_receipt = True

    if (receipt_node is not None and scan_complete
            and len(active_candidates) == 1 and active_candidates[0]["state"] == "complete"):
        cand_usage = active_candidates[0]["usage"]
        exp_files = receipt_node["files"]
        exp_bytes = receipt_node["bytes"]
        # Complete snapshot contains payload files plus owner.json, complete.json, and optional complete.json.tmp.
        bad_files = cand_usage["files"] not in (exp_files + 2, exp_files + 3)
        bad_min_bytes = cand_usage["logical_bytes"] < exp_bytes + 2
        bad_max_bytes = (
            cand_usage["files"] == exp_files + 2
            and cand_usage["logical_bytes"] > exp_bytes + inv.MAX_OWNER_BYTES + inv.MAX_METADATA_BYTES
        )
        if bad_files or bad_min_bytes or bad_max_bytes:
            conflicts.add("same_cut_receipt_metrics_conflict")
            same_cut_different_receipt = True
            receipt_binding = "conflict"

    target_state = None
    if rs is not None:
        target_state = rs["state"]
        if (not scan_complete) and target_state != "unknown":
            conflicts.add("inconsistent_partial_scan_state")
        elif scan_complete:
            if target_state == "complete":
                if not (len(all_candidates) == 1 and len(active_candidates) == 1
                        and active_candidates[0]["state"] == "complete"
                        and active_candidates[0]["ownership"] == "matched"
                        and active_candidates[0]["complete_marker"] == "matched"):
                    conflicts.add("inconsistent_target_state")
            elif target_state == "incomplete":
                if not (len(all_candidates) == 1 and len(active_candidates) == 1
                        and active_candidates[0]["state"] == "incomplete"
                        and active_candidates[0]["ownership"] == "matched"):
                    conflicts.add("inconsistent_target_state")
            elif target_state == "trashed":
                if not (len(all_candidates) == 1 and len(trash_candidates) == 1
                        and trash_candidates[0]["state"] == "trashed"):
                    conflicts.add("inconsistent_target_state")
            elif target_state == "missing":
                if all_candidates:
                    conflicts.add("inconsistent_target_state")

    if same_cut_different_receipt or node_mismatch or unexpected_node:
        receipt_binding = "conflict"

    if conflicts:
        snapshot_presence = "conflict"
    elif (not scan_complete) or rs is None or target_state == "unknown":
        snapshot_presence = "missing_evidence"
    elif target_state == "complete":
        snapshot_presence = "present_complete"
    elif target_state == "incomplete":
        snapshot_presence = "present_incomplete"
    elif target_state == "trashed":
        snapshot_presence = "trashed_residual"
    elif target_state == "missing":
        snapshot_presence = "absent_in_scan"
    else:
        snapshot_presence = "missing_evidence"

    trash_files = rep["trash"]["usage"]["files"]
    has_trash_residual = bool(trash_rows) or trash_files > 0
    has_same_cut_trash = bool(trash_candidates) or bool(trash_same_cut_other)
    has_other_cut_trash = bool(trash_other_cut) or (trash_files > 0 and not trash_rows)

    shared_inodes = rep["active_trash_overlap"]["shared_inodes"]
    has_shared_active_trash_inode = shared_inodes is not None and shared_inodes > 0

    usage_view = {
        "active": rep["active"]["usage"],
        "trash": rep["trash"]["usage"],
        "total": rep["usage"],
        "active_trash_overlap": rep["active_trash_overlap"],
        "reclaimable_bytes": None,
    }
    active_candidate_usage = (
        dict(active_candidates[0]["usage"])
        if len(active_candidates) == 1 and active_candidates[0]["state"] == "complete"
        else None
    )

    return {
        "claimed_node_id": claimed_id,
        "report_node_id": report_id,
        "report_sha256": entry["report_sha256"],
        "source_key": entry["source_key"],
        "scan_complete": scan_complete,
        "scan_issues": scan_issues,
        "target_state": target_state,
        "snapshot_presence": snapshot_presence,
        "receipt_binding": receipt_binding,
        "conflicts": sorted(conflicts),
        "evidence_gaps": sorted(evidence_gaps),
        "same_cut_different_receipt": same_cut_different_receipt,
        "node_mismatch": node_mismatch,
        "unexpected_node": unexpected_node,
        "report_node_unexpected": report_node_unexpected,
        "residuals": {
            "has_trash_residual": has_trash_residual,
            "target_cut_trash_count": len(trash_candidates),
            "same_cut_other_receipt_trash_count": len(trash_same_cut_other),
            "other_cut_trash_count": len(trash_other_cut),
            "trash_files": trash_files,
            "active_same_cut_other_receipt_count": len(active_same_cut_other),
            "active_other_cut_count": len(active_other_cut),
        },
        "has_same_cut_trash": has_same_cut_trash,
        "has_other_cut_trash": has_other_cut_trash,
        "has_shared_active_trash_inode": has_shared_active_trash_inode,
        "active_snapshot_count": len(active_rows),
        "trash_snapshot_count": len(trash_rows),
        "usage": usage_view,
        "active_candidate_usage": active_candidate_usage,
    }


def _public_report_item(ev: dict) -> dict:
    return {
        "claimed_node_id": ev["claimed_node_id"],
        "report_node_id": ev["report_node_id"],
        "report_sha256": ev["report_sha256"],
        "scan_complete": ev["scan_complete"],
        "target_state": ev["target_state"],
        "snapshot_presence": ev["snapshot_presence"],
        "receipt_binding": ev["receipt_binding"],
        "conflicts": ev["conflicts"],
        "evidence_gaps": ev["evidence_gaps"],
        "scan_issues": ev["scan_issues"],
        "active_snapshot_count": ev["active_snapshot_count"],
        "trash_snapshot_count": ev["trash_snapshot_count"],
        "residuals": ev["residuals"],
        "usage": ev["usage"],
    }


def _combine_node_record(
    node_id: int,
    *,
    expected_in_receipt: bool,
    receipt_node: dict | None,
    evaluated: list[dict],
    duplicate_reported_ids: set[int],
    duplicate_source_keys: set[tuple[int, int]],
    is_live: bool,
) -> tuple[dict, dict]:
    if not evaluated:
        record = {
            "node_id": node_id,
            "expected_in_receipt": expected_in_receipt,
            "expected_payload_files": receipt_node["files"] if receipt_node else None,
            "expected_payload_bytes": receipt_node["bytes"] if receipt_node else None,
            "report_count": 0,
            "scan_complete": False,
            "snapshot_presence": "missing_evidence",
            "receipt_binding": "absent",
            "target_state": None,
            "conflicts": [],
            "evidence_gaps": ["missing_node_report"],
            "scan_issues": [],
            "residuals": {
                "has_trash_residual": False,
                "target_cut_trash_count": 0,
                "same_cut_other_receipt_trash_count": 0,
                "other_cut_trash_count": 0,
                "trash_files": 0,
                "active_same_cut_other_receipt_count": 0,
                "active_other_cut_count": 0,
            },
            "usage": None,
            "reports": [],
        }
        flags = {
            "duplicate": False,
            "mismatch": False,
            "same_cut_different_receipt": False,
            "has_same_cut_trash": False,
            "has_other_cut_trash": False,
            "has_shared_active_trash_inode": False,
            "unexpected_report_node_ids": set(),
            "active_candidate_usage": None,
        }
        return record, flags

    conflicts: set[str] = set()
    evidence_gaps: set[str] = set()
    scan_issues: set[str] = set()
    duplicate = len(evaluated) > 1
    if duplicate:
        conflicts.add("duplicate_node_report")

    mismatch = False
    same_cut_different_receipt = False
    has_same_cut_trash = False
    has_other_cut_trash = False
    has_shared_active_trash_inode = False
    unexpected_report_node_ids: set[int] = set()

    for ev in evaluated:
        ev_conflicts = set(ev["conflicts"])
        if ev["report_node_id"] in duplicate_reported_ids:
            duplicate = True
            ev_conflicts.add("duplicate_report_node_id")
        if ev["source_key"] is not None and ev["source_key"] in duplicate_source_keys:
            duplicate = True
            ev_conflicts.add("duplicate_node_root_directory" if is_live else "duplicate_report_file")
        if ev_conflicts != set(ev["conflicts"]):
            ev["conflicts"] = sorted(ev_conflicts)
            ev["snapshot_presence"] = "conflict"
            ev["receipt_binding"] = "conflict"
        conflicts.update(ev_conflicts)
        evidence_gaps.update(ev["evidence_gaps"])
        scan_issues.update(ev["scan_issues"])
        mismatch = mismatch or ev["node_mismatch"]
        same_cut_different_receipt = same_cut_different_receipt or ev["same_cut_different_receipt"]
        has_same_cut_trash = has_same_cut_trash or ev["has_same_cut_trash"]
        has_other_cut_trash = has_other_cut_trash or ev["has_other_cut_trash"]
        has_shared_active_trash_inode = has_shared_active_trash_inode or ev["has_shared_active_trash_inode"]
        if ev["report_node_unexpected"] and ev["report_node_id"] != node_id:
            unexpected_report_node_ids.add(ev["report_node_id"])

    if len(evaluated) == 1 and not conflicts:
        single = evaluated[0]
        scan_complete = single["scan_complete"]
        snapshot_presence = single["snapshot_presence"]
        receipt_binding = single["receipt_binding"]
        target_state = single["target_state"]
        usage = single["usage"]
        residuals = single["residuals"]
        active_candidate_usage = single["active_candidate_usage"]
    else:
        scan_complete = all(ev["scan_complete"] for ev in evaluated)
        snapshot_presence = "conflict" if conflicts else evaluated[0]["snapshot_presence"]
        receipt_binding = "conflict" if conflicts else evaluated[0]["receipt_binding"]
        target_state = evaluated[0]["target_state"] if len(evaluated) == 1 else None
        usage = evaluated[0]["usage"] if (len(evaluated) == 1 and not mismatch) else None
        active_candidate_usage = (
            evaluated[0]["active_candidate_usage"] if (len(evaluated) == 1 and not mismatch) else None
        )
        residuals = {
            "has_trash_residual": any(ev["residuals"]["has_trash_residual"] for ev in evaluated),
            "target_cut_trash_count": max(ev["residuals"]["target_cut_trash_count"] for ev in evaluated),
            "same_cut_other_receipt_trash_count": max(
                ev["residuals"]["same_cut_other_receipt_trash_count"] for ev in evaluated
            ),
            "other_cut_trash_count": max(ev["residuals"]["other_cut_trash_count"] for ev in evaluated),
            "trash_files": max(ev["residuals"]["trash_files"] for ev in evaluated),
            "active_same_cut_other_receipt_count": max(
                ev["residuals"]["active_same_cut_other_receipt_count"] for ev in evaluated
            ),
            "active_other_cut_count": max(ev["residuals"]["active_other_cut_count"] for ev in evaluated),
        }

    record = {
        "node_id": node_id,
        "expected_in_receipt": expected_in_receipt,
        "expected_payload_files": receipt_node["files"] if receipt_node else None,
        "expected_payload_bytes": receipt_node["bytes"] if receipt_node else None,
        "report_count": len(evaluated),
        "scan_complete": scan_complete,
        "snapshot_presence": snapshot_presence,
        "receipt_binding": receipt_binding,
        "target_state": target_state,
        "conflicts": sorted(conflicts),
        "evidence_gaps": sorted(evidence_gaps),
        "scan_issues": sorted(scan_issues),
        "residuals": residuals,
        "usage": usage,
        "reports": [_public_report_item(ev) for ev in evaluated],
    }
    flags = {
        "duplicate": duplicate,
        "mismatch": mismatch,
        "same_cut_different_receipt": same_cut_different_receipt,
        "has_same_cut_trash": has_same_cut_trash,
        "has_other_cut_trash": has_other_cut_trash,
        "has_shared_active_trash_inode": has_shared_active_trash_inode,
        "unexpected_report_node_ids": unexpected_report_node_ids,
        "active_candidate_usage": active_candidate_usage,
    }
    return record, flags


def _reconcile_phase(
    *,
    receipt: dict,
    receipt_nodes: list[dict],
    receipt_sha256: str,
    entries: list[dict],
    is_live: bool,
) -> tuple[dict, dict[int, dict | None]]:
    expected_ids = [n["node_id"] for n in receipt_nodes]
    receipt_nodes_by_id = {n["node_id"]: n for n in receipt_nodes}
    expected_cut_id_sha256 = online.sha256_bytes(receipt["cut_id"].encode("ascii"))
    expected_attempt_sha256 = online.sha256_bytes(receipt["attempt"].encode("ascii"))

    reported_counts: dict[int, int] = {}
    source_counts: dict[tuple[int, int], int] = {}
    by_claimed: dict[int, list[dict]] = {}
    for entry in entries:
        ev = _evaluate_single_report(
            entry,
            receipt=receipt,
            receipt_sha256=receipt_sha256,
            expected_cut_id_sha256=expected_cut_id_sha256,
            expected_attempt_sha256=expected_attempt_sha256,
            receipt_nodes_by_id=receipt_nodes_by_id,
            is_live=is_live,
        )
        rid = ev["report_node_id"]
        reported_counts[rid] = reported_counts.get(rid, 0) + 1
        if ev["source_key"] is not None:
            source_counts[ev["source_key"]] = source_counts.get(ev["source_key"], 0) + 1
        by_claimed.setdefault(ev["claimed_node_id"], []).append(ev)

    duplicate_reported_ids = {nid for nid, count in reported_counts.items() if count > 1}
    duplicate_source_keys = {key for key, count in source_counts.items() if count > 1}

    node_records: list[dict] = []
    unexpected_records: list[dict] = []
    active_candidate_usage_by_node: dict[int, dict | None] = {}

    confirmed_present: set[int] = set()
    cut_id_only_present: set[int] = set()
    incomplete_present: set[int] = set()
    absent_in_scan: set[int] = set()
    conflict_ids: set[int] = set()
    missing_report_ids: set[int] = set()
    duplicate_ids: set[int] = set()
    mismatched_ids: set[int] = set()
    unexpected_ids: set[int] = set()
    same_cut_diff_receipt_ids: set[int] = set()
    incomplete_scan_ids: set[int] = set()
    unverified_binding_ids: set[int] = set()
    missing_evidence_ids: set[int] = set()
    trash_residual_ids: set[int] = set()
    same_cut_trash_ids: set[int] = set()
    other_cut_trash_ids: set[int] = set()
    active_other_cut_ids: set[int] = set()
    shared_inode_ids: set[int] = set()
    observed_ids: set[int] = set()
    boundaries: set[str] = {
        "payload_hashes_not_checked",
        "physical_host_identity_unverified",
    }

    def _collect(record: dict, flags: dict) -> None:
        nid = record["node_id"]
        if record["report_count"] > 0:
            observed_ids.add(nid)
        else:
            missing_report_ids.add(nid)
        if record["conflicts"]:
            conflict_ids.add(nid)
        if flags["duplicate"]:
            duplicate_ids.add(nid)
        if flags["mismatch"]:
            mismatched_ids.add(nid)
        if flags["same_cut_different_receipt"]:
            same_cut_diff_receipt_ids.add(nid)
        for extra_id in flags["unexpected_report_node_ids"]:
            unexpected_ids.add(extra_id)
            conflict_ids.add(extra_id)
        if not record["expected_in_receipt"]:
            unexpected_ids.add(nid)
            conflict_ids.add(nid)
        if record["report_count"] > 0 and not record["scan_complete"]:
            incomplete_scan_ids.add(nid)
        has_missing_evidence = (
            record["snapshot_presence"] == "missing_evidence"
            or record["report_count"] == 0
            or not record["scan_complete"]
            or (record["expected_in_receipt"]
                and "report_scanned_without_receipt" in record["evidence_gaps"])
        )
        if has_missing_evidence:
            missing_evidence_ids.add(nid)
        if record["expected_in_receipt"] and record["scan_complete"] and not record["conflicts"]:
            if record["snapshot_presence"] == "present_complete":
                if record["receipt_binding"] in ("direct_inventory_verified", "report_full_receipt_digest_matched"):
                    confirmed_present.add(nid)
                else:
                    cut_id_only_present.add(nid)
            elif record["snapshot_presence"] == "present_incomplete":
                incomplete_present.add(nid)
            elif record["snapshot_presence"] == "absent_in_scan":
                absent_in_scan.add(nid)
        if record["receipt_binding"] in ("cut_id_only_unproven", "unverified_no_receipt"):
            unverified_binding_ids.add(nid)
        if record["residuals"]["has_trash_residual"]:
            trash_residual_ids.add(nid)
        if flags["has_same_cut_trash"]:
            same_cut_trash_ids.add(nid)
        if flags["has_other_cut_trash"]:
            other_cut_trash_ids.add(nid)
        if record["residuals"]["active_other_cut_count"] > 0:
            active_other_cut_ids.add(nid)
        if flags["has_shared_active_trash_inode"]:
            shared_inode_ids.add(nid)
        for gap in record["evidence_gaps"]:
            if gap in (
                "report_missing_receipt_sha256",
                "report_missing_attempt_binding",
                "report_missing_cut_point_sha256",
                "report_missing_node_attestation",
                "report_missing_experiment_attribution",
            ):
                boundaries.add(gap)

    for nid in expected_ids:
        rec, flags = _combine_node_record(
            nid,
            expected_in_receipt=True,
            receipt_node=receipt_nodes_by_id[nid],
            evaluated=by_claimed.get(nid, []),
            duplicate_reported_ids=duplicate_reported_ids,
            duplicate_source_keys=duplicate_source_keys,
            is_live=is_live,
        )
        node_records.append(rec)
        active_candidate_usage_by_node[nid] = flags["active_candidate_usage"]
        _collect(rec, flags)

    for nid in sorted(k for k in by_claimed if k not in receipt_nodes_by_id):
        rec, flags = _combine_node_record(
            nid,
            expected_in_receipt=False,
            receipt_node=None,
            evaluated=by_claimed[nid],
            duplicate_reported_ids=duplicate_reported_ids,
            duplicate_source_keys=duplicate_source_keys,
            is_live=is_live,
        )
        unexpected_records.append(rec)
        _collect(rec, flags)

    present_expected = confirmed_present | cut_id_only_present
    mixed_presence = bool(present_expected) and bool(absent_in_scan)

    all_expected_complete = (
        len(node_records) == len(expected_ids)
        and all(
            rec["report_count"] == 1
            and rec["scan_complete"]
            and rec["usage"] is not None
            for rec in node_records
        )
        and not unexpected_records
        and not conflict_ids
        and not duplicate_ids
        and not mismatched_ids
    )
    if all_expected_complete:
        additive = {
            "all_expected_nodes_complete": True,
            "active_files": sum(rec["usage"]["active"]["files"] for rec in node_records),
            "active_logical_bytes": sum(rec["usage"]["active"]["logical_bytes"] for rec in node_records),
            "trash_files": sum(rec["usage"]["trash"]["files"] for rec in node_records),
            "trash_logical_bytes": sum(rec["usage"]["trash"]["logical_bytes"] for rec in node_records),
            "total_files": sum(rec["usage"]["total"]["files"] for rec in node_records),
            "total_logical_bytes": sum(rec["usage"]["total"]["logical_bytes"] for rec in node_records),
        }
    else:
        additive = {
            "all_expected_nodes_complete": False,
            "active_files": None,
            "active_logical_bytes": None,
            "trash_files": None,
            "trash_logical_bytes": None,
            "total_files": None,
            "total_logical_bytes": None,
        }

    phase = {
        "summary": {
            "expected_node_ids": expected_ids,
            "observed_node_ids": sorted(observed_ids),
            "confirmed_present_node_ids": sorted(confirmed_present),
            "cut_id_only_present_node_ids": sorted(cut_id_only_present),
            "incomplete_present_node_ids": sorted(incomplete_present),
            "absent_in_scan_node_ids": sorted(absent_in_scan),
            "mixed_presence": mixed_presence,
            "conflict_node_ids": sorted(conflict_ids),
            "missing_report_node_ids": sorted(missing_report_ids),
            "duplicate_node_ids": sorted(duplicate_ids),
            "mismatched_node_ids": sorted(mismatched_ids),
            "unexpected_node_ids": sorted(unexpected_ids),
            "same_cut_different_receipt_node_ids": sorted(same_cut_diff_receipt_ids),
            "incomplete_scan_node_ids": sorted(incomplete_scan_ids),
            "unverified_receipt_binding_node_ids": sorted(unverified_binding_ids),
            "missing_evidence_node_ids": sorted(missing_evidence_ids),
            "trash_residual_node_ids": sorted(trash_residual_ids),
            "same_cut_trash_residual_node_ids": sorted(same_cut_trash_ids),
            "other_cut_trash_residual_node_ids": sorted(other_cut_trash_ids),
            "active_other_cut_node_ids": sorted(active_other_cut_ids),
            "shared_active_trash_inode_node_ids": sorted(shared_inode_ids),
        },
        "usage_summary": {
            "additive_only_complete_expected_nodes": additive,
            "non_additive_fields_not_aggregated": list(NON_ADDITIVE_USAGE_FIELDS),
            "reclaimable_bytes": None,
        },
        "evidence_boundaries": sorted(boundaries),
        "nodes": node_records,
        "unexpected_nodes": unexpected_records,
    }
    return phase, active_candidate_usage_by_node


def _receipt_summary(receipt: dict, receipt_nodes: list[dict], receipt_sha256: str) -> dict:
    return {
        "format": online.FORMAT_V2,
        "receipt_sha256": receipt_sha256,
        "cut_id_sha256": online.sha256_bytes(receipt["cut_id"].encode("ascii")),
        "attempt_sha256": online.sha256_bytes(receipt["attempt"].encode("ascii")),
        "cut_point_sha256": receipt["cut_point_sha256"],
        "cluster_identity_sha256": receipt["cluster_identity_sha256"],
        "rf": receipt["rf"],
        "expected_node_ids": [n["node_id"] for n in receipt_nodes],
    }


def _limits_summary(*, max_entries: int = inv.MAX_ENTRIES, max_depth: int = inv.MAX_DEPTH) -> dict:
    return {
        "receipt_bytes": MAX_RECEIPT_BYTES,
        "report_bytes": MAX_REPORT_BYTES,
        "total_report_bytes": MAX_TOTAL_REPORT_BYTES,
        "reports_per_set": MAX_REPORTS_PER_SET,
        "node_roots": MAX_NODE_ROOTS,
        "snapshots_per_area": MAX_SNAPSHOTS_PER_AREA,
        "max_entries": max_entries,
        "max_depth": max_depth,
    }


def _phase_has_findings(phase: dict, *, strict_receipt_binding: bool = False) -> bool:
    s = phase["summary"]
    if s["mixed_presence"]:
        return True
    if any(s[key] for key in (
        "conflict_node_ids",
        "missing_report_node_ids",
        "duplicate_node_ids",
        "mismatched_node_ids",
        "unexpected_node_ids",
        "same_cut_different_receipt_node_ids",
        "incomplete_scan_node_ids",
        "missing_evidence_node_ids",
        "incomplete_present_node_ids",
        "trash_residual_node_ids",
    )):
        return True
    if strict_receipt_binding and s["unverified_receipt_binding_node_ids"]:
        return True
    return False


def _compare_before_after(
    expected_ids: list[int],
    before_phase: dict,
    after_phase: dict,
    before_cand: dict[int, dict | None],
    after_cand: dict[int, dict | None],
) -> tuple[dict, list[dict]]:
    before_by_id = {n["node_id"]: n for n in before_phase["nodes"]}
    after_by_id = {n["node_id"]: n for n in after_phase["nodes"]}

    complete_to_absent: list[int] = []
    after_active_residual: list[int] = []
    after_trash_residual: list[int] = []
    before_not_present: list[int] = []
    anomalous: list[int] = []
    unresolved: list[int] = []
    comparison_nodes: list[dict] = []

    for nid in expected_ids:
        b = before_by_id[nid]
        a = after_by_id[nid]
        bp = b["snapshot_presence"]
        ap = a["snapshot_presence"]
        issues: list[str] = []

        if b["conflicts"] or not b["scan_complete"] or bp in ("conflict", "missing_evidence"):
            issues.append("before_phase_unresolved")
        if a["conflicts"] or not a["scan_complete"] or ap in ("conflict", "missing_evidence"):
            issues.append("after_phase_unresolved")
        if b["residuals"]["has_trash_residual"]:
            issues.append("before_trash_residual")
        if a["residuals"]["has_trash_residual"]:
            issues.append("after_trash_residual")
            after_trash_residual.append(nid)
        if ap in ("present_complete", "present_incomplete"):
            issues.append("after_active_target_residual")
            after_active_residual.append(nid)
        if bp != "present_complete":
            before_not_present.append(nid)
            if bp not in ("conflict", "missing_evidence"):
                issues.append("before_not_observed_present")

        if bp in ("conflict", "missing_evidence") or ap in ("conflict", "missing_evidence"):
            transition = "unresolved"
            unresolved.append(nid)
        elif bp == "present_complete" and ap == "absent_in_scan":
            transition = "complete_to_absent"
            if not issues:
                complete_to_absent.append(nid)
        elif bp == "present_complete" and ap == "trashed_residual":
            transition = "complete_to_trashed"
        elif bp == "present_complete" and ap in ("present_complete", "present_incomplete"):
            transition = "complete_still_active"
            bc = before_cand.get(nid)
            ac = after_cand.get(nid)
            if bc is not None and ac is not None and (
                bc["files"] != ac["files"] or bc["logical_bytes"] != ac["logical_bytes"]
            ):
                issues.append("active_snapshot_usage_changed")
                anomalous.append(nid)
        elif bp == "absent_in_scan" and ap in ("present_complete", "present_incomplete", "trashed_residual"):
            transition = "anomalous_appeared_after_cleanup"
            issues.append("anomalous_transition")
            anomalous.append(nid)
        elif bp == "trashed_residual" and ap in ("present_complete", "present_incomplete"):
            transition = "anomalous_resurfaced_active"
            issues.append("anomalous_transition")
            anomalous.append(nid)
        elif bp == "present_incomplete" and ap == "absent_in_scan":
            transition = "incomplete_to_absent"
        elif bp == "present_incomplete" and ap in ("present_complete", "present_incomplete", "trashed_residual"):
            transition = "incomplete_still_present"
            if ap == "present_complete":
                issues.append("anomalous_transition")
                anomalous.append(nid)
        elif bp == "trashed_residual" and ap == "absent_in_scan":
            transition = "trashed_to_absent"
        elif bp == "trashed_residual" and ap == "trashed_residual":
            transition = "trashed_still_trashed"
        elif bp == "absent_in_scan" and ap == "absent_in_scan":
            transition = "absent_to_absent"
        else:
            transition = "unresolved"
            unresolved.append(nid)

        comparison_nodes.append({
            "node_id": nid,
            "before_presence": bp,
            "after_presence": ap,
            "before_receipt_binding": b["receipt_binding"],
            "after_receipt_binding": a["receipt_binding"],
            "before_trash_residual": b["residuals"]["has_trash_residual"],
            "after_trash_residual": a["residuals"]["has_trash_residual"],
            "transition": transition,
            "issues": sorted(set(issues)),
            "observed_usage_before": b["usage"],
            "observed_usage_after": a["usage"],
            "reclaimable_bytes": None,
        })

    if after_phase["unexpected_nodes"]:
        for rec in after_phase["unexpected_nodes"]:
            if rec["residuals"]["has_trash_residual"]:
                after_trash_residual.append(rec["node_id"])

    summary = {
        "expected_node_ids": list(expected_ids),
        "complete_to_absent_node_ids": sorted(set(complete_to_absent)),
        "after_active_residual_node_ids": sorted(set(after_active_residual)),
        "after_trash_residual_node_ids": sorted(set(after_trash_residual)),
        "before_not_observed_present_node_ids": sorted(set(before_not_present)),
        "anomalous_transition_node_ids": sorted(set(anomalous)),
        "unresolved_node_ids": sorted(set(unresolved)),
        "cleanup_authorized": False,
        "restore_verified": False,
        "reclaimable_bytes": None,
    }
    return summary, comparison_nodes


def _status_label(has_findings: bool, unverified_binding: bool) -> str:
    if has_findings:
        return "findings_detected"
    if unverified_binding:
        return "clean_with_evidence_boundaries"
    return "clean_verified_receipt"


def exit_code(result: dict, *, strict_receipt_binding: bool = False) -> int:
    if not result.get("reconciled"):
        return 2
    mode = result["mode"]
    if mode == "before_after_reports":
        comp = result["comparison_summary"]
        has_findings = (
            _phase_has_findings(result["before"], strict_receipt_binding=strict_receipt_binding)
            or _phase_has_findings(result["after"], strict_receipt_binding=strict_receipt_binding)
            or any(comp[k] for k in (
                "after_active_residual_node_ids",
                "after_trash_residual_node_ids",
                "before_not_observed_present_node_ids",
                "anomalous_transition_node_ids",
                "unresolved_node_ids",
            ))
        )
        return int(has_findings)
    return int(_phase_has_findings(result, strict_receipt_binding=strict_receipt_binding))


def reconcile_reports(
    receipt: Path | str,
    receipt_sha256: str,
    reports: Sequence[tuple[int, Path | str]],
    *,
    strict_receipt_binding: bool = False,
) -> dict:
    receipt_doc, receipt_nodes, digest = _load_verified_receipt(receipt, receipt_sha256)
    pairs = _normalize_node_pairs(
        reports,
        max_items=MAX_REPORTS_PER_SET,
        empty_reason="missing_reports",
        limit_reason="report_count_limit",
    )
    entries = _load_report_entries(pairs, [MAX_TOTAL_REPORT_BYTES])
    phase, _ = _reconcile_phase(
        receipt=receipt_doc,
        receipt_nodes=receipt_nodes,
        receipt_sha256=digest,
        entries=entries,
        is_live=False,
    )
    has_findings = _phase_has_findings(phase, strict_receipt_binding=strict_receipt_binding)
    unverified_binding = bool(phase["summary"]["unverified_receipt_binding_node_ids"])
    return {
        "format": FORMAT_VERSION,
        "mode": "single_reports",
        "reconciled": True,
        "reconciliation_status": _status_label(has_findings, unverified_binding),
        "strict_receipt_binding": strict_receipt_binding,
        "cleanup_authorized": False,
        "restore_verified": False,
        "receipt": _receipt_summary(receipt_doc, receipt_nodes, digest),
        "limits": _limits_summary(),
        "summary": phase["summary"],
        "usage_summary": phase["usage_summary"],
        "evidence_boundaries": phase["evidence_boundaries"],
        "nodes": phase["nodes"],
        "unexpected_nodes": phase["unexpected_nodes"],
        "limitations": list(LIMITATIONS),
    }


def reconcile_before_after(
    receipt: Path | str,
    receipt_sha256: str,
    before_reports: Sequence[tuple[int, Path | str]],
    after_reports: Sequence[tuple[int, Path | str]],
    *,
    strict_receipt_binding: bool = False,
) -> dict:
    receipt_doc, receipt_nodes, digest = _load_verified_receipt(receipt, receipt_sha256)
    before_pairs = _normalize_node_pairs(
        before_reports,
        max_items=MAX_REPORTS_PER_SET,
        empty_reason="missing_before_reports",
        limit_reason="report_count_limit",
    )
    after_pairs = _normalize_node_pairs(
        after_reports,
        max_items=MAX_REPORTS_PER_SET,
        empty_reason="missing_after_reports",
        limit_reason="report_count_limit",
    )
    budget = [MAX_TOTAL_REPORT_BYTES]
    before_entries = _load_report_entries(before_pairs, budget)
    after_entries = _load_report_entries(after_pairs, budget)

    before_phase, before_cand = _reconcile_phase(
        receipt=receipt_doc,
        receipt_nodes=receipt_nodes,
        receipt_sha256=digest,
        entries=before_entries,
        is_live=False,
    )
    after_phase, after_cand = _reconcile_phase(
        receipt=receipt_doc,
        receipt_nodes=receipt_nodes,
        receipt_sha256=digest,
        entries=after_entries,
        is_live=False,
    )
    expected_ids = [n["node_id"] for n in receipt_nodes]
    comp_summary, comp_nodes = _compare_before_after(
        expected_ids, before_phase, after_phase, before_cand, after_cand,
    )
    boundaries = sorted(set(before_phase["evidence_boundaries"]) | set(after_phase["evidence_boundaries"]))
    result = {
        "format": FORMAT_VERSION,
        "mode": "before_after_reports",
        "reconciled": True,
        "reconciliation_status": "clean_verified_receipt",
        "strict_receipt_binding": strict_receipt_binding,
        "cleanup_authorized": False,
        "restore_verified": False,
        "receipt": _receipt_summary(receipt_doc, receipt_nodes, digest),
        "limits": _limits_summary(),
        "evidence_boundaries": boundaries,
        "before": before_phase,
        "after": after_phase,
        "comparison_summary": comp_summary,
        "comparison_nodes": comp_nodes,
        "limitations": list(LIMITATIONS),
    }
    has_findings = bool(exit_code(result, strict_receipt_binding=strict_receipt_binding))
    unverified_binding = bool(
        before_phase["summary"]["unverified_receipt_binding_node_ids"]
        or after_phase["summary"]["unverified_receipt_binding_node_ids"]
    )
    result["reconciliation_status"] = _status_label(has_findings, unverified_binding)
    return result


def reconcile_live_roots(
    receipt: Path | str,
    receipt_sha256: str,
    node_roots: Sequence[tuple[int, Path | str]],
    *,
    max_entries: int = inv.MAX_ENTRIES,
    max_depth: int = inv.MAX_DEPTH,
    strict_receipt_binding: bool = False,
) -> dict:
    if not (_is_uint(max_entries, 1) and max_entries <= inv.MAX_ENTRIES
            and _is_uint(max_depth, 1) and max_depth <= inv.MAX_DEPTH):
        raise InputError("invalid_scan_limits")
    receipt_doc, receipt_nodes, digest = _load_verified_receipt(receipt, receipt_sha256)
    pairs = _normalize_node_pairs(
        node_roots,
        max_items=MAX_NODE_ROOTS,
        empty_reason="missing_node_roots",
        limit_reason="node_root_count_limit",
    )
    expected_set = {n["node_id"] for n in receipt_nodes}
    entries: list[dict] = []
    for node_id, root_path in pairs:
        if root_path.name != "backups-v2":
            raise InputError("invalid_or_unreadable_node_root")
        try:
            with inv._local_directory(root_path) as fd:
                st = os.fstat(fd)
                source_key = (st.st_dev, st.st_ino)
        except (OSError, *INVALID_DOCUMENT):
            raise InputError("invalid_or_unreadable_node_root") from None
        try:
            if node_id in expected_set:
                raw_report = inv.inventory(
                    root_path,
                    node_id,
                    receipt=receipt,
                    receipt_sha256=digest,
                    max_entries=max_entries,
                    max_depth=max_depth,
                )
            else:
                # Unexpected nodes are not in the receipt; scan without receipt to expose any residuals.
                raw_report = inv.inventory(
                    root_path,
                    node_id,
                    max_entries=max_entries,
                    max_depth=max_depth,
                )
        except inv.ReceiptError:
            raise
        except (OSError, *INVALID_DOCUMENT):
            raise InputError("invalid_or_unreadable_node_root") from None
        try:
            clean, accounting_conflicts = _validate_report_doc(raw_report)
        except INVALID_DOCUMENT:
            raise InputError("invalid_report_schema") from None
        entries.append({
            "claimed_node_id": node_id,
            "report": clean,
            "accounting_conflicts": accounting_conflicts,
            "report_sha256": None,
            "source_key": source_key,
        })

    phase, _ = _reconcile_phase(
        receipt=receipt_doc,
        receipt_nodes=receipt_nodes,
        receipt_sha256=digest,
        entries=entries,
        is_live=True,
    )
    has_findings = _phase_has_findings(phase, strict_receipt_binding=strict_receipt_binding)
    unverified_binding = bool(phase["summary"]["unverified_receipt_binding_node_ids"])
    return {
        "format": FORMAT_VERSION,
        "mode": "live_roots",
        "reconciled": True,
        "reconciliation_status": _status_label(has_findings, unverified_binding),
        "strict_receipt_binding": strict_receipt_binding,
        "cleanup_authorized": False,
        "restore_verified": False,
        "receipt": _receipt_summary(receipt_doc, receipt_nodes, digest),
        "limits": _limits_summary(max_entries=max_entries, max_depth=max_depth),
        "summary": phase["summary"],
        "usage_summary": phase["usage_summary"],
        "evidence_boundaries": phase["evidence_boundaries"],
        "nodes": phase["nodes"],
        "unexpected_nodes": phase["unexpected_nodes"],
        "limitations": list(LIMITATIONS),
    }


class _Parser(argparse.ArgumentParser):
    def error(self, message: str) -> None:
        # Never echo raw CLI values or paths in diagnostics.
        self.exit(2, "Invalid cluster inventory arguments. See --help.\n")


def main(argv: Sequence[str] | None = None) -> int:
    parser = _Parser(
        prog="cluster_inventory.py",
        allow_abbrev=False,
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("--receipt", required=True, help="Local V2 cut receipt file")
    parser.add_argument("--receipt-sha256", required=True, help="Independently recorded SHA-256 digest of the receipt")
    parser.add_argument(
        "--before-report",
        action="append",
        default=[],
        metavar="NODE_ID=PATH",
        help="Pre-cleanup snapshot_inventory.py JSON report for a node (repeatable; pair with --after-report)",
    )
    parser.add_argument(
        "--after-report",
        action="append",
        default=[],
        metavar="NODE_ID=PATH",
        help="Post-cleanup snapshot_inventory.py JSON report for a node (repeatable; pair with --before-report)",
    )
    parser.add_argument(
        "--report",
        action="append",
        default=[],
        metavar="NODE_ID=PATH",
        help="Single-pass snapshot_inventory.py JSON report for a node (repeatable)",
    )
    parser.add_argument(
        "--node-root",
        action="append",
        default=[],
        metavar="NODE_ID=PATH",
        help="Local backups-v2 directory to scan read-only via snapshot_inventory.inventory() (repeatable)",
    )
    parser.add_argument("--max-entries", type=int, default=inv.MAX_ENTRIES)
    parser.add_argument("--max-depth", type=int, default=inv.MAX_DEPTH)
    parser.add_argument(
        "--strict-receipt-binding",
        action="store_true",
        help="Exit 1 when any report lacks full receipt_sha256/attempt/cut_point binding",
    )
    args = parser.parse_args(argv)

    has_before = bool(args.before_report)
    has_after = bool(args.after_report)
    has_single = bool(args.report)
    has_live = bool(args.node_root)
    modes_selected = sum((has_before or has_after, has_single, has_live))

    try:
        if modes_selected == 0:
            raise InputError("missing_input_mode")
        if modes_selected > 1:
            raise InputError("conflicting_input_modes")
        if (has_before or has_after) and not (has_before and has_after):
            raise InputError("before_and_after_reports_required_together")
        if not has_live and (args.max_entries != inv.MAX_ENTRIES or args.max_depth != inv.MAX_DEPTH):
            raise InputError("scan_limits_only_valid_for_live_roots")

        if has_before:
            before_pairs = [_parse_node_spec(spec) for spec in args.before_report]
            after_pairs = [_parse_node_spec(spec) for spec in args.after_report]
            result = reconcile_before_after(
                args.receipt,
                args.receipt_sha256,
                before_pairs,
                after_pairs,
                strict_receipt_binding=args.strict_receipt_binding,
            )
        elif has_single:
            report_pairs = [_parse_node_spec(spec) for spec in args.report]
            result = reconcile_reports(
                args.receipt,
                args.receipt_sha256,
                report_pairs,
                strict_receipt_binding=args.strict_receipt_binding,
            )
        else:
            root_pairs = [_parse_node_spec(spec) for spec in args.node_root]
            result = reconcile_live_roots(
                args.receipt,
                args.receipt_sha256,
                root_pairs,
                max_entries=args.max_entries,
                max_depth=args.max_depth,
                strict_receipt_binding=args.strict_receipt_binding,
            )
    except inv.ReceiptError as error:
        print(json.dumps({"reconciled": False, "issues": [error.reason]}, sort_keys=True))
        return 2
    except InputError as error:
        print(json.dumps({"reconciled": False, "issues": [error.reason]}, sort_keys=True))
        return 2
    except (OSError, *INVALID_DOCUMENT):
        print(json.dumps({"reconciled": False, "issues": ["invalid_or_unreadable_input"]}, sort_keys=True))
        return 2

    print(json.dumps(result, sort_keys=True, indent=2))
    return exit_code(result, strict_receipt_binding=args.strict_receipt_binding)


if __name__ == "__main__":
    sys.exit(main())

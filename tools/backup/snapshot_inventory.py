#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Read-only inventory of one node's local backups-v2 directory.

Run once per node before and after cleanup, e.g.
  python3 -B tools/backup/snapshot_inventory.py --node 2 --root /data/cluster/backups-v2
Add --receipt /evidence/cut.json --receipt-sha256 "$R" to reconcile a cut.
Add --include-receipt-binding alongside the receipt pair to record verified
receipt_sha256, attempt_sha256, and cut_point_sha256 digests for strict offline
cluster reconciliation (never node attestation or payload verification).

Use local paths without symlinks. The receipt pair is optional. Only its selected
node and cut are checked. Never follow snapshot_dir or open payload contents.
Compare cut_id_sha256 across reports without printing names from the filesystem.
"complete" means publication metadata and payload names/sizes agree, not that
a backup has been verified. "missing" describes this root only. No result
authorizes cleanup. Exit 0 for a full scan, 1 for partial/conflicting evidence,
2 for invalid inputs. A scan without a receipt cannot prove ownership.
"""

from __future__ import annotations

import argparse
from contextlib import ExitStack, contextmanager
import json
import os
from pathlib import Path
import stat
import sys
from typing import NamedTuple

if __name__ == "__main__":
    sys.dont_write_bytecode = True
sys.path.insert(0, str(Path(__file__).resolve().parent))
import online  # noqa: E402
import offline  # noqa: E402


MAX_ENTRIES = 100_000
MAX_DEPTH = 32
MAX_SNAPSHOTS = 1024
MAX_RECEIPT_BYTES = 1024 * 1024
MAX_OWNER_BYTES = 8192
MAX_METADATA_BYTES = min(32 * 1024 * 1024, online.MAX_JSON_DOC_BYTES)
INVALID_DOCUMENT = (offline.BackupError, ValueError, TypeError, RecursionError, OverflowError)


class ReceiptError(Exception):
    """Only constant reason codes from this module may be shown to the operator."""

    def __init__(self, reason):
        super().__init__(reason)
        self.reason = reason


def _cut(value):
    return isinstance(value, str) and online.CUT_ID_RE.fullmatch(value) and ".." not in value


def _trash_identity(name):
    # remove_owned_v2_dir appends the attempt and random_hex_128 to a possibly hyphenated ID.
    parts = name.rsplit("-", 2)
    if (len(parts) == 3 and _cut(parts[0]) and online.HEX_TOKEN_RE.fullmatch(parts[1])
            and len(parts[2]) == 32 and online.HEX_TOKEN_RE.fullmatch(parts[2])):
        return parts[0], parts[1]
    return None


def _uint(value, minimum=1):
    return online.is_strict_int(value) and minimum <= value < 2**64


@contextmanager
def _local_directory(path):
    # O_NOFOLLOW on a whole pathname protects only the last component.
    offline.require(path.anchor in ("", "/") and ".." not in path.parts
                    and ":" not in str(path) and len(path.parts) <= 64, "invalid local path")
    with ExitStack() as stack:
        fd = stack.enter_context(offline.directory(None, path.anchor or "."))
        for component in (path.parts[1:] if path.anchor else path.parts):
            fd = stack.enter_context(offline.directory(fd, component))
        yield fd


def _stat(fd, name):
    return os.stat(name, dir_fd=fd, follow_symlinks=False)


def _fingerprint(info):
    return offline.fingerprint(info), info.st_mode, info.st_nlink, getattr(info, "st_blocks", None)


def _read(fd, name, info, limit):
    offline.require(stat.S_ISREG(info.st_mode) and 0 < info.st_size <= limit, "metadata bounds")
    raw = online.read_regular_bytes(fd, name, max_bytes=info.st_size)
    if len(raw) != info.st_size or _fingerprint(_stat(fd, name)) != _fingerprint(info):
        raise OSError("metadata changed during scan")
    return raw


def _receipt(path, digest, node, *, include_receipt_binding=False):
    if path is None and digest is None:
        if include_receipt_binding:
            raise ReceiptError("receipt_binding_requires_receipt")
        return None, None, None
    if path is None or digest is None:
        raise ReceiptError("receipt_and_digest_required_together")
    online.require_hex64(digest, "receipt digest")
    offline.require(path.name not in ("", "..") and ":" not in path.name, "missing receipt")
    with _local_directory(path.parent) as fd:
        info = _stat(fd, path.name)
        if info.st_size > MAX_RECEIPT_BYTES:
            raise ReceiptError("receipt_size_limit")
        raw = _read(fd, path.name, info, MAX_RECEIPT_BYTES)
    verified_digest = online.sha256_bytes(raw)
    if verified_digest != digest:
        raise ReceiptError("receipt_digest_mismatch")
    receipt = online.parse_json_strict(raw, "receipt")
    nodes = online.validate_v2_receipt(receipt)
    offline.require(_cut(receipt["cut_id"]) and _uint(receipt["leader_node_id"])
                    and all(_uint(n["owner"]["node_id"]) for n in nodes), "invalid receipt")
    selected = next((n for n in nodes if n["node_id"] == node), None)
    if selected is None:
        raise ReceiptError("node_missing_from_receipt")
    binding = None
    if include_receipt_binding:
        offline.require(
            selected["node_id"] == node
            and selected["cut_point_sha256"] == receipt["cut_point_sha256"],
            "invalid receipt",
        )
        binding = {
            "receipt_sha256": verified_digest,
            "attempt_sha256": online.sha256_bytes(receipt["attempt"].encode("ascii")),
            "cut_point_sha256": selected["cut_point_sha256"],
        }
    return receipt, selected, binding


def _owner(raw):
    owner = online.parse_json_strict(raw, "owner")
    offline.require(isinstance(owner, dict)
                    and owner.keys() == {"format", "cut_id", "node_id", "attempt", "nonce",
                                         "coordinator_node_id", "created_at_ms"}
                    and owner["format"] == online.OWNER_FORMAT_V2 and _cut(owner["cut_id"])
                    and _uint(owner["node_id"]) and _uint(owner["coordinator_node_id"])
                    and _uint(owner["created_at_ms"], 0), "invalid owner")
    online.require_hex_token(owner["attempt"], "attempt")
    online.require_hex_token(owner["nonce"], "owner token")
    return owner


class Entry(NamedTuple):
    info: os.stat_result
    children: dict[str, Entry] | None


def _files(tree, prefix=""):
    for name, entry in tree.items():
        if entry.children is None:
            yield prefix + name, entry.info
        else:
            yield from _files(entry.children, prefix + name + "/")


def _usage(tree, issues):
    """Deduplicate separately in each scope. An inode can occur in both areas."""
    inodes = {}
    links = {}
    logical = 0
    consistent = True
    for _, info in _files(tree):
        logical += info.st_size
        key = info.st_dev, info.st_ino
        first = inodes.setdefault(key, info)
        links[key] = links.get(key, 0) + 1
        if (info.st_ino <= 0 or links[key] > info.st_nlink
                or _fingerprint(first) != _fingerprint(info)):
            issues.add("inconsistent_inode")
            consistent = False
    all_seen = other_links = 0
    for key, info in inodes.items():
        blocks = getattr(info, "st_blocks", None)
        if not consistent or blocks is None or blocks < 0:
            all_seen = other_links = None
            break
        if links[key] == info.st_nlink:
            all_seen += blocks * 512
        else:
            other_links += blocks * 512
    return {
        "files": sum(links.values()),
        "logical_bytes": logical,
        "unique_inodes": len(inodes) if consistent else None,
        "unique_logical_bytes": sum(x.st_size for x in inodes.values()) if consistent else None,
        "hard_linked_inodes": sum(x.st_nlink > 1 for x in inodes.values()) if consistent else None,
        "allocated_bytes": None if all_seen is None else all_seen + other_links,
        "all_links_observed_allocated_bytes": all_seen,
        "other_links_allocated_bytes": other_links,
        "reclaimable_bytes": None,
    }


def _recheck(fd, tree):
    """Re-stat only observed entries, including files visited early in the scan."""
    for name, entry in tree.items():
        if entry.children is not None:
            with offline.directory(fd, name) as child:
                if _fingerprint(os.fstat(child)) != _fingerprint(entry.info):
                    raise OSError("directory changed")
                _recheck(child, entry.children)
        if _fingerprint(_stat(fd, name)) != _fingerprint(entry.info):
            raise OSError("entry changed")


class Scan:
    def __init__(self, node, receipt, selected, max_entries, max_depth, *, receipt_binding=None):
        if receipt_binding is not None:
            if receipt is None or selected is None:
                raise ReceiptError("receipt_binding_requires_receipt")
            offline.require(
                isinstance(receipt, dict)
                and isinstance(selected, dict)
                and isinstance(receipt_binding, dict)
                and receipt_binding.keys() == {"receipt_sha256", "attempt_sha256", "cut_point_sha256"}
                and selected.get("node_id") == node
                and selected.get("cut_point_sha256") == receipt.get("cut_point_sha256"),
                "invalid receipt binding",
            )
            attempt = online.require_hex_token(receipt.get("attempt"), "receipt attempt")
            online.require_hex64(receipt_binding["receipt_sha256"], "receipt_sha256")
            online.require_hex64(receipt_binding["attempt_sha256"], "attempt_sha256")
            online.require_hex64(receipt_binding["cut_point_sha256"], "cut_point_sha256")
            offline.require(
                receipt_binding["attempt_sha256"] == online.sha256_bytes(attempt.encode("ascii"))
                and receipt_binding["cut_point_sha256"] == selected["cut_point_sha256"],
                "invalid receipt binding",
            )
        self.node = node
        self.receipt = receipt
        self.selected = selected
        self.receipt_binding = dict(receipt_binding) if receipt_binding is not None else None
        self.max_entries = self.left = max_entries
        self.max_depth = max_depth
        self.metadata_left = MAX_METADATA_BYTES
        self.issues = set()
        self.active = []
        self.trash = []

    def _metadata(self, fd, tree, name):
        info = tree[name].info
        limit = self.metadata_left
        if name == "owner.json":
            limit = min(limit, MAX_OWNER_BYTES)
        if info.st_size > limit:
            self.issues.add("metadata_limit")
            raise offline.BackupError("metadata limit")
        self.metadata_left -= info.st_size
        try:
            return _read(fd, name, info, limit)
        except (OSError, offline.BackupError):
            self.issues.add("metadata_unreadable_or_changed")
            raise offline.BackupError("metadata unavailable") from None

    def _snapshot(self, fd, name, tree, trash):
        cut, attempt = _trash_identity(name) if trash else (name, None)
        r = self.receipt
        candidate = r is not None and cut == r["cut_id"] and (not trash or attempt == r["attempt"])
        row = {
            "cut_id_sha256": online.sha256_bytes(cut.encode("ascii")),
            "receipt_candidate": candidate,
            "ownership": "unknown",
            "state": "unknown",
            "complete_marker": "unverified" if "complete.json" in tree else "absent",
            "usage": _usage(tree, self.issues),
        }
        (self.trash if trash else self.active).append(row)
        if "owner.json" not in tree:
            row["reason"] = "missing_owner"
            return
        try:
            owner = _owner(self._metadata(fd, tree, "owner.json"))
        except INVALID_DOCUMENT:
            row["reason"] = "invalid_owner"
            return
        # A matching owner under a different name is conflicting evidence, not absence.
        if r and owner["cut_id"] == r["cut_id"] and owner["attempt"] == r["attempt"]:
            row["receipt_candidate"] = True
        if (owner["node_id"] != self.node or owner["cut_id"] != cut
                or (trash and owner["attempt"] != attempt)
                or (candidate and (owner["attempt"] != r["attempt"]
                                   or owner["nonce"] != self.selected["owner"]["nonce"]
                                   or owner["coordinator_node_id"] != r["leader_node_id"]))):
            row.update(ownership="conflict", reason="owner_mismatch")
            return
        row["ownership"] = "matched" if candidate else "unverified"
        if not candidate:
            row["reason"] = "no_matching_receipt"
            if not trash and "complete.json" not in tree:
                row["state"] = "incomplete"
            return
        # Cleanup can already have removed any subset of the payload and markers.
        if trash:
            row["state"] = "trashed"
        if "complete.json" not in tree:
            row["reason"] = "missing_complete_marker"
            if not trash:
                row["state"] = "incomplete"
            return
        try:
            raw = self._metadata(fd, tree, "complete.json")
            doc = online.validate_node_complete_manifest(raw, r, self.selected)
            offline.require(all(online.is_strict_int(doc[k]) for k in
                                ("node_id", "generation", "total_files", "total_bytes")),
                            "non-integer manifest fields")
        except INVALID_DOCUMENT:
            row.update(complete_marker="conflict", reason="invalid_complete_marker")
            return
        row["complete_marker"] = "matched"
        expected = {f["path"]: f["bytes"] for f in doc["files"]}
        payload = tree.get("payload")
        actual = {path: info.st_size for path, info in _files(payload.children or {})} if payload else {}
        if actual != expected:
            row["reason"] = "payload_names_or_sizes_mismatch"
        elif not trash:
            row["state"] = "complete"

    def _walk(self, fd, kind, depth=0):
        tree = {}
        try:
            with os.scandir(fd) as entries:
                for item in entries:
                    if not self.left:
                        self.issues.add("entry_limit")
                        break
                    self.left -= 1
                    name = item.name
                    try:
                        info = _stat(fd, name)
                        if info.st_dev != self.device:
                            self.issues.add("cross_device")
                        elif stat.S_ISREG(info.st_mode):
                            if kind in ("root", "trash") or (kind == "snapshot" and name not in
                                    ("owner.json", "complete.json", "complete.json.tmp")):
                                self.issues.add("unexpected_file")
                            tree[name] = Entry(info, None)
                        elif not stat.S_ISDIR(info.st_mode):
                            self.issues.add("symlink_or_special_file")
                        else:
                            children = self._descend(fd, name, info, kind, depth)
                            if children is not None:
                                tree[name] = Entry(info, children)
                    except OSError:
                        self.issues.add("entry_unreadable_or_changed")
        except OSError:
            self.issues.add("directory_unreadable")
        return tree

    def _descend(self, fd, name, info, kind, depth):
        if kind == "root" and name == ".trash":
            child_kind = "trash"
        elif (kind == "root" and _cut(name)) or (kind == "trash" and _trash_identity(name)):
            if len(self.active) + len(self.trash) >= MAX_SNAPSHOTS:
                self.issues.add("snapshot_limit")
                return None
            child_kind = "snapshot"
        elif kind == "payload" or (kind == "snapshot" and name == "payload"):
            child_kind = "payload"
        else:
            self.issues.add("unexpected_directory")
            return None
        if depth >= self.max_depth:
            self.issues.add("depth_limit")
            return None
        with offline.directory(fd, name) as child:
            if _fingerprint(os.fstat(child)) != _fingerprint(info):
                raise OSError("directory changed")
            children = self._walk(child, child_kind, depth + 1)
            if child_kind == "snapshot":
                self._snapshot(child, name, children, kind == "trash")
            return children

    def report(self, root):
        with _local_directory(root) as fd:
            before = os.fstat(fd)
            self.device = before.st_dev
            tree = self._walk(fd, "root")
            try:
                _recheck(fd, tree)
                with _local_directory(root) as reopened:
                    if _fingerprint(os.fstat(reopened)) != _fingerprint(before):
                        self.issues.add("root_changed")
            except OSError:
                self.issues.add("changed_or_unreadable_on_recheck")

        total = _usage(tree, self.issues)
        trash = tree.pop(".trash", None)
        trashed = _usage(trash.children if trash and trash.children is not None else {}, self.issues)
        active = _usage(tree, self.issues)
        for area in (self.active, self.trash):
            area.sort(key=lambda row: (row["cut_id_sha256"], row["receipt_candidate"]))
        rows = self.active + self.trash
        candidates = [row for row in rows if row["receipt_candidate"]]
        if len(candidates) > 1:
            for row in candidates:
                row.update(state="unknown", reason="multiple_receipt_candidates")
        if self.issues:
            for row in rows:
                row.update(state="unknown", ownership="unknown")
                row.setdefault("reason", "scan_incomplete")
        target = None
        if self.receipt is not None:
            target_state = candidates[0]["state"] if candidates else "missing"
            if not candidates and any(row["ownership"] == "conflict" for row in rows):
                target_state = "unknown"
            target = {
                "cut_id_sha256": online.sha256_bytes(self.receipt["cut_id"].encode("ascii")),
                "state": "unknown" if self.issues else target_state,
            }
            if self.receipt_binding is not None:
                target.update(self.receipt_binding)
        limitations = [
            "Point-in-time observations are not atomic. Missing does not prove cleanup.",
            "On partial scans, usage covers only observed entries and may be stale.",
            "Payload hashes and restore readiness are not checked.",
            "Regular files only, including metadata. Logical bytes count each name.",
            "Allocated bytes use st_blocks * 512 once per inode per scope, or null if unavailable.",
            "Scopes can share inodes. Other links may be outside the scope or unobserved.",
            "Open files, clones, deduplication and filesystem snapshots prevent predicting freed space.",
        ]
        if self.receipt_binding is not None:
            limitations.append(
                "Receipt binding digests identify the verified receipt only, not node attestation or payload verification."
            )
        return {
            "node_id": self.node,
            "scan_complete": not self.issues,
            "issues": sorted(self.issues),
            "limits": {
                "entries": self.max_entries, "depth": self.max_depth, "snapshots": MAX_SNAPSHOTS,
                "receipt_bytes": MAX_RECEIPT_BYTES, "owner_bytes": MAX_OWNER_BYTES,
                "total_marker_bytes": MAX_METADATA_BYTES,
            },
            "receipt_snapshot": target,
            "active": {"snapshots": self.active, "usage": active},
            "trash": {"snapshots": self.trash, "usage": trashed},
            "usage": total,
            "limitations": limitations,
        }


def inventory(root, node, *, receipt=None, receipt_sha256=None,
              include_receipt_binding=False,
              max_entries=MAX_ENTRIES, max_depth=MAX_DEPTH):
    root = Path(root)
    offline.require(root.name == "backups-v2" and _uint(node)
                    and type(include_receipt_binding) is bool
                    and _uint(max_entries) and max_entries <= MAX_ENTRIES
                    and _uint(max_depth) and max_depth <= MAX_DEPTH, "invalid scan parameters")
    try:
        document, selected, binding = _receipt(
            Path(receipt) if receipt is not None else None,
            receipt_sha256,
            node,
            include_receipt_binding=include_receipt_binding,
        )
    except (OSError, *INVALID_DOCUMENT):
        raise ReceiptError("invalid_or_unreadable_receipt") from None
    return Scan(node, document, selected, max_entries, max_depth,
                receipt_binding=binding).report(root)


class _Parser(argparse.ArgumentParser):
    def error(self, message):
        # argparse's default diagnostics echo raw values, including unknown arguments.
        self.exit(2, "Invalid inventory arguments. See --help.\n")


def main(argv=None):
    parser = _Parser(prog="snapshot_inventory.py", allow_abbrev=False,
                     description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--root", required=True, help="Existing local backups-v2 directory")
    parser.add_argument("--node", required=True, type=int, help="Local storage node ID")
    parser.add_argument("--receipt", help="Local V2 cut receipt")
    parser.add_argument("--receipt-sha256", help="Independently recorded digest of the receipt")
    parser.add_argument(
        "--include-receipt-binding",
        action="store_true",
        help="Include verified receipt_sha256, attempt_sha256, and cut_point_sha256 in receipt_snapshot (requires --receipt and --receipt-sha256)",
    )
    parser.add_argument("--max-entries", type=int, default=MAX_ENTRIES)
    parser.add_argument("--max-depth", type=int, default=MAX_DEPTH)
    args = parser.parse_args(argv)
    try:
        result = inventory(**vars(args))
    except ReceiptError as error:
        print(json.dumps({"scan_complete": False, "issues": [error.reason]}))
        return 2
    except (OSError, *INVALID_DOCUMENT):
        print(json.dumps({"scan_complete": False, "issues": ["invalid_or_unreadable_root_node_or_limits"]}))
        return 2
    print(json.dumps(result, sort_keys=True, indent=2))
    target = result["receipt_snapshot"]
    conflict = any(row["ownership"] == "conflict" or row["complete_marker"] == "conflict"
                   for area in ("active", "trash") for row in result[area]["snapshots"])
    return int(conflict or not result["scan_complete"] or (target is not None and target["state"] == "unknown"))


if __name__ == "__main__":
    sys.exit(main())

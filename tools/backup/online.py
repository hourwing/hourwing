#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Online consistent cluster backup, verification, and restore for live Hourwing clusters.

Coordinates a bounded two-phase consistent cut (`POST /api/v1/cluster/backup/cut`), verifies
cross-replica RF=2 sequence alignment, validates every node's Raft state and tablet MANIFEST /
V2 catalog packs, packages an owner-only SHA-256 verified bundle (`hourwing-online-v1`), and
cleans up temporary per-node hard-link snapshots.
"""

from __future__ import annotations

import argparse
import errno
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import sys
import urllib.error
import urllib.request

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import offline  # noqa: E402

FORMAT_VERSION = "hourwing-online-v1"
CUT_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")


def load_bearer_token(path: Path | None) -> str | None:
    if path is None:
        return None
    raw = path.read_text(encoding="utf-8").rstrip("\r\n")
    offline.require(
        bool(raw) and all(33 <= ord(c) <= 126 for c in raw),
        "invalid bearer token file",
    )
    return raw


def post_json(url: str, endpoint: str, payload: dict | None, token: str | None) -> dict:
    target = url.rstrip("/") + endpoint
    body = json.dumps(payload).encode("utf-8") if payload is not None else b""
    headers = {"Accept": "application/json"}
    if body:
        headers["Content-Type"] = "application/json"
    if token:
        headers["Authorization"] = f"Bearer {token}"
    req = urllib.request.Request(target, data=body, headers=headers, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            raw = resp.read(16 * 1024 * 1024)
    except urllib.error.HTTPError as err:
        detail = err.read(2048).decode("utf-8", errors="replace").strip()
        raise offline.BackupError(
            f"HTTP {err.code} from {endpoint}: {detail or err.reason}"
        ) from None
    except urllib.error.URLError as err:
        raise offline.BackupError(f"cannot reach {endpoint}: {err.reason}") from None
    doc = json.loads(raw.decode("utf-8"))
    offline.require(
        isinstance(doc, dict) and doc.get("status") == "success" and isinstance(doc.get("data"), dict),
        f"unexpected response from {endpoint}",
    )
    return doc["data"]


def validate_cut_receipt(receipt: dict) -> list[dict]:
    cut_id = receipt.get("cut_id")
    offline.require(
        isinstance(cut_id, str) and bool(CUT_ID_RE.fullmatch(cut_id)),
        "invalid cut_id in backup receipt",
    )
    nodes = receipt.get("nodes")
    offline.require(
        isinstance(nodes, list) and len(nodes) >= 1,
        "backup cut receipt contains no storage nodes",
    )
    primaries: dict[int, tuple[int, int]] = {}
    secondaries: dict[int, tuple[int, int]] = {}
    seen_nodes: set[int] = set()
    for node in nodes:
        nid = node.get("node_id")
        offline.require(
            type(nid) is int and nid >= 1 and nid not in seen_nodes,
            "duplicate or invalid node_id in backup receipt",
        )
        seen_nodes.add(nid)
        tablets = node.get("tablets")
        offline.require(isinstance(tablets, list), "missing tablet table in backup receipt")
        for t in tablets:
            tid = t.get("tablet_id")
            epoch = t.get("epoch")
            role = t.get("role")
            durable = t.get("durable_seq")
            committed = t.get("committed_seq")
            offline.require(
                all(type(v) is int and v >= 0 for v in (tid, epoch, durable, committed)),
                "invalid tablet sequence metadata in backup receipt",
            )
            if role in ("primary", "secondary"):
                offline.require(
                    durable == committed,
                    f"inconsistent tablet {tid} on node {nid}: durable_seq ({durable}) != committed_seq ({committed})",
                )
            if role == "primary":
                offline.require(tid not in primaries, f"duplicate primary for tablet {tid}")
                primaries[tid] = (epoch, committed)
            elif role == "secondary":
                offline.require(tid not in secondaries, f"duplicate secondary for tablet {tid}")
                secondaries[tid] = (epoch, committed)
    for tid, (p_epoch, p_seq) in primaries.items():
        if tid in secondaries:
            s_epoch, s_seq = secondaries[tid]
            offline.require(
                p_epoch == s_epoch and p_seq == s_seq,
                f"RF=2 cut skew on tablet {tid}: primary=({p_epoch},{p_seq}) secondary=({s_epoch},{s_seq})",
            )
    return sorted(nodes, key=lambda item: item["node_id"])


def check_online_node_dir(node_fd: int, node_id: int) -> None:
    offline.require(
        offline.small_file(node_fd, "tablet-enrolled") == b"hourwing-tablet-v1\n",
        f"invalid tablet-enrolled marker on node-{node_id}",
    )
    disk = offline.metadata(node_fd, "tablet-identity.json")
    offline.require(
        type(disk.get("format")) is int
        and disk["format"] == 1
        and type(disk.get("node")) is int
        and disk["node"] == node_id,
        f"invalid tablet-identity.json on node-{node_id}",
    )
    names = os.listdir(node_fd)
    offline.require("tablet-genesis-pending" not in names, offline.BOOTSTRAP_ERROR)
    with offline.regular(node_fd, "raft-state.json") as raft:
        offline.check_raft(raft)
    with offline.directory(node_fd, f"node-{node_id}") as store, \
            offline.regular(store, "MANIFEST") as manifest:
        offline.check_manifest(store, manifest)


def copy_tree_regular(src_fd: int, dst_fd: int, *, require_private: bool = False) -> None:
    for name in sorted(os.listdir(src_fd)):
        info = os.stat(name, dir_fd=src_fd, follow_symlinks=False)
        if stat.S_ISDIR(info.st_mode):
            with offline.directory(src_fd, name, private=require_private) as child_src, \
                    offline.directory(dst_fd, name, create=True) as child_dst:
                copy_tree_regular(child_src, child_dst, require_private=require_private)
        else:
            offline.require(stat.S_ISREG(info.st_mode), "special files and symlinks are unsupported")
            flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
            rfd = os.open(name, flags, dir_fd=src_fd)
            with os.fdopen(rfd, "rb") as reader, \
                    offline.regular(dst_fd, name, create=True) as writer:
                st = os.fstat(rfd)
                offline.require(stat.S_ISREG(st.st_mode), "expected regular file")
                if require_private:
                    offline.check_private(st)
                while chunk := reader.read(1024 * 1024):
                    writer.write(chunk)


def inventory_online(data_fd: int, *, copy_to: int | None = None, write=None, compare=None, private: bool = True):
    digest = hashlib.sha256()
    files = size = 0

    def line(record: dict) -> None:
        raw = (json.dumps(record, sort_keys=True, separators=(",", ":")) + "\n").encode("utf-8")
        if write is not None:
            write.write(raw)
        if compare is not None:
            offline.require(compare.read(len(raw)) == raw, "backup manifest or payload mismatch")
        digest.update(raw)

    line({"format": FORMAT_VERSION})
    for entry in offline.entries(data_fd, copy_to, private=private):
        line(entry)
        if "file" in entry:
            files += 1
            size += entry["size"]
    checksum = digest.hexdigest()
    line({"sha256": checksum})
    if compare is not None:
        offline.require(not compare.read(1), "unexpected trailing manifest data")
    return checksum, files, size


def verify_bundle(bundle_fd: int, expected: str | None = None, copy_to: int | None = None):
    offline.require(
        set(os.listdir(bundle_fd)) == {"manifest.jsonl", "data"},
        "invalid online backup layout",
    )
    with offline.regular(bundle_fd, "manifest.jsonl", private=True) as manifest, \
            offline.directory(bundle_fd, "data", private=True) as data_fd:
        receipt = offline.metadata(data_fd, "cut-receipt.json")
        nodes = validate_cut_receipt(receipt)
        for node in nodes:
            nid = node["node_id"]
            with offline.directory(data_fd, f"node-{nid}", private=True) as node_fd:
                check_online_node_dir(node_fd, nid)
        result = inventory_online(data_fd, compare=manifest, copy_to=copy_to, private=True)
        offline.require(
            expected is None or expected == result[0],
            "backup differs from expected SHA-256",
        )
        return result


def create_online_backup(args: argparse.Namespace) -> tuple[str, str, int, int]:
    token = load_bearer_token(args.bearer_token_file)
    config_path = args.config.resolve(strict=True)
    offline.require(not args.config.is_symlink() and config_path.is_file(), "invalid --config file")
    tls_path = None
    if args.tls_dir is not None:
        offline.require(not args.tls_dir.is_symlink(), "invalid --tls-dir symlink")
        tls_path = args.tls_dir.resolve(strict=True)
        offline.require(tls_path.is_dir(), "invalid --tls-dir directory")

    payload = {"cut_id": args.cut_id} if args.cut_id else None
    receipt = post_json(args.url, "/api/v1/cluster/backup/cut", payload, token)
    cut_id = receipt["cut_id"]
    nodes = validate_cut_receipt(receipt)

    anchor = Path(nodes[0]["snapshot_dir"]).resolve(strict=True)
    with offline.staging(anchor, args.backup) as bundle_fd:
        with offline.directory(bundle_fd, "data", create=True) as data_fd:
            receipt_bytes = (
                json.dumps(receipt, sort_keys=True, indent=2) + "\n"
            ).encode("utf-8")
            with offline.regular(data_fd, "cut-receipt.json", create=True) as out:
                out.write(receipt_bytes)
            with open(config_path, "rb") as cfg_in, \
                    offline.regular(data_fd, "cluster.json", create=True) as cfg_out:
                cfg_out.write(cfg_in.read())
            if tls_path is not None:
                with offline.directory(None, tls_path) as tls_src, \
                        offline.directory(data_fd, "tls", create=True) as tls_dst:
                    copy_tree_regular(tls_src, tls_dst, require_private=False)
            for node in nodes:
                nid = node["node_id"]
                snap_path = Path(node["snapshot_dir"])
                offline.require(
                    snap_path.is_dir() and not snap_path.is_symlink(),
                    f"snapshot_dir for node-{nid} is not reachable locally",
                )
                with offline.directory(None, snap_path, private=True) as src_node, \
                        offline.directory(data_fd, f"node-{nid}", create=True) as dst_node:
                    copy_tree_regular(src_node, dst_node, require_private=False)
                    check_online_node_dir(dst_node, nid)
        with offline.regular(bundle_fd, "manifest.jsonl", create=True) as manifest_out, \
                offline.directory(bundle_fd, "data", private=True) as data_fd:
            checksum, files, total_bytes = inventory_online(
                data_fd, write=manifest_out, private=True
            )
        verify_bundle(bundle_fd, expected=checksum)

    # Secondary verification on the published bundle before triggering any remote snapshot cleanup.
    published_path = args.backup.resolve(strict=True)
    with offline.directory(None, published_path, private=True) as published_fd:
        verify_bundle(published_fd, expected=checksum)

    if not args.keep_node_snapshots:
        try:
            post_json(args.url, "/api/v1/cluster/backup/cleanup", {"cut_id": cut_id}, token)
        except offline.BackupError as cleanup_err:
            # Never revoke the published, verified bundle and never swallow cleanup failures.
            raise offline.BackupError(
                f"bundle published and verified (cut={cut_id} sha256={checksum} path={published_path}), "
                f"but temporary node snapshot cleanup failed: {cleanup_err}; "
                f"retry cleanup manually for cut_id={cut_id} without deleting the bundle"
            ) from None
    return cut_id, checksum, files, total_bytes


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    commands = parser.add_subparsers(dest="command", required=True)

    p_create = commands.add_parser("create", allow_abbrev=False)
    p_create.add_argument("--url", required=True, help="Node or gateway HTTP URL")
    p_create.add_argument("--config", required=True, type=Path, help="Path to cluster.json")
    p_create.add_argument("--tls-dir", type=Path, default=None, help="Optional peer TLS directory")
    p_create.add_argument("--backup", required=True, type=Path, help="New backup bundle directory")
    p_create.add_argument("--cut-id", default=None, help="Optional explicit cut identifier")
    p_create.add_argument("--bearer-token-file", type=Path, default=None)
    p_create.add_argument(
        "--keep-node-snapshots",
        action="store_true",
        help="Keep temporary per-node snapshot directories after bundling",
    )

    p_verify = commands.add_parser("verify", allow_abbrev=False)
    p_verify.add_argument("--backup", required=True, type=Path, help="Backup bundle directory")
    p_verify.add_argument("--sha256", default=None, help="Expected bundle SHA-256 digest")

    p_restore = commands.add_parser("restore", allow_abbrev=False)
    p_restore.add_argument("--backup", required=True, type=Path, help="Backup bundle directory")
    p_restore.add_argument("--out", required=True, type=Path, help="New destination directory")
    p_restore.add_argument("--sha256", default=None, help="Expected bundle SHA-256 digest")

    args = parser.parse_args(argv)
    try:
        if args.command == "create":
            cut_id, digest, files, total_bytes = create_online_backup(args)
            print(f"create OK cut={cut_id} files={files} bytes={total_bytes} sha256={digest}")
            return 0
        offline.require(not args.backup.is_symlink(), "expected a real backup directory")
        backup_path = args.backup.resolve(strict=True)
        with offline.directory(None, backup_path, private=True) as bundle_fd:
            if args.command == "verify":
                digest, files, total_bytes = verify_bundle(bundle_fd, expected=args.sha256)
                print(f"verify OK files={files} bytes={total_bytes} sha256={digest}")
                return 0
            with offline.staging(backup_path, args.out) as target_fd:
                result = verify_bundle(bundle_fd, expected=args.sha256, copy_to=target_fd)
                offline.require(
                    inventory_online(target_fd, private=True) == result,
                    "restored data differs from backup",
                )
            digest, files, total_bytes = result
            print(f"restore OK files={files} bytes={total_bytes} sha256={digest}")
            return 0
    except offline.BackupError as error:
        print(f"online: {error}", file=sys.stderr)
        return 1
    except OSError as error:
        code = errno.errorcode.get(error.errno, "I/O error")
        print(f"online: filesystem error ({code}), check layout, access and space", file=sys.stderr)
        return 1
    except (ValueError, TypeError, AttributeError, KeyError, RecursionError, RuntimeError) as error:
        print(f"online: invalid backup metadata ({error})", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())

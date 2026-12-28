#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Online consistent cluster backup, verification, cleanup, and restore (V2).

Supports multi-host and single-host workflows over the V2 online backup protocol
(`hourwing-online-v2`):
- `cut`: triggers `POST /api/v1/cluster/backup/v2/cut`, polls async Finalize via
  `GET /api/v1/cluster/backup/v2/status?attempt=...`, writes the signed V2 receipt,
  and outputs its independent SHA-256 digest `R`.
- `export-node`: runs locally on each storage host to verify `owner.json`,
  `complete.json` (against `R`), and every payload file's SHA-256 before staging a
  portable export directory.
- `assemble`: combines per-node directories (`--node-dir ID=PATH`), verifies every
  node's `complete.json` and runs read-only `hourwing backup-inspect` on every node
  to cross-check cut point `K`, expected tablets, and actual RF=2 / RF=1 tablet
  watermarks, then publishes an immutable `hourwing-online-v2` bundle with SHA-256 `D`.
- `verify`: refuses legacy `hourwing-online-v1` bundles by default (explicit
  `--legacy-integrity-only` reports file integrity only); for V2, verifies `--sha256 D`,
  every proof/payload digest, and runs `hourwing backup-inspect` across all nodes.
- `cleanup`: verifies both `--receipt-sha256 R` and `--backup` against `--sha256 D`,
  then invokes owner-scoped `POST /api/v1/cluster/backup/v2/cleanup` for receipt nodes `N`.
- `restore-plan`: verifies the full V2 bundle offline and prints a read-only JSON
  plan for all active nodes or one `--node`, optionally checking fresh TLS identities.
- `restore`: verifies `--backup` against `--sha256 D`, merges founding peers'
  `cluster_meta.json` offline with a separate `derived-metadata-manifest.json` (never
  modifying the verified bundle), and atomically publishes either all active nodes or a
  single `--node <id>`.
- `create`: single-host convenience wrapper composing `cut -> assemble -> verify -> cleanup`.

Use --wait-ms 0 with cut or create to skip the server's inline Finalize wait.
A pending attempt is reported on stderr before polling. Only a
completed, validated receipt permits publication. Use --ca-file for a private
HTTPS CA, independently of the cluster fingerprints checked with --tls-dir.
"""

from __future__ import annotations

import argparse
import errno
import fcntl
import hashlib
import http.client
import ipaddress
import json
import os
from pathlib import Path
import re
import shutil
import ssl
import stat
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import offline  # noqa: E402

FORMAT_V1 = "hourwing-online-v1"
FORMAT_V2 = "hourwing-online-v2"
FORMAT_VERSION = FORMAT_V2
NODE_COMPLETE_FORMAT_V2 = "hourwing-online-v2-node-complete"
OWNER_FORMAT_V2 = "hourwing-online-v2-owner"
INSPECT_FORMAT_V2 = "hourwing-backup-inspect-v2"

CUT_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
HEX64_RE = re.compile(r"^[0-9a-f]{64}$")
HEX_TOKEN_RE = re.compile(r"^[0-9a-f]{16,64}$")
MAX_JSON_DOC_BYTES = 128 * 1024 * 1024  # Supports large 4096-tablet complete.json manifests.
MAX_WAIT_MS = 25_000
CUT_WAIT_MS = 5_000
CREATE_WAIT_MS = 10_000
HTTP_TIMEOUT = 30


def is_strict_int(value: object) -> bool:
    return type(value) is int


def require_hex64(value: object, label: str) -> str:
    offline.require(
        isinstance(value, str) and bool(HEX64_RE.fullmatch(value)),
        f"invalid {label}: expected 64 lowercase hex characters",
    )
    return value


def require_hex_token(value: object, label: str) -> str:
    offline.require(
        isinstance(value, str) and bool(HEX_TOKEN_RE.fullmatch(value)),
        f"invalid {label}: expected 16..64 lowercase hex characters",
    )
    return value


def parse_json_strict(raw: bytes, label: str) -> object:
    offline.require(0 < len(raw) <= MAX_JSON_DOC_BYTES, f"{label} size out of bounds")

    def unique_pairs(pairs: list[tuple[str, object]]) -> dict[str, object]:
        out: dict[str, object] = {}
        for k, v in pairs:
            offline.require(k not in out, f"duplicate JSON key '{k}' in {label}")
            out[k] = v
        return out

    try:
        return json.loads(raw.decode("utf-8"), object_pairs_hook=unique_pairs)
    except (UnicodeDecodeError, json.JSONDecodeError) as err:
        raise offline.BackupError(f"invalid JSON in {label}: {err}") from None


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha256_file_fd(parent_fd: int | None, name: str | Path, *, allow_hardlinks: bool = False) -> tuple[int, str]:
    flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
    fd = os.open(name, flags, dir_fd=parent_fd)
    try:
        st = os.fstat(fd)
        offline.require(stat.S_ISREG(st.st_mode), "expected a regular file")
        if not allow_hardlinks:
            offline.require(st.st_nlink == 1, "hard-linked files are unsupported in backup bundles")
        h = hashlib.sha256()
        total = 0
        with os.fdopen(fd, "rb", closefd=False) as reader:
            while chunk := reader.read(256 * 1024):
                h.update(chunk)
                total += len(chunk)
        return total, h.hexdigest()
    finally:
        os.close(fd)


def read_regular_bytes(
    parent_fd: int | None,
    name: str | Path,
    *,
    max_bytes: int = MAX_JSON_DOC_BYTES,
    private: bool = False,
    allow_hardlinks: bool = False,
) -> bytes:
    flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
    fd = os.open(name, flags, dir_fd=parent_fd)
    try:
        st = os.fstat(fd)
        offline.require(stat.S_ISREG(st.st_mode), "expected a regular file")
        if not allow_hardlinks:
            offline.require(st.st_nlink == 1, "hard-linked files are unsupported")
        if private:
            offline.check_private(st)
        offline.require(st.st_size <= max_bytes, "file exceeds maximum allowed size")
        with os.fdopen(fd, "rb", closefd=False) as reader:
            data = reader.read(max_bytes + 1)
        offline.require(len(data) <= max_bytes, "file exceeded maximum allowed size while reading")
        return data
    finally:
        os.close(fd)


def write_private_file_atomic(dest: Path, data: bytes) -> None:
    offline.require(not dest.exists() and not dest.is_symlink(), f"destination already exists: {dest}")
    parent = dest.parent.resolve(strict=True)
    offline.require(parent.is_dir() and not dest.parent.is_symlink(), "invalid destination parent")
    tmp_name = f".{dest.name}.tmp.{os.getpid()}.{time.time_ns()}"
    tmp_path = parent / tmp_name
    fd = os.open(tmp_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    try:
        with os.fdopen(fd, "wb") as out:
            out.write(data)
            out.flush()
            os.fsync(out.fileno())
        os.rename(tmp_path, parent / dest.name)
        dir_fd = os.open(parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(dir_fd)
        finally:
            os.close(dir_fd)
    except Exception:
        try:
            os.unlink(tmp_path)
        except OSError:
            pass
        raise


def validate_relative_path(rel: object) -> str:
    offline.require(isinstance(rel, str) and bool(rel), "invalid empty relative path")
    offline.require("\x00" not in rel and not rel.startswith("/") and "\\" not in rel, f"unsafe relative path: {rel}")
    parts = rel.split("/")
    offline.require(
        all(p and p not in (".", "..") for p in parts),
        f"path traversal rejected: {rel}",
    )
    return rel


def check_no_alias_or_nesting(inputs: list[Path], output: Path) -> None:
    out_resolved = output.parent.resolve(strict=False) / output.name
    for inp in inputs:
        in_resolved = inp.resolve(strict=True)
        offline.require(
            out_resolved != in_resolved
            and out_resolved not in in_resolved.parents
            and in_resolved not in out_resolved.parents,
            f"output path {output} must not alias or nest input path {inp}",
        )


def load_bearer_token(path: Path | None) -> str | None:
    if path is None:
        return None
    raw = read_regular_bytes(None, path, max_bytes=4096, allow_hardlinks=True).rstrip(b"\r\n")
    offline.require(
        bool(raw) and all(33 <= c <= 126 for c in raw),
        "invalid bearer token file",
    )
    return raw.decode("ascii")


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    # Never forward an admin bearer token or replay an operation at another URL.
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def _transport_options(args: argparse.Namespace) -> dict[str, urllib.request.OpenerDirector]:
    try:
        parsed = urllib.parse.urlsplit(args.url)
        valid = (
            parsed.scheme in ("http", "https") and parsed.hostname
            and parsed.username is None and parsed.port != 0 and not parsed.netloc.endswith(":")
            and not re.search(r"[\s\\?#\x00-\x1f\x7f]", args.url)
        )
    except ValueError:
        valid = False
    offline.require(valid, "invalid --url: expected HTTP(S) without credentials, query or fragment")
    ca_file = getattr(args, "ca_file", None)
    if ca_file is None:
        return {}
    offline.require(parsed.scheme == "https", "--ca-file requires an HTTPS --url")
    try:
        pem = read_regular_bytes(None, ca_file, max_bytes=4 * 1024 * 1024, allow_hardlinks=True)
        # Only the supplied trust roots, with certificate and hostname checks enabled.
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        context.load_verify_locations(cadata=pem.decode("ascii"))
        offline.require(context.cert_store_stats()["x509_ca"] > 0, "no CA certificates")
    except (OSError, ValueError, offline.BackupError):
        raise offline.BackupError("invalid --ca-file: expected a readable PEM CA bundle") from None
    return {"opener": urllib.request.build_opener(_NoRedirect, urllib.request.HTTPSHandler(context=context))}


def _unknown_attempt(detail: object) -> bool:
    return isinstance(detail, str) and bool(re.search(r"\bunknown (?:backup v2 )?attempt\b", detail, re.I))


def request_json(
    url: str,
    endpoint: str,
    *,
    method: str = "POST",
    payload: dict | None = None,
    token: str | None = None,
    timeout: float = HTTP_TIMEOUT,
    opener: urllib.request.OpenerDirector | None = None,
) -> dict:
    target = url.rstrip("/") + endpoint
    body = json.dumps(payload).encode("utf-8") if payload is not None else None
    headers = {"Accept": "application/json"}
    if body is not None:
        headers["Content-Type"] = "application/json"
    if token:
        headers["Authorization"] = f"Bearer {token}"
    if opener is None:
        opener = urllib.request.build_opener(_NoRedirect)
    try:
        req = urllib.request.Request(target, data=body, headers=headers, method=method)
        with opener.open(req, timeout=timeout) as resp:
            limit = 16 * 1024 * 1024
            raw = resp.read(limit + 1)
            offline.require(len(raw) <= limit, f"response too large from {endpoint}")
    except urllib.error.HTTPError as err:
        # A proxy or server can echo Authorization in the reason, body or JSON keys.
        message = f"HTTP {err.code} from {endpoint}"
        try:
            with err:
                if "/status?" in endpoint and _unknown_attempt(err.read(4096).decode("utf-8", errors="replace")):
                    message += " (unknown backup V2 attempt, possible leader change)"
        except (OSError, http.client.HTTPException, ValueError):
            pass  # Preserve the HTTP status even when the diagnostic body was interrupted.
        raise offline.BackupError(message) from None
    except (OSError, http.client.HTTPException, ValueError) as err:
        reason = err.reason if isinstance(err, urllib.error.URLError) else err
        if isinstance(reason, ssl.SSLCertVerificationError):
            raise offline.BackupError(f"TLS certificate verification failed for {endpoint}") from None
        if isinstance(reason, TimeoutError):
            message = f"timed out requesting {endpoint}"
            if endpoint.endswith("/cut"):
                message += " (cut outcome unknown, check the cluster before retrying)"
            raise offline.BackupError(message) from None
        raise offline.BackupError(f"cannot reach {endpoint}") from None
    try:
        doc = parse_json_strict(raw, f"HTTP response from {endpoint}")
    except (offline.BackupError, ValueError, RecursionError):
        raise offline.BackupError(f"invalid JSON from {endpoint}") from None
    if isinstance(doc, dict) and _unknown_attempt(doc.get("error")):
        raise offline.BackupError(f"unknown backup V2 attempt from {endpoint} (possible leader change)")
    offline.require(
        isinstance(doc, dict) and doc.get("status") == "success"
        and doc.get("error") is None and isinstance(doc.get("data"), dict),
        f"unexpected response from {endpoint}",
    )
    return doc["data"]


def post_json(
    url: str, endpoint: str, payload: dict | None, token: str | None,
    *, opener: urllib.request.OpenerDirector | None = None,
) -> dict:
    return request_json(url, endpoint, method="POST", payload=payload, token=token, opener=opener)


def resolve_hourwing_bin(explicit: Path | None, forbidden_roots: list[Path]) -> Path:
    candidate: Path | None = explicit
    if candidate is None:
        env_bin = os.environ.get("HOURWING_BIN")
        if env_bin:
            candidate = Path(env_bin)
    if candidate is None:
        which_bin = shutil.which("hourwing")
        if which_bin:
            candidate = Path(which_bin)
    offline.require(
        candidate is not None,
        "hourwing binary not found for backup-inspect; pass --hourwing-bin or set HOURWING_BIN",
    )
    resolved = candidate.resolve(strict=True)
    offline.require(
        resolved.is_file() and os.access(resolved, os.X_OK),
        f"hourwing binary is not executable: {resolved}",
    )
    for root in forbidden_roots:
        root_res = root.resolve(strict=False)
        offline.require(
            resolved != root_res and root_res not in resolved.parents,
            "refusing to execute a binary located inside a backup or snapshot directory",
        )
    return resolved


def run_backup_inspect(hourwing_bin: Path, node_dir: Path) -> dict:
    proc = subprocess.run(
        [str(hourwing_bin), "backup-inspect", "--node-dir", str(node_dir)],
        capture_output=True,
        check=False,
    )
    if proc.returncode != 0:
        err = proc.stderr.decode("utf-8", errors="replace").strip()
        raise offline.BackupError(
            f"hourwing backup-inspect failed for {node_dir.name}: {err or f'exit {proc.returncode}'}"
        )
    doc = parse_json_strict(proc.stdout, f"backup-inspect output for {node_dir.name}")
    offline.require(
        isinstance(doc, dict) and doc.get("format") == INSPECT_FORMAT_V2,
        f"unexpected backup-inspect output format for {node_dir.name}",
    )
    return doc


# ===========================================================================
# Receipt, Complete Manifest, and Cross-Node Inspection Validators
# ===========================================================================


def validate_cut_receipt(receipt: dict) -> list[dict]:
    """Legacy V1 receipt validator retained strictly for `--legacy-integrity-only`."""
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
        offline.require(isinstance(node, dict), "invalid node entry in V1 receipt")
        nid = node.get("node_id")
        offline.require(
            is_strict_int(nid) and nid >= 1 and nid not in seen_nodes,
            "duplicate or invalid node_id in backup receipt",
        )
        seen_nodes.add(nid)
        tablets = node.get("tablets")
        offline.require(isinstance(tablets, list), "missing tablet table in backup receipt")
        for t in tablets:
            offline.require(isinstance(t, dict), "invalid tablet entry")
            tid = t.get("tablet_id")
            epoch = t.get("epoch")
            role = t.get("role")
            durable = t.get("durable_seq")
            committed = t.get("committed_seq")
            offline.require(
                all(is_strict_int(v) and v >= 0 for v in (tid, epoch, durable, committed)),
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


def validate_v2_receipt(receipt: dict) -> list[dict]:
    offline.require(isinstance(receipt, dict), "V2 receipt must be a JSON object")
    offline.require(receipt.get("format") == FORMAT_V2, f"expected receipt format {FORMAT_V2}")
    cut_id = receipt.get("cut_id")
    offline.require(
        isinstance(cut_id, str) and bool(CUT_ID_RE.fullmatch(cut_id)),
        "invalid cut_id in V2 receipt",
    )
    require_hex_token(receipt.get("attempt"), "receipt attempt")
    offline.require(
        isinstance(receipt.get("cluster"), str) and bool(receipt["cluster"].strip()),
        "invalid cluster name in V2 receipt",
    )
    require_hex64(receipt.get("cluster_identity_sha256"), "cluster_identity_sha256")
    require_hex64(receipt.get("source_ca_sha256"), "source_ca_sha256")
    require_hex64(receipt.get("cut_point_sha256"), "cut_point_sha256")
    require_hex64(receipt.get("expected_tablets_sha256"), "expected_tablets_sha256")
    offline.require(receipt.get("check_passed") is True, "V2 receipt missing check_passed=true proof")
    rf = receipt.get("rf")
    offline.require(is_strict_int(rf) and rf in (1, 2), "invalid rf in V2 receipt")
    for int_field in ("leader_node_id", "leader_term", "t_observed_ms", "unfrozen_at_ms", "completed_at_ms", "freeze_ms"):
        v = receipt.get(int_field)
        offline.require(is_strict_int(v) and v >= 0, f"invalid {int_field} in V2 receipt")

    cut_point = receipt.get("cut_point")
    offline.require(isinstance(cut_point, dict), "missing cut_point K in V2 receipt")
    active_ids = cut_point.get("active_node_ids")
    offline.require(
        isinstance(active_ids, list)
        and len(active_ids) >= 1
        and all(is_strict_int(x) and x >= 1 for x in active_ids)
        and active_ids == sorted(set(active_ids)),
        "invalid active_node_ids in V2 receipt cut_point",
    )
    spki_map = receipt.get("source_leaf_spki_sha256_by_node")
    offline.require(isinstance(spki_map, dict), "missing source_leaf_spki_sha256_by_node")

    nodes = receipt.get("nodes")
    offline.require(isinstance(nodes, list) and len(nodes) == len(active_ids), "receipt nodes count mismatch")
    seen: set[int] = set()
    for node in nodes:
        offline.require(isinstance(node, dict), "invalid node entry in V2 receipt")
        nid = node.get("node_id")
        offline.require(is_strict_int(nid) and nid >= 1 and nid not in seen, "duplicate/invalid node_id")
        seen.add(nid)
        offline.require(str(nid) in spki_map, f"missing source leaf SPKI for node-{nid}")
        require_hex64(spki_map[str(nid)], f"source_leaf_spki_sha256[{nid}]")
        offline.require(is_strict_int(node.get("generation")) and node["generation"] >= 1, "invalid generation")
        offline.require(
            node.get("cut_point_sha256") == receipt["cut_point_sha256"],
            f"node-{nid} cut_point_sha256 disagrees with receipt",
        )
        owner = node.get("owner")
        offline.require(
            isinstance(owner, dict)
            and owner.get("node_id") == nid
            and bool(require_hex_token(owner.get("nonce"), f"node-{nid} owner.nonce")),
            f"invalid owner entry for node-{nid}",
        )
        require_hex64(node.get("complete_sha256"), f"node-{nid} complete_sha256")
        require_hex64(node.get("tablet_table_sha256"), f"node-{nid} tablet_table_sha256")
        offline.require(is_strict_int(node.get("files")) and node["files"] >= 1, "invalid files count")
        offline.require(is_strict_int(node.get("bytes")) and node["bytes"] >= 0, "invalid bytes count")
        offline.require(type(node.get("has_cluster_meta")) is bool, "invalid has_cluster_meta flag")
        if node["has_cluster_meta"]:
            require_hex64(node.get("cluster_meta_sha256"), f"node-{nid} cluster_meta_sha256")
        else:
            offline.require(node.get("cluster_meta_sha256") is None, "unexpected cluster_meta_sha256")
    offline.require(sorted(seen) == active_ids, "receipt nodes do not match cut_point.active_node_ids")
    return sorted(nodes, key=lambda item: item["node_id"])


def validate_node_complete_manifest(
    complete_bytes: bytes,
    receipt: dict,
    node_entry: dict,
) -> dict:
    nid = node_entry["node_id"]
    offline.require(
        sha256_bytes(complete_bytes) == node_entry["complete_sha256"],
        f"node-{nid} complete.json SHA-256 differs from receipt",
    )
    doc = parse_json_strict(complete_bytes, f"node-{nid} complete.json")
    offline.require(isinstance(doc, dict), f"node-{nid} complete.json must be object")
    offline.require(doc.get("format") == NODE_COMPLETE_FORMAT_V2, "unexpected complete.json format")
    offline.require(doc.get("cut_id") == receipt["cut_id"], f"node-{nid} complete.json cut_id mismatch")
    offline.require(doc.get("attempt") == receipt["attempt"], f"node-{nid} complete.json attempt mismatch")
    offline.require(doc.get("node_id") == nid, f"node-{nid} complete.json node_id mismatch")
    offline.require(doc.get("owner_nonce") == node_entry["owner"]["nonce"], f"node-{nid} owner_nonce mismatch")
    offline.require(doc.get("generation") == node_entry["generation"], f"node-{nid} generation mismatch")
    offline.require(doc.get("cut_point") == receipt["cut_point"], f"node-{nid} cut_point K mismatch")
    offline.require(doc.get("cut_point_sha256") == receipt["cut_point_sha256"], f"node-{nid} cut_point_sha256 mismatch")
    offline.require(doc.get("ca_sha256") == receipt["source_ca_sha256"], f"node-{nid} CA fingerprint mismatch")
    offline.require(
        doc.get("leaf_spki_sha256") == receipt["source_leaf_spki_sha256_by_node"][str(nid)],
        f"node-{nid} leaf SPKI mismatch",
    )
    offline.require(doc.get("tablet_table_sha256") == node_entry["tablet_table_sha256"], f"node-{nid} tablet_table_sha256 mismatch")

    files = doc.get("files")
    offline.require(isinstance(files, list) and len(files) == node_entry["files"], f"node-{nid} file count mismatch")
    seen_paths: set[str] = set()
    total_bytes = 0
    for f in files:
        offline.require(isinstance(f, dict), "invalid file entry in complete.json")
        rel = validate_relative_path(f.get("path"))
        offline.require(rel != "complete.json" and rel != "owner.json", "complete.json must not self-hash")
        offline.require(rel not in seen_paths, f"duplicate file path '{rel}' in complete.json")
        seen_paths.add(rel)
        fbytes = f.get("bytes")
        offline.require(is_strict_int(fbytes) and fbytes >= 0, f"invalid file size for {rel}")
        require_hex64(f.get("sha256"), f"sha256 for {rel}")
        total_bytes += fbytes
    offline.require(
        doc.get("total_files") == len(files)
        and doc.get("total_bytes") == total_bytes
        and total_bytes == node_entry["bytes"],
        f"node-{nid} total_bytes mismatch",
    )
    return doc


def verify_payload_against_complete(
    payload_fd: int,
    complete_doc: dict,
    *,
    allow_hardlinks: bool,
) -> None:
    expected: dict[str, tuple[int, str]] = {
        f["path"]: (f["bytes"], f["sha256"]) for f in complete_doc["files"]
    }
    actual: dict[str, tuple[int, str]] = {}

    def walk(dir_fd: int, prefix: str) -> None:
        for name in sorted(os.listdir(dir_fd)):
            rel = f"{prefix}/{name}" if prefix else name
            validate_relative_path(rel)
            st = os.stat(name, dir_fd=dir_fd, follow_symlinks=False)
            if stat.S_ISDIR(st.st_mode):
                with offline.directory(dir_fd, name) as child:
                    walk(child, rel)
            else:
                offline.require(stat.S_ISREG(st.st_mode), f"special file or symlink rejected: {rel}")
                size, digest = sha256_file_fd(dir_fd, name, allow_hardlinks=allow_hardlinks)
                actual[rel] = (size, digest)

    walk(payload_fd, "")
    offline.require(
        actual == expected,
        f"payload files/hashes disagree with complete.json for node-{complete_doc['node_id']}",
    )


def _peer_addresses(value: object, label: str) -> dict[str, str]:
    """Compare PeerAddr identities without resolving names or consulting live peers."""
    offline.require(isinstance(value, dict) and len(value) <= 6, f"invalid {label} address map")
    error = f"invalid peer address in {label}"
    peers = {}
    for nid, addr in value.items():
        offline.require(isinstance(addr, str), error)
        host, _, port = addr.rpartition(":")
        port = port.lstrip("0")
        offline.require(re.fullmatch(r"[0-9]{1,5}", port) and int(port) <= 65535, error)
        try:
            if host.startswith("[") and host.endswith("]"):
                host = f"[{ipaddress.IPv6Address(host[1:-1])}]"
            elif host.rsplit(".", 1)[-1].isdigit():
                host = str(ipaddress.IPv4Address(host))
            else:
                offline.require(len(host) <= 253 and all(
                    re.fullmatch(r"[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?", part)
                    for part in host.split(".")
                ), error)
                host = host.lower()
        except ipaddress.AddressValueError:
            raise offline.BackupError(error) from None
        peers[nid] = f"{host}:{port}"
    return peers


def parse_v2_cluster_config(raw: bytes, receipt: dict) -> dict:
    cfg = parse_json_strict(raw, "cluster.json")
    offline.require(isinstance(cfg, dict), "cluster.json must be a JSON object")
    offline.require(cfg.get("cluster") == receipt["cluster"], "cluster.json cluster differs from receipt")
    tablets = cfg.get("tablets")
    offline.require(is_strict_int(tablets), "invalid cluster.json tablets")
    peers = _peer_addresses(cfg.get("peers"), "cluster.json peers")
    joins = _peer_addresses(cfg.get("join_peers", {}), "cluster.json join_peers")
    total = len(peers) + len(joins)
    if receipt["rf"] == 1:
        offline.require(len(peers) == 1 and not joins, "invalid single-node cluster.json peers or join_peers")
    else:
        offline.require(len(peers) >= 3 and total <= 6, "invalid cluster.json peer count")
    offline.require(
        set(peers) == {str(i) for i in range(1, len(peers) + 1)}
        and set(joins) == {str(i) for i in range(len(peers) + 1, total + 1)}
        and (total <= 3 or total <= tablets)
        and len(set(peers.values()) | set(joins.values())) == total,
        "invalid cluster.json peers or join_peers topology",
    )
    # Removed IDs remain in the immutable genesis and append-only join directory.
    missing = [n for n in receipt["cut_point"]["active_node_ids"] if str(n) not in peers and str(n) not in joins]
    offline.require(not missing, f"cluster.json peers and join_peers missing active nodes {missing}")
    return dict(cfg, peers=peers, join_peers=joins)


def validate_v2_inspections(receipt: dict, inspections_by_node: dict[int, dict], config: dict) -> None:
    nodes = validate_v2_receipt(receipt)
    expected_node_ids = [n["node_id"] for n in nodes]
    offline.require(
        sorted(inspections_by_node) == expected_node_ids,
        "inspected node set differs from receipt active nodes",
    )
    ref_expected_tablets = None
    primaries: dict[tuple[int, int], tuple[int, dict]] = {}
    secondaries: dict[tuple[int, int], tuple[int, dict]] = {}

    for node_entry in nodes:
        nid = node_entry["node_id"]
        ins = inspections_by_node[nid]
        offline.require(ins.get("node_id") == nid, f"backup-inspect node_id mismatch for node-{nid}")
        offline.require(ins.get("cluster_name") == receipt["cluster"], f"cluster_name mismatch on node-{nid}")
        offline.require(ins.get("tablets") == config["tablets"], f"cluster.json tablets mismatch on node-{nid}")
        offline.require(
            _peer_addresses(ins.get("genesis_peers"), "genesis_peers") == config["peers"],
            f"cluster.json peers differ from genesis_peers on node-{nid}",
        )
        offline.require(ins.get("rf") == receipt["rf"], f"rf mismatch on node-{nid}")
        offline.require(ins.get("cut_point") == receipt["cut_point"], f"cut_point K mismatch on node-{nid}")
        offline.require(
            ins.get("cut_point_sha256") == receipt["cut_point_sha256"],
            f"cut_point_sha256 mismatch on node-{nid}",
        )
        offline.require(
            ins.get("expected_tablets_sha256") == receipt["expected_tablets_sha256"],
            f"expected_tablets_sha256 mismatch on node-{nid}",
        )
        offline.require(
            ins.get("has_cluster_meta") is node_entry["has_cluster_meta"]
            and ins.get("cluster_meta_sha256") == node_entry["cluster_meta_sha256"],
            f"cluster_meta.json presence/digest mismatch on node-{nid}",
        )
        if ref_expected_tablets is None:
            ref_expected_tablets = ins["expected_tablets"]
        else:
            offline.require(
                ins["expected_tablets"] == ref_expected_tablets,
                f"expected_tablets differs on node-{nid}",
            )

        for t in ins["actual_tablets"]:
            role = t["role"]
            key = (t["scope_group"], t["tablet_id"])
            if role == "primary":
                offline.require(
                    t["epoch"] == t["fenced_epoch"]
                    and t["durable_seq"] == t["committed_seq"]
                    and t["checkpoint_cut_seq"] <= t["committed_seq"],
                    f"inconsistent primary tablet {t['tablet_id']} on node-{nid}",
                )
                offline.require(key not in primaries, f"duplicate primary for tablet {key}")
                primaries[key] = (nid, t)
            elif role == "secondary":
                offline.require(
                    t["epoch"] == t["fenced_epoch"]
                    and t["durable_seq"] == t["committed_seq"]
                    and t["checkpoint_cut_seq"] <= t["committed_seq"],
                    f"inconsistent secondary tablet {t['tablet_id']} on node-{nid}",
                )
                offline.require(key not in secondaries, f"duplicate secondary for tablet {key}")
                secondaries[key] = (nid, t)
            elif role == "fenced_isolate":
                continue
            else:
                raise offline.BackupError(f"unexpected active tablet role '{role}' on node-{nid}")

    offline.require(ref_expected_tablets is not None, "missing expected_tablets")
    offline.require(
        len(primaries) == len(ref_expected_tablets),
        f"actual primary count ({len(primaries)}) != expected tablet count ({len(ref_expected_tablets)})",
    )
    expected_sec_count = 0 if receipt["rf"] == 1 else len(ref_expected_tablets)
    offline.require(
        len(secondaries) == expected_sec_count,
        f"actual secondary count ({len(secondaries)}) != expected ({expected_sec_count})",
    )
    for exp in ref_expected_tablets:
        key = (exp["scope_group"], exp["tablet_id"])
        offline.require(key in primaries, f"missing actual primary for tablet {key}")
        p_nid, p = primaries[key]
        offline.require(
            p_nid == exp["primary"]
            and p["epoch"] == exp["epoch"]
            and p["committed_seq"] >= exp["committed_seq"],
            f"actual primary mismatch for tablet {key}",
        )
        if exp["secondary"] is not None:
            offline.require(key in secondaries, f"missing actual secondary for RF=2 tablet {key}")
            s_nid, s = secondaries[key]
            offline.require(
                s_nid == exp["secondary"]
                and s["epoch"] == p["epoch"]
                and s["committed_seq"] == p["committed_seq"],
                f"RF=2 actual parity skew on tablet {key}",
            )


# ===========================================================================
# Legacy V1 Integrity Helpers & V2 Bundle Inventory / Copy
# ===========================================================================


def check_online_node_dir(node_fd: int, node_id: int) -> None:
    offline.require(
        offline.small_file(node_fd, "tablet-enrolled") == b"hourwing-tablet-v1\n",
        f"invalid tablet-enrolled marker on node-{node_id}",
    )
    disk = offline.metadata(node_fd, "tablet-identity.json")
    offline.require(
        is_strict_int(disk.get("format"))
        and disk["format"] == 1
        and is_strict_int(disk.get("node"))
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


def copy_tree_regular(
    src_fd: int,
    dst_fd: int,
    *,
    require_private: bool = False,
    allow_hardlinks: bool = False,
) -> None:
    for name in sorted(os.listdir(src_fd)):
        info = os.stat(name, dir_fd=src_fd, follow_symlinks=False)
        if stat.S_ISDIR(info.st_mode):
            with offline.directory(src_fd, name, private=require_private) as child_src, \
                    offline.directory(dst_fd, name, create=True) as child_dst:
                copy_tree_regular(
                    child_src,
                    child_dst,
                    require_private=require_private,
                    allow_hardlinks=allow_hardlinks,
                )
        else:
            offline.require(stat.S_ISREG(info.st_mode), "special files and symlinks are unsupported")
            flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
            rfd = os.open(name, flags, dir_fd=src_fd)
            with os.fdopen(rfd, "rb") as reader, \
                    offline.regular(dst_fd, name, create=True) as writer:
                st = os.fstat(rfd)
                offline.require(stat.S_ISREG(st.st_mode), "expected regular file")
                if not allow_hardlinks:
                    offline.require(st.st_nlink == 1, "hard-linked files are unsupported")
                if require_private:
                    offline.check_private(st)
                while chunk := reader.read(1024 * 1024):
                    writer.write(chunk)


def inventory_online(
    data_fd: int,
    *,
    format_version: str = FORMAT_V1,
    copy_to: int | None = None,
    write=None,
    compare=None,
    private: bool = True,
):
    digest = hashlib.sha256()
    files = size = 0

    def line(record: dict) -> None:
        raw = (json.dumps(record, sort_keys=True, separators=(",", ":")) + "\n").encode("utf-8")
        if write is not None:
            write.write(raw)
        if compare is not None:
            offline.require(compare.read(len(raw)) == raw, "backup manifest or payload mismatch")
        digest.update(raw)

    line({"format": format_version})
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


def peek_bundle_format(bundle_fd: int) -> str:
    offline.require(
        set(os.listdir(bundle_fd)) == {"manifest.jsonl", "data"},
        "invalid online backup layout",
    )
    with offline.regular(bundle_fd, "manifest.jsonl", private=True) as manifest:
        first_line = manifest.readline(256)
    doc = parse_json_strict(first_line, "manifest.jsonl header")
    offline.require(isinstance(doc, dict) and isinstance(doc.get("format"), str), "invalid manifest header")
    return doc["format"]


def verify_legacy_v1_bundle(bundle_fd: int, expected: str | None = None):
    offline.require(
        set(os.listdir(bundle_fd)) == {"manifest.jsonl", "data"},
        "invalid legacy V1 online backup layout",
    )
    with offline.regular(bundle_fd, "manifest.jsonl", private=True) as manifest, \
            offline.directory(bundle_fd, "data", private=True) as data_fd:
        receipt = offline.metadata(data_fd, "cut-receipt.json")
        nodes = validate_cut_receipt(receipt)
        for node in nodes:
            nid = node["node_id"]
            with offline.directory(data_fd, f"node-{nid}", private=True) as node_fd:
                check_online_node_dir(node_fd, nid)
        result = inventory_online(
            data_fd, format_version=FORMAT_V1, compare=manifest, private=True
        )
        offline.require(
            expected is None or expected == result[0],
            "backup differs from expected SHA-256",
        )
        return result


def verify_v2_bundle(
    bundle_path: Path,
    bundle_fd: int,
    expected_sha256: str,
    *,
    hourwing_bin: Path,
) -> tuple[dict, dict[int, dict], tuple[str, int, int]]:
    require_hex64(expected_sha256, "--sha256")
    offline.require(
        set(os.listdir(bundle_fd)) == {"manifest.jsonl", "data"},
        "invalid V2 online backup layout",
    )
    with offline.regular(bundle_fd, "manifest.jsonl", private=True) as manifest, \
            offline.directory(bundle_fd, "data", private=True) as data_fd:
        receipt_bytes = read_regular_bytes(data_fd, "cut-receipt.json", private=True)
        receipt = parse_json_strict(receipt_bytes, "data/cut-receipt.json")
        nodes = validate_v2_receipt(receipt)
        expected_data_entries = {"cut-receipt.json", "cluster.json", "proofs"} | {
            f"node-{n['node_id']}" for n in nodes
        }
        offline.require(
            set(os.listdir(data_fd)) == expected_data_entries,
            "unexpected or missing entries in V2 bundle data/ (private TLS trees are forbidden)",
        )
        cluster_cfg = parse_v2_cluster_config(
            read_regular_bytes(data_fd, "cluster.json", private=True), receipt,
        )
        joins = sorted(cluster_cfg["join_peers"].items())

        inspections: dict[int, dict] = {}
        with offline.directory(data_fd, "proofs", private=True) as proofs_fd:
            expected_proofs = {f"node-{n['node_id']}.json" for n in nodes}
            offline.require(
                set(os.listdir(proofs_fd)) == expected_proofs,
                "proofs directory does not match receipt active nodes",
            )
            for node_entry in nodes:
                nid = node_entry["node_id"]
                complete_bytes = read_regular_bytes(proofs_fd, f"node-{nid}.json", private=True)
                complete_doc = validate_node_complete_manifest(complete_bytes, receipt, node_entry)
                with offline.directory(data_fd, f"node-{nid}", private=True) as node_fd:
                    verify_payload_against_complete(node_fd, complete_doc, allow_hardlinks=False)
                    if "tablet-joins.json" in os.listdir(node_fd):
                        # PeerExpansion::install requires each persisted directory to be a prefix.
                        saved = _peer_addresses(offline.metadata(node_fd, "tablet-joins.json"), "tablet-joins.json")
                        offline.require(
                            saved == dict(joins[:len(saved)]),
                            f"cluster.json join_peers conflict with tablet-joins.json on node-{nid}",
                        )
                inspections[nid] = run_backup_inspect(hourwing_bin, bundle_path / "data" / f"node-{nid}")

        validate_v2_inspections(receipt, inspections, cluster_cfg)
        result = inventory_online(
            data_fd, format_version=FORMAT_V2, compare=manifest, private=True
        )
        offline.require(result[0] == expected_sha256, "V2 backup differs from expected --sha256")
        return receipt, inspections, result


# ===========================================================================
# Offline Founding-Peer Metadata Merge (§2.1(4), §6.2)
# ===========================================================================


def merge_founding_cluster_meta(
    bundle_data_fd: int,
    founding_node_ids: list[int],
    active_node_ids: list[int],
) -> tuple[bytes | None, dict]:
    active_founding = sorted(set(founding_node_ids) & set(active_node_ids))
    offline.require(
        len(active_founding) > len(founding_node_ids) // 2,
        "backup does not retain a strict majority of founding peers for cluster_meta.json",
    )
    source_digests: dict[str, str | None] = {}
    merged_by_scope: dict[str, dict[str, list[dict]]] = {}
    for nid in active_founding:
        with offline.directory(bundle_data_fd, f"node-{nid}", private=True) as node_fd:
            if "cluster_meta.json" not in os.listdir(node_fd):
                source_digests[str(nid)] = None
                continue
            raw = read_regular_bytes(node_fd, "cluster_meta.json", private=True)
            source_digests[str(nid)] = sha256_bytes(raw)
            doc = parse_json_strict(raw, f"node-{nid}/cluster_meta.json")
            offline.require(isinstance(doc, dict), f"invalid cluster_meta.json on node-{nid}")
            by_scope = doc.get("metadata_by_scope", {})
            offline.require(isinstance(by_scope, dict), "invalid metadata_by_scope")
            for scope_key, fams in by_scope.items():
                offline.require(
                    isinstance(scope_key, str) and scope_key.isdigit(),
                    f"invalid scope key '{scope_key}' in cluster_meta.json",
                )
                offline.require(isinstance(fams, dict), "invalid families map in cluster_meta.json")
                target_scope = merged_by_scope.setdefault(scope_key, {})
                for fam_name, records in fams.items():
                    offline.require(
                        isinstance(fam_name, str) and bool(fam_name) and isinstance(records, list),
                        "invalid metric family record list",
                    )
                    bucket = target_scope.setdefault(fam_name, [])
                    for rec in records:
                        offline.require(isinstance(rec, dict), "invalid metric metadata record")
                        norm = {
                            "kind": rec["kind"],
                            "help": rec["help"],
                            "unit": rec["unit"],
                        }
                        if norm not in bucket:
                            bucket.append(norm)

    derived_bytes: bytes | None = None
    derived_sha256: str | None = None
    if merged_by_scope:
        ordered = {
            "routes": [],
            "metadata_by_scope": {
                k: {fam: merged_by_scope[k][fam] for fam in sorted(merged_by_scope[k])}
                for k in sorted(merged_by_scope, key=int)
            },
        }
        derived_bytes = (json.dumps(ordered, sort_keys=True, separators=(",", ":")) + "\n").encode("utf-8")
        derived_sha256 = sha256_bytes(derived_bytes)

    derived_manifest = {
        "format": "hourwing-online-v2-derived-metadata",
        "founding_peers": sorted(founding_node_ids),
        "active_founding_peers": active_founding,
        "source_cluster_meta_sha256_by_node": source_digests,
        "has_merged_cluster_meta": derived_bytes is not None,
        "merged_cluster_meta_sha256": derived_sha256,
    }
    return derived_bytes, derived_manifest


# ===========================================================================
# Subcommand Implementations
# ===========================================================================


def _cut_and_wait(
    args: argparse.Namespace, token: str | None, transport: dict, *, default_wait_ms: int,
) -> tuple[dict, list[dict]]:
    wait_ms = getattr(args, "wait_ms", default_wait_ms)
    timeout = getattr(args, "timeout", 300)
    offline.require(is_strict_int(wait_ms) and 0 <= wait_ms <= MAX_WAIT_MS, f"--wait-ms must be 0..{MAX_WAIT_MS}")
    offline.require(is_strict_int(timeout) and 0 < timeout <= sys.maxsize, "invalid --timeout: expected positive seconds")
    payload: dict[str, object] = {"wait_ms": wait_ms}
    cut_id = args.cut_id
    if cut_id is not None:
        offline.require(bool(CUT_ID_RE.fullmatch(cut_id)) and ".." not in cut_id, "invalid --cut-id")
        payload["cut_id"] = cut_id

    # POST exactly once. Even wait_ms=0 can return an already-complete or failed job.
    resp = post_json(args.url, "/api/v1/cluster/backup/v2/cut", payload, token, **transport)
    attempt = require_hex_token(resp.get("attempt"), "response attempt")
    offline.require(attempt != token, "invalid response attempt")
    query = urllib.parse.urlencode({"attempt": attempt})
    deadline = None
    timed_out = f"timed out waiting for V2 finalize attempt={attempt}"
    while True:
        state = resp.get("state")
        if _unknown_attempt(resp.get("error")) or state == "unknown":
            raise offline.BackupError(f"unknown backup V2 attempt={attempt} (possible leader change)")
        offline.require(resp.get("attempt") == attempt, f"V2 status attempt mismatch for attempt={attempt}")
        if "cut_id" in resp:
            actual = resp["cut_id"]
            offline.require(
                isinstance(actual, str) and CUT_ID_RE.fullmatch(actual) and ".." not in actual
                and (cut_id is None or cut_id == actual),
                f"invalid or mismatched V2 cut_id for attempt={attempt}",
            )
            cut_id = actual
        if state == "failed":
            raise offline.BackupError(f"backup V2 cut failed for attempt={attempt}")
        offline.require(resp.get("error") is None, f"unexpected V2 error for attempt={attempt}")
        if state == "complete":
            receipt = resp.get("receipt")
            offline.require(
                isinstance(receipt, dict) and receipt.get("attempt") == attempt
                and (cut_id is None or receipt.get("cut_id") == cut_id),
                f"missing or mismatched V2 receipt for attempt={attempt}",
            )
            return receipt, validate_v2_receipt(receipt)
        offline.require(
            state == "pending" and resp.get("receipt") is None,
            f"unexpected V2 cut state for attempt={attempt}",
        )
        if deadline is None:
            deadline = time.monotonic() + timeout
            print(f"cut pending attempt={attempt}", file=sys.stderr, flush=True)
        remaining = deadline - time.monotonic()
        offline.require(remaining > 0, timed_out)
        time.sleep(min(0.25, remaining))
        remaining = deadline - time.monotonic()
        offline.require(remaining > 0, timed_out)
        resp = request_json(
            args.url,
            f"/api/v1/cluster/backup/v2/status?{query}",
            method="GET",
            token=token,
            timeout=min(HTTP_TIMEOUT, remaining),
            **transport,
        )
        offline.require(time.monotonic() < deadline, timed_out)


def cmd_cut(args: argparse.Namespace) -> int:
    offline.require(
        not args.receipt.exists() and not args.receipt.is_symlink(),
        f"receipt output path already exists: {args.receipt}",
    )
    token = load_bearer_token(args.bearer_token_file)
    receipt, _ = _cut_and_wait(args, token, _transport_options(args), default_wait_ms=CUT_WAIT_MS)
    receipt_bytes = (json.dumps(receipt, sort_keys=True, indent=2) + "\n").encode("utf-8")
    receipt_sha256 = sha256_bytes(receipt_bytes)
    write_private_file_atomic(args.receipt, receipt_bytes)
    print(
        f"cut OK cut={receipt['cut_id']} attempt={receipt['attempt']} "
        f"receipt={args.receipt} receipt_sha256={receipt_sha256}"
    )
    return 0


def _load_verified_receipt(receipt_path: Path, expected_sha256: str) -> tuple[bytes, dict, list[dict]]:
    require_hex64(expected_sha256, "--receipt-sha256")
    offline.require(not receipt_path.is_symlink(), "receipt path must not be a symlink")
    raw = read_regular_bytes(None, receipt_path, allow_hardlinks=True)
    actual = sha256_bytes(raw)
    offline.require(actual == expected_sha256, "receipt file differs from --receipt-sha256")
    receipt = parse_json_strict(raw, str(receipt_path))
    nodes = validate_v2_receipt(receipt)
    return raw, receipt, nodes


def _validate_source_node_snapshot_dir(
    snap_path: Path,
    receipt: dict,
    node_entry: dict,
) -> tuple[bytes, dict]:
    nid = node_entry["node_id"]
    offline.require(not snap_path.is_symlink() and snap_path.is_dir(), f"invalid node-{nid} directory: {snap_path}")
    with offline.directory(None, snap_path) as snap_fd:
        owner_bytes = read_regular_bytes(snap_fd, "owner.json", allow_hardlinks=True)
        owner = parse_json_strict(owner_bytes, f"node-{nid} owner.json")
        offline.require(
            isinstance(owner, dict)
            and owner.get("format") == OWNER_FORMAT_V2
            and owner.get("cut_id") == receipt["cut_id"]
            and owner.get("attempt") == receipt["attempt"]
            and owner.get("node_id") == nid
            and owner.get("nonce") == node_entry["owner"]["nonce"],
            f"owner.json mismatch on node-{nid}",
        )
        complete_bytes = read_regular_bytes(snap_fd, "complete.json", allow_hardlinks=True)
        complete_doc = validate_node_complete_manifest(complete_bytes, receipt, node_entry)
        with offline.directory(snap_fd, "payload") as payload_fd:
            verify_payload_against_complete(payload_fd, complete_doc, allow_hardlinks=True)
    return complete_bytes, complete_doc


def cmd_export_node(args: argparse.Namespace) -> int:
    _, receipt, nodes = _load_verified_receipt(args.receipt, args.receipt_sha256)
    node_map = {n["node_id"]: n for n in nodes}
    offline.require(args.node in node_map, f"node {args.node} is not in receipt active nodes")
    node_entry = node_map[args.node]
    check_no_alias_or_nesting([args.receipt, args.snapshot], args.out)
    complete_bytes, complete_doc = _validate_source_node_snapshot_dir(args.snapshot, receipt, node_entry)

    snap_resolved = args.snapshot.resolve(strict=True)
    with offline.staging(snap_resolved, args.out) as out_fd:
        with offline.directory(None, snap_resolved) as src_fd:
            owner_bytes = read_regular_bytes(src_fd, "owner.json", allow_hardlinks=True)
            with offline.regular(out_fd, "owner.json", create=True) as w:
                w.write(owner_bytes)
            with offline.regular(out_fd, "complete.json", create=True) as w:
                w.write(complete_bytes)
            with offline.directory(src_fd, "payload") as src_payload, \
                    offline.directory(out_fd, "payload", create=True) as dst_payload:
                copy_tree_regular(src_payload, dst_payload, require_private=False, allow_hardlinks=True)
        with offline.directory(out_fd, "payload", private=True) as verify_payload:
            verify_payload_against_complete(verify_payload, complete_doc, allow_hardlinks=False)

    print(
        f"export-node OK node={args.node} cut={receipt['cut_id']} "
        f"complete_sha256={node_entry['complete_sha256']} "
        f"files={node_entry['files']} bytes={node_entry['bytes']}"
    )
    return 0


def parse_node_dir_specs(specs: list[str]) -> dict[int, Path]:
    mapping: dict[int, Path] = {}
    for spec in specs:
        offline.require("=" in spec, f"invalid --node-dir '{spec}'; expected ID=PATH")
        id_str, raw_path = spec.split("=", 1)
        offline.require(
            id_str.isdigit() and str(int(id_str)) == id_str and int(id_str) >= 1,
            f"non-canonical node ID in --node-dir: '{id_str}'",
        )
        nid = int(id_str)
        offline.require(nid not in mapping, f"duplicate --node-dir for node {nid}")
        p = Path(raw_path)
        offline.require(not p.is_symlink() and p.is_dir(), f"invalid --node-dir path for node {nid}")
        mapping[nid] = p
    return mapping


def assemble_v2_bundle(
    *,
    receipt_path: Path,
    receipt_sha256: str,
    node_dirs: dict[int, Path],
    config_path: Path,
    backup_path: Path,
    hourwing_bin: Path,
    tls_dir: Path | None = None,
) -> tuple[str, str, int, int]:
    receipt_bytes, receipt, nodes = _load_verified_receipt(receipt_path, receipt_sha256)
    expected_ids = [n["node_id"] for n in nodes]
    offline.require(
        sorted(node_dirs) == expected_ids,
        f"--node-dir IDs {sorted(node_dirs)} must match receipt active nodes {expected_ids} 1-to-1",
    )
    offline.require(not config_path.is_symlink() and config_path.is_file(), "invalid --config file")
    cfg_bytes = read_regular_bytes(None, config_path, allow_hardlinks=True)
    parse_v2_cluster_config(cfg_bytes, receipt)
    if tls_dir is not None:
        # Public-only TLS fingerprint verification (NEVER copies private keys into V2 bundle).
        offline.require(not tls_dir.is_symlink() and tls_dir.is_dir(), "invalid --tls-dir")
        _verify_optional_source_public_tls(tls_dir, receipt)

    inputs = [receipt_path, config_path] + list(node_dirs.values())
    check_no_alias_or_nesting(inputs, backup_path)

    # Pre-validate all source directories before staging.
    validated_complete: dict[int, bytes] = {}
    for node_entry in nodes:
        nid = node_entry["node_id"]
        validated_complete[nid], _ = _validate_source_node_snapshot_dir(
            node_dirs[nid], receipt, node_entry
        )

    anchor = node_dirs[expected_ids[0]].resolve(strict=True)
    with offline.staging(anchor, backup_path) as bundle_fd:
        with offline.directory(bundle_fd, "data", create=True) as data_fd:
            with offline.regular(data_fd, "cut-receipt.json", create=True) as out:
                out.write(receipt_bytes)
            with offline.regular(data_fd, "cluster.json", create=True) as out:
                out.write(cfg_bytes)
            with offline.directory(data_fd, "proofs", create=True) as proofs_fd:
                for node_entry in nodes:
                    nid = node_entry["node_id"]
                    with offline.regular(proofs_fd, f"node-{nid}.json", create=True) as pout:
                        pout.write(validated_complete[nid])
                    src_resolved = node_dirs[nid].resolve(strict=True)
                    with offline.directory(None, src_resolved) as src_snap, \
                            offline.directory(src_snap, "payload") as src_payload, \
                            offline.directory(data_fd, f"node-{nid}", create=True) as dst_node:
                        copy_tree_regular(
                            src_payload,
                            dst_node,
                            require_private=False,
                            allow_hardlinks=True,
                        )
        with offline.regular(bundle_fd, "manifest.jsonl", create=True) as manifest_out, \
                offline.directory(bundle_fd, "data", private=True) as data_fd:
            checksum, files, total_bytes = inventory_online(
                data_fd, format_version=FORMAT_V2, write=manifest_out, private=True
            )

        # backup-inspect needs a path. Verify the private stage before staging() publishes it.
        if sys.platform == "darwin":
            raw_path = fcntl.fcntl(bundle_fd, fcntl.F_GETPATH, bytes(1024))
            stage = Path(os.fsdecode(raw_path.split(b"\0", 1)[0]))
        else:
            stage = Path(os.readlink(f"/proc/self/fd/{bundle_fd}"))
        offline.require(os.path.samefile(stage, bundle_fd), "backup staging directory changed")
        verify_v2_bundle(stage, bundle_fd, checksum, hourwing_bin=hourwing_bin)
    return receipt["cut_id"], checksum, files, total_bytes


def _verify_optional_source_public_tls(tls_dir: Path, receipt: dict) -> None:
    """Reads ONLY public `ca.pem` (if present) to confirm source CA fingerprint; never touches keys."""
    ca_path = tls_dir / "ca.pem"
    if not ca_path.exists():
        return
    offline.require(not ca_path.is_symlink() and ca_path.is_file(), "invalid ca.pem in --tls-dir")
    der = pem_to_der(read_regular_bytes(None, ca_path, max_bytes=65536, allow_hardlinks=True), "CERTIFICATE")
    offline.require(
        sha256_bytes(der) == receipt["source_ca_sha256"],
        "--tls-dir ca.pem does not match receipt source_ca_sha256",
    )


def pem_to_der(raw: bytes, expected_label: str) -> bytes:
    import base64

    text = raw.decode("ascii")
    begin = f"-----BEGIN {expected_label}-----"
    end = f"-----END {expected_label}-----"
    offline.require(begin in text and end in text, f"missing PEM {expected_label} block")
    body = text.split(begin, 1)[1].split(end, 1)[0]
    b64 = "".join(line.strip() for line in body.splitlines() if line.strip())
    return base64.b64decode(b64, validate=True)


def _read_der_tlv(data: bytes, offset: int) -> tuple[int, bytes, bytes, int]:
    offline.require(offset + 2 <= len(data), "truncated DER TLV")
    tag = data[offset]
    first_len = data[offset + 1]
    pos = offset + 2
    if first_len & 0x80 == 0:
        length = first_len
    else:
        count = first_len & 0x7F
        offline.require(1 <= count <= 4 and pos + count <= len(data), "invalid DER length")
        length = int.from_bytes(data[pos : pos + count], "big")
        pos += count
    end = pos + length
    offline.require(end <= len(data), "truncated DER TLV value")
    return tag, data[offset:end], data[pos:end], end


def extract_cert_spki_der(cert_der: bytes) -> bytes:
    """Extract exact DER SubjectPublicKeyInfo TLV from an X.509 certificate (matches Rust)."""
    tag, _, cert_val, end = _read_der_tlv(cert_der, 0)
    offline.require(tag == 0x30 and end == len(cert_der), "X.509 certificate is not a single SEQUENCE")
    tbs_tag, _, tbs, _ = _read_der_tlv(cert_val, 0)
    offline.require(tbs_tag == 0x30, "X.509 TBSCertificate is not a SEQUENCE")
    pos = 0
    if pos < len(tbs) and tbs[pos] == 0xA0:
        _, _, _, pos = _read_der_tlv(tbs, pos)
    for _ in range(5):
        _, _, _, pos = _read_der_tlv(tbs, pos)
    spki_tag, spki_tlv, _, _ = _read_der_tlv(tbs, pos)
    offline.require(spki_tag == 0x30, "X.509 SubjectPublicKeyInfo is not a SEQUENCE")
    return spki_tlv


def _run_openssl(
    args: list[str],
    *,
    input_bytes: bytes | None = None,
    env: dict[str, str] | None = None,
) -> bytes:
    try:
        proc = subprocess.run(
            ["openssl", *args],
            input=input_bytes,
            capture_output=True,
            check=False,
            env=env,
        )
    except FileNotFoundError as exc:
        raise offline.BackupError("required `openssl` CLI is not installed in PATH") from exc
    if proc.returncode != 0:
        stderr = (proc.stderr or proc.stdout).decode("utf-8", errors="replace").strip()
        raise offline.BackupError(
            f"openssl {' '.join(args)} failed: {stderr or f'exit {proc.returncode}'}"
        )
    return proc.stdout


def extract_pubkey_spki_from_cert_pem(cert_pem: bytes) -> bytes:
    """Extract canonical DER SubjectPublicKeyInfo from a certificate PEM via OpenSSL."""
    pub_pem = _run_openssl(["x509", "-noout", "-pubkey"], input_bytes=cert_pem)
    return pem_to_der(pub_pem, "PUBLIC KEY")


def extract_pubkey_spki_from_key_pem(key_pem: bytes) -> bytes:
    """Extract canonical DER SubjectPublicKeyInfo from a private key PEM via OpenSSL."""
    pub_pem = _run_openssl(["pkey", "-pubout", "-passin", "pass:"], input_bytes=key_pem)
    return pem_to_der(pub_pem, "PUBLIC KEY")


def verify_cert_signed_by_ca_pem(ca_pem: bytes, cert_pem: bytes, label: str) -> None:
    """Verify `cert_pem` chains strictly to `ca_pem` without consulting system trust stores."""
    with tempfile.TemporaryDirectory(prefix="hw-tls-verify-") as tmp:
        tmp_dir = Path(tmp)
        os.chmod(tmp_dir, 0o700)
        empty_capath = tmp_dir / "empty"
        empty_capath.mkdir(mode=0o700)
        ca_path = tmp_dir / "ca.pem"
        cert_path = tmp_dir / "cert.pem"
        ca_path.write_bytes(ca_pem)
        cert_path.write_bytes(cert_pem)
        env = {
            "PATH": os.environ.get("PATH", ""),
            "OPENSSL_CONF": "/dev/null",
            "SSL_CERT_FILE": str(ca_path),
            "SSL_CERT_DIR": str(empty_capath),
        }
        proc = subprocess.run(
            [
                "openssl",
                "verify",
                "-CAfile",
                str(ca_path),
                "-CApath",
                str(empty_capath),
                str(cert_path),
            ],
            capture_output=True,
            check=False,
            env=env,
        )
        if proc.returncode != 0:
            detail = (proc.stderr or proc.stdout).decode("utf-8", errors="replace").strip()
            raise offline.BackupError(
                f"B2 isolation violated: cert.pem for {label} failed CA verification against ca.pem "
                f"({detail or f'exit {proc.returncode}'})"
            )


def validate_new_tls_dir_for_restore(
    new_tls_dir: Path,
    publish_ids: list[int],
    receipt: dict,
    *,
    single_node_mode: bool,
) -> tuple[str, dict[int, Path]]:
    """Validates B2 new-CA isolation before publishing restored files (§4.3):
    - Rejects symlinks, source CA reuse, source leaf SPKI reuse, mixed CAs, ca.key inside
      identity dirs, unexpected files, mismatched key.pem/cert.pem public keys, certs not
      signed by ca.pem, and node/gateway SAN identity mismatch.
    - Returns `(new_ca_sha256, {node_id: identity_dir_path})`.
    """
    offline.require(
        not new_tls_dir.is_symlink() and new_tls_dir.is_dir(),
        "invalid --new-tls-dir: must be a real non-symlink directory",
    )
    resolved_root = new_tls_dir.resolve(strict=True)
    source_ca_sha = receipt["source_ca_sha256"]
    source_spkis = set(receipt["source_leaf_spki_sha256_by_node"].values())
    allowed_files = {"ca.pem", "cert.pem", "key.pem", "crl.pem"}

    shared_new_ca: str | None = None
    seen_new_spkis: set[str] = set()
    identity_dirs: dict[int, Path] = {}
    direct_single_node_dir = False

    def _validate_identity_dir(
        ident_dir: Path,
        *,
        label: str,
        expected_dns_name: str,
        node_id: int | None,
    ) -> None:
        nonlocal shared_new_ca
        offline.require(
            not ident_dir.is_symlink() and ident_dir.is_dir(),
            f"invalid {label} TLS directory",
        )
        names = set(os.listdir(ident_dir))
        offline.require("ca.key" not in names, f"refusing {label} TLS dir containing ca.key")
        offline.require(
            names <= allowed_files and {"ca.pem", "cert.pem", "key.pem"} <= names,
            f"{label} TLS directory must contain only ca.pem, cert.pem, key.pem (and optional crl.pem)",
        )
        for fname in sorted(names):
            fpath = ident_dir / fname
            offline.require(not fpath.is_symlink() and fpath.is_file(), f"invalid TLS file {fname}")

        ca_raw = read_regular_bytes(None, ident_dir / "ca.pem", max_bytes=65536, allow_hardlinks=True)
        cert_raw = read_regular_bytes(None, ident_dir / "cert.pem", max_bytes=65536, allow_hardlinks=True)
        key_raw = read_regular_bytes(None, ident_dir / "key.pem", max_bytes=65536, allow_hardlinks=True)
        ca_der = pem_to_der(ca_raw, "CERTIFICATE")
        cert_der = pem_to_der(cert_raw, "CERTIFICATE")
        offline.require(b"PRIVATE KEY-----" in key_raw, f"invalid private key PEM for {label}")
        offline.require(
            cert_der != ca_der,
            f"B2 isolation violated: cert.pem for {label} must be a leaf certificate, not ca.pem",
        )

        new_ca_sha = sha256_bytes(ca_der)
        offline.require(
            new_ca_sha != source_ca_sha,
            f"B2 isolation violated: --new-tls-dir {label} reuses source cluster CA fingerprint ({source_ca_sha})",
        )
        if shared_new_ca is None:
            shared_new_ca = new_ca_sha
        else:
            offline.require(
                shared_new_ca == new_ca_sha,
                f"B2 isolation violated: mixed CAs detected across restored identities ({label})",
            )

        # Verify exact byte-for-byte SPKI match between key.pem and cert.pem, and reject
        # any source leaf key reuse before publishing anything.
        cert_spki_der = extract_cert_spki_der(cert_der)
        openssl_cert_spki_der = extract_pubkey_spki_from_cert_pem(cert_raw)
        key_spki_der = extract_pubkey_spki_from_key_pem(key_raw)
        key_spki_sha = sha256_bytes(key_spki_der)
        offline.require(
            key_spki_sha not in source_spkis,
            f"B2 isolation violated: {label} key.pem reuses a source cluster leaf private key",
        )
        offline.require(
            cert_spki_der == openssl_cert_spki_der and key_spki_der == cert_spki_der,
            f"B2 isolation violated: {label} key.pem public key does not match cert.pem",
        )
        spki_sha = sha256_bytes(cert_spki_der)
        offline.require(
            spki_sha not in source_spkis,
            f"B2 isolation violated: {label} reuses a source cluster leaf public key",
        )
        offline.require(
            spki_sha not in seen_new_spkis,
            f"B2 isolation violated: duplicate leaf public key across identities ({label})",
        )
        seen_new_spkis.add(spki_sha)

        # Cryptographically verify cert.pem was issued by ca.pem.
        verify_cert_signed_by_ca_pem(ca_raw, cert_raw, label)

        # Verify leaf cert carries expected DNS identity and no sibling cluster identity.
        expected_dns = expected_dns_name.encode("ascii")
        offline.require(
            expected_dns in cert_der,
            f"B2 isolation violated: cert.pem for {label} does not name {expected_dns_name}",
        )
        if node_id is not None:
            offline.require(
                b"gateway.hourwing" not in cert_der,
                f"B2 isolation violated: cert.pem for {label} names gateway.hourwing",
            )
            for other_id in range(1, 33):
                if other_id != node_id:
                    other_dns = f"node-{other_id}.hourwing".encode("ascii")
                    offline.require(
                        other_dns not in cert_der,
                        f"B2 isolation violated: cert.pem for {label} names another node ({other_id})",
                    )
        else:
            for other_id in range(1, 33):
                other_dns = f"node-{other_id}.hourwing".encode("ascii")
                offline.require(
                    other_dns not in cert_der,
                    f"B2 isolation violated: cert.pem for {label} names node-{other_id}.hourwing",
                )

    for nid in publish_ids:
        sub = resolved_root / f"node-{nid}"
        if sub.exists() or sub.is_symlink():
            ident_dir = sub
        elif single_node_mode and len(publish_ids) == 1 and (resolved_root / "cert.pem").is_file():
            ident_dir = resolved_root
            direct_single_node_dir = True
        else:
            raise offline.BackupError(
                f"--new-tls-dir is missing identity directory for node-{nid}; issue a fresh CA with `hourwing cert --out NEW_CA --nodes H`"
            )

        _validate_identity_dir(
            ident_dir,
            label=f"node-{nid}",
            expected_dns_name=f"node-{nid}.hourwing",
            node_id=nid,
        )
        identity_dirs[nid] = ident_dir

    if not direct_single_node_dir:
        gw_dir = resolved_root / "gateway"
        if gw_dir.exists() or gw_dir.is_symlink():
            _validate_identity_dir(
                gw_dir,
                label="gateway",
                expected_dns_name="gateway.hourwing",
                node_id=None,
            )

    offline.require(shared_new_ca is not None, "no TLS identities validated")
    return shared_new_ca, identity_dirs


def cmd_assemble(args: argparse.Namespace) -> int:
    node_dirs = parse_node_dir_specs(args.node_dir)
    forbidden = [args.backup] + list(node_dirs.values())
    hourwing_bin = resolve_hourwing_bin(args.hourwing_bin, forbidden)
    cut_id, checksum, files, total_bytes = assemble_v2_bundle(
        receipt_path=args.receipt,
        receipt_sha256=args.receipt_sha256,
        node_dirs=node_dirs,
        config_path=args.config,
        backup_path=args.backup,
        hourwing_bin=hourwing_bin,
        tls_dir=args.tls_dir,
    )
    print(f"assemble OK cut={cut_id} files={files} bytes={total_bytes} sha256={checksum}")
    return 0


def cmd_verify(args: argparse.Namespace) -> int:
    offline.require(not args.backup.is_symlink(), "expected a real backup directory")
    backup_path = args.backup.resolve(strict=True)
    with offline.directory(None, backup_path, private=True) as bundle_fd:
        fmt = peek_bundle_format(bundle_fd)
        if fmt == FORMAT_V1:
            offline.require(
                args.legacy_integrity_only,
                "legacy hourwing-online-v1 bundle is rejected by default; pass --legacy-integrity-only for file-integrity check only (not V2 cut proof)",
            )
            digest, files, total_bytes = verify_legacy_v1_bundle(bundle_fd, expected=args.sha256)
            print(
                f"verify LEGACY-INTEGRITY-ONLY (file integrity only, no V2 cut proof) "
                f"files={files} bytes={total_bytes} sha256={digest}"
            )
            return 0
        offline.require(fmt == FORMAT_V2, f"unsupported backup format: {fmt}")
        offline.require(
            args.sha256 is not None,
            "V2 verify requires --sha256 <expected_bundle_digest>",
        )
        hourwing_bin = resolve_hourwing_bin(args.hourwing_bin, [backup_path])
        _, _, (digest, files, total_bytes) = verify_v2_bundle(
            backup_path, bundle_fd, args.sha256, hourwing_bin=hourwing_bin
        )
        print(f"verify OK format={FORMAT_V2} files={files} bytes={total_bytes} sha256={digest}")
        return 0


def _cleanup_snapshots(
    url: str, token: str | None, transport: dict, receipt: dict, nodes: list[dict],
) -> dict:
    payload = {
        "cut_id": receipt["cut_id"],
        "attempt": receipt["attempt"],
        "nodes": [
            {"node_id": n["node_id"], "nonce": n["owner"]["nonce"]}
            for n in nodes
        ],
    }
    return post_json(url, "/api/v1/cluster/backup/v2/cleanup", payload, token, **transport)


def cmd_cleanup(args: argparse.Namespace) -> int:
    transport = _transport_options(args)
    token = load_bearer_token(args.bearer_token_file)
    receipt_bytes, receipt, nodes = _load_verified_receipt(args.receipt, args.receipt_sha256)
    offline.require(not args.backup.is_symlink(), "expected a real backup directory")
    backup_path = args.backup.resolve(strict=True)
    hourwing_bin = resolve_hourwing_bin(args.hourwing_bin, [backup_path])
    with offline.directory(None, backup_path, private=True) as bundle_fd:
        verify_v2_bundle(backup_path, bundle_fd, args.sha256, hourwing_bin=hourwing_bin)
        with offline.directory(bundle_fd, "data", private=True) as data_fd:
            bundle_receipt_bytes = read_regular_bytes(data_fd, "cut-receipt.json", private=True)
            offline.require(
                sha256_bytes(bundle_receipt_bytes) == args.receipt_sha256
                and bundle_receipt_bytes == receipt_bytes,
                "bundle cut-receipt.json does not match --receipt / --receipt-sha256",
            )
    resp = _cleanup_snapshots(args.url, token, transport, receipt, nodes)
    print(f"cleanup OK cut={receipt['cut_id']} attempt={receipt['attempt']} nodes={len(resp.get('nodes', []))}")
    return 0


def _restore_node_ids(
    inspections: dict[int, dict], node: int | None,
) -> tuple[list[int], list[int], list[int]]:
    active_ids = sorted(inspections)
    founding_ids = sorted(int(k) for k in inspections[active_ids[0]]["genesis_peers"])
    if node is not None:
        offline.require(
            node in active_ids,
            f"--node {node} is not an active node in this backup (active={active_ids})",
        )
    return founding_ids, active_ids, active_ids if node is None else [node]


def _removed_node_ids(data_fd: int, active_ids: list[int]) -> list[int]:
    # All inspections agree on K's catalog digest. A configured join address
    # alone cannot distinguish a retired ID from a future join.
    with offline.directory(data_fd, f"node-{active_ids[0]}", private=True) as node_fd:
        raft = read_regular_bytes(node_fd, "raft-state.json", private=True)
    removed = parse_json_strict(raft, "raft-state.json")["catalog"].get("removed_nodes", [])
    offline.require(
        isinstance(removed, list)
        and all(is_strict_int(n) and n > 0 and n not in active_ids for n in removed)
        and len(set(removed)) == len(removed),
        "invalid removed nodes",
    )
    return sorted(removed)


def cmd_restore_plan(args: argparse.Namespace) -> int:
    # Native tools and malformed metadata can include paths or private data in errors.
    failure = "restore-plan requires a complete V2 backup, matching --sha256 and trusted --hourwing-bin"
    try:
        offline.require(not args.backup.is_symlink(), "expected a real backup directory")
        backup_path = args.backup.resolve(strict=True)
        roots = [backup_path]
        if args.new_tls_dir is not None:
            roots.append(args.new_tls_dir)
        with offline.directory(None, backup_path, private=True) as bundle_fd:
            offline.require(peek_bundle_format(bundle_fd) == FORMAT_V2, "expected a V2 backup")
            receipt, inspections, (digest, _, _) = verify_v2_bundle(
                backup_path, bundle_fd, args.sha256,
                hourwing_bin=resolve_hourwing_bin(args.hourwing_bin, roots),
            )
            failure = f"--node must be an active node in this backup (active={sorted(inspections)})"
            founding, active, selected = _restore_node_ids(inspections, args.node)
            failure = "restore-plan could not validate the restore metadata"
            with offline.directory(bundle_fd, "data", private=True) as data_fd:
                merge_founding_cluster_meta(data_fd, founding, active)
                removed = _removed_node_ids(data_fd, active)
        if args.new_tls_dir is not None:
            failure = "restore-plan failed fresh CA and identity checks for --new-tls-dir"
            validate_new_tls_dir_for_restore(
                args.new_tls_dir, selected, receipt, single_node_mode=(args.node is not None),
            )
    except (offline.BackupError, ValueError, TypeError, AttributeError, KeyError, RuntimeError):
        raise offline.BackupError(failure) from None

    # Each receipt total was matched against complete.json and the actual payload files.
    payload = {entry["node_id"]: entry["bytes"] for entry in receipt["nodes"]}
    print(json.dumps({
        "command": "restore-plan",
        "backup_format": FORMAT_V2,
        "cut_id": receipt["cut_id"],
        "sha256": digest,
        "founding_node_ids": founding,
        "active_node_ids": active,
        "removed_node_ids": removed,
        "selected_node_ids": selected,
        "payload_bytes_by_node": payload,
        "selected_payload_bytes": sum(payload[n] for n in selected),
        "additional_space_required_bytes": None,
        "space_verified": False,
        "restore_requires": {
            "--isolation": ["source-stopped", "isolated-network"],
            "--new-tls-dir": "fresh independent CA and new identities for selected nodes",
            "--out": "new destination directory",
        },
        "new_tls_checked": args.new_tls_dir is not None,
        "isolation_verified": False,
        "restore_performed": False,
    }, indent=2, sort_keys=True))
    return 0


def cmd_restore(args: argparse.Namespace) -> int:
    offline.require(
        args.isolation in ("source-stopped", "isolated-network"),
        "B2 restore requires --isolation source-stopped|isolated-network",
    )
    offline.require(
        args.new_tls_dir is not None,
        "B2 restore requires --new-tls-dir pointing to a fresh independent CA",
    )
    offline.require(not args.backup.is_symlink(), "expected a real backup directory")
    backup_path = args.backup.resolve(strict=True)
    check_no_alias_or_nesting([backup_path, args.new_tls_dir], args.out)
    hourwing_bin = resolve_hourwing_bin(args.hourwing_bin, [backup_path, args.out, args.new_tls_dir])

    with offline.directory(None, backup_path, private=True) as bundle_fd:
        fmt = peek_bundle_format(bundle_fd)
        offline.require(
            fmt == FORMAT_V2,
            f"refusing restore of non-V2 backup format '{fmt}'; only {FORMAT_V2} bundles may be restored",
        )
        receipt, inspections, (digest, files, total_bytes) = verify_v2_bundle(
            backup_path, bundle_fd, args.sha256, hourwing_bin=hourwing_bin
        )
        founding_ids, active_ids, publish_ids = _restore_node_ids(inspections, args.node)

        # B2 technical isolation: validate fresh independent CA + per-node identities BEFORE staging.
        new_ca_sha256, tls_ident_dirs = validate_new_tls_dir_for_restore(
            args.new_tls_dir,
            publish_ids,
            receipt,
            single_node_mode=(args.node is not None),
        )

        with offline.directory(bundle_fd, "data", private=True) as data_fd:
            derived_meta_bytes, derived_manifest = merge_founding_cluster_meta(
                data_fd, founding_ids, active_ids
            )
            derived_manifest["isolation"] = args.isolation
            derived_manifest["source_ca_sha256"] = receipt["source_ca_sha256"]
            derived_manifest["new_ca_sha256"] = new_ca_sha256
            derived_manifest["published_nodes"] = publish_ids
            cluster_cfg_bytes = read_regular_bytes(data_fd, "cluster.json", private=True)

            with offline.staging(backup_path, args.out) as target_fd:
                with offline.regular(target_fd, "cluster.json", create=True) as out_cfg:
                    out_cfg.write(cluster_cfg_bytes)
                derived_manifest_bytes = (
                    json.dumps(derived_manifest, sort_keys=True, indent=2) + "\n"
                ).encode("utf-8")
                with offline.regular(target_fd, "derived-metadata-manifest.json", create=True) as out_dm:
                    out_dm.write(derived_manifest_bytes)
                with offline.directory(target_fd, "tls", create=True) as tls_out_fd:
                    for nid in publish_ids:
                        ident_src = tls_ident_dirs[nid]
                        with offline.directory(tls_out_fd, f"node-{nid}", create=True) as dst_tls_node:
                            for fname in ("ca.pem", "cert.pem", "key.pem", "crl.pem"):
                                src_f = ident_src / fname
                                if not src_f.exists():
                                    continue
                                raw = read_regular_bytes(None, src_f, max_bytes=65536, allow_hardlinks=True)
                                with offline.regular(dst_tls_node, fname, create=True) as tw:
                                    tw.write(raw)
                for nid in publish_ids:
                    with offline.directory(data_fd, f"node-{nid}", private=True) as src_node, \
                            offline.directory(target_fd, f"node-{nid}", create=True) as dst_node:
                        for name in sorted(os.listdir(src_node)):
                            if name == "cluster_meta.json" and nid in founding_ids and derived_meta_bytes is not None:
                                continue
                            info = os.stat(name, dir_fd=src_node, follow_symlinks=False)
                            if stat.S_ISDIR(info.st_mode):
                                with offline.directory(src_node, name, private=True) as cs, \
                                        offline.directory(dst_node, name, create=True) as cd:
                                    copy_tree_regular(cs, cd, require_private=True, allow_hardlinks=False)
                            else:
                                offline.require(stat.S_ISREG(info.st_mode), "expected regular file")
                                raw = read_regular_bytes(src_node, name, private=True)
                                with offline.regular(dst_node, name, create=True) as w:
                                    w.write(raw)
                        if nid in founding_ids and derived_meta_bytes is not None:
                            with offline.regular(dst_node, "cluster_meta.json", create=True) as mw:
                                mw.write(derived_meta_bytes)

    mode = f"node={args.node}" if args.node is not None else f"nodes={len(publish_ids)}"
    print(
        f"restore OK {mode} isolation={args.isolation} new_ca={new_ca_sha256[:12]} "
        f"cut={receipt['cut_id']} files={files} bytes={total_bytes} sha256={digest}"
    )
    return 0


def create_online_backup(args: argparse.Namespace) -> tuple[str, str, int, int]:
    offline.require(not args.config.is_symlink() and args.config.is_file(), "invalid --config file")
    snapshot_root = None
    if getattr(args, "snapshot_root", None) is not None:
        offline.require(not args.snapshot_root.is_symlink(), "invalid --snapshot-root symlink")
        snapshot_root = args.snapshot_root.resolve(strict=True)
        offline.require(snapshot_root.is_dir(), "invalid --snapshot-root directory")

    transport = _transport_options(args)
    token = load_bearer_token(args.bearer_token_file)
    receipt, nodes = _cut_and_wait(args, token, transport, default_wait_ms=CREATE_WAIT_MS)

    node_dirs: dict[int, Path] = {}
    for node_entry in nodes:
        nid = node_entry["node_id"]
        snap_path = Path(node_entry["snapshot_dir"])
        offline.require(
            not snap_path.is_symlink() and snap_path.is_dir(),
            f"snapshot_dir for node-{nid} is not reachable locally",
        )
        resolved = snap_path.resolve(strict=True)
        if snapshot_root is not None:
            offline.require(
                snapshot_root in resolved.parents,
                f"remote snapshot_dir for node-{nid} escapes trusted --snapshot-root",
            )
        node_dirs[nid] = resolved

    hourwing_bin = resolve_hourwing_bin(
        getattr(args, "hourwing_bin", None),
        [args.backup] + list(node_dirs.values()),
    )
    receipt_bytes = (json.dumps(receipt, sort_keys=True, indent=2) + "\n").encode("utf-8")
    receipt_sha256 = sha256_bytes(receipt_bytes)

    with tempfile.TemporaryDirectory() as tmp:
        receipt_tmp = Path(tmp) / "cut.json"
        write_private_file_atomic(receipt_tmp, receipt_bytes)
        cut_id, checksum, files, total_bytes = assemble_v2_bundle(
            receipt_path=receipt_tmp,
            receipt_sha256=receipt_sha256,
            node_dirs=node_dirs,
            config_path=args.config,
            backup_path=args.backup,
            hourwing_bin=hourwing_bin,
            tls_dir=getattr(args, "tls_dir", None),
        )

    # Secondary verification on published bundle before triggering cleanup.
    published = args.backup.resolve(strict=True)
    with offline.directory(None, published, private=True) as pub_fd:
        verify_v2_bundle(published, pub_fd, checksum, hourwing_bin=hourwing_bin)

    if not args.keep_node_snapshots:
        try:
            _cleanup_snapshots(args.url, token, transport, receipt, nodes)
        except offline.BackupError as cleanup_err:
            raise offline.BackupError(
                f"bundle published and verified (cut={cut_id} sha256={checksum} path={published}), "
                f"but temporary node snapshot cleanup failed: {cleanup_err}. "
                f"Retry online.py cleanup with the same connection options, --backup {published} "
                f"--sha256 {checksum} --receipt {published / 'data' / 'cut-receipt.json'} "
                f"--receipt-sha256 {receipt_sha256}"
            ) from None
    return cut_id, checksum, files, total_bytes


def _add_connection_options(parser: argparse.ArgumentParser, *, wait_ms: int | None = None) -> None:
    parser.add_argument("--url", required=True, help="Node or gateway HTTP(S) URL")
    parser.add_argument("--bearer-token-file", type=Path, default=None)
    parser.add_argument("--ca-file", type=Path, help="PEM CA bundle for the HTTPS endpoint (default: system trust)")
    if wait_ms is not None:
        parser.add_argument("--cut-id", default=None, help="Optional explicit cut identifier")
        parser.add_argument(
            "--wait-ms", type=int, default=wait_ms,
            help=f"Initial server wait, 0..{MAX_WAIT_MS} ms (default: {wait_ms}). Use 0 to poll asynchronously.",
        )
        parser.add_argument(
            "--timeout", type=int, default=300,
            help="Seconds to poll Finalize after a pending response (default: 300)",
        )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    commands = parser.add_subparsers(dest="command", required=True)

    p_cut = commands.add_parser("cut", allow_abbrev=False)
    _add_connection_options(p_cut, wait_ms=CUT_WAIT_MS)
    p_cut.add_argument("--receipt", required=True, type=Path, help="New file path to save V2 cut receipt")

    p_export = commands.add_parser("export-node", allow_abbrev=False)
    p_export.add_argument("--receipt", required=True, type=Path, help="V2 cut receipt JSON path")
    p_export.add_argument("--receipt-sha256", required=True, help="Independent expected SHA-256 of receipt")
    p_export.add_argument("--node", required=True, type=int, help="Storage node ID")
    p_export.add_argument("--snapshot", required=True, type=Path, help="Local backups-v2/<cut_id> directory")
    p_export.add_argument("--out", required=True, type=Path, help="New local export output directory")

    p_assemble = commands.add_parser("assemble", allow_abbrev=False)
    p_assemble.add_argument("--receipt", required=True, type=Path, help="V2 cut receipt JSON path")
    p_assemble.add_argument("--receipt-sha256", required=True, help="Independent expected SHA-256 of receipt")
    p_assemble.add_argument("--node-dir", required=True, action="append", help="Mapping ID=PATH (repeatable)")
    p_assemble.add_argument("--config", required=True, type=Path, help="Path to cluster.json")
    p_assemble.add_argument("--tls-dir", type=Path, default=None, help="Optional public CA dir for fingerprint check only")
    p_assemble.add_argument("--backup", required=True, type=Path, help="New V2 backup bundle directory")
    p_assemble.add_argument("--hourwing-bin", type=Path, default=None, help="Trusted hourwing binary for backup-inspect")

    p_create = commands.add_parser("create", allow_abbrev=False)
    _add_connection_options(p_create, wait_ms=CREATE_WAIT_MS)
    p_create.add_argument("--config", required=True, type=Path, help="Path to cluster.json")
    p_create.add_argument("--tls-dir", type=Path, default=None, help="Optional public CA dir for fingerprint check only")
    p_create.add_argument("--backup", required=True, type=Path, help="New backup bundle directory")
    p_create.add_argument("--snapshot-root", type=Path, default=None, help="Trusted local root constraining snapshot_dir")
    p_create.add_argument("--hourwing-bin", type=Path, default=None, help="Trusted hourwing binary for backup-inspect")
    p_create.add_argument(
        "--keep-node-snapshots",
        action="store_true",
        help="Keep temporary per-node snapshot directories after bundling",
    )

    p_verify = commands.add_parser("verify", allow_abbrev=False)
    p_verify.add_argument("--backup", required=True, type=Path, help="Backup bundle directory")
    p_verify.add_argument("--sha256", default=None, help="Expected bundle SHA-256 digest (required for V2)")
    p_verify.add_argument("--hourwing-bin", type=Path, default=None, help="Trusted hourwing binary for backup-inspect")
    p_verify.add_argument(
        "--legacy-integrity-only",
        action="store_true",
        help="Allow verifying legacy hourwing-online-v1 file integrity only (not V2 cut proof)",
    )

    p_cleanup = commands.add_parser("cleanup", allow_abbrev=False)
    _add_connection_options(p_cleanup)
    p_cleanup.add_argument("--receipt", required=True, type=Path, help="V2 cut receipt JSON path")
    p_cleanup.add_argument("--receipt-sha256", required=True, help="Independent expected SHA-256 of receipt")
    p_cleanup.add_argument("--backup", required=True, type=Path, help="Published V2 backup bundle directory")
    p_cleanup.add_argument("--sha256", required=True, help="Expected V2 bundle SHA-256 digest")
    p_cleanup.add_argument("--hourwing-bin", type=Path, default=None, help="Trusted hourwing binary for backup-inspect")

    p_plan = commands.add_parser(
        "restore-plan", allow_abbrev=False,
        description="Verify the whole V2 backup offline and print a JSON plan without restoring. "
                    "Payload bytes exclude extra space needed for restore (unknown, reported as null). "
                    "Operational isolation must be confirmed separately at restore time.",
    )
    p_plan.add_argument("--backup", required=True, type=Path, help="V2 backup bundle directory")
    p_plan.add_argument("--sha256", required=True, help="Independent expected V2 bundle SHA-256 digest")
    p_plan.add_argument("--node", type=int, help="Plan for one original active node ID (default: all active nodes)")
    p_plan.add_argument("--new-tls-dir", type=Path, help="Optionally check fresh CA and selected node identities")
    p_plan.add_argument("--hourwing-bin", type=Path, help="Trusted hourwing binary for backup-inspect")

    p_restore = commands.add_parser("restore", allow_abbrev=False)
    p_restore.add_argument("--backup", required=True, type=Path, help="V2 backup bundle directory")
    p_restore.add_argument("--out", required=True, type=Path, help="New destination directory")
    p_restore.add_argument("--sha256", required=True, help="Expected V2 bundle SHA-256 digest")
    p_restore.add_argument(
        "--isolation",
        required=True,
        choices=("source-stopped", "isolated-network"),
        help="Explicit B2 isolation confirmation (source cluster stopped or isolated network)",
    )
    p_restore.add_argument(
        "--new-tls-dir",
        required=True,
        type=Path,
        help="Fresh peer TLS directory issued from a new independent CA (never source CA)",
    )
    p_restore.add_argument("--node", type=int, default=None, help="Optional single active node ID to publish")
    p_restore.add_argument("--hourwing-bin", type=Path, default=None, help="Trusted hourwing binary for backup-inspect")
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        if args.command == "cut":
            return cmd_cut(args)
        if args.command == "export-node":
            return cmd_export_node(args)
        if args.command == "assemble":
            return cmd_assemble(args)
        if args.command == "create":
            cut_id, digest, files, total_bytes = create_online_backup(args)
            print(f"create OK cut={cut_id} files={files} bytes={total_bytes} sha256={digest}")
            return 0
        if args.command == "verify":
            return cmd_verify(args)
        if args.command == "cleanup":
            return cmd_cleanup(args)
        if args.command == "restore-plan":
            return cmd_restore_plan(args)
        if args.command == "restore":
            return cmd_restore(args)
        raise offline.BackupError(f"unknown command: {args.command}")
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

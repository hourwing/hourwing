#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Offline, directory-based backups of a stopped, one-host Hourwing supervisor."""

from __future__ import annotations

import argparse
import codecs
from contextlib import ExitStack, contextmanager, nullcontext
import ctypes
import errno
import fcntl
import hashlib
import ipaddress
import json
import os
from pathlib import Path
import re
import secrets
import stat
import struct
import subprocess
import sys


BACKUP_FORMAT = "hourwing-managed-offline-v1"


class BackupError(Exception):
    """Only constant, operator-safe messages may reach the terminal."""


def require(condition, message):
    if not condition:
        raise BackupError(message)


def check_private(info):
    require(info.st_uid == os.geteuid() and not info.st_mode & 0o077,
            "expected owner-only permissions and ownership by this user")


@contextmanager
def directory(parent, name, *, create=False, private=False):
    if create:
        os.mkdir(name, 0o700, dir_fd=parent)
    fd = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent)
    try:
        if private:
            check_private(os.fstat(fd))
        yield fd
        if create:
            os.fsync(fd)
    finally:
        os.close(fd)


@contextmanager
def regular(parent, name, *, create=False, private=False, membership=False):
    # Only membership.lock can legitimately be absent on a stopped source.
    flags = os.O_NOFOLLOW | os.O_NONBLOCK
    if create:
        flags |= os.O_WRONLY | os.O_CREAT | os.O_EXCL
    else:
        try:
            info = os.stat(name, dir_fd=parent, follow_symlinks=False)
            require(stat.S_ISREG(info.st_mode), "expected a regular file")
        except FileNotFoundError:
            if not membership:
                raise
            flags |= os.O_CREAT
    fd = os.open(name, flags, 0o600, dir_fd=parent)
    with os.fdopen(fd, "wb" if create else "rb") as stream:
        info = os.fstat(fd)
        require(stat.S_ISREG(info.st_mode) and info.st_nlink == 1,
                "links and special files are unsupported")
        if private:
            check_private(info)
        yield stream
        if create:
            stream.flush()
            os.fsync(fd)


def lock(stack, parent, name, *, membership=False):
    stream = stack.enter_context(regular(parent, name, membership=membership))
    try:
        fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        raise BackupError("cluster lock busy, stop the supervisor, joins and all nodes") from None
    require(os.fstat(stream.fileno()).st_size == 0, "unexpected lock file contents")


def small_file(parent, name):
    with regular(parent, name) as stream:
        data = stream.read(65537)
        require(0 < len(data) <= 65536, "invalid managed metadata size")
        return data


def unique_object(pairs):
    result = dict(pairs)
    require(len(result) == len(pairs), "duplicate field in managed metadata")
    return result


def metadata(parent, name):
    return json.loads(small_file(parent, name).decode("utf-8"), object_pairs_hook=unique_object)


def socket_address(value):
    address, _, port = value.rpartition(":")
    ip = ipaddress.ip_address(address.strip("[]"))
    require("%" not in address and address == (f"[{ip}]" if ip.version == 6 else str(ip)) and
            1 <= int(port) <= 65535 and str(int(port)) == port, "invalid managed address")
    return ip, int(port)


def check_settings(host):
    # managed::Settings reserves one gateway and six storage slots, even before joins.
    percent, limit = host["memory_percent"], host.get("memory_mib")
    require(type(percent) is int and 1 <= percent <= 90 and
            (limit is None or type(limit) is int and 7 * 16 <= limit < 1 << 44),
            "invalid memory settings, an explicit budget must allow at least 112 MiB")
    retention = host.get("retention")
    if retention is not None:
        require(isinstance(retention, str), "invalid retention duration")
        units = {"ms": 1, "s": 1000, "m": 60000, "h": 3600000, "d": 86400000, "w": 604800000}
        match = re.fullmatch(r"([0-9]+)(ms|s|m|h|d|w)", retention.strip())
        require(match, "invalid retention duration")
        digits = match[1].lstrip("0")
        require(0 < len(digits) <= 19 and int(digits) * units[match[2]] < 1 << 63,
                "retention must fit a positive signed 64-bit millisecond duration")
    tenant = host.get("wide_tenant")
    if tenant is not None:
        require(isinstance(tenant, str), "invalid wide tenant route key")
        segments = tenant.split(":")
        require(len(tenant) <= 128 and len(segments) <= 2 and
                segments[0].lower() not in ("default", "platform") and
                all(re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}", part)
                    and ".." not in part and not part.endswith(".") for part in segments),
                "invalid wide tenant route key")


def topology(root, state):
    """Mirror managed::Settings::genesis and local_nodes, including local joins."""
    host = metadata(state, "host.json")
    config = metadata(state, "cluster.json")
    cluster = metadata(root, "initialized.json")
    require(isinstance(cluster, str) and cluster.strip() and host["cluster"] == cluster,
            "inconsistent host receipt")
    require(set(host) <= {"cluster", "listen", "first_peer", "tablets", "retention",
                          "memory_percent", "memory_mib", "wide_tenant"},
            "unrecognized host settings")
    check_settings(host)
    tablets = host["tablets"]
    require(type(tablets) is int and 8 <= tablets <= 4096 and not tablets & (tablets - 1),
            "invalid tablet count")
    listen, port = socket_address(host["listen"])
    ip, base = socket_address(host["first_peer"])
    require(listen.is_loopback and (ip != listen or port not in range(base, base + 6)),
            "invalid gateway listener")
    # Rust accepts RFC 1918 and IPv6 unique-local, a narrower set than ipaddress.is_private.
    private = any(ip in ipaddress.ip_network(net) for net in
                  ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16", "fc00::/7"))
    require((ip.is_loopback or private) and base <= 65530,
            "invalid managed peer address")
    joins = config.get("join_peers", {})
    require(isinstance(joins, dict) and len(joins) <= 3, "invalid local membership")
    nodes = range(1, 4 + len(joins))
    address = host["first_peer"].rpartition(":")[0]
    peers = {str(i): f"{address}:{base + i - 1}" for i in range(1, 4)}
    expected = {str(i): f"{address}:{base + i - 1}" for i in range(4, nodes.stop)}
    require(joins == expected, "only local, consecutive storage joins are supported")

    # DiskIdentity omits the operational settings and the append-only join list.
    identity = {"cluster": cluster, "tablets": tablets, "peers": peers}
    if host.get("wide_tenant") is not None:
        identity["route_key_shared_k"] = {host["wide_tenant"]: 32}
    genesis = dict(identity, self_monitoring=True)
    if host.get("retention") is not None:
        genesis["retention_period"] = host["retention"]
    if joins:
        genesis["join_peers"] = joins
    require(config == genesis and config["self_monitoring"] is True and
            type(config["tablets"]) is int, "cluster manifest differs from managed settings")
    return nodes, identity, joins


RAFT_CHUNK = 256 * 1024
SUPPORTED_CLUSTER_VERSIONS = (1,)


def is_raft_field(outer, tail, key_literal, name):
    if key_literal is None:
        return False
    prefix = ("".join(outer) + tail).rstrip(" \t\r\n")
    if not prefix.endswith(":"):
        return False
    before_colon = prefix[:-1].rstrip(" \t\r\n")
    if not before_colon.endswith(key_literal):
        return False
    before_key = before_colon[:-len(key_literal)].rstrip(" \t\r\n")
    if not before_key or before_key[-1] not in "{,":
        return False
    try:
        return json.loads(key_literal) == name
    except ValueError:
        return False


def raft_envelope(stream, *, wal=False):
    """Keep the legacy envelope or WAL header. Rust validates the embedded checkpoint."""
    outer, expected = [], []
    size = 0
    quoted = False
    escaped_at = -1
    in_catalog = False
    in_checkpoint = False
    key_chunks = None
    key_start = 0
    key_len = 0
    last_top_key = None
    chunks = iter(lambda: stream.read(RAFT_CHUNK), b"")
    for chunk in codecs.iterdecode(chunks, "utf-8"):
        start = 0
        for match in re.finditer(r'["\\{}\[\]\x00-\x1f]', chunk):
            char, pos = match[0], match.start()
            if pos == escaped_at:
                continue
            if char == '"':
                quoted = not quoted
                if len(expected) == 1 and not in_catalog:
                    if in_checkpoint:
                        in_checkpoint = False
                        start = pos
                    elif quoted and wal and is_raft_field(
                            outer, chunk[start:pos], last_top_key, "checkpoint"):
                        outer.append(chunk[start:pos + 1])
                        size += pos + 1 - start
                        last_top_key = None
                        in_checkpoint = True
                    elif quoted:
                        key_chunks, key_start, key_len = [], pos, 0
                    elif key_chunks is not None:
                        part = chunk[key_start:pos + 1]
                        if key_len + len(part) <= 64:
                            key_chunks.append(part)
                            last_top_key = "".join(key_chunks)
                        else:
                            last_top_key = None
                        key_chunks = None
            elif quoted:
                require(char >= " ", "invalid Raft string")
                if char == "\\":
                    escaped_at = pos + 1
            elif char in "{[":
                require(len(expected) < 128, "excessive Raft nesting")
                expected.append("}" if char == "{" else "]")
                if len(expected) == 2:
                    if char == "{" and is_raft_field(outer, chunk[start:pos], last_top_key, "catalog"):
                        in_catalog = True
                    else:
                        outer.append(chunk[start:pos + 1])
                        size += pos + 1 - start
                    last_top_key = None
                elif in_catalog and len(expected) == 3:
                    outer.append(chunk[start:pos + 1])
                    size += pos + 1 - start
            elif char in "}]":
                require(expected and expected.pop() == char, "unbalanced Raft state")
                if in_catalog:
                    if len(expected) == 2:
                        start = pos
                    elif len(expected) == 1:
                        in_catalog = False
                elif len(expected) == 1:
                    start = pos
            else:
                require(char in "\t\r\n", "invalid Raft state")
        escaped_at = 0 if escaped_at == len(chunk) else -1
        if quoted and key_chunks is not None:
            part = chunk[key_start:]
            key_len += len(part)
            if key_len <= 64:
                key_chunks.append(part)
                key_start = 0
            else:
                key_chunks = None
                last_top_key = None
        keep = 2 if in_catalog else 1
        if len(expected) <= keep and not in_checkpoint:
            outer.append(chunk[start:])
            size += len(chunk) - start
        require(size <= 65536, "oversized Raft envelope")
    require(not expected and not quoted, "truncated Raft state")
    return "".join(outer)


def raft_json(stream, *, wal=False):
    # Small images get a full JSON parse. Large logs and snapshot arrays stay on disk.
    data = stream.read(RAFT_CHUNK)
    try:
        if len(data) == RAFT_CHUNK:
            stream.seek(0)
            text = raft_envelope(stream, wal=wal)
        else:
            text = data.decode("utf-8")
        return json.loads(text, object_pairs_hook=unique_object)
    except (ValueError, RecursionError):
        raise BackupError("invalid or truncated Raft JSON") from None


def check_raft(stream):
    check_raft_fields(raft_json(stream))


def check_raft_fields(state):
    require(isinstance(state, dict) and
            all(isinstance(state.get(key), dict) for key in ("log", "last_membership", "catalog")) and
            all(type(state.get(key)) is int and 0 <= state[key] < 1 << 64
                for key in ("snapshots_built", "snapshots_installed")),
            "missing or invalid Raft state fields")
    catalog = state["catalog"]
    if "cluster_version" in catalog:
        version = catalog["cluster_version"]
        require(type(version) is int and version in SUPPORTED_CLUSTER_VERSIONS,
                "unsupported or invalid Raft cluster_version")
    require(type(catalog.get("catalog_version")) is int and 0 <= catalog["catalog_version"] < 1 << 64 and
            isinstance(catalog.get("storage_nodes"), dict) and
            isinstance(catalog.get("tablets"), list),
            "missing or invalid Raft state fields")


RELEASE = b"0.1.0"
ARCHIVE_ERROR = "use the matching hourwing binary and offline.py from a verified native archive"
RAFT_CHANGED = "Raft files changed during backup or verification"


def run_checker(binary, option, expected, *, cwd=None):
    result = subprocess.run([binary, option], cwd=cwd, env={}, stdin=subprocess.DEVNULL,
                            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
    error = (ARCHIVE_ERROR if option == "--version" else
             "invalid Raft storage or incompatible hourwing binary")
    require(result.returncode == 0 and result.stdout == expected, error)


def archive_binary(root):
    # The operator verifies the archive. Never discover commands on PATH, in the
    # environment, or under the managed host or backup being examined.
    script = Path(__file__).resolve(strict=True)
    archive = script.parent.parent.parent
    require(script == archive / "tools/backup/offline.py" and
            not any(os.path.samefile(root, p) for p in (archive, *archive.parents)),
            ARCHIVE_ERROR)
    for path in (archive, archive / "tools", script.parent, script):
        info = path.lstat()
        require(info.st_uid in (0, os.geteuid()) and not info.st_mode & 0o022, ARCHIVE_ERROR)
    binary = archive / "hourwing"
    try:
        with regular(None, binary) as stream:
            info = os.fstat(stream.fileno())
            require(info.st_uid in (0, os.geteuid()) and not info.st_mode & 0o6022 and
                    os.access(binary, os.X_OK) and
                    stream.read(4) in (b"\x7fELF", b"\xcf\xfa\xed\xfe"), ARCHIVE_ERROR)
    except (OSError, BackupError):
        raise BackupError(ARCHIVE_ERROR) from None
    version = b"hourwing " + RELEASE + b" (peer protocol 1, cluster versions 1)\n"
    run_checker(binary, "--version", version, cwd=archive)
    return binary, fingerprint(info)


def inspect_raft(root, nodes):
    binary, identity = archive_binary(root)
    # Inherit the already locked directory, including on macOS where /dev/fd/N
    # cannot be used to traverse a directory. No path from the payload is an argument.
    with directory(None, ".") as saved:
        try:
            for node in nodes:
                require(fingerprint(binary.lstat()) == identity, ARCHIVE_ERROR)
                os.fchdir(node)
                run_checker(binary, "offline-raft-check", b"hourwing-offline-raft-v1 " + RELEASE + b"\n")
            require(fingerprint(binary.lstat()) == identity, ARCHIVE_ERROR)
        finally:
            os.fchdir(saved)


def raft_files(node, *, private):
    files = {".": fingerprint(os.fstat(node))}
    for name in os.listdir(node):
        lower = name.casefold()
        if lower not in ("raft-state.json", "raft-state.tmp") and not lower.startswith("raft-wal-"):
            continue
        info = os.stat(name, dir_fd=node, follow_symlinks=False)
        require(stat.S_ISREG(info.st_mode) and info.st_nlink == 1,
                "links and special files are unsupported")
        if private:
            check_private(info)
        files[name] = fingerprint(info)
    return files


def needs_raft_checker(node, files):
    segments = any(name.casefold().startswith("raft-wal-") for name in files)
    with regular(node, "raft-state.json") as stream:
        state = raft_json(stream, wal=segments)
    if isinstance(state, dict) and "hourwing_raft_wal" in state:
        version = state["hourwing_raft_wal"]
        generation = state.get("generation")
        require(type(version) is int and version == 1 and "catalog" not in state and
                isinstance(state.get("checkpoint"), str) and
                type(generation) is int and 0 < generation < 1 << 64, "unsupported Raft storage format")
        require(f"raft-wal-{generation:020d}.log" in files, "missing active Raft WAL segment")
        return True
    require(not segments,
            "legacy Raft state with WAL files, recover with the same build before backing up")
    check_raft_fields(state)
    return False


def crc_entry(value):
    # Reflected Castagnoli polynomial. The engine uses CRC32C, not zlib's CRC32.
    for _ in range(8):
        value = (value >> 1) ^ (0x82F63B78 if value & 1 else 0)
    return value


CRC_TABLE = tuple(map(crc_entry, range(256)))


def crc32c(data, previous=0):
    value = previous ^ 0xFFFFFFFF
    for byte in data:
        value = CRC_TABLE[(value ^ byte) & 255] ^ (value >> 8)
    return value ^ 0xFFFFFFFF


def check_v1(stream, header, size):
    # manifest.rs and codec::compress_framed_block. Leave zstd decoding to the engine.
    version, _, length, checksum, header_crc = struct.unpack_from("<IQIII", header, 8)
    require(crc32c(header[:28]) == header_crc and
            length == size - 32 and length > 12, "invalid V1 manifest header")
    require(version in (1, 2), "unsupported HWTBMAN1 manifest version")
    prefix = stream.read(8)
    require(len(prefix) == 8 and prefix[4:] == b"\x28\xb5\x2f\xfd" and
            6 <= int.from_bytes(prefix[:4], "little") <= 64 << 20,
            "invalid V1 manifest frame")
    frame_crc = crc32c(prefix)
    remaining = length - 12
    while remaining:
        chunk = stream.read(min(remaining, 256 * 1024))
        require(chunk, "truncated V1 manifest")
        frame_crc = crc32c(chunk, frame_crc)
        remaining -= len(chunk)
    trailer = stream.read(4)
    require(trailer == struct.pack("<I", frame_crc) and crc32c(trailer, frame_crc) == checksum,
            "invalid V1 manifest checksum")


def check_v2(store, stream, header, size):
    # manifest/v2.rs bounds both tables at 2^16 entries. Validate before allocating.
    generation, _, tablets, packs = struct.unpack_from("<QQII", header, 8)
    pack_start = 64 + 40 * tablets
    require(generation and tablets <= 65536 and 0 < packs <= 65536 and
            size == pack_start + 32 * packs + 4, "invalid V2 manifest header")
    root = memoryview(header + stream.read(size - 32))
    require(len(root) == size and crc32c(root[:-4]) == int.from_bytes(root[-4:], "little"),
            "invalid V2 manifest checksum")
    metadata_gen, metadata_id, offset, length = struct.unpack_from("<4Q", root, 32)
    require(metadata_gen == generation and offset == 0 and length > 53,
            "invalid V2 metadata reference")
    metadata_pack = (metadata_gen, metadata_id)
    lengths = {}
    for gen, ordinal, total, count in struct.iter_unpack("<4Q", root[pack_start:-4]):
        key = (gen, ordinal)
        require(0 < gen <= generation and ordinal and total and count and key not in lengths,
                "invalid V2 catalog pack")
        if key == metadata_pack:
            require(count == 1, "invalid V2 metadata pack")
        # Derive a single component from integer IDs, never accept an on-disk path.
        with regular(store, f"catalog-{gen:016x}-{ordinal:016x}.hwc") as pack:
            require(os.fstat(pack.fileno()).st_size == total and pack.read(8) == b"HWMCAT02",
                    "missing or invalid V2 catalog pack")
        lengths[key] = total
    require(length <= lengths.get(metadata_pack, 0), "missing or short V2 metadata pack")
    seen = set()
    for tablet, gen, ordinal, offset, length in struct.iter_unpack("<5Q", root[64:pack_start]):
        key = (gen, ordinal)
        require(tablet not in seen and key != metadata_pack and length > 53 and
                offset + length <= lengths.get(key, 0), "invalid V2 tablet reference")
        seen.add(tablet)


def check_manifest(store, stream):
    size = os.fstat(stream.fileno()).st_size
    header = stream.read(32)
    require(len(header) == 32, "truncated tablet manifest")
    if header[:8] == b"HWTBMAN1":
        check_v1(stream, header, size)
    else:
        require(header[:8] == b"HWTBMAN2", "invalid tablet manifest")
        check_v2(store, stream, header, size)


BOOTSTRAP_ERROR = (
    "bootstrap or genesis marker present. Do not delete it or start a backup. "
    "Keep writes paused, restart the original managed host to finish enrollment, "
    "check health, stop it cleanly and create a fresh backup"
)


def check_node(node, number, identity, joins):
    require(small_file(node, "tablet-enrolled") == b"hourwing-tablet-v1\n",
            "invalid tablet enrollment")
    disk = metadata(node, "tablet-identity.json")
    require(type(disk["format"]) is int and disk["format"] == 1 and
            type(disk["node"]) is int and disk["node"] == number and disk["manifest"] == identity,
            "node identity differs from managed topology")
    names = os.listdir(node)
    require("tablet-genesis-pending" not in names, BOOTSTRAP_ERROR)
    if joins or "tablet-joins.json" in names:
        require(metadata(node, "tablet-joins.json") == joins, "unfinished or inconsistent join")
    with directory(node, f"node-{number}") as store, regular(store, "MANIFEST") as manifest:
        check_manifest(store, manifest)


def check_tls(state):
    with directory(state, "tls", private=True) as tls:
        ca = small_file(tls, "ca.pem")
        small_file(tls, "ca.key")
        # The supervisor pre-provisions identities for future local joins too.
        for name in ["gateway", *(f"node-{i}" for i in range(1, 7))]:
            with directory(tls, name, private=True) as peer:
                require(small_file(peer, "ca.pem") == ca, "inconsistent TLS authorities")
                small_file(peer, "cert.pem")
                small_file(peer, "key.pem")


def has_entry(parent, name):
    try:
        os.stat(name, dir_fd=parent, follow_symlinks=False)
        return True
    except FileNotFoundError:
        return False


def refuse_single_node(state, names):
    if "cluster.json" in names:
        config = metadata(state, "cluster.json")
        if (isinstance(config, dict) and isinstance(config.get("peers"), dict) and
                len(config["peers"]) == 1):
            raise BackupError(
                "single-node directories are not supported by managed-host offline backup")


@contextmanager
def managed(root, *, source=False):
    # Keep all descriptors open through the copy, verification and publication.
    with ExitStack() as stack:
        require(set(os.listdir(root)) == {"host.lock", "initialized.json", "state"},
                "expected a dedicated, initialized managed host directory")
        lock(stack, root, "host.lock")
        state = stack.enter_context(directory(root, "state", private=True))
        has_membership_lock = has_entry(state, "membership.lock")
        if has_membership_lock or not source:
            lock(stack, state, "membership.lock")
        names = set(os.listdir(state))
        require(not any(re.fullmatch(r"bootstrap-[0-9]+\.json", name) for name in names),
                BOOTSTRAP_ERROR)
        if "host.json" not in names:
            refuse_single_node(state, names)
            raise BackupError("missing managed host settings")
        require("cluster.json" in names, "missing managed cluster manifest")
        nodes, identity, joins = topology(root, state)
        expected = {"host.json", "cluster.json", "tls"}
        if has_membership_lock or not source:
            expected.add("membership.lock")
        expected.update(f"node-{i}" for i in nodes)
        require(names == expected, "missing or unexpected state or nonlocal node")
        locked = {}
        for number in nodes:
            node = stack.enter_context(directory(state, f"node-{number}", private=True))
            lock(stack, node, "tablet-process.lock")
            locked[number] = node, raft_files(node, private=not source)

        def unchanged():
            # Bind the decoder's input to the inventory, including replacements
            # between the two reads. The locks remain held through publication.
            require(os.path.samestat(os.stat("state", dir_fd=root, follow_symlinks=False),
                                     os.fstat(state)), RAFT_CHANGED)
            for number, (node, files) in locked.items():
                current = os.stat(f"node-{number}", dir_fd=state, follow_symlinks=False)
                require(os.path.samestat(current, os.fstat(node)) and
                        raft_files(node, private=not source) == files, RAFT_CHANGED)

        wal_nodes = []
        for number, (node, files) in locked.items():
            check_node(node, number, identity, joins)
            if needs_raft_checker(node, files):
                wal_nodes.append(node)
        check_tls(state)
        if wal_nodes:
            inspect_raft(root, wal_nodes)
        unchanged()
        if source and not has_membership_lock:
            lock(stack, state, "membership.lock", membership=True)
            names = set(os.listdir(state))
            require(not any(re.fullmatch(r"bootstrap-[0-9]+\.json", name) for name in names),
                    BOOTSTRAP_ERROR)
            require(names == expected | {"membership.lock"} and
                    topology(root, state) == (nodes, identity, joins),
                    "cluster state changed while acquiring membership lock")
        yield nodes, unchanged


def fingerprint(info):
    return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns


def entries(src, dst=None, *, private, prefix=""):
    """Stream the actual tree. Never use paths from a manifest to open anything."""
    before = fingerprint(os.fstat(src))
    for name in sorted(os.listdir(src)):
        path = prefix + name
        info = os.stat(name, dir_fd=src, follow_symlinks=False)
        if stat.S_ISDIR(info.st_mode):
            yield {"dir": path}
            target = directory(dst, name, create=True) if dst is not None else nullcontext()
            with directory(src, name, private=private) as child, target as out:
                yield from entries(child, out, private=private, prefix=path + "/")
        else:
            target = regular(dst, name, create=True) if dst is not None else nullcontext()
            with regular(src, name, private=private) as stream, target as out:
                digest = hashlib.sha256()
                size = 0
                while chunk := stream.read(1024 * 1024):
                    digest.update(chunk)
                    size += len(chunk)
                    if out is not None:
                        out.write(chunk)
                after = os.fstat(stream.fileno())
                require(size == info.st_size and fingerprint(after) == fingerprint(info),
                        "file changed during backup or verification")
            yield {"file": path, "size": size, "sha256": digest.hexdigest()}
    require(fingerprint(os.fstat(src)) == before, "directory changed during backup or verification")


def inventory(root, *, copy_to=None, write=None, compare=None, private=True, on_file=None):
    """Canonical JSON Lines, including empty directories and a final digest."""
    digest = hashlib.sha256()
    files = size = 0

    def line(record):
        data = (json.dumps(record, sort_keys=True, separators=(",", ":")) + "\n").encode()
        if write is not None:
            write.write(data)
        if compare is not None:
            require(compare.read(len(data)) == data, "backup manifest or payload mismatch")
        digest.update(data)

    line({"format": BACKUP_FORMAT})
    for entry in entries(root, copy_to, private=private):
        line(entry)
        if "file" in entry:
            files += 1
            size += entry["size"]
            if on_file is not None:
                on_file(entry["file"], entry["size"])
    checksum = digest.hexdigest()
    line({"sha256": checksum})
    if compare is not None:
        require(not compare.read(1), "unexpected trailing manifest data")
    return checksum, files, size


class RestorePlan:
    """Count the verified payload without retaining file names or reading it again."""

    def __init__(self, nodes):
        # Only managed storage roots count. TLS provisions all six slots in advance.
        self.nodes = {f"state/node-{n}/": {"node_id": n, "files": 0, "payload_bytes": 0}
                      for n in nodes}
        self.shared = {"files": 0, "payload_bytes": 0}

    def count(self, path, size):
        bucket = next((row for prefix, row in self.nodes.items() if path.startswith(prefix)),
                      self.shared)
        bucket["files"] += 1
        bucket["payload_bytes"] += size

    def report(self, digest, files, size):
        return {
            "command": "restore-plan",
            "backup_format": BACKUP_FORMAT,
            "sha256": digest,
            "restore_scope": "whole_host_original_layout",
            "nodes": list(self.nodes.values()),
            "shared": self.shared,
            "files": files,
            "payload_bytes": size,
            "additional_space_required_bytes": None,
            "space_verified": False,
            "stopped_verified": False,
            "restore_performed": False,
            "restore_requires": {
                "--dir": "new managed host directory",
                "--stopped": "confirm the supervisor, all nodes and joins have stopped",
            },
        }


def verify(bundle, expected=None, copy_to=None, *, restore_plan=False):
    if restore_plan:
        require(copy_to is None and isinstance(expected, str) and
                re.fullmatch("[0-9a-f]{64}", expected),
                "restore-plan requires an independently recorded SHA-256 and no destination")
    require(set(os.listdir(bundle)) == {"manifest.jsonl", "data"}, "invalid backup layout")
    with regular(bundle, "manifest.jsonl", private=True) as manifest, \
            directory(bundle, "data", private=True) as data, managed(data) as (nodes, unchanged):
        plan = RestorePlan(nodes) if restore_plan else None
        result = inventory(data, compare=manifest, copy_to=copy_to,
                           on_file=plan.count if plan else None)
        unchanged()
        require(expected is None or expected == result[0], "backup differs from expected SHA-256")
        return plan.report(*result) if plan else result


def check_entry(parent, name, fd):
    entry = os.stat(name, dir_fd=parent, follow_symlinks=False)
    require(os.path.samestat(entry, os.fstat(fd)), "output directory replaced during operation")


def discard(parent, name, fd):
    # Python 3.9 lacks shutil.rmtree(dir_fd=...). Never reopen a stage by absolute path.
    check_entry(parent, name, fd)
    for child in os.listdir(fd):
        if stat.S_ISDIR(os.stat(child, dir_fd=fd, follow_symlinks=False).st_mode):
            with directory(fd, child, private=True) as subdir:
                discard(fd, child, subdir)
        else:
            os.unlink(child, dir_fd=fd)
    check_entry(parent, name, fd)
    os.rmdir(name, dir_fd=parent)


def publish(parent, stage, fd, destination):
    # Ordinary rename can replace an empty directory created after preflight.
    libc = ctypes.CDLL(None, use_errno=True)
    old, new = os.fsencode(stage), os.fsencode(destination)
    if sys.platform == "darwin" and hasattr(libc, "renameatx_np"):
        rename, flags = libc.renameatx_np, 0x4  # RENAME_EXCL
    elif sys.platform.startswith("linux") and hasattr(libc, "renameat2"):
        rename, flags = libc.renameat2, 1  # RENAME_NOREPLACE
    else:
        raise BackupError("atomic no-replace directory rename unavailable")
    rename.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint]
    check_entry(parent, stage, fd)
    if rename(parent, old, parent, new, flags):
        raise OSError(ctypes.get_errno(), "cannot publish directory")


@contextmanager
def staging(source, destination):
    require(destination.name not in ("", ".."), "choose a new destination directory")
    parent = destination.parent.resolve(strict=True)
    with directory(None, parent) as parent_fd:
        info = os.fstat(parent_fd)
        require(info.st_uid in (0, os.geteuid()) and
                (not (info.st_mode & 0o022) or info.st_mode & stat.S_ISVTX),
                "choose an output parent protected against directory replacement")
        require(not any(os.path.samefile(source, p) for p in (parent_fd, *parent.parents)),
                "destination inside source")
        try:
            os.stat(destination.name, dir_fd=parent_fd, follow_symlinks=False)
        except FileNotFoundError:
            pass
        else:
            raise BackupError("destination already exists")
        stage = ".hourwing-offline-" + secrets.token_hex(16)
        os.mkdir(stage, 0o700, dir_fd=parent_fd)
        with directory(parent_fd, stage, private=True) as fd:
            try:
                yield fd
                os.fsync(fd)
                require(os.path.samestat(os.stat(destination.parent), info),
                        "output parent changed before publication")
                publish(parent_fd, stage, fd, destination.name)
            except BaseException:
                discard(parent_fd, stage, fd)
                raise
            # After rename never delete anything, even if the durability check fails.
            try:
                os.fsync(parent_fd)
                check_entry(parent_fd, destination.name, fd)
                require(os.path.samestat(os.stat(destination.parent), info),
                        "output published but parent changed, isolate and verify before use")
            except OSError:
                raise BackupError("output published but sync or path check failed, verify before use") from None


def run(args):
    creating = args.command == "create"
    source = args.dir if creating else args.backup
    require(not source.is_symlink(), "expected a real source directory")
    source = source.resolve(strict=True)
    with directory(None, source, private=True) as root:
        if creating:
            with managed(root, source=True) as (_, unchanged), staging(root, args.backup) as bundle:
                with regular(bundle, "manifest.jsonl", create=True) as manifest, \
                        directory(bundle, "data", create=True) as data:
                    result = inventory(root, copy_to=data, write=manifest, private=False)
                checked = verify(bundle, result[0])
                unchanged()
                return checked
        if args.command == "verify":
            return verify(root, args.sha256)
        if args.command == "restore-plan":
            return verify(root, args.sha256, restore_plan=True)
        with staging(root, args.dir) as target:
            result = verify(root, args.sha256, copy_to=target)
            require(inventory(target) == result, "restored data differs from backup")
            return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    commands = parser.add_subparsers(dest="command", required=True)
    for command in ("create", "verify", "restore"):
        sub = commands.add_parser(command, allow_abbrev=False)
        sub.add_argument("--backup", required=True, type=Path, help="backup directory")
        if command != "verify":
            sub.add_argument("--dir", required=True, type=Path, help="managed host directory")
            sub.add_argument("--stopped", required=True, action="store_true",
                             help="confirm all cluster processes and joins have stopped")
        if command != "create":
            sub.add_argument("--sha256", help="expected digest reported by create")
    plan = commands.add_parser(
        "restore-plan", allow_abbrev=False,
        description="Verify a backup and print a read-only JSON inventory for whole-host "
                    "restore in the original layout. Space and shutdown are not checked.",
    )
    plan.add_argument("--backup", required=True, type=Path, help="backup directory")
    plan.add_argument("--sha256", required=True, help="independently recorded digest from create")
    argv = sys.argv[1:] if argv is None else list(argv)
    if argv and argv[0] == "restore-plan":
        args, extra = parser.parse_known_args(argv)
        if extra:
            # Do not echo unsupported restore options or their values.
            plan.error("restore-plan accepts only --backup and --sha256")
    else:
        args = parser.parse_args(argv)
    try:
        result = run(args)
    except BackupError as error:
        print(f"offline: {error}", file=sys.stderr)
        return 1
    except OSError as error:
        code = errno.errorcode.get(error.errno, "I/O error")
        print(f"offline: filesystem error ({code}), check layout, access and space", file=sys.stderr)
        return 1
    except (ValueError, TypeError, AttributeError, KeyError, RecursionError, RuntimeError):
        print("offline: invalid managed metadata or directory structure", file=sys.stderr)
        return 1
    if args.command == "restore-plan":
        print(json.dumps(result, indent=2, sort_keys=True))
    else:
        digest, files, size = result
        print(f"{args.command} OK files={files} bytes={size} sha256={digest}")
    return 0


if __name__ == "__main__":
    sys.exit(main())

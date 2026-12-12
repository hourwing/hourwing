# SPDX-License-Identifier: Apache-2.0
"""Small synthetic hosts. No Hourwing binary or network access required."""

from contextlib import redirect_stderr, redirect_stdout
import fcntl
import io
import json
import os
from pathlib import Path
import stat
import struct
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import offline


def write_json(path, obj):
    path.write_text(json.dumps(obj), encoding="utf-8")


def sealed(data):
    return data + struct.pack("<I", offline.crc32c(data))


def frame(raw):
    # A single-segment Zstandard frame containing one uncompressed final block.
    zstd = b"\x28\xb5\x2f\xfd\x20" + bytes([len(raw)]) + (len(raw) * 8 + 1).to_bytes(3, "little")
    return sealed(struct.pack("<I", len(raw)) + zstd + raw)


def empty_store(pool, v2):
    (pool / "wal-0000000000000001.log").write_bytes(sealed(struct.pack("<8sQQI", b"HWTBWAL1", 1, 1, 1)))
    # Empty store with next part and active WAL both 1, no closed segments or tablets.
    if v2:
        metadata = frame(bytes([1, 1, 0, 0, 0]))
        pack = sealed(struct.pack("<8s5QB", b"HWMCAT02", 1, 1, 0, 0, 0, 8))
        pack += struct.pack("<I", len(metadata)) + metadata
        (pool / "catalog-0000000000000001-0000000000000001.hwc").write_bytes(pack)
        root = struct.pack("<8sQQII", b"HWTBMAN2", 1, 0, 0, 1)
        root += struct.pack("<4Q", 1, 1, 0, len(pack))
        manifest = sealed(root + struct.pack("<4Q", 1, 1, len(pack), 1))
    else:
        body = frame(bytes([0, 1, 1, 0, 0, 0]))
        header = struct.pack("<8sIQII", b"HWTBMAN1", 1, 1, len(body), offline.crc32c(body))
        manifest = sealed(header) + body
    (pool / "MANIFEST").write_bytes(manifest)


def raft_state():
    catalog = dict(catalog_version=1, cluster_version=1, next_scope_id=2, default_shared_k=1,
                   storage_nodes={}, route_key_to_scope={}, scope_to_route_key={},
                   scope_placements={}, scope_quotas={}, tablets=[], migrations_completed=0,
                   failovers_completed=0, committed_client_mutations=0)
    membership = dict(log_id=None, membership=dict(configs=[], nodes={}))
    return dict(vote=None, committed=None, last_purged_log_id=None, log={},
                last_applied_log=None, last_membership=membership, catalog=catalog,
                current_snapshot=None, snapshots_built=0, snapshots_installed=0)


def host_fixture(root, count=3):
    state = root / "state"
    root.mkdir(mode=0o700)
    state.mkdir(mode=0o700)
    (root / "host.lock").touch()
    cluster = "synthetic-host"
    write_json(root / "initialized.json", cluster)
    host = dict(cluster=cluster, listen="127.0.0.1:9201", first_peer="127.0.0.1:9301",
                tablets=8, retention=None, wide_tenant=None, memory_percent=60, memory_mib=None)
    identity = dict(cluster=cluster, tablets=8,
                    peers={str(i): f"127.0.0.1:{9300+i}" for i in range(1, 4)})
    config = dict(self_monitoring=True)
    joins = {str(i): f"127.0.0.1:{9300+i}" for i in range(4, count + 1)}
    if joins:
        host.update(retention="30d", wide_tenant="large")
        identity["route_key_shared_k"] = {"large": 32}
        config.update(join_peers=joins, retention_period="30d")
        (state / "membership.lock").touch()
    write_json(state / "host.json", host)
    write_json(state / "cluster.json", dict(identity, **config))
    for i in range(1, count + 1):
        node = state / f"node-{i}"
        node.mkdir(mode=0o700)
        (node / "tablet-process.lock").touch()
        (node / "tablet-enrolled").write_bytes(b"hourwing-tablet-v1\n")
        write_json(node / "tablet-identity.json", dict(format=1, node=i, manifest=identity))
        write_json(node / "raft-state.json", raft_state())
        if joins:
            write_json(node / "tablet-joins.json", joins)
        pool = node / node.name
        pool.mkdir()
        empty_store(pool, v2=i == 1)
        (pool / "empty").mkdir()
        (pool / "sample.wal").write_bytes(bytes(range(256)))
        (pool / "zero").touch()
    tls = state / "tls"
    tls.mkdir(mode=0o700)
    (tls / "ca.pem").write_bytes(b"fixture-ca")
    (tls / "ca.key").write_bytes(b"opaque-fixture-bytes")
    for name in ["gateway", *(f"node-{i}" for i in range(1, 7))]:
        peer = tls / name
        peer.mkdir(mode=0o700)
        (peer / "ca.pem").write_bytes(b"fixture-ca")
        (peer / "cert.pem").write_bytes(b"fixture-cert")
        (peer / "key.pem").write_bytes(b"opaque-fixture-bytes")


def contents(root):
    return {p.relative_to(root): None if p.is_dir() else p.read_bytes()
            for p in root.rglob("*")}


class OfflineTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent)
        self.addCleanup(temp.cleanup)
        self.base = Path(temp.name)
        self.host = self.base / "host"
        self.bundle = self.base / "backup"
        self.target = self.base / "restored"
        self.state = self.host / "state"
        self.pool = self.state / "node-1/node-1"
        self.manifest = self.bundle / "manifest.jsonl"
        self.create = ["create", "--dir", self.host, "--backup", self.bundle, "--stopped"]
        self.verify = ["verify", "--backup", self.bundle]
        self.restore = ["restore", "--dir", self.target, "--backup", self.bundle, "--stopped"]
        host_fixture(self.host)

    def invoke(self, args, success=True):
        output = io.StringIO()
        with redirect_stdout(output), redirect_stderr(output):
            rc = offline.main(list(map(str, args)))
        log = output.getvalue()
        self.assertNotIn("opaque-fixture-bytes", log)
        self.assertNotIn("synthetic-host", log)
        self.assertNotIn(str(self.base), log)
        self.assertNotIn("Traceback", log)
        self.assertEqual(rc, 0 if success else 1, log)
        self.assertFalse(list(self.base.glob(".hourwing-offline-*")))
        return log

    def assert_corrupt(self):
        self.invoke(self.verify, False)
        self.invoke(self.restore, False)
        self.assertFalse(self.target.exists())

    def test_round_trip_private_complete_and_pinned(self):
        (self.pool / "sample.wal").write_bytes(b"a" * (1024 * 1024 + 3))
        before = contents(self.host)
        log = self.invoke(self.create)
        digest = log.strip().split("sha256=")[1]
        self.assertEqual(len(digest), 64)
        self.assertEqual(contents(self.host), {**before, Path("state/membership.lock"): b""})
        for command in (self.verify, self.restore):
            self.invoke(command + ["--sha256", "0" * 64], False)
            self.assertFalse(self.target.exists())
            self.assertIn(digest, self.invoke(command + ["--sha256", digest]))
        self.assertEqual(contents(self.host), contents(self.target))
        for root in (self.bundle, self.target):
            for path in [root, *root.rglob("*")]:
                expected = 0o700 if path.is_dir() else 0o600
                self.assertEqual(stat.S_IMODE(path.stat().st_mode), expected)
        manifest = self.manifest.read_text()
        for hidden in ("opaque-fixture-bytes", "synthetic-host", str(self.base), "127.0.0.1"):
            self.assertNotIn(hidden, manifest)
        (self.pool / "sample.wal").write_bytes(b"changed")
        self.invoke(self.verify)
        self.assertNotEqual(contents(self.host), contents(self.target))

    def test_expanded_local_cluster_and_remote_refusal(self):
        expanded = self.base / "expanded"
        host_fixture(expanded, 6)
        self.create[2] = expanded
        self.invoke(self.create)
        self.invoke(self.restore)
        self.assertEqual(contents(expanded), contents(self.target))
        config = expanded / "state/cluster.json"
        obj = json.loads(config.read_bytes())
        obj["join_peers"]["6"] = "127.0.0.1:9599"
        write_json(config, obj)
        self.create[4] = self.base / "other"
        self.assertIn("local", self.invoke(self.create, False))
        self.assertFalse(self.create[4].exists())

    def test_stopped_confirmation_required_and_cannot_be_abbreviated(self):
        for command in (self.create, self.restore):
            for tail in ([], ["--stop"]):
                with self.assertRaises(SystemExit) as error, redirect_stderr(io.StringIO()):
                    offline.main(list(map(str, command[:-1] + tail)))
                self.assertEqual(error.exception.code, 2)
        self.assertFalse(self.bundle.exists())
        self.assertFalse(self.target.exists())

    def test_each_engine_lock_excludes_backup(self):
        (self.state / "membership.lock").touch()
        for path in [self.host / "host.lock", self.state / "membership.lock",
                     self.state / "node-3/tablet-process.lock"]:
            with path.open("rb+") as stream:
                fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
                proc = subprocess.run([sys.executable, "-B", offline.__file__, *self.create],
                                      capture_output=True, timeout=5)
                self.assertEqual(proc.returncode, 1, proc.stderr)
                self.assertIn(b"lock busy", proc.stderr)
                self.assertFalse(self.bundle.exists())
        self.invoke(self.create)

    def test_truncation_same_size_edit_missing_extra_and_empty_dirs(self):
        self.invoke(self.create)
        pool = self.bundle / "data/state/node-1/node-1"
        wal = pool / "sample.wal"
        original = wal.read_bytes()
        for replacement in (original[:-1], b"X" + original[1:]):
            wal.write_bytes(replacement)
            self.assert_corrupt()
        wal.write_bytes(original)
        wal.rename(pool / "renamed")
        self.assert_corrupt()
        (pool / "renamed").rename(wal)
        (pool / "extra").touch(mode=0o600)
        self.assert_corrupt()
        (pool / "extra").unlink()
        (pool / "empty").rmdir()
        self.assert_corrupt()
        (pool / "empty").mkdir(mode=0o700)
        (pool / "zero").unlink()
        self.assert_corrupt()

    def test_manifest_damage_and_traversal_are_never_used_as_paths(self):
        self.invoke(self.create)
        original = self.manifest.read_bytes()
        for replacement in (original[:-1], original + b"\n", original.replace(b"v1", b"v9"),
                            original.replace(b"host.lock", b"../../escape")):
            self.manifest.write_bytes(replacement)
            self.assert_corrupt()
            self.assertFalse((self.base / "escape").exists())

    def test_incomplete_inconsistent_or_invalid_source_refused(self):
        for path in ["initialized.json", "state/host.json", "state/cluster.json",
                     "state/node-2/tablet-enrolled", "state/node-1/raft-state.json",
                     "state/node-1/node-1/MANIFEST", "state/node-3/tablet-identity.json",
                     "state/tls/gateway/key.pem", "state/tls/ca.key"]:
            file = self.host / path
            saved = file.read_bytes()
            file.unlink()
            self.invoke(self.create, False)
            file.write_bytes(saved)
        for file, data in [(self.host / "initialized.json", b'"other"'),
                           (self.state / "host.json", b"opaque-fixture-bytes"),
                           (self.pool / "MANIFEST", b"invalid"),
                           (self.state / "node-2/tablet-identity.json",
                            (self.state / "node-1/tablet-identity.json").read_bytes())]:
            saved = file.read_bytes()
            file.write_bytes(data)
            self.invoke(self.create, False)
            file.write_bytes(saved)

    def test_bootstrap_marker_requires_supervisor_recovery(self):
        genesis = self.state / "node-1/tablet-genesis-pending"
        genesis.write_bytes(b"pending\n")
        self.assertIn("restart the original managed host", self.invoke(self.create, False))
        self.assertEqual(genesis.read_bytes(), b"pending\n")
        genesis.unlink()
        marker = self.state / "bootstrap-2.json"
        write_json(marker, 2)
        for enrolled in (True, False):
            if not enrolled:
                (self.state / "node-2/tablet-enrolled").unlink()
            log = self.invoke(self.create, False)
            self.assertIn("Do not delete", log)
            self.assertIn("restart the original managed host", log)
            self.assertEqual(marker.read_bytes(), b"2")
        self.assertFalse(self.bundle.exists())

    def test_corrupt_source_raft_manifests_and_packs(self):
        self.assertEqual(offline.crc32c(b"123456789"), 0xE3069283)
        raft = self.state / "node-1/raft-state.json"
        v1 = self.state / "node-2/node-2/MANIFEST"
        v2 = self.pool / "MANIFEST"
        pack = next(self.pool.glob("catalog-*.hwc"))
        original = v2.read_bytes()
        invalid_table = sealed(original[:24] + struct.pack("<I", 1) + original[28:-4])
        for path, replacements in [
            (raft, [b"{", b"{}", raft.read_bytes()[:-1], json.dumps(dict(raft_state(), log=[])).encode()]),
            (v1, [b"HWTBMAN1", v1.read_bytes()[:-1], v1.read_bytes()[:32] + b"X" + v1.read_bytes()[33:]]),
            (v2, [b"HWTBMAN2", original[:-1], original[:16] + b"X" + original[17:], invalid_table]),
            (pack, [pack.read_bytes()[:-1], None]),
        ]:
            saved = path.read_bytes()
            for data in replacements:
                with self.subTest(file=path.name, length=len(data or b"")):
                    if data is None:
                        path.unlink()
                    else:
                        path.write_bytes(data)
                    self.invoke(self.create, False)
                    self.assertFalse(self.bundle.exists())
                    path.write_bytes(saved)

    def test_v2_tablet_reference_cannot_reuse_metadata_pack(self):
        path = self.pool / "MANIFEST"
        root = path.read_bytes()
        # Keep the size, counts and CRC consistent while pointing at the wrong pack.
        header = struct.pack("<8sQQII", b"HWTBMAN2", 1, 0, 1, 1)
        metadata = root[32:64]
        tablet = struct.pack("<Q", 1) + metadata
        path.write_bytes(sealed(header + metadata + tablet + root[64:-4]))
        self.assertIn("tablet reference", self.invoke(self.create, False))
        self.assertFalse(self.bundle.exists())

    def test_engine_voter_fixture_with_snapshot_and_purged_logs(self):
        # The Rust restart test in control_plane/socket.rs opens this same voter image.
        crate = Path(__file__).resolve().parents[2] / "engine/crates/hourwing-cluster"
        fixture = crate / "src/control_plane/testdata/openraft-0.9-raft-state.json"
        with fixture.open("rb") as stream:
            offline.check_raft(stream)
            stream.seek(0)
            with patch.object(offline, "RAFT_CHUNK", 37):
                offline.check_raft(stream)

    def test_large_raft_structural_check_uses_bounded_reads(self):
        class LimitedReader(io.BytesIO):
            def read(self, size=-1):
                if not 0 < size <= offline.RAFT_CHUNK:
                    raise AssertionError("unbounded Raft read")
                return super().read(size)

        # End a chunk on an escape, then split a UTF-8 character across another.
        prefix = b'{"log":{"1":"'
        chunk = offline.RAFT_CHUNK
        head = prefix + b"x" * (chunk - len(prefix) - 1) + b'\\"{}[]\\\\'
        head += b"x" * (2 * chunk - len(head) - 1) + "雪".encode() + b'"},'
        rest = raft_state()
        del rest["log"]
        image = head + json.dumps(rest).encode()[1:]
        offline.check_raft(LimitedReader(image))
        for bad in [image[:-1], image + b"{}", image.replace(b'"},', b'"],', 1),
                    image.replace(b'"catalog"', b'"missing"'), image[:-10] + b"\xff"]:
            with self.assertRaises(offline.BackupError):
                offline.check_raft(LimitedReader(bad))

    def test_budget_retention_and_route_settings(self):
        path = self.state / "host.json"
        config = self.state / "cluster.json"
        host, manifest = json.loads(path.read_bytes()), json.loads(config.read_bytes())
        for limit in (64, 111, 1 << 44, True):
            write_json(path, dict(host, memory_mib=limit))
            self.assertIn("memory", self.invoke(self.create, False))
        for duration in ("oops", "1D", "1.5s", "1 s", "0ms", "9223372036854775808ms",
                         "18446744073709551615w"):
            write_json(path, dict(host, retention=duration))
            write_json(config, dict(manifest, retention_period=duration))
            self.assertIn("retention", self.invoke(self.create, False))
        for tenant in ("PLATFORM:key", "Default", "a..b", "a:b:c", "a:", "a" * 65, "a:.b"):
            with self.assertRaisesRegex(offline.BackupError, "tenant"):
                offline.check_settings(dict(host, wide_tenant=tenant))
        for duration in ("1ms", "1s", "1m", "1h", "1d", " 001w ", "9223372036854775807ms"):
            offline.check_settings(dict(host, retention=duration, wide_tenant="Tenant-A:sub_1"))
        write_json(path, dict(host, memory_mib=112, retention="1ms"))
        write_json(config, dict(manifest, retention_period="1ms"))
        self.invoke(self.create)

    def test_invalid_settings_and_linked_lock_are_refused(self):
        path = self.state / "host.json"
        host = json.loads(path.read_bytes())
        for field, value in [("listen", host["first_peer"]), ("first_peer", "opaque-fixture-bytes"),
                             ("memory_percent", 0), ("tablets", 7), ("unexpected", True)]:
            write_json(path, {**host, field: value})
            self.invoke(self.create, False)
        write_json(path, host)
        lock = self.state / "membership.lock"
        lock.unlink()
        lock.symlink_to(self.base / "outside")
        self.invoke(self.create, False)
        self.assertFalse((self.base / "outside").exists())
        self.assertFalse(self.bundle.exists())

    def test_links_special_files_and_insecure_modes(self):
        outside = self.base / "outside"
        outside.write_bytes(b"opaque-fixture-bytes")
        path = self.pool / "extra"
        for make in (lambda: path.symlink_to(self.base), lambda: path.symlink_to(outside),
                     lambda: os.link(outside, path), lambda: os.mkfifo(path)):
            make()
            self.invoke(self.create, False)
            path.unlink()
        self.host.chmod(0o755)
        self.invoke(self.create, False)
        self.host.chmod(0o700)
        self.invoke(self.create)
        key = self.bundle / "data/state/tls/ca.key"
        key.chmod(0o644)
        self.assert_corrupt()
        key.unlink()
        key.symlink_to(outside)
        self.assert_corrupt()
        self.assertEqual(outside.read_bytes(), b"opaque-fixture-bytes")

    def test_destination_overlap_existing_symlink_and_publish_race(self):
        self.invoke(self.create)
        before = contents(self.bundle)
        self.invoke(self.create, False)
        alias = self.base / "alias"
        alias.symlink_to(self.host)
        self.invoke(self.create[:4] + [alias / "nested", "--stopped"], False)
        self.invoke(self.restore[:2] + [self.bundle / "nested", *self.restore[3:]], False)
        self.target.symlink_to(self.base / "absent")
        self.invoke(self.restore, False)
        self.assertTrue(self.target.is_symlink())
        self.target.unlink()
        publish = offline.publish

        def race(parent, stage, fd, target):
            os.mkdir(target, dir_fd=parent)
            publish(parent, stage, fd, target)

        with patch.object(offline, "publish", race):
            self.invoke(self.restore, False)
        self.assertEqual(list(self.target.iterdir()), [])
        self.invoke(self.restore, False)
        (self.target / "keep").write_bytes(b"untouched")
        self.invoke(self.restore, False)
        self.assertEqual((self.target / "keep").read_bytes(), b"untouched")
        self.assertEqual(contents(self.bundle), before)

    def test_parent_replacement_cannot_redirect_publish_or_cleanup(self):
        self.invoke(self.create)
        publish = offline.publish
        for before_rename in (True, False):
            out = self.base / f"out-{before_rename}"
            moved = self.base / f"moved-{before_rename}"
            out.mkdir(mode=0o700)
            self.restore[2] = out / "target"

            def rotate(parent, stage, fd, target):
                out.rename(moved)
                out.mkdir(mode=0o700)
                (out / stage).mkdir(mode=0o700)
                (out / stage / "keep").touch()
                if before_rename:
                    raise OSError("interrupted before rename")
                publish(parent, stage, fd, target)

            with patch.object(offline, "publish", rotate):
                self.invoke(self.restore, False)
            self.assertFalse((out / "target").exists())
            self.assertEqual(len(list(out.glob(".hourwing-offline-*/keep"))), 1)
            self.assertFalse(list(moved.glob(".hourwing-offline-*")))
            if before_rename:
                self.assertFalse((moved / "target").exists())
            else:
                self.assertEqual(contents(moved / "target"), contents(self.host))

    def test_stage_replacement_is_not_published_or_removed(self):
        self.invoke(self.create)
        out = self.base / "out"
        out.mkdir(mode=0o700)
        self.restore[2] = out / "target"
        publish = offline.publish

        def replace(parent, stage, fd, target):
            (out / stage).rename(out / "moved")
            (out / stage).mkdir(mode=0o700)
            (out / stage / "keep").touch()
            publish(parent, stage, fd, target)

        with patch.object(offline, "publish", replace):
            self.assertIn("replaced", self.invoke(self.restore, False))
        self.assertFalse((out / "target").exists())
        self.assertEqual(len(list(out.glob(".hourwing-offline-*/keep"))), 1)
        self.assertEqual(contents(out / "moved"), contents(self.host))

    def test_no_replace_syscalls_use_parent_descriptors(self):
        with offline.directory(None, self.base) as parent, offline.directory(parent, "host") as fd:
            for platform, name, flag in [("linux", "renameat2", 1), ("darwin", "renameatx_np", 4)]:
                with patch.object(sys, "platform", platform), patch.object(offline.ctypes, "CDLL") as libc:
                    rename = getattr(libc.return_value, name)
                    rename.return_value = 0
                    offline.publish(parent, "host", fd, "new")
                    rename.assert_called_once_with(parent, b"host", parent, b"new", flag)

    def test_parent_sync_failure_preserves_published_copy(self):
        self.invoke(self.create)
        parent = self.base.stat()
        fsync = os.fsync

        def fail_on_parent(fd):
            if os.path.samestat(parent, os.fstat(fd)):
                raise OSError("sync failed")
            fsync(fd)

        with patch.object(offline.os, "fsync", fail_on_parent):
            self.assertIn("output published", self.invoke(self.restore, False))
        self.assertEqual(contents(self.target), contents(self.host))

    def test_partial_io_failure_never_publishes(self):
        with patch.object(offline.os, "fsync", side_effect=OSError(28, "opaque-fixture-bytes")):
            self.invoke(self.create, False)
        self.assertFalse(self.bundle.exists())
        self.invoke(self.create)
        with patch.object(offline.os, "fsync", side_effect=OSError(28, "opaque-fixture-bytes")):
            self.invoke(self.restore, False)
        self.assertFalse(self.target.exists())

    def test_readback_detects_damage_to_staging_before_publish(self):
        inventory = offline.inventory

        def damage(root, **options):
            result = inventory(root, **options)
            target = options.get("copy_to")
            if target is not None:
                fd = os.open("state/node-1/node-1/sample.wal", os.O_WRONLY, dir_fd=target)
                with os.fdopen(fd, "wb") as stream:
                    stream.write(b"X")
            return result

        with patch.object(offline, "inventory", damage):
            self.invoke(self.create, False)
        self.assertFalse(self.bundle.exists())
        self.invoke(self.create)
        with patch.object(offline, "inventory", damage):
            self.invoke(self.restore, False)
        self.assertFalse(self.target.exists())


if __name__ == "__main__":
    unittest.main()

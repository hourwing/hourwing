# SPDX-License-Identifier: Apache-2.0
"""Small synthetic hosts. No Hourwing binary or network access required."""

from contextlib import redirect_stderr, redirect_stdout
import fcntl
import io
import json
import os
from pathlib import Path
import shutil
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


def hwtbman1_manifest(version=1, manifest_seq=1, raw=bytes([0, 1, 1, 0, 0, 0])):
    body = frame(raw)
    header = struct.pack("<8sIQII", b"HWTBMAN1", version, manifest_seq, len(body),
                         offline.crc32c(body))
    return sealed(header) + body


def empty_store(pool, v2, *, v1_version=1):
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
        manifest = hwtbman1_manifest(version=v1_version)
    (pool / "MANIFEST").write_bytes(manifest)


def single_node_fixture(root, *, manifest_v2=True, v1_version=2):
    """Mirror `hourwing start --single-node` layout (single.rs + peer_tls.rs)."""
    state = root / "state"
    root.mkdir(mode=0o700)
    state.mkdir(mode=0o700)
    (root / "host.lock").touch(mode=0o600)
    cluster = "synthetic-single"
    write_json(root / "initialized.json", cluster)
    identity = dict(cluster=cluster, peers={"1": "127.0.0.1:9301"}, tablets=8)
    write_json(state / "cluster.json", dict(identity, self_monitoring=True))
    node = state / "node-1"
    node.mkdir(mode=0o700)
    (node / "tablet-process.lock").touch(mode=0o600)
    (node / "tablet-enrolled").write_bytes(b"hourwing-tablet-v1\n")
    write_json(node / "tablet-identity.json", dict(format=1, node=1, manifest=identity))
    write_json(node / "raft-state.json", raft_state())
    pool = node / "node-1"
    pool.mkdir(mode=0o700)
    empty_store(pool, v2=manifest_v2, v1_version=v1_version)
    tls = state / "tls"
    tls.mkdir(mode=0o700)
    (tls / "ca.pem").write_bytes(b"fixture-ca")
    (tls / "ca.key").write_bytes(b"opaque-fixture-bytes")
    (tls / "crl.pem").write_bytes(b"fixture-crl")
    for name in ("gateway", "node-1"):
        peer = tls / name
        peer.mkdir(mode=0o700)
        (peer / "ca.pem").write_bytes(b"fixture-ca")
        (peer / "cert.pem").write_bytes(b"fixture-cert")
        (peer / "key.pem").write_bytes(b"opaque-fixture-bytes")
        (peer / "crl.pem").write_bytes(b"fixture-crl")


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


def native_raft_round_trip(binary, disk):
    """Called by tests/offline_raft.rs with a fresh ProductNode and its own build."""
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        release = root / "release"
        script = release / "tools/backup/offline.py"
        for folder in (release, release / "tools", script.parent):
            folder.mkdir(mode=0o700)
        shutil.copyfile(offline.__file__, script)
        script.chmod(0o600)
        shutil.copyfile(binary, release / "hourwing")
        (release / "hourwing").chmod(0o700)
        host, bundle, target = root / "host", root / "backup", root / "target"
        host_fixture(host)
        node = host / "state/node-1"
        for path in Path(disk).iterdir():
            if path.name == "raft-state.json" or path.name.startswith("raft-wal-"):
                shutil.copyfile(path, node / path.name)
        entry = json.loads((node / "raft-state.json").read_bytes())
        segment = "raft-wal-%020d.log" % entry["generation"]

        def run(*args, ok=True):
            result = subprocess.run([sys.executable, "-B", script, *args, "--backup", bundle],
                                    capture_output=True, text=True)
            if result.returncode != int(not ok) or not ok and result.stdout:
                raise AssertionError(f"unexpected {args[0]} result: {result.returncode} {result.stderr}")
            return result.stdout

        digest = run("create", "--stopped", "--dir", host).strip().split("sha256=")[1]
        run("verify", "--sha256", digest)
        run("restore-plan", "--sha256", digest)
        run("restore", "--sha256", digest, "--stopped", "--dir", target)
        if contents(target) != contents(host):
            raise AssertionError("restored host differs from source")

        # A valid inventory must not make a partial active frame or a missing segment valid.
        active = bundle / "data/state/node-1" / segment
        active.write_bytes(active.read_bytes() + b"H")
        for missing in (False, True):
            if missing:
                active.unlink()
            with offline.directory(None, bundle / "data", private=True) as data:
                manifest = io.BytesIO()
                pin, _, _ = offline.inventory(data, write=manifest)
            (bundle / "manifest.jsonl").write_bytes(manifest.getvalue())
            before = contents(bundle)
            run("verify", "--sha256", pin, ok=False)
            run("restore-plan", "--sha256", pin, ok=False)
            run("restore", "--sha256", pin, "--stopped", "--dir", root / "invalid", ok=False)
            if contents(bundle) != before or (root / "invalid").exists():
                raise AssertionError("invalid backup changed or published")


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
        self.plan = ["restore-plan", "--backup", self.bundle]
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

    def test_restore_plan_counts_only_actual_nodes_and_shared_files_in_one_pass(self):
        for count in (3, 5, 6):
            with self.subTest(nodes=count):
                host = self.base / f"host-{count}"
                bundle = self.base / f"backup-{count}"
                host_fixture(host, count)
                (host / "state/node-2/private-name").write_bytes(b"private-data")
                (host / "state/tls/node-6/crl.pem").write_bytes(b"fixture-crl")
                created = self.invoke(["create", "--dir", host, "--backup", bundle, "--stopped"])
                digest = created.strip().split("sha256=")[1]
                args = ["--backup", bundle, "--sha256", digest]
                before = contents(self.base)
                with patch.object(offline, "inventory", wraps=offline.inventory) as inventory, \
                        patch.object(offline, "staging", side_effect=AssertionError("staging")):
                    output = self.invoke(["restore-plan", *args])
                inventory.assert_called_once()
                self.assertIsNone(inventory.call_args.kwargs.get("copy_to"))
                self.assertEqual(contents(self.base), before)
                for secret in ("private-name", "private-data", "fixture-ca", "fixture-cert",
                               "fixture-crl", "key.pem", "127.0.0.1", "large"):
                    self.assertNotIn(secret, output)
                plan = json.loads(output)
                self.assertEqual(plan["command"], "restore-plan")
                self.assertEqual(plan["backup_format"], "hourwing-managed-offline-v1")
                self.assertEqual(plan["sha256"], digest)
                self.assertEqual(plan["restore_scope"], "whole_host_original_layout")
                self.assertEqual(set(plan["restore_requires"]), {"--dir", "--stopped"})
                self.assertIsNone(plan["additional_space_required_bytes"])
                for field in ("space_verified", "stopped_verified", "restore_performed"):
                    self.assertIs(plan[field], False)

                # Independent oracle from the original host, including zero-byte locks.
                files = {p: len(data) for p, data in contents(host).items() if data is not None}
                nodes = []
                for n in range(1, count + 1):
                    root = Path(f"state/node-{n}")
                    sizes = [files.pop(p) for p in list(files) if root in p.parents]
                    nodes.append(dict(node_id=n, files=len(sizes), payload_bytes=sum(sizes)))
                self.assertEqual(plan["nodes"], nodes)
                self.assertEqual(plan["shared"],
                                 dict(files=len(files), payload_bytes=sum(files.values())))
                for key in ("files", "payload_bytes"):
                    self.assertEqual(plan[key], plan["shared"][key] + sum(row[key] for row in nodes))
                self.assertEqual(self.invoke(["verify", *args]),
                                 f"verify OK files={plan['files']} bytes={plan['payload_bytes']} "
                                 f"sha256={digest}\n")

    def test_restore_plan_requires_independent_digest_and_refuses_restore_options(self):
        digest = self.invoke(self.create).strip().split("sha256=")[1]
        before = contents(self.base)
        for args in ([], ["--sha", digest], ["--sha256", digest, "--dir", self.target],
                     ["--sha256", digest, "--stopped"], ["--sha256", digest, "--node", "1"],
                     ["--sha256", digest, "--new-tls-dir", self.target]):
            with self.subTest(options=args):
                proc = self.run_cli(self.plan + args)
                self.assertEqual(proc.returncode, 2, proc.stderr)
                self.assertEqual(proc.stdout, "")
                self.assertNotIn(str(self.base), proc.stderr)
        for pin in ("opaque-fixture-bytes", "0" * 64):
            proc = self.run_cli(self.plan + ["--sha256", pin])
            self.assertEqual(proc.returncode, 1, proc.stderr)
            self.assertEqual(proc.stdout, "")
            self.assertIn("SHA-256", proc.stderr)
            self.assertNotIn(pin, proc.stderr)
        self.assertEqual(contents(self.base), before)

    def test_restore_plan_rejects_damage_and_resigned_invalid_host_without_writes(self):
        digest = self.invoke(self.create).strip().split("sha256=")[1]
        state = self.bundle / "data/state"

        def refused(pin, message):
            before = contents(self.base)
            proc = self.run_cli(self.plan + ["--sha256", pin])
            self.assertEqual(proc.returncode, 1, proc.stderr)
            self.assertEqual(proc.stdout, "")
            self.assertIn(message, proc.stderr)
            self.assertNotIn(str(self.base), proc.stderr)
            self.assertNotIn("127.0.0.1", proc.stderr)
            self.assertEqual(contents(self.base), before)

        (state / "node-3/node-3/sample.wal").write_bytes(bytes(reversed(range(256))))
        refused(digest, "manifest or payload mismatch")
        self.resign_bundle()
        refused(digest, "differs from expected SHA-256")
        config = state / "cluster.json"
        original = config.read_bytes()
        write_json(config, {**json.loads(original), "join_peers": {"4": "127.0.0.1:9599"}})
        refused(self.resign_bundle(), "only local")
        config.write_bytes(original)
        identity = state / "node-3/tablet-identity.json"
        original = identity.read_bytes()
        write_json(identity, {**json.loads(original), "node": 2})
        refused(self.resign_bundle(), "node identity")
        identity.write_bytes(original)
        (state / "membership.lock").unlink()
        refused(self.resign_bundle(), "filesystem error")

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

    def wal_node(self):
        node = self.state / "node-1"
        write_json(node / "raft-state.json",
                   dict(hourwing_raft_wal=1, generation=7, segment_id=7, previous_id=6,
                        checkpoint=json.dumps(raft_state())))
        segment = node / "raft-wal-00000000000000000007.log"
        segment.write_bytes(b"opaque-fixture-bytes")
        return segment

    def test_large_embedded_checkpoint_is_opaque_and_complete_copy_is_verified(self):
        segment = self.wal_node()
        entry = segment.parent / "raft-state.json"
        state = raft_state()
        state["log"] = {"1": ('\\"{}雪' * 40000)}
        image = dict(checkpoint=json.dumps(state, ensure_ascii=False), hourwing_raft_wal=1,
                     generation=7, segment_id=7, previous_id=6)
        raw = json.dumps(image, ensure_ascii=False).replace('"checkpoint"', r'"\u0063heckpoint"')
        entry.write_text(raw, encoding="utf-8")
        with patch.object(offline, "RAFT_CHUNK", 37):
            with entry.open("rb") as stream:
                self.assertEqual(offline.raft_json(stream, wal=True), dict(image, checkpoint=""))
        with patch.object(offline, "inspect_raft") as inspect:
            digest = self.invoke(self.create).strip().split("sha256=")[1]
            self.invoke(self.verify + ["--sha256", digest])
            self.invoke(self.plan + ["--sha256", digest])
            self.invoke(self.restore + ["--sha256", digest])
            self.assertEqual(inspect.call_count, 5)
            self.assertTrue(all(len(call.args[1]) == 1 for call in inspect.call_args_list))
            self.assertEqual(contents(self.host), contents(self.target))
            self.assertIn(segment.name, self.manifest.read_text())
            entry.write_text(raw[:-1] + ',"hourwing_raft_wal":1}', encoding="utf-8")
            self.create[4] = self.base / "other"
            self.assertIn("duplicate", self.invoke(self.create, False))
            self.assertEqual(inspect.call_count, 5)

    def test_wal_discriminator_and_reserved_names_never_fall_back(self):
        segment = self.wal_node()
        path = segment.parent / "raft-state.json"
        good = path.read_text()
        entry = json.loads(good)
        old = raft_state()
        invalid = [json.dumps(old), good[:-1], good[:-1] + ',"hourwing_raft_wal":1}',
                   json.dumps(dict(entry, **old)), json.dumps(dict(entry, generation=True))]
        for version in (True, 1.0, None, 2, "1"):
            invalid.append(json.dumps(dict(entry, hourwing_raft_wal=version)))
        with patch.object(offline.subprocess, "run", side_effect=AssertionError("unexpected checker")):
            for payload in invalid:
                path.write_text(payload)
                self.invoke(self.create, False)
            path.write_text(good)
            segment.rename(segment.with_name("raft-wal-stray"))
            self.assertIn("missing active", self.invoke(self.create, False))
            write_json(path, old)
            self.assertIn("recover with the same build", self.invoke(self.create, False))
            self.assertFalse((self.state / "membership.lock").exists())
            self.assertFalse(self.bundle.exists())

    def test_wal_external_links_and_special_files_rejected_before_inspection(self):
        segment = self.wal_node()
        external = self.base / "external"
        segment.rename(external)
        with patch.object(offline.subprocess, "run", side_effect=AssertionError("unexpected checker")):
            for link in (os.symlink, os.link):
                link(external, segment)
                self.assertIn("links", self.invoke(self.create, False))
                segment.unlink()
            segment.touch()
            pending = segment.parent / "raft-state.tmp"
            os.link(external, pending)
            self.assertIn("links", self.invoke(self.create, False))
            pending.unlink()
            segment.unlink()
            os.mkfifo(segment)
            self.assertIn("special files", self.invoke(self.create, False))
        self.assertEqual(external.read_bytes(), b"opaque-fixture-bytes")
        self.assertFalse((self.state / "membership.lock").exists())

    def test_only_verified_archive_path_and_expected_checker_response(self):
        segment = self.wal_node()
        archive = self.base / "archive"
        script = archive / "tools/backup/offline.py"
        for folder in (archive, archive / "tools", script.parent):
            folder.mkdir(mode=0o700)
        script.touch(mode=0o600)
        binary = archive / "hourwing"
        other = segment.parent / "hourwing"
        other.write_bytes(b"\x7fELF")
        other.chmod(0o700)
        previous = Path.cwd()
        with patch.object(offline, "__file__", str(script)), \
                patch.dict(os.environ, {"HOURWING_BIN": str(other), "PATH": str(other.parent)}), \
                patch.object(offline.subprocess, "run") as run:
            self.invoke(self.create, False)
            binary.symlink_to(other)
            self.invoke(self.create, False)
            binary.unlink()
            binary.write_bytes(b"#!/bin/sh\nexit 0\n")
            binary.chmod(0o700)
            self.invoke(self.create, False)
            binary.write_bytes(b"\x7fELF")
            binary.chmod(0o777)
            self.invoke(self.create, False)
            binary.chmod(0o700)
            archive.rename(segment.parent / "archive")
            with patch.object(offline, "__file__", str(segment.parent / "archive/tools/backup/offline.py")):
                self.invoke(self.create, False)
            (segment.parent / "archive").rename(archive)
            run.assert_not_called()

            def respond(command, **options):
                self.assertEqual(command[0], binary)
                self.assertEqual(options["env"], {})
                self.assertIs(options["stderr"], subprocess.DEVNULL)
                if command[1:] == ["--version"]:
                    self.assertEqual(options["cwd"], archive)
                    return subprocess.CompletedProcess(command, 0, version)
                self.assertEqual(command[1:], ["offline-raft-check"])
                self.assertTrue(Path.cwd().samefile(segment.parent))
                return subprocess.CompletedProcess(command, code, reply)

            run.side_effect = respond
            version = b"hourwing 0.0.1 (peer protocol 1, cluster versions 1)\n"
            self.invoke(self.create, False)
            run.assert_called_once()
            version = b"hourwing 0.1.0 (peer protocol 1, cluster versions 1)\n"
            for code, reply in [(1, b"hourwing-offline-raft-v1 0.1.0\n"),
                                (0, b"hourwing-offline-raft-v1 0.2.0\n"), (0, b"opaque-fixture-bytes")]:
                self.assertIn("invalid Raft storage", self.invoke(self.create, False))
                self.assertEqual(Path.cwd(), previous)
        self.assertFalse((self.state / "membership.lock").exists())
        self.assertFalse(self.bundle.exists())

    def test_wal_changes_during_inspection_or_inventory_prevent_publication(self):
        segment = self.wal_node()
        path = segment.parent / "raft-state.json"
        for target in (segment, path):
            def replace(root, nodes):
                spare = self.base / "replacement"
                spare.write_bytes(target.read_bytes())
                spare.replace(target)

            with patch.object(offline, "inspect_raft", replace):
                self.assertIn("changed", self.invoke(self.create, False))
            self.assertFalse((self.state / "membership.lock").exists())
        inventory = offline.inventory

        def edit(root, **options):
            result = inventory(root, **options)
            if options.get("write"):
                segment.write_bytes(b"x" * segment.stat().st_size)
            return result

        with patch.object(offline, "inspect_raft"), patch.object(offline, "inventory", edit):
            self.assertIn("changed", self.invoke(self.create, False))
        self.assertFalse(self.bundle.exists())

    def test_same_inode_append_after_reader_sample_or_after_segment_copy_is_refused(self):
        segment = self.wal_node()
        relative = segment.relative_to(self.host)

        def append(path):
            before = path.stat()
            with path.open("ab") as stream:
                stream.write(b"additional bytes")
            self.assertTrue(os.path.samestat(before, path.stat()))

        # The reader may report success for the complete prefix it sampled.
        with patch.object(offline, "inspect_raft", side_effect=lambda *_: append(segment)):
            self.assertIn("changed", self.invoke(self.create, False))
        self.assertFalse((self.state / "membership.lock").exists())
        self.assertFalse(self.bundle.exists())
        entries = offline.entries

        def grow(src, dst=None, **options):
            for record in entries(src, dst, **options):
                yield record
                # This file has already passed its individual before/after checks.
                if record.get("file") == str(relative) and os.path.samefile(src, root):
                    append(root / relative)

        with patch.object(offline, "inspect_raft"):
            root = self.host
            with patch.object(offline, "entries", grow):
                self.assertIn("changed", self.invoke(self.create, False))
            self.assertFalse(self.bundle.exists())
            digest = self.invoke(self.create).strip().split("sha256=")[1]
            root = self.bundle / "data"
            active = root / relative
            original = active.read_bytes()
            for command in (self.verify, self.plan, self.restore):
                with patch.object(offline, "entries", grow):
                    self.assertIn("changed", self.invoke(command + ["--sha256", digest], False))
                self.assertFalse(self.target.exists())
                active.write_bytes(original)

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
        self.assertFalse(lock.exists())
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

    def resign_bundle(self):
        """Recompute manifest.jsonl after tampering with bundle/data to test format gates."""
        with offline.directory(None, self.bundle / "data", private=True) as data:
            buf = io.BytesIO()
            digest, _, _ = offline.inventory(data, write=buf, private=True)
        self.manifest.write_bytes(buf.getvalue())
        self.manifest.chmod(0o600)
        return digest

    def run_cli(self, args):
        return subprocess.run(
            [sys.executable, "-B", offline.__file__, *map(str, args)],
            capture_output=True, text=True, timeout=15,
        )

    def test_hwtbman1_v1_v2_round_trip_and_unknown_versions_refused(self):
        # Engine 39dea4ed reads HWTBMAN1 v1 & v2 (writing v2) and HWTBMAN2; add realistic CRL/meta.
        (self.state / "node-2/node-2/MANIFEST").write_bytes(hwtbman1_manifest(version=1))
        (self.state / "node-3/node-3/MANIFEST").write_bytes(hwtbman1_manifest(version=2))
        (self.state / "node-1/cluster_meta.json").write_bytes(b'{"metrics":{}}')
        (self.state / "tls/crl.pem").write_bytes(b"fixture-crl")
        (self.state / "tls/crl.pem").chmod(0o644)
        for name in ["gateway", *(f"node-{i}" for i in range(1, 7))]:
            crl = self.state / "tls" / name / "crl.pem"
            crl.write_bytes(b"fixture-crl")
            crl.chmod(0o644)
        before = contents(self.host)

        # Verify through the official CLI entrypoint.
        created = self.run_cli(self.create)
        self.assertEqual(created.returncode, 0, created.stderr)
        digest = created.stdout.strip().split("sha256=")[1]
        verified = self.run_cli(self.verify + ["--sha256", digest])
        self.assertEqual(verified.returncode, 0, verified.stderr)
        planned = self.run_cli(self.plan + ["--sha256", digest])
        self.assertEqual(planned.returncode, 0, planned.stderr)
        self.assertEqual(json.loads(planned.stdout)["sha256"], digest)
        restored = self.run_cli(self.restore + ["--sha256", digest])
        self.assertEqual(restored.returncode, 0, restored.stderr)
        self.assertEqual(contents(self.host), {**before, Path("state/membership.lock"): b""})
        self.assertEqual(contents(self.host), contents(self.target))

        # A matching digest cannot authorize an unsupported HWTBMAN1 version.
        tampered_manifest = self.bundle / "data/state/node-3/node-3/MANIFEST"
        tampered_manifest.write_bytes(hwtbman1_manifest(version=3))
        tampered_manifest.chmod(0o600)
        forged_digest = self.resign_bundle()
        bundle_before = contents(self.bundle)
        target2 = self.base / "restored-v3"
        for cmd in (self.verify + ["--sha256", forged_digest],
                    self.plan + ["--sha256", forged_digest],
                    ["restore", "--dir", target2, "--backup", self.bundle, "--stopped",
                     "--sha256", forged_digest]):
            proc = self.run_cli(cmd)
            self.assertEqual(proc.returncode, 1, proc.stdout + proc.stderr)
            self.assertEqual(proc.stdout, "")
            self.assertIn("unsupported HWTBMAN1 manifest version", proc.stderr)
        self.assertEqual(contents(self.bundle), bundle_before)
        self.assertFalse(target2.exists())

        # Fresh source without membership.lock: unknown HWTBMAN1 versions/magics leave source intact.
        fresh = self.base / "fresh-manifest"
        host_fixture(fresh)
        out = self.base / "fresh-bundle"
        v1_path = fresh / "state/node-2/node-2/MANIFEST"
        for bad_bytes, needle in [
            (hwtbman1_manifest(version=0), "unsupported HWTBMAN1 manifest version"),
            (hwtbman1_manifest(version=3), "unsupported HWTBMAN1 manifest version"),
            (hwtbman1_manifest(version=99), "unsupported HWTBMAN1 manifest version"),
            (b"HWTBMAN3" + b"\x00" * 64, "invalid tablet manifest"),
        ]:
            v1_path.write_bytes(bad_bytes)
            src_before = contents(fresh)
            proc = self.run_cli(["create", "--dir", fresh, "--backup", out, "--stopped"])
            self.assertEqual(proc.returncode, 1, proc.stdout + proc.stderr)
            self.assertIn(needle, proc.stderr)
            self.assertEqual(contents(fresh), src_before)
            self.assertFalse((fresh / "state/membership.lock").exists())
            self.assertFalse(out.exists())

        # Unknown V2 catalog pack magic (e.g., HWMCAT03) is refused with source preserved.
        v1_path.write_bytes(hwtbman1_manifest(version=2))
        pack = next((fresh / "state/node-1/node-1").glob("catalog-*.hwc"))
        pack.write_bytes(b"HWMCAT03" + pack.read_bytes()[8:])
        src_before = contents(fresh)
        proc = self.run_cli(["create", "--dir", fresh, "--backup", out, "--stopped"])
        self.assertEqual(proc.returncode, 1, proc.stdout + proc.stderr)
        self.assertIn("catalog pack", proc.stderr)
        self.assertEqual(contents(fresh), src_before)
        self.assertFalse((fresh / "state/membership.lock").exists())
        self.assertFalse(out.exists())

    def test_raft_cluster_version_and_required_catalog_fields(self):
        # 1. Legacy catalog omitting cluster_version (like OpenRaft 0.9 fixture) succeeds.
        crate = Path(__file__).resolve().parents[2] / "engine/crates/hourwing-cluster"
        legacy_fixture = (crate / "src/control_plane/testdata/openraft-0.9-raft-state.json").read_bytes()
        (self.state / "node-1/raft-state.json").write_bytes(legacy_fixture)
        no_ver = raft_state()
        del no_ver["catalog"]["cluster_version"]
        write_json(self.state / "node-2/raft-state.json", no_ver)

        # Large (>= RAFT_CHUNK) Raft image with explicit cluster_version=1 after huge tablets
        # and escaped "\\u0063atalog" key must succeed.
        large_ok = raft_state()
        large_ok["log"] = {"1": "x" * (offline.RAFT_CHUNK + 1024)}
        large_ok["catalog"]["tablets"] = [{"id": 1, "pad": "y" * 2048}]
        raw_large_ok = json.dumps(large_ok).replace('"catalog":', r'"\u0063atalog":', 1)
        (self.state / "node-3/raft-state.json").write_text(raw_large_ok, encoding="utf-8")
        # Also verify small chunk boundary splitting across catalog/cluster_version.
        with patch.object(offline, "RAFT_CHUNK", 37):
            offline.check_raft(io.BytesIO(raw_large_ok.encode("utf-8")))
            offline.check_raft(io.BytesIO(json.dumps(no_ver).encode("utf-8")))

        created = self.run_cli(self.create)
        self.assertEqual(created.returncode, 0, created.stderr)
        digest = created.stdout.strip().split("sha256=")[1]
        self.assertEqual(self.run_cli(self.verify + ["--sha256", digest]).returncode, 0)
        self.assertEqual(self.run_cli(self.plan + ["--sha256", digest]).returncode, 0)
        self.assertEqual(self.run_cli(self.restore + ["--sha256", digest]).returncode, 0)
        self.assertEqual(contents(self.host), contents(self.target))

        # A matching digest cannot authorize an unsupported cluster_version.
        v2_state = raft_state()
        v2_state["catalog"]["cluster_version"] = 2
        tampered_raft = self.bundle / "data/state/node-1/raft-state.json"
        write_json(tampered_raft, v2_state)
        tampered_raft.chmod(0o600)
        forged_digest = self.resign_bundle()
        bundle_before = contents(self.bundle)
        target2 = self.base / "restored-cv2"
        for cmd in (self.verify + ["--sha256", forged_digest],
                    self.plan + ["--sha256", forged_digest],
                    ["restore", "--dir", target2, "--backup", self.bundle, "--stopped",
                     "--sha256", forged_digest]):
            proc = self.run_cli(cmd)
            self.assertEqual(proc.returncode, 1, proc.stdout + proc.stderr)
            self.assertEqual(proc.stdout, "")
            self.assertIn("cluster_version", proc.stderr)
        self.assertEqual(contents(self.bundle), bundle_before)
        self.assertFalse(target2.exists())

        # 2. Unsupported/invalid cluster_version, duplicate keys, and missing catalog fields
        # on a fresh source (no membership.lock) must fail and preserve original untouched.
        fresh = self.base / "fresh-raft"
        host_fixture(fresh)
        out = self.base / "fresh-raft-bundle"
        raft_path = fresh / "state/node-1/raft-state.json"
        for bad_ver in (0, 2, 3, -1, None, "1", True, 1.0):
            bad = raft_state()
            bad["catalog"]["cluster_version"] = bad_ver
            write_json(raft_path, bad)
            src_before = contents(fresh)
            proc = self.run_cli(["create", "--dir", fresh, "--backup", out, "--stopped"])
            self.assertEqual(proc.returncode, 1, f"bad_ver={bad_ver!r}: {proc.stdout}{proc.stderr}")
            self.assertIn("cluster_version", proc.stderr)
            self.assertEqual(contents(fresh), src_before)
            self.assertFalse((fresh / "state/membership.lock").exists())
            self.assertFalse(out.exists())

        # Large (>= RAFT_CHUNK) Raft image with cluster_version=2 placed AFTER huge tablets.
        large_v2_prefix = (
            '{"log":{"1":"' + ("x" * (offline.RAFT_CHUNK + 64)) + '"},'
            '"last_membership":{},"snapshots_built":0,"snapshots_installed":0,'
            '"catalog":{"catalog_version":1,"storage_nodes":{},"tablets":['
            + ('{"p":"' + "z" * 4096 + '"},') * 16 + '{}],'
            '"cluster_version":2}}'
        )
        raft_path.write_text(large_v2_prefix, encoding="utf-8")
        src_before = contents(fresh)
        proc = self.run_cli(["create", "--dir", fresh, "--backup", out, "--stopped"])
        self.assertEqual(proc.returncode, 1, proc.stdout + proc.stderr)
        self.assertIn("cluster_version", proc.stderr)
        self.assertEqual(contents(fresh), src_before)
        self.assertFalse((fresh / "state/membership.lock").exists())
        with patch.object(offline, "RAFT_CHUNK", 37):
            with self.assertRaisesRegex(offline.BackupError, "cluster_version"):
                offline.check_raft(io.BytesIO(large_v2_prefix.encode("utf-8")))

        # Duplicate cluster_version smuggling in both small and large images is refused.
        dup_small = json.dumps(raft_state()).replace(
            '"cluster_version": 1', '"cluster_version": 2, "cluster_version": 1', 1)
        dup_large = large_v2_prefix.replace(
            '"cluster_version":2', '"cluster_version":2,"cluster_version":1', 1)
        for payload in (dup_small, dup_large):
            raft_path.write_text(payload, encoding="utf-8")
            src_before = contents(fresh)
            proc = self.run_cli(["create", "--dir", fresh, "--backup", out, "--stopped"])
            self.assertEqual(proc.returncode, 1, proc.stdout + proc.stderr)
            self.assertIn("duplicate", proc.stderr)
            self.assertEqual(contents(fresh), src_before)
            self.assertFalse((fresh / "state/membership.lock").exists())

        # Missing required catalog fields (e.g., empty catalog {}) is refused in small & large.
        for missing_key in ("catalog_version", "storage_nodes", "tablets"):
            broken = raft_state()
            del broken["catalog"][missing_key]
            write_json(raft_path, broken)
            src_before = contents(fresh)
            proc = self.run_cli(["create", "--dir", fresh, "--backup", out, "--stopped"])
            self.assertEqual(proc.returncode, 1, proc.stdout + proc.stderr)
            self.assertIn("missing or invalid Raft state fields", proc.stderr)
            self.assertEqual(contents(fresh), src_before)
            self.assertFalse((fresh / "state/membership.lock").exists())

    def test_single_node_directory_refused_without_modifying_source(self):
        single = self.base / "single-host"
        out = self.base / "single-backup"
        single_node_fixture(single, manifest_v2=True)
        before = contents(single)
        proc = self.run_cli(["create", "--dir", single, "--backup", out, "--stopped"])
        self.assertEqual(proc.returncode, 1, proc.stdout + proc.stderr)
        self.assertIn("single-node", proc.stderr)
        self.assertEqual(contents(single), before)
        self.assertFalse((single / "state/membership.lock").exists())
        self.assertFalse(out.exists())

        # Interrupted single-node first start with bootstrap-1.json refuses and preserves marker.
        marker = single / "state/bootstrap-1.json"
        write_json(marker, 1)
        before_boot = contents(single)
        proc = self.run_cli(["create", "--dir", single, "--backup", out, "--stopped"])
        self.assertEqual(proc.returncode, 1, proc.stdout + proc.stderr)
        self.assertIn("Do not delete", proc.stderr)
        self.assertEqual(contents(single), before_boot)
        self.assertFalse((single / "state/membership.lock").exists())
        marker.unlink()

        # Single-node directory that already has a stray membership.lock is still refused intact.
        (single / "state/membership.lock").touch(mode=0o600)
        before_stray = contents(single)
        proc = self.run_cli(["create", "--dir", single, "--backup", out, "--stopped"])
        self.assertEqual(proc.returncode, 1, proc.stdout + proc.stderr)
        self.assertIn("single-node", proc.stderr)
        self.assertEqual(contents(single), before_stray)
        self.assertFalse(out.exists())

    def test_refused_create_preserves_source_without_membership_lock(self):
        # Missing host.json / cluster.json / core metadata, unknown identity format, or busy node lock
        # must never mutate a stopped 3-node source (no membership.lock created).
        for rel, expected_err in [
            ("state/host.json", "missing managed host settings"),
            ("state/cluster.json", "missing managed cluster manifest"),
            ("state/node-2/tablet-enrolled", "filesystem error"),
            ("state/node-3/tablet-identity.json", "filesystem error"),
            ("state/node-1/raft-state.json", "filesystem error"),
            ("state/node-1/node-1/MANIFEST", "filesystem error"),
            ("state/tls/ca.key", "filesystem error"),
        ]:
            fresh = self.base / f"missing-{rel.replace('/', '_')}"
            host_fixture(fresh)
            (fresh / rel).unlink()
            before = contents(fresh)
            out = self.base / f"out-{rel.replace('/', '_')}"
            proc = self.run_cli(["create", "--dir", fresh, "--backup", out, "--stopped"])
            self.assertEqual(proc.returncode, 1, proc.stdout + proc.stderr)
            self.assertIn(expected_err, proc.stderr)
            self.assertEqual(contents(fresh), before)
            self.assertFalse((fresh / "state/membership.lock").exists())
            self.assertFalse(out.exists())

        # Unknown tablet-identity format version (2) and unknown enrollment version.
        for label, mutate, needle in [
            ("id-v2", lambda d: write_json(
                d / "state/node-1/tablet-identity.json",
                {**json.loads((d / "state/node-1/tablet-identity.json").read_bytes()), "format": 2}),
             "node identity"),
            ("enroll-v2", lambda d: (d / "state/node-1/tablet-enrolled").write_bytes(b"hourwing-tablet-v2\n"),
             "invalid tablet enrollment"),
            ("bootstrap", lambda d: write_json(d / "state/bootstrap-2.json", 2),
             "Do not delete"),
        ]:
            fresh = self.base / f"bad-{label}"
            host_fixture(fresh)
            mutate(fresh)
            before = contents(fresh)
            out = self.base / f"out-{label}"
            proc = self.run_cli(["create", "--dir", fresh, "--backup", out, "--stopped"])
            self.assertEqual(proc.returncode, 1, proc.stdout + proc.stderr)
            self.assertIn(needle, proc.stderr)
            self.assertEqual(contents(fresh), before)
            self.assertFalse((fresh / "state/membership.lock").exists())
            self.assertFalse(out.exists())


if __name__ == "__main__":
    unittest.main()

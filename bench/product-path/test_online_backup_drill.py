# SPDX-License-Identifier: Apache-2.0
"""Offline wiring regressions. No sockets, executables, TLS keys or product processes."""

import base64
from contextlib import ExitStack, redirect_stderr, redirect_stdout
import importlib.util
import io
import json
from pathlib import Path
import struct
import subprocess
import sys
import tempfile
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch
from urllib.parse import parse_qs, urlsplit

import test_backup_cut_audit as fixture
from wire import snappy_literal


spec = importlib.util.spec_from_file_location("drill", Path(__file__).with_name("online-backup-drill.py"))
drill = importlib.util.module_from_spec(spec)
spec.loader.exec_module(drill)
SOURCE_CA = "1" * 64
FRESH_CA = "f" * 64


def posted_batch(payload):
    """Decode the probe's single Snappy literal and RW1 samples from the HTTP body."""
    def varint(stream):
        value = 0
        for shift in range(0, 64, 7):
            byte = stream.read(1)[0]
            value |= (byte & 127) << shift
            if byte < 128:
                return value
        raise AssertionError("invalid probe varint")

    def fields(raw):
        stream = io.BytesIO(raw)
        while stream.tell() < len(raw):
            number, wire_type = divmod(varint(stream), 8)
            if wire_type == 2:
                value = stream.read(varint(stream))
            elif wire_type == 1:
                value, = struct.unpack("<d", stream.read(8))
            elif wire_type == 0:
                value = varint(stream)
            else:
                raise AssertionError("unexpected probe wire type")
            yield number, value

    raw = payload[-varint(io.BytesIO(payload)):]
    if snappy_literal(raw) != payload:
        raise AssertionError("expected one Snappy literal")
    points, metadata = [], {}
    for number, record in fields(raw):
        if number == 3:
            meta = dict(fields(record))
            if meta[1] != 2:
                raise AssertionError("expected gauge metadata")
            metadata[meta[2].decode()] = [dict(type="gauge", help=meta[4].decode(), unit=meta[5].decode())]
        elif number == 1:
            labels, samples = {}, []
            for tag, item in fields(record):
                pair = dict(fields(item))
                if tag == 1:
                    labels[pair[1].decode()] = pair[2].decode()
                elif tag == 2:
                    samples.append(pair)
                else:
                    raise AssertionError("unexpected time series field")
            points.extend(dict(metric=labels, timestamps=[s[2]], values=[s[1]]) for s in samples)
        else:
            raise AssertionError("unexpected remote write field")
    return points, metadata


class OnlineBackupDrill(unittest.TestCase):
    def setUp(self):
        stack = ExitStack()
        self.addCleanup(stack.close)
        root = Path(stack.enter_context(tempfile.TemporaryDirectory())).resolve()
        self.out = root / "evidence"
        self.out.mkdir()
        self.work = root / "work"
        self.work.mkdir()
        binary = root / "hourwing"
        binary.write_bytes(b"offline fixture")
        self.runbook = drill.Drill(binary, self.work, self.out, {})
        self.commands, self.procs, self.posts, self.reads = [], [], [], {}
        self.accepted = []
        self.drop_continuous_point = False
        self.cutting, self.overlap = threading.Event(), threading.Event()
        self.cut_failure = self.bad_r = self.bad_d = self.stop_failure = False
        self.write_failure = False
        self.blue_metadata = None
        self.fresh_ca = FRESH_CA
        stack.enter_context(patch("socket.socket", side_effect=AssertionError("network")))
        stack.enter_context(patch.object(drill.latency, "free_ports", return_value=range(9101, 9107)))
        stack.enter_context(patch.object(subprocess, "Popen", side_effect=self.launch))
        stack.enter_context(patch.object(subprocess, "run", side_effect=self.command))
        stack.enter_context(patch.object(drill.latency, "reap", side_effect=self.reap))
        stack.enter_context(patch.object(drill.latency, "post", side_effect=self.post))
        stack.enter_context(patch.object(drill.latency, "get", side_effect=self.get))
        stack.enter_context(patch.object(drill.scale, "ready", return_value=True))
        stack.enter_context(patch.object(drill.scale, "verify_replicas", return_value=64))
        stack.enter_context(patch.object(drill, "ca_digest", side_effect=lambda tls:
                                        SOURCE_CA if tls == self.runbook.source / "tls" else self.fresh_ca))

    def launch(self, argv, **kwargs):
        self.assertEqual("--tablet-bootstrap" in argv, len(self.procs) < 3)
        self.assertTrue(argv[argv.index("--listen") + 1].startswith("127.0.0.1:"))
        self.assertTrue(Path(argv[argv.index("--tablet-cluster-dir") + 1]).is_dir())
        proc = Mock(pid=len(self.procs) + 1, returncode=None)
        proc.poll.side_effect = lambda: proc.returncode
        self.procs.append(proc)
        return proc

    def reap(self, proc, timeout):
        proc.terminate.assert_called_once_with()
        proc.returncode = 1 if self.stop_failure else 0
        return proc.returncode, SimpleNamespace(ru_maxrss=0, ru_utime=0, ru_stime=0)

    def post(self, port, path, payload):
        self.posts.append(payload)
        if self.cutting.is_set():
            self.overlap.set()
        points, metadata = posted_batch(payload)
        if self.write_failure and not metadata:
            self.write_failure = False
            return 429, b"private error"
        if self.cut_failure:
            if len(self.posts) == 1:
                raise TimeoutError
            if len(self.posts) == 2:
                return 503, b"private error"
        self.accepted.append((urlsplit(path).path.split("/")[2], points, metadata))
        return 204, b""

    def get(self, port, path, **kwargs):
        if path == "/-/ready":
            return 200, b""
        if path == "/api/v1/status/cluster":
            nodes = [dict(node_id=i, pid=p.pid, retention_period_ms=None, reachable=True, healthy=True)
                     for i, p in enumerate(self.procs[-3:], 1)]
            data = dict(mode="product", replication_factor=2, cluster="query-latency", nodes=nodes)
            return 200, fixture.encode(dict(status="success", data=data))
        url = urlsplit(path)
        route, kind = url.path.split("/")[2], url.path.split("/")[-1]
        if kind == "metadata" and url.query:
            family = parse_qs(url.query)["metric"][0]
            return 200, fixture.metadata({family: meta[family] for owner, _, meta in self.accepted
                                          if owner == route and family in meta})
        batches = [(points, meta) for owner, points, meta in self.frozen if owner == route]
        if kind == "export":
            rows = []
            for points, meta in batches:
                if self.drop_continuous_point and not meta and points:
                    points = points[1:]
                    self.drop_continuous_point = False
                rows.extend(points)
            raw = b"".join(fixture.encode(point) + b"\n" for point in rows)
        else:
            self.assertEqual(kind, "metadata")
            if route == drill.ROUTES[1] and self.blue_metadata is not None:
                return self.blue_metadata
            raw = fixture.metadata({name: records for _, meta in batches for name, records in meta.items()})
        self.reads[route, kind] = raw
        return 200, raw

    def command(self, argv, **kwargs):
        self.assertFalse(kwargs.get("shell", False))
        self.assertEqual(kwargs["env"]["no_proxy"], "*")
        self.assertTrue(kwargs["check"])
        if argv[1] == "cert":
            self.assertEqual(argv[-2:], ["--nodes", "3"])
            argv[3].mkdir()
            self.commands.append("cert")
            return SimpleNamespace(stdout=b"private cert output")

        self.assertEqual(argv[:4], [sys.executable, "-I", "-B", drill.CLI])
        # Parse every argument with the product CLI itself, without invoking it.
        args = drill.audit.online.build_parser().parse_args(list(map(str, argv[4:])))
        key = args.command
        self.commands.append(key)
        if hasattr(args, "url"):
            self.assertEqual(args.url, "http://127.0.0.1:9101")
            self.assertIsNone(args.bearer_token_file)
        if hasattr(args, "receipt_sha256"):
            self.assertEqual(args.receipt_sha256, self.r)
        if hasattr(args, "sha256"):
            self.assertEqual(args.sha256, self.d)
        if key == "cut":
            # Snapshot only successful HTTP posts. The writer awakened during
            # this cut and the later markers cannot alter the frozen batches.
            self.frozen = tuple(self.accepted)
            self.cutting.set()
            self.assertTrue(self.overlap.wait(3))
            self.cutting.clear()
            if self.cut_failure:
                raise subprocess.TimeoutExpired(argv, 120)
            self.cut = args.cut_id
            receipt = fixture.receipt(self.cut)
            receipt["cluster"] = "query-latency"
            for node in receipt["nodes"]:
                path = self.runbook.source / f'data-{node["node_id"]}' / "backups-v2" / self.cut
                path.mkdir(parents=True)
                node["snapshot_dir"] = str(path)
            self.raw = fixture.receipt_bytes(receipt)
            self.r = fixture.sha(self.raw) if not self.bad_r else "0" * 64
            args.receipt.write_bytes(self.raw)
            fields = f"cut={self.cut} receipt_sha256={self.r}"
        elif key == "export-node":
            self.assertEqual(args.snapshot, self.runbook.source / f"data-{args.node}" / "backups-v2" / self.cut)
            fields = f"node={args.node} cut={self.cut}"
        elif key == "assemble":
            self.assertEqual(args.node_dir, [f"{n}={self.work}/export-{n}" for n in drill.NODES])
            manifest, self.d = fixture.manifest(self.raw)
            (args.backup / "data").mkdir(parents=True)
            (args.backup / "data" / "cut-receipt.json").write_bytes(self.raw)
            (args.backup / "manifest.jsonl").write_bytes(manifest)
            fields = f"cut={self.cut} sha256={self.d}"
        elif key == "verify":
            digest = "0" * 64 if self.bad_d else self.d
            fields = f"format=hourwing-online-v2 sha256={digest}"
        elif key == "cleanup":
            fields = f"cut={self.cut} nodes=3"
        else:
            self.assertEqual(key, "restore")
            self.assertEqual(args.isolation, "source-stopped")
            self.assertEqual(args.new_tls_dir, self.runbook.fresh / "tls")
            self.assertEqual([p.poll() for p in self.procs], [0, 0, 0])
            self.assertEqual(self.commands[-2], "cert")
            args.out.mkdir()
            (args.out / "tls").mkdir()
            config = (self.runbook.source / "cluster.json").read_bytes()
            (args.out / "cluster.json").write_bytes(config)
            meta = b"synthetic metadata"
            for i in drill.NODES:
                disk = args.out / f"node-{i}"
                disk.mkdir()
                (disk / "cluster_meta.json").write_bytes(meta)
            proof = dict(isolation=args.isolation, published_nodes=list(drill.NODES),
                         source_ca_sha256=SOURCE_CA, new_ca_sha256=FRESH_CA,
                         has_merged_cluster_meta=True, merged_cluster_meta_sha256=fixture.sha(meta))
            (args.out / "derived-metadata-manifest.json").write_bytes(fixture.encode(proof))
            fields = f"isolation=source-stopped nodes=3 sha256={self.d}"
        return SimpleNamespace(stdout=f"{key} OK {fields}\n".encode())

    def required_points(self):
        # Count client acknowledgements independently of the simulated store.
        ledger = json.loads((self.out / "ledger.json").read_bytes())
        before = [w for w in ledger["writes"]
                  if w["status"] == 204 and w["end_ns"] < ledger["cut"]["start_ns"]]
        self.assertEqual({w["route"] for w in before if w["metadata"] is not None}, set(drill.ROUTES))
        self.assertTrue(any(w["metadata"] is None for w in before))
        return sum(len(w["values"]) for w in before)

    def test_single_cut_real_ledger_and_audit_with_both_tenants(self):
        self.assertEqual(self.runbook.run(), "covered")
        self.assertEqual(self.commands, ["cert", "cut", "export-node", "export-node", "export-node",
                                         "assemble", "verify", "cleanup", "cert", "restore"])
        report = self.runbook.report
        self.assertEqual([c["stage"] for c in report["commands"]].count("cut"), 1)
        self.assertEqual(report["commands"][-1]["start_ns"], report["restore_start_ns"])
        self.assertLess(report["source_stop"]["confirmed_ns"], report["restore_start_ns"])
        self.assertEqual(len(report["restored_stop"]["exits"]), 3)
        self.assertEqual((self.out / "R.sha256").read_text().strip(), self.r)
        self.assertEqual((self.out / "D.sha256").read_text().strip(), self.d)
        ledger = json.loads((self.out / "ledger.json").read_bytes())
        self.assertEqual(ledger["sealed_count"], len(self.posts))
        self.assertEqual(len(set(self.posts)), len(self.posts))
        result = json.loads((self.out / "audit.json").read_bytes())
        self.assertEqual(result["samples"]["required_present"], self.required_points())
        self.assertGreater(result["samples"]["overlap"], 0)
        self.assertGreater(result["samples"]["overlap_absent"], 0)
        self.assertEqual(result["metadata"]["required_present"], 2)
        self.assertEqual(result["metadata"]["forbidden"], 2)
        for i, route in enumerate(drill.ROUTES):
            for kind, suffix in (("export", "jsonl"), ("metadata", "json")):
                path = self.out / "readback" / f"{kind}-{i}.{suffix}"
                self.assertEqual(path.read_bytes(), self.reads[route, kind])
                self.assertEqual(path.stat().st_mode & 0o077, 0)

    def test_missing_metadata_read_is_incomplete_despite_valid_samples(self):
        self.blue_metadata = 503, b"private error"
        self.assertEqual(self.runbook.run(), "incomplete")
        result = json.loads((self.out / "audit.json").read_bytes())
        self.assertEqual(result["gaps"]["invalid_or_missing_metadata_read"], 1)
        self.assertEqual(result["samples"]["required_present"], self.required_points())

    def test_one_lost_acknowledged_continuous_point_is_a_violation(self):
        self.drop_continuous_point = True
        self.assertEqual(self.runbook.run(), "violation")
        result = json.loads((self.out / "audit.json").read_bytes())
        self.assertEqual(result["violations"], {"missing_acknowledged_samples": 1})
        self.assertEqual(result["samples"]["required_present"], self.required_points() - 1)

    def test_lost_acknowledged_metadata_is_a_violation(self):
        self.blue_metadata = 200, fixture.metadata({})
        self.assertEqual(self.runbook.run(), "violation")
        result = json.loads((self.out / "audit.json").read_bytes())
        self.assertEqual(result["violations"]["missing_acknowledged_metadata"], 1)

    def test_cut_failure_preserves_write_attempts_and_never_retries(self):
        self.cut_failure = True
        with self.assertRaises(subprocess.TimeoutExpired):
            self.runbook.run()
        self.assertEqual(self.commands, ["cert", "cut"])
        self.assertEqual([p.poll() for p in self.procs], [0, 0, 0])
        journal = (self.out / "attempts.jsonl").read_bytes()
        self.assertNotIn(b"private error", journal)
        rows = [json.loads(line) for line in journal.splitlines()]
        self.assertEqual([r["status"] for r in rows if "status" in r][:3], ["timeout", 503, 204])
        self.assertEqual(sum("snappy" in r for r in rows), len(self.posts))
        pairs = zip(rows[::2], rows[1::2], drill.latency.post.call_args_list, strict=True)
        for sequence, (start, end, sent) in enumerate(pairs, 1):
            self.assertEqual((start["sequence"], end["sequence"]), (sequence, sequence))
            self.assertEqual(start["path"], sent.args[1])
            self.assertEqual(base64.b64decode(start["snappy"], validate=True), sent.args[2])
            self.assertGreater(start["at_unix_ms"], 0)
            self.assertGreater(end["at_unix_ms"], 0)
            self.assertLessEqual(start["start_ns"], end["end_ns"])
            self.assertIn("status", end)
        self.assertFalse((self.out / "ledger.json").exists())

    def test_wrong_independent_receipt_pin_prevents_export(self):
        self.bad_r = True
        with self.assertRaisesRegex(RuntimeError, "receipt pin"):
            self.runbook.run()
        self.assertEqual(self.commands, ["cert", "cut"])

    def test_snapshot_path_from_peer_cannot_select_another_directory(self):
        original = fixture.receipt_bytes

        def change_path(receipt):
            receipt["nodes"][0]["snapshot_dir"] = str(self.out)
            return original(receipt)

        with patch.object(fixture, "receipt_bytes", change_path), self.assertRaisesRegex(
                RuntimeError, "snapshot outside"):
            self.runbook.run()
        self.assertEqual(self.commands, ["cert", "cut"])
        self.assertFalse((self.out / "cut.json").exists())

    def test_wrong_verified_digest_prevents_cleanup_and_restore(self):
        self.bad_d = True
        with self.assertRaisesRegex(RuntimeError, "unverified bundle"):
            self.runbook.run()
        self.assertEqual(self.commands[-1], "verify")
        self.assertEqual((self.out / "D.sha256").read_text().strip(), self.d)

    def test_failed_write_survives_successful_cut_and_readback(self):
        self.write_failure = True
        self.assertEqual(self.runbook.run(), "incomplete")
        ledger = json.loads((self.out / "ledger.json").read_bytes())
        first_continuous = next(w for w in ledger["writes"] if w["metadata"] is None)
        self.assertEqual(first_continuous["status"], 429)
        self.assertEqual(len(set(self.posts)), len(self.posts))
        result = json.loads((self.out / "audit.json").read_bytes())
        self.assertEqual(result["gaps"]["write_non_204"], 1)
        self.assertEqual(result["samples"]["unconfirmed"], len(first_continuous["values"]))
        self.assertEqual(result["samples"].get("unconfirmed_present", 0), 0)

    def test_one_bad_exit_reaps_remaining_owned_processes_and_blocks_restore(self):
        self.stop_failure = True
        with self.assertRaises(RuntimeError):
            self.runbook.run()
        self.assertNotIn("restore", self.commands)
        self.assertNotIn("confirmed_ns", self.runbook.report["source_stop"])
        for p in self.procs[1:]:
            p.kill.assert_called_once_with()
            p.wait.assert_called_once()

    def test_reused_ca_prevents_restore_command(self):
        self.fresh_ca = SOURCE_CA
        with self.assertRaisesRegex(RuntimeError, "CA reused"):
            self.runbook.run()
        self.assertNotIn("restore", self.commands)

    def test_no_remote_or_work_options_or_implicit_execution(self):
        for opt in ("--url", "--work", "--bearer-token-file", "--command", "--run"):
            err = io.StringIO()
            with redirect_stderr(err), self.assertRaises(SystemExit):
                drill.main(["--run-local", sys.executable, opt, "sensitive"])
            self.assertNotIn("sensitive", err.getvalue())
        with redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            drill.main([sys.executable])
        self.assertFalse(self.commands)

    def test_failure_does_not_publish_keys_logs_or_exception_details(self):
        def fail(run):
            (run.root / "ca.key").write_bytes(b"PRIVATE KEY")
            (run.root / "node.log").write_bytes(b"sensitive")
            self.scratch = run.root
            raise RuntimeError("sensitive")

        output = io.StringIO()
        with patch.object(drill.Drill, "run", fail), redirect_stdout(output):
            self.assertEqual(drill.main(["--run-local", sys.executable]), 2)
        self.assertFalse(self.scratch.exists())
        self.assertNotIn("sensitive", output.getvalue())
        evidence = Path(json.loads(output.getvalue())["evidence"])
        self.addCleanup(evidence.rmdir)
        self.addCleanup((evidence / "drill.json").unlink)
        self.assertEqual([p.name for p in evidence.iterdir()], ["drill.json"])
        self.assertNotIn(b"sensitive", (evidence / "drill.json").read_bytes())
        with self.assertRaises(RuntimeError):
            drill.retain(self.out / "unsafe", b"-----BEGIN PRIVATE KEY-----")
        self.assertFalse((self.out / "unsafe").exists())


if __name__ == "__main__":
    unittest.main()

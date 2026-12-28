#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""One opt-in online backup drill on three disposable loopback storage processes.

    python3.13 -B bench/product-path/online-backup-drill.py --run-local engine/target/release/hourwing

Add --check-cleanup-inventory to retain inventory-{before,after}-{1,2,3}.json
and inventory-comparison.json around the same cleanup. Coverage additionally
requires three complete_to_absent observations bound to R with no trash.
Findings or missing evidence block coverage (exit 2 if the audit passed).
The readback verdict in audit.json is independent. Scans are point-in-time
observations on one host and cannot establish reclaimed space.

Requires Python 3.10+, a trusted product executable and openssl. Keep the private evidence
directory printed on stdout. Replay backup_cut_audit.py there with ledger.json,
cut.json, R.sha256 (receipt), manifest.jsonl, D.sha256 (bundle) and readback/.
The bundle, node logs, disks and both TLS trees are temporary. No external
cluster, credentials, work directory or command can be supplied.
Exit 0 = locally covered, 1 = violation, 2 = incomplete evidence.
"""

import argparse
import base64
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, ExitStack
from functools import partial
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import threading
import time
from types import SimpleNamespace

import backup_cut_audit as audit
from cluster import NODES, poll, require, sha256, utc_ms

HERE = Path(__file__).resolve().parent
CLI = HERE.parents[1] / "tools" / "backup" / "online.py"
spec = importlib.util.spec_from_file_location("offline_restore", HERE / "offline-restore.py")
offline_restore = importlib.util.module_from_spec(spec)
spec.loader.exec_module(offline_restore)
scale = offline_restore.online
latency = scale.latency
ROUTES = ("drill-red", "drill-blue")


def retain(path, raw):
    # Only synthetic requests, test responses, CLI proofs and counts go here.
    # Never copy a work tree, diagnostics response, log or subprocess output.
    require(b"PRIVATE KEY" not in raw and b"Authorization:" not in raw, "sensitive output")
    with audit.offline.regular(None, path, create=True) as stream:
        stream.write(raw)


def document(path, data):
    raw = (json.dumps(data, sort_keys=True, indent=2, allow_nan=False) + "\n").encode()
    retain(path, raw)
    return raw


def ca_digest(tls):
    der = audit.online.pem_to_der((tls / "ca.pem").read_bytes(), "CERTIFICATE")
    return hashlib.sha256(der).hexdigest()


def observe(group, authority):
    """Wait for readiness only. Never repeat a write, cut or evidence read."""
    def ready():
        require(all(p.poll() is None for p in group.procs.values()), "storage exited")
        code, body = latency.get(group.http[1], "/api/v1/status/cluster", timeout=3)
        if code != 200:
            return None
        status = audit.online.parse_json_strict(body, "cluster status")
        return status if scale.ready(status["data"], len(NODES)) else None

    status = poll("healthy loopback RF=2 cluster", ready, seconds=60)
    data = status["data"]
    require(data["mode"] == "product" and data["replication_factor"] == 2, "wrong topology")
    require({n["node_id"]: n["pid"] for n in data["nodes"]} ==
            {i: group.procs[i].pid for i in NODES}, "unexpected storage process")
    policy = audit.retention_evidence(status)
    # The generated manifest has no TTL. A finite policy needs clock bounds
    # that this collector cannot attest, even on an otherwise healthy server.
    require(all(n["retention_period_ms"] is None for n in policy["nodes"]), "unexpected TTL")
    # The restored node TLS directories intentionally contain no gateway key.
    peers = SimpleNamespace(work=authority, procs=group.procs)
    require(scale.verify_replicas(peers, data) == 64, "incomplete RF=2 coverage")
    return policy


def write_through_cut(port, evidence, policy, run_cut):
    ledger = audit.CutLedger(list(ROUTES))
    attempts = evidence / "attempts.jsonl"
    retain(attempts, b"")
    get = partial(latency.get, port)
    started, stop = threading.Event(), threading.Event()

    def write(route, sequence, marker=False):
        def record(**fields):
            # cluster.event reserves "path" for its file. Keep the HTTP path in the journal.
            row = {"at_unix_ms": utc_ms(), "sequence": sequence, **fields}
            with attempts.open("a") as stream:
                stream.write(json.dumps(row, allow_nan=False) + "\n")

        # seal() cannot succeed after a failed cut. Preserve the actual outgoing
        # body and status independently, including requests without a completion.
        def post(path, body):
            record(start_ns=time.monotonic_ns(), path=path, snappy=base64.b64encode(body).decode("ascii"))
            code, response = latency.post(port, path, body)
            # Preserve the write result before a marker's separate metadata GET.
            record(end_ns=time.monotonic_ns(), status=code, response_sha256=hashlib.sha256(response).hexdigest())
            return code, response

        status = ledger.write(route, utc_ms(), [sequence, -sequence], post,
                              metadata_get=get if marker else None)
        if status in ("timeout", "transport"):
            record(end_ns=time.monotonic_ns(), status=status)

    def continuous():
        sequence = len(ROUTES) + 1
        while not stop.is_set():
            write(ROUTES[(sequence - 1) % len(ROUTES)], sequence)
            started.set()
            sequence += 1
            stop.wait(0.02)
        return sequence

    for i, route in enumerate(ROUTES, 1):
        write(route, i, marker=True)
    with ThreadPoolExecutor(max_workers=1) as pool:
        writer = pool.submit(continuous)
        try:
            require(started.wait(15), "writer did not start")
            digest = ledger.cut(run_cut)
        finally:
            stop.set()
            next_sequence = writer.result()
    for i, route in enumerate(ROUTES, next_sequence):
        write(route, i, marker=True)
    retain(evidence / "ledger.json", ledger.seal(policy))
    return digest


def ensure_exit(proc):
    if proc.poll() is None:
        proc.kill()
        proc.wait(timeout=10)


def inventory_tools():
    # Load only for the opt-in check. The inventory scripts also modify sys.path.
    previous = sys.path[:]
    try:
        sys.path.insert(0, str(CLI.parent))
        import snapshot_inventory
        import cluster_inventory
        return snapshot_inventory, cluster_inventory
    finally:
        sys.path[:] = previous


class Drill:
    def __init__(self, binary, root, evidence, report, *, check_cleanup_inventory=False):
        self.binary, self.root, self.evidence, self.report = binary, root, evidence, report
        self.source = root / "source"
        self.snapshot_roots = {n: self.source / f"data-{n}" / "backups-v2" for n in NODES}
        self.bundle = root / "bundle"
        self.restored = root / "restored"
        self.fresh = root / "fresh"
        self.receipt = evidence / "cut.json"
        self.check_cleanup_inventory = check_cleanup_inventory
        if check_cleanup_inventory:
            self.snapshot_inventory, self.cluster_inventory = inventory_tools()
            report["cleanup_inventory"] = {"covered": False, "strict_receipt_binding": True}

    def command(self, stage, argv):
        self.report["stage"] = stage
        # In particular, urllib must not pick up a proxy for the loopback cut.
        env = {"PATH": os.environ.get("PATH", os.defpath), "no_proxy": "*",
               "HOME": str(self.root), "TMPDIR": str(self.root)}
        entry = dict(stage=stage, start_ns=time.monotonic_ns())
        self.report.setdefault("commands", []).append(entry)
        if stage == "restore":
            # Check at the command boundary, before starting even the offline
            # restore CLI. A failed stop never publishes confirmed_ns.
            require(self.report["source_stop"]["confirmed_ns"] <
                    self.report["fresh_ca_ns"] <= entry["start_ns"], "unproven restore order")
            self.report["restore_start_ns"] = entry["start_ns"]
        result = subprocess.run(argv, cwd=self.root, env=env, stdin=subprocess.DEVNULL,
                                capture_output=True, check=True, timeout=120)
        entry["completed_ns"] = time.monotonic_ns()
        return result.stdout

    def cli(self, command, *args):
        raw = self.command(command, [sys.executable, "-I", "-B", CLI, command, *args])
        fields = raw.decode("ascii").split()
        require(fields[:2] == [command, "OK"] and len(raw.splitlines()) == 1, "missing CLI result")
        result = dict(field.split("=", 1) for field in fields[2:])
        require(len(result) == len(fields) - 2, "duplicate CLI field")
        return result

    def certify(self, work):
        work.mkdir(mode=0o700)
        tls = work / "tls"
        self.command("cert-" + work.name, [self.binary, "cert", "--out", tls, "--nodes", "3"])
        return ca_digest(tls)

    @contextmanager
    def serving(self, work, *, bootstrap):
        self.report["stage"] = "start-" + work.name
        group = latency.Cluster(work, self.binary, 2)
        try:
            group.launch(bootstrap, work.name)
            require(set(group.procs) == set(NODES), "missing child")
            group.wait_ready(90, 0.2)
            yield group
            self.report["stage"] = "stop-" + work.name
        finally:
            # Cluster.stop reaps via wait4 and clears procs. If it fails on one
            # child, still reap every other owned Popen, including partial starts.
            owned = group.procs.copy()
            stop = self.report[work.name + "_stop"] = {}
            try:
                with ExitStack() as cleanup:
                    for proc in owned.values():
                        cleanup.callback(ensure_exit, proc)
                    group.stop()
            finally:
                exits = [{"node": i, "pid": p.pid, "code": p.poll()} for i, p in sorted(owned.items())]
                stop["exits"] = exits
            require([e["node"] for e in exits] == list(NODES)
                    and len({e["pid"] for e in exits}) == len(NODES)
                    and all(e["code"] == 0 for e in exits), "unclean cluster shutdown")
            stop["confirmed_ns"] = time.monotonic_ns()

    def cut(self, url, cut_id):
        path = self.root / "cut.json"
        result = self.cli("cut", "--url", url, "--cut-id", cut_id, "--receipt", path, "--timeout", "60")
        r = audit.online.require_hex64(result["receipt_sha256"], "R")
        retain(self.evidence / "R.sha256", (r + "\n").encode())
        require(result["cut"] == cut_id, "cut ID differs")
        return path.read_bytes()

    def scan_inventory(self, phase, r):
        scan = {"start_ns": time.monotonic_ns(), "nodes": []}
        self.report["cleanup_inventory"][phase] = scan
        reports = []
        for node, root in self.snapshot_roots.items():
            path = self.evidence / f"inventory-{phase}-{node}.json"
            entry = {"node_id": node}
            scan["nodes"].append(entry)
            try:
                reading = self.snapshot_inventory.inventory(
                    root, node, receipt=self.receipt, receipt_sha256=r, include_receipt_binding=True)
                raw = document(path, reading)
                entry.update(report=path.name, report_sha256=hashlib.sha256(raw).hexdigest())
                reports.append((node, path))
            except self.snapshot_inventory.ReceiptError as exc:
                entry["error"] = exc.reason
            except Exception as exc:
                # Never substitute an empty scan or reuse a pre-existing file.
                # Keep collecting the other nodes without exposing paths.
                entry["error"] = type(exc).__name__
        scan["completed_ns"] = time.monotonic_ns()
        return reports

    def compare_inventory(self, r, before, after):
        check = self.report["cleanup_inventory"]
        result = self.cluster_inventory.reconcile_before_after(
            self.receipt, r, before, after, strict_receipt_binding=True)
        path = self.evidence / "inventory-comparison.json"
        document(path, result)
        summary = result["comparison_summary"]
        check.update(comparison=path.name, comparison_summary=summary,
                     reconciliation_status=result["reconciliation_status"])

        # A report from another observation could bind to the same R.
        # Match the bytes actually read by the reconciler to this run.
        for phase in ("before", "after"):
            saved = [(n["node_id"], n.get("report_sha256")) for n in check[phase]["nodes"]]
            compared = [(n["node_id"], rep["report_sha256"])
                        for n in result[phase]["nodes"] for rep in n["reports"]]
            check[phase]["reports_match"] = saved == compared
        check["covered"] = (
            check["command_succeeded"]
            and check["before"]["reports_match"] and check["after"]["reports_match"]
            and result["strict_receipt_binding"] is True
            and result["reconciliation_status"] == "clean_verified_receipt"
            and result["receipt"]["receipt_sha256"] == r
            and summary["expected_node_ids"] == list(NODES)
            and summary["complete_to_absent_node_ids"] == list(NODES)
            and not summary["after_trash_residual_node_ids"])

    @contextmanager
    def cleanup_inventory(self, r):
        if not self.check_cleanup_inventory:
            yield
            return
        check = self.report["cleanup_inventory"]
        check.update(receipt_sha256=r, command_succeeded=False, covered=False)
        before = self.scan_inventory("before", r)
        try:
            yield
            check["command_succeeded"] = True
        finally:
            # Observe even an ambiguous CLI outcome. Never suppress its failure
            # or allow an inventory error to skip the independent restore audit.
            after = self.scan_inventory("after", r)
            try:
                self.compare_inventory(r, before, after)
            except (self.snapshot_inventory.ReceiptError, self.cluster_inventory.InputError) as exc:
                check["error"] = exc.reason
            except Exception as exc:
                check["error"] = type(exc).__name__

    def backup(self, group, source_ca):
        port = group.http[1]
        url = f"http://127.0.0.1:{port}"
        policy = observe(group, self.source)
        self.report["stage"] = "write"
        digest = write_through_cut(port, self.evidence, policy, partial(self.cut, url))
        r = (self.evidence / "R.sha256").read_text().strip()
        require(digest == r, "CLI receipt pin differs")
        raw = (self.root / "cut.json").read_bytes()
        require(hashlib.sha256(raw).hexdigest() == r, "receipt changed after cut")
        receipt = audit.online.parse_json_strict(raw, "cut receipt")
        require(receipt["rf"] == 2 and receipt["source_ca_sha256"] == source_ca
                and receipt["cut_point"]["active_node_ids"] == list(NODES), "unexpected source")
        cut_id = receipt["cut_id"]
        snapshots = {n: root / cut_id for n, root in self.snapshot_roots.items()}
        for node in receipt["nodes"]:
            # Never follow a path supplied by a peer. Retained receipts name
            # only anonymous scratch directories under the system /tmp.
            path = snapshots[node["node_id"]]
            require(node["snapshot_dir"] == str(path) and path.resolve(strict=True) == path,
                    "snapshot outside owned directory")
        retain(self.receipt, raw)
        require(observe(group, self.source) == policy, "source policy changed")

        pinned = ["--receipt", self.receipt, "--receipt-sha256", r]
        exports = []
        for node, snapshot in snapshots.items():
            out = self.root / f"export-{node}"
            exported = self.cli("export-node", *pinned, "--node", str(node),
                                "--snapshot", snapshot, "--out", out)
            require(exported["node"] == str(node) and exported["cut"] == cut_id, "export mismatch")
            exports.extend(["--node-dir", f"{node}={out}"])
        target = ["--backup", self.bundle, "--hourwing-bin", self.binary]
        assembled = self.cli("assemble", *pinned, *exports, *target, "--config",
                             self.source / "cluster.json", "--tls-dir", self.source / "tls")
        d = audit.online.require_hex64(assembled["sha256"], "D")
        retain(self.evidence / "D.sha256", (d + "\n").encode())
        require(assembled["cut"] == cut_id, "assembled a different cut")
        verified = self.cli("verify", *target, "--sha256", d)
        require(verified["format"] == "hourwing-online-v2" and verified["sha256"] == d,
                "unverified bundle")
        retain(self.evidence / "manifest.jsonl", (self.bundle / "manifest.jsonl").read_bytes())
        with self.cleanup_inventory(r):
            cleaned = self.cli("cleanup", "--url", url, *pinned, *target, "--sha256", d)
            require(cleaned["cut"] == cut_id and cleaned["nodes"] == "3", "incomplete cleanup")
        return r, d

    def restore(self, source_ca, d):
        require("confirmed_ns" in self.report["source_stop"], "incomplete source shutdown")
        new_ca = self.certify(self.fresh)
        require(new_ca != source_ca, "source CA reused")
        self.report["fresh_ca_ns"] = time.monotonic_ns()
        result = self.cli("restore", "--backup", self.bundle, "--sha256", d,
                          "--hourwing-bin", self.binary, "--out", self.restored,
                          "--new-tls-dir", self.fresh / "tls", "--isolation", "source-stopped")
        require(result["isolation"] == "source-stopped" and result["sha256"] == d
                and result["nodes"] == "3", "restore pin or isolation mismatch")
        derived = (self.restored / "derived-metadata-manifest.json").read_bytes()
        proof = audit.online.parse_json_strict(derived, "restore proof")
        require(proof["isolation"] == "source-stopped" and proof["published_nodes"] == list(NODES)
                and proof["source_ca_sha256"] == source_ca and proof["new_ca_sha256"] == new_ca,
                "missing restore proof")
        retain(self.evidence / "derived-metadata-manifest.json", derived)
        require(proof["has_merged_cluster_meta"] is True, "missing merged metadata")
        merged = audit.online.require_hex64(proof["merged_cluster_meta_sha256"], "metadata")
        require((self.restored / "cluster.json").read_bytes() ==
                (self.source / "cluster.json").read_bytes(), "unexpected restore config")
        # Reopen the published disks without bootstrap using the same cluster
        # launcher. Only the directory names differ from its data-N layout.
        for n in NODES:
            require(ca_digest(self.restored / "tls" / f"node-{n}") == new_ca, "unexpected peer CA")
            disk = self.restored / f"node-{n}"
            require(sha256(disk / "cluster_meta.json") == merged, "missing published metadata")
            disk.rename(self.restored / f"data-{n}")
        layout = (self.source / "layout.json").read_bytes()
        for work in (self.restored, self.fresh):
            (work / "layout.json").write_bytes(layout)
        return result["sha256"]

    def readback(self, group, restored_d):
        self.report["stage"] = "readback"
        policy = observe(group, self.fresh)
        directory = self.evidence / "readback"
        directory.mkdir(mode=0o700)
        ledger = (self.evidence / "ledger.json").read_bytes()
        receipt = (self.bundle / "data" / "cut-receipt.json").read_bytes()
        require(receipt == self.receipt.read_bytes(), "bundle receipt differs")
        get = partial(latency.get, group.http[1])
        for name, raw in audit.readback_files(ledger, receipt, restored_d, policy, get):
            retain(directory / name, raw)
        require(observe(group, self.fresh) == policy, "restore policy changed")
        return directory

    def drill_verdict(self, audit_verdict):
        if self.check_cleanup_inventory:
            self.report["audit_verdict"] = audit_verdict
            if audit_verdict == "covered" and not self.report["cleanup_inventory"]["covered"]:
                return "incomplete"
        return audit_verdict

    def run(self):
        self.report["binary_sha256"] = sha256(self.binary)
        source_ca = self.certify(self.source)
        latency.Cluster.create(self.source, node_count=3, tablets=64,
                               route_key_shared_k={route: 8 for route in ROUTES})
        with self.serving(self.source, bootstrap=True) as group:
            r, d = self.backup(group, source_ca)
        restored_d = self.restore(source_ca, d)
        with self.serving(self.restored, bootstrap=False) as group:
            directory = self.readback(group, restored_d)
        self.report["stage"] = "audit"
        require((self.evidence / "R.sha256").read_text().strip() == r
                and (self.evidence / "D.sha256").read_text().strip() == d, "missing CLI pins")
        result = audit.audit(SimpleNamespace(
            ledger=self.evidence / "ledger.json", receipt=self.receipt, receipt_sha256=r,
            manifest=self.evidence / "manifest.jsonl", bundle_sha256=d, restored=directory))
        document(self.evidence / "audit.json", result)
        return self.drill_verdict(result["verdict"])


class Parser(argparse.ArgumentParser):
    def error(self, message):
        super().error("expected --run-local and a trusted hourwing executable, see --help")


def interrupted(signum, frame):
    raise KeyboardInterrupt


def main(argv=None):
    parser = Parser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter,
                    allow_abbrev=False)
    parser.add_argument("--run-local", required=True, action="store_true")
    parser.add_argument("--check-cleanup-inventory", action="store_true",
                        help="require strict read-only before/after checks on all three source nodes")
    parser.add_argument("binary", type=Path)
    args = parser.parse_args(argv)
    if sys.version_info < (3, 10):
        raise SystemExit("backup_cut_audit requires Python 3.10+ for strict sample pairing")
    if not args.binary.is_file() or not os.access(args.binary, os.X_OK):
        parser.error("invalid binary")
    tmp = Path("/tmp").resolve(strict=True)
    evidence = Path(tempfile.mkdtemp(prefix="hw-cut-evidence-", dir=tmp))
    report = {"verdict": "incomplete", "stage": "setup", "clock": "monotonic_ns"}
    try:
        with tempfile.TemporaryDirectory(prefix="hw-cut-", dir=tmp) as scratch:
            verdict = Drill(args.binary.resolve(strict=True), Path(scratch), evidence, report,
                            check_cleanup_inventory=args.check_cleanup_inventory).run()
        report.update(verdict=verdict, stage="finished")
    except (Exception, KeyboardInterrupt) as exc:
        # Exceptions can contain argv, HTTP bodies, key material or paths.
        report["error"] = type(exc).__name__
        if isinstance(exc, subprocess.CalledProcessError):
            report["exit_code"] = exc.returncode
    document(evidence / "drill.json", report)
    summary = dict(evidence=str(evidence), verdict=report["verdict"], stage=report["stage"])
    if args.check_cleanup_inventory:
        summary.update(audit_verdict=report.get("audit_verdict"),
                       cleanup_inventory_covered=report.get("cleanup_inventory", {}).get("covered", False))
    print(json.dumps(summary))
    return {"covered": 0, "violation": 1, "incomplete": 2}[report["verdict"]]


if __name__ == "__main__":
    os.umask(0o077)
    signal.signal(signal.SIGTERM, interrupted)
    sys.exit(main())

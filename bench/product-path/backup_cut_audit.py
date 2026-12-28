#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
r"""Offline audit of one continuous-write drill against docs/online-backup.md §1.

    python3 -B bench/product-path/backup_cut_audit.py --ledger ledger.json \
        --receipt cut.json --receipt-sha256 "$R" --manifest manifest.jsonl \
        --bundle-sha256 "$D" --restored readback

R and D are the independently retained outputs of online.py cut and assemble.
Use the manifest of the bundle actually verified and restored. This checks its
link to R and the node proofs. Full bundle verification, restore isolation and
trusted collection remain prerequisites. Only duplicates visible in the raw
responses can be counted. Keep each ledger and response below 128 MiB.
Exit 0 = covered, 1 = violation, 2 = incomplete evidence. Counts only.

Collector API (no transport, subprocess or file writes in this module):

* Create one CutLedger with fresh, exclusive user routes, including a second
  route for isolation. Each batch uses a unique gauge family, one nonzero
  float per series and one timestamp in ms. In one process, call write from
  writer threads. Supply synchronous, single-attempt post(path, snappy_body)
  and get(path) callbacks like query-latency.py, bound to the right cluster
  and route credentials.
  Return (HTTP status, full body bytes), raising on partial reads or timeout.
  Mark a write before the cut and another after completion with metadata_get.
  Let the first marker's source read finish before starting the cut. Keep
  ordinary writes running throughout. Don't reuse these families or retry.
* Call ledger.cut(run_cut) once. run_cut(cut_id) must issue a NEW online.py
  cut --cut-id ID --receipt FILE, wait for success and return FILE's exact
  bytes. Never substitute a status lookup of an earlier attempt. After joining
  writers save ledger.seal(source_retention) as private ledger.json.
* On the isolated restore, before fresh writes, save each (filename, bytes)
  from readback_files(ledger_bytes, bundle_cut_receipt_bytes, restored_D,
  restore_retention, get) privately under readback/. Preserve the raw bodies.
  Both retention arguments come from retention_evidence. The collector must
  supply stable policies and, for finite TTLs, a conservative upper bound on
  all storage clocks through the cut or through completion of restore reads.
  The declared routes and run-specific metric prefix bound the claim.
"""

from __future__ import annotations

import argparse
from collections import Counter
import hashlib
import http.client
import io
import json
import math
import os
from pathlib import Path
import re
import struct
import sys
import threading
import time
from urllib.parse import urlencode
import uuid

from wire import field, snappy_literal, varint

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "tools" / "backup"))
import offline  # noqa: E402
import online  # noqa: E402
sys.path.pop(0)

LEDGER = "hourwing-cut-ledger-v1"
READBACK = "hourwing-cut-readback-v1"
INPUT_ERRORS = (KeyError, ValueError, TypeError, OverflowError, OSError,
                RecursionError, offline.BackupError)


def _require(ok):
    if not ok:
        raise ValueError("invalid drill evidence")


def _json(doc):
    return json.dumps(doc, separators=(",", ":"), allow_nan=False).encode()


def _parse(raw):
    # The product parser rejects duplicate keys, including duplicate labels.
    return online.parse_json_strict(raw, "audit input")


def _sha(raw):
    return hashlib.sha256(raw).hexdigest()


def _uint(number, maximum=2**64 - 1):
    return type(number) is int and 0 <= number <= maximum


def _routes(routes):
    _require(isinstance(routes, list) and len(routes) == len(set(routes)) >= 2)
    for route in routes:
        _require(isinstance(route, str) and len(route) <= 128 and ".." not in route)
        segments = route.split(":")
        _require(len(segments) <= 2 and segments[0].lower() not in ("default", "platform"))
        for part in segments:
            _require(re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_.-]{0,63}", part)
                     and not part.endswith("."))


def _prefix(client):
    return f"hw_cut_{client}_"


def _metadata(family):
    return {"type": "gauge", "help": f"drill {family}", "unit": "seconds"}


def _points(timestamp_ms, values):
    _require(_uint(timestamp_ms, 2**63 - 1) and timestamp_ms > 0)
    _require(isinstance(values, list) and values)
    # Only unambiguous finite float markers, with no integer -> f64 rounding.
    for value in values:
        _require(type(value) in (float, int) and math.isfinite(value)
                 and abs(value) <= 2**53 - 1 and value != 0)


def _payload(family, timestamp_ms, values, metadata):
    """Remote Write 1.0, one distinct series per point and optionally field 3."""
    raw = bytearray()
    for i, value in enumerate(values):
        labels = field(1, field(1, b"__name__") + field(2, family.encode()))
        labels += field(1, field(1, b"s") + field(2, str(i).encode()))
        sample = b"\x09" + struct.pack("<d", value) + b"\x10" + varint(timestamp_ms)
        raw += field(1, labels + field(2, sample))
    if metadata:
        record = _metadata(family)
        raw += field(3, b"\x08\x02" + field(2, family.encode())
                     + field(4, record["help"].encode()) + field(5, record["unit"].encode()))
    return snappy_literal(bytes(raw))


def _request(call, *args):
    try:
        status, body = call(*args)
    except TimeoutError:
        return "timeout", b""
    except (OSError, http.client.HTTPException):
        return "transport", b""
    _require(type(status) is int and 100 <= status <= 599 and isinstance(body, bytes))
    return status, body if status == 200 else b""


class CutLedger:
    """One instance per process/drill. The CLI never invokes these callbacks."""

    def __init__(self, routes):
        _routes(routes)
        self.routes = list(routes)
        self.client = uuid.uuid4().hex
        self._pid = os.getpid()
        self._lock = threading.Lock()
        self._writes = []
        self._cut = None
        self._sealed = False

    def _reserve(self, *, cut=False):
        # Register before IO so a failed callback or an in-flight request can't
        # silently vanish from a sealed run. Never hold the lock across IO.
        with self._lock:
            _require(os.getpid() == self._pid and not self._sealed)
            record = {"client": self.client}
            if cut:
                _require(self._cut is None)
                self._cut = record
            else:
                self._writes.append(record)
            return record

    def write(self, route, timestamp_ms, values, post, *, metadata_get=None):
        """Send one batch through the caller's client. Return its HTTP status or error class."""
        _require(route in self.routes)
        values = list(values)
        _points(timestamp_ms, values)
        family = _prefix(self.client) + uuid.uuid4().hex
        body = _payload(family, timestamp_ms, values, metadata_get is not None)
        api = f"/r/{route}/api/v1/"
        record = self._reserve()
        start = time.monotonic_ns()
        status, _ = _request(post, api + "write", body)
        end = time.monotonic_ns()
        source = None
        if metadata_get is not None:
            source = {}
            if status == 204:
                path = api + "metadata?metric=" + family
                code, raw = _request(metadata_get, path)
                source = dict(path=path, status=code, observed_ns=time.monotonic_ns(),
                              body=raw.decode("utf-8"))
        with self._lock:
            record.update(route=route, family=family, timestamp_ms=timestamp_ms,
                          values=values, start_ns=start, end_ns=end, status=status,
                          metadata=source)
        return status

    def cut(self, run_cut):
        record = self._reserve(cut=True)
        cut_id = "audit-" + self.client
        start = time.monotonic_ns()
        raw = run_cut(cut_id)
        receipt = _receipt(raw)
        _require(receipt["cut_id"] == cut_id)
        end = time.monotonic_ns()
        with self._lock:
            record.update(start_ns=start, complete_ns=end, state="complete", cut_id=cut_id,
                          attempt=receipt["attempt"], receipt_sha256=_sha(raw))
        return record["receipt_sha256"]

    def seal(self, retention):
        with self._lock:
            _require(os.getpid() == self._pid and not self._sealed)
            _require(self._cut and "complete_ns" in self._cut
                     and all("end_ns" in w for w in self._writes))
            raw = _json(dict(format=LEDGER, client=self.client, routes=self.routes,
                             clock="monotonic_ns", cut=self._cut, retention=retention,
                             sealed_count=len(self._writes), writes=self._writes))
            self._sealed = True
            return raw


def retention_evidence(status, *, max_now_ms=None):
    """Project a complete /api/v1/status/cluster response, excluding addresses and secrets."""
    _require(status["status"] == "success")
    data = status["data"]
    nodes = []
    for node in data["nodes"]:
        _require(node["reachable"] is True and node["healthy"] is True)
        nodes.append({k: node[k] for k in ("node_id", "retention_period_ms")})
    return dict(cluster=data["cluster"], nodes=nodes, max_now_ms=max_now_ms)


def _paths(client, route):
    api = f"/r/{route}/api/v1/"
    selector = '{__name__=~"' + _prefix(client) + '.*"}'
    return {"export": api + "export?" + urlencode({"match[]": selector}),
            "metadata": api + "metadata"}


def _filename(index, kind):
    return f"export-{index}.jsonl" if kind == "export" else f"metadata-{index}.json"


def readback_files(ledger_bytes, bundle_receipt_bytes, restored_digest, retention, get):
    """Yield raw full-scope GET bodies first and a binding inventory last."""
    ledger = _parse(ledger_bytes)
    _routes(ledger["routes"])
    _require(re.fullmatch("[0-9a-f]{32}", ledger["client"]))
    scopes = {}
    for i, route in enumerate(ledger["routes"]):
        scopes[route] = {}
        for kind, path in _paths(ledger["client"], route).items():
            code, raw = _request(get, path)
            scopes[route][kind] = dict(path=path, status=code, size=len(raw), sha256=_sha(raw))
            yield _filename(i, kind), raw
    yield "readback.json", _json(dict(format=READBACK, ledger_sha256=_sha(ledger_bytes),
                                      receipt_sha256=_sha(bundle_receipt_bytes),
                                      bundle_sha256=restored_digest,
                                      retention=retention, scopes=scopes))


# Keep the declaration order of BackupCutPointK and BackupCutLogId in
# hourwing-cluster/src/control_plane.rs. online.py pretty-prints sorted keys.
K_FIELDS = ("cluster_identity_digest", "cluster_version", "catalog_version",
            "barrier_log_id", "membership_log_id", "membership_digest",
            "catalog_digest", "active_node_ids", "topology_digest")


def _receipt(raw):
    receipt = _parse(raw)
    nodes = online.validate_v2_receipt(receipt)
    k = receipt["cut_point"]
    _require(set(k) == set(K_FIELDS))
    k = {key: k[key] for key in K_FIELDS}
    _require(k["cluster_identity_digest"] == receipt["cluster_identity_sha256"])
    for name in ("membership_digest", "catalog_digest", "topology_digest"):
        online.require_hex64(k[name], name)
    _require(_uint(k["cluster_version"], 65535) and _uint(k["catalog_version"]))
    for name in ("barrier_log_id", "membership_log_id"):
        log = k[name]
        if name == "membership_log_id" and log is None:
            continue
        _require(set(log) == {"term", "node_id", "index"} and all(_uint(log[f]) for f in log))
        k[name] = {f: log[f] for f in ("term", "node_id", "index")}
    barrier = k["barrier_log_id"]
    _require(barrier["node_id"] == receipt["leader_node_id"] in k["active_node_ids"]
             and barrier["term"] == receipt["leader_term"])
    membership = k["membership_log_id"]
    if membership is not None:
        _require(membership["index"] <= barrier["index"] and membership["term"] <= barrier["term"])
    _require(_sha(b"hourwing-backup-v2:cut-point-k\n" + _json(k)) == receipt["cut_point_sha256"])
    _require(len(receipt["attempt"]) == 32)
    for node in nodes:
        _require(_uint(node["node_id"]) and _uint(node["owner"]["node_id"])
                 and len(node["owner"]["nonce"]) == 32 and _uint(node["generation"]))
    return receipt


def _manifest(path, digest, receipt_bytes, receipt):
    """D covers the original JSONL bytes before the footer. Never open a path from a row."""
    online.require_hex64(digest, "bundle digest")
    hashed = hashlib.sha256()
    expected = {f'proofs/node-{node["node_id"]}.json': node["complete_sha256"]
                for node in receipt["nodes"]}
    expected["cut-receipt.json"] = _sha(receipt_bytes)
    seen = set()
    with offline.regular(None, path) as stream:
        header = stream.readline(4096)
        _require(header == b'{"format":"hourwing-online-v2"}' + b"\n")
        hashed.update(header)
        while True:
            line = stream.readline(1 << 20)
            _require(line.endswith(b"\n"))
            row = _parse(line)
            _require(isinstance(row, dict))
            if set(row) == {"sha256"}:
                _require(row["sha256"] == hashed.hexdigest() == digest and not stream.read(1))
                break
            hashed.update(line)
            name = row.get("file", "")
            _require(isinstance(name, str))
            if name == "cut-receipt.json" or name.startswith("proofs/"):
                _require(name not in seen and row["sha256"] == expected[name])
                _require(_uint(row["size"]) and row["size"] > 0)
                if name == "cut-receipt.json":
                    _require(row["size"] == len(receipt_bytes))
                seen.add(name)
    _require(seen == expected.keys())


def _retention_floor(policy, receipt):
    _require(policy["cluster"] == receipt["cluster"])
    ids = []
    floor = -1  # Unlimited on all nodes.
    for node in policy["nodes"]:
        _require(_uint(node["node_id"]))
        ids.append(node["node_id"])
        ttl = node["retention_period_ms"]
        if ttl is not None:
            upper = policy["max_now_ms"]
            _require(_uint(ttl) and ttl > 0 and _uint(upper) and upper > 0)
            floor = max(floor, upper - ttl)
    _require(sorted(ids) == receipt["cut_point"]["active_node_ids"])
    return floor


def _classify(write, cut, requests, gaps):
    start, end = write["start_ns"], write["end_ns"]
    status = write["status"]
    _require(_uint(start) and _uint(end) and start <= end)
    _require(status in ("timeout", "transport") or type(status) is int and 100 <= status <= 599)
    if status == 204:
        requests["acknowledged"] += 1
    else:
        problem = status if isinstance(status, str) else "non_204"
        requests[problem] += 1
        gaps["write_" + problem] += 1
    # T is strictly inside this same-process bracket. A tie is ambiguous.
    # Even a timed-out attempt definitely initiated after T must be absent.
    if start > cut["complete_ns"]:
        return "forbidden"
    if status != 204:
        return "unconfirmed"
    if end < cut["start_ns"]:
        return "required"
    return "overlap"


def _metadata_rows(raw):
    doc = _parse(raw)
    _require(set(doc) == {"status", "data"} and doc["status"] == "success"
             and isinstance(doc["data"], dict))
    for family, entries in doc["data"].items():
        _require(isinstance(entries, list) and entries)
        for record in entries:
            _require(set(record) == {"type", "unit", "help"}
                     and all(isinstance(record[k], str) for k in record))
            yield (family,), record


def _source_comparable(write, group, cut):
    # A 204 alone cannot prove admission to the bounded metadata catalog.
    source = write["metadata"]
    family = write["family"]
    try:
        return (source["status"] == 200 and type(source["status"]) is int
                and source["path"] == f'/r/{write["route"]}/api/v1/metadata?metric={family}'
                and _uint(source["observed_ns"]) and source["observed_ns"] >= write["end_ns"]
                and (group != "required" or source["observed_ns"] < cut["start_ns"])
                and isinstance(source["body"], str)
                and list(_metadata_rows(source["body"].encode())) == [((family,), _metadata(family))])
    except INPUT_ERRORS:
        return False


def _export_rows(raw):
    # The product terminates every nonempty record with LF. Do not collapse
    # repeated points, even across nonadjacent JSONL records.
    for line in io.BytesIO(raw):
        _require(line.endswith(b"\n"))
        row = _parse(line)
        _require(set(row) == {"metric", "timestamps", "values"})
        labels, times, values = row["metric"], row["timestamps"], row["values"]
        _require(isinstance(labels, dict) and "__name__" in labels
                 and all(isinstance(value, str) for value in labels.values()))
        _require(isinstance(times, list) and isinstance(values, list) and times)
        label_key = tuple(sorted(labels.items()))
        for ms, value in zip(times, values, strict=True):
            _require(type(ms) is int and -(2**63) <= ms < 2**63)
            # write_export_f64 represents NaN and infinities explicitly. These
            # are valid export rows and wrong values for our finite probes.
            _require(value in (None, "Infinity", "-Infinity")
                     or type(value) in (int, float) and math.isfinite(value))
            yield (labels["__name__"], label_key, ms), value


def _expectations(ledger, receipt, receipt_digest, floor, report):
    client, cut, writes = ledger["client"], ledger["cut"], ledger["writes"]
    _require(ledger["format"] == LEDGER and ledger["clock"] == "monotonic_ns"
             and re.fullmatch("[0-9a-f]{32}", client))
    _routes(ledger["routes"])
    _require(cut["client"] == client and cut["state"] == "complete"
             and cut["cut_id"] == receipt["cut_id"] == "audit-" + client
             and cut["attempt"] == receipt["attempt"] and cut["receipt_sha256"] == receipt_digest)
    _require(_uint(cut["start_ns"]) and _uint(cut["complete_ns"])
             and cut["start_ns"] < cut["complete_ns"])
    _require(isinstance(writes, list) and _uint(ledger["sealed_count"])
             and ledger["sealed_count"] == len(writes))

    families, points, metadata = {}, {}, {}
    coverage = set()
    gaps = report["gaps"]
    for write in writes:
        family, route = write["family"], write["route"]
        _require(write["client"] == client and route in ledger["routes"])
        _require(re.fullmatch(_prefix(client) + "[0-9a-f]{32}", family)
                 and family not in families)
        ms, values = write["timestamp_ms"], write["values"]
        _points(ms, values)
        group = _classify(write, cut, report["requests"], gaps)
        families[family] = route, group
        retained = floor is not None and ms > floor
        if not retained:
            gaps["retention_uncertain_samples"] += len(values)
        if write["status"] == 204 and retained:
            coverage.add(("samples", group))
        report["samples"][group] += len(values)
        for i, value in enumerate(values):
            key = family, (("__name__", family), ("s", str(i))), ms
            points[key] = value, retained

        source = write["metadata"]
        if source is not None:
            _require(isinstance(source, dict))
            comparable = write["status"] == 204 and _source_comparable(write, group, cut)
            if comparable:
                coverage.add(("metadata", group))
            elif write["status"] == 204:
                gaps["source_metadata_timeout" if source.get("status") == "timeout"
                     else "unconfirmed_source_metadata"] += 1
            metadata[(family,)] = _metadata(family), comparable
            report["metadata"][group] += 1

    for kind, group in (("samples", "required"), ("samples", "overlap"), ("samples", "forbidden"),
                        ("metadata", "required"), ("metadata", "forbidden")):
        if (kind, group) not in coverage:
            gaps[f"no_comparable_{group}_{kind}"] += 1
    return families, {"export": points, "metadata": metadata}


def _compare(rows, route, kind, prefix, families, expected):
    """Compare one complete response. Only trust absence after parsing to EOF."""
    seen = set()
    violations = Counter()
    observed = Counter()
    for key, value in rows:
        family = key[0]
        if not family.startswith(prefix):
            # /metadata is intentionally unfiltered. /export has an anchored selector.
            _require(kind == "metadata")
            continue
        if key in seen:
            violations["duplicate_" + kind] += 1
        seen.add(key)
        if family not in families:
            violations["unexpected_" + kind] += 1
            continue
        owner, group = families[family]
        if route != owner:
            violations["cross_tenant_" + kind] += 1
        if group == "forbidden":
            violations["post_cut_" + kind] += 1
        if key not in expected:
            violations["unexpected_" + kind] += 1
        elif value != expected[key][0] and (kind == "samples" or expected[key][1]):
            violations["wrong_" + kind] += 1

    for key, (_, comparable) in expected.items():
        owner, group = families[key[0]]
        if owner != route:
            continue
        if key in seen:
            observed[group + "_present"] += 1
        elif group == "required" and comparable:
            violations["missing_acknowledged_" + kind] += 1
        elif group == "overlap":
            observed["overlap_absent"] += 1
    return observed, violations


def _read(path):
    return online.read_regular_bytes(None, path)


def _reconcile(directory, scopes, ledger, families, expected, report):
    _require(isinstance(scopes, dict) and set(scopes) <= set(ledger["routes"]))
    for index, route in enumerate(ledger["routes"]):
        for name, path in _paths(ledger["client"], route).items():
            kind = "samples" if name == "export" else "metadata"
            try:
                info = scopes[route][name]
                if info["status"] == "timeout":
                    report["gaps"]["restore_timeout_" + kind] += 1
                    continue
                _require(info["path"] == path and type(info["status"]) is int
                         and info["status"] == 200)
                raw = _read(directory / _filename(index, name))
                _require(_uint(info["size"]) and info["size"] == len(raw)
                         and info["sha256"] == _sha(raw))
                rows = _export_rows(raw) if name == "export" else _metadata_rows(raw)
                observed, failures = _compare(rows, route, kind, _prefix(ledger["client"]),
                                              families, expected[name])
            except INPUT_ERRORS:
                report["gaps"]["invalid_or_missing_" + kind + "_read"] += 1
                continue
            report[kind].update(observed)
            report["violations"].update(failures)


def audit(args):
    """Report evidence gaps separately even when another route proves a violation."""
    report = {k: Counter() for k in ("requests", "samples", "metadata", "gaps", "violations")}
    phase = "receipt"
    try:
        raw = _read(args.receipt)
        _require(_sha(raw) == args.receipt_sha256)
        receipt = _receipt(raw)
        phase = "bundle_manifest"
        _manifest(args.manifest, args.bundle_sha256, raw, receipt)
        phase = "ledger"
        ledger_bytes = _read(args.ledger)
        ledger = _parse(ledger_bytes)
        phase = "readback_inventory"
        inventory = _parse(_read(args.restored / "readback.json"))
        _require(inventory["format"] == READBACK
                 and inventory["receipt_sha256"] == args.receipt_sha256
                 and inventory["bundle_sha256"] == args.bundle_sha256
                 and inventory["ledger_sha256"] == _sha(ledger_bytes))
        try:
            floor = max(_retention_floor(doc["retention"], receipt) for doc in (ledger, inventory))
        except INPUT_ERRORS:
            report["gaps"]["retention_policy"] += 1
            floor = None
        phase = "ledger"
        families, expected = _expectations(ledger, receipt, args.receipt_sha256, floor, report)
        phase = "readback_inventory"
        _reconcile(args.restored, inventory["scopes"], ledger, families, expected, report)
    except INPUT_ERRORS:
        report["gaps"]["invalid_or_missing_" + phase] += 1
    report["verdict"] = ("violation" if report["violations"]
                         else "incomplete" if report["gaps"] else "covered")
    return report


class _Parser(argparse.ArgumentParser):
    def error(self, message):
        # argv, paths, server errors, raw labels and credentials must not reach the report.
        super().error("invalid arguments, see --help")


def main(argv=None):
    parser = _Parser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter,
                     allow_abbrev=False)
    for name in ("ledger", "receipt", "manifest", "restored"):
        parser.add_argument("--" + name, type=Path, required=True)
    parser.add_argument("--receipt-sha256", required=True)
    parser.add_argument("--bundle-sha256", required=True)
    result = audit(parser.parse_args(argv))
    print(json.dumps(result, sort_keys=True))
    return {"covered": 0, "violation": 1, "incomplete": 2}[result["verdict"]]


if __name__ == "__main__":
    sys.exit(main())

"""Replay the pinned Prometheus oracle against a disposable local Hourwing process."""
import argparse
import base64
import collections
import contextlib
import datetime
import http.client
import json
import math
from pathlib import Path
import re
import socket
import subprocess
import sys
import tempfile
import time
from urllib.parse import urlencode

from compatibility import (
    ARCHIVED_CORRECTED_GZIP, CORRECTED_SHA256, REFERENCE, REVISION, STATUS,
    case_key, commit_results, commitments, corpus_records,
    feature_flags, sha256,
)
from experimental_diff import classify, index_rows, verify_source

HTTP_ERRORS = {"bad_data": 400, "execution": 422}
QUERY_FIELDS = ("expr", "at", "start", "end", "step")
SAMPLE_NUMBER = re.compile(r"(?:NaN|[+-]Inf|[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?)\Z")
GROUP_COVERAGE = {
    "fill": (49, 343),
    "limitk_limit_ratio": (42, 195),
    "start_end_step_range": (33, 33),
    "unquoted_utf8_names": (25, 268),
    "histogram_quantiles": (23, 232),
    "min_max_of": (14, 112),
    "sort_by_label": (13, 134),
    "ts_of": (11, 132),
    "mad_over_time": (8, 92),
    "double_exponential_smoothing": (4, 48),
    "integral": (53, 570),
    "info": (70, 147),
}


def _free_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


@contextlib.contextmanager
def serve(binary, single_node=False):
    with tempfile.TemporaryDirectory(prefix="hourwing-promql-") as tmp:
        log_path = Path(tmp) / "server.log"
        if single_node:
            http_port = _free_port()
            peer_port = _free_port()
            cmd = [
                binary, "start", "--single-node",
                "--dir", str(Path(tmp) / "data"),
                "--listen", f"127.0.0.1:{http_port}",
                "--peer", f"127.0.0.1:{peer_port}",
                "--threads", "1", "--allow-anonymous",
            ]
        else:
            cmd = [binary, "--listen", "127.0.0.1:0", "--threads", "1",
                   "--tablet-cluster-dir", str(Path(tmp) / "data")]
        with log_path.open("wb") as log:
            proc = subprocess.Popen(cmd, stdout=log, stderr=log)
        try:
            deadline = time.monotonic() + 20
            port = None
            while time.monotonic() < deadline:
                log = log_path.read_text()
                ready = re.search(r"HTTP API listening addr=127\.0\.0\.1:(\d+)", log)
                if ready:
                    port = int(ready[1])
                    if not single_node:
                        break
                    try:
                        with contextlib.closing(http.client.HTTPConnection(
                                "127.0.0.1", port, timeout=2)) as probe:
                            probe.request("GET", "/-/ready")
                            if probe.getresponse().status == 200:
                                break
                    except OSError:
                        pass
                if proc.poll() is not None:
                    raise RuntimeError(log)
                time.sleep(0.015)
            else:
                raise RuntimeError(f"server startup timed out: {log}")
            with contextlib.closing(http.client.HTTPConnection(
                    "127.0.0.1", port, timeout=30)) as connection:
                yield connection
        finally:
            if proc.poll() is None:
                proc.terminate()
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
                raise


class Difference(ValueError):
    def __init__(self, field, message):
        self.field = field
        super().__init__(f"{field}: {message}")


def equal(actual, expected, field):
    if actual != expected:
        raise Difference(field, f"expected {expected!r}, got {actual!r}")


def number(actual, expected):
    # Same relative tolerance and near-zero rule as Prometheus util/almost.Equal.
    if not isinstance(actual, str) or not SAMPLE_NUMBER.fullmatch(actual):
        raise Difference("sample encoding", f"expected a numeric string, got {actual!r}")
    a, b = float(actual), float(expected)
    if math.isinf(a) and actual not in ("+Inf", "-Inf"):
        raise Difference("sample encoding", f"out-of-range numeric string {actual!r}")
    if a == b or (math.isnan(a) and math.isnan(b)):
        return
    if math.isfinite(a) and math.isfinite(b):
        diff, total = abs(a - b), abs(a) + abs(b)
        if a == 0 or b == 0 or total < sys.float_info.min:
            if diff < 1e-6 * sys.float_info.min:
                return
        elif diff / min(total, sys.float_info.max) < 1e-6:
            return
    raise Difference("sample value", f"expected {expected}, got {actual}")


def pair(actual, expected):
    if not isinstance(actual, list) or len(actual) != 2:
        raise Difference("sample encoding", f"expected a two-element array, got {actual!r}")
    if type(actual[0]) not in (int, float):
        raise Difference("timestamp", f"expected numeric seconds, got {actual[0]!r}")
    equal(actual[0], expected[0], "timestamp")


def point(actual, expected, histogram=False):
    pair(actual, expected)
    if not histogram:
        number(actual[1], expected[1])
        return
    a, b = actual[1], expected[1]
    equal(set(a) - {"count", "sum", "buckets"}, set(), "histogram fields")
    number(a["count"], b["count"])
    number(a["sum"], b["sum"])
    buckets, ref = a.get("buckets", []), b.get("buckets", [])
    if not isinstance(buckets, list):
        raise Difference("bucket encoding", "expected an array")
    equal(len(buckets), len(ref), "bucket count")
    for row, expected_row in zip(buckets, ref):
        if not isinstance(row, list) or len(row) != 4 or type(row[0]) is not int:
            raise Difference("bucket encoding", f"invalid bucket {row!r}")
        equal(row[0], expected_row[0], "bucket boundary rule")
        for av, bv in zip(row[1:], expected_row[1:]):
            number(av, bv)


def compare_result(actual, expected, kind, ordered):
    if kind == "scalar":
        point(actual, expected)
        return
    if kind == "string":
        pair(actual, expected)
        equal(actual[1], expected[1], "string value")
        return
    if kind not in ("vector", "matrix") or not isinstance(actual, list):
        raise Difference("result encoding", f"invalid {kind} result")
    if kind == "vector" and not ordered:
        key = lambda row: sorted(row["metric"].items())
        actual, expected = sorted(actual, key=key), sorted(expected, key=key)
    equal(len(actual), len(expected), "series count")
    for row, wanted in zip(actual, expected):
        equal(row.keys(), wanted.keys(), "series fields")
        equal(row["metric"], wanted["metric"], "labels")
        for field in sorted(wanted.keys() - {"metric"}):
            if field in ("value", "histogram"):
                point(row[field], wanted[field], field == "histogram")
            elif field in ("values", "histograms"):
                if not isinstance(row[field], list):
                    raise Difference("sample encoding", f"{field} must be an array")
                equal(len(row[field]), len(wanted[field]), "sample count")
                for sample, reference in zip(row[field], wanted[field]):
                    point(sample, reference, field == "histograms")
            else:
                raise ValueError(f"unrecognized reference field {field}")


def seconds(milliseconds):
    return f"{'-' if milliseconds < 0 else ''}{abs(milliseconds) // 1000}.{abs(milliseconds) % 1000:03d}"


def query_identity(check):
    return {field: check[field] for field in QUERY_FIELDS if field in check}


def annotations(body, field):
    items = body.get(field, [])
    if not isinstance(items, list) or not all(isinstance(item, str) for item in items):
        raise Difference(field, f"expected an array of strings, got {items!r}")
    return sorted(items)


def compare_response(http_status, body, check, ordered):
    expected_http = HTTP_ERRORS[check["errorType"]] if "errorType" in check else 200
    equal(http_status, expected_http, "HTTP")
    if not isinstance(body, dict):
        raise Difference("response encoding", "expected a JSON object")
    if "errorType" in check:
        equal(body.get("status"), "error", "status")
        equal(body.get("errorType"), check["errorType"], "error type")
        equal(body.get("error"), check["error"], "error message")
    else:
        equal(body.get("status"), "success", "status")
        data = body["data"]
        equal(data["resultType"], check["resultType"], "result type")
        compare_result(data["result"], check["result"], data["resultType"], ordered)
    for field in ("warnings", "infos"):
        equal(annotations(body, field), sorted(check.get(field) or []), field)


def check_query(conn, check, ordered):
    params = {"query": check["expr"]}
    if "at" in check:
        route = "query"
        params["time"] = seconds(check["at"])
    else:
        route = "query_range"
        params.update({key: seconds(check[key]) for key in ("start", "end", "step")})
    conn.request("GET", f"/api/v1/{route}?{urlencode(params)}")
    response = conn.getresponse()
    raw = response.read()
    expected_http = HTTP_ERRORS[check["errorType"]] if "errorType" in check else 200
    evidence = {"http": response.status, "expected_http": expected_http}
    try:
        body = json.loads(raw)
    except (UnicodeDecodeError, json.JSONDecodeError):
        field = "HTTP" if response.status != expected_http else "response encoding"
        return {**evidence, "field": field,
                "reason": f"HTTP {response.status} (expected {expected_http}): {raw[:350]!r}"}
    if isinstance(body, dict):
        for key in ("status", "errorType", "error"):
            if key in body:
                evidence[key] = body[key]
        if isinstance(body.get("data"), dict):
            evidence["resultType"] = body["data"].get("resultType")
    try:
        compare_response(response.status, body, check, ordered)
    except Difference as exc:
        return {**evidence, "field": exc.field, "reason": str(exc)}
    except (KeyError, AttributeError, IndexError, TypeError) as exc:
        return {**evidence, "field": "response encoding", "reason": f"invalid query response: {exc}"}
    return None


def write_fixture(conn, record):
    headers = {"Content-Encoding": "snappy", "Content-Type": "application/x-protobuf",
               "X-Prometheus-Remote-Write-Version": "0.1.0"}
    if record["v2"]:
        headers.update({"Content-Type": "application/x-protobuf;proto=io.prometheus.write.v2.Request",
                        "X-Prometheus-Remote-Write-Version": "2.0.0"})
    conn.request("POST", "/api/v1/write", base64.b64decode(record["body"], validate=True), headers)
    response = conn.getresponse()
    body = response.read().decode("utf-8", errors="replace")
    receipt = {"http": response.status}
    if not 200 <= response.status < 300:
        receipt.update(reason=f"HTTP {response.status}: {body[:350]}")
        return receipt
    if record["v2"]:
        receipt["written"] = {}
        for header_type, field in (("Samples", "floats"), ("Histograms", "histograms")):
            header = f"X-Prometheus-Remote-Write-{header_type}-Written"
            actual = response.getheader(header)
            receipt["written"][field] = actual
            # The v2 specification permits a missing header to be interpreted
            # as zero on success. Require at least one explicit write header.
            if (actual is None and record[field]) or (actual is not None and
                    (re.fullmatch(r"[0-9]+", actual) is None or int(actual) != record[field])):
                receipt.setdefault("reason", f"{header} did not acknowledge all {record[field]} input samples")
        if all(value is None for value in receipt["written"].values()):
            receipt.setdefault("reason", "Remote-Write-*-Written headers absent on RW2 success")
    return receipt


def selected_segments(records, only):
    segment = []
    last = 0
    for index, record in enumerate(records, 1):
        if record["op"] in ("reset", "manifest"):
            yield from segment[:last]
            segment, last = [(index, record)], 0
            continue
        if record["op"] == "load" or (record["file"], record["line"]) in only:
            segment.append((index, record))
            if record["op"] == "case":
                last = len(segment)


def stability_counts(rows):
    counts = {level: collections.Counter() for level in ("stable", "experimental")}
    for row in rows:
        counts[row["stability"]][row["status"]] += 1
    return counts


def verified_audit(path, records, provenance, flags, *, historical=False):
    digest = sha256(path)
    audit = json.loads(path.read_bytes())
    if sha256(path) != digest:
        raise ValueError("audit changed while it was read")
    if (audit["mode"], audit["reference"], audit["reference_revision"]) != ("full", REFERENCE, REVISION):
        raise ValueError("comparison requires a full audit of the pinned reference")
    # The original corrected export has its own sealed gzip identity. Both
    # serializations bind the same raw write packets and normalized query cases.
    expected = provenance
    if (historical and audit.get("corpus_sha256") == ARCHIVED_CORRECTED_GZIP
            and provenance.get("corpus_semantic_sha256") == CORRECTED_SHA256):
        expected = {**provenance, "corpus_sha256": ARCHIVED_CORRECTED_GZIP}
    if any(audit.get(key) != value for key, value in expected.items()):
        raise ValueError("audit uses a different corpus")
    cases = [row for row in records if row["op"] == "case"]
    rows = audit["dispositions"]
    if len(rows) != len(cases) or audit["directives"] != len(cases):
        raise ValueError("audit does not cover every directive")
    generated = executed = 0
    for row, record in zip(rows, cases):
        wanted = sorted(flags.get(case_key(record), ()))
        if (case_key(row), row["expr"], row["feature_flags"], row["stability"]) != (
                case_key(record), record["expr"], wanted, "experimental" if wanted else "stable"):
            raise ValueError(f"audit identity or stability disagrees at {case_key(record)}")
        status = row["status"]
        count = len(record["checks"])
        attempted, failed = row["checks_executed"], row["checks_failed"]
        if (status not in STATUS.values() or attempted != (0 if status == "blocked" else count)
                or not 0 <= failed <= attempted or bool(failed) != (status == "diff")):
            raise ValueError(f"audit check coverage disagrees at {case_key(record)}")
        generated += count
        executed += attempted
    if (generated != audit["checks_generated"] or executed != audit["checks_executed"]
            or collections.Counter(row["status"] for row in rows) != audit["counts"]
            or stability_counts(rows) != audit["by_stability"]):
        raise ValueError("audit coverage or outcome totals disagree")
    return {"path": str(path.resolve()), "sha256": digest, **{
        field: audit[field] for field in ("binary_sha256", "corpus_sha256", "counts", "by_stability",
                                          "checks_generated", "checks_executed")}}, rows


def compare_audits(binary, corpus, previous_path, current_path):
    records, provenance = corpus_records(corpus)
    flags = feature_flags(records)
    previous, old_rows = verified_audit(previous_path, records, provenance, flags, historical=True)
    current, new_rows = verified_audit(current_path, records, provenance, flags)
    if current["binary_sha256"] != sha256(binary):
        raise ValueError("current audit does not bind the supplied binary")
    transitions = {level: collections.Counter() for level in ("stable", "experimental")}
    changes, originally_blocked = [], []
    for old, new, record in zip(old_rows, new_rows, (r for r in records if r["op"] == "case")):
        transitions[new["stability"]][f"{old['status']}->{new['status']}"] += 1
        entry = {**new, "previous_status": old["status"], "checks_generated": len(record["checks"])}
        if old["status"] == "blocked":
            originally_blocked.append({**entry, "previous_blocked_load": old["blocked_load"]})
        elif any(old.get(field) != new.get(field) for field in (
                "status", "reason", "difference", "checks_failed", "difference_fields")):
            changes.append(entry)
    return {"mode": "audit-comparison", "reference_revision": REVISION, **provenance,
            "directives": len(new_rows), "previous": previous, "current": current,
            "transitions_by_stability": transitions,
            "originally_blocked_by_stability": stability_counts(originally_blocked),
            "originally_blocked": originally_blocked, "other_changes": changes}


def select_feature_group(group, audit_path, reference_source, records, provenance, flags):
    previous, rows = verified_audit(audit_path, records, provenance, flags, historical=True)
    indexed = index_rows(rows)
    verify_source(indexed, reference_source)
    # Freeze the primary group before running any queries on the candidate.
    selected = {key for key, row in indexed.items() if classify(row, row)[0] == group}
    checks = sum(len(row["checks"]) for row in records if row["op"] == "case" and case_key(row) in selected)
    if (len(selected), checks) != GROUP_COVERAGE[group]:
        raise ValueError(f"feature group {group} has unexpected coverage: {len(selected)} directives / {checks} checks")
    return previous, selected


def replay(binary, corpus, commitments_only=False, *, testdata=(), retry_audit=None,
           feature_group=None, group_audit=None, reference_source=None, single_node=False):
    if feature_group is not None:
        if feature_group not in GROUP_COVERAGE:
            raise ValueError(f"unknown feature group: {feature_group}")
        if commitments_only or testdata or retry_audit is not None:
            raise ValueError("feature-group replay requires its own replay mode")
        if group_audit is None or reference_source is None:
            raise ValueError("feature-group replay requires a full audit and a reference source")
    elif group_audit is not None or reference_source is not None:
        raise ValueError("group audit and reference source require feature-group replay")
    records, provenance = corpus_records(corpus)
    targeted = bool(testdata or retry_audit or feature_group)
    groups = {} if targeted else commitments(records)
    previous, blocked = None, {}
    if targeted:
        flags = feature_flags(records)
        if feature_group:
            previous, selected = select_feature_group(feature_group, group_audit, reference_source,
                                                      records, provenance, flags)
        elif retry_audit:
            previous, rows = verified_audit(retry_audit, records, provenance, flags, historical=True)
            blocked = {case_key(row): row for row in rows if row["status"] == "blocked"}
            selected = set(blocked)
        else:
            unknown = set(testdata) - set(records[-1]["files"])
            if unknown:
                raise ValueError(f"unknown upstream file(s): {', '.join(sorted(unknown))}")
            selected = {case_key(row) for row in records if row["op"] == "case" and row["file"] in testdata}
    else:
        selected = {case for group in groups.values() for case in group}
    sequence = selected_segments(records, selected) if targeted or commitments_only else enumerate(records, 1)
    binary_hash = sha256(binary)
    results, loads = [], []
    generated = executed = 0
    with contextlib.ExitStack() as processes:
        conn = rejected = None
        for index, record in sequence:
            op = record["op"]
            if op == "manifest":
                continue
            if op == "reset":
                processes.close()
                conn = rejected = None
                continue
            if conn is None:
                conn = processes.enter_context(serve(binary, single_node=single_node) if single_node else serve(binary))
            if op == "load":
                receipt = {"corpus_record": index, **write_fixture(conn, record)}
                loads.append(receipt)
                if "reason" in receipt and rejected is None:
                    rejected = receipt
                continue
            result = {key: record[key] for key in ("file", "line", "expr")}
            checks = len(record["checks"])
            generated += checks
            if rejected is not None:
                result.update(status="fixture_rejected", reason=rejected["reason"],
                              blocked_load=rejected["corpus_record"], checks_executed=0,
                              checks_failed=0)
            else:
                failures = collections.Counter()
                if targeted:
                    result["differences"] = []
                for check_index, check in enumerate(record["checks"], 1):
                    diff = check_query(conn, check, record["ordered"])
                    if diff:
                        failures[diff["field"]] += 1
                        if targeted:
                            result["differences"].append({
                                "check_index": check_index, "query": query_identity(check), **diff,
                            })
                        if "difference" not in result:
                            result.update(reason=diff["reason"], query=query_identity(check),
                                          check_index=check_index, difference=diff)
                executed += checks
                result.update(status="failed" if failures else "passed",
                              checks_executed=checks, checks_failed=sum(failures.values()))
                if failures:
                    result["difference_fields"] = dict(failures)
            if targeted:
                tags = sorted(flags.get(case_key(record), ()))
                result.update(stability="experimental" if tags else "stable",
                              feature_flags=tags, checks_generated=checks)
                if retry_audit:
                    baseline = blocked[case_key(record)]
                    result.update(previous_status="blocked", previous_blocked_load=baseline["blocked_load"],
                                  previous_reason=baseline["reason"])
            results.append(result)
    if sha256(binary) != binary_hash:
        raise ValueError("binary changed during replay")
    counts = collections.Counter(row["status"] for row in results)
    mode = ("feature-group" if feature_group else "blocked" if retry_audit else "testdata" if testdata
            else "commitments" if commitments_only else "full")
    report = {"schema": 2, "mode": mode,
            "server_mode": "single-node" if single_node else "cluster",
            "reference": REFERENCE, "reference_revision": REVISION, **provenance,
            "utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
            "binary_sha256": binary_hash, "cases": len(results), "counts": dict(counts),
            "checks_generated": generated, "checks_executed": executed,
            "passed": counts["passed"] == len(results), "loads": loads,
            "commitments": commit_results(groups, results), "results": results}
    if targeted:
        want = [row for row in records if row["op"] == "case" and case_key(row) in selected]
        if ([case_key(row) for row in results] != [case_key(row) for row in want]
                or generated != sum(len(row["checks"]) for row in want)):
            raise ValueError("targeted replay dropped a directive or a derived check")
        report["by_stability"] = stability_counts({**row, "status": STATUS[row["status"]]} for row in results)
        report["testdata"] = sorted({row["file"] for row in results})
        if previous is not None:
            report["previous_full_audit"] = previous
    if feature_group:
        report.update(feature_group=feature_group, reference_source=str(reference_source.resolve()))
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--corpus", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--commitments-only", action="store_true",
                        help="exercise only the named first-release corpus directives")
    mode.add_argument("--testdata", action="append", metavar="testdata/FILE.test",
                      help="replay an exact upstream filename (repeatable)")
    mode.add_argument("--feature-group", choices=tuple(GROUP_COVERAGE),
                      help="replay a primary feature group from a full audit of the pinned corpus")
    mode.add_argument("--retry-blocked-audit", type=Path, metavar="AUDIT",
                      help="replay every blocked directive from a verified full audit")
    mode.add_argument("--compare-audits", type=Path, nargs=2, metavar=("PREVIOUS", "CURRENT"),
                      help="compare two full audits and enumerate the original blocked cohort")
    parser.add_argument("--group-audit", type=Path, metavar="AUDIT", help="full audit that defines group membership")
    parser.add_argument("--reference-source", type=Path, metavar="DIR", help="pinned Prometheus source for --feature-group")
    parser.add_argument("--single-node", action="store_true",
                        help="launch `hourwing start --single-node --allow-anonymous` instead of `hourwing-tablet-cluster`")
    args = parser.parse_args()
    if args.feature_group and (args.group_audit is None or args.reference_source is None):
        parser.error("--feature-group requires --group-audit and --reference-source")
    if not args.feature_group and (args.group_audit is not None or args.reference_source is not None):
        parser.error("--group-audit and --reference-source require --feature-group")
    binary = args.binary.resolve(strict=True)
    if args.compare_audits:
        report = compare_audits(binary, args.corpus, *args.compare_audits)
    else:
        report = replay(binary, args.corpus, args.commitments_only,
                        testdata=args.testdata or (), retry_audit=args.retry_blocked_audit,
                        feature_group=args.feature_group, group_audit=args.group_audit,
                        reference_source=args.reference_source, single_node=args.single_node)
    with args.output.open("x") as out:
        json.dump(report, out, ensure_ascii=False, indent=2)
        out.write("\n")
    detail = ("loads", "results", "commitments", "originally_blocked", "other_changes")
    print(json.dumps({k: v for k, v in report.items() if k not in detail}, indent=2))
    for name, group in report.get("commitments", {}).items():
        print(f"{name} {group['status']} {group['counts']}")
    return 0 if report.get("passed", True) else 1


if __name__ == "__main__":
    sys.exit(main())

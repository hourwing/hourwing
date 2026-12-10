#!/usr/bin/env python3
"""Audit a replay receipt and check the named Prometheus v3.16.0 commitments."""
import argparse
from collections import Counter, defaultdict
import json
from pathlib import Path
import re
import sys

from compatibility import (
    REFERENCE, REVISION, STATUS, case_key, commit_results, commitments, corpus_records,
    feature_flags, inventory, sha256,
)
from replay import HTTP_ERRORS, query_identity, selected_segments

ARCHIVED_REPORTS = {
    # The 5b8ca3a binary was kept in a temporary directory. Verify its sealed receipt.
    "9902e6e7883f118ee0a89a835e67cd8d4399649565091dea60efda899fc472df",
    "448efe98803850a780896d6041443c8b3ef83f91576053cd4a19da7f893ed7c0",
    "728f3f2c30d112320f9afed01c1ebef330610fb51087e9f01c3ca51717811109",
}


def cause(row, status, blocked_load):
    if status == "pass":
        return "pass"
    reason = row.get("reason", "")
    if status == "blocked":
        if "Remote-Write-" in reason:
            return "remote_write_acknowledgement"
        if "remote write 2.0" in reason.lower() or "unsupported remote write" in reason.lower():
            return "remote_write_v2"
        if "native histogram" in reason.lower():
            return "native_histogram_write"
        invalid = re.search(r'invalid (?:label|metric) name "([^"]*)"', reason)
        if invalid:
            if not invalid[1].isascii():
                return "utf8_non_ascii_write"
            if not re.fullmatch(r"[A-Za-z_:][A-Za-z_0-9:]*", invalid[1]):
                return "utf8_legacy_name_validation"
        if blocked_load and blocked_load["v2"]:
            return "rw2_fixture_rejection"
        return "other_fixture_rejection"
    message = row.get("difference", {}).get("error", reason)
    if "UTF-8" in message:
        return "utf8_query"
    function = re.search(r"unsupported function (\w+)", message)
    if function:
        return "unsupported_" + function[1]
    if re.search(r'(?:found|unexpected token) "(anchored|smoothed)"', message):
        return "extended_range_selector"
    if "invalid duration" in message or "duration expressions" in message:
        return "duration_expression"
    field = row.get("difference", {}).get("field", reason.split(":", 1)[0])
    if field in ("infos", "warnings"):
        return "query_annotation"
    if field == "HTTP" or field.startswith("HTTP "):
        return "query_http_status"
    if field in ("result type", "result encoding", "response encoding", "status", "error type", "error message"):
        return field.replace(" ", "_")
    return "query_result"


def verify_load(receipt, record, index):
    if receipt is None or receipt["corpus_record"] != index or type(receipt["http"]) is not int:
        raise ValueError(f"missing or invalid write receipt for corpus record {index}")
    ok = 200 <= receipt["http"] < 300
    if record["v2"] and ok:
        written = receipt["written"]
        if set(written) != {"floats", "histograms"}:
            raise ValueError(f"missing acknowledgement fields for corpus record {index}")
        ok = any(val is not None for val in written.values())
        for field, value in written.items():
            if value is None:
                ok = ok and record[field] == 0
            else:
                ok = ok and value.isascii() and value.isdecimal() and int(value) == record[field]
    if ok == bool(receipt.get("reason")):
        raise ValueError(f"write status, acknowledgements and disposition disagree at record {index}")


def verify_case(row, record, rejected, prior_loads, legacy):
    key = case_key(record)
    if row is None or any(row.get(field) != record[field] for field in ("file", "line", "expr")):
        raise ValueError(f"missing or different directive {key}")
    status = STATUS[row["status"]]
    checks = record["checks"]
    if bool(row.get("reason")) != (status != "pass"):
        raise ValueError(f"wrong disposition or missing reason at {key}")
    if legacy:
        if status == "pass":
            return len(checks)
        if status == "blocked" and prior_loads:
            return 0
        if status == "diff":
            for index, check in enumerate(checks, 1):
                if query_identity(check) == row.get("query"):
                    return index
        raise ValueError(f"legacy {status} row is missing its query or fixture at {key}")
    if (rejected is not None) != (status == "blocked"):
        raise ValueError(f"directive and first rejected load disagree at {key}")
    if status == "blocked":
        if (row["blocked_load"], row["reason"], row["checks_executed"], row["checks_failed"]) != (
                rejected["corpus_record"], rejected["reason"], 0, 0):
            raise ValueError(f"wrong rejected-load evidence at {key}")
        return 0
    if row["checks_executed"] != len(checks):
        raise ValueError(f"unexecuted query check at {key}")
    if status == "pass":
        if row["checks_failed"] or "difference" in row:
            raise ValueError(f"pass has failed checks at {key}")
    else:
        index, diff, fields = row["check_index"], row["difference"], row["difference_fields"]
        if not 1 <= index <= len(checks):
            raise ValueError(f"invalid failed check index at {key}")
        check = checks[index - 1]
        expected_http = HTTP_ERRORS[check["errorType"]] if "errorType" in check else 200
        if (query_identity(check) != row["query"] or row["reason"] != diff["reason"]
                or diff["expected_http"] != expected_http or fields.get(diff["field"], 0) <= 0
                or not 0 < row["checks_failed"] <= len(checks) - index + 1
                or row["checks_failed"] != sum(fields.values())
                or any(type(count) is not int or count <= 0 for count in fields.values())):
            raise ValueError(f"wrong query comparison evidence at {key}")
    return len(checks)


def audit(corpus_path, report_path, binary_path=None, archived=False):
    receipt_hash = sha256(report_path)
    report = json.loads(report_path.read_bytes())
    records, provenance = corpus_records(corpus_path, allow_legacy=True)
    legacy = provenance["fixture_format"] == 1
    if archived:
        if not legacy or receipt_hash not in ARCHIVED_REPORTS:
            raise ValueError("receipt SHA-256 is absent from the sealed historical inventory")
    elif report["binary_sha256"] != sha256(binary_path):
        raise ValueError("report does not bind the supplied binary")
    if (report["corpus_sha256"] != provenance["corpus_sha256"] or report["reference"] != REFERENCE
            or (not legacy and (report["schema"] != 2 or report["reference_revision"] != REVISION
                               or any(report[key] != value for key, value in provenance.items())))):
        raise ValueError("report does not bind the supplied pinned corpus")
    groups = commitments(records)
    if legacy or report["mode"] == "full":
        sequence, mode = enumerate(records, 1), "full"
    elif report["mode"] == "commitments":
        sequence = selected_segments(records, {case for group in groups.values() for case in group})
        mode = "commitments"
    else:
        raise ValueError("unknown replay mode")
    flags_by_directive = feature_flags(records)
    counts = Counter()
    causes = defaultdict(Counter)
    files = defaultdict(Counter)
    stability = {"stable": Counter(), "experimental": Counter()}
    flag_counts = defaultdict(Counter)
    rows = iter(report["results"])
    writes = iter(report.get("loads", []))
    dispositions, prior_loads = [], []
    rejected = None
    generated = executed = 0
    for index, record in sequence:
        op = record["op"]
        if op == "reset":
            prior_loads, rejected = [], None
            continue
        if op == "load":
            prior_loads.append({"corpus_record": index, **{key: record[key] for key in (
                "v2", "floats", "histograms", "custom_histograms", "start_timestamps") if key in record}})
            if not legacy:
                receipt = next(writes, None)
                verify_load(receipt, record, index)
                if "reason" in receipt and rejected is None:
                    rejected = receipt
            continue
        if op != "case":
            continue
        row = next(rows, None)
        executed += verify_case(row, record, rejected, prior_loads, legacy)
        generated += len(record["checks"])
        key = case_key(record)
        status = STATUS[row["status"]]
        flags = sorted(flags_by_directive.get(key, ()))
        level = "experimental" if flags else "stable"
        blocked_load = None
        if status == "blocked" and not legacy:
            blocked_load = next(load for load in prior_loads if load["corpus_record"] == row["blocked_load"])
        category = cause(row, status, blocked_load)
        relevant_loads = [blocked_load] if blocked_load is not None else prior_loads
        if status == "blocked" and (
                (category in ("remote_write_v2", "remote_write_acknowledgement") and
                 not any(load["v2"] for load in relevant_loads))
                or (category == "native_histogram_write" and
                    not any(load["histograms"] for load in relevant_loads))):
            raise ValueError(f"no fixture matches the stated rejection at {key}")
        counts[status] += 1
        causes[status][category] += 1
        files[key[0]][status] += 1
        stability[level][status] += 1
        for flag in flags:
            flag_counts[flag][status] += 1
        dispositions.append({**row, "status": status, "category": category, "stability": level,
                             "feature_flags": flags, "fixture": blocked_load,
                             "fixture_prefix": prior_loads.copy() if status == "blocked" else None})
    original_counts = Counter({STATUS[key]: value for key, value in report["counts"].items()})
    cases = len(dispositions)
    if (next(rows, None) is not None or next(writes, None) is not None or report["cases"] != cases
            or generated != report["checks_generated"] or executed != report["checks_executed"]
            or counts != original_counts or report["passed"] != (counts["pass"] == cases)):
        raise ValueError("recomputed coverage and receipt disagree")
    gate = commit_results(groups, report["results"])
    if not legacy and gate != report["commitments"]:
        raise ValueError("receipt commitment selection and recomputed gate disagree")
    return {"reference": REFERENCE, "reference_revision": REVISION, "mode": mode, **provenance,
            "directives": cases, "counts": dict(counts), "by_category": causes, "by_file": files,
            "by_stability": stability, "by_feature_flag": flag_counts, "commitments": gate,
            "checks_generated": generated, "checks_executed": executed, "inventory": inventory(records),
            "binary_sha256": report["binary_sha256"], "binary_verified": not archived,
            "replay_report": str(report_path.resolve()), "replay_report_sha256": receipt_hash,
            "dispositions": dispositions}


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    for option in ("corpus", "report", "output"):
        cli.add_argument("--" + option, type=Path, required=True)
    identity = cli.add_mutually_exclusive_group(required=True)
    identity.add_argument("--binary", type=Path)
    identity.add_argument("--archived-receipt", action="store_true", help="audit a sealed historical receipt")
    cli.add_argument("--require-commitments", action="store_true",
                     help="exit 1 when a named first-release group has a diff or blocked directive")
    args = cli.parse_args()
    result = audit(args.corpus, args.report, args.binary, args.archived_receipt)
    if args.require_commitments and result["fixture_format"] != 2:
        cli.error("the commitment gate requires a fresh replay of the corrected corpus")
    with args.output.open("x") as out:
        json.dump(result, out, ensure_ascii=False, indent=2)
        out.write("\n")
    print(json.dumps({k: result[k] for k in (
        "directives", "counts", "by_stability", "by_category", "by_feature_flag")}, ensure_ascii=False, indent=2))
    for name, group in result["commitments"].items():
        print(f"{name} {group['status']} {group['counts']}")
    return int(args.require_commitments and any(group["status"] != "pass" for group in result["commitments"].values()))


if __name__ == "__main__":
    sys.exit(main())

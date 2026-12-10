"""Validate the pinned Prometheus corpus and define the standalone release checks."""
import argparse
from collections import Counter, defaultdict
import gzip
import hashlib
import json
from pathlib import Path

REFERENCE = "Prometheus 3.16.0"
REVISION = "e2e28adeee2c5883d000fc82aca6008cfbf7e96d"
ARCHIVE_SHA256 = "2709a3bd43f9d15e0cecfc33ab473d011e2a69ab29265b91398cc1b8561403c0"
CASES, CHECKS, FILES, LOADS, RESETS = 2434, 23312, 22, 341, 281
LEGACY_SHA256 = "6aa6f708198828f77070e60b7e2db9aba3a3154c279eca2239cc2c9bed8a34c1"
ARCHIVED_CORRECTED_GZIP = "fe7042e0c3467b2ab36a0d849a1721cba7bfd3e57028e3988d49c8239ad3d507"
CORRECTED_SHA256 = "2c7813a6587181f6d429ecdea2480eae07905ef1040e4e696e4f852255609299"
STATUS = {"passed": "pass", "failed": "diff", "fixture_rejected": "blocked"}
FLAGS = frozenset((
    "promql-experimental-functions", "promql-binop-fill-modifiers",
    "promql-unquoted-utf8-names", "promql-delayed-name-removal", "use-start-timestamps",
))


def sha256(path):
    digest = hashlib.sha256()
    with path.open("rb") as data:
        for chunk in iter(lambda: data.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def case_key(record):
    return record["file"], record["line"]


def normalize_case(record):
    for check in record["checks"]:
        for key in ("warnings", "infos"):
            if check.get(key):
                check[key].sort()
        if check.get("resultType") == "vector" and not record["ordered"]:
            check["result"].sort(key=lambda row: sorted(row["metric"].items()))
    return record


def semantic_digest(records):
    digest = hashlib.sha256()
    for record in records:
        if record["op"] == "case":
            # Only diagnostic order and unordered instant-vector order are
            # unspecified. Keep raw load bytes and all other ordering.
            record = normalize_case(record)
        digest.update(json.dumps(record, ensure_ascii=False, sort_keys=True,
                                 separators=(",", ":")).encode("utf-8"))
        digest.update(b"\n")
    return digest.hexdigest()


def corpus_records(path, allow_legacy=False):
    compressed_sha = sha256(path)
    legacy = compressed_sha == LEGACY_SHA256
    if legacy and not allow_legacy:
        raise ValueError("use the corrected RW2-custom corpus for a new replay")
    with gzip.open(path, "rt", encoding="utf-8") as source:
        records = [json.loads(line) for line in source]
    if not records or records[-1]["op"] != "manifest":
        raise ValueError("corpus must end with a manifest")
    manifest = records[-1]
    counts = Counter(row["op"] for row in records)
    if (counts != {"reset": RESETS, "load": LOADS, "case": CASES, "manifest": 1}
            or manifest["version"] != "3.16.0"
            or manifest["cases"] != CASES or manifest["checks"] != CHECKS):
        raise ValueError("incomplete Prometheus 3.16.0 corpus")
    semantic_sha = None
    if not legacy:
        if (manifest.get("revision"), manifest.get("archive_sha256"), manifest.get("fixture_format")) != (
                REVISION, ARCHIVE_SHA256, 2):
            raise ValueError("corrected corpus must declare the pinned reference and fixture format")
        semantic_sha = semantic_digest(records)
        if semantic_sha != CORRECTED_SHA256:
            raise ValueError("corrected corpus does not match the pinned normalized SHA-256")
    current_file = None
    cases, files = set(), set()
    check_count = 0
    for record in records[:-1]:
        if record["op"] == "reset":
            current_file = record["file"]
            files.add(current_file)
        elif record["op"] == "load":
            if current_file is None:
                raise ValueError("load outside a fixture segment")
            if not legacy and record["v2"] != bool(record["custom_histograms"] or record["start_timestamps"]):
                raise ValueError("fixture packet uses the wrong Remote Write version")
        elif record["op"] == "case":
            key = case_key(record)
            if key in cases or key[0] != current_file or not record["checks"]:
                raise ValueError(f"invalid directive identity at {key}")
            cases.add(key)
            check_count += len(record["checks"])
    if files != set(manifest["files"]) or len(files) != FILES or check_count != CHECKS:
        raise ValueError("manifest disagrees with corpus records")
    return records, {
        "corpus_sha256": compressed_sha,
        "corpus_semantic_sha256": semantic_sha,
        "reference_archive_sha256": ARCHIVE_SHA256,
        "fixture_format": 1 if legacy else 2,
    }


def commitments(records):
    config = json.loads(Path(__file__).with_name("compatibility_commitments.json").read_bytes())
    if config["revision"] != REVISION:
        raise ValueError("commitment selections are for another reference revision")
    corpus = {case_key(row): row["expr"] for row in records if row["op"] == "case"}
    groups = {}
    for name, choices in config["groups"].items():
        group = [(f"testdata/{source}.test", line) for source, line, _ in choices]
        if not group or len(group) != len(set(group)):
            raise ValueError(f"empty or duplicate selection in commitment {name}")
        for key, (_, _, expr) in zip(group, choices):
            if corpus.get(key) != expr:
                raise ValueError(f"commitment {name} does not match pinned directive {key}")
        groups[name] = group
    if not groups:
        raise ValueError("missing first-release commitments")
    return groups


def commit_results(groups, rows):
    tested = {case_key(row): STATUS[row["status"]] for row in rows}
    results = {}
    for name, cases in groups.items():
        entries = [{"file": file, "line": line, "status": tested.get((file, line), "missing")}
                   for file, line in cases]
        counts = Counter(row["status"] for row in entries)
        if counts["missing"]:
            raise ValueError(f"commitment {name} is missing replay results")
        outcome = "diff" if counts["diff"] else "blocked" if counts["blocked"] else "pass"
        results[name] = {"status": outcome, "counts": dict(counts), "directives": entries}
    return results


def feature_flags(records):
    metadata = json.loads(Path(__file__).with_name("compatibility_features.json").read_bytes())
    if (metadata["revision"], metadata["archive_sha256"], metadata["cases"], metadata["checks"]) != (
            REVISION, ARCHIVE_SHA256, CASES, CHECKS) or set(metadata["features"]) != FLAGS:
        raise ValueError("feature classifications do not match the pinned reference")
    known = {case_key(row) for row in records if row["op"] == "case"}
    by_key = defaultdict(set)
    for flag, files in metadata["features"].items():
        for source, lines in files.items():
            if not lines or len(lines) != len(set(lines)):
                raise ValueError(f"invalid classification for {flag}/{source}")
            for line in lines:
                key = source, line
                if key not in known:
                    raise ValueError(f"feature flag refers to unknown case {key}")
                by_key[key].add(flag)
    return by_key


def inventory(records):
    loads = [row for row in records if row["op"] == "load"]
    counts = Counter(row["op"] for row in records)
    counts["checks"] = sum(len(row["checks"]) for row in records if row["op"] == "case")
    counts["rw2_loads"] = sum(row["v2"] for row in loads)
    counts["custom_histogram_loads"] = sum(bool(row.get("custom_histograms")) for row in loads)
    counts["start_timestamp_loads"] = sum(bool(row.get("start_timestamps")) for row in loads)
    for field in ("floats", "histograms", "custom_histograms", "start_timestamps"):
        counts[field] = sum(row.get(field, 0) for row in loads)
    return dict(counts)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--corpus", type=Path, required=True)
    args = parser.parse_args()
    records, provenance = corpus_records(args.corpus)
    groups = commitments(records)
    print(json.dumps({**provenance, "revision": REVISION, "inventory": inventory(records),
                      "commitments": {name: len(group) for name, group in groups.items()},
                      "flagged_directives": len(feature_flags(records))}, indent=2))


if __name__ == "__main__":
    main()

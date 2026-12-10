"""Export Prometheus 3.16.0's full evaluation corpus using the tagged source archive."""
import argparse
import gzip
import json
import math
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile

from compatibility import ARCHIVE_SHA256, LEGACY_SHA256, case_key, corpus_records, normalize_case, sha256

HERE = Path(__file__).resolve().parent
ROUNDING_DATA = HERE / "export_rounding.json"
FEATURES_DATA = HERE / "compatibility_features.json"
POSITIVE_DECIMAL = re.compile(r"[0-9]+(?:\.[0-9]+)?")


def result_numbers(check):
    """Yield the containers and keys of float values, histogram totals and bucket counts."""
    for row in check["result"]:
        floats = [row["value"]] if "value" in row else row.get("values", ())
        for point in floats:
            yield point, 1
        histograms = [row["histogram"]] if "histogram" in row else row.get("histograms", ())
        for _, histogram in histograms:
            yield histogram, "count"
            yield histogram, "sum"
            for bucket in histogram.get("buckets", ()):
                yield bucket, 3


def pin_rounding(record, historical):
    if record["expr"] != historical["expr"] or len(record["checks"]) != len(historical["checks"]):
        raise ValueError("directive expression or derived check count changed")
    for index, (check, references) in enumerate(zip(record["checks"], historical["checks"]), 1):
        numbers = list(result_numbers(check))
        if len(numbers) != len(references):
            raise ValueError(f"sample value count changed in check {index}")
        for (sample, key), reference in zip(numbers, references):
            expected = historical["decimals"][reference]
            actual = sample[key]
            # Reduction order changes the last few bits in these aggregates.
            if (not isinstance(actual, str) or not POSITIVE_DECIMAL.fullmatch(actual)
                    or not math.isclose(float(actual), float(expected), rel_tol=1e-14)):
                raise ValueError(f"sample value changed in check {index}: {actual!r} vs {expected!r}")
            sample[key] = expected


def write_canonical_corpus(fresh, output):
    fixtures = json.loads(ROUNDING_DATA.read_bytes())
    historical = {case_key(row): row for row in fixtures}
    if len(historical) != len(fixtures):
        raise ValueError("duplicate directive in historical rounding data")
    with (gzip.open(fresh, "rb") as source,
          output.open("xb") as file, gzip.GzipFile(fileobj=file, mode="wb", filename="", mtime=0) as out):
        for line in source:
            record = json.loads(line)
            if record["op"] == "case":
                # Give unordered vectors and annotations the same order as the digest.
                normalize_case(record)
                key = case_key(record)
                expected = historical.pop(key, None)
                if expected is not None:
                    try:
                        pin_rounding(record, expected)
                    except (ValueError, TypeError, KeyError, IndexError) as exc:
                        raise ValueError(f"query oracle changed at {key[0]}:{key[1]}: {exc}") from exc
            out.write(json.dumps(record, ensure_ascii=False, sort_keys=True,
                                 separators=(",", ":")).encode("utf-8") + b"\n")
    if historical:
        raise ValueError(f"historical rounding directives missing from export: {sorted(historical)}")


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--archive", type=Path, required=True)
    cli.add_argument("--output", type=Path, required=True)
    cli.add_argument("--features-output", type=Path)
    cli.add_argument("--previous-corpus", type=Path,
                     help="optionally validate the SHA-256 of a sealed original export")
    cli.add_argument("--go", default="go")
    args = cli.parse_args()
    archive = args.archive.resolve(strict=True)
    if sha256(archive) != ARCHIVE_SHA256:
        cli.error("source archive SHA-256 does not match the upstream v3.16.0 tag")
    if args.previous_corpus is not None:
        if not args.previous_corpus.is_file():
            cli.error(f"previous corpus does not exist: {args.previous_corpus}")
        if sha256(args.previous_corpus) != LEGACY_SHA256:
            cli.error("previous corpus SHA-256 does not match the sealed original")
    output = args.output.resolve()
    if output.exists():
        cli.error("output already exists")
    features = args.features_output.resolve() if args.features_output else None
    if features is not None and (features == output or features.exists()):
        cli.error("features output already exists or equals the corpus output")
    adapter = HERE / "export_test.go"
    with tempfile.TemporaryDirectory(prefix="promql-source-") as tmp:
        subprocess.run(["tar", "-xzf", str(archive), "-C", tmp], check=True)
        source = Path(tmp) / "prometheus-3.16.0"
        shutil.copyfile(adapter, source / "promql/promqltest/hourwing_export_test.go")
        # Keep the output on the same filesystem for atomic publication after all
        # the upstream assertions and manifest checks have passed.
        with tempfile.TemporaryDirectory(dir=output.parent) as result_dir:
            corpus = Path(result_dir) / "corpus.gz"
            feature_data = Path(result_dir) / "features.json"
            subprocess.run([args.go, "test", "-p", "2", "-count=1",
                            "-run", "^Test(ExportHourwingCorpus|HourwingCustomHistogramPacket)$",
                            "./promql/promqltest"],
                           cwd=source, env={**os.environ, "HOURWING_CORPUS": str(corpus),
                                            "HOURWING_FEATURES": str(feature_data) if features else ""},
                           check=True)
            corrected = Path(result_dir) / "corrected.gz"
            write_canonical_corpus(corpus, corrected)
            corpus_records(corrected)
            if features:
                feature_bytes = feature_data.read_bytes()
                if feature_bytes != FEATURES_DATA.read_bytes():
                    raise ValueError("generated feature classifications do not match the pinned file")
                with features.open("xb") as dest:
                    dest.write(feature_bytes)
            os.link(corrected, output)


if __name__ == "__main__":
    main()

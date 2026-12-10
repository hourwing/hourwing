"""Verify the install manifest, ZIP members and recorded observations using local bytes."""
import csv
import json
from collections import Counter
from pathlib import Path, PurePosixPath
import re
import stat
from zipfile import ZipFile

from fixtures.materialize import need, sha
from native.verify import verify as native_records


ROOT = Path(__file__).resolve().parent
PHASES = ("clean", "negative", "restored")


def table(name):
    with (ROOT / name).open(encoding="utf-8", newline="") as stream:
        return list(csv.DictReader(stream, delimiter="\t"))


def verify_install():
    nodes = list(ROOT.rglob("*"))
    need(all(not path.is_symlink() for path in nodes), "unexpected link in installation")
    files = {path.relative_to(ROOT).as_posix() for path in nodes if path.is_file()}
    entries = {}
    for line in (ROOT / "SHA256SUMS").read_text().splitlines():
        value, name = line.split("  ", 1)
        need(name in files and name not in entries and re.fullmatch(r"[0-9a-f]{64}", value),
             "invalid manifest entry")
        entries[name] = value
    need(entries.keys() == files - {"SHA256SUMS"}, "installation roster differs")
    for name, expected in entries.items():
        need(sha((ROOT / name).read_bytes()) == expected, "installation SHA differs for " + name)
    return len(entries)


def verify_zip(name, expected):
    with ZipFile(ROOT / name) as archive:
        names = archive.namelist()
        need(len(names) == len(expected) and set(names) == expected.keys(), "ZIP roster differs")
        for entry in archive.infolist():
            path = PurePosixPath(entry.filename)
            need(not path.is_absolute() and ".." not in path.parts and "\\" not in entry.filename
                 and not entry.is_dir() and stat.S_IFMT(entry.external_attr >> 16) in (0, stat.S_IFREG),
                 "invalid ZIP member")
            raw = archive.read(entry)
            need(sha(raw) == expected[entry.filename] and b"\0" not in raw, "ZIP member differs")
            raw.decode("utf-8")
    return len(names)


def verify_row(row):
    family, key = row["family"], row["case"]
    need(row["receipt"] == f"evidence/{family}/{key}.json", "unexpected receipt locator")
    raw = (ROOT / row["receipt"]).read_bytes()
    record = json.loads(raw)
    need(sha(raw) == row["receipt_sha256"], "receipt SHA differs")
    if row["receipt_format"] == "original":
        need(sha(raw) == row["original_receipt_sha256"], "original SHA differs")
    else:
        need(row["receipt_format"] == "field-projection" and family == "storage"
             and record["original_receipt_sha256"] == row["original_receipt_sha256"], "projection binding differs")
    phases = record["phases"]
    entries = phases if isinstance(phases, list) else [phases[p] for p in PHASES]
    first, *red, last = entries
    need(red and row["exits"] == "/".join(str(p["exit"]) for p in entries)
         and first["exit"] == last["exit"] == 0 and all(p["exit"] == 1 for p in red), "recorded exits differ")
    is_jar = family == "jar"

    def observation(phase):
        if is_jar:
            return {"bytes": phase["bytes"], "sha256": phase["actual_sha256"]}
        if family == "storage":
            return {"actual": phase["actual"], "metrics": phase["metrics"]}
        return phase["metrics"]

    need(observation(first) == json.loads(row["clean_observation"]) == json.loads(row["restored_observation"])
         == observation(last), "recorded normal or restored value differs")
    failures = []
    for phase in red:
        actual = phase["actual_sha256" if is_jar else "actual"]
        expected = phase["expected_sha256" if is_jar else "expected"]
        need(actual != expected and phase.get("matched", True)
             and phase.get("expected_assertion", phase["assertion"]) == phase["assertion"], "unexpected negative")
        failures.append(dict(assertion=phase["assertion"], expected=expected, observed=actual, exit=1))
    need(failures == json.loads(row["negative_assertions"]), "negative table differs")
    if is_jar:
        need(record["workflow"]["pin"] == record["source_sha256"] == first["actual_sha256"]
             and record["negative_control"]["different_bits"] == 1 and first == last
             and record["restored_copy_equals_source_bytes"] and record["original_unchanged"]
             and record["original_ci_receipt_sha256"] == sha((ROOT / "evidence/fixtures/ci-input.json").read_bytes()),
             "JAR provenance differs")
    return len(red)


def audit(native_raw=None, lifecycle_raw=None):
    count = verify_install()
    rows = table("cases.tsv")
    frozen = {int(r["ledger_row"]) for r in rows if r["shipping_mode"] == "archive-only"}
    need(frozen == {59, 124, 126, 128, 129, 184} and
         all(r["shipping_mode"] == ("archive-only" if r["case"].startswith("frozen-") else "offline-replay")
             for r in rows), "archive-only roster differs")
    families = Counter(r["family"] for r in rows)
    need(families == {"fixtures": 19, "storage": 24, "jar": 1} and len({r["ledger_row"] for r in rows}) == 43,
         "case roster differs")
    negative = sum(verify_row(r) for r in rows)
    pins = json.loads((ROOT / "fixtures/pins.json").read_bytes())
    fixture_zip = "inputs/fixture-projections.zip"
    need(sha((ROOT / fixture_zip).read_bytes()) == pins["projection_archive_sha256"], "fixture archive SHA differs")
    fixture_members = verify_zip(fixture_zip, pins["archive_members"])
    attempts = {}
    for row in table("native/results.tsv"):
        if row["independent_replay"]:
            record = json.loads((ROOT / row["original_receipt"]).read_bytes())
            attempts.update({f"{row['case']}/{p}.json": record["attempt_sha256"][p] for p in PHASES})
    first_members = verify_zip("native/first-attempts.zip", attempts)
    return {"manifest_files": count, "zip_members": {"fixture_projections": fixture_members, "first_native_phases": first_members},
            "reference_receipts": dict(families), "distinct_ledger_rows": 43, "frozen_archive_only": sorted(frozen),
            "archived_light_phases": [len(rows), negative, len(rows)], "native_archive": native_records(native_raw, lifecycle_raw)}

# SPDX-License-Identifier: Apache-2.0
"""Preserve and replay a small unopened Store against its sealed ACK ledger."""
import argparse
from dataclasses import dataclass
import hashlib
import io
import json
import os
from pathlib import Path, PurePosixPath
import re
import stat
import struct
import sys
import tarfile

if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).resolve().parent))

from service import Campaign, oracle


HEADER_SIZE = 32
WAL_MAGICS = (b"HWWAL001", b"CDBWAL01")
COUNT = 5
POINT = {"ack_count": COUNT, "issued": COUNT + 1}
SUFFIX = "replacement-acked"
ARCHIVE = "cold-store.tar.gz"
RECEIPT = "cold-disk.json"
MAX_STORE_BYTES = 32 * 1024**2
MAX_ARCHIVE_BYTES = MAX_STORE_BYTES + 1024**2
MAX_MEMBERS = 256
PART = re.compile(r"[A-Za-z0-9_+][A-Za-z0-9_.+-]{0,127}")


@dataclass
class RecoveryArguments:
    binary: Path
    ledger_dir: Path
    fixture: str = "churn"
    batches: int = COUNT


def need(ok, reason):
    if not ok:
        raise ValueError(reason)


def safe_name(name):
    path = PurePosixPath(name)
    need(path.as_posix() == name and 1 <= len(path.parts) <= 24
         and path.parts[0] == "store" and all(PART.fullmatch(x) for x in path.parts), f"unsafe Store member: {name}")
    return path


def signature(row):
    return row.st_dev, row.st_ino, row.st_mode, row.st_nlink, row.st_size, row.st_mtime_ns, row.st_ctime_ns


def inventory(store):
    """Names, including empty directories, and stat fingerprints from the original Store."""
    need(store.name == "store" and store.resolve(strict=True) == store, "cold fixture Store must be canonical")
    root_device = store.lstat().st_dev
    need(root_device == store.parent.lstat().st_dev, "cold Store is a nested mount")
    members, total = {}, 0

    def visit(path):
        nonlocal total
        name = path.relative_to(store.parent).as_posix()
        safe_name(name)
        row = path.lstat()
        need(row.st_dev == root_device and len(members) < MAX_MEMBERS, "cold Store has a submount or too many members")
        directory = stat.S_ISDIR(row.st_mode)
        need(directory or (stat.S_ISREG(row.st_mode) and row.st_nlink == 1), f"unsupported Store file: {name}")
        members[name] = (directory, signature(row))
        if directory:
            for child in sorted(path.iterdir()):
                visit(child)
        else:
            total += row.st_size
            need(total <= MAX_STORE_BYTES, "cold Store exceeds the small fixture limit")

    visit(store)
    need(members["store"][0], "cold Store root is not a directory")
    return members


def pinned_file(root, name, maximum):
    path = root / name
    row = path.lstat()
    need(path.resolve(strict=True) == path and stat.S_ISREG(row.st_mode)
         and 0 < row.st_size <= maximum, f"invalid cold evidence file: {name}")
    return path


def digest(path):
    h = hashlib.sha256()
    with path.open("rb") as source:
        for block in iter(lambda: source.read(65536), b""):
            h.update(block)
    return h.hexdigest()


def preserve(store, evidence, armed_sha, boot):
    """Sync a self-contained archive and its digest before permitting any Store open."""
    need(not evidence.is_relative_to(store) and not store.is_relative_to(evidence), "Store and evidence must be disjoint")
    source = inventory(store)
    members = {}
    archive = evidence / ARCHIVE
    receipt = evidence / RECEIPT
    need(not archive.exists() and not receipt.exists(), "cold Store evidence already exists")
    pending = evidence / (ARCHIVE + ".partial")
    with pending.open("xb") as out:
        try:
            with tarfile.open(fileobj=out, mode="w:gz", compresslevel=3) as packed:
                for name, (directory, before) in source.items():
                    item = tarfile.TarInfo(name)
                    if directory:
                        item.type, item.mode = tarfile.DIRTYPE, 0o700
                        packed.addfile(item)
                        members[name] = {"kind": "directory"}
                        continue
                    file_path = store.parent / name
                    need(file_path.resolve(strict=True) == file_path, f"cold Store path changed: {name}")
                    fd = os.open(file_path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
                    with os.fdopen(fd, "rb") as stream:
                        need(signature(os.fstat(stream.fileno())) == before, f"cold Store changed: {name}")
                        raw = stream.read(before[4] + 1)
                        need(len(raw) == before[4] and signature(os.fstat(stream.fileno())) == before,
                             f"cold Store changed during read: {name}")
                    item.mode, item.size = 0o600, len(raw)
                    packed.addfile(item, io.BytesIO(raw))
                    members[name] = {"kind": "file", "bytes": len(raw), "sha256": hashlib.sha256(raw).hexdigest()}
            need(inventory(store) == source and 0 < out.tell() <= MAX_ARCHIVE_BYTES, "cold Store changed during capture or archive exceeds bound")
            oracle.sync(out)
            os.link(pending, archive)
        finally:
            pending.unlink()
    oracle.sync_dir(evidence)
    seal = {"schema": 1, "armed_sha256": armed_sha, "boot_id": boot,
            "archive_sha256": digest(archive), "archive_bytes": archive.stat().st_size, "members": members}
    oracle.save(receipt, oracle.line(seal))
    return {"archive": ARCHIVE, "archive_sha256": seal["archive_sha256"], "manifest": RECEIPT,
            "manifest_sha256": digest(receipt)}


def inspect(evidence, armed_sha, boot, *, restore=None):
    """Verify the sealed input, optionally restoring only into a fresh private work directory."""
    manifest = pinned_file(evidence, RECEIPT, 128 * 1024)
    archive = pinned_file(evidence, ARCHIVE, MAX_ARCHIVE_BYTES)
    seal = json.loads(manifest.read_bytes())
    need(seal["schema"] == 1 and seal["armed_sha256"] == armed_sha and seal["boot_id"] == boot
         and seal["archive_bytes"] == archive.stat().st_size and seal["archive_sha256"] == digest(archive)
         and 0 < len(seal["members"]) <= MAX_MEMBERS, "cold Store archive/receipt binding differs")
    if restore is not None:
        need(restore.resolve(strict=True) == restore and not restore.is_relative_to(evidence)
             and not evidence.is_relative_to(restore) and not (restore / "store").exists(),
             "restore requires a fresh Store path outside the evidence")
    got, first, total = {}, {}, 0
    with tarfile.open(archive, "r|gz") as packed:
        for item in packed:
            path = safe_name(item.name)
            need(item.name in seal["members"] and item.name not in got and len(got) < MAX_MEMBERS
                 and (path.as_posix() == "store" or got.get(path.parent.as_posix()) == {"kind": "directory"}),
                 f"unexpected, duplicate or parentless cold Store member: {item.name}")
            if item.isdir():
                need(item.size == 0, f"bad cold Store directory: {item.name}")
                got[item.name] = {"kind": "directory"}
                if restore is not None:
                    (restore / item.name).mkdir(mode=0o700)
            else:
                need(item.isfile() and 0 <= item.size <= MAX_STORE_BYTES - total, f"bad cold Store file: {item.name}")
                with packed.extractfile(item) as stream:
                    raw = stream.read(item.size + 1)
                need(len(raw) == item.size, f"truncated cold Store file: {item.name}")
                total += len(raw)
                got[item.name] = {"kind": "file", "bytes": len(raw), "sha256": hashlib.sha256(raw).hexdigest()}
                if path.parent == PurePosixPath("store/wal") and path.suffix == ".wal":
                    first[item.name] = raw[:HEADER_SIZE]
                if restore is not None:
                    need(got[item.name] == seal["members"][item.name], f"cold Store member SHA differs: {item.name}")
                    oracle.save(restore / item.name, raw)
    need(got == seal["members"] and got.get("store") == {"kind": "directory"}, "cold Store member inventory differs")
    return ({"archive": ARCHIVE, "archive_sha256": seal["archive_sha256"], "manifest": RECEIPT,
             "manifest_sha256": digest(manifest)}, got, first)


def layout(members, headers, expected):
    """Compare the old witness's layout without deciding recovery correctness."""
    manifest = members.get("store/MANIFEST", {})
    segments = {}
    errors = []
    if "sha256" not in manifest:
        errors.append("manifest_missing")
    for name, raw in headers.items():
        base = PurePosixPath(name).name
        seg = segments[base] = {"bytes": members[name]["bytes"]}
        if len(raw) != HEADER_SIZE or raw[:8] not in WAL_MAGICS:
            errors.append(f"invalid_wal_header:{base}")
            continue
        seq, lsn = struct.unpack_from("<QQ", raw, 8)
        seg.update(sequence=seq, first_lsn=lsn)
        if base != f"{seq:016x}.wal":
            errors.append(f"wal_header_name_mismatch:{base}")
    observed = {"manifest_sha256": manifest.get("sha256"), "segments": segments}
    if errors:
        return {"status": "unreadable", "expected": expected, "observed": observed, "differences": errors}
    differences = []
    if observed["manifest_sha256"] != expected["manifest_sha256"]:
        differences.append("manifest_sha256")
    if segments.keys() != expected["segments"].keys():
        differences.append("wal_segment_names")
    else:
        for name, want in expected["segments"].items():
            seen = segments[name]
            if (seen["sequence"], seen["first_lsn"]) != (want["sequence"], want["first_lsn"]):
                differences.append("wal_sequence_or_first_lsn")
            if seen["bytes"] < want["bytes"]:
                differences.append("wal_size_below_armed_suffix")
    return {"status": "different" if differences else "matched", "expected": expected,
            "observed": observed, "differences": differences}


def read_arm(root, armed_sha):
    marker = pinned_file(root, "armed.json", 64 * 1024)
    need(digest(marker) == armed_sha, "armed marker differs from off-guest receipt")
    armed = json.loads(marker.read_text())
    need(armed["confirmed_batches"] == COUNT, "unexpected HARD ACK count")
    files = {"requests_sha256": "requests.snappy", "plan_sha256": "plan.json",
             "rotation_sha256": "capture/rotation.json", "ledger_sha256": "capture/acks.ndjson"}
    for field, name in files.items():
        need(digest(pinned_file(root, name, 256 * 1024)) == armed[field], f"armed {name} differs")
    rotation = json.loads((root / "capture/rotation.json").read_text())
    return armed, rotation


def comparator(binary, source, output, armed):
    local = output / "cold-input"
    local.mkdir(mode=0o700)
    campaign = Campaign(RecoveryArguments(binary, local))
    need(all((local / name).read_bytes() == (source / name).read_bytes()
             for name in ("requests.snappy", "plan.json")),
         "fixture changed across restart")
    ledger = source / "capture/acks.ndjson"
    need(campaign.ledger_digest(ledger, COUNT) == armed["ledger_sha256"], "cold comparator ACK ledger differs")
    if output != source:
        (output / "capture").mkdir(mode=0o700)
        oracle.save(output / "capture/acks.ndjson", ledger.read_bytes())
    campaign.out = output
    campaign.captures["capture"] = COUNT
    return campaign


def point_summary(campaign, check, actual):
    n = COUNT * oracle.PER_TICK
    required = oracle.compare(campaign.rows[:n], actual)
    optional, _ = oracle.sample_index(campaign.rows[n:n + oracle.PER_TICK])
    got, _ = oracle.sample_index(actual)
    return {"status": "verified" if check["passed"] else "mismatch", "expected_confirmed_points": n,
            "confirmed_points_matching_exact_value_bits": n - required["missing"] - required["wrong_bits"],
            "unconfirmed_points_matching_exact_value_bits": sum(got.get(k) == bits for k, bits in optional.items()),
            **{key: check[key] for key in ("missing", "extra", "wrong_bits", "duplicates")}}


def read_points(campaign, scratch, result):
    check = campaign.check(scratch, POINT, "cold")
    check["writer_process"] = "armed.json"
    result["check"] = check
    actual = oracle.normalize((campaign.out / check["export"]).read_bytes())
    result["point_recovery"] = point_summary(campaign, check, actual)
    result["passed"] = check["passed"]


def replay(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--evidence", type=Path, required=True)
    p.add_argument("--armed-sha256", required=True)
    p.add_argument("--cold-archive-sha256", required=True, help="verified transfer member SHA for cold-store.tar.gz")
    p.add_argument("--binary", type=Path, required=True)
    p.add_argument("--out", type=Path, required=True)
    args = p.parse_args(argv)
    root, binary, output = (x.resolve() for x in (args.evidence, args.binary, args.out))
    need(not output.is_relative_to(root) and not root.is_relative_to(output), "use a fresh replay output outside the evidence")
    armed, rotation = read_arm(root, args.armed_sha256)
    original = json.loads(pinned_file(root, "hard-result.json", 64 * 1024).read_bytes())
    start = json.loads(pinned_file(root, "cold-start.json", 64 * 1024).read_bytes())
    need(original.get("schema") == 2 and "cold_disk" in original, "original HARD attempt has no sealed cold Store bytes")
    need(re.fullmatch(r"[0-9a-f]{64}", args.cold_archive_sha256)
         and original["cold_disk"]["archive_sha256"] == args.cold_archive_sha256,
         "cold Store archive differs from the independently pinned SHA")
    need(start == {"boot_id": original["boot_id_after"], "armed_sha256": args.armed_sha256}
         and original["boot_id_before"] == armed["boot_id"] != start["boot_id"]
         and original["armed_sha256"] == args.armed_sha256
         and all(original[k] == armed[k] for k in
                 ("candidate", "binary_sha256", "instance", "scratch_uuid", "ledger_uuid", "scratch", "ledger_dir")),
         "cold Store belongs to a different boot, disk or candidate")
    need(binary.is_file() and os.access(binary, os.X_OK) and digest(binary) == armed["binary_sha256"],
         "supply the exact executable recorded at arm, on an OS/architecture that can run it")
    output.mkdir(mode=0o700)
    pin, entries, headers = inspect(root, args.armed_sha256, start["boot_id"], restore=output)
    observed_layout = layout(entries, headers, rotation[SUFFIX])
    need(pin == original["cold_disk"] and observed_layout == original["layout"], "replay input differs from the original cold receipt")
    result = {"schema": 2, "source": "offline_copy", "candidate": armed["candidate"],
              "binary_sha256": armed["binary_sha256"], "armed_sha256": args.armed_sha256,
              "cold_disk": pin, "layout": observed_layout, "passed": False,
              "point_recovery": {"status": "error", "expected_confirmed_points": COUNT * oracle.PER_TICK}}
    try:
        campaign = comparator(binary, root, output, armed)
        read_points(campaign, output, result)
    except Exception as exc:
        result["error"] = str(exc)
        result["point_recovery"]["error"] = result["error"]
    oracle.save(output / "replay-result.json", oracle.line(result))
    print(json.dumps(result))
    return 0 if result["passed"] else 1


if __name__ == "__main__":
    try:
        raise SystemExit(replay())
    except (OSError, ValueError, KeyError, tarfile.TarError) as error:
        print(f"cold replay: {error}", file=sys.stderr)
        raise SystemExit(1)

#!/usr/bin/env python3
"""Run and verify three serial paired churn rounds on native Apple Silicon."""
import argparse
from contextlib import contextmanager
import fcntl
import hashlib
import json
import os
from pathlib import Path
import platform
import shutil
import statistics
import sys

import audit
import pilot

HERE = Path(__file__).resolve().parent
ACCEPTED = HERE / "accepted-inputs.json"
CPU_EVIDENCE_SCHEMA = 1
# The original pre-timebase pins stay in accepted-inputs.json.
PREVIOUS_HARNESS_SHA256 = {
    "pilot_sha256": "f0cc52e3cba6eea009962ef479115a5b22142d3106feefb4f94a97e579b408cd",
    "audit_sha256": "9f8ef3ead3344ee9a9b2d37f6ffd65128d9bbe926200fc8a30049e9f3bf12299",
}
CURRENT_HARNESS_SHA256 = {
    "pilot_sha256": "08e6cb6625f1cfb532c7c19caef7c4b6c34bfb4851327d818918f34232fd9614",
    "audit_sha256": "e1378e4652ad5534f0c85a3578a0822d684c2a13d35f36e8eba0cf3a818e76a4",
}
ORDER = (
    ("hourwing/stable", "hourwing/churn", "vm/churn", "vm/stable"),
    ("vm/stable", "vm/churn", "hourwing/churn", "hourwing/stable"),
    ("hourwing/stable", "hourwing/churn", "vm/churn", "vm/stable"),
)
KEYS = ("ack_measurement_points_per_s", "ack_p50_ms", "ack_p99_ms", "ack_max_ms",
        "rss_peak_mib", "measured_server_cpu_s", "reopened_allocated_kib",
        "reopened_allocated_bytes_per_acked_sample", "live_read_s", "reopened_read_s")


def file_hash(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def harness_pins():
    actual = {"pilot_sha256": file_hash(Path(pilot.__file__)), "audit_sha256": file_hash(Path(audit.__file__))}
    pilot.require(actual == CURRENT_HARNESS_SHA256, "current pilot.py or audit.py fingerprint differs")
    return actual


def accepted_inputs():
    harness_pins()
    pins = json.loads(ACCEPTED.read_text())
    recipe = {"seed": pilot.SEED, "active_slots": pilot.SLOTS, "points_per_second": pilot.POINTS_PER_SECOND,
              "warmup_seconds": pilot.WARMUP, "measured_seconds": pilot.SECONDS, "logical_start_ms": pilot.LOGICAL_START_MS}
    pilot.require(pins["schema"] == 1 and pins["recipe"] == recipe and pins["candidate"] == pilot.CANDIDATE
                  and pins["vm_sha256"] == pilot.MAC_VM, "accepted recipe differs")
    return pins


def recorded_pilot_sha256(plan, accepted):
    if "cpu_evidence_schema" not in plan:
        for key in ("pilot_sha256", "audit_sha256"):
            pilot.require(key not in plan or plan[key] == accepted[key], f"legacy {key} differs")
        return accepted["pilot_sha256"]

    version = plan["cpu_evidence_schema"]
    pilot.require(type(version) is int and version == CPU_EVIDENCE_SCHEMA, "unknown CPU evidence schema")
    recorded = plan.get("pilot_sha256")
    sources = {pins["pilot_sha256"]: pins["audit_sha256"] for pins in (harness_pins(), PREVIOUS_HARNESS_SHA256)}
    pilot.require(isinstance(recorded, str) and recorded in sources, "current pilot_sha256 missing or differs")
    pilot.require(plan.get("audit_sha256") == sources[recorded], "current audit_sha256 missing or differs")
    pilot.require(plan.get("accepted_inputs_sha256") == file_hash(ACCEPTED), "current accepted_inputs_sha256 missing or differs")
    return recorded


def input_fingerprint(frames, points):
    wire = hashlib.sha256()
    tsv = hashlib.sha256(b"tick\tbytes\tsha256\n")
    for i, frame in enumerate(frames):
        wire.update(frame)
        tsv.update(f"{i}\t{len(frame)}\t{pilot.sha(frame)}\n".encode())
    return {"frames": len(frames), "points": len(points), "distinct_identities": len({key[0] for key in points}),
            "wire_bytes": sum(map(len, frames)), "wire_sha256": wire.hexdigest(),
            "point_sha256": pilot.digest_points(points), "first_36_wire_sha256": pilot.sha(b"".join(frames[:36])),
            "input_sha256_tsv_sha256": tsv.hexdigest()}


def fixtures():
    pins = accepted_inputs()
    (stable_frames, stable), (churn_frames, churn) = pilot.fixture(False), pilot.fixture(True)
    pilot.require(audit.logical(stable) == audit.logical(churn) and
                  list(map(len, stable_frames)) == list(map(len, churn_frames)),
                  "stable and churn differ in logical input or frame lengths")
    generated = {"stable": (stable_frames, stable), "churn": (churn_frames, churn)}
    for mode, (frames, points) in generated.items():
        actual = input_fingerprint(frames, points)
        for key, pin in pins["conditions"][mode].items():
            pilot.require(actual[key] == pin, f"{mode} {key} differs from the accepted trial")
        pilot.require(all(len(identity) == 15 for identity, _ in points), f"{mode} label count changed")
    return generated


@contextmanager
def timing_lock(path):
    with path.open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as error:
            raise RuntimeError(f"Mac timing lock is busy: {path}") from error
        yield


def binary_pins(args):
    build = json.loads(args.build.read_text())
    binaries = {"hourwing": (args.hourwing or args.build.parent / build["binary"]).resolve(strict=True),
                "vm": args.vm.resolve(strict=True)}
    pins = {"hourwing": build["binary_sha256"], "vm": pilot.MAC_VM}
    accepted = accepted_inputs()
    pilot.require(build["candidate"] == pilot.CANDIDATE and build["profile"] == "release" and build["offline_locked"] is True
                  and build["source_tar_sha256"] == accepted["source_tar_sha256"]
                  and build["lock_sha256"] == accepted["cargo_lock_sha256"],
                  "missing frozen offline release provenance")
    for engine, binary in binaries.items():
        pilot.require(binary.is_file() and os.access(binary, os.X_OK) and file_hash(binary) == pins[engine],
                      f"{engine} executable or fingerprint differs")
    return binaries, pins


def output_path(path):
    root = path.parent.resolve(strict=True) / path.name
    pilot.require(not root.exists() and not root.is_symlink(), f"output already exists: {root}")
    return root


def preflight(args):
    output_free = shutil.disk_usage(output_path(args.out).parent).free if args.out is not None else None
    if args.build is not None or args.vm is not None or args.hourwing is not None:
        pilot.require(args.build is not None and args.vm is not None, "binary preflight requires --build and --vm")
        _, pins = binary_pins(args)
    else:
        pins = None
    fixtures()
    accepted = accepted_inputs()
    return {"verified": True, "recipe": accepted["recipe"], "inputs": accepted["conditions"],
            "binary_sha256": pins, "output_free_bytes": output_free}


def run(args):
    root = output_path(args.out)
    binaries, pins = binary_pins(args)
    generated = fixtures()
    root.mkdir(mode=0o700)
    order = [{"round": i, "cells": list(cells)} for i, cells in enumerate(ORDER, 1)]
    pilot.write(root / "plan.json", {"candidate": pilot.CANDIDATE, "vm": "VictoriaMetrics v1.155.0 Darwin arm64",
                                    "binary_sha256": pins, "seed": pilot.SEED, "active_slots": pilot.SLOTS,
                                    "warmup_seconds": pilot.WARMUP, "measured_seconds": pilot.SECONDS,
                                    "points_per_second": pilot.POINTS_PER_SECOND, "logical_start_ms": pilot.LOGICAL_START_MS,
                                    "labels": list(pilot.labels(0, 0)), "order": order,
                                    "initial_free_bytes": shutil.disk_usage(root).free,
                                    "cpu_evidence_schema": CPU_EVIDENCE_SCHEMA, **harness_pins(),
                                    "accepted_inputs_sha256": file_hash(ACCEPTED), "started_at_utc": pilot.now(),
                                    "build_sha256": file_hash(args.build), "scope": "native Mac loopback pilot"})
    rows = []
    for round_, cells in enumerate(ORDER, 1):
        for cell in cells:
            engine, mode = cell.split("/")
            folder = root / f"round-{round_}-{engine}-{mode}"
            pilot.require(file_hash(binaries[engine]) == pins[engine], f"{engine} binary changed before {folder.name}")
            print(f"{pilot.now()} opening {folder.name}", flush=True)
            try:
                result = pilot.run(engine, binaries[engine], folder, mode == "churn", *generated[mode])
                rows.append({"round": round_, "engine": engine, "mode": mode, "path": folder.name,
                             "ack": result["total_acked_points"], "live_missing": result["live_readback"]["missing"],
                             "reopen_missing": result["reopened_readback"]["missing"]})
            except Exception as error:
                if not folder.exists():
                    folder.mkdir()
                failure = {"round": round_, "engine": engine, "mode": mode, "path": folder.name,
                           "error": repr(error), "at_utc": pilot.now()}
                pilot.write(folder / "failure.json", failure)
                rows.append(failure)
                print(f"{pilot.now()} failed {folder.name} {error}", flush=True)
            pilot.write(root / "progress.json", {"completed": len(rows), "scheduled": 12, "cells": rows})
    for engine, binary in binaries.items():
        pilot.require(file_hash(binary) == pins[engine], f"{engine} executable changed during the run")
    pilot.write(root / "done.json", {"cells": len(rows), "errors": [r for r in rows if "error" in r],
                                    "ended_at_utc": pilot.now(), "free_bytes": shutil.disk_usage(root).free})
    print(f"{pilot.now()} finished 12 cells, beginning offline recomputation", flush=True)
    result = verify(root, generated)
    pilot.write(root / "audit.json", result)
    pilot.require(result["audit_pass"], "one or more cells did not pass independent recomputation")


def verify(root, generated=None):
    original = json.loads((root / "plan.json").read_text())
    accepted = accepted_inputs()
    expected = accepted["recipe"]
    legacy_pilot = accepted["pilot_sha256"]
    recorded_pilot = recorded_pilot_sha256(original, accepted)
    pilot.require(original["candidate"] == pilot.CANDIDATE and all(original[k] == v for k, v in expected.items())
                  and original["binary_sha256"]["vm"] == pilot.MAC_VM
                  and original.get("accepted_inputs_sha256", file_hash(ACCEPTED)) == file_hash(ACCEPTED)
                  and original["order"] == [{"round": i, "cells": list(cells)} for i, cells in enumerate(ORDER, 1)],
                  "the recorded recipe, VM fingerprint or run order differs")
    generated = generated or fixtures()
    cells = []
    end = ""
    for round_, order in enumerate(ORDER, 1):
        for cell in order:
            engine, mode = cell.split("/")
            folder = root / f"round-{round_}-{engine}-{mode}"
            try:
                pilot.require(file_hash(folder / "input-sha256.tsv") == accepted["conditions"][mode]["input_sha256_tsv_sha256"],
                              "recorded input fingerprint differs from the accepted trial")
                row = audit.verify(folder, *generated[mode], mode == "churn", legacy_pilot_sha256=legacy_pilot,
                                   recorded_pilot_sha256=recorded_pilot)
                pilot.require(row["mode"] == mode and row["binary_sha256"] == original["binary_sha256"][engine]
                              and row["harness_sha256"] == recorded_pilot, "cell mode, binary or pilot pin differs")
                pilot.require(end < row["window_begin_utc"], "timed cells overlapped or ran out of order")
                reopen = json.loads((folder / "reopen-listener.json").read_text())
                pilot.require(reopen["pid"] != row["listener"]["pid"] and
                              reopen["address"] == row["listener"]["address"] == "127.0.0.1",
                              "reopen did not use a new private server")
                end = row["window_end_utc"]
                cells.append({"round": round_, "engine": engine, "directory": folder.name, **row})
                print(f"audited {folder.name}", file=sys.stderr, flush=True)
            except (OSError, ValueError, RuntimeError, KeyError, TypeError) as error:
                cells.append({"round": round_, "engine": engine, "mode": mode, "directory": folder.name,
                              "error": str(error)})
                print(f"audit failed {folder.name} {error}", file=sys.stderr, flush=True)
    groups, paired = summarize(cells)
    return {"audit_pass": all("error" not in r for r in cells), "cells": cells,
            "groups": groups, "paired": paired, "scope": "Mac loopback pilot", "audited_at_utc": pilot.now()}


def summarize(cells):
    groups = {}
    paired = {}
    for engine in ("hourwing", "vm"):
        paired[engine] = []
        successful = [r for r in cells if r["engine"] == engine and "error" not in r]
        for mode in ("stable", "churn"):
            subset = [r for r in successful if r["mode"] == mode]
            key = f"{engine}/{mode}"
            groups[key] = {"n": len(subset), "median": (
                {k: statistics.median(r[k] for r in subset) if all(r[k] is not None for r in subset) else None
                 for k in KEYS} if len(subset) == 3 else None)}
            groups[key]["immediate_counts"] = [r["readback"]["live"] for r in subset]
            groups[key]["reopened_counts"] = [r["readback"]["reopen"] for r in subset]
        for n in range(1, 4):
            match = {r["mode"]: r for r in successful if r["round"] == n}
            if match.keys() == {"stable", "churn"}:
                paired[engine].append({"round": n, "churn_minus_stable_pct": {
                    k: (match["churn"][k] / match["stable"][k] - 1) * 100
                    for k in KEYS if match["stable"][k] and match["churn"][k] is not None}})
    return groups, paired


def main():
    if platform.system() != "Darwin" or platform.machine() != "arm64":
        raise SystemExit("native Apple Silicon Mac required")
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="action", required=True)
    action = sub.add_parser("run")
    for key in ("build", "vm", "out", "lock-file"):
        action.add_argument("--" + key, type=Path, required=True)
    action.add_argument("--hourwing", type=Path, help="override the executable recorded in --build")
    check = sub.add_parser("preflight")
    for key in ("build", "hourwing", "vm", "out"):
        check.add_argument("--" + key, type=Path)
    sub.add_parser("audit").add_argument("out", type=Path)
    args = parser.parse_args()
    os.umask(0o077)
    if args.action == "preflight":
        print(json.dumps(preflight(args), indent=2))
        return
    if args.action == "audit":
        result = verify(args.out.resolve(strict=True))
        print(json.dumps(result, indent=2, sort_keys=True))
        return 0 if result["audit_pass"] else 1
    with timing_lock(args.lock_file):
        run(args)


if __name__ == "__main__":
    raise SystemExit(main())

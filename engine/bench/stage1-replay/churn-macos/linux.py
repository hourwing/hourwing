#!/usr/bin/env python3
"""Reproduce the frozen 36-frame Linux churn pilot with explicit local binaries."""
import argparse
import json
import os
from pathlib import Path
import platform
import subprocess

import audit
import linux_stats
import matrix
import pilot

SECONDS = 24
LEGACY_PILOT = "e55728068bb8e2d41dc86374827c7502b87e9ec851b9aaae8976c69baac5e41d"
LEGACY_TIMEBASE = {"clock_ticks_per_second": 100, "page_size_bytes": 4096}
BINARIES = {
    "hourwing": "1392fea5a5db382d2d2f396e3f621ed361b844aa5855db77b111c1e4dc0fe1f1",
    "vm": "aca3c49816db88c0e48012772fcf2a94eb66aaccd925b35d397b8b6f7f40fb43",
}
POINT_PINS = {
    "stable": "801eebd1fcfb06125acec2e243bba5e1eee30a895089642dbdeed1f60a479a42",
    "churn": "7f56b5553e8ac6864610a287a0920a4172b70a8c049c48e9777e39c567232a82",
}
TSV_PINS = {
    "stable": "56c82121ffef7b39b0380bcd148e29b7bccfe1f2597b58c4bd7a8894bf182fb9",
    "churn": "ec944eb70bdf35ec0b6b58867ebec41d8152b312af8ac2a42ec298013b074356",
}
FIRST = ("hourwing/stable", "vm/stable", "vm/churn", "hourwing/churn")
ORDER = (FIRST, ("hourwing/churn", "vm/churn", "vm/stable", "hourwing/stable"), FIRST)
RECIPE = {"seed": pilot.SEED, "active_slots": pilot.SLOTS, "warmup_s": pilot.WARMUP,
          "planned_measurement_s": SECONDS, "logical_start_ms": pilot.LOGICAL_START_MS,
          "logical_reporting_points_per_s": pilot.POINTS_PER_SECOND}
SCOPE = "local Linux loopback churn pilot"
need = pilot.require


def fixtures():
    reference = matrix.accepted_inputs()["conditions"]
    generated, pins = {}, {}
    for mode, identities in (("stable", 12000), ("churn", 36000)):
        frames, points = pilot.fixture(mode == "churn", seconds=SECONDS)
        generated[mode] = frames, points
        pin = matrix.input_fingerprint(frames, points)
        need((pin["frames"], pin["points"], pin["distinct_identities"], pin["wire_bytes"], pin["wire_sha256"],
              pin["point_sha256"], pin["input_sha256_tsv_sha256"]) ==
             (36, 36000, identities, 14364252, reference[mode]["first_36_wire_sha256"], POINT_PINS[mode], TSV_PINS[mode]),
             f"{mode}: input differs from the accepted Linux 36-frame trial")
        pins[mode] = pin
    a, b = (generated[mode] for mode in ("stable", "churn"))
    need(list(map(len, a[0])) == list(map(len, b[0])) and audit.logical(a[1]) == audit.logical(b[1]),
         "stable and churn differ in logical input or frame lengths")
    return generated, pins


def binary_paths(args):
    paths = {"hourwing": args.hourwing.resolve(strict=True), "vm": args.vm.resolve(strict=True)}
    for engine, path in paths.items():
        need(path.is_file() and os.access(path, os.X_OK) and matrix.file_hash(path) == BINARIES[engine],
             f"{engine} executable or frozen Linux ELF fingerprint differs")
    return paths


def harness_pins():
    return {**matrix.harness_pins(), "linux_stats_sha256": matrix.file_hash(Path(linux_stats.__file__))}


def verify_cell(path, engine, mode, generated, *, recorded=None, timebase=None):
    read = lambda name: json.loads((path / name).read_text())
    plan, run = read("plan.json"), read("result.json")
    local = matrix.harness_pins()["pilot_sha256"]
    source = recorded or plan["harness_sha256"]
    need(source in (local, LEGACY_PILOT), "unrecognized Linux pilot source")
    need(all(m[key] == value for m in (plan, run) for key, value in RECIPE.items()) and
         all((m["engine"], m["mode"], m["binary_sha256"]) == (engine, mode, BINARIES[engine]) for m in (plan, run)),
         "Linux cell recipe, engine or ELF pin differs")
    if timebase is not None:
        need(plan["linux_timebase"] == timebase, "cell Linux timebase differs from the matrix")
    need(matrix.file_hash(path / "input-sha256.tsv") == TSV_PINS[mode], "wire fixture differs from the accepted input")
    row = audit.verify(path, *generated[mode], mode == "churn", recorded_pilot_sha256=source,
                       seconds=SECONDS, linux=True)
    if source == LEGACY_PILOT:
        need(plan["linux_timebase"] == LEGACY_TIMEBASE, "archived Linux timebase differs from the accepted trial")
    receipts = [json.loads(line) for line in (path / "writes.ndjson").read_text().splitlines()]
    reopen = read("reopen-listener.json")
    need(plan["planned_total_points"] == run["planned_total_points"] == run["total_input_points"] ==
         run["total_acked_points"] == row["ack_total_points"] == 36000 and
         run["measured_input_points"] == run["measured_acked_points"] == row["ack_measurement_points"] == 24000,
         "planned, sent or acknowledged totals differ")
    need(max(r["send_ns"] - r["scheduled_ns"] for r in receipts) <= 125_000_000 and
         reopen["address"] == row["listener"]["address"] == "127.0.0.1" and
         reopen["pid"] != row["listener"]["pid"] and
         (engine == "vm" or row["readback"]["live"] == 36000), "pacing or immediate/reopened integrity differs")
    need(all(type(run[k]) is int and run[k] > 0 for k in ("live_store_bytes_before_reads",
             "stopped_store_bytes", "reopened_store_bytes_before_read")), "unavailable disk allocation")
    return {"engine": engine, "requests_204": len(receipts), **row}


def audited_cells(root, plan, generated):
    rounds = plan["rounds"]
    need(plan["scope"] == SCOPE and type(rounds) is int and 1 <= rounds <= len(ORDER) and
         plan["order"] == [list(cells) for cells in ORDER[:rounds]] and plan["recipe"] == RECIPE and
         plan["candidate"] == pilot.CANDIDATE and plan["binary_sha256"] == BINARIES and
         all(plan.get(key) == pin for key, pin in harness_pins().items()), "Linux matrix plan differs")
    cells, end = [], ""
    for number, order in enumerate(ORDER[:rounds], 1):
        for cell in order:
            engine, mode = cell.split("/")
            folder = root / f"round-{number}-{engine}-{mode}"
            row = verify_cell(folder, engine, mode, generated, recorded=plan["pilot_sha256"], timebase=plan["linux_timebase"])
            need(end < row["window_begin_utc"], "timed cells overlapped or ran out of order")
            end = row["window_end_utc"]
            cells.append({"round": number, **row})
    groups, paired = matrix.summarize(cells)
    return {"audit_pass": True, "scope": SCOPE, "cells": cells, "groups": groups, "paired": paired,
            "acked_points": sum(row["ack_total_points"] for row in cells),
            "reopened_points": sum(row["readback"]["reopen"] for row in cells)}


def run(args, generated, pins, binaries):
    need(platform.system() == "Linux" and platform.machine() == "x86_64", "Linux x86-64 execution required")
    root = matrix.output_path(args.out)
    clock = linux_stats.timebase()
    vm_version = subprocess.check_output([binaries["vm"], "-version"], text=True, timeout=10).strip()
    need("tags-v1.155.0-" in vm_version, "unexpected VictoriaMetrics version")
    root.mkdir(mode=0o700)
    plan = {"scope": SCOPE, "rounds": args.rounds, "order": [list(cells) for cells in ORDER[:args.rounds]],
            "recipe": RECIPE, "candidate": pilot.CANDIDATE, "binary_sha256": BINARIES, "vm_version": vm_version,
            "inputs": pins, "linux_timebase": clock, **harness_pins(), "host": platform.platform()}
    pilot.write(root / "plan.json", plan)
    for number, order in enumerate(ORDER[:args.rounds], 1):
        for cell in order:
            engine, mode = cell.split("/")
            folder = root / f"round-{number}-{engine}-{mode}"
            need(matrix.file_hash(binaries[engine]) == BINARIES[engine], "executable changed during the run")
            pilot.run(engine, binaries[engine], folder, mode == "churn", *generated[mode], seconds=SECONDS)
            row = verify_cell(folder, engine, mode, generated, recorded=plan["pilot_sha256"], timebase=clock)
            print(f"{folder.name}: verified {row['readback']['reopen']} points after reopen", flush=True)
    binary_paths(args)
    pilot.write(root / "audit.json", audited_cells(root, plan, generated))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="action", required=True)
    check = sub.add_parser("preflight")
    action = sub.add_parser("run")
    for key in ("hourwing", "vm"):
        check.add_argument("--" + key, type=Path)
        action.add_argument("--" + key, type=Path, required=True)
    action.add_argument("--out", type=Path, required=True)
    action.add_argument("--rounds", type=int, choices=range(1, 4), default=1)
    sub.add_parser("audit").add_argument("out", type=Path)
    cell = sub.add_parser("audit-cell")
    cell.add_argument("out", type=Path)
    cell.add_argument("--engine", choices=BINARIES, required=True)
    cell.add_argument("--mode", choices=POINT_PINS, required=True)
    args = parser.parse_args()
    os.umask(0o077)
    generated, pins = fixtures()
    if args.action == "run":
        run(args, generated, pins, binary_paths(args))
        return
    if args.action == "preflight":
        need(bool(args.hourwing) == bool(args.vm), "supply both binaries for ELF preflight")
        if args.hourwing is not None:
            binary_paths(args)
        result = {"verified": True, "recipe": RECIPE, "inputs": pins,
                  "binary_sha256": BINARIES if args.hourwing is not None else None}
    elif args.action == "audit-cell":
        result = verify_cell(args.out, args.engine, args.mode, generated)
    else:
        plan = json.loads((args.out / "plan.json").read_text())
        need(plan["inputs"] == pins, "Linux matrix input pins differ")
        result = audited_cells(args.out, plan, generated)
    print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()

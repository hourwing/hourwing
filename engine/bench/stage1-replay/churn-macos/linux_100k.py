"""Replay and verify the 100,000-active-series fixed-rate Linux comparison."""

import argparse
from dataclasses import asdict
import hashlib
import http.client
import json
import math
import os
from pathlib import Path
import platform
import statistics
import subprocess
import time

import linux
import linux_stats as stats
import matrix
import paced_workload as w
import pilot


# Each pair shares a wire input. Swap the engine order between rounds.
ROUNDS = (
    (("stable", "hourwing"), ("stable", "vm"), ("churn", "vm"), ("churn", "hourwing")),
    (("churn", "hourwing"), ("churn", "vm"), ("stable", "vm"), ("stable", "hourwing")),
    (("stable", "hourwing"), ("stable", "vm"), ("churn", "vm"), ("churn", "hourwing")),
)
WIRE_SHA256 = {
    "stable": "b170cf69799c3ffa6f1673606bc341a5bc7fbd8cc732481d3e3e6473f16569cd",
    "churn": "3acc316144204814b7f0a436894a6b47adeec64f6e54c9b0cb2228590cd51d0f",
}
LOGICAL_SHA256 = "8911997d3bbef0583613edd8aba737de30a2982c3a901e84e46aec7a9026c0a1"


def read(path):
    return json.loads(path.read_bytes())


def allocated(path):
    return int(subprocess.check_output(["du", "-sk", path], text=True, timeout=8).split()[0]) * 1024


def sender(port, pid, cell, frames, mode, shape, timebase):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=3)
    tick_ns = 1_000_000_000
    due0 = time.monotonic_ns() + 200_000_000
    planned_end = due0 + shape.seconds * tick_ns
    try:
        with (cell / "writes.ndjson").open("x", buffering=1) as log:
            for tick, pin in enumerate(frames):
                body = w.verified_frame(mode / f"{tick:03d}.snappy", pin)
                due = due0 + tick * tick_ns
                time.sleep(max(0, (due - time.monotonic_ns()) / 1e9))
                if tick == shape.period:
                    begin = stats.process_metrics(pid, timebase)
                    client_start = time.process_time_ns()
                sent = time.monotonic_ns()
                pilot.require(0 <= sent - due <= 125_000_000, f"missed send deadline at tick {tick}")
                code, response = w.post(conn, body)
                ack = time.monotonic_ns()
                row = {**pin, "due_ns": due, "send_ns": sent, "ack_ns": ack, "status": code,
                       "sent_points": pin["points"], "acked_points": pin["points"] if code == 204 else 0,
                       "db": stats.process_metrics(pid, timebase)}
                if response:
                    row["response_prefix"] = response.decode("utf-8", errors="replace")
                log.write(json.dumps(row, separators=(",", ":")) + "\n")
                pilot.require(code == 204 and ack < due + tick_ns, f"write lost its tick budget or returned HTTP {code}")
            time.sleep(max(0, (planned_end - time.monotonic_ns()) / 1e9))
            end = stats.process_metrics(pid, timebase)
            return {"planned_start_ns": due0, "planned_end_ns": planned_end, "end_ns": time.monotonic_ns(),
                    "db_start": begin, "db_end": end, "client_measurement_cpu_ns": time.process_time_ns() - client_start}
    finally:
        conn.close()


def write_audit(cell, shape):
    plan, timing = (read(cell / name) for name in ("plan.json", "timing.json"))
    mode = plan["input"]
    pilot.require(plan["shape"] == asdict(shape) and plan["seed"] == pilot.SEED and plan["logical_start_ms"] == w.ts(0),
                  "cell geometry or seed differs")
    frames = mode["frames"]
    with (cell / "writes.ndjson").open() as raw:
        rows = [json.loads(line) for line in raw]
    pilot.require(len(rows) == len(frames) == shape.seconds and mode["wire_bytes"] == sum(x["bytes"] for x in frames),
                  "tick count or wire size differs")
    anchor = timing["planned_start_ns"]
    timebase = plan["linux_timebase"]
    stats.validate_timebase(timebase)
    proc_start, proc_end = timing["db_start"], timing["db_end"]
    last_ack = anchor
    for tick, (row, pin) in enumerate(zip(rows, frames, strict=True)):
        points = shape.interval(tick)[1] - shape.interval(tick)[0]
        changes = shape.churn if plan["mode"] == "churn" and tick >= shape.period else 0
        due = anchor + tick * 1_000_000_000
        pilot.require(all(row[k] == v for k, v in pin.items()) and row["tick"] == tick and row["replaced"] == changes
                      and row["status"] == 204 and row["points"] == row["sent_points"] == row["acked_points"] == points
                      and row["due_ns"] == due and last_ack <= due <= row["send_ns"] <= row["ack_ns"] < due+1_000_000_000
                      and row["send_ns"] - due <= 125_000_000, f"tick ledger differs at {tick}")
        last_ack = row["ack_ns"]
    pilot.require(timing["planned_end_ns"] == anchor + shape.seconds * 1_000_000_000
                  and 0 <= timing["end_ns"] - timing["planned_end_ns"] <= 200_000_000,
                  "actual measurement end differs")
    warm, measured = rows[:shape.period], rows[shape.period:]
    chain = [*(row["db"] for row in warm), proc_start, *(row["db"] for row in measured), proc_end]
    pilot.require(all(r["process_start_ticks"] == proc_start["process_start_ticks"] and r["rss_pages"] > 0
                      and r["rss_bytes"] == r["rss_pages"]*timebase["page_size_bytes"] for r in chain),
                  "process identity or RSS units differ")
    for prev, curr in zip(chain, chain[1:]):
        stats.cpu_seconds(prev["cpu_ticks"], curr["cpu_ticks"], timebase)
    delays = sorted((r["ack_ns"]-r["send_ns"])/1e6 for r in measured)
    return {"planned_points": shape.points, "sent_points": sum(r["sent_points"] for r in rows),
            "acked_points": sum(r["acked_points"] for r in rows), "http_204": len(rows),
            "measured_points": sum(r["acked_points"] for r in measured),
            "measured_replacements": sum(r["replaced"] for r in measured),
            "p50_ms": statistics.median(delays), "p99_ms": delays[math.ceil(.99*len(delays))-1],
            "max_ms": delays[-1], "rss_samples": len(measured), "rss_peak_sampled_bytes": max(r["db"]["rss_bytes"] for r in measured),
            "database_cpu_seconds": stats.cpu_seconds(proc_start["cpu_ticks"], proc_end["cpu_ticks"], timebase),
            "sender_cpu_seconds": timing["client_measurement_cpu_ns"]/1e9, "last_ack_ns": last_ack,
            "max_send_lag_ms": max((r["send_ns"]-r["due_ns"])/1e6 for r in rows)}


def audit_cell(cell, shape=w.FULL):
    result = write_audit(cell, shape)
    plan, disk = (read(cell / name) for name in ("plan.json", "disk.json"))
    first, second = (read(cell / name) for name in ("listener.json", "reopen-listener.json"))
    pilot.require(first["address"] == second["address"] == "127.0.0.1"
                  and first["pid"] != second["pid"], "no separate loopback process on reopen")
    pilot.require(all(type(n) is int and n > 0 for n in disk.values()) and
                  set(disk) == {"before_live", "stopped", "before_reopen_read"}, "allocated bytes missing")
    for name in ("live", "reopen"):
        index = read(cell / name / "index.json")
        visibility = w.audit_exports(cell / name, index, shape, plan["mode"] == "churn")
        pilot.require(not any(visibility[k] for k in ("extra", "duplicate", "wrong_bits"))
                      and (not visibility["missing"] or (name == "live" and plan["engine"] == "vm")),
                      f"{name}: integrity check failed: {visibility}")
        visibility["first_shard_after_ack_ms"] = (index[0]["start_ns"]-result["last_ack_ns"])/1e6
        visibility["last_shard_after_ack_ms"] = (index[-1]["end_ns"]-result["last_ack_ns"])/1e6
        pilot.require(0 <= visibility["first_shard_after_ack_ms"] <= visibility["last_shard_after_ack_ms"],
                      "export and ACK timing differ")
        if name == "reopen" or plan["engine"] != "vm":
            expected_series = shape.slots + (shape.churn*shape.measured if plan["mode"] == "churn" else 0)
            pilot.require(visibility["identities"] == expected_series, "wrong historical identity count")
        result[name] = visibility
    return {"mode": plan["mode"], "engine": plan["engine"], **result, "allocated_bytes": disk}


def run_cell(engine, binary, cell, mode, pool, mode_plan, shape=w.FULL):
    cell.mkdir()
    timebase = stats.timebase()
    binary_sha = matrix.file_hash(binary)
    pilot.require(binary_sha == linux.BINARIES[engine], f"{engine} binary changed before launch")
    pilot.write(cell / "plan.json", {"engine": engine, "mode": mode, "sha256": binary_sha,
                                    "shape": asdict(shape), "seed": pilot.SEED, "logical_start_ms": w.ts(0),
                                    "linux_timebase": timebase, "input": mode_plan, "started_utc": pilot.now()})
    # Validate and warm each input page before measurement without keeping the entire wire in the sender.
    wire = hashlib.sha256()
    for pin in mode_plan["frames"]:
        wire.update(w.verified_frame(pool / f"{pin['tick']:03d}.snappy", pin))
    pilot.require(wire.hexdigest() == mode_plan["wire_sha256"], "preloaded wire digest differs")
    store = cell / "store"
    disk = {}
    with pilot.server(binary, engine, store, cell / "server.log") as (port, proc):
        pilot.write(cell / "listener.json", {"address": "127.0.0.1", "port": port, "pid": proc.pid})
        timing = sender(port, proc.pid, cell, mode_plan["frames"], pool, shape, timebase)
        disk["before_live"] = allocated(store)
        w.capture(port, cell / "live", shape)
    disk["stopped"] = allocated(store)
    with pilot.server(binary, engine, store, cell / "reopen.log") as (port, proc):
        pilot.write(cell / "reopen-listener.json", {"address": "127.0.0.1", "port": port, "pid": proc.pid})
        disk["before_reopen_read"] = allocated(store)
        w.capture(port, cell / "reopen", shape)
    pilot.write(cell / "timing.json", timing)
    pilot.write(cell / "disk.json", disk)
    audit = audit_cell(cell, shape)
    pilot.write(cell / "result.json", audit)
    return audit


def inputs(pool=None):
    modes = w.input_plan(root=pool)
    for mode, wire_sha in WIRE_SHA256.items():
        generated = modes[mode]
        pilot.require(generated["wire_sha256"] == wire_sha
                      and generated["logical_sha256"] == LOGICAL_SHA256
                      and generated["wire_bytes"] == 199_500_600,
                      f"{mode} input differs from the 100k trial")
    return modes


def verify_cell(cell, engine, mode, mode_plan):
    plan = read(cell / "plan.json")
    pilot.require((plan["engine"], plan["mode"], plan["sha256"]) == (engine, mode, linux.BINARIES[engine])
                  and plan["input"] == mode_plan, f"{cell.name}: engine or wire plan differs")
    actual = audit_cell(cell)
    pilot.require(actual == read(cell / "result.json"), f"{cell.name}: recorded result differs from raw files")
    return actual


def cells(rounds):
    for number, order in enumerate(ROUNDS[:rounds], start=1):
        for mode, engine in order:
            yield f"round-{number}-{engine}-{mode}", mode, engine


def plan_for(rounds, modes):
    pilot.require(type(rounds) is int and 1 <= rounds <= len(ROUNDS), "expected one to three rounds")
    return {"candidate": pilot.CANDIDATE, "binary_sha256": linux.BINARIES, "rounds": rounds,
            "shape": asdict(w.FULL), "seed": pilot.SEED, "logical_start_ms": w.ts(0),
            "inputs": w.pins(modes), "order": [name for name, _, _ in cells(rounds)]}


def compact(cell, result):
    return {"cell": cell, "acked_points": result["acked_points"], "live_points": result["live"]["observed"],
            "reopened_points": result["reopen"]["observed"], "reopened_series": result["reopen"]["identities"],
            "p99_ms": result["p99_ms"], "rss_peak_sampled_bytes": result["rss_peak_sampled_bytes"],
            "database_cpu_seconds": result["database_cpu_seconds"], "allocated_bytes": result["allocated_bytes"]}


def run(args):
    binaries = linux.binary_paths(args)
    pilot.require(platform.system() == "Linux", "running the 100k replay requires Linux")
    root = matrix.output_path(args.out)
    root.mkdir(mode=0o700)
    pool = root / "inputs"
    modes = inputs(pool)
    pilot.write(root / "plan.json", plan_for(args.rounds, modes))
    results = []
    for name, mode, engine in cells(args.rounds):
        result = run_cell(engine, binaries[engine], root / name, mode, pool / mode, modes[mode])
        results.append(compact(name, result))
        print(f"{name}: verified {result['reopen']['observed']} points after reopen", flush=True)
    pilot.write(root / "audit.json", results)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    actions = parser.add_subparsers(dest="action", required=True)
    preflight = actions.add_parser("preflight", help="regenerate both 75-frame inputs and check the accepted hashes")
    replay = actions.add_parser("run", help="run new loopback stores in a fresh directory")
    for command in (preflight, replay):
        for engine in linux.BINARIES:
            command.add_argument("--" + engine, type=Path, required=command is replay)
    replay.add_argument("--rounds", type=int, choices=range(1, 4), default=3)
    replay.add_argument("--out", type=Path, required=True)
    actions.add_parser("audit", help="verify a saved round or matrix").add_argument("out", type=Path)
    single = actions.add_parser("audit-cell", help="verify one original cell with its raw gzip exports")
    single.add_argument("out", type=Path)
    single.add_argument("--mode", choices=WIRE_SHA256, required=True)
    single.add_argument("--engine", choices=linux.BINARIES, required=True)
    args = parser.parse_args()
    os.umask(0o077)
    if args.action == "run":
        run(args)
        return
    if args.action == "preflight":
        pilot.require(bool(args.hourwing) == bool(args.vm), "supply both binaries for ELF preflight")
        if args.hourwing is not None:
            linux.binary_paths(args)
    modes = inputs()
    if args.action == "audit-cell":
        result = compact(args.out.name, verify_cell(args.out, args.engine, args.mode, modes[args.mode]))
    elif args.action == "audit":
        plan = read(args.out / "plan.json")
        rounds = plan["rounds"]
        pilot.require(plan == plan_for(rounds, modes), "saved matrix plan differs")
        result = [compact(name, verify_cell(args.out / name, engine, mode, modes[mode]))
                  for name, mode, engine in cells(rounds)]
        pilot.require(result == read(args.out / "audit.json"), "saved matrix results differ")
    else:
        result = {"shape": asdict(w.FULL), "inputs": w.pins(modes), "binary_sha256": linux.BINARIES if args.vm else None}
    print(json.dumps(result, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()

#!/usr/bin/env python3
"""Run each bench configuration N times (default 3) and report the median of every metric.

Run with `python3 -I bench/medians.py ...` (stdlib only).

  python3 -I bench/medians.py ingest --systems vm,hourwing --datasets s1m-r40 --concurrency 32 [--runs 3]
  python3 -I bench/medians.py rss --systems vm,hourwing --datasets s1m-r40 [--runs 3]
  python3 -I bench/medians.py report RESULT.json [RESULT.json ...]   # aggregate existing results only

Runs are interleaved (vm run1, hourwing run1, vm run2, ...) so slow drift of the machine (thermal,
background load) affects both systems alike. A run whose JSON result is missing or whose replay
is incomplete / verification failed is reported and excluded from the median (never silently).
Output: a table on stdout and `<results dir>/medians-<kind>-<timestamp>.json`.
"""

import argparse
import datetime
import json
import os
import statistics
import subprocess
import sys

BENCH = os.path.dirname(os.path.abspath(__file__))
sys.dont_write_bytecode = True
sys.path.insert(0, BENCH)
import g2_acceptance

INGEST_METRICS = [
    "acked_samples_per_s",
    "sink_samples_per_s",
    "headroom_samples_per_s",
    "sink_over_database",
    "bytes_per_sample_after_restart",
    "bytes_per_sample_after_force_merge",
    "rss_peak_replay_kib",
    "rss_end_settle_kib",
    "rss_peak_replay_bytes_per_active_series",
    "rss_end_settle_bytes_per_active_series",
    "phys_footprint_peak_replay_bytes",
    "phys_footprint_end_settle_bytes",
    "replay_wall_s",
]
RSS_METRICS = [
    "rss_bytes_per_active_series",
    "phys_footprint_bytes_per_active_series",
    "rss_after_run_bytes_per_active_series",
    "rss_median_last_half_kib",
    "rss_peak_kib",
    "achieved_samples_per_s",
    "max_pacing_lag_ms",
    "actual_send_s",
    "target_duration_s",
    "target_samples_per_s",
    "acked_samples",
    "expected_samples",
    "rss_window_samples",
    "rss_window_max_gap_ms",
]


def loadgen(r):
    # Historical results were same-host. Keep them in their own report groups.
    info = r.get("loadgen", {"mode": "local"})
    return info if isinstance(info, dict) else {"mode": "unverified"}


def verified_split(info):
    if info.get("mode") != "split" or not info.get("binary_sha256") or not info.get("dataset_sha256"):
        return False
    database, client = info.get("database"), info.get("client")
    return (isinstance(database, dict) and isinstance(client, dict)
            and all(database.get(k) and client.get(k) and database[k] != client[k] for k in ("ip", "boot_id", "machine")))


def run_valid(r, formal=False):
    info = loadgen(r)
    if info.get("mode") != "local" and not verified_split(info):
        return ["missing verified load generator provenance"]
    if formal or r.get("g2") is True:
        if not verified_split(info):
            return ["G2 requires verified split load generator provenance"]
        problems = g2_acceptance.run_problems(r)
        if problems:
            return problems
        if r.get("g2") is not True:
            return ["missing G2 run marker"]
    s = r.get("summary")
    if not isinstance(s, dict) or not s:
        return ["missing run summary"]
    if r.get("kind") == "ingest":
        problems = []
        if not s.get("replay_complete"):
            problems.append("replay incomplete")
        if not s.get("verify_ok"):
            problems.append("verification failed")
        if r.get("system") == "vm" and s.get("vm_all_rows_added") is False:
            problems.append("VM did not add all acked rows")
        return problems
    if r.get("kind") == "rss-steady":
        rep = r.get("replay") or {}
        problems = []
        if (rep.get("requests_failed_after_retries") or 0) > 0 or (rep.get("requests_dropped_4xx") or 0) > 0:
            problems.append("replay lost requests")
        return problems
    return ["unknown result kind"]


def aggregate(paths, formal=False):
    groups = {}
    for p in paths:
        try:
            with open(p, encoding="utf-8") as f:
                r = json.load(f)
        except (OSError, json.JSONDecodeError) as e:
            print(f"medians: cannot read {p}: {e}", file=sys.stderr)
            continue
        manifest = r.get("dataset_manifest")
        dataset_format = manifest.get("format") if isinstance(manifest, dict) else None
        if not isinstance(dataset_format, str):
            dataset_format = None
        key = (r.get("kind"), r.get("system"), r.get("dataset"), r.get("concurrency"), dataset_format,
               json.dumps(loadgen(r), sort_keys=True), r.get("g2") is True)
        groups.setdefault(key, []).append((p, r))
    out = []
    for key in sorted(groups, key=lambda k: tuple(str(x) for x in k)):
        kind, system, dataset, conc, dataset_format, topology, g2 = key
        metrics = INGEST_METRICS if kind == "ingest" else RSS_METRICS
        runs, excluded = [], []
        for p, r in groups[key]:
            probs = run_valid(r, formal=formal)
            (excluded if probs else runs).append({"file": p, "run_id": r.get("run_id"), "problems": probs, "summary": r.get("summary")})
        med = {}
        for m in metrics:
            vals = [x["summary"].get(m) for x in runs if x["summary"] and x["summary"].get(m) is not None]
            if vals:
                med[m] = {"median": statistics.median(vals), "values": vals}
        out.append({
            "kind": kind, "system": system, "dataset": dataset, "concurrency": conc,
            "dataset_format": dataset_format,
            "loadgen": json.loads(topology), "g2": g2, "valid_runs": len(runs), "excluded_runs": [{"file": x["file"], "problems": x["problems"]} for x in excluded],
            "medians": med,
        })
    return out


def print_table(agg):
    for g in agg:
        title = f"{g['kind']} system={g['system']} dataset={g['dataset']}"
        if g["dataset_format"] is not None:
            title += f" format={g['dataset_format']}"
        if g["kind"] == "ingest":
            title += f" concurrency={g['concurrency']}"
        info = g["loadgen"]
        title += f" loadgen={info.get('mode', 'unverified')}"
        if verified_split(info):
            title += f" {info['client']['ip']} -> {info['database']['ip']}"
            title += " [G2 evidence]" if g["g2"] else " [split smoke]"
        print(f"\n== {title}: {g['valid_runs']} valid run(s)")
        for x in g["excluded_runs"]:
            print(f"   EXCLUDED {x['file']}: {', '.join(x['problems'])}")
        for m, v in g["medians"].items():
            vals = ", ".join(f"{x:g}" if isinstance(x, (int, float)) else str(x) for x in v["values"])
            print(f"   {m:45s} median {v['median']:>16g}   runs [{vals}]")


def run(cmd, env):
    print("medians: running:", " ".join(cmd), file=sys.stderr, flush=True)
    rc = subprocess.call(cmd, env=env)
    if rc != 0:
        print(f"medians: command exited {rc}", file=sys.stderr)
    return rc


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    for name in ("ingest", "rss"):
        sp = sub.add_parser(name)
        sp.add_argument("--systems", default="vm,hourwing")
        sp.add_argument("--datasets", required=True)
        sp.add_argument("--runs", type=int, default=3)
        sp.add_argument("--first-run", type=int, default=1)
        sp.add_argument("--results-dir", default=None)
        if name == "ingest":
            sp.add_argument("--concurrency", default="32")
    rp = sub.add_parser("report")
    rp.add_argument("files", nargs="+")
    a = ap.parse_args()

    if a.cmd == "report":
        agg = aggregate(a.files)
        print_table(agg)
        print(json.dumps(agg))
        return

    day = datetime.date.today().isoformat()
    results_dir = a.results_dir or os.environ.get("RESULTS_DIR") or os.path.join(BENCH, "results", day)
    env = dict(os.environ, RESULTS_DIR=results_dir)
    formal = (env.get("HOURWING_BENCH_REQUIRE_SPLIT") or env.get("CDB_BENCH_REQUIRE_SPLIT")) == "1"
    require_split = formal or any(
        env.get(f"{prefix}_{name}")
        for name in ("LOADGEN_HOST", "BENCH_BIND", "LOADGEN_BIN", "LOADGEN_DATASETS")
        for prefix in ("HOURWING", "CDB")
    )
    failed = False
    # Normalize only run requests. Stored system names identify separate evidence groups.
    systems = list(dict.fromkeys("hourwing" if s == "cdb" else s for s in a.systems.split(",") if s))
    datasets = [d for d in a.datasets.split(",") if d]
    files = []
    for ds in datasets:
        dsname = os.path.basename(ds.rstrip("/"))
        concs = a.concurrency.split(",") if a.cmd == "ingest" else [None]
        for conc in concs:
            for i in range(a.first_run, a.first_run + a.runs):
                for sysname in systems:
                    if a.cmd == "ingest":
                        cmd = [os.path.join(BENCH, "ingest.sh"), sysname, ds, conc, str(i)]
                        f = os.path.join(results_dir, f"{sysname}-{dsname}-c{conc}-run{i}.json")
                    else:
                        cmd = [os.path.join(BENCH, "rss-steady.sh"), sysname, ds, str(i)]
                        f = os.path.join(results_dir, f"{sysname}-{dsname}-rss-run{i}.json")
                    if run(cmd, env) == 0 and os.path.isfile(f):
                        files.append(f)
                    else:
                        failed = True
                        print(f"medians: no successful result for {f}; see run diagnostics", file=sys.stderr)
    agg = aggregate(files, formal=formal)
    comparison_complete = not failed
    if require_split:
        topologies = {}
        for group in agg:
            topologies.setdefault(group["dataset"], set()).add(json.dumps(group["loadgen"], sort_keys=True))
        comparison_complete = (comparison_complete and bool(agg)
                               and all(g["valid_runs"] == a.runs and verified_split(g["loadgen"]) for g in agg)
                               and all(len(choices) == 1 for choices in topologies.values()))
    if formal and not comparison_complete:
        for group in agg:
            group["medians"] = {}
    print_table(agg)
    ts = datetime.datetime.now().strftime("%Y%m%dT%H%M%S")
    outp = os.path.join(results_dir, f"medians-{a.cmd}-{ts}.json")
    os.makedirs(results_dir, exist_ok=True)
    with open(outp, "w", encoding="utf-8") as f:
        json.dump({"generated_at": ts, "command": sys.argv, "formal_g2": formal,
                   "comparison_complete": comparison_complete, "groups": agg}, f, indent=2)
    print(f"\nmedians: wrote {outp}")
    if require_split and not comparison_complete:
        print("medians: incomplete or inconsistent split comparison; see run diagnostics", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())

#!/usr/bin/env python3
"""Build and measure the product path on the Linux host running this checkout."""

import argparse
import fcntl
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

from cluster import save, sha256

HERE = Path(__file__).resolve().parent
REPO = HERE.parents[1]
BASELINE = "989b5a0732166206b09779f531cbbaf9c51f9a12"


def build(source, run, target, env, binary, label):
    with (run / f"{label}.build.log").open("xb") as log:
        command = ["cargo", "build", "--release", "--locked", "-p", binary, "--bin", binary]
        subprocess.run(command, cwd=source / "engine", env=env, stdout=log,
                       stderr=subprocess.STDOUT, check=True)
    output = run / label
    shutil.copy2(target / "release" / binary, output)
    return output


def measure(run, binary, sender, label, series, *options):
    command = [
        "systemd-run", "--scope", "--quiet",
        "-p", "CPUQuota=300%", "-p", "MemoryMax=12G", "-p", "RuntimeMaxSec=3600",
        "env", "-u", "MALLOC_CONF", "-u", "_RJEM_MALLOC_CONF",
        sys.executable, "-B", HERE / "r02-baseline.py",
        "--binary", binary, "--loadgen", sender, "--out", run / label,
        "--series", *map(str, series), *options,
    ]
    with (run / f"{label}.log").open("xb") as log:
        subprocess.run(command, stdout=log, stderr=subprocess.STDOUT, check=True)


def run_baseline(args, work):
    commit = subprocess.check_output(
        ["git", "-C", REPO, "rev-parse", "--verify", "--end-of-options", f"{args.commit}^{{commit}}"],
        text=True,
    ).strip()
    runs = work / "runs"
    runs.mkdir(exist_ok=True)
    run = Path(tempfile.mkdtemp(prefix="r02-product-path.", dir=runs))
    print(run, flush=True)
    target = Path(os.environ.get("CARGO_TARGET_DIR", work / "target")).resolve()
    env = {**os.environ, "CARGO_TARGET_DIR": str(target)}
    env.setdefault("CARGO_BUILD_JOBS", "2")

    source = run / "source"
    source.mkdir()
    archive = run / "engine.tar"
    subprocess.run(["git", "-C", REPO, "archive", "--format=tar", "-o", archive, commit, "engine"], check=True)
    subprocess.run(["tar", "-xf", archive, "--no-same-owner", "-C", source], check=True)
    archive.unlink()

    save(run / "run.json", {
        "commit": commit,
        "series": args.series,
        "diagnostic": args.diagnostic,
        "toolchain": subprocess.check_output(["rustc", "--version"], cwd=source / "engine", text=True).strip(),
        "filesystem": subprocess.check_output(["findmnt", "-T", run, "-no", "FSTYPE"], text=True).strip(),
        "cpus": os.cpu_count(),
        "memory": Path("/proc/meminfo").read_text().splitlines()[0],
        "limits": {"cpu_quota": "300%", "memory_max": "12G"},
        "fixture_sha256": {path.name: sha256(path) for path in sorted(HERE.glob("*.py"))},
    })
    stock = build(source, run, target, env, "hourwing", "hourwing-stock")
    profile = [sys.executable, "-B", HERE / "profile-source.py", source]
    if not args.diagnostic:
        profile.append("--sender-only")
    subprocess.run(profile, check=True)
    sender = build(source, run, target, env, "hourwing-loadgen", "hourwing-loadgen")
    measure(run, stock, sender, "stock", args.series)
    if args.diagnostic:
        diagnostic = build(source, run, target, env, "hourwing", "hourwing-diagnostic")
        measure(run, diagnostic, sender, "diagnostic", args.series,
                "--diagnostic", "--dataset-root", run / "stock")

    outputs = [run / "run.json", stock, sender, run / "stock" / "aggregate.json"]
    if args.diagnostic:
        outputs.extend([diagnostic, run / "diagnostic" / "aggregate.json"])
    (run / "SHA256SUMS").write_text("".join(
        f"{sha256(path)}  {path.relative_to(run)}\n" for path in outputs
    ))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work-dir", type=Path, required=True, help="existing build directory shared with the fixed-host slot")
    parser.add_argument("--commit", default=BASELINE, help="product Git revision for both the server and load generator")
    parser.add_argument("--series", type=int, nargs="+", default=[1_000_000, 2_000_000])
    parser.add_argument("--diagnostic", action="store_true", help="also run the profiled server against the stock corpus")
    args = parser.parse_args()
    if sys.platform != "linux":
        parser.error("run inside the fixed Linux host")
    work = args.work_dir.resolve()
    if not work.is_dir():
        parser.error("--work-dir must already exist")
    if any(n <= 0 or n % 50_000 for n in args.series) or len(set(args.series)) != len(args.series):
        parser.error("--series requires distinct positive multiples of 50,000")
    os.umask(0o077)
    with (work / ".g7-build-slot.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            parser.exit(1, "fixed-host G7 slot is occupied\n")
        run_baseline(args, work)


if __name__ == "__main__":
    main()

"""Build a snapshot of this checkout and verify the standalone first-release gates."""
import argparse
from collections import Counter
import datetime
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys

from compatibility import sha256


def save(path, data):
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n")


def seal(engine, out):
    source = out / "source"
    paths = subprocess.check_output([
        "git", "ls-files", "--cached", "--others", "--exclude-standard", "-z", "--",
        "Cargo.toml", "Cargo.lock", "rust-toolchain.toml", "crates",
        "bench/promql/*.py", "bench/promql/*.go", "bench/promql/*.json",
    ], cwd=engine)
    hashes = []
    for name in sorted(set(paths.split(b"\0")) - {b""}):
        path = Path(os.fsdecode(name))
        if not (engine / path).is_file():
            continue  # A tracked file may have a pending working-tree deletion.
        copy = source / path
        copy.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(engine / path, copy)
        hashes.append(f"{sha256(copy)}  {path}\n")
    manifest = out / "source.sha256"
    manifest.write_text("".join(hashes))
    return source, manifest


def verify(args):
    engine = Path(__file__).resolve().parents[2]
    out = args.output.resolve()
    out.mkdir()
    source, manifest = seal(engine, out)
    base = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=engine, text=True).strip()
    # A separate copy survives subsequent Cargo commands that may relink the executable.
    target = (args.target_dir or out / "target").resolve()
    env = {**os.environ, "CARGO_TARGET_DIR": str(target),
           "HOURWING_PROMQL_TEST_EVIDENCE": str(engine.parent / ".hourwing")}
    commands = []

    def run(name, argv):
        argv = list(map(str, argv))
        with (out / f"{name}.log").open("w") as log:
            code = subprocess.run(argv, cwd=source, env=env, stdout=log, stderr=subprocess.STDOUT).returncode
        commands.append({"name": name, "cwd": str(source), "argv": argv, "exit": code})
        save(out / "commands.json", commands)
        print(f"{name} exited {code}", flush=True)
        return code

    cargo = ["--locked", "--offline", "--workspace"]
    if run("build", ["cargo", "build", *cargo]):
        return 1
    binary = out / "hourwing"
    shutil.copy2(target / "debug" / "hourwing", binary)
    candidate_sha = sha256(binary)
    gates = {
        "workspace_tests": run("test", ["cargo", "test", *cargo]) == 0,
        "clippy": run("clippy", ["cargo", "clippy", *cargo, "--all-targets", "--", "-D", "warnings"]) == 0,
    }
    corpus = out / "corpus.jsonl.gz"
    shutil.copyfile(args.corpus, corpus)
    candidate = ["--binary", binary, "--binary-sha256", candidate_sha, "--commit", base,
                 "--source-snapshot", manifest]
    reference = ["--prometheus", args.prometheus.resolve(), "--prometheus-sha256", args.prometheus_sha256]
    scripts = source / "bench" / "promql"
    python = [sys.executable, "-B"]
    gates["comparison_tests"] = run("comparison-tests", [
        *python, "-m", "unittest", "discover", "-s", scripts, "-p", "*_test.py",
    ]) == 0
    gates["real_sender"] = run("sender", [*python, scripts / "sender_acceptance.py", *candidate, *reference,
                                           "--output", out / "sender"]) == 0
    gates["real_sender_start_timestamps"] = run("sender-start", [
        *python, scripts / "sender_start.py", *candidate, *reference, "--output", out / "sender-start",
    ]) == 0
    capture = out / "sender" / "receipt.json"
    gates["captured_wal_and_merge"] = gates["real_sender"] and run("captured", [
        *python, scripts / "sender_recovery.py", *candidate, "--capture-receipt", capture,
        "--capture-sha256", sha256(capture), "--output", out / "captured",
    ]) == 0
    gates["recovery_and_upgrade"] = run("lifecycle", [
        *python, scripts / "native_histogram.py", *candidate, *reference, "--old-binary", args.old_binary.resolve(),
        "--old-binary-sha256", args.old_binary_sha256, "--old-commit", args.old_commit, "--output", out / "lifecycle",
    ]) == 0

    replay = out / "replay.json"
    audit = out / "audit.json"
    inputs = ["--corpus", corpus, "--binary", binary]
    selected_report = out / "commitments.json"
    blocked_report = out / "previously-blocked.json"
    transition_report = out / "changes.json"
    retry_audit = args.retry_blocked_audit or args.previous_audit
    if retry_audit:
        gates["previously_blocked"] = run("previously-blocked", [
            *python, scripts / "replay.py", *inputs, "--retry-blocked-audit",
            retry_audit.resolve(), "--output", blocked_report,
        ]) == 0
    gates["commitment_replay"] = run("commitments", [
        *python, scripts / "replay.py", *inputs, "--commitments-only", "--output", selected_report,
    ]) == 0
    code = run("replay", [*python, scripts / "replay.py", *inputs, "--output", replay])
    # A complete replay returns 1 if any directive differs. The audit checks the
    # full inventory and enforces the commitments on that same run.
    gates["commitments"] = code in (0, 1) and replay.is_file() and run("audit", [
        *python, scripts / "audit_replay.py", *inputs, "--report", replay, "--output", audit,
        "--require-commitments",
    ]) == 0
    full = json.loads(audit.read_bytes()) if audit.is_file() else {}
    if args.previous_audit and full:
        gates["compare_full_audits"] = run("compare-audits", [
            *python, scripts / "replay.py", *inputs, "--compare-audits", args.previous_audit.resolve(),
            audit, "--output", transition_report,
        ]) == 0
        if args.reference_source:
            gates["difference_inventory"] = run("difference-inventory", [
                *python, scripts / "experimental_diff.py", "--before", args.previous_audit.resolve(),
                "--after", audit, "--reference-source", args.reference_source.resolve(),
                "--output-dir", out / "differences",
            ]) == 0
    start_cases = [row for row in full.get("dispositions", []) if row["file"] == "testdata/start_timestamps.test"]
    start_results = Counter(row["status"] for row in start_cases)
    start_checks = sum(row["checks_executed"] for row in start_cases)
    gates["rw2_start_timestamp_replay"] = start_results == {"pass": 40} and start_checks == 237
    groups = full.get("commitments", {})
    tested = {(d["file"], d["line"]) for group in groups.values() for d in group["directives"]}
    tests = re.findall(r"test result: (?:ok|FAILED)\. (\d+) passed; (\d+) failed; (\d+) ignored",
                       (out / "test.log").read_text())
    test_counts = {key: sum(int(test[i]) for test in tests)
                   for i, key in enumerate(("pass", "fail", "ignored"))}
    selected = json.loads(selected_report.read_bytes()) if selected_report.is_file() else {}
    receipts = [manifest, corpus, replay, audit, selected_report, blocked_report, transition_report,
                out / "differences/experimental-diff.json", out / "differences/experimental-diff.md",
                capture, out / "sender-start/receipt.json",
                out / "captured/receipt.json", out / "lifecycle/receipt.json",
                out / "commands.json", *(out / (c["name"] + ".log") for c in commands)]
    summary = {
        "utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "scope": "standalone loopback HTTP", "base_revision": base, "binary_sha256": candidate_sha,
        "prometheus": {"path": str(args.prometheus.resolve()), "sha256": sha256(args.prometheus)},
        "old_hourwing": {"revision": args.old_commit, "path": str(args.old_binary.resolve()),
                         "sha256": sha256(args.old_binary)},
        "toolchain": subprocess.check_output(["rustc", "-Vv"], cwd=source, text=True).strip(),
        "cargo_target_dir": str(target), "artifacts": {str(p.relative_to(out)): sha256(p) for p in receipts if p.is_file()},
        "gates": gates, "workspace_tests": test_counts,
        "commitments_sha256": sha256(scripts / "compatibility_commitments.json"),
        "feature_classification_sha256": sha256(scripts / "compatibility_features.json"),
        "start_timestamp_replay": {"directives": len(start_cases), "counts": dict(start_results),
                                  "checks_executed": start_checks},
        "commitment_groups": {k: g["status"] for k, g in groups.items()}, "commitment_directives": len(tested),
        "commitment_checks_executed": selected.get("checks_executed"),
        "official": {k: full[k] for k in ("reference_revision", "directives", "counts", "by_stability", "by_feature_flag",
                                           "checks_generated", "checks_executed") if k in full},
    }
    save(out / "receipt.json", summary)
    return int(not all(gates.values()))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("prometheus", "old-binary", "corpus", "output"):
        parser.add_argument("--" + name, type=Path, required=True)
    for name in ("prometheus-sha256", "old-binary-sha256", "old-commit"):
        parser.add_argument("--" + name, required=True)
    parser.add_argument("--target-dir", type=Path, help="reuse an existing Cargo target directory")
    parser.add_argument("--previous-audit", type=Path, help="retest the original blocked directives and compare full audits")
    parser.add_argument("--retry-blocked-audit", type=Path,
                        help="retest blocked directives from this older audit while comparing with --previous-audit")
    parser.add_argument("--reference-source", type=Path,
                        help="pinned Prometheus tree for a function-by-function comparison with --previous-audit")
    args = parser.parse_args()
    if args.reference_source and not args.previous_audit:
        parser.error("--reference-source requires --previous-audit")
    sys.exit(verify(args))

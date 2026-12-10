"""Recompute one allocation's three paired RSS rounds from the frozen sampler CSVs."""
import argparse
import json
from pathlib import Path
import statistics
import sys


def read_arm(runner, attempt, job, system, binding, dataset):
    fs = runner.fs
    name = f"{system}-{job.key}"
    directory = attempt / name
    record = fs.read(directory / job.result_file(name))
    problems = runner.medians.run_valid(record, formal=True)
    fs.need(not problems, f"{name}: {problems}")
    fs.need((record["kind"], record["system"], record["dataset"], record["run_id"],
             record["concurrency"]) == (job.kind, system, job.dataset, str(job.number), job.concurrency),
            f"{name}: result does not belong to this arm")
    sender = record["loadgen"]
    pins = binding["binary_sha256"]
    fs.need(fs.read(directory / "run-binding.json")["binary_sha256"] == pins[system]
            and sender["binary_sha256"] == pins["loadgen"]
            and all(sender[k] == binding["hosts"][k] for k in ("client", "database")),
            f"{name}: machines or binaries differ from the allocation")
    input_digests = {key: item["sha256"] for key, item in dataset["files"].items()}
    fs.need(record["dataset_manifest"] == dataset["manifest"] and sender["dataset_sha256"] == input_digests,
            f"{name}: input differs from the dataset receipt")

    csv_files = list((directory / "raw").glob(f"*/{name}/memory.csv"))
    fs.need(len(csv_files) == 1, f"{name}: expected one sampler CSV")
    csv_path = csv_files[0]
    fs.need(record["replay"] == fs.read(csv_path.parent / "replay.json"), f"{name}: replay differs")
    window = runner.g2_acceptance.rss_window(record, csv_path)
    runner.g2_acceptance.check_rss_coverage(window, record["sample_interval_s"] * 1000)
    fs.need(window == record["rss_window"] == fs.read(csv_path.parent / "rss-window.json"),
            f"{name}: CSV and recorded window differ")
    observed = record["series_count"]
    reopened = record["verify"]
    fs.need(reopened["series_count"] == observed and reopened["export_ok"] is True and reopened["export"]["ok"] is True
            and reopened["export"] == fs.read(csv_path.parent / "verify.json"),
            f"{name}: reopen and measured series count do not agree")
    median_kib = window["rss_median_last_half_kib"]
    return {"round": job.number, "observed_series": observed, "window_samples": window["samples"],
            "median_rss_kib": median_kib, "bytes_per_series": median_kib * 1024 / observed,
            "memory_csv_sha256": fs.sha(csv_path)}


def dataset_result(runner, evidence, dataset_name, binding):
    jobs = runner.plan.select("rss", datasets=[dataset_name])
    fs = runner.fs
    path = evidence / "datasets" / f"{dataset_name}.json"
    dataset = fs.read(path)
    by_system = {system: [] for system in runner.plan.SYSTEMS}
    for job in jobs:
        attempt = runner.accepted(evidence, job)
        fs.need(attempt is not None, f"{job.key}: missing completed pair")
        for system, rounds in by_system.items():
            rounds.append(read_arm(runner, attempt, job, system, binding, dataset))
    systems = {}
    for system, rounds in by_system.items():
        median = statistics.median(row["bytes_per_series"] for row in rounds)
        systems[system] = {"rounds": rounds, "median_bytes_per_series": median}
    return {"dataset": dataset_name, "dataset_receipt_sha256": fs.sha(path), "systems": systems}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runner-dir", required=True, type=Path, help="extracted stage1-guest.tar.gz")
    parser.add_argument("evidence", type=Path, help="one extracted archive containing binding.json")
    parser.add_argument("datasets", nargs="+", help="RSS datasets in this allocation")
    args = parser.parse_args()
    root = args.runner_dir.resolve(strict=True)
    evidence = args.evidence.resolve(strict=True)
    sys.path.insert(0, str(root))
    import guest as runner

    binding_file = evidence / "binding.json"
    binding = runner.fs.read(binding_file)
    runner.fs.need(binding["bench_bundle"] == runner.load_bundle(),
                   "archive and frozen runner bundles differ")
    results = [dataset_result(runner, evidence, name, binding) for name in args.datasets]
    print(json.dumps({"generation": binding["generation"], "candidate": binding["candidate_git_rev"],
                      "binding_sha256": runner.fs.sha(binding_file), "datasets": results}, indent=2))


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, KeyError, TypeError, ImportError) as error:
        sys.exit(f"rss-pairs: {error}")

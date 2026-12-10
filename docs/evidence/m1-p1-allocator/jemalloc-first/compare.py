"""Check the independent receipts. All three gates use unrounded decimal values."""

from datetime import datetime
from decimal import Decimal as D
from pathlib import Path
from statistics import median
import hashlib
import json


HERE = Path(__file__).resolve().parent
ARMS = ("jemalloc", "system")
SCALES = [1_000_000, 2_000_000, 4_000_000, 6_000_000, 8_000_000, 10_000_000]
LIMITS = {"memory_max_bytes": 12 * 2**30, "cpu_weight": 50, "io_weight": 50, "affinity_cpus": 4}


def require(ok, message):
    if not ok:
        raise ValueError(message)


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def load(name):
    return json.loads((HERE / name).read_bytes(), parse_float=D)


def metrics(report):
    a = report["part_a_scaling_curve"]
    b = report["part_b_churn_curve"]
    c = report["part_c_pushdown_benchmark"]
    require(report["os"] == "linux" and report["arch"] == "x86_64", "platform mismatch")
    require((report["tablets"], report["worker_threads"]) == (16, 4), "worker or tablet mismatch")
    require([r["active_series"] for r in a] == SCALES, "scale curve mismatch")
    require([r["epoch"] for r in b] == list(range(7)), "incomplete churn curve")
    require(all(r["cumulative_series"] == 10_000_000 + r["epoch"] * 1_000_000 for r in b), "churn rate mismatch")
    require(c["active_series"] == SCALES[-1] and c["total_samples_scanned"] == 60_000_000, "query size mismatch")
    rounds = c["rounds"]
    require([(r["round"], r["iterations"], r["worker_threads"]) for r in rounds] == [(1,25,4),(2,25,4),(3,25,4)], "query rounds mismatch")
    round_p99 = [D(r["p99_ms"]) for r in rounds]
    require(all(v.is_finite() and v > 0 for v in round_p99), "invalid p99")
    q99 = median(round_p99)
    require(q99 == c["median_p99_ms"], "receipt median differs from three raw p99 values")
    sample_max = max([r["os_rss_bytes"] for r in a+b] + [r["os_rss_after_bytes"] for r in rounds])
    peak = report["peak_os_rss_bytes"]
    require(peak >= sample_max > 0, "sampled RSS peak inconsistent")
    ingest = D(a[-1]["ingest_samples_per_sec"])
    require(ingest.is_finite() and ingest > 0, "invalid final ingest")
    cold = report["part_b_cold_return_probe"]
    oracle = c["oracle_verification"]
    post = c["post_churn_verification"]
    require(post and (post["iterations"], post["worker_threads"]) == (25, 4), "missing post-churn query")
    require(oracle["verified_series"] > 0 and oracle["verified_samples"] == 6*oracle["verified_series"]
            and oracle["full_node_groups"] == 64, "reference coverage mismatch")
    require(cold["probed_historical_series"] == 1000, "historical sample count mismatch")
    error = D(oracle["max_relative_error"])
    analytical = D(oracle["full_node_analytical_max_rel_error"])
    require(all(v.is_finite() and v >= 0 for v in (error, analytical)), "invalid oracle error")
    post_p99, cold_p99 = D(post["p99_ms"]), D(cold["p99_us"])
    require(all(v.is_finite() and v > 0 for v in (post_p99, cold_p99)), "invalid supplemental p99")
    return {
        "sampled_peak_rss_bytes": peak, "reported_samples_reproduce_peak": peak == sample_max,
        "last_ingest_samples_per_second": ingest, "query_round_p99_ms": round_p99,
        "median_query_p99_ms": q99, "post_churn_query_p99_ms": post_p99,
        "cold_lookup_p99_us": cold_p99, "historical_series_probed": cold["probed_historical_series"],
        "cold_recovered_with_expected_slot": cold["recovered_exact_series_id"],
        "tablet_evaluator_max_relative_error": error, "full_node_analytical_max_relative_error": analytical,
        "oracle_tablet_series": oracle["verified_series"], "oracle_tablet_samples": oracle["verified_samples"],
        "oracle_full_node_groups": oracle["full_node_groups"], "probe_wall_seconds": report["total_wall_seconds"],
        "correctness_checks_pass": cold["recovered_exact_series_id"] == 1000 and error <= D("1e-12") and analytical <= D("1e-11"),
    }


def gates(j, s):
    rss = D(j["sampled_peak_rss_bytes"]) / D(s["sampled_peak_rss_bytes"])
    ingest = j["last_ingest_samples_per_second"] / s["last_ingest_samples_per_second"]
    query = j["median_query_p99_ms"] / s["median_query_p99_ms"]
    return {
        "rss_reduction_pct": (1-rss)*100, "rss_reduction_at_least_25pct": rss <= D("0.75"),
        "ingest_change_pct": (ingest-1)*100, "ingest_degradation_at_most_5pct": ingest >= D("0.95"),
        "query_p99_change_pct": (query-1)*100, "query_p99_degradation_at_most_5pct": query <= D("1.05"),
    }


def main():
    prep = load("prepare.json")
    runs = {a: load(f"run-{a}.json") for a in ARMS}
    builds = {a: load(f"build-{a}.json") for a in ARMS}
    require(prep["limits"] == LIMITS, "prepare limits differ")
    require(runs["jemalloc"]["args"] == runs["system"]["args"], "probe arguments differ")
    require(builds["jemalloc"]["build_args"] == builds["system"]["build_args"] + ["--features", "tikv-jemallocator"], "unexpected build argument difference")
    require(builds["jemalloc"]["binary_sha256"] != builds["system"]["binary_sha256"], "products are identical")
    require(datetime.fromisoformat(runs["jemalloc"]["finished_utc"]) <= datetime.fromisoformat(runs["system"]["started_utc"]), "measurement order or overlap")
    measured = {}
    for arm in ARMS:
        run, build = runs[arm], builds[arm]
        require(run["arm"] == build["arm"] == arm and run["exit_code"] == 0, "arm or exit code mismatch")
        require(run["limits"] == build["limits"] == LIMITS, "effective resource limits differ")
        require(run["binary_sha256"] == build["binary_sha256"], "product hash mismatch")
        require(run["common_lock_sha256"] == build["common_lock_sha256"] == prep["common_lock_sha256"], "common lock differs")
        require(build["configured_probe_sha256"] == prep["configured_probe_sha256"], "probe source differs")
        require(bool(build["static_jemalloc_symbols"]) == (arm == "jemalloc") and not build["shared_jemalloc_needed"], "allocator symbols differ from expected arm")
        if arm == "system":
            require(build["glibc_malloc_import"], "system malloc import missing")
        name = f"{arm}-10m.raw.json"
        require(digest(HERE / name) == run["receipt_sha256"], "raw receipt hash mismatch")
        measured[arm] = metrics(load(name))
    result = gates(measured["jemalloc"], measured["system"])
    checks = [result[k] for k in ("rss_reduction_at_least_25pct", "ingest_degradation_at_most_5pct", "query_p99_degradation_at_most_5pct")]
    result["all_performance_gates_pass"] = all(checks)
    result["query_p99_margin_percentage_points"] = 5 - result["query_p99_change_pct"]
    j, s = measured["jemalloc"], measured["system"]
    supplemental = {key+"_change_pct": (j[key]/s[key]-1)*100
                    for key in ("post_churn_query_p99_ms", "cold_lookup_p99_us")}
    report = dict(order=list(ARMS), arms=measured, comparison=result,
                  supplemental_latency=supplemental,
                  both_correctness_checks_pass=all(arm["correctness_checks_pass"] for arm in measured.values()))
    (HERE/"comparison.json").write_text(json.dumps(report,indent=2,default=str)+"\n")
    files = ["prepare.json", "build-jemalloc.json", "build-system.json",
             "run-jemalloc.json", "jemalloc-10m.raw.json", "run-system.json", "system-10m.raw.json",
             "comparison.json", "compare.py"]
    if (HERE/"cleanup.json").is_file():
        files.append("cleanup.json")
    (HERE/"SHA256SUMS").write_text("".join(f"{digest(HERE/name)}  {name}\n" for name in files))
    print(json.dumps(report,indent=2,default=str))


if __name__ == "__main__":
    main()

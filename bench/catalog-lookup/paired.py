"""Summarize the recorded 16-key experiment without opening a database."""
import csv
import hashlib
from collections import defaultdict
from pathlib import Path
from statistics import median


def main():
    source = Path(__file__).with_name("observations.csv")
    rows = {}
    with source.open(newline="") as stream:
        for row in csv.DictReader(stream):
            key = (int(row["files"]), row["cohort"], int(row["batch"]), row["method"], int(row["rep"]))
            if key in rows:
                raise ValueError(f"duplicate observation: {key}")
            rows[key] = tuple(int(row[k]) for k in ("fallback", "bytes", "blocks", "opens", "elapsed_ns"))

    print("input_sha256", hashlib.sha256(source.read_bytes()).hexdigest())
    print("files cohort fallback batches span_faster median_delta_ms blocks_saved_vs_scan blocks_saved_vs_four")
    for files in (32, 64):
        for cohort in ("old", "new", "mixed"):
            groups = defaultdict(list)
            for batch in range(18):
                io, ns = {}, {}
                for method in ("scan", "four", "span"):
                    repeats = [rows.pop((files, cohort, batch, method, rep)) for rep in range(3)]
                    costs = {r[:4] for r in repeats}
                    if len(costs) != 1:
                        raise ValueError(f"routing or I/O changed between repeats: {files}/{cohort}/{batch}/{method}")
                    io[method] = costs.pop()
                    ns[method] = median(r[4] for r in repeats)
                for method in ("four", "span"):
                    if io[method][0] and io[method][1:] != io["scan"][1:]:
                        raise ValueError(f"fallback differs from scan: {files}/{cohort}/{batch}/{method}")
                fallback, _, blocks, _ = io["span"]
                groups[fallback].append((ns["span"] - ns["scan"], io["scan"][2] - blocks,
                                         io["four"][2] - blocks))
                if files == 64 and io["span"][1:] != io["four"][1:]:
                    print(f"distinct_io files=64 cohort={cohort} batch={batch}"
                          f" blocks_scan/four/span={io['scan'][2]}/{io['four'][2]}/{blocks}"
                          f" ms_scan/four/span={ns['scan']/1e6:.6f}/{ns['four']/1e6:.6f}/{ns['span']/1e6:.6f}")
            for fallback, group in sorted(groups.items()):
                deltas, vs_scan, vs_four = zip(*group)
                print(files, cohort, fallback, len(group), sum(d < 0 for d in deltas),
                      f"{median(deltas)/1e6:+.3f}", sum(vs_scan), sum(vs_four))
    if rows:
        raise ValueError("unexpected observations")


if __name__ == "__main__":
    main()

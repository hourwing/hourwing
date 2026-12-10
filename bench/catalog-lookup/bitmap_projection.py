"""Replay block selection for the frozen 16-key fixture. No database or timing."""
import argparse
import csv
import struct
from array import array
from functools import lru_cache
from pathlib import Path
from statistics import median


SERIES = 32768
BUCKETS = 16384
MASK = (1 << 64) - 1
# Public XXH3 default secret, first 96 bytes. This fixture only uses the
# 65..96-byte, zero-seed path of xxhash-rust 0.8.19 (engine/Cargo.lock).
SECRET = bytes.fromhex(
    "b8fe6c3923a44bbe7c01812cf721ad1c ded46de9839097db7240a4a4b7b3671f "
    "cb79e64eccc0e578825ad07dccff7221 b8084674f743248ee03590e6813a264c "
    "3c2852bb91c300cb88d0658b1b532ea3 71644897a20df94e3819ef46a9deacd8"
)


@lru_cache(maxsize=512)
def bucket(series_id):
    state = series_id
    words = []
    for _ in range(4):
        state = (state + 0x9E3779B97F4A7C15) & MASK
        z = ((state ^ (state >> 30)) * 0xBF58476D1CE4E5B9) & MASK
        z = ((z ^ (z >> 27)) * 0x94D049BB133111EB) & MASK
        words.append(f"{z ^ (z >> 31):016x}")
    labels = b"__name__\xfftemperature\xffsensor\xff" + "".join(words).encode("ascii") + b"\xff"
    length = len(labels)
    if not 64 < length <= 96:
        raise ValueError("unsupported fixture label width")
    acc = length * 0x9E3779B185EBCA87
    for n, offset in enumerate((0, length - 16, 16, length - 32, 32, length - 48)):
        a, b = struct.unpack_from("<QQ", labels, offset)
        x, y = struct.unpack_from("<QQ", SECRET, n * 16)
        product = (a ^ x) * (b ^ y)
        acc += (product >> 64) ^ (product & MASK)
    acc &= MASK
    acc = ((acc ^ (acc >> 37)) * 0x165667919E3779F9) & MASK
    return (acc ^ (acc >> 32)) % BUCKETS


def key_ids(batch, cohort):
    for i in range(16):
        base = ((batch * 16 + i) * 1009 + 173) % SERIES
        yield base + (SERIES if cohort == "new" or (cohort == "mixed" and i % 2) else 0)


def bits(value):
    return bin(value).count("1")


def replay_history():
    with Path(__file__).with_name("observations.csv").open(newline="") as f:
        observations = list(csv.DictReader(f))
    seen = set()
    projection = {}
    for files in (32, 64):
        buckets = array("Q", [0]) * BUCKETS
        if buckets.itemsize != 8:
            raise ValueError("expected an eight-byte bitmap")
        per_block = SERIES // files
        for series in range(SERIES):
            buckets[bucket(series)] |= 1 << (series // per_block)
        for row in observations:
            if int(row["files"]) != files:
                continue
            batch, cohort, method = int(row["batch"]), row["cohort"], row["method"]
            ident = (files, cohort, batch, method, int(row["rep"]))
            if ident in seen:
                raise ValueError(f"duplicate {ident}")
            seen.add(ident)
            ids = list(key_ids(batch, cohort))
            masks = [buckets[bucket(i)] for i in ids]
            union, overflow_old, overflow_new, exhausted = 0, 0, 0, False
            for i, mask in zip(ids, masks):
                if i < SERIES and not (mask & (1 << (i // per_block))):
                    raise ValueError("lost the block containing an existing key")
                union |= mask
                if bits(mask) > 4:
                    overflow_old += i < SERIES
                    overflow_new += i >= SERIES
                    # A difference of 32 or more between the extreme block IDs.
                    exhausted |= mask.bit_length() - (mask & -mask).bit_length() >= 32
            fallback = {"scan": False, "four": bool(overflow_old + overflow_new),
                        "span": exhausted}[method]
            blocks = files if method == "scan" or fallback else bits(union)
            actual = tuple(int(row[k]) for k in ("overflow_old", "overflow_new", "fallback", "blocks", "opens"))
            if actual != (overflow_old, overflow_new, fallback, blocks, blocks):
                raise ValueError(f"fixture disagrees with recorded route: {ident}")
            if method == "span" and row["rep"] == "0":
                projection[files, cohort, batch] = (blocks, bits(union), exhausted)
    expected = {(f, c, b, m, r) for f in (32, 64) for c in ("old", "new", "mixed")
                for b in range(18) for m in ("scan", "four", "span") for r in range(3)}
    if seen != expected:
        raise ValueError("missing or unexpected observations")
    print(f"matched {len(seen)} historical routes; bitmap payload {BUCKETS * buckets.itemsize} bytes")
    return projection


def check_engine(path, projection):
    methods = ("scan", "span", "bitmap64")
    seen = {}
    with Path(__file__).with_name("observations.csv").open(newline="") as f:
        overflow = {(int(r["files"]), r["cohort"], int(r["batch"])):
                    (int(r["overflow_old"]), int(r["overflow_new"])) for r in csv.DictReader(f)
                    if r["method"] == "scan" and r["rep"] == "0"}
    with path.open(newline="") as f:
        for row in csv.DictReader(f):
            files, cohort, batch = int(row["files"]), row["cohort"], int(row["batch"])
            method, rep = row["method"], int(row["rep"])
            key = files, cohort, batch, method, rep
            if key in seen or method not in methods or rep not in range(3):
                raise ValueError(f"duplicate or unexpected engine measurement: {key}")
            if (int(row["overflow_old"]), int(row["overflow_new"])) != overflow[files, cohort, batch]:
                raise ValueError(f"engine overflow counts differ from fixture: {key}")
            span, bitmap, exhausted = projection[files, cohort, batch]
            blocks = {"scan": files, "span": span, "bitmap64": bitmap}[method]
            route = tuple(int(row[k]) for k in ("blocks", "opens", "fallback"))
            if route != (blocks, blocks, int(method == "span" and exhausted)):
                raise ValueError(f"engine route differs from frozen fixture: {key}: {route}")
            size, elapsed = int(row["bytes"]), int(row["elapsed_ns"])
            if elapsed <= 0 or size < 0 or bool(size) != bool(blocks):
                raise ValueError(f"invalid engine counters: {key}")
            seen[key] = size, elapsed
    expected = {(*key, m, r) for key in projection for m in methods for r in range(3)}
    if seen.keys() != expected:
        raise ValueError("missing engine measurements")
    print("engine: files cohort method bytes_18_batches median_paired_delta_vs_scan_ms")
    for files in (32, 64):
        for cohort in ("old", "new", "mixed"):
            for method in methods:
                deltas, total_bytes = [], 0
                for batch in range(18):
                    group = files, cohort, batch
                    sample = [seen[group + (method, r)] for r in range(3)]
                    scans = [seen[group + ("scan", r)] for r in range(3)]
                    sizes = {size for size, _ in sample}
                    if len(sizes) != 1 or any(s[0] > full[0] for s, full in zip(sample, scans)):
                        raise ValueError(f"inconsistent engine reads: {group}/{method}")
                    if method == "span" and projection[group][2] and sample[0][0] != scans[0][0]:
                        raise ValueError(f"span fallback bytes differ from one scan: {group}")
                    total_bytes += sample[0][0]
                    deltas.append(median(n for _, n in sample) - median(n for _, n in scans))
                print(files, cohort, method, total_bytes, f"{median(deltas)/1e6:+.3f}")
    print(f"matched all {len(seen)} engine routes")


def check_builds(path):
    seen = {}
    with path.open() as stream:
        for line in stream:
            if not line.startswith("build,"):
                continue
            _, layout, method, rep, us, size, blocks, opens, owned, allocated, over, exhausted = line.rstrip().split(",")
            key = int(layout), method, int(rep)
            if key in seen or int(blocks) != int(layout) or int(opens) != int(layout):
                raise ValueError(f"invalid rebuild: {key}")
            if min(int(us), int(size)) <= 0 or int(allocated) < int(owned) or int(owned) < BUCKETS * 8:
                raise ValueError(f"invalid rebuild cost: {key}")
            seen[key] = tuple(map(int, (us, size, owned, over, exhausted)))
    methods = ("span", "bitmap64")
    if seen.keys() != {(f, m, r) for f in (32, 64) for m in methods for r in range(4)}:
        raise ValueError("missing or unexpected rebuilds")
    print("rebuild: files method median_us bytes_read owned_bytes")
    for files in (32, 64):
        costs = {seen[files, m, r][1:4] for m in methods for r in range(4)}
        if len(costs) != 1:
            raise ValueError(f"inconsistent rebuild bytes, owned storage or overflow count for {files}")
        for method in methods:
            builds = [seen[files, method, r] for r in range(4)]
            if any(b[4] != (660 if files == 64 and method == "span" else 0) for b in builds):
                raise ValueError(f"unexpected exhausted bucket count: {files}/{method}")
            print(files, method, median(b[0] for b in builds), builds[0][1], builds[0][2])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--expected-csv", type=Path, help="new file with the 108 per-batch block expectations")
    parser.add_argument("--check-engine", type=Path, help="validate raw output of the Linux --bitmap64 experiment")
    parser.add_argument("--build-log", type=Path, help="validate 16 rebuild records in the engine stderr log")
    args = parser.parse_args()
    projection = replay_history()
    if args.expected_csv:
        with args.expected_csv.open("x", newline="") as f:
            writer = csv.writer(f)
            writer.writerow(("files", "cohort", "batch", "span_blocks", "bitmap_blocks", "span_fallback"))
            for (files, cohort, batch), (span, bitmap, fallback) in sorted(projection.items()):
                writer.writerow((files, cohort, batch, span, bitmap, int(fallback)))
    if args.check_engine:
        check_engine(args.check_engine, projection)
    if args.build_log:
        check_builds(args.build_log)
    print("files cohort fallback_batches improved_batches span_blocks projected_bitmap_blocks")
    for files in (32, 64):
        for cohort in ("old", "new", "mixed"):
            batches = [projection[files, cohort, b] for b in range(18)]
            print(files, cohort, sum(f for _, _, f in batches), sum(s > b for s, b, _ in batches),
                  sum(s for s, _, _ in batches), sum(b for _, b, _ in batches))


if __name__ == "__main__":
    main()

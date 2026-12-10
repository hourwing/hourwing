#!/usr/bin/env bash
# linux-g2.sh: phase 1 gate G2 run plan on a Linux box (DESIGN.md section 11). NOT run on the Mac.
#
# Prerequisites: Rust 1.88 (rust-toolchain.toml), a clean checkout and a dedicated ext4/xfs
# data disk mounted at $HOURWING_BENCH_DIR. Steps 3–6 require a separate Linux load host on the
# private network and pre-staged, identical read-only data sets. See bench/README.md.
#
# Steps write JSON and logs under bench/results/<date>/g2-split/ by default.
#   0. environment record (kernel, fs, mount options, disk model, CPU, memory, toolchain, hashes)
#   1. correctness suite: cargo test (all crates) + SIGKILL loop (30 rounds)
#   2. fsync probe on the data disk (1/2/4 threads) -- the number that decides low-concurrency ingest
#   3. sink ceiling on every dataset
#   4. ingest: datasets s250k-r80, s1m-r40, s250k-r1440 (history depth), concurrency 8/16/32/64,
#      ORDER=shards, 3 interleaved runs each, medians
#   5. paced RSS: 100k/250k/1M series, 120 rounds, 1800 s, 3 runs each
#   6. VM sensitivity (reported separately, VM defaults stay the baseline): GOGC=100,
#      -memory.allowedBytes=2GiB, -maxConcurrentInserts=64, c32, s1m-r40, 3 runs each
# Power-loss tests (LazyFS / dm-log-writes) are a separate campaign (research/durability-test.md
# section 2) and are required before G2 is declared passed.
#
# Usage: bench/linux-g2.sh [step ...]   (default: all steps 0-6)
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
[[ "$(uname -s)" == Linux ]] || die "linux-g2.sh is for Linux hosts"

STEPS=("$@")
[[ ${#STEPS[@]} -gt 0 ]] || STEPS=(0 1 2 3 4 5 6)
DAY="$(date +%Y-%m-%d)"
NEEDS_LOADGEN=0
for step in "${STEPS[@]}"; do
  case $step in
    0|1|2) ;;
    3|4|5|6) NEEDS_LOADGEN=1 ;;
    *) die "unknown step $step" ;;
  esac
done
OUT="${RESULTS_DIR:-$BENCH_ROOT/results/$DAY}"
if (( NEEDS_LOADGEN )); then
  OUT="${RESULTS_DIR:-$OUT/g2-split}"
  export HOURWING_BENCH_REQUIRE_SPLIT=1
  [[ -n $HOURWING_LOADGEN_HOST && -n $HOURWING_BENCH_BIND ]] ||
    die "Linux G2 performance requires HOURWING_LOADGEN_HOST and HOURWING_BENCH_BIND on separate private Linux hosts"
fi
export RESULTS_DIR="$OUT"
mkdir -p "$OUT" "$HOURWING_BENCH_DIR"
if (( NEEDS_LOADGEN )); then
  prepare_loadgen "" "$OUT"
  export ORDER=shards
  INGEST_DATASETS="$(g2 plan ingest)"
  RSS_DATASETS="$(g2 plan rss-steady)"
  for step in "${STEPS[@]}"; do
    case $step in
      3|4) for ds in $INGEST_DATASETS; do g2 manifest "$(dataset_dir "$ds")" ingest; done ;;
      5) for ds in $RSS_DATASETS; do g2 manifest "$(dataset_dir "$ds")" rss-steady; done ;;
    esac
  done
fi

for step in "${STEPS[@]}"; do
  case $step in
    0)
      {
        echo "date: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
        echo "git: $(git -C "$ENGINE_ROOT" rev-parse HEAD) dirty: $(git -C "$ENGINE_ROOT" status --porcelain | wc -l)"
        uname -a
        lscpu | head -20
        free -b
        findmnt -no SOURCE,FSTYPE,OPTIONS --target "$HOURWING_BENCH_DIR"
        lsblk -o NAME,MODEL,SIZE,ROTA,SCHED,MOUNTPOINT
        rustc --version; cargo --version
        "$VM_BIN" -version
      } > "$OUT/linux-env.txt" 2>&1
      ;;
    1)
      (cd "$ENGINE_ROOT" && cargo build --release && cargo test --release -- --test-threads=4 && \
        HOURWING_SIGKILL_ROUNDS=30 cargo test --release -p hourwing --test sigkill sigkill_loop -- --ignored --nocapture) \
        > "$OUT/linux-correctness.log" 2>&1
      ;;
    2)
      mkdir -p "$HOURWING_BENCH_DIR/fsync-probe"
      python3 -I "$BENCH_ROOT/tools/fsync_par.py" "$HOURWING_BENCH_DIR/fsync-probe" > "$OUT/linux-fsync-probe.txt"
      ;;
    3)
      for ds in $INGEST_DATASETS; do "$BENCH_ROOT/sink-ceiling.sh" "$ds" 8 16 32 64; done
      ;;
    4)
      for ds in $INGEST_DATASETS; do
        python3 -B -I "$BENCH_ROOT/medians.py" ingest --systems vm,hourwing --datasets "$ds" --concurrency 8,16,32,64 --runs 3
      done
      ;;
    5)
      DURATION_S=1800 python3 -B -I "$BENCH_ROOT/medians.py" rss --systems vm,hourwing --datasets "${RSS_DATASETS// /,}" --runs 3
      ;;
    6)
      log "VM sensitivity is a separate manual campaign on the verified split topology"
      ;;
  esac
done

# Phase 1 single-node benchmark harness

Compares Hourwing (Hourwing, `SYSTEM=hourwing`) with VictoriaMetrics single-node v1.155.0 (`SYSTEM=vm`) on
one database host, one system at a time, with the same pre-generated load. Local smoke checks
use loopback. Formal Linux G2 comparisons use a separate load generator.

Metrics: ingest throughput (acknowledged samples/s), disk bytes per sample, memory (RSS and
macOS phys_footprint) per active series. Every number is the median of 3 runs.

## Files

| File | Purpose |
|---|---|
| `linux-g2.sh [step ...]` | Linux G2 driver. Performance steps require the split topology below. |
| `split-loadgen.py` | Verifies the private pair and frozen data set, then uses SSH to start the native client and bring back its artifacts. |
| `g2_acceptance.py` | Defines the planned manifests and validates shutdown, paced RSS and sink evidence. |
| `fetch-vm.sh` | Downloads VM v1.155.0 for macOS arm64 and Linux amd64/arm64 into `bench/.cache/` and verifies the tarball and binary SHA-256. Idempotent. |
| `lib.sh` | Shared helpers: start/stop a system with a fresh data dir, readiness, PID tracking (only processes started by the script are ever stopped), RSS/footprint sampler, `du`, VM idle/merge waits. |
| `ingest.sh SYSTEM DATASET CONCURRENCY RUN_ID` | One ingest run (throughput, bytes/sample, data-on-disk verification). |
| `rss-steady.sh SYSTEM DATASET [RUN_ID]` | Memory per active series at the real-time rate. |
| `sink-ceiling.sh DATASET [CONC...]` | Replay into the null sink: the load generator's own ceiling. |
| `medians.py` | Runs N (default 3) interleaved runs per configuration and reports medians; `report` aggregates existing results. |
| `benchutil.py` | Stdlib-only JSON/CSV helper used by the scripts. |
| `results/<date>/*.json` | One JSON per run (committed). Raw logs and CSVs stay in `$HOURWING_BENCH_DIR/runs/`. |

The load generator is the `hourwing-loadgen` crate (`crates/hourwing-loadgen`), subcommands `gen`,
`replay`, `sink`, `verify` (`hourwing-loadgen help`).

New datasets use the `hourwing-loadgen/1` manifest format. Existing `cdb-loadgen/1`
datasets can be replayed in place. The `cdb` argument is accepted by the run scripts and
`medians.py --systems`. New runs use `hourwing` in filenames and result JSON.
`medians.py report` groups existing results by their recorded system and dataset format.
Keep frozen datasets, runs, and reports under their original names.

`HOURWING_BENCH_DIR`, `HOURWING_BIN` and `HOURWING_PORT` take precedence over their
`CDB_*` counterparts when set to nonempty values. `HOURWING_LOADGEN` selects the local
generator and falls back to `LOADGEN`. Point `HOURWING_BENCH_DIR` at an existing scratch
directory to reuse its data sets.

Scratch data lives under `HOURWING_BENCH_DIR` (default `/tmp/hourwing-bench`): `datasets/`, `data/`
(database data dirs, wiped per run), `runs/` (raw logs, memory CSVs, metrics snapshots). The
scripts refuse to start if `HOURWING_BENCH_DIR` exceeds `DISK_BUDGET_KIB` (60 GiB) or if fewer than
20 GiB are free.

## Status of numbers produced here

This Mac is shared and close to its memory limit (swap ~30.7 of 31.7 GB used by other
workloads). Local runs are **plumbing checks only** (gate G1 in `DESIGN.md` section 11), capped at
about 250k series, one system at a time. Phase 1 comparisons use the split Linux gate G2 and
require independent reproduction.

## Hourwing specifics

- `hourwing --data-dir DIR --listen 127.0.0.1:9201` (default flags; no durability knobs exist).
  A 204 means the samples are in an `F_FULLFSYNC`'d WAL prefix (macOS) / `fdatasync` (Linux).
- SIGTERM: stop accepting, abandon unacknowledged requests, checkpoint, close. A checkpoint that
  covers the active WAL segment rotates it before reclaiming it. The ingest harness records
  allocated directory size and child breakdown before stop, after stop and after restart.
- `POST /internal/force_merge` checkpoints and merges every day into one part (used by
  `ingest.sh` like VM's `/internal/force_merge`).
- `/metrics` exposes `hourwing_*` counters (WAL groups, durable LSN, staged rows, disk parts).
  Existing `cdb_*` metric names are aliases.

## Local smoke checks

From `engine/`, run `bash bench/test-host-metrics.sh` for disk, host and process metric fixtures,
or `python3 -I bench/test-split-loadgen.py` to exercise the split harness against two stub roles.
The following local commands use loopback when the split settings are absent.

```bash
cargo build --release -p hourwing-loadgen          # and `cargo build --release` for hourwing
cargo test -p hourwing-loadgen && cargo clippy -p hourwing-loadgen --all-targets
bench/fetch-vm.sh

# Data sets (deterministic for a given --seed and --start-ms; the manifest records both)
target/release/hourwing-loadgen gen --series 100000  --rounds 20 --seed 1 --out /tmp/hourwing-bench/datasets/s100k-r20
target/release/hourwing-loadgen gen --series 250000  --rounds 80 --seed 1 --out /tmp/hourwing-bench/datasets/s250k-r80   # local cap
# Linux only: target/release/hourwing-loadgen gen --series 1000000 --rounds 40 --seed 1 --out .../s1m-r40

# Generator ceiling (must be several times faster than either database)
bench/sink-ceiling.sh s250k-r80 8 32 64

# One ingest run, or 3 interleaved runs per system with medians
bench/ingest.sh vm  s250k-r80 32 1
bench/ingest.sh hourwing s250k-r80 32 1
python3 -I bench/medians.py ingest --systems vm,hourwing --datasets s250k-r80 --concurrency 32 --runs 3

# Steady-state memory (data set needs >= DURATION_S/15 rounds; 40 rounds = 10 min)
python3 -I bench/medians.py rss --systems vm,hourwing --datasets s250k-r80 --runs 3
```

`--start-ms` defaults to "now rounded down to 15 s, minus rounds x 15 s", so a data set ends at
about its generation time. That keeps it inside every system's acceptance window, but the exact
bytes differ between generations; pass `--start-ms` (from an earlier manifest) to regenerate a
byte-identical data set (compare `payloads_sha256`). Old data sets stay valid for VM because the
harness runs it with `-retentionPeriod=100y`; regenerate them if a data set would cross a UTC
day boundary (the manifest has `crosses_utc_day`), since per-day index costs then differ.

## Formal Linux G2

Use two Linux hosts on the same private network. Run the harness, Hourwing, VictoriaMetrics and
the null sink on the database host. Install the existing `hourwing-loadgen` on the load host, along with
Python 3, `ip` and `curl`. The database host also needs OpenSSH and `ip`. Each benchmark listener
binds the explicitly selected database RFC1918 IPv4 address. Configure private firewall rules for
the database and sink ports from the load host's private IPv4 only. Use the load host's trusted
SSH host key in the database user's `known_hosts` and a noninteractive SSH login.

Generate each data set **once** with `hourwing-loadgen gen` using the series and rounds below. Stage
byte-identical copies on both hosts before the run, under the same base name. Make `manifest.json`,
`payloads.bin` and `index.bin` read-only on both hosts (for example, `chmod a-w` on those three
files, or use a read-only mount). The database copy belongs in `$HOURWING_BENCH_DIR/datasets/`, the load
host copy under `$HOURWING_LOADGEN_DATASETS`. Keep the copies unchanged for the campaign.

| Steps | Data set names with series × rounds |
|---|---|
| 3 and 4 | `s250k-r80` (250000 × 80), `s1m-r40` (1000000 × 40), `s250k-r1440` (250000 × 1440) |
| 5 | `s100000-r120`, `s250000-r120`, `s1000000-r120` (100000, 250000 and 1000000 × 120 respectively) |

From `engine/` on the database host, using the actual addresses and paths:

```bash
export HOURWING_BENCH_DIR=/mnt/bench
export HOURWING_BENCH_BIND=10.20.30.11
export HOURWING_LOADGEN_HOST=bench@10.20.30.12
export HOURWING_LOADGEN_BIN=/opt/hourwing/hourwing-loadgen
export HOURWING_LOADGEN_DATASETS=/mnt/loadgen/datasets
# Optional credentials and per-client-command timeout.
# HOURWING_LOADGEN_SSH_KEY=/path/to/key
# HOURWING_LOADGEN_TIMEOUT_S=7200
bench/linux-g2.sh 3 4 5
```

Steps 0, 1 and 2 can run on the database host alone. Step 6 verifies the split topology and
points to the separate manual VM sensitivity campaign. Steps 3–5 require the staged data sets
and a reachable separate load host. The plan checks the actual manifest for the named workload:
the default avalanche shape and labels, seed 1, no churn, batches of 2000, 15 s scrapes and the
exact series, round, request and sample counts. Choose a generation start that keeps each data
set within one UTC day. Both hosts must use byte-identical copies.

With the same settings, `sink-ceiling.sh`, `ingest.sh`, `rss-steady.sh` and `medians.py` can run
individual split smoke configurations. The split settings also accept the legacy `CDB_*`
names as fallbacks. Set `HOURWING_BENCH_REQUIRE_SPLIT=1` to apply the G2 acceptance
checks to individual runs. The G2 driver sets this itself.

The preflight checks the addresses on the two hosts, route source addresses, SSH endpoint
addresses, and distinct Linux boot and machine IDs. It reads the actual SHA-256 of all three
data files on each host and checks the manifest's payload length and digest. The worker checks
the load host and file identities again before the client runs. Hashing can warm the page
cache and happens before the database starts; report the existing replay preload and
nonresident-page fields when interpreting a run.

SSH carries the control command and returns the client's JSON, progress CSV and log after the
workload. Remote writes and verification queries go directly from the load host to the private
listener. The null sink uses the same host roles and private link as the databases. G2 results
default to `bench/results/<date>/g2-split/`; raw database and client logs stay in
`$HOURWING_BENCH_DIR/runs/`. See `loadgen-preflight.log` for preflight errors and the per-client log
for its exit and the location of the diagnostic copy on the load host under `$TMPDIR` (or `/tmp`).
Runs record `loadgen` provenance. `medians.py` groups results by topology and data digest,
excludes failed commands, and fails a split comparison with missing or inconsistent runs.
The median JSON records whether the comparison completed. An incomplete G2 comparison keeps its
run diagnostics and suppresses the medians.

- **Throughput and disk:** Run step 3 before step 4. Both use `ORDER=shards`, the same concurrency
  and client flags, and a full replay. A qualifying sink run completed without errors and used
  the same host pair, client binary, data digests and actual preload mode. Each ingest result
  embeds that evidence and prints the rate difference and ratio. A sink rate at or below the
  database rate gives no demonstrated headroom and fails the comparison. The difference and ratio
  describe the margin observed in the measured run. Disk
  samples require the first shutdown to exit zero without a forced kill. After reopening, the
  measured series count must equal the manifest's `unique_series` and the sample export must pass.
- **RSS:** A G2 run must acknowledge all samples and requests in the planned 1800 s window. The
  database's observed `series_count` must be an integer equal to the manifest's active series
  before the run can report memory per active series.
  The allowed rate and duration boundary is one batch's pacing slot plus one configured sampling
  interval (1–5 s). Native first-send-to-last-ACK duration, native start/finish timestamps and
  paired SSH clock marks bound the sending window on the database clock. Offset uncertainty
  above one sampling interval is rejected. The median uses the conservatively bounded second
  half, excluding SSH setup, client preload and artifact collection. The result records the
  target and achieved rates, duration, acknowledged and expected sample counts, selected RSS
  sample count and largest gap. A gap larger than two sample intervals, including window edges,
  fails the run. The optional post-run observation follows artifact collection and the configured idle period.

## The workload

avalanche v0.7.0 as Prometheus scrapes it and sends it over remote write:

- `T` targets x (400 gauges + 100 counters) x 100 series = 50,000 series per target;
  `--series N` picks `T = N / 50000`.
- Labels (sorted): `__name__=avalanche_{gauge_metric_mmmmm_0_<m>|counter_metric_mmmmm_0_<m>_total}`,
  `cycle_id="0"`, `instance="avalanche-<t>:9001"`, `job="avalanche"`,
  `label_key_kkkkk_<i>="label_val_vvvvv_<i>"` (i = 0..9), `series_id="<s>"`.
- Scrape interval 15 s; target `t` at `start_ms + t*(15000/T) + k*15000`.
- Values: gauges `uniform_int(0..100)` refreshed on even rounds (avalanche value-interval 30 s);
  counters start at `uniform_int(0..100)` and add `uniform_int(0..100)` on even rounds. Derived
  from splitmix64 of (seed, target, metric, series, cycle, k/2), so any request can be generated
  and any series' expected samples recomputed independently.
- Remote-write batching like Prometheus with `max_samples_per_send=2000`: per round, targets then
  metrics then series, one sample per TimeSeries, 2000 series per request, never mixing rounds.
- Optional churn: `--churn-every E [--churn F]` gives the first `round(F*100)` series ids of
  every metric `cycle_id = k / E` (new series every E rounds, counters restart).
- On disk: `payloads.bin` = `[u32 LE len][snappy WriteRequest]` per request, `index.bin`
  (offset, length, samples per request), `manifest.json` (all parameters, counts, sizes, sha256,
  generator git revision).

## The replayer

`hourwing-loadgen replay` sends the requests in data-set order: workers (`--concurrency`, one
keep-alive HTTP/1.1 connection each) take the next index from a shared counter. Bodies are
zero-copy slices of the memory-mapped `payloads.bin`. 5xx, 429 and transport errors are retried
with exponential backoff (30 ms to 5 s, like Prometheus); other 4xx are counted and dropped.

Per-series ordering (`--order series`, the default): request `i` is not sent before request
`i - requests_per_round` (the same series one scrape earlier) has finished. Prometheus gives the
same guarantee by sharding remote write by series hash. Without it (`--order none`) one slow
request lets the other workers run a whole round ahead, so the receiver gets the same *new*
series in two concurrent requests and later samples before earlier ones. In a measured run with
`--order none`, VM reported `vm_new_timeseries_created_total` and `/api/v1/series/count` of
1,000,014 for 1,000,000 distinct label sets; with `--order series` it reported exactly 1,000,000.
The replay result records `order_waits` and `order_wait_total_s` (summed over workers) to show
how much the ordering held senders back.

The replay JSON records the configured worker count in `concurrency` and the
largest number of simultaneous client HTTP attempts in `peak_in_flight_requests`.
The client increments the count immediately before calling HTTP send on a ready
connection, including submissions that fail immediately. It releases the slot when
the response body finishes, the exchange fails, or it times out. Each retry starts
a new attempt after backoff. A run that submits no requests records a peak of zero.

`--rate` paces at request granularity: request `i` is due at `samples before i / rate` seconds
after the start. `--duration` stops after that many seconds.

`hourwing-loadgen verify` exports random series from a running system and compares every timestamp
and value with what the generator produced (the generator can recompute any series).

## What each number means

`ingest.sh` writes `results/<date>/<system>-<dataset>-c<conc>-run<id>.json`; its `summary`:

- `acked_samples_per_s`: samples in 2xx-acknowledged requests divided by the wall time from the
  first send to the last 2xx. Client-observed throughput. VM acknowledges before data is durable
  (no WAL; see DESIGN.md section 1); Hourwing acknowledges after its WAL fsync. Report this
  asymmetry next to the number.
- `bytes_per_sample_after_restart`: `du -sk` of the whole data directory (allocated blocks,
  including indexes, caches and metadata) after replay, idle wait, settle, graceful stop and
  restart, divided by acknowledged samples. `..._before_stop` and `..._after_stop` are recorded
  too. VM additionally: `bytes_per_sample_after_force_merge` after `/internal/force_merge` and
  all merges idle. Report both VM numbers; VM reaches the merged state on its own only after
  background merges, which can take long. `du.*_apparent_bytes` gives the sum of file lengths for
  comparison with allocated blocks. Each regular file entry contributes its full logical size,
  including sparse holes. Symlinks are skipped. An empty directory yields 0 and a failed scan yields null.
- `rss_peak_replay_kib` / `rss_end_settle_kib`: `ps -o rss` maximum during the replay and last
  value of the settle period, plus `..._bytes_per_active_series`. During a max-rate replay this
  includes ingest buffers, so it is not the steady-state memory number; that comes from
  `rss-steady.sh`.
- `phys_footprint_*`: macOS `footprint -p PID` phys_footprint (what Activity Monitor calls
  Memory; counts compressed and swapped dirty memory, excludes clean file-backed pages). RSS on
  macOS includes resident clean mapped file pages, so for mmap-heavy engines the two differ.
  On Linux, or when footprint collection is unavailable or disabled, the CSV footprint columns
  are empty and the corresponding JSON statistics are null. RSS stays in KiB on both platforms.
- `host` records the OS, kernel, CPU model (architecture fallback), logical CPU count and memory
  in bytes. On Linux, the count and `MemTotal` describe the kernel-visible machine or VM. A
  container may have a smaller CPU or memory quota. Linux `host_memory_*` snapshots use
  `MemFree` and `SwapTotal - SwapFree` in MiB. Page size is in bytes. Compressor and wired
  fields are macOS-specific and are null on Linux.
- `verify_ok`: series count after restart equals the data set's unique series
  (`/api/v1/series/count`, VM response format `{"data":[N]}`) and `hourwing-loadgen verify` exported
  `VERIFY_SERIES` random series (`/api/v1/export?match[]={...all labels...}&start=0`) with every
  expected timestamp and bit-identical value. A run that fails this is excluded from medians.
  If the count endpoint is unavailable, `series_count_checked` is false. Formal G2 runs then fail
  verification. Smoke runs can still use the export result alone.
- VM: `vm_metrics_before_stop` has `vm_rows_added_to_storage_total` (must equal acked samples),
  `vm_rows_ignored_total{reason=...}`, `vm_slow_row_inserts_total`, parts and merges.
- `replay.latency_ms` p50/p90/p99/max per request (2xx only), `replay.requests_err` (non-2xx or
  transport errors, all retried), `replay.disk_checks` (see below).

`rss-steady.sh` paces the replay at `active_series / 15` samples/s (one scrape round per
15 s, like Prometheus) for `DURATION_S` (600 s) and samples memory every 5 s. `summary`:

- `rss_bytes_per_active_series`: median RSS over the second half of the paced run divided by
  active series. `phys_footprint_bytes_per_active_series` likewise.
- `rss_after_run_bytes_per_active_series`: RSS after a further `POST_S` (60 s) idle period.
- `achieved_samples_per_s` must match `target_samples_per_s`; `max_pacing_lag_ms` shows if the
  system fell behind the real-time rate.

## Checks a reproducer should do

1. Generator headroom is measured by `sink-ceiling.sh` at the same concurrency, order and
   client settings. Check the printed rate difference and ratio alongside `replay.client_cpu_seconds`
   and the client wall time.
2. Payload reads never throttle the sender: `replay.preload.done` (payloads read into the page
   cache and sha256-verified before the clock starts) and
   `replay.disk_checks.requests_with_nonresident_pages_at_send == 0` (every body's pages are
   checked with `mincore` right before sending). For data sets larger than a quarter of RAM
   preload is off by default. On a preloaded replay the sender touches its first read-ahead
   window before starting the pacing clock. `disk_checks.initial_readahead_pages` records the
   number of pages touched in this step. Older senders started the read-ahead thread alongside
   the workers. During replay, `readahead_fell_behind` counts observations where workers have
   claimed requests beyond the read-ahead cursor. The per-request `mincore` check measures
   residency immediately before the first send attempt.
3. Warm caches are equal: each run starts from an empty data dir, the payload file is preloaded
   for both systems, and runs are interleaved by `medians.py`. Discard nothing silently; check
   the spread of the 3 values printed next to each median.
4. Equal configs: `system_command` in every result. VM runs with defaults except
   `-storageDataPath`, `-httpListenAddr`, `-retentionPeriod=100y` (accept generated timestamps)
   and `-search.maxUniqueTimeseries` (so verification over all series is not rejected; no effect
   on ingest). Same client concurrency, batch size, data set (`manifest_sha256`) for both.
5. Data really on disk: bytes/sample is measured after a graceful stop and restart, and
   verification runs against the restarted process. `first_stop.forced_kill` must be 0.
6. VM accepted everything: `summary.vm_all_rows_added` true and `vm_rows_ignored` 0.
7. Machine quiet: close heavy apps; the result records host CPU/RAM/OS. Throughput that decays
   during the run is visible in `$HOURWING_BENCH_DIR/runs/.../replay-progress.csv` (5 s intervals).
   `acked_samples`, `requests_ok`, and `err_attempts` come from one snapshot. `next_request`
   is the first index in the selected range without a final outcome, or the exclusive end.
   Sharded read-ahead follows the highest request index actually claimed
   so a slow shard can hold the progress cursor while other shards advance.
8. Host not swapping: every result records `host_memory_at_start` (swap in use, compressor
   size, free memory) and the summary copies swap and compressor size. If the host is already
   short of memory, macOS compresses or swaps out the database's pages, and RSS goes down while
   phys_footprint stays the same. RSS numbers from such a run are meaningless; repeat the run
   on a machine with free memory. phys_footprint (which includes compressed pages) is the more
   robust number.

## Known limits

- macOS `ps` RSS counts clean file-backed pages; prefer phys_footprint for anonymous memory.
- `du` counts allocated blocks on APFS; small files round up to 4 KiB.
- The VM force-merge wait reads VM's own log line (`forced merge ... has been successfully
  finished`), then waits for `vm_active_merges` to be 0 for 3 polls.
- `hourwing` wiring (`SYSTEM=hourwing`: `--data-dir`, `--listen 127.0.0.1:9201`, `GET /health`
  200, `/api/v1/write`, `/api/v1/export`, `/api/v1/series/count`, SIGTERM) follows the engine
  spec; for Hourwing the harness uses a fixed settle period instead of an idle signal.
- Payload reads are checked with `mincore`. With preload (the default up to a quarter of
  RAM), the file is read and sha256-verified before the clock starts. The no-preload
  read-ahead path has only been exercised with the file already in the page cache.
- Loopback smoke numbers include contention between the replayer and the database on one host.

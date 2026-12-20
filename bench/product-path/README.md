# Product-path benchmarks

Use a Linux checkout and the existing single build slot. The benchmarks start three `hourwing --tablet-config` processes on loopback with separate data directories. HTTP 204 counts only after the RF=2 write has been acknowledged. The baseline also checks the primary and secondary WAL watermarks for all 32 tablets.

## R-02 size baseline

The launcher requires Python 3.11+, the repository's pinned Rust toolchain (`engine/rust-toolchain.toml`), Git, GNU `tar` and `du`, and systemd scope permissions. Set `BUILD_WORK_DIR` to the build directory that owns `.g7-build-slot.lock`.

```sh
python3 -B bench/product-path/run-fixed-baseline.py \
  --work-dir "$BUILD_WORK_DIR" --diagnostic
```

By default the launcher builds `HEAD` and runs 1 million and 2 million active series. `--commit` selects another Git commit available in the checkout. `--series 100000` exercises the same workflow at a smaller scale. Without `--diagnostic`, only the uninstrumented server is measured. The launcher uses an isolated Git source export, a shared Cargo target when configured, and a 3-vCPU / 12-GiB scope for each benchmark. It prints the fresh run directory, which contains build logs, binary hashes, a run receipt and separate output directories.

The harness issues peer TLS identities with `hourwing cert` and passes `--peer-tls-dir`, so the commit must include peer TLS. The original R-02 results came from `989b5a0`, which used a shared peer key. To measure such a build again, run the launcher from a checkout of `448fe50`, the last revision whose harness passes `--tablet-peer-key-file`.

The launcher applies [the source instrumentation](profile-source.py) only to the export. The load generator records a monotonic elapsed ACK timestamp for each request. Diagnostics also add the pool-lock histogram and enable jemalloc statistics. The patch checks its source anchors before writing files. To run stock mode with your own compatible binaries, use `profile-source.py <source-export> --sender-only`, build `hourwing-loadgen` from that export, then invoke:

```sh
python3 -B bench/product-path/r02-baseline.py \
  --binary "$HOURWING_BINARY" --loadgen "$ACK_LOADGEN" --out "$BASELINE_OUTPUT"
```

For a direct run, reserve the same slot and apply the same systemd limits. `--out` must be a new directory. A diagnostic pass uses its profiled server binary along with `--diagnostic --dataset-root "$BASELINE_OUTPUT"` to replay the same generated inputs.

Each size has one cold prewrite, three 15-second steady windows, and one window that replaces 10% of the series. The steady windows use 64 concurrent requests and batches of 2,000 samples. Throughput counts ACKs inside the 15 seconds, and the output also records ACKs that drain after the deadline. `aggregate.json` contains three-window medians. Each size directory contains the corpus index and hash, per-window client and resource receipts, process logs, and starting and ending RF=2 receipts. Disk bytes include WAL, catalog, Raft state and all sample files present at the measurement point. See the [original R-02 results](../../docs/evidence/2026-12-04-m1-product-path-baseline.md).

## R-22 placement comparison

Use a server built with the pool-lock instrumentation and an ACK-instrumented
load generator from the same fixture checkout. Use the same slot and resource
limits as R-02. Run the direct entry point once with the default placement, once
with `--shared-k 32`, and once with two `--route-key` arguments and
`--shared-k 4`. Point subsequent runs at the first output using
`--dataset-root` to reuse its corpus exactly.

```sh
python3 -B bench/product-path/r02-baseline.py \
  --binary "$PROFILED_SERVER" --loadgen "$ACK_LOADGEN" --out "$PLACEMENT_OUTPUT" \
  --series 2000000 --steady-only --lock-timing --route-key r02-baseline --shared-k 32
```

Two keys divide the same corpus by within-round request-shard parity under one
sender clock, concurrency limit and offered rate. `--steady-only` keeps the
complete cold prewrite followed by three steady windows. `--lock-timing` reads
pool wait and hold buckets at 1–2–5 intervals through 1 s without periodic
allocator output. The 2 million samples in each 15-second window cap the
reported throughput at 133,333 samples/second.

After the run, build the `r22_confirmed_tablets` example in the engine workspace
with `cargo build --release --locked -p hourwing-cluster --example r22_confirmed_tablets`.
Run the resulting binary with the common corpus directory and the arm output
directory. It checks the steady-window HTTP 204 cohort against the committed
WAL advances and reports the request indices used to witness each placement.
The aggregate's `full_run_wal_advanced_tablets` also includes cold prewrite and
any write that advanced a subset of tablets before returning an error.

## R-01 same-primary quota probe

Build the product binary with the quota change included, then run the probe under the same slot and scope:

```sh
flock -w 1200 "$BUILD_WORK_DIR/.g7-build-slot.lock" \
  systemd-run --scope --quiet -p CPUQuota=300% -p MemoryMax=12G \
  python3 -B bench/product-path/observe-isolation.py "$HOURWING_BINARY" "$ISOLATION_OUTPUT"
```

The two RouteKeys share a primary node. The probe compares B's write p99 with and without A sending writes rejected by its active-series quota. `isolation.json` records three paired windows, HTTP status counts, per-request latencies and observed placement. The probe checks A's query result and WAL advances. See the [original R-01 results](../../docs/evidence/2026-12-05-m1-g7-routekey-cardinality.md).

## 30-Minute Soak & Live Retention TTL (`soak_30m.py`)

`soak_30m.py` drives a 3-node RF=2 cluster (32 tablets, `--retention-period 15m`) under continuous 100k-series writes, concurrent PromQL/label queries, `SIGTERM` and `SIGKILL` original-disk restart faults, and exact client-ledger vs retention-window reconciliation. See the [30-minute soak report](../../docs/evidence/2026-12-08-m1-g7-v9-retention-ttl-and-30m-soak.md) for parameters and sealed receipts.

## Storage-side windows (`storage-windows.py`)

Use one idle machine and a fresh directory per trial. This probe starts three local product processes with one worker and a 512 MiB target each. It uses eight tablets, RF=2 and a single scope striped over four tablets. Install `psutil` and run from this directory with a recent fixed start time in whole seconds. Leave room for 120 seconds of input and four seconds per trial before the present time.

```sh
START=$(($(date +%s) - 1800))
python3 -B storage-windows.py "$BINARY" run.json --start "$START" --trials 100 --interval-ms 100
python3 -B storage-windows.py "$BINARY" planner.json --start "$START" --trials 100 --unique-trials 100 --interval-ms 100
python3 -B storage-windows.py "$BINARY" mixed-version.json --start "$START" --trials 5 --prior-readers "$OLDER_BINARY"
```

Keep `START` fixed for all runs. Compare three alternating pairs of the same build profile. For versions without the peer byte counters, apply only the measurement changes to the baseline first. The optional older readers on nodes 2 and 3 must understand the original rate request and decline new window shapes. The probe checks for discarded partials followed by raw reads.

The default fixture has 8,192 input series, 12 points per series and 64 business groups. The production filter selects 6,528 series. Each query uses a one-minute window shifted forward by 59,999 ms. Verify every output label, timestamp and value against the generator. Compare instant and six-step range queries, grouping by a unique ID and an equality filter selecting one ID. The unique-ID control defaults to five requests. Set `--unique-trials` up to `--trials` to measure more. The first request of each phase is verified and reported separately under `warmup`. It is excluded from steady-state latency, CPU and body-byte statistics.

For a [planner comparison](../../docs/design-proposals/distributed-query-execution.md#window-placement-feedback), use the second command on both binaries. Keep the earlier storage-window implementation as the control. Check `changes` for selected plans, actual partial completions, declines and peer body bytes. A first decline can result in ordinary reads for the remaining requests. A repeated query still has to observe new inputs. The `storage_windows_replan_without_reusing_data_or_repeating_declines` integration test changes the data under a fixed selector and advances the evaluation time.

The optional interval schedules two 64-point writes per query interval, first alone and then with one range query per interval. Latency includes any delay after the scheduled arrival. The second node reads back both sets of writes. This measures interference at a fixed offered rate. A saturation test is still needed to estimate maximum throughput. Only the isolated query phases attribute all remote read and verification bytes to the measured queries. See the [execution plan](../../docs/design-proposals/promql-execution.md#p0--aggregate-windows-on-the-owning-primaries) for the counter boundaries.

### Compare compact window replies

Use the same [window workload](#storage-side-windows-storage-windowspy) on a build with feedback and a build with [node-level extrema](../../docs/design-proposals/distributed-query-execution.md#co-located-extrema). Compare the first query separately. The per-ID grouping precedes the one-ID lookup so the latter can use verified dimension statistics. Check `first_raw`, `node_batches`, `node_merges` and completed queries alongside peer body bytes.

```sh
python3 -B storage-windows.py "$AFTER" compatible.json --start "$START" --trials 5 --compat-readers "$BEFORE"
python3 -B storage-windows.py "$BEFORE" wide-before.json --start "$START" --all-ids --series 53300 --trials 10 --unique-trials 10
python3 -B storage-windows.py "$AFTER" wide-after.json --start "$START" --all-ids --series 53300 --trials 10 --unique-trials 10
```

`--compat-readers` exercises a newer coordinator with per-tablet window readers. Use `--prior-readers` for the older rate-only version. The `--all-ids` workload stripes one scope across 32 tablets, includes both environment values and checks one result per input series. It runs only the unique grouping query. Repeat with `--scope-width 4` to check a concentrated placement on the same 32-tablet cluster. Configure the full tenant and product key. The probe requires nonzero committed sequence numbers on both replicas of the expected number of tablets. With ten observations per run use medians and report the maximum as a sample maximum. Increase the sample count before interpreting a tail percentile.

### Check large results on a four-tablet scope

Use the [previous node-window build](../../docs/evidence/2026-12-16-node-windows.md) as the control. Both builds understand the same binary reply. The former control for the feedback planner is one generation earlier. Use the same `START` on both binaries and fresh output files for each run.

```sh
python3 -B storage-windows.py "$BEFORE" four-before.json --start "$START" --all-ids --series 53300 --scope-width 4 --trials 10 --unique-trials 10 --expect-id-plan raw
python3 -B storage-windows.py "$AFTER" four-after.json --start "$START" --all-ids --series 53300 --scope-width 4 --trials 10 --unique-trials 10 --expect-id-plan storage
python3 -B storage-windows.py "$AFTER" overflow.json --start "$START" --all-ids --series 65536 --scope-width 4 --trials 5 --unique-trials 5 --expect-id-plan raw
python3 -B storage-windows.py "$AFTER" mixed-readers.json --start "$START" --all-ids --series 53300 --scope-width 4 --trials 5 --unique-trials 5 --compat-readers "$BEFORE" --expect-id-plan raw
```

The probe verifies each result and checks the path on the first request and in the timed phase. A storage result must complete without declines or raw reads. A raw result must include ordinary peer reads and no completed pushdown. Compare the same 53,300 series at width 32 with `--expect-id-plan storage` on both builds. The overflow and mixed-reader runs check whole-query fallback separately. See [measurements](../../docs/evidence/2026-12-16-paged-extrema.md).

### Replay a fixed slice from a running cluster (`window-history.py`)

Use a permitted, loopback-accessible query gateway and a narrow, finite gauge selector. Choose one exact label match, an ID unique within that slice and a completed interval in Unix seconds. Keep the snapshot and its labels in a private directory outside the checkout. Run with Python 3.11+ and `psutil`, with assertions enabled.

```sh
python3 -B window-history.py --out "$PRIVATE/source.json" capture "$PORT" "$PRIVATE/rows.json" \
  --scope "$SCOPE" --metric "$GAUGE" --match "$LABEL=$VALUE" --by "$GROUPS_CSV" \
  --identity "$ID_LABEL" --end "$END" --seconds 3600
python3 -B window-history.py --out "$PRIVATE/before.json" replay "$BEFORE" "$PRIVATE/rows.json" --trials 100
python3 -B window-history.py --out "$PRIVATE/after.json" replay "$AFTER" "$PRIVATE/rows.json" --trials 100
```

Capture makes two GET exports around three instant queries. It requires identical exports and checks the source's grouped, per-ID and single-ID maxima against the raw samples in the left-open window. Choose a smaller slice if a response exceeds 16 MiB or 16,384 series. Replay has no source port. It starts three storage processes and two gateways with 32 tablets and RF=2, writes through one gateway and verifies the millisecond export through the other. Each measured query and the separate first request must reproduce the reference labels, timestamps and values. Alternate binary order across runs and use new output paths. This reproduces inputs and roles. It does not reproduce the source's compaction history or live write pressure.

To check moving windows on the same data, use a 900-second snapshot and add `--trials 100 --advance-seconds 6` to both replays. The first query covers 300 seconds, then 100 queries advance six seconds each. The ID is fixed, even if a window has no samples for it. Each timestamp gets an independent reference computed from the snapshot. Compare `answers_sha256`, output counts and the number of distinct answers. This advances event time without waiting for wall time or issuing new writes.

For the [500-request tail comparison](../../docs/evidence/2026-12-16-window-tail.md), keep the same 101 reference windows. In a fresh cluster, replay the first window once, then cycle through windows 1–100 five times without resetting the process. Run the three-group query before the per-ID query. Passing `--trials 500` with the same six-second step would change the time range and exhaust the snapshot. Report the nearest-rank p99 of each run, then the median across runs. Record the whole sequence so slow requests and run order remain visible.

### Measure interference on one query gateway

Use the same private gauge snapshot as the [history replay](#replay-a-fixed-slice-from-a-running-cluster-window-historypy). Run each binary separately with the same resource limits. Each invocation starts a fresh cluster and verifies the export before replay.

```sh
python3 -B window-isolation.py "$BEFORE" "$PRIVATE/rows.json" "$PRIVATE/before-1.json" --trials 500
python3 -B window-isolation.py "$AFTER" "$PRIVATE/rows.json" "$PRIVATE/after-1.json" --trials 500
```

Repeat in the opposite build order with `--reverse` on both commands, then repeat the original order. Use new filenames. The flag reverses the three concurrent phases inside a run. The serial phases always measure a warmed point lookup, the two wider queries and a second block of point lookups. Each burst starts four large readers and submits two point lookups after a nominal 2 ms lead. The sustained phase uses four large clients and a point client with no think time. Each runs the same number of calls. Compare client overlap counts, query percentiles, elapsed time for equal work, errors and queued or prioritized requests. See [the paired results](../../docs/evidence/2026-12-16-read-isolation.md).

### Separate gateway queues while sharing storage

Repeat the six runs above with `--separate-lookups` on both versions. This keeps the data and process topology fixed. Once the import is complete the two-thread writer gateway serves only lookups. The four-thread query gateway runs the other requests. Each gateway has its own execution slots and both contact the same three storage processes. No writes overlap the timed phases.

Compare each build to its control **within** a gateway arrangement. The two arrangements have different active gateway capacity. Check the sum of storage `hourwing_storage_lookup_offered_total` and `hourwing_storage_lookup_served_total` across nodes, separately from the gateway priority count. The storage counters cover individual tablet reads. A point query can issue several. The probe reads these counters outside the timed phases and skips any counter a build does not emit (these storage counters were emitted by the reverted experimental build in the linked report). See the [storage comparison](../../docs/evidence/2026-12-16-storage-turns.md).

### Advance point lookups on frozen data

Repeat the [shared-gateway runs](#measure-interference-on-one-query-gateway) with `--moving-lookups` and fresh output paths. The probe advances the evaluation timestamp by 125 ms on every timed point lookup, starting just after the export end. With 500 trials, four phases make 2,000 point calls covering 250 seconds. The duration, identity and wide query stay fixed. The test cluster receives no more writes. Each expected maximum is recomputed from the imported samples remaining in the shifted interval, and every result timestamp is checked. The first identity must retain at least one sample through the final step.

Use this control to distinguish a short request at a new instant from repeated identical storage requests. Inspect gateway holds, direct claims and queue wait counters alongside completed wide work when comparing builds that emit them (the 1 ms slot hold and those counters were reverted; compact extrema result encoding was retained). See the [comparison](../../docs/evidence/2026-12-17-gateway-turns.md).

### Read new samples while the same metric is being written (`window-fresh.py`)

Run on temporary RF=2 clusters with three storage processes and separate write and query gateways. Pick a Unix timestamp at least five minutes in the past. Keep it fixed for both binaries.

```sh
python3 -B window-fresh.py "$BEFORE" fresh-before.json --start "$START" --trials 100
python3 -B window-fresh.py "$AFTER" fresh-after.json --start "$START" --trials 100
```

Each phase starts from the same 8,192-series fixture. One 64-sample batch arrives every 50 ms by default. Event time advances one second per batch. The mixed phase reads the same metric every 100 ms. It waits for the odd event-time tick to be acknowledged and evaluates a five-minute maximum at that tick while the even tick is due. Each of the 64 groups has a different advancing maximum. A stale result, an extra group or a future sample fails the check. Export both phases through the read gateway and check every written timestamp, label and value. Use `--mixed-first` to reverse the phase order on both binaries.

The first evaluation counts toward the deadline. `queries` measures completion from the scheduled time, `http` starts at dispatch and `ack_delay` measures how late the required write acknowledgement was. `missed` counts queries that finished after the next evaluation was due. These are probe deadlines. This fixed-rate experiment cannot establish sustainable throughput. See the [paired results](../../docs/evidence/2026-12-16-node-windows.md).

## Query latency (`query-latency.py`)

`query-latency.py` measures PromQL latency at a fixed rate on a loopback 3-process RF=2 cluster with 32 tablets. It runs on Linux and macOS and needs only Python 3 and the `hourwing` and `hourwing-loadgen` release binaries.

```sh
python3 bench/product-path/query-latency.py ingest \
  --binary "$HOURWING_BINARY" --loadgen "$LOADGEN" --work "$WORK_DIR" --series 1000000
python3 bench/product-path/query-latency.py measure \
  --binary "$HOURWING_BINARY" --loadgen "$LOADGEN" --work "$WORK_DIR" --label run-1 --qps 40
```

`ingest` generates an avalanche corpus (40 rounds by default), writes it through node 1 and waits until staging is checkpointed and compaction is idle. It records `ingest.json` with throughput, write latency, peak RSS and CPU seconds (user plus system) per node, and index metrics. Above 2 million series per node, pass `--max-active-series` to raise the default scope's quota. `--dataset` reuses an earlier corpus, so two binaries can ingest the same input.

`measure` restarts the same data directories with the given binary and runs `hourwing-loadgen query`. The load is open-loop: seven dashboard queries run round-robin at `--qps`, with latency measured from each scheduled send time. Each query's first answer is canonicalized and hashed. The label index lives in memory, so running `measure` with two binaries on one work directory compares them on byte-identical parts, and equal hashes show equal answers. Builds with OpenRaft 0.10 rewrite the Raft state in a format that earlier builds refuse, so when comparing across that change, give each binary its own copy of the work directory. `query-<label>.json` records per-query percentiles, HTTP statuses, answer hashes, startup time, peak RSS, CPU seconds and index metrics. See the [label index report](../../docs/evidence/2026-12-11-m1-label-index-query-latency.md) for results at 1M and 3M series.

The first start in a work directory creates its peer TLS identities in `tls/` with the binary's `hourwing cert`. Later starts reuse them.

```sh
python3 bench/product-path/query-latency.py restart \
  --binary "$HOURWING_BINARY" --work "$WORK_DIR" --rounds 5 --label run-1
```

`restart` measures readiness on existing data. Each round restarts the three nodes and polls `/-/ready` on every node every 20 ms. Once all of them answer 200, it writes 256 new series through node 1 in a loop for `--probe-s` seconds (default 3), and keeps going until the first HTTP 204 for at most 30 seconds. `restart-<label>.json` records, per round, the Raft term, the time to ready and to the first 204, the count of each HTTP status and the first error messages. A write that fails after ready means `/-/ready` let traffic in too early. See the [peer TLS and readiness report](../../docs/evidence/2026-12-11-m1-peer-mtls-and-readiness.md).

## Mixed scale probe

Run each case separately on a quiet development host. Each creates an independent temporary cluster, issues local certificates and removes its own data on exit.

```bash
python3 -B bench/product-path/mixed-scale.py "$HOURWING_BINARY" --nodes 3 --waves 4 --qps 1
python3 -B bench/product-path/mixed-scale.py "$HOURWING_BINARY" --nodes 6 --waves 4 --qps 1
python3 -B bench/product-path/mixed-scale.py "$HOURWING_BINARY" --nodes 6 --batch 10000 --period 4 --waves 6 --range-panel
```

Defaults are 200,000 series under one exact counter in a named scope striped across all 64 tablets, two seed waves, then six waves with a 15-second period, 2,000 samples per request and two queries/s. The generator pre-encodes the labels in memory. Use this to reproduce a wide selection on one host. Do not use it as a 100M-series generator.

The logical timestamps advance by 15 seconds even when `--period` compresses wall time. Requests are evenly paced within the period. The last batch has only one batch interval to finish before the deadline. Larger batches reduce the number of RF=2 commits and give that batch more time. Report both the batch size and any missed deadlines. Queries rotate among a single series, five-minute rates grouped by instance and namespace, and optionally a rolling sum of rates over up to six steps. Every read targets the preceding fully acknowledged wave. Latencies include queueing from the scheduled time.

The JSON records per-wave backlog, write latency, query errors and latency by shape, primary imbalance and post-load checkpoint time. A non-204 write aborts immediately. Incorrect results, failed reads, reads taking a full period, a late wave, maintenance failure, incomplete replica counts, more than 10% primary series imbalance or failure to checkpoint both copies within 60 seconds produce a nonzero exit. A pass covers only the requested duration and fixed layout. See [results and limits](../../docs/evidence/2026-12-12-mixed-scale.md).

## Hot and historical memory probe

Run `python3 -B memory-tiers.py /path/to/hourwing --out tiers.json` for a three-process RF=2 comparison. The default load writes the same 200,000 series every five seconds, with 90% current samples and 10% timestamps three hours older. Each cycle also schedules nine current dashboard queries and one historical query. All requests count, including client queueing. There are no client retries.

Each entry in `--targets 512 256:4 256:0` starts a fresh cluster. The first number sets the process target in MiB and the optional second number caps the label cache in MiB. Zero forces scans. The probe validates each query, audits raw histories through a third ingress and checks both replicas of every tablet before and after reopening the same disks. After restart it records any additional wait for dual coverage. The receipt records the high-water RSS of each original server process separately. See the [measured results and limits](../../docs/evidence/2026-12-12-memory-tiers.md).

Use `--rotate-archive --targets 256:4` to give each historical batch fresh IDs while the active set stays fixed. The historical panel checks one ID from the preceding wave, and both export passes audit every individual point. This accelerates directory growth. It does not simulate waiting for a full retention window.

## Fixed hot set and changing history

For the frozen `v0.1` single-host 10M ascending ladder and the three churn benchmarks (`B1a`/`B1b`, `B2`, `B3`) against VictoriaMetrics `v1.158.0-cluster`, use `churn-bench.py` with the Rust `hourwing` and `hourwing-loadgen` release binaries (see [the frozen specification](../../docs/design-proposals/high-cardinality.md#frozen-single-host-churn-benchmarks-2026-12-17)). From the repository root, run offline checks with `python3 -B -m unittest discover -s bench/product-path -p test_churn_bench.py`.

```sh
python3 -B bench/product-path/churn-bench.py w1 \
  --binary engine/target/release/hourwing --loadgen engine/target/release/hourwing-loadgen \
  --verify-all --verify-restart --jemalloc-stats --out w1a.json
python3 -B bench/product-path/churn-bench.py b1b2 \
  --engine hourwing --mode same-day --scale 1 --cold-b2 \
  --binary engine/target/release/hourwing --loadgen engine/target/release/hourwing-loadgen \
  --corpus-dir .cache/b1a-1x --out hw-b1a-1x.json
python3 -B bench/product-path/churn-bench.py b1b2 \
  --engine hourwing --mode same-day --scale 10 --cold-b2 --anchor-from .cache/b1a-1x \
  --binary engine/target/release/hourwing --loadgen engine/target/release/hourwing-loadgen \
  --corpus-dir .cache/b1a-10x --out hw-b1a-10x.json
python3 -B bench/product-path/churn-bench.py compare \
  --hw1 hw-b1a-1x.json --hw10 hw-b1a-10x.json
python3 -B bench/product-path/churn-bench.py b3 \
  --engine vm --targets 3 --vm-bin .cache/vm-v1.158.0 \
  --loadgen engine/target/release/hourwing-loadgen --corpus-dir .cache/b3-5k --out vm-b3-5k.json
```

Pass `--anchor-from <1x-corpus>` when generating a `10x` corpus so `1x` and `10x` share the exact `active_tip_ms` and canonical digests. Note that `vmselect-prod` is started with `-search.latencyOffset=1ms` and `VmCluster.settle()` waits until `sum(vm_rows_added_to_storage_total)` reaches `2 × written_samples` before calling `POST /internal/force_flush`. The default `hourwing` release build compiles `tikv-jemallocator` with `config.stats: false`; enable its `stats` feature only when collecting allocation counters via `--jemalloc-stats`.

Use a fresh corpus directory when switching from the original harness. Reuse requires matching metadata, manifest, payload checksum and request index. B3 stores both write receipts for each period, checks the observed RF=2 storage counts and defaults to 1,000 sampled series per stream. A late measured period or drain timeout returns a nonzero exit code.

Rebuild the load generator before running B2. The harness uses `query --check-results exact` for Hourwing and `--check-results vm` for VictoriaMetrics. Both check every measured response. VM Q3 alone permits relative numeric drift up to 1e-12 with identical labels and timestamps. The comparison lists these differences separately and reports cross-engine Q3 differences. Earlier receipts lack this coverage and fail strict comparison. See the [offline evidence review](../../docs/evidence/2026-12-18-w1-churn-baseline.md#2026-12-20-portal-evidence-review) for their limits.

### Reading the published measurements

The [report](../../docs/evidence/2026-12-18-w1-churn-baseline.md) and [compact JSON](../../docs/evidence/2026-12-18-w1-churn-baseline.json) separate the three workloads. The examples above run individual cases. To check the figures on the portal:

- `w1a_verified` contains the 10M rung, the two point counts and the query digests. Divide the final `sum_rss_bytes` by 2³⁰ for steady GiB. Sum the three `peak_rss_fresh_bytes` values separately. The process peaks can occur at different times.
- `rebaseline_8d8dd6b8.compare` contains the paired same-day (`b1a`) and multi-day (`b1b`) results. For each engine, take the median of the three `*_rss_growth.steady` ratios and multiply by 100. Each ratio uses one matched pair. A successful `compare` exit checks both scales and all supplied engines, including fixed and moving queries. Performance thresholds require separate review.
- `b3["48"]` contains the highest tested rate. Each engine cleared three runs of eight 15-second periods at 80,000 new series/s. For that case use `--targets 48` and a separate corpus directory. Hourwing synced both WALs before acknowledgement. VictoriaMetrics could acknowledge before disk sync.

### Sustained churn with fixed and rotating IDs

Run the following `churn.py` command twice on an idle host using a different output name and
add `--reuse-cold-ids` on the second run. Both runs write the same number of
samples on the same schedule. Only the first introduces 10,000 historical
identities per period. A round lasts five seconds of wall time. Historical
timestamps advance three hours each round.

```sh
python3 -B bench/product-path/churn.py "$HOURWING_BINARY" \
  --series 90000 --cold-per-period 10000 --batch 10000 --rounds 144 \
  --period 5 --node-target-mib 256 --out fresh.json
```

In a **separate** run add `--dashboard-qps 2` and choose a fresh output path.
After two warmup periods, four reader threads rotate among a hot series, a
five-minute counter rate summed over the hot set, and the first cold series
at its oldest timestamp. Each request uses the preceding acknowledged wave
or an older one. Results include queueing from the scheduled tick. Missing
reads, a non-200 response or a wrong value, timestamp or label set fail the
run. The default workload has no extra queries. The four raw-history checks,
memory guards and write deadlines apply in either mode.

## Online scale probe

Run the product on one idle host with enough free space for two copies and temporary backfill parts. The probe bootstraps three processes with 64 tablets, starts a tenant at shared width 32, then adds exactly one new process per step. It keeps all original processes and their disks, issues certificates from the same CA, and publishes `join_peers` to the live configuration. Use `--work DIR` to retain the disposable test cluster, including test keys. Keep that directory private.

```bash
python3 -B bench/product-path/online-scale.py "$HOURWING_BINARY" \
  --series 200000 --batch 20000 --period 15 --waves 3 --qps 2 --out online-15s.json
python3 -B bench/product-path/online-scale.py "$HOURWING_BINARY" \
  --series 200000 --batch 20000 --period 5 --waves 5 --qps 2 --out online-5s.json
```

Each run writes the same IDs at every stage. Two warm-up waves precede the timed phases. `--waves` counts steady rounds at each size. During each join, rounds continue until the catalog reports completion and all nodes are ready. Timing includes waiting from the scheduled start of each request. Queries rotate between one series, rates by instance and the rolling sum of rates. Checks use the most recent fully acknowledged wave.

The default logical sample interval is 15 seconds, preserving the original accelerated workload. Use `--period 5 --sample-step 5` for five seconds on both clocks. Add `--fail-on-late` to return a nonzero exit code after saving the receipt if any write wave missed its deadline. Between stages the probe also reads each storage process over mTLS and requires exactly one primary and one secondary on different nodes per tablet. Both must match the assigned epoch and have identical durable and committed sequence numbers.

`during_joins` pools the individual request latencies from the three transitions. Each stage includes `write_ms` and `read_ms` in scheduling order and one `lag_ms` per wave. For repeated runs combine the samples before calculating a percentile. Short stages with fewer than 100 observations report their maximum as P99.

The client does not retry. A rejected batch, wrong query result, missing history or incomplete convergence aborts the run. The last node exports raw series in 20 groups. The probe compares every ID, timestamp and value with the acknowledged waves. Inspect `within_deadlines`, each stage's `late_waves`, `max_lag_ms`, placement and telemetry separately. An on-time average rate can hide a delayed scrape. See the [original measurements](../../docs/evidence/2026-12-12-online-scale.md) and the [five-second latency comparison](../../docs/evidence/2026-12-12-online-scale-latency.md).

## Memory pressure and recovery checks

Run one workload at a time with a current release binary. The short checks below use new local clusters and temporary directories.

```sh
python3 -B bench/product-path/query-budget.py engine/target/release/hourwing
python3 -B bench/product-path/offline-restore.py engine/target/release/hourwing --nodes 4 --series 20000
```

The first check intentionally exceeds a small query budget, verifies the typed error and tests continued reading and writing after the last buffer drops. The second checks a live backup refusal, offline restore, continued writes and a second restart. Both compare raw history and 64 replica pairs.

- [Churn and expiry](churn.md) records the active set, distinct IDs, resident memory, paged rows and two restarts. A memory miss remains a failed run even when every point matches.
- [Short-outage audit](return-prefix.md) checks whether a returning replica copies a previously committed prefix again.

## Restart and capacity checks

Build a release binary from the repository root and run one experiment at a time.
Each command creates a fresh loopback cluster with temporary data and certificates.

```sh
(cd engine && cargo build --release --locked -p hourwing --bin hourwing)
binary=engine/target/release/hourwing
python3 -B bench/product-path/rebalance.py "$binary" --nodes 3 --restarts 3 --down 10
python3 -B bench/product-path/rebalance.py "$binary" --nodes 6 --restarts 6
python3 -B bench/product-path/managed-scale.py "$binary" --series 200000
python3 -B bench/product-path/capacity.py "$binary" --series 200000 --out capacity.json
```

- `rebalance.py` restarts one storage process at a time on its own disk. It checks
  primary and secondary count spread, all 64 pairs' epochs and committed watermarks,
  and every sample after each step. Writes occur between steps. Use the failover
  probe below to measure availability during the shutdown itself.
- `managed-scale.py` runs `hourwing start`, joins 4, 5 and 6 in order, and sends a
  fresh 1,000 IDs plus the same ten batches of counters every five seconds. It reads
  a dashboard twice per second through the gateway and exports all samples before
  and after a full restart. Latencies include client schedule delay. The fixed-series
  write percentile excludes the rotating batch, which still counts towards the deadline.
  A read-only watermark recheck allows for concurrent internal monitoring writes.
  Add `--out joins.json` to capture per-request timings and each stage's replica checks.
  `ack_lag_ms` measures the latest HTTP acknowledgment including rotating IDs.
  `lag_ms` also includes the coordinating thread collecting the results and logging progress.
- `capacity.py` holds the queried metric at 200,000 series and increases the number
  of other metrics. Each additional metric also has 200,000 series. Two warmup waves
  precede the timed workload. Use `--warmup-rate` in samples/s to pace only this
  initial load on smaller hosts. Every ID is updated in each wave. The client holds one
  metric's label templates and at most `--writers` outstanding writes. Use
  `passed` and `failure_reasons` for acceptance. A late wave fails the run
  even when both audits finish and `completed` is true. The process exits
  nonzero after recording this result. A write error, failed ledger check
  or resource guard can stop a run earlier. Per-batch timings include the
  queue before a worker starts, client encoding and HTTP through the ACK.
  Per-node lifetime peaks need not occur simultaneously. See
  [churn](churn.md) for the fixed-active-set memory checks.
  Run `python3 -B bench/product-path/capacity_deadlines.py capacity.json`
  offline to identify the last ACK in each wave. Batch numbers start at
  zero and requests can finish out of order. A negative `ack_slack_ms`
  means the ACK itself missed the deadline. The wave also includes client
  result collection. The analyzer preserves the original pass or fail verdict.
  At two million series and 20,000 samples per request, the final batch
  has 50 ms from its scheduled dispatch to the end of the period.
  To check a capacity ladder, pass multiple receipts in increasing load order.
  For example, use `python3 -B bench/product-path/capacity_deadlines.py 1m.json 1.2m.json 1.4m.json`.
  The analyzer checks for a common binary, schedule and resource limits,
  validates both audits and recomputes write percentiles from every batch.
  `measured_through_series` stops at the last tested load before the first
  failure. A faster run at a higher load cannot erase a missed deadline.
  This describes the supplied observations. Untested loads have no verdict.

For the next steps, set `--series` to 1000000, 3000000, 5000000 and 10000000,
using a separate output file each time. Stop increasing the load if memory pressure
rises. The sampled safety defaults are 6,144 MiB aggregate storage RSS, 512 MiB
additional swap and 12,288 MiB free disk. macOS also stops on elevated system memory
pressure. These are test guards. The node's `--node-target-mib` sets a cache and
admission target, with no hard RSS guarantee. The pressure checks require Linux
procfs or the macOS `sysctl` and `ps` utilities.

## Large backfill regression (`backfill-probe.py`)

Run `python3 -B bench/product-path/backfill-probe.py "$HOURWING_BINARY"` on a machine with room for three local processes and 52,000 series. The probe uses an isolated temporary cluster, writes 26 batches at the same timestamp, stops the secondary, waits for the replacement to report full coverage, restarts the original secondary, then stops the primary and checks all 52,000 series through the promoted replica. Ten disjoint queries keep each label selection under 16 MiB. Use `--label-bytes 1855` and `--label-bytes 1856` to exercise the two sides of the 96 MiB reply boundary.

The probe reports HTTP 503 responses during promotion in `promotion_read_retries` and retries them for up to 60 seconds across all ten queries. A successful response with a wrong count fails immediately. Use the failover probe below to measure availability.

## Failover probe (`failover-probe.py`)

The local writer ledger records each HTTP 204. After the node returns the probe checks those exact worker IDs, sequence numbers, timestamps and values through `/api/v1/export`. It also checks the node identities and both durable and committed positions over mTLS for all 32 tablets. A missing acknowledgement or divergent pair fails the command. The summary separately counts any visible points without a 204. Look at `writes` for availability, since this diagnostic also supports intentional crashes.

```bash
python3 bench/product-path/failover-probe.py "$HOURWING_BINARY" "$WORK_DIR" leader 20 stop --planned-gate
python3 bench/product-path/failover-probe.py "$HOURWING_BINARY" "$OTHER_EMPTY_DIR" leader 12 kill --return-prefix --retry-uncertain
```

`--planned-gate` requires an acknowledged write while the process is absent,
a clean exit and restart, less than 500 ms between the start of the first
refused request and the end of the last one, and both roles balanced after
recovery. In a crash run, `--retry-uncertain` first checks the original ACKs
against the raw export between two matching replica snapshots. A failed HTTP
request may already be visible. Those requests are retried first, through the
returning node, and must leave all replica watermarks unchanged. The probe then
retries missing requests through that node. A surviving ingress handles a
second replay of all unsuccessful requests. Both passes check exact labels,
timestamps and values. The second pass must leave the replica cut unchanged.
Retries never contribute to the original success count.

The probe fails if a writer exits unexpectedly or loses a request outcome.
Each complete half-second interval appears in the timeline. An interval with
zero starts can contain in-flight writes. It counts toward `empty_buckets_s`
and contributes to neither the success nor the failure count. The ledger
checks exported points through the public path and separately checks the
roles, epochs and watermarks reported by both local replicas.

Run the offline failure cases with
`python3 -B -m unittest discover -s bench/product-path -p test_failover_probe.py`.

`failover-probe.py` measures write availability while one node stops and restarts. It creates a fresh loopback 3-process RF=2 cluster with 32 tablets in an empty or absent `WORK_DIR` and runs six writers, one single-sample write every 20 ms each, against a node that stays up. After 10 seconds it stops the Raft leader (`leader`) or another node (`follower`), with `SIGTERM` (`stop`, the default, a planned shutdown) or `SIGKILL` (`kill`, a crash), keeps it down for the given number of seconds, restarts it on its data and keeps writing until 45 seconds after the restart. `timeline.json` records the exit, restart and readiness times, the HTTP status counts, the first and last failed write, every distinct error with its first and last time and count, in seconds after the signal, the restarted node's repair counters (whether it kept its data and how many rows it copied), plus acknowledged and attempted writes per half second. See the [leader change report](../../docs/evidence/2026-12-11-m1-leader-change-availability.md) and the [interim replica report](../../docs/evidence/2026-12-12-m1-interim-wal-replicas.md).

## Rolling-upgrade gate (`rolling-upgrade.py`)

```bash
python3 -B bench/product-path/rolling-upgrade.py "$PREVIOUS_BINARY" "$HOURWING_BINARY" "$WORK_DIR" --down 10
```

`rolling-upgrade.py` replaces every process of a fresh loopback 3-process cluster with 32 tablets, one at a time, while six writers each send one sample every 20 ms to the processes that are up. The cluster starts on `FROM`. Followers go first and the control-plane leader last. Each step takes the process out of the writers' rotation, waits `--drain` seconds (default 1), sends `SIGTERM`, keeps it down for `--down` seconds (default 1) and starts `TO` on the same data. The step ends when every tablet has a leased primary and a caught-up secondary, the returning process holds replicas and both roles are within one tablet across processes. With `--balance final`, for a `FROM` that cannot rebalance, the balance is checked only at the end. Pass the same binary twice for a rolling restart.

`WORK_DIR/rolling-upgrade.json` records, separately for each step's departure and return, the refused writes grouped into bursts, the longest time without an acknowledgement, the slowest write and the errors, plus the leader, term, cluster version, each process's build and the [return-prefix audit](return-prefix.md). The command fails when a refusal burst exceeds `--max-burst` (default one second, the planned-restart bound), a process does not exit cleanly, a step does not end within `--timeout`, the audit finds copied history, the final placement is uneven, or an acknowledged write or a replica pair does not match. `release.yml` runs it with 1 s and 10 s outages from the newest earlier release before it publishes anything, and CI runs the 10 s case from the newest release on every change. `WORK_DIR` holds generated credentials. See the [rolling upgrade report](../../docs/evidence/2026-12-13-rolling-upgrade.md).

## Single-host failure gate (`failure-gate.py`)

```bash
python3 -B bench/product-path/failure-gate.py "$HOURWING_BINARY" "$WORK_DIR" --fault power-host --cycles 8
```

`failure-gate.py` runs the failure half of `M1-G7` on one Linux host. It needs passwordless `sudo` for `modprobe`, `losetup`, `blockdev`, `dmsetup`, `mkfs.ext4`, `mount`, `umount`, `chown`, `mkdir`, `rmdir` and `iptables`, the `dm-flakey` and `dm-delay` modules, cgroup v2 and the `iptables` `cgroup` match. Each of the three processes keeps its data on its own ext4 file system on a device-mapper device over a loop device in `WORK_DIR`. Six writers send requests of `--batch` samples (default 10) while the probe repeats one fault `--cycles` times (default 5):

- `power-host` switches every disk to `dm-flakey` tables that fail all writes and flushes, kills every process, remounts the file systems after `--down` seconds (default 0) and starts the processes on their data;
- `power-node` does the same to the disk of one process, alternating between the control-plane leader and a follower;
- `partition` drops the peer traffic between processes for `--down` seconds (default 15), rotating through isolating the leader, cutting one leader link and isolating a follower;
- `slow-disk` delays every write and flush on one disk by `--delay-ms` (default 50) for `--down` seconds (default 20) and requires the process to count slow syncs.

After each fault the probe waits until every tablet has a leased primary and a caught-up secondary and checks every acknowledged request against its ledger through `/api/v1/export`; samples a check has seen must not disappear. `WORK_DIR/failure-gate.json` records for every cycle the victims or partition pattern, the leader and term, the timing of each step, refused writes, bursts, errors and acknowledgement latency before, during and after the fault, repair or sync counters and the ledger result. The command fails when an acknowledged sample is missing or wrong, a seen sample disappears, the cluster does not recover within `--timeout`, a slowed disk counts no slow sync, the final placement is uneven, the replica check fails or a process does not stop cleanly. It removes the mounts, devices, cgroups and firewall rules it created. `WORK_DIR` must be empty or absent and holds generated credentials. See the [single-host failure gate report](../../docs/evidence/2026-12-13-single-host-failure-gate.md).

## Single-node mode (`single-node.py`)

```bash
python3 -B bench/product-path/single-node.py "$HOURWING_BINARY" "$WORK_DIR" --compare
```

`single-node.py` runs `hourwing start --single-node` with 8 tablets under `--writers` threads (default 6). Each sends requests of `--batch` new samples (default 10) every `--interval-ms` (default 20; 0 is a closed loop). After `--seconds` of steady writes (default 30) it sends `SIGKILL` `--kills` times (default 3) at random moments and restarts the process at once, then stops it with `SIGTERM` and restarts it. For each restart it records the exit time, the times to `/-/ready` and to the next acknowledged write, and the refused writes from the signal to that write. Finally it checks every acknowledged sample through `/api/v1/export`. With `--compare`, the steady phase also runs against `hourwing start` with the same tablet count: three storage processes with two replicas and a gateway on the same host. On Linux the steady phase records CPU seconds and peak RSS of each process tree. `WORK_DIR/single-node.json` holds the receipts. The command fails when an acknowledged sample is missing, a `SIGTERM` does not exit cleanly, a restart acknowledges no write within `--timeout`, or the status does not report one replica. `WORK_DIR` must be empty or absent and holds generated credentials. See the [single-node mode report](../../docs/evidence/2026-12-13-single-node-mode.md).

## OTLP compatibility probe (`otlp-compat.py`)

```bash
python3 -B bench/product-path/otlp-compat.py "$HOURWING_BINARY" "$PROMETHEUS_BINARY" "$WORK_DIR" \
    [--collector "$OTELCOL_BINARY" --collector-seconds 30]
```

`otlp-compat.py` starts `hourwing start --single-node` and a Prometheus (3.17 or later) with `--web.enable-otlp-receiver`, `--web.enable-remote-write-receiver` and `--enable-feature=exemplar-storage`, and sends both the same OTLP/JSON requests, once uncompressed and once with gzip: gauges and sums, units and suffixes, colliding and invalid attribute names, `job`, `instance` and `target_info`, explicit and exponential histograms (a scale above 8 included), a summary, a point without a recorded value, exemplars with trace context and filtered attributes, and delta temporality, alone and next to a valid metric. A Remote Write 1.0 request with an exemplar covers the remote write path. For each case it compares the series, their values at the case's timestamp and the exemplars of the two servers, and it checks Hourwing's metadata against the types and units Prometheus' translator assigns, since Prometheus serves metadata only for scraped targets. `WORK_DIR/otlp-compat.json` holds both servers' answers and Hourwing's partial-success messages. The command fails when a case that Prometheus accepts produces different series, samples or exemplars, when Hourwing refuses it, or when the metadata differs.

With `--collector`, an OpenTelemetry Collector (0.167 or later) then runs for `--collector-seconds` with two pipelines that export through `otlp_http`, protobuf with gzip, to both servers: its `host_metrics` receiver, and its `prometheus` receiver scraping Prometheus' own `/metrics`, which adds counters, classic histograms and summaries. The probe compares every sample of the `job="hostmetrics"` and `job="prometheus-self"` series between the two servers, and fails on any difference, on an export error to Hourwing, or when either job has no series in Hourwing. On macOS the `host_metrics` receiver does not start inside a sandbox. See the [OTLP and exemplars report](../../docs/evidence/2026-12-13-otlp-and-exemplars.md).

## Certificate revocation probe (`revocation-probe.py`)

```bash
python3 -B bench/product-path/revocation-probe.py "$HOURWING_BINARY" "$WORK_DIR"
```

`revocation-probe.py` starts three storage processes with 32 tablets and a gateway on loopback, and six writers that each post one sample every 20 ms through the gateway and the two storage processes that keep their certificates. It first revokes the gateway's certificate with `hourwing cert --revoke gateway` while the gateway runs, records when each storage process applied the new `crl.pem` (`hourwing_peer_crl_revoked`), when the gateway's writes stopped succeeding and whether any write through a storage process failed, then restarts the gateway with a replacement identity. It then revokes a follower that no writer uses: the other processes close their connections with it, its tablets fail over, and once every tablet has a leased primary and a secondary elsewhere, the probe stops it, issues its replacement and restarts it on the same data until every replica is caught up and the placement is even again. Afterwards every acknowledged sample is exported and both copies of every tablet must agree. `WORK_DIR/revocation-probe.json` holds the per-phase write summaries per entry point, the application times and the revocation counters. The command fails when a process does not apply a list within `--apply-timeout` seconds (default 10) or closes no connection of the revoked peer, the revoked gateway still writes after it was refused, a write through a storage process fails while the gateway is revoked, a replacement does not serve, or the acknowledgement, placement or replica check fails. See the [certificate revocation report](../../docs/evidence/2026-12-13-certificate-revocation.md).

## Disk bytes per sample (`disk-bytes.py`)

```bash
python3 -B bench/product-path/disk-bytes.py "$HOURWING_BINARY" "$VM_BIN_DIR" "$WORK_DIR" \
    --node-exporter "$NODE_EXPORTER" [--target HOST:PORT ...] [--duration 14400]
```

`disk-bytes.py` compares the disk space Hourwing and VictoriaMetrics use for the same real scrape data. It starts three Hourwing storage processes with 32 tablets and RF=2, and a VictoriaMetrics cluster of three `vmstorage` nodes behind `vminsert -replicationFactor=2` and `vmselect` (`VM_BIN_DIR` holds `vmstorage-prod`, `vminsert-prod`, `vmselect-prod` and `vmagent-prod`). One `vmagent` scrapes node_exporter, the `/metrics` of every process in the test, itself and each `--target` every 15 s and remote-writes every sample to both systems, without staleness markers. Every minute it records the space allocated to each system's files by category. After `--duration` seconds it drains `vmagent`, checks that both systems hold the same series and the same number of samples, lets each finish its background work and measures again, then measures VictoriaMetrics once more after a forced merge. `WORK_DIR/disk-bytes.json` holds the timeline, the counts, bytes per sample in total, per copy and per category, and per-series catalog ratios (splitting Hourwing's `catalog` into `MANIFEST`, dedicated `metadata_pack`, and series-definition `data_packs`). Pass `--fixed-series N --scrapes K` (and optionally `--pace-seconds S`) to drive deterministic realistic multi-label fixed series directly to both clusters without `vmagent`. Run it on Linux with a raised open-file limit (`ulimit -n`). See the [disk bytes report](../../docs/evidence/2026-12-13-product-path-disk-bytes.md).

`churn-alerts.py` (with unit tests in `test_churn_alerts.py`) verifies `W3` distributed alerting execution across five subcommands: `bytes` (`W3(a)` cross-node peer body byte reduction and exact ledger parity across multi-label `rate`/`increase`, classic `histogram_quantile`, `count`, and `max_over_time`), `mixed` (`W3(b)` saturated mixed-load write throughput protection against write-only controls at equal completed query work), `freshness` (`W3(d)` continuous churn alerting with advancing `[5m]` evaluation windows, independent `AlertLedger` parity, ACK-to-visible freshness, and deadline hit rate across Hourwing pushdown, Hourwing ordinary reads, and VictoriaMetrics `v1.158.0-cluster`), `compat` (forward and reverse mixed-version rolling compatibility), and `isolation` (`W3(e)` per-tenant fair queuing, HTTP `429` flood isolation, and active client TCP disconnect cancellation). See the [W3 churn alerts report](../../docs/evidence/2026-12-20-w3-churn-alerts.md).

`churn-governance.py` (with unit tests in `test_churn_governance.py`) verifies `W8` user-visible churn governance across two subcommands: `truth` (independent client-side `GovernanceLedger` verification of `/api/v1/status/cardinality` Top-N active/new series by tenant, product, metric, and label, changing-label churn attribution with zero static-label misattribution, tenant-scoped isolation under `/r/<route_key>/api/v1/status/cardinality`, and per-product HTTP `429` contributor explanations) and `overhead` (three alternating ON vs OFF pairs on the same release binary under both steady-state and 20% churn workloads, verifying `<= 3%` median write throughput overhead). See the [W8 churn governance report](../../docs/evidence/2026-12-20-w8-churn-governance.md).

`tenant-isolation.py` (with unit tests in `test_tenant_isolation.py`) verifies `W5` multi-tenant, same-tenant cross-product (`--same-tenant`), and storage weighted-scheduler isolation across four subcommands: `tenfold` (G7-7 single-host 10× write interference across three balanced Latin-square triplets with exact sum and RF=2 WAL watermark checks), `wide-scan` (three alternating pairs of concurrent 10,000-series range scans in an isolated worker process against quiet alerting `rate()` queries and writes on shared or separate gateways), `reserved` (12-worker wide-scan saturation verifying reserved storage lanes for control/heartbeat, RF=2 replication, and WAL writes), and `aa` (baseline A/A noise floor). See the [W5 tenant isolation report](../../docs/evidence/2026-12-20-w5-tenant-isolation.md).

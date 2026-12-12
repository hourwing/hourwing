# Five-second scrape latency during online expansion

**2026-12-12 · Local development evidence · M1-G8 remains open**

The [original expansion run](2026-12-12-online-scale.md) missed two write deadlines. This comparison uses the same pre-optimization executable for the baseline. [Machine-readable receipts](2026-12-12-online-scale-latency-receipts.json) include binary hashes, request latencies in scheduled order, wave lag, per-node placement and maintenance counters.

## What changed

- A fully covered former primary can retain its checkpoint and WAL when the enrollment cut, kept prefix, committed sequence and durable sequence all agree. The catalog still publishes the role change durably, merges retry receipts and allocator high-water marks, and pins the WAL at the original checkpoint. A gap, uncommitted tail or inconsistent staging metadata takes the existing reconstruction path.
- Nodes enroll from the slot range in the committed assignment. A retiring copy stays fenced until safe removal. Eligible removals share a manifest publication with secondary enrollments. The planner groups revocations for a short interval during a healthy join and wakes as soon as the batch is ready. Every tablet still requires an installed, covered successor and the old holder's revocation.
- Concurrent coverage reports can share a Raft proposal during expansion. Each caller waits for the same result. While a writer syncs the next control-plane image, readers can use the last published image. Writers remain serialized and the new image becomes visible only after durable sync.
- Small maintenance queues yield during expansion. [The deferral limits](../configuration.md#online-storage-expansion) bound how long the scheduler can postpone a checkpoint attempt. This trades temporary WAL and staging space for less contention with foreground writes. WAL sync, RF=2, the retry budget and client deadlines stay unchanged.

## Method

Each run started three new processes and added nodes 4, 5 and 6 in order, retaining the original processes and their disks. The same 200,000 active counters went through 64 tablets, with shared width 32 and three voters. Two warm-up waves preceded five steady waves at each size. Transitions continued until the join completed. Each wave scheduled ten batches of 20,000 samples 500 ms apart, offering 40,000 samples/s. The last batch had 500 ms left until the next wave. Two queries per second rotated among a single series, five-minute rates by instance and a range sum of rates.

Latency starts at the scheduled time and includes queueing. The load generator never retries a request. An overrun is a wave whose last write response missed its five-second deadline. HTTP failures, wrong answers or missing samples abort the probe. Each completed run checks every original ID, timestamp and value using the raw export from node 6, including the seeds. The two initial baseline runs checked placement and coverage through the catalog. The enhanced probe additionally checked the local fences of both storage members over mTLS after each stage in all subsequent runs.

The original accelerated workload uses 15-second increments in sample timestamps and a five-second wall-clock period. A second comparison uses five seconds for both. The runs used a single Apple silicon machine with 48 GiB RAM, two server threads per process, real disk sync and loopback mTLS. Builds used the same optimized Cargo test profile. Compilations and test suites ran separately from the load measurements.

## During the additions

Each row pools the scheduled samples from all three transitions for that variant and interval. Latency and lag are in milliseconds. The request count is per operation type. Verified points include steady and warm-up waves.

| Sample interval (s) | Build | Runs | Requests each | Write P50 | Write P99 | Read P50 | Read P99 | Late waves | Max lag | Verified points |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 15 | before | 2 | 160 | 133.77 | 2058.75 | 97.52 | 2058.39 | 2/16 | 616.34 | 12000000 |
| 15 | after | 2 | 120 | 99.35 | 378.92 | 87.73 | 469.46 | 0/12 | 0 | 11200000 |
| 5 | before | 1 | 90 | 118.71 | 1727.42 | 97.32 | 1493.25 | 2/9 | 743.83 | 6200000 |
| 5 | after | 1 | 60 | 97.21 | 450.99 | 87.78 | 840.97 | 0/6 | 0 | 5600000 |

| Sample interval (s) | Build | Joining | Join time per run (s) | Write P99 | Read P99 | Late waves |
|---:|---|---|---|---:|---:|---:|
| 15 | before | 3 → 4 | 10.11 / 9.26 | 1392.69 | 1523.4 | 0/5 |
| 15 | before | 4 → 5 | 10.071 / 11.219 | 2558.42 | 2531.41 | 1/6 |
| 15 | before | 5 → 6 | 9.977 / 11.123 | 1941.92 | 1694.54 | 1/5 |
| 15 | after | 3 → 4 | 5.905 / 6.381 | 277.07 | 309.85 | 0/4 |
| 15 | after | 4 → 5 | 7.099 / 7.07 | 378.92 | 717.06 | 0/4 |
| 15 | after | 5 → 6 | 7.752 / 7.323 | 667.69 | 469.46 | 0/4 |
| 5 | before | 3 → 4 | 10.021 | 1505.57 | 1278.86 | 0/3 |
| 5 | before | 4 → 5 | 10.912 | 1727.42 | 1482.2 | 1/3 |
| 5 | before | 5 → 6 | 11.273 | 1610.37 | 1493.25 | 1/3 |
| 5 | after | 3 → 4 | 6.345 | 450.99 | 840.97 | 0/2 |
| 5 | after | 4 → 5 | 6.529 | 372.71 | 174.6 | 0/2 |
| 5 | after | 5 → 6 | 7.091 | 278.36 | 205.53 | 0/2 |

## Steady phases

These pool the five waves at each of the four cluster sizes, outside the join phases.

| Sample interval (s) | Build | Write P99 (ms) | Read P99 (ms) | Late waves |
|---:|---|---:|---:|---:|
| 15 | before | 196.71 | 129.3 | 0/40 |
| 15 | after | 204.39 | 125.48 | 0/40 |
| 5 | before | 215.63 | 132.99 | 0/20 |
| 5 | after | 196.88 | 123.2 | 0/20 |

With five seconds on both clocks, expansion write P99 fell from 1,727.42 to 450.99 ms and read P99 from 1,493.25 to 840.97 ms. Two baseline waves ran late, the worst by 743.83 ms. All six waves during the optimized joins finished on time. Those three joins took 19.965 seconds in total, down from 32.206 seconds.

Across the three optimized runs, all 780 timed writes and 780 timed dashboard queries succeeded, with 18 of 18 transition waves and 60 of 60 steady waves on time. The new nodes took 100,586 of 200,000 existing active series. All 16.8 million acknowledged samples matched the raw export. The probe verified all 64 replica pairs at each of 21 stage boundaries.

There is a cost to postponing checkpoints. With both clocks at five seconds, the largest single-node staging count observed at a stage boundary grew from 98,631 rows to 170,370. After the final 25-second steady phase the optimized maximum was 25,961. Measurements between stages can miss intermediate peaks. In the original accelerated mix, steady write P99 rose from 196.71 to 204.39 ms. The improvement was concentrated in the joins.

## Interpretation and reproduction

The engine workspace passed `./tools/check.sh`, including formatting, Clippy with warnings denied, and 604 tests with no failures or ignored cases. The benchmark receipts identify the measured binaries. After measurement, the Rust changes were limited to formatting, an equivalent match guard, and the failed-write regression.

The probe calculates nearest-rank P99 from individual observations. Below 100 observations this is the maximum. Faster joins include fewer waves because the probe runs to the first wave boundary after convergence. These are small samples from a shared host. The comparison measures an offered load, leaving maximum throughput, multi-host scaling and the 100-million-series target unverified.

Use the [online probe](../../bench/product-path/README.md#online-scale-probe) on an idle host. Build each revision in the same profile. Run each command on fresh disks for each binary, giving each result its own filename. The default exits successfully after recording a late wave. Add `--fail-on-late` for a deadline gate.

```sh
python3 -B bench/product-path/online-scale.py "$HOURWING_BINARY" \
  --series 200000 --batch 20000 --waves 5 --period 5 --qps 2 --sample-step 15 \
  --out "$OUTPUT_15"
python3 -B bench/product-path/online-scale.py "$HOURWING_BINARY" \
  --series 200000 --batch 20000 --waves 5 --period 5 --qps 2 --sample-step 5 \
  --out "$OUTPUT_5"
```

The regression suite checks clean WAL replay and divergent tails using crash images, rejection of stale revocations, quorum errors shared by batched coverage calls, and visibility of the previous durable control-plane state during publication. Process tests compare the two members' local sequence numbers, replay a pre-expansion batch unchanged through a new ingress and reopen all original disks. A separate failure test kills the joining secondary before handoff. A wave touching the missing replica returns HTTP 503. After restart, the identical wave succeeds and both local watermarks and the complete history are checked.

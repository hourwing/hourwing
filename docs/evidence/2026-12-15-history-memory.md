# Activity accounting and cold history on a single node

A fixed number of series per write round did not hold the active population constant in the [previous comparison](2026-12-15-label-pages.md). Every fresh ID with a recent timestamp remained active in the two-hour admission window. This experiment separates active churn from cold backfill, repeats both with the same two builds and adds a fixed-ID control.

## Single-node A/B comparison

Each cell is the median of three fresh processes. The baseline already paged sealed label generations. The final build adds [activity blocks, earlier paging on a single node and adaptive page pressure checks](../design-proposals/high-cardinality.md#separating-activity-from-history). Both use the same local WAL sync, two tablets, one thread, two tenants and a 512 MiB memory target. RSS covers the service process alone. The first sample follows the last write in a checkpoint. The second follows six exact queries and a two-second pause. Neither measures peak RSS. The [raw samples](2026-12-15-history-memory.json) identify the baseline as `before`, the final version as `cadence` and the intermediate build with fixed trim checks as `after`.

| Workload at round 768 | Business IDs retained | Business IDs active | RSS immediately after writes, before → after | RSS after queries and a pause, before → after |
| --- | ---: | ---: | ---: | ---: |
| Reused IDs | 4,096 | 2,048 | 40.52 → 55.30 MiB | 39.28 → 41.12 MiB |
| Fresh IDs three hours in the past | 1,574,912 | 2,048 | 196.16 → 124.39 MiB | 92.08 → 57.84 MiB |
| Fresh IDs inside the active window | 1,574,912 | 1,574,912 | 297.64 → 142.42 MiB | 197.14 → 102.27 MiB |

The immediate reading fell by 36.6% during cold backfill and 52.1% during recent churn. After the pause the corresponding reductions were 37.2% and 48.1%. The fixed control regressed. The direction held over the last four checkpoints, though the size of the effect changed.

| Median of the last four checkpoints per run, then across three runs | Just after writes, before → after | After queries and a pause, before → after |
| --- | ---: | ---: |
| Reused IDs | 49.06 → 51.91 MiB | 42.52 → 51.78 MiB |
| Cold backfill | 175.78 → 114.17 MiB | 101.14 → 74.55 MiB |
| Recent churn | 246.87 → 151.90 MiB | 168.66 → 97.68 MiB |

Fixed IDs required no identity scratch writes and no mapped scratch bytes were observed at their checkpoints. The new buffer gauge recorded only 0.12 MiB for activity in that workload. These observations do not explain the fluctuation in whole-process RSS. The next comparison needs continuous sampling across flushes and compaction, including allocator retention.

| Same workloads | Client points/s, before → after | HTTP write p99, before → after | Cumulative logical identity scratch writes, before → after |
| --- | ---: | ---: | ---: |
| Reused IDs | 85,329 → 93,284 | 32.96 → 22.45 ms | 0 → 0 MiB |
| Cold backfill | 70,000 → 77,231 | 38.25 → 26.21 ms | 564.55 → 653.50 MiB |
| Recent churn | 74,991 → 78,359 | 26.88 → 24.82 ms | 548.17 → 526.09 MiB |

Cold backfill incurred 15.8% more logical identity file writes. These counters measure bytes in newly installed files. Physical device traffic was not measured. At the final cold checkpoint, measured identity buffers fell from 11.28 to 4.45 MiB and packed time bounds on the heap fell from 12.75 to 2.99 MiB. Activity buffers took 0.12 MiB for cold backfill and 3.67 MiB for recent churn on the final build. The buffer gauge excludes tree nodes and allocator overhead.

## What changed at 3.15 million business series

The backfill test ran for 1,536 rounds in three new processes for each schedule. The last six observations span 1,837,056 to 3,147,776 business IDs with 2,048 still active. Both builds have the same activity blocks and earlier single-node paging. Only the [pressure check interval](../../engine/crates/hourwing-cluster/src/product.rs) differs. This is a separate comparison from the short runs above.

| Metric | Fixed 80 ms | Adaptive 10–80 ms |
| --- | ---: | ---: |
| RSS just after writing, last six checkpoints | 181.05 MiB | 130.55 MiB |
| RSS after queries and a pause, last six checkpoints | 72.15 MiB | 68.82 MiB |
| Highest sampled RSS just after writing per run | 202.92 MiB | 152.52 MiB |
| Final client points/s | 76,577 | 74,811 |
| Final HTTP write p99 | 26.46 ms | 26.95 ms |
| Logical length of retired mappings | 51.56 GiB | 237.86 GiB |
| Logical identity scratch writes | 1,685.75 MiB | 1,688.42 MiB |

For each of the first two rows, take the median of the last six observations in each run, then the median of the three runs. The other rows use one value per process and report the median. The more frequent checks reduced the first reading by 27.9%. The client rate was 2.3% lower. The three write p99 values were 25.29, 26.46 and 26.57 ms with fixed checks and 26.27, 52.73 and 26.95 ms with adaptive checks. The outlier occurred in the slowest run. Its cause is unresolved. The retirement counter covers full mappings including untouched ranges and can count the same file repeatedly. It cannot measure physical reads, writes or freed RAM.

| Adaptive schedule, median across three runs | Round 768 | Round 1,536 |
| --- | ---: | ---: |
| Retained business IDs | 1,574,912 | 3,147,776 |
| Mapped scratch files | 308.57 MiB | 621.31 MiB |
| Tracked activity buffers | 0.12 MiB | 0.12 MiB |
| Heap for packed time bounds | 2.96 MiB | 2.98 MiB |
| Label index heap | 2.12 MiB | 2.13 MiB |
| Identity heap buffers | 3.84 MiB | 6.37 MiB |
| Sampled RSS just after writing | 112.97 MiB | 137.91 MiB |
| Sampled RSS after queries and a pause | 66.80 MiB | 64.48 MiB |

The mapping grew with the durable history. Several heap components stayed close to their earlier sizes. Process memory just after writing still rose between these two checkpoints. That cost can disappear in an idle-only sample. No bound on total process RSS follows from these results.

## Two index experiments we dropped

Both experiments started with activity blocks and earlier paging at a fixed 80 ms check interval. One used smaller on-file fingerprint buckets when the in-memory filter had less than one byte per row. The other used part of the smaller tail allowance for Bloom filters. Both preserved the full equality check.

| Cold workload, median of the last four readings per run across three runs | Immediately after writes | After queries and a pause | Final HTTP write p99 |
| --- | ---: | ---: | ---: |
| Baseline | 175.78 MiB | 101.14 MiB | 38.25 ms |
| Activity blocks and earlier paging, fixed interval | 122.60 MiB | 65.03 MiB | 25.48 ms |
| Smaller buckets | 116.28 MiB | 76.98 MiB | 26.23 ms |
| Larger filters | 118.41 MiB | 75.12 MiB | 28.19 ms |

Compared with the fixed-interval activity version, both alternatives reduced the immediate reading slightly and increased the later reading and request p99. The larger filters also raised resident filter costs. The retained design keeps the previous bucket layout and filter limits. A single additional recent-churn pilot for smaller buckets is recorded separately.

## Correctness and reproduction

The [probe](../../bench/product-path/history-memory.py) uses two tenants with identical labels and different values. Each writes 1,024 recurring IDs and 1,024 other IDs per round with eight IDs per pod. Recurring samples are recent. The other samples use fixed IDs three hours earlier, fresh IDs three hours earlier, or fresh IDs at the same recent time. A short run has 1,536 acknowledged requests, 3,145,728 samples and 48 exact pod checks. There were no failed requests or timeouts in the completed runs. Checkpoints included 18 internal series in addition to the business counts. There were no observed cache demotions, identity paging errors or admission pauses. At most 18 durable staging rows remained at a short-run checkpoint.

The first fixed control stopped on an incorrect expected ID in the client. The verifier now derives IDs from the requested pod. The first restart client omitted two metrics from its collection list. Both clients were corrected and rerun. No incomplete attempt contributes to a median.

A separate two-tenant restart audit checked every timestamp and value in 131,104 business series using the final build. It verified 131,104 points live and after restart, then 131,168 after late writes and reactivation and after a second restart. All eight exports and 64 instant queries matched. Including internal series, the four active counts were 50, 50, 82 and 82. The [activity tests](../../engine/crates/hourwing-cluster/src/runtime/product/cardinality.rs) compare 96 rounds of exact expiry, scope totals and tablet handoffs with a per-ID reference. The workspace check passed 1,249 tests. Its one ignored manual comparison passed separately. The local [Prometheus replay](../../engine/bench/promql/README.md) passed 2,434 directives, 23,312 checks and 13 audited groups against Prometheus 3.16.0.

Follow the [single-node instructions](../../bench/product-path/churn.md#separate-active-churn-from-historical-growth-on-a-single-node). Run each mode three times in fresh directories, changing the order across repetitions. Use 1,536 rounds for the extended history measurement. The short runs used the original local harness with the same payloads, timings and queries. The published probe adds argument validation and activity assertions. The long runs used that published probe. All original counts were checked again offline.

The final single-node executable used for the extended measurements, the short comparison and the restart audit had the same SHA-256 as the executable from the final workspace check. The Prometheus replay used the workspace test cluster binary. The raw file includes both hashes. The first final replay found an existing report path. The recorded replay ran again with a fresh destination.

All runs were sequential, with the baseline measured before the changes. These local test-profile binaries and a closed-loop Python client measure the effects of one workload. Batch generation and host checks contribute to the client rate. Each process reports the nearest-rank write p99. The second RSS measurement is the median of three observations 250 ms apart. The tests cover a small time slice, two tablets and local storage. Long-running retention, replica repair and a full two-hour wall-clock cycle remain open.

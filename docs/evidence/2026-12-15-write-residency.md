# Resident memory during continuous backfill

With 2,048 active business series, the median of three sampled peak RSS values fell **64.4%**, from 370.25 to 131.94 MiB. The intervals ending at 1.57 million and 3.15 million retained series had similar median RSS, 85.81 and 85.09 MiB. The same backfill lost 3.3% of client throughput and added 2.94 ms to write p99. This is a single-node result for a bounded experiment.

[Measurements and sample intervals](2026-12-15-write-residency.json) · [Probe and instructions](../../bench/product-path/churn.md#separate-active-churn-from-historical-growth-on-a-single-node) · [Design](../design-proposals/high-cardinality.md#keeping-cold-pages-out-of-the-write-path)

## What changed

The [previous experiment](2026-12-15-history-memory.md) measured memory at write checkpoints and after pauses. It missed spikes between checkpoints. Earlier paging and more frequent page release are present in both builds here. A large merge could still touch old pages faster than maintenance retired them. Even a short batch of catalog checks could touch widely separated columns. A new sparse ID within the overall range of an old run could trigger unnecessary probes of other slots.

- [Index merges](../../engine/crates/hourwing-tablet-contract/src/series/pages/window.rs) read at most 64 KiB at a time per sorted input. Copying label and column ranges reuses a separate buffer. Collision chains use 512-byte windows and preserve exact scope and label checks.
- [Catalog membership checks](../../engine/crates/hourwing-tablet-contract/src/series.rs) read a 32-byte slot by offset. The [sparse index](../../engine/crates/hourwing-tablet-contract/src/series/pages.rs) remembers the final ID and end position for each occupied slot in an immutable run. Only possible hits need an exact search.
- A [private file descriptor](../../engine/crates/hourwing-faultfs/src/pages.rs) permits positional reads without pinning the file mapping. The process limits these descriptors to a quarter of its open-file limit, capped at 1,024. Missing descriptors and short or failed reads fall back to copying the whole requested range from the original mapping. That fallback can raise RSS. The files are temporary. Durable encodings, acknowledgements, quotas and the two-hour activity window are unchanged.

## Backfill with a fixed active set

Each interval covers 384 rounds and adds 786,432 business series. Each cell summarizes all server RSS observations in that interval for one process, followed by the median across three fresh processes per build. Each column is computed independently. All RSS values are MiB.

| Business series at interval end | Median before | Median after | P99 before | P99 after | Sampled peak before | Sampled peak after |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 788,480 | 83.59 | 77.86 | 125.19 | 100.06 | 136.05 | 103.47 |
| 1,574,912 | 111.07 | 85.81 | 172.80 | 123.47 | 182.61 | 129.50 |
| 2,361,344 | 121.93 | 86.55 | 218.42 | 126.59 | 270.31 | 131.94 |
| 3,147,776 | 137.70 | 85.09 | 313.09 | 123.94 | 370.25 | 131.20 |

Across the **entire** write phase the three sampled peaks were 400.08, 370.25 and 342.81 MiB before and 131.94, 154.39 and 128.98 MiB after. The largest observed value in the new build was 154.39 MiB. The last interval need not contain the highest observation.

At the final checkpoint the median mapped length was similar, 620.34 → 616.92 MiB. The charge for touched mappings dropped from 316.77 to 14.26 MiB. The charge counts entire views and excludes successful positional reads. It cannot measure physical residency. Logical bytes written by successful identity seals increased from 1,576.78 to 1,638.27 MiB. These counters exclude operating system file cache occupancy and physical I/O.

Pending durable staging rows at the last write rose from a median of 49,152 to 108,544. After the queries and pause, all three new runs had zero pending rows. The three earlier runs had 0, 0 and 18. Measure backlog under a sustained offered rate before extrapolating this closed-loop result.

## Controls and trade-offs

Each row reports the median of three per-process statistics. The RSS columns cover the full write phase. Idle RSS follows the verification queries and pause. Client rate includes encoding and host checks. The latency column covers HTTP write round trips only.

| Workload | Build | RSS median, MiB | RSS p99, MiB | Sampled peak, MiB | Idle RSS, MiB | Samples/s | Write p99, ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Cold backfill | Before | 112.34 | 231.70 | 370.25 | 69.16 | 75,027 | 28.256 |
| Cold backfill | After | 83.86 | 123.73 | 131.94 | 63.03 | 72,588 | 31.191 |
| Fixed IDs | Before | 45.50 | 62.84 | 78.62 | 39.33 | 89,837 | 28.007 |
| Fixed IDs | After | 46.01 | 60.45 | 67.30 | 50.38 | 93,974 | 22.245 |
| Recent churn | Before | 96.37 | 151.56 | 163.14 | 89.25 | 79,706 | 25.358 |
| Recent churn | After | 90.91 | 128.56 | 139.97 | 96.98 | 76,901 | 27.161 |

The fixed-ID control kept 4,096 series and produced no identity seals. Its median write RSS rose 0.51 MiB and its idle RSS rose 11.05 MiB. Recent churn grew to 788,480 active business series. Its write p99 rose 7.1% and idle RSS rose 7.73 MiB. Three short runs cannot attribute these differences to a particular allocator or maintenance phase.

## A longer run with four tenants

An exploratory two-tenant extension on the intermediate build reached checkpoint 2,304 and then received HTTP 429 for `new_series_rate`. The limit was the default burst of 2,000,000. The client stopped on that error. The failed run is recorded separately and contributes to no median.

One fresh process with the final build ran 3,072 rounds with four tenants and unchanged quotas. Each tenant sent 512 recurring and 512 new historical series per round. The total remained 4,096 samples per round. Request size halved, so this is a separate growth check. Its 12,288 writes carried 12,582,912 samples. All 312 selected queries matched.

| Business series at interval end | Interval RSS median, MiB | Interval RSS p99, MiB | Interval sampled peak, MiB |
| ---: | ---: | ---: | ---: |
| 788,480 | 66.62 | 101.11 | 102.86 |
| 1,574,912 | 70.98 | 89.69 | 95.33 |
| 2,361,344 | 69.92 | 85.30 | 89.88 |
| 3,147,776 | 73.16 | 100.02 | 103.45 |
| 3,934,208 | 71.62 | 96.27 | 100.14 |
| 4,720,640 | 75.03 | 104.16 | 108.97 |
| 5,507,072 | 74.16 | 99.98 | 104.41 |
| 6,293,504 | 72.94 | 92.19 | 99.41 |

The full write phase lasted about 286 seconds. RSS p50, p99 and sampled peak were 72.02, 97.23 and 108.97 MiB. The client delivered 44,073 samples/s with write p99 of 30.842 ms. The last checkpoint showed 1,232.27 MiB of mapped files and 36,864 pending staging rows. After the queries and pause, pending rows reached zero.

## Method and checks

The test ran sequentially on an Apple M4 Pro with 48 GiB of RAM, using macOS, a Cargo test-profile build, one server thread, two tablets, a 512 MiB memory target and the default single-node WAL. Every run used a fresh server and directory. The earlier executable matches the final cadence build from the previous comparison. The raw file records both executable hashes, the initial checkout with local changes, source hashes and the original two-tenant client hash.

Run [history-memory.py](../../bench/product-path/history-memory.py) with `--continuous`. Each of two tenants sends 1,024 recurring recent series and 1,024 other series per round. Repeat each workload three times per executable with a different output path each time.

- Use `history` for 1,536 rounds. The other IDs rotate with timestamps three hours in the past. Both builds keep 2,048 business series active. The three baseline backfills ran first. Adding the four-tenant option preserved the two-tenant batch contents, checks and timing.
- Use `fixed` and `recent` for 384 rounds each. The other IDs repeat with old timestamps or rotate inside the active window, respectively. The order of the two builds changed across repetitions.
- Use `history` with `--tenants 4` for the separate 3,072-round extension.

The client samples server RSS with a 10 ms wait between reads and adds one observation per checkpoint. Across 19 completed runs there were 69,185 observations. The median gap per run was 15–17 ms and the largest gap was 42 ms. A shorter spike can be missed. Checkpoints scrape metrics without pausing for queries. The client then verifies the current, first and latest cohorts for each checkpoint, waits two seconds and takes three RSS readings 250 ms apart. Percentiles use nearest rank for p99 and the ordinary median for p50. The raw file preserves the RSS series in KiB, elapsed intervals and sample counts per checkpoint.

All 39,936 writes carrying 69,206,016 samples and 1,176 selected queries completed without errors in those runs. Each selected query checks all eight IDs, labels and values for one pod at the requested time. Business counts exclude the server's own monitoring series. The checks also reconciled active and directory counts at every checkpoint and found no identity paging errors, time-bound failures, identity admission pauses or label-cache demotions at the observation points.

A separate fixture on the same single-node executable checked every label, timestamp and value for 131,104 business series across two tenants. Each tenant first wrote 65,536 old series and 16 current ones. After the first restart, each tenant wrote 16 late points and reactivated the same 16 series. The four full comparisons covered 131,104 points live and after restart, then 131,168 live and after the second restart. Including 18 internal series, active counts were 50, 50, 82 and 82. All eight exports and 64 instant queries matched.

The [workspace checks](../../tools/check.sh) passed formatting, Clippy and 1,252 tests. The one ignored manual label-index comparison passed separately. New regressions cover a short positional read, a missing descriptor, mixed-width rows crossing window boundaries, long fingerprint collisions, holes and independent slot bounds. The final workspace executable matched the measured executable byte for byte.

The local [PromQL replay](../../engine/bench/promql/README.md) used the workspace test cluster binary and the pinned Prometheus 3.16.0 corpus. All 2,434 directives, 23,312 checks and 13 audited groups passed. The measurements include the verified binary, corpus and report hashes.

## Limits

The measurements cover one local process during short backfills. They cannot set a hard ceiling on RSS or predict host memory use. Retained metadata, system file cache, cold reads, overlapping snapshots and descriptor exhaustion can still contribute. Repeat with concurrent reads, sustained fixed-rate writes, several real expiry cycles and replica repair. Include physical disk traffic, backlog and memory across all processes before sizing a cluster or declaring a release gate.

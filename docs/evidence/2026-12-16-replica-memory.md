# Write memory on one node and a local RF=2 cluster

Across three cluster backfills with 2,048 active business series and 788,480 retained, median combined RSS during writes fell from **194.61 to 156.81 MiB**. The median sampled peak fell from 232.50 to 184.19 MiB. The cluster ran on one machine. On a single node with 3,147,776 business series, the median sampled peak fell from **131.94 to 109.47 MiB**.

[Raw traces and counters](2026-12-16-replica-memory.json) · [Scheduling design](../design-proposals/high-cardinality.md) · [Cluster probe](../../bench/product-path/replicated-history.py) · [Single-node probe](../../bench/product-path/history-memory.py)

## What changed

The baseline already includes [windowed reads of the cold index](2026-12-15-write-residency.md). Its cluster scheduler used the configured allowance because primary activity misses the working set on secondaries.

- The checkpoint worker now estimates local distinct IDs across both replica roles from the committed prefix outside the pool lock. It uses nine 15-minute slices of 1,024 HyperLogLog registers and floors its estimate at the exact active primary count. Two-hour-old samples cannot inflate the estimate. This signal never controls admission, durability or visibility.
- The worker uses a local allowance to schedule identity and time-index paging. Per-tablet label generations can roll over earlier. Already assigned IDs keep their original mappings. Earlier cuts can create more scratch pages and more work for cold readers.
- A large completed checkpoint advances the next visit. Private scratch files reuse the writer's descriptor within the existing cap. When a positional read fails or lacks a descriptor, a temporary mapping reference lasts only for the copy. The operating system can still retain the pages.

## Before and after

Each row reports the median of three independent trials. RSS and all heap sizes are in MiB. The client sums RSS across the three local cluster processes at each sample before computing percentiles and the peak. Adding the three individual peaks would mix different instants. Idle is a reading after queries and a pause.

| Mode and cohort | RSS p50 | RSS p99 | Peak | Idle | Samples/s | HTTP p99 (ms) | Staged rows at last write |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| RF=2 backfill, before | 194.61 | 224.05 | 232.50 | 219.50 | 34,238 | 79.455 | 61,977 |
| RF=2 backfill, after | 156.81 | 174.45 | 184.19 | 161.53 | 34,754 | 77.186 | 56,876 |
| Single backfill, before | 83.86 | 123.73 | 131.94 | 63.03 | 72,588 | 31.191 | 108,544 |
| Single backfill, after | 76.09 | 96.80 | 109.47 | 70.89 | 71,674 | 31.581 | 67,584 |
| RF=2 fixed, before | 99.64 | 110.41 | 114.70 | 120.25 | 38,141 | 81.338 | 43,435 |
| RF=2 fixed, after | 99.97 | 108.77 | 117.61 | 116.27 | 37,726 | 78.154 | 40,044 |
| Single fixed, before | 46.01 | 60.45 | 67.30 | 50.38 | 93,974 | 22.245 | 67,584 |
| Single fixed, after | 44.48 | 58.78 | 67.92 | 41.31 | 90,880 | 24.446 | 59,410 |

The cluster backfill ends at 788,480 retained business series. The single-node backfill ends at 3,147,776. The fixed-ID controls retain 4,096 series. Comparing the two deployments directly would conflate load size, tablet count and replication.

- **Cluster backfill.** RSS p50 fell 19.4%, p99 fell 22.1% and the sampled peak fell 20.8%. Throughput rose 1.5% and HTTP p99 fell 2.9%. The fixed-ID control's p50 changed by only +0.3% and its peak rose 2.5%.
- **Single-node backfill.** RSS p50 fell 9.3%, p99 fell 21.8% and the sampled peak fell 17.0%. Idle RSS rose by 7.86 MiB. Throughput fell 1.3% and HTTP p99 increased 1.3%. On fixed IDs, throughput fell 3.3% and HTTP p99 increased 9.9%.

All 24 trials drained pending durable staging rows by the idle check. The staging count at the last write depends on the phase of the background worker. The memory savings come with more scratch writes. The counters below cannot measure physical device writes or the host's file cache.

| Index counter at final write (MiB) | RF=2 before | RF=2 after | Single before | Single after |
| --- | ---: | ---: | ---: | ---: |
| Identity heap buffers | 38.62 | 17.34 | 15.70 | 10.98 |
| Label index heap | 31.42 | 9.78 | 9.16 | 5.71 |
| Time bounds heap | 19.53 | 8.88 | 2.99 | 2.99 |
| Mapped length | 173.79 | 218.70 | 616.92 | 623.79 |
| Logical identity seal writes | 220.83 | 383.94 | 1638.27 | 1695.25 |

### Cluster backfill by interval

Each block covers 64 rounds. These are independent intervals within each run. A lower overall median can coexist with a rising curve.

| Series at block end | RSS p50 before | RSS p50 after | RSS p99 before | RSS p99 after |
| ---: | ---: | ---: | ---: | ---: |
| 133,120 | 141.09 | 126.33 | 167.67 | 139.70 |
| 264,192 | 181.34 | 145.05 | 198.77 | 152.17 |
| 395,264 | 188.84 | 153.84 | 210.52 | 162.20 |
| 526,336 | 206.62 | 159.59 | 216.66 | 170.20 |
| 657,408 | 212.48 | 163.08 | 224.75 | 175.45 |
| 788,480 | 208.58 | 166.27 | 230.94 | 177.34 |

### Single-node backfill by interval

Each block covers 384 rounds. The last three block medians span 1.21 MiB as the retained series count nearly doubles.

| Series at block end | RSS p50 before | RSS p50 after | RSS p99 before | RSS p99 after |
| ---: | ---: | ---: | ---: | ---: |
| 788,480 | 77.86 | 72.88 | 100.06 | 93.50 |
| 1,574,912 | 85.81 | 76.15 | 123.47 | 95.09 |
| 2,361,344 | 86.55 | 77.36 | 126.59 | 101.02 |
| 3,147,776 | 85.09 | 76.34 | 123.94 | 96.80 |

## Extending RF=2 to 3,147,776 business series

One additional three-process run used 1,536 rounds, the same number of samples as a single-node backfill. Each row covers 384 consecutive rounds. RSS summarizes that block and the heap counters are totals at the last write in the block. The final column counts indexed identities in the open and waiting generations of both replicas.

| Series | Block p50 | Block peak | Identity heap | Label heap | Bounds heap | Unpaged labels |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 788,480 | 157.78 | 193.08 | 24.65 | 10.23 | 8.92 | 102,400 |
| 1,574,912 | 173.34 | 228.23 | 19.79 | 12.98 | 8.97 | 77,824 |
| 2,361,344 | 175.14 | 220.42 | 22.01 | 16.66 | 8.96 | 102,400 |
| 3,147,776 | 173.45 | 215.98 | 18.89 | 17.91 | 8.97 | 94,208 |

The last three RSS medians span 1.80 MiB while the retained history nearly doubles. Full-run RSS p50 was 172.14 MiB, p99 was 196.89 MiB and the sampled peak was 228.23 MiB. The client sent 34,195 samples/s with a 78.211 ms HTTP write p99. After the queries and pause, RSS was 209.80 MiB and pending durable staging rows had fallen from 56,366 to zero.

At the last write, 6,201,344 of 6,295,552 indexed identities were on scratch pages. The difference never exceeded 102,400 across 25 checkpoints and fell to 36,864 after queries and a pause. The label heap still grew by 7.68 MiB between the first and last block. It includes filters and per-image metadata. The length of all mapped files reached 953.79 MiB at the last write, including regions that need not be resident. One run cannot establish a long-term bound.

## Diagnosing the two queues

The first attempt at reducing the cluster label heap used smaller generations. Keeping a limit of one generation per visit also reduced the number of rows that a busy worker could retire. The label heap on the busiest node grew from 13.36 to 40.08 MiB between 788,480 and 3,147,776 business series. The revised worker reserves space for an open generation and a sealed one when choosing rollover size. Each pass can retire up to eight generations across tablets within the original 65,536-row allowance. After a successful publication a hot tablet goes to the back of the queue.

The intermediate build with batched paging drained that backlog in a repeat of the extended cluster run. The label heap across all three processes at the last write fell from 53.99 to 18.38 MiB. But three single-node runs with this change still had a median peak of 167.56 MiB. The individual peaks were 182.55, 130.36 and 167.56 MiB. A separate single-node baseline repeat on the same host had peaks of 186.28, 136.17 and 157.69 MiB, with a median peak of 157.69 MiB. We kept the original three baseline runs for the main comparison.

To check what happened during the spikes, two diagnostic backfills sampled maintenance counters every five rounds, in addition to continuous RSS readings. From rounds 450 to 510 before the retry change, the worker missed three consecutive visits. The checkpoint counter stayed at 1,802,276 rows while pending staging climbed from 40,960 to 286,720 rows and process RSS rose from 74.50 to 146.31 MiB. The next successful cut reduced the pending count to 32,768.

| One diagnostic run per build | Visits | Missed visits | Largest observed staging (rows) | RSS p50 | RSS p99 | Peak |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Batched paging | 92 | 18 | 286,720 | 80.08 | 135.78 | 149.12 |
| Batched paging and 250 ms retry | 101 | 14 | 131,072 | 77.20 | 98.17 | 106.52 |

A failed nonblocking lock attempt or a concurrent maintenance pass now schedules one retry after a full 250 ms rest. A deliberate deferral cannot keep the faster schedule active. The two runs experienced different amounts of contention. These diagnostics explain the scheduling decision and are excluded from the three-run results.

## Method

Use the [local instructions](../../bench/product-path/churn.md#measure-rf2-write-residency-on-one-host). Each trial used a fresh directory on an Apple M4 Pro with 48 GiB of RAM, macOS, a Cargo test-profile executable, one worker thread per process and a 512 MiB memory target per process. Each of two tenants sends a 2,048-sample batch per round. Half the IDs recur with recent timestamps. The remaining samples repeat a fixed set or create new series three hours in the past. There are always 2,048 active business series. A fixed-ID run retains 4,096.

- The cluster has three storage processes, eight tablets with two copies each, and four shared routes per tenant. Each acknowledgement requires both log syncs. The client writes through one node and verifies selected pods through all three. Each checkpoint requires exactly twice the expected number of business identities across local directories. The replica audit checks each primary and secondary epoch, committed position and durable position after the last write.
- Single-node runs use two tablets and one local WAL sync. The [earlier candidate](2026-12-15-write-residency.json) supplies the single-node baseline. The baseline executable and single-node client match by SHA-256. The cluster client later recorded two additional label counts from the same metrics response. The request stream and sample timing were unchanged. Cluster baseline runs preceded the candidate. The candidate alternated cluster and single-node runs. Fixed and rotating IDs are compared within each topology.
- The client waits 10 ms between samples. Across the comparison and the extended run, the median gap per run ranged from 12 to 17 ms, with a maximum gap of 29 ms. Checkpoint scrapes can interrupt the write loop. Queries run after the timed writes. The client then waits two seconds before the idle checks. The rate includes client encoding and host guards. Request latency covers the HTTP round trip. Each statistic is computed per run and then summarized by its median across runs. P99 uses nearest rank.
- The home page uses six consecutive, equal numbers of rounds per deployment, with 256 rounds per single-node interval and 64 per cluster interval. Each value summarizes that interval only. The horizontal bars share a scale within each deployment. The two charts have different populations and cannot be divided to obtain a replication overhead ratio.

During the third baseline run macOS raised its memory pressure level after checkpoint 64. The client stopped, shut down the three processes and discarded the temporary directory. The replacement ran from scratch. The three completed baseline write p99 values were 79.455, 71.633 and 336.877 ms. The candidate values were 77.186, 70.402 and 81.471 ms. The summary includes the high-latency run. Differences in host activity limit conclusions about throughput and latency.

The three-run comparison contains 24 runs across both deployments and both ID patterns. All 29,952 writes carrying 61,341,696 samples succeeded. Each of the 1,080 selected queries checked the labels and values of all eight series in a pod at the requested time. An extended run on the final build, the intermediate builds, three extra single-node baseline runs and the higher-frequency diagnostic pair are recorded separately.

## Recovery checks

Separate fixtures on the same build wrote 131,104 business identities across two tenants. Each tenant used 65,536 old IDs and 16 recent ones. Both fixtures checked every label, timestamp and value in exports from both tenants at four stages. The stages covered live data, a clean restart, late and fresh writes to old IDs, and another clean restart.

- The cluster overlapped 126 point queries with ingestion. The timestamps of two groups of 32 samples made their series leave the active window one minute apart. The samples remained queryable. The primary active count fell from 96 to 64 to 32 across two real deadlines. Each export pair covered 131,168 samples at the first two stages and 131,232 at the last two. Reactivation increased the active count to 64, which survived restart. All eight primary and secondary pairs agreed at every stage. In total there were 138 writes, 174 selected queries and eight exports.
- The single process verified 131,104 samples before the extra writes and 131,168 after. It completed 134 writes, 64 selected queries and eight exports. The 18 internal monitoring series were counted separately.

The [workspace checks](../../tools/check.sh) passed formatting, Clippy and 1,257 tests. The one ignored manual label-index comparison also passed when run separately. The [Prometheus 3.16.0 replay](../../engine/bench/promql/README.md) passed all 2,434 directives, 23,312 checks and 13 audited groups. The product binary used for the RSS runs and the cluster binary used for replay have separate checksums in the measurements.

## Limits

- These are finite local backfills with a fixed active population. They leave out continuous creation of recent IDs across full two-hour windows, slow readers pinning pages, live moves, replica catch-up under sustained load and independent hosts. The two real minute expirations exercise a different property.
- A sample can miss a brief peak. A sum of process RSS can count shared memory more than once. It excludes much of the host file cache and client. Neither the scheduling allowance nor the per-process target is a hard RSS ceiling.
- Scratch files, page descriptors, broad reads, allocator retention and physical I/O still need long-duration measurement. The experiment leaves durable formats, write acknowledgements, admission limits and the [release criteria](../gates.json) unchanged.

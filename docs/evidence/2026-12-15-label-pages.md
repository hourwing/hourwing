# Releasing sealed label generations under churn

At 526,336 distinct business series, median single-node resident memory fell from **131.27 MiB to 112.50 MiB** across four local pairs. The saving was 18.77 MiB, or 14.3%. With the new code, resident memory still grew from 58.13 MiB to 112.50 MiB while each round wrote 4,096 series. The working set alone cannot yet explain memory use. A separate index experiment found higher lookup and maintenance costs.

## Single-node measurements

| Distinct business series | RSS before | RSS after | RSS change | Estimated label heap before | Estimated label heap after | IDs paged after |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 34,816 | 57.60 MiB | 58.13 MiB | +0.9% | 1.75 MiB | 1.75 MiB | 0 |
| 264,192 | 99.51 MiB | 94.99 MiB | −4.5% | 12.34 MiB | 3.70 MiB | 196,608 |
| 526,336 | 131.27 MiB | 112.50 MiB | −14.3% | 18.40 MiB | 1.36 MiB | 524,288 |

No generation could be retired at the first checkpoint. The readings overlapped at the second checkpoint, with higher RSS in two of the four runs after the change. At the last checkpoint RSS fell in all four pairs. Before the change the range was 127.61–133.20 MiB. After the change it was 97.75–115.39 MiB. The label files occupied 14.47 MiB of logical scratch space at that point. The number of L1 parts varied between runs, so the entire RSS difference cannot be attributed to the label heap alone.

Both programs came from the local debug target. The earlier executable matches the hash in the [preceding test](2026-12-15-index-generations.json). The newer executable also ran the restart checks below. Each pair used the same input in a fresh data directory per process. The older executable ran first on odd pairs, the newer one first on even pairs. Only one server ran at a time. The [raw results](2026-12-15-label-pages.json) include all three RSS readings, index counters, identity paging and part counts at each checkpoint.

Each server used `start --single-node --tablet-count 2 --threads 1 --memory-budget-mib 512` with normal background maintenance. Each of two tenants wrote the same 1,024 recurring IDs and 1,024 fresh IDs per round through Prometheus remote write. The tenants used identical labels and different values. After 256 rounds the server had received 1,048,576 points in 512 requests. The working set here means IDs written in one round. The server can still count many more as recently active.

At rounds 16, 128 and 256 the client checked eight exact results for each of three pods per tenant. It queried a recurring pod, a pod from the first new cohort at its original timestamp and a newly created pod. After these six queries it waited three seconds, sampled server RSS three times at half-second intervals with `ps`, then read `/metrics`. Each run contributes its median reading. These are short observations after a pause in writes. There was no attempt to synchronize compaction, directory paging or allocator reclamation between versions.

## What changed in the label index

With 4,096 definitions applied per round, eight generations had moved 524,288 IDs to scratch files by the last checkpoint. Their logical length was 13.75 MiB. The last generation had just rolled over, so the last heap reading alone exaggerates the typical saving.

| Single-tablet example, five pairs | Keep sealed generations on heap | Move sealed generations to pages | Change |
| --- | ---: | ---: | ---: |
| Mean index heap over the last 32 rounds, sampled after maintenance | 16.53 MiB | 2.36 MiB | −85.7% |
| Largest index heap sample before maintenance in those rounds | 17.77 MiB | 3.79 MiB | −78.7% |
| Index heap immediately after the last rollover | 17.77 MiB | 1.09 MiB | −93.9% |
| Process RSS after probing both active cohorts | 51.42 MiB | 43.69 MiB | −15.0% |
| Process RSS after probing across history | 51.42 MiB | 44.81 MiB | −12.9% |
| Peak process RSS over the entire run | 55.45 MiB | 46.11 MiB | −16.8% |

The before-maintenance heap samples exclude transient allocations while building pages. Peak process RSS includes that work. Heap estimates count the current index and can exclude old versions pinned by readers. The operating system can keep mapped files resident. The directory, allocator, temporary buffers and result vectors also consume memory.

| Distinct IDs | Retained heap | Paged index heap | Retained RSS after active reads | Paged RSS after active reads |
| ---: | ---: | ---: | ---: | ---: |
| 34,816 | 1.64 MiB | 1.64 MiB | 10.64 MiB | 10.64 MiB |
| 67,584 | 2.77 MiB | 0.23 MiB | 15.78 MiB | 16.05 MiB |
| 133,120 | 5.49 MiB | 0.37 MiB | 18.89 MiB | 16.72 MiB |
| 264,192 | 10.92 MiB | 0.65 MiB | 29.52 MiB | 23.67 MiB |
| 493,568 | 16.64 MiB | 2.64 MiB | 47.69 MiB | 32.86 MiB |
| 524,288 | 17.70 MiB | 3.70 MiB | 48.42 MiB | 35.72 MiB |
| 526,336 | 17.77 MiB | 1.09 MiB | 51.42 MiB | 43.69 MiB |

## Lookup and maintenance costs

| Work in the same example | Retain | Retire | Change |
| --- | ---: | ---: | ---: |
| Newest pod lookup p99 at 526,336 IDs | 542 ns | 1,000 ns | +84.5% |
| Recurring first-cohort pod lookup p99 | 417 ns | 959 ns | +130.0% |
| Pod lookup across history p99 | 1,083 ns | 1,833 ns | +69.3% |
| Cumulative time to apply definitions | 379.68 ms | 362.21 ms | −4.6% |
| Cumulative maintenance time | 93.41 ms | 160.24 ms | +71.5% |
| Median of the per-run sums of both times | 479.78 ms | 519.67 ms | +8.3% |

These timings cover candidate generation and maintenance in a process with one tablet. They do not measure service write throughput or PromQL latency. Even an exact lookup may have to check every sealed generation. With paging, the p99 for the same recurring cohort rose from 125 ns at 34,816 IDs to 959 ns at 526,336. The [open work](../../ROADMAP.md) includes reducing the number of probes as history grows.

## Service correctness

A separate single-node run used two tablets and two tenants with identical label sets and different values. It wrote 131,104 business series. Each tenant had 65,536 historical identities and 16 recent ones. After one restart the client wrote 32 late samples and 32 current samples to existing old IDs. The server restarted again. Eight exports verified every label, timestamp and value in both tenants. The four checks covered 131,104, 131,104, 131,168 and 131,168 points respectively. All 64 instant queries matched. The 18 internal monitoring series were checked separately.

At each stage the server reported 65,536 paged series, nonzero label page bytes and no label cache demotion. Each restart rebuilt the acceleration data. The durable IDs and recovery format stayed unchanged.

The workspace check passed with 1,244 tests and one ignored manual comparison. Running the contract crate with ignored tests enabled passed all 209 tests. The local [Prometheus 3.16.0 replay](../../engine/bench/promql/README.md) passed 2,434 directives and 23,312 checks. All 13 audited groups passed. This replay uses the project's pinned corpus. It does not rerun the separate Greptime compatibility suite.

## Single-tablet comparison method

The [earlier run](2026-12-15-index-generations.md) saved 2.3% of estimated index heap by introducing local generations. Every generation still owned its heap dictionaries. This experiment measures one additional change. Both modes of the [same executable](../../engine/crates/hourwing-tablet-contract/examples/label_churn/retention.rs) page the series directory. Only `retire` also replaces sealed label generations with scratch pages. These two arguments belong to the example. The production worker performs the replacement automatically on eligible tablets.

Each run uses a fresh tablet, a 64 MiB shared label budget and eight series per pod. Each of 256 rounds applies the first 2,048 definitions again and adds 2,048 new definitions. That makes 4,096 definitions per round, 1,048,576 applications and 526,336 unique identities. The example performs maintenance after each round. The product schedules this work independently of the writer.

At each checkpoint the example performs 4,096 exact pod lookups in each of three groups. It probes the newest cohort, the recurring first cohort and pods across all history. Every response must contain exactly the eight expected stable IDs. A directory fill, a demotion or a truncated list fails the run. The full metric lookup independently checks every ID. The same metric with an estimated window of 4,096 rows must select the time scan. These checks exercise the candidate path only. They exclude PromQL evaluation, sample data, network traffic, and WAL replication.

Two preliminary attempts stopped at the host memory pressure guard, one before taking a sample and one after a single control. The five complete pairs used the final executable and include all checkpoints.

The [raw data](2026-12-15-label-pages.json) records the executable hash, source hashes and per-run measurements. Processes run sequentially in alternating order. Each reported p99 is the median of per-process nearest-rank p99s. RSS comes from `ps` after the indicated reads. Peak RSS comes from `time -l`. File lengths and index heap are separate counters. Memory-mapped pages can contribute to RSS even after an index has released heap allocations.

## Correctness and failure paths

- [Index tests](../../engine/crates/hourwing-tablet-contract/src/label_index.rs) exercise queued inserts, multiple tenants, duplicate stable IDs, a fabricated compact fingerprint collision, bounded metric lookups and whole-branch fallback. They check reader charges, a competing stale builder, budget exhaustion and a rejected nonempty scratch writer.
- [Directory tests](../../engine/crates/hourwing-tablet-contract/src/series.rs) retire both the original generation and one shared with a discarded write. A reader pinned before publication sees its original labels. An origin correction and a backfilled alias survive replay with a different generation size.
- [Storage maintenance](../../engine/crates/hourwing-tablet-store/src/store_pool/online.rs) publishes one real scratch file outside the pool lock. The regression probes ordinals zero and 65,535 in the old generation and zero again in the next. The directory stays readable while a snapshot is pinned.

## Reproduction

From the engine directory on macOS, build once. Run the pair in alternating order, on an otherwise idle machine with adequate scratch space.

```sh
cargo build --offline --locked --release -j 1 -p hourwing-tablet-contract --example label_churn
/usr/bin/time -l target/release/examples/label_churn retain
/usr/bin/time -l target/release/examples/label_churn retire
cargo test --offline --locked -j 1 -p hourwing-tablet-contract -- --include-ignored
cargo test --offline --locked -j 1 -p hourwing-tablet-store --lib idle_maintenance_pages
```

The [design](../design-proposals/high-cardinality.md#retiring-a-sealed-label-generation) explains why per-generation metadata, cold lookups, scratch space and time-index work still matter. A fixed history sweep cannot establish sustained process memory, replication performance or an independent-host gate.

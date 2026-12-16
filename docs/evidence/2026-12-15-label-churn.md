# Short label postings under churn

**In a single in-memory tablet with rotating IDs and eight series per pod, estimated label index heap fell 28.8%.** Median p99 for an exact pod lookup fell from 375 to 166 ns. The same filter combined with a metric name went from 459 to 167 ns. The process peak RSS median for the rotating workload rose from 14.25 to 14.75 MiB. There is no evidence here of an RSS plateau or a cluster throughput gain.

## What changed

Previously, the fifth distinct ordinal for one label value allocated a Roaring bitmap with an estimated 160 bytes of container headers plus 16 bytes of payload capacity. The [candidate](../../engine/crates/hourwing-tablet-contract/src/label_index.rs) starts with eight 16-bit offsets relative to the first ordinal. A span above 65,535 or a 129th ordinal moves the list into a bitmap. Admission reserves the destination before freeing the old list. Single-value and short exact intersections can read ordinals directly. The general bitmap path handles compact fingerprint collisions, predicates, disjunctions and broad intersections.

The [four design goals](../design-proposals/high-cardinality.md#four-design-goals) also require growth tests with unrelated history, generation reuse and range-limited reads. This change keeps the existing durable ID, disk, replication and acknowledgement contracts.

## Measurement

The [raw measurements](2026-12-15-label-churn.json) include both executable hashes, both index source hashes, the common harness hash, all five repeats per case and two incomplete cluster controls. The baseline used the engine at `a7f35f6a` with the same [example](../../engine/crates/hourwing-tablet-contract/examples/label_churn.rs) added. Both used the release profile on one Apple M4 Pro with 48 GiB, Rust 1.88.0 and a 16 MiB label cache. Run one process at a time, reversing version and workload order on even repeats.

Each width starts with a new directory. Each of 16 rounds applies 2,048 recurring definitions and 2,048 definitions from either one recurring cohort or a fresh one. Both cases process 65,536 definitions in 512 batches. Fixed retains 4,096 identities and rotating retains 34,816. Repeated definitions exercise duplicate detection. Timed work includes label construction and directory updates. It excludes sample ingestion, network and WAL sync.

The example checks every expected ID in every group, including old cohorts. Each lookup must succeed without a cold scan. All 1,301,520 lookups across the 20 processes matched. The metric selector covers the whole tablet, so the two-term timings are especially favorable to skipping a redundant posting. Separate tests exercise partially overlapping postings. The timings include in-process calls and timer overhead. Small differences can reflect clock resolution and scheduling.

Each cell gives the median of five runs, baseline → candidate. The index accounts for owned buffers by capacity. Peak RSS covers the entire process across all seven widths. The fixed workload's median peak fell from 5.08 to 4.47 MiB. Peak RSS varied substantially between runs. Batch latency and lookup latency also moved in different directions at some widths. At 256 series per pod the storage representation is unchanged, and rotating batch p99 rose from 82.0 to 93.0 µs.

| IDs | Series per pod | Index bytes | Change | Definitions/s (M) | Batch p99 (µs) | Pod p99 (ns) | Pod and metric p99 (ns) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| fixed | 4 | 204,201 → 204,201 | 0.0% | 6.15 → 6.16 | 78.1 → 74.5 | 292 → 125 | 1458 → 125 |
| fixed | 5 | 310,457 → 179,417 | -42.2% | 6.52 → 6.54 | 65.1 → 61.7 | 292 → 125 | 1459 → 167 |
| fixed | 8 | 250,281 → 168,361 | -32.7% | 6.55 → 6.55 | 61.7 → 64.0 | 292 → 167 | 1458 → 167 |
| fixed | 16 | 187,305 → 146,345 | -21.9% | 6.80 → 6.57 | 63.8 → 69.1 | 334 → 208 | 1542 → 209 |
| fixed | 32 | 155,817 → 135,337 | -13.1% | 6.50 → 6.72 | 60.0 → 59.8 | 458 → 250 | 1666 → 292 |
| fixed | 128 | 132,137 → 127,017 | -3.9% | 6.82 → 6.72 | 60.6 → 58.3 | 917 → 750 | 2208 → 750 |
| fixed | 256 | 128,233 → 128,233 | 0.0% | 6.66 → 6.76 | 56.2 → 64.5 | 1541 → 1000 | 3125 → 2958 |
| rotate | 4 | 2,069,673 → 2,069,673 | 0.0% | 3.27 → 3.11 | 114.9 → 114.0 | 292 → 167 | 458 → 167 |
| rotate | 5 | 2,893,753 → 1,779,673 | -38.5% | 3.05 → 3.28 | 105.5 → 103.0 | 292 → 166 | 459 → 167 |
| rotate | 8 | 2,417,833 → 1,721,513 | -28.8% | 3.18 → 3.38 | 98.2 → 96.0 | 375 → 166 | 459 → 167 |
| rotate | 16 | 1,877,161 → 1,529,001 | -18.5% | 3.41 → 3.52 | 85.9 → 94.2 | 542 → 208 | 542 → 209 |
| rotate | 32 | 1,606,825 → 1,432,745 | -10.8% | 3.27 → 3.51 | 97.6 → 95.0 | 500 → 250 | 625 → 292 |
| rotate | 128 | 1,404,073 → 1,360,553 | -3.1% | 3.40 → 3.60 | 98.7 → 89.9 | 959 → 708 | 1250 → 750 |
| rotate | 256 | 1,370,281 → 1,370,281 | 0.0% | 3.42 → 3.34 | 82.0 → 93.0 | 1542 → 917 | 1875 → 1917 |

## Reproduction

From `engine/`, build the same example in each checkout. Use the source hashes in the measurement record to identify the two builds. Keep each executable separately. On macOS, run each workload under `/usr/bin/time -l` to capture peak resident bytes.

```sh
cargo build --offline --locked --release -j 1 -p hourwing-tablet-contract --example label_churn
/usr/bin/time -l target/release/examples/label_churn fixed
/usr/bin/time -l target/release/examples/label_churn rotate
```

## Correctness checks

`RUST_TEST_THREADS=2 ./tools/check.sh` passed formatting, Clippy and 1,235 tests with one manual index test ignored by default. Running the tablet contract crate with `--include-ignored` separately passed all 202 tests, including that manual case. All 133 offline product-path tests passed. The [Prometheus 3.16.0 replay and audit](../../engine/bench/promql/README.md#local-replay) verified 2,434 directives, 23,312 checks and 121 distinct commitments using the local test build.

A separate functional check ran a single node with two tablets and one thread. Three scopes (`acme:checkout`, `acme:search`, `other:checkout`) shared identical metric labels and had distinct values. Each scope received 128 historical series and 128 recent ones in groups of 16. After a restart, the first 16 historical series in each scope received an older point and a current point. The check then restarted the node again.

Each of the four stages verified a full export per scope against the external write ledger, including timestamps, values and duplicate IDs. It also checked instant queries for old and current pods with and without a zone filter, including expected empty windows. All 96 queries and 12 exports matched. The four stages checked 768, 768, 864 and 864 points respectively. This exercises returning series and snapshot reconstruction. It cannot establish multi-node recovery, recycling of local numbers or bounded cost at larger scales.

## Incomplete cluster controls

The [product-path probe](../../bench/product-path/churn.md#labels-shared-by-several-series) now supports a synthetic pod label and measures both HTTP duration and scheduled-to-acknowledgement latency. The attempted control used the current working engine before the index change, including earlier PromQL work. Its binary differs from the standalone example. The first attempt stopped before startup. The second collected 320,000 acknowledged points before the host reported memory pressure level 2. Both failed the host guard. The second run did not reach expiry, export or either restart. No comparable cluster candidate result is available.

The following is the attempted control configuration. Repeat with fresh output files and with `--reuse-cold-ids` on an idle host meeting the [resource limits](../../bench/product-path/churn.md#resource-limits). Compare backlog, timed ACKs, RSS and all four history audits separately before drawing a product conclusion.

```sh
python3 -B bench/product-path/churn.py "$BINARY" --out "$OUT" \
  --series 16000 --cold-per-period 16000 --series-per-pod 512 \
  --rounds 16 --period 1 --batch 4000 --node-target-mib 256
```

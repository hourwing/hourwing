# Cold catalog lookup cost on 32,768 synthetic series

The engine at `96fa8af` scans its immutable cold catalog prefix outside the write gate. This offline experiment compares a single cold key against a rebuildable, in-memory directory shared by the whole prefix. The directory reduced mean file reads in this fixture, but overflow still required a complete scan. Keep production head rotation disabled pending a bounded overflow strategy and measurements on a representative catalog history.

For the production-shaped batch baseline and the decision on bounded overflow routing, see [Batch measurements](#batch-measurements).

## Reproduction and scope

From `engine/`, run:

```sh
cargo run --locked --offline -j1 -p cdb-engine --example catalog_lookup_cost > queries.csv 2> build.log
```

One process uses a fresh temp directory per layout. The production writer generates the same 32,768 canonical label sets in ID order (`__name__=temperature`, `sensor=sensor-00000000` and up) at zstd level 1. Successive layouts split them evenly into 1, 4, 8 and 32 immutable CDBCAT01 files. The first three layouts have eight 4,096-definition blocks in total. The last has 32 partially filled blocks. No table of complete labels is retained in the index.

The baseline uses the engine's `catalog::read_all` and checks the full hash and labels. Each single-key probe reads the complete prefix, as in the current cold path. A global directory of 16,384 hash buckets stores up to four distinct block ordinals per bucket. A second array maps each ordinal to a file and offset. An occupied bucket reads the candidate blocks and compares the complete labels. A fifth distinct block marks the bucket for a full scan. The experiment caps the directory at 65,534 blocks. All query results are asserted against the generated IDs, including absence.

The counters cover bytes read by the application, compressed blocks decoded and catalog files opened. Filesystem metadata and page-cache traffic are excluded. Timings, physical I/O and concurrent batch throughput were not measured. On macOS, memory below includes the allocator-reported sizes of both live heap allocations plus the 32-byte index owner. It excludes the common file inventory, temporary decode buffers and process overhead.

## Results

Means below use 32 fixed present keys and 32 fixed absent keys per layout. Query IDs use the same arithmetic stride across all layouts, independent of their buckets. The separate bucket-specific cases below are excluded from the means.

| Catalog files | Scan bytes / blocks / files per probe | Indexed hit mean bytes / blocks / files | Indexed miss mean bytes / blocks / files | Retained index bytes | Overflow buckets / 16,384 |
|---:|---:|---:|---:|---:|---:|
| 1 | 65,917 / 8 / 1 | 23,940 / 2.91 / 1.00 | 13,381 / 1.62 / 0.81 | 131,232 | 252 |
| 4 | 66,037 / 8 / 4 | 23,948 / 2.91 / 2.34 | 13,381 / 1.62 / 1.44 | 131,232 | 252 |
| 8 | 66,197 / 8 / 8 | 23,958 / 2.91 / 2.91 | 13,381 / 1.62 / 1.62 | 131,232 | 252 |
| 32 | 70,947 / 32 / 32 | 15,850 / 7.19 / 7.19 | 5,821 / 2.66 / 2.66 | 131,616 | 671 |

For the 32-file layout, one-block hit: 2,250 bytes / 1 block / 1 file. Empty-bucket miss: 0 / 0 / 0. A nonmatching key in a two-block bucket: 4,351 / 2 / 2. A miss in a full four-block bucket: 8,699 / 4 / 4. An overflow hit and an overflow miss each read 70,947 / 32 / 32. These are actual hash-bucket collisions, not forced equality of the entire 64-bit label hash.

Rebuilding from the 32 files read 70,947 bytes, exactly one complete prefix. The two retained heap allocations occupied 131,584 bytes. In this highly compressible fixture the index alone is larger than the compressed catalogs. Splitting eight blocks across 1, 4 and 8 files isolates the extra opens: the indexed hit's mean decoded-block count stayed at 2.91 while opens rose from 1 to 2.91. The 32-file layout also changes block occupancy, so its difference cannot be attributed to file count alone.

The global routing table avoids a per-file membership check on ordinary probes. It leaves an unbounded read cost on overflow as a prefix grows. A production decision needs a budget for that case, rebuild cost, and measurements with larger and less compressible label sets and batched cold requests. This experiment requires no on-disk format change and provides no evidence that a format change is necessary.

## Batch measurements

A bounded overflow prototype is worth measuring for small and medium dispersed batches across many files. There is little room to save block reads on the 64-key fixture. Production adoption depends on the actual cold-batch distribution and the extra memory required by the overflow structure.

Run `cargo run --locked --offline -j1 -p cdb-engine --example catalog_lookup_cost -- --batch > batches.csv` from `engine/`. The example reuses the catalogs, global routing directory and byte counters above. It implements the lookup portion of `96fa8af`: group all cold request positions by label hash, scan the prefix **once for the batch** with the engine catalog reader, then check complete labels. It does not time a store write. The candidate path preflights every bucket. If any key overflows, one shared scan resolves the entire batch before any candidate I/O. Otherwise it sorts and deduplicates candidate block ordinals and opens each selected file once. For each run it checks every returned ID and absence against the generated keys and verifies file opens and decoded blocks against the routing decision.

Each dispersed row below averages 16 fixed batches containing equal numbers of hits and misses. Key selection is independent of bucket contents. Costs are **application bytes read / blocks decompressed / catalog opens**. The 4-file baseline per batch is **66,037 / 8 / 4**; the 32-file baseline is **70,947 / 32 / 32** at every batch size.

| Files | Keys per batch | Batches using fallback | Candidate per batch | Baseline per key | Candidate per key |
|---:|---:|---:|---:|---:|---:|
| 4 | 4 | 2/16 | 45,807 / 5.56 / 3.63 | 16,509 / 2 / 1 | 11,452 / 1.39 / 0.91 |
| 4 | 16 | 6/16 | 64,914 / 7.88 / 4 | 4,127 / 0.50 / 0.25 | 4,057 / 0.49 / 0.25 |
| 4 | 64 | 14/16 | 66,017 / 8 / 4 | 1,032 / 0.125 / 0.0625 | 1,032 / 0.125 / 0.0625 |
| 32 | 4 | 3/16 | 26,231 / 11.94 / 11.94 | 17,737 / 8 / 8 | 6,558 / 2.98 / 2.98 |
| 32 | 16 | 13/16 | 66,347 / 30 / 30 | 4,434 / 2 / 2 | 4,147 / 1.875 / 1.875 |
| 32 | 64 | 16/16 | 70,947 / 32 / 32 | 1,109 / 0.50 / 0.50 | 1,109 / 0.50 / 0.50 |

Four targeted batches per layout exercise the routing contract. On 32 files, eight distinct hits sharing one block cost 2,250 bytes / 1 block / 1 open (281.25 bytes per key); four empty-bucket misses cost zero. Injecting the same full 64-bit hash for a present key and a differently labelled absent key cost 2,250 / 1 / 1 and returned only the present ID. Two distinct overflowing buckets (one hit, one miss) mixed with an ordinary hit and an empty bucket cost exactly 70,947 / 32 / 32, including all four keys. Across both layouts, 104 batches and 2,724 key positions passed.

The ordinary-key union sets an optimistic ceiling on what an overflow-only improvement could save. In the 32-file layout, the ordinary keys in the 13 medium batches that fell back left **158 of 416** block visits potentially avoidable in total. For the 16 large batches, they left only **7 of 512**. Overflow keys can require some or all of those remaining blocks; these ceilings are not measured savings. In the 4-file layout the corresponding ceilings were 1 of 48 and 0 of 112. These counts describe a deterministic 32,768-series fixture and do not establish latency or behavior at higher cardinalities.

## Bounded 32-block span measurements

Measured on one macOS host with warm files and a single reader. The batch numbers above use the earlier sequential label fixture.

The experimental `--overflow` mode uses 32,768 persisted label sets with deterministic 64-hex-digit sensor values. It compares raw and compressed block payload sizes to a freshly generated sequential fixture and asserts a higher compressed/raw ratio. Each 16-key request consists of either 16 existing identities, 16 absent identities, or 8 of each. All keys are cold in the hypothetical replacement head. Each cohort uses the same 18 dispersed base-ID ranges on 32-file and 64-file layouts.

The candidate retains the existing eight-byte bucket. On the fifth distinct block, it encodes the first block ordinal and a 32-bit mask in that bucket. If the span exceeds 32 blocks it marks the bucket exhausted; any request hitting such a bucket performs exactly one scan. All positive matches require exact labels. A forced full-hash collision checks that a differently labelled key remains absent. The boundary unit test exercises the highest representable bit, repeated insertions and sticky exhaustion.

With the project's local resource guard satisfied, run these sequentially from `engine/`:

```sh
cargo test --locked --offline -j1 -p cdb-engine --example catalog_lookup_cost -- --test-threads=1
cargo run --profile test --locked --offline -j1 -p cdb-engine --example catalog_lookup_cost -- --overflow > queries.csv 2> builds.log
cargo clippy --locked --offline -j1 -p cdb-engine --example catalog_lookup_cost -- -D warnings
```

For each layout the program warms the files, times four rebuilds per index with alternating construction order, and reports rebuild microseconds, bytes, blocks, opens, owned bytes, allocated bytes including the owner on macOS, overflow buckets and exhausted buckets. Each query batch runs the scan, four-slot directory and span candidate in three rotated orders. Query nanoseconds cover request matching setup, routing, reads, verification of stored blocks and complete-label matching. CSV output and comparison with independent expected IDs are outside the timer. Report overflow keys and fallback batches once per distinct batch; summarize elapsed time across the three observations before combining batches. These timings describe a warm local catalog with one reader.

Mean bytes, decoded blocks and opens per 16-key batch follow. Each file held one block. Timings are the median across 18 per-batch medians (three observations per method). Overflow counts are key positions across the 18 batches.

| Files | Cohort | Overflow old/new | Fallback batches four/span | Mean bytes scan/four/span | Mean blocks or opens scan/four/span | Time ms scan/four/span |
|---:|---|---:|---:|---:|---:|---:|
| 32 | old | 37/0 | 16/0 | 1,178,106/1,153,413/954,156 | 32.0/31.3/25.9 | 3.414/3.460/2.847 |
| 32 | new | 0/12 | 9/0 | 1,178,106/946,641/735,561 | 32.0/25.7/20.0 | 3.512/2.808/2.190 |
| 32 | mixed | 21/5 | 15/0 | 1,178,106/1,118,575/854,002 | 32.0/30.4/23.2 | 3.474/3.501/2.412 |
| 64 | old | 41/0 | 17/17 | 1,182,960/1,155,162/1,155,162 | 64.0/62.5/62.5 | 3.959/3.974/4.117 |
| 64 | new | 0/15 | 10/9 | 1,182,960/851,914/806,677 | 64.0/46.1/43.7 | 4.006/3.865/2.768 |
| 64 | mixed | 22/6 | 17/17 | 1,182,960/1,150,040/1,150,040 | 64.0/62.2/62.2 | 3.949/4.093/4.135 |

With 32 files each index retained 131,616 allocated bytes including its owner. Each rebuild read 1,178,106 bytes in 32 blocks and opened 32 files. Median rebuild times were 3.793 ms for four slots and 3.824 ms for the span. The span exhausted 0 of 687 overflowing buckets.

With 64 files each index retained 132,128 allocated bytes including its owner. Each rebuild read 1,182,960 bytes in 64 blocks and opened 64 files. Median rebuild times were 4.519 ms for four slots and 4.285 ms for the span. The span exhausted 660 of 764 overflowing buckets.

The span saved reads in all three 32-file cohorts. At 64 files, 17 of 18 existing-key batches and 17 of 18 mixed batches still scanned the whole prefix. This result supports keeping the span experimental. The run used 32,768 synthetic label sets and measures catalog lookup only.

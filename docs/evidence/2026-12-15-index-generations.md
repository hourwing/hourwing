# Local index generations and narrow reads

The [label index](../../engine/crates/hourwing-tablet-contract/src/label_index.rs) reused ordinal zero twice while retaining all 133,120 identities in a single tablet. The [window planner](../../engine/crates/hourwing-tablet-contract/src/series.rs) could decline a list of 133,120 candidates before translating its first ordinal when the caller estimated 4,096 rows. Exact intersections cost more across three dictionaries. These runs kept all three generations in heap memory. A [separate comparison](2026-12-15-label-pages.md) measures retiring individual generations.

## Paired measurements

Each column uses the median of seven runs. For a p99 row, each run produces its own nearest-rank p99. Runs were sequential, with the baseline first on odd repeats and the candidate first on even repeats. The [raw measurements](2026-12-15-index-generations.json) include source and executable hashes. The baseline includes the [short posting optimization](2026-12-15-label-churn.md) from the working tree. The starting Git commit by itself does not reproduce that baseline.

| One in-memory tablet | Before | With generations |
| --- | ---: | ---: |
| Estimated label index heap | 4,801,705 B | 4,692,475 B |
| Process peak RSS | 27.19 MiB | 24.31 MiB |
| Time applying 262,144 definitions | 77.54 ms | 79.60 ms |
| P99 per 128 definitions | 83.92 µs | 79.58 µs |
| Exact pod lookup p99 | 208 ns | 209 ns |
| Pod and metric intersection p99 | 166 ns | 209 ns |
| Full metric candidate list p99 | 438.00 µs | 316.92 µs |

Index heap fell 2.3%. Total time applying definitions rose 2.7%. Exact intersections rose 43 ns at p99. Timer readings in the shortest cases often differ by roughly 42 ns. Treat small changes with caution. RSS ranges overlap, and a short process cannot establish an RSS plateau under sustained churn.

The [example](../../engine/crates/hourwing-tablet-contract/examples/label_churn.rs) uses a 16 MiB label cache, eight series per pod and 64 rounds. Each round reapplies 2,048 fixed definitions and adds 2,048 new ones. It checks the IDs for 16,640 pod queries and 16,640 intersections across old and new cohorts in each run. It also measures 100 full metric lookups. Both binaries use these same inputs and checks. Only the candidate adds a separate loop of 100 window decisions after the full lookups.

## Fixed window estimate

Seven additional runs each stepped through three history sizes with the same 4,096-row estimate. The planner uses a minimum allowance of 128 IDs and otherwise allows four times the estimate. In each case the first generation alone exceeds 16,384 IDs. All 2,100 decisions selected the time scan. Returning an empty list would have skipped real data.

| Retained IDs | Generations | Full metric expansion p99 | Decision to use time scan p99 |
| ---: | ---: | ---: | ---: |
| 34,816 | 1 | 79.54 µs | 42 ns |
| 67,584 | 2 | 159.88 µs | 42 ns |
| 133,120 | 3 | 314.25 µs | 83 ns |

The decision timer uses a constant row estimate. It excludes counting pinned sections, reading the time indexes, matching labels, decoding samples, PromQL execution and transport. A query latency comparison still requires those steps. Exact lookups can probe every generation, and a general predicate can build a bitmap before the size check.

## Correctness coverage

- [Index tests](../../engine/crates/hourwing-tablet-contract/src/label_index.rs) use single-row generations, queued writes across two boundaries, duplicate stable IDs, scopes, compact dictionaries, budget exhaustion and randomized predicates. An oversized result discards the entire candidate prefix.
- [Directory tests](../../engine/crates/hourwing-tablet-contract/src/series.rs) hold an earlier snapshot while discarding a speculative branch, installing another definition under the same ID, filling a hole, correcting an origin and replaying encoded definitions with different generation boundaries. They compare the visible identities and check eager, hot and cold limits.
- [Selected reads](../../engine/crates/hourwing-tablet-store/src/store_pool/selected_read.rs) exercise a real 65,536-entry boundary. The first ID of the next generation has a late sample at the left edge of a disjoint window. The time path and a full candidate list produce identical samples across staging, L0 and L1. The pinned older view retains its original results.

The [workspace check](../../tools/check.sh) passed formatting, Clippy and 1,241 tests. The one ignored manual comparison passed in the separate contract run. The local [Prometheus replay](../../engine/bench/promql/replay.py) passed all 2,434 cases from the Prometheus 3.16.0 corpus and executed 23,312 checks. The [audit](../../engine/bench/promql/audit_replay.py) verified the binary and all 13 commitment groups covering 121 distinct directives. These figures apply to that corpus only.

## Single-node recovery

A separate functional check used one storage process with two tablets, one worker thread, a 512 MiB memory target and a fresh temporary directory. Each of two tenants wrote the same label sets with different values. Each tenant supplied 65,536 historical IDs in batches of 1,024 and 16 new IDs a day later. The 131,104 distinct application identities exceed the combined capacity of two first generations. Both tablets retained their eager indexes throughout the check.

After the first clean restart, each tenant added a point one minute before the original sample and a current point to each of its first 16 IDs. This added 64 points without creating new identities. A second clean restart used the same data directory.

| Checkpoint | Application samples checked | Global directory entries | Eager index demotions |
| --- | ---: | ---: | ---: |
| Initial writes | 131,104 | 131,122 | 0 |
| First restart | 131,104 | 131,122 | 0 |
| Late and current writes | 131,168 | 131,122 | 0 |
| Second restart | 131,168 | 131,122 | 0 |

The first fixture stopped on a directory-count assertion. The gauge includes self-monitoring. A fresh run independently exported the internal route and accounted for all 18 extra identities at each checkpoint. The application ledger remained unchanged. All 134 writes were acknowledged. Eight application exports matched every expected label set, timestamp and value exactly once. All 64 instant queries matched the expected old, new, returning and absent series. The [measurement file](2026-12-15-index-generations.json) includes binary hashes and per-stage counts.

## Reproduction

Run the following from the engine directory. Use one process at a time. The release example has no WAL, network or sample storage.

```sh
cargo build --locked --offline --release -j 1 -p hourwing-tablet-contract --example label_churn
target/release/examples/label_churn generations
target/release/examples/label_churn history
cargo test --locked --offline -j 1 -p hourwing-tablet-contract -- --include-ignored
cargo test --locked --offline -j 1 -p hourwing-tablet-store --lib selected_read::tests
```

These local checks leave the [formal gates](../gates.json) unchanged. Independent-host recovery, concurrent backfill during compaction and sustained memory under a fixed active load require separate evidence.

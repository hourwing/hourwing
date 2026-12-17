# Paged instant extrema at two placement widths

[Design](../design-proposals/distributed-query-execution.md#bounded-pages-for-a-single-grouping-label) · [Probe commands](../../bench/product-path/README.md#check-large-results-on-a-four-tablet-scope) · [Measurements and reverse patch](2026-12-16-paged-extrema.json)

**With the default four-tablet scope, the new build returned all 53,300 IDs from storage on the first query and every repeat.** Median query latency fell 70.9% and completed peer body bytes fell 85.0%. The per-tablet partial cap stayed at 1 MiB. The same comparison at width 32 saved 22.4% of median latency with unchanged transfer volume.

## Builds and method

| Version | Binary SHA-256 prefix | Implementation |
| --- | --- | --- |
| A | `544d1aec5c83` | [Previous node reader](2026-12-16-node-windows.md), including the feedback planner, compact replies and single-label merger |
| B | `010973c708c9` | A plus paged winners on storage and a coordinator that reads one dictionary at a time |

Both builds include working changes on `2df524ac17ec`. The record identifies both binaries, the input manifests and the eight changed Rust paths. Applying `reverse_control_patch` in a separate copy of B reproduced all 297 inputs to A. Both used Rust 1.88.0, locked dependencies, the optimized test profile, no debug symbols and no incremental compilation. Each layout ran in order A, B, B, A, A, B with fresh clusters. The client and test processes shared a low-priority group capped at 1.5 CPUs and 4 GiB with no swap on a four-vCPU Linux machine. The existing demo kept running. Each test server had a 512 MiB target.

## Returning 53,300 IDs

The [probe](../../bench/product-path/storage-windows.py) started three combined processes with 32 tablets and RF=2. It loaded 12 points for each of 53,300 series, checked the number of nonempty tablets on both replicas and selected both environments. The expression returns one maximum per ID from a one-minute window shifted forward by 59,999 ms. Every request was checked against known labels, timestamps, multiplicity and values.

Tables show A → B and the median of three run-level statistics. Each run measured the first request separately, then ten timed HTTP requests. The maximum is the median of the three sample maxima. Ten observations cannot support a reliable p99 estimate.

| Scope width | First ms | P50 ms | Sample max ms | Peer bytes/query | Server CPU ms/query | End RSS MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 4 of 32 | 825.618 → 181.594 | 719.604 → 209.237 | 760.096 → 258.920 | 6,734,530 → 1,009,359 | 827 → 282 | 208.012 → 144.098 |
| 32 of 32 | 325.135 → 289.089 | 300.840 → 233.369 | 359.819 → 274.524 | 1,338,813 → 1,338,813 | 440 → 312 | 173.965 → 159.117 |

- **Four tablets.** A declined each first attempt and used ordinary reads. B completed all 33 requests on storage without a decline or raw read. Server CPU per request fell 65.9%. Summed server RSS at the end of the timed phase fell 30.7%. This is an endpoint sample. Peak memory can differ.
- **32 tablets.** A already fit the results within the limit. Both versions sent the same body bytes. Server CPU per request fell 29.1%. These builds change both ends of the exchange, so the run cannot apportion the gain between storage and the coordinator.

The coordinator counts completed peer read, partial and ticket-verification request and response bodies. Local reads, transport headers, TLS, abandoned calls and replication are excluded. Different placements change the proportion read locally. Compare versions within a row. This does not establish physical network savings between independent machines.

## Why the concentrated layout now fits

The [old in-memory representation](../../engine/crates/hourwing-promql/src/pushdown/codec.rs) kept separate vectors of labels and sparse steps per group. At least one tablet needed 13,325 or more groups. The new [storage accumulator](../../engine/crates/hourwing-cluster/src/runtime/product/partial_rate/extrema.rs) borrows the key from the pinned directory and adds pages of 256 winners. Duplicate keys update earlier pages. The index, pages and conservative size of the complete encoded result must fit together. No page is published separately.

The existing binary format and read tickets are unchanged. The [merger](../../engine/crates/hourwing-promql/src/pushdown/merge.rs) retains frame reservations, borrows dictionary strings and folds groups by full label text in tablet order. A malformed record or duplicate key inside a tablet fails validation. Each final output still needs space. The 1 MiB bound applies to the tablet partial. It does not cover scan scratch, all tablets combined or the final HTTP result.

## Whole-query fallback

Two additional four-tablet runs each verified the first query and five repeats. They are correctness checks, excluded from the timing comparison.

| Input | Expected path | Observed |
| --- | --- | --- |
| 65,536 distinct IDs, all members on B | At least one tablet needs 16,384 groups or more. The pages, index and encoded bound exceed the cap | The first attempt declined. All six ordinary results matched, including 393,216 output points in total |
| 53,300 IDs, coordinator on B and two other members on A | An older reader cannot fit the expanded result. Discard every staged partial | The first attempt declined. All six ordinary results matched, including 319,800 output points in total |

Each tablet still performs one pinned read. The planner can remember a decline, never a prefix of the answer. The cutoff depends on key lengths and skew. Neither of these series counts defines a capacity limit.

## Frozen demo history

The [retained demo interval](2026-12-16-window-planner.md#frozen-demo-history) contains 16,590 samples from 1,954 synthetic edge-latency series. Each isolated RF=2 cluster imported the same millisecond timestamps through a write gateway and re-exported them through a separate read gateway. Three storage processes held 32 tablets. The live service received no benchmark requests. The fixed query covered 15 minutes. Each five-minute moving window advanced by six seconds. The first request of each shape was verified separately. Each run then measured 100 requests and used nearest-rank p99.

| Shape | First ms | P50 ms | P99 ms | Peer bytes/query |
| --- | ---: | ---: | ---: | ---: |
| Fixed, 1,954 IDs | 18.851 → 18.440 | 18.689 → 14.813 | 36.758 → 29.499 | 90,855 → 90,855 |
| Moving, 1,954 IDs | 10.157 → 7.682 | 13.271 → 11.471 | 24.784 → 29.802 | 90,855 → 90,855 |
| Fixed, 3 groups | 7.811 → 11.005 | 8.247 → 8.949 | 15.253 → 17.104 | 3,209 → 3,212 |
| Moving, 3 groups | 7.073 → 9.029 | 6.484 → 7.242 | 13.737 → 16.380 | 3,215 → 3,214 |
| Fixed, one ID | 4.131 → 4.794 | 2.727 → 2.373 | 6.112 → 6.332 | 3,761 → 3,761 |
| Moving, one ID | 2.858 → 4.104 | 3.261 → 3.579 | 8.349 → 8.446 | 3,615 → 3,615 |

Both versions already fit the per-ID result. For that shape P50 improved in both windows, but P99 fell 19.7% on the fixed window and rose 20.2% on the moving window. The three-group control uses two grouping labels, outside the new representation. The single-ID control uses ordinary reads in the timed phase. Both controls also showed worse p99. Shared-host variation and the short sample make attribution difficult.

### Longer moving-window recheck

Because moving-window p99 rose in the main run, we reversed the build order to B, A, A, B, B, A. Each fresh cluster ran the three-group shape followed by the per-ID shape. For each, the [history probe](../../bench/product-path/window-history.py) supplied the same 101 reference answers. We precomputed them, measured the first request separately and repeated the 100 advancing steps five times. CPU times include the first request, counter reads and background work divided by 501.

| Output | P50 ms | P99 ms | Storage CPU ms/query | Query gateway CPU ms/query |
| --- | ---: | ---: | ---: | ---: |
| 1,954 IDs | 16.078 → 11.379 | 32.167 → 26.041 | 11.437 → 7.924 | 6.028 → 4.631 |
| 3 groups | 7.392 → 5.566 | 16.348 → 18.610 | 6.168 → 5.928 | 1.317 → 1.297 |

The per-ID p99 fell in all three longer pairs, with a median reduction of 19.0%. The shorter test and the recheck disagree on tail direction. Report both. Three-group p99 rose in all three longer pairs, with a median increase of 13.8%. The control keeps the original multi-label execution. Measure queueing and the slowest member before attributing this change to a particular operation.

## Verification and limits

The 30 comparison runs and two fallback controls checked 9,792 responses and 16,004,454 output points, including first requests. There were no failed runs, result mismatches or query memory rejections. The [workspace checks](../../tools/check.sh) passed formatting, Clippy and 1,276 tests. The ignored churn test passed separately. The [Prometheus 3.16.0 replay](../../engine/bench/promql/README.md) passed 2,434 directives, 23,312 checks and all 13 commitment groups. The [product tests](../../engine/crates/hourwing/tests/tablet_product/scale.rs) cover distributed windows over shifted bounds, stale markers and omitted grouping labels. Unit tests exercise updates across 14,000 distinct keys, malformed frames, mixed encoders, repeated keys, signed zero and reservation release.

The host had at least 8,610 MiB of available RAM and 19,917 MiB of free test disk in the resource samples. The low-priority test group recorded CPU throttling in 16 of 32 runs, including setup. No new concurrent ingest benchmark or multi-host capacity test was performed. The results apply to one grouping label, instant float extrema and the measured inputs. Other aggregations, longer labels, more skew and multiple steps require separate controls. Release gates and default placement are unchanged.

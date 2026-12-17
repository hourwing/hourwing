# Compact window replies and node-level merging

[Execution design](../design-proposals/distributed-query-execution.md#co-located-extrema) · [Reproduction](../../bench/product-path/README.md#compare-compact-window-replies) · [Per-run data and control patch](2026-12-16-node-windows.json)

**Returning many distinct maxima got faster. Returning three groups took less transfer but sometimes longer.** On the same 15 minutes of demo history, returning all 1,954 IDs reduced peer body bytes by 86.1% and p99 by 44.5%. For three groups, fixed-window p99 increased even in a longer run with the binary order reversed. Do not use the byte count alone to choose a plan.

## Versions and method

| Build | Binary SHA-256 prefix | Role |
| --- | --- | --- |
| Demo `9773db2` | `b0d951725e0b` | Source of the previously frozen sample and reference answers |
| A | `653ec7e44b8b` | [Previous feedback planner](2026-12-16-window-planner.md), including storage windows |
| B | `544d1aec5c83` | Dimension hints, compact partials, same-owner batches, extrema merging and response encoding |

Both measured builds include working changes on `2df524ac17ec`. The [record](2026-12-16-node-windows.json) identifies the binaries, source manifests and all eight changed Rust paths. In a separate copy of B, applying `reverse_control_patch` reproduces the 296 control inputs including the test sources. The comparison used Rust 1.88.0, locked dependencies and the optimized test profile, with debug symbols and incremental compilation disabled.

All runs shared one four-vCPU Linux host with the running demo. The test group including the client had a 1.5-core limit, low priority, 4 GiB maximum memory and no swap. Each temporary server had a 512 MiB target. No timed query, write or binary update went to the running service. Each workload used fresh RF=2 clusters in order A, B, B, A, A, B unless stated otherwise.

Tables show A → B and the median of three run-level statistics. Times are milliseconds. The first request per shape is separate from the next 100 unless stated otherwise. It can benefit from other shapes that already ran. The client times the HTTP response and checks labels, timestamps and values after timing. P99 uses nearest rank. Peer bytes sum completed read, partial and ticket-verification RPC bodies at the coordinator. They exclude local reads, TLS, headers, abandoned calls and replication. Concurrent writers can add verification traffic.

## Frozen demo history

The [original capture](2026-12-16-window-planner.md#frozen-demo-history) contains 16,590 points over 1,954 synthetic edge-latency series ending at 07:04:12 UTC on December 16. Both versions loaded the same millisecond samples through a write gateway. A separate query gateway reproduced the export digest before timing. Three storage processes, 32 tablets and the two gateways reproduce the role split. The temporary clusters do not reproduce the original disks, compaction state or background writes.

| Window and output | First | P50 | P99 | Peer bytes per query |
| --- | ---: | ---: | ---: | ---: |
| Fixed 15 min, 3 groups | 9.835 → 8.595 | 6.880 → 7.828 | 12.344 → 17.866 | 5,404 → 3,212 |
| Fixed 15 min, 1,954 IDs | 27.934 → 18.095 | 38.146 → 16.231 | 57.387 → 31.875 | 653,172 → 90,855 |
| Fixed 15 min, one ID | 2.996 → 3.267 | 2.303 → 1.677 | 5.564 → 3.214 | 3,761 → 3,761 |
| Moving 5 min, 3 groups | 11.085 → 12.284 | 8.131 → 8.430 | 15.387 → 22.879 | 5,407 → 3,215 |
| Moving 5 min, 1,954 IDs | 33.179 → 15.497 | 32.679 → 15.079 | 52.255 → 38.795 | 341,330 → 90,855 |
| Moving 5 min, one ID | 4.009 → 3.976 | 2.767 → 2.727 | 6.531 → 7.380 | 3,615 → 3,615 |

Moving evaluations advanced six seconds at a time. The independent oracle saw 7, 42 and 5 distinct answers for the three shapes respectively. Every version and repetition matched those answer sequences.

- **Per-ID maxima.** A declined the first request and used ordinary reads. B returned one compact state per ID without moving all its samples. B batched 600 replies involving multiple tablets per window type over the three timed runs. None needed to combine matching keys. The improvements include the coordinator and HTTP changes.
- **First lookup of one ID.** The preceding per-ID query taught B that this dimension had many values. On the fixed interval, the first equality tried ordinary reads in all three B runs. Its first latency still rose 9.0%. On the moving interval the previous per-ID sequence had advanced beyond the first lookup's window. The hint was ineligible, so the first lookup started on storage. A completely unseen dimension also starts there.
- **Three groups.** All 600 multi-tablet batches per window type in B combined aligned keys. Body bytes fell about 41%. Both versions produced full results, but the main run showed worse p99 for B in both cases.

### Small-result recheck

We reversed the order to B, A, A, B, B, A. Each fresh cluster ran only the three-group query. It evaluated one fixed request and 500 repeats, then one moving request and five cycles of 100 advancing evaluations. Storage and query gateway CPU include the first request, metric reads and background work, divided by 501. The write gateway is excluded.

| Window | P50 | P99 | Storage CPU ms/query | Query gateway CPU ms/query |
| --- | ---: | ---: | ---: | ---: |
| Fixed | 7.182 → 7.812 | 16.661 → 20.601 | 6.946 → 6.846 | 1.537 → 1.317 |
| Moving | 6.988 → 6.233 | 17.210 → 17.163 | 6.307 → 6.108 | 1.517 → 1.218 |

Fixed p99 rose in all three pairs. The 23.6% median increase persisted despite lower CPU. The moving p99 regression did not repeat at this sample size. The measurements cannot separate host scheduling from time waiting for the slowest member or the effects of processing several tablets under one call. Keep the single-tablet path as a control and measure queue time and completion skew before expanding node merging.

## Synthetic controls

The [window probe](../../bench/product-path/storage-windows.py) starts three combined processes with eight tablets and a four-tablet scope. Of 8,192 series with 12 points each, 6,528 match the production filter. The one-minute selector has a negative 59,999 ms offset. The range query returns 64 groups at six evaluation times. CPU is the sum over servers for the timed phase divided by 100.

| Shape | First | P50 | P99 | Peer bytes per query | CPU ms/query |
| --- | ---: | ---: | ---: | ---: | ---: |
| Instant, 64 groups | 27.627 → 24.619 | 24.953 → 20.852 | 37.890 → 31.718 | 7,430 → 3,924 | 28.5 → 26.3 |
| Range, 64 groups | 35.707 → 27.946 | 36.047 → 35.564 | 50.597 → 53.934 | 17,593 → 8,136 | 43.0 → 41.7 |
| Instant, 6,528 IDs | 133.543 → 38.300 | 115.507 → 40.605 | 145.285 → 64.991 | 406,962 → 61,593 | 119.7 → 46.4 |
| Instant, one ID | 2.155 → 1.859 | 1.288 → 1.415 | 3.462 → 6.212 | 692 → 692 | 1.0 → 1.1 |

No multi-tablet remote batches were recorded on this placement. The per-ID route still saved 84.9% of body bytes. The one-ID route used the dimension hint on all three first requests. Its warm p99 rose by 2.750 ms with unchanged peer bytes.

## Returning 53,300 groups

Each run loaded 639,600 points across 53,300 series on a 32-tablet, three-process cluster. The selector includes both environments and returns one ID and one maximum per series. Each run verified the exact number of tablets with committed writes on **both** replicas. The scope occupied either 32 or four tablets. No cluster default changed.

Each build ran three trials of one first query and ten timed queries per placement. The maximum column is the median of three sample maxima. Ten observations cannot support a tail claim. CPU is summed server time per timed query. RSS is the sum at phase end in MiB.

| Scope width | First | P50 | Sample max | Peer bytes per query | CPU ms/query | End RSS |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 32 of 32 | 1,348.297 → 335.239 | 1,188.619 → 315.161 | 1,297.126 → 377.366 | 8,855,295 → 1,338,813 | 1,317 → 439 | 237.758 → 170.250 |
| 4 of 32 | 1,277.811 → 836.428 | 1,275.834 → 686.279 | 1,390.832 → 770.012 | 6,734,530 → 6,734,530 | 1,432 → 820 | 240.352 → 199.266 |

With 32 tablets, B stayed on storage for all 33 requests. P50 fell 73.5% and completed peer body bytes fell 84.9%. Keys differed across tablets. Compact replies saved transfer without combining distinct outputs.

With four tablets, at least one tablet had 13,325 or more distinct groups. The [expanded partial](../../engine/crates/hourwing-promql/src/pushdown/codec.rs) exceeds the 1 MiB per-tablet limit even before counting all step states. Both builds declined on the first request and learned to use ordinary reads. P50 still fell 46.2% and CPU per query fell 42.7%. The coordinator can use the new merger on locally computed partials, and both paths use the new HTTP encoder. This experiment did not isolate those two changes. It showed no meaningful transfer reduction on the concentrated route.

An earlier pilot used only the tenant in the placement key. That left the workload at width four. The results matched the expected output, but the assertion requiring storage execution failed. The corrected [probe](../../bench/product-path/storage-windows.py) sets the complete tenant and product key, checks actual placement and retains the concentrated case as a control. The pilot is excluded.

## Mixed traffic on separate metrics

The same three processes received a scheduled 64-point write every 50 ms, first alone and then with one range query every 100 ms. All 153,600 write points across the six runs were read back through another coordinator. Durations include lateness from scheduled arrival.

| Work | Query P50 | Query P99 | Write P50 | Write P99 | Acknowledged samples/s |
| --- | ---: | ---: | ---: | ---: | ---: |
| Writes alone | — | — | 10.976 → 10.797 | 21.779 → 23.050 | 1,285.09 → 1,284.78 |
| Writes and range reads | 38.890 → 36.752 | 60.511 → 54.503 | 15.307 → 14.089 | 35.303 → 36.739 | 1,285.27 → 1,284.60 |

Mixed query p99 fell 9.9%, while mixed write p99 rose 4.1%. Even the write-only control had a 5.8% p99 increase. The rate divides 12,800 points by the time from the first scheduled write to the final acknowledgement. It can slightly exceed the offered 1,280 samples/s. This test does not measure saturation or attribute the whole change in write latency to query execution.

## Rolling alerts on the metric being written

The [fresh-data probe](../../bench/product-path/window-fresh.py) starts separate write-only and mixed clusters for each run. The second pair reverses the phase order. The three storage processes and two gateways follow the demo layout. This test uses generated data. It can advance the value in every group and detect a stale, missing or future point.

Each phase seeds 8,192 series. A writer advances 64 series by one second of event time every 50 ms of wall time. Each alert computes a five-minute maximum over 6,528 matching series and returns 64 groups. The read gateway evaluates the acknowledged odd tick while the next even write is due. All earlier acknowledgements arrived by the scheduled read. Later timestamps must stay out of the result even if the writer finishes first.

| Work | Scheduled query P50 | Scheduled query P99 | HTTP P99 | Write P50 | Write P99 | Acknowledged samples/s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Fresh control | — | — | — | 12.118 → 11.953 | 26.974 → 27.955 | 1,285.04 → 1,284.59 |
| Fresh alerts | 23.172 → 21.936 | 43.762 → 46.524 | 43.647 → 46.424 | 15.553 → 14.883 | 35.326 → 32.649 | 1,284.54 → 1,283.16 |

All 600 evaluations, including the first in each run, met the probe's 100 ms deadline. All 38,400 output points matched. Exports verified the 153,600 new points across both phases. The read gateway recorded 29,597 → 8,911 peer body bytes per evaluation and 600 node merges in the three B runs. Scheduled query p50 fell 5.3%, but p99 rose 6.3% and was higher for B in each pair. Mixed write p99 fell 7.6% in the median run and improved in only one of the three pairs. The separate-metric result went in the opposite direction. These observations do not establish writer isolation.

## Coverage and limits

Across 42 measured runs, the probes checked 13,410 responses including first requests, 13,925,898 output points and 307,200 mixed or control write points. The measured phases reported no failed requests, query memory rejections or output mismatches. A separate compatibility run used B on the coordinator and A on the other two members. All five timed instant and all five range reductions still used per-tablet storage aggregation. The near-unique result returned complete ordinary reads. Pilots and compatibility checks are excluded from the timed tables.

The [workspace checks](../../tools/check.sh) passed formatting, Clippy and 1,273 tests. The one ignored churn test passed separately. Targeted checks included the [cross-node comparisons](../../engine/crates/hourwing/tests/tablet_product/scale.rs), bounded frame decoding, dictionary order, duplicate groups, signed zero and budget release. The [Prometheus 3.16.0 replay](../../engine/bench/promql/README.md) passed 2,434 of 2,434 directives, all 23,312 generated checks and 13 commitment groups. The corpus runs through the tablet-cluster harness. The product probes above exercise the distributed route directly.

The host retained at least 8,609 MiB of available RAM and 20,324 MiB of free test volume space in the resource samples. Every 53,300-group trial recorded CPU throttling in the test group, including setup. Load and scheduling varied across trials. Only the retained sample and reference answers came from the demo. This shared-host experiment cannot establish independent-host network savings, sustainable ingestion, production deadlines, failover behavior or a comparison with VictoriaMetrics. The release gates are unchanged.

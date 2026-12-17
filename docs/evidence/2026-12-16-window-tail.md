# Small grouped windows on a shared host

[Design](../design-proposals/distributed-query-execution.md#latency-of-small-grouped-results) · [History replay](../../bench/product-path/README.md#replay-a-fixed-slice-from-a-running-cluster-window-historypy) · [Measurements and reverse patch](2026-12-16-window-tail.json)

**Moving three-group p99 fell 34.1%, from 19.423 to 12.805 ms.** All three 500-request pairs improved. Storage CPU per query fell 22.3%, gateway CPU fell 24.6%, and completed peer body bytes stayed at 3,217 per query. The two changes shipped together in the test build. Their individual contributions remain unmeasured.

## Matched builds and inputs

| Version | Binary SHA-256 prefix | Contents |
| --- | --- | --- |
| A | `010973c708c9` | [Paged single-label extrema](2026-12-16-paged-extrema.md), including the previous planner and node batching |
| B | `d57a53c6bcc0` | A plus pooled dispatch, direct projected extrema and borrowed group lookups |

Both uninstrumented Linux x86-64 executables used Rust 1.88.0 and the test profile with optimization level 1, no debug symbols and no incremental compilation. A was the retained executable. Applying the reverse patch in the JSON to B reproduced all 298 input hashes for A. Neither build is the bare Git HEAD. The seven changed Rust inputs include regression tests.

The same shared four-core Guangzhou host ran one isolated RF=2 cluster at a time. Three storage processes held 32 tablets, four serving this scope. Separate write and query gateways imported and read the [frozen interval](2026-12-16-window-planner.md#frozen-demo-history) from demo build `9773db2`. The existing service stayed online. The test group had 150% CPU quota, weight 40, nice 7, 4 GiB memory limit and no swap. Each process targeted 512 MiB.

Each fresh cluster imported the same 15 minutes of synthetic edge latency history, 16,590 samples in 1,954 series. The re-export had to match the original row digest including millisecond timestamps. Fixed requests used the full interval. Moving requests advanced a five-minute window by six seconds. Every answer was checked against a reference derived directly from the samples. The original three fixed references also matched the running source when captured. No historical data or private label values are included here.

## Moving-window recheck

Version order was B, A, A, B, B, A. Each cluster ran the three-group shape followed by the per-ID shape. Per shape the [probe](../../bench/product-path/window-history.py) precomputed 101 reference answers, verified the first separately and repeated the following 100 steps five times. Each row shows A → B, taking the median of three run-level statistics. P99 is nearest rank within a run. CPU includes the first response, counter reads and background work divided by 501. Storage CPU sums all three owners.

| Output | P50 ms | P99 ms | Storage CPU ms/query | Query gateway CPU ms/query |
| --- | ---: | ---: | ---: | ---: |
| 3 groups | 7.647 → 5.415 | 19.423 → 12.805 | 6.168 → 4.790 | 1.297 → 0.978 |
| 1,954 IDs | 11.663 → 10.764 | 26.731 → 21.381 | 7.984 → 7.884 | 4.850 → 4.172 |

| Pair | Order | 3 groups p99 ms, A → B | 1,954 IDs p99 ms, A → B |
| --- | --- | ---: | ---: |
| 1 | B then A | 19.514 → 11.545 | 26.731 → 20.932 |
| 2 | A then B | 19.423 → 12.805 | 27.992 → 22.557 |
| 3 | B then A | 17.694 → 12.818 | 23.196 → 21.381 |

Both shapes completed every measured request on storage without ordinary reads. The per-ID shape keeps the one-label page representation and exercises the new dispatch. Its completed peer body size remained 90,855 bytes. Counts cover completed partial, raw and verification request and response bodies. They exclude TLS, transport headers, replication and abandoned calls.

## Short comparison

The complementary order was A, B, B, A, A, B. Each fresh cluster checked a separate first request followed by 100 timed calls per shape. Latency includes the client reading the entire HTTP body and excludes reference checks. These figures use new A runs, so they can differ from the previous report.

| Shape | First ms | P50 ms | P99 ms | Peer bytes/query |
| --- | ---: | ---: | ---: | ---: |
| Fixed, 3 groups | 10.015 → 7.827 | 9.1585 → 6.938 | 16.271 → 15.511 | 3,211 → 3,211 |
| Fixed, 1,954 IDs | 14.335 → 12.371 | 13.7195 → 13.3415 | 26.147 → 23.798 | 90,855 → 90,855 |
| Fixed, one ID | 3.089 → 2.567 | 2.6295 → 2.6715 | 6.133 → 6.522 | 3,761 → 3,761 |
| Moving, 3 groups | 6.536 → 4.575 | 6.9355 → 6.474 | 16.155 → 12.819 | 3,215 → 3,214 |
| Moving, 1,954 IDs | 14.011 → 9.441 | 10.6075 → 11.2215 | 20.436 → 22.465 | 90,855 → 90,855 |
| Moving, one ID | 3.024 → 3.898 | 3.522 → 2.8585 | 8.247 → 6.789 | 3,615 → 3,615 |

The short moving per-ID p99 rose 9.9% even though the longer run improved in all three pairs. The fixed single-ID p99 rose 6.3%. The first moving single-ID request also took 28.9% longer. A first request has only one observation per cluster. The timed single-ID requests used ordinary reads.

## Additional 500-request controls

We repeated the full 15-minute queries after seeing the fixed single-ID regression in the short comparison. Each fresh cluster measured three groups, then all IDs, then one ID. A separate run measured a single ID alone on moving windows. Both series of runs used B, A, A, B, B, A. A final check ran just the fixed ID in a fresh cluster in the opposite order, A, B, B, A, A, B. All rows exclude the first request from the percentiles.

| Window and shape | P50 ms | P99 ms | Storage CPU ms/query | Query gateway CPU ms/query |
| --- | ---: | ---: | ---: | ---: |
| 15 minutes, 3 groups | 6.8255 → 5.7675 | 13.852 → 11.565 | 6.587 → 5.250 | 1.297 → 0.958 |
| 15 minutes, 1,954 IDs | 12.3085 → 11.175 | 23.522 → 21.805 | 8.403 → 8.443 | 4.770 → 4.291 |
| 15 minutes, one ID | 2.048 → 2.627 | 6.194 → 7.074 | 1.078 → 1.178 | 1.078 → 1.118 |
| 15 minutes, one ID alone | 2.5195 → 2.265 | 7.312 → 6.588 | 1.218 → 1.178 | 1.098 → 1.078 |
| Moving, one ID alone | 1.6455 → 1.629 | 4.734 → 5.143 | 1.098 → 1.038 | 1.038 → 1.018 |

Fixed three-group p99 improved in each pair. **One ID after the two broader queries regressed in all three pairs** (6.634 → 6.995, 3.826 → 7.074 and 6.194 → 7.528 ms). The median increased 14.2%. In isolation the fixed median fell 9.9%, with two pairs improving. All timed fixed single-ID calls used ordinary reads in both versions. The isolated moving single-ID p99 rose 8.6% by median, with two pairs improving and one slower. In that trial both builds pushed four of 500 timed requests per run and used the ordinary path for the rest.

The sequence and start order both changed in the isolated fixed control, and host activity was uncontrolled. The measurements do not establish that an earlier broad query caused the difference. A follow-up should vary predecessor shape independently of build order and measure scheduling on the ordinary read path.

## What delayed the three-group response

The [previous longer recheck](2026-12-16-paged-extrema.md#longer-moving-window-recheck) showed the three-group p99 rising from 16.348 to 18.610 ms. That query groups by two labels. The previous single-label page layout never handles it.

A diagnostic build of the later revision recorded timestamps at dispatch, worker entry and exit, storage entry, pin, scan preparation, evaluation, local folding, coordinator merge, encoding and final verification. It sampled Linux thread CPU and runnable delay from `/proc/thread-self/schedstat`. Requests were serial. Each client interval was matched to the gateway events and both storage owners. Follow the owner that finished last. Summing concurrent owners would overstate the critical path.

The three-group expression was `max by (region, service) (max_over_time(metric{key="value"}[5m]))` with names substituted for publication. Each phase excluded one first query. The moving phase repeated 100 six-second advances 15 times. The fixed control repeated the initial five-minute window 500 times. Both reread the samples. Exact reuse in this baseline is limited to the instant rate path.

| Stage in the batched moving trial | Median of 1,500 requests, ms | Mean of the slowest 15 HTTP requests, ms |
| --- | ---: | ---: |
| HTTP end to end | 9.163 | 22.172 |
| Dispatch through all workers returning | 6.911 | 16.984 |
| Dispatch to entry on the last owner | 0.837 | 4.649 |
| Last owner, elapsed | 4.252 | 11.693 |
| Last owner, on CPU | 2.856 | 3.084 |
| Last owner, runnable but waiting for CPU | 1.015 | 7.988 |
| Last owner, CPU between scan preparation and evaluation completion | 1.984 | 2.111 |
| Coordinator merge | 0.064 | 0.079 |
| HTTP encoding before verification | 0.034 | 0.039 |
| Final ticket checks, including peer waits | 0.566 | 2.950 |

Rows overlap. The evaluation interval is inside owner CPU. The dispatch interval includes scheduling, transport and waiting for replies. Thread accounting is sampled, with coarse updates on short intervals. The run queue explains much of the observed tail. Merging three results took little time. No CPU quota throttling occurred during the 1,500 measured calls. Time to enter a peer and the second round of verification were also higher on slow requests. The trace does not isolate each hop of those waits.

For a same-binary control, the temporary diagnostic switched to per-tablet RPCs in a new cluster, keeping the resource limits and references. Moving p99 was **20.637 ms batched and 21.743 ms per tablet**. The fixed five-minute control was 20.090 and 19.404 ms respectively. Ten moving requests in the per-tablet control overlapped quota throttling. Neither method removed the tail. Within the batched run alone, 100-request block p99 ranged from 11.3 to 23.9 ms. These measurements explain the slow requests we captured. They cannot establish the cause of the exact difference between two earlier builds on a shared machine.

## What changed

- [Dispatch](../../engine/crates/hourwing-cluster/src/runtime/product/partial_rate.rs) runs one owner inline and reuses the existing RPC pool for the others. All owners share the original snapshot, deadline and memory reservations. An unavailable peer can still invalidate the whole attempt.
- [Projected extrema](../../engine/crates/hourwing-promql/src/pushdown/tablet.rs) use the filtered, origin-resolved float pairs directly. Each series contributes its own extremum first, including for mixed min/max operations. A repeated key needs no temporary owned lookup vector. The single-label page path and the ordinary evaluator remain available.
- Each tablet still pays the row, series and label costs. Authorization, coverage, origin resolution, reply format, lease checks and final verification are unchanged. No result cache, scheduling priority change or extra query budget was used.

## Verification and limits

The 36 uninstrumented runs checked **24,678 HTTP answers and 14,147,598 output points**, including first requests. No answer mismatch or measured run failure occurred. Diagnostic timing runs are excluded from those totals. Eleven of the 36 runs recorded at least one cgroup throttle event during the whole process lifetime, including loading and teardown. No run was discarded. The full repository check passed 1,277 tests with one ignored case, then that case passed separately. The Prometheus 3.16.0 replay passed 2,434 directives and 23,312 checks across all 13 audited groups.

This is a same-host comparison while the demo remained live. Reimport reproduces the visible input and serving roles. Physical data layout, production arrival rates, concurrent ingest, failover and independent-host network costs remain untested here. No comparison with VictoriaMetrics or release-gate decision follows from this run.

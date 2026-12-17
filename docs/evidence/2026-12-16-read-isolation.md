# Sharing one gateway between point lookups and large queries

[Scheduling design](../design-proposals/distributed-query-execution.md#sharing-query-slots) · [Replay instructions](../../bench/product-path/README.md#measure-interference-on-one-query-gateway) · [Measurements and reverse patch](2026-12-16-read-isolation.json)

**With four competing large readers, point p99 fell from 58.490 to 40.839 ms.** It improved in all three pairs. Median large-query throughput increased 4.0% in that mix. For synchronized bursts, point p99 fell 27.4%, while large-query p99 rose 2.8%. A remaining gap separates concurrent queries from the 5.932 ms idle point p99.

## Why separate the workloads

The [previous fixed-window control](2026-12-16-window-tail.md#additional-500-request-controls) found a higher one-ID p99 after broad queries and a lower one when tested separately. Those measurements used separate clusters and different run orders. They did not measure the cost of sharing a queue with outstanding large requests.

At a 512 MiB process target the gateway has two PromQL execution permits, and each storage process has one peer read permit. When four large requests arrive first, two can execute while two wait. With FIFO, later lookups have to wait behind both queued requests. On the new [gateway](../../engine/crates/hourwing-cluster/src/http_server/query_slots.rs), the next two releases can go to known short lookups. The following release goes to the oldest live waiter. The same execution permits remain held through the blocking worker and response lifetime.

This change affects the waiting order on one gateway. It cannot interrupt the two requests that already hold permits, prioritize storage reads on a different machine or remove the effect of sharing CPU and memory bandwidth. A single client with an idle queue has no earlier request to pass.

## Controls and paired runs

The [probe](../../bench/product-path/window-isolation.py) uses the same 15-minute snapshot as the [previous comparison](2026-12-16-window-tail.md). It contains 16,590 gauge samples across 1,954 series from the running demo's synthetic history. Each run reimported the original millisecond timestamps through a separate writer and verified the row digest by exporting through the reader. The query gateway served all competing requests. No benchmark client addressed the online service.

The three shapes share the metric, initial filter and interval. The wide request groups by identity and returns 1,954 results in 159,453 bytes. A second broad scan groups by two labels and returns three results in 331 bytes. The point query adds an exact identity filter and returns one result in 151 bytes. Each shape was first compared with a reference computed directly from the frozen samples. A byte-identical SHA-256 match against that verified body checks repeats. Different byte representations require a full comparison of labels, multiplicity, timestamps and values.

| Phase | Requests per fresh cluster | What it measures |
| --- | ---: | --- |
| Alone | 500 point | Warm point lookups before sustained broad work |
| Serial predecessor | 500 three-group, then 500 wide | One request at a time, no overlap |
| After | 500 point | Same gateway and query after both predecessor blocks complete |
| Bulk | 250 waves of four wide | Capacity without point traffic |
| Burst | 250 waves of four wide plus two point | Start four clients together, submit two point lookups about 2 ms later, then await all six |
| Steady | Four wide clients and one point client, 500 calls each | Closed loop without think time. All clients start together and finish their assigned work |

The first three phases always ran in table order. Pair 2 reversed the last three phases for both binaries. All tests used new cluster directories, the same three storage and two gateway roles, 32 tablets, RF=2 and a four-tablet scope on one shared four-core host in Guangzhou. Limits per test group were 150% CPU, weight 40, nice 7, 4 GiB memory and zero swap. The continuing demo and host scheduling were outside the experiment's control.

Use nearest-rank p99 within each phase and take the median of three run statistics. Latency includes the full HTTP read. Verification after reading the body is excluded from the individual request latency and included in phase duration. Throughput divides completed large calls by the full phase duration including client pacing. It measures completed work with this mix of clients. It is not a saturation limit.

## First experiment with scheduling only

The retained baseline was `d57a53c6bcc0`. The first build, `20e05ea65ddf`, changed the gateway queue only. We ran a 24-trial pilot on each build, excluded it from the measurements, then ran three pairs in A, B, B, A, A, B order.

| Condition | Point p99 ms | Wide p99 ms | Wide requests/s |
| --- | ---: | ---: | ---: |
| Alone | 5.094 → 6.298 | — | — |
| After | 5.974 → 6.618 | — | — |
| Bulk | — | 56.907 → 53.171 | 100.135 → 104.557 |
| Burst | 57.891 → 41.411 | 58.511 → 60.154 | 92.278 → 93.614 |
| Steady | 59.198 → 38.709 | 63.867 → 65.628 | 104.289 → 97.969 |

Point p99 fell in all three burst and all three steady pairs. However, wide throughput fell 6.1% under steady contention and both serial point medians increased. There were no priority handoffs in the serial phases. This prompted a second experiment with an uncontended admission path and less work per large storage scan.

## Second experiment with both changes

The final build `e6ba4f65afe2` can take an idle permit without locking the wait queue. Its [single-label storage reader](../../engine/crates/hourwing-cluster/src/runtime/product/partial_rate/extrema.rs) uses the same direct float reducer as the multi-label reader for inner minima and maxima. It no longer constructs the intermediate sample vector and the non-stale copy for those queries. Other functions use the regular step evaluator. Selection, scratch accounting, group bounds, verification and fallback still apply.

We repeated the same A, B, B, A, A, B order against new runs of the original `d57a53c6bcc0` baseline. Compare each build with the corresponding baseline in the same table. Only the first experiment isolates the scheduling change. The second experiment measures the combined effect. Host activity changed between runs.

| Condition | Point p50 ms | Point p99 ms | Wide p99 ms | Wide requests/s |
| --- | ---: | ---: | ---: | ---: |
| Alone | 2.229 → 1.789 | 8.302 → 5.932 | — | — |
| After | 2.116 → 1.970 | 6.666 → 6.489 | — | — |
| Bulk | — | — | 51.155 → 50.089 | 100.566 → 111.769 |
| Burst | 33.781 → 18.355 | 56.727 → 41.186 | 55.771 → 57.350 | 95.842 → 99.086 |
| Steady | 31.834 → 14.105 | 58.490 → 40.839 | 64.545 → 64.304 | 102.122 → 106.257 |

| Pair | Order | Point p99 after broad reads, ms | Point p99 in bursts, ms | Point p99 in steady mix, ms |
| --- | --- | ---: | ---: | ---: |
| 1 | A then B | 6.671 → 7.228 | 56.727 → 38.428 | 58.490 → 38.609 |
| 2 | B then A | 6.666 → 5.818 | 59.924 → 44.106 | 56.495 → 42.154 |
| 3 | A then B | 4.444 → 6.489 | 54.656 → 41.186 | 63.564 → 40.839 |

- **Overlap.** At least one wide HTTP call was outstanding at the start of all 3,000 burst lookups and 2,997 of the 3,000 steady lookups across both builds. All four were outstanding on 2,927 and 2,945 lookups respectively. These are client intervals. They cannot establish which peer was executing at an instant.
- **Priority.** The final gateway selected a short waiter ahead of large waiters 1,474 times in bursts and 1,495 times in the steady mix across its three runs. There were zero such selections in the other phases. Under steady contention point p50 fell 55.7% and p99 fell 30.2%. The queue still has to wait for a release.
- **Long waits.** Counting individual lookups across all three pairs, 99 of 1,500 baseline burst lookups exceeded 50 ms, compared with zero after the change. Under steady contention the count fell from 83 to one out of 1,500. The same count for wide calls rose from 112 to 140 out of 3,000 in bursts and fell from 912 to 683 out of 6,000 in the steady mix. We chose 50 ms after the runs to describe the tail. It carries no pass criterion.
- **Large-query cost.** In the steady mix each run completed 2,000 wide requests and 500 lookups. Wide throughput improved in all three pairs and wide p99 fell 0.4% by median. In bursts wide throughput rose 3.4% by median with one slower pair. Across all five server processes, CPU per completed request in the steady mix fell from 10.128 to 9.448 ms. This includes background work.
- **No overlap.** After the two broad blocks the point p99 median fell 2.7% but two of three pairs were slower. This does not establish an improvement after the queue drains. Serial p99 also varied between the two sets of baseline runs. Any claim that scheduling alone eliminates interference after earlier queries, across tenants, or at storage would go beyond these results.

## Scope and reproducibility

Each experiment measured 42,000 queries and checked 52,779,000 output points, plus 18 first responses. All 12 measured runs completed with no timeout, rejected query or mismatched answer. The JSON retains the pilot separately, the timed latencies, per-phase counters, actual overlap counts, server CPU and environment samples. All 12 measured test groups recorded some cgroup throttling over their lifetime. Available host memory stayed above 8 GiB and free test space above 19 GiB at the sampled times. No measured run was discarded.

All three Linux x86-64 binaries used Rust 1.88.0, test profile optimization level 1, debug symbols off and incremental compilation off. The baseline includes the prior window work beyond Git HEAD. The JSON includes SHA-256 hashes and the reverse patches for each candidate. The final reverse patch was applied in scratch and verified against all 298 original build inputs. Neither patch changes the RPC protocol, replication, lease rules or configured resource limits.

The final candidate passed nine HTTP tests, 19 window tests and two cross-node storage-window tests. These focused checks include cancellation during handoff, service for older requests, expiry of cost hints and bitwise comparison against the existing extrema evaluator. The full `tools/check.sh` run passed formatting, Clippy and 1,283 tests. The one ignored churn test passed separately. The resulting server matched the measured binary by SHA-256. Replay against Prometheus 3.16.0 passed all 2,434 cases. The audit verified 23,312 checks and all 13 commitment groups.

These are same-host, read-only workload comparisons on a newly imported snapshot. There was no ongoing ingest into the test copies. Repeat on separate hosts with concurrent writes, mixed tenants, cold requests and small replies that require expensive scans before setting a service objective.

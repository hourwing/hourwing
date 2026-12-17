# Consecutive lookups on a busy query gateway

[Design](../design-proposals/distributed-query-execution.md#consecutive-short-requests) · [Replay instructions](../../bench/product-path/README.md#advance-point-lookups-on-frozen-data) · [Measurements](2026-12-17-gateway-turns.json)

**With four wide clients and one point client on the same gateway, steady point p99 fell from 37.637 to 31.900 ms.** Wide throughput grew 3.3%. Advancing the point evaluation time also improved the median of the three p99 values. Interference remains measurable. An isolated point request had a p99 of 4.889 ms, and burst p99 rose with separate gateways.

## Why test consecutive requests

The [storage experiment](2026-12-16-storage-turns.md#paired-measurements) found that at least 493 of every 500 lookups had to enter the gateway queue under sustained traffic. A sequential client can only send its next request once it has received the previous response. The gateway could start another broad scan in that gap. Prioritizing a short request already in the queue cannot help a client that has yet to arrive.

The [dispatcher](../../engine/crates/hourwing-cluster/src/http_server/query_slots.rs) tests a brief hold on one of the existing execution slots. It applies when a known short waiter succeeds with at most 4 KiB, only known large requests are waiting, at least two slots are configured and fewer than two priority selections have occurred since the last normal grant. An eligible short follow-up can claim the held slot within 1 ms. The two-bypass limit still applies. There is no permanent partition, additional worker or shared query result. The storage scheduler from the previous experiment remains enabled in both builds.

## Controls

The control is the measured storage build `216f7180ac2a`, including changes after the Git revision. Each A/B pair reimports the same 15-minute frozen slice from the running demo into new RF=2 processes on the same four-core host in Guangzhou. All 16,590 samples from 1,954 synthetic series keep their original millisecond timestamps. The exported data must match the original digest. There are three storage processes, two gateways, 32 tablets and four tablets for this scope. Each process has a 512 MiB target. The query gateway has two execution slots and each storage node has one peer read slot.

The isolated test group shares a 150% CPU limit, weight 40, nice 7, 4 GiB of memory and no swap with its clients. The live demo runs separately on the same host. The experiment makes no writes to the demo. There is no ingestion during the timed phases.

- **Shared** repeats the previous fixed-interval queries through the four-thread gateway. The wide query returns 1,954 IDs. The point query adds an exact identity filter and returns one result.
- **Moving** uses the same gateway and wide query. Each of the 2,000 timed point lookups advances evaluation time by 125 ms, for a total of 250 seconds. The duration and identity are constant. The reference maximum uses only imported points still in the window. No new samples enter from the right. The gateway ignores the instant in its scheduling hint, while a storage hint requires the complete serialized read to match.
- **Split** sends the same fixed-window point lookups to the otherwise idle two-thread import gateway. This removes direct competition for the same HTTP execution slots. The same storage workers and host remain shared.

Within each workload the order is A, B, B, A, A, B. Each experiment reruns the control A. Compare each B only to its own paired control. The two candidate binaries ran at different times. The second pair reverses the concurrent phases on both builds. See the [phase definitions](2026-12-16-read-isolation.md#controls-and-paired-runs). Each run includes 500 point lookups alone, 500 three-group and 500 wide requests sequentially, another 500 lookups, 250 four-wide waves, 250 bursts with two lookups following four wide calls by about 2 ms, and a steady mix with four wide clients and one lookup client making 500 calls each.

Latency measures the full HTTP read. The first response of each shape is verified separately. Subsequent responses must match a verified digest or pass full comparison of labels, timestamps, multiplicity and values. Moving lookups use full comparison every time. Checks after the response count toward phase duration and throughput. Compute nearest-rank p99 within each run and compare the medians of three run statistics. Wide throughput divides completed wide requests by the elapsed time of the whole phase. These closed-loop clients perform equal work per run.

## Scheduling only

The first candidate, `521914fd6d8f`, adds the bounded hold and wait counters. For each table the arrow runs from the storage control to the candidate. The second table shows paired point p99 in milliseconds. Holds and reuses sum the three candidate runs. Concurrent lookups count all calls started with at least one wide request outstanding across both builds, out of 3,000.

| Workload | Phase | Point p50 ms | Point p99 ms | Wide p99 ms | Wide calls/s |
| --- | --- | ---: | ---: | ---: | ---: |
| Shared | Alone | 1.893 → 1.829 | 5.811 → 5.721 | — | — |
| Shared | After | 2.038 → 1.851 | 6.253 → 5.796 | — | — |
| Shared | Bulk | — | — | 53.444 → 53.300 | 111.780 → 106.896 |
| Shared | Burst | 18.585 → 17.392 | 38.847 → 35.714 | 55.766 → 54.333 | 100.778 → 99.591 |
| Shared | Steady | 13.812 → 8.153 | 35.359 → 34.161 | 61.626 → 66.719 | 109.853 → 110.005 |
| Moving | Alone | 2.153 → 2.146 | 5.855 → 5.788 | — | — |
| Moving | After | 2.240 → 2.164 | 7.656 → 5.905 | — | — |
| Moving | Bulk | — | — | 51.679 → 53.504 | 110.106 → 106.741 |
| Moving | Burst | 19.116 → 18.354 | 40.555 → 38.640 | 57.459 → 56.550 | 96.418 → 96.436 |
| Moving | Steady | 14.232 → 7.940 | 39.123 → 35.000 | 62.794 → 61.807 | 109.643 → 108.804 |
| Split | Alone | 1.748 → 1.688 | 5.438 → 5.385 | — | — |
| Split | After | 1.799 → 2.372 | 5.298 → 7.051 | — | — |
| Split | Bulk | — | — | 51.270 → 50.945 | 109.329 → 107.135 |
| Split | Burst | 14.498 → 14.498 | 44.920 → 34.470 | 59.042 → 56.280 | 101.489 → 100.711 |
| Split | Steady | 10.232 → 10.418 | 39.823 → 36.372 | 65.332 → 62.589 | 110.209 → 111.730 |

| Workload | Phase | Point p99, pair 1 | Pair 2 | Pair 3 | Holds | Reuses | Concurrent lookups |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Shared | Burst | 33.600 → 37.230 | 41.397 → 35.714 | 38.847 → 33.600 | 664 | 0 | 3000 |
| Shared | Steady | 33.375 → 35.788 | 35.359 → 34.161 | 37.407 → 28.985 | 1273 | 810 | 2996 |
| Moving | Burst | 41.135 → 37.853 | 40.555 → 38.640 | 37.242 → 39.158 | 662 | 0 | 3000 |
| Moving | Steady | 40.923 → 35.000 | 39.123 → 34.223 | 36.106 → 36.556 | 1353 | 766 | 3000 |
| Split | Burst | 35.524 → 35.068 | 44.920 → 34.470 | 45.282 → 33.569 | 0 | 0 | 3000 |
| Split | Steady | 47.370 → 36.047 | 39.823 → 36.421 | 36.051 → 36.372 | 0 | 0 | 2999 |

The fixed-window steady client reclaimed a slot 810 times in 1,500 calls. Another 689 short calls queued for a mean of 5.21 ms. Point p50 fell 41.0%, but p99 fell just 3.4% and rose in one pair. Wide throughput changed by +0.1% while wide p99 rose 8.3%. With moving evaluation times, 766 lookups reclaimed a slot and 733 queued for a mean of 6.05 ms. The corresponding p50 and p99 fell 44.2% and 10.5%.

There were no direct claims during bursts. Both short clients can already be waiting when the first finishes. The split gateway also made no claims, so its latency changes cannot be attributed to reclaiming a slot. For example, its point p99 after sequential wide calls rose from 5.298 to 7.051 ms. Host scheduling, CPU throttling and the order of earlier requests remain potential sources of variation. These controls argue against treating every difference between medians as a scheduling win.

## Scheduling and compact results

The second candidate, `a959126c5`, retains the scheduler and changes how the gateway [returns many groups](../design-proposals/distributed-query-execution.md#returning-many-distinct-groups). The first wide response occupied 159,453 bytes on every run. The coordinator used to construct 1,954 label sets even after identifying all the winners. It now copies the winning keys into a single string and emits the vector without rebuilding those sets. The logical charge is preserved. The storage operations, result count and HTTP representation stay the same.

| Workload | Phase | Point p50 ms | Point p99 ms | Wide p99 ms | Wide calls/s |
| --- | --- | ---: | ---: | ---: | ---: |
| Shared | Alone | 1.849 → 1.663 | 5.434 → 4.889 | — | — |
| Shared | After | 2.130 → 2.203 | 5.950 → 6.216 | — | — |
| Shared | Bulk | — | — | 51.837 → 49.934 | 107.797 → 119.462 |
| Shared | Burst | 19.493 → 17.984 | 39.892 → 38.058 | 58.965 → 55.487 | 96.077 → 101.449 |
| Shared | Steady | 12.835 → 8.064 | 37.637 → 31.900 | 60.213 → 59.627 | 110.795 → 114.467 |
| Moving | Alone | 2.023 → 1.778 | 7.041 → 5.870 | — | — |
| Moving | After | 1.754 → 2.139 | 4.449 → 5.603 | — | — |
| Moving | Bulk | — | — | 49.759 → 49.238 | 112.648 → 115.405 |
| Moving | Burst | 18.849 → 17.933 | 39.293 → 37.960 | 57.537 → 54.882 | 97.894 → 101.497 |
| Moving | Steady | 13.489 → 10.016 | 40.309 → 36.657 | 62.953 → 62.313 | 109.262 → 110.743 |
| Split | Alone | 2.120 → 1.787 | 6.725 → 6.028 | — | — |
| Split | After | 2.091 → 2.215 | 5.775 → 6.229 | — | — |
| Split | Bulk | — | — | 50.323 → 48.863 | 108.625 → 117.527 |
| Split | Burst | 15.700 → 14.381 | 34.184 → 38.446 | 53.398 → 52.991 | 100.116 → 107.905 |
| Split | Steady | 10.153 → 11.353 | 39.027 → 34.872 | 62.268 → 60.741 | 110.897 → 120.501 |

| Workload | Phase | Point p99, pair 1 | Pair 2 | Pair 3 | Holds | Reuses | Concurrent lookups |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Shared | Burst | 36.144 → 39.112 | 39.892 → 37.404 | 41.206 → 38.058 | 709 | 0 | 3000 |
| Shared | Steady | 32.563 → 35.514 | 37.637 → 30.171 | 42.220 → 31.900 | 1342 | 818 | 2997 |
| Moving | Burst | 42.974 → 35.219 | 39.293 → 38.988 | 38.876 → 37.960 | 672 | 0 | 2998 |
| Moving | Steady | 40.818 → 35.287 | 38.957 → 39.218 | 40.309 → 36.657 | 1438 | 767 | 2998 |
| Split | Burst | 34.184 → 37.167 | 34.007 → 38.446 | 40.965 → 38.710 | 0 | 0 | 3000 |
| Split | Steady | 38.563 → 43.863 | 39.027 → 34.872 | 40.148 → 30.603 | 0 | 0 | 2999 |

With the shared gateway and fixed time, steady point p50 fell 37.2% and p99 fell 15.2%. P99 improved in two of the three pairs. At a moving instant, p50 fell 25.7% and p99 fell 9.1%, again with two p99 wins. The number of steady point calls over 30 ms fell in **all six** shared-gateway pairs. Wide throughput increased 3.3% and 1.4% respectively. Wide p99 fell about 1% in both workloads. The small differences in wide p99 are within the observed run-to-run variation.

## Cost and queue measurements

Server CPU is user plus system time across the five server processes divided by completed requests, including both shapes in mixed phases. The 30 and 50 ms cutoffs describe the observed tails and are exploratory. Counts sum all three runs per build. There were 1,500 point calls per mixed phase, 3,000 wide calls in bulk or burst and 6,000 wide calls in steady, per workload and build.

The last two columns are candidate-only dispatch counts and mean wait in milliseconds for calls that queued. Direct claims skip the queue. The storage count covers ordinary peer reads, of which there can be several per HTTP request. These counters do not identify the slowest 1% of calls and their means cannot be added to predict end-to-end p99.

| Workload | Phase | Server CPU ms/call | Point >30 ms | Wide >50 ms | Short grants, mean ms | Storage grants, mean ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Shared | Bulk | 11.100 → 10.250 | — | 55 → 21 | — | — |
| Shared | Burst | 8.207 → 7.613 | 138 → 106 | 191 → 99 | 1495, 11.920 | 1130, 0.857 |
| Shared | Steady | 9.300 → 8.848 | 62 → 26 | 545 → 493 | 681, 5.099 | 1825, 1.195 |
| Moving | Bulk | 10.940 → 10.350 | — | 47 → 17 | — | — |
| Moving | Burst | 8.140 → 7.600 | 156 → 93 | 137 → 87 | 1495, 11.534 | 1003, 1.695 |
| Moving | Steady | 9.364 → 8.836 | 96 → 55 | 661 → 599 | 733, 6.232 | 1309, 3.216 |
| Split | Bulk | 11.120 → 10.240 | — | 41 → 18 | — | — |
| Split | Burst | 8.267 → 7.667 | 40 → 72 | 119 → 65 | — | 5414, 2.884 |
| Split | Steady | 9.440 → 8.820 | 43 → 49 | 563 → 375 | — | 3534, 1.776 |

For equal work, the second candidate used less server CPU in all 27 paired bulk, burst and steady phases and completed sooner in 24. The scheduling-only experiment showed no consistent CPU saving. Even the wide-only control with no short requests used less CPU with compact results. That supports a reduction in the cost of processing wide results. The measurements do not separate the time spent allocating, copying and encoding.

In shared steady traffic, 818 out of 1,500 fixed-window point calls directly claimed a slot. Another 681 queued. Advancing the instant yielded 767 direct claims. There were no claims during bursts or on separate gateways. In particular, the fixed-window burst improved despite zero direct claims. Counting every improvement as a successful short-request handoff would overstate the scheduler's effect.

## Remaining interference

- **Split gateways.** Burst point p99 rose 12.5%. Point calls over 30 ms increased in all three pairs, from 40 to 72 in total, even though the point gateway had no short queue. In steady traffic p99 fell 10.6%, yet p50 rose 11.8% and the count over 30 ms rose from 43 to 49. Faster wide work also changes arrival rates in this closed loop. Compare at fixed offered rates and trace per-request CPU and storage waits before changing priority again.
- **After the wide clients finish.** Point p99 increased in all three workload medians. The largest increase was 4.449 to 5.603 ms with moving instants. This phase had no competing requests and the short reservation could not help. Vary the preceding workload separately from version order.
- **Shared host.** All 36 timed runs experienced some cgroup CPU throttling. The minimum observed available memory was 8,655 MiB and minimum free filesystem space was 19,989 MiB. Three pairs on one host cannot establish a latency guarantee, predict independent hosts or establish isolation under writes. Cold selectors, large scans with small results and slow clients need separate coverage.

## Reproduction and validation

The two experiments each verified 126,000 timed queries with 158,337,000 returned points and 54 separate first responses. There were no measured failures, rejections or timeouts. Two additional pairs of 48-trial pilots checked the moving-window harness and are excluded. An early unit test assumed a nonempty queue before a waiter was present. The fixture was corrected before the first experiment and a separate test covers cancellation of the last waiter.

All three builds use Linux x86-64, Rust 1.88.0 and the test profile with optimization level 1, debug symbols and incremental compilation disabled. The [measurement file](2026-12-17-gateway-turns.json) records source and binary digests, probe digests, per-request times, counter deltas and resource summaries. The private snapshot stays on the test host. The published digest identifies the frozen slice. Use the [harness](../../bench/product-path/README.md#measure-interference-on-one-query-gateway) with an equivalent private snapshot to repeat the method.

The top-level reverse patch converts the measured final source to the control. After that, applying the patch under `scheduling_only` in reverse reconstructs the first candidate. Both reconstructions in scratch matched all 300 input hashes. The first candidate changed three Rust files and the second changed seven relative to the same control.

The final candidate passed 14 gateway, 24 peer RPC, 20 window, two PromQL extrema and two cross-node window tests in targeted runs. The workspace check passed formatting, Clippy and 1,293 tests. The one ignored churn test passed separately. The resulting server digest matched the measured candidate. The Prometheus 3.16.0 replay passed 2,434 of 2,434 directives. The audit verified 23,312 checks across 13 commitment groups. The demo continued to serve the original build and its query gateway returned ready after the experiments.

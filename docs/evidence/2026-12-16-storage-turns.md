# Serving point lookups during storage scans

[Read scheduling](../design-proposals/distributed-query-execution.md#sharing-storage-read-slots) · [Harness](../../bench/product-path/README.md#separate-gateway-queues-while-sharing-storage) · [Measurements](2026-12-16-storage-turns.json)

**The largest repeatable improvement was in typical point latency with separate gateways.** Under four sustained large clients, point p50 fell in all three pairs. The three-run median fell 35.9%. Point p99 fell 8.7% there but rose 5.9% when both workloads shared a gateway. The experiment does not establish a point latency bound.

## What is compared

The control `e6ba4f65afe2` is the [previous gateway and extrema build](2026-12-16-read-isolation.md). It includes priority for short queries at HTTP admission. On the storage processes a batched window holds the only peer read slot from admission through completion of all its tablet scans. A point read arriving during a batch has to wait for that batch and any earlier waiters.

The candidate `216f7180ac2a` can serve a waiting short read between complete operations on that worker. Only a recent successful observation of the same sender and complete read request qualifies. The gateway, wire protocol, memory limits, slot counts, coverage checks and final ticket verification are unchanged. Lookups still perform fresh reads.

Two arrangements distinguish the queues.

- **Split** sends point lookups to the two-thread import gateway once ingest is complete. The four-thread query gateway handles all larger requests. Each has its own pair of PromQL permits. Requests still compete for the same storage workers, host CPU and network stack.
- **Shared** sends all reads to the four-thread query gateway. This repeats the previous arrangement. Even the fastest storage read cannot start while both HTTP permits are occupied.

Compare builds within each arrangement. Moving lookups changes the number of active gateway slots and the number of clients competing for a single storage reader. The difference between arrangements does not identify a single cause.

## Reproduction

Each run started a fresh RF=2 cluster on the same four-core Guangzhou host, with three storage processes, two gateways, 32 tablets, four tablets in the test scope and 512 MiB per process. A test group shared 150% CPU, weight 40, nice 7, 4 GiB of memory and no swap. The running demo remained separate. Its load and host scheduling were uncontrolled.

Both binaries imported the same 15-minute slice of synthetic demo history through the write API, preserving 16,590 samples across 1,954 series and the original millisecond timestamps. Export had to match the frozen digest. There were no ongoing writes to the test copies. The three instant queries returned one ID, three grouped results or 1,954 IDs. Each first reply was checked against a reference computed from the original rows. Each timed call required the same verified response digest or a new comparison of all labels, timestamps and values.

The [phase definitions](2026-12-16-read-isolation.md#controls-and-paired-runs) are unchanged. A run includes 500 point calls alone, 500 of each wider query sequentially, another 500 points, 250 waves of four wide calls, 250 bursts of four wide calls followed about 2 ms later by two point calls, and a sustained phase where four wide clients and one lookup client each make 500 calls without think time. Pair two reverses the three concurrent phases.

All times include reading the HTTP body. Client checks after each response count toward elapsed phase time but are excluded from the individual latency. Compute p99 by nearest rank within each run and report medians of three run statistics. Wide requests per second divide completed wide calls by the duration of the entire phase, including client pacing and the last completion. These are closed-loop workloads with fixed work per client.

## Paired measurements

In each arrangement, A is the retained control and B is the storage change. Build order was A, B, B, A, A, B. Each cell shows the control followed by the candidate. The second table gives individual point p99 values in ms, plus counts accumulated over the three pairs. “Offered” and “served” count candidate tablet RPCs. “Concurrent lookups” counts client calls starting with a wide call still outstanding across both builds, out of 3,000. Each point call can issue up to four reads.

| Gateways | Phase | Point p50 ms | Point p99 ms | Wide p99 ms | Wide calls/s |
| --- | --- | ---: | ---: | ---: | ---: |
| Split | Alone | 1.925 → 1.804 | 5.874 → 6.000 | — | — |
| Split | After | 2.212 → 2.275 | 6.424 → 6.731 | — | — |
| Split | Bulk | — | — | 51.739 → 52.481 | 110.016 → 111.325 |
| Split | Burst | 17.627 → 14.533 | 39.520 → 36.706 | 51.773 → 56.782 | 104.307 → 101.003 |
| Split | Steady | 15.073 → 9.668 | 45.332 → 41.406 | 62.085 → 61.336 | 112.001 → 110.818 |
| Shared | Alone | 2.339 → 1.615 | 6.557 → 5.350 | — | — |
| Shared | After | 2.142 → 2.149 | 5.674 → 6.028 | — | — |
| Shared | Bulk | — | — | 51.250 → 49.943 | 106.881 → 113.767 |
| Shared | Burst | 18.915 → 19.375 | 42.001 → 38.221 | 57.667 → 56.494 | 94.940 → 97.630 |
| Shared | Steady | 13.102 → 12.303 | 38.117 → 40.383 | 60.875 → 61.741 | 107.653 → 112.150 |

| Gateways | Phase | Point p99, pair 1 | Pair 2 | Pair 3 | Offered | Served | Concurrent lookups |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Split | Burst | 39.520 → 35.477 | 40.381 → 43.181 | 37.003 → 36.706 | 5290 | 3381 | 3000 |
| Split | Steady | 43.069 → 41.406 | 47.224 → 31.789 | 45.332 → 46.852 | 3184 | 2356 | 2996 |
| Shared | Burst | 40.902 → 39.298 | 44.319 → 38.221 | 42.001 → 37.707 | 959 | 348 | 3000 |
| Shared | Steady | 34.867 → 40.618 | 38.117 → 32.790 | 41.164 → 40.383 | 1507 | 754 | 2996 |

- **Separate gateways.** Burst point p50 fell 17.6% and sustained point p50 fell 35.9%. All six pairs improved at p50. Point p99 improved in two pairs per mix. Wide throughput fell 3.2% in bursts and 1.1% in the steady mix. Burst wide p99 rose 9.7%. The gateway priority counter stayed at zero under both mixes.
- **Shared gateway.** Burst point p99 fell in all three pairs, down 9.0% by median, but point p50 rose 2.4%. In steady traffic, point p99 improved in two of three pairs, while the median of the three p99 values increased from 38.117 to 40.383 ms. The direction depends on the statistic. Wide throughput rose 2.8% in bursts and 4.2% in the steady mix. During steady traffic, the candidate gateway prioritized 1,492 waiting requests and the storage nodes handled 754 inline reads. A client request and a tablet read are different units.
- **Gateway wait.** On the shared gateway between 2,493 and 2,495 of the 2,500 sustained requests entered the HTTP execution queue per run. Even if every large query queued, at least 493 of 500 lookups queued as well. The counter measures entries, not time spent waiting. A storage turn only helps once the lookup reaches the owner.
- **No overlap.** The point p99 immediately following the serial large reads rose in both arrangements. No storage handoffs occurred in those phases. The remaining delay after completed work needs a separate investigation.

The two primary comparisons covered 84,000 timed requests, 105,558,000 output points and 36 separately verified first responses. No timed trial was excluded. There were no timeouts, rejected queries or mismatched responses. A 24-iteration split-gateway pilot per build is retained separately. Every measured test group encountered some CPU throttling. At the sampled times at least 8,580 MiB of host memory and 20,176 MiB of disk space were available.

## Does CPU throttling coincide with long waits?

We ran a separate three-pair diagnostic on the shared gateway using the same binaries, history and resource limits. Record the test group's Linux `cpu.stat` just outside each timed point lookup. A positive delta in `nr_throttled` means the group recorded throttling during this observation interval. It does not identify the affected process or the duration of a specific query's stall. The measurements include the individual deltas, diagnostic harness patch and digest.

Each run made 500 point lookups alone, then two blocks with four wide clients and one point client making 500 calls each. One block ran continuously. In the other each wide client waited 24 ms between calls. The second pair reversed these blocks. The 33,000 timed calls here are separate from the primary measurements. Each table row includes 1,500 point lookups across three runs. The last column counts those above 30 ms with an increase in the throttle counter. This cutoff describes the observations and has no pass criterion.

| Traffic | Build | Point p50 ms | Point p99 ms | Overlap with wide calls | Throttle count increased | Above 30 ms | Both |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Steady | Control | 13.370 | 36.406 | 1,500 | 113 | 90 | 52 |
| Steady | Candidate | 13.332 | 37.928 | 1,500 | 80 | 64 | 27 |
| Paced | Control | 9.914 | 28.127 | 1,372 | 26 | 25 | 3 |
| Paced | Candidate | 7.080 | 29.458 | 1,241 | 54 | 12 | 7 |

The steady point p99 regression recurred. Of 64 candidate lookups over 30 ms, 37 showed no increase in the throttle counter. Throttling alone cannot account for the observed waits. Longer calls also have more opportunity to overlap a throttled period. Pacing reduced overlap and changed demand. Its results cannot be interpreted as the effect of changing the scheduler at equal offered load.

## Checks and limits

All binaries were Linux x86-64 test builds on Rust 1.88.0 at optimization level 1 with incremental compilation and debug symbols disabled. Four Rust paths changed. Applying the recorded reverse patch in scratch recovered all 299 control input digests. The server after workspace validation matched the candidate used for the comparisons. The evidence includes the input manifests' digests and the probe hashes.

The candidate passed 24 peer RPC tests, 19 window tests and two cross-node storage-window tests. The workspace check passed formatting, Clippy and 1,287 tests. The ignored churn case passed separately. The Prometheus 3.16.0 replay passed all 2,434 cases and the audit verified 23,312 checks across 13 commitment groups.

These measurements cover repeat reads on a single host with a frozen history. They do not establish a cross-tenant latency guarantee or behavior under ongoing writes, cold lookups or separate storage hosts. The next comparison should measure gateway queue duration, storage queue duration and time waiting for CPU separately. Keep the large-query completion rate and its own tail in that comparison.

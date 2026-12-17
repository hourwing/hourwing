# Window placement by observed cost

[Planner design](../design-proposals/distributed-query-execution.md#window-placement-feedback) · [Probes](../../bench/product-path/README.md#storage-side-windows-storage-windowspy) · [Measurements and control patch](2026-12-16-window-planner.json)

**The clearest improvement was repeated single-ID reads.** With the same 15 minutes of demo data on both builds, median latency fell 31.6% and p99 fell 35.1%. Returning all 1,954 IDs avoided a failed dispatch but still required almost all the same data. Its p99 rose 2.0%. A separate synthetic test showed a 7.8% increase in mixed-write p99.

## Frozen demo history

The running demo supplied a synthetic edge-latency gauge and reference answers. The 15-minute interval ended at **2026-12-16 07:04:12 UTC**. Two GET exports bracketed three read-only queries. The exports matched after sorting by full label set and millisecond timestamp. The [probe](../../bench/product-path/window-history.py) independently computed the maxima over the left-open, right-closed interval from 16,590 samples across 1,954 series and verified the three live results. An earlier exploratory interval returned no samples when rechecked. It supplied no timing data.

Each replay started three storage processes with two threads each and two gateways with two and four threads. RF=2, 32 tablets and the role split follow the demo layout. The writer gateway reimported the original timestamps. The other gateway re-exported the full selection and matched its digest before serving any timed requests. The probe checks both replicas on all tablets before and after the run. The demo kept running its existing build and received no benchmark writes or repeated timed load.

Each query computes `max by (…) (max_over_time(…[900s]))` with one exact filter. The grouped query retains two dimensions, the unique query retains the ID, and the selective query adds a fixed ID to the filter. Columns show **existing storage windows → the same windows with feedback**. All times are milliseconds. The first request of each kind is separate from the following 100.

| Query | Outputs | First request | p50 | p99 | Peer body bytes/query |
| --- | ---: | ---: | ---: | ---: | ---: |
| One ID | 1 | 3.796 → 3.943 | 3.620 → 2.4775 | 8.181 → 5.306 | 4,006 → 3,761 |
| Group by ID | 1,954 | 49.837 → 41.207 | 39.5295 → 38.806 | 57.736 → 58.900 | 653,927 → 653,172 |
| Group by two dimensions | 3 | 11.522 → 10.224 | 11.345 → 8.7805 | 21.963 → 15.425 | 5,399.36 → 5,404.98 |

- **One ID.** In each candidate run the first request succeeded on storage. The next request measured an ordinary read and the remaining 99 chose it on estimated bytes. The control sent every request to storage. All three pairs improved on warm p50 and p99.
- **One output per ID.** Each candidate run paid for one declined storage attempt on the first request. All 100 subsequent requests chose ordinary reads directly. The control sent partial requests and then read the raw data every time. Saving 755 bytes out of about 654 kB leaves most of the work in place. Candidate p99 ranged from 47.981 to 65.759 ms.
- **Three groups.** Both builds reduced on storage every time. Their peer bodies were nearly identical. The observed timing difference cannot be attributed to a change in placement.

## Moving windows over the same history

A second replay advanced event time six seconds per request. The first evaluation covered the first five minutes. The 100 timed queries reached the end of the snapshot. Every answer was recomputed from the samples in that specific window. The selector, including the chosen ID, stayed fixed. We compared expected and actual label sets, timestamps, values and multiplicity. The counts of distinct answers below ignore the evaluation timestamp.

| Query | Distinct answers over 101 evaluations | First request | p50 | p99 | Peer body bytes/query |
| --- | ---: | ---: | ---: | ---: | ---: |
| One ID | 5 | 5.465 → 7.131 | 4.830 → 3.8825 | 9.959 → 8.188 | 4,005.90 → 3,615.12 |
| Group by ID | 42 | 40.962 → 35.811 | 34.180 → 29.8675 | 57.238 → 47.966 | 342,084.56 → 341,329.56 |
| Group by two dimensions | 7 | 13.905 → 9.561 | 8.270 → 7.8855 | 19.282 → 19.650 | 5,407.78 → 5,409.54 |

The candidate made the same sequence of decisions as on the fixed interval. Returning all IDs saved 755 bytes per warm query and p99 fell 16.2% in the median run. Its p99 improved in each of the three pairs. The single-ID p99 improved in two pairs but rose from 5.544 to 6.125 ms in the first. Both builds kept the grouped query on storage. Its p99 rose 1.9%.

The two history experiments use different window widths and CPU limits. Compare A to B within one experiment. Advancing historical timestamps does not exercise new arrivals, a real six-second cadence, tip-of-stream visibility or the live cluster's file layout.

## Synthetic controls

The [shifted-window probe](../../bench/product-path/storage-windows.py) used the [earlier fixture](2026-12-16-storage-windows.md), now with 100 timed requests for every query shape. Three fresh all-in-one processes each used one thread, eight tablets in total and a scope spanning four tablets. The filter matched 6,528 of 8,192 series with 12 points each. A one-minute window with `offset -59s999ms` crossed label and time boundaries. The six-step query returned 384 points.

| Isolated query | First request | p50 | p99 | Peer body bytes/query | Total server CPU, ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| One ID | 3.348 → 3.231 | 2.121 → 1.226 | 6.806 → 3.623 | 931 → 692 | 170 → 100 |
| Group by 6,528 IDs | 103.764 → 129.204 | 123.6825 → 117.145 | 166.881 → 147.062 | 407,366 → 406,962 | 12,730 → 12,300 |
| Instant, 64 groups | 26.191 → 29.392 | 22.442 → 23.2635 | 39.538 → 43.207 | 7,430 → 7,430 | 2,800 → 2,750 |
| Six steps, 64 groups | 54.318 → 27.509 | 33.081 → 34.9645 | 51.545 → 48.539 | 17,593 → 17,593 | 3,940 → 4,260 |

For unique output the candidate saved 404 peer body bytes per request, with lower warm p50 and p99 in each pair. The first request still tried storage. Both high-reduction workloads stayed on storage and had exactly equal body counts. Instant p99 rose 9.3% and six-step CPU rose 8.1%. CPU sums user and system time of the three servers for the 100 measured requests. First-request observations have only three samples per build.

### Scheduled writes

Each write phase sent 200 batches of 64 points every 50 ms. The mixed phase also scheduled 100 six-step queries at 100 ms intervals in the same scope on another metric. Time starts at scheduled arrival, including any client backlog. A different coordinator verified all 25,600 write points per trial.

| Workload | Query p99, ms | Write p50, ms | Write p99, ms | Acknowledged samples/s |
| --- | ---: | ---: | ---: | ---: |
| Writes alone | — | 10.8325 → 11.709 | 27.920 → 25.084 | 1,284.90 → 1,284.32 |
| Mixed | 53.816 → 54.631 | 15.670 → 15.6445 | 34.787 → 37.500 | 1,285.12 → 1,284.90 |

Both builds kept up with the offered rate. Mixed-write p99 rose even though the query placement stayed the same. The rate is too low and the run too short to draw conclusions about saturation throughput or the proposed 5% regression budget.

## Build, checks and interpretation

| Role | Revision or SHA-256 prefix | Purpose |
| --- | --- | --- |
| Running demo | `9773db2`, binary `b0d951725e0b` | Read-only source and reference for the frozen interval |
| A, control | `3b3bfd21c84f` | Existing storage windows, selective index and peer byte counters |
| B, candidate | `653ec7e44b8b` | Same engine plus feedback and decision counters |

Both Linux builds used working changes on `2df524ac17ec`. The control contains the [previous window changes](2026-12-16-storage-windows.md), including their measured regressions. It differs from the older live binary and from a clean checkout. The two source manifests differ only in the four paths updated for planning and its integration test, plus the new `window_cost.rs` module. The [record](2026-12-16-window-planner.json) includes both sets of changed hashes and a reverse patch for reproducing A from B in a separate source copy. Omit the unused new module when matching the control manifest. All other build inputs were identical. Rust 1.88.0, locked dependencies, the optimized test profile, no debug symbols and no incremental compilation were common to both versions.

Both versions ran on the same four-vCPU Linux machine with 15,485 MiB of RAM while the demo was active. The isolated processes and client shared a CPU limit of 1.75 cores for the synthetic and fixed replay runs, reduced to 1.25 for both rolling builds. Every trial used a 4 GiB hard memory limit, no swap and low scheduling priority. Each server used a 512 MiB target. The existing service and its data directory were left in place. Each workload ran in order A, B, B, A, A, B with a new cluster for every trial. The synthetic and demo topologies differ. Compare only within a row.

The tables take the median of three per-run measurements. Each p99 is the nearest rank among 100 query or 200 write samples per phase. The [raw measurements](2026-12-16-window-planner.json) include microseconds, warm-up counters, plan counts, resource summaries and per-run hashes. Client query timing includes the loopback HTTP round trip and response transfer. It excludes generation of expected answers and their comparison. The byte counts sum completed read, partial and ticket verification RPC bodies at the coordinator including discarded replies. They exclude local reads, transport headers, TLS and replication. Verification associated with writes can also increment these counters, so only isolated phases report bytes per query.

### Correctness and scope

Across 18 measured trials, the clients checked 6,666 query responses including first requests, 6,833,862 result points and 153,600 concurrent or control write points. No measured trial failed, timed out, returned a query memory rejection or produced a result mismatch. Two short pairs used to validate the probes are excluded. The initial offline build lacked one locked Linux dependency. Both binaries used the same completed dependency cache. During the third rolling pair each build had one cgroup throttling event. The other pairs had none.

The [integration test](../../engine/crates/hourwing/tests/tablet_product/scale.rs) changed a selection from one to 512 series without changing its expression. It observed the new maximum and switched back to storage on the following evaluation. Four [planner unit tests](../../engine/crates/hourwing-cluster/src/runtime/window_cost.rs) cover cost estimates, skew, scope and grid separation, expiry, collisions and bounded memory. The workspace check passed formatting, Clippy and 1,266 tests. The one ignored test passed separately. The [Prometheus 3.16.0 replay](../../engine/bench/promql/README.md) passed all 2,434 directives and 23,312 checks, including all 13 audited commitment groups. The separate Prometheus 3.15 compatibility harness was last run in the [earlier comparison](2026-12-16-storage-windows.md#correctness-and-compatibility).

Reproduce the control in a disposable source copy using `reverse_control_patch` in the measurement record. Its four changed files were reproduced and their hashes checked. The fixed replay used probe revision `93dda407e142`. The current revision `c0127b86544e` adds the optional moving-window mode. The record includes checksums for the captured input, the reference answers and the two probe revisions. It omits raw labels and samples. Choose an authorized gauge slice for a new [replay](../../bench/product-path/README.md#replay-a-fixed-slice-from-a-running-cluster-window-historypy).

The [P0 work](../../ROADMAP.md#p0--distributed-query-execution) still includes estimating the first read, encoding large results, measuring queueing and memory pressure, combining work on the same host, alerts over fresh writes and independent-host validation. There was no VM run or change to the release gates.

# Storage-side PromQL windows on a local RF=2 cluster

Date 2026-12-16 · [Design](../design-proposals/distributed-query-execution.md) · [Reproduction](../../bench/product-path/README.md) · [Measurements](2026-12-16-storage-windows.json)

**The six-step range query transferred 97.24% fewer peer body bytes and p99 fell from 21.916 to 10.738 ms.** This case reduced 6,528 series to 64 groups. The single-ID and unique-output controls both took longer. No independent-host network measurement or VM comparison was run.

## Final comparison

The control binary starts with SHA-256 `8faa6022144b` and the revised binary with `7d8258aa062f`. Arrows show the control followed by the revised reader. Latencies are milliseconds. Each CPU column covers a complete phase, with equal request counts across the two builds.

| Isolated read | Body bytes per query | Query p50 | Query p99 | Process CPU, ms |
| --- | ---: | ---: | ---: | ---: |
| Instant, 64 groups | 406,958 → 7,426 | 15.1395 → 5.761 | 19.722 → 13.660 | 1,925.15 → 771.31 |
| Six steps, 64 groups | 637,258 → 17,589 | 20.292 → 9.0955 | 21.916 → 10.738 | 2,497.17 → 1,171.61 |
| One ID | 688 → 927 | 0.753 → 0.892 | 1.144 → 1.302 | 46.13 → 77.93 |
| Group by ID, 6,528 groups | 406,958 → 407,362 | 30.331 → 31.522 | Only five requests per run | 167.73 → 180.19 |

The revised plan served every high-reduction query without a raw peer read. It also served every one-ID query, adding 239 bytes and 0.139 ms at p50. Each unique-output query fell back to ordinary reads and added 404 bytes and 1.191 ms at p50. A planner that predicts these shapes before dispatch could avoid this work. These controls motivate the [P0 plan selection work](../../ROADMAP.md#p0--distributed-query-execution).

### Writes at a fixed offered rate

Each trial schedules 200 batches of 64 samples at 50 ms intervals without queries and repeats the schedule alongside 100 six-step queries at 100 ms intervals. The concurrent writer uses a separate metric in the same scope. Latency starts at scheduled arrival and includes client backlog. The same coordinator serves both streams. A different coordinator verifies all 25,600 written points.

| Load | Query p99, ms | Write p50, ms | Write p99, ms | Acknowledged samples/s |
| --- | ---: | ---: | ---: | ---: |
| Writes only | — | 35.352 → 34.381 | 77.423 → 56.593 | 1,282.42 → 1,281.95 |
| Mixed | 38.723 → 25.381 | 33.091 → 33.684 | 66.220 → 51.509 | 1,282.12 → 1,282.24 |

Mixed query p99 fell 34.45%. Mixed write p99 varied from 52.989 to 89.219 ms in the control and from 51.034 to 95.513 ms in the candidate. The candidate's second round had the worst write p99 of all six runs. The achieved rate uses the interval from first scheduled arrival to last acknowledgement. Both builds kept up with this fixed input. This does not establish maximum throughput or the proposed 5% regression target.

Across the six final runs, the probe verified 2,430 timed query responses containing 695,640 output points and read back 153,600 write points. There were no query memory rejections. A separate run with a new coordinator and two control readers completed 20 queries, five per shape. Each phase recorded attempted partial reads, raw reads and zero completed storage-window plans. This exercises local fallback between builds of the same tree. A released-version rolling upgrade still needs separate testing.

## Experimental setup

Compare Hourwing `2df524ac17ec60ef7027c293cd5270c1f2f817b7` with only the peer byte counters added against the same tree with storage windows. The measurement record includes the instrumentation patch, source and executable hashes, individual latencies, resource samples and the first iteration. Both product binaries use the Rust 1.88.0 Cargo test profile. The host was an Apple M4 Pro with 48 GiB of RAM running macOS 26.6.2. These runs used loopback on a single machine.

Each trial starts three fresh product processes with one worker and a 512 MiB memory target each. RF=2 and the ordinary write acknowledgement rules remain in place. The test scope uses four of eight tablets. Load 8,192 series with 12 points each at ten-second intervals from Unix second `1797391200`. The selection leaves 6,528 series and 64 groups per output timestamp.

```promql
max by (cloud, host, device) (
  max_over_time(probe_gauge{env="prod",host=~"h[0-7]",missing!="skip"}[1m] offset -59s999ms)
)
```

For evaluation time T, include (T − 1 ms, T + 59,999 ms] and return the value at T. A six-step range returns 384 points. A second query groups by ID and returns 6,528 groups. A selective read replaces the filters with `id="129"` and returns one group. The [probe](../../bench/product-path/storage-windows.py) recomputes each expected label set, timestamp and maximum from the fixture. It rejects missing, duplicated or unexpected points and unexpected annotations.

Run the original and candidate in the order A, B, B, A, A, B. Report the median of three per-run measurements for each build. Each read phase has one unmeasured warm-up. Use 100 requests per phase except for the large-output control, which has five. P99 uses the nearest rank within each run. P99 from 100 queries describes this small sample only. CPU adds user and system time across all three processes. RSS snapshots are endpoint readings.

For isolated reads, sum the deltas of `hourwing_peer_read_body_bytes_total` on the coordinator across raw reads, partial requests and ticket checks. Count both directions of completed exchanges including discarded replies. Local reads, abandoned exchanges, framing, TLS and replication are outside this metric. Verification by concurrent writes can increment the same counter, so only isolated query phases support per-query attribution.

## Why the first iteration changed

The first iteration reduced median range-query latency from 21.418 to 9.412 ms, but a single-ID read took 3.938 ms instead of 0.981 ms. Scanning every series for the metric spent CPU on rows that an equality matcher could exclude. Mixed write p99 also rose from 62.889 to 107.496 ms. The write-only control rose from 55.482 to 77.535 ms. These controls make a causal claim about write interference unsafe.

The revised reader can restrict staging and disk reads with a complete posting of at most 128 candidates for a required, nonempty equality filter. It rechecks scope, labels and visibility. For an apparently unique key, a bounded sample can decline the plan early. A decline requires a complete ordinary read. The [planner notes](../design-proposals/promql-execution.md#p0--aggregate-windows-on-the-owning-primaries) describe the fallback and limits. Both iterations are retained separately.

## Correctness and compatibility

The product integration test compares an exact metric with an equivalent name regex that forces ordinary reads. It covers the three entry nodes, both millisecond boundaries, negative values, stale samples, absent labels, repeated matchers, sparse steps, positive and negative offsets, and unequal group sizes. It checks that eligible reads increment the storage-window counter and that the instant query retrieves no raw peer body. The [workspace check](../../tools/check.sh) passed 1,262 tests with one ignored. The ignored label-index test passed separately. The [Prometheus 3.16.0 replay](../../engine/bench/promql/README.md) passed 2,434 directives and 23,312 checks. The audit verified all 13 commitment groups covering 121 distinct directives.

The separate [promql-compat comparison](2026-12-15-promql-p0.md) uses the same adapter binary and [pinned harness](https://github.com/GreptimeTeam/promql-compat/tree/ef444b4403045200f64fd28d90c32c170c3d211b) with its Prometheus 3.15.0 reference, strict scoring, eight workers and seed 1. In each mode all 4,782 case IDs, expressions and tag sets matched the previous report. The measurement record lists failed case IDs and changes per suite.

| Suite | Single-node | Local cluster | Excluded per mode |
| --- | ---: | ---: | ---: |
| Upstream corpus | 851/852 | 851/852 | 1,391 |
| Compliance | 539/539 | 539/539 | 0 |
| Generated | 1,981/1,999 | 1,981/1,999 | 1 |

No previously passing case failed. The only status change was cluster case `fuzz:1:1025`. Its earlier primary-lease refusal did not recur. The expression `rate(demo_api_request_duration_seconds_bucket[5m:30s])` cannot use this storage-window plan. The lease issue remains open.

## Scope of the result

The [three-host plan](../design-proposals/distributed-query-execution.md#acceptance-sequence) still needs physical network measurements, a larger active set, an alert returning about 53,300 groups, sustained load, failure injection and matched query work at write saturation. The historical [VM comparisons](../../ROADMAP.md#comparison-after-the-engine-p0-work) used older versions of Hourwing. No release-gate status changes here.

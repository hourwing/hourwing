# Mixed dashboard reads and writes on fixed storage layouts

**2026-12-12 · Development measurement · G7 and G8 remain open**

The product can distribute a hot tenant across six storage processes at creation. In a short 50,000 samples/s run, both three and six processes kept up with a 10,000-sample batch. Six processes spent longer acknowledging writes and finished the selected dashboard aggregations faster. This host cannot establish a hardware scale-out factor or a maximum sustainable rate.

## Scope

The [probe](../../bench/product-path/README.md#mixed-scale-probe) uses one Apple silicon development host, loopback, two server threads per process, real TLS and disk-backed RF=2, an optimized Rust test build and a fresh cluster per trial. Each trial has 64 tablets, one named route with `k=32`, one counter, four labels including its name, 200,000 distinct series, four namespaces and 20 instances. A full rate panel selects all 200,000 series. A point panel selects one. With 500 equally sized metrics in a hypothetical 100M-series installation, a single metric would also select 200,000 series. The test omits the other 499 metrics and their competing writes, memory and disk traffic.

Two seed rounds precede each measurement. Queries use the preceding acknowledged round, so a concurrent partially written scrape cannot change the expected answer. The tool checks timestamps, values and group keys. Latencies include waiting from scheduled dispatch. All p99 values below use nearest rank and the small query samples make them maxima. Each row represents one run on a shared host. Workloads and machine load can change the results.

## Results

See the [JSON receipts](2026-12-12-mixed-scale-receipts.json). The working tree was based on `eab5bbf`, including concurrent control-plane changes. The final measured executable had SHA-256 `84bd5ddeb293e7fb3aa9834b0c1fff6e1418a46c81cf1ad842bb340fc92bc55e`. Interim profiles below show what motivated each change.

### A hot panel can fail after every write succeeds

With six processes and the original namespace-only storage partial, each of five `sum by (instance) (rate(dashboard_requests_total[5m]))` reads returned HTTP 422 at the coordinator's 100,000-series raw limit. All six entry points also failed after writes stopped. The namespace panel succeeded five times. With the new grouping support, all five instance panel reads and all six final checks succeeded. Both early trials missed their write deadlines (`scale-base`, `scale-after`, 2,000-sample batches and a four-second period). Their old staging gauges could lag under write load. Use the later receipts for checkpoint measurements.

Eligible instant and range queries can now sum a plain five-minute rate globally or by one ordinary label. The storage path requires one exact counter name ending in `_total`, one scope, primary coverage, and no other matcher, offset, `@` or range modifier. It reads the combined time interval once per tablet. Special metadata, histograms, unsupported values or a placement transition can force fallback. The coordinator verifies the leases, step grid and group shape before returning. The existing raw limits remain in force for fallbacks. Range partials divide the 10M series-step allowance across participating tablets, so skew can exhaust a share early. A 200,000-series selection at 61 steps needs 12.2M series-steps and can still fail. Track completed storage aggregations with `hourwing_storage_rate_queries_total`.

### Small batches and the cost of replication

At a 15-second period, each of 100 writes per round gets a 150 ms slot. A late last acknowledgement fails the round even when the queue catches up later. The first six-node design scattered each primary's secondaries across all five peers. The revised placement alternates between two successors on layouts above three nodes. Each tablet still has one primary and one secondary. The worst-case number of initial primary-to-secondary pairs for a full six-node batch drops from 30 to 12. Failure recovery can pick other partners.

| Trial | Storage processes | Write p50 / p99 (ms) | Late rounds | Max lateness (ms) | Valid reads | Checkpoint drain (s) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| normal3 | 3 | 97 / 220 | 0/4 | 0 | 60/60 | 12.28 |
| normal6, five destinations | 6 | 318 / 1,173 | 4/4 | 210 | 60/60 | 7.18 |
| bounded6, two destinations | 6 | 116 / 312 | 3/4 | 138 | 60/60 | 4.15 |

These were 2,000-sample batches at one query/s. All three runs checkpointed 2,400,000 physical rows including the seed rounds. The six-process small-batch case **still fails** the deadline requirement. An intermediate run with five destinations and larger 10,000-sample batches at a four-second period (`bigbatch6`) missed two of five deadlines.

### Fixed-load comparison with a rolling graph

The final layout was tested at a four-second wall period, 10,000 samples per batch, six measured rounds, two reads/s, with `--range-panel`. The counter clock advances by 15 seconds each round. The graph returns up to six successive sums of five-minute rates.

| Trial | ACK/s in samples | Write p99 (ms) | Instance rate p99 (ms) | Graph p99 (ms) | Late rounds | Valid reads | Drain (s) | Max primary imbalance |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| graph3 | 50,000 | 108 | 114 | 123 | 0/6 | 48/48 | 7.18 | 3.67% |
| graph6 | 50,000 | 214 | 76 | 76 | 0/6 | 48/48 | 5.13 | 6.59% |

Each run checkpointed all 3,200,000 replica rows and drained staging to zero. There were 395 and 1,556 replication calls respectively including warmup. Larger batches change both the number of round trips and the time available to the last write. This comparison holds offered throughput constant. Neither run was a saturation sweep.

### A full five-minute rate window

```bash
python3 -B bench/product-path/mixed-scale.py "$HOURWING_BINARY" --nodes 6 --series 200000 --batch 20000 --waves 20 --period 5 --qps 1 --range-panel
```

The `fullwindow6` run covered 300 seconds of sample time in 100 seconds of measured wall time. All 200 write batches finished within their respective scrape rounds at 40,000 acknowledged samples/s. All 100 scheduled queries were correct, including all 25 graph refreshes. All six final reads agreed after checkpointing. Write p99 was 245 ms, instance rate p99 100 ms and graph p99 116 ms. The 81 storage-side rate completions match 75 scheduled aggregations plus six final checks. A full rate window contains four million input samples.

At measured round boundaries, staging ranged from 174,636 to 258,869 replica rows. After load it reached zero in 4.62 s, with 8,800,000 checkpointed rows including seeds, 400,000 indexed replica series and zero closed WAL segments left. This is a short functional check of a complete lookback. It cannot establish long-term compaction or retention equilibrium.

## What must pass before claiming 100M active series

1. At 15-second scrapes, 100M active series produce 6.67M logical samples/s and 13.33M replica samples/s before compaction or repair. Measure the slower of CPU, disk, network and memory headroom per node under the intended query load. Include the busiest primary and one machine down. A single scope currently defaults to 2M active identities per primary node, so even a perfectly balanced six-node scope hits its default quota by 12M. Raising the quota alone creates no additional capacity.
2. Run 10M, 30M, then 100M on separate hosts with realistic labels. Vary total active series, matches per panel, output groups, time steps and simultaneous refreshes independently. Measure continuous ingestion and reads for at least 24 hours per stage, with stable and rotating identities. Include multiple active windows and retention cycles. Require correct values against an independent acknowledgement ledger, no 429/503 responses or missed scrapes, and a declared dashboard p99 target. Plot staging rows, closed WALs, compaction debt, disk usage, process memory and index entries. A post-load drain alone cannot prove bounded growth during a run.
3. Reclaim inactive directory and index entries under churn, bound aggregate query memory, and measure historical scan cost. The [earlier index study](2026-12-11-m1-label-index-query-latency.md) measured up to 3M series and identified an append-only directory. Sample retention alone does not bound that memory.
4. Implement live membership and time-partitioned placement. During each 3 → 4 → 5 → 6 transition, check both never-before-seen and continuously scraped series, delayed writes and reads crossing the switch. Reconcile history on every ingress, including after restart. [G8](../../ROADMAP.md) requires zero refused writes, distribution within 10% of the mean after each step and at least 1.7× the sustainable three-host throughput on six hosts. Repeat with a failed node and repair in progress. The fixed-layout probe cannot verify this gate.

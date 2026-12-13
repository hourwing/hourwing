# Memory, five-second writes and replica handoff

We built [d8abaed](https://github.com/hourwing/hourwing/commit/d8abaed6171ba812805d541b188f0de8da832f2f) with the locked release profile on one Apple M4 Pro with 48 GiB. The [receipts](2026-12-13-handoff-and-memory.json) include the binary and probe digests. Each local process used two threads. All storage tests used RF=2 on the same disk. A host failure can stop all these processes together.

## Changes tested

- A worker reads the current allocation pressure when claiming a write group. A blocked request can expire even when no new request arrives.
- Before granting a lease, the leader checks durable leadership, disk health and the age of quorum evidence again. Each sender orders the local snapshot with its renewal. A delayed heartbeat cannot replace a more recent installation report.
- A later WAL failure can prevent an earlier flush from publishing success. A previously committed duplicate still has its original durable receipt.
- Page-cache identity uses weak references to avoid holding obsolete indexes. Storage checks the order of single-series pages while allowing different versions at the same timestamp. Identity paging skips busy snapshots and considers wide label tails earlier.

## Increasing history

We repeated the [paging tests](2026-12-13-paging-pressure.md) in the same order with the same probes, settings and resource guards. Each run used 64 tablets, a tenant width of 32, a 256 MiB memory target per process and batches of 10,000. The 100,000 + 100,000 workload alternates five-second waves. The 90,000 + 10,000 workload shares a single five-second period.

All figures below use total RSS across three processes in MiB. The span and median use round-end readings in the second half. The peak includes audits and restarts. The slope is MiB per round for this build. Arrows go from 29792cb to d8abaed.

| Hot + new cold | Rounds | New cold IDs | Tail span | Tail median | Slope | Sampled peak | Final points | Check |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| 100,000 + 100,000 | 8 | 800,000 | 14.9 → 21.6 | 434.6 → 443.0 | -4.860 | 585.8 → 589.3 | 1,801,000 | Pass |
| 100,000 + 100,000 | 16 | 1,600,000 | 26.6 → 36 | 481.0 → 479.6 | 4.640 | 649.5 → 600.9 | 3,401,000 | Pass |
| 90,000 + 10,000 | 24 | 240,000 | 58.2 → 49.8 | 335.4 → 349.1 | 1.729 | 370.9 → 392.6 | 2,501,000 | Pass |
| 90,000 + 10,000 | 48 | 480,000 | 62.5 → 63.2 | 384.6 → 379.3 | 2.096 | 474 → 470.2 | 4,901,000 | Pass |

With the same 10,000 cold IDs in all 24 rounds, the span fell from 33.3 to 16.1 MiB and the median from 290.4 to 289.0 MiB. Rotating the IDs cost an additional 60.1 MiB at the median on the new build. Both cohorts exported 2,501,000 points each. This comparison includes differences in layout and compaction.

The 48-round minima in successive eight-round blocks were 300.7, 322.3, 347.1, 350.3, 353.1, 388.7 MiB. The run fit the 64 MiB band by 0.8 MiB. The rising minimum still requires investigation. This run covers only 240 seconds of writes, less than the default ten-minute retry window.

All five runs met their collection deadlines, completed expiry checks and reported zero swap growth. Each included a full point comparison on live and restarted storage, then repeated those checks after backdated writes. All 64 pairs passed the role, epoch and sequence checks at each audit.

## Capacity

This separate workload used two million active IDs, two warm-up waves, two measured waves, four writers, 20,000 points per batch and two dashboard queries per second. It uses the capacity probe's own memory defaults. Each timed wave offered 100 evenly spaced requests over five seconds. Latencies include scheduling and use milliseconds. Read P99 is the maximum of 20 queries.

| Revision | ACK samples/s | Write P50 / P99 | Read P50 / P99 | Late by wave (ms) | Check |
| --- | ---: | ---: | ---: | ---: | --- |
| 29792cb | 397,025 | 115.2 / 259.6 | 59.99 / 180.86 | 63.43 / 74.94 | Fail |
| d8abaed | 397,941 | 118.49 / 280.63 | 57.44 / 185.4 | 64.56 / 51.75 | Fail |

Both waves missed their deadlines. The last batch had 50 ms to finish. Scheduling took 6.65 and 6.6 ms, encoding took 2.35 and 5.41 ms and HTTP took 105.51 and 89.69 ms. Only one of 200 timed HTTP durations was at most 50 ms. All 20 queries matched and the probe verified all eight million samples and 64 pairs before and after restart. The two P99 measurements increased. These runs do not establish a latency improvement.

## Handoff and crash recovery

Six writers used a surviving ingress. The 32-tablet control leader stopped cleanly for 20 seconds. All 6,396 writes returned HTTP 204. The longest write took 0.72 seconds. After the return, primary counts were 11, 11, 10 and secondary counts were 10, 11, 11. Every confirmed point and all 32 replica pairs matched.

With a 12-second hard kill, 4,632 writes succeeded and 458 returned HTTP 503 over a 4.48-second span. Every acknowledged point remained visible. Eleven attempts with an uncertain outcome had also become visible. Replaying the original requests produced the expected 5,090 points and matching positions on all 32 pairs. The returning node reused the existing prefix on all 21 populated tablets. The timeline in the JSON includes failure buckets as well as successful requests. A failed response does not guarantee that the request had no effect.

## Adding storage during reads and writes

Three through six local processes shared 64 tablets. The same 200,000 series were sampled every five seconds. Batches contained 20,000 samples, at an offered rate of 40,000 samples/s, with two dashboard queries/s. Every steady stage lasted five waves. Join stages finished at a whole wave boundary after completing the move.

| Nodes | Join seconds | Waves | Write P99 ms | Read P99 ms | Late waves | Max lag ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 3 | – | 5 | 126.82 | 82.83 | 0 | 0.00 |
| 3 → 4 | 6.349 | 2 | 333.2 | 474.76 | 0 | 0.00 |
| 4 | – | 5 | 164.71 | 91.43 | 0 | 0.00 |
| 4 → 5 | 6.394 | 2 | 793.07 | 830.61 | 0 | 0.00 |
| 5 | – | 5 | 198.38 | 91.37 | 0 | 0.00 |
| 5 → 6 | 5.9 | 2 | 969.06 | 980.46 | 1 | 471.37 |
| 6 | – | 5 | 231.88 | 104.34 | 0 | 0.00 |

All 260 timed batches and 260 reads succeeded. During the three joins, the 60 batches had a write P99 of 969.06 ms and the 60 reads had a P99 of 980.46 ms. Samples below 100 make nearest-rank P99 the observed maximum. One wave failed the deadline gate by 471.37 ms at the last join. The read and write scheduled at 4.5 seconds both took close to a second. The probe records scheduled-to-completion time and does not isolate the cause. Raw export matched 5,600,000 points including two warm-up waves. All seven stages verified 64 replica pairs. The final active counts were 34,080, 34,046, 31,288, 34,047, 35,156, 31,383. The three new processes served 50.29% of existing series.

## Reproduce

Use a fresh checkout of `d8abaed`. Follow the [paging commands](2026-12-13-paging-pressure.md#reproduce) at that revision, retaining the capacity failure. Run these additional commands one at a time with fresh directories.

```sh
binary=engine/target/release/hourwing
python3 -B bench/product-path/failover-probe.py "$binary" planned leader 20 stop --planned-gate
python3 -B bench/product-path/failover-probe.py "$binary" crash leader 12 kill --return-prefix --retry-uncertain
python3 -B bench/product-path/online-scale.py "$binary" --series 200000 --batch 20000 --period 5 --sample-step 5 --waves 5 --qps 2 --out expansion.json --fail-on-late
```

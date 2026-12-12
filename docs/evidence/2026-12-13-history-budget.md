# Historical series, working memory and five-second writes

The [source revision](https://github.com/hourwing/hourwing/commit/7fc854126329c55bdf761c8e3e93c87b96ef872a) includes the protocol and observability changes from the parallel development branch. [Receipts](2026-12-13-history-budget.json) include the release executable and probe digests, audit counts, process peaks, every round-end RSS sample and selected storage counters. The [previous run](2026-12-13-local-pressure.md) used the same workloads. Absolute results can vary with other applications and storage latency on this workstation.

One Apple M4 Pro with 48 GiB ran the client and three local processes on one disk. Each process used two threads. The cluster used 64 tablets, a shared width of 32 and two durable replicas. All runs used fresh data directories. The storage session retained its normal sync barriers. The client kept its disk, swap, memory pressure and deadline checks.

## Fixed active population

| Write pattern | New history per round | Rounds | Timed deadlines missed | Tail span before → after (MiB) | Peak before → after (MiB) | Final points verified |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 100,000 hot IDs, then a separate cold wave | 100,000 | 8 | 0/16 | 113.9 → 18.0 | 882.5 → 551.9 | 1,801,000 |
| 90,000 hot and 10,000 cold per scrape | 10,000 | 24 | 0/24 | 96.6 → 43.6 | 654.3 → 378.3 | 2,501,000 |

The two workloads used a 256 MiB target per node and batches of 10,000 rows. The first allowed five seconds per wave. The second shared one five-second deadline across both cohorts. In each run 1,000 probe IDs expired from the active count while their history remained queryable. Both runs verified all acknowledged IDs, timestamps and values live, after restart, after older writes and after another restart. Every audit checked 64 pairs for the expected roles, epochs and matching durable and committed positions. The guard recorded no swap growth or paging failures.

Peak is the largest sampled sum of process RSS, including validation. Individual lifetime peaks can occur at different times. The tail span is the range of the last half of the round-end samples. Both spans fell inside the 64 MiB test band. The fitted slopes were still positive at 4.30 and 1.14 MiB per round. In the mixed run the minima over successive eight-round blocks were 299.7, 325.1 and 326.0 MiB. These short traces cannot establish constant memory over unlimited history. The [design notes](../design-proposals/high-cardinality.md) describe the remaining costs and expiry windows to exercise.

## Two million active series

The workload offered 400,000 points/s over two timed waves after two warmup waves. Four writers sent 100 evenly spaced batches of 20,000 points per wave. Two dashboard requests per second alternated between a single series and aggregates over a 200,000-series metric. A node had a 1,024 MiB target. The last scheduled batch had 50 ms left for client preparation, queueing, durable replication, commit and response.

| Run | ACK points/s | Write P50 / P99 (ms) | Read P50 / P99 (ms) | Lateness (ms) |
| --- | ---: | ---: | ---: | ---: |
| Previous | 390,269 | 131.61 / 302.80 | 51.88 / 228.45 | 100.65, 249.34 |
| 7fc8541 | 396,813 | 125.77 / 218.80 | 65.81 / 179.76 | 48.91, 80.31 |

**The five-second gate failed.** Both last batches reached the client after the deadline. They spent 4.67 and 0.56 ms waiting for dispatch, 3.70 and 3.19 ms encoding, and 90.48 and 126.49 ms in HTTP. All 20 queries returned correct results. Read P50 increased. With 20 observations the nearest-rank read P99 equals the maximum. The two passes each verified 8,000,000 raw points, the full active population and all 64 replica pairs. No guard stopped the run. The probe returned exit code 1 for missed deadlines.

The client and the three storage processes share the workstation. These results measure this workload and cannot establish the saturation rate, performance across separate machines or capacity at ten million active series.

## Reproduce on an isolated host

Use a fresh checkout of the cited revision and an empty output directory. Run the probes serially. Review `completed`, `within_deadlines`, `passed` and `failure_reasons`. A completed audit can still fail the timing check.

```sh
(cd engine && cargo build --release --locked -p hourwing --bin hourwing)
binary=engine/target/release/hourwing
probes=bench/product-path
python3 -B "$probes/churn.py" "$binary" --series 90000 --cold-per-period 10000 \
  --rounds 24 --batch 10000 --period 5 --node-target-mib 256 --out mixed.json
python3 -B "$probes/churn.py" "$binary" --series 100000 --rounds 8 \
  --batch 10000 --period 5 --node-target-mib 256 --out rotate.json
python3 -B "$probes/capacity.py" "$binary" --series 2000000 --waves 2 --out two-million.json
```

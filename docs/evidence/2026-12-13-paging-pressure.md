# How much of the memory increase follows new series?

We ran [29792cb](https://github.com/hourwing/hourwing/commit/29792cbdecd67121e5fb79929aa4e00726fcf0c2) against the [prior measurements](2026-12-13-index-residency.md). The [receipts](2026-12-13-paging-pressure.json) identify the release binary and probes by SHA-256. They include the deadline failure, per-round RSS, audit counters, request timings and storage counters. Both builds ran on one Apple M4 Pro with 48 GiB, macOS and a shared disk. Three processes had two threads each, 64 tablets, a tenant width of 32 and two synchronous replicas per tablet. These observations do not measure independent machines.

This build staggers new identity pages by bytes and bounds the work to trim touched mappings in each pass. An in-progress WAL flush can include one already available, contiguous batch on the same segment, up to 1 MiB. The change introduces no extra collection delay. The durability barrier and publication ordering still apply. Several changes landed together and background activity varied between runs.

## History at a fixed active count

The churn runs use a 256 MiB target per process. The target controls memory budgets inside the engine. The operating system measures RSS separately. All memory values below are MiB summed across the three processes. The tail is the second half of the round-end readings. The check uses the maximum minus the minimum, with a limit of 64 MiB. Slope is the fitted change per round in the candidate. Peak includes recovery and audit samples.

| Hot + new cold | Rounds | New cold IDs | Tail span | Tail median | Slope | Sampled peak | Final points | Check |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| 100,000 + 100,000 | 8 | 800,000 | 26.5 → 14.9 | 442.0 → 434.6 | -0.430 | 619.1 → 585.8 | 1,801,000 | Pass |
| 100,000 + 100,000 | 16 | 1,600,000 | 26 → 26.6 | 483.1 → 481.0 | 3.151 | 657.8 → 649.5 | 3,401,000 | Pass |
| 90,000 + 10,000 | 24 | 240,000 | 74.1 → 58.2 | 336.6 → 335.4 | -0.244 | 386 → 370.9 | 2,501,000 | Pass |
| 90,000 + 10,000 | 48 | 480,000 | 63.3 → 62.5 | 390.0 → 384.6 | 2.393 | 455.8 → 474 | 4,901,000 | Pass |

In the first two rows the hot and cold waves each have five seconds. The last two rows share one five-second period. Each batch contains 10,000 points. Every wave finished on time. Each run exported and compared all acknowledged IDs, timestamps and values before and after a restart, then repeated both checks with backdated writes. Each of the four audits verified the roles, epochs and durable and committed positions of 64 replica pairs. Another 1,000 IDs aged out of the active count while their samples remained readable. The probes detected no swap growth.

The 24-round control reused the same 10,000 cold IDs. It matched the rotating run on the hot set, period, timestamps relative to the run, point count and audit procedure. Both verified 2,501,000 points. Including the expiry probe, the control used 101,000 distinct IDs and the rotating run used 331,000. The control had a median of 290.4 MiB and a span of 33.3 MiB in the second half. Rotating IDs added 45.0 MiB to the median in this pair. This single difference includes allocator and maintenance effects.

In the 48-round run, the minimum in each successive group of eight rounds was 295.6, 335.6, 360.7, 362.6, 363.1, 394.6 MiB. The 62.5 MiB span left 1.5 MiB of margin. The rising minimum and the positive slope keep sustained residency open. The measured writes lasted 240 seconds, shorter than the retry ledger lifetime. A longer fixed-ID control and rotating-ID run should cover that boundary.

## Two million active series

The separate capacity run offered 400,000 samples/s with four writers and two dashboard requests/s. After two warm-up waves, each measured wave offered 100 batches of 20,000 evenly spaced over five seconds. Latencies in ms include scheduling. The first row uses the prior completed repeat. The read P99 is the maximum of 20 observations.

| Revision | ACK samples/s | Write P50 / P99 | Read P50 / P99 | Late by wave (ms) | Check |
| --- | ---: | ---: | ---: | ---: | --- |
| 5559e39 | 398,037 | 114.33 / 241.35 | 61.69 / 180.34 | 47.34 / 49.31 | Fail |
| 29792cb | 397,025 | 115.2 / 259.6 | 59.99 / 180.86 | 63.43 / 74.94 | Fail |

The final request in each wave had 50 ms left. Dispatch used 10.1 and 4.86 ms, encoding used 2.39 and 3.46 ms and HTTP used 100.88 and 116.55 ms. Even the fastest of the 200 timed HTTP calls took 55.71 ms. All 20 queries and both exports of 8,000,000 points matched. All 64 pairs agreed before and after restart. The missed deadlines count as failures.

The following cumulative counters include warm-up. Means are per event, across all three processes. Some operations overlap or include other operations, so adding these means would not yield request latency.

| Stage | Previous count | Mean ms | Current count | Mean ms |
| --- | ---: | ---: | ---: | ---: |
| `primary_flush` | 967 | 12.51 | 967 | 13.32 |
| `replica_flush` | 967 | 15.51 | 967 | 14.97 |
| `commit_flush` | 967 | 13.1 | 967 | 11.93 |
| `sync_data` | 2894 | 7.96 | 2753 | 7.98 |
| `sync_all` | 1515 | 7.87 | 1593 | 7.7 |
| `decode_route` | 400 | 9.36 | 400 | 9.3 |
| `primary_queue` | 1200 | 37.96 | 1200 | 40.57 |
| `replica_rpc` | 967 | 19.56 | 967 | 18.93 |

The WAL picked up 145 late batches. Data sync calls fell while full sync calls and write P99 increased. We cannot claim an improvement in write latency. Keep the same timing and durability checks when testing further changes.

## Reproduce

Use a fresh checkout of `29792cb`. Run the commands one at a time and retain the JSON from every exit status. The capacity check returned 1 here.

```sh
(cd engine && cargo build --locked --release -p hourwing --bin hourwing)
binary=engine/target/release/hourwing
python3 -B bench/product-path/capacity.py "$binary" --series 2000000 --waves 2 --out capacity.json
churn() {
  python3 -B bench/product-path/churn.py "$binary" --batch 10000 --period 5 --node-target-mib 256 "$@"
}
churn --series 90000 --cold-per-period 10000 --rounds 24 --out mixed.json
churn --series 100000 --rounds 8 --out cold.json
churn --series 90000 --cold-per-period 10000 --rounds 24 --reuse-cold-ids --out fixed.json
churn --series 90000 --cold-per-period 10000 --rounds 48 --out sustain.json
churn --series 100000 --rounds 16 --out long.json
```

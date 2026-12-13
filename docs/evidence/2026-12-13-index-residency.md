# Index residency with growing history

We ran the [candidate](https://github.com/hourwing/hourwing/commit/5559e39abab316587228384927758bc20da1dc29) and compared it with the [earlier maintenance run](2026-12-13-maintenance.md). The [receipts](2026-12-13-index-residency.json) include the executable and probe digests, RSS samples, audit counts and the interrupted capacity attempt. The two builds also differ in WAL validation and retry handling. The run order and host background work varied. These are observations from one machine.

The storage catalog can now share its exact set of series IDs with a paged time index. A mutation materializes a private copy. Most label postings refer to IDs using four bytes each. A block widens if a single ID needs the full width. Compaction consults exact membership only if cardinality bounds cannot decide whether a merge fits.

## Historical series

All three processes shared one Apple M4 Pro with 48 GiB and one disk. Each process used two threads and a 256 MiB memory target. RF=2 covered 64 tablets. The tenant used 32 shared routes. Each request carried up to 10,000 samples with two writers. The 100,000 + 100,000 case alternates five seconds of hot writes with five seconds of new historical IDs. The 90,000 + 10,000 case fits both into the same five seconds.

RSS is the sum across the three processes in MiB. Each arrow goes from the preceding build to the candidate. The tail covers the second half of the rounds at the end of each cold write wave. Its span is the maximum minus the minimum. The slope is in MiB per round. The peak is sampled separately over the full run.

| Hot + new cold | Rounds | New cold IDs | Tail span | Tail median | Slope | Sampled peak | Final points | Check |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| 100,000 + 100,000 | 8 | 800,000 | 19.9 → 26.5 | 450.9 → 442.0 | 9.750 | 526.1 → 619.1 | 1,801,000 | Pass |
| 100,000 + 100,000 | 16 | 1,600,000 | 33.9 → 26 | 492.8 → 483.1 | 2.994 | 698.5 → 657.8 | 3,401,000 | Pass |
| 90,000 + 10,000 | 24 | 240,000 | 43.4 → 74.1 | 351.6 → 336.6 | 5.664 | 379.7 → 386 | 2,501,000 | Fail |
| 90,000 + 10,000 | 48 | 480,000 | 66.2 → 63.3 | 376.1 → 390.0 | 2.307 | 443.5 → 455.8 | 4,901,000 | Pass |

Every churn wave met its deadline. Each live and restarted audit checked every acknowledged ID, timestamp and value, then repeated both checks after backdated writes. All four audits per run checked roles, epochs and durable and committed positions for all 64 pairs. The additional 1,000 probe IDs expired from the active count without losing their samples. The churn probes reported no swap growth.

The 24-round span reached 74.1 MiB and failed the original 64 MiB check. Its median fell while its range widened. We still need to test a fixed set of cold IDs alongside the rotating set to distinguish history growth from other sources of variation.

The 48-round span passed the 64 MiB check by just 0.7 MiB. The eight-round low points were 293.7, 334.3, 346.2, 357.2, 375, 389.7 MiB. The slope rose from 2.090 to 2.307 MiB per round. The higher median and low points leave sustained memory stability open. These measurements last less than the retry window and cannot establish a bound on retained history.

## Two million active series

The capacity probe uses its own memory settings, four writers, 100 equally spaced batches of 20,000 per five-second wave and two dashboard reads per second. Two warm-up waves precede two measured waves. Only 50 ms remain for the last batch. The reported P99 for 20 reads is the maximum.

| Build | ACK samples/s | Write P50 / P99 (ms) | Read P50 / P99 (ms) | Lateness per wave (ms) | Check |
| --- | ---: | ---: | ---: | ---: | --- |
| b2b6c9e | 396,624 | 129.64 / 257.67 | 49 / 196.57 | 72.67 / 85.11 | Fail |
| 5559e39 | 398,037 | 114.33 / 241.35 | 61.69 / 180.34 | 47.34 / 49.31 | Fail |

The first candidate attempt missed both deadlines by 81.24 and 35.33 ms. The host reached memory pressure level 2 during verification while other builds were active. The resource guard stopped the run. That attempt is recorded separately as `cap` and is excluded from the comparison above.

The repeat (`caprepeat`) kept the same guard, executable, timing, batching and replication settings. Last-batch dispatch delays were 10.11 and 4.08 ms, encoding took 3.47 and 3.85 ms and HTTP took 83.7 and 91.33 ms. All 20 queries were correct. Both full exports matched 8,000,000 points and all 64 replica pairs before and after restart. The deadline check still failed.

## Reproduce

Use a fresh checkout of `5559e39`. Run one invocation at a time. Inspect the JSON even after exit status 1. Use a different output file for each repeat.

```sh
(cd engine && cargo build --locked --release -p hourwing --bin hourwing)
binary=engine/target/release/hourwing
for n in 48 24; do
  python3 -B bench/product-path/churn.py "$binary" --series 90000 --cold-per-period 10000 --rounds "$n" --batch 10000 --period 5 --node-target-mib 256 --out "mixed-$n.json"
done
for n in 16 8; do
  python3 -B bench/product-path/churn.py "$binary" --series 100000 --rounds "$n" --batch 10000 --period 5 --node-target-mib 256 --out "rotate-$n.json"
done
python3 -B bench/product-path/capacity.py "$binary" --series 2000000 --waves 2 --out capacity.json
```

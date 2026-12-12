# Longer history and low-rate maintenance

The [release build](https://github.com/hourwing/hourwing/commit/b2b6c9ee1dc09f019fba3fa5785e672d7b12fe89) adds rotation across scopes when compacting small parts, incremental staging for WAL appends and timing for waits on the file session and WAL prefix. [Receipts](2026-12-13-maintenance.json) include digests, per-round measurements and validation results. The [previous experiment](2026-12-13-history-budget.md) used the same short workloads.

## History at fixed active cardinality

One Apple M4 Pro with 48 GiB of RAM hosted the client and three two-thread processes on a shared disk. These runs used RF=2, 64 tablets, a shared width of 32, a 256 MiB target per node and batches of 10,000. Separate waves refresh 100,000 hot IDs in five seconds and insert 100,000 distinct historical IDs in the next five. Combined waves refresh 90,000 hot IDs and insert 10,000 historical IDs in the same five seconds.

| Pattern | Rounds | New historical IDs | Tail span (MiB) | Tail slope (MiB/round) | Sampled peak (MiB) | Final points | Result |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| Separate | 8 | 800,000 | 19.9 | 3.730 | 526.1 | 1,801,000 | Pass |
| Separate | 16 | 1,600,000 | 33.9 | 2.958 | 698.5 | 3,401,000 | Pass |
| Combined | 24 | 240,000 | 43.4 | 0.810 | 379.7 | 2,501,000 | Pass |
| Combined | 48 | 480,000 | 66.2 | 2.090 | 443.5 | 4,901,000 | Fail |

The span is the maximum minus the minimum of the three processes’ summed round-end RSS over the last half of each test. A span within 64 MiB passes that finite check. Peak includes full-history export, shutdown and recovery samples. The target controls engine budgets and does not cap process RSS. Over 16 rounds, the minimum of each successive eight-round block moved from 375.9 to 482.2 MiB. A positive slope still warrants longer runs across retention and retry windows.

All four churn workloads met every write deadline. In the 48-round run the low points in successive groups of eight rounds were 299.3, 328.5, 355.4, 350.8, 358.6 and 379.6 MiB. The tail exceeded the original 64 MiB limit by 2.2 MiB. The probe returned status 1. No run recorded swap growth.

The probe checked every acknowledged ID, timestamp and value live, after restart, after older writes and again after a second restart. Each audit checked 64 replica pairs including their roles, epochs and durable and committed positions. The 1,000 additional probe IDs left the active count while their old samples remained readable.

## Two million active IDs

**The five-second deadline still failed.** Both measured waves were late (72.67 and 85.11 ms). At 396,624 acknowledged samples/s the write P50/P99 was 129.64 / 257.67 ms and read P50/P99 was 49.00 / 196.57 ms. All 20 dashboard reads were correct. With 20 reads, nearest-rank P99 is the maximum. The previous point estimate for write P99 was 218.80 ms. This measurement gives no evidence of a write latency improvement.

With four writers and 100 equally spaced batches of 20,000, the last batch has 50 ms before the deadline. Dispatch, encoding and HTTP took 37.86 / 2.27 / 82.47 ms and 7.59 / 4.40 / 123.09 ms. HTTP alone exceeded the remaining time in each wave. Two warm-up waves and two measured waves produced 8,000,000 points, verified in full before and after restart with 64 healthy pairs. The probe exited with status 1. All runs kept the original sync barriers, guardrails and response deadlines.

## Low-rate writes to four scopes

The [small_parts example](../../engine/crates/hourwing-tablet-store/examples/small_parts.rs) drives a single tablet on a real temporary filesystem. One visit per simulated 15 seconds writes four series in each of four scopes, advances the committed watermark and runs a maintenance step. Each build used its own target directory, an identical example and a fresh data directory. This is a file-layout test. The simulated clock does not measure real-time throughput or a replicated cluster.

| Source | Phase | Visits | Live L0 | Live L1+ by scope | L1+ files on disk | L1+ bytes | L1+ allocated bytes | All regular files, allocated bytes |
| --- | --- | ---: | ---: | --- | ---: | ---: | ---: | ---: |
| a72524c | write | 300 | 1 | 10 / 215 / 257 / 257 | 739 | 152614 | 3026944 | 3055616 |
| a72524c | reopened | 409 | 0 | 3 / 3 / 3 / 3 | 12 | 2681 | 49152 | 69632 |
| b2b6c9e | write | 300 | 1 | 8 / 9 / 5 / 7 | 29 | 6356 | 118784 | 143360 |
| b2b6c9e | reopened | 307 | 0 | 3 / 1 / 3 / 3 | 10 | 2251 | 40960 | 61440 |

While writes continued the count of L1 and higher files dropped from 739 to 29. The corresponding allocated bytes declined by 96.1%. Scope rotation gives waiting scopes turns, and small merges can use visits while short L0 files accumulate. The snapshot counts all levels above L0 in the JSON fields named `l1_on_disk` and `l1_live_by_scope`. The snapshots do not measure a peak between observations.

The write snapshot follows the last of 300 scrapes. Reopened includes subsequent idle visits to finish maintenance and a fresh open. Both runs re-read all 4,800 points and checked series IDs, timestamps and values. File allocation is the sum of 512-byte block counts. It depends on the filesystem and excludes directory overhead. The total includes the WAL and metadata. Neither measure estimates cluster compression or bytes per sample at steady state.

## Reproduction

For the cluster tests use a fresh checkout at b2b6c9e. Run serially, inspecting the JSON even when a command exits with status 1. The 48-round mixed probe and the two-million probe failed their respective resource and timing checks here.

```sh
(cd engine && cargo build --locked --release -p hourwing --bin hourwing)
binary=engine/target/release/hourwing
for n in 8 16; do
  python3 -B bench/product-path/churn.py "$binary" --series 100000 --rounds "$n" --batch 10000 --period 5 --node-target-mib 256 --out "rotate-$n.json"
done
for n in 24 48; do
  python3 -B bench/product-path/churn.py "$binary" --series 90000 --cold-per-period 10000 --rounds "$n" --batch 10000 --period 5 --node-target-mib 256 --out "mixed-$n.json"
done
python3 -B bench/product-path/capacity.py "$binary" --series 2000000 --waves 2 --out capacity.json
```

For each small-file run copy the example linked above into the same relative path in a fresh checkout at the indicated source revision. From its engine directory run this command with a separate Cargo target directory per checkout.

```sh
cargo run --locked --release -p hourwing-tablet-store --example small_parts -- --rounds 300 --scopes 4 --series 4
```

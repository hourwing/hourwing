# Online expansion with five-second samples

Revision 0aa1d76 ran in release mode on one Apple M4 Pro with 48 GiB of memory. The probe wrote the same 200,000 active series every five seconds and ran two dashboard queries per second while adding one storage process at a time.

| Stage | Write p99 | Query p99 | Replica pairs verified |
| --- | ---: | ---: | ---: |
| 3 nodes | 125.51 ms | 75.84 ms | 64 / 64 |
| 3 → 4 | 135.31 ms | 76.28 ms | 64 / 64 |
| 4 nodes | 182.24 ms | 97.14 ms | 64 / 64 |
| 4 → 5 | 431.37 ms | 195.84 ms | 64 / 64 |
| 5 nodes | 431.46 ms | 358.60 ms | 64 / 64 |
| 5 → 6 | 909.23 ms | 542.06 ms | 64 / 64 |
| 6 nodes | 354.33 ms | 292.92 ms | 64 / 64 |

Across the three joins, write p99 was **909.23 ms** and read p99 was **542.06 ms**. Of 26 scheduled cycles, 0 missed the deadline. No read or write requests failed. All 5,600,000 acknowledged samples matched on readback, including two warm-up cycles.

Offered load was fixed at 40,000 samples/s. Each stage had fewer than 100 requests of each type, so each stage’s p99 is its maximum. Peak multi-host throughput and the 10M-series target remain open. [Download the raw measurements](2026-12-12-release-expansion.json).

## What the numbers cover

The release-profile executable used two worker threads per process, 64 tablets, a shared width of 32 for one tenant, and two durable replicas. The probe sent batches of 20,000 samples and issued two dashboard queries per second. Both the wall clock period and the simulated sample interval were five seconds. This is a development machine with other desktop workloads, outside the independent-host release gates.

The client did not retry requests. It timed each request from its scheduled start, including queue time. A cycle was late if any of its writes finished after the cycle deadline. A request can therefore succeed and still be late. Queries alternated between a single series, grouped rates, and a range query against previously acknowledged data. The report separates steady stages from stages in which a storage process joined. Join stages end on a whole collection cycle.

- Across the run, 260 timed writes and 260 queries completed. The two warm-up cycles count toward samples verified but stay outside the latency population.
- The three joins took 7.006, 8.041, 8.834 seconds in order. Pooled nearest-rank latency during expansion covers 60 writes and 60 reads. P50 was 102.77 ms for writes and 60.93 ms for reads.
- The first three processes kept their PIDs. The final active series per node were 34,080 / 34,046 / 31,288 / 34,047 / 35,156 / 31,383. Nodes 4–6 took 100,586 existing series (50.29%). Maximum deviation from the mean was 6.14%.
- Each stage ended with matching epochs, committed positions and durable positions on distinct primary and secondary processes for every tablet. The final export via node 6 compared every series ID, timestamp and value against the write ledger. These checks apply to this run. They do not cover power loss, damaged media, or all scheduling conditions.

## What happens under contention

A separate workspace test ran several process clusters concurrently on this host. The online expansion test received an HTTP 503 on one write wave. A leader-crash test also received a 503 during failover. Both cases passed in a complete rerun with `RUST_TEST_THREADS=1` (625 tests in 63 suites). The [protocol report](2026-12-12-m1-version-negotiation.md) records the parallel run. These failures are outside the 260 timed writes above.

The default CI job now runs Rust tests serially. This keeps unrelated test clusters from competing for the same disk. Clients within the expansion test still read and write concurrently. The engine's replica requirements, timeouts and test assertions are unchanged. Availability under concurrent heavy workloads remains an open test case.

## Reproduce

Use a clean checkout, a Rust toolchain matching the repository, and Python 3.11 or later.

```bash
git clone https://github.com/hourwing/hourwing.git
cd hourwing
git checkout --detach 0aa1d7672087c18c4ac4dbf27b0476a0a9daa26b
(cd engine && cargo build --release --locked -p hourwing --bin hourwing)
python3 -B bench/product-path/online-scale.py engine/target/release/hourwing \
  --series 200000 --batch 20000 --waves 5 --period 5 --sample-step 5 --qps 2 \
  --out run.json
```

The [published receipt](2026-12-12-release-expansion.json) adds a schema number and build provenance to the probe output. It records the binary and script SHA-256 digests for this installation. The executable digest can vary with toolchain and build paths. See [the probe](../../bench/product-path/online-scale.py) for the sample ledger and the exact checks.

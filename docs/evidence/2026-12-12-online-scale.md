# Online expansion with active series and live queries

**2026-12-12 · Development measurement · One host · M1-G8 remains open**

See the [follow-up latency comparison](2026-12-12-online-scale-latency.md) for the changes prompted by the late waves below.

## What changed

The original three storage processes keep serving. The operator [appends one authenticated peer](../configuration.md#online-storage-expansion) at a time. The initial three control-plane voters stay in place. Each new storage node receives the catalog as a non-voting Raft learner. The leader commits a target placement for whole tablets using primary counts and the active series reported by each primary. At most 32 copies start in a planning pass.

The old primary keeps serving while the new secondary takes new WAL writes and streams earlier samples. The old secondary is retained until both active replicas verify coverage. Planned primary handoff requires revocation by the current holder and installation of the secondary epoch. The former primary rejoins as the secondary. A tablet retains its ID and time history. The storage role change moves the primary's active-series accounting as well. The HTTP coordinator can refresh routing and retry during a transition, preserving the original write identity and quota charge. Requests still require lease checks and two durable copies before a write ACK.

## Workload and checks

The [online probe](../../bench/product-path/README.md#online-scale-probe) used one Apple silicon development machine with 48 GiB of RAM, loopback TLS, real WAL sync, two server threads per process and the optimized Cargo test profile. The cluster started at three nodes with RF=2 and 64 tablets. One named tenant used shared width 32. No process or disk was replaced between stages of a run. Each run started on fresh disks.

- Every round updated the same 200,000 series of one counter, in ten 20,000-sample writes. Two seed rounds preceded timing. No new series were introduced during expansion.
- Two dashboard requests per second rotated between a single series, five-minute rates grouped by instance, and a rolling range query summing five-minute rates. Expected answers use the preceding acknowledged round. Queries and writes use the previous set of ingress nodes while each new process joins. All current ingresses participate in the next steady phase.
- No client retries. Each successful run requires HTTP 204 for every write, correct panel answers and dual coverage after each addition. At the end node 6 exports all series in 20 groups. Every ID, millisecond timestamp and value must match the acknowledged rounds, including seeds and all transitions. A query that interpolates a missing point cannot satisfy this check.
- The clock for latency starts at the scheduled request time, including queueing. A late round is one whose last write ACK arrived after its next scrape deadline. The next round keeps the original schedule. The client can catch up after a delay. Averages therefore need to be read alongside lag.
- Join duration runs from certificate issuance through admission, handoff, final coverage, installed epochs and readiness, sampled at 400 ms intervals. Transition phases end at the next completed scrape. Steady phases use equal numbers of rounds. Small samples make the nearest-rank p99 the observed maximum for stages with fewer than 100 requests.

[Machine-readable receipts](2026-12-12-online-scale-receipts.json) include distributions, single-series and aggregate latency, staging backlog and each measured executable's SHA-256. The working tree was based on `cab6825`. Between the accelerated run and the real-time run an equivalent secondary-selection iterator replaced checked unwraps to pass Clippy.

## Real-time collection every 15 seconds

With a 15-second cadence the client offered 13,333 samples/s. All 150 timed batches and 450 panel requests succeeded. None of the 15 measured rounds finished late. The final export verified all 3,400,000 acknowledged points. Across the three transitions the slowest write took 1.11 seconds and the slowest read took 1.60 seconds.

| Phase | Join s | Timed writes / reads | ACK samples/s | Write p50 / p99 ms | Read p50 / p99 ms | Late rounds | Max lag ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 3 steady | — | 30 / 90 | 13,333 | 82.87 / 143.45 | 71.71 / 105.63 | 0 / 3 | 0.00 |
| 3 → 4 | 10.532 | 10 / 30 | 13,331 | 127.16 / 785.17 | 62.08 / 1300.26 | 0 / 1 | 0.00 |
| 4 steady | — | 30 / 90 | 13,330 | 103.92 / 155.62 | 68.97 / 98.00 | 0 / 3 | 0.00 |
| 4 → 5 | 7.646 | 10 / 30 | 13,324 | 136.26 / 1111.37 | 79.62 / 1080.96 | 0 / 1 | 0.00 |
| 5 steady | — | 30 / 90 | 13,331 | 106.11 / 228.07 | 70.20 / 117.65 | 0 / 3 | 0.00 |
| 5 → 6 | 9.621 | 10 / 30 | 13,326 | 104.93 / 1057.79 | 72.61 / 1603.19 | 0 / 1 | 0.00 |
| 6 steady | — | 30 / 90 | 13,331 | 116.19 / 175.99 | 76.24 / 102.68 | 0 / 3 | 0.00 |

## Accelerated collection every five seconds

Sample timestamps advance by 15 seconds per round. The client offered 40,000 samples/s and two queries/s. All 280 timed batches and all 280 dashboard requests succeeded. The final audit found all 6,000,000 acknowledged samples. Two of the eight transition rounds finished late. The worst lag was 2.36 seconds during the last join. All 20 steady rounds met the deadline. At this fixed input rate the six-process steady write p99 increased from 110 to 262 ms and the read p99 increased from 124 to 154 ms.

| Phase | Join s | Timed writes / reads | ACK samples/s | Write p50 / p99 ms | Read p50 / p99 ms | Late rounds | Max lag ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 3 steady | — | 50 / 50 | 39,990 | 83.07 / 109.80 | 76.61 / 123.92 | 0 / 5 | 0.00 |
| 3 → 4 | 9.485 | 20 / 20 | 39,991 | 108.58 / 1495.40 | 84.88 / 1466.92 | 0 / 2 | 0.00 |
| 4 steady | — | 50 / 50 | 39,987 | 97.08 / 151.27 | 89.86 / 121.76 | 0 / 5 | 0.00 |
| 4 → 5 | 10.980 | 30 / 30 | 39,973 | 171.97 / 1617.44 | 95.83 / 1586.91 | 1 / 3 | 369.86 |
| 5 steady | — | 50 / 50 | 39,983 | 116.58 / 199.68 | 96.35 / 123.89 | 0 / 5 | 0.00 |
| 5 → 6 | 13.517 | 30 / 30 | 39,990 | 192.91 / 2864.45 | 108.37 / 3190.19 | 1 / 3 | 2364.51 |
| 6 steady | — | 50 / 50 | 39,990 | 118.61 / 262.17 | 95.74 / 153.71 | 0 / 5 | 0.00 |

## Where the existing series went

| Storage nodes | Primaries | Active series on each primary node | Largest deviation from mean series |
| ---: | --- | --- | ---: |
| 3 | 22, 21, 21 | 69,115 · 65,650 · 65,235 | 3.67% |
| 4 | 16, 16, 16, 16 | 50,001 · 50,018 · 49,988 · 49,993 | 0.04% |
| 5 | 13, 13, 13, 13, 12 | 40,366 · 40,398 · 40,422 · 40,406 · 38,408 | 3.98% |
| 6 | 11, 11, 10, 11, 11, 10 | 34,080 · 34,046 · 31,288 · 34,047 · 35,156 · 31,383 | 6.14% |

Both runs produced this distribution. The mean for six nodes is 33,333.3 series. The original three processes still own 99,414 series. The three new processes own 100,586. These are primary counts, so RF=2 does not double the total.

## Additional disk restart check

After the accelerated run, simultaneous SIGTERM shutdown initiated ordinary departure repairs. The saved catalog still had 11 retained donors with 53 of 64 pairs caught up. Reopening all six data directories with the final executable, without bootstrap, returned all 64 pairs to dual coverage. A second full export through node 2 verified the same 6,000,000 points. This was a separate recovery check after timing. The normal probe stops after its first export.

## Limits and next gate

- These rates measure a fixed offered load. The six local processes share CPU, disk and the same network stack. This experiment does not establish maximum throughput, linear speedup, power-loss survival or capacity at 100 million series.
- A small tenant with limited shared width, an unusually hot tablet, or skew in samples per series can produce larger deviations. This implementation moves whole tablet histories, so retained data size and disk bandwidth affect how long capacity takes to arrive. Each joining node uses the existing 32 MiB/s repair budget.
- The [process regressions](../../engine/crates/hourwing/tests/tablet_product/online.rs) also exercise gateway refresh, history outside the active window, out-of-order writes, interruption of the joining node and reopening the original disks. The formal model and simulation suite do not yet cover every dynamic membership interleaving.
- The [M1-G8 gate](../../ROADMAP.md) still needs six independent hosts, a throughput sweep at fixed latency and error bounds, and separate checks of new series and pre-existing ones. Require every step to keep writes available, primary and series shares within 10% of the mean, and six-host throughput at least 1.7 times the three-host result. Measure churn and sustained backfill before relying on the result for larger workloads.

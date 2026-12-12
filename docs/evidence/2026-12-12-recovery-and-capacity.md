# Returning replicas and catalog I/O under dashboard traffic

This experiment started on December 12, 2026, on one Apple M4 Pro with 48 GiB of RAM
and one shared filesystem. Every server used the product release profile with
synchronous RF=2 writes. All listeners were on loopback. The baseline was
[1e8ec95](https://github.com/hourwing/hourwing/commit/1e8ec950f0b4d33e842b530fee8f6c4a94b83c16)
and the candidate was [b197e97](https://github.com/hourwing/hourwing/commit/b197e9796e6001f1b1f9fce20537015db0b9535b).
The [measurements](2026-12-12-recovery-and-capacity.json) include binary digests,
stage timings, rollout checkpoints and resource stops. A follow-up on
[670507b](https://github.com/hourwing/hourwing/commit/670507b21391ae8a5d210082057dbd7e6803604d)
covered the retry change. Its restart and join trials are identified separately.

## What happened after a restart

A baseline run stopped node 3 and reopened its existing directory. At the 23-second
observation the primary counts were still 43, 21 and 0. The backup counts were
0, 22 and 42. Recovery had restored coverage but left the workload uneven.

The candidate first waited for a healthy, stable catalog. It reused the copy,
verification, revocation and promotion protocol without changing membership. A
complete local copy was preferred when choosing the next primary. The leader used
live series counts to choose among tablets. Equal tablet counts can still hide a
heavy tenant or a full disk.

| Storage processes | Restart order | Time after readiness to observe balanced roles (s) | Final primaries | Final secondaries | Final points |
| --- | --- | --- | --- | --- | ---: |
| 3 | 3, 2, 1 | 4.95, 4.96, 11.58 | 21, 22, 21 | 22, 21, 21 | 40,000 |
| 6 | 6, 5, 4, 3, 2, 1 | 14.54, 18.81, 15.76, 17.31, 17.46, 35.11 | 11, 10, 10, 11, 11, 11 | 11, 11, 11, 11, 10, 10 | 70,000 |

The probe polled every 400 ms plus request time. Each step compared 64 assignments
with both local replicas' roles, epochs and durable and committed sequence numbers.
It then appended 10,000 samples and compared all raw histories. Writes took place
between restarts. The times measure convergence after readiness. They cannot establish
an outage duration or the success rate of writes during a restart.

## Writes during a departure and return

Six writers each sent one point at a time to a surviving ingress of a fresh
three-process, 32-tablet cluster, pausing 20 ms after each response. The probe
signaled a member after 10 s, kept it down for one second following exit, then
reopened its original disk. Writes continued for 45 s after relaunch. The
writers did not retry. The request count depends on server latency.

The first planned leader restart on b197e97 returned 36 HTTP 503 responses.
Thirty came from writes started in the first two half-second buckets at the
signal. Six came from the bucket starting 8 s later, during recovery. Other
requests succeeded in each bucket. The last failure at 8.32 s therefore does
not describe a continuous outage.

The leader now signals a departure or replica change in its routing reply.
On a temporary unavailability the ingress can refresh the route in a cluster
that never added a node. Retries use the original write identity and existing
four-second budget, subject to shorter query deadlines. Every attempt still
checks the lease and requires both replicas to confirm durable storage.

| Revision | Action | HTTP 204 | HTTP 503 | Longest write (s) | Acknowledged points read back | Matched pairs |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| b197e97 | Stop leader | 3,739 | 36 | 0.61 | — | — |
| 670507b | Stop leader | 4,591 | 0 | 0.68 | — | — |
| 670507b | Stop leader | 4,152 | 0 | 0.78 | — | — |
| 670507b | Stop leader | 4,571 | 0 | 0.62 | 4,571 | 32 |
| 670507b | Stop follower | 4,415 | 0 | 0.75 | 4,415 | 32 |
| 670507b | Kill leader | 4,624 | 183 | 0.16 | 4,624 | 32 |

The last three runs also compared an external ledger of HTTP 204 responses
with the exported worker, series, timestamp and value. The probe then checked
the identities, roles, epochs and durable and committed positions over mTLS.
The returning members in the two planned ledger runs reported 438 and 84 rows
of backfill. They kept three existing histories each. The aggregate counters
do not separate missing writes from any pre-existing history copied during
redistribution. The no-recopy criterion remains open.

With SIGKILL there was no departure notice. The last failure ended 1.50 s
after the signal. Three additional points were visible despite a 503. Clients
must treat the outcome as uncertain and preserve the original request when
retrying. This short stop tested a process restart on an intact disk. A lost
host, long outage or network partition could affect more writes for longer.

## Managed joins with writes in flight

Each run started a new three-member cluster using `hourwing start`, one gateway,
64 tablets and a wide tenant. The original processes kept running while nodes 4, 5
and 6 joined in sequence. Two initial waves preceded measurement. Every five seconds
the same 200,000 counters were updated in ten batches of 20,000 spaced 500 ms apart.
One additional request wrote 1,000 previously unseen IDs. Each second the client
issued two dashboard queries, cycling through one series, rate by instance and
a range rate sum. The client checked the last acknowledged wave. It never retried
a failed data request.

| Build | Timed waves | Write P50 / P99 (ms) | Query P50 / P99 (ms) | Longest write / query (ms) | Join range (s) |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1e8ec95 | 12 | 102.70 / 939.76 | 35.03 / 925.69 | 1,259.77 / 1,203.84 | 6.79–8.18 |
| b197e97 | 12 | 96.19 / 443.44 | 38.71 / 328.77 | 726.33 / 456.76 | 5.78–6.48 |

These are pooled nearest-rank percentiles from two complete runs per build,
120 fixed-series writes and 120 queries per build. Each P99 is the second slowest
observation. The median query took about 4 ms longer. All 132 timed write requests
per build, including rotating IDs, succeeded. Each build returned the exact
3,216,000 acknowledged timestamps and values before and again after a full restart.
All 64 pairs passed the direct checks at each node count and after reopening.
Background self-monitoring can advance local watermarks. No watermark recheck
was needed in the four measured runs.

The original client deadline includes collecting futures and logging progress.
The baseline missed zero deadlines. The candidate recorded one 12.79 ms overrun.
The slowest fixed batch of that wave returned after 443.44 ms against its 500 ms
slot. The original probe did not record the rotating request's acknowledgment
separately, so this run cannot attribute the overrun to logging or storage.

The run order was candidate, baseline, baseline, candidate. One additional baseline
attempt ended when an outbound connection occupied a future join listener port.
The incomplete attempt supplied no percentiles. Both builds in the second pair
used prechecked ports below the common ephemeral range. An earlier exploratory
run per build also completed without a deadline miss, with write/query P99 of
999.98/847.72 ms and 367.81/244.06 ms respectively. Those summaries lack per-request
samples and are excluded from the pooled numbers.

One follow-up run on the same candidate captured the rotating acknowledgment as
well as the original coordinator delay. All six waves met both deadlines. The
latest write acknowledgment was 4.641 s into its wave. The longest rotating
request took 624 ms. The 60 fixed writes and 60 queries had P99 of 558.81 and
657.64 ms. All 1,608,000 points matched before and after reopening. This extra
run is reported separately because only the candidate used the added timer.

One additional run on 670507b took 6.74, 5.75 and 6.88 s to add nodes 4,
5 and 6. All 66 timed writes and 60 dashboard queries succeeded. All six
waves met the deadline, with the latest acknowledgment at 4.739 s. Fixed
write P50/P99 was 98.07/540.61 ms and query P50/P99 was 35.55/537.35 ms.
With 60 samples per distribution the nearest-rank P99 is the maximum. All 64
pairs matched at each checkpoint. The exports before and after reopening
each contained exactly 1,608,000 expected points. This single run is separate
from the paired comparison above.

## What changed on the critical path

An instrumented intermediate run reached 939 ms for catalog installation and 920 ms
waiting for the WAL gate. Its longest file sync was below 50 ms. The immutable radix
index was opening and reading the same pack for many short paths, with separate
writes for headers, sizes and bodies. The reader now reuses up to eight handles with
one 64 KiB window each during a traversal. The writer coalesces sequential writes
and checks that the complete pack has been written before syncing and publishing.
The two candidate runs saw maximum enrollment installation times of 193 and 291 ms
and WAL gate waits of 156 and 262 ms across the storage processes before restart.
The stages overlap. These maxima cannot be summed or used to isolate the contribution
of any one change.

The serving process also prepares promotion indexes off the WAL gate. It checks
the identity snapshot and slot maxima again under the gate and rebuilds on change.
A role transfer drops the outgoing activity index and only recovers the incoming
tablet's active IDs. None of these changes relaxes the replica, lease, commit,
checksum, timeout or query coverage requirements.

## How far the one-host workload got

The capacity run used three storage processes, two worker threads per process,
four client writers, 64 tablets, one tenant with shuffle width 32 and RF=2.
The client generated four labels per series and held one metric's templates
in memory. Each new metric added 200,000 distinct series. The dashboard always
read the first metric. Two untimed waves populated the cluster, followed by two
timed waves at a five-second cadence. Each timed wave included ten queries.
This short run can expose saturation but cannot demonstrate a steady memory plateau.

| Active IDs | Offered / acknowledged points per second | Write P99 (ms) | Read P99 (ms) | Late waves | Raw points verified twice |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 200,000 | 40,000 / 40,000 | 121.26 | 82.64 | 0/2 | 800,000 |
| 1,000,000 | 200,000 / 200,000 | 115.48 | 92.81 | 0/2 | 4,000,000 |
| 3,000,000 | 600,000 / 592,792 | 304.47 | 278.34 | 2/2 | Incomplete |

The first two runs verified all 64 durable pairs and exported every raw ID,
timestamp and value both live and after reopening. At three million, all timed
writes and 20 dashboard queries succeeded, but the waves missed the deadline by
127.72 and 121.59 ms. The host reached its memory warning level during history
verification and the client shut down all three processes. The timed result
alone does not establish the correctness of the full history.

At three million the client spreads 150 batches across five seconds. The final
batch has only 33 ms remaining, against 127 ms median scheduled write latency.
The same deadline includes client queueing and resource sampling. This explains
why a short run can come close to the offered throughput and still miss a scrape.
The client sent each request once and kept the original deadlines.

The per-process cache and admission target was 1,024 MiB. The largest sampled
process reached 221, 603 and 1,459 MiB respectively. The machine was already
using over 11 GiB of swap. The pressure stops depend on the host's available
headroom. An earlier build, before catalog buffering, completed two five-million-ID
warmup waves and hit elevated pressure in the timed stage. Its incomplete record
is included separately.

After macOS returned to normal pressure, the three-million run was repeated with
a 256 MiB cache and admission target and a warmup paced at 100,000 samples/s.
The timed waves still offered 600,000 samples/s with the same four writers.
All queries passed, all 64 pairs matched and both full exports contained exactly
12,000,000 expected points. The largest sampled process reached 1,351 MiB. After
reopening, process RSS ranged from 338 to 443 MiB.

Throughput fell to 395,234 samples/s and the two waves finished 2.79 and 5.18 s
late. Write and query P99 measured from the intended schedule reached 5,134 and
3,018 ms. The longest HTTP handlers observed inside the three processes were
418 ms for writes and 301 ms for queries. A late wave delays the next wave's
submissions. The client keeps the original schedule, so backlog contributes to
these percentiles. Both the warmup and the memory target changed. This run
cannot isolate the effect of reducing the cache alone.

At five million IDs on the buffered build, each process used a 512 MiB target.
Two warmup waves ran at 125,000 samples/s. The first timed wave offered one
million samples/s and took 9.261 s. During the second, the host pressure alarm
stopped the run after the client had submitted 112 of 250 batches. The highest
sampled process RSS was 1,429 MiB. Neither the five-million history nor a
ten-million workload has been verified. The target controls cache and admission
decisions. The resident identity directory, primary allocator and other
allocations can exceed it.

## Reproduction

Use the same probe checkout for both binaries. Build the server separately on
each revision with `cargo build --release --locked -p hourwing --bin hourwing`
from its `engine` directory. Use this checkout for the following commands.

```sh
binary=engine/target/release/hourwing
python3 -B bench/product-path/managed-scale.py "$binary" --series 200000 --out joins.json
python3 -B bench/product-path/rebalance.py "$binary" --nodes 3 --restarts 3
python3 -B bench/product-path/rebalance.py "$binary" --nodes 6 --restarts 6
python3 -B bench/product-path/failover-probe.py "$binary" run-leader leader 1 stop
python3 -B bench/product-path/failover-probe.py "$binary" run-follower follower 1 stop
python3 -B bench/product-path/failover-probe.py "$binary" run-crash leader 1 kill
python3 -B bench/product-path/capacity.py "$binary" --series 200000 --out capacity.json
```

Run only one local cluster at a time. Repeat `managed-scale.py` twice per binary
with distinct output names. The second run in each pair used the updated listener
selection. The latest probe retains the coordinating thread's deadline and also
reports `ack_lag_ms`.

Raise `--series` to 1000000 and then 3000000 only if the previous run finished
without a pressure alarm. Keep each JSON file. `completed` covers the ledger
and `within_deadlines` covers the scrape schedule. A failed or aborted run may
contain timings without either verified history or proof of recovery.
For the smaller target, use `--series 3000000 --node-target-mib 256 --warmup-rate 100000`.
The interrupted five-million trial used `--series 5000000 --node-target-mib 512
--warmup-rate 125000 --rss-mib 9216`. The host pressure guard remained active.

## Scope

One host shares its memory, scheduler and disk across all members. These short
runs establish neither an independent-host failover bound nor a peak ingestion
rate. Independent power-loss tests, the six-machine throughput gate and the
100-million-series workload remain open.

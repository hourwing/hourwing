# Memory pressure, replica reuse and backup on one host

These measurements use [the current engine and probes](https://github.com/hourwing/hourwing/commit/69e50e4820982220c267172fa7bfbecfd1d1dad3) from 13 December 2026. See the [machine-readable results](2026-12-13-local-pressure.json) for acknowledgement counts, query timings, resource samples, exit statuses and repair events. All clusters ran on loopback on one 48 GiB Apple M4 Pro with macOS. Each node had its own data directory. They shared one host, disk, memory pressure and failure domain. No test here qualifies for independent-host G7 or G8.

The Rust release binary had SHA-256 `4306106c32bea7839e91a43d47284d181985b415381c46382e0c20d254e7f176`. The workload generator shared the host. The resource checks retained the 12 GiB disk reserve, the host memory pressure check and the existing swap growth and RSS thresholds. Tests ran serially. The short measurements include scheduling delay. A nearest-rank P99 over fewer than 100 requests equals the maximum.

## Local expansion and restart

`hourwing start` launched three storage processes with one gateway. Each join moved whole tablets with RF=2, leaving the three voters and client address in place. The probe used 64 tablets, one large tenant spread over 32 routes, 200,000 recurring series and 1,000 new IDs per wave. Two setup waves preceded six timed waves. Each wave offered ten batches of 20,000 fixed series, one rotating batch and ten dashboard queries within five seconds.

| Join | Join time (s) | Timed waves | Late ACKs by wave |
| --- | ---: | ---: | ---: |
| 3 to 4 | 6.720 | 2 | 0 |
| 4 to 5 | 6.751 | 2 | 0 |
| 5 to 6 | 5.943 | 2 | 0 |

Fixed-series writes had P50/P99 of 96.15/458.35 ms across 60 batches. Queries had P50/P99 of 38.13/380.61 ms across 60 requests. The longest rotating write took 260.193 ms. The first three storage PIDs stayed in place. The probe checked all 64 pairs at each size and after restart. Both raw exports matched 1,600,000 fixed samples and 8,000 rotating samples. This test measures an offered rate. It cannot establish maximum throughput or physical scale-out efficiency.

## Small query budget and recovery

Each of three nodes had a 16 MiB target and 4 MiB of shared query credit. All three attempts to return 20,000 series at once received HTTP 503 with `errorType=query_memory`. Multiple workers can record rejection for one request. Peak accounted query bytes were 4,194,298, 4,194,086 and 4,194,303, below the 4,194,304 limit. Every node returned to zero. A subsequent RF=2 write, point queries, grouped rates and range rates succeeded. The probe exported 60,000 points in partitions and checked 64 replica pairs. Allocator overhead and parts of evaluator and metadata scratch memory remain outside the pool.

## Replica reuse

Six writers continued during a graceful stop, a one-second pause and a restart of one process at a time. These are separate three-process clusters with 32 tablets.

| Returning role | HTTP 204 / checked | Max write latency (s) | Populated tablets reused | Copied sample rows | Already covered or in the old prefix |
| --- | ---: | ---: | ---: | ---: | ---: |
| Control leader | 4,032 / 4,032 | 0.50 | 21 / 21 | 430 | 0 |
| Follower | 4,008 / 4,008 | 0.82 | 22 / 22 | 81 | 0 |

All 32 pairs matched after each return. The audit compares per-page origin sequences to a pre-stop watermark and each enrollment. Every copied sample belonged to the missing tail. No event fell out of the bounded log. These runs cannot establish behavior during hard power loss, a long outage, or simultaneous disk stalls. The [accounting notes](../../bench/product-path/return-prefix.md) explain the byte and sequence counters.

### Abrupt process loss

We repeated the two role tests with SIGKILL, waiting 12 seconds before restarting the victim. Writers continued sending one point per request through a surviving ingress. This tests election and repair after process loss. The host, its disk and the OS page cache survived.

| Returning role | HTTP 204 / verified | HTTP 503 | Visible despite 503 | Last observed failed write after signal (s) | Copied tail rows |
| --- | ---: | ---: | ---: | ---: | ---: |
| Control leader | 4,063 / 4,063 | 750 | 11 | 7.34 | 256 |
| Follower | 3,821 / 3,821 | 784 | 11 | 7.49 | 278 |

Every acknowledged point was present exactly once. The 22 additional visible points illustrate why a client must preserve the original request bytes, tenant and timestamps when retrying an uncertain write. The probe itself did not resend failed calls. The returning nodes reused 21 and 22 populated prefixes. Neither run reported a copied sample inside a known prefix. Both reached 32 complete pairs. Some shards refused writes during failover, so these runs do not establish uninterrupted availability.

## Offline recovery

The [offline probe](../../bench/product-path/offline-restore.py) refused a backup of a running cluster. It wrote 20,000 series, expanded to six storage processes, wrote another wave, checked both copies and stopped all processes. Create, verify and restore reported the same digest for 275 files and 16,240,445 bytes. A fresh directory returned all 40,000 points. After another wave, all 60,000 points matched before and after an additional restart, with 64 replica pairs at each audit. This requires downtime. Use the [runbook](../offline-backup.md) to protect the included keys and isolate the original cluster.

## Active series with dashboard traffic

Three storage processes ran with two worker threads each, a 1,024 MiB target per node, RF=2, 64 tablets and 32 shared routes. Four client writers sent four-label series in batches of 20,000. There were two setup waves, then two timed five-second waves with ten dashboard queries each. A query selected a single series or covered the first 200,000-ID metric. Increasing the active set did not increase the query fan-out within that metric.

| Active IDs | Offered / ACK points per second | Write P50 / P99 (ms) | Read P50 / P99 (ms) | Late waves | Raw points checked per pass |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1,000,000 | 200,000 / 200,000 | 74.31 / 194.27 | 40.86 / 94.55 | 0 / 2 | 4,000,000 |
| 2,000,000 | 400,000 / 390,269 | 131.61 / 302.80 | 51.88 / 228.45 | 2 / 2 | 8,000,000 |

Both runs returned 20 correct dashboard responses and verified raw history and all 64 replica pairs before and after restart. The largest sampled process reached 620.5 MiB and 970.9 MiB respectively. The larger run missed the original deadlines by 100.65 and 249.34 ms. Each batch is scheduled evenly through the wave, leaving 50 ms for the last batch at two million active IDs. A late wave reduces the time left for the next. No timeout or admission limit was relaxed. The probe exits successfully after a complete audit even when `within_deadlines` is false. This larger run **fails the five-second target**.

The two-wave result cannot establish sustained throughput. The next capacity test should separate client delay, routing, the WAL barrier and replication latency at two million IDs before increasing the active set. This host approached the disk safety reserve. We stopped the ladder here. Ten million active IDs and a hundred million across independent hosts remain unverified.

## Rotating historical identities

The [churn probe](../../bench/product-path/churn.md) uses three processes with 256 MiB targets, RF=2, 64 tablets and batches of 10,000 points. The alternating workload repeatedly refreshes 100,000 hot IDs, then inserts 100,000 never-before-seen IDs with old timestamps. Each half gets five seconds. Another 1,000 IDs cross the real active-window expiry boundary. After one restart, the probe writes older points to both cohorts, then restarts again. It verifies timestamps, values and labels during four full history exports. The high rotation rate is deliberate. There is no concurrent dashboard in this workload.

| Eight rounds, 901,000 distinct IDs | Previous engine | Current engine |
| --- | ---: | ---: |
| Sampled peak across the run (MiB) | 883.7 | 882.5 |
| After the last timed pair (MiB) | 807.9 | 795.6 |
| First restart, immediately ready (MiB) | 499.5 | 269.9 |
| After first restart and full export (MiB) | 590.9 | 339.8 |
| After late writes, second restart and full export (MiB) | 402.8 | 511.7 |
| Range of the last four paired RSS samples (MiB) | 80.3 | 113.9 |
| Missed deadlines | 0 / 16 | 0 / 16 |
| Final raw points verified | 1,801,000 | 1,801,000 |

These are sums of three processes' resident memory. The baseline was [1967729](https://github.com/hourwing/hourwing/commit/1967729371d4cc9e73572bc673ac1717468bd809). The same workload parameters, writes and audit rules applied. The current probe adds end-of-round metric sampling. These are individual observations on a shared developer machine. The first ready snapshot decreased by 46%, while the peak was nearly unchanged and the final snapshot increased. **Both builds failed the 64 MiB tail-span check.** The script reports failure even when all acknowledged samples match.

In the current run all 1,802,000 replica directory entries were paged after restart. All four audits found 64 matching pairs, 100,000 active series and no paging errors. The last timed sample recorded 200.4 MiB of mapped files, 88.3 MiB of selected heap buffer capacity and 177,879 staged rows. These counters have different units and lifetimes. File bytes include reclaimable pages and cannot be subtracted from RSS to derive anonymous heap use.

The receipts retain three development trials under their binary digests. The first stopped when 45 page preparations fell back to the live index. An alias could precede its definition in a pinned generation. The fix stores the fingerprint with each entry. The second completed eight rounds without fallback but missed the RSS band. Its longer trial kept 100,000 IDs active across 1,701,000 distinct identities and verified 3,401,000 points after two restarts. All 32 timed waves met their deadlines. The last eight RSS readings spanned 278.8 MiB. These trials predate the last sort and telemetry changes.

### Recurring and historical writes in a single period

A separate run sent 90,000 fixed hot IDs and 10,000 new historical IDs every five seconds. Both shared one deadline. The 90/10 split is an example of write traffic, independent of query mix. In 24 periods all writes met their deadlines. The four audits checked 2,401,000, 2,401,000, 2,501,000 and 2,501,000 raw points. Each saw 64 consistent pairs, 90,000 active series and 331,000 distinct IDs. There were no fallback builds or measured increases in swap use.

The sampled aggregate peak was 654.3 MiB. The last 12 round ends spanned **96.6 MiB**, outside the 64 MiB band. From round 16 to round 24 the mapped size held at 52.2 MiB, while tracked heap buffers increased from 69.4 to 92.8 MiB and the eager label cache from 37.6 to 52.2 MiB. Staged rows fell from 180,705 to 159,919. The counters do not explain all RSS growth. Next, separate allocator retention, per-part metadata, old snapshots and resident clean pages on the same schedule. Run across complete retention cycles before making a steady-state memory claim.

## Reproduce

Use a fresh checkout, an empty output directory and sufficient free disk space. Run these commands serially. The churn commands exit nonzero on a deadline or memory miss and retain their JSON. Inspect `within_deadlines` as well as `completed` in capacity results.

```sh
git checkout --detach 69e50e4820982220c267172fa7bfbecfd1d1dad3
(cd engine && cargo build --release --locked -p hourwing --bin hourwing)
binary=engine/target/release/hourwing
probes=bench/product-path
python3 -B "$probes/query-budget.py" "$binary"
python3 -B "$probes/offline-restore.py" "$binary" --nodes 6 --series 20000
python3 -B "$probes/managed-scale.py" "$binary" --series 200000 --out managed.json
python3 -B "$probes/failover-probe.py" "$binary" leader-run leader 1 stop --return-prefix
python3 -B "$probes/failover-probe.py" "$binary" follower-run follower 1 stop --return-prefix
python3 -B "$probes/failover-probe.py" "$binary" leader-loss leader 12 kill --return-prefix
python3 -B "$probes/failover-probe.py" "$binary" follower-loss follower 12 kill --return-prefix
python3 -B "$probes/capacity.py" "$binary" --series 1000000 --waves 2 --out million.json
python3 -B "$probes/churn.py" "$binary" --series 100000 --rounds 8 \
  --batch 10000 --period 5 --node-target-mib 256 --out rotate.json
python3 -B "$probes/churn.py" "$binary" --series 90000 --cold-per-period 10000 \
  --rounds 24 --batch 10000 --period 5 --node-target-mib 256 --out mixed.json
python3 -B "$probes/capacity.py" "$binary" --series 2000000 --waves 2 --out two-million.json
```

The probe work directories include generated credentials. Never publish those directories with measurement results.

# Long leader restarts and recovery under writes

On December 13, 2026, we ran three local storage processes on one Apple M4 Pro with 48 GiB of RAM and one disk. All results below use RF=2. See the [timelines, digests and TLC receipts](2026-12-13-planned-return.json). The candidate contains the engine changes in this report's commit, isolated from concurrent memory and throughput experiments. These tests exercise process outages. They do not establish survival of a disk or host failure.

## Planned stop

Six writers used the same surviving ingress before, during and after a 20-second clean stop of the control leader. The workload used 32 tablets and the default four-tablet tenant width. Each writer slept 20 ms after a reply. They kept writing for 45 seconds after relaunch. This closed-loop load yields different request totals when requests slow down.

| Build | HTTP 204 | HTTP 503 | Last refusal after signal | Export | Matching durable pairs |
| --- | ---: | ---: | ---: | --- | ---: |
| [8733260](https://github.com/hourwing/hourwing/commit/8733260b3cfc6b4e810842dcf01165e6dddc1996) | 4,471 | 1,200 | 65.86 s | HTTP 503 | unverified |
| Fixed | 5,617 | 0 | none | 5,617 exact points | 32 |

The slowest successful write took 0.86 s. A zero refusal window does not bound individual write latency. The leader changed from node 1 to node 2. The final primary counts were 11/11/10, secondary counts 10/11/11.

The previous leader could be selected as a returning replica based on an observation from before the election. In addition, a primary's durable history could extend beyond its enrollment cut. A joining replica that already had the entire prefix then tried to install an empty sequence interval. The new leader requires a fresh offer of placement. Rejoin compares shared epochs and installs only the intersection with the missing suffix. A peer with conflicting committed history requires fresh enrollment. The existing dual durability, lease and coverage checks still apply.

## Three rolling restarts

A separate 64-tablet run wrote a 10,000-series wave before the first restart and after each return. Each process stopped for 10 seconds and reopened its existing disk. These writes are between restarts. The preceding leader test supplies the continuous write check. Times below start when the probe begins checking placement after readiness.

| Restarted node | Time to observe balance | Primaries | Secondaries | Verified pairs | Points exported |
| --- | ---: | --- | --- | ---: | ---: |
| 3 | 6.05 s | 22/21/21 | 21/22/21 | 64 | 20,000 |
| 2 | 4.95 s | 22/21/21 | 21/22/21 | 64 | 30,000 |
| 1 | 4.99 s | 21/22/21 | 22/21/21 | 64 | 40,000 |

During a planned transfer, a remote primary confirms revocation in a second exchange with the current leader. Renewal stays blocked throughout that exchange. A timed-out ownership proposal keeps its own fence until a definitive outcome or an applied ordering barrier. The lease tests cover stale messages from earlier processes, late apply after a timeout and simultaneous proposals.

## Continuous writes through a full rotation

The [rolling probe](../../bench/product-path/rolling-upgrade.py) restarted
nodes 2, 3 and 1, in that order, on their own disks with a ten-second
outage each. It used the **same candidate** at both ends and checked balance
after each step. The allowed refusal burst was 0.5 seconds. All 7,495
requests returned HTTP 204 and all 7,495 samples matched the final export.
The longest interval without an acknowledgement was 0.58 seconds and the
slowest write took 1.00 second. The last placement had 10/11/11 primaries
and 11/11/10 secondaries. This exercises a rolling restart, with no change
of the cluster version. Separate build work and cleanup of stale compiler
objects overlapped this rotation.

## Kill and retry

With width 32 and a 12-second SIGKILL outage of the leader, 4,192 requests succeeded and 522 returned HTTP 503. The last refusal ended 4.75 seconds after the signal, compared with 7.34 seconds in the [earlier trial](2026-12-13-local-pressure.md#abrupt-process-loss). The retry hint can cover the end of the failure detection window. Requests can still fail before a replacement is ready.

The first export recovered all 4,192 ACKs plus eleven points with uncertain replies. The returning process reused all 21 populated prefixes. We then resent the 522 uncertain writes byte-for-byte through the returning ingress and repeated them through a surviving ingress. Both exports contained exactly 4,714 points. The second pass advanced no tablet watermark. We inspected 32 pairs on disk at every cut. This tests retry within the retained ledger window. Clients must still preserve their original request, timestamps and tenant when retrying.

## Capacity addition during writes

The same binary grew a local three-process cluster to six, one learner
at a time. All seven phases passed the 64-pair watermark check. Each
five-second scrape sent the same 200,000 series in ten batches alongside
two dashboard queries per second. Across the three transitions, the 60
writes had a P99 of 487.01 ms and the 60 reads had a P99 of 707.57 ms.
With nearest-rank P99 these are sample maxima. No wave missed its deadline.
All 5,600,000 points, including warmup, matched the export. The new nodes
owned 100,586 of the original active series. This measures a fixed load,
not a six-host throughput ceiling.

## Checks and reproduction

The isolated build passed workspace Clippy with warnings denied, 155 cluster unit tests and 10 interim replica tests. The new bounded TLA+ schedule explored 46 distinct states. Its two probes reached the retained return and restored primary after 28 and 38 states respectively. The schedule constrains one tablet and does not prove every possible distributed execution.

Run each command separately on an idle machine. Use fresh work directories for each probe.

```sh
(cd engine && cargo build --locked --release -p hourwing --bin hourwing)
binary=engine/target/release/hourwing
python3 -B bench/product-path/failover-probe.py "$binary" planned leader 20 stop --planned-gate
python3 -B bench/product-path/rebalance.py "$binary" --restarts 3 --down 10
python3 -B bench/product-path/rolling-upgrade.py "$binary" "$binary" rotation --down 10 --max-burst 0.5
python3 -B bench/product-path/failover-probe.py "$binary" crash leader 12 kill --return-prefix --retry-uncertain
python3 -B bench/product-path/online-scale.py "$binary" --series 200000 --batch 20000 --period 5 --sample-step 5 --waves 5 --qps 2 --out expansion.json --fail-on-late
python3 -B specs/tla/run_tlc.py --placement-only
```

To reproduce the baseline, build the earlier commit in a separate checkout and use that checkout's probe with `leader 20 stop` and no optional flags.

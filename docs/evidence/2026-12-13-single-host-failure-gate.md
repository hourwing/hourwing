# Single-Host Failure Gate

- **Date**: 2026-12-13
- **Code**: `a02073d`, the `x86_64-unknown-linux-gnu` archive built by the release dry run `v0.1.0-dryrun7` (SHA-256 prefix `e71a7a11`, `hourwing 0.1.0 (peer protocol 1, cluster versions 1)`).
- **Environment**: the fixed Linux build host: 4 vCPU, 16 GiB, Ubuntu 24.04, kernel 6.8. Each process keeps its data on its own ext4 file system on a device-mapper device over a loop device backed by a sparse file on the host's cloud disk. An unrelated demonstration cluster ran on a second disk of the same host throughout (load average 3.5 to 8). The three processes share one kernel and clock. Compare these numbers only with each other.
- **Verdict**: Passes. Ten runs injected 60 faults: 16 power cuts of every disk at once, 24 power cuts of one process's disk (8 of them lasting 15 seconds), 12 network partitions and 8 slow-disk periods. All 222,602 acknowledged requests (2.2 million samples) read back with every sample and value after every fault, no sample that a check had seen disappeared, every run ended with balanced placement and matching copies of all 32 tablets, and every process stopped cleanly. The gate found two availability problems that lose no data. After a partition heals, the voter that was cut off forces a Raft election, and writes keep being refused for 1.5 to 2.5 s instead of under 1 s. One slow disk slows every write in the cluster about 35-fold, because nothing moves replicas off it.

## 1. The Probe

[`failure-gate.py`](../../bench/product-path/README.md#single-host-failure-gate-failure-gatepy) starts a three-process RF=2 cluster with 32 tablets. Six writers each send one request every 20 ms, rotating over the processes that are up. A request carries 10 samples, one for each series of its writer, at the same timestamp, so nearly every request writes to tablets with replicas on all three processes. The probe records the outcome of every request as an external ledger. After 20 to 40 seconds of writes it injects a fault, ends it, waits until every tablet has a leased primary and a caught-up secondary, and exports every series to check the ledger: every acknowledged request must be visible with all its samples and values, and no sample that an earlier check saw may disappear, acknowledged or not. A refused request may be absent, partly or fully visible. At the end the writers stop, the probe waits for balanced placement, checks the ledger once more, compares the durable positions of both copies of every tablet and stops the processes with `SIGTERM`.

- **Power cut** (`power-host`, `power-node`): one shell command suspends the devices without freezing their file systems, loads `dm-flakey` tables that fail every write and flush, and resumes them. Then every affected process gets `SIGKILL`. Nothing written after the switch reaches the disk, and what only the page cache or an uncommitted ext4 journal held is lost. After `--down` seconds the probe unmounts the file systems, restores the linear tables, mounts them again (ext4 replays its journal) and starts the processes on their data. `power-host` cuts all three disks; `power-node` cuts the disk of one process, alternating between the control-plane leader and a follower.
- **Partition** (`partition`): every process runs in its own cgroup v2, and `iptables` drops the peer traffic between the two sides for 15 seconds. The cycles rotate through isolating the leader, cutting the link between the leader and one follower, and isolating a follower. HTTP keeps working, so the writers still send a third of their requests to the cut-off process.
- **Slow disk** (`slow-disk`): `dm-delay` delays every write and flush on one process's disk by 50 ms for 20 seconds. The process must count slow syncs (over 100 ms) in `hourwing_storage_slow_syncs_total`.

The writers skip a powered-off process, as a load balancer would, and return to it once `/-/ready` answers. Unit tests in `test_failure_gate.py` cover the ledger comparison, the victim and partition rotation and every failure reason.

## 2. Results

Each fault ran twice with different seeds; the [receipts](2026-12-13-single-host-failure-gate.json) hold every cycle. A refused request got HTTP 503; "no reply" counts requests whose connection failed, mostly while every process was down.

| Fault | Cycles | Requests acked / refused / no reply | Acked requests missing, seen samples lost | Unacked requests fully, partly visible | End of each run |
| --- | ---: | ---: | --- | --- | --- |
| Power cut, all disks | 16 | 53,532 / 5,679 / 3,561 | 0, 0 | 23, 120 | Balanced, 32 of 32 pairs match |
| Power cut, one disk, restarted at once | 16 | 53,256 / 703 / 31 | 0, 0 | 31, 694 | Balanced, 32 of 32 pairs match |
| Power cut, one disk, down 15 s | 8 | 32,754 / 3,934 / 10 | 0, 0 | 20, 3,434 | Balanced, 32 of 32 pairs match |
| Partition, 15 s | 12 | 57,506 / 4,911 / 2 | 0, 0 | 20, 47 | Balanced, 32 of 32 pairs match |
| Slow disk, 50 ms for 20 s | 8 | 25,554 / 0 / 0 | 0, 0 | 0, 0 | Balanced, 32 of 32 pairs match |

Per cycle, in seconds after the fault started (ranges over the cycles of each row):

| Fault | Refused requests | Longest time without an ack | Victim ready | Every tablet covered again |
| --- | ---: | ---: | ---: | ---: |
| Power cut, all disks | 500–791 | 2.1–3.1 | 2.1–3.1 | 2.1–3.1 |
| One disk, leader, restarted at once | 20–116 | 0.6–1.5 | 0.9–1.4 | 0.9–1.4 |
| One disk, follower, restarted at once | 9–38 | 0.4–0.8 | 0.3–0.7 | 0.4–0.8 |
| One disk, down 15 s | 111–758 | 7.9–8.5 | 15.4–15.6 | 18.1–21.3 |
| Isolate the leader | 348–408 | 8.2–9.0 | – | 18.7–23.9 |
| Cut the link between leader and follower | 312–463 | 8.2–8.7 | – | 28.0–30.6 |
| Isolate a follower | 447–468 | 8.1–9.0 | – | 29.2–33.5 |
| Slow disk | 0 | 1.5–3.1 | – | – |

- **Power cut of every disk**: the device switch took 0.11 to 0.25 s, the processes restarted 0.6 to 1.0 s after the cut and every tablet was covered as soon as they were ready. Every write was refused until then. Each process replayed its own WAL and the repair counters of the restarted processes stayed at zero: no replica copied anything. During the cut the errors came from the fail-stop path (`local storage is fail-stop poisoned`, `local primary storage failed during WAL append`) and from refused connections; after the restart, from the election (`control plane node is not leader`) and placement (`RF=2 write placement unavailable`, `temporarily unavailable`).
- **Power cut of one disk**: restarted at once, the process was back long before the 8-second failure detector, so no tablet moved and nothing was copied; writes were refused for at most 1.5 s. Kept off for 15 s, it behaved like a crash: requests that touched its tablets were refused or held until the failure detector fired 7.9 to 8.5 s after the cut, and then interim replicas accepted them. When it returned it kept its data (`enrollments_kept` 18 to 21, `enrollments_fresh` 0) and copied only the 6,291 to 6,986 rows it had missed, all counted as rejoin tail, with no prior-prefix or covered rows. No write was refused after the return.
- **Partitions**: the cut-off process refused every request sent to it for the whole partition (`routing requires a current majority` or `control plane node is not leader`), a third of all requests because the writers rotate. Requests to the majority were held, not refused, until the failure detector moved the cut-off process's tablets to interim replicas: no request was acknowledged for 8.1 to 9.0 s, as after a crash, and the slowest took 8 to 15 s (two hit the writers' 15-second timeout). Isolating the leader elected a new leader in a higher term in all four cycles. Every tablet was covered again 2 to 7 s after an isolated leader returned, and 12 to 17 s after a returning follower had caught up and taken its replicas back.
- **Slow disk**: no request was refused. The slowed process counted 92 to 97 slow syncs per period and its slowest `fdatasync` took 0.21 to 0.40 s. Acknowledgement latency rose from a median of 30 to 40 ms (p99 80 to 135 ms) to 1.7 to 2.3 s (p99 3.7 to 4.4 s).
- **Refused requests can be stored**: in every fault except the slow disk, some refused requests were visible afterwards. A request whose refusal or lost reply came after its samples were synced is fully visible. A request that spans tablets is not atomic: when one tablet refuses, the samples for other tablets may already be stored. Most partly visible requests come from the 15-second outages, where requests with a sample for the absent process's tablets were refused while their other samples were stored. Clients retry the same request; resent samples rewrite the same values at the same timestamps, as the README's table of client errors states.

## 3. Findings

- **A healed partition forces an election.** After an isolated leader returned, 2 to 26 requests were refused within 0.9 s. After an isolated or cut-off follower returned, 72 to 119 were refused in bursts of 1.5 to 2.5 s (`control plane node is not leader (hint: None)`), while the other requests kept being acknowledged with no gap above 1 s. The cause shows in the Raft term: the cut-off voter kept starting elections it could not win and raised its term each time, so the term in force rose by 7 to 13 across each such cycle (from 2 to 10, 10 to 23 and 24 to 32 in the first run). When the link returned, the higher term ended the leader's term and the cluster re-elected; the same node won in every observed case. An isolated leader does not campaign, so its return raised nothing. Raft pre-vote prevents this: a candidate first asks whether it would win and raises its term only if a majority agrees. OpenRaft 0.10 supports it (`enable_pre_vote`, off by default), but the peer protocol has no pre-vote call, so enabling it needs a new peer protocol version that keeps the current behavior towards peers that only speak version 1.
- **One slow disk slows every write.** RF=2 acknowledges a write only after both copies are synced, so every request with a replica on the slow disk waits for it, and with 10 samples per request that is nearly every request. The six writers, each waiting for its reply, got 52 to 63 requests through in 20 seconds instead of about 2,000. The slow-sync counter and the `sync_data` latency histogram report the disk; only backfill reacts today, by slowing its copies. Moving the primaries and secondaries off a node whose syncs stay slow, as a planned departure does, would bound the damage.

## 4. What It Does Not Cover

- **Writes a disk completed but never flushed.** The loop devices write into the host's page cache, so a completed write survives the cut without a flush: the gate models disks without a volatile write cache. Dropping such writes needs LazyFS or `dm-log-writes`. The G6 simulation covers it in-process, where `CrashFs` keeps only synced data on every simulated crash.
- **Exact simultaneity.** The devices are suspended one after another within 0.11 to 0.25 s, and the processes keep running on failing disks until `SIGKILL`, which exercises the fail-stop path; a real power cut stops them at once.
- **One host.** One kernel, one clock and one cloud disk behind the three file systems. Partitions cut only peer traffic, not HTTP. One fault at a time, each ending before the next.
- **Light load.** Six writers of 10 samples each, about 1,000 samples per second, on a fresh cluster. Long histories, wide tenants and queries during faults are separate items.

## 5. Reproduce

Linux only, with passwordless `sudo` for the device mapper, `losetup`, `mount` and `iptables`. Each run needs an empty or absent work directory.

```bash
python3 -B bench/product-path/failure-gate.py "$HOURWING" "$WORK/power-host" --fault power-host --cycles 8 --seed 1
python3 -B bench/product-path/failure-gate.py "$HOURWING" "$WORK/power-node" --fault power-node --cycles 8 --seed 1
python3 -B bench/product-path/failure-gate.py "$HOURWING" "$WORK/power-node-long" --fault power-node --cycles 4 --down 15 --seed 3
python3 -B bench/product-path/failure-gate.py "$HOURWING" "$WORK/partition" --fault partition --cycles 6 --seed 1
python3 -B bench/product-path/failure-gate.py "$HOURWING" "$WORK/slow-disk" --fault slow-disk --cycles 4 --seed 1
```

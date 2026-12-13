# Single-Node Mode

- **Date**: 2026-12-13
- **Code**: working tree on top of `a72524c`, uncommitted when measured. Release binary with SHA-256 prefix `3a7e1877`. Receipts: [`2026-12-13-single-node-mode.json`](2026-12-13-single-node-mode.json).
- **Environment**: Apple silicon (arm64) macOS laptop with other workloads running, loopback only. These are functional measurements. The throughput figures are paced writes on a shared laptop, not a capacity comparison.
- **Verdict**: Ships. `hourwing start --single-node` kept every acknowledged sample through three crashes and a planned restart in each of two runs. Writes resumed 0.12 to 0.24 s after each signal, and the process refused to start on a lost disk. A cluster still refuses any write it cannot place on two disks. A capacity comparison with the RF=2 cluster on the fixed Linux host is still to be done.

## 1. What Changed

The [design](../design-proposals/single-node-mode.md) adds a mode for one storage process that keeps the only replica of every tablet:

- **Selection**: a genesis manifest whose `peers` lists only node 1. Node 1 is then the only Raft voter, every tablet has primary 1 and no secondary, and the planner has nothing to plan. A one-peer manifest with `join_peers` is refused.
- **Write path**: the primary appends and runs `fdatasync` as before, sends no replication frame, and counts its own synced batch as durable. The commit step still refuses positions beyond the local durable sequence. A missing secondary is accepted only in single-node mode: admission, the route check before the commit advance and before the reply, and the replication step each refuse it in a cluster.
- **Command**: `hourwing start --single-node` creates and locks a private directory, publishes `state/` with one rename and serves the HTTP API from the same process. `hourwing start` without the flag and `hourwing join` refuse a single-node directory before changing it. After the first start, a missing data directory or enrollment marker stops startup with `lost its data`.
- **Visibility**: a startup warning, `replication_factor` and `durability` in `/api/v1/status/cluster` (clusters report 2), `RF=1 | WARNING` in `hourwing status`.
- **Compatibility**: no new Raft command, no new disk format, no cluster version raise. Builds without the mode refuse a one-peer manifest at startup.

## 2. Correctness Checks

- **TLA+**: unchanged. The mode adds no step between nodes, and the dual-disk invariant does not apply by design.
- **Workspace**: `cargo test --workspace` ran 813 tests with no failures (one ignored by design). `cargo clippy --workspace --all-targets -- -D warnings` and `cargo fmt --check` are clean.
- **G6-3 v2 fault matrix**: 1,000 seeds of 20 steps found 0 invariant violations and 0 harness errors in 319 s, with 9,280 of 9,579 attempted samples acknowledged. It ran again because the control plane now takes its voters from the genesis manifest.
- **New tests**:
  - `single_node_mode_keeps_acknowledged_writes_and_never_reinitializes_a_lost_disk` starts the command as a real process and checks the status fields, the single voter and the eight unpaired tablets. It writes 200 samples, kills the process with `SIGKILL` and restarts it, stops it with `SIGTERM` and restarts it, and reads every sample back each time. It then replaces the data directory with an empty one and expects a refusal that leaves the directory empty. In the final debug run the first write after a `SIGKILL` restart was acknowledged after 147 ms. `SIGTERM` exited after 5 ms, and the first write after that restart took 151 ms.
  - Unit tests cover the manifest rules, the single voter, a planner that reports no stuck tablet, `cert --nodes 1`, the argument parser, the directory layout and the refusal of cluster commands on a single-node directory.

## 3. Crashes and a Planned Restart Under Writes

[`single-node.py`](../../bench/product-path/README.md#single-node-mode-single-nodepy) ran six writers, each sending 10 new samples per request every 20 ms, against a fresh process with 8 tablets and 4 threads. After 20 seconds of steady writes it sent `SIGKILL` three times at random moments, restarting at once, then `SIGTERM` and a restart. Times are seconds. "To ready" and "to first ack" count from the restart; "signal to ack" spans the whole outage.

| Run | Restart | Exit | To ready | To first ack | Signal to ack | Refused requests |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | `SIGKILL` | 0.010 | 0.116 | 0.125 | 0.140 | 19 |
| 1 | `SIGKILL` | 0.005 | 0.109 | 0.126 | 0.135 | 20 |
| 1 | `SIGKILL` | 0.011 | 0.104 | 0.110 | 0.126 | 21 |
| 1 | `SIGTERM` | 0.011 | 0.118 | 0.115 | 0.131 | 18 |
| 2 | `SIGKILL` | 0.004 | 0.105 | 0.109 | 0.119 | 20 |
| 2 | `SIGKILL` | 0.005 | 0.191 | 0.217 | 0.228 | 38 |
| 2 | `SIGKILL` | 0.023 | 0.181 | 0.211 | 0.239 | 39 |
| 2 | `SIGTERM` | 0.040 | 0.124 | 0.124 | 0.170 | 29 |

- **Ledger**: every acknowledged sample was exported exactly once with its value: 38,150 samples in run 1 and 33,170 in run 2. Eight and five refused requests were visible as well: the process died after writing them but before it replied. A client must treat a refused request as having unknown effect, as with any `503` or lost connection, and retry it.
- **Refusals**: mostly `connection refused` while no process listened, and a few `connection reset` for requests in flight at the signal. After each restart the process also answered `503 control plane quorum unavailable: routing requires a current majority` for 1 to 19 requests, during the first tenth of a second before its single Raft voter led again. With no other node, a stopped process refuses writes until it is back. A planned stop has nothing to hand over, so it exits within 40 ms instead of moving tablets.
- **A first acknowledgement before readiness** ("to first ack" below "to ready") means a writer got through between two of the probe's 10 ms readiness polls.

## 4. One Process and the Three-Process Cluster

With `--compare`, the same steady phase also ran against `hourwing start` with 8 tablets: three storage processes with two replicas and a gateway on the same laptop. Writers are paced, so these rates follow latency rather than capacity.

| Run | Mode | Acknowledged requests in 20 s | Samples/s | p50 ms | p99 ms | Max ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | Single node, one replica | 2,471 | 1,219 | 18.9 | 70.5 | 109.1 |
| 1 | Three processes, two replicas | 1,328 | 657 | 58.2 | 157.0 | 182.9 |
| 2 | Single node, one replica | 2,261 | 1,116 | 23.9 | 88.3 | 134.2 |
| 2 | Three processes, two replicas | 1,244 | 613 | 61.2 | 187.1 | 224.0 |

A write in single-node mode skips the gateway hop, the replication round trip and the second sync. The cluster's `SIGTERM` took 2.2 s because its supervisor stops four processes and hands tablets over. The fixed Linux host should repeat this comparison with CPU and RSS figures and a closed-loop load.

## 5. What This Does Not Show

- **Disk loss**: single-node mode keeps no other copy by design. The lost-disk check proves only that the process refuses to start empty, not that data survives.
- **Power loss**: these runs kill processes, so the operating system still holds unsynced pages. The [single-host failure gate](2026-12-13-single-host-failure-gate.md) cut power to cluster disks with `dm-flakey`. Single-node mode uses the same WAL and sync path but has not had its own power-cut run.
- **Gateways and Kubernetes**: the mode serves clients itself. Gateways and the Helm chart are tested only against clusters of three to six nodes.

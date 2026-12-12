# M1 Leader Changes Without Write Pauses

- **Date**: 2026-12-11
- **Code**: working tree on top of `dc9c856`, uncommitted when measured. The baseline binary is the `dc9c856` build (SHA-256 prefix `6a0075a0`). The measured candidate has SHA-256 prefix `fedae7f8`; the published tree differs from it only by `rustfmt` and builds to `86b10f1c`.
- **Environment**: Apple silicon (arm64) macOS laptop with 48 GiB of memory and other workloads running, loopback 3-process RF=2 product cluster, 32 tablets. Compare these numbers only with each other.
- **Verdict**: Ships. Stopping the control-plane leader for one second no longer stops every write for 10 seconds: no half-second bucket failed every write, and only writes to tablets with a replica on the stopped node failed, while it was down. A full restart of a 1M-series cluster became ready in 2.8–3.9 seconds instead of 12.1–12.4. Stopping a node that is not the leader behaves as before.

## 1. What Changed

- **Lease renewal through the silence window**: a newly elected control-plane leader renews the current primary's lease at the current epoch during its post-election silence window instead of refusing every renewal. The window keeps guarding every epoch change, so failover, rebuild and migration still wait for it. This is the behavior of the verified TLA+ model, where `RenewTabletLeaseFromCurrentCp` has no silence guard and only `PromoteSecondaryWith`, `TabletReplaceFailedSecondary` and `MigrationSwitchEpoch` wait for `cpSilenceUntil`. An earlier leader changed an epoch only after every lease of the older epoch had ended, so its live grants can name only the holder the new leader renews; epoch changes after the window also wait for the new leader's own grants.
- **Routing snapshots borrowed from the leader**: non-leader storage nodes and gateways asked the leader for the routing snapshot on every write and read. The leader now states how long each health and lease claim in its reply stays true (at most one local lease, discounted for clock drift on the receiving node), and the receiver serves the cached snapshot until halfway through that time, or for 250 ms while a claim is still missing. One caller refreshes at a time, a valid snapshot stands in while the leader cannot answer, and claims of the previous leader that still hold fill in a new leader's reply until every node has sent a heartbeat. A snapshot never stands in once this node committed a newer catalog version through the leader, a refused write or read requests a refresh, and "unknown route key" is answered only from the current catalog. Storage still checks the epoch and its own lease on every write and read.
- **Leases checked where they are held**: a primary decides from its local lease whether it may serve, and renews inline only when a lease a write needs ends within one second; the heartbeat renews every second. A secondary accepts a replication frame when the snapshot places the sender as primary of the frame's epoch, refreshing once when its snapshot is older than the epoch.
- **Leadership handoff on `SIGTERM`**: a stopping Raft leader transfers leadership to the voter whose log is furthest along (openraft `transfer_leader`, carried by the new peer RPC `TRANSFER_LEADER` on the Raft lane) while in-flight HTTP requests drain, waits at most 2 seconds for another voter to lead, and logs `handed Raft leadership to node N`.

## 2. Correctness Checks

- **Workspace**: `cargo test --workspace` ran 63 suites with 577 tests and no failures. `cargo clippy --workspace --all-targets -- -D warnings` and `cargo fmt --check` are clean.
- **G6-3 v2 fault matrix**: 1,000 seeds of 20 steps (the CI configuration) found 0 violations and 0 harness errors in 319 s, with 985 crash failovers, 531 leader isolations, 421 cut leader links and 1,118 migrations among the effective steps.
- **New tests**:
  - `tablet_product_leader_stop_keeps_surviving_tablets_writable` sends `SIGTERM` to the leader of three real processes while writing every 50 ms to tablets whose replicas are on the other two nodes for 15 seconds, past the new leader's silence window. Every write must succeed, the stopped process must exit cleanly after logging a handoff, and both survivors must follow the named successor.
  - `test_partitioned_openraft_leader_quorum_lease_stop_and_d3_silence_window` now also checks that the new leader grants the current primary's lease during the window, while failover inside the window still fails with `SilenceWindowActive`.
  - Five routing cache tests cover standing in for an unreachable leader until the leader's claims end, retry backoff, filling a new leader's reply with claims that still hold and ending them when the earlier leader's would, never mixing claims across catalog versions, never serving a snapshot older than a committed mutation, and coalescing refresh requests.

## 3. Leader and Follower Stops

`bench/product-path/failover-probe.py` creates a fresh cluster, runs six writers against a node that stays up (one single-sample write every 20 ms each), sends `SIGTERM` to the victim after 10 seconds, keeps it down for one second and restarts it on its data. Times are seconds after the signal.

| Build | Victim | Acked / refused writes | Buckets where every write failed | Last refused write | Victim ready after restart | Leader afterwards |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| Baseline | Leader | 3,155 / 2,197 | 10.0 s | +10.33 s | 9.48 s | Node 1 again, term 2 |
| Baseline | Leader | 3,577 / 2,340 | 10.0 s | +10.33 s | 9.38 s | Node 1 again, term 2 |
| Candidate | Leader | 4,484 / 147 | 0 s | +1.29 s | 0.07 s | Node 2, term 2 |
| Candidate | Leader | 4,560 / 154 | 0 s | +1.35 s | 0.06 s | Node 2, term 2 |
| Candidate | Leader | 4,442 / 170 | 0 s | +1.55 s | 0.37 s | Node 2, term 2 |
| Baseline | Follower | 4,261 / 176 | 0 s | +1.11 s | 0.06 s | Node 1, term 1 |
| Candidate | Follower | 4,467 / 153 | 0 s | +1.13 s | 0.07 s | Node 1, term 1 |

- **Baseline errors** (second leader run): `control plane quorum unavailable` until +1.13 s (268), then `not leader` and `routing requires a current majority` (23), then `primary lease renewal denied` from +1.24 s to +10.33 s (1,984). The restarted node rejoined, won an election at term 2 and waited out its own silence window before it was ready.
- **Candidate errors**: only `peer connection lost` (connection refused or closed) for writes to tablets with a replica on the stopped node, from about +0.2 s until the restarted node accepted connections. No write failed for lack of a leader, a routing snapshot or a lease.

## 4. Full Restart at 1M Series

`query-latency.py restart` restarted copies of one 1M-series cluster (written by an earlier build, Raft term 2 before the first restart) with each build, alternating builds, and wrote 256 new series through node 1 as soon as every node answered `/-/ready`.

| Build | Raft term after restart | Ready (s) | First acknowledged write (s) | Refused writes |
| --- | ---: | ---: | ---: | ---: |
| Baseline | 4 | 12.413 | 12.472 | 0 |
| Candidate | 4 | 3.916 | 3.967 | 0 |
| Candidate | 6 | 2.836 | 2.887 | 0 |
| Baseline | 6 | 12.066 | 12.112 | 0 |

Readiness still requires every tablet to have a healthy primary holding a lease. The baseline spent about 9.2 seconds of it in the new leader's silence window.

## 5. What Remains

- **Throughput not re-measured**: the change removes a routing RPC from most writes and reads on non-leader nodes, but no ingest or query A/B was run for this report.
- **Writes to a stopped node's tablets**: RF=2 acknowledges a write only on two disks, so while a node is down, writes to the two thirds of the tablets with a replica on it fail. Here the outage lasted about one second because the restart was quick; a loaded node takes several seconds to reopen its storage. Interim WAL replicas on the third node remove this window ([roadmap](../../ROADMAP.md)).
- **Longer outages**: this change does not touch rebuilds. In the baseline, a follower stopped for 20 seconds was declared missing after 8 seconds and rebuilt, writes to its tablets failed until +31.5 seconds, and the returning node held no tablets. The [interim WAL replica design](../design-proposals/interim-wal-replicas.md) replaces that path.

## 6. Reproducing

```bash
python3 bench/product-path/failover-probe.py <hourwing> <bench-dir>/leader-1 leader 1
python3 bench/product-path/failover-probe.py <hourwing> <bench-dir>/follower-1 follower 1
python3 bench/product-path/query-latency.py restart --binary <hourwing> --work <bench-dir>/w1m --rounds 1 --label candidate
```

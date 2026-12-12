# M1 Peer Protocol Negotiation and the Cluster Version

- **Date**: 2026-12-12
- **Code**: this change on top of `cab6825`, then rebased onto the online-expansion commits (`724ce15`, `295e4b4`, `254a72e`). The failover A/B compares `cab6825` (SHA-256 prefix `a7cff3c3`) with `cab6825` plus this change only (`6641c00e`). The workspace tests, the join test and the G6 matrix ran on the rebased commit.
- **Environment**: Apple silicon (arm64) macOS laptop with 48 GiB of memory and other workloads running (TLC and other sessions' builds; load average 26 to 70), loopback 3-process RF=2 product cluster, 32 tablets. Compare these numbers only with each other.
- **Verdict**: Ships. Processes of neighbouring releases now talk to each other and share one cluster version, so later upgrades replace one process at a time instead of restarting the whole cluster. A node can roll back until the last storage node runs the new release; after that the old release refuses to start, to apply the raise or to join. Failover behaviour did not change. This change is itself the last upgrade that restarts every process at once.

## 1. What Changed

Before this change every process of a cluster had to run the same build: a connection started with the fixed preface `HWPEER05`, and a process that read any other preface closed the connection without saying why. Each protocol change (`HWPEER04`, `HWPEER05`) therefore restarted the whole cluster. A quieter problem sat under it: the types the control plane keeps in its Raft log read missing fields as defaults and ignored unknown ones, so a newer build could write a command that an older build applied with a field silently dropped, and the two state machines would fork without an error. The design is in [rolling upgrades](../design-proposals/rolling-upgrades.md) and the public promises in the [compatibility policy](../compatibility.md); the model was checked in TLA+ first (`ClusterVersion.tla`).

- **Per-connection negotiation**: the preface is now `HWPEER\r\n` and never changes again. The client follows it with the range of peer protocol versions it speaks; the server answers with the newest version both speak and its own range, or with 0 and closes the connection. A server logs every refused handshake with its reason, at most once a minute per sender (for example a build that still sends `HWPEER05`), and the client's error names both ranges. Protocol version 1 uses the frames of `HWPEER05`. Gateways take part only through this handshake.
- **Cluster version in the catalog**: the replicated catalog records `cluster_version` (catalogs written earlier read as version 1). It decides which Raft commands and on-disk formats any node may write. The leader proposes `RaiseClusterVersion { version, checked }` once its own build runs the next version and every storage node and Raft member, learners included, has announced within 8 seconds a build that runs it. Storage nodes announce their build with each `PRESENCE` call. The state machine applies the raise only if `checked` covers every storage node and member at that point in the log, so a learner that joined after the leader looked cannot be left behind.
- **Barriers instead of forks**: a build never applies an entry that would take the cluster version beyond its range, never installs such a snapshot and never opens such a voter image (`raft-state.json is at cluster version N, and this build runs cluster versions R; start a build …`). It stops the state machine and the process exits with that reason; it never skips or partly applies an entry. Every type persisted in the Raft log, its snapshots and `raft-state.json` refuses unknown fields, including the online-expansion plan, so a node that meets a newer command stops instead of diverging. A gateway that is older than the cluster version in force refuses client requests with `the cluster runs cluster version N … upgrade this process`.
- **Joins**: an online join adds a storage learner only if the joiner announced a build that runs the cluster version in force, checked by a leader that has applied its whole log, and the leader proposes no raise until the membership change returns. A refused join changes nothing and is retried every half second.
- **Status**: `/api/v1/status/cluster` and `hourwing status` show `raft.cluster_version` and each node's `build`; a voter's peer status lists every announced build and its age.
- **Test hook**: debug builds read `HOURWING_TEST_VERSIONS=peer=A..=B,cluster=C..=D`, so a process can act as the next release. Release builds ignore it.

## 2. Correctness Checks

- **TLA+**: `specs/tla/run_tlc.py` checked all 7 positive models exhaustively (35,907,372 generated and 3,375,144 distinct states), reached all 52 audited actions, caught all 18 mutations and reached both probes in 1,255 s. The new spec `ClusterVersion.tla` models the log as data, raise and join entries and the state machine as a function of it. Builds run versions `b - 1` and `b`; nodes stop, change builds in either direction, restart, report builds that can be out of date, apply entries one at a time or install snapshots, and any running member may propose from the state it has applied, which can lag the log. Its invariants are `NoMisread` (no node reads an entry, snapshot or disk its build cannot read), `FormatGate` (no entry is newer than the version in force where it was written) and `RaiseCoversMembers` (the version never exceeds the build of a member that kept or upgraded its build).

| Model | Generated | Distinct | Depth | Time |
| --- | ---: | ---: | ---: | ---: |
| `ClusterVersion` (upgrade from build 1, two voters and a learner that may join) | 7,150,388 | 796,529 | 22 | 69.6 s |
| `ClusterVersionDowngrade` (all on build 2 at version 1, rollbacks before and after a raise) | 4,833,791 | 596,889 | 21 | 55.6 s |

| Mutation | What it disables | Caught by | Trace |
| --- | --- | --- | ---: |
| `MutV1_NoFormatGate` | Writers use their build's newest format | `FormatGate` | 2 states |
| `MutV2_NoApplyBarrier` | A node applies past a raise beyond its build | `NoMisread` | 10 states |
| `MutV3_NoSnapshotCheck` | A node installs a snapshot it cannot read | `NoMisread` | 8 states |
| `MutV4_NoStartupCheck` | A node starts on a disk it cannot read | `NoMisread` | 8 states |
| `MutV5_NoLearnerReports` | A raise ignores learners | `RaiseCoversMembers` | 12 states |
| `MutV6_NoMembershipCheck` | The state machine applies a raise checked before a learner joined | `RaiseCoversMembers` | 12 states |
| `MutV7_NoJoinCheck` | A node of an old build joins after a raise | `RaiseCoversMembers` | 12 states |
| `MutV8_NoJoinOrder` | A join is checked by a proposer that has not applied a raise | `RaiseCoversMembers` | 12 states |

  The probe `ProbeV1_CompleteUpgrade` reaches, in 20 states, a learner that joined, every node upgraded, the version raised and an entry of the new format applied everywhere; `ProbeV2_Rollback` reaches, in 7 states, a node that rolled back before the raise and applied an entry that a node of the new build wrote.
- **Workspace**: `cargo test --workspace` on the rebased commit ran 63 suites with 625 tests; 623 passed. The two failures were process tests under parallel load: `online_expansion_preserves_existing_series_through_every_epoch_and_restart` (a wave refused with `RF=2 write placement unavailable`), which fails the same way on `254a72e` without this change, and `tablet_product_leader_crash_moves_its_tablets_within_the_failover_bound`, which passed in isolation and in a second run of its suite. `cargo clippy --workspace --all-targets -- -D warnings` and `cargo fmt --check` are clean.
- **G6-3 v2 fault matrix**: 1,000 seeds of 20 steps on the rebased commit found 0 invariant violations and 0 harness errors in 314 s, with 985 crash failovers, 243 crashes that took a control-plane voter down, 531 leader isolations and 1,116 migrations among the effective steps; 9,280 of 9,579 attempted samples were acknowledged, as before this change.
- **New tests**:
  - `tablet_product_rolling_upgrade_raises_the_cluster_version_after_the_last_node` upgrades three real processes one at a time with `SIGTERM` to a build that acts as the next release, rolls the first one back and forward again while writing, checks that the version stays at 1 while any node runs the old release and that the leader lists each node's build, then waits for version 2 on every node. After the raise the old release refuses to start on a node's disk with the expected message, the new one starts on it, and all 16 series written along the way read back.
  - `tablet_product_join_needs_a_build_that_runs_the_cluster_version` raises the version on three processes, then starts a fourth with the old release through `join_peers`. After the leader has heard its build, no node lists a learner, the catalog keeps three storage nodes, no expansion and the same tablet epochs and members, and the leader logs `node 4 has not announced a build that runs cluster version 2`. The same disk restarted on the new release joins, the expansion completes with both copies of every tablet verified, every node is at version 2 and every series reads back through the new node.
  - Unit tests: version negotiation with a newer, older, overlapping and disjoint peer, an `HWPEER05` client and an `HWPEER05` server; the raise counting learners, refused inside a batch and by a stale version; a build stopping at a raise beyond it without applying it, ignoring a raise the state machine discards, refusing a newer snapshot and a newer voter image; the leader raising only once every member's announcement is fresh, holding raises off during a join, and refusing a join after the raise; a catalog at version 1 holding only the fields of version 1; and a routing reply from a newer cluster version naming the upgrade.

## 3. Failover A/B

This change adds an exchange to each connection handshake and a build report to each `PRESENCE` call; neither should change failover. `bench/product-path/failover-probe.py` ran each scenario twice per build, alternating builds, on a fresh cluster with six writers. Times are seconds after the signal; refused writes are counted in half-second buckets.

| Build | Victim, outage | Acked / refused | Refused writes, when | Every write failed | Victim ready after restart |
| --- | --- | ---: | --- | ---: | ---: |
| Baseline | Leader, `SIGKILL`, 20 s | 5,987 / 1,022 | 1,017 until +7.5, 5 at +20.0–21.0 | 0 s | 0.14 s |
| Baseline | Leader, `SIGKILL`, 20 s | 5,496 / 649 | 644 until +8.0, 5 at +20.5–21.0 | 0 s | 0.32 s |
| Candidate | Leader, `SIGKILL`, 20 s | 5,590 / 1,022 | 1,011 until +7.5, 11 at +20.0–21.0 | 0 s | 0.24 s |
| Candidate | Leader, `SIGKILL`, 20 s | 4,431 / 1,008 | 1,000 until +8.0, 8 at +20.0–21.0 | 0 s | 0.28 s |
| Baseline | Leader, `SIGTERM`, 1 s | 3,929 / 18 | 13 at +0–1.0, 5 at +7.5–8.5 | 0 s | 0.19 s |
| Baseline | Leader, `SIGTERM`, 1 s | 3,920 / 20 | 14 at +0–1.0, 6 at +8.0–8.5 | 0 s | 0.07 s |
| Candidate | Leader, `SIGTERM`, 1 s | 2,658 / 19 | 14 at +0–1.0, 5 at +8.0–9.0 | 0 s | 0.34 s |
| Candidate | Leader, `SIGTERM`, 1 s | 3,838 / 19 | 11 at +0–0.5, 8 at +7.5–8.0 | 0 s | 0.16 s |
| Baseline | Follower, `SIGTERM`, 20 s | 6,031 / 20 | 11 at +0–0.5, 9 at +20.0–21.0 | 0 s | 0.08 s |
| Baseline | Follower, `SIGTERM`, 20 s | 3,955 / 22 | 9 at +0–1.0, 13 at +20.5–21.5 | 0 s | 0.18 s |
| Candidate | Follower, `SIGTERM`, 20 s | 5,188 / 22 | 13 at +0–0.5, 9 at +20.5–21.0 | 0 s | 0.13 s |
| Candidate | Follower, `SIGTERM`, 20 s | 5,175 / 11 | 6 at +0–0.5, 5 at +20.5–21.0 | 0 s | 0.07 s |

- **Leader crash**: both builds refused writes to the crashed node's tablets until +7.5 to +8.0 s, as in the [leader crash report](2026-12-12-m1-leader-crash-failover.md), and no half-second bucket failed every write. Candidate errors were `peer connection lost` until +7.25 s, then a few `temporarily unavailable`, `RF=2 write placement unavailable` and `secondary did not confirm a contiguous dual-disk prefix` while new primaries and interim replicas were installed.
- **Planned stops**: two blips of under a second each with both builds; the returning node took its tablets back at +7.5 to +9.0 s.
- **Returning node**: in every run of both builds the restarted node kept its copy of every tablet with data (`enrollments_kept = 3`, `enrollments_fresh = 0`) and copied only the writes it missed (149 to 1,382 rows).
- **Noise**: acknowledged counts vary by a third between runs of the same build on this loaded laptop, and the first candidate leader-stop run acknowledged fewer writes than the others; refused-write counts and windows match.

## 4. What Remains

- **The rolling-upgrade probe**: the P0 exit criterion needs a probe that writes throughout while every node in turn is stopped with `SIGTERM`, given the new binary, restarted and given its primaries back, with refused writes and copied history recorded per step. Its baseline is the first tag with negotiation, because no earlier build can talk to this one.
- **Primaries do not move back yet**: after a rolling restart the last node to restart leads no tablets until the rebalancing item lands, so a rolling upgrade currently leaves primaries uneven.
- **Breaking wire change**: builds that send `HWPEER05` cannot talk to this one. Moving to it restarts the whole cluster once, and later upgrades are rolling.
- **Mixed builds are for upgrades only**: a cluster may run two neighbouring releases while an upgrade is in progress. Skipping a release is not supported.

## 5. Reproducing

```bash
python3 -B specs/tla/run_tlc.py --json-out <receipt.json>
cd engine
cargo test -p hourwing --test tablet_product upgrade -- --nocapture
HOURWING_G6_PROFILE=v2 HOURWING_G6_SEEDS=1000 HOURWING_G6_STEPS=20 \
  cargo test --release -p hourwing-cluster --test g6_seed_matrix g6_three_node_seeded_fault_matrix -- --exact --nocapture
cd ..
python3 bench/product-path/failover-probe.py <hourwing> <bench-dir>/leader-kill leader 20 kill
python3 bench/product-path/failover-probe.py <hourwing> <bench-dir>/leader-stop leader 1 stop
python3 bench/product-path/failover-probe.py <hourwing> <bench-dir>/follower-stop follower 20 stop
```

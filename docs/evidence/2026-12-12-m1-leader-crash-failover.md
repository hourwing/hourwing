# M1 Leader-Node Crash Failover

- **Date**: 2026-12-12
- **Code**: working tree on top of `eab5bbf`, uncommitted when measured. The candidate binary is `eab5bbf` plus this change only (SHA-256 prefix `7a1c698c`). The baseline is the build measured in the [interim WAL replica report](2026-12-12-m1-interim-wal-replicas.md) (`a8f767ee`).
- **Environment**: Apple silicon (arm64) macOS laptop with 48 GiB of memory and other workloads running (load average 8 to 21 during the runs), loopback 3-process RF=2 product cluster, 32 tablets. Compare these numbers only with each other.
- **Verdict**: Ships, and every unplanned node crash now meets the roadmap bound. When the node that leads the control plane crashes, its tablets accept writes again after about 7.9 seconds instead of about 14.4, no half-second bucket fails every write (1.5 seconds before), and refused writes fall by half. Planned stops and crashes of other nodes behave as before.

## 1. What Changed

The [interim WAL replica report](2026-12-12-m1-interim-wal-replicas.md) found three delays that added up after a crash of the leader's node. Electing a successor took about 5 seconds, because followers honor the old leader's lease for 3 seconds after its last heartbeat and then wait out their own election timeout of 1.6 to 3 seconds. The successor then waited 9.2 seconds from its own election before changing any epoch, a window sized for a leader that knows nothing about when its predecessor last held a quorum. Meanwhile the routing snapshots that other nodes had borrowed from the old leader expired about 3.4 seconds after the crash, so every write failed until the election finished. The model was checked in TLA+ first (`EnableElectionReports` in `PacificATablet.tla`).

- **Election reports**: each voter records, per leader term, the last moment a leader could have counted it in a check-quorum: an append of that term is recorded before Raft accepts it, and a leader records its own lease grants only while it still holds its vote for its term, checked under the same lock that reads reports. When a voter grants a vote, its reply carries the age of its newest contact from an older term, read after the vote is durable. Every check-quorum of an older leader includes a voter of the new leader's majority, so every lease that leader granted ends within one check-quorum window plus one tablet lease after the newest contact among them. The new leader therefore waits `drift_inflated(1 s + 6 s)` = 7.14 seconds after that contact, deflating remote ages for clock drift, instead of 9.18 seconds after its own election. Without reports from a majority it counts from its election, and a restarted voter counts its startup as a contact, because it may have been counted at any time before.
- **Failure detection continues across elections**: storage nodes announce themselves to every voter each second through the new `PRESENCE` peer RPC, alongside the heartbeat to the leader. A new leader seeds its failure detector from what it heard as a follower instead of counting every node as missing from its election, and logs one line: `leading the control plane in term N; epoch changes wait X s for leases of earlier terms; storage nodes last heard: …`.
- **Faster elections**: Raft heartbeats every 250 ms with election timeouts of 1.0 to 1.5 seconds and a 1-second check-quorum window (500 ms, 1.6 to 3 seconds and 1.6 seconds before). Followers now honor the old leader for 1.5 seconds after its last heartbeat and campaign 1.0 to 1.5 seconds later, so a successor leads within about 3 seconds of a crash, well before the leases that the crashed leader granted to the other primaries end.
- **Routing outlives the election**: nodes refresh their borrowed routing snapshot at least once a second instead of halfway through its validity, so the snapshot in use when the leader fails is less than a second old and its claims stay valid past the election.
- **Wire format**: vote replies carry the report (`VoteReply { response, contact_age_ns }`) and `PRESENCE` is method 21 on the control lane, refused from gateways. The peer protocol is therefore `HWPEER05`; builds with different peer protocols cannot talk, so restart the whole cluster to upgrade.

## 2. Correctness Checks

- **TLA+**: `specs/tla/run_tlc.py` checked all 5 positive models exhaustively (23,923,193 generated and 1,981,726 distinct states; `PacificACpLeaseRead`, the config with a leader election, 580,702 distinct states at depth 22) with all 42 audited actions reached, and caught all 10 mutations in 1,028 s. The new variable `cpContact` records, on each node's clock, when a leader last counted it in a check-quorum; any majority that includes the leader may refresh the leader's check-quorum lease, and an election by a majority `voters` sets the silence to `ElectionTimeout + TabletLeaseDuration` after the newest contact among them. The new mutation `Mut10_NoElectionReports` lets the new leader count only its own contact: TLC finds an 8-state trace in which a voter that the old leader left out of its last check-quorum wins, changes the epoch and promotes the secondary while the isolated old leader still renews the old primary's lease (`Inv10_LeaseMutualExclusion`). A separate probe within the same bounds reaches an epoch change in the step right after an election, at the same clock reading, when every voter's contact is already a full horizon old, so the shorter silence is exercised rather than vacuous. `check_retained_witness.py` reproduced all 85 expected outcomes.
- **Workspace**: `cargo test --workspace` on `eab5bbf` plus this change ran 63 suites with 586 tests and no failures (583 before, plus the 3 tests below). `cargo clippy --workspace --all-targets -- -D warnings` and `cargo fmt --check` are clean.
- **G6-3 v2 fault matrix**: 1,000 seeds of 20 steps (the CI configuration) on `eab5bbf` plus this change found 0 invariant violations and 0 harness errors in 315 s, with 985 crash failovers, 243 crashes that took a control-plane voter down, 531 leader isolations, 421 cut leader links and 1,116 migrations among the effective steps; 9,280 of 9,579 attempted samples were acknowledged. The simulation's in-memory control plane records contacts on appends and passes vote reports through its network hub, so its elections use the same silence rule.
- **New and changed tests**:
  - `tablet_product_leader_crash_moves_its_tablets_within_the_failover_bound` sends `SIGKILL` to the Raft leader of three real processes while writing every 50 ms, for 20 seconds after the crash, to two tablets with no replica on the leader and four with one. Writes to the first two must never fail, the other four must stop failing within 12 seconds of the crash, and the survivors must elect a leader in a higher term.
  - Two unit tests in `control_plane/election.rs` check that reports count only contacts of older terms, that a leader's own grants count only for later terms, that startup counts as a contact, and that the newest contact needs reports from a majority and deflates remote ages for drift.
  - `test_partitioned_openraft_leader_quorum_lease_stop_and_d3_silence_window` now expects the new leader's silence to end 7.14 seconds after the newest contact its voters reported, and still refuses failover inside the window with `SilenceWindowActive`.

## 3. Leader Crash

`bench/product-path/failover-probe.py` creates a fresh cluster, runs six writers against a node that stays up (one single-sample write every 20 ms each), sends `SIGKILL` to the control-plane leader 10 seconds in, keeps it down for 20 seconds and restarts it on its data. Times are seconds after the signal; refused writes are counted in half-second buckets.

| Build | Acked / refused writes | Buckets where every write failed | Writes refused until | Restart blip | Victim ready after restart | New leader |
| --- | ---: | ---: | ---: | --- | ---: | --- |
| Baseline | 5,093 / 2,051 | 1.5 s (+3.5 to +5.0) | +14.3 | +20.5 to +21.0 | 0.44 s | Node 2, term 2 |
| Baseline | 5,875 / 2,192 | 1.5 s (+3.5 to +5.0) | +14.4 | +20.5 to +21.0 | 0.34 s | Node 3, term 2 |
| Candidate | 6,283 / 1,109 | 0 s | +7.9 | +20.5 to +21.0 | 0.23 s | Node 2, term 2 |
| Candidate | 6,569 / 1,122 | 0 s | +7.8 | +20.0 to +20.5 | 0.22 s | Node 3, term 2 |
| Candidate | 6,313 / 1,089 | 0 s | +7.8 | +20.5 to +21.0 | 0.30 s | Node 3, term 2 |

- **Baseline errors** (first run): `peer connection lost` for writes to tablets with a replica on the crashed node until +3.4 s, then `control plane quorum unavailable` for every write from +3.4 to +4.9 s once the borrowed routing snapshots expired, `not leader` and `routing requires a current majority` until +5.0 s, then `storage partition … temporarily unavailable` for the crashed node's tablets until +14.2 s while the new leader waited out its silence window.
- **Candidate errors**: only `peer connection lost` (connection refused) for writes to tablets with a replica on the crashed node, until +7.6 s, then a few `temporarily unavailable` and `RF=2 write placement unavailable` while the new primaries and interim replicas were installed, until +7.9 s. No write failed for lack of a leader, a routing snapshot or a lease.
- **Where the 7.9 seconds go**: each new leader logged `epoch changes wait 4.2 s` (one run) or `4.6 s` (two runs), that is 7.14 seconds after the newest contact, the crashed leader's last append, so it led 2.5 to 2.9 seconds after that append. It had last heard from the crashed node 2.9 to 3.1 seconds before its election, so its failure detector, continued from the announcements, declared the node missing 4.9 to 5.1 seconds after the election, after the silence had already ended. The binding delay is therefore the failure detector, 8 seconds after the crashed node's last heartbeat, which came up to a second before the crash, plus a planner pass and the install, as for a crash of any other node. Each change is needed: without the reports the silence would have ended 9.2 seconds after the election, about 11.7 seconds after the crash; without the announcements the failure detector would have restarted at the election and fired about 10.5 seconds after the crash; and with the old election timing a successor could lead up to 6 seconds after the crash, when the leases that the crashed leader granted to the surviving primaries, and the routing snapshots that vouch for them, may already have ended.
- **Returning node**: in every run the restarted node kept its copy of the tablets with data (`enrollments_kept = 3`, `enrollments_fresh = 0`), copied only the writes it missed (374 to 922 rows) and took its tablets back with a few refused writes inside one half-second bucket.

## 4. Planned Stops and Follower Crashes

The same probe for the other scenarios, alternating builds; the third follower-crash pair ran after the others. These paths do not depend on the election, except that a returning node now takes its tablets back after the shorter silence.

| Build | Victim, outage | Acked / refused | Refused writes, when | Every write failed | Victim ready after restart |
| --- | --- | ---: | --- | ---: | ---: |
| Baseline | Leader, `SIGTERM`, 1 s | 4,547 / 29 | 17 at +0–0.5, 12 at +9.5–10.5 | 0 s | 0.11 s |
| Baseline | Leader, `SIGTERM`, 1 s | 3,553 / 21 | 15 at +0–1.0, 6 at +10.0–10.5 | 0 s | 0.12 s |
| Candidate | Leader, `SIGTERM`, 1 s | 4,669 / 21 | 17 at +0–1.0, 4 at +7.5–8.5 | 0 s | 0.12 s |
| Candidate | Leader, `SIGTERM`, 1 s | 4,662 / 27 | 18 at +0–0.5, 9 at +7.5–8.0 | 0 s | 0.08 s |
| Baseline | Follower, `SIGTERM`, 20 s | 6,030 / 23 | 10 at +0–0.5, 13 at +20.5–21.0 | 0 s | 0.12 s |
| Baseline | Follower, `SIGTERM`, 20 s | 5,688 / 16 | 11 at +0–1.0, 5 at +21.0–21.5 | 0 s | 0.13 s |
| Candidate | Follower, `SIGTERM`, 20 s | 6,656 / 21 | 10 at +0–0.5, 11 at +20.0–21.0 | 0 s | 0.12 s |
| Candidate | Follower, `SIGTERM`, 20 s | 5,307 / 12 | 6 at +0–0.5, 6 at +20.5–21.0 | 0 s | 0.14 s |
| Baseline | Follower, `SIGKILL`, 20 s | 5,551 / 1,073 | 1,065 until +7.95, 8 at +20.0–21.0 | 0 s | 0.18 s |
| Baseline | Follower, `SIGKILL`, 20 s | 4,096 / 989 | 978 until +8.19, 11 at +20.0–21.0 | 0 s | 0.19 s |
| Baseline | Follower, `SIGKILL`, 20 s | 4,360 / 916 | 906 until +7.74, 10 at +20.0–21.0 | 0 s | 0.13 s |
| Candidate | Follower, `SIGKILL`, 20 s | 4,988 / 1,130 | 1,116 until +7.7, 14 at +20.0–21.0 | 0 s | 0.11 s |
| Candidate | Follower, `SIGKILL`, 20 s | 2,679 / 774 | 759 until +7.8, 15 at +20.0–22.5 | 0 s | 0.34 s |
| Candidate | Follower, `SIGKILL`, 20 s | 3,706 / 1,150 | 1,143 until +7.95, 7 at +20.0–21.0 | 0 s | 0.18 s |

- **Planned leader stop**: the returning node takes its tablets back about 2 seconds sooner (+8.0 to +8.2 instead of +10.2 to +10.3), because it waits for the new leader's silence, which now ends 7.14 seconds after the old leader's last append instead of 9.18 seconds after the handoff. Every other number is within run-to-run noise.
- **Follower stop and crash**: unchanged. A crashed follower's tablets refuse writes until its failure detector fires, about 8 seconds after its last heartbeat, then interim replicas accept them; every returning node kept its history (`enrollments_kept = 3`). The second candidate crash run shared the laptop with heavier load (it acknowledged about half as many writes as the others), and its return blip lasted 2.5 seconds with 15 refused writes.

## 5. What Remains

- **Voters live on storage nodes**: a storage crash still takes a control-plane voter, and here the leader, with it. Decoupling voters from storage membership (P1) lets a storage crash leave the leader alone.
- **The bound is the failure detector**: `T_detect` (8 seconds after the last heartbeat) must outlast a tablet lease (6 seconds) plus one heartbeat interval with clock drift, and the post-election silence is one check-quorum window plus one lease. A shorter tablet lease would shorten every crash failover at the cost of more frequent renewals; it is not changed here.
- **Breaking wire change**: `HWPEER05` cannot talk to `HWPEER04`. Version negotiation in the peer handshake, the rolling-upgrade item on the roadmap, removes this cost for later releases.
- **Loaded clusters and throughput**: the probe runs on a fresh cluster, and no ingest or query A/B was run. Raft now sends four heartbeats a second instead of two, and every storage node sends one small `PRESENCE` call per voter each second.

## 6. Reproducing

```bash
python3 bench/product-path/failover-probe.py <hourwing> <bench-dir>/leader-kill leader 20 kill
python3 bench/product-path/failover-probe.py <hourwing> <bench-dir>/leader-stop leader 1 stop
python3 bench/product-path/failover-probe.py <hourwing> <bench-dir>/follower-stop follower 20 stop
python3 bench/product-path/failover-probe.py <hourwing> <bench-dir>/follower-kill follower 20 kill
python3 -B specs/tla/run_tlc.py
python3 -B specs/tla/check_retained_witness.py
```

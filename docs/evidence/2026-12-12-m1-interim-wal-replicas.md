# M1 Interim WAL Replicas and Streaming Backfill

- **Date**: 2026-12-12
- **Code**: working tree on top of `9773db2`, uncommitted when measured. The measured binary has SHA-256 prefix `a8f767ee`. The baseline is the `dc9c856` build (`6a0075a0`) measured in the [leader-change report](2026-12-11-m1-leader-change-availability.md).
- **Environment**: Apple silicon (arm64) macOS laptop with 48 GiB of memory and other workloads running, loopback 3-process RF=2 product cluster, 32 tablets. Compare these numbers only with each other.
- **Verdict**: Ships, and replaces the whole-tablet rebuild. A planned restart refuses writes only in two blips of under half a second, where a 20-second planned stop refused 2,458 writes over 31.5 seconds before. A returning node copies only the writes it missed and takes its tablets back. A crash of a node that does not lead the control plane meets the roadmap bound; a crash of the control-plane leader's node does not yet: its tablets refuse writes for about 15 seconds, and all writes fail for about 2 seconds during the election.

## 1. What Changed

The design is [interim WAL replicas](../design-proposals/interim-wal-replicas.md), verified first in TLA+ (`PacificAInterimReplica`).

- **Planner on the control-plane leader** (`control_plane/repair.rs`): every 250 ms it plans the reconfigurations that heartbeats and announced departures call for and proposes them as one Raft entry (`ReconfigureTablets`). A member missing for 8 seconds, or a departing one, is replaced by an interim replica on the third node; a missing primary's secondary takes over once the primary's lease has run out, a departing primary's at once after it revoked its leases. The absent node is recorded as a donor with the range it holds. A donor with full history that comes back replaces the interim replica at a new epoch. After the dead-node delay (`dead_node_delay`, default 5 minutes) an interim replica may copy history (`StartBackfill`). Donors are retired once both members have reported coverage through the committed sequence. Coverage reports, backfill starts, donor retirements and membership changes of one pass share one entry (`CpRequest::Batch`).
- **Storage reconcile loop** (`runtime/product/repair.rs`): each node installs what the catalog names for it as soon as the catalog changes. New primaries, epoch advances and copies the pair no longer includes are installed with one WAL append (`apply_role_changes`). Secondaries fetch their enrollment (cut, lineage, allocator and retry ledger) with one `ENROLL` request per primary, which waits briefly for the primary's own install, and install them with one manifest publication (`apply_catalog_changes`). A returning copy keeps the prefix it shares with the primary and drops its unacknowledged tail (`rejoin_secondary`); only the range above it stays pending. New primaries request their lease at once.
- **Streaming backfill**: a member that lacks history copies it in logical slices of about 500,000 rows, chosen by time window from part metadata. The source captures the part files under its read lock and decodes them without it; the target writes part files outside its pool lock and publishes them atomically, so a restart resumes at the first pending window. A per-node token bucket limits copies to 32 MiB/s. No step needs the tablet to stop accepting writes.
- **Planned shutdown**: `SIGTERM` announces the departure (`DEPART`), waits until the leader can reconfigure, revokes this node's primary leases and lists them, and waits until no tablet needs the node, at most 15 seconds; a node whose tablets have nowhere to go, for example when the whole cluster stops, leaves at once. A stopping leader then waits until the primaries it placed have reported their new epoch in a heartbeat, which grants their lease, before it hands Raft leadership over.
- **Removed**: the whole-tablet rebuild (`RebuildCommand`, `plan_product_rebuilds`, `export_rebuild_snapshot`, `install_rebuild_snapshot`, `promote_rebuild_primary`), its `REBUILD_CHUNK` and `REBUILD_INSTALLED` RPCs (method numbers 14 and 15 stay unassigned) and the rebuild receipt. Manifests written by earlier builds with a receipt still open.
- **Routing**: a node adopts the still-valid health and lease claims of its previous routing snapshot even when the new snapshot describes a newer catalog, because each claim names its node, or its tablet, epoch and holder. Heartbeats go out as soon as a node learns of a new control-plane leader.

## 2. Correctness Checks

- **TLA+**: `specs/tla/run_tlc.py` checked all 5 positive models exhaustively (17,973,805 generated and 1,569,484 distinct states; `PacificAInterimReplica` alone 852,584 distinct states at depth 25) with every one of the 42 audited actions reached, and caught all 9 mutations, including the three new ones: reclaiming a donor the interim replica still needs (`Inv2`), returning a donor that has not caught up (`Inv2`) and promoting without the revocation acknowledgement (`Inv10`). 707 seconds, `-workers 1`.
- **Workspace**: `cargo test --workspace` ran 63 suites with 583 tests and no failures. `cargo clippy --workspace --all-targets -- -D warnings` and `cargo fmt --check` are clean.
- **G6-3 v2 fault matrix**: 1,000 seeds, 0 violations, 0 harness errors (section 5). The matrix drives the simulation harness's own failover steps, not the product planner.
- **Product tests** (three real processes):
  - `tablet_product_three_processes` now requires that a voter which was killed and restarted takes its tablets back as a secondary that kept its history (`enrollments_fresh = 0`), and waits for both members of every tablet to hold the whole history before the next failure.
  - `tablet_product_long_outage_backfills_history_onto_the_interim_replica` (new) keeps a node away past a 2-second dead-node delay: the interim replica copies the history, the returning node reclaims its copies, and after the original primary fails too, the backfilled copy serves every sample.
  - `tablet_product_leader_stop_keeps_surviving_tablets_writable` still sees no refused write while the Raft leader stops.
- **Unit tests**: 10 planner tests, among them one that fails without the rule that a returned donor which started copying is never replaced in turn (two full donors took turns before), and 4 storage tests for slices that resume after a reopen, rejoining with a shared prefix, replicating a primary's uncommitted tail to the secondary of a newer epoch, and installing one catalog change with one WAL append and one manifest publication, across a crash.

## 3. Planned and Unplanned Outages

`bench/product-path/failover-probe.py` creates a fresh cluster, runs six writers against a node that stays up (one single-sample write every 20 ms each), stops the victim 10 seconds in (`stop`: `SIGTERM`; `kill`: `SIGKILL`), keeps it down and restarts it on its data. Times are seconds after the signal.

| Build | Victim, outage | Acked / refused | Refused writes, when | Every write failed | Victim ready after restart | Returning node |
| --- | --- | ---: | --- | ---: | ---: | --- |
| Baseline | Leader, `SIGTERM`, 1 s | 3,155 / 2,197 | until +10.33 | 10.0 s | 9.48 s | |
| Baseline | Follower, `SIGTERM`, 20 s | 5,354 / 2,458 | until +31.53 | 0 s | 47.3 s | held no tablets |
| Candidate | Leader, `SIGTERM`, 1 s | 4,562 / 13 | +0.0–0.36 and +10.18–10.33 | 0 s | 0.14 s | kept history, copied 621 rows |
| Candidate | Follower, `SIGTERM`, 1 s | 4,575 / 22 | +0.0–0.45 and +1.76–1.91 | 0 s | 0.16 s | kept history, copied 69 rows |
| Candidate | Follower, `SIGTERM`, 20 s | 5,892 / 14 | +0.03–0.46 and +20.8–21.04 | 0 s | 0.12 s | kept history, copied 1,367 rows |
| Candidate | Follower, `SIGKILL`, 20 s | 5,889 / 993 | until +7.52, then +20.34–20.42 | 0 s | 0.14 s | kept history, copied 875 rows |
| Candidate | Leader, `SIGKILL`, 20 s | 5,460 / 2,107 | until +14.95, then +20.69–20.84 | 2.0 s | 0.35 s | kept history, copied 376 rows |

- **Planned restarts**: each transition refuses a few writes, for under half a second, to the tablets that change epoch. The second blip of the leader stop comes 10 seconds in because the returning node can take its tablets back only after the new leader's post-election silence window; meanwhile its tablets accept writes on interim replicas.
- **Follower crash**: writes to the two thirds of tablets with a replica on the stopped node failed until failure detection, about 7.5 seconds here; then interim replicas accepted them. That meets the roadmap bound of detection plus lease expiry.
- **Leader crash**: electing a new control-plane leader took about 5.5 seconds. Routing snapshots borrowed from the old leader expired after about 3.2 seconds, so every write failed for about 2 seconds until the election finished. The new leader then waited out its 9.2-second silence window before any epoch change, so the tablets with a replica on the stopped node refused writes until about 15 seconds. This misses the roadmap bound.
- **Returning nodes**: every returning node kept its copy of the tablets with data (`enrollments_kept = 3`, `enrollments_fresh = 0`) and copied only the writes it missed. A tablet that never received a write has nothing to copy: its interim replica is complete at once and stays, and the returning node reclaims its copy, so empty tablets do not move back.

## 4. What Remains

- **Leader-node crashes**: the election and the silence window add up; shortening either is a protocol change, checked in TLA+ first, and routing should stay alive across an election. Separating control-plane voters from storage nodes, planned for scale-out, keeps a storage-node crash from taking the control-plane leader with it.
- **Simulation coverage**: the G6 matrix does not drive the product planner and reconcile loop yet; it needs steps for a planned shutdown, a short outage with return and a long outage with backfill.
- **Balance after returns**: primaries do not move back to a returning node, and empty tablets stay on their interim replicas.
- **Loaded clusters**: the probe runs on a fresh cluster. A crash and return with millions of series, and the backfill rate against concurrent ingest, are not measured yet.
- **Throughput**: no ingest or query A/B was run for this change.

## 5. Simulation Matrix

The G6-3 v2 matrix (1,000 seeds of 20 steps, the CI configuration) found 0 invariant violations and 0 harness errors in 321 s, with 985 crash failovers, 243 crashes that took a control-plane voter down, 738 reboots, 531 leader isolations, 421 cut leader links and 1,116 migrations among the effective steps; 9,280 of 9,579 attempted samples were acknowledged. It exercises the shared catalog and storage code changed here, and the simulation harness's own failover steps.

## 6. Reproducing

```bash
python3 bench/product-path/failover-probe.py <hourwing> <bench-dir>/leader-stop leader 1 stop
python3 bench/product-path/failover-probe.py <hourwing> <bench-dir>/follower-stop follower 20 stop
python3 bench/product-path/failover-probe.py <hourwing> <bench-dir>/follower-kill follower 20 kill
python3 bench/product-path/failover-probe.py <hourwing> <bench-dir>/leader-kill leader 20 kill
python3 specs/tla/run_tlc.py
```

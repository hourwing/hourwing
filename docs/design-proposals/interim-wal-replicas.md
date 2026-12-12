# Design Proposal: Interim WAL Replicas and Streaming Backfill

- **Status**: Implemented; it replaced the product runtime's whole-tablet rebuild ([report](../evidence/2026-12-12-m1-interim-wal-replicas.md)). The product consolidates the steps of section 4 into one planner on the control-plane leader (`control_plane/repair.rs`) and one reconcile loop per storage node (`runtime/product/repair.rs`). Differences from this text: `ENROLL` asks one primary for all of its tablets at once, the backfill rate limit is fixed at 32 MiB/s per node rather than a cluster setting, primaries are not moved back to a returning node yet, and a tablet that never received a write keeps its interim replica, which is complete at once.
- **Roadmap**: M1 P0 availability ([`ROADMAP.md`](../../ROADMAP.md)): "Interim WAL Replicas" and "Streaming Backfill".
- **Builds on**: [cluster architecture decisions](cluster-architecture-decisions.md) D2 rule 4, D3, D5 and D8, the [tablet engine contract](tablet-engine-contract.md) sections 6, 8 and 9, and the [TLA+ specification](../../specs/tla/README.md).

## 1. Problem

RF=2 acknowledges a write only after two disks hold it. While one of a tablet's two nodes is down, writes to that tablet fail, which on three nodes is two thirds of all tablets. The product runtime then has two behaviors, and neither is acceptable:

- **Before failure detection (8 s)**: writes keep failing for as long as the node is down. A loaded node takes several seconds just to reopen its storage after a restart.
- **After failure detection**: `control_plane/rebuild.rs` freezes the tablet, waits out the primary's lease, exports the whole tablet into one in-memory buffer on the source (`export_rebuild_snapshot`), copies it in 1 MiB chunks and publishes the new epoch only once the target has installed it. Writes fail for the whole copy, which grows with data size, the export needs exclusive storage and collides with WAL flushes and maintenance, and the returning node finds its tablets gone. In the [baseline probe](../evidence/2026-12-11-m1-leader-change-availability.md), a 20-second outage refused writes to the affected tablets until 31.5 seconds after the stop, and the returning node held no tablets.

## 2. Design

Two people keep the same ledger. When one is away, a third person takes down only the new entries, so every entry still exists twice. If the absent person comes back soon, they copy the entries they missed and take their place back. Only if they stay away does the third person copy the old pages too.

### 2.1 States of one tablet

| State | Members | Writes acknowledged on | Full history on |
| --- | --- | --- | --- |
| Healthy | Primary P, secondary S | P and S | P and S |
| Interim | Primary, interim secondary I, absent member A kept as a donor | Primary and I | Primary, and A's disk |
| Backfilling | Primary, secondary I copying history | Primary and I | Primary |

The interim and backfilling states are the contract's `BackfillingSecondary` enrollment. They differ only in whether I is copying history yet.

### 2.2 Entering the interim state

The control-plane leader adds an interim replica for each tablet with a replica on node A when A has sent no heartbeat for `T_detect` (8 s), or immediately when A announces a planned shutdown.

- **A held the secondary**: TLA+ `TabletReplaceFailedSecondary`. The primary keeps its role and advances to epoch e+1 (`advance_incumbent_epoch`). Its uncommitted tail is replicated to I under the new epoch with the original `OriginSeq`, which the contract already allows.
- **A held the primary**: TLA+ `PromoteSecondaryWith`. S becomes primary at e+1 and rolls its durable tail forward (`promote_to_primary`). For an unplanned failure this waits until A's lease has expired; for a planned shutdown, A revokes its leases and acknowledges first (D3 planned switch), so the switch does not wait.
- **The interim replica**: the third node registers the tablet as `BackfillingSecondary` at cut c, the primary's committed sequence. It inherits the primary's per-slot `max_local_id` and portable retry ledger through a new `ENROLL` peer RPC from the primary, as the model assigns `maxSeriesId[newS]` and `retryLedger[newS]`. It holds no history and accepts writes at once. The primary already sends inline `SeriesDef` frames to a secondary that is not caught up.
- **The absent node**: recorded as a `RetainedSource` donor (`retain_old_donor`) with its last reported committed sequence as `max_donatable_seq`. Its data must not be reclaimed until both members are verified through the committed sequence (`RetireRetainedDonor`, Inv7).
- **Control plane**: one `FailoverTablet` entry per tablet, which already carries `new_secondary`, `backfill_cut_seq`, `donor_node` and `retain_old_donor`. All tablets of a node go into one Raft entry, so a node failure costs one proposal.
- **Silence window**: every step above changes an epoch, so it waits for the window (D3). Writes stay available during the window, because leases keep renewing. After an election the window ends one check-quorum window plus one lease after the newest contact that the electing voters report (about 7 s), and the new leader continues the failure detector from the announcements storage nodes send to every voter, so a crash of the leader's own node fails over within the same bound ([report](../evidence/2026-12-12-m1-leader-crash-failover.md)).

Writes to the tablet fail from the failure until the interim replica is registered: about `T_detect` plus lease expiry (about 10 s) after a crash, and well under a second for a planned shutdown. Neither depends on data size.

### 2.3 Reads

The primary always holds full history in this design: either it never changed, or it is the former secondary. Strong reads stay on the primary. The planner offloads reads to a secondary only when its coverage is complete, so it never reads from an interim replica. If the primary fails while the secondary is still an interim replica, the interim replica may be promoted (the model allows promoting a backfilling secondary once the old primary is down), and reads of older data return a coverage error unless the donor A serves them (`GapDisposition`). This is the inherent RF=2 double-fault window, and the operator documentation states it.

### 2.4 The absent node returns within the delay

`decide_rejoin_disposition` classifies the returning node A against the authoritative lineage:

- **Clean prefix** (the normal case): A stays a read-only donor while the pair is not dual-covered. A then catches up the sequences it missed, `(A.durable, head]`, from the primary as logical slices (`export_logical_slice` with a sequence range), keeping its own history. Once A trails the primary by less than one batch, the control plane runs a planned switch at epoch e+2 that makes A the secondary again and drops I. For a former primary, a second planned switch with revoke acknowledgement can move the primary back, to keep primaries balanced.
- **Divergent tail** (A was an isolated primary that wrote locally): A keeps only its clamped common prefix as a donor and is rebuilt as a learner, as the contract already specifies. No tail is truncated in place.

No history is copied in either case, and the interim replica's data is deleted after the switch.

### 2.5 The absent node does not return

After `dead_node_delay` (cluster setting, default 5 minutes, as in CockroachDB's `time_until_store_dead`), the interim replica starts copying history from the primary, or from A if it came back. Copying is streaming backfill:

- The source exports logical slices by sequence and time range from its parts and WAL under a read lock, a bounded number at a time. It never builds the whole tablet in memory and never needs exclusive storage, so writes and maintenance continue.
- The target installs each slice atomically, records progress in its `CoverageManifest` (pending ranges shrink), so a restart resumes where it stopped, and reports `CoverageMilestone`s.
- A per-node byte rate limit (cluster setting) bounds the copy's disk and network use.
- When the coverage is complete, `RecordCoverageMilestone(fully_caught_up)` makes I a full secondary, and A's retained data may be retired.

### 2.6 What is removed

Once this path passes its gates, the product rebuild goes: `RebuildCommand` (`Freeze`, `Authorize`, `Installed`), `plan_product_rebuilds`, `export_rebuild_snapshot`, `install_rebuild_snapshot`, `promote_rebuild_primary`, the `REBUILD_CHUNK` and `REBUILD_INSTALLED` RPCs and the rebuild receipt format. The two paths do not coexist in a release.

## 3. Verification

1. **TLA+ first**. `TabletReplaceFailedSecondary`, `PromoteSecondaryWith`, `BackfillHistoricalSlice`, `ReconcileStaleReplica` and the donor rules are already modeled and checked. New actions:
   - `CatchUpRetainedTail(n)`: a clean-prefix donor copies committed entries above its durable sequence from the primary.
   - `ReturnRetainedSecondary(n)`: a planned switch that replaces the interim secondary with a caught-up donor at a new epoch, after the silence window.
   - `PlannedPrimaryHandoff`: revoke with acknowledgement, then promote the secondary without waiting for the lease.
   - Mutations that must fail: switching before the donor has caught up (Inv2 or Inv5), reclaiming the interim replica before the switch commits (Inv2), and a handoff without the revoke acknowledgement (Inv10).
2. **Deterministic simulation**. The G6 matrix gains steps for a planned shutdown, a short outage with return and a long outage with backfill, and must stay at 0 violations over 1,000 seeds in CI.
3. **Product probe** (`bench/product-path/failover-probe.py`, extended with a planned-restart mode and a data-loaded variant), against the roadmap's exit criteria:
   - A planned restart of any node refuses writes for under 1 s and copies no history.
   - A crash refuses writes to the affected tablets for at most about 10 s, independent of data size.
   - A node that returns within `dead_node_delay` copies no history and gets its tablets back.
4. **Storage tests**: slice export under concurrent writes and maintenance, resumable install after a crash at every step (`CrashFs`), and peak memory during backfill bounded by the slice budget.

## 4. Order of Work

1. TLA+ actions and mutations, checked by `specs/tla/run_tlc.py`.
2. `ENROLL` RPC and storage transitions on the product path, interim replicas for crashes, then planned shutdown with handoff.
3. Return and catch-up of the absent node, and the planned switch back.
4. Streaming backfill after `dead_node_delay`, and removal of the old rebuild path.
5. G6 steps, the probe's exit criteria and an evidence report.

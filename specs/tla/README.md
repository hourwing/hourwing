# Hourwing M1-G2 TLA+ Formal Specification & TLC Model-Checking Suite

This directory contains the TLA+ formal protocol specification, bounded exhaustive Breadth-First Search (BFS) model configurations, anti-vacuity mutation checks, and offline verification runners for Hourwing's **M1-G2** durability and replication gate.

---

## 1. File Layout & Module Structure

| File | Responsibility |
| --- | --- |
| `PacificACommon.tla` | Pure helper operators: finite-map utilities, lexicographic `(epoch, tablet_seq)` version ordering and LWW conflict resolution, `SeriesID` consistency checks (`Inv4`), bounded FIFO `retry_ledger` lookup/append/eviction, and bisimulation state compression for expired monotonic deadlines. |
| `PacificATablet.tla` | Main protocol state machine and all 10 core safety invariants (`Inv1`–`Inv10`). Models control-plane Raft leader failover, check-quorum leases and the post-election silence that counts from the newest contact the electing voters report (`cpContact`), two-phase linearizable reads, PacificA primary/backup dual-disk commits, epoch fencing, secondary roll-forward promotion, authority-clamped divergent prefix donation and full-replica learner rebuild, `SeriesDef` piggybacking during backfill, transient `NodeDown` vs permanent `DiskLost` secondary failures, per-`scope_id` compaction, 5-step whole-tablet learner migration, and interim WAL replicas (planned and unplanned replacement, donor catch-up and return, planned primary handoff). |
| `PacificACpLeaseRead.cfg` | Positive exhaustive BFS config 1: control-plane Raft failover, `cpLeaderLease` check-quorum over any majority, a silence of `ElectionTimeout + TabletLeaseDuration` after the newest check-quorum contact among the voters that elect the new leader, pre-return read-lease recheck, epoch fencing, roll-forward promotion, clamped divergent prefix donation, and learner rebuild. |
| `PacificADataPlaneIdem.cfg` | Positive exhaustive BFS config 2: multi-`scope_id` (`s1`/`s2`) pipelining, out-of-order frame reorder buffer with `(epoch, tablet_seq)` LWW resolution, bounded `retry_ledger` cross-failover idempotence and post-eviction LWW replay, single-disk replacement backfill with `SeriesDef`, and per-scope block compaction. |
| `PacificAMigrationRepair.cfg` | Positive exhaustive BFS config 3: 5-step whole-tablet learner migration (including planned `RevokeLease` handshake and `PendingGC` dual-coverage verification barrier) plus secondary failures during backfill distinguishing transient `NodeDown` from permanent `DiskLost`. |
| `PacificAMultiGeneration.cfg` | Positive exhaustive BFS config 4: multi-generation physical `SeriesID` coexistence, retained-donor reuse on failover (`TabletFailoverReuseRetained`), historical slice backfill (`BackfillHistoricalSlice`), and per-scope compaction (`CompactLocalBlocks`). |
| `PacificAInterimReplica.cfg` | Positive exhaustive BFS config 5: interim WAL replicas. A crashed or departing member is replaced by an interim secondary without history (`TabletReplaceFailedSecondary`, `PlannedReplaceSecondary`); the absent member is kept as a donor, drops its unacknowledged tail and copies the committed range it missed from the primary (`CatchUpRetainedTail`), then replaces the interim replica at a new epoch (`ReturnRetainedSecondary`); planned primary handoffs revoke the primary lease and wait for the acknowledgement before promoting the secondary, which either pairs with the former primary (`PlannedRevokePrimaryLease`, `PlannedPrimaryHandoff`, `InstallHandoffSecondary`, `PlannedHandoffAbort`) or, when the primary's node shuts down, with an interim replica (`PlannedPrimaryDepart`, the product's path). |
| `Mut1_NoCheckQuorumSilence.cfg` | Negative mutation 1: sets `EnableCheckQuorumSilence = FALSE` (waiting only one `T_lease`) → must trigger `Inv10_LeaseMutualExclusion`. |
| `Mut2_UncommittedVisibility.cfg` | Negative mutation 2: sets `EnableCommittedOnlyVisibility = FALSE` (exposing local durable uncommitted tail) → must trigger `Inv8_CommittedOnlyVisibility`. |
| `Mut3_MissingRepairSeriesDef.cfg` | Negative mutation 3: sets `EnableRepairSeriesDefs = FALSE` (omitting `SeriesDef` for existing series during backfill) → must trigger `Inv4_GlobalSeriesIdUniqueness`. |
| `Mut4_NoSourceGcBarrier.cfg` | Negative mutation 4: sets `EnableSourceGcBarrier = FALSE` (reclaiming migration source before dual-replica coverage is verified) → must trigger `Inv7_MigrationSafetyAndScopeIsolation`. |
| `Mut5_NoReadPreReturnRecheck.cfg` | Negative mutation 5: sets `EnableReadPreReturnRecheck = FALSE` (stale read surviving a pause across lease expiry) → must trigger `Inv5_ReadCompletenessFailClosed`. |
| `Mut6_BrokenRetryLedgerSync.cfg` | Negative mutation 6: sets `EnableRetryLedger = FALSE` (omitting `retry_ledger` sync across failover) → must trigger `Inv6_CrossFailoverIdempotence`. |
| `Mut7_NoRetainedDonorBarrier.cfg` | Negative mutation 7: sets `EnableRetainedDonorBarrier = FALSE` (reclaiming the returning donor while the interim secondary still lacks history) → must trigger `Inv2_DualDiskDurabilityZeroLoss`. |
| `Mut8_NoReturnCatchUpCheck.cfg` | Negative mutation 8: sets `EnableReturnCatchUpCheck = FALSE` (returning a donor as a full secondary before it holds the entries committed while it was away) → must trigger `Inv2_DualDiskDurabilityZeroLoss`. |
| `Mut9_NoPlannedRevokeAck.cfg` | Negative mutation 9: sets `EnablePlannedRevokeAck = FALSE` (promoting the secondary without the primary's revocation acknowledgement) → must trigger `Inv10_LeaseMutualExclusion`. |
| `Mut10_NoElectionReports.cfg` | Negative mutation 10: sets `EnableElectionReports = FALSE` (the new leader counts its silence from its own last contact and ignores its voters' reports) → must trigger `Inv10_LeaseMutualExclusion`. |
| `ClusterVersion.tla` | Rolling upgrades ([design](../../docs/design-proposals/rolling-upgrades.md)): the replicated log carries the cluster version; nodes stop, change builds (upgrade or roll back), restart, report their builds and apply entries or snapshots, and any running member proposes from the state it applied. Invariants `NoMisread` (no node reads an entry, snapshot or disk its build cannot read), `FormatGate` (nothing is written newer than the version in force) and `RaiseCoversMembers` (a raise never leaves a member behind that kept or upgraded its build). Ghost variables `misread` and `downgraded` are write-only. |
| `ClusterVersion.cfg` | Positive config 6: an upgrade from build 1 with two genesis voters and a node that may join as a learner, three stops and three build changes. |
| `ClusterVersionDowngrade.cfg` | Positive config 7: every node on build 2 at cluster version 1, with rollbacks to build 1 before and after the raise. |
| `MutV1_NoFormatGate.cfg` … `MutV8_NoJoinOrder.cfg` | Cluster-version mutations: writing the build's newest format (`FormatGate`), applying past a raise beyond the build, installing an unreadable snapshot, starting on an unreadable disk (`NoMisread`), a raise that ignores learners, a raise applied after a learner joined, a join of an old build after the raise, and a join checked by a proposer that has not applied a raise (`RaiseCoversMembers`). |
| `ProbeV1_CompleteUpgrade.cfg`, `ProbeV2_Rollback.cfg` | Reachability probes: a complete upgrade (learner joined, every node on build 2, version raised, a new-format entry applied everywhere) and a rollback before the raise. |
| `PacificAPlacement.tla`, `PacificAPlacement.cfg` | A bounded schedule over `PacificATablet` for a planned leader departure. It checks the ten core invariants and placement safety across both return paths. |
| `ProbeB1_RetainedReturn.cfg`, `ProbeB2_RestoredPrimary.cfg` | Reachability probes for returning a retained donor and restoring the original primary after the interim pair has completed its copy. |
| `run_tlc.py` | The offline runner checks audit isolation and the retry ledger, then runs 8 positive BFS configs, 18 mutations and 4 reachability probes with one worker. The scheduled placement paths contribute no action counts to the unrestricted models' coverage gate. Supports `--placement-only` and `--json-out`. |
| `check_retained_witness.py` | Targeted retained-donor re-enrollment and multi-generation same-label witness/mutation verification suite (85 cases + `--same-label` subset). |

---

## 2. Anti-Vacuity & Formal Modeling Guarantees

1. **Strict One-Way Isolation of Ghost Audit Variables (`auditVars`)**:
   - Ghost audit variables (`primaryByEpoch`, `ackedBySeq`, `authLog`, `globalSeriesRegistry`, `everEvictedBatches`, `strongReadWatermark`, and violation latches) are **write-only** inside protocol actions and read **only** inside `Inv1`–`Inv10`. They never appear in protocol guards, helper operators, branches, or state transitions. `run_tlc.py` enforces zero leakage via static taint analysis before invoking TLC.
2. **Monotonic-Clock Leases Without Cross-Host Wall-Clock Comparison**:
   - Every node starts with a distinct local monotonic clock offset `BootOffset(n)`. Control-plane failover (`TabletFailoverPromoteSecondary`) never inspects an isolated old primary's private `leaseExpiry[oldP]`; it advances epochs solely when `clock[cpLeader] >= cpSilenceUntil /\ clock[cpLeader] >= cpIssuedLeaseBound`. Each voter records, on its own clock, when a leader last counted it in a check-quorum (`cpContact`), and reports the age of that contact when it votes. Every check-quorum of an older leader shares a voter with the electing majority, so the new leader sets `cpSilenceUntil` to `ElectionTimeout + TabletLeaseDuration` after the newest reported contact (`ContactHorizon`). Thus `Inv10_LeaseMutualExclusion` is a non-trivial consequence of check-quorum and the reports; `Mut10` shows that counting only the new leader's own contact is unsafe.
3. **Authority-Clamped Divergent Prefix Donation & Learner Rebuild**:
   - Nodes decide lineage strictly from persisted `(epoch, seq)` entries and control-plane authoritative epoch cuts (`cpEpochCutSeq`), never from the global oracle `authLog`.
   - A reconnecting former primary holding uncommitted divergent entries beyond `cpEpochCutSeq` while `~ClusterDualCovered` enters read-only clamped donor state (`Divergent`, `ReadView = {}`): it never truncates its WAL in place or drops disk early, exports only the committed prefix strictly within `cpEpochCutSeq`, and transitions via `RebuildDivergentAsLearner` only after dual-replica coverage is verified.
4. **Bounded `retry_ledger` Cross-Failover Idempotence**:
   - Clients may retry any batch `b \in AllClientBatches` (including already `204`-ACKed batches) at any time. `PrimaryPrepareWrite` deduplicates retries strictly via the bounded `retryLedger[p]`. Retries within `LedgerCap` hit `ClientRetryWriteHit` idempotently even after failover; late retries after FIFO eviction receive a new `seq` resolved deterministically by `(epoch, tablet_seq)` LWW.
5. **Backfill `SeriesDef` Propagation & Transient vs Permanent Secondary Faults**:
   - A `Backfilling` secondary immediately participates in RF=2 dual-disk ACKs for new writes while receiving `SeriesDef` records alongside samples for older series. Out-of-order frames are buffered in `reorderBuf`. During backfill, transient `NodeDown` preserves disk state and fails closed with `CoverageGap` on uncovered reads; only permanent dual-disk `DiskLost` records lost ranges in `cpDeclaredLostSeqs`.

---

### Planned departure and return

`PacificAPlacement` extends `PacificATablet`. Every tablet transition uses an existing action of `Next`. Observing a heartbeat or a placement offer leaves the base state unchanged. The runner checks that the two probe configs use exactly the safety config plus their respective negated goals.

The initial CP leader is `ThirdNode`, while `FirstNode` owns the primary. An election first puts both roles on `FirstNode`. It renews and revokes a live lease, then `PlannedPrimaryDepart` promotes `SecondNode` with `ThirdNode` as interim. The outgoing leader votes in the election of `SecondNode`. Only then does `NodeCrash` model the process stopping with its disk intact.

The successor last heard from the departing node at tick 3 and takes office at tick 4. At tick 6 its election silence has ended, it has a current quorum lease, and that old observation is still inside the four-tick detector window. `PlacementSafety` checks the following distinctions.

- While the donor is down, the base action `ReturnRetainedSecondary` is disabled even though the detector still counts it as recently heard.
- After reboot with an incomplete interim, the base action is already enabled. The successor still withholds placement through a heartbeat and a delayed previous-term offer. An explicit current-term offer after election makes the donor eligible. The schedule checks the actual transition outcomes separately from the eligibility guard.
- Once the interim has full history, the base action stays disabled even for a live, eligible donor. The old disk can be retired only under the model's coverage barrier.

Both paths commit `b1` at sequence 2 while the departing node is down and the interim lacks `b0` at sequence 1.

| Run | Required outcome |
| --- | --- |
| `PacificAPlacement.cfg` | Exhaust the scheduled graph without a deadlock or invariant failure, including both orders of the two historical slices. Only the two completed states may stutter indefinitely via an explicit terminal step. |
| `ProbeB1_RetainedReturn.cfg` | Violate only `ProbeNoRetainedReturn`. The donor copies the missed tail with `CatchUpRetainedTail`, returns as secondary in epoch 3, and the interim is reclaimed. |
| `ProbeB2_RestoredPrimary.cfg` | Violate only `ProbeNoRestoredPrimary`. The interim pair becomes dual covered while the node is away. The retired node rejoins via `PlannedReplaceSecondary` and two `BackfillHistoricalSlice` actions. After reclaim, `PlannedRevokePrimaryLease`, `PlannedPrimaryHandoff` and `InstallHandoffSecondary` restore the original roles in epoch 4. |

Both goals require matching entries on two installed, fenced replicas, a live primary lease and an empty, idle interim. The safety run explores this schedule to completion. Each probe only establishes that its goal can be reached. The observations abstract the successor's local evidence for one node. Ticks are model units. Backfill timing, transport, Raft internals, placement heuristics, throughput and equivalence to the Rust implementation remain outside this check.

---

## 3. Core Safety Invariants (`Inv1`–`Inv10`)

| # | Safety Requirement | TLA+ Invariant | Core Assertion |
| --- | --- | --- | --- |
| 1 | Single primary & epoch fencing | `Inv1_SinglePrimaryPerEpoch` | At most one primary per `epoch`; `nodeEpoch[n] <= fencedEpoch[n]`; any request with `epoch < fencedEpoch` is rejected by storage fencing (`~fenceViolated`). |
| 2 | Dual-disk durability & single-fault zero loss | `Inv2_DualDiskDurabilityZeroLoss` | Every HTTP 204 batch is durably persisted on two replicas before ACK; under `diskLossesUsed <= 1`, every ACKed batch survives in at least one healthy lineage-compatible prefix and returns to dual-disk coverage after backfill. |
| 3 | Prefix completeness & monotonic roll-forward | `Inv3_PrefixCompletenessAndRollForward` | Authoritative committed history extends monotonically without conflict (`~prefixViolated`); a promoted secondary rolls forward its complete contiguous durable prefix. |
| 4 | Global `SeriesID` uniqueness & zero orphan samples | `Inv4_GlobalSeriesIdUniqueness` | No `SeriesID` is ever rebound to a different `(scope_id, label)` across replicas, epochs, or repair; every sample on every healthy replica has a matching same-scope `SeriesDef`. |
| 5 | Fail-closed read completeness & read-your-writes | `Inv5_ReadCompletenessFailClosed` | Every HTTP 200 read has complete coverage, watermark `>= AuditMaxAckedSeq`, and exact `(epoch, seq)` LWW agreement across replicas; any uncovered gap returns `CoverageGap`. |
| 6 | Cross-failover idempotence | `Inv6_CrossFailoverIdempotence` | Any `sub_batch_id` still inside the bounded `retry_ledger` window takes effect at most once in the authoritative committed prefix across arbitrary failovers and retries. |
| 7 | Migration safety & `scope_id` isolation | `Inv7_MigrationSafetyAndScopeIsolation` | Whole-tablet migration never reclaims the source replica before dual-replica coverage verification (`~prematureSourceDrop`); compaction, repair, and snapshots strictly isolate `scope_id`. |
| 8 | Committed-only visibility & divergence isolation | `Inv8_CommittedOnlyVisibility` | Every replica `ReadView(n)` exposes only `seq <= committedSeq[n]`; `Divergent`, `Learner`, and `RetainedSource` replicas expose an empty read view. |
| 9 | Linearizable read monotonicity | `Inv9_ReadMonotonicity` | Strong reads never observe data that later disappears, and returned read watermarks never regress (`~readMonoViolated`). |
| 10 | Monotonic-clock read-lease mutual exclusion | `Inv10_LeaseMutualExclusion` | Across all nodes and epochs at any instant, at most one node satisfies `HasValidReadLease(n)` (`clock[n] < leaseExpiry[n]`). |

---

## 4. Exhaustive Bounded BFS Results

These recorded results predate the placement schedule. A TLC result for `PacificAPlacement`, B1 and B2 is still pending.

Verified with `-XX:+UseParallelGC -Xmx2g -workers 1 -coverage 1` (all 10 invariants, static audit zero-leakage check, deadlock detection, and `states_left_on_queue = 0`):

- **Baseline 3-config suite (`PacificACpLeaseRead`, `PacificADataPlaneIdem`, `PacificAMigrationRepair`)**: **11,723,784** generated states, **963,628** distinct states, max depth **23**, **1,437,449** `ClientRetryWriteHit` transitions, **0 errors / 0 deadlocks**.
- **Full official 5-config suite (adding `PacificAMultiGeneration.cfg` and `PacificAInterimReplica.cfg`)**: **23,923,193** generated and **1,981,726** distinct states across all 5 exhaustive positive configs (`PacificACpLeaseRead`: **7,121,827** generated, **580,702** distinct, depth **22**, 334 s; `PacificAInterimReplica`: **10,562,615** generated, **852,584** distinct, depth **25**, 424 s), **42/42** audited actions non-zero, **10/10** negative mutations caught cleanly, in **1,028 s** on an Apple silicon laptop (Temurin 17, `tla2tools.jar` SHA-256 `71c10e61…`, `-workers 1`). Election reports grew `PacificACpLeaseRead`, the only config with a leader election, from 168,460 to 580,702 distinct states, because the model now tracks each voter's last contact and lets any majority refresh the check-quorum lease; the distinct counts of the other four configs are unchanged.
- **Full suite with the cluster-version model (7 configs)**: **35,907,372** generated and **3,375,144** distinct states across all 7 exhaustive positive configs (`ClusterVersion`: 7,150,388 generated, 796,529 distinct, depth 22, 70 s; `ClusterVersionDowngrade`: 4,833,791 generated, 596,889 distinct, depth 21, 56 s; the five `PacificATablet` configs unchanged), **52/52** audited actions non-zero, **18/18** mutations caught and **2/2** probes reached, in **1,255 s** on the same laptop.
- **Election-report reachability**: a separate probe within the `PacificACpLeaseRead` bounds reaches an epoch change in the step right after an election, at the same clock reading (a 6-state trace), when every voter's last contact is already a full `ContactHorizon` old; a silence counted from the election would have delayed it by `ContactHorizon`.
- **Interim-replica reachability**: separate probes reach the intended end states within the `PacificAInterimReplica` bounds: a committed write, a planned replacement, the donor's catch-up and its return as a full secondary with the interim replica reclaimed (8 steps); the donor returning with a write it missed (8 steps); and a complete planned handoff (revoke, promote, reinstall the old primary as secondary, 4 steps).
- **Cluster-version reachability**: `ProbeV1_CompleteUpgrade` reaches a complete rolling upgrade in a 20-state trace and `ProbeV2_Rollback` a rollback before the raise in a 7-state trace, both within the `ClusterVersion.cfg` bounds.

| Mutation Config | Disabled Safety Guard | Caught Invariant | Trace Steps | Distinct States | Elapsed |
| --- | --- | --- | ---: | ---: | ---: |
| `Mut1_NoCheckQuorumSilence.cfg` | `EnableCheckQuorumSilence = FALSE` | `Inv10_LeaseMutualExclusion` | 5 | 638 | 0.72 s |
| `Mut2_UncommittedVisibility.cfg` | `EnableCommittedOnlyVisibility = FALSE` | `Inv8_CommittedOnlyVisibility` | 2 | 5 | 0.49 s |
| `Mut3_MissingRepairSeriesDef.cfg` | `EnableRepairSeriesDefs = FALSE` | `Inv4_GlobalSeriesIdUniqueness` | 5 | 624 | 0.67 s |
| `Mut4_NoSourceGcBarrier.cfg` | `EnableSourceGcBarrier = FALSE` | `Inv7_MigrationSafetyAndScopeIsolation` | 7 | 5,543 | 1.38 s |
| `Mut5_NoReadPreReturnRecheck.cfg` | `EnableReadPreReturnRecheck = FALSE` | `Inv5_ReadCompletenessFailClosed` | 10 | 52,386 | 8.69 s |
| `Mut6_BrokenRetryLedgerSync.cfg` | `EnableRetryLedger = FALSE` | `Inv6_CrossFailoverIdempotence` | 7 | 2,688 | 1.02 s |
| `Mut7_NoRetainedDonorBarrier.cfg` | `EnableRetainedDonorBarrier = FALSE` | `Inv2_DualDiskDurabilityZeroLoss` | 6 | 871 | 0.65 s |
| `Mut8_NoReturnCatchUpCheck.cfg` | `EnableReturnCatchUpCheck = FALSE` | `Inv2_DualDiskDurabilityZeroLoss` | 9 | 10,357 | 2.75 s |
| `Mut9_NoPlannedRevokeAck.cfg` | `EnablePlannedRevokeAck = FALSE` | `Inv10_LeaseMutualExclusion` | 2 | 8 | 0.43 s |
| `Mut10_NoElectionReports.cfg` | `EnableElectionReports = FALSE` | `Inv10_LeaseMutualExclusion` | 8 | 7,767 | 1.66 s |
| `MutV1_NoFormatGate.cfg` | `EnableFormatGate = FALSE` | `FormatGate` | 2 | 4 | 0.39 s |
| `MutV2_NoApplyBarrier.cfg` | `EnableApplyBarrier = FALSE` | `NoMisread` | 10 | 20,827 | 1.10 s |
| `MutV3_NoSnapshotCheck.cfg` | `EnableSnapshotCheck = FALSE` | `NoMisread` | 8 | 3,546 | 0.64 s |
| `MutV4_NoStartupCheck.cfg` | `EnableStartupCheck = FALSE` | `NoMisread` | 8 | 4,698 | 0.59 s |
| `MutV5_NoLearnerReports.cfg` | `EnableLearnerReports = FALSE` | `RaiseCoversMembers` | 12 | 108,980 | 3.65 s |
| `MutV6_NoMembershipCheck.cfg` | `EnableMembershipCheck = FALSE` | `RaiseCoversMembers` | 12 | 108,980 | 3.75 s |
| `MutV7_NoJoinCheck.cfg` | `EnableJoinCheck = FALSE` | `RaiseCoversMembers` | 12 | 184,561 | 6.41 s |
| `MutV8_NoJoinOrder.cfg` | `EnableJoinOrder = FALSE` | `RaiseCoversMembers` | 12 | 130,149 | 4.69 s |

---

## 5. Running Locally

From the repository root (runs fully offline, isolating TLC `-metadir` under `/tmp/tlc-meta-*` and cleaning up on exit):

```bash
python3 -B specs/tla/run_tlc.py

# Just the placement safety check and B1/B2, with a separate receipt label
python3 -B specs/tla/run_tlc.py --placement-only

# Optional JSON receipt output outside the working tree:
python3 -B specs/tla/run_tlc.py --json-out /tmp/m1-g2-tlc-receipt.json

# Targeted retained-donor & multi-generation verification suite (85 cases):
python3 -B specs/tla/check_retained_witness.py
python3 -B specs/tla/check_retained_witness.py --same-label
```

Environment overrides:
- `JAVA_BIN`: path to the `java` binary (Java 17+).
- `TLA2TOOLS_JAR`: path to `tla2tools.jar` (defaults to `<repo>/.cache/tla2tools.jar`).

---

## 6. Verification Bounds & Caveats

TLC exhaustively checks all reachable states strictly within the finite constants below (`ElectionTimeout = 2`, `TabletLeaseDuration = 1`, so a new leader is silent for up to 3 ticks after the newest reported contact, 3 nodes `n1`–`n3`):

| Config | Scopes | ClientBatches | MaxSeq | MaxEpoch | MaxTicks | MaxCpFailovers | MaxNodeFails | MaxDiskLosses | MaxMigrations | MaxPlannedSwitches | LedgerCap |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `PacificACpLeaseRead` | 1 | 1 | 2 | 3 | 3 | 1 | 1 | 0 | 0 | 0 | 2 |
| `PacificADataPlaneIdem` | 2 | 2 | 3 | 2 | 1 | 0 | 1 | 1 | 0 | 0 | 1 |
| `PacificAMigrationRepair` | 2 | 1 | 2 | 3 | 1 | 0 | 1 | 2 | 1 | 0 | 2 |
| `PacificAInterimReplica` | 1 | 1 | 2 | 4 | 2 | 0 | 1 | 0 | 0 | 2 | 2 |
| `PacificAPlacement` and B1/B2 | 1 | 1 | 2 | 4 | 8 | 2 | 1 | 0 | 0 | 3 | 2 |

`ClusterVersion.tla` uses its own constants: three nodes (two genesis voters, one possible learner), builds 1 and 2 (build `b` runs cluster versions `b - 1` and `b`), a log of at most 3 entries, and at most 3 stops and 3 build changes (`ClusterVersion.cfg`) or 2 and 2 starting from build 2 (`ClusterVersionDowngrade.cfg`).

What bounded TLA+ checking **does not** prove by itself:
- Unbounded safety for arbitrary node counts, unbounded sequence lengths, or arbitrary consecutive failures beyond the modeled constants.
- Code-level equivalence between the TLA+ spec and the Rust implementation (validated separately via `M1-G4`, `M1-G5`, and the 23,000-seed `M1-G6` deterministic fault matrix in [`docs/gates.json`](../../docs/gates.json)).
- Performance, liveness, or recovery time objectives (RTO). A reachability witness establishes the existence of a path.

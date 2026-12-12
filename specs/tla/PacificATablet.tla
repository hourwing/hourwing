--------------------------- MODULE PacificATablet ---------------------------
(***************************************************************************)
(* Hourwing (Hourwing) M1-G2 Formal Specification: PacificA Tablet Replication *)
(*                                                                         *)
(* Models the finalized cluster architecture (D1-D8, D10, D12), M1-G1      *)
(* Tablet Engine Contract (§1-§10), and all 2026-11-30 review fixes        *)
(* (H1, H2, M1, M2, M3, M6):                                               *)
(*   1. Control plane Raft leader check-quorum lease, failover silence     *)
(*      window (ElectionTimeout + TabletLeaseDuration after the newest     *)
(*      contact any voter reports), planned lease revocation, and          *)
(*      two-phase strong read pre-return monotonic clock recheck (D1, D3,  *)
(*      H1, Contract §10).                                                 *)
(*   2. PacificA dual-disk write commit, storage epoch fencing, surviving  *)
(*      secondary roll-forward, clamped pre-divergence prefix donation &   *)
(*      divergent old primary whole-replica Learner rebuild, bounded       *)
(*      retry_ledger, and (epoch, tablet_seq) conflict resolution with     *)
(*      in-order application (D2, D6, D12, H2, M3, M6, Contract §1-§5,     *)
(*      §8-§9).                                                            *)
(*   3. Immediate dual-disk new writes on Backfilling secondary with       *)
(*      attached SeriesDef frames, background logical slice repair,        *)
(*      NodeDown vs DiskLost secondary failure handling with fail-closed   *)
(*      CoverageGap, per-scope local compaction, and 5-step whole-tablet   *)
(*      Learner migration with source GC coverage barrier (D4, D5, D7, D8, *)
(*      M1, M2, Contract §6-§7).                                           *)
(*   4. Strict separation of protocol state vs ghost audit state:          *)
(*      `auditVars` are write-only in actions and read ONLY in Inv1-Inv10, *)
(*      never in any protocol guard or non-audit state transition.         *)
(*   5. Interim WAL replicas: a failed member is replaced by an interim    *)
(*      secondary without history; a returning donor keeps its clamped     *)
(*      committed prefix, drops its uncommitted tail, catches up from the  *)
(*      primary and replaces the interim replica at a new epoch. Planned   *)
(*      handoffs revoke the primary's lease with an acknowledgement.       *)
(*   6. Election reports: every voter reports how long ago a leader of an  *)
(*      older term could last have counted it in a quorum. A new leader    *)
(*      waits one check-quorum lease plus one tablet lease after the most  *)
(*      recent such contact among its voters, not after its own election.  *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets, TLC, PacificACommon

CONSTANTS
    Nodes,                          \* Set of cluster nodes, e.g. {"n1", "n2", "n3"}
    Scopes,                         \* Set of RouteKey scope_ids, e.g. {"s1", "s2"}
    ClientBatches,                  \* Additional client sub_batch_ids beyond "b0", e.g. {"b1", "b2"}
    MaxSeq,                         \* Maximum tablet_seq bound (including initial seq=1)
    MaxEpoch,                       \* Maximum tablet epoch bound
    MaxTicks,                       \* Maximum discrete monotonic clock ticks
    MaxCpFailovers,                 \* Maximum control-plane Raft leader switches
    MaxNodeFails,                   \* Maximum transient node crash events (NodeDown)
    MaxDiskLosses,                  \* Maximum permanent disk loss events (DiskLost)
    MaxMigrations,                  \* Maximum whole-tablet Learner migrations
    MaxPlannedSwitches,             \* Maximum planned reconfigurations (revoke, replace, return)
    LedgerCap,                      \* Bounded retry_ledger FIFO window capacity (M6)
    ElectionTimeout,                \* Control-plane Raft check-quorum lease duration
    TabletLeaseDuration,            \* Tablet primary monotonic read lease duration
    \* --- Anti-vacuity mutation switches (all TRUE in production design) ---
    EnableCheckQuorumSilence,       \* H1: CP check-quorum + post-election silence + planned revoke wait
    EnableElectionReports,          \* Inv10: Silence counts from the newest older-term contact among all voters
    EnableReadPreReturnRecheck,     \* H1/D3: Two-phase strong read rechecks clock < leaseExpiry before 200
    EnableCommittedOnlyVisibility,  \* H2/D2.5: ReadView filters <= committedSeq & hides Divergent/Learner
    EnableRepairSeriesDefs,         \* M1/D2.6: Attach SeriesDef for pre-existing series during Backfilling
    EnableSourceGcBarrier,          \* D5.5/Inv7: Verify dual-replica coverage before dropping PendingGC source
    EnableRetryLedger,              \* D6/M6/Inv6: Sync & enforce bounded retry_ledger across failover
    EnableRetainedDonorBarrier,     \* Inv2: Keep a RetainedSource donor until the active pair is dual covered
    EnableReturnCatchUpCheck,       \* Inv2: A returning donor must be caught up before it replaces the interim replica
    EnablePlannedRevokeAck          \* Inv10: Planned handoff only after the primary acknowledged lease revocation

ASSUME Cardinality(Nodes) >= 3
ASSUME Cardinality(Scopes) >= 1
ASSUME TabletLeaseDuration >= 1 /\ ElectionTimeout >= 1

-----------------------------------------------------------------------------
(* Deterministic node-local monotonic clock boot offsets (D3).             *)
(* Distinct offsets ensure no action or invariant can ever cheat by        *)
(* comparing wall-clock values across different nodes.                     *)
NodeOrder == SetToSeq(Nodes)

BootOffset(n) ==
    LET idxs == {i \in 1..Len(NodeOrder) : NodeOrder[i] = n}
    IN 10 * SetMin(idxs)

FirstNode  == NodeOrder[1]
SecondNode == NodeOrder[2]
ThirdNode  == NodeOrder[3]

ScopeOrder == SetToSeq(Scopes)
PrimaryScope   == ScopeOrder[1]
SecondaryScope == IF Len(ScopeOrder) >= 2 THEN ScopeOrder[2] ELSE ScopeOrder[1]

\* Complete set of sub_batch_ids that clients may submit or retry (including "b0")
AllClientBatches == {"b0"} \cup ClientBatches

\* Deterministic workload specification for client batches:
\*   - "b0" (pre-committed at seq=1 in Init, and retryable by clients to test D6/M6!):
\*          (PrimaryScope, "k1", ts=1, val=100), sid=1
\*   - "b1": overwrites (PrimaryScope, "k1", ts=1, val=200) -> exercises M1 (existing sid=1
\*           during Backfilling) and M3 ((epoch, seq) LWW conflict on (sid=1, ts=1))!
\*   - "b2": writes (SecondaryScope, "k1", ts=2, val=300) -> same label "k1" under second
\*           scope_id, exercising Inv4 SeriesID allocation & Inv7 scope isolation & M6 eviction!
BatchSpec(b) ==
    IF b = "b0" THEN
        [scope |-> PrimaryScope, label |-> "k1", ts |-> 1, val |-> 100]
    ELSE IF b = "b1" THEN
        [scope |-> PrimaryScope, label |-> "k1", ts |-> 1, val |-> 200]
    ELSE IF b = "b2" THEN
        [scope |-> SecondaryScope, label |-> "k1", ts |-> 2, val |-> 300]
    ELSE
        [scope |-> PrimaryScope, label |-> "k2", ts |-> 2, val |-> 400]

InitEntry == [
    epoch   |-> 1,
    seq     |-> 1,
    batchId |-> "b0",
    scope   |-> PrimaryScope,
    sid     |-> 1,
    ts      |-> 1,
    val     |-> 100
]

InitSeriesDef == [scope |-> PrimaryScope, label |-> "k1"]

NoMigration == [
    phase       |-> "None",
    source      |-> "None",
    target      |-> "None",
    companion   |-> "None",
    revokeAcked |-> FALSE
]

-----------------------------------------------------------------------------
VARIABLES
    \* --- Monotonic clocks & Control Plane Raft state (D1, D3, D8, H1, M2) ---
    clock,                  \* [Nodes -> Nat] local monotonic Instant per node
    ticks,                  \* 0..MaxTicks elapsed physical time units
    cpLeader,               \* Current authoritative CP Raft leader \in Nodes
    cpLeaderLeaseExpiry,    \* CP leader check-quorum lease expiry in clock[cpLeader]
    cpSilenceUntil,         \* CP failover silence deadline in clock[cpLeader]
    cpIssuedLeaseBound,     \* Upper bound in clock[cpLeader] of last issued tablet lease
    cpContact,              \* [Nodes -> Nat] when a CP leader last counted n in a check-quorum, in clock[n]
    oldCpLeader,            \* Deposed/isolated old CP leader \in Nodes \cup {"None"}
    oldCpLeaseExpiry,       \* Frozen check-quorum expiry of isolated oldCpLeader
    oldCpEpoch,             \* Frozen tablet epoch in isolated oldCpLeader's Raft view
    oldCpPrimary,           \* Frozen tablet primary in isolated oldCpLeader's Raft view
    cpElectionsUsed,        \* Count of CP leader switches used
    cpEpoch,                \* Authoritative tablet epoch in CP Raft log
    cpPrimary,              \* Authoritative tablet primary \in Nodes
    cpSecondary,            \* Authoritative tablet secondary \in Nodes \cup {"None"}
    cpEpochCutSeq,          \* CP Raft LineageHistory: Map(closedEpoch -> rollForwardCutSeq) (D1, Contract §9.2)
    cpMilestoneSeq,         \* CP Raft low-frequency coverage milestone watermark (D1, D8)
    cpDeclaredLostSeqs,     \* CP Raft confirmed permanent lost seq ranges after double DiskLost (M2)

    \* --- Whole-tablet Learner migration & planned reconfiguration state (D5) ---
    migration,              \* Migration state machine record
    migrationsUsed,         \* Count of migrations initiated
    handoff,                \* Self-fenced primary of a planned handoff until it rejoins as secondary, or "None"
    plannedUsed,            \* Count of planned reconfigurations started

    \* --- Node health & fault budgets (M2) ---
    nodeState,              \* [Nodes -> {"Up", "Down"}]
    diskState,              \* [Nodes -> {"Intact", "Lost"}]
    nodeFailsUsed,          \* Transient NodeDown count
    diskLossesUsed,         \* Permanent DiskLost count

    \* --- Per-node tablet replica & storage engine state (D2, D6, D8, D12) ---
    localRole,              \* [Nodes -> {"Primary","Secondary","Backfilling","Learner","Divergent","PendingGC","RetainedSource","Idle"}]
    nodeEpoch,              \* [Nodes -> 0..MaxEpoch] epoch known by replica
    fencedEpoch,            \* [Nodes -> 0..MaxEpoch] WAL/manifest storage fence
    leaseExpiry,            \* [Nodes -> Nat] primary read lease expiry in clock[n]
    entries,                \* [Nodes -> Map(seq -> Entry)] persisted entries (DOMAIN = logical coverage)
    reorderBuf,             \* [Nodes -> BufEntry] 1-slot out-of-order replication buffer (M3)
    durableSeq,             \* [Nodes -> 0..MaxSeq] highest contiguous live seq persisted
    committedSeq,           \* [Nodes -> 0..MaxSeq] local committed watermark
    seriesDefs,             \* [Nodes -> Map(sid -> [scope, label])] persisted SeriesID table
    maxSeriesId,            \* [Nodes -> Nat] monotonic local SeriesID allocator counter
    retryLedger,            \* [Nodes -> Seq([batchId, seq])] bounded idempotence ledger (M6)
    inFlightReadNode,       \* Node currently paused mid-flight in two-phase strong read ("None" if none)

    \* --- Pure Ghost / Audit Variables (NEVER read in protocol guards or non-audit updates!) ---
    primaryByEpoch,         \* Ghost Map(epoch -> Node) unique primary assigned per epoch (Inv1)
    ackedBySeq,             \* Ghost Map(seq -> [batchId, dualPersistedAtAck]) HTTP 204 truth ledger (Inv2, Inv3, Inv5)
    authLog,                \* Ghost Map(seq -> Entry) authoritative committed prefix (Inv3, Inv5, Inv6, Inv9)
    globalSeriesRegistry,   \* Ghost Map(sid -> [scope, label]) all committed SeriesIDs (Inv4, Inv5)
    everEvictedBatches,     \* Ghost Set of batchIds legitimately evicted by LedgerCap (M6 / Inv6)
    strongReadWatermark,    \* Ghost highest watermark returned by any HTTP 200 strong read (Inv9)
    fenceViolated,          \* Ghost latch: stale-epoch write/control accepted past fence (Inv1)
    prefixViolated,         \* Ghost latch: committed prefix rolled back or conflicted (Inv3, Inv9)
    seriesCorrupted,        \* Ghost latch: conflicting SeriesDef observed on replica (Inv4)
    readViolation,          \* Ghost latch: HTTP 200 read broke completeness / RYW / LWW / scope (Inv5)
    prematureSourceDrop,    \* Ghost latch: PendingGC source dropped before dual-replica coverage (Inv7)
    readMonoViolated        \* Ghost latch: strong read watermark retreated or saw unauth data (Inv9)

cpVars      == <<clock, ticks, cpLeader, cpLeaderLeaseExpiry, cpSilenceUntil,
                 cpIssuedLeaseBound, cpContact, oldCpLeader, oldCpLeaseExpiry,
                 oldCpEpoch, oldCpPrimary, cpElectionsUsed,
                 cpEpoch, cpPrimary, cpSecondary,
                 cpEpochCutSeq, cpMilestoneSeq, cpDeclaredLostSeqs>>
migVars     == <<migration, migrationsUsed, handoff, plannedUsed>>
faultVars   == <<nodeState, diskState, nodeFailsUsed, diskLossesUsed>>
storageVars == <<localRole, nodeEpoch, fencedEpoch, leaseExpiry, entries,
                 reorderBuf, durableSeq, committedSeq, seriesDefs, maxSeriesId,
                 retryLedger, inFlightReadNode>>
auditVars   == <<primaryByEpoch, ackedBySeq, authLog,
                 globalSeriesRegistry, everEvictedBatches,
                 strongReadWatermark, fenceViolated,
                 prefixViolated, seriesCorrupted, readViolation,
                 prematureSourceDrop, readMonoViolated>>

vars == <<cpVars, migVars, faultVars, storageVars, auditVars>>

-----------------------------------------------------------------------------
(* Pure Protocol Helpers (STRICTLY ZERO `auditVars` REFERENCES!)           *)

UpNodes == {n \in Nodes : nodeState[n] = "Up"}
IntactNodes == {n \in Nodes : diskState[n] = "Intact"}
HasCpQuorum == Cardinality(UpNodes) * 2 > Cardinality(Nodes)
\* A check-quorum contact older than this bounds no tablet lease.
ContactHorizon == ElectionTimeout + TabletLeaseDuration

\* Logical sequence coverage of node n (D8)
Coverage(n) == DOMAIN entries[n]

\* In-flight uncommitted WAL tail batchIds on primary p: (committedSeq[p], durableSeq[p]].
\* Does NOT scan committed historical entries (L0/L1 parts do not index sub_batch_id).
UncommittedBatchIds(p) ==
    {entries[p][s].batchId :
        s \in (DOMAIN entries[p] \cap ((committedSeq[p] + 1)..durableSeq[p]))}

\* Durable bounds available without asking an unreachable replica.
CpHistoryCut == SetMax({cpMilestoneSeq} \cup {cpEpochCutSeq[e] : e \in DOMAIN cpEpochCutSeq})

\* Committed sequence frontier known to CP Raft & intact storage replicas
ActiveCommittedTarget ==
    SetMax({cpMilestoneSeq}
           \cup {committedSeq[x] : x \in IntactNodes}
           \cup {cpEpochCutSeq[e] : e \in DOMAIN cpEpochCutSeq})

\* All committed sequence numbers up to w not confirmed permanently lost in CP Raft (M2)
RequiredCommittedSeqs(w) ==
    (1..w) \ cpDeclaredLostSeqs

\* Whether two distinct active intact replicas currently hold all required history
ClusterDualCovered ==
    /\ cpSecondary # "None"
    /\ {cpPrimary, cpSecondary} \subseteq (UpNodes \cap IntactNodes)
    /\ LET req == RequiredCommittedSeqs(SetMax({CpHistoryCut, committedSeq[cpPrimary],
                                                committedSeq[cpSecondary]}))
       IN /\ req \subseteq Coverage(cpPrimary)
          /\ req \subseteq Coverage(cpSecondary)

\* Highest authoritative cutpoint prior to epoch e from CP Raft cpEpochCutSeq (Contract §9.2)
PrevEpochCut(e) ==
    LET prior == {k \in DOMAIN cpEpochCutSeq : k < e}
    IN IF prior = {} THEN 0
       ELSE SetMax({cpEpochCutSeq[k] : k \in prior})

\* Lineage verification of entry `e` at sequence `s` using ONLY persisted (e.epoch, s)
\* and CP Raft `cpEpochCutSeq` / `cpEpoch` (DEF-1 & Contract §9.2 `evaluate_lineage`):
\*   - Closed epoch (e.epoch \in DOMAIN cpEpochCutSeq): PrevEpochCut(e.epoch) < s <= cpEpochCutSeq[e.epoch]
\*   - Open authoritative epoch (e.epoch = cpEpoch): PrevEpochCut(cpEpoch) < s
EntryMatchesLineage(e, s) ==
    IF e.epoch \in DOMAIN cpEpochCutSeq THEN
        /\ PrevEpochCut(e.epoch) < s
        /\ s <= cpEpochCutSeq[e.epoch]
    ELSE
        /\ e.epoch = cpEpoch
        /\ PrevEpochCut(cpEpoch) < s

\* Whether node n holds any persisted entry that diverged from CP Raft lineage (H2 / Contract §9.2)
HasDivergentTail(n) ==
    \E s \in DOMAIN entries[n] : ~EntryMatchesLineage(entries[n][s], s)

\* Longest common pre-divergence cutpoint (clampEpoch, clampSeq) of donor n (DEF-1 / Contract §9.2):
\* Computed strictly from persisted (epoch, seq) and CP Raft `cpEpochCutSeq` (`zero` auditVars!).
\* Even when n has a divergent uncommitted tail above `clampSeq`, entries `1..clampSeq` belong
\* to closed authoritative epoch spans and can be donated read-only until dual coverage completes.
DonorClamp(n) ==
    LET validPrefixEnds ==
            {s \in DOMAIN entries[n] :
                \A k \in 1..s :
                    (k \in DOMAIN entries[n]) => EntryMatchesLineage(entries[n][k], k)}
        cSeq == SetMax(validPrefixEnds)
        cEp  == IF cSeq = 0 THEN 0 ELSE entries[n][cSeq].epoch
    IN [epoch |-> cEp, seq |-> cSeq]

\* Node n's local ReadView (D2.5, H2, Inv8):
\* When EnableCommittedOnlyVisibility = TRUE:
\*   - Divergent, Learner, RetainedSource, and Idle/Lost replicas expose nothing;
\*   - Active/PendingGC replicas strictly filter entries to s <= committedSeq[n].
\* When EnableCommittedOnlyVisibility = FALSE (Mut2 bug):
\*   - Replicas expose all locally persisted entries regardless of committedSeq!
ReadView(n) ==
    IF diskState[n] = "Lost" THEN {}
    ELSE IF EnableCommittedOnlyVisibility THEN
        IF localRole[n] \in {"Divergent", "Learner", "RetainedSource", "Idle"} THEN {}
        ELSE {entries[n][s] : s \in {k \in DOMAIN entries[n] : k <= committedSeq[n]}}
    ELSE
        IF localRole[n] = "Idle" THEN {}
        ELSE {entries[n][s] : s \in DOMAIN entries[n]}

\* Valid monotonic primary read lease check on node n (D3, Inv10)
HasValidReadLease(n) ==
    /\ nodeState[n] = "Up"
    /\ diskState[n] = "Intact"
    /\ localRole[n] = "Primary"
    /\ clock[n] < leaseExpiry[n]

-----------------------------------------------------------------------------
(* Pure Ghost / Audit Helpers (USED ONLY IN AUDIT UPDATES & INV1-INV10!)   *)

AuditMaxAckedSeq ==
    SetMax(DOMAIN ackedBySeq)

\* Independent logical oracle: use the client's submitted identity, timestamp
\* and value, ignoring both the replica's ID directory and its LWW resolver.
\* There is one sample per sequence in this model (ordinal is always zero).
AuditBatchView(rows, sc) ==
    LET scoped == {e \in rows : BatchSpec(e.batchId).scope = sc}
        key(e) == <<BatchSpec(e.batchId).label, BatchSpec(e.batchId).ts>>
        keys == {key(e) : e \in scoped}
    IN [k \in keys |->
        LET matches == {e \in scoped : key(e) = k}
            epoch == SetMax({e.epoch : e \in matches})
            latest == SetMax({e.seq : e \in {r \in matches : r.epoch = epoch}})
            winner == CHOOSE e \in matches : e.epoch = epoch /\ e.seq = latest
        IN BatchSpec(winner.batchId).val]

AuditExpectedView(sc, w) ==
    LET visibleAuth == {authLog[s] : s \in (DOMAIN authLog \cap RequiredCommittedSeqs(w))}
    IN AuditBatchView(visibleAuth, sc)

-----------------------------------------------------------------------------
(* Initial State                                                           *)
(* Starts in Epoch 1 with (Primary = FirstNode, Secondary = SecondNode)    *)
(* holding pre-committed historical baseline batch "b0" at seq=1 (sid=1),  *)
(* CP Raft Leader on ThirdNode, and ThirdNode tablet replica Idle.         *)
Init ==
    LET initEntries == MapPut(EmptyMap, 1, InitEntry)
        initDefs    == MapPut(EmptyMap, 1, InitSeriesDef)
        initLedgerP == IF LedgerCap >= 1
                       THEN <<[batchId |-> "b0", seq |-> 1]>>
                       ELSE <<>>
        initLedgerS == IF EnableRetryLedger THEN initLedgerP ELSE <<>>
    IN
    /\ clock               = [n \in Nodes |-> BootOffset(n)]
    /\ ticks               = 0
    /\ cpLeader            = ThirdNode
    /\ cpLeaderLeaseExpiry = BootOffset(ThirdNode) + ElectionTimeout
    /\ cpSilenceUntil      = BootOffset(ThirdNode)
    /\ cpIssuedLeaseBound  = BootOffset(ThirdNode) + TabletLeaseDuration
    /\ cpContact           = [n \in Nodes |-> BootOffset(n)]
    /\ oldCpLeader         = "None"
    /\ oldCpLeaseExpiry    = 0
    /\ oldCpEpoch          = 0
    /\ oldCpPrimary        = "None"
    /\ cpElectionsUsed     = 0
    /\ cpEpoch             = 1
    /\ cpPrimary           = FirstNode
    /\ cpSecondary         = SecondNode
    /\ cpEpochCutSeq       = EmptyMap
    /\ cpMilestoneSeq      = 1
    /\ cpDeclaredLostSeqs  = {}
    /\ migration           = NoMigration
    /\ migrationsUsed      = 0
    /\ handoff             = "None"
    /\ plannedUsed         = 0
    /\ nodeState           = [n \in Nodes |-> "Up"]
    /\ diskState           = [n \in Nodes |-> "Intact"]
    /\ nodeFailsUsed       = 0
    /\ diskLossesUsed      = 0
    /\ localRole           = [n \in Nodes |->
                                IF n = FirstNode THEN "Primary"
                                ELSE IF n = SecondNode THEN "Secondary"
                                ELSE "Idle"]
    /\ nodeEpoch           = [n \in Nodes |->
                                IF n \in {FirstNode, SecondNode} THEN 1 ELSE 0]
    /\ fencedEpoch         = [n \in Nodes |->
                                IF n \in {FirstNode, SecondNode} THEN 1 ELSE 0]
    /\ leaseExpiry         = [n \in Nodes |->
                                IF n = FirstNode
                                THEN BootOffset(FirstNode) + TabletLeaseDuration
                                ELSE BootOffset(n)]
    /\ entries             = [n \in Nodes |->
                                IF n \in {FirstNode, SecondNode} THEN initEntries ELSE EmptyMap]
    /\ reorderBuf          = [n \in Nodes |-> NoBufEntry]
    /\ durableSeq          = [n \in Nodes |->
                                IF n \in {FirstNode, SecondNode} THEN 1 ELSE 0]
    /\ committedSeq        = [n \in Nodes |->
                                IF n \in {FirstNode, SecondNode} THEN 1 ELSE 0]
    /\ seriesDefs          = [n \in Nodes |->
                                IF n \in {FirstNode, SecondNode} THEN initDefs ELSE EmptyMap]
    /\ maxSeriesId         = [n \in Nodes |->
                                IF n \in {FirstNode, SecondNode} THEN 1 ELSE 0]
    /\ retryLedger         = [n \in Nodes |->
                                IF n = FirstNode THEN initLedgerP
                                ELSE IF n = SecondNode THEN initLedgerS
                                ELSE <<>>]
    /\ inFlightReadNode    = "None"
    /\ primaryByEpoch      = MapPut(EmptyMap, 1, FirstNode)
    /\ ackedBySeq          = MapPut(EmptyMap, 1,
                                [batchId |-> "b0", dualPersistedAtAck |-> TRUE])
    /\ authLog             = MapPut(EmptyMap, 1, InitEntry)
    /\ globalSeriesRegistry = initDefs
    /\ everEvictedBatches  = IF LedgerCap = 0 THEN {"b0"} ELSE {}
    /\ strongReadWatermark = 0
    /\ fenceViolated       = FALSE
    /\ prefixViolated      = FALSE
    /\ seriesCorrupted     = FALSE
    /\ readViolation       = FALSE
    /\ prematureSourceDrop = FALSE
    /\ readMonoViolated    = FALSE

-----------------------------------------------------------------------------
(* 1. Control Plane & Monotonic Lease Actions (D1, D3, H1)                 *)

\* Advance monotonic Instant across all nodes by 1 discrete time unit,
\* canonicalizing already-expired deadlines to avoid spurious timer-history states.
TickClock ==
    /\ ticks < MaxTicks
    /\ LET nextClock == [n \in Nodes |-> clock[n] + 1]
       IN
       /\ ticks'               = ticks + 1
       /\ clock'               = nextClock
       /\ cpLeaderLeaseExpiry' = ClampExpired(cpLeaderLeaseExpiry, nextClock[cpLeader])
       /\ cpSilenceUntil'      = ClampExpired(cpSilenceUntil, nextClock[cpLeader])
       /\ cpIssuedLeaseBound'  = ClampExpired(cpIssuedLeaseBound, nextClock[cpLeader])
       \* A contact older than one check-quorum lease plus one tablet lease bounds nothing.
       /\ cpContact'           = [n \in Nodes |->
                                     IF nextClock[n] - cpContact[n] > ContactHorizon
                                     THEN nextClock[n] - ContactHorizon
                                     ELSE cpContact[n]]
       /\ oldCpLeaseExpiry'    = IF oldCpLeader = "None" THEN 0
                                 ELSE ClampExpired(oldCpLeaseExpiry, nextClock[oldCpLeader])
       /\ leaseExpiry'         = [n \in Nodes |-> ClampExpired(leaseExpiry[n], nextClock[n])]
    /\ UNCHANGED <<cpLeader, oldCpLeader, oldCpEpoch, oldCpPrimary,
                   cpElectionsUsed, cpEpoch, cpPrimary, cpSecondary,
                   cpEpochCutSeq, cpMilestoneSeq, cpDeclaredLostSeqs,
                   migVars, faultVars,
                   localRole, nodeEpoch, fencedEpoch, entries, reorderBuf,
                   durableSeq, committedSeq, seriesDefs, maxSeriesId,
                   retryLedger, inFlightReadNode, auditVars>>

\* Current CP leader refreshes its check-quorum leader lease through the heartbeat
\* acknowledgements of a majority q, each of which records the contact on its own clock.
\* Only elections read contacts, so they stay fixed once no election remains.
CpRefreshQuorumLease(q) ==
    /\ nodeState[cpLeader] = "Up"
    /\ cpLeader \in q
    /\ q \subseteq UpNodes
    /\ Cardinality(q) * 2 > Cardinality(Nodes)
    /\ cpLeaderLeaseExpiry < clock[cpLeader] + ElectionTimeout
    /\ cpLeaderLeaseExpiry' = clock[cpLeader] + ElectionTimeout
    /\ cpContact' = IF cpElectionsUsed < MaxCpFailovers
                     THEN [n \in Nodes |-> IF n \in q THEN clock[n] ELSE cpContact[n]]
                     ELSE cpContact
    /\ UNCHANGED <<clock, ticks, cpLeader, cpSilenceUntil, cpIssuedLeaseBound,
                   oldCpLeader, oldCpLeaseExpiry, oldCpEpoch, oldCpPrimary,
                   cpElectionsUsed, cpEpoch, cpPrimary, cpSecondary,
                   cpEpochCutSeq, cpMilestoneSeq, cpDeclaredLostSeqs,
                   migVars, faultVars, storageVars, auditVars>>

\* CP Raft leader switch (D3, H1): a majority `voters` elects newCp. Each voter reports
\* how long ago a leader of an older term last counted it in a check-quorum. Every
\* check-quorum of an older leader contains a voter, so that leader's lease ends within
\* ElectionTimeout of the newest reported contact, and every tablet lease it renewed ends
\* one TabletLeaseDuration later. An old leader that votes steps down; one outside
\* `voters` stays isolated and keeps renewing its frozen primary until its lease ends.
CpFailoverElection(newCp, voters) ==
    /\ cpElectionsUsed < MaxCpFailovers
    /\ newCp \in Nodes \ {cpLeader}
    /\ newCp \in voters
    /\ voters \subseteq UpNodes
    /\ Cardinality(voters) * 2 > Cardinality(Nodes)
    /\ LET reporters == IF EnableElectionReports THEN voters ELSE {newCp}
           newest    == SetMin({clock[v] - cpContact[v] : v \in reporters})
           win       == IF EnableCheckQuorumSilence
                        THEN ContactHorizon - newest
                        ELSE TabletLeaseDuration
           isolated  == cpLeader \notin voters
       IN
       /\ oldCpLeader'         = IF isolated THEN cpLeader ELSE "None"
       /\ oldCpLeaseExpiry'    = IF isolated THEN cpLeaderLeaseExpiry ELSE 0
       /\ oldCpEpoch'          = IF isolated THEN cpEpoch ELSE 0
       /\ oldCpPrimary'        = IF isolated THEN cpPrimary ELSE "None"
       /\ cpLeader'            = newCp
       /\ cpLeaderLeaseExpiry' = clock[newCp] + ElectionTimeout
       /\ cpSilenceUntil'      = clock[newCp] + win
       /\ cpIssuedLeaseBound'  = clock[newCp] + win
       /\ cpElectionsUsed'     = cpElectionsUsed + 1
    /\ UNCHANGED <<clock, ticks, cpContact, cpEpoch, cpPrimary, cpSecondary,
                   cpEpochCutSeq, cpMilestoneSeq, cpDeclaredLostSeqs,
                   migVars, faultVars, storageVars, auditVars>>

\* Authoritative CP leader renews current tablet primary's monotonic read lease (D3, H1)
RenewTabletLeaseFromCurrentCp ==
    /\ nodeState[cpLeader] = "Up"
    /\ clock[cpLeader] < cpLeaderLeaseExpiry
    /\ nodeState[cpPrimary] = "Up"
    /\ diskState[cpPrimary] = "Intact"
    /\ localRole[cpPrimary] = "Primary"
    /\ nodeEpoch[cpPrimary] = cpEpoch
    /\ ~(migration.phase = "CaughtUp" /\ migration.source = cpPrimary)
    /\ handoff # cpPrimary
    /\ leaseExpiry[cpPrimary] < clock[cpPrimary] + TabletLeaseDuration
    /\ leaseExpiry' = [leaseExpiry EXCEPT ![cpPrimary] = clock[cpPrimary] + TabletLeaseDuration]
    /\ cpIssuedLeaseBound' = clock[cpLeader] + TabletLeaseDuration
    /\ UNCHANGED <<clock, ticks, cpLeader, cpLeaderLeaseExpiry, cpSilenceUntil,
                   cpContact, oldCpLeader, oldCpLeaseExpiry, oldCpEpoch, oldCpPrimary,
                   cpElectionsUsed, cpEpoch, cpPrimary, cpSecondary,
                   cpEpochCutSeq, cpMilestoneSeq, cpDeclaredLostSeqs,
                   migVars, faultVars, localRole, nodeEpoch, fencedEpoch,
                   entries, reorderBuf, durableSeq, committedSeq, seriesDefs,
                   maxSeriesId, retryLedger, inFlightReadNode, auditVars>>

\* Isolated old CP leader continues responding to heartbeats from the tablet primary
\* recorded in oldCpLeader's frozen Raft state while its residual check-quorum lease holds (H1!)
RenewTabletLeaseFromIsolatedOldCp(p) ==
    /\ oldCpLeader # "None"
    /\ p = oldCpPrimary
    /\ nodeState[oldCpLeader] = "Up"
    /\ clock[oldCpLeader] < oldCpLeaseExpiry
    /\ nodeState[p] = "Up"
    /\ diskState[p] = "Intact"
    /\ localRole[p] = "Primary"
    /\ nodeEpoch[p] = oldCpEpoch
    /\ handoff # p
    /\ leaseExpiry[p] < clock[p] + TabletLeaseDuration
    /\ leaseExpiry' = [leaseExpiry EXCEPT ![p] = clock[p] + TabletLeaseDuration]
    /\ UNCHANGED <<cpVars, migVars, faultVars,
                   localRole, nodeEpoch, fencedEpoch, entries, reorderBuf,
                   durableSeq, committedSeq, seriesDefs, maxSeriesId,
                   retryLedger, inFlightReadNode, auditVars>>

-----------------------------------------------------------------------------
(* 2. Strong Reads, Secondary Read Offloading & Fail-Closed Gaps (D3, D7)  *)

\* Phase 1 of a two-phase strong read: check clock[n] < leaseExpiry[n] on entry
BeginStrongRead(n) ==
    /\ inFlightReadNode = "None"
    /\ nodeState[n] = "Up"
    /\ diskState[n] = "Intact"
    /\ localRole[n] = "Primary"
    /\ clock[n] < leaseExpiry[n]
    /\ inFlightReadNode' = n
    /\ UNCHANGED <<cpVars, migVars, faultVars,
                   localRole, nodeEpoch, fencedEpoch, leaseExpiry, entries,
                   reorderBuf, durableSeq, committedSeq, seriesDefs, maxSeriesId,
                   retryLedger, auditVars>>

\* Phase 2 of a two-phase strong read (D3, D7, H1, H2, Inv5, Inv8, Inv9):
\* Re-checks clock[n] < leaseExpiry[n] before returning HTTP 200 (when enabled).
\* If required committed slices are missing on n, fails closed ("CoverageGap").
FinishStrongRead(n, sc) ==
    /\ inFlightReadNode = n
    /\ nodeState[n] = "Up"
    /\ diskState[n] = "Intact"
    /\ inFlightReadNode' = "None"
    /\ IF EnableReadPreReturnRecheck /\ ~(localRole[n] = "Primary" /\ clock[n] < leaseExpiry[n]) THEN
           \* Pre-return lease recheck caught lease expiry across stall -> abort cleanly
           UNCHANGED <<cpVars, migVars, faultVars,
                       localRole, nodeEpoch, fencedEpoch, leaseExpiry, entries,
                       reorderBuf, durableSeq, committedSeq, seriesDefs, maxSeriesId,
                       retryLedger, auditVars>>
       ELSE
           LET view      == ReadView(n)
               viewSeqs  == {e.seq : e \in view}
               watermark == SetMax(viewSeqs \cup {committedSeq[n]})
               reqSeqs   == 1..watermark
           IN
           IF ~(reqSeqs \subseteq viewSeqs) THEN
               \* Missing slice (e.g. un-repaired gap or lost range) -> Fail-Closed CoverageGap
               UNCHANGED <<cpVars, migVars, faultVars,
                           localRole, nodeEpoch, fencedEpoch, leaseExpiry, entries,
                           reorderBuf, durableSeq, committedSeq, seriesDefs, maxSeriesId,
                           retryLedger, auditVars>>
           ELSE
               \* HTTP 200 returned: update ONLY ghost audit variables to verify Inv5 & Inv9
               LET scopedEntries == {e \in view : e.scope = sc}
                   actualMap     == ResolveScopeView(scopedEntries, seriesDefs[n], sc)
                   expectedMap   == AuditExpectedView(sc, watermark)
                   crossScopeBad == \E e \in scopedEntries : e.scope # sc
                   rywBad        == watermark < AuditMaxAckedSeq
                   lwwBad        == (watermark <= SetMax(DOMAIN authLog) /\ actualMap # expectedMap)
                   uncommitSeen  == \E e \in view : e.seq > committedSeq[n]
                   unauthSeen    == \E e \in view : ~(e.seq \in DOMAIN authLog /\ authLog[e.seq] = e)
                   monoBad       == watermark < strongReadWatermark
               IN
               /\ readViolation'       = (readViolation \/ crossScopeBad \/ rywBad \/ lwwBad \/ uncommitSeen)
               /\ readMonoViolated'    = (readMonoViolated \/ monoBad \/ unauthSeen)
               /\ strongReadWatermark' = SetMax({watermark, strongReadWatermark})
               /\ UNCHANGED <<cpVars, migVars, faultVars,
                              localRole, nodeEpoch, fencedEpoch, leaseExpiry, entries,
                              reorderBuf, durableSeq, committedSeq, seriesDefs, maxSeriesId,
                              retryLedger,
                              primaryByEpoch, ackedBySeq, authLog,
                              globalSeriesRegistry, everEvictedBatches,
                              fenceViolated, prefixViolated, seriesCorrupted, prematureSourceDrop>>

\* D7 Secondary Read Offloading (zero auditVars in protocol guards!):
\* Stateless router fetches `reqMinVis = committedSeq[cpPrimary]` from the lease-holding
\* primary; secondary answers HTTP 200 iff `committedSeq[s] >= reqMinVis` and local coverage
\* of `1..committedSeq[s]` is complete.
SecondaryStrongRead(s, sc) ==
    /\ nodeState[s] = "Up"
    /\ diskState[s] = "Intact"
    /\ localRole[s] \in {"Secondary", "Backfilling"}
    /\ nodeEpoch[s] = cpEpoch
    /\ HasValidReadLease(cpPrimary)
    /\ nodeEpoch[cpPrimary] = cpEpoch
    /\ LET reqMinVis == committedSeq[cpPrimary]
           view      == ReadView(s)
           vSeqs     == {e.seq : e \in view}
       IN
       /\ reqMinVis >= 1
       /\ committedSeq[s] >= reqMinVis
       /\ (1..committedSeq[s]) \subseteq vSeqs
       /\ LET actualMap   == ResolveScopeView(view, seriesDefs[s], sc)
              expectedMap == AuditExpectedView(sc, committedSeq[s])
              rywBad      == committedSeq[s] < AuditMaxAckedSeq
              unauthSeen  == \E e \in view : ~(e.seq \in DOMAIN authLog /\ authLog[e.seq] = e)
          IN
          /\ readViolation'       = (readViolation \/ rywBad \/ (actualMap # expectedMap))
          /\ readMonoViolated'    = (readMonoViolated \/ (committedSeq[s] < strongReadWatermark) \/ unauthSeen)
          /\ strongReadWatermark' = SetMax({committedSeq[s], strongReadWatermark})
    /\ UNCHANGED <<cpVars, migVars, faultVars, storageVars,
                   primaryByEpoch, ackedBySeq, authLog,
                   globalSeriesRegistry, everEvictedBatches,
                   fenceViolated, prefixViolated, seriesCorrupted, prematureSourceDrop>>

\* D7 / M2 Fail-Closed Query on Coverage Gap (zero auditVars!):
\* When any required slice up to the replica/CP milestone watermark is missing on n,
\* the query deterministically rejects silent truncation and returns CoverageGap.
QueryFailClosedCoverageGap(n) ==
    /\ nodeState[n] = "Up"
    /\ diskState[n] = "Intact"
    /\ localRole[n] \in {"Primary", "Secondary", "Backfilling"}
    /\ LET targetWatermark == IF committedSeq[n] >= cpMilestoneSeq
                              THEN committedSeq[n] ELSE cpMilestoneSeq
       IN \E reqSeq \in 1..targetWatermark : reqSeq \notin Coverage(n)
    /\ UNCHANGED vars

-----------------------------------------------------------------------------
(* 3. PacificA Write Path, Retry Ledger, Reorder Buffer & Fencing          *)

\* Client retry hits bounded retry_ledger on current or new primary (D6, M6, Inv6)
ClientRetryWriteHit(p, b) ==
    /\ b \in AllClientBatches
    /\ EnableRetryLedger
    /\ nodeState[p] = "Up"
    /\ diskState[p] = "Intact"
    /\ localRole[p] = "Primary"
    /\ LedgerLookup(retryLedger[p], b) # 0
    /\ LedgerLookup(retryLedger[p], b) <= committedSeq[p]
    /\ UNCHANGED vars

\* Primary allocates SeriesID, assigns monotonic tablet_seq, and persists to local WAL (D2, D6, D12).
\* DEF-2: ZERO reference to `ackedBySeq`/`everEvictedBatches`, and ZERO scan of committed entries!
\* Deduplication of already-committed batches relies EXCLUSIVELY on `retryLedger[p]`.
PrimaryPrepareWrite(p, b) ==
    /\ b \in AllClientBatches
    /\ nodeState[p] = "Up"
    /\ diskState[p] = "Intact"
    /\ localRole[p] = "Primary"
    /\ handoff # p
    /\ durableSeq[p] < MaxSeq
    \* Authoritative primary pipelines freely; isolated stale primary prepares 1 divergent tail entry
    /\ (nodeEpoch[p] < cpEpoch) => (durableSeq[p] = committedSeq[p])
    \* Committed-batch deduplication relies strictly on bounded retryLedger[p]
    /\ LedgerLookup(retryLedger[p], b) = 0
    \* Coalesce only currently in-flight uncommitted WAL tail frames (committedSeq[p], durableSeq[p]]
    /\ b \notin UncommittedBatchIds(p)
    /\ LET spec       == BatchSpec(b)
           existingId == FindSeriesId(seriesDefs[p], spec.scope, spec.label)
           allocNew   == (existingId = 0)
           sid        == IF allocNew THEN maxSeriesId[p] + 1 ELSE existingId
           newMaxSid  == IF allocNew THEN sid ELSE maxSeriesId[p]
           newDef     == [scope |-> spec.scope, label |-> spec.label]
           newDefs    == IF allocNew THEN MapPut(seriesDefs[p], sid, newDef) ELSE seriesDefs[p]
           nextSeq    == durableSeq[p] + 1
           entry      == [epoch   |-> nodeEpoch[p],
                          seq     |-> nextSeq,
                          batchId |-> b,
                          scope   |-> spec.scope,
                          sid     |-> sid,
                          ts      |-> spec.ts,
                          val     |-> spec.val]
       IN
       /\ entries'     = [entries EXCEPT ![p] = MapPut(entries[p], nextSeq, entry)]
       /\ durableSeq'  = [durableSeq EXCEPT ![p] = nextSeq]
       /\ seriesDefs'  = [seriesDefs EXCEPT ![p] = newDefs]
       /\ maxSeriesId' = [maxSeriesId EXCEPT ![p] = newMaxSid]
    /\ UNCHANGED <<cpVars, migVars, faultVars,
                   localRole, nodeEpoch, fencedEpoch, leaseExpiry, reorderBuf,
                   committedSeq, retryLedger, inFlightReadNode, auditVars>>

\* Storage Fence Rejection (D2.1, Inv1):
\* Any replication or control frame from a stale-epoch primary (nodeEpoch[oldP] < fencedEpoch[n])
\* is strictly rejected by n's WAL/manifest epoch fence.
RejectStaleEpochMessage(oldP, n) ==
    /\ oldP # n
    /\ nodeState[oldP] = "Up"
    /\ nodeState[n] = "Up"
    /\ diskState[n] = "Intact"
    /\ localRole[oldP] = "Primary"
    /\ nodeEpoch[oldP] < fencedEpoch[n]
    /\ UNCHANGED vars

\* M3 Out-of-Order Replication Buffering:
\* When primary p has prepared >= 2 entries ahead of secondary s (durableSeq[p] >= durableSeq[s] + 2),
\* frame (durableSeq[s] + 2) can arrive over the network first; s buffers it in reorderBuf[s]
\* and strictly waits for (durableSeq[s] + 1) instead of appending out of order!
SecondaryBufferOutOfOrder(p, s) ==
    /\ p = cpPrimary /\ s = cpSecondary /\ s # "None"
    /\ nodeState[p] = "Up" /\ nodeState[s] = "Up"
    /\ diskState[p] = "Intact" /\ diskState[s] = "Intact"
    /\ localRole[p] = "Primary"
    /\ localRole[s] \in {"Secondary", "Backfilling"}
    /\ nodeEpoch[p] = cpEpoch /\ nodeEpoch[s] = cpEpoch
    /\ nodeEpoch[p] >= fencedEpoch[s]
    /\ ~reorderBuf[s].present
    /\ durableSeq[p] >= durableSeq[s] + 2
    /\ (durableSeq[s] + 2) \in DOMAIN entries[p]
    /\ LET oooSeq   == durableSeq[s] + 2
           e        == entries[p][oooSeq]
           isNewSid == ~\E k \in DOMAIN entries[p] : k < e.seq /\ entries[p][k].sid = e.sid
           sendDef  == IF isNewSid \/ (EnableRepairSeriesDefs /\ localRole[s] = "Backfilling")
                       THEN MapPut(EmptyMap, e.sid, seriesDefs[p][e.sid])
                       ELSE EmptyMap
       IN
       reorderBuf' = [reorderBuf EXCEPT ![s] = [
           present |-> TRUE,
           epoch   |-> e.epoch,
           seq     |-> e.seq,
           batchId |-> e.batchId,
           scope   |-> e.scope,
           sid     |-> e.sid,
           ts      |-> e.ts,
           val     |-> e.val,
           defs    |-> sendDef
       ]]
    /\ UNCHANGED <<cpVars, migVars, faultVars,
                   localRole, nodeEpoch, fencedEpoch, leaseExpiry, entries,
                   durableSeq, committedSeq, seriesDefs, maxSeriesId,
                   retryLedger, inFlightReadNode, auditVars>>

\* Secondary persists next in-order entry (durableSeq[s] + 1) from primary p,
\* validates/installs attached SeriesDef frames (M1), and drains reorderBuf[s] if consecutive (M3).
SecondaryPersistWrite(p, s) ==
    /\ p = cpPrimary /\ s = cpSecondary /\ s # "None"
    /\ nodeState[p] = "Up" /\ nodeState[s] = "Up"
    /\ diskState[p] = "Intact" /\ diskState[s] = "Intact"
    /\ localRole[p] = "Primary"
    /\ localRole[s] \in {"Secondary", "Backfilling"}
    /\ nodeEpoch[p] = cpEpoch /\ nodeEpoch[s] = cpEpoch
    /\ nodeEpoch[p] >= fencedEpoch[s]
    /\ durableSeq[p] >= durableSeq[s] + 1
    /\ (durableSeq[s] + 1) \in DOMAIN entries[p]
    /\ LET nextSeq  == durableSeq[s] + 1
           e1       == entries[p][nextSeq]
           isNew1   == ~\E k \in DOMAIN entries[p] : k < e1.seq /\ entries[p][k].sid = e1.sid
           \* Newly allocated SeriesIDs always carry SeriesDef; pre-existing series carry
           \* SeriesDef during Backfilling iff EnableRepairSeriesDefs = TRUE (M1)!
           defs1    == IF isNew1 \/ (EnableRepairSeriesDefs /\ localRole[s] = "Backfilling")
                       THEN MapPut(EmptyMap, e1.sid, seriesDefs[p][e1.sid])
                       ELSE EmptyMap
           consistent1 == SeriesDefsConsistent(seriesDefs[s], defs1)
           mergedDefs1 == MapMerge(seriesDefs[s], defs1)
           hasDrain    == (reorderBuf[s].present /\ reorderBuf[s].seq = nextSeq + 1
                           /\ reorderBuf[s].epoch = cpEpoch)
           e2          == [epoch   |-> reorderBuf[s].epoch,
                           seq     |-> reorderBuf[s].seq,
                           batchId |-> reorderBuf[s].batchId,
                           scope   |-> reorderBuf[s].scope,
                           sid     |-> reorderBuf[s].sid,
                           ts      |-> reorderBuf[s].ts,
                           val     |-> reorderBuf[s].val]
           consistent2 == IF hasDrain
                          THEN SeriesDefsConsistent(mergedDefs1, reorderBuf[s].defs)
                          ELSE TRUE
           finalDefs   == IF hasDrain THEN MapMerge(mergedDefs1, reorderBuf[s].defs) ELSE mergedDefs1
           entries1    == MapPut(entries[s], nextSeq, e1)
           finalEnts   == IF hasDrain THEN MapPut(entries1, nextSeq + 1, e2) ELSE entries1
           finalDurSeq == IF hasDrain THEN nextSeq + 1 ELSE nextSeq
           finalMaxSid == SetMax(DOMAIN finalDefs \cup {maxSeriesId[s]})
       IN
       /\ fenceViolated'   = (fenceViolated \/ (nodeEpoch[p] < fencedEpoch[s]))
       /\ seriesCorrupted' = (seriesCorrupted \/ ~consistent1 \/ ~consistent2)
       /\ entries'         = [entries EXCEPT ![s] = finalEnts]
       /\ durableSeq'      = [durableSeq EXCEPT ![s] = finalDurSeq]
       /\ seriesDefs'      = [seriesDefs EXCEPT ![s] = finalDefs]
       /\ maxSeriesId'     = [maxSeriesId EXCEPT ![s] = finalMaxSid]
       /\ reorderBuf'      = [reorderBuf EXCEPT ![s] = IF hasDrain THEN NoBufEntry ELSE reorderBuf[s]]
    /\ UNCHANGED <<cpVars, migVars, faultVars,
                   localRole, nodeEpoch, fencedEpoch, leaseExpiry,
                   committedSeq, retryLedger, inFlightReadNode,
                   primaryByEpoch, ackedBySeq, authLog,
                   globalSeriesRegistry, everEvictedBatches,
                   strongReadWatermark, prefixViolated,
                   readViolation, prematureSourceDrop, readMonoViolated>>

\* Primary receives ReplAck for next uncommitted seq persisted on BOTH replicas in cpEpoch,
\* advances committedSeq[p], updates bounded retryLedger (D6, M6), and returns HTTP 204!
PrimaryCommitWrite ==
    LET p == cpPrimary
        s == cpSecondary
        nextCommit == committedSeq[p] + 1
    IN
    /\ s # "None"
    /\ nodeState[p] = "Up" /\ diskState[p] = "Intact"
    /\ localRole[p] = "Primary" /\ nodeEpoch[p] = cpEpoch /\ fencedEpoch[p] = cpEpoch
    /\ nextCommit <= durableSeq[p]
    /\ nextCommit <= durableSeq[s]
    /\ nextCommit \in DOMAIN entries[p]
    /\ nextCommit \in DOMAIN entries[s]
    /\ entries[p][nextCommit].epoch = cpEpoch
    /\ entries[s][nextCommit].epoch = cpEpoch
    /\ LET e         == entries[p][nextCommit]
           dualOk    == (diskState[p] = "Intact" /\ diskState[s] = "Intact"
                         /\ nextCommit \in DOMAIN entries[p] /\ nextCommit \in DOMAIN entries[s])
           ledUpd    == LedgerInsert(retryLedger[p], e.batchId, nextCommit, LedgerCap)
           ackRec    == [batchId |-> e.batchId, dualPersistedAtAck |-> dualOk]
           conflict  == (nextCommit \in DOMAIN authLog /\ authLog[nextCommit] # e)
           newReg    == MapPut(globalSeriesRegistry, e.sid, seriesDefs[p][e.sid])
       IN
       /\ committedSeq'         = [committedSeq EXCEPT ![p] = nextCommit]
       /\ retryLedger'          = [retryLedger EXCEPT ![p] = ledUpd.ledger]
       /\ everEvictedBatches'   = everEvictedBatches \cup ledUpd.evicted
       /\ ackedBySeq'           = MapPut(ackedBySeq, nextCommit, ackRec)
       /\ authLog'              = MapPut(authLog, nextCommit, e)
       /\ globalSeriesRegistry' = newReg
       /\ seriesCorrupted'      = (seriesCorrupted \/ ~SeriesDefsConsistent(globalSeriesRegistry, MapPut(EmptyMap, e.sid, seriesDefs[p][e.sid])))
       /\ prefixViolated'       = (prefixViolated \/ conflict)
    /\ UNCHANGED <<cpVars, migVars, faultVars,
                   localRole, nodeEpoch, fencedEpoch, leaseExpiry, entries,
                   reorderBuf, durableSeq, seriesDefs, maxSeriesId,
                   inFlightReadNode,
                   primaryByEpoch, strongReadWatermark,
                   fenceViolated, readViolation,
                   prematureSourceDrop, readMonoViolated>>

\* Secondary advances its local committedSeq watermark from Primary's replication stream
\* and records newly committed sub_batch_ids in its local retryLedger (D2.5, D6, H2, M6)
SecondaryAdvanceCommit ==
    LET p == cpPrimary
        s == cpSecondary
    IN
    /\ s # "None"
    /\ nodeState[p] = "Up" /\ nodeState[s] = "Up"
    /\ diskState[p] = "Intact" /\ diskState[s] = "Intact"
    /\ localRole[p] = "Primary" /\ localRole[s] \in {"Secondary", "Backfilling"}
    /\ nodeEpoch[p] = cpEpoch /\ nodeEpoch[s] = cpEpoch
    /\ committedSeq[s] < committedSeq[p]
    /\ committedSeq[p] <= durableSeq[s]
    /\ LET newCommitSeqs == {k \in DOMAIN entries[s] : k > committedSeq[s] /\ k <= committedSeq[p]}
           secLedUpd     == IF EnableRetryLedger
                            THEN LedgerInsertSeqs(retryLedger[s], entries[s], newCommitSeqs, LedgerCap)
                            ELSE [ledger |-> <<>>, evicted |-> {}]
       IN
       /\ committedSeq' = [committedSeq EXCEPT ![s] = committedSeq[p]]
       /\ retryLedger'  = [retryLedger EXCEPT ![s] = secLedUpd.ledger]
    /\ UNCHANGED <<cpVars, migVars, faultVars,
                   localRole, nodeEpoch, fencedEpoch, leaseExpiry, entries,
                   reorderBuf, durableSeq, seriesDefs, maxSeriesId,
                   inFlightReadNode, auditVars>>

\* D8 / H2 / Inv7 Independent Per-Scope Block Checkpoint & Compaction:
\* Local per-scope L0->L1 compaction merges committed parts of scope `sc` independently
\* per node while preserving logical `Coverage(n)` and cross-scope `SeriesID` isolation.
CompactLocalBlocks(n, sc) ==
    /\ nodeState[n] = "Up"
    /\ diskState[n] = "Intact"
    /\ localRole[n] \in {"Primary", "Secondary", "Backfilling"}
    /\ \E s \in DOMAIN entries[n] : s <= committedSeq[n] /\ entries[n][s].scope = sc
    /\ LET scopeSeqs    == {s \in DOMAIN entries[n] : s <= committedSeq[n] /\ entries[n][s].scope = sc}
           otherSeqs    == DOMAIN entries[n] \ scopeSeqs
           raw == {entries[n][s] : s \in scopeSeqs}
           after == ResolveScopeView(CompactScopeEntries(raw), seriesDefs[n], sc)
           scopeCorrupt ==
               \/ (scopeSeqs \cup otherSeqs) # Coverage(n)
               \/ after # AuditBatchView(raw, sc)
               \/ \E s \in scopeSeqs :
                      ~(entries[n][s].sid \in DOMAIN seriesDefs[n]
                        /\ seriesDefs[n][entries[n][s].sid].scope = sc)
       IN
       /\ readViolation' = (readViolation \/ scopeCorrupt)
    /\ UNCHANGED <<cpVars, migVars, faultVars, storageVars,
                   primaryByEpoch, ackedBySeq, authLog,
                   globalSeriesRegistry, everEvictedBatches,
                   strongReadWatermark, fenceViolated,
                   prefixViolated, seriesCorrupted,
                   prematureSourceDrop, readMonoViolated>>

-----------------------------------------------------------------------------
(* 4. Node Crash, Recovery, Permanent Disk Loss & Failover / Repair        *)

\* M2 Transient Node Outage (NodeDown): disk remains Intact!
NodeCrash(n) ==
    /\ nodeFailsUsed < MaxNodeFails
    /\ nodeState[n] = "Up"
    /\ nodeState'        = [nodeState EXCEPT ![n] = "Down"]
    /\ inFlightReadNode' = IF inFlightReadNode = n THEN "None" ELSE inFlightReadNode
    /\ reorderBuf'       = [reorderBuf EXCEPT ![n] = NoBufEntry]
    /\ nodeFailsUsed'    = nodeFailsUsed + 1
    /\ UNCHANGED <<cpVars, migVars, diskState, diskLossesUsed,
                   localRole, nodeEpoch, fencedEpoch, leaseExpiry, entries,
                   durableSeq, committedSeq, seriesDefs, maxSeriesId,
                   retryLedger, auditVars>>

\* Node recovers from transient crash with Intact persistent disk (lease reset on reboot)
NodeRecover(n) ==
    /\ nodeState[n] = "Down"
    /\ diskState[n] = "Intact"
    /\ nodeState'   = [nodeState EXCEPT ![n] = "Up"]
    /\ leaseExpiry' = [leaseExpiry EXCEPT ![n] = clock[n]]
    /\ UNCHANGED <<cpVars, migVars, diskState, nodeFailsUsed, diskLossesUsed,
                   localRole, nodeEpoch, fencedEpoch, entries, reorderBuf,
                   durableSeq, committedSeq, seriesDefs, maxSeriesId,
                   retryLedger, inFlightReadNode, auditVars>>

\* M2 Permanent Disk Destruction (DiskLost): wipes all persistent tablet files on n
PermanentDiskLose(n) ==
    /\ diskLossesUsed < MaxDiskLosses
    /\ diskState[n] = "Intact"
    /\ diskState'        = [diskState EXCEPT ![n] = "Lost"]
    /\ nodeState'        = [nodeState EXCEPT ![n] = "Down"]
    /\ localRole'        = [localRole EXCEPT ![n] = "Idle"]
    /\ entries'          = [entries EXCEPT ![n] = EmptyMap]
    /\ reorderBuf'       = [reorderBuf EXCEPT ![n] = NoBufEntry]
    /\ durableSeq'       = [durableSeq EXCEPT ![n] = 0]
    /\ committedSeq'     = [committedSeq EXCEPT ![n] = 0]
    /\ seriesDefs'       = [seriesDefs EXCEPT ![n] = EmptyMap]
    /\ maxSeriesId'      = [maxSeriesId EXCEPT ![n] = 0]
    /\ retryLedger'      = [retryLedger EXCEPT ![n] = <<>>]
    /\ leaseExpiry'      = [leaseExpiry EXCEPT ![n] = clock[n]]
    /\ inFlightReadNode' = IF inFlightReadNode = n THEN "None" ELSE inFlightReadNode
    /\ diskLossesUsed'   = diskLossesUsed + 1
    /\ UNCHANGED <<cpVars, migVars, nodeFailsUsed, nodeEpoch, fencedEpoch, auditVars>>

\* M2 Operator-Confirmed Permanent Range Loss Declaration (zero auditVars!):
\* Only when >1 permanent disk losses destroy all copies of an un-repaired historical slice
\* does CP Raft record the exact missing sequence range in cpDeclaredLostSeqs.
ConfirmPermanentRangeLoss ==
    /\ diskLossesUsed > 1
    /\ LET intactCovered == UNION {Coverage(x) : x \in IntactNodes}
           lostNow       == (1..ActiveCommittedTarget) \ (intactCovered \cup cpDeclaredLostSeqs)
       IN
       /\ lostNow # {}
       /\ cpDeclaredLostSeqs' = cpDeclaredLostSeqs \cup lostNow
    /\ UNCHANGED <<clock, ticks, cpLeader, cpLeaderLeaseExpiry, cpSilenceUntil,
                   cpIssuedLeaseBound, cpContact, oldCpLeader, oldCpLeaseExpiry,
                   oldCpEpoch, oldCpPrimary, cpElectionsUsed,
                   cpEpoch, cpPrimary, cpSecondary, cpEpochCutSeq, cpMilestoneSeq,
                   migVars, faultVars, storageVars, auditVars>>

\* The returning disk is contacted and fenced. Only closed, clamped lineage
\* is a donation grant; an empty disk or a private divergent tail is not.
RetainedGrant(n) ==
    LET clamp == DonorClamp(n)
    IN {h \in Coverage(n) :
           /\ h <= clamp.seq /\ h <= durableSeq[n]
           /\ h \in RequiredCommittedSeqs(CpHistoryCut)
           /\ entries[n][h].epoch \in DOMAIN cpEpochCutSeq
           /\ entries[n][h].epoch <= clamp.epoch
           /\ EntryMatchesLineage(entries[n][h], h)
           /\ entries[n][h].sid \in DOMAIN seriesDefs[n]
           /\ seriesDefs[n][entries[n][h].sid].scope = entries[n][h].scope}

\* The installation and role change share a single model transition.
\* Only the positively qualified returning disk receives this snapshot.
PromotionSnapshot(source, cut) == MapRestrict(entries[source], 1..cut)

\* The promotion transition shared by unplanned failover and planned departure: the
\* secondary becomes primary at a new epoch, rolls its durable tail forward and pairs
\* with `newS`, which reinstalls a qualified retained snapshot or joins as Backfilling.
\* Notice: CP leader NEVER inspects leaseExpiry[cpPrimary] or any auditVars!
PromoteCore(newS) ==
    LET s    == cpSecondary
        newE == cpEpoch + 1
    IN
    /\ cpEpoch < MaxEpoch
    /\ migration.phase = "None"
    /\ nodeState[cpLeader] = "Up" /\ clock[cpLeader] < cpLeaderLeaseExpiry
    /\ clock[cpLeader] >= cpSilenceUntil
    /\ nodeState[s] = "Up" /\ diskState[s] = "Intact"
    /\ nodeEpoch[s] = cpEpoch
    /\ LET rollCommit == durableSeq[s]
           rollSeqs   == {k \in DOMAIN entries[s] : k > committedSeq[s] /\ k <= rollCommit}
           \* Carry rolled-forward batchIds into bounded retryLedger when EnableRetryLedger = TRUE
           ledAfter   == IF EnableRetryLedger
                         THEN LedgerInsertSeqs(retryLedger[s], entries[s], rollSeqs, LedgerCap)
                         ELSE [ledger |-> <<>>, evicted |-> {}]
           newMilestone == IF rollCommit > cpMilestoneSeq THEN rollCommit ELSE cpMilestoneSeq
           newMaxSid  == SetMax(DOMAIN seriesDefs[s] \cup {maxSeriesId[s]})
           install == IF newS = "None" THEN FALSE
                      ELSE localRole[newS] = "RetainedSource" /\ RetainedGrant(newS) # {}
           snap == IF install THEN PromotionSnapshot(s, rollCommit) ELSE EmptyMap
           \* --- Ghost audit updates only ---
           newAuth    == [k \in (DOMAIN authLog \cup rollSeqs) |->
                            IF k \in rollSeqs THEN entries[s][k] ELSE authLog[k]]
           rollDefs   == [sid \in {entries[s][k].sid : k \in rollSeqs} |-> seriesDefs[s][sid]]
           regOk      == SeriesDefsConsistent(globalSeriesRegistry, rollDefs)
           newReg     == MapMerge(globalSeriesRegistry, rollDefs)
           conflict   == \E k \in (DOMAIN authLog \cap rollSeqs) : authLog[k] # entries[s][k]
           missedAck  == (diskLossesUsed <= 1 /\ \E k \in DOMAIN ackedBySeq : k > rollCommit)
       IN
       /\ cpEpoch'            = newE
       /\ cpPrimary'          = s
       /\ cpSecondary'        = newS
       /\ cpIssuedLeaseBound' = clock[cpLeader] + TabletLeaseDuration
       /\ cpEpochCutSeq'      = MapPut(cpEpochCutSeq, cpEpoch, rollCommit)
       /\ cpMilestoneSeq'     = newMilestone
       /\ localRole'          = [n \in Nodes |->
                                   IF n = s THEN "Primary"
                                   ELSE IF n = newS THEN (IF install THEN "Secondary" ELSE "Backfilling")
                                   ELSE localRole[n]]
       /\ nodeEpoch'          = [n \in Nodes |->
                                   IF n \in {s, newS} THEN newE ELSE nodeEpoch[n]]
       /\ fencedEpoch'        = [n \in Nodes |->
                                   IF n \in {s, newS} THEN newE ELSE fencedEpoch[n]]
       /\ leaseExpiry'        = [leaseExpiry EXCEPT ![s] = clock[s] + TabletLeaseDuration]
       /\ entries'            = IF newS = "None" THEN entries
                                ELSE [entries EXCEPT ![newS] = snap]
       /\ reorderBuf'         = [n \in Nodes |->
                                   IF n \in {s, newS} THEN NoBufEntry ELSE reorderBuf[n]]
       /\ durableSeq'         = IF newS = "None" THEN durableSeq
                                ELSE [durableSeq EXCEPT ![newS] = rollCommit]
       /\ committedSeq'       = [n \in Nodes |->
                                   IF n \in {s, newS} THEN rollCommit ELSE committedSeq[n]]
       /\ seriesDefs'         = IF newS = "None" THEN seriesDefs
                                ELSE [seriesDefs EXCEPT ![newS] = IF install THEN seriesDefs[s] ELSE EmptyMap]
       /\ maxSeriesId'        = [n \in Nodes |->
                                   IF n \in {s, newS} THEN newMaxSid
                                   ELSE maxSeriesId[n]]
       /\ retryLedger'        = [n \in Nodes |->
                                   IF n \in {s, newS} THEN ledAfter.ledger ELSE retryLedger[n]]
       /\ primaryByEpoch'     = MapPut(primaryByEpoch, newE, s)
       /\ authLog'            = newAuth
       /\ globalSeriesRegistry' = newReg
       /\ everEvictedBatches' = everEvictedBatches \cup ledAfter.evicted
       /\ seriesCorrupted'    = (seriesCorrupted \/ ~regOk)
       /\ prefixViolated'     = (prefixViolated \/ conflict \/ missedAck)
    /\ UNCHANGED <<clock, ticks, cpLeader, cpLeaderLeaseExpiry, cpSilenceUntil,
                   cpContact, oldCpLeader, oldCpLeaseExpiry, oldCpEpoch, oldCpPrimary,
                   cpElectionsUsed, cpDeclaredLostSeqs,
                   migration, migrationsUsed, faultVars, inFlightReadNode,
                   ackedBySeq, strongReadWatermark, fenceViolated,
                   readViolation, prematureSourceDrop, readMonoViolated>>

\* Unplanned Failover Option A: Surviving Secondary promotes to Primary & Rolls Forward (D2.3, D2.4, D3, H1, M2)
PromoteSecondaryWith(newS) ==
    /\ handoff = "None"
    /\ clock[cpLeader] >= cpIssuedLeaseBound
    /\ (IF localRole[cpSecondary] = "Secondary"
        THEN (nodeState[cpPrimary] = "Down" \/ oldCpLeader # "None")
        ELSE (localRole[cpSecondary] = "Backfilling" /\ nodeState[cpPrimary] = "Down"))
    /\ PromoteCore(newS)
    /\ UNCHANGED <<handoff, plannedUsed>>

TabletFailoverPromoteSecondary ==
    /\ cpSecondary # "None"
    /\ LET idleCands == {x \in Nodes \ {cpPrimary, cpSecondary} :
                            nodeState[x] = "Up" /\ diskState[x] = "Intact" /\ localRole[x] = "Idle"}
           newS == IF idleCands = {} THEN "None" ELSE CHOOSE x \in idleCands : TRUE
       IN PromoteSecondaryWith(newS)

\* A new primary rolls its own durable tail forward. Verify each required
\* sequence through that cut, including the CP checkpoint and closed epochs.
CompleteForRetainedReuse(n) ==
    /\ durableSeq[n] >= CpHistoryCut
    /\ durableSeq[n] >= committedSeq[n]
    /\ \A h \in RequiredCommittedSeqs(durableSeq[n]) :
           /\ h \in Coverage(n)
           /\ EntryMatchesLineage(entries[n][h], h)
           /\ entries[n][h].sid \in DOMAIN seriesDefs[n]
           /\ seriesDefs[n][entries[n][h].sid].scope = entries[n][h].scope

TabletFailoverReuseRetained(n) ==
    /\ n \notin {cpPrimary, cpSecondary}
    /\ localRole[n] = "RetainedSource"
    /\ nodeState[n] = "Up" /\ diskState[n] = "Intact"
    /\ cpSecondary # "None"
    /\ nodeState[cpSecondary] = "Up" /\ diskState[cpSecondary] = "Intact"
    /\ CompleteForRetainedReuse(cpSecondary)
    /\ PromoteSecondaryWith(n)

\* The healthy primary pairs with an Idle node as an interim Backfilling secondary at a
\* new epoch (D2.4). The interim replica holds no history and accepts new writes at once,
\* inheriting the primary's SeriesID allocator and retry ledger (ENROLL).
ReplaceSecondaryWith(newS) ==
    LET p    == cpPrimary
        oldS == cpSecondary
        newE == cpEpoch + 1
    IN
    /\ cpEpoch < MaxEpoch
    /\ migration.phase = "None"
    /\ handoff = "None"
    /\ nodeState[cpLeader] = "Up" /\ clock[cpLeader] < cpLeaderLeaseExpiry
    /\ clock[cpLeader] >= cpSilenceUntil
    /\ nodeState[p] = "Up" /\ diskState[p] = "Intact"
    /\ localRole[p] = "Primary" /\ nodeEpoch[p] = cpEpoch
    /\ newS \in Nodes \ {p}
    /\ newS # oldS
    /\ nodeState[newS] = "Up" /\ diskState[newS] = "Intact" /\ localRole[newS] = "Idle"
    /\ LET uncommSeqs   == {k \in DOMAIN entries[p] : k > committedSeq[p]}
           pUpdated     == [k \in DOMAIN entries[p] |->
                              IF k \in uncommSeqs
                              THEN [entries[p][k] EXCEPT !.epoch = newE]
                              ELSE entries[p][k]]
           newMilestone == IF committedSeq[p] > cpMilestoneSeq THEN committedSeq[p] ELSE cpMilestoneSeq
           syncedLedger == IF EnableRetryLedger THEN retryLedger[p] ELSE <<>>
       IN
       /\ cpEpoch'            = newE
       /\ cpSecondary'        = newS
       /\ cpIssuedLeaseBound' = clock[cpLeader] + TabletLeaseDuration
       /\ cpEpochCutSeq'      = MapPut(cpEpochCutSeq, cpEpoch, committedSeq[p])
       /\ cpMilestoneSeq'     = newMilestone
       /\ localRole'          = [localRole EXCEPT ![newS] = "Backfilling"]
       /\ nodeEpoch'          = [nodeEpoch EXCEPT ![p] = newE, ![newS] = newE]
       /\ fencedEpoch'        = [fencedEpoch EXCEPT ![p] = newE, ![newS] = newE]
       /\ leaseExpiry'        = [leaseExpiry EXCEPT ![p] = clock[p] + TabletLeaseDuration]
       /\ entries'            = [entries EXCEPT ![p] = pUpdated, ![newS] = EmptyMap]
       /\ reorderBuf'         = [reorderBuf EXCEPT ![newS] = NoBufEntry]
       /\ durableSeq'         = [durableSeq EXCEPT ![newS] = committedSeq[p]]
       /\ committedSeq'       = [committedSeq EXCEPT ![newS] = committedSeq[p]]
       /\ seriesDefs'         = [seriesDefs EXCEPT ![newS] = EmptyMap]
       /\ maxSeriesId'        = [maxSeriesId EXCEPT ![newS] = maxSeriesId[p]]
       /\ retryLedger'        = [retryLedger EXCEPT ![newS] = syncedLedger]
       /\ primaryByEpoch'     = MapPut(primaryByEpoch, newE, p)
    /\ UNCHANGED <<clock, ticks, cpLeader, cpLeaderLeaseExpiry, cpSilenceUntil,
                   cpContact, oldCpLeader, oldCpLeaseExpiry, oldCpEpoch, oldCpPrimary,
                   cpElectionsUsed, cpPrimary, cpDeclaredLostSeqs,
                   migration, migrationsUsed, handoff, faultVars, inFlightReadNode,
                   ackedBySeq, authLog, globalSeriesRegistry, everEvictedBatches,
                   strongReadWatermark, fenceViolated, prefixViolated,
                   seriesCorrupted, readViolation, prematureSourceDrop, readMonoViolated>>

\* Unplanned Failover Option B: the secondary failed (D2.4)
TabletReplaceFailedSecondary(newS) ==
    /\ (IF cpSecondary = "None" THEN TRUE ELSE nodeState[cpSecondary] = "Down")
    /\ ReplaceSecondaryWith(newS)
    /\ UNCHANGED plannedUsed

\* Planned shutdown of the secondary's node: the interim replica takes over
\* before the process exits. The old secondary holds no lease; the epoch fence
\* rejects its stale frames and it is reconciled as a stale replica.
PlannedReplaceSecondary(newS) ==
    /\ plannedUsed < MaxPlannedSwitches
    /\ cpSecondary # "None"
    /\ nodeState[cpSecondary] = "Up"
    /\ ReplaceSecondaryWith(newS)
    /\ plannedUsed' = plannedUsed + 1

\* DEF-1 / D2.4 / D8 / M1 / M2 / Contract §9.2 Background Historical Slice Backfill:
\* Copies a missing committed slice `hSeq` (and its SeriesDef) from an Up intact donor
\* (cpPrimary, RetainedSource, PendingGC, or clamped pre-divergence prefix of Divergent)
\* using STRICTLY persisted `(epoch, seq)` + CP Raft `cpEpochCutSeq` (`EntryMatchesLineage`
\* and `DonorClampSeq`) — ZERO reference to `authLog`!
BackfillHistoricalSlice(donor, target, hSeq) ==
    /\ donor # target
    /\ nodeState[donor] = "Up" /\ diskState[donor] = "Intact"
    /\ nodeState[target] = "Up" /\ diskState[target] = "Intact"
    /\ donor \in {cpPrimary} \cup {x \in Nodes : localRole[x] \in {"RetainedSource", "PendingGC", "Divergent"}}
    /\ target \in {cpPrimary, cpSecondary}
    /\ localRole[target] \in {"Backfilling", "Primary"}
    /\ LET targetGoal == SetMax({committedSeq[target], committedSeq[donor], CpHistoryCut})
       IN
       /\ hSeq \in RequiredCommittedSeqs(targetGoal)
       /\ hSeq \notin Coverage(target)
       /\ hSeq \in Coverage(donor)
       /\ EntryMatchesLineage(entries[donor][hSeq], hSeq)
       /\ IF donor = cpPrimary THEN
              hSeq <= committedSeq[donor]
          ELSE
              LET clamp == DonorClamp(donor)
              IN /\ hSeq <= clamp.seq
                 /\ entries[donor][hSeq].epoch \in DOMAIN cpEpochCutSeq
                 /\ entries[donor][hSeq].epoch <= clamp.epoch
                 /\ hSeq <= cpEpochCutSeq[entries[donor][hSeq].epoch]
       /\ LET e          == entries[donor][hSeq]
              defMap     == MapPut(EmptyMap, e.sid, seriesDefs[donor][e.sid])
              consistent == SeriesDefsConsistent(seriesDefs[target], defMap)
              newDefs    == MapMerge(seriesDefs[target], defMap)
              newEnts    == MapPut(entries[target], hSeq, e)
              newComm    == IF hSeq > committedSeq[target] THEN hSeq ELSE committedSeq[target]
              newDur     == IF hSeq > durableSeq[target] THEN hSeq ELSE durableSeq[target]
              allCovered == (RequiredCommittedSeqs(newComm) \subseteq DOMAIN newEnts)
              upgraded   == IF localRole[target] = "Backfilling" /\ allCovered
                            THEN "Secondary"
                            ELSE localRole[target]
              newMile    == IF allCovered /\ newComm > cpMilestoneSeq
                            THEN newComm ELSE cpMilestoneSeq
              \* Ghost audit check: verify clamped lineage donation never injects divergent data
              badDonate  == (hSeq \in DOMAIN authLog /\ authLog[hSeq] # e)
          IN
          /\ cpMilestoneSeq'  = newMile
          /\ entries'         = [entries EXCEPT ![target] = newEnts]
          /\ durableSeq'      = [durableSeq EXCEPT ![target] = newDur]
          /\ committedSeq'    = [committedSeq EXCEPT ![target] = newComm]
          /\ seriesDefs'      = [seriesDefs EXCEPT ![target] = newDefs]
          /\ maxSeriesId'     = [maxSeriesId EXCEPT ![target] = SetMax(DOMAIN newDefs \cup {maxSeriesId[target]})]
          /\ localRole'       = [localRole EXCEPT ![target] = upgraded]
          /\ seriesCorrupted' = (seriesCorrupted \/ ~consistent)
          /\ prefixViolated'  = (prefixViolated \/ badDonate)
    /\ UNCHANGED <<clock, ticks, cpLeader, cpLeaderLeaseExpiry, cpSilenceUntil,
                   cpIssuedLeaseBound, cpContact, oldCpLeader, oldCpLeaseExpiry,
                   oldCpEpoch, oldCpPrimary, cpElectionsUsed,
                   cpEpoch, cpPrimary, cpSecondary, cpEpochCutSeq, cpDeclaredLostSeqs,
                   migVars, faultVars,
                   nodeEpoch, fencedEpoch, leaseExpiry, reorderBuf,
                   retryLedger, inFlightReadNode,
                   primaryByEpoch, ackedBySeq, authLog,
                   globalSeriesRegistry, everEvictedBatches,
                   strongReadWatermark, fenceViolated,
                   readViolation, prematureSourceDrop, readMonoViolated>>

\* H2 / M2 / Contract §9.2 Reconcile Stale Replica on Reconnect / Recovery (zero auditVars!):
\*   1. If n holds a divergent tail relative to CP Raft `cpEpochCutSeq` (`HasDivergentTail(n)`),
\*      fence n and mark `localRole[n] := "Divergent"` (clamped prefix donor until dual coverage,
\*      then whole-replica Learner rebuild — NEVER in-place WAL tail truncation!).
\*   2. Else if `~ClusterDualCovered`, retain n as `"RetainedSource"` (read-only donor).
\*      Disabling `EnableRetainedDonorBarrier` reclaims the donor at once (mutation).
\*   3. Once `ClusterDualCovered` holds, retire n cleanly to `"Idle"` (or rejoin if `cpSecondary = "None"`).
ReconcileStaleReplica(n) ==
    LET singlePrimaryReady ==
            /\ cpSecondary = "None"
            /\ nodeState[cpPrimary] = "Up"
            /\ diskState[cpPrimary] = "Intact"
            /\ RequiredCommittedSeqs(SetMax({CpHistoryCut, committedSeq[cpPrimary]})) \subseteq Coverage(cpPrimary)
    IN
    /\ n \notin {cpPrimary, cpSecondary}
    /\ nodeState[n] = "Up" /\ diskState[n] = "Intact"
    /\ (IF localRole[n] \in {"Primary", "Secondary", "Backfilling"}
        THEN nodeEpoch[n] < cpEpoch
        ELSE IF localRole[n] = "RetainedSource"
        THEN (ClusterDualCovered \/ singlePrimaryReady \/ ~EnableRetainedDonorBarrier)
        ELSE FALSE)
    /\ IF HasDivergentTail(n) THEN
           /\ localRole'   = [localRole EXCEPT ![n] = "Divergent"]
           /\ nodeEpoch'   = [nodeEpoch EXCEPT ![n] = cpEpoch]
           /\ fencedEpoch' = [fencedEpoch EXCEPT ![n] = cpEpoch]
           /\ leaseExpiry' = [leaseExpiry EXCEPT ![n] = clock[n]]
           /\ UNCHANGED <<cpSecondary, entries, reorderBuf, durableSeq, committedSeq,
                          seriesDefs, maxSeriesId, retryLedger>>
       ELSE IF EnableRetainedDonorBarrier /\ ~ClusterDualCovered /\ ~singlePrimaryReady THEN
           /\ localRole'   = [localRole EXCEPT ![n] = "RetainedSource"]
           /\ nodeEpoch'   = [nodeEpoch EXCEPT ![n] = cpEpoch]
           /\ fencedEpoch' = [fencedEpoch EXCEPT ![n] = cpEpoch]
           /\ leaseExpiry' = [leaseExpiry EXCEPT ![n] = clock[n]]
           /\ UNCHANGED <<cpSecondary, entries, reorderBuf, durableSeq, committedSeq,
                          seriesDefs, maxSeriesId, retryLedger>>
       ELSE IF singlePrimaryReady THEN
           LET p   == cpPrimary
               cut == committedSeq[p]
               syncedLedger == IF EnableRetryLedger THEN retryLedger[p] ELSE <<>>
           IN
           /\ localRole'    = [localRole EXCEPT ![n] = "Secondary"]
           /\ cpSecondary'  = n
           /\ nodeEpoch'    = [nodeEpoch EXCEPT ![n] = cpEpoch]
           /\ fencedEpoch'  = [fencedEpoch EXCEPT ![n] = cpEpoch]
           /\ leaseExpiry'  = [leaseExpiry EXCEPT ![n] = clock[n]]
           /\ entries'      = [entries EXCEPT ![n] = MapRestrict(entries[p], 1..cut)]
           /\ reorderBuf'   = [reorderBuf EXCEPT ![n] = NoBufEntry]
           /\ durableSeq'   = [durableSeq EXCEPT ![n] = cut]
           /\ committedSeq' = [committedSeq EXCEPT ![n] = cut]
           /\ seriesDefs'   = [seriesDefs EXCEPT ![n] = seriesDefs[p]]
           /\ maxSeriesId'  = [maxSeriesId EXCEPT ![n] = maxSeriesId[p]]
           /\ retryLedger'  = [retryLedger EXCEPT ![n] = syncedLedger]
       ELSE
           /\ localRole'    = [localRole EXCEPT ![n] = "Idle"]
           /\ cpSecondary'  = cpSecondary
           /\ nodeEpoch'    = [nodeEpoch EXCEPT ![n] = cpEpoch]
           /\ fencedEpoch'  = [fencedEpoch EXCEPT ![n] = cpEpoch]
           /\ leaseExpiry'  = [leaseExpiry EXCEPT ![n] = clock[n]]
           /\ entries'      = [entries EXCEPT ![n] = EmptyMap]
           /\ reorderBuf'   = [reorderBuf EXCEPT ![n] = NoBufEntry]
           /\ durableSeq'   = [durableSeq EXCEPT ![n] = 0]
           /\ committedSeq' = [committedSeq EXCEPT ![n] = 0]
           /\ seriesDefs'   = [seriesDefs EXCEPT ![n] = EmptyMap]
           /\ maxSeriesId'  = [maxSeriesId EXCEPT ![n] = 0]
           /\ retryLedger'  = [retryLedger EXCEPT ![n] = <<>>]
    /\ UNCHANGED <<clock, ticks, cpLeader, cpLeaderLeaseExpiry, cpSilenceUntil,
                   cpIssuedLeaseBound, cpContact, oldCpLeader, oldCpLeaseExpiry,
                   oldCpEpoch, oldCpPrimary, cpElectionsUsed,
                   cpEpoch, cpPrimary, cpEpochCutSeq, cpMilestoneSeq, cpDeclaredLostSeqs,
                   migVars, faultVars, inFlightReadNode, auditVars>>

\* D2.3 / H2 / Contract §9.2 Divergent Old Primary Whole-Replica Learner Rebuild (zero auditVars!):
\* Once active replicas cover `RequiredCommittedSeqs(ActiveCommittedTarget)`, discards the
\* entire divergent local replica and rebuilds from `cpPrimary`'s snapshot + WAL tail.
RebuildDivergentAsLearner(n) ==
    LET p == cpPrimary
    IN
    /\ localRole[n] = "Divergent"
    /\ nodeState[n] = "Up" /\ diskState[n] = "Intact"
    /\ nodeState[p] = "Up" /\ diskState[p] = "Intact"
    /\ localRole[p] = "Primary" /\ nodeEpoch[p] = cpEpoch
    /\ RequiredCommittedSeqs(SetMax({CpHistoryCut, committedSeq[p]})) \subseteq Coverage(p)
    /\ (cpSecondary = "None" \/ ClusterDualCovered)
    /\ LET cut == committedSeq[p]
           snapEnts     == MapRestrict(entries[p], 1..cut)
           rejoinAsSec  == (cpSecondary = "None")
           syncedLedger == IF rejoinAsSec /\ EnableRetryLedger THEN retryLedger[p] ELSE <<>>
       IN
       /\ localRole'    = [localRole EXCEPT ![n] = IF rejoinAsSec THEN "Secondary" ELSE "Idle"]
       /\ cpSecondary'  = IF rejoinAsSec THEN n ELSE cpSecondary
       /\ nodeEpoch'    = [nodeEpoch EXCEPT ![n] = cpEpoch]
       /\ fencedEpoch'  = [fencedEpoch EXCEPT ![n] = cpEpoch]
       /\ entries'      = [entries EXCEPT ![n] = IF rejoinAsSec THEN snapEnts ELSE EmptyMap]
       /\ reorderBuf'   = [reorderBuf EXCEPT ![n] = NoBufEntry]
       /\ durableSeq'   = [durableSeq EXCEPT ![n] = IF rejoinAsSec THEN cut ELSE 0]
       /\ committedSeq' = [committedSeq EXCEPT ![n] = IF rejoinAsSec THEN cut ELSE 0]
       /\ seriesDefs'   = [seriesDefs EXCEPT ![n] = IF rejoinAsSec THEN seriesDefs[p] ELSE EmptyMap]
       /\ maxSeriesId'  = [maxSeriesId EXCEPT ![n] = IF rejoinAsSec THEN maxSeriesId[p] ELSE 0]
       /\ retryLedger'  = [retryLedger EXCEPT ![n] = syncedLedger]
    /\ UNCHANGED <<clock, ticks, cpLeader, cpLeaderLeaseExpiry, cpSilenceUntil,
                   cpIssuedLeaseBound, cpContact, oldCpLeader, oldCpLeaseExpiry,
                   oldCpEpoch, oldCpPrimary, cpElectionsUsed,
                   cpEpoch, cpPrimary, cpEpochCutSeq, cpMilestoneSeq, cpDeclaredLostSeqs,
                   migVars, faultVars, leaseExpiry, inFlightReadNode, auditVars>>

-----------------------------------------------------------------------------
(* 4b. Interim Replicas: Donor Return & Planned Handoff (P0 availability)  *)

\* A returning donor keeps its clamped committed prefix and drops everything
\* above it, which was never acknowledged, then copies the committed range
\* above the prefix from the primary as sequence-range logical slices. It
\* adopts the primary's SeriesDefs, allocator and retry ledger, and stays a
\* read-only RetainedSource until a planned switch returns it.
CatchUpRetainedTail(n) ==
    LET p     == cpPrimary
        clamp == DonorClamp(n)
        cut   == committedSeq[p]
        kept  == MapRestrict(entries[n], 1..clamp.seq)
        tail  == MapRestrict(entries[p], (clamp.seq + 1)..cut)
        syncedLedger == IF EnableRetryLedger THEN retryLedger[p] ELSE <<>>
    IN
    /\ plannedUsed < MaxPlannedSwitches
    /\ cpSecondary # "None"
    /\ localRole[cpSecondary] = "Backfilling"
    /\ n \notin {p, cpSecondary}
    /\ nodeState[n] = "Up" /\ diskState[n] = "Intact"
    /\ localRole[n] \in {"RetainedSource", "Divergent"}
    /\ nodeState[p] = "Up" /\ diskState[p] = "Intact"
    /\ localRole[p] = "Primary" /\ nodeEpoch[p] = cpEpoch
    /\ RequiredCommittedSeqs(cut) \subseteq Coverage(p)
    /\ clamp.seq <= cut
    /\ (localRole[n] = "Divergent" \/ HasDivergentTail(n) \/ durableSeq[n] < cut)
    /\ entries'      = [entries EXCEPT ![n] = MapMerge(kept, tail)]
    /\ durableSeq'   = [durableSeq EXCEPT ![n] = cut]
    /\ committedSeq' = [committedSeq EXCEPT ![n] = cut]
    /\ seriesDefs'   = [seriesDefs EXCEPT ![n] = seriesDefs[p]]
    /\ maxSeriesId'  = [maxSeriesId EXCEPT ![n] = maxSeriesId[p]]
    /\ retryLedger'  = [retryLedger EXCEPT ![n] = syncedLedger]
    /\ reorderBuf'   = [reorderBuf EXCEPT ![n] = NoBufEntry]
    /\ localRole'    = [localRole EXCEPT ![n] = "RetainedSource"]
    /\ UNCHANGED <<cpVars, migVars, faultVars, nodeEpoch, fencedEpoch, leaseExpiry,
                   inFlightReadNode, auditVars>>

\* Planned switch at a new epoch: a clean donor replaces the interim replica as
\* the secondary. The primary keeps its role and re-tags its uncommitted tail, as
\* when replacing a failed secondary. A donor that already covers the committed
\* history serves as a full Secondary; otherwise it joins as Backfilling and
\* copies the remaining gap. Disabling `EnableReturnCatchUpCheck` marks it a full
\* Secondary regardless (mutation). The interim replica is fenced and
\* reconciled like any stale replica: it stays a donor until the new pair is
\* dual covered, then it is reclaimed.
ReturnRetainedSecondary(n) ==
    LET p          == cpPrimary
        i          == cpSecondary
        newE       == cpEpoch + 1
        cut        == committedSeq[p]
        caughtUp   == RequiredCommittedSeqs(cut) \subseteq Coverage(n)
        uncommSeqs == {k \in DOMAIN entries[p] : k > cut}
        pUpdated   == [k \in DOMAIN entries[p] |->
                          IF k \in uncommSeqs
                          THEN [entries[p][k] EXCEPT !.epoch = newE]
                          ELSE entries[p][k]]
        syncedLedger == IF EnableRetryLedger THEN retryLedger[p] ELSE <<>>
        newMilestone == IF cut > cpMilestoneSeq THEN cut ELSE cpMilestoneSeq
    IN
    /\ plannedUsed < MaxPlannedSwitches
    /\ cpEpoch < MaxEpoch
    /\ migration.phase = "None"
    /\ handoff = "None"
    /\ nodeState[cpLeader] = "Up" /\ clock[cpLeader] < cpLeaderLeaseExpiry
    /\ clock[cpLeader] >= cpSilenceUntil
    /\ i # "None"
    /\ localRole[i] = "Backfilling"
    /\ nodeState[p] = "Up" /\ diskState[p] = "Intact"
    /\ localRole[p] = "Primary" /\ nodeEpoch[p] = cpEpoch
    /\ n \notin {p, i}
    /\ nodeState[n] = "Up" /\ diskState[n] = "Intact"
    /\ localRole[n] = "RetainedSource"
    /\ ~HasDivergentTail(n)
    /\ durableSeq[n] <= cut
    /\ cpEpoch'            = newE
    /\ cpSecondary'        = n
    /\ cpIssuedLeaseBound' = clock[cpLeader] + TabletLeaseDuration
    /\ cpEpochCutSeq'      = MapPut(cpEpochCutSeq, cpEpoch, cut)
    /\ cpMilestoneSeq'     = newMilestone
    /\ plannedUsed'        = plannedUsed + 1
    /\ localRole'          = [localRole EXCEPT ![n] =
                                 IF caughtUp \/ ~EnableReturnCatchUpCheck
                                 THEN "Secondary" ELSE "Backfilling"]
    /\ nodeEpoch'          = [nodeEpoch EXCEPT ![p] = newE, ![n] = newE]
    /\ fencedEpoch'        = [fencedEpoch EXCEPT ![p] = newE, ![n] = newE]
    /\ leaseExpiry'        = [leaseExpiry EXCEPT ![p] = clock[p] + TabletLeaseDuration]
    /\ entries'            = [entries EXCEPT ![p] = pUpdated]
    /\ reorderBuf'         = [reorderBuf EXCEPT ![n] = NoBufEntry]
    /\ durableSeq'         = [durableSeq EXCEPT ![n] = cut]
    /\ committedSeq'       = [committedSeq EXCEPT ![n] = cut]
    /\ maxSeriesId'        = [maxSeriesId EXCEPT ![n] = maxSeriesId[p]]
    /\ retryLedger'        = [retryLedger EXCEPT ![n] = syncedLedger]
    /\ primaryByEpoch'     = MapPut(primaryByEpoch, newE, p)
    /\ UNCHANGED <<clock, ticks, cpLeader, cpLeaderLeaseExpiry, cpSilenceUntil,
                   cpContact, oldCpLeader, oldCpLeaseExpiry, oldCpEpoch, oldCpPrimary,
                   cpElectionsUsed, cpPrimary, cpDeclaredLostSeqs,
                   migration, migrationsUsed, handoff, faultVars,
                   seriesDefs, inFlightReadNode,
                   ackedBySeq, authLog, globalSeriesRegistry, everEvictedBatches,
                   strongReadWatermark, fenceViolated, prefixViolated,
                   seriesCorrupted, readViolation, prematureSourceDrop, readMonoViolated>>

\* Planned handoff, step 1 (D3 planned switch): the primary of a departing node
\* revokes its own lease, refuses writes and renewals for this epoch, and
\* acknowledges. Entries it prepared but has not committed were never
\* acknowledged; they may still commit, or be dropped when it rejoins.
PlannedRevokePrimaryLease ==
    LET p == cpPrimary
        s == cpSecondary
    IN
    /\ plannedUsed < MaxPlannedSwitches
    /\ handoff = "None"
    /\ migration.phase = "None"
    /\ s # "None"
    /\ nodeState[cpLeader] = "Up" /\ clock[cpLeader] < cpLeaderLeaseExpiry
    /\ nodeState[p] = "Up" /\ diskState[p] = "Intact"
    /\ localRole[p] = "Primary" /\ nodeEpoch[p] = cpEpoch
    /\ nodeState[s] = "Up" /\ diskState[s] = "Intact"
    /\ localRole[s] = "Secondary" /\ nodeEpoch[s] = cpEpoch
    /\ handoff'     = p
    /\ plannedUsed' = plannedUsed + 1
    /\ leaseExpiry' = [leaseExpiry EXCEPT ![p] = clock[p]]
    /\ UNCHANGED <<cpVars, migration, migrationsUsed, faultVars,
                   localRole, nodeEpoch, fencedEpoch, entries, reorderBuf,
                   durableSeq, committedSeq, seriesDefs, maxSeriesId,
                   retryLedger, inFlightReadNode, auditVars>>

\* Planned handoff, step 2: after the acknowledgement the secondary becomes
\* primary at a new epoch without waiting for the lease to run out, rolling its
\* durable tail forward. The former primary becomes the secondary, stays
\* self-fenced and learns the epoch in a separate step. Disabling
\* `EnablePlannedRevokeAck` lets the CP switch without the acknowledgement
\* (mutation).
PlannedPrimaryHandoff ==
    LET p    == cpPrimary
        s    == cpSecondary
        newE == cpEpoch + 1
        rollSeqs == {k \in DOMAIN entries[s] : k > committedSeq[s] /\ k <= durableSeq[s]}
        ledAfter == IF EnableRetryLedger
                    THEN LedgerInsertSeqs(retryLedger[s], entries[s], rollSeqs, LedgerCap)
                    ELSE [ledger |-> <<>>, evicted |-> {}]
        newMilestone == IF committedSeq[p] > cpMilestoneSeq THEN committedSeq[p] ELSE cpMilestoneSeq
    IN
    /\ cpEpoch < MaxEpoch
    /\ migration.phase = "None"
    /\ s # "None"
    /\ nodeState[cpLeader] = "Up" /\ clock[cpLeader] < cpLeaderLeaseExpiry
    /\ clock[cpLeader] >= cpSilenceUntil
    /\ \/ handoff = p
       \/ /\ ~EnablePlannedRevokeAck
          /\ handoff = "None"
          /\ plannedUsed < MaxPlannedSwitches
    /\ nodeState[p] = "Up" /\ diskState[p] = "Intact"
    /\ localRole[p] = "Primary" /\ nodeEpoch[p] = cpEpoch
    /\ nodeState[s] = "Up" /\ diskState[s] = "Intact"
    /\ localRole[s] = "Secondary" /\ nodeEpoch[s] = cpEpoch
    /\ durableSeq[p] = committedSeq[p]
    /\ durableSeq[s] = durableSeq[p]
    /\ cpEpoch'            = newE
    /\ cpPrimary'          = s
    /\ cpSecondary'        = p
    /\ cpIssuedLeaseBound' = clock[cpLeader] + TabletLeaseDuration
    /\ cpEpochCutSeq'      = MapPut(cpEpochCutSeq, cpEpoch, committedSeq[p])
    /\ cpMilestoneSeq'     = newMilestone
    /\ handoff'            = p
    /\ plannedUsed'        = IF handoff = p THEN plannedUsed ELSE plannedUsed + 1
    /\ localRole'          = [localRole EXCEPT ![s] = "Primary"]
    /\ nodeEpoch'          = [nodeEpoch EXCEPT ![s] = newE]
    /\ fencedEpoch'        = [fencedEpoch EXCEPT ![s] = newE]
    /\ leaseExpiry'        = [leaseExpiry EXCEPT ![s] = clock[s] + TabletLeaseDuration]
    /\ committedSeq'       = [committedSeq EXCEPT ![s] = durableSeq[s]]
    /\ reorderBuf'         = [reorderBuf EXCEPT ![s] = NoBufEntry]
    /\ maxSeriesId'        = [maxSeriesId EXCEPT ![s] =
                                 SetMax(DOMAIN seriesDefs[s] \cup {maxSeriesId[s], maxSeriesId[p]})]
    /\ retryLedger'        = [retryLedger EXCEPT ![s] = ledAfter.ledger]
    /\ primaryByEpoch'     = MapPut(primaryByEpoch, newE, s)
    /\ everEvictedBatches' = everEvictedBatches \cup ledAfter.evicted
    /\ UNCHANGED <<clock, ticks, cpLeader, cpLeaderLeaseExpiry, cpSilenceUntil,
                   cpContact, oldCpLeader, oldCpLeaseExpiry, oldCpEpoch, oldCpPrimary,
                   cpElectionsUsed, cpDeclaredLostSeqs,
                   migration, migrationsUsed, faultVars,
                   entries, durableSeq, seriesDefs, inFlightReadNode,
                   ackedBySeq, authLog, globalSeriesRegistry,
                   strongReadWatermark, fenceViolated, prefixViolated,
                   seriesCorrupted, readViolation, prematureSourceDrop, readMonoViolated>>

\* Planned departure, step 2 (the product's path when the primary's node shuts
\* down): after the acknowledgement the secondary becomes primary at a new epoch
\* with an interim secondary, as in `PromoteSecondaryWith`, without waiting for
\* the lease to run out. The departing node is reconciled later as a stale
\* replica (`ReconcileStaleReplica`), which keeps it as a donor until the new
\* pair is dual covered, and may return through `CatchUpRetainedTail` and
\* `ReturnRetainedSecondary`. Disabling `EnablePlannedRevokeAck` lets the CP
\* switch without the acknowledgement (mutation).
PlannedPrimaryDepart(newS) ==
    /\ \/ handoff = cpPrimary
       \/ /\ ~EnablePlannedRevokeAck
          /\ handoff = "None"
          /\ plannedUsed < MaxPlannedSwitches
    /\ cpSecondary # "None"
    /\ localRole[cpSecondary] = "Secondary"
    /\ newS \in Nodes \ {cpPrimary, cpSecondary}
    /\ nodeState[newS] = "Up" /\ diskState[newS] = "Intact" /\ localRole[newS] = "Idle"
    /\ PromoteCore(newS)
    /\ handoff'     = "None"
    /\ plannedUsed' = IF handoff = cpPrimary THEN plannedUsed ELSE plannedUsed + 1

\* Planned handoff, step 3: the former primary learns the new epoch and serves
\* as the secondary, ending its self-fence. The acknowledgement waited until
\* every entry it prepared was committed on both replicas, so its history is
\* complete.
InstallHandoffSecondary ==
    LET s == cpSecondary
    IN
    /\ s # "None"
    /\ handoff = s
    /\ nodeState[s] = "Up" /\ diskState[s] = "Intact"
    /\ localRole[s] = "Primary" /\ nodeEpoch[s] < cpEpoch
    /\ ~HasDivergentTail(s)
    /\ localRole'   = [localRole EXCEPT ![s] = "Secondary"]
    /\ nodeEpoch'   = [nodeEpoch EXCEPT ![s] = cpEpoch]
    /\ fencedEpoch' = [fencedEpoch EXCEPT ![s] = cpEpoch]
    /\ leaseExpiry' = [leaseExpiry EXCEPT ![s] = clock[s]]
    /\ reorderBuf'  = [reorderBuf EXCEPT ![s] = NoBufEntry]
    /\ handoff'     = "None"
    /\ UNCHANGED <<cpVars, migration, migrationsUsed, plannedUsed, faultVars,
                   entries, durableSeq, committedSeq,
                   seriesDefs, maxSeriesId, retryLedger, inFlightReadNode, auditVars>>

\* A handoff is abandoned when the self-fenced node stops, or when the other
\* replica stops before the switch. Before the switch the revoked primary's
\* lease is renewed again or an unplanned failover follows; after it, the
\* stopped former primary is replaced like any failed secondary.
PlannedHandoffAbort ==
    /\ handoff # "None"
    /\ \/ nodeState[handoff] = "Down"
       \/ /\ handoff = cpPrimary
          /\ cpSecondary # "None"
          /\ nodeState[cpSecondary] = "Down"
    /\ handoff' = "None"
    /\ UNCHANGED <<cpVars, migration, migrationsUsed, plannedUsed, faultVars,
                   storageVars, auditVars>>

-----------------------------------------------------------------------------
(* 5. Whole-Tablet Learner Migration (D5 Steps 1-5 & H1 Planned Revoke)    *)

\* Step 1: Register migration intent and add target node as Learner (D5.1)
MigrationAddLearner(source, target) ==
    /\ migrationsUsed < MaxMigrations
    /\ migration.phase = "None"
    /\ handoff = "None"
    /\ cpEpoch < MaxEpoch
    /\ cpSecondary # "None"
    /\ nodeState[cpLeader] = "Up" /\ clock[cpLeader] < cpLeaderLeaseExpiry
    /\ source \in {cpPrimary, cpSecondary}
    /\ nodeState[cpPrimary] = "Up" /\ diskState[cpPrimary] = "Intact"
    /\ RequiredCommittedSeqs(committedSeq[cpPrimary]) \subseteq Coverage(cpPrimary)
    /\ target \in Nodes \ {cpPrimary, cpSecondary}
    /\ nodeState[target] = "Up" /\ diskState[target] = "Intact"
    /\ localRole[target] = "Idle"
    /\ LET comp == IF source = cpPrimary THEN cpSecondary ELSE cpPrimary
       IN
       /\ migration'      = [phase       |-> "LearnerAdded",
                             source      |-> source,
                             target      |-> target,
                             companion   |-> comp,
                             revokeAcked |-> FALSE]
       /\ migrationsUsed' = migrationsUsed + 1
       /\ localRole'      = [localRole EXCEPT ![target] = "Learner"]
       /\ nodeEpoch'      = [nodeEpoch EXCEPT ![target] = cpEpoch]
       /\ fencedEpoch'    = [fencedEpoch EXCEPT ![target] = cpEpoch]
       /\ entries'        = [entries EXCEPT ![target] = EmptyMap]
       /\ durableSeq'     = [durableSeq EXCEPT ![target] = 0]
       /\ committedSeq'   = [committedSeq EXCEPT ![target] = 0]
       /\ seriesDefs'     = [seriesDefs EXCEPT ![target] = EmptyMap]
       /\ maxSeriesId'    = [maxSeriesId EXCEPT ![target] = 0]
       /\ retryLedger'    = [retryLedger EXCEPT ![target] = <<>>]
    /\ UNCHANGED <<cpVars, faultVars, handoff, plannedUsed, leaseExpiry, reorderBuf, inFlightReadNode, auditVars>>

\* Step 2: Primary exports consistent per-scope snapshot at committedSeq; Learner installs it (D5.2)
MigrationInstallSnapshot ==
    LET p   == cpPrimary
        tgt == migration.target
        cut == committedSeq[p]
        syncedLedger == IF EnableRetryLedger THEN retryLedger[p] ELSE <<>>
    IN
    /\ migration.phase = "LearnerAdded"
    /\ nodeState[p] = "Up" /\ diskState[p] = "Intact" /\ localRole[p] = "Primary"
    /\ nodeState[tgt] = "Up" /\ diskState[tgt] = "Intact" /\ localRole[tgt] = "Learner"
    /\ RequiredCommittedSeqs(cut) \subseteq Coverage(p)
    /\ entries'      = [entries EXCEPT ![tgt] = MapRestrict(entries[p], 1..cut)]
    /\ durableSeq'   = [durableSeq EXCEPT ![tgt] = cut]
    /\ committedSeq' = [committedSeq EXCEPT ![tgt] = cut]
    /\ seriesDefs'   = [seriesDefs EXCEPT ![tgt] = seriesDefs[p]]
    /\ maxSeriesId'  = [maxSeriesId EXCEPT ![tgt] = maxSeriesId[p]]
    /\ retryLedger'  = [retryLedger EXCEPT ![tgt] = syncedLedger]
    /\ migration'    = [migration EXCEPT !.phase = "SnapshotInstalled"]
    /\ UNCHANGED <<cpVars, migrationsUsed, handoff, plannedUsed, faultVars,
                   localRole, nodeEpoch, fencedEpoch, leaseExpiry,
                   reorderBuf, inFlightReadNode, auditVars>>

\* Step 3: Learner streams WAL tail from Primary until caught up to committedSeq (D5.3)
MigrationCatchupTail ==
    LET p   == cpPrimary
        tgt == migration.target
        cut == committedSeq[p]
        syncedLedger == IF EnableRetryLedger THEN retryLedger[p] ELSE <<>>
    IN
    /\ migration.phase = "SnapshotInstalled"
    /\ nodeState[p] = "Up" /\ diskState[p] = "Intact" /\ localRole[p] = "Primary"
    /\ nodeState[tgt] = "Up" /\ diskState[tgt] = "Intact" /\ localRole[tgt] = "Learner"
    /\ RequiredCommittedSeqs(cut) \subseteq Coverage(p)
    /\ entries'      = [entries EXCEPT ![tgt] = MapRestrict(entries[p], 1..cut)]
    /\ durableSeq'   = [durableSeq EXCEPT ![tgt] = cut]
    /\ committedSeq' = [committedSeq EXCEPT ![tgt] = cut]
    /\ seriesDefs'   = [seriesDefs EXCEPT ![tgt] = seriesDefs[p]]
    /\ maxSeriesId'  = [maxSeriesId EXCEPT ![tgt] = maxSeriesId[p]]
    /\ retryLedger'  = [retryLedger EXCEPT ![tgt] = syncedLedger]
    /\ migration'    = [migration EXCEPT !.phase = "CaughtUp"]
    /\ UNCHANGED <<cpVars, migrationsUsed, handoff, plannedUsed, faultVars,
                   localRole, nodeEpoch, fencedEpoch, leaseExpiry,
                   reorderBuf, inFlightReadNode, auditVars>>

\* Step 4a: Planned Lease Revocation before switching away from source primary (D3, D5.4, H1)
MigrationRevokeSourceLease ==
    LET src == migration.source
    IN
    /\ migration.phase = "CaughtUp"
    /\ ~migration.revokeAcked
    /\ src = cpPrimary
    /\ nodeState[cpLeader] = "Up" /\ clock[cpLeader] < cpLeaderLeaseExpiry
    /\ nodeState[src] = "Up" /\ diskState[src] = "Intact"
    /\ leaseExpiry' = [leaseExpiry EXCEPT ![src] = clock[src]]
    /\ migration'   = [migration EXCEPT !.revokeAcked = TRUE]
    /\ UNCHANGED <<cpVars, migrationsUsed, handoff, plannedUsed, faultVars,
                   localRole, nodeEpoch, fencedEpoch, entries, reorderBuf,
                   durableSeq, committedSeq, seriesDefs, maxSeriesId,
                   retryLedger, inFlightReadNode, auditVars>>

\* Step 4b: Commit epoch switch, promote Learner, and isolate source in PendingGC (D5.4, H1)
MigrationSwitchEpoch ==
    LET p    == cpPrimary
        src  == migration.source
        tgt  == migration.target
        comp == migration.companion
        newE == cpEpoch + 1
        newP == IF src = p THEN tgt ELSE p
        newS == IF src = p THEN comp ELSE tgt
    IN
    /\ migration.phase = "CaughtUp"
    /\ cpEpoch < MaxEpoch
    /\ nodeState[cpLeader] = "Up" /\ clock[cpLeader] < cpLeaderLeaseExpiry
    /\ clock[cpLeader] >= cpSilenceUntil
    /\ nodeState[p] = "Up" /\ diskState[p] = "Intact"
    /\ nodeState[tgt] = "Up" /\ diskState[tgt] = "Intact" /\ localRole[tgt] = "Learner"
    /\ nodeState[comp] = "Up" /\ diskState[comp] = "Intact"
    \* Ensure Learner has caught up to Primary's entire durable prefix at cutover
    /\ durableSeq[p] = committedSeq[p]
    /\ committedSeq[tgt] = committedSeq[p]
    /\ RequiredCommittedSeqs(committedSeq[p]) \subseteq Coverage(tgt)
    \* H1 Planned Switch Lease Safety: must revoke old primary lease OR wait out lease bound!
    /\ (src = p /\ EnableCheckQuorumSilence) =>
           (migration.revokeAcked \/ clock[cpLeader] >= cpIssuedLeaseBound)
    /\ LET newCompRole  == IF localRole[newS] = "Backfilling" THEN "Backfilling" ELSE "Secondary"
           newMilestone == IF committedSeq[p] > cpMilestoneSeq THEN committedSeq[p] ELSE cpMilestoneSeq
       IN
       /\ cpEpoch'            = newE
       /\ cpPrimary'          = newP
       /\ cpSecondary'        = newS
       /\ cpIssuedLeaseBound' = clock[cpLeader] + TabletLeaseDuration
       /\ cpEpochCutSeq'      = MapPut(cpEpochCutSeq, cpEpoch, committedSeq[p])
       /\ cpMilestoneSeq'     = newMilestone
       /\ migration'          = [migration EXCEPT !.phase = "SwitchedPendingGC"]
       /\ localRole'          = [localRole EXCEPT
                                   ![newP] = "Primary",
                                   ![newS] = newCompRole,
                                   ![src]  = "PendingGC"]
       /\ nodeEpoch'          = [nodeEpoch EXCEPT ![newP] = newE, ![newS] = newE, ![src] = newE]
       /\ fencedEpoch'        = [fencedEpoch EXCEPT ![newP] = newE, ![newS] = newE, ![src] = newE]
       /\ leaseExpiry'        = [leaseExpiry EXCEPT ![newP] = clock[newP] + TabletLeaseDuration]
       /\ primaryByEpoch'     = MapPut(primaryByEpoch, newE, newP)
    /\ UNCHANGED <<clock, ticks, cpLeader, cpLeaderLeaseExpiry, cpSilenceUntil,
                   cpContact, oldCpLeader, oldCpLeaseExpiry, oldCpEpoch, oldCpPrimary,
                   cpElectionsUsed, cpDeclaredLostSeqs, migrationsUsed, handoff, plannedUsed,
                   faultVars, entries, reorderBuf, durableSeq, committedSeq,
                   seriesDefs, maxSeriesId, retryLedger, inFlightReadNode,
                   ackedBySeq, authLog, globalSeriesRegistry, everEvictedBatches,
                   strongReadWatermark, fenceViolated, prefixViolated,
                   seriesCorrupted, readViolation, prematureSourceDrop, readMonoViolated>>

\* Step 5: Deferred GC of PendingGC source after verifying dual-replica coverage (D5.5, Inv7)
MigrationDropSource ==
    LET src  == migration.source
        p    == cpPrimary
        s    == cpSecondary
        req  == RequiredCommittedSeqs(committedSeq[p])
        dualVerified == /\ s # "None"
                        /\ diskState[p] = "Intact" /\ diskState[s] = "Intact"
                        /\ req \subseteq Coverage(p)
                        /\ req \subseteq Coverage(s)
    IN
    /\ migration.phase = "SwitchedPendingGC"
    /\ localRole[src] = "PendingGC"
    /\ EnableSourceGcBarrier => dualVerified
    /\ prematureSourceDrop' = (prematureSourceDrop \/ ~dualVerified)
    /\ migration'      = NoMigration
    /\ localRole'      = [localRole EXCEPT ![src] = "Idle"]
    /\ entries'        = [entries EXCEPT ![src] = EmptyMap]
    /\ reorderBuf'     = [reorderBuf EXCEPT ![src] = NoBufEntry]
    /\ durableSeq'     = [durableSeq EXCEPT ![src] = 0]
    /\ committedSeq'   = [committedSeq EXCEPT ![src] = 0]
    /\ seriesDefs'     = [seriesDefs EXCEPT ![src] = EmptyMap]
    /\ maxSeriesId'    = [maxSeriesId EXCEPT ![src] = 0]
    /\ retryLedger'    = [retryLedger EXCEPT ![src] = <<>>]
    /\ UNCHANGED <<cpVars, migrationsUsed, handoff, plannedUsed, faultVars,
                   nodeEpoch, fencedEpoch, leaseExpiry, inFlightReadNode,
                   primaryByEpoch, ackedBySeq, authLog,
                   globalSeriesRegistry, everEvictedBatches,
                   strongReadWatermark, fenceViolated,
                   prefixViolated, seriesCorrupted, readViolation, readMonoViolated>>

\* Abort in-progress pre-cutover Learner migration if a replica crashes before Step 4b
MigrationAbortPreSwitch ==
    LET tgt == migration.target
    IN
    /\ migration.phase \in {"LearnerAdded", "SnapshotInstalled", "CaughtUp"}
    /\ (IF nodeState[cpPrimary] = "Down" THEN TRUE
        ELSE IF cpSecondary = "None" THEN TRUE
        ELSE IF nodeState[cpSecondary] = "Down" THEN TRUE
        ELSE nodeState[tgt] = "Down")
    /\ migration'      = NoMigration
    /\ localRole'      = [localRole EXCEPT ![tgt] = "Idle"]
    /\ entries'        = [entries EXCEPT ![tgt] = EmptyMap]
    /\ durableSeq'     = [durableSeq EXCEPT ![tgt] = 0]
    /\ committedSeq'   = [committedSeq EXCEPT ![tgt] = 0]
    /\ seriesDefs'     = [seriesDefs EXCEPT ![tgt] = EmptyMap]
    /\ maxSeriesId'    = [maxSeriesId EXCEPT ![tgt] = 0]
    /\ retryLedger'    = [retryLedger EXCEPT ![tgt] = <<>>]
    /\ UNCHANGED <<cpVars, migrationsUsed, handoff, plannedUsed, faultVars,
                   nodeEpoch, fencedEpoch, leaseExpiry, reorderBuf,
                   inFlightReadNode, auditVars>>

\* Explicit finite-horizon stutter ONLY when bounded exploration budgets are exhausted
BoundedHorizonQuiesce ==
    /\ ticks = MaxTicks
    /\ \/ cpEpoch = MaxEpoch
       \/ cpElectionsUsed = MaxCpFailovers
       \/ diskLossesUsed = MaxDiskLosses
       \/ ~HasCpQuorum
    /\ UNCHANGED vars

-----------------------------------------------------------------------------
(* Complete Next-State Relation                                            *)

Next ==
    \/ TickClock
    \/ \E q \in SUBSET Nodes : CpRefreshQuorumLease(q)
    \/ \E n \in Nodes, v \in SUBSET Nodes : CpFailoverElection(n, v)
    \/ RenewTabletLeaseFromCurrentCp
    \/ \E p \in Nodes : RenewTabletLeaseFromIsolatedOldCp(p)
    \/ \E n \in Nodes : BeginStrongRead(n)
    \/ \E n \in Nodes, sc \in Scopes : FinishStrongRead(n, sc)
    \/ \E s \in Nodes, sc \in Scopes : SecondaryStrongRead(s, sc)
    \/ \E n \in Nodes : QueryFailClosedCoverageGap(n)
    \/ \E p \in Nodes, b \in AllClientBatches : ClientRetryWriteHit(p, b)
    \/ \E p \in Nodes, b \in AllClientBatches : PrimaryPrepareWrite(p, b)
    \/ \E oldP, n \in Nodes : RejectStaleEpochMessage(oldP, n)
    \/ \E p, s \in Nodes : SecondaryBufferOutOfOrder(p, s)
    \/ \E p, s \in Nodes : SecondaryPersistWrite(p, s)
    \/ PrimaryCommitWrite
    \/ SecondaryAdvanceCommit
    \/ \E n \in Nodes, sc \in Scopes : CompactLocalBlocks(n, sc)
    \/ \E n \in Nodes : NodeCrash(n)
    \/ \E n \in Nodes : NodeRecover(n)
    \/ \E n \in Nodes : PermanentDiskLose(n)
    \/ ConfirmPermanentRangeLoss
    \/ TabletFailoverPromoteSecondary
    \/ \E n \in Nodes : TabletFailoverReuseRetained(n)
    \/ \E newS \in Nodes : TabletReplaceFailedSecondary(newS)
    \/ \E donor, tgt \in Nodes, hSeq \in 1..MaxSeq : BackfillHistoricalSlice(donor, tgt, hSeq)
    \/ \E n \in Nodes : ReconcileStaleReplica(n)
    \/ \E n \in Nodes : RebuildDivergentAsLearner(n)
    \/ \E newS \in Nodes : PlannedReplaceSecondary(newS)
    \/ \E n \in Nodes : CatchUpRetainedTail(n)
    \/ \E n \in Nodes : ReturnRetainedSecondary(n)
    \/ PlannedRevokePrimaryLease
    \/ PlannedPrimaryHandoff
    \/ \E newS \in Nodes : PlannedPrimaryDepart(newS)
    \/ InstallHandoffSecondary
    \/ PlannedHandoffAbort
    \/ \E src, tgt \in Nodes : MigrationAddLearner(src, tgt)
    \/ MigrationInstallSnapshot
    \/ MigrationCatchupTail
    \/ MigrationRevokeSourceLease
    \/ MigrationSwitchEpoch
    \/ MigrationDropSource
    \/ MigrationAbortPreSwitch
    \/ BoundedHorizonQuiesce

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
(* Section 12 Core Invariants (Inv1 - Inv10)                               *)

\* Inv1: Single Primary per Epoch & Storage Fence Isolation (Section 12.1)
Inv1_SinglePrimaryPerEpoch ==
    /\ ~fenceViolated
    /\ cpEpoch \in DOMAIN primaryByEpoch /\ primaryByEpoch[cpEpoch] = cpPrimary
    /\ \A n1, n2 \in Nodes :
        (localRole[n1] = "Primary" /\ localRole[n2] = "Primary"
         /\ nodeEpoch[n1] = nodeEpoch[n2]) => (n1 = n2)
    /\ \A n \in Nodes :
        /\ nodeEpoch[n] <= fencedEpoch[n]
        /\ (localRole[n] = "Primary" /\ nodeEpoch[n] \in DOMAIN primaryByEpoch)
            => (primaryByEpoch[nodeEpoch[n]] = n)

\* Inv2: Dual-Disk Durability at Ack & Zero Loss Under Single Fault (Section 12.2, M2)
Inv2_DualDiskDurabilityZeroLoss ==
    \A s \in DOMAIN ackedBySeq :
        LET ack == ackedBySeq[s]
            holders == {n \in IntactNodes :
                            /\ localRole[n] \in {"Primary", "Secondary", "Backfilling",
                                                 "PendingGC", "RetainedSource", "Divergent"}
                            /\ s \in DOMAIN entries[n]
                            /\ entries[n][s].batchId = ack.batchId
                            /\ EntryMatchesLineage(entries[n][s], s)}
        IN
        /\ ack.dualPersistedAtAck
        /\ (diskLossesUsed <= 1) =>
               /\ holders # {}
               \* When current configuration is fully repaired & active, both replicas hold s!
               /\ (cpSecondary # "None"
                   /\ localRole[cpPrimary] = "Primary"
                   /\ localRole[cpSecondary] = "Secondary"
                   /\ nodeEpoch[cpPrimary] = cpEpoch
                   /\ nodeEpoch[cpSecondary] = cpEpoch
                   /\ diskState[cpPrimary] = "Intact"
                   /\ diskState[cpSecondary] = "Intact"
                   /\ s <= committedSeq[cpSecondary])
                  => (cpPrimary \in holders /\ cpSecondary \in holders)
        /\ (holders = {}) => (diskLossesUsed > 1)

\* Inv3: Prefix Completeness & Roll-Forward Monotonicity (Section 12.3)
Inv3_PrefixCompletenessAndRollForward ==
    /\ ~prefixViolated
    /\ \A s \in DOMAIN ackedBySeq :
        /\ s \in DOMAIN authLog
        /\ authLog[s].batchId = ackedBySeq[s].batchId
        /\ (diskLossesUsed <= 1 /\ localRole[cpPrimary] = "Primary"
            /\ nodeEpoch[cpPrimary] = cpEpoch /\ diskState[cpPrimary] = "Intact")
           => (s <= committedSeq[cpPrimary])

\* Inv4: Global SeriesID Uniqueness & Zero Orphan Samples on Replicas (Section 12.4, M1)
Inv4_GlobalSeriesIdUniqueness ==
    /\ ~seriesCorrupted
    /\ \A n \in IntactNodes :
        (~HasDivergentTail(n) /\ localRole[n] # "Divergent") =>
            SeriesDefsConsistent(seriesDefs[n], globalSeriesRegistry)
    /\ \A n1, n2 \in IntactNodes :
        (~HasDivergentTail(n1) /\ localRole[n1] # "Divergent"
         /\ ~HasDivergentTail(n2) /\ localRole[n2] # "Divergent") =>
            SeriesDefsConsistent(seriesDefs[n1], seriesDefs[n2])
    \* Zero orphan samples: every persisted entry on every intact replica has a valid SeriesDef!
    /\ \A n \in IntactNodes :
        \A s \in DOMAIN entries[n] :
            /\ entries[n][s].sid \in DOMAIN seriesDefs[n]
            /\ seriesDefs[n][entries[n][s].sid].scope = entries[n][s].scope
            /\ seriesDefs[n][entries[n][s].sid].scope = BatchSpec(entries[n][s].batchId).scope
            /\ seriesDefs[n][entries[n][s].sid].label = BatchSpec(entries[n][s].batchId).label

\* Inv5: Read Completeness, Read-Your-Writes & Fail-Closed CoverageGap (Section 12.5, D7, M3)
Inv5_ReadCompletenessFailClosed ==
    /\ ~readViolation
    /\ \A n1, n2 \in IntactNodes, sc \in Scopes :
        (localRole[n1] \in {"Primary", "Secondary", "Backfilling"}
         /\ localRole[n2] \in {"Primary", "Secondary", "Backfilling"}
         /\ nodeEpoch[n1] = cpEpoch /\ nodeEpoch[n2] = cpEpoch
         /\ committedSeq[n1] = committedSeq[n2]
         /\ RequiredCommittedSeqs(committedSeq[n1]) \subseteq Coverage(n1)
         /\ RequiredCommittedSeqs(committedSeq[n2]) \subseteq Coverage(n2))
        => ResolveScopeView(ReadView(n1), seriesDefs[n1], sc)
           = ResolveScopeView(ReadView(n2), seriesDefs[n2], sc)

\* Inv6: Cross-Failover Idempotence Within Bounded Retry Ledger Window (Section 12.6, M6)
\* Any duplicate commit s1 < s2 of the same sub_batch_id in authLog is illegal unless
\* at least LedgerCap distinct other batches were committed strictly between s1 and s2
\* (FIFO capacity eviction).
Inv6_CrossFailoverIdempotence ==
    /\ \A b \in AllClientBatches :
        (b \notin everEvictedBatches) =>
            Cardinality({s \in DOMAIN authLog : authLog[s].batchId = b}) <= 1
    /\ \A s1, s2 \in DOMAIN authLog :
        (s1 < s2 /\ authLog[s1].batchId = authLog[s2].batchId) =>
            LET b == authLog[s1].batchId
                intervening == {authLog[k].batchId :
                                    k \in {x \in DOMAIN authLog : s1 < x /\ x < s2}} \ {b}
            IN Cardinality(intervening) >= LedgerCap

\* Inv7: Whole-Tablet Migration Safety, Source GC Barrier & Scope Isolation (Section 12.7)
Inv7_MigrationSafetyAndScopeIsolation ==
    /\ ~prematureSourceDrop
    /\ (migration.phase = "SwitchedPendingGC" /\ EnableSourceGcBarrier) =>
           (localRole[migration.source] = "PendingGC" \/ diskState[migration.source] = "Lost")
    /\ \A n \in IntactNodes :
        \A s \in DOMAIN entries[n] :
            (entries[n][s].sid \in DOMAIN seriesDefs[n]) =>
                (entries[n][s].scope = seriesDefs[n][entries[n][s].sid].scope)

\* Inv8: Committed-Only Visibility & Divergent Replica Hiding (Section 12.8, H2)
Inv8_CommittedOnlyVisibility ==
    \A n \in Nodes :
        /\ (localRole[n] \in {"Divergent", "Learner", "RetainedSource"}
            => ReadView(n) = {})
        /\ \A e \in ReadView(n) :
            e.seq <= committedSeq[n]

\* Inv9: Strong Read Monotonicity & Never-Revoked Observations (Section 12.9, H1, H2)
Inv9_ReadMonotonicity ==
    /\ ~readMonoViolated
    /\ ~prefixViolated
    /\ strongReadWatermark <= SetMax(DOMAIN authLog \cup {0})

\* Inv10: Monotonic Read Lease Mutual Exclusion Across All Nodes & Epochs (Section 12.10, D3, H1)
Inv10_LeaseMutualExclusion ==
    \A n1, n2 \in Nodes :
        (HasValidReadLease(n1) /\ HasValidReadLease(n2)) => (n1 = n2)

\* Master Conjunction of All 10 Core Invariants
AllCoreInvariants ==
    /\ Inv1_SinglePrimaryPerEpoch
    /\ Inv2_DualDiskDurabilityZeroLoss
    /\ Inv3_PrefixCompletenessAndRollForward
    /\ Inv4_GlobalSeriesIdUniqueness
    /\ Inv5_ReadCompletenessFailClosed
    /\ Inv6_CrossFailoverIdempotence
    /\ Inv7_MigrationSafetyAndScopeIsolation
    /\ Inv8_CommittedOnlyVisibility
    /\ Inv9_ReadMonotonicity
    /\ Inv10_LeaseMutualExclusion

=============================================================================

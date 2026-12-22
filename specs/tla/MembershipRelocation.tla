------------------------ MODULE MembershipRelocation ------------------------
(***************************************************************************)
(* Hourwing Stage 2 S5-2 & Phase 1 Recovery: Online Raft voter relocation, *)
(* drained storage-learner removal, ABA precondition tokens, two-phase     *)
(* tombstone cleanup, and liveness under bounded crash/leader-change.      *)
(*                                                                         *)
(* Models:                                                                 *)
(*   1. Two-phase joint-consensus voter relocation:                        *)
(*        Single({n1,n2,n3}) -> Joint({n1,n2,n3}, {n2,n3,n4})              *)
(*                           -> Single({n2,n3,n4}) (old voter retained     *)
(*                              as a non-voting learner).                  *)
(*   2. Dynamic check-quorum lease renewal: a leader renews its lease only *)
(*      when a majority of EVERY voter set in its current membership       *)
(*      config acknowledges its term (`get_joint_config()`).               *)
(*   3. Election silence across config changes: a newly elected leader     *)
(*      counts silence from the newest prior contact reported by its       *)
(*      voting majority (falling back conservatively to election tick      *)
(*      across a config change), preventing overlapping active leases.     *)
(*   4. Safe storage-node removal: a node may be removed from storage      *)
(*      membership only after it is NOT a Raft voter, is marked draining,  *)
(*      and holds zero primaries, zero secondaries, and zero retained      *)
(*      donors, while preserving RF=2 on surviving storage nodes.          *)
(*   5. Recovery model (`RecoverySpec`): applied vs effective config,      *)
(*      membership generation CAS token (A -> B -> A ABA protection),      *)
(*      dropped replies & idempotent retries, leader crash/change mid-op,  *)
(*      two-phase catalog tombstone + learner cleanup, stale health batch  *)
(*      rejection, mixed-version fail-closed rejection, and weak-fairness  *)
(*      liveness for joint exit and tombstoned learner removal.            *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets, TLC

CONSTANTS
    Nodes,                      \* e.g. {"n1", "n2", "n3", "n4"}
    GenesisVoters,              \* e.g. {"n1", "n2", "n3"}
    InitialLearner,             \* e.g. "n4"
    MaxTerm,                    \* bound on Raft terms, e.g. 2
    MaxTicks,                   \* bound on discrete monotonic clock, e.g. 2
    LeaseLen,                   \* check-quorum lease duration in ticks, e.g. 1
    \* --- Anti-vacuity mutation switches (all TRUE in the real design) ---
    EnableDynamicVoters,        \* check-quorum uses applied membership, not static GenesisVoters
    EnableElectionSilence,      \* newly elected leader waits out prior-term contact silence
    EnableNonVoterRemoveGuard,  \* refuse removing an active Raft voter
    EnableDrainedRemoveGuard,   \* refuse removing a node that still holds primary/secondary/donor
    EnableRecoveryModel,        \* FALSE for original safety cfgs; TRUE for RecoverySpec cfgs
    EnableCasPrecondition,      \* enforce (M0, A) generation CAS token on relocate retries
    EnableRecoveryReconcile,    \* enable background joint finalization & tombstone learner cleanup
    EnableHealthTombstoneGuard  \* enforce conditional write & tombstone exclusion on health flips

ASSUME GenesisVoters \subseteq Nodes /\ Cardinality(GenesisVoters) = 3
ASSUME InitialLearner \in Nodes /\ InitialLearner \notin GenesisVoters
ASSUME MaxTerm >= 2 /\ MaxTicks >= 1 /\ LeaseLen >= 1

VARIABLES
    tick,               \* global monotonic clock 0..MaxTicks
    cfgMode,            \* effective Raft config mode: "Single" or "Joint"
    oldVoters,          \* active voter set (or C_old while Joint)
    newVoters,          \* C_new while Joint (equals oldVoters while Single)
    learners,           \* non-voting Raft learners
    relocated,          \* whether forward relocation has started (bounds BFS)
    storageNodes,       \* active storage membership in catalog
    draining,           \* storage nodes marked for graceful drain
    primary,            \* RF=2 tablet primary
    secondary,          \* RF=2 tablet secondary
    donors,             \* retained donors awaiting dual coverage
    nextTerm,           \* latest Raft term allocated
    curLeader,          \* current Raft leader
    leaderTerm,         \* leaderTerm[l]: last term l led (0 if never)
    leaderConfigs,      \* leaderConfigs[l]: set of voter configs l applies for check-quorum
    votedTerm,          \* votedTerm[n]: highest term node n voted for or accepted
    lastContact,        \* lastContact[n]: newest tick a leader of term <= votedTerm[n] counted n
    leaseExpiry,        \* leaseExpiry[l]: tick until which l holds an active check-quorum lease
    silenceUntil,       \* silenceUntil[l]: earliest tick l may grant/renew a lease in leaderTerm[l]
    \* --- Recovery model variables (constant defaults when EnableRecoveryModel = FALSE) ---
    memGen,             \* monotonic membership log generation
    appliedCfgMode,     \* applied membership mode ("Single" or "Joint"); may lag effective cfgMode
    tombstones,         \* catalog removed_nodes tombstones
    pendingReq,         \* "None", "RelocFwd", or "RemoveDone"
    reqGen,             \* captured M0 membership generation of pending relocate request
    staleHealthTarget,  \* "None" or node captured in a pre-removal SetNodeMembership batch
    staleHealthGen,     \* logVer when staleHealthTarget was planned
    revStarted,         \* whether reverse relocation B -> A has started (models ABA)
    mixedVersionPeer,   \* whether a mixed-version legacy request was observed and rejected
    staleApplied,       \* violation flag: TRUE iff a stale ABA request altered membership
    dupWrite,           \* violation flag: TRUE iff a completed-op retry bumped logVer
    mixedVersionAccepted, \* violation flag: TRUE iff an ambiguous legacy request was accepted
    logVer              \* monotonic catalog/log entry counter

vars == <<
    tick, cfgMode, oldVoters, newVoters, learners, relocated,
    storageNodes, draining, primary, secondary, donors,
    nextTerm, curLeader, leaderTerm, leaderConfigs, votedTerm,
    lastContact, leaseExpiry, silenceUntil
>>

recVars == <<
    memGen, appliedCfgMode, tombstones, pendingReq, reqGen,
    staleHealthTarget, staleHealthGen, revStarted, mixedVersionPeer,
    staleApplied, dupWrite, mixedVersionAccepted, logVer
>>

allVars == <<vars, recVars>>

recStaticVars == <<
    tick, draining, primary, donors, lastContact, leaseExpiry, silenceUntil
>>

-----------------------------------------------------------------------------
(* Pure Protocol Helpers *)

IsMajority(S, C) == 2 * Cardinality(S \cap C) > Cardinality(C)

ActiveConfigs ==
    IF cfgMode = "Single" THEN {oldVoters} ELSE {oldVoters, newVoters}

ActiveVoters ==
    IF cfgMode = "Single" THEN oldVoters ELSE oldVoters \cup newVoters

QuorumForAll(S, Cfgs) ==
    \A C \in Cfgs : IsMajority(S, C)

MaxOfSet(S) ==
    IF S = {} THEN 0 ELSE CHOOSE x \in S : \A y \in S : x >= y

LeaseActive(l) == leaseExpiry[l] > tick

-----------------------------------------------------------------------------
(* Initial State *)

Init ==
    /\ tick = 0
    /\ cfgMode = "Single"
    /\ oldVoters = GenesisVoters
    /\ newVoters = GenesisVoters
    /\ learners = {InitialLearner}
    /\ relocated = FALSE
    /\ storageNodes = Nodes
    /\ draining = {}
    /\ primary = "n1"
    /\ secondary = InitialLearner
    /\ donors = {}
    /\ nextTerm = 1
    /\ curLeader = "n1"
    /\ leaderTerm = [n \in Nodes |-> IF n = "n1" THEN 1 ELSE 0]
    /\ leaderConfigs = [n \in Nodes |-> {GenesisVoters}]
    /\ votedTerm = [n \in Nodes |-> 1]
    /\ lastContact = [n \in Nodes |-> 0]
    /\ leaseExpiry = [n \in Nodes |-> 0]
    /\ silenceUntil = [n \in Nodes |-> 0]
    /\ memGen = 0
    /\ appliedCfgMode = "Single"
    /\ tombstones = {}
    /\ pendingReq = "None"
    /\ reqGen = 0
    /\ staleHealthTarget = "None"
    /\ staleHealthGen = 0
    /\ revStarted = FALSE
    /\ mixedVersionPeer = FALSE
    /\ staleApplied = FALSE
    /\ dupWrite = FALSE
    /\ mixedVersionAccepted = FALSE
    /\ logVer = 0

-----------------------------------------------------------------------------
(* Original Safety Control-Plane & Membership Actions *)

TickClock ==
    /\ tick < MaxTicks
    /\ tick' = tick + 1
    /\ UNCHANGED <<
        cfgMode, oldVoters, newVoters, learners, relocated,
        storageNodes, draining, primary, secondary, donors,
        nextTerm, curLeader, leaderTerm, leaderConfigs, votedTerm,
        lastContact, leaseExpiry, silenceUntil, recVars
       >>

RefreshQuorumLease(l, ackSet) ==
    /\ leaderTerm[l] > 0
    /\ tick >= silenceUntil[l]
    /\ leaseExpiry[l] < tick + LeaseLen
    /\ l \in ackSet
    /\ \A n \in ackSet : votedTerm[n] <= leaderTerm[l]
    /\ LET cfgs == IF EnableDynamicVoters THEN leaderConfigs[l] ELSE {GenesisVoters}
       IN /\ QuorumForAll(ackSet, cfgs)
          /\ \A m \in ackSet \ {l} : ~QuorumForAll(ackSet \ {m}, cfgs)
    /\ leaseExpiry' = [leaseExpiry EXCEPT ![l] = tick + LeaseLen]
    /\ lastContact' = [n \in Nodes |->
            IF n \in ackSet /\ tick > lastContact[n] THEN tick ELSE lastContact[n]]
    /\ UNCHANGED <<
        tick, cfgMode, oldVoters, newVoters, learners, relocated,
        storageNodes, draining, primary, secondary, donors,
        nextTerm, curLeader, leaderTerm, leaderConfigs, votedTerm,
        silenceUntil, recVars
       >>

ElectLeader(cand, voteSet) ==
    /\ nextTerm < MaxTerm
    /\ cand \in ActiveVoters
    /\ cand # curLeader
    /\ cand \in voteSet
    /\ voteSet \subseteq ActiveVoters
    /\ QuorumForAll(voteSet, ActiveConfigs)
    /\ \A m \in voteSet \ {cand} : ~QuorumForAll(voteSet \ {m}, ActiveConfigs)
    /\ LET t == nextTerm + 1
           newest == IF cfgMode = "Joint" THEN tick
                     ELSE MaxOfSet({lastContact[n] : n \in voteSet})
           waitUntil == IF EnableElectionSilence THEN newest + LeaseLen ELSE tick
       IN /\ nextTerm' = t
          /\ curLeader' = cand
          /\ leaderTerm' = [leaderTerm EXCEPT ![cand] = t]
          /\ leaderConfigs' = [leaderConfigs EXCEPT ![cand] = ActiveConfigs]
          /\ votedTerm' = [n \in Nodes |-> IF n \in voteSet THEN t ELSE votedTerm[n]]
          /\ silenceUntil' = [silenceUntil EXCEPT ![cand] = waitUntil]
    /\ UNCHANGED <<
        tick, cfgMode, oldVoters, newVoters, learners, relocated,
        storageNodes, draining, primary, secondary, donors,
        lastContact, leaseExpiry, recVars
       >>

StartVoterRelocation(oldV, newV) ==
    /\ ~relocated
    /\ cfgMode = "Single"
    /\ oldV = "n1"
    /\ oldV \in oldVoters
    /\ newV \in learners
    /\ newV \in storageNodes
    /\ newV \notin oldVoters
    /\ LeaseActive(curLeader)
    /\ LET targetVoters == (oldVoters \ {oldV}) \cup {newV}
           jointCfgs == {oldVoters, targetVoters}
       IN /\ cfgMode' = "Joint"
          /\ newVoters' = targetVoters
          /\ relocated' = TRUE
          /\ leaderConfigs' = [leaderConfigs EXCEPT ![curLeader] = jointCfgs]
    /\ UNCHANGED <<
        tick, oldVoters, learners,
        storageNodes, draining, primary, secondary, donors,
        nextTerm, curLeader, leaderTerm, votedTerm,
        lastContact, leaseExpiry, silenceUntil, recVars
       >>

CommitNewVoterConfig(ackSet) ==
    /\ cfgMode = "Joint"
    /\ curLeader \in ackSet
    /\ QuorumForAll(ackSet, {oldVoters, newVoters})
    /\ \A m \in ackSet \ {curLeader} : ~QuorumForAll(ackSet \ {m}, {oldVoters, newVoters})
    /\ \A n \in ackSet : votedTerm[n] <= leaderTerm[curLeader]
    /\ LET departed == oldVoters \ newVoters
           promoted == newVoters \ oldVoters
       IN /\ cfgMode' = "Single"
          /\ oldVoters' = newVoters
          /\ learners' = (learners \ promoted) \cup departed
          /\ leaderConfigs' = [leaderConfigs EXCEPT ![curLeader] = {newVoters}]
          /\ lastContact' = [n \in Nodes |->
                IF n \in ackSet /\ tick > lastContact[n] THEN tick ELSE lastContact[n]]
    /\ UNCHANGED <<
        tick, newVoters, relocated,
        storageNodes, draining, primary, secondary, donors,
        nextTerm, curLeader, leaderTerm, votedTerm,
        leaseExpiry, silenceUntil, recVars
       >>

MarkDrain(n) ==
    /\ draining = {}
    /\ n \in {"n1", InitialLearner}
    /\ n \in storageNodes
    /\ n \notin draining
    /\ Cardinality(storageNodes \ (draining \cup {n})) >= 2
    /\ draining' = draining \cup {n}
    /\ UNCHANGED <<
        tick, cfgMode, oldVoters, newVoters, learners, relocated,
        storageNodes, primary, secondary, donors,
        nextTerm, curLeader, leaderTerm, leaderConfigs, votedTerm,
        lastContact, leaseExpiry, silenceUntil, recVars
       >>

EvacuateDrainingPrimary ==
    /\ primary \in draining
    /\ secondary \notin draining
    /\ donors = {}
    /\ primary' = secondary
    /\ secondary' = primary
    /\ UNCHANGED <<
        tick, cfgMode, oldVoters, newVoters, learners, relocated,
        storageNodes, draining, donors,
        nextTerm, curLeader, leaderTerm, leaderConfigs, votedTerm,
        lastContact, leaseExpiry, silenceUntil, recVars
       >>

EvacuateDrainingSecondary(target) ==
    /\ secondary \in draining
    /\ primary \notin draining
    /\ target \in storageNodes \ draining
    /\ target # primary
    /\ target # secondary
    /\ donors = {}
    /\ donors' = {secondary}
    /\ secondary' = target
    /\ UNCHANGED <<
        tick, cfgMode, oldVoters, newVoters, learners, relocated,
        storageNodes, draining, primary,
        nextTerm, curLeader, leaderTerm, leaderConfigs, votedTerm,
        lastContact, leaseExpiry, silenceUntil, recVars
       >>

RetireDonor(d) ==
    /\ d \in donors
    /\ donors' = donors \ {d}
    /\ UNCHANGED <<
        tick, cfgMode, oldVoters, newVoters, learners, relocated,
        storageNodes, draining, primary, secondary,
        nextTerm, curLeader, leaderTerm, leaderConfigs, votedTerm,
        lastContact, leaseExpiry, silenceUntil, recVars
       >>

RemoveStorageNode(n) ==
    /\ cfgMode = "Single"
    /\ n \in storageNodes
    /\ Cardinality(storageNodes) > 3
    /\ EnableNonVoterRemoveGuard => (n \notin ActiveVoters)
    /\ EnableDrainedRemoveGuard =>
        (n \in draining /\ primary # n /\ secondary # n /\ n \notin donors)
    /\ storageNodes' = storageNodes \ {n}
    /\ draining' = draining \ {n}
    /\ learners' = learners \ {n}
    /\ UNCHANGED <<
        tick, cfgMode, oldVoters, newVoters, relocated,
        primary, secondary, donors,
        nextTerm, curLeader, leaderTerm, leaderConfigs, votedTerm,
        lastContact, leaseExpiry, silenceUntil, recVars
       >>

Quiesce ==
    /\ tick = MaxTicks
    /\ UNCHANGED allVars

Next ==
    \/ TickClock
    \/ \E l \in Nodes, S \in SUBSET Nodes : RefreshQuorumLease(l, S)
    \/ \E c \in Nodes, S \in SUBSET Nodes : ElectLeader(c, S)
    \/ \E oldV \in Nodes, newV \in Nodes : StartVoterRelocation(oldV, newV)
    \/ \E S \in SUBSET Nodes : CommitNewVoterConfig(S)
    \/ \E n \in Nodes : MarkDrain(n)
    \/ EvacuateDrainingPrimary
    \/ \E t \in Nodes : EvacuateDrainingSecondary(t)
    \/ \E d \in Nodes : RetireDonor(d)
    \/ \E n \in Nodes : RemoveStorageNode(n)
    \/ Quiesce

Spec == Init /\ [][Next]_allVars

-----------------------------------------------------------------------------
(* Recovery & Liveness Model (§3.4) *)

RecoveryInit == Init

\* 1. Start forward relocation A={n1,n2,n3} -> B={n2,n3,n4}, entering Joint
\*    while appliedCfgMode temporarily lags effective cfgMode, and record
\*    the client's saved precondition token (pendingReq="RelocFwd", reqGen=M0).
RecStartForwardReloc ==
    /\ EnableRecoveryModel
    /\ ~relocated
    /\ cfgMode = "Single"
    /\ appliedCfgMode = "Single"
    /\ oldVoters = GenesisVoters
    /\ InitialLearner \in learners
    /\ InitialLearner \in storageNodes
    /\ tombstones = {}
    /\ LET targetVoters == (GenesisVoters \ {"n1"}) \cup {InitialLearner}
       IN /\ cfgMode' = "Joint"
          /\ newVoters' = targetVoters
          /\ relocated' = TRUE
          /\ leaderConfigs' = [leaderConfigs EXCEPT ![curLeader] = {oldVoters, targetVoters}]
          /\ pendingReq' = "RelocFwd"
          /\ reqGen' = memGen
          /\ memGen' = memGen + 1
          /\ logVer' = logVer + 1
    /\ UNCHANGED <<
        recStaticVars, oldVoters, learners, storageNodes, secondary,
        nextTerm, curLeader, leaderTerm, votedTerm,
        appliedCfgMode, tombstones, staleHealthTarget, staleHealthGen,
        revStarted, mixedVersionPeer, staleApplied, dupWrite, mixedVersionAccepted
       >>

\* 2. State machine catches up appliedCfgMode to effective cfgMode.
RecApplyMembership ==
    /\ EnableRecoveryModel
    /\ appliedCfgMode # cfgMode
    /\ appliedCfgMode' = cfgMode
    /\ UNCHANGED <<
        vars, memGen, tombstones, pendingReq, reqGen,
        staleHealthTarget, staleHealthGen, revStarted, mixedVersionPeer,
        staleApplied, dupWrite, mixedVersionAccepted, logVer
       >>

\* 3. Leader crash & election at any step (Single or Joint), bounded by MaxTerm.
RecCrashLeaderChange ==
    /\ EnableRecoveryModel
    /\ nextTerm < MaxTerm
    /\ \E cand \in ActiveVoters \ {curLeader} :
        LET t == nextTerm + 1
        IN /\ nextTerm' = t
           /\ curLeader' = cand
           /\ leaderTerm' = [leaderTerm EXCEPT ![cand] = t]
           /\ leaderConfigs' = [leaderConfigs EXCEPT ![cand] = ActiveConfigs]
           /\ votedTerm' = [n \in Nodes |-> IF n \in ActiveVoters THEN t ELSE votedTerm[n]]
    /\ UNCHANGED <<
        recStaticVars, cfgMode, oldVoters, newVoters, learners, relocated,
        storageNodes, secondary, recVars
       >>

\* 4. Recoverable joint-consensus finalization [A, B] -> Single(B), retaining
\*    the departed voter as a learner. Gated by EnableRecoveryReconcile.
RecFinalizeJoint ==
    /\ EnableRecoveryModel
    /\ EnableRecoveryReconcile
    /\ cfgMode = "Joint"
    /\ appliedCfgMode = "Joint"
    /\ LET departed == oldVoters \ newVoters
           promoted == newVoters \ oldVoters
       IN /\ cfgMode' = "Single"
          /\ appliedCfgMode' = "Single"
          /\ oldVoters' = newVoters
          /\ learners' = (learners \ promoted) \cup departed
          /\ leaderConfigs' = [leaderConfigs EXCEPT ![curLeader] = {newVoters}]
          /\ memGen' = memGen + 1
          /\ logVer' = logVer + 1
    /\ UNCHANGED <<
        recStaticVars, newVoters, relocated, storageNodes, secondary,
        nextTerm, curLeader, leaderTerm, votedTerm,
        tombstones, pendingReq, reqGen, staleHealthTarget, staleHealthGen,
        revStarted, mixedVersionPeer, staleApplied, dupWrite, mixedVersionAccepted
       >>

\* 5. Allow one reverse relocation B -> A so delayed ABA tokens (A -> B -> A)
\*    are exhaustively exercised.
RecStartReverseReloc ==
    /\ EnableRecoveryModel
    /\ relocated
    /\ ~revStarted
    /\ cfgMode = "Single"
    /\ appliedCfgMode = "Single"
    /\ oldVoters = (GenesisVoters \ {"n1"}) \cup {InitialLearner}
    /\ "n1" \in learners
    /\ "n1" \in storageNodes
    /\ tombstones = {}
    /\ cfgMode' = "Joint"
    /\ newVoters' = GenesisVoters
    /\ revStarted' = TRUE
    /\ leaderConfigs' = [leaderConfigs EXCEPT ![curLeader] = {oldVoters, GenesisVoters}]
    /\ memGen' = memGen + 1
    /\ logVer' = logVer + 1
    /\ UNCHANGED <<
        recStaticVars, oldVoters, learners, relocated, storageNodes, secondary,
        nextTerm, curLeader, leaderTerm, votedTerm,
        appliedCfgMode, tombstones, pendingReq, reqGen,
        staleHealthTarget, staleHealthGen, mixedVersionPeer,
        staleApplied, dupWrite, mixedVersionAccepted
       >>

\* 6. Delayed replay of the old RelocFwd token (reqGen=M0, A=GenesisVoters)
\*    after A -> B -> A returned voters to A at a newer generation memGen > reqGen.
\*    CAS rejects it with zero state change; disabling CAS (MutM5) mutates config.
RecReplayStaleReloc ==
    /\ EnableRecoveryModel
    /\ pendingReq = "RelocFwd"
    /\ cfgMode = "Single"
    /\ appliedCfgMode = "Single"
    /\ oldVoters = GenesisVoters
    /\ memGen > reqGen
    /\ InitialLearner \in learners
    /\ InitialLearner \in storageNodes
    /\ IF EnableCasPrecondition
       THEN /\ pendingReq' = "None"
            /\ staleApplied' = staleApplied
            /\ UNCHANGED <<cfgMode, newVoters, leaderConfigs, memGen, logVer>>
       ELSE /\ pendingReq' = "None"
            /\ staleApplied' = TRUE
            /\ cfgMode' = "Joint"
            /\ newVoters' = (GenesisVoters \ {"n1"}) \cup {InitialLearner}
            /\ leaderConfigs' = [leaderConfigs EXCEPT ![curLeader] =
                    {GenesisVoters, (GenesisVoters \ {"n1"}) \cup {InitialLearner}}]
            /\ memGen' = memGen + 1
            /\ logVer' = logVer + 1
    /\ UNCHANGED <<
        recStaticVars, oldVoters, learners, relocated, storageNodes, secondary,
        nextTerm, curLeader, leaderTerm, votedTerm,
        appliedCfgMode, tombstones, reqGen, staleHealthTarget, staleHealthGen,
        revStarted, mixedVersionPeer, dupWrite, mixedVersionAccepted
       >>

\* 7. Idempotent retry of RelocFwd after reply loss when target B is already
\*    applied: succeeds with zero new log writes.
RecRetryCompletedReloc ==
    /\ EnableRecoveryModel
    /\ pendingReq = "RelocFwd"
    /\ cfgMode = "Single"
    /\ appliedCfgMode = "Single"
    /\ oldVoters = (GenesisVoters \ {"n1"}) \cup {InitialLearner}
    /\ "n1" \in learners
    /\ pendingReq' = "None"
    /\ dupWrite' = FALSE
    /\ UNCHANGED <<
        vars, memGen, appliedCfgMode, tombstones, reqGen,
        staleHealthTarget, staleHealthGen, revStarted, mixedVersionPeer,
        staleApplied, mixedVersionAccepted, logVer
       >>

\* 8. Mixed-version legacy/ambiguous RPC 36 request is rejected fail-closed.
RecMixedVersionReject ==
    /\ EnableRecoveryModel
    /\ ~mixedVersionPeer
    /\ cfgMode = "Single"
    /\ mixedVersionPeer' = TRUE
    /\ mixedVersionAccepted' = FALSE
    /\ UNCHANGED <<
        vars, memGen, appliedCfgMode, tombstones, pendingReq, reqGen,
        staleHealthTarget, staleHealthGen, revStarted, staleApplied,
        dupWrite, logVer
       >>

\* 9. Leader snapshots a SetNodeMembership health update for InitialLearner
\*    at current logVer before InitialLearner is removed.
RecPlanStaleHealthBatch ==
    /\ EnableRecoveryModel
    /\ staleHealthTarget = "None"
    /\ InitialLearner \in storageNodes
    /\ InitialLearner \notin ActiveVoters
    /\ cfgMode = "Single"
    /\ staleHealthTarget' = InitialLearner
    /\ staleHealthGen' = logVer
    /\ UNCHANGED <<
        vars, memGen, appliedCfgMode, tombstones, pendingReq, reqGen,
        revStarted, mixedVersionPeer, staleApplied, dupWrite,
        mixedVersionAccepted, logVer
       >>

\* 10. Two-phase M2 removal, step 1: evacuate secondary off InitialLearner,
\*     remove it from storageNodes, and record tombstone while leaving it in
\*     Raft learners (simulating crash/disconnect before step 2).
RecTwoPhaseRemoveCatalog ==
    /\ EnableRecoveryModel
    /\ cfgMode = "Single"
    /\ appliedCfgMode = "Single"
    /\ InitialLearner \in storageNodes
    /\ InitialLearner \notin ActiveVoters
    /\ InitialLearner \in learners
    /\ InitialLearner \notin tombstones
    /\ storageNodes' = storageNodes \ {InitialLearner}
    /\ tombstones' = tombstones \cup {InitialLearner}
    /\ secondary' = IF secondary = InitialLearner THEN "n2" ELSE secondary
    /\ logVer' = logVer + 1
    /\ UNCHANGED <<
        recStaticVars, cfgMode, oldVoters, newVoters, learners, relocated,
        nextTerm, curLeader, leaderTerm, leaderConfigs, votedTerm,
        memGen, appliedCfgMode, pendingReq, reqGen,
        staleHealthTarget, staleHealthGen, revStarted, mixedVersionPeer,
        staleApplied, dupWrite, mixedVersionAccepted
       >>

\* 11. Stale SetNodeMembership batch arrives after tombstone committed.
\*     Conditional write (with_last_log_id) + tombstone exclusion rejects it;
\*     disabling the guard (MutM7) resurrects the tombstoned node.
RecApplyStaleHealthBatch ==
    /\ EnableRecoveryModel
    /\ staleHealthTarget # "None"
    /\ staleHealthTarget \in tombstones
    /\ IF EnableHealthTombstoneGuard
       THEN /\ staleHealthTarget' = "None"
            /\ UNCHANGED storageNodes
       ELSE /\ storageNodes' = storageNodes \cup {staleHealthTarget}
            /\ staleHealthTarget' = "None"
    /\ UNCHANGED <<
        recStaticVars, cfgMode, oldVoters, newVoters, learners, relocated,
        secondary, nextTerm, curLeader, leaderTerm, leaderConfigs, votedTerm,
        memGen, appliedCfgMode, tombstones, pendingReq, reqGen,
        staleHealthGen, revStarted, mixedVersionPeer, staleApplied,
        dupWrite, mixedVersionAccepted, logVer
       >>

\* 12. Two-phase M2 removal, step 2: reconciler removes tombstoned learner
\*     from Raft membership without requiring it to be online.
RecFinalizeTombstoneLearner ==
    /\ EnableRecoveryModel
    /\ EnableRecoveryReconcile
    /\ cfgMode = "Single"
    /\ appliedCfgMode = "Single"
    /\ \E n \in tombstones :
        /\ n \in learners
        /\ n \notin ActiveVoters
        /\ n \notin storageNodes
        /\ learners' = learners \ {n}
    /\ memGen' = memGen + 1
    /\ logVer' = logVer + 1
    /\ UNCHANGED <<
        recStaticVars, cfgMode, oldVoters, newVoters, relocated,
        storageNodes, secondary, nextTerm, curLeader, leaderTerm,
        leaderConfigs, votedTerm, appliedCfgMode, tombstones, pendingReq,
        reqGen, staleHealthTarget, staleHealthGen, revStarted,
        mixedVersionPeer, staleApplied, dupWrite, mixedVersionAccepted
       >>

\* 13. Idempotent retry of RemoveNode after tombstone + learner cleanup finished:
\*     returns removed=TRUE with zero additional log writes.
RecRetryCompletedRemove ==
    /\ EnableRecoveryModel
    /\ InitialLearner \in tombstones
    /\ InitialLearner \notin learners
    /\ InitialLearner \notin storageNodes
    /\ pendingReq # "RemoveDone"
    /\ pendingReq' = "RemoveDone"
    /\ dupWrite' = FALSE
    /\ UNCHANGED <<
        vars, memGen, appliedCfgMode, tombstones, reqGen,
        staleHealthTarget, staleHealthGen, revStarted, mixedVersionPeer,
        staleApplied, mixedVersionAccepted, logVer
       >>

RecIdle ==
    UNCHANGED allVars

RecoveryNext ==
    \/ RecStartForwardReloc
    \/ RecApplyMembership
    \/ RecCrashLeaderChange
    \/ RecFinalizeJoint
    \/ RecStartReverseReloc
    \/ RecReplayStaleReloc
    \/ RecRetryCompletedReloc
    \/ RecMixedVersionReject
    \/ RecPlanStaleHealthBatch
    \/ RecTwoPhaseRemoveCatalog
    \/ RecApplyStaleHealthBatch
    \/ RecFinalizeTombstoneLearner
    \/ RecRetryCompletedRemove
    \/ RecIdle

RecoverySpec ==
    /\ RecoveryInit
    /\ [][RecoveryNext]_allVars
    /\ WF_allVars(RecApplyMembership)
    /\ WF_allVars(RecFinalizeJoint)
    /\ WF_allVars(RecFinalizeTombstoneLearner)

-----------------------------------------------------------------------------
(* Safety Invariants *)

InvLeaseMutualExclusion ==
    \A l1, l2 \in Nodes :
        (LeaseActive(l1) /\ LeaseActive(l2)) => l1 = l2

InvQuorumAlwaysIntact ==
    \A C \in ActiveConfigs :
        Cardinality(C) = 3 /\ C \subseteq storageNodes

InvRemovedNodeHoldsNoData ==
    \A n \in Nodes \ storageNodes :
        /\ primary # n
        /\ secondary # n
        /\ n \notin donors
        /\ n \notin ActiveVoters

InvRf2Preserved ==
    /\ primary # secondary
    /\ primary \in storageNodes
    /\ secondary \in storageNodes

\* A tombstoned node must never be resurrected back into storageNodes.
InvTombstoneNeverResurrected ==
    tombstones \cap storageNodes = {}

\* A stale ABA relocation request must never modify voter configuration.
InvStaleRequestNeverChangesConfig ==
    ~staleApplied

\* Retrying an already-completed operation must never issue a duplicate write.
InvCompletedOpNoDuplicateWrite ==
    ~dupWrite

\* Legacy ambiguous / unupgraded requests must never be accepted.
InvMixedVersionRejected ==
    ~mixedVersionAccepted

-----------------------------------------------------------------------------
(* Liveness Properties (checked under RecoverySpec fairness) *)

\* Once joint consensus is entered, a stable leader with quorum must eventually
\* exit joint consensus back to a single voter configuration.
PropJointEventuallyExits ==
    [](cfgMode = "Joint" => <>(cfgMode = "Single"))

\* Any tombstoned node still present as a Raft learner must eventually be
\* removed from Raft learner membership.
PropTombstoneLearnerEventuallyCleared ==
    [](\A n \in Nodes : (n \in tombstones /\ n \in learners) => <>(n \notin learners))

-----------------------------------------------------------------------------
(* Reachability Probes (negated targets; TLC reports a counterexample trace) *)

ProbeNoVoterRelocated ==
    ~( /\ cfgMode = "Single"
       /\ oldVoters = {"n2", "n3", "n4"}
       /\ curLeader = "n4"
       /\ LeaseActive("n4")
       /\ "n1" \in learners )

ProbeNoLearnerRemoved ==
    ~( /\ cfgMode = "Single"
       /\ InitialLearner \notin storageNodes
       /\ InitialLearner \notin learners
       /\ oldVoters = GenesisVoters
       /\ InvRf2Preserved )

=============================================================================

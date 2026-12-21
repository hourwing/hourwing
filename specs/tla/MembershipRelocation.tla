------------------------ MODULE MembershipRelocation ------------------------
(***************************************************************************)
(* Hourwing Stage 2 S5-2: Online Raft voter relocation and drained         *)
(* storage-learner removal.                                                *)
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
(***************************************************************************)
EXTENDS Naturals, FiniteSets, TLC

CONSTANTS
    Nodes,                      \* e.g. {"n1", "n2", "n3", "n4"}
    GenesisVoters,              \* e.g. {"n1", "n2", "n3"}
    InitialLearner,             \* e.g. "n4"
    MaxTerm,                    \* bound on Raft terms, e.g. 3
    MaxTicks,                   \* bound on discrete monotonic clock, e.g. 4
    LeaseLen,                   \* check-quorum lease duration in ticks, e.g. 2
    \* --- Anti-vacuity mutation switches (all TRUE in the real design) ---
    EnableDynamicVoters,        \* check-quorum uses applied membership, not static GenesisVoters
    EnableElectionSilence,      \* newly elected leader waits out prior-term contact silence
    EnableNonVoterRemoveGuard,  \* refuse removing an active Raft voter
    EnableDrainedRemoveGuard    \* refuse removing a node that still holds primary/secondary/donor

ASSUME GenesisVoters \subseteq Nodes /\ Cardinality(GenesisVoters) = 3
ASSUME InitialLearner \in Nodes /\ InitialLearner \notin GenesisVoters
ASSUME MaxTerm >= 2 /\ MaxTicks >= 2 /\ LeaseLen >= 1

VARIABLES
    tick,               \* global monotonic clock 0..MaxTicks
    cfgMode,            \* "Single" or "Joint"
    oldVoters,          \* active voter set (or C_old while Joint)
    newVoters,          \* C_new while Joint (equals oldVoters while Single)
    learners,           \* non-voting Raft learners
    relocated,          \* whether one relocation has started (bounds BFS)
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
    silenceUntil        \* silenceUntil[l]: earliest tick l may grant/renew a lease in leaderTerm[l]

vars == <<
    tick, cfgMode, oldVoters, newVoters, learners, relocated,
    storageNodes, draining, primary, secondary, donors,
    nextTerm, curLeader, leaderTerm, leaderConfigs, votedTerm,
    lastContact, leaseExpiry, silenceUntil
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

-----------------------------------------------------------------------------
(* Control-Plane & Membership Actions *)

TickClock ==
    /\ tick < MaxTicks
    /\ tick' = tick + 1
    /\ UNCHANGED <<
        cfgMode, oldVoters, newVoters, learners, relocated,
        storageNodes, draining, primary, secondary, donors,
        nextTerm, curLeader, leaderTerm, leaderConfigs, votedTerm,
        lastContact, leaseExpiry, silenceUntil
       >>

\* Any node that led some term T tries to refresh its check-quorum lease using
\* acknowledgements from peers whose votedTerm <= T.
\* When EnableDynamicVoters = TRUE, it checks every config in leaderConfigs[l];
\* when FALSE (static all_voters bug), it checks only GenesisVoters.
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
        nextTerm, curLeader, leaderTerm, leaderConfigs, votedTerm, silenceUntil
       >>

\* Election of a new leader in ActiveConfigs (must obtain a minimal majority of EVERY
\* active config: single or joint). Newly elected leader computes silenceUntil
\* from the newest reported contact among its voters (or conservative `tick`
\* when joint consensus is active).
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
        lastContact, leaseExpiry
       >>

\* Phase 1 of online voter relocation (OpenRaft change_membership):
\* Enter Joint consensus [{oldVoters}, {oldVoters \ {oldV} \cup {newV}}].
\* Requires the current leader to hold a fresh quorum and newV to be a live learner.
\* By symmetry of genesis voters {n1, n2, n3}, relocating "n1" -> InitialLearner
\* covers every single-voter swap without 3x redundant branching.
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
        lastContact, leaseExpiry, silenceUntil
       >>

\* Phase 2 of online voter relocation: commit Single(newVoters) and retain the
\* departing old voter as a learner (`retain = true`). Replicating the commit
\* updates lastContact on a minimal joint quorum.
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
        leaseExpiry, silenceUntil
       >>

-----------------------------------------------------------------------------
(* Graceful Drain & Storage Node Removal Actions *)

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
        lastContact, leaseExpiry, silenceUntil
       >>

\* Zero-copy primary handoff off a draining node to its secondary (if non-draining)
\* or evacuate secondary off a draining node onto a healthy non-draining peer.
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
        lastContact, leaseExpiry, silenceUntil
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
        lastContact, leaseExpiry, silenceUntil
       >>

RetireDonor(d) ==
    /\ d \in donors
    /\ donors' = donors \ {d}
    /\ UNCHANGED <<
        tick, cfgMode, oldVoters, newVoters, learners, relocated,
        storageNodes, draining, primary, secondary,
        nextTerm, curLeader, leaderTerm, leaderConfigs, votedTerm,
        lastContact, leaseExpiry, silenceUntil
       >>

\* Remove a storage node from the catalog and Raft learner membership.
\* Must fail closed unless the node is NOT an active voter, is drained, and
\* holds zero primaries, zero secondaries, and zero retained donors.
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
        lastContact, leaseExpiry, silenceUntil
       >>

Quiesce ==
    /\ tick = MaxTicks
    /\ UNCHANGED vars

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

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
(* Safety Invariants *)

\* At no tick can two distinct control-plane leaders simultaneously hold active
\* check-quorum leases, even across joint-consensus voter relocation.
InvLeaseMutualExclusion ==
    \A l1, l2 \in Nodes :
        (LeaseActive(l1) /\ LeaseActive(l2)) => l1 = l2

\* Every active Raft voter configuration keeps size 3 and consists solely of
\* live storage nodes in the cluster catalog.
InvQuorumAlwaysIntact ==
    \A C \in ActiveConfigs :
        Cardinality(C) = 3 /\ C \subseteq storageNodes

\* No removed node may hold an active primary, secondary, retained donor, or
\* Raft voter role.
InvRemovedNodeHoldsNoData ==
    \A n \in Nodes \ storageNodes :
        /\ primary # n
        /\ secondary # n
        /\ n \notin donors
        /\ n \notin ActiveVoters

\* RF=2 placement invariant is preserved across all drain, relocation, and
\* removal transitions.
InvRf2Preserved ==
    /\ primary # secondary
    /\ primary \in storageNodes
    /\ secondary \in storageNodes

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

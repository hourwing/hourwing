------------------------- MODULE PacificAPlacement -------------------------
EXTENDS PacificATablet

(* A bounded schedule for one tablet. All changes to vars use actions of
   PacificATablet.Next. The extra observations stutter on vars. FirstNode
   leaves, SecondNode takes over, ThirdNode holds the interim WAL.

   The base model knows nodeState exactly. Model the successor's imperfect
   information separately, on SecondNode's clock. cpElectionsUsed identifies
   the term in this schedule. Only FirstNode's evidence is needed. *)
VARIABLES phase, seenAt, electedAt, offeredAt

placementVars == <<vars, phase, seenAt, electedAt, offeredAt>>
SuccessorNow == clock[SecondNode]
DetectTicks == ContactHorizon + 1
RecentlyHeard == seenAt > 0 /\ SuccessorNow - seenAt <= DetectTicks
CanPlace ==
    /\ RecentlyHeard
    /\ offeredAt > 0
    /\ SuccessorNow - offeredAt <= DetectTicks

PlacementInit ==
    /\ Init
    /\ phase = "Genesis"
    /\ seenAt = 0 /\ electedAt = 0 /\ offeredAt = 0

Move(before, after, action) ==
    /\ phase = before
    /\ action
    /\ phase' = after
    /\ UNCHANGED <<seenAt, electedAt, offeredAt>>

\* Init has ThirdNode leading the CP and FirstNode holding the tablet.
\* Elect FirstNode first. Both elections include the outgoing leader's vote.
Departure ==
    \/ Move("Genesis", "Align", CpFailoverElection(FirstNode, Nodes))
    \/ /\ clock[cpLeader] < cpSilenceUntil
       /\ Move("Align", "Align", TickClock)
    \/ /\ clock[cpLeader] >= cpSilenceUntil
       /\ Move("Align", "Quorum", CpRefreshQuorumLease(Nodes))
    \/ Move("Quorum", "Leased", RenewTabletLeaseFromCurrentCp)
    \/ /\ phase = "Leased"
       /\ PlannedRevokePrimaryLease
       /\ seenAt' = SuccessorNow
       /\ phase' = "Revoked"
       /\ UNCHANGED <<electedAt, offeredAt>>
    \/ Move("Revoked", "Promoted", PlannedPrimaryDepart(ThirdNode))
    \/ Move("Promoted", "Retained", ReconcileStaleReplica(FirstNode))
    \/ Move("Retained", "Transfer", TickClock)
    \/ /\ phase = "Transfer"
       /\ CpFailoverElection(SecondNode, Nodes)
       /\ phase' = "Successor"
       /\ electedAt' = SuccessorNow
       /\ offeredAt' = 0
       /\ UNCHANGED seenAt
    \/ Move("Successor", "Silent", NodeCrash(FirstNode))
    \/ /\ clock[cpLeader] < cpSilenceUntil
       /\ Move("Silent", "Silent", TickClock)
    \/ /\ clock[cpLeader] >= cpSilenceUntil
       /\ Move("Silent", "Window", CpRefreshQuorumLease({SecondNode, ThirdNode}))

\* At the first legal epoch change the old evidence is still recent. Commit
\* b1 on the surviving disks while the interim lacks the seed history b0.
WriteWhileAway ==
    \/ Move("Window", "Writable", RenewTabletLeaseFromCurrentCp)
    \/ Move("Writable", "Prepared", PrimaryPrepareWrite(SecondNode, "b1"))
    \/ Move("Prepared", "Persisted", SecondaryPersistWrite(SecondNode, ThirdNode))
    \/ Move("Persisted", "Committed", PrimaryCommitWrite)
    \/ Move("Committed", "Gap", SecondaryAdvanceCommit)

\* Either restart while the interim still lacks b0, or let the detector
\* expire and copy b0 before restart. Backfill authorization is an external
\* scheduling choice here. The model has no dead-node-delay timer.
Restart ==
    \/ Move("Gap", "Recovered", NodeRecover(FirstNode))
    \/ Move("Gap", "Waiting", TickClock)
    \/ /\ RecentlyHeard
       /\ Move("Waiting", "Waiting", TickClock)
    \/ /\ ~RecentlyHeard
       /\ Move("Waiting", "Expired", CpRefreshQuorumLease({SecondNode, ThirdNode}))
    \/ Move("Expired", "Dual", BackfillHistoricalSlice(SecondNode, ThirdNode, 1))
    \/ Move("Dual", "Recovered", NodeRecover(FirstNode))

\* Receipt time alone cannot distinguish a delayed old announcement from
\* an offer in this term. The heartbeat changes only the failure detector.
Offer(before, after, term) ==
    /\ phase = before
    /\ phase' = after
    /\ offeredAt' = IF term = cpElectionsUsed /\ SuccessorNow > electedAt
                    THEN SuccessorNow ELSE offeredAt
    /\ UNCHANGED <<vars, seenAt, electedAt>>

Observations ==
    \/ /\ phase = "Recovered"
       /\ phase' = "Heartbeat"
       /\ seenAt' = SuccessorNow
       /\ UNCHANGED <<vars, electedAt, offeredAt>>
    \/ Offer("Heartbeat", "Delayed", cpElectionsUsed - 1)
    \/ Offer("Delayed", "Offered", cpElectionsUsed)

\* Allow the planner to try before a fresh offer as well as afterwards.
\* The underlying return can already be enabled on reboot. It can never
\* replace a fully covered Secondary, which requires a new placement.
ConsiderPlacement ==
    /\ phase \in {"Recovered", "Heartbeat", "Delayed", "Offered"}
    /\ CanPlace
    /\ \/ /\ CatchUpRetainedTail(FirstNode)
          /\ phase' = "CaughtUp"
       \/ /\ ReconcileStaleReplica(FirstNode)
          /\ phase' = "Released"
    /\ UNCHANGED <<seenAt, electedAt, offeredAt>>

RetainedReturn ==
    \/ Move("CaughtUp", "Returned", ReturnRetainedSecondary(FirstNode))
    \/ Move("Returned", "B1Done", ReconcileStaleReplica(ThirdNode))

\* Restore a retired node via the same primitives used for a new placement.
\* Explore both slice orders. Reclaim the interim only after dual coverage.
RestorePlacement ==
    \/ Move("Released", "Replaced", PlannedReplaceSecondary(FirstNode))
    \/ Move("Replaced", "Copying", ReconcileStaleReplica(ThirdNode))
    \/ \E s \in 1..2 :
          Move("Copying", "Copying", BackfillHistoricalSlice(SecondNode, FirstNode, s))
    \/ Move("Copying", "Settled", ReconcileStaleReplica(ThirdNode))
    \/ Move("Settled", "RevokeAgain", PlannedRevokePrimaryLease)
    \/ Move("RevokeAgain", "HandedOff", PlannedPrimaryHandoff)
    \/ Move("HandedOff", "B2Done", InstallHandoffSecondary)

PlacementNext ==
    \/ Departure
    \/ WriteWhileAway
    \/ Restart
    \/ Observations
    \/ ConsiderPlacement
    \/ RetainedReturn
    \/ RestorePlacement
    \/ /\ phase \in {"B1Done", "B2Done"}
       /\ UNCHANGED placementVars

PlacementSpec == PlacementInit /\ [][PlacementNext]_placementVars

-----------------------------------------------------------------------------
\* Safety is checked to queue exhaustion separately from the two witnesses.
\* In particular, compare eligibility with the raw tablet action. Its Up
\* guard alone cannot enforce the announcement policy after reboot.
PlacementSafety ==
    /\ phase = "Leased" =>
          /\ cpLeader = FirstNode /\ cpPrimary = FirstNode
          /\ HasValidReadLease(FirstNode)
          /\ ~ENABLED PlannedPrimaryDepart(ThirdNode)
    /\ phase = "Revoked" =>
          /\ handoff = FirstNode /\ ~HasValidReadLease(FirstNode)
          /\ ENABLED PlannedPrimaryDepart(ThirdNode)
    /\ phase = "Window" =>
          /\ cpLeader = SecondNode /\ oldCpLeader = "None"
          /\ seenAt < electedAt /\ RecentlyHeard
          /\ clock[cpLeader] >= cpSilenceUntil
          /\ clock[cpLeader] < cpLeaderLeaseExpiry
          /\ nodeState[FirstNode] = "Down" /\ ~CanPlace
          /\ localRole[FirstNode] = "RetainedSource"
          /\ localRole[ThirdNode] = "Backfilling"
          /\ durableSeq[FirstNode] = committedSeq[SecondNode]
          /\ ~ENABLED ReturnRetainedSecondary(FirstNode)
    /\ phase = "Gap" =>
          /\ cpEpoch = 2 /\ cpPrimary = SecondNode /\ cpSecondary = ThirdNode
          /\ nodeState[FirstNode] = "Down" /\ committedSeq[FirstNode] = 1
          /\ committedSeq[SecondNode] = 2 /\ committedSeq[ThirdNode] = 2
          /\ Coverage(ThirdNode) = {2} /\ ~ClusterDualCovered
    /\ phase = "Dual" =>
          /\ ~RecentlyHeard /\ nodeState[FirstNode] = "Down"
          /\ ClusterDualCovered /\ localRole[ThirdNode] = "Secondary"
    /\ phase \in {"Recovered", "Heartbeat", "Delayed", "Offered"} =>
          /\ cpEpoch = 2 /\ cpPrimary = SecondNode /\ cpSecondary = ThirdNode
          /\ localRole[FirstNode] = "RetainedSource"
          /\ nodeState[FirstNode] = "Up"
          /\ (CanPlace <=> phase = "Offered")
          /\ (phase # "Recovered" => RecentlyHeard)
          /\ ((ENABLED ReturnRetainedSecondary(FirstNode)) <=> ~ClusterDualCovered)
    \* Check the outcome independently of the guard on ConsiderPlacement.
    /\ (phase \in {"CaughtUp", "Released"} \/ cpEpoch >= 3) =>
          /\ offeredAt > electedAt
          /\ seenAt > electedAt
          /\ FirstNode \in UpNodes
    /\ phase = "CaughtUp" =>
          /\ committedSeq[FirstNode] = 2 /\ Coverage(FirstNode) = 1..2
          /\ ~ClusterDualCovered
    /\ phase = "Released" =>
          /\ ClusterDualCovered /\ localRole[FirstNode] = "Idle"
          /\ Coverage(FirstNode) = {}
    /\ phase = "Copying" =>
          /\ localRole[ThirdNode] = "RetainedSource"
          /\ Coverage(ThirdNode) = 1..2
          /\ ((ENABLED ReconcileStaleReplica(ThirdNode)) <=> ClusterDualCovered)
    /\ phase = "Settled" =>
          /\ cpPrimary = SecondNode /\ cpSecondary = FirstNode
          /\ ClusterDualCovered /\ localRole[ThirdNode] = "Idle"
          /\ HasValidReadLease(SecondNode) /\ ~ENABLED PlannedPrimaryHandoff
    /\ phase = "RevokeAgain" =>
          /\ handoff = SecondNode /\ ~HasValidReadLease(SecondNode)
          /\ ENABLED PlannedPrimaryHandoff
    /\ phase = "HandedOff" =>
          /\ handoff = SecondNode /\ nodeEpoch[SecondNode] < cpEpoch
          /\ ~HasValidReadLease(SecondNode)

RestoredPair ==
    /\ cpLeader = SecondNode /\ cpElectionsUsed = 2 /\ nodeFailsUsed = 1
    /\ handoff = "None" /\ ClusterDualCovered /\ cpDeclaredLostSeqs = {}
    /\ HasValidReadLease(cpPrimary)
    /\ localRole[cpSecondary] = "Secondary"
    /\ localRole[ThirdNode] = "Idle" /\ Coverage(ThirdNode) = {}
    /\ \A n \in {FirstNode, SecondNode} :
          /\ nodeEpoch[n] = cpEpoch /\ fencedEpoch[n] = cpEpoch
          /\ committedSeq[n] = 2 /\ durableSeq[n] = 2
          /\ Coverage(n) = 1..2
          /\ entries[n][1].batchId = "b0" /\ entries[n][2].batchId = "b1"
    /\ entries[FirstNode] = entries[SecondNode]

ProbeNoRetainedReturn ==
    ~( /\ phase = "B1Done" /\ RestoredPair
       /\ cpEpoch = 3 /\ cpPrimary = SecondNode /\ cpSecondary = FirstNode )

ProbeNoRestoredPrimary ==
    ~( /\ phase = "B2Done" /\ RestoredPair
       /\ cpEpoch = 4 /\ cpPrimary = FirstNode /\ cpSecondary = SecondNode )
=============================================================================

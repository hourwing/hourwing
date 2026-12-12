---------------------- MODULE PacificARetainedWitness ----------------------
EXTENDS PacificATablet

(* step observes the schedule. Every transition of the tablet is a Next
   action. The seed history is the acknowledged batch b0, seq 1, from Init.
   Steps 6..8 promote first. Steps 10..11 copy first and install at promotion. *)
CONSTANTS OldRole, SecondFault, Probe, LegacyPairingOnly
VARIABLE step
wvars == <<vars, step>>

Old == IF OldRole = "Primary" THEN FirstNode ELSE SecondNode
Survivor == IF OldRole = "Primary" THEN SecondNode ELSE FirstNode

DirectPromotion ==
    /\ IF LegacyPairingOnly THEN TabletFailoverPromoteSecondary
          ELSE TabletFailoverReuseRetained(Old)
    /\ cpSecondary' = Old

WitnessInit == Init /\ step = 0
WitnessNext ==
    \/ /\ step \notin {8, 11, 13}
       /\ TickClock \/ \E q \in SUBSET Nodes : CpRefreshQuorumLease(q)
       /\ UNCHANGED step
    \/ /\ step' = step + 1
       /\ CASE step = 0 -> NodeCrash(Old)
            [] step = 1 -> IF OldRole = "Primary" THEN TabletFailoverPromoteSecondary
                           ELSE TabletReplaceFailedSecondary(ThirdNode)
            [] step = 2 -> NodeRecover(Old)
            [] step = 3 -> ReconcileStaleReplica(Old)
            [] step = 4 -> IF SecondFault = "Crash" THEN NodeCrash(Survivor)
                           ELSE PermanentDiskLose(Survivor)
            [] step = 5 -> TabletFailoverPromoteSecondary
            [] step = 6 -> BackfillHistoricalSlice(Old, ThirdNode, 1)
            [] step = 7 -> ReconcileStaleReplica(Old)
            [] OTHER -> FALSE
    \/ /\ step = 5 /\ step' = 10
       /\ BackfillHistoricalSlice(Old, ThirdNode, 1)
    \/ /\ step \in {5, 10}
       /\ DirectPromotion
       \* Try reuse BEFORE as well as AFTER the copy. Label an early success.
       /\ step' = IF step = 5 THEN 13 ELSE 11
    \/ UNCHANGED wvars

WitnessSpec == WitnessInit /\ [][WitnessNext]_wvars

HoldsAck(n, h) ==
    /\ h \in Coverage(n)
    /\ h <= durableSeq[n]
    /\ entries[n][h] = authLog[h]
    /\ entries[n][h].batchId = ackedBySeq[h].batchId
    /\ EntryMatchesLineage(entries[n][h], h)
    /\ entries[n][h].sid \in DOMAIN seriesDefs[n]
    /\ seriesDefs[n][entries[n][h].sid] = globalSeriesRegistry[entries[n][h].sid]

(* Inv2 also counts intact offline disks. Check the available copy separately. *)
WitnessOnlineAck ==
    step >= 4 => \E n \in UpNodes \cap IntactNodes : HoldsAck(n, 1)

\* Step 11 is the promotion edge itself, before any repair on the new pair.
WitnessDualPrefixAtSwitch ==
    step = 11 =>
        /\ cpPrimary = ThirdNode /\ cpSecondary = Old
        /\ {ThirdNode, Old} \subseteq (UpNodes \cap IntactNodes)
        /\ HoldsAck(ThirdNode, 1) /\ HoldsAck(Old, 1)

WitnessSafety ==
    /\ 1 \in DOMAIN ackedBySeq /\ 1 \in DOMAIN authLog
    /\ 1 \notin cpDeclaredLostSeqs
    /\ step # 13
    /\ step \in {4, 5, 6, 7, 10} =>
          /\ Old \notin {cpPrimary, cpSecondary}
          /\ nodeState[Old] = "Up" /\ diskState[Old] = "Intact"
          /\ localRole[Old] = "RetainedSource"
          /\ ReadView(Old) = {} /\ ~HasValidReadLease(Old)
          /\ HoldsAck(Old, 1)
    /\ step \in 4..5 =>
          /\ cpPrimary = Survivor /\ cpSecondary = ThirdNode
          /\ localRole[ThirdNode] = "Backfilling"
          /\ 1 \notin Coverage(ThirdNode)
    /\ step >= 5 => nodeState[Survivor] = "Down"
    /\ step \in {6, 7, 8, 11} => cpPrimary = ThirdNode
    /\ step = 6 => 1 \notin Coverage(ThirdNode)
    /\ step \in {7, 8, 10, 11} => HoldsAck(ThirdNode, 1)
    /\ step = 10 =>
          /\ cpSecondary = ThirdNode /\ localRole[ThirdNode] = "Secondary"
          /\ 1 \in RetainedGrant(Old) /\ HoldsAck(Old, 1)
    /\ step \in {8, 11} =>
          /\ cpSecondary = Old /\ localRole[Old] = "Secondary"
          /\ HoldsAck(Old, 1)

\* Compare the BEFORE-state of the new primary's disk with the acknowledgement
\* ledger on every real Next edge that reassigns a retained donor as secondary.
\* The only primed input to the disk lookup is the identity of the new primary.
FullSpec == WitnessInit /\ [][Next /\ UNCHANGED step]_wvars
CopyPrecedesReassignment ==
    [][\A n \in Nodes :
          (localRole[n] = "RetainedSource" /\ cpSecondary' = n) =>
            /\ cpPrimary' # n
            /\ cpPrimary' \in UpNodes \cap IntactNodes
            /\ \A h \in DOMAIN ackedBySeq : HoldsAck(cpPrimary', h)]_wvars

\* Audit the actual pre-switch contents against both post-switch disks. The
\* domain is the old registered donor's authorized slices, even if only a
\* subset of the new primary's history. Ordinary idle disks have no grant.
RetainedGrantSurvivesSwitch ==
    [][\A n \in Nodes :
          (cpEpoch' > cpEpoch /\ localRole[n] = "RetainedSource" /\ cpSecondary' = n) =>
             \A h \in RetainedGrant(n) :
                 \A disk \in {cpPrimary', n} :
                     /\ disk \in (UpNodes' \cap IntactNodes')
                     /\ h <= durableSeq'[disk] /\ h <= committedSeq'[disk]
                     /\ h \in DOMAIN entries'[disk]
                     /\ entries'[disk][h] = entries[n][h]
                     /\ entries[n][h].sid \in DOMAIN seriesDefs'[disk]
                     /\ seriesDefs'[disk][entries[n][h].sid] = seriesDefs[n][entries[n][h].sid]
    ]_wvars

\* Non-vacuity probe in the unrestricted bounded Next graph: the backup has
\* the newer acknowledged entry and watermark, yet still lacks the older one.
NoPartialCopy ==
    ~( /\ cpSecondary # "None"
       /\ localRole[cpSecondary] = "Backfilling"
       /\ nodeState[cpPrimary] = "Down"
       /\ 2 \in DOMAIN ackedBySeq
       /\ HoldsAck(cpSecondary, 2) /\ 1 \notin Coverage(cpSecondary)
       /\ \E n \in UpNodes \cap IntactNodes :
             localRole[n] = "RetainedSource" /\ HoldsAck(n, 1))

\* Positive witness: both generations are visible, both batches acknowledged,
\* and a real CompactLocalBlocks transition preserves their logical query.
GenerationCompaction(n) ==
    /\ n \in UpNodes \cap IntactNodes
    /\ committedSeq[n] = 2
    /\ 2 \in DOMAIN ackedBySeq
    /\ HoldsAck(n, 1) /\ HoldsAck(n, 2)
    /\ LET old == entries[n][1]
           new == entries[n][2]
           defs == seriesDefs[n]
       IN /\ old.sid < new.sid /\ defs[old.sid] = defs[new.sid]
          /\ FindSeriesId(defs, new.scope, defs[new.sid].label) = new.sid
          /\ CompactLocalBlocks(n, new.scope)

GenerationNext ==
    \/ /\ Next
       /\ UNCHANGED step
    \/ /\ step = 0 /\ step' = 1
       /\ \E n \in Nodes : GenerationCompaction(n)

GenerationSpec == WitnessInit /\ [][GenerationNext]_wvars
NoGenerationCompaction == step # 1

\* Negative controls change data handling, leaving the reference view and
\* all safety checks intact. Only the corresponding cfg activates each one.
ReuseUnrelatedId(defs, sc, label) ==
    IF DOMAIN defs = {} THEN 0 ELSE SetMax(DOMAIN defs)

DropOlderIds(rows) ==
    {e \in rows : e.sid = SetMax({r.sid : r \in rows})}

PreferOlderGeneration(matches) ==
    LET oldestId == SetMin({e.sid : e \in matches})
    IN PickLatestEntry({e \in matches : e.sid = oldestId})

\* TLC overrides only the copy-before-reuse guard in the negative control.
IgnoreCopyForMutation(n) == TRUE
DropSnapshotForMutation(source, cut) == EmptyMap

NoWitness == step # Probe
=============================================================================

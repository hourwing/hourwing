--------------------------- MODULE PacificACommon ---------------------------
(***************************************************************************)
(* Shared pure operators and data structures for the Hourwing M1-G2 TLA+   *)
(* specification of PacificA tablet replication, monotonic clock leases,   *)
(* bounded retry ledger, (epoch, tablet_seq) conflict resolution, logical  *)
(* slice coverage, and whole-tablet learner migration.                     *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets, TLC

\* Empty finite map helper (canonical empty function)
EmptyMap == [x \in {} |-> {}]

\* Deterministically convert a finite set into a sequence without external jars
RECURSIVE SetToSeq(_)
SetToSeq(S) ==
    IF S = {} THEN <<>>
    ELSE LET x == CHOOSE y \in S : TRUE
         IN <<x>> \o SetToSeq(S \ {x})

\* Insert or overwrite k |-> v in finite map m
MapPut(m, k, v) ==
    [x \in (DOMAIN m \cup {k}) |-> IF x = k THEN v ELSE m[x]]

\* Remove key k from finite map m
MapRemove(m, k) ==
    [x \in (DOMAIN m \ {k}) |-> m[x]]

\* Merge two finite maps (m2 overrides m1 on overlapping keys)
MapMerge(m1, m2) ==
    [x \in (DOMAIN m1 \cup DOMAIN m2) |->
        IF x \in DOMAIN m2 THEN m2[x] ELSE m1[x]]

\* Restrict map m to keys in allowedKeys
MapRestrict(m, allowedKeys) ==
    [x \in (DOMAIN m \cap allowedKeys) |-> m[x]]

\* Maximum of a non-empty finite set of naturals (0 if empty)
SetMax(S) ==
    IF S = {} THEN 0
    ELSE CHOOSE x \in S : \A y \in S : x >= y

\* Minimum of a non-empty finite set of naturals (0 if empty)
SetMin(S) ==
    IF S = {} THEN 0
    ELSE CHOOSE x \in S : \A y \in S : x <= y

\* Canonicalize an expired monotonic deadline: once exp <= now, clamp to now
\* (exact bisimulation for all `now < exp` and `now >= exp` predicates).
ClampExpired(exp, now) ==
    IF exp <= now THEN now ELSE exp

\* Lexicographic conflict-resolution ordering on (epoch, tablet_seq) (M3)
VersionLT(e1, s1, e2, s2) ==
    \/ e1 < e2
    \/ (e1 = e2 /\ s1 < s2)

VersionLE(e1, s1, e2, s2) ==
    \/ VersionLT(e1, s1, e2, s2)
    \/ (e1 = e2 /\ s1 = s2)

\* Given a non-empty set of entries for the same (sid, ts), pick the unique
\* winner by maximum (epoch, seq) version (M3).
PickLatestEntry(candidates) ==
    CHOOSE c \in candidates :
        \A other \in candidates :
            VersionLE(other.epoch, other.seq, c.epoch, c.seq)

\* The logical read also compares versions across physical ID generations.
LogicalWinner(matches) == PickLatestEntry(matches)

\* Resolve a set of entries for a target scope into a canonical map
\* [<<label, ts>> |-> winning val] using (epoch, tablet_seq) LWW (M3).
ResolveScopeView(entrySet, defsMap, targetScope) ==
    LET scoped == {e \in entrySet : e.scope = targetScope}
        LabelOf(e) == IF e.sid \in DOMAIN defsMap THEN defsMap[e.sid].label ELSE "orphan"
        keys   == {<<LabelOf(e), e.ts>> : e \in scoped}
    IN [k \in keys |->
        LET matching == {e \in scoped : LabelOf(e) = k[1] /\ e.ts = k[2]}
        IN LogicalWinner(matching).val]

\* Lookup existing SeriesID for (scope, label) in a seriesDefs map; 0 if absent
FindSeriesId(defsMap, sc, lbl) ==
    LET matches == {sid \in DOMAIN defsMap :
                        defsMap[sid].scope = sc /\ defsMap[sid].label = lbl}
    IN IF matches = {} THEN 0 ELSE SetMax(matches)

\* Check whether two seriesDefs maps agree on all shared SeriesIDs (M1 / Inv4)
SeriesDefsConsistent(defs1, defs2) ==
    \A sid \in (DOMAIN defs1 \cap DOMAIN defs2) :
        defs1[sid] = defs2[sid]

\* Per-scope physical compaction groups by (SeriesId, timestamp). Different
\* generations are kept independently until their labels are resolved on read.
CompactScopeEntries(rows) ==
    LET keys == {<<e.sid, e.ts>> : e \in rows}
    IN {PickLatestEntry({e \in rows : <<e.sid, e.ts>> = k}) : k \in keys}

\* Bounded retry ledger lookup (D6 / M6): returns recorded seq if present, else 0
LedgerLookup(ledger, bId) ==
    LET idxs == {i \in 1..Len(ledger) : ledger[i].batchId = bId}
    IN IF idxs = {} THEN 0
       ELSE ledger[SetMin(idxs)].seq

\* Insert [batchId |-> bId, seq |-> s] into bounded FIFO ledger of capacity cap.
\* Returns record [ledger: newLedger, evicted: set of evicted batchIds].
LedgerInsert(ledger, bId, s, cap) ==
    IF cap = 0 THEN
        [ledger |-> <<>>, evicted |-> {bId}]
    ELSE IF LedgerLookup(ledger, bId) # 0 THEN
        [ledger |-> ledger, evicted |-> {}]
    ELSE IF Len(ledger) < cap THEN
        [ledger  |-> Append(ledger, [batchId |-> bId, seq |-> s]),
         evicted |-> {}]
    ELSE
        LET dropped == ledger[1].batchId
            kept    == IF cap = 1 THEN <<>> ELSE SubSeq(ledger, 2, Len(ledger))
        IN [ledger  |-> Append(kept, [batchId |-> bId, seq |-> s]),
            evicted |-> IF dropped = bId THEN {} ELSE {dropped}]

\* Sequentially insert all entries in `seqSet` (in ascending seq order) from `entryMap`
\* into bounded FIFO `ledger` of capacity `cap`.
RECURSIVE LedgerInsertSeqs(_, _, _, _)
LedgerInsertSeqs(ledger, entryMap, seqSet, cap) ==
    IF seqSet = {} THEN
        [ledger |-> ledger, evicted |-> {}]
    ELSE
        LET kMin == SetMin(seqSet)
            step == LedgerInsert(ledger, entryMap[kMin].batchId, kMin, cap)
            rest == LedgerInsertSeqs(step.ledger, entryMap, seqSet \ {kMin}, cap)
        IN [ledger  |-> rest.ledger,
            evicted |-> step.evicted \cup rest.evicted]

\* Sentinel empty entry for the 1-slot out-of-order replication buffer (M3)
NoBufEntry == [
    present |-> FALSE,
    epoch   |-> 0,
    seq     |-> 0,
    batchId |-> "none",
    scope   |-> "none",
    sid     |-> 0,
    ts      |-> 0,
    val     |-> 0,
    defs    |-> EmptyMap
]

=============================================================================

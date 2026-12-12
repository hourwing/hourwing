--------------------------- MODULE ClusterVersion ---------------------------
(***************************************************************************)
(* Hourwing rolling upgrades: raising the cluster version.                 *)
(*                                                                         *)
(* Build b reads and writes cluster versions b-1 and b (build 1 only 1).   *)
(* The replicated control-plane log carries the cluster version:           *)
(*   1. Nothing is written in a format newer than the cluster version that *)
(*      the writer has applied, so until a raise takes effect the previous *)
(*      build reads everything and a node can still roll back.             *)
(*   2. A proposer raises the cluster version by one only when every       *)
(*      member, learners included, has a report of a build that supports   *)
(*      it. The raise names the members it checked, and the state machine  *)
(*      discards it if the membership grew since. A node joins as a        *)
(*      learner only if its report supports the cluster version, checked   *)
(*      by a proposer that has applied the whole log, because Raft cannot  *)
(*      veto a membership change once it is in the log.                    *)
(*   3. A node never reads what its build cannot: it stops at a raise      *)
(*      beyond its build, refuses a snapshot at a cluster version its      *)
(*      build cannot read, and refuses to start on such a disk.            *)
(* Nodes change builds only while stopped and may restart on another      *)
(* build before the leader notices they were down, so a report can be out *)
(* of date when it is used. Any running member may propose from the state *)
(* it has applied, which may lag the log. `misread` and `downgraded` are   *)
(* ghost variables: no guard reads them.                                   *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS
    Nodes,                  \* every storage process, e.g. {"n1", "n2", "n3"}
    Genesis,                \* members at genesis; the other nodes may join as learners
    MaxBuild,               \* builds 1..MaxBuild
    InitialBuild,           \* the build every node runs at the start
    MaxLog,                 \* bound on the log length
    MaxStops,               \* bound on process stops
    MaxSwaps,               \* bound on build changes
    \* --- Anti-vacuity mutation switches (all TRUE in the design) ---
    EnableFormatGate,       \* writers use the applied cluster version, not their build's newest
    EnableApplyBarrier,     \* a node stops at a raise beyond its build instead of passing it
    EnableSnapshotCheck,    \* a node refuses a snapshot at a cluster version its build cannot read
    EnableStartupCheck,     \* a node refuses to start on a disk its build cannot read
    EnableLearnerReports,   \* a raise needs reports from every member, learners included
    EnableMembershipCheck,  \* the state machine discards a raise checked against fewer members
    EnableJoinCheck,        \* a join needs a report that supports the applied cluster version
    EnableJoinOrder         \* a join is proposed only by a proposer that applied the whole log

ASSUME Genesis \subseteq Nodes /\ Genesis # {}
ASSUME MaxBuild >= 1 /\ InitialBuild \in 1..MaxBuild

Builds == 1..MaxBuild
Lo(b) == IF b = 1 THEN 1 ELSE b - 1
Hi(b) == b
Supports(b, v) == b # 0 /\ Lo(b) <= v /\ v <= Hi(b)

NoReport == 0
None == "none"

VARIABLES
    log,        \* the committed control-plane log
    build,      \* build[n]: the build node n runs
    up,         \* up[n]: the process of node n runs
    applied,    \* applied[n]: entries node n applied and persisted
    stuck,      \* stuck[n]: node n stopped applying at a raise beyond its build
    report,     \* report[n]: the build node n last reported; NoReport once seen down
    stops,
    swaps,
    misread,    \* ghost: node n read an entry, snapshot or disk its build cannot read
    downgraded  \* ghost: node n moved to a build with an older newest version

vars == <<log, build, up, applied, stuck, report, stops, swaps, misread, downgraded>>

-----------------------------------------------------------------------------
(* The replicated state machine: a deterministic function of the log.     *)

Entry(kind, ver, checked, node) ==
    [kind |-> kind, ver |-> ver, checked |-> checked, node |-> node]

\* The members whose reports a raise needs.
Participants(s) == IF EnableLearnerReports THEN s.members ELSE s.members \cap Genesis

Step(s, e) ==
    CASE e.kind = "raise" ->
            IF e.ver = s.cv + 1
               /\ (EnableMembershipCheck => Participants(s) \subseteq e.checked)
            THEN [s EXCEPT !.cv = e.ver]
            ELSE s
      [] e.kind = "join" ->
            [s EXCEPT !.members = @ \cup {e.node}]
      [] OTHER -> s

RECURSIVE StateAt(_)
StateAt(i) ==
    IF i = 0 THEN [cv |-> 1, members |-> Genesis] ELSE Step(StateAt(i - 1), log[i])

Latest == StateAt(Len(log))

\* A node holds state on disk once it is a genesis member or applied an entry.
HasDisk(n) == n \in Genesis \/ applied[n] > 0

\* A running member that can still apply may propose from the state it applied.
Proposer(l) == up[l] /\ ~stuck[l] /\ l \in StateAt(applied[l]).members

-----------------------------------------------------------------------------
(* Actions                                                                 *)

Init ==
    /\ log = <<>>
    /\ build = [n \in Nodes |-> InitialBuild]
    /\ up = [n \in Nodes |-> TRUE]
    /\ applied = [n \in Nodes |-> 0]
    /\ stuck = [n \in Nodes |-> FALSE]
    /\ report = [n \in Nodes |-> NoReport]
    /\ stops = 0
    /\ swaps = 0
    /\ misread = [n \in Nodes |-> FALSE]
    /\ downgraded = [n \in Nodes |-> FALSE]

\* A running node, member or not, announces its build to the leader.
Report(n) ==
    /\ up[n]
    /\ report[n] # build[n]
    /\ report' = [report EXCEPT ![n] = build[n]]
    /\ UNCHANGED <<log, build, up, applied, stuck, stops, swaps, misread, downgraded>>

Stop(n) ==
    /\ up[n]
    /\ stops < MaxStops
    /\ up' = [up EXCEPT ![n] = FALSE]
    /\ stuck' = [stuck EXCEPT ![n] = FALSE]
    /\ stops' = stops + 1
    /\ UNCHANGED <<log, build, applied, report, swaps, misread, downgraded>>

\* The failure detector notices a stopped node and forgets its report.
NoticeDown(n) ==
    /\ ~up[n]
    /\ report[n] # NoReport
    /\ report' = [report EXCEPT ![n] = NoReport]
    /\ UNCHANGED <<log, build, up, applied, stuck, stops, swaps, misread, downgraded>>

\* An operator installs another build on a stopped node: an upgrade or a rollback.
Swap(n, b) ==
    /\ ~up[n]
    /\ b # build[n]
    /\ swaps < MaxSwaps
    /\ build' = [build EXCEPT ![n] = b]
    /\ swaps' = swaps + 1
    /\ downgraded' = [downgraded EXCEPT ![n] = @ \/ Hi(b) < Hi(build[n])]
    /\ UNCHANGED <<log, up, applied, stuck, report, stops, misread>>

Start(n) ==
    /\ ~up[n]
    /\ LET readable == ~HasDisk(n) \/ Supports(build[n], StateAt(applied[n]).cv)
       IN /\ EnableStartupCheck => readable
          /\ misread' = [misread EXCEPT ![n] = @ \/ ~readable]
    /\ up' = [up EXCEPT ![n] = TRUE]
    /\ UNCHANGED <<log, build, applied, stuck, report, stops, swaps, downgraded>>

\* A member applies the next entry. At a raise beyond its build it stops; a build that
\* passed it would read later entries in a format it does not know.
Apply(n) ==
    /\ up[n]
    /\ ~stuck[n]
    /\ n \in Latest.members
    /\ applied[n] < Len(log)
    /\ LET i == applied[n] + 1
           e == log[i]
       IN IF EnableApplyBarrier /\ StateAt(i).cv > Hi(build[n])
          THEN /\ stuck' = [stuck EXCEPT ![n] = TRUE]
               /\ UNCHANGED <<applied, misread>>
          ELSE /\ applied' = [applied EXCEPT ![n] = i]
               /\ misread' = [misread EXCEPT ![n] =
                      @ \/ (e.kind = "data" /\ ~Supports(build[n], e.ver))]
               /\ UNCHANGED stuck
    /\ UNCHANGED <<log, build, up, report, stops, swaps, downgraded>>

\* A lagging member installs a snapshot of the latest state instead.
InstallSnapshot(n) ==
    /\ up[n]
    /\ ~stuck[n]
    /\ n \in Latest.members
    /\ applied[n] < Len(log)
    /\ LET readable == Supports(build[n], Latest.cv)
       IN /\ EnableSnapshotCheck => readable
          /\ misread' = [misread EXCEPT ![n] = @ \/ ~readable]
    /\ applied' = [applied EXCEPT ![n] = Len(log)]
    /\ UNCHANGED <<log, build, up, stuck, report, stops, swaps, downgraded>>

\* A command whose encoding depends on the cluster version.
ProposeData(l) ==
    /\ Proposer(l)
    /\ Len(log) < MaxLog
    /\ LET v == IF EnableFormatGate THEN StateAt(applied[l]).cv ELSE Hi(build[l])
       IN log' = Append(log, Entry("data", v, {}, None))
    /\ UNCHANGED <<build, up, applied, stuck, report, stops, swaps, misread, downgraded>>

ProposeRaise(l) ==
    /\ Proposer(l)
    /\ Len(log) < MaxLog
    /\ LET s == StateAt(applied[l])
           v == s.cv + 1
           checked == Participants(s)
       IN /\ v <= Hi(build[l])
          /\ \A m \in checked : Supports(report[m], v)
          /\ log' = Append(log, Entry("raise", v, checked, None))
    /\ UNCHANGED <<build, up, applied, stuck, report, stops, swaps, misread, downgraded>>

\* A node outside the genesis set joins as a learner.
ProposeJoin(l, n) ==
    /\ Proposer(l)
    /\ Len(log) < MaxLog
    /\ EnableJoinOrder => applied[l] = Len(log)
    /\ n \notin Genesis
    /\ n \notin Latest.members
    /\ EnableJoinCheck => Supports(report[n], StateAt(applied[l]).cv)
    /\ log' = Append(log, Entry("join", 1, {}, n))
    /\ UNCHANGED <<build, up, applied, stuck, report, stops, swaps, misread, downgraded>>

\* The bounds are spent: not a deadlock of the protocol.
Quiesce ==
    /\ Len(log) = MaxLog \/ stops = MaxStops \/ swaps = MaxSwaps
    /\ UNCHANGED vars

Next ==
    \/ \E n \in Nodes :
        \/ Report(n)
        \/ Stop(n)
        \/ NoticeDown(n)
        \/ Start(n)
        \/ Apply(n)
        \/ InstallSnapshot(n)
        \/ ProposeData(n)
        \/ ProposeRaise(n)
        \/ \E b \in Builds : Swap(n, b)
        \/ \E m \in Nodes : ProposeJoin(n, m)
    \/ Quiesce

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
(* Invariants                                                              *)

\* No node reads an entry, snapshot or disk that its build cannot read.
NoMisread == \A n \in Nodes : ~misread[n]

\* Nothing in the log is newer than the cluster version in force where it was written,
\* so the previous build reads every entry until a raise takes effect.
FormatGate ==
    \A i \in 1..Len(log) : log[i].kind = "data" => log[i].ver <= StateAt(i - 1).cv

\* A raise never leaves behind a member that kept its build or upgraded: it counts every
\* member, and a later join needs a build that runs the raised version.
RaiseCoversMembers ==
    \A n \in Latest.members : ~downgraded[n] => Latest.cv <= Hi(build[n])

\* Reachability probe, expected to fail: a learner joins, every node is upgraded, the
\* cluster version is raised and every node applies an entry in the new format.
ProbeNoCompleteUpgrade ==
    ~(/\ Latest.cv = 2
      /\ Latest.members = Nodes
      /\ \E i \in 1..Len(log) :
            /\ log[i].kind = "data"
            /\ log[i].ver = 2
            /\ \A n \in Nodes : applied[n] >= i)

\* Reachability probe, expected to fail: before any raise, a node rolls back to the
\* previous build and applies an entry that a node of the new build wrote.
ProbeNoRollback ==
    ~(\E n \in Nodes :
        /\ downgraded[n]
        /\ up[n]
        /\ Latest.cv = 1
        /\ \E i \in 1..Len(log) : log[i].kind = "data" /\ applied[n] >= i)
=============================================================================

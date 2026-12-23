#!/usr/bin/env python3
"""Automated offline TLC suite for PacificATablet, PacificAPlacement and ClusterVersion.

Performs:
  0. Static protocol/ghost isolation audit (`verify_zero_audit_leakage`) ensuring
     that NO `auditVars` or `Audit*` helpers ever appear in Pure Protocol Helpers,
     action enabling guards, `IF` branch conditions, or non-audit state updates.
     The same holds for the ghost variables of `ClusterVersion.tla`
     (`verify_cluster_version_ghosts`).
  1. Every positive exhaustive BFS configuration (verifying their
     invariants, deadlock freedom, full queue exhaustion, and non-zero action
     coverage including `ClientRetryWriteHit > 0`).
  2. Every negative anti-vacuity mutation configuration (verifying that disabling
     each protocol guard triggers its exact expected invariant counterexample).
  3. Every reachability probe (verifying that the intended end state is reachable,
     reported by TLC as a violation of the probe's negated invariant).

All TLC metadata directories are isolated under /tmp/tlc-meta-* and cleaned up
automatically so the repository working tree stays spotless.
"""

from __future__ import annotations

import argparse
import glob
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Dict, List, Optional, Set


SPEC_DIR = Path(__file__).resolve().parent
REPO_ROOT = SPEC_DIR.parents[1]
SPEC_FILE = SPEC_DIR / "PacificATablet.tla"
CLUSTER_VERSION_SPEC = SPEC_DIR / "ClusterVersion.tla"
PLACEMENT_SPEC = SPEC_DIR / "PacificAPlacement.tla"
MEMBERSHIP_SPEC = SPEC_DIR / "MembershipRelocation.tla"

MEMBERSHIP_ACTIONS = [
    "TickClock",
    "RefreshQuorumLease",
    "ElectLeader",
    "StartVoterRelocation",
    "CommitNewVoterConfig",
    "MarkDrain",
    "EvacuateDrainingPrimary",
    "EvacuateDrainingSecondary",
    "RetireDonor",
    "RemoveStorageNode",
]

MEMBERSHIP_RECOVERY_ACTIONS = [
    "RecStartForwardReloc",
    "RecApplyMembership",
    "RecCrashLeaderChange",
    "RecFinalizeJoint",
    "RecStartReverseReloc",
    "RecReplayStaleReloc",
    "RecRetryCompletedReloc",
    "RecMixedVersionReject",
    "RecPlanStaleHealthBatch",
    "RecTwoPhaseRemoveCatalog",
    "RecApplyStaleHealthBatch",
    "RecFinalizeTombstoneLearner",
    "RecRetryCompletedRemove",
]

# Ghost variables of ClusterVersion.tla: written by actions, read only by invariants.
CLUSTER_VERSION_GHOSTS: Set[str] = {"misread", "downgraded"}

CLUSTER_VERSION_ACTIONS = [
    "Report",
    "Stop",
    "NoticeDown",
    "Swap",
    "Start",
    "Apply",
    "InstallSnapshot",
    "ProposeData",
    "ProposeRaise",
    "ProposeJoin",
]

AUDIT_IDENTIFIERS: Set[str] = {
    "auditVars",
    "primaryByEpoch",
    "ackedBySeq",
    "ackedBatches",
    "authLog",
    "globalSeriesRegistry",
    "everEvictedBatches",
    "strongReadWatermark",
    "fenceViolated",
    "prefixViolated",
    "seriesCorrupted",
    "readViolation",
    "prematureSourceDrop",
    "readMonoViolated",
    "AuditMaxAckedSeq",
    "AuditExpectedView",
    "AuditBatchView",
}

ALL_SPEC_ACTIONS = [
    "TickClock",
    "CpRefreshQuorumLease",
    "CpFailoverElection",
    "RenewTabletLeaseFromCurrentCp",
    "RenewTabletLeaseFromIsolatedOldCp",
    "BeginStrongRead",
    "FinishStrongRead",
    "SecondaryStrongRead",
    "QueryFailClosedCoverageGap",
    "ClientRetryWriteHit",
    "PrimaryPrepareWrite",
    "RejectStaleEpochMessage",
    "SecondaryBufferOutOfOrder",
    "SecondaryPersistWrite",
    "PrimaryCommitWrite",
    "SecondaryAdvanceCommit",
    "CompactLocalBlocks",
    "NodeCrash",
    "NodeRecover",
    "PermanentDiskLose",
    "ConfirmPermanentRangeLoss",
    "TabletFailoverPromoteSecondary",
    "TabletFailoverReuseRetained",
    "TabletReplaceFailedSecondary",
    "BackfillHistoricalSlice",
    "ReconcileStaleReplica",
    "RebuildDivergentAsLearner",
    "MigrationAddLearner",
    "MigrationInstallSnapshot",
    "MigrationCatchupTail",
    "MigrationRevokeSourceLease",
    "MigrationSwitchEpoch",
    "MigrationDropSource",
    "MigrationAbortPreSwitch",
    "PlannedReplaceSecondary",
    "CatchUpRetainedTail",
    "ReturnRetainedSecondary",
    "PlannedRevokePrimaryLease",
    "PlannedPrimaryHandoff",
    "PlannedPrimaryDepart",
    "InstallHandoffSecondary",
    "PlannedHandoffAbort",
]


@dataclass(frozen=True)
class PositiveSuiteEntry:
    name: str
    cfg_file: str
    description: str
    required_actions: List[str]
    spec: Path = SPEC_FILE


@dataclass(frozen=True)
class NegativeSuiteEntry:
    name: str
    cfg_file: str
    disabled_guard: str
    expected_invariant: str
    description: str
    spec: Path = SPEC_FILE


@dataclass(frozen=True)
class ProbeSuiteEntry:
    name: str
    cfg_file: str
    expected_invariant: str
    description: str
    spec: Path = SPEC_FILE


POSITIVE_MODELS: List[PositiveSuiteEntry] = [
    PositiveSuiteEntry(
        name="PacificACpLeaseRead",
        cfg_file="PacificACpLeaseRead.cfg",
        description=(
            "CP check-quorum lease, silence counted from the newest reported contact "
            "(H1), two-phase strong "
            "reads, fencing, roll-forward, clamped divergent prefix donation & "
            "rebuild (H2/DEF-1), and M1 SeriesDef"
        ),
        required_actions=[
            "TickClock",
            "CpRefreshQuorumLease",
            "CpFailoverElection",
            "RenewTabletLeaseFromCurrentCp",
            "RenewTabletLeaseFromIsolatedOldCp",
            "BeginStrongRead",
            "FinishStrongRead",
            "SecondaryStrongRead",
            "QueryFailClosedCoverageGap",
            "ClientRetryWriteHit",
            "PrimaryPrepareWrite",
            "RejectStaleEpochMessage",
            "SecondaryPersistWrite",
            "PrimaryCommitWrite",
            "SecondaryAdvanceCommit",
            "CompactLocalBlocks",
            "NodeCrash",
            "NodeRecover",
            "TabletFailoverPromoteSecondary",
            "TabletReplaceFailedSecondary",
            "BackfillHistoricalSlice",
            "ReconcileStaleReplica",
            "RebuildDivergentAsLearner",
        ],
    ),
    PositiveSuiteEntry(
        name="PacificADataPlaneIdem",
        cfg_file="PacificADataPlaneIdem.cfg",
        description=(
            "Multi-scope data plane, M3 out-of-order reorder buffer & (epoch, seq) "
            "LWW, M6/DEF-2 bounded retry_ledger cross-failover hit & FIFO eviction, "
            "clamped divergent donation & single DiskLost repair"
        ),
        required_actions=[
            "PrimaryPrepareWrite",
            "SecondaryBufferOutOfOrder",
            "SecondaryPersistWrite",
            "PrimaryCommitWrite",
            "SecondaryAdvanceCommit",
            "ClientRetryWriteHit",
            "CompactLocalBlocks",
            "PermanentDiskLose",
            "TabletFailoverPromoteSecondary",
            "TabletReplaceFailedSecondary",
            "BackfillHistoricalSlice",
            "RebuildDivergentAsLearner",
        ],
    ),
    PositiveSuiteEntry(
        name="PacificAMigrationRepair",
        cfg_file="PacificAMigrationRepair.cfg",
        description=(
            "5-step whole-tablet Learner migration with planned lease revoke & "
            "source GC barrier (D5), plus M2 NodeDown vs double DiskLost handling"
        ),
        required_actions=[
            "MigrationAddLearner",
            "MigrationInstallSnapshot",
            "MigrationCatchupTail",
            "MigrationRevokeSourceLease",
            "MigrationSwitchEpoch",
            "MigrationDropSource",
            "MigrationAbortPreSwitch",
            "NodeCrash",
            "NodeRecover",
            "PermanentDiskLose",
            "ConfirmPermanentRangeLoss",
            "QueryFailClosedCoverageGap",
            "BackfillHistoricalSlice",
        ],
    ),
    PositiveSuiteEntry(
        name="PacificAMultiGeneration",
        cfg_file="PacificAMultiGeneration.cfg",
        description="M2 multi-generation reads and durable copy before retained-source reuse",
        required_actions=["TabletFailoverReuseRetained", "CompactLocalBlocks", "BackfillHistoricalSlice"],
    ),
    PositiveSuiteEntry(
        name="PacificAInterimReplica",
        cfg_file="PacificAInterimReplica.cfg",
        description=(
            "Interim WAL replicas: crash and planned replacement by a secondary without "
            "history, donor catch-up with unacknowledged-tail drop, planned return at a new "
            "epoch, and planned primary handoff with lease revocation acknowledgement"
        ),
        required_actions=[
            "PrimaryCommitWrite",
            "NodeCrash",
            "NodeRecover",
            "TabletReplaceFailedSecondary",
            "TabletFailoverPromoteSecondary",
            "ReconcileStaleReplica",
            "BackfillHistoricalSlice",
            "PlannedReplaceSecondary",
            "CatchUpRetainedTail",
            "ReturnRetainedSecondary",
            "PlannedRevokePrimaryLease",
            "PlannedPrimaryHandoff",
            "PlannedPrimaryDepart",
            "InstallHandoffSecondary",
            "PlannedHandoffAbort",
        ],
    ),
    PositiveSuiteEntry(
        name="ClusterVersion",
        cfg_file="ClusterVersion.cfg",
        description=(
            "Rolling upgrade from build 1: reports from every member including a learner, "
            "a raise checked against the members, joins checked against the applied cluster "
            "version, and apply, snapshot and startup barriers"
        ),
        required_actions=CLUSTER_VERSION_ACTIONS,
        spec=CLUSTER_VERSION_SPEC,
    ),
    PositiveSuiteEntry(
        name="ClusterVersionDowngrade",
        cfg_file="ClusterVersionDowngrade.cfg",
        description="Every node on build 2 at cluster version 1, with rollbacks before and after a raise",
        required_actions=CLUSTER_VERSION_ACTIONS,
        spec=CLUSTER_VERSION_SPEC,
    ),
    PositiveSuiteEntry(
        name="PacificAPlacement",
        cfg_file="PacificAPlacement.cfg",
        description="Exhaust the two planned-departure schedules and check placement safety",
        required_actions=[],  # B1 and B2 separately require both complete paths.
        spec=PLACEMENT_SPEC,
    ),
    PositiveSuiteEntry(
        name="MembershipRelocation",
        cfg_file="MembershipRelocation.cfg",
        description=(
            "Online Raft voter relocation ({1,2,3}->joint->{2,3,4}) with dynamic joint check-quorum "
            "lease mutual exclusion and drained non-voter storage removal"
        ),
        required_actions=MEMBERSHIP_ACTIONS,
        spec=MEMBERSHIP_SPEC,
    ),
    PositiveSuiteEntry(
        name="MembershipRelocationRecovery",
        cfg_file="MembershipRelocationRecovery.cfg",
        description=(
            "Recoverable M1/M2 membership model: applied vs effective config, ABA generation CAS "
            "precondition (A->B->A), two-phase tombstone cleanup, stale health batch rejection, "
            "mixed-version rejection, and liveness for joint exit and learner removal"
        ),
        required_actions=MEMBERSHIP_RECOVERY_ACTIONS,
        spec=MEMBERSHIP_SPEC,
    ),
]

NEGATIVE_MODELS: List[NegativeSuiteEntry] = [
    NegativeSuiteEntry(
        name="Mut1_NoCheckQuorumSilence",
        cfg_file="Mut1_NoCheckQuorumSilence.cfg",
        disabled_guard="EnableCheckQuorumSilence = FALSE",
        expected_invariant="Inv10_LeaseMutualExclusion",
        description="H1: Short CP silence window allows overlapping primary read leases",
    ),
    NegativeSuiteEntry(
        name="Mut2_UncommittedVisibility",
        cfg_file="Mut2_UncommittedVisibility.cfg",
        disabled_guard="EnableCommittedOnlyVisibility = FALSE",
        expected_invariant="Inv8_CommittedOnlyVisibility",
        description="H2: ReadView exposes uncommitted local WAL/part entries > committedSeq",
    ),
    NegativeSuiteEntry(
        name="Mut3_MissingRepairSeriesDef",
        cfg_file="Mut3_MissingRepairSeriesDef.cfg",
        disabled_guard="EnableRepairSeriesDefs = FALSE",
        expected_invariant="Inv4_GlobalSeriesIdUniqueness",
        description="M1: Omitting SeriesDef for existing series creates orphan sample on Backfilling secondary",
    ),
    NegativeSuiteEntry(
        name="Mut4_NoSourceGcBarrier",
        cfg_file="Mut4_NoSourceGcBarrier.cfg",
        disabled_guard="EnableSourceGcBarrier = FALSE",
        expected_invariant="Inv7_MigrationSafetyAndScopeIsolation",
        description="D5.5: Reclaiming PendingGC source before dual-replica coverage verification",
    ),
    NegativeSuiteEntry(
        name="Mut5_NoReadPreReturnRecheck",
        cfg_file="Mut5_NoReadPreReturnRecheck.cfg",
        disabled_guard="EnableReadPreReturnRecheck = FALSE",
        expected_invariant="Inv5_ReadCompletenessFailClosed",
        description="D3/H1: Stalled strong read spanning lease expiry returns stale HTTP 200",
    ),
    NegativeSuiteEntry(
        name="Mut6_BrokenRetryLedgerSync",
        cfg_file="Mut6_BrokenRetryLedgerSync.cfg",
        disabled_guard="EnableRetryLedger = FALSE",
        expected_invariant="Inv6_CrossFailoverIdempotence",
        description="D6/M6/DEF-2: Broken retry_ledger sync allows duplicate commit across failover",
    ),
    NegativeSuiteEntry(
        name="Mut7_NoRetainedDonorBarrier",
        cfg_file="Mut7_NoRetainedDonorBarrier.cfg",
        disabled_guard="EnableRetainedDonorBarrier = FALSE",
        expected_invariant="Inv2_DualDiskDurabilityZeroLoss",
        description="Interim replicas: reclaiming the returning donor before the pair is dual covered",
    ),
    NegativeSuiteEntry(
        name="Mut8_NoReturnCatchUpCheck",
        cfg_file="Mut8_NoReturnCatchUpCheck.cfg",
        disabled_guard="EnableReturnCatchUpCheck = FALSE",
        expected_invariant="Inv2_DualDiskDurabilityZeroLoss",
        description="Interim replicas: returning a donor as a full secondary before it caught up",
    ),
    NegativeSuiteEntry(
        name="Mut9_NoPlannedRevokeAck",
        cfg_file="Mut9_NoPlannedRevokeAck.cfg",
        disabled_guard="EnablePlannedRevokeAck = FALSE",
        expected_invariant="Inv10_LeaseMutualExclusion",
        description="Planned handoff: promoting the secondary without the revocation acknowledgement",
    ),
    NegativeSuiteEntry(
        name="Mut10_NoElectionReports",
        cfg_file="Mut10_NoElectionReports.cfg",
        disabled_guard="EnableElectionReports = FALSE",
        expected_invariant="Inv10_LeaseMutualExclusion",
        description=(
            "Election reports: counting the silence from the new leader's own last contact "
            "ignores a voter the old leader counted later"
        ),
    ),
    NegativeSuiteEntry(
        name="MutV1_NoFormatGate",
        cfg_file="MutV1_NoFormatGate.cfg",
        disabled_guard="EnableFormatGate = FALSE",
        expected_invariant="FormatGate",
        description="Cluster version: writing the newest format of the build before the raise",
        spec=CLUSTER_VERSION_SPEC,
    ),
    NegativeSuiteEntry(
        name="MutV2_NoApplyBarrier",
        cfg_file="MutV2_NoApplyBarrier.cfg",
        disabled_guard="EnableApplyBarrier = FALSE",
        expected_invariant="NoMisread",
        description="Cluster version: applying past a raise beyond the build",
        spec=CLUSTER_VERSION_SPEC,
    ),
    NegativeSuiteEntry(
        name="MutV3_NoSnapshotCheck",
        cfg_file="MutV3_NoSnapshotCheck.cfg",
        disabled_guard="EnableSnapshotCheck = FALSE",
        expected_invariant="NoMisread",
        description="Cluster version: installing a snapshot the build cannot read",
        spec=CLUSTER_VERSION_SPEC,
    ),
    NegativeSuiteEntry(
        name="MutV4_NoStartupCheck",
        cfg_file="MutV4_NoStartupCheck.cfg",
        disabled_guard="EnableStartupCheck = FALSE",
        expected_invariant="NoMisread",
        description="Cluster version: starting a rolled-back build on a raised disk",
        spec=CLUSTER_VERSION_SPEC,
    ),
    NegativeSuiteEntry(
        name="MutV5_NoLearnerReports",
        cfg_file="MutV5_NoLearnerReports.cfg",
        disabled_guard="EnableLearnerReports = FALSE",
        expected_invariant="RaiseCoversMembers",
        description="Cluster version: a raise that ignores learners",
        spec=CLUSTER_VERSION_SPEC,
    ),
    NegativeSuiteEntry(
        name="MutV6_NoMembershipCheck",
        cfg_file="MutV6_NoMembershipCheck.cfg",
        disabled_guard="EnableMembershipCheck = FALSE",
        expected_invariant="RaiseCoversMembers",
        description="Cluster version: applying a raise checked before a learner joined",
        spec=CLUSTER_VERSION_SPEC,
    ),
    NegativeSuiteEntry(
        name="MutV7_NoJoinCheck",
        cfg_file="MutV7_NoJoinCheck.cfg",
        disabled_guard="EnableJoinCheck = FALSE",
        expected_invariant="RaiseCoversMembers",
        description="Cluster version: a node of the previous build joining after the raise",
        spec=CLUSTER_VERSION_SPEC,
    ),
    NegativeSuiteEntry(
        name="MutV8_NoJoinOrder",
        cfg_file="MutV8_NoJoinOrder.cfg",
        disabled_guard="EnableJoinOrder = FALSE",
        expected_invariant="RaiseCoversMembers",
        description="Cluster version: a join checked by a proposer that has not applied a raise",
        spec=CLUSTER_VERSION_SPEC,
    ),
    NegativeSuiteEntry(
        name="MutM1_StaticVoterQuorum",
        cfg_file="MutM1_StaticVoterQuorum.cfg",
        disabled_guard="EnableDynamicVoters = FALSE",
        expected_invariant="InvLeaseMutualExclusion",
        description="Membership relocation: static GenesisVoters check-quorum allows dual active leases",
        spec=MEMBERSHIP_SPEC,
    ),
    NegativeSuiteEntry(
        name="MutM2_NoElectionSilence",
        cfg_file="MutM2_NoElectionSilence.cfg",
        disabled_guard="EnableElectionSilence = FALSE",
        expected_invariant="InvLeaseMutualExclusion",
        description="Membership relocation: omitting election silence allows overlapping leases",
        spec=MEMBERSHIP_SPEC,
    ),
    NegativeSuiteEntry(
        name="MutM3_RemoveActiveVoter",
        cfg_file="MutM3_RemoveActiveVoter.cfg",
        disabled_guard="EnableNonVoterRemoveGuard = FALSE",
        expected_invariant="InvQuorumAlwaysIntact",
        description="Membership relocation: removing an active Raft voter breaks quorum membership",
        spec=MEMBERSHIP_SPEC,
    ),
    NegativeSuiteEntry(
        name="MutM4_RemoveUndrainedNode",
        cfg_file="MutM4_RemoveUndrainedNode.cfg",
        disabled_guard="EnableDrainedRemoveGuard = FALSE",
        expected_invariant="InvRemovedNodeHoldsNoData",
        description="Membership relocation: removing an undrained node leaves data or donor orphaned",
        spec=MEMBERSHIP_SPEC,
    ),
    NegativeSuiteEntry(
        name="MutM5_NoCasPrecondition",
        cfg_file="MutM5_NoCasPrecondition.cfg",
        disabled_guard="EnableCasPrecondition = FALSE",
        expected_invariant="InvStaleRequestNeverChangesConfig",
        description="Membership recovery: disabling (M0, A) CAS lets delayed A->B->A request mutate voters",
        spec=MEMBERSHIP_SPEC,
    ),
    NegativeSuiteEntry(
        name="MutM6_NoRecoveryReconcile",
        cfg_file="MutM6_NoRecoveryReconcile.cfg",
        disabled_guard="EnableRecoveryReconcile = FALSE",
        expected_invariant="TemporalProperties",
        description="Membership recovery: disabling reconciler violates joint exit / tombstone cleanup liveness",
        spec=MEMBERSHIP_SPEC,
    ),
    NegativeSuiteEntry(
        name="MutM7_NoHealthTombstoneGuard",
        cfg_file="MutM7_NoHealthTombstoneGuard.cfg",
        disabled_guard="EnableHealthTombstoneGuard = FALSE",
        expected_invariant="InvTombstoneNeverResurrected",
        description="Membership recovery: disabling health CAS/tombstone guard lets stale batch resurrect node",
        spec=MEMBERSHIP_SPEC,
    ),
]

PROBES: List[ProbeSuiteEntry] = [
    ProbeSuiteEntry(
        name="ProbeV1_CompleteUpgrade",
        cfg_file="ProbeV1_CompleteUpgrade.cfg",
        expected_invariant="ProbeNoCompleteUpgrade",
        description="A learner joins, every node upgrades, the version is raised and new commands apply",
        spec=CLUSTER_VERSION_SPEC,
    ),
    ProbeSuiteEntry(
        name="ProbeV2_Rollback",
        cfg_file="ProbeV2_Rollback.cfg",
        expected_invariant="ProbeNoRollback",
        description="A node rolls back before the raise and applies the log again",
        spec=CLUSTER_VERSION_SPEC,
    ),
    ProbeSuiteEntry(
        name="ProbeB1_RetainedReturn",
        cfg_file="ProbeB1_RetainedReturn.cfg",
        expected_invariant="ProbeNoRetainedReturn",
        description="After a planned leader departure the donor catches up and returns",
        spec=PLACEMENT_SPEC,
    ),
    ProbeSuiteEntry(
        name="ProbeB2_RestoredPrimary",
        cfg_file="ProbeB2_RestoredPrimary.cfg",
        expected_invariant="ProbeNoRestoredPrimary",
        description="After dual coverage the former primary is rebuilt and promoted back",
        spec=PLACEMENT_SPEC,
    ),
    ProbeSuiteEntry(
        name="ProbeM1_VoterRelocated",
        cfg_file="ProbeM1_VoterRelocated.cfg",
        expected_invariant="ProbeNoVoterRelocated",
        description="Voter 1 relocates to learner 4 via joint consensus and 4 leads with active lease",
        spec=MEMBERSHIP_SPEC,
    ),
    ProbeSuiteEntry(
        name="ProbeM2_LearnerRemoved",
        cfg_file="ProbeM2_LearnerRemoved.cfg",
        expected_invariant="ProbeNoLearnerRemoved",
        description="Learner 4 drains, evacuates all replicas/donors, and is cleanly removed",
        spec=MEMBERSHIP_SPEC,
    ),
]


@dataclass
class ModelRunResult:
    name: str
    kind: str
    cfg_file: str
    exit_code: int
    passed: bool
    states_generated: int
    distinct_states: int
    states_left_on_queue: int
    search_depth: int
    wall_time_sec: float
    tlc_reported_time: str
    violated_invariant: Optional[str] = None
    expected_invariant: Optional[str] = None
    trace_length: Optional[int] = None
    action_totals: Dict[str, int] = field(default_factory=dict)


STATES_RE = re.compile(
    r"([\d,]+)\s+states generated,\s+([\d,]+)\s+distinct states found,\s+([\d,]+)\s+states left on queue\."
)
DEPTH_RE = re.compile(r"The depth of the complete state graph search is\s+(\d+)\.")
FINISHED_RE = re.compile(r"Finished in\s+(.+?)\s+at\s+\(")
INV_VIOLATED_RE = re.compile(r"Error:\s+Invariant\s+([A-Za-z0-9_]+)\s+is violated\.")
PROP_VIOLATED_RE = re.compile(
    r"Error:\s+Temporal propert(?:ies were|y\s+\S+\s+was)\s+violated\."
)
STATE_TRACE_RE = re.compile(r"^State\s+(\d+):", re.MULTILINE)
COVERAGE_ACT_RE = re.compile(
    r"^<([A-Z][A-Za-z0-9_]+)\s+line\s+\d+[^>]*>:\s*(\d+):(\d+)", re.MULTILINE
)
IDENT_TOKEN_RE = re.compile(r"\b[A-Za-z_][A-Za-z0-9_]*\b")


def strip_tla_comments(src: str) -> str:
    no_block = re.sub(r"\(\*.*?\*\)", "", src, flags=re.DOTALL)
    lines = [re.sub(r"\\\*.*$", "", line) for line in no_block.splitlines()]
    return "\n".join(lines)


def verify_zero_audit_leakage(spec_path: Path) -> None:
    """Verify statically that ghost/audit variables never leak into protocol guards or updates."""
    raw = spec_path.read_text(encoding="utf-8")

    # 1. Pure Protocol Helpers section must contain ZERO audit identifiers.
    p_start = raw.find("(* Pure Protocol Helpers")
    p_end = raw.find("(* Pure Ghost / Audit Helpers")
    if p_start < 0 or p_end < 0 or p_end <= p_start:
        raise AssertionError("Missing Pure Protocol Helpers / Pure Ghost Helpers section markers!")
    proto_helpers_clean = strip_tla_comments(raw[p_start:p_end])
    leaked_in_helpers = sorted(
        set(IDENT_TOKEN_RE.findall(proto_helpers_clean)) & (AUDIT_IDENTIFIERS | {"ReplicaBatchIds"})
    )
    if leaked_in_helpers:
        raise AssertionError(
            f"Ghost/audit identifiers leaked into Pure Protocol Helpers: {leaked_in_helpers}"
        )

    # 2. Actions section (between Control Plane actions and Complete Next-State Relation):
    #    Every audit identifier or audit-tainted LET symbol may ONLY appear in:
    #      - UNCHANGED <<...>>
    #      - audit-tainted LET bindings
    #      - <auditVar>' = <rhs> primed ghost assignments
    #    NEVER in `IF <cond> THEN`, enabling guards, or `<protocolVar>' = <rhs>`.
    a_start = raw.find("(* 1. Control Plane")
    a_end = raw.find("(* Complete Next-State Relation")
    if a_start < 0 or a_end < 0 or a_end <= a_start:
        raise AssertionError("Missing Actions / Complete Next-State Relation section markers!")
    actions_clean = strip_tla_comments(raw[a_start:a_end])

    # Split into top-level operator definitions
    op_chunks = re.split(r"\n(?=[A-Z][A-Za-z0-9_]*(?:\([^)]*\))?\s*==)", "\n" + actions_clean)
    for chunk in op_chunks:
        chunk = chunk.strip()
        if not chunk:
            continue
        header_m = re.match(r"^([A-Z][A-Za-z0-9_]*)", chunk)
        op_name = header_m.group(1) if header_m else "<unknown>"

        # Collect tainted local LET names (fixed-point propagation from AUDIT_IDENTIFIERS)
        tainted: Set[str] = set(AUDIT_IDENTIFIERS)
        let_defs = re.findall(
            r"\b([a-z][A-Za-z0-9_]*)\s*==\s*(.*?)(?=\n\s*[a-z][A-Za-z0-9_]*\s*==|\n\s*IN\b)",
            chunk,
            flags=re.DOTALL,
        )
        changed = True
        while changed:
            changed = False
            for lhs, rhs in let_defs:
                rhs_tokens = set(IDENT_TOKEN_RE.findall(rhs))
                if (rhs_tokens & tainted) and lhs not in tainted:
                    tainted.add(lhs)
                    changed = True

        # Check all IF <cond> THEN conditions
        for if_m in re.finditer(r"\bIF\b(.*?)\bTHEN\b", chunk, flags=re.DOTALL):
            cond_tokens = set(IDENT_TOKEN_RE.findall(if_m.group(1)))
            bad = sorted(cond_tokens & tainted)
            if bad:
                raise AssertionError(
                    f"Action {op_name} leaks audit/ghost symbols {bad} into IF condition!"
                )

        # Strip LET ... IN blocks' definitions and UNCHANGED <<...>> blocks, then inspect
        # remaining conjunction clauses (`/\ ...`).
        no_unchanged = re.sub(r"UNCHANGED\s*<<.*?>>", "UNCHANGED_OK", chunk, flags=re.DOTALL)
        no_unchanged = re.sub(r"UNCHANGED\s+vars\b", "UNCHANGED_OK", no_unchanged)
        # Check every primed assignment `<var>' = <expr>`
        for pm in re.finditer(
            r"\b([A-Za-z_][A-Za-z0-9_]*)'\s*=\s*(.*?)(?=\n\s*/\\|\n\s*ELSE\b|\Z)",
            no_unchanged,
            flags=re.DOTALL,
        ):
            lhs_var = pm.group(1)
            rhs_expr = pm.group(2)
            if lhs_var not in AUDIT_IDENTIFIERS:
                bad = sorted(set(IDENT_TOKEN_RE.findall(rhs_expr)) & tainted)
                if bad:
                    raise AssertionError(
                        f"Action {op_name} leaks audit/ghost symbols {bad} into protocol assignment `{lhs_var}'`!"
                    )

        # Check line-by-line enabling guards outside LET definitions and primed assignments
        in_let = False
        in_primed_audit = False
        for line in no_unchanged.splitlines()[1:]:
            s = line.strip()
            if not s:
                continue
            if re.search(r"\bLET\b", s):
                in_let = True
            if in_let:
                if re.match(r"^IN\b", s):
                    in_let = False
                    s = re.sub(r"^IN\b", "", s).strip()
                    if not s:
                        continue
                else:
                    continue

            prime_lhs = re.match(r"^(?:/\\\s*)?([A-Za-z_][A-Za-z0-9_]*)'\s*=", s)
            if prime_lhs:
                in_primed_audit = prime_lhs.group(1) in AUDIT_IDENTIFIERS
                continue
            if s.startswith("/\\") or s.startswith("ELSE") or s.startswith("THEN") or s == "UNCHANGED_OK":
                in_primed_audit = False
            if in_primed_audit:
                continue

            bad = sorted(set(IDENT_TOKEN_RE.findall(s)) & tainted)
            if bad:
                raise AssertionError(
                    f"Action {op_name} leaks audit/ghost symbols {bad} into protocol guard line: `{s}`"
                )


def strip_ghost_updates(src: str) -> str:
    """Remove `ghost' = [...]` and `ghost = [...]` updates, matching nested brackets."""
    out = []
    i = 0
    pattern = re.compile(r"\b(?:" + "|".join(sorted(CLUSTER_VERSION_GHOSTS)) + r")'?\s*=\s*\[")
    while True:
        m = pattern.search(src, i)
        if not m:
            out.append(src[i:])
            return "".join(out)
        out.append(src[i : m.start()])
        depth = 0
        j = m.end() - 1
        while j < len(src):
            if src[j] == "[":
                depth += 1
            elif src[j] == "]":
                depth -= 1
                if depth == 0:
                    break
            j += 1
        if depth != 0:
            raise AssertionError("Unbalanced ghost update in ClusterVersion.tla")
        out.append("GHOST_UPDATE")
        i = j + 1


def verify_cluster_version_ghosts(spec_path: Path) -> None:
    """Verify that ClusterVersion's ghost variables are only written by actions."""
    raw = strip_tla_comments(spec_path.read_text(encoding="utf-8"))
    start = raw.find("Init ==")
    end = raw.find("NoMisread ==")
    if start < 0 or end < 0 or end <= start:
        raise AssertionError("Missing Init / invariant markers in ClusterVersion.tla!")
    actions = strip_ghost_updates(raw[start:end])
    actions = re.sub(r"UNCHANGED\s*<<.*?>>", "UNCHANGED_OK", actions, flags=re.DOTALL)
    actions = re.sub(r"UNCHANGED\s+vars\b", "UNCHANGED_OK", actions)
    leaked = sorted(set(IDENT_TOKEN_RE.findall(actions)) & CLUSTER_VERSION_GHOSTS)
    if leaked:
        raise AssertionError(f"Ghost variables leaked into ClusterVersion actions: {leaked}")


def verify_placement_inputs() -> None:
    """Keep the placement schedule independent of audit state and all three runs in sync."""
    source = strip_tla_comments(PLACEMENT_SPEC.read_text(encoding="utf-8"))
    leaked = sorted(set(IDENT_TOKEN_RE.findall(source)) & AUDIT_IDENTIFIERS)
    if leaked:
        raise AssertionError(f"Audit variables referenced by the placement schedule: {leaked}")

    def config_tokens(path: Path) -> list[str]:
        return strip_tla_comments(path.read_text(encoding="utf-8")).split()

    safety = config_tokens(PLACEMENT_SPEC.with_suffix(".cfg"))
    if safety[-3:] != ["INVARIANTS", "AllCoreInvariants", "PlacementSafety"]:
        raise AssertionError("Placement safety must check core and placement invariants")
    if "FALSE" in safety:
        raise AssertionError("All placement protocol guards must remain enabled")
    for probe in PROBES:
        if probe.spec != PLACEMENT_SPEC:
            continue
        if config_tokens(SPEC_DIR / probe.cfg_file) != safety + [probe.expected_invariant]:
            raise AssertionError(f"{probe.name} must extend the placement safety config")


def resolve_java_bin() -> str:
    env_java = os.environ.get("JAVA_BIN")
    if env_java:
        p = Path(env_java)
        if p.is_file() and os.access(p, os.X_OK):
            return str(p)
        raise FileNotFoundError(f"JAVA_BIN is set but not executable: {env_java}")

    brew_candidates = sorted(
        glob.glob(
            "/opt/homebrew/Cellar/openjdk/*/libexec/openjdk.jdk/Contents/Home/bin/java"
        ),
        reverse=True,
    )
    for cand in brew_candidates:
        if os.path.isfile(cand) and os.access(cand, os.X_OK):
            return cand

    path_java = shutil.which("java")
    if path_java:
        return path_java

    raise FileNotFoundError(
        "Unable to locate `java`. Set JAVA_BIN or install OpenJDK."
    )


def resolve_tla2tools_jar() -> str:
    env_jar = os.environ.get("TLA2TOOLS_JAR")
    if env_jar:
        p = Path(env_jar)
        if p.is_file():
            return str(p)
        raise FileNotFoundError(f"TLA2TOOLS_JAR does not exist: {env_jar}")

    default_jar = REPO_ROOT / ".cache" / "tla2tools.jar"
    if default_jar.is_file():
        return str(default_jar)

    raise FileNotFoundError(
        f"Unable to locate tla2tools.jar at {default_jar}. Set TLA2TOOLS_JAR."
    )


def run_single_tlc(
    java_bin: str,
    jar_path: str,
    cfg_path: Path,
    with_coverage: bool,
    spec: Path = SPEC_FILE,
) -> tuple[int, str, float]:
    with tempfile.TemporaryDirectory(
        prefix=f"tlc-meta-{cfg_path.stem}-", dir="/tmp"
    ) as metadir:
        cmd = [
            java_bin,
            "-XX:+UseParallelGC",
            "-Xmx2g",
            "-cp",
            jar_path,
            "tlc2.TLC",
            "-workers",
            "1",
            "-noGenerateSpecTE",
            "-cleanup",
            "-metadir",
            metadir,
        ]
        if with_coverage:
            cmd.extend(["-coverage", "1"])
        cmd.extend(["-config", str(cfg_path), str(spec)])

        t0 = time.monotonic()
        proc = subprocess.run(
            cmd,
            cwd=str(SPEC_DIR),
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            check=False,
        )
        elapsed = time.monotonic() - t0
        return proc.returncode, proc.stdout, elapsed


def parse_common_metrics(output: str) -> tuple[int, int, int, int, str]:
    states_matches = list(STATES_RE.finditer(output))
    if not states_matches:
        raise AssertionError(
            f"Could not parse state counts from TLC output:\n{output[-1500:]}"
        )
    last_m = states_matches[-1]
    generated = int(last_m.group(1).replace(",", ""))
    distinct = int(last_m.group(2).replace(",", ""))
    left_on_queue = int(last_m.group(3).replace(",", ""))

    depth_m = DEPTH_RE.search(output)
    depth = int(depth_m.group(1)) if depth_m else 0

    fin_m = FINISHED_RE.search(output)
    tlc_time = fin_m.group(1) if fin_m else "unknown"
    return generated, distinct, left_on_queue, depth, tlc_time


def parse_action_totals(output: str) -> Dict[str, int]:
    totals: Dict[str, int] = {}
    for m in COVERAGE_ACT_RE.finditer(output):
        act_name = m.group(1)
        total_firings = int(m.group(3))
        totals[act_name] = total_firings
    return totals


def verify_ledger_lookup_antivacuity(java_bin: str, jar_path: str) -> None:
    """Prove directly in /tmp that hardcoding LedgerLookup := 0 violates Inv6."""
    with tempfile.TemporaryDirectory(prefix="tlc-ledger-antivac-", dir="/tmp") as tmp:
        tp = Path(tmp)
        for fname in ("PacificACommon.tla", "PacificATablet.tla", "PacificADataPlaneIdem.cfg"):
            shutil.copy2(SPEC_DIR / fname, tp / fname)
        common_src = (tp / "PacificACommon.tla").read_text(encoding="utf-8")
        target = (
            "LedgerLookup(ledger, bId) ==\n"
            "    LET idxs == {i \\in 1..Len(ledger) : ledger[i].batchId = bId}\n"
            "    IN IF idxs = {} THEN 0\n"
            "       ELSE ledger[SetMin(idxs)].seq"
        )
        mutated = common_src.replace(target, "LedgerLookup(ledger, bId) == 0")
        if mutated == common_src:
            raise AssertionError("Could not locate LedgerLookup definition for anti-vacuity check!")
        (tp / "PacificACommon.tla").write_text(mutated, encoding="utf-8")
        proc = subprocess.run(
            [
                java_bin,
                "-XX:+UseParallelGC",
                "-Xmx2g",
                "-cp",
                jar_path,
                "tlc2.TLC",
                "-workers",
                "1",
                "-noGenerateSpecTE",
                "-cleanup",
                "-metadir",
                str(tp / "meta"),
                "-config",
                str(tp / "PacificADataPlaneIdem.cfg"),
                str(tp / "PacificATablet.tla"),
            ],
            cwd=str(tp),
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            check=False,
        )
        inv_m = INV_VIOLATED_RE.search(proc.stdout)
        violated = inv_m.group(1) if inv_m else None
        if proc.returncode == 0 or violated != "Inv6_CrossFailoverIdempotence":
            raise AssertionError(
                f"LedgerLookup := 0 anti-vacuity check failed (rc={proc.returncode}, violated={violated})!"
            )


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Run Hourwing M1-G2 TLA+/TLC exhaustive & mutation verification suite."
    )
    parser.add_argument(
        "--placement-only",
        action="store_true",
        help="Run only the placement safety schedule and probes B1 and B2.",
    )
    parser.add_argument(
        "--membership-only",
        action="store_true",
        help="Run only the MembershipRelocation model, its mutations, and probes M1/M2.",
    )
    parser.add_argument(
        "--json-out",
        type=Path,
        default=None,
        help="Optional path to write structured JSON verification receipt.",
    )
    args = parser.parse_args()

    positives, mutations, probes = POSITIVE_MODELS, NEGATIVE_MODELS, PROBES
    modules = [SPEC_FILE, CLUSTER_VERSION_SPEC, PLACEMENT_SPEC, MEMBERSHIP_SPEC]
    if args.placement_only:
        positives = [entry for entry in positives if entry.spec == PLACEMENT_SPEC]
        mutations = []
        probes = [entry for entry in probes if entry.spec == PLACEMENT_SPEC]
        modules = [SPEC_FILE, PLACEMENT_SPEC]
    elif args.membership_only:
        positives = [entry for entry in positives if entry.spec == MEMBERSHIP_SPEC]
        mutations = [entry for entry in mutations if entry.spec == MEMBERSHIP_SPEC]
        probes = [entry for entry in probes if entry.spec == MEMBERSHIP_SPEC]
        modules = [MEMBERSHIP_SPEC]

    java_bin = resolve_java_bin()
    jar_path = resolve_tla2tools_jar()

    print(f"[M1-G2 TLC] Java binary : {java_bin}")
    print(f"[M1-G2 TLC] TLC jar     : {jar_path}")
    print("[M1-G2 TLC] Spec modules:", *modules)
    if not args.membership_only:
        verify_zero_audit_leakage(SPEC_FILE)
        if not args.placement_only:
            verify_cluster_version_ghosts(CLUSTER_VERSION_SPEC)
        verify_placement_inputs()
        print("[M1-G2 TLC] Static checks passed for audit isolation and placement configs")
        if not args.placement_only:
            verify_ledger_lookup_antivacuity(java_bin, jar_path)
            print(
                "[M1-G2 TLC] Anti-vacuity: PASS (hardcoding LedgerLookup := 0 immediately violates Inv6)"
            )
    print("=" * 78)

    results: List[ModelRunResult] = []
    if args.placement_only:
        all_actions = []
    elif args.membership_only:
        all_actions = list(MEMBERSHIP_ACTIONS) + list(MEMBERSHIP_RECOVERY_ACTIONS)
    else:
        all_actions = (
            ALL_SPEC_ACTIONS
            + CLUSTER_VERSION_ACTIONS
            + MEMBERSHIP_ACTIONS
            + MEMBERSHIP_RECOVERY_ACTIONS
        )
    suite_action_totals: Dict[str, int] = {a: 0 for a in all_actions}
    suite_start = time.monotonic()

    # 1. Execute all positive exhaustive BFS configurations
    for entry in positives:
        cfg_path = SPEC_DIR / entry.cfg_file
        print(f"[POSITIVE] Running {entry.name} ({entry.cfg_file}) ...", flush=True)
        rc, out, wall_sec = run_single_tlc(
            java_bin, jar_path, cfg_path, with_coverage=True, spec=entry.spec
        )
        generated, distinct, queue_left, depth, tlc_time = parse_common_metrics(out)
        act_totals = parse_action_totals(out)

        if rc != 0:
            print(out[-3000:], file=sys.stderr)
            raise AssertionError(
                f"Positive config {entry.name} failed with exit code {rc}!"
            )
        if "Model checking completed. No error has been found." not in out:
            print(out[-3000:], file=sys.stderr)
            raise AssertionError(
                f"Positive config {entry.name} missing success banner!"
            )
        if "Error:" in out:
            print(out[-3000:], file=sys.stderr)
            raise AssertionError(
                f"Positive config {entry.name} reported unexpected Error!"
            )
        if queue_left != 0:
            raise AssertionError(
                f"Positive config {entry.name} did not exhaust BFS queue (left={queue_left})!"
            )

        missing_req = [
            a for a in entry.required_actions if act_totals.get(a, 0) <= 0
        ]
        if missing_req:
            raise AssertionError(
                f"Positive config {entry.name} had zero trigger count for required actions: {missing_req}"
            )

        # A scheduled witness must never mask a dead action in the unrestricted suite.
        if entry.spec != PLACEMENT_SPEC:
            for a in all_actions:
                suite_action_totals[a] += act_totals.get(a, 0)

        res = ModelRunResult(
            name=entry.name,
            kind="positive_exhaustive_bfs",
            cfg_file=entry.cfg_file,
            exit_code=rc,
            passed=True,
            states_generated=generated,
            distinct_states=distinct,
            states_left_on_queue=queue_left,
            search_depth=depth,
            wall_time_sec=round(wall_sec, 2),
            tlc_reported_time=tlc_time,
            action_totals=act_totals,
        )
        results.append(res)
        retry_hits = act_totals.get("ClientRetryWriteHit", 0)
        print(
            f"  -> PASS | generated={generated:,} | distinct={distinct:,} | "
            f"depth={depth} | retry_hits={retry_hits:,} | time={wall_sec:.2f}s ({tlc_time})"
        )

    never_fired = [a for a, cnt in suite_action_totals.items() if cnt <= 0]
    if never_fired:
        raise AssertionError(
            f"Suite-wide dead actions detected (0 firings across all positive configs): {never_fired}"
        )
    if not args.placement_only and not args.membership_only and suite_action_totals["ClientRetryWriteHit"] <= 0:
        raise AssertionError("ClientRetryWriteHit had 0 firings across positive suite!")

    print("-" * 78)

    # 2. Execute all negative mutation configurations
    for mut in mutations:
        cfg_path = SPEC_DIR / mut.cfg_file
        print(
            f"[MUTATION] Running {mut.name} ({mut.disabled_guard}) -> expecting {mut.expected_invariant} ...",
            flush=True,
        )
        rc, out, wall_sec = run_single_tlc(
            java_bin, jar_path, cfg_path, with_coverage=False, spec=mut.spec
        )
        generated, distinct, queue_left, depth, tlc_time = parse_common_metrics(out)
        inv_m = INV_VIOLATED_RE.search(out)
        if inv_m:
            violated = inv_m.group(1)
        elif PROP_VIOLATED_RE.search(out):
            violated = "TemporalProperties"
        else:
            violated = None
        trace_states = [int(m.group(1)) for m in STATE_TRACE_RE.finditer(out)]
        trace_len = max(trace_states) if trace_states else None

        if rc == 0 or violated is None:
            print(out[-3000:], file=sys.stderr)
            raise AssertionError(
                f"Mutation {mut.name} unexpectedly PASSED without violating {mut.expected_invariant}!"
            )
        if violated != mut.expected_invariant:
            print(out[-3000:], file=sys.stderr)
            raise AssertionError(
                f"Mutation {mut.name} violated {violated}, expected {mut.expected_invariant}!"
            )

        res = ModelRunResult(
            name=mut.name,
            kind="negative_mutation",
            cfg_file=mut.cfg_file,
            exit_code=rc,
            passed=True,
            states_generated=generated,
            distinct_states=distinct,
            states_left_on_queue=queue_left,
            search_depth=depth,
            wall_time_sec=round(wall_sec, 2),
            tlc_reported_time=tlc_time,
            violated_invariant=violated,
            expected_invariant=mut.expected_invariant,
            trace_length=trace_len,
        )
        results.append(res)
        print(
            f"  -> CAUGHT {violated} | trace_len={trace_len} | "
            f"generated={generated:,} | distinct={distinct:,} | time={wall_sec:.2f}s"
        )

    print("-" * 78)

    # 3. Execute all reachability probes: each must reach its intended end state.
    for probe in probes:
        cfg_path = SPEC_DIR / probe.cfg_file
        print(f"[PROBE] Running {probe.name} -> expecting {probe.expected_invariant} ...", flush=True)
        rc, out, wall_sec = run_single_tlc(
            java_bin, jar_path, cfg_path, with_coverage=False, spec=probe.spec
        )
        generated, distinct, queue_left, depth, tlc_time = parse_common_metrics(out)
        inv_m = INV_VIOLATED_RE.search(out)
        if inv_m:
            violated = inv_m.group(1)
        elif PROP_VIOLATED_RE.search(out):
            violated = "TemporalProperties"
        else:
            violated = None
        trace_states = [int(m.group(1)) for m in STATE_TRACE_RE.finditer(out)]
        trace_len = max(trace_states) if trace_states else None
        if rc == 0 or violated != probe.expected_invariant:
            print(out[-3000:], file=sys.stderr)
            raise AssertionError(
                f"Probe {probe.name} did not reach its end state (violated={violated})!"
            )
        results.append(
            ModelRunResult(
                name=probe.name,
                kind="reachability_probe",
                cfg_file=probe.cfg_file,
                exit_code=rc,
                passed=True,
                states_generated=generated,
                distinct_states=distinct,
                states_left_on_queue=queue_left,
                search_depth=depth,
                wall_time_sec=round(wall_sec, 2),
                tlc_reported_time=tlc_time,
                violated_invariant=violated,
                expected_invariant=probe.expected_invariant,
                trace_length=trace_len,
            )
        )
        print(f"  -> REACHED in {trace_len} states | distinct={distinct:,} | time={wall_sec:.2f}s")

    # 4. Verify specs/tla cleanliness (no leftover states/, *.dot, *_TTrace_*, MC_out*)
    leftover = [
        p.name
        for p in SPEC_DIR.iterdir()
        if p.name == "states"
        or p.suffix in {".dot", ".bin"}
        or "_TTrace_" in p.name
        or p.name.startswith("MC")
    ]
    if leftover:
        raise AssertionError(
            f"Leftover TLC artifacts found in {SPEC_DIR}: {leftover}"
        )

    total_wall = round(time.monotonic() - suite_start, 2)
    summary = {
        "gate": "M1-G2-placement-only" if args.placement_only else "M1-G2",
        "spec_modules": [str(module.relative_to(REPO_ROOT)) for module in modules],
        "java_bin": java_bin,
        "tla2tools_jar": str(Path(jar_path).relative_to(REPO_ROOT))
        if Path(jar_path).is_relative_to(REPO_ROOT)
        else jar_path,
        "workers": 1,
        "audit_isolation_verified": True,
        "all_passed": True,
        "total_wall_time_sec": total_wall,
        "positive_totals": {
            "models": len(positives),
            "states_generated": sum(
                r.states_generated for r in results if r.kind == "positive_exhaustive_bfs"
            ),
            "distinct_states": sum(
                r.distinct_states for r in results if r.kind == "positive_exhaustive_bfs"
            ),
            "suite_action_totals": suite_action_totals,
        },
        "negative_mutations_caught": len(mutations),
        "reachability_probes_reached": len(probes),
        "models": [asdict(r) for r in results],
    }

    if args.json_out is not None:
        args.json_out.parent.mkdir(parents=True, exist_ok=True)
        args.json_out.write_text(
            json.dumps(summary, indent=2, ensure_ascii=False) + "\n",
            encoding="utf-8",
        )
        print(f"[M1-G2 TLC] Wrote JSON verification receipt to {args.json_out}")

    print("=" * 78)
    print(
        f"[M1-G2 TLC] ALL {len(positives)} POSITIVE EXHAUSTIVE BFS MODELS & "
        f"{len(mutations)} NEGATIVE MUTATIONS PASSED, {len(probes)} PROBES REACHED "
        f"in {total_wall:.2f}s."
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())

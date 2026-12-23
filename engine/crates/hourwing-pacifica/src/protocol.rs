// SPDX-License-Identifier: Apache-2.0
//! Wire protocol messages (`PacificAMessage`), client/router batched RPC envelopes,
//! two-phase strong-read requests, and deterministic payload digest helpers (M1-G4).

use hourwing_tablet_contract::{
    encode_canonical_label_bytes, protocol_digest, BackfillSourceState, CanonicalLabel,
    ContractError, CoverageMilestone, Epoch, ExportedRetryLedgerEntry, LineageHistory,
    LogicalSliceChunk, LogicalSliceHeader, LogicalSliceSelector, MonoInstant, NodeId,
    NodeReplicateBatch, NodeReplicateOutcome, OriginSeq, ReadWatermark, RejoinDisposition, Result,
    RevokeLeaseAck, SampleValue, ScopeGroupId, ScopeId, SeqRange, SeriesDef, SeriesId, SlotId,
    SubBatchId, SubBatchReceipt, TabletId, TabletRegistration, TabletRole, TabletSeq, TimeRange,
};
use std::collections::BTreeMap;

/// New D11 `HW*` wire protocol magic for Sans-IO PacificA tablet messages.
pub const PACIFICA_WIRE_MAGIC: &[u8; 8] = b"HWPACIF1";
/// Wire protocol version for M1-G4 PacificA messages.
pub const PACIFICA_PROTOCOL_VERSION: u32 = 1;

/// HTTP-equivalent status code returned only after dual-disk persistence in the current epoch (D2, D6).
pub const STATUS_WRITE_COMMITTED_NO_CONTENT: u16 = 204;
/// HTTP-equivalent status code returned for a complete, lease-verified strong read (D3, D7).
pub const STATUS_READ_OK: u16 = 200;
/// HTTP-equivalent status code returned on bad request / payload digest mismatch.
pub const STATUS_BAD_REQUEST: u16 = 400;
/// HTTP-equivalent status code returned on epoch fence / role conflict.
pub const STATUS_CONFLICT: u16 = 409;
/// HTTP-equivalent status code returned when a range is confirmed permanently lost (M2).
pub const STATUS_PERMANENT_DATA_LOSS: u16 = 410;
/// HTTP-equivalent status code returned on retryable unavailability, lease expiry, or temporary gap (D3, D7, M2).
pub const STATUS_SERVICE_UNAVAILABLE: u16 = 503;

/// Maps a [`ContractError`] to its deterministic HTTP-equivalent status code.
pub const fn status_for_contract_error(err: &ContractError) -> u16 {
    match err {
        ContractError::InvalidArgument(_)
        | ContractError::SlotOutOfRange { .. }
        | ContractError::InvalidSeriesId(_)
        | ContractError::PayloadDigestMismatch(_)
        | ContractError::CorruptFormat(_)
        | ContractError::UnsupportedFormat { .. } => STATUS_BAD_REQUEST,
        ContractError::StaleEpoch { .. }
        | ContractError::RoleMismatch { .. }
        | ContractError::NonContiguousTabletSeq { .. }
        | ContractError::DivergentReplicaRequiresRebuild { .. } => STATUS_CONFLICT,
        ContractError::CoverageGap(gap) => match gap.disposition {
            hourwing_tablet_contract::GapDisposition::PermanentDataLoss { .. } => {
                STATUS_PERMANENT_DATA_LOSS
            }
            hourwing_tablet_contract::GapDisposition::RepairInProgressCanFallback { .. }
            | hourwing_tablet_contract::GapDisposition::PeerTemporarilyOffline { .. } => {
                STATUS_SERVICE_UNAVAILABLE
            }
        },
        ContractError::SeriesDefinitionConflict { .. }
        | ContractError::UnknownSeriesId { .. }
        | ContractError::ReadWatermarkNotReached { .. }
        | ContractError::ControlPlaneLeaderLeaseExpired
        | ContractError::ControlPlaneSilenceWindowActive { .. }
        | ContractError::OldPrimaryLeaseStillActive { .. }
        | ContractError::ReadLeaseUnavailable { .. }
        | ContractError::ReadLeaseExpiredDuringExecution { .. }
        | ContractError::LeaseRevoked { .. }
        | ContractError::CrossScopePartViolation(_)
        | ContractError::SliceIntegrityMismatch(_)
        | ContractError::UnknownTablet(_)
        | ContractError::StorageIo(_) => STATUS_SERVICE_UNAVAILABLE,
    }
}

/// Client/router sample series inside a per-tablet write sub-batch before primary `SeriesId` allocation.
#[derive(Clone, Debug, PartialEq)]
pub struct ClientSampleSeries {
    pub slot: SlotId,
    pub canonical_labels: Vec<CanonicalLabel>,
    pub samples: Vec<(i64, SampleValue)>,
}

impl ClientSampleSeries {
    pub fn encode_for_digest(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.slot.0.to_le_bytes());
        let label_bytes = encode_canonical_label_bytes(&self.canonical_labels);
        out.extend_from_slice(&(label_bytes.len() as u64).to_le_bytes());
        out.extend_from_slice(&label_bytes);
        out.extend_from_slice(&(self.samples.len() as u64).to_le_bytes());
        for (ts, val) in &self.samples {
            out.extend_from_slice(&ts.to_le_bytes());
            encode_sample_value_for_digest(out, val);
        }
    }
}

/// Bit-exact sample encoding for `PROTOCOL_DOMAIN` SHA-256 digests (`-0.0`, NaN payloads, histograms).
pub fn encode_sample_value_for_digest(out: &mut Vec<u8>, value: &SampleValue) {
    use hourwing_tablet_contract::HistogramCounts;
    match value {
        SampleValue::Float(v) => {
            out.push(0u8);
            out.extend_from_slice(&v.to_bits().to_le_bytes());
        }
        SampleValue::Histogram(h) => {
            out.push(1u8);
            out.extend_from_slice(&h.schema.to_le_bytes());
            out.extend_from_slice(&h.zero_threshold.to_bits().to_le_bytes());
            out.extend_from_slice(&h.sum.to_bits().to_le_bytes());
            out.push(h.reset_hint as u8);
            out.extend_from_slice(&(h.positive_spans.len() as u64).to_le_bytes());
            for sp in &h.positive_spans {
                out.extend_from_slice(&sp.offset.to_le_bytes());
                out.extend_from_slice(&sp.length.to_le_bytes());
            }
            out.extend_from_slice(&(h.negative_spans.len() as u64).to_le_bytes());
            for sp in &h.negative_spans {
                out.extend_from_slice(&sp.offset.to_le_bytes());
                out.extend_from_slice(&sp.length.to_le_bytes());
            }
            out.extend_from_slice(&(h.custom_values.len() as u64).to_le_bytes());
            for &cv in &h.custom_values {
                out.extend_from_slice(&cv.to_bits().to_le_bytes());
            }
            match &h.counts {
                HistogramCounts::Integer {
                    count,
                    zero_count,
                    positive_deltas,
                    negative_deltas,
                } => {
                    out.push(0u8);
                    out.extend_from_slice(&count.to_le_bytes());
                    out.extend_from_slice(&zero_count.to_le_bytes());
                    out.extend_from_slice(&(positive_deltas.len() as u64).to_le_bytes());
                    for &d in positive_deltas {
                        out.extend_from_slice(&d.to_le_bytes());
                    }
                    out.extend_from_slice(&(negative_deltas.len() as u64).to_le_bytes());
                    for &d in negative_deltas {
                        out.extend_from_slice(&d.to_le_bytes());
                    }
                }
                HistogramCounts::Float {
                    count,
                    zero_count,
                    positive_counts,
                    negative_counts,
                } => {
                    out.push(1u8);
                    out.extend_from_slice(&count.to_bits().to_le_bytes());
                    out.extend_from_slice(&zero_count.to_bits().to_le_bytes());
                    out.extend_from_slice(&(positive_counts.len() as u64).to_le_bytes());
                    for &c in positive_counts {
                        out.extend_from_slice(&c.to_bits().to_le_bytes());
                    }
                    out.extend_from_slice(&(negative_counts.len() as u64).to_le_bytes());
                    for &c in negative_counts {
                        out.extend_from_slice(&c.to_bits().to_le_bytes());
                    }
                }
            }
        }
    }
}

/// Computes the deterministic `PROTOCOL_DOMAIN` SHA-256 payload digest for a client sub-batch (D6, D11).
pub fn compute_sub_batch_payload_sha256(
    tablet_id: TabletId,
    scope_id: ScopeId,
    series: &[ClientSampleSeries],
) -> [u8; 32] {
    let mut buf = Vec::new();
    buf.extend_from_slice(&tablet_id.0.to_le_bytes());
    buf.extend_from_slice(&scope_id.0.to_le_bytes());
    buf.extend_from_slice(&(series.len() as u64).to_le_bytes());
    for s in series {
        s.encode_for_digest(&mut buf);
    }
    protocol_digest(b"client-tablet-sub-batch", &buf)
}

/// One per-tablet write sub-batch inside a node-coalesced [`RouterWriteRequest`] (D6, D12, H3).
#[derive(Clone, Debug, PartialEq)]
pub struct ClientTabletSubBatch {
    pub tablet_id: TabletId,
    pub epoch: Epoch,
    pub scope_id: ScopeId,
    pub sub_batch_id: SubBatchId,
    pub payload_sha256: [u8; 32],
    pub series: Vec<ClientSampleSeries>,
}

impl ClientTabletSubBatch {
    /// Builds a sub-batch with an authenticated `PROTOCOL_DOMAIN` `payload_sha256`.
    pub fn new_authenticated(
        tablet_id: TabletId,
        epoch: Epoch,
        scope_id: ScopeId,
        sub_batch_id: SubBatchId,
        series: Vec<ClientSampleSeries>,
    ) -> Self {
        let payload_sha256 = compute_sub_batch_payload_sha256(tablet_id, scope_id, &series);
        Self {
            tablet_id,
            epoch,
            scope_id,
            sub_batch_id,
            payload_sha256,
            series,
        }
    }
}

/// Node-coalesced write RPC from stateless router / client to a primary host node (D6, D12, H3).
#[derive(Clone, Debug, PartialEq)]
pub struct RouterWriteRequest {
    pub request_id: u64,
    pub client_id: u64,
    pub sub_batches: Vec<ClientTabletSubBatch>,
}

/// Per-tablet outcome inside [`RouterWriteResponse`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TabletSubBatchAck {
    pub tablet_id: TabletId,
    pub scope_id: ScopeId,
    pub sub_batch_id: SubBatchId,
    pub status_code: u16,
    pub receipt: Option<SubBatchReceipt>,
    pub deduplicated_from_ledger: bool,
    pub error: Option<ContractError>,
}

/// Coalesced write receipt returned to router / client only once all valid sub-batches
/// have been persisted on BOTH primary and secondary in the active epoch (D2, D6).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RouterWriteResponse {
    pub request_id: u64,
    pub client_id: u64,
    /// HTTP 204 iff every sub-batch succeeded (`status_code == 204`), else error status (5xx/4xx).
    pub overall_status: u16,
    pub results: Vec<TabletSubBatchAck>,
}

/// Target mode for strong-consistent reads (D3, D7).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StrongReadTarget {
    /// Default strong-consistent read served by Primary under two-phase `MonotonicReadLease` check (D3, H1).
    PrimaryLease,
    /// Offloaded strong-consistent read served by Secondary when `committed_seq >= min_visible_seq`
    /// and local logical coverage over `query_range` has no gaps (D7).
    SecondaryOffload { min_visible_seq: TabletSeq },
}

/// Strong-consistent read request for a tablet and `ScopeId` over `query_range` (D3, D7, H1).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StrongReadRequest {
    pub read_id: u64,
    pub client_id: u64,
    pub scope_group: ScopeGroupId,
    pub tablet_id: TabletId,
    pub epoch: Epoch,
    pub scope_id: ScopeId,
    pub query_range: TimeRange,
    pub min_visible_seq: Option<TabletSeq>,
    pub target: StrongReadTarget,
    /// When `true`, pauses after Phase 1 (`BeginStrongRead`) until explicitly resumed so tests and
    /// simulations can inject execution stalls across lease expiration or revocation (H1 / Mut5).
    pub pause_before_return: bool,
}

/// One LWW-resolved point returned by a strong-consistent read.
#[derive(Clone, Debug, PartialEq)]
pub struct ResolvedSeriesPoint {
    pub canonical_labels: Vec<CanonicalLabel>,
    pub series_id: SeriesId,
    pub timestamp_ms: i64,
    pub value: SampleValue,
    pub origin: OriginSeq,
}

/// Strong-consistent read response (`200` on complete read, fail-closed error on lease/gap failure).
#[derive(Clone, Debug, PartialEq)]
pub struct StrongReadResponse {
    pub read_id: u64,
    pub client_id: u64,
    pub tablet_id: TabletId,
    pub scope_id: ScopeId,
    pub status_code: u16,
    pub served_by: NodeId,
    pub watermark: Option<ReadWatermark>,
    pub series_defs: Vec<SeriesDef>,
    pub points: Vec<ResolvedSeriesPoint>,
    pub error: Option<ContractError>,
}

/// Per-tablet summary carried in [`NodeHeartbeatRequest`] from storage node to control plane (D1, D3, D8).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReplicaHeartbeatReport {
    pub scope_group: ScopeGroupId,
    pub tablet_id: TabletId,
    pub role: TabletRole,
    pub fenced_epoch: Epoch,
    pub installed_epoch: Epoch,
    pub durable_seq: TabletSeq,
    pub committed_seq: TabletSeq,
    pub fully_caught_up: bool,
    pub pending_seq_ranges: Vec<SeqRange>,
    pub pending_time_ranges: Vec<TimeRange>,
    pub covered_time_ranges: Vec<TimeRange>,
    pub max_local_by_slot: BTreeMap<SlotId, u64>,
    pub lineage: LineageHistory,
}

/// 1-second periodic memory-only heartbeat from storage node to control-plane Raft Leader (D1, D3).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NodeHeartbeatRequest {
    pub heartbeat_seq: u64,
    /// Captured on the sender's local monotonic `Clock` BEFORE transmitting the heartbeat (D3 / Contract §10.1).
    pub sent_at: MonoInstant,
    pub tablets: Vec<ReplicaHeartbeatReport>,
}

/// Per-tablet primary read lease grant/renewal inside [`NodeHeartbeatResponse`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TabletLeaseRenewal {
    pub tablet_id: TabletId,
    pub epoch: Epoch,
    pub heartbeat_sent_at: MonoInstant,
    pub cp_leader_lease_valid: bool,
}

/// Control-plane Leader heartbeat reply renewing monotonic read leases for active primaries (D3, H1).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NodeHeartbeatResponse {
    pub heartbeat_seq: u64,
    pub cp_term: u64,
    pub cp_leader_lease_valid: bool,
    pub renewals: Vec<TabletLeaseRenewal>,
}

/// Successful snapshot returned by `ControlPromotePrimaryAck` / `ControlReconfigureIncumbentAck`
/// so the control plane can enroll a `BackfillingSecondary` without reading node internals directly.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PrimaryPromotionSnapshot {
    pub committed_seq: TabletSeq,
    pub durable_seq: TabletSeq,
    pub max_local_by_slot: BTreeMap<SlotId, u64>,
    pub portable_retry_ledger: Vec<ExportedRetryLedgerEntry>,
    pub historical_time_range: Option<TimeRange>,
    pub lineage: LineageHistory,
}

/// Complete Sans-IO wire protocol message enum for M1-G4 PacificA data plane & control plane.
#[derive(Clone, Debug)]
pub enum PacificAMessage {
    // --- Client / Stateless Router Data Plane ---
    RouterWriteReq(RouterWriteRequest),
    RouterWriteResp(RouterWriteResponse),
    StrongReadReq(StrongReadRequest),
    StrongReadResp(StrongReadResponse),

    // --- Primary <-> Secondary / Learner Replication Stream ---
    ReplicateBatch {
        rpc_id: u64,
        batch: NodeReplicateBatch,
    },
    ReplicateBatchAck {
        rpc_id: u64,
        outcome: NodeReplicateOutcome,
    },
    CommitWatermarkHeartbeat {
        tablet_id: TabletId,
        epoch: Epoch,
        committed_seq: TabletSeq,
    },

    // --- Logical Slice Repair & D5 Learner Snapshot Transfer ---
    PullLogicalSliceReq {
        pull_id: u64,
        is_learner_snapshot: bool,
        selector: LogicalSliceSelector,
    },
    PullLogicalSliceResp {
        pull_id: u64,
        tablet_id: TabletId,
        is_learner_snapshot: bool,
        result: Result<(LogicalSliceHeader, Vec<LogicalSliceChunk>)>,
    },

    // --- Control-Plane Raft Check-Quorum Heartbeats ---
    CpQuorumPing {
        cp_term: u64,
        ping_seq: u64,
        sent_at: MonoInstant,
    },
    CpQuorumAck {
        cp_term: u64,
        ping_seq: u64,
        sent_at: MonoInstant,
    },

    // --- Storage Node <-> Control-Plane Coordination ---
    NodeHeartbeatReq(NodeHeartbeatRequest),
    NodeHeartbeatResp(NodeHeartbeatResponse),
    CoverageMilestoneMsg(CoverageMilestone),

    ControlFenceReq {
        command_id: u64,
        cp_term: u64,
        tablet_id: TabletId,
        min_epoch: Epoch,
    },
    ControlFenceResp {
        command_id: u64,
        tablet_id: TabletId,
        result: Result<Epoch>,
    },

    ControlPromotePrimaryReq {
        command_id: u64,
        cp_term: u64,
        tablet_id: TabletId,
        new_epoch: Epoch,
        secondary: Option<NodeId>,
        secondary_is_backfilling: bool,
    },
    ControlPromotePrimaryResp {
        command_id: u64,
        tablet_id: TabletId,
        new_epoch: Epoch,
        result: Result<PrimaryPromotionSnapshot>,
    },

    ControlReconfigureIncumbentReq {
        command_id: u64,
        cp_term: u64,
        tablet_id: TabletId,
        new_epoch: Epoch,
        expected_role: TabletRole,
        peer: Option<NodeId>,
        peer_is_backfilling: bool,
        learner: Option<NodeId>,
    },
    ControlReconfigureIncumbentResp {
        command_id: u64,
        tablet_id: TabletId,
        new_epoch: Epoch,
        result: Result<PrimaryPromotionSnapshot>,
    },

    ControlAttachPeerNotice {
        cp_term: u64,
        tablet_id: TabletId,
        epoch: Epoch,
        secondary: Option<NodeId>,
        secondary_is_backfilling: bool,
        learner: Option<NodeId>,
        learner_snapshot_cut: Option<TabletSeq>,
    },

    ControlEnrollReplicaReq {
        command_id: u64,
        cp_term: u64,
        registration: TabletRegistration,
        portable_retry_ledger: Vec<ExportedRetryLedgerEntry>,
        primary_node: NodeId,
        preferred_donor: Option<NodeId>,
        initial_source_state: Option<BackfillSourceState>,
    },
    ControlEnrollReplicaResp {
        command_id: u64,
        tablet_id: TabletId,
        epoch: Epoch,
        result: Result<()>,
    },

    ControlPromoteLearnerReq {
        command_id: u64,
        cp_term: u64,
        tablet_id: TabletId,
        learner_epoch: Epoch,
        promote_to_primary_epoch: Option<Epoch>,
        secondary: Option<NodeId>,
        secondary_is_backfilling: bool,
    },
    ControlPromoteLearnerResp {
        command_id: u64,
        tablet_id: TabletId,
        final_epoch: Epoch,
        result: Result<TabletSeq>,
    },

    ControlRevokeLeaseReq {
        command_id: u64,
        cp_term: u64,
        tablet_id: TabletId,
        target_epoch: Epoch,
        revoke_read_lease: bool,
    },
    ControlRevokeLeaseResp {
        command_id: u64,
        ack: RevokeLeaseAck,
        frozen_durable_seq: TabletSeq,
        frozen_committed_seq: TabletSeq,
    },

    ControlRejoinDispositionReq {
        command_id: u64,
        cp_term: u64,
        tablet_id: TabletId,
        min_epoch: Epoch,
        max_target_epoch: Epoch,
        disposition: RejoinDisposition,
    },
    ControlRejoinDispositionResp {
        command_id: u64,
        tablet_id: TabletId,
        result: Result<()>,
    },

    ControlDropReplicaReq {
        command_id: u64,
        cp_term: u64,
        tablet_id: TabletId,
        max_target_epoch: Epoch,
    },
    ControlDropReplicaResp {
        command_id: u64,
        tablet_id: TabletId,
        result: Result<()>,
    },

    ControlUpdateBackfillSource {
        cp_term: u64,
        tablet_id: TabletId,
        source_state: BackfillSourceState,
        preferred_donor: Option<NodeId>,
    },
}

// SPDX-License-Identifier: Apache-2.0
//! Structured error and failure-mode codes for the M1-G1 Tablet Engine contract.

use crate::coverage::CoverageGap;
use crate::ids::{Epoch, ScopeId, SeriesId, SlotId, SlotRange, SubBatchId, TabletId, TabletSeq};
use std::fmt;

/// Result alias for [`ContractError`].
pub type Result<T> = std::result::Result<T, ContractError>;

/// Details of a retry-ledger payload SHA-256 mismatch (`ContractError::PayloadDigestMismatch`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PayloadDigestMismatchError {
    pub scope_id: ScopeId,
    pub sub_batch_id: SubBatchId,
    pub expected_sha256: [u8; 32],
    pub actual_sha256: [u8; 32],
}

/// Details of a logical-slice SHA-256 verification failure (`ContractError::SliceIntegrityMismatch`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SliceIntegrityMismatchError {
    pub tablet_id: TabletId,
    pub expected_sha256: [u8; 32],
    pub actual_sha256: [u8; 32],
}

/// Explicit, fail-closed errors across replication, fencing, visibility, coverage, and storage.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ContractError {
    /// Identifier or configuration parameter violates structural preconditions.
    InvalidArgument(&'static str),
    /// Slot ID exceeds `0..4096` or falls outside the tablet's owned [`SlotRange`].
    SlotOutOfRange { slot: SlotId, expected: SlotRange },
    /// `SeriesId` has `local == 0` or invalid `slot >= 4096`.
    InvalidSeriesId(u64),
    /// Request, replication frame, or lease carries an epoch older than `fenced_epoch`.
    StaleEpoch {
        tablet_id: TabletId,
        request_epoch: Epoch,
        fenced_epoch: Epoch,
    },
    /// Active operation requires a specific installed role (e.g., `Primary` or `Secondary`).
    RoleMismatch {
        tablet_id: TabletId,
        expected: &'static str,
        actual: &'static str,
    },
    /// Data frame sequence number is not contiguous with `durable_seq + 1`.
    NonContiguousTabletSeq {
        tablet_id: TabletId,
        expected_next: TabletSeq,
        actual: TabletSeq,
    },
    /// Same `(scope_id, sub_batch_id)` replayed within the retry ledger window with a different payload digest.
    PayloadDigestMismatch(Box<PayloadDigestMismatchError>),
    /// Duplicate `SeriesDef` maps an existing `SeriesId` to different `(scope_id, canonical_labels)`
    /// or binds an already-assigned `(scope_id, canonical_labels)` to a second `SeriesId` (fail-closed corruption).
    SeriesDefinitionConflict {
        series_id: SeriesId,
        reason: &'static str,
    },
    /// Sample references a `SeriesId` without a prior durable or inline `SeriesDef` (M1 fail-closed).
    UnknownSeriesId {
        tablet_id: TabletId,
        scope_id: ScopeId,
        series_id: SeriesId,
    },
    /// Query hits unbackfilled logical history with no healthy peer fallback (fail-closed D7/D8/M2).
    CoverageGap(Box<CoverageGap>),
    /// Replica's `committed_seq` has not yet reached the query's `min_visible_seq`.
    ReadWatermarkNotReached {
        tablet_id: TabletId,
        committed_seq: TabletSeq,
        required_seq: TabletSeq,
    },
    /// Control-plane Raft Leader does not hold a valid check-quorum leader lease (H1).
    ControlPlaneLeaderLeaseExpired,
    /// Control-plane Leader has not yet completed its post-election silence window `T_election + T_lease` (D3/H1).
    ControlPlaneSilenceWindowActive { now_ns: u64, ready_at_ns: u64 },
    /// Planned primary handoff requires either `RevokeLeaseAck` or natural expiration of the old lease (H1).
    OldPrimaryLeaseStillActive {
        tablet_id: TabletId,
        safe_after_ns: u64,
    },
    /// Primary monotonic read lease has not been granted or already expired before read start.
    ReadLeaseUnavailable { tablet_id: TabletId, epoch: Epoch },
    /// Primary monotonic read lease expired while the read was executing (caught by pre-return recheck, H1).
    ReadLeaseExpiredDuringExecution {
        tablet_id: TabletId,
        epoch: Epoch,
        expired_at_ns: u64,
        checked_at_ns: u64,
    },
    /// Primary read lease was explicitly revoked for a planned switch or step-down.
    LeaseRevoked {
        tablet_id: TabletId,
        revoked_epoch: Epoch,
    },
    /// Divergent replica cannot be promoted or patched in place; full Learner rebuild is required (H2).
    DivergentReplicaRequiresRebuild {
        tablet_id: TabletId,
        reason: &'static str,
    },
    /// Part metadata violates L0 ascending-scope isolation or L1+ single-scope boundary (H4 / §5.1).
    CrossScopePartViolation(&'static str),
    /// Logical slice `content_sha256` failed full-field cryptographic verification (DEF-5).
    SliceIntegrityMismatch(Box<SliceIntegrityMismatchError>),
    /// Binary header, magic, reserved bits, length, or CRC32C/SHA-256 verification failed.
    CorruptFormat(&'static str),
    /// Checksum-valid on-disk header or frame uses a format version or kind unsupported by this build.
    UnsupportedFormat {
        format: &'static str,
        found: u32,
    },
    /// Target tablet is not registered on this node pool.
    UnknownTablet(TabletId),
    /// Underlying fail-stop filesystem session encountered an I/O or sync error.
    StorageIo(String),
}

impl fmt::Display for ContractError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidArgument(msg) => write!(f, "invalid argument: {msg}"),
            Self::SlotOutOfRange { slot, expected } => write!(
                f,
                "slot {} outside tablet range [{}..={}]",
                slot.0, expected.start, expected.end_inclusive
            ),
            Self::InvalidSeriesId(raw) => write!(f, "invalid series_id {raw:#018x}"),
            Self::StaleEpoch {
                tablet_id,
                request_epoch,
                fenced_epoch,
            } => write!(
                f,
                "stale epoch {} on tablet {} (fenced_epoch = {})",
                request_epoch.0, tablet_id.0, fenced_epoch.0
            ),
            Self::RoleMismatch {
                tablet_id,
                expected,
                actual,
            } => write!(
                f,
                "tablet {} role mismatch: expected {expected}, actual {actual}",
                tablet_id.0
            ),
            Self::NonContiguousTabletSeq {
                tablet_id,
                expected_next,
                actual,
            } => write!(
                f,
                "non-contiguous tablet_seq on tablet {}: expected {}, got {}",
                tablet_id.0, expected_next.0, actual.0
            ),
            Self::PayloadDigestMismatch(detail) => write!(
                f,
                "retry ledger payload digest mismatch for scope {} sub_batch {:032x}",
                detail.scope_id.0, detail.sub_batch_id.0
            ),
            Self::SeriesDefinitionConflict { series_id, reason } => write!(
                f,
                "series definition conflict for {:#018x}: {reason}",
                series_id.0
            ),
            Self::UnknownSeriesId {
                tablet_id,
                scope_id,
                series_id,
            } => write!(
                f,
                "unknown series_id {:#018x} on tablet {} scope {}",
                series_id.0, tablet_id.0, scope_id.0
            ),
            Self::CoverageGap(gap) => write!(
                f,
                "coverage gap on tablet {} (missing time ranges: {})",
                gap.tablet_id.0,
                gap.missing_time_ranges.len()
            ),
            Self::ReadWatermarkNotReached {
                tablet_id,
                committed_seq,
                required_seq,
            } => write!(
                f,
                "tablet {} committed_seq {} below required watermark {}",
                tablet_id.0, committed_seq.0, required_seq.0
            ),
            Self::ControlPlaneLeaderLeaseExpired => {
                write!(f, "control-plane leader does not hold check-quorum lease")
            }
            Self::ControlPlaneSilenceWindowActive { now_ns, ready_at_ns } => write!(
                f,
                "control-plane leader silence window active (now={now_ns}ns, ready_at={ready_at_ns}ns)"
            ),
            Self::OldPrimaryLeaseStillActive {
                tablet_id,
                safe_after_ns,
            } => write!(
                f,
                "tablet {} old primary lease still active until {safe_after_ns}ns",
                tablet_id.0
            ),
            Self::ReadLeaseUnavailable { tablet_id, epoch } => write!(
                f,
                "read lease unavailable on tablet {} epoch {}",
                tablet_id.0, epoch.0
            ),
            Self::ReadLeaseExpiredDuringExecution {
                tablet_id,
                epoch,
                expired_at_ns,
                checked_at_ns,
            } => write!(
                f,
                "read lease expired during execution on tablet {} epoch {} (expired_at={expired_at_ns}ns, checked_at={checked_at_ns}ns)",
                tablet_id.0, epoch.0
            ),
            Self::LeaseRevoked {
                tablet_id,
                revoked_epoch,
            } => write!(
                f,
                "read lease revoked on tablet {} at epoch {}",
                tablet_id.0, revoked_epoch.0
            ),
            Self::DivergentReplicaRequiresRebuild { tablet_id, reason } => write!(
                f,
                "divergent tablet {} replica requires full learner rebuild: {reason}",
                tablet_id.0
            ),
            Self::CrossScopePartViolation(msg) => write!(f, "part scope isolation violation: {msg}"),
            Self::SliceIntegrityMismatch(detail) => write!(
                f,
                "logical slice content_sha256 mismatch on tablet {}",
                detail.tablet_id.0
            ),
            Self::CorruptFormat(msg) => write!(f, "corrupt format: {msg}"),
            Self::UnsupportedFormat { format, found } => {
                write!(f, "unsupported {format}: {found}")
            }
            Self::UnknownTablet(id) => write!(f, "unknown tablet {}", id.0),
            Self::StorageIo(msg) => write!(f, "storage I/O error: {msg}"),
        }
    }
}

impl std::error::Error for ContractError {}

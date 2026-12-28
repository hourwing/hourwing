// SPDX-License-Identifier: Apache-2.0
//! Hourwing M1-G1 Tablet Engine authoritative contract, state validators, and sans-IO simulation boundary.
//!
//! See `docs/design-proposals/tablet-engine-contract.md` for the complete 10-item contract specification.

#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::unwrap_used))]

pub mod coverage;
pub mod engine;
pub mod entity_events;
pub mod entity_resolution;
pub mod equipment_history;
pub mod error;
pub mod fence;
pub mod format;
pub mod ids;
pub mod label_cache;
pub mod label_index;
pub mod lease;
pub mod parts;
pub mod retry_ledger;
pub mod series;

pub use coverage::{
    BackfillSourceState, CoverageCheck, CoverageGap, CoverageManifest, CoverageMilestone,
    GapDisposition, SeqRange, TimeRange,
};
pub use engine::{
    validate_exemplar_labels, CommittedReadView, LogicalSliceChunk, LogicalSliceHeader,
    LogicalSliceSelector, MemCommittedReadView, MemTabletEngine, NodeReplicateBatch,
    NodeReplicateOutcome, NodeWriteBatch, NodeWriteOutcome, SimGroupCommitStats, SimStepEngine,
    TabletEnrollment, TabletRegistration, TabletReplicateAck, TabletReplicateFrame,
    TabletStorageEngine, TabletWriteDurableAck, TabletWriteSubBatch, TimedExemplar, TimedSample,
    Transport, WireEnvelope, WriteExemplar, MAX_EXEMPLAR_LABEL_RUNES,
};
pub use error::{ContractError, PayloadDigestMismatchError, Result, SliceIntegrityMismatchError};
pub use fence::{
    decide_rejoin_disposition, evaluate_lineage, longest_common_prefix_watermark, DivergenceReason,
    EpochSeqSpan, LineageHistory, LineageVerdict, NodeWalCheckpointTracker, RejoinDisposition,
    TabletFenceState, TabletRole, WalSegmentSpan,
};
pub use format::{
    protocol_digest, ProtocolDigest, TabletWalHeader, TabletWalSegmentHeader, WalFrameKind,
    L0_PART_MAGIC, LEGACY_PART_MAGIC, MANIFEST_MAGIC, MAX_WAL_FRAME_PAYLOAD_BYTES, PART_MAGIC,
    PROTOCOL_DOMAIN, TABLET_WAL_HEADER_LEN, WAL_DEFINED_FLAGS_MASK, WAL_FLAG_COMPACT_FLOATS,
    WAL_FLAG_HAS_EXEMPLARS, WAL_FLAG_HAS_INLINE_SERIES_DEFS, WAL_MAGIC, WAL_SEGMENT_HEADER_LEN,
};
pub use hourwing_remote;
pub use hourwing_remote::histogram::{Histogram, HistogramCounts, ResetHint, Span};
pub use hourwing_remote::SampleValue;
pub use ids::{
    route_dedicated_slot, route_shared_slot, select_shared_macro_subset, Epoch, NodeId, OriginSeq,
    ReadWatermark, ScopeGroupId, ScopeId, SeriesId, SlotId, SlotRange, SubBatchId,
    SubBatchOrdinals, TabletId, TabletSeq, DEFAULT_MACRO_SEGMENTS, MAX_LOCAL_SERIES_ID,
    MAX_SLOT_ID, SLOTS_PER_GROUP, SLOTS_PER_MACRO_SEGMENT,
};
pub use label_index::{
    label_page_build_stats, label_page_query_stats, LabelIndexStats, LabelPageBuildStats,
    LabelPageQueryStats, LabelPlanCost, LabelTerm, PreparedLabelPage, ValuePredicate,
    ValueSelector, MAX_LABEL_RUNS,
};
pub use lease::{
    Clock, ControlPlaneEpochGate, LeaseTimingConfig, MonotonicReadLease, ReadExecutionTicket,
    RevokeLeaseAck, SimClock, DEFAULT_ELECTION_TIMEOUT_NS, DEFAULT_HEARTBEAT_INTERVAL_NS,
    DEFAULT_MAX_CLOCK_DRIFT_PPM, DEFAULT_T_DETECT_NS, DEFAULT_T_LEASE_NOMINAL_NS,
};
pub use parts::{
    evaluate_compaction, CompactionDecision, CompactionPolicy, L0PartMeta, L0ScopeSection,
    ScopeTier, SeriesIdBitmap, SeriesTimeBounds, SeriesTimeIndex, SingleScopePartMeta,
    SlotLocalBounds,
};
pub use retry_ledger::{
    ExportedRetryLedgerEntry, LedgerLookup, MonoInstant, MonoMillis, PreparedRetrySegment,
    RetryLedger, RetryLedgerConfig, RetryLedgerEntry, RetryLedgerKey, RetryLedgerPageBatch,
    RetryLedgerPagePlan, SubBatchReceipt, DEFAULT_RETRY_LEDGER_MAX_BYTES,
    DEFAULT_RETRY_LEDGER_MAX_ENTRIES, DEFAULT_RETRY_LEDGER_TTL_MS, RETRY_LEDGER_ENTRY_BYTES,
};
pub use series::{
    cmp_packed_canonical_labels, decode_packed_canonical_labels, encode_canonical_label_bytes,
    encode_canonical_label_bytes_into, fingerprint_packed_labels, validate_canonical_labels,
    CanonicalLabel, KnownSeriesVerifier, PrimarySeriesAllocator, ReplicaSeriesDirectory, SeriesDef,
    SeriesDefinitionsSnapshot,
};

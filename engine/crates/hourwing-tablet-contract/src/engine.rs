// SPDX-License-Identifier: Apache-2.0
//! Sans-IO `Transport`, `TabletStorageEngine`, synchronous `SimStepEngine`, and deterministic
//! in-memory reference engine `MemTabletEngine` (Contract Items 1, 2, 4, 6, 7, 10; DEF-1..DEF-5).

use crate::coverage::{CoverageManifest, CoverageMilestone, SeqRange, TimeRange};
use crate::error::{ContractError, Result, SliceIntegrityMismatchError};
use crate::fence::{NodeWalCheckpointTracker, TabletFenceState, TabletRole};
use crate::format::{protocol_digest, L0_PART_MAGIC, PART_MAGIC};
use crate::ids::{
    Epoch, NodeId, OriginSeq, ReadWatermark, ScopeGroupId, ScopeId, SeriesId, SlotId, SlotRange,
    SubBatchId, SubBatchOrdinals, TabletId, TabletSeq,
};
use crate::lease::Clock;
use crate::parts::{
    L0PartMeta, L0ScopeSection, SeriesIdBitmap, SeriesTimeBounds, SingleScopePartMeta,
};
use crate::retry_ledger::{
    ExportedRetryLedgerEntry, LedgerLookup, MonoInstant, RetryLedger, RetryLedgerConfig,
    RetryLedgerKey, SubBatchReceipt,
};
use crate::series::{CanonicalLabel, PrimarySeriesAllocator, ReplicaSeriesDirectory, SeriesDef};
use hourwing_remote::histogram::HistogramCounts;
use hourwing_remote::SampleValue;
use std::collections::BTreeMap;
use std::sync::Arc;

/// Sans-IO network envelope routed by deterministic seed simulators or production RPC adapters.
#[derive(Clone, Debug, PartialEq)]
pub struct WireEnvelope<M> {
    pub from: NodeId,
    pub to: NodeId,
    pub sent_at: MonoInstant,
    pub message: M,
}

/// Pure non-blocking message outbox boundary for sans-IO replication and control-plane state machines (D10 M5).
pub trait Transport<M>: Send {
    fn send(&mut self, to: NodeId, message: M) -> Result<()>;
}

/// Enrollment mode when registering a tablet replica on a node pool (DEF-3 / M1-G2).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TabletEnrollment {
    /// Fresh or caught-up replica (`Primary`, `Secondary`, or `Learner`).
    Standard { role: TabletRole },
    /// `Backfilling` secondary joining immediately after `backfill_cut_seq` while synchronously
    /// inheriting the primary's per-slot `max_local_by_slot` and portable retry ledger in the
    /// same registration (D2 rule 4, M1-G2 TLC refinement).
    BackfillingSecondary {
        backfill_cut_seq: TabletSeq,
        inherited_max_local_by_slot: BTreeMap<SlotId, u64>,
        inherited_retry_ledger: Vec<ExportedRetryLedgerEntry>,
    },
}

/// Complete registration descriptor passed to [`TabletStorageEngine::register_tablet`] (DEF-3).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TabletRegistration {
    pub scope_group: ScopeGroupId,
    pub tablet_id: TabletId,
    pub slot_range: SlotRange,
    pub epoch: Epoch,
    pub enrollment: TabletEnrollment,
    pub coverage: CoverageManifest,
}

impl TabletRegistration {
    pub fn standard(
        scope_group: ScopeGroupId,
        tablet_id: TabletId,
        slot_range: SlotRange,
        epoch: Epoch,
        role: TabletRole,
        coverage: CoverageManifest,
    ) -> Self {
        Self {
            scope_group,
            tablet_id,
            slot_range,
            epoch,
            enrollment: TabletEnrollment::Standard { role },
            coverage,
        }
    }

    pub fn backfilling_secondary(
        scope_group: ScopeGroupId,
        tablet_id: TabletId,
        slot_range: SlotRange,
        epoch: Epoch,
        backfill_cut_seq: TabletSeq,
        inherited_max_local_by_slot: BTreeMap<SlotId, u64>,
        coverage: CoverageManifest,
    ) -> Self {
        Self {
            scope_group,
            tablet_id,
            slot_range,
            epoch,
            enrollment: TabletEnrollment::BackfillingSecondary {
                backfill_cut_seq,
                inherited_max_local_by_slot,
                inherited_retry_ledger: Vec::new(),
            },
            coverage,
        }
    }

    /// Carries the primary's portable retry ledger into a backfilling registration, so a retry
    /// that reaches this replica after a later failover still finds its receipt.
    pub fn with_retry_ledger(mut self, entries: Vec<ExportedRetryLedgerEntry>) -> Self {
        if let TabletEnrollment::BackfillingSecondary {
            inherited_retry_ledger,
            ..
        } = &mut self.enrollment
        {
            *inherited_retry_ledger = entries;
        }
        self
    }
}

/// Maximum total Unicode scalar values across all exemplar label names and values (Prometheus rule).
pub const MAX_EXEMPLAR_LABEL_RUNES: usize = 128;

/// Validates canonical exemplar labels: non-empty names/values, strictly ascending unique names,
/// and total character count across all names and values `<= MAX_EXEMPLAR_LABEL_RUNES`.
pub fn validate_exemplar_labels(labels: &[CanonicalLabel]) -> Result<()> {
    let mut runes = 0usize;
    for (idx, label) in labels.iter().enumerate() {
        if label.name.is_empty() || label.value.is_empty() {
            return Err(ContractError::InvalidArgument(
                "exemplar label name and value must be non-empty",
            ));
        }
        if idx > 0 && labels[idx - 1].name >= label.name {
            return Err(ContractError::InvalidArgument(
                "exemplar labels must be strictly sorted by unique name",
            ));
        }
        runes = runes.saturating_add(label.name.chars().count() + label.value.chars().count());
        if runes > MAX_EXEMPLAR_LABEL_RUNES {
            return Err(ContractError::InvalidArgument(
                "exemplar labels exceed 128 runes",
            ));
        }
    }
    Ok(())
}

/// One validated exemplar attached to a series in a primary write sub-batch.
#[derive(Clone, Debug, PartialEq)]
pub struct WriteExemplar {
    pub series_id: SeriesId,
    pub timestamp_ms: i64,
    pub value: f64,
    pub labels: Vec<CanonicalLabel>,
}

/// One durable exemplar row carrying its cross-replica deterministic `OriginSeq`.
#[derive(Clone, Debug, PartialEq)]
pub struct TimedExemplar {
    pub series_id: SeriesId,
    pub timestamp_ms: i64,
    pub value: f64,
    pub labels: Vec<CanonicalLabel>,
    pub origin: OriginSeq,
}

impl TimedExemplar {
    /// Prometheus deterministic order within a series: timestamp, numeric value, labels.
    pub fn cmp_order(&self, other: &Self) -> std::cmp::Ordering {
        self.timestamp_ms
            .cmp(&other.timestamp_ms)
            .then_with(|| self.value.total_cmp(&other.value))
            .then_with(|| self.labels.cmp(&other.labels))
    }

    /// True when two exemplars represent the exact same point (ignoring `origin`).
    pub fn same_point(&self, other: &Self) -> bool {
        self.series_id == other.series_id
            && self.timestamp_ms == other.timestamp_ms
            && self.value.to_bits() == other.value.to_bits()
            && self.labels == other.labels
    }
}

/// One typed sample row carrying its cross-replica deterministic `OriginSeq` (Contract Item 4).
#[derive(Clone, Debug, PartialEq)]
pub struct TimedSample {
    pub series_id: SeriesId,
    pub timestamp_ms: i64,
    pub start_timestamp_ms: i64,
    pub value: SampleValue,
    pub origin: OriginSeq,
}

/// Primary-side per-tablet sub-batch inside a node-batched [`NodeWriteBatch`] (D6 / D12).
#[derive(Clone, Debug)]
pub struct TabletWriteSubBatch {
    pub tablet_id: TabletId,
    pub epoch: Epoch,
    pub scope_id: ScopeId,
    pub sub_batch_id: SubBatchId,
    pub payload_sha256: [u8; 32],
    /// Series definitions allocated by the primary in this sub-batch (or attached inline for a backfilling peer, M1).
    pub series_defs: Vec<SeriesDef>,
    /// Samples to persist; repeated `(SeriesId, timestamp_ms)` points are ordered by
    /// `origin.ordinal` ([`SubBatchOrdinals`]).
    pub samples: Vec<(SeriesId, i64, SampleValue)>,
    /// Durable exemplars to persist in the same WAL frame and parts (empty on non-exemplar writes).
    pub exemplars: Vec<WriteExemplar>,
}

/// Node-coalesced write request covering multiple tablets hosted on the same node in one group commit (D12 / H3).
#[derive(Clone, Debug)]
pub struct NodeWriteBatch {
    pub sub_batches: Vec<TabletWriteSubBatch>,
}

/// Per-tablet durable receipt after the node's shared WAL group commit completes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TabletWriteDurableAck {
    pub tablet_id: TabletId,
    pub receipt: SubBatchReceipt,
    pub deduplicated_from_ledger: bool,
}

/// Aggregated result of a [`NodeWriteBatch`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NodeWriteOutcome {
    pub results: Vec<Result<TabletWriteDurableAck>>,
    /// Number of physical/simulated shared-WAL `sync_data` calls performed (`<= 1` per node batch!).
    pub wal_sync_ops: u64,
}

/// One primary-to-secondary replication frame inside [`NodeReplicateBatch`] (D2 / D12 / M1).
#[derive(Clone, Debug)]
pub struct TabletReplicateFrame {
    pub tablet_id: TabletId,
    pub epoch: Epoch,
    pub tablet_seq: TabletSeq,
    pub scope_id: ScopeId,
    pub sub_batch_id: SubBatchId,
    pub payload_sha256: [u8; 32],
    /// Inline `SeriesDef`s attached for new series OR potentially unknown series while target is backfilling (M1).
    pub inline_series_defs: Vec<SeriesDef>,
    pub samples: Vec<TimedSample>,
    pub exemplars: Vec<TimedExemplar>,
    /// Piggybacked primary `committed_seq` watermark advancing secondary read visibility (D2 rule 5).
    pub piggybacked_committed_seq: TabletSeq,
}

/// Node-coalesced replication RPC carrying frames for multiple co-located secondary tablets (D12).
#[derive(Clone, Debug)]
pub struct NodeReplicateBatch {
    pub frames: Vec<TabletReplicateFrame>,
}

/// Secondary durable acknowledgment for one [`TabletReplicateFrame`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TabletReplicateAck {
    pub tablet_id: TabletId,
    pub epoch: Epoch,
    pub durable_seq: TabletSeq,
    pub visible_committed_seq: TabletSeq,
}

/// Aggregated outcome of applying a [`NodeReplicateBatch`] via one shared WAL group commit.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NodeReplicateOutcome {
    pub results: Vec<Result<TabletReplicateAck>>,
    pub wal_sync_ops: u64,
}

/// Logical range filter for streaming Learner snapshots and background historical backfill (Contract Item 6, D8).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogicalSliceSelector {
    pub scope_group: ScopeGroupId,
    pub tablet_id: TabletId,
    pub slot_range: SlotRange,
    /// Optional single-scope filter (`None` exports all scopes inside `tablet_id`).
    pub scope_filter: Option<ScopeId>,
    pub seq_range: SeqRange,
    pub time_range: TimeRange,
}

/// Authenticated header of an exported logical slice (`PROTOCOL_DOMAIN` full-field SHA-256 over chunks, DEF-4 & DEF-5).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogicalSliceHeader {
    pub selector: LogicalSliceSelector,
    pub source_epoch: Epoch,
    pub max_local_by_slot: BTreeMap<SlotId, u64>,
    /// Clock-independent portable retry-ledger entries carrying relative `age_ms` (never raw `MonoMillis`, DEF-4).
    pub retry_ledger_entries: Vec<ExportedRetryLedgerEntry>,
    pub chunk_count: u32,
    pub content_sha256: [u8; 32],
}

/// Self-contained logical data chunk carrying `SeriesDef`s and `OriginSeq`-tagged samples (D8).
#[derive(Clone, Debug)]
pub struct LogicalSliceChunk {
    pub scope_id: ScopeId,
    pub series_defs: Vec<SeriesDef>,
    pub samples: Vec<TimedSample>,
    pub exemplars: Vec<TimedExemplar>,
}

/// Read-only view fixed at a [`ReadWatermark`] (`visibility <= committed_seq`, Contract Item 2).
pub trait CommittedReadView {
    fn watermark(&self) -> ReadWatermark;
    fn scope_id(&self) -> ScopeId;
    /// Series definitions in `scope_id` whose `first_origin` is visible at `watermark()`.
    fn visible_series(&self) -> Vec<SeriesDef>;
    /// LWW-deduplicated visible samples `(timestamp_ms, SampleValue, OriginSeq)` in `[range.min_ts, range.max_ts]`
    /// sorted by ascending `timestamp_ms`.
    fn query_series_samples(
        &self,
        series_id: SeriesId,
        range: TimeRange,
    ) -> Result<Vec<TimedSample>>;
    /// Deduplicated visible exemplars in `[range.min_ts, range.max_ts]` sorted by Prometheus order.
    fn query_series_exemplars(
        &self,
        _series_id: SeriesId,
        _range: TimeRange,
    ) -> Result<Vec<TimedExemplar>> {
        Ok(Vec::new())
    }
}

/// Statistics emitted by one synchronous `sim_step_group_commit` tick.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SimGroupCommitStats {
    pub flushed_frames: usize,
    pub touched_tablets: usize,
    pub sync_ops: u64,
}

/// Synchronous simulation stepping hooks eliminating background OS threads & `Condvar`s (D10 M5).
pub trait SimStepEngine {
    /// Synchronously flushes queued shared-WAL frames in one simulated group commit.
    fn sim_step_group_commit(&mut self) -> Result<SimGroupCommitStats>;
    /// Synchronously seals active staging buffers for `tablet_id` (`None` = all tablets on node).
    fn sim_step_seal_head(&mut self, tablet_id: Option<TabletId>) -> Result<usize>;
    /// Synchronously writes multi-scope `HWTBL0P1` L0 parts and advances per-tablet `checkpoint_cut_seq`.
    fn sim_step_checkpoint_l0(&mut self) -> Result<Vec<L0PartMeta>>;
    /// Synchronously splits one `HWTBL0P1` L0 part into per-`scope_id` `HWPART01` L1 parts (H4 / §5.1).
    fn sim_step_compact_l0_to_l1(&mut self, l0_part_id: u64) -> Result<Vec<SingleScopePartMeta>>;
}

/// Unified Node-level Tablet Storage Engine boundary shared by Track 1 (Replication/Control) and Track 2 (Kernel).
pub trait TabletStorageEngine: SimStepEngine + Send {
    type ReadView: CommittedReadView;

    /// Enrolls a new local tablet replica (standard or `BackfillingSecondary` with inherited `max_local_by_slot`).
    fn register_tablet(&mut self, registration: TabletRegistration) -> Result<()>;

    /// Removes a migrated-out or divergent-reclaimed tablet, immediately releasing its WAL `checkpoint_cut_seq` constraint.
    fn remove_tablet(&mut self, tablet_id: TabletId) -> Result<()>;

    /// Persists and syncs `fenced_epoch = max(fenced_epoch, min_epoch)` before returning.
    fn fence_tablet(&mut self, tablet_id: TabletId, min_epoch: Epoch) -> Result<Epoch>;

    /// Transitions a replica into read-only historical donor mode [`TabletRole::RetainedSource`], optionally
    /// clamping all slice exports to `donor_clamp` for a DEF-1 divergent old replica until dual coverage recovers.
    fn mark_retained_source(
        &mut self,
        tablet_id: TabletId,
        donor_clamp: Option<ReadWatermark>,
    ) -> Result<()>;

    /// Graduates a fully caught-up `Learner` replica to voting `Secondary` in `epoch` (D5 step 4 / R3-DEF-2).
    fn promote_learner_to_secondary(&mut self, tablet_id: TabletId, epoch: Epoch) -> Result<()>;

    /// Advances `fenced_epoch` and `installed_epoch` to `new_epoch` on an incumbent `Primary` or `Secondary`
    /// surviving peer replacement, preserving its `allocator`, uncommitted tail, `lineage`, and parts (M1-G4).
    fn advance_incumbent_epoch(&mut self, tablet_id: TabletId, new_epoch: Epoch) -> Result<()>;

    /// Promotes a surviving `Secondary` replica to `Primary` in `new_epoch`, rolling forward `1..=durable_seq`
    /// (`committed_seq = durable_seq`) and restoring durable `SeriesDef`s into its `PrimarySeriesAllocator`.
    fn promote_to_primary(&mut self, tablet_id: TabletId, new_epoch: Epoch) -> Result<TabletSeq>;

    /// Exports active committed retry-ledger entries with clock-independent relative `age_ms` for
    /// `BackfillingSecondary` enrollment handshakes (M1-G2 `Mut6` / M1-G4).
    fn export_portable_retry_ledger(
        &self,
        tablet_id: TabletId,
    ) -> Result<Vec<ExportedRetryLedgerEntry>>;

    /// Installs portable retry-ledger entries received during a `BackfillingSecondary` enrollment handshake (M1-G4).
    fn install_portable_retry_ledger(
        &mut self,
        tablet_id: TabletId,
        entries: &[ExportedRetryLedgerEntry],
    ) -> Result<()>;

    /// Submits a node-coalesced batch of primary sub-batches covered by a single shared-WAL group commit.
    fn submit_node_write_batch(&mut self, batch: NodeWriteBatch) -> NodeWriteOutcome {
        self.submit_node_write_batch_with_starts(batch, &[])
    }

    /// Submits a node-coalesced batch of primary sub-batches with optional per-sample RW2
    /// `start_timestamps` (`empty` inner slice means all `0`, otherwise `len == samples.len()`).
    fn submit_node_write_batch_with_starts(
        &mut self,
        batch: NodeWriteBatch,
        start_timestamps_per_sub: &[Vec<i64>],
    ) -> NodeWriteOutcome;

    /// Applies a node-coalesced batch of primary->secondary replication frames covered by a single shared-WAL group commit.
    fn apply_node_replicate_batch(&mut self, batch: NodeReplicateBatch) -> NodeReplicateOutcome;

    /// Advances `committed_seq` on primary (after secondary ACK) or secondary (via heartbeat/piggyback).
    fn advance_committed_seq(
        &mut self,
        tablet_id: TabletId,
        epoch: Epoch,
        committed_seq: TabletSeq,
    ) -> Result<TabletSeq>;

    /// Opens a snapshot read view strictly bounded by `watermark` (`OriginSeq <= committed_seq`) and isolated to `scope_id`.
    fn open_read_view(
        &self,
        tablet_id: TabletId,
        scope_id: ScopeId,
        watermark: ReadWatermark,
    ) -> Result<Self::ReadView>;

    /// Exports a self-contained logical slice strictly within committed/clamped bounds (D8, DEF-1, DEF-5).
    fn export_logical_slice(
        &self,
        selector: &LogicalSliceSelector,
    ) -> Result<(LogicalSliceHeader, Vec<LogicalSliceChunk>)>;

    /// Atomically verifies full-field `content_sha256` and installs a logical slice into a Learner or backfilling Secondary (D8, DEF-5).
    fn install_logical_slice(
        &mut self,
        header: &LogicalSliceHeader,
        chunks: &[LogicalSliceChunk],
    ) -> Result<CoverageMilestone>;
}

// ---------------------------------------------------------------------------
// Deterministic In-Memory Reference Implementation (`MemTabletEngine`)
// ---------------------------------------------------------------------------

type MemL0ScopeData = (Vec<TimedSample>, Vec<TimedExemplar>);
type MemL0Part = (L0PartMeta, BTreeMap<ScopeId, MemL0ScopeData>);

#[derive(Clone, Debug)]
struct MemTabletState {
    fence: TabletFenceState,
    coverage: CoverageManifest,
    allocator: Option<PrimarySeriesAllocator>,
    directory: ReplicaSeriesDirectory,
    retry_ledger: RetryLedger,
    /// Uncheckpointed staging samples (`tablet_seq > checkpoint_cut_seq`).
    staging_samples: Vec<(ScopeId, TimedSample)>,
    /// Uncheckpointed staging exemplars (`tablet_seq > checkpoint_cut_seq`).
    staging_exemplars: Vec<(ScopeId, TimedExemplar)>,
    sealed_staging_count: usize,
    /// Installed L0 multi-scope parts for this tablet.
    l0_parts: BTreeMap<u64, MemL0Part>,
    /// Installed L1+ single-scope parts for this tablet.
    l1_parts: BTreeMap<u64, (SingleScopePartMeta, Vec<TimedSample>, Vec<TimedExemplar>)>,
}

impl MemTabletState {
    /// Unified synchronization helper advancing `self.coverage` over `(prev_committed + 1)..=new_committed`
    /// across staging, L0, and L1+ parts so `fence.committed_seq` and `coverage` never drift apart (R3-DEF-1).
    fn sync_committed_coverage(
        &mut self,
        prev_committed: TabletSeq,
        new_committed: TabletSeq,
    ) -> Result<()> {
        if new_committed <= prev_committed {
            return Ok(());
        }
        let mut min_ts = i64::MAX;
        let mut max_ts = i64::MIN;
        let mut observe = |origin: OriginSeq, timestamp_ms: i64| {
            if origin.tablet_seq > prev_committed.0 && origin.tablet_seq <= new_committed.0 {
                min_ts = min_ts.min(timestamp_ms);
                max_ts = max_ts.max(timestamp_ms);
            }
        };

        for (_, s) in &self.staging_samples {
            observe(s.origin, s.timestamp_ms);
        }
        for (_, e) in &self.staging_exemplars {
            observe(e.origin, e.timestamp_ms);
        }
        for (_, by_scope) in self.l0_parts.values() {
            for (rows, exemplars) in by_scope.values() {
                for s in rows {
                    observe(s.origin, s.timestamp_ms);
                }
                for e in exemplars {
                    observe(e.origin, e.timestamp_ms);
                }
            }
        }
        for (_, rows, exemplars) in self.l1_parts.values() {
            for s in rows {
                observe(s.origin, s.timestamp_ms);
            }
            for e in exemplars {
                observe(e.origin, e.timestamp_ms);
            }
        }

        let sample_tr = if min_ts <= max_ts {
            Some(TimeRange::inclusive(min_ts, max_ts)?)
        } else {
            None
        };
        self.coverage.record_committed_write(
            SeqRange::new(TabletSeq(prev_committed.0 + 1), new_committed)?,
            sample_tr,
        )
    }
}

/// Snapshot view returned by [`MemTabletEngine::open_read_view`].
#[derive(Clone, Debug)]
pub struct MemCommittedReadView {
    scope_id: ScopeId,
    watermark: ReadWatermark,
    series: Vec<SeriesDef>,
    by_series: BTreeMap<SeriesId, Vec<TimedSample>>,
    exemplars_by_series: BTreeMap<SeriesId, Vec<TimedExemplar>>,
}

impl CommittedReadView for MemCommittedReadView {
    fn watermark(&self) -> ReadWatermark {
        self.watermark
    }

    fn scope_id(&self) -> ScopeId {
        self.scope_id
    }

    fn visible_series(&self) -> Vec<SeriesDef> {
        self.series.clone()
    }

    fn query_series_samples(
        &self,
        series_id: SeriesId,
        range: TimeRange,
    ) -> Result<Vec<TimedSample>> {
        let Some(rows) = self.by_series.get(&series_id) else {
            return Ok(Vec::new());
        };
        Ok(rows
            .iter()
            .filter(|s| s.timestamp_ms >= range.min_ts && s.timestamp_ms <= range.max_ts)
            .cloned()
            .collect())
    }

    fn query_series_exemplars(
        &self,
        series_id: SeriesId,
        range: TimeRange,
    ) -> Result<Vec<TimedExemplar>> {
        let Some(rows) = self.exemplars_by_series.get(&series_id) else {
            return Ok(Vec::new());
        };
        Ok(rows
            .iter()
            .filter(|e| e.timestamp_ms >= range.min_ts && e.timestamp_ms <= range.max_ts)
            .cloned()
            .collect())
    }
}

/// Deterministic zero-I/O reference implementation of [`TabletStorageEngine`] + [`SimStepEngine`]
/// for M1-G4 single-process seed simulations and Track 1 / Track 2 equivalence checking.
pub struct MemTabletEngine<C: Clock> {
    clock: Arc<C>,
    ledger_config: RetryLedgerConfig,
    tablets: BTreeMap<TabletId, MemTabletState>,
    wal_tracker: NodeWalCheckpointTracker,
    next_part_id: u64,
    total_wal_syncs: u64,
    pending_wal_frames: usize,
}

impl<C: Clock> MemTabletEngine<C> {
    pub fn new(clock: Arc<C>, ledger_config: RetryLedgerConfig) -> Result<Self> {
        ledger_config.validate()?;
        Ok(Self {
            clock,
            ledger_config,
            tablets: BTreeMap::new(),
            wal_tracker: NodeWalCheckpointTracker::new(),
            next_part_id: 1,
            total_wal_syncs: 0,
            pending_wal_frames: 0,
        })
    }

    #[inline]
    pub const fn total_wal_syncs(&self) -> u64 {
        self.total_wal_syncs
    }

    #[inline]
    pub const fn wal_tracker(&self) -> &NodeWalCheckpointTracker {
        &self.wal_tracker
    }

    pub fn tablet_coverage(&self, tablet_id: TabletId) -> Result<&CoverageManifest> {
        self.tablets
            .get(&tablet_id)
            .map(|t| &t.coverage)
            .ok_or(ContractError::UnknownTablet(tablet_id))
    }

    pub fn tablet_fence_state(&self, tablet_id: TabletId) -> Result<&TabletFenceState> {
        self.tablets
            .get(&tablet_id)
            .map(|t| &t.fence)
            .ok_or(ContractError::UnknownTablet(tablet_id))
    }

    pub fn l0_part_ids(&self, tablet_id: TabletId) -> Result<Vec<u64>> {
        let t = self
            .tablets
            .get(&tablet_id)
            .ok_or(ContractError::UnknownTablet(tablet_id))?;
        Ok(t.l0_parts.keys().copied().collect())
    }

    pub fn l1_parts(&self, tablet_id: TabletId) -> Result<Vec<SingleScopePartMeta>> {
        let t = self
            .tablets
            .get(&tablet_id)
            .ok_or(ContractError::UnknownTablet(tablet_id))?;
        Ok(t.l1_parts.values().map(|(m, _, _)| m.clone()).collect())
    }

    /// Allocates or reuses a primary-assigned `SeriesId` via the active primary's [`PrimarySeriesAllocator`] (DEF-3).
    pub fn allocate_series(
        &mut self,
        tablet_id: TabletId,
        scope_id: ScopeId,
        slot: SlotId,
        canonical_labels: Vec<CanonicalLabel>,
        origin: OriginSeq,
    ) -> Result<(SeriesDef, bool)> {
        let state = self
            .tablets
            .get_mut(&tablet_id)
            .ok_or(ContractError::UnknownTablet(tablet_id))?;
        if state.fence.role != TabletRole::Primary {
            return Err(ContractError::RoleMismatch {
                tablet_id,
                expected: TabletRole::Primary.as_str(),
                actual: state.fence.role.as_str(),
            });
        }
        let alloc = state
            .allocator
            .as_mut()
            .ok_or(ContractError::RoleMismatch {
                tablet_id,
                expected: TabletRole::Primary.as_str(),
                actual: state.fence.role.as_str(),
            })?;
        alloc.get_or_allocate(scope_id, slot, canonical_labels, origin)
    }

    fn apply_primary_sub_batch(
        now_ms: crate::retry_ledger::MonoMillis,
        state: &mut MemTabletState,
        sub: TabletWriteSubBatch,
        starts: &[i64],
    ) -> Result<(TabletWriteDurableAck, bool)> {
        if !starts.is_empty() && starts.len() != sub.samples.len() {
            return Err(ContractError::InvalidArgument(
                "sub-batch start_timestamps length does not match samples length",
            ));
        }
        state.fence.check_epoch(sub.epoch)?;
        if state.fence.role != TabletRole::Primary || sub.epoch != state.fence.installed_epoch {
            return Err(ContractError::RoleMismatch {
                tablet_id: sub.tablet_id,
                expected: "Primary",
                actual: state.fence.role.as_str(),
            });
        }
        let ledger_key = RetryLedgerKey::new(sub.scope_id, sub.sub_batch_id);
        if let LedgerLookup::DuplicateHit(receipt) =
            state
                .retry_ledger
                .check(ledger_key, &sub.payload_sha256, now_ms)?
        {
            return Ok((
                TabletWriteDurableAck {
                    tablet_id: sub.tablet_id,
                    receipt,
                    deduplicated_from_ledger: true,
                },
                false,
            ));
        }

        let next_seq = state.fence.durable_seq.checked_next()?;
        let mut candidate_dir = state.directory.clone();
        let mut candidate_alloc = state.allocator.clone();
        let mut slot_updates = Vec::with_capacity(sub.series_defs.len());
        for mut def in sub.series_defs {
            if def.scope_id != sub.scope_id {
                return Err(ContractError::CrossScopePartViolation(
                    "SeriesDef scope_id mismatches sub-batch scope_id",
                ));
            }
            def.first_origin = OriginSeq::new(sub.epoch, next_seq, 0);
            candidate_dir.apply_series_def(def.clone())?;
            if let Some(alloc) = candidate_alloc.as_mut() {
                alloc.restore_existing(def.clone())?;
            }
            slot_updates.push((def.series_id.slot(), def.series_id.local()));
        }

        let mut staged = Vec::with_capacity(sub.samples.len());
        let mut ordinals = SubBatchOrdinals::with_capacity(sub.samples.len());
        for (row, (sid, ts, val)) in sub.samples.into_iter().enumerate() {
            candidate_dir.require_known_series(sub.scope_id, sid)?;
            let ordinal = ordinals.assign(sid, ts);
            let start_timestamp_ms = starts.get(row).copied().unwrap_or(0);
            staged.push((
                sub.scope_id,
                TimedSample {
                    series_id: sid,
                    timestamp_ms: ts,
                    start_timestamp_ms,
                    value: val,
                    origin: OriginSeq::new(sub.epoch, next_seq, ordinal),
                },
            ));
        }

        let mut staged_exemplars = Vec::with_capacity(sub.exemplars.len());
        for (idx, ex) in sub.exemplars.into_iter().enumerate() {
            candidate_dir.require_known_series(sub.scope_id, ex.series_id)?;
            validate_exemplar_labels(&ex.labels)?;
            let ordinal = u32::try_from(idx)
                .map_err(|_| ContractError::InvalidArgument("exemplar ordinal overflow"))?;
            staged_exemplars.push((
                sub.scope_id,
                TimedExemplar {
                    series_id: ex.series_id,
                    timestamp_ms: ex.timestamp_ms,
                    value: ex.value,
                    labels: ex.labels,
                    origin: OriginSeq::new(sub.epoch, next_seq, ordinal),
                },
            ));
        }

        state
            .fence
            .record_durable_write(sub.epoch, next_seq, &slot_updates)?;
        state.directory = candidate_dir;
        state.allocator = candidate_alloc;
        let receipt = SubBatchReceipt {
            epoch: sub.epoch,
            tablet_seq: next_seq,
        };
        state
            .retry_ledger
            .record(ledger_key, sub.payload_sha256, receipt, now_ms)?;
        state.staging_samples.extend(staged);
        state.staging_exemplars.extend(staged_exemplars);

        Ok((
            TabletWriteDurableAck {
                tablet_id: sub.tablet_id,
                receipt,
                deduplicated_from_ledger: false,
            },
            true,
        ))
    }

    fn apply_secondary_frame(
        now_ms: crate::retry_ledger::MonoMillis,
        state: &mut MemTabletState,
        frame: TabletReplicateFrame,
    ) -> Result<(TabletReplicateAck, bool)> {
        state.fence.check_epoch(frame.epoch)?;
        if !matches!(
            state.fence.role,
            TabletRole::Secondary | TabletRole::Learner
        ) || frame.epoch != state.fence.installed_epoch
        {
            return Err(ContractError::RoleMismatch {
                tablet_id: frame.tablet_id,
                expected: "Secondary|Learner",
                actual: state.fence.role.as_str(),
            });
        }

        let ledger_key = RetryLedgerKey::new(frame.scope_id, frame.sub_batch_id);
        if let LedgerLookup::DuplicateHit(receipt) =
            state
                .retry_ledger
                .check(ledger_key, &frame.payload_sha256, now_ms)?
        {
            if receipt.tablet_seq <= state.fence.durable_seq {
                let prev_committed = state.fence.committed_seq;
                let vis = state
                    .fence
                    .advance_committed_seq(frame.piggybacked_committed_seq);
                state.sync_committed_coverage(prev_committed, vis)?;
                return Ok((
                    TabletReplicateAck {
                        tablet_id: frame.tablet_id,
                        epoch: frame.epoch,
                        durable_seq: state.fence.durable_seq,
                        visible_committed_seq: vis,
                    },
                    false,
                ));
            }
        }

        let expected = state.fence.durable_seq.checked_next()?;
        if frame.tablet_seq != expected {
            return Err(ContractError::NonContiguousTabletSeq {
                tablet_id: frame.tablet_id,
                expected_next: expected,
                actual: frame.tablet_seq,
            });
        }

        let mut slot_updates = Vec::new();
        for def in frame.inline_series_defs {
            if def.scope_id != frame.scope_id {
                return Err(ContractError::CrossScopePartViolation(
                    "inline SeriesDef scope_id mismatches frame scope_id",
                ));
            }
            state.directory.apply_series_def(def.clone())?;
            slot_updates.push((def.series_id.slot(), def.series_id.local()));
        }

        // M1-G4: Allow `1 <= sample.origin.epoch <= frame.epoch.0` (uniform across the frame and
        // non-decreasing wrt local `lineage`) so an incumbent Primary advancing to `new_epoch`
        // can replicate its uncommitted old-epoch tail without rewriting `OriginSeq` or diverging!
        let origin_epoch = if let Some(ep_raw) = frame
            .samples
            .first()
            .map(|s| s.origin.epoch)
            .or_else(|| frame.exemplars.first().map(|e| e.origin.epoch))
        {
            if ep_raw == 0 || ep_raw > frame.epoch.0 {
                return Err(ContractError::CorruptFormat(
                    "sample OriginSeq.epoch must satisfy 1 <= origin.epoch <= frame.epoch",
                ));
            }
            if let Some(last_span) = state.fence.lineage.spans().last() {
                if ep_raw < last_span.epoch.0 {
                    return Err(ContractError::CorruptFormat(
                        "sample OriginSeq.epoch regresses below replica lineage epoch",
                    ));
                }
            }
            for sample in &frame.samples {
                state
                    .directory
                    .require_known_series(frame.scope_id, sample.series_id)?;
                if sample.origin.epoch != ep_raw || sample.origin.tablet_seq != frame.tablet_seq.0 {
                    return Err(ContractError::CorruptFormat(
                        "sample OriginSeq mismatches replication frame (origin_epoch, tablet_seq)",
                    ));
                }
            }
            for ex in &frame.exemplars {
                state
                    .directory
                    .require_known_series(frame.scope_id, ex.series_id)?;
                validate_exemplar_labels(&ex.labels)?;
                if ex.origin.epoch != ep_raw || ex.origin.tablet_seq != frame.tablet_seq.0 {
                    return Err(ContractError::CorruptFormat(
                        "exemplar OriginSeq mismatches replication frame (origin_epoch, tablet_seq)",
                    ));
                }
            }
            Epoch(ep_raw)
        } else {
            frame.epoch
        };

        state.fence.record_durable_write_with_origin_epoch(
            frame.epoch,
            origin_epoch,
            frame.tablet_seq,
            &slot_updates,
        )?;
        state.retry_ledger.record(
            ledger_key,
            frame.payload_sha256,
            SubBatchReceipt {
                epoch: origin_epoch,
                tablet_seq: frame.tablet_seq,
            },
            now_ms,
        )?;
        for s in frame.samples {
            state.staging_samples.push((frame.scope_id, s));
        }
        for e in frame.exemplars {
            state.staging_exemplars.push((frame.scope_id, e));
        }

        let prev_committed = state.fence.committed_seq;
        let vis = state
            .fence
            .advance_committed_seq(frame.piggybacked_committed_seq);
        state.sync_committed_coverage(prev_committed, vis)?;

        Ok((
            TabletReplicateAck {
                tablet_id: frame.tablet_id,
                epoch: frame.epoch,
                durable_seq: state.fence.durable_seq,
                visible_committed_seq: vis,
            },
            true,
        ))
    }

    fn hash_sample_value(bytes: &mut Vec<u8>, value: &SampleValue) {
        match value {
            SampleValue::Float(v) => {
                bytes.push(0u8);
                bytes.extend_from_slice(&v.to_bits().to_le_bytes());
            }
            SampleValue::Histogram(h) => {
                bytes.push(1u8);
                bytes.extend_from_slice(&h.schema.to_le_bytes());
                bytes.extend_from_slice(&h.zero_threshold.to_bits().to_le_bytes());
                bytes.extend_from_slice(&h.sum.to_bits().to_le_bytes());
                bytes.push(h.reset_hint as u8);
                bytes.extend_from_slice(&(h.positive_spans.len() as u64).to_le_bytes());
                for sp in &h.positive_spans {
                    bytes.extend_from_slice(&sp.offset.to_le_bytes());
                    bytes.extend_from_slice(&sp.length.to_le_bytes());
                }
                bytes.extend_from_slice(&(h.negative_spans.len() as u64).to_le_bytes());
                for sp in &h.negative_spans {
                    bytes.extend_from_slice(&sp.offset.to_le_bytes());
                    bytes.extend_from_slice(&sp.length.to_le_bytes());
                }
                bytes.extend_from_slice(&(h.custom_values.len() as u64).to_le_bytes());
                for &cv in &h.custom_values {
                    bytes.extend_from_slice(&cv.to_bits().to_le_bytes());
                }
                match &h.counts {
                    HistogramCounts::Integer {
                        count,
                        zero_count,
                        positive_deltas,
                        negative_deltas,
                    } => {
                        bytes.push(0u8);
                        bytes.extend_from_slice(&count.to_le_bytes());
                        bytes.extend_from_slice(&zero_count.to_le_bytes());
                        bytes.extend_from_slice(&(positive_deltas.len() as u64).to_le_bytes());
                        for &d in positive_deltas {
                            bytes.extend_from_slice(&d.to_le_bytes());
                        }
                        bytes.extend_from_slice(&(negative_deltas.len() as u64).to_le_bytes());
                        for &d in negative_deltas {
                            bytes.extend_from_slice(&d.to_le_bytes());
                        }
                    }
                    HistogramCounts::Float {
                        count,
                        zero_count,
                        positive_counts,
                        negative_counts,
                    } => {
                        bytes.push(1u8);
                        bytes.extend_from_slice(&count.to_bits().to_le_bytes());
                        bytes.extend_from_slice(&zero_count.to_bits().to_le_bytes());
                        bytes.extend_from_slice(&(positive_counts.len() as u64).to_le_bytes());
                        for &c in positive_counts {
                            bytes.extend_from_slice(&c.to_bits().to_le_bytes());
                        }
                        bytes.extend_from_slice(&(negative_counts.len() as u64).to_le_bytes());
                        for &c in negative_counts {
                            bytes.extend_from_slice(&c.to_bits().to_le_bytes());
                        }
                    }
                }
            }
        }
    }

    /// Full-field cryptographic digest over selector, `SeriesDef` labels/origins, and bit-exact sample payloads (DEF-5).
    fn compute_chunks_digest(
        selector: &LogicalSliceSelector,
        chunks: &[LogicalSliceChunk],
    ) -> [u8; 32] {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&selector.scope_group.0.to_le_bytes());
        bytes.extend_from_slice(&selector.tablet_id.0.to_le_bytes());
        bytes.extend_from_slice(&selector.slot_range.start.to_le_bytes());
        bytes.extend_from_slice(&selector.slot_range.end_inclusive.to_le_bytes());
        match selector.scope_filter {
            None => bytes.push(0u8),
            Some(s) => {
                bytes.push(1u8);
                bytes.extend_from_slice(&s.0.to_le_bytes());
            }
        }
        bytes.extend_from_slice(&selector.seq_range.start.0.to_le_bytes());
        bytes.extend_from_slice(&selector.seq_range.end_inclusive.0.to_le_bytes());
        bytes.extend_from_slice(&selector.time_range.min_ts.to_le_bytes());
        bytes.extend_from_slice(&selector.time_range.max_ts.to_le_bytes());

        bytes.extend_from_slice(&(chunks.len() as u64).to_le_bytes());
        for c in chunks {
            bytes.extend_from_slice(&c.scope_id.0.to_le_bytes());
            bytes.extend_from_slice(&(c.series_defs.len() as u64).to_le_bytes());
            for d in &c.series_defs {
                bytes.extend_from_slice(&d.scope_id.0.to_le_bytes());
                bytes.extend_from_slice(&d.series_id.0.to_le_bytes());
                bytes.extend_from_slice(&d.first_origin.epoch.to_le_bytes());
                bytes.extend_from_slice(&d.first_origin.tablet_seq.to_le_bytes());
                bytes.extend_from_slice(&d.first_origin.ordinal.to_le_bytes());
                bytes.extend_from_slice(&(d.canonical_labels.len() as u64).to_le_bytes());
                for lbl in &d.canonical_labels {
                    bytes.extend_from_slice(&(lbl.name.len() as u64).to_le_bytes());
                    bytes.extend_from_slice(lbl.name.as_bytes());
                    bytes.extend_from_slice(&(lbl.value.len() as u64).to_le_bytes());
                    bytes.extend_from_slice(lbl.value.as_bytes());
                }
            }
            bytes.extend_from_slice(&(c.samples.len() as u64).to_le_bytes());
            for s in &c.samples {
                bytes.extend_from_slice(&s.series_id.0.to_le_bytes());
                bytes.extend_from_slice(&s.timestamp_ms.to_le_bytes());
                bytes.extend_from_slice(&s.start_timestamp_ms.to_le_bytes());
                bytes.extend_from_slice(&s.origin.epoch.to_le_bytes());
                bytes.extend_from_slice(&s.origin.tablet_seq.to_le_bytes());
                bytes.extend_from_slice(&s.origin.ordinal.to_le_bytes());
                Self::hash_sample_value(&mut bytes, &s.value);
            }
        }
        if chunks.iter().any(|c| !c.exemplars.is_empty()) {
            bytes.extend_from_slice(b"exemplars");
            for c in chunks {
                bytes.extend_from_slice(&(c.exemplars.len() as u64).to_le_bytes());
                for e in &c.exemplars {
                    bytes.extend_from_slice(&e.series_id.0.to_le_bytes());
                    bytes.extend_from_slice(&e.timestamp_ms.to_le_bytes());
                    bytes.extend_from_slice(&e.value.to_bits().to_le_bytes());
                    bytes.extend_from_slice(&e.origin.epoch.to_le_bytes());
                    bytes.extend_from_slice(&e.origin.tablet_seq.to_le_bytes());
                    bytes.extend_from_slice(&e.origin.ordinal.to_le_bytes());
                    bytes.extend_from_slice(&(e.labels.len() as u64).to_le_bytes());
                    for lbl in &e.labels {
                        bytes.extend_from_slice(&(lbl.name.len() as u64).to_le_bytes());
                        bytes.extend_from_slice(lbl.name.as_bytes());
                        bytes.extend_from_slice(&(lbl.value.len() as u64).to_le_bytes());
                        bytes.extend_from_slice(lbl.value.as_bytes());
                    }
                }
            }
        }
        protocol_digest(b"logical-slice", &bytes)
    }
}

impl<C: Clock> SimStepEngine for MemTabletEngine<C> {
    fn sim_step_group_commit(&mut self) -> Result<SimGroupCommitStats> {
        let flushed = self.pending_wal_frames;
        self.pending_wal_frames = 0;
        let sync_ops = if flushed > 0 {
            self.total_wal_syncs += 1;
            1
        } else {
            0
        };
        Ok(SimGroupCommitStats {
            flushed_frames: flushed,
            touched_tablets: usize::from(flushed > 0),
            sync_ops,
        })
    }

    fn sim_step_seal_head(&mut self, tablet_id: Option<TabletId>) -> Result<usize> {
        let mut sealed = 0usize;
        for (&tid, state) in &mut self.tablets {
            if tablet_id.is_none_or(|target| target == tid) {
                state.sealed_staging_count = state.staging_samples.len();
                sealed += state.sealed_staging_count;
            }
        }
        Ok(sealed)
    }

    fn sim_step_checkpoint_l0(&mut self) -> Result<Vec<L0PartMeta>> {
        let mut created = Vec::new();
        for (&tid, state) in &mut self.tablets {
            if state.staging_samples.is_empty() && state.staging_exemplars.is_empty() {
                state
                    .fence
                    .advance_checkpoint_cut(state.fence.durable_seq)?;
                self.wal_tracker
                    .upsert_tablet_cut(tid, state.fence.checkpoint_cut_seq)?;
                continue;
            }

            let mut by_scope: BTreeMap<ScopeId, (Vec<TimedSample>, Vec<TimedExemplar>)> =
                BTreeMap::new();
            for (scope, sample) in state.staging_samples.drain(..) {
                by_scope.entry(scope).or_default().0.push(sample);
            }
            for (scope, exemplar) in state.staging_exemplars.drain(..) {
                by_scope.entry(scope).or_default().1.push(exemplar);
            }
            state.sealed_staging_count = 0;

            let mut sections = Vec::with_capacity(by_scope.len());
            let mut offset_cursor = 0u64;
            for (&scope_id, (rows, exemplars)) in &by_scope {
                let mut bm = SeriesIdBitmap::new();
                let mut per_series_bounds: BTreeMap<SeriesId, (i64, i64)> = BTreeMap::new();
                let mut sec_min_ts = i64::MAX;
                let mut sec_max_ts = i64::MIN;
                let mut min_origin: Option<OriginSeq> = None;
                let mut max_origin: Option<OriginSeq> = None;
                let mut track_origin = |o: OriginSeq| {
                    min_origin = Some(min_origin.map_or(o, |cur| cur.min(o)));
                    max_origin = Some(max_origin.map_or(o, |cur| cur.max(o)));
                };

                for r in rows {
                    bm.insert(r.series_id);
                    sec_min_ts = sec_min_ts.min(r.timestamp_ms);
                    sec_max_ts = sec_max_ts.max(r.timestamp_ms);
                    track_origin(r.origin);
                    let entry = per_series_bounds
                        .entry(r.series_id)
                        .or_insert((r.timestamp_ms, r.timestamp_ms));
                    entry.0 = entry.0.min(r.timestamp_ms);
                    entry.1 = entry.1.max(r.timestamp_ms);
                }
                for e in exemplars {
                    sec_min_ts = sec_min_ts.min(e.timestamp_ms);
                    sec_max_ts = sec_max_ts.max(e.timestamp_ms);
                    track_origin(e.origin);
                }

                let mut bounds = Vec::with_capacity(per_series_bounds.len());
                for (sid, (lo, hi)) in per_series_bounds {
                    bounds.push(SeriesTimeBounds {
                        series_id: sid,
                        time_range: TimeRange::inclusive(lo, hi)?,
                    });
                }

                let page_len = (rows.len() as u64) * 32;
                let index_len = (bounds.len() as u64) * 24;
                let exemplar_offset = offset_cursor + page_len + index_len;
                let exemplar_len = (exemplars.len() as u64) * 64;
                sections.push(L0ScopeSection {
                    scope_id,
                    page_offset: offset_cursor,
                    page_len,
                    index_offset: offset_cursor + page_len,
                    index_len,
                    exemplar_offset: if exemplar_len > 0 { exemplar_offset } else { 0 },
                    exemplar_len,
                    exemplar_count: exemplars.len() as u64,
                    series_bitmap: bm,
                    series_time_bounds: bounds.into(),
                    section_time_range: TimeRange::inclusive(sec_min_ts, sec_max_ts)?,
                    sample_count: rows.len() as u64,
                    min_origin: min_origin.unwrap_or(OriginSeq::ZERO),
                    max_origin: max_origin.unwrap_or(OriginSeq::ZERO),
                });
                offset_cursor += page_len + index_len + exemplar_len;
            }

            let part_id = self.next_part_id;
            self.next_part_id += 1;
            let meta = L0PartMeta::new(part_id, tid, sections)?;
            state.l0_parts.insert(part_id, (meta.clone(), by_scope));
            state
                .fence
                .advance_checkpoint_cut(state.fence.durable_seq)?;
            self.wal_tracker
                .upsert_tablet_cut(tid, state.fence.checkpoint_cut_seq)?;
            created.push(meta);
        }
        Ok(created)
    }

    fn sim_step_compact_l0_to_l1(&mut self, l0_part_id: u64) -> Result<Vec<SingleScopePartMeta>> {
        let mut target_tid = None;
        for (&tid, state) in &self.tablets {
            if state.l0_parts.contains_key(&l0_part_id) {
                target_tid = Some(tid);
                break;
            }
        }
        let tid = target_tid.ok_or(ContractError::InvalidArgument("unknown l0_part_id"))?;
        let state = self
            .tablets
            .get_mut(&tid)
            .ok_or(ContractError::UnknownTablet(tid))?;
        let (l0_meta, mut by_scope) = state
            .l0_parts
            .remove(&l0_part_id)
            .ok_or(ContractError::InvalidArgument("unknown l0_part_id"))?;

        let mut out = Vec::with_capacity(l0_meta.sections.len());
        for sec in l0_meta.sections {
            let (rows, exemplars) = by_scope.remove(&sec.scope_id).unwrap_or_default();
            let part_id = self.next_part_id;
            self.next_part_id += 1;
            let single = SingleScopePartMeta {
                part_id,
                level: 1,
                tablet_id: tid,
                scope_id: sec.scope_id,
                magic: *PART_MAGIC,
                time_window: sec.section_time_range,
                hash_shard: (0, 0),
                series_bitmap: sec.series_bitmap,
                series_time_bounds: sec.series_time_bounds,
                sample_count: sec.sample_count,
                exemplar_count: sec.exemplar_count,
                min_origin: sec.min_origin,
                max_origin: sec.max_origin,
            };
            single.validate()?;
            state
                .l1_parts
                .insert(part_id, (single.clone(), rows, exemplars));
            out.push(single);
        }
        Ok(out)
    }
}

impl<C: Clock> TabletStorageEngine for MemTabletEngine<C> {
    type ReadView = MemCommittedReadView;

    fn register_tablet(&mut self, registration: TabletRegistration) -> Result<()> {
        let TabletRegistration {
            scope_group,
            tablet_id,
            slot_range,
            epoch,
            enrollment,
            coverage,
        } = registration;

        if coverage.scope_group != scope_group
            || coverage.tablet_id != tablet_id
            || coverage.slot_range != slot_range
        {
            return Err(ContractError::InvalidArgument(
                "CoverageManifest coordinates mismatch register_tablet",
            ));
        }

        let mut inherited_ledger = Vec::new();
        let fence = match enrollment {
            TabletEnrollment::Standard { role } => {
                if matches!(role, TabletRole::FencedIsolate | TabletRole::RetainedSource) {
                    return Err(ContractError::InvalidArgument(
                        "Standard registration requires Primary, Secondary, or Learner role",
                    ));
                }
                let mut f = TabletFenceState::new(tablet_id, slot_range, epoch, role)?;
                f.durable_seq = coverage.committed_seq;
                f.committed_seq = coverage.committed_seq;
                f.checkpoint_cut_seq = coverage.committed_seq;
                f.lineage = crate::fence::LineageHistory::starting_after(coverage.committed_seq);
                f
            }
            TabletEnrollment::BackfillingSecondary {
                backfill_cut_seq,
                inherited_max_local_by_slot,
                ref inherited_retry_ledger,
            } => {
                if coverage.committed_seq != backfill_cut_seq {
                    return Err(ContractError::InvalidArgument(
                        "BackfillingSecondary coverage.committed_seq must equal backfill_cut_seq",
                    ));
                }
                inherited_ledger = inherited_retry_ledger.clone();
                TabletFenceState::new_backfilling_secondary(
                    tablet_id,
                    slot_range,
                    epoch,
                    backfill_cut_seq,
                    inherited_max_local_by_slot,
                )?
            }
        };

        let allocator = if fence.role == TabletRole::Primary {
            Some(PrimarySeriesAllocator::from_max_local_ids(
                tablet_id,
                slot_range,
                &fence.max_local_by_slot,
            )?)
        } else {
            None
        };
        let cut = fence.checkpoint_cut_seq;
        let state = MemTabletState {
            fence,
            coverage,
            allocator,
            directory: ReplicaSeriesDirectory::new(tablet_id, slot_range),
            retry_ledger: {
                let mut ledger = RetryLedger::new(self.ledger_config)?;
                ledger.install_portable_entries(&inherited_ledger, self.clock.now_millis())?;
                ledger
            },
            staging_samples: Vec::new(),
            staging_exemplars: Vec::new(),
            sealed_staging_count: 0,
            l0_parts: BTreeMap::new(),
            l1_parts: BTreeMap::new(),
        };
        self.wal_tracker.upsert_tablet_cut(tablet_id, cut)?;
        self.tablets.insert(tablet_id, state);
        Ok(())
    }

    fn remove_tablet(&mut self, tablet_id: TabletId) -> Result<()> {
        if self.tablets.remove(&tablet_id).is_none() {
            return Err(ContractError::UnknownTablet(tablet_id));
        }
        self.wal_tracker.unregister_tablet(tablet_id);
        Ok(())
    }

    fn fence_tablet(&mut self, tablet_id: TabletId, min_epoch: Epoch) -> Result<Epoch> {
        let state = self
            .tablets
            .get_mut(&tablet_id)
            .ok_or(ContractError::UnknownTablet(tablet_id))?;
        let fenced = state.fence.fence_tablet(min_epoch)?;
        if state.fence.role != TabletRole::Primary {
            state.allocator = None;
        }
        self.total_wal_syncs += 1;
        Ok(fenced)
    }

    fn mark_retained_source(
        &mut self,
        tablet_id: TabletId,
        donor_clamp: Option<ReadWatermark>,
    ) -> Result<()> {
        let state = self
            .tablets
            .get_mut(&tablet_id)
            .ok_or(ContractError::UnknownTablet(tablet_id))?;
        let min_epoch = state.fence.fenced_epoch;
        let prev_committed = state.fence.committed_seq;
        state.fence.mark_retained_source(min_epoch, donor_clamp)?;
        state.allocator = None;

        // R3-DEF-1: Advance `committed_seq` and `coverage` up to `donor_clamp.committed_seq` (for clamped
        // divergent donors whose last replication ACK was lost) or `durable_seq` (for clean donors lagging 1 RTT).
        let target_seq = donor_clamp.map_or(state.fence.durable_seq, |c| c.committed_seq);
        if target_seq > prev_committed {
            let vis = state.fence.advance_committed_seq(target_seq);
            state.sync_committed_coverage(prev_committed, vis)?;
        }

        self.total_wal_syncs += 1;
        Ok(())
    }

    fn promote_learner_to_secondary(&mut self, tablet_id: TabletId, epoch: Epoch) -> Result<()> {
        let state = self
            .tablets
            .get_mut(&tablet_id)
            .ok_or(ContractError::UnknownTablet(tablet_id))?;
        if !state.coverage.is_fully_caught_up() {
            return state.coverage.ensure_slice_exportable(
                SeqRange::new(
                    TabletSeq::FIRST,
                    state.coverage.committed_seq.max(TabletSeq::FIRST),
                )?,
                TimeRange::inclusive(i64::MIN + 1, i64::MAX - 1)?,
            );
        }
        state.fence.promote_learner_to_secondary(epoch)?;
        state.coverage.advance_epoch(epoch)?;
        self.total_wal_syncs += 1;
        Ok(())
    }

    fn advance_incumbent_epoch(&mut self, tablet_id: TabletId, new_epoch: Epoch) -> Result<()> {
        let state = self
            .tablets
            .get_mut(&tablet_id)
            .ok_or(ContractError::UnknownTablet(tablet_id))?;
        state.fence.advance_incumbent_epoch(new_epoch)?;
        state.coverage.advance_epoch(new_epoch)?;
        self.total_wal_syncs += 1;
        Ok(())
    }

    fn promote_to_primary(&mut self, tablet_id: TabletId, new_epoch: Epoch) -> Result<TabletSeq> {
        let state = self
            .tablets
            .get_mut(&tablet_id)
            .ok_or(ContractError::UnknownTablet(tablet_id))?;
        let prev_committed = state.fence.committed_seq;
        let mut alloc = state.fence.promote_to_primary(new_epoch)?;
        // DEF-3: Restore all durable SeriesDefs into the fresh PrimarySeriesAllocator so subsequent
        // writes to existing series reuse their original SeriesIds rather than allocating duplicates!
        for def in state.directory.all_defs() {
            alloc.restore_existing(def)?;
        }
        state.allocator = Some(alloc);
        state.coverage.advance_epoch(new_epoch)?;
        state.sync_committed_coverage(prev_committed, state.fence.committed_seq)?;
        self.total_wal_syncs += 1;
        Ok(state.fence.committed_seq)
    }

    fn export_portable_retry_ledger(
        &self,
        tablet_id: TabletId,
    ) -> Result<Vec<ExportedRetryLedgerEntry>> {
        let state = self
            .tablets
            .get(&tablet_id)
            .ok_or(ContractError::UnknownTablet(tablet_id))?;
        let effective_committed = state
            .fence
            .donor_clamp
            .map_or(state.fence.committed_seq, |c| c.committed_seq);
        let source_now = self.clock.now_millis();
        Ok(state
            .retry_ledger
            .export_portable_entries(source_now)
            .into_iter()
            .filter(|e| e.receipt.tablet_seq <= effective_committed)
            .collect())
    }

    fn install_portable_retry_ledger(
        &mut self,
        tablet_id: TabletId,
        entries: &[ExportedRetryLedgerEntry],
    ) -> Result<()> {
        let state = self
            .tablets
            .get_mut(&tablet_id)
            .ok_or(ContractError::UnknownTablet(tablet_id))?;
        let target_now = self.clock.now_millis();
        state
            .retry_ledger
            .install_portable_entries(entries, target_now)?;
        self.total_wal_syncs += 1;
        Ok(())
    }

    fn submit_node_write_batch(&mut self, batch: NodeWriteBatch) -> NodeWriteOutcome {
        self.submit_node_write_batch_with_starts(batch, &[])
    }

    fn submit_node_write_batch_with_starts(
        &mut self,
        batch: NodeWriteBatch,
        start_timestamps_per_sub: &[Vec<i64>],
    ) -> NodeWriteOutcome {
        if !start_timestamps_per_sub.is_empty()
            && start_timestamps_per_sub.len() != batch.sub_batches.len()
        {
            return NodeWriteOutcome {
                results: (0..batch.sub_batches.len())
                    .map(|_| {
                        Err(ContractError::InvalidArgument(
                            "start_timestamps_per_sub length mismatch",
                        ))
                    })
                    .collect(),
                wal_sync_ops: 0,
            };
        }

        let now_ms = self.clock.now_millis();
        let mut results = Vec::with_capacity(batch.sub_batches.len());
        let mut any_written = false;

        for (idx, sub) in batch.sub_batches.into_iter().enumerate() {
            let starts = start_timestamps_per_sub
                .get(idx)
                .map_or(&[][..], Vec::as_slice);
            if !starts.is_empty() && starts.len() != sub.samples.len() {
                results.push(Err(ContractError::InvalidArgument(
                    "sub-batch start_timestamps length does not match samples length",
                )));
                continue;
            }
            let tid = sub.tablet_id;
            let res = match self.tablets.get_mut(&tid) {
                Some(state) => {
                    Self::apply_primary_sub_batch(now_ms, state, sub, starts).map(|(ack, wrote)| {
                        if wrote {
                            any_written = true;
                        }
                        ack
                    })
                }
                None => Err(ContractError::UnknownTablet(tid)),
            };
            results.push(res);
        }

        let wal_sync_ops = if any_written {
            self.total_wal_syncs += 1;
            1
        } else {
            0
        };
        NodeWriteOutcome {
            results,
            wal_sync_ops,
        }
    }

    fn apply_node_replicate_batch(&mut self, batch: NodeReplicateBatch) -> NodeReplicateOutcome {
        let now_ms = self.clock.now_millis();
        let mut results = Vec::with_capacity(batch.frames.len());
        let mut any_written = false;

        for frame in batch.frames {
            let tid = frame.tablet_id;
            let res = match self.tablets.get_mut(&tid) {
                Some(state) => {
                    Self::apply_secondary_frame(now_ms, state, frame).map(|(ack, wrote)| {
                        if wrote {
                            any_written = true;
                        }
                        ack
                    })
                }
                None => Err(ContractError::UnknownTablet(tid)),
            };
            results.push(res);
        }

        let wal_sync_ops = if any_written {
            self.total_wal_syncs += 1;
            1
        } else {
            0
        };
        NodeReplicateOutcome {
            results,
            wal_sync_ops,
        }
    }

    fn advance_committed_seq(
        &mut self,
        tablet_id: TabletId,
        epoch: Epoch,
        committed_seq: TabletSeq,
    ) -> Result<TabletSeq> {
        let state = self
            .tablets
            .get_mut(&tablet_id)
            .ok_or(ContractError::UnknownTablet(tablet_id))?;
        state.fence.check_epoch(epoch)?;
        let prev = state.fence.committed_seq;
        let next = state.fence.advance_committed_seq(committed_seq);
        state.sync_committed_coverage(prev, next)?;
        Ok(next)
    }

    fn open_read_view(
        &self,
        tablet_id: TabletId,
        scope_id: ScopeId,
        watermark: ReadWatermark,
    ) -> Result<Self::ReadView> {
        let state = self
            .tablets
            .get(&tablet_id)
            .ok_or(ContractError::UnknownTablet(tablet_id))?;
        let effective_wm = ReadWatermark::new(
            watermark.epoch,
            watermark.committed_seq.min(state.fence.committed_seq),
        );
        // Inv8: Divergent/FencedIsolate, Learner, and RetainedSource replicas expose an empty public ReadView
        // (RetainedSource serves only internal export_logical_slice donor reads).
        if matches!(
            state.fence.role,
            TabletRole::FencedIsolate | TabletRole::Learner | TabletRole::RetainedSource
        ) {
            return Ok(MemCommittedReadView {
                scope_id,
                watermark: effective_wm,
                series: Vec::new(),
                by_series: BTreeMap::new(),
                exemplars_by_series: BTreeMap::new(),
            });
        }

        let series: Vec<SeriesDef> = state
            .directory
            .visible_series_in_scope(scope_id, effective_wm);

        let mut lww_map: BTreeMap<(SeriesId, i64), TimedSample> = BTreeMap::new();
        let mut ingest_sample = |sample: &TimedSample| {
            let key = (sample.series_id, sample.timestamp_ms);
            match lww_map.get_mut(&key) {
                Some(cur) => {
                    if sample.origin >= cur.origin {
                        *cur = sample.clone();
                    }
                }
                None => {
                    lww_map.insert(key, sample.clone());
                }
            }
        };
        let mut exemplars_by_series: BTreeMap<SeriesId, Vec<TimedExemplar>> = BTreeMap::new();
        let mut ingest_exemplar = |ex: &TimedExemplar| {
            exemplars_by_series
                .entry(ex.series_id)
                .or_default()
                .push(ex.clone());
        };

        for (meta, rows, exemplars) in state.l1_parts.values() {
            if meta.scope_id != scope_id {
                continue;
            }
            if meta.is_fully_visible_at(effective_wm) {
                for r in rows {
                    ingest_sample(r);
                }
                for e in exemplars {
                    ingest_exemplar(e);
                }
            } else {
                for r in rows {
                    if r.origin.is_visible_at(effective_wm) {
                        ingest_sample(r);
                    }
                }
                for e in exemplars {
                    if e.origin.is_visible_at(effective_wm) {
                        ingest_exemplar(e);
                    }
                }
            }
        }

        for (l0_meta, by_scope) in state.l0_parts.values() {
            let Some(sec) = l0_meta.section_for_scope(scope_id) else {
                continue;
            };
            if let Some((rows, exemplars)) = by_scope.get(&scope_id) {
                if sec.is_fully_visible_at(effective_wm) {
                    for r in rows {
                        ingest_sample(r);
                    }
                    for e in exemplars {
                        ingest_exemplar(e);
                    }
                } else {
                    for r in rows {
                        if r.origin.is_visible_at(effective_wm) {
                            ingest_sample(r);
                        }
                    }
                    for e in exemplars {
                        if e.origin.is_visible_at(effective_wm) {
                            ingest_exemplar(e);
                        }
                    }
                }
            }
        }

        for (s_scope, r) in &state.staging_samples {
            if *s_scope == scope_id && r.origin.is_visible_at(effective_wm) {
                ingest_sample(r);
            }
        }
        for (e_scope, e) in &state.staging_exemplars {
            if *e_scope == scope_id && e.origin.is_visible_at(effective_wm) {
                ingest_exemplar(e);
            }
        }

        let mut by_series: BTreeMap<SeriesId, Vec<TimedSample>> = BTreeMap::new();
        for ((sid, _), sample) in lww_map {
            by_series.entry(sid).or_default().push(sample);
        }
        for list in exemplars_by_series.values_mut() {
            list.sort_by(|a, b| a.cmp_order(b).then_with(|| a.origin.cmp(&b.origin)));
            list.dedup_by(|later, kept| later.same_point(kept));
        }

        Ok(MemCommittedReadView {
            scope_id,
            watermark: effective_wm,
            series,
            by_series,
            exemplars_by_series,
        })
    }

    fn export_logical_slice(
        &self,
        selector: &LogicalSliceSelector,
    ) -> Result<(LogicalSliceHeader, Vec<LogicalSliceChunk>)> {
        let state = self
            .tablets
            .get(&selector.tablet_id)
            .ok_or(ContractError::UnknownTablet(selector.tablet_id))?;
        if state.coverage.scope_group != selector.scope_group
            || state.fence.slot_range != selector.slot_range
        {
            return Err(ContractError::InvalidArgument(
                "LogicalSliceSelector coordinates mismatch tablet",
            ));
        }

        let effective_wm = match state.fence.role {
            TabletRole::Primary | TabletRole::Secondary => {
                ReadWatermark::new(state.fence.installed_epoch, state.fence.committed_seq)
            }
            TabletRole::RetainedSource => state.fence.donor_clamp.unwrap_or_else(|| {
                ReadWatermark::new(state.fence.installed_epoch, state.fence.committed_seq)
            }),
            TabletRole::Learner | TabletRole::FencedIsolate => {
                return Err(ContractError::RoleMismatch {
                    tablet_id: selector.tablet_id,
                    expected: "Primary|Secondary|RetainedSource",
                    actual: state.fence.role.as_str(),
                });
            }
        };

        // DEF-5 & DEF-1: strictly reject exporting above effective committed/clamped watermark!
        if selector.seq_range.end_inclusive > effective_wm.committed_seq {
            return Err(ContractError::ReadWatermarkNotReached {
                tablet_id: selector.tablet_id,
                committed_seq: effective_wm.committed_seq,
                required_seq: selector.seq_range.end_inclusive,
            });
        }

        // R2-DEF-2: reject exporting over unbackfilled holes on a Backfilling / RetainedSource replica!
        state
            .coverage
            .ensure_slice_exportable(selector.seq_range, selector.time_range)?;

        let slice_wm = ReadWatermark::new(
            effective_wm.epoch,
            selector
                .seq_range
                .end_inclusive
                .min(effective_wm.committed_seq),
        );
        type Versions = BTreeMap<(SeriesId, i64, u64, u64), TimedSample>;
        type ExemplarVersions =
            BTreeMap<(SeriesId, i64, u64, Vec<CanonicalLabel>, u64, u64), TimedExemplar>;
        let mut by_scope = BTreeMap::<ScopeId, (Versions, ExemplarVersions)>::new();

        let accept_meta =
            |scope: ScopeId, series_id: SeriesId, origin: OriginSeq, ts: i64| -> bool {
                selector.scope_filter.is_none_or(|f| f == scope)
                    && selector.slot_range.contains(series_id.slot())
                    && origin.is_visible_at(slice_wm)
                    && origin.tablet_seq >= selector.seq_range.start.0
                    && origin.tablet_seq <= selector.seq_range.end_inclusive.0
                    && ts >= selector.time_range.min_ts
                    && ts <= selector.time_range.max_ts
            };

        let record = |by_scope: &mut BTreeMap<ScopeId, (Versions, ExemplarVersions)>,
                      scope: ScopeId,
                      s: &TimedSample| {
            if !accept_meta(scope, s.series_id, s.origin, s.timestamp_ms) {
                return;
            }
            let (m, _) = by_scope.entry(scope).or_default();
            let k = (
                s.series_id,
                s.timestamp_ms,
                s.origin.epoch,
                s.origin.tablet_seq,
            );
            match m.get_mut(&k) {
                Some(cur) if s.origin >= cur.origin => *cur = s.clone(),
                None => {
                    m.insert(k, s.clone());
                }
                _ => {}
            }
        };
        let record_exemplar = |by_scope: &mut BTreeMap<ScopeId, (Versions, ExemplarVersions)>,
                               scope: ScopeId,
                               e: &TimedExemplar| {
            if !accept_meta(scope, e.series_id, e.origin, e.timestamp_ms) {
                return;
            }
            let (_, m) = by_scope.entry(scope).or_default();
            let k = (
                e.series_id,
                e.timestamp_ms,
                e.value.to_bits(),
                e.labels.clone(),
                e.origin.epoch,
                e.origin.tablet_seq,
            );
            match m.get_mut(&k) {
                Some(cur) if e.origin >= cur.origin => *cur = e.clone(),
                None => {
                    m.insert(k, e.clone());
                }
                _ => {}
            }
        };

        for (meta, rows, exemplars) in state.l1_parts.values() {
            for r in rows {
                record(&mut by_scope, meta.scope_id, r);
            }
            for e in exemplars {
                record_exemplar(&mut by_scope, meta.scope_id, e);
            }
        }
        for (_, scope_map) in state.l0_parts.values() {
            for (&scope, (rows, exemplars)) in scope_map {
                for r in rows {
                    record(&mut by_scope, scope, r);
                }
                for e in exemplars {
                    record_exemplar(&mut by_scope, scope, e);
                }
            }
        }
        for (scope, r) in &state.staging_samples {
            record(&mut by_scope, *scope, r);
        }
        for (scope, e) in &state.staging_exemplars {
            record_exemplar(&mut by_scope, *scope, e);
        }

        let mut chunks = Vec::with_capacity(by_scope.len());
        for (scope_id, (sample_map, exemplar_map)) in by_scope {
            let mut defs_map = BTreeMap::new();
            let mut samples = Vec::with_capacity(sample_map.len());
            let mut exemplars = Vec::with_capacity(exemplar_map.len());
            let mut note_def = |sid: SeriesId| {
                if let std::collections::btree_map::Entry::Vacant(e) = defs_map.entry(sid) {
                    if let Some(def) = state.directory.get(sid) {
                        if def.first_origin.is_visible_at(slice_wm) {
                            e.insert(def);
                        }
                    }
                }
            };
            for ((sid, ..), sample) in sample_map {
                note_def(sid);
                samples.push(sample);
            }
            for ((sid, ..), exemplar) in exemplar_map {
                note_def(sid);
                exemplars.push(exemplar);
            }
            chunks.push(LogicalSliceChunk {
                scope_id,
                series_defs: defs_map.into_values().collect(),
                samples,
                exemplars,
            });
        }

        // Clamp exported max_local_by_slot and portable retry_ledger entries to `effective_wm` (DEF-1 & DEF-4)!
        let max_local_by_slot = if state.fence.donor_clamp.is_some() {
            let mut clamped_locals = BTreeMap::new();
            for def in state.directory.all_defs() {
                if def.first_origin.is_visible_at(effective_wm) {
                    let e = clamped_locals.entry(def.series_id.slot()).or_insert(0u64);
                    *e = (*e).max(def.series_id.local());
                }
            }
            clamped_locals
        } else {
            state.fence.max_local_by_slot.clone()
        };

        let source_now = self.clock.now_millis();
        let retry_ledger_entries: Vec<ExportedRetryLedgerEntry> = state
            .retry_ledger
            .export_portable_entries(source_now)
            .into_iter()
            .filter(|e| {
                e.receipt.epoch <= slice_wm.epoch && e.receipt.tablet_seq <= slice_wm.committed_seq
            })
            .collect();

        let digest = Self::compute_chunks_digest(selector, &chunks);
        let header = LogicalSliceHeader {
            selector: selector.clone(),
            source_epoch: effective_wm.epoch,
            max_local_by_slot,
            retry_ledger_entries,
            chunk_count: chunks.len() as u32,
            content_sha256: digest,
        };
        Ok((header, chunks))
    }

    fn install_logical_slice(
        &mut self,
        header: &LogicalSliceHeader,
        chunks: &[LogicalSliceChunk],
    ) -> Result<CoverageMilestone> {
        if chunks.len() != header.chunk_count as usize {
            return Err(ContractError::CorruptFormat(
                "LogicalSliceHeader chunk_count mismatch",
            ));
        }
        let actual_digest = Self::compute_chunks_digest(&header.selector, chunks);
        if actual_digest != header.content_sha256 {
            return Err(ContractError::SliceIntegrityMismatch(Box::new(
                SliceIntegrityMismatchError {
                    tablet_id: header.selector.tablet_id,
                    expected_sha256: header.content_sha256,
                    actual_sha256: actual_digest,
                },
            )));
        }

        let tid = header.selector.tablet_id;
        let now_ms = self.clock.now_millis();
        let state = self
            .tablets
            .get_mut(&tid)
            .ok_or(ContractError::UnknownTablet(tid))?;
        if state.fence.slot_range != header.selector.slot_range {
            return Err(ContractError::InvalidArgument(
                "LogicalSliceHeader slot_range mismatch",
            ));
        }

        // R3-DEF-2: When advancing `durable_seq` (e.g., Learner installing progressive snapshot slices),
        // forbid skipping past an unaccounted sequence gap!
        let start = header.selector.seq_range.start;
        let end = header.selector.seq_range.end_inclusive;
        if end > state.fence.durable_seq && start.0 > state.fence.durable_seq.0 + 1 {
            let skipped = SeqRange::new(
                TabletSeq(state.fence.durable_seq.0 + 1),
                TabletSeq(start.0 - 1),
            )?;
            if !state.coverage.is_seq_range_accounted(skipped) {
                return Err(ContractError::NonContiguousTabletSeq {
                    tablet_id: tid,
                    expected_next: TabletSeq(state.fence.durable_seq.0 + 1),
                    actual: start,
                });
            }
        }

        for (&slot, &max_local) in &header.max_local_by_slot {
            if !state.fence.slot_range.contains(slot) {
                return Err(ContractError::SlotOutOfRange {
                    slot,
                    expected: state.fence.slot_range,
                });
            }
            let e = state.fence.max_local_by_slot.entry(slot).or_insert(0);
            *e = (*e).max(max_local);
        }
        state.retry_ledger.install_committed_entries(
            &header.retry_ledger_entries,
            now_ms,
            ReadWatermark::new(header.source_epoch, end),
            &state.fence.lineage,
        )?;

        for chunk in chunks {
            for def in &chunk.series_defs {
                if def.scope_id != chunk.scope_id {
                    return Err(ContractError::CrossScopePartViolation(
                        "LogicalSliceChunk SeriesDef scope_id mismatch",
                    ));
                }
                state.directory.apply_series_def(def.clone())?;
                if let Some(alloc) = state.allocator.as_mut() {
                    alloc.restore_existing(def.clone())?;
                }
            }
            if chunk.samples.is_empty() && chunk.exemplars.is_empty() {
                continue;
            }
            let mut bm = SeriesIdBitmap::new();
            let mut per_series_bounds: BTreeMap<SeriesId, (i64, i64)> = BTreeMap::new();
            let mut min_ts = i64::MAX;
            let mut max_ts = i64::MIN;
            let mut min_origin: Option<OriginSeq> = None;
            let mut max_origin: Option<OriginSeq> = None;
            let mut track_origin = |o: OriginSeq| {
                min_origin = Some(min_origin.map_or(o, |cur| cur.min(o)));
                max_origin = Some(max_origin.map_or(o, |cur| cur.max(o)));
            };

            for s in &chunk.samples {
                state
                    .directory
                    .require_known_series(chunk.scope_id, s.series_id)?;
                bm.insert(s.series_id);
                min_ts = min_ts.min(s.timestamp_ms);
                max_ts = max_ts.max(s.timestamp_ms);
                track_origin(s.origin);
                let b = per_series_bounds
                    .entry(s.series_id)
                    .or_insert((s.timestamp_ms, s.timestamp_ms));
                b.0 = b.0.min(s.timestamp_ms);
                b.1 = b.1.max(s.timestamp_ms);
            }
            for e in &chunk.exemplars {
                state
                    .directory
                    .require_known_series(chunk.scope_id, e.series_id)?;
                validate_exemplar_labels(&e.labels)?;
                min_ts = min_ts.min(e.timestamp_ms);
                max_ts = max_ts.max(e.timestamp_ms);
                track_origin(e.origin);
            }
            let mut bounds = Vec::with_capacity(per_series_bounds.len());
            for (sid, (lo, hi)) in per_series_bounds {
                bounds.push(SeriesTimeBounds {
                    series_id: sid,
                    time_range: TimeRange::inclusive(lo, hi)?,
                });
            }

            let part_id = self.next_part_id;
            self.next_part_id += 1;
            let meta = SingleScopePartMeta {
                part_id,
                level: 1,
                tablet_id: tid,
                scope_id: chunk.scope_id,
                magic: *PART_MAGIC,
                time_window: TimeRange::inclusive(min_ts, max_ts)?,
                hash_shard: (0, 0),
                series_bitmap: bm,
                series_time_bounds: bounds.into(),
                sample_count: chunk.samples.len() as u64,
                exemplar_count: chunk.exemplars.len() as u64,
                min_origin: min_origin.unwrap_or(OriginSeq::ZERO),
                max_origin: max_origin.unwrap_or(OriginSeq::ZERO),
            };
            meta.validate()?;
            state.l1_parts.insert(
                part_id,
                (meta, chunk.samples.clone(), chunk.exemplars.clone()),
            );
        }

        if state.fence.durable_seq < end {
            state.fence.durable_seq = end;
            state.fence.committed_seq = state.fence.committed_seq.max(end);
            state.fence.checkpoint_cut_seq = state.fence.checkpoint_cut_seq.max(end);
            state.fence.lineage = crate::fence::LineageHistory::starting_after(end);
            self.wal_tracker
                .upsert_tablet_cut(tid, state.fence.checkpoint_cut_seq)?;
        } else if state.fence.committed_seq < end {
            state.fence.committed_seq = end;
        }

        let _ = L0_PART_MAGIC;
        self.total_wal_syncs += 1;
        state
            .coverage
            .install_backfill_slice(Some(header.selector.seq_range), header.selector.time_range)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fence::{
        decide_rejoin_disposition, DivergenceReason, LineageHistory, RejoinDisposition,
    };
    use crate::lease::SimClock;
    use hourwing_remote::histogram::{Histogram, ResetHint, Span};

    fn make_def(scope: ScopeId, slot: u16, local: u64, metric: &str) -> SeriesDef {
        let sid = SeriesId::encode(SlotId(slot), local).expect("sid");
        SeriesDef::new(
            scope,
            sid,
            vec![CanonicalLabel::new("__name__", metric).expect("lbl")],
            OriginSeq::ZERO,
        )
        .expect("def")
    }

    #[test]
    fn node_batch_single_sync_visibility_gate_l0_to_l1_split_and_logical_backfill_end_to_end() {
        let clock = Arc::new(SimClock::new(1_000_000_000));
        let mut primary =
            MemTabletEngine::new(Arc::clone(&clock), RetryLedgerConfig::default()).expect("eng");

        let r1 = SlotRange::new(0, 127).expect("r1");
        let r2 = SlotRange::new(128, 255).expect("r2");
        primary
            .register_tablet(TabletRegistration::standard(
                ScopeGroupId::SHARED,
                TabletId(1),
                r1,
                Epoch(1),
                TabletRole::Primary,
                CoverageManifest::new_full(ScopeGroupId::SHARED, TabletId(1), r1, Epoch(1)),
            ))
            .expect("reg t1");
        primary
            .register_tablet(TabletRegistration::standard(
                ScopeGroupId::SHARED,
                TabletId(2),
                r2,
                Epoch(1),
                TabletRole::Primary,
                CoverageManifest::new_full(ScopeGroupId::SHARED, TabletId(2), r2, Epoch(1)),
            ))
            .expect("reg t2");

        let def_s2 = make_def(ScopeId(2), 10, 1, "cpu");
        let def_s3 = make_def(ScopeId(3), 11, 1, "cpu");
        let def_t2 = make_def(ScopeId(2), 130, 1, "mem");

        let outcome = primary.submit_node_write_batch(NodeWriteBatch {
            sub_batches: vec![
                TabletWriteSubBatch {
                    tablet_id: TabletId(1),
                    epoch: Epoch(1),
                    scope_id: ScopeId(2),
                    sub_batch_id: SubBatchId(101),
                    payload_sha256: [0x11; 32],
                    series_defs: vec![def_s2.clone()],
                    samples: vec![
                        (def_s2.series_id, 1_000, SampleValue::Float(10.0)),
                        (def_s2.series_id, 1_000, SampleValue::Float(42.5)),
                    ],
                    exemplars: Vec::new(),
                },
                TabletWriteSubBatch {
                    tablet_id: TabletId(1),
                    epoch: Epoch(1),
                    scope_id: ScopeId(3),
                    sub_batch_id: SubBatchId(102),
                    payload_sha256: [0x22; 32],
                    series_defs: vec![def_s3.clone()],
                    samples: vec![(def_s3.series_id, 1_000, SampleValue::Float(99.0))],
                    exemplars: Vec::new(),
                },
                TabletWriteSubBatch {
                    tablet_id: TabletId(2),
                    epoch: Epoch(1),
                    scope_id: ScopeId(2),
                    sub_batch_id: SubBatchId(201),
                    payload_sha256: [0x33; 32],
                    series_defs: vec![def_t2.clone()],
                    samples: vec![(def_t2.series_id, 1_500, SampleValue::Float(7.0))],
                    exemplars: Vec::new(),
                },
            ],
        });
        assert_eq!(outcome.wal_sync_ops, 1);
        assert!(outcome.results.iter().all(Result::is_ok));

        let uncommitted_view = primary
            .open_read_view(
                TabletId(1),
                ScopeId(2),
                ReadWatermark::new(Epoch(1), TabletSeq(2)),
            )
            .expect("view before commit");
        assert!(uncommitted_view.visible_series().is_empty());

        primary
            .advance_committed_seq(TabletId(1), Epoch(1), TabletSeq(1))
            .expect("commit 1");
        let v_s2 = primary
            .open_read_view(
                TabletId(1),
                ScopeId(2),
                ReadWatermark::new(Epoch(1), TabletSeq(1)),
            )
            .expect("v_s2");
        assert_eq!(v_s2.visible_series().len(), 1);
        let pts = v_s2
            .query_series_samples(
                def_s2.series_id,
                TimeRange::inclusive(0, 2_000).expect("tr"),
            )
            .expect("pts");
        assert_eq!(pts.len(), 1);
        assert_eq!(pts[0].value, SampleValue::Float(42.5));

        primary
            .advance_committed_seq(TabletId(1), Epoch(1), TabletSeq(2))
            .expect("commit 2");

        let l0_parts = primary.sim_step_checkpoint_l0().expect("checkpoint l0");
        let t1_l0 = l0_parts
            .iter()
            .find(|p| p.tablet_id == TabletId(1))
            .expect("t1 l0");
        assert_eq!(t1_l0.sections.len(), 2);

        let l1_split = primary
            .sim_step_compact_l0_to_l1(t1_l0.part_id)
            .expect("compact l0->l1");
        assert_eq!(l1_split.len(), 2);

        let selector = LogicalSliceSelector {
            scope_group: ScopeGroupId::SHARED,
            tablet_id: TabletId(1),
            slot_range: r1,
            scope_filter: None,
            seq_range: SeqRange::new(TabletSeq(1), TabletSeq(2)).expect("sr"),
            time_range: TimeRange::inclusive(0, 2_000).expect("tr"),
        };
        let (header, chunks) = primary.export_logical_slice(&selector).expect("export");
        assert_eq!(chunks.len(), 2);

        let mut secondary_c =
            MemTabletEngine::new(Arc::clone(&clock), RetryLedgerConfig::default()).expect("sec_c");
        let c_cov = CoverageManifest::new_enrolling_with_backfill(
            ScopeGroupId::SHARED,
            TabletId(1),
            r1,
            Epoch(2),
            TabletSeq(2),
            Some(TimeRange::inclusive(0, 2_000).expect("tr")),
            NodeId(1),
        )
        .expect("c_cov");
        secondary_c
            .register_tablet(TabletRegistration::backfilling_secondary(
                ScopeGroupId::SHARED,
                TabletId(1),
                r1,
                Epoch(2),
                TabletSeq(2),
                header.max_local_by_slot.clone(),
                c_cov,
            ))
            .expect("reg sec_c");

        let mut bad_hdr = header.clone();
        bad_hdr.content_sha256[0] ^= 0xff;
        assert!(matches!(
            secondary_c.install_logical_slice(&bad_hdr, &chunks),
            Err(ContractError::SliceIntegrityMismatch(_))
        ));

        let milestone = secondary_c
            .install_logical_slice(&header, &chunks)
            .expect("install slice");
        assert!(milestone.fully_caught_up);
    }

    #[test]
    fn secondary_backfill_inline_series_def_and_sans_io_transport_outbox() {
        struct VecTransport<M> {
            from: NodeId,
            clock: Arc<SimClock>,
            outbox: Vec<WireEnvelope<M>>,
        }
        impl<M: Send> Transport<M> for VecTransport<M> {
            fn send(&mut self, to: NodeId, message: M) -> Result<()> {
                self.outbox.push(WireEnvelope {
                    from: self.from,
                    to,
                    sent_at: self.clock.now(),
                    message,
                });
                Ok(())
            }
        }

        let clock = Arc::new(SimClock::new(500_000_000));
        let mut transport: VecTransport<NodeReplicateBatch> = VecTransport {
            from: NodeId(1),
            clock: Arc::clone(&clock),
            outbox: Vec::new(),
        };

        let range = SlotRange::new(0, 127).expect("range");
        let mut secondary =
            MemTabletEngine::new(Arc::clone(&clock), RetryLedgerConfig::default()).expect("sec");
        let cov = CoverageManifest::new_enrolling_with_backfill(
            ScopeGroupId::SHARED,
            TabletId(5),
            range,
            Epoch(2),
            TabletSeq(10),
            Some(TimeRange::half_open(0, 10_000).expect("hist")),
            NodeId(1),
        )
        .expect("cov");
        let mut inherited = BTreeMap::new();
        inherited.insert(SlotId(4), 9);
        secondary
            .register_tablet(TabletRegistration::backfilling_secondary(
                ScopeGroupId::SHARED,
                TabletId(5),
                range,
                Epoch(2),
                TabletSeq(10),
                inherited,
                cov,
            ))
            .expect("reg");

        let legacy_series = make_def(ScopeId(2), 4, 9, "legacy_counter_total");
        let sample = TimedSample {
            series_id: legacy_series.series_id,
            timestamp_ms: 12_000,
            start_timestamp_ms: 0,
            value: SampleValue::Float(100.0),
            origin: OriginSeq::new(Epoch(2), TabletSeq(11), 0),
        };

        let bad_out = secondary.apply_node_replicate_batch(NodeReplicateBatch {
            frames: vec![TabletReplicateFrame {
                tablet_id: TabletId(5),
                epoch: Epoch(2),
                tablet_seq: TabletSeq(11),
                scope_id: ScopeId(2),
                sub_batch_id: SubBatchId(901),
                payload_sha256: [0x44; 32],
                inline_series_defs: Vec::new(),
                samples: vec![sample.clone()],
                piggybacked_committed_seq: TabletSeq(10),
                exemplars: Vec::new(),
            }],
        });
        assert_eq!(
            bad_out.results[0],
            Err(ContractError::UnknownSeriesId {
                tablet_id: TabletId(5),
                scope_id: ScopeId(2),
                series_id: legacy_series.series_id,
            })
        );

        transport
            .send(
                NodeId(2),
                NodeReplicateBatch {
                    frames: vec![TabletReplicateFrame {
                        tablet_id: TabletId(5),
                        epoch: Epoch(2),
                        tablet_seq: TabletSeq(11),
                        scope_id: ScopeId(2),
                        sub_batch_id: SubBatchId(901),
                        payload_sha256: [0x44; 32],
                        inline_series_defs: vec![legacy_series],
                        samples: vec![sample],
                        piggybacked_committed_seq: TabletSeq(11),
                        exemplars: Vec::new(),
                    }],
                },
            )
            .expect("send");
        let delivered = transport.outbox.pop().expect("envelope");
        let ok_out = secondary.apply_node_replicate_batch(delivered.message);
        assert_eq!(ok_out.wal_sync_ops, 1);
        assert!(ok_out.results[0].is_ok());
    }

    #[test]
    fn def1_divergent_old_primary_clamped_donor_saves_sole_committed_prefix_after_single_disk_loss()
    {
        let clock = Arc::new(SimClock::new(1_000_000_000));
        let range = SlotRange::new(0, 127).expect("range");

        // Step 1: Epoch 1 Primary n1 and Secondary n2 both commit seq=1 (cpu = 100.0)
        let mut n1 =
            MemTabletEngine::new(Arc::clone(&clock), RetryLedgerConfig::default()).expect("n1");
        let mut n2 =
            MemTabletEngine::new(Arc::clone(&clock), RetryLedgerConfig::default()).expect("n2");
        n1.register_tablet(TabletRegistration::standard(
            ScopeGroupId::SHARED,
            TabletId(1),
            range,
            Epoch(1),
            TabletRole::Primary,
            CoverageManifest::new_full(ScopeGroupId::SHARED, TabletId(1), range, Epoch(1)),
        ))
        .expect("reg n1");
        n2.register_tablet(TabletRegistration::standard(
            ScopeGroupId::SHARED,
            TabletId(1),
            range,
            Epoch(1),
            TabletRole::Secondary,
            CoverageManifest::new_full(ScopeGroupId::SHARED, TabletId(1), range, Epoch(1)),
        ))
        .expect("reg n2");

        let (def_cpu, _) = n1
            .allocate_series(
                TabletId(1),
                ScopeId(2),
                SlotId(5),
                vec![CanonicalLabel::new("__name__", "cpu").expect("l")],
                OriginSeq::new(Epoch(1), TabletSeq(1), 0),
            )
            .expect("alloc cpu");
        let w1 = n1.submit_node_write_batch(NodeWriteBatch {
            sub_batches: vec![TabletWriteSubBatch {
                tablet_id: TabletId(1),
                epoch: Epoch(1),
                scope_id: ScopeId(2),
                sub_batch_id: SubBatchId(1),
                payload_sha256: [0x01; 32],
                series_defs: vec![def_cpu.clone()],
                samples: vec![(def_cpu.series_id, 1_000, SampleValue::Float(100.0))],
                exemplars: Vec::new(),
            }],
        });
        assert!(w1.results[0].is_ok());

        let rep1 = n2.apply_node_replicate_batch(NodeReplicateBatch {
            frames: vec![TabletReplicateFrame {
                tablet_id: TabletId(1),
                epoch: Epoch(1),
                tablet_seq: TabletSeq(1),
                scope_id: ScopeId(2),
                sub_batch_id: SubBatchId(1),
                payload_sha256: [0x01; 32],
                inline_series_defs: vec![def_cpu.clone()],
                samples: vec![TimedSample {
                    series_id: def_cpu.series_id,
                    timestamp_ms: 1_000,
                    start_timestamp_ms: 0,
                    value: SampleValue::Float(100.0),
                    origin: OriginSeq::new(Epoch(1), TabletSeq(1), 0),
                }],
                piggybacked_committed_seq: TabletSeq(1),
                exemplars: Vec::new(),
            }],
        });
        assert!(rep1.results[0].is_ok());
        n1.advance_committed_seq(TabletId(1), Epoch(1), TabletSeq(1))
            .expect("n1 commit 1");

        // Step 2: n1 writes uncommitted divergent tail (Epoch(1), seq=2: cpu=999.0 + div_metric), then crashes!
        let (def_div, _) = n1
            .allocate_series(
                TabletId(1),
                ScopeId(2),
                SlotId(5),
                vec![CanonicalLabel::new("__name__", "divergent_only").expect("l")],
                OriginSeq::new(Epoch(1), TabletSeq(2), 0),
            )
            .expect("alloc div");
        let w2_div = n1.submit_node_write_batch(NodeWriteBatch {
            sub_batches: vec![TabletWriteSubBatch {
                tablet_id: TabletId(1),
                epoch: Epoch(1),
                scope_id: ScopeId(2),
                sub_batch_id: SubBatchId(2),
                payload_sha256: [0x02; 32],
                series_defs: vec![def_div.clone()],
                samples: vec![
                    (def_cpu.series_id, 1_000, SampleValue::Float(999.0)),
                    (def_div.series_id, 1_500, SampleValue::Float(1.0)),
                ],
                exemplars: Vec::new(),
            }],
        });
        assert!(w2_div.results[0].is_ok());
        // Flush n1's staging into L0 part to prove even checkpointed divergent data is safely clamped without truncation!
        n1.sim_step_checkpoint_l0().expect("n1 checkpoint");

        // Step 3: n2 promotes to Epoch 2 (authoritative cut = (Epoch(1), seq=1)) and enrolls empty n3 (Backfilling)
        n2.promote_to_primary(TabletId(1), Epoch(2))
            .expect("n2 promote");
        let n2_max_locals = n2
            .tablet_fence_state(TabletId(1))
            .expect("n2 fence")
            .max_local_by_slot
            .clone();

        let mut n3 =
            MemTabletEngine::new(Arc::clone(&clock), RetryLedgerConfig::default()).expect("n3");
        let n3_cov = CoverageManifest::new_enrolling_with_backfill(
            ScopeGroupId::SHARED,
            TabletId(1),
            range,
            Epoch(2),
            TabletSeq(1),
            Some(TimeRange::inclusive(1_000, 1_000).expect("tr")),
            NodeId(2),
        )
        .expect("n3 cov");
        n3.register_tablet(TabletRegistration::backfilling_secondary(
            ScopeGroupId::SHARED,
            TabletId(1),
            range,
            Epoch(2),
            TabletSeq(1),
            n2_max_locals,
            n3_cov,
        ))
        .expect("reg n3");

        // Step 4: Before n2 backfills seq=1 to n3, n2 suffers the single permanent disk loss!
        drop(n2);
        n3.promote_to_primary(TabletId(1), Epoch(3))
            .expect("n3 promote");
        assert!(!n3
            .tablet_coverage(TabletId(1))
            .expect("cov")
            .is_fully_caught_up());

        // Step 5: n1 restarts and reconnects; authoritative lineage has (Epoch(1), 1..=1)
        let mut auth_lineage = LineageHistory::new();
        auth_lineage
            .record_seq(Epoch(1), TabletSeq(1))
            .expect("auth 1");
        let n1_lineage = &n1
            .tablet_fence_state(TabletId(1))
            .expect("n1 state")
            .lineage;

        let disp = decide_rejoin_disposition(n1_lineage, &auth_lineage, false);
        let clamp = match disp {
            RejoinDisposition::RetainClampedPrefixDonor {
                clamp_watermark,
                reason: DivergenceReason::LocalAheadOfAuthoritative { .. },
            } => clamp_watermark,
            other => panic!("expected RetainClampedPrefixDonor, got {other:?}"),
        };
        assert_eq!(clamp, ReadWatermark::new(Epoch(1), TabletSeq(1)));

        // Step 6: n1 fences to Epoch 3 and transitions to RetainedSource with donor_clamp = Some((1, 1))
        n1.fence_tablet(TabletId(1), Epoch(3)).expect("fence n1");
        n1.mark_retained_source(TabletId(1), Some(clamp))
            .expect("mark clamped donor");

        // Public ReadView on RetainedSource is empty (Inv8)
        let pub_view = n1
            .open_read_view(
                TabletId(1),
                ScopeId(2),
                ReadWatermark::new(Epoch(3), TabletSeq(2)),
            )
            .expect("pub view");
        assert!(pub_view.visible_series().is_empty());

        // Attempting to export seq=2 above clamp is strictly rejected!
        assert!(matches!(
            n1.export_logical_slice(&LogicalSliceSelector {
                scope_group: ScopeGroupId::SHARED,
                tablet_id: TabletId(1),
                slot_range: range,
                scope_filter: None,
                seq_range: SeqRange::new(TabletSeq(1), TabletSeq(2)).expect("1..=2"),
                time_range: TimeRange::inclusive(0, 5_000).expect("tr"),
            }),
            Err(ContractError::ReadWatermarkNotReached {
                committed_seq: TabletSeq(1),
                required_seq: TabletSeq(2),
                ..
            })
        ));

        // Step 7: Exporting 1..=1 from clamped n1 yields ONLY cpu=100.0 (zero divergent 999.0 or divergent_only)!
        let (hdr, chunks) = n1
            .export_logical_slice(&LogicalSliceSelector {
                scope_group: ScopeGroupId::SHARED,
                tablet_id: TabletId(1),
                slot_range: range,
                scope_filter: None,
                seq_range: SeqRange::new(TabletSeq(1), TabletSeq(1)).expect("1..=1"),
                time_range: TimeRange::inclusive(0, 5_000).expect("tr"),
            })
            .expect("clamped export");
        assert_eq!(chunks.len(), 1);
        assert_eq!(chunks[0].series_defs.len(), 1);
        assert_eq!(chunks[0].series_defs[0].series_id, def_cpu.series_id);
        assert_eq!(chunks[0].samples.len(), 1);
        assert_eq!(chunks[0].samples[0].value, SampleValue::Float(100.0));

        let ms = n3.install_logical_slice(&hdr, &chunks).expect("n3 install");
        assert!(ms.fully_caught_up);

        let n3_view = n3
            .open_read_view(
                TabletId(1),
                ScopeId(2),
                ReadWatermark::new(Epoch(3), TabletSeq(1)),
            )
            .expect("n3 view");
        let recovered_pts = n3_view
            .query_series_samples(
                def_cpu.series_id,
                TimeRange::inclusive(0, 5_000).expect("tr"),
            )
            .expect("pts");
        assert_eq!(recovered_pts.len(), 1);
        assert_eq!(recovered_pts[0].value, SampleValue::Float(100.0));

        // Step 8: Now that active pair coverage is complete, n1 is authorized to wipe & rebuild as Learner!
        assert!(matches!(
            decide_rejoin_disposition(
                &n1.tablet_fence_state(TabletId(1)).expect("s").lineage,
                &auth_lineage,
                true
            ),
            RejoinDisposition::WipeAndRebuildAsLearner { .. }
        ));
        n1.remove_tablet(TabletId(1)).expect("wipe n1");
    }

    #[test]
    fn def3_backfilling_max_local_inheritance_catalog_restore_and_role_guards() {
        let clock = Arc::new(SimClock::new(2_000_000_000));
        let range = SlotRange::new(0, 127).expect("range");
        let mut eng =
            MemTabletEngine::new(Arc::clone(&clock), RetryLedgerConfig::default()).expect("eng");

        // 1) Backfilling secondary inherits max_local=500 on SlotId(8), accepts new series on SlotId(9),
        // then promotes during M2 -> SlotId(8) allocates 501 AND existing SlotId(9) series reuses its exact SeriesId!
        let mut inherited = BTreeMap::new();
        inherited.insert(SlotId(8), 500);
        let cov = CoverageManifest::new_enrolling_with_backfill(
            ScopeGroupId::SHARED,
            TabletId(10),
            range,
            Epoch(2),
            TabletSeq(20),
            Some(TimeRange::inclusive(0, 1_000).expect("tr")),
            NodeId(1),
        )
        .expect("cov");
        eng.register_tablet(TabletRegistration::backfilling_secondary(
            ScopeGroupId::SHARED,
            TabletId(10),
            range,
            Epoch(2),
            TabletSeq(20),
            inherited,
            cov,
        ))
        .expect("reg backfilling");

        let existing_def = SeriesDef::new(
            ScopeId(2),
            SeriesId::encode(SlotId(9), 1).expect("sid"),
            vec![CanonicalLabel::new("__name__", "existing_metric").expect("l")],
            OriginSeq::new(Epoch(2), TabletSeq(21), 0),
        )
        .expect("def");
        let rep = eng.apply_node_replicate_batch(NodeReplicateBatch {
            frames: vec![TabletReplicateFrame {
                tablet_id: TabletId(10),
                epoch: Epoch(2),
                tablet_seq: TabletSeq(21),
                scope_id: ScopeId(2),
                sub_batch_id: SubBatchId(700),
                payload_sha256: [0x77; 32],
                inline_series_defs: vec![existing_def.clone()],
                samples: vec![TimedSample {
                    series_id: existing_def.series_id,
                    timestamp_ms: 2_000,
                    start_timestamp_ms: 0,
                    value: SampleValue::Float(5.0),
                    origin: OriginSeq::new(Epoch(2), TabletSeq(21), 0),
                }],
                piggybacked_committed_seq: TabletSeq(21),
                exemplars: Vec::new(),
            }],
        });
        assert!(rep.results[0].is_ok());

        eng.promote_to_primary(TabletId(10), Epoch(3))
            .expect("promote");

        // Sub-case ①: SlotId(8) starts at inherited 500 + 1 = 501!
        let (new_s8, fresh_s8) = eng
            .allocate_series(
                TabletId(10),
                ScopeId(2),
                SlotId(8),
                vec![CanonicalLabel::new("__name__", "brand_new").expect("l")],
                OriginSeq::new(Epoch(3), TabletSeq(22), 0),
            )
            .expect("alloc s8");
        assert!(fresh_s8);
        assert_eq!(new_s8.series_id.local(), 501);

        // Sub-case ②: Writing existing_metric again on promoted primary REUSES existing SeriesId (fresh == false)!
        let (reused, fresh_reused) = eng
            .allocate_series(
                TabletId(10),
                ScopeId(2),
                SlotId(9),
                vec![CanonicalLabel::new("__name__", "existing_metric").expect("l")],
                OriginSeq::new(Epoch(3), TabletSeq(22), 1),
            )
            .expect("reuse s9");
        assert!(!fresh_reused);
        assert_eq!(reused.series_id, existing_def.series_id);

        // Sub-case ③: Learner, FencedIsolate, and RetainedSource are all rejected by promote_to_primary!
        eng.register_tablet(TabletRegistration::standard(
            ScopeGroupId::SHARED,
            TabletId(11),
            range,
            Epoch(1),
            TabletRole::Learner,
            CoverageManifest::new_full(ScopeGroupId::SHARED, TabletId(11), range, Epoch(1)),
        ))
        .expect("reg learner");
        assert!(matches!(
            eng.promote_to_primary(TabletId(11), Epoch(2)),
            Err(ContractError::RoleMismatch {
                actual: "Learner",
                ..
            })
        ));

        eng.register_tablet(TabletRegistration::standard(
            ScopeGroupId::SHARED,
            TabletId(12),
            range,
            Epoch(1),
            TabletRole::Secondary,
            CoverageManifest::new_full(ScopeGroupId::SHARED, TabletId(12), range, Epoch(1)),
        ))
        .expect("reg sec 12");
        eng.fence_tablet(TabletId(12), Epoch(2)).expect("fence 12");
        assert!(matches!(
            eng.promote_to_primary(TabletId(12), Epoch(3)),
            Err(ContractError::RoleMismatch {
                actual: "FencedIsolate",
                ..
            })
        ));

        eng.register_tablet(TabletRegistration::standard(
            ScopeGroupId::SHARED,
            TabletId(13),
            range,
            Epoch(1),
            TabletRole::Secondary,
            CoverageManifest::new_full(ScopeGroupId::SHARED, TabletId(13), range, Epoch(1)),
        ))
        .expect("reg sec 13");
        eng.mark_retained_source(TabletId(13), None)
            .expect("retained 13");
        assert!(matches!(
            eng.promote_to_primary(TabletId(13), Epoch(2)),
            Err(ContractError::RoleMismatch {
                actual: "RetainedSource",
                ..
            })
        ));
    }

    #[test]
    fn def5_slice_digest_catches_float_sign_nan_histogram_label_tampering_and_blocks_uncommitted_export(
    ) {
        let clock = Arc::new(SimClock::new(3_000_000_000));
        let range = SlotRange::new(0, 127).expect("range");
        let mut src =
            MemTabletEngine::new(Arc::clone(&clock), RetryLedgerConfig::default()).expect("src");
        src.register_tablet(TabletRegistration::standard(
            ScopeGroupId::SHARED,
            TabletId(20),
            range,
            Epoch(1),
            TabletRole::Primary,
            CoverageManifest::new_full(ScopeGroupId::SHARED, TabletId(20), range, Epoch(1)),
        ))
        .expect("reg src");

        let def_zero = make_def(ScopeId(2), 1, 1, "zero_metric");
        let def_nan = make_def(ScopeId(2), 1, 2, "nan_metric");
        let def_hist = make_def(ScopeId(2), 1, 3, "hist_metric");

        let nan_v1 = f64::from_bits(0x7ff8_0000_0000_0001);
        let nan_v2 = f64::from_bits(0x7ff8_0000_0000_0002);
        let hist = Arc::new(Histogram {
            schema: 3,
            zero_threshold: 0.001,
            sum: 12.5,
            reset_hint: ResetHint::No,
            positive_spans: vec![Span {
                offset: 0,
                length: 2,
            }],
            negative_spans: Vec::new(),
            custom_values: Vec::new(),
            counts: HistogramCounts::Integer {
                count: 5,
                zero_count: 1,
                positive_deltas: vec![2, 0],
                negative_deltas: Vec::new(),
            },
        });

        // Write seq=1 (committed) and seq=2 (LEFT UNCOMMITTED!)
        src.submit_node_write_batch(NodeWriteBatch {
            sub_batches: vec![
                TabletWriteSubBatch {
                    tablet_id: TabletId(20),
                    epoch: Epoch(1),
                    scope_id: ScopeId(2),
                    sub_batch_id: SubBatchId(1),
                    payload_sha256: [0xa1; 32],
                    series_defs: vec![def_zero.clone(), def_nan.clone(), def_hist.clone()],
                    samples: vec![
                        (def_zero.series_id, 1_000, SampleValue::Float(0.0)),
                        (def_nan.series_id, 1_000, SampleValue::Float(nan_v1)),
                        (
                            def_hist.series_id,
                            1_000,
                            SampleValue::Histogram(Arc::clone(&hist)),
                        ),
                    ],
                    exemplars: Vec::new(),
                },
                TabletWriteSubBatch {
                    tablet_id: TabletId(20),
                    epoch: Epoch(1),
                    scope_id: ScopeId(2),
                    sub_batch_id: SubBatchId(2),
                    payload_sha256: [0xa2; 32],
                    series_defs: Vec::new(),
                    samples: vec![(def_zero.series_id, 2_000, SampleValue::Float(777.0))],
                    exemplars: Vec::new(),
                },
            ],
        });
        src.advance_committed_seq(TabletId(20), Epoch(1), TabletSeq(1))
            .expect("commit 1");

        // 1) Requesting uncommitted seq=2 MUST fail with ReadWatermarkNotReached!
        assert!(matches!(
            src.export_logical_slice(&LogicalSliceSelector {
                scope_group: ScopeGroupId::SHARED,
                tablet_id: TabletId(20),
                slot_range: range,
                scope_filter: None,
                seq_range: SeqRange::new(TabletSeq(1), TabletSeq(2)).expect("1..=2"),
                time_range: TimeRange::inclusive(0, 5_000).expect("tr"),
            }),
            Err(ContractError::ReadWatermarkNotReached {
                committed_seq: TabletSeq(1),
                required_seq: TabletSeq(2),
                ..
            })
        ));

        let (hdr, chunks) = src
            .export_logical_slice(&LogicalSliceSelector {
                scope_group: ScopeGroupId::SHARED,
                tablet_id: TabletId(20),
                slot_range: range,
                scope_filter: None,
                seq_range: SeqRange::new(TabletSeq(1), TabletSeq(1)).expect("1..=1"),
                time_range: TimeRange::inclusive(0, 5_000).expect("tr"),
            })
            .expect("export 1..=1");

        let mut dst =
            MemTabletEngine::new(Arc::clone(&clock), RetryLedgerConfig::default()).expect("dst");
        dst.register_tablet(TabletRegistration::standard(
            ScopeGroupId::SHARED,
            TabletId(20),
            range,
            Epoch(1),
            TabletRole::Learner,
            CoverageManifest::new_full(ScopeGroupId::SHARED, TabletId(20), range, Epoch(1)),
        ))
        .expect("reg dst");

        // 2) Flip +0.0 to -0.0 -> caught by bit-exact float digest!
        let mut neg_zero_chunks = chunks.clone();
        neg_zero_chunks[0].samples[0].value = SampleValue::Float(-0.0);
        assert!(matches!(
            dst.install_logical_slice(&hdr, &neg_zero_chunks),
            Err(ContractError::SliceIntegrityMismatch(_))
        ));

        // 3) Change NaN payload bit -> caught!
        let mut nan_tampered = chunks.clone();
        nan_tampered[0].samples[1].value = SampleValue::Float(nan_v2);
        assert!(matches!(
            dst.install_logical_slice(&hdr, &nan_tampered),
            Err(ContractError::SliceIntegrityMismatch(_))
        ));

        // 4) Tamper histogram bucket delta -> caught!
        let mut hist_tampered = chunks.clone();
        let mut bad_h = (*hist).clone();
        bad_h.counts = HistogramCounts::Integer {
            count: 5,
            zero_count: 1,
            positive_deltas: vec![2, 1],
            negative_deltas: Vec::new(),
        };
        hist_tampered[0].samples[2].value = SampleValue::Histogram(Arc::new(bad_h));
        assert!(matches!(
            dst.install_logical_slice(&hdr, &hist_tampered),
            Err(ContractError::SliceIntegrityMismatch(_))
        ));

        // 5) Tamper SeriesDef label value -> caught!
        let mut label_tampered = chunks.clone();
        label_tampered[0].series_defs[0].canonical_labels[0].value = "tampered_name".to_string();
        assert!(matches!(
            dst.install_logical_slice(&hdr, &label_tampered),
            Err(ContractError::SliceIntegrityMismatch(_))
        ));

        // Untampered slice installs cleanly!
        assert!(dst.install_logical_slice(&hdr, &chunks).is_ok());
    }

    #[test]
    fn r2_def2_export_logical_slice_rejects_unbackfilled_hole_and_allows_covered_foreground_or_installed_range(
    ) {
        let clock = Arc::new(SimClock::new(4_000_000_000));
        let range = SlotRange::new(0, 127).expect("range");
        let mut replica =
            MemTabletEngine::new(Arc::clone(&clock), RetryLedgerConfig::default()).expect("eng");

        // Enroll Backfilling secondary at backfill_cut_seq = 50 (missing 1..=50 over [1_000, 3_999])
        let mut inherited = BTreeMap::new();
        inherited.insert(SlotId(2), 10);
        let cov = CoverageManifest::new_enrolling_with_backfill(
            ScopeGroupId::SHARED,
            TabletId(30),
            range,
            Epoch(2),
            TabletSeq(50),
            Some(TimeRange::inclusive(1_000, 3_999).expect("hist")),
            NodeId(1),
        )
        .expect("cov");
        replica
            .register_tablet(TabletRegistration::backfilling_secondary(
                ScopeGroupId::SHARED,
                TabletId(30),
                range,
                Epoch(2),
                TabletSeq(50),
                inherited,
                cov,
            ))
            .expect("reg");

        // Commit foreground writes 51..=52 over [4_000, 5_000]
        let fg_def = SeriesDef::new(
            ScopeId(2),
            SeriesId::encode(SlotId(2), 11).expect("sid"),
            vec![CanonicalLabel::new("__name__", "fg_metric").expect("l")],
            OriginSeq::new(Epoch(2), TabletSeq(51), 0),
        )
        .expect("fg_def");
        let rep = replica.apply_node_replicate_batch(NodeReplicateBatch {
            frames: vec![
                TabletReplicateFrame {
                    tablet_id: TabletId(30),
                    epoch: Epoch(2),
                    tablet_seq: TabletSeq(51),
                    scope_id: ScopeId(2),
                    sub_batch_id: SubBatchId(51),
                    payload_sha256: [0x51; 32],
                    inline_series_defs: vec![fg_def.clone()],
                    samples: vec![TimedSample {
                        series_id: fg_def.series_id,
                        timestamp_ms: 4_000,
                        start_timestamp_ms: 0,
                        value: SampleValue::Float(11.0),
                        origin: OriginSeq::new(Epoch(2), TabletSeq(51), 0),
                    }],
                    piggybacked_committed_seq: TabletSeq(51),
                    exemplars: Vec::new(),
                },
                TabletReplicateFrame {
                    tablet_id: TabletId(30),
                    epoch: Epoch(2),
                    tablet_seq: TabletSeq(52),
                    scope_id: ScopeId(2),
                    sub_batch_id: SubBatchId(52),
                    payload_sha256: [0x52; 32],
                    inline_series_defs: Vec::new(),
                    samples: vec![TimedSample {
                        series_id: fg_def.series_id,
                        timestamp_ms: 5_000,
                        start_timestamp_ms: 0,
                        value: SampleValue::Float(22.0),
                        origin: OriginSeq::new(Epoch(2), TabletSeq(52), 0),
                    }],
                    piggybacked_committed_seq: TabletSeq(52),
                    exemplars: Vec::new(),
                },
            ],
        });
        assert!(rep.results.iter().all(Result::is_ok));

        // 1) Requesting unbackfilled 1..=50 on Backfilling secondary -> MUST fail with CoverageGap!
        assert!(matches!(
            replica.export_logical_slice(&LogicalSliceSelector {
                scope_group: ScopeGroupId::SHARED,
                tablet_id: TabletId(30),
                slot_range: range,
                scope_filter: None,
                seq_range: SeqRange::new(TabletSeq(1), TabletSeq(50)).expect("1..=50"),
                time_range: TimeRange::inclusive(1_000, 3_999).expect("tr"),
            }),
            Err(ContractError::CoverageGap(_))
        ));

        // 2) Requesting locally durable & committed foreground range 51..=52 -> SUCCEEDS!
        let (_, fg_chunks) = replica
            .export_logical_slice(&LogicalSliceSelector {
                scope_group: ScopeGroupId::SHARED,
                tablet_id: TabletId(30),
                slot_range: range,
                scope_filter: None,
                seq_range: SeqRange::new(TabletSeq(51), TabletSeq(52)).expect("51..=52"),
                time_range: TimeRange::inclusive(4_000, 5_000).expect("fg_tr"),
            })
            .expect("export 51..=52 ok");
        assert_eq!(fg_chunks.len(), 1);
        assert_eq!(fg_chunks[0].samples.len(), 2);

        // Also verify: on a second Backfilling replica that installs 1..=50, exporting 1..=50 succeeds!
        let mut caught_up =
            MemTabletEngine::new(Arc::clone(&clock), RetryLedgerConfig::default()).expect("cu");
        let mut inherited2 = BTreeMap::new();
        inherited2.insert(SlotId(2), 10);
        let cov2 = CoverageManifest::new_enrolling_with_backfill(
            ScopeGroupId::SHARED,
            TabletId(30),
            range,
            Epoch(2),
            TabletSeq(50),
            Some(TimeRange::inclusive(1_000, 3_999).expect("hist")),
            NodeId(1),
        )
        .expect("cov2");
        caught_up
            .register_tablet(TabletRegistration::backfilling_secondary(
                ScopeGroupId::SHARED,
                TabletId(30),
                range,
                Epoch(2),
                TabletSeq(50),
                inherited2,
                cov2,
            ))
            .expect("reg cu");
        let hist_sel = LogicalSliceSelector {
            scope_group: ScopeGroupId::SHARED,
            tablet_id: TabletId(30),
            slot_range: range,
            scope_filter: None,
            seq_range: SeqRange::new(TabletSeq(1), TabletSeq(50)).expect("1..=50"),
            time_range: TimeRange::inclusive(1_000, 3_999).expect("tr"),
        };
        let hist_def = SeriesDef::new(
            ScopeId(2),
            SeriesId::encode(SlotId(2), 1).expect("sid"),
            vec![CanonicalLabel::new("__name__", "hist_metric").expect("l")],
            OriginSeq::new(Epoch(1), TabletSeq(1), 0),
        )
        .expect("hist_def");
        let hist_chunks = vec![LogicalSliceChunk {
            scope_id: ScopeId(2),
            series_defs: vec![hist_def.clone()],
            samples: vec![TimedSample {
                series_id: hist_def.series_id,
                timestamp_ms: 2_000,
                start_timestamp_ms: 0,
                value: SampleValue::Float(1.0),
                origin: OriginSeq::new(Epoch(1), TabletSeq(1), 0),
            }],
            exemplars: Vec::new(),
        }];
        let hist_hdr = LogicalSliceHeader {
            selector: hist_sel.clone(),
            source_epoch: Epoch(1),
            max_local_by_slot: BTreeMap::from([(SlotId(2), 10)]),
            retry_ledger_entries: Vec::new(),
            chunk_count: 1,
            content_sha256: MemTabletEngine::<SimClock>::compute_chunks_digest(
                &hist_sel,
                &hist_chunks,
            ),
        };
        assert!(
            caught_up
                .install_logical_slice(&hist_hdr, &hist_chunks)
                .expect("inst")
                .fully_caught_up
        );
        assert!(caught_up.export_logical_slice(&hist_sel).is_ok());

        // 3) Transition to RetainedSource (still missing 1..=50) -> 1..=50 STILL rejected with CoverageGap,
        //    while 51..=52 STILL succeeds!
        replica
            .mark_retained_source(
                TabletId(30),
                Some(ReadWatermark::new(Epoch(2), TabletSeq(52))),
            )
            .expect("mark retained");
        assert!(matches!(
            replica.export_logical_slice(&LogicalSliceSelector {
                scope_group: ScopeGroupId::SHARED,
                tablet_id: TabletId(30),
                slot_range: range,
                scope_filter: None,
                seq_range: SeqRange::new(TabletSeq(1), TabletSeq(50)).expect("1..=50"),
                time_range: TimeRange::inclusive(1_000, 3_999).expect("tr"),
            }),
            Err(ContractError::CoverageGap(_))
        ));
        assert!(replica
            .export_logical_slice(&LogicalSliceSelector {
                scope_group: ScopeGroupId::SHARED,
                tablet_id: TabletId(30),
                slot_range: range,
                scope_filter: None,
                seq_range: SeqRange::new(TabletSeq(51), TabletSeq(52)).expect("51..=52"),
                time_range: TimeRange::inclusive(4_000, 5_000).expect("fg_tr"),
            })
            .is_ok());
    }

    #[test]
    fn r3_def1_sync_committed_coverage_on_lost_ack_donors_and_duplicate_hit_piggyback() {
        let clock = Arc::new(SimClock::new(5_000_000_000));
        let range = SlotRange::new(0, 127).expect("range");

        // Sub-case A: Divergent n1 replicated seq=2 to n2, LOST the ACK (so n1.durable_seq=2, n1.committed_seq=1),
        // then wrote divergent (Epoch(1), seq=3), checkpointed to L0, and crashed.
        // After n2 promotes (rolling forward 1..=2) and loses its disk before backfilling n3,
        // n1 reconnects with mark_retained_source(Some((Epoch(1), 2))) -> MUST export 1..=2 cleanly while blocking seq=3!
        let mut n1 =
            MemTabletEngine::new(Arc::clone(&clock), RetryLedgerConfig::default()).expect("n1");
        n1.register_tablet(TabletRegistration::standard(
            ScopeGroupId::SHARED,
            TabletId(40),
            range,
            Epoch(1),
            TabletRole::Primary,
            CoverageManifest::new_full(ScopeGroupId::SHARED, TabletId(40), range, Epoch(1)),
        ))
        .expect("reg n1");

        let def = make_def(ScopeId(2), 3, 1, "latency_ms");
        n1.submit_node_write_batch(NodeWriteBatch {
            sub_batches: vec![
                TabletWriteSubBatch {
                    tablet_id: TabletId(40),
                    epoch: Epoch(1),
                    scope_id: ScopeId(2),
                    sub_batch_id: SubBatchId(1),
                    payload_sha256: [0x01; 32],
                    series_defs: vec![def.clone()],
                    samples: vec![(def.series_id, 1_000, SampleValue::Float(10.0))],
                    exemplars: Vec::new(),
                },
                TabletWriteSubBatch {
                    tablet_id: TabletId(40),
                    epoch: Epoch(1),
                    scope_id: ScopeId(2),
                    sub_batch_id: SubBatchId(2),
                    payload_sha256: [0x02; 32],
                    series_defs: Vec::new(),
                    samples: vec![(def.series_id, 2_000, SampleValue::Float(20.0))],
                    exemplars: Vec::new(),
                },
                TabletWriteSubBatch {
                    tablet_id: TabletId(40),
                    epoch: Epoch(1),
                    scope_id: ScopeId(2),
                    sub_batch_id: SubBatchId(3),
                    payload_sha256: [0x03; 32],
                    series_defs: Vec::new(),
                    samples: vec![(def.series_id, 3_000, SampleValue::Float(999.0))],
                    exemplars: Vec::new(),
                },
            ],
        });
        // Only seq=1 ACK arrived at n1 before crash!
        n1.advance_committed_seq(TabletId(40), Epoch(1), TabletSeq(1))
            .expect("commit 1");
        n1.sim_step_checkpoint_l0().expect("flush l0");

        n1.fence_tablet(TabletId(40), Epoch(3)).expect("fence n1");
        n1.mark_retained_source(
            TabletId(40),
            Some(ReadWatermark::new(Epoch(1), TabletSeq(2))),
        )
        .expect("mark clamped n1");

        let (_, exported_1_2) = n1
            .export_logical_slice(&LogicalSliceSelector {
                scope_group: ScopeGroupId::SHARED,
                tablet_id: TabletId(40),
                slot_range: range,
                scope_filter: None,
                seq_range: SeqRange::new(TabletSeq(1), TabletSeq(2)).expect("1..=2"),
                time_range: TimeRange::inclusive(0, 5_000).expect("tr"),
            })
            .expect("clamped lost-ack export 1..=2 must succeed");
        assert_eq!(exported_1_2[0].samples.len(), 2);

        // Divergent seq=3 is still strictly rejected!
        assert!(matches!(
            n1.export_logical_slice(&LogicalSliceSelector {
                scope_group: ScopeGroupId::SHARED,
                tablet_id: TabletId(40),
                slot_range: range,
                scope_filter: None,
                seq_range: SeqRange::new(TabletSeq(1), TabletSeq(3)).expect("1..=3"),
                time_range: TimeRange::inclusive(0, 5_000).expect("tr"),
            }),
            Err(ContractError::ReadWatermarkNotReached {
                committed_seq: TabletSeq(2),
                required_seq: TabletSeq(3),
                ..
            })
        ));

        // Sub-case B: Clean secondary lagging 1 RTT on piggyback (`durable_seq=2, committed_seq=1`)
        // + Sub-case C: Secondary DuplicateHit piggybacking `committed_seq=2`!
        let mut sec_dup =
            MemTabletEngine::new(Arc::clone(&clock), RetryLedgerConfig::default()).expect("sec");
        sec_dup
            .register_tablet(TabletRegistration::standard(
                ScopeGroupId::SHARED,
                TabletId(41),
                range,
                Epoch(1),
                TabletRole::Secondary,
                CoverageManifest::new_full(ScopeGroupId::SHARED, TabletId(41), range, Epoch(1)),
            ))
            .expect("reg 41");
        let frame1 = TabletReplicateFrame {
            tablet_id: TabletId(41),
            epoch: Epoch(1),
            tablet_seq: TabletSeq(1),
            scope_id: ScopeId(2),
            sub_batch_id: SubBatchId(11),
            payload_sha256: [0x11; 32],
            inline_series_defs: vec![def.clone()],
            samples: vec![TimedSample {
                series_id: def.series_id,
                timestamp_ms: 1_000,
                start_timestamp_ms: 0,
                value: SampleValue::Float(10.0),
                origin: OriginSeq::new(Epoch(1), TabletSeq(1), 0),
            }],
            piggybacked_committed_seq: TabletSeq::ZERO, // initially uncommitted on 1st RTT,
            exemplars: Vec::new(),
        };
        sec_dup.apply_node_replicate_batch(NodeReplicateBatch {
            frames: vec![frame1.clone()],
        });
        assert_eq!(
            sec_dup
                .tablet_coverage(TabletId(41))
                .expect("cov")
                .committed_seq,
            TabletSeq::ZERO
        );

        // Retry of same frame1 now piggybacks committed_seq = 1 -> hits DuplicateHit branch and MUST sync coverage!
        let mut frame1_retry = frame1;
        frame1_retry.piggybacked_committed_seq = TabletSeq(1);
        sec_dup.apply_node_replicate_batch(NodeReplicateBatch {
            frames: vec![frame1_retry],
        });
        assert_eq!(
            sec_dup
                .tablet_coverage(TabletId(41))
                .expect("cov")
                .committed_seq,
            TabletSeq(1)
        );
        assert!(sec_dup
            .export_logical_slice(&LogicalSliceSelector {
                scope_group: ScopeGroupId::SHARED,
                tablet_id: TabletId(41),
                slot_range: range,
                scope_filter: None,
                seq_range: SeqRange::new(TabletSeq(1), TabletSeq(1)).expect("1..=1"),
                time_range: TimeRange::inclusive(0, 2_000).expect("tr"),
            })
            .is_ok());

        // Add frame 2 with piggyback still at 1 (`durable_seq=2, committed_seq=1`), then mark_retained_source(None)
        sec_dup.apply_node_replicate_batch(NodeReplicateBatch {
            frames: vec![TabletReplicateFrame {
                tablet_id: TabletId(41),
                epoch: Epoch(1),
                tablet_seq: TabletSeq(2),
                scope_id: ScopeId(2),
                sub_batch_id: SubBatchId(12),
                payload_sha256: [0x12; 32],
                inline_series_defs: Vec::new(),
                samples: vec![TimedSample {
                    series_id: def.series_id,
                    timestamp_ms: 2_000,
                    start_timestamp_ms: 0,
                    value: SampleValue::Float(20.0),
                    origin: OriginSeq::new(Epoch(1), TabletSeq(2), 0),
                }],
                piggybacked_committed_seq: TabletSeq(1),
                exemplars: Vec::new(),
            }],
        });
        sec_dup
            .mark_retained_source(TabletId(41), None)
            .expect("clean retained");
        let (_, clean_1_2) = sec_dup
            .export_logical_slice(&LogicalSliceSelector {
                scope_group: ScopeGroupId::SHARED,
                tablet_id: TabletId(41),
                slot_range: range,
                scope_filter: None,
                seq_range: SeqRange::new(TabletSeq(1), TabletSeq(2)).expect("1..=2"),
                time_range: TimeRange::inclusive(0, 3_000).expect("tr"),
            })
            .expect("clean donor 1..=2 must succeed");
        assert_eq!(clean_1_2[0].samples.len(), 2);
    }

    #[test]
    fn r3_def2_learner_multi_slice_install_wal_tail_catchup_and_promotion_to_primary() {
        let clock = Arc::new(SimClock::new(6_000_000_000));
        let range = SlotRange::new(0, 127).expect("range");

        // Prepare authoritative source Primary with 1..=50 committed, then 51..=52 WAL tail!
        let mut src =
            MemTabletEngine::new(Arc::clone(&clock), RetryLedgerConfig::default()).expect("src");
        src.register_tablet(TabletRegistration::standard(
            ScopeGroupId::SHARED,
            TabletId(50),
            range,
            Epoch(1),
            TabletRole::Primary,
            CoverageManifest::new_full(ScopeGroupId::SHARED, TabletId(50), range, Epoch(1)),
        ))
        .expect("reg src");

        let (def, _) = src
            .allocate_series(
                TabletId(50),
                ScopeId(2),
                SlotId(6),
                vec![CanonicalLabel::new("__name__", "qps").expect("l")],
                OriginSeq::new(Epoch(1), TabletSeq(1), 0),
            )
            .expect("alloc");

        for seq in 1..=50u64 {
            let defs = if seq == 1 {
                vec![def.clone()]
            } else {
                Vec::new()
            };
            let out = src.submit_node_write_batch(NodeWriteBatch {
                sub_batches: vec![TabletWriteSubBatch {
                    tablet_id: TabletId(50),
                    epoch: Epoch(1),
                    scope_id: ScopeId(2),
                    sub_batch_id: SubBatchId(u128::from(seq)),
                    payload_sha256: [seq as u8; 32],
                    series_defs: defs,
                    samples: vec![(
                        def.series_id,
                        (seq as i64) * 1_000,
                        SampleValue::Float(seq as f64),
                    )],
                    exemplars: Vec::new(),
                }],
            });
            assert!(out.results[0].is_ok());
        }
        src.advance_committed_seq(TabletId(50), Epoch(1), TabletSeq(50))
            .expect("commit 50");

        let sel_1_25 = LogicalSliceSelector {
            scope_group: ScopeGroupId::SHARED,
            tablet_id: TabletId(50),
            slot_range: range,
            scope_filter: None,
            seq_range: SeqRange::new(TabletSeq(1), TabletSeq(25)).expect("1..=25"),
            time_range: TimeRange::inclusive(1_000, 25_000).expect("t1"),
        };
        let sel_26_50 = LogicalSliceSelector {
            scope_group: ScopeGroupId::SHARED,
            tablet_id: TabletId(50),
            slot_range: range,
            scope_filter: None,
            seq_range: SeqRange::new(TabletSeq(26), TabletSeq(50)).expect("26..=50"),
            time_range: TimeRange::inclusive(26_000, 50_000).expect("t2"),
        };
        let (hdr1, chunks1) = src.export_logical_slice(&sel_1_25).expect("exp 1..=25");
        let (hdr2, chunks2) = src.export_logical_slice(&sel_26_50).expect("exp 26..=50");

        // Step 1: Register empty Learner on target node
        let mut learner =
            MemTabletEngine::new(Arc::clone(&clock), RetryLedgerConfig::default()).expect("lrn");
        learner
            .register_tablet(TabletRegistration::standard(
                ScopeGroupId::SHARED,
                TabletId(50),
                range,
                Epoch(1),
                TabletRole::Learner,
                CoverageManifest::new_full(ScopeGroupId::SHARED, TabletId(50), range, Epoch(1)),
            ))
            .expect("reg learner");

        // Guard check: attempting to install 26..=50 BEFORE 1..=25 (unaccounted gap 1..=25) MUST fail!
        assert_eq!(
            learner.install_logical_slice(&hdr2, &chunks2),
            Err(ContractError::NonContiguousTabletSeq {
                tablet_id: TabletId(50),
                expected_next: TabletSeq(1),
                actual: TabletSeq(26),
            })
        );

        // Step 2: Install slice 1..=25 then slice 26..=50 sequentially!
        let m1 = learner
            .install_logical_slice(&hdr1, &chunks1)
            .expect("inst 1..=25");
        assert_eq!(m1.committed_seq, TabletSeq(25));
        let m2 = learner
            .install_logical_slice(&hdr2, &chunks2)
            .expect("inst 26..=50");
        assert_eq!(m2.committed_seq, TabletSeq(50));
        assert!(m2.fully_caught_up);

        // Step 3: Stream WAL tail replication frames 51..=52 directly into Learner!
        let tail_out = learner.apply_node_replicate_batch(NodeReplicateBatch {
            frames: vec![
                TabletReplicateFrame {
                    tablet_id: TabletId(50),
                    epoch: Epoch(1),
                    tablet_seq: TabletSeq(51),
                    scope_id: ScopeId(2),
                    sub_batch_id: SubBatchId(51),
                    payload_sha256: [51u8; 32],
                    inline_series_defs: Vec::new(),
                    samples: vec![TimedSample {
                        series_id: def.series_id,
                        timestamp_ms: 51_000,
                        start_timestamp_ms: 0,
                        value: SampleValue::Float(51.0),
                        origin: OriginSeq::new(Epoch(1), TabletSeq(51), 0),
                    }],
                    piggybacked_committed_seq: TabletSeq(51),
                    exemplars: Vec::new(),
                },
                TabletReplicateFrame {
                    tablet_id: TabletId(50),
                    epoch: Epoch(1),
                    tablet_seq: TabletSeq(52),
                    scope_id: ScopeId(2),
                    sub_batch_id: SubBatchId(52),
                    payload_sha256: [52u8; 32],
                    inline_series_defs: Vec::new(),
                    samples: vec![TimedSample {
                        series_id: def.series_id,
                        timestamp_ms: 52_000,
                        start_timestamp_ms: 0,
                        value: SampleValue::Float(52.0),
                        origin: OriginSeq::new(Epoch(1), TabletSeq(52), 0),
                    }],
                    piggybacked_committed_seq: TabletSeq(52),
                    exemplars: Vec::new(),
                },
            ],
        });
        assert!(tail_out.results.iter().all(Result::is_ok));

        // Step 4: Graduate Learner -> Secondary in Epoch 2, then promote Secondary -> Primary in Epoch 3!
        learner
            .promote_learner_to_secondary(TabletId(50), Epoch(2))
            .expect("graduate learner->secondary");
        learner
            .promote_to_primary(TabletId(50), Epoch(3))
            .expect("promote secondary->primary");

        // Step 5: Write seq=53 on new Primary (reusing existing SeriesId!) and read back all 53 points!
        let (reused_def, fresh) = learner
            .allocate_series(
                TabletId(50),
                ScopeId(2),
                SlotId(6),
                vec![CanonicalLabel::new("__name__", "qps").expect("l")],
                OriginSeq::new(Epoch(3), TabletSeq(53), 0),
            )
            .expect("reuse qps");
        assert!(!fresh);
        assert_eq!(reused_def.series_id, def.series_id);

        let w53 = learner.submit_node_write_batch(NodeWriteBatch {
            sub_batches: vec![TabletWriteSubBatch {
                tablet_id: TabletId(50),
                epoch: Epoch(3),
                scope_id: ScopeId(2),
                sub_batch_id: SubBatchId(53),
                payload_sha256: [53u8; 32],
                series_defs: Vec::new(),
                samples: vec![(def.series_id, 53_000, SampleValue::Float(53.0))],
                exemplars: Vec::new(),
            }],
        });
        assert!(w53.results[0].is_ok());
        learner
            .advance_committed_seq(TabletId(50), Epoch(3), TabletSeq(53))
            .expect("commit 53");

        let view = learner
            .open_read_view(
                TabletId(50),
                ScopeId(2),
                ReadWatermark::new(Epoch(3), TabletSeq(53)),
            )
            .expect("open view 1..=53");
        let pts = view
            .query_series_samples(
                def.series_id,
                TimeRange::inclusive(1_000, 60_000).expect("tr"),
            )
            .expect("query all");
        assert_eq!(pts.len(), 53);
        assert_eq!(pts[0].value, SampleValue::Float(1.0));
        assert_eq!(pts[52].value, SampleValue::Float(53.0));
    }

    #[test]
    fn incumbent_epoch_advance_replicates_uncommitted_tail_with_preserved_origin_epoch() {
        let clock = Arc::new(SimClock::new(7_000_000_000));
        let range = SlotRange::new(0, 127).expect("range");

        let mut primary =
            MemTabletEngine::new(Arc::clone(&clock), RetryLedgerConfig::default()).expect("p");
        primary
            .register_tablet(TabletRegistration::standard(
                ScopeGroupId::SHARED,
                TabletId(60),
                range,
                Epoch(1),
                TabletRole::Primary,
                CoverageManifest::new_full(ScopeGroupId::SHARED, TabletId(60), range, Epoch(1)),
            ))
            .expect("reg p");

        let (def, _) = primary
            .allocate_series(
                TabletId(60),
                ScopeId(2),
                SlotId(4),
                vec![CanonicalLabel::new("__name__", "rpc_total").expect("l")],
                OriginSeq::new(Epoch(1), TabletSeq(1), 0),
            )
            .expect("alloc");

        // Primary commits seq=1..=2 and writes uncommitted seq=3 in Epoch(1) before S1 fails!
        primary.submit_node_write_batch(NodeWriteBatch {
            sub_batches: vec![
                TabletWriteSubBatch {
                    tablet_id: TabletId(60),
                    epoch: Epoch(1),
                    scope_id: ScopeId(2),
                    sub_batch_id: SubBatchId(1),
                    payload_sha256: [0x01; 32],
                    series_defs: vec![def.clone()],
                    samples: vec![(def.series_id, 1_000, SampleValue::Float(1.0))],
                    exemplars: Vec::new(),
                },
                TabletWriteSubBatch {
                    tablet_id: TabletId(60),
                    epoch: Epoch(1),
                    scope_id: ScopeId(2),
                    sub_batch_id: SubBatchId(2),
                    payload_sha256: [0x02; 32],
                    series_defs: Vec::new(),
                    samples: vec![(def.series_id, 2_000, SampleValue::Float(2.0))],
                    exemplars: Vec::new(),
                },
                TabletWriteSubBatch {
                    tablet_id: TabletId(60),
                    epoch: Epoch(1),
                    scope_id: ScopeId(2),
                    sub_batch_id: SubBatchId(3),
                    payload_sha256: [0x03; 32],
                    series_defs: Vec::new(),
                    samples: vec![(def.series_id, 3_000, SampleValue::Float(3.0))],
                    exemplars: Vec::new(),
                },
            ],
        });
        primary
            .advance_committed_seq(TabletId(60), Epoch(1), TabletSeq(2))
            .expect("commit 2");

        // Incumbent Primary advances in-place to Epoch(2), keeping allocator & uncommitted seq=3!
        primary
            .advance_incumbent_epoch(TabletId(60), Epoch(2))
            .expect("incumbent e2");
        assert_eq!(
            primary
                .tablet_fence_state(TabletId(60))
                .expect("f")
                .installed_epoch,
            Epoch(2)
        );
        assert_eq!(
            primary
                .tablet_fence_state(TabletId(60))
                .expect("f")
                .durable_seq,
            TabletSeq(3)
        );

        // Enroll S2 as BackfillingSecondary at backfill_cut_seq = 2 in Epoch(2) and sync portable RetryLedger!
        let mut s2 =
            MemTabletEngine::new(Arc::clone(&clock), RetryLedgerConfig::default()).expect("s2");
        let s2_cov = CoverageManifest::new_enrolling_with_backfill(
            ScopeGroupId::SHARED,
            TabletId(60),
            range,
            Epoch(2),
            TabletSeq(2),
            Some(TimeRange::inclusive(1_000, 2_000).expect("hist")),
            NodeId(1),
        )
        .expect("s2_cov");
        s2.register_tablet(TabletRegistration::backfilling_secondary(
            ScopeGroupId::SHARED,
            TabletId(60),
            range,
            Epoch(2),
            TabletSeq(2),
            primary
                .tablet_fence_state(TabletId(60))
                .expect("f")
                .max_local_by_slot
                .clone(),
            s2_cov,
        ))
        .expect("reg s2");

        let ledger_snap = primary
            .export_portable_retry_ledger(TabletId(60))
            .expect("export ledger");
        // Only committed 1..=2 are exported in handshake so uncommitted seq=3 is NOT skipped on S2!
        assert_eq!(ledger_snap.len(), 2);
        s2.install_portable_retry_ledger(TabletId(60), &ledger_snap)
            .expect("install ledger");

        // Primary writes a new Epoch(2) batch seq=4, and replicates BOTH old-epoch tail seq=3 (origin.epoch=1)
        // and new-epoch seq=4 (origin.epoch=2) inside Epoch(2) frames to S2!
        primary.submit_node_write_batch(NodeWriteBatch {
            sub_batches: vec![TabletWriteSubBatch {
                tablet_id: TabletId(60),
                epoch: Epoch(2),
                scope_id: ScopeId(2),
                sub_batch_id: SubBatchId(4),
                payload_sha256: [0x04; 32],
                series_defs: Vec::new(),
                samples: vec![(def.series_id, 4_000, SampleValue::Float(4.0))],
                exemplars: Vec::new(),
            }],
        });

        let rep_out = s2.apply_node_replicate_batch(NodeReplicateBatch {
            frames: vec![
                TabletReplicateFrame {
                    tablet_id: TabletId(60),
                    epoch: Epoch(2),
                    tablet_seq: TabletSeq(3),
                    scope_id: ScopeId(2),
                    sub_batch_id: SubBatchId(3),
                    payload_sha256: [0x03; 32],
                    inline_series_defs: vec![def.clone()],
                    samples: vec![TimedSample {
                        series_id: def.series_id,
                        timestamp_ms: 3_000,
                        start_timestamp_ms: 0,
                        value: SampleValue::Float(3.0),
                        origin: OriginSeq::new(Epoch(1), TabletSeq(3), 0),
                    }],
                    piggybacked_committed_seq: TabletSeq(2),
                    exemplars: Vec::new(),
                },
                TabletReplicateFrame {
                    tablet_id: TabletId(60),
                    epoch: Epoch(2),
                    tablet_seq: TabletSeq(4),
                    scope_id: ScopeId(2),
                    sub_batch_id: SubBatchId(4),
                    payload_sha256: [0x04; 32],
                    inline_series_defs: Vec::new(),
                    samples: vec![TimedSample {
                        series_id: def.series_id,
                        timestamp_ms: 4_000,
                        start_timestamp_ms: 0,
                        value: SampleValue::Float(4.0),
                        origin: OriginSeq::new(Epoch(2), TabletSeq(4), 0),
                    }],
                    piggybacked_committed_seq: TabletSeq(4),
                    exemplars: Vec::new(),
                },
            ],
        });
        assert!(rep_out.results.iter().all(Result::is_ok));
        primary
            .advance_committed_seq(TabletId(60), Epoch(2), TabletSeq(4))
            .expect("p commit 4");

        // Verify S2's LineageHistory on 3..=4 recorded (Epoch(1), 3..=3) then (Epoch(2), 4..=4),
        // matching Primary's authoritative lineage!
        let p_lineage = &primary.tablet_fence_state(TabletId(60)).expect("p").lineage;
        let s2_lineage = &s2.tablet_fence_state(TabletId(60)).expect("s2").lineage;
        assert_eq!(
            crate::fence::evaluate_lineage(s2_lineage, p_lineage),
            crate::fence::LineageVerdict::CleanPrefix {
                catchup_from_seq: TabletSeq(5),
            }
        );

        // Regressing origin.epoch (e.g., origin.epoch=1 after lineage reached Epoch(2) at seq=4) MUST fail!
        let bad_regress = s2.apply_node_replicate_batch(NodeReplicateBatch {
            frames: vec![TabletReplicateFrame {
                tablet_id: TabletId(60),
                epoch: Epoch(2),
                tablet_seq: TabletSeq(5),
                scope_id: ScopeId(2),
                sub_batch_id: SubBatchId(5),
                payload_sha256: [0x05; 32],
                inline_series_defs: Vec::new(),
                samples: vec![TimedSample {
                    series_id: def.series_id,
                    timestamp_ms: 5_000,
                    start_timestamp_ms: 0,
                    value: SampleValue::Float(5.0),
                    origin: OriginSeq::new(Epoch(1), TabletSeq(5), 0),
                }],
                piggybacked_committed_seq: TabletSeq(4),
                exemplars: Vec::new(),
            }],
        });
        assert!(matches!(
            bad_regress.results[0],
            Err(ContractError::CorruptFormat(_))
        ));
    }

    #[test]
    fn portable_retry_ledger_handshake_preserves_idempotency_across_m2_failover() {
        let p_clock = Arc::new(SimClock::new(100_000_000_000)); // 100s
        let s2_clock = Arc::new(SimClock::new(5_000_000_000)); // freshly booted at 5s
        let range = SlotRange::new(0, 127).expect("range");

        let mut primary =
            MemTabletEngine::new(Arc::clone(&p_clock), RetryLedgerConfig::default()).expect("p");
        primary
            .register_tablet(TabletRegistration::standard(
                ScopeGroupId::SHARED,
                TabletId(61),
                range,
                Epoch(1),
                TabletRole::Primary,
                CoverageManifest::new_full(ScopeGroupId::SHARED, TabletId(61), range, Epoch(1)),
            ))
            .expect("reg p");

        let def = make_def(ScopeId(2), 1, 1, "orders_total");
        primary.submit_node_write_batch(NodeWriteBatch {
            sub_batches: vec![TabletWriteSubBatch {
                tablet_id: TabletId(61),
                epoch: Epoch(1),
                scope_id: ScopeId(2),
                sub_batch_id: SubBatchId(888),
                payload_sha256: [0x88; 32],
                series_defs: vec![def.clone()],
                samples: vec![(def.series_id, 1_000, SampleValue::Float(10.0))],
                exemplars: Vec::new(),
            }],
        });
        primary
            .advance_committed_seq(TabletId(61), Epoch(1), TabletSeq(1))
            .expect("commit 1");
        p_clock.advance_ms(2_000);

        // S2 enrolls as BackfillingSecondary in Epoch(2) and installs portable RetryLedger from Primary
        let mut s2 =
            MemTabletEngine::new(Arc::clone(&s2_clock), RetryLedgerConfig::default()).expect("s2");
        let cov = CoverageManifest::new_enrolling_with_backfill(
            ScopeGroupId::SHARED,
            TabletId(61),
            range,
            Epoch(2),
            TabletSeq(1),
            Some(TimeRange::inclusive(1_000, 1_000).expect("tr")),
            NodeId(1),
        )
        .expect("cov");
        s2.register_tablet(TabletRegistration::backfilling_secondary(
            ScopeGroupId::SHARED,
            TabletId(61),
            range,
            Epoch(2),
            TabletSeq(1),
            primary
                .tablet_fence_state(TabletId(61))
                .expect("f")
                .max_local_by_slot
                .clone(),
            cov,
        ))
        .expect("reg s2");

        let exported = primary
            .export_portable_retry_ledger(TabletId(61))
            .expect("export");
        s2.install_portable_retry_ledger(TabletId(61), &exported)
            .expect("install");

        // Primary fails before backfill finishes (M2); S2 promotes to Primary in Epoch(3)!
        s2.promote_to_primary(TabletId(61), Epoch(3))
            .expect("promote s2");

        // Client retries SubBatchId(888) on S2 -> deduplicated_from_ledger == true, original (Epoch(1), Seq(1)) returned!
        let retry_ok = s2.submit_node_write_batch(NodeWriteBatch {
            sub_batches: vec![TabletWriteSubBatch {
                tablet_id: TabletId(61),
                epoch: Epoch(3),
                scope_id: ScopeId(2),
                sub_batch_id: SubBatchId(888),
                payload_sha256: [0x88; 32],
                series_defs: Vec::new(),
                samples: Vec::new(),
                exemplars: Vec::new(),
            }],
        });
        assert_eq!(
            retry_ok.results[0],
            Ok(TabletWriteDurableAck {
                tablet_id: TabletId(61),
                receipt: SubBatchReceipt {
                    epoch: Epoch(1),
                    tablet_seq: TabletSeq(1),
                },
                deduplicated_from_ledger: true,
            })
        );
        assert_eq!(
            s2.tablet_fence_state(TabletId(61)).expect("f").durable_seq,
            TabletSeq(1)
        );

        // Mismatched digest for SubBatchId(888) fails with PayloadDigestMismatch!
        let retry_bad = s2.submit_node_write_batch(NodeWriteBatch {
            sub_batches: vec![TabletWriteSubBatch {
                tablet_id: TabletId(61),
                epoch: Epoch(3),
                scope_id: ScopeId(2),
                sub_batch_id: SubBatchId(888),
                payload_sha256: [0x99; 32],
                series_defs: Vec::new(),
                samples: Vec::new(),
                exemplars: Vec::new(),
            }],
        });
        assert!(matches!(
            retry_bad.results[0],
            Err(ContractError::PayloadDigestMismatch(_))
        ));
    }
}

// SPDX-License-Identifier: Apache-2.0
//! Multi-tablet persistent storage engine (`PersistentTabletPool<F, C>`) implementing
//! `TabletStorageEngine` and `SimStepEngine` over `hourwing-faultfs::Fs` (M1-G5).

use crate::codec::{compute_logical_slice_digest, upsert_lww};
use crate::compaction::{
    execute_l1_compaction_with_writer, l0_part_filename, l1_part_filename, plan_next_compaction,
    split_l0_parts_to_l1, CompactionExecution, CompactionPlannerConfig, CompactionTask,
    ScopeTierClassifier, ScopeTierConfig,
};
#[cfg(test)]
use crate::l0_part::write_l0_part_file;
use crate::l0_part::{
    write_l0_part_file_with_exemplars, L0PartReader, L0ScopeInput, WindowQueryError,
    WindowQueryOutcome,
};
#[cfg(test)]
use crate::l1_part::write_l1_part_file;
use crate::l1_part::{write_l1_part_file_with_exemplars, L1PartBuildParams, L1PartReader};
#[cfg(test)]
use crate::manifest::publish_manifest_ordered;
use crate::manifest::{
    is_catalog_file_name, publish_encoded_manifest, read_manifest_with_bounds,
    remove_obsolete_files, restore_retry_ledger, snapshot_retry_ledger, CatalogRoot,
    NodeManifestSnapshot, PartOutputs, SyncedParts, TabletManifestEntry,
};
use crate::part_pages::{PartPagesCache, PartPagesCacheStats, DEFAULT_PART_PAGES_CACHE_BYTES};
use crate::wal::{
    append_compact_primary_floats_frame_into, append_compact_secondary_floats_frame_into,
    append_wal_frame_into, parse_wal_segment_filename, scan_wal_segment, stabilize_recovered_wal,
    wal_segment_filename, ClosedWalSegmentMeta, DecodedWalRecord, EncodedWalBatch,
    SegmentScanOutcome, SharedWalWriter, WalFlushMeta, WalIo, WalRecordPayload,
};
use hourwing_faultfs::protocol::ensure_dir_durable;
use hourwing_faultfs::{normalize, File, Fs, Open};
use hourwing_tablet_contract::coverage::BackfillCursor;
use hourwing_tablet_contract::coverage::{
    CoverageManifest, CoverageMilestone, SeqRange, TimeRange,
};
use hourwing_tablet_contract::engine::{
    validate_exemplar_labels, CommittedReadView, LogicalSliceChunk, LogicalSliceHeader,
    LogicalSliceSelector, NodeReplicateBatch, NodeReplicateOutcome, NodeWriteBatch,
    NodeWriteOutcome, SimGroupCommitStats, SimStepEngine, TabletEnrollment, TabletRegistration,
    TabletReplicateAck, TabletReplicateFrame, TabletStorageEngine, TabletWriteDurableAck,
    TabletWriteSubBatch, TimedExemplar, TimedSample,
};
use hourwing_tablet_contract::error::{ContractError, Result, SliceIntegrityMismatchError};
use hourwing_tablet_contract::fence::{
    LineageHistory, NodeWalCheckpointTracker, TabletFenceState, TabletRole, WalSegmentSpan,
};
use hourwing_tablet_contract::format::WAL_SEGMENT_HEADER_LEN;
use hourwing_tablet_contract::ids::{
    Epoch, OriginSeq, ReadWatermark, ScopeGroupId, ScopeId, SeriesId, SlotId, SlotRange,
    SubBatchId, SubBatchOrdinals, TabletId, TabletSeq,
};
use hourwing_tablet_contract::label_cache::{LabelCache, LabelCacheStats};
use hourwing_tablet_contract::lease::Clock;
use hourwing_tablet_contract::parts::{
    CompactionPolicy, L0PartMeta, ScopeTier, SingleScopePartMeta,
};
use hourwing_tablet_contract::retry_ledger::{
    ExportedRetryLedgerEntry, LedgerLookup, MonoMillis, RetryLedger, RetryLedgerConfig,
    RetryLedgerEntry, RetryLedgerKey, SubBatchReceipt, REPLICA_REPLAY_WINDOW,
};
use hourwing_tablet_contract::series::{
    CanonicalLabel, PrimarySeriesAllocator, ReplicaSeriesDirectory, SeriesDef,
};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

mod bounds;
mod catalog;
pub mod cold_index;
mod identity;
mod online;
#[cfg(test)]
mod orphan_tests;
mod part_pins;
#[cfg(test)]
mod q5_phase1a_tests;
mod rate_read;
mod rate_window;
mod repair;
mod selected_read;
mod slice_overlap;
mod staging;
pub use bounds::SeriesTimeBoundsStats;
pub use online::{
    page_trim_stats, MaintenanceMode, OnlineMaintenance, OnlineMaintenanceStep, PageTrimPolicy,
    PageTrimStats, SharedPoolLock,
};
use part_pins::{PartHandle, PartPinRegistry, DEFAULT_MAX_OPEN_PART_FDS};
pub use rate_read::{RateReadError, RateReadScan, RateReadView};
pub use rate_window::RateWindow;
pub use repair::{
    decode_logical_slice, encode_logical_slice, rejoin_keep, CatalogChange, Enrollment,
    PreparedPromotion, PromotionSeed, Rejoin, RoleChange, SliceExport,
};
pub use selected_read::{ExemplarReadView, InspectionRead, SelectedReadView};
use staging::StagingRows;

/// Cold-reopen per-tablet label generation budget share aligned with
/// `OnlineMaintenance::residency` (`max(16 MiB, active * 128) / tablets`, never
/// expanding `config.label_cache_bytes`). Estimating active series from a
/// 10x churn divisor keeps 32/64-tablet cold reopens at 8,192-row generations
/// while preserving 1-tablet 65,536-row behavior under the 16 MiB floor.
const COLD_REOPEN_WAVE_DIVISOR: usize = 10;

fn cold_reopen_label_share(
    config_label_cache_bytes: usize,
    tablet_count: usize,
    tablet_series: usize,
) -> usize {
    let tablets = tablet_count.max(1);
    let config_share = config_label_cache_bytes / tablets;
    let floor_share = OnlineMaintenance::RESIDENT_INDEX_FLOOR_BYTES / tablets;
    let active_est = tablet_series / COLD_REOPEN_WAVE_DIVISOR;
    let wave_share = active_est
        .saturating_mul(OnlineMaintenance::RESIDENT_BYTES_PER_ACTIVE_SERIES)
        .max(floor_share);
    config_share.min(wave_share)
}

/// Published on-disk file belonging to an online consistent snapshot of a tablet pool
/// (`MANIFEST`, active/closed WAL segments including empty WALs, `l0-*.part`, `l1-*.part`,
/// and live V2 `catalog-*.hwc` packs).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PublishedSnapshotFile {
    pub relative_path: String,
    pub bytes: u64,
    pub kind: &'static str,
}

/// Per-tablet sequence and role receipt captured during an online consistent backup snapshot.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OnlineTabletSnapshotEntry {
    pub tablet_id: u64,
    pub epoch: u64,
    pub fenced_epoch: u64,
    pub role: &'static str,
    pub durable_seq: u64,
    pub committed_seq: u64,
    pub checkpoint_cut_seq: u64,
}

/// Summary of an online consistent snapshot captured from [`PersistentTabletPool`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OnlineSnapshotSummary {
    pub files: usize,
    pub bytes: u64,
    pub tablets: Vec<OnlineTabletSnapshotEntry>,
    pub published_files: Vec<PublishedSnapshotFile>,
}

/// Read-only inspection summary of a node's tablet store directory (`hourwing backup-inspect`).
/// Computed without opening locks, writing files, calling `sync_dir`, or truncating WAL tails.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReadonlyStoreInspection {
    pub manifest_seq: u64,
    pub is_v2_catalog: bool,
    pub active_wal_segment_seq: u64,
    pub closed_wal_segments: Vec<u64>,
    pub tablets: Vec<OnlineTabletSnapshotEntry>,
    pub referenced_files: Vec<String>,
    pub extra_files: Vec<String>,
}

/// Strictly read-only inspection of a persisted tablet store directory (`node-<id>/`).
///
/// Reuses `manifest::v2::read_manifest_readonly`, `CatalogRoot::visit_live_files`,
/// `CatalogRoot::visit_tablet_defs`, `L0PartReader::open`, `L1PartReader::open`, and
/// `scan_wal_segment` without mutating or truncating anything on disk. Rejects any torn WAL
/// header/tail, missing or corrupt pack/part/WAL, or broken reference closure.
pub fn inspect_store_readonly(store_dir: &Path) -> Result<ReadonlyStoreInspection> {
    let meta = std::fs::symlink_metadata(store_dir).map_err(|e| {
        ContractError::StorageIo(format!("stat store dir {}: {e}", store_dir.display()))
    })?;
    if meta.file_type().is_symlink() || !meta.is_dir() {
        return Err(ContractError::CorruptFormat(
            "store path must be a real non-symlink directory",
        ));
    }
    let fs = hourwing_faultfs::RealFs::default();
    let opened = crate::manifest::read_manifest_readonly(&fs, store_dir)?.ok_or(
        ContractError::CorruptFormat("MANIFEST missing in tablet store"),
    )?;
    let snapshot = opened.snapshot;
    let is_v2_catalog = opened.catalog.is_some();

    let mut referenced = BTreeSet::new();
    referenced.insert(crate::manifest::MANIFEST_FILENAME.to_string());

    // Verify all V2 catalog pack files, tree refs, and series definitions.
    if let Some(catalog) = &opened.catalog {
        catalog.visit_live_files(&fs, store_dir, |path| {
            let name =
                path.file_name()
                    .and_then(|n| n.to_str())
                    .ok_or(ContractError::CorruptFormat(
                        "invalid catalog pack filename",
                    ))?;
            referenced.insert(name.to_owned());
            Ok(())
        })?;
        for entry in &snapshot.tablets {
            catalog.visit_tablet_defs(&fs, store_dir, entry.fence.tablet_id, |_def| Ok(()))?;
        }
    }

    // Verify every referenced L0 and L1 part file (magic, header, footer, CRC32C).
    let mut fences: BTreeMap<TabletId, (ScopeGroupId, TabletFenceState)> = BTreeMap::new();
    for entry in &snapshot.tablets {
        let tid = entry.fence.tablet_id;
        fences.insert(tid, (entry.scope_group, entry.fence.clone()));
        for l0 in &entry.l0_parts {
            let name = l0_part_filename(l0.part_id);
            let path = store_dir.join(&name);
            let fmeta = std::fs::symlink_metadata(&path).map_err(|e| {
                ContractError::StorageIo(format!("stat L0 part {}: {e}", path.display()))
            })?;
            if fmeta.file_type().is_symlink() || !fmeta.file_type().is_file() {
                return Err(ContractError::CorruptFormat(
                    "L0 part is not a regular file",
                ));
            }
            let file = fs.open(&path, Open::READ).map_err(|e| {
                ContractError::StorageIo(format!("open L0 part {}: {e}", path.display()))
            })?;
            let _reader = L0PartReader::open(file)?;
            referenced.insert(name);
        }
        for l1 in &entry.l1_parts {
            let name = l1_part_filename(l1.part_id);
            let path = store_dir.join(&name);
            let fmeta = std::fs::symlink_metadata(&path).map_err(|e| {
                ContractError::StorageIo(format!("stat L1 part {}: {e}", path.display()))
            })?;
            if fmeta.file_type().is_symlink() || !fmeta.file_type().is_file() {
                return Err(ContractError::CorruptFormat(
                    "L1 part is not a regular file",
                ));
            }
            let file = fs.open(&path, Open::READ).map_err(|e| {
                ContractError::StorageIo(format!("open L1 part {}: {e}", path.display()))
            })?;
            let _reader = L1PartReader::open(file)?;
            referenced.insert(name);
        }
    }

    // Verify every referenced closed & active WAL segment strictly (reject any torn tail!).
    let mut wal_seqs: Vec<u64> = snapshot
        .closed_wal_segments
        .iter()
        .map(|s| s.span.segment_seq)
        .collect();
    wal_seqs.sort_unstable();
    wal_seqs.dedup();
    let closed_wal_segments = wal_seqs.clone();
    if snapshot.active_wal_segment_seq > 0 {
        wal_seqs.push(snapshot.active_wal_segment_seq);
    }

    for &seg_seq in &wal_seqs {
        let name = wal_segment_filename(seg_seq);
        let path = store_dir.join(&name);
        let fmeta = std::fs::symlink_metadata(&path).map_err(|e| {
            ContractError::StorageIo(format!("stat WAL segment {}: {e}", path.display()))
        })?;
        if fmeta.file_type().is_symlink() || !fmeta.file_type().is_file() {
            return Err(ContractError::CorruptFormat(
                "WAL segment is not a regular file",
            ));
        }
        referenced.insert(name);
        match scan_wal_segment(&fs, &path)? {
            SegmentScanOutcome::TornSegmentHeader => {
                return Err(ContractError::CorruptFormat(
                    "torn WAL segment header in backup snapshot",
                ));
            }
            SegmentScanOutcome::Valid {
                records,
                had_torn_tail,
                ..
            } => {
                if had_torn_tail {
                    return Err(ContractError::CorruptFormat(
                        "torn WAL tail in backup snapshot; refusing silent truncation",
                    ));
                }
                for rec in records {
                    rec.verify_frame_sequence()?;
                    let Some((_, fence)) = fences.get_mut(&rec.header.tablet_id) else {
                        continue;
                    };
                    match rec.payload {
                        WalRecordPayload::PrimaryWrite { .. } => {
                            if rec.header.epoch >= fence.installed_epoch
                                && rec.header.tablet_seq > fence.durable_seq
                            {
                                fence.durable_seq = rec.header.tablet_seq;
                            }
                        }
                        WalRecordPayload::SecondaryReplicate {
                            piggybacked_committed_seq,
                            ..
                        } => {
                            if rec.header.epoch >= fence.installed_epoch {
                                if rec.header.tablet_seq > fence.durable_seq {
                                    fence.durable_seq = rec.header.tablet_seq;
                                }
                                if piggybacked_committed_seq > fence.committed_seq
                                    && piggybacked_committed_seq <= fence.durable_seq
                                {
                                    fence.committed_seq = piggybacked_committed_seq;
                                }
                            }
                        }
                        WalRecordPayload::AdvanceCommitted { committed_seq } => {
                            if rec.header.epoch >= fence.installed_epoch
                                && committed_seq > fence.committed_seq
                            {
                                fence.committed_seq = committed_seq;
                            }
                        }
                        WalRecordPayload::Fence { min_epoch } => {
                            if min_epoch > fence.fenced_epoch {
                                fence.fenced_epoch = min_epoch;
                            }
                            if fence.installed_epoch < min_epoch {
                                fence.role = TabletRole::FencedIsolate;
                            }
                        }
                        WalRecordPayload::MarkRetainedSource { min_epoch, .. } => {
                            if min_epoch > fence.fenced_epoch {
                                fence.fenced_epoch = min_epoch;
                            }
                            fence.role = TabletRole::RetainedSource;
                        }
                        WalRecordPayload::PromoteLearnerToSecondary { epoch } => {
                            if epoch >= fence.fenced_epoch {
                                fence.installed_epoch = epoch;
                                fence.fenced_epoch = epoch;
                                fence.role = TabletRole::Secondary;
                            }
                        }
                        WalRecordPayload::PromoteToPrimary { new_epoch } => {
                            if new_epoch >= fence.fenced_epoch {
                                fence.installed_epoch = new_epoch;
                                fence.fenced_epoch = new_epoch;
                                fence.role = TabletRole::Primary;
                            }
                        }
                        WalRecordPayload::AdvanceIncumbentEpoch { new_epoch } => {
                            if new_epoch >= fence.fenced_epoch {
                                fence.installed_epoch = new_epoch;
                                fence.fenced_epoch = new_epoch;
                            }
                        }
                        WalRecordPayload::InstallPortableRetryLedger { .. } => {}
                    }
                }
            }
        }
    }

    // Check directory file closure: reject symlinks/subdirs and list any unreferenced extra files.
    let mut extra_files = Vec::new();
    for entry in std::fs::read_dir(store_dir)
        .map_err(|e| ContractError::StorageIo(format!("read_dir {}: {e}", store_dir.display())))?
    {
        let entry = entry.map_err(|e| {
            ContractError::StorageIo(format!("read_dir entry {}: {e}", store_dir.display()))
        })?;
        let name = entry
            .file_name()
            .into_string()
            .map_err(|_| ContractError::CorruptFormat("non-UTF-8 file name in tablet store"))?;
        let fmeta = std::fs::symlink_metadata(entry.path()).map_err(|e| {
            ContractError::StorageIo(format!("stat {}: {e}", entry.path().display()))
        })?;
        if fmeta.file_type().is_symlink() || !fmeta.file_type().is_file() {
            return Err(ContractError::CorruptFormat(
                "unexpected symlink or subdirectory inside tablet store",
            ));
        }
        if !referenced.contains(&name) {
            extra_files.push(name);
        }
    }
    extra_files.sort();

    let tablets = fences
        .into_iter()
        .map(|(tid, (_, fence))| OnlineTabletSnapshotEntry {
            tablet_id: tid.0,
            epoch: fence.installed_epoch.0,
            fenced_epoch: fence.fenced_epoch.0,
            role: match fence.role {
                TabletRole::Primary => "primary",
                TabletRole::Secondary => "secondary",
                TabletRole::Learner => "learner",
                TabletRole::RetainedSource => "retained_source",
                TabletRole::FencedIsolate => "fenced_isolate",
            },
            durable_seq: fence.durable_seq.0,
            committed_seq: fence.committed_seq.0,
            checkpoint_cut_seq: fence.checkpoint_cut_seq.0,
        })
        .collect();

    Ok(ReadonlyStoreInspection {
        manifest_seq: snapshot.manifest_seq,
        is_v2_catalog,
        active_wal_segment_seq: snapshot.active_wal_segment_seq,
        closed_wal_segments,
        tablets,
        referenced_files: referenced.into_iter().collect(),
        extra_files,
    })
}

fn create_private_dir_strict(path: &Path) -> Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(path)
            .map_err(|e| {
                ContractError::StorageIo(format!("create snapshot dir {}: {e}", path.display()))
            })
    }
    #[cfg(not(unix))]
    {
        std::fs::create_dir(path).map_err(|e| {
            ContractError::StorageIo(format!("create snapshot dir {}: {e}", path.display()))
        })
    }
}

fn copy_private_file(src: &Path, dst: &Path) -> Result<u64> {
    let mut reader = std::fs::File::open(src).map_err(|e| {
        ContractError::StorageIo(format!("open snapshot source {}: {e}", src.display()))
    })?;
    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let mut writer = opts.open(dst).map_err(|e| {
        ContractError::StorageIo(format!("create snapshot file {}: {e}", dst.display()))
    })?;
    let copied = std::io::copy(&mut reader, &mut writer).map_err(|e| {
        ContractError::StorageIo(format!("copy snapshot file {}: {e}", dst.display()))
    })?;
    writer.sync_all().map_err(|e| {
        ContractError::StorageIo(format!("fsync snapshot file {}: {e}", dst.display()))
    })?;
    Ok(copied)
}

fn hard_link_or_copy_private(src: &Path, dst: &Path) -> Result<u64> {
    match std::fs::hard_link(src, dst) {
        Ok(()) => {
            let meta = std::fs::symlink_metadata(dst).map_err(|e| {
                ContractError::StorageIo(format!("stat snapshot link {}: {e}", dst.display()))
            })?;
            Ok(meta.len())
        }
        Err(_) => copy_private_file(src, dst),
    }
}

/// Minimum and maximum row counts eligible for the zero-copy compact float staging/replication path.
pub const COMPACT_FLOAT_MIN_BATCH: usize = staging::MIN_FLOAT_BATCH;
pub const COMPACT_FLOAT_MAX_BATCH: usize = staging::STAGING_CHUNK_CAP;

/// Borrowed view of compact homogeneous float samples sharing `(timestamp_ms, start_timestamp_ms, origin)`.
pub type CompactFloatParts<'a> = (i64, i64, OriginSeq, &'a [(SeriesId, f64)]);

/// Homogeneous primary float rows already verified against a tablet's append-only
/// `ReplicaSeriesDirectory` under a shared read lock.
#[derive(Debug)]
pub struct PreVerifiedPrimaryFloats {
    pub dir_gen: u64,
    pub timestamp_ms: i64,
    pub rows: Vec<(SeriesId, f64)>,
}

/// Owned homogeneous secondary float rows sharing `(timestamp_ms, start_timestamp_ms, origin)`.
pub type CompactSecondaryFloats = (i64, i64, OriginSeq, Vec<(SeriesId, f64)>);

/// Secondary replication frame optionally carrying compact float rows decoded directly
/// off the wire and pre-verified against the local `ReplicaSeriesDirectory`.
#[derive(Debug)]
pub struct PreVerifiedSecondaryFrame {
    pub frame: TabletReplicateFrame,
    pub compact: Option<CompactSecondaryFloats>,
    pub verified_dir_gen: Option<u64>,
}

/// Zero-copy handle to homogeneous staged float samples sharing `(timestamp_ms, start_timestamp_ms, origin)`.
#[derive(Clone, Debug)]
pub struct CompactFloatSamples {
    chunk: Arc<staging::Chunk>,
}

impl CompactFloatSamples {
    #[inline]
    fn from_floats_chunk(chunk: Arc<staging::Chunk>) -> Self {
        debug_assert!(chunk.as_floats().is_some());
        Self { chunk }
    }

    pub fn from_floats(
        scope: ScopeId,
        timestamp_ms: i64,
        start_timestamp_ms: i64,
        origin: OriginSeq,
        rows: Vec<(SeriesId, f64)>,
    ) -> Self {
        let header = staging::FloatHeader::new(scope, timestamp_ms, start_timestamp_ms, origin);
        Self {
            chunk: Arc::new(staging::Chunk::Floats(header, rows)),
        }
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.chunk.as_floats().map_or(0, |(_, rows)| rows.len())
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[inline]
    pub fn parts(&self) -> Option<CompactFloatParts<'_>> {
        self.chunk
            .as_floats()
            .map(|(h, rows)| (h.timestamp_ms(), h.start_timestamp_ms(), h.origin(), rows))
    }

    pub fn to_timed_samples(&self) -> Vec<TimedSample> {
        self.chunk.to_timed_samples()
    }
}

/// Timed samples moved out of a primary WAL write for secondary replication.
/// Homogeneous float batches carry either a zero-copy shared reference to the staged
/// compact chunk (primary) or an owned compact float vector decoded directly off the wire (secondary).
#[derive(Clone, Debug)]
pub enum ReplicateSamples {
    Full(Vec<TimedSample>),
    CompactFloats(CompactFloatSamples),
    CompactFloatVec {
        timestamp_ms: i64,
        start_timestamp_ms: i64,
        origin: OriginSeq,
        rows: Vec<(SeriesId, f64)>,
    },
}

impl Default for ReplicateSamples {
    #[inline]
    fn default() -> Self {
        Self::Full(Vec::new())
    }
}

impl ReplicateSamples {
    #[inline]
    pub fn len(&self) -> usize {
        match self {
            Self::Full(v) => v.len(),
            Self::CompactFloats(c) => c.len(),
            Self::CompactFloatVec { rows, .. } => rows.len(),
        }
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[inline]
    pub fn compact_parts(&self) -> Option<CompactFloatParts<'_>> {
        match self {
            Self::Full(_) => None,
            Self::CompactFloats(c) => c.parts(),
            Self::CompactFloatVec {
                timestamp_ms,
                start_timestamp_ms,
                origin,
                rows,
            } => Some((*timestamp_ms, *start_timestamp_ms, *origin, rows.as_slice())),
        }
    }

    pub fn into_timed_samples(self) -> Vec<TimedSample> {
        match self {
            Self::Full(v) => v,
            Self::CompactFloats(c) => c.to_timed_samples(),
            Self::CompactFloatVec {
                timestamp_ms,
                start_timestamp_ms,
                origin,
                rows,
            } => rows
                .into_iter()
                .map(|(series_id, v)| TimedSample {
                    series_id,
                    timestamp_ms,
                    start_timestamp_ms,
                    value: hourwing_tablet_contract::SampleValue::Float(v),
                    origin,
                })
                .collect(),
        }
    }

    pub fn to_timed_samples(&self) -> Vec<TimedSample> {
        match self {
            Self::Full(v) => v.clone(),
            Self::CompactFloats(c) => c.to_timed_samples(),
            Self::CompactFloatVec {
                timestamp_ms,
                start_timestamp_ms,
                origin,
                rows,
            } => rows
                .iter()
                .map(|&(series_id, v)| TimedSample {
                    series_id,
                    timestamp_ms: *timestamp_ms,
                    start_timestamp_ms: *start_timestamp_ms,
                    value: hourwing_tablet_contract::SampleValue::Float(v),
                    origin: *origin,
                })
                .collect(),
        }
    }
}

/// Series definitions, timed samples, and timed exemplars moved out of a primary WAL write for secondary replication.
pub type ReplicateSubBatchPayload = (Vec<SeriesDef>, ReplicateSamples, Vec<TimedExemplar>);

/// Configuration for [`PersistentTabletPool`].
#[derive(Clone, Copy, Debug)]
pub struct TabletPoolConfig {
    /// Shared per-pool budgets. Direct store users can retain the eager label index with None.
    pub label_cache_bytes: Option<usize>,
    pub page_cache_bytes: usize,
    pub ledger_config: RetryLedgerConfig,
    /// Rotate shared WAL segment once active file exceeds this byte threshold (`48 KiB` default fits `CrashFs`).
    pub max_wal_segment_bytes: u64,
    pub zstd_level: i32,
    pub tier_config: ScopeTierConfig,
    pub planner_config: CompactionPlannerConfig,
    /// Optional data retention duration in milliseconds. When set, fully committed immutable parts
    /// whose entire time window falls strictly below `now_unix_ms - retention_period_ms` are
    /// atomically retired via manifest publication and unlinked during online maintenance.
    /// `None` disables retention expiration.
    pub retention_period_ms: Option<u64>,
}

impl Default for TabletPoolConfig {
    fn default() -> Self {
        Self {
            label_cache_bytes: None,
            page_cache_bytes: DEFAULT_PART_PAGES_CACHE_BYTES,
            ledger_config: RetryLedgerConfig::default(),
            max_wal_segment_bytes: 48 * 1024,
            zstd_level: 1,
            tier_config: ScopeTierConfig::default(),
            planner_config: CompactionPlannerConfig::default(),
            retention_period_ms: None,
        }
    }
}

impl TabletPoolConfig {
    pub fn validate(&self) -> Result<()> {
        self.ledger_config.validate()?;
        self.tier_config.validate()?;
        if self.max_wal_segment_bytes < 4096 {
            return Err(ContractError::InvalidArgument(
                "max_wal_segment_bytes must be >= 4096",
            ));
        }
        if matches!(self.retention_period_ms, Some(0)) {
            return Err(ContractError::InvalidArgument(
                "retention_period_ms must be >= 1",
            ));
        }
        Ok(())
    }
}

/// Parses a human-readable retention duration string (e.g. `30d`, `720h`, `15m`, `90s`, `500ms`, `2w`)
/// into milliseconds. Rejects empty strings, zero/negative values, unknown units, and overflows.
pub fn parse_retention_duration_ms(spec: &str) -> std::result::Result<u64, String> {
    let trimmed = spec.trim();
    if trimmed.is_empty() {
        return Err("retention duration cannot be empty".into());
    }
    let (num_str, multiplier_ms): (&str, u64) = if let Some(v) = trimmed.strip_suffix("ms") {
        (v, 1)
    } else if let Some(v) = trimmed.strip_suffix('s') {
        (v, 1_000)
    } else if let Some(v) = trimmed.strip_suffix('m') {
        (v, 60_000)
    } else if let Some(v) = trimmed.strip_suffix('h') {
        (v, 3_600_000)
    } else if let Some(v) = trimmed.strip_suffix('d') {
        (v, 86_400_000)
    } else if let Some(v) = trimmed.strip_suffix('w') {
        (v, 7 * 86_400_000)
    } else {
        return Err(format!(
            "invalid retention duration '{spec}': expected suffix ms, s, m, h, d, or w (e.g. 30d)"
        ));
    };
    if num_str.is_empty() || !num_str.bytes().all(|b| b.is_ascii_digit()) {
        return Err(format!(
            "invalid retention duration '{spec}': expected positive integer before unit"
        ));
    }
    let value = num_str
        .parse::<u64>()
        .map_err(|_| format!("invalid retention duration '{spec}': integer overflow"))?;
    if value == 0 {
        return Err(format!(
            "invalid retention duration '{spec}': must be greater than zero"
        ));
    }
    let ms = value
        .checked_mul(multiplier_ms)
        .ok_or_else(|| format!("invalid retention duration '{spec}': millisecond overflow"))?;
    if i64::try_from(ms).is_err() {
        return Err(format!(
            "invalid retention duration '{spec}': exceeds i64 millisecond range"
        ));
    }
    Ok(ms)
}

enum PreparedWalRecord {
    Full(TabletId, Epoch, TabletSeq, ScopeId, WalRecordPayload),
    CompactPrimaryFloats {
        tablet_id: TabletId,
        epoch: Epoch,
        tablet_seq: TabletSeq,
        scope_id: ScopeId,
        recorded_at: MonoMillis,
        sub_batch_id: SubBatchId,
        payload_sha256: [u8; 32],
        chunk: Arc<staging::Chunk>,
    },
    CompactSecondaryFloats {
        tablet_id: TabletId,
        epoch: Epoch,
        tablet_seq: TabletSeq,
        scope_id: ScopeId,
        recorded_at: MonoMillis,
        sub_batch_id: SubBatchId,
        payload_sha256: [u8; 32],
        piggybacked_committed_seq: TabletSeq,
        chunk: Arc<staging::Chunk>,
    },
}

fn encode_prepared_wal_batch(
    start_lsn: u64,
    records: &[PreparedWalRecord],
) -> Result<EncodedWalBatch> {
    if records.is_empty() {
        return Ok((Vec::new(), start_lsn.saturating_sub(1), Vec::new()));
    }
    let approx_bytes: usize = records
        .iter()
        .map(|rec| match rec {
            PreparedWalRecord::Full(_, _, _, _, payload) => match payload {
                WalRecordPayload::PrimaryWrite {
                    series_defs,
                    samples,
                    exemplars,
                    ..
                } => 128 + series_defs.len() * 256 + samples.len() * 36 + exemplars.len() * 96,
                WalRecordPayload::SecondaryReplicate {
                    inline_series_defs,
                    samples,
                    exemplars,
                    ..
                } => {
                    128 + inline_series_defs.len() * 256 + samples.len() * 36 + exemplars.len() * 96
                }
                _ => 96,
            },
            PreparedWalRecord::CompactPrimaryFloats { chunk, .. }
            | PreparedWalRecord::CompactSecondaryFloats { chunk, .. } => {
                160 + chunk.as_floats().map_or(0, |(_, rows)| rows.len() * 14)
            }
        })
        .sum();
    let mut encoded_batch = Vec::with_capacity(approx_bytes);
    let mut lsn_cursor = start_lsn;
    let mut seq_updates: Vec<(TabletId, TabletSeq)> = Vec::with_capacity(records.len());

    // v0.1.0 emits single-record full/compact WAL frames only (never WalFrameKind::CoalescedBatch);
    // read/recovery compatibility for early-dev kind-6 frames remains intact in wal.rs/store_pool.rs.
    for rec in records {
        match rec {
            PreparedWalRecord::Full(tid, ep, seq, scope, payload) => {
                append_wal_frame_into(
                    &mut encoded_batch,
                    lsn_cursor,
                    *tid,
                    *ep,
                    *seq,
                    *scope,
                    payload,
                )?;
                if seq.0 > 0 {
                    seq_updates.push((*tid, *seq));
                }
            }
            PreparedWalRecord::CompactPrimaryFloats {
                tablet_id,
                epoch,
                tablet_seq,
                scope_id,
                recorded_at,
                sub_batch_id,
                payload_sha256,
                chunk,
            } => {
                let (header, rows) = chunk.as_floats().ok_or(ContractError::InvalidArgument(
                    "expected float staging chunk",
                ))?;
                append_compact_primary_floats_frame_into(
                    &mut encoded_batch,
                    lsn_cursor,
                    *tablet_id,
                    *epoch,
                    *tablet_seq,
                    *scope_id,
                    *recorded_at,
                    *sub_batch_id,
                    payload_sha256,
                    header.timestamp_ms(),
                    header.start_timestamp_ms(),
                    header.origin(),
                    rows,
                )?;
                if tablet_seq.0 > 0 {
                    seq_updates.push((*tablet_id, *tablet_seq));
                }
            }
            PreparedWalRecord::CompactSecondaryFloats {
                tablet_id,
                epoch,
                tablet_seq,
                scope_id,
                recorded_at,
                sub_batch_id,
                payload_sha256,
                piggybacked_committed_seq,
                chunk,
            } => {
                let (header, rows) = chunk.as_floats().ok_or(ContractError::InvalidArgument(
                    "expected float staging chunk",
                ))?;
                append_compact_secondary_floats_frame_into(
                    &mut encoded_batch,
                    lsn_cursor,
                    *tablet_id,
                    *epoch,
                    *tablet_seq,
                    *scope_id,
                    *recorded_at,
                    *sub_batch_id,
                    payload_sha256,
                    *piggybacked_committed_seq,
                    header.timestamp_ms(),
                    header.start_timestamp_ms(),
                    header.origin(),
                    rows,
                )?;
                if tablet_seq.0 > 0 {
                    seq_updates.push((*tablet_id, *tablet_seq));
                }
            }
        }
        lsn_cursor = lsn_cursor
            .checked_add(1)
            .ok_or(ContractError::InvalidArgument("node_lsn overflow"))?;
    }
    Ok((encoded_batch, lsn_cursor.saturating_sub(1), seq_updates))
}

type StagedSecondaryOutcome = (TabletReplicateAck, Option<PreparedWalRecord>, bool);

/// Only legacy frames with a mismatched origin need an explicit WAL position.
/// Ranges refer to the original replay buffer, even after a prefix is retired.
#[derive(Clone, Debug, Default)]
struct ReplayFrames {
    spans: Arc<Vec<(std::ops::Range<usize>, TabletSeq)>>,
    retired: usize,
}

#[derive(Clone, Debug)]
enum PendingRetryOp {
    PrimaryRecord {
        key: RetryLedgerKey,
        payload_sha256: [u8; 32],
        receipt: SubBatchReceipt,
        now: MonoMillis,
    },
    SecondaryInstall {
        entry: Box<RetryLedgerEntry>,
        now: MonoMillis,
    },
}

impl PendingRetryOp {
    fn key(&self) -> RetryLedgerKey {
        match self {
            Self::PrimaryRecord { key, .. } => *key,
            Self::SecondaryInstall { entry, .. } => entry.key,
        }
    }

    fn digest(&self) -> &[u8; 32] {
        match self {
            Self::PrimaryRecord { payload_sha256, .. } => payload_sha256,
            Self::SecondaryInstall { entry, .. } => &entry.payload_sha256,
        }
    }

    fn receipt(&self) -> SubBatchReceipt {
        match self {
            Self::PrimaryRecord { receipt, .. } => *receipt,
            Self::SecondaryInstall { entry, .. } => entry.receipt,
        }
    }

    fn recorded_at(&self) -> MonoMillis {
        match self {
            Self::PrimaryRecord { now, .. } => *now,
            Self::SecondaryInstall { entry, .. } => entry.recorded_at,
        }
    }
}

/// Inline storage for 0 or 1 item with heap fallback for multiple items,
/// avoiding per-tablet heap allocations on the single-sub-batch-per-tablet hot path.
#[derive(Clone, Debug)]
struct TinyList<T> {
    first: Option<T>,
    rest: Vec<T>,
}

impl<T> Default for TinyList<T> {
    fn default() -> Self {
        Self {
            first: None,
            rest: Vec::new(),
        }
    }
}

impl<T> TinyList<T> {
    #[inline]
    fn push(&mut self, item: T) {
        if self.first.is_none() {
            self.first = Some(item);
        } else {
            self.rest.push(item);
        }
    }
}

/// Inline 1-element FIFO queue with `VecDeque` overflow so single-in-flight batches allocate nothing.
#[derive(Clone, Debug)]
struct TinyQueue<T> {
    first: Option<T>,
    rest: VecDeque<T>,
}

impl<T> Default for TinyQueue<T> {
    fn default() -> Self {
        Self {
            first: None,
            rest: VecDeque::new(),
        }
    }
}

impl<T> TinyQueue<T> {
    #[inline]
    fn is_empty(&self) -> bool {
        self.first.is_none()
    }

    #[inline]
    fn len(&self) -> usize {
        usize::from(self.first.is_some()) + self.rest.len()
    }

    #[inline]
    fn push_back(&mut self, item: T) {
        if self.first.is_none() {
            self.first = Some(item);
        } else {
            self.rest.push_back(item);
        }
    }

    #[inline]
    fn clear(&mut self) {
        self.first = None;
        self.rest.clear();
    }

    #[inline]
    fn back(&self) -> Option<&T> {
        self.rest.back().or(self.first.as_ref())
    }

    #[inline]
    fn back_mut(&mut self) -> Option<&mut T> {
        self.rest.back_mut().or(self.first.as_mut())
    }

    #[inline]
    fn pop_front_while(&mut self, mut pred: impl FnMut(&T) -> bool) {
        if let Some(first) = self.first.as_ref() {
            if !pred(first) {
                return;
            }
            self.first = None;
        }
        while self.rest.front().is_some_and(&mut pred) {
            self.rest.pop_front();
        }
        self.first = self.rest.pop_front();
    }

    #[inline]
    fn iter(&self) -> impl DoubleEndedIterator<Item = &T> {
        self.first.iter().chain(self.rest.iter())
    }

    #[inline]
    fn iter_mut(&mut self) -> impl DoubleEndedIterator<Item = &mut T> {
        self.first.iter_mut().chain(self.rest.iter_mut())
    }

    #[inline]
    fn into_iter(self) -> impl Iterator<Item = T> {
        self.first.into_iter().chain(self.rest)
    }

    fn retain(&mut self, mut keep: impl FnMut(&T) -> bool) {
        if let Some(first) = self.first.as_ref() {
            if !keep(first) {
                self.first = None;
            }
        }
        if !self.rest.is_empty() {
            self.rest.retain(keep);
        }
        if self.first.is_none() {
            self.first = self.rest.pop_front();
        }
    }
}

/// Sorted per-`tablet_seq` uncommitted timestamp bounds backed by a `VecDeque` for O(1) monotonic
/// foreground appends and commit pops with zero B-tree node allocations.
#[derive(Clone, Debug, Default)]
pub(super) struct UncommittedSeqBounds {
    entries: VecDeque<(TabletSeq, TimeRange)>,
}

impl UncommittedSeqBounds {
    #[inline]
    pub(super) fn new() -> Self {
        Self::default()
    }

    #[inline]
    pub(super) fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    #[inline]
    pub(super) fn clear(&mut self) {
        self.entries.clear();
    }

    #[inline]
    pub(super) fn insert_or_merge(&mut self, seq: TabletSeq, tr: TimeRange) {
        match self.entries.back_mut() {
            None => {
                if self.entries.capacity() == 0 {
                    self.entries.reserve(64);
                }
                self.entries.push_back((seq, tr));
            }
            Some((last_seq, cur)) if *last_seq == seq => {
                cur.min_ts = cur.min_ts.min(tr.min_ts);
                cur.max_ts = cur.max_ts.max(tr.max_ts);
            }
            Some((last_seq, _)) if *last_seq < seq => {
                self.entries.push_back((seq, tr));
            }
            Some(_) => match self.entries.binary_search_by_key(&seq, |(s, _)| *s) {
                Ok(idx) => {
                    let cur = &mut self.entries[idx].1;
                    cur.min_ts = cur.min_ts.min(tr.min_ts);
                    cur.max_ts = cur.max_ts.max(tr.max_ts);
                }
                Err(idx) => {
                    self.entries.insert(idx, (seq, tr));
                }
            },
        }
    }

    #[inline]
    pub(super) fn pop_front_le(&mut self, committed_seq: TabletSeq) {
        while self
            .entries
            .front()
            .is_some_and(|(seq, _)| *seq <= committed_seq)
        {
            self.entries.pop_front();
        }
    }

    pub(super) fn retain_gt(&mut self, end: TabletSeq) {
        self.pop_front_le(end);
    }

    pub(super) fn range_after_le(
        &self,
        prev_committed: TabletSeq,
        through: TabletSeq,
    ) -> impl Iterator<Item = (TabletSeq, TimeRange)> + '_ {
        let start = self
            .entries
            .partition_point(|(seq, _)| *seq <= prev_committed);
        self.entries
            .range(start..)
            .copied()
            .take_while(move |(seq, _)| *seq <= through)
    }

    pub(super) fn iter(&self) -> impl Iterator<Item = (TabletSeq, TimeRange)> + '_ {
        self.entries.iter().copied()
    }

    #[cfg(test)]
    pub(super) fn remove(&mut self, seq: TabletSeq) {
        if let Ok(idx) = self.entries.binary_search_by_key(&seq, |(s, _)| *s) {
            self.entries.remove(idx);
        }
    }

    #[cfg(test)]
    pub(super) fn replace_or_insert(&mut self, seq: TabletSeq, tr: TimeRange) {
        match self.entries.binary_search_by_key(&seq, |(s, _)| *s) {
            Ok(idx) => self.entries[idx].1 = tr,
            Err(idx) => self.entries.insert(idx, (seq, tr)),
        }
    }
}

static NEXT_DIRECTORY_RESET_GEN: AtomicU64 = AtomicU64::new(1);

#[inline]
pub(super) fn next_directory_reset_gen() -> u64 {
    NEXT_DIRECTORY_RESET_GEN.fetch_add(1, Ordering::Relaxed)
}

#[derive(Clone, Debug)]
struct DiskTabletState {
    rate_window: rate_window::TrackedWindow,
    scope_group: ScopeGroupId,
    fence: TabletFenceState,
    coverage: Arc<CoverageManifest>,
    allocator: Option<Arc<PrimarySeriesAllocator>>,
    directory: Arc<ReplicaSeriesDirectory>,
    /// Monotonic token incremented whenever `directory` is replaced or reset
    /// (tablet registration/recovery/rejoin). While unchanged, `directory` is
    /// strictly append-only for existing `(scope_id, series_id)` memberships.
    directory_reset_gen: u64,
    /// Last durable WAL LSN that changed each definition since its manifest cut.
    dirty_defs: Arc<BTreeMap<SeriesId, u64>>,
    track_dirty_defs: bool,
    retry_ledger: Arc<RetryLedger>,
    /// All uncheckpointed rows on live tablets.
    staging_samples: StagingRows,
    /// Uncheckpointed exemplars on live tablets (empty shared Arc on non-exemplar writes).
    staging_exemplars: Arc<Vec<(ScopeId, TimedExemplar)>>,
    sealed_staging_count: usize,
    /// Cached per-`tablet_seq` `[min_ts, max_ts]` for uncommitted writes (`tablet_seq > committed_seq`).
    uncommitted_seq_bounds: UncommittedSeqBounds,
    /// Live `HWTBL0P1` L0 multi-scope parts indexed by `part_id`.
    l0_parts: Arc<BTreeMap<u64, L0PartMeta>>,
    /// Live `HWPART01` L1+ single-scope parts indexed by `part_id`.
    l1_parts: Arc<BTreeMap<u64, SingleScopePartMeta>>,
    /// Legacy WAL replay accepts a row origin sequence that differs from its frame sequence.
    staging_has_mismatched_seq: bool,
    replay_frames: Option<ReplayFrames>,
}

/// Rarely-mutated per-tablet staging fields boxed off the steady-state sample write path.
#[derive(Clone, Debug, Default)]
struct PendingSlowState {
    fence_override: Option<TabletFenceState>,
    coverage: Option<Arc<CoverageManifest>>,
    allocator: Option<Option<Arc<PrimarySeriesAllocator>>>,
    directory: Option<Arc<ReplicaSeriesDirectory>>,
    retry_ledger: Option<Arc<RetryLedger>>,
    staging_exemplars: Vec<(ScopeId, TimedExemplar)>,
    sealed_staging_count: usize,
    staging_has_mismatched_seq: bool,
    replay_frames: Option<ReplayFrames>,
}

type PrimaryRetryTuple = (RetryLedgerKey, [u8; 32], SubBatchReceipt, MonoMillis);

/// Compact per-tablet staging state held in `pending_tablets` while WAL writes are in flight.
/// Unchanged `Arc` and cold fields stay `None` so normal sample writes perform zero `Arc` clones,
/// zero `TabletFenceState` clones, and zero heap allocations for cold fields.
#[derive(Clone, Debug)]
pub(super) struct PendingTabletState {
    durable_seq: TabletSeq,
    committed_seq: TabletSeq,
    primary_seq_epoch: Option<Epoch>,
    pending_retry_ops: TinyQueue<PendingRetryOp>,
    pending_uncommitted_bounds: TinyQueue<(TabletSeq, TimeRange)>,
    bounds_unsorted: bool,
    batch_added_bounds: TinyList<(TabletSeq, TimeRange)>,
    staging_samples: StagingRows,
    slow: Option<Box<PendingSlowState>>,
}

impl PendingTabletState {
    #[inline]
    fn slow_mut(&mut self) -> &mut PendingSlowState {
        self.slow
            .get_or_insert_with(|| Box::new(PendingSlowState::default()))
    }

    #[inline]
    fn directory_override(&self) -> Option<&Arc<ReplicaSeriesDirectory>> {
        self.slow.as_deref().and_then(|s| s.directory.as_ref())
    }

    #[inline]
    fn allocator_override(&self) -> Option<&Option<Arc<PrimarySeriesAllocator>>> {
        self.slow.as_deref().and_then(|s| s.allocator.as_ref())
    }

    #[inline]
    fn directory_override_mut(&mut self) -> Option<&mut Arc<ReplicaSeriesDirectory>> {
        self.slow.as_deref_mut().and_then(|s| s.directory.as_mut())
    }

    #[inline]
    fn allocator_override_mut(&mut self) -> Option<&mut Option<Arc<PrimarySeriesAllocator>>> {
        self.slow.as_deref_mut().and_then(|s| s.allocator.as_mut())
    }

    #[inline]
    fn reseed_from_live(&mut self, live: &DiskTabletState) -> usize {
        if live.staging_has_mismatched_seq {
            let (fresh, base) = live.stage_for_wal();
            *self = fresh;
            return base;
        }
        self.durable_seq = live.fence.durable_seq;
        self.committed_seq = live.fence.committed_seq;
        self.primary_seq_epoch = None;
        0
    }

    #[inline]
    fn reset_or_drop_slow(&mut self) {
        self.pending_retry_ops.clear();
        self.pending_uncommitted_bounds.clear();
        self.bounds_unsorted = false;
        self.batch_added_bounds = TinyList::default();
        self.staging_samples = StagingRows::new();
        self.primary_seq_epoch = None;
        if self.slow.is_some() {
            self.slow = None;
        }
    }

    #[inline]
    fn trim_published(&mut self, durable_seq: TabletSeq) {
        let has_override = self
            .slow
            .as_deref()
            .is_some_and(|s| s.retry_ledger.is_some());
        if !has_override && !self.pending_retry_ops.is_empty() {
            self.pending_retry_ops
                .pop_front_while(|op| op.receipt().tablet_seq <= durable_seq);
        }
        if !self.pending_uncommitted_bounds.is_empty() {
            self.pending_uncommitted_bounds
                .pop_front_while(|(seq, _)| *seq <= durable_seq);
            if self.bounds_unsorted && !self.pending_uncommitted_bounds.is_empty() {
                self.pending_uncommitted_bounds
                    .retain(|(seq, _)| *seq > durable_seq);
            }
            if self.pending_uncommitted_bounds.is_empty() {
                self.bounds_unsorted = false;
            }
        }
    }

    #[inline]
    fn staging_has_mismatched_seq(&self) -> bool {
        self.slow
            .as_deref()
            .is_some_and(|s| s.staging_has_mismatched_seq)
    }

    #[cfg(test)]
    #[inline]
    fn has_directory_override(&self) -> bool {
        self.slow.as_deref().is_some_and(|s| s.directory.is_some())
    }

    #[cfg(test)]
    #[inline]
    fn has_coverage_override(&self) -> bool {
        self.slow.as_deref().is_some_and(|s| s.coverage.is_some())
    }

    #[inline]
    fn fence_ref<'a>(&'a self, live: &'a DiskTabletState) -> &'a TabletFenceState {
        self.slow
            .as_deref()
            .and_then(|s| s.fence_override.as_ref())
            .unwrap_or(&live.fence)
    }

    fn fence_mut(&mut self, live: &DiskTabletState) -> Result<&mut TabletFenceState> {
        let target_durable = self.durable_seq;
        let fast_epoch = self.primary_seq_epoch.take();
        let slow = self.slow_mut();
        if slow.fence_override.is_none() {
            let mut fence = live.fence.clone_without_slot_maxima();
            if target_durable > fence.durable_seq {
                let epoch = fast_epoch.ok_or(ContractError::InvalidArgument(
                    "missing staged primary epoch for pending fence materialization",
                ))?;
                while fence.durable_seq < target_durable {
                    let next = fence.durable_seq.checked_next()?;
                    fence.record_durable_write(epoch, next, &[])?;
                }
            }
            slow.fence_override = Some(fence);
        }
        Ok(slow
            .fence_override
            .as_mut()
            .expect("materialized pending fence"))
    }

    #[inline]
    fn advance_primary_durable_seq_fast(
        &mut self,
        live: &DiskTabletState,
        epoch: Epoch,
        next_seq: TabletSeq,
    ) -> Result<()> {
        if self
            .slow
            .as_deref()
            .is_some_and(|s| s.fence_override.is_some())
            || self.primary_seq_epoch.is_some_and(|prev| prev != epoch)
        {
            self.fence_mut(live)?
                .record_durable_write(epoch, next_seq, &[])?;
            self.durable_seq = next_seq;
            return Ok(());
        }
        live.fence.check_epoch(epoch)?;
        if live.fence.role != TabletRole::Primary {
            return Err(ContractError::RoleMismatch {
                tablet_id: live.fence.tablet_id,
                expected: "Primary",
                actual: live.fence.role.as_str(),
            });
        }
        if epoch != live.fence.installed_epoch {
            return Err(ContractError::StaleEpoch {
                tablet_id: live.fence.tablet_id,
                request_epoch: epoch,
                fenced_epoch: live.fence.fenced_epoch,
            });
        }
        if !epoch.is_nonzero()
            || live
                .fence
                .lineage
                .spans()
                .last()
                .is_some_and(|last| epoch < last.epoch)
        {
            return Err(ContractError::CorruptFormat(
                "origin_epoch cannot regress below last lineage span epoch",
            ));
        }
        let expected = self.durable_seq.checked_next()?;
        if next_seq != expected {
            return Err(ContractError::NonContiguousTabletSeq {
                tablet_id: live.fence.tablet_id,
                expected_next: expected,
                actual: next_seq,
            });
        }
        self.durable_seq = next_seq;
        self.primary_seq_epoch = Some(epoch);
        Ok(())
    }

    #[inline]
    fn directory<'a>(&'a self, live: &'a DiskTabletState) -> &'a ReplicaSeriesDirectory {
        self.slow
            .as_deref()
            .and_then(|s| s.directory.as_deref())
            .unwrap_or(&live.directory)
    }

    #[inline]
    fn directory_arc(&self, live: &DiskTabletState) -> Arc<ReplicaSeriesDirectory> {
        Arc::clone(
            self.slow
                .as_deref()
                .and_then(|s| s.directory.as_ref())
                .unwrap_or(&live.directory),
        )
    }

    #[inline]
    fn allocator_opt(&self, live: &DiskTabletState) -> Option<Arc<PrimarySeriesAllocator>> {
        self.slow
            .as_deref()
            .and_then(|s| s.allocator.as_ref())
            .unwrap_or(&live.allocator)
            .clone()
    }

    fn materialize_retry_ledger(&mut self, live: &DiskTabletState) -> Result<()> {
        if self
            .slow
            .as_deref()
            .is_some_and(|s| s.retry_ledger.is_some())
        {
            return Ok(());
        }
        let mut ledger = Arc::clone(&live.retry_ledger);
        let ops = std::mem::take(&mut self.pending_retry_ops);
        if !ops.is_empty() {
            let target = Arc::make_mut(&mut ledger);
            for op in ops.into_iter() {
                match op {
                    PendingRetryOp::PrimaryRecord {
                        key,
                        payload_sha256,
                        receipt,
                        now,
                    } => target.record(key, payload_sha256, receipt, now)?,
                    PendingRetryOp::SecondaryInstall { entry, now } => {
                        target.install_replication(*entry, now)?;
                    }
                }
            }
        }
        self.slow_mut().retry_ledger = Some(ledger);
        Ok(())
    }

    fn check_staged_retry(
        &mut self,
        live: &DiskTabletState,
        key: RetryLedgerKey,
        payload_sha256: &[u8; 32],
        now: MonoMillis,
    ) -> Result<LedgerLookup> {
        if let Some(ledger) = self
            .slow
            .as_deref_mut()
            .and_then(|s| s.retry_ledger.as_mut())
        {
            return Arc::make_mut(ledger).check(key, payload_sha256, now);
        }
        if !live
            .retry_ledger
            .has_headroom_for(self.pending_retry_ops.len().saturating_add(1))
        {
            self.materialize_retry_ledger(live)?;
            let ledger = self
                .slow_mut()
                .retry_ledger
                .as_mut()
                .expect("materialized retry ledger");
            return Arc::make_mut(ledger).check(key, payload_sha256, now);
        }
        if !self.pending_retry_ops.is_empty() {
            let ttl_ms = live.retry_ledger.config().ttl_ms;
            if let Some(op) = self
                .pending_retry_ops
                .iter()
                .rev()
                .find(|op| op.key() == key)
            {
                let expires_at = MonoMillis(op.recorded_at().0.saturating_add(ttl_ms));
                if now >= expires_at {
                    return Ok(LedgerLookup::Fresh);
                }
                return if op.digest() == payload_sha256 {
                    Ok(LedgerLookup::DuplicateHit(op.receipt()))
                } else {
                    Err(ContractError::PayloadDigestMismatch(Box::new(
                        hourwing_tablet_contract::PayloadDigestMismatchError {
                            scope_id: key.scope_id,
                            sub_batch_id: key.sub_batch_id,
                            expected_sha256: *op.digest(),
                            actual_sha256: *payload_sha256,
                        },
                    )))
                };
            }
        }
        live.retry_ledger.check_readonly(key, payload_sha256, now)
    }

    fn record_staged_primary_retry(
        &mut self,
        live: &DiskTabletState,
        key: RetryLedgerKey,
        payload_sha256: [u8; 32],
        receipt: SubBatchReceipt,
        now: MonoMillis,
    ) -> Result<()> {
        if let Some(ledger) = self
            .slow
            .as_deref_mut()
            .and_then(|s| s.retry_ledger.as_mut())
        {
            return Arc::make_mut(ledger).record(key, payload_sha256, receipt, now);
        }
        if !live
            .retry_ledger
            .has_headroom_for(self.pending_retry_ops.len().saturating_add(1))
        {
            self.materialize_retry_ledger(live)?;
            let ledger = self
                .slow_mut()
                .retry_ledger
                .as_mut()
                .expect("materialized retry ledger");
            return Arc::make_mut(ledger).record(key, payload_sha256, receipt, now);
        }
        self.pending_retry_ops
            .push_back(PendingRetryOp::PrimaryRecord {
                key,
                payload_sha256,
                receipt,
                now,
            });
        Ok(())
    }

    fn record_staged_secondary_retry(
        &mut self,
        live: &DiskTabletState,
        entry: RetryLedgerEntry,
        now: MonoMillis,
    ) -> Result<()> {
        if let Some(ledger) = self
            .slow
            .as_deref_mut()
            .and_then(|s| s.retry_ledger.as_mut())
        {
            return Arc::make_mut(ledger).install_replication(entry, now);
        }
        if entry.receipt.tablet_seq == TabletSeq::ZERO || !entry.receipt.epoch.is_nonzero() {
            return Err(ContractError::CorruptFormat(
                "unordered local replication receipts",
            ));
        }
        let last_seq = self
            .pending_retry_ops
            .iter()
            .rev()
            .find_map(|op| match op {
                PendingRetryOp::SecondaryInstall { entry, .. } => Some(entry.receipt.tablet_seq),
                PendingRetryOp::PrimaryRecord { .. } => None,
            })
            .or_else(|| {
                live.retry_ledger
                    .local_replications()
                    .last()
                    .map(|e| e.receipt.tablet_seq)
            });
        if last_seq.is_some_and(|prior| prior >= entry.receipt.tablet_seq) {
            return Err(ContractError::CorruptFormat(
                "unordered local replication receipts",
            ));
        }
        if !live
            .retry_ledger
            .has_headroom_for(self.pending_retry_ops.len().saturating_add(1))
        {
            self.materialize_retry_ledger(live)?;
            let ledger = self
                .slow_mut()
                .retry_ledger
                .as_mut()
                .expect("materialized retry ledger");
            return Arc::make_mut(ledger).install_replication(entry, now);
        }
        self.pending_retry_ops
            .push_back(PendingRetryOp::SecondaryInstall {
                entry: Box::new(entry),
                now,
            });
        Ok(())
    }

    #[inline]
    fn record_uncommitted_bounds(&mut self, seq: TabletSeq, tr: TimeRange) {
        match self.pending_uncommitted_bounds.back_mut() {
            None => self.pending_uncommitted_bounds.push_back((seq, tr)),
            Some((last_seq, _)) if *last_seq < seq => {
                self.pending_uncommitted_bounds.push_back((seq, tr));
            }
            Some((last_seq, cur)) if *last_seq == seq => {
                cur.min_ts = cur.min_ts.min(tr.min_ts);
                cur.max_ts = cur.max_ts.max(tr.max_ts);
            }
            Some(_) => {
                let mut merged = false;
                if let Some((_, cur)) = self
                    .pending_uncommitted_bounds
                    .iter_mut()
                    .rev()
                    .find(|(s, _)| *s == seq)
                {
                    cur.min_ts = cur.min_ts.min(tr.min_ts);
                    cur.max_ts = cur.max_ts.max(tr.max_ts);
                    merged = true;
                }
                if !merged {
                    self.pending_uncommitted_bounds.push_back((seq, tr));
                    self.bounds_unsorted = true;
                }
            }
        }
        if self.batch_added_bounds.first.is_none() {
            self.batch_added_bounds.first = Some((seq, tr));
        } else if let Some((_, cur)) = self
            .batch_added_bounds
            .first
            .iter_mut()
            .chain(self.batch_added_bounds.rest.iter_mut())
            .rev()
            .find(|(s, _)| *s == seq)
        {
            cur.min_ts = cur.min_ts.min(tr.min_ts);
            cur.max_ts = cur.max_ts.max(tr.max_ts);
        } else {
            self.batch_added_bounds.push((seq, tr));
        }
    }

    fn append_staging_float_rows(
        &mut self,
        seq: TabletSeq,
        header: staging::FloatHeader,
        rows: Vec<staging::FloatRow>,
        lo: i64,
        hi: i64,
    ) -> Result<Option<Arc<staging::Chunk>>> {
        if rows.is_empty() {
            return Ok(None);
        }
        if seq > self.committed_seq {
            self.record_uncommitted_bounds(seq, TimeRange::inclusive(lo, hi)?);
        }
        Ok(self.staging_samples.push_float_rows(header, rows))
    }

    fn append_staging_full_rows(
        &mut self,
        scope: ScopeId,
        seq: TabletSeq,
        samples: &[TimedSample],
        lo: i64,
        hi: i64,
    ) -> Result<()> {
        if samples.is_empty() {
            return Ok(());
        }
        if seq > self.committed_seq {
            self.record_uncommitted_bounds(seq, TimeRange::inclusive(lo, hi)?);
        }
        self.staging_samples.push_full_rows(scope, samples);
        Ok(())
    }

    fn append_staging_exemplars(
        &mut self,
        scope: ScopeId,
        seq: TabletSeq,
        exemplars: &[TimedExemplar],
    ) -> Result<()> {
        if exemplars.is_empty() {
            return Ok(());
        }
        let mut lo = i64::MAX;
        let mut hi = i64::MIN;
        for ex in exemplars {
            lo = lo.min(ex.timestamp_ms);
            hi = hi.max(ex.timestamp_ms);
        }
        if seq > self.committed_seq {
            self.record_uncommitted_bounds(seq, TimeRange::inclusive(lo, hi)?);
        }
        let dst = &mut self.slow_mut().staging_exemplars;
        dst.reserve(exemplars.len());
        for ex in exemplars {
            dst.push((scope, ex.clone()));
        }
        Ok(())
    }

    fn sync_committed_coverage_with_live(
        &mut self,
        live: &DiskTabletState,
        prev_committed: TabletSeq,
        new_committed: TabletSeq,
    ) -> Result<()> {
        if new_committed <= prev_committed {
            return Ok(());
        }
        let mut min_ts = i64::MAX;
        let mut max_ts = i64::MIN;

        for (_, tr) in live
            .uncommitted_seq_bounds
            .range_after_le(prev_committed, new_committed)
        {
            min_ts = min_ts.min(tr.min_ts);
            max_ts = max_ts.max(tr.max_ts);
        }
        for &(seq, tr) in self.pending_uncommitted_bounds.iter() {
            if seq > prev_committed && seq <= new_committed {
                min_ts = min_ts.min(tr.min_ts);
                max_ts = max_ts.max(tr.max_ts);
            }
        }
        self.pending_uncommitted_bounds
            .retain(|(seq, _)| *seq > new_committed);

        // Preserve legacy replay behavior when frame-indexed bounds alone do not cover row origins.
        if self.staging_has_mismatched_seq() {
            for (_, s) in self.staging_samples.iter() {
                if s.origin.tablet_seq > prev_committed.0 && s.origin.tablet_seq <= new_committed.0
                {
                    min_ts = min_ts.min(s.timestamp_ms);
                    max_ts = max_ts.max(s.timestamp_ms);
                }
            }
            if let Some(slow) = self.slow.as_deref() {
                for (_, ex) in &slow.staging_exemplars {
                    if ex.origin.tablet_seq > prev_committed.0
                        && ex.origin.tablet_seq <= new_committed.0
                    {
                        min_ts = min_ts.min(ex.timestamp_ms);
                        max_ts = max_ts.max(ex.timestamp_ms);
                    }
                }
            }
        }

        let sample_tr = if min_ts <= max_ts {
            Some(TimeRange::inclusive(min_ts, max_ts)?)
        } else {
            None
        };
        let cov = self
            .slow_mut()
            .coverage
            .get_or_insert_with(|| Arc::clone(&live.coverage));
        Arc::make_mut(cov).record_committed_write(
            SeqRange::new(TabletSeq(prev_committed.0 + 1), new_committed)?,
            sample_tr,
        )
    }
}

impl DiskTabletState {
    /// The normal WAL path uses frame-indexed bounds for coverage. Primaries
    /// assign the frame sequence and replicas verify it before appending, so
    /// only legacy replay can require scanning the complete staging prefix.
    /// Return the number of old rows actually present in this private stage.
    fn stage_for_wal(&self) -> (PendingTabletState, usize) {
        let (staging_samples, slow) = if self.staging_has_mismatched_seq {
            (
                self.staging_samples.clone(),
                Some(Box::new(PendingSlowState {
                    sealed_staging_count: self.sealed_staging_count,
                    staging_has_mismatched_seq: true,
                    replay_frames: self.replay_frames.clone(),
                    ..PendingSlowState::default()
                })),
            )
        } else {
            (StagingRows::new(), None)
        };
        let base = staging_samples.len();
        let staged = PendingTabletState {
            durable_seq: self.fence.durable_seq,
            committed_seq: self.fence.committed_seq,
            primary_seq_epoch: None,
            pending_retry_ops: TinyQueue::default(),
            pending_uncommitted_bounds: TinyQueue::default(),
            bounds_unsorted: false,
            batch_added_bounds: TinyList::default(),
            staging_samples,
            slow,
        };
        (staged, base)
    }

    fn flush_fast_indexes(&mut self) {
        if let Some(alloc) = self.allocator.as_mut().and_then(Arc::get_mut) {
            alloc.flush_fast_index_if_unique();
        }
        if let Some(dir) = Arc::get_mut(&mut self.directory) {
            dir.flush_fast_index_if_unique();
        }
        if let Some(ledger) = Arc::get_mut(&mut self.retry_ledger) {
            ledger.flush_if_unique();
        }
    }

    fn append_staging_samples(
        &mut self,
        scope: ScopeId,
        seq: TabletSeq,
        samples: &[TimedSample],
    ) -> Result<()> {
        let Some(batch) = staging::Batch::new(scope, samples) else {
            return Ok(());
        };
        let (lo, hi, mismatched) = batch.bounds(seq);
        if seq > self.fence.committed_seq {
            self.record_uncommitted_bounds(seq, TimeRange::inclusive(lo, hi)?);
        }
        if mismatched {
            let frames = self.replay_frames.get_or_insert_with(ReplayFrames::default);
            let start = frames.retired + self.staging_samples.len();
            Arc::make_mut(&mut frames.spans).push((start..start + samples.len(), seq));
            self.staging_has_mismatched_seq = true;
        }
        self.staging_samples.extend_verified(batch);
        Ok(())
    }

    fn append_staging_exemplars(
        &mut self,
        scope: ScopeId,
        seq: TabletSeq,
        exemplars: &[TimedExemplar],
    ) -> Result<()> {
        if exemplars.is_empty() {
            return Ok(());
        }
        let mut lo = i64::MAX;
        let mut hi = i64::MIN;
        for ex in exemplars {
            lo = lo.min(ex.timestamp_ms);
            hi = hi.max(ex.timestamp_ms);
        }
        if seq > self.fence.committed_seq {
            self.record_uncommitted_bounds(seq, TimeRange::inclusive(lo, hi)?);
        }
        let dst = Arc::make_mut(&mut self.staging_exemplars);
        dst.reserve(exemplars.len());
        for ex in exemplars {
            dst.push((scope, ex.clone()));
        }
        Ok(())
    }

    /// Legacy WAL rows can have an origin older than their enclosing frame.
    /// Origin visibility alone must not expose those rows before the frame
    /// commits. Later reads of the committed data still use origin watermarks,
    /// exactly like a checkpoint that has retired the WAL frame numbers.
    fn staging_frame_prefix(&self, through: TabletSeq) -> usize {
        let length = self.staging_samples.len();
        let Some(frames) = self.replay_frames.as_ref() else {
            return length;
        };
        let first_future = frames.spans.partition_point(|(_, seq)| *seq <= through);
        frames.spans.get(first_future).map_or(length, |(range, _)| {
            range.start.saturating_sub(frames.retired).min(length)
        })
    }

    fn committed_staging_len(&self) -> usize {
        let mut through = self.fence.committed_seq;
        if let Some(limit) = self.fence.donor_clamp {
            through = through.min(limit.committed_seq);
        }
        self.staging_frame_prefix(through)
    }

    fn committed_staging(&self) -> StagingRows {
        let mut rows = self.staging_samples.clone();
        rows.split_off(self.committed_staging_len());
        rows
    }

    #[inline]
    fn record_uncommitted_bounds(&mut self, seq: TabletSeq, tr: TimeRange) {
        self.uncommitted_seq_bounds.insert_or_merge(seq, tr);
    }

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
        for (_, tr) in self
            .uncommitted_seq_bounds
            .range_after_le(prev_committed, new_committed)
        {
            min_ts = min_ts.min(tr.min_ts);
            max_ts = max_ts.max(tr.max_ts);
        }
        self.uncommitted_seq_bounds.pop_front_le(new_committed);

        // Preserve legacy replay behavior when frame-indexed bounds alone do not cover row origins.
        if self.staging_has_mismatched_seq {
            for (_, s) in self.staging_samples.iter() {
                if s.origin.tablet_seq > prev_committed.0 && s.origin.tablet_seq <= new_committed.0
                {
                    min_ts = min_ts.min(s.timestamp_ms);
                    max_ts = max_ts.max(s.timestamp_ms);
                }
            }
            for (_, ex) in self.staging_exemplars.iter() {
                if ex.origin.tablet_seq > prev_committed.0
                    && ex.origin.tablet_seq <= new_committed.0
                {
                    min_ts = min_ts.min(ex.timestamp_ms);
                    max_ts = max_ts.max(ex.timestamp_ms);
                }
            }
        }

        let sample_tr = if min_ts <= max_ts {
            Some(TimeRange::inclusive(min_ts, max_ts)?)
        } else {
            None
        };
        Arc::make_mut(&mut self.coverage).record_committed_write(
            SeqRange::new(TabletSeq(prev_committed.0 + 1), new_committed)?,
            sample_tr,
        )
    }
}

/// Snapshot committed read view backed by open `HWTBL0P1` / `HWPART01` file handles on `Fs`.
///
/// Because `hourwing-faultfs::File` handles retain inode identity across `unlink`, concurrent or
/// subsequent compactions never invalidate an already-opened [`DiskCommittedReadView`].
pub struct DiskCommittedReadView<F: Fs> {
    scope_id: ScopeId,
    watermark: ReadWatermark,
    series: Vec<SeriesDef>,
    l0_readers: Vec<Arc<L0PartReader<PartHandle<F>>>>,
    l1_readers: Vec<Arc<L1PartReader<PartHandle<F>>>>,
    staging_by_series: BTreeMap<SeriesId, Vec<TimedSample>>,
    staging_exemplars_by_series: BTreeMap<SeriesId, Vec<TimedExemplar>>,
}

impl<F: Fs> CommittedReadView for DiskCommittedReadView<F> {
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
        let mut lww: BTreeMap<(SeriesId, i64), TimedSample> = BTreeMap::new();

        for l1 in &self.l1_readers {
            for s in l1.query_series(series_id, self.watermark, range)? {
                upsert_lww(&mut lww, s);
            }
        }
        for l0 in &self.l0_readers {
            for s in l0.query_scope_series(self.scope_id, series_id, self.watermark, range)? {
                upsert_lww(&mut lww, s);
            }
        }
        if let Some(staged) = self.staging_by_series.get(&series_id) {
            for s in staged {
                if s.timestamp_ms >= range.min_ts && s.timestamp_ms <= range.max_ts {
                    upsert_lww(&mut lww, s.clone());
                }
            }
        }

        Ok(lww.into_values().collect())
    }

    fn query_series_exemplars(
        &self,
        series_id: SeriesId,
        range: TimeRange,
    ) -> Result<Vec<TimedExemplar>> {
        let mut out = Vec::new();
        for l1 in &self.l1_readers {
            if l1.meta().exemplar_count == 0
                || !l1.may_contain_series_shard(series_id)
                || l1.meta().time_window.intersect(range).is_none()
            {
                continue;
            }
            let whole_visible = l1.meta().is_fully_visible_at(self.watermark);
            l1.visit_exemplars(|ex| {
                if ex.series_id == series_id
                    && ex.timestamp_ms >= range.min_ts
                    && ex.timestamp_ms <= range.max_ts
                    && (whole_visible || ex.origin.is_visible_at(self.watermark))
                {
                    out.push(ex);
                }
                Ok(())
            })?;
        }
        for l0 in &self.l0_readers {
            let Some(sec) = l0.summary_for_scope(self.scope_id) else {
                continue;
            };
            if sec.exemplar_count == 0 || sec.section_time_range.intersect(range).is_none() {
                continue;
            }
            let whole_visible = sec.is_fully_visible_at(self.watermark);
            l0.visit_scope_exemplars(self.scope_id, |ex| {
                if ex.series_id == series_id
                    && ex.timestamp_ms >= range.min_ts
                    && ex.timestamp_ms <= range.max_ts
                    && (whole_visible || ex.origin.is_visible_at(self.watermark))
                {
                    out.push(ex);
                }
                Ok(())
            })?;
        }
        if let Some(staged) = self.staging_exemplars_by_series.get(&series_id) {
            for ex in staged {
                if ex.timestamp_ms >= range.min_ts && ex.timestamp_ms <= range.max_ts {
                    out.push(ex.clone());
                }
            }
        }
        out.sort_by(TimedExemplar::cmp_order);
        out.dedup_by(|a, b| a.same_point(b));
        Ok(out)
    }
}

fn ensure_root_dir_durable<F: Fs>(fs: &F, root: &Path) -> Result<()> {
    let norm = normalize(root)
        .map_err(|e| ContractError::StorageIo(format!("normalize root {}: {e}", root.display())))?;
    if norm == Path::new("/") {
        fs.sync_dir(Path::new("/"))
            .map_err(|e| ContractError::StorageIo(format!("sync root /: {e}")))
    } else {
        ensure_dir_durable(fs, &norm).map_err(|e| {
            ContractError::StorageIo(format!("ensure_dir_durable {}: {e}", norm.display()))
        })
    }
}

/// Changed definitions from one accepted WAL record, in node LSN order.
/// A batch may update the same series more than once at different LSNs.
struct StagedDefinitions {
    node_lsn: u64,
    ids: Vec<SeriesId>,
}

/// Delta captured during `prepare_*` and merged into `PersistentTabletPool::tablets` by
/// `publish_wal_up_to` after `sync_data`, preserving maintenance-owned `checkpoint_cut_seq`,
#[derive(Default)]
struct PendingSlowDelta {
    full_fence: Option<Box<TabletFenceState>>,
    coverage: Option<Arc<CoverageManifest>>,
    allocator: Option<Option<Arc<PrimarySeriesAllocator>>>,
    directory: Option<Arc<ReplicaSeriesDirectory>>,
    retry_ledger_override: Option<Arc<RetryLedger>>,
    extra_retry_ops: Vec<PendingRetryOp>,
    extra_uncommitted_bounds: Vec<(TabletSeq, TimeRange)>,
    extra_staging: StagingRows,
    appended_exemplars: Vec<(ScopeId, TimedExemplar)>,
    added_dirty_defs: Vec<StagedDefinitions>,
}

/// Compact per-tablet WAL delta (`slow` is `None` on steady-state primary writes).
/// Preserves concurrent maintenance updates (`l0_parts`, `l1_parts`, prefix-trimmed staging/defs).
struct PendingTabletDelta {
    /// Non-zero on steady-state primary writes unless `slow.full_fence` is set.
    fast_epoch: Epoch,
    fast_durable_seq: TabletSeq,
    first_retry_op: Option<PendingRetryOp>,
    /// `TabletSeq::ZERO` when no bound was recorded in this delta.
    first_bound_seq: TabletSeq,
    first_bound_range: TimeRange,
    first_staging_chunk: Option<Arc<staging::Chunk>>,
    slow: Option<Box<PendingSlowDelta>>,
}

impl Default for PendingTabletDelta {
    #[inline]
    fn default() -> Self {
        Self {
            fast_epoch: Epoch::ZERO,
            fast_durable_seq: TabletSeq::ZERO,
            first_retry_op: None,
            first_bound_seq: TabletSeq::ZERO,
            first_bound_range: TimeRange {
                min_ts: 0,
                max_ts: 0,
            },
            first_staging_chunk: None,
            slow: None,
        }
    }
}

impl PendingTabletDelta {
    #[inline]
    fn slow_mut(&mut self) -> &mut PendingSlowDelta {
        self.slow
            .get_or_insert_with(|| Box::new(PendingSlowDelta::default()))
    }

    #[inline]
    fn directory_override(&self) -> Option<&Arc<ReplicaSeriesDirectory>> {
        self.slow.as_deref().and_then(|s| s.directory.as_ref())
    }

    #[inline]
    fn allocator_override(&self) -> Option<&Option<Arc<PrimarySeriesAllocator>>> {
        self.slow.as_deref().and_then(|s| s.allocator.as_ref())
    }

    #[inline]
    fn push_retry_op(&mut self, op: PendingRetryOp) {
        if self.first_retry_op.is_none() {
            self.first_retry_op = Some(op);
        } else {
            self.slow_mut().extra_retry_ops.push(op);
        }
    }

    #[inline]
    fn push_bound(&mut self, seq: TabletSeq, tr: TimeRange) {
        if self.first_bound_seq == TabletSeq::ZERO {
            self.first_bound_seq = seq;
            self.first_bound_range = tr;
        } else {
            self.slow_mut().extra_uncommitted_bounds.push((seq, tr));
        }
    }

    #[inline]
    fn push_staging_chunk(&mut self, chunk: Arc<staging::Chunk>) {
        if self.first_staging_chunk.is_none()
            && self
                .slow
                .as_deref()
                .is_none_or(|s| s.extra_staging.is_empty())
        {
            self.first_staging_chunk = Some(chunk);
        } else {
            self.slow_mut().extra_staging.push_chunk(chunk);
        }
    }

    #[cfg(test)]
    fn staging_len(&self) -> usize {
        self.first_staging_chunk.as_ref().map_or(0, |c| c.len())
            + self.slow.as_deref().map_or(0, |s| s.extra_staging.len())
    }

    #[cfg(test)]
    fn staging_is_empty(&self) -> bool {
        self.staging_len() == 0
    }

    fn merge_from(&mut self, mut next: Self) {
        let next_full_fence = next.slow.as_deref_mut().and_then(|s| s.full_fence.take());
        if let Some(mut next_f) = next_full_fence {
            if let Some(prev_f) = self.slow.as_deref_mut().and_then(|s| s.full_fence.as_mut()) {
                for (slot, max_local) in std::mem::take(&mut prev_f.max_local_by_slot) {
                    let cur = next_f.max_local_by_slot.entry(slot).or_insert(0);
                    if max_local > *cur {
                        *cur = max_local;
                    }
                }
            }
            self.fast_epoch = Epoch::ZERO;
            self.fast_durable_seq = TabletSeq::ZERO;
            self.slow_mut().full_fence = Some(next_f);
        } else if next.fast_epoch.is_nonzero() {
            if let Some(prev_f) = self.slow.as_deref_mut().and_then(|s| s.full_fence.as_mut()) {
                let _ =
                    prev_f.advance_primary_durable_seq_fast(next.fast_epoch, next.fast_durable_seq);
            } else {
                self.fast_epoch = next.fast_epoch;
                self.fast_durable_seq = next.fast_durable_seq;
            }
        }

        let mut next_extra_retry = Vec::new();
        let mut next_extra_bounds = Vec::new();
        let mut next_extra_staging = StagingRows::new();
        let mut clear_added_retry_ops = false;
        if let Some(next_slow) = next.slow {
            next_extra_retry = next_slow.extra_retry_ops;
            next_extra_bounds = next_slow.extra_uncommitted_bounds;
            next_extra_staging = next_slow.extra_staging;
            if next_slow.coverage.is_some()
                || next_slow.allocator.is_some()
                || next_slow.directory.is_some()
                || next_slow.retry_ledger_override.is_some()
                || !next_slow.appended_exemplars.is_empty()
                || !next_slow.added_dirty_defs.is_empty()
            {
                let slow = self.slow_mut();
                if let Some(cov) = next_slow.coverage {
                    slow.coverage = Some(cov);
                }
                if let Some(alloc) = next_slow.allocator {
                    slow.allocator = Some(alloc);
                }
                if let Some(dir) = next_slow.directory {
                    slow.directory = Some(dir);
                }
                if let Some(ledger) = next_slow.retry_ledger_override {
                    slow.retry_ledger_override = Some(ledger);
                    slow.extra_retry_ops.clear();
                    clear_added_retry_ops = true;
                }
                if !next_slow.appended_exemplars.is_empty() {
                    slow.appended_exemplars.extend(next_slow.appended_exemplars);
                }
                if !next_slow.added_dirty_defs.is_empty() {
                    slow.added_dirty_defs.extend(next_slow.added_dirty_defs);
                }
            }
        }
        if clear_added_retry_ops {
            self.first_retry_op = None;
        }
        if self
            .slow
            .as_deref()
            .is_none_or(|s| s.retry_ledger_override.is_none())
        {
            if let Some(op) = next.first_retry_op {
                self.push_retry_op(op);
            }
            for op in next_extra_retry {
                self.push_retry_op(op);
            }
        }
        if next.first_bound_seq != TabletSeq::ZERO {
            self.push_bound(next.first_bound_seq, next.first_bound_range);
        }
        for (seq, tr) in next_extra_bounds {
            self.push_bound(seq, tr);
        }
        if let Some(chunk) = next.first_staging_chunk {
            self.push_staging_chunk(chunk);
        }
        if !next_extra_staging.is_empty() {
            self.slow_mut().extra_staging.append(next_extra_staging);
        }
    }
}

/// Contiguous sorted-by-`TabletId` store of in-flight `PendingTabletState`s.
/// Inactive slots (`last_lsn == 0`) stay warm in place so consecutive sync waves avoid
/// `HashMap` hashing/probing/draining and retain `VecDeque` capacities across writes.
#[derive(Default)]
struct PendingTablets {
    entries: Vec<(TabletId, (u64, PendingTabletState))>,
    active: usize,
}

impl PendingTablets {
    #[inline]
    fn is_empty(&self) -> bool {
        self.active == 0
    }

    #[inline]
    fn contains_key(&self, tid: &TabletId) -> bool {
        self.entries
            .binary_search_by_key(tid, |e| e.0)
            .is_ok_and(|idx| self.entries[idx].1 .0 > 0)
    }

    #[inline]
    fn get(&self, tid: &TabletId) -> Option<&(u64, PendingTabletState)> {
        let idx = self.entries.binary_search_by_key(tid, |e| e.0).ok()?;
        let slot = &self.entries[idx].1;
        (slot.0 > 0).then_some(slot)
    }

    #[inline]
    fn get_mut(&mut self, tid: &TabletId) -> Option<&mut (u64, PendingTabletState)> {
        let idx = self.entries.binary_search_by_key(tid, |e| e.0).ok()?;
        let slot = &mut self.entries[idx].1;
        (slot.0 > 0).then_some(slot)
    }

    fn insert(&mut self, tid: TabletId, val: (u64, PendingTabletState)) {
        match self.entries.binary_search_by_key(&tid, |e| e.0) {
            Ok(idx) => {
                let was_active = self.entries[idx].1 .0 > 0;
                let now_active = val.0 > 0;
                self.entries[idx].1 = val;
                if !was_active && now_active {
                    self.active += 1;
                } else if was_active && !now_active {
                    self.active -= 1;
                }
            }
            Err(idx) => {
                if val.0 > 0 {
                    self.active += 1;
                }
                self.entries.insert(idx, (tid, val));
            }
        }
    }

    fn remove(&mut self, tid: &TabletId) -> Option<(u64, PendingTabletState)> {
        let idx = self.entries.binary_search_by_key(tid, |e| e.0).ok()?;
        let slot = &mut self.entries[idx].1;
        if slot.0 == 0 {
            return None;
        }
        let lsn = slot.0;
        slot.0 = 0;
        self.active -= 1;
        let state = std::mem::replace(
            &mut slot.1,
            PendingTabletState {
                durable_seq: TabletSeq::ZERO,
                committed_seq: TabletSeq::ZERO,
                primary_seq_epoch: None,
                pending_retry_ops: TinyQueue::default(),
                pending_uncommitted_bounds: TinyQueue::default(),
                bounds_unsorted: false,
                batch_added_bounds: TinyList::default(),
                staging_samples: StagingRows::new(),
                slow: None,
            },
        );
        Some((lsn, state))
    }

    #[inline]
    fn clear_all(&mut self) {
        if self.active == 0 {
            return;
        }
        for (_, (lsn, pending)) in &mut self.entries {
            if *lsn > 0 {
                *lsn = 0;
                pending.reset_or_drop_slow();
            }
        }
        self.active = 0;
    }

    #[inline]
    fn clear_hard(&mut self) {
        self.entries.clear();
        self.active = 0;
    }

    #[inline]
    fn activate_slot_at_index(
        &mut self,
        idx: usize,
        live: &DiskTabletState,
    ) -> (bool, u64, usize, usize, &mut (u64, PendingTabletState)) {
        let slot = &mut self.entries[idx].1;
        if slot.0 > 0 {
            let prev_lsn = slot.0;
            let base_staging_len = slot.1.staging_samples.len();
            let base_retry_len = slot.1.pending_retry_ops.len();
            (false, prev_lsn, base_staging_len, base_retry_len, slot)
        } else {
            let base_staging_len = slot.1.reseed_from_live(live);
            let base_retry_len = slot.1.pending_retry_ops.len();
            slot.0 = u64::MAX;
            self.active += 1;
            (true, 0, base_staging_len, base_retry_len, slot)
        }
    }

    #[inline]
    fn prepare_slot_sorted(
        &mut self,
        cursor: &mut usize,
        tid: TabletId,
        live: &DiskTabletState,
    ) -> (bool, u64, usize, usize, &mut (u64, PendingTabletState)) {
        while self.entries.get(*cursor).is_some_and(|e| e.0 < tid) {
            *cursor += 1;
        }
        if self.entries.get(*cursor).is_some_and(|e| e.0 == tid) {
            let idx = *cursor;
            *cursor += 1;
            return self.activate_slot_at_index(idx, live);
        }
        let (staged, base_staging_len) = live.stage_for_wal();
        let base_retry_len = staged.pending_retry_ops.len();
        let idx = *cursor;
        self.entries.insert(idx, (tid, (u64::MAX, staged)));
        self.active += 1;
        *cursor = idx + 1;
        (
            true,
            0,
            base_staging_len,
            base_retry_len,
            &mut self.entries[idx].1,
        )
    }

    fn prepare_slot_unsorted(
        &mut self,
        tid: TabletId,
        live: &DiskTabletState,
    ) -> (bool, u64, usize, usize, &mut (u64, PendingTabletState)) {
        match self.entries.binary_search_by_key(&tid, |e| e.0) {
            Ok(idx) => self.activate_slot_at_index(idx, live),
            Err(idx) => {
                let (staged, base_staging_len) = live.stage_for_wal();
                let base_retry_len = staged.pending_retry_ops.len();
                self.entries.insert(idx, (tid, (u64::MAX, staged)));
                self.active += 1;
                (
                    true,
                    0,
                    base_staging_len,
                    base_retry_len,
                    &mut self.entries[idx].1,
                )
            }
        }
    }

    fn deactivate_slot(&mut self, tid: TabletId) -> Option<Arc<RetryLedger>> {
        let idx = self.entries.binary_search_by_key(&tid, |e| e.0).ok()?;
        let slot = &mut self.entries[idx].1;
        if slot.0 == 0 {
            return None;
        }
        slot.0 = 0;
        self.active -= 1;
        let ledger = slot
            .1
            .slow
            .as_deref_mut()
            .and_then(|s| s.retry_ledger.take());
        slot.1.reset_or_drop_slow();
        ledger
    }

    #[inline]
    fn trim_or_clear_at(
        &mut self,
        cursor: &mut usize,
        tid: TabletId,
        durable_seq: TabletSeq,
        flushed_lsn: u64,
        clear_all_mode: bool,
    ) {
        while self.entries.get(*cursor).is_some_and(|e| e.0 < tid) {
            *cursor += 1;
        }
        if self.entries.get(*cursor).is_some_and(|e| e.0 == tid) {
            let (last_lsn, pending) = &mut self.entries[*cursor].1;
            *cursor += 1;
            if *last_lsn == 0 {
                return;
            }
            if clear_all_mode || *last_lsn <= flushed_lsn {
                *last_lsn = 0;
                self.active -= 1;
                pending.reset_or_drop_slow();
            } else {
                pending.trim_published(durable_seq);
            }
        }
    }

    #[inline]
    fn trim_or_clear_unsorted(
        &mut self,
        tid: TabletId,
        durable_seq: TabletSeq,
        flushed_lsn: u64,
        clear_all_mode: bool,
    ) {
        if let Ok(idx) = self.entries.binary_search_by_key(&tid, |e| e.0) {
            let (last_lsn, pending) = &mut self.entries[idx].1;
            if *last_lsn == 0 {
                return;
            }
            if clear_all_mode || *last_lsn <= flushed_lsn {
                *last_lsn = 0;
                self.active -= 1;
                pending.reset_or_drop_slow();
            } else {
                pending.trim_published(durable_seq);
            }
        }
    }

    fn retain_active(
        &mut self,
        mut keep: impl FnMut(TabletId, &mut (u64, PendingTabletState)) -> bool,
    ) {
        if self.active == 0 {
            return;
        }
        for (tid, slot) in &mut self.entries {
            if slot.0 == 0 {
                continue;
            }
            if !keep(*tid, slot) {
                slot.0 = 0;
                self.active -= 1;
                slot.1.reset_or_drop_slow();
            }
        }
    }
}

#[cfg(test)]
impl std::ops::Index<&TabletId> for PendingTablets {
    type Output = (u64, PendingTabletState);

    fn index(&self, tid: &TabletId) -> &Self::Output {
        self.get(tid)
            .expect("tablet id missing from pending_tablets")
    }
}

#[derive(Default)]
struct PendingDeltas(Vec<(TabletId, PendingTabletDelta)>);

impl PendingDeltas {
    fn get_mut(&mut self, tid: &TabletId) -> Option<&mut PendingTabletDelta> {
        self.0.iter_mut().find(|(t, _)| t == tid).map(|(_, d)| d)
    }
}

impl std::ops::Index<&TabletId> for PendingDeltas {
    type Output = PendingTabletDelta;

    fn index(&self, tid: &TabletId) -> &Self::Output {
        self.0
            .iter()
            .find(|(t, _)| t == tid)
            .map(|(_, d)| d)
            .expect("tablet id missing from pending WAL deltas")
    }
}

struct PendingWalBatch {
    end_lsn: u64,
    deltas: PendingDeltas,
    count_as_sync: bool,
}

struct StagedTabletEntry {
    tablet_id: TabletId,
    state: PendingTabletState,
    base_staging_len: usize,
    base_retry_len: usize,
    from_pending_lsn: Option<u64>,
    mutated: bool,
    dirty_defs: Vec<StagedDefinitions>,
}

struct StagedTablets {
    entries: Vec<StagedTabletEntry>,
    max_tid: Option<TabletId>,
}

impl StagedTablets {
    fn with_capacity(cap: usize) -> Self {
        Self {
            entries: Vec::with_capacity(cap),
            max_tid: None,
        }
    }

    #[cfg(test)]
    fn single(tablet_id: TabletId, state: PendingTabletState, base_staging_len: usize) -> Self {
        let base_retry_len = state.pending_retry_ops.len();
        Self {
            entries: vec![StagedTabletEntry {
                tablet_id,
                state,
                base_staging_len,
                base_retry_len,
                from_pending_lsn: None,
                mutated: true,
                dirty_defs: Vec::new(),
            }],
            max_tid: Some(tablet_id),
        }
    }

    #[inline]
    fn get_or_take_pending(
        &mut self,
        tid: TabletId,
        pending_tablets: &mut PendingTablets,
        live: &DiskTabletState,
    ) -> &mut StagedTabletEntry {
        if self.max_tid.is_some_and(|max| tid <= max) {
            if let Some(pos) = self.entries.iter().position(|e| e.tablet_id == tid) {
                return &mut self.entries[pos];
            }
        }
        let (state, base_staging_len, from_pending_lsn) = if !pending_tablets.is_empty() {
            if let Some((prev_lsn, prev_state)) = pending_tablets.remove(&tid) {
                let base_staging_len = prev_state.staging_samples.len();
                (prev_state, base_staging_len, Some(prev_lsn))
            } else {
                let (state, base_staging_len) = live.stage_for_wal();
                (state, base_staging_len, None)
            }
        } else {
            let (state, base_staging_len) = live.stage_for_wal();
            (state, base_staging_len, None)
        };
        let base_retry_len = state.pending_retry_ops.len();
        self.max_tid = Some(self.max_tid.map_or(tid, |max| max.max(tid)));
        self.entries.push(StagedTabletEntry {
            tablet_id: tid,
            state,
            base_staging_len,
            base_retry_len,
            from_pending_lsn,
            mutated: false,
            dirty_defs: Vec::new(),
        });
        let last = self.entries.len() - 1;
        &mut self.entries[last]
    }
}

/// Encoded/staged WAL batch ready to be encoded and synced on `WalIo` completely outside
/// `PersistentTabletPool`'s mutex. Dropping an uncompleted non-empty flush poisons `WalIo`
/// fail-closed so no subsequent contiguous LSN can ever stall.
pub struct PreparedWalFlush<F: Fs> {
    fs: Arc<F>,
    wal_io: Arc<WalIo<F>>,
    poisoned_flag: Arc<AtomicBool>,
    collect_until: Option<std::time::Instant>,
    start_lsn: u64,
    end_lsn: u64,
    records: Vec<PreparedWalRecord>,
    // Input batch retained until off-lock flush completion so freeing its per-tablet
    // sample Vecs never holds `PersistentTabletPool`'s mutex.
    _deferred_batch: Option<NodeWriteBatch>,
    completed: bool,
}

impl<F: Fs> PreparedWalFlush<F> {
    fn new(
        fs: Arc<F>,
        wal_io: Arc<WalIo<F>>,
        poisoned_flag: Arc<AtomicBool>,
        start_lsn: u64,
        end_lsn: u64,
        records: Vec<PreparedWalRecord>,
    ) -> Self {
        Self {
            fs,
            wal_io,
            poisoned_flag,
            collect_until: None,
            start_lsn,
            end_lsn,
            records,
            _deferred_batch: None,
            completed: false,
        }
    }

    #[inline]
    fn with_deferred_batch(mut self, batch: NodeWriteBatch) -> Self {
        self._deferred_batch = Some(batch);
        self
    }

    fn wait_only(
        fs: Arc<F>,
        wal_io: Arc<WalIo<F>>,
        poisoned_flag: Arc<AtomicBool>,
        target_lsn: u64,
    ) -> Self {
        Self {
            fs,
            wal_io,
            poisoned_flag,
            collect_until: None,
            start_lsn: target_lsn,
            end_lsn: target_lsn,
            records: Vec::new(),
            _deferred_batch: None,
            completed: false,
        }
    }

    fn poison_wal_and_store(&self, err: &ContractError) {
        self.poisoned_flag.store(true, Ordering::Release);
        self.wal_io.poison(err.clone());
    }

    fn encode_and_verify(&self) -> Result<EncodedWalBatch> {
        let (bytes, encoded_end_lsn, seq_updates) =
            match encode_prepared_wal_batch(self.start_lsn, &self.records) {
                Ok(v) => v,
                Err(err) => {
                    self.poison_wal_and_store(&err);
                    return Err(err);
                }
            };
        if encoded_end_lsn != self.end_lsn {
            let err = ContractError::CorruptFormat(
                "encoded WAL batch end_lsn disagrees with reserved end_lsn",
            );
            self.poison_wal_and_store(&err);
            return Err(err);
        }
        Ok((bytes, encoded_end_lsn, seq_updates))
    }

    /// Number of newly staged secondary samples. Retries waiting for an
    /// earlier flush and commit-only advances have no data records.
    pub fn replica_sample_count(&self) -> usize {
        self.records
            .iter()
            .map(|rec| match rec {
                PreparedWalRecord::Full(
                    _,
                    _,
                    _,
                    _,
                    WalRecordPayload::SecondaryReplicate { samples, .. },
                ) => samples.len(),
                PreparedWalRecord::CompactSecondaryFloats { chunk, .. } => {
                    chunk.as_floats().map_or(0, |(_, rows)| rows.len())
                }
                _ => 0,
            })
            .sum()
    }

    /// Allow another ready batch to share the next barrier on an idle WAL.
    /// Encoding consumes the same time budget. A waiter never delays an
    /// existing flusher or an already assembled prefix.
    pub fn collect_until(mut self, deadline: Option<std::time::Instant>) -> Self {
        self.collect_until = deadline;
        self
    }

    /// Encodes frames (pure CPU, no locks) and syncs them durably via `WalIo` (no pool lock).
    pub fn flush_durable(mut self) -> Result<WalFlushMeta> {
        self.completed = true;
        if self.records.is_empty() {
            return self.wal_io.wait_flushed(self.end_lsn);
        }
        let (bytes, _, seq_updates) = self.encode_and_verify()?;
        self.wal_io.flush_ready(
            self.fs.as_ref(),
            self.start_lsn,
            self.end_lsn,
            bytes,
            seq_updates,
            self.collect_until,
        )
    }

    /// Encodes frames, syncs them durably via `WalIo`, and moves/materializes replication payloads
    /// outside the pool lock so callers can forward them to secondaries without blocking staging.
    pub fn flush_durable_for_replicate(
        mut self,
    ) -> Result<(WalFlushMeta, Vec<Option<ReplicateSubBatchPayload>>)> {
        self.completed = true;
        if self.records.is_empty() {
            let meta = self.wal_io.wait_flushed(self.end_lsn)?;
            return Ok((meta, Vec::new()));
        }
        let (bytes, _, seq_updates) = self.encode_and_verify()?;
        let meta = self.wal_io.flush_ready(
            self.fs.as_ref(),
            self.start_lsn,
            self.end_lsn,
            bytes,
            seq_updates,
            self.collect_until,
        )?;
        let extracted: Vec<Option<ReplicateSubBatchPayload>> = std::mem::take(&mut self.records)
            .into_iter()
            .map(|rec| match rec {
                PreparedWalRecord::Full(
                    _,
                    _,
                    _,
                    _,
                    WalRecordPayload::PrimaryWrite {
                        series_defs,
                        samples,
                        exemplars,
                        ..
                    },
                ) => Some((series_defs, ReplicateSamples::Full(samples), exemplars)),
                PreparedWalRecord::CompactPrimaryFloats { chunk, .. } => Some((
                    Vec::new(),
                    ReplicateSamples::CompactFloats(CompactFloatSamples::from_floats_chunk(chunk)),
                    Vec::new(),
                )),
                _ => None,
            })
            .collect();
        Ok((meta, extracted))
    }
}

impl<F: Fs> Drop for PreparedWalFlush<F> {
    fn drop(&mut self) {
        if !self.completed && !self.records.is_empty() {
            let err = ContractError::StorageIo(
                "prepared WAL flush dropped before completion".to_string(),
            );
            self.poison_wal_and_store(&err);
        }
    }
}

/// Result of phase 1 (`prepare_node_write_batch_for_replicate`) under the pool lock.
pub enum PreparedWriteBatch<F: Fs> {
    Immediate(NodeWriteOutcome, Vec<Option<ReplicateSubBatchPayload>>),
    Pending {
        flush: PreparedWalFlush<F>,
        tentative_results: Vec<(Result<TabletWriteDurableAck>, bool, Option<usize>)>,
        /// One logical write batch, or zero for a wait-only retry.
        wal_sync_ops: u64,
    },
}

/// Result of phase 1 (`prepare_node_replicate_batch`) under the pool lock.
pub enum PreparedReplicateBatch<F: Fs> {
    Immediate(NodeReplicateOutcome),
    Pending {
        flush: PreparedWalFlush<F>,
        tentative_results: Vec<(Result<TabletReplicateAck>, bool)>,
        /// One logical data batch, or zero for retries and commit-only advances.
        wal_sync_ops: u64,
    },
}

/// Result of phase 1 (`prepare_advance_committed_batch`) under the pool lock.
pub enum PreparedCommitAdvance<F: Fs> {
    Noop,
    Pending(PreparedWalFlush<F>),
}

/// Lightweight copy of a tablet's lease/fence authority metadata and committed watermark.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TabletFenceSnapshotEntry {
    pub scope_group: ScopeGroupId,
    pub tablet_id: TabletId,
    pub slot_range: SlotRange,
    pub role: TabletRole,
    pub installed_epoch: Epoch,
    pub fenced_epoch: Epoch,
    pub committed_seq: TabletSeq,
}

struct LiveTabletFenceSlot {
    scope_group: ScopeGroupId,
    tablet_id: TabletId,
    slot_range: SlotRange,
    role: TabletRole,
    installed_epoch: Epoch,
    fenced_epoch: Epoch,
    committed_seq: AtomicU64,
}

impl LiveTabletFenceSlot {
    fn from_state(scope_group: ScopeGroupId, fence: &TabletFenceState) -> Self {
        Self {
            scope_group,
            tablet_id: fence.tablet_id,
            slot_range: fence.slot_range,
            role: fence.role,
            installed_epoch: fence.installed_epoch,
            fenced_epoch: fence.fenced_epoch,
            committed_seq: AtomicU64::new(fence.committed_seq.0),
        }
    }

    fn matches_meta(&self, scope_group: ScopeGroupId, fence: &TabletFenceState) -> bool {
        self.scope_group == scope_group
            && self.tablet_id == fence.tablet_id
            && self.slot_range == fence.slot_range
            && self.role == fence.role
            && self.installed_epoch == fence.installed_epoch
            && self.fenced_epoch == fence.fenced_epoch
    }

    fn to_entry(&self) -> TabletFenceSnapshotEntry {
        TabletFenceSnapshotEntry {
            scope_group: self.scope_group,
            tablet_id: self.tablet_id,
            slot_range: self.slot_range,
            role: self.role,
            installed_epoch: self.installed_epoch,
            fenced_epoch: self.fenced_epoch,
            committed_seq: TabletSeq(self.committed_seq.load(Ordering::Acquire)),
        }
    }
}

/// Leaf snapshot of per-tablet fence metadata and atomic committed watermarks maintained by
/// [`PersistentTabletPool`]. Callers such as lease renewal can read watermarks and fence metadata
/// without acquiring the outer pool lock.
#[derive(Default)]
pub struct TabletFenceSnapshot {
    slots: parking_lot::RwLock<BTreeMap<TabletId, LiveTabletFenceSlot>>,
}

impl TabletFenceSnapshot {
    fn from_tablets(tablets: &BTreeMap<TabletId, DiskTabletState>) -> Self {
        let map = tablets
            .iter()
            .map(|(&tid, state)| {
                (
                    tid,
                    LiveTabletFenceSlot::from_state(state.scope_group, &state.fence),
                )
            })
            .collect();
        Self {
            slots: parking_lot::RwLock::new(map),
        }
    }

    fn replace_all(&self, tablets: &BTreeMap<TabletId, DiskTabletState>) {
        let mut slots = self.slots.write();
        slots.retain(|tid, _| tablets.contains_key(tid));
        for (&tid, state) in tablets {
            if let Some(existing) = slots.get_mut(&tid) {
                if existing.matches_meta(state.scope_group, &state.fence) {
                    existing
                        .committed_seq
                        .store(state.fence.committed_seq.0, Ordering::Release);
                    continue;
                }
            }
            slots.insert(
                tid,
                LiveTabletFenceSlot::from_state(state.scope_group, &state.fence),
            );
        }
    }

    fn sync_tablet(&self, scope_group: ScopeGroupId, fence: &TabletFenceState) {
        // Fast path: committed_seq-only advance takes a shared read lock + atomic Release store.
        {
            let slots = self.slots.read();
            if let Some(slot) = slots.get(&fence.tablet_id) {
                if slot.matches_meta(scope_group, fence) {
                    slot.committed_seq
                        .store(fence.committed_seq.0, Ordering::Release);
                    return;
                }
            }
        }
        let mut slots = self.slots.write();
        slots.insert(
            fence.tablet_id,
            LiveTabletFenceSlot::from_state(scope_group, fence),
        );
    }

    /// Returns `(scope_group, tablet_id, committed_seq)` for every tablet registered in the pool.
    pub fn watermarks(&self) -> Vec<(ScopeGroupId, TabletId, u64)> {
        let slots = self.slots.read();
        slots
            .values()
            .map(|slot| {
                (
                    slot.scope_group,
                    slot.tablet_id,
                    slot.committed_seq.load(Ordering::Acquire),
                )
            })
            .collect()
    }

    /// Returns `(scope_group, tablet_id, committed_seq, installed_epoch)` for every tablet.
    pub fn installed_watermarks(&self) -> Vec<(ScopeGroupId, TabletId, u64, Epoch)> {
        let slots = self.slots.read();
        slots
            .values()
            .map(|slot| {
                (
                    slot.scope_group,
                    slot.tablet_id,
                    slot.committed_seq.load(Ordering::Acquire),
                    slot.installed_epoch,
                )
            })
            .collect()
    }

    /// Returns a snapshot of the requested tablet's fence metadata and committed watermark.
    pub fn get(&self, tablet_id: TabletId) -> Option<TabletFenceSnapshotEntry> {
        self.slots
            .read()
            .get(&tablet_id)
            .map(LiveTabletFenceSlot::to_entry)
    }
}

/// Identifies a pair of immutable primary indexes. Changes go through
/// Arc::make_mut or replacement, so a weak handle cannot follow a change
/// or keep a superseded directory resident while a peer is being queried.
pub struct PrimaryIdentityVersion {
    allocator: std::sync::Weak<PrimarySeriesAllocator>,
    directory: std::sync::Weak<ReplicaSeriesDirectory>,
}

impl PrimaryIdentityVersion {
    /// A reservation alone is insufficient. Use the actual definition
    /// origin that would accompany the samples in a backfill epoch.
    pub fn lookup(&self, scope: ScopeId, packed: &[u8]) -> Option<(SeriesId, OriginSeq)> {
        let id = self
            .allocator
            .upgrade()?
            .lookup_reserved_id(scope, packed)?;
        let origin = self
            .directory
            .upgrade()?
            .known_series_origin(scope, id)
            .ok()?;
        Some((id, origin))
    }
}

// Only constructed when the selected V2 root has been stabilized and
// optional scratch pages cannot be created for lack of space.
struct OrphanCheck {
    files: BTreeSet<PathBuf>,
    replay_ids: BTreeSet<(TabletId, SeriesId)>,
}

impl OrphanCheck {
    fn prepare<F: Fs>(
        fs: &F,
        root: &Path,
        catalog: &CatalogRoot,
        manifest_node_lsn: u64,
        entries: &[hourwing_faultfs::DirEntry],
        segments: &[(u64, PathBuf)],
    ) -> Result<Option<Self>> {
        // Use the scratch writer's actual reserve. An unsupported backend
        // or an unrelated I/O error is not evidence of space pressure.
        let space = fs
            .page_writer(root)
            .and_then(|writer| writer.map_or(Ok(()), |w| w.preflight(1)));
        if !matches!(space, Err(e) if e.kind() == std::io::ErrorKind::StorageFull) {
            return Ok(None);
        }

        let mut files = BTreeSet::new();
        for entry in entries {
            let Some(name) = entry.path.file_name().and_then(|name| name.to_str()) else {
                continue;
            };
            if is_catalog_file_name(name) {
                files.insert(root.join(name));
            }
        }

        // Reconcile all branch, leaf and metadata references, including
        // exact pack counts. A live pack can be much older than the root.
        catalog.visit_live_files(fs, root, |path| {
            if !files.remove(path) {
                return Err(ContractError::CorruptFormat(
                    "live catalog pack missing from directory",
                ));
            }
            Ok(())
        })?;
        if files.is_empty()
            || files
                .iter()
                .any(|path| !matches!(fs.metadata(path), Ok(m) if !m.is_dir))
        {
            return Ok(None);
        }

        // Before the cut replay restores receipts and staged rows without
        // consulting the directory. After it, retain every ID involved in
        // conflict or known-reference checks. Never seed an allocator or
        // serve a read from this projection.
        // Bound the extra set independently of the history. Large tails
        // and torn rotations retain the original recovery/cleanup order.
        const MAX_KEYS: usize = 128 * 1024;
        let mut keys = BTreeSet::new();
        for (_, path) in segments {
            let SegmentScanOutcome::Valid {
                records,
                had_torn_tail: false,
                ..
            } = scan_wal_segment(fs, path)?
            else {
                return Ok(None);
            };
            for record in records {
                if record.node_lsn <= manifest_node_lsn {
                    continue;
                }
                let (definitions, sample_refs, exemplar_refs): (
                    &[SeriesDef],
                    &[TimedSample],
                    &[TimedExemplar],
                ) = match &record.payload {
                    WalRecordPayload::PrimaryWrite { series_defs, .. } => (series_defs, &[], &[]),
                    WalRecordPayload::SecondaryReplicate {
                        inline_series_defs,
                        samples,
                        exemplars,
                        ..
                    } => (inline_series_defs, samples, exemplars),
                    WalRecordPayload::Fence { .. }
                    | WalRecordPayload::AdvanceCommitted { .. }
                    | WalRecordPayload::MarkRetainedSource { .. }
                    | WalRecordPayload::PromoteLearnerToSecondary { .. }
                    | WalRecordPayload::PromoteToPrimary { .. }
                    | WalRecordPayload::AdvanceIncumbentEpoch { .. }
                    | WalRecordPayload::InstallPortableRetryLedger { .. } => continue,
                };
                for id in definitions
                    .iter()
                    .map(|d| d.series_id)
                    .chain(sample_refs.iter().map(|s| s.series_id))
                    .chain(exemplar_refs.iter().map(|e| e.series_id))
                {
                    keys.insert((record.header.tablet_id, id));
                    if keys.len() > MAX_KEYS {
                        return Ok(None);
                    }
                }
            }
        }
        Ok(Some(Self {
            files,
            replay_ids: keys,
        }))
    }

    fn reclaim<F: Fs>(self, fs: &F, root: &Path) -> Result<()> {
        for path in self.files {
            fs.unlink(&path).map_err(|e| {
                ContractError::StorageIo(format!("unlink orphan {}: {e}", path.display()))
            })?;
        }
        fs.sync_dir(root)
            .map_err(|e| ContractError::StorageIo(format!("sync_dir catalog cleanup: {e}")))
    }
}

/// Multi-tablet persistent storage engine backed by `hourwing-faultfs::Fs` (`HWTBWAL1`, `HWTBMAN1`,
/// `HWTBL0P1`, `HWPART01`).
pub struct PersistentTabletPool<F: Fs, C: Clock> {
    fs: Arc<F>,
    root: PathBuf,
    clock: Arc<C>,
    config: TabletPoolConfig,
    tablets: BTreeMap<TabletId, DiskTabletState>,
    fences: Arc<TabletFenceSnapshot>,
    wal: Arc<WalIo<F>>,
    next_reserved_node_lsn: u64,
    published_node_lsn: u64,
    published_active_segment_seq: u64,
    published_closed_segments: Vec<ClosedWalSegmentMeta>,
    reclaimed_closed_segments: BTreeSet<u64>,
    inflight_wal_flushes: usize,
    pending_wal_queue: VecDeque<PendingWalBatch>,
    // Seeds subsequent WAL stages only. Except for legacy mismatches, pending
    // rows belong solely to pending_wal_queue until ordered publication.
    pending_tablets: PendingTablets,
    // Reusable scratch vectors for multi-batch `publish_wal_up_to` to avoid per-wave heap churn.
    publish_ready_scratch: Vec<PendingWalBatch>,
    publish_retry_scratch: Vec<PrimaryRetryTuple>,
    // Recycled per-batch delta Vec buffers to avoid ~8 KiB malloc/free per 32-tablet write.
    deltas_vec_recycle: Vec<Vec<(TabletId, PendingTabletDelta)>>,
    wal_tracker: NodeWalCheckpointTracker,
    tier_classifier: ScopeTierClassifier,
    manifest_seq: u64,
    next_part_id: u64,
    total_wal_syncs: u64,
    poisoned: bool,
    poisoned_flag: Arc<AtomicBool>,
    online_maintenance: bool,
    catalog_v2_enabled: bool,
    catalog_root: Option<Arc<CatalogRoot>>,
    /// Decoded page indexes of live parts, shared by reads.
    part_pages: Arc<PartPagesCache>,
    /// Pool-wide read-part pin registry and bounded open-FD LRU cache.
    part_pins: Arc<PartPinRegistry<F>>,
    label_cache: Option<Arc<LabelCache>>,
    // Off-lock promotion builders report even if their seed is later discarded.
    identity_page_failures: Arc<AtomicU64>,
    identity_admission: identity::Admission,
    identity_seals: identity::SealStats,
    bounds_stats: SeriesTimeBoundsStats,
}

impl<F: Fs, C: Clock> PersistentTabletPool<F, C> {
    /// Returns the active pool configuration.
    #[inline]
    pub const fn config(&self) -> TabletPoolConfig {
        self.config
    }

    pub fn label_cache_stats(&self) -> Option<LabelCacheStats> {
        self.label_cache.as_ref().map(|cache| cache.stats())
    }

    /// Opens an existing store directory (recovering `HWTBMAN1` + replaying WAL + cleaning orphans)
    /// or initializes a fresh empty store directory on `fs`.
    pub fn open(
        fs: F,
        root: impl Into<PathBuf>,
        clock: Arc<C>,
        config: TabletPoolConfig,
    ) -> Result<Self> {
        Self::open_shared(Arc::new(fs), root, clock, config)
    }

    /// Opens or recovers a store directory using a shared `Arc<F>` handle.
    /// As with `open`, the low-level caller must exclude other users of the
    /// directory, including a running product node.
    pub fn open_shared(
        fs: Arc<F>,
        root: impl Into<PathBuf>,
        clock: Arc<C>,
        config: TabletPoolConfig,
    ) -> Result<Self> {
        Self::recover_shared(fs, root, clock, config, false)
    }

    /// Serving nodes may donate data to other replicas. They must reject
    /// ambiguous WAL provenance before replay or tail repair. Low-level
    /// readers can still inspect legacy records using `open`.
    pub fn open_product(
        fs: F,
        root: impl Into<PathBuf>,
        clock: Arc<C>,
        config: TabletPoolConfig,
    ) -> Result<Self> {
        Self::recover_shared(Arc::new(fs), root, clock, config, true)
    }

    fn recover_shared(
        fs: Arc<F>,
        root: impl Into<PathBuf>,
        clock: Arc<C>,
        config: TabletPoolConfig,
        serving: bool,
    ) -> Result<Self> {
        config.validate()?;
        let root_raw = root.into();
        let root = normalize(&root_raw).map_err(|e| {
            ContractError::StorageIo(format!("normalize root {}: {e}", root_raw.display()))
        })?;
        ensure_root_dir_durable(fs.as_ref(), &root)?;

        // The node owns the parent process lock. Also exclude another
        // open_product on this pool, including during a V1 -> V2 migration.
        // Low-level callers keep their existing external exclusion contract.
        let mut lock = if serving {
            Some(
                fs.lock_exclusive(&root.join("tablet-pool.lock"))
                    .map_err(|e| {
                        ContractError::StorageIo(format!(
                            "lock tablet pool {}: {e}",
                            root.display()
                        ))
                    })?,
            )
        } else {
            None
        };
        let mut try_reclaim = lock.is_some() && config.label_cache_bytes.is_some();
        loop {
            if let Some(pool) = Self::recover_once(
                fs.clone(),
                root.clone(),
                clock.clone(),
                config,
                &mut lock,
                try_reclaim,
            )? {
                return Ok(pool);
            }
            // A validation pass cannot serve reads or seed allocators. Drop
            // all its state before the ordinary, complete recovery.
            try_reclaim = false;
        }
    }

    fn recover_once(
        fs: Arc<F>,
        root: PathBuf,
        clock: Arc<C>,
        config: TabletPoolConfig,
        product_lock: &mut Option<hourwing_faultfs::LockGuard>,
        try_reclaim: bool,
    ) -> Result<Option<Self>> {
        let serving = product_lock.is_some();
        let reopen_now = clock.now_millis();
        let tier_classifier = ScopeTierClassifier::new(config.tier_config)?;
        let mut recovery = bounds::Recovery::new(fs.as_ref(), &root, &config);
        let opened =
            read_manifest_with_bounds(fs.as_ref(), &root, &mut |index| recovery.visit(index))?;
        let bounds_stats = recovery.finish();
        let (snapshot, catalog_root) = match opened {
            Some(opened) => (opened.snapshot, opened.catalog.map(Arc::new)),
            None => (NodeManifestSnapshot::empty(), None),
        };

        // Discover and validate one ordered chain before either pass can
        // allocate a segment body. Only the small torn-tip check reads a file
        // before the names are known to be contiguous.
        let dir_entries = fs
            .read_dir(&root)
            .map_err(|e| ContractError::StorageIo(format!("read_dir {}: {e}", root.display())))?;
        let mut wal_files: Vec<(u64, PathBuf)> = Vec::new();
        for de in &dir_entries {
            if let Some(name) = de.path.file_name().and_then(|n| n.to_str()) {
                if let Some(seg_seq) = parse_wal_segment_filename(name) {
                    if seg_seq == 0 {
                        return Err(ContractError::CorruptFormat("WAL segment_seq must be >= 1"));
                    }
                    wal_files.push((seg_seq, de.path.clone()));
                }
            }
        }
        wal_files.sort_unstable_by_key(|&(seq, _)| seq);

        let mut manifest_closed_map: BTreeMap<u64, ClosedWalSegmentMeta> = BTreeMap::new();
        for closed_meta in snapshot.closed_wal_segments {
            if closed_meta.span.segment_seq == 0
                || closed_meta.span.segment_seq >= snapshot.active_wal_segment_seq
            {
                return Err(ContractError::CorruptFormat(
                    "invalid closed WAL segment_seq in HWTBMAN1",
                ));
            }
            manifest_closed_map.insert(closed_meta.span.segment_seq, closed_meta);
        }

        let mut relevant_wals: Vec<(u64, PathBuf)> = wal_files
            .into_iter()
            .filter(|&(seq, _)| {
                seq >= snapshot.active_wal_segment_seq || manifest_closed_map.contains_key(&seq)
            })
            .collect();

        // Resolve the physical tip before classifying any segment as closed.
        // Only an unreferenced, header-sized tail can be a torn rotation.
        // Delay removing it until the rest of the chain has passed validation.
        let torn_tip = match relevant_wals.last() {
            Some((seq, path))
                if *seq > snapshot.active_wal_segment_seq || snapshot.manifest_seq == 0 =>
            {
                let len = fs
                    .metadata(path)
                    .map_err(|error| {
                        ContractError::StorageIo(format!("stat WAL {}: {error}", path.display()))
                    })?
                    .len;
                if len <= hourwing_tablet_contract::format::WAL_SEGMENT_HEADER_LEN as u64
                    && matches!(
                        scan_wal_segment(fs.as_ref(), path)?,
                        SegmentScanOutcome::TornSegmentHeader
                    )
                {
                    relevant_wals.pop()
                } else {
                    None
                }
            }
            _ => None,
        };

        // Validate the manifest and rotation chain using just the ordered names.
        let missing = |seq: u64| {
            relevant_wals
                .binary_search_by_key(&seq, |(id, _)| *id)
                .is_err()
        };
        if manifest_closed_map.keys().any(|&seq| missing(seq)) {
            return Err(ContractError::CorruptFormat(
                "closed WAL segment referenced by HWTBMAN1 is missing",
            ));
        }
        if snapshot.manifest_seq > 0 && missing(snapshot.active_wal_segment_seq) {
            return Err(ContractError::CorruptFormat(
                "active WAL segment referenced by HWTBMAN1 is missing",
            ));
        }
        let mut expected_chain_seq = snapshot.active_wal_segment_seq;
        for (seq, _) in relevant_wals
            .iter()
            .filter(|(seq, _)| *seq >= snapshot.active_wal_segment_seq)
        {
            if *seq != expected_chain_seq {
                return Err(ContractError::CorruptFormat(
                    "missing WAL segment in active rotation chain",
                ));
            }
            expected_chain_seq = expected_chain_seq
                .checked_add(1)
                .ok_or(ContractError::CorruptFormat("WAL segment_seq overflow"))?;
        }

        let orphan_check = match catalog_root.as_deref() {
            Some(catalog) if try_reclaim && torn_tip.is_none() => OrphanCheck::prepare(
                fs.as_ref(),
                &root,
                catalog,
                snapshot.manifest_node_lsn,
                &dir_entries,
                &relevant_wals,
            )?,
            _ => None,
        };
        drop(dir_entries);

        let mut tablets: BTreeMap<TabletId, DiskTabletState> = BTreeMap::new();
        let label_cache = config
            .label_cache_bytes
            .map(|bytes| Arc::new(LabelCache::new(bytes)));
        let mut wal_tracker = NodeWalCheckpointTracker::new();
        let mut manifest_bounds: BTreeMap<TabletId, (TabletSeq, TabletSeq)> = BTreeMap::new();
        let mut expected_wal_seq: BTreeMap<TabletId, u64> = BTreeMap::new();

        let tablet_count = snapshot.tablets.len().max(1);
        let identity_threshold = identity::threshold(&config, snapshot.tablets.len());
        let mut fs_supports_label_paging = label_cache.is_some();
        let mut origin_order: Vec<(u64, u64, u32, SeriesId)> = Vec::new();
        let mut identity_page_failures = 0;
        let recovery_limit = identity::RecoveryLimit::new(&config);
        let mut restored = 0usize;
        for entry in snapshot.tablets {
            let prior_failures = identity_page_failures;
            let tid = entry.fence.tablet_id;
            manifest_bounds.insert(
                tid,
                (entry.fence.checkpoint_cut_seq, entry.fence.durable_seq),
            );
            expected_wal_seq.insert(tid, entry.fence.checkpoint_cut_seq.0.saturating_add(1));
            let slot_range = entry.fence.slot_range;
            let mut directory = Arc::new(ReplicaSeriesDirectory::with_label_cache(
                tid,
                slot_range,
                label_cache.clone(),
            ));
            let mut rebuild = identity::Rebuild::new(
                fs.as_ref(),
                &root,
                identity_threshold,
                &mut identity_page_failures,
            )
            .with_limit(recovery_limit.after(restored));
            origin_order.clear();
            let mut had_origin_correction = false;
            let collect_for_label_index = orphan_check.is_none();
            if let Some(catalog) = &catalog_root {
                catalog.visit_tablet_defs(fs.as_ref(), &root, tid, |def| {
                    // Always decode and validate every leaf, even if the
                    // WAL never needs to look this particular ID up.
                    if orphan_check
                        .as_ref()
                        .is_some_and(|check| !check.replay_ids.contains(&(tid, def.series_id)))
                    {
                        return Ok(());
                    }
                    let origin = def.first_origin;
                    let sid = def.series_id;
                    let change = rebuild.apply_without_label_index(&mut directory, def)?;
                    if collect_for_label_index {
                        if change.inserted() {
                            origin_order.push((
                                origin.epoch,
                                origin.tablet_seq,
                                origin.ordinal,
                                sid,
                            ));
                        } else if change
                            == hourwing_tablet_contract::series::DefinitionChange::EarlierOrigin
                        {
                            had_origin_correction = true;
                        }
                    }
                    Ok(())
                })?;
            } else {
                for def in entry.series_defs {
                    let origin = def.first_origin;
                    let sid = def.series_id;
                    let change = rebuild.apply_without_label_index(&mut directory, def)?;
                    if collect_for_label_index {
                        if change.inserted() {
                            origin_order.push((
                                origin.epoch,
                                origin.tablet_seq,
                                origin.ordinal,
                                sid,
                            ));
                        } else if change
                            == hourwing_tablet_contract::series::DefinitionChange::EarlierOrigin
                        {
                            had_origin_correction = true;
                        }
                    }
                }
            }
            if let Some(bytes) = config.label_cache_bytes {
                let share = cold_reopen_label_share(bytes, tablet_count, origin_order.len());
                directory.tune_label_generation_for_tablet(share, tid);
            }
            if collect_for_label_index
                && !origin_order.is_empty()
                && !directory.label_index_demoted()
            {
                if had_origin_correction {
                    for entry in &mut origin_order {
                        if let Some(origin) = directory.series_first_origin(entry.3) {
                            entry.0 = origin.epoch;
                            entry.1 = origin.tablet_seq;
                            entry.2 = origin.ordinal;
                        }
                    }
                }
                origin_order.sort_unstable();
                let mut tablet_label_paging = fs_supports_label_paging;
                for &(_, _, _, sid) in &origin_order {
                    if directory.insert_existing_into_label_index(sid) && tablet_label_paging {
                        while let Some(plan) = directory.label_page_plan() {
                            match fs.page_writer(&root) {
                                Ok(Some(writer)) => {
                                    if plan.publish(writer).is_err() {
                                        tablet_label_paging = false;
                                        break;
                                    }
                                }
                                Ok(None) => {
                                    fs_supports_label_paging = false;
                                    tablet_label_paging = false;
                                    break;
                                }
                                Err(_) => {
                                    tablet_label_paging = false;
                                    break;
                                }
                            }
                        }
                    }
                }
            }

            let mut retry_ledger = RetryLedger::new(config.ledger_config)?;
            restore_retry_ledger(
                &mut retry_ledger,
                &entry.retry_ledger_entries,
                snapshot.saved_at_millis,
                reopen_now,
            )?;
            for proof in retry_ledger.local_replications() {
                let receipt = proof.receipt;
                if receipt.tablet_seq > entry.fence.durable_seq
                    || entry.fence.lineage.epoch_of(receipt.tablet_seq) != Some(receipt.epoch)
                {
                    return Err(ContractError::CorruptFormat(
                        "local replication receipt is outside the durable lineage",
                    ));
                }
            }

            let mut uncommitted_seq_bounds = UncommittedSeqBounds::new();
            let may_contain_uncommitted = |min: OriginSeq, max: OriginSeq| {
                entry.fence.durable_seq > entry.fence.committed_seq
                    && (min.epoch != max.epoch || max.tablet_seq > entry.fence.committed_seq.0)
            };

            // Validate every live L0 and L1+ part referenced by MANIFEST on disk.
            let mut l0_parts = BTreeMap::new();
            for l0_meta in entry.l0_parts {
                let p = root.join(l0_part_filename(l0_meta.part_id));
                let f = fs.open(&p, Open::READ).map_err(|e| {
                    ContractError::StorageIo(format!("verify L0 {}: {e}", p.display()))
                })?;
                let reader = L0PartReader::open(f)?;
                if reader.part_id() != l0_meta.part_id
                    || reader.tablet_id() != tid
                    || l0_meta.tablet_id != tid
                {
                    return Err(ContractError::CorruptFormat(
                        "L0 on-disk header mismatches HWTBMAN1",
                    ));
                }
                // V2 already rebuilt its indexes from the part. V1 has an
                // independent copy that must agree before any pruning.
                if catalog_root.is_none() {
                    reader.verify_v1_sections(&l0_meta.sections)?;
                }
                if l0_meta
                    .sections
                    .iter()
                    .any(|s| may_contain_uncommitted(s.min_origin, s.max_origin))
                {
                    for sec in &l0_meta.sections {
                        if may_contain_uncommitted(sec.min_origin, sec.max_origin) {
                            for s in reader.read_all_scope_samples(sec.scope_id)? {
                                let seq = TabletSeq(s.origin.tablet_seq);
                                if seq > entry.fence.committed_seq {
                                    let tr = TimeRange::inclusive(s.timestamp_ms, s.timestamp_ms)?;
                                    uncommitted_seq_bounds.insert_or_merge(seq, tr);
                                }
                            }
                            if sec.exemplar_count > 0 {
                                reader.visit_scope_exemplars(sec.scope_id, |ex| {
                                    let seq = TabletSeq(ex.origin.tablet_seq);
                                    if seq > entry.fence.committed_seq {
                                        let tr =
                                            TimeRange::inclusive(ex.timestamp_ms, ex.timestamp_ms)?;
                                        uncommitted_seq_bounds.insert_or_merge(seq, tr);
                                    }
                                    Ok(())
                                })?;
                            }
                        }
                    }
                }
                l0_parts.insert(l0_meta.part_id, l0_meta);
            }

            let mut l1_parts = BTreeMap::new();
            for l1_meta in entry.l1_parts {
                let p = root.join(l1_part_filename(l1_meta.part_id));
                let f = fs.open(&p, Open::READ).map_err(|e| {
                    ContractError::StorageIo(format!("verify L1 {}: {e}", p.display()))
                })?;
                let reader = L1PartReader::open(f)?;
                if reader.meta().part_id != l1_meta.part_id
                    || reader.meta().tablet_id != tid
                    || reader.meta().scope_id != l1_meta.scope_id
                {
                    return Err(ContractError::CorruptFormat(
                        "L1 on-disk header mismatches HWTBMAN1",
                    ));
                }
                if catalog_root.is_none() {
                    reader.verify_v1_meta(&l1_meta)?;
                }
                if may_contain_uncommitted(l1_meta.min_origin, l1_meta.max_origin) {
                    for s in reader.read_all_samples()? {
                        let seq = TabletSeq(s.origin.tablet_seq);
                        if seq > entry.fence.committed_seq {
                            let tr = TimeRange::inclusive(s.timestamp_ms, s.timestamp_ms)?;
                            uncommitted_seq_bounds.insert_or_merge(seq, tr);
                        }
                    }
                    if l1_meta.exemplar_count > 0 {
                        reader.visit_exemplars(|ex| {
                            let seq = TabletSeq(ex.origin.tablet_seq);
                            if seq > entry.fence.committed_seq {
                                let tr = TimeRange::inclusive(ex.timestamp_ms, ex.timestamp_ms)?;
                                uncommitted_seq_bounds.insert_or_merge(seq, tr);
                            }
                            Ok(())
                        })?;
                    }
                }
                l1_parts.insert(l1_meta.part_id, l1_meta);
            }

            wal_tracker.upsert_tablet_cut(tid, entry.fence.checkpoint_cut_seq)?;
            tablets.insert(
                tid,
                DiskTabletState {
                    rate_window: Default::default(),
                    scope_group: entry.scope_group,
                    fence: entry.fence,
                    coverage: Arc::new(entry.coverage),
                    allocator: None,
                    directory,
                    directory_reset_gen: next_directory_reset_gen(),
                    dirty_defs: Arc::new(BTreeMap::new()),
                    track_dirty_defs: catalog_root.is_some(),
                    retry_ledger: Arc::new(retry_ledger),
                    staging_samples: StagingRows::new(),
                    staging_exemplars: Arc::default(),
                    sealed_staging_count: 0,
                    uncommitted_seq_bounds,
                    l0_parts: Arc::new(l0_parts),
                    l1_parts: Arc::new(l1_parts),
                    staging_has_mismatched_seq: false,
                    replay_frames: None,
                },
            );
            if let Some(state) = tablets.get_mut(&tid) {
                state.page_recovered(
                    fs.as_ref(),
                    &root,
                    identity_threshold,
                    &mut identity_page_failures,
                );
                restored = restored.saturating_add(state.directory.unpaged_work_bytes());
                if identity_page_failures > prior_failures {
                    recovery_limit.check(identity_page_failures, || restored)?;
                }
            }
        }

        drop(origin_order);
        let mut closed_segments: Vec<ClosedWalSegmentMeta> = Vec::new();
        let mut active_segment_seq = snapshot.active_wal_segment_seq;
        let mut active_tablet_max_seq: BTreeMap<TabletId, TabletSeq> = BTreeMap::new();
        let mut active_max_node_lsn: u64 = 0;
        let mut max_seen_lsn = snapshot.manifest_node_lsn;
        let mut prev_chain_end_lsn: Option<u64> = None;
        let mut checked_pre_manifest_bounds = false;
        let mut pending_wal_sync = Vec::new();

        let valid_wal_count = relevant_wals.len();
        let mut wal_rebuild = identity::Rebuild::new(
            fs.as_ref(),
            &root,
            identity_threshold,
            &mut identity_page_failures,
        );
        // Replay a single segment at a time. The decoded labels and samples
        // from this file drop before the next WAL body is read.
        for (idx, (seg_seq, seg_path)) in relevant_wals.into_iter().enumerate() {
            let is_last = idx + 1 == valid_wal_count;
            let SegmentScanOutcome::Valid {
                seg_header,
                records,
                valid_byte_len,
                had_torn_tail,
            } = scan_wal_segment(fs.as_ref(), &seg_path)?
            else {
                return Err(ContractError::CorruptFormat(if is_last {
                    "active WAL segment referenced by HWTBMAN1 has corrupt header"
                } else {
                    "non-tail WAL segment has corrupt or truncated header"
                }));
            };
            if seg_header.segment_seq != seg_seq {
                return Err(ContractError::CorruptFormat(
                    "WAL segment_seq mismatches filename",
                ));
            }
            if serving {
                for record in &records {
                    record.verify_frame_sequence()?;
                }
            }
            if !is_last && had_torn_tail {
                return Err(ContractError::CorruptFormat(
                    "corrupt or truncated frame in closed non-tail WAL segment",
                ));
            }
            if !is_last && records.is_empty() {
                return Err(ContractError::CorruptFormat(
                    "closed non-tail WAL segment is unexpectedly empty",
                ));
            }

            let seg_end_lsn = records
                .last()
                .map_or(seg_header.first_node_lsn.saturating_sub(1), |r| r.node_lsn);

            if seg_seq < snapshot.active_wal_segment_seq {
                let meta =
                    manifest_closed_map
                        .get(&seg_seq)
                        .ok_or(ContractError::CorruptFormat(
                            "unexpected unreferenced closed WAL segment",
                        ))?;
                if seg_end_lsn != meta.max_node_lsn {
                    return Err(ContractError::CorruptFormat(
                        "closed WAL segment max_node_lsn mismatches HWTBMAN1",
                    ));
                }
            } else if seg_seq == snapshot.active_wal_segment_seq {
                if snapshot.manifest_seq == 0 {
                    if seg_header.first_node_lsn != 1 {
                        return Err(ContractError::CorruptFormat(
                            "initial WAL segment first_node_lsn must be 1",
                        ));
                    }
                } else if seg_header.first_node_lsn == 0
                    || seg_header.first_node_lsn > snapshot.manifest_node_lsn.saturating_add(1)
                {
                    return Err(ContractError::CorruptFormat(
                        "active WAL segment first_node_lsn exceeds manifest_node_lsn + 1",
                    ));
                }
                prev_chain_end_lsn = Some(seg_end_lsn);
            } else {
                let prev_end = prev_chain_end_lsn.ok_or(ContractError::CorruptFormat(
                    "missing predecessor in WAL rotation chain",
                ))?;
                if seg_header.first_node_lsn != prev_end.saturating_add(1) {
                    return Err(ContractError::CorruptFormat(
                        "node_lsn gap across rotated WAL segments",
                    ));
                }
                prev_chain_end_lsn = Some(seg_end_lsn);
            }

            if is_last && seg_end_lsn < snapshot.manifest_node_lsn {
                return Err(ContractError::CorruptFormat(
                    "WAL corrupted or truncated at or below manifest_node_lsn",
                ));
            }

            // Rotation alone does not prove durability after a process restart. Include
            // every segment crossing the manifest cut, even a now-closed one. Always
            // stabilize the tip: a new header or a prior truncation can be cache-only.
            if is_last || seg_end_lsn > snapshot.manifest_node_lsn {
                pending_wal_sync.push((seg_path, had_torn_tail.then_some(valid_byte_len)));
            }

            let mut seg_max_by_tablet: BTreeMap<TabletId, TabletSeq> = BTreeMap::new();
            if let Some(manifest_meta) = manifest_closed_map.get(&seg_seq) {
                seg_max_by_tablet = manifest_meta.span.per_tablet_max_seq.clone();
            }

            for rec in &records {
                max_seen_lsn = max_seen_lsn.max(rec.node_lsn);
                if rec.node_lsn > snapshot.manifest_node_lsn && !checked_pre_manifest_bounds {
                    for (&tid, &(manifest_cut, manifest_durable)) in &manifest_bounds {
                        if manifest_durable > manifest_cut
                            && expected_wal_seq.get(&tid).copied().unwrap_or(0)
                                <= manifest_durable.0
                        {
                            return Err(ContractError::CorruptFormat(
                                "WAL missing uncheckpointed durable_seq promised by HWTBMAN1",
                            ));
                        }
                    }
                    checked_pre_manifest_bounds = true;
                }

                let tid = rec.header.tablet_id;
                let seq = rec.header.tablet_seq;
                if seq.0 > 0 {
                    let e = seg_max_by_tablet
                        .entry(rec.header.tablet_seq_key())
                        .or_insert(TabletSeq::ZERO);
                    if seq > *e {
                        *e = seq;
                    }

                    if let Some(&(manifest_cut, manifest_durable)) = manifest_bounds.get(&tid) {
                        if rec.node_lsn <= snapshot.manifest_node_lsn {
                            if seq > manifest_cut && seq <= manifest_durable {
                                let expected_ep = tablets
                                    .get(&tid)
                                    .and_then(|st| st.fence.lineage.epoch_of(seq));
                                let origin_ep = match &rec.payload {
                                    WalRecordPayload::PrimaryWrite {
                                        samples, exemplars, ..
                                    }
                                    | WalRecordPayload::SecondaryReplicate {
                                        samples,
                                        exemplars,
                                        ..
                                    } => samples
                                        .first()
                                        .map(|s| Epoch(s.origin.epoch))
                                        .or_else(|| {
                                            exemplars.first().map(|e| Epoch(e.origin.epoch))
                                        })
                                        .unwrap_or(rec.header.epoch),
                                    _ => rec.header.epoch,
                                };
                                if expected_ep.is_none_or(|ep| ep == origin_ep) {
                                    let exp = expected_wal_seq.get_mut(&tid).ok_or(
                                        ContractError::CorruptFormat("missing expected_wal_seq"),
                                    )?;
                                    if seq.0 != *exp {
                                        return Err(ContractError::CorruptFormat(
                                            "WAL tablet_seq gap after checkpoint_cut_seq",
                                        ));
                                    }
                                    *exp = seq.0.checked_add(1).ok_or(
                                        ContractError::CorruptFormat("WAL tablet_seq overflow"),
                                    )?;
                                }
                            }
                        } else {
                            let exp = expected_wal_seq
                                .get_mut(&tid)
                                .ok_or(ContractError::CorruptFormat("missing expected_wal_seq"))?;
                            if seq.0 != *exp {
                                return Err(ContractError::CorruptFormat(
                                    "WAL tablet_seq gap or regression after HWTBMAN1",
                                ));
                            }
                            *exp = seq
                                .0
                                .checked_add(1)
                                .ok_or(ContractError::CorruptFormat("WAL tablet_seq overflow"))?;
                        }
                    }
                }

                let prior_failures = wal_rebuild.failure_count();
                Self::replay_wal_record(
                    &mut tablets,
                    rec,
                    snapshot.manifest_node_lsn,
                    reopen_now,
                    &mut wal_rebuild,
                )?;
                wal_rebuild.finish_wal_record(&mut tablets);
                if wal_rebuild.failure_count() > prior_failures {
                    // WAL frames interleave tablets. Only a failed cut needs
                    // to inspect all live tails, and no allocator exists yet.
                    recovery_limit.check(wal_rebuild.failure_count(), || {
                        tablets
                            .values()
                            .map(|state| state.directory.unpaged_work_bytes())
                            .sum()
                    })?;
                }
            }

            if is_last {
                active_segment_seq = seg_seq;
                active_tablet_max_seq = seg_max_by_tablet;
                active_max_node_lsn = records.last().map_or(0, |r| r.node_lsn);
            } else {
                closed_segments.push(ClosedWalSegmentMeta {
                    span: WalSegmentSpan {
                        segment_seq: seg_seq,
                        per_tablet_max_seq: seg_max_by_tablet,
                    },
                    max_node_lsn: seg_end_lsn,
                });
            }
        }

        if !checked_pre_manifest_bounds {
            for (&tid, &(manifest_cut, manifest_durable)) in &manifest_bounds {
                if manifest_durable > manifest_cut
                    && expected_wal_seq.get(&tid).copied().unwrap_or(0) <= manifest_durable.0
                {
                    return Err(ContractError::CorruptFormat(
                        "WAL missing uncheckpointed durable_seq promised by HWTBMAN1",
                    ));
                }
            }
        }

        // Finish validation before truncation. Replayed receipts can ACK retries without
        // another write, so recovery must fail before publishing them if a barrier fails.
        if orphan_check.is_some()
            && (torn_tip.is_some() || pending_wal_sync.iter().any(|(_, cut)| cut.is_some()))
        {
            // Never perform a tail repair using a projected directory.
            return Ok(None);
        }
        stabilize_recovered_wal(fs.as_ref(), &root, &pending_wal_sync)?;
        if let Some(check) = orphan_check {
            // WAL is self-contained relative to the stabilized catalog.
            // Only canonical, unreachable packs may go before a full rebuild.
            check.reclaim(fs.as_ref(), &root)?;
            return Ok(None);
        }
        if let Some((_, path)) = torn_tip {
            fs.unlink(&path).map_err(|error| {
                ContractError::StorageIo(format!(
                    "unlink torn tail WAL {}: {error}",
                    path.display()
                ))
            })?;
            fs.sync_dir(&root).map_err(|error| {
                ContractError::StorageIo(format!("sync_dir after unlinking torn tail WAL: {error}"))
            })?;
        }

        // Seed PrimarySeriesAllocator for all recovered Primary tablets.
        restored = tablets
            .values()
            .map(|state| state.directory.unpaged_work_bytes())
            .sum();
        for (&tid, state) in &mut tablets {
            let prior_failures = identity_page_failures;
            let previous = state.directory.unpaged_work_bytes();
            wal_tracker.upsert_tablet_cut(tid, state.fence.checkpoint_cut_seq)?;
            if state.fence.role == TabletRole::Primary {
                let mut alloc = Arc::new(PrimarySeriesAllocator::from_max_local_ids(
                    tid,
                    state.fence.slot_range,
                    &state.fence.max_local_by_slot,
                )?);
                identity::Rebuild::new(
                    fs.as_ref(),
                    &root,
                    identity_threshold,
                    &mut identity_page_failures,
                )
                .with_limit(recovery_limit.after(restored))
                .seed(&mut state.directory, &mut alloc, None)?;
                state.allocator = Some(alloc);
            } else {
                state.allocator = None;
            }
            state.page_recovered(
                fs.as_ref(),
                &root,
                identity_threshold,
                &mut identity_page_failures,
            );
            if fs_supports_label_paging {
                while let Some(plan) = state.directory.label_page_plan() {
                    match fs.page_writer(&root) {
                        Ok(Some(writer)) => {
                            if plan.publish(writer).is_err() {
                                break;
                            }
                        }
                        Ok(None) => {
                            fs_supports_label_paging = false;
                            break;
                        }
                        Err(_) => break,
                    }
                }
            }
            restored = restored
                .saturating_sub(previous)
                .saturating_add(state.directory.unpaged_work_bytes())
                .saturating_add(
                    state
                        .allocator
                        .as_ref()
                        .map_or(0, |primary| primary.unpaged_work_bytes()),
                );
            if identity_page_failures > prior_failures {
                recovery_limit.check(identity_page_failures, || restored)?;
            }
        }

        // Stage 3 (`S2-STORE-1`): NEVER reclaim any segment with `max_node_lsn > snapshot.manifest_node_lsn`
        // or any segment still referenced by the on-disk `HWTBMAN1` BEFORE a new `MANIFEST` is atomically
        // published on disk!
        closed_segments.retain(|seg| {
            seg.span.segment_seq != active_segment_seq
                && (seg.span.segment_seq >= snapshot.active_wal_segment_seq
                    || manifest_closed_map.contains_key(&seg.span.segment_seq)
                    || seg.max_node_lsn > snapshot.manifest_node_lsn
                    || !wal_tracker.can_reclaim_closed_segment(&seg.span))
        });

        let next_node_lsn = max_seen_lsn.saturating_add(1).max(1);
        let wal = SharedWalWriter::open_recovered(
            fs.as_ref(),
            root.clone(),
            config.max_wal_segment_bytes,
            active_segment_seq,
            next_node_lsn,
            active_tablet_max_seq,
            active_max_node_lsn,
            closed_segments,
        )?;

        // Reclaim any orphan `.tmp`, unreferenced `.part`, or already-superseded `wal-*.log` files.
        Self::cleanup_orphan_files(fs.as_ref(), &root, &tablets, &wal, catalog_root.as_deref())?;

        let next_reserved_node_lsn = wal.next_node_lsn();
        let published_node_lsn = wal.last_durable_node_lsn();
        let published_active_segment_seq = wal.active_segment_seq();
        let published_closed_segments = wal.closed_segments().to_vec();

        let fences = Arc::new(TabletFenceSnapshot::from_tablets(&tablets));
        let part_pins = Arc::new(PartPinRegistry::new(
            Arc::clone(&fs),
            root.clone(),
            DEFAULT_MAX_OPEN_PART_FDS,
        ));
        let mut pool = Self {
            fs,
            root,
            clock,
            config,
            tablets,
            fences,
            // Only the completed recovery takes ownership. The caller keeps
            // the same lock across validation, reclamation and full replay.
            wal: Arc::new(WalIo::with_product_lock(wal, product_lock.take())),
            next_reserved_node_lsn,
            published_node_lsn,
            published_active_segment_seq,
            published_closed_segments,
            reclaimed_closed_segments: BTreeSet::new(),
            inflight_wal_flushes: 0,
            pending_wal_queue: VecDeque::new(),
            pending_tablets: PendingTablets::default(),
            publish_ready_scratch: Vec::new(),
            publish_retry_scratch: Vec::new(),
            deltas_vec_recycle: Vec::new(),
            wal_tracker,
            tier_classifier,
            manifest_seq: snapshot.manifest_seq,
            next_part_id: snapshot.next_part_id.max(1),
            total_wal_syncs: 0,
            poisoned: false,
            poisoned_flag: Arc::new(AtomicBool::new(false)),
            online_maintenance: false,
            catalog_v2_enabled: catalog_root.is_some(),
            catalog_root,
            part_pages: Arc::new(PartPagesCache::new(config.page_cache_bytes)),
            part_pins,
            label_cache,
            identity_page_failures: Arc::new(AtomicU64::new(identity_page_failures)),
            identity_admission: identity::Admission::default(),
            identity_seals: identity::SealStats::default(),
            bounds_stats,
        };
        // STATUS may be the first request after restart. A default-clear
        // reply would lift the primary's pause before any WAL is staged.
        pool.update_identity_pressure(false);
        Ok(Some(pool))
    }

    // A checkpoint from before the local receipt suffix only carries the
    // client ledger. Recover evidence solely from a retained local WAL of
    // this enrollment. Rejoining, importing a new lineage, or losing the
    // WAL cannot turn a portable client key into a disk acknowledgement.
    fn restore_retained_replica_proof(
        state: &mut DiskTabletState,
        rec: &DecodedWalRecord,
    ) -> Result<()> {
        let WalRecordPayload::SecondaryReplicate {
            recorded_at,
            sub_batch_id,
            payload_sha256,
            piggybacked_committed_seq,
            samples,
            exemplars,
            ..
        } = &rec.payload
        else {
            return Ok(());
        };
        let seq = rec.header.tablet_seq;
        let fence = &state.fence;
        if fence.role != TabletRole::Secondary
            || rec.header.epoch != fence.installed_epoch
            || rec.header.epoch != fence.fenced_epoch
            || *piggybacked_committed_seq != seq
            || seq > fence.committed_seq
            || seq > fence.durable_seq
            || seq.0
                <= fence
                    .durable_seq
                    .0
                    .saturating_sub(REPLICA_REPLAY_WINDOW as u64)
            || state
                .retry_ledger
                .local_replications()
                .last()
                .is_some_and(|proof| proof.receipt.tablet_seq >= seq)
        {
            return Ok(());
        }
        let Some(epoch) = fence.lineage.epoch_of(seq) else {
            return Ok(());
        };
        if !epoch.is_nonzero()
            || epoch > rec.header.epoch
            || (samples.is_empty() && exemplars.is_empty())
            || samples
                .iter()
                .any(|s| s.origin.epoch != epoch.0 || s.origin.tablet_seq != seq.0)
            || exemplars
                .iter()
                .any(|e| e.origin.epoch != epoch.0 || e.origin.tablet_seq != seq.0)
        {
            return Ok(());
        }
        Arc::make_mut(&mut state.retry_ledger).remember_replication(RetryLedgerEntry {
            key: RetryLedgerKey::new(rec.header.scope_id, *sub_batch_id),
            payload_sha256: *payload_sha256,
            receipt: SubBatchReceipt {
                epoch,
                tablet_seq: seq,
            },
            recorded_at: *recorded_at,
        })
    }

    fn replay_wal_record(
        tablets: &mut BTreeMap<TabletId, DiskTabletState>,
        rec: &DecodedWalRecord,
        manifest_node_lsn: u64,
        reopen_now: MonoMillis,
        rebuild: &mut identity::Rebuild<'_, F>,
    ) -> Result<()> {
        let tid = rec.header.tablet_id;
        let Some(state) = tablets.get_mut(&tid) else {
            return Ok(());
        };

        if rec.node_lsn <= manifest_node_lsn {
            Self::restore_retained_replica_proof(state, rec)?;
            // Manifest already includes all other metadata. Restore only uncheckpointed samples.
            match &rec.payload {
                WalRecordPayload::PrimaryWrite {
                    samples, exemplars, ..
                }
                | WalRecordPayload::SecondaryReplicate {
                    samples, exemplars, ..
                } => {
                    let seq = rec.header.tablet_seq;
                    if seq > state.fence.checkpoint_cut_seq && seq <= state.fence.durable_seq {
                        let expected_ep = state.fence.lineage.epoch_of(seq);
                        let origin_ep = samples
                            .first()
                            .map(|s| Epoch(s.origin.epoch))
                            .or_else(|| exemplars.first().map(|e| Epoch(e.origin.epoch)))
                            .unwrap_or(rec.header.epoch);
                        if expected_ep.is_none_or(|ep| ep == origin_ep) {
                            state.append_staging_samples(rec.header.scope_id, seq, samples)?;
                            state.append_staging_exemplars(rec.header.scope_id, seq, exemplars)?;
                        }
                    }
                }
                _ => {}
            }
            return Ok(());
        }

        // `rec.node_lsn > manifest_node_lsn`: replay full state transition!
        match &rec.payload {
            WalRecordPayload::PrimaryWrite {
                recorded_at,
                sub_batch_id,
                payload_sha256,
                series_defs,
                samples,
                exemplars,
            } => {
                let seq = rec.header.tablet_seq;
                if seq <= state.fence.durable_seq {
                    return Ok(());
                }
                let mut slot_updates = Vec::new();
                for def in series_defs {
                    rebuild.apply_wal(state, def, rec.node_lsn)?;
                    slot_updates.push((def.series_id.slot(), def.series_id.local()));
                }
                state
                    .fence
                    .record_durable_write(rec.header.epoch, seq, &slot_updates)?;
                let receipt = SubBatchReceipt {
                    epoch: rec.header.epoch,
                    tablet_seq: seq,
                };
                let eff_recorded = if reopen_now.0 >= recorded_at.0 {
                    *recorded_at
                } else {
                    reopen_now
                };
                Arc::make_mut(&mut state.retry_ledger).install_wal_write(
                    RetryLedgerEntry {
                        key: RetryLedgerKey::new(rec.header.scope_id, *sub_batch_id),
                        payload_sha256: *payload_sha256,
                        receipt,
                        recorded_at: eff_recorded,
                    },
                    reopen_now,
                )?;
                state.append_staging_samples(rec.header.scope_id, seq, samples)?;
                state.append_staging_exemplars(rec.header.scope_id, seq, exemplars)?;
            }
            WalRecordPayload::SecondaryReplicate {
                recorded_at,
                sub_batch_id,
                payload_sha256,
                piggybacked_committed_seq,
                inline_series_defs,
                samples,
                exemplars,
            } => {
                let seq = rec.header.tablet_seq;
                if seq > state.fence.durable_seq {
                    let mut slot_updates = Vec::new();
                    for def in inline_series_defs {
                        rebuild.apply_wal(state, def, rec.node_lsn)?;
                        slot_updates.push((def.series_id.slot(), def.series_id.local()));
                    }
                    // A replica frame can omit definitions already covered by the durable prefix.
                    // Verify that the selected manifest and preceding WAL actually supplied them.
                    for sample in samples {
                        state
                            .directory
                            .verify_known_series(rec.header.scope_id, sample.series_id)?;
                    }
                    for ex in exemplars {
                        state
                            .directory
                            .verify_known_series(rec.header.scope_id, ex.series_id)?;
                    }
                    let origin_epoch = match samples
                        .first()
                        .map(|s| Epoch(s.origin.epoch))
                        .or_else(|| exemplars.first().map(|e| Epoch(e.origin.epoch)))
                    {
                        Some(ep) => ep,
                        None => {
                            // An empty legacy frame has only an upper bound
                            // (sender epoch). Require a matching lower bound.
                            let earliest = state
                                .fence
                                .lineage
                                .spans()
                                .last()
                                .map_or(Epoch(1), |span| span.epoch);
                            if earliest != rec.header.epoch {
                                return Err(ContractError::CorruptFormat(
                                    "ambiguous origin epoch for empty replication WAL record",
                                ));
                            }
                            earliest
                        }
                    };
                    state.fence.record_durable_write_with_origin_epoch(
                        rec.header.epoch,
                        origin_epoch,
                        seq,
                        &slot_updates,
                    )?;
                    let eff_recorded = if reopen_now.0 >= recorded_at.0 {
                        *recorded_at
                    } else {
                        reopen_now
                    };
                    let entry = RetryLedgerEntry {
                        key: RetryLedgerKey::new(rec.header.scope_id, *sub_batch_id),
                        payload_sha256: *payload_sha256,
                        receipt: SubBatchReceipt {
                            epoch: origin_epoch,
                            tablet_seq: seq,
                        },
                        recorded_at: eff_recorded,
                    };
                    Arc::make_mut(&mut state.retry_ledger)
                        .install_replication(entry, reopen_now)?;
                    state.append_staging_samples(rec.header.scope_id, seq, samples)?;
                    state.append_staging_exemplars(rec.header.scope_id, seq, exemplars)?;
                }
                let prev_committed = state.fence.committed_seq;
                let vis = state
                    .fence
                    .advance_committed_seq(*piggybacked_committed_seq);
                state.sync_committed_coverage(prev_committed, vis)?;
            }
            WalRecordPayload::Fence { min_epoch } => {
                state.fence.fence_tablet(*min_epoch)?;
            }
            WalRecordPayload::AdvanceCommitted { committed_seq } => {
                let prev = state.fence.committed_seq;
                let next = state.fence.advance_committed_seq(*committed_seq);
                state.sync_committed_coverage(prev, next)?;
            }
            WalRecordPayload::MarkRetainedSource {
                min_epoch,
                donor_clamp,
            } => {
                let prev = state.fence.committed_seq;
                // Legacy automatic Retain also wrote None for an empty prefix.
                // Without a recorded commit, never expose that tail on replay.
                if donor_clamp.is_none()
                    && prev == TabletSeq::ZERO
                    && state.fence.durable_seq > prev
                {
                    state.fence.fence_tablet(*min_epoch)?;
                    if state.fence.role != TabletRole::FencedIsolate {
                        // A same-epoch marker still revokes the writable role.
                        state.fence.mark_retained_source(*min_epoch, None)?;
                    }
                    return Ok(());
                }
                state.fence.mark_retained_source(*min_epoch, *donor_clamp)?;
                let target_seq = donor_clamp.map_or(state.fence.durable_seq, |c| c.committed_seq);
                if target_seq > prev {
                    let vis = state.fence.advance_committed_seq(target_seq);
                    state.sync_committed_coverage(prev, vis)?;
                }
            }
            WalRecordPayload::PromoteLearnerToSecondary { epoch } => {
                state.fence.promote_learner_to_secondary(*epoch)?;
                Arc::make_mut(&mut state.coverage).advance_epoch(*epoch)?;
            }
            WalRecordPayload::PromoteToPrimary { new_epoch } => {
                let prev = state.fence.committed_seq;
                let _ = state.fence.promote_to_primary(*new_epoch)?;
                Arc::make_mut(&mut state.coverage).advance_epoch(*new_epoch)?;
                state.sync_committed_coverage(prev, state.fence.committed_seq)?;
            }
            WalRecordPayload::AdvanceIncumbentEpoch { new_epoch } => {
                state.fence.advance_incumbent_epoch(*new_epoch)?;
                Arc::make_mut(&mut state.coverage).advance_epoch(*new_epoch)?;
            }
            WalRecordPayload::InstallPortableRetryLedger { entries, .. } => {
                Arc::make_mut(&mut state.retry_ledger)
                    .install_portable_entries(entries, reopen_now)?;
            }
        }
        Ok(())
    }

    fn cleanup_orphan_files(
        fs: &F,
        root: &Path,
        tablets: &BTreeMap<TabletId, DiskTabletState>,
        wal: &SharedWalWriter<F>,
        catalog: Option<&CatalogRoot>,
    ) -> Result<()> {
        let mut live_names: BTreeSet<String> = BTreeSet::new();
        live_names.insert(crate::manifest::MANIFEST_FILENAME.to_string());
        live_names.insert(wal_segment_filename(wal.active_segment_seq()));
        for seg in wal.closed_segments() {
            live_names.insert(wal_segment_filename(seg.span.segment_seq));
        }
        for t in tablets.values() {
            for &id in t.l0_parts.keys() {
                live_names.insert(l0_part_filename(id));
            }
            for &id in t.l1_parts.keys() {
                live_names.insert(l1_part_filename(id));
            }
        }

        if let Some(catalog) = catalog {
            catalog.visit_live_files(fs, root, |path| {
                let name = path
                    .file_name()
                    .and_then(|name| name.to_str())
                    .ok_or(ContractError::CorruptFormat("invalid catalog file name"))?;
                live_names.insert(name.to_owned());
                Ok(())
            })?;
        }
        let entries = fs
            .read_dir(root)
            .map_err(|e| ContractError::StorageIo(format!("read_dir cleanup: {e}")))?;
        let mut removed_any = false;
        for entry in entries {
            let Some(name) = entry.path.file_name().and_then(|n| n.to_str()) else {
                continue;
            };
            let is_managed = name.ends_with(".tmp")
                || is_catalog_file_name(name)
                || (name.starts_with("l0-") && name.ends_with(".part"))
                || (name.starts_with("l1-") && name.ends_with(".part"))
                || (name.starts_with("wal-") && name.ends_with(".log"));
            if is_managed && !live_names.contains(name) {
                fs.unlink(&entry.path).map_err(|e| {
                    ContractError::StorageIo(format!("unlink orphan {}: {e}", entry.path.display()))
                })?;
                removed_any = true;
            }
        }
        if removed_any {
            fs.sync_dir(root)
                .map_err(|e| ContractError::StorageIo(format!("sync_dir orphan cleanup: {e}")))?;
        }
        Ok(())
    }

    #[inline]
    fn check_not_poisoned(&self) -> Result<()> {
        if self.is_poisoned() {
            Err(ContractError::StorageIo(
                "storage session is fail-stop poisoned after prior I/O or sync failure".to_string(),
            ))
        } else {
            Ok(())
        }
    }

    /// Whether an exclusive role or catalog change would be refused right now. Callers that
    /// must not fail under write load release the pool lock and retry shortly.
    pub fn exclusive_busy(&self) -> bool {
        self.online_maintenance || !self.pending_wal_queue.is_empty()
    }

    /// Whether an online maintenance step is between its capture and its install.
    pub fn maintenance_running(&self) -> bool {
        self.online_maintenance
    }

    /// Returns `(tablet_id, epoch, committed_seq)` for every tablet currently serving as a local
    /// `Primary` in this pool. Used by Phase 2a of online consistent backup cuts to align RF=2
    /// secondaries up to their primaries' committed watermarks before checkpointing.
    pub fn primary_commit_watermarks(&self) -> Vec<(u64, u64, u64)> {
        self.tablets
            .iter()
            .filter_map(|(&tid, state)| {
                (state.fence.role == TabletRole::Primary
                    && state.fence.installed_epoch == state.fence.fenced_epoch)
                    .then_some((
                        tid.0,
                        state.fence.installed_epoch.0,
                        state.fence.committed_seq.0,
                    ))
            })
            .collect()
    }

    /// Warm-up checkpoint executed during Phase 1 (`Prepare`) of an online backup cut so staging
    /// rows are mostly flushed before primary writes are briefly frozen in Phase 2.
    pub fn checkpoint_for_backup_prepare(&mut self) -> Result<()> {
        let _ = self.sim_step_checkpoint_l0()?;
        Ok(())
    }

    /// Enumerates every published on-disk file currently referenced by this pool's durable
    /// `MANIFEST` and WAL state, including an empty active WAL segment, closed WAL segments,
    /// `l0-*.part`, `l1-*.part`, and live V2 `catalog-*.hwc` pack files.
    pub fn published_snapshot_files(&self) -> Result<Vec<PublishedSnapshotFile>> {
        let mut by_name: BTreeMap<String, &'static str> = BTreeMap::new();
        by_name.insert(crate::manifest::MANIFEST_FILENAME.to_string(), "manifest");
        by_name.insert(
            wal_segment_filename(self.published_active_segment_seq),
            "wal",
        );
        for seg in &self.published_closed_segments {
            by_name.insert(wal_segment_filename(seg.span.segment_seq), "wal");
        }
        for t in self.tablets.values() {
            for &id in t.l0_parts.keys() {
                by_name.insert(l0_part_filename(id), "l0_part");
            }
            for &id in t.l1_parts.keys() {
                by_name.insert(l1_part_filename(id), "l1_part");
            }
        }
        if let Some(catalog) = self.catalog_root.as_deref() {
            catalog.visit_live_files(self.fs.as_ref(), &self.root, |path| {
                let name = path
                    .file_name()
                    .and_then(|n| n.to_str())
                    .ok_or(ContractError::CorruptFormat("invalid catalog file name"))?;
                by_name.insert(name.to_owned(), "catalog_pack");
                Ok(())
            })?;
        }
        let mut out = Vec::with_capacity(by_name.len());
        for (name, kind) in by_name {
            let meta = self.fs.metadata(&self.root.join(&name)).map_err(|e| {
                ContractError::StorageIo(format!("stat published snapshot file {name}: {e}"))
            })?;
            if meta.is_dir {
                return Err(ContractError::CorruptFormat(
                    "published snapshot reference is a directory",
                ));
            }
            out.push(PublishedSnapshotFile {
                relative_path: name,
                bytes: meta.len,
                kind,
            });
        }
        Ok(out)
    }

    /// Captures a self-contained, consistent on-disk snapshot of this tablet pool into `dest_dir`
    /// (`Stage 2 S5-3`).
    ///
    /// Validates and filters `secondary_commit_hints` BEFORE advancing any secondary watermark.
    pub fn capture_online_snapshot(
        &mut self,
        dest_dir: &Path,
        secondary_commit_hints: &[(TabletId, Epoch, TabletSeq)],
    ) -> Result<OnlineSnapshotSummary> {
        self.capture_online_snapshot_inner(dest_dir, secondary_commit_hints, false)
    }

    /// Strict V2 online snapshot capture: every hint in `local_secondary_hints` must target a
    /// local `Secondary` tablet with matching `installed_epoch == fenced_epoch == epoch`,
    /// `durable_seq >= target_seq >= committed_seq`, and zero duplicates; after checkpointing,
    /// verifies every active local `Primary`/`Secondary` tablet has `installed_epoch == fenced_epoch`,
    /// `durable_seq == committed_seq`, and `checkpoint_cut_seq <= committed_seq`.
    pub fn capture_online_snapshot_strict(
        &mut self,
        dest_dir: &Path,
        local_secondary_hints: &[(TabletId, Epoch, TabletSeq)],
    ) -> Result<OnlineSnapshotSummary> {
        self.capture_online_snapshot_inner(dest_dir, local_secondary_hints, true)
    }

    fn capture_online_snapshot_inner(
        &mut self,
        dest_dir: &Path,
        secondary_commit_hints: &[(TabletId, Epoch, TabletSeq)],
        strict_local_hints: bool,
    ) -> Result<OnlineSnapshotSummary> {
        self.check_exclusive_storage()?;

        // Filter and strictly validate secondary hints BEFORE advancing any tablet watermark.
        let mut seen_hints = BTreeSet::new();
        let mut advances = Vec::new();
        for &(tid, epoch, target_seq) in secondary_commit_hints {
            if !seen_hints.insert(tid) {
                return Err(ContractError::InvalidArgument(
                    "duplicate secondary commit hint for tablet",
                ));
            }
            let Some(state) = self.tablets.get(&tid) else {
                if strict_local_hints {
                    return Err(ContractError::InvalidArgument(
                        "secondary commit hint targets unknown local tablet",
                    ));
                }
                continue;
            };
            match state.fence.role {
                TabletRole::Secondary => {
                    if state.fence.installed_epoch != epoch || state.fence.fenced_epoch != epoch {
                        return Err(ContractError::InvalidArgument(
                            "secondary commit hint epoch/fenced_epoch mismatch",
                        ));
                    }
                    if state.fence.durable_seq < target_seq {
                        return Err(ContractError::InvalidArgument(
                            "secondary commit hint exceeds local durable_seq",
                        ));
                    }
                    if target_seq < state.fence.committed_seq {
                        return Err(ContractError::InvalidArgument(
                            "secondary commit hint trails local committed_seq",
                        ));
                    }
                    if target_seq > state.fence.committed_seq {
                        advances.push((tid, epoch, target_seq));
                    }
                }
                TabletRole::Primary => {
                    if strict_local_hints {
                        return Err(ContractError::InvalidArgument(
                            "secondary commit hint targets local primary tablet",
                        ));
                    }
                }
                _ => {
                    if strict_local_hints {
                        return Err(ContractError::InvalidArgument(
                            "secondary commit hint targets non-secondary tablet role",
                        ));
                    }
                }
            }
        }
        if !advances.is_empty() {
            self.advance_committed_batch(&advances)?;
        }

        let _ = self.sim_step_checkpoint_l0()?;

        if strict_local_hints {
            for state in self.tablets.values() {
                if matches!(
                    state.fence.role,
                    TabletRole::Primary | TabletRole::Secondary
                ) {
                    if state.fence.installed_epoch != state.fence.fenced_epoch {
                        return Err(ContractError::InvalidArgument(
                            "active tablet installed_epoch differs from fenced_epoch during backup capture",
                        ));
                    }
                    if state.fence.durable_seq != state.fence.committed_seq {
                        return Err(ContractError::InvalidArgument(
                            "active tablet durable_seq differs from committed_seq during backup capture",
                        ));
                    }
                    if state.fence.checkpoint_cut_seq > state.fence.committed_seq {
                        return Err(ContractError::InvalidArgument(
                            "active tablet checkpoint_cut_seq exceeds committed_seq during backup capture",
                        ));
                    }
                }
            }
        }

        let published_refs = self.published_snapshot_files()?;
        create_private_dir_strict(dest_dir)?;

        let mut files = 0usize;
        let mut bytes = 0u64;
        let mut published_files = Vec::with_capacity(published_refs.len());
        for entry in published_refs {
            let src = self.root.join(&entry.relative_path);
            let dst = dest_dir.join(&entry.relative_path);
            let actual_bytes = match entry.kind {
                "manifest" | "wal" => copy_private_file(&src, &dst)?,
                _ => hard_link_or_copy_private(&src, &dst)?,
            };
            if actual_bytes != entry.bytes {
                return Err(ContractError::StorageIo(format!(
                    "published snapshot file {} changed size during capture ({} -> {})",
                    entry.relative_path, entry.bytes, actual_bytes
                )));
            }
            files = files.saturating_add(1);
            bytes = bytes.saturating_add(actual_bytes);
            published_files.push(PublishedSnapshotFile {
                relative_path: entry.relative_path,
                bytes: actual_bytes,
                kind: entry.kind,
            });
        }
        self.fs.sync_dir(dest_dir).map_err(|e| {
            ContractError::StorageIo(format!("sync snapshot dir {}: {e}", dest_dir.display()))
        })?;

        let tablets = self
            .tablets
            .iter()
            .map(|(&tid, state)| OnlineTabletSnapshotEntry {
                tablet_id: tid.0,
                epoch: state.fence.installed_epoch.0,
                fenced_epoch: state.fence.fenced_epoch.0,
                role: match state.fence.role {
                    TabletRole::Primary => "primary",
                    TabletRole::Secondary => "secondary",
                    TabletRole::Learner => "learner",
                    TabletRole::RetainedSource => "retained_source",
                    TabletRole::FencedIsolate => "fenced_isolate",
                },
                durable_seq: state.fence.durable_seq.0,
                committed_seq: state.fence.committed_seq.0,
                checkpoint_cut_seq: state.fence.checkpoint_cut_seq.0,
            })
            .collect();

        Ok(OnlineSnapshotSummary {
            files,
            bytes,
            tablets,
            published_files,
        })
    }

    fn check_exclusive_storage(&self) -> Result<()> {
        self.check_not_poisoned()?;
        if self.online_maintenance {
            return Err(ContractError::InvalidArgument(
                "online maintenance in progress",
            ));
        }
        if !self.pending_wal_queue.is_empty() {
            return Err(ContractError::StorageIo(
                "in-flight WAL flush active; retry exclusive storage operation".to_string(),
            ));
        }
        Ok(())
    }

    #[inline]
    pub(super) fn set_poisoned(&mut self) {
        self.poisoned = true;
        self.poisoned_flag.store(true, Ordering::Release);
    }

    fn sync_published_wal_meta(&mut self, meta: &WalFlushMeta) {
        let advanced_lsn = meta.flushed_lsn > self.published_node_lsn;
        if advanced_lsn {
            self.published_node_lsn = meta.flushed_lsn;
        }
        if meta.active_segment_seq > self.published_active_segment_seq
            || (meta.active_segment_seq == self.published_active_segment_seq && advanced_lsn)
        {
            self.published_active_segment_seq = meta.active_segment_seq;
            let active = self.published_active_segment_seq;
            let reclaimed = &self.reclaimed_closed_segments;
            self.published_closed_segments = meta
                .closed_segments
                .iter()
                .filter(|seg| {
                    seg.span.segment_seq == active || !reclaimed.contains(&seg.span.segment_seq)
                })
                .cloned()
                .collect();
        }
    }

    pub(super) fn commit_reclaimed_closed_segments(&mut self, reclaimed_seqs: &[u64]) {
        if reclaimed_seqs.is_empty() {
            return;
        }
        let active = self.published_active_segment_seq;
        self.published_closed_segments.retain(|seg| {
            seg.span.segment_seq == active || !reclaimed_seqs.contains(&seg.span.segment_seq)
        });
        if self.inflight_wal_flushes > 0 || !self.pending_wal_queue.is_empty() {
            self.reclaimed_closed_segments
                .extend(reclaimed_seqs.iter().copied());
        }
        self.wal.mark_reclaimed_closed_segments(reclaimed_seqs);
    }

    #[inline]
    fn clear_pending_tablets(&mut self) {
        self.pending_tablets.clear_all();
    }

    /// Publishes all staged WAL batches whose `end_lsn <= meta.flushed_lsn` into `self.tablets`
    /// in strict ascending LSN order while preserving any concurrent `OnlineMaintenance` updates
    /// (`checkpoint_cut_seq`, `l0_parts`, `l1_parts`, prefix-trimmed `staging_samples` / `dirty_defs`).
    pub fn publish_wal_up_to(&mut self, meta: &WalFlushMeta) {
        self.inflight_wal_flushes = self.inflight_wal_flushes.saturating_sub(1);
        if self.is_poisoned() {
            self.poisoned = true;
            self.pending_wal_queue.clear();
            self.pending_tablets.clear_hard();
            self.reclaimed_closed_segments.clear();
            return;
        }
        if self
            .pending_wal_queue
            .front()
            .is_none_or(|batch| batch.end_lsn > meta.flushed_lsn)
            && meta.flushed_lsn <= self.published_node_lsn
            && meta.active_segment_seq <= self.published_active_segment_seq
        {
            if self.pending_wal_queue.is_empty() {
                if self.inflight_wal_flushes == 0 && !self.reclaimed_closed_segments.is_empty() {
                    self.reclaimed_closed_segments.clear();
                }
                self.clear_pending_tablets();
            }
            return;
        }
        let mut flush_indexes_tids: Vec<TabletId> = Vec::new();
        let apply_delta = |live: &mut DiskTabletState,
                           fences: &TabletFenceSnapshot,
                           tid: TabletId,
                           mut delta: PendingTabletDelta,
                           flush_indexes_tids: &mut Vec<TabletId>| {
            let prev_committed = live.fence.committed_seq;
            let mut ledger_overridden = false;
            let mut dir_or_alloc_changed = false;
            let mut extra_retry_ops = Vec::new();
            let mut extra_uncommitted_bounds = Vec::new();
            let mut extra_staging = StagingRows::new();
            if let Some(mut slow) = delta.slow.take() {
                if let Some(mut delta_fence) = slow.full_fence.take() {
                    let saved_cut = live.fence.checkpoint_cut_seq;
                    let fence_visible_changed = live.fence.committed_seq
                        != delta_fence.committed_seq
                        || live.fence.role != delta_fence.role
                        || live.fence.installed_epoch != delta_fence.installed_epoch
                        || live.fence.fenced_epoch != delta_fence.fenced_epoch
                        || live.fence.donor_clamp != delta_fence.donor_clamp;
                    live.rate_window.publish(
                        &live.fence,
                        &delta_fence,
                        &live.uncommitted_seq_bounds,
                    );
                    let mut saved_maxima = std::mem::take(&mut live.fence.max_local_by_slot);
                    if !delta_fence.max_local_by_slot.is_empty() {
                        for (slot, max_local) in std::mem::take(&mut delta_fence.max_local_by_slot)
                        {
                            let cur = saved_maxima.entry(slot).or_insert(0);
                            if max_local > *cur {
                                *cur = max_local;
                            }
                        }
                    }
                    live.fence = *delta_fence;
                    live.fence.max_local_by_slot = saved_maxima;
                    if saved_cut > live.fence.checkpoint_cut_seq {
                        live.fence.checkpoint_cut_seq = saved_cut;
                    }
                    if fence_visible_changed {
                        fences.sync_tablet(live.scope_group, &live.fence);
                    }
                } else if delta.fast_epoch.is_nonzero() {
                    let _ = live
                        .fence
                        .advance_primary_durable_seq_fast(delta.fast_epoch, delta.fast_durable_seq);
                }
                dir_or_alloc_changed = slow.directory.is_some() || slow.allocator.is_some();
                if let Some(cov) = slow.coverage {
                    live.coverage = cov;
                }
                if let Some(alloc) = slow.allocator {
                    live.allocator = alloc;
                }
                if let Some(dir) = slow.directory {
                    live.directory = dir;
                }
                if let Some(override_ledger) = slow.retry_ledger_override {
                    live.retry_ledger = override_ledger;
                    ledger_overridden = true;
                }
                if !slow.appended_exemplars.is_empty() {
                    Arc::make_mut(&mut live.staging_exemplars).extend(slow.appended_exemplars);
                }
                // Use the current catalog mode and journal. A cut may have been
                // acknowledged or V2 enabled while these records were in flight.
                for change in slow.added_dirty_defs {
                    live.mark_dirty_definitions(change.ids, change.node_lsn);
                }
                extra_retry_ops = slow.extra_retry_ops;
                extra_uncommitted_bounds = slow.extra_uncommitted_bounds;
                extra_staging = slow.extra_staging;
            } else if delta.fast_epoch.is_nonzero() {
                let _ = live
                    .fence
                    .advance_primary_durable_seq_fast(delta.fast_epoch, delta.fast_durable_seq);
            }

            if !ledger_overridden && (delta.first_retry_op.is_some() || !extra_retry_ops.is_empty())
            {
                let ledger = Arc::make_mut(&mut live.retry_ledger);
                for op in delta.first_retry_op.into_iter().chain(extra_retry_ops) {
                    match op {
                        PendingRetryOp::PrimaryRecord {
                            key,
                            payload_sha256,
                            receipt,
                            now,
                        } => {
                            let _ = ledger.record(key, payload_sha256, receipt, now);
                        }
                        PendingRetryOp::SecondaryInstall { entry, now } => {
                            let _ = ledger.install_replication(*entry, now);
                        }
                    }
                }
            }
            let new_committed = live.fence.committed_seq;
            if delta.first_bound_seq != TabletSeq::ZERO && delta.first_bound_seq > new_committed {
                live.record_uncommitted_bounds(delta.first_bound_seq, delta.first_bound_range);
            }
            for (seq, tr) in extra_uncommitted_bounds {
                if seq > new_committed {
                    live.record_uncommitted_bounds(seq, tr);
                }
            }
            if new_committed > prev_committed && !live.uncommitted_seq_bounds.is_empty() {
                live.uncommitted_seq_bounds.pop_front_le(new_committed);
            }
            // Only recovery can introduce mismatched frames. Never
            // restore a replay prefix retired while this WAL was pending.
            if let Some(chunk) = delta.first_staging_chunk {
                live.staging_samples.push_chunk(chunk);
            }
            if !extra_staging.is_empty() {
                live.staging_samples.append(extra_staging);
            }
            if (dir_or_alloc_changed || ledger_overridden) && !flush_indexes_tids.contains(&tid) {
                flush_indexes_tids.push(tid);
            }
        };

        let multi_ready = self
            .pending_wal_queue
            .get(1)
            .is_some_and(|batch| batch.end_lsn <= meta.flushed_lsn);
        let mut trimmed_pending_inline = false;
        if multi_ready {
            let mut ready = std::mem::take(&mut self.publish_ready_scratch);
            ready.clear();
            while self
                .pending_wal_queue
                .front()
                .is_some_and(|batch| batch.end_lsn <= meta.flushed_lsn)
            {
                if let Some(batch) = self.pending_wal_queue.pop_front() {
                    if batch.count_as_sync {
                        self.total_wal_syncs += 1;
                    }
                    ready.push(batch);
                }
            }
            let width = ready[0].deltas.0.len();
            let uniform = width > 0
                && ready[1..].iter().all(|b| {
                    b.deltas.0.len() == width
                        && b.deltas
                            .0
                            .iter()
                            .zip(&ready[0].deltas.0)
                            .all(|(a, c)| a.0 == c.0)
                });
            if uniform {
                let clear_all_mode = self.pending_wal_queue.is_empty();
                let sorted = width >= 4 && ready[0].deltas.0.windows(2).all(|w| w[0].0 < w[1].0);
                let mut batch_retry_ops = std::mem::take(&mut self.publish_retry_scratch);
                let apply_uniform_col =
                    |live: &mut DiskTabletState,
                     fences: &TabletFenceSnapshot,
                     tid: TabletId,
                     ready: &mut [PendingWalBatch],
                     col: usize,
                     retry_buf: &mut Vec<PrimaryRetryTuple>,
                     flush_indexes_tids: &mut Vec<TabletId>| {
                        let first_epoch = ready[0].deltas.0[col].1.fast_epoch;
                        let all_fast_primary = first_epoch.is_nonzero()
                            && ready.iter().all(|b| {
                                let d = &b.deltas.0[col].1;
                                d.slow.is_none()
                                    && d.fast_epoch == first_epoch
                                    && d.first_retry_op.as_ref().is_none_or(|op| {
                                        matches!(op, PendingRetryOp::PrimaryRecord { .. })
                                    })
                            });
                        if all_fast_primary {
                            let durable_seq =
                                ready[ready.len() - 1].deltas.0[col].1.fast_durable_seq;
                            let _ = live
                                .fence
                                .advance_primary_durable_seq_fast(first_epoch, durable_seq);
                            retry_buf.clear();
                            let committed = live.fence.committed_seq;
                            for batch in ready.iter_mut() {
                                let delta = &mut batch.deltas.0[col].1;
                                if let Some(PendingRetryOp::PrimaryRecord {
                                    key,
                                    payload_sha256,
                                    receipt,
                                    now,
                                }) = delta.first_retry_op.take()
                                {
                                    retry_buf.push((key, payload_sha256, receipt, now));
                                }
                                if delta.first_bound_seq != TabletSeq::ZERO
                                    && delta.first_bound_seq > committed
                                {
                                    live.record_uncommitted_bounds(
                                        delta.first_bound_seq,
                                        delta.first_bound_range,
                                    );
                                }
                                if let Some(chunk) = delta.first_staging_chunk.take() {
                                    live.staging_samples.push_chunk(chunk);
                                }
                            }
                            if !retry_buf.is_empty() {
                                let _ = Arc::make_mut(&mut live.retry_ledger)
                                    .record_primary_batch(retry_buf);
                            }
                        } else {
                            for batch in ready.iter_mut() {
                                let delta = std::mem::take(&mut batch.deltas.0[col].1);
                                apply_delta(live, fences, tid, delta, flush_indexes_tids);
                            }
                        }
                    };
                if sorted {
                    let mut tablets_iter = self.tablets.iter_mut().peekable();
                    let mut pending_cursor = 0usize;
                    for col in 0..width {
                        let tid = ready[0].deltas.0[col].0;
                        while tablets_iter.peek().is_some_and(|(&t, _)| t < tid) {
                            let _ = tablets_iter.next();
                        }
                        if tablets_iter.peek().is_some_and(|(&t, _)| t == tid) {
                            let (_, live) = tablets_iter.next().expect("peeked tablet");
                            apply_uniform_col(
                                live,
                                &self.fences,
                                tid,
                                &mut ready,
                                col,
                                &mut batch_retry_ops,
                                &mut flush_indexes_tids,
                            );
                            self.pending_tablets.trim_or_clear_at(
                                &mut pending_cursor,
                                tid,
                                live.fence.durable_seq,
                                meta.flushed_lsn,
                                clear_all_mode,
                            );
                        }
                    }
                } else {
                    for col in 0..width {
                        let tid = ready[0].deltas.0[col].0;
                        if let Some(live) = self.tablets.get_mut(&tid) {
                            apply_uniform_col(
                                live,
                                &self.fences,
                                tid,
                                &mut ready,
                                col,
                                &mut batch_retry_ops,
                                &mut flush_indexes_tids,
                            );
                            self.pending_tablets.trim_or_clear_unsorted(
                                tid,
                                live.fence.durable_seq,
                                meta.flushed_lsn,
                                clear_all_mode,
                            );
                        }
                    }
                }
                batch_retry_ops.clear();
                self.publish_retry_scratch = batch_retry_ops;
                trimmed_pending_inline = true;
            } else {
                for batch in ready.drain(..) {
                    for (tid, delta) in batch.deltas.0 {
                        if let Some(live) = self.tablets.get_mut(&tid) {
                            apply_delta(live, &self.fences, tid, delta, &mut flush_indexes_tids);
                        }
                    }
                }
            }
            for mut batch in ready.drain(..) {
                if self.deltas_vec_recycle.len() < 16 && batch.deltas.0.capacity() <= 128 {
                    batch.deltas.0.clear();
                    self.deltas_vec_recycle.push(batch.deltas.0);
                }
            }
            self.publish_ready_scratch = ready;
        } else {
            let mut single_batch = true;
            let mut popped = 0usize;
            while self
                .pending_wal_queue
                .front()
                .is_some_and(|batch| batch.end_lsn <= meta.flushed_lsn)
            {
                let Some(mut batch) = self.pending_wal_queue.pop_front() else {
                    break;
                };
                popped += 1;
                if popped > 1 {
                    single_batch = false;
                }
                if batch.count_as_sync {
                    self.total_wal_syncs += 1;
                }
                let is_last_ready = single_batch
                    && self
                        .pending_wal_queue
                        .front()
                        .is_none_or(|next| next.end_lsn > meta.flushed_lsn);
                let clear_all_mode = is_last_ready && self.pending_wal_queue.is_empty();
                let sorted =
                    batch.deltas.0.len() >= 4 && batch.deltas.0.windows(2).all(|w| w[0].0 < w[1].0);
                if sorted {
                    let mut tablets_iter = self.tablets.iter_mut().peekable();
                    let mut pending_cursor = 0usize;
                    for (tid, delta) in batch.deltas.0.drain(..) {
                        while tablets_iter.peek().is_some_and(|(&t, _)| t < tid) {
                            let _ = tablets_iter.next();
                        }
                        if tablets_iter.peek().is_some_and(|(&t, _)| t == tid) {
                            let (_, live) = tablets_iter.next().expect("peeked tablet");
                            apply_delta(live, &self.fences, tid, delta, &mut flush_indexes_tids);
                            if is_last_ready {
                                self.pending_tablets.trim_or_clear_at(
                                    &mut pending_cursor,
                                    tid,
                                    live.fence.durable_seq,
                                    meta.flushed_lsn,
                                    clear_all_mode,
                                );
                            }
                        }
                    }
                } else {
                    for (tid, delta) in batch.deltas.0.drain(..) {
                        if let Some(live) = self.tablets.get_mut(&tid) {
                            apply_delta(live, &self.fences, tid, delta, &mut flush_indexes_tids);
                            if is_last_ready {
                                self.pending_tablets.trim_or_clear_unsorted(
                                    tid,
                                    live.fence.durable_seq,
                                    meta.flushed_lsn,
                                    clear_all_mode,
                                );
                            }
                        }
                    }
                }
                if self.deltas_vec_recycle.len() < 16 && batch.deltas.0.capacity() <= 128 {
                    self.deltas_vec_recycle.push(batch.deltas.0);
                }
                if is_last_ready {
                    trimmed_pending_inline = true;
                }
            }
        }
        self.sync_published_wal_meta(meta);
        if self.inflight_wal_flushes == 0 && self.pending_wal_queue.is_empty() {
            self.reclaimed_closed_segments.clear();
        }
        if self.pending_wal_queue.is_empty() {
            self.clear_pending_tablets();
        } else if !self.pending_tablets.is_empty() {
            let published = self.published_node_lsn;
            if trimmed_pending_inline {
                self.pending_tablets
                    .retain_active(|_, (last_lsn, _)| *last_lsn > published);
            } else {
                let tablets = &self.tablets;
                self.pending_tablets
                    .retain_active(|tid, (last_lsn, pending)| {
                        if *last_lsn <= published {
                            return false;
                        }
                        if let Some(live) = tablets.get(&tid) {
                            pending.trim_published(live.fence.durable_seq);
                        }
                        true
                    });
            }
        }
        for tid in flush_indexes_tids {
            if !self.pending_tablets.contains_key(&tid) {
                if let Some(live) = self.tablets.get_mut(&tid) {
                    live.flush_fast_indexes();
                }
            }
        }
    }

    /// Fail-stop poisons the pool and drops all unpublished staged WAL state after any WAL I/O failure.
    pub fn poison_on_wal_error(&mut self) {
        self.set_poisoned();
        self.inflight_wal_flushes = 0;
        self.pending_wal_queue.clear();
        self.pending_tablets.clear_hard();
        self.publish_ready_scratch.clear();
        self.publish_retry_scratch.clear();
        self.deltas_vec_recycle.clear();
        self.reclaimed_closed_segments.clear();
    }

    #[cfg(test)]
    fn stage_for_wal_from_pending_or_live(&self, tid: TabletId) -> (PendingTabletState, usize) {
        if let Some((_, pending)) = self.pending_tablets.get(&tid) {
            let mut next = pending.clone();
            next.batch_added_bounds = TinyList::default();
            let base = if next.staging_has_mismatched_seq() {
                next.staging_samples.len()
            } else {
                next.staging_samples = StagingRows::new();
                0
            };
            if let Some(slow) = next.slow.as_deref_mut() {
                slow.staging_exemplars.clear();
            }
            (next, base)
        } else {
            self.tablets[&tid].stage_for_wal()
        }
    }

    fn restore_pending_tablets(&mut self, staged_tablets: StagedTablets) {
        for entry in staged_tablets.entries {
            if let Some(prev_lsn) = entry.from_pending_lsn {
                self.pending_tablets
                    .insert(entry.tablet_id, (prev_lsn, entry.state));
            }
        }
    }

    fn finish_immediate_batch(&mut self, staged_tablets: StagedTablets) {
        for entry in staged_tablets.entries {
            let tid = entry.tablet_id;
            let mut staged = entry.state;
            if let Some(prev_lsn) = entry.from_pending_lsn {
                self.pending_tablets.insert(tid, (prev_lsn, staged));
                continue;
            }
            let Some(mut ledger) = staged
                .slow
                .as_deref_mut()
                .and_then(|s| s.retry_ledger.take())
            else {
                continue;
            };
            if self.pending_tablets.contains_key(&tid) {
                continue;
            }
            // Duplicates and rejected requests can expire ledger entries but
            // cannot publish rows, definitions or a fence without a WAL record.
            // Never install a suffix-only state as a live tablet.
            if let Some(live) = self.tablets.get_mut(&tid) {
                std::mem::swap(&mut live.retry_ledger, &mut ledger);
                drop(ledger);
                drop(staged);
                live.flush_fast_indexes();
            }
        }
    }

    fn extract_pending_delta(
        staged: &mut PendingTabletState,
        base_staging_len: usize,
        base_retry_len: usize,
        added_dirty_defs: Vec<StagedDefinitions>,
    ) -> PendingTabletDelta {
        let (first_staging_chunk, extra_staging) = if !staged.staging_has_mismatched_seq() {
            debug_assert_eq!(base_staging_len, 0);
            if let Some(single) = staged.staging_samples.take_single_chunk() {
                (Some(single), StagingRows::new())
            } else {
                (None, std::mem::take(&mut staged.staging_samples))
            }
        } else if staged.staging_samples.len() > base_staging_len {
            // Later legacy advances still need the full row-origin scan,
            // even when the original prefix was empty at this reservation.
            let mut copy = staged.staging_samples.clone();
            let mut tail = copy.split_off(base_staging_len);
            if let Some(single) = tail.take_single_chunk() {
                (Some(single), StagingRows::new())
            } else {
                (None, tail)
            }
        } else {
            (None, StagingRows::new())
        };

        let bounds = std::mem::take(&mut staged.batch_added_bounds);
        let (first_bound_seq, first_bound_range) = bounds.first.unwrap_or((
            TabletSeq::ZERO,
            TimeRange {
                min_ts: 0,
                max_ts: 0,
            },
        ));
        let extra_uncommitted_bounds = bounds.rest;

        let has_slow_fence = staged
            .slow
            .as_deref()
            .is_some_and(|s| s.fence_override.is_some());
        let (fast_epoch, fast_durable_seq, full_fence) = if has_slow_fence {
            let slow = staged.slow.as_deref_mut().expect("slow fence");
            let fence = slow.fence_override.as_mut().expect("fence override");
            let slot_delta = std::mem::take(&mut fence.max_local_by_slot);
            let mut copy = fence.clone_without_slot_maxima();
            copy.max_local_by_slot = slot_delta;
            (Epoch::ZERO, TabletSeq::ZERO, Some(Box::new(copy)))
        } else if let Some(epoch) = staged.primary_seq_epoch {
            (epoch, staged.durable_seq, None)
        } else {
            (Epoch::ZERO, TabletSeq::ZERO, None)
        };

        let has_retry_override = staged
            .slow
            .as_deref()
            .is_some_and(|s| s.retry_ledger.is_some());
        let (first_retry_op, extra_retry_ops) = if has_retry_override {
            (None, Vec::new())
        } else {
            let cur_len = staged.pending_retry_ops.len();
            if cur_len == base_retry_len + 1 {
                (staged.pending_retry_ops.back().cloned(), Vec::new())
            } else if cur_len > base_retry_len {
                let mut iter = staged
                    .pending_retry_ops
                    .iter()
                    .skip(base_retry_len)
                    .cloned();
                let first = iter.next();
                let rest: Vec<_> = iter.collect();
                (first, rest)
            } else {
                (None, Vec::new())
            }
        };

        let needs_slow = full_fence.is_some()
            || staged.slow.is_some()
            || !added_dirty_defs.is_empty()
            || !extra_retry_ops.is_empty()
            || !extra_uncommitted_bounds.is_empty()
            || !extra_staging.is_empty();
        let slow_delta = if needs_slow {
            let (coverage, allocator, directory, retry_ledger_override, appended_exemplars) =
                if let Some(slow) = staged.slow.as_deref_mut() {
                    (
                        slow.coverage.clone(),
                        slow.allocator.clone(),
                        slow.directory.clone(),
                        slow.retry_ledger.clone(),
                        std::mem::take(&mut slow.staging_exemplars),
                    )
                } else {
                    (None, None, None, None, Vec::new())
                };
            if full_fence.is_some()
                || coverage.is_some()
                || allocator.is_some()
                || directory.is_some()
                || retry_ledger_override.is_some()
                || !extra_retry_ops.is_empty()
                || !extra_uncommitted_bounds.is_empty()
                || !extra_staging.is_empty()
                || !appended_exemplars.is_empty()
                || !added_dirty_defs.is_empty()
            {
                Some(Box::new(PendingSlowDelta {
                    full_fence,
                    coverage,
                    allocator,
                    directory,
                    retry_ledger_override,
                    extra_retry_ops,
                    extra_uncommitted_bounds,
                    extra_staging,
                    appended_exemplars,
                    added_dirty_defs,
                }))
            } else {
                None
            }
        } else {
            None
        };

        PendingTabletDelta {
            fast_epoch,
            fast_durable_seq,
            first_retry_op,
            first_bound_seq,
            first_bound_range,
            first_staging_chunk,
            slow: slow_delta,
        }
    }

    fn record_pending_batch(
        &mut self,
        end_lsn: u64,
        staged_tablets: StagedTablets,
        count_as_sync: bool,
    ) {
        let mut deltas = Vec::with_capacity(staged_tablets.entries.len());
        for entry in staged_tablets.entries {
            let tid = entry.tablet_id;
            let mut staged = entry.state;
            if !entry.mutated {
                if let Some(prev_lsn) = entry.from_pending_lsn {
                    self.pending_tablets.insert(tid, (prev_lsn, staged));
                }
                continue;
            }
            let delta = Self::extract_pending_delta(
                &mut staged,
                entry.base_staging_len,
                entry.base_retry_len,
                entry.dirty_defs,
            );
            deltas.push((tid, delta));
            self.pending_tablets.insert(tid, (end_lsn, staged));
        }
        self.pending_wal_queue.push_back(PendingWalBatch {
            end_lsn,
            deltas: PendingDeltas(deltas),
            count_as_sync,
        });
        self.next_reserved_node_lsn = end_lsn.saturating_add(1);
    }

    fn manifest_tablet_entries(
        tablets: &BTreeMap<TabletId, DiskTabletState>,
        now: MonoMillis,
        inline_definitions: bool,
    ) -> Vec<TabletManifestEntry> {
        tablets
            .values()
            .map(|state| {
                let ledger = snapshot_retry_ledger(&state.retry_ledger, now);
                if !inline_definitions {
                    return TabletManifestEntry::for_catalog(
                        state.scope_group,
                        &state.fence,
                        &state.coverage,
                        ledger,
                        state.l0_parts.values(),
                        state.l1_parts.values(),
                    );
                }
                TabletManifestEntry {
                    scope_group: state.scope_group,
                    fence: state.fence.clone(),
                    coverage: state.coverage.as_ref().clone(),
                    series_defs: state.directory.all_defs().collect(),
                    retry_ledger_entries: ledger,
                    l0_parts: state.l0_parts.values().cloned().collect(),
                    l1_parts: state.l1_parts.values().cloned().collect(),
                }
            })
            .collect()
    }

    fn publish_manifest_with_files<'p>(
        &mut self,
        mut staged_tablets: BTreeMap<TabletId, DiskTabletState>,
        staged_tracker_override: Option<NodeWalCheckpointTracker>,
        staged_next_part_id: u64,
        new_outputs: impl Into<PartOutputs<'p, F>>,
        obsolete_files: &[PathBuf],
        changed: &[TabletId],
    ) -> Result<()>
    where
        F: 'p,
    {
        let tracker = staged_tracker_override
            .as_ref()
            .unwrap_or(&self.wal_tracker);
        let next_manifest_seq = self.manifest_seq.saturating_add(1);
        let target_manifest_lsn = self.published_node_lsn;
        let (active_seg_seq, reclaimable_wal_seqs, wal_obsolete_paths, remaining_closed) = {
            let writer = self.wal.lock_writer();
            let active = writer.active_segment_seq();
            let reclaimable = writer.reclaimable_closed_segment_seqs(tracker, target_manifest_lsn);
            let obsolete = writer.closed_segment_paths_for(&reclaimable);
            let remaining: Vec<ClosedWalSegmentMeta> = writer
                .closed_segments()
                .iter()
                .filter(|seg| {
                    seg.span.segment_seq != active && !reclaimable.contains(&seg.span.segment_seq)
                })
                .cloned()
                .collect();
            (active, reclaimable, obsolete, remaining)
        };

        let now = self.clock.now_millis();
        let snapshot = NodeManifestSnapshot {
            manifest_seq: next_manifest_seq,
            manifest_node_lsn: target_manifest_lsn,
            next_part_id: staged_next_part_id,
            active_wal_segment_seq: active_seg_seq,
            saved_at_millis: now.0,
            closed_wal_segments: remaining_closed.clone(),
            tablets: Self::manifest_tablet_entries(&staged_tablets, now, !self.catalog_v2_enabled),
        };
        if self.catalog_v2_enabled {
            crate::manifest::validate_v2_manifest_snapshot(&snapshot)?;
        } else {
            crate::manifest::validate_v1_manifest_snapshot(&snapshot)?;
        }
        let publish = if self.catalog_v2_enabled {
            let cut =
                catalog::CatalogCut::capture(self.catalog_root.clone(), &staged_tablets, changed);
            cut.publish(
                self.fs.as_ref(),
                &self.root,
                &snapshot,
                new_outputs,
                self.config.zstd_level,
            )
            .map(|publication| {
                cut.acknowledge(&mut staged_tablets, target_manifest_lsn);
                Some(publication)
            })
        } else {
            // Encode purely in memory before touching disk so any argument/size
            // refusal never poisons the pool.
            let encoded = snapshot.encode(self.config.zstd_level)?;
            publish_encoded_manifest(self.fs.as_ref(), &self.root, &encoded, new_outputs).map(
                |()| {
                    for tablet in staged_tablets.values_mut() {
                        tablet.dirty_defs = Arc::new(BTreeMap::new());
                    }
                    None
                },
            )
        };
        let publication = publish.inspect_err(|err| {
            if !matches!(err, ContractError::InvalidArgument(_)) {
                self.set_poisoned();
            }
        })?;
        if let Some(publication) = &publication {
            self.catalog_root = Some(Arc::new(publication.catalog.clone()));
        }
        if staged_next_part_id > self.next_part_id {
            for state in staged_tablets.values() {
                self.bounds_stats
                    .published(&state.l0_parts, &state.l1_parts, self.next_part_id);
            }
        }
        self.tablets = staged_tablets;
        self.fences.replace_all(&self.tablets);
        if let Some(tracker) = staged_tracker_override {
            self.wal_tracker = tracker;
        }
        {
            let mut writer = self.wal.lock_writer();
            writer.commit_reclaimed_closed_segments(&reclaimable_wal_seqs);
        }
        self.commit_reclaimed_closed_segments(&reclaimable_wal_seqs);
        self.published_active_segment_seq = active_seg_seq;
        self.published_closed_segments = remaining_closed;
        self.manifest_seq = next_manifest_seq;
        self.next_part_id = staged_next_part_id;
        let unpinned_obsolete = self.part_pins.partition_obsolete_parts(obsolete_files);
        if publication.is_some() || !unpinned_obsolete.is_empty() || !wal_obsolete_paths.is_empty()
        {
            remove_obsolete_files(
                self.fs.as_ref(),
                &self.root,
                publication.as_ref(),
                &unpinned_obsolete,
                &wal_obsolete_paths,
            )
            .inspect_err(|_| self.set_poisoned())?;
        }
        Ok(())
    }

    fn append_wal_or_poison(
        &mut self,
        records: &[(TabletId, Epoch, TabletSeq, ScopeId, WalRecordPayload)],
    ) -> Result<()> {
        if !self.pending_wal_queue.is_empty() {
            return Err(ContractError::StorageIo(
                "in-flight WAL flush active; retry synchronous WAL operation".to_string(),
            ));
        }
        let meta = match self
            .wal
            .append_batch_durable_sync(self.fs.as_ref(), records)
        {
            Ok(meta) => meta,
            Err(e) => {
                self.poison_on_wal_error();
                return Err(e);
            }
        };
        self.next_reserved_node_lsn = meta.flushed_lsn.saturating_add(1);
        self.sync_published_wal_meta(&meta);
        self.total_wal_syncs += 1;
        Ok(())
    }

    /// Phase 1 (under pool lock) of split `advance_committed_batch`. Returns `PreparedCommitAdvance`
    /// whose WAL `write_all_at` + `sync_data` executes completely outside the pool lock.
    pub fn prepare_advance_committed_batch(
        &mut self,
        advances: &[(TabletId, Epoch, TabletSeq)],
    ) -> Result<PreparedCommitAdvance<F>> {
        self.check_not_poisoned()?;
        let mut staged_tablets = StagedTablets::with_capacity(advances.len());
        let mut records = Vec::with_capacity(advances.len());
        let step_result: Result<()> = (|| {
            for &(tablet_id, epoch, committed_seq) in advances {
                let live = self
                    .tablets
                    .get(&tablet_id)
                    .ok_or(ContractError::UnknownTablet(tablet_id))?;
                let entry =
                    staged_tablets.get_or_take_pending(tablet_id, &mut self.pending_tablets, live);
                let staged = &mut entry.state;
                let previous = staged.committed_seq;
                let next = {
                    let fence = staged.fence_mut(live)?;
                    fence.check_epoch(epoch)?;
                    fence.advance_committed_seq(committed_seq)
                };
                if next == previous {
                    continue;
                }
                staged.committed_seq = next;
                staged.sync_committed_coverage_with_live(live, previous, next)?;
                entry.mutated = true;
                records.push(PreparedWalRecord::Full(
                    tablet_id,
                    epoch,
                    TabletSeq::ZERO,
                    ScopeId::DEFAULT,
                    WalRecordPayload::AdvanceCommitted {
                        committed_seq: next,
                    },
                ));
            }
            Ok(())
        })();
        if let Err(err) = step_result {
            self.restore_pending_tablets(staged_tablets);
            return Err(err);
        }

        if records.is_empty() {
            self.restore_pending_tablets(staged_tablets);
            // A duplicate may see an earlier reservation's commitment before
            // that WAL write reaches disk. A real append would order us after
            // the reservation. Without an append, wait for the same barrier.
            let wait_for = advances
                .iter()
                .filter_map(|&(tablet, _, requested)| {
                    let (lsn, pending) = self.pending_tablets.get(&tablet)?;
                    let published = self.tablets.get(&tablet)?.fence.committed_seq;
                    (requested.min(pending.committed_seq) > published).then_some(*lsn)
                })
                .max();
            if let Some(lsn) = wait_for {
                self.inflight_wal_flushes += 1;
                return Ok(PreparedCommitAdvance::Pending(PreparedWalFlush::wait_only(
                    Arc::clone(&self.fs),
                    Arc::clone(&self.wal),
                    Arc::clone(&self.poisoned_flag),
                    lsn,
                )));
            }
            return Ok(PreparedCommitAdvance::Noop);
        }
        let start_lsn = self.next_reserved_node_lsn;
        let end_lsn = start_lsn
            .checked_add(records.len() as u64 - 1)
            .ok_or(ContractError::InvalidArgument("node_lsn overflow"))?;
        self.record_pending_batch(end_lsn, staged_tablets, false);
        self.inflight_wal_flushes += 1;
        Ok(PreparedCommitAdvance::Pending(PreparedWalFlush::new(
            Arc::clone(&self.fs),
            Arc::clone(&self.wal),
            Arc::clone(&self.poisoned_flag),
            start_lsn,
            end_lsn,
            records,
        )))
    }

    /// Persists commit advances for one node in a single WAL append. The caller must
    /// establish the same durability prerequisites as for `advance_committed_seq`.
    pub fn advance_committed_batch(
        &mut self,
        advances: &[(TabletId, Epoch, TabletSeq)],
    ) -> Result<()> {
        match self.prepare_advance_committed_batch(advances)? {
            PreparedCommitAdvance::Noop => Ok(()),
            PreparedCommitAdvance::Pending(flush) => match flush.flush_durable() {
                Ok(meta) => {
                    self.publish_wal_up_to(&meta);
                    Ok(())
                }
                Err(err) => {
                    self.poison_on_wal_error();
                    Err(err)
                }
            },
        }
    }

    // -----------------------------------------------------------------------
    // Inspection, Quota-Pruned Window Query, and Adaptive Compaction APIs
    // -----------------------------------------------------------------------

    /// Selects the segmented catalog for the next publication. Existing V2 stores always use V2.
    pub fn enable_catalog_v2(&mut self) {
        self.catalog_v2_enabled = true;
        for tablet in self.tablets.values_mut() {
            tablet.track_dirty_defs = true;
        }
    }

    /// A joining storage process can restart before it receives its first tablet.
    /// Give the fresh pool a durable root before publishing the enrollment marker.
    pub fn initialize_empty_manifest(&mut self) -> Result<()> {
        self.check_exclusive_storage()?;
        if self.manifest_seq == 0 && self.tablets.is_empty() {
            self.publish_manifest_with_files(
                BTreeMap::new(),
                None,
                self.next_part_id,
                &[],
                &[],
                &[],
            )?;
        }
        Ok(())
    }

    #[inline]
    pub fn fs(&self) -> &Arc<F> {
        &self.fs
    }

    #[inline]
    pub fn root(&self) -> &Path {
        &self.root
    }

    #[inline]
    pub fn is_poisoned(&self) -> bool {
        self.poisoned || self.poisoned_flag.load(Ordering::Acquire)
    }

    /// Returns a lock-free mirror of the fail-stop poison bit for `/metrics` and probes.
    #[inline]
    pub fn poisoned_handle(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.poisoned_flag)
    }

    /// Logical count since open. Each published data batch counts once even
    /// when several share a barrier. Synchronous admin appends and slice installs
    /// also count. Wait-only retries and prepared commit-only advances add zero.
    /// Use filesystem metrics for physical sync calls.
    #[inline]
    pub const fn total_wal_syncs(&self) -> u64 {
        self.total_wal_syncs
    }

    /// Extra contiguous batches picked up after the first write and synced successfully.
    pub fn late_wal_batches(&self) -> u64 {
        self.wal.late_coalesced_batches()
    }

    #[inline]
    pub const fn manifest_seq(&self) -> u64 {
        self.manifest_seq
    }

    #[inline]
    pub const fn wal_tracker(&self) -> &NodeWalCheckpointTracker {
        &self.wal_tracker
    }

    #[inline]
    pub const fn active_wal_segment_seq(&self) -> u64 {
        self.published_active_segment_seq
    }

    #[inline]
    /// Returns the shared lock-free fence and committed-watermark snapshot kept in sync with
    /// every published state update in this pool.
    pub fn fence_snapshot(&self) -> Arc<TabletFenceSnapshot> {
        Arc::clone(&self.fences)
    }

    pub fn closed_wal_segments(&self) -> &[ClosedWalSegmentMeta] {
        &self.published_closed_segments
    }

    /// Samples the durable staging and closed-WAL counts using resident metadata.
    pub fn maintenance_backlog(&self) -> (u64, u64) {
        let rows = self
            .tablets
            .values()
            .map(|tablet| tablet.staging_samples.len() as u64)
            .sum();
        (rows, self.published_closed_segments.len() as u64)
    }

    /// Durable rows currently using shared float headers. Like maintenance_backlog,
    /// this reads one cached count per live tablet, without walking staging chunks.
    pub fn compact_staging_rows(&self) -> u64 {
        self.tablets
            .values()
            .map(|tablet| tablet.staging_samples.compact_len() as u64)
            .sum()
    }

    /// Counts referenced parts and retained retry receipts, with the ledger's
    /// logical charge. No part, receipt or mapped label payload is visited.
    pub fn part_and_retry_counts(&self) -> (u64, u64, u64, u64) {
        self.tablets
            .values()
            .fold((0, 0, 0, 0), |(l0, l1, entries, bytes), tablet| {
                (
                    l0 + tablet.l0_parts.len() as u64,
                    l1 + tablet.l1_parts.len() as u64,
                    entries + tablet.retry_ledger.len() as u64,
                    bytes + tablet.retry_ledger.used_bytes() as u64,
                )
            })
    }

    /// Local secondary evidence is bounded by one write group per tablet.
    /// It is excluded from TTL-governed client receipt counts.
    pub fn replica_replay_count(&self) -> u64 {
        self.tablets
            .values()
            .map(|state| state.retry_ledger.local_replications().len() as u64)
            .sum()
    }

    /// Number of live client retry receipts currently backed by anonymous scratch pages.
    pub fn retry_ledger_paged_entries(&self) -> u64 {
        self.tablets
            .values()
            .map(|state| state.retry_ledger.paged_entries() as u64)
            .sum()
    }

    pub fn primary_identity_version(&self, tablet: TabletId) -> Option<PrimaryIdentityVersion> {
        let state = self.tablets.get(&tablet)?;
        Some(PrimaryIdentityVersion {
            allocator: Arc::downgrade(state.allocator.as_ref()?),
            directory: Arc::downgrade(&state.directory),
        })
    }

    pub fn primary_identity_unchanged(
        &self,
        tablet: TabletId,
        version: &PrimaryIdentityVersion,
    ) -> bool {
        self.primary_identity_version(tablet).is_some_and(|now| {
            version.allocator.ptr_eq(&now.allocator) && version.directory.ptr_eq(&now.directory)
        })
    }

    /// A proof is valid only for this exact installed secondary. Never
    /// answer with a pending WAL view, a donor or an older epoch.
    pub fn secondary_directory(
        &self,
        tablet: TabletId,
        epoch: Epoch,
    ) -> Option<Arc<ReplicaSeriesDirectory>> {
        let state = self.tablets.get(&tablet)?;
        let fence = &state.fence;
        (fence.role == TabletRole::Secondary
            && fence.installed_epoch == epoch
            && fence.fenced_epoch == epoch)
            .then(|| state.directory.clone())
    }

    /// The series directory of every tablet, for metrics computed outside the pool lock.
    pub fn series_directories(&self) -> Vec<Arc<ReplicaSeriesDirectory>> {
        self.tablets
            .values()
            .map(|tablet| Arc::clone(&tablet.directory))
            .collect()
    }

    pub fn part_pages_stats(&self) -> PartPagesCacheStats {
        self.part_pages.stats()
    }

    /// Drops cached page indexes of parts that no tablet references.
    fn sweep_part_pages(&self) {
        // Probe the owning catalog only for cached parts under the pool lock.
        self.part_pages.retain_tablet_parts(|tablet, id| {
            self.tablets.get(&tablet).is_some_and(|state| {
                state.l0_parts.contains_key(&id) || state.l1_parts.contains_key(&id)
            })
        });
    }

    #[inline]
    pub fn tier_classifier_mut(&mut self) -> &mut ScopeTierClassifier {
        &mut self.tier_classifier
    }

    #[inline]
    pub const fn tier_classifier(&self) -> &ScopeTierClassifier {
        &self.tier_classifier
    }

    pub fn observe_scope_window(&mut self, scope_id: ScopeId, active_series: u64) -> ScopeTier {
        self.tier_classifier.observe_window(scope_id, active_series)
    }

    pub fn tablet_coverage(&self, tablet_id: TabletId) -> Result<&CoverageManifest> {
        self.tablets
            .get(&tablet_id)
            .map(|t| t.coverage.as_ref())
            .ok_or(ContractError::UnknownTablet(tablet_id))
    }

    /// Recognizes an exact retry on the current primary, including a committed receipt
    /// inherited from an earlier epoch. Current-epoch tails still require a dual-disk commit.
    pub fn is_durable_retry(
        &mut self,
        tablet: TabletId,
        scope: ScopeId,
        id: hourwing_tablet_contract::SubBatchId,
        digest: &[u8; 32],
        epoch: Epoch,
    ) -> bool {
        if self.is_poisoned() {
            return false;
        }
        let now = self.clock.now_millis();
        let Some(state) = self.tablets.get_mut(&tablet) else {
            return false;
        };
        let fence = &state.fence;
        if fence.role != TabletRole::Primary
            || epoch != fence.installed_epoch
            || epoch != fence.fenced_epoch
        {
            return false;
        }
        let Ok(LedgerLookup::DuplicateHit(receipt)) =
            state
                .retry_ledger
                .check_readonly(RetryLedgerKey::new(scope, id), digest, now)
        else {
            return false;
        };
        if receipt.epoch == epoch {
            return receipt.tablet_seq <= fence.durable_seq;
        }
        receipt.epoch.is_nonzero()
            && receipt.epoch < epoch
            && receipt.tablet_seq != TabletSeq::ZERO
            && receipt.tablet_seq <= fence.committed_seq
            && (receipt.tablet_seq <= fence.lineage.base_seq()
                || fence.lineage.epoch_of(receipt.tablet_seq) == Some(receipt.epoch))
    }

    /// Recover the exact uncommitted primary prefix from the retained WAL. Reads
    /// no WAL on a healthy tablet, and never reconstructs writes from a retry's
    /// request body. Uncommitted sequences are above the checkpoint GC cut.
    pub fn pending_primary_replication(
        &self,
        tablet: TabletId,
        epoch: Epoch,
    ) -> Result<Vec<TabletReplicateFrame>> {
        self.check_not_poisoned()?;
        let state = self
            .tablets
            .get(&tablet)
            .ok_or(ContractError::UnknownTablet(tablet))?;
        let fence = &state.fence;
        fence.check_epoch(epoch)?;
        if fence.role != TabletRole::Primary
            || fence.installed_epoch != epoch
            || fence.fenced_epoch != epoch
        {
            return Err(ContractError::RoleMismatch {
                tablet_id: tablet,
                expected: "Primary",
                actual: fence.role.as_str(),
            });
        }
        if fence.durable_seq == fence.committed_seq {
            return Ok(Vec::new());
        }

        let first_epoch = fence
            .lineage
            .epoch_of(fence.committed_seq.checked_next()?)
            .filter(|&first| first <= epoch && fence.lineage.durable_seq() == fence.durable_seq)
            .ok_or(ContractError::CorruptFormat(
                "invalid pending primary lineage",
            ))?;
        let wal_guard = self.wal.lock_writer();
        let segments: Vec<u64> = wal_guard
            .closed_segments()
            .iter()
            .filter(|seg| {
                seg.span
                    .per_tablet_max_seq
                    .get(&tablet)
                    .is_some_and(|&max| max > fence.committed_seq)
            })
            .map(|seg| seg.span.segment_seq)
            .chain(std::iter::once(wal_guard.active_segment_seq()))
            .collect();
        let mut frames = Vec::new();
        let mut previous = fence.committed_seq;
        for seq in segments {
            let path = self.root.join(wal_segment_filename(seq));
            let SegmentScanOutcome::Valid {
                records,
                had_torn_tail: false,
                ..
            } = scan_wal_segment(self.fs.as_ref(), &path)?
            else {
                return Err(ContractError::CorruptFormat("invalid retained primary WAL"));
            };
            for record in records {
                let h = record.header;
                if h.tablet_id != tablet || h.tablet_seq <= fence.committed_seq {
                    continue;
                }
                record.verify_frame_sequence()?;
                // Rejoin can truncate a tail without removing its shared WAL records.
                // Lineage epochs never decrease: only records before the first live
                // frame and strictly older than its origin can be superseded. The
                // installed epoch alone would also discard a valid incumbent tail.
                let superseded = previous == fence.committed_seq && h.epoch < first_epoch;
                if let WalRecordPayload::SecondaryReplicate {
                    samples, exemplars, ..
                } = &record.payload
                {
                    // A secondary's sender epoch bounds its (possibly retagged) origin.
                    let first_origin = samples
                        .first()
                        .map(|s| s.origin.epoch)
                        .or_else(|| exemplars.first().map(|e| e.origin.epoch));
                    if superseded
                        && first_origin.is_some_and(|origin| {
                            origin != 0
                                && origin <= h.epoch.0
                                && samples.iter().all(|row| row.origin.epoch == origin)
                                && exemplars.iter().all(|ex| ex.origin.epoch == origin)
                        })
                    {
                        continue;
                    }
                }
                let WalRecordPayload::PrimaryWrite {
                    sub_batch_id,
                    payload_sha256,
                    series_defs,
                    samples,
                    exemplars,
                    ..
                } = record.payload
                else {
                    return Err(ContractError::CorruptFormat(
                        "non-primary record in pending WAL prefix",
                    ));
                };
                if (samples.is_empty() && exemplars.is_empty())
                    || samples.iter().any(|row| row.origin.epoch != h.epoch.0)
                    || exemplars.iter().any(|ex| ex.origin.epoch != h.epoch.0)
                {
                    return Err(ContractError::CorruptFormat(
                        "missing or mismatched pending primary WAL origin",
                    ));
                }
                if superseded {
                    continue;
                }
                // An entry this primary wrote at an earlier epoch is still owed to the secondary
                // of the current one; it keeps its original `OriginSeq` (TLA+ re-tag on
                // `TabletReplaceFailedSecondary`).
                if h.epoch > epoch
                    || fence.lineage.epoch_of(h.tablet_seq) != Some(h.epoch)
                    || h.tablet_seq != previous.checked_next()?
                    || h.tablet_seq > fence.durable_seq
                {
                    return Err(ContractError::CorruptFormat(
                        "noncontiguous pending primary WAL",
                    ));
                }
                let ids: BTreeSet<_> = series_defs
                    .iter()
                    .map(|def| def.series_id)
                    .chain(samples.iter().map(|sample| sample.series_id))
                    .chain(exemplars.iter().map(|ex| ex.series_id))
                    .collect();
                let inline_series_defs = ids
                    .into_iter()
                    .map(|id| {
                        state
                            .directory
                            .get(id)
                            .filter(|def| {
                                def.scope_id == h.scope_id
                                    && def.first_origin.tablet_seq <= h.tablet_seq.0
                            })
                            .ok_or(ContractError::CorruptFormat(
                                "definition missing from pending primary WAL",
                            ))
                    })
                    .collect::<Result<Vec<_>>>()?;
                previous = h.tablet_seq;
                frames.push(TabletReplicateFrame {
                    tablet_id: tablet,
                    epoch,
                    scope_id: h.scope_id,
                    tablet_seq: h.tablet_seq,
                    sub_batch_id,
                    payload_sha256,
                    piggybacked_committed_seq: h.tablet_seq,
                    inline_series_defs,
                    samples,
                    exemplars,
                });
            }
        }
        if previous != fence.durable_seq {
            return Err(ContractError::CorruptFormat(
                "pending primary WAL prefix is incomplete",
            ));
        }
        Ok(frames)
    }

    pub fn tablet_ids(&self) -> Vec<TabletId> {
        self.tablets.keys().copied().collect()
    }

    pub fn tablet_fences(
        &self,
    ) -> impl ExactSizeIterator<Item = (ScopeGroupId, &TabletFenceState)> {
        self.tablets
            .values()
            .map(|state| (state.scope_group, &state.fence))
    }

    pub fn tablet_fence_state(&self, tablet_id: TabletId) -> Result<&TabletFenceState> {
        self.tablets
            .get(&tablet_id)
            .map(|t| &t.fence)
            .ok_or(ContractError::UnknownTablet(tablet_id))
    }

    pub fn l0_parts(&self, tablet_id: TabletId) -> Result<Vec<L0PartMeta>> {
        let t = self
            .tablets
            .get(&tablet_id)
            .ok_or(ContractError::UnknownTablet(tablet_id))?;
        Ok(t.l0_parts.values().cloned().collect())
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
        Ok(t.l1_parts.values().cloned().collect())
    }

    pub(crate) fn l1_part_by_id(
        &self,
        tablet_id: TabletId,
        part_id: u64,
    ) -> Result<Option<&SingleScopePartMeta>> {
        let t = self
            .tablets
            .get(&tablet_id)
            .ok_or(ContractError::UnknownTablet(tablet_id))?;
        Ok(t.l1_parts.get(&part_id).filter(|p| p.part_id == part_id))
    }

    // For short, read-only lookups after releasing the pool. A concurrent
    // Arc::make_mut may copy this map, so release it before doing any I/O.
    pub(crate) fn l1_catalog_snapshot(
        &self,
        tablet_id: TabletId,
    ) -> Result<Arc<BTreeMap<u64, SingleScopePartMeta>>> {
        self.tablets
            .get(&tablet_id)
            .map(|t| Arc::clone(&t.l1_parts))
            .ok_or(ContractError::UnknownTablet(tablet_id))
    }

    /// Visit recent sample maxima for local primaries, including their durable WAL tails.
    /// Checkpoint and compaction indexes already contain these maxima. A series can occur
    /// in several sources, and the caller must merge those entries by tablet and series ID.
    pub fn visit_primary_series_since(
        &self,
        since_ms: i64,
        visit: impl FnMut(TabletId, ScopeId, SeriesId, i64),
    ) {
        self.visit_selected_primary_series_since(since_ms, |_| true, visit);
    }

    /// A promotion only needs to rebuild accounting for the newly acquired tablets.
    /// Filter before traversing their part indexes and WAL tails.
    pub fn visit_selected_primary_series_since(
        &self,
        since_ms: i64,
        mut include: impl FnMut(TabletId) -> bool,
        mut visit: impl FnMut(TabletId, ScopeId, SeriesId, i64),
    ) {
        for (&tablet, state) in &self.tablets {
            if state.fence.role != TabletRole::Primary || !include(tablet) {
                continue;
            }
            for (&scope, bounds) in state
                .l0_parts
                .values()
                .flat_map(|part| {
                    part.sections
                        .iter()
                        .filter(|section| section.section_time_range.max_ts >= since_ms)
                        .map(|section| (&section.scope_id, &section.series_time_bounds))
                })
                .chain(
                    state
                        .l1_parts
                        .values()
                        .filter(|part| part.time_window.max_ts >= since_ms)
                        .map(|part| (&part.scope_id, &part.series_time_bounds)),
                )
            {
                for bound in bounds
                    .iter()
                    .filter(|bound| bound.time_range.max_ts >= since_ms)
                {
                    visit(tablet, scope, bound.series_id, bound.time_range.max_ts);
                }
            }
            for (scope, sample) in state.staging_samples.iter() {
                if sample.timestamp_ms >= since_ms {
                    visit(tablet, *scope, sample.series_id, sample.timestamp_ms);
                }
            }
        }
    }

    /// Keep provisional primary allocator changes only if preparation and admission succeed.
    /// Cloning the allocator handle is constant time, and warm lookups keep its shared roots.
    pub fn with_series_reservations<T, E>(
        &mut self,
        tablet_id: TabletId,
        prepare: impl FnOnce(&mut Self) -> std::result::Result<T, E>,
    ) -> std::result::Result<T, E> {
        let previous = self
            .tablets
            .get(&tablet_id)
            .and_then(|state| state.allocator.clone());
        let result = prepare(self);
        if result.is_err() {
            if let Some(state) = self.tablets.get_mut(&tablet_id) {
                state.allocator = previous;
            }
        }
        result
    }

    /// Allocates or reuses a primary-assigned `SeriesId` via the active primary's [`PrimarySeriesAllocator`].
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
        PrimarySeriesAllocator::get_or_allocate_shared(
            alloc,
            scope_id,
            slot,
            canonical_labels,
            origin,
            |known| {
                // A durable definition supplies the origin of a provisional reservation.
                state
                    .directory
                    .get(known.series_id)
                    .unwrap_or_else(|| known.clone())
            },
        )
    }

    /// Allocates or resolves a primary-assigned `SeriesId` for the write path without cloning
    /// label buffers when the durable definition is already covered by `omit_def_if_committed_le`.
    pub fn allocate_series_for_write(
        &mut self,
        tablet_id: TabletId,
        scope_id: ScopeId,
        slot: SlotId,
        canonical_labels: Vec<CanonicalLabel>,
        origin: OriginSeq,
        omit_def_if_committed_le: Option<TabletSeq>,
    ) -> Result<(SeriesId, OriginSeq, Option<SeriesDef>, bool)> {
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
        let ((series_id, first_origin, def), fresh) =
            PrimarySeriesAllocator::resolve_or_allocate_shared(
                alloc,
                scope_id,
                slot,
                canonical_labels,
                origin,
                |known| {
                    let durable = state
                        .directory
                        .get(known.series_id)
                        .unwrap_or_else(|| known.clone());
                    let need_def = durable.first_origin == OriginSeq::ZERO
                        || omit_def_if_committed_le
                            .is_none_or(|committed| durable.first_origin.tablet_seq > committed.0);
                    let series_id = durable.series_id;
                    let first_origin = durable.first_origin;
                    (series_id, first_origin, need_def.then_some(durable))
                },
                |def| (def.series_id, def.first_origin, Some(def)),
            )?;
        Ok((series_id, first_origin, def, fresh))
    }

    /// Borrows the active primary's allocator and directory read-only for parallel pre-resolution.
    pub fn primary_allocator_and_directory(
        &self,
        tablet_id: TabletId,
    ) -> Result<(&PrimarySeriesAllocator, &ReplicaSeriesDirectory)> {
        let state = self
            .tablets
            .get(&tablet_id)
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
            .as_deref()
            .ok_or(ContractError::RoleMismatch {
                tablet_id,
                expected: TabletRole::Primary.as_str(),
                actual: state.fence.role.as_str(),
            })?;
        Ok((alloc, &state.directory))
    }

    /// Snapshots an active primary's fence, allocator, directory, and reset generation in one
    /// lookup so callers can drop the pool read lock before running off-lock parallel resolution.
    pub fn primary_resolve_snapshot(
        &self,
        tablet_id: TabletId,
    ) -> Result<(
        &TabletFenceState,
        Arc<PrimarySeriesAllocator>,
        Arc<ReplicaSeriesDirectory>,
        u64,
    )> {
        let state = self
            .tablets
            .get(&tablet_id)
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
            .as_ref()
            .ok_or(ContractError::RoleMismatch {
                tablet_id,
                expected: TabletRole::Primary.as_str(),
                actual: state.fence.role.as_str(),
            })?;
        Ok((
            &state.fence,
            Arc::clone(alloc),
            Arc::clone(&state.directory),
            state.directory_reset_gen,
        ))
    }

    /// Returns the tablet's current directory and monotonic reset generation token.
    /// While `directory_reset_gen` is unchanged, any `(scope_id, series_id)` verified
    /// against this directory remains valid.
    #[inline]
    pub fn tablet_directory_with_gen(
        &self,
        tablet_id: TabletId,
    ) -> Result<(&ReplicaSeriesDirectory, u64)> {
        let state = self
            .tablets
            .get(&tablet_id)
            .ok_or(ContractError::UnknownTablet(tablet_id))?;
        Ok((&state.directory, state.directory_reset_gen))
    }

    #[inline]
    pub fn tablet_directory_reset_gen(&self, tablet_id: TabletId) -> Result<u64> {
        let state = self
            .tablets
            .get(&tablet_id)
            .ok_or(ContractError::UnknownTablet(tablet_id))?;
        Ok(state.directory_reset_gen)
    }

    /// Borrows the active primary's allocator and directory once for a whole sub-batch,
    /// avoiding repeated tablet map lookups per series.
    pub fn primary_allocator_and_directory_mut(
        &mut self,
        tablet_id: TabletId,
    ) -> Result<(&mut Arc<PrimarySeriesAllocator>, &ReplicaSeriesDirectory)> {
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
        Ok((alloc, &state.directory))
    }

    /// Allocates or resolves a primary-assigned `SeriesId` from packed canonical label bytes
    /// (`name \xFF value \xFF ...`), avoiding label decoding and directory lookups on durable warm hits.
    pub fn allocate_packed_series_for_write(
        &mut self,
        tablet_id: TabletId,
        scope_id: ScopeId,
        slot: SlotId,
        packed_labels: &[u8],
        origin: OriginSeq,
        omit_def_if_committed_le: Option<TabletSeq>,
    ) -> Result<(SeriesId, OriginSeq, Option<SeriesDef>, bool)> {
        let (alloc, directory) = self.primary_allocator_and_directory_mut(tablet_id)?;
        PrimarySeriesAllocator::resolve_or_allocate_packed_shared(
            alloc,
            scope_id,
            slot,
            packed_labels,
            origin,
            omit_def_if_committed_le,
            directory,
        )
    }

    /// Phase 1 (under pool lock) of split `submit_node_write_batch_for_replicate`.
    /// Validates, reserves monotonic `node_lsn`s, stages tablet deltas into `pending_wal_queue`,
    /// and returns a `PreparedWriteBatch` whose WAL encoding + `write_all_at` + `sync_data` run
    /// completely outside the pool lock.
    pub fn prepare_node_write_batch_for_replicate(
        &mut self,
        batch: NodeWriteBatch,
        start_timestamps_per_sub: &[Vec<i64>],
    ) -> PreparedWriteBatch<F> {
        self.prepare_node_write_batch_for_replicate_preverified(
            batch,
            start_timestamps_per_sub,
            Vec::new(),
        )
    }

    pub fn prepare_node_write_batch_for_replicate_preverified(
        &mut self,
        mut batch: NodeWriteBatch,
        start_timestamps_per_sub: &[Vec<i64>],
        preverified: Vec<Option<PreVerifiedPrimaryFloats>>,
    ) -> PreparedWriteBatch<F> {
        let sub_count = batch.sub_batches.len();
        if let Err(poison_err) = self.check_not_poisoned() {
            return PreparedWriteBatch::Immediate(
                NodeWriteOutcome {
                    results: (0..sub_count).map(|_| Err(poison_err.clone())).collect(),
                    wal_sync_ops: 0,
                },
                vec![None; sub_count],
            );
        }
        if !start_timestamps_per_sub.is_empty() && start_timestamps_per_sub.len() != sub_count {
            return PreparedWriteBatch::Immediate(
                NodeWriteOutcome {
                    results: (0..sub_count)
                        .map(|_| {
                            Err(ContractError::InvalidArgument(
                                "start_timestamps_per_sub length mismatch",
                            ))
                        })
                        .collect(),
                    wal_sync_ops: 0,
                },
                vec![None; sub_count],
            );
        }

        let now_ms = self.clock.now_millis();
        let mut tentative_results: Vec<(Result<TabletWriteDurableAck>, bool, Option<usize>)> =
            Vec::with_capacity(sub_count);
        let mut wal_records = Vec::with_capacity(sub_count);
        let mut deltas = match self.deltas_vec_recycle.pop() {
            Some(mut buf) => {
                buf.clear();
                if buf.capacity() < sub_count {
                    buf.reserve(sub_count - buf.capacity());
                }
                buf
            }
            None => Vec::with_capacity(sub_count),
        };
        let mut dirty_defs = Vec::new();
        let mut immediate_ledgers: Vec<(TabletId, Arc<RetryLedger>)> = Vec::new();
        let mut max_wait_lsn = 0u64;
        let start_lsn = self.next_reserved_node_lsn;
        let predicted_end_lsn = start_lsn.saturating_add(sub_count.saturating_sub(1) as u64);

        let mut pre_iter = preverified.into_iter();
        let sorted_tablets = sub_count >= 4
            && batch
                .sub_batches
                .windows(2)
                .all(|w| w[0].tablet_id < w[1].tablet_id);
        let mut sorted_iter = sorted_tablets.then(|| self.tablets.iter().peekable());
        let mut pending_cursor = 0usize;
        for (idx, sub) in batch.sub_batches.iter_mut().enumerate() {
            let pre = pre_iter.next().flatten();
            let starts = start_timestamps_per_sub
                .get(idx)
                .map_or(&[][..], Vec::as_slice);
            if !starts.is_empty() && starts.len() != sub.samples.len() {
                tentative_results.push((
                    Err(ContractError::InvalidArgument(
                        "sub-batch start_timestamps length does not match samples length",
                    )),
                    false,
                    None,
                ));
                continue;
            }
            let tid = sub.tablet_id;
            let node_lsn = start_lsn.saturating_add(wal_records.len() as u64);
            let live_opt = if let Some(iter) = sorted_iter.as_mut() {
                while iter.peek().is_some_and(|(&t, _)| t < tid) {
                    let _ = iter.next();
                }
                if iter.peek().is_some_and(|(&t, _)| t == tid) {
                    iter.next().map(|(_, live)| live)
                } else {
                    None
                }
            } else {
                self.tablets.get(&tid)
            };
            match live_opt {
                Some(live) => {
                    let (was_vacant, prev_lsn, base_staging_len, base_retry_len, slot) =
                        if sorted_tablets {
                            self.pending_tablets
                                .prepare_slot_sorted(&mut pending_cursor, tid, live)
                        } else {
                            self.pending_tablets.prepare_slot_unsorted(tid, live)
                        };
                    dirty_defs.clear();
                    match Self::stage_primary_sub_batch(
                        now_ms,
                        &mut slot.1,
                        live,
                        node_lsn,
                        sub,
                        starts,
                        pre,
                        &mut dirty_defs,
                    ) {
                        Ok((ack, Some(wal_rec))) => {
                            slot.0 = predicted_end_lsn;
                            let delta = Self::extract_pending_delta(
                                &mut slot.1,
                                base_staging_len,
                                base_retry_len,
                                std::mem::take(&mut dirty_defs),
                            );
                            if !sorted_tablets {
                                if let Some((_, existing)) =
                                    deltas.iter_mut().rev().find(|(t, _)| *t == tid)
                                {
                                    existing.merge_from(delta);
                                } else {
                                    deltas.push((tid, delta));
                                }
                            } else {
                                deltas.push((tid, delta));
                            }
                            let wal_idx = wal_records.len();
                            wal_records.push(wal_rec);
                            tentative_results.push((Ok(ack), true, Some(wal_idx)));
                        }
                        Ok((ack, None)) => {
                            if was_vacant {
                                if let Some(ledger) = self.pending_tablets.deactivate_slot(tid) {
                                    immediate_ledgers.push((tid, ledger));
                                }
                            }
                            let needs_wal = ack.receipt.tablet_seq > live.fence.durable_seq;
                            if needs_wal {
                                max_wait_lsn = max_wait_lsn.max(prev_lsn);
                            }
                            tentative_results.push((Ok(ack), needs_wal, None));
                        }
                        Err(e) => {
                            if was_vacant {
                                if let Some(ledger) = self.pending_tablets.deactivate_slot(tid) {
                                    immediate_ledgers.push((tid, ledger));
                                }
                            }
                            tentative_results.push((Err(e), false, None));
                        }
                    }
                }
                None => {
                    tentative_results.push((Err(ContractError::UnknownTablet(tid)), false, None))
                }
            }
        }

        if wal_records.is_empty() {
            if max_wait_lsn > 0 {
                self.inflight_wal_flushes += 1;
                return PreparedWriteBatch::Pending {
                    flush: PreparedWalFlush::wait_only(
                        Arc::clone(&self.fs),
                        Arc::clone(&self.wal),
                        Arc::clone(&self.poisoned_flag),
                        max_wait_lsn,
                    ),
                    tentative_results,
                    wal_sync_ops: 0,
                };
            }
            for (tid, mut ledger) in immediate_ledgers {
                if self.pending_tablets.contains_key(&tid) {
                    continue;
                }
                if let Some(live) = self.tablets.get_mut(&tid) {
                    std::mem::swap(&mut live.retry_ledger, &mut ledger);
                    drop(ledger);
                    live.flush_fast_indexes();
                }
            }
            return PreparedWriteBatch::Immediate(
                NodeWriteOutcome {
                    results: tentative_results.into_iter().map(|(r, _, _)| r).collect(),
                    wal_sync_ops: 0,
                },
                vec![None; sub_count],
            );
        }

        let end_lsn = start_lsn.saturating_add(wal_records.len() as u64 - 1);
        if end_lsn != predicted_end_lsn {
            for &(tid, _) in &deltas {
                if let Some((slot_lsn, _)) = self.pending_tablets.get_mut(&tid) {
                    *slot_lsn = end_lsn;
                }
            }
        }
        self.pending_wal_queue.push_back(PendingWalBatch {
            end_lsn,
            deltas: PendingDeltas(deltas),
            count_as_sync: true,
        });
        self.next_reserved_node_lsn = end_lsn.saturating_add(1);
        self.inflight_wal_flushes += 1;
        PreparedWriteBatch::Pending {
            flush: PreparedWalFlush::new(
                Arc::clone(&self.fs),
                Arc::clone(&self.wal),
                Arc::clone(&self.poisoned_flag),
                start_lsn,
                end_lsn,
                wal_records,
            )
            .with_deferred_batch(batch),
            tentative_results,
            wal_sync_ops: 1,
        }
    }

    /// Finalizes a `PreparedWriteBatch::Pending` after `flush_durable_for_replicate()` completes.
    pub fn finish_prepared_write_batch(
        &mut self,
        tentative_results: Vec<(Result<TabletWriteDurableAck>, bool, Option<usize>)>,
        wal_sync_ops: u64,
        flush_result: Result<(WalFlushMeta, Vec<Option<ReplicateSubBatchPayload>>)>,
    ) -> (NodeWriteOutcome, Vec<Option<ReplicateSubBatchPayload>>) {
        let sub_count = tentative_results.len();
        // A later flush may have poisoned the pool before we regained the lock.
        // Reuse the failure path so only previously durable receipts survive.
        let flush_result =
            flush_result.and_then(|synced| self.check_not_poisoned().map(|()| synced));
        match flush_result {
            Ok((meta, mut extracted)) => {
                self.publish_wal_up_to(&meta);
                let direct_map = tentative_results.len() == extracted.len()
                    && tentative_results
                        .iter()
                        .enumerate()
                        .all(|(i, (_, _, wal_idx))| *wal_idx == Some(i));
                if direct_map {
                    let results = tentative_results
                        .into_iter()
                        .map(|(res, _, _)| res)
                        .collect();
                    return (
                        NodeWriteOutcome {
                            results,
                            wal_sync_ops,
                        },
                        extracted,
                    );
                }
                let mut replicate_payloads = Vec::with_capacity(sub_count);
                let mut results = Vec::with_capacity(sub_count);
                for (res, _, wal_idx) in tentative_results {
                    results.push(res);
                    let payload = wal_idx.and_then(|i| extracted.get_mut(i).and_then(Option::take));
                    replicate_payloads.push(payload);
                }
                (
                    NodeWriteOutcome {
                        results,
                        wal_sync_ops,
                    },
                    replicate_payloads,
                )
            }
            Err(io_err) => {
                self.poison_on_wal_error();
                let results = tentative_results
                    .into_iter()
                    .map(|(res, needed_wal, _)| if needed_wal { Err(io_err.clone()) } else { res })
                    .collect();
                (
                    NodeWriteOutcome {
                        results,
                        wal_sync_ops: 0,
                    },
                    vec![None; sub_count],
                )
            }
        }
    }

    /// Submits a node write batch and returns the durable `SeriesDef`s and `TimedSample`s moved out
    /// of each non-deduplicated WAL record so callers can forward them to secondaries without cloning.
    pub fn submit_node_write_batch_for_replicate(
        &mut self,
        batch: NodeWriteBatch,
        start_timestamps_per_sub: &[Vec<i64>],
    ) -> (NodeWriteOutcome, Vec<Option<ReplicateSubBatchPayload>>) {
        match self.prepare_node_write_batch_for_replicate(batch, start_timestamps_per_sub) {
            PreparedWriteBatch::Immediate(outcome, payloads) => (outcome, payloads),
            PreparedWriteBatch::Pending {
                flush,
                tentative_results,
                wal_sync_ops,
            } => {
                let flush_result = flush.flush_durable_for_replicate();
                self.finish_prepared_write_batch(tentative_results, wal_sync_ops, flush_result)
            }
        }
    }

    /// Executes a Spec §5.4 / V2 / V3 window-pruned query across L1+ parts, L0 multi-scope parts,
    /// and memory staging for `(tablet_id, scope_id, watermark, query_window)` enforcing `max_series_quota`
    /// ONLY on series that actually have visible samples inside `query_window`!
    pub fn query_scope_window_with_quota(
        &self,
        tablet_id: TabletId,
        scope_id: ScopeId,
        watermark: ReadWatermark,
        query_window: TimeRange,
        max_series_quota: usize,
    ) -> std::result::Result<WindowQueryOutcome, WindowQueryError> {
        let state = self
            .tablets
            .get(&tablet_id)
            .ok_or(ContractError::UnknownTablet(tablet_id))?;
        let effective_wm = ReadWatermark::new(
            watermark.epoch,
            watermark.committed_seq.min(state.fence.committed_seq),
        );
        if matches!(
            state.fence.role,
            TabletRole::FencedIsolate | TabletRole::Learner | TabletRole::RetainedSource
        ) {
            return Ok(WindowQueryOutcome {
                active_series_in_window: 0,
                touched_parts: 0,
                decoded_pages: 0,
                series_samples: BTreeMap::new(),
            });
        }

        let mut merged_lww: BTreeMap<(SeriesId, i64), TimedSample> = BTreeMap::new();
        let mut active_sids = roaring::RoaringTreemap::new();
        let mut touched_parts = 0usize;
        let mut decoded_pages = 0usize;

        // 1) Scan L1+ single-scope parts belonging to `scope_id` that overlap `query_window`.
        for l1_meta in state.l1_parts.values() {
            if l1_meta.scope_id != scope_id
                || l1_meta.sample_count == 0
                || l1_meta.time_window.intersect(query_window).is_none()
            {
                continue;
            }
            let path = self.root.join(l1_part_filename(l1_meta.part_id));
            let file = self.fs.open(&path, Open::READ).map_err(|e| {
                ContractError::StorageIo(format!("open L1 {}: {e}", path.display()))
            })?;
            let reader = L1PartReader::open(file)?;
            let sub = reader.query_window(effective_wm, query_window, max_series_quota)?;
            touched_parts += sub.touched_parts;
            decoded_pages += sub.decoded_pages;
            for (sid, rows) in sub.series_samples {
                active_sids.insert(sid.0);
                if active_sids.len() as usize > max_series_quota {
                    return Err(WindowQueryError::SeriesQuotaExceeded {
                        scope_id,
                        query_window,
                        active_series: active_sids.len() as usize,
                        max_series_quota,
                    });
                }
                for s in rows {
                    upsert_lww(&mut merged_lww, s);
                }
            }
        }

        // 2) Scan L0 multi-scope parts strictly via zero-cross-tenant `query_scope_window`.
        for (&l0_id, meta) in state.l0_parts.iter() {
            // These bounds came from the writer or were checked at recovery.
            // Avoid loading a section index just to discard a time miss.
            if meta
                .section_for_scope(scope_id)
                .filter(|section| section.sample_count > 0)
                .and_then(|section| section.section_time_range.intersect(query_window))
                .is_none()
            {
                continue;
            }
            let path = self.root.join(l0_part_filename(l0_id));
            let file = self.fs.open(&path, Open::READ).map_err(|e| {
                ContractError::StorageIo(format!("open L0 {}: {e}", path.display()))
            })?;
            let reader = L0PartReader::open(file)?;
            let sub = reader.query_scope_window(
                scope_id,
                effective_wm,
                query_window,
                max_series_quota,
            )?;
            touched_parts += sub.touched_parts;
            decoded_pages += sub.decoded_pages;
            for (sid, rows) in sub.series_samples {
                active_sids.insert(sid.0);
                if active_sids.len() as usize > max_series_quota {
                    return Err(WindowQueryError::SeriesQuotaExceeded {
                        scope_id,
                        query_window,
                        active_series: active_sids.len() as usize,
                        max_series_quota,
                    });
                }
                for s in rows {
                    upsert_lww(&mut merged_lww, s);
                }
            }
        }

        // 3) Scan in-memory uncheckpointed staging rows.
        for (s_scope, s) in state
            .staging_samples
            .iter()
            .take(state.committed_staging_len())
        {
            if *s_scope == scope_id
                && s.timestamp_ms >= query_window.min_ts
                && s.timestamp_ms <= query_window.max_ts
                && s.origin.is_visible_at(effective_wm)
            {
                active_sids.insert(s.series_id.0);
                if active_sids.len() as usize > max_series_quota {
                    return Err(WindowQueryError::SeriesQuotaExceeded {
                        scope_id,
                        query_window,
                        active_series: active_sids.len() as usize,
                        max_series_quota,
                    });
                }
                upsert_lww(&mut merged_lww, s.into_owned());
            }
        }

        let mut series_samples: BTreeMap<SeriesId, Vec<TimedSample>> = BTreeMap::new();
        for ((sid, _), sample) in merged_lww {
            series_samples.entry(sid).or_default().push(sample);
        }

        Ok(WindowQueryOutcome {
            active_series_in_window: series_samples.len(),
            touched_parts,
            decoded_pages,
            series_samples,
        })
    }

    /// Splits and merges multiple `HWTBL0P1` L0 files of `tablet_id` into per-scope `HWPART01` L1 files
    /// and atomically publishes `HWTBMAN1` before unlinking the input L0 files (§5.1 / §5.5).
    pub fn compact_l0_batch_to_l1(
        &mut self,
        tablet_id: TabletId,
        l0_part_ids: &[u64],
    ) -> Result<Vec<SingleScopePartMeta>> {
        self.check_exclusive_storage()?;
        if l0_part_ids.is_empty() {
            return Err(ContractError::InvalidArgument(
                "compact_l0_batch_to_l1 requires at least one l0_part_id",
            ));
        }
        let state = self
            .tablets
            .get(&tablet_id)
            .ok_or(ContractError::UnknownTablet(tablet_id))?;

        let selected: BTreeSet<_> = l0_part_ids.iter().copied().collect();
        if selected.len() != l0_part_ids.len() {
            return Err(ContractError::InvalidArgument("duplicate l0_part_id"));
        }
        let mut l0_paths = Vec::with_capacity(l0_part_ids.len());
        let mut any_straddles_commit = false;
        let committed_wm =
            ReadWatermark::new(state.fence.installed_epoch, state.fence.committed_seq);
        for &id in l0_part_ids {
            let meta = state
                .l0_parts
                .get(&id)
                .ok_or(ContractError::InvalidArgument("unknown l0_part_id"))?;
            if state.l0_parts.range(..id).any(|(older, part)| {
                !selected.contains(older) && crate::compaction::l0_may_tie(part, meta)
            }) {
                return Err(ContractError::InvalidArgument(
                    "L0 split would change precedence over an earlier file",
                ));
            }
            if meta
                .sections
                .iter()
                .any(|s| !s.is_fully_visible_at(committed_wm))
            {
                any_straddles_commit = true;
            }
            l0_paths.push(self.root.join(l0_part_filename(id)));
        }

        let mut staged_next_part_id = self.next_part_id;
        let outputs = match split_l0_parts_to_l1(
            self.fs.as_ref(),
            &self.root,
            tablet_id,
            &l0_paths,
            &mut staged_next_part_id,
            any_straddles_commit.then_some(committed_wm),
            self.config.zstd_level,
        ) {
            Ok(o) => o,
            Err(e) => {
                if matches!(e, ContractError::StorageIo(_)) {
                    self.set_poisoned();
                }
                return Err(e);
            }
        };

        let mut staged_tablets = self.tablets.clone();
        let st = staged_tablets
            .get_mut(&tablet_id)
            .ok_or(ContractError::UnknownTablet(tablet_id))?;
        for &id in l0_part_ids {
            Arc::make_mut(&mut st.l0_parts).remove(&id);
        }
        let mut new_paths = Vec::with_capacity(outputs.len());
        let mut out_metas = Vec::with_capacity(outputs.len());
        for (path, meta) in outputs {
            new_paths.push(path);
            Arc::make_mut(&mut st.l1_parts).insert(meta.part_id, meta.clone());
            out_metas.push(meta);
        }

        self.publish_manifest_with_files(
            staged_tablets,
            None,
            staged_next_part_id,
            &new_paths,
            &l0_paths,
            &[],
        )?;
        Ok(out_metas)
    }

    /// Evaluates and executes adaptive union compaction (`Merge`, `HoldSeparate`, or `2^k` `HashSplit`)
    /// on candidate L1+ parts of `(tablet_id, scope_id)`, publishing `HWTBMAN1` atomically (§5.3 / §5.5).
    pub fn compact_l1_parts(
        &mut self,
        tablet_id: TabletId,
        candidate_part_ids: &[u64],
        mean_window_active_series_w: u64,
        policy: CompactionPolicy,
    ) -> Result<CompactionExecution> {
        self.check_exclusive_storage()?;
        if candidate_part_ids.is_empty() {
            return Err(ContractError::InvalidArgument(
                "compact_l1_parts requires at least one candidate part_id",
            ));
        }
        let state = self
            .tablets
            .get(&tablet_id)
            .ok_or(ContractError::UnknownTablet(tablet_id))?;

        let mut candidates = Vec::with_capacity(candidate_part_ids.len());
        for &id in candidate_part_ids {
            let meta = state
                .l1_parts
                .get(&id)
                .ok_or(ContractError::InvalidArgument(
                    "unknown L1 candidate part_id",
                ))?;
            candidates.push((self.root.join(l1_part_filename(id)), meta.clone()));
        }

        let mut staged_next_part_id = self.next_part_id;
        let exec = match execute_l1_compaction_with_writer(
            self.fs.as_ref(),
            &self.root,
            &candidates,
            mean_window_active_series_w,
            policy,
            &mut staged_next_part_id,
            Some(&state.l1_parts),
            self.config.zstd_level,
            |path, params, rows, exemplars| {
                write_l1_part_file_with_exemplars(self.fs.as_ref(), path, params, rows, exemplars)
            },
        ) {
            Ok(res) => res,
            Err(e) => {
                if matches!(e, ContractError::StorageIo(_)) {
                    self.set_poisoned();
                }
                return Err(e);
            }
        };

        match &exec {
            CompactionExecution::HeldSeparate { .. } => Ok(exec),
            CompactionExecution::Merged { output, .. } => {
                let mut staged_tablets = self.tablets.clone();
                let st = staged_tablets
                    .get_mut(&tablet_id)
                    .ok_or(ContractError::UnknownTablet(tablet_id))?;
                for &id in candidate_part_ids {
                    Arc::make_mut(&mut st.l1_parts).remove(&id);
                }
                Arc::make_mut(&mut st.l1_parts).insert(output.1.part_id, output.1.clone());
                let old_paths: Vec<PathBuf> = candidates.into_iter().map(|(p, _)| p).collect();
                let new_paths = vec![output.0.clone()];
                self.publish_manifest_with_files(
                    staged_tablets,
                    None,
                    staged_next_part_id,
                    &new_paths,
                    &old_paths,
                    &[],
                )?;
                Ok(exec)
            }
            CompactionExecution::HashSplit { outputs, .. } => {
                let mut staged_tablets = self.tablets.clone();
                let st = staged_tablets
                    .get_mut(&tablet_id)
                    .ok_or(ContractError::UnknownTablet(tablet_id))?;
                for &id in candidate_part_ids {
                    Arc::make_mut(&mut st.l1_parts).remove(&id);
                }
                let mut new_paths = Vec::with_capacity(outputs.len());
                for (p, m) in outputs {
                    new_paths.push(p.clone());
                    Arc::make_mut(&mut st.l1_parts).insert(m.part_id, m.clone());
                }
                let old_paths: Vec<PathBuf> = candidates.into_iter().map(|(p, _)| p).collect();
                self.publish_manifest_with_files(
                    staged_tablets,
                    None,
                    staged_next_part_id,
                    &new_paths,
                    &old_paths,
                    &[],
                )?;
                Ok(exec)
            }
        }
    }

    /// Plans and executes one highest-priority §5.5 background compaction step for `tablet_id`.
    pub fn step_auto_compaction(
        &mut self,
        tablet_id: TabletId,
        policy_override: Option<CompactionPolicy>,
    ) -> Result<Option<CompactionTask>> {
        self.check_not_poisoned()?;
        let state = self
            .tablets
            .get(&tablet_id)
            .ok_or(ContractError::UnknownTablet(tablet_id))?;
        let l0_vec: Vec<L0PartMeta> = state.l0_parts.values().cloned().collect();
        let l1_vec: Vec<SingleScopePartMeta> = state.l1_parts.values().cloned().collect();

        let Some(task) = plan_next_compaction(
            &l0_vec,
            &l1_vec,
            &self.tier_classifier,
            policy_override,
            self.config.planner_config,
        )?
        else {
            return Ok(None);
        };

        match &task {
            CompactionTask::OversizedSplit {
                scope_id, part_id, ..
            } => {
                let policy = policy_override
                    .unwrap_or_else(|| self.tier_classifier.policy_for_scope(*scope_id));
                let w = self
                    .tier_classifier
                    .mean_window_active_series_w(*scope_id)
                    .unwrap_or(policy.s_max.max(1));
                self.compact_l1_parts(tablet_id, &[*part_id], w, policy)?;
            }
            CompactionTask::SplitL0ToL1 { l0_part_ids } => {
                self.compact_l0_batch_to_l1(tablet_id, l0_part_ids)?;
            }
            CompactionTask::PartCountPressureMerge {
                scope_id,
                candidate_part_ids,
            }
            | CompactionTask::RegularUnionMerge {
                scope_id,
                candidate_part_ids,
            } => {
                let policy = policy_override
                    .unwrap_or_else(|| self.tier_classifier.policy_for_scope(*scope_id));
                let scope_parts: Vec<&SingleScopePartMeta> = state
                    .l1_parts
                    .values()
                    .filter(|m| m.scope_id == *scope_id)
                    .collect();
                let (w, policy) = crate::compaction::resolve_merge_budget(
                    &self.tier_classifier,
                    *scope_id,
                    policy,
                    &scope_parts,
                    None,
                    false,
                );
                self.compact_l1_parts(tablet_id, candidate_part_ids, w, policy)?;
            }
        }
        Ok(Some(task))
    }

    fn restore_allocated_definition(
        allocator: &mut Option<Arc<PrimarySeriesAllocator>>,
        _directory: &ReplicaSeriesDirectory,
        definition: &SeriesDef,
    ) -> Result<()> {
        if let Some(allocator) = allocator {
            if allocator.needs_restore(definition)? {
                Arc::make_mut(allocator).restore_existing_ref(definition)?;
            }
        }
        Ok(())
    }

    fn verify_sample_id(
        directory: &ReplicaSeriesDirectory,
        scope: ScopeId,
        series: SeriesId,
        installed: &mut &[SeriesDef],
    ) -> Result<()> {
        // Only pass definitions already validated and installed in this
        // candidate directory. A retry supplies none. Existing IDs can
        // precede new ones, so only consume a definition on an exact match.
        if installed
            .first()
            .is_some_and(|def| def.scope_id == scope && def.series_id == series)
        {
            *installed = &installed[1..];
            return Ok(());
        }
        #[cfg(test)]
        tests::SAMPLE_DIRECTORY_LOOKUPS.set(tests::SAMPLE_DIRECTORY_LOOKUPS.get() + 1);
        directory.verify_known_series(scope, series)
    }

    #[allow(clippy::too_many_arguments)]
    fn stage_primary_sub_batch(
        now_ms: MonoMillis,
        state: &mut PendingTabletState,
        live: &DiskTabletState,
        node_lsn: u64,
        sub: &mut TabletWriteSubBatch,
        starts: &[i64],
        preverified: Option<PreVerifiedPrimaryFloats>,
        dirty_out: &mut Vec<StagedDefinitions>,
    ) -> Result<(TabletWriteDurableAck, Option<PreparedWalRecord>)> {
        if !starts.is_empty() && starts.len() != sub.samples.len() {
            return Err(ContractError::InvalidArgument(
                "sub-batch start_timestamps length does not match samples length",
            ));
        }
        {
            let fence = state.fence_ref(live);
            fence.check_epoch(sub.epoch)?;
            if fence.role != TabletRole::Primary || sub.epoch != fence.installed_epoch {
                return Err(ContractError::RoleMismatch {
                    tablet_id: sub.tablet_id,
                    expected: "Primary",
                    actual: fence.role.as_str(),
                });
            }
        }
        let ledger_key = RetryLedgerKey::new(sub.scope_id, sub.sub_batch_id);
        if let LedgerLookup::DuplicateHit(receipt) =
            state.check_staged_retry(live, ledger_key, &sub.payload_sha256, now_ms)?
        {
            return Ok((
                TabletWriteDurableAck {
                    tablet_id: sub.tablet_id,
                    receipt,
                    deduplicated_from_ledger: true,
                },
                None,
            ));
        }

        if let Some(pre) = preverified {
            let strictly_sorted = pre.rows.windows(2).all(|w| w[0].0 < w[1].0);
            if sub.series_defs.is_empty()
                && sub.exemplars.is_empty()
                && starts.is_empty()
                && sub.samples.is_empty()
                && strictly_sorted
                && (staging::MIN_FLOAT_BATCH..=staging::STAGING_CHUNK_CAP).contains(&pre.rows.len())
            {
                crate::wal::check_item_count(pre.rows.len())?;
                let fast_verified = pre.dir_gen == live.directory_reset_gen
                    && state.slow.as_ref().is_none_or(|s| s.directory.is_none());
                if !fast_verified {
                    let mut verifier = state.directory(live).known_series_verifier(sub.scope_id);
                    for &(sid, _) in &pre.rows {
                        #[cfg(test)]
                        tests::SAMPLE_DIRECTORY_LOOKUPS
                            .set(tests::SAMPLE_DIRECTORY_LOOKUPS.get() + 1);
                        verifier.verify(sid)?;
                    }
                }
                let next_seq = state.durable_seq.checked_next()?;
                state.advance_primary_durable_seq_fast(live, sub.epoch, next_seq)?;
                let receipt = SubBatchReceipt {
                    epoch: sub.epoch,
                    tablet_seq: next_seq,
                };
                state.record_staged_primary_retry(
                    live,
                    ledger_key,
                    sub.payload_sha256,
                    receipt,
                    now_ms,
                )?;
                let header = staging::FloatHeader::new(
                    sub.scope_id,
                    pre.timestamp_ms,
                    0,
                    OriginSeq::new(sub.epoch, next_seq, 0),
                );
                let chunk = state
                    .append_staging_float_rows(
                        next_seq,
                        header,
                        pre.rows,
                        pre.timestamp_ms,
                        pre.timestamp_ms,
                    )?
                    .expect("compact primary floats fit in one staging chunk");
                return Ok((
                    TabletWriteDurableAck {
                        tablet_id: sub.tablet_id,
                        receipt,
                        deduplicated_from_ledger: false,
                    },
                    Some(PreparedWalRecord::CompactPrimaryFloats {
                        tablet_id: sub.tablet_id,
                        epoch: sub.epoch,
                        tablet_seq: next_seq,
                        scope_id: sub.scope_id,
                        recorded_at: now_ms,
                        sub_batch_id: sub.sub_batch_id,
                        payload_sha256: sub.payload_sha256,
                        chunk,
                    }),
                ));
            }
            sub.samples.extend(pre.rows.into_iter().map(|(sid, v)| {
                (
                    sid,
                    pre.timestamp_ms,
                    hourwing_tablet_contract::SampleValue::Float(v),
                )
            }));
        }

        crate::wal::check_item_count(sub.series_defs.len())?;
        crate::wal::check_item_count(sub.samples.len())?;
        crate::wal::check_item_count(sub.exemplars.len())?;
        // A receipt lookup may omit the payload. A new sequence must remain
        // replicable even if the primary changes epoch before the first ACK.
        if sub.samples.is_empty() && sub.exemplars.is_empty() {
            return Err(ContractError::InvalidArgument(
                "a new primary write requires at least one sample or exemplar",
            ));
        }
        let next_seq = state.durable_seq.checked_next()?;

        // Fast path: steady-state homogeneous float write with no new definitions, exemplars,
        // or start timestamps avoids allocating a transient `Vec<TimedSample>` under the pool lock.
        let sample_count = sub.samples.len();
        if sub.series_defs.is_empty()
            && sub.exemplars.is_empty()
            && starts.is_empty()
            && (staging::MIN_FLOAT_BATCH..=staging::STAGING_CHUNK_CAP).contains(&sample_count)
        {
            let mut verifier = state.directory(live).known_series_verifier(sub.scope_id);
            let first_ts = sub.samples[0].1;
            let mut floats = Vec::with_capacity(sample_count);
            let mut prev_sid_raw = 0u64;
            let mut homogeneous = true;
            for (sid, ts, val) in &sub.samples {
                #[cfg(test)]
                tests::SAMPLE_DIRECTORY_LOOKUPS.set(tests::SAMPLE_DIRECTORY_LOOKUPS.get() + 1);
                verifier.verify(*sid)?;
                if *ts == first_ts && sid.0 > prev_sid_raw {
                    if let hourwing_tablet_contract::SampleValue::Float(v) = *val {
                        prev_sid_raw = sid.0;
                        floats.push((*sid, v));
                        continue;
                    }
                }
                crate::codec::check_stored_value(val)?;
                homogeneous = false;
                break;
            }
            let mut prev_sid: Option<SeriesId> =
                (prev_sid_raw != 0).then_some(SeriesId(prev_sid_raw));
            if homogeneous {
                state.advance_primary_durable_seq_fast(live, sub.epoch, next_seq)?;
                let receipt = SubBatchReceipt {
                    epoch: sub.epoch,
                    tablet_seq: next_seq,
                };
                state.record_staged_primary_retry(
                    live,
                    ledger_key,
                    sub.payload_sha256,
                    receipt,
                    now_ms,
                )?;
                let header = staging::FloatHeader::new(
                    sub.scope_id,
                    first_ts,
                    0,
                    OriginSeq::new(sub.epoch, next_seq, 0),
                );
                let chunk = state
                    .append_staging_float_rows(next_seq, header, floats, first_ts, first_ts)?
                    .expect("compact primary floats fit in one staging chunk");
                return Ok((
                    TabletWriteDurableAck {
                        tablet_id: sub.tablet_id,
                        receipt,
                        deduplicated_from_ledger: false,
                    },
                    Some(PreparedWalRecord::CompactPrimaryFloats {
                        tablet_id: sub.tablet_id,
                        epoch: sub.epoch,
                        tablet_seq: next_seq,
                        scope_id: sub.scope_id,
                        recorded_at: now_ms,
                        sub_batch_id: sub.sub_batch_id,
                        payload_sha256: sub.payload_sha256,
                        chunk,
                    }),
                ));
            }
            // Fallback: reconstruct full `TimedSample`s from already-validated prefix + remaining items.
            let validated_prefix = floats.len();
            let mut timed_samples: Vec<TimedSample> = Vec::with_capacity(sample_count);
            let mut lo = i64::MAX;
            let mut hi = i64::MIN;
            for (sid, v) in floats {
                lo = lo.min(first_ts);
                hi = hi.max(first_ts);
                timed_samples.push(TimedSample {
                    series_id: sid,
                    timestamp_ms: first_ts,
                    start_timestamp_ms: 0,
                    value: hourwing_tablet_contract::SampleValue::Float(v),
                    origin: OriginSeq::new(sub.epoch, next_seq, 0),
                });
            }
            let mut ordinals: Option<SubBatchOrdinals> = None;
            let mut is_first_fallback = true;
            for (sid, ts, val) in std::mem::take(&mut sub.samples)
                .into_iter()
                .skip(validated_prefix)
            {
                if is_first_fallback {
                    is_first_fallback = false;
                } else {
                    #[cfg(test)]
                    tests::SAMPLE_DIRECTORY_LOOKUPS.set(tests::SAMPLE_DIRECTORY_LOOKUPS.get() + 1);
                    verifier.verify(sid)?;
                    crate::codec::check_stored_value(&val)?;
                }
                let ordinal = if let Some(counts) = ordinals.as_mut() {
                    counts.assign(sid, ts)
                } else if prev_sid.is_some_and(|prev| prev >= sid) {
                    let mut counts = SubBatchOrdinals::with_capacity(sample_count);
                    for prior in &timed_samples {
                        counts.assign(prior.series_id, prior.timestamp_ms);
                    }
                    let ord = counts.assign(sid, ts);
                    ordinals = Some(counts);
                    ord
                } else {
                    prev_sid = Some(sid);
                    0
                };
                lo = lo.min(ts);
                hi = hi.max(ts);
                timed_samples.push(TimedSample {
                    series_id: sid,
                    timestamp_ms: ts,
                    start_timestamp_ms: 0,
                    value: val,
                    origin: OriginSeq::new(sub.epoch, next_seq, ordinal),
                });
            }
            state.advance_primary_durable_seq_fast(live, sub.epoch, next_seq)?;
            let receipt = SubBatchReceipt {
                epoch: sub.epoch,
                tablet_seq: next_seq,
            };
            state.record_staged_primary_retry(
                live,
                ledger_key,
                sub.payload_sha256,
                receipt,
                now_ms,
            )?;
            state.append_staging_full_rows(sub.scope_id, next_seq, &timed_samples, lo, hi)?;
            let wal_payload = WalRecordPayload::PrimaryWrite {
                recorded_at: now_ms,
                sub_batch_id: sub.sub_batch_id,
                payload_sha256: sub.payload_sha256,
                series_defs: Vec::new(),
                samples: timed_samples,
                exemplars: Vec::new(),
            };
            return Ok((
                TabletWriteDurableAck {
                    tablet_id: sub.tablet_id,
                    receipt,
                    deduplicated_from_ledger: false,
                },
                Some(PreparedWalRecord::Full(
                    sub.tablet_id,
                    sub.epoch,
                    next_seq,
                    sub.scope_id,
                    wal_payload,
                )),
            ));
        }

        let mut candidate_dir: Option<Arc<ReplicaSeriesDirectory>> = None;
        let mut candidate_alloc: Option<Option<Arc<PrimarySeriesAllocator>>> = None;
        let mut slot_updates = Vec::with_capacity(sub.series_defs.len());
        let mut updated_defs = Vec::with_capacity(sub.series_defs.len());
        let mut dirty_ids = Vec::new();
        if !sub.series_defs.is_empty() {
            let dir = candidate_dir.insert(state.directory_arc(live));
            let alloc = candidate_alloc.insert(state.allocator_opt(live));
            for mut def in std::mem::take(&mut sub.series_defs) {
                if def.scope_id != sub.scope_id {
                    return Err(ContractError::CrossScopePartViolation(
                        "SeriesDef scope_id mismatches sub-batch scope_id",
                    ));
                }
                def.first_origin = OriginSeq::new(sub.epoch, next_seq, 0);
                let change = dir.apply_wal_definition(&def, alloc.as_mut())?;
                if change.changed() {
                    dirty_ids.push(def.series_id);
                }
                slot_updates.push((def.series_id.slot(), def.series_id.local()));
                updated_defs.push(def);
            }
        }

        let verify_dir: &ReplicaSeriesDirectory = candidate_dir
            .as_deref()
            .unwrap_or_else(|| state.directory(live));
        let mut timed_samples: Vec<TimedSample> = Vec::with_capacity(sample_count);
        // Strictly increasing IDs guarantee every (series, timestamp) occurs once.
        // Detect order inline in the single pass and fall back lazily only if needed.
        let mut ordinals: Option<SubBatchOrdinals> = None;
        let mut prev_sid: Option<SeriesId> = None;
        let mut installed = updated_defs.as_slice();
        let first_ts = sub.samples.first().map_or(0, |s| s.1);
        let first_start = starts.first().copied().unwrap_or(0);
        let try_compact = sample_count >= staging::MIN_FLOAT_BATCH;
        let mut compact_floats: Option<Vec<staging::FloatRow>> =
            try_compact.then(|| Vec::with_capacity(sample_count));
        let mut lo = i64::MAX;
        let mut hi = i64::MIN;
        for (row, (sid, ts, val)) in std::mem::take(&mut sub.samples).into_iter().enumerate() {
            Self::verify_sample_id(verify_dir, sub.scope_id, sid, &mut installed)?;
            crate::codec::check_stored_value(&val)?;
            let ordinal = if let Some(counts) = ordinals.as_mut() {
                counts.assign(sid, ts)
            } else if prev_sid.is_some_and(|prev| prev >= sid) {
                compact_floats = None;
                let mut counts = SubBatchOrdinals::with_capacity(sample_count);
                for prior in &timed_samples {
                    counts.assign(prior.series_id, prior.timestamp_ms);
                }
                let ord = counts.assign(sid, ts);
                ordinals = Some(counts);
                ord
            } else {
                prev_sid = Some(sid);
                0
            };
            let start_timestamp_ms = starts.get(row).copied().unwrap_or(0);
            lo = lo.min(ts);
            hi = hi.max(ts);
            if let Some(floats) = compact_floats.as_mut() {
                if ts == first_ts && start_timestamp_ms == first_start {
                    if let hourwing_tablet_contract::SampleValue::Float(v) = val {
                        floats.push((sid, v));
                    } else {
                        compact_floats = None;
                    }
                } else {
                    compact_floats = None;
                }
            }
            timed_samples.push(TimedSample {
                series_id: sid,
                timestamp_ms: ts,
                start_timestamp_ms,
                value: val,
                origin: OriginSeq::new(sub.epoch, next_seq, ordinal),
            });
        }

        let mut timed_exemplars = Vec::with_capacity(sub.exemplars.len());
        for (idx, ex) in std::mem::take(&mut sub.exemplars).into_iter().enumerate() {
            verify_dir.verify_known_series(sub.scope_id, ex.series_id)?;
            validate_exemplar_labels(&ex.labels)?;
            let ordinal = u32::try_from(idx)
                .map_err(|_| ContractError::InvalidArgument("exemplar ordinal overflow"))?;
            timed_exemplars.push(TimedExemplar {
                series_id: ex.series_id,
                timestamp_ms: ex.timestamp_ms,
                value: ex.value,
                labels: ex.labels,
                origin: OriginSeq::new(sub.epoch, next_seq, ordinal),
            });
        }

        if slot_updates.is_empty() {
            state.advance_primary_durable_seq_fast(live, sub.epoch, next_seq)?;
        } else {
            state
                .fence_mut(live)?
                .record_durable_write(sub.epoch, next_seq, &slot_updates)?;
            state.durable_seq = next_seq;
        }
        let receipt = SubBatchReceipt {
            epoch: sub.epoch,
            tablet_seq: next_seq,
        };
        state.record_staged_primary_retry(live, ledger_key, sub.payload_sha256, receipt, now_ms)?;
        if !timed_samples.is_empty() {
            if let Some(floats) = compact_floats {
                let header = staging::FloatHeader::new(
                    sub.scope_id,
                    first_ts,
                    first_start,
                    OriginSeq::new(sub.epoch, next_seq, 0),
                );
                let _ = state.append_staging_float_rows(next_seq, header, floats, lo, hi)?;
            } else {
                state.append_staging_full_rows(sub.scope_id, next_seq, &timed_samples, lo, hi)?;
            }
        }
        state.append_staging_exemplars(sub.scope_id, next_seq, &timed_exemplars)?;
        if let Some(dir) = candidate_dir {
            state.slow_mut().directory = Some(dir);
        }
        if let Some(alloc) = candidate_alloc {
            state.slow_mut().allocator = Some(alloc);
        }
        if !dirty_ids.is_empty() {
            dirty_out.push(StagedDefinitions {
                node_lsn,
                ids: dirty_ids,
            });
        }

        let wal_payload = WalRecordPayload::PrimaryWrite {
            recorded_at: now_ms,
            sub_batch_id: sub.sub_batch_id,
            payload_sha256: sub.payload_sha256,
            series_defs: updated_defs,
            samples: timed_samples,
            exemplars: timed_exemplars,
        };

        Ok((
            TabletWriteDurableAck {
                tablet_id: sub.tablet_id,
                receipt,
                deduplicated_from_ledger: false,
            },
            Some(PreparedWalRecord::Full(
                sub.tablet_id,
                sub.epoch,
                next_seq,
                sub.scope_id,
                wal_payload,
            )),
        ))
    }

    #[allow(clippy::too_many_arguments)]
    fn stage_secondary_frame(
        now_ms: MonoMillis,
        state: &mut PendingTabletState,
        durable: &DiskTabletState,
        node_lsn: u64,
        mut frame: TabletReplicateFrame,
        mut compact_input: Option<CompactSecondaryFloats>,
        verified_dir_gen: Option<u64>,
        dirty_out: &mut Vec<StagedDefinitions>,
        primary_replay: bool,
    ) -> Result<StagedSecondaryOutcome> {
        {
            let fence = state.fence_ref(durable);
            fence.check_epoch(frame.epoch)?;
            if !matches!(fence.role, TabletRole::Secondary | TabletRole::Learner)
                || frame.epoch != fence.installed_epoch
            {
                return Err(ContractError::RoleMismatch {
                    tablet_id: frame.tablet_id,
                    expected: "Secondary|Learner",
                    actual: fence.role.as_str(),
                });
            }
        }

        // Defense in depth: only keep `compact_input` when the frame has no inline
        // definitions, exemplars, or legacy samples and fits one staging chunk, so
        // `PreparedWalRecord::CompactSecondaryFloats` always captures all rows.
        if let Some((_, _, _, ref rows)) = compact_input {
            if !frame.inline_series_defs.is_empty()
                || !frame.exemplars.is_empty()
                || !frame.samples.is_empty()
                || !(staging::MIN_FLOAT_BATCH..=staging::STAGING_CHUNK_CAP).contains(&rows.len())
            {
                if let Some((timestamp_ms, start_timestamp_ms, origin, rows)) = compact_input.take()
                {
                    frame
                        .samples
                        .extend(rows.into_iter().map(|(series_id, v)| TimedSample {
                            series_id,
                            timestamp_ms,
                            start_timestamp_ms,
                            value: hourwing_tablet_contract::SampleValue::Float(v),
                            origin,
                        }));
                }
            }
        }

        // The frame epoch fences the sender. A replacement secondary can
        // receive an older write, whose origin survives only in the samples or exemplars.
        let origin_epoch_raw = compact_input
            .as_ref()
            .map(|(_, _, origin, _)| origin.epoch)
            .or_else(|| frame.samples.first().map(|s| s.origin.epoch))
            .or_else(|| frame.exemplars.first().map(|e| e.origin.epoch))
            .ok_or(ContractError::InvalidArgument(
                "replication requires at least one sample or exemplar origin",
            ))?;
        let origin_epoch = Epoch(origin_epoch_raw);
        if !origin_epoch.is_nonzero() || origin_epoch > frame.epoch {
            return Err(ContractError::CorruptFormat(
                "sample OriginSeq.epoch must satisfy 1 <= origin.epoch <= frame.epoch",
            ));
        }
        let fast_verified = compact_input.is_some()
            && verified_dir_gen == Some(durable.directory_reset_gen)
            && state.slow.as_ref().is_none_or(|s| s.directory.is_none());
        type VerifiedSecondaryStaging = (
            i64,
            i64,
            Option<(staging::FloatHeader, Vec<staging::FloatRow>)>,
        );
        let verify_samples = |compact_input: &mut Option<CompactSecondaryFloats>,
                              directory: &ReplicaSeriesDirectory,
                              mut installed: &[SeriesDef],
                              collect_staging: bool|
         -> Result<VerifiedSecondaryStaging> {
            if let Some((ts, start_ts, origin, rows)) = compact_input.take() {
                if !fast_verified {
                    if origin.epoch != origin_epoch.0 || origin.tablet_seq != frame.tablet_seq.0 {
                        return Err(ContractError::CorruptFormat(
                            "sample OriginSeq mismatches replication frame (origin_epoch, tablet_seq)",
                        ));
                    }
                    for &(sid, _) in &rows {
                        Self::verify_sample_id(directory, frame.scope_id, sid, &mut installed)?;
                    }
                }
                let staged = collect_staging.then(|| {
                    (
                        staging::FloatHeader::new(frame.scope_id, ts, start_ts, origin),
                        rows,
                    )
                });
                return Ok((ts, ts, staged));
            }
            let mut lo = i64::MAX;
            let mut hi = i64::MIN;
            let first = frame.samples.first();
            let mut compact = (collect_staging && frame.samples.len() >= staging::MIN_FLOAT_BATCH)
                .then(|| first.map(|f| (f, Vec::with_capacity(frame.samples.len()))))
                .flatten();
            for sample in &frame.samples {
                Self::verify_sample_id(
                    directory,
                    frame.scope_id,
                    sample.series_id,
                    &mut installed,
                )?;
                crate::codec::check_stored_value(&sample.value)?;
                if sample.origin.epoch != origin_epoch.0
                    || sample.origin.tablet_seq != frame.tablet_seq.0
                {
                    return Err(ContractError::CorruptFormat(
                        "sample OriginSeq mismatches replication frame (origin_epoch, tablet_seq)",
                    ));
                }
                if collect_staging {
                    lo = lo.min(sample.timestamp_ms);
                    hi = hi.max(sample.timestamp_ms);
                    if let Some((f, rows)) = compact.as_mut() {
                        if sample.timestamp_ms == f.timestamp_ms
                            && sample.start_timestamp_ms == f.start_timestamp_ms
                            && sample.origin == f.origin
                        {
                            if let hourwing_tablet_contract::SampleValue::Float(v) = sample.value {
                                rows.push((sample.series_id, v));
                            } else {
                                compact = None;
                            }
                        } else {
                            compact = None;
                        }
                    }
                }
            }
            for ex in &frame.exemplars {
                directory.verify_known_series(frame.scope_id, ex.series_id)?;
                validate_exemplar_labels(&ex.labels)?;
                if ex.origin.epoch != origin_epoch.0 || ex.origin.tablet_seq != frame.tablet_seq.0 {
                    return Err(ContractError::CorruptFormat(
                            "exemplar OriginSeq mismatches replication frame (origin_epoch, tablet_seq)",
                        ));
                }
            }
            let compact = compact.map(|(f, rows)| {
                (
                    staging::FloatHeader::new(
                        frame.scope_id,
                        f.timestamp_ms,
                        f.start_timestamp_ms,
                        f.origin,
                    ),
                    rows,
                )
            });
            Ok((lo, hi, compact))
        };
        let ledger_key = RetryLedgerKey::new(frame.scope_id, frame.sub_batch_id);
        let prior = if primary_replay
            && frame.piggybacked_committed_seq == frame.tablet_seq
            && frame.tablet_seq <= durable.fence.committed_seq
            && frame.tablet_seq <= durable.fence.durable_seq
            && durable.fence.role == TabletRole::Secondary
        {
            durable.retry_ledger.replication_receipt(
                frame.tablet_seq,
                ledger_key,
                &frame.payload_sha256,
            )?
        } else {
            None
        };
        let lookup = match prior {
            Some(receipt) => LedgerLookup::DuplicateHit(receipt),
            None => state.check_staged_retry(durable, ledger_key, &frame.payload_sha256, now_ms)?,
        };
        // The primary owns client TTL. A delayed first delivery can leave
        // this replica with a younger receipt for the very same digest.
        // Only a verified next write after a committed old position may
        // supersede it. It must pass all normal frame checks and WAL sync.
        let lookup = match lookup {
            LedgerLookup::DuplicateHit(receipt)
                if primary_replay
                    && durable.fence.role == TabletRole::Secondary
                    && frame.piggybacked_committed_seq == frame.tablet_seq
                    && frame.tablet_seq > state.durable_seq
                    && receipt.tablet_seq != TabletSeq::ZERO
                    && receipt.tablet_seq <= durable.fence.committed_seq
                    && receipt.epoch.is_nonzero()
                    && receipt.epoch <= origin_epoch
                    && (receipt.tablet_seq <= durable.fence.lineage.base_seq()
                        || durable.fence.lineage.epoch_of(receipt.tablet_seq)
                            == Some(receipt.epoch)) =>
            {
                LedgerLookup::Fresh
            }
            other => other,
        };
        if let LedgerLookup::DuplicateHit(receipt) = lookup {
            if receipt.tablet_seq != frame.tablet_seq {
                return Err(ContractError::NonContiguousTabletSeq {
                    tablet_id: frame.tablet_id,
                    expected_next: receipt.tablet_seq,
                    actual: frame.tablet_seq,
                });
            }
            // A portable ledger entry alone cannot prove local replication.
            // Check this sequence, even if later writes have a newer epoch.
            if receipt.tablet_seq > state.durable_seq
                || receipt.epoch != origin_epoch
                || state.fence_ref(durable).lineage.epoch_of(frame.tablet_seq) != Some(origin_epoch)
            {
                return Err(ContractError::CorruptFormat(
                    "replication retry disagrees with receipt or local lineage",
                ));
            }
            let active_dir = state.directory(durable);
            verify_samples(&mut compact_input, active_dir, &[], false)?;
            if frame.inline_series_defs.iter().any(|def| {
                def.scope_id != frame.scope_id
                    || !active_dir.has_exact_definition_at_or_earlier(def)
            }) {
                return Err(ContractError::CorruptFormat(
                    "replication retry disagrees with local definitions",
                ));
            }
            let prev_committed = state.committed_seq;
            let vis = if frame.piggybacked_committed_seq > prev_committed {
                let v = state
                    .fence_mut(durable)?
                    .advance_committed_seq(frame.piggybacked_committed_seq);
                state.committed_seq = v;
                v
            } else {
                prev_committed
            };
            state.sync_committed_coverage_with_live(durable, prev_committed, vis)?;
            let wal_opt = (vis > prev_committed).then_some(PreparedWalRecord::Full(
                frame.tablet_id,
                frame.epoch,
                TabletSeq::ZERO,
                ScopeId::DEFAULT,
                WalRecordPayload::AdvanceCommitted { committed_seq: vis },
            ));
            return Ok((
                TabletReplicateAck {
                    tablet_id: frame.tablet_id,
                    epoch: frame.epoch,
                    durable_seq: state.durable_seq,
                    visible_committed_seq: vis,
                },
                wal_opt,
                false,
            ));
        }

        let expected = state.durable_seq.checked_next()?;
        if frame.tablet_seq != expected {
            return Err(ContractError::NonContiguousTabletSeq {
                tablet_id: frame.tablet_id,
                expected_next: expected,
                actual: frame.tablet_seq,
            });
        }

        crate::wal::check_item_count(frame.inline_series_defs.len())?;
        crate::wal::check_item_count(
            compact_input
                .as_ref()
                .map_or(frame.samples.len(), |(_, _, _, rows)| rows.len()),
        )?;
        crate::wal::check_item_count(frame.exemplars.len())?;
        let mut slot_updates = Vec::new();
        let mut candidate_dir: Option<Arc<ReplicaSeriesDirectory>> = None;
        let mut dirty_ids = Vec::new();
        let mut wal_defs = Vec::new();
        if !frame.inline_series_defs.is_empty() {
            let dir = candidate_dir.insert(state.directory_arc(durable));
            for def in frame.inline_series_defs {
                if def.scope_id != frame.scope_id {
                    return Err(ContractError::CrossScopePartViolation(
                        "inline SeriesDef scope_id mismatches frame scope_id",
                    ));
                }
                let changed = dir.apply_shared_definition(&def)?.changed();
                if changed {
                    dirty_ids.push(def.series_id);
                }
                let slot = def.series_id.slot();
                let local = def.series_id.local();
                // The staged directory validates the identity and can only move its origin earlier.
                // A definition and high-water already present before this group commit can be replayed
                // from the manifest or an older retained WAL record. Keep earlier-origin corrections,
                // high-water updates, and definitions first installed by this group in the new WAL.
                let already_durable = !changed
                    && durable.directory.has_exact_definition_at_or_earlier(&def)
                    && durable
                        .fence
                        .max_local_by_slot
                        .get(&slot)
                        .is_some_and(|&max| max >= local);
                if !already_durable {
                    slot_updates.push((slot, local));
                    wal_defs.push(def);
                }
            }
        }

        let (lo, hi, compact_staging) = verify_samples(
            &mut compact_input,
            candidate_dir
                .as_deref()
                .unwrap_or_else(|| state.directory(durable)),
            &wal_defs,
            true,
        )?;
        let prev_committed = state.committed_seq;
        // The fence also checks that a new sequence cannot regress in epoch.
        let vis = {
            let fence = state.fence_mut(durable)?;
            fence.record_durable_write_with_origin_epoch(
                frame.epoch,
                origin_epoch,
                frame.tablet_seq,
                &slot_updates,
            )?;
            fence.advance_committed_seq(frame.piggybacked_committed_seq)
        };
        state.durable_seq = frame.tablet_seq;
        let receipt = SubBatchReceipt {
            epoch: origin_epoch,
            tablet_seq: frame.tablet_seq,
        };
        state.record_staged_secondary_retry(
            durable,
            RetryLedgerEntry {
                key: ledger_key,
                payload_sha256: frame.payload_sha256,
                receipt,
                recorded_at: now_ms,
            },
            now_ms,
        )?;
        let compact_chunk = if let Some((header, floats)) = compact_staging {
            state.append_staging_float_rows(frame.tablet_seq, header, floats, lo, hi)?
        } else if !frame.samples.is_empty() {
            state.append_staging_full_rows(
                frame.scope_id,
                frame.tablet_seq,
                &frame.samples,
                lo,
                hi,
            )?;
            None
        } else {
            None
        };
        state.append_staging_exemplars(frame.scope_id, frame.tablet_seq, &frame.exemplars)?;

        state.committed_seq = vis;
        state.sync_committed_coverage_with_live(durable, prev_committed, vis)?;
        if let Some(dir) = candidate_dir {
            state.slow_mut().directory = Some(dir);
        }
        if !dirty_ids.is_empty() {
            dirty_out.push(StagedDefinitions {
                node_lsn,
                ids: dirty_ids,
            });
        }

        let wal_rec = match compact_chunk {
            Some(chunk) if wal_defs.is_empty() && frame.exemplars.is_empty() => {
                PreparedWalRecord::CompactSecondaryFloats {
                    tablet_id: frame.tablet_id,
                    epoch: frame.epoch,
                    tablet_seq: frame.tablet_seq,
                    scope_id: frame.scope_id,
                    recorded_at: now_ms,
                    sub_batch_id: frame.sub_batch_id,
                    payload_sha256: frame.payload_sha256,
                    piggybacked_committed_seq: frame.piggybacked_committed_seq,
                    chunk,
                }
            }
            _ => PreparedWalRecord::Full(
                frame.tablet_id,
                frame.epoch,
                frame.tablet_seq,
                frame.scope_id,
                WalRecordPayload::SecondaryReplicate {
                    recorded_at: now_ms,
                    sub_batch_id: frame.sub_batch_id,
                    payload_sha256: frame.payload_sha256,
                    piggybacked_committed_seq: frame.piggybacked_committed_seq,
                    inline_series_defs: wal_defs,
                    samples: frame.samples,
                    exemplars: frame.exemplars,
                },
            ),
        };

        Ok((
            TabletReplicateAck {
                tablet_id: frame.tablet_id,
                epoch: frame.epoch,
                durable_seq: state.durable_seq,
                visible_committed_seq: vis,
            },
            Some(wal_rec),
            true,
        ))
    }
}

trait HeaderSeqKeyExt {
    fn tablet_seq_key(&self) -> TabletId;
}

impl HeaderSeqKeyExt for hourwing_tablet_contract::format::TabletWalHeader {
    #[inline]
    fn tablet_seq_key(&self) -> TabletId {
        self.tablet_id
    }
}

impl<F: Fs, C: Clock> SimStepEngine for PersistentTabletPool<F, C> {
    fn sim_step_group_commit(&mut self) -> Result<SimGroupCommitStats> {
        self.check_not_poisoned()?;
        Ok(SimGroupCommitStats {
            flushed_frames: 0,
            touched_tablets: 0,
            sync_ops: 0,
        })
    }

    fn sim_step_seal_head(&mut self, tablet_id: Option<TabletId>) -> Result<usize> {
        self.check_not_poisoned()?;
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
        self.check_exclusive_storage()?;

        let mut staged_tablets = self.tablets.clone();
        let mut staged_tracker = self.wal_tracker.clone();
        let mut staged_next_part_id = self.next_part_id;
        let mut created_metas = Vec::new();
        let mut new_part_paths = Vec::new();

        for (&tid, state) in &mut staged_tablets {
            // A part stores row origins, not the WAL envelope. Retain a
            // mismatched tail in the WAL until the envelope is visible.
            if state.committed_staging_len() < state.staging_samples.len() {
                continue;
            }
            if state.staging_samples.is_empty() && state.staging_exemplars.is_empty() {
                state
                    .fence
                    .advance_checkpoint_cut(state.fence.durable_seq)?;
                staged_tracker.upsert_tablet_cut(tid, state.fence.checkpoint_cut_seq)?;
                continue;
            }

            let mut by_scope: BTreeMap<ScopeId, L0ScopeInput> = BTreeMap::new();
            for (scope, sample) in std::mem::take(&mut state.staging_samples) {
                by_scope.entry(scope).or_default().samples.push(sample);
            }
            for (scope, ex) in std::mem::take(Arc::make_mut(&mut state.staging_exemplars)) {
                by_scope.entry(scope).or_default().exemplars.push(ex);
            }
            state.sealed_staging_count = 0;
            state.replay_frames = None;
            state.staging_has_mismatched_seq = false;

            let part_id = staged_next_part_id;
            staged_next_part_id = staged_next_part_id
                .checked_add(1)
                .ok_or(ContractError::InvalidArgument("part_id overflow"))?;
            let path = self.root.join(l0_part_filename(part_id));
            let meta = match write_l0_part_file_with_exemplars(
                self.fs.as_ref(),
                &path,
                part_id,
                tid,
                by_scope,
                self.config.zstd_level,
            ) {
                Ok(m) => m,
                Err(e) => {
                    if matches!(e, ContractError::StorageIo(_)) {
                        self.set_poisoned();
                    }
                    return Err(e);
                }
            };

            Arc::make_mut(&mut state.l0_parts).insert(part_id, meta.clone());
            state
                .fence
                .advance_checkpoint_cut(state.fence.durable_seq)?;
            staged_tracker.upsert_tablet_cut(tid, state.fence.checkpoint_cut_seq)?;
            new_part_paths.push(path);
            created_metas.push(meta);
        }

        // Rotate active WAL segment if non-empty so checkpointed WAL space can be reclaimed safely
        // AFTER the new `MANIFEST` (`manifest_node_lsn = last_durable_node_lsn`) is atomically published.
        match self.wal.rotate_if_non_empty_sync(self.fs.as_ref()) {
            Ok(meta) => self.sync_published_wal_meta(&meta),
            Err(e) => {
                self.poison_on_wal_error();
                return Err(e);
            }
        }

        self.publish_manifest_with_files(
            staged_tablets,
            Some(staged_tracker),
            staged_next_part_id,
            &new_part_paths,
            &[],
            &[],
        )?;
        let _ = WAL_SEGMENT_HEADER_LEN;
        Ok(created_metas)
    }

    fn sim_step_compact_l0_to_l1(&mut self, l0_part_id: u64) -> Result<Vec<SingleScopePartMeta>> {
        self.check_not_poisoned()?;
        let mut target_tid = None;
        for (&tid, state) in &self.tablets {
            if state.l0_parts.contains_key(&l0_part_id) {
                target_tid = Some(tid);
                break;
            }
        }
        let tid = target_tid.ok_or(ContractError::InvalidArgument("unknown l0_part_id"))?;
        self.compact_l0_batch_to_l1(tid, &[l0_part_id])
    }
}

impl<F: Fs, C: Clock> PersistentTabletPool<F, C> {
    /// Phase 1 (under pool lock) of split `apply_node_replicate_batch`.
    pub fn prepare_node_replicate_batch(
        &mut self,
        batch: NodeReplicateBatch,
    ) -> PreparedReplicateBatch<F> {
        self.prepare_replication(batch, false)
    }

    /// The product RPC has authenticated the sender and checked the
    /// current primary/secondary placement of every frame. A lost reply
    /// must not strand the primary's durable prefix after client TTL.
    pub fn prepare_verified_primary_batch(
        &mut self,
        batch: NodeReplicateBatch,
    ) -> PreparedReplicateBatch<F> {
        self.prepare_replication(batch, true)
    }

    pub fn prepare_verified_primary_batch_preverified(
        &mut self,
        frames: Vec<PreVerifiedSecondaryFrame>,
    ) -> PreparedReplicateBatch<F> {
        self.prepare_replication_preverified(frames, true)
    }

    fn prepare_replication(
        &mut self,
        batch: NodeReplicateBatch,
        primary_replay: bool,
    ) -> PreparedReplicateBatch<F> {
        let frames = batch
            .frames
            .into_iter()
            .map(|frame| PreVerifiedSecondaryFrame {
                frame,
                compact: None,
                verified_dir_gen: None,
            })
            .collect();
        self.prepare_replication_preverified(frames, primary_replay)
    }

    fn prepare_replication_preverified(
        &mut self,
        frames: Vec<PreVerifiedSecondaryFrame>,
        primary_replay: bool,
    ) -> PreparedReplicateBatch<F> {
        if let Err(poison_err) = self.check_not_poisoned() {
            return PreparedReplicateBatch::Immediate(NodeReplicateOutcome {
                results: (0..frames.len()).map(|_| Err(poison_err.clone())).collect(),
                wal_sync_ops: 0,
            });
        }

        let now_ms = self.clock.now_millis();
        let mut staged_tablets = StagedTablets::with_capacity(frames.len());
        let mut tentative_results: Vec<(Result<TabletReplicateAck>, bool)> =
            Vec::with_capacity(frames.len());
        let mut wal_records = Vec::with_capacity(frames.len());
        let mut any_data_written = false;
        let mut max_wait_lsn = 0u64;
        let start_lsn = self.next_reserved_node_lsn;

        for item in frames {
            let tid = item.frame.tablet_id;
            let node_lsn = start_lsn.saturating_add(wal_records.len() as u64);
            match self.tablets.get(&tid) {
                Some(live) => {
                    let entry =
                        staged_tablets.get_or_take_pending(tid, &mut self.pending_tablets, live);
                    let pending_lsn = entry.from_pending_lsn.unwrap_or(0);
                    match Self::stage_secondary_frame(
                        now_ms,
                        &mut entry.state,
                        live,
                        node_lsn,
                        item.frame,
                        item.compact,
                        item.verified_dir_gen,
                        &mut entry.dirty_defs,
                        primary_replay,
                    ) {
                        Ok((ack, wal_opt, data_wrote)) => {
                            let needed_wal = wal_opt.is_some()
                                || ack.durable_seq > live.fence.durable_seq
                                || ack.visible_committed_seq > live.fence.committed_seq;
                            if let Some(wal_rec) = wal_opt {
                                entry.mutated = true;
                                wal_records.push(wal_rec);
                            } else if needed_wal {
                                max_wait_lsn = max_wait_lsn.max(pending_lsn);
                            }
                            if data_wrote {
                                any_data_written = true;
                            }
                            tentative_results.push((Ok(ack), needed_wal));
                        }
                        Err(e) => tentative_results.push((Err(e), false)),
                    }
                }
                None => tentative_results.push((Err(ContractError::UnknownTablet(tid)), false)),
            }
        }

        if wal_records.is_empty() {
            if max_wait_lsn > 0 {
                self.restore_pending_tablets(staged_tablets);
                self.inflight_wal_flushes += 1;
                return PreparedReplicateBatch::Pending {
                    flush: PreparedWalFlush::wait_only(
                        Arc::clone(&self.fs),
                        Arc::clone(&self.wal),
                        Arc::clone(&self.poisoned_flag),
                        max_wait_lsn,
                    ),
                    tentative_results,
                    wal_sync_ops: 0,
                };
            }
            self.finish_immediate_batch(staged_tablets);
            return PreparedReplicateBatch::Immediate(NodeReplicateOutcome {
                results: tentative_results.into_iter().map(|(r, _)| r).collect(),
                wal_sync_ops: 0,
            });
        }

        let end_lsn = start_lsn.saturating_add(wal_records.len() as u64 - 1);
        self.record_pending_batch(end_lsn, staged_tablets, any_data_written);
        self.inflight_wal_flushes += 1;
        PreparedReplicateBatch::Pending {
            flush: PreparedWalFlush::new(
                Arc::clone(&self.fs),
                Arc::clone(&self.wal),
                Arc::clone(&self.poisoned_flag),
                start_lsn,
                end_lsn,
                wal_records,
            ),
            tentative_results,
            wal_sync_ops: u64::from(any_data_written),
        }
    }

    /// Finalizes a `PreparedReplicateBatch::Pending` after `flush_durable()` completes.
    pub fn finish_prepared_replicate_batch(
        &mut self,
        tentative_results: Vec<(Result<TabletReplicateAck>, bool)>,
        wal_sync_ops: u64,
        flush_result: Result<WalFlushMeta>,
    ) -> NodeReplicateOutcome {
        // A late success cannot acknowledge an unpublished replica watermark.
        let flush_result =
            flush_result.and_then(|synced| self.check_not_poisoned().map(|()| synced));
        match flush_result {
            Ok(meta) => {
                self.publish_wal_up_to(&meta);
                NodeReplicateOutcome {
                    results: tentative_results.into_iter().map(|(r, _)| r).collect(),
                    wal_sync_ops,
                }
            }
            Err(io_err) => {
                self.poison_on_wal_error();
                let results = tentative_results
                    .into_iter()
                    .map(|(res, needed_wal)| if needed_wal { Err(io_err.clone()) } else { res })
                    .collect();
                NodeReplicateOutcome {
                    results,
                    wal_sync_ops: 0,
                }
            }
        }
    }

    fn new_registered_state(&self, registration: TabletRegistration) -> Result<DiskTabletState> {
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
                f.lineage = LineageHistory::starting_after(coverage.committed_seq);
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
            Some(Arc::new(PrimarySeriesAllocator::from_max_local_ids(
                tablet_id,
                slot_range,
                &fence.max_local_by_slot,
            )?))
        } else {
            None
        };

        Ok(DiskTabletState {
            rate_window: Default::default(),
            scope_group,
            fence,
            coverage: Arc::new(coverage),
            allocator,
            directory: Arc::new(ReplicaSeriesDirectory::with_label_cache(
                tablet_id,
                slot_range,
                self.label_cache.clone(),
            )),
            directory_reset_gen: next_directory_reset_gen(),
            dirty_defs: Arc::new(BTreeMap::new()),
            track_dirty_defs: self.catalog_v2_enabled,
            retry_ledger: Arc::new({
                let mut ledger = RetryLedger::new(self.config.ledger_config)?;
                ledger.install_portable_entries(&inherited_ledger, self.clock.now_millis())?;
                ledger
            }),
            staging_samples: StagingRows::new(),
            staging_exemplars: Arc::default(),
            sealed_staging_count: 0,
            uncommitted_seq_bounds: UncommittedSeqBounds::new(),
            l0_parts: Arc::default(),
            l1_parts: Arc::default(),
            staging_has_mismatched_seq: false,
            replay_frames: None,
        })
    }

    fn tablet_part_paths(&self, tablet_id: TabletId) -> Vec<PathBuf> {
        let mut paths = Vec::new();
        if let Some(old) = self.tablets.get(&tablet_id) {
            paths.extend(
                old.l0_parts
                    .keys()
                    .map(|&id| self.root.join(l0_part_filename(id))),
            );
            paths.extend(
                old.l1_parts
                    .keys()
                    .map(|&id| self.root.join(l1_part_filename(id))),
            );
        }
        paths
    }
}

impl<F: Fs, C: Clock> TabletStorageEngine for PersistentTabletPool<F, C> {
    type ReadView = DiskCommittedReadView<F>;

    fn register_tablet(&mut self, registration: TabletRegistration) -> Result<()> {
        self.check_exclusive_storage()?;
        let tablet_id = registration.tablet_id;
        let state = self.new_registered_state(registration)?;
        let cut = state.fence.checkpoint_cut_seq;
        let mut staged_tablets = self.tablets.clone();
        let obsolete_files = self.tablet_part_paths(tablet_id);
        staged_tablets.insert(tablet_id, state);

        let mut staged_tracker = self.wal_tracker.clone();
        staged_tracker.unregister_tablet(tablet_id);
        staged_tracker.upsert_tablet_cut(tablet_id, cut)?;

        self.publish_manifest_with_files(
            staged_tablets,
            Some(staged_tracker),
            self.next_part_id,
            &[],
            &obsolete_files,
            &[tablet_id],
        )?;
        Ok(())
    }

    fn remove_tablet(&mut self, tablet_id: TabletId) -> Result<()> {
        self.check_exclusive_storage()?;
        let mut staged_tablets = self.tablets.clone();
        let removed = staged_tablets
            .remove(&tablet_id)
            .ok_or(ContractError::UnknownTablet(tablet_id))?;

        let mut obsolete_files = Vec::new();
        for id in removed.l0_parts.keys().copied() {
            obsolete_files.push(self.root.join(l0_part_filename(id)));
        }
        for id in removed.l1_parts.keys().copied() {
            obsolete_files.push(self.root.join(l1_part_filename(id)));
        }

        let mut staged_tracker = self.wal_tracker.clone();
        staged_tracker.unregister_tablet(tablet_id);

        self.publish_manifest_with_files(
            staged_tablets,
            Some(staged_tracker),
            self.next_part_id,
            &[],
            &obsolete_files,
            &[tablet_id],
        )?;
        Ok(())
    }

    fn fence_tablet(&mut self, tablet_id: TabletId, min_epoch: Epoch) -> Result<Epoch> {
        self.check_not_poisoned()?;
        let mut staged = self
            .tablets
            .get(&tablet_id)
            .ok_or(ContractError::UnknownTablet(tablet_id))?
            .clone();
        let (fenced, record) = staged.stage_fence(tablet_id, min_epoch)?;
        self.append_wal_or_poison(&[record])?;
        self.fences.sync_tablet(staged.scope_group, &staged.fence);
        self.tablets.insert(tablet_id, staged);
        Ok(fenced)
    }

    fn mark_retained_source(
        &mut self,
        tablet_id: TabletId,
        donor_clamp: Option<ReadWatermark>,
    ) -> Result<()> {
        self.check_exclusive_storage()?;
        let mut staged = self
            .tablets
            .get(&tablet_id)
            .ok_or(ContractError::UnknownTablet(tablet_id))?
            .clone();
        let previous = staged.fence.committed_seq;
        let record = staged.stage_retained_source(tablet_id, donor_clamp)?;
        if donor_clamp.is_none()
            && previous == TabletSeq::ZERO
            && staged.fence.committed_seq > previous
        {
            // Explicit clean-donor authorization must survive replay without
            // being mistaken for a legacy zero-prefix automatic Retain.
            let commit = (
                tablet_id,
                staged.fence.fenced_epoch,
                TabletSeq::ZERO,
                ScopeId::DEFAULT,
                WalRecordPayload::AdvanceCommitted {
                    committed_seq: staged.fence.committed_seq,
                },
            );
            self.append_wal_or_poison(&[commit, record])?;
        } else {
            self.append_wal_or_poison(&[record])?;
        }
        self.fences.sync_tablet(staged.scope_group, &staged.fence);
        self.tablets.insert(tablet_id, staged);
        Ok(())
    }

    fn promote_learner_to_secondary(&mut self, tablet_id: TabletId, epoch: Epoch) -> Result<()> {
        self.check_exclusive_storage()?;
        let mut staged = self
            .tablets
            .get(&tablet_id)
            .ok_or(ContractError::UnknownTablet(tablet_id))?
            .clone();
        if !staged.coverage.is_fully_caught_up() {
            return staged.coverage.ensure_slice_exportable(
                SeqRange::new(
                    TabletSeq::FIRST,
                    staged.coverage.committed_seq.max(TabletSeq::FIRST),
                )?,
                TimeRange::inclusive(i64::MIN + 1, i64::MAX - 1)?,
            );
        }
        staged.fence.promote_learner_to_secondary(epoch)?;
        Arc::make_mut(&mut staged.coverage).advance_epoch(epoch)?;

        self.append_wal_or_poison(&[(
            tablet_id,
            epoch,
            TabletSeq::ZERO,
            ScopeId::DEFAULT,
            WalRecordPayload::PromoteLearnerToSecondary { epoch },
        )])?;
        self.fences.sync_tablet(staged.scope_group, &staged.fence);
        self.tablets.insert(tablet_id, staged);
        Ok(())
    }

    fn advance_incumbent_epoch(&mut self, tablet_id: TabletId, new_epoch: Epoch) -> Result<()> {
        self.check_exclusive_storage()?;
        let mut staged = self
            .tablets
            .get(&tablet_id)
            .ok_or(ContractError::UnknownTablet(tablet_id))?
            .clone();
        let record = staged.stage_incumbent_advance(tablet_id, new_epoch)?;
        self.append_wal_or_poison(&[record])?;
        self.fences.sync_tablet(staged.scope_group, &staged.fence);
        self.tablets.insert(tablet_id, staged);
        Ok(())
    }

    fn promote_to_primary(&mut self, tablet_id: TabletId, new_epoch: Epoch) -> Result<TabletSeq> {
        self.check_exclusive_storage()?;
        let mut staged = self
            .tablets
            .get(&tablet_id)
            .ok_or(ContractError::UnknownTablet(tablet_id))?
            .clone();
        let record = self.stage_promotion(&mut staged, tablet_id, new_epoch, None)?;
        let new_committed = staged.fence.committed_seq;
        self.append_wal_or_poison(&[record])?;
        self.fences.sync_tablet(staged.scope_group, &staged.fence);
        self.tablets.insert(tablet_id, staged);
        Ok(new_committed)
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
        self.check_not_poisoned()?;
        crate::wal::check_item_count(entries.len())?;
        let mut staged = self
            .tablets
            .get(&tablet_id)
            .ok_or(ContractError::UnknownTablet(tablet_id))?
            .clone();
        let target_now = self.clock.now_millis();
        Arc::make_mut(&mut staged.retry_ledger).install_portable_entries(entries, target_now)?;

        self.append_wal_or_poison(&[(
            tablet_id,
            staged.fence.fenced_epoch,
            TabletSeq::ZERO,
            ScopeId::DEFAULT,
            WalRecordPayload::InstallPortableRetryLedger {
                target_now,
                entries: entries.to_vec(),
            },
        )])?;
        self.tablets.insert(tablet_id, staged);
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
        self.submit_node_write_batch_for_replicate(batch, start_timestamps_per_sub)
            .0
    }

    fn apply_node_replicate_batch(&mut self, batch: NodeReplicateBatch) -> NodeReplicateOutcome {
        match self.prepare_node_replicate_batch(batch) {
            PreparedReplicateBatch::Immediate(outcome) => outcome,
            PreparedReplicateBatch::Pending {
                flush,
                tentative_results,
                wal_sync_ops,
            } => {
                let flush_result = flush.flush_durable();
                self.finish_prepared_replicate_batch(tentative_results, wal_sync_ops, flush_result)
            }
        }
    }

    fn advance_committed_seq(
        &mut self,
        tablet_id: TabletId,
        epoch: Epoch,
        committed_seq: TabletSeq,
    ) -> Result<TabletSeq> {
        self.advance_committed_batch(&[(tablet_id, epoch, committed_seq)])?;
        Ok(self.tablet_fence_state(tablet_id)?.committed_seq)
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

        if matches!(
            state.fence.role,
            TabletRole::FencedIsolate | TabletRole::Learner | TabletRole::RetainedSource
        ) {
            return Ok(DiskCommittedReadView {
                scope_id,
                watermark: effective_wm,
                series: Vec::new(),
                l0_readers: Vec::new(),
                l1_readers: Vec::new(),
                staging_by_series: BTreeMap::new(),
                staging_exemplars_by_series: BTreeMap::new(),
            });
        }

        let series: Vec<SeriesDef> = state
            .directory
            .visible_series_in_scope(scope_id, effective_wm);

        let mut l1_readers = Vec::new();
        for l1_meta in state.l1_parts.values() {
            if l1_meta.scope_id != scope_id {
                continue;
            }
            let path = self.root.join(l1_part_filename(l1_meta.part_id));
            let file = self.part_pins.pin(path);
            l1_readers.push(Arc::new(L1PartReader::open(file)?));
        }

        let mut l0_readers = Vec::new();
        for &l0_id in state.l0_parts.keys() {
            let path = self.root.join(l0_part_filename(l0_id));
            let file = self.part_pins.pin(path);
            l0_readers.push(Arc::new(L0PartReader::open(file)?));
        }

        let mut staging_lww: BTreeMap<(SeriesId, i64), TimedSample> = BTreeMap::new();
        for (s_scope, s) in state
            .staging_samples
            .iter()
            .take(state.committed_staging_len())
        {
            if *s_scope == scope_id && s.origin.is_visible_at(effective_wm) {
                upsert_lww(&mut staging_lww, s.into_owned());
            }
        }
        let mut staging_by_series: BTreeMap<SeriesId, Vec<TimedSample>> = BTreeMap::new();
        for ((sid, _), sample) in staging_lww {
            staging_by_series.entry(sid).or_default().push(sample);
        }
        let mut staging_exemplars_by_series: BTreeMap<SeriesId, Vec<TimedExemplar>> =
            BTreeMap::new();
        for (e_scope, ex) in state.staging_exemplars.iter() {
            if *e_scope == scope_id && ex.origin.is_visible_at(effective_wm) {
                staging_exemplars_by_series
                    .entry(ex.series_id)
                    .or_default()
                    .push(ex.clone());
            }
        }

        Ok(DiskCommittedReadView {
            scope_id,
            watermark: effective_wm,
            series,
            l0_readers,
            l1_readers,
            staging_by_series,
            staging_exemplars_by_series,
        })
    }

    fn export_logical_slice(
        &self,
        selector: &LogicalSliceSelector,
    ) -> Result<(LogicalSliceHeader, Vec<LogicalSliceChunk>)> {
        self.prepare_slice_export(selector)?
            .run(usize::MAX)?
            .ok_or(ContractError::InvalidArgument("unbounded slice export"))
    }

    fn install_logical_slice(
        &mut self,
        header: &LogicalSliceHeader,
        chunks: &[LogicalSliceChunk],
    ) -> Result<CoverageMilestone> {
        self.install_slice_with_registration(header, chunks, None, None)
    }
}

impl<F: Fs, C: Clock> PersistentTabletPool<F, C> {
    /// Enrolls a replacement secondary with a complete snapshot in one manifest publication.
    /// A power cut leaves either the previous replica or the restored secondary on disk.
    pub fn register_secondary_from_slice(
        &mut self,
        registration: TabletRegistration,
        header: &LogicalSliceHeader,
        chunks: &[LogicalSliceChunk],
    ) -> Result<CoverageMilestone> {
        let selector = &header.selector;
        if !matches!(registration.enrollment, TabletEnrollment::BackfillingSecondary { backfill_cut_seq, .. }
            if selector.seq_range.start == TabletSeq::FIRST && selector.seq_range.end_inclusive == backfill_cut_seq)
            || !header.source_epoch.is_nonzero()
            || header.source_epoch > registration.epoch
            || registration.coverage.epoch != registration.epoch
            || selector.scope_group != registration.scope_group
            || selector.tablet_id != registration.tablet_id
            || selector.slot_range != registration.slot_range
            || selector.scope_filter.is_some()
            || selector.time_range.min_ts != i64::MIN
            || selector.time_range.max_ts != i64::MAX
        {
            return Err(ContractError::InvalidArgument(
                "replacement secondary needs a complete tablet slice at its enrollment cut",
            ));
        }
        self.install_slice_with_registration(header, chunks, Some(registration), None)
    }

    /// Installs a verified slice. `staged` carries part files already written outside the pool
    /// lock by [`SlicePartWriter`], whose chunks were verified there; without it the parts are
    /// written here.
    pub(crate) fn install_slice_with_registration(
        &mut self,
        header: &LogicalSliceHeader,
        chunks: &[LogicalSliceChunk],
        registration: Option<TabletRegistration>,
        staged: Option<StagedSliceParts<'_, F>>,
    ) -> Result<CoverageMilestone> {
        self.check_exclusive_storage()?;
        let prewritten = staged.is_some();
        let more_pages = staged.as_ref().is_some_and(|parts| parts.more_pages);
        let chunks = if let Some(parts) = &staged {
            if !parts.owner.ptr_eq(&Arc::downgrade(&self.wal))
                || !Arc::ptr_eq(&parts.fs, &self.fs)
                || registration.is_some()
                || (!std::ptr::eq(parts.header, header) && parts.header != header)
            {
                return Err(ContractError::InvalidArgument(
                    "staged slice identity mismatch",
                ));
            }
            // The shared borrow keeps the verified buffer immutable. A caller
            // supplying a different allocation must prove its contents too.
            if !std::ptr::eq(parts.chunks, chunks) {
                verify_slice(header, chunks, parts.previous, parts.more_pages)?;
            }
            parts.chunks
        } else {
            verify_slice(header, chunks, None, false)?;
            chunks
        };

        let tid = header.selector.tablet_id;
        let now_ms = self.clock.now_millis();
        let mut staged_tablets = self.tablets.clone();
        let mut staged_tracker = self.wal_tracker.clone();
        let mut obsolete_files = Vec::new();
        let changed_tablet = registration.as_ref().map(|_| tid);
        if let Some(reg) = registration {
            if let Some(old) = staged_tablets.get(&tid) {
                if reg.epoch <= old.fence.installed_epoch || reg.epoch < old.fence.fenced_epoch {
                    return Err(ContractError::StaleEpoch {
                        tablet_id: tid,
                        request_epoch: reg.epoch,
                        fenced_epoch: old.fence.fenced_epoch,
                    });
                }
            }
            let replacement = self.new_registered_state(reg)?;
            staged_tracker.unregister_tablet(tid);
            staged_tracker.upsert_tablet_cut(tid, replacement.fence.checkpoint_cut_seq)?;
            obsolete_files = self.tablet_part_paths(tid);
            staged_tablets.insert(tid, replacement);
        }
        let state = staged_tablets
            .get_mut(&tid)
            .ok_or(ContractError::UnknownTablet(tid))?;
        if state.fence.slot_range != header.selector.slot_range
            || state.scope_group != header.selector.scope_group
            || header.selector.scope_filter.is_some()
            || !header.source_epoch.is_nonzero()
            || header.source_epoch > state.fence.installed_epoch
        {
            return Err(ContractError::InvalidArgument(
                "slice must cover all scopes of the target tablet at a visible epoch",
            ));
        }
        let epoch = staged
            .as_ref()
            .map_or(state.fence.installed_epoch, |s| s.epoch);
        if epoch != state.fence.installed_epoch || epoch != state.fence.fenced_epoch {
            return Err(ContractError::StaleEpoch {
                tablet_id: tid,
                request_epoch: epoch,
                fenced_epoch: state.fence.fenced_epoch,
            });
        }

        let start = header.selector.seq_range.start;
        let end = header.selector.seq_range.end_inclusive;
        let window = header.selector.time_range;
        SeqRange::new(start, end)?;
        TimeRange::inclusive(window.min_ts, window.max_ts)?;
        let covers_pending = state
            .coverage
            .pending_seq_ranges()
            .iter()
            .all(|range| start <= range.start && end >= range.end_inclusive);
        let previous = staged.as_ref().and_then(|parts| parts.previous);
        if state.coverage.backfill_cursor() != previous {
            return Err(ContractError::InvalidArgument(
                "backfill page no longer current",
            ));
        }
        let paged = more_pages || previous.is_some();
        let partial = window != CoverageManifest::ALL_TIME || paged;
        // A time window (including a cursor page) is shared by every pending
        // sequence range. It cannot certify just one subset of those ranges.
        // Only enrollment can establish a cut for a bounded initial window.
        if partial && (!covers_pending || end > state.fence.committed_seq) {
            return Err(ContractError::InvalidArgument(
                "partial slice cannot advance the tablet watermark or omit pending sequences",
            ));
        }
        if end > state.fence.committed_seq && state.fence.durable_seq != state.fence.committed_seq {
            return Err(ContractError::InvalidArgument(
                "slice cannot commit an unresolved local WAL suffix",
            ));
        }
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
        Arc::make_mut(&mut state.retry_ledger).install_committed_entries(
            &header.retry_ledger_entries,
            now_ms,
            ReadWatermark::new(header.source_epoch, end),
            &state.fence.lineage,
        )?;

        // Validate all defs and samples BEFORE writing part files.
        if let Some(parts) = &staged {
            for part in &parts.parts {
                part.check_identity(self.fs.as_ref())?;
            }
            for def in parts.dependencies.values() {
                if !state.directory.has_exact_definition_at_or_earlier(def) {
                    return Err(ContractError::InvalidArgument(
                        "staged slice series definition changed",
                    ));
                }
            }
        }
        for chunk in chunks {
            for def in &chunk.series_defs {
                if def.scope_id != chunk.scope_id {
                    return Err(ContractError::CrossScopePartViolation(
                        "LogicalSliceChunk SeriesDef scope_id mismatch",
                    ));
                }
                // The synchronous install publishes this staged state at the current WAL cut.
                state.apply_durable_definition(def, self.published_node_lsn)?;
                Self::restore_allocated_definition(&mut state.allocator, &state.directory, def)?;
            }
            if !prewritten {
                for s in &chunk.samples {
                    verify_slice_sample(header, s)?;
                    let first = state
                        .directory
                        .known_series_origin(chunk.scope_id, s.series_id)?;
                    verify_definition_origin(first, s.origin)?;
                }
                for ex in &chunk.exemplars {
                    verify_slice_exemplar(header, ex)?;
                    let first = state
                        .directory
                        .known_series_origin(chunk.scope_id, ex.series_id)?;
                    verify_definition_origin(first, ex.origin)?;
                }
            }
        }

        // Apply and validate coverage bounds BEFORE writing any L1/L0 part files
        // or advancing fence watermarks, so over-fragmented slices fail cleanly
        // without coarsening pending gaps, modifying committed_seq, or poisoning.
        let milestone = {
            let coverage = Arc::make_mut(&mut state.coverage);
            let milestone = if more_pages {
                let chunk = chunks
                    .last()
                    .ok_or(ContractError::InvalidArgument("empty backfill page"))?;
                let last_key = [
                    chunk
                        .samples
                        .last()
                        .map(|s| repair::page_key(chunk.scope_id, s)),
                    chunk
                        .exemplars
                        .last()
                        .map(|e| repair::exemplar_page_key(chunk.scope_id, e)),
                ]
                .into_iter()
                .flatten()
                .max()
                .ok_or(ContractError::InvalidArgument("empty backfill chunk"))?;
                coverage.record_backfill_page(BackfillCursor {
                    window,
                    after: last_key,
                })?
            } else if !covers_pending {
                // A full-time sequence subset fills only those sequences. Keep
                // the shared time gaps intact for the remaining history.
                coverage.record_committed_write(header.selector.seq_range, None)?;
                CoverageMilestone {
                    scope_group: coverage.scope_group,
                    tablet_id: tid,
                    epoch: coverage.epoch,
                    committed_seq: coverage.committed_seq,
                    remaining_pending_time_ranges: coverage.pending_time_ranges().to_vec(),
                    fully_caught_up: coverage.is_fully_caught_up(),
                }
            } else {
                coverage.install_backfill_slice(
                    (window == CoverageManifest::ALL_TIME).then_some(header.selector.seq_range),
                    window,
                )?
            };
            crate::manifest::validate_coverage_manifest_bounds(coverage)?;
            milestone
        };

        // Only the files may shrink. The authenticated chunks above still supply
        // the definitions, retry entries, coverage and last key of the page.
        // Each outstanding reservation owns a Weak from reservation through
        // publication. Another writer could still insert an older L1 tie between
        // our witness and this write. New reservations require exclusive access.
        let overlap = if changed_tablet.is_none()
            && end <= state.fence.committed_seq
            && Arc::weak_count(&self.wal) == usize::from(prewritten)
            && staged.as_ref().is_none_or(|s| {
                s.parts
                    .last()
                    .is_some_and(|p| p.meta.part_id.checked_add(1) == Some(self.next_part_id))
            }) {
            slice_overlap::find(self.fs.as_ref(), &self.root, state, chunks)?
        } else {
            None
        };
        let mut staged = staged;
        if let (Some(parts), Some(found)) = (&mut staged, &overlap) {
            parts.filter_rows(found, self.config.zstd_level)?;
        }

        let mut staged_next_part_id = self.next_part_id;
        let mut new_part_paths = Vec::new();
        for chunk in chunks {
            if (chunk.samples.is_empty() && chunk.exemplars.is_empty()) || prewritten {
                continue;
            }
            let (samples, exemplars) = overlap
                .as_ref()
                .and_then(|found| found.remaining(chunk))
                .unwrap_or_else(|| (chunk.samples.clone(), chunk.exemplars.clone()));
            if samples.is_empty() && exemplars.is_empty() {
                continue;
            }
            let part_id = staged_next_part_id;
            staged_next_part_id = staged_next_part_id
                .checked_add(1)
                .ok_or(ContractError::InvalidArgument("part_id overflow"))?;
            let path = self.root.join(l1_part_filename(part_id));
            let meta = match write_l1_part_file_with_exemplars(
                self.fs.as_ref(),
                &path,
                L1PartBuildParams {
                    part_id,
                    level: 1,
                    tablet_id: tid,
                    scope_id: chunk.scope_id,
                    hash_shard: (0, 0),
                    zstd_level: self.config.zstd_level,
                },
                samples,
                exemplars,
            ) {
                Ok(m) => m,
                Err(e) => {
                    if matches!(e, ContractError::StorageIo(_)) {
                        self.set_poisoned();
                    }
                    return Err(e);
                }
            };
            new_part_paths.push(path);
            Arc::make_mut(&mut state.l1_parts).insert(part_id, meta);
        }

        if state.fence.durable_seq < end {
            // The incoming range may begin *after* the live WAL suffix.
            // Materialize that suffix in the same manifest before advancing
            // the cut, so recovery never skips rows found only in the WAL.
            if !state.staging_samples.is_empty() || !state.staging_exemplars.is_empty() {
                let part_id = staged_next_part_id;
                staged_next_part_id = part_id
                    .checked_add(1)
                    .ok_or(ContractError::InvalidArgument("part_id overflow"))?;
                let path = self.root.join(l0_part_filename(part_id));
                let mut by_scope = BTreeMap::<_, L0ScopeInput>::new();
                for (scope, sample) in std::mem::take(&mut state.staging_samples) {
                    by_scope.entry(scope).or_default().samples.push(sample);
                }
                for (scope, ex) in std::mem::take(Arc::make_mut(&mut state.staging_exemplars)) {
                    by_scope.entry(scope).or_default().exemplars.push(ex);
                }
                let meta = write_l0_part_file_with_exemplars(
                    self.fs.as_ref(),
                    &path,
                    part_id,
                    tid,
                    by_scope,
                    self.config.zstd_level,
                )
                .inspect_err(|err| {
                    if matches!(err, ContractError::StorageIo(_)) {
                        self.set_poisoned();
                    }
                })?;
                Arc::make_mut(&mut state.l0_parts).insert(part_id, meta);
                new_part_paths.push(path);
                state.sealed_staging_count = 0;
                state.staging_has_mismatched_seq = false;
                state.replay_frames = None;
            }
            state.fence.durable_seq = end;
            state.fence.committed_seq = state.fence.committed_seq.max(end);
            state.fence.checkpoint_cut_seq = state.fence.checkpoint_cut_seq.max(end);
            state.fence.lineage = LineageHistory::starting_after(end);
            Arc::make_mut(&mut state.retry_ledger).clear_local_replications();
            staged_tracker.upsert_tablet_cut(tid, state.fence.checkpoint_cut_seq)?;
        }
        state.uncommitted_seq_bounds.retain_gt(end);

        // Reserved IDs predate this publication. Keep cleanup armed through
        // all validation, then hand ownership to the publication barrier:
        // an error after rename does not prove the files are unreferenced.
        let mut reserved = SeriesTimeBoundsStats::default();
        let root;
        let mut synced = None;
        if let Some(staged) = &mut staged {
            // Reuse only this pool's final, synced reservation after overlap
            // filtering. A mixed cut with a WAL suffix keeps the path barrier.
            if new_part_paths.is_empty() {
                root = self.root.clone();
                synced = Some(SyncedParts::new(staged.fs.as_ref(), &root));
            }
            for part in staged.parts.drain(..) {
                let meta = if let Some(outputs) = &mut synced {
                    outputs.take_staged_l1(part)
                } else {
                    new_part_paths.push(part.path);
                    part.meta
                };
                reserved.created(&meta.series_time_bounds);
                Arc::make_mut(&mut state.l1_parts).insert(meta.part_id, meta);
            }
        }
        self.publish_manifest_with_files(
            staged_tablets,
            Some(staged_tracker),
            staged_next_part_id,
            synced.map_or(PartOutputs::Paths(&new_part_paths), PartOutputs::Online),
            &obsolete_files,
            changed_tablet.as_slice(),
        )?;
        self.bounds_stats.created_indexes += reserved.created_indexes;
        self.bounds_stats.created_bytes += reserved.created_bytes;
        // Publication drops the previous state and catalog cut. Fold this tablet's
        // deltas now so an idle replica can page them without a subsequent write.
        if let Some(state) = self.tablets.get_mut(&tid) {
            state.flush_fast_indexes();
        }
        self.total_wal_syncs += 1;
        Ok(milestone)
    }
}

/// Checks a slice's chunk count and content digest.
fn verify_slice(
    header: &LogicalSliceHeader,
    chunks: &[LogicalSliceChunk],
    previous: Option<BackfillCursor>,
    more: bool,
) -> Result<()> {
    if chunks.len() != header.chunk_count as usize {
        return Err(ContractError::CorruptFormat(
            "LogicalSliceHeader chunk_count mismatch",
        ));
    }
    let after = previous.map(|cursor| cursor.after);
    let actual_digest = repair::page_digest(header, chunks, after, more);
    if actual_digest != header.content_sha256 {
        return Err(ContractError::SliceIntegrityMismatch(Box::new(
            SliceIntegrityMismatchError {
                tablet_id: header.selector.tablet_id,
                expected_sha256: header.content_sha256,
                actual_sha256: actual_digest,
            },
        )));
    }
    if more || previous.is_some() {
        let mut last = after;
        let mut last_chunk_key = after;
        for chunk in chunks {
            for sample in &chunk.samples {
                let key = repair::page_key(chunk.scope_id, sample);
                if last.is_some_and(|prior| prior >= key) {
                    return Err(ContractError::InvalidArgument("unordered backfill page"));
                }
                last = Some(key);
                last_chunk_key = Some(last_chunk_key.map_or(key, |cur| cur.max(key)));
            }
            let mut last_ex = after;
            for ex in &chunk.exemplars {
                let key = repair::exemplar_page_key(chunk.scope_id, ex);
                if after.is_some_and(|prior| key <= prior)
                    || last_ex.is_some_and(|prior| key < prior)
                {
                    return Err(ContractError::InvalidArgument(
                        "unordered backfill exemplar page",
                    ));
                }
                last_ex = Some(key);
                last_chunk_key = Some(last_chunk_key.map_or(key, |cur| cur.max(key)));
            }
        }
        // Retention may have removed the remaining rows since the previous page.
        // Only a terminal reply bound to this exact cursor may be empty.
        if (last_chunk_key == after && (more || !chunks.is_empty()))
            || previous.is_some_and(|cursor| cursor.window != header.selector.time_range)
        {
            return Err(ContractError::InvalidArgument(
                "invalid backfill page boundary",
            ));
        }
    }
    Ok(())
}

fn verify_definition_origin(first: OriginSeq, origin: OriginSeq) -> Result<()> {
    let cut = ReadWatermark::new(Epoch(origin.epoch), TabletSeq(origin.tablet_seq));
    if !first.is_visible_at(cut) {
        return Err(ContractError::InvalidArgument(
            "slice sample precedes its series definition",
        ));
    }
    Ok(())
}

fn verify_slice_sample(header: &LogicalSliceHeader, sample: &TimedSample) -> Result<()> {
    let selector = &header.selector;
    let range = selector.seq_range;
    if sample.origin.epoch == 0
        || sample.origin.tablet_seq < range.start.0
        || !selector.slot_range.contains(sample.series_id.slot())
        || !sample
            .origin
            .is_visible_at(ReadWatermark::new(header.source_epoch, range.end_inclusive))
        || !(selector.time_range.min_ts..=selector.time_range.max_ts).contains(&sample.timestamp_ms)
    {
        return Err(ContractError::InvalidArgument(
            "sample outside slice selector",
        ));
    }
    Ok(())
}

fn verify_slice_exemplar(header: &LogicalSliceHeader, ex: &TimedExemplar) -> Result<()> {
    validate_exemplar_labels(&ex.labels)?;
    let selector = &header.selector;
    let range = selector.seq_range;
    if ex.origin.epoch == 0
        || ex.origin.tablet_seq < range.start.0
        || !selector.slot_range.contains(ex.series_id.slot())
        || !ex
            .origin
            .is_visible_at(ReadWatermark::new(header.source_epoch, range.end_inclusive))
        || !(selector.time_range.min_ts..=selector.time_range.max_ts).contains(&ex.timestamp_ms)
    {
        return Err(ContractError::InvalidArgument(
            "exemplar outside slice selector",
        ));
    }
    Ok(())
}

pub(crate) struct StagedSlicePart {
    path: PathBuf,
    identity: hourwing_faultfs::Metadata,
    meta: SingleScopePartMeta,
}

impl StagedSlicePart {
    pub(crate) fn into_synced(self) -> (PathBuf, hourwing_faultfs::Metadata, SingleScopePartMeta) {
        (self.path, self.identity, self.meta)
    }

    fn check_identity(&self, fs: &impl Fs) -> Result<()> {
        let current = fs
            .metadata(&self.path)
            .map_err(|e| ContractError::StorageIo(format!("stat staged L1 part: {e}")))?;
        if current != self.identity {
            return Err(ContractError::InvalidArgument("staged L1 part changed"));
        }
        Ok(())
    }
}

/// Verified, immutable input and its unpublished files. The WAL coordinator
/// uniquely identifies one open pool, even across reopen at the same path.
pub struct StagedSliceParts<'a, F: Fs> {
    owner: std::sync::Weak<WalIo<F>>,
    fs: Arc<F>,
    epoch: Epoch,
    header: &'a LogicalSliceHeader,
    chunks: &'a [LogicalSliceChunk],
    dependencies: BTreeMap<SeriesId, SeriesDef>,
    previous: Option<BackfillCursor>,
    more_pages: bool,
    parts: Vec<StagedSlicePart>,
}

impl<F: Fs> StagedSliceParts<'_, F> {
    fn write_part(
        &mut self,
        path: PathBuf,
        params: L1PartBuildParams,
        samples: Vec<TimedSample>,
        exemplars: Vec<TimedExemplar>,
    ) -> Result<()> {
        let (bytes, meta) =
            crate::l1_part::encode_l1_part_bytes_with_exemplars(params, samples, exemplars)?;
        // Capture identity from our exclusive-create handle, never by
        // reopening a path that might already belong to another writer.
        let file = self
            .fs
            .open(&path, Open::NEW)
            .map_err(|e| ContractError::StorageIo(format!("create staged L1 part: {e}")))?;
        let persisted =
            hourwing_faultfs::write_all_at(&file, &bytes, 0).and_then(|()| file.sync_all());
        // Even a short write can leave a file behind. Arm cleanup only
        // when the handle proves which file we created.
        let identity = file
            .metadata()
            .map_err(|e| ContractError::StorageIo(format!("stat staged L1 part: {e}")))?;
        let complete = !identity.is_dir && identity.len == bytes.len() as u64;
        self.parts.push(StagedSlicePart {
            path,
            identity,
            meta,
        });
        persisted.map_err(|e| ContractError::StorageIo(format!("persist staged L1 part: {e}")))?;
        if !complete {
            return Err(ContractError::StorageIo("incomplete staged L1 part".into()));
        }
        Ok(())
    }

    /// Keep the existing call shape, but never unlink via a caller-supplied filesystem.
    pub fn discard(self, _fs: &F) {
        drop(self);
    }
}

impl<F: Fs> Drop for StagedSliceParts<'_, F> {
    fn drop(&mut self) {
        // Reopen can reclaim and reuse these names. Never clean up an old
        // reservation after its owner is gone, or once publication has begun.
        let Some(_owner) = self.owner.upgrade() else {
            return;
        };
        for part in &self.parts {
            if self
                .fs
                .metadata(&part.path)
                .is_ok_and(|m| m == part.identity)
            {
                let _ = self.fs.unlink(&part.path);
            }
        }
    }
}

/// Writes a slice's part files without the pool lock, under part ids reserved while no
/// online maintenance step held them (see [`PersistentTabletPool::slice_part_writer`]).
pub struct SlicePartWriter<F: Fs> {
    owner: std::sync::Weak<WalIo<F>>,
    fs: Arc<F>,
    root: PathBuf,
    zstd_level: i32,
    tablet_id: TabletId,
    epoch: Epoch,
    directory: Arc<ReplicaSeriesDirectory>,
    first_part_id: u64,
    reserved: u64,
}

impl<F: Fs> SlicePartWriter<F> {
    pub fn fs(&self) -> &F {
        self.fs.as_ref()
    }

    /// The epoch the tablet was installed at when the ids were reserved; installation must
    /// still find it there.
    pub fn epoch(&self) -> Epoch {
        self.epoch
    }

    /// Verifies the slice and writes one L1 part per non-empty chunk.
    pub fn write<'a>(
        self,
        header: &'a LogicalSliceHeader,
        chunks: &'a [LogicalSliceChunk],
    ) -> Result<StagedSliceParts<'a, F>> {
        self.write_backfill_page(header, chunks, None, false)
    }

    /// Check the request and response boundaries before creating any files.
    pub fn write_backfill_page<'a>(
        self,
        header: &'a LogicalSliceHeader,
        chunks: &'a [LogicalSliceChunk],
        previous: Option<BackfillCursor>,
        more: bool,
    ) -> Result<StagedSliceParts<'a, F>> {
        // Keep the reservation weak while idle, but pin the directory lock
        // across every create, sync and rollback once the writer starts.
        let _owner = self.owner.upgrade().ok_or(ContractError::InvalidArgument(
            "slice part reservation mismatch",
        ))?;
        if header.selector.tablet_id != self.tablet_id
            || chunks
                .iter()
                .filter(|c| !c.samples.is_empty() || !c.exemplars.is_empty())
                .count() as u64
                != self.reserved
        {
            return Err(ContractError::InvalidArgument(
                "slice part reservation mismatch",
            ));
        }
        verify_slice(header, chunks, previous, more)?;
        let mut dependencies = BTreeMap::new();
        for chunk in chunks {
            let known: BTreeMap<_, _> = chunk
                .series_defs
                .iter()
                .map(|def| (def.series_id, def.first_origin))
                .collect();
            for sample in &chunk.samples {
                verify_slice_sample(header, sample)?;
                if let Some(&first) = known.get(&sample.series_id) {
                    verify_definition_origin(first, sample.origin)?;
                } else {
                    let first = self
                        .directory
                        .known_series_origin(chunk.scope_id, sample.series_id)?;
                    verify_definition_origin(first, sample.origin)?;
                    if let std::collections::btree_map::Entry::Vacant(entry) =
                        dependencies.entry(sample.series_id)
                    {
                        entry.insert(self.directory.get(sample.series_id).ok_or(
                            ContractError::UnknownSeriesId {
                                tablet_id: self.tablet_id,
                                scope_id: chunk.scope_id,
                                series_id: sample.series_id,
                            },
                        )?);
                    }
                }
            }
            for ex in &chunk.exemplars {
                verify_slice_exemplar(header, ex)?;
                if let Some(&first) = known.get(&ex.series_id) {
                    verify_definition_origin(first, ex.origin)?;
                } else {
                    let first = self
                        .directory
                        .known_series_origin(chunk.scope_id, ex.series_id)?;
                    verify_definition_origin(first, ex.origin)?;
                    if let std::collections::btree_map::Entry::Vacant(entry) =
                        dependencies.entry(ex.series_id)
                    {
                        entry.insert(self.directory.get(ex.series_id).ok_or(
                            ContractError::UnknownSeriesId {
                                tablet_id: self.tablet_id,
                                scope_id: chunk.scope_id,
                                series_id: ex.series_id,
                            },
                        )?);
                    }
                }
            }
        }
        let mut staged = StagedSliceParts {
            owner: self.owner,
            fs: self.fs.clone(),
            epoch: self.epoch,
            header,
            chunks,
            dependencies,
            previous,
            more_pages: more,
            parts: Vec::new(),
        };
        let mut part_id = self.first_part_id;
        for chunk in chunks
            .iter()
            .filter(|chunk| !chunk.samples.is_empty() || !chunk.exemplars.is_empty())
        {
            let path = self.root.join(l1_part_filename(part_id));
            staged.write_part(
                path,
                L1PartBuildParams {
                    part_id,
                    level: 1,
                    tablet_id: self.tablet_id,
                    scope_id: chunk.scope_id,
                    hash_shard: (0, 0),
                    zstd_level: self.zstd_level,
                },
                chunk.samples.clone(),
                chunk.exemplars.clone(),
            )?;
            part_id += 1;
        }
        Ok(staged)
    }
}

impl<F: Fs, C: Clock> PersistentTabletPool<F, C> {
    /// Reserves part ids for the non-empty chunks of a slice of `tablet_id` at `epoch`, so that
    /// their files can be written outside the pool lock. Refused while an online maintenance
    /// step runs, because it allocates part ids from its own copy of the counter.
    pub fn slice_part_writer(
        &mut self,
        tablet_id: TabletId,
        epoch: Epoch,
        chunks: &[LogicalSliceChunk],
    ) -> Result<SlicePartWriter<F>> {
        self.check_not_poisoned()?;
        if self.online_maintenance {
            return Err(ContractError::InvalidArgument(
                "online maintenance in progress",
            ));
        }
        let state = self
            .tablets
            .get(&tablet_id)
            .ok_or(ContractError::UnknownTablet(tablet_id))?;
        if state.fence.installed_epoch != epoch || state.fence.fenced_epoch != epoch {
            return Err(ContractError::StaleEpoch {
                tablet_id,
                request_epoch: epoch,
                fenced_epoch: state.fence.fenced_epoch,
            });
        }
        let reserved = chunks
            .iter()
            .filter(|c| !c.samples.is_empty() || !c.exemplars.is_empty())
            .count() as u64;
        let first_part_id = self.next_part_id;
        self.next_part_id = first_part_id
            .checked_add(reserved)
            .ok_or(ContractError::InvalidArgument("part_id overflow"))?;
        Ok(SlicePartWriter {
            owner: Arc::downgrade(&self.wal),
            fs: Arc::clone(&self.fs),
            root: self.root.clone(),
            zstd_level: self.config.zstd_level,
            tablet_id,
            epoch,
            directory: Arc::clone(&state.directory),
            first_part_id,
            reserved,
        })
    }

    /// Installs a slice whose part files [`SlicePartWriter::write`] produced. Needs exclusive
    /// storage only to publish the manifest.
    pub fn install_staged_slice(
        &mut self,
        header: &LogicalSliceHeader,
        chunks: &[LogicalSliceChunk],
        staged: StagedSliceParts<'_, F>,
    ) -> Result<CoverageMilestone> {
        if staged.previous.is_some() || staged.more_pages {
            return Err(ContractError::InvalidArgument("expected a complete slice"));
        }
        self.install_slice_with_registration(header, chunks, None, Some(staged))
    }

    pub fn install_backfill_page(
        &mut self,
        header: &LogicalSliceHeader,
        chunks: &[LogicalSliceChunk],
        staged: StagedSliceParts<'_, F>,
        previous: Option<BackfillCursor>,
        more: bool,
    ) -> Result<CoverageMilestone> {
        self.try_install_backfill_page(header, chunks, staged, previous, more)?
            .ok_or_else(|| ContractError::StorageIo("backfill paused for identity paging".into()))
    }

    /// Recheck under exclusive publication access. On pressure, discard
    /// unpublished files and leave the exact same page pending for retry.
    pub fn try_install_backfill_page(
        &mut self,
        header: &LogicalSliceHeader,
        chunks: &[LogicalSliceChunk],
        staged: StagedSliceParts<'_, F>,
        previous: Option<BackfillCursor>,
        more: bool,
    ) -> Result<Option<CoverageMilestone>> {
        if staged.previous != previous || staged.more_pages != more {
            return Err(ContractError::InvalidArgument(
                "backfill page boundary mismatch",
            ));
        }
        if self.check_identity_pressure() {
            return Ok(None);
        }
        self.install_slice_with_registration(header, chunks, None, Some(staged))
            .map(Some)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hourwing_faultfs::{Action, CrashFs, FaultFs, Op, PathMatch, Rule};
    use hourwing_tablet_contract::lease::SimClock;
    use hourwing_tablet_contract::{SampleValue, SlotRange, SubBatchId};

    // Count even transient clones dropped before prepare returns. Keep the
    // counter local to this thread so concurrent tests cannot perturb it.
    thread_local! {
        static STAGING_CLONES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
        pub(super) static SAMPLE_DIRECTORY_LOOKUPS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }

    impl Clone for StagingRows {
        fn clone(&self) -> Self {
            STAGING_CLONES.set(STAGING_CLONES.get() + 1);
            Self {
                chunks: self.chunks.clone(),
                len: self.len,
                compact_len: self.compact_len,
            }
        }
    }

    const COMMIT_BATCH: [(TabletId, Epoch, TabletSeq); 2] = [
        (TabletId(1), Epoch(1), TabletSeq(1)),
        (TabletId(2), Epoch(1), TabletSeq(1)),
    ];

    #[test]
    fn legacy_empty_writes_require_an_unambiguous_origin() {
        let clock = Arc::new(SimClock::default());
        let config = TabletPoolConfig::default();
        let tid = TabletId(1);
        let group = ScopeGroupId::SHARED;
        let slots = SlotRange::new(0, 63).unwrap();
        for (role, epoch) in [
            (TabletRole::Primary, Epoch(1)),
            (TabletRole::Secondary, Epoch(1)),
            (TabletRole::Secondary, Epoch(2)),
        ] {
            let fs = CrashFs::new();
            let mut pool =
                PersistentTabletPool::open(fs.clone(), "/legacy", clock.clone(), config).unwrap();
            pool.register_tablet(TabletRegistration::standard(
                group,
                tid,
                slots,
                epoch,
                role,
                CoverageManifest::new_full(group, tid, slots, epoch),
            ))
            .unwrap();
            // Bypass admission to model records written by older versions.
            let payload = if role == TabletRole::Primary {
                WalRecordPayload::PrimaryWrite {
                    recorded_at: MonoMillis(0),
                    sub_batch_id: SubBatchId(1),
                    payload_sha256: [1; 32],
                    series_defs: vec![],
                    samples: vec![],
                    exemplars: Vec::new(),
                }
            } else {
                WalRecordPayload::SecondaryReplicate {
                    recorded_at: MonoMillis(0),
                    sub_batch_id: SubBatchId(1),
                    payload_sha256: [1; 32],
                    inline_series_defs: vec![],
                    samples: vec![],
                    piggybacked_committed_seq: TabletSeq::ZERO,
                    exemplars: Vec::new(),
                }
            };
            pool.append_wal_or_poison(&[(tid, epoch, TabletSeq(1), ScopeId(2), payload)])
                .unwrap();
            drop(pool);
            let reopened = PersistentTabletPool::open(
                fs.crash_image().recover(),
                "/legacy",
                clock.clone(),
                config,
            );
            if epoch == Epoch(2) {
                assert!(matches!(
                    reopened,
                    Err(ContractError::CorruptFormat(
                        "ambiguous origin epoch for empty replication WAL record"
                    ))
                ));
                continue;
            }
            let mut pool = reopened.unwrap();
            assert_eq!(
                pool.tablet_fence_state(tid)
                    .unwrap()
                    .lineage
                    .epoch_of(TabletSeq(1)),
                Some(epoch)
            );
            if role == TabletRole::Primary {
                pool.advance_incumbent_epoch(tid, Epoch(2)).unwrap();
                assert!(pool.pending_primary_replication(tid, Epoch(2)).is_err());
            }
        }
    }

    fn seed_commit_batch(pool: &mut PersistentTabletPool<CrashFs, SimClock>) -> [SeriesId; 2] {
        let sub_batches = [(TabletId(1), 0, 63), (TabletId(2), 64, 127)].map(
            |(tablet, first_slot, last_slot)| {
                let slots = SlotRange::new(first_slot, last_slot).unwrap();
                pool.register_tablet(TabletRegistration::standard(
                    ScopeGroupId::SHARED,
                    tablet,
                    slots,
                    Epoch(1),
                    TabletRole::Primary,
                    CoverageManifest::new_full(ScopeGroupId::SHARED, tablet, slots, Epoch(1)),
                ))
                .unwrap();
                let (def, _) = pool
                    .allocate_series(
                        tablet,
                        ScopeId(2),
                        SlotId(first_slot),
                        vec![CanonicalLabel::new("__name__", "commit_batch").unwrap()],
                        OriginSeq::ZERO,
                    )
                    .unwrap();
                TabletWriteSubBatch {
                    tablet_id: tablet,
                    epoch: Epoch(1),
                    scope_id: ScopeId(2),
                    sub_batch_id: SubBatchId(u128::from(tablet.0)),
                    payload_sha256: [0; 32],
                    samples: vec![(
                        def.series_id,
                        1_000,
                        SampleValue::Float(f64::from(first_slot)),
                    )],
                    series_defs: vec![def],
                    exemplars: Vec::new(),
                }
            },
        );
        let ids = std::array::from_fn(|i| sub_batches[i].samples[0].0);
        let outcome = pool.submit_node_write_batch(NodeWriteBatch {
            sub_batches: Vec::from(sub_batches),
        });
        assert_eq!(outcome.results.len(), 2);
        for result in outcome.results {
            assert_eq!(result.unwrap().receipt.tablet_seq, TabletSeq(1));
        }
        ids
    }

    #[test]
    fn backfill_reuses_the_staged_part_sync_and_recovers_at_publication_barriers() {
        use crate::manifest::MANIFEST_TEMP_FILENAME;
        let clock = Arc::new(SimClock::default());
        let config = TabletPoolConfig::default();
        let root = Path::new("/joining");
        let open =
            |fs| PersistentTabletPool::open_product(fs, root, clock.clone(), config).unwrap();
        let mut source = open(CrashFs::new());
        source.enable_catalog_v2();
        let [series, _] = seed_commit_batch(&mut source);
        source.advance_committed_batch(&COMMIT_BATCH).unwrap();
        let (tid, epoch, cut) = COMMIT_BATCH[0];
        let slots = SlotRange::new(0, 63).unwrap();
        let (header, chunks) = source
            .export_logical_slice(&LogicalSliceSelector {
                scope_group: ScopeGroupId::SHARED,
                tablet_id: tid,
                slot_range: slots,
                scope_filter: None,
                seq_range: SeqRange::new(TabletSeq::FIRST, cut).unwrap(),
                time_range: CoverageManifest::ALL_TIME,
            })
            .unwrap();
        let fs = CrashFs::new();
        let mut pool = open(fs.clone());
        pool.enable_catalog_v2();
        pool.initialize_empty_manifest().unwrap();
        let enrollment = source.export_enrollment(tid, epoch).unwrap();
        let group = ScopeGroupId::SHARED;
        let pending = CoverageManifest::new_enrolling_with_backfill(
            group,
            tid,
            slots,
            epoch,
            enrollment.cut,
            Some(CoverageManifest::ALL_TIME),
            hourwing_tablet_contract::NodeId(1),
        )
        .unwrap();
        let fresh = TabletRegistration::backfilling_secondary(
            group,
            tid,
            slots,
            epoch,
            enrollment.cut,
            enrollment.max_local_by_slot,
            pending.clone(),
        )
        .with_retry_ledger(enrollment.retry_ledger);
        pool.apply_catalog_changes_with_report(vec![CatalogChange::Enroll {
            rejoin: None,
            fresh: Box::new(fresh),
        }])
        .unwrap()
        .pop()
        .unwrap()
        .unwrap();
        let before = pool.manifest_seq();
        let seed = fs.crash_image();
        fs.start_recording(128).unwrap();
        let staged = pool
            .slice_part_writer(tid, epoch, &chunks)
            .unwrap()
            .write_backfill_page(&header, &chunks, None, false)
            .unwrap();
        let path = staged.parts[0].path.clone();
        let publish = fs.steps().len();
        assert!(
            pool.try_install_backfill_page(&header, &chunks, staged, None, false)
                .unwrap()
                .unwrap()
                .fully_caught_up
        );
        let check = |disk: CrashFs, expected: Option<bool>| {
            let recovered = open(disk);
            let coverage = recovered.tablet_coverage(tid).unwrap();
            let published = recovered.manifest_seq() == before + 1;
            if let Some(expected) = expected {
                assert_eq!(published, expected);
            }
            if published {
                assert!(coverage.is_fully_caught_up());
                let view = recovered
                    .open_read_view(tid, ScopeId(2), ReadWatermark::new(epoch, cut))
                    .unwrap();
                assert_eq!(
                    view.query_series_samples(series, CoverageManifest::ALL_TIME)
                        .unwrap(),
                    chunks[0].samples
                );
            } else {
                assert_eq!(recovered.manifest_seq(), before);
                assert_eq!(*coverage, pending);
                assert!(recovered.l1_parts(tid).unwrap().is_empty());
            }
        };
        let steps = fs.steps();
        let part_syncs = |range: &[hourwing_faultfs::Step]| {
            range
                .iter()
                .filter(|s| s.op == Op::SyncAll && s.path == path)
                .count()
        };
        assert_eq!(part_syncs(&steps[..publish]), 1);
        assert_eq!(part_syncs(&steps[publish..]), 0);
        let mut barriers = 0;
        for step in &steps {
            match step.op {
                Op::SyncDir => barriers += 1,
                Op::Rename => {
                    assert_eq!(barriers, 1);
                    // Either root can survive between rename and the directory sync.
                    for image in step.namespace_images(16).unwrap() {
                        check(image.recover(), None);
                    }
                }
                Op::Unlink => assert_eq!(barriers, 2),
                Op::SyncAll if step.path == root.join(MANIFEST_TEMP_FILENAME) => {
                    assert_eq!(barriers, 1)
                }
                Op::SyncAll => assert_eq!(barriers, 0),
                _ => continue,
            }
            check(step.durable_image().recover(), Some(barriers >= 2));
        }
        assert_eq!(barriers, 3);
        check(fs.crash_image().recover(), Some(true));

        // Count only the directory barriers preceding this publication on reopen.
        let disk = seed.recover();
        disk.start_recording(128).unwrap();
        drop(open(disk.clone()));
        let prior = disk
            .steps()
            .iter()
            .filter(|s| s.op == Op::SyncDir && s.path == root)
            .count() as u64;
        for (op, file, nth, published) in [
            (Op::SyncAll, path.clone(), 1, false),
            (Op::Open, path.clone(), 2, false),
            (Op::FileMetadata, path.clone(), 2, false),
            (Op::SyncDir, root.to_owned(), prior + 1, false),
            (Op::SyncAll, root.join(MANIFEST_TEMP_FILENAME), 1, false),
            (Op::Rename, root.join(MANIFEST_TEMP_FILENAME), 1, false),
            (Op::SyncDir, root.to_owned(), prior + 2, false),
            (Op::SyncDir, root.to_owned(), prior + 3, true),
        ] {
            let disk = seed.recover();
            let staging = op == Op::SyncAll && file == path;
            let mut rule = Rule::once(op, PathMatch::Exact(file), Action::Eio);
            rule.nth = Some(nth);
            let faults = FaultFs::new(disk.clone(), 1, vec![rule]).unwrap();
            let mut pool =
                PersistentTabletPool::open_product(faults.clone(), root, clock.clone(), config)
                    .unwrap();
            let write = pool
                .slice_part_writer(tid, epoch, &chunks)
                .unwrap()
                .write_backfill_page(&header, &chunks, None, false);
            if staging {
                assert!(matches!(write, Err(ContractError::StorageIo(_))));
                assert!(faults.sync_dir(root).is_err());
            } else {
                assert!(matches!(
                    pool.try_install_backfill_page(&header, &chunks, write.unwrap(), None, false),
                    Err(ContractError::StorageIo(_))
                ));
                assert!(pool.is_poisoned());
            }
            assert_eq!(faults.faults().len(), 1);
            drop(pool);
            check(disk.crash_image().recover(), Some(published));
            // A process restart can see a rename whose directory sync failed.
            let renamed = op == Op::SyncDir && nth == prior + 2;
            check(disk.process_restart(), Some(published || renamed));
        }
    }

    #[test]
    fn pending_primary_replication_rejects_missing_or_ambiguous_replacements() {
        let tid = TabletId(1);
        // Each tuple is (WAL epoch, sequence, sample epoch). The live lineage
        // requires exactly (2, 2, 2), even though the sender has advanced to 3.
        for (case, suffix) in [
            ("only the discarded tail", &[][..]),
            ("gap", &[(2, 3, 2)]),
            ("wrong lineage", &[(3, 2, 3)]),
            ("wrong sample origin", &[(2, 2, 1)]),
            ("duplicate", &[(2, 2, 2), (2, 2, 2)]),
            ("old frame after live data", &[(2, 2, 2), (1, 2, 1)]),
        ] {
            let mut pool = PersistentTabletPool::open(
                CrashFs::new(),
                "/pending-reuse",
                Arc::new(SimClock::default()),
                TabletPoolConfig::default(),
            )
            .unwrap();
            let [series_id, _] = seed_commit_batch(&mut pool);
            pool.advance_committed_seq(tid, Epoch(1), TabletSeq(1))
                .unwrap();
            let record = |epoch, seq, origin| {
                let payload = WalRecordPayload::PrimaryWrite {
                    recorded_at: MonoMillis(0),
                    sub_batch_id: SubBatchId(2),
                    payload_sha256: [2; 32],
                    series_defs: vec![],
                    samples: vec![TimedSample {
                        series_id,
                        timestamp_ms: 2000,
                        start_timestamp_ms: 0,
                        value: SampleValue::Float(2.0),
                        origin: OriginSeq::new(Epoch(origin), TabletSeq(seq), 0),
                    }],
                    exemplars: Vec::new(),
                };
                (tid, Epoch(epoch), TabletSeq(seq), ScopeId(2), payload)
            };
            pool.append_wal_or_poison(&[record(1, 2, 1)]).unwrap();
            // Model a manifest that retained the old WAL but replaced its tail.
            pool.advance_incumbent_epoch(tid, Epoch(2)).unwrap();
            pool.tablets
                .get_mut(&tid)
                .unwrap()
                .fence
                .record_durable_write(Epoch(2), TabletSeq(2), &[])
                .unwrap();
            for &(epoch, seq, origin) in suffix {
                pool.append_wal_or_poison(&[record(epoch, seq, origin)])
                    .unwrap();
            }
            pool.advance_incumbent_epoch(tid, Epoch(3)).unwrap();
            assert!(
                matches!(
                    pool.pending_primary_replication(tid, Epoch(3)),
                    Err(ContractError::CorruptFormat(_))
                ),
                "{case}"
            );
        }
    }

    #[test]
    fn sealing_both_identity_indexes_survives_a_concurrent_wal_reservation() {
        let root = tempfile::tempdir().unwrap();
        let mut pool = PersistentTabletPool::open(
            CrashFs::new(),
            "/seal-pending",
            Arc::new(SimClock::new(0)),
            TabletPoolConfig::default(),
        )
        .unwrap();
        let [original, _] = seed_commit_batch(&mut pool);
        pool.advance_committed_batch(&COMMIT_BATCH).unwrap();
        let tablet = TabletId(1);
        let state = &pool.tablets[&tablet];
        let plans = [
            state.directory.page_plan(1).unwrap(),
            state.allocator.as_ref().unwrap().page_plan(1).unwrap(),
        ]
        .map(|plan| (tablet, identity::Plan::Seal(plan)));
        let (ready, errors) = identity::prepare(
            &hourwing_faultfs::RealFs::default(),
            root.path(),
            Vec::from(plans),
        );
        assert_eq!(errors, 0);
        assert_eq!(ready.len(), 2);

        let (def, _) = pool
            .allocate_series(
                tablet,
                ScopeId(2),
                SlotId(0),
                vec![CanonicalLabel::new("__name__", "after_seal").unwrap()],
                OriginSeq::ZERO,
            )
            .unwrap();
        let added = def.series_id;
        let batch = NodeWriteBatch {
            sub_batches: vec![TabletWriteSubBatch {
                tablet_id: tablet,
                epoch: Epoch(1),
                scope_id: ScopeId(2),
                sub_batch_id: SubBatchId(2),
                payload_sha256: [2; 32],
                series_defs: vec![def],
                samples: vec![(added, 2000, SampleValue::Float(2.0))],
                exemplars: Vec::new(),
            }],
        };
        let PreparedWriteBatch::Pending { flush, .. } =
            pool.prepare_node_write_batch_for_replicate(batch, &[])
        else {
            panic!("expected a pending new ID");
        };
        pool.install_identity_pages(&ready, errors);
        let written = pool.identity_seal_bytes();
        assert!(written.0 > 0);
        // Both unpinned representations can share the seal, but the live
        // directory still exposes only the previously committed ID.
        assert_eq!(pool.identity_page_stats(), (1, 1, 0));
        assert_eq!(pool.tablets[&tablet].directory.len(), 1);
        assert!(pool.tablets[&tablet].directory.contains_series(original));
        assert!(!pool.tablets[&tablet].directory.contains_series(added));
        // The old bases no longer match. Reject both stale pages without
        // breaking the shared directory or allocator in the queue.
        pool.install_identity_pages(&ready, errors);
        assert_eq!(pool.identity_seal_bytes(), written);
        drop(ready);
        let pending = &pool.pending_tablets[&tablet].1;
        assert_eq!(
            pending.directory(&pool.tablets[&tablet]).paged_identities(),
            1
        );
        assert_eq!(
            pending
                .allocator_override()
                .unwrap_or(&pool.tablets[&tablet].allocator)
                .as_ref()
                .unwrap()
                .paged_identities(),
            1
        );
        let next = prepare_existing_row(&mut pool, added, 3);
        let (first, _) = flush.flush_durable_for_replicate().unwrap();
        pool.publish_wal_up_to(&first);
        assert_eq!(pool.identity_page_stats(), (1, 1, 0));
        pool.publish_wal_up_to(&next.flush_durable().unwrap());
        assert_eq!(pool.identity_page_stats(), (1, 1, 0));
        let state = &pool.tablets[&tablet];
        for id in [original, added] {
            let visible = state.directory.get(id).unwrap();
            assert_eq!(state.allocator.as_ref().unwrap().get(id), Some(visible));
        }
    }

    #[test]
    fn freshly_installed_samples_reuse_only_matching_validated_ids() {
        let tablet = TabletId(1);
        let scope = ScopeId(2);
        let epoch = Epoch(1);
        let slots = SlotRange::new(0, 63).unwrap();
        let new_pool = |role| {
            let mut pool = PersistentTabletPool::open(
                CrashFs::new(),
                "/witness",
                Arc::new(SimClock::default()),
                TabletPoolConfig::default(),
            )
            .unwrap();
            pool.register_tablet(TabletRegistration::standard(
                ScopeGroupId::SHARED,
                tablet,
                slots,
                epoch,
                role,
                CoverageManifest::new_full(ScopeGroupId::SHARED, tablet, slots, epoch),
            ))
            .unwrap();
            pool
        };
        let mut primary = new_pool(TabletRole::Primary);
        let mut secondary = new_pool(TabletRole::Secondary);
        let definitions: Vec<_> = (0..128)
            .map(|number| {
                primary
                    .allocate_series(
                        tablet,
                        scope,
                        SlotId(0),
                        vec![CanonicalLabel::new("__name__", format!("sensor_{number}")).unwrap()],
                        OriginSeq::ZERO,
                    )
                    .unwrap()
                    .0
            })
            .collect();
        let first = definitions[0].series_id;
        let missing = SeriesId::encode(SlotId(0), 129).unwrap();
        let base = TabletWriteSubBatch {
            tablet_id: tablet,
            epoch,
            scope_id: scope,
            sub_batch_id: SubBatchId(1),
            payload_sha256: [1; 32],
            samples: definitions
                .iter()
                .map(|def| (def.series_id, 101, SampleValue::Float(1.0)))
                .collect(),
            series_defs: definitions,
            exemplars: Vec::new(),
        };
        let submit = |sub| NodeWriteBatch {
            sub_batches: vec![sub],
        };
        let deliver = |frame| NodeReplicateBatch {
            frames: vec![frame],
        };
        let mut invalid = base.clone();
        invalid.samples[127].0 = missing;
        assert!(matches!(
            primary.submit_node_write_batch(submit(invalid)).results[0],
            Err(ContractError::UnknownSeriesId { .. })
        ));
        SAMPLE_DIRECTORY_LOOKUPS.set(0);
        let (accepted, mut payloads) =
            primary.submit_node_write_batch_for_replicate(submit(base), &[]);
        assert_eq!(
            accepted.results[0].as_ref().unwrap().receipt.tablet_seq,
            TabletSeq(1)
        );
        let (inline_series_defs, samples, exemplars) = payloads.pop().unwrap().unwrap();
        let frame = TabletReplicateFrame {
            tablet_id: tablet,
            epoch,
            scope_id: scope,
            tablet_seq: TabletSeq(1),
            sub_batch_id: SubBatchId(1),
            payload_sha256: [1; 32],
            inline_series_defs,
            samples: samples.into_timed_samples(),
            piggybacked_committed_seq: TabletSeq(1),
            exemplars,
        };
        let mut wrong_origin = frame.clone();
        wrong_origin.samples[127].origin = OriginSeq::new(epoch, TabletSeq(2), 0);
        assert!(matches!(
            secondary
                .apply_node_replicate_batch(deliver(wrong_origin))
                .results[0],
            Err(ContractError::CorruptFormat(_))
        ));
        secondary
            .apply_node_replicate_batch(deliver(frame.clone()))
            .results
            .pop()
            .unwrap()
            .unwrap();
        assert_eq!(SAMPLE_DIRECTORY_LOOKUPS.get(), 0);

        // A retry has not staged its supplied definitions. Even an exact
        // positional match must first exist in the durable directory.
        let mut forged = frame;
        forged.inline_series_defs[0].series_id = missing;
        forged.samples[0].series_id = missing;
        assert!(matches!(
            secondary
                .apply_node_replicate_batch(deliver(forged))
                .results[0],
            Err(ContractError::UnknownSeriesId { .. })
        ));

        let fresh = SeriesDef::new(
            scope,
            missing,
            vec![CanonicalLabel::new("__name__", "sensor_latest").unwrap()],
            OriginSeq::ZERO,
        )
        .unwrap();
        let mixed = TabletWriteSubBatch {
            tablet_id: tablet,
            epoch,
            scope_id: scope,
            sub_batch_id: SubBatchId(2),
            payload_sha256: [2; 32],
            samples: vec![
                (first, 102, SampleValue::Float(2.0)),
                (missing, 102, SampleValue::Float(3.0)),
                (first, 102, SampleValue::Float(4.0)),
            ],
            series_defs: vec![fresh],
            exemplars: Vec::new(),
        };
        let mut crossed = mixed.clone();
        crossed.scope_id = ScopeId(3);
        crossed.series_defs[0].scope_id = crossed.scope_id;
        assert!(matches!(
            primary.submit_node_write_batch(submit(crossed)).results[0],
            Err(ContractError::SeriesDefinitionConflict { .. })
        ));
        SAMPLE_DIRECTORY_LOOKUPS.set(0);
        let (accepted, mut payloads) =
            primary.submit_node_write_batch_for_replicate(submit(mixed), &[]);
        assert_eq!(SAMPLE_DIRECTORY_LOOKUPS.get(), 2);
        assert_eq!(
            accepted.results[0].as_ref().unwrap().receipt.tablet_seq,
            TabletSeq(2)
        );
        let (defs, rows, exemplars) = payloads.pop().unwrap().unwrap();
        let rows = rows.into_timed_samples();
        assert_eq!(rows[2].origin.ordinal, 1);
        let next = TabletReplicateFrame {
            tablet_id: tablet,
            epoch,
            scope_id: scope,
            tablet_seq: TabletSeq(2),
            sub_batch_id: SubBatchId(2),
            payload_sha256: [2; 32],
            inline_series_defs: defs,
            samples: rows,
            piggybacked_committed_seq: TabletSeq(2),
            exemplars,
        };
        let mut crossed = next.clone();
        crossed.scope_id = ScopeId(3);
        crossed.inline_series_defs[0].scope_id = crossed.scope_id;
        assert!(matches!(
            secondary
                .apply_node_replicate_batch(deliver(crossed))
                .results[0],
            Err(ContractError::SeriesDefinitionConflict { .. })
        ));
        SAMPLE_DIRECTORY_LOOKUPS.set(0);
        secondary
            .apply_node_replicate_batch(deliver(next))
            .results
            .pop()
            .unwrap()
            .unwrap();
        assert_eq!(SAMPLE_DIRECTORY_LOOKUPS.get(), 2);
    }

    #[test]
    fn primary_replication_matches_full_ordinal_counting_for_sorted_and_repeated_ids() {
        let mut pool = PersistentTabletPool::open(
            CrashFs::new(),
            "/ordinals",
            Arc::new(SimClock::new(0)),
            TabletPoolConfig::default(),
        )
        .unwrap();
        let [a, _] = seed_commit_batch(&mut pool);
        let (def, _) = pool
            .allocate_series(
                TabletId(1),
                ScopeId(2),
                SlotId(0),
                vec![CanonicalLabel::new("__name__", "second").unwrap()],
                OriginSeq::ZERO,
            )
            .unwrap();
        let b = def.series_id;
        assert!(a < b);
        let mut defs = vec![def];
        let cases: &[&[(SeriesId, i64)]] = &[
            &[(a, 10), (b, 10)],
            &[(a, 20), (b, 10)],
            &[(b, 10), (a, 10)],
            &[(a, 10), (a, 10), (a, 20), (a, 10)],
            &[(a, 10), (b, 10), (a, 10), (b, 20), (b, 10)],
        ];
        for (index, &points) in cases.iter().enumerate() {
            let seq = index as u64 + 2;
            let batch = NodeWriteBatch {
                sub_batches: vec![TabletWriteSubBatch {
                    tablet_id: TabletId(1),
                    epoch: Epoch(1),
                    scope_id: ScopeId(2),
                    sub_batch_id: SubBatchId(u128::from(seq)),
                    payload_sha256: [seq as u8; 32],
                    series_defs: std::mem::take(&mut defs),
                    samples: points
                        .iter()
                        .enumerate()
                        .map(|(i, &(sid, ts))| (sid, ts, SampleValue::Float(i as f64)))
                        .collect(),
                    exemplars: Vec::new(),
                }],
            };
            let (outcome, payloads) = pool.submit_node_write_batch_for_replicate(batch, &[]);
            assert_eq!(
                outcome.results[0].as_ref().unwrap().receipt.tablet_seq,
                TabletSeq(seq)
            );
            let rows = payloads[0].as_ref().unwrap().1.to_timed_samples();
            let mut reference = SubBatchOrdinals::with_capacity(points.len());
            assert_eq!(rows.len(), points.len());
            for (i, (&(sid, ts), row)) in points.iter().zip(&rows).enumerate() {
                assert_eq!((row.series_id, row.timestamp_ms), (sid, ts));
                assert_eq!(row.value, SampleValue::Float(i as f64));
                assert_eq!(
                    row.origin,
                    OriginSeq::new(Epoch(1), TabletSeq(seq), reference.assign(sid, ts))
                );
            }
        }
    }

    fn prepare_existing_row(
        pool: &mut PersistentTabletPool<CrashFs, SimClock>,
        series: SeriesId,
        seq: u64,
    ) -> PreparedWalFlush<CrashFs> {
        let batch = NodeWriteBatch {
            sub_batches: vec![TabletWriteSubBatch {
                tablet_id: TabletId(1),
                epoch: Epoch(1),
                scope_id: ScopeId(2),
                sub_batch_id: SubBatchId(u128::from(seq)),
                payload_sha256: [seq as u8; 32],
                series_defs: Vec::new(),
                samples: vec![(series, seq as i64 * 1_000, SampleValue::Float(seq as f64))],
                exemplars: Vec::new(),
            }],
        };
        let PreparedWriteBatch::Pending {
            flush,
            tentative_results,
            ..
        } = pool.prepare_node_write_batch_for_replicate(batch, &[])
        else {
            panic!("expected a pending write or wait-only retry");
        };
        let ack = tentative_results[0].0.as_ref().unwrap();
        assert_eq!(ack.receipt.tablet_seq, TabletSeq(seq));
        assert_eq!(ack.deduplicated_from_ledger, flush.records.is_empty());
        flush
    }

    #[test]
    fn range_proof_tracks_wal_visibility_checkpoints_and_expiry() {
        let config = TabletPoolConfig {
            retention_period_ms: Some(10_000),
            ..TabletPoolConfig::default()
        };
        let mut pool = PersistentTabletPool::open(
            CrashFs::new(),
            "/proof",
            Arc::new(SimClock::new(0)),
            config,
        )
        .unwrap();
        pool.enable_catalog_v2();
        let [series, _] = seed_commit_batch(&mut pool);
        pool.advance_committed_batch(&COMMIT_BATCH).unwrap();
        let (tablet, epoch, _) = COMMIT_BATCH[0];
        let pin = |pool: &PersistentTabletPool<CrashFs, SimClock>, seq, end| {
            pool.pin_instant_rate_read(
                tablet,
                ScopeId(2),
                ReadWatermark::new(epoch, TabletSeq(seq)),
                TimeRange::inclusive(0, end).unwrap(),
            )
            .unwrap()
            .window()
        };
        let initial = pin(&pool, 1, 1_999).unwrap();
        let append = prepare_existing_row(&mut pool, series, 2);
        pool.publish_wal_up_to(&append.flush_durable().unwrap());
        assert!(std::sync::Weak::ptr_eq(
            &initial,
            &pin(&pool, 1, 1_999).unwrap()
        ));
        pool.advance_committed_batch(&[(tablet, epoch, TabletSeq(2))])
            .unwrap();
        assert!(pin(&pool, 1, 1_999).is_none());
        assert!(std::sync::Weak::ptr_eq(
            &initial,
            &pin(&pool, 2, 1_999).unwrap()
        ));

        let range_query = pool
            .pin_rate_read(
                tablet,
                ScopeId(2),
                ReadWatermark::new(epoch, TabletSeq(2)),
                TimeRange::inclusive(-100, 4_000).unwrap(),
            )
            .unwrap();
        assert!(range_query.window().is_none());
        assert!(initial.upgrade().is_some());
        let changed = pin(&pool, 2, 3_000).unwrap();
        assert!(initial.upgrade().is_none());
        let append = prepare_existing_row(&mut pool, series, 3);
        pool.publish_wal_up_to(&append.flush_durable().unwrap());
        assert!(std::sync::Weak::ptr_eq(
            &changed,
            &pin(&pool, 2, 3_000).unwrap()
        ));
        pool.advance_committed_batch(&[(tablet, epoch, TabletSeq(3))])
            .unwrap();
        let visible = pin(&pool, 3, 3_000).unwrap();
        assert!(changed.upgrade().is_none());
        assert!(!std::sync::Weak::ptr_eq(&changed, &visible));

        let snapshot = pool.tablets[&tablet].clone();
        let scope = ScopeId(2);
        let range = TimeRange::inclusive(0, 3_000).unwrap();
        let cut = ReadWatermark::new(epoch, TabletSeq(3));
        let copy = snapshot
            .rate_window
            .pin(&snapshot, scope, range, cut, &pool.part_pages)
            .unwrap();
        assert!(!std::sync::Weak::ptr_eq(&visible, &copy));
        let shared = parking_lot::Mutex::new(pool);
        let mut worker = OnlineMaintenance::default();
        let first = worker.step_at_wall_ms(&shared, 4_000).unwrap();
        assert!(first.checkpoint_parts > 0);
        assert!(std::sync::Weak::ptr_eq(
            &visible,
            &pin(&shared.lock(), 3, 3_000).unwrap()
        ));
        let expired = worker.step_at_wall_ms(&shared, 20_000).unwrap();
        assert!(expired.expired_l0_parts > 0);
        assert!(!std::sync::Weak::ptr_eq(
            &visible,
            &pin(&shared.lock(), 3, 3_000).unwrap()
        ));
    }

    #[test]
    fn wal_staging_moves_only_new_rows_across_an_online_checkpoint() {
        let fs = CrashFs::new();
        let dir = "/pending-checkpoint";
        let clock = Arc::new(SimClock::new(0));
        let config = TabletPoolConfig::default();
        let mut pool = PersistentTabletPool::open(fs.clone(), dir, clock.clone(), config).unwrap();
        pool.enable_catalog_v2();
        let [series, _] = seed_commit_batch(&mut pool);
        pool.advance_committed_batch(&COMMIT_BATCH).unwrap();
        let (tid, epoch, _) = COMMIT_BATCH[0];
        let scope = ScopeId(2);
        let watermark = ReadWatermark::new(epoch, TabletSeq(3));
        let before = pool.open_read_view(tid, scope, watermark).unwrap();
        let pinned = pool.tablets[&tid].staging_samples.clone();
        assert_eq!(pool.sim_step_seal_head(Some(tid)).unwrap(), 1);

        let clones = STAGING_CLONES.get();
        let first = prepare_existing_row(&mut pool, series, 2);
        let retry = prepare_existing_row(&mut pool, series, 2);
        assert!(retry.records.is_empty());
        assert_eq!(retry.end_lsn, first.end_lsn);
        let second = prepare_existing_row(&mut pool, series, 3);
        let PreparedCommitAdvance::Pending(commit) = pool
            .prepare_advance_committed_batch(&[(tid, epoch, TabletSeq(3))])
            .unwrap()
        else {
            panic!("expected a commit record");
        };
        assert_eq!(STAGING_CLONES.get(), clones);
        // The live tablet and pinned reader alone own the old chunk. Each
        // pending batch owns just its suffix, and a commit owns no rows.
        assert_eq!(Arc::strong_count(&pinned.chunks[0]), 2);
        assert!(pool.pending_tablets[&tid].1.staging_samples.is_empty());
        assert_eq!(pool.pending_wal_queue.len(), 3);
        let deltas = &pool.pending_wal_queue;
        let mut chunks = Vec::new();
        for (i, seq) in [2, 3].into_iter().enumerate() {
            let delta = &deltas[i].deltas[&tid];
            assert_eq!(delta.staging_len(), 1);
            let chunk = delta.first_staging_chunk.as_ref().expect("single chunk");
            let last_seq = match chunk.as_ref() {
                staging::Chunk::Full(rows) => rows.last().unwrap().1.origin.tablet_seq,
                staging::Chunk::Floats(hdr, _) => hdr.origin().tablet_seq,
            };
            assert_eq!(last_seq, seq);
            assert_eq!(Arc::strong_count(chunk), 1);
            chunks.push(Arc::as_ptr(chunk));
        }
        assert!(deltas[2].deltas[&tid].staging_is_empty());

        // Publish seq 2 only. Checkpoint removes seq 1 while seq 2 is
        // durable but uncommitted and seq 3 plus its commit are in flight.
        pool.publish_wal_up_to(&first.flush_durable().unwrap());
        pool.publish_wal_up_to(&retry.flush_durable().unwrap());
        assert_eq!(pool.tablets[&tid].staging_samples.len(), 2);
        let shared = parking_lot::Mutex::new(pool);
        let step = OnlineMaintenance::default().step(&shared).unwrap();
        assert!(step.manifest_published);
        let mut pool = shared.into_inner();
        let live = &pool.tablets[&tid];
        assert_eq!(live.fence.checkpoint_cut_seq, TabletSeq(1));
        assert_eq!(live.sealed_staging_count, 0);
        assert_eq!(live.staging_samples.len(), 1);
        assert_eq!(Arc::strong_count(&pinned.chunks[0]), 1);
        assert_eq!(Arc::as_ptr(&live.staging_samples.chunks[0]), chunks[0]);

        // A newer completion can publish both deltas. The older notification
        // must neither append the same rows twice nor resurrect the cut.
        let older = second.flush_durable().unwrap();
        pool.publish_wal_up_to(&commit.flush_durable().unwrap());
        pool.publish_wal_up_to(&older);
        let live = &pool.tablets[&tid];
        assert_eq!(live.fence.checkpoint_cut_seq, TabletSeq(1));
        assert_eq!(live.fence.committed_seq, TabletSeq(3));
        assert!(live.dirty_defs.is_empty());
        assert_eq!(live.staging_samples.len(), 2);
        assert_eq!(
            live.staging_samples
                .chunks
                .iter()
                .map(Arc::as_ptr)
                .collect::<Vec<_>>(),
            chunks
        );
        assert!(pool.pending_tablets.is_empty());
        assert!(pool.pending_wal_queue.is_empty());
        let times = |view: DiskCommittedReadView<CrashFs>| {
            view.query_series_samples(series, TimeRange::inclusive(0, 3_000).unwrap())
                .unwrap()
                .into_iter()
                .map(|row| row.timestamp_ms)
                .collect::<Vec<_>>()
        };
        assert_eq!(times(before), [1_000]);
        assert_eq!(
            times(pool.open_read_view(tid, scope, watermark).unwrap()),
            [1_000, 2_000, 3_000]
        );
        drop(pool);
        let reopened =
            PersistentTabletPool::open(fs.crash_image().recover(), dir, clock, config).unwrap();
        assert_eq!(
            times(reopened.open_read_view(tid, scope, watermark).unwrap()),
            [1_000, 2_000, 3_000]
        );
    }

    #[test]
    fn pending_wal_does_not_pin_retired_parts_or_pre_checkpoint_journals() {
        let fs = CrashFs::new();
        let path = "/wal-catalog-pins";
        let clock = Arc::new(SimClock::new(0));
        let config = TabletPoolConfig::default();
        let mut pool = PersistentTabletPool::open(fs.clone(), path, clock.clone(), config).unwrap();
        pool.enable_catalog_v2();
        let [series, _] = seed_commit_batch(&mut pool);
        pool.advance_committed_batch(&COMMIT_BATCH).unwrap();
        let (tablet, epoch, _) = COMMIT_BATCH[0];
        let initial = &pool.tablets[&tablet];
        assert!(!initial.dirty_defs.is_empty());
        for legacy in [false, true] {
            let mut seed = initial.clone();
            seed.staging_has_mismatched_seq = legacy;
            let (staged, base) = seed.stage_for_wal();
            assert!(!staged.has_directory_override());
            assert_eq!(base, usize::from(legacy));
        }

        pool.sim_step_checkpoint_l0().unwrap();
        let old = Arc::downgrade(&pool.tablets[&tablet].l0_parts);
        assert_eq!(old.upgrade().unwrap().len(), 1);
        let watermark = ReadWatermark::new(epoch, TabletSeq(3));
        let view = pool.open_read_view(tablet, ScopeId(2), watermark).unwrap();
        let second = prepare_existing_row(&mut pool, series, 2);
        let shared = parking_lot::Mutex::new(pool);
        let stats = OnlineMaintenance::default().step(&shared).unwrap();
        assert!(stats.l0_splits > 0);
        let mut pool = shared.into_inner();
        let select = |view: DiskCommittedReadView<CrashFs>| {
            view.query_series_samples(series, TimeRange::inclusive(0, 3000).unwrap())
                .unwrap()
                .into_iter()
                .map(|row| row.timestamp_ms)
                .collect::<Vec<_>>()
        };
        assert_eq!(select(view), [1000]);
        assert!(old.upgrade().is_none());
        assert!(!pool.tablets[&tablet].l1_parts.is_empty());
        let third = prepare_existing_row(&mut pool, series, 3);
        let staged = &pool.pending_tablets[&tablet].1;
        assert!(!staged.has_directory_override() && !staged.has_coverage_override());
        assert!(!pool.tablets[&tablet]
            .stage_for_wal()
            .0
            .has_directory_override());
        assert_eq!(
            select(pool.open_read_view(tablet, ScopeId(2), watermark).unwrap()),
            [1000]
        );
        let older = second.flush_durable().unwrap();
        pool.publish_wal_up_to(&third.flush_durable().unwrap());
        pool.publish_wal_up_to(&older);
        pool.advance_committed_batch(&[(tablet, epoch, TabletSeq(3))])
            .unwrap();
        drop(pool);
        let reopened =
            PersistentTabletPool::open(fs.crash_image().recover(), path, clock, config).unwrap();
        assert_eq!(
            select(
                reopened
                    .open_read_view(tablet, ScopeId(2), watermark)
                    .unwrap()
            ),
            [1000, 2000, 3000]
        );
    }

    #[test]
    fn wal_staging_preserves_legacy_row_origin_coverage_across_pending_batches() {
        let mut pool = PersistentTabletPool::open(
            CrashFs::new(),
            "/legacy-stage",
            Arc::new(SimClock::new(0)),
            TabletPoolConfig::default(),
        )
        .unwrap();
        let [series, _] = seed_commit_batch(&mut pool);
        pool.advance_committed_batch(&COMMIT_BATCH).unwrap();
        let (tid, epoch, seq) = COMMIT_BATCH[0];
        // Model the replay-only case: a frame at seq 1 carries a row from
        // seq 2. Its timestamp is absent from the frame-indexed seq 2 bounds.
        let legacy = TimedSample {
            series_id: series,
            timestamp_ms: -5_000,
            start_timestamp_ms: 0,
            value: SampleValue::Float(1.0),
            origin: OriginSeq::new(epoch, TabletSeq(2), 0),
        };
        pool.tablets
            .get_mut(&tid)
            .unwrap()
            .append_staging_samples(ScopeId(2), seq, &[legacy])
            .unwrap();
        let clones = STAGING_CLONES.get();
        let write = prepare_existing_row(&mut pool, series, 2);
        assert!(STAGING_CLONES.get() > clones);
        assert_eq!(pool.pending_tablets[&tid].1.staging_samples.len(), 3);
        assert_eq!(pool.pending_wal_queue[0].deltas[&tid].staging_len(), 1);
        let PreparedCommitAdvance::Pending(commit) = pool
            .prepare_advance_committed_batch(&[(tid, epoch, TabletSeq(2))])
            .unwrap()
        else {
            panic!("expected a commit record");
        };
        pool.publish_wal_up_to(&write.flush_durable().unwrap());
        pool.publish_wal_up_to(&commit.flush_durable().unwrap());
        assert_eq!(pool.tablets[&tid].staging_samples.len(), 3);
        assert_eq!(
            pool.tablet_coverage(tid).unwrap().covered_time_ranges(),
            &[TimeRange::inclusive(-5_000, 2_000).unwrap()]
        );
    }

    #[test]
    fn exact_ties_preserve_file_order_across_reads_partial_merge_and_restart() {
        let open = |fs| {
            PersistentTabletPool::open(
                fs,
                "/overlapping-replay",
                Arc::new(SimClock::default()),
                TabletPoolConfig::default(),
            )
            .unwrap()
        };
        let mut fs = CrashFs::new();
        let mut pool = open(fs.clone());
        let [series, _] = seed_commit_batch(&mut pool);
        pool.advance_committed_batch(&COMMIT_BATCH).unwrap();
        let (tablet, epoch, _) = COMMIT_BATCH[0];
        let scope = ScopeId(2);
        let point = |ts, seq| TimedSample {
            series_id: series,
            timestamp_ms: ts,
            start_timestamp_ms: if ts > 100 { seq as i64 } else { 0 },
            value: SampleValue::Float(seq as f64),
            origin: OriginSeq::new(epoch, TabletSeq::FIRST, 0),
        };
        // Part 3 starts before part 2 and ends after it, so both time
        // planning and newest-first pruning visit the newer file first.
        for (seq, timestamps) in [
            (2u64, vec![100, 150, 160, 200]),
            (3, vec![0, 150, 160, 3000]),
            (4, vec![160, 4000]),
        ] {
            let frame = WalRecordPayload::PrimaryWrite {
                recorded_at: MonoMillis(0),
                sub_batch_id: SubBatchId(seq.into()),
                payload_sha256: [seq as u8; 32],
                series_defs: vec![],
                samples: timestamps.into_iter().map(|ts| point(ts, seq)).collect(),
                exemplars: Vec::new(),
            };
            pool.append_wal_or_poison(&[(tablet, epoch, TabletSeq(seq), scope, frame)])
                .unwrap();
            drop(pool);
            fs = fs.crash_image().recover();
            pool = open(fs.clone());
            if seq == 3 {
                let wm = ReadWatermark::new(epoch, TabletSeq(3));
                let window = TimeRange::inclusive(150, 150).unwrap();
                pool.sim_step_checkpoint_l0().unwrap();
                let read = pool.open_read_view(tablet, scope, wm).unwrap();
                assert_eq!(
                    read.query_series_samples(series, window).unwrap(),
                    [point(150, 2)]
                );
                let mut found = Vec::new();
                pool.open_selected_read_view(tablet, scope, wm, &[window])
                    .unwrap()
                    .visit_series_selected(
                        &[window],
                        Some(&[series]),
                        |_, out| {
                            out.push(window);
                            true
                        },
                        |e| e,
                        |_, rows| {
                            found.extend(rows);
                            Ok(())
                        },
                    )
                    .unwrap();
                assert_eq!(found, [point(150, 2)]);
            }
            pool.advance_committed_seq(tablet, epoch, TabletSeq(seq))
                .unwrap();
            pool.sim_step_checkpoint_l0().unwrap();
        }
        let check = |pool: &PersistentTabletPool<CrashFs, SimClock>| {
            let wm = ReadWatermark::new(epoch, TabletSeq(4));
            let expected = [point(150, 3), point(160, 4)];
            let window = TimeRange::inclusive(150, 160).unwrap();
            let ordinary = pool
                .open_read_view(tablet, scope, wm)
                .unwrap()
                .query_series_samples(series, window)
                .unwrap();
            assert_eq!(ordinary, expected);
            let windows = [150, 160].map(|ts| TimeRange::inclusive(ts, ts).unwrap());
            for latest in [true, false] {
                for count in [1, 2] {
                    let selected = &windows[..count];
                    let mut found = Vec::new();
                    pool.open_selected_read_view(tablet, scope, wm, selected)
                        .unwrap()
                        .visit_series_selected(
                            selected,
                            Some(&[series]),
                            |_, out| {
                                out.extend_from_slice(selected);
                                latest
                            },
                            |e| e,
                            |_, rows| {
                                found.extend(rows);
                                Ok(())
                            },
                        )
                        .unwrap();
                    assert_eq!(found, expected[..count]);
                }
            }
        };
        check(&pool);
        let later = pool.l0_parts(tablet).unwrap()[1].part_id;
        assert!(matches!(
            pool.compact_l0_batch_to_l1(tablet, &[later]),
            Err(ContractError::InvalidArgument(
                "L0 split would change precedence over an earlier file"
            ))
        ));
        check(&pool);
        let mut files = Vec::new();
        for part in pool.l0_parts(tablet).unwrap() {
            let made = pool
                .compact_l0_batch_to_l1(tablet, &[part.part_id])
                .unwrap();
            files.push(made[0].part_id);
        }
        assert_eq!(files.len(), 3);
        check(&pool);
        // Leave the winner at 160 outside the merge. A new output ID may
        // not turn the old version into the new winner.
        let policy = ScopeTierConfig::default().default_policy_for_tier(ScopeTier::Small);
        let merged = pool
            .compact_l1_parts(tablet, &[files[1], files[0]], 1, policy)
            .unwrap();
        assert!(matches!(merged, CompactionExecution::Merged { .. }));
        check(&pool);
        drop(pool);
        check(&open(fs.crash_image().recover()));
    }

    #[test]
    fn pending_wal_chain_releases_legacy_rows_as_the_live_checkpoint_advances() {
        let open = |fs| {
            PersistentTabletPool::open(
                fs,
                "/pending-replay-cut",
                Arc::new(SimClock::default()),
                TabletPoolConfig::default(),
            )
            .unwrap()
        };
        let fs = CrashFs::new();
        let mut pool = open(fs.clone());
        let [series, _] = seed_commit_batch(&mut pool);
        pool.advance_committed_batch(&COMMIT_BATCH).unwrap();
        let (tablet, epoch, _) = COMMIT_BATCH[0];
        let scope = ScopeId(2);
        let frame = |seq: u64, origin| {
            (
                tablet,
                epoch,
                TabletSeq(seq),
                scope,
                WalRecordPayload::PrimaryWrite {
                    recorded_at: MonoMillis(0),
                    sub_batch_id: SubBatchId(seq.into()),
                    payload_sha256: [seq as u8; 32],
                    series_defs: vec![],
                    samples: vec![TimedSample {
                        series_id: series,
                        timestamp_ms: seq as i64 * 1_000,
                        start_timestamp_ms: 0,
                        value: SampleValue::Float(seq as f64),
                        origin: OriginSeq::new(epoch, TabletSeq(origin), 0),
                    }],
                    exemplars: Vec::new(),
                },
            )
        };
        pool.append_wal_or_poison(&[frame(2, 1), frame(3, 4)])
            .unwrap();
        drop(pool);
        let fs = fs.crash_image().recover();
        let shared = parking_lot::Mutex::new(open(fs.clone()));
        let mut pool = shared.lock();
        pool.advance_committed_seq(tablet, epoch, TabletSeq(3))
            .unwrap();
        let fourth = prepare_existing_row(&mut pool, series, 4);
        assert_eq!(pool.pending_tablets[&tablet].1.staging_samples.len(), 4);
        drop(pool);
        OnlineMaintenance::default().step(&shared).unwrap();
        let mut pool = shared.lock();
        let pending = &pool.pending_tablets[&tablet].1;
        assert_eq!(pool.tablets[&tablet].fence.checkpoint_cut_seq, TabletSeq(2));
        assert_eq!(pending.staging_samples.len(), 2);
        assert_eq!(
            pending
                .slow
                .as_deref()
                .and_then(|s| s.replay_frames.as_ref())
                .unwrap()
                .retired,
            2
        );
        let PreparedCommitAdvance::Pending(commit) = pool
            .prepare_advance_committed_batch(&[(tablet, epoch, TabletSeq(4))])
            .unwrap()
        else {
            panic!("expected a commit record");
        };
        let fifth = prepare_existing_row(&mut pool, series, 5);
        pool.publish_wal_up_to(&fourth.flush_durable().unwrap());
        pool.publish_wal_up_to(&commit.flush_durable().unwrap());
        drop(pool);
        OnlineMaintenance::default().step(&shared).unwrap();
        let mut pool = shared.into_inner();
        let pending = &pool.pending_tablets[&tablet].1;
        assert_eq!(pool.tablets[&tablet].fence.checkpoint_cut_seq, TabletSeq(4));
        assert!(pending.staging_samples.is_empty());
        assert!(pending
            .slow
            .as_deref()
            .and_then(|s| s.replay_frames.as_ref())
            .is_none());
        assert!(!pending.staging_has_mismatched_seq());
        let sixth = prepare_existing_row(&mut pool, series, 6);
        assert!(pool.pending_tablets[&tablet].1.staging_samples.is_empty());
        pool.publish_wal_up_to(&fifth.flush_durable().unwrap());
        pool.publish_wal_up_to(&sixth.flush_durable().unwrap());
        pool.advance_committed_seq(tablet, epoch, TabletSeq(6))
            .unwrap();
        drop(pool);
        let pool = open(fs.crash_image().recover());
        let rows = pool
            .open_read_view(tablet, scope, ReadWatermark::new(epoch, TabletSeq(6)))
            .unwrap()
            .query_series_samples(series, CoverageManifest::ALL_TIME)
            .unwrap();
        assert_eq!(
            rows.iter().map(|row| row.timestamp_ms).collect::<Vec<_>>(),
            [1000, 2000, 3000, 4000, 5000, 6000]
        );
    }

    #[test]
    fn legacy_wal_checkpoint_keeps_mixed_frames_and_uncommitted_tail_intact() {
        let fs = CrashFs::new();
        let open = |fs| {
            PersistentTabletPool::open(
                fs,
                "/mixed-replay",
                Arc::new(SimClock::default()),
                TabletPoolConfig::default(),
            )
            .unwrap()
        };
        let mut pool = open(fs.clone());
        let [series, _] = seed_commit_batch(&mut pool);
        pool.advance_committed_batch(&COMMIT_BATCH).unwrap();
        let (tid, epoch, _) = COMMIT_BATCH[0];
        let scope = ScopeId(2);
        let frame = |seq: u64, origins: &[u64]| {
            let samples = origins
                .iter()
                .enumerate()
                .map(|(i, &origin)| TimedSample {
                    series_id: series,
                    timestamp_ms: seq as i64 * 1000 + i as i64,
                    start_timestamp_ms: 0,
                    value: SampleValue::Float(1.0),
                    origin: OriginSeq::new(epoch, TabletSeq(origin), 0),
                })
                .collect();
            (
                tid,
                epoch,
                TabletSeq(seq),
                scope,
                WalRecordPayload::PrimaryWrite {
                    recorded_at: MonoMillis(0),
                    sub_batch_id: SubBatchId(seq.into()),
                    payload_sha256: [seq as u8; 32],
                    series_defs: vec![],
                    samples,
                    exemplars: Vec::new(),
                },
            )
        };
        pool.append_wal_or_poison(&[
            frame(2, &[1]),
            frame(3, &[3, 4]),
            frame(4, &[1]),
            frame(5, &[2]),
        ])
        .unwrap();
        drop(pool);
        let fs = fs.crash_image().recover();
        let shared = parking_lot::Mutex::new(open(fs.clone()));
        // The second row of frame 3 pins the whole frame. At commit 4
        // frame 5 is still not reclaimable despite its visible origin.
        for (commit, cut, remaining) in [(3, 2, 4), (4, 4, 1), (5, 5, 0)] {
            shared
                .lock()
                .advance_committed_seq(tid, epoch, TabletSeq(commit))
                .unwrap();
            OnlineMaintenance::default().step(&shared).unwrap();
            let pool = shared.lock();
            let state = &pool.tablets[&tid];
            assert_eq!(state.fence.checkpoint_cut_seq, TabletSeq(cut));
            assert_eq!(state.staging_samples.len(), remaining);
            assert_eq!(state.staging_has_mismatched_seq, remaining != 0);
        }
        drop(shared);
        let pool = open(fs.crash_image().recover());
        let view = pool
            .open_read_view(tid, scope, ReadWatermark::new(epoch, TabletSeq(5)))
            .unwrap();
        let rows = view
            .query_series_samples(series, CoverageManifest::ALL_TIME)
            .unwrap();
        assert_eq!(
            rows.iter().map(|s| s.timestamp_ms).collect::<Vec<_>>(),
            [1000, 2000, 3000, 3001, 4000, 5000]
        );
    }

    #[test]
    fn v1_reopen_compares_committed_part_indexes_before_pruning() {
        use crate::manifest::read_manifest_if_present;
        use hourwing_tablet_contract::parts::SeriesIdBitmap;

        let fs = CrashFs::new();
        let dir = Path::new("/v1-part-index");
        let clock = Arc::new(SimClock::new(0));
        let config = TabletPoolConfig::default();
        let mut pool = PersistentTabletPool::open(fs.clone(), dir, clock.clone(), config).unwrap();
        let [_, second] = seed_commit_batch(&mut pool);
        pool.advance_committed_batch(&COMMIT_BATCH).unwrap();
        let l0 = pool.sim_step_checkpoint_l0().unwrap();
        let l1 = pool
            .compact_l0_batch_to_l1(TabletId(1), &[l0[0].part_id])
            .unwrap();
        drop(pool);
        let snapshot = read_manifest_if_present(&fs, dir).unwrap().unwrap();
        // Publish each variant with a valid MANIFEST CRC. The part files and
        // their own checksums remain unchanged across simulated power losses.
        let reopen = |manifest: &NodeManifestSnapshot| {
            let disk = fs.crash_image().recover();
            publish_manifest_ordered(&disk, dir, manifest, &[], &[], 1).unwrap();
            PersistentTabletPool::open(disk.crash_image().recover(), dir, clock.clone(), config)
        };
        let valid = reopen(&snapshot).unwrap();
        assert_eq!(valid.l0_parts(TabletId(2)).unwrap(), l0[1..]);
        assert_eq!(valid.l1_parts(TabletId(1)).unwrap(), l1);
        drop(valid);

        // Fully committed page bodies are still checked lazily. A corrupt
        // frame must fail on read without turning recovery into a data scan.
        let damaged = fs.crash_image().recover();
        let paths = [
            dir.join(l0_part_filename(l0[1].part_id)),
            dir.join(l1_part_filename(l1[0].part_id)),
        ];
        for path in &paths {
            let file = damaged.open(path, Open::RW).unwrap();
            hourwing_faultfs::write_all_at(&file, &[0xff; 4], 0).unwrap();
            file.sync_all().unwrap();
        }
        let recovered =
            PersistentTabletPool::open(damaged.clone(), dir, clock.clone(), config).unwrap();
        drop(recovered);
        let reader = L0PartReader::open(damaged.open(&paths[0], Open::READ).unwrap()).unwrap();
        assert!(matches!(
            reader.read_all_scope_samples(ScopeId(2)),
            Err(ContractError::CorruptFormat(_))
        ));
        let reader = L1PartReader::open(damaged.open(&paths[1], Open::READ).unwrap()).unwrap();
        assert!(matches!(
            reader.read_all_samples(),
            Err(ContractError::CorruptFormat(_))
        ));

        let mut stale = snapshot.clone();
        let section = &mut stale.tablets[1].l0_parts[0].sections[0];
        section.max_origin.tablet_seq += 1;
        assert!(matches!(
            reopen(&stale),
            Err(ContractError::CorruptFormat("V1 L0 directory mismatch"))
        ));

        // Same cardinality, time window and origins. Both ID sources in V1
        // agree with one another but would prune the real ID on disk.
        let mut stale = snapshot.clone();
        let section = &mut stale.tablets[1].l0_parts[0].sections[0];
        let mut rows: Vec<_> = section.series_time_bounds.iter().collect();
        assert_eq!(rows[0].series_id, second);
        rows[0].series_id = SeriesId::encode(second.slot(), second.local() + 1).unwrap();
        section.series_bitmap = SeriesIdBitmap::new();
        section.series_bitmap.insert(rows[0].series_id);
        section.series_time_bounds = rows.into();
        assert!(matches!(
            reopen(&stale),
            Err(ContractError::CorruptFormat("V1 L0 series index mismatch"))
        ));

        let mut stale = snapshot;
        let part = &mut stale.tablets[0].l1_parts[0];
        part.min_origin.tablet_seq += 1;
        part.max_origin.tablet_seq += 1;
        assert!(matches!(
            reopen(&stale),
            Err(ContractError::CorruptFormat("V1 L1 metadata mismatch"))
        ));
    }

    #[test]
    fn catalog_sweep_keeps_live_parts_and_pinned_retired_pages() {
        let fs = CrashFs::new();
        let dir = Path::new("/catalog-sweep");
        let mut pool = PersistentTabletPool::open(
            fs.clone(),
            dir,
            Arc::new(SimClock::new(0)),
            TabletPoolConfig::default(),
        )
        .unwrap();
        let [first, _] = seed_commit_batch(&mut pool);
        pool.advance_committed_batch(&COMMIT_BATCH).unwrap();
        pool.enable_catalog_v2();
        let l0 = pool.sim_step_checkpoint_l0().unwrap();
        let cache = pool.part_pages.clone();
        let open = |name: String| fs.open(&dir.join(name), Open::READ).unwrap();
        let pin = |part: &L0PartMeta| {
            cache
                .l0(part, ScopeId(2), open(l0_part_filename(part.part_id)))
                .unwrap()
        };
        let (old, file) = pin(&l0[0]);
        let live = pin(&l0[1]).0;
        let l1 = pool
            .compact_l0_batch_to_l1(TabletId(1), &[l0[0].part_id])
            .unwrap();
        let pin_l1 = || {
            cache
                .l1(&l1[0], open(l1_part_filename(l1[0].part_id)))
                .unwrap()
                .0
        };
        let merged = pin_l1();
        assert_eq!(cache.stats().entries, 3);
        pool.sweep_part_pages();
        assert_eq!(cache.stats().entries, 2);
        assert!(Arc::ptr_eq(&live, &pin(&l0[1]).0));
        assert!(Arc::ptr_eq(&merged, &pin_l1()));

        let mut rows = Vec::new();
        old.read_rows(
            &file,
            &old.pages()[0],
            &mut Default::default(),
            |_| true,
            &mut rows,
        )
        .unwrap();
        assert_eq!(rows[0].series_id, first);
    }

    #[test]
    fn v2_checkpoint_preserves_mixed_part_indexes_through_online_publish_and_recovery() {
        let fs = CrashFs::new();
        let dir = "/catalog-checkpoint";
        let clock = Arc::new(SimClock::new(0));
        let config = TabletPoolConfig::default();
        let mut pool = PersistentTabletPool::open(fs.clone(), dir, clock.clone(), config).unwrap();
        let [first, second] = seed_commit_batch(&mut pool);
        pool.advance_committed_batch(&COMMIT_BATCH).unwrap();
        pool.enable_catalog_v2();
        let l0 = pool.sim_step_checkpoint_l0().unwrap();
        assert_eq!(l0.len(), 2);
        let l1 = pool
            .compact_l0_batch_to_l1(TabletId(1), &[l0[0].part_id])
            .unwrap();
        assert_eq!(l1.len(), 1);
        assert!(l1[0].series_bitmap.contains(first));
        assert!(l0[1].sections[0].series_bitmap.contains(second));

        // An unchanged tablet must survive a publication triggered by a different tablet.
        let now = clock.now_millis();
        let entries = PersistentTabletPool::<CrashFs, SimClock>::manifest_tablet_entries(
            &pool.tablets,
            now,
            false,
        );
        assert!(entries[0].l1_parts[0].series_bitmap.is_empty());
        let bounds = &entries[0].l1_parts[0].series_time_bounds;
        assert!(bounds.is_empty());
        assert_eq!(bounds.block_count(), 0);
        assert_eq!(bounds.heap_bytes(), 0);
        assert_eq!(entries[1].l0_parts[0].sections.capacity(), 0);
        let inline = PersistentTabletPool::<CrashFs, SimClock>::manifest_tablet_entries(
            &pool.tablets,
            now,
            true,
        );
        assert_eq!(inline[0].l1_parts, l1);
        assert_eq!(inline[1].l0_parts, l0[1..]);
        assert_eq!(inline[0].series_defs[0].series_id, first);

        drop(pool);
        let fs = fs.crash_image().recover();
        let pool = PersistentTabletPool::open(fs.clone(), dir, clock.clone(), config).unwrap();
        assert_eq!(pool.l1_parts(TabletId(1)).unwrap(), l1);
        assert_eq!(pool.l0_parts(TabletId(2)).unwrap(), l0[1..]);
        let pool = parking_lot::Mutex::new(pool);
        let step = OnlineMaintenance::default().step(&pool).unwrap();
        assert!(step.manifest_published);
        assert_eq!(step.l0_splits, 1);
        let second_l1 = pool.lock().l1_parts(TabletId(2)).unwrap();
        assert!(second_l1[0].series_bitmap.contains(second));
        drop(pool);
        let reopened =
            PersistentTabletPool::open(fs.crash_image().recover(), dir, clock, config).unwrap();
        assert_eq!(reopened.l1_parts(TabletId(1)).unwrap(), l1);
        assert_eq!(reopened.l1_parts(TabletId(2)).unwrap(), second_l1);
        assert!(reopened.l0_parts(TabletId(2)).unwrap().is_empty());
    }

    #[test]
    fn duplicate_advance_waits_for_the_reserved_commit_even_with_reversed_publication() {
        let fs = CrashFs::new();
        let clock = Arc::new(SimClock::new(0));
        let config = TabletPoolConfig::default();
        let mut pool =
            PersistentTabletPool::open(fs.clone(), "/commit-wait", clock.clone(), config).unwrap();
        seed_commit_batch(&mut pool);
        let before = pool.wal.total_syncs();
        let mut prepare = |advances: &[(TabletId, Epoch, TabletSeq)]| {
            let PreparedCommitAdvance::Pending(flush) =
                pool.prepare_advance_committed_batch(advances).unwrap()
            else {
                panic!("unpublished advancement must carry a durability barrier");
            };
            flush
        };
        let first = prepare(&COMMIT_BATCH[..1]);
        let second = prepare(&COMMIT_BATCH[1..]);
        let duplicate = prepare(&COMMIT_BATCH);
        assert!(duplicate.records.is_empty());
        assert_eq!(duplicate.end_lsn, second.end_lsn);
        assert!(matches!(
            pool.prepare_advance_committed_batch(&[(TabletId(1), Epoch(1), TabletSeq::ZERO)])
                .unwrap(),
            PreparedCommitAdvance::Noop
        ));
        let original = first.flush_durable().unwrap();
        let later = second.flush_durable().unwrap();
        let receipt = duplicate.flush_durable().unwrap();
        assert_eq!(pool.wal.total_syncs(), before + 2);
        pool.publish_wal_up_to(&receipt);
        pool.publish_wal_up_to(&later);
        pool.publish_wal_up_to(&original);
        assert_eq!(pool.inflight_wal_flushes, 0);
        let recovered =
            PersistentTabletPool::open(fs.crash_image().recover(), "/commit-wait", clock, config)
                .unwrap();
        for (tablet, _, seq) in COMMIT_BATCH {
            assert_eq!(pool.tablet_fence_state(tablet).unwrap().committed_seq, seq);
            assert_eq!(
                recovered.tablet_fence_state(tablet).unwrap().committed_seq,
                seq
            );
        }
    }

    #[test]
    fn duplicate_advance_cannot_acknowledge_an_abandoned_reservation() {
        let fs = CrashFs::new();
        let mut pool = PersistentTabletPool::open(
            fs.clone(),
            "/commit-drop",
            Arc::new(SimClock::new(0)),
            TabletPoolConfig::default(),
        )
        .unwrap();
        seed_commit_batch(&mut pool);
        let PreparedCommitAdvance::Pending(first) =
            pool.prepare_advance_committed_batch(&COMMIT_BATCH).unwrap()
        else {
            panic!("first commit must append");
        };
        let PreparedCommitAdvance::Pending(waiter) =
            pool.prepare_advance_committed_batch(&COMMIT_BATCH).unwrap()
        else {
            panic!("duplicate cannot succeed early");
        };
        drop(first);
        assert!(waiter.flush_durable().is_err());
        let recovered = PersistentTabletPool::open(
            fs.crash_image().recover(),
            "/commit-drop",
            Arc::new(SimClock::new(0)),
            TabletPoolConfig::default(),
        )
        .unwrap();
        for (tablet, _, _) in COMMIT_BATCH {
            assert_eq!(
                recovered.tablet_fence_state(tablet).unwrap().committed_seq,
                TabletSeq::ZERO
            );
        }
    }

    #[test]
    fn commit_batch_syncs_both_tablets_once_and_reopens_with_committed_rows() {
        let fs = CrashFs::new();
        let clock = Arc::new(SimClock::new(0));
        let config = TabletPoolConfig::default();
        let mut pool =
            PersistentTabletPool::open(fs.clone(), "/commit-batch", clock.clone(), config).unwrap();
        let ids = seed_commit_batch(&mut pool);
        let before = pool.wal.total_syncs();

        let invalid = [COMMIT_BATCH[0], (TabletId(2), Epoch(0), TabletSeq(1))];
        assert!(matches!(
            pool.advance_committed_batch(&invalid),
            Err(ContractError::StaleEpoch { .. })
        ));
        assert_eq!(pool.wal.total_syncs(), before);
        assert!(!pool.is_poisoned());
        for (tablet, _, _) in COMMIT_BATCH {
            assert_eq!(
                pool.tablet_fence_state(tablet).unwrap().committed_seq,
                TabletSeq::ZERO
            );
        }

        // A duplicate in the batch and a later no-progress retry need no extra sync.
        pool.advance_committed_batch(&[COMMIT_BATCH[0], COMMIT_BATCH[0], COMMIT_BATCH[1]])
            .unwrap();
        assert_eq!(pool.wal.total_syncs(), before + 1);
        pool.advance_committed_batch(&COMMIT_BATCH).unwrap();
        pool.advance_committed_batch(&[(TabletId(2), Epoch(1), TabletSeq(10))])
            .unwrap();
        assert_eq!(pool.wal.total_syncs(), before + 1);
        for (tablet, _, seq) in COMMIT_BATCH {
            assert_eq!(pool.tablet_fence_state(tablet).unwrap().committed_seq, seq);
        }

        drop(pool);
        let reopened =
            PersistentTabletPool::open(fs.crash_image().recover(), "/commit-batch", clock, config)
                .unwrap();
        for (((tablet, epoch, seq), id), value) in
            COMMIT_BATCH.into_iter().zip(ids).zip([0.0, 64.0])
        {
            assert_eq!(
                reopened.tablet_fence_state(tablet).unwrap().committed_seq,
                seq
            );
            let state = &reopened.tablets[&tablet];
            assert_eq!(
                state.allocator.as_ref().unwrap().get(id).unwrap(),
                state.directory.get(id).unwrap()
            );
            let view = reopened
                .open_read_view(tablet, ScopeId(2), ReadWatermark::new(epoch, seq))
                .unwrap();
            let rows = view
                .query_series_samples(id, TimeRange::inclusive(1_000, 1_000).unwrap())
                .unwrap();
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].value, SampleValue::Float(value));
        }
    }

    #[test]
    fn staged_primary_definitions_keep_the_live_journal_unique_until_durable() {
        let fs = CrashFs::new();
        let clock = Arc::new(SimClock::new(0));
        let config = TabletPoolConfig::default();
        let dir = "/primary-dirty";
        let mut pool = PersistentTabletPool::open(fs.clone(), dir, clock.clone(), config).unwrap();
        pool.enable_catalog_v2();
        let [first, _] = seed_commit_batch(&mut pool);
        let tid = TabletId(1);
        let id = |local| SeriesId::encode(SlotId(0), local).unwrap();
        let sub = |local: u64, sample| TabletWriteSubBatch {
            tablet_id: tid,
            epoch: Epoch(1),
            scope_id: ScopeId(2),
            sub_batch_id: SubBatchId(u128::from(local)),
            payload_sha256: [local as u8; 32],
            series_defs: vec![SeriesDef::new(
                ScopeId(2),
                id(local),
                vec![CanonicalLabel::new("__name__", format!("series_{local}")).unwrap()],
                OriginSeq::ZERO,
            )
            .unwrap()],
            samples: vec![(sample, 2_000, SampleValue::Float(2.0))],
            exemplars: Vec::new(),
        };
        let before = &pool.tablets[&tid].dirty_defs;
        let first_lsn = before[&first];
        let journal = Arc::as_ptr(before);
        let next = pool.next_reserved_node_lsn;
        let second = sub(2, id(2));
        let batch = NodeWriteBatch {
            // A retry and an unknown sample between accepted writes consume no LSN.
            sub_batches: vec![
                second.clone(),
                second.clone(),
                sub(9, id(10)),
                sub(3, id(3)),
            ],
        };
        let PreparedWriteBatch::Pending {
            flush,
            tentative_results,
            wal_sync_ops,
        } = pool.prepare_node_write_batch_for_replicate(batch, &[])
        else {
            panic!("expected a WAL batch");
        };
        assert_eq!(pool.next_reserved_node_lsn, next + 2);
        let pending = &pool.pending_tablets[&tid].1;
        assert!(pending.staging_samples.is_empty());
        assert_eq!(pool.pending_wal_queue[0].deltas[&tid].staging_len(), 2);
        assert!(pending
            .directory(&pool.tablets[&tid])
            .contains_series(id(3)));
        assert!(!pending
            .directory(&pool.tablets[&tid])
            .contains_series(id(9)));
        assert_eq!(Arc::strong_count(&pool.tablets[&tid].dirty_defs), 1);
        let synced = flush.flush_durable_for_replicate();
        assert_eq!(pool.tablets[&tid].dirty_defs.len(), 1);
        assert!(!pool.tablets[&tid].directory.contains_series(id(2)));
        let (outcome, payloads) =
            pool.finish_prepared_write_batch(tentative_results, wal_sync_ops, synced);
        assert!(
            outcome.results[1]
                .as_ref()
                .unwrap()
                .deduplicated_from_ledger
        );
        assert!(outcome.results[2].is_err());
        assert_eq!(payloads[0].as_ref().unwrap().0[0].series_id, id(2));
        assert!(payloads[1].is_none() && payloads[2].is_none());
        assert_eq!(payloads[3].as_ref().unwrap().0[0].series_id, id(3));

        let expected = BTreeMap::from([(first, first_lsn), (id(2), next), (id(3), next + 1)]);
        assert_eq!(Arc::as_ptr(&pool.tablets[&tid].dirty_defs), journal);
        assert_eq!(*pool.tablets[&tid].dirty_defs, expected);
        assert_eq!(pool.sim_step_seal_head(Some(tid)).unwrap(), 3);
        let chunks = pool.tablets[&tid].staging_samples.chunks.as_ptr();
        let retry = pool.submit_node_write_batch(NodeWriteBatch {
            sub_batches: vec![second, sub(9, id(10))],
        });
        assert_eq!(retry.wal_sync_ops, 0);
        assert!(retry.results[0].as_ref().unwrap().deduplicated_from_ledger);
        assert!(retry.results[1].is_err());
        let live = &pool.tablets[&tid];
        assert_eq!(live.staging_samples.chunks.as_ptr(), chunks);
        assert_eq!(live.staging_samples.len(), 3);
        assert_eq!(live.sealed_staging_count, 3);
        assert_eq!(*pool.tablets[&tid].dirty_defs, expected);
        drop(pool);
        let recovered =
            PersistentTabletPool::open(fs.crash_image().recover(), dir, clock, config).unwrap();
        assert_eq!(*recovered.tablets[&tid].dirty_defs, expected);
        assert!(!recovered.tablets[&tid].directory.contains_series(id(9)));
    }

    #[test]
    fn staged_replica_definitions_survive_v2_upgrade_and_an_older_catalog_cut() {
        let fs = CrashFs::new();
        let clock = Arc::new(SimClock::new(0));
        let config = TabletPoolConfig::default();
        let dir = Path::new("/replica-dirty");
        let tid = TabletId(1);
        let scope = ScopeId(2);
        let epoch = Epoch(3);
        let slots = SlotRange::new(0, 63).unwrap();
        let mut pool = PersistentTabletPool::open(fs.clone(), dir, clock.clone(), config).unwrap();
        pool.register_tablet(TabletRegistration::standard(
            ScopeGroupId::SHARED,
            tid,
            slots,
            epoch,
            TabletRole::Secondary,
            CoverageManifest::new_full(ScopeGroupId::SHARED, tid, slots, epoch),
        ))
        .unwrap();
        let id = |local| SeriesId::encode(SlotId(0), local).unwrap();
        let definition = |local, first_epoch| {
            SeriesDef::new(
                scope,
                id(local),
                vec![CanonicalLabel::new("__name__", format!("series_{local}")).unwrap()],
                OriginSeq::new(Epoch(first_epoch), TabletSeq::FIRST, 0),
            )
            .unwrap()
        };
        let frame = |seq: u64, local, first_epoch| TabletReplicateFrame {
            tablet_id: tid,
            epoch,
            tablet_seq: TabletSeq(seq),
            scope_id: scope,
            sub_batch_id: SubBatchId(u128::from(seq)),
            payload_sha256: [seq as u8; 32],
            piggybacked_committed_seq: TabletSeq(seq),
            inline_series_defs: vec![definition(local, first_epoch)],
            samples: vec![TimedSample {
                series_id: id(local),
                timestamp_ms: seq as i64,
                start_timestamp_ms: 0,
                value: SampleValue::Float(seq as f64),
                origin: OriginSeq::new(epoch, TabletSeq(seq), 0),
            }],
            exemplars: Vec::new(),
        };
        let prepare = |pool: &mut PersistentTabletPool<CrashFs, SimClock>, frames| {
            let PreparedReplicateBatch::Pending {
                flush,
                tentative_results,
                ..
            } = pool.prepare_node_replicate_batch(NodeReplicateBatch { frames })
            else {
                panic!("expected a replica WAL batch");
            };
            assert!(tentative_results.iter().all(|(ack, _)| ack.is_ok()));
            flush
        };
        let initial = prepare(&mut pool, vec![frame(1, 1, 3)]);
        pool.publish_wal_up_to(&initial.flush_durable().unwrap());
        assert!(pool.tablets[&tid].dirty_defs.is_empty());
        let chunks = pool.tablets[&tid].staging_samples.chunks.as_ptr();
        let immediate = pool.apply_node_replicate_batch(NodeReplicateBatch {
            frames: vec![frame(1, 1, 3), frame(3, 2, 3)],
        });
        assert_eq!(immediate.wal_sync_ops, 0);
        assert!(immediate.results[0].is_ok() && immediate.results[1].is_err());
        assert_eq!(pool.tablets[&tid].staging_samples.chunks.as_ptr(), chunks);
        assert_eq!(pool.tablets[&tid].staging_samples.len(), 1);

        // The first V2 manifest covers seq 1 only. Both pending records were
        // prepared under V1 and must still be journaled when published under V2.
        let next = pool.next_reserved_node_lsn;
        let clones = STAGING_CLONES.get();
        let correction = prepare(&mut pool, vec![frame(2, 1, 2)]);
        let addition = prepare(&mut pool, vec![frame(3, 2, 3)]);
        assert_eq!(STAGING_CLONES.get(), clones);
        assert!(pool.pending_tablets[&tid].1.staging_samples.is_empty());
        assert_eq!(
            Arc::strong_count(&pool.tablets[&tid].staging_samples.chunks[0]),
            1
        );
        for pending in &pool.pending_wal_queue {
            assert_eq!(pending.deltas[&tid].staging_len(), 1);
        }
        pool.enable_catalog_v2();
        let shared = parking_lot::Mutex::new(pool);
        assert!(
            OnlineMaintenance::default()
                .step(&shared)
                .unwrap()
                .manifest_published
        );
        let mut pool = shared.into_inner();
        assert_eq!(
            pool.tablets[&tid].directory.get(id(1)),
            Some(definition(1, 3))
        );
        assert!(!pool.tablets[&tid].directory.contains_series(id(2)));
        pool.publish_wal_up_to(&correction.flush_durable().unwrap());
        assert_eq!(
            *pool.tablets[&tid].dirty_defs,
            BTreeMap::from([(id(1), next)])
        );
        assert!(!pool.tablets[&tid].directory.contains_series(id(2)));
        assert!(pool.pending_tablets[&tid]
            .1
            .directory(&pool.tablets[&tid])
            .contains_series(id(2)));
        pool.publish_wal_up_to(&addition.flush_durable().unwrap());
        assert_eq!(
            pool.tablets[&tid]
                .staging_samples
                .iter()
                .map(|(_, row)| row.timestamp_ms)
                .collect::<Vec<_>>(),
            [2, 3]
        );
        let expected = BTreeMap::from([(id(1), next), (id(2), next + 1)]);
        assert_eq!(*pool.tablets[&tid].dirty_defs, expected);

        // Pin the seq 3 cut while an earlier origin for the same ID is in flight.
        let suffix = prepare(&mut pool, vec![frame(4, 1, 1), frame(5, 1, 1)]);
        assert_eq!(Arc::strong_count(&pool.tablets[&tid].dirty_defs), 1);
        let cut = catalog::CatalogCut::capture(pool.catalog_root.clone(), &pool.tablets, &[]);
        let now = clock.now_millis();
        let snapshot = NodeManifestSnapshot {
            manifest_seq: pool.manifest_seq + 1,
            manifest_node_lsn: pool.published_node_lsn,
            next_part_id: pool.next_part_id,
            active_wal_segment_seq: pool.published_active_segment_seq,
            saved_at_millis: now.0,
            closed_wal_segments: pool.published_closed_segments.clone(),
            tablets: PersistentTabletPool::<CrashFs, SimClock>::manifest_tablet_entries(
                &pool.tablets,
                now,
                false,
            ),
        };
        assert_eq!(snapshot.manifest_node_lsn, next + 1);
        pool.publish_wal_up_to(&suffix.flush_durable().unwrap());
        // Seq 5 repeats the exact definition and must not advance its dirty LSN.
        let remaining = BTreeMap::from([(id(1), next + 2)]);
        let published = cut
            .publish(&fs, dir, &snapshot, &[], config.zstd_level)
            .unwrap();
        let mut stored = Vec::new();
        published
            .catalog
            .visit_tablet_defs(&fs, dir, tid, |def| {
                stored.push(def);
                Ok(())
            })
            .unwrap();
        assert_eq!(stored, [definition(1, 2), definition(2, 3)]);
        cut.acknowledge(&mut pool.tablets, snapshot.manifest_node_lsn);
        assert_eq!(*pool.tablets[&tid].dirty_defs, remaining);
        drop(pool);

        let fs = fs.crash_image().recover();
        let mut recovered =
            PersistentTabletPool::open(fs.clone(), dir, clock.clone(), config).unwrap();
        assert_eq!(*recovered.tablets[&tid].dirty_defs, remaining);
        assert_eq!(recovered.tablets[&tid].fence.durable_seq, TabletSeq(5));
        recovered.sim_step_checkpoint_l0().unwrap();
        drop(recovered);
        let reopened =
            PersistentTabletPool::open(fs.crash_image().recover(), dir, clock, config).unwrap();
        let state = &reopened.tablets[&tid];
        assert!(state.dirty_defs.is_empty());
        assert_eq!(state.directory.get(id(1)), Some(definition(1, 1)));
        assert_eq!(state.directory.get(id(2)), Some(definition(2, 3)));
    }

    // Keep the real WAL and ledger from the first receipt. The next batch
    // syncs, then a separate barrier fails before the first finish runs.
    fn fail_second_wal_sync(
        pool: PersistentTabletPool<CrashFs, SimClock>,
    ) -> PersistentTabletPool<FaultFs<CrashFs>, SimClock> {
        let path = pool
            .root
            .join(wal_segment_filename(pool.active_wal_segment_seq()));
        let mut rule = Rule::once(Op::SyncData, PathMatch::Exact(path), Action::SyncFailure);
        rule.nth = Some(2);
        let fs = FaultFs::new(pool.fs.crash_image().recover(), 42, vec![rule]).unwrap();
        PersistentTabletPool::open(fs, pool.root, pool.clock, pool.config).unwrap()
    }

    #[test]
    fn reversed_primary_finish_after_poison_preserves_only_prior_receipts() {
        let mut pool = PersistentTabletPool::open(
            CrashFs::new(),
            "/primary-finish",
            Arc::new(SimClock::default()),
            TabletPoolConfig::default(),
        )
        .unwrap();
        let [series, _] = seed_commit_batch(&mut pool);
        let mut pool = fail_second_wal_sync(pool);
        let published = pool.published_node_lsn;
        let write = |seq: u8| TabletWriteSubBatch {
            tablet_id: TabletId(1),
            epoch: Epoch(1),
            scope_id: ScopeId(2),
            sub_batch_id: SubBatchId(u128::from(seq)),
            payload_sha256: [seq - 1; 32],
            series_defs: vec![],
            samples: vec![(
                series,
                i64::from(seq) * 1_000,
                SampleValue::Float(f64::from(seq - 1)),
            )],
            exemplars: Vec::new(),
        };
        let PreparedWriteBatch::Pending {
            flush,
            tentative_results,
            wal_sync_ops,
        } = pool.prepare_node_write_batch_for_replicate(
            NodeWriteBatch {
                sub_batches: vec![write(1), write(2), write(2)],
            },
            &[],
        )
        else {
            panic!("expected a new write alongside both retries");
        };
        assert_eq!(wal_sync_ops, 1);
        assert!(tentative_results.iter().all(|item| item.0.is_ok()));
        let synced = flush.flush_durable_for_replicate().unwrap();
        assert_eq!(synced.0.flushed_lsn, published + 1);
        assert!(synced.1[0].is_some());
        // Complete the later batch first, while seq 2 is durable but unpublished.
        let later = pool.submit_node_write_batch(NodeWriteBatch {
            sub_batches: vec![write(3)],
        });
        assert!(matches!(later.results[0], Err(ContractError::StorageIo(_))));
        assert!(pool.is_poisoned());
        assert_eq!(pool.inflight_wal_flushes, 0);
        assert_eq!(pool.fs.faults().len(), 1);

        let (outcome, payloads) =
            pool.finish_prepared_write_batch(tentative_results, wal_sync_ops, Ok(synced));
        let prior = outcome.results[0].as_ref().unwrap();
        assert!(prior.deduplicated_from_ledger);
        assert_eq!(prior.receipt.tablet_seq, TabletSeq(1));
        assert!(outcome.results[1..]
            .iter()
            .all(|r| matches!(r, Err(ContractError::StorageIo(_)))));
        assert_eq!(payloads.len(), 3);
        assert!(payloads.iter().all(Option::is_none));
        assert_eq!(outcome.wal_sync_ops, 0);
        assert_eq!(pool.published_node_lsn, published);
        assert_eq!(pool.tablets[&TabletId(1)].fence.durable_seq, TabletSeq(1));
        assert_eq!(pool.inflight_wal_flushes, 0);
    }

    #[test]
    fn a_retained_local_wal_can_supply_missing_replica_evidence_but_never_client_ttl() {
        use hourwing_tablet_contract::DEFAULT_RETRY_LEDGER_TTL_MS;
        for (v2, changed_epoch, retained) in [
            (false, false, true),
            (true, false, true),
            (true, true, true),
            (true, false, false),
        ] {
            let fs = CrashFs::new();
            let clock = Arc::new(SimClock::default());
            let config = TabletPoolConfig::default();
            let tid = TabletId(1);
            let mut source =
                PersistentTabletPool::open(fs.clone(), "/sender", clock.clone(), config).unwrap();
            seed_commit_batch(&mut source);
            let original = source
                .pending_primary_replication(tid, Epoch(1))
                .unwrap()
                .pop()
                .unwrap();
            let mut pool =
                PersistentTabletPool::open(fs.clone(), "/receiver", clock.clone(), config).unwrap();
            if v2 {
                pool.enable_catalog_v2();
            }
            let slots = SlotRange::new(0, 63).unwrap();
            pool.register_tablet(TabletRegistration::standard(
                ScopeGroupId::SHARED,
                tid,
                slots,
                Epoch(1),
                TabletRole::Secondary,
                CoverageManifest::new_full(ScopeGroupId::SHARED, tid, slots, Epoch(1)),
            ))
            .unwrap();
            let first = pool.apply_node_replicate_batch(NodeReplicateBatch {
                frames: vec![original.clone()],
            });
            assert!(first.results[0].is_ok());
            if changed_epoch {
                pool.advance_incumbent_epoch(tid, Epoch(2)).unwrap();
            }
            clock.advance_ms(DEFAULT_RETRY_LEDGER_TTL_MS + 1);
            // Reproduce a checkpoint written before the separate local suffix existed.
            for receiver in pool.tablets.values_mut() {
                Arc::make_mut(&mut receiver.retry_ledger).clear_local_replications();
            }
            if retained {
                // A metadata publication covers the WAL header but leaves the data in the WAL.
                pool.publish_manifest_with_files(
                    pool.tablets.clone(),
                    None,
                    pool.next_part_id,
                    &[],
                    &[],
                    &[],
                )
                .unwrap();
            } else {
                assert_eq!(pool.sim_step_seal_head(Some(tid)).unwrap(), 1);
                assert_eq!(pool.sim_step_checkpoint_l0().unwrap().len(), 1);
            }
            assert_eq!(pool.replica_replay_count(), 0);
            drop(pool);
            let mut reopened = PersistentTabletPool::open(
                fs.crash_image().recover(),
                "/receiver",
                clock.clone(),
                config,
            )
            .unwrap();
            let has_proof = !changed_epoch && retained;
            assert_eq!(reopened.replica_replay_count(), u64::from(has_proof));
            assert!(reopened
                .export_portable_retry_ledger(tid)
                .unwrap()
                .is_empty());
            assert_eq!(reopened.maintenance_backlog().0, u64::from(retained));
            let mut original = original;
            if changed_epoch {
                original.epoch = Epoch(2);
            }
            let mut wrong = original.clone();
            wrong.payload_sha256[0] ^= 1;
            let PreparedReplicateBatch::Immediate(checked) = reopened
                .prepare_verified_primary_batch(NodeReplicateBatch {
                    frames: vec![wrong, original],
                })
            else {
                panic!("duplicate confirmation cannot need a new WAL mutation");
            };
            assert_eq!(checked.wal_sync_ops, 0);
            assert!(checked.results[0].is_err());
            assert_eq!(checked.results[1].is_ok(), has_proof);
            assert!(reopened
                .export_portable_retry_ledger(tid)
                .unwrap()
                .is_empty());
        }
    }

    #[test]
    fn reversed_secondary_finish_after_poison_preserves_only_prior_receipts() {
        let fs = CrashFs::new();
        let clock = Arc::new(SimClock::default());
        let config = TabletPoolConfig::default();
        let tid = TabletId(1);
        let mut source =
            PersistentTabletPool::open(fs.clone(), "/source", clock.clone(), config).unwrap();
        let [series, _] = seed_commit_batch(&mut source);
        for seq in [2, 3] {
            let flush = prepare_existing_row(&mut source, series, seq);
            source.publish_wal_up_to(&flush.flush_durable().unwrap());
        }
        let [prior, next, last]: [_; 3] = source
            .pending_primary_replication(tid, Epoch(1))
            .unwrap()
            .try_into()
            .unwrap();
        let mut pool = PersistentTabletPool::open(fs, "/secondary-finish", clock, config).unwrap();
        let slots = SlotRange::new(0, 63).unwrap();
        pool.register_tablet(TabletRegistration::standard(
            ScopeGroupId::SHARED,
            tid,
            slots,
            Epoch(1),
            TabletRole::Secondary,
            CoverageManifest::new_full(ScopeGroupId::SHARED, tid, slots, Epoch(1)),
        ))
        .unwrap();
        let first = pool.apply_node_replicate_batch(NodeReplicateBatch {
            frames: vec![prior.clone()],
        });
        let receipt = first.results[0].as_ref().unwrap();
        assert_eq!(receipt.visible_committed_seq, TabletSeq(1));
        let mut pool = fail_second_wal_sync(pool);
        let published = pool.published_node_lsn;
        let PreparedReplicateBatch::Pending {
            flush,
            tentative_results,
            wal_sync_ops,
        } = pool.prepare_node_replicate_batch(NodeReplicateBatch {
            frames: vec![prior, next.clone(), next],
        })
        else {
            panic!("expected a new frame alongside both retries");
        };
        assert_eq!(wal_sync_ops, 1);
        assert_eq!(flush.replica_sample_count(), 1);
        assert!(tentative_results.iter().all(|item| item.0.is_ok()));
        let synced = flush.flush_durable().unwrap();
        assert_eq!(synced.flushed_lsn, published + 1);
        let later = pool.apply_node_replicate_batch(NodeReplicateBatch { frames: vec![last] });
        assert!(matches!(later.results[0], Err(ContractError::StorageIo(_))));
        assert!(pool.is_poisoned());
        assert_eq!(pool.inflight_wal_flushes, 0);
        assert_eq!(pool.fs.faults().len(), 1);

        let outcome =
            pool.finish_prepared_replicate_batch(tentative_results, wal_sync_ops, Ok(synced));
        assert_eq!(outcome.results[0].as_ref().unwrap(), receipt);
        assert!(outcome.results[1..]
            .iter()
            .all(|r| matches!(r, Err(ContractError::StorageIo(_)))));
        assert_eq!(outcome.wal_sync_ops, 0);
        assert_eq!(pool.published_node_lsn, published);
        let fence = &pool.tablets[&tid].fence;
        assert_eq!(
            (fence.durable_seq, fence.committed_seq),
            (TabletSeq(1), TabletSeq(1))
        );
        assert_eq!(pool.inflight_wal_flushes, 0);
    }

    #[test]
    fn failed_primary_group_sync_rejects_tentative_duplicate_but_preserves_prior_receipt() {
        let fs = CrashFs::new();
        let clock = Arc::new(SimClock::new(0));
        let config = TabletPoolConfig::default();
        let mut pool =
            PersistentTabletPool::open(fs.clone(), "/primary-group", clock.clone(), config)
                .unwrap();
        let [series_id, _] = seed_commit_batch(&mut pool);
        pool.advance_committed_batch(&COMMIT_BATCH).unwrap();
        let wal_path =
            Path::new("/primary-group").join(wal_segment_filename(pool.active_wal_segment_seq()));
        drop(pool);
        let faults = FaultFs::new(
            fs.crash_image().recover(),
            42,
            vec![Rule::once(
                Op::SyncData,
                PathMatch::Exact(wal_path),
                Action::SyncFailure,
            )],
        )
        .unwrap();
        let mut pool = PersistentTabletPool::open(faults, "/primary-group", clock, config).unwrap();
        let sub = TabletWriteSubBatch {
            tablet_id: TabletId(1),
            epoch: Epoch(1),
            scope_id: ScopeId(2),
            sub_batch_id: SubBatchId(30),
            payload_sha256: [1; 32],
            series_defs: vec![],
            samples: vec![(series_id, 2000, SampleValue::Float(25.0))],
            exemplars: Vec::new(),
        };
        let prior = TabletWriteSubBatch {
            sub_batch_id: SubBatchId(1),
            payload_sha256: [0; 32],
            ..sub.clone()
        };
        let old = pool.tablets[&TabletId(1)].staging_samples.clone();
        let outcome = pool.submit_node_write_batch(NodeWriteBatch {
            sub_batches: vec![sub.clone(), sub, prior],
        });
        assert!(pool.is_poisoned());
        let live = &pool.tablets[&TabletId(1)].staging_samples;
        assert_eq!(live.len(), 1);
        assert!(Arc::ptr_eq(&live.chunks[0], &old.chunks[0]));
        assert!(pool.pending_wal_queue.is_empty() && pool.pending_tablets.is_empty());
        assert_eq!(outcome.wal_sync_ops, 0);
        assert!(outcome.results[..2]
            .iter()
            .all(|ack| matches!(ack, Err(ContractError::StorageIo(_)))));
        assert_eq!(
            outcome.results[2].as_ref().unwrap().receipt.tablet_seq,
            TabletSeq(1)
        );
    }

    #[test]
    fn failed_secondary_group_sync_rejects_tentative_duplicate() {
        let fs = CrashFs::new();
        let clock = Arc::new(SimClock::new(0));
        let config = TabletPoolConfig::default();
        let mut source =
            PersistentTabletPool::open(fs.clone(), "/source", clock.clone(), config).unwrap();
        seed_commit_batch(&mut source);
        let mut frames = source
            .pending_primary_replication(TabletId(1), Epoch(1))
            .unwrap();
        frames.push(frames[0].clone());
        let mut secondary =
            PersistentTabletPool::open(fs.clone(), "/secondary", clock.clone(), config).unwrap();
        let slots = SlotRange::new(0, 63).unwrap();
        secondary
            .register_tablet(TabletRegistration::standard(
                ScopeGroupId::SHARED,
                TabletId(1),
                slots,
                Epoch(1),
                TabletRole::Secondary,
                CoverageManifest::new_full(ScopeGroupId::SHARED, TabletId(1), slots, Epoch(1)),
            ))
            .unwrap();
        let wal_path =
            Path::new("/secondary").join(wal_segment_filename(secondary.active_wal_segment_seq()));
        drop(secondary);
        let faults = FaultFs::new(
            fs.crash_image().recover(),
            42,
            vec![Rule::once(
                Op::SyncData,
                PathMatch::Exact(wal_path),
                Action::SyncFailure,
            )],
        )
        .unwrap();
        let mut secondary =
            PersistentTabletPool::open(faults, "/secondary", clock, config).unwrap();
        secondary.enable_catalog_v2();
        let series = frames[0].samples[0].series_id;
        let outcome = secondary.apply_node_replicate_batch(NodeReplicateBatch { frames });
        assert!(secondary.is_poisoned());
        assert!(secondary.pending_wal_queue.is_empty());
        assert!(secondary.pending_tablets.is_empty());
        let state = &secondary.tablets[&TabletId(1)];
        assert!(state.dirty_defs.is_empty());
        assert!(!state.directory.contains_series(series));
        assert_eq!(outcome.wal_sync_ops, 0);
        assert!(outcome
            .results
            .iter()
            .all(|ack| matches!(ack, Err(ContractError::StorageIo(_)))));
    }

    #[test]
    fn failed_commit_batch_keeps_both_tablets_at_the_old_watermark() {
        let fs = CrashFs::new();
        let clock = Arc::new(SimClock::new(0));
        let config = TabletPoolConfig::default();
        let mut pool =
            PersistentTabletPool::open(fs.clone(), "/commit-batch", clock.clone(), config).unwrap();
        let ids = seed_commit_batch(&mut pool);
        let wal_path =
            Path::new("/commit-batch").join(wal_segment_filename(pool.active_wal_segment_seq()));
        drop(pool);
        let before_commit = fs.crash_image();

        for (op, action) in [
            (Op::WriteAt, Action::Eio),
            (Op::SyncData, Action::SyncFailure),
        ] {
            let disk = before_commit.recover();
            let faults = FaultFs::new(
                disk.clone(),
                42,
                vec![Rule::once(op, PathMatch::Exact(wal_path.clone()), action)],
            )
            .unwrap();
            let mut pool =
                PersistentTabletPool::open(faults.clone(), "/commit-batch", clock.clone(), config)
                    .unwrap();
            let coverage_before =
                COMMIT_BATCH.map(|(tablet, _, _)| pool.tablet_coverage(tablet).unwrap().clone());
            assert!(matches!(
                pool.advance_committed_batch(&COMMIT_BATCH),
                Err(ContractError::StorageIo(_))
            ));
            assert_eq!(faults.faults().len(), 1);
            assert!(pool.is_poisoned());
            for ((tablet, _, seq), coverage) in COMMIT_BATCH.into_iter().zip(&coverage_before) {
                let fence = pool.tablet_fence_state(tablet).unwrap();
                assert_eq!(fence.durable_seq, seq);
                assert_eq!(fence.committed_seq, TabletSeq::ZERO);
                assert_eq!(pool.tablet_coverage(tablet).unwrap(), coverage);
            }

            drop(pool);
            let mut reopened = PersistentTabletPool::open(
                disk.crash_image().recover(),
                "/commit-batch",
                clock.clone(),
                config,
            )
            .unwrap();
            for ((tablet, epoch, seq), id) in COMMIT_BATCH.into_iter().zip(ids) {
                let fence = reopened.tablet_fence_state(tablet).unwrap();
                assert_eq!(fence.durable_seq, seq);
                assert_eq!(fence.committed_seq, TabletSeq::ZERO);
                let view = reopened
                    .open_read_view(tablet, ScopeId(2), ReadWatermark::new(epoch, seq))
                    .unwrap();
                assert!(view
                    .query_series_samples(id, TimeRange::inclusive(1_000, 1_000).unwrap())
                    .unwrap()
                    .is_empty());
            }
            reopened.advance_committed_batch(&COMMIT_BATCH).unwrap();
        }
    }

    #[test]
    fn known_primary_writes_reuse_allocator_and_directory_after_reservation_is_durable() {
        let tid = TabletId(1);
        let scope = ScopeId(2);
        let epoch = Epoch(1);
        let slots = SlotRange::new(0, 63).unwrap();
        let fs = CrashFs::new();
        let mut pool = PersistentTabletPool::open(
            fs,
            "/known",
            Arc::new(SimClock::new(0)),
            TabletPoolConfig::default(),
        )
        .unwrap();
        pool.register_tablet(TabletRegistration::standard(
            ScopeGroupId::SHARED,
            tid,
            slots,
            epoch,
            TabletRole::Primary,
            CoverageManifest::new_full(ScopeGroupId::SHARED, tid, slots, epoch),
        ))
        .unwrap();

        let labels = vec![CanonicalLabel::new("__name__", "known").unwrap()];
        let (reserved, is_new) = pool
            .allocate_series(tid, scope, SlotId(0), labels.clone(), OriginSeq::ZERO)
            .unwrap();
        assert!(is_new);
        assert_eq!(reserved.first_origin, OriginSeq::ZERO);
        let sub_batch = |id: u128, defs, sample_id| NodeWriteBatch {
            sub_batches: vec![TabletWriteSubBatch {
                tablet_id: tid,
                epoch,
                scope_id: scope,
                sub_batch_id: SubBatchId(id),
                payload_sha256: [id as u8; 32],
                series_defs: defs,
                samples: vec![(sample_id, id as i64, SampleValue::Float(id as f64))],
                exemplars: Vec::new(),
            }],
        };
        let first =
            pool.submit_node_write_batch(sub_batch(1, vec![reserved.clone()], reserved.series_id));
        assert!(first.results[0].is_ok());

        // Holding these references forces a deep copy if the sample-only path makes them mutable.
        let allocator = pool.tablets[&tid].allocator.as_ref().unwrap().clone();
        let directory = pool.tablets[&tid].directory.clone();
        assert_eq!(
            allocator.get(reserved.series_id).unwrap(),
            directory.get(reserved.series_id).unwrap()
        );
        let (known, is_new) = pool
            .allocate_series(tid, scope, SlotId(0), labels, OriginSeq::ZERO)
            .unwrap();
        assert!(!is_new);
        assert_eq!(known.series_id, reserved.series_id);
        assert_eq!(
            known.first_origin,
            OriginSeq::new(epoch, TabletSeq::FIRST, 0)
        );
        let second = pool.submit_node_write_batch(sub_batch(2, Vec::new(), known.series_id));
        assert!(second.results[0].is_ok());
        let third =
            pool.submit_node_write_batch(sub_batch(3, vec![known.clone()], known.series_id));
        assert!(third.results[0].is_ok());

        // A definition tentatively installed for a rejected sub-batch never reaches the allocator.
        let bad = SeriesDef::new(
            scope,
            SeriesId::encode(SlotId(0), 2).unwrap(),
            vec![CanonicalLabel::new("__name__", "rejected").unwrap()],
            OriginSeq::ZERO,
        )
        .unwrap();
        let unknown = SeriesId::encode(SlotId(0), 3).unwrap();
        let rejected = pool.submit_node_write_batch(sub_batch(4, vec![bad.clone()], unknown));
        assert!(rejected.results[0].is_err());
        let state = &pool.tablets[&tid];
        assert!(Arc::ptr_eq(&allocator, state.allocator.as_ref().unwrap()));
        assert!(Arc::ptr_eq(&directory, &state.directory));
        assert_eq!(
            state.directory.get(known.series_id).unwrap().first_origin,
            known.first_origin
        );
        assert!(state.directory.get(bad.series_id).is_none());
        assert_eq!(state.fence.durable_seq, TabletSeq(3));
        let (next, is_new) = pool
            .allocate_series(tid, scope, SlotId(0), bad.canonical_labels, OriginSeq::ZERO)
            .unwrap();
        assert!(is_new);
        assert_eq!(next.series_id, bad.series_id);
    }

    #[test]
    fn replica_reuses_durable_defs_across_retained_wal_and_v2_manifest() {
        use parking_lot::Mutex;

        let tid = TabletId(1);
        let scope = ScopeId(2);
        let epoch = Epoch(2);
        let slots = SlotRange::new(0, 63).unwrap();
        let clock = Arc::new(SimClock::new(0));
        let config = TabletPoolConfig {
            max_wal_segment_bytes: 4096,
            ..TabletPoolConfig::default()
        };
        let dir = Path::new("/replica-inline");
        let fs = CrashFs::new();
        let open = |fs| PersistentTabletPool::open(fs, dir, clock.clone(), config).unwrap();
        let mut pool = open(fs.clone());
        pool.register_tablet(TabletRegistration::standard(
            ScopeGroupId::SHARED,
            tid,
            slots,
            epoch,
            TabletRole::Secondary,
            CoverageManifest::new_full(ScopeGroupId::SHARED, tid, slots, epoch),
        ))
        .unwrap();
        let mut definition = SeriesDef::new(
            scope,
            SeriesId::encode(SlotId(0), 1).unwrap(),
            vec![
                CanonicalLabel::new("__name__", "replica").unwrap(),
                CanonicalLabel::new("pad", "x".repeat(5000)).unwrap(),
            ],
            OriginSeq::new(epoch, TabletSeq::FIRST, 0),
        )
        .unwrap();
        let write = |pool: &mut PersistentTabletPool<CrashFs, SimClock>,
                     definition: &SeriesDef,
                     seq: u64| {
            let batch = NodeReplicateBatch {
                frames: vec![TabletReplicateFrame {
                    tablet_id: tid,
                    epoch,
                    tablet_seq: TabletSeq(seq),
                    scope_id: scope,
                    sub_batch_id: SubBatchId(u128::from(seq)),
                    payload_sha256: [seq as u8; 32],
                    piggybacked_committed_seq: TabletSeq(seq),
                    inline_series_defs: vec![definition.clone()],
                    samples: vec![TimedSample {
                        series_id: definition.series_id,
                        timestamp_ms: seq as i64,
                        start_timestamp_ms: 0,
                        value: SampleValue::Float(seq as f64),
                        origin: OriginSeq::new(epoch, TabletSeq(seq), 0),
                    }],
                    exemplars: Vec::new(),
                }],
            };
            assert!(pool.apply_node_replicate_batch(batch).results[0].is_ok());
        };
        let latest_defs = |pool: &PersistentTabletPool<CrashFs, SimClock>| {
            let path = dir.join(wal_segment_filename(pool.active_wal_segment_seq()));
            let SegmentScanOutcome::Valid { records, .. } =
                scan_wal_segment(pool.fs().as_ref(), &path).unwrap()
            else {
                panic!("test WAL should be readable");
            };
            let WalRecordPayload::SecondaryReplicate {
                inline_series_defs, ..
            } = &records.last().unwrap().payload
            else {
                panic!("last record should be a replica write");
            };
            inline_series_defs.clone()
        };

        let old_wal = dir.join(wal_segment_filename(pool.active_wal_segment_seq()));
        write(&mut pool, &definition, 1);
        assert_eq!(latest_defs(&pool), vec![definition.clone()]);
        write(&mut pool, &definition, 2);
        assert!(pool.active_wal_segment_seq() > 1);
        assert!(latest_defs(&pool).is_empty());
        drop(pool);

        let fs = fs.crash_image().recover();
        let mut pool = open(fs.clone());
        assert_eq!(
            pool.tablet_fence_state(tid).unwrap().committed_seq,
            TabletSeq(2)
        );
        assert_eq!(
            pool.tablets[&tid].directory.get(definition.series_id),
            Some(definition.clone())
        );
        definition.first_origin = OriginSeq::new(Epoch(1), TabletSeq::FIRST, 0);
        write(&mut pool, &definition, 3);
        assert_eq!(latest_defs(&pool), vec![definition.clone()]);
        pool.enable_catalog_v2();
        let pool = Mutex::new(pool);
        assert!(
            OnlineMaintenance::default()
                .step(&pool)
                .unwrap()
                .wal_segments_unlinked
                > 0
        );
        assert!(fs.metadata(&old_wal).is_err());
        drop(pool);

        let mut pool = open(fs.clone());
        write(&mut pool, &definition, 4);
        assert!(latest_defs(&pool).is_empty());
        drop(pool);
        let pool = open(fs.crash_image().recover());
        let view = pool
            .open_read_view(tid, scope, ReadWatermark::new(epoch, TabletSeq(4)))
            .unwrap();
        assert_eq!(view.visible_series(), vec![definition.clone()]);
        let rows = view
            .query_series_samples(definition.series_id, TimeRange::inclusive(1, 4).unwrap())
            .unwrap();
        assert_eq!(
            rows.iter().map(|row| row.timestamp_ms).collect::<Vec<_>>(),
            vec![1, 2, 3, 4]
        );
    }

    #[test]
    fn open_read_view_snapshot_survives_compaction_unlinking_underlying_parts_and_wal_gc_respects_retained_source(
    ) {
        let clock = Arc::new(SimClock::new(1_000_000));
        let fs = CrashFs::new();
        let cfg = TabletPoolConfig {
            max_wal_segment_bytes: 4096,
            ..TabletPoolConfig::default()
        };
        let mut pool =
            PersistentTabletPool::open(fs.clone(), "/pool", Arc::clone(&clock), cfg).expect("open");

        let r1 = SlotRange::new(0, 127).expect("r1");
        let r2 = SlotRange::new(128, 255).expect("r2");
        for (tid, sr) in [(TabletId(1), r1), (TabletId(2), r2)] {
            pool.register_tablet(TabletRegistration::standard(
                ScopeGroupId::SHARED,
                tid,
                sr,
                Epoch(1),
                TabletRole::Primary,
                CoverageManifest::new_full(ScopeGroupId::SHARED, tid, sr, Epoch(1)),
            ))
            .expect("reg");
        }

        let (def1, _) = pool
            .allocate_series(
                TabletId(1),
                ScopeId(2),
                SlotId(1),
                vec![CanonicalLabel::new("__name__", "m1").expect("l")],
                OriginSeq::ZERO,
            )
            .expect("a1");
        let (def2, _) = pool
            .allocate_series(
                TabletId(2),
                ScopeId(2),
                SlotId(129),
                vec![CanonicalLabel::new("__name__", "m2").expect("l")],
                OriginSeq::ZERO,
            )
            .expect("a2");

        pool.submit_node_write_batch(NodeWriteBatch {
            sub_batches: vec![
                TabletWriteSubBatch {
                    tablet_id: TabletId(1),
                    epoch: Epoch(1),
                    scope_id: ScopeId(2),
                    sub_batch_id: SubBatchId(1),
                    payload_sha256: [1; 32],
                    series_defs: vec![def1.clone()],
                    samples: vec![(def1.series_id, 1_000, SampleValue::Float(7.0))],
                    exemplars: Vec::new(),
                },
                TabletWriteSubBatch {
                    tablet_id: TabletId(2),
                    epoch: Epoch(1),
                    scope_id: ScopeId(2),
                    sub_batch_id: SubBatchId(2),
                    payload_sha256: [2; 32],
                    series_defs: vec![def2.clone()],
                    samples: vec![(def2.series_id, 1_000, SampleValue::Float(9.0))],
                    exemplars: Vec::new(),
                },
            ],
        });
        pool.advance_committed_seq(TabletId(1), Epoch(1), TabletSeq(1))
            .expect("c1");
        pool.advance_committed_seq(TabletId(2), Epoch(1), TabletSeq(1))
            .expect("c2");

        let l0s = pool.sim_step_checkpoint_l0().expect("cp");
        let wm = ReadWatermark::new(Epoch(1), TabletSeq(1));

        // Open a snapshot ReadView while data is in L0, THEN split & unlink the L0 file!
        let snapshot_view = pool
            .open_read_view(TabletId(1), ScopeId(2), wm)
            .expect("open_read_view");
        for l0 in l0s {
            pool.sim_step_compact_l0_to_l1(l0.part_id).expect("split");
        }
        assert!(pool.l0_part_ids(TabletId(1)).expect("l0").is_empty());

        // Snapshot ReadView STILL reads cleanly via retained inode handle!
        let pts = snapshot_view
            .query_series_samples(def1.series_id, TimeRange::inclusive(0, 2_000).expect("tr"))
            .expect("query snapshot after unlink");
        assert_eq!(pts.len(), 1);
        assert_eq!(pts[0].value, SampleValue::Float(7.0));

        // Put Tablet 2 in RetainedSource -> write new uncheckpointed data to Tablet 1 -> remove Tablet 2!
        pool.mark_retained_source(TabletId(2), None)
            .expect("retained source");
        assert!(pool.wal_tracker().min_active_checkpoint_cut().is_some());
        pool.remove_tablet(TabletId(2)).expect("remove t2");
        assert_eq!(
            pool.wal_tracker().min_active_checkpoint_cut(),
            Some((TabletId(1), TabletSeq(1)))
        );

        // Also test full prefix `crash_images` on WAL batch write!
        fs.start_recording(64).expect("rec");
        pool.submit_node_write_batch(NodeWriteBatch {
            sub_batches: vec![TabletWriteSubBatch {
                tablet_id: TabletId(1),
                epoch: Epoch(1),
                scope_id: ScopeId(2),
                sub_batch_id: SubBatchId(3),
                payload_sha256: [3; 32],
                series_defs: Vec::new(),
                samples: vec![(def1.series_id, 2_000, SampleValue::Float(15.0))],
                exemplars: Vec::new(),
            }],
        });
        for step in fs.steps() {
            for img in step.crash_images(512).expect("crash_images") {
                let recovered =
                    PersistentTabletPool::open(img.recover(), "/pool", Arc::clone(&clock), cfg)
                        .expect("recover prefix image");
                let v = recovered
                    .open_read_view(TabletId(1), ScopeId(2), wm)
                    .expect("view");
                let got = v
                    .query_series_samples(
                        def1.series_id,
                        TimeRange::inclusive(0, 2_000).expect("tr"),
                    )
                    .expect("q");
                assert_eq!(got.len(), 1);
                assert_eq!(got[0].value, SampleValue::Float(7.0));
            }
        }
    }

    #[test]
    fn compact_staging_survives_wal_replay_pinned_reads_export_and_checkpoint() {
        let fs = CrashFs::new();
        let dir = "/compact-staging";
        let clock = Arc::new(SimClock::new(0));
        let config = TabletPoolConfig::default();
        let mut pool = PersistentTabletPool::open(fs.clone(), dir, clock.clone(), config).unwrap();
        let [first, _] = seed_commit_batch(&mut pool);
        pool.advance_committed_batch(&COMMIT_BATCH).unwrap();
        let (tid, epoch, _) = COMMIT_BATCH[0];
        let scope = ScopeId(2);
        let mut ids = vec![first];
        let mut defs = Vec::new();
        for n in 1..80 {
            let (def, _) = pool
                .allocate_series(
                    tid,
                    scope,
                    SlotId(0),
                    vec![
                        CanonicalLabel::new("__name__", "commit_batch").unwrap(),
                        CanonicalLabel::new("id", n.to_string()).unwrap(),
                    ],
                    OriginSeq::ZERO,
                )
                .unwrap();
            ids.push(def.series_id);
            defs.push(def);
        }
        let value = |n: usize| match n {
            0 => -0.0,
            1 => f64::from_bits(0x7ff0_0000_0000_0002),
            2 => f64::from_bits(0xfff8_0000_0000_1234),
            _ => n as f64,
        };
        let sub = TabletWriteSubBatch {
            tablet_id: tid,
            epoch,
            scope_id: scope,
            sub_batch_id: SubBatchId(20),
            payload_sha256: [20; 32],
            series_defs: defs,
            samples: ids
                .iter()
                .enumerate()
                .map(|(n, &id)| (id, 2_000, SampleValue::Float(value(n))))
                .collect(),
            exemplars: Vec::new(),
        };
        let before = STAGING_CLONES.get();
        let outcome = pool.submit_node_write_batch_with_starts(
            NodeWriteBatch {
                sub_batches: vec![sub],
            },
            &[vec![1_500; ids.len()]],
        );
        assert_eq!(
            outcome.results[0].as_ref().unwrap().receipt.tablet_seq,
            TabletSeq(2)
        );
        assert_eq!(STAGING_CLONES.get(), before);
        assert_eq!(pool.compact_staging_rows(), ids.len() as u64);
        let point = TimeRange::inclusive(2_000, 2_000).unwrap();
        let range = TimeRange::inclusive(0, 3_000).unwrap();
        let watermark = ReadWatermark::new(epoch, TabletSeq(3));
        let hidden = pool
            .open_selected_read_view(tid, scope, watermark, &[point])
            .unwrap();
        pool.advance_committed_batch(&[(tid, epoch, TabletSeq(2))])
            .unwrap();
        hidden
            .visit_series(
                &[point],
                |_, out| out.push(point),
                |e| e,
                |_, _| panic!("uncommitted row escaped the pinned watermark"),
            )
            .unwrap();
        drop(pool);

        let fs = fs.crash_image().recover();
        let mut pool = PersistentTabletPool::open(fs.clone(), dir, clock.clone(), config).unwrap();
        assert_eq!(pool.compact_staging_rows(), ids.len() as u64);
        let check_point = |pool: &PersistentTabletPool<CrashFs, SimClock>| {
            let result = pool
                .query_scope_window_with_quota(tid, scope, watermark, point, ids.len())
                .unwrap();
            assert_eq!(result.series_samples.len(), ids.len());
            for (n, id) in ids.iter().enumerate() {
                let samples = &result.series_samples[id];
                assert_eq!(samples.len(), 1);
                let row = &samples[0];
                assert_eq!(row.series_id, *id);
                assert_eq!((row.timestamp_ms, row.start_timestamp_ms), (2_000, 1_500));
                assert_eq!(row.origin, OriginSeq::new(epoch, TabletSeq(2), 0));
                let SampleValue::Float(actual) = row.value else {
                    panic!("expected float")
                };
                assert_eq!(actual.to_bits(), value(n).to_bits());
            }
        };
        check_point(&pool);
        let export = pool
            .prepare_slice_export(&LogicalSliceSelector {
                scope_group: ScopeGroupId::SHARED,
                tablet_id: tid,
                slot_range: SlotRange::new(0, 63).unwrap(),
                scope_filter: Some(scope),
                seq_range: SeqRange::new(TabletSeq(2), TabletSeq(2)).unwrap(),
                time_range: point,
            })
            .unwrap();

        // A subsequent small write uses full rows and assigns two distinct ordinals.
        let outcome = pool.submit_node_write_batch(NodeWriteBatch {
            sub_batches: vec![TabletWriteSubBatch {
                tablet_id: tid,
                epoch,
                scope_id: scope,
                sub_batch_id: SubBatchId(30),
                payload_sha256: [30; 32],
                series_defs: vec![],
                samples: vec![
                    (first, 3_000, SampleValue::Float(30.0)),
                    (first, 3_000, SampleValue::Float(31.0)),
                ],
                exemplars: Vec::new(),
            }],
        });
        assert_eq!(
            outcome.results[0].as_ref().unwrap().receipt.tablet_seq,
            TabletSeq(3)
        );
        pool.advance_committed_batch(&[(tid, epoch, TabletSeq(3))])
            .unwrap();
        let rate = pool.pin_rate_read(tid, scope, watermark, range).unwrap();
        let pinned = pool
            .open_selected_read_view(tid, scope, watermark, &[range])
            .unwrap();
        let last = TimeRange::inclusive(3_000, 3_000).unwrap();
        for (windows, latest, expected) in [
            (vec![point], true, vec![(2_000, 0)]),
            (vec![point, last], true, vec![(2_000, 0), (3_000, 1)]),
            (vec![range], false, vec![(1_000, 0), (2_000, 0), (3_000, 1)]),
        ] {
            let mut observed = Vec::new();
            pool.open_selected_read_view(tid, scope, watermark, &windows)
                .unwrap()
                .visit_series_selected(
                    &windows,
                    Some(&[first]),
                    |_, out| {
                        out.extend_from_slice(&windows);
                        latest
                    },
                    |e| e,
                    |def, rows| {
                        assert_eq!(def.series_id, first);
                        observed.extend(rows.iter().map(|s| (s.timestamp_ms, s.origin.ordinal)));
                        Ok(())
                    },
                )
                .unwrap();
            assert_eq!(observed, expected);
        }

        let shared = parking_lot::Mutex::new(pool);
        assert!(
            OnlineMaintenance::default()
                .step(&shared)
                .unwrap()
                .manifest_published
        );
        let pool = shared.into_inner();
        assert_eq!(pool.compact_staging_rows(), 0);
        check_point(&pool);
        // All three snapshots still reference the original, now retired chunks.
        let mut count = 0;
        pinned
            .visit_series(
                &[point],
                |_, out| out.push(point),
                |e| e,
                |_, rows| {
                    count += rows.len();
                    Ok(())
                },
            )
            .unwrap();
        assert_eq!(count, ids.len());
        let mut scan = rate
            .prepare("commit_batch".to_owned(), false, &|| false)
            .unwrap();
        let mut points = Vec::new();
        assert_eq!(
            scan.next_series(&mut points, &|| false).unwrap(),
            Some(first)
        );
        assert_eq!(points, [(1_000, 0.0), (2_000, -0.0), (3_000, 31.0)]);
        assert_eq!(points[1].1.to_bits(), (-0.0_f64).to_bits());
        let (_, chunks) = export.run(ids.len()).unwrap().unwrap();
        assert_eq!(chunks.len(), 1);
        assert_eq!(chunks[0].samples.len(), ids.len());
        for (n, row) in chunks[0].samples.iter().enumerate() {
            assert_eq!(row.series_id, ids[n]);
            assert_eq!(row.start_timestamp_ms, 1_500);
            let SampleValue::Float(actual) = row.value else {
                panic!("expected float")
            };
            assert_eq!(actual.to_bits(), value(n).to_bits());
        }
        drop(pool);
        let reopened =
            PersistentTabletPool::open(fs.crash_image().recover(), dir, clock, config).unwrap();
        assert_eq!(reopened.compact_staging_rows(), 0);
        check_point(&reopened);
    }

    #[test]
    fn staging_rows_interleaved_clone_append_and_split_off_matches_vec_oracle() {
        let sid = SeriesId::encode(SlotId(1), 1).expect("sid");
        let make_sample = |seq: u64| TimedSample {
            series_id: sid,
            timestamp_ms: seq as i64,
            start_timestamp_ms: 0,
            value: SampleValue::Float(seq as f64),
            origin: OriginSeq::new(Epoch(1), TabletSeq(seq), 0),
        };

        let mut live = StagingRows::new();
        let mut oracle: Vec<u64> = Vec::new();
        let mut next_seq = 1u64;

        // Exercises the exact WAL staging + L0 online checkpoint pattern that previously
        // panicked inside `im 15.1.0` / `sized-chunks 0.6.5` `Chunk::split_off`.
        for step in 0..400u64 {
            let base_len = live.len();
            let mut staged = live.clone();
            let batch_len = ((step * 73) % 517) + 1;
            let batch: Vec<TimedSample> = (0..batch_len)
                .map(|_| {
                    let s = make_sample(next_seq);
                    next_seq += 1;
                    s
                })
                .collect();
            staged.extend_batch(ScopeId(2), &batch);

            // Simulate `record_pending_batch` suffix extraction on a cloned buffer.
            let mut copy = staged.clone();
            let delta = copy.split_off(base_len);
            assert_eq!(delta.len(), batch.len());
            live.append(delta);
            oracle.extend(batch.iter().map(|s| s.origin.tablet_seq));

            // Periodically simulate L0 checkpoint prefix retirement via `split_off` while readers hold clones.
            if step % 3 == 0 && live.len() > 250 {
                let reader_snap = live.clone();
                let cut = (live.len() / 2) + ((step as usize) % 37);
                let cut = cut.min(live.len());
                let suffix = live.split_off(cut);
                let retired = std::mem::replace(&mut live, suffix);
                let expected_retired: Vec<u64> = oracle.drain(..cut).collect();
                assert_eq!(
                    retired
                        .into_iter()
                        .map(|(_, s)| s.origin.tablet_seq)
                        .collect::<Vec<_>>(),
                    expected_retired
                );
                assert_eq!(reader_snap.len(), expected_retired.len() + oracle.len());
            }

            assert_eq!(live.len(), oracle.len());
        }
        assert_eq!(
            live.iter()
                .map(|(_, s)| s.origin.tablet_seq)
                .collect::<Vec<_>>(),
            oracle
        );
    }

    #[test]
    fn prepared_wal_flush_lsn_mismatch_poisons_store_and_wal_without_writing() {
        for for_replicate in [false, true] {
            let fs = CrashFs::new();
            let clock = Arc::new(SimClock::new(1_000));
            let mut pool = PersistentTabletPool::open(
                fs.clone(),
                "/lsn-mismatch",
                clock,
                TabletPoolConfig::default(),
            )
            .unwrap();
            let slots = SlotRange::new(0, 15).unwrap();
            pool.register_tablet(TabletRegistration::standard(
                ScopeGroupId::SHARED,
                TabletId(1),
                slots,
                Epoch(1),
                TabletRole::Primary,
                CoverageManifest::new_full(ScopeGroupId::SHARED, TabletId(1), slots, Epoch(1)),
            ))
            .unwrap();

            let sid = SeriesId::encode(SlotId(0), 1).unwrap();
            let chunk = Arc::new(staging::Chunk::Floats(
                staging::FloatHeader::new(
                    ScopeId(2),
                    2_000,
                    0,
                    OriginSeq::new(Epoch(1), TabletSeq(1), 0),
                ),
                vec![(sid, 1.0); staging::MIN_FLOAT_BATCH],
            ));
            let record = PreparedWalRecord::CompactPrimaryFloats {
                tablet_id: TabletId(1),
                epoch: Epoch(1),
                tablet_seq: TabletSeq(1),
                scope_id: ScopeId(2),
                recorded_at: MonoMillis(1_000),
                sub_batch_id: SubBatchId(1),
                payload_sha256: [0x11; 32],
                chunk,
            };
            let flush = PreparedWalFlush::new(
                Arc::clone(&pool.fs),
                Arc::clone(&pool.wal),
                Arc::clone(&pool.poisoned_flag),
                1,
                2, // Deliberate mismatch: 1 record encodes end_lsn == 1, not 2.
                vec![record],
            );

            fs.start_recording(64).unwrap();
            let err = if for_replicate {
                flush.flush_durable_for_replicate().unwrap_err()
            } else {
                flush.flush_durable().unwrap_err()
            };
            assert!(matches!(err, ContractError::CorruptFormat(_)), "{err:?}");
            assert!(pool.is_poisoned(), "store must be poisoned immediately");
            assert!(
                pool.poisoned_handle().load(Ordering::Acquire),
                "lock-free poison flag must be set"
            );
            assert!(
                pool.check_not_poisoned().is_err(),
                "store must refuse subsequent calls"
            );
            assert!(
                pool.wal.wait_flushed(1).is_err(),
                "WalIo must be poisoned immediately"
            );
            assert!(
                !fs.steps()
                    .iter()
                    .any(|s| matches!(s.op, Op::WriteAt | Op::SyncData | Op::SyncAll)),
                "LSN mismatch must abort before any disk write or sync"
            );
        }
    }

    #[test]
    fn encode_prepared_wal_batch_never_emits_coalesced_kind6_frames() {
        use hourwing_tablet_contract::{TabletWalHeader, WalFrameKind, WAL_FLAG_COMPACT_FLOATS};

        fn decode_frame_kinds(bytes: &[u8], start_lsn: u64) -> Vec<(WalFrameKind, u8, u64, u32)> {
            let mut cursor = 0usize;
            let mut expected_lsn = start_lsn;
            let mut out = Vec::new();
            while cursor < bytes.len() {
                let (hdr, body, consumed) =
                    TabletWalHeader::decode_frame(&bytes[cursor..]).unwrap();
                let mut decoded = Vec::new();
                let count = WalRecordPayload::decode_records_with_lsn(
                    hdr,
                    body,
                    expected_lsn,
                    &mut decoded,
                )
                .unwrap();
                out.push((hdr.kind, hdr.flags, count, hdr.ordinal_count));
                expected_lsn += count;
                cursor += consumed;
            }
            assert_eq!(cursor, bytes.len());
            out
        }

        let make_primary =
            |idx: u64, scope: ScopeId, recorded_at: u64, ts: i64, start_ts: i64, rows: usize| {
                let sid = SeriesId::encode(SlotId(0), 1).unwrap();
                let origin = OriginSeq::new(Epoch(1), TabletSeq(idx + 1), 0);
                let chunk = Arc::new(staging::Chunk::Floats(
                    staging::FloatHeader::new(scope, ts, start_ts, origin),
                    vec![(sid, idx as f64); rows],
                ));
                PreparedWalRecord::CompactPrimaryFloats {
                    tablet_id: TabletId(idx + 1),
                    epoch: Epoch(1),
                    tablet_seq: TabletSeq(idx + 1),
                    scope_id: scope,
                    recorded_at: MonoMillis(recorded_at),
                    sub_batch_id: SubBatchId(u128::from(idx + 1)),
                    payload_sha256: [(idx as u8); 32],
                    chunk,
                }
            };

        let make_secondary =
            |idx: u64, scope: ScopeId, recorded_at: u64, ts: i64, start_ts: i64, rows: usize| {
                let sid = SeriesId::encode(SlotId(0), 1).unwrap();
                let origin = OriginSeq::new(Epoch(1), TabletSeq(idx + 1), 0);
                let chunk = Arc::new(staging::Chunk::Floats(
                    staging::FloatHeader::new(scope, ts, start_ts, origin),
                    vec![(sid, idx as f64); rows],
                ));
                PreparedWalRecord::CompactSecondaryFloats {
                    tablet_id: TabletId(idx + 1),
                    epoch: Epoch(1),
                    tablet_seq: TabletSeq(idx + 1),
                    scope_id: scope,
                    recorded_at: MonoMillis(recorded_at),
                    sub_batch_id: SubBatchId(u128::from(idx + 1)),
                    payload_sha256: [(idx as u8); 32],
                    piggybacked_committed_seq: TabletSeq(idx + 1),
                    chunk,
                }
            };

        // 1. Homogeneous multi-tablet primary & secondary batches (same scope, recorded_at,
        //    timestamp_ms, start_timestamp_ms) must emit individual compact single-record frames
        //    and ZERO WalFrameKind::CoalescedBatch (kind 6) frames across all batch sizes.
        for n in [2usize, 16, 32, 257] {
            let recs: Vec<_> = (0..n as u64)
                .map(|i| make_primary(i, ScopeId(2), 1_000, 2_000, 0, 1))
                .collect();
            let (bytes, end_lsn, updates) = encode_prepared_wal_batch(10, &recs).unwrap();
            assert_eq!(end_lsn, 10 + n as u64 - 1);
            assert_eq!(updates.len(), n);
            let frames = decode_frame_kinds(&bytes, 10);
            assert_eq!(
                frames.len(),
                n,
                "primary n={n} must emit 1 frame per tablet"
            );
            assert!(
                frames.iter().all(|&(k, f, c, ord)| {
                    k == WalFrameKind::Samples && f == WAL_FLAG_COMPACT_FLOATS && c == 1 && ord == 1
                }),
                "primary n={n} must emit only compact Samples frames (0 CoalescedBatch)"
            );
            assert_eq!(
                frames
                    .iter()
                    .filter(|&&(k, _, _, _)| k == WalFrameKind::CoalescedBatch)
                    .count(),
                0
            );

            let sec_recs: Vec<_> = (0..n as u64)
                .map(|i| make_secondary(i, ScopeId(2), 1_000, 2_000, 0, 1))
                .collect();
            let (sec_bytes, sec_end, sec_updates) =
                encode_prepared_wal_batch(10, &sec_recs).unwrap();
            assert_eq!(sec_end, 10 + n as u64 - 1);
            assert_eq!(sec_updates.len(), n);
            let sec_frames = decode_frame_kinds(&sec_bytes, 10);
            assert_eq!(
                sec_frames.len(),
                n,
                "secondary n={n} must emit 1 frame per tablet"
            );
            assert!(
                sec_frames.iter().all(|&(k, f, c, ord)| {
                    k == WalFrameKind::Samples && f == WAL_FLAG_COMPACT_FLOATS && c == 1 && ord == 1
                }),
                "secondary n={n} must emit only compact Samples frames (0 CoalescedBatch)"
            );
        }

        // 2. Large homogeneous chunks (> 4 MiB total) still emit per-tablet compact frames, 0 kind 6.
        let big_sid = SeriesId::encode(SlotId(0), 1).unwrap();
        let big_rows: Vec<(SeriesId, f64)> = vec![(big_sid, 1.5); staging::STAGING_CHUNK_CAP];
        let big_chunk = Arc::new(staging::Chunk::Floats(
            staging::FloatHeader::new(
                ScopeId(2),
                3_000,
                0,
                OriginSeq::new(Epoch(1), TabletSeq(1), 0),
            ),
            big_rows,
        ));
        let big_primary: Vec<PreparedWalRecord> = (0..75u64)
            .map(|i| PreparedWalRecord::CompactPrimaryFloats {
                tablet_id: TabletId(i + 1),
                epoch: Epoch(1),
                tablet_seq: TabletSeq(1),
                scope_id: ScopeId(2),
                recorded_at: MonoMillis(1_000),
                sub_batch_id: SubBatchId(u128::from(i + 1)),
                payload_sha256: [i as u8; 32],
                chunk: Arc::clone(&big_chunk),
            })
            .collect();
        let (p75_bytes, p75_end, _) = encode_prepared_wal_batch(1, &big_primary).unwrap();
        assert_eq!(p75_end, 75);
        let p75 = decode_frame_kinds(&p75_bytes, 1);
        assert_eq!(p75.len(), 75);
        assert!(p75.iter().all(|&(k, f, c, ord)| {
            k == WalFrameKind::Samples
                && f == WAL_FLAG_COMPACT_FLOATS
                && c == 1
                && ord == staging::STAGING_CHUNK_CAP as u32
        }));

        let big_secondary: Vec<PreparedWalRecord> = (0..74u64)
            .map(|i| PreparedWalRecord::CompactSecondaryFloats {
                tablet_id: TabletId(i + 1),
                epoch: Epoch(1),
                tablet_seq: TabletSeq(1),
                scope_id: ScopeId(2),
                recorded_at: MonoMillis(1_000),
                sub_batch_id: SubBatchId(u128::from(i + 1)),
                payload_sha256: [i as u8; 32],
                piggybacked_committed_seq: TabletSeq(1),
                chunk: Arc::clone(&big_chunk),
            })
            .collect();
        let (s74_bytes, s74_end, _) = encode_prepared_wal_batch(1, &big_secondary).unwrap();
        assert_eq!(s74_end, 74);
        let s74 = decode_frame_kinds(&s74_bytes, 1);
        assert_eq!(s74.len(), 74);
        assert!(s74.iter().all(|&(k, f, c, ord)| {
            k == WalFrameKind::Samples
                && f == WAL_FLAG_COMPACT_FLOATS
                && c == 1
                && ord == staging::STAGING_CHUNK_CAP as u32
        }));

        // 3. Mixed scopes, timestamps, start_timestamps, recorded_at, and interleaved Full Fence
        //    all encode as single-record frames with contiguous LSNs and 0 CoalescedBatch frames.
        let mixed = vec![
            make_primary(0, ScopeId(2), 1_000, 2_000, 0, 2),
            make_primary(1, ScopeId(2), 1_000, 2_000, 0, 2),
            make_primary(2, ScopeId(3), 1_000, 2_000, 0, 2),
            make_primary(3, ScopeId(3), 1_000, 2_500, 0, 2),
            make_primary(4, ScopeId(3), 1_000, 2_500, 500, 2),
            make_primary(5, ScopeId(3), 2_000, 2_500, 500, 2),
            PreparedWalRecord::Full(
                TabletId(1),
                Epoch(1),
                TabletSeq::ZERO,
                ScopeId::DEFAULT,
                WalRecordPayload::Fence {
                    min_epoch: Epoch(1),
                },
            ),
            make_primary(6, ScopeId(3), 2_000, 2_500, 500, 2),
            make_primary(7, ScopeId(3), 2_000, 2_500, 500, 2),
        ];
        let (mixed_bytes, mixed_end, _) = encode_prepared_wal_batch(1, &mixed).unwrap();
        assert_eq!(mixed_end, 9);
        let mixed_kinds: Vec<_> = decode_frame_kinds(&mixed_bytes, 1)
            .into_iter()
            .map(|(k, _, c, _)| (k, c))
            .collect();
        assert_eq!(
            mixed_kinds,
            vec![
                (WalFrameKind::Samples, 1),
                (WalFrameKind::Samples, 1),
                (WalFrameKind::Samples, 1),
                (WalFrameKind::Samples, 1),
                (WalFrameKind::Samples, 1),
                (WalFrameKind::Samples, 1),
                (WalFrameKind::Fence, 1),
                (WalFrameKind::Samples, 1),
                (WalFrameKind::Samples, 1),
            ]
        );

        let mixed_sec = vec![
            make_secondary(0, ScopeId(2), 1_000, 2_000, 0, 2),
            make_secondary(1, ScopeId(2), 1_000, 2_000, 0, 2),
            make_secondary(2, ScopeId(3), 1_000, 2_000, 0, 2),
            make_secondary(3, ScopeId(3), 1_000, 2_500, 0, 2),
            make_secondary(4, ScopeId(3), 1_000, 2_500, 500, 2),
            make_secondary(5, ScopeId(3), 2_000, 2_500, 500, 2),
        ];
        let (mixed_sec_bytes, mixed_sec_end, _) = encode_prepared_wal_batch(1, &mixed_sec).unwrap();
        assert_eq!(mixed_sec_end, 6);
        let mixed_sec_kinds: Vec<_> = decode_frame_kinds(&mixed_sec_bytes, 1)
            .into_iter()
            .map(|(k, _, c, _)| (k, c))
            .collect();
        assert_eq!(mixed_sec_kinds, vec![(WalFrameKind::Samples, 1); 6]);
    }

    #[test]
    fn coalesced_secondary_super_frame_restores_retained_replica_proof() {
        use crate::wal::{
            append_coalesced_secondary_floats_super_frame_into, CompactSecondaryEntry,
        };
        use hourwing_tablet_contract::retry_ledger::DEFAULT_RETRY_LEDGER_TTL_MS;
        use hourwing_tablet_contract::{TabletWalHeader, TabletWalSegmentHeader, WalFrameKind};

        let fs = CrashFs::new();
        let clock = Arc::new(SimClock::new(10_000));
        let config = TabletPoolConfig {
            max_wal_segment_bytes: 1024 * 1024,
            ..TabletPoolConfig::default()
        };
        let mut pool =
            PersistentTabletPool::open(fs.clone(), "/retained-proof", clock.clone(), config)
                .unwrap();
        let scope = ScopeId(2);
        let rows_per_tablet = staging::MIN_FLOAT_BATCH as u64;
        for t in 1..=2u64 {
            let lo = ((t - 1) * 16) as u16;
            let slots = SlotRange::new(lo, lo + 15).unwrap();
            pool.register_tablet(TabletRegistration::standard(
                ScopeGroupId::SHARED,
                TabletId(t),
                slots,
                Epoch(1),
                TabletRole::Secondary,
                CoverageManifest::new_full(ScopeGroupId::SHARED, TabletId(t), slots, Epoch(1)),
            ))
            .unwrap();
        }

        // Seq 1: define 64 series on each secondary tablet at Epoch(1).
        let seq1 = NodeReplicateBatch {
            frames: (1..=2u64)
                .map(|t| {
                    let origin = OriginSeq::new(Epoch(1), TabletSeq(1), 0);
                    let mut defs = Vec::new();
                    let mut samples = Vec::new();
                    for j in 0..rows_per_tablet {
                        let slot = SlotId(((t - 1) * 16 + (j / 4)) as u16);
                        let sid = SeriesId::encode(slot, (j % 4) + 1).unwrap();
                        defs.push(
                            SeriesDef::new(
                                scope,
                                sid,
                                vec![
                                    CanonicalLabel::new("__name__", "proof_metric").unwrap(),
                                    CanonicalLabel::new("j", j.to_string()).unwrap(),
                                    CanonicalLabel::new("t", t.to_string()).unwrap(),
                                ],
                                origin,
                            )
                            .unwrap(),
                        );
                        samples.push(TimedSample {
                            series_id: sid,
                            timestamp_ms: 1_000,
                            start_timestamp_ms: 0,
                            value: SampleValue::Float(j as f64),
                            origin,
                        });
                    }
                    TabletReplicateFrame {
                        tablet_id: TabletId(t),
                        epoch: Epoch(1),
                        tablet_seq: TabletSeq(1),
                        scope_id: scope,
                        sub_batch_id: SubBatchId(u128::from(t)),
                        payload_sha256: [t as u8; 32],
                        piggybacked_committed_seq: TabletSeq(1),
                        inline_series_defs: defs,
                        samples,
                        exemplars: Vec::new(),
                    }
                })
                .collect(),
        };
        assert!(pool
            .apply_node_replicate_batch(seq1)
            .results
            .iter()
            .all(Result::is_ok));

        // Advance both tablets to Epoch(3), then append an explicit legacy-dev kind-6
        // CoalescedBatch secondary super-frame carrying seq 2 with older origin epochs (1 and 2).
        for t in 1..=2u64 {
            pool.advance_incumbent_epoch(TabletId(t), Epoch(3)).unwrap();
        }
        drop(pool);

        let seq2_frames: Vec<TabletReplicateFrame> = (1..=2u64)
            .map(|t| {
                let origin = OriginSeq::new(Epoch(t), TabletSeq(2), 0);
                let samples = (0..rows_per_tablet)
                    .map(|j| {
                        let slot = SlotId(((t - 1) * 16 + (j / 4)) as u16);
                        let sid = SeriesId::encode(slot, (j % 4) + 1).unwrap();
                        TimedSample {
                            series_id: sid,
                            timestamp_ms: 2_000,
                            start_timestamp_ms: 0,
                            value: SampleValue::Float((t * 100 + j) as f64),
                            origin,
                        }
                    })
                    .collect();
                TabletReplicateFrame {
                    tablet_id: TabletId(t),
                    epoch: Epoch(3),
                    tablet_seq: TabletSeq(2),
                    scope_id: scope,
                    sub_batch_id: SubBatchId(200 + u128::from(t)),
                    payload_sha256: [(t + 0x40) as u8; 32],
                    piggybacked_committed_seq: TabletSeq(2),
                    inline_series_defs: Vec::new(),
                    samples,
                    exemplars: Vec::new(),
                }
            })
            .collect();

        let seg_path = Path::new("/retained-proof").join(wal_segment_filename(1));
        let seg_file = fs.open(&seg_path, Open::READ).unwrap();
        let seg_hdr = TabletWalSegmentHeader::read_from(&seg_file).unwrap();
        let seg_len = seg_file.metadata().unwrap().len;
        drop(seg_file);
        let SegmentScanOutcome::Valid { records, .. } = scan_wal_segment(&fs, &seg_path).unwrap()
        else {
            panic!("expected valid WAL segment 1");
        };
        let next_lsn = seg_hdr.first_node_lsn + records.len() as u64;
        let rows_by_tablet: Vec<Vec<(SeriesId, f64)>> = (1..=2u64)
            .map(|t| {
                (0..rows_per_tablet)
                    .map(|j| {
                        let slot = SlotId(((t - 1) * 16 + (j / 4)) as u16);
                        let sid = SeriesId::encode(slot, (j % 4) + 1).unwrap();
                        (sid, (t * 100 + j) as f64)
                    })
                    .collect()
            })
            .collect();
        let shas: [[u8; 32]; 2] = [[0x41; 32], [0x42; 32]];
        let entries = [
            CompactSecondaryEntry {
                tablet_id: TabletId(1),
                epoch: Epoch(3),
                tablet_seq: TabletSeq(2),
                piggybacked_committed_seq: TabletSeq(2),
                origin_epoch: Epoch(1),
                origin_seq: TabletSeq(2),
                sub_batch_id: SubBatchId(201),
                payload_sha256: &shas[0],
                rows: &rows_by_tablet[0],
            },
            CompactSecondaryEntry {
                tablet_id: TabletId(2),
                epoch: Epoch(3),
                tablet_seq: TabletSeq(2),
                piggybacked_committed_seq: TabletSeq(2),
                origin_epoch: Epoch(2),
                origin_seq: TabletSeq(2),
                sub_batch_id: SubBatchId(202),
                payload_sha256: &shas[1],
                rows: &rows_by_tablet[1],
            },
        ];
        let mut super_frame = Vec::new();
        append_coalesced_secondary_floats_super_frame_into(
            &mut super_frame,
            next_lsn,
            scope,
            MonoMillis(10_000),
            2_000,
            0,
            &entries,
        )
        .unwrap();
        let rw = fs.open(&seg_path, Open::RW).unwrap();
        hourwing_faultfs::write_all_at(&rw, &super_frame, seg_len).unwrap();
        rw.sync_all().unwrap();
        drop(rw);

        // Confirm on-disk WAL carries the legacy-dev CoalescedBatch super-frame for seq 2.
        let raw_file = fs.open(&seg_path, Open::READ).unwrap();
        let raw_len = raw_file.metadata().unwrap().len as usize;
        let mut raw_bytes = vec![0u8; raw_len];
        hourwing_faultfs::read_exact_at(&raw_file, &mut raw_bytes, 0).unwrap();
        drop(raw_file);
        let mut cursor = WAL_SEGMENT_HEADER_LEN;
        let mut coalesced = 0usize;
        while cursor < raw_bytes.len() {
            let (hdr, _, consumed) = TabletWalHeader::decode_frame(&raw_bytes[cursor..]).unwrap();
            if hdr.kind == WalFrameKind::CoalescedBatch {
                coalesced += 1;
            }
            cursor += consumed;
        }
        assert_eq!(coalesced, 1);

        // Open pool to replay the kind-6 super-frame, then expire client ledger, clear local
        // replication proofs, and publish manifest covering the WAL LSN while leaving wal-1
        // retained on disk (triggers restore_retained_replica_proof on reopen).
        let mut pool =
            PersistentTabletPool::open(fs.clone(), "/retained-proof", clock.clone(), config)
                .unwrap();
        for t in 1..=2u64 {
            assert_eq!(
                pool.tablet_fence_state(TabletId(t)).unwrap().durable_seq,
                TabletSeq(2)
            );
        }
        clock.advance_ms(DEFAULT_RETRY_LEDGER_TTL_MS + 1);
        for receiver in pool.tablets.values_mut() {
            Arc::make_mut(&mut receiver.retry_ledger).clear_local_replications();
        }
        pool.publish_manifest_with_files(
            pool.tablets.clone(),
            None,
            pool.next_part_id,
            &[],
            &[],
            &[],
        )
        .unwrap();
        assert_eq!(pool.replica_replay_count(), 0);
        drop(pool);

        let mut reopened = PersistentTabletPool::open(
            fs.crash_image().recover(),
            "/retained-proof",
            clock,
            config,
        )
        .unwrap();
        // Both tablets' seq 2 proofs must be restored from the retained WAL
        // (seq 1 had Epoch(1) != installed_epoch Epoch(3), so only the 2 seq 2 CoalescedBatch entries restore).
        assert_eq!(reopened.replica_replay_count(), 2);
        for orig in seq2_frames {
            let mut wrong = orig.clone();
            wrong.payload_sha256[0] ^= 1;
            let PreparedReplicateBatch::Immediate(checked) = reopened
                .prepare_verified_primary_batch(NodeReplicateBatch {
                    frames: vec![wrong, orig],
                })
            else {
                panic!("duplicate confirmation from restored proof must be Immediate");
            };
            assert_eq!(checked.wal_sync_ops, 0);
            assert!(checked.results[0].is_err());
            assert!(checked.results[1].is_ok());
        }
    }

    #[test]
    fn capture_online_snapshot_rejects_mismatched_secondary_hint_and_duplicate_hints() {
        let dir = tempfile::tempdir().unwrap();
        let store_dir = dir.path().join("node-2");
        let fs = hourwing_faultfs::RealFs::default();
        let clock = Arc::new(SimClock::new(1_000));
        let mut pool =
            PersistentTabletPool::open(fs, &store_dir, clock, TabletPoolConfig::default()).unwrap();
        let slots = SlotRange::new(0, 63).unwrap();
        pool.register_tablet(TabletRegistration::standard(
            ScopeGroupId::SHARED,
            TabletId(1),
            slots,
            Epoch(1),
            TabletRole::Secondary,
            CoverageManifest::new_full(ScopeGroupId::SHARED, TabletId(1), slots, Epoch(1)),
        ))
        .unwrap();

        // Hint ahead of durable_seq (target 5 > durable 0) MUST fail closed instead of silently skipping.
        let dest1 = dir.path().join("snap-ahead");
        assert!(
            pool.capture_online_snapshot(&dest1, &[(TabletId(1), Epoch(1), TabletSeq(5))])
                .is_err(),
            "secondary hint exceeding local durable_seq must fail closed"
        );

        // Duplicate hint for the same tablet_id MUST fail closed.
        let dest2 = dir.path().join("snap-dup");
        assert!(
            pool.capture_online_snapshot(
                &dest2,
                &[
                    (TabletId(1), Epoch(1), TabletSeq(0)),
                    (TabletId(1), Epoch(1), TabletSeq(0)),
                ]
            )
            .is_err(),
            "duplicate secondary hint for same tablet must fail closed"
        );

        // Strict V2 capture with matching hint succeeds and exposes fenced_epoch + published_files
        // including MANIFEST and empty active WAL segment.
        let dest3 = dir.path().join("snap-ok");
        let summary = pool
            .capture_online_snapshot_strict(&dest3, &[(TabletId(1), Epoch(1), TabletSeq(0))])
            .expect("matching secondary hint should succeed");
        assert_eq!(summary.tablets.len(), 1);
        assert_eq!(summary.tablets[0].epoch, 1);
        assert_eq!(summary.tablets[0].fenced_epoch, 1);
        assert_eq!(summary.tablets[0].role, "secondary");
        assert!(
            summary
                .published_files
                .iter()
                .any(|f| f.kind == "manifest" && f.relative_path == "MANIFEST"),
            "published_files must include MANIFEST"
        );
        assert!(
            summary
                .published_files
                .iter()
                .any(|f| f.kind == "wal" && f.relative_path.starts_with("wal-")),
            "published_files must include active WAL segment even when empty"
        );

        // Strict V2 capture rejects unknown tablet hint.
        let dest4 = dir.path().join("snap-unknown");
        assert!(pool
            .capture_online_snapshot_strict(&dest4, &[(TabletId(99), Epoch(1), TabletSeq(0))])
            .is_err());
    }
}

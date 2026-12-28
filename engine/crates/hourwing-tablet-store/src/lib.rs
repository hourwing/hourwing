// SPDX-License-Identifier: Apache-2.0
//! Disk-backed `HWTBL0P1` L0 multi-scope segmented parts, `HWPART01` L1+ per-scope time-indexed
//! parts, adaptive union compaction (`U`, amplification `a`, `2^k` hash split), `HWTBMAN1`
//! ordered atomic manifest, and `PersistentTabletPool<F, C>` storage engine (M1-G5).

#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::unwrap_used))]

pub mod codec;
pub mod cold_s3;
pub mod compaction;
pub mod l0_part;
pub mod l1_part;
pub mod manifest;
pub mod part_pages;
pub mod store_pool;
pub mod wal;

pub use codec::{
    build_encoded_sample_section, compute_logical_slice_digest, decode_replicate_samples,
    decode_samples_page, encode_compact_float_samples, encode_compact_float_samples_limited,
    encode_samples_page, PageIndexEntry, MAX_SAMPLES_PER_PAGE,
};
pub use compaction::{
    active_series_across_parts, dedup_samples_lww, execute_l1_compaction, l0_part_filename,
    l1_part_filename, plan_next_compaction, split_l0_parts_to_l1, CompactionExecution,
    CompactionPlannerConfig, CompactionTask, ScopeTierClassifier, ScopeTierConfig,
};
pub use l0_part::{
    encode_l0_part_bytes, encode_l0_part_bytes_with_exemplars, write_l0_part_file,
    write_l0_part_file_with_exemplars, L0DecodedSectionIndex, L0PartReader, L0ScopeInput,
    L0SectionSummary, WindowQueryError, WindowQueryOutcome, L0_FOOTER_LEN,
};
pub use l1_part::{
    encode_l1_part_bytes, encode_l1_part_bytes_with_exemplars, hash_shard_for_series,
    write_l1_part_file, write_l1_part_file_with_exemplars, L1PartBuildParams, L1PartReader,
    L1_FOOTER_LEN,
};
pub use manifest::{
    publish_manifest_ordered, read_manifest_if_present, NodeManifestSnapshot,
    PersistedRetryLedgerEntry, TabletManifestEntry, MANIFEST_FILENAME, MANIFEST_HEADER_LEN,
    MANIFEST_TEMP_FILENAME,
};
pub use part_pages::{query_work_stats, QueryWorkStats};
pub use store_pool::{
    decode_logical_slice, encode_logical_slice, inspect_store_readonly,
    parse_retention_duration_ms, rejoin_keep, CatalogChange, CompactFloatSamples,
    DiskCommittedReadView, Enrollment, ExemplarReadView, MaintenanceMode, OnlineMaintenance,
    OnlineMaintenanceStep, OnlineSnapshotSummary, OnlineTabletSnapshotEntry, PageTrimPolicy,
    PersistentTabletPool, PreVerifiedPrimaryFloats, PreVerifiedSecondaryFrame,
    PreparedCommitAdvance, PreparedReplicateBatch, PreparedWalFlush, PreparedWriteBatch,
    PublishedSnapshotFile, ReadonlyStoreInspection, Rejoin, ReplicateSamples, RoleChange,
    SharedPoolLock, SliceExport, SlicePartWriter, StagedSliceParts, TabletFenceSnapshot,
    TabletFenceSnapshotEntry, TabletPoolConfig, COMPACT_FLOAT_MAX_BATCH, COMPACT_FLOAT_MIN_BATCH,
};
pub use wal::{
    encode_wal_batch, scan_wal_segment, wal_segment_filename, ClosedWalSegmentMeta,
    DecodedWalRecord, SegmentScanOutcome, SharedWalWriter, WalFlushMeta, WalIo, WalRecordPayload,
};

// SPDX-License-Identifier: Apache-2.0
//! Atomic multi-tablet `HWTBMAN1` manifest codec and ordered FaultFs publication barrier
//! (Contract Item 1.4, Spec §5.5).

use crate::codec::{
    compress_framed_block, decode_origin_seq, decode_series_bitmap, decode_series_time_bounds,
    decompress_framed_block, encode_origin_seq, encode_series_bitmap,
    encode_series_time_bounds_iter, encoded_series_time_bounds_len, MAX_DECOMPRESSED_META_BYTES,
};
use crate::wal::ClosedWalSegmentMeta;
use hourwing_encoding::varint::{put_uvarint, put_varint, uvarint_len, varint_len, Reader};
use hourwing_faultfs::protocol::{atomic_replace, stabilize_manifest};
use hourwing_faultfs::{read_exact_at, File, Fs, Open};
use hourwing_tablet_contract::coverage::{
    BackfillCursor, BackfillSourceState, CoverageCheck, CoverageManifest, SeqRange, TimeRange,
};
use hourwing_tablet_contract::error::{ContractError, Result};
use hourwing_tablet_contract::fence::{
    EpochSeqSpan, LineageHistory, TabletFenceState, TabletRole, WalSegmentSpan,
};
use hourwing_tablet_contract::format::{L0_PART_MAGIC, MANIFEST_MAGIC, PART_MAGIC};
use hourwing_tablet_contract::ids::{
    Epoch, NodeId, ReadWatermark, ScopeGroupId, ScopeId, SeriesId, SlotId, SlotRange, SubBatchId,
    TabletId, TabletSeq,
};
use hourwing_tablet_contract::parts::{
    L0PartMeta, L0ScopeSection, SeriesIdBitmap, SeriesTimeIndex, SingleScopePartMeta,
};
use hourwing_tablet_contract::retry_ledger::{
    ExportedRetryLedgerEntry, MonoMillis, RetryLedger, RetryLedgerKey, SubBatchReceipt,
};
use hourwing_tablet_contract::series::SeriesDef;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

/// Fixed 32-byte header of `HWTBMAN1` `MANIFEST` files.
pub const MANIFEST_HEADER_LEN: usize = 32;
pub const MANIFEST_FILENAME: &str = "MANIFEST";
pub const MANIFEST_TEMP_FILENAME: &str = "MANIFEST.tmp";
const MANIFEST_FORMAT_VERSION: u32 = 2;
const MANIFEST_FORMAT_VERSION_V1: u32 = 1;

const MAX_V1_CLOSED_WAL_SEGMENTS: usize = 1 << 16;
const MAX_V1_CLOSED_WAL_TABLETS: usize = 1 << 16;
const MAX_V1_TABLETS: usize = 1 << 16;
const MAX_V1_SERIES_DEFS: usize = 1 << 22;
const MAX_V1_RETRY_LEDGER_ENTRIES: usize = 1 << 20;
const MAX_V1_L0_PARTS: usize = 1 << 16;
const MAX_V1_L0_SECTIONS: usize = 1 << 16;
const MAX_V1_L1_PARTS: usize = 1 << 18;
const MAX_FENCE_SLOTS: usize = 4096;
const MAX_LINEAGE_SPANS: usize = LineageHistory::MAX_SPANS;
const MAX_SEQ_RANGES: usize = CoverageManifest::MAX_SEQ_RANGES;
const MAX_PENDING_TIME_RANGES: usize = CoverageManifest::MAX_PENDING_TIME_RANGES;

mod parts;
pub(crate) use parts::{PartOutputs, SyncedParts};

#[path = "manifest/v2.rs"]
mod v2;

pub(crate) use v2::{
    is_catalog_file_name, publish_manifest_v2_with_zstd_upgrade, read_manifest_readonly,
    read_manifest_with_bounds, validate_v2_manifest_snapshot, CatalogEdit, CatalogPublication,
    CatalogRoot,
};
#[cfg(test)]
pub(crate) use v2::{publish_manifest_v2, read_manifest_generation};

/// Dual-clock retry ledger snapshot entry preserving both local `recorded_at` and portable `age_ms`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PersistedRetryLedgerEntry {
    pub key: RetryLedgerKey,
    pub payload_sha256: [u8; 32],
    pub receipt: SubBatchReceipt,
    pub recorded_at: MonoMillis,
    pub age_ms: u64,
}

/// Complete durable state of one registered tablet inside `HWTBMAN1`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TabletManifestEntry {
    pub scope_group: ScopeGroupId,
    pub fence: TabletFenceState,
    pub coverage: CoverageManifest,
    pub series_defs: Vec<SeriesDef>,
    pub retry_ledger_entries: Vec<PersistedRetryLedgerEntry>,
    pub l0_parts: Vec<L0PartMeta>,
    pub l1_parts: Vec<SingleScopePartMeta>,
}

impl TabletManifestEntry {
    /// V2 writes only part membership. Keep the original ownership fields for
    /// validation without retaining the source indexes.
    /// Only the V2 publisher may consume this projection. On recovery the part
    /// readers reconstruct the full metadata from the immutable files.
    pub(crate) fn for_catalog<'a>(
        scope_group: ScopeGroupId,
        fence: &TabletFenceState,
        coverage: &CoverageManifest,
        retry_ledger_entries: Vec<PersistedRetryLedgerEntry>,
        l0: impl Iterator<Item = &'a L0PartMeta>,
        l1: impl Iterator<Item = &'a SingleScopePartMeta>,
    ) -> Self {
        // Share one empty bitmap per tablet, allocated only on the first L1 part.
        let mut empty: Option<SeriesIdBitmap> = None;
        Self {
            scope_group,
            fence: fence.clone(),
            coverage: coverage.clone(),
            series_defs: Vec::new(),
            retry_ledger_entries,
            l0_parts: l0
                .map(|part| L0PartMeta {
                    sections: Vec::new(),
                    ..*part
                })
                .collect(),
            l1_parts: l1
                .map(|part| SingleScopePartMeta {
                    series_bitmap: empty.get_or_insert_default().clone(),
                    series_time_bounds: Default::default(),
                    ..*part
                })
                .collect(),
        }
    }
}

/// Node-wide multi-tablet atomic manifest (`HWTBMAN1`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NodeManifestSnapshot {
    pub manifest_seq: u64,
    /// Shared WAL `node_lsn` up to which all metadata mutations are already incorporated.
    pub manifest_node_lsn: u64,
    pub next_part_id: u64,
    pub active_wal_segment_seq: u64,
    pub saved_at_millis: u64,
    pub closed_wal_segments: Vec<ClosedWalSegmentMeta>,
    pub tablets: Vec<TabletManifestEntry>,
}

impl NodeManifestSnapshot {
    pub fn empty() -> Self {
        Self {
            manifest_seq: 0,
            manifest_node_lsn: 0,
            next_part_id: 1,
            active_wal_segment_seq: 1,
            saved_at_millis: 0,
            closed_wal_segments: Vec::new(),
            tablets: Vec::new(),
        }
    }

    pub fn encode(&self, zstd_level: i32) -> Result<Vec<u8>> {
        self.encode_with_tablets(self.tablets.len(), zstd_level, |raw| {
            for tablet in &self.tablets {
                encode_tablet_entry(raw, tablet)?;
            }
            Ok(())
        })
    }

    pub(crate) fn encode_with_tablets(
        &self,
        tablet_count: usize,
        zstd_level: i32,
        encode_tablets: impl FnOnce(&mut Vec<u8>) -> Result<()>,
    ) -> Result<Vec<u8>> {
        if self.next_part_id == 0 {
            return Err(ContractError::InvalidArgument(
                "HWTBMAN1 next_part_id must be >= 1",
            ));
        }
        if self.active_wal_segment_seq == 0 {
            return Err(ContractError::InvalidArgument(
                "HWTBMAN1 active_wal_segment_seq must be >= 1",
            ));
        }
        if self.closed_wal_segments.len() > MAX_V1_CLOSED_WAL_SEGMENTS {
            return Err(ContractError::InvalidArgument(
                "HWTBMAN1 closed_wal_segments count exceeds decoder limit",
            ));
        }
        if tablet_count > MAX_V1_TABLETS {
            return Err(ContractError::InvalidArgument(
                "HWTBMAN1 tablet_count exceeds decoder limit",
            ));
        }

        let mut raw = Vec::new();
        put_uvarint(&mut raw, self.manifest_node_lsn);
        put_uvarint(&mut raw, self.next_part_id);
        put_uvarint(&mut raw, self.active_wal_segment_seq);
        put_uvarint(&mut raw, self.saved_at_millis);

        put_uvarint(&mut raw, self.closed_wal_segments.len() as u64);
        for seg in &self.closed_wal_segments {
            if seg.span.per_tablet_max_seq.len() > MAX_V1_CLOSED_WAL_TABLETS {
                return Err(ContractError::InvalidArgument(
                    "HWTBMAN1 closed WAL per_tablet_max_seq count exceeds decoder limit",
                ));
            }
            put_uvarint(&mut raw, seg.span.segment_seq);
            put_uvarint(&mut raw, seg.max_node_lsn);
            put_uvarint(&mut raw, seg.span.per_tablet_max_seq.len() as u64);
            for (&tid, &seq) in &seg.span.per_tablet_max_seq {
                put_uvarint(&mut raw, tid.0);
                put_uvarint(&mut raw, seq.0);
            }
            check_manifest_v1_size(raw.len())?;
        }

        put_uvarint(&mut raw, tablet_count as u64);
        encode_tablets(&mut raw)?;
        check_manifest_v1_size(raw.len())?;

        let body = compress_framed_block(&raw, zstd_level)?;
        let body_len = u32::try_from(body.len())
            .map_err(|_| ContractError::InvalidArgument("HWTBMAN1 body exceeds u32"))?;
        let body_crc = crc32c::crc32c(&body);

        let mut header = [0u8; MANIFEST_HEADER_LEN];
        header[0..8].copy_from_slice(MANIFEST_MAGIC);
        header[8..12].copy_from_slice(&MANIFEST_FORMAT_VERSION.to_le_bytes());
        header[12..20].copy_from_slice(&self.manifest_seq.to_le_bytes());
        header[20..24].copy_from_slice(&body_len.to_le_bytes());
        header[24..28].copy_from_slice(&body_crc.to_le_bytes());
        let header_crc = crc32c::crc32c(&header[0..28]);
        header[28..32].copy_from_slice(&header_crc.to_le_bytes());

        let mut out = Vec::with_capacity(MANIFEST_HEADER_LEN + body.len());
        out.extend_from_slice(&header);
        out.extend_from_slice(&body);
        Ok(out)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        Self::decode_with_bounds(bytes, &mut |_| {})
    }

    fn decode_with_bounds(bytes: &[u8], visit: &mut dyn FnMut(&SeriesTimeIndex)) -> Result<Self> {
        if bytes.len() < MANIFEST_HEADER_LEN {
            return Err(ContractError::CorruptFormat(
                "HWTBMAN1 shorter than 32B header",
            ));
        }
        if &bytes[0..8] != MANIFEST_MAGIC {
            return Err(ContractError::CorruptFormat("HWTBMAN1 magic mismatch"));
        }
        let expected_hdr_crc = u32::from_le_bytes([bytes[28], bytes[29], bytes[30], bytes[31]]);
        if crc32c::crc32c(&bytes[0..28]) != expected_hdr_crc {
            return Err(ContractError::CorruptFormat(
                "HWTBMAN1 header CRC32C mismatch",
            ));
        }
        let version = u32::from_le_bytes([bytes[8], bytes[9], bytes[10], bytes[11]]);
        if version != MANIFEST_FORMAT_VERSION && version != MANIFEST_FORMAT_VERSION_V1 {
            return Err(ContractError::UnsupportedFormat {
                format: "HWTBMAN1 manifest format_version",
                found: version,
            });
        }
        let manifest_seq = u64::from_le_bytes([
            bytes[12], bytes[13], bytes[14], bytes[15], bytes[16], bytes[17], bytes[18], bytes[19],
        ]);
        let body_len = u32::from_le_bytes([bytes[20], bytes[21], bytes[22], bytes[23]]) as usize;
        let expected_body_crc = u32::from_le_bytes([bytes[24], bytes[25], bytes[26], bytes[27]]);

        if bytes.len() != MANIFEST_HEADER_LEN + body_len {
            return Err(ContractError::CorruptFormat("HWTBMAN1 body_len mismatch"));
        }
        let body = &bytes[MANIFEST_HEADER_LEN..];
        if crc32c::crc32c(body) != expected_body_crc {
            return Err(ContractError::CorruptFormat(
                "HWTBMAN1 body CRC32C mismatch",
            ));
        }

        let raw = decompress_framed_block(body)?;
        let mut r = Reader::new(&raw);
        let manifest_node_lsn = r
            .uvarint()
            .map_err(|_| ContractError::CorruptFormat("manifest_node_lsn"))?;
        let next_part_id = r
            .uvarint()
            .map_err(|_| ContractError::CorruptFormat("next_part_id"))?;
        if next_part_id == 0 {
            return Err(ContractError::CorruptFormat("next_part_id must be >= 1"));
        }
        let active_wal_segment_seq = r
            .uvarint()
            .map_err(|_| ContractError::CorruptFormat("active_wal_segment_seq"))?;
        if active_wal_segment_seq == 0 {
            return Err(ContractError::CorruptFormat(
                "active_wal_segment_seq must be >= 1",
            ));
        }
        let saved_at_millis = r
            .uvarint()
            .map_err(|_| ContractError::CorruptFormat("saved_at_millis"))?;

        let closed_count = usize::try_from(
            r.uvarint()
                .map_err(|_| ContractError::CorruptFormat("closed_wal_segments count"))?,
        )
        .map_err(|_| ContractError::CorruptFormat("closed_wal_segments count overflow"))?;
        if closed_count > MAX_V1_CLOSED_WAL_SEGMENTS {
            return Err(ContractError::CorruptFormat(
                "closed_wal_segments count out of bounds",
            ));
        }
        let mut closed_wal_segments = Vec::with_capacity(closed_count.min(256));
        for _ in 0..closed_count {
            let segment_seq = r
                .uvarint()
                .map_err(|_| ContractError::CorruptFormat("closed segment_seq"))?;
            let max_node_lsn = r
                .uvarint()
                .map_err(|_| ContractError::CorruptFormat("closed max_node_lsn"))?;
            let map_len = usize::try_from(
                r.uvarint()
                    .map_err(|_| ContractError::CorruptFormat("closed map_len"))?,
            )
            .map_err(|_| ContractError::CorruptFormat("closed map_len overflow"))?;
            if map_len > MAX_V1_CLOSED_WAL_TABLETS {
                return Err(ContractError::CorruptFormat("closed map_len out of bounds"));
            }
            let mut per_tablet_max_seq = BTreeMap::new();
            for _ in 0..map_len {
                let tid = TabletId(
                    r.uvarint()
                        .map_err(|_| ContractError::CorruptFormat("closed tid"))?,
                );
                let seq = TabletSeq(
                    r.uvarint()
                        .map_err(|_| ContractError::CorruptFormat("closed seq"))?,
                );
                per_tablet_max_seq.insert(tid, seq);
            }
            closed_wal_segments.push(ClosedWalSegmentMeta {
                span: WalSegmentSpan {
                    segment_seq,
                    per_tablet_max_seq,
                },
                max_node_lsn,
            });
        }

        let tablet_count = usize::try_from(
            r.uvarint()
                .map_err(|_| ContractError::CorruptFormat("tablet_count"))?,
        )
        .map_err(|_| ContractError::CorruptFormat("tablet_count overflow"))?;
        if tablet_count > MAX_V1_TABLETS {
            return Err(ContractError::CorruptFormat("tablet_count out of bounds"));
        }
        let mut tablets = Vec::with_capacity(tablet_count.min(256));
        for _ in 0..tablet_count {
            tablets.push(decode_tablet_entry(&mut r, version, visit)?);
        }
        if !r.is_empty() {
            return Err(ContractError::CorruptFormat("trailing bytes in HWTBMAN1"));
        }

        Ok(Self {
            manifest_seq,
            manifest_node_lsn,
            next_part_id,
            active_wal_segment_seq,
            saved_at_millis,
            closed_wal_segments,
            tablets,
        })
    }
}

// A live client receipt always has age < TTL, even for TTL = u64::MAX.
// Mark local replica evidence with both clocks saturated so that even an
// ordinary expired entry with a saturated age is never revived. Both
// manifest versions encode it as an ordinary varint and older readers
// discard the entry as expired. No local proof enters a portable export.
const LOCAL_REPLICA_AGE: u64 = u64::MAX;

fn is_local_replication(entry: &PersistedRetryLedgerEntry) -> bool {
    entry.age_ms == LOCAL_REPLICA_AGE && entry.recorded_at == MonoMillis(u64::MAX)
}

/// Captures a dual-clock [`PersistedRetryLedgerEntry`] list and the bounded
/// local replica suffix from `ledger` at `now`.
pub fn snapshot_retry_ledger(
    ledger: &RetryLedger,
    now: MonoMillis,
) -> Vec<PersistedRetryLedgerEntry> {
    let mut records =
        ledger.collect_for_checkpoint(now, |entry, age_ms| PersistedRetryLedgerEntry {
            key: entry.key,
            payload_sha256: entry.payload_sha256,
            receipt: entry.receipt,
            recorded_at: entry.recorded_at,
            age_ms,
        });
    records.extend(
        ledger
            .local_replications()
            .map(|entry| PersistedRetryLedgerEntry {
                key: entry.key,
                payload_sha256: entry.payload_sha256,
                receipt: entry.receipt,
                recorded_at: MonoMillis(u64::MAX),
                age_ms: LOCAL_REPLICA_AGE,
            }),
    );
    records
}

/// Restores [`PersistedRetryLedgerEntry`]s into `ledger` cleanly whether the monotonic clock
/// continued forward or reset to `0` after a machine reboot.
pub fn restore_retry_ledger(
    ledger: &mut RetryLedger,
    entries: &[PersistedRetryLedgerEntry],
    saved_at_millis: u64,
    reopen_now: MonoMillis,
) -> Result<()> {
    // A just-booted destination may have imported an entry older than its local uptime.
    // Its saturated recorded_at cannot reconstruct that age, even on a same-clock reopen.
    let elapsed = reopen_now.0.saturating_sub(saved_at_millis);
    let first_local = entries
        .iter()
        .position(is_local_replication)
        .unwrap_or(entries.len());
    let (clients, local) = entries.split_at(first_local);
    if local.len() > hourwing_tablet_contract::retry_ledger::REPLICA_REPLAY_WINDOW
        || !local.iter().all(is_local_replication)
    {
        return Err(ContractError::CorruptFormat(
            "invalid local replication receipt suffix",
        ));
    }
    for entry in local {
        ledger.remember_replication(hourwing_tablet_contract::retry_ledger::RetryLedgerEntry {
            key: entry.key,
            payload_sha256: entry.payload_sha256,
            receipt: entry.receipt,
            recorded_at: entry.recorded_at,
        })?;
    }
    let portable: Vec<_> = clients
        .iter()
        .map(|e| ExportedRetryLedgerEntry {
            key: e.key,
            payload_sha256: e.payload_sha256,
            receipt: e.receipt,
            age_ms: e.age_ms.saturating_add(elapsed),
        })
        .collect();
    ledger.install_portable_entries(&portable, reopen_now)
}

fn encode_role(role: TabletRole) -> u8 {
    match role {
        TabletRole::Primary => 1,
        TabletRole::Secondary => 2,
        TabletRole::Learner => 3,
        TabletRole::RetainedSource => 4,
        TabletRole::FencedIsolate => 5,
    }
}

fn decode_role(raw: u8) -> Result<TabletRole> {
    match raw {
        1 => Ok(TabletRole::Primary),
        2 => Ok(TabletRole::Secondary),
        3 => Ok(TabletRole::Learner),
        4 => Ok(TabletRole::RetainedSource),
        5 => Ok(TabletRole::FencedIsolate),
        _ => Err(ContractError::CorruptFormat("unknown TabletRole tag")),
    }
}

pub(crate) fn validate_fence_state_bounds(f: &TabletFenceState) -> Result<()> {
    if !f.tablet_id.is_valid() {
        return Err(ContractError::InvalidArgument(
            "manifest fence tablet_id must be >= 1",
        ));
    }
    if !f.fenced_epoch.is_nonzero() || !f.installed_epoch.is_nonzero() {
        return Err(ContractError::InvalidArgument(
            "manifest fence epoch must be >= 1",
        ));
    }
    if f.committed_seq > f.durable_seq || f.checkpoint_cut_seq > f.durable_seq {
        return Err(ContractError::InvalidArgument(
            "manifest fence committed_seq or checkpoint_cut_seq exceeds durable_seq",
        ));
    }
    if f.max_local_by_slot.len() > MAX_FENCE_SLOTS {
        return Err(ContractError::InvalidArgument(
            "manifest fence max_local_by_slot exceeds decoder limit",
        ));
    }
    for &slot in f.max_local_by_slot.keys() {
        if !f.slot_range.contains(slot) {
            return Err(ContractError::SlotOutOfRange {
                slot,
                expected: f.slot_range,
            });
        }
    }
    if f.lineage.spans().len() > MAX_LINEAGE_SPANS {
        return Err(ContractError::InvalidArgument(
            "manifest fence lineage span_count exceeds decoder limit",
        ));
    }
    Ok(())
}

pub(crate) fn encoded_fence_state_len(f: &TabletFenceState) -> usize {
    let mut len = uvarint_len(f.tablet_id.0)
        + 4
        + uvarint_len(f.fenced_epoch.0)
        + uvarint_len(f.installed_epoch.0)
        + 1
        + uvarint_len(f.durable_seq.0)
        + uvarint_len(f.committed_seq.0)
        + uvarint_len(f.checkpoint_cut_seq.0);
    len += match f.donor_clamp {
        None => 1,
        Some(wm) => 1 + uvarint_len(wm.epoch.0) + uvarint_len(wm.committed_seq.0),
    };
    len += uvarint_len(f.max_local_by_slot.len() as u64);
    for &max_local in f.max_local_by_slot.values() {
        len += 2 + uvarint_len(max_local);
    }
    len += uvarint_len(f.lineage.base_seq().0);
    len += uvarint_len(f.lineage.spans().len() as u64);
    for sp in f.lineage.spans() {
        len += uvarint_len(sp.epoch.0) + uvarint_len(sp.start_seq.0) + uvarint_len(sp.end_seq.0);
    }
    len += match f.lineage.prefix_digest {
        None => 1,
        Some(_) => 33,
    };
    len
}

pub(crate) fn encode_fence_state(out: &mut Vec<u8>, f: &TabletFenceState) {
    put_uvarint(out, f.tablet_id.0);
    out.extend_from_slice(&f.slot_range.start.to_le_bytes());
    out.extend_from_slice(&f.slot_range.end_inclusive.to_le_bytes());
    put_uvarint(out, f.fenced_epoch.0);
    put_uvarint(out, f.installed_epoch.0);
    out.push(encode_role(f.role));
    put_uvarint(out, f.durable_seq.0);
    put_uvarint(out, f.committed_seq.0);
    put_uvarint(out, f.checkpoint_cut_seq.0);

    match f.donor_clamp {
        None => out.push(0u8),
        Some(wm) => {
            out.push(1u8);
            put_uvarint(out, wm.epoch.0);
            put_uvarint(out, wm.committed_seq.0);
        }
    }

    put_uvarint(out, f.max_local_by_slot.len() as u64);
    for (&slot, &max_local) in &f.max_local_by_slot {
        out.extend_from_slice(&slot.0.to_le_bytes());
        put_uvarint(out, max_local);
    }

    put_uvarint(out, f.lineage.base_seq().0);
    put_uvarint(out, f.lineage.spans().len() as u64);
    for sp in f.lineage.spans() {
        put_uvarint(out, sp.epoch.0);
        put_uvarint(out, sp.start_seq.0);
        put_uvarint(out, sp.end_seq.0);
    }
    match f.lineage.prefix_digest {
        None => out.push(0u8),
        Some(d) => {
            out.push(1u8);
            out.extend_from_slice(&d);
        }
    }
}

pub(crate) fn decode_fence_state(r: &mut Reader<'_>) -> Result<TabletFenceState> {
    let tablet_id = TabletId(
        r.uvarint()
            .map_err(|_| ContractError::CorruptFormat("fence tablet_id"))?,
    );
    if !tablet_id.is_valid() {
        return Err(ContractError::CorruptFormat("fence tablet_id is 0"));
    }
    let sr_bytes = r
        .bytes(4)
        .map_err(|_| ContractError::CorruptFormat("fence slot_range"))?;
    let slot_range = SlotRange::new(
        u16::from_le_bytes([sr_bytes[0], sr_bytes[1]]),
        u16::from_le_bytes([sr_bytes[2], sr_bytes[3]]),
    )?;
    let fenced_epoch = Epoch(
        r.uvarint()
            .map_err(|_| ContractError::CorruptFormat("fenced_epoch"))?,
    );
    let installed_epoch = Epoch(
        r.uvarint()
            .map_err(|_| ContractError::CorruptFormat("installed_epoch"))?,
    );
    if !fenced_epoch.is_nonzero() || !installed_epoch.is_nonzero() {
        return Err(ContractError::CorruptFormat("fence epoch is 0"));
    }
    let tag = r
        .u8()
        .map_err(|_| ContractError::CorruptFormat("fence role"))?;
    let role = decode_role(tag & 0x7f)?;
    // Manifests written by earlier builds may carry a whole-tablet rebuild receipt.
    if tag & 0x80 != 0 {
        r.uvarint()
            .map_err(|_| ContractError::CorruptFormat("rebuild cut"))?;
        r.bytes(32)
            .map_err(|_| ContractError::CorruptFormat("rebuild digest"))?;
    }
    let durable_seq = TabletSeq(
        r.uvarint()
            .map_err(|_| ContractError::CorruptFormat("durable_seq"))?,
    );
    let committed_seq = TabletSeq(
        r.uvarint()
            .map_err(|_| ContractError::CorruptFormat("committed_seq"))?,
    );
    let checkpoint_cut_seq = TabletSeq(
        r.uvarint()
            .map_err(|_| ContractError::CorruptFormat("checkpoint_cut_seq"))?,
    );
    if committed_seq > durable_seq || checkpoint_cut_seq > durable_seq {
        return Err(ContractError::CorruptFormat(
            "committed_seq or checkpoint_cut_seq exceeds durable_seq",
        ));
    }

    let donor_clamp = match r
        .u8()
        .map_err(|_| ContractError::CorruptFormat("donor_clamp tag"))?
    {
        0 => None,
        1 => {
            let ep = Epoch(
                r.uvarint()
                    .map_err(|_| ContractError::CorruptFormat("donor_clamp epoch"))?,
            );
            let sq = TabletSeq(
                r.uvarint()
                    .map_err(|_| ContractError::CorruptFormat("donor_clamp seq"))?,
            );
            Some(ReadWatermark::new(ep, sq))
        }
        _ => return Err(ContractError::CorruptFormat("invalid donor_clamp tag")),
    };

    let slot_count = usize::try_from(
        r.uvarint()
            .map_err(|_| ContractError::CorruptFormat("max_local_by_slot count"))?,
    )
    .map_err(|_| ContractError::CorruptFormat("max_local_by_slot count overflow"))?;
    if slot_count > MAX_FENCE_SLOTS {
        return Err(ContractError::CorruptFormat(
            "max_local_by_slot count > 4096",
        ));
    }
    let mut max_local_by_slot = BTreeMap::new();
    for _ in 0..slot_count {
        let sb = r
            .bytes(2)
            .map_err(|_| ContractError::CorruptFormat("slot_id bytes"))?;
        let slot = SlotId::new(u16::from_le_bytes([sb[0], sb[1]]))?;
        if !slot_range.contains(slot) {
            return Err(ContractError::SlotOutOfRange {
                slot,
                expected: slot_range,
            });
        }
        let max_local = r
            .uvarint()
            .map_err(|_| ContractError::CorruptFormat("max_local_id"))?;
        max_local_by_slot.insert(slot, max_local);
    }

    let base_seq = TabletSeq(
        r.uvarint()
            .map_err(|_| ContractError::CorruptFormat("lineage base_seq"))?,
    );
    let span_count = usize::try_from(
        r.uvarint()
            .map_err(|_| ContractError::CorruptFormat("lineage span_count"))?,
    )
    .map_err(|_| ContractError::CorruptFormat("lineage span_count overflow"))?;
    if span_count > MAX_LINEAGE_SPANS {
        return Err(ContractError::CorruptFormat(
            "lineage span_count out of bounds",
        ));
    }
    let mut spans = Vec::with_capacity(span_count.min(256));
    for _ in 0..span_count {
        let ep = Epoch(
            r.uvarint()
                .map_err(|_| ContractError::CorruptFormat("span epoch"))?,
        );
        let st = TabletSeq(
            r.uvarint()
                .map_err(|_| ContractError::CorruptFormat("span start_seq"))?,
        );
        let en = TabletSeq(
            r.uvarint()
                .map_err(|_| ContractError::CorruptFormat("span end_seq"))?,
        );
        spans.push(EpochSeqSpan::new(ep, st, en)?);
    }
    let mut lineage = LineageHistory::from_spans(base_seq, spans)?;
    lineage.prefix_digest = match r
        .u8()
        .map_err(|_| ContractError::CorruptFormat("prefix_digest tag"))?
    {
        0 => None,
        1 => {
            let db = r
                .bytes(32)
                .map_err(|_| ContractError::CorruptFormat("prefix_digest bytes"))?;
            let mut d = [0u8; 32];
            d.copy_from_slice(db);
            Some(d)
        }
        _ => return Err(ContractError::CorruptFormat("invalid prefix_digest tag")),
    };

    Ok(TabletFenceState {
        tablet_id,
        slot_range,
        fenced_epoch,
        installed_epoch,
        role,
        durable_seq,
        committed_seq,
        checkpoint_cut_seq,
        donor_clamp,
        max_local_by_slot,
        lineage,
    })
}

fn encode_seq_ranges(out: &mut Vec<u8>, ranges: &[SeqRange]) {
    put_uvarint(out, ranges.len() as u64);
    for r in ranges {
        put_uvarint(out, r.start.0);
        put_uvarint(out, r.end_inclusive.0);
    }
}

fn decode_seq_ranges(r: &mut Reader<'_>) -> Result<Vec<SeqRange>> {
    let n = usize::try_from(
        r.uvarint()
            .map_err(|_| ContractError::CorruptFormat("SeqRange count"))?,
    )
    .map_err(|_| ContractError::CorruptFormat("SeqRange count overflow"))?;
    if n > MAX_SEQ_RANGES {
        return Err(ContractError::CorruptFormat("SeqRange count out of bounds"));
    }
    let mut out = Vec::with_capacity(n.min(256));
    for _ in 0..n {
        let s = TabletSeq(
            r.uvarint()
                .map_err(|_| ContractError::CorruptFormat("SeqRange start"))?,
        );
        let e = TabletSeq(
            r.uvarint()
                .map_err(|_| ContractError::CorruptFormat("SeqRange end"))?,
        );
        out.push(SeqRange::new(s, e)?);
    }
    Ok(out)
}

fn encode_time_ranges(out: &mut Vec<u8>, ranges: &[TimeRange]) {
    put_uvarint(out, ranges.len() as u64);
    for r in ranges {
        put_varint(out, r.min_ts);
        put_varint(out, r.max_ts);
    }
}

fn time_range_count(r: &mut Reader<'_>) -> Result<usize> {
    let n = usize::try_from(
        r.uvarint()
            .map_err(|_| ContractError::CorruptFormat("TimeRange count"))?,
    )
    .map_err(|_| ContractError::CorruptFormat("TimeRange count overflow"))?;
    if n > r.remaining() / 2 {
        return Err(ContractError::CorruptFormat("truncated TimeRange list"));
    }
    Ok(n)
}

fn decode_time_range(r: &mut Reader<'_>) -> Result<TimeRange> {
    let lo = r
        .varint()
        .map_err(|_| ContractError::CorruptFormat("TimeRange min_ts"))?;
    let hi = r
        .varint()
        .map_err(|_| ContractError::CorruptFormat("TimeRange max_ts"))?;
    TimeRange::inclusive(lo, hi)
}

fn decode_pending_times(r: &mut Reader<'_>) -> Result<Vec<TimeRange>> {
    let n = time_range_count(r)?;
    if n > MAX_PENDING_TIME_RANGES {
        return Err(ContractError::CorruptFormat(
            "TimeRange count out of bounds",
        ));
    }
    let mut out = Vec::with_capacity(n.min(256));
    for _ in 0..n {
        out.push(decode_time_range(r)?);
    }
    Ok(out)
}

// Older snapshots could accumulate a disjoint hint for every scrape. Consume
// them in bounded space, including snapshots larger than the old reader limit.
fn decode_covered_times(r: &mut Reader<'_>, count: usize) -> Result<Vec<TimeRange>> {
    let limit = CoverageManifest::MAX_COVERED_TIME_RANGES;
    let mut hints = Vec::<TimeRange>::with_capacity(count.min(limit));
    for _ in 0..count {
        let next = decode_time_range(r)?;
        if let Some(previous) = hints.last_mut() {
            if next.min_ts <= previous.max_ts.saturating_add(1) {
                return Err(ContractError::CorruptFormat("noncanonical covered times"));
            }
            if count > limit {
                previous.max_ts = next.max_ts;
                continue;
            }
        }
        hints.push(next);
    }
    Ok(hints)
}

fn encoded_seq_ranges_len(ranges: &[SeqRange]) -> usize {
    let mut len = uvarint_len(ranges.len() as u64);
    for r in ranges {
        len += uvarint_len(r.start.0) + uvarint_len(r.end_inclusive.0);
    }
    len
}

fn encoded_time_ranges_len(ranges: &[TimeRange]) -> usize {
    let mut len = uvarint_len(ranges.len() as u64);
    for r in ranges {
        len += varint_len(r.min_ts) + varint_len(r.max_ts);
    }
    len
}

pub(crate) fn validate_coverage_manifest_bounds(cm: &CoverageManifest) -> Result<()> {
    if cm.covered_seqs().len() > MAX_SEQ_RANGES {
        return Err(ContractError::InvalidArgument(
            "manifest coverage covered_seqs count exceeds decoder limit",
        ));
    }
    if cm.pending_seq_ranges().len() > MAX_SEQ_RANGES {
        return Err(ContractError::InvalidArgument(
            "manifest coverage pending_seq_ranges count exceeds decoder limit",
        ));
    }
    if cm.pending_time_ranges().len() > MAX_PENDING_TIME_RANGES {
        return Err(ContractError::InvalidArgument(
            "manifest coverage pending_time_ranges count exceeds decoder limit",
        ));
    }
    Ok(())
}

pub(crate) fn encoded_coverage_manifest_len(cm: &CoverageManifest) -> usize {
    let mut len = uvarint_len(u64::from(cm.scope_group.0))
        + uvarint_len(cm.tablet_id.0)
        + 4
        + uvarint_len(cm.epoch.0)
        + uvarint_len(cm.committed_seq.0)
        + encoded_seq_ranges_len(cm.covered_seqs())
        + encoded_time_ranges_len(cm.covered_time_ranges())
        + encoded_seq_ranges_len(cm.pending_seq_ranges())
        + encoded_time_ranges_len(cm.pending_time_ranges())
        + 1;
    if let Some(cursor) = cm.backfill_cursor() {
        let (scope, series, timestamp, epoch, seq) = cursor.after;
        len += varint_len(cursor.window.min_ts)
            + varint_len(cursor.window.max_ts)
            + uvarint_len(u64::from(scope.0))
            + uvarint_len(series.0)
            + varint_len(timestamp)
            + uvarint_len(epoch)
            + uvarint_len(seq);
    }
    len += match cm.backfill_source() {
        BackfillSourceState::NoneNeeded => 1,
        BackfillSourceState::PeerHealthy { source_node }
        | BackfillSourceState::PeerTemporarilyOffline { source_node } => {
            1 + uvarint_len(source_node.0)
        }
        BackfillSourceState::PermanentDataLossConfirmed {
            source_node,
            lost_epoch,
        } => 1 + uvarint_len(source_node.0) + uvarint_len(lost_epoch.0),
    };
    len
}

pub fn encode_coverage_manifest(out: &mut Vec<u8>, cm: &CoverageManifest) {
    put_uvarint(out, u64::from(cm.scope_group.0));
    put_uvarint(out, cm.tablet_id.0);
    out.extend_from_slice(&cm.slot_range.start.to_le_bytes());
    out.extend_from_slice(&cm.slot_range.end_inclusive.to_le_bytes());
    put_uvarint(out, cm.epoch.0);
    put_uvarint(out, cm.committed_seq.0);

    encode_seq_ranges(out, cm.covered_seqs());
    encode_time_ranges(out, cm.covered_time_ranges());
    encode_seq_ranges(out, cm.pending_seq_ranges());
    encode_time_ranges(out, cm.pending_time_ranges());

    let unknown_time_bounds_pending =
        if cm.is_fully_caught_up() || !cm.pending_time_ranges().is_empty() {
            false
        } else {
            matches!(
                cm.evaluate_query(
                    cm.committed_seq,
                    TimeRange {
                        min_ts: i64::MIN,
                        max_ts: i64::MIN,
                    }
                ),
                CoverageCheck::Gap(_)
            )
        };
    out.push(
        u8::from(unknown_time_bounds_pending) | (u8::from(cm.backfill_cursor().is_some()) << 2),
    );
    if let Some(cursor) = cm.backfill_cursor() {
        let (scope, series, timestamp, epoch, seq) = cursor.after;
        put_varint(out, cursor.window.min_ts);
        put_varint(out, cursor.window.max_ts);
        put_uvarint(out, u64::from(scope.0));
        put_uvarint(out, series.0);
        put_varint(out, timestamp);
        put_uvarint(out, epoch);
        put_uvarint(out, seq);
    }

    match cm.backfill_source() {
        BackfillSourceState::NoneNeeded => out.push(0u8),
        BackfillSourceState::PeerHealthy { source_node } => {
            out.push(1u8);
            put_uvarint(out, source_node.0);
        }
        BackfillSourceState::PeerTemporarilyOffline { source_node } => {
            out.push(2u8);
            put_uvarint(out, source_node.0);
        }
        BackfillSourceState::PermanentDataLossConfirmed {
            source_node,
            lost_epoch,
        } => {
            out.push(3u8);
            put_uvarint(out, source_node.0);
            put_uvarint(out, lost_epoch.0);
        }
    }
}

pub fn decode_coverage_manifest(r: &mut Reader<'_>) -> Result<CoverageManifest> {
    let sg_raw = u32::try_from(
        r.uvarint()
            .map_err(|_| ContractError::CorruptFormat("coverage scope_group"))?,
    )
    .map_err(|_| ContractError::CorruptFormat("coverage scope_group overflow"))?;
    let scope_group = ScopeGroupId(sg_raw);
    let tablet_id = TabletId(
        r.uvarint()
            .map_err(|_| ContractError::CorruptFormat("coverage tablet_id"))?,
    );
    let sr_bytes = r
        .bytes(4)
        .map_err(|_| ContractError::CorruptFormat("coverage slot_range"))?;
    let slot_range = SlotRange::new(
        u16::from_le_bytes([sr_bytes[0], sr_bytes[1]]),
        u16::from_le_bytes([sr_bytes[2], sr_bytes[3]]),
    )?;
    let epoch = Epoch(
        r.uvarint()
            .map_err(|_| ContractError::CorruptFormat("coverage epoch"))?,
    );
    let committed_seq = TabletSeq(
        r.uvarint()
            .map_err(|_| ContractError::CorruptFormat("coverage committed_seq"))?,
    );

    let covered_seqs = decode_seq_ranges(r)?;
    let hint_count = time_range_count(r)?;
    let mut original_hints = *r;
    let covered_time_ranges = decode_covered_times(r, hint_count)?;
    let pending_seq_ranges = decode_seq_ranges(r)?;
    let pending_time_ranges = decode_pending_times(r)?;
    let flags = r
        .u8()
        .map_err(|_| ContractError::CorruptFormat("coverage flags"))?;
    if flags > 5 {
        return Err(ContractError::CorruptFormat("invalid coverage flags"));
    }
    let unknown_time_bounds_pending = flags & 1 != 0;
    let cursor = if flags & 6 != 0 {
        let invalid = |_| ContractError::CorruptFormat("backfill cursor");
        let window =
            TimeRange::inclusive(r.varint().map_err(invalid)?, r.varint().map_err(invalid)?)?;
        let scope = ScopeId(
            u32::try_from(r.uvarint().map_err(invalid)?)
                .map_err(|_| ContractError::CorruptFormat("backfill scope"))?,
        );
        let series = SeriesId::try_from_raw(r.uvarint().map_err(invalid)?)?;
        let timestamp = r.varint().map_err(invalid)?;
        if pending_seq_ranges.is_empty() {
            return Err(ContractError::CorruptFormat(
                "backfill cursor without pending history",
            ));
        }
        if flags & 4 != 0 {
            let epoch = r.uvarint().map_err(invalid)?;
            let seq = r.uvarint().map_err(invalid)?;
            Some(BackfillCursor {
                window,
                after: (scope, series, timestamp, epoch, seq),
            })
        } else {
            // Old cursors only identify a timestamp. Re-read the unfinished
            // window from its start so no older version can be skipped.
            None
        }
    } else {
        None
    };

    let backfill_source = match r
        .u8()
        .map_err(|_| ContractError::CorruptFormat("backfill_source tag"))?
    {
        0 => BackfillSourceState::NoneNeeded,
        1 => BackfillSourceState::PeerHealthy {
            source_node: NodeId(
                r.uvarint()
                    .map_err(|_| ContractError::CorruptFormat("source_node"))?,
            ),
        },
        2 => BackfillSourceState::PeerTemporarilyOffline {
            source_node: NodeId(
                r.uvarint()
                    .map_err(|_| ContractError::CorruptFormat("source_node"))?,
            ),
        },
        3 => BackfillSourceState::PermanentDataLossConfirmed {
            source_node: NodeId(
                r.uvarint()
                    .map_err(|_| ContractError::CorruptFormat("source_node"))?,
            ),
            lost_epoch: Epoch(
                r.uvarint()
                    .map_err(|_| ContractError::CorruptFormat("lost_epoch"))?,
            ),
        },
        _ => return Err(ContractError::CorruptFormat("invalid backfill_source tag")),
    };

    // Reconstruct the exact CoverageManifest via public constructors and interval mutators.
    if pending_seq_ranges.is_empty()
        && pending_time_ranges.is_empty()
        && !unknown_time_bounds_pending
    {
        let mut cm = CoverageManifest::new_full(scope_group, tablet_id, slot_range, epoch);
        for &tr in &covered_time_ranges {
            cm.install_backfill_slice(None, tr)?;
        }
        for &sr in &covered_seqs {
            cm.record_committed_write(sr, None)?;
        }
        cm.committed_seq = committed_seq;
        return Ok(cm);
    }

    // The final equality check already requires canonical covered sequences.
    // Reject out-of-order cuts before replay so even corrupt input cannot
    // repeatedly split the front of a growing pending set.
    if covered_seqs
        .windows(2)
        .any(|pair| pair[1].start.0 <= pair[0].end_inclusive.0.saturating_add(1))
    {
        return Err(ContractError::CorruptFormat(
            "noncanonical covered sequences",
        ));
    }
    let max_pending_seq =
        pending_seq_ranges
            .last()
            .map(|s| s.end_inclusive)
            .ok_or(ContractError::CorruptFormat(
                "non-caught-up CoverageManifest missing pending_seq_ranges",
            ))?;
    let init_source = match backfill_source {
        BackfillSourceState::PeerHealthy { source_node }
        | BackfillSourceState::PeerTemporarilyOffline { source_node }
        | BackfillSourceState::PermanentDataLossConfirmed { source_node, .. }
            if source_node.is_valid() =>
        {
            source_node
        }
        _ => NodeId(1),
    };

    let init_hist_tr = if unknown_time_bounds_pending {
        None
    } else if let (Some(first_p), Some(last_p)) =
        (pending_time_ranges.first(), pending_time_ranges.last())
    {
        Some(TimeRange::inclusive(first_p.min_ts, last_p.max_ts)?)
    } else if let Some(&first_cov_tr) = covered_time_ranges.first() {
        Some(first_cov_tr)
    } else {
        Some(TimeRange::inclusive(0, 0)?)
    };

    let mut cm = CoverageManifest::new_enrolling_with_backfill(
        scope_group,
        tablet_id,
        slot_range,
        epoch,
        max_pending_seq,
        init_hist_tr,
        init_source,
    )?;

    // A higher rejoin cut can make an already copied window pending again.
    // Restore its bounds without marking any window complete.
    for &tr in &covered_time_ranges {
        cm.record_committed_time_range(tr);
    }
    if !unknown_time_bounds_pending {
        if pending_time_ranges.is_empty() {
            let sr0 = covered_seqs
                .first()
                .copied()
                .ok_or(ContractError::CorruptFormat(
                    "empty pending_time_ranges without covered_seqs",
                ))?;
            let tr0 = covered_time_ranges.first().copied().unwrap_or(TimeRange {
                min_ts: 0,
                max_ts: 0,
            });
            cm.install_backfill_slice(Some(sr0), tr0)?;
        } else {
            // Validate each completed interior window against the original
            // intervals, even when we reduced a legacy list to its bounds.
            let mut hints = (0..hint_count).map(|_| decode_time_range(&mut original_hints));
            let mut current = None::<TimeRange>;
            for pair in pending_time_ranges.windows(2) {
                let hole_lo = pair[0]
                    .max_ts
                    .checked_add(1)
                    .ok_or(ContractError::CorruptFormat("pending time hole overflow"))?;
                let hole_hi = pair[1]
                    .min_ts
                    .checked_sub(1)
                    .ok_or(ContractError::CorruptFormat("pending time hole underflow"))?;
                if hole_lo > hole_hi {
                    return Err(ContractError::CorruptFormat("noncanonical pending times"));
                }
                let hole = TimeRange::inclusive(hole_lo, hole_hi)?;
                while current.is_none_or(|hint| hint.max_ts < hole.min_ts) {
                    current = Some(hints.next().ok_or(ContractError::CorruptFormat(
                        "completed window missing from covered times",
                    ))??);
                }
                if !current.is_some_and(|hint| hint.contains_range(hole)) {
                    return Err(ContractError::CorruptFormat("incomplete covered window"));
                }
                // Each verified hole splits the final pending interval. Do not
                // materialize a milestone for every intermediate prefix.
                cm.install_backfill_window(hole)?;
            }
        }
    }

    for &sr in &covered_seqs {
        cm.record_committed_write(sr, None)?;
    }

    cm.committed_seq = committed_seq;
    cm.set_backfill_source_state(backfill_source);
    if let Some(cursor) = cursor {
        cm.record_backfill_page(cursor)?;
    }

    if cm.covered_seqs() != covered_seqs.as_slice()
        || cm.covered_time_ranges() != covered_time_ranges.as_slice()
        || cm.pending_seq_ranges() != pending_seq_ranges.as_slice()
        || cm.pending_time_ranges() != pending_time_ranges.as_slice()
    {
        return Err(ContractError::CorruptFormat(
            "reconstructed CoverageManifest intervals mismatch encoded state",
        ));
    }

    Ok(cm)
}

fn encode_v1_index(
    out: &mut Vec<u8>,
    base_ts: i64,
    bitmap: &SeriesIdBitmap,
    bounds: &SeriesTimeIndex,
) -> Result<()> {
    if !bitmap.shares_index(bounds) {
        bitmap.verify_index(bounds)?;
        encode_series_bitmap(out, bitmap)?;
        return encode_series_time_bounds_iter(out, base_ts, bounds.iter());
    }
    // Fault in the shared rows once. Rotate just this pair into V1 wire order
    // (bitmap, bounds) without allocating another bounds buffer.
    let start = out.len();
    let mut tree = roaring::RoaringTreemap::new();
    let rows = bounds.iter().inspect(|row| {
        tree.insert(row.series_id.0);
    });
    encode_series_time_bounds_iter(out, base_ts, rows)?;
    let bounds_len = out.len() - start;
    encode_series_bitmap(out, &tree.into())?;
    out[start..].rotate_left(bounds_len);
    Ok(())
}

fn encode_l0_part_meta(out: &mut Vec<u8>, m: &L0PartMeta) -> Result<()> {
    m.validate()?;
    if m.sections.len() > MAX_V1_L0_SECTIONS {
        return Err(ContractError::InvalidArgument(
            "HWTBMAN1 L0 section count exceeds decoder limit",
        ));
    }
    put_uvarint(out, m.part_id);
    put_uvarint(out, m.tablet_id.0);
    put_uvarint(out, m.sections.len() as u64);
    for sec in &m.sections {
        put_uvarint(out, u64::from(sec.scope_id.0));
        put_uvarint(out, sec.page_offset);
        put_uvarint(out, sec.page_len);
        put_uvarint(out, sec.index_offset);
        put_uvarint(out, sec.index_len);
        put_uvarint(out, sec.exemplar_offset);
        put_uvarint(out, sec.exemplar_len);
        put_uvarint(out, sec.exemplar_count);
        put_varint(out, sec.section_time_range.min_ts);
        put_varint(out, sec.section_time_range.max_ts);
        put_uvarint(out, sec.sample_count);
        encode_origin_seq(out, sec.min_origin);
        encode_origin_seq(out, sec.max_origin);
        encode_v1_index(
            out,
            sec.section_time_range.min_ts,
            &sec.series_bitmap,
            &sec.series_time_bounds,
        )?;
    }
    Ok(())
}

fn decode_l0_part_meta(r: &mut Reader<'_>, version: u32) -> Result<L0PartMeta> {
    let part_id = r
        .uvarint()
        .map_err(|_| ContractError::CorruptFormat("manifest L0 part_id"))?;
    let tablet_id = TabletId(
        r.uvarint()
            .map_err(|_| ContractError::CorruptFormat("manifest L0 tablet_id"))?,
    );
    let sec_count = usize::try_from(
        r.uvarint()
            .map_err(|_| ContractError::CorruptFormat("manifest L0 sec_count"))?,
    )
    .map_err(|_| ContractError::CorruptFormat("manifest L0 sec_count overflow"))?;
    if sec_count == 0 || sec_count > MAX_V1_L0_SECTIONS {
        return Err(ContractError::CorruptFormat(
            "manifest L0 sec_count out of bounds",
        ));
    }
    let mut sections = Vec::with_capacity(sec_count.min(256));
    for _ in 0..sec_count {
        let scope_id = ScopeId(
            u32::try_from(
                r.uvarint()
                    .map_err(|_| ContractError::CorruptFormat("manifest L0 scope_id"))?,
            )
            .map_err(|_| ContractError::CorruptFormat("manifest L0 scope_id overflow"))?,
        );
        let page_offset = r
            .uvarint()
            .map_err(|_| ContractError::CorruptFormat("manifest L0 page_offset"))?;
        let page_len = r
            .uvarint()
            .map_err(|_| ContractError::CorruptFormat("manifest L0 page_len"))?;
        let index_offset = r
            .uvarint()
            .map_err(|_| ContractError::CorruptFormat("manifest L0 index_offset"))?;
        let index_len = r
            .uvarint()
            .map_err(|_| ContractError::CorruptFormat("manifest L0 index_len"))?;
        let (exemplar_offset, exemplar_len, exemplar_count) = if version >= MANIFEST_FORMAT_VERSION
        {
            let eo = r
                .uvarint()
                .map_err(|_| ContractError::CorruptFormat("manifest L0 exemplar_offset"))?;
            let el = r
                .uvarint()
                .map_err(|_| ContractError::CorruptFormat("manifest L0 exemplar_len"))?;
            let ec = r
                .uvarint()
                .map_err(|_| ContractError::CorruptFormat("manifest L0 exemplar_count"))?;
            (eo, el, ec)
        } else {
            let end = index_offset
                .checked_add(index_len)
                .ok_or(ContractError::CorruptFormat(
                    "manifest L0 index_end overflow",
                ))?;
            (end, 0, 0)
        };
        let min_ts = r
            .varint()
            .map_err(|_| ContractError::CorruptFormat("manifest L0 min_ts"))?;
        let max_ts = r
            .varint()
            .map_err(|_| ContractError::CorruptFormat("manifest L0 max_ts"))?;
        let section_time_range = TimeRange::inclusive(min_ts, max_ts)?;
        let sample_count = r
            .uvarint()
            .map_err(|_| ContractError::CorruptFormat("manifest L0 sample_count"))?;
        let min_origin = decode_origin_seq(r)?;
        let max_origin = decode_origin_seq(r)?;
        let mut series_bitmap = decode_series_bitmap(r)?;
        let series_time_bounds = decode_series_time_bounds(r, min_ts)?.into();
        series_bitmap.share_index(&series_time_bounds)?;
        sections.push(L0ScopeSection {
            scope_id,
            page_offset,
            page_len,
            index_offset,
            index_len,
            exemplar_offset,
            exemplar_len,
            exemplar_count,
            series_bitmap,
            series_time_bounds,
            section_time_range,
            sample_count,
            min_origin,
            max_origin,
        });
    }
    let meta = L0PartMeta {
        part_id,
        tablet_id,
        magic: *L0_PART_MAGIC,
        sections,
    };
    meta.validate()?;
    Ok(meta)
}

fn encode_l1_part_meta(out: &mut Vec<u8>, m: &SingleScopePartMeta) -> Result<()> {
    m.validate()?;
    put_uvarint(out, m.part_id);
    out.push(m.level);
    put_uvarint(out, m.tablet_id.0);
    put_uvarint(out, u64::from(m.scope_id.0));
    out.extend_from_slice(&m.hash_shard.0.to_le_bytes());
    out.push(m.hash_shard.1);
    put_varint(out, m.time_window.min_ts);
    put_varint(out, m.time_window.max_ts);
    put_uvarint(out, m.sample_count);
    put_uvarint(out, m.exemplar_count);
    encode_origin_seq(out, m.min_origin);
    encode_origin_seq(out, m.max_origin);
    encode_v1_index(
        out,
        m.time_window.min_ts,
        &m.series_bitmap,
        &m.series_time_bounds,
    )?;
    Ok(())
}

fn decode_l1_part_meta(r: &mut Reader<'_>, version: u32) -> Result<SingleScopePartMeta> {
    let part_id = r
        .uvarint()
        .map_err(|_| ContractError::CorruptFormat("manifest L1 part_id"))?;
    let level = r
        .u8()
        .map_err(|_| ContractError::CorruptFormat("manifest L1 level"))?;
    let tablet_id = TabletId(
        r.uvarint()
            .map_err(|_| ContractError::CorruptFormat("manifest L1 tablet_id"))?,
    );
    let scope_id = ScopeId(
        u32::try_from(
            r.uvarint()
                .map_err(|_| ContractError::CorruptFormat("manifest L1 scope_id"))?,
        )
        .map_err(|_| ContractError::CorruptFormat("manifest L1 scope_id overflow"))?,
    );
    let hs = r
        .bytes(2)
        .map_err(|_| ContractError::CorruptFormat("manifest L1 shard_idx"))?;
    let shard_idx = u16::from_le_bytes([hs[0], hs[1]]);
    let fanout_pow2 = r
        .u8()
        .map_err(|_| ContractError::CorruptFormat("manifest L1 fanout_pow2"))?;
    let min_ts = r
        .varint()
        .map_err(|_| ContractError::CorruptFormat("manifest L1 min_ts"))?;
    let max_ts = r
        .varint()
        .map_err(|_| ContractError::CorruptFormat("manifest L1 max_ts"))?;
    let time_window = TimeRange::inclusive(min_ts, max_ts)?;
    let sample_count = r
        .uvarint()
        .map_err(|_| ContractError::CorruptFormat("manifest L1 sample_count"))?;
    let exemplar_count = if version >= MANIFEST_FORMAT_VERSION {
        r.uvarint()
            .map_err(|_| ContractError::CorruptFormat("manifest L1 exemplar_count"))?
    } else {
        0
    };
    let min_origin = decode_origin_seq(r)?;
    let max_origin = decode_origin_seq(r)?;
    let mut series_bitmap = decode_series_bitmap(r)?;
    let series_time_bounds = decode_series_time_bounds(r, min_ts)?.into();
    series_bitmap.share_index(&series_time_bounds)?;
    let meta = SingleScopePartMeta {
        part_id,
        level,
        tablet_id,
        scope_id,
        magic: *PART_MAGIC,
        time_window,
        hash_shard: (shard_idx, fanout_pow2),
        series_bitmap,
        series_time_bounds,
        sample_count,
        exemplar_count,
        min_origin,
        max_origin,
    };
    meta.validate()?;
    Ok(meta)
}

fn check_manifest_v1_size(raw_len: usize) -> Result<()> {
    if raw_len > MAX_DECOMPRESSED_META_BYTES {
        return Err(ContractError::InvalidArgument(
            "HWTBMAN1 exceeds its 64 MiB decoded size limit",
        ));
    }
    Ok(())
}

fn encode_tablet_entry(out: &mut Vec<u8>, t: &TabletManifestEntry) -> Result<()> {
    encode_tablet_fields(
        out,
        (t.scope_group, &t.fence, &t.coverage),
        (t.series_defs.len(), t.series_defs.iter()),
        &t.retry_ledger_entries,
        t.l0_parts.iter(),
        t.l1_parts.iter(),
    )
}

#[inline]
fn encoded_origin_seq_len(origin: hourwing_tablet_contract::ids::OriginSeq) -> usize {
    uvarint_len(origin.epoch)
        + uvarint_len(origin.tablet_seq)
        + uvarint_len(u64::from(origin.ordinal))
}

fn encoded_series_def_len(d: &SeriesDef) -> usize {
    let mut len = uvarint_len(u64::from(d.scope_id.0))
        + uvarint_len(d.series_id.0)
        + encoded_origin_seq_len(d.first_origin)
        + uvarint_len(d.canonical_labels.len() as u64);
    for lbl in &d.canonical_labels {
        len = len
            .saturating_add(uvarint_len(lbl.name.len() as u64))
            .saturating_add(lbl.name.len())
            .saturating_add(uvarint_len(lbl.value.len() as u64))
            .saturating_add(lbl.value.len());
    }
    len
}

fn encoded_retry_ledger_entry_len(e: &PersistedRetryLedgerEntry) -> usize {
    uvarint_len(u64::from(e.key.scope_id.0))
        + 16
        + 32
        + uvarint_len(e.receipt.epoch.0)
        + uvarint_len(e.receipt.tablet_seq.0)
        + uvarint_len(e.recorded_at.0)
        + uvarint_len(e.age_ms)
}

fn encoded_v1_index_len(
    base_ts: i64,
    bitmap: &SeriesIdBitmap,
    bounds: &SeriesTimeIndex,
) -> Result<usize> {
    let (bitmap_raw_len, bounds_len) = if !bitmap.shares_index(bounds) {
        bitmap.verify_index(bounds)?;
        (
            bitmap.as_roaring().serialized_size(),
            encoded_series_time_bounds_len(base_ts, bounds.iter())?,
        )
    } else {
        let mut tree = roaring::RoaringTreemap::new();
        let bounds_len = encoded_series_time_bounds_len(
            base_ts,
            bounds.iter().inspect(|row| {
                tree.insert(row.series_id.0);
            }),
        )?;
        (tree.serialized_size(), bounds_len)
    };
    Ok(uvarint_len(bitmap_raw_len as u64)
        .saturating_add(bitmap_raw_len)
        .saturating_add(bounds_len))
}

pub(crate) fn validate_v1_manifest_snapshot(snapshot: &NodeManifestSnapshot) -> Result<()> {
    if snapshot.next_part_id == 0 {
        return Err(ContractError::InvalidArgument(
            "HWTBMAN1 next_part_id must be >= 1",
        ));
    }
    if snapshot.active_wal_segment_seq == 0 {
        return Err(ContractError::InvalidArgument(
            "HWTBMAN1 active_wal_segment_seq must be >= 1",
        ));
    }
    if snapshot.closed_wal_segments.len() > MAX_V1_CLOSED_WAL_SEGMENTS {
        return Err(ContractError::InvalidArgument(
            "HWTBMAN1 closed_wal_segments count exceeds decoder limit",
        ));
    }
    if snapshot.tablets.len() > MAX_V1_TABLETS {
        return Err(ContractError::InvalidArgument(
            "HWTBMAN1 tablet_count exceeds decoder limit",
        ));
    }
    let mut raw_bytes = uvarint_len(snapshot.manifest_node_lsn)
        .saturating_add(uvarint_len(snapshot.next_part_id))
        .saturating_add(uvarint_len(snapshot.active_wal_segment_seq))
        .saturating_add(uvarint_len(snapshot.saved_at_millis))
        .saturating_add(uvarint_len(snapshot.closed_wal_segments.len() as u64));
    check_manifest_v1_size(raw_bytes)?;

    for seg in &snapshot.closed_wal_segments {
        if seg.span.per_tablet_max_seq.len() > MAX_V1_CLOSED_WAL_TABLETS {
            return Err(ContractError::InvalidArgument(
                "HWTBMAN1 closed WAL per_tablet_max_seq count exceeds decoder limit",
            ));
        }
        raw_bytes = raw_bytes
            .saturating_add(uvarint_len(seg.span.segment_seq))
            .saturating_add(uvarint_len(seg.max_node_lsn))
            .saturating_add(uvarint_len(seg.span.per_tablet_max_seq.len() as u64));
        for (&tid, &seq) in &seg.span.per_tablet_max_seq {
            raw_bytes = raw_bytes
                .saturating_add(uvarint_len(tid.0))
                .saturating_add(uvarint_len(seq.0));
        }
        check_manifest_v1_size(raw_bytes)?;
    }

    raw_bytes = raw_bytes.saturating_add(uvarint_len(snapshot.tablets.len() as u64));
    check_manifest_v1_size(raw_bytes)?;

    for t in &snapshot.tablets {
        validate_fence_state_bounds(&t.fence)?;
        validate_coverage_manifest_bounds(&t.coverage)?;
        if t.series_defs.len() > MAX_V1_SERIES_DEFS {
            return Err(ContractError::InvalidArgument(
                "HWTBMAN1 series_defs count exceeds decoder limit",
            ));
        }
        if t.retry_ledger_entries.len() > MAX_V1_RETRY_LEDGER_ENTRIES {
            return Err(ContractError::InvalidArgument(
                "HWTBMAN1 retry_ledger_entries count exceeds decoder limit",
            ));
        }
        if t.l0_parts.len() > MAX_V1_L0_PARTS {
            return Err(ContractError::InvalidArgument(
                "HWTBMAN1 l0_parts count exceeds decoder limit",
            ));
        }
        if t.l1_parts.len() > MAX_V1_L1_PARTS {
            return Err(ContractError::InvalidArgument(
                "HWTBMAN1 l1_parts count exceeds decoder limit",
            ));
        }
        raw_bytes = raw_bytes
            .saturating_add(uvarint_len(u64::from(t.scope_group.0)))
            .saturating_add(encoded_fence_state_len(&t.fence))
            .saturating_add(encoded_coverage_manifest_len(&t.coverage));
        check_manifest_v1_size(raw_bytes)?;

        raw_bytes = raw_bytes.saturating_add(uvarint_len(t.series_defs.len() as u64));
        check_manifest_v1_size(raw_bytes)?;
        for d in &t.series_defs {
            raw_bytes = raw_bytes.saturating_add(encoded_series_def_len(d));
            check_manifest_v1_size(raw_bytes)?;
        }

        raw_bytes = raw_bytes.saturating_add(uvarint_len(t.retry_ledger_entries.len() as u64));
        check_manifest_v1_size(raw_bytes)?;
        for e in &t.retry_ledger_entries {
            raw_bytes = raw_bytes.saturating_add(encoded_retry_ledger_entry_len(e));
            check_manifest_v1_size(raw_bytes)?;
        }

        raw_bytes = raw_bytes.saturating_add(uvarint_len(t.l0_parts.len() as u64));
        check_manifest_v1_size(raw_bytes)?;
        for l0 in &t.l0_parts {
            l0.validate()?;
            if l0.sections.len() > MAX_V1_L0_SECTIONS {
                return Err(ContractError::InvalidArgument(
                    "HWTBMAN1 L0 section count exceeds decoder limit",
                ));
            }
            raw_bytes = raw_bytes
                .saturating_add(uvarint_len(l0.part_id))
                .saturating_add(uvarint_len(l0.tablet_id.0))
                .saturating_add(uvarint_len(l0.sections.len() as u64));
            check_manifest_v1_size(raw_bytes)?;
            for sec in &l0.sections {
                raw_bytes = raw_bytes
                    .saturating_add(uvarint_len(u64::from(sec.scope_id.0)))
                    .saturating_add(uvarint_len(sec.page_offset))
                    .saturating_add(uvarint_len(sec.page_len))
                    .saturating_add(uvarint_len(sec.index_offset))
                    .saturating_add(uvarint_len(sec.index_len))
                    .saturating_add(uvarint_len(sec.exemplar_offset))
                    .saturating_add(uvarint_len(sec.exemplar_len))
                    .saturating_add(uvarint_len(sec.exemplar_count))
                    .saturating_add(varint_len(sec.section_time_range.min_ts))
                    .saturating_add(varint_len(sec.section_time_range.max_ts))
                    .saturating_add(uvarint_len(sec.sample_count))
                    .saturating_add(encoded_origin_seq_len(sec.min_origin))
                    .saturating_add(encoded_origin_seq_len(sec.max_origin))
                    .saturating_add(encoded_v1_index_len(
                        sec.section_time_range.min_ts,
                        &sec.series_bitmap,
                        &sec.series_time_bounds,
                    )?);
                check_manifest_v1_size(raw_bytes)?;
            }
        }

        raw_bytes = raw_bytes.saturating_add(uvarint_len(t.l1_parts.len() as u64));
        check_manifest_v1_size(raw_bytes)?;
        for l1 in &t.l1_parts {
            l1.validate()?;
            raw_bytes = raw_bytes
                .saturating_add(uvarint_len(l1.part_id))
                .saturating_add(1)
                .saturating_add(uvarint_len(l1.tablet_id.0))
                .saturating_add(uvarint_len(u64::from(l1.scope_id.0)))
                .saturating_add(2)
                .saturating_add(1)
                .saturating_add(varint_len(l1.time_window.min_ts))
                .saturating_add(varint_len(l1.time_window.max_ts))
                .saturating_add(uvarint_len(l1.sample_count))
                .saturating_add(uvarint_len(l1.exemplar_count))
                .saturating_add(encoded_origin_seq_len(l1.min_origin))
                .saturating_add(encoded_origin_seq_len(l1.max_origin))
                .saturating_add(encoded_v1_index_len(
                    l1.time_window.min_ts,
                    &l1.series_bitmap,
                    &l1.series_time_bounds,
                )?);
            check_manifest_v1_size(raw_bytes)?;
        }
    }
    Ok(())
}

pub(crate) fn encode_tablet_fields<'a, D>(
    out: &mut Vec<u8>,
    (scope_group, fence, coverage): (ScopeGroupId, &TabletFenceState, &CoverageManifest),
    (def_count, defs): (usize, impl Iterator<Item = D>),
    retry_ledger_entries: &[PersistedRetryLedgerEntry],
    l0_parts: impl ExactSizeIterator<Item = &'a L0PartMeta>,
    l1_parts: impl ExactSizeIterator<Item = &'a SingleScopePartMeta>,
) -> Result<()>
where
    D: std::borrow::Borrow<SeriesDef>,
{
    validate_fence_state_bounds(fence)?;
    validate_coverage_manifest_bounds(coverage)?;
    if def_count > MAX_V1_SERIES_DEFS {
        return Err(ContractError::InvalidArgument(
            "HWTBMAN1 series_defs count exceeds decoder limit",
        ));
    }
    if retry_ledger_entries.len() > MAX_V1_RETRY_LEDGER_ENTRIES {
        return Err(ContractError::InvalidArgument(
            "HWTBMAN1 retry_ledger_entries count exceeds decoder limit",
        ));
    }
    if l0_parts.len() > MAX_V1_L0_PARTS {
        return Err(ContractError::InvalidArgument(
            "HWTBMAN1 l0_parts count exceeds decoder limit",
        ));
    }
    if l1_parts.len() > MAX_V1_L1_PARTS {
        return Err(ContractError::InvalidArgument(
            "HWTBMAN1 l1_parts count exceeds decoder limit",
        ));
    }
    let header_len = out
        .len()
        .saturating_add(uvarint_len(u64::from(scope_group.0)))
        .saturating_add(encoded_fence_state_len(fence))
        .saturating_add(encoded_coverage_manifest_len(coverage));
    check_manifest_v1_size(header_len)?;

    put_uvarint(out, u64::from(scope_group.0));
    encode_fence_state(out, fence);
    encode_coverage_manifest(out, coverage);
    check_manifest_v1_size(out.len())?;

    put_uvarint(out, def_count as u64);
    for d in defs {
        d.borrow().encode(out);
        check_manifest_v1_size(out.len())?;
    }

    put_uvarint(out, retry_ledger_entries.len() as u64);
    for e in retry_ledger_entries {
        put_uvarint(out, u64::from(e.key.scope_id.0));
        out.extend_from_slice(&e.key.sub_batch_id.to_le_bytes());
        out.extend_from_slice(&e.payload_sha256);
        put_uvarint(out, e.receipt.epoch.0);
        put_uvarint(out, e.receipt.tablet_seq.0);
        put_uvarint(out, e.recorded_at.0);
        put_uvarint(out, e.age_ms);
        check_manifest_v1_size(out.len())?;
    }

    put_uvarint(out, l0_parts.len() as u64);
    for m in l0_parts {
        encode_l0_part_meta(out, m)?;
        check_manifest_v1_size(out.len())?;
    }

    put_uvarint(out, l1_parts.len() as u64);
    for m in l1_parts {
        encode_l1_part_meta(out, m)?;
        check_manifest_v1_size(out.len())?;
    }
    Ok(())
}

fn decode_tablet_entry(
    r: &mut Reader<'_>,
    version: u32,
    visit: &mut dyn FnMut(&SeriesTimeIndex),
) -> Result<TabletManifestEntry> {
    let scope_group = ScopeGroupId(
        u32::try_from(
            r.uvarint()
                .map_err(|_| ContractError::CorruptFormat("tablet scope_group"))?,
        )
        .map_err(|_| ContractError::CorruptFormat("tablet scope_group overflow"))?,
    );
    let fence = decode_fence_state(r)?;
    let coverage = decode_coverage_manifest(r)?;

    let def_count = usize::try_from(
        r.uvarint()
            .map_err(|_| ContractError::CorruptFormat("series_defs count"))?,
    )
    .map_err(|_| ContractError::CorruptFormat("series_defs count overflow"))?;
    if def_count > MAX_V1_SERIES_DEFS {
        return Err(ContractError::CorruptFormat(
            "series_defs count out of bounds",
        ));
    }
    let mut series_defs = Vec::with_capacity(def_count.min(1024));
    for _ in 0..def_count {
        series_defs.push(SeriesDef::decode(r)?);
    }

    let ledger_count = usize::try_from(
        r.uvarint()
            .map_err(|_| ContractError::CorruptFormat("retry_ledger count"))?,
    )
    .map_err(|_| ContractError::CorruptFormat("retry_ledger count overflow"))?;
    if ledger_count > MAX_V1_RETRY_LEDGER_ENTRIES {
        return Err(ContractError::CorruptFormat(
            "retry_ledger count out of bounds",
        ));
    }
    let mut retry_ledger_entries = Vec::with_capacity(ledger_count.min(1024));
    for _ in 0..ledger_count {
        let scope_id = ScopeId(
            u32::try_from(
                r.uvarint()
                    .map_err(|_| ContractError::CorruptFormat("ledger scope_id"))?,
            )
            .map_err(|_| ContractError::CorruptFormat("ledger scope_id overflow"))?,
        );
        let sb_bytes = r
            .bytes(16)
            .map_err(|_| ContractError::CorruptFormat("ledger sub_batch_id"))?;
        let mut sb = [0u8; 16];
        sb.copy_from_slice(sb_bytes);
        let dig_bytes = r
            .bytes(32)
            .map_err(|_| ContractError::CorruptFormat("ledger payload_sha256"))?;
        let mut payload_sha256 = [0u8; 32];
        payload_sha256.copy_from_slice(dig_bytes);
        let epoch = Epoch(
            r.uvarint()
                .map_err(|_| ContractError::CorruptFormat("ledger epoch"))?,
        );
        let tablet_seq = TabletSeq(
            r.uvarint()
                .map_err(|_| ContractError::CorruptFormat("ledger tablet_seq"))?,
        );
        let recorded_at = MonoMillis(
            r.uvarint()
                .map_err(|_| ContractError::CorruptFormat("ledger recorded_at"))?,
        );
        let age_ms = r
            .uvarint()
            .map_err(|_| ContractError::CorruptFormat("ledger age_ms"))?;
        retry_ledger_entries.push(PersistedRetryLedgerEntry {
            key: RetryLedgerKey::new(scope_id, SubBatchId::from_le_bytes(sb)),
            payload_sha256,
            receipt: SubBatchReceipt { epoch, tablet_seq },
            recorded_at,
            age_ms,
        });
    }

    let l0_count = usize::try_from(
        r.uvarint()
            .map_err(|_| ContractError::CorruptFormat("l0_parts count"))?,
    )
    .map_err(|_| ContractError::CorruptFormat("l0_parts count overflow"))?;
    if l0_count > MAX_V1_L0_PARTS {
        return Err(ContractError::CorruptFormat("l0_parts count out of bounds"));
    }
    let mut l0_parts = Vec::with_capacity(l0_count.min(256));
    for _ in 0..l0_count {
        let part = decode_l0_part_meta(r, version)?;
        for section in &part.sections {
            visit(&section.series_time_bounds);
        }
        l0_parts.push(part);
    }

    let l1_count = usize::try_from(
        r.uvarint()
            .map_err(|_| ContractError::CorruptFormat("l1_parts count"))?,
    )
    .map_err(|_| ContractError::CorruptFormat("l1_parts count overflow"))?;
    if l1_count > MAX_V1_L1_PARTS {
        return Err(ContractError::CorruptFormat("l1_parts count out of bounds"));
    }
    let mut l1_parts = Vec::with_capacity(l1_count.min(256));
    for _ in 0..l1_count {
        let part = decode_l1_part_meta(r, version)?;
        visit(&part.series_time_bounds);
        l1_parts.push(part);
    }

    Ok(TabletManifestEntry {
        scope_group,
        fence,
        coverage,
        series_defs,
        retry_ledger_entries,
        l0_parts,
        l1_parts,
    })
}

/// Stabilizes and loads `MANIFEST` from `dir` if present (`None` when initializing an empty directory).
pub fn read_manifest_if_present<F: Fs>(fs: &F, dir: &Path) -> Result<Option<NodeManifestSnapshot>> {
    read_v1_with_bounds(fs, dir, &mut |_| {})
}

fn read_v1_with_bounds<F: Fs>(
    fs: &F,
    dir: &Path,
    visit: &mut dyn FnMut(&SeriesTimeIndex),
) -> Result<Option<NodeManifestSnapshot>> {
    read_v1_with_bounds_inner(fs, dir, visit, true)
}

pub(crate) fn read_v1_readonly<F: Fs>(
    fs: &F,
    dir: &Path,
    visit: &mut dyn FnMut(&SeriesTimeIndex),
) -> Result<Option<NodeManifestSnapshot>> {
    read_v1_with_bounds_inner(fs, dir, visit, false)
}

fn read_v1_with_bounds_inner<F: Fs>(
    fs: &F,
    dir: &Path,
    visit: &mut dyn FnMut(&SeriesTimeIndex),
    stabilize: bool,
) -> Result<Option<NodeManifestSnapshot>> {
    let manifest_path = dir.join(MANIFEST_FILENAME);
    let file = match fs.open(&manifest_path, Open::READ) {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => {
            return Err(ContractError::StorageIo(format!(
                "open MANIFEST {}: {e}",
                manifest_path.display()
            )))
        }
    };
    let len = usize::try_from(
        file.metadata()
            .map_err(|e| ContractError::StorageIo(format!("stat MANIFEST: {e}")))?
            .len,
    )
    .map_err(|_| ContractError::CorruptFormat("MANIFEST size overflow"))?;
    let mut bytes = vec![0u8; len];
    read_exact_at(&file, &mut bytes, 0)
        .map_err(|e| ContractError::StorageIo(format!("read MANIFEST: {e}")))?;
    drop(file);

    if stabilize {
        stabilize_manifest(fs, &manifest_path)
            .map_err(|e| ContractError::StorageIo(format!("stabilize MANIFEST: {e}")))?;
    }

    let snapshot = NodeManifestSnapshot::decode_with_bounds(&bytes, visit)?;
    Ok(Some(snapshot))
}

/// Publishes `snapshot` following the strict ordered durability barrier (Spec §5.5):
/// 1. `new_outputs` have been `sync_all()`d (verified here via `open(READ)?.sync_all()`),
/// 2. `fs.sync_dir(dir)` makes new file directory entries durable,
/// 3. `atomic_replace(fs, MANIFEST.tmp, MANIFEST, encoded_bytes)` writes, syncs, renames, and syncs `dir`,
/// 4. Reclaims `obsolete_files` (`unlink`) and `sync_dir(dir)`.
pub fn publish_manifest_ordered<F: Fs>(
    fs: &F,
    dir: &Path,
    snapshot: &NodeManifestSnapshot,
    new_outputs: &[PathBuf],
    obsolete_files: &[PathBuf],
    zstd_level: i32,
) -> Result<()> {
    let encoded = snapshot.encode(zstd_level)?;
    publish_encoded_manifest(fs, dir, &encoded, new_outputs)?;
    remove_obsolete_files(fs, dir, None, obsolete_files, &[])?;
    Ok(())
}

pub(crate) fn publish_encoded_manifest<'p, F: Fs + 'p>(
    fs: &F,
    dir: &Path,
    encoded: &[u8],
    new_outputs: impl Into<PartOutputs<'p, F>>,
) -> Result<()> {
    publish_encoded_manifest_with_synced_files(fs, dir, encoded, new_outputs.into(), false)
}

/// Like the ordinary barrier, with additional immutable files whose data sync
/// already completed. Their names still need the pre-publication directory sync.
fn publish_encoded_manifest_with_synced_files<F: Fs>(
    fs: &F,
    dir: &Path,
    encoded: &[u8],
    mut new_outputs: PartOutputs<'_, F>,
    has_synced_files: bool,
) -> Result<()> {
    let manifest_path = dir.join(MANIFEST_FILENAME);
    let temp_path = dir.join(MANIFEST_TEMP_FILENAME);

    // Verify parts even when V2 catalog packs already require a directory sync.
    let has_parts = new_outputs.verify(fs, dir)?;
    if has_synced_files || has_parts {
        new_outputs.yield_before_sync();
        fs.sync_dir(dir).map_err(|e| {
            ContractError::StorageIo(format!("sync_dir before manifest {}: {e}", dir.display()))
        })?;
    }

    // Keep the temp-file sync, rename and directory sync uninterrupted.
    new_outputs.yield_before_sync();
    atomic_replace(fs, &temp_path, &manifest_path, encoded)
        .map_err(|e| ContractError::StorageIo(format!("atomic_replace MANIFEST: {e}")))
}

/// The root and all outputs are already durable and visible to new readers.
/// No removal depends on another removal, so one directory barrier covers the
/// three groups. An interrupted pass can leave only unreachable files. Return
/// just the count of WAL segments actually unlinked for the maintenance metric.
pub(crate) fn remove_obsolete_files<F: Fs>(
    fs: &F,
    dir: &Path,
    publication: Option<&CatalogPublication>,
    parts: &[PathBuf],
    wals: &[PathBuf],
) -> Result<usize> {
    let mut removed = 0usize;
    let unlink = |old: &Path, count: &mut usize| {
        match fs.unlink(old) {
            Ok(()) => *count += 1,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => {
                return Err(ContractError::StorageIo(format!(
                    "unlink obsolete file {}: {e}",
                    old.display()
                )))
            }
        }
        Ok(())
    };
    if let Some(publication) = publication {
        publication.visit_obsolete_catalog_files(fs, dir, |path| unlink(path, &mut removed))?;
    }
    for path in parts {
        unlink(path, &mut removed)?;
    }
    let mut wal_count = 0;
    for path in wals {
        unlink(path, &mut wal_count)?;
    }
    if removed != 0 || !parts.is_empty() || !wals.is_empty() {
        fs.sync_dir(dir).map_err(|e| {
            ContractError::StorageIo(format!("sync_dir after cleanup {}: {e}", dir.display()))
        })?;
    }
    Ok(wal_count)
}

#[cfg(test)]
mod tests {
    use super::*;
    use hourwing_tablet_contract::retry_ledger::RetryLedgerConfig;
    use hourwing_tablet_contract::LedgerLookup;

    #[test]
    fn checkpoint_recognizes_only_an_ordered_local_proof_suffix() {
        use hourwing_tablet_contract::retry_ledger::REPLICA_REPLAY_WINDOW;
        let retired = PersistedRetryLedgerEntry {
            key: RetryLedgerKey::new(ScopeId(2), SubBatchId(1)),
            payload_sha256: [1; 32],
            receipt: SubBatchReceipt {
                epoch: Epoch(1),
                tablet_seq: TabletSeq(1),
            },
            recorded_at: MonoMillis(0),
            age_ms: u64::MAX,
        };
        let local = PersistedRetryLedgerEntry {
            recorded_at: MonoMillis(u64::MAX),
            ..retired
        };
        let restore = |records: &[PersistedRetryLedgerEntry]| {
            let mut ledger = RetryLedger::new(RetryLedgerConfig::default()).unwrap();
            restore_retry_ledger(&mut ledger, records, 200, MonoMillis(300))?;
            Ok::<_, ContractError>(ledger)
        };
        let ledger = restore(&[retired, local]).unwrap();
        assert!(ledger.is_empty());
        assert_eq!(ledger.local_replications().len(), 1);
        assert_eq!(snapshot_retry_ledger(&ledger, MonoMillis(400)), vec![local]);
        assert!(restore(&[local, retired]).is_err());
        assert!(restore(&[local, local]).is_err());
        let overflow: Vec<_> = (1..=REPLICA_REPLAY_WINDOW + 1)
            .map(|seq| {
                let mut item = local;
                item.receipt.tablet_seq = TabletSeq(seq as u64);
                item
            })
            .collect();
        assert!(restore(&overflow).is_err());
    }

    #[test]
    fn retired_parts_and_wals_share_one_barrier_and_count_only_real_wal_deletions() {
        use hourwing_faultfs::{Action, CrashFs, FaultFs, File, Op, Open, PathMatch, Rule};
        let root = Path::new("/");
        let part = root.join("old-part");
        let wal = root.join("old-wal");
        let live = root.join("live");
        let fs = CrashFs::new();
        for path in [&part, &wal, &live] {
            fs.open(path, Open::NEW).unwrap().sync_all().unwrap();
        }
        fs.sync_dir(root).unwrap();
        let mut rule = Rule::once(
            Op::SyncDir,
            PathMatch::Exact(root.into()),
            Action::SyncFailure,
        );
        rule.nth = Some(2);
        let observed = FaultFs::new(fs.clone(), 1, vec![rule]).unwrap();
        let parts = [part.clone()];
        let wals = [wal.clone(), root.join("already-retired")];
        assert_eq!(
            remove_obsolete_files(&observed, root, None, &[], &[]).unwrap(),
            0
        );
        assert_eq!(
            remove_obsolete_files(&observed, root, None, &parts, &wals).unwrap(),
            1
        );
        assert!(observed.sync_dir(root).is_err());
        assert_eq!(observed.faults().len(), 1);
        let recovered = fs.crash_image().recover();
        assert!(recovered.metadata(&live).is_ok());
        for path in [&part, &wal] {
            assert_eq!(
                recovered.metadata(path).unwrap_err().kind(),
                std::io::ErrorKind::NotFound
            );
        }
    }

    #[test]
    fn retirement_directory_sync_failure_is_not_consumed() {
        use hourwing_faultfs::{Action, CrashFs, FaultFs, Op, Open, PathMatch, Rule};
        let fs = CrashFs::new();
        let root = Path::new("/");
        let path = root.join("wal");
        fs.open(&path, Open::NEW).unwrap();
        let rule = Rule::once(
            Op::SyncDir,
            PathMatch::Exact(root.into()),
            Action::SyncFailure,
        );
        let faulty = FaultFs::new(fs, 1, vec![rule]).unwrap();
        let result = remove_obsolete_files(&faulty, root, None, &[], &[path]);
        assert!(matches!(result, Err(ContractError::StorageIo(_))));
        assert_eq!(faulty.faults().len(), 1);
    }

    // Write the four interval lists independently, including legacy hint lists
    // too long to construct with today's bounded in-memory representation.
    fn history_bytes(
        covered: &[SeqRange],
        hints: &[TimeRange],
        pending: &[SeqRange],
        times: &[TimeRange],
    ) -> Vec<u8> {
        let mut bytes = Vec::new();
        put_uvarint(&mut bytes, u64::from(ScopeGroupId::SHARED.0));
        put_uvarint(&mut bytes, 1);
        bytes.extend_from_slice(&0_u16.to_le_bytes());
        bytes.extend_from_slice(&127_u16.to_le_bytes());
        put_uvarint(&mut bytes, 2);
        let committed = covered
            .iter()
            .chain(pending)
            .map(|s| s.end_inclusive.0)
            .max()
            .unwrap();
        put_uvarint(&mut bytes, committed);
        encode_seq_ranges(&mut bytes, covered);
        encode_time_ranges(&mut bytes, hints);
        encode_seq_ranges(&mut bytes, pending);
        encode_time_ranges(&mut bytes, times);
        bytes.extend_from_slice(&[0, 2, 3]); // no cursor, temporarily offline peer 3
        bytes
    }

    #[test]
    fn fragmented_history_preserves_both_axes_across_hint_compaction_and_reopen() {
        let n = 16_384;
        let seq = |i| SeqRange::single(TabletSeq(i)).unwrap();
        let point = |t| TimeRange::inclusive(t, t).unwrap();
        let covered: Vec<_> = (1..=n + 1).map(|i| seq(2 * i)).collect();
        let pending: Vec<_> = (0..=n).map(|i| seq(2 * i + 1)).collect();
        let hints: Vec<_> = (1..=n).map(|i| point(2 * i as i64)).collect();
        let mut times: Vec<_> = (0..=n).map(|i| point(2 * i as i64 + 1)).collect();
        times[0].min_ts = i64::MIN;
        times.last_mut().unwrap().max_ts = i64::MAX;
        let bytes = history_bytes(&covered, &hints, &pending, &times);
        let mut reader = Reader::new(&bytes);
        let restored = decode_coverage_manifest(&mut reader).unwrap();
        assert!(reader.is_empty());
        assert_eq!(restored.covered_seqs(), covered);
        assert_eq!(restored.pending_seq_ranges(), pending);
        assert_eq!(restored.pending_time_ranges(), times);
        assert_eq!(
            restored.covered_time_ranges(),
            &[TimeRange::inclusive(2, 2 * n as i64).unwrap()]
        );
        assert_eq!(
            restored.backfill_source(),
            BackfillSourceState::PeerTemporarilyOffline {
                source_node: NodeId(3)
            }
        );
        assert!(!restored.is_fully_caught_up());
        // A bounded hint straddles the pending time. Neither axis alone
        // authorizes exporting a slice.
        assert!(restored.ensure_slice_exportable(seq(2), point(2)).is_ok());
        for (sr, tr) in [(seq(1), point(2)), (seq(2), point(3))] {
            assert!(matches!(
                restored.ensure_slice_exportable(sr, tr),
                Err(ContractError::CoverageGap(_))
            ));
        }
        let mut compact = Vec::new();
        encode_coverage_manifest(&mut compact, &restored);
        assert_eq!(
            decode_coverage_manifest(&mut Reader::new(&compact)).unwrap(),
            restored
        );
    }

    #[test]
    fn fragmented_sequence_replay_preserves_cursor_and_unknown_time_bounds() {
        for bounds in [None, Some(CoverageManifest::ALL_TIME)] {
            let mut cm = CoverageManifest::new_enrolling_with_backfill(
                ScopeGroupId::SHARED,
                TabletId(1),
                SlotRange::new(0, 127).unwrap(),
                Epoch(2),
                TabletSeq(9),
                bounds,
                NodeId(3),
            )
            .unwrap();
            for i in [1, 6, 3, 10] {
                cm.record_committed_write(SeqRange::single(TabletSeq(i)).unwrap(), None)
                    .unwrap();
            }
            let middle = TimeRange::inclusive(-3, 3).unwrap();
            cm.install_backfill_slice(None, middle).unwrap();
            cm.record_backfill_page(BackfillCursor {
                window: TimeRange::inclusive(i64::MIN, -4).unwrap(),
                after: (
                    ScopeId(1),
                    SeriesId::encode(SlotId(7), 1).unwrap(),
                    -5,
                    2,
                    2,
                ),
            })
            .unwrap();
            let mut bytes = Vec::new();
            encode_coverage_manifest(&mut bytes, &cm);
            let restored = decode_coverage_manifest(&mut Reader::new(&bytes)).unwrap();
            assert_eq!(restored, cm);
            assert_eq!(
                matches!(
                    restored.evaluate_query(TabletSeq(10), middle),
                    CoverageCheck::Complete
                ),
                bounds.is_some()
            );
        }
    }

    #[test]
    fn fragmented_history_rejects_forged_completions_and_noncanonical_lists() {
        let seq = |i| SeqRange::single(TabletSeq(i)).unwrap();
        let time = |lo, hi| TimeRange::inclusive(lo, hi).unwrap();
        let covered = [seq(2), seq(4)];
        let pending = [seq(1), seq(3), seq(5)];
        let times = [time(0, 1), time(3, 3), time(5, 5), time(7, 7)];
        let mut hints: Vec<_> = (1..=32).map(|i| time(2 * i, 2 * i)).collect();
        let decode = |c: &[SeqRange], h: &[TimeRange], p: &[SeqRange], t: &[TimeRange]| {
            decode_coverage_manifest(&mut Reader::new(&history_bytes(c, h, p, t)))
        };
        assert!(decode(&covered, &hints, &pending, &times).is_ok());
        // Dropping the middle hint leaves the compact bounds unchanged.
        hints.remove(1);
        assert!(matches!(
            decode(&covered, &hints, &pending, &times),
            Err(ContractError::CorruptFormat("incomplete covered window"))
        ));
        hints.insert(1, time(4, 4));
        // Even hints after the last completed window must be validated.
        hints.swap(30, 31);
        assert!(decode(&covered, &hints, &pending, &times).is_err());
        let broad = [CoverageManifest::ALL_TIME];
        for bad in [
            [time(0, 1), time(2, 3)],
            [time(0, 2), time(1, 3)],
            [time(3, 3), time(0, 0)],
            [CoverageManifest::ALL_TIME, time(i64::MAX, i64::MAX)],
        ] {
            assert!(decode(&covered, &broad, &pending, &bad).is_err());
        }
        assert!(decode(&[seq(4), seq(2)], &broad, &pending, &times).is_err());
        assert!(decode(&covered, &broad, &[seq(1), seq(5)], &times).is_err());
        assert!(decode(&covered, &broad, &[seq(1), seq(2), seq(5)], &times).is_err());
        let mut unknown = history_bytes(&covered, &broad, &pending, &times);
        let flag = unknown.len() - 3;
        unknown[flag] = 1;
        assert!(decode_coverage_manifest(&mut Reader::new(&unknown)).is_err());
    }

    // The original two-export join is the reference for order and field selection.
    fn legacy_retry_snapshot(
        ledger: &RetryLedger,
        now: MonoMillis,
    ) -> Vec<PersistedRetryLedgerEntry> {
        let raw = ledger.export_entries();
        let ages: BTreeMap<_, _> = ledger
            .export_portable_entries(now)
            .into_iter()
            .map(|e| (e.key, e.age_ms))
            .collect();
        raw.into_iter()
            .filter_map(|e| {
                Some(PersistedRetryLedgerEntry {
                    key: e.key,
                    payload_sha256: e.payload_sha256,
                    receipt: e.receipt,
                    recorded_at: e.recorded_at,
                    age_ms: *ages.get(&e.key)?,
                })
            })
            .collect()
    }

    fn retry_snapshot_bytes(
        entries: Vec<PersistedRetryLedgerEntry>,
        now: MonoMillis,
    ) -> (Vec<u8>, BTreeMap<PathBuf, Vec<u8>>) {
        let id = TabletId(1);
        let group = ScopeGroupId::SHARED;
        let slots = SlotRange::new(0, 127).unwrap();
        let mut fence = TabletFenceState::new(id, slots, Epoch(1), TabletRole::Primary).unwrap();
        fence
            .record_durable_write(Epoch(1), TabletSeq(1), &[])
            .unwrap();
        fence.advance_committed_seq(TabletSeq(1));
        let mut coverage = CoverageManifest::new_full(group, id, slots, Epoch(1));
        coverage
            .record_committed_write(SeqRange::new(TabletSeq(1), TabletSeq(1)).unwrap(), None)
            .unwrap();
        let mut snapshot = NodeManifestSnapshot::empty();
        snapshot.manifest_seq = 1;
        snapshot.manifest_node_lsn = 1;
        snapshot.saved_at_millis = now.0;
        snapshot.tablets.push(TabletManifestEntry {
            scope_group: group,
            fence,
            coverage,
            series_defs: Vec::new(),
            retry_ledger_entries: entries,
            l0_parts: Vec::new(),
            l1_parts: Vec::new(),
        });
        let v1 = snapshot.encode(1).unwrap();
        assert_eq!(NodeManifestSnapshot::decode(&v1).unwrap(), snapshot);
        let fs = hourwing_faultfs::CrashFs::new();
        let dir = Path::new("/pool");
        fs.mkdir(dir).unwrap();
        fs.sync_dir(Path::new("/")).unwrap();
        publish_manifest_v2(
            &fs,
            dir,
            &snapshot,
            None,
            [(id, CatalogEdit::Replace(Box::new(std::iter::empty())))],
            &[],
            1,
        )
        .unwrap();
        let image = fs.crash_image();
        let reopened = read_manifest_generation(&image.recover(), dir)
            .unwrap()
            .unwrap();
        assert_eq!(reopened.snapshot, snapshot);
        (v1, image.files())
    }

    #[test]
    fn retry_snapshot_matches_legacy_bytes_and_restores_imported_age() {
        let config = RetryLedgerConfig {
            ttl_ms: 100,
            max_entries: 3,
            ..RetryLedgerConfig::default()
        };
        let key = |scope| RetryLedgerKey::new(ScopeId(scope), SubBatchId(42));
        let receipt = SubBatchReceipt {
            epoch: Epoch(1),
            tablet_seq: TabletSeq(1),
        };
        let mut base = RetryLedger::new(config).unwrap();
        for scope in [3, 2, 4] {
            base.record(key(scope), [1; 32], receipt, MonoMillis(5))
                .unwrap();
        }
        // Evict scope 3 from the shared base, then reinsert it with a different
        // digest and an age greater than uptime. Scopes 4 and 1 tie on expiry.
        let mut staged = base.clone();
        staged
            .record(key(1), [1; 32], receipt, MonoMillis(5))
            .unwrap();
        let imported = ExportedRetryLedgerEntry {
            key: key(3),
            payload_sha256: [7; 32],
            receipt,
            age_ms: 90,
        };
        staged
            .install_portable_entries(&[imported], MonoMillis(5))
            .unwrap();
        for at in [0, 5, 9, 14, 15, 104, 105] {
            let now = MonoMillis(at);
            let expected = legacy_retry_snapshot(&staged, now);
            let actual = snapshot_retry_ledger(&staged, now);
            assert_eq!(actual, expected);
            assert_eq!(actual.capacity(), actual.len());
            // Independent of both exporters: scope 3 was already 90 ms old at t=5.
            let local_age = at.saturating_sub(5);
            let clocks = [
                (key(3), 0_u64, 85 + at),
                (key(4), 5, local_age),
                (key(1), 5, local_age),
            ];
            assert!(actual
                .iter()
                .map(|e| (e.key, e.recorded_at.0, e.age_ms))
                .eq(clocks
                    .into_iter()
                    .filter(|&(_, _, age)| age < config.ttl_ms)));
            assert_eq!(
                retry_snapshot_bytes(actual, now),
                retry_snapshot_bytes(expected, now)
            );
        }
        let saved = snapshot_retry_ledger(&staged, MonoMillis(9));
        assert_eq!(base.export_entries()[0].payload_sha256, [1; 32]);
        // Same clock and reboot both preserve the remaining TTL at the cut.
        for (reopen, expires) in [(12, 15), (1, 7)] {
            let mut dst = RetryLedger::new(config).unwrap();
            restore_retry_ledger(&mut dst, &saved, 9, MonoMillis(reopen)).unwrap();
            let before = MonoMillis(expires - 1);
            assert_eq!(
                dst.check(key(3), &[7; 32], before).unwrap(),
                LedgerLookup::DuplicateHit(receipt)
            );
            assert!(matches!(
                dst.check(key(3), &[1; 32], before),
                Err(ContractError::PayloadDigestMismatch(_))
            ));
            assert_eq!(
                dst.check(key(3), &[1; 32], MonoMillis(expires)).unwrap(),
                LedgerLookup::Fresh
            );
        }
    }

    #[test]
    fn v1_index_bytes_match_for_hot_and_shared_dense_and_sparse_ids() {
        let mut bitmap = SeriesIdBitmap::new();
        let mut rows = Vec::new();
        for raw in (1..=4097).chain([1 << 32, (1 << 48) + 1]) {
            let series_id = SeriesId(raw);
            bitmap.insert(series_id);
            rows.push(hourwing_tablet_contract::SeriesTimeBounds {
                series_id,
                time_range: TimeRange::inclusive(-1, raw as i64).unwrap(),
            });
        }
        let index = SeriesTimeIndex::from(rows);
        let mut legacy = vec![7, 8];
        encode_series_bitmap(&mut legacy, &bitmap).unwrap();
        encode_series_time_bounds_iter(&mut legacy, -1, index.iter()).unwrap();
        bitmap.share_index(&index).unwrap();
        let mut encoded = vec![7, 8];
        encode_v1_index(&mut encoded, -1, &bitmap, &index).unwrap();
        assert_eq!(encoded, legacy);
        bitmap.insert(SeriesId(5000));
        assert!(encode_v1_index(&mut encoded, -1, &bitmap, &index).is_err());
        assert_eq!(encoded, legacy);
    }

    #[test]
    fn v1_encoder_rejects_a_body_its_decoder_cannot_open() {
        assert!(check_manifest_v1_size(MAX_DECOMPRESSED_META_BYTES).is_ok());
        let snapshot = NodeManifestSnapshot::empty();
        let result = snapshot.encode_with_tablets(0, 1, |raw| {
            raw.resize(MAX_DECOMPRESSED_META_BYTES + 1, 0);
            Ok(())
        });
        assert!(matches!(
            result,
            Err(ContractError::InvalidArgument(
                "HWTBMAN1 exceeds its 64 MiB decoded size limit"
            ))
        ));
    }

    #[test]
    fn retry_ledger_snapshot_handles_both_monotonic_continuation_and_reboot_clock_reset() {
        let mut src = RetryLedger::new(RetryLedgerConfig::default()).expect("src");
        let key = RetryLedgerKey::new(ScopeId(2), SubBatchId(42));
        let receipt = SubBatchReceipt {
            epoch: Epoch(1),
            tablet_seq: TabletSeq(9),
        };
        src.record(key, [0xab; 32], receipt, MonoMillis(500_000))
            .expect("rec");

        // Saved at 520_000ms (age = 20_000ms, remaining TTL = 580_000ms)
        let snapped = snapshot_retry_ledger(&src, MonoMillis(520_000));
        assert_eq!(snapped.len(), 1);
        assert_eq!(snapped[0].age_ms, 20_000);

        // Case 1: Same clock continues at 530_000ms -> expires at 500_000 + 600_000 = 1_100_000ms
        let mut dst_cont = RetryLedger::new(RetryLedgerConfig::default()).expect("cont");
        restore_retry_ledger(&mut dst_cont, &snapped, 520_000, MonoMillis(530_000)).expect("r1");
        assert!(matches!(
            dst_cont.check(key, &[0xab; 32], MonoMillis(1_099_999)),
            Ok(hourwing_tablet_contract::LedgerLookup::DuplicateHit(_))
        ));
        assert!(matches!(
            dst_cont.check(key, &[0xab; 32], MonoMillis(1_100_000)),
            Ok(hourwing_tablet_contract::LedgerLookup::Fresh)
        ));

        // Case 2: Machine rebooted so SimClock starts at 1_000ms (< saved_at 520_000ms)!
        // Remaining TTL 580_000ms -> expires at 1_000 + 580_000 = 581_000ms!
        let mut dst_reboot = RetryLedger::new(RetryLedgerConfig::default()).expect("reboot");
        restore_retry_ledger(&mut dst_reboot, &snapped, 520_000, MonoMillis(1_000)).expect("r2");
        assert!(matches!(
            dst_reboot.check(key, &[0xab; 32], MonoMillis(580_999)),
            Ok(hourwing_tablet_contract::LedgerLookup::DuplicateHit(_))
        ));
        assert!(matches!(
            dst_reboot.check(key, &[0xab; 32], MonoMillis(581_000)),
            Ok(hourwing_tablet_contract::LedgerLookup::Fresh)
        ));
    }
}

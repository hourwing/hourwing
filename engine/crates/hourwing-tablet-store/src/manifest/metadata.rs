// SPDX-License-Identifier: Apache-2.0

//! V2 metadata frames. The part membership lists store only IDs and L1 scope.
//! Existing immutable part files remain the source of their checked metadata.

use super::super::*;
use super::files::{
    corrupt, BlockReader, BlockWriter, FileKey, FileRef, OutputFiles, MAX_FRAME_BYTES,
};
use crate::compaction::{l0_part_filename, l1_part_filename};
use crate::l0_part::{L0PartReader, L0_FOOTER_LEN, MAX_L0_SECTIONS};
use crate::l1_part::{L1PartReader, L1_FOOTER_LEN};

const KEY: FileKey = FileKey {
    kind: 8,
    tablet: TabletId(0),
    key: 0,
};
const RECORDS_PER_FRAME: usize = 2048;
const MAX_RECORD_FRAME: usize = 256 << 10;
pub(super) const MAX_TABLETS: usize = 1 << 16;
const MAX_WAL_TABLETS: usize = MAX_TABLETS;
const MAX_WAL_FRAME: usize = 30 + MAX_WAL_TABLETS * 20;
// Each section takes at most 155 bytes with all of its varints (including exemplar span/count) at full width.
const MAX_L0_DIR_BYTES: usize = 34 + MAX_L0_SECTIONS * 155;

fn varint(r: &mut Reader<'_>, field: &'static str) -> Result<u64> {
    r.uvarint().map_err(|_| corrupt(field))
}

fn count(r: &mut Reader<'_>, max: usize, field: &'static str) -> Result<usize> {
    let value = usize::try_from(varint(r, field)?).map_err(|_| corrupt(field))?;
    if value > max {
        return Err(corrupt(field));
    }
    Ok(value)
}

fn end(r: &Reader<'_>) -> Result<()> {
    if !r.is_empty() {
        return Err(corrupt("trailing bytes in catalog metadata frame"));
    }
    Ok(())
}

fn write_records<F: File, T>(
    output: &mut BlockWriter<'_, F>,
    items: &[T],
    mut encode: impl FnMut(&mut Vec<u8>, &T) -> Result<()>,
) -> Result<()> {
    for batch in items.chunks(RECORDS_PER_FRAME) {
        let mut raw = Vec::new();
        for item in batch {
            encode(&mut raw, item)?;
        }
        output.frame(&raw)?;
    }
    Ok(())
}

fn read_records<F: File>(
    input: &mut BlockReader<F>,
    mut remaining: usize,
    mut decode: impl FnMut(&mut Reader<'_>) -> Result<()>,
) -> Result<()> {
    while remaining != 0 {
        let take = remaining.min(RECORDS_PER_FRAME);
        let raw = input.required(MAX_RECORD_FRAME)?;
        let mut r = Reader::new(&raw);
        for _ in 0..take {
            decode(&mut r)?;
        }
        end(&r)?;
        remaining -= take;
    }
    Ok(())
}

fn encode_retry(out: &mut Vec<u8>, entry: &PersistedRetryLedgerEntry) -> Result<()> {
    put_uvarint(out, u64::from(entry.key.scope_id.0));
    out.extend_from_slice(&entry.key.sub_batch_id.to_le_bytes());
    out.extend_from_slice(&entry.payload_sha256);
    put_uvarint(out, entry.receipt.epoch.0);
    put_uvarint(out, entry.receipt.tablet_seq.0);
    put_uvarint(out, entry.recorded_at.0);
    put_uvarint(out, entry.age_ms);
    Ok(())
}

fn decode_scope(r: &mut Reader<'_>) -> Result<ScopeId> {
    let raw = varint(r, "catalog scope_id")?;
    Ok(ScopeId(
        u32::try_from(raw).map_err(|_| corrupt("catalog scope_id overflow"))?,
    ))
}

fn decode_retry(r: &mut Reader<'_>) -> Result<PersistedRetryLedgerEntry> {
    let scope = decode_scope(r)?;
    let sub = r
        .bytes(16)
        .map_err(|_| corrupt("catalog retry sub_batch_id"))?;
    let mut id = [0; 16];
    id.copy_from_slice(sub);
    let mut payload_sha256 = [0; 32];
    payload_sha256.copy_from_slice(r.bytes(32).map_err(|_| corrupt("catalog retry digest"))?);
    let epoch = Epoch(varint(r, "catalog retry epoch")?);
    let tablet_seq = TabletSeq(varint(r, "catalog retry tablet_seq")?);
    let recorded_at = MonoMillis(varint(r, "catalog retry recorded_at")?);
    let age_ms = varint(r, "catalog retry age_ms")?;
    Ok(PersistedRetryLedgerEntry {
        key: RetryLedgerKey::new(scope, SubBatchId::from_le_bytes(id)),
        payload_sha256,
        receipt: SubBatchReceipt { epoch, tablet_seq },
        recorded_at,
        age_ms,
    })
}

pub(super) fn tablet_slots(
    snapshot: &NodeManifestSnapshot,
) -> Result<BTreeMap<TabletId, SlotRange>> {
    if snapshot.manifest_seq == 0
        || snapshot.next_part_id == 0
        || snapshot.active_wal_segment_seq == 0
        || snapshot.tablets.len() > MAX_TABLETS
    {
        return Err(ContractError::InvalidArgument(
            "invalid catalog snapshot header",
        ));
    }
    let mut tablets = BTreeMap::new();
    for entry in &snapshot.tablets {
        let tid = entry.fence.tablet_id;
        if !entry.series_defs.is_empty() || tablets.insert(tid, entry.fence.slot_range).is_some() {
            return Err(ContractError::InvalidArgument(
                "duplicate tablet or inline V2 definitions",
            ));
        }
    }
    Ok(tablets)
}

pub(super) fn validate_snapshot(
    snapshot: &NodeManifestSnapshot,
) -> Result<BTreeMap<TabletId, SlotRange>> {
    let tablets = tablet_slots(snapshot)?;
    let mut previous_segment = 0;
    for segment in &snapshot.closed_wal_segments {
        let seq = segment.span.segment_seq;
        if seq <= previous_segment
            || seq >= snapshot.active_wal_segment_seq
            || segment.span.per_tablet_max_seq.len() > MAX_WAL_TABLETS
        {
            return Err(ContractError::InvalidArgument(
                "invalid closed WAL span for V2",
            ));
        }
        previous_segment = seq;
    }
    for tablet in &snapshot.tablets {
        let tid = tablet.fence.tablet_id;
        validate_fence_state_bounds(&tablet.fence)?;
        validate_coverage_manifest_bounds(&tablet.coverage)?;
        let header_raw_len = uvarint_len(u64::from(tablet.scope_group.0))
            .saturating_add(encoded_fence_state_len(&tablet.fence))
            .saturating_add(encoded_coverage_manifest_len(&tablet.coverage))
            .saturating_add(uvarint_len(tablet.retry_ledger_entries.len() as u64))
            .saturating_add(uvarint_len(tablet.l0_parts.len() as u64))
            .saturating_add(uvarint_len(tablet.l1_parts.len() as u64));
        if header_raw_len > MAX_DECOMPRESSED_META_BYTES {
            return Err(ContractError::InvalidArgument(
                "V2 tablet metadata frame exceeds 64 MiB limit",
            ));
        }
        let mut previous = 0;
        for part in &tablet.l0_parts {
            check_part_id(part.part_id, &mut previous, snapshot.next_part_id)?;
            if part.tablet_id != tid {
                return Err(corrupt("V2 L0 part belongs to a different tablet"));
            }
        }
        previous = 0;
        for part in &tablet.l1_parts {
            check_part_id(part.part_id, &mut previous, snapshot.next_part_id)?;
            if part.tablet_id != tid {
                return Err(corrupt("V2 L1 part belongs to a different tablet"));
            }
        }
    }
    Ok(tablets)
}

pub(super) fn write<F: Fs>(
    files: &mut OutputFiles<'_, F>,
    snapshot: &NodeManifestSnapshot,
) -> Result<FileRef> {
    let mut output = files.create(KEY)?;
    let mut raw = Vec::new();
    put_uvarint(&mut raw, snapshot.next_part_id);
    put_uvarint(&mut raw, snapshot.active_wal_segment_seq);
    put_uvarint(&mut raw, snapshot.saved_at_millis);
    put_uvarint(&mut raw, snapshot.closed_wal_segments.len() as u64);
    put_uvarint(&mut raw, snapshot.tablets.len() as u64);
    output.frame(&raw)?;

    let mut previous_segment = 0;
    for segment in &snapshot.closed_wal_segments {
        let seq = segment.span.segment_seq;
        if seq <= previous_segment
            || seq >= snapshot.active_wal_segment_seq
            || segment.span.per_tablet_max_seq.len() > MAX_WAL_TABLETS
        {
            return Err(ContractError::InvalidArgument(
                "invalid closed WAL span for V2",
            ));
        }
        previous_segment = seq;
        raw.clear();
        put_uvarint(&mut raw, seq);
        put_uvarint(&mut raw, segment.max_node_lsn);
        put_uvarint(&mut raw, segment.span.per_tablet_max_seq.len() as u64);
        for (&id, &seq) in &segment.span.per_tablet_max_seq {
            put_uvarint(&mut raw, id.0);
            put_uvarint(&mut raw, seq.0);
        }
        output.frame(&raw)?;
    }

    for tablet in &snapshot.tablets {
        let tid = tablet.fence.tablet_id;
        validate_fence_state_bounds(&tablet.fence)?;
        validate_coverage_manifest_bounds(&tablet.coverage)?;
        let mut raw = Vec::new();
        put_uvarint(&mut raw, u64::from(tablet.scope_group.0));
        encode_fence_state(&mut raw, &tablet.fence);
        encode_coverage_manifest(&mut raw, &tablet.coverage);
        put_uvarint(&mut raw, tablet.retry_ledger_entries.len() as u64);
        put_uvarint(&mut raw, tablet.l0_parts.len() as u64);
        put_uvarint(&mut raw, tablet.l1_parts.len() as u64);
        if raw.len() > MAX_DECOMPRESSED_META_BYTES {
            return Err(ContractError::InvalidArgument(
                "V2 tablet metadata frame exceeds 64 MiB limit",
            ));
        }
        output.frame(&raw)?;
        drop(raw);
        write_records(&mut output, &tablet.retry_ledger_entries, encode_retry)?;
        let mut previous = 0;
        write_records(&mut output, &tablet.l0_parts, |out, part| {
            check_part_id(part.part_id, &mut previous, snapshot.next_part_id)?;
            if part.tablet_id != tid {
                return Err(corrupt("V2 L0 part belongs to a different tablet"));
            }
            put_uvarint(out, part.part_id);
            Ok(())
        })?;
        previous = 0;
        write_records(&mut output, &tablet.l1_parts, |out, part| {
            check_part_id(part.part_id, &mut previous, snapshot.next_part_id)?;
            if part.tablet_id != tid {
                return Err(corrupt("V2 L1 part belongs to a different tablet"));
            }
            put_uvarint(out, part.part_id);
            put_uvarint(out, u64::from(part.scope_id.0));
            Ok(())
        })?;
    }
    output.finish()
}

fn check_part_id(id: u64, previous: &mut u64, next: u64) -> Result<()> {
    if id <= *previous || id >= next {
        return Err(corrupt(
            "V2 part ID out of order or outside allocator range",
        ));
    }
    *previous = id;
    Ok(())
}

fn open_part<F: Fs>(
    fs: &F,
    dir: &Path,
    name: String,
    footer_len: usize,
    max_index: usize,
) -> Result<F::File> {
    let path = dir.join(name);
    let file = fs.open(&path, Open::READ).map_err(|e| {
        ContractError::StorageIo(format!("open referenced part {}: {e}", path.display()))
    })?;
    let len = file
        .metadata()
        .map_err(|e| {
            ContractError::StorageIo(format!("stat referenced part {}: {e}", path.display()))
        })?
        .len;
    let footer_offset = len
        .checked_sub(footer_len as u64)
        .ok_or(corrupt("V2 referenced part footer missing"))?;
    // Both existing footers start with offset:u64 and length:u32. Bound the
    // allocation before handing the file to its full checked reader.
    let mut span = [0; 12];
    read_exact_at(&file, &mut span, footer_offset).map_err(|e| {
        ContractError::StorageIo(format!(
            "read referenced part footer {}: {e}",
            path.display()
        ))
    })?;
    let mut reader = Reader::new(&span);
    let offset = reader
        .u64_le()
        .map_err(|_| corrupt("V2 part index offset"))?;
    let index_len = reader
        .u32_le()
        .map_err(|_| corrupt("V2 part index length"))? as usize;
    if index_len == 0
        || index_len > max_index
        || offset.checked_add(index_len as u64) != Some(footer_offset)
    {
        return Err(corrupt("V2 referenced part index span out of bounds"));
    }
    Ok(file)
}

fn read_tablet<F: Fs>(
    fs: &F,
    dir: &Path,
    input: &mut BlockReader<F::File>,
    next_part_id: u64,
    visit: &mut dyn FnMut(&SeriesTimeIndex),
) -> Result<TabletManifestEntry> {
    let raw = input.required(MAX_DECOMPRESSED_META_BYTES)?;
    let mut r = Reader::new(&raw);
    let group = u32::try_from(varint(&mut r, "catalog scope group")?)
        .map_err(|_| corrupt("catalog scope group overflow"))?;
    let fence = decode_fence_state(&mut r)?;
    let coverage = decode_coverage_manifest(&mut r)?;
    let retry_count = count(&mut r, usize::MAX, "catalog retry count")?;
    let l0_count = count(&mut r, usize::MAX, "catalog L0 count")?;
    let l1_count = count(&mut r, usize::MAX, "catalog L1 count")?;
    end(&r)?;
    drop(raw);
    let mut retry_ledger_entries = Vec::new();
    read_records(input, retry_count, |r| {
        retry_ledger_entries.push(decode_retry(r)?);
        Ok(())
    })?;
    let tid = fence.tablet_id;
    let mut l0_parts = Vec::new();
    let mut previous = 0;
    read_records(input, l0_count, |r| {
        let id = varint(r, "catalog L0 part ID")?;
        check_part_id(id, &mut previous, next_part_id)?;
        let part = L0PartReader::open(open_part(
            fs,
            dir,
            l0_part_filename(id),
            L0_FOOTER_LEN,
            MAX_L0_DIR_BYTES,
        )?)?;
        if part.part_id() != id || part.tablet_id() != tid {
            return Err(corrupt("V2 L0 part reference mismatch"));
        }
        if part
            .section_summaries()
            .iter()
            .any(|section| section.index_len > MAX_FRAME_BYTES as u64)
        {
            return Err(corrupt("V2 L0 section index exceeds the framed size limit"));
        }
        let meta = part.read_full_meta()?;
        for section in &meta.sections {
            visit(&section.series_time_bounds);
        }
        l0_parts.push(meta);
        Ok(())
    })?;
    let mut l1_parts = Vec::new();
    previous = 0;
    read_records(input, l1_count, |r| {
        let id = varint(r, "catalog L1 part ID")?;
        let scope = decode_scope(r)?;
        check_part_id(id, &mut previous, next_part_id)?;
        let part = L1PartReader::open(open_part(
            fs,
            dir,
            l1_part_filename(id),
            L1_FOOTER_LEN,
            MAX_FRAME_BYTES,
        )?)?;
        let (mut meta, _, _, _) = part.into_parts();
        if meta.part_id != id || meta.tablet_id != tid || meta.scope_id != scope {
            return Err(corrupt("V2 L1 part reference mismatch"));
        }
        meta.series_bitmap.share_index(&meta.series_time_bounds)?;
        visit(&meta.series_time_bounds);
        l1_parts.push(meta);
        Ok(())
    })?;
    Ok(TabletManifestEntry {
        scope_group: ScopeGroupId(group),
        fence,
        coverage,
        series_defs: Vec::new(),
        retry_ledger_entries,
        l0_parts,
        l1_parts,
    })
}

pub(super) fn read<F: Fs>(
    fs: &F,
    dir: &Path,
    reference: FileRef,
    manifest_seq: u64,
    manifest_node_lsn: u64,
    visit: &mut dyn FnMut(&SeriesTimeIndex),
) -> Result<NodeManifestSnapshot> {
    let mut input = super::files::PackReaders::new(fs, dir).open(reference, KEY)?;
    let raw = input.required(50)?;
    let mut r = Reader::new(&raw);
    let next_part_id = varint(&mut r, "catalog next part ID")?;
    let active_wal_segment_seq = varint(&mut r, "catalog active WAL segment")?;
    let saved_at_millis = varint(&mut r, "catalog saved_at_millis")?;
    let wal_count = count(&mut r, usize::MAX, "catalog closed WAL count")?;
    let tablet_count = count(&mut r, MAX_TABLETS, "catalog tablet count")?;
    end(&r)?;
    if next_part_id == 0 || active_wal_segment_seq == 0 {
        return Err(corrupt("invalid V2 part or WAL allocator"));
    }

    let mut closed_wal_segments = Vec::new();
    let mut previous = 0;
    for _ in 0..wal_count {
        let raw = input.required(MAX_WAL_FRAME)?;
        let mut r = Reader::new(&raw);
        let segment_seq = varint(&mut r, "catalog WAL segment_seq")?;
        let max_node_lsn = varint(&mut r, "catalog WAL max_node_lsn")?;
        let tablets = count(&mut r, MAX_WAL_TABLETS, "catalog WAL tablet count")?;
        if segment_seq <= previous || segment_seq >= active_wal_segment_seq {
            return Err(corrupt("V2 closed WAL segment order"));
        }
        previous = segment_seq;
        let mut per_tablet_max_seq = BTreeMap::new();
        for _ in 0..tablets {
            let tablet = TabletId(varint(&mut r, "catalog WAL tablet_id")?);
            let seq = TabletSeq(varint(&mut r, "catalog WAL tablet_seq")?);
            if per_tablet_max_seq.insert(tablet, seq).is_some() {
                return Err(corrupt("duplicate V2 WAL span tablet"));
            }
        }
        end(&r)?;
        closed_wal_segments.push(ClosedWalSegmentMeta {
            span: WalSegmentSpan {
                segment_seq,
                per_tablet_max_seq,
            },
            max_node_lsn,
        });
    }

    let mut tablets = Vec::new();
    for _ in 0..tablet_count {
        tablets.push(read_tablet(fs, dir, &mut input, next_part_id, visit)?);
    }
    input.finish()?;
    let snapshot = NodeManifestSnapshot {
        manifest_seq,
        manifest_node_lsn,
        next_part_id,
        active_wal_segment_seq,
        saved_at_millis,
        closed_wal_segments,
        tablets,
    };
    tablet_slots(&snapshot).map_err(|_| corrupt("invalid V2 tablet directory"))?;
    Ok(snapshot)
}

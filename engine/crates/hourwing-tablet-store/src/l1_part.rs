// SPDX-License-Identifier: Apache-2.0
//! Disk-backed `HWPART01` L1+ single-scope immutable part writer and reader with O(1) whole-part
//! visibility fast path and Spec §5.4 intra-part `[min_ts, max_ts]` series pruning.
//!
//! Binary file layout:
//! ```text
//! [Data Pages]               0               .. pages_end
//! [Exemplar Block]           exemplar_offset .. meta_offset
//! [Zstd Part Meta & Index]   meta_offset     .. meta_offset + meta_len
//! [32B Footer]               file_size-32    .. file_size
//!   0..8:   meta_offset: u64 LE
//!   8..12:  meta_len: u32 LE
//!   12..16: meta_crc32c: u32 LE
//!   16..24: PART_MAGIC = b"HWPART01"
//!   24..28: reserved = 0u32 LE
//!   28..32: footer_crc32c = crc32c(0..28): u32 LE
//! ```

pub mod cold;
pub mod tiered_read;

use crate::codec::{
    append_framed_block, build_encoded_sample_section_slice, compact_exemplar_versions,
    decode_exemplar_block_visit, decode_origin_seq, decode_page_index, decode_part_series_index,
    decode_samples_page, decompress_framed_block, encode_exemplar_block, encode_origin_seq,
    encode_series_bitmap, encode_series_time_bounds_iter, part_metadata_buffer, sample_buffer,
    upsert_lww, PageIndexEntry, SamplePageScratch,
};
use crate::l0_part::{WindowQueryError, WindowQueryOutcome};
use hourwing_encoding::varint::{put_uvarint, put_varint, Reader};
use hourwing_faultfs::{read_exact_at, write_all_at, File, Fs, Open};
use hourwing_tablet_contract::coverage::TimeRange;
use hourwing_tablet_contract::engine::{TimedExemplar, TimedSample};
use hourwing_tablet_contract::error::{ContractError, Result};
use hourwing_tablet_contract::format::PART_MAGIC;
use hourwing_tablet_contract::ids::{ReadWatermark, ScopeId, SeriesId, TabletId};
use hourwing_tablet_contract::parts::{
    origin_bounds_fully_visible, SeriesIdBitmap, SingleScopePartMeta,
};
use std::collections::BTreeMap;
use std::path::Path;
use xxhash_rust::xxh3::xxh3_64_with_seed;

/// Fixed byte length of the `HWPART01` trailing footer.
pub const L1_FOOTER_LEN: usize = 32;
/// Version 3: columnar sample pages + optional exemplar block.
const L1_FORMAT_VERSION: u32 = 3;
/// Legacy Version 2: columnar sample pages without exemplar fields.
const L1_FORMAT_VERSION_V2: u32 = 2;
const HASH_SPLIT_SEED: u64 = 0x4857_5350_4c49_5431; // "HWSPLIT1"

/// Deterministic `SeriesId -> shard_idx` mapping in `0..(1 << fanout_pow2)` for oversized `2^k` hash splits (§5.3).
#[inline]
pub fn hash_shard_for_series(series_id: SeriesId, fanout_pow2: u8) -> u16 {
    if fanout_pow2 == 0 {
        return 0;
    }
    let h = xxh3_64_with_seed(&series_id.0.to_le_bytes(), HASH_SPLIT_SEED);
    let mask = (1u64 << fanout_pow2) - 1;
    (h & mask) as u16
}

/// Parameters for building an `HWPART01` single-scope part.
#[derive(Clone, Copy, Debug)]
pub struct L1PartBuildParams {
    pub part_id: u64,
    pub level: u8,
    pub tablet_id: TabletId,
    pub scope_id: ScopeId,
    pub hash_shard: (u16, u8),
    pub zstd_level: i32,
}

/// Encodes a single-scope `HWPART01` part into memory bytes and returns `(bytes, SingleScopePartMeta)`.
pub fn encode_l1_part_bytes(
    params: L1PartBuildParams,
    samples: Vec<TimedSample>,
) -> Result<(Vec<u8>, SingleScopePartMeta)> {
    encode_l1_rows_with_exemplars(params, L1Rows::Owned(samples), Vec::new())
}

/// Encodes a single-scope `HWPART01` part carrying samples and/or exemplars.
pub fn encode_l1_part_bytes_with_exemplars(
    params: L1PartBuildParams,
    samples: Vec<TimedSample>,
    exemplars: Vec<TimedExemplar>,
) -> Result<(Vec<u8>, SingleScopePartMeta)> {
    encode_l1_rows_with_exemplars(params, L1Rows::Owned(samples), exemplars)
}

/// Keep the ordinary encoder's early release of the input vector. Only a
/// split scope needs to lend a window while retaining the other rows.
pub(crate) enum L1Rows<'a> {
    Owned(Vec<TimedSample>),
    Window(&'a mut [TimedSample]),
}

impl From<Vec<TimedSample>> for L1Rows<'_> {
    fn from(rows: Vec<TimedSample>) -> Self {
        Self::Owned(rows)
    }
}

#[allow(dead_code)]
pub(crate) fn encode_l1_rows(
    params: L1PartBuildParams,
    rows: L1Rows<'_>,
) -> Result<(Vec<u8>, SingleScopePartMeta)> {
    encode_l1_rows_with_exemplars(params, rows, Vec::new())
}

pub(crate) fn encode_l1_rows_with_exemplars(
    params: L1PartBuildParams,
    mut rows: L1Rows<'_>,
    exemplars: Vec<TimedExemplar>,
) -> Result<(Vec<u8>, SingleScopePartMeta)> {
    let samples: &mut [TimedSample] = match &mut rows {
        L1Rows::Owned(v) => v,
        L1Rows::Window(slice) => slice,
    };
    if params.level == 0 {
        return Err(ContractError::CrossScopePartViolation(
            "HWPART01 L1+ part requires level >= 1",
        ));
    }
    if !params.tablet_id.is_valid() {
        return Err(ContractError::InvalidArgument("tablet_id must be >= 1"));
    }
    let (shard_idx, fanout_pow2) = params.hash_shard;
    if fanout_pow2 >= 16 || shard_idx >= (1u16 << fanout_pow2) {
        return Err(ContractError::InvalidArgument("invalid hash_shard tuple"));
    }
    let exemplars = compact_exemplar_versions(exemplars);
    if samples.is_empty() && exemplars.is_empty() {
        return Err(ContractError::InvalidArgument(
            "HWPART01 part requires at least one sample or exemplar",
        ));
    }
    if fanout_pow2 > 0 {
        for s in samples.iter() {
            if hash_shard_for_series(s.series_id, fanout_pow2) != shard_idx {
                return Err(ContractError::InvalidArgument(
                    "sample SeriesId does not belong to target hash_shard",
                ));
            }
        }
        for ex in &exemplars {
            if hash_shard_for_series(ex.series_id, fanout_pow2) != shard_idx {
                return Err(ContractError::InvalidArgument(
                    "exemplar SeriesId does not belong to target hash_shard",
                ));
            }
        }
    }

    let exemplar_count = exemplars.len() as u64;
    let (mut file_bytes, page_entries, mut meta) = if !samples.is_empty() {
        let encoded = build_encoded_sample_section_slice(samples, params.zstd_level, Vec::new())?;
        drop(rows);
        let mut min_ts = encoded.time_range.min_ts;
        let mut max_ts = encoded.time_range.max_ts;
        let mut min_origin = encoded.min_origin;
        let mut max_origin = encoded.max_origin;
        for ex in &exemplars {
            min_ts = min_ts.min(ex.timestamp_ms);
            max_ts = max_ts.max(ex.timestamp_ms);
            min_origin = min_origin.min(ex.origin);
            max_origin = max_origin.max(ex.origin);
        }
        let time_window = TimeRange::inclusive(min_ts, max_ts)?;
        let meta = SingleScopePartMeta {
            part_id: params.part_id,
            level: params.level,
            tablet_id: params.tablet_id,
            scope_id: params.scope_id,
            magic: *PART_MAGIC,
            time_window,
            hash_shard: params.hash_shard,
            series_bitmap: encoded.series_bitmap,
            series_time_bounds: encoded.series_time_bounds.into(),
            sample_count: encoded.sample_count,
            exemplar_count,
            min_origin,
            max_origin,
        };
        (encoded.page_bytes, encoded.page_entries, meta)
    } else {
        drop(rows);
        let mut min_ts = i64::MAX;
        let mut max_ts = i64::MIN;
        let mut min_origin = exemplars[0].origin;
        let mut max_origin = exemplars[0].origin;
        for ex in &exemplars {
            min_ts = min_ts.min(ex.timestamp_ms);
            max_ts = max_ts.max(ex.timestamp_ms);
            min_origin = min_origin.min(ex.origin);
            max_origin = max_origin.max(ex.origin);
        }
        let time_window = TimeRange::inclusive(min_ts, max_ts)?;
        let meta = SingleScopePartMeta {
            part_id: params.part_id,
            level: params.level,
            tablet_id: params.tablet_id,
            scope_id: params.scope_id,
            magic: *PART_MAGIC,
            time_window,
            hash_shard: params.hash_shard,
            series_bitmap: SeriesIdBitmap::new(),
            series_time_bounds: Vec::new().into(),
            sample_count: 0,
            exemplar_count,
            min_origin,
            max_origin,
        };
        (Vec::new(), Vec::new(), meta)
    };
    meta.validate()?;
    let exemplar_offset = file_bytes.len() as u64;
    if !exemplars.is_empty() {
        encode_exemplar_block(&mut file_bytes, &exemplars, params.zstd_level)?;
    }
    let exemplar_len = file_bytes.len() as u64 - exemplar_offset;
    append_l1_index(
        &mut file_bytes,
        &mut meta,
        &page_entries,
        exemplar_offset,
        exemplar_len,
        params.zstd_level,
    )?;
    Ok((file_bytes, meta))
}

fn append_l1_index(
    file_bytes: &mut Vec<u8>,
    meta: &mut SingleScopePartMeta,
    pages: &[PageIndexEntry],
    exemplar_offset: u64,
    exemplar_len: u64,
    zstd_level: i32,
) -> Result<()> {
    let mut raw_meta = Vec::new();
    raw_meta.extend_from_slice(&L1_FORMAT_VERSION.to_le_bytes());
    put_uvarint(&mut raw_meta, meta.part_id);
    raw_meta.push(meta.level);
    put_uvarint(&mut raw_meta, meta.tablet_id.0);
    put_uvarint(&mut raw_meta, u64::from(meta.scope_id.0));
    raw_meta.extend_from_slice(&meta.hash_shard.0.to_le_bytes());
    raw_meta.push(meta.hash_shard.1);
    put_varint(&mut raw_meta, meta.time_window.min_ts);
    put_varint(&mut raw_meta, meta.time_window.max_ts);
    put_uvarint(&mut raw_meta, meta.sample_count);
    put_uvarint(&mut raw_meta, exemplar_offset);
    put_uvarint(&mut raw_meta, exemplar_len);
    put_uvarint(&mut raw_meta, meta.exemplar_count);
    encode_origin_seq(&mut raw_meta, meta.min_origin);
    encode_origin_seq(&mut raw_meta, meta.max_origin);
    encode_series_bitmap(&mut raw_meta, &meta.series_bitmap)?;
    meta.series_bitmap.share_index(&meta.series_time_bounds)?;
    encode_series_time_bounds_iter(
        &mut raw_meta,
        meta.time_window.min_ts,
        meta.series_time_bounds.iter(),
    )?;
    put_uvarint(&mut raw_meta, pages.len() as u64);
    for p in pages {
        p.encode(&mut raw_meta);
    }

    let meta_offset = file_bytes.len();
    append_framed_block(file_bytes, &raw_meta, zstd_level, L1_FOOTER_LEN)?;
    let meta_len = u32::try_from(file_bytes.len() - meta_offset)
        .map_err(|_| ContractError::InvalidArgument("L1 meta block exceeds u32"))?;
    let meta_crc = crc32c::crc32c(&file_bytes[meta_offset..]);

    let mut footer = [0u8; L1_FOOTER_LEN];
    footer[0..8].copy_from_slice(&(meta_offset as u64).to_le_bytes());
    footer[8..12].copy_from_slice(&meta_len.to_le_bytes());
    footer[12..16].copy_from_slice(&meta_crc.to_le_bytes());
    footer[16..24].copy_from_slice(PART_MAGIC);
    footer[24..28].copy_from_slice(&0u32.to_le_bytes());
    let footer_crc = crc32c::crc32c(&footer[0..28]);
    footer[28..32].copy_from_slice(&footer_crc.to_le_bytes());
    file_bytes.extend_from_slice(&footer);
    Ok(())
}

/// Writes and durably `sync_all`s a new `HWPART01` L1+ single-scope part file at `path`.
pub fn write_l1_part_file<F: Fs>(
    fs: &F,
    path: &Path,
    params: L1PartBuildParams,
    samples: Vec<TimedSample>,
) -> Result<SingleScopePartMeta> {
    write_l1_rows_with_exemplars(fs, path, params, L1Rows::Owned(samples), Vec::new())
}

/// Writes and durably `sync_all`s a new `HWPART01` L1+ single-scope part file carrying samples and/or exemplars.
pub fn write_l1_part_file_with_exemplars<F: Fs>(
    fs: &F,
    path: &Path,
    params: L1PartBuildParams,
    samples: Vec<TimedSample>,
    exemplars: Vec<TimedExemplar>,
) -> Result<SingleScopePartMeta> {
    write_l1_rows_with_exemplars(fs, path, params, L1Rows::Owned(samples), exemplars)
}

#[allow(dead_code)]
pub(crate) fn write_l1_rows<F: Fs>(
    fs: &F,
    path: &Path,
    params: L1PartBuildParams,
    rows: L1Rows<'_>,
) -> Result<SingleScopePartMeta> {
    write_l1_rows_with_exemplars(fs, path, params, rows, Vec::new())
}

pub(crate) fn write_l1_rows_with_exemplars<F: Fs>(
    fs: &F,
    path: &Path,
    params: L1PartBuildParams,
    rows: L1Rows<'_>,
    exemplars: Vec<TimedExemplar>,
) -> Result<SingleScopePartMeta> {
    let (bytes, meta) = encode_l1_rows_with_exemplars(params, rows, exemplars)?;
    let file = fs
        .open(path, Open::NEW)
        .map_err(|e| ContractError::StorageIo(format!("open L1 part {}: {e}", path.display())))?;
    write_all_at(&file, &bytes, 0)
        .map_err(|e| ContractError::StorageIo(format!("write L1 part {}: {e}", path.display())))?;
    file.sync_all()
        .map_err(|e| ContractError::StorageIo(format!("sync L1 part {}: {e}", path.display())))?;
    Ok(meta)
}

/// Reader for an immutable `HWPART01` L1+ single-scope part file.
pub struct L1PartReader<Fl: File> {
    file: Fl,
    file_size: u64,
    pages_end: u64,
    exemplar_offset: u64,
    exemplar_len: u64,
    meta: SingleScopePartMeta,
    pages: Vec<PageIndexEntry>,
}

impl<Fl: File> L1PartReader<Fl> {
    pub fn open(file: Fl) -> Result<Self> {
        let file_size = file
            .metadata()
            .map_err(|e| ContractError::StorageIo(format!("stat L1 part: {e}")))?
            .len;
        if file_size < L1_FOOTER_LEN as u64 {
            return Err(ContractError::CorruptFormat(
                "L1 part shorter than 32B footer",
            ));
        }

        let mut footer = [0u8; L1_FOOTER_LEN];
        read_exact_at(&file, &mut footer, file_size - L1_FOOTER_LEN as u64)
            .map_err(|e| ContractError::StorageIo(format!("read L1 footer: {e}")))?;

        if &footer[16..24] != PART_MAGIC {
            return Err(ContractError::CorruptFormat("L1 footer magic != HWPART01"));
        }
        if footer[24..28] != [0u8; 4] {
            return Err(ContractError::CorruptFormat(
                "non-zero reserved bytes in L1 footer",
            ));
        }
        let expected_footer_crc =
            u32::from_le_bytes([footer[28], footer[29], footer[30], footer[31]]);
        if crc32c::crc32c(&footer[0..28]) != expected_footer_crc {
            return Err(ContractError::CorruptFormat("L1 footer CRC32C mismatch"));
        }

        let meta_offset = u64::from_le_bytes([
            footer[0], footer[1], footer[2], footer[3], footer[4], footer[5], footer[6], footer[7],
        ]);
        let meta_len = u32::from_le_bytes([footer[8], footer[9], footer[10], footer[11]]) as usize;
        let expected_meta_crc =
            u32::from_le_bytes([footer[12], footer[13], footer[14], footer[15]]);

        if meta_offset.checked_add(meta_len as u64) != file_size.checked_sub(L1_FOOTER_LEN as u64) {
            return Err(ContractError::CorruptFormat(
                "L1 meta offset/len out of range",
            ));
        }

        let mut framed_meta = part_metadata_buffer(meta_len)?;
        read_exact_at(&file, &mut framed_meta, meta_offset)
            .map_err(|e| ContractError::StorageIo(format!("read L1 meta: {e}")))?;
        if crc32c::crc32c(&framed_meta) != expected_meta_crc {
            return Err(ContractError::CorruptFormat(
                "L1 meta outer CRC32C mismatch",
            ));
        }

        let raw_meta = decompress_framed_block(&framed_meta)?;
        let mut r = Reader::new(&raw_meta);
        let version = r
            .u32_le()
            .map_err(|_| ContractError::CorruptFormat("L1 meta version"))?;
        if version != L1_FORMAT_VERSION && version != L1_FORMAT_VERSION_V2 {
            return Err(ContractError::UnsupportedFormat {
                format: "HWPART01 L1 part format_version",
                found: version,
            });
        }
        let part_id = r
            .uvarint()
            .map_err(|_| ContractError::CorruptFormat("L1 part_id"))?;
        let level = r
            .u8()
            .map_err(|_| ContractError::CorruptFormat("L1 level"))?;
        let tablet_id = TabletId(
            r.uvarint()
                .map_err(|_| ContractError::CorruptFormat("L1 tablet_id"))?,
        );
        let scope_raw = u32::try_from(
            r.uvarint()
                .map_err(|_| ContractError::CorruptFormat("L1 scope_id"))?,
        )
        .map_err(|_| ContractError::CorruptFormat("L1 scope_id overflow"))?;
        let shard_idx_bytes = r
            .bytes(2)
            .map_err(|_| ContractError::CorruptFormat("L1 shard_idx"))?;
        let shard_idx = u16::from_le_bytes([shard_idx_bytes[0], shard_idx_bytes[1]]);
        let fanout_pow2 = r
            .u8()
            .map_err(|_| ContractError::CorruptFormat("L1 fanout_pow2"))?;
        let min_ts = r
            .varint()
            .map_err(|_| ContractError::CorruptFormat("L1 min_ts"))?;
        let max_ts = r
            .varint()
            .map_err(|_| ContractError::CorruptFormat("L1 max_ts"))?;
        let time_window = TimeRange::inclusive(min_ts, max_ts)?;
        let sample_count = r
            .uvarint()
            .map_err(|_| ContractError::CorruptFormat("L1 sample_count"))?;
        let (exemplar_offset, exemplar_len, exemplar_count) = if version >= L1_FORMAT_VERSION {
            let eo = r
                .uvarint()
                .map_err(|_| ContractError::CorruptFormat("L1 exemplar_offset"))?;
            let el = r
                .uvarint()
                .map_err(|_| ContractError::CorruptFormat("L1 exemplar_len"))?;
            let ec = r
                .uvarint()
                .map_err(|_| ContractError::CorruptFormat("L1 exemplar_count"))?;
            (eo, el, ec)
        } else {
            (meta_offset, 0, 0)
        };
        if sample_count == 0 && exemplar_count == 0 {
            return Err(ContractError::CorruptFormat(
                "L1 sample_count and exemplar_count are both 0",
            ));
        }
        if (exemplar_count == 0) != (exemplar_len == 0) {
            return Err(ContractError::CorruptFormat(
                "L1 exemplar_count and exemplar_len disagree",
            ));
        }
        if exemplar_offset.checked_add(exemplar_len) != Some(meta_offset) {
            return Err(ContractError::CorruptFormat(
                "L1 exemplar span must end at meta_offset",
            ));
        }
        let pages_end = exemplar_offset;
        if sample_count == 0 && pages_end != 0 {
            return Err(ContractError::CorruptFormat(
                "exemplar-only L1 part has non-empty sample page region",
            ));
        }
        let min_origin = decode_origin_seq(&mut r)?;
        let max_origin = decode_origin_seq(&mut r)?;
        let has_exemplars = exemplar_count > 0;
        let (series_bitmap, series_time_bounds) = decode_part_series_index(
            &mut r,
            time_window.min_ts,
            sample_count == 0 && has_exemplars,
        )?;
        if fanout_pow2 >= 16
            || (fanout_pow2 != 0
                && series_time_bounds
                    .iter()
                    .any(|b| hash_shard_for_series(b.series_id, fanout_pow2) != shard_idx))
        {
            return Err(ContractError::CorruptFormat("L1 series outside hash shard"));
        }

        let pages = decode_page_index(
            &mut r,
            pages_end,
            &series_time_bounds,
            time_window,
            sample_count,
            min_origin,
            max_origin,
            has_exemplars,
        )?;
        if !r.is_empty() {
            return Err(ContractError::CorruptFormat("trailing bytes in L1 meta"));
        }

        let meta = SingleScopePartMeta {
            part_id,
            level,
            tablet_id,
            scope_id: ScopeId(scope_raw),
            magic: *PART_MAGIC,
            time_window,
            hash_shard: (shard_idx, fanout_pow2),
            series_bitmap,
            series_time_bounds: series_time_bounds.into(),
            sample_count,
            exemplar_count,
            min_origin,
            max_origin,
        };
        meta.validate()?;

        Ok(Self {
            file,
            file_size,
            pages_end,
            exemplar_offset,
            exemplar_len,
            meta,
            pages,
        })
    }

    #[inline]
    pub const fn meta(&self) -> &SingleScopePartMeta {
        &self.meta
    }

    pub(crate) fn verify_v1_meta(&self, expected: &SingleScopePartMeta) -> Result<()> {
        let mut disk = self.meta.clone();
        // Both decoders verified the IDs. Comparing the full bounds once
        // also compares the IDs, without faulting in a paged V1 index twice.
        if expected
            .series_bitmap
            .shares_index(&expected.series_time_bounds)
        {
            disk.series_bitmap = expected.series_bitmap.clone();
        }
        if &disk != expected {
            return Err(ContractError::CorruptFormat("V1 L1 metadata mismatch"));
        }
        Ok(())
    }

    #[inline]
    pub const fn file_size(&self) -> u64 {
        self.file_size
    }

    #[inline]
    pub fn pages(&self) -> &[PageIndexEntry] {
        &self.pages
    }

    /// Consumes the reader into its metadata, page index, the end of its pages and its file.
    pub fn into_parts(self) -> (SingleScopePartMeta, Vec<PageIndexEntry>, u64, Fl) {
        (self.meta, self.pages, self.pages_end, self.file)
    }

    /// O(1) hash-shard check: returns `false` immediately if `series_id` cannot reside in this hash-split shard.
    #[inline]
    pub fn may_contain_series_shard(&self, series_id: SeriesId) -> bool {
        let (idx, pow2) = self.meta.hash_shard;
        pow2 == 0 || hash_shard_for_series(series_id, pow2) == idx
    }

    pub(crate) fn read_page(
        &self,
        page: &PageIndexEntry,
        scratch: &mut Vec<u8>,
    ) -> Result<Vec<TimedSample>> {
        self.read_page_frame(page, scratch)?;
        decode_samples_page(page, scratch)
    }

    fn read_page_frame(&self, page: &PageIndexEntry, scratch: &mut Vec<u8>) -> Result<()> {
        let end = page
            .rel_offset
            .checked_add(u64::from(page.byte_len))
            .ok_or(ContractError::CorruptFormat("L1 page read overflow"))?;
        if end > self.pages_end {
            return Err(ContractError::CorruptFormat("L1 page read out of bounds"));
        }
        scratch.resize(page.byte_len as usize, 0);
        read_exact_at(&self.file, scratch, page.rel_offset)
            .map_err(|e| ContractError::StorageIo(format!("read L1 data page: {e}")))
    }

    /// Reads and verifies ALL samples stored in this L1+ part (used during compaction / hash-splitting).
    pub fn read_all_samples(&self) -> Result<Vec<TimedSample>> {
        let mut out = sample_buffer(std::iter::once(self.meta.sample_count))?;
        self.read_all_samples_into(&mut out, &mut SamplePageScratch::default())?;
        Ok(out)
    }

    pub(crate) fn read_all_samples_into(
        &self,
        out: &mut Vec<TimedSample>,
        scratch: &mut SamplePageScratch,
    ) -> Result<()> {
        if self.meta.sample_count == 0 {
            return Ok(());
        }
        scratch.append_pages(
            &self.pages,
            self.meta.sample_count,
            "L1 decoded sample_count mismatches metadata",
            out,
            |page, frame| self.read_page_frame(page, frame),
        )
    }

    /// Reads and verifies ALL exemplars stored in this L1+ part.
    pub fn read_all_exemplars(&self) -> Result<Vec<TimedExemplar>> {
        let mut out = Vec::new();
        self.visit_exemplars(|ex| {
            out.push(ex);
            Ok(())
        })?;
        Ok(out)
    }

    /// Visits every [`TimedExemplar`] stored in this L1+ part, validating time, origin, and shard bounds.
    pub fn visit_exemplars(
        &self,
        mut on_exemplar: impl FnMut(TimedExemplar) -> Result<()>,
    ) -> Result<()> {
        if self.meta.exemplar_count == 0 {
            return Ok(());
        }
        let len = usize::try_from(self.exemplar_len)
            .map_err(|_| ContractError::CorruptFormat("L1 exemplar_len overflow"))?;
        let mut buf = part_metadata_buffer(len)?;
        read_exact_at(&self.file, &mut buf, self.exemplar_offset)
            .map_err(|e| ContractError::StorageIo(format!("read L1 exemplar block: {e}")))?;
        let (shard_idx, fanout_pow2) = self.meta.hash_shard;
        decode_exemplar_block_visit(&buf, self.meta.exemplar_count, |ex| {
            if ex.timestamp_ms < self.meta.time_window.min_ts
                || ex.timestamp_ms > self.meta.time_window.max_ts
                || ex.origin < self.meta.min_origin
                || ex.origin > self.meta.max_origin
            {
                return Err(ContractError::CorruptFormat(
                    "L1 exemplar outside part bounds",
                ));
            }
            if fanout_pow2 > 0 && hash_shard_for_series(ex.series_id, fanout_pow2) != shard_idx {
                return Err(ContractError::CorruptFormat(
                    "L1 exemplar outside hash shard",
                ));
            }
            on_exemplar(ex)
        })
    }

    /// Queries a single `(series_id, range)` at `watermark`, using O(1) hash-shard + bitmap + `[min_ts, max_ts]`
    /// pruning and Contract Item 2 O(1) whole-part visibility fast path (`is_fully_visible_at`).
    pub fn query_series(
        &self,
        series_id: SeriesId,
        watermark: ReadWatermark,
        range: TimeRange,
    ) -> Result<Vec<TimedSample>> {
        if !self.may_contain_series_shard(series_id) {
            return Ok(Vec::new());
        }
        if self.meta.time_window.intersect(range).is_none() {
            return Ok(Vec::new());
        }
        if !self.meta.series_bitmap.contains(series_id) {
            return Ok(Vec::new());
        }
        if let Some(bounds) = self.meta.series_time_bounds.view().lookup(series_id) {
            if bounds.intersect(range).is_none() {
                return Ok(Vec::new());
            }
        }

        let whole_part_visible = self.meta.is_fully_visible_at(watermark);
        let mut lww: BTreeMap<(SeriesId, i64), TimedSample> = BTreeMap::new();
        let mut scratch = Vec::new();

        for page in &self.pages {
            if !page.contains_sid(series_id) || !page.overlaps_time(range) {
                continue;
            }
            let page_visible = whole_part_visible
                || origin_bounds_fully_visible(page.min_origin, page.max_origin, watermark);
            let rows = self.read_page(page, &mut scratch)?;
            for s in rows {
                if s.series_id == series_id
                    && s.timestamp_ms >= range.min_ts
                    && s.timestamp_ms <= range.max_ts
                    && (page_visible || s.origin.is_visible_at(watermark))
                {
                    upsert_lww(&mut lww, s);
                }
            }
        }

        Ok(lww.into_values().collect())
    }

    /// Executes a Spec §5.4 / V2 window-pruned query on this part:
    /// - Filters candidate series strictly by intra-part `[min_ts, max_ts]` overlap with `query_window`,
    /// - Takes O(1) whole-part visibility fast path when `meta.is_fully_visible_at(watermark)` holds,
    /// - Counts ONLY series that actually have visible samples in `query_window` against `max_series_quota`.
    pub fn query_window(
        &self,
        watermark: ReadWatermark,
        query_window: TimeRange,
        max_series_quota: usize,
    ) -> std::result::Result<WindowQueryOutcome, WindowQueryError> {
        if self.meta.time_window.intersect(query_window).is_none() {
            return Ok(WindowQueryOutcome {
                active_series_in_window: 0,
                touched_parts: 0,
                decoded_pages: 0,
                series_samples: BTreeMap::new(),
            });
        }

        let candidate_sids: Vec<SeriesId> = self
            .meta
            .series_time_bounds
            .iter()
            .filter(|b| b.time_range.intersect(query_window).is_some())
            .map(|b| b.series_id)
            .collect();

        if candidate_sids.is_empty() {
            return Ok(WindowQueryOutcome {
                active_series_in_window: 0,
                touched_parts: 1,
                decoded_pages: 0,
                series_samples: BTreeMap::new(),
            });
        }

        let whole_part_visible = self.meta.is_fully_visible_at(watermark);
        let mut lww: BTreeMap<(SeriesId, i64), TimedSample> = BTreeMap::new();
        let mut active_sids = roaring::RoaringTreemap::new();
        let mut scratch = Vec::new();
        let mut decoded_pages = 0usize;

        for page in &self.pages {
            if !page.overlaps_time(query_window) {
                continue;
            }
            let pos = candidate_sids.partition_point(|&sid| sid < page.first_sid);
            if pos >= candidate_sids.len() || candidate_sids[pos] > page.last_sid {
                continue;
            }

            decoded_pages += 1;
            let page_visible = whole_part_visible
                || origin_bounds_fully_visible(page.min_origin, page.max_origin, watermark);
            let rows = self.read_page(page, &mut scratch)?;
            for s in rows {
                if s.timestamp_ms >= query_window.min_ts
                    && s.timestamp_ms <= query_window.max_ts
                    && (page_visible || s.origin.is_visible_at(watermark))
                    && candidate_sids.binary_search(&s.series_id).is_ok()
                {
                    active_sids.insert(s.series_id.0);
                    if active_sids.len() as usize > max_series_quota {
                        return Err(WindowQueryError::SeriesQuotaExceeded {
                            scope_id: self.meta.scope_id,
                            query_window,
                            active_series: active_sids.len() as usize,
                            max_series_quota,
                        });
                    }
                    upsert_lww(&mut lww, s);
                }
            }
        }

        let mut series_samples: BTreeMap<SeriesId, Vec<TimedSample>> = BTreeMap::new();
        for ((sid, _), sample) in lww {
            series_samples.entry(sid).or_default().push(sample);
        }
        let active_series = series_samples.len();

        Ok(WindowQueryOutcome {
            active_series_in_window: active_series,
            touched_parts: 1,
            decoded_pages,
            series_samples,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::codec::build_encoded_sample_section;
    use hourwing_tablet_contract::ids::{Epoch, OriginSeq, SlotId, TabletSeq};
    use hourwing_tablet_contract::SampleValue;

    #[test]
    fn l1_rejects_checksums_valid_but_inconsistent_origins_and_shards() {
        use hourwing_faultfs::CrashFs;

        let sid = SeriesId::encode(SlotId(1), 1).unwrap();
        let sample = TimedSample {
            series_id: sid,
            timestamp_ms: 5,
            start_timestamp_ms: 0,
            value: SampleValue::Float(1.0),
            origin: OriginSeq::new(Epoch(2), TabletSeq(1), 0),
        };
        let params = L1PartBuildParams {
            part_id: 1,
            level: 1,
            tablet_id: TabletId(1),
            scope_id: ScopeId(2),
            hash_shard: (hash_shard_for_series(sid, 1), 1),
            zstd_level: 1,
        };
        let (_, meta) = encode_l1_part_bytes(params, vec![sample.clone()]).unwrap();
        let section = build_encoded_sample_section(vec![sample], 1).unwrap();
        let open = |mut header: SingleScopePartMeta| {
            let fs = CrashFs::new();
            let path = Path::new("/header.part");
            let mut bytes = section.page_bytes.clone();
            let ex_off = bytes.len() as u64;
            append_l1_index(&mut bytes, &mut header, &section.page_entries, ex_off, 0, 1).unwrap();
            write_all_at(&fs.open(path, Open::NEW).unwrap(), &bytes, 0).unwrap();
            L1PartReader::open(fs.open(path, Open::READ).unwrap())
        };
        assert_eq!(open(meta.clone()).unwrap().meta(), &meta);
        let mut stale = meta.clone();
        stale.min_origin = OriginSeq::new(Epoch(1), TabletSeq(1), 0);
        stale.max_origin = stale.min_origin;
        assert!(matches!(
            open(stale),
            Err(ContractError::CorruptFormat("part page extrema mismatch"))
        ));
        let mut wrong_shard = meta;
        wrong_shard.hash_shard.0 ^= 1;
        assert!(matches!(
            open(wrong_shard),
            Err(ContractError::CorruptFormat("L1 series outside hash shard"))
        ));
    }

    #[test]
    fn l1_append_rolls_back_late_corruption_and_rejects_forged_counts() {
        use crate::codec::MAX_SAMPLES_PER_PAGE;
        use hourwing_faultfs::CrashFs;

        let fs = CrashFs::new();
        let path = Path::new("/pages.part");
        let params = L1PartBuildParams {
            part_id: 1,
            level: 1,
            tablet_id: TabletId(1),
            scope_id: ScopeId(2),
            hash_shard: (0, 0),
            zstd_level: 1,
        };
        let row = |ts| TimedSample {
            series_id: SeriesId::encode(SlotId(1), 1).unwrap(),
            timestamp_ms: ts,
            start_timestamp_ms: 0,
            value: SampleValue::Float(ts as f64),
            origin: OriginSeq::new(Epoch(1), TabletSeq(1), 0),
        };
        let rows: Vec<_> = (1..=MAX_SAMPLES_PER_PAGE as i64 + 1).map(row).collect();
        let (mut bytes, meta) = encode_l1_part_bytes(params, rows.clone()).unwrap();
        let pages = build_encoded_sample_section(rows.clone(), 1).unwrap();
        assert_eq!(pages.page_entries.len(), 2);
        assert!(bytes.starts_with(&pages.page_bytes));
        bytes[pages.page_entries[1].rel_offset as usize] ^= 1;
        write_all_at(&fs.open(path, Open::NEW).unwrap(), &bytes, 0).unwrap();
        let mut reader = L1PartReader::open(fs.open(path, Open::READ).unwrap()).unwrap();
        assert_eq!(reader.meta(), &meta);
        assert!(meta.series_bitmap.shares_index(&meta.series_time_bounds));
        assert!(!reader
            .meta
            .series_bitmap
            .shares_index(&reader.meta.series_time_bounds));
        let mut out = vec![row(0)];
        let mut scratch = SamplePageScratch::default();
        assert!(matches!(
            reader.read_all_samples_into(&mut out, &mut scratch),
            Err(ContractError::CorruptFormat("page outer CRC32C mismatch"))
        ));
        assert_eq!(out, [row(0)]);
        reader.meta.sample_count = u64::MAX;
        assert!(matches!(
            reader.read_all_samples(),
            Err(ContractError::CorruptFormat(
                "L1 decoded sample_count mismatches metadata"
            ))
        ));
        reader.meta.sample_count = meta.sample_count;
        reader.pages[0].byte_len = u32::MAX;
        assert!(matches!(
            reader.read_all_samples_into(&mut out, &mut scratch),
            Err(ContractError::CorruptFormat("page size out of bounds"))
        ));
        assert_eq!(out, [row(0)]);
    }

    #[test]
    fn l1_part_validates_level_and_hash_shard_membership() {
        let sid = SeriesId::encode(SlotId(1), 1).expect("sid");
        let sample = TimedSample {
            series_id: sid,
            timestamp_ms: 1_000,
            start_timestamp_ms: 0,
            value: SampleValue::Float(3.5),
            origin: OriginSeq::new(Epoch(1), TabletSeq(1), 0),
        };

        // Level 0 rejected for HWPART01
        assert!(matches!(
            encode_l1_part_bytes(
                L1PartBuildParams {
                    part_id: 1,
                    level: 0,
                    tablet_id: TabletId(1),
                    scope_id: ScopeId(2),
                    hash_shard: (0, 0),
                    zstd_level: 1,
                },
                vec![sample.clone()],
            ),
            Err(ContractError::CrossScopePartViolation(_))
        ));

        // Mismatched hash shard rejected
        let actual_shard = hash_shard_for_series(sid, 2);
        let wrong_shard = (actual_shard + 1) % 4;
        assert!(encode_l1_part_bytes(
            L1PartBuildParams {
                part_id: 1,
                level: 1,
                tablet_id: TabletId(1),
                scope_id: ScopeId(2),
                hash_shard: (wrong_shard, 2),
                zstd_level: 1,
            },
            vec![sample],
        )
        .is_err());
    }
}

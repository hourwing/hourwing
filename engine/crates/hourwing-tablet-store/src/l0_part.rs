// SPDX-License-Identifier: Apache-2.0
//! Disk-backed `HWTBL0P1` L0 multi-scope segmented part writer and zero-cross-tenant reader
//! (Contract Item 7, Spec §5.1 / §5.4 / H4).
//!
//! Binary file layout:
//! ```text
//! [Scope 0 Data Pages]       sec[0].page_offset     .. +sec[0].page_len
//! [Scope 0 Section Index]    sec[0].index_offset    .. +sec[0].index_len
//! [Scope 0 Exemplar Block]   sec[0].exemplar_offset .. +sec[0].exemplar_len
//! [Scope 1 Data Pages]       sec[1].page_offset     .. +sec[1].page_len
//! [Scope 1 Section Index]    sec[1].index_offset    .. +sec[1].index_len
//! [Scope 1 Exemplar Block]   sec[1].exemplar_offset .. +sec[1].exemplar_len
//! ...
//! [L0 Section Directory]     dir_offset             .. +dir_len
//! [32B Footer]               file_size - 32         .. file_size
//!   0..8:   dir_offset: u64 LE
//!   8..12:  dir_len: u32 LE
//!   12..16: dir_crc32c: u32 LE
//!   16..24: L0_PART_MAGIC = b"HWTBL0P1"
//!   24..28: reserved = 0u32 LE
//!   28..32: footer_crc32c = crc32c(0..28): u32 LE
//! ```

use crate::codec::{
    append_framed_block, build_encoded_sample_section_in, compact_exemplar_versions,
    decode_exemplar_block_visit, decode_origin_seq, decode_page_index, decode_part_series_index,
    decode_samples_page, decompress_framed_block, encode_exemplar_block, encode_origin_seq,
    encode_series_bitmap, encode_series_time_bounds, part_metadata_buffer, sample_buffer,
    upsert_lww, PageIndexEntry, SamplePageScratch,
};
use hourwing_encoding::varint::{put_uvarint, put_varint, Reader};
use hourwing_faultfs::{read_exact_at, write_all_at, File, Fs, Open};
use hourwing_tablet_contract::coverage::TimeRange;
use hourwing_tablet_contract::engine::{TimedExemplar, TimedSample};
use hourwing_tablet_contract::error::{ContractError, Result};
use hourwing_tablet_contract::format::L0_PART_MAGIC;
use hourwing_tablet_contract::ids::{OriginSeq, ReadWatermark, ScopeId, SeriesId, TabletId};
use hourwing_tablet_contract::parts::{
    L0PartMeta, L0ScopeSection, SeriesIdBitmap, SeriesTimeBounds,
};
use std::collections::BTreeMap;
use std::path::Path;

/// Fixed byte length of the `HWTBL0P1` trailing footer.
pub const L0_FOOTER_LEN: usize = 32;
/// One section per distinct scope, also bounded by the V1 manifest decoder.
pub(crate) const MAX_L0_SECTIONS: usize = 1 << 16;
/// Version 3: columnar sample pages + per-scope exemplar blocks.
const L0_FORMAT_VERSION: u32 = 3;
/// Legacy Version 2: columnar sample pages without exemplar fields.
const L0_FORMAT_VERSION_V2: u32 = 2;

fn validate_section_count(count: usize) -> Result<()> {
    if !(1..=MAX_L0_SECTIONS).contains(&count) {
        return Err(ContractError::CrossScopePartViolation(
            "L0 section count out of bounds",
        ));
    }
    Ok(())
}

/// Error returned when a windowed query's active series in `[start - lookback, end]` exceeds `max_series_quota` (§5.4 / V2).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WindowQueryError {
    SeriesQuotaExceeded {
        scope_id: ScopeId,
        query_window: TimeRange,
        active_series: usize,
        max_series_quota: usize,
    },
    Contract(ContractError),
}

impl From<ContractError> for WindowQueryError {
    fn from(err: ContractError) -> Self {
        Self::Contract(err)
    }
}

impl std::fmt::Display for WindowQueryError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::SeriesQuotaExceeded {
                scope_id,
                query_window,
                active_series,
                max_series_quota,
            } => write!(
                f,
                "active series {} in window [{}..={}] for scope {} exceeds max_series_quota {}",
                active_series,
                query_window.min_ts,
                query_window.max_ts,
                scope_id.0,
                max_series_quota
            ),
            Self::Contract(e) => write!(f, "{e}"),
        }
    }
}

impl std::error::Error for WindowQueryError {}

/// Result of a §5.4 window-pruned query against a part or tablet pool.
#[derive(Clone, Debug, PartialEq)]
pub struct WindowQueryOutcome {
    /// Count of series with samples overlapping `query_window` (the ONLY series billed against `max_series_quota`).
    pub active_series_in_window: usize,
    /// Number of physical part files whose index/data were touched by this query (for V3 verification).
    pub touched_parts: usize,
    /// Number of data pages decoded.
    pub decoded_pages: usize,
    /// LWW-deduplicated visible samples per active series, sorted by ascending `timestamp_ms`.
    pub series_samples: BTreeMap<SeriesId, Vec<TimedSample>>,
}

/// Lightweight per-scope directory entry stored in the shared L0 footer directory (excludes heavy bitmaps/bounds).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct L0SectionSummary {
    pub scope_id: ScopeId,
    pub page_offset: u64,
    pub page_len: u64,
    pub index_offset: u64,
    pub index_len: u64,
    pub exemplar_offset: u64,
    pub exemplar_len: u64,
    pub exemplar_count: u64,
    pub section_time_range: TimeRange,
    pub sample_count: u64,
    pub min_origin: OriginSeq,
    pub max_origin: OriginSeq,
}

impl L0SectionSummary {
    #[inline]
    pub const fn is_fully_visible_at(&self, watermark: ReadWatermark) -> bool {
        hourwing_tablet_contract::parts::origin_bounds_fully_visible(
            self.min_origin,
            self.max_origin,
            watermark,
        )
    }
}

/// Decoded per-scope isolated index block (`[sec.index_offset .. sec.index_offset + sec.index_len)`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct L0DecodedSectionIndex {
    pub series_bitmap: SeriesIdBitmap,
    pub series_time_bounds: Vec<SeriesTimeBounds>,
    pub pages: Vec<PageIndexEntry>,
}

fn encode_section_index(
    file_bytes: &mut Vec<u8>,
    bitmap: &SeriesIdBitmap,
    base_ts: i64,
    bounds: &[SeriesTimeBounds],
    pages: &[PageIndexEntry],
    zstd_level: i32,
) -> Result<()> {
    let mut raw = Vec::new();
    encode_series_bitmap(&mut raw, bitmap)?;
    encode_series_time_bounds(&mut raw, base_ts, bounds)?;
    put_uvarint(&mut raw, pages.len() as u64);
    for p in pages {
        p.encode(&mut raw);
    }
    append_framed_block(file_bytes, &raw, zstd_level, 0)
}

fn decode_section_index(
    framed: &[u8],
    section: &L0SectionSummary,
) -> Result<L0DecodedSectionIndex> {
    let raw = decompress_framed_block(framed)?;
    let mut r = Reader::new(&raw);
    let has_exemplars = section.exemplar_count > 0;
    let (series_bitmap, series_time_bounds) = decode_part_series_index(
        &mut r,
        section.section_time_range.min_ts,
        section.sample_count == 0 && has_exemplars,
    )?;
    let pages = decode_page_index(
        &mut r,
        section.page_len,
        &series_time_bounds,
        section.section_time_range,
        section.sample_count,
        section.min_origin,
        section.max_origin,
        has_exemplars,
    )?;
    if !r.is_empty() {
        return Err(ContractError::CorruptFormat(
            "trailing bytes in L0 section index",
        ));
    }
    Ok(L0DecodedSectionIndex {
        series_bitmap,
        series_time_bounds,
        pages,
    })
}

/// Per-scope samples and exemplars for building an `HWTBL0P1` L0 multi-scope part.
#[derive(Clone, Debug, Default)]
pub struct L0ScopeInput {
    pub samples: Vec<TimedSample>,
    pub exemplars: Vec<TimedExemplar>,
}

/// Encodes a complete `HWTBL0P1` L0 multi-scope part into memory bytes and returns `(bytes, L0PartMeta)`.
pub fn encode_l0_part_bytes(
    part_id: u64,
    tablet_id: TabletId,
    scopes: BTreeMap<ScopeId, Vec<TimedSample>>,
    zstd_level: i32,
) -> Result<(Vec<u8>, L0PartMeta)> {
    let inputs = scopes
        .into_iter()
        .map(|(scope_id, samples)| {
            (
                scope_id,
                L0ScopeInput {
                    samples,
                    exemplars: Vec::new(),
                },
            )
        })
        .collect();
    encode_l0_part_bytes_with_exemplars(part_id, tablet_id, inputs, zstd_level)
}

/// Encodes a complete `HWTBL0P1` L0 multi-scope part carrying samples and/or exemplars.
pub fn encode_l0_part_bytes_with_exemplars(
    part_id: u64,
    tablet_id: TabletId,
    scopes: BTreeMap<ScopeId, L0ScopeInput>,
    zstd_level: i32,
) -> Result<(Vec<u8>, L0PartMeta)> {
    if !tablet_id.is_valid() {
        return Err(ContractError::CrossScopePartViolation(
            "invalid tablet_id in L0 part",
        ));
    }
    validate_section_count(scopes.len())?;

    let mut file_bytes = Vec::new();
    let mut sections = Vec::with_capacity(scopes.len());

    // `BTreeMap<ScopeId, _>` iterates in strictly ascending `ScopeId` order.
    for (scope_id, input) in scopes {
        let samples = input.samples;
        let exemplars = compact_exemplar_versions(input.exemplars);
        if samples.is_empty() && exemplars.is_empty() {
            return Err(ContractError::CrossScopePartViolation(
                "L0ScopeSection cannot be empty",
            ));
        }
        let exemplar_count = exemplars.len() as u64;
        let page_offset = file_bytes.len() as u64;
        let (
            page_len,
            index_offset,
            index_len,
            series_bitmap,
            series_time_bounds,
            section_time_range,
            sample_count,
            min_origin,
            max_origin,
        ) = if !samples.is_empty() {
            let encoded = build_encoded_sample_section_in(samples, zstd_level, file_bytes)?;
            file_bytes = encoded.page_bytes;
            let index_offset = file_bytes.len() as u64;
            let page_len = index_offset - page_offset;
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
            let section_time_range = TimeRange::inclusive(min_ts, max_ts)?;
            encode_section_index(
                &mut file_bytes,
                &encoded.series_bitmap,
                section_time_range.min_ts,
                &encoded.series_time_bounds,
                &encoded.page_entries,
                zstd_level,
            )?;
            let index_len = file_bytes.len() as u64 - index_offset;
            let series_time_bounds = encoded.series_time_bounds.into();
            let mut series_bitmap = encoded.series_bitmap;
            series_bitmap.share_index(&series_time_bounds)?;
            (
                page_len,
                index_offset,
                index_len,
                series_bitmap,
                series_time_bounds,
                section_time_range,
                encoded.sample_count,
                min_origin,
                max_origin,
            )
        } else {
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
            let section_time_range = TimeRange::inclusive(min_ts, max_ts)?;
            let index_offset = file_bytes.len() as u64;
            let series_bitmap = SeriesIdBitmap::new();
            encode_section_index(
                &mut file_bytes,
                &series_bitmap,
                section_time_range.min_ts,
                &[],
                &[],
                zstd_level,
            )?;
            let index_len = file_bytes.len() as u64 - index_offset;
            (
                0u64,
                index_offset,
                index_len,
                series_bitmap,
                Vec::new().into(),
                section_time_range,
                0u64,
                min_origin,
                max_origin,
            )
        };

        let exemplar_offset = file_bytes.len() as u64;
        if !exemplars.is_empty() {
            encode_exemplar_block(&mut file_bytes, &exemplars, zstd_level)?;
        }
        let exemplar_len = file_bytes.len() as u64 - exemplar_offset;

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

    let meta = L0PartMeta::new(part_id, tablet_id, sections)?;

    // Encode lightweight section directory after all isolated scope spans.
    let dir_offset = file_bytes.len() as u64;
    let mut dir_buf = Vec::new();
    dir_buf.extend_from_slice(&L0_FORMAT_VERSION.to_le_bytes());
    put_uvarint(&mut dir_buf, part_id);
    put_uvarint(&mut dir_buf, tablet_id.0);
    put_uvarint(&mut dir_buf, meta.sections.len() as u64);
    for sec in &meta.sections {
        put_uvarint(&mut dir_buf, u64::from(sec.scope_id.0));
        put_uvarint(&mut dir_buf, sec.page_offset);
        put_uvarint(&mut dir_buf, sec.page_len);
        put_uvarint(&mut dir_buf, sec.index_offset);
        put_uvarint(&mut dir_buf, sec.index_len);
        put_uvarint(&mut dir_buf, sec.exemplar_offset);
        put_uvarint(&mut dir_buf, sec.exemplar_len);
        put_uvarint(&mut dir_buf, sec.exemplar_count);
        put_varint(&mut dir_buf, sec.section_time_range.min_ts);
        put_varint(&mut dir_buf, sec.section_time_range.max_ts);
        put_uvarint(&mut dir_buf, sec.sample_count);
        encode_origin_seq(&mut dir_buf, sec.min_origin);
        encode_origin_seq(&mut dir_buf, sec.max_origin);
    }

    let dir_len = u32::try_from(dir_buf.len())
        .map_err(|_| ContractError::InvalidArgument("L0 directory exceeds u32"))?;
    let dir_crc = crc32c::crc32c(&dir_buf);
    file_bytes
        .try_reserve_exact(dir_buf.len() + L0_FOOTER_LEN)
        .map_err(|_| ContractError::StorageIo("reserve L0 directory".into()))?;
    file_bytes.extend_from_slice(&dir_buf);

    let mut footer = [0u8; L0_FOOTER_LEN];
    footer[0..8].copy_from_slice(&dir_offset.to_le_bytes());
    footer[8..12].copy_from_slice(&dir_len.to_le_bytes());
    footer[12..16].copy_from_slice(&dir_crc.to_le_bytes());
    footer[16..24].copy_from_slice(L0_PART_MAGIC);
    footer[24..28].copy_from_slice(&0u32.to_le_bytes());
    let footer_crc = crc32c::crc32c(&footer[0..28]);
    footer[28..32].copy_from_slice(&footer_crc.to_le_bytes());
    file_bytes.extend_from_slice(&footer);

    Ok((file_bytes, meta))
}

/// Writes and durably `sync_all`s a new `HWTBL0P1` L0 multi-scope part file at `path`.
pub fn write_l0_part_file<F: Fs>(
    fs: &F,
    path: &Path,
    part_id: u64,
    tablet_id: TabletId,
    scopes: BTreeMap<ScopeId, Vec<TimedSample>>,
    zstd_level: i32,
) -> Result<L0PartMeta> {
    let inputs = scopes
        .into_iter()
        .map(|(scope_id, samples)| {
            (
                scope_id,
                L0ScopeInput {
                    samples,
                    exemplars: Vec::new(),
                },
            )
        })
        .collect();
    write_l0_part_file_with_exemplars(fs, path, part_id, tablet_id, inputs, zstd_level)
}

/// Writes and durably `sync_all`s a new `HWTBL0P1` L0 multi-scope part file carrying samples and/or exemplars.
pub fn write_l0_part_file_with_exemplars<F: Fs>(
    fs: &F,
    path: &Path,
    part_id: u64,
    tablet_id: TabletId,
    scopes: BTreeMap<ScopeId, L0ScopeInput>,
    zstd_level: i32,
) -> Result<L0PartMeta> {
    let (bytes, meta) =
        encode_l0_part_bytes_with_exemplars(part_id, tablet_id, scopes, zstd_level)?;
    let file = fs
        .open(path, Open::NEW)
        .map_err(|e| ContractError::StorageIo(format!("open L0 part {}: {e}", path.display())))?;
    write_all_at(&file, &bytes, 0)
        .map_err(|e| ContractError::StorageIo(format!("write L0 part {}: {e}", path.display())))?;
    file.sync_all()
        .map_err(|e| ContractError::StorageIo(format!("sync L0 part {}: {e}", path.display())))?;
    Ok(meta)
}

/// Zero-cross-tenant reader for an immutable `HWTBL0P1` L0 part file.
///
/// `open` reads ONLY the 32-byte footer and the trailing section directory, touching **0 bytes**
/// of any `ScopeId`'s `[index_offset..+index_len)` or `[page_offset..+page_len)`.
pub struct L0PartReader<Fl: File> {
    file: Fl,
    file_size: u64,
    part_id: u64,
    tablet_id: TabletId,
    sections: Vec<L0SectionSummary>,
}

impl<Fl: File> L0PartReader<Fl> {
    pub fn open(file: Fl) -> Result<Self> {
        let file_size = file
            .metadata()
            .map_err(|e| ContractError::StorageIo(format!("stat L0 part: {e}")))?
            .len;
        if file_size < L0_FOOTER_LEN as u64 {
            return Err(ContractError::CorruptFormat(
                "L0 part shorter than 32B footer",
            ));
        }

        let mut footer = [0u8; L0_FOOTER_LEN];
        read_exact_at(&file, &mut footer, file_size - L0_FOOTER_LEN as u64)
            .map_err(|e| ContractError::StorageIo(format!("read L0 footer: {e}")))?;

        if &footer[16..24] != L0_PART_MAGIC {
            return Err(ContractError::CorruptFormat("L0 footer magic != HWTBL0P1"));
        }
        if footer[24..28] != [0u8; 4] {
            return Err(ContractError::CorruptFormat(
                "non-zero reserved bytes in L0 footer",
            ));
        }
        let expected_footer_crc =
            u32::from_le_bytes([footer[28], footer[29], footer[30], footer[31]]);
        if crc32c::crc32c(&footer[0..28]) != expected_footer_crc {
            return Err(ContractError::CorruptFormat("L0 footer CRC32C mismatch"));
        }

        let dir_offset = u64::from_le_bytes([
            footer[0], footer[1], footer[2], footer[3], footer[4], footer[5], footer[6], footer[7],
        ]);
        let dir_len = u32::from_le_bytes([footer[8], footer[9], footer[10], footer[11]]) as usize;
        let expected_dir_crc = u32::from_le_bytes([footer[12], footer[13], footer[14], footer[15]]);

        if dir_offset.checked_add(dir_len as u64) != file_size.checked_sub(L0_FOOTER_LEN as u64) {
            return Err(ContractError::CorruptFormat(
                "L0 section directory offset/len out of range",
            ));
        }

        let mut dir_buf = part_metadata_buffer(dir_len)?;
        read_exact_at(&file, &mut dir_buf, dir_offset)
            .map_err(|e| ContractError::StorageIo(format!("read L0 directory: {e}")))?;
        if crc32c::crc32c(&dir_buf) != expected_dir_crc {
            return Err(ContractError::CorruptFormat(
                "L0 section directory CRC32C mismatch",
            ));
        }

        let mut r = Reader::new(&dir_buf);
        let version = r
            .u32_le()
            .map_err(|_| ContractError::CorruptFormat("L0 directory version"))?;
        if version != L0_FORMAT_VERSION && version != L0_FORMAT_VERSION_V2 {
            return Err(ContractError::UnsupportedFormat {
                format: "HWTBL0P1 L0 part format_version",
                found: version,
            });
        }
        let part_id = r
            .uvarint()
            .map_err(|_| ContractError::CorruptFormat("L0 directory part_id"))?;
        let tablet_id = TabletId(
            r.uvarint()
                .map_err(|_| ContractError::CorruptFormat("L0 directory tablet_id"))?,
        );
        if !tablet_id.is_valid() {
            return Err(ContractError::CrossScopePartViolation(
                "invalid tablet_id in L0 directory",
            ));
        }
        let section_count = usize::try_from(
            r.uvarint()
                .map_err(|_| ContractError::CorruptFormat("L0 directory section_count"))?,
        )
        .map_err(|_| ContractError::CorruptFormat("L0 directory section_count overflow"))?;
        validate_section_count(section_count)?;

        let mut sections: Vec<L0SectionSummary> = Vec::with_capacity(section_count.min(256));
        let mut next_offset = 0;
        for i in 0..section_count {
            let scope_raw = u32::try_from(
                r.uvarint()
                    .map_err(|_| ContractError::CorruptFormat("L0 sec scope_id"))?,
            )
            .map_err(|_| ContractError::CorruptFormat("L0 sec scope_id overflow"))?;
            let scope_id = ScopeId(scope_raw);
            if i > 0 && sections[i - 1].scope_id >= scope_id {
                return Err(ContractError::CrossScopePartViolation(
                    "L0 directory sections not strictly ascending by scope_id",
                ));
            }
            let page_offset = r
                .uvarint()
                .map_err(|_| ContractError::CorruptFormat("L0 sec page_offset"))?;
            let page_len = r
                .uvarint()
                .map_err(|_| ContractError::CorruptFormat("L0 sec page_len"))?;
            let index_offset = r
                .uvarint()
                .map_err(|_| ContractError::CorruptFormat("L0 sec index_offset"))?;
            let index_len = r
                .uvarint()
                .map_err(|_| ContractError::CorruptFormat("L0 sec index_len"))?;
            let (exemplar_offset, exemplar_len, exemplar_count) = if version >= L0_FORMAT_VERSION {
                let eo = r
                    .uvarint()
                    .map_err(|_| ContractError::CorruptFormat("L0 sec exemplar_offset"))?;
                let el = r
                    .uvarint()
                    .map_err(|_| ContractError::CorruptFormat("L0 sec exemplar_len"))?;
                let ec = r
                    .uvarint()
                    .map_err(|_| ContractError::CorruptFormat("L0 sec exemplar_count"))?;
                (eo, el, ec)
            } else {
                let index_end = index_offset
                    .checked_add(index_len)
                    .ok_or(ContractError::CorruptFormat("L0 index_end overflow"))?;
                (index_end, 0, 0)
            };
            let min_ts = r
                .varint()
                .map_err(|_| ContractError::CorruptFormat("L0 sec min_ts"))?;
            let max_ts = r
                .varint()
                .map_err(|_| ContractError::CorruptFormat("L0 sec max_ts"))?;
            let section_time_range = TimeRange::inclusive(min_ts, max_ts)?;
            let sample_count = r
                .uvarint()
                .map_err(|_| ContractError::CorruptFormat("L0 sec sample_count"))?;
            let min_origin = decode_origin_seq(&mut r)?;
            let max_origin = decode_origin_seq(&mut r)?;

            if index_len == 0
                || (sample_count == 0 && exemplar_count == 0)
                || (sample_count > 0 && page_len == 0)
                || (sample_count == 0 && page_len != 0)
                || ((exemplar_count == 0) != (exemplar_len == 0))
            {
                return Err(ContractError::CrossScopePartViolation(
                    "L0 section must have valid index, pages, samples, and exemplars",
                ));
            }
            if min_origin > max_origin {
                return Err(ContractError::CorruptFormat(
                    "L0 section min_origin > max_origin",
                ));
            }
            let page_end = page_offset
                .checked_add(page_len)
                .ok_or(ContractError::CorruptFormat("L0 page_end overflow"))?;
            let index_end = index_offset
                .checked_add(index_len)
                .ok_or(ContractError::CorruptFormat("L0 index_end overflow"))?;
            let exemplar_end = exemplar_offset
                .checked_add(exemplar_len)
                .ok_or(ContractError::CorruptFormat("L0 exemplar_end overflow"))?;
            if page_end > dir_offset || index_end > dir_offset || exemplar_end > dir_offset {
                return Err(ContractError::CorruptFormat(
                    "L0 section byte span intrudes into directory/footer",
                ));
            }
            // The writer emits [pages, index, exemplars] in increasing scope order.
            // Disjoint spans alone would allow swapped or omitted sections.
            if page_offset != next_offset
                || index_offset != page_end
                || exemplar_offset != index_end
            {
                return Err(ContractError::CrossScopePartViolation(
                    "L0 scope pages and indexes out of order or non-contiguous",
                ));
            }
            next_offset = exemplar_end;

            sections.push(L0SectionSummary {
                scope_id,
                page_offset,
                page_len,
                index_offset,
                index_len,
                exemplar_offset,
                exemplar_len,
                exemplar_count,
                section_time_range,
                sample_count,
                min_origin,
                max_origin,
            });
        }
        if !r.is_empty() {
            return Err(ContractError::CorruptFormat(
                "trailing bytes in L0 section directory",
            ));
        }

        if next_offset != dir_offset {
            return Err(ContractError::CorruptFormat(
                "unreferenced L0 section bytes",
            ));
        }

        Ok(Self {
            file,
            file_size,
            part_id,
            tablet_id,
            sections,
        })
    }

    #[inline]
    pub const fn part_id(&self) -> u64 {
        self.part_id
    }

    #[inline]
    pub const fn tablet_id(&self) -> TabletId {
        self.tablet_id
    }

    #[inline]
    pub const fn file_size(&self) -> u64 {
        self.file_size
    }

    /// Directory only. Before pruning, use a part verified at publication or
    /// recovery, or check the relevant section with `read_section_index`.
    #[inline]
    pub fn section_summaries(&self) -> &[L0SectionSummary] {
        &self.sections
    }

    pub fn into_file(self) -> Fl {
        self.file
    }

    /// Same directory-only guarantee as `section_summaries`.
    pub fn summary_for_scope(&self, scope_id: ScopeId) -> Option<&L0SectionSummary> {
        self.sections
            .binary_search_by_key(&scope_id, |s| s.scope_id)
            .ok()
            .map(|idx| &self.sections[idx])
    }

    /// Reads ONLY `scope_id`'s isolated section index `[index_offset .. +index_len)`.
    pub fn read_section_index(&self, scope_id: ScopeId) -> Result<Option<L0DecodedSectionIndex>> {
        let Some(sec) = self.summary_for_scope(scope_id) else {
            return Ok(None);
        };
        self.load_index(sec).map(Some)
    }

    fn load_index(&self, sec: &L0SectionSummary) -> Result<L0DecodedSectionIndex> {
        let len = usize::try_from(sec.index_len)
            .map_err(|_| ContractError::CorruptFormat("L0 index_len overflow"))?;
        let mut buf = part_metadata_buffer(len)?;
        read_exact_at(&self.file, &mut buf, sec.index_offset)
            .map_err(|e| ContractError::StorageIo(format!("read L0 section index: {e}")))?;
        decode_section_index(&buf, sec)
    }

    /// V1 also stores the indexes in the manifest. Compare one scope at a
    /// time so recovery never builds a second packed copy of the whole part.
    pub(crate) fn verify_v1_sections(&self, sections: &[L0ScopeSection]) -> Result<()> {
        if self.sections.len() != sections.len() {
            return Err(ContractError::CorruptFormat("V1 L0 section count mismatch"));
        }
        for (disk, expected) in self.sections.iter().zip(sections) {
            if disk.scope_id != expected.scope_id
                || disk.page_offset != expected.page_offset
                || disk.page_len != expected.page_len
                || disk.index_offset != expected.index_offset
                || disk.index_len != expected.index_len
                || disk.exemplar_offset != expected.exemplar_offset
                || disk.exemplar_len != expected.exemplar_len
                || disk.exemplar_count != expected.exemplar_count
                || disk.section_time_range != expected.section_time_range
                || disk.sample_count != expected.sample_count
                || disk.min_origin != expected.min_origin
                || disk.max_origin != expected.max_origin
            {
                return Err(ContractError::CorruptFormat("V1 L0 directory mismatch"));
            }
            let index = self.load_index(disk)?;
            // Each decoder has verified the IDs before sharing them.
            if (!expected
                .series_bitmap
                .shares_index(&expected.series_time_bounds)
                && index.series_bitmap != expected.series_bitmap)
                || !index
                    .series_time_bounds
                    .iter()
                    .copied()
                    .eq(expected.series_time_bounds.iter())
            {
                return Err(ContractError::CorruptFormat("V1 L0 series index mismatch"));
            }
        }
        Ok(())
    }

    pub(crate) fn read_page(
        &self,
        sec: &L0SectionSummary,
        page: &PageIndexEntry,
        scratch: &mut Vec<u8>,
    ) -> Result<Vec<TimedSample>> {
        self.read_page_frame(sec, page, scratch)?;
        decode_samples_page(page, scratch)
    }

    fn read_page_frame(
        &self,
        sec: &L0SectionSummary,
        page: &PageIndexEntry,
        scratch: &mut Vec<u8>,
    ) -> Result<()> {
        let abs_offset = sec
            .page_offset
            .checked_add(page.rel_offset)
            .ok_or(ContractError::CorruptFormat("L0 page abs_offset overflow"))?;
        scratch.resize(page.byte_len as usize, 0);
        read_exact_at(&self.file, scratch, abs_offset)
            .map_err(|e| ContractError::StorageIo(format!("read L0 data page: {e}")))
    }

    /// Reconstructs and validates the full [`L0PartMeta`] (used for full part verification or compaction).
    pub fn read_full_meta(&self) -> Result<L0PartMeta> {
        let mut full_sections = Vec::with_capacity(self.sections.len());
        for sec in &self.sections {
            let idx = self.load_index(sec)?;
            let series_time_bounds = idx.series_time_bounds.into();
            let mut series_bitmap = idx.series_bitmap;
            series_bitmap.share_index(&series_time_bounds)?;
            full_sections.push(L0ScopeSection {
                scope_id: sec.scope_id,
                page_offset: sec.page_offset,
                page_len: sec.page_len,
                index_offset: sec.index_offset,
                index_len: sec.index_len,
                exemplar_offset: sec.exemplar_offset,
                exemplar_len: sec.exemplar_len,
                exemplar_count: sec.exemplar_count,
                series_bitmap,
                series_time_bounds,
                section_time_range: sec.section_time_range,
                sample_count: sec.sample_count,
                min_origin: sec.min_origin,
                max_origin: sec.max_origin,
            });
        }
        L0PartMeta::new(self.part_id, self.tablet_id, full_sections)
    }

    /// Reads ALL raw [`TimedSample`] rows belonging to `scope_id` (used by `L0 -> L1` split),
    /// touching 0 bytes of any other scope's index or data pages.
    pub fn read_all_scope_samples(&self, scope_id: ScopeId) -> Result<Vec<TimedSample>> {
        let count = self.summary_for_scope(scope_id).map(|s| s.sample_count);
        let mut out = sample_buffer(count.into_iter())?;
        self.read_all_scope_samples_into(scope_id, &mut out, &mut SamplePageScratch::default())?;
        Ok(out)
    }

    pub(crate) fn read_all_scope_samples_into(
        &self,
        scope_id: ScopeId,
        out: &mut Vec<TimedSample>,
        scratch: &mut SamplePageScratch,
    ) -> Result<()> {
        let Some(sec) = self.summary_for_scope(scope_id) else {
            return Ok(());
        };
        if sec.sample_count == 0 {
            return Ok(());
        }
        let pages = self.load_index(sec)?.pages;
        scratch.append_pages(
            &pages,
            sec.sample_count,
            "L0 decoded sample count mismatches section header",
            out,
            |page, frame| self.read_page_frame(sec, page, frame),
        )
    }

    /// Reads ALL raw [`TimedExemplar`] rows belonging to `scope_id`, touching 0 bytes of any other
    /// scope's data, index, or exemplar blocks.
    pub fn read_all_scope_exemplars(&self, scope_id: ScopeId) -> Result<Vec<TimedExemplar>> {
        let mut out = Vec::new();
        self.visit_scope_exemplars(scope_id, |ex| {
            out.push(ex);
            Ok(())
        })?;
        Ok(out)
    }

    /// Visits every [`TimedExemplar`] stored in `scope_id`'s isolated exemplar block.
    pub fn visit_scope_exemplars(
        &self,
        scope_id: ScopeId,
        mut on_exemplar: impl FnMut(TimedExemplar) -> Result<()>,
    ) -> Result<()> {
        let Some(sec) = self.summary_for_scope(scope_id) else {
            return Ok(());
        };
        if sec.exemplar_count == 0 {
            return Ok(());
        }
        let len = usize::try_from(sec.exemplar_len)
            .map_err(|_| ContractError::CorruptFormat("L0 exemplar_len overflow"))?;
        let mut buf = part_metadata_buffer(len)?;
        read_exact_at(&self.file, &mut buf, sec.exemplar_offset)
            .map_err(|e| ContractError::StorageIo(format!("read L0 exemplar block: {e}")))?;
        decode_exemplar_block_visit(&buf, sec.exemplar_count, |ex| {
            if ex.timestamp_ms < sec.section_time_range.min_ts
                || ex.timestamp_ms > sec.section_time_range.max_ts
                || ex.origin < sec.min_origin
                || ex.origin > sec.max_origin
            {
                return Err(ContractError::CorruptFormat(
                    "L0 exemplar outside section bounds",
                ));
            }
            on_exemplar(ex)
        })
    }

    /// Queries a single `(scope_id, series_id, range)` at `watermark`, touching ONLY `scope_id`'s
    /// index and matching pages.
    pub fn query_scope_series(
        &self,
        scope_id: ScopeId,
        series_id: SeriesId,
        watermark: ReadWatermark,
        range: TimeRange,
    ) -> Result<Vec<TimedSample>> {
        let Some(&sec) = self.summary_for_scope(scope_id) else {
            return Ok(Vec::new());
        };
        let idx = self.load_index(&sec)?;
        self.query_indexed_series(&sec, &idx, series_id, watermark, range)
    }

    pub(crate) fn query_indexed_series(
        &self,
        sec: &L0SectionSummary,
        idx: &L0DecodedSectionIndex,
        series_id: SeriesId,
        watermark: ReadWatermark,
        range: TimeRange,
    ) -> Result<Vec<TimedSample>> {
        if sec.sample_count == 0 || sec.section_time_range.intersect(range).is_none() {
            return Ok(Vec::new());
        }
        if !idx.series_bitmap.contains(series_id) {
            return Ok(Vec::new());
        }
        if let Ok(pos) = idx
            .series_time_bounds
            .binary_search_by_key(&series_id, |b| b.series_id)
        {
            if idx.series_time_bounds[pos]
                .time_range
                .intersect(range)
                .is_none()
            {
                return Ok(Vec::new());
            }
        }

        let whole_sec_visible = sec.is_fully_visible_at(watermark);
        let mut lww: BTreeMap<(SeriesId, i64), TimedSample> = BTreeMap::new();
        let mut scratch = Vec::new();

        for page in &idx.pages {
            if !page.contains_sid(series_id) || !page.overlaps_time(range) {
                continue;
            }
            let page_visible = whole_sec_visible || page.is_fully_visible_at(watermark);
            let rows = self.read_page(sec, page, &mut scratch)?;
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

    /// Executes a §5.4 window-pruned query for `(scope_id, watermark, query_window)` with `max_series_quota`.
    ///
    /// Guarantees:
    /// 1. **Zero cross-tenant reads**: bytes read from other `ScopeId`s' index & data pages are strictly `0`.
    /// 2. **O(1) whole-section visibility fast path**: skips per-row `OriginSeq` checks when `sec.is_fully_visible_at(watermark)`.
    /// 3. **Intra-part `[min_ts, max_ts]` quota pruning**: only series overlapping `query_window` count toward `max_series_quota`.
    pub fn query_scope_window(
        &self,
        scope_id: ScopeId,
        watermark: ReadWatermark,
        query_window: TimeRange,
        max_series_quota: usize,
    ) -> std::result::Result<WindowQueryOutcome, WindowQueryError> {
        let Some(&sec) = self.summary_for_scope(scope_id) else {
            return Ok(WindowQueryOutcome {
                active_series_in_window: 0,
                touched_parts: 0,
                decoded_pages: 0,
                series_samples: BTreeMap::new(),
            });
        };
        let idx = self.load_index(&sec)?;
        if sec.section_time_range.intersect(query_window).is_none() {
            return Ok(WindowQueryOutcome {
                active_series_in_window: 0,
                touched_parts: 1,
                decoded_pages: 0,
                series_samples: BTreeMap::new(),
            });
        }

        let candidate_sids: Vec<SeriesId> = idx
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

        let whole_sec_visible = sec.is_fully_visible_at(watermark);
        let mut lww: BTreeMap<(SeriesId, i64), TimedSample> = BTreeMap::new();
        let mut active_sids = roaring::RoaringTreemap::new();
        let mut scratch = Vec::new();
        let mut decoded_pages = 0usize;

        for page in &idx.pages {
            if !page.overlaps_time(query_window) {
                continue;
            }
            let pos = candidate_sids.partition_point(|&sid| sid < page.first_sid);
            if pos >= candidate_sids.len() || candidate_sids[pos] > page.last_sid {
                continue;
            }

            decoded_pages += 1;
            let page_visible = whole_sec_visible || page.is_fully_visible_at(watermark);
            let rows = self.read_page(&sec, page, &mut scratch)?;
            for s in rows {
                if s.timestamp_ms >= query_window.min_ts
                    && s.timestamp_ms <= query_window.max_ts
                    && (page_visible || s.origin.is_visible_at(watermark))
                    && candidate_sids.binary_search(&s.series_id).is_ok()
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
    use hourwing_faultfs::CrashFs;
    use hourwing_tablet_contract::ids::{Epoch, SlotId, TabletSeq};
    use hourwing_tablet_contract::SampleValue;

    #[test]
    fn l0_section_count_matches_the_inclusive_v1_limit() {
        assert!(validate_section_count(0).is_err());
        assert!(validate_section_count(1).is_ok());
        assert!(validate_section_count(65_536).is_ok());
        assert!(validate_section_count(65_537).is_err());
    }

    #[test]
    fn l0_appends_isolated_scopes_with_relative_page_offsets() {
        use crate::codec::{build_encoded_sample_section, MAX_SAMPLES_PER_PAGE};

        let fs = CrashFs::new();
        let path = Path::new("/scopes.part");
        let row = |ts| TimedSample {
            series_id: SeriesId::encode(SlotId(1), 1).unwrap(),
            timestamp_ms: ts,
            start_timestamp_ms: 0,
            value: SampleValue::Float(ts as f64),
            origin: OriginSeq::new(Epoch(1), TabletSeq(1), 0),
        };
        let rows: Vec<_> = (1..=MAX_SAMPLES_PER_PAGE as i64 + 1).map(row).collect();
        let scopes = BTreeMap::from([(ScopeId(1), vec![row(0)]), (ScopeId(2), rows.clone())]);
        let (bytes, meta) = encode_l0_part_bytes(1, TabletId(1), scopes, -3).unwrap();
        let section = &meta.sections[1];
        let standalone = build_encoded_sample_section(rows.clone(), -3).unwrap();
        assert!(section.page_offset > 0);
        assert_eq!(
            &bytes[section.page_offset as usize..section.index_offset as usize],
            standalone.page_bytes.as_slice()
        );
        write_all_at(&fs.open(path, Open::NEW).unwrap(), &bytes, 0).unwrap();
        let mut reader = L0PartReader::open(fs.open(path, Open::READ).unwrap()).unwrap();
        assert_eq!(reader.read_full_meta().unwrap(), meta);
        let index = reader.read_section_index(ScopeId(2)).unwrap().unwrap();
        assert_eq!(index.pages.len(), 2);
        assert_eq!(index.pages[0].rel_offset, 0);
        assert_eq!(index.pages, standalone.page_entries);

        let mut scratch = SamplePageScratch::default();
        let mut out = Vec::with_capacity(rows.len() + 1);
        let ptr = out.as_ptr();
        for id in [1, 3, 2] {
            reader
                .read_all_scope_samples_into(ScopeId(id), &mut out, &mut scratch)
                .unwrap();
        }
        assert_eq!(out.as_ptr(), ptr);
        assert_eq!(out[0], row(0));
        assert_eq!(&out[1..], rows.as_slice());

        reader.sections[1].sample_count = u64::MAX;
        assert!(matches!(
            reader.read_all_scope_samples(ScopeId(2)),
            Err(ContractError::CorruptFormat(_))
        ));
    }

    #[test]
    fn l0_checks_the_selected_directory_entry_before_visibility_or_time_pruning() {
        let sid = SeriesId::encode(SlotId(1), 1).unwrap();
        let sample = TimedSample {
            series_id: sid,
            timestamp_ms: 10,
            start_timestamp_ms: 0,
            value: SampleValue::Float(2.0),
            origin: OriginSeq::new(Epoch(1), TabletSeq(2), 0),
        };
        let scopes = BTreeMap::from([
            (ScopeId(1), vec![sample.clone()]),
            (ScopeId(2), vec![sample.clone()]),
        ]);
        let (bytes, _) = encode_l0_part_bytes(1, TabletId(1), scopes, 1).unwrap();
        let wm = ReadWatermark::new(Epoch(1), TabletSeq(1));
        let window = TimeRange::inclusive(10, 10).unwrap();
        for (ts, seq) in [(10, 1), (11, 2)] {
            let mut forged = bytes.clone();
            let end = forged.len() - L0_FOOTER_LEN;
            let (body, footer) = forged.split_at_mut(end);
            let start = u64::from_le_bytes(footer[..8].try_into().unwrap()) as usize;
            // Replace only the last section's time/count/origins, then reseal
            // both CRCs. The independently encoded page index is untouched.
            let tail = |ts, seq| {
                let mut buf = Vec::new();
                put_varint(&mut buf, ts);
                put_varint(&mut buf, ts);
                put_uvarint(&mut buf, 1);
                let origin = OriginSeq::new(Epoch(1), TabletSeq(seq), 0);
                encode_origin_seq(&mut buf, origin);
                encode_origin_seq(&mut buf, origin);
                buf
            };
            let replacement = tail(ts, seq);
            assert!(body.ends_with(&tail(10, 2)));
            body[end - replacement.len()..].copy_from_slice(&replacement);
            footer[12..16].copy_from_slice(&crc32c::crc32c(&body[start..]).to_le_bytes());
            let crc = crc32c::crc32c(&footer[..28]);
            footer[28..].copy_from_slice(&crc.to_le_bytes());

            let fs = CrashFs::new();
            let path = Path::new("/directory.part");
            write_all_at(&fs.open(path, Open::NEW).unwrap(), &forged, 0).unwrap();
            let reader = L0PartReader::open(fs.open(path, Open::READ).unwrap()).unwrap();
            assert_eq!(
                reader.read_all_scope_samples(ScopeId(1)).unwrap(),
                std::slice::from_ref(&sample)
            );
            assert!(matches!(
                reader.query_scope_series(ScopeId(2), sid, wm, window),
                Err(ContractError::CorruptFormat(_))
            ));
            assert!(matches!(
                reader.query_scope_window(ScopeId(2), wm, window, 1),
                Err(WindowQueryError::Contract(ContractError::CorruptFormat(_)))
            ));
        }
    }

    #[test]
    fn l0_part_rejects_empty_scopes_and_corrupt_footer_or_directory() {
        assert!(encode_l0_part_bytes(1, TabletId(1), BTreeMap::new(), 1).is_err());

        let fs = CrashFs::new();
        let path = Path::new("/bad-l0.part");
        let sid = SeriesId::encode(SlotId(1), 1).expect("sid");
        let mut scopes = BTreeMap::new();
        scopes.insert(
            ScopeId(2),
            vec![TimedSample {
                series_id: sid,
                timestamp_ms: 100,
                start_timestamp_ms: 0,
                value: SampleValue::Float(1.0),
                origin: OriginSeq::new(Epoch(1), TabletSeq(1), 0),
            }],
        );
        let (mut bytes, meta) = encode_l0_part_bytes(1, TabletId(1), scopes, 1).expect("encode");
        assert_eq!(meta.part_id, 1);

        // The directory still has a valid CRC but no longer covers all bytes.
        let mut gap = bytes.clone();
        let offset = meta.sections[0].index_offset + meta.sections[0].index_len;
        gap.insert(offset as usize, 0);
        let end = gap.len() - L0_FOOTER_LEN;
        let footer = &mut gap[end..];
        footer[..8].copy_from_slice(&(offset + 1).to_le_bytes());
        let crc = crc32c::crc32c(&footer[..28]);
        footer[28..].copy_from_slice(&crc.to_le_bytes());
        let gap_path = Path::new("/gap.part");
        write_all_at(&fs.open(gap_path, Open::NEW).unwrap(), &gap, 0).unwrap();
        assert!(matches!(
            L0PartReader::open(fs.open(gap_path, Open::READ).unwrap()),
            Err(ContractError::CorruptFormat(
                "unreferenced L0 section bytes"
            ))
        ));

        // Corrupt directory CRC
        let dir_pos = bytes.len() - L0_FOOTER_LEN - 2;
        bytes[dir_pos] ^= 0x80;
        let f = fs.open(path, Open::NEW).expect("open");
        write_all_at(&f, &bytes, 0).expect("write");
        assert!(matches!(
            L0PartReader::open(fs.open(path, Open::READ).expect("r")),
            Err(ContractError::CorruptFormat(_))
        ));
    }
}

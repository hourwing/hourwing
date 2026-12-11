// SPDX-License-Identifier: Apache-2.0
//! Disk-backed `HWPART01` L1+ single-scope immutable part writer and reader with O(1) whole-part
//! visibility fast path and Spec §5.4 intra-part `[min_ts, max_ts]` series pruning.
//!
//! Binary file layout:
//! ```text
//! [Data Pages]               0            .. meta_offset
//! [Zstd Part Meta & Index]   meta_offset  .. meta_offset + meta_len
//! [32B Footer]               file_size-32 .. file_size
//!   0..8:   meta_offset: u64 LE
//!   8..12:  meta_len: u32 LE
//!   12..16: meta_crc32c: u32 LE
//!   16..24: PART_MAGIC = b"HWPART01"
//!   24..28: reserved = 0u32 LE
//!   28..32: footer_crc32c = crc32c(0..28): u32 LE
//! ```

use crate::codec::{
    build_encoded_sample_section, compress_framed_block, decode_origin_seq, decode_samples_page,
    decode_samples_page_into, decode_series_bitmap, decode_series_time_bounds,
    decompress_framed_block, encode_origin_seq, encode_series_bitmap, encode_series_time_bounds,
    upsert_lww, PageIndexEntry,
};
use crate::l0_part::{WindowQueryError, WindowQueryOutcome};
use hourwing_encoding::varint::{put_uvarint, put_varint, Reader};
use hourwing_faultfs::{read_exact_at, write_all_at, File, Fs, Open};
use hourwing_tablet_contract::coverage::TimeRange;
use hourwing_tablet_contract::engine::TimedSample;
use hourwing_tablet_contract::error::{ContractError, Result};
use hourwing_tablet_contract::format::PART_MAGIC;
use hourwing_tablet_contract::ids::{ReadWatermark, ScopeId, SeriesId, TabletId};
use hourwing_tablet_contract::parts::SingleScopePartMeta;
use std::collections::BTreeMap;
use std::path::Path;
use xxhash_rust::xxh3::xxh3_64_with_seed;

/// Fixed byte length of the `HWPART01` trailing footer.
pub const L1_FOOTER_LEN: usize = 32;
/// Version 2: columnar sample pages.
const L1_FORMAT_VERSION: u32 = 2;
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
    if samples.is_empty() {
        return Err(ContractError::InvalidArgument(
            "HWPART01 part requires at least one sample",
        ));
    }
    if fanout_pow2 > 0 {
        for s in &samples {
            if hash_shard_for_series(s.series_id, fanout_pow2) != shard_idx {
                return Err(ContractError::InvalidArgument(
                    "sample SeriesId does not belong to target hash_shard",
                ));
            }
        }
    }

    let encoded = build_encoded_sample_section(samples, params.zstd_level)?;
    let meta = SingleScopePartMeta {
        part_id: params.part_id,
        level: params.level,
        tablet_id: params.tablet_id,
        scope_id: params.scope_id,
        magic: *PART_MAGIC,
        time_window: encoded.time_range,
        hash_shard: params.hash_shard,
        series_bitmap: encoded.series_bitmap,
        series_time_bounds: encoded.series_time_bounds,
        sample_count: encoded.sample_count,
        min_origin: encoded.min_origin,
        max_origin: encoded.max_origin,
    };
    meta.validate()?;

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
    encode_origin_seq(&mut raw_meta, meta.min_origin);
    encode_origin_seq(&mut raw_meta, meta.max_origin);
    encode_series_bitmap(&mut raw_meta, &meta.series_bitmap)?;
    encode_series_time_bounds(
        &mut raw_meta,
        meta.time_window.min_ts,
        &meta.series_time_bounds,
    )?;
    put_uvarint(&mut raw_meta, encoded.page_entries.len() as u64);
    for p in &encoded.page_entries {
        p.encode(&mut raw_meta);
    }

    let compressed_meta = compress_framed_block(&raw_meta, params.zstd_level)?;
    let meta_offset = encoded.page_bytes.len() as u64;
    let meta_len = u32::try_from(compressed_meta.len())
        .map_err(|_| ContractError::InvalidArgument("L1 meta block exceeds u32"))?;
    let meta_crc = crc32c::crc32c(&compressed_meta);

    let mut file_bytes =
        Vec::with_capacity(encoded.page_bytes.len() + compressed_meta.len() + L1_FOOTER_LEN);
    file_bytes.extend_from_slice(&encoded.page_bytes);
    file_bytes.extend_from_slice(&compressed_meta);

    let mut footer = [0u8; L1_FOOTER_LEN];
    footer[0..8].copy_from_slice(&meta_offset.to_le_bytes());
    footer[8..12].copy_from_slice(&meta_len.to_le_bytes());
    footer[12..16].copy_from_slice(&meta_crc.to_le_bytes());
    footer[16..24].copy_from_slice(PART_MAGIC);
    footer[24..28].copy_from_slice(&0u32.to_le_bytes());
    let footer_crc = crc32c::crc32c(&footer[0..28]);
    footer[28..32].copy_from_slice(&footer_crc.to_le_bytes());
    file_bytes.extend_from_slice(&footer);

    Ok((file_bytes, meta))
}

/// Writes and durably `sync_all`s a new `HWPART01` L1+ single-scope part file at `path`.
pub fn write_l1_part_file<F: Fs>(
    fs: &F,
    path: &Path,
    params: L1PartBuildParams,
    samples: Vec<TimedSample>,
) -> Result<SingleScopePartMeta> {
    let (bytes, meta) = encode_l1_part_bytes(params, samples)?;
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

        let mut framed_meta = vec![0u8; meta_len];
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
        if version != L1_FORMAT_VERSION {
            return Err(ContractError::CorruptFormat(
                "unsupported L1 format version",
            ));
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
        if sample_count == 0 {
            return Err(ContractError::CorruptFormat("L1 sample_count is 0"));
        }
        let min_origin = decode_origin_seq(&mut r)?;
        let max_origin = decode_origin_seq(&mut r)?;
        let series_bitmap = decode_series_bitmap(&mut r)?;
        let series_time_bounds = decode_series_time_bounds(&mut r, time_window.min_ts)?;
        if series_bitmap.is_empty() || series_bitmap.len() != series_time_bounds.len() as u64 {
            return Err(ContractError::CorruptFormat(
                "L1 series_bitmap / series_time_bounds count mismatch",
            ));
        }

        let page_count = usize::try_from(
            r.uvarint()
                .map_err(|_| ContractError::CorruptFormat("L1 page_count"))?,
        )
        .map_err(|_| ContractError::CorruptFormat("L1 page_count overflow"))?;
        if page_count == 0 || page_count > (1 << 20) {
            return Err(ContractError::CorruptFormat("L1 page_count out of bounds"));
        }
        let mut pages = Vec::with_capacity(page_count.min(1024));
        for _ in 0..page_count {
            let p = PageIndexEntry::decode(&mut r)?;
            let end = p
                .rel_offset
                .checked_add(u64::from(p.byte_len))
                .ok_or(ContractError::CorruptFormat("L1 page offset overflow"))?;
            if end > meta_offset {
                return Err(ContractError::CorruptFormat(
                    "L1 page span intrudes into meta block",
                ));
            }
            pages.push(p);
        }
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
            series_time_bounds,
            sample_count,
            min_origin,
            max_origin,
        };
        meta.validate()?;

        Ok(Self {
            file,
            file_size,
            pages_end: meta_offset,
            meta,
            pages,
        })
    }

    #[inline]
    pub const fn meta(&self) -> &SingleScopePartMeta {
        &self.meta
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
        let end = page
            .rel_offset
            .checked_add(u64::from(page.byte_len))
            .ok_or(ContractError::CorruptFormat("L1 page read overflow"))?;
        if end > self.pages_end {
            return Err(ContractError::CorruptFormat("L1 page read out of bounds"));
        }
        scratch.resize(page.byte_len as usize, 0);
        read_exact_at(&self.file, scratch, page.rel_offset)
            .map_err(|e| ContractError::StorageIo(format!("read L1 data page: {e}")))?;
        decode_samples_page(page, scratch)
    }

    fn read_page_into(
        &self,
        page: &PageIndexEntry,
        scratch: &mut Vec<u8>,
        raw_buf: &mut Vec<u8>,
        out: &mut Vec<TimedSample>,
    ) -> Result<()> {
        let end = page
            .rel_offset
            .checked_add(u64::from(page.byte_len))
            .ok_or(ContractError::CorruptFormat("L1 page read overflow"))?;
        if end > self.pages_end {
            return Err(ContractError::CorruptFormat("L1 page read out of bounds"));
        }
        scratch.resize(page.byte_len as usize, 0);
        read_exact_at(&self.file, scratch, page.rel_offset)
            .map_err(|e| ContractError::StorageIo(format!("read L1 data page: {e}")))?;
        decode_samples_page_into(page, scratch, raw_buf, out)
    }

    /// Reads and verifies ALL samples stored in this L1+ part (used during compaction / hash-splitting).
    pub fn read_all_samples(&self) -> Result<Vec<TimedSample>> {
        let mut out = Vec::with_capacity(self.meta.sample_count as usize);
        let mut scratch = Vec::new();
        let mut raw_buf = Vec::new();
        for page in &self.pages {
            self.read_page_into(page, &mut scratch, &mut raw_buf, &mut out)?;
        }
        if out.len() as u64 != self.meta.sample_count {
            return Err(ContractError::CorruptFormat(
                "L1 decoded sample_count mismatches metadata",
            ));
        }
        Ok(out)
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
        if let Ok(pos) = self
            .meta
            .series_time_bounds
            .binary_search_by_key(&series_id, |b| b.series_id)
        {
            if self.meta.series_time_bounds[pos]
                .time_range
                .intersect(range)
                .is_none()
            {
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
            let page_visible = whole_part_visible || page.is_fully_visible_at(watermark);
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
            let page_visible = whole_part_visible || page.is_fully_visible_at(watermark);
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
    use hourwing_tablet_contract::ids::{Epoch, OriginSeq, SlotId, TabletSeq};
    use hourwing_tablet_contract::SampleValue;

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

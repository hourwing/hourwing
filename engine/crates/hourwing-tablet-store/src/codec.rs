// SPDX-License-Identifier: Apache-2.0
//! Lossless sample, zstd columnar page, `SeriesIdBitmap`, and per-series `[min_ts, max_ts]`
//! codecs shared by `HWTBL0P1` L0 parts, `HWPART01` L1+ parts, and shared WAL payloads.

mod page;

use self::page::PageEncoder;
use hourwing_encoding::varint::{
    put_len_bytes, put_uvarint, put_varint, uvarint_len, zigzag, Reader,
};
use hourwing_tablet_contract::coverage::TimeRange;
use hourwing_tablet_contract::engine::{
    validate_exemplar_labels, LogicalSliceChunk, LogicalSliceSelector, TimedExemplar, TimedSample,
    MAX_EXEMPLAR_LABEL_RUNES,
};
use hourwing_tablet_contract::error::{ContractError, Result};
use hourwing_tablet_contract::format::protocol_digest;
use hourwing_tablet_contract::ids::{Epoch, OriginSeq, ReadWatermark, SeriesId, SlotId, TabletSeq};
use hourwing_tablet_contract::parts::{SeriesIdBitmap, SeriesTimeBounds};
use hourwing_tablet_contract::series::CanonicalLabel;
use hourwing_tablet_contract::{Histogram, HistogramCounts, ResetHint, SampleValue, Span};
use roaring::RoaringTreemap;
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::sync::Arc;

/// Maximum samples packed into a single encoded part page.
pub const MAX_SAMPLES_PER_PAGE: usize = 2048;
// One L0 section or L1 part must fit the existing reader limits.
const MAX_PART_PAGES: usize = 1 << 20;
const MAX_SERIES_TIME_BOUNDS: usize = 1 << 22;
/// Target uncompressed byte budget before flushing a page.
pub const TARGET_PAGE_RAW_BYTES: usize = 48 * 1024;
/// Hard upper bound on decompressed page size to guard against corrupt inputs (`16 MiB`).
pub const MAX_DECOMPRESSED_PAGE_BYTES: usize = 16 * 1024 * 1024;
/// Hard upper bound on decompressed index/manifest payloads (`64 MiB`).
pub const MAX_DECOMPRESSED_META_BYTES: usize = 64 * 1024 * 1024;
/// Inclusive limit per histogram vector (spans, custom bounds, deltas or counts).
const MAX_HISTOGRAM_ELEMENTS: usize = 1 << 16;

thread_local! {
    static ZSTD_DECOMPRESSOR: RefCell<Option<zstd::bulk::Decompressor<'static>>> =
        const { RefCell::new(None) };
}

#[inline]
pub(crate) const fn normalize_zstd_level(level: i32) -> i32 {
    if level == 0 {
        1
    } else {
        level
    }
}

fn zstd_compress_with(
    compressor: &mut zstd::bulk::Compressor<'_>,
    raw: &[u8],
    out: &mut Vec<u8>,
) -> Result<usize> {
    let bound = raw.len().saturating_add(raw.len() >> 7).saturating_add(128);
    if out.len() < bound {
        out.resize(bound, 0);
    }
    match compressor.compress_to_buffer(raw, out) {
        Ok(n) => Ok(n),
        Err(_) => {
            let fallback = compressor
                .compress(raw)
                .map_err(|_| ContractError::CorruptFormat("zstd compression failed"))?;
            let n = fallback.len();
            if out.len() < n {
                out.resize(n, 0);
            }
            out[..n].copy_from_slice(&fallback);
            Ok(n)
        }
    }
}

fn zstd_decompress_into(src: &[u8], expected_len: usize, out: &mut Vec<u8>) -> Result<()> {
    out.resize(expected_len, 0);
    let written = ZSTD_DECOMPRESSOR.with(|cell| {
        let mut guard = cell.borrow_mut();
        let decompressor = match guard.as_mut() {
            Some(d) => d,
            None => {
                let d = zstd::bulk::Decompressor::new()
                    .map_err(|_| ContractError::CorruptFormat("zstd decompressor init failed"))?;
                guard.insert(d)
            }
        };
        decompressor
            .decompress_to_buffer(src, out)
            .map_err(|_| ContractError::CorruptFormat("zstd decompression failed"))
    })?;
    if written != expected_len {
        return Err(ContractError::CorruptFormat("decompressed length mismatch"));
    }
    Ok(())
}

/// Summary of one independently checksummed, zstd-compressed data page inside an L0 section or L1+ part.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PageIndexEntry {
    pub first_sid: SeriesId,
    pub last_sid: SeriesId,
    pub min_ts: i64,
    pub max_ts: i64,
    pub min_origin: OriginSeq,
    pub max_origin: OriginSeq,
    /// Byte offset relative to the owning section's `page_offset` (L0) or start of file `0` (L1+).
    pub rel_offset: u64,
    /// Encoded on-disk byte length of the page frame.
    pub byte_len: u32,
    pub sample_count: u32,
    /// CRC32C of the on-disk page bytes `[rel_offset .. rel_offset + byte_len)`.
    pub crc32c: u32,
}

impl PageIndexEntry {
    #[inline]
    pub const fn is_fully_visible_at(&self, watermark: ReadWatermark) -> bool {
        hourwing_tablet_contract::parts::origin_bounds_fully_visible(
            self.min_origin,
            self.max_origin,
            watermark,
        )
    }

    #[inline]
    pub fn overlaps_time(&self, window: TimeRange) -> bool {
        self.min_ts <= window.max_ts && window.min_ts <= self.max_ts
    }

    #[inline]
    pub fn contains_sid(&self, sid: SeriesId) -> bool {
        sid.0 >= self.first_sid.0 && sid.0 <= self.last_sid.0
    }

    pub fn encode(&self, out: &mut Vec<u8>) {
        put_uvarint(out, self.first_sid.0);
        put_uvarint(out, self.last_sid.0.saturating_sub(self.first_sid.0));
        put_varint(out, self.min_ts);
        put_uvarint(out, self.max_ts.wrapping_sub(self.min_ts) as u64);
        encode_origin_seq(out, self.min_origin);
        encode_origin_seq(out, self.max_origin);
        put_uvarint(out, self.rel_offset);
        put_uvarint(out, u64::from(self.byte_len));
        put_uvarint(out, u64::from(self.sample_count));
        out.extend_from_slice(&self.crc32c.to_le_bytes());
    }

    pub fn decode(r: &mut Reader<'_>) -> Result<Self> {
        let first_raw = r
            .uvarint()
            .map_err(|_| ContractError::CorruptFormat("PageIndexEntry first_sid"))?;
        let sid_span = r
            .uvarint()
            .map_err(|_| ContractError::CorruptFormat("PageIndexEntry sid_span"))?;
        let last_raw = first_raw
            .checked_add(sid_span)
            .ok_or(ContractError::CorruptFormat("PageIndexEntry sid overflow"))?;
        let first_sid = SeriesId::try_from_raw(first_raw)?;
        let last_sid = SeriesId::try_from_raw(last_raw)?;

        let min_ts = r
            .varint()
            .map_err(|_| ContractError::CorruptFormat("PageIndexEntry min_ts"))?;
        let ts_span = r
            .uvarint()
            .map_err(|_| ContractError::CorruptFormat("PageIndexEntry ts_span"))?;
        let max_ts = (min_ts as u64).wrapping_add(ts_span) as i64;
        if min_ts > max_ts {
            return Err(ContractError::CorruptFormat(
                "PageIndexEntry min_ts > max_ts",
            ));
        }

        let min_origin = decode_origin_seq(r)?;
        let max_origin = decode_origin_seq(r)?;
        if min_origin > max_origin {
            return Err(ContractError::CorruptFormat(
                "PageIndexEntry min_origin > max_origin",
            ));
        }

        let rel_offset = r
            .uvarint()
            .map_err(|_| ContractError::CorruptFormat("PageIndexEntry rel_offset"))?;
        let byte_len = u32::try_from(
            r.uvarint()
                .map_err(|_| ContractError::CorruptFormat("PageIndexEntry byte_len"))?,
        )
        .map_err(|_| ContractError::CorruptFormat("PageIndexEntry byte_len overflow"))?;
        let sample_count = u32::try_from(
            r.uvarint()
                .map_err(|_| ContractError::CorruptFormat("PageIndexEntry sample_count"))?,
        )
        .map_err(|_| ContractError::CorruptFormat("PageIndexEntry sample_count overflow"))?;
        if sample_count == 0 || sample_count as usize > MAX_SAMPLES_PER_PAGE {
            return Err(ContractError::CorruptFormat(
                "PageIndexEntry sample_count out of bounds",
            ));
        }
        let crc32c = r
            .u32_le()
            .map_err(|_| ContractError::CorruptFormat("PageIndexEntry crc32c"))?;

        Ok(Self {
            first_sid,
            last_sid,
            min_ts,
            max_ts,
            min_origin,
            max_origin,
            rel_offset,
            byte_len,
            sample_count,
            crc32c,
        })
    }
}

#[inline]
pub fn encode_origin_seq(out: &mut Vec<u8>, origin: OriginSeq) {
    put_uvarint(out, origin.epoch);
    put_uvarint(out, origin.tablet_seq);
    put_uvarint(out, u64::from(origin.ordinal));
}

#[inline]
pub fn decode_origin_seq(r: &mut Reader<'_>) -> Result<OriginSeq> {
    let epoch = r
        .uvarint()
        .map_err(|_| ContractError::CorruptFormat("OriginSeq epoch varint"))?;
    let tablet_seq = r
        .uvarint()
        .map_err(|_| ContractError::CorruptFormat("OriginSeq tablet_seq varint"))?;
    let ordinal = u32::try_from(
        r.uvarint()
            .map_err(|_| ContractError::CorruptFormat("OriginSeq ordinal varint"))?,
    )
    .map_err(|_| ContractError::CorruptFormat("OriginSeq ordinal overflow"))?;
    Ok(OriginSeq::new(Epoch(epoch), TabletSeq(tablet_seq), ordinal))
}

/// Encodes a [`SampleValue`] bit-losslessly (preserving `-0.0`, `NaN` payloads, and all histogram fields).
#[inline]
pub fn encode_sample_value(out: &mut Vec<u8>, value: &SampleValue) {
    match value {
        SampleValue::Float(v) => {
            // Append the tag and the original IEEE 754 bits with one capacity check.
            let mut bytes = [0u8; 9];
            bytes[1..].copy_from_slice(&v.to_bits().to_le_bytes());
            out.extend_from_slice(&bytes);
        }
        SampleValue::Histogram(h) => encode_histogram(out, h),
    }
}

fn encode_histogram(out: &mut Vec<u8>, h: &Histogram) {
    out.push(1u8);
    put_varint(out, i64::from(h.schema));
    out.extend_from_slice(&h.zero_threshold.to_bits().to_le_bytes());
    out.extend_from_slice(&h.sum.to_bits().to_le_bytes());
    out.push(h.reset_hint as u8);

    put_uvarint(out, h.positive_spans.len() as u64);
    for sp in &h.positive_spans {
        put_varint(out, i64::from(sp.offset));
        put_uvarint(out, u64::from(sp.length));
    }

    put_uvarint(out, h.negative_spans.len() as u64);
    for sp in &h.negative_spans {
        put_varint(out, i64::from(sp.offset));
        put_uvarint(out, u64::from(sp.length));
    }

    put_uvarint(out, h.custom_values.len() as u64);
    for &cv in &h.custom_values {
        out.extend_from_slice(&cv.to_bits().to_le_bytes());
    }

    match &h.counts {
        HistogramCounts::Integer {
            count,
            zero_count,
            positive_deltas,
            negative_deltas,
        } => {
            out.push(0u8);
            put_uvarint(out, *count);
            put_uvarint(out, *zero_count);
            put_uvarint(out, positive_deltas.len() as u64);
            for &d in positive_deltas {
                put_varint(out, d);
            }
            put_uvarint(out, negative_deltas.len() as u64);
            for &d in negative_deltas {
                put_varint(out, d);
            }
        }
        HistogramCounts::Float {
            count,
            zero_count,
            positive_counts,
            negative_counts,
        } => {
            out.push(1u8);
            out.extend_from_slice(&count.to_bits().to_le_bytes());
            out.extend_from_slice(&zero_count.to_bits().to_le_bytes());
            put_uvarint(out, positive_counts.len() as u64);
            for &c in positive_counts {
                out.extend_from_slice(&c.to_bits().to_le_bytes());
            }
            put_uvarint(out, negative_counts.len() as u64);
            for &c in negative_counts {
                out.extend_from_slice(&c.to_bits().to_le_bytes());
            }
        }
    }
}

fn decode_spans(r: &mut Reader<'_>) -> Result<Vec<Span>> {
    let n = usize::try_from(
        r.uvarint()
            .map_err(|_| ContractError::CorruptFormat("histogram span count"))?,
    )
    .map_err(|_| ContractError::CorruptFormat("histogram span count overflow"))?;
    if n > MAX_HISTOGRAM_ELEMENTS {
        return Err(ContractError::CorruptFormat(
            "histogram span count exceeds limit",
        ));
    }
    let mut out = Vec::with_capacity(n);
    for _ in 0..n {
        let offset = i32::try_from(
            r.varint()
                .map_err(|_| ContractError::CorruptFormat("histogram span offset"))?,
        )
        .map_err(|_| ContractError::CorruptFormat("histogram span offset overflow"))?;
        let length = u32::try_from(
            r.uvarint()
                .map_err(|_| ContractError::CorruptFormat("histogram span length"))?,
        )
        .map_err(|_| ContractError::CorruptFormat("histogram span length overflow"))?;
        out.push(Span { offset, length });
    }
    Ok(out)
}

fn decode_f64_bits(r: &mut Reader<'_>) -> Result<f64> {
    let bits = r
        .u64_le()
        .map_err(|_| ContractError::CorruptFormat("truncated f64 bits"))?;
    Ok(f64::from_bits(bits))
}

/// Decodes a bit-exact [`SampleValue`].
pub fn decode_sample_value(r: &mut Reader<'_>) -> Result<SampleValue> {
    let tag = r
        .u8()
        .map_err(|_| ContractError::CorruptFormat("truncated SampleValue tag"))?;
    match tag {
        0 => Ok(SampleValue::Float(decode_f64_bits(r)?)),
        1 => {
            let schema = i32::try_from(
                r.varint()
                    .map_err(|_| ContractError::CorruptFormat("histogram schema"))?,
            )
            .map_err(|_| ContractError::CorruptFormat("histogram schema overflow"))?;
            let zero_threshold = decode_f64_bits(r)?;
            let sum = decode_f64_bits(r)?;
            let reset_hint = match r
                .u8()
                .map_err(|_| ContractError::CorruptFormat("histogram reset_hint"))?
            {
                0 => ResetHint::Unknown,
                1 => ResetHint::Yes,
                2 => ResetHint::No,
                3 => ResetHint::Gauge,
                _ => return Err(ContractError::CorruptFormat("invalid histogram reset_hint")),
            };
            let positive_spans = decode_spans(r)?;
            let negative_spans = decode_spans(r)?;

            let n_custom = usize::try_from(
                r.uvarint()
                    .map_err(|_| ContractError::CorruptFormat("histogram custom_values len"))?,
            )
            .map_err(|_| ContractError::CorruptFormat("histogram custom_values overflow"))?;
            if n_custom > MAX_HISTOGRAM_ELEMENTS {
                return Err(ContractError::CorruptFormat(
                    "histogram custom_values exceeds limit",
                ));
            }
            let mut custom_values = Vec::with_capacity(n_custom);
            for _ in 0..n_custom {
                custom_values.push(decode_f64_bits(r)?);
            }

            let counts_tag = r
                .u8()
                .map_err(|_| ContractError::CorruptFormat("histogram counts tag"))?;
            let counts =
                match counts_tag {
                    0 => {
                        let count = r
                            .uvarint()
                            .map_err(|_| ContractError::CorruptFormat("histogram int count"))?;
                        let zero_count = r.uvarint().map_err(|_| {
                            ContractError::CorruptFormat("histogram int zero_count")
                        })?;
                        let n_pos = usize::try_from(r.uvarint().map_err(|_| {
                            ContractError::CorruptFormat("histogram pos_deltas len")
                        })?)
                        .map_err(|_| {
                            ContractError::CorruptFormat("histogram pos_deltas overflow")
                        })?;
                        if n_pos > MAX_HISTOGRAM_ELEMENTS {
                            return Err(ContractError::CorruptFormat(
                                "histogram pos_deltas exceeds limit",
                            ));
                        }
                        let mut positive_deltas = Vec::with_capacity(n_pos);
                        for _ in 0..n_pos {
                            positive_deltas.push(r.varint().map_err(|_| {
                                ContractError::CorruptFormat("histogram pos_delta")
                            })?);
                        }

                        let n_neg = usize::try_from(r.uvarint().map_err(|_| {
                            ContractError::CorruptFormat("histogram neg_deltas len")
                        })?)
                        .map_err(|_| {
                            ContractError::CorruptFormat("histogram neg_deltas overflow")
                        })?;
                        if n_neg > MAX_HISTOGRAM_ELEMENTS {
                            return Err(ContractError::CorruptFormat(
                                "histogram neg_deltas exceeds limit",
                            ));
                        }
                        let mut negative_deltas = Vec::with_capacity(n_neg);
                        for _ in 0..n_neg {
                            negative_deltas.push(r.varint().map_err(|_| {
                                ContractError::CorruptFormat("histogram neg_delta")
                            })?);
                        }
                        HistogramCounts::Integer {
                            count,
                            zero_count,
                            positive_deltas,
                            negative_deltas,
                        }
                    }
                    1 => {
                        let count = decode_f64_bits(r)?;
                        let zero_count = decode_f64_bits(r)?;
                        let n_pos = usize::try_from(r.uvarint().map_err(|_| {
                            ContractError::CorruptFormat("histogram pos_counts len")
                        })?)
                        .map_err(|_| {
                            ContractError::CorruptFormat("histogram pos_counts overflow")
                        })?;
                        if n_pos > MAX_HISTOGRAM_ELEMENTS {
                            return Err(ContractError::CorruptFormat(
                                "histogram pos_counts exceeds limit",
                            ));
                        }
                        let mut positive_counts = Vec::with_capacity(n_pos);
                        for _ in 0..n_pos {
                            positive_counts.push(decode_f64_bits(r)?);
                        }

                        let n_neg = usize::try_from(r.uvarint().map_err(|_| {
                            ContractError::CorruptFormat("histogram neg_counts len")
                        })?)
                        .map_err(|_| {
                            ContractError::CorruptFormat("histogram neg_counts overflow")
                        })?;
                        if n_neg > MAX_HISTOGRAM_ELEMENTS {
                            return Err(ContractError::CorruptFormat(
                                "histogram neg_counts exceeds limit",
                            ));
                        }
                        let mut negative_counts = Vec::with_capacity(n_neg);
                        for _ in 0..n_neg {
                            negative_counts.push(decode_f64_bits(r)?);
                        }
                        HistogramCounts::Float {
                            count,
                            zero_count,
                            positive_counts,
                            negative_counts,
                        }
                    }
                    _ => return Err(ContractError::CorruptFormat("unknown histogram counts tag")),
                };

            Ok(SampleValue::Histogram(Arc::new(Histogram {
                schema,
                zero_threshold,
                sum,
                reset_hint,
                positive_spans,
                negative_spans,
                custom_values,
                counts,
            })))
        }
        _ => Err(ContractError::CorruptFormat("unknown SampleValue tag")),
    }
}

#[inline]
fn encode_time_and_origin(out: &mut Vec<u8>, sample: &TimedSample) {
    put_varint(out, sample.timestamp_ms);
    put_varint(out, sample.start_timestamp_ms);
    encode_origin_seq(out, sample.origin);
}

/// Encodes one standalone [`TimedSample`].
pub fn encode_timed_sample(out: &mut Vec<u8>, sample: &TimedSample) {
    put_uvarint(out, sample.series_id.0);
    encode_time_and_origin(out, sample);
    encode_sample_value(out, &sample.value);
}

type SampleTiming = (i64, i64, OriginSeq);

fn timing(sample: &TimedSample) -> SampleTiming {
    (
        sample.timestamp_ms,
        sample.start_timestamp_ms,
        sample.origin,
    )
}

#[inline]
fn put_uvarint_buf(buf: &mut [u8], pos: &mut usize, mut v: u64) {
    while v >= 0x80 {
        buf[*pos] = (v as u8) | 0x80;
        *pos += 1;
        v >>= 7;
    }
    buf[*pos] = v as u8;
    *pos += 1;
}

#[inline]
fn encode_compact_float_middle(
    buf: &mut [u8; 48],
    timestamp_ms: i64,
    start_timestamp_ms: i64,
    origin: OriginSeq,
) -> usize {
    let mut pos = 0usize;
    put_uvarint_buf(buf, &mut pos, zigzag(timestamp_ms));
    put_uvarint_buf(buf, &mut pos, zigzag(start_timestamp_ms));
    put_uvarint_buf(buf, &mut pos, origin.epoch);
    put_uvarint_buf(buf, &mut pos, origin.tablet_seq);
    put_uvarint_buf(buf, &mut pos, u64::from(origin.ordinal));
    buf[pos] = 0u8; // SampleValue::Float tag
    pos + 1
}

/// Encodes homogeneous float samples sharing `(timestamp_ms, start_timestamp_ms, origin)` into
/// the exact bit-for-bit byte layout produced by [`encode_timed_samples`].
#[inline]
pub fn encode_compact_float_samples(
    out: &mut Vec<u8>,
    timestamp_ms: i64,
    start_timestamp_ms: i64,
    origin: OriginSeq,
    rows: &[(SeriesId, f64)],
) {
    let mut middle = [0u8; 48];
    let mid_len =
        encode_compact_float_middle(&mut middle, timestamp_ms, start_timestamp_ms, origin);
    let mid = &middle[..mid_len];
    out.reserve(rows.len().saturating_mul(18 + mid.len()));
    let mut row_buf = [0u8; 64];
    for &(series_id, value) in rows {
        let mut pos = 0usize;
        put_uvarint_buf(&mut row_buf, &mut pos, series_id.0);
        row_buf[pos..pos + mid.len()].copy_from_slice(mid);
        pos += mid.len();
        row_buf[pos..pos + 8].copy_from_slice(&value.to_bits().to_le_bytes());
        pos += 8;
        out.extend_from_slice(&row_buf[..pos]);
    }
}

/// Encodes homogeneous float samples sharing `(timestamp_ms, start_timestamp_ms, origin)` into
/// the exact bit-for-bit byte layout produced by [`encode_timed_samples`], enforcing `check_size`
/// after every row.
#[inline]
pub fn encode_compact_float_samples_limited<E>(
    out: &mut Vec<u8>,
    timestamp_ms: i64,
    start_timestamp_ms: i64,
    origin: OriginSeq,
    rows: &[(SeriesId, f64)],
    check_size: impl Fn(&[u8]) -> std::result::Result<(), E>,
) -> std::result::Result<(), E> {
    let mut middle = [0u8; 48];
    let mid_len =
        encode_compact_float_middle(&mut middle, timestamp_ms, start_timestamp_ms, origin);
    let mid = &middle[..mid_len];
    let mut row_buf = [0u8; 64];
    for &(series_id, value) in rows {
        let mut pos = 0usize;
        put_uvarint_buf(&mut row_buf, &mut pos, series_id.0);
        row_buf[pos..pos + mid.len()].copy_from_slice(mid);
        pos += mid.len();
        row_buf[pos..pos + 8].copy_from_slice(&value.to_bits().to_le_bytes());
        pos += 8;
        out.extend_from_slice(&row_buf[..pos]);
        check_size(out)?;
    }
    Ok(())
}

/// Encodes `(slot: u16_le, local: uvarint, value_bits: u64_le)` pairs for compact WAL frames.
#[inline]
pub(crate) fn encode_wal_compact_float_pairs(out: &mut Vec<u8>, rows: &[(SeriesId, f64)]) {
    out.reserve(rows.len().saturating_mul(13));
    let mut row_buf = [0u8; 20];
    for &(series_id, value) in rows {
        row_buf[0..2].copy_from_slice(&series_id.slot().0.to_le_bytes());
        let mut pos = 2usize;
        put_uvarint_buf(&mut row_buf, &mut pos, series_id.local());
        row_buf[pos..pos + 8].copy_from_slice(&value.to_bits().to_le_bytes());
        out.extend_from_slice(&row_buf[..pos + 8]);
    }
}

/// Decodes `n_samples` `(slot, local, f64)` pairs using shared `(timestamp_ms, start_timestamp_ms, origin)`.
pub(crate) fn decode_wal_compact_float_pairs(
    r: &mut Reader<'_>,
    n_samples: usize,
    timestamp_ms: i64,
    start_timestamp_ms: i64,
    origin: OriginSeq,
) -> Result<Vec<TimedSample>> {
    let mut samples = Vec::with_capacity(n_samples.min(4096));
    for _ in 0..n_samples {
        let slot_bytes = r
            .bytes(2)
            .map_err(|_| ContractError::CorruptFormat("compact WAL series slot"))?;
        let slot = SlotId::new(u16::from_le_bytes([slot_bytes[0], slot_bytes[1]]))?;
        let local = r
            .uvarint()
            .map_err(|_| ContractError::CorruptFormat("compact WAL series local"))?;
        let series_id = SeriesId::encode(slot, local)?;
        let bits = r
            .u64_le()
            .map_err(|_| ContractError::CorruptFormat("compact WAL float value"))?;
        samples.push(TimedSample {
            series_id,
            timestamp_ms,
            start_timestamp_ms,
            value: SampleValue::Float(f64::from_bits(bits)),
            origin,
        });
    }
    Ok(samples)
}

/// Encodes homogeneous float samples into the compact WAL format (`WAL_FLAG_COMPACT_FLOATS`):
/// one shared `(timestamp_ms, start_timestamp_ms, origin)` header followed by
/// `(slot: u16_le, local: uvarint, value_bits: u64_le)` per row.
#[inline]
pub(crate) fn encode_wal_compact_float_rows(
    out: &mut Vec<u8>,
    timestamp_ms: i64,
    start_timestamp_ms: i64,
    origin: OriginSeq,
    rows: &[(SeriesId, f64)],
) {
    put_varint(out, timestamp_ms);
    put_varint(out, start_timestamp_ms);
    encode_origin_seq(out, origin);
    encode_wal_compact_float_pairs(out, rows);
}

/// Decodes `n_samples` compact WAL float rows (`WAL_FLAG_COMPACT_FLOATS`) back into lossless
/// [`TimedSample`] entries.
pub(crate) fn decode_wal_compact_float_rows(
    r: &mut Reader<'_>,
    n_samples: usize,
) -> Result<Vec<TimedSample>> {
    let timestamp_ms = r
        .varint()
        .map_err(|_| ContractError::CorruptFormat("compact WAL timestamp_ms"))?;
    let start_timestamp_ms = r
        .varint()
        .map_err(|_| ContractError::CorruptFormat("compact WAL start_timestamp_ms"))?;
    let origin = decode_origin_seq(r)?;
    decode_wal_compact_float_pairs(r, n_samples, timestamp_ms, start_timestamp_ms, origin)
}

/// Append a frame without changing its standalone sample encoding. The first
/// two timestamps and origins select the loop. Every cache hit inside that
/// loop must still match all five fields.
#[inline]
pub fn encode_timed_samples<E>(
    out: &mut Vec<u8>,
    samples: &[TimedSample],
    validate: impl Fn(&SampleValue) -> std::result::Result<(), E>,
    check_size: impl Fn(&[u8]) -> std::result::Result<(), E>,
) -> std::result::Result<(), E> {
    if matches!(samples, [first, second, ..] if timing(first) == timing(second)) {
        out.reserve(samples.len().saturating_mul(32));
        let mut encoder = TimedSampleEncoder::new(out);
        for sample in samples {
            validate(&sample.value)?;
            check_size(encoder.append(sample))?;
        }
    } else {
        for sample in samples {
            validate(&sample.value)?;
            encode_timed_sample(out, sample);
            check_size(out)?;
        }
    }
    Ok(())
}

/// Appends standalone samples to one WAL or replication frame. A scrape often
/// repeats the five varints between the series ID and the value across many IDs.
struct TimedSampleEncoder<'a> {
    out: &'a mut Vec<u8>,
    cached_key: Option<SampleTiming>,
    cached_buf: [u8; 48],
    cached_len: usize,
}

impl<'a> TimedSampleEncoder<'a> {
    fn new(out: &'a mut Vec<u8>) -> Self {
        Self {
            out,
            cached_key: None,
            cached_buf: [0u8; 48],
            cached_len: 0,
        }
    }

    /// Returns the entire output so callers can enforce their per-row byte limit.
    #[inline]
    fn append(&mut self, sample: &TimedSample) -> &[u8] {
        put_uvarint(self.out, sample.series_id.0);
        let key = timing(sample);
        if self.cached_key == Some(key) {
            self.out
                .extend_from_slice(&self.cached_buf[..self.cached_len]);
        } else {
            let start = self.out.len();
            encode_time_and_origin(self.out, sample);
            let encoded = &self.out[start..];
            if encoded.len() <= self.cached_buf.len() {
                self.cached_buf[..encoded.len()].copy_from_slice(encoded);
                self.cached_len = encoded.len();
                self.cached_key = Some(key);
            } else {
                self.cached_key = None;
            }
        }
        encode_sample_value(self.out, &sample.value);
        self.out
    }
}

#[inline]
fn decode_sample_id(r: &mut Reader<'_>) -> Result<SeriesId> {
    let sid_raw = r
        .uvarint()
        .map_err(|_| ContractError::CorruptFormat("TimedSample series_id"))?;
    SeriesId::try_from_raw(sid_raw)
}

#[inline]
fn decode_time_and_origin(r: &mut Reader<'_>) -> Result<SampleTiming> {
    let timestamp_ms = r
        .varint()
        .map_err(|_| ContractError::CorruptFormat("TimedSample timestamp_ms"))?;
    let start_timestamp_ms = r
        .varint()
        .map_err(|_| ContractError::CorruptFormat("TimedSample start_timestamp_ms"))?;
    Ok((timestamp_ms, start_timestamp_ms, decode_origin_seq(r)?))
}

#[inline]
fn finish_timed_sample(
    r: &mut Reader<'_>,
    series_id: SeriesId,
    (timestamp_ms, start_timestamp_ms, origin): SampleTiming,
) -> Result<TimedSample> {
    Ok(TimedSample {
        series_id,
        timestamp_ms,
        start_timestamp_ms,
        value: decode_sample_value(r)?,
        origin,
    })
}

/// Target uncompressed size per framed zstd chunk inside an L0/L1 exemplar block (`256 KiB`).
const TARGET_EXEMPLAR_CHUNK_RAW_BYTES: usize = 256 * 1024;
const MAX_EXEMPLAR_CHUNKS: usize = 1 << 16;

/// Encodes one standalone [`TimedExemplar`] into `out`.
pub fn encode_timed_exemplar(out: &mut Vec<u8>, ex: &TimedExemplar) {
    put_uvarint(out, ex.series_id.0);
    put_varint(out, ex.timestamp_ms);
    out.extend_from_slice(&ex.value.to_bits().to_le_bytes());
    encode_origin_seq(out, ex.origin);
    put_uvarint(out, ex.labels.len() as u64);
    for lbl in &ex.labels {
        put_len_bytes(out, lbl.name.as_bytes());
        put_len_bytes(out, lbl.value.as_bytes());
    }
}

/// Decodes and validates one standalone [`TimedExemplar`].
pub fn decode_timed_exemplar(r: &mut Reader<'_>) -> Result<TimedExemplar> {
    let raw_id = r
        .uvarint()
        .map_err(|_| ContractError::CorruptFormat("TimedExemplar series_id"))?;
    let series_id = SeriesId::try_from_raw(raw_id)?;
    let timestamp_ms = r
        .varint()
        .map_err(|_| ContractError::CorruptFormat("TimedExemplar timestamp_ms"))?;
    let v_bytes = r
        .bytes(8)
        .map_err(|_| ContractError::CorruptFormat("TimedExemplar value"))?;
    let value = f64::from_bits(u64::from_le_bytes([
        v_bytes[0], v_bytes[1], v_bytes[2], v_bytes[3], v_bytes[4], v_bytes[5], v_bytes[6],
        v_bytes[7],
    ]));
    let origin = decode_origin_seq(r)?;
    let n_labels = usize::try_from(
        r.uvarint()
            .map_err(|_| ContractError::CorruptFormat("TimedExemplar label count"))?,
    )
    .map_err(|_| ContractError::CorruptFormat("TimedExemplar label count overflow"))?;
    if n_labels > MAX_EXEMPLAR_LABEL_RUNES {
        return Err(ContractError::CorruptFormat(
            "TimedExemplar label count exceeds limit",
        ));
    }
    let mut labels = Vec::with_capacity(n_labels);
    for _ in 0..n_labels {
        let name_raw = r
            .len_bytes()
            .map_err(|_| ContractError::CorruptFormat("TimedExemplar label name"))?;
        let val_raw = r
            .len_bytes()
            .map_err(|_| ContractError::CorruptFormat("TimedExemplar label value"))?;
        let name = std::str::from_utf8(name_raw)
            .map_err(|_| ContractError::CorruptFormat("TimedExemplar label name UTF-8"))?;
        let val = std::str::from_utf8(val_raw)
            .map_err(|_| ContractError::CorruptFormat("TimedExemplar label value UTF-8"))?;
        labels.push(CanonicalLabel::new(name, val)?);
    }
    validate_exemplar_labels(&labels)?;
    Ok(TimedExemplar {
        series_id,
        timestamp_ms,
        value,
        labels,
        origin,
    })
}

/// Sorts exemplars deterministically and deduplicates exact duplicates within the same
/// `(epoch, tablet_seq)` while preserving distinct sequence versions for historical cuts.
pub fn compact_exemplar_versions(mut exemplars: Vec<TimedExemplar>) -> Vec<TimedExemplar> {
    if exemplars.len() <= 1 {
        return exemplars;
    }
    exemplars.sort_by(|a, b| {
        a.series_id
            .cmp(&b.series_id)
            .then_with(|| a.cmp_order(b))
            .then_with(|| a.origin.epoch.cmp(&b.origin.epoch))
            .then_with(|| a.origin.tablet_seq.cmp(&b.origin.tablet_seq))
            .then_with(|| a.origin.ordinal.cmp(&b.origin.ordinal))
    });
    exemplars.dedup_by(|later, kept| {
        if later.same_point(kept)
            && later.origin.epoch == kept.origin.epoch
            && later.origin.tablet_seq == kept.origin.tablet_seq
        {
            std::mem::swap(kept, later);
            true
        } else {
            false
        }
    });
    exemplars
}

/// Encodes a non-empty slice of exemplars as chunked zstd framed blocks directly into `out`.
pub(crate) fn encode_exemplar_block(
    out: &mut Vec<u8>,
    exemplars: &[TimedExemplar],
    zstd_level: i32,
) -> Result<()> {
    if exemplars.is_empty() {
        return Ok(());
    }
    let mut chunks: Vec<Vec<u8>> = Vec::new();
    let mut cur_rows: Vec<&TimedExemplar> = Vec::new();
    let mut cur_est = 0usize;
    let flush_chunk = |rows: &mut Vec<&TimedExemplar>, chunks: &mut Vec<Vec<u8>>| {
        if rows.is_empty() {
            return;
        }
        let mut raw = Vec::with_capacity(rows.len() * 64);
        put_uvarint(&mut raw, rows.len() as u64);
        for ex in rows.drain(..) {
            encode_timed_exemplar(&mut raw, ex);
        }
        chunks.push(raw);
    };
    for ex in exemplars {
        let est = 40
            + ex.labels
                .iter()
                .map(|l| l.name.len() + l.value.len() + 4)
                .sum::<usize>();
        if !cur_rows.is_empty() && cur_est + est > TARGET_EXEMPLAR_CHUNK_RAW_BYTES {
            flush_chunk(&mut cur_rows, &mut chunks);
            cur_est = 0;
        }
        cur_rows.push(ex);
        cur_est += est;
    }
    flush_chunk(&mut cur_rows, &mut chunks);
    if chunks.len() > MAX_EXEMPLAR_CHUNKS {
        return Err(ContractError::InvalidArgument(
            "exemplar block chunk count exceeds limit",
        ));
    }
    put_uvarint(out, chunks.len() as u64);
    for raw in chunks {
        let mut framed = Vec::new();
        append_framed_block(&mut framed, &raw, zstd_level, 0)?;
        put_uvarint(out, framed.len() as u64);
        out.extend_from_slice(&framed);
    }
    Ok(())
}

/// Decodes chunked zstd framed exemplar blocks from `bytes`, verifying exact count and feeding
/// matching exemplars to `on_exemplar`.
pub(crate) fn decode_exemplar_block_visit(
    bytes: &[u8],
    expected_count: u64,
    mut on_exemplar: impl FnMut(TimedExemplar) -> Result<()>,
) -> Result<()> {
    if bytes.is_empty() && expected_count == 0 {
        return Ok(());
    }
    let mut r = Reader::new(bytes);
    let n_chunks = usize::try_from(
        r.uvarint()
            .map_err(|_| ContractError::CorruptFormat("exemplar block chunk count"))?,
    )
    .map_err(|_| ContractError::CorruptFormat("exemplar block chunk count overflow"))?;
    if n_chunks == 0 || n_chunks > MAX_EXEMPLAR_CHUNKS {
        return Err(ContractError::CorruptFormat(
            "exemplar block chunk count out of bounds",
        ));
    }
    let mut decoded_total = 0u64;
    for _ in 0..n_chunks {
        let framed_len = usize::try_from(
            r.uvarint()
                .map_err(|_| ContractError::CorruptFormat("exemplar chunk length"))?,
        )
        .map_err(|_| ContractError::CorruptFormat("exemplar chunk length overflow"))?;
        let framed = r
            .bytes(framed_len)
            .map_err(|_| ContractError::CorruptFormat("exemplar chunk truncated"))?;
        let raw = decompress_framed_block(framed)?;
        let mut cr = Reader::new(&raw);
        let count = usize::try_from(
            cr.uvarint()
                .map_err(|_| ContractError::CorruptFormat("exemplar chunk row count"))?,
        )
        .map_err(|_| ContractError::CorruptFormat("exemplar chunk row count overflow"))?;
        for _ in 0..count {
            let ex = decode_timed_exemplar(&mut cr)?;
            decoded_total += 1;
            on_exemplar(ex)?;
        }
        if !cr.is_empty() {
            return Err(ContractError::CorruptFormat(
                "trailing bytes in exemplar chunk",
            ));
        }
    }
    if !r.is_empty() {
        return Err(ContractError::CorruptFormat(
            "trailing bytes in exemplar block",
        ));
    }
    if decoded_total != expected_count {
        return Err(ContractError::CorruptFormat(
            "exemplar block count disagrees with metadata",
        ));
    }
    Ok(())
}

/// Decodes one standalone [`TimedSample`].
pub fn decode_timed_sample(r: &mut Reader<'_>) -> Result<TimedSample> {
    let id = decode_sample_id(r)?;
    let timing = decode_time_and_origin(r)?;
    finish_timed_sample(r, id, timing)
}

/// Append one frame's rows. Only the initial run of identical headers uses
/// the shortcut, so varying timestamps pay for at most one failed comparison.
pub fn decode_timed_samples(
    r: &mut Reader<'_>,
    mut count: usize,
    out: &mut Vec<TimedSample>,
) -> Result<()> {
    if count > 1 {
        let id = decode_sample_id(r)?;
        let mut start = *r;
        let timing = decode_time_and_origin(r)?;
        let len = r.pos() - start.pos();
        let header = start
            .bytes(len)
            .map_err(|_| ContractError::CorruptFormat("TimedSample timing span"))?;
        out.push(finish_timed_sample(r, id, timing)?);
        count -= 1;
        while count > 0 {
            let id = decode_sample_id(r)?;
            count -= 1;
            // Probe a copy so a short or different header takes the original
            // field-by-field error path from exactly the same byte offset.
            let mut probe = *r;
            if probe.bytes(len) != Ok(header) {
                let changed = decode_time_and_origin(r)?;
                out.push(finish_timed_sample(r, id, changed)?);
                break;
            }
            *r = probe;
            out.push(finish_timed_sample(r, id, timing)?);
        }
    }
    for _ in 0..count {
        out.push(decode_timed_sample(r)?);
    }
    Ok(())
}

/// Decodes `count` wire-encoded [`TimedSample`] rows, returning a compact
/// `ReplicateSamples::CompactFloatVec` directly (without allocating transient
/// `TimedSample`s) when `count` is in `[min_compact, max_compact]` and every
/// row is a `Float` sharing identical `(timestamp_ms, start_timestamp_ms, origin)`.
pub fn decode_replicate_samples(
    r: &mut Reader<'_>,
    count: usize,
    min_compact: usize,
    max_compact: usize,
) -> Result<crate::store_pool::ReplicateSamples> {
    if count >= min_compact && count <= max_compact {
        let first_id = decode_sample_id(r)?;
        let mut start = *r;
        let timing = decode_time_and_origin(r)?;
        let header_len = r.pos() - start.pos();
        let header = start
            .bytes(header_len)
            .map_err(|_| ContractError::CorruptFormat("TimedSample timing span"))?;
        let first_sample = finish_timed_sample(r, first_id, timing)?;
        if let SampleValue::Float(first_val) = first_sample.value {
            let mut rows = Vec::with_capacity(count);
            rows.push((first_id, first_val));
            let mut remaining = count - 1;
            let mut fallback: Option<TimedSample> = None;
            while remaining > 0 {
                let id = decode_sample_id(r)?;
                remaining -= 1;
                let mut probe = *r;
                if probe.bytes(header_len) == Ok(header) {
                    let mut tag_probe = probe;
                    if tag_probe.u8() == Ok(0) {
                        if let Ok(bits) = tag_probe.u64_le() {
                            *r = tag_probe;
                            rows.push((id, f64::from_bits(bits)));
                            continue;
                        }
                    }
                    *r = probe;
                    fallback = Some(finish_timed_sample(r, id, timing)?);
                    break;
                }
                let changed = decode_time_and_origin(r)?;
                fallback = Some(finish_timed_sample(r, id, changed)?);
                break;
            }
            if let Some(diverged) = fallback {
                let mut out = Vec::with_capacity(count);
                for (sid, val) in rows {
                    out.push(TimedSample {
                        series_id: sid,
                        timestamp_ms: timing.0,
                        start_timestamp_ms: timing.1,
                        value: SampleValue::Float(val),
                        origin: timing.2,
                    });
                }
                out.push(diverged);
                for _ in 0..remaining {
                    out.push(decode_timed_sample(r)?);
                }
                return Ok(crate::store_pool::ReplicateSamples::Full(out));
            }
            return Ok(crate::store_pool::ReplicateSamples::CompactFloatVec {
                timestamp_ms: timing.0,
                start_timestamp_ms: timing.1,
                origin: timing.2,
                rows,
            });
        }
        let mut out = Vec::with_capacity(count);
        out.push(first_sample);
        if count > 1 {
            decode_timed_samples(r, count - 1, &mut out)?;
        }
        return Ok(crate::store_pool::ReplicateSamples::Full(out));
    }
    let mut out = Vec::with_capacity(count.min(4096));
    decode_timed_samples(r, count, &mut out)?;
    Ok(crate::store_pool::ReplicateSamples::Full(out))
}

struct HistogramPageBytes {
    estimate: usize,
    minimum: usize,
}

/// Reject values that could be written but never decoded, before reserving a WAL slot.
#[inline]
pub(crate) fn check_stored_value(value: &SampleValue) -> Result<()> {
    if let SampleValue::Histogram(histogram) = value {
        histogram_page_bytes(histogram)?;
    }
    Ok(())
}

// Match decode_sample_value's per-vector limits. In particular, custom bounds
// are stored even if there are no spans or observations.
fn histogram_page_bytes(h: &Histogram) -> Result<HistogramPageBytes> {
    let (positive, negative, min_bucket_bytes) = match &h.counts {
        HistogramCounts::Integer {
            positive_deltas,
            negative_deltas,
            ..
        } => (positive_deltas.len(), negative_deltas.len(), 1),
        HistogramCounts::Float {
            positive_counts,
            negative_counts,
            ..
        } => (positive_counts.len(), negative_counts.len(), 8),
    };
    let pos_spans = h.positive_spans.len();
    let neg_spans = h.negative_spans.len();
    let bounds = h.custom_values.len();
    if [pos_spans, neg_spans, bounds, positive, negative]
        .into_iter()
        .any(|n| n > MAX_HISTOGRAM_ELEMENTS)
    {
        return Err(ContractError::InvalidArgument(
            "histogram vector exceeds page decoder limit",
        ));
    }
    let spans = pos_spans + neg_spans;
    let buckets = positive + negative;
    Ok(HistogramPageBytes {
        estimate: 64 + (spans + buckets + bounds) * 8,
        // Two varints per span, signed varints or doubles for buckets.
        minimum: spans * 2 + buckets * min_bucket_bytes + bounds * 8,
    })
}

fn checked_page_raw_len(len: usize) -> Result<u32> {
    if !(1..=MAX_DECOMPRESSED_PAGE_BYTES).contains(&len) {
        return Err(ContractError::InvalidArgument("page raw_len out of bounds"));
    }
    Ok(len as u32)
}

/// Encodes a slice of sorted `(series_id, timestamp_ms, origin)` samples into a zstd-compressed,
/// CRC32C-protected page frame holding a columnar [`page`] body and appends it to `sink`.
///
/// Frame wire format at `rel_offset`:
/// `raw_len: u32 LE | zstd_compressed_body[..] | page_crc32c: u32 LE`
/// where `page_crc32c` covers `raw_len || zstd_compressed_body` (and equals `entry.crc32c` over
/// the entire frame minus the trailing 4B or over the full frame: here `entry.crc32c` covers the
/// entire `[rel_offset .. rel_offset + byte_len)` slice, AND the embedded trailing 4B also checks
/// `raw_len || zstd_compressed_body`).
pub fn encode_samples_page(
    samples: &[TimedSample],
    zstd_level: i32,
    sink: &mut Vec<u8>,
) -> Result<PageIndexEntry> {
    // Direct callers bypass section splitting. Avoid materializing both the
    // values column and the raw page when the vectors alone cannot fit.
    let mut minimum = 1; // At least the run count.
    for sample in samples {
        if let SampleValue::Histogram(h) = &sample.value {
            minimum += histogram_page_bytes(h)?.minimum;
            checked_page_raw_len(minimum)?;
        }
    }
    let mut compressor = zstd::bulk::Compressor::new(normalize_zstd_level(zstd_level))
        .map_err(|_| ContractError::CorruptFormat("zstd compressor init failed"))?;
    let mut raw = Vec::with_capacity(samples.len().saturating_mul(24));
    let mut compressed = Vec::new();
    encode_samples_page_with_ctx(
        samples,
        &mut compressor,
        &mut PageEncoder::default(),
        &mut raw,
        &mut compressed,
        sink,
    )
}

fn encode_samples_page_with_ctx(
    samples: &[TimedSample],
    compressor: &mut zstd::bulk::Compressor<'_>,
    encoder: &mut PageEncoder,
    raw: &mut Vec<u8>,
    compressed: &mut Vec<u8>,
    sink: &mut Vec<u8>,
) -> Result<PageIndexEntry> {
    let bounds = encoder.encode(samples, raw)?;
    // The splitting estimate is a soft target. Check the complete columnar
    // body against the reader's hard limit before compression or sink mutation.
    let raw_len = checked_page_raw_len(raw.len())?;
    let comp_len = zstd_compress_with(compressor, raw, compressed)?;

    let rel_offset = sink.len() as u64;
    let body_start = sink.len();
    sink.reserve(8 + comp_len);
    sink.extend_from_slice(&raw_len.to_le_bytes());
    sink.extend_from_slice(&compressed[..comp_len]);
    let inner_crc = crc32c::crc32c(&sink[body_start..]);
    let inner_crc_bytes = inner_crc.to_le_bytes();
    sink.extend_from_slice(&inner_crc_bytes);
    let page_len = sink.len() - body_start;
    let byte_len = u32::try_from(page_len)
        .map_err(|_| ContractError::InvalidArgument("compressed page exceeds u32"))?;
    let frame_crc = crc32c::crc32c_append(inner_crc, &inner_crc_bytes);

    Ok(PageIndexEntry {
        first_sid: bounds.first_sid,
        last_sid: bounds.last_sid,
        min_ts: bounds.min_ts,
        max_ts: bounds.max_ts,
        min_origin: bounds.min_origin,
        max_origin: bounds.max_origin,
        rel_offset,
        byte_len,
        sample_count: samples.len() as u32,
        crc32c: frame_crc,
    })
}

/// Verifies page CRC32C, decompresses the zstd payload, and decodes all [`TimedSample`]s in the page.
pub fn decode_samples_page(entry: &PageIndexEntry, frame_bytes: &[u8]) -> Result<Vec<TimedSample>> {
    let mut raw = Vec::new();
    let mut out = Vec::with_capacity((entry.sample_count as usize).min(MAX_SAMPLES_PER_PAGE));
    decode_samples_page_into(entry, frame_bytes, &mut raw, &mut out)?;
    Ok(out)
}

/// Bound disk-supplied lengths before allocating the L0 directory, a section
/// index or the L1 metadata. Allow the same Zstd overhead as the rate reader.
/// The uncompressed L0 directory has at most 2^16 fixed-field entries.
pub(crate) fn part_metadata_buffer(len: usize) -> Result<Vec<u8>> {
    if len > MAX_DECOMPRESSED_META_BYTES + (1 << 20) {
        return Err(ContractError::CorruptFormat("part metadata too large"));
    }
    let mut buf = Vec::new();
    buf.try_reserve_exact(len)
        .map_err(|_| ContractError::StorageIo("reserve part metadata".into()))?;
    buf.resize(len, 0);
    Ok(buf)
}

// A manifest or directory count is only a hint. Skip speculative allocation on
// overflow or large inputs and let the verified page runs grow the vector.
const MAX_SAMPLE_HINT_BYTES: usize = 4 << 20;

pub(crate) fn sample_buffer(mut counts: impl Iterator<Item = u64>) -> Result<Vec<TimedSample>> {
    let mut out = Vec::new();
    let limit = MAX_SAMPLE_HINT_BYTES / std::mem::size_of::<TimedSample>();
    if let Some(rows) = counts
        .try_fold(0u64, u64::checked_add)
        .filter(|&n| n <= limit as u64)
    {
        out.try_reserve_exact(rows as usize)
            .map_err(|_| ContractError::StorageIo("reserve sample buffer".into()))?;
    }
    Ok(out)
}

/// Reuse only the two page buffers across inputs of one compaction.
#[derive(Default)]
pub(crate) struct SamplePageScratch {
    frame: Vec<u8>,
    raw: Vec<u8>,
}

impl SamplePageScratch {
    /// Each input must independently match its count. A late read or decode
    /// error must leave earlier inputs intact, even on a partially decoded page.
    pub(crate) fn append_pages(
        &mut self,
        pages: &[PageIndexEntry],
        expected: u64,
        mismatch: &'static str,
        out: &mut Vec<TimedSample>,
        mut read: impl FnMut(&PageIndexEntry, &mut Vec<u8>) -> Result<()>,
    ) -> Result<()> {
        // PageIndexEntry::decode bounds each count and both readers cap the
        // index at 2^20 pages. Never reserve an entire index's claimed rows.
        if pages.iter().map(|p| u64::from(p.sample_count)).sum::<u64>() != expected {
            return Err(ContractError::CorruptFormat(mismatch));
        }
        let start = out.len();
        let result = pages.iter().try_for_each(|page| {
            // Same compressed frame allowance as the bounded rate reader.
            if !(1..=MAX_SAMPLES_PER_PAGE).contains(&(page.sample_count as usize))
                || !(8..=MAX_DECOMPRESSED_PAGE_BYTES + (1 << 20))
                    .contains(&(page.byte_len as usize))
            {
                return Err(ContractError::CorruptFormat("page size out of bounds"));
            }
            read(page, &mut self.frame)?;
            out.try_reserve(page.sample_count as usize)
                .map_err(|_| ContractError::StorageIo("grow sample buffer".into()))?;
            decode_samples_page_into(page, &self.frame, &mut self.raw, out)
        });
        if let Err(err) = result {
            out.truncate(start);
            return Err(err);
        }
        if (out.len() - start) as u64 != expected {
            out.truncate(start);
            return Err(ContractError::CorruptFormat(mismatch));
        }
        Ok(())
    }
}

/// Verifies page CRC32C, reuses `raw_buf` and the thread-local zstd decompressor, and appends
/// decoded [`TimedSample`] rows directly into `out`.
pub(crate) fn decode_samples_page_into(
    entry: &PageIndexEntry,
    frame_bytes: &[u8],
    raw_buf: &mut Vec<u8>,
    out: &mut Vec<TimedSample>,
) -> Result<()> {
    decode_samples_page_filtered(entry, frame_bytes, raw_buf, |_| true, out)
}

/// Like [`decode_samples_page_into`], but appends only the rows of series `keep` accepts. The
/// other runs are skipped without building rows; the whole frame is still verified.
pub(crate) fn decode_samples_page_filtered(
    entry: &PageIndexEntry,
    frame_bytes: &[u8],
    raw_buf: &mut Vec<u8>,
    keep: impl FnMut(SeriesId) -> bool,
    out: &mut Vec<TimedSample>,
) -> Result<()> {
    if frame_bytes.len() != entry.byte_len as usize || frame_bytes.len() < 8 {
        return Err(ContractError::CorruptFormat("page frame length mismatch"));
    }
    let body_end = frame_bytes.len() - 4;
    let inner_crc = crc32c::crc32c(&frame_bytes[..body_end]);
    let outer_crc = crc32c::crc32c_append(inner_crc, &frame_bytes[body_end..]);
    if outer_crc != entry.crc32c {
        return Err(ContractError::CorruptFormat("page outer CRC32C mismatch"));
    }
    let expected_inner_crc = u32::from_le_bytes([
        frame_bytes[body_end],
        frame_bytes[body_end + 1],
        frame_bytes[body_end + 2],
        frame_bytes[body_end + 3],
    ]);
    if inner_crc != expected_inner_crc {
        return Err(ContractError::CorruptFormat("page inner CRC32C mismatch"));
    }

    let raw_len = usize::try_from(u32::from_le_bytes([
        frame_bytes[0],
        frame_bytes[1],
        frame_bytes[2],
        frame_bytes[3],
    ]))
    .map_err(|_| ContractError::CorruptFormat("page raw_len overflow"))?;
    if raw_len == 0 || raw_len > MAX_DECOMPRESSED_PAGE_BYTES {
        return Err(ContractError::CorruptFormat("page raw_len out of bounds"));
    }

    zstd_decompress_into(&frame_bytes[4..body_end], raw_len, raw_buf).map_err(|err| match err {
        ContractError::CorruptFormat("decompressed length mismatch") => {
            ContractError::CorruptFormat("page decompressed length mismatch")
        }
        _ => ContractError::CorruptFormat("page zstd decompression failed"),
    })?;
    page::decode_body(entry, raw_buf, keep, out)
}

/// Chunked multi-page encoder sorting samples by `(series_id, timestamp_ms, origin)` and building
/// zstd pages, `SeriesIdBitmap`, `series_time_bounds`, and aggregate section/part bounds.
pub struct EncodedSampleSection {
    pub page_bytes: Vec<u8>,
    pub page_entries: Vec<PageIndexEntry>,
    pub series_bitmap: SeriesIdBitmap,
    pub series_time_bounds: Vec<SeriesTimeBounds>,
    pub time_range: TimeRange,
    pub sample_count: u64,
    pub min_origin: OriginSeq,
    pub max_origin: OriginSeq,
}

pub fn build_encoded_sample_section(
    samples: Vec<TimedSample>,
    zstd_level: i32,
) -> Result<EncodedSampleSection> {
    build_encoded_sample_section_in(samples, zstd_level, Vec::new())
}

fn check_page_count(count: usize) -> Result<()> {
    if !(1..=MAX_PART_PAGES).contains(&count) {
        return Err(ContractError::InvalidArgument(
            "part page count out of bounds",
        ));
    }
    Ok(())
}

/// Append pages to a partially built file. The returned buffer includes the
/// prefix, but each page offset is relative to the start of this section.
pub(crate) fn build_encoded_sample_section_in(
    mut samples: Vec<TimedSample>,
    zstd_level: i32,
    page_bytes: Vec<u8>,
) -> Result<EncodedSampleSection> {
    build_encoded_sample_section_slice(&mut samples, zstd_level, page_bytes)
}

/// A full origin tie is rare but possible on replay. Preserve input order so
/// the last visible sample stays the winner after a checkpoint or merge.
/// Sorted input needs no scratch. Otherwise sort positions so the temporary
/// buffer costs one word per row, including for histogram samples.
pub(crate) fn sort_sample_rows<K: Ord>(rows: &mut [TimedSample], key: impl Fn(&TimedSample) -> K) {
    let mut breaks = rows.windows(2).filter(|pair| key(&pair[0]) > key(&pair[1]));
    if breaks.next().is_none() {
        return;
    }
    // Compaction joins a few already sorted files. Adaptive stable sorting
    // merges those runs and preserves input order on ties. The half-width
    // positions leave the other half of the scratch budget for the merge.
    if usize::BITS > u32::BITS && rows.len() >= 128 {
        if let Ok(len) = u32::try_from(rows.len()) {
            let max_runs = (rows.len() / 64).min(64);
            if breaks.nth(max_runs - 2).is_none() {
                let mut order: Vec<_> = (0..len).collect();
                order.sort_by_key(|&index| key(&rows[index as usize]));
                apply_order(rows, &mut order, |pos| pos as usize, |index| index as u32);
                return;
            }
        }
    }
    let mut order: Vec<_> = (0..rows.len()).collect();
    order.sort_unstable_by_key(|&index| (key(&rows[index]), index));
    apply_order(rows, &mut order, |pos| pos, |index| index);
}

fn apply_order<T: Copy>(
    rows: &mut [TimedSample],
    order: &mut [T],
    offset: impl Fn(T) -> usize,
    position: impl Fn(usize) -> T,
) {
    // Each cycle maps a destination to the original row it should receive.
    for start in 0..order.len() {
        let mut dest = start;
        while offset(order[dest]) != start {
            let source = offset(std::mem::replace(&mut order[dest], position(dest)));
            rows.swap(dest, source);
            dest = source;
        }
        order[dest] = position(dest);
    }
}

pub(crate) fn build_encoded_sample_section_slice(
    samples: &mut [TimedSample],
    zstd_level: i32,
    mut page_bytes: Vec<u8>,
) -> Result<EncodedSampleSection> {
    if samples.is_empty() {
        return Err(ContractError::InvalidArgument(
            "cannot build part section from empty samples",
        ));
    }

    let min_pages = samples.len().div_ceil(MAX_SAMPLES_PER_PAGE);
    check_page_count(min_pages)?;
    sort_sample_rows(samples, |s| (s.series_id, s.timestamp_ms, s.origin));

    // Build with exclusive ownership and share only the completed bitmap.
    let mut series_bitmap = RoaringTreemap::new();
    let mut series_time_bounds = Vec::new();

    // Samples are sorted by `(series_id, timestamp_ms, origin)`, so each contiguous `series_id`
    // run yields exact `[min_ts, max_ts]` bounds in O(1) without a `BTreeMap`.
    let mut run_start = 0usize;
    while run_start < samples.len() {
        if series_time_bounds.len() == MAX_SERIES_TIME_BOUNDS {
            return Err(ContractError::InvalidArgument(
                "series_time_bounds count exceeds sanity bound",
            ));
        }
        let sid = samples[run_start].series_id;
        let run_min_ts = samples[run_start].timestamp_ms;
        let mut run_end = run_start + 1;
        while run_end < samples.len() && samples[run_end].series_id == sid {
            run_end += 1;
        }
        let run_max_ts = samples[run_end - 1].timestamp_ms;
        series_bitmap.insert(sid.0);
        series_time_bounds.push(SeriesTimeBounds {
            series_id: sid,
            time_range: TimeRange::inclusive(run_min_ts, run_max_ts)?,
        });
        run_start = run_end;
    }

    let mut compressor = zstd::bulk::Compressor::new(normalize_zstd_level(zstd_level))
        .map_err(|_| ContractError::CorruptFormat("zstd compressor init failed"))?;
    let mut raw_buf = Vec::with_capacity(TARGET_PAGE_RAW_BYTES);
    let mut comp_buf =
        Vec::with_capacity(TARGET_PAGE_RAW_BYTES + (TARGET_PAGE_RAW_BYTES >> 7) + 128);
    let mut encoder = PageEncoder::default();

    let section_start = page_bytes.len() as u64;
    page_bytes
        .try_reserve(samples.len().saturating_mul(12))
        .map_err(|_| ContractError::StorageIo("reserve encoded pages".into()))?;
    let mut page_entries = Vec::with_capacity(min_pages);
    let mut start = 0usize;
    let mut approx_bytes = 0usize;

    for (idx, s) in samples.iter().enumerate() {
        let sample_est = match &s.value {
            SampleValue::Float(_) => 24,
            SampleValue::Histogram(h) => histogram_page_bytes(h)?.estimate,
        };
        if idx > start
            && (idx - start >= MAX_SAMPLES_PER_PAGE
                || approx_bytes + sample_est > TARGET_PAGE_RAW_BYTES)
        {
            // This flush must leave room for the page starting at idx.
            check_page_count(page_entries.len() + 2)?;
            let entry = encode_samples_page_with_ctx(
                &samples[start..idx],
                &mut compressor,
                &mut encoder,
                &mut raw_buf,
                &mut comp_buf,
                &mut page_bytes,
            )?;
            page_entries.push(entry);
            start = idx;
            approx_bytes = 0;
        }
        approx_bytes += sample_est;
    }
    if start < samples.len() {
        let entry = encode_samples_page_with_ctx(
            &samples[start..],
            &mut compressor,
            &mut encoder,
            &mut raw_buf,
            &mut comp_buf,
            &mut page_bytes,
        )?;
        page_entries.push(entry);
    }

    // The encoder already visited every sample. Even a single series
    // can span pages and epoch changes can reverse sequence order.
    let first = &page_entries[0];
    let (mut min_ts, mut max_ts) = (first.min_ts, first.max_ts);
    let (mut min_origin, mut max_origin) = (first.min_origin, first.max_origin);
    for entry in &mut page_entries {
        entry.rel_offset -= section_start;
        min_ts = min_ts.min(entry.min_ts);
        max_ts = max_ts.max(entry.max_ts);
        min_origin = min_origin.min(entry.min_origin);
        max_origin = max_origin.max(entry.max_origin);
    }
    Ok(EncodedSampleSection {
        page_bytes,
        page_entries,
        series_bitmap: series_bitmap.into(),
        series_time_bounds,
        time_range: TimeRange::inclusive(min_ts, max_ts)?,
        sample_count: samples.len() as u64,
        min_origin,
        max_origin,
    })
}

/// Serializes a [`SeriesIdBitmap`] (`RoaringTreemap`) as length-delimited bytes.
pub fn encode_series_bitmap(out: &mut Vec<u8>, bitmap: &SeriesIdBitmap) -> Result<()> {
    let mut raw = Vec::new();
    bitmap
        .as_roaring()
        .serialize_into(&mut raw)
        .map_err(|_| ContractError::CorruptFormat("RoaringTreemap serialize failed"))?;
    put_len_bytes(out, &raw);
    Ok(())
}

/// Deserializes a length-delimited [`SeriesIdBitmap`] and validates every `SeriesId`.
pub fn decode_series_bitmap(r: &mut Reader<'_>) -> Result<SeriesIdBitmap> {
    let treemap = read_treemap(r)?;
    for id in treemap.iter() {
        SeriesId::try_from_raw(id)?;
    }
    Ok(SeriesIdBitmap::from(treemap))
}

fn read_treemap(r: &mut Reader<'_>) -> Result<RoaringTreemap> {
    let raw = r
        .len_bytes()
        .map_err(|_| ContractError::CorruptFormat("truncated SeriesIdBitmap"))?;
    hourwing_tablet_contract::parts::decode_roaring_treemap(raw)
}

/// Each bounds ID is validated by decode_series_time_bounds. Compare every
/// bitmap ID against those rows in the same pass that used to validate IDs.
pub(crate) fn decode_part_series_index(
    r: &mut Reader<'_>,
    base_ts: i64,
    allow_empty: bool,
) -> Result<(SeriesIdBitmap, Vec<SeriesTimeBounds>)> {
    let tree = read_treemap(r)?;
    let rows = decode_series_time_bounds(r, base_ts)?;
    if (!allow_empty && tree.is_empty())
        || tree.len() != rows.len() as u64
        || !tree.iter().eq(rows.iter().map(|row| row.series_id.0))
    {
        return Err(ContractError::CorruptFormat(
            "part series bitmap and time bounds must agree and be nonempty",
        ));
    }
    Ok((tree.into(), rows))
}

/// Validate the index against its enclosing L0 section or L1 part before
/// allowing whole-part visibility, time pruning or a binary search on IDs.
/// This only visits metadata. Page bodies are verified on demand.
#[allow(clippy::too_many_arguments)]
pub(crate) fn decode_page_index(
    r: &mut Reader<'_>,
    page_bytes: u64,
    bounds: &[SeriesTimeBounds],
    time: TimeRange,
    samples: u64,
    min_origin: OriginSeq,
    max_origin: OriginSeq,
    has_exemplars: bool,
) -> Result<Vec<PageIndexEntry>> {
    let count = r
        .uvarint()
        .map_err(|_| ContractError::CorruptFormat("part page count"))?;
    if samples == 0 && has_exemplars {
        if count != 0 || page_bytes != 0 || !bounds.is_empty() {
            return Err(ContractError::CorruptFormat(
                "exemplar-only part has non-empty sample page index",
            ));
        }
        return Ok(Vec::new());
    }
    if !(1..=MAX_PART_PAGES as u64).contains(&count) {
        return Err(ContractError::CorruptFormat(
            "part page count out of bounds",
        ));
    }
    let mut pages = Vec::with_capacity(count.min(1024) as usize);
    let mut end = 0;
    let mut rows = 0;
    for _ in 0..count {
        let page = PageIndexEntry::decode(r)?;
        if page.rel_offset != end
            || !(8..=MAX_DECOMPRESSED_PAGE_BYTES + (1 << 20)).contains(&(page.byte_len as usize))
        {
            return Err(ContractError::CorruptFormat("invalid part page span"));
        }
        if page.sample_count == 1
            && (page.min_ts != page.max_ts || page.min_origin != page.max_origin)
        {
            return Err(ContractError::CorruptFormat(
                "invalid single-row page bounds",
            ));
        }
        // Each length and sample count fits u32 and there are at most 2^20 pages.
        end += u64::from(page.byte_len);
        rows += u64::from(page.sample_count);
        pages.push(page);
    }
    if end != page_bytes || rows != samples {
        return Err(ContractError::CorruptFormat("part page totals mismatch"));
    }

    // Origins use the writer's lexicographic order. Their sequence components
    // need not be monotone across epochs.
    let mut lo = pages[0].min_origin;
    let mut hi = pages[0].max_origin;
    let mut min_ts = i64::MAX;
    let mut max_ts = i64::MIN;
    let mut remaining = bounds;
    let mut continued = false;
    for (i, page) in pages.iter().enumerate() {
        lo = lo.min(page.min_origin);
        hi = hi.max(page.max_origin);
        min_ts = min_ts.min(page.min_ts);
        max_ts = max_ts.max(page.max_ts);

        // A series can span adjacent pages. Its first and last timestamps
        // must be in the pages where its run begins and ends, respectively.
        let next = pages.get(i + 1).filter(|p| p.first_sid == page.last_sid);
        // Only two single-series pages expose the boundary timestamps
        // directly. Equal timestamps may carry distinct origin versions.
        if page.first_sid == page.last_sid
            && next.is_some_and(|p| p.first_sid == p.last_sid && page.max_ts > p.min_ts)
        {
            return Err(ContractError::CorruptFormat(
                "single-series pages out of time order",
            ));
        }
        let continues = next.is_some();
        let mut earliest = i64::MAX;
        let mut latest = i64::MIN;
        let mut required_rows = 0;
        let mut n = 0;
        for b in remaining {
            if b.series_id > page.last_sid {
                break;
            }
            let t = b.time_range;
            let from_previous = continued && n == 0;
            let into_next = continues && b.series_id == page.last_sid;
            if (n == 0 && b.series_id != page.first_sid)
                || t.min_ts > page.max_ts
                || t.max_ts < page.min_ts
                || (t.min_ts < page.min_ts && !from_previous)
                || (t.max_ts > page.max_ts && !into_next)
            {
                return Err(ContractError::CorruptFormat(
                    "page and series bounds disagree",
                ));
            }
            earliest = earliest.min(t.min_ts);
            latest = latest.max(t.max_ts);
            // A complete run with distinct endpoints needs at least two rows.
            let both_endpoints = !from_previous && !into_next && t.min_ts != t.max_ts;
            required_rows += 1 + usize::from(both_endpoints);
            n += 1;
        }
        if n == 0
            || required_rows > page.sample_count as usize
            || remaining[n - 1].series_id != page.last_sid
            || earliest > page.min_ts
            || latest < page.max_ts
        {
            return Err(ContractError::CorruptFormat("part page series mismatch"));
        }
        remaining = &remaining[n - usize::from(continues)..];
        continued = continues;
    }
    let extrema_ok = if has_exemplars {
        lo >= min_origin && hi <= max_origin && min_ts >= time.min_ts && max_ts <= time.max_ts
    } else {
        (lo, hi) == (min_origin, max_origin) && (min_ts, max_ts) == (time.min_ts, time.max_ts)
    };
    if !remaining.is_empty() || !extrema_ok {
        return Err(ContractError::CorruptFormat("part page extrema mismatch"));
    }
    Ok(pages)
}

/// Compact delta+uvarint encoding of per-series `[min_ts, max_ts]` relative to `base_ts` (Spec §5.4).
pub fn encode_series_time_bounds(
    out: &mut Vec<u8>,
    base_ts: i64,
    bounds: &[SeriesTimeBounds],
) -> Result<()> {
    encode_series_time_bounds_iter(out, base_ts, bounds.iter().copied())
}

pub(crate) fn encoded_series_time_bounds_len(
    base_ts: i64,
    bounds: impl ExactSizeIterator<Item = SeriesTimeBounds>,
) -> Result<usize> {
    if bounds.len() > MAX_SERIES_TIME_BOUNDS {
        return Err(ContractError::InvalidArgument(
            "series_time_bounds count exceeds sanity bound",
        ));
    }
    let mut len = uvarint_len(bounds.len() as u64);
    let mut prev_sid = 0u64;
    for (idx, b) in bounds.enumerate() {
        SeriesId::try_from_raw(b.series_id.0)?;
        if idx > 0 && b.series_id.0 <= prev_sid {
            return Err(ContractError::InvalidArgument(
                "series_time_bounds must be sorted by strictly ascending SeriesId",
            ));
        }
        if b.time_range.min_ts < base_ts || b.time_range.min_ts > b.time_range.max_ts {
            return Err(ContractError::InvalidArgument(
                "series_time_bounds out of section base_ts range",
            ));
        }
        let min_off = (b.time_range.min_ts as u64).wrapping_sub(base_ts as u64);
        let span = (b.time_range.max_ts as u64).wrapping_sub(b.time_range.min_ts as u64);
        len = len
            .saturating_add(uvarint_len(b.series_id.0 - prev_sid))
            .saturating_add(uvarint_len(min_off))
            .saturating_add(uvarint_len(span));
        prev_sid = b.series_id.0;
    }
    Ok(len)
}

pub(crate) fn encode_series_time_bounds_iter(
    out: &mut Vec<u8>,
    base_ts: i64,
    bounds: impl ExactSizeIterator<Item = SeriesTimeBounds>,
) -> Result<()> {
    if bounds.len() > MAX_SERIES_TIME_BOUNDS {
        return Err(ContractError::InvalidArgument(
            "series_time_bounds count exceeds sanity bound",
        ));
    }
    put_uvarint(out, bounds.len() as u64);
    let mut prev_sid = 0u64;
    for (idx, b) in bounds.enumerate() {
        SeriesId::try_from_raw(b.series_id.0)?;
        if idx > 0 && b.series_id.0 <= prev_sid {
            return Err(ContractError::InvalidArgument(
                "series_time_bounds must be sorted by strictly ascending SeriesId",
            ));
        }
        if b.time_range.min_ts < base_ts || b.time_range.min_ts > b.time_range.max_ts {
            return Err(ContractError::InvalidArgument(
                "series_time_bounds out of section base_ts range",
            ));
        }
        put_uvarint(out, b.series_id.0 - prev_sid);
        prev_sid = b.series_id.0;
        let min_off = (b.time_range.min_ts as u64).wrapping_sub(base_ts as u64);
        let span = (b.time_range.max_ts as u64).wrapping_sub(b.time_range.min_ts as u64);
        put_uvarint(out, min_off);
        put_uvarint(out, span);
    }
    Ok(())
}

/// Decodes compact delta+uvarint per-series `[min_ts, max_ts]` relative to `base_ts`.
pub fn decode_series_time_bounds(
    r: &mut Reader<'_>,
    base_ts: i64,
) -> Result<Vec<SeriesTimeBounds>> {
    let count = usize::try_from(
        r.uvarint()
            .map_err(|_| ContractError::CorruptFormat("series_time_bounds count"))?,
    )
    .map_err(|_| ContractError::CorruptFormat("series_time_bounds count overflow"))?;
    if count > MAX_SERIES_TIME_BOUNDS {
        return Err(ContractError::CorruptFormat(
            "series_time_bounds count exceeds sanity bound",
        ));
    }
    let mut out = Vec::with_capacity(count.min(4096));
    let mut prev_sid = 0u64;
    for i in 0..count {
        let sid_delta = r
            .uvarint()
            .map_err(|_| ContractError::CorruptFormat("series_time_bounds sid_delta"))?;
        if i > 0 && sid_delta == 0 {
            return Err(ContractError::CorruptFormat(
                "duplicate SeriesId in series_time_bounds",
            ));
        }
        let sid_raw = prev_sid
            .checked_add(sid_delta)
            .ok_or(ContractError::CorruptFormat(
                "series_time_bounds sid overflow",
            ))?;
        prev_sid = sid_raw;
        let series_id = SeriesId::try_from_raw(sid_raw)?;

        let min_off = r
            .uvarint()
            .map_err(|_| ContractError::CorruptFormat("series_time_bounds min_off"))?;
        let span = r
            .uvarint()
            .map_err(|_| ContractError::CorruptFormat("series_time_bounds span"))?;
        let min_ts = (base_ts as u64).wrapping_add(min_off) as i64;
        let max_ts = (min_ts as u64).wrapping_add(span) as i64;
        if min_ts < base_ts || min_ts > max_ts {
            return Err(ContractError::CorruptFormat(
                "series_time_bounds timestamp overflow",
            ));
        }
        out.push(SeriesTimeBounds {
            series_id,
            time_range: TimeRange::inclusive(min_ts, max_ts)?,
        });
    }
    Ok(out)
}

/// Reusable zstd framed-block compressor avoiding per-object `ZSTD_CCtx` allocation
/// across many small catalog/index frames written in a single publication.
pub(crate) struct FramedBlockCompressor {
    level: i32,
    compressor: Option<zstd::bulk::Compressor<'static>>,
    scratch: Vec<u8>,
}

impl FramedBlockCompressor {
    pub(crate) fn new(zstd_level: i32) -> Self {
        Self {
            level: normalize_zstd_level(zstd_level),
            compressor: None,
            scratch: Vec::new(),
        }
    }

    pub(crate) fn set_level(&mut self, zstd_level: i32) {
        let normalized = normalize_zstd_level(zstd_level);
        if self.level != normalized {
            self.level = normalized;
            self.compressor = None;
        }
    }

    pub(crate) fn compress_into(&mut self, raw: &[u8], out: &mut Vec<u8>) -> Result<()> {
        if raw.len() > MAX_DECOMPRESSED_META_BYTES {
            return Err(ContractError::InvalidArgument(
                "framed block raw_len exceeds limit",
            ));
        }
        let raw_len = u32::try_from(raw.len())
            .map_err(|_| ContractError::InvalidArgument("framed block exceeds u32"))?;
        let compressor = match self.compressor.as_mut() {
            Some(c) => c,
            None => {
                let c = zstd::bulk::Compressor::new(self.level)
                    .map_err(|_| ContractError::CorruptFormat("zstd compressor init failed"))?;
                self.compressor.insert(c)
            }
        };
        let n = zstd_compress_with(compressor, raw, &mut self.scratch)?;
        out.clear();
        let frame_len = 8 + n;
        out.try_reserve(frame_len)
            .map_err(|_| ContractError::StorageIo("reserve framed metadata".into()))?;
        out.extend_from_slice(&raw_len.to_le_bytes());
        out.extend_from_slice(&self.scratch[..n]);
        let crc = crc32c::crc32c(out);
        out.extend_from_slice(&crc.to_le_bytes());
        Ok(())
    }
}

/// Compresses a metadata/index block with zstd and wraps it as `raw_len: u32 LE | zstd_bytes | crc32c: u32 LE`.
pub fn compress_framed_block(raw: &[u8], zstd_level: i32) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    append_framed_block(&mut out, raw, zstd_level, 0)?;
    Ok(out)
}

/// Append one independently checksummed frame. A final block can reserve the
/// footer in the same allocation without doubling the whole file's capacity.
pub(crate) fn append_framed_block(
    out: &mut Vec<u8>,
    raw: &[u8],
    zstd_level: i32,
    footer_len: usize,
) -> Result<()> {
    if raw.len() > MAX_DECOMPRESSED_META_BYTES {
        return Err(ContractError::InvalidArgument(
            "framed block raw_len exceeds limit",
        ));
    }
    let raw_len = u32::try_from(raw.len())
        .map_err(|_| ContractError::InvalidArgument("framed block exceeds u32"))?;
    let compressed = zstd::bulk::compress(raw, normalize_zstd_level(zstd_level))
        .map_err(|_| ContractError::CorruptFormat("zstd block compression failed"))?;
    let start = out.len();
    let frame_len = 8 + compressed.len();
    if footer_len == 0 {
        out.try_reserve(frame_len)
    } else {
        out.try_reserve_exact(frame_len + footer_len)
    }
    .map_err(|_| ContractError::StorageIo("reserve framed metadata".into()))?;
    out.extend_from_slice(&raw_len.to_le_bytes());
    out.extend_from_slice(&compressed);
    let crc = crc32c::crc32c(&out[start..]);
    out.extend_from_slice(&crc.to_le_bytes());
    Ok(())
}

/// Verifies CRC32C and decompresses a framed zstd metadata/index block.
pub fn decompress_framed_block(framed: &[u8]) -> Result<Vec<u8>> {
    if framed.len() < 8 {
        return Err(ContractError::CorruptFormat("truncated framed zstd block"));
    }
    let body_end = framed.len() - 4;
    let expected_crc = u32::from_le_bytes([
        framed[body_end],
        framed[body_end + 1],
        framed[body_end + 2],
        framed[body_end + 3],
    ]);
    if crc32c::crc32c(&framed[..body_end]) != expected_crc {
        return Err(ContractError::CorruptFormat("framed block CRC32C mismatch"));
    }
    let raw_len = usize::try_from(u32::from_le_bytes([
        framed[0], framed[1], framed[2], framed[3],
    ]))
    .map_err(|_| ContractError::CorruptFormat("framed block raw_len overflow"))?;
    if raw_len > MAX_DECOMPRESSED_META_BYTES {
        return Err(ContractError::CorruptFormat(
            "framed block raw_len exceeds limit",
        ));
    }
    if raw_len == 0 {
        let raw = zstd::bulk::decompress(&framed[4..body_end], 0)
            .map_err(|_| ContractError::CorruptFormat("framed block zstd decompress failed"))?;
        if !raw.is_empty() {
            return Err(ContractError::CorruptFormat(
                "framed block decompressed size mismatch",
            ));
        }
        return Ok(raw);
    }
    let mut raw = Vec::new();
    zstd_decompress_into(&framed[4..body_end], raw_len, &mut raw).map_err(|err| match err {
        ContractError::CorruptFormat("decompressed length mismatch") => {
            ContractError::CorruptFormat("framed block decompressed size mismatch")
        }
        _ => ContractError::CorruptFormat("framed block zstd decompress failed"),
    })?;
    Ok(raw)
}

fn hash_sample_value_for_slice_digest(bytes: &mut Vec<u8>, value: &SampleValue) {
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

/// Computes the exact DEF-5 `PROTOCOL_DOMAIN` full-field SHA-256 digest matching `MemTabletEngine`.
pub fn compute_logical_slice_digest(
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
            hash_sample_value_for_slice_digest(&mut bytes, &s.value);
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

/// Inserts a visible sample into an LWW map `(SeriesId, timestamp_ms) -> TimedSample` by strict `OriginSeq` order.
#[inline]
pub fn upsert_lww(map: &mut BTreeMap<(SeriesId, i64), TimedSample>, sample: TimedSample) {
    let key = (sample.series_id, sample.timestamp_ms);
    match map.get_mut(&key) {
        Some(existing) => {
            if sample.origin >= existing.origin {
                *existing = sample;
            }
        }
        None => {
            map.insert(key, sample);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sample_order_preserves_tied_rows_across_sorted_runs_and_disordered_checkpoints() {
        let key = |sample: &TimedSample| (sample.series_id, sample.timestamp_ms, sample.origin);
        for count in [0usize, 1, 63, 127, 128, 129, 1024, 8192] {
            for width in [1, 2, 16, 63, 64, 257, 512, 8192] {
                let mut rows: Vec<_> = (0..count)
                    .map(|index| {
                        let offset = index % width;
                        TimedSample {
                            series_id: SeriesId::encode(SlotId(1), (offset / 4 + 1) as u64)
                                .unwrap(),
                            timestamp_ms: (offset % 4) as i64,
                            start_timestamp_ms: -(index as i64),
                            value: SampleValue::Float(index as f64),
                            origin: OriginSeq::new(Epoch(2), TabletSeq(1), 0),
                        }
                    })
                    .collect();
                let mut expected = rows.clone();
                expected.sort_by_key(key);
                sort_sample_rows(&mut rows, key);
                assert_eq!(rows, expected, "count={count} width={width}");
                rows.reverse();
                expected = rows.clone();
                expected.sort_by_key(key);
                sort_sample_rows(&mut rows, key);
                assert_eq!(rows, expected, "reversed count={count} width={width}");
            }
        }
    }

    #[test]
    fn sample_buffer_skips_oversized_and_overflowing_hints() {
        assert!(matches!(
            part_metadata_buffer(usize::MAX),
            Err(ContractError::CorruptFormat(_))
        ));
        let limit = (MAX_SAMPLE_HINT_BYTES / std::mem::size_of::<TimedSample>()) as u64;
        assert!(sample_buffer([3, 5].into_iter()).unwrap().capacity() >= 8);
        for counts in [[limit, 1], [u64::MAX, 2]] {
            assert_eq!(sample_buffer(counts.into_iter()).unwrap().capacity(), 0);
        }
    }

    #[test]
    fn appended_metadata_reuses_capacity_and_matches_standalone_wire_bytes() {
        let raw = b"framed part metadata";
        let mut expected = (raw.len() as u32).to_le_bytes().to_vec();
        expected.extend(zstd::bulk::compress(raw, 1).unwrap());
        let crc = crc32c::crc32c(&expected);
        expected.extend(crc.to_le_bytes());

        let mut file = Vec::with_capacity(512);
        file.extend_from_slice(b"pages");
        let ptr = file.as_ptr();
        append_framed_block(&mut file, raw, 1, 32).unwrap();
        assert_eq!(file.as_ptr(), ptr);
        assert_eq!(&file[..5], b"pages");
        assert_eq!(&file[5..], expected.as_slice());
        assert_eq!(decompress_framed_block(&file[5..]).unwrap(), raw);
    }

    #[test]
    fn framed_block_encoder_rejects_oversize_metadata() {
        let raw = vec![0; MAX_DECOMPRESSED_META_BYTES + 1];
        assert!(matches!(
            compress_framed_block(&raw, 1),
            Err(ContractError::InvalidArgument(
                "framed block raw_len exceeds limit"
            ))
        ));
    }
    use hourwing_tablet_contract::ids::SlotId;

    #[test]
    fn part_count_limits_are_inclusive_and_reject_before_encoding_rows() {
        assert!(check_page_count(1 << 20).is_ok());
        assert!(check_page_count((1 << 20) + 1).is_err());
        let mut count = Vec::new();
        put_uvarint(&mut count, (1 << 20) + 1);
        assert!(matches!(
            decode_page_index(
                &mut Reader::new(&count),
                0,
                &[],
                TimeRange::inclusive(0, 0).unwrap(),
                0,
                OriginSeq::ZERO,
                OriginSeq::ZERO,
                false,
            ),
            Err(ContractError::CorruptFormat(
                "part page count out of bounds"
            ))
        ));
        let mut out = vec![42];
        let oversized = (0..(1usize << 22) + 1)
            .map(|_| -> SeriesTimeBounds { panic!("oversized index must not be visited") });
        assert!(matches!(
            encode_series_time_bounds_iter(&mut out, 0, oversized),
            Err(ContractError::InvalidArgument(_))
        ));
        assert_eq!(out, [42]);
        count.clear();
        put_uvarint(&mut count, (1 << 22) + 1);
        assert!(matches!(
            decode_series_time_bounds(&mut Reader::new(&count), 0),
            Err(ContractError::CorruptFormat(
                "series_time_bounds count exceeds sanity bound"
            ))
        ));

        // At the limit the writer reaches the first invalid ID.
        let invalid = (0..(1usize << 22)).map(|_| SeriesTimeBounds {
            series_id: SeriesId(0),
            time_range: TimeRange::inclusive(0, 0).unwrap(),
        });
        assert!(matches!(
            encode_series_time_bounds_iter(&mut out, 0, invalid),
            Err(ContractError::InvalidSeriesId(0))
        ));
    }

    fn read_test_index(
        section: &EncodedSampleSection,
        entries: &[PageIndexEntry],
        bounds: &[SeriesTimeBounds],
    ) -> Result<Vec<PageIndexEntry>> {
        let mut raw = Vec::new();
        put_uvarint(&mut raw, entries.len() as u64);
        for page in entries {
            page.encode(&mut raw);
        }
        decode_page_index(
            &mut Reader::new(&raw),
            section.page_bytes.len() as u64,
            bounds,
            section.time_range,
            section.sample_count,
            section.min_origin,
            section.max_origin,
            false,
        )
    }

    #[test]
    fn single_series_pages_allow_equal_versions_but_reject_a_reversed_middle_page() {
        let split = MAX_SAMPLES_PER_PAGE as i64;
        let rows = (0..=3 * split)
            .map(|i| {
                // The first two pages meet at the same timestamp across epochs.
                // The fourth starts a different series with an earlier timestamp.
                let (sid, ts, epoch, seq) = if i < split {
                    (1, i, 1, 9)
                } else if i < 3 * split {
                    (1, i - 1, 2, 1)
                } else {
                    (2, 0, 2, 1)
                };
                TimedSample {
                    series_id: SeriesId(sid),
                    timestamp_ms: ts,
                    start_timestamp_ms: 0,
                    value: SampleValue::Float(i as f64),
                    origin: OriginSeq::new(Epoch(epoch), TabletSeq(seq), 0),
                }
            })
            .collect();
        let section = build_encoded_sample_section(rows, 1).unwrap();
        let pages = &section.page_entries;
        assert_eq!(pages.len(), 4);
        assert_eq!(pages[0].max_ts, pages[1].min_ts);
        assert!(pages[1].max_ts < pages[2].min_ts);
        assert!(pages[2].max_ts > pages[3].min_ts);
        let read = |entries: &[PageIndexEntry]| {
            read_test_index(&section, entries, &section.series_time_bounds)
        };
        assert_eq!(&read(pages).unwrap(), pages);
        // The section and series extrema still agree, but the middle page
        // could now be pruned for timestamps actually present in its body.
        let mut bad = pages.clone();
        bad[1].min_ts = 1;
        bad[1].max_ts = 2;
        assert!(matches!(
            read(&bad),
            Err(ContractError::CorruptFormat(
                "single-series pages out of time order"
            ))
        ));
    }

    #[test]
    fn section_bounds_cover_interior_extrema_across_epochs_and_series() {
        let page = MAX_SAMPLES_PER_PAGE;
        let mut rows: Vec<_> = (0..(2 * page + 200))
            .map(|index| {
                let first = index < page + 200;
                TimedSample {
                    series_id: SeriesId::encode(SlotId(1), if first { 1 } else { 2 }).unwrap(),
                    timestamp_ms: index as i64 - if first { 0 } else { 5_000 },
                    start_timestamp_ms: 0,
                    origin: OriginSeq::new(Epoch(2), TabletSeq(20), 0),
                    value: SampleValue::Float(2.0),
                }
            })
            .collect();
        rows[page + 42].value = custom_histogram_rows(4, 1).pop().unwrap().value;
        rows[page + 42].origin = OriginSeq::new(Epoch(1), TabletSeq(3000), 7);
        rows[page + 400].origin = OriginSeq::new(Epoch(3), TabletSeq(1), 2);
        let low = rows.iter().map(|sample| sample.origin).min().unwrap();
        let high = rows.iter().map(|sample| sample.origin).max().unwrap();
        let min_ts = rows.iter().map(|sample| sample.timestamp_ms).min().unwrap();
        let max_ts = rows.iter().map(|sample| sample.timestamp_ms).max().unwrap();
        for prefix in [0, 37] {
            let section =
                build_encoded_sample_section_slice(&mut rows, 1, vec![31; prefix]).unwrap();
            let pages = &section.page_entries;
            assert_eq!(pages.len(), 3);
            assert_eq!(pages[0].rel_offset, 0);
            assert_eq!(pages[1].rel_offset, u64::from(pages[0].byte_len));
            assert_eq!(pages[1].first_sid, pages[0].last_sid);
            assert_eq!(pages[1].last_sid, pages[2].first_sid);
            assert_eq!((pages[1].min_ts, pages[1].max_ts), (min_ts, max_ts));
            assert_eq!((pages[1].min_origin, pages[1].max_origin), (low, high));
            assert_eq!(
                section.time_range,
                TimeRange::inclusive(min_ts, max_ts).unwrap()
            );
            assert_eq!((section.min_origin, section.max_origin), (low, high));
            assert_eq!(section.page_bytes[..prefix], vec![31; prefix]);
        }
    }

    #[test]
    fn page_index_checks_split_runs_and_lexicographic_origins() {
        let row = |id, ts, epoch, seq| TimedSample {
            series_id: SeriesId(id),
            timestamp_ms: ts,
            start_timestamp_ms: 0,
            value: SampleValue::Float(1.0),
            origin: OriginSeq::new(Epoch(epoch), TabletSeq(seq), 0),
        };
        let split = MAX_SAMPLES_PER_PAGE as i64;
        let mut rows: Vec<_> = (0..split).map(|ts| row(1, ts, 1, 9)).collect();
        rows.extend([row(1, split, 2, 1), row(3, 3, 2, 1)]);
        let section = build_encoded_sample_section(rows, 1).unwrap();
        let pages = &section.page_entries;
        let bounds = &section.series_time_bounds;
        assert_eq!(pages.len(), 2);
        // The second page also contains SID 3, so its minimum can go backwards.
        assert!(pages[0].max_ts > pages[1].min_ts);
        let read = |entries: &[PageIndexEntry], index: &[SeriesTimeBounds]| {
            read_test_index(&section, entries, index)
        };
        assert_eq!(&read(pages, bounds).unwrap(), pages);

        let mut bad = pages.clone();
        bad[1].rel_offset -= 1;
        assert!(read(&bad, bounds).is_err());
        bad[1] = pages[1];
        bad[1].sample_count += 1;
        assert!(read(&bad, bounds).is_err());
        bad[1] = pages[1];
        bad[1].first_sid = SeriesId(2);
        assert!(read(&bad, bounds).is_err());
        let mut shortened = bounds.clone();
        shortened[0].time_range.min_ts += 1;
        assert!(read(pages, &shortened).is_err());
        let mut impossible = bounds.clone();
        impossible[1].time_range.max_ts += 1;
        assert!(read(pages, &impossible).is_err());
    }

    #[test]
    fn series_bitmap_preserves_owned_treemap_wire_bytes() {
        let first = SeriesId::encode(SlotId(0), 1).unwrap();
        let last = SeriesId::encode(SlotId(4095), SeriesId::MAX_LOCAL_ID).unwrap();
        let mut owned = RoaringTreemap::new();
        owned.insert(first.0);
        owned.insert(last.0);
        let mut raw = Vec::new();
        owned.serialize_into(&mut raw).unwrap();
        let mut legacy = Vec::new();
        put_len_bytes(&mut legacy, &raw);

        let mut reader = Reader::new(&legacy);
        let decoded = decode_series_bitmap(&mut reader).unwrap();
        assert!(reader.is_empty());
        assert_eq!(decoded.len(), 2);
        assert!(decoded.contains(first));
        assert!(decoded.contains(last));
        let mut writer = decoded.clone();
        assert!(writer.insert(SeriesId::encode(SlotId(0), 2).unwrap()));
        let mut encoded = Vec::new();
        encode_series_bitmap(&mut encoded, &decoded).unwrap();
        assert_eq!(encoded, legacy);

        let mut indexed = decoded.clone();
        let rows = [first, last].map(|series_id| SeriesTimeBounds {
            series_id,
            time_range: TimeRange::inclusive(-1, 1).unwrap(),
        });
        indexed.share_index(&rows.to_vec().into()).unwrap();
        encoded.clear();
        encode_series_bitmap(&mut encoded, &indexed).unwrap();
        assert_eq!(encoded, legacy);
        assert_eq!(indexed, decoded);
    }

    #[test]
    fn part_index_rejects_equal_count_different_ids() {
        let mut bitmap = SeriesIdBitmap::new();
        bitmap.insert(SeriesId(1));
        bitmap.insert(SeriesId(3));
        let rows = [1, 2].map(|id| SeriesTimeBounds {
            series_id: SeriesId(id),
            time_range: TimeRange::inclusive(0, 1).unwrap(),
        });
        let mut encoded = Vec::new();
        encode_series_bitmap(&mut encoded, &bitmap).unwrap();
        encode_series_time_bounds(&mut encoded, 0, &rows).unwrap();
        assert!(matches!(
            decode_part_series_index(&mut Reader::new(&encoded), 0, false),
            Err(ContractError::CorruptFormat(_))
        ));
    }

    #[test]
    fn series_time_bounds_handles_i64_min_max_extremes_without_overflow() {
        let s1 = SeriesId::encode(SlotId(0), 1).expect("s1");
        let s2 = SeriesId::encode(SlotId(4095), (1u64 << 48) - 1).expect("s2");
        let bounds = vec![
            SeriesTimeBounds {
                series_id: s1,
                time_range: TimeRange::inclusive(i64::MIN, i64::MAX).expect("tr1"),
            },
            SeriesTimeBounds {
                series_id: s2,
                time_range: TimeRange::inclusive(0, i64::MAX).expect("tr2"),
            },
        ];
        let mut buf = Vec::new();
        encode_series_time_bounds(&mut buf, i64::MIN, &bounds).expect("encode");
        let index = hourwing_tablet_contract::SeriesTimeIndex::from(bounds.clone());
        let mut packed = Vec::new();
        encode_series_time_bounds_iter(&mut packed, i64::MIN, index.iter()).unwrap();
        assert_eq!(packed, buf);
        let mut r = Reader::new(&buf);
        let decoded = decode_series_time_bounds(&mut r, i64::MIN).expect("decode");
        assert_eq!(decoded, bounds);
        assert!(r.is_empty());
    }

    #[test]
    fn packed_bounds_preserve_wire_bytes_and_encoder_checks() {
        use hourwing_tablet_contract::SeriesTimeIndex;
        let row = |id, min_ts, max_ts| SeriesTimeBounds {
            series_id: SeriesId(id),
            time_range: TimeRange { min_ts, max_ts },
        };
        let first = row(1, -10, 0);
        let second = row(4, 0, 2);
        let encode = |rows: Vec<_>| {
            let mut bytes = Vec::new();
            encode_series_time_bounds_iter(&mut bytes, -10, SeriesTimeIndex::from(rows).iter())?;
            Ok::<_, ContractError>(bytes)
        };
        assert_eq!(
            encode(vec![first, second]).unwrap(),
            [2, 1, 0, 10, 3, 10, 2]
        );
        for rows in [
            vec![first, first],
            vec![second, first],
            vec![row(1, -11, 0)],
            vec![row(1, 5, 4)],
        ] {
            assert!(matches!(
                encode(rows),
                Err(ContractError::InvalidArgument(_))
            ));
        }
    }

    fn custom_histogram_rows(bounds: u32, points: i64) -> Vec<TimedSample> {
        let h = Histogram {
            schema: -53,
            zero_threshold: 0.0,
            sum: 0.0,
            reset_hint: ResetHint::Unknown,
            positive_spans: Vec::new(),
            negative_spans: Vec::new(),
            custom_values: (0..bounds).map(f64::from).collect(),
            counts: HistogramCounts::Integer {
                count: 0,
                zero_count: 0,
                positive_deltas: Vec::new(),
                negative_deltas: Vec::new(),
            },
        };
        h.validate().unwrap();
        assert_eq!(h.bucket_count(), 0);
        let value = SampleValue::Histogram(Arc::new(h));
        (1..=points)
            .map(|timestamp_ms| TimedSample {
                series_id: SeriesId::encode(SlotId(0), 1).unwrap(),
                timestamp_ms,
                start_timestamp_ms: 0,
                origin: OriginSeq::new(Epoch(1), TabletSeq(1), 0),
                value: value.clone(),
            })
            .collect()
    }

    #[test]
    fn frame_choice_preserves_validation_and_checks_each_complete_sample() {
        let mut rows = custom_histogram_rows(2, 4);
        rows[1].value = SampleValue::Float(2.0);
        rows[3].timestamp_ms = rows[2].timestamp_ms;
        for first_pair_equal in [false, true] {
            if first_pair_equal {
                rows[1].timestamp_ms = rows[0].timestamp_ms;
            }
            let mut expected = Vec::new();
            encode_timed_sample(&mut expected, &rows[0]);
            let mut out = Vec::new();
            assert_eq!(
                encode_timed_samples(
                    &mut out,
                    &rows,
                    |value| if matches!(value, SampleValue::Float(_)) {
                        Err("value")
                    } else {
                        Ok(())
                    },
                    |_| Ok(())
                ),
                Err("value")
            );
            assert_eq!(out, expected);
            let limit = expected.len();
            encode_timed_sample(&mut expected, &rows[1]);
            out.clear();
            assert_eq!(
                encode_timed_samples(
                    &mut out,
                    &rows,
                    |_| Ok(()),
                    |bytes| if bytes.len() > limit {
                        Err("size")
                    } else {
                        Ok(())
                    }
                ),
                Err("size")
            );
            assert_eq!(out, expected);
            for sample in &rows[2..] {
                encode_timed_sample(&mut expected, sample);
            }
            out.clear();
            encode_timed_samples(&mut out, &rows, check_stored_value, |_| Ok(())).unwrap();
            assert_eq!(out, expected);
        }
    }

    #[test]
    fn timed_sample_runs_match_51b7ba45_bytes() {
        let row = |id, timestamp_ms, start_timestamp_ms, epoch, seq, ordinal, value| TimedSample {
            series_id: SeriesId(id),
            timestamp_ms,
            start_timestamp_ms,
            origin: OriginSeq::new(Epoch(epoch), TabletSeq(seq), ordinal),
            value: SampleValue::Float(value),
        };
        let stale = f64::from_bits(0x7ff0_0000_0000_0002);
        // Hit the cache, change one timing field at a time, then repeat the last row.
        let rows = [
            row(1, 100, 7, 2, 127, 0, 1.0),
            row(128, 100, 7, 2, 127, 0, stale),
            row(128, 100, 7, 2, 127, 1, -0.0),
            row(128, 100, 7, 3, 127, 1, 2.0),
            row(128, 100, 7, 3, 128, 1, -1.0),
            row(128, 100, -2, 3, 128, 1, 0.0),
            row(128, -1, -2, 3, 128, 1, stale),
            row(128, -1, -2, 3, 128, 1, stale),
        ];
        // Hand-encoded 51b7ba45 rows: ID, zigzag time/start, epoch, seq, ordinal,
        // float tag (0x00), then eight little-endian IEEE 754 bytes.
        let expected: &[u8] = &[
            1, 0xc8, 1, 14, 2, 127, 0, 0x00, 0, 0, 0, 0, 0, 0, 0xf0, 0x3f, // 1.0
            0x80, 1, 0xc8, 1, 14, 2, 127, 0, 0x00, 2, 0, 0, 0, 0, 0, 0xf0, 0x7f, // stale
            0x80, 1, 0xc8, 1, 14, 2, 127, 1, 0x00, 0, 0, 0, 0, 0, 0, 0, 0x80, // -0.0
            0x80, 1, 0xc8, 1, 14, 3, 127, 1, 0x00, 0, 0, 0, 0, 0, 0, 0, 0x40, // 2.0
            0x80, 1, 0xc8, 1, 14, 3, 0x80, 1, 1, 0x00, 0, 0, 0, 0, 0, 0, 0xf0, 0xbf, // -1.0
            0x80, 1, 0xc8, 1, 3, 3, 0x80, 1, 1, 0x00, 0, 0, 0, 0, 0, 0, 0, 0, // 0.0
            0x80, 1, 1, 3, 3, 0x80, 1, 1, 0x00, 2, 0, 0, 0, 0, 0, 0xf0, 0x7f, // stale
            0x80, 1, 1, 3, 3, 0x80, 1, 1, 0x00, 2, 0, 0, 0, 0, 0, 0xf0, 0x7f, // repeat
        ];
        let mut actual = Vec::new();
        encode_timed_samples(&mut actual, &rows, check_stored_value, |_| Ok(())).unwrap();
        assert_eq!(actual.as_slice(), expected);
        compare_frame_decode(expected, rows.len()).unwrap();
    }

    // Compare the consumed prefix as well as the error. Re-encoding checks
    // float bits, including stale markers and signed zero, even on failure.
    fn compare_frame_decode(bytes: &[u8], count: usize) -> Result<()> {
        let mut scalar = Reader::new(bytes);
        let mut frame = scalar;
        let mut expected = Vec::new();
        let reference: Result<()> = (0..count).try_for_each(|_| {
            encode_timed_sample(&mut expected, &decode_timed_sample(&mut scalar)?);
            Ok(())
        });
        let mut rows = Vec::new();
        let result = decode_timed_samples(&mut frame, count, &mut rows);
        let mut actual = Vec::new();
        for row in &rows {
            encode_timed_sample(&mut actual, row);
        }
        assert_eq!(result, reference);
        assert_eq!(frame.pos(), scalar.pos());
        assert_eq!(actual, expected);
        result
    }

    #[test]
    fn frame_decode_matches_scalar_at_every_cut_and_timing_change() {
        let first = TimedSample {
            series_id: SeriesId(1),
            timestamp_ms: i64::MAX,
            start_timestamp_ms: i64::MIN,
            origin: OriginSeq::new(Epoch(u64::MAX), TabletSeq(u64::MAX), u32::MAX),
            value: SampleValue::Float(-0.0),
        };
        let second = TimedSample {
            series_id: SeriesId::encode(SlotId(4095), SeriesId::MAX_LOCAL_ID).unwrap(),
            value: custom_histogram_rows(3, 1).pop().unwrap().value,
            ..first.clone()
        };
        let mut run = Vec::new();
        encode_timed_sample(&mut run, &first);
        encode_timed_sample(&mut run, &second);
        encode_timed_sample(&mut run, &first);
        for field in 0..5 {
            let mut changed = first.clone();
            match field {
                0 => changed.timestamp_ms -= 1,
                1 => changed.start_timestamp_ms += 1,
                2 => changed.origin.epoch -= 1,
                3 => changed.origin.tablet_seq -= 1,
                _ => changed.origin.ordinal -= 1,
            }
            let mut bytes = run.clone();
            encode_timed_sample(&mut bytes, &changed);
            encode_timed_sample(&mut bytes, &second);
            compare_frame_decode(&bytes, 5).unwrap();
            for end in 0..bytes.len() {
                assert!(compare_frame_decode(&bytes[..end], 5).is_err());
            }
        }
        // The remaining input can be shorter than the cached header and
        // still contain a complete row.
        let mut short = first;
        short.timestamp_ms = 0;
        short.start_timestamp_ms = 0;
        short.origin = OriginSeq::ZERO;
        encode_timed_sample(&mut run, &short);
        compare_frame_decode(&run, 4).unwrap();
    }

    #[test]
    fn frame_decode_checks_ids_overlong_varints_and_values_after_a_hit() {
        // A non-minimal zero is accepted by the scalar reader.
        let mut row = vec![1, 0x80, 0, 0, 1, 1, 0, 0];
        row.extend_from_slice(&0.0f64.to_le_bytes());
        let mut bytes = row.repeat(2);
        for count in 0..=2 {
            compare_frame_decode(&bytes, count).unwrap();
        }
        let malformed: &[&[u8]] = &[
            &[0, 0x80, 0, 0, 1, 1, 0, 0],                         // invalid ID
            &[2, 0x80, 0, 0, 1, 1, 0, 2],                         // invalid value tag
            &[2, 0x80, 0, 0, 1, 1, 0, 1, 0x80],                   // truncated histogram
            &[2, 0x80, 0, 0, 1, 1, 0x80, 0x80, 0x80, 0x80, 0x10], // ordinal overflow
        ];
        for suffix in malformed {
            bytes.truncate(2 * row.len());
            bytes.extend_from_slice(suffix);
            assert!(compare_frame_decode(&bytes, 3).is_err());
        }
        bytes.truncate(2 * row.len());
        bytes.push(2);
        bytes.extend_from_slice(&[0xff; 10]);
        assert!(compare_frame_decode(&bytes, 3).is_err());
    }

    #[test]
    fn timed_sample_runs_match_standalone_bytes_across_header_changes() {
        let histogram = custom_histogram_rows(3, 1).pop().unwrap().value;
        let mut actual = vec![0xab];
        let mut expected = actual.clone();
        let mut encoder = TimedSampleEncoder::new(&mut actual);
        // Change one field at a time, including backwards time and a new ordinal.
        for (timestamp_ms, start_timestamp_ms, epoch, seq, ordinal) in [
            (1_700_000_000_000, 0, 1, 127, 0),
            (-1, 0, 1, 127, 0),
            (-1, -2, 1, 127, 0),
            (-1, -2, 128, 127, 0),
            (-1, -2, 128, 128, 0),
            (-1, -2, 128, 128, 1),
            (i64::MAX, i64::MIN, u64::MAX, u64::MAX, u32::MAX),
        ] {
            // All three rows should reuse the range following the first one-byte ID.
            let timing_start = expected.len() + 1;
            for (id, value) in [
                (1, SampleValue::Float(-0.0)),
                ((1 << 48) | 7, histogram.clone()),
                (
                    128,
                    SampleValue::Float(f64::from_bits(0x7ff8_1234_5678_9abc)),
                ),
            ] {
                let row = TimedSample {
                    series_id: SeriesId(id),
                    timestamp_ms,
                    start_timestamp_ms,
                    origin: OriginSeq::new(Epoch(epoch), TabletSeq(seq), ordinal),
                    value,
                };
                put_uvarint(&mut expected, id);
                put_varint(&mut expected, timestamp_ms);
                put_varint(&mut expected, start_timestamp_ms);
                encode_origin_seq(&mut expected, row.origin);
                encode_sample_value(&mut expected, &row.value);
                assert_eq!(encoder.append(&row), expected.as_slice());
                assert_eq!(encoder.cached_key, Some(timing(&row)));
                assert_eq!(
                    &encoder.cached_buf[..encoder.cached_len],
                    &expected[timing_start..timing_start + encoder.cached_len]
                );
            }
        }
    }

    #[test]
    fn repeated_wal_headers_preserve_payload_and_histogram_limits() {
        use crate::wal::WalRecordPayload;
        use hourwing_tablet_contract::format::MAX_WAL_FRAME_PAYLOAD_BYTES;
        use hourwing_tablet_contract::ids::{ScopeId, SubBatchId, TabletId};
        use hourwing_tablet_contract::retry_ledger::MonoMillis;

        let encode = |samples, body: &mut Vec<u8>| {
            WalRecordPayload::PrimaryWrite {
                recorded_at: MonoMillis(1 << 28),
                sub_batch_id: SubBatchId(1),
                payload_sha256: [0; 32],
                series_defs: vec![],
                samples,
                exemplars: Vec::new(),
            }
            .encode_with_lsn_into(
                1,
                TabletId(1),
                Epoch(1),
                TabletSeq(1),
                ScopeId::DEFAULT,
                body,
            )
        };
        // Five-byte recorded_at gives 64 bytes before the rows. Each row has
        // six one-byte varints and 29 histogram bytes outside its f64 bounds.
        let limit = MAX_WAL_FRAME_PAYLOAD_BYTES as usize;
        let mut body = Vec::with_capacity(limit + 1);
        let mut rows = vec![custom_histogram_rows(65_536, 1).pop().unwrap(); 31];
        rows.extend(custom_histogram_rows(65_536 - (64 + 32 * 35) / 8, 1));
        let header = encode(rows.clone(), &mut body).unwrap();
        assert_eq!(body.len(), limit);
        assert_eq!(header.payload_crc32c, crc32c::crc32c(&body));
        rows[31].series_id = SeriesId(128); // One more byte on a cache hit.
        assert_eq!(
            encode(rows, &mut body),
            Err(ContractError::CorruptFormat(
                "WAL frame payload_len exceeds MAX_WAL_FRAME_PAYLOAD_BYTES"
            ))
        );
        assert_eq!(body.len(), limit + 1);
        let mut invalid = custom_histogram_rows(1, 1);
        invalid.extend(custom_histogram_rows(65_537, 1));
        assert_eq!(
            encode(invalid, &mut body),
            Err(ContractError::InvalidArgument(
                "histogram vector exceeds page decoder limit"
            ))
        );
    }

    #[test]
    fn sample_value_matches_legacy_bytes() {
        let mut actual = vec![0xab];
        let mut expected = actual.clone();
        for v in [0.0, -0.0, 123.456, f64::from_bits(0x7ff8_1234_5678_9abc)] {
            let start = actual.len();
            encode_sample_value(&mut actual, &SampleValue::Float(v));
            expected.push(0);
            expected.extend_from_slice(&v.to_bits().to_le_bytes());
            assert_eq!(actual, expected);

            let truncated = &actual[start..actual.len() - 1];
            assert!(matches!(
                decode_sample_value(&mut Reader::new(truncated)),
                Err(ContractError::CorruptFormat("truncated f64 bits"))
            ));
        }

        let rows = custom_histogram_rows(1, 1);
        encode_sample_value(&mut actual, &rows[0].value);
        expected.extend([1, 105]); // Histogram tag and zigzag(-53).
        expected.extend([0; 19]); // Threshold, sum, reset hint and empty spans.
        expected.push(1); // One custom bound.
        expected.extend(0.0f64.to_le_bytes());
        expected.extend([0; 5]); // Empty integer counts.
        assert_eq!(actual, expected);
    }

    #[test]
    fn custom_histogram_page_limits_match_the_decoder_without_appending_on_error() {
        let limit = 16 * 1024 * 1024;
        assert_eq!(checked_page_raw_len(limit).unwrap() as usize, limit);
        assert!(checked_page_raw_len(limit + 1).is_err());

        // The bounds alone fill 16 MiB, leaving no room for even the run count.
        let mut sink = b"prefix".to_vec();
        let rows = custom_histogram_rows(65_536, 32);
        assert!(matches!(
            encode_samples_page(&rows, 1, &mut sink),
            Err(ContractError::InvalidArgument("page raw_len out of bounds"))
        ));
        assert_eq!(sink.as_slice(), b"prefix");

        // Structurally valid for remote write, but outside the per-vector
        // storage limit even as a singleton well below 16 MiB.
        let oversized = custom_histogram_rows(65_537, 1);
        assert!(matches!(
            encode_samples_page(&oversized, 1, &mut sink),
            Err(ContractError::InvalidArgument(_))
        ));
        assert_eq!(sink.as_slice(), b"prefix");
        assert!(matches!(
            build_encoded_sample_section(oversized, 1),
            Err(ContractError::InvalidArgument(_))
        ));
    }

    #[test]
    fn custom_histogram_max_bounds_reopen_in_l0_and_l1() {
        use crate::l0_part::{write_l0_part_file, L0PartReader};
        use crate::l1_part::{write_l1_part_file, L1PartBuildParams, L1PartReader};
        use hourwing_faultfs::{CrashFs, CrashLimits, Fs, Open};
        use hourwing_tablet_contract::ids::{ScopeId, TabletId};
        use std::path::Path;

        let fs = CrashFs::with_limits(CrashLimits {
            max_file_bytes: 20 << 20,
            max_total_bytes: 40 << 20,
            ..CrashLimits::default()
        });
        let (l0, l1) = (Path::new("/custom.l0"), Path::new("/custom.l1"));
        let scope = ScopeId(2);
        let rows = custom_histogram_rows(65_536, 32);
        write_l0_part_file(
            &fs,
            l0,
            1,
            TabletId(1),
            BTreeMap::from([(scope, rows.clone())]),
            1,
        )
        .unwrap();
        let params = L1PartBuildParams {
            part_id: 2,
            level: 1,
            tablet_id: TabletId(1),
            scope_id: scope,
            hash_shard: (0, 0),
            zstd_level: 1,
        };
        write_l1_part_file(&fs, l1, params, rows.clone()).unwrap();
        fs.sync_dir(Path::new("/")).unwrap();
        let recovered = fs.crash_image().recover();
        let l0 = L0PartReader::open(recovered.open(l0, Open::READ).unwrap()).unwrap();
        let l1 = L1PartReader::open(recovered.open(l1, Open::READ).unwrap()).unwrap();
        let index = l0.read_section_index(scope).unwrap().unwrap();
        assert_eq!(index.pages.len(), rows.len());
        assert_eq!(index.pages.as_slice(), l1.pages());

        // Read one point at a time so only one decoded boundary vector is live.
        let watermark = ReadWatermark::new(Epoch(1), TabletSeq(1));
        for row in &rows {
            let range = TimeRange::inclusive(row.timestamp_ms, row.timestamp_ms).unwrap();
            let expected = std::slice::from_ref(row);
            let ts = row.timestamp_ms;
            assert!(
                l0.query_scope_series(scope, row.series_id, watermark, range)
                    .unwrap()
                    == expected,
                "L0 mismatch at {ts}"
            );
            assert!(
                l1.query_series(row.series_id, watermark, range).unwrap() == expected,
                "L1 mismatch at {ts}"
            );
        }
    }

    #[test]
    fn custom_histogram_reopens_legacy_l1_page_above_the_soft_target() {
        use crate::l1_part::L1PartReader;
        use hourwing_faultfs::{write_all_at, CrashFs, File, Fs, Open};
        use std::path::Path;

        // Reconstruct a v2 file independently of the section packer. The old
        // estimate put both points in one valid ~64 KiB page. Today they split.
        let rows = custom_histogram_rows(4096, 2);
        let section = build_encoded_sample_section(rows.clone(), 1).unwrap();
        assert_eq!(section.page_entries.len(), 2);
        let mut bytes = Vec::new();
        let page = encode_samples_page(&rows, 1, &mut bytes).unwrap();

        // Pin the old column layout and the histogram wire bytes independently
        // of zstd's choice of compressed representation.
        let mut value = vec![1, 105]; // histogram, zigzag(-53)
        value.extend([0; 19]); // threshold, sum, reset hint, no spans
        put_uvarint(&mut value, 4096);
        for i in 0..4096 {
            value.extend(f64::from(i).to_le_bytes());
        }
        value.extend([0; 5]); // integer counts, no observations or deltas
        let mut raw = vec![1, 0, 4, 2]; // one run, no flags, meta and timestamp lengths
        put_uvarint(&mut raw, 2 * value.len() as u64);
        raw.push(1); // sequence length
        raw.extend([0, 2, (5 << 3) | 1, 0]); // row values, constant timestamp delta
        raw.extend([2, 2]); // first timestamp 1, delta 1
        raw.extend_from_slice(&value);
        raw.extend_from_slice(&value);
        raw.push(2); // constant sequence 1
        assert!(raw.len() > TARGET_PAGE_RAW_BYTES);
        assert!(decompress_framed_block(&bytes).unwrap() == raw);

        let mut meta = 2u32.to_le_bytes().to_vec();
        meta.extend([1, 1, 1, 2, 0, 0, 0]); // part, level, tablet, scope, unsharded
        meta.extend([2, 4, 2]); // time range [1, 2], two samples
        encode_origin_seq(&mut meta, page.min_origin);
        encode_origin_seq(&mut meta, page.max_origin);
        encode_series_bitmap(&mut meta, &section.series_bitmap).unwrap();
        encode_series_time_bounds(&mut meta, 1, &section.series_time_bounds).unwrap();
        meta.push(1);
        page.encode(&mut meta);
        let offset = bytes.len() as u64;
        let framed = compress_framed_block(&meta, 1).unwrap();
        bytes.extend_from_slice(&framed);
        let footer = bytes.len();
        bytes.extend(offset.to_le_bytes());
        bytes.extend((framed.len() as u32).to_le_bytes());
        bytes.extend(crc32c::crc32c(&framed).to_le_bytes());
        bytes.extend_from_slice(b"HWPART01");
        bytes.extend([0; 4]);
        bytes.extend(crc32c::crc32c(&bytes[footer..]).to_le_bytes());

        let fs = CrashFs::new();
        let path = Path::new("/legacy.l1");
        let file = fs.open(path, Open::NEW).unwrap();
        write_all_at(&file, &bytes, 0).unwrap();
        file.sync_all().unwrap();
        fs.sync_dir(Path::new("/")).unwrap();
        let recovered = fs.crash_image().recover();
        let reader = L1PartReader::open(recovered.open(path, Open::READ).unwrap()).unwrap();
        assert_eq!(reader.pages(), &[page]);
        assert!(reader.read_all_samples().unwrap() == rows);
    }

    #[test]
    fn page_codec_roundtrips_mixed_samples_and_detects_bit_flip() {
        let s1 = SeriesId::encode(SlotId(3), 1).expect("s1");
        let samples = vec![
            TimedSample {
                series_id: s1,
                timestamp_ms: -1_000,
                start_timestamp_ms: -2_000,
                value: SampleValue::Float(-0.0),
                origin: OriginSeq::new(Epoch(1), TabletSeq(1), 0),
            },
            TimedSample {
                series_id: s1,
                timestamp_ms: 5_000,
                start_timestamp_ms: 0,
                value: SampleValue::Histogram(Arc::new(Histogram {
                    schema: 0,
                    zero_threshold: 0.0,
                    sum: 7.5,
                    reset_hint: ResetHint::Yes,
                    positive_spans: vec![Span {
                        offset: 0,
                        length: 1,
                    }],
                    negative_spans: Vec::new(),
                    custom_values: Vec::new(),
                    counts: HistogramCounts::Integer {
                        count: 3,
                        zero_count: 1,
                        positive_deltas: vec![2],
                        negative_deltas: Vec::new(),
                    },
                })),
                origin: OriginSeq::new(Epoch(2), TabletSeq(9), 1),
            },
        ];

        let mut sink = Vec::new();
        let entry = encode_samples_page(&samples, 1, &mut sink).expect("encode page");
        let decoded = decode_samples_page(&entry, &sink).expect("decode page");
        assert_eq!(decoded, samples);

        let mut corrupted = sink.clone();
        corrupted[4] ^= 0x04;
        assert!(matches!(
            decode_samples_page(&entry, &corrupted),
            Err(ContractError::CorruptFormat("page outer CRC32C mismatch"))
        ));

        // Corrupt the inner CRC while recomputing the outer CRC to confirm inner verification runs.
        let mut inner_corrupted = sink.clone();
        let inner_pos = inner_corrupted.len() - 1;
        inner_corrupted[inner_pos] ^= 0x01;
        let mut forged_entry = entry;
        forged_entry.crc32c = crc32c::crc32c(&inner_corrupted);
        assert!(matches!(
            decode_samples_page(&forged_entry, &inner_corrupted),
            Err(ContractError::CorruptFormat("page inner CRC32C mismatch"))
        ));
    }

    #[test]
    fn fast_negative_zstd_and_linear_section_bounds_match_unsorted_and_sorted() {
        let s1 = SeriesId::encode(SlotId(1), 1).expect("s1");
        let s2 = SeriesId::encode(SlotId(1), 2).expect("s2");
        let s3 = SeriesId::encode(SlotId(2), 1).expect("s3");
        let unsorted = vec![
            TimedSample {
                series_id: s3,
                timestamp_ms: 300,
                start_timestamp_ms: 0,
                value: SampleValue::Float(3.0),
                origin: OriginSeq::new(Epoch(1), TabletSeq(4), 0),
            },
            TimedSample {
                series_id: s1,
                timestamp_ms: 500,
                start_timestamp_ms: 0,
                value: SampleValue::Float(1.5),
                origin: OriginSeq::new(Epoch(1), TabletSeq(2), 1),
            },
            TimedSample {
                series_id: s2,
                timestamp_ms: 200,
                start_timestamp_ms: 0,
                value: SampleValue::Float(2.0),
                origin: OriginSeq::new(Epoch(1), TabletSeq(3), 0),
            },
            TimedSample {
                series_id: s1,
                timestamp_ms: 100,
                start_timestamp_ms: 0,
                value: SampleValue::Float(1.0),
                origin: OriginSeq::new(Epoch(1), TabletSeq(1), 0),
            },
            TimedSample {
                series_id: s2,
                timestamp_ms: 400,
                start_timestamp_ms: 0,
                value: SampleValue::Float(2.5),
                origin: OriginSeq::new(Epoch(1), TabletSeq(5), 0),
            },
        ];
        let mut sorted = unsorted.clone();
        sorted.sort_unstable_by(|a, b| {
            a.series_id
                .cmp(&b.series_id)
                .then_with(|| a.timestamp_ms.cmp(&b.timestamp_ms))
                .then_with(|| a.origin.cmp(&b.origin))
        });

        let fast_sec = build_encoded_sample_section(unsorted, -3).expect("fast zstd -3");
        let std_sec = build_encoded_sample_section(sorted.clone(), 1).expect("std zstd 1");
        assert_eq!(fast_sec.series_bitmap, std_sec.series_bitmap);
        assert_eq!(fast_sec.series_time_bounds, std_sec.series_time_bounds);
        assert_eq!(fast_sec.time_range, TimeRange::inclusive(100, 500).unwrap());
        assert_eq!(
            fast_sec.min_origin,
            OriginSeq::new(Epoch(1), TabletSeq(1), 0)
        );
        assert_eq!(
            fast_sec.max_origin,
            OriginSeq::new(Epoch(1), TabletSeq(5), 0)
        );
        assert_eq!(fast_sec.series_time_bounds.len(), 3);
        assert_eq!(
            fast_sec.series_time_bounds[0].time_range,
            TimeRange::inclusive(100, 500).unwrap()
        );
        assert_eq!(
            fast_sec.series_time_bounds[1].time_range,
            TimeRange::inclusive(200, 400).unwrap()
        );
        assert_eq!(
            fast_sec.series_time_bounds[2].time_range,
            TimeRange::inclusive(300, 300).unwrap()
        );

        let mut decoded = Vec::new();
        let mut raw_buf = Vec::new();
        for p in &fast_sec.page_entries {
            let slice = &fast_sec.page_bytes
                [p.rel_offset as usize..(p.rel_offset as usize + p.byte_len as usize)];
            decode_samples_page_into(p, slice, &mut raw_buf, &mut decoded).expect("decode fast");
        }
        assert_eq!(decoded, sorted);

        let framed = compress_framed_block(b"fast-negative-zstd-payload", -3).expect("framed -3");
        assert_eq!(
            decompress_framed_block(&framed).expect("decompress -3"),
            b"fast-negative-zstd-payload"
        );
    }
}

// SPDX-License-Identifier: Apache-2.0
//! Lossless sample, zstd columnar/typed page, `SeriesIdBitmap`, and per-series `[min_ts, max_ts]`
//! codecs shared by `HWTBL0P1` L0 parts, `HWPART01` L1+ parts, and shared WAL payloads.

use hourwing_encoding::varint::{put_len_bytes, put_uvarint, put_varint, Reader};
use hourwing_tablet_contract::coverage::TimeRange;
use hourwing_tablet_contract::engine::{LogicalSliceChunk, LogicalSliceSelector, TimedSample};
use hourwing_tablet_contract::error::{ContractError, Result};
use hourwing_tablet_contract::format::protocol_digest;
use hourwing_tablet_contract::ids::{Epoch, OriginSeq, ReadWatermark, SeriesId, TabletSeq};
use hourwing_tablet_contract::parts::{SeriesIdBitmap, SeriesTimeBounds};
use hourwing_tablet_contract::{Histogram, HistogramCounts, ResetHint, SampleValue, Span};
use roaring::RoaringTreemap;
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::sync::Arc;

/// Maximum samples packed into a single encoded part page.
pub const MAX_SAMPLES_PER_PAGE: usize = 2048;
/// Target uncompressed byte budget before flushing a page.
pub const TARGET_PAGE_RAW_BYTES: usize = 48 * 1024;
/// Hard upper bound on decompressed page size to guard against corrupt inputs (`16 MiB`).
pub const MAX_DECOMPRESSED_PAGE_BYTES: usize = 16 * 1024 * 1024;
/// Hard upper bound on decompressed index/manifest payloads (`64 MiB`).
pub const MAX_DECOMPRESSED_META_BYTES: usize = 64 * 1024 * 1024;
/// Maximum histogram spans/buckets accepted during decoding.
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
        self.max_origin.is_visible_at(watermark)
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
pub fn encode_sample_value(out: &mut Vec<u8>, value: &SampleValue) {
    match value {
        SampleValue::Float(v) => {
            out.push(0u8);
            out.extend_from_slice(&v.to_bits().to_le_bytes());
        }
        SampleValue::Histogram(h) => {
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

/// Encodes one standalone [`TimedSample`] (used in WAL frames).
pub fn encode_timed_sample(out: &mut Vec<u8>, sample: &TimedSample) {
    put_uvarint(out, sample.series_id.0);
    put_varint(out, sample.timestamp_ms);
    put_varint(out, sample.start_timestamp_ms);
    encode_origin_seq(out, sample.origin);
    encode_sample_value(out, &sample.value);
}

/// Decodes one standalone [`TimedSample`].
pub fn decode_timed_sample(r: &mut Reader<'_>) -> Result<TimedSample> {
    let sid_raw = r
        .uvarint()
        .map_err(|_| ContractError::CorruptFormat("TimedSample series_id"))?;
    let series_id = SeriesId::try_from_raw(sid_raw)?;
    let timestamp_ms = r
        .varint()
        .map_err(|_| ContractError::CorruptFormat("TimedSample timestamp_ms"))?;
    let start_timestamp_ms = r
        .varint()
        .map_err(|_| ContractError::CorruptFormat("TimedSample start_timestamp_ms"))?;
    let origin = decode_origin_seq(r)?;
    let value = decode_sample_value(r)?;
    Ok(TimedSample {
        series_id,
        timestamp_ms,
        start_timestamp_ms,
        value,
        origin,
    })
}

/// Encodes a slice of sorted `(series_id, timestamp_ms, origin)` samples into a zstd-compressed,
/// CRC32C-protected page frame and appends it to `sink`.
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
    let mut compressor = zstd::bulk::Compressor::new(normalize_zstd_level(zstd_level))
        .map_err(|_| ContractError::CorruptFormat("zstd compressor init failed"))?;
    let mut raw = Vec::with_capacity(samples.len().saturating_mul(24));
    let mut compressed = Vec::new();
    let mut run_ranges = Vec::new();
    encode_samples_page_with_ctx(
        samples,
        &mut compressor,
        &mut raw,
        &mut compressed,
        &mut run_ranges,
        sink,
    )
}

fn encode_samples_page_with_ctx(
    samples: &[TimedSample],
    compressor: &mut zstd::bulk::Compressor<'_>,
    raw: &mut Vec<u8>,
    compressed: &mut Vec<u8>,
    run_ranges: &mut Vec<(SeriesId, usize, usize)>,
    sink: &mut Vec<u8>,
) -> Result<PageIndexEntry> {
    if samples.is_empty() || samples.len() > MAX_SAMPLES_PER_PAGE {
        return Err(ContractError::InvalidArgument(
            "page sample count must be within 1..=MAX_SAMPLES_PER_PAGE",
        ));
    }

    let first_sid = samples[0].series_id;
    let mut last_sid = first_sid;
    let mut min_ts = samples[0].timestamp_ms;
    let mut max_ts = samples[0].timestamp_ms;
    let mut min_origin = samples[0].origin;
    let mut max_origin = samples[0].origin;

    // Group consecutive samples by SeriesId for compact delta encoding.
    raw.clear();
    let needed_raw = samples.len().saturating_mul(24);
    if raw.capacity() < needed_raw {
        raw.reserve(needed_raw - raw.len());
    }
    put_uvarint(raw, samples.len() as u64);

    run_ranges.clear();
    for (idx, s) in samples.iter().enumerate() {
        if idx > 0 && s.series_id < samples[idx - 1].series_id {
            return Err(ContractError::InvalidArgument(
                "page samples must be sorted by non-decreasing SeriesId",
            ));
        }
        last_sid = s.series_id;
        min_ts = min_ts.min(s.timestamp_ms);
        max_ts = max_ts.max(s.timestamp_ms);
        min_origin = min_origin.min(s.origin);
        max_origin = max_origin.max(s.origin);

        match run_ranges.last_mut() {
            Some(last) if last.0 == s.series_id => last.2 = idx + 1,
            _ => run_ranges.push((s.series_id, idx, idx + 1)),
        }
    }

    put_uvarint(raw, run_ranges.len() as u64);
    let mut prev_sid = 0u64;
    for &(sid, start, end) in run_ranges.iter() {
        let run = &samples[start..end];
        put_uvarint(raw, sid.0 - prev_sid);
        prev_sid = sid.0;
        put_uvarint(raw, run.len() as u64);

        let all_float = run.iter().all(|s| matches!(s.value, SampleValue::Float(_)));
        let any_start_ts = run.iter().any(|s| s.start_timestamp_ms != 0);
        let flags = u8::from(!all_float) | (u8::from(any_start_ts) << 1);
        raw.push(flags);

        // Delta-encode timestamps, origins, optional start_timestamps, and values.
        let mut prev_ts = 0i64;
        let mut prev_epoch = 0u64;
        let mut prev_seq = 0u64;
        for (i, s) in run.iter().enumerate() {
            if i == 0 {
                put_varint(raw, s.timestamp_ms);
                put_uvarint(raw, s.origin.epoch);
                put_uvarint(raw, s.origin.tablet_seq);
            } else {
                put_varint(raw, s.timestamp_ms.wrapping_sub(prev_ts));
                put_varint(raw, s.origin.epoch.wrapping_sub(prev_epoch) as i64);
                put_varint(raw, s.origin.tablet_seq.wrapping_sub(prev_seq) as i64);
            }
            put_uvarint(raw, u64::from(s.origin.ordinal));
            prev_ts = s.timestamp_ms;
            prev_epoch = s.origin.epoch;
            prev_seq = s.origin.tablet_seq;

            if any_start_ts {
                put_varint(raw, s.start_timestamp_ms);
            }
            if all_float {
                if let SampleValue::Float(v) = s.value {
                    raw.extend_from_slice(&v.to_bits().to_le_bytes());
                }
            } else {
                encode_sample_value(raw, &s.value);
            }
        }
    }

    let raw_len = u32::try_from(raw.len())
        .map_err(|_| ContractError::InvalidArgument("raw page exceeds u32"))?;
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
        first_sid,
        last_sid,
        min_ts,
        max_ts,
        min_origin,
        max_origin,
        rel_offset,
        byte_len,
        sample_count: samples.len() as u32,
        crc32c: frame_crc,
    })
}

/// Verifies page CRC32C, decompresses the zstd payload, and decodes all [`TimedSample`]s in the page.
pub fn decode_samples_page(entry: &PageIndexEntry, frame_bytes: &[u8]) -> Result<Vec<TimedSample>> {
    let mut raw = Vec::new();
    let mut out = Vec::with_capacity(entry.sample_count as usize);
    decode_samples_page_into(entry, frame_bytes, &mut raw, &mut out)?;
    Ok(out)
}

/// Verifies page CRC32C, reuses `raw_buf` and the thread-local zstd decompressor, and appends
/// decoded [`TimedSample`] rows directly into `out`.
pub(crate) fn decode_samples_page_into(
    entry: &PageIndexEntry,
    frame_bytes: &[u8],
    raw_buf: &mut Vec<u8>,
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

    let mut r = Reader::new(raw_buf);
    let total_samples = usize::try_from(
        r.uvarint()
            .map_err(|_| ContractError::CorruptFormat("page sample_count"))?,
    )
    .map_err(|_| ContractError::CorruptFormat("page sample_count overflow"))?;
    if total_samples != entry.sample_count as usize || total_samples > MAX_SAMPLES_PER_PAGE {
        return Err(ContractError::CorruptFormat("page sample_count mismatch"));
    }

    let n_runs = usize::try_from(
        r.uvarint()
            .map_err(|_| ContractError::CorruptFormat("page n_runs"))?,
    )
    .map_err(|_| ContractError::CorruptFormat("page n_runs overflow"))?;
    if n_runs == 0 || n_runs > total_samples {
        return Err(ContractError::CorruptFormat("page n_runs out of bounds"));
    }

    let start_len = out.len();
    out.reserve(total_samples);
    let mut prev_sid = 0u64;
    for _ in 0..n_runs {
        let sid_delta = r
            .uvarint()
            .map_err(|_| ContractError::CorruptFormat("page sid_delta"))?;
        let sid_raw = prev_sid
            .checked_add(sid_delta)
            .ok_or(ContractError::CorruptFormat("page sid overflow"))?;
        prev_sid = sid_raw;
        let series_id = SeriesId::try_from_raw(sid_raw)?;

        let run_len = usize::try_from(
            r.uvarint()
                .map_err(|_| ContractError::CorruptFormat("page run_len"))?,
        )
        .map_err(|_| ContractError::CorruptFormat("page run_len overflow"))?;
        let decoded_so_far = out.len() - start_len;
        if run_len == 0 || decoded_so_far.saturating_add(run_len) > total_samples {
            return Err(ContractError::CorruptFormat("page run_len out of bounds"));
        }

        let flags = r
            .u8()
            .map_err(|_| ContractError::CorruptFormat("page run flags"))?;
        if (flags & !0b11) != 0 {
            return Err(ContractError::CorruptFormat("unknown page run flags"));
        }
        let all_float = (flags & 0b01) == 0;
        let any_start_ts = (flags & 0b10) != 0;

        let mut prev_ts = 0i64;
        let mut prev_epoch = 0u64;
        let mut prev_seq = 0u64;
        for i in 0..run_len {
            let (timestamp_ms, epoch, tablet_seq) = if i == 0 {
                let ts = r
                    .varint()
                    .map_err(|_| ContractError::CorruptFormat("page first ts"))?;
                let ep = r
                    .uvarint()
                    .map_err(|_| ContractError::CorruptFormat("page first epoch"))?;
                let sq = r
                    .uvarint()
                    .map_err(|_| ContractError::CorruptFormat("page first seq"))?;
                (ts, ep, sq)
            } else {
                let d_ts = r
                    .varint()
                    .map_err(|_| ContractError::CorruptFormat("page delta ts"))?;
                let d_ep = r
                    .varint()
                    .map_err(|_| ContractError::CorruptFormat("page delta epoch"))?;
                let d_sq = r
                    .varint()
                    .map_err(|_| ContractError::CorruptFormat("page delta seq"))?;
                (
                    prev_ts.wrapping_add(d_ts),
                    prev_epoch.wrapping_add(d_ep as u64),
                    prev_seq.wrapping_add(d_sq as u64),
                )
            };
            let ordinal = u32::try_from(
                r.uvarint()
                    .map_err(|_| ContractError::CorruptFormat("page ordinal"))?,
            )
            .map_err(|_| ContractError::CorruptFormat("page ordinal overflow"))?;
            prev_ts = timestamp_ms;
            prev_epoch = epoch;
            prev_seq = tablet_seq;

            let start_timestamp_ms = if any_start_ts {
                r.varint()
                    .map_err(|_| ContractError::CorruptFormat("page start_timestamp_ms"))?
            } else {
                0
            };
            let value = if all_float {
                SampleValue::Float(decode_f64_bits(&mut r)?)
            } else {
                decode_sample_value(&mut r)?
            };

            out.push(TimedSample {
                series_id,
                timestamp_ms,
                start_timestamp_ms,
                value,
                origin: OriginSeq::new(Epoch(epoch), TabletSeq(tablet_seq), ordinal),
            });
        }
    }

    if !r.is_empty() || (out.len() - start_len) != total_samples {
        return Err(ContractError::CorruptFormat("trailing bytes in page"));
    }
    Ok(())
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
    mut samples: Vec<TimedSample>,
    zstd_level: i32,
) -> Result<EncodedSampleSection> {
    if samples.is_empty() {
        return Err(ContractError::InvalidArgument(
            "cannot build part section from empty samples",
        ));
    }

    let cmp_sample = |a: &TimedSample, b: &TimedSample| {
        a.series_id
            .cmp(&b.series_id)
            .then_with(|| a.timestamp_ms.cmp(&b.timestamp_ms))
            .then_with(|| a.origin.cmp(&b.origin))
    };
    if !samples.is_sorted_by(|a, b| cmp_sample(a, b) != std::cmp::Ordering::Greater) {
        samples.sort_unstable_by(cmp_sample);
    }

    let mut series_bitmap = SeriesIdBitmap::new();
    let mut series_time_bounds = Vec::new();
    let mut min_ts = samples[0].timestamp_ms;
    let mut max_ts = samples[0].timestamp_ms;
    let mut min_origin = samples[0].origin;
    let mut max_origin = samples[0].origin;

    // Samples are sorted by `(series_id, timestamp_ms, origin)`, so each contiguous `series_id`
    // run yields exact `[min_ts, max_ts]` bounds in O(1) without a `BTreeMap`.
    let mut run_start = 0usize;
    while run_start < samples.len() {
        let sid = samples[run_start].series_id;
        let run_min_ts = samples[run_start].timestamp_ms;
        min_origin = min_origin.min(samples[run_start].origin);
        max_origin = max_origin.max(samples[run_start].origin);
        let mut run_end = run_start + 1;
        while run_end < samples.len() && samples[run_end].series_id == sid {
            let origin = samples[run_end].origin;
            min_origin = min_origin.min(origin);
            max_origin = max_origin.max(origin);
            run_end += 1;
        }
        let run_max_ts = samples[run_end - 1].timestamp_ms;
        min_ts = min_ts.min(run_min_ts);
        max_ts = max_ts.max(run_max_ts);
        series_bitmap.insert(sid);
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
    let mut run_ranges = Vec::with_capacity(256);

    let mut page_bytes = Vec::with_capacity(samples.len().saturating_mul(12));
    let mut page_entries = Vec::with_capacity(samples.len().div_ceil(MAX_SAMPLES_PER_PAGE).max(1));
    let mut start = 0usize;
    let mut approx_bytes = 0usize;

    for (idx, s) in samples.iter().enumerate() {
        let sample_est = match &s.value {
            SampleValue::Float(_) => 24,
            SampleValue::Histogram(h) => {
                64 + (h.positive_spans.len() + h.negative_spans.len() + h.bucket_count()) * 8
            }
        };
        if idx > start
            && (idx - start >= MAX_SAMPLES_PER_PAGE
                || approx_bytes + sample_est > TARGET_PAGE_RAW_BYTES)
        {
            let entry = encode_samples_page_with_ctx(
                &samples[start..idx],
                &mut compressor,
                &mut raw_buf,
                &mut comp_buf,
                &mut run_ranges,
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
            &mut raw_buf,
            &mut comp_buf,
            &mut run_ranges,
            &mut page_bytes,
        )?;
        page_entries.push(entry);
    }

    Ok(EncodedSampleSection {
        page_bytes,
        page_entries,
        series_bitmap,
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
        .0
        .serialize_into(&mut raw)
        .map_err(|_| ContractError::CorruptFormat("RoaringTreemap serialize failed"))?;
    put_len_bytes(out, &raw);
    Ok(())
}

/// Deserializes a length-delimited [`SeriesIdBitmap`] and validates every `SeriesId`.
pub fn decode_series_bitmap(r: &mut Reader<'_>) -> Result<SeriesIdBitmap> {
    let raw = r
        .len_bytes()
        .map_err(|_| ContractError::CorruptFormat("truncated SeriesIdBitmap"))?;
    let treemap = RoaringTreemap::deserialize_from(raw)
        .map_err(|_| ContractError::CorruptFormat("corrupt RoaringTreemap"))?;
    for id in treemap.iter() {
        SeriesId::try_from_raw(id)?;
    }
    Ok(SeriesIdBitmap(treemap))
}

/// Compact delta+uvarint encoding of per-series `[min_ts, max_ts]` relative to `base_ts` (Spec §5.4).
pub fn encode_series_time_bounds(
    out: &mut Vec<u8>,
    base_ts: i64,
    bounds: &[SeriesTimeBounds],
) -> Result<()> {
    put_uvarint(out, bounds.len() as u64);
    let mut prev_sid = 0u64;
    for (idx, b) in bounds.iter().enumerate() {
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
    if count > (1 << 22) {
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

/// Compresses a metadata/index block with zstd and wraps it as `raw_len: u32 LE | zstd_bytes | crc32c: u32 LE`.
pub fn compress_framed_block(raw: &[u8], zstd_level: i32) -> Result<Vec<u8>> {
    if raw.len() > MAX_DECOMPRESSED_META_BYTES {
        return Err(ContractError::InvalidArgument(
            "framed block raw_len exceeds limit",
        ));
    }
    let raw_len = u32::try_from(raw.len())
        .map_err(|_| ContractError::InvalidArgument("framed block exceeds u32"))?;
    let compressed = zstd::bulk::compress(raw, normalize_zstd_level(zstd_level))
        .map_err(|_| ContractError::CorruptFormat("zstd block compression failed"))?;
    let mut out = Vec::with_capacity(8 + compressed.len());
    out.extend_from_slice(&raw_len.to_le_bytes());
    out.extend_from_slice(&compressed);
    let crc = crc32c::crc32c(&out);
    out.extend_from_slice(&crc.to_le_bytes());
    Ok(out)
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
        let mut r = Reader::new(&buf);
        let decoded = decode_series_time_bounds(&mut r, i64::MIN).expect("decode");
        assert_eq!(decoded, bounds);
        assert!(r.is_empty());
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

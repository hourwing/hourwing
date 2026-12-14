// SPDX-License-Identifier: Apache-2.0
//! Columnar body of an encoded sample page, stored zstd-compressed inside a CRC32C page frame.
//!
//! A page holds samples sorted by `(series_id, timestamp_ms, origin)`; the samples of one series
//! form a run. Each field goes to its own column so that zstd sees similar bytes together:
//!
//! ```text
//! n_runs: uvarint | flags: u8
//! column lengths, uvarint each: meta, ts, values, seq, [epoch], [ordinal], [start]
//! columns, in the same order
//! ```
//!
//! The body is decoded together with its [`PageIndexEntry`], which supplies the sample count,
//! the first series id and the page epoch `min_origin.epoch`.
//!
//! For each run, `meta` holds `sid_delta: uvarint` (0 for the first run), `count: uvarint`,
//! `ts_mode | value_mode << 3: u8`, `seq | epoch << 2 | ordinal << 4 | start << 6: u8` (the
//! integer modes of the origin and start timestamp columns), and `exponent: varint` for decimal
//! values.
//!
//! - Integer columns use [`ints::encode_run`]: constant, constant delta, delta or delta-of-delta,
//!   whichever is smallest for the run. A run's first value is relative to the previous run's first
//!   value (the first run's to 0 or the page epoch; ordinals always to 0). A run may instead reuse
//!   the previous run's timestamps ([`ints::MODE_SAME_PREV`]).
//! - Float runs store exact decimal mantissas (an integer column plus one exponent) or
//!   byte-aligned XOR, whichever is smaller. A run with a native histogram stores every value with
//!   the bit-exact row codec.
//! - The bracketed columns exist only when the matching page flag is set. Otherwise every sample
//!   has the page epoch, ordinal 0 (the common case, see `SubBatchOrdinals`) and start timestamp
//!   0.

use super::{decode_sample_value, encode_sample_value, PageIndexEntry, MAX_SAMPLES_PER_PAGE};
use hourwing_encoding::varint::{put_uvarint, put_varint, Reader};
use hourwing_encoding::{decimal, ints, xor};
use hourwing_tablet_contract::engine::TimedSample;
use hourwing_tablet_contract::error::{ContractError, Result};
use hourwing_tablet_contract::ids::{OriginSeq, SeriesId};
use hourwing_tablet_contract::SampleValue;

const FLAG_EPOCHS: u8 = 1;
const FLAG_ORDINALS: u8 = 1 << 1;
const FLAG_STARTS: u8 = 1 << 2;
const KNOWN_FLAGS: u8 = FLAG_EPOCHS | FLAG_ORDINALS | FLAG_STARTS;

/// Value modes `0..=ints::MODE_DOD` are decimal mantissas encoded with that integer mode.
const VALUE_XOR: u8 = 4;
const VALUE_ROWS: u8 = 5;
/// Mantissas above this magnitude make the encoder also try XOR and keep the smaller encoding.
const WIDE_MANTISSA: u64 = 1 << 32;

fn corrupt(what: &'static str) -> ContractError {
    ContractError::CorruptFormat(what)
}

fn read_count(r: &mut Reader<'_>, what: &'static str) -> Result<usize> {
    let raw = r.uvarint().map_err(|_| corrupt(what))?;
    usize::try_from(raw).map_err(|_| corrupt(what))
}

/// Index bounds of an encoded page.
pub(super) struct PageBounds {
    pub first_sid: SeriesId,
    pub last_sid: SeriesId,
    pub min_ts: i64,
    pub max_ts: i64,
    pub min_origin: OriginSeq,
    pub max_origin: OriginSeq,
}

/// Page body encoder with reusable column buffers.
#[derive(Default)]
pub(super) struct PageEncoder {
    meta: Vec<u8>,
    ts: Vec<u8>,
    values: Vec<u8>,
    seq: Vec<u8>,
    epoch: Vec<u8>,
    ordinal: Vec<u8>,
    start: Vec<u8>,
    run_ts: Vec<i64>,
    prev_ts: Vec<i64>,
    ints: Vec<i64>,
    floats: Vec<f64>,
    exponents: Vec<i16>,
    xor: Vec<u8>,
}

impl PageEncoder {
    /// Writes the body for `samples`, which must hold `1..=MAX_SAMPLES_PER_PAGE` rows sorted by
    /// `(series_id, timestamp_ms, origin)`, into `raw`.
    pub(super) fn encode(
        &mut self,
        samples: &[TimedSample],
        raw: &mut Vec<u8>,
    ) -> Result<PageBounds> {
        let (Some(first), Some(last)) = (samples.first(), samples.last()) else {
            return Err(ContractError::InvalidArgument(
                "page sample count must be within 1..=MAX_SAMPLES_PER_PAGE",
            ));
        };
        if samples.len() > MAX_SAMPLES_PER_PAGE {
            return Err(ContractError::InvalidArgument(
                "page sample count must be within 1..=MAX_SAMPLES_PER_PAGE",
            ));
        }
        let mut bounds = PageBounds {
            first_sid: first.series_id,
            last_sid: last.series_id,
            min_ts: first.timestamp_ms,
            max_ts: first.timestamp_ms,
            min_origin: first.origin,
            max_origin: first.origin,
        };
        let mut flags = 0u8;
        for (index, s) in samples.iter().enumerate() {
            if index > 0 && sort_key(&samples[index - 1]) > sort_key(s) {
                return Err(ContractError::InvalidArgument(
                    "page samples must be sorted by (series_id, timestamp_ms, origin)",
                ));
            }
            bounds.min_ts = bounds.min_ts.min(s.timestamp_ms);
            bounds.max_ts = bounds.max_ts.max(s.timestamp_ms);
            bounds.min_origin = bounds.min_origin.min(s.origin);
            bounds.max_origin = bounds.max_origin.max(s.origin);
            if s.origin.epoch != first.origin.epoch {
                flags |= FLAG_EPOCHS;
            }
            if s.origin.ordinal != 0 {
                flags |= FLAG_ORDINALS;
            }
            if s.start_timestamp_ms != 0 {
                flags |= FLAG_STARTS;
            }
        }

        for column in [
            &mut self.meta,
            &mut self.ts,
            &mut self.values,
            &mut self.seq,
            &mut self.epoch,
            &mut self.ordinal,
            &mut self.start,
        ] {
            column.clear();
        }
        self.prev_ts.clear();
        let mut n_runs = 0usize;
        let mut prev_sid = first.series_id.0;
        let (mut ts_base, mut seq_base, mut start_base) = (0i64, 0i64, 0i64);
        let mut epoch_base = bounds.min_origin.epoch as i64;
        let mut run_start = 0usize;
        while run_start < samples.len() {
            let sid = samples[run_start].series_id;
            let run_len = samples[run_start..]
                .iter()
                .take_while(|s| s.series_id == sid)
                .count();
            let run = &samples[run_start..run_start + run_len];
            run_start += run_len;
            n_runs += 1;
            put_uvarint(&mut self.meta, sid.0 - prev_sid);
            prev_sid = sid.0;
            put_uvarint(&mut self.meta, run_len as u64);

            self.run_ts.clear();
            self.run_ts.extend(run.iter().map(|s| s.timestamp_ms));
            let ts_mode = if self.run_ts == self.prev_ts {
                ints::MODE_SAME_PREV
            } else {
                ints::encode_run(&self.run_ts, ts_base, &mut self.ts)
            };
            ts_base = self.run_ts[0];
            std::mem::swap(&mut self.run_ts, &mut self.prev_ts);

            let (value_mode, exponent) = self.encode_values(run);

            let seq_mode = encode_ints(
                &mut self.ints,
                run.iter().map(|s| s.origin.tablet_seq as i64),
                seq_base,
                &mut self.seq,
            );
            seq_base = run[0].origin.tablet_seq as i64;
            let mut epoch_mode = 0;
            if flags & FLAG_EPOCHS != 0 {
                epoch_mode = encode_ints(
                    &mut self.ints,
                    run.iter().map(|s| s.origin.epoch as i64),
                    epoch_base,
                    &mut self.epoch,
                );
                epoch_base = run[0].origin.epoch as i64;
            }
            let mut ordinal_mode = 0;
            if flags & FLAG_ORDINALS != 0 {
                ordinal_mode = encode_ints(
                    &mut self.ints,
                    run.iter().map(|s| i64::from(s.origin.ordinal)),
                    0,
                    &mut self.ordinal,
                );
            }
            let mut start_mode = 0;
            if flags & FLAG_STARTS != 0 {
                start_mode = encode_ints(
                    &mut self.ints,
                    run.iter().map(|s| s.start_timestamp_ms),
                    start_base,
                    &mut self.start,
                );
                start_base = run[0].start_timestamp_ms;
            }

            self.meta.push(ts_mode | (value_mode << 3));
            self.meta
                .push(seq_mode | (epoch_mode << 2) | (ordinal_mode << 4) | (start_mode << 6));
            if let Some(exponent) = exponent {
                put_varint(&mut self.meta, i64::from(exponent));
            }
        }

        raw.clear();
        put_uvarint(raw, n_runs as u64);
        raw.push(flags);
        let columns = [
            (&self.meta, true),
            (&self.ts, true),
            (&self.values, true),
            (&self.seq, true),
            (&self.epoch, flags & FLAG_EPOCHS != 0),
            (&self.ordinal, flags & FLAG_ORDINALS != 0),
            (&self.start, flags & FLAG_STARTS != 0),
        ];
        for (column, present) in columns {
            if present {
                put_uvarint(raw, column.len() as u64);
            }
        }
        for (column, present) in columns {
            if present {
                raw.extend_from_slice(column);
            }
        }
        Ok(bounds)
    }

    /// Appends the run's values and returns `(value_mode, decimal exponent)`.
    fn encode_values(&mut self, run: &[TimedSample]) -> (u8, Option<i16>) {
        self.floats.clear();
        for s in run {
            match &s.value {
                SampleValue::Float(v) => self.floats.push(*v),
                SampleValue::Histogram(_) => {
                    for s in run {
                        encode_sample_value(&mut self.values, &s.value);
                    }
                    return (VALUE_ROWS, None);
                }
            }
        }
        let start = self.values.len();
        let Some(exponent) = self.decimal_mantissas() else {
            xor::encode(&self.floats, &mut self.values);
            return (VALUE_XOR, None);
        };
        let mode = ints::encode_run(&self.ints, 0, &mut self.values);
        if self.ints.iter().any(|m| m.unsigned_abs() > WIDE_MANTISSA) {
            // Long mantissas such as 0.3333333333333333 can be larger than XOR.
            self.xor.clear();
            xor::encode(&self.floats, &mut self.xor);
            if self.xor.len() < self.values.len() - start {
                self.values.truncate(start);
                self.values.extend_from_slice(&self.xor);
                return (VALUE_XOR, None);
            }
        }
        (mode, Some(exponent))
    }

    /// Fills `self.ints` with mantissas of `self.floats` at a common exponent, or returns `None`
    /// unless every value round-trips bit for bit.
    fn decimal_mantissas(&mut self) -> Option<i16> {
        self.ints.clear();
        self.exponents.clear();
        let mut min_exponent = i16::MAX;
        for &v in &self.floats {
            let (mantissa, exponent) = decimal::to_decimal(v)?;
            self.ints.push(mantissa);
            self.exponents.push(exponent);
            min_exponent = min_exponent.min(exponent);
        }
        for (mantissa, &exponent) in self.ints.iter_mut().zip(&self.exponents) {
            if exponent != min_exponent {
                *mantissa = decimal::rescale(*mantissa, exponent, min_exponent)?;
            }
        }
        self.ints
            .iter()
            .zip(&self.floats)
            .all(|(&m, &v)| decimal::decode(m, min_exponent).to_bits() == v.to_bits())
            .then_some(min_exponent)
    }
}

fn sort_key(s: &TimedSample) -> (SeriesId, i64, OriginSeq) {
    (s.series_id, s.timestamp_ms, s.origin)
}

fn encode_ints(
    scratch: &mut Vec<i64>,
    values: impl Iterator<Item = i64>,
    base: i64,
    out: &mut Vec<u8>,
) -> u8 {
    scratch.clear();
    scratch.extend(values);
    ints::encode_run(scratch, base, out)
}

fn decode_ints(
    column: &mut Reader<'_>,
    mode: u8,
    count: usize,
    base: i64,
    out: &mut Vec<i64>,
    what: &'static str,
) -> Result<()> {
    out.clear();
    ints::decode_run(column, mode, count, base, out).map_err(|_| corrupt(what))
}

/// Constant and constant-delta columns need only two scalars. Keep the
/// scratch allocation for any later irregular run in the same page.
#[derive(Default)]
struct IntRun {
    linear: Option<(i64, i64)>,
    values: Vec<i64>,
}

impl IntRun {
    #[inline]
    fn at(&self, i: usize) -> i64 {
        match self.linear {
            Some((first, step)) => first.wrapping_add(step.wrapping_mul(i as i64)),
            None => self.values[i],
        }
    }
}

/// Decodes a nonempty run when `keep`, otherwise only consumes it. Returns its first value.
fn decode_or_skip(
    keep: bool,
    column: &mut Reader<'_>,
    mode: u8,
    count: usize,
    base: i64,
    out: &mut IntRun,
    what: &'static str,
) -> Result<i64> {
    if !keep {
        return ints::skip_run(column, mode, count, base).map_err(|_| corrupt(what));
    }
    if count != 0 && matches!(mode, ints::MODE_CONST | ints::MODE_DELTA_CONST) {
        let first = base.wrapping_add(column.varint().map_err(|_| corrupt(what))?);
        // DELTA_CONST carries a step even for a one-sample run.
        let step = if mode == ints::MODE_DELTA_CONST {
            column.varint().map_err(|_| corrupt(what))?
        } else {
            0
        };
        out.linear = Some((first, step));
        return Ok(first);
    }
    decode_ints(column, mode, count, base, &mut out.values, what)?;
    out.linear = None;
    Ok(out.values[0])
}

/// Decodes a page body written by [`PageEncoder::encode`], checks it against `entry`, and appends
/// the samples of the runs whose series `keep` accepts to `out`, in order.
///
/// Rejected runs are consumed without building rows, so every byte of the body is still parsed
/// and the structural checks still apply. Only kept rows are checked against the index bounds.
pub(super) fn decode_body(
    entry: &PageIndexEntry,
    raw: &[u8],
    mut keep: impl FnMut(SeriesId) -> bool,
    out: &mut Vec<TimedSample>,
) -> Result<()> {
    let mut r = Reader::new(raw);
    let n_samples = entry.sample_count as usize;
    if n_samples == 0 || n_samples > MAX_SAMPLES_PER_PAGE {
        return Err(corrupt("page sample_count out of bounds"));
    }
    let n_runs = read_count(&mut r, "page n_runs")?;
    if n_runs == 0 || n_runs > n_samples {
        return Err(corrupt("page n_runs out of bounds"));
    }
    let flags = r.u8().map_err(|_| corrupt("page flags"))?;
    if flags & !KNOWN_FLAGS != 0 {
        return Err(corrupt("unknown page flags"));
    }
    let (has_epochs, has_ordinals, has_starts) = (
        flags & FLAG_EPOCHS != 0,
        flags & FLAG_ORDINALS != 0,
        flags & FLAG_STARTS != 0,
    );
    let page_epoch = entry.min_origin.epoch;

    let present = [true, true, true, true, has_epochs, has_ordinals, has_starts];
    let mut lens = [0usize; 7];
    for (len, present) in lens.iter_mut().zip(present) {
        if present {
            *len = read_count(&mut r, "page column length")?;
        }
    }
    let columns = lens.map(|len| r.bytes(len).map(Reader::new));
    if !r.is_empty() {
        return Err(corrupt("trailing bytes after page columns"));
    }
    let [Ok(mut meta), Ok(mut ts_col), Ok(mut values), Ok(mut seq_col), Ok(mut epoch_col), Ok(mut ordinal_col), Ok(mut start_col)] =
        columns
    else {
        return Err(corrupt("page column lengths exceed body"));
    };

    // Timestamps are decoded even for skipped runs. SAME_PREV can keep
    // reading this buffer until a different run overwrites it.
    let mut ts = Vec::new();
    let mut seqs = IntRun::default();
    let mut epochs = IntRun::default();
    let mut ordinals = IntRun::default();
    let mut starts = IntRun::default();
    let mut mantissas = IntRun::default();
    let mut floats = Vec::new();
    let (mut ts_base, mut seq_base, mut start_base) = (0i64, 0i64, 0i64);
    let mut epoch_base = page_epoch as i64;
    let mut sid = entry.first_sid.0;
    let mut remaining = n_samples;
    for run_index in 0..n_runs {
        let delta = meta.uvarint().map_err(|_| corrupt("page sid delta"))?;
        if (run_index == 0) != (delta == 0) {
            return Err(corrupt("page series ids not strictly increasing"));
        }
        sid = sid
            .checked_add(delta)
            .ok_or(corrupt("page series id overflow"))?;
        let series_id = SeriesId::try_from_raw(sid)?;
        let count = read_count(&mut meta, "page run count")?;
        if count == 0 || count > remaining {
            return Err(corrupt("page run count out of bounds"));
        }
        remaining -= count;
        let kept = keep(series_id);
        let modes = meta.u8().map_err(|_| corrupt("page run modes"))?;
        let (ts_mode, value_mode) = (modes & 7, modes >> 3);
        let int_modes = meta.u8().map_err(|_| corrupt("page run int modes"))?;
        let (seq_mode, epoch_mode, ordinal_mode, start_mode) = (
            int_modes & 3,
            (int_modes >> 2) & 3,
            (int_modes >> 4) & 3,
            int_modes >> 6,
        );
        if (!has_epochs && epoch_mode != 0)
            || (!has_ordinals && ordinal_mode != 0)
            || (!has_starts && start_mode != 0)
        {
            return Err(corrupt("page run mode for absent column"));
        }
        let exponent = match value_mode {
            VALUE_XOR | VALUE_ROWS => 0,
            mode if mode <= ints::MODE_DOD => {
                let e = meta
                    .varint()
                    .map_err(|_| corrupt("page decimal exponent"))?;
                let max = i64::from(decimal::MAX_EXP);
                if !(-max..=max).contains(&e) {
                    return Err(corrupt("page decimal exponent out of range"));
                }
                e as i16
            }
            _ => return Err(corrupt("unknown page value mode")),
        };

        match ts_mode {
            ints::MODE_SAME_PREV => {
                if ts.len() != count {
                    return Err(corrupt("page same-prev timestamps length mismatch"));
                }
            }
            mode if mode <= ints::MODE_DOD => {
                decode_ints(&mut ts_col, mode, count, ts_base, &mut ts, "page ts column")?;
            }
            _ => return Err(corrupt("unknown page ts mode")),
        }
        ts_base = ts[0];
        seq_base = decode_or_skip(
            kept,
            &mut seq_col,
            seq_mode,
            count,
            seq_base,
            &mut seqs,
            "page seq column",
        )?;
        if has_epochs {
            epoch_base = decode_or_skip(
                kept,
                &mut epoch_col,
                epoch_mode,
                count,
                epoch_base,
                &mut epochs,
                "page epoch column",
            )?;
        }
        if has_ordinals {
            decode_or_skip(
                kept,
                &mut ordinal_col,
                ordinal_mode,
                count,
                0,
                &mut ordinals,
                "page ordinal column",
            )?;
        }
        if has_starts {
            start_base = decode_or_skip(
                kept,
                &mut start_col,
                start_mode,
                count,
                start_base,
                &mut starts,
                "page start column",
            )?;
        }
        match value_mode {
            VALUE_XOR if kept => {
                floats.clear();
                xor::decode(&mut values, count, &mut floats)
                    .map_err(|_| corrupt("page xor value column"))?;
            }
            VALUE_XOR => {
                xor::skip(&mut values, count).map_err(|_| corrupt("page xor value column"))?
            }
            VALUE_ROWS if kept => {}
            VALUE_ROWS => {
                for _ in 0..count {
                    decode_sample_value(&mut values)?;
                }
            }
            mode => {
                decode_or_skip(
                    kept,
                    &mut values,
                    mode,
                    count,
                    0,
                    &mut mantissas,
                    "page decimal column",
                )?;
            }
        }
        if !kept {
            continue;
        }

        out.reserve(count);
        let mut prev_key = None;
        for i in 0..count {
            let value = match value_mode {
                VALUE_XOR => SampleValue::Float(floats[i]),
                VALUE_ROWS => decode_sample_value(&mut values)?,
                _ => SampleValue::Float(decimal::decode(mantissas.at(i), exponent)),
            };
            let ordinal = if has_ordinals {
                u32::try_from(ordinals.at(i)).map_err(|_| corrupt("page ordinal overflow"))?
            } else {
                0
            };
            let origin = OriginSeq {
                epoch: if has_epochs {
                    epochs.at(i) as u64
                } else {
                    page_epoch
                },
                tablet_seq: seqs.at(i) as u64,
                ordinal,
            };
            if ts[i] < entry.min_ts
                || ts[i] > entry.max_ts
                || origin < entry.min_origin
                || origin > entry.max_origin
            {
                return Err(corrupt("page sample outside index bounds"));
            }
            let key = (ts[i], origin);
            if prev_key.is_some_and(|prev| prev > key) {
                return Err(corrupt("page samples out of order"));
            }
            prev_key = Some(key);
            out.push(TimedSample {
                series_id,
                timestamp_ms: ts[i],
                start_timestamp_ms: if has_starts { starts.at(i) } else { 0 },
                value,
                origin,
            });
        }
    }

    if remaining != 0 || sid != entry.last_sid.0 {
        return Err(corrupt("page runs mismatch index"));
    }
    if [
        meta,
        ts_col,
        values,
        seq_col,
        epoch_col,
        ordinal_col,
        start_col,
    ]
    .iter()
    .any(|column| !column.is_empty())
    {
        return Err(corrupt("trailing bytes in page column"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::codec::{decode_samples_page, encode_samples_page};
    use hourwing_tablet_contract::ids::{Epoch, SlotId, TabletSeq};
    use hourwing_tablet_contract::{Histogram, HistogramCounts, ResetHint, Span};
    use proptest::prelude::*;
    use std::sync::Arc;

    fn same_bits(left: &[TimedSample], right: &[TimedSample]) -> bool {
        left.len() == right.len()
            && left.iter().zip(right).all(|(a, b)| {
                let values = match (&a.value, &b.value) {
                    (SampleValue::Float(x), SampleValue::Float(y)) => x.to_bits() == y.to_bits(),
                    (x, y) => x == y,
                };
                values
                    && (a.series_id, a.timestamp_ms, a.start_timestamp_ms, a.origin)
                        == (b.series_id, b.timestamp_ms, b.start_timestamp_ms, b.origin)
            })
    }

    fn histogram(count: u64, sum: f64) -> SampleValue {
        SampleValue::Histogram(Arc::new(Histogram {
            schema: 0,
            zero_threshold: 0.0,
            sum,
            reset_hint: ResetHint::Unknown,
            positive_spans: vec![Span {
                offset: 0,
                length: 1,
            }],
            negative_spans: Vec::new(),
            custom_values: Vec::new(),
            counts: HistogramCounts::Integer {
                count,
                zero_count: 0,
                positive_deltas: vec![count as i64],
                negative_deltas: Vec::new(),
            },
        }))
    }

    fn value() -> impl Strategy<Value = SampleValue> {
        prop_oneof![
            6 => (-1_000_000i64..1_000_000, 0i32..4)
                .prop_map(|(m, k)| SampleValue::Float(m as f64 / 10f64.powi(k))),
            3 => any::<u64>().prop_map(|bits| SampleValue::Float(f64::from_bits(bits))),
            1 => (0u64..100, -2.0f64..2.0).prop_map(|(count, sum)| histogram(count, sum)),
        ]
    }

    fn sample() -> impl Strategy<Value = TimedSample> {
        (
            1u64..10,
            prop_oneof![9 => (-40i64..40, -2i64..=2).prop_map(|(step, jitter)| step * 15_000 + jitter), 1 => any::<i64>()],
            prop_oneof![9 => 1u64..3, 1 => any::<u64>()],
            prop_oneof![9 => 1u64..60, 1 => any::<u64>()],
            prop_oneof![8 => Just(0u32), 2 => 0u32..3, 1 => any::<u32>()],
            prop_oneof![8 => Just(0i64), 2 => any::<i64>()],
            value(),
        )
            .prop_map(|(local, timestamp_ms, epoch, seq, ordinal, start, value)| TimedSample {
                series_id: SeriesId::encode(SlotId((local % 3) as u16), local).expect("sid"),
                timestamp_ms,
                start_timestamp_ms: start,
                value,
                origin: OriginSeq::new(Epoch(epoch), TabletSeq(seq), ordinal),
            })
    }

    fn sorted_samples(max: usize) -> impl Strategy<Value = Vec<TimedSample>> {
        proptest::collection::vec(sample(), 1..max).prop_map(|mut samples| {
            samples.sort_unstable_by_key(sort_key);
            samples
        })
    }

    fn entry_for(samples: &[TimedSample], raw: &mut Vec<u8>) -> PageIndexEntry {
        let bounds = PageEncoder::default().encode(samples, raw).expect("encode");
        PageIndexEntry {
            first_sid: bounds.first_sid,
            last_sid: bounds.last_sid,
            min_ts: bounds.min_ts,
            max_ts: bounds.max_ts,
            min_origin: bounds.min_origin,
            max_origin: bounds.max_origin,
            rel_offset: 0,
            byte_len: 0,
            sample_count: samples.len() as u32,
            crc32c: 0,
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(512))]

        #[test]
        fn pages_roundtrip_bit_exact(samples in sorted_samples(400)) {
            let mut sink = Vec::new();
            let entry = encode_samples_page(&samples, 1, &mut sink).expect("encode");
            let decoded = decode_samples_page(&entry, &sink).expect("decode");
            prop_assert!(same_bits(&samples, &decoded));
        }

        #[test]
        fn corrupt_bodies_are_rejected_without_panicking(
            samples in sorted_samples(64),
            flips in proptest::collection::vec((any::<usize>(), 1u8..=255), 1..4),
            cut in proptest::option::of(any::<usize>()),
        ) {
            let mut raw = Vec::new();
            let entry = entry_for(&samples, &mut raw);
            let mut decoded = Vec::new();
            decode_body(&entry, &raw, |_| true, &mut decoded).expect("clean body decodes");
            prop_assert!(same_bits(&samples, &decoded));

            for (index, mask) in flips {
                let index = index % raw.len();
                raw[index] ^= mask;
            }
            if let Some(cut) = cut {
                raw.truncate(cut % (raw.len() + 1));
            }
            let mut out = Vec::new();
            if decode_body(&entry, &raw, |_| true, &mut out).is_ok() {
                prop_assert_eq!(out.len(), samples.len());
            }
            let mut odd = Vec::new();
            let _ = decode_body(&entry, &raw, |sid| sid.local() % 2 == 1, &mut odd);
        }

        /// Skipping runs consumes the same bytes, so the kept rows are exactly the full decode's.
        #[test]
        fn filtered_decode_keeps_exactly_the_selected_series(
            samples in sorted_samples(400),
            mask in any::<u16>(),
        ) {
            let mut raw = Vec::new();
            let entry = entry_for(&samples, &mut raw);
            let wanted = |sid: SeriesId| mask & (1 << (sid.local() % 16)) != 0;
            let mut kept = Vec::new();
            let mut calls = Vec::new();
            decode_body(&entry, &raw, |sid| { calls.push(sid); wanted(sid) }, &mut kept)
                .expect("clean body decodes");
            let expected: Vec<TimedSample> =
                samples.iter().filter(|s| wanted(s.series_id)).cloned().collect();
            prop_assert!(same_bits(&expected, &kept));
            let mut runs: Vec<SeriesId> = samples.iter().map(|s| s.series_id).collect();
            runs.dedup();
            prop_assert_eq!(calls, runs);
        }
    }

    #[test]
    fn compact_runs_match_expanded_integers_at_every_cut() {
        let mut bytes = Vec::new();
        put_varint(&mut bytes, i64::MAX);
        put_varint(&mut bytes, i64::MIN);
        put_varint(&mut bytes, -3);
        let mut run = IntRun::default();
        let base = i64::MAX;
        for (mode, count) in [
            (ints::MODE_CONST, 0),
            (ints::MODE_CONST, 1),
            (ints::MODE_DELTA_CONST, 1),
            (ints::MODE_DELTA_CONST, MAX_SAMPLES_PER_PAGE),
            (ints::MODE_DELTA, 3),
            (ints::MODE_CONST, 48),
            (ints::MODE_DOD, 3),
            (ints::MODE_DELTA_CONST, 48),
        ] {
            let capacity = run.values.capacity();
            for end in 0..=bytes.len() {
                let mut scalar = Reader::new(&bytes[..end]);
                let mut compact = scalar;
                let mut values = Vec::new();
                let expected = decode_ints(&mut scalar, mode, count, base, &mut values, "int")
                    .map(|_| values[0]);
                let actual = decode_or_skip(true, &mut compact, mode, count, base, &mut run, "int");
                assert_eq!(actual, expected);
                assert_eq!(compact.pos(), scalar.pos());
                if expected.is_ok() {
                    assert!(values.iter().enumerate().all(|(i, &v)| run.at(i) == v));
                }
            }
            if matches!(mode, ints::MODE_CONST | ints::MODE_DELTA_CONST) {
                assert_eq!(run.values.capacity(), capacity);
            }
        }
    }

    #[test]
    fn same_prev_survives_skips_and_timestamp_changes() {
        let mut rows = Vec::new();
        for id in 1..=6 {
            let (start, count) = if id <= 3 { (0, 4) } else { (80, 3) };
            for i in 0..count {
                rows.push(TimedSample {
                    series_id: SeriesId(id),
                    timestamp_ms: start + i * 5,
                    start_timestamp_ms: id as i64 - 12,
                    value: match id {
                        2 => histogram(1, i as f64),
                        3 => SampleValue::Float(-0.0),
                        _ => SampleValue::Float((i + 1) as f64),
                    },
                    origin: OriginSeq::new(Epoch(id), TabletSeq(id * 9 + i as u64), i as u32),
                });
            }
        }
        let mut raw = Vec::new();
        let entry = entry_for(&rows, &mut raw);
        let keep = |sid: SeriesId| matches!(sid.0, 2 | 3 | 6);
        let mut decoded = Vec::new();
        decode_body(&entry, &raw, keep, &mut decoded).expect("filtered page");
        let wanted: Vec<_> = rows.into_iter().filter(|s| keep(s.series_id)).collect();
        assert!(same_bits(&wanted, &decoded));

        let mut narrow = entry;
        narrow.max_origin = wanted[0].origin;
        decoded.clear();
        assert_eq!(
            decode_body(&narrow, &raw, keep, &mut decoded),
            Err(corrupt("page sample outside index bounds"))
        );
        assert!(same_bits(&wanted[..1], &decoded));

        // A skipped two-row run cannot reuse a one-row timestamp column.
        let mut bad = vec![2, 0, 10, 1, 2, 2]; // two runs, flags, column lengths
        bad.extend_from_slice(&[0, 1, 0, 0, 0]);
        bad.extend_from_slice(&[1, 2, ints::MODE_SAME_PREV, 0, 0]);
        bad.extend_from_slice(&[0; 5]);
        assert_eq!(
            decode_body(&entry, &bad, |_| false, &mut decoded),
            Err(corrupt("page same-prev timestamps length mismatch"))
        );
    }

    #[test]
    fn optional_columns_are_omitted_when_unused() {
        let sid = SeriesId::encode(SlotId(1), 1).expect("sid");
        let rows = |ordinal: u32, start: i64| -> Vec<TimedSample> {
            (0..100)
                .map(|step| TimedSample {
                    series_id: sid,
                    timestamp_ms: step * 15_000,
                    start_timestamp_ms: start,
                    value: SampleValue::Float(step as f64),
                    origin: OriginSeq::new(Epoch(1), TabletSeq(step as u64 + 1), ordinal),
                })
                .collect()
        };
        let flags = |samples: &[TimedSample]| {
            let mut raw = Vec::new();
            entry_for(samples, &mut raw);
            raw[1]
        };
        assert_eq!(flags(&rows(0, 0)), 0);
        assert_eq!(flags(&rows(1, 0)), FLAG_ORDINALS);
        assert_eq!(flags(&rows(0, -5)), FLAG_STARTS);
        let mut mixed = rows(0, 0);
        mixed[50].origin.epoch = 2;
        assert_eq!(flags(&mixed), FLAG_EPOCHS);
    }

    #[test]
    fn encoder_rejects_unsorted_and_oversized_pages() {
        let sid = SeriesId::encode(SlotId(1), 1).expect("sid");
        let row = |timestamp_ms: i64| TimedSample {
            series_id: sid,
            timestamp_ms,
            start_timestamp_ms: 0,
            value: SampleValue::Float(1.0),
            origin: OriginSeq::new(Epoch(1), TabletSeq(1), 0),
        };
        let mut raw = Vec::new();
        let mut encoder = PageEncoder::default();
        assert!(encoder.encode(&[row(2), row(1)], &mut raw).is_err());
        assert!(encoder.encode(&[], &mut raw).is_err());
        let oversized: Vec<_> = (0..=MAX_SAMPLES_PER_PAGE as i64).map(row).collect();
        assert!(encoder.encode(&oversized, &mut raw).is_err());
    }
}

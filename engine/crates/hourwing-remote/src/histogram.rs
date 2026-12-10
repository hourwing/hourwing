//! Prometheus native histogram values shared by remote write and remote read.

use std::sync::Arc;

use crate::{put_varint, varint_len, Cur, ProtoError};

pub const CUSTOM_BUCKETS_SCHEMA: i32 = -53;
pub const STALE_NAN_BITS: u64 = 0x7ff0_0000_0000_0002;
const TIMESTAMP_FIELD: u64 = 15;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[repr(u8)]
pub enum ResetHint {
    #[default]
    Unknown = 0,
    Yes = 1,
    No = 2,
    Gauge = 3,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Span {
    pub offset: i32,
    pub length: u32,
}

/// Bucket counts in their original numeric representation. Integer deltas run
/// independently on each side and continue across span boundaries.
#[derive(Clone, Debug)]
pub enum HistogramCounts {
    Integer {
        count: u64,
        zero_count: u64,
        positive_deltas: Vec<i64>,
        negative_deltas: Vec<i64>,
    },
    Float {
        count: f64,
        zero_count: f64,
        positive_counts: Vec<f64>,
        negative_counts: Vec<f64>,
    },
}

#[derive(Clone, Debug)]
pub struct Histogram {
    pub schema: i32,
    pub zero_threshold: f64,
    pub sum: f64,
    pub reset_hint: ResetHint,
    pub positive_spans: Vec<Span>,
    pub negative_spans: Vec<Span>,
    pub custom_values: Vec<f64>,
    pub counts: HistogramCounts,
}

#[derive(Clone, Debug, PartialEq)]
pub enum SampleValue {
    Float(f64),
    Histogram(Arc<Histogram>),
}

fn same_float_bits(left: &[f64], right: &[f64]) -> bool {
    left.len() == right.len()
        && left
            .iter()
            .zip(right)
            .all(|(a, b)| a.to_bits() == b.to_bits())
}

impl PartialEq for HistogramCounts {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (
                Self::Integer {
                    count,
                    zero_count,
                    positive_deltas,
                    negative_deltas,
                },
                Self::Integer {
                    count: n,
                    zero_count: z,
                    positive_deltas: p,
                    negative_deltas: neg,
                },
            ) => (count, zero_count, positive_deltas, negative_deltas) == (n, z, p, neg),
            (
                Self::Float {
                    count,
                    zero_count,
                    positive_counts,
                    negative_counts,
                },
                Self::Float {
                    count: n,
                    zero_count: z,
                    positive_counts: p,
                    negative_counts: neg,
                },
            ) => {
                count.to_bits() == n.to_bits()
                    && zero_count.to_bits() == z.to_bits()
                    && same_float_bits(positive_counts, p)
                    && same_float_bits(negative_counts, neg)
            }
            _ => false,
        }
    }
}

// This is equality of the encoded model, including the staleness marker and
// signed zero. PromQL applies its own numeric and distribution equality.
impl PartialEq for Histogram {
    fn eq(&self, other: &Self) -> bool {
        self.schema == other.schema
            && self.zero_threshold.to_bits() == other.zero_threshold.to_bits()
            && self.sum.to_bits() == other.sum.to_bits()
            && self.reset_hint == other.reset_hint
            && self.positive_spans == other.positive_spans
            && self.negative_spans == other.negative_spans
            && same_float_bits(&self.custom_values, &other.custom_values)
            && self.counts == other.counts
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Bucket {
    pub lower: f64,
    pub upper: f64,
    pub count: f64,
    pub lower_inclusive: bool,
    pub upper_inclusive: bool,
}

impl Histogram {
    pub fn count(&self) -> f64 {
        match self.counts {
            HistogramCounts::Integer { count, .. } => count as f64,
            HistogramCounts::Float { count, .. } => count,
        }
    }

    pub fn zero_count(&self) -> f64 {
        match self.counts {
            HistogramCounts::Integer { zero_count, .. } => zero_count as f64,
            HistogramCounts::Float { zero_count, .. } => zero_count,
        }
    }

    pub fn is_stale(&self) -> bool {
        self.sum.to_bits() == STALE_NAN_BITS
    }

    pub fn uses_custom_buckets(&self) -> bool {
        self.schema == CUSTOM_BUCKETS_SCHEMA
    }
    /// Number of explicitly encoded positive and negative buckets. This
    /// includes explicit zero counts and excludes the implicit zero bucket.
    pub fn bucket_count(&self) -> usize {
        self.side(true).1.len() + self.side(false).1.len()
    }

    /// Bucket indexes and their absolute counts in the native order for one
    /// sign. Counts are rounded to f64 only here, never in the stored model.
    pub fn sparse_buckets(&self, positive: bool) -> impl Iterator<Item = (i32, f64)> + '_ {
        let (spans, counts) = self.side(positive);
        let indexes = spans
            .iter()
            .scan(0_i64, |end, span| {
                let start = *end + i64::from(span.offset);
                *end = start + i64::from(span.length);
                Some(start..*end)
            })
            .flatten();
        indexes
            .zip(counts.values())
            .filter_map(|(index, count)| Some((i32::try_from(index).ok()?, count)))
    }

    fn side(&self, positive: bool) -> (&[Span], Counts<'_>) {
        let spans = if positive {
            &self.positive_spans
        } else {
            &self.negative_spans
        };
        let counts = match &self.counts {
            HistogramCounts::Integer {
                positive_deltas,
                negative_deltas,
                ..
            } => Counts::Deltas(if positive {
                positive_deltas
            } else {
                negative_deltas
            }),
            HistogramCounts::Float {
                positive_counts,
                negative_counts,
                ..
            } => Counts::Float(if positive {
                positive_counts
            } else {
                negative_counts
            }),
        };
        (spans, counts)
    }

    /// Validate the native histogram model accepted by the write decoder.
    /// PromQL arithmetic can construct signed float gauges internally, but
    /// negative observation counts are invalid at the Prometheus TSDB boundary.
    pub fn validate(&self) -> Result<(), ProtoError> {
        let custom = self.uses_custom_buckets();
        if custom {
            if self.zero_threshold != 0.0
                || self.zero_count() != 0.0
                || !self.negative_spans.is_empty()
                || self.side(false).1.len() != 0
            {
                return Err(ProtoError(
                    "custom histogram has exponential buckets or a zero bucket",
                ));
            }
            if self
                .custom_values
                .iter()
                .any(|v| v.is_nan() || *v == f64::INFINITY)
                || self.custom_values.windows(2).any(|pair| pair[0] >= pair[1])
            {
                return Err(ProtoError("invalid histogram custom bounds"));
            }
        } else if !(-4..=8).contains(&self.schema) {
            return Err(ProtoError("unsupported histogram schema"));
        } else if !self.custom_values.is_empty()
            || !self.zero_threshold.is_finite()
            || self.zero_threshold < 0.0
        {
            return Err(ProtoError(
                "invalid exponential histogram bounds or zero threshold",
            ));
        }

        for positive in [false, true] {
            let (spans, counts) = self.side(positive);
            validate_spans(
                spans,
                counts.len(),
                custom.then_some(self.custom_values.len()),
            )?;
        }
        match &self.counts {
            HistogramCounts::Integer {
                count,
                zero_count,
                positive_deltas,
                negative_deltas,
            } => {
                let total = integer_total(positive_deltas)?
                    .checked_add(integer_total(negative_deltas)?)
                    .and_then(|n| n.checked_add(*zero_count))
                    .ok_or(ProtoError("histogram observation total overflows u64"))?;
                if total > *count || (!self.sum.is_nan() && total != *count) {
                    return Err(ProtoError("histogram count disagrees with its buckets"));
                }
            }
            HistogramCounts::Float {
                count,
                zero_count,
                positive_counts,
                negative_counts,
            } => {
                if [count, zero_count]
                    .into_iter()
                    .chain(positive_counts)
                    .chain(negative_counts)
                    .any(|v| v.is_nan() || *v < 0.0)
                {
                    return Err(ProtoError("invalid float histogram observation count"));
                }
                // A rounded floating point sum can exceed the recorded count.
            }
        }
        if !custom {
            for positive in [false, true] {
                // A regular bucket may cross the zero threshold. A bucket
                // entirely within it cannot contain any observations.
                if self
                    .sparse_buckets(positive)
                    .take_while(|&(index, _)| {
                        exponential_bound(i64::from(index), self.schema) <= self.zero_threshold
                    })
                    .any(|(_, count)| count != 0.0)
                {
                    return Err(ProtoError(
                        "populated histogram bucket inside zero threshold",
                    ));
                }
            }
        }
        Ok(())
    }
}

#[derive(Clone, Copy)]
enum Counts<'a> {
    Deltas(&'a [i64]),
    Float(&'a [f64]),
}

impl<'a> Counts<'a> {
    fn len(self) -> usize {
        match self {
            Self::Deltas(values) => values.len(),
            Self::Float(values) => values.len(),
        }
    }

    fn values(self) -> impl Iterator<Item = f64> + 'a {
        (0..self.len()).scan(0_i64, move |previous, i| match self {
            Self::Deltas(deltas) => {
                *previous = previous.checked_add(deltas[i])?;
                Some(u64::try_from(*previous).ok()? as f64)
            }
            Self::Float(values) => Some(values[i]),
        })
    }
}

fn integer_total(deltas: &[i64]) -> Result<u64, ProtoError> {
    let mut bucket = 0_i64;
    let mut total = 0_u64;
    for &delta in deltas {
        bucket = bucket
            .checked_add(delta)
            .ok_or(ProtoError("histogram bucket delta overflow"))?;
        let count = u64::try_from(bucket)
            .map_err(|_| ProtoError("negative integer histogram bucket count"))?;
        total = total
            .checked_add(count)
            .ok_or(ProtoError("histogram bucket total overflow"))?;
    }
    Ok(total)
}

fn validate_spans(
    spans: &[Span],
    counts: usize,
    custom_bounds: Option<usize>,
) -> Result<(), ProtoError> {
    let mut end = 0_i64;
    let mut present = 0_u64;
    for (i, span) in spans.iter().enumerate() {
        if span.offset == i32::MIN || (span.offset < 0 && (i != 0 || custom_bounds.is_some())) {
            return Err(ProtoError("invalid histogram span offset"));
        }
        end += i64::from(span.offset) + i64::from(span.length);
        if end - 1 > i64::from(i32::MAX) {
            return Err(ProtoError("histogram span index overflow"));
        }
        present += u64::from(span.length);
    }
    if present != counts as u64 {
        return Err(ProtoError(
            "histogram span lengths disagree with bucket counts",
        ));
    }
    if custom_bounds.is_some_and(|n| end as u64 > n as u64 + 1) {
        return Err(ProtoError("histogram span outside custom bounds"));
    }
    Ok(())
}

#[derive(Clone, Copy)]
enum Count {
    Integer(u64),
    Float(f64),
}

fn zigzag_decode(value: u64) -> i64 {
    (value >> 1) as i64 ^ -((value & 1) as i64)
}

fn zigzag_encode(value: i64) -> u64 {
    ((value as u64) << 1) ^ ((value >> 63) as u64)
}

fn read_double(cur: &mut Cur<'_>) -> Result<f64, ProtoError> {
    Ok(f64::from_le_bytes(cur.bytes(8)?.try_into().unwrap()))
}

fn read_sint32(cur: &mut Cur<'_>) -> Result<i32, ProtoError> {
    i32::try_from(zigzag_decode(cur.varint()?)).map_err(|_| ProtoError("histogram sint32 overflow"))
}

fn decode_span(bytes: &[u8]) -> Result<Span, ProtoError> {
    let mut cur = Cur { b: bytes, p: 0 };
    let mut span = Span::default();
    while !cur.eof() {
        match cur.key()? {
            (1, 0) => span.offset = read_sint32(&mut cur)?,
            (2, 0) => {
                span.length = u32::try_from(cur.varint()?)
                    .map_err(|_| ProtoError("histogram span length overflow"))?;
            }
            (1 | 2, _) => return Err(ProtoError("wrong wire type for BucketSpan field")),
            (_, wire) => cur.skip(wire)?,
        }
    }
    Ok(span)
}

fn packed_deltas(bytes: &[u8], out: &mut Vec<i64>) -> Result<(), ProtoError> {
    let mut cur = Cur { b: bytes, p: 0 };
    while !cur.eof() {
        out.push(zigzag_decode(cur.varint()?));
    }
    Ok(())
}

fn packed_doubles(bytes: &[u8], out: &mut Vec<f64>) -> Result<(), ProtoError> {
    let values = bytes.chunks_exact(8);
    if !values.remainder().is_empty() {
        return Err(ProtoError("misaligned packed histogram doubles"));
    }
    out.extend(values.map(|b| f64::from_le_bytes(b.try_into().unwrap())));
    Ok(())
}

/// Decode one prompb Histogram message body, including its timestamp.
pub fn decode_sample(bytes: &[u8]) -> Result<(i64, Histogram), ProtoError> {
    decode_sample_fields::<false>(bytes).map(|(timestamp, histogram, _)| (timestamp, histogram))
}

/// Read the protobuf timestamp, including its default and last-value semantics.
pub fn decode_sample_timestamp(bytes: &[u8]) -> Result<i64, ProtoError> {
    let mut cur = Cur { b: bytes, p: 0 };
    let mut timestamp = 0;
    while !cur.eof() {
        match cur.key()? {
            (TIMESTAMP_FIELD, 0) => timestamp = cur.varint()? as i64,
            (TIMESTAMP_FIELD, _) => return Err(ProtoError("wrong wire type for Histogram field")),
            (_, wire) => cur.skip(wire)?,
        }
    }
    Ok(timestamp)
}

pub(crate) fn decode_sample_fields<const V2: bool>(
    bytes: &[u8],
) -> Result<(i64, Histogram, i64), ProtoError> {
    let mut cur = Cur { b: bytes, p: 0 };
    let (mut count, mut zero_count) = (None, None);
    let (mut timestamp, mut schema, mut sum, mut zero_threshold) = (0, 0, 0.0, 0.0);
    let (mut positive_spans, mut negative_spans, mut custom_values) =
        (Vec::new(), Vec::new(), Vec::new());
    let (mut positive_deltas, mut negative_deltas) = (Vec::new(), Vec::new());
    let (mut positive_counts, mut negative_counts) = (Vec::new(), Vec::new());
    let mut reset_hint = 0;
    let mut start = 0;
    while !cur.eof() {
        match cur.key()? {
            (1, 0) => count = Some(Count::Integer(cur.varint()?)),
            (2, 1) => count = Some(Count::Float(read_double(&mut cur)?)),
            (3, 1) => sum = read_double(&mut cur)?,
            (4, 0) => schema = read_sint32(&mut cur)?,
            (5, 1) => zero_threshold = read_double(&mut cur)?,
            (6, 0) => zero_count = Some(Count::Integer(cur.varint()?)),
            (7, 1) => zero_count = Some(Count::Float(read_double(&mut cur)?)),
            (8, 2) => negative_spans.push(decode_span(cur.len_delim()?)?),
            (9, 0) => negative_deltas.push(zigzag_decode(cur.varint()?)),
            (9, 2) => packed_deltas(cur.len_delim()?, &mut negative_deltas)?,
            (10, 1) => negative_counts.push(read_double(&mut cur)?),
            (10, 2) => packed_doubles(cur.len_delim()?, &mut negative_counts)?,
            (11, 2) => positive_spans.push(decode_span(cur.len_delim()?)?),
            (12, 0) => positive_deltas.push(zigzag_decode(cur.varint()?)),
            (12, 2) => packed_deltas(cur.len_delim()?, &mut positive_deltas)?,
            (13, 1) => positive_counts.push(read_double(&mut cur)?),
            (13, 2) => packed_doubles(cur.len_delim()?, &mut positive_counts)?,
            (14, 0) => reset_hint = cur.varint()?,
            (TIMESTAMP_FIELD, 0) => timestamp = cur.varint()? as i64,
            (16, 1) => custom_values.push(read_double(&mut cur)?),
            (16, 2) => packed_doubles(cur.len_delim()?, &mut custom_values)?,
            (17, 0) if V2 => start = cur.varint()? as i64,
            (17, _) if V2 => {
                return Err(ProtoError("wrong wire type for Histogram start_timestamp"))
            }
            (1..=16, _) => return Err(ProtoError("wrong wire type for Histogram field")),
            (_, wire) => cur.skip(wire)?,
        }
    }
    // Protobuf singular fields (including the count oneof) use the last value.
    // As in prompb, an omitted count discriminates as integer.
    let counts = match (count.unwrap_or(Count::Integer(0)), zero_count) {
        (Count::Integer(count), None | Some(Count::Integer(_)))
            if positive_counts.is_empty() && negative_counts.is_empty() =>
        {
            let zero_count = match zero_count {
                Some(Count::Integer(n)) => n,
                _ => 0,
            };
            HistogramCounts::Integer {
                count,
                zero_count,
                positive_deltas,
                negative_deltas,
            }
        }
        (Count::Float(count), None | Some(Count::Float(_)))
            if positive_deltas.is_empty() && negative_deltas.is_empty() =>
        {
            let zero_count = match zero_count {
                Some(Count::Float(n)) => n,
                _ => 0.0,
            };
            HistogramCounts::Float {
                count,
                zero_count,
                positive_counts,
                negative_counts,
            }
        }
        _ => return Err(ProtoError("mixed integer and float histogram fields")),
    };
    let reset_hint = match reset_hint {
        0 => ResetHint::Unknown,
        1 => ResetHint::Yes,
        2 => ResetHint::No,
        3 => ResetHint::Gauge,
        _ => return Err(ProtoError("unknown histogram reset hint")),
    };
    let histogram = Histogram {
        schema,
        zero_threshold,
        sum,
        reset_hint,
        positive_spans,
        negative_spans,
        custom_values,
        counts,
    };
    histogram.validate()?;
    Ok((timestamp, histogram, start))
}

struct Wire<'a> {
    out: Option<&'a mut Vec<u8>>,
    len: usize,
}

impl Wire<'_> {
    fn varint(&mut self, value: u64) {
        self.len = self.len.saturating_add(varint_len(value));
        if let Some(out) = &mut self.out {
            put_varint(out, value);
        }
    }

    fn key(&mut self, field: u64, wire: u64) {
        self.varint(field << 3 | wire);
    }

    fn integer(&mut self, field: u64, value: u64) {
        self.key(field, 0);
        self.varint(value);
    }

    fn raw_double(&mut self, value: f64) {
        self.len = self.len.saturating_add(8);
        if let Some(out) = &mut self.out {
            out.extend_from_slice(&value.to_le_bytes());
        }
    }

    fn double(&mut self, field: u64, value: f64) {
        self.key(field, 1);
        self.raw_double(value);
    }

    fn message(&mut self, field: u64, len: usize) {
        self.key(field, 2);
        self.varint(len as u64);
    }

    fn spans(&mut self, field: u64, spans: &[Span]) {
        for span in spans {
            let offset = zigzag_encode(i64::from(span.offset));
            self.message(
                field,
                2 + varint_len(offset) + varint_len(u64::from(span.length)),
            );
            self.integer(1, offset);
            self.integer(2, u64::from(span.length));
        }
    }

    fn deltas(&mut self, field: u64, deltas: &[i64]) {
        if !deltas.is_empty() {
            let len = deltas
                .iter()
                .map(|&v| varint_len(zigzag_encode(v)))
                .sum::<usize>();
            self.message(field, len);
            self.len = self.len.saturating_add(len);
            if let Some(out) = &mut self.out {
                for &delta in deltas {
                    put_varint(out, zigzag_encode(delta));
                }
            }
        }
    }

    fn doubles(&mut self, field: u64, values: &[f64]) {
        if !values.is_empty() {
            let len = values.len() * 8;
            self.message(field, len);
            self.len = self.len.saturating_add(len);
            if let Some(out) = &mut self.out {
                for value in values {
                    out.extend_from_slice(&value.to_le_bytes());
                }
            }
        }
    }

    fn sample(&mut self, timestamp: i64, h: &Histogram) {
        match h.counts {
            HistogramCounts::Integer { count, .. } => self.integer(1, count),
            HistogramCounts::Float { count, .. } => self.double(2, count),
        }
        self.double(3, h.sum);
        self.integer(4, zigzag_encode(i64::from(h.schema)));
        self.double(5, h.zero_threshold);
        match &h.counts {
            HistogramCounts::Integer {
                zero_count,
                positive_deltas,
                negative_deltas,
                ..
            } => {
                self.integer(6, *zero_count);
                self.spans(8, &h.negative_spans);
                self.deltas(9, negative_deltas);
                self.spans(11, &h.positive_spans);
                self.deltas(12, positive_deltas);
            }
            HistogramCounts::Float {
                zero_count,
                positive_counts,
                negative_counts,
                ..
            } => {
                self.double(7, *zero_count);
                self.spans(8, &h.negative_spans);
                self.doubles(10, negative_counts);
                self.spans(11, &h.positive_spans);
                self.doubles(13, positive_counts);
            }
        }
        self.integer(14, h.reset_hint as u64);
        self.integer(TIMESTAMP_FIELD, timestamp as u64);
        self.doubles(16, &h.custom_values);
    }
}

pub fn sample_len(timestamp: i64, histogram: &Histogram) -> usize {
    let mut wire = Wire { out: None, len: 0 };
    wire.sample(timestamp, histogram);
    wire.len
}

/// Append one prompb Histogram message body (no TimeSeries tag or length).
/// For a manually constructed value, call `Histogram::validate` when it must be
/// suitable for ingestion. Encoding preserves the original count kind and bits.
pub fn encode_sample(timestamp: i64, histogram: &Histogram, out: &mut Vec<u8>) {
    Wire {
        out: Some(out),
        len: 0,
    }
    .sample(timestamp, histogram);
}

#[path = "histogram_bounds.rs"]
mod bounds;

fn normal_pow2(exponent: i64) -> f64 {
    f64::from_bits(((exponent + 1023) as u64) << 52)
}

fn scale_fraction(fraction: f64, exponent: i64) -> f64 {
    match exponent {
        ..=-1075 => 0.0,
        -1074..=-1023 => (fraction * normal_pow2(exponent + 1022)) * f64::MIN_POSITIVE,
        -1022..=1023 => fraction * normal_pow2(exponent),
        1024 => (fraction * normal_pow2(1023)) * 2.0,
        _ => f64::INFINITY,
    }
}

fn exponential_bound(index: i64, schema: i32) -> f64 {
    if schema < 0 {
        let exponent = index << -schema;
        if exponent == 1024 {
            f64::MAX
        } else {
            scale_fraction(0.5, exponent + 1)
        }
    } else {
        let steps = 1_i64 << schema;
        let fraction = (index & (steps - 1)) as usize;
        let exponent = (index >> schema) + 1;
        if fraction == 0 && exponent == 1025 {
            f64::MAX
        } else {
            scale_fraction(
                bounds::EXPONENTIAL_BOUNDS[schema as usize][fraction],
                exponent,
            )
        }
    }
}

impl Histogram {
    /// Nonzero buckets in ascending value order, including the zero bucket
    /// when it has observations. Custom bounds have an implicit final +Inf.
    pub fn buckets(&self) -> Vec<Bucket> {
        let mut buckets = Vec::new();
        if self.uses_custom_buckets() {
            let bound = |index: i32| {
                if index < 0 {
                    f64::NEG_INFINITY
                } else {
                    self.custom_values
                        .get(index as usize)
                        .copied()
                        .unwrap_or(f64::INFINITY)
                }
            };
            buckets.extend(
                self.sparse_buckets(true)
                    .filter(|&(_, count)| count != 0.0)
                    .map(|(index, count)| Bucket {
                        lower: bound(index.saturating_sub(1)),
                        upper: bound(index),
                        count,
                        lower_inclusive: index == 0,
                        upper_inclusive: true,
                    }),
            );
        } else if (-4..=8).contains(&self.schema) {
            for (index, count) in self
                .sparse_buckets(false)
                .filter(|&(_, count)| count != 0.0)
            {
                let index = i64::from(index);
                let lower = -exponential_bound(index, self.schema);
                let mut upper = -exponential_bound(index - 1, self.schema);
                if upper < 0.0 && upper > -self.zero_threshold {
                    upper = -self.zero_threshold;
                }
                buckets.push(Bucket {
                    lower,
                    upper,
                    count,
                    lower_inclusive: lower < 0.0,
                    upper_inclusive: false,
                });
            }
            buckets.reverse();
            let zero = self.zero_count();
            if zero != 0.0 {
                buckets.push(Bucket {
                    lower: -self.zero_threshold,
                    upper: self.zero_threshold,
                    count: zero,
                    lower_inclusive: true,
                    upper_inclusive: true,
                });
            }
            for (index, count) in self.sparse_buckets(true).filter(|&(_, count)| count != 0.0) {
                let index = i64::from(index);
                let mut lower = exponential_bound(index - 1, self.schema);
                if lower > 0.0 && lower < self.zero_threshold {
                    lower = self.zero_threshold;
                }
                let upper = exponential_bound(index, self.schema);
                buckets.push(Bucket {
                    lower,
                    upper,
                    count,
                    lower_inclusive: false,
                    upper_inclusive: upper > 0.0,
                });
            }
        }
        buckets
    }

    /// Native histogram quantile using Prometheus 3.16 bucket interpolation.
    pub fn quantile(&self, q: f64) -> f64 {
        if q < 0.0 {
            return f64::NEG_INFINITY;
        }
        if q > 1.0 {
            return f64::INFINITY;
        }
        let total = self.count();
        if q.is_nan() || total <= 0.0 || total.is_nan() || self.is_stale() {
            return f64::NAN;
        }
        let buckets = self.buckets();
        if buckets.is_empty() {
            return f64::NAN;
        }
        let forward = self.sum.is_nan() || q < 0.5;
        let rank = if forward { q } else { 1.0 - q } * total;
        let mut count = 0.0;
        let mut bucket = buckets[0];
        for i in 0..buckets.len() {
            bucket = buckets[if forward { i } else { buckets.len() - 1 - i }];
            count += bucket.count;
            if count >= rank {
                break;
            }
        }
        if self.uses_custom_buckets() {
            if bucket.lower == f64::NEG_INFINITY {
                if bucket.upper <= 0.0 {
                    return bucket.upper;
                }
                bucket.lower = 0.0;
            } else if bucket.upper == f64::INFINITY {
                return bucket.lower;
            }
        } else if bucket.lower < 0.0 && bucket.upper > 0.0 {
            if self.side(false).1.len() == 0 && self.side(true).1.len() != 0 {
                bucket.lower = 0.0;
            } else if self.side(true).1.len() == 0 && self.side(false).1.len() != 0 {
                bucket.upper = 0.0;
            }
        }
        count = count.min(total);
        if count < rank {
            return if self.sum.is_nan() {
                f64::NAN
            } else {
                bucket.upper
            };
        }
        let within = if forward {
            rank - (count - bucket.count)
        } else {
            count - rank
        };
        let fraction = within / bucket.count;
        if self.uses_custom_buckets() || (bucket.lower <= 0.0 && bucket.upper >= 0.0) {
            return bucket.lower + (bucket.upper - bucket.lower) * fraction;
        }
        let lower = bucket.lower.abs().log2();
        let upper = bucket.upper.abs().log2();
        if bucket.lower > 0.0 {
            (lower + (upper - lower) * fraction).exp2()
        } else {
            -(upper + (lower - upper) * (1.0 - fraction)).exp2()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn projected_histogram_timestamp_matches_full_decoder() {
        assert_eq!(decode_sample_timestamp(&[]), Ok(0));
        assert_eq!(decode_sample(&[]).unwrap().0, 0);

        let mut body = Vec::new();
        encode_sample(-123, &int_hist(1, 1), &mut body);
        assert_eq!(decode_sample_timestamp(&body), Ok(-123));
        put_varint(&mut body, TIMESTAMP_FIELD << 3);
        put_varint(&mut body, 0);
        assert_eq!(
            decode_sample_timestamp(&body),
            Ok(decode_sample(&body).unwrap().0)
        );
        assert_eq!(decode_sample_timestamp(&body), Ok(0));
    }

    fn int_hist(count: u64, zero_count: u64) -> Histogram {
        Histogram {
            schema: 0,
            zero_threshold: 0.0,
            sum: 0.0,
            reset_hint: ResetHint::Unknown,
            positive_spans: vec![],
            negative_spans: vec![],
            custom_values: vec![],
            counts: HistogramCounts::Integer {
                count,
                zero_count,
                positive_deltas: vec![],
                negative_deltas: vec![],
            },
        }
    }

    fn round_trip(timestamp: i64, histogram: &Histogram) {
        let mut encoded = vec![0x42];
        encode_sample(timestamp, histogram, &mut encoded);
        assert_eq!(encoded[0], 0x42);
        assert_eq!(sample_len(timestamp, histogram), encoded.len() - 1);
        assert_eq!(
            decode_sample(&encoded[1..]),
            Ok((timestamp, histogram.clone()))
        );
    }

    #[test]
    fn prompb_integer_reordered_fields_and_mixed_packing() {
        // count before and after the buckets, signs encoded as protobuf zigzag,
        // and the two fields of the span in reverse order.
        let raw = [
            0x08, 99, 0x60, 6, 0x5a, 4, 0x10, 2, 0x08, 1, 0x62, 1, 3, 0x78, 0xff, 0xff, 0xff, 0xff,
            0xff, 0xff, 0xff, 0xff, 0xff, 1, 0x20, 1, 0x08, 4, 0x70, 2, 0x98, 1, 7,
        ];
        let (timestamp, h) = decode_sample(&raw).unwrap();
        assert_eq!(timestamp, -1);
        assert_eq!(h.schema, -1);
        assert_eq!(h.reset_hint, ResetHint::No);
        assert_eq!(h.bucket_count(), 2);
        assert_eq!(
            h.positive_spans,
            [Span {
                offset: -1,
                length: 2
            }]
        );
        assert_eq!(
            h.counts,
            HistogramCounts::Integer {
                count: 4,
                zero_count: 0,
                positive_deltas: vec![3, -2],
                negative_deltas: vec![],
            }
        );
        assert_eq!(
            h.sparse_buckets(true).collect::<Vec<_>>(),
            [(-1, 3.0), (0, 1.0)]
        );
        round_trip(timestamp, &h);
    }

    #[test]
    fn prompb_custom_float_gauge_preserves_bits_and_signed_observations() {
        // The float count wins the count oneof. Tag 16 uses a two-byte key.
        // One custom bound is unpacked and one packed, as are the counts.
        let mut raw = vec![0x08, 7, 0x20, 105, 0x81, 0x01];
        raw.extend_from_slice(&(-2.0_f64).to_le_bytes());
        raw.extend_from_slice(&[0x82, 0x01, 8]);
        raw.extend_from_slice(&2.0_f64.to_le_bytes());
        raw.push(0x11);
        raw.extend_from_slice(&3.5_f64.to_le_bytes());
        raw.push(0x19);
        raw.extend_from_slice(&(-4.25_f64).to_le_bytes());
        raw.extend_from_slice(&[0x5a, 2, 0x10, 3, 0x69]);
        raw.extend_from_slice(&2.5_f64.to_le_bytes());
        raw.extend_from_slice(&[0x6a, 16]);
        raw.extend_from_slice(&(-0.0_f64).to_le_bytes());
        raw.extend_from_slice(&1.0_f64.to_le_bytes());
        raw.extend_from_slice(&[0x70, 3, 0x78, 99]);
        let (timestamp, h) = decode_sample(&raw).unwrap();
        assert_eq!(timestamp, 99);
        assert!(h.uses_custom_buckets());
        assert_eq!(h.custom_values, [-2.0, 2.0]);
        assert_eq!(h.reset_hint, ResetHint::Gauge);
        assert_eq!(h.sum, -4.25);
        assert_eq!(h.count(), 3.5);
        assert_eq!(h.bucket_count(), 3);
        assert_eq!(
            h.counts,
            HistogramCounts::Float {
                count: 3.5,
                zero_count: 0.0,
                positive_counts: vec![2.5, -0.0, 1.0],
                negative_counts: vec![],
            }
        );
        assert_eq!(
            h.buckets(),
            [
                Bucket {
                    lower: f64::NEG_INFINITY,
                    upper: -2.0,
                    count: 2.5,
                    lower_inclusive: true,
                    upper_inclusive: true,
                },
                Bucket {
                    lower: 2.0,
                    upper: f64::INFINITY,
                    count: 1.0,
                    lower_inclusive: false,
                    upper_inclusive: true,
                },
            ]
        );
        assert_eq!(h.quantile(0.5), -2.0);
        assert_eq!(h.quantile(0.9), 2.0);
        round_trip(timestamp, &h);
    }

    #[test]
    fn stale_sum_and_full_unsigned_counts_survive_encoding() {
        let mut raw = vec![0x19];
        raw.extend_from_slice(&STALE_NAN_BITS.to_le_bytes());
        let (timestamp, marker) = decode_sample(&raw).unwrap();
        assert!(marker.is_stale());
        assert!(marker.quantile(0.5).is_nan());
        round_trip(timestamp, &marker);
        let mut ordinary_nan = marker.clone();
        ordinary_nan.sum = f64::from_bits(0x7ff8_0000_0000_00ef);
        assert!(!ordinary_nan.is_stale());
        assert_ne!(ordinary_nan, marker);
        round_trip(i64::MAX, &ordinary_nan);

        let mut h = int_hist(u64::MAX, u64::MAX);
        h.zero_threshold = -0.0;
        h.sum = -0.0;
        round_trip(i64::MIN, &h);
        assert_eq!(h.zero_count(), u64::MAX as f64);
        assert_eq!(h.bucket_count(), 0);

        // Preserve a delta beyond the exact f64 range as well as the tiny
        // absolute count left after subtracting a nearly equal large delta.
        let big = (1_i64 << 53) + 3;
        h.positive_spans = vec![
            Span {
                offset: -89,
                length: 1,
            },
            Span {
                offset: 1 << 30,
                length: 1,
            },
        ];
        h.counts = HistogramCounts::Integer {
            count: big as u64 + 1,
            zero_count: 0,
            positive_deltas: vec![big, 1 - big],
            negative_deltas: vec![],
        };
        round_trip(0, &h);
        assert_eq!(h.sparse_buckets(true).last(), Some(((1 << 30) - 88, 1.0)));
    }

    #[test]
    fn malformed_wire_and_inconsistent_models_are_rejected() {
        for raw in [
            &[0x00][..],                                    // invalid tag
            &[0x10, 0x01],                                  // count_float with varint wire type
            &[0x1a, 0],                                     // sum with length-delimited wire type
            &[0x6a, 1, 0],                                  // misaligned packed doubles
            &[0x62, 1, 0x80],                               // truncated packed zigzag varint
            &[0x5a, 2, 0x0a, 0],                            // span offset with wrong wire type
            &[0x5a, 6, 0x10, 0x80, 0x80, 0x80, 0x80, 0x10], // length exceeds uint32
            &[0x20, 0x80, 0x80, 0x80, 0x80, 0x10],          // schema exceeds sint32
            &[0x70, 4],                                     // unknown reset hint
            &[0x08, 1],                                     // sum of buckets disagrees with count
            &[0x5a, 2, 0x10, 1, 0x60, 1],                   // negative absolute count
            &[0x08, 0, 0x39, 0, 0, 0, 0, 0, 0, 0, 0],       // mixed count kinds
        ] {
            assert!(decode_sample(raw).is_err(), "accepted {raw:02x?}");
        }
        let mut h = int_hist(0, 0);
        for invalid in [
            Span {
                offset: i32::MIN,
                length: 0,
            },
            Span {
                offset: i32::MAX,
                length: u32::MAX,
            },
        ] {
            h.positive_spans = vec![invalid];
            assert!(h.validate().is_err());
        }
        h.positive_spans = vec![Span {
            offset: -1,
            length: 0,
        }];
        h.validate().unwrap();
        h.positive_spans.push(Span {
            offset: -1,
            length: 0,
        });
        assert!(h.validate().is_err());

        h.positive_spans = vec![Span {
            offset: 0,
            length: 2,
        }];
        h.counts = HistogramCounts::Integer {
            count: u64::MAX,
            zero_count: 0,
            positive_deltas: vec![i64::MAX, 1],
            negative_deltas: vec![],
        };
        assert_eq!(
            h.validate(),
            Err(ProtoError("histogram bucket delta overflow"))
        );

        h.positive_spans = vec![Span {
            offset: 0,
            length: 1,
        }];
        h.counts = HistogramCounts::Float {
            count: 0.25,
            zero_count: 0.0,
            positive_counts: vec![0.5],
            negative_counts: vec![],
        };
        h.reset_hint = ResetHint::Gauge;
        // A float histogram has no exact-count-vs-bucket-total check.
        round_trip(0, &h);
        if let HistogramCounts::Float {
            positive_counts, ..
        } = &mut h.counts
        {
            positive_counts[0] = -0.5;
        }
        assert_eq!(
            h.validate(),
            Err(ProtoError("invalid float histogram observation count"))
        );
    }

    #[test]
    fn custom_bound_order_and_span_range_are_checked() {
        let mut h = int_hist(0, 0);
        h.schema = CUSTOM_BUCKETS_SCHEMA;
        for bounds in [
            vec![1.0, 0.0],
            vec![-0.0, 0.0],
            vec![f64::NAN],
            vec![f64::INFINITY],
        ] {
            h.custom_values = bounds;
            assert_eq!(
                h.validate(),
                Err(ProtoError("invalid histogram custom bounds"))
            );
        }
        h.custom_values = vec![f64::NEG_INFINITY, 0.0];
        round_trip(0, &h);
        h.positive_spans = vec![Span {
            offset: 4,
            length: 0,
        }];
        assert_eq!(
            h.validate(),
            Err(ProtoError("histogram span outside custom bounds"))
        );
        h.positive_spans.clear();
        h.negative_spans = vec![Span::default()];
        assert!(h.validate().is_err());
        h.negative_spans.clear();
        h.schema = 0;
        assert!(h.validate().is_err());
        h.custom_values.clear();
        h.schema = -5;
        assert!(h.validate().is_err());
    }

    #[test]
    fn zero_threshold_allows_partial_overlap_and_empty_sparse_buckets() {
        let mut h = int_hist(2, 0);
        h.zero_threshold = 1.5;
        h.positive_spans = vec![Span {
            offset: 0,
            length: 2,
        }];
        h.negative_spans = h.positive_spans.clone();
        h.counts = HistogramCounts::Integer {
            count: 2,
            zero_count: 0,
            positive_deltas: vec![0, 1],
            negative_deltas: vec![0, 1],
        };
        round_trip(0, &h);
        let buckets = h.buckets();
        assert_eq!((buckets[0].lower, buckets[0].upper), (-2.0, -1.5));
        assert_eq!((buckets[1].lower, buckets[1].upper), (1.5, 2.0));

        h.zero_threshold = 2.0;
        let mut wire = Vec::new();
        encode_sample(0, &h, &mut wire);
        assert_eq!(
            decode_sample(&wire),
            Err(ProtoError(
                "populated histogram bucket inside zero threshold"
            )),
        );
    }

    #[test]
    fn exponential_buckets_and_quantiles_follow_prometheus_order() {
        let mut h = int_hist(10, 4);
        h.zero_threshold = 0.75;
        h.positive_spans = vec![Span {
            offset: 0,
            length: 2,
        }];
        h.negative_spans = vec![Span {
            offset: 1,
            length: 1,
        }];
        h.counts = HistogramCounts::Integer {
            count: 10,
            zero_count: 4,
            positive_deltas: vec![2, 0],
            negative_deltas: vec![2],
        };
        let b = h.buckets();
        assert_eq!(
            b.iter()
                .map(|x| (x.lower, x.upper, x.count))
                .collect::<Vec<_>>(),
            [
                (-2.0, -1.0, 2.0),
                (-0.75, 0.75, 4.0),
                (0.75, 1.0, 2.0),
                (1.0, 2.0, 2.0)
            ]
        );
        assert_eq!(
            b.iter()
                .map(|x| (x.lower_inclusive, x.upper_inclusive))
                .collect::<Vec<_>>(),
            [(true, false), (true, true), (false, true), (false, true)]
        );
        assert!((h.quantile(0.1) + 2.0_f64.sqrt()).abs() < 1e-15);
        assert!((h.quantile(0.9) - 2.0_f64.sqrt()).abs() < 1e-15);
        assert_eq!(h.quantile(0.4), 0.0);
        assert_eq!(h.quantile(0.0), -2.0);
        assert_eq!(h.quantile(1.0), 2.0);
        assert_eq!(h.quantile(-0.1), f64::NEG_INFINITY);
        assert_eq!(h.quantile(1.1), f64::INFINITY);
        assert!(h.quantile(f64::NAN).is_nan());

        h.negative_spans.clear();
        h.counts = HistogramCounts::Integer {
            count: 16,
            zero_count: 4,
            positive_deltas: vec![2, 0],
            negative_deltas: vec![],
        };
        h.sum = f64::NAN;
        h.validate().unwrap();
        assert_eq!(h.quantile(0.125), 0.375); // One-sided zero bucket [0, .75].
        assert!(h.quantile(0.9).is_nan()); // NaN observations have no bucket.
        assert!(int_hist(0, 0).quantile(0.5).is_nan());

        for schema in -4..=8 {
            let max_index = if schema < 0 {
                1024 >> -schema
            } else {
                1024 << schema
            };
            assert_eq!(exponential_bound(max_index, schema), f64::MAX);
            assert_eq!(exponential_bound(max_index + 1, schema), f64::INFINITY);
        }
        assert_eq!(exponential_bound(-1075, 0), 0.0);
        assert_eq!(exponential_bound(-1074, 0).to_bits(), 1);
        assert_eq!(exponential_bound(-1073, 0).to_bits(), 2);
        // The pinned Prometheus table is one ULP below the rounded sqrt(2).
        assert_eq!(
            exponential_bound(1, 1).to_bits(),
            std::f64::consts::SQRT_2.to_bits() - 1
        );
    }
}

//! Prometheus remote write 1.0 and 2.0, sampled remote read and OTLP metrics without code
//! generation.
//!
//! ```text
//! WriteRequest { repeated TimeSeries timeseries = 1; repeated MetricMetadata metadata = 3; }
//! TimeSeries   { repeated Label labels = 1; repeated Sample samples = 2;
//!                repeated Exemplar exemplars = 3; repeated Histogram histograms = 4; }
//! Label        { string name = 1; string value = 2; }
//! Sample       { double value = 1; int64 timestamp = 2; }
//! Exemplar     { repeated Label labels = 1; double value = 2; int64 timestamp = 3; }
//! ```
//! Decoding is zero-copy: labels are slices of the input buffer. Unknown fields are skipped.

use std::fmt;

pub mod histogram;
mod metadata;
pub mod otlp;
pub mod read;
pub mod v2;

pub use histogram::{Histogram, SampleValue};
pub use metadata::MetricMetadata;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProtoError(pub &'static str);

impl fmt::Display for ProtoError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "remote write decode error: {}", self.0)
    }
}

impl std::error::Error for ProtoError {}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Sample {
    pub value: f64,
    pub timestamp: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Label<'a> {
    pub name: &'a [u8],
    pub value: &'a [u8],
}

/// One exemplar of a series. Its labels are `SeriesBuf::exemplar_labels[labels]`.
#[derive(Clone, Debug, PartialEq)]
pub struct Exemplar {
    pub labels: std::ops::Range<usize>,
    pub value: f64,
    pub timestamp: i64,
}

/// Reusable buffers for one series while decoding.
#[derive(Default)]
pub struct SeriesBuf<'a> {
    pub labels: Vec<Label<'a>>,
    pub samples: Vec<Sample>,
    pub histograms: Vec<(i64, Histogram)>,
    /// Remote Write 2.0 only. Entries align with samples or histograms, with
    /// zero denoting an unset start timestamp. Empty for Remote Write 1.0.
    pub start_timestamps: Vec<i64>,
    /// Exemplars in the order received.
    pub exemplars: Vec<Exemplar>,
    /// The labels of all exemplars, in the order received.
    pub exemplar_labels: Vec<Label<'a>>,
}

impl<'a> SeriesBuf<'a> {
    fn clear(&mut self) {
        self.labels.clear();
        self.samples.clear();
        self.histograms.clear();
        self.start_timestamps.clear();
        self.exemplars.clear();
        self.exemplar_labels.clear();
    }

    /// The labels of one of this series' exemplars.
    pub fn labels_of(&self, exemplar: &Exemplar) -> &[Label<'a>] {
        &self.exemplar_labels[exemplar.labels.clone()]
    }
}

/// The ordinary visitors keep Vec's growth policy. Budgeted visitors own fresh
/// scratch and charge its high-water capacities once, across all series.
#[derive(Default)]
struct ExemplarBudget<'b> {
    reserve: Option<&'b mut dyn FnMut(usize) -> bool>,
    limited: usize,
}

impl<'b> ExemplarBudget<'b> {
    fn new(reserve: &'b mut dyn FnMut(usize) -> bool) -> Self {
        Self {
            reserve: Some(reserve),
            limited: 0,
        }
    }

    fn push<T>(&mut self, items: &mut Vec<T>, item: T) -> bool {
        if let Some(reserve) = &mut self.reserve {
            if items.len() == items.capacity() {
                // After a refusal reuse existing slots but don't retry an atomic
                // reservation for every subsequent label in a large request.
                let extra = items.len().max(1);
                if self.limited != 0 || !reserve(extra * std::mem::size_of::<T>()) {
                    return false;
                }
                items.reserve_exact(extra);
            }
        }
        items.push(item);
        true
    }

    // Count wire labels independently of retained labels. Once one is missing
    // the rest of this exemplar needs validation only.
    fn label<'a>(
        &mut self,
        out: &mut SeriesBuf<'a>,
        start: usize,
        count: &mut usize,
        label: Label<'a>,
    ) {
        if out.exemplar_labels.len() - start == *count {
            self.push(&mut out.exemplar_labels, label);
        }
        *count += 1;
    }

    fn finish(&mut self, out: &mut SeriesBuf<'_>, exemplar: Exemplar, label_count: usize) {
        let start = exemplar.labels.start;
        if exemplar.labels.len() != label_count || !self.push(&mut out.exemplars, exemplar) {
            out.exemplar_labels.truncate(start);
            self.limited += 1;
        }
    }
}

/// Parse limits (per series for labels, per request for samples across all series is enforced
/// by the caller; `max_samples` bounds one series).
#[derive(Clone, Copy, Debug)]
pub struct Limits {
    pub max_labels: usize,
    pub max_samples: usize,
}

fn limits() -> Limits {
    Limits {
        max_labels: 512,
        max_samples: 1 << 20,
    }
}

struct Cur<'a> {
    b: &'a [u8],
    p: usize,
}

impl<'a> Cur<'a> {
    #[inline]
    fn eof(&self) -> bool {
        self.p >= self.b.len()
    }

    #[inline]
    fn varint(&mut self) -> Result<u64, ProtoError> {
        let mut r = 0u64;
        let mut shift = 0;
        loop {
            let Some(&byte) = self.b.get(self.p) else {
                return Err(ProtoError("truncated varint"));
            };
            self.p += 1;
            if shift == 63 && byte > 1 {
                return Err(ProtoError("varint overflow"));
            }
            r |= u64::from(byte & 0x7f) << shift;
            if byte < 0x80 {
                return Ok(r);
            }
            shift += 7;
            if shift > 63 {
                return Err(ProtoError("varint overflow"));
            }
        }
    }

    #[inline]
    fn bytes(&mut self, n: usize) -> Result<&'a [u8], ProtoError> {
        if self.b.len() - self.p < n {
            return Err(ProtoError("truncated field"));
        }
        let s = &self.b[self.p..self.p + n];
        self.p += n;
        Ok(s)
    }

    /// Reads a field key with a nonzero, 29-bit protobuf field number.
    #[inline]
    fn key(&mut self) -> Result<(u64, u64), ProtoError> {
        let k = self.varint()?;
        let field = k >> 3;
        if field == 0 {
            return Err(ProtoError("field number 0"));
        }
        if field >= 1 << 29 {
            return Err(ProtoError("field number exceeds protobuf limit"));
        }
        Ok((field, k & 7))
    }

    #[inline]
    fn len_delim(&mut self) -> Result<&'a [u8], ProtoError> {
        let n = self.varint()?;
        let n = usize::try_from(n).map_err(|_| ProtoError("length overflow"))?;
        self.bytes(n)
    }

    fn string(&mut self) -> Result<&'a str, ProtoError> {
        std::str::from_utf8(self.len_delim()?)
            .map_err(|_| ProtoError("invalid UTF-8 in string field"))
    }

    fn skip(&mut self, wire: u64) -> Result<(), ProtoError> {
        match wire {
            0 => {
                self.varint()?;
            }
            1 => {
                self.bytes(8)?;
            }
            2 => {
                self.len_delim()?;
            }
            5 => {
                self.bytes(4)?;
            }
            _ => return Err(ProtoError("unsupported wire type")),
        }
        Ok(())
    }
}

#[inline]
fn parse_label(b: &[u8]) -> Result<Label<'_>, ProtoError> {
    // The usual message has just the name and value, in field order. Borrow both
    // strings directly when their single-byte lengths account for the whole message.
    if let [0x0a, name_len @ 0..=0x7f, rest @ ..] = b {
        if let Some((name, [0x12, value_len @ 0..=0x7f, value @ ..])) =
            rest.split_at_checked(usize::from(*name_len))
        {
            if value.len() == usize::from(*value_len) {
                return Ok(Label { name, value });
            }
        }
    }
    parse_label_fields(b)
}

#[cold]
fn parse_label_fields(b: &[u8]) -> Result<Label<'_>, ProtoError> {
    let mut c = Cur { b, p: 0 };
    let mut l = Label {
        name: &[],
        value: &[],
    };
    while !c.eof() {
        match c.key()? {
            (1, 2) => l.name = c.len_delim()?,
            (2, 2) => l.value = c.len_delim()?,
            (1 | 2, _) => return Err(ProtoError("wrong wire type for Label field")),
            (_, w) => c.skip(w)?,
        }
    }
    Ok(l)
}

#[inline]
fn parse_sample(b: &[u8]) -> Result<Sample, ProtoError> {
    // Only the exact fixed64 + timestamp pair can bypass field dispatch.
    // A trailing field may override either value or invalidate the sample.
    if b.len() >= 11 && b[0] == 0x09 && b[9] == 0x10 {
        let mut c = Cur { b, p: 10 };
        let timestamp = c.varint()? as i64;
        if c.eof() {
            return Ok(Sample {
                value: f64::from_le_bytes(b[1..9].try_into().unwrap()),
                timestamp,
            });
        }
    }
    parse_sample_fields::<false>(b).map(|(sample, _)| sample)
}

fn parse_exemplar<'a>(
    b: &'a [u8],
    out: &mut SeriesBuf<'a>,
    limits: Limits,
    budget: &mut ExemplarBudget<'_>,
) -> Result<(), ProtoError> {
    let start = out.exemplar_labels.len();
    let mut labels = 0;
    let mut c = Cur { b, p: 0 };
    let (mut value, mut timestamp) = (0.0, 0);
    while !c.eof() {
        match c.key()? {
            (1, 2) => {
                if labels >= limits.max_labels {
                    return Err(ProtoError("too many labels in one exemplar"));
                }
                let label = parse_label(c.len_delim()?)?;
                budget.label(out, start, &mut labels, label);
            }
            (2, 1) => value = f64::from_le_bytes(c.bytes(8)?.try_into().unwrap()),
            (3, 0) => timestamp = c.varint()? as i64,
            (1..=3, _) => return Err(ProtoError("wrong wire type for Exemplar field")),
            (_, w) => c.skip(w)?,
        }
    }
    let exemplar = Exemplar {
        labels: start..out.exemplar_labels.len(),
        value,
        timestamp,
    };
    budget.finish(out, exemplar, labels);
    Ok(())
}

fn parse_sample_fields<const V2: bool>(b: &[u8]) -> Result<(Sample, i64), ProtoError> {
    let mut c = Cur { b, p: 0 };
    let mut s = Sample {
        value: 0.0,
        timestamp: 0,
    };
    let mut start = 0;
    while !c.eof() {
        match c.key()? {
            (1, 1) => s.value = f64::from_le_bytes(c.bytes(8)?.try_into().unwrap()),
            (2, 0) => s.timestamp = c.varint()? as i64,
            (3, 0) if V2 => start = c.varint()? as i64,
            (3, _) if V2 => return Err(ProtoError("wrong wire type for Sample start_timestamp")),
            (1 | 2, _) => return Err(ProtoError("wrong wire type for Sample field")),
            (_, w) => c.skip(w)?,
        }
    }
    Ok((s, start))
}

fn parse_series<'a>(
    b: &'a [u8],
    out: &mut SeriesBuf<'a>,
    limits: Limits,
    budget: &mut ExemplarBudget<'_>,
) -> Result<&'a [u8], ProtoError> {
    out.clear();
    let mut rest = b;
    let mut labels_end = 0;
    // Consume complete fields with one-byte keys and lengths. Leave the first
    // exceptional field intact so the general parser retains error precedence.
    while let [key @ (0x0a | 0x12), len @ 0..=0x7f, bytes @ ..] = rest {
        let Some((body, tail)) = bytes.split_at_checked(usize::from(*len)) else {
            break;
        };
        match *key {
            0x0a if out.labels.len() < limits.max_labels => {
                out.labels.push(parse_label(body)?);
                labels_end = b.len() - tail.len();
            }
            0x12 if out.samples.len() + out.histograms.len() < limits.max_samples => {
                out.samples.push(parse_sample(body)?);
            }
            _ => break,
        }
        rest = tail;
    }
    if rest.is_empty() {
        return Ok(&b[..labels_end]);
    }
    let c = Cur {
        b,
        p: b.len() - rest.len(),
    };
    parse_series_fields(c, out, limits, labels_end, budget)
}

fn parse_series_fields<'a>(
    mut c: Cur<'a>,
    out: &mut SeriesBuf<'a>,
    limits: Limits,
    mut labels_end: usize,
    budget: &mut ExemplarBudget<'_>,
) -> Result<&'a [u8], ProtoError> {
    let mut exemplars = 0;
    while !c.eof() {
        match c.key()? {
            (1, 2) => {
                if out.labels.len() >= limits.max_labels {
                    return Err(ProtoError("too many labels in one series"));
                }
                out.labels.push(parse_label(c.len_delim()?)?);
                labels_end = c.p;
            }
            (2, 2) => {
                if out.samples.len() + out.histograms.len() >= limits.max_samples {
                    return Err(ProtoError("too many samples in one request"));
                }
                out.samples
                    .push(parse_sample_fields::<false>(c.len_delim()?)?.0)
            }
            (3, 2) => {
                let body = c.len_delim()?;
                if exemplars >= limits.max_samples {
                    return Err(ProtoError("too many exemplars in one series"));
                }
                exemplars += 1;
                parse_exemplar(body, out, limits, budget)?;
            }
            (4, 2) => {
                if out.samples.len() + out.histograms.len() >= limits.max_samples {
                    return Err(ProtoError("too many samples in one request"));
                }
                out.histograms
                    .push(histogram::decode_sample(c.len_delim()?)?);
            }
            (1..=4, _) => return Err(ProtoError("wrong wire type for TimeSeries field")),
            (_, w) => c.skip(w)?,
        }
    }
    Ok(&c.b[..labels_end])
}

/// Calls `f` once per time series in a decoded (not snappy-compressed) `WriteRequest`.
pub fn for_each_series<'a, F>(
    buf: &'a [u8],
    scratch: &mut SeriesBuf<'a>,
    f: F,
) -> Result<(), ProtoError>
where
    F: FnMut(&SeriesBuf<'a>) -> Result<(), ProtoError>,
{
    for_each_series_and_metadata(buf, scratch, f, None)
}

/// Optionally observe valid metric metadata. Ignoring a malformed metadata record preserves
/// the acceptance of its samples, as when the metadata field was skipped entirely.
pub fn for_each_series_and_metadata<'a, F>(
    buf: &'a [u8],
    scratch: &mut SeriesBuf<'a>,
    mut f: F,
    metadata: Option<&mut dyn FnMut(MetricMetadata<'a>)>,
) -> Result<(), ProtoError>
where
    F: FnMut(&SeriesBuf<'a>) -> Result<(), ProtoError>,
{
    visit_series_and_metadata(buf, scratch, |series, _| f(series), metadata)
}

/// Visit each decoded series and the part of its message through the last label.
/// A wholly ASCII prefix proves that every decoded label string is valid UTF-8.
/// The prefix can also contain other fields when the sender interleaves them.
/// Visitors that stage writes must commit only after the entire request succeeds.
pub fn visit_series_and_metadata<'a, F>(
    buf: &'a [u8],
    scratch: &mut SeriesBuf<'a>,
    visit_series: F,
    metadata: Option<&mut dyn FnMut(MetricMetadata<'a>)>,
) -> Result<(), ProtoError>
where
    F: FnMut(&mut SeriesBuf<'a>, &'a [u8]) -> Result<(), ProtoError>,
{
    visit(
        buf,
        scratch,
        visit_series,
        metadata,
        &mut ExemplarBudget::default(),
    )
}

/// Like [`visit_series_and_metadata`], charging exemplar scratch growth in
/// bytes before allocation. Hold grants until return. Refused exemplars are
/// still validated and counted in the result. After a refusal the rest of
/// the request can reuse existing slots but cannot grow either vector.
/// Leave both exemplar vectors in place so the decoder can reuse them.
pub fn visit_series_with_exemplar_budget<'a>(
    buf: &'a [u8],
    mut visit_series: impl FnMut(&mut SeriesBuf<'a>) -> Result<(), ProtoError>,
    metadata: Option<&mut dyn FnMut(MetricMetadata<'a>)>,
    reserve: impl FnMut(usize) -> bool,
) -> Result<usize, ProtoError> {
    visit_series_with_exemplar_budget_and_prefix(buf, |s, _| visit_series(s), metadata, reserve)
}

/// Like [`visit_series_with_exemplar_budget`], also supplying the slice of each
/// `TimeSeries` message through the end of its last label so callers can prove
/// all labels are ASCII in a single pass.
pub fn visit_series_with_exemplar_budget_and_prefix<'a>(
    buf: &'a [u8],
    visit_series: impl FnMut(&mut SeriesBuf<'a>, &'a [u8]) -> Result<(), ProtoError>,
    metadata: Option<&mut dyn FnMut(MetricMetadata<'a>)>,
    mut reserve: impl FnMut(usize) -> bool,
) -> Result<usize, ProtoError> {
    let mut budget = ExemplarBudget::new(&mut reserve);
    visit(
        buf,
        &mut SeriesBuf::default(),
        visit_series,
        metadata,
        &mut budget,
    )?;
    Ok(budget.limited)
}

fn visit<'a>(
    buf: &'a [u8],
    scratch: &mut SeriesBuf<'a>,
    mut visit_series: impl FnMut(&mut SeriesBuf<'a>, &'a [u8]) -> Result<(), ProtoError>,
    mut metadata: Option<&mut dyn FnMut(MetricMetadata<'a>)>,
    budget: &mut ExemplarBudget<'_>,
) -> Result<(), ProtoError> {
    let mut c = Cur { b: buf, p: 0 };
    while !c.eof() {
        match c.key()? {
            (1, 2) => {
                let ts = c.len_delim()?;
                let through_last_label = parse_series(ts, scratch, limits(), budget)?;
                visit_series(scratch, through_last_label)?;
            }
            (3, 2) => {
                let body = c.len_delim()?;
                if let Some(visit) = &mut metadata {
                    if let Ok(record) = MetricMetadata::decode(body) {
                        visit(record);
                    }
                }
            }
            // Remote write 2.0 (`io.prometheus.write.v2.Request`): symbols = 4, timeseries = 5.
            (4 | 5, _) => {
                return Err(ProtoError(
                    "received RW2 fields while decoding prometheus.WriteRequest",
                ))
            }
            (1 | 3, _) => return Err(ProtoError("wrong wire type for WriteRequest field")),
            (_, w) => c.skip(w)?,
        }
    }
    Ok(())
}

// ---------------------------------------------------------------- encoding

#[inline]
fn put_varint(out: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        out.push((v as u8) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

#[inline]
fn varint_len(v: u64) -> usize {
    let bits = 64 - (v | 1).leading_zeros() as usize;
    bits.div_ceil(7)
}

fn label_len(name: &[u8], value: &[u8]) -> usize {
    1 + varint_len(name.len() as u64)
        + name.len()
        + 1
        + varint_len(value.len() as u64)
        + value.len()
}

fn sample_len(s: &Sample) -> usize {
    1 + 8 + 1 + varint_len(s.timestamp as u64)
}

fn message_len(body: usize) -> usize {
    1 + varint_len(body as u64) + body
}

fn series_body_len<N: AsRef<[u8]>, V: AsRef<[u8]>>(
    labels: &[(N, V)],
    samples: impl Iterator<Item = Sample>,
) -> usize {
    let labels = labels
        .iter()
        .map(|(n, v)| message_len(label_len(n.as_ref(), v.as_ref())));
    labels.sum::<usize>() + samples.map(|s| message_len(sample_len(&s))).sum::<usize>()
}

/// Appends one `TimeSeries` (field 1 of `WriteRequest`) to `out`.
pub fn encode_series<N: AsRef<[u8]>, V: AsRef<[u8]>>(
    out: &mut Vec<u8>,
    labels: &[(N, V)],
    samples: &[Sample],
) {
    let body = series_body_len(labels, samples.iter().copied());
    append_series(out, labels, samples.iter().copied(), body);
}

fn append_series<N: AsRef<[u8]>, V: AsRef<[u8]>>(
    out: &mut Vec<u8>,
    labels: &[(N, V)],
    samples: impl Iterator<Item = Sample>,
    body: usize,
) {
    out.push(0x0a);
    put_varint(out, body as u64);
    append_labels(out, labels);
    for s in samples {
        append_sample(out, &s);
    }
}

fn append_labels<N: AsRef<[u8]>, V: AsRef<[u8]>>(out: &mut Vec<u8>, labels: &[(N, V)]) {
    for (n, v) in labels {
        let (n, v) = (n.as_ref(), v.as_ref());
        out.push(0x0a);
        put_varint(out, label_len(n, v) as u64);
        out.push(0x0a);
        put_varint(out, n.len() as u64);
        out.extend_from_slice(n);
        out.push(0x12);
        put_varint(out, v.len() as u64);
        out.extend_from_slice(v);
    }
}

fn append_sample(out: &mut Vec<u8>, s: &Sample) {
    out.push(0x12);
    put_varint(out, sample_len(s) as u64);
    out.push(0x09);
    out.extend_from_slice(&s.value.to_le_bytes());
    out.push(0x10);
    put_varint(out, s.timestamp as u64);
}

/// Snappy block-format compression, as required by remote write.
pub fn snappy_compress(raw: &[u8]) -> Vec<u8> {
    snap::raw::Encoder::new()
        .compress_vec(raw)
        .expect("snappy compress")
}

pub fn snappy_decoded_len(body: &[u8]) -> Result<usize, ProtoError> {
    snap::raw::decompress_len(body).map_err(|_| ProtoError("bad snappy header"))
}

/// Snappy block-format decompression into `out` (resized). Rejects bodies that would
/// decompress to more than `max_len` bytes.
pub fn snappy_decompress(body: &[u8], max_len: usize, out: &mut Vec<u8>) -> Result<(), ProtoError> {
    let n = snappy_decoded_len(body)?;
    if n > max_len {
        return Err(ProtoError("decompressed body too large"));
    }
    out.resize(n, 0);
    snap::raw::Decoder::new()
        .decompress(body, out)
        .map_err(|_| ProtoError("bad snappy body"))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    type Series = (Vec<(String, String)>, Vec<(u64, i64)>);

    // Start the general decoder at byte zero, including on errors where the
    // caller can observe the part of the series already added to scratch.
    fn check_rw1_series(b: &[u8], limits: Limits) {
        let mut fast = SeriesBuf::default();
        let mut reference = SeriesBuf::default();
        let mut budget = ExemplarBudget::default();
        let actual = parse_series(b, &mut fast, limits, &mut budget);
        let expected = parse_series_fields(Cur { b, p: 0 }, &mut reference, limits, 0, &mut budget);
        assert_eq!(actual, expected, "label prefix or error for {b:?}");
        assert_eq!(fast.labels, reference.labels);
        assert_eq!(fast.samples.len(), reference.samples.len());
        for (a, r) in fast.samples.iter().zip(&reference.samples) {
            assert_eq!(a.value.to_bits(), r.value.to_bits());
            assert_eq!(a.timestamp, r.timestamp);
        }
        assert_eq!(fast.histograms, reference.histograms);
        assert_eq!(fast.start_timestamps, reference.start_timestamps);
        assert_eq!(fast.exemplars, reference.exemplars);
        assert_eq!(fast.exemplar_labels, reference.exemplar_labels);
    }

    proptest! {
        #[test]
        fn rw1_shortcuts_match_random_valid_fields(
            fields in proptest::collection::vec((
                "[a-z]{1,12}", "[a-z]{0,16}", any::<u64>(),
                prop_oneof![0i64..128, 128i64..16384, 0i64..(1i64 << 42), any::<i64>()],
                any::<bool>(),
            ), 1..8),
        ) {
            let mut b = Vec::new();
            for (name, value, bits, timestamp, label_first) in fields {
                let labels = [(name, value)];
                if label_first {
                    append_labels(&mut b, &labels);
                }
                append_sample(&mut b, &Sample { value: f64::from_bits(bits), timestamp });
                if !label_first {
                    append_labels(&mut b, &labels);
                }
            }
            check_rw1_series(&b, limits());
        }

        #[test]
        fn label_shortcut_matches_field_parser(
            name in proptest::collection::vec(any::<u8>(), 0..160),
            value in proptest::collection::vec(any::<u8>(), 0..160),
            unknown in any::<bool>(),
        ) {
            let mut label = Vec::new();
            for (key, bytes) in [(0x0a, &name), (0x12, &value)] {
                label.push(key);
                put_varint(&mut label, bytes.len() as u64);
                label.extend_from_slice(bytes);
            }
            if unknown {
                label.extend_from_slice(&[0x18, 0x07]);
            }
            prop_assert_eq!(parse_label(&label), parse_label_fields(&label));
            label.pop();
            prop_assert_eq!(parse_label(&label), parse_label_fields(&label));
        }

        #[test]
        fn roundtrip(series in proptest::collection::vec(
            (proptest::collection::vec(("[a-z_]{0,12}", ".{0,20}"), 0..8),
             proptest::collection::vec((any::<u64>(), any::<i64>()), 0..4)), 0..20)) {
            let series: Vec<Series> = series;
            let mut raw = Vec::new();
            for (labels, samples) in &series {
                let s: Vec<Sample> = samples.iter().map(|&(v, t)| Sample { value: f64::from_bits(v), timestamp: t }).collect();
                encode_series(&mut raw, labels, &s);
            }
            let body = snappy_compress(&raw);
            let mut dec = Vec::new();
            snappy_decompress(&body, 1 << 30, &mut dec).unwrap();
            prop_assert_eq!(&dec, &raw);
            let mut scratch = SeriesBuf::default();
            let mut i = 0;
            for_each_series(&dec, &mut scratch, |s| {
                let (labels, samples) = &series[i];
                assert_eq!(s.labels.len(), labels.len());
                for (a, (n, v)) in s.labels.iter().zip(labels) {
                    assert_eq!(a.name, n.as_bytes());
                    assert_eq!(a.value, v.as_bytes());
                }
                assert_eq!(s.samples.len(), samples.len());
                for (a, &(v, t)) in s.samples.iter().zip(samples) {
                    assert_eq!(a.value.to_bits(), v);
                    assert_eq!(a.timestamp, t);
                }
                i += 1;
                Ok(())
            }).unwrap();
            prop_assert_eq!(i, series.len());
        }

        #[test]
        fn garbage_never_panics(b in proptest::collection::vec(any::<u8>(), 0..200)) {
            let mut scratch = SeriesBuf::default();
            let _ = for_each_series(&b, &mut scratch, |_| Ok(()));
        }
    }

    #[test]
    fn rw1_shortcuts_match_partial_and_noncanonical_samples() {
        let mut body = vec![0x09];
        body.extend_from_slice(&0x7ff0_0000_0000_0002u64.to_le_bytes());
        body.push(0x10);
        put_varint(&mut body, 1_700_000_000_000);
        // Reframe each truncation so the sample decoder also sees partial varints.
        for end in 0..=body.len() {
            let mut b = vec![0x12, end as u8];
            b.extend_from_slice(&body[..end]);
            check_rw1_series(&b, limits());
        }
        for suffix in [
            &[0x10, 0x81, 0][..],                              // Overlong timestamp.
            &[0x10, 1, 0x10, 2, 0x09, 0, 0, 0, 0, 0, 0, 0, 0], // Both repeated.
            &[0x10, 1, 0x18, 7],                               // Unknown RW1 field.
            &[0x10, 1, 0x12, 0], // Wrong wire type after a valid pair.
            &[
                0x10, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 2,
            ],
        ] {
            let mut b = vec![0x12, (9 + suffix.len()) as u8];
            b.extend_from_slice(&body[..9]);
            b.extend_from_slice(suffix);
            check_rw1_series(&b, limits());
        }
        // Timestamp before value, with a non-minimal encoding of the value key.
        let mut reversed = vec![0x12, 12, 0x10, 7, 0x89, 0];
        reversed.extend_from_slice(&body[1..9]);
        check_rw1_series(&reversed, limits());
    }

    #[test]
    fn rw1_shortcuts_preserve_prefix_limits_and_fallback_order() {
        let mut b = Vec::new();
        append_labels(&mut b, &[("a", "b")]);
        append_sample(
            &mut b,
            &Sample {
                value: -0.0,
                timestamp: 127,
            },
        );
        let one = Limits {
            max_labels: 1,
            max_samples: 1,
        };
        for extra in [
            &[0x0a, 1, 0][..],
            &[0x12, 1, 0],
            &[0x0a, 1],
            &[0x12, 1],
            &[0x0a, 0x80],
            &[0x12, 0x80],
            &[0x8a, 0, 0x80, 0],
            &[0x92, 0, 0],
            &[0x22, 2, 0x78, 7],
        ] {
            check_rw1_series(&[b.as_slice(), extra].concat(), one);
        }
        b.extend([0x0a, 0, 0x1a, 0, 0x22, 2, 0x78, 7, 0x28, 1]);
        b.extend([0x8a, 0, 0x80, 0, 0x92, 0, 2, 0x10, 1]);
        append_labels(&mut b, &[("long", "x".repeat(128))]);
        append_sample(
            &mut b,
            &Sample {
                value: 1.0,
                timestamp: -1,
            },
        );
        for end in 0..=b.len() {
            check_rw1_series(&b[..end], limits());
        }
        check_rw1_series(
            &b,
            Limits {
                max_samples: 2,
                ..limits()
            },
        );
    }

    #[test]
    fn label_field_order_duplicates_and_wire_errors_are_preserved() {
        let expected = Ok(Label {
            name: b"b",
            value: b"x",
        });
        for body in [
            &[0x12, 1, b'x', 0x0a, 1, b'b'][..],
            &[0x0a, 1, b'a', 0x12, 1, b'x', 0x0a, 1, b'b'],
            &[0x0a, 0x81, 0, b'b', 0x12, 1, b'x'],
        ] {
            assert_eq!(parse_label(body), expected);
        }
        assert_eq!(
            parse_label(&[0x0a, 1, b'b', 0x10, 1]),
            Err(ProtoError("wrong wire type for Label field")),
        );
        assert_eq!(
            parse_label(&[0x0a, 1, b'b', 0x12, 2, b'x']),
            Err(ProtoError("truncated field")),
        );
    }

    fn one_series(inner: &[u8]) -> Vec<u8> {
        let mut b = vec![0x0a];
        put_varint(&mut b, inner.len() as u64);
        b.extend_from_slice(inner);
        b
    }

    fn parse(b: &[u8]) -> Result<(usize, usize), ProtoError> {
        let mut sc = SeriesBuf::default();
        let (mut ex, mut n) = (0, 0);
        for_each_series(b, &mut sc, |s| {
            ex += s.exemplars.len();
            n += 1;
            Ok(())
        })?;
        Ok((n, ex))
    }

    #[test]
    fn rw1_discarded_exemplars_still_obey_wire_limits() {
        let limits = Limits {
            max_samples: 1,
            max_labels: 2,
        };
        for (body, error) in [
            (&[0x1a, 0, 0x1a, 0][..], "too many exemplars in one series"),
            (
                &[0x1a, 6, 0x0a, 0, 0x0a, 0, 0x0a, 0],
                "too many labels in one exemplar",
            ),
            (&[0x1a, 5, 0x0a, 0, 0x0a, 1, 0], "field number 0"),
        ] {
            let mut deny = |_| false;
            let mut budget = ExemplarBudget::new(&mut deny);
            let mut scratch = SeriesBuf::default();
            assert_eq!(
                parse_series(body, &mut scratch, limits, &mut budget),
                Err(ProtoError(error))
            );
            assert_eq!(scratch.exemplars.capacity(), 0);
            assert_eq!(scratch.exemplar_labels.capacity(), 0);
        }
    }

    #[test]
    fn rw1_series_limit_accepts_exactly_one_label_and_one_sample() {
        let limits = Limits {
            max_labels: 1,
            max_samples: 1,
        };
        // A valid label x=v followed by a sample at t=1.
        let accepted = [0x0a, 6, 0x0a, 1, b'x', 0x12, 1, b'v', 0x12, 2, 0x10, 1];
        let mut scratch = SeriesBuf::default();
        let mut budget = ExemplarBudget::default();
        parse_series(&accepted, &mut scratch, limits, &mut budget).unwrap();
        assert_eq!((scratch.labels.len(), scratch.samples.len()), (1, 1));

        for (extra, error) in [
            (
                &[0x0a, 6, 0x0a, 1, b'y', 0x12, 1, b'v'][..],
                "too many labels in one series",
            ),
            (&[0x12, 2, 0x10, 2][..], "too many samples in one request"),
        ] {
            let series = [&accepted[..], extra].concat();
            let mut scratch = SeriesBuf::default();
            assert_eq!(
                parse_series(&series, &mut scratch, limits, &mut budget),
                Err(ProtoError(error))
            );
        }
    }

    #[test]
    fn rejects_oversized_field_numbers() {
        let mut field = Vec::new();
        put_varint(&mut field, ((1 << 29) - 1) << 3);
        field.push(0);
        assert_eq!(parse(&field), Ok((0, 0))); // A legal unknown varint field.

        field.clear();
        put_varint(&mut field, (1 << 29) << 3);
        field.push(0);
        assert_eq!(
            parse(&field),
            Err(ProtoError("field number exceeds protobuf limit"))
        );
    }

    #[test]
    fn rejects_malformed_fields() {
        // Sample value with varint wire type (08 07) must not be silently skipped.
        assert!(parse(&one_series(&[0x12, 0x04, 0x08, 0x07, 0x10, 0x01])).is_err());
        // Ten-byte varint whose last byte exceeds 1 (overflow) in a timestamp.
        let mut s2 = vec![0x12, 0x0b, 0x10];
        s2.extend_from_slice(&[0x80; 9]);
        s2.push(0x02);
        assert!(parse(&one_series(&s2)).is_err());
        // Field number 0.
        assert!(parse(&[0x00, 0x00]).is_err());
        // Remote write 2.0 top-level fields.
        assert!(parse(&[0x2a, 0x00]).is_err());
        assert!(parse(&[0x22, 0x00]).is_err());
        // An empty exemplar decodes to the protobuf defaults.
        assert_eq!(parse(&one_series(&[0x1a, 0x00])).unwrap(), (1, 1));
        // A malformed exemplar fails the request.
        assert!(parse(&one_series(&[0x1a, 0x02, 0x10, 0x01])).is_err());
        // Metadata (field 3) is ignored.
        assert_eq!(parse(&[0x1a, 0x00]).unwrap(), (0, 0));
        // Max u64 timestamp varint still parses.
        let mut s3 = vec![0x12, 0x0b, 0x10];
        s3.extend_from_slice(&[0xff; 9]);
        s3.push(0x01);
        assert!(parse(&one_series(&s3)).is_ok());
    }

    #[test]
    fn rw1_mixed_series_and_metadata_keep_the_existing_visitor_contract() {
        // An unset float sample and integer histogram in one RW1 series.
        let mut raw = one_series(&[0x12, 0, 0x22, 2, 0x78, 7]);
        raw.extend([0x1a, 0]); // Invalid metadata remains ignorable in RW1.
        raw.extend([0x1a, 3, 0x12, 1, b'm']);
        raw.extend(one_series(&[0x1a, 0]));
        let mut staged = Vec::new();
        let mut families = Vec::new();
        for_each_series_and_metadata(
            &raw,
            &mut SeriesBuf::default(),
            |s| {
                assert!(s.start_timestamps.is_empty());
                staged.push((s.samples.len(), s.histograms.len(), s.exemplars.len()));
                if let [(timestamp, _)] = s.histograms.as_slice() {
                    assert_eq!(*timestamp, 7);
                }
                Ok(())
            },
            Some(&mut |r| families.push(r.family)),
        )
        .unwrap();
        assert_eq!(staged, [(1, 1, 0), (0, 0, 1)]);
        assert_eq!(families, ["m"]);

        raw.extend(one_series(&[0x22, 1, 0]));
        staged.clear();
        let result = visit_series_and_metadata(
            &raw,
            &mut SeriesBuf::default(),
            |s, _| {
                staged.push((s.samples.len(), s.histograms.len(), s.exemplars.len()));
                Ok(())
            },
            None,
        );
        assert_eq!(result, Err(ProtoError("field number 0")));
        assert_eq!(staged, [(1, 1, 0), (0, 0, 1)]);
    }

    #[test]
    fn p1_known_fields_decode_one_standard_sample() {
        let sample = Sample {
            timestamp: 1000,
            value: 42.0,
        };
        let mut bytes = Vec::new();
        encode_series(&mut bytes, &[("job", "edge")], &[sample]);
        let mut observed = Vec::new();
        for_each_series(&bytes, &mut SeriesBuf::default(), |s| {
            assert_eq!(
                s.labels,
                [Label {
                    name: b"job",
                    value: b"edge"
                }]
            );
            observed.extend_from_slice(&s.samples);
            Ok(())
        })
        .expect("standard protobuf fields");
        assert_eq!(observed, [sample]);
    }

    #[test]
    fn p1_valid_signed_timestamp_uses_ten_byte_varint() {
        let sample = Sample {
            timestamp: -1,
            value: 3.5,
        };
        let mut bytes = Vec::new();
        encode_series(&mut bytes, &[("job", "edge")], &[sample]);
        let mut observed = Vec::new();
        for_each_series(&bytes, &mut SeriesBuf::default(), |s| {
            observed.extend_from_slice(&s.samples);
            Ok(())
        })
        .expect("signed timestamp");
        assert_eq!(observed, [sample]);
    }
}

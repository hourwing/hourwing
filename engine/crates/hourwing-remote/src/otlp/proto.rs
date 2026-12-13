//! OTLP protobuf decoding. Strings borrow from the input; repeated scalars are accepted packed
//! and unpacked; the last member of a `oneof` wins; unknown fields are skipped.
//!
//! ```text
//! NumberDataPoint      { repeated KeyValue attributes = 7; fixed64 start_time_unix_nano = 2;
//!                        fixed64 time_unix_nano = 3; oneof value { double as_double = 4;
//!                        sfixed64 as_int = 6; } repeated Exemplar exemplars = 5; uint32 flags = 8; }
//! HistogramDataPoint   { attributes = 9; start = 2; time = 3; fixed64 count = 4;
//!                        optional double sum = 5; repeated fixed64 bucket_counts = 6;
//!                        repeated double explicit_bounds = 7; exemplars = 8; flags = 10; }
//! ExponentialHistogramDataPoint { attributes = 1; start = 2; time = 3; fixed64 count = 4;
//!                        optional double sum = 5; sint32 scale = 6; fixed64 zero_count = 7;
//!                        Buckets positive = 8; Buckets negative = 9; flags = 10;
//!                        exemplars = 11; double zero_threshold = 14; }
//! Buckets              { sint32 offset = 1; repeated uint64 bucket_counts = 2; }
//! SummaryDataPoint     { attributes = 7; start = 2; time = 3; fixed64 count = 4; double sum = 5;
//!                        repeated ValueAtQuantile quantile_values = 6; flags = 8; }
//! ValueAtQuantile      { double quantile = 1; double value = 2; }
//! Exemplar             { repeated KeyValue filtered_attributes = 7; fixed64 time_unix_nano = 2;
//!                        oneof value { double as_double = 3; sfixed64 as_int = 6; }
//!                        bytes span_id = 4; bytes trace_id = 5; }
//! Sum                  { repeated NumberDataPoint data_points = 1;
//!                        AggregationTemporality aggregation_temporality = 2; bool is_monotonic = 3; }
//! KeyValue             { string key = 1; AnyValue value = 2; }
//! AnyValue             { oneof value { string string_value = 1; bool bool_value = 2;
//!                        int64 int_value = 3; double double_value = 4; ArrayValue array_value = 5;
//!                        KeyValueList kvlist_value = 6; bytes bytes_value = 7; } }
//! ```

use std::borrow::Cow;

use super::{
    AnyValue, Buckets, Data, Exemplar, ExponentialPoint, HistogramPoint, KeyValue, Metric, Number,
    NumberPoint, Request, ResourceMetrics, ScopeMetrics, SummaryPoint, MAX_VALUE_DEPTH,
};
use crate::{Cur, ProtoError};

fn wrong(field: &'static str) -> ProtoError {
    ProtoError(field)
}

impl<'a> Cur<'a> {
    fn fixed64(&mut self) -> Result<u64, ProtoError> {
        Ok(u64::from_le_bytes(self.bytes(8)?.try_into().unwrap()))
    }

    fn double(&mut self) -> Result<f64, ProtoError> {
        self.fixed64().map(f64::from_bits)
    }

    fn sint32(&mut self) -> Result<i32, ProtoError> {
        let v = self.varint()? as u32;
        Ok((v >> 1) as i32 ^ -((v & 1) as i32))
    }

    fn borrowed_str(&mut self) -> Result<Cow<'a, str>, ProtoError> {
        self.string().map(Cow::Borrowed)
    }
}

/// Decodes an `ExportMetricsServiceRequest` (or a `MetricsData`, which has the same layout).
pub fn decode_protobuf(buf: &[u8]) -> Result<Request<'_>, ProtoError> {
    let mut c = Cur { b: buf, p: 0 };
    let mut request = Request::default();
    while !c.eof() {
        match c.key()? {
            (1, 2) => request
                .resource_metrics
                .push(resource_metrics(c.len_delim()?)?),
            (1, _) => {
                return Err(wrong(
                    "wrong wire type for ExportMetricsServiceRequest field",
                ))
            }
            (_, w) => c.skip(w)?,
        }
    }
    Ok(request)
}

fn resource_metrics(b: &[u8]) -> Result<ResourceMetrics<'_>, ProtoError> {
    let mut c = Cur { b, p: 0 };
    let mut out = ResourceMetrics::default();
    while !c.eof() {
        match c.key()? {
            (1, 2) => {
                // Resource { repeated KeyValue attributes = 1; }
                let mut r = Cur {
                    b: c.len_delim()?,
                    p: 0,
                };
                while !r.eof() {
                    match r.key()? {
                        (1, 2) => out.resource.push(key_value(r.len_delim()?, 0)?),
                        (1, _) => return Err(wrong("wrong wire type for Resource field")),
                        (_, w) => r.skip(w)?,
                    }
                }
            }
            (2, 2) => out.scope_metrics.push(scope_metrics(c.len_delim()?)?),
            (1 | 2, _) => return Err(wrong("wrong wire type for ResourceMetrics field")),
            (_, w) => c.skip(w)?,
        }
    }
    Ok(out)
}

fn scope_metrics(b: &[u8]) -> Result<ScopeMetrics<'_>, ProtoError> {
    let mut c = Cur { b, p: 0 };
    let mut out = ScopeMetrics::default();
    while !c.eof() {
        match c.key()? {
            (2, 2) => out.metrics.push(metric(c.len_delim()?)?),
            (2, _) => return Err(wrong("wrong wire type for ScopeMetrics field")),
            (_, w) => c.skip(w)?,
        }
    }
    Ok(out)
}

fn metric(b: &[u8]) -> Result<Metric<'_>, ProtoError> {
    let mut c = Cur { b, p: 0 };
    let mut out = Metric::default();
    while !c.eof() {
        match c.key()? {
            (1, 2) => out.name = c.borrowed_str()?,
            (2, 2) => out.description = c.borrowed_str()?,
            (3, 2) => out.unit = c.borrowed_str()?,
            (5, 2) => {
                let (points, _, _) = series_message(c.len_delim()?, number_point)?;
                out.data = Data::Gauge(points);
            }
            (7, 2) => {
                let (points, temporality, monotonic) =
                    series_message(c.len_delim()?, number_point)?;
                out.data = Data::Sum {
                    points,
                    temporality,
                    monotonic,
                };
            }
            (9, 2) => {
                let (points, temporality, _) = series_message(c.len_delim()?, histogram_point)?;
                out.data = Data::Histogram {
                    points,
                    temporality,
                };
            }
            (10, 2) => {
                let (points, temporality, _) = series_message(c.len_delim()?, exponential_point)?;
                out.data = Data::ExponentialHistogram {
                    points,
                    temporality,
                };
            }
            (11, 2) => {
                let (points, _, _) = series_message(c.len_delim()?, summary_point)?;
                out.data = Data::Summary(points);
            }
            (1..=3 | 5 | 7 | 9..=11, _) => return Err(wrong("wrong wire type for Metric field")),
            (_, w) => c.skip(w)?,
        }
    }
    Ok(out)
}

/// `Gauge`, `Sum`, `Histogram`, `ExponentialHistogram` and `Summary` share their first fields:
/// `data_points = 1`, `aggregation_temporality = 2` and, for `Sum`, `is_monotonic = 3`.
fn series_message<'a, P>(
    b: &'a [u8],
    point: fn(&'a [u8]) -> Result<P, ProtoError>,
) -> Result<(Vec<P>, i32, bool), ProtoError> {
    let mut c = Cur { b, p: 0 };
    let (mut points, mut temporality, mut monotonic) = (Vec::new(), 0, false);
    while !c.eof() {
        match c.key()? {
            (1, 2) => points.push(point(c.len_delim()?)?),
            (2, 0) => temporality = c.varint()? as i32,
            (3, 0) => monotonic = c.varint()? != 0,
            (1..=3, _) => return Err(wrong("wrong wire type for metric data field")),
            (_, w) => c.skip(w)?,
        }
    }
    Ok((points, temporality, monotonic))
}

fn number_point(b: &[u8]) -> Result<NumberPoint<'_>, ProtoError> {
    let mut c = Cur { b, p: 0 };
    let mut out = NumberPoint::default();
    while !c.eof() {
        match c.key()? {
            (7, 2) => out.attributes.push(key_value(c.len_delim()?, 0)?),
            (2, 1) => out.start_time_unix_nano = c.fixed64()?,
            (3, 1) => out.time_unix_nano = c.fixed64()?,
            (4, 1) => out.value = Number::Double(c.double()?),
            (6, 1) => out.value = Number::Int(c.fixed64()? as i64),
            (5, 2) => out.exemplars.push(exemplar(c.len_delim()?)?),
            (8, 0) => out.flags = c.varint()? as u32,
            (2..=8, _) => return Err(wrong("wrong wire type for NumberDataPoint field")),
            (_, w) => c.skip(w)?,
        }
    }
    Ok(out)
}

fn histogram_point(b: &[u8]) -> Result<HistogramPoint<'_>, ProtoError> {
    let mut c = Cur { b, p: 0 };
    let mut out = HistogramPoint::default();
    while !c.eof() {
        match c.key()? {
            (9, 2) => out.attributes.push(key_value(c.len_delim()?, 0)?),
            (2, 1) => out.start_time_unix_nano = c.fixed64()?,
            (3, 1) => out.time_unix_nano = c.fixed64()?,
            (4, 1) => out.count = c.fixed64()?,
            (5, 1) => out.sum = Some(c.double()?),
            (6, 1) => out.bucket_counts.push(c.fixed64()?),
            (6, 2) => packed_fixed64(c.len_delim()?, |v| out.bucket_counts.push(v))?,
            (7, 1) => out.explicit_bounds.push(c.double()?),
            (7, 2) => packed_fixed64(c.len_delim()?, |v| {
                out.explicit_bounds.push(f64::from_bits(v))
            })?,
            (8, 2) => out.exemplars.push(exemplar(c.len_delim()?)?),
            (10, 0) => out.flags = c.varint()? as u32,
            (2..=10, _) => return Err(wrong("wrong wire type for HistogramDataPoint field")),
            (_, w) => c.skip(w)?,
        }
    }
    Ok(out)
}

fn exponential_point(b: &[u8]) -> Result<ExponentialPoint<'_>, ProtoError> {
    let mut c = Cur { b, p: 0 };
    let mut out = ExponentialPoint::default();
    while !c.eof() {
        match c.key()? {
            (1, 2) => out.attributes.push(key_value(c.len_delim()?, 0)?),
            (2, 1) => out.start_time_unix_nano = c.fixed64()?,
            (3, 1) => out.time_unix_nano = c.fixed64()?,
            (4, 1) => out.count = c.fixed64()?,
            (5, 1) => out.sum = Some(c.double()?),
            (6, 0) => out.scale = c.sint32()?,
            (7, 1) => out.zero_count = c.fixed64()?,
            (8, 2) => out.positive = buckets(c.len_delim()?)?,
            (9, 2) => out.negative = buckets(c.len_delim()?)?,
            (10, 0) => out.flags = c.varint()? as u32,
            (11, 2) => out.exemplars.push(exemplar(c.len_delim()?)?),
            (14, 1) => out.zero_threshold = c.double()?,
            (1..=11 | 14, _) => {
                return Err(wrong(
                    "wrong wire type for ExponentialHistogramDataPoint field",
                ))
            }
            (_, w) => c.skip(w)?,
        }
    }
    Ok(out)
}

fn buckets(b: &[u8]) -> Result<Buckets, ProtoError> {
    let mut c = Cur { b, p: 0 };
    let mut out = Buckets::default();
    while !c.eof() {
        match c.key()? {
            (1, 0) => out.offset = c.sint32()?,
            (2, 0) => out.bucket_counts.push(c.varint()?),
            (2, 2) => {
                let mut packed = Cur {
                    b: c.len_delim()?,
                    p: 0,
                };
                while !packed.eof() {
                    out.bucket_counts.push(packed.varint()?);
                }
            }
            (1 | 2, _) => return Err(wrong("wrong wire type for Buckets field")),
            (_, w) => c.skip(w)?,
        }
    }
    Ok(out)
}

fn summary_point(b: &[u8]) -> Result<SummaryPoint<'_>, ProtoError> {
    let mut c = Cur { b, p: 0 };
    let mut out = SummaryPoint::default();
    while !c.eof() {
        match c.key()? {
            (7, 2) => out.attributes.push(key_value(c.len_delim()?, 0)?),
            (2, 1) => out.start_time_unix_nano = c.fixed64()?,
            (3, 1) => out.time_unix_nano = c.fixed64()?,
            (4, 1) => out.count = c.fixed64()?,
            (5, 1) => out.sum = c.double()?,
            (6, 2) => {
                let mut q = Cur {
                    b: c.len_delim()?,
                    p: 0,
                };
                let (mut quantile, mut value) = (0.0, 0.0);
                while !q.eof() {
                    match q.key()? {
                        (1, 1) => quantile = q.double()?,
                        (2, 1) => value = q.double()?,
                        (1 | 2, _) => {
                            return Err(wrong("wrong wire type for ValueAtQuantile field"))
                        }
                        (_, w) => q.skip(w)?,
                    }
                }
                out.quantile_values.push((quantile, value));
            }
            (8, 0) => out.flags = c.varint()? as u32,
            (2..=8, _) => return Err(wrong("wrong wire type for SummaryDataPoint field")),
            (_, w) => c.skip(w)?,
        }
    }
    Ok(out)
}

fn exemplar(b: &[u8]) -> Result<Exemplar<'_>, ProtoError> {
    let mut c = Cur { b, p: 0 };
    let mut out = Exemplar::default();
    while !c.eof() {
        match c.key()? {
            (7, 2) => out.filtered_attributes.push(key_value(c.len_delim()?, 0)?),
            (2, 1) => out.time_unix_nano = c.fixed64()?,
            (3, 1) => out.value = Number::Double(c.double()?),
            (6, 1) => out.value = Number::Int(c.fixed64()? as i64),
            (4, 2) => out.span_id = Cow::Borrowed(id(c.len_delim()?, 8)?),
            (5, 2) => out.trace_id = Cow::Borrowed(id(c.len_delim()?, 16)?),
            (2..=7, _) => return Err(wrong("wrong wire type for Exemplar field")),
            (_, w) => c.skip(w)?,
        }
    }
    Ok(out)
}

fn id(bytes: &[u8], len: usize) -> Result<&[u8], ProtoError> {
    if bytes.is_empty() || bytes.len() == len {
        Ok(bytes)
    } else {
        Err(wrong("invalid trace or span ID length"))
    }
}

fn packed_fixed64(bytes: &[u8], mut push: impl FnMut(u64)) -> Result<(), ProtoError> {
    if bytes.len() % 8 != 0 {
        return Err(wrong("truncated packed fixed64 field"));
    }
    for chunk in bytes.chunks_exact(8) {
        push(u64::from_le_bytes(chunk.try_into().unwrap()));
    }
    Ok(())
}

fn key_value(b: &[u8], depth: usize) -> Result<KeyValue<'_>, ProtoError> {
    let mut c = Cur { b, p: 0 };
    let mut out = KeyValue {
        key: Cow::Borrowed(""),
        value: AnyValue::Empty,
    };
    while !c.eof() {
        match c.key()? {
            (1, 2) => out.key = c.borrowed_str()?,
            (2, 2) => out.value = any_value(c.len_delim()?, depth)?,
            (1 | 2, _) => return Err(wrong("wrong wire type for KeyValue field")),
            (_, w) => c.skip(w)?,
        }
    }
    Ok(out)
}

fn any_value(b: &[u8], depth: usize) -> Result<AnyValue<'_>, ProtoError> {
    if depth >= MAX_VALUE_DEPTH {
        return Err(wrong("attribute value nested too deeply"));
    }
    let mut c = Cur { b, p: 0 };
    let mut out = AnyValue::Empty;
    while !c.eof() {
        match c.key()? {
            (1, 2) => out = AnyValue::String(c.borrowed_str()?),
            (2, 0) => out = AnyValue::Bool(c.varint()? != 0),
            (3, 0) => out = AnyValue::Int(c.varint()? as i64),
            (4, 1) => out = AnyValue::Double(c.double()?),
            (5, 2) => {
                // ArrayValue { repeated AnyValue values = 1; }
                let mut a = Cur {
                    b: c.len_delim()?,
                    p: 0,
                };
                let mut values = Vec::new();
                while !a.eof() {
                    match a.key()? {
                        (1, 2) => values.push(any_value(a.len_delim()?, depth + 1)?),
                        (1, _) => return Err(wrong("wrong wire type for ArrayValue field")),
                        (_, w) => a.skip(w)?,
                    }
                }
                out = AnyValue::Array(values);
            }
            (6, 2) => {
                // KeyValueList { repeated KeyValue values = 1; }
                let mut l = Cur {
                    b: c.len_delim()?,
                    p: 0,
                };
                let mut values = Vec::new();
                while !l.eof() {
                    match l.key()? {
                        (1, 2) => values.push(key_value(l.len_delim()?, depth + 1)?),
                        (1, _) => return Err(wrong("wrong wire type for KeyValueList field")),
                        (_, w) => l.skip(w)?,
                    }
                }
                out = AnyValue::KvList(values);
            }
            (7, 2) => out = AnyValue::Bytes(Cow::Borrowed(c.len_delim()?)),
            (1..=7, _) => return Err(wrong("wrong wire type for AnyValue field")),
            (_, w) => c.skip(w)?,
        }
    }
    Ok(out)
}

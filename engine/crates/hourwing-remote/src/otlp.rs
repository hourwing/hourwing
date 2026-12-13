//! OTLP metrics (`opentelemetry.proto.collector.metrics.v1.ExportMetricsServiceRequest`) in
//! protobuf or JSON, converted to Prometheus series as Prometheus 3 converts them with its
//! default settings. The conversion writes Remote Write 1.0 requests, so OTLP data takes the
//! same ingestion path as remote write.
//!
//! ```text
//! ExportMetricsServiceRequest { repeated ResourceMetrics resource_metrics = 1; }
//! ResourceMetrics { Resource resource = 1; repeated ScopeMetrics scope_metrics = 2; }
//! Resource        { repeated KeyValue attributes = 1; }
//! ScopeMetrics    { InstrumentationScope scope = 1; repeated Metric metrics = 2; }
//! Metric          { string name = 1; string description = 2; string unit = 3;
//!                   oneof data { Gauge gauge = 5; Sum sum = 7; Histogram histogram = 9;
//!                   ExponentialHistogram exponential_histogram = 10; Summary summary = 11; } }
//! ```
//! The data point messages are listed in `otlp/proto.rs`.

use std::borrow::Cow;

mod convert;
mod json;
mod names;
mod proto;

pub use convert::{convert, Conversion, SeriesLimits};
pub use json::decode_json;
pub use proto::decode_protobuf;

/// `AggregationTemporality`.
pub const TEMPORALITY_DELTA: i32 = 1;
pub const TEMPORALITY_CUMULATIVE: i32 = 2;
/// `DataPointFlags.DATA_POINT_FLAGS_NO_RECORDED_VALUE_MASK`.
pub const FLAG_NO_RECORDED_VALUE: u32 = 1;

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Request<'a> {
    pub resource_metrics: Vec<ResourceMetrics<'a>>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct ResourceMetrics<'a> {
    pub resource: Vec<KeyValue<'a>>,
    pub scope_metrics: Vec<ScopeMetrics<'a>>,
}

/// The instrumentation scope is not converted, as with Prometheus' default
/// `promote_scope_metadata: false`.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ScopeMetrics<'a> {
    pub metrics: Vec<Metric<'a>>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Metric<'a> {
    pub name: Cow<'a, str>,
    pub description: Cow<'a, str>,
    pub unit: Cow<'a, str>,
    pub data: Data<'a>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub enum Data<'a> {
    /// A metric without a data field.
    #[default]
    Empty,
    Gauge(Vec<NumberPoint<'a>>),
    Sum {
        points: Vec<NumberPoint<'a>>,
        temporality: i32,
        monotonic: bool,
    },
    Histogram {
        points: Vec<HistogramPoint<'a>>,
        temporality: i32,
    },
    ExponentialHistogram {
        points: Vec<ExponentialPoint<'a>>,
        temporality: i32,
    },
    Summary(Vec<SummaryPoint<'a>>),
}

impl Data<'_> {
    pub fn point_count(&self) -> usize {
        match self {
            Self::Empty => 0,
            Self::Gauge(points) | Self::Sum { points, .. } => points.len(),
            Self::Histogram { points, .. } => points.len(),
            Self::ExponentialHistogram { points, .. } => points.len(),
            Self::Summary(points) => points.len(),
        }
    }
}

/// The `oneof value` of a number data point or an exemplar.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub enum Number {
    #[default]
    Unset,
    Int(i64),
    Double(f64),
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct NumberPoint<'a> {
    pub attributes: Vec<KeyValue<'a>>,
    pub start_time_unix_nano: u64,
    pub time_unix_nano: u64,
    pub value: Number,
    pub exemplars: Vec<Exemplar<'a>>,
    pub flags: u32,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct HistogramPoint<'a> {
    pub attributes: Vec<KeyValue<'a>>,
    pub start_time_unix_nano: u64,
    pub time_unix_nano: u64,
    pub count: u64,
    pub sum: Option<f64>,
    pub bucket_counts: Vec<u64>,
    pub explicit_bounds: Vec<f64>,
    pub exemplars: Vec<Exemplar<'a>>,
    pub flags: u32,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Buckets {
    pub offset: i32,
    pub bucket_counts: Vec<u64>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct ExponentialPoint<'a> {
    pub attributes: Vec<KeyValue<'a>>,
    pub start_time_unix_nano: u64,
    pub time_unix_nano: u64,
    pub count: u64,
    pub sum: Option<f64>,
    pub scale: i32,
    pub zero_count: u64,
    pub positive: Buckets,
    pub negative: Buckets,
    pub flags: u32,
    pub exemplars: Vec<Exemplar<'a>>,
    pub zero_threshold: f64,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct SummaryPoint<'a> {
    pub attributes: Vec<KeyValue<'a>>,
    pub start_time_unix_nano: u64,
    pub time_unix_nano: u64,
    pub count: u64,
    pub sum: f64,
    /// `(quantile, value)` pairs.
    pub quantile_values: Vec<(f64, f64)>,
    pub flags: u32,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Exemplar<'a> {
    pub filtered_attributes: Vec<KeyValue<'a>>,
    pub time_unix_nano: u64,
    pub value: Number,
    /// Empty or eight bytes.
    pub span_id: Cow<'a, [u8]>,
    /// Empty or sixteen bytes.
    pub trace_id: Cow<'a, [u8]>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct KeyValue<'a> {
    pub key: Cow<'a, str>,
    pub value: AnyValue<'a>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub enum AnyValue<'a> {
    #[default]
    Empty,
    String(Cow<'a, str>),
    Bool(bool),
    Int(i64),
    Double(f64),
    Array(Vec<AnyValue<'a>>),
    KvList(Vec<KeyValue<'a>>),
    Bytes(Cow<'a, [u8]>),
}

/// Nesting limit for array and key-value list attribute values.
pub(crate) const MAX_VALUE_DEPTH: usize = 32;

impl AnyValue<'_> {
    /// The value as OpenTelemetry's `pcommon.Value.AsString` writes it, which Prometheus uses
    /// for label values.
    pub fn as_string(&self) -> Cow<'_, str> {
        match self {
            Self::Empty => Cow::Borrowed(""),
            Self::String(s) => Cow::Borrowed(s),
            Self::Bool(b) => Cow::Borrowed(if *b { "true" } else { "false" }),
            Self::Int(i) => Cow::Owned(i.to_string()),
            Self::Double(d) => Cow::Owned(
                go_json_float(*d)
                    .unwrap_or_else(|| format!("json: unsupported value: {}", go_float(*d))),
            ),
            Self::Bytes(b) => Cow::Owned(base64_encode(b)),
            Self::Array(_) | Self::KvList(_) => {
                let mut out = String::new();
                if self.write_json(&mut out) {
                    Cow::Owned(out)
                } else {
                    Cow::Borrowed("")
                }
            }
        }
    }

    /// Writes the value as Go's `encoding/json` marshals `AsRaw()`: object keys sorted, HTML
    /// characters escaped. Returns false where Go fails on a NaN or an infinity.
    fn write_json(&self, out: &mut String) -> bool {
        match self {
            Self::Empty => out.push_str("null"),
            Self::String(s) => write_go_json_string(out, s),
            Self::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
            Self::Int(i) => out.push_str(&i.to_string()),
            Self::Double(d) => match go_json_float(*d) {
                Some(text) => out.push_str(&text),
                None => return false,
            },
            Self::Bytes(b) => {
                out.push('"');
                out.push_str(&base64_encode(b));
                out.push('"');
            }
            Self::Array(values) => {
                out.push('[');
                for (i, value) in values.iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    if !value.write_json(out) {
                        return false;
                    }
                }
                out.push(']');
            }
            Self::KvList(entries) => {
                // A Go map keeps the last value of a repeated key.
                let mut sorted: Vec<&KeyValue<'_>> = Vec::with_capacity(entries.len());
                for entry in entries {
                    match sorted.iter_mut().find(|e| e.key == entry.key) {
                        Some(existing) => *existing = entry,
                        None => sorted.push(entry),
                    }
                }
                sorted.sort_by(|a, b| a.key.cmp(&b.key));
                out.push('{');
                for (i, entry) in sorted.iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    write_go_json_string(out, &entry.key);
                    out.push(':');
                    if !entry.value.write_json(out) {
                        return false;
                    }
                }
                out.push('}');
            }
        }
        true
    }
}

/// Go's `encoding/json` string encoding with its default HTML escaping.
fn write_go_json_string(out: &mut String, s: &str) {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{8}' => out.push_str("\\b"),
            '\u{c}' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '<' | '>' | '&' | '\u{0}'..='\u{1f}' => {
                let b = c as u8;
                out.push_str("\\u00");
                out.push(HEX[usize::from(b >> 4)] as char);
                out.push(HEX[usize::from(b & 0xf)] as char);
            }
            '\u{2028}' => out.push_str("\\u2028"),
            '\u{2029}' => out.push_str("\\u2029"),
            c => out.push(c),
        }
    }
    out.push('"');
}

/// Go's `strconv.FormatFloat(v, 'f', -1, 64)`, which Prometheus uses for `le` and `quantile`.
pub(crate) fn go_float(v: f64) -> String {
    if v.is_nan() {
        return "NaN".to_owned();
    }
    if v.is_infinite() {
        return if v > 0.0 { "+Inf" } else { "-Inf" }.to_owned();
    }
    // Rust prints the shortest round-trip digits without an exponent, as Go's 'f' does.
    format!("{v}")
}

/// Go's float encoding in `encoding/json`: ES6 number formatting, or `None` for NaN and
/// infinities, which Go refuses to marshal.
pub(crate) fn go_json_float(v: f64) -> Option<String> {
    if !v.is_finite() {
        return None;
    }
    let abs = v.abs();
    if abs != 0.0 && !(1e-6..1e21).contains(&abs) {
        // ES6 keeps the exponent's sign and drops its leading zeros: 1e-7, 1e+21.
        let text = format!("{v:e}");
        let (mantissa, exp) = text.split_once('e').expect("exponent");
        let sign = if exp.starts_with('-') { "" } else { "+" };
        return Some(format!("{mantissa}e{sign}{exp}"));
    }
    Some(format!("{v}"))
}

const BASE64: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

fn base64_encode(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let b = [
            chunk[0],
            chunk.get(1).copied().unwrap_or(0),
            chunk.get(2).copied().unwrap_or(0),
        ];
        let n = u32::from(b[0]) << 16 | u32::from(b[1]) << 8 | u32::from(b[2]);
        for i in 0..4 {
            if i <= chunk.len() {
                out.push(BASE64[(n >> (18 - 6 * i) & 63) as usize] as char);
            } else {
                out.push('=');
            }
        }
    }
    out
}

/// Standard or URL-safe base64, with or without padding, as the protobuf JSON mapping accepts.
pub(crate) fn base64_decode(text: &str) -> Option<Vec<u8>> {
    let text = text.trim_end_matches('=');
    let mut out = Vec::with_capacity(text.len() * 3 / 4);
    let (mut acc, mut bits) = (0u32, 0);
    for c in text.bytes() {
        let v = match c {
            b'A'..=b'Z' => c - b'A',
            b'a'..=b'z' => c - b'a' + 26,
            b'0'..=b'9' => c - b'0' + 52,
            b'+' | b'-' => 62,
            b'/' | b'_' => 63,
            _ => return None,
        };
        acc = acc << 6 | u32::from(v);
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push((acc >> bits) as u8);
        }
    }
    (bits < 6).then_some(out)
}

/// `ExportMetricsServiceResponse` with an optional partial success, in protobuf.
pub fn encode_response_protobuf(rejected_data_points: u64, error_message: &str) -> Vec<u8> {
    let mut partial = Vec::new();
    if rejected_data_points != 0 {
        partial.push(0x08);
        crate::put_varint(&mut partial, rejected_data_points);
    }
    if !error_message.is_empty() {
        partial.push(0x12);
        crate::put_varint(&mut partial, error_message.len() as u64);
        partial.extend_from_slice(error_message.as_bytes());
    }
    if partial.is_empty() {
        return Vec::new();
    }
    let mut out = vec![0x0a];
    crate::put_varint(&mut out, partial.len() as u64);
    out.extend_from_slice(&partial);
    out
}

/// `ExportMetricsServiceResponse` in OTLP/JSON.
pub fn encode_response_json(rejected_data_points: u64, error_message: &str) -> Vec<u8> {
    if rejected_data_points == 0 && error_message.is_empty() {
        return b"{}".to_vec();
    }
    let mut out = String::from(r#"{"partialSuccess":{"#);
    if rejected_data_points != 0 {
        out.push_str(&format!(r#""rejectedDataPoints":"{rejected_data_points}""#));
    }
    if !error_message.is_empty() {
        if rejected_data_points != 0 {
            out.push(',');
        }
        out.push_str(r#""errorMessage":"#);
        write_go_json_string(&mut out, error_message);
    }
    out.push_str("}}");
    out.into_bytes()
}

/// `google.rpc.Status { int32 code = 1; string message = 2; }`, the body of an OTLP/HTTP error.
pub fn encode_status_protobuf(code: i32, message: &str) -> Vec<u8> {
    let mut out = Vec::new();
    if code != 0 {
        out.push(0x08);
        crate::put_varint(&mut out, code as i64 as u64);
    }
    if !message.is_empty() {
        out.push(0x12);
        crate::put_varint(&mut out, message.len() as u64);
        out.extend_from_slice(message.as_bytes());
    }
    out
}

pub fn encode_status_json(code: i32, message: &str) -> Vec<u8> {
    let mut out = format!(r#"{{"code":{code},"message":"#);
    write_go_json_string(&mut out, message);
    out.push('}');
    out.into_bytes()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn attribute_values_print_as_opentelemetry_prints_them() {
        let kv = |key: &'static str, value| KeyValue {
            key: Cow::Borrowed(key),
            value,
        };
        for (value, expected) in [
            (AnyValue::Empty, ""),
            (AnyValue::String("x".into()), "x"),
            (AnyValue::Bool(true), "true"),
            (AnyValue::Int(-42), "-42"),
            (AnyValue::Double(1.5), "1.5"),
            (AnyValue::Double(1e21), "1e+21"),
            (AnyValue::Double(1e-7), "1e-7"),
            (AnyValue::Double(0.000001), "0.000001"),
            (AnyValue::Double(100.0), "100"),
            (AnyValue::Double(f64::NAN), "json: unsupported value: NaN"),
            (
                AnyValue::Double(f64::NEG_INFINITY),
                "json: unsupported value: -Inf",
            ),
            (AnyValue::Bytes(Cow::Borrowed(b"hi?")), "aGk/"),
            (AnyValue::Bytes(Cow::Borrowed(b"h")), "aA=="),
            (
                AnyValue::Array(vec![
                    AnyValue::Int(1),
                    AnyValue::String("<a&b>".into()),
                    AnyValue::Empty,
                ]),
                r#"[1,"\u003ca\u0026b\u003e",null]"#,
            ),
            (
                AnyValue::KvList(vec![
                    kv("z", AnyValue::Bool(false)),
                    kv("a", AnyValue::Double(0.5)),
                    kv("z", AnyValue::Int(2)),
                ]),
                r#"{"a":0.5,"z":2}"#,
            ),
            (AnyValue::Array(vec![AnyValue::Double(f64::NAN)]), ""),
        ] {
            assert_eq!(value.as_string(), expected, "{value:?}");
        }
    }

    #[test]
    fn floats_and_base64_match_go() {
        for (v, f, json) in [
            (0.25, "0.25", Some("0.25")),
            (1e21, "1000000000000000000000", Some("1e+21")),
            (1e-7, "0.0000001", Some("1e-7")),
            (-1.5e-300, "-0.", Some("-1.5e-300")),
            (-0.0, "-0", Some("-0")),
            (f64::INFINITY, "+Inf", None),
            (f64::NAN, "NaN", None),
            (123456789.0, "123456789", Some("123456789")),
        ] {
            assert!(go_float(v).starts_with(f), "{v}");
            assert_eq!(go_json_float(v).as_deref(), json, "{v}");
        }
        for bytes in [&b""[..], b"a", b"ab", b"abc", b"\xff\xfe\xfd\x00"] {
            assert_eq!(base64_decode(&base64_encode(bytes)).as_deref(), Some(bytes));
        }
        assert_eq!(base64_decode("-_8").as_deref(), Some(&[0xfb, 0xff][..]));
        assert_eq!(base64_decode("a"), None);
        assert_eq!(base64_decode("a*"), None);
    }

    #[test]
    fn responses_carry_partial_success() {
        assert!(encode_response_protobuf(0, "").is_empty());
        assert_eq!(
            encode_response_protobuf(3, "x"),
            [0x0a, 5, 0x08, 3, 0x12, 1, b'x']
        );
        assert_eq!(encode_response_json(0, ""), b"{}");
        assert_eq!(
            String::from_utf8(encode_response_json(2, "a\"b")).unwrap(),
            r#"{"partialSuccess":{"rejectedDataPoints":"2","errorMessage":"a\"b"}}"#
        );
        assert_eq!(
            encode_status_protobuf(3, "no"),
            [0x08, 3, 0x12, 2, b'n', b'o']
        );
        assert_eq!(
            String::from_utf8(encode_status_json(14, "down")).unwrap(),
            r#"{"code":14,"message":"down"}"#
        );
    }
}

//! OTLP/JSON: the protobuf JSON mapping with lowerCamelCase names (original names are also
//! accepted), 64-bit integers as numbers or strings, enums as integers or names, hexadecimal
//! trace and span IDs and base64 bytes. Unknown fields are ignored and `null` means unset.

use std::borrow::Cow;
use std::fmt;
use std::marker::PhantomData;

use serde::de::{self, Deserializer, SeqAccess, Visitor};
use serde::Deserialize;

use super::{
    base64_decode, AnyValue, Buckets, Data, Exemplar, ExponentialPoint, HistogramPoint, KeyValue,
    Metric, Number, NumberPoint, Request, ResourceMetrics, ScopeMetrics, SummaryPoint,
    MAX_VALUE_DEPTH,
};

/// Decodes an `ExportMetricsServiceRequest` in OTLP/JSON.
pub fn decode_json(buf: &[u8]) -> Result<Request<'static>, String> {
    let request: JRequest =
        serde_json::from_slice(buf).map_err(|e| format!("invalid OTLP JSON: {e}"))?;
    request.into_model()
}

fn nullable<'de, D: Deserializer<'de>, T: Deserialize<'de> + Default>(d: D) -> Result<T, D::Error> {
    Ok(Option::<T>::deserialize(d)?.unwrap_or_default())
}

trait JsonNumber: Sized + Default {
    const NAME: &'static str;
    fn from_u64(v: u64) -> Option<Self>;
    fn from_i64(v: i64) -> Option<Self>;
    fn from_f64(v: f64) -> Option<Self>;
    fn from_text(s: &str) -> Option<Self>;
}

macro_rules! json_integer {
    ($($t:ty),*) => {$(
        impl JsonNumber for $t {
            const NAME: &'static str = stringify!($t);
            fn from_u64(v: u64) -> Option<Self> {
                Self::try_from(v).ok()
            }
            fn from_i64(v: i64) -> Option<Self> {
                Self::try_from(v).ok()
            }
            fn from_f64(v: f64) -> Option<Self> {
                (v.fract() == 0.0 && v >= Self::MIN as f64 && v <= Self::MAX as f64)
                    .then_some(v as Self)
            }
            fn from_text(s: &str) -> Option<Self> {
                s.trim().parse().ok()
            }
        }
    )*};
}
json_integer!(u64, i64, u32, i32);

impl JsonNumber for f64 {
    const NAME: &'static str = "double";
    fn from_u64(v: u64) -> Option<Self> {
        Some(v as f64)
    }
    fn from_i64(v: i64) -> Option<Self> {
        Some(v as f64)
    }
    fn from_f64(v: f64) -> Option<Self> {
        Some(v)
    }
    fn from_text(s: &str) -> Option<Self> {
        match s {
            "NaN" => Some(f64::NAN),
            "Infinity" => Some(f64::INFINITY),
            "-Infinity" => Some(f64::NEG_INFINITY),
            _ => s.trim().parse().ok().filter(|v: &f64| v.is_finite()),
        }
    }
}

struct NumberVisitor<T>(PhantomData<T>);

impl<'de, T: JsonNumber> Visitor<'de> for NumberVisitor<T> {
    type Value = Option<T>;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "a {} as a JSON number or string", T::NAME)
    }

    fn visit_u64<E: de::Error>(self, v: u64) -> Result<Self::Value, E> {
        T::from_u64(v)
            .map(Some)
            .ok_or_else(|| E::custom(format!("{v} is out of range for {}", T::NAME)))
    }

    fn visit_i64<E: de::Error>(self, v: i64) -> Result<Self::Value, E> {
        T::from_i64(v)
            .map(Some)
            .ok_or_else(|| E::custom(format!("{v} is out of range for {}", T::NAME)))
    }

    fn visit_f64<E: de::Error>(self, v: f64) -> Result<Self::Value, E> {
        T::from_f64(v)
            .map(Some)
            .ok_or_else(|| E::custom(format!("{v} is not a valid {}", T::NAME)))
    }

    fn visit_str<E: de::Error>(self, v: &str) -> Result<Self::Value, E> {
        T::from_text(v)
            .map(Some)
            .ok_or_else(|| E::custom(format!("{v:?} is not a valid {}", T::NAME)))
    }

    fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
        Ok(None)
    }
}

fn opt_num<'de, D: Deserializer<'de>, T: JsonNumber>(d: D) -> Result<Option<T>, D::Error> {
    d.deserialize_any(NumberVisitor(PhantomData))
}

fn num<'de, D: Deserializer<'de>, T: JsonNumber>(d: D) -> Result<T, D::Error> {
    Ok(opt_num(d)?.unwrap_or_default())
}

fn num_vec<'de, D: Deserializer<'de>, T: JsonNumber>(d: D) -> Result<Vec<T>, D::Error> {
    struct Seq<T>(PhantomData<T>);
    impl<'de, T: JsonNumber> Visitor<'de> for Seq<T> {
        type Value = Vec<T>;
        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "an array of {}", T::NAME)
        }
        fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
            let mut out = Vec::new();
            while let Some(Item(v)) = seq.next_element::<Item<T>>()? {
                out.push(v);
            }
            Ok(out)
        }
        fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
            Ok(Vec::new())
        }
    }
    struct Item<T>(T);
    impl<'de, T: JsonNumber> Deserialize<'de> for Item<T> {
        fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
            num(d).map(Item)
        }
    }
    d.deserialize_any(Seq(PhantomData))
}

/// `AggregationTemporality` as an integer or its name.
fn temporality<'de, D: Deserializer<'de>>(d: D) -> Result<i32, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Raw {
        Name(String),
        Other(serde_json::Value),
    }
    match Option::<Raw>::deserialize(d)? {
        None => Ok(0),
        Some(Raw::Name(name)) => match name.as_str() {
            "AGGREGATION_TEMPORALITY_UNSPECIFIED" => Ok(0),
            "AGGREGATION_TEMPORALITY_DELTA" => Ok(1),
            "AGGREGATION_TEMPORALITY_CUMULATIVE" => Ok(2),
            _ => name
                .parse()
                .map_err(|_| de::Error::custom(format!("unknown temporality {name:?}"))),
        },
        Some(Raw::Other(value)) => value
            .as_i64()
            .and_then(|v| i32::try_from(v).ok())
            .ok_or_else(|| de::Error::custom(format!("invalid temporality {value}"))),
    }
}

#[derive(Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
struct JRequest {
    #[serde(alias = "resource_metrics", deserialize_with = "nullable")]
    resource_metrics: Vec<JResourceMetrics>,
}

#[derive(Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
struct JResourceMetrics {
    #[serde(deserialize_with = "nullable")]
    resource: JAttributes,
    #[serde(alias = "scope_metrics", deserialize_with = "nullable")]
    scope_metrics: Vec<JScopeMetrics>,
}

#[derive(Deserialize, Default)]
#[serde(default)]
struct JAttributes {
    #[serde(deserialize_with = "nullable")]
    attributes: Vec<JKeyValue>,
}

#[derive(Deserialize, Default)]
#[serde(default)]
struct JScopeMetrics {
    #[serde(deserialize_with = "nullable")]
    metrics: Vec<JMetric>,
}

#[derive(Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
struct JMetric {
    #[serde(deserialize_with = "nullable")]
    name: String,
    #[serde(deserialize_with = "nullable")]
    description: String,
    #[serde(deserialize_with = "nullable")]
    unit: String,
    gauge: Option<JPoints<JNumberPoint>>,
    sum: Option<JPoints<JNumberPoint>>,
    histogram: Option<JPoints<JHistogramPoint>>,
    #[serde(alias = "exponential_histogram")]
    exponential_histogram: Option<JPoints<JExponentialPoint>>,
    summary: Option<JPoints<JSummaryPoint>>,
}

/// `Gauge`, `Sum`, `Histogram`, `ExponentialHistogram` or `Summary`.
#[derive(Deserialize)]
#[serde(
    default,
    rename_all = "camelCase",
    bound(deserialize = "P: Deserialize<'de>")
)]
struct JPoints<P> {
    #[serde(alias = "data_points", deserialize_with = "nullable")]
    data_points: Vec<P>,
    #[serde(alias = "aggregation_temporality", deserialize_with = "temporality")]
    aggregation_temporality: i32,
    #[serde(alias = "is_monotonic", deserialize_with = "nullable")]
    is_monotonic: bool,
}

impl<P> Default for JPoints<P> {
    fn default() -> Self {
        Self {
            data_points: Vec::new(),
            aggregation_temporality: 0,
            is_monotonic: false,
        }
    }
}

#[derive(Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
struct JNumberPoint {
    #[serde(deserialize_with = "nullable")]
    attributes: Vec<JKeyValue>,
    #[serde(alias = "start_time_unix_nano", deserialize_with = "num")]
    start_time_unix_nano: u64,
    #[serde(alias = "time_unix_nano", deserialize_with = "num")]
    time_unix_nano: u64,
    #[serde(alias = "as_double", deserialize_with = "opt_num")]
    as_double: Option<f64>,
    #[serde(alias = "as_int", deserialize_with = "opt_num")]
    as_int: Option<i64>,
    #[serde(deserialize_with = "nullable")]
    exemplars: Vec<JExemplar>,
    #[serde(deserialize_with = "num")]
    flags: u32,
}

#[derive(Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
struct JHistogramPoint {
    #[serde(deserialize_with = "nullable")]
    attributes: Vec<JKeyValue>,
    #[serde(alias = "start_time_unix_nano", deserialize_with = "num")]
    start_time_unix_nano: u64,
    #[serde(alias = "time_unix_nano", deserialize_with = "num")]
    time_unix_nano: u64,
    #[serde(deserialize_with = "num")]
    count: u64,
    #[serde(deserialize_with = "opt_num")]
    sum: Option<f64>,
    #[serde(alias = "bucket_counts", deserialize_with = "num_vec")]
    bucket_counts: Vec<u64>,
    #[serde(alias = "explicit_bounds", deserialize_with = "num_vec")]
    explicit_bounds: Vec<f64>,
    #[serde(deserialize_with = "nullable")]
    exemplars: Vec<JExemplar>,
    #[serde(deserialize_with = "num")]
    flags: u32,
}

#[derive(Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
struct JExponentialPoint {
    #[serde(deserialize_with = "nullable")]
    attributes: Vec<JKeyValue>,
    #[serde(alias = "start_time_unix_nano", deserialize_with = "num")]
    start_time_unix_nano: u64,
    #[serde(alias = "time_unix_nano", deserialize_with = "num")]
    time_unix_nano: u64,
    #[serde(deserialize_with = "num")]
    count: u64,
    #[serde(deserialize_with = "opt_num")]
    sum: Option<f64>,
    #[serde(deserialize_with = "num")]
    scale: i32,
    #[serde(alias = "zero_count", deserialize_with = "num")]
    zero_count: u64,
    #[serde(deserialize_with = "nullable")]
    positive: JBuckets,
    #[serde(deserialize_with = "nullable")]
    negative: JBuckets,
    #[serde(deserialize_with = "num")]
    flags: u32,
    #[serde(deserialize_with = "nullable")]
    exemplars: Vec<JExemplar>,
    #[serde(alias = "zero_threshold", deserialize_with = "num")]
    zero_threshold: f64,
}

#[derive(Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
struct JBuckets {
    #[serde(deserialize_with = "num")]
    offset: i32,
    #[serde(alias = "bucket_counts", deserialize_with = "num_vec")]
    bucket_counts: Vec<u64>,
}

#[derive(Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
struct JSummaryPoint {
    #[serde(deserialize_with = "nullable")]
    attributes: Vec<JKeyValue>,
    #[serde(alias = "start_time_unix_nano", deserialize_with = "num")]
    start_time_unix_nano: u64,
    #[serde(alias = "time_unix_nano", deserialize_with = "num")]
    time_unix_nano: u64,
    #[serde(deserialize_with = "num")]
    count: u64,
    #[serde(deserialize_with = "num")]
    sum: f64,
    #[serde(alias = "quantile_values", deserialize_with = "nullable")]
    quantile_values: Vec<JQuantile>,
    #[serde(deserialize_with = "num")]
    flags: u32,
}

#[derive(Deserialize, Default)]
#[serde(default)]
struct JQuantile {
    #[serde(deserialize_with = "num")]
    quantile: f64,
    #[serde(deserialize_with = "num")]
    value: f64,
}

#[derive(Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
struct JExemplar {
    #[serde(alias = "filtered_attributes", deserialize_with = "nullable")]
    filtered_attributes: Vec<JKeyValue>,
    #[serde(alias = "time_unix_nano", deserialize_with = "num")]
    time_unix_nano: u64,
    #[serde(alias = "as_double", deserialize_with = "opt_num")]
    as_double: Option<f64>,
    #[serde(alias = "as_int", deserialize_with = "opt_num")]
    as_int: Option<i64>,
    #[serde(alias = "span_id", deserialize_with = "nullable")]
    span_id: String,
    #[serde(alias = "trace_id", deserialize_with = "nullable")]
    trace_id: String,
}

#[derive(Deserialize, Default)]
#[serde(default)]
struct JKeyValue {
    #[serde(deserialize_with = "nullable")]
    key: String,
    #[serde(deserialize_with = "nullable")]
    value: JAnyValue,
}

#[derive(Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
struct JAnyValue {
    #[serde(alias = "string_value")]
    string_value: Option<String>,
    #[serde(alias = "bool_value")]
    bool_value: Option<bool>,
    #[serde(alias = "int_value", deserialize_with = "opt_num")]
    int_value: Option<i64>,
    #[serde(alias = "double_value", deserialize_with = "opt_num")]
    double_value: Option<f64>,
    #[serde(alias = "array_value")]
    array_value: Option<JValues<JAnyValue>>,
    #[serde(alias = "kvlist_value")]
    kvlist_value: Option<JValues<JKeyValue>>,
    #[serde(alias = "bytes_value")]
    bytes_value: Option<String>,
}

#[derive(Deserialize)]
#[serde(default, bound(deserialize = "V: Deserialize<'de>"))]
struct JValues<V> {
    #[serde(deserialize_with = "nullable")]
    values: Vec<V>,
}

impl<V> Default for JValues<V> {
    fn default() -> Self {
        Self { values: Vec::new() }
    }
}

impl JRequest {
    fn into_model(self) -> Result<Request<'static>, String> {
        let mut request = Request::default();
        for rm in self.resource_metrics {
            let mut scope_metrics = Vec::with_capacity(rm.scope_metrics.len());
            for sm in rm.scope_metrics {
                let metrics = sm
                    .metrics
                    .into_iter()
                    .map(JMetric::into_model)
                    .collect::<Result<_, _>>()?;
                scope_metrics.push(ScopeMetrics { metrics });
            }
            request.resource_metrics.push(ResourceMetrics {
                resource: attributes(rm.resource.attributes)?,
                scope_metrics,
            });
        }
        Ok(request)
    }
}

impl JMetric {
    fn into_model(self) -> Result<Metric<'static>, String> {
        let data = if let Some(g) = self.gauge {
            Data::Gauge(number_points(g.data_points)?)
        } else if let Some(s) = self.sum {
            Data::Sum {
                points: number_points(s.data_points)?,
                temporality: s.aggregation_temporality,
                monotonic: s.is_monotonic,
            }
        } else if let Some(h) = self.histogram {
            let mut points = Vec::with_capacity(h.data_points.len());
            for p in h.data_points {
                points.push(HistogramPoint {
                    attributes: attributes(p.attributes)?,
                    start_time_unix_nano: p.start_time_unix_nano,
                    time_unix_nano: p.time_unix_nano,
                    count: p.count,
                    sum: p.sum,
                    bucket_counts: p.bucket_counts,
                    explicit_bounds: p.explicit_bounds,
                    exemplars: exemplars(p.exemplars)?,
                    flags: p.flags,
                });
            }
            Data::Histogram {
                points,
                temporality: h.aggregation_temporality,
            }
        } else if let Some(e) = self.exponential_histogram {
            let mut points = Vec::with_capacity(e.data_points.len());
            for p in e.data_points {
                points.push(ExponentialPoint {
                    attributes: attributes(p.attributes)?,
                    start_time_unix_nano: p.start_time_unix_nano,
                    time_unix_nano: p.time_unix_nano,
                    count: p.count,
                    sum: p.sum,
                    scale: p.scale,
                    zero_count: p.zero_count,
                    positive: Buckets {
                        offset: p.positive.offset,
                        bucket_counts: p.positive.bucket_counts,
                    },
                    negative: Buckets {
                        offset: p.negative.offset,
                        bucket_counts: p.negative.bucket_counts,
                    },
                    flags: p.flags,
                    exemplars: exemplars(p.exemplars)?,
                    zero_threshold: p.zero_threshold,
                });
            }
            Data::ExponentialHistogram {
                points,
                temporality: e.aggregation_temporality,
            }
        } else if let Some(s) = self.summary {
            let mut points = Vec::with_capacity(s.data_points.len());
            for p in s.data_points {
                points.push(SummaryPoint {
                    attributes: attributes(p.attributes)?,
                    start_time_unix_nano: p.start_time_unix_nano,
                    time_unix_nano: p.time_unix_nano,
                    count: p.count,
                    sum: p.sum,
                    quantile_values: p
                        .quantile_values
                        .into_iter()
                        .map(|q| (q.quantile, q.value))
                        .collect(),
                    flags: p.flags,
                });
            }
            Data::Summary(points)
        } else {
            Data::Empty
        };
        Ok(Metric {
            name: Cow::Owned(self.name),
            description: Cow::Owned(self.description),
            unit: Cow::Owned(self.unit),
            data,
        })
    }
}

fn number(as_double: Option<f64>, as_int: Option<i64>) -> Number {
    match (as_int, as_double) {
        (Some(i), _) => Number::Int(i),
        (None, Some(d)) => Number::Double(d),
        (None, None) => Number::Unset,
    }
}

fn number_points(points: Vec<JNumberPoint>) -> Result<Vec<NumberPoint<'static>>, String> {
    points
        .into_iter()
        .map(|p| {
            Ok(NumberPoint {
                attributes: attributes(p.attributes)?,
                start_time_unix_nano: p.start_time_unix_nano,
                time_unix_nano: p.time_unix_nano,
                value: number(p.as_double, p.as_int),
                exemplars: exemplars(p.exemplars)?,
                flags: p.flags,
            })
        })
        .collect()
}

fn exemplars(exemplars: Vec<JExemplar>) -> Result<Vec<Exemplar<'static>>, String> {
    exemplars
        .into_iter()
        .map(|e| {
            Ok(Exemplar {
                filtered_attributes: attributes(e.filtered_attributes)?,
                time_unix_nano: e.time_unix_nano,
                value: number(e.as_double, e.as_int),
                span_id: Cow::Owned(hex_id(&e.span_id, 8)?),
                trace_id: Cow::Owned(hex_id(&e.trace_id, 16)?),
            })
        })
        .collect()
}

fn hex_id(text: &str, len: usize) -> Result<Vec<u8>, String> {
    if text.is_empty() {
        return Ok(Vec::new());
    }
    let digit = |c: u8| (c as char).to_digit(16).map(|d| d as u8);
    let bytes = text.as_bytes();
    if bytes.len() != 2 * len {
        return Err(format!("invalid trace or span ID {text:?}"));
    }
    bytes
        .chunks_exact(2)
        .map(|pair| Some(digit(pair[0])? << 4 | digit(pair[1])?))
        .collect::<Option<Vec<u8>>>()
        .ok_or_else(|| format!("invalid trace or span ID {text:?}"))
}

fn attributes(list: Vec<JKeyValue>) -> Result<Vec<KeyValue<'static>>, String> {
    list.into_iter().map(|kv| key_value(kv, 0)).collect()
}

fn key_value(kv: JKeyValue, depth: usize) -> Result<KeyValue<'static>, String> {
    Ok(KeyValue {
        key: Cow::Owned(kv.key),
        value: any_value(kv.value, depth)?,
    })
}

fn any_value(v: JAnyValue, depth: usize) -> Result<AnyValue<'static>, String> {
    if depth >= MAX_VALUE_DEPTH {
        return Err("attribute value nested too deeply".to_owned());
    }
    Ok(if let Some(s) = v.string_value {
        AnyValue::String(Cow::Owned(s))
    } else if let Some(b) = v.bool_value {
        AnyValue::Bool(b)
    } else if let Some(i) = v.int_value {
        AnyValue::Int(i)
    } else if let Some(d) = v.double_value {
        AnyValue::Double(d)
    } else if let Some(a) = v.array_value {
        AnyValue::Array(
            a.values
                .into_iter()
                .map(|v| any_value(v, depth + 1))
                .collect::<Result<_, _>>()?,
        )
    } else if let Some(l) = v.kvlist_value {
        AnyValue::KvList(
            l.values
                .into_iter()
                .map(|kv| key_value(kv, depth + 1))
                .collect::<Result<_, _>>()?,
        )
    } else if let Some(b) = v.bytes_value {
        AnyValue::Bytes(Cow::Owned(
            base64_decode(&b).ok_or_else(|| format!("invalid base64 bytes value {b:?}"))?,
        ))
    } else {
        AnyValue::Empty
    })
}

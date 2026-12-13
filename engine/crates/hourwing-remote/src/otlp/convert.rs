//! OTLP to Prometheus series, following Prometheus 3's `prometheusremotewrite` translator with
//! its default settings: escaped names with suffixes, `job` and `instance` from the service
//! attributes, `target_info` for the other resource attributes, classic histograms for
//! explicit buckets and native histograms for exponential ones. Delta temporality is rejected.
//!
//! Where Prometheus fails a whole request over one metric, this converter rejects only that
//! metric's data points and reports them, as OTLP's partial success allows.

use std::borrow::Cow;
use std::cmp::Ordering;
use std::collections::HashSet;

use super::names::{label_name, metric_name, unit_name, MetricType};
use super::{
    go_float, Data, ExponentialPoint, HistogramPoint, KeyValue, Metric, Number, NumberPoint,
    Request, SummaryPoint, FLAG_NO_RECORDED_VALUE, TEMPORALITY_CUMULATIVE, TEMPORALITY_DELTA,
};
use crate::histogram::{self, Histogram, HistogramCounts, ResetHint, Span, STALE_NAN_BITS};
use crate::{append_labels, append_sample, put_varint, Sample};

/// Prometheus' limit on the characters in an exemplar's labels.
pub(crate) const MAX_EXEMPLAR_RUNES: usize = 128;
/// `target_info` repeats every half of the default five-minute lookback.
const TARGET_INFO_INTERVAL_NS: u64 = 150_000_000_000;
/// The most `target_info` samples one resource adds, 60 hours at the interval above.
const MAX_TARGET_INFO_SAMPLES: u64 = 1440;
const IDENTIFYING: [&str; 3] = ["service.namespace", "service.name", "service.instance.id"];

/// The limits of the series store, checked per data point so that one bad point does not
/// fail the request.
#[derive(Clone, Copy, Debug)]
pub struct SeriesLimits {
    pub max_labels: usize,
    pub max_name_bytes: usize,
    pub max_value_bytes: usize,
}

/// What a conversion wrote and rejected.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Conversion {
    pub points: u64,
    pub rejected_points: u64,
    pub series: u64,
    pub samples: u64,
    pub exemplars: u64,
    /// The first problem, for `partial_success.error_message`.
    pub first_problem: String,
    pub problems: u64,
}

impl Conversion {
    /// `partial_success.error_message`: empty when nothing was rejected or noteworthy.
    pub fn message(&self) -> String {
        match self.problems {
            0 => String::new(),
            1 => self.first_problem.clone(),
            n => format!("{} (and {} more)", self.first_problem, n - 1),
        }
    }
}

type Labels = Vec<(String, String)>;

struct PromExemplar {
    labels: Labels,
    value: f64,
    timestamp: i64,
}

fn compare_exemplars(a: &PromExemplar, b: &PromExemplar) -> Ordering {
    a.timestamp
        .cmp(&b.timestamp)
        .then_with(|| a.value.total_cmp(&b.value))
        .then_with(|| a.labels.cmp(&b.labels))
}

enum Value {
    Float(f64),
    Histogram(Box<Histogram>),
}

struct Series {
    labels: Labels,
    points: Vec<(i64, Value)>,
    exemplars: Vec<PromExemplar>,
}

#[derive(Clone, PartialEq, Eq, Hash)]
struct Family {
    name: String,
    kind: u64,
    help: String,
    unit: String,
}

struct Writer<'e, E> {
    buf: Vec<u8>,
    metadata: Vec<u8>,
    chunk_bytes: usize,
    limits: SeriesLimits,
    emit: &'e mut dyn FnMut(&[u8]) -> Result<(), E>,
    families: HashSet<Family>,
    target_info: HashSet<(Labels, i64)>,
    stats: Conversion,
}

impl<E> Writer<'_, E> {
    fn problem(&mut self, rejected: u64, message: String) {
        self.stats.rejected_points += rejected;
        self.stats.problems += 1;
        if self.stats.first_problem.is_empty() {
            self.stats.first_problem = message;
        }
    }

    fn check(&self, labels: &Labels) -> Result<(), String> {
        if labels.len() > self.limits.max_labels {
            return Err(format!(
                "series has {} labels, limit {}",
                labels.len(),
                self.limits.max_labels
            ));
        }
        for (name, value) in labels {
            if name.len() > self.limits.max_name_bytes {
                return Err(format!(
                    "label name longer than {} bytes",
                    self.limits.max_name_bytes
                ));
            }
            if value.len() > self.limits.max_value_bytes {
                return Err(format!(
                    "value of label {name:?} longer than {} bytes",
                    self.limits.max_value_bytes
                ));
            }
        }
        Ok(())
    }

    /// Writes all series of one data point, or rejects the point.
    fn point(
        &mut self,
        metric: &str,
        family: &Family,
        series: Result<Vec<Series>, String>,
    ) -> Result<(), E> {
        let checked = series.and_then(|list| {
            for s in &list {
                self.check(&s.labels)?;
            }
            Ok(list)
        });
        match checked {
            Ok(list) => {
                if !list.is_empty() && self.families.insert(family.clone()) {
                    encode_family(&mut self.metadata, family);
                }
                for s in list {
                    self.write(&s)?;
                }
                Ok(())
            }
            Err(error) => {
                self.problem(1, format!("metric {metric:?}: {error}"));
                Ok(())
            }
        }
    }

    fn write(&mut self, s: &Series) -> Result<(), E> {
        let mut body = Vec::with_capacity(64 * s.labels.len() + 24 * s.points.len());
        append_labels(&mut body, &s.labels);
        for (timestamp, value) in &s.points {
            match value {
                Value::Float(value) => append_sample(
                    &mut body,
                    &Sample {
                        value: *value,
                        timestamp: *timestamp,
                    },
                ),
                Value::Histogram(h) => {
                    body.push(0x22);
                    put_varint(&mut body, histogram::sample_len(*timestamp, h) as u64);
                    histogram::encode_sample(*timestamp, h, &mut body);
                }
            }
        }
        for e in &s.exemplars {
            let mut exemplar = Vec::new();
            append_labels(&mut exemplar, &e.labels);
            exemplar.push(0x11);
            exemplar.extend_from_slice(&e.value.to_le_bytes());
            exemplar.push(0x18);
            put_varint(&mut exemplar, e.timestamp as u64);
            body.push(0x1a);
            put_varint(&mut body, exemplar.len() as u64);
            body.extend_from_slice(&exemplar);
        }
        self.buf.push(0x0a);
        put_varint(&mut self.buf, body.len() as u64);
        self.buf.extend_from_slice(&body);
        self.stats.series += 1;
        self.stats.samples += s.points.len() as u64;
        self.stats.exemplars += s.exemplars.len() as u64;
        if self.buf.len() + self.metadata.len() >= self.chunk_bytes {
            self.flush()?;
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<(), E> {
        if self.buf.is_empty() && self.metadata.is_empty() {
            return Ok(());
        }
        self.buf.append(&mut self.metadata);
        (self.emit)(&self.buf)?;
        self.buf.clear();
        Ok(())
    }
}

/// `MetricMetadata { MetricType type = 1; string metric_family_name = 2; string help = 4;
/// string unit = 5; }` as field 3 of the `WriteRequest`.
fn encode_family(out: &mut Vec<u8>, family: &Family) {
    let mut body = Vec::new();
    if family.kind != 0 {
        body.push(0x08);
        put_varint(&mut body, family.kind);
    }
    for (key, text) in [
        (0x12, &family.name),
        (0x22, &family.help),
        (0x2a, &family.unit),
    ] {
        if !text.is_empty() {
            body.push(key);
            put_varint(&mut body, text.len() as u64);
            body.extend_from_slice(text.as_bytes());
        }
    }
    out.push(0x1a);
    put_varint(out, body.len() as u64);
    out.extend_from_slice(&body);
}

/// Converts `request` into Remote Write 1.0 `WriteRequest`s of about `chunk_bytes` each and
/// passes each to `emit`, which may refuse it. Each chunk carries the metadata of the metric
/// families that first appear in it.
pub fn convert<E>(
    request: &Request<'_>,
    limits: SeriesLimits,
    chunk_bytes: usize,
    emit: &mut dyn FnMut(&[u8]) -> Result<(), E>,
) -> Result<Conversion, E> {
    let mut w = Writer {
        buf: Vec::new(),
        metadata: Vec::new(),
        chunk_bytes,
        limits,
        emit,
        families: HashSet::new(),
        target_info: HashSet::new(),
        stats: Conversion::default(),
    };
    for rm in &request.resource_metrics {
        let resource = ResourceLabels::new(&rm.resource);
        let (mut earliest, mut latest) = (u64::MAX, 0);
        for sm in &rm.scope_metrics {
            for metric in &sm.metrics {
                for time in point_times(&metric.data) {
                    earliest = earliest.min(time);
                    latest = latest.max(time);
                }
                convert_metric(metric, &resource, &mut w)?;
            }
        }
        if earliest != u64::MAX {
            target_info(&rm.resource, &resource, earliest, latest, &mut w)?;
        }
    }
    w.flush()?;
    Ok(w.stats)
}

fn point_times<'a>(data: &'a Data<'_>) -> Box<dyn Iterator<Item = u64> + 'a> {
    match data {
        Data::Empty => Box::new(std::iter::empty()),
        Data::Gauge(points) | Data::Sum { points, .. } => {
            Box::new(points.iter().map(|p| p.time_unix_nano))
        }
        Data::Histogram { points, .. } => Box::new(points.iter().map(|p| p.time_unix_nano)),
        Data::ExponentialHistogram { points, .. } => {
            Box::new(points.iter().map(|p| p.time_unix_nano))
        }
        Data::Summary(points) => Box::new(points.iter().map(|p| p.time_unix_nano)),
    }
}

/// `job` and `instance` from the resource, as Prometheus derives them.
struct ResourceLabels {
    job: Option<String>,
    instance: Option<String>,
}

impl ResourceLabels {
    fn new(attributes: &[KeyValue<'_>]) -> Self {
        let get = |key: &str| {
            attributes
                .iter()
                .find(|kv| kv.key == key)
                .map(|kv| kv.value.as_string().into_owned())
        };
        let job = get("service.name").map(|name| match get("service.namespace") {
            Some(namespace) => format!("{namespace}/{name}"),
            None => name,
        });
        Self {
            job: job.filter(|j| !j.is_empty()),
            instance: get("service.instance.id").filter(|i| !i.is_empty()),
        }
    }
}

/// The labels of a data point before its metric name: attributes with sanitized names, values
/// of colliding names joined with `;` in the order of the original names, then `job` and
/// `instance`. Empty values drop their labels.
fn base_labels(
    attributes: &[KeyValue<'_>],
    ignore: &[&str],
    resource: &ResourceLabels,
) -> Result<Labels, String> {
    let mut sorted: Vec<(&str, Cow<'_, str>)> = attributes
        .iter()
        .filter(|kv| !ignore.contains(&kv.key.as_ref()))
        .map(|kv| (kv.key.as_ref(), kv.value.as_string()))
        .collect();
    sorted.sort_by(|a, b| a.0.cmp(b.0));
    // (name, value, overwrite)
    let mut ops: Vec<(String, String, bool)> = Vec::with_capacity(sorted.len() + 2);
    for (key, value) in sorted {
        ops.push((label_name(key)?, value.into_owned(), false));
    }
    if let Some(job) = &resource.job {
        ops.push(("job".to_owned(), job.clone(), true));
    }
    if let Some(instance) = &resource.instance {
        ops.push(("instance".to_owned(), instance.clone(), true));
    }
    // A stable sort keeps the operations on one label in the order in which they apply.
    ops.sort_by(|a, b| a.0.cmp(&b.0));
    let mut labels = Labels::with_capacity(ops.len() + 2);
    let mut ops = ops.into_iter().peekable();
    while let Some((name, first, _)) = ops.next() {
        let mut value = first;
        while let Some((_, next, overwrite)) = ops.next_if(|op| op.0 == name) {
            if overwrite || value.is_empty() {
                value = next;
            } else {
                value.push(';');
                value.push_str(&next);
            }
        }
        if !value.is_empty() {
            labels.push((name, value));
        }
    }
    Ok(labels)
}

fn set(labels: &mut Labels, name: &str, value: String) {
    match labels.binary_search_by(|(n, _)| n.as_str().cmp(name)) {
        Ok(i) => labels[i].1 = value,
        Err(i) => labels.insert(i, (name.to_owned(), value)),
    }
}

fn with(labels: &Labels, extra: &[(&str, String)]) -> Labels {
    let mut out = labels.clone();
    for (name, value) in extra {
        set(&mut out, name, value.clone());
    }
    out
}

fn millis(nanos: u64) -> i64 {
    nanos as i64 / 1_000_000
}

fn stale(flags: u32) -> bool {
    flags & FLAG_NO_RECORDED_VALUE != 0
}

fn stale_or(flags: u32, value: f64) -> f64 {
    if stale(flags) {
        f64::from_bits(STALE_NAN_BITS)
    } else {
        value
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// Exemplars as Prometheus converts them: `trace_id` and `span_id` from the trace context,
/// the filtered attributes only while all labels stay within 128 characters, labels sorted.
/// An exemplar without a value is dropped, and so is an attribute without a key, which cannot
/// name a label.
fn exemplars(list: &[super::Exemplar<'_>]) -> Vec<PromExemplar> {
    let mut out = Vec::with_capacity(list.len());
    for e in list {
        let value = match e.value {
            Number::Int(i) => i as f64,
            Number::Double(d) => d,
            Number::Unset => continue,
        };
        let mut labels = Labels::new();
        let mut runes = 0;
        let has_trace = e.trace_id.iter().any(|&b| b != 0);
        let has_span = e.span_id.iter().any(|&b| b != 0);
        for (present, name, id) in [
            (has_trace, "trace_id", &e.trace_id),
            (has_span, "span_id", &e.span_id),
        ] {
            if present {
                let value = hex(id);
                runes += name.len() + value.len();
                labels.push((name.to_owned(), value));
            }
        }
        let attributes: Vec<(&str, Cow<'_, str>)> = e
            .filtered_attributes
            .iter()
            .filter(|kv| !(has_trace && kv.key == "trace_id" || has_span && kv.key == "span_id"))
            .map(|kv| (kv.key.as_ref(), kv.value.as_string()))
            .collect();
        runes += attributes
            .iter()
            .map(|(k, v)| k.chars().count() + v.chars().count())
            .sum::<usize>();
        if runes <= MAX_EXEMPLAR_RUNES {
            labels.extend(
                attributes
                    .into_iter()
                    .filter(|(k, _)| !k.is_empty())
                    .map(|(k, v)| (k.to_owned(), v.into_owned())),
            );
        }
        labels.sort_by(|a, b| a.0.cmp(&b.0));
        out.push(PromExemplar {
            labels,
            value,
            timestamp: millis(e.time_unix_nano),
        });
    }
    out
}

fn convert_metric<E>(
    metric: &Metric<'_>,
    resource: &ResourceLabels,
    w: &mut Writer<'_, E>,
) -> Result<(), E> {
    let points = metric.data.point_count() as u64;
    w.stats.points += points;
    let name = metric.name.as_ref();
    let (kind, prom_kind, temporality) = match &metric.data {
        Data::Empty => {
            w.problem(0, format!("metric {name:?} has no data and is dropped"));
            return Ok(());
        }
        Data::Gauge(_) => (MetricType::Gauge, 2, None),
        Data::Sum {
            monotonic: true,
            temporality,
            ..
        } => (MetricType::MonotonicCounter, 1, Some(*temporality)),
        Data::Sum { temporality, .. } => (MetricType::NonMonotonicCounter, 2, Some(*temporality)),
        Data::Histogram { temporality, .. } => (MetricType::Histogram, 3, Some(*temporality)),
        Data::ExponentialHistogram { temporality, .. } => {
            (MetricType::ExponentialHistogram, 3, Some(*temporality))
        }
        Data::Summary(_) => (MetricType::Summary, 5, None),
    };
    if points == 0 {
        return Ok(());
    }
    match temporality {
        Some(TEMPORALITY_CUMULATIVE) | None => {}
        Some(TEMPORALITY_DELTA) => {
            w.problem(
                points,
                format!(
                    "metric {name:?} has delta temporality, which is not supported: \
                     convert it to cumulative, for example with the deltatocumulative processor"
                ),
            );
            return Ok(());
        }
        Some(_) => {
            w.problem(
                points,
                format!("invalid temporality and type combination for metric {name:?}"),
            );
            return Ok(());
        }
    }
    let family = match metric_name(name, &metric.unit, kind) {
        Ok(family) => Family {
            name: family,
            kind: prom_kind,
            help: metric.description.to_string(),
            unit: unit_name(&metric.unit),
        },
        Err(error) => {
            w.problem(points, error);
            return Ok(());
        }
    };
    match &metric.data {
        Data::Gauge(points) => {
            for p in points {
                let series = number_series(p, &family.name, resource, false);
                w.point(name, &family, series)?;
            }
        }
        Data::Sum { points, .. } => {
            for p in points {
                let series = number_series(p, &family.name, resource, true);
                w.point(name, &family, series)?;
            }
        }
        Data::Histogram { points, .. } => {
            for p in points {
                let series = histogram_series(p, &family.name, resource, w);
                w.point(name, &family, series)?;
            }
        }
        Data::ExponentialHistogram { points, .. } => {
            for p in points {
                let series = exponential_series(p, &family.name, resource);
                w.point(name, &family, series)?;
            }
        }
        Data::Summary(points) => {
            for p in points {
                let series = summary_series(p, &family.name, resource);
                w.point(name, &family, series)?;
            }
        }
        Data::Empty => {}
    }
    Ok(())
}

fn number_series(
    p: &NumberPoint<'_>,
    family: &str,
    resource: &ResourceLabels,
    with_exemplars: bool,
) -> Result<Vec<Series>, String> {
    let mut labels = base_labels(&p.attributes, &["__name__"], resource)?;
    set(&mut labels, "__name__", family.to_owned());
    let value = match p.value {
        Number::Int(i) => i as f64,
        Number::Double(d) => d,
        Number::Unset => 0.0,
    };
    let mut exemplars = if with_exemplars {
        exemplars(&p.exemplars)
    } else {
        Vec::new()
    };
    exemplars.sort_by(compare_exemplars);
    Ok(vec![Series {
        labels,
        points: vec![(
            millis(p.time_unix_nano),
            Value::Float(stale_or(p.flags, value)),
        )],
        exemplars,
    }])
}

/// `_sum` when set, `_count`, then a cumulative `_bucket` per bound and `le="+Inf"` from the
/// count. As in Prometheus, exemplars are taken in the order received, which SDKs keep by
/// bucket: each goes to the first bucket from the current one up whose bound is at least its
/// value.
fn histogram_series<E>(
    p: &HistogramPoint<'_>,
    family: &str,
    resource: &ResourceLabels,
    w: &mut Writer<'_, E>,
) -> Result<Vec<Series>, String> {
    let base = base_labels(&p.attributes, &["__name__"], resource)?;
    let time = millis(p.time_unix_nano);
    let float = |value: f64| vec![(time, Value::Float(stale_or(p.flags, value)))];
    let mut out = Vec::with_capacity(p.explicit_bounds.len() + 3);
    if let Some(sum) = p.sum {
        out.push(Series {
            labels: with(&base, &[("__name__", format!("{family}_sum"))]),
            points: float(sum),
            exemplars: Vec::new(),
        });
    }
    out.push(Series {
        labels: with(&base, &[("__name__", format!("{family}_count"))]),
        points: float(p.count as f64),
        exemplars: Vec::new(),
    });
    let bucket = format!("{family}_bucket");
    let mut pending = exemplars(&p.exemplars).into_iter().peekable();
    let mut cumulative = 0u64;
    let mut infinite_bound = false;
    for (&bound, &count) in p.explicit_bounds.iter().zip(&p.bucket_counts) {
        cumulative = cumulative.wrapping_add(count);
        if bound == f64::INFINITY {
            infinite_bound = true;
            continue;
        }
        let mut exemplars = Vec::new();
        // A NaN value is not above any bound, as in Prometheus.
        while let Some(e) =
            pending.next_if(|e| e.value.partial_cmp(&bound) != Some(Ordering::Greater))
        {
            exemplars.push(e);
        }
        exemplars.sort_by(compare_exemplars);
        out.push(Series {
            labels: with(
                &base,
                &[("__name__", bucket.clone()), ("le", go_float(bound))],
            ),
            points: float(cumulative as f64),
            exemplars,
        });
    }
    if infinite_bound {
        w.problem(
            0,
            "histogram data point has an explicit +Inf bound, le=\"+Inf\" is taken from count"
                .to_owned(),
        );
    }
    let mut rest: Vec<PromExemplar> = pending.collect();
    rest.sort_by(compare_exemplars);
    out.push(Series {
        labels: with(&base, &[("__name__", bucket), ("le", "+Inf".to_owned())]),
        points: float(p.count as f64),
        exemplars: rest,
    });
    Ok(out)
}

/// A native histogram with the point's scale, reduced to 8 when finer, and Prometheus' bucket
/// indexes, which are one above OpenTelemetry's.
fn exponential_series(
    p: &ExponentialPoint<'_>,
    family: &str,
    resource: &ResourceLabels,
) -> Result<Vec<Series>, String> {
    if p.scale < -4 {
        return Err(format!(
            "cannot convert exponential to native histogram: scale must be >= -4, was {}",
            p.scale
        ));
    }
    let no_value = stale(p.flags);
    let Some(sum) = p.sum.or(no_value.then_some(0.0)) else {
        return Err("exponential histogram data point has no sum set and is dropped".to_owned());
    };
    let scale_down = (p.scale - 8).max(0);
    let (positive_spans, positive_deltas) =
        buckets_layout(&p.positive.bucket_counts, p.positive.offset, scale_down);
    let (negative_spans, negative_deltas) =
        buckets_layout(&p.negative.bucket_counts, p.negative.offset, scale_down);
    let (sum, count) = if no_value {
        (f64::from_bits(STALE_NAN_BITS), STALE_NAN_BITS)
    } else {
        (sum, p.count)
    };
    let histogram = Histogram {
        schema: p.scale.min(8),
        zero_threshold: p.zero_threshold,
        sum,
        reset_hint: ResetHint::Unknown,
        positive_spans,
        negative_spans,
        custom_values: Vec::new(),
        counts: HistogramCounts::Integer {
            count,
            zero_count: p.zero_count,
            positive_deltas,
            negative_deltas,
        },
    };
    histogram.validate().map_err(|e| e.0.to_owned())?;
    let mut labels = base_labels(&p.attributes, &["__name__"], resource)?;
    set(&mut labels, "__name__", family.to_owned());
    let mut exemplars = exemplars(&p.exemplars);
    exemplars.sort_by(compare_exemplars);
    Ok(vec![Series {
        labels,
        points: vec![(
            millis(p.time_unix_nano),
            Value::Histogram(Box::new(histogram)),
        )],
        exemplars,
    }])
}

/// Prometheus' `convertBucketsLayout`: merges `2^scale_down` buckets into one, skips empty
/// buckets and starts a new span after a gap of more than two buckets.
fn buckets_layout(counts: &[u64], offset: i32, scale_down: i32) -> (Vec<Span>, Vec<i64>) {
    if counts.is_empty() {
        return (Vec::new(), Vec::new());
    }
    // Go fills with the sign bit when a shift is as wide as the value or wider.
    let shr = |value: i32| -> i32 {
        u32::try_from(scale_down)
            .ok()
            .and_then(|s| value.checked_shr(s))
            .unwrap_or(if value < 0 { -1 } else { 0 })
    };
    let mut spans = vec![Span {
        offset: shr(offset).wrapping_add(1),
        length: 0,
    }];
    let mut deltas = Vec::new();
    let mut previous = 0i64;
    let mut bucket = shr(offset).wrapping_add(1);
    let mut last = bucket.wrapping_sub(1);
    let mut count = 0i64;
    let mut append = |bucket: i32, count: i64, spans: &mut Vec<Span>, last: &mut i32| {
        let gap = bucket.wrapping_sub(*last).wrapping_sub(1);
        let mut delta = |count: i64, spans: &mut Vec<Span>| {
            spans.last_mut().expect("span").length += 1;
            deltas.push(count.wrapping_sub(previous));
            previous = count;
        };
        if gap > 2 {
            spans.push(Span {
                offset: gap,
                length: 0,
            });
        } else {
            for _ in 0..gap.max(0) {
                delta(0, spans);
            }
        }
        delta(count, spans);
        *last = bucket;
    };
    for (i, &n) in counts.iter().enumerate() {
        let next = shr((i as i32).wrapping_add(offset)).wrapping_add(1);
        if next == bucket {
            count = count.wrapping_add(n as i64);
            continue;
        }
        if count != 0 {
            append(bucket, count, &mut spans, &mut last);
        }
        count = n as i64;
        bucket = next;
    }
    append(bucket, count, &mut spans, &mut last);
    (spans, deltas)
}

fn summary_series(
    p: &SummaryPoint<'_>,
    family: &str,
    resource: &ResourceLabels,
) -> Result<Vec<Series>, String> {
    let base = base_labels(&p.attributes, &["__name__"], resource)?;
    let time = millis(p.time_unix_nano);
    let float = |value: f64| vec![(time, Value::Float(stale_or(p.flags, value)))];
    let mut out = vec![
        Series {
            labels: with(&base, &[("__name__", format!("{family}_sum"))]),
            points: float(p.sum),
            exemplars: Vec::new(),
        },
        Series {
            labels: with(&base, &[("__name__", format!("{family}_count"))]),
            points: float(p.count as f64),
            exemplars: Vec::new(),
        },
    ];
    for &(quantile, value) in &p.quantile_values {
        out.push(Series {
            labels: with(
                &base,
                &[
                    ("__name__", family.to_owned()),
                    ("quantile", go_float(quantile)),
                ],
            ),
            points: float(value),
            exemplars: Vec::new(),
        });
    }
    Ok(out)
}

/// `target_info` carries the resource attributes other than the service identity, with value 1
/// from the earliest to the latest data point of the resource.
fn target_info<E>(
    attributes: &[KeyValue<'_>],
    resource: &ResourceLabels,
    earliest: u64,
    latest: u64,
    w: &mut Writer<'_, E>,
) -> Result<(), E> {
    let identifying = IDENTIFYING
        .iter()
        .filter(|key| attributes.iter().any(|kv| kv.key == **key))
        .count();
    if attributes.len() <= identifying {
        return Ok(());
    }
    let labels = match base_labels(attributes, &IDENTIFYING, resource) {
        Ok(mut labels) => {
            set(&mut labels, "__name__", "target_info".to_owned());
            labels
        }
        Err(error) => {
            w.problem(0, format!("target_info: {error}"));
            return Ok(());
        }
    };
    if !labels.iter().any(|(n, _)| n == "job" || n == "instance") {
        return Ok(());
    }
    if let Err(error) = w.check(&labels) {
        w.problem(0, format!("target_info: {error}"));
        return Ok(());
    }
    let span = (latest - earliest) / TARGET_INFO_INTERVAL_NS;
    let mut time = if span >= MAX_TARGET_INFO_SAMPLES {
        w.problem(
            0,
            "target_info covers only the last 60 hours of the request's data points".to_owned(),
        );
        latest - (MAX_TARGET_INFO_SAMPLES - 1) * TARGET_INFO_INTERVAL_NS
    } else {
        earliest
    };
    let mut points = Vec::new();
    let mut add = |time: u64, points: &mut Vec<(i64, Value)>| {
        let millis = millis(time);
        if w.target_info.insert((labels.clone(), millis)) {
            points.push((millis, Value::Float(1.0)));
        }
    };
    while time < latest {
        add(time, &mut points);
        time = time.saturating_add(TARGET_INFO_INTERVAL_NS);
    }
    add(latest, &mut points);
    if points.is_empty() {
        return Ok(());
    }
    let family = Family {
        name: "target_info".to_owned(),
        kind: 2,
        help: "Target metadata".to_owned(),
        unit: String::new(),
    };
    if w.families.insert(family.clone()) {
        encode_family(&mut w.metadata, &family);
    }
    w.write(&Series {
        labels,
        points,
        exemplars: Vec::new(),
    })
}

#[cfg(test)]
mod tests;

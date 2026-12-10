//! Sample-type dispatch shared by PromQL operators and functions.
use crate::annotations::{general, metric_name, metric_suffix, AnnotationSink};
use crate::{Error, InstantSample, Labels, Result, SampleValue, STALE_NAN};
use hourwing_remote::histogram::{Histogram, ResetHint};
use std::collections::BTreeMap;
use std::fmt::Write;
use std::sync::Arc;

pub(crate) mod arithmetic;
pub(crate) mod classic;
pub(crate) use arithmetic::{coarsen, combine, empty_like, equal, reset, scaled, trimmed};

pub(crate) struct HistogramGroups {
    pub(crate) native: Vec<InstantSample>,
    pub(crate) classic: BTreeMap<Labels, Vec<(f64, f64)>>,
}

pub(crate) fn group_buckets(
    vector: Vec<InstantSample>,
    annotations: &mut AnnotationSink<'_>,
) -> HistogramGroups {
    let mut classic: BTreeMap<Labels, Vec<(f64, f64)>> = BTreeMap::new();
    let mut native = Vec::new();
    for mut sample in vector {
        let SampleValue::Float(value) = sample.value else {
            native.push(sample);
            continue;
        };
        let label = sample.labels.remove("le");
        let raw = label.as_deref().unwrap_or_default();
        match raw.parse::<f64>().ok().filter(|bound| !bound.is_nan()) {
            Some(bound) => classic
                .entry(sample.labels)
                .or_default()
                .push((bound, value)),
            None => {
                let suffix = metric_suffix(metric_name(&sample.labels));
                annotations.warning(format_args!(
                    "bucket label \"le\" is missing or has a malformed value of {raw:?}{suffix}"
                ));
            }
        }
    }
    native.retain(|sample| {
        if classic.remove(&sample.labels).is_none() {
            return true;
        }
        let suffix = metric_suffix(metric_name(&sample.labels));
        annotations.warning(format_args!(
            "vector contains a mix of classic and native histograms{suffix}"
        ));
        false
    });
    HistogramGroups { native, classic }
}

pub(crate) fn layout_error() -> Error {
    Error::new("histogram bucket layout cannot be represented")
}

pub(crate) fn aggregate<'a>(
    values: impl Iterator<Item = (&'a str, &'a Histogram)> + Clone,
    len: usize,
    average: bool,
    annotations: &mut AnnotationSink<'_>,
) -> Result<Option<Histogram>> {
    let Some((_, first)) = values.clone().next() else {
        return Ok(None);
    };
    let mut reconciled = false;
    let mut reset = false;
    let mut no_reset = false;
    for (metric, hist) in values.clone() {
        if hist.uses_custom_buckets() != first.uses_custom_buckets() {
            annotations.mixed_schemas(metric);
            return Ok(None);
        }
        reconciled |= hist.custom_values != first.custom_values;
        reset |= hist.reset_hint == ResetHint::Yes;
        no_reset |= hist.reset_hint == ResetHint::No;
    }
    if reset && no_reset {
        annotations.reset_collision("aggregation");
    }
    if reconciled {
        annotations.reconciled("aggregation");
    }
    arithmetic::aggregate(values.map(|(_, h)| h), len, average)
        .map(Some)
        .ok_or_else(layout_error)
}

pub(crate) fn reset_collision(a: &Histogram, b: &Histogram) -> bool {
    matches!(
        (a.reset_hint, b.reset_hint),
        (ResetHint::Yes, ResetHint::No) | (ResetHint::No, ResetHint::Yes)
    )
}

pub(crate) fn float(value: &SampleValue) -> Option<f64> {
    match value {
        SampleValue::Float(value) => Some(*value),
        SampleValue::Histogram(_) => None,
    }
}

pub(crate) fn native(value: &SampleValue) -> Option<&Histogram> {
    match value {
        SampleValue::Float(_) => None,
        SampleValue::Histogram(histogram) => Some(histogram),
    }
}

/// A storage reset hint describes consecutive raw samples. A subquery may
/// repeat or skip raw samples, so use the sampled buckets for reset detection.
pub(crate) fn clear_subquery_reset_hint(value: &mut SampleValue) {
    if let SampleValue::Histogram(hist) = value {
        if matches!(hist.reset_hint, ResetHint::Yes | ResetHint::No) {
            Arc::make_mut(hist).reset_hint = ResetHint::Unknown;
        }
    }
}

/// Derive a reset hint for the query's statistics path using the preceding
/// visible raw histogram. Keep the original stored value and its buckets.
pub(crate) fn stats_value(value: &SampleValue, previous: Option<&SampleValue>) -> SampleValue {
    if let (SampleValue::Histogram(current), Some(SampleValue::Histogram(previous))) =
        (value, previous)
    {
        if current.reset_hint == ResetHint::Unknown && !previous.is_stale() {
            let mut current_value = current.as_ref().clone();
            current_value.reset_hint = if reset(current, previous) {
                ResetHint::Yes
            } else {
                ResetHint::No
            };
            return SampleValue::Histogram(Arc::new(current_value));
        }
    }
    value.clone()
}

pub(crate) fn is_stale(value: &SampleValue) -> bool {
    match value {
        SampleValue::Float(value) => value.to_bits() == STALE_NAN,
        SampleValue::Histogram(histogram) => histogram.is_stale(),
    }
}

pub(crate) fn map_floats(vector: &mut Vec<InstantSample>, f: impl Fn(f64) -> f64) {
    vector.retain_mut(|sample| {
        let SampleValue::Float(value) = &mut sample.value else {
            return false;
        };
        *value = f(*value);
        sample.drop_name = true;
        true
    });
}

pub(crate) fn negate(value: &SampleValue) -> Result<SampleValue> {
    match value {
        SampleValue::Float(value) => Ok(SampleValue::Float(-value)),
        SampleValue::Histogram(hist) => scaled(hist, -1.0, false)
            .map(|value| SampleValue::Histogram(Arc::new(value)))
            .ok_or_else(layout_error),
    }
}

pub(crate) fn variance(hist: &Histogram) -> f64 {
    let mean = hist.sum / hist.count();
    let sum = crate::aggregate::sum(hist.buckets().into_iter().map(|bucket| {
        let representative = if hist.uses_custom_buckets() {
            (bucket.upper + bucket.lower) / 2.0
        } else if bucket.lower <= 0.0 && bucket.upper >= 0.0 {
            0.0
        } else {
            (bucket.upper * bucket.lower).sqrt().copysign(bucket.upper)
        };
        let delta = representative - mean;
        bucket.count * delta * delta
    }));
    sum / hist.count()
}

pub(crate) fn quantile(
    hist: &Histogram,
    q: f64,
    metric: &str,
    annotations: &mut AnnotationSink<'_>,
) -> f64 {
    let value = hist.quantile(q);
    if hist.sum.is_nan() && hist.count() > 0.0 && (0.0..=1.0).contains(&q) {
        let rank = q * hist.count();
        let mut populated = 0.0;
        let mut selected = None;
        let mut last = None;
        for bucket in hist.buckets() {
            populated += bucket.count;
            if selected.is_none() && populated >= rank {
                selected = Some(bucket);
            }
            last = Some(bucket);
        }
        let selected = selected.or(last);
        // The upstream custom histogram projection returns directly for these
        // outer buckets and therefore does not emit a NaN annotation there.
        let outer_bucket = hist.uses_custom_buckets()
            && selected.is_some_and(|b| {
                b.upper == f64::INFINITY || (b.lower == f64::NEG_INFINITY && b.upper <= 0.0)
            });
        if !outer_bucket && populated < hist.count() {
            let suffix = metric_suffix(metric);
            let detail = if populated < rank {
                "result is NaN"
            } else {
                "result is skewed higher"
            };
            annotations.info(format_args!(
                "input to histogram_quantile has NaN observations, {detail}{suffix}"
            ));
        }
    }
    value
}

pub(crate) fn fraction(
    hist: &Histogram,
    lower: f64,
    upper: f64,
    metric: &str,
    annotations: &mut AnnotationSink<'_>,
) -> f64 {
    if hist.count() == 0.0 || lower.is_nan() || upper.is_nan() {
        return f64::NAN;
    }
    if lower >= upper {
        return 0.0;
    }

    let custom = hist.uses_custom_buckets();
    let positive = hist.positive_spans.iter().any(|span| span.length > 0);
    let negative = hist.negative_spans.iter().any(|span| span.length > 0);
    let mut rank = 0.0;
    let (mut lower_rank, mut upper_rank) = (None, None);
    for mut bucket in hist.buckets() {
        let zero = !custom && bucket.lower <= 0.0 && bucket.upper >= 0.0;
        if (custom && bucket.lower == f64::NEG_INFINITY && bucket.upper > 0.0)
            || (zero && positive && !negative)
        {
            bucket.lower = 0.0;
        }
        if zero && negative && !positive {
            bucket.upper = 0.0;
        }
        for (bound, destination) in [(lower, &mut lower_rank), (upper, &mut upper_rank)] {
            if destination.is_some() {
                continue;
            }
            if bucket.lower >= bound {
                *destination = Some(rank);
            } else if bucket.upper > bound {
                let share = if custom || zero {
                    if bucket.lower == f64::NEG_INFINITY {
                        1.0
                    } else {
                        (bound - bucket.lower) / (bucket.upper - bucket.lower)
                    }
                } else {
                    let lower = bucket.lower.abs().log2();
                    let upper = bucket.upper.abs().log2();
                    let value = bound.abs().log2();
                    if bound > 0.0 {
                        (value - lower) / (upper - lower)
                    } else {
                        1.0 - (value - upper) / (lower - upper)
                    }
                };
                *destination = Some(rank + bucket.count * share);
            }
        }
        rank += bucket.count;
    }
    let count = if hist.sum.is_nan() {
        if rank < hist.count() {
            let suffix = metric_suffix(metric);
            annotations.info(format_args!("input to histogram_fraction has NaN observations, which are excluded from all fractions{suffix}"));
        }
        rank
    } else {
        hist.count()
    };
    let limit = |value: Option<f64>| match value {
        Some(value) if value <= count || value.is_nan() => value,
        _ => count,
    };
    (limit(upper_rank) - limit(lower_rank)) / hist.count()
}

pub(crate) fn format(hist: &Histogram) -> String {
    let mut out = format!(
        "{{count:{}, sum:{}",
        general(hist.count(), None),
        general(hist.sum, None)
    );
    for bucket in hist.buckets() {
        let left = if bucket.lower_inclusive { '[' } else { '(' };
        let right = if bucket.upper_inclusive { ']' } else { ')' };
        write!(
            out,
            ", {left}{},{}{right}:{}",
            general(bucket.lower, None),
            general(bucket.upper, None),
            general(bucket.count, None),
        )
        .unwrap();
    }
    out.push('}');
    out
}

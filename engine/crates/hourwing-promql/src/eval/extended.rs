//! Boundary values for extended selectors, matching Prometheus v3.16.0.
use super::start_time;
use crate::annotations::{metric_name, AnnotationSink};
use crate::histogram;
use crate::parser::RangeModifier;
use crate::{Error, RangeSeries, Result, Sample, SampleValue};
use hourwing_remote::histogram::{Histogram, ResetHint};
use std::sync::Arc;

pub(super) fn check_function(name: &str, modifier: RangeModifier) -> Result<()> {
    if matches!(name, "delta" | "increase" | "rate")
        || modifier == RangeModifier::Anchored && matches!(name, "changes" | "resets")
    {
        return Ok(());
    }
    let (mode, allowed) = match modifier {
        RangeModifier::Anchored => ("anchored", "changes, delta, increase, rate, resets"),
        RangeModifier::Smoothed => ("smoothed", "delta, increase, rate"),
    };
    Err(Error::new(format!(
        "{mode} modifier can only be used with: {allowed} - not with {name}"
    )))
}

pub(super) fn anchored_samples(samples: &[Sample], start: i64) -> &[Sample] {
    let after = samples.partition_point(|sample| sample.timestamp <= start);
    if after == samples.len() {
        &[]
    } else {
        &samples[after.saturating_sub(1)..]
    }
}

fn boundary_indices(
    samples: &[Sample],
    start: i64,
    end: i64,
    smoothed: bool,
) -> Option<(usize, usize)> {
    let last = samples.len().checked_sub(1)?;
    // The final sample is the sentinel when there is no match before it.
    let prefix = &samples[..last];
    let first = prefix
        .partition_point(|p| p.timestamp <= start)
        .saturating_sub(1);
    let last = if smoothed {
        prefix.partition_point(|p| p.timestamp < end)
    } else {
        last
    };
    (samples[last].timestamp > start).then_some((first, last))
}

fn elapsed(end: i64, start: i64) -> f64 {
    (i128::from(end) - i128::from(start)) as f64
}

#[derive(Clone, Copy)]
struct Point {
    time: i64,
    start: i64,
    value: f64,
}

impl Point {
    fn from_sample(p: &Sample) -> Self {
        Self {
            time: p.timestamp,
            start: p.start_timestamp,
            value: histogram::float(&p.value).expect("float sample"),
        }
    }

    fn zero(time: i64) -> Self {
        Self {
            time,
            start: 0,
            value: 0.0,
        }
    }

    fn starts_after(self, time: i64) -> bool {
        self.time > time && start_time::reset_between(time, time, self.start, self.time)
    }

    fn resets_after(self, previous: Self) -> bool {
        start_time::reset_between(previous.start, previous.time, self.start, self.time)
    }
}

fn interpolate(a: Point, b: Point, at: i64, counter: bool) -> f64 {
    let left = if counter && b.value < a.value {
        0.0
    } else {
        a.value
    };
    left + (b.value - left) * elapsed(at, a.time) / elapsed(b.time, a.time)
}

fn left_float(
    samples: &[Sample],
    first: usize,
    at: i64,
    lookback_start: i64,
    smoothed: bool,
    counter: bool,
) -> Point {
    let mut a = Point::from_sample(&samples[first]);
    let mut start = if a.start > at { 0 } else { a.start };
    let value = if a.time == at {
        start = a.start;
        a.value
    } else if a.time > at {
        if !counter || !a.starts_after(lookback_start) {
            a.value
        } else if a.starts_after(at) || !smoothed {
            0.0
        } else {
            interpolate(Point::zero(a.start), a, at, counter)
        }
    } else {
        let mut b = Point::from_sample(&samples[first + 1]);
        if counter && b.starts_after(at) {
            b = Point::zero(b.start);
        } else if counter && b.resets_after(a) {
            a = Point::zero(b.start);
            start = b.start;
        }
        if smoothed {
            interpolate(a, b, at, counter)
        } else {
            a.value
        }
    };
    Point {
        time: at,
        start,
        value,
    }
}

fn right_float(
    samples: &[Sample],
    last: usize,
    at: i64,
    lookback_start: i64,
    smoothed: bool,
    counter: bool,
) -> Point {
    let mut b = Point::from_sample(&samples[last]);
    let mut start = if b.start > at { 0 } else { b.start };
    let value = if b.time <= at {
        b.value
    } else if last == 0 {
        if !counter || !b.starts_after(lookback_start) {
            b.value
        } else if b.starts_after(at) || !smoothed {
            0.0
        } else {
            interpolate(Point::zero(b.start), b, at, counter)
        }
    } else {
        let mut a = Point::from_sample(&samples[last - 1]);
        if counter && b.starts_after(at) {
            b = Point::zero(b.start);
            start = a.start;
        } else if counter && b.resets_after(a) {
            a = Point::zero(b.start);
        }
        if smoothed {
            interpolate(a, b, at, counter)
        } else {
            a.value
        }
    };
    Point {
        time: at,
        start,
        value,
    }
}

fn float_rate(
    series: &RangeSeries,
    first: usize,
    last: usize,
    smoothed: bool,
    counter: bool,
    lookback: i64,
) -> Result<Option<f64>> {
    let samples = &series.samples;
    let start = series.window_start;
    let end = series.window_end;
    let lookback_start = start
        .checked_sub(lookback)
        .ok_or_else(|| Error::new("timestamp overflow"))?;
    let first_sample = Point::from_sample(&samples[first]);
    if smoothed
        && first_sample.time > end
        && (!counter
            || !first_sample.starts_after(lookback_start)
            || first_sample.starts_after(end))
    {
        return Ok(None);
    }
    let left = left_float(samples, first, start, lookback_start, smoothed, counter);
    let right = right_float(samples, last, end, lookback_start, smoothed, counter);
    let mut value = right.value - left.value;
    if counter {
        let mut previous = left;
        let mut correction = 0.0;
        for current in samples[first..=last]
            .iter()
            .filter(|p| start < p.timestamp && p.timestamp < end)
            .map(Point::from_sample)
            .chain(std::iter::once(right))
        {
            if current.value < previous.value || current.resets_after(previous) {
                correction += previous.value;
            }
            previous = current;
        }
        value += correction;
    }
    Ok(Some(value))
}

fn native(sample: &Sample) -> &Histogram {
    histogram::native(&sample.value).expect("histogram sample")
}

fn combine(
    a: &Histogram,
    b: &Histogram,
    subtract: bool,
    annotations: &mut AnnotationSink<'_>,
) -> Result<Histogram> {
    if a.custom_values != b.custom_values {
        annotations.reconciled(if subtract { "subtraction" } else { "addition" });
    }
    let mut result = histogram::combine(a, b, subtract).ok_or_else(histogram::layout_error)?;
    result.reset_hint = match (a.reset_hint, b.reset_hint) {
        (a, b) if a == b => a,
        (ResetHint::Gauge, _) | (_, ResetHint::Gauge) => ResetHint::Gauge,
        _ => ResetHint::Unknown,
    };
    Ok(result)
}

fn interpolate_histogram(
    a: &Sample,
    b: &Sample,
    at: i64,
    counter: bool,
    annotations: &mut AnnotationSink<'_>,
) -> Result<Histogram> {
    let (a_hist, b_hist) = (native(a), native(b));
    if at == a.timestamp {
        return Ok(a_hist.clone());
    }
    if at == b.timestamp {
        return Ok(b_hist.clone());
    }
    let fraction = elapsed(at, a.timestamp) / elapsed(b.timestamp, a.timestamp);
    if counter && histogram::reset(b_hist, a_hist) {
        return histogram::scaled(b_hist, fraction, false).ok_or_else(histogram::layout_error);
    }
    let diff = combine(b_hist, a_hist, true, annotations)?;
    let scaled = histogram::scaled(&diff, fraction, false).ok_or_else(histogram::layout_error)?;
    combine(&scaled, a_hist, false, annotations)
}

fn histogram_rate(
    series: &RangeSeries,
    first: usize,
    last: usize,
    smoothed: bool,
    counter: bool,
    annotations: &mut AnnotationSink<'_>,
) -> Result<Option<Histogram>> {
    let (start, end) = (series.window_start, series.window_end);
    let samples = &series.samples[first..=last];
    if smoothed && samples[0].timestamp > end {
        return Ok(None);
    }
    let metric = metric_name(&series.labels);
    let a = native(&samples[0]);
    let b = native(&samples[samples.len() - 1]);
    for p in samples {
        let h = native(p);
        if h.uses_custom_buckets() != a.uses_custom_buckets() {
            annotations.mixed_schemas(metric);
            return Ok(None);
        }
        if counter && h.reset_hint == ResetHint::Gauge {
            annotations.warning(format_args!(
                "this native histogram metric is not a counter: {metric:?}"
            ));
        }
    }
    let left = if smoothed && samples[0].timestamp < start {
        interpolate_histogram(&samples[0], &samples[1], start, counter, annotations)?
    } else {
        a.clone()
    };
    let last = samples.len() - 1;
    let right = if smoothed && last > 0 && samples[last].timestamp > end {
        interpolate_histogram(
            &samples[last - 1],
            &samples[last],
            end,
            counter,
            annotations,
        )?
    } else {
        b.clone()
    };
    if !counter && (left.reset_hint != ResetHint::Gauge || right.reset_hint != ResetHint::Gauge) {
        annotations.warning(format_args!(
            "this native histogram metric is not a gauge: {metric:?}"
        ));
    }

    let mut result = combine(&right, &left, true, annotations)?;
    if counter && last > 0 {
        let (mut first, mut previous) = (1, &left);
        if smoothed && samples[0].timestamp < start && histogram::reset(native(&samples[1]), a) {
            // Left interpolation already accounts for this reset.
            first += 1;
            previous = native(&samples[1]);
        }
        if first <= last {
            let mut correction: Option<Histogram> = None;
            for current in samples[first..last]
                .iter()
                .map(native)
                .chain(std::iter::once(&right))
            {
                if histogram::reset(current, previous) {
                    correction = Some(match correction {
                        Some(sum) => combine(&sum, previous, false, annotations)?,
                        None => previous.clone(),
                    });
                }
                previous = current;
            }
            if let Some(correction) = correction {
                result = combine(&result, &correction, false, annotations)?;
            }
        }
    }
    result.reset_hint = ResetHint::Gauge;
    Ok(Some(result))
}

pub(super) fn rate(
    series: &RangeSeries,
    name: &str,
    modifier: RangeModifier,
    lookback: i64,
    annotations: &mut AnnotationSink<'_>,
) -> Result<Option<SampleValue>> {
    let samples = &series.samples;
    let Some(sample) = samples.first() else {
        return Ok(None);
    };
    let floats = histogram::float(&sample.value).is_some();
    if samples
        .iter()
        .any(|p| histogram::float(&p.value).is_some() != floats)
    {
        annotations.mixed_samples(metric_name(&series.labels));
        return Ok(None);
    }
    let smoothed = modifier == RangeModifier::Smoothed;
    let Some((first, last)) =
        boundary_indices(samples, series.window_start, series.window_end, smoothed)
    else {
        return Ok(None);
    };
    let counter = name != "delta";
    let seconds = elapsed(series.window_end, series.window_start) / 1000.0;
    if floats {
        return Ok(
            float_rate(series, first, last, smoothed, counter, lookback)?.map(|value| {
                SampleValue::Float(if name == "rate" {
                    value / seconds
                } else {
                    value
                })
            }),
        );
    }
    let Some(result) = histogram_rate(series, first, last, smoothed, counter, annotations)? else {
        return Ok(None);
    };
    let scaled = if name == "rate" {
        histogram::scaled(&result, seconds, true).ok_or_else(histogram::layout_error)?
    } else {
        result
    };
    Ok(Some(SampleValue::Histogram(Arc::new(scaled))))
}

/// `samples` contains non-stale samples in the extended raw read window.
pub(super) fn smooth_sample(
    samples: &[Sample],
    at: i64,
    metric: &str,
    annotations: &mut AnnotationSink<'_>,
) -> Result<Option<Sample>> {
    let Some(first) = samples.first() else {
        return Ok(None);
    };
    let floats = histogram::float(&first.value).is_some();
    if samples
        .iter()
        .any(|p| histogram::float(&p.value).is_some() != floats)
    {
        annotations.mixed_samples(metric);
        return Ok(None);
    }
    let i = samples.partition_point(|sample| sample.timestamp < at);
    let value = match (i.checked_sub(1).map(|i| &samples[i]), samples.get(i)) {
        (_, Some(next)) if next.timestamp == at => next.value.clone(),
        (None, _) => return Ok(None),
        (Some(previous), None) if floats => previous.value.clone(),
        (Some(previous), None) => {
            let mut hist = native(previous).clone();
            hist.reset_hint = ResetHint::Unknown;
            SampleValue::Histogram(Arc::new(hist))
        }
        (Some(previous), Some(next)) if floats => SampleValue::Float(interpolate(
            Point::from_sample(previous),
            Point::from_sample(next),
            at,
            false,
        )),
        (Some(previous), Some(next)) => {
            let (a, b) = (native(previous), native(next));
            if a.uses_custom_buckets() != b.uses_custom_buckets() {
                annotations.mixed_schemas(metric);
                return Ok(None);
            }
            let counter = a.reset_hint != ResetHint::Gauge || b.reset_hint != ResetHint::Gauge;
            SampleValue::Histogram(Arc::new(interpolate_histogram(
                previous,
                next,
                at,
                counter,
                annotations,
            )?))
        }
    };
    Ok(Some(Sample {
        timestamp: at,
        start_timestamp: 0,
        value,
    }))
}

pub(super) fn extend_matrix(
    samples: &mut Vec<Sample>,
    start: i64,
    end: i64,
    modifier: RangeModifier,
) -> Result<()> {
    let (name, smoothed) = match modifier {
        RangeModifier::Anchored => ("anchored", false),
        RangeModifier::Smoothed => ("smoothed", true),
    };
    if samples
        .iter()
        .any(|sample| histogram::native(&sample.value).is_some())
    {
        return Err(Error::new(format!(
            "{name} modifier is not supported with histograms"
        )));
    }
    let Some((first, last)) = boundary_indices(samples, start, end, smoothed) else {
        samples.clear();
        return Ok(());
    };
    // Raw matrix selectors interpolate gauge values. Start timestamps do not participate.
    let left = left_float(samples, first, start, start, smoothed, false);
    let right = right_float(samples, last, end, start, smoothed, false);
    let to_sample = |point: Point| Sample {
        timestamp: point.time,
        start_timestamp: 0,
        value: SampleValue::Float(point.value),
    };
    let lower = samples.partition_point(|p| p.timestamp <= start);
    let upper = samples.partition_point(|p| p.timestamp < end);
    samples.truncate(upper);
    samples.drain(..lower.min(upper));
    samples.insert(0, to_sample(left));
    samples.push(to_sample(right));
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{eval::Evaluator, parser::parse_query, MemorySource, Series};
    use hourwing_remote::histogram::HistogramCounts;

    #[test]
    fn nested_smoothed_selector_reports_its_own_position() {
        let hist = Histogram {
            schema: 0,
            zero_threshold: 0.0,
            sum: 0.0,
            reset_hint: ResetHint::Gauge,
            positive_spans: vec![],
            negative_spans: vec![],
            custom_values: vec![],
            counts: HistogramCounts::Float {
                count: 0.0,
                zero_count: 0.0,
                positive_counts: vec![],
                negative_counts: vec![],
            },
        };
        let source = MemorySource {
            series: vec![Series {
                labels: [("__name__".into(), "mixed".into())].into(),
                samples: vec![
                    Sample {
                        timestamp: 1000,
                        start_timestamp: 0,
                        value: SampleValue::Float(1.0),
                    },
                    Sample {
                        timestamp: 2000,
                        start_timestamp: 0,
                        value: SampleValue::Histogram(Arc::new(hist)),
                    },
                ],
            }],
        };
        let query = "sort(mixed @ 1.5 smoothed)";
        let parsed = parse_query(query).unwrap();
        let mut evaluator = Evaluator::new(&source).with_query_positions(&parsed);
        let result = evaluator.instant(parsed.expr(), 1500).unwrap();
        assert!(result.vector().unwrap().is_empty());
        assert_eq!(
            evaluator.annotations(query).0,
            ["PromQL warning: encountered a mix of histograms and floats for metric name \"mixed\" (1:6)"]
        );
    }
}

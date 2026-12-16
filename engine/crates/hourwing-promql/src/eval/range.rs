use super::{extended, sort_work, start_time, Evaluator};
use crate::aggregate::{average, compensated_add, quantile, sum, variance_over_time};
use crate::annotations::{metric_name, AnnotationSink, Annotations};
use crate::histogram;
use crate::parser::RangeModifier;
use crate::{Error, RangeSeries, Result, Sample, SampleValue, SeriesSource};
use hourwing_remote::histogram::{Histogram, ResetHint};
use std::sync::Arc;

/// The same range kernels serve borrowed selections and materialized subqueries.
pub(crate) struct Window<'a> {
    pub labels: &'a crate::Labels,
    pub samples: &'a [Sample],
    pub window_start: i64,
    pub window_end: i64,
    /// Only set after checking every entering float and adjacent pair.
    pub reset_free_floats: bool,
}

impl<'a> From<&'a RangeSeries> for Window<'a> {
    fn from(series: &'a RangeSeries) -> Self {
        Self {
            labels: &series.labels,
            samples: &series.samples,
            window_start: series.window_start,
            window_end: series.window_end,
            reset_free_floats: false,
        }
    }
}

pub(super) struct RangeCall<'a> {
    pub(super) name: &'a str,
    pub(super) node: usize,
    pub(super) timestamp: i64,
    /// Optional scalar argument and its source position for diagnostics.
    pub(super) scalar_param: Option<(f64, usize)>,
    pub(super) second_scalar_param: Option<f64>,
    pub(super) modifier: Option<RangeModifier>,
    pub(super) position: usize,
}

impl<S: SeriesSource> Evaluator<'_, S> {
    pub(super) fn range_function(
        &mut self,
        series: &Window<'_>,
        call: &RangeCall<'_>,
    ) -> Result<Option<SampleValue>> {
        let RangeCall {
            name,
            node,
            timestamp,
            scalar_param,
            second_scalar_param,
            modifier,
            position,
        } = *call;
        let samples = series.samples;
        let floats = || samples.iter().filter_map(|p| histogram::float(&p.value));
        let has_histograms = || {
            !series.reset_free_floats
                && samples
                    .iter()
                    .any(|p| histogram::native(&p.value).is_some())
        };
        let metric = metric_name(series.labels);
        if matches!(
            name,
            "rate"
                | "increase"
                | "delta"
                | "sum_over_time"
                | "avg_over_time"
                | "deriv"
                | "predict_linear"
                | "integral"
                | "stddev_over_time"
                | "stdvar_over_time"
                | "quantile_over_time"
                | "min_over_time"
                | "max_over_time"
                | "ts_of_min_over_time"
                | "ts_of_max_over_time"
                | "mad_over_time"
        ) && floats().next().is_some()
            && has_histograms()
        {
            let mut annotations = self.annotations.at(position);
            if matches!(
                name,
                "rate" | "increase" | "delta" | "sum_over_time" | "avg_over_time"
            ) {
                annotations.mixed_samples(metric);
                return Ok(None);
            }
            ignored_histograms(&mut annotations, metric);
        }
        let value = match name {
            "rate" | "increase" | "delta" => {
                let mut annotations = self.annotations.at(position);
                let mut overlap = false;
                let result = match modifier {
                    Some(modifier) => {
                        extended::rate(series, name, modifier, self.lookback, &mut annotations)?
                    }
                    None => extrapolated_annotated(
                        series,
                        name != "delta",
                        name == "rate",
                        &mut annotations,
                        &mut overlap,
                    )?,
                };
                if matches!(name, "rate" | "increase")
                    && matches!(&result, Some(SampleValue::Float(_)))
                    && !metric.is_empty()
                    && !["_total", "_sum", "_count", "_bucket"]
                        .iter()
                        .any(|suffix| metric.ends_with(suffix))
                {
                    annotations.info(format_args!("metric might not be a counter, name does not end in _total/_sum/_count/_bucket: {metric:?}"));
                }
                if overlap {
                    self.annotations.start_overlap(
                        node,
                        position,
                        series.labels,
                        series.window_end,
                    );
                }
                return Ok(result);
            }
            "irate" | "idelta" => {
                return instant_rate(
                    samples,
                    name == "irate",
                    metric,
                    &mut self.annotations.at(position),
                )
            }
            "first_over_time" => return Ok(samples.first().map(|p| p.value.clone())),
            "last_over_time" => return Ok(samples.last().map(|p| p.value.clone())),
            "ts_of_first_over_time" => samples.first().map(|p| p.timestamp as f64 / 1_000.0),
            "ts_of_last_over_time" => samples.last().map(|p| p.timestamp as f64 / 1_000.0),
            "count_over_time" => Some(samples.len() as f64),
            "present_over_time" => Some(1.0),
            "changes" | "resets" => {
                let samples = if modifier == Some(RangeModifier::Anchored) {
                    let samples = extended::anchored_samples(samples, series.window_start);
                    if samples.is_empty() {
                        return Ok(None);
                    }
                    samples
                } else {
                    samples
                };
                Some(
                    samples
                        .windows(2)
                        .filter(|pair| changed(&pair[0], &pair[1], name == "resets"))
                        .count() as f64,
                )
            }
            "avg_over_time" | "sum_over_time" => {
                let average_values = name == "avg_over_time";
                if floats().next().is_none() {
                    return Ok(histogram::aggregate(
                        samples
                            .iter()
                            .filter_map(|p| histogram::native(&p.value).map(|h| (metric, h))),
                        samples.len(),
                        average_values,
                        &mut self.annotations.at(position),
                    )?
                    .map(histogram_value));
                }
                Some(if average_values {
                    average(&floats().collect::<Vec<_>>())
                } else {
                    sum(floats())
                })
            }
            "deriv" | "predict_linear" => {
                let mut points = samples
                    .iter()
                    .filter_map(|p| histogram::float(&p.value).map(|value| (p.timestamp, value)));
                let (Some(first), Some(second)) = (points.next(), points.next()) else {
                    return Ok(None);
                };
                let reference_time = scalar_param.map_or(first.0, |_| timestamp);
                let (slope, intercept) =
                    linear_regression([first, second].into_iter().chain(points), reference_time);
                Some(scalar_param.map_or(slope, |(horizon, _)| slope * horizon + intercept))
            }
            "integral" => integral(samples, scalar_param, &mut self.annotations),
            "stddev_over_time" | "stdvar_over_time" => {
                let mut values = floats().peekable();
                values.peek().is_some().then(|| {
                    let variance = variance_over_time(values);
                    if name == "stddev_over_time" {
                        variance.sqrt()
                    } else {
                        variance
                    }
                })
            }
            "quantile_over_time" => {
                let (q, _) = scalar_param.ok_or_else(|| Error::new("missing quantile"))?;
                if floats().next().is_none() {
                    return Ok(None);
                }
                if let Some(value) = crate::aggregate::quantile_out_of_range(q) {
                    self.annotations
                        .at(position)
                        .warning(crate::annotations::invalid_quantile(q));
                    return Ok(Some(SampleValue::Float(value)));
                }
                let mut values: Vec<_> = floats().collect();
                self.charge_work(sort_work(values.len()))?;
                let value = quantile(q, &mut values);
                self.check_deadline()?;
                Some(value)
            }
            "mad_over_time" => {
                let mut values = Vec::new();
                for value in floats() {
                    if value.is_nan() {
                        return Ok(Some(SampleValue::Float(f64::NAN)));
                    }
                    values.push(value);
                }
                if values.is_empty() {
                    return Ok(None);
                }
                let sort_cost = sort_work(values.len());
                self.charge_work(sort_cost)?;
                let median = quantile(0.5, &mut values);
                self.charge_work(sort_cost)?;
                for value in &mut values {
                    *value = (*value - median).abs();
                }
                let mad = quantile(0.5, &mut values);
                self.check_deadline()?;
                Some(mad)
            }
            "min_over_time" | "max_over_time" | "ts_of_min_over_time" | "ts_of_max_over_time" => {
                let minimum = matches!(name, "min_over_time" | "ts_of_min_over_time");
                let return_timestamp =
                    matches!(name, "ts_of_min_over_time" | "ts_of_max_over_time");
                samples
                    .iter()
                    .filter_map(|p| histogram::float(&p.value).map(|value| (p.timestamp, value)))
                    .reduce(|best, current| {
                        let better = if minimum {
                            current.1 < best.1
                        } else {
                            current.1 > best.1
                        };
                        if better || best.1.is_nan() || (return_timestamp && current.1 == best.1) {
                            current
                        } else {
                            best
                        }
                    })
                    .map(|(timestamp, value)| {
                        if return_timestamp {
                            timestamp as f64 / 1_000.0
                        } else {
                            value
                        }
                    })
            }
            "double_exponential_smoothing" => {
                if samples.is_empty() {
                    return Ok(None);
                }
                let sf = smoothing_factor(scalar_param.map(|(value, _)| value), "smoothing", "sf")?;
                let tf = smoothing_factor(second_scalar_param, "trend", "tf")?;
                let mut values = floats();
                let Some(first) = values.next() else {
                    return Ok(None);
                };
                if has_histograms() {
                    ignored_histograms(&mut self.annotations.at(position), metric);
                }
                values
                    .next()
                    .map(|second| double_exponential_smoothing(first, second, values, sf, tf))
            }
            _ => return Err(Error::unsupported(format!("range function {name}"))),
        };
        Ok(value.map(SampleValue::Float))
    }
}

fn ignored_histograms(annotations: &mut AnnotationSink<'_>, metric: &str) {
    annotations.info(format_args!(
        "ignored histograms in a range containing both floats and histograms for metric name {metric:?}"
    ));
}

fn smoothing_factor(factor: Option<f64>, name: &str, symbol: &str) -> Result<f64> {
    let factor = factor.ok_or_else(|| Error::new(format!("missing {name} factor")))?;
    if factor <= 0.0 || factor >= 1.0 {
        let value = if factor.is_finite() {
            format!("{factor:.6}")
        } else {
            crate::aggregate::format_float(factor)
        };
        return Err(Error::new(format!(
            "invalid {name} factor. Expected: 0 < {symbol} < 1, got: {value}"
        )));
    }
    Ok(factor)
}

fn double_exponential_smoothing(
    first: f64,
    second: f64,
    rest: impl Iterator<Item = f64>,
    sf: f64,
    tf: f64,
) -> f64 {
    let mut previous = first;
    let mut trend = second - first;
    let mut smoothed = sf * second + (1.0 - sf) * (first + trend);
    for value in rest {
        trend = tf * (smoothed - previous) + (1.0 - tf) * trend;
        (previous, smoothed) = (smoothed, sf * value + (1.0 - sf) * (smoothed + trend));
    }
    smoothed
}

fn changed(previous: &Sample, current: &Sample, resets: bool) -> bool {
    if resets && start_time::is_reset(previous, current) {
        return true;
    }
    match (&previous.value, &current.value) {
        (SampleValue::Float(a), SampleValue::Float(b)) => {
            if resets {
                b < a
            } else {
                a != b && !(a.is_nan() && b.is_nan())
            }
        }
        (SampleValue::Histogram(a), SampleValue::Histogram(b)) => {
            if resets {
                histogram::reset(b, a)
            } else {
                !histogram::equal(b, a)
            }
        }
        _ => true,
    }
}

fn histogram_value(hist: hourwing_remote::histogram::Histogram) -> SampleValue {
    SampleValue::Histogram(Arc::new(hist))
}

pub fn extrapolated(s: &RangeSeries, counter: bool, rate: bool) -> Option<SampleValue> {
    extrapolated_annotated(
        &Window::from(s),
        counter,
        rate,
        &mut Annotations::default().at(0),
        &mut false,
    )
    .ok()
    .flatten()
}

fn extrapolated_annotated(
    s: &Window<'_>,
    counter: bool,
    rate: bool,
    annotations: &mut AnnotationSink<'_>,
    overlap: &mut bool,
) -> Result<Option<SampleValue>> {
    let metric = metric_name(s.labels);
    let window_start = s.window_start;
    let window_end = s.window_end;
    let samples = s.samples;
    let Some((first, tail)) = samples.split_first() else {
        return Ok(None);
    };
    let last = tail.last().unwrap_or(first);
    let from_start = counter && start_time::inside_window(first, window_start);
    let interval = seconds_between(last.timestamp, first.timestamp);
    if !from_start && interval == 0.0 {
        return Ok(None);
    }
    let average = if tail.is_empty() {
        0.0
    } else {
        interval / tail.len() as f64
    };
    let threshold = average * 1.1;
    let mut to_start = seconds_between(first.timestamp, window_start);
    let mut to_end = seconds_between(window_end, last.timestamp);
    if to_start >= threshold {
        to_start = average / 2.0;
    }
    if to_end >= threshold {
        to_end = average / 2.0;
    }
    let factor = |first_count: f64, increase: f64| {
        let (interval, start) = if from_start {
            (seconds_between(last.timestamp, first.start_timestamp), 0.0)
        } else if counter && increase > 0.0 && first_count >= 0.0 {
            (interval, to_start.min(interval * (first_count / increase)))
        } else {
            (interval, to_start)
        };
        let factor = (interval + start + to_end) / interval;
        if rate {
            factor / seconds_between(window_end, window_start)
        } else {
            factor
        }
    };
    match &first.value {
        SampleValue::Float(first_value) => {
            let Some(last_value) = histogram::float(&last.value) else {
                annotations.mixed_samples(metric);
                return Ok(None);
            };
            let mut result = last_value - first_value;
            let tail = if s.reset_free_floats { &[][..] } else { tail };
            let mut previous = first;
            let mut previous_value = *first_value;
            for point in tail {
                let Some(value) = histogram::float(&point.value) else {
                    annotations.mixed_samples(metric);
                    return Ok(None);
                };
                if counter {
                    *overlap |= start_time::overlaps(previous, point);
                    if value < previous_value || start_time::is_reset(previous, point) {
                        result += previous_value;
                    }
                }
                previous = point;
                previous_value = value;
            }
            if from_start {
                result += first_value;
            }
            Ok(Some(SampleValue::Float(
                result * factor(*first_value, result),
            )))
        }
        SampleValue::Histogram(first_hist) => {
            let Some(histograms) = tail
                .iter()
                .map(|point| histogram::native(&point.value))
                .collect::<Option<Vec<_>>>()
            else {
                annotations.mixed_samples(metric);
                return Ok(None);
            };
            if histograms.is_empty() {
                return scale_histogram(first_hist, factor(first_hist.count(), first_hist.count()));
            }
            let last_hist = *histograms.last().unwrap();
            check_histogram_kind(
                if counter {
                    first_hist.reset_hint == ResetHint::Gauge
                        || histograms.iter().any(|h| h.reset_hint == ResetHint::Gauge)
                } else {
                    first_hist.reset_hint != ResetHint::Gauge
                        || last_hist.reset_hint != ResetHint::Gauge
                },
                counter,
                metric,
                annotations,
            );
            // A reset immediately after the first point makes its layout irrelevant.
            let empty;
            let baseline = if counter
                && (start_time::is_reset(first, &tail[0])
                    || histogram::reset(histograms[0], first_hist))
            {
                empty = histogram::empty_like(histograms[0]);
                &empty
            } else {
                first_hist.as_ref()
            };
            let relevant = if counter {
                histograms.as_slice()
            } else {
                &histograms[histograms.len() - 1..]
            };
            let mut schema = baseline.schema;
            for hist in relevant {
                if hist.uses_custom_buckets() != baseline.uses_custom_buckets() {
                    annotations.mixed_schemas(metric);
                    return Ok(None);
                }
                schema = schema.min(hist.schema);
            }
            let base = histogram::coarsen(last_hist, schema).ok_or_else(histogram::layout_error)?;
            let mut result = combine_rate(&base, baseline, true, annotations)?;
            if counter {
                let mut previous_hist = baseline;
                let mut previous = first;
                for (point, current) in tail.iter().zip(histograms) {
                    *overlap |= start_time::overlaps(previous, point);
                    if start_time::is_reset(previous, point)
                        || histogram::reset(current, previous_hist)
                    {
                        result = combine_rate(&result, previous_hist, false, annotations)?;
                    }
                    previous = point;
                    previous_hist = current;
                }
            }
            if from_start {
                if result.uses_custom_buckets() != first_hist.uses_custom_buckets() {
                    annotations.mixed_schemas(metric);
                    return Ok(None);
                }
                result = combine_rate(&result, first_hist, false, annotations)?;
            }
            result.reset_hint = ResetHint::Gauge;
            scale_histogram(&result, factor(first_hist.count(), result.count()))
        }
    }
}

fn scale_histogram(hist: &Histogram, factor: f64) -> Result<Option<SampleValue>> {
    histogram::scaled(hist, factor, false)
        .map(|hist| Some(histogram_value(hist)))
        .ok_or_else(histogram::layout_error)
}

fn check_histogram_kind(
    wrong_kind: bool,
    counter: bool,
    metric: &str,
    annotations: &mut AnnotationSink<'_>,
) {
    if wrong_kind {
        let kind = if counter { "counter" } else { "gauge" };
        annotations.warning(format_args!(
            "this native histogram metric is not a {kind}: {metric:?}"
        ));
    }
}

fn combine_rate(
    left: &Histogram,
    right: &Histogram,
    subtract: bool,
    annotations: &mut AnnotationSink<'_>,
) -> Result<Histogram> {
    if left.custom_values != right.custom_values {
        annotations.reconciled(if subtract { "subtraction" } else { "addition" });
    }
    histogram::combine(left, right, subtract).ok_or_else(histogram::layout_error)
}

fn seconds_between(end: i64, start: i64) -> f64 {
    (i128::from(end) - i128::from(start)) as f64 / 1000.0
}

fn integral(
    samples: &[Sample],
    strategy: Option<(f64, usize)>,
    annotations: &mut Annotations,
) -> Option<f64> {
    enum Rule {
        Left,
        Right,
        Trapezoid,
    }

    let mut points = samples.iter().filter_map(|p| {
        let value = histogram::float(&p.value)?;
        Some((p.timestamp, if value.is_nan() { 0.0 } else { value }))
    });
    let (mut previous_time, mut previous) = points.next()?;
    let rule = match strategy {
        Some((0.0, _)) => Rule::Left,
        Some((1.0, _)) => Rule::Right,
        None | Some((2.0, _)) => Rule::Trapezoid,
        Some((value, position)) => {
            annotations.at(position).warning(format_args!(
                "strategy should be 0, 1, or 2 (default), using 2, got {}",
                crate::annotations::general(value, None)
            ));
            Rule::Trapezoid
        }
    };

    let (mut area, mut correction) = (0.0, 0.0);
    for (time, current) in points {
        let (height, error) = match rule {
            Rule::Left => (previous, 0.0),
            Rule::Right => (current, 0.0),
            Rule::Trapezoid => compensated_midpoint(previous, current),
        };
        if height != 0.0 || error != 0.0 {
            let seconds = seconds_between(time, previous_time);
            correction += error * seconds;
            compensated_add(&mut area, &mut correction, height * seconds);
        }
        (previous_time, previous) = (time, current);
    }
    Some(if area.is_infinite() {
        area
    } else {
        area + correction
    })
}

// Keep the rounding error in the endpoint average until the interval is
// accumulated. Halving first is needed only when two finite endpoints overflow.
fn compensated_midpoint(left: f64, right: f64) -> (f64, f64) {
    let (mut value, mut error) = (left, 0.0);
    compensated_add(&mut value, &mut error, right);
    if value.is_infinite() && left.is_finite() && right.is_finite() {
        value = left / 2.0;
        compensated_add(&mut value, &mut error, right / 2.0);
        (value, error)
    } else {
        (value / 2.0, error / 2.0)
    }
}

// Prometheus linearRegression uses relative seconds and compensated sums.
fn linear_regression(samples: impl Iterator<Item = (i64, f64)>, reference_time: i64) -> (f64, f64) {
    let (mut sum_x, mut correction_x) = (0.0, 0.0);
    let (mut sum_y, mut correction_y) = (0.0, 0.0);
    let (mut sum_xy, mut correction_xy) = (0.0, 0.0);
    let (mut sum_x2, mut correction_x2) = (0.0, 0.0);
    let mut first_y = None;
    let mut constant = true;
    let mut n = 0;
    for (timestamp, y) in samples {
        let x = seconds_between(timestamp, reference_time);
        constant &= y == *first_y.get_or_insert(y);
        compensated_add(&mut sum_x, &mut correction_x, x);
        compensated_add(&mut sum_y, &mut correction_y, y);
        compensated_add(&mut sum_xy, &mut correction_xy, x * y);
        compensated_add(&mut sum_x2, &mut correction_x2, x * x);
        n += 1;
    }
    if constant {
        let first_y = first_y.unwrap();
        return if first_y.is_infinite() {
            (f64::NAN, f64::NAN)
        } else {
            (0.0, first_y)
        };
    }
    sum_x += correction_x;
    sum_y += correction_y;
    sum_xy += correction_xy;
    sum_x2 += correction_x2;
    let n = f64::from(n);
    let covariance = sum_xy - sum_x * sum_y / n;
    let variance = sum_x2 - sum_x * sum_x / n;
    let slope = covariance / variance;
    (slope, sum_y / n - slope * sum_x / n)
}

fn instant_rate(
    samples: &[Sample],
    rate: bool,
    metric: &str,
    annotations: &mut AnnotationSink<'_>,
) -> Result<Option<SampleValue>> {
    let [.., previous, current] = samples else {
        return Ok(None);
    };
    let interval = seconds_between(current.timestamp, previous.timestamp);
    if interval == 0.0 {
        return Ok(None);
    }
    let st_reset = start_time::is_reset(previous, current);
    match (&previous.value, &current.value) {
        (SampleValue::Float(previous), SampleValue::Float(current)) => {
            let difference = if rate && (current < previous || st_reset) {
                *current
            } else {
                current - previous
            };
            Ok(Some(SampleValue::Float(if rate {
                difference / interval
            } else {
                difference
            })))
        }
        (SampleValue::Histogram(previous), SampleValue::Histogram(current)) => {
            check_histogram_kind(
                (previous.reset_hint == ResetHint::Gauge) == rate
                    || (current.reset_hint == ResetHint::Gauge) == rate,
                rate,
                metric,
                annotations,
            );
            let mut difference = if rate && (st_reset || histogram::reset(current, previous)) {
                current.as_ref().clone()
            } else {
                if current.uses_custom_buckets() != previous.uses_custom_buckets() {
                    annotations.mixed_schemas(metric);
                    return Ok(None);
                }
                combine_rate(current, previous, true, annotations)?
            };
            difference.reset_hint = ResetHint::Gauge;
            if rate {
                difference = histogram::scaled(&difference, interval, true)
                    .ok_or_else(histogram::layout_error)?;
            }
            Ok(Some(histogram_value(difference)))
        }
        _ => {
            annotations.mixed_samples(metric);
            Ok(None)
        }
    }
}

pub(crate) fn eval_series_window(
    name: &str,
    series: &Window<'_>,
    modifier: Option<RangeModifier>,
    lookback: i64,
    float_scratch: &mut Vec<f64>,
) -> Result<Option<SampleValue>> {
    let samples = series.samples;
    let window_start = series.window_start;
    if samples.is_empty() {
        return Ok(None);
    }
    let has_floats =
        series.reset_free_floats || samples.iter().any(|p| histogram::float(&p.value).is_some());
    let has_histograms = !series.reset_free_floats
        && samples
            .iter()
            .any(|p| histogram::native(&p.value).is_some());
    if matches!(
        name,
        "rate" | "increase" | "delta" | "sum_over_time" | "avg_over_time"
    ) && has_floats
        && has_histograms
    {
        return Ok(None);
    }
    let mut annotations = Annotations::default();
    match name {
        "rate" | "increase" | "delta" => match modifier {
            Some(modifier) => {
                extended::rate(series, name, modifier, lookback, &mut annotations.at(0))
            }
            None => extrapolated_annotated(
                series,
                name != "delta",
                name == "rate",
                &mut annotations.at(0),
                &mut false,
            ),
        },
        "irate" | "idelta" => instant_rate(samples, name == "irate", "", &mut annotations.at(0)),
        "first_over_time" => Ok(samples.first().map(|p| p.value.clone())),
        "last_over_time" => Ok(samples.last().map(|p| p.value.clone())),
        "count_over_time" => Ok(Some(SampleValue::Float(samples.len() as f64))),
        "present_over_time" => Ok(Some(SampleValue::Float(1.0))),
        "changes" | "resets" => {
            let samples = if modifier == Some(RangeModifier::Anchored) {
                let samples = extended::anchored_samples(samples, window_start);
                if samples.is_empty() {
                    return Ok(None);
                }
                samples
            } else {
                samples
            };
            Ok(Some(SampleValue::Float(
                samples
                    .windows(2)
                    .filter(|pair| changed(&pair[0], &pair[1], name == "resets"))
                    .count() as f64,
            )))
        }
        "avg_over_time" | "sum_over_time" => {
            let average_values = name == "avg_over_time";
            if !has_floats {
                return Ok(histogram::aggregate(
                    samples
                        .iter()
                        .filter_map(|p| histogram::native(&p.value).map(|h| ("", h))),
                    samples.len(),
                    average_values,
                    &mut annotations.at(0),
                )?
                .map(histogram_value));
            }
            let floats = samples.iter().filter_map(|p| histogram::float(&p.value));
            let val = if average_values {
                float_scratch.clear();
                float_scratch.extend(floats);
                average(float_scratch)
            } else {
                sum(floats)
            };
            Ok(Some(SampleValue::Float(val)))
        }
        "min_over_time" | "max_over_time" => {
            let minimum = name == "min_over_time";
            Ok(samples
                .iter()
                .filter_map(|p| histogram::float(&p.value))
                .reduce(|best, current| {
                    let better = if minimum {
                        current < best
                    } else {
                        current > best
                    };
                    if better || best.is_nan() {
                        current
                    } else {
                        best
                    }
                })
                .map(SampleValue::Float))
        }
        _ => Err(Error::unsupported(format!("range function {name}"))),
    }
}

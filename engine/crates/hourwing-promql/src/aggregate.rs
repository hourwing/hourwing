//! Shared aggregation kernels for coordinator and shard execution.
use crate::annotations::{metric_name, AnnotationSink, Annotations};
use crate::histogram::{self, float, native};
use crate::{
    parser::{Grouping, StringLiteral},
    set_label, Error, InstantSample, Labels, Result, SampleValue,
};
use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::sync::Arc;

mod limit;
pub(crate) use limit::validate_limit_parameters;

pub fn group_key(labels: &Labels, grouping: &Grouping) -> Labels {
    labels.project(&grouping.labels, grouping.without)
}
pub fn compensated_add(sum: &mut f64, correction: &mut f64, x: f64) {
    let t = *sum + x;
    if t.is_infinite() {
        *correction = 0.0;
    } else if sum.abs() >= x.abs() {
        *correction += (*sum - t) + x;
    } else {
        *correction += (x - t) + *sum;
    }
    *sum = t;
}
pub fn sum(values: impl Iterator<Item = f64>) -> f64 {
    let (mut s, mut c) = (0.0, 0.0);
    for x in values {
        compensated_add(&mut s, &mut c, x);
    }
    s + c
}
pub fn average(values: &[f64]) -> f64 {
    let Some((&first, rest)) = values.split_first() else {
        return f64::NAN;
    };
    let (mut s, mut c, mut mean) = (first, 0.0, 0.0);
    let mut incremental = false;
    for (i, &x) in rest.iter().enumerate() {
        let n = (i + 2) as f64;
        if !incremental {
            let (mut next, mut correction) = (s, c);
            compensated_add(&mut next, &mut correction, x);
            if next.is_infinite() {
                incremental = true;
                mean = s / (n - 1.0);
                c /= n - 1.0;
            } else {
                (s, c) = (next, correction);
                continue;
            }
        }
        let q = (n - 1.0) / n;
        mean *= q;
        c *= q;
        compensated_add(&mut mean, &mut c, x / n);
    }
    if incremental {
        mean + c
    } else {
        // Division before correction is observable in count_values labels.
        s / values.len() as f64 + c / values.len() as f64
    }
}

fn variance(mut values: impl Iterator<Item = f64>) -> f64 {
    let Some(mut mean) = values.next() else {
        return f64::NAN;
    };
    let mut aux = if mean.is_finite() { 0.0 } else { f64::NAN };
    let mut count = 1.0;
    for x in values {
        count += 1.0;
        let delta = x - mean;
        mean += delta / count;
        aux += delta * (x - mean);
    }
    aux / count
}

// Prometheus uses compensated accumulation for range functions and the
// ordinary Welford update for vector aggregation. The difference is observable
// with closely spaced values of large magnitude.
pub(crate) fn variance_over_time(values: impl Iterator<Item = f64>) -> f64 {
    let (mut mean, mut mean_c, mut aux, mut aux_c) = (0.0, 0.0, 0.0, 0.0);
    let mut count = 0.0;
    for x in values {
        count += 1.0;
        let delta = x - (mean + mean_c);
        compensated_add(&mut mean, &mut mean_c, delta / count);
        compensated_add(&mut aux, &mut aux_c, delta * (x - (mean + mean_c)));
    }
    (aux + aux_c) / count
}

pub fn quantile(q: f64, values: &mut [f64]) -> f64 {
    if values.is_empty() {
        return f64::NAN;
    }
    if let Some(value) = quantile_out_of_range(q) {
        return value;
    }
    values.sort_by(|a, b| float_order(*a, *b));
    let rank = q * (values.len() - 1) as f64;
    let low = rank.floor() as usize;
    let weight = rank - rank.floor();
    if weight == 0.0 {
        return values[low];
    }
    values[low] * (1.0 - weight) + values[(low + 1).min(values.len() - 1)] * weight
}
pub(crate) fn quantile_out_of_range(q: f64) -> Option<f64> {
    if q.is_nan() {
        Some(f64::NAN)
    } else if q < 0.0 {
        Some(f64::NEG_INFINITY)
    } else if q > 1.0 {
        Some(f64::INFINITY)
    } else {
        None
    }
}

pub fn float_order(a: f64, b: f64) -> Ordering {
    if a.is_nan() {
        if b.is_nan() {
            Ordering::Equal
        } else {
            Ordering::Less
        }
    } else if b.is_nan() {
        Ordering::Greater
    } else {
        a.partial_cmp(&b).unwrap()
    }
}
pub fn rank(vector: &mut [InstantSample], top: bool) {
    vector.sort_by(|a, b| {
        match (float(&a.value), float(&b.value)) {
            (Some(a), Some(b)) => sort_value_order(a, b, top),
            (Some(_), None) => Ordering::Less,
            (None, Some(_)) => Ordering::Greater,
            (None, None) => Ordering::Equal,
        }
        .then_with(|| a.labels.cmp(&b.labels))
    });
}
pub(crate) fn sort_value_order(a: f64, b: f64, descending: bool) -> Ordering {
    match (a.is_nan(), b.is_nan()) {
        (true, true) => Ordering::Equal,
        (true, false) => Ordering::Greater,
        (false, true) => Ordering::Less,
        (false, false) if descending => float_order(b, a),
        (false, false) => float_order(a, b),
    }
}
pub fn format_float(x: f64) -> String {
    format_float_with_exponent(x, |_| false)
}

/// Format the shortest round-trip decimal with Go's spelling. The predicate
/// receives the decimal exponent and selects when to use scientific notation.
pub fn format_float_with_exponent(x: f64, use_exponent: impl FnOnce(i32) -> bool) -> String {
    if x.is_nan() {
        return "NaN".into();
    }
    let sign = if x.is_sign_negative() { "-" } else { "" };
    if x.is_infinite() {
        return if sign.is_empty() { "+Inf" } else { "-Inf" }.into();
    }
    if x == 0.0 {
        return if sign.is_empty() { "0" } else { "-0" }.into();
    }

    // serde_json uses shortest decimals with round-to-even ties, like Go.
    let mut text = serde_json::Number::from_f64(x).unwrap().to_string();
    let unsigned = text.strip_prefix('-').unwrap_or(&text);
    let (mantissa, exponent) = unsigned.split_once('e').map_or((unsigned, None), |(m, e)| {
        (m, Some(e.parse::<i32>().unwrap()))
    });
    let decimal_point = mantissa.find('.').unwrap_or(mantissa.len());
    let point = decimal_point as i32 + exponent.unwrap_or(0);
    let first = mantissa.find(|ch| ch != '0' && ch != '.').unwrap();
    let scientific_exponent = point - first as i32 - i32::from(first < decimal_point);
    if use_exponent(scientific_exponent) {
        let digits = mantissa[first..].replace('.', "");
        let (head, tail) = digits.trim_end_matches('0').split_at(1);
        let dot = if tail.is_empty() { "" } else { "." };
        return format!("{sign}{head}{dot}{tail}e{scientific_exponent:+03}");
    }
    if exponent.is_none() {
        if text.ends_with(".0") {
            text.truncate(text.len() - 2);
        }
        return text;
    }

    let digits: String = mantissa.chars().filter(|c| *c != '.').collect();
    let mut out = String::from(sign);
    if point <= 0 {
        out.push_str("0.");
        out.extend(std::iter::repeat_n('0', (-point) as usize));
        out.push_str(&digits);
    } else if point as usize >= digits.len() {
        out.push_str(&digits);
        out.extend(std::iter::repeat_n('0', point as usize - digits.len()));
    } else {
        out.push_str(&digits[..point as usize]);
        out.push('.');
        out.push_str(&digits[point as usize..]);
    }
    if out.contains('.') {
        out.truncate(out.trim_end_matches('0').trim_end_matches('.').len());
    }
    out
}
pub(crate) fn validate_topk_parameters(values: impl IntoIterator<Item = f64>) -> Result<()> {
    let mut min = f64::INFINITY;
    let mut max = f64::NEG_INFINITY;
    let mut nan = false;
    for k in values {
        min = crate::math::min(min, k);
        max = crate::math::max(max, k);
        nan |= k.is_nan();
    }
    if max < 1.0 {
        return Ok(());
    }
    if nan {
        return Err(Error::new("Parameter value is NaN"));
    }
    if min <= i64::MIN as f64 || max >= i64::MAX as f64 {
        return Err(Error::new("parameter value is out of range"));
    }
    Ok(())
}

pub(crate) fn validate_count_values_label(name: &StringLiteral) -> Result<()> {
    name.label_name()
        .map(|_| ())
        .ok_or_else(|| Error::new(format!("invalid label name {}", name.quoted())))
}

pub fn aggregate(
    op: &str,
    grouping: &Grouping,
    param: Option<crate::Value>,
    vector: Vec<InstantSample>,
) -> Result<Vec<InstantSample>> {
    let mut annotations = Annotations::default();
    let mut annotations = annotations.at(0);
    if matches!(op, "limitk" | "limit_ratio") {
        let parameter = limit::scalar_parameter(param)?;
        validate_limit_parameters(op, [parameter], &mut annotations)?;
        return Ok(limit::select(op, grouping, parameter, vector));
    }
    aggregate_annotated(op, grouping, param, vector, &mut annotations)
}

pub(crate) fn aggregate_annotated(
    op: &str,
    grouping: &Grouping,
    param: Option<crate::Value>,
    vector: Vec<InstantSample>,
    annotations: &mut AnnotationSink<'_>,
) -> Result<Vec<InstantSample>> {
    if matches!(op, "limitk" | "limit_ratio") {
        let parameter = limit::scalar_parameter(param)?;
        return Ok(limit::select(op, grouping, parameter, vector));
    }
    let mut groups: BTreeMap<Labels, Vec<InstantSample>> = BTreeMap::new();
    let count_label = if op == "count_values" {
        let name = param
            .clone()
            .ok_or_else(|| Error::new("missing count_values label"))?
            .string()?;
        if name.is_empty() {
            return Err(Error::new("invalid label name \"\""));
        }
        Some(name)
    } else {
        None
    };
    let only_floats = matches!(
        op,
        "min" | "max" | "topk" | "bottomk" | "quantile" | "stdvar" | "stddev"
    );
    let mut ignored_histograms = false;
    for mut sample in vector {
        if only_floats && float(&sample.value).is_none() {
            ignored_histograms = true;
            continue;
        }
        let value_label = count_label.as_ref().map(|name| {
            let value = match &sample.value {
                SampleValue::Float(value) => format_float(*value),
                SampleValue::Histogram(h) => histogram::format(h),
            };
            set_label(&mut sample.labels, name.clone(), value.clone());
            (name, value)
        });
        let mut key = group_key(&sample.labels, grouping);
        if let Some((name, value)) = value_label {
            if !grouping.without {
                set_label(&mut key, name.clone(), value);
            }
        }
        groups.entry(key).or_default().push(sample);
    }
    let mut out = vec![];
    if matches!(op, "topk" | "bottomk") {
        let k = param.clone().unwrap().scalar()?;
        if k < 1.0 {
            return Ok(vec![]);
        }
        validate_topk_parameters([k])?;
    }
    if ignored_histograms {
        annotations.info(format_args!("ignored histogram in {op} aggregation"));
    }
    for (labels, mut values) in groups {
        let floats = || values.iter().filter_map(|x| float(&x.value));
        let drop_name = values.iter().any(|s| s.drop_name);
        let value = match op {
            "sum" | "avg" => {
                let average_values = op == "avg";
                let histograms = values.iter().filter_map(|sample| {
                    native(&sample.value).map(|hist| (metric_name(&sample.labels), hist))
                });
                if histograms.clone().next().is_some() {
                    if floats().next().is_some() {
                        annotations
                            .warning("encountered a mix of histograms and floats for aggregation");
                        continue;
                    }
                    if let Some(hist) =
                        histogram::aggregate(histograms, values.len(), average_values, annotations)?
                    {
                        out.push(InstantSample {
                            drop_name,
                            labels,
                            value: SampleValue::Histogram(Arc::new(hist)),
                        });
                    }
                    continue;
                }
                if average_values {
                    average(&floats().collect::<Vec<_>>())
                } else {
                    sum(floats())
                }
            }
            "count" | "count_values" => values.len() as f64,
            "group" => 1.0,
            "stdvar" | "stddev" => {
                let variance = variance(floats());
                if op == "stddev" {
                    variance.sqrt()
                } else {
                    variance
                }
            }
            "min" | "max" => floats()
                .reduce(|a, b| {
                    if a.is_nan() || (if op == "min" { b < a } else { b > a }) {
                        b
                    } else {
                        a
                    }
                })
                .unwrap(),
            "quantile" => quantile(
                param.clone().unwrap().scalar()?,
                &mut floats().collect::<Vec<_>>(),
            ),
            "topk" | "bottomk" => {
                let k = param.clone().unwrap().scalar()?;
                if k.is_nan() || k < i64::MIN as f64 || k >= i64::MAX as f64 {
                    return Err(Error::new("parameter value is out of range"));
                }
                rank(&mut values, op == "topk");
                out.extend(values.into_iter().take(k.max(0.0) as usize));
                continue;
            }
            _ => return Err(Error::unsupported(format!("aggregation {op}"))),
        };
        out.push(InstantSample {
            drop_name,
            labels,
            value: SampleValue::Float(value),
        });
    }
    Ok(out)
}
pub use crate::histogram::classic::{bucket_fraction, bucket_quantile};

pub fn histogram_quantile(q: f64, vector: Vec<InstantSample>) -> Vec<InstantSample> {
    histogram_quantile_annotated(q, vector, &mut Annotations::default().at(0))
}

pub(crate) fn histogram_quantile_annotated(
    q: f64,
    vector: Vec<InstantSample>,
    annotations: &mut AnnotationSink<'_>,
) -> Vec<InstantSample> {
    histogram_projection(
        vector,
        |mut buckets, metric, annotations| {
            histogram::classic::annotated_bucket_quantile(q, &mut buckets, metric, annotations)
        },
        |hist, metric, annotations| histogram::quantile(hist, q, metric, annotations),
        annotations,
    )
}

pub fn histogram_fraction(
    lower: f64,
    upper: f64,
    vector: Vec<InstantSample>,
) -> Vec<InstantSample> {
    histogram_fraction_annotated(lower, upper, vector, &mut Annotations::default().at(0))
}

pub(crate) fn histogram_fraction_annotated(
    lower: f64,
    upper: f64,
    vector: Vec<InstantSample>,
    annotations: &mut AnnotationSink<'_>,
) -> Vec<InstantSample> {
    histogram_projection(
        vector,
        |buckets, _, _| bucket_fraction(lower, upper, buckets),
        |hist, metric, annotations| histogram::fraction(hist, lower, upper, metric, annotations),
        annotations,
    )
}

fn histogram_projection(
    vector: Vec<InstantSample>,
    classic: impl Fn(Vec<(f64, f64)>, &str, &mut AnnotationSink<'_>) -> f64,
    native: impl Fn(&hourwing_remote::histogram::Histogram, &str, &mut AnnotationSink<'_>) -> f64,
    annotations: &mut AnnotationSink<'_>,
) -> Vec<InstantSample> {
    let histogram::HistogramGroups {
        native: native_samples,
        classic: groups,
    } = histogram::group_buckets(vector, annotations);
    let mut out = Vec::new();
    for mut sample in native_samples {
        let metric = metric_name(&sample.labels);
        sample.value = SampleValue::Float(native(
            histogram::native(&sample.value).unwrap(),
            metric,
            annotations,
        ));
        sample.drop_name = true;
        out.push(sample);
    }
    out.extend(groups.into_iter().map(|(labels, buckets)| {
        let value = classic(buckets, metric_name(&labels), annotations);
        InstantSample {
            drop_name: true,
            labels,
            value: SampleValue::Float(value),
        }
    }));
    out
}

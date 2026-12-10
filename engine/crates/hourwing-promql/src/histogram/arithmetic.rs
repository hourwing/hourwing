//! Native histogram arithmetic over sparse bucket indexes.
use crate::aggregate::compensated_add;
use hourwing_remote::histogram::{Histogram, HistogramCounts, ResetHint, Span};
use std::collections::BTreeMap;

mod trim;
pub(crate) use trim::trimmed;

type Side = BTreeMap<i64, f64>;

#[derive(Default)]
struct Correction {
    zero: f64,
    count: f64,
    sum: f64,
    positive: Side,
    negative: Side,
}

struct Distribution {
    schema: i32,
    zero_threshold: f64,
    zero: f64,
    count: f64,
    sum: f64,
    hint: ResetHint,
    bounds: Vec<f64>,
    positive: Side,
    negative: Side,
}

impl Distribution {
    fn new(hist: &Histogram) -> Self {
        let (positive, negative) = match &hist.counts {
            HistogramCounts::Integer {
                positive_deltas,
                negative_deltas,
                ..
            } => (
                indexed(&hist.positive_spans, deltas(positive_deltas)),
                indexed(&hist.negative_spans, deltas(negative_deltas)),
            ),
            HistogramCounts::Float {
                positive_counts,
                negative_counts,
                ..
            } => (
                indexed(&hist.positive_spans, positive_counts.iter().copied()),
                indexed(&hist.negative_spans, negative_counts.iter().copied()),
            ),
        };
        Self {
            schema: hist.schema,
            zero_threshold: hist.zero_threshold,
            zero: hist.zero_count(),
            count: hist.count(),
            sum: hist.sum,
            hint: hist.reset_hint,
            bounds: hist.custom_values.clone(),
            positive,
            negative,
        }
    }

    fn histogram(self) -> Option<Histogram> {
        let (positive_spans, positive_counts) = pack(self.positive)?;
        let (negative_spans, negative_counts) = pack(self.negative)?;
        Some(Histogram {
            schema: self.schema,
            zero_threshold: self.zero_threshold,
            sum: self.sum,
            reset_hint: self.hint,
            positive_spans,
            negative_spans,
            custom_values: self.bounds,
            counts: HistogramCounts::Float {
                count: self.count,
                zero_count: self.zero,
                positive_counts,
                negative_counts,
            },
        })
    }

    fn coarsen(&mut self, schema: i32) {
        if schema < self.schema {
            let shift = (self.schema - schema) as u32;
            for side in [&mut self.positive, &mut self.negative] {
                *side = remap(std::mem::take(side), |index| ((index - 1) >> shift) + 1);
            }
            self.schema = schema;
        }
    }

    // Increase the zero threshold without splitting a populated bucket.
    fn widen_zero(&mut self, threshold: f64) {
        if threshold <= self.zero_threshold {
            return;
        }
        let mut threshold = threshold;
        loop {
            let before = threshold;
            for side in [&self.positive, &self.negative] {
                for (&i, &count) in side {
                    if lower_bound(i, self.schema) >= threshold {
                        break;
                    }
                    if count != 0.0 {
                        threshold = threshold.max(upper_bound(i, self.schema));
                    }
                }
            }
            if threshold == before {
                break;
            }
        }

        let mut correction = 0.0;
        for side in [&mut self.positive, &mut self.negative] {
            side.retain(|&i, &mut count| {
                if lower_bound(i, self.schema) >= threshold {
                    true
                } else {
                    compensated_add(&mut self.zero, &mut correction, count);
                    false
                }
            });
        }
        self.zero += correction;
        self.zero_threshold = threshold;
    }

    fn custom_to(&mut self, bounds: &[f64]) {
        if self.bounds == bounds {
            return;
        }
        let old = &self.bounds;
        self.positive = remap(std::mem::take(&mut self.positive), |index| {
            let upper = old.get(index as usize).copied().unwrap_or(f64::INFINITY);
            bounds.partition_point(|&bound| bound < upper) as i64
        });
        self.bounds = bounds.to_vec();
    }

    fn align(&mut self, rhs: &mut Self, custom: bool) {
        if custom {
            let bounds = intersection(&self.bounds, &rhs.bounds);
            self.custom_to(&bounds);
            rhs.custom_to(&bounds);
            return;
        }

        while self.zero_threshold != rhs.zero_threshold {
            if self.zero_threshold < rhs.zero_threshold {
                self.widen_zero(rhs.zero_threshold);
            } else {
                rhs.widen_zero(self.zero_threshold);
            }
        }
        let schema = self.schema.min(rhs.schema);
        self.coarsen(schema);
        rhs.coarsen(schema);
    }

    fn map_components(&mut self, f: impl Fn(f64) -> f64) {
        self.count = f(self.count);
        self.zero = f(self.zero);
        self.sum = f(self.sum);
        for count in self.positive.values_mut().chain(self.negative.values_mut()) {
            *count = f(*count);
        }
    }

    fn overflowed(&self) -> bool {
        [self.count, self.zero, self.sum]
            .into_iter()
            .chain(self.positive.values().copied())
            .chain(self.negative.values().copied())
            .any(f64::is_infinite)
    }
}

pub(crate) fn deltas(values: &[i64]) -> impl Iterator<Item = f64> + '_ {
    // Accumulate exact integers before converting to query-time bucket counts.
    values.iter().scan(0i128, |count, &delta| {
        *count += i128::from(delta);
        Some(*count as f64)
    })
}

pub(crate) fn indexed(spans: &[Span], counts: impl Iterator<Item = f64>) -> Side {
    let mut index = 0i64;
    let keys = spans.iter().flat_map(|span| {
        index += i64::from(span.offset);
        let start = index;
        index += i64::from(span.length);
        start..index
    });
    keys.zip(counts).collect()
}

pub(crate) fn pack(side: Side) -> Option<(Vec<Span>, Vec<f64>)> {
    let mut spans: Vec<Span> = Vec::new();
    let mut counts = Vec::new();
    let mut next = 0;
    for (index, count) in side.into_iter().filter(|&(_, count)| count != 0.0) {
        match spans.last_mut() {
            Some(span) if index == next => span.length = span.length.checked_add(1)?,
            _ => spans.push(Span {
                offset: i32::try_from(index - next).ok()?,
                length: 1,
            }),
        }
        counts.push(count);
        next = index + 1;
    }
    Some((spans, counts))
}

fn remap(side: Side, indexes: impl Fn(i64) -> i64) -> Side {
    let mut out = Side::new();
    for (index, count) in side {
        *out.entry(indexes(index)).or_default() += count;
    }
    out
}

pub(crate) fn intersection(left: &[f64], right: &[f64]) -> Vec<f64> {
    let mut right = right.iter().copied().peekable();
    left.iter()
        .copied()
        .filter(|&bound| {
            while right.peek().is_some_and(|&r| r < bound) {
                right.next();
            }
            right.peek() == Some(&bound)
        })
        .collect()
}

pub(crate) fn upper_bound(index: i64, schema: i32) -> f64 {
    let exponent = index as f64 * f64::exp2(-f64::from(schema));
    if exponent == 1024.0 {
        f64::MAX
    } else {
        exponent.exp2()
    }
}

pub(crate) fn lower_bound(index: i64, schema: i32) -> f64 {
    upper_bound(index - 1, schema)
}

pub(crate) fn scaled(hist: &Histogram, by: f64, divide: bool) -> Option<Histogram> {
    let mut distribution = Distribution::new(hist);
    distribution.map_components(|v| if divide { v / by } else { v * by });
    if divide && by == 0.0 {
        distribution.positive.clear();
        distribution.negative.clear();
    }
    if by < 0.0 {
        distribution.hint = ResetHint::Gauge;
    }
    distribution.histogram()
}

pub(crate) fn empty_like(hist: &Histogram) -> Histogram {
    Histogram {
        schema: hist.schema,
        zero_threshold: 0.0,
        sum: 0.0,
        reset_hint: ResetHint::Unknown,
        positive_spans: Vec::new(),
        negative_spans: Vec::new(),
        custom_values: hist.custom_values.clone(),
        counts: HistogramCounts::Float {
            count: 0.0,
            zero_count: 0.0,
            positive_counts: Vec::new(),
            negative_counts: Vec::new(),
        },
    }
}

pub(crate) fn coarsen(hist: &Histogram, schema: i32) -> Option<Histogram> {
    let mut distribution = Distribution::new(hist);
    distribution.coarsen(schema);
    distribution.histogram()
}

pub(crate) fn merge_hint(left: ResetHint, right: ResetHint) -> ResetHint {
    match (left, right) {
        (left, right) if left == right => left,
        (ResetHint::Gauge, _) | (_, ResetHint::Gauge) => ResetHint::Gauge,
        _ => ResetHint::Unknown,
    }
}

pub(crate) fn combine(left: &Histogram, right: &Histogram, subtract: bool) -> Option<Histogram> {
    let custom = left.uses_custom_buckets();
    if custom != right.uses_custom_buckets() {
        return None;
    }
    let (mut left, mut right) = (Distribution::new(left), Distribution::new(right));
    left.align(&mut right, custom);
    let add = |a: f64, b: f64| if subtract { a - b } else { a + b };
    left.count = add(left.count, right.count);
    left.zero = add(left.zero, right.zero);
    left.sum = add(left.sum, right.sum);
    left.hint = if subtract {
        ResetHint::Gauge
    } else {
        merge_hint(left.hint, right.hint)
    };
    for (lhs, rhs) in [
        (&mut left.positive, right.positive),
        (&mut left.negative, right.negative),
    ] {
        for (idx, count) in rhs {
            let v = lhs.entry(idx).or_default();
            *v = add(*v, count);
        }
    }
    left.histogram()
}

pub(crate) fn aggregate<'a>(
    values: impl Iterator<Item = &'a Histogram> + Clone,
    len: usize,
    average: bool,
) -> Option<Histogram> {
    let first = values.clone().next()?;
    let custom = first.uses_custom_buckets();
    let mut total = Distribution::new(first);
    let sum = |mut total: Distribution, scale: bool| {
        if scale {
            total.map_components(|v| v / len as f64);
        }
        // Compensation is maintained per component and follows alignment of the bucket layout.
        let mut correction = Correction::default();
        for histogram in values.clone().skip(1) {
            if histogram.uses_custom_buckets() != custom {
                return None;
            }
            let mut rhs = Distribution::new(histogram);
            if scale {
                rhs.map_components(|v| v / len as f64);
            }
            if total.schema != rhs.schema
                || total.zero_threshold != rhs.zero_threshold
                || total.bounds != rhs.bounds
            {
                // Only buckets change coordinates. Count and sum keep their
                // own compensation across every schema or boundary change.
                apply_bucket_correction(&mut total, &mut correction);
                total.align(&mut rhs, custom);
            }
            total.hint = merge_hint(total.hint, rhs.hint);
            add_compensated(&mut total, rhs, &mut correction);
        }
        total.count += correction.count;
        total.sum += correction.sum;
        apply_bucket_correction(&mut total, &mut correction);
        Some(total)
    };
    total = sum(total, false)?;
    if average {
        if total.overflowed() {
            total = sum(Distribution::new(first), true)?;
        } else {
            total.map_components(|v| v / len as f64);
        }
    }
    total.histogram()
}

fn add_compensated(total: &mut Distribution, rhs: Distribution, correction: &mut Correction) {
    compensated_add(&mut total.count, &mut correction.count, rhs.count);
    compensated_add(&mut total.zero, &mut correction.zero, rhs.zero);
    compensated_add(&mut total.sum, &mut correction.sum, rhs.sum);
    for (lhs, rhs, c) in [
        (&mut total.positive, rhs.positive, &mut correction.positive),
        (&mut total.negative, rhs.negative, &mut correction.negative),
    ] {
        for (idx, count) in rhs {
            compensated_add(
                lhs.entry(idx).or_default(),
                c.entry(idx).or_default(),
                count,
            );
        }
    }
}

fn apply_bucket_correction(total: &mut Distribution, correction: &mut Correction) {
    total.zero += std::mem::take(&mut correction.zero);
    for (lhs, c) in [
        (&mut total.positive, &mut correction.positive),
        (&mut total.negative, &mut correction.negative),
    ] {
        for (idx, count) in std::mem::take(c) {
            *lhs.entry(idx).or_default() += count;
        }
    }
}

pub(crate) fn equal(left: &Histogram, right: &Histogram) -> bool {
    let (left, right) = (Distribution::new(left), Distribution::new(right));
    let same_bits = |a: f64, b: f64| a.to_bits() == b.to_bits();
    let same_side = |a: &Side, b: &Side| {
        a.len() == b.len()
            && a.iter()
                .zip(b)
                .all(|((i, &v), (j, &w))| i == j && same_bits(v, w))
    };
    left.schema == right.schema
        && left.zero_threshold == right.zero_threshold
        && left
            .bounds
            .iter()
            .map(|b| b.to_bits())
            .eq(right.bounds.iter().map(|b| b.to_bits()))
        && same_bits(left.count, right.count)
        && same_bits(left.zero, right.zero)
        && same_bits(left.sum, right.sum)
        && same_side(&left.positive, &right.positive)
        && same_side(&left.negative, &right.negative)
}

pub(crate) fn reset(current: &Histogram, previous: &Histogram) -> bool {
    match current.reset_hint {
        ResetHint::Yes => return true,
        ResetHint::No => return false,
        _ => {}
    }
    let custom = current.uses_custom_buckets();
    if current.count() < previous.count()
        || custom != previous.uses_custom_buckets()
        || current.schema > previous.schema
        || current.zero_threshold < previous.zero_threshold
    {
        return true;
    }
    let (mut current, mut previous) = (Distribution::new(current), Distribution::new(previous));
    if custom {
        current.align(&mut previous, true);
    } else {
        previous.widen_zero(current.zero_threshold);
        if previous.zero_threshold != current.zero_threshold || current.zero < previous.zero {
            return true;
        }
        previous.coarsen(current.schema);
    }
    let sides = [
        (&current.positive, &previous.positive),
        (&current.negative, &previous.negative),
    ];
    sides.iter().any(|(current, previous)| {
        previous.iter().any(|(i, &count)| match current.get(i) {
            Some(&now) => now < count,
            None => count != 0.0,
        })
    })
}

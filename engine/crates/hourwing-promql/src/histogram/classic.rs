use crate::aggregate::{float_order, quantile_out_of_range};
use crate::annotations::{AnnotationSink, BucketRepair};

/// Classic histogram interpolation with coalescing and monotonicity repair.
pub fn bucket_quantile(q: f64, mut buckets: Vec<(f64, f64)>) -> f64 {
    buckets.retain(|bucket| !bucket.0.is_nan());
    bucket_quantile_with_repair(q, &mut buckets, &mut None)
}

pub(crate) fn annotated_bucket_quantile(
    q: f64,
    buckets: &mut [(f64, f64)],
    metric: &str,
    annotations: &mut AnnotationSink<'_>,
) -> f64 {
    let mut repair = None;
    let value = bucket_quantile_with_repair(q, buckets, &mut repair);
    if let Some(repair) = repair {
        annotations.monotonicity(metric, repair);
    }
    value
}

fn bucket_quantile_with_repair(
    q: f64,
    buckets: &mut [(f64, f64)],
    repair: &mut Option<BucketRepair>,
) -> f64 {
    if let Some(value) = quantile_out_of_range(q) {
        return value;
    }
    // Each quantile in a call sees the same backing buckets. Coalescing
    // shortens only the slice used for this calculation, while both coalescing
    // and count repair update the caller's buckets for the next quantile.
    let coalesced = coalesce(buckets);
    if coalesced.len() < 2 || coalesced.last().unwrap().0 != f64::INFINITY {
        return f64::NAN;
    }
    for i in 1..coalesced.len() {
        let prev = coalesced[i - 1].1;
        let (bound, curr) = coalesced[i];
        if prev == curr {
            continue;
        }
        let magnitude = curr.abs() + prev.abs();
        let difference = (curr - prev).abs();
        let harmless = if curr == 0.0 || prev == 0.0 || magnitude < f64::MIN_POSITIVE {
            difference < 1e-12 * f64::MIN_POSITIVE
        } else {
            difference / magnitude.min(f64::MAX) < 1e-12
        };
        if harmless || curr < prev {
            coalesced[i].1 = prev;
            if !harmless {
                if let Some(repair) = repair {
                    repair.record(bound, difference);
                } else {
                    *repair = Some(BucketRepair::new(bound, difference));
                }
            }
        }
    }
    let observations = coalesced.last().unwrap().1;
    if observations == 0.0 {
        return f64::NAN;
    }
    let mut rank = q * observations;
    let index = coalesced[..coalesced.len() - 1]
        .partition_point(|x| x.1 < rank || x.1.is_nan() || rank.is_nan());
    if index == coalesced.len() - 1 {
        return coalesced[index - 1].0;
    }
    if index == 0 && coalesced[0].0 <= 0.0 {
        return coalesced[0].0;
    }
    let (end, mut count) = coalesced[index];
    let mut start = 0.0;
    if index > 0 {
        start = coalesced[index - 1].0;
        count -= coalesced[index - 1].1;
        rank -= coalesced[index - 1].1;
    }
    start + (end - start) * (rank / count)
}
fn coalesce(buckets: &mut [(f64, f64)]) -> &mut [(f64, f64)] {
    if buckets.is_empty() {
        return buckets;
    }
    buckets.sort_by(|a, b| float_order(a.0, b.0));
    let mut previous = buckets[0];
    let mut write = 0;
    for read in 1..buckets.len() {
        let (bound, count) = buckets[read];
        if previous.0 != bound {
            buckets[write] = previous;
            write += 1;
            previous = (bound, count);
        } else {
            previous.1 += count;
        }
    }
    buckets[write] = previous;
    &mut buckets[..=write]
}

pub fn bucket_fraction(lower: f64, upper: f64, mut buckets: Vec<(f64, f64)>) -> f64 {
    buckets.retain(|bucket| !bucket.0.is_nan());
    let buckets = coalesce(&mut buckets);
    let Some(&(last, total)) = buckets.last() else {
        return f64::NAN;
    };
    if last != f64::INFINITY || total == 0.0 || lower.is_nan() || upper.is_nan() {
        return f64::NAN;
    }
    if lower >= upper {
        return 0.0;
    }
    let rank = |value: f64| {
        let mut left = if buckets[0].0 <= 0.0 {
            f64::NEG_INFINITY
        } else {
            0.0
        };
        let mut left_count = 0.0;
        for &(right, right_count) in buckets.iter() {
            let rank = if value <= left {
                left_count
            } else if value < right {
                if left == f64::NEG_INFINITY {
                    right_count
                } else {
                    left_count + (right_count - left_count) * (value - left) / (right - left)
                }
            } else {
                left = right;
                left_count = right_count;
                continue;
            };
            return if rank > total { total } else { rank };
        }
        total
    };
    (rank(upper) - rank(lower)) / total
}

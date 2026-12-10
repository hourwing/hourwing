// Bucket trimming semantics from Prometheus v3.16.0 model/histogram/float_histogram.go.
// Copyright The Prometheus Authors. Apache-2.0. See ../../../NOTICE.
use super::{Distribution, Side};
use hourwing_remote::histogram::{Bucket, Histogram};
use std::borrow::Cow;
use std::sync::Arc;

pub(crate) fn trimmed(hist: &Arc<Histogram>, cutoff: f64, upper: bool) -> Option<Arc<Histogram>> {
    let mut distribution = Distribution::new(hist);
    let custom = hist.uses_custom_buckets();

    // Trimming uses the individual side iterators' raw bounds. The public
    // all-bucket iterator otherwise clamps bounds to the zero threshold.
    let mut raw = Cow::Borrowed(hist.as_ref());
    if !custom && hist.zero_threshold != 0.0 {
        raw.to_mut().zero_threshold = 0.0;
    }
    let buckets = raw.buckets();
    let negative_len = distribution
        .negative
        .values()
        .filter(|&&count| count != 0.0)
        .count();
    let positive_index = negative_len + usize::from(!custom && distribution.zero != 0.0);
    let negative = buckets.get(..negative_len)?;
    let positive = buckets.get(positive_index..)?;

    let mut totals = Totals::default();
    trim_side(
        &mut distribution.positive,
        positive.iter(),
        cutoff,
        upper,
        custom,
        &mut totals,
    );
    trim_side(
        &mut distribution.negative,
        negative.iter().rev(),
        cutoff,
        upper,
        false,
        &mut totals,
    );

    if distribution.zero > 0.0 {
        let width = distribution.zero_threshold;
        let (lower, upper_bound) = match (negative.is_empty(), positive.is_empty()) {
            (true, false) => (0.0, width),
            (false, true) => (-width, 0.0),
            _ => (-width, width),
        };
        let (keep, midpoint) = trim_zero(distribution.zero, lower, upper_bound, cutoff, upper);
        totals.update(&mut distribution.zero, keep, midpoint);
    }

    if totals.changed {
        distribution.count = totals.count;
        distribution.sum = totals.sum;
        distribution.histogram().map(Arc::new)
    } else {
        // A no-op retains the true measured sum instead of a bucket estimate.
        Some(hist.clone())
    }
}

#[derive(Default)]
struct Totals {
    count: f64,
    sum: f64,
    changed: bool,
}

impl Totals {
    fn update(&mut self, original: &mut f64, keep: f64, midpoint: f64) {
        self.count += keep;
        self.sum += midpoint * keep;
        if *original != keep {
            self.changed = true;
            *original = keep;
        }
    }
}

fn trim_side<'a>(
    side: &mut Side,
    buckets: impl Iterator<Item = &'a Bucket>,
    cutoff: f64,
    upper: bool,
    custom: bool,
    totals: &mut Totals,
) {
    for (count, bucket) in side
        .values_mut()
        .filter(|count| **count != 0.0)
        .zip(buckets)
    {
        let (keep, midpoint) = trim_bucket(bucket, cutoff, upper, custom);
        totals.update(count, keep, midpoint);
    }
}

fn trim_bucket(bucket: &Bucket, cutoff: f64, upper: bool, custom: bool) -> (f64, f64) {
    let (lower, higher) = (bucket.lower, bucket.upper);
    let (keep_all, partial) = if upper {
        (higher <= cutoff, lower < cutoff)
    } else {
        (lower >= cutoff, higher > cutoff)
    };
    if keep_all {
        return (bucket.count, midpoint(lower, higher, custom));
    }
    if !partial {
        return (0.0, 0.0);
    }
    if lower == f64::NEG_INFINITY || higher == f64::INFINITY {
        return trim_infinite(bucket, cutoff, upper);
    }
    let fraction = if custom {
        (cutoff - lower) / (higher - lower)
    } else {
        let (l, h, x) = (lower.abs().log2(), higher.abs().log2(), cutoff.abs().log2());
        if cutoff > 0.0 {
            (x - l) / (h - l)
        } else {
            1.0 - (x - h) / (l - h)
        }
    };
    let below = bucket.count * fraction;
    if upper {
        (below, midpoint(lower, cutoff, custom))
    } else {
        (bucket.count - below, midpoint(cutoff, higher, custom))
    }
}

fn trim_infinite(bucket: &Bucket, cutoff: f64, upper: bool) -> (f64, f64) {
    if bucket.lower == f64::NEG_INFINITY {
        let higher = bucket.upper;
        if higher.is_finite() && higher > 0.0 {
            if upper && cutoff > 0.0 {
                return (bucket.count * cutoff / higher, cutoff / 2.0);
            }
            if !upper && cutoff >= 0.0 {
                return (
                    bucket.count * (1.0 - cutoff / higher),
                    (cutoff + higher) / 2.0,
                );
            }
        }
        if upper && higher <= 0.0 {
            return (bucket.count, cutoff);
        }
        (0.0, if higher.is_finite() { higher } else { 0.0 })
    } else if upper {
        (
            0.0,
            if bucket.lower.is_finite() {
                bucket.lower
            } else {
                0.0
            },
        )
    } else {
        (bucket.count, cutoff)
    }
}

fn midpoint(lower: f64, upper: f64, custom: bool) -> f64 {
    if lower.is_infinite() {
        return if upper.is_infinite() {
            0.0
        } else if upper > 0.0 {
            upper / 2.0
        } else {
            upper
        };
    }
    if upper.is_infinite() {
        return lower;
    }
    if custom {
        (lower + upper) / 2.0
    } else {
        (lower * upper).abs().sqrt().copysign(upper)
    }
}

fn trim_zero(count: f64, lower: f64, upper: f64, cutoff: f64, keep_below: bool) -> (f64, f64) {
    if keep_below {
        if cutoff <= lower {
            (0.0, 0.0)
        } else if cutoff >= upper {
            (count, (lower + upper) / 2.0)
        } else {
            (
                count * ((cutoff - lower) / (upper - lower)),
                (lower + cutoff) / 2.0,
            )
        }
    } else if cutoff <= lower {
        (count, (lower + upper) / 2.0)
    } else if cutoff >= upper {
        (0.0, 0.0)
    } else {
        (
            count * ((upper - cutoff) / (upper - lower)),
            (cutoff + upper) / 2.0,
        )
    }
}

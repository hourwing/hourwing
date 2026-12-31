use crate::aggregate::{float_order, quantile_out_of_range};
use crate::annotations::{AnnotationSink, BucketRepair};
use crate::math::madd;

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
        let (prev_bound, prev_count) = coalesced[index - 1];
        start = prev_bound;
        count -= prev_count;
        rank = madd(q, observations, -prev_count);
    }
    madd(end - start, rank / count, start)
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::aggregate::format_float;

    struct QuantileRoundingCase {
        q: f64,
        lower: f64,
        upper: f64,
        prev_count: f64,
        bucket_count: f64,
        total: f64,
        arm64_v: &'static str,
        generic_v: &'static str,
    }

    #[test]
    fn classic_quantile_interpolation_matches_go_rounding_for_195_ulp_cases() {
        let cases = [
            QuantileRoundingCase {
                q: 0.5,
                lower: 0.0129746337890625,
                upper: 0.01946195068359375,
                prev_count: 0.5882352941176471,
                bucket_count: 5.976470588235294,
                total: 11.16470588235294,
                arm64_v: "0.018987441696766683",
                generic_v: "0.01898744169676668",
            },
            QuantileRoundingCase {
                q: 0.5,
                lower: 0.043789389038085935,
                upper: 0.0656840835571289,
                prev_count: 5.823392390767276,
                bucket_count: 11.258558622150067,
                total: 12.164419660713866,
                arm64_v: "0.04483199353899275",
                generic_v: "0.04483199353899274",
            },
            QuantileRoundingCase {
                q: 0.5,
                lower: 0.043789389038085935,
                upper: 0.0656840835571289,
                prev_count: 4.882295502405854,
                bucket_count: 7.141092457735791,
                total: 11.105751697038858,
                arm64_v: "0.050289376473426815",
                generic_v: "0.05028937647342682",
            },
        ];

        for case in cases {
            let arm64_bits = case.arm64_v.parse::<f64>().unwrap().to_bits();
            let generic_bits = case.generic_v.parse::<f64>().unwrap().to_bits();
            assert_eq!(arm64_bits.abs_diff(generic_bits), 1);

            let split_rank = case.q * case.total - case.prev_count;
            let split_q = case.lower
                + (case.upper - case.lower) * (split_rank / (case.bucket_count - case.prev_count));
            assert_eq!(split_q.to_bits(), generic_bits);
            assert_eq!(format_float(split_q), case.generic_v);

            let got = bucket_quantile(
                case.q,
                vec![
                    (case.lower, case.prev_count),
                    (case.upper, case.bucket_count),
                    (f64::INFINITY, case.total),
                ],
            );
            let (expected_v, expected_bits) = if cfg!(target_arch = "aarch64") {
                (case.arm64_v, arm64_bits)
            } else {
                (case.generic_v, generic_bits)
            };
            assert_eq!(got.to_bits(), expected_bits);
            assert_eq!(format_float(got), expected_v);
        }
    }

    #[test]
    fn classic_quantile_rank_subtraction_matches_go_fnmsub_rounding() {
        let cases = [
            QuantileRoundingCase {
                q: 0.9,
                lower: 0.025,
                upper: 0.05,
                prev_count: 5.976470588235294,
                bucket_count: 10.5,
                total: 11.16470588235294,
                arm64_v: "0.04750325097529259",
                generic_v: "0.047503250975292594",
            },
            QuantileRoundingCase {
                q: 0.99,
                lower: 0.1,
                upper: 0.2,
                prev_count: 13.1,
                bucket_count: 13.6,
                total: 13.7,
                arm64_v: "0.1925999999999999",
                generic_v: "0.19259999999999985",
            },
        ];

        for case in cases {
            let arm64_bits = case.arm64_v.parse::<f64>().unwrap().to_bits();
            let generic_bits = case.generic_v.parse::<f64>().unwrap().to_bits();
            assert_ne!(arm64_bits, generic_bits);

            let split_rank = (case.q * case.total) - case.prev_count;
            let split_q = case.lower
                + (case.upper - case.lower) * (split_rank / (case.bucket_count - case.prev_count));
            assert_eq!(split_q.to_bits(), generic_bits);
            assert_eq!(format_float(split_q), case.generic_v);
            let interp_only_fma = (case.upper - case.lower).mul_add(
                split_rank / (case.bucket_count - case.prev_count),
                case.lower,
            );
            assert_ne!(interp_only_fma.to_bits(), arm64_bits);

            let got = bucket_quantile(
                case.q,
                vec![
                    (case.lower, case.prev_count),
                    (case.upper, case.bucket_count),
                    (f64::INFINITY, case.total),
                ],
            );
            let (expected_v, expected_bits) = if cfg!(target_arch = "aarch64") {
                (case.arm64_v, arm64_bits)
            } else {
                (case.generic_v, generic_bits)
            };
            assert_eq!(got.to_bits(), expected_bits);
            assert_eq!(format_float(got), expected_v);
        }
    }
}

//! Partial aggregation accumulators for floats, native histograms, extrema, and top-k/bottom-k.

use super::{PushdownError, QueryMemoryBudget, SymbolId, SymbolResolver};
use crate::aggregate::sort_value_order;
use crate::histogram::arithmetic::{
    deltas, indexed, intersection, lower_bound, merge_hint, pack, upper_bound,
};
use crate::{Error, Result};
use hourwing_remote::histogram::{Histogram, HistogramCounts, ResetHint, CUSTOM_BUCKETS_SCHEMA};
use std::cmp::Ordering;
use std::collections::BTreeMap;

pub(crate) const BUCKET_NODE_BYTES: usize = 48;

const FLAG_NAN: u8 = 1 << 0;
const FLAG_POS_INF: u8 = 1 << 1;
const FLAG_NEG_INF: u8 = 1 << 2;
const FLAG_OVERFLOWED: u8 = 1 << 3;
pub(crate) const VALID_FLOAT_FLAGS_MASK: u8 =
    FLAG_NAN | FLAG_POS_INF | FLAG_NEG_INF | FLAG_OVERFLOWED;

#[inline]
pub(crate) fn two_sum(a: f64, b: f64) -> (f64, f64) {
    let s = a + b;
    if !s.is_finite() {
        return (s, 0.0);
    }
    let err = if a.abs() >= b.abs() {
        (a - s) + b
    } else {
        (b - s) + a
    };
    (s, err)
}

#[inline]
pub(crate) fn dd_add_pair(hi: f64, lo: f64, x: f64) -> (f64, f64) {
    let (s, e) = two_sum(hi, x);
    if !s.is_finite() {
        return (s, 0.0);
    }
    two_sum(s, lo + e)
}

#[inline]
pub(crate) fn dd_merge_pair(hi_a: f64, lo_a: f64, hi_b: f64, lo_b: f64) -> (f64, f64) {
    let (s, e1) = two_sum(hi_a, hi_b);
    if !s.is_finite() {
        return (s, 0.0);
    }
    two_sum(s, (lo_a + lo_b) + e1)
}

/// Lossless double-double partial state for PromQL `sum` and `avg` over float samples.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct FloatPartial {
    pub count: u64,
    pub sum: f64,
    pub correction: f64,
    pub mean: f64,
    pub mean_c: f64,
    pub flags: u8,
}

impl Default for FloatPartial {
    fn default() -> Self {
        Self::new()
    }
}

impl FloatPartial {
    pub const fn new() -> Self {
        Self {
            count: 0,
            sum: 0.0,
            correction: 0.0,
            mean: 0.0,
            mean_c: 0.0,
            flags: 0,
        }
    }

    pub fn push(&mut self, x: f64) {
        self.count = self.count.saturating_add(1);
        if x.is_nan() {
            self.flags |= FLAG_NAN;
            return;
        }
        if x.is_infinite() {
            if x.is_sign_positive() {
                self.flags |= FLAG_POS_INF;
            } else {
                self.flags |= FLAG_NEG_INF;
            }
            return;
        }
        if (self.flags & FLAG_OVERFLOWED) == 0 {
            let prev_sum = self.sum;
            let prev_corr = self.correction;
            let (next_s, next_c) = dd_add_pair(prev_sum, prev_corr, x);
            if next_s.is_infinite() {
                self.flags |= FLAG_OVERFLOWED;
                let n = self.count as f64;
                let n_prev = (self.count - 1) as f64;
                let q = n_prev / n;
                self.mean = (prev_sum / n_prev) * q;
                self.mean_c = (prev_corr / n_prev) * q;
                crate::aggregate::compensated_add(&mut self.mean, &mut self.mean_c, x / n);
                self.sum = next_s;
                self.correction = 0.0;
            } else {
                self.sum = next_s;
                self.correction = next_c;
            }
        } else {
            let n = self.count as f64;
            let q = (n - 1.0) / n;
            self.mean *= q;
            self.mean_c *= q;
            crate::aggregate::compensated_add(&mut self.mean, &mut self.mean_c, x / n);
            self.sum += x;
        }
    }

    pub fn merge(&mut self, rhs: &Self) {
        if rhs.count == 0 {
            return;
        }
        if self.count == 0 {
            *self = *rhs;
            return;
        }
        let n1 = self.count;
        let n2 = rhs.count;
        let total_n = n1.saturating_add(n2);
        let special = (self.flags | rhs.flags) & (FLAG_NAN | FLAG_POS_INF | FLAG_NEG_INF);

        if ((self.flags | rhs.flags) & FLAG_OVERFLOWED) == 0 {
            let (ms, mc) = dd_merge_pair(self.sum, self.correction, rhs.sum, rhs.correction);
            if !ms.is_infinite() {
                self.sum = ms;
                self.correction = mc;
                self.count = total_n;
                self.flags = special;
                return;
            }
        }

        let nf = total_n as f64;
        let (m1, mc1) = if (self.flags & FLAG_OVERFLOWED) != 0 {
            let w1 = n1 as f64 / nf;
            (self.mean * w1, self.mean_c * w1)
        } else {
            (self.sum / nf, self.correction / nf)
        };
        let (m2, mc2) = if (rhs.flags & FLAG_OVERFLOWED) != 0 {
            let w2 = n2 as f64 / nf;
            (rhs.mean * w2, rhs.mean_c * w2)
        } else {
            (rhs.sum / nf, rhs.correction / nf)
        };
        let (mean, mean_c) = dd_merge_pair(m1, mc1, m2, mc2);
        self.sum += rhs.sum;
        self.correction = 0.0;
        self.mean = mean;
        self.mean_c = mean_c;
        self.count = total_n;
        self.flags = special | FLAG_OVERFLOWED;
    }

    pub fn finalize(self, is_avg: bool) -> f64 {
        if (self.flags & FLAG_NAN) != 0 {
            return f64::NAN;
        }
        let pos_inf = (self.flags & FLAG_POS_INF) != 0;
        let neg_inf = (self.flags & FLAG_NEG_INF) != 0;
        if pos_inf && neg_inf {
            return f64::NAN;
        }
        if pos_inf {
            return f64::INFINITY;
        }
        if neg_inf {
            return f64::NEG_INFINITY;
        }
        if is_avg {
            if self.count == 0 {
                return f64::NAN;
            }
            if (self.flags & FLAG_OVERFLOWED) != 0 {
                self.mean + self.mean_c
            } else {
                let n = self.count as f64;
                self.sum / n + self.correction / n
            }
        } else {
            self.sum + self.correction
        }
    }
}

pub(crate) type CompBucketSide = BTreeMap<i64, (f64, f64)>;

/// Sample-count-weighted mean fallback populated whenever unscaled native histogram addition
/// overflows `f64::MAX`, matching `histogram::arithmetic::aggregate`'s `total.overflowed()` path.
#[derive(Debug, Clone)]
pub struct HistogramMeanState {
    pub zero: f64,
    pub zero_c: f64,
    pub count: f64,
    pub count_c: f64,
    pub sum: f64,
    pub sum_c: f64,
    pub positive: CompBucketSide,
    pub negative: CompBucketSide,
}

impl HistogramMeanState {
    pub fn estimated_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
            + (self.positive.len() + self.negative.len()) * BUCKET_NODE_BYTES
    }

    fn flush_bucket_corrections(&mut self) {
        self.zero += self.zero_c;
        self.zero_c = 0.0;
        for side in [&mut self.positive, &mut self.negative] {
            for (_, (val, corr)) in side.iter_mut() {
                *val += *corr;
                *corr = 0.0;
            }
        }
    }

    fn combine_weighted(lhs: &HistogramPartial, rhs: &HistogramPartial, total_n: u64) -> Self {
        let nf = total_n.max(1) as f64;
        let w_lhs = (lhs.sample_count as f64) / nf;
        let w_rhs = (rhs.sample_count as f64) / nf;

        let scale_pair = |v: f64, c: f64, has_mean: bool, weight: f64| -> (f64, f64) {
            if has_mean {
                (v * weight, c * weight)
            } else {
                (v / nf, c / nf)
            }
        };

        let (lz, lzc, lc, lcc, ls, lsc, lpos, lneg, l_has) = match &lhs.mean_fallback {
            Some(m) => (
                m.zero,
                m.zero_c,
                m.count,
                m.count_c,
                m.sum,
                m.sum_c,
                &m.positive,
                &m.negative,
                true,
            ),
            None => (
                lhs.zero,
                lhs.zero_c,
                lhs.count,
                lhs.count_c,
                lhs.sum,
                lhs.sum_c,
                &lhs.positive,
                &lhs.negative,
                false,
            ),
        };
        let (rz, rzc, rc, rcc, rs, rsc, rpos, rneg, r_has) = match &rhs.mean_fallback {
            Some(m) => (
                m.zero,
                m.zero_c,
                m.count,
                m.count_c,
                m.sum,
                m.sum_c,
                &m.positive,
                &m.negative,
                true,
            ),
            None => (
                rhs.zero,
                rhs.zero_c,
                rhs.count,
                rhs.count_c,
                rhs.sum,
                rhs.sum_c,
                &rhs.positive,
                rhs.negative_ref(),
                false,
            ),
        };

        let (az, azc) = scale_pair(lz, lzc, l_has, w_lhs);
        let (bz, bzc) = scale_pair(rz, rzc, r_has, w_rhs);
        let (zero, zero_c) = dd_merge_pair(az, azc, bz, bzc);

        let (ac, acc) = scale_pair(lc, lcc, l_has, w_lhs);
        let (bc, bcc) = scale_pair(rc, rcc, r_has, w_rhs);
        let (count, count_c) = dd_merge_pair(ac, acc, bc, bcc);

        let (asum, asumc) = scale_pair(ls, lsc, l_has, w_lhs);
        let (bsum, bsumc) = scale_pair(rs, rsc, r_has, w_rhs);
        let (sum, sum_c) = dd_merge_pair(asum, asumc, bsum, bsumc);

        let merge_sides = |left_map: &CompBucketSide, right_map: &CompBucketSide| {
            let mut out = CompBucketSide::new();
            for (&idx, &(v, c)) in left_map {
                out.insert(idx, scale_pair(v, c, l_has, w_lhs));
            }
            for (&idx, &(v, c)) in right_map {
                let (sv, sc) = scale_pair(v, c, r_has, w_rhs);
                let entry = out.entry(idx).or_insert((0.0, 0.0));
                *entry = dd_merge_pair(entry.0, entry.1, sv, sc);
            }
            out
        };

        Self {
            zero,
            zero_c,
            count,
            count_c,
            sum,
            sum_c,
            positive: merge_sides(lpos, rpos),
            negative: merge_sides(lneg, rneg),
        }
    }
}

fn coarsen_bucket_side(side: &mut CompBucketSide, current_schema: i32, target_schema: i32) {
    if target_schema >= current_schema {
        return;
    }
    let diff = i64::from(current_schema) - i64::from(target_schema);
    let old = std::mem::take(side);
    let mut remapped = CompBucketSide::new();
    for (index, (v, c)) in old {
        let base = index.saturating_sub(1);
        let shifted = if diff >= 63 {
            if base < 0 {
                -1
            } else {
                0
            }
        } else {
            base >> (diff as u32)
        };
        let target = shifted.saturating_add(1);
        let entry = remapped.entry(target).or_insert((0.0, 0.0));
        *entry = dd_merge_pair(entry.0, entry.1, v, c);
    }
    *side = remapped;
}

fn remap_custom_side(side: &mut CompBucketSide, old_bounds: &[f64], new_bounds: &[f64]) {
    let old_pos = std::mem::take(side);
    let mut remapped = CompBucketSide::new();
    for (index, (v, c)) in old_pos {
        let upper = if index < 0 {
            f64::NEG_INFINITY
        } else {
            old_bounds
                .get(index as usize)
                .copied()
                .unwrap_or(f64::INFINITY)
        };
        let target = new_bounds.partition_point(|&bound| bound < upper) as i64;
        let entry = remapped.entry(target).or_insert((0.0, 0.0));
        *entry = dd_merge_pair(entry.0, entry.1, v, c);
    }
    *side = remapped;
}

fn fold_zero_side(
    side: &mut CompBucketSide,
    schema: i32,
    threshold: f64,
    zero: &mut f64,
    zero_c: &mut f64,
) {
    side.retain(|&i, &mut (v, c)| {
        if lower_bound(i, schema) >= threshold {
            true
        } else {
            let (zh, zl) = dd_merge_pair(*zero, *zero_c, v, c);
            *zero = zh;
            *zero_c = zl;
            false
        }
    });
}

/// Compensated sparse native histogram partial accumulator for `sum` and `avg`.
///
/// Preserves separate `(value, correction)` pairs on `count`, `zero`, `sum`, and every
/// sparse bucket index, plus an on-demand `mean_fallback` whenever finite unscaled summation
/// overflows `f64::MAX`, matching `histogram::arithmetic::aggregate` bit-for-bit.
#[derive(Debug, Clone)]
pub struct HistogramPartial {
    pub sample_count: u64,
    pub schema: i32,
    pub zero_threshold: f64,
    pub zero: f64,
    pub zero_c: f64,
    pub count: f64,
    pub count_c: f64,
    pub sum: f64,
    pub sum_c: f64,
    pub hint: ResetHint,
    pub bounds: Vec<f64>,
    pub positive: CompBucketSide,
    pub negative: CompBucketSide,
    pub mean_fallback: Option<Box<HistogramMeanState>>,
    pub(crate) tracked_bytes: usize,
}

impl HistogramPartial {
    pub fn from_histogram(
        hist: &Histogram,
        budget: &QueryMemoryBudget,
    ) -> std::result::Result<Self, PushdownError> {
        let (pos_raw, neg_raw) = match &hist.counts {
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
        let positive: CompBucketSide = pos_raw.into_iter().map(|(k, v)| (k, (v, 0.0))).collect();
        let negative: CompBucketSide = neg_raw.into_iter().map(|(k, v)| (k, (v, 0.0))).collect();
        let mut partial = Self {
            sample_count: 1,
            schema: hist.schema,
            zero_threshold: hist.zero_threshold,
            zero: hist.zero_count(),
            zero_c: 0.0,
            count: hist.count(),
            count_c: 0.0,
            sum: hist.sum,
            sum_c: 0.0,
            hint: hist.reset_hint,
            bounds: hist.custom_values.clone(),
            positive,
            negative,
            mean_fallback: None,
            tracked_bytes: 0,
        };
        let bytes = partial.estimated_bytes();
        budget.charge(bytes)?;
        partial.tracked_bytes = bytes;
        Ok(partial)
    }

    pub fn estimated_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
            + self.bounds.len() * std::mem::size_of::<f64>()
            + (self.positive.len() + self.negative.len()) * BUCKET_NODE_BYTES
            + self
                .mean_fallback
                .as_deref()
                .map_or(0, HistogramMeanState::estimated_bytes)
    }

    fn negative_ref(&self) -> &CompBucketSide {
        &self.negative
    }

    fn has_huge_unscaled(&self) -> bool {
        const HUGE_THRESHOLD: f64 = 1e300;
        let huge = |v: f64, c: f64| {
            let s = v + c;
            s.is_infinite() || s.abs() > HUGE_THRESHOLD
        };
        huge(self.count, self.count_c)
            || huge(self.zero, self.zero_c)
            || huge(self.sum, self.sum_c)
            || self.positive.values().any(|&(v, c)| huge(v, c))
            || self.negative.values().any(|&(v, c)| huge(v, c))
    }

    fn into_scaled_for_total(self, total_n: u64) -> Self {
        let nf = total_n.max(1) as f64;
        let w = (self.sample_count as f64) / nf;
        match self.mean_fallback {
            Some(m) => Self {
                sample_count: self.sample_count,
                schema: self.schema,
                zero_threshold: self.zero_threshold,
                zero: m.zero * w,
                zero_c: m.zero_c * w,
                count: m.count * w,
                count_c: m.count_c * w,
                sum: m.sum * w,
                sum_c: m.sum_c * w,
                hint: self.hint,
                bounds: self.bounds,
                positive: m
                    .positive
                    .into_iter()
                    .map(|(k, (v, c))| (k, (v * w, c * w)))
                    .collect(),
                negative: m
                    .negative
                    .into_iter()
                    .map(|(k, (v, c))| (k, (v * w, c * w)))
                    .collect(),
                mean_fallback: None,
                tracked_bytes: 0,
            },
            None => Self {
                sample_count: self.sample_count,
                schema: self.schema,
                zero_threshold: self.zero_threshold,
                zero: self.zero / nf,
                zero_c: self.zero_c / nf,
                count: self.count / nf,
                count_c: self.count_c / nf,
                sum: self.sum / nf,
                sum_c: self.sum_c / nf,
                hint: self.hint,
                bounds: self.bounds,
                positive: self
                    .positive
                    .into_iter()
                    .map(|(k, (v, c))| (k, (v / nf, c / nf)))
                    .collect(),
                negative: self
                    .negative
                    .into_iter()
                    .map(|(k, (v, c))| (k, (v / nf, c / nf)))
                    .collect(),
                mean_fallback: None,
                tracked_bytes: 0,
            },
        }
    }

    pub fn uses_custom_buckets(&self) -> bool {
        self.schema == CUSTOM_BUCKETS_SCHEMA
    }

    fn sync_budget(
        &mut self,
        budget: &QueryMemoryBudget,
    ) -> std::result::Result<(), PushdownError> {
        let desired = self.estimated_bytes();
        if desired > self.tracked_bytes {
            budget.charge(desired - self.tracked_bytes)?;
        } else if desired < self.tracked_bytes {
            budget.release(self.tracked_bytes - desired);
        }
        self.tracked_bytes = desired;
        Ok(())
    }

    pub fn release_all(&mut self, budget: &QueryMemoryBudget) {
        budget.release(self.tracked_bytes);
        self.tracked_bytes = 0;
    }

    fn flush_bucket_corrections(&mut self) {
        self.zero += self.zero_c;
        self.zero_c = 0.0;
        for side in [&mut self.positive, &mut self.negative] {
            for (_, (val, corr)) in side.iter_mut() {
                *val += *corr;
                *corr = 0.0;
            }
        }
        if let Some(m) = &mut self.mean_fallback {
            m.flush_bucket_corrections();
        }
    }

    fn coarsen(&mut self, schema: i32) {
        if schema < self.schema {
            let current = self.schema;
            coarsen_bucket_side(&mut self.positive, current, schema);
            coarsen_bucket_side(&mut self.negative, current, schema);
            if let Some(m) = &mut self.mean_fallback {
                coarsen_bucket_side(&mut m.positive, current, schema);
                coarsen_bucket_side(&mut m.negative, current, schema);
            }
            self.schema = schema;
        }
    }

    fn widen_zero(&mut self, threshold: f64) {
        if threshold <= self.zero_threshold {
            return;
        }
        let mut threshold = threshold;
        loop {
            let before = threshold;
            for side in [&self.positive, &self.negative] {
                for (&i, &(v, c)) in side {
                    if lower_bound(i, self.schema) >= threshold {
                        break;
                    }
                    if v + c != 0.0 {
                        threshold = threshold.max(upper_bound(i, self.schema));
                    }
                }
            }
            if let Some(m) = &self.mean_fallback {
                for side in [&m.positive, &m.negative] {
                    for (&i, &(v, c)) in side {
                        if lower_bound(i, self.schema) >= threshold {
                            break;
                        }
                        if v + c != 0.0 {
                            threshold = threshold.max(upper_bound(i, self.schema));
                        }
                    }
                }
            }
            if threshold == before {
                break;
            }
        }
        fold_zero_side(
            &mut self.positive,
            self.schema,
            threshold,
            &mut self.zero,
            &mut self.zero_c,
        );
        fold_zero_side(
            &mut self.negative,
            self.schema,
            threshold,
            &mut self.zero,
            &mut self.zero_c,
        );
        if let Some(m) = &mut self.mean_fallback {
            fold_zero_side(
                &mut m.positive,
                self.schema,
                threshold,
                &mut m.zero,
                &mut m.zero_c,
            );
            fold_zero_side(
                &mut m.negative,
                self.schema,
                threshold,
                &mut m.zero,
                &mut m.zero_c,
            );
        }
        self.zero_threshold = threshold;
    }

    fn custom_to(&mut self, bounds: &[f64]) {
        if self.bounds == bounds {
            return;
        }
        remap_custom_side(&mut self.positive, &self.bounds, bounds);
        if let Some(m) = &mut self.mean_fallback {
            remap_custom_side(&mut m.positive, &self.bounds, bounds);
        }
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

    /// Fold another `Histogram` into `self`. Returns `Ok(false)` on exponential/custom schema
    /// conflict so caller transitions the group step to `Conflict`.
    pub fn add_histogram(
        &mut self,
        hist: &Histogram,
        budget: &QueryMemoryBudget,
    ) -> std::result::Result<bool, PushdownError> {
        let custom = self.uses_custom_buckets();
        if hist.uses_custom_buckets() != custom {
            return Ok(false);
        }
        let mut rhs = Self::from_histogram(hist, budget)?;
        let res = self.merge_partial(&mut rhs, budget);
        rhs.release_all(budget);
        res
    }

    /// Merge another `HistogramPartial` into `self`. Returns `Ok(false)` on exponential/custom
    /// schema conflict.
    pub fn merge_partial(
        &mut self,
        rhs: &mut Self,
        budget: &QueryMemoryBudget,
    ) -> std::result::Result<bool, PushdownError> {
        let custom = self.uses_custom_buckets();
        if rhs.uses_custom_buckets() != custom {
            return Ok(false);
        }
        let total_n = self.sample_count.saturating_add(rhs.sample_count);
        let layout_differs = self.schema != rhs.schema
            || self.zero_threshold != rhs.zero_threshold
            || self.bounds != rhs.bounds;

        // If layout alignment itself could merge multiple ~1e308 buckets inside a single operand,
        // compute the pre-scaled aligned mean before `self.align(rhs, custom)` runs, matching
        // `histogram::arithmetic::aggregate`'s `scale = true` pass.
        let pre_aligned_mean = if layout_differs
            && (self.mean_fallback.is_some()
                || rhs.mean_fallback.is_some()
                || self.has_huge_unscaled()
                || rhs.has_huge_unscaled())
        {
            let mut lhs_s = self.clone().into_scaled_for_total(total_n);
            let mut rhs_s = rhs.clone().into_scaled_for_total(total_n);
            lhs_s.flush_bucket_corrections();
            rhs_s.flush_bucket_corrections();
            lhs_s.align(&mut rhs_s, custom);
            let (count, count_c) =
                dd_merge_pair(lhs_s.count, lhs_s.count_c, rhs_s.count, rhs_s.count_c);
            let (zero, zero_c) = dd_merge_pair(lhs_s.zero, lhs_s.zero_c, rhs_s.zero, rhs_s.zero_c);
            let (sum, sum_c) = dd_merge_pair(lhs_s.sum, lhs_s.sum_c, rhs_s.sum, rhs_s.sum_c);
            for (lside, rside) in [
                (&mut lhs_s.positive, rhs_s.positive),
                (&mut lhs_s.negative, rhs_s.negative),
            ] {
                for (idx, (rv, rc)) in rside {
                    let entry = lside.entry(idx).or_insert((0.0, 0.0));
                    *entry = dd_merge_pair(entry.0, entry.1, rv, rc);
                }
            }
            Some(HistogramMeanState {
                zero,
                zero_c,
                count,
                count_c,
                sum,
                sum_c,
                positive: lhs_s.positive,
                negative: lhs_s.negative,
            })
        } else {
            None
        };

        if layout_differs {
            // Keep count and sum compensations untouched across bucket coordinate remapping,
            // matching `histogram::arithmetic::aggregate`.
            self.flush_bucket_corrections();
            rhs.flush_bucket_corrections();
            self.align(rhs, custom);
        }

        let next_count = dd_merge_pair(self.count, self.count_c, rhs.count, rhs.count_c);
        let next_zero = dd_merge_pair(self.zero, self.zero_c, rhs.zero, rhs.zero_c);
        let next_sum = dd_merge_pair(self.sum, self.sum_c, rhs.sum, rhs.sum_c);

        let mut merged_pos = self.positive.clone();
        let mut merged_neg = self.negative.clone();
        let mut bucket_overflowed = false;
        for (lhs_side, rhs_side) in [
            (&mut merged_pos, &rhs.positive),
            (&mut merged_neg, &rhs.negative),
        ] {
            for (&idx, &(rv, rc)) in rhs_side {
                let entry = lhs_side.entry(idx).or_insert((0.0, 0.0));
                *entry = dd_merge_pair(entry.0, entry.1, rv, rc);
                bucket_overflowed |= (entry.0 + entry.1).is_infinite();
            }
        }
        if !bucket_overflowed {
            bucket_overflowed = merged_pos
                .values()
                .chain(merged_neg.values())
                .any(|&(v, c)| (v + c).is_infinite());
        }

        let needs_mean = self.mean_fallback.is_some()
            || rhs.mean_fallback.is_some()
            || (next_count.0 + next_count.1).is_infinite()
            || (next_zero.0 + next_zero.1).is_infinite()
            || (next_sum.0 + next_sum.1).is_infinite()
            || bucket_overflowed;

        if needs_mean {
            let combined_mean = match pre_aligned_mean {
                Some(m) => m,
                None => HistogramMeanState::combine_weighted(self, rhs, total_n),
            };
            self.mean_fallback = Some(Box::new(combined_mean));
        }

        self.sample_count = total_n;
        self.hint = merge_hint(self.hint, rhs.hint);
        (self.count, self.count_c) = next_count;
        (self.zero, self.zero_c) = next_zero;
        (self.sum, self.sum_c) = next_sum;
        self.positive = merged_pos;
        self.negative = merged_neg;

        self.sync_budget(budget)?;
        Ok(true)
    }

    pub fn finalize(self, is_avg: bool) -> Result<Histogram> {
        let (count, zero_count, sum, pos_map, neg_map) = if is_avg {
            if let Some(m) = self.mean_fallback {
                let pos_map: BTreeMap<i64, f64> = m
                    .positive
                    .into_iter()
                    .map(|(k, (v, c))| (k, v + c))
                    .collect();
                let neg_map: BTreeMap<i64, f64> = m
                    .negative
                    .into_iter()
                    .map(|(k, (v, c))| (k, v + c))
                    .collect();
                (
                    m.count + m.count_c,
                    m.zero + m.zero_c,
                    m.sum + m.sum_c,
                    pos_map,
                    neg_map,
                )
            } else {
                let divisor = self.sample_count.max(1) as f64;
                let scale = |v: f64, c: f64| (v + c) / divisor;
                let pos_map: BTreeMap<i64, f64> = self
                    .positive
                    .into_iter()
                    .map(|(k, (v, c))| (k, scale(v, c)))
                    .collect();
                let neg_map: BTreeMap<i64, f64> = self
                    .negative
                    .into_iter()
                    .map(|(k, (v, c))| (k, scale(v, c)))
                    .collect();
                (
                    scale(self.count, self.count_c),
                    scale(self.zero, self.zero_c),
                    scale(self.sum, self.sum_c),
                    pos_map,
                    neg_map,
                )
            }
        } else {
            let pos_map: BTreeMap<i64, f64> = self
                .positive
                .into_iter()
                .map(|(k, (v, c))| (k, v + c))
                .collect();
            let neg_map: BTreeMap<i64, f64> = self
                .negative
                .into_iter()
                .map(|(k, (v, c))| (k, v + c))
                .collect();
            (
                self.count + self.count_c,
                self.zero + self.zero_c,
                self.sum + self.sum_c,
                pos_map,
                neg_map,
            )
        };

        let (positive_spans, positive_counts) = pack(pos_map)
            .ok_or_else(|| Error::new("histogram bucket layout cannot be represented"))?;
        let (negative_spans, negative_counts) = pack(neg_map)
            .ok_or_else(|| Error::new("histogram bucket layout cannot be represented"))?;

        Ok(Histogram {
            schema: self.schema,
            zero_threshold: self.zero_threshold,
            sum,
            reset_hint: self.hint,
            positive_spans,
            negative_spans,
            custom_values: self.bounds,
            counts: HistogramCounts::Float {
                count,
                zero_count,
                positive_counts,
                negative_counts,
            },
        })
    }
}

/// Retained tablet-local candidate for `topk(k, ...)` / `bottomk(k, ...)`.
///
/// `labels` is stored sorted by resolved label-name bytes (matching `crate::Labels` `BTreeMap`
/// order) so tie-breaking on equal float values is 100% independent of `SymbolId` numbering.
#[derive(Debug, Clone)]
pub struct TabletRankedCandidate {
    pub value: f64,
    pub labels: Vec<(SymbolId, SymbolId)>,
}

impl TabletRankedCandidate {
    pub fn heap_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
            + self.labels.len() * std::mem::size_of::<(SymbolId, SymbolId)>()
    }
}

/// Compare two byte-sorted `(SymbolId, SymbolId)` label slices using `resolver`, returning
/// `Err(PushdownError::InvalidSymbol)` if any symbol ID cannot be resolved.
pub(crate) fn try_cmp_sorted_symbol_labels(
    lhs: &[(SymbolId, SymbolId)],
    rhs: &[(SymbolId, SymbolId)],
    resolver: &dyn SymbolResolver,
) -> std::result::Result<Ordering, PushdownError> {
    for (&(lk, lv), &(rk, rv)) in lhs.iter().zip(rhs.iter()) {
        if lk != rk {
            let ls = resolver
                .resolve(lk)
                .ok_or(PushdownError::InvalidSymbol(lk))?;
            let rs = resolver
                .resolve(rk)
                .ok_or(PushdownError::InvalidSymbol(rk))?;
            match ls.as_bytes().cmp(rs.as_bytes()) {
                Ordering::Equal => {}
                non_eq => return Ok(non_eq),
            }
        }
        if lv != rv {
            let ls = resolver
                .resolve(lv)
                .ok_or(PushdownError::InvalidSymbol(lv))?;
            let rs = resolver
                .resolve(rv)
                .ok_or(PushdownError::InvalidSymbol(rv))?;
            match ls.as_bytes().cmp(rs.as_bytes()) {
                Ordering::Equal => {}
                non_eq => return Ok(non_eq),
            }
        }
    }
    Ok(lhs.len().cmp(&rhs.len()))
}

/// Bounded `k`-best candidate buffer for a single `(group, step)` on a tablet.
#[derive(Debug, Default, Clone)]
pub struct BoundedRankBuffer {
    /// Kept sorted in PromQL rank order (`candidates[0]` best, `candidates.last()` worst).
    pub candidates: Vec<TabletRankedCandidate>,
}

impl BoundedRankBuffer {
    #[allow(clippy::too_many_arguments)]
    pub fn try_insert(
        &mut self,
        k: usize,
        is_topk: bool,
        value: f64,
        raw_labels: &[(SymbolId, SymbolId)],
        empty_sym: Option<SymbolId>,
        resolver: &dyn SymbolResolver,
        canonical_scratch: &mut Vec<(SymbolId, SymbolId)>,
        budget: &QueryMemoryBudget,
    ) -> std::result::Result<(), PushdownError> {
        if k == 0 {
            return Ok(());
        }

        // Fast-path O(1) value check when buffer is already full (`len == k`):
        // avoid sorting/copying `raw_labels` whenever incoming `value` is strictly worse than worst.
        if self.candidates.len() == k {
            if let Some(worst) = self.candidates.last() {
                match sort_value_order(value, worst.value, is_topk) {
                    Ordering::Greater => return Ok(()),
                    Ordering::Equal | Ordering::Less => {}
                }
            }
        }

        // Explicitly validate every `(lk, lv)` against `resolver` so corrupt/unregistered SymbolIds
        // deterministically fail with `Err(PushdownError::InvalidSymbol)` rather than silently skipping.
        canonical_scratch.clear();
        for &(lk, lv) in raw_labels {
            let _k_str = resolver
                .resolve(lk)
                .ok_or(PushdownError::InvalidSymbol(lk))?;
            if Some(lv) == empty_sym {
                continue;
            }
            let v_str = resolver
                .resolve(lv)
                .ok_or(PushdownError::InvalidSymbol(lv))?;
            if v_str.is_empty() {
                continue;
            }
            canonical_scratch.push((lk, lv));
        }
        // All `lk` in `canonical_scratch` are now verified present in `resolver`.
        canonical_scratch.sort_unstable_by(|&(ak, _), &(bk, _)| {
            if ak == bk {
                Ordering::Equal
            } else {
                let a_str = resolver.resolve(ak).unwrap_or("");
                let b_str = resolver.resolve(bk).unwrap_or("");
                a_str.as_bytes().cmp(b_str.as_bytes())
            }
        });

        let cmp_against =
            |cand: &TabletRankedCandidate| -> std::result::Result<Ordering, PushdownError> {
                match sort_value_order(value, cand.value, is_topk) {
                    Ordering::Equal => {
                        try_cmp_sorted_symbol_labels(canonical_scratch, &cand.labels, resolver)
                    }
                    non_eq => Ok(non_eq),
                }
            };

        if self.candidates.len() == k {
            if let Some(worst) = self.candidates.last() {
                if cmp_against(worst)? != Ordering::Less {
                    return Ok(());
                }
            }
            if let Some(evicted) = self.candidates.pop() {
                budget.release(evicted.heap_bytes());
            }
        }

        let mut pos = 0;
        for cand in &self.candidates {
            if cmp_against(cand)? == Ordering::Greater {
                pos += 1;
            } else {
                break;
            }
        }

        let new_cand = TabletRankedCandidate {
            value,
            labels: canonical_scratch.clone(),
        };
        budget.charge(new_cand.heap_bytes())?;
        self.candidates.insert(pos, new_cand);
        Ok(())
    }
}

// SPDX-License-Identifier: Apache-2.0
//! Borrow overlapping ranges from immutable, ordered source series. Each step
//! still asks the source to authorize the actual interval. A cursor never
//! substitutes for a read ticket, coverage check, or cross-query cache.

use super::range::{RangeCall, Window};
use super::{absence_labels, start_time, Evaluator};
use crate::aggregate::{float_order, quantile_out_of_range};
use crate::histogram::{clear_subquery_reset_hint, float, is_stale};
use crate::parser::{expr_key, Expr};
use crate::plan::{selector_bounds, shifted};
use crate::{
    sample_weight, unique, InstantSample, Labels, RangeSeries, Result, Sample, SampleValue, Series,
    SeriesSource, Value,
};
use std::collections::{BTreeMap, HashMap};
use std::mem::size_of;
use std::ops::RangeInclusive;

#[derive(Default)]
pub(super) struct Windows {
    // A selector can yield a different subset or order at each step. Track
    // the immutable source series itself, scoped to the call and this replay.
    cursors: HashMap<(usize, usize), Cursor>,
    subqueries: HashMap<usize, SubqueryWindow>,
    subquery_bytes: usize,
    scratch: usize,
    pub reserved: usize,
}

#[derive(Default)]
struct SubqueryWindow {
    scope: (i64, bool),
    steps: BTreeMap<i64, (Vec<InstantSample>, usize)>,
}

#[derive(Clone, Copy, Default)]
pub(crate) struct Cursor {
    lo: usize,
    hi: usize,
    // Exclusive ends of the last exceptional sample and counter transition.
    // Expiration depends only on the advancing left bound.
    normalize_until: usize,
    histogram_until: usize,
    scan_until: usize,
}

impl Cursor {
    /// The tablet scan and the full evaluator use the same proof. Moving
    /// backwards drops it, so a reread pays for its own input.
    pub(crate) fn advance(
        &mut self,
        samples: &[Sample],
        bounds: std::ops::Range<usize>,
        starts: bool,
        mut admit: impl FnMut(usize, usize) -> Result<()>,
    ) -> Result<()> {
        if bounds.start < self.lo || bounds.end < self.hi {
            *self = Self::default();
        }
        let from = self.hi.max(bounds.start);
        self.lo = bounds.start;
        self.hi = bounds.end;
        for (chunk_idx, chunk) in samples[from..self.hi].chunks(1024).enumerate() {
            let mut weight = 0;
            for (offset, point) in chunk.iter().enumerate() {
                let i = from + chunk_idx * 1024 + offset;
                let stale = is_stale(&point.value);
                if stale || (!starts && point.start_timestamp != 0) {
                    self.normalize_until = i + 1;
                }
                if !stale {
                    weight += sample_weight(&point.value);
                }
                let Some(value) = float(&point.value) else {
                    self.histogram_until = i + 1;
                    continue;
                };
                if i > self.lo {
                    let previous = &samples[i - 1];
                    // float_order also rejects an ordinary NaN following a
                    // number. This proves stable quantile order as well.
                    if float(&previous.value).is_some_and(|v| float_order(value, v).is_lt())
                        || start_time::overlaps(previous, point)
                        || start_time::is_reset(previous, point)
                    {
                        // A reset between i-1 and i expires as soon as i is first.
                        self.scan_until = i;
                    }
                }
            }
            admit(chunk.len(), weight)?;
        }
        Ok(())
    }

    pub(crate) fn reset_free_floats(&self) -> bool {
        self.normalize_until <= self.lo
            && self.histogram_until <= self.lo
            && self.scan_until <= self.lo
    }
}

impl<S: SeriesSource> Evaluator<'_, S> {
    /// A subquery point belongs to the child's aligned grid, independent of
    /// its parent's window bounds. Retain only the intersection between calls.
    /// Scope changes can affect e.g. invariant aggregations and diagnostics.
    pub(super) fn subquery_window(
        &mut self,
        node: usize,
        input: &Expr,
        grid: RangeInclusive<i128>,
        step: i64,
        bounds: RangeInclusive<i64>,
    ) -> Result<Value> {
        let mut window = self.windows.subqueries.remove(&node).unwrap_or_default();
        let scope = (self.scope_start, self.range_scope);
        let (start, end) = bounds.into_inner();
        let same_scope = scope == window.scope;
        self.charge_work(window.steps.len())?;
        window.steps.retain(|&time, (_, bytes)| {
            let keep = same_scope && start < time && time <= end;
            if !keep {
                self.windows.subquery_bytes -= *bytes;
            }
            keep
        });
        window.scope = scope;
        for i in grid {
            self.charge_work(1)?;
            let time = (i * i128::from(step)) as i64;
            if window.steps.contains_key(&time) {
                continue;
            }
            let mut rows = self.eval(input, time)?.vector()?;
            // Include space for tree nodes, retained rows and the transient
            // per-series matrix. Histogram payloads are shared by Arc.
            let mut bytes = 512 + rows.capacity() * size_of::<InstantSample>();
            for row in &mut rows {
                self.charge_work(1)?;
                let weight = sample_weight(&row.value);
                self.charge(weight)?;
                clear_subquery_reset_hint(&mut row.value);
                bytes += 512 + 4 * size_of::<Sample>() + 16 * weight;
                for (key, value) in row.labels.iter() {
                    bytes += 2 * (128 + key.as_bytes().len() + value.len());
                }
            }
            self.windows.subquery_bytes += bytes;
            self.reserve_windows(self.windows.cursors.len(), 0)?;
            window.steps.insert(time, (rows, bytes));
        }
        // Rebuild the visible groups, including the name-removal flag, only
        // from this window. Copying and visiting retained rows still costs work.
        let mut groups: BTreeMap<&Labels, RangeSeries> = BTreeMap::new();
        for (&timestamp, (rows, _)) in &window.steps {
            self.charge_work(1)?;
            for chunk in rows.chunks(1024) {
                self.charge_work(chunk.len())?;
                for row in chunk {
                    let series = groups.entry(&row.labels).or_insert_with(|| RangeSeries {
                        labels: row.labels.clone(),
                        drop_name: false,
                        samples: Vec::new(),
                        window_start: start,
                        window_end: end,
                    });
                    series.drop_name |= row.drop_name;
                    series.samples.push(Sample {
                        start_timestamp: 0,
                        timestamp,
                        value: row.value.clone(),
                    });
                }
            }
        }
        let matrix = groups.into_values().collect();
        self.windows.subqueries.insert(node, window);
        Ok(Value::Matrix(matrix))
    }

    pub(super) fn try_windows(
        &mut self,
        name: &str,
        args: &[Expr],
        node: usize,
        position: usize,
        t: i64,
    ) -> Result<Option<Value>> {
        let (input, quantile) = match args {
            [input]
                if crate::pushdown::SeriesLocalRangeFn::from_name(name).is_some()
                    || matches!(
                        name,
                        "stddev_over_time" | "stdvar_over_time" | "absent_over_time" | "deriv"
                    ) =>
            {
                (input, None)
            }
            [q, input] if name == "quantile_over_time" => {
                let Expr::Number(q) = q.without_parens() else {
                    return Ok(None);
                };
                (input, Some(*q))
            }
            [input, horizon]
                if name == "predict_linear"
                    && matches!(horizon.without_parens(), Expr::Number(_)) =>
            {
                (input, None)
            }
            _ => return Ok(None),
        };
        let selector = input.without_parens();
        let Expr::Selector {
            matchers,
            range: Some(width),
            timing,
            ..
        } = selector
        else {
            return Ok(None);
        };
        if timing.range_modifier.is_some() || self.stats_selectors.contains(&expr_key(selector)) {
            return Ok(None);
        }
        let bound = self.durations.get(timing, Some(*width), None);
        let end = shifted(t, timing.at, bound.offset, self.query_start, self.query_end)?;
        let bounds = selector_bounds(end, bound.range, None, self.lookback)?;
        let start = *bounds.start();
        if start < end {
            self.source.check_read_window(start + 1, end, None)?;
        }
        self.charge_work(args.len())?;
        let selected = self
            .source
            .select_with_checkpoint(matchers, start, end, &mut |work| self.charge_work(work))?;
        let call = RangeCall {
            name,
            node,
            timestamp: t,
            scalar_param: if name == "predict_linear" {
                Some((self.eval(&args[1], t)?.scalar()?, position))
            } else {
                quantile.map(|q| (q, position))
            },
            second_scalar_param: None,
            modifier: None,
            position,
        };
        let mut out = Vec::new();
        let mut present = false;
        let mut scratch = Vec::new();
        let mut ranks = Vec::new();
        for series in selected {
            self.charge_work(1)?;
            let cursor = self.advance_window(node, series, start, end)?;
            let raw = &series.samples[cursor.lo..cursor.hi];
            if raw.is_empty() {
                continue;
            }
            let normalize = cursor.normalize_until > cursor.lo;
            let histograms = cursor.histogram_until > cursor.lo;
            let scratch_len = if normalize { raw.len() } else { 0 };
            let rank_len = if quantile.is_some_and(|q| q > 0.0 && q < 1.0)
                && !histograms
                && !cursor.reset_free_floats()
            {
                raw.len()
            } else {
                0
            };
            let scratch_bytes = scratch_len.max(scratch.capacity()) * size_of::<Sample>()
                + rank_len.max(ranks.capacity()) * size_of::<(usize, f64)>()
                + if name == "avg_over_time" || (histograms && quantile.is_some()) {
                    raw.len() * size_of::<f64>()
                } else {
                    0
                };
            self.reserve_windows(self.windows.cursors.len(), scratch_bytes)?;
            let samples = if normalize {
                self.charge_work(raw.len())?;
                scratch.clear();
                scratch.reserve_exact(raw.len());
                for chunk in raw.chunks(1024) {
                    self.check_deadline()?;
                    for sample in chunk.iter().filter(|p| !is_stale(&p.value)) {
                        let mut sample = sample.clone();
                        if !self.use_start_timestamps {
                            sample.start_timestamp = 0;
                        }
                        scratch.push(sample);
                    }
                }
                scratch.as_slice()
            } else {
                raw
            };
            if samples.is_empty() {
                continue;
            }
            present = true;
            if name == "absent_over_time" {
                continue;
            }
            let window = Window {
                labels: &series.labels,
                samples,
                window_start: start,
                window_end: end,
                reset_free_floats: cursor.reset_free_floats(),
            };
            self.charge_work(1)?;
            let value = if window.reset_free_floats && name == "resets" {
                Some(SampleValue::Float(0.0))
            } else if let Some(q) =
                quantile.filter(|q| !histograms && quantile_out_of_range(*q).is_none())
            {
                let values = samples.iter().filter_map(|s| float(&s.value));
                let value = if window.reset_free_floats {
                    // Already sorted in the stable order used by the kernel.
                    let rank = q * (samples.len() - 1) as f64;
                    let lo = rank.floor() as usize;
                    let weight = rank - rank.floor();
                    let low = float(&samples[lo].value).unwrap_or(f64::NAN);
                    if weight == 0.0 {
                        low
                    } else {
                        let high = float(&samples[(lo + 1).min(samples.len() - 1)].value)
                            .unwrap_or(f64::NAN);
                        low * (1.0 - weight) + high * weight
                    }
                } else if q == 0.0 {
                    self.charge_work(samples.len())?;
                    values
                        .min_by(|a, b| float_order(*a, *b))
                        .unwrap_or(f64::NAN)
                } else if q == 1.0 {
                    self.charge_work(samples.len())?;
                    values
                        .max_by(|a, b| float_order(*a, *b))
                        .unwrap_or(f64::NAN)
                } else {
                    // Linear selection plus one pass over the upper partition.
                    self.charge_work(samples.len().saturating_mul(2))?;
                    ranks.clear();
                    ranks.reserve_exact(samples.len());
                    ranks.extend(values.enumerate());
                    select_quantile(q, &mut ranks)
                };
                Some(SampleValue::Float(value))
            } else {
                let fast_rate =
                    window.reset_free_floats && matches!(name, "rate" | "increase" | "delta");
                if !fast_rate
                    && !matches!(
                        name,
                        "irate"
                            | "idelta"
                            | "count_over_time"
                            | "present_over_time"
                            | "last_over_time"
                            | "first_over_time"
                    )
                {
                    self.charge_work(samples.len())?;
                }
                self.range_function(&window, &call)?
            };
            if let Some(value) = value {
                out.push(InstantSample {
                    drop_name: !matches!(name, "first_over_time" | "last_over_time"),
                    labels: series.labels.clone(),
                    value,
                });
            }
        }
        if name == "absent_over_time" && !present {
            self.charge(1)?;
            out.push(InstantSample {
                drop_name: false,
                labels: absence_labels(input),
                value: SampleValue::Float(1.0),
            });
        }
        unique(&out)?;
        Ok(Some(Value::Vector(out)))
    }

    fn reserve_windows(&mut self, count: usize, scratch: usize) -> Result<()> {
        // Allow spare hash buckets and control bytes. Only the high-water
        // reservation is kept, and it is released on every range exit.
        self.windows.scratch = self.windows.scratch.max(scratch);
        let bytes = count
            .saturating_mul(3 * size_of::<((usize, usize), Cursor)>())
            .saturating_add(self.windows.scratch)
            .saturating_add(self.windows.subquery_bytes);
        if bytes > self.windows.reserved {
            self.source.reserve_window_bytes(bytes)?;
            self.windows.reserved = bytes;
        }
        Ok(())
    }

    fn advance_window(
        &mut self,
        node: usize,
        series: &Series,
        start: i64,
        end: i64,
    ) -> Result<Cursor> {
        let key = (node, std::ptr::from_ref(series) as usize);
        let samples = &series.samples;
        let mut cursor = self.windows.cursors.get(&key).copied().unwrap_or_default();
        // Re-entering an earlier subquery interval must re-admit its input.
        if (cursor.lo > 0 && samples[cursor.lo - 1].timestamp > start)
            || (cursor.hi > 0 && samples[cursor.hi - 1].timestamp > end)
        {
            cursor = Cursor::default();
        }
        let lo = cursor.lo + samples[cursor.lo..].partition_point(|p| p.timestamp <= start);
        let from = cursor.hi.max(lo);
        let hi = from + samples[from..].partition_point(|p| p.timestamp <= end);
        cursor.advance(
            samples,
            lo..hi,
            self.use_start_timestamps,
            |work, weight| {
                self.charge_work(work)?;
                self.charge(weight)
            },
        )?;
        if lo == hi && !self.windows.cursors.contains_key(&key) {
            return Ok(cursor);
        }
        if !self.windows.cursors.contains_key(&key) {
            self.reserve_windows(self.windows.cursors.len() + 1, 0)?;
        }
        self.windows.cursors.insert(key, cursor);
        Ok(cursor)
    }
}

// Match the stable sort's handling of NaNs and equal, oppositely signed zeros.
// Only the two ranks bracketing q are observable.
fn select_quantile(q: f64, values: &mut [(usize, f64)]) -> f64 {
    if values.is_empty() {
        return f64::NAN;
    }
    let rank = q * (values.len() - 1) as f64;
    let lower = rank.floor() as usize;
    let weight = rank - rank.floor();
    let compare =
        |a: &(usize, f64), b: &(usize, f64)| float_order(a.1, b.1).then_with(|| a.0.cmp(&b.0));
    let (_, low, upper) = values.select_nth_unstable_by(lower, compare);
    if weight == 0.0 {
        return low.1;
    }
    let high = upper.iter().min_by(|a, b| compare(a, b)).unwrap_or(low);
    low.1 * (1.0 - weight) + high.1 * weight
}

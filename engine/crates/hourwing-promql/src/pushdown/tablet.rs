//! Tablet-local `u32` `SymbolId` streaming scan and partial aggregation executor.

use super::accum::{BoundedRankBuffer, FloatPartial, HistogramPartial};
use super::codec::{
    ExportedGroupPartial, ExportedRankedCandidate, PartialStepState, TabletPartialBatch,
};
use super::plan::{PartialAggOp, PushdownSpec, SeriesLocalOperand, StepWindow};
use super::{
    InternedGroupKey, InternedSeriesCursor, PushdownError, QueryMemoryBudget, SymbolId,
    SymbolResolver,
};
use crate::eval::{eval_series_window, smooth_instant_sample, RangeCursor, Window};
use crate::histogram::{float, is_stale};
use crate::parser::{Grouping, RangeModifier};
use crate::{MatchOp, Matcher, Sample, SampleValue};
use std::cmp::Ordering;
use std::collections::HashMap;
use std::hash::{BuildHasherDefault, Hasher};
use xxhash_rust::xxh64::Xxh64;

const REGEX_MEMO_SLOTS: usize = 256;
const GROUP_TABLE_ENTRY_OVERHEAD: usize = 48;

#[derive(Default)]
struct Xxh64Hasher(Xxh64);

impl Hasher for Xxh64Hasher {
    fn finish(&self) -> u64 {
        self.0.finish()
    }

    fn write(&mut self, bytes: &[u8]) {
        self.0.update(bytes);
    }
}

type FastMap<K, V> = HashMap<K, V, BuildHasherDefault<Xxh64Hasher>>;

/// Reuse the regular step evaluator for a storage cursor which has already
/// applied the matchers. No group state or prior series survives a call.
pub struct InstantWindow<'a> {
    spec: &'a PushdownSpec,
    samples: Vec<Sample>,
    floats: Vec<f64>,
}

impl<'a> InstantWindow<'a> {
    pub fn new(spec: &'a PushdownSpec) -> Option<Self> {
        (spec.grid.is_instant()
            && spec.effective_steps.len() == 1
            && !spec.step_invariant
            && spec.matchers().is_empty()
            && matches!(spec.operand, SeriesLocalOperand::RangeFunction { .. })
            && matches!(spec.agg_op, PartialAggOp::Min | PartialAggOp::Max))
        .then(|| Self {
            spec,
            samples: Vec::new(),
            floats: Vec::new(),
        })
    }

    pub fn evaluate(&mut self, samples: &[Sample]) -> Result<Option<f64>, PushdownError> {
        let step = &self.spec.effective_steps[0];
        let lower = samples.partition_point(|s| s.timestamp <= step.bounds_start);
        let result = eval_series_at_step(
            &self.spec.operand,
            samples,
            lower,
            step,
            self.spec.grid.lookback,
            self.spec.grid.use_start_timestamps,
            &mut RangeCursor::default(),
            &mut self.samples,
            &mut self.floats,
        )?;
        Ok(result.as_ref().and_then(float))
    }

    pub fn scratch_bytes(&self) -> usize {
        self.samples.capacity() * std::mem::size_of::<Sample>()
            + self.floats.capacity() * std::mem::size_of::<f64>()
    }

    /// On a float-only scan, extrema need neither a Sample matrix nor a
    /// separate non-stale copy. Other functions still use the step evaluator.
    pub fn float_extremum(&self) -> Option<FloatExtremum> {
        FloatExtremum::new(self.spec)
    }
}

/// Execute a `PushdownSpec` against a single tablet's streaming `InternedSeriesCursor` and
/// `SymbolResolver`, enforcing `budget` at every state growth point.
pub fn execute_tablet_partial(
    spec: &PushdownSpec,
    resolver: &dyn SymbolResolver,
    cursor: &mut dyn InternedSeriesCursor,
    budget: &QueryMemoryBudget,
) -> Result<TabletPartialBatch, PushdownError> {
    let num_steps = spec.effective_steps.len();
    let mut working_bytes: usize = 0;

    let mut matchers =
        match CompiledMatchers::compile(spec.matchers(), resolver, budget, &mut working_bytes)? {
            Some(compiled) => compiled,
            None => {
                budget.release(working_bytes);
                return Ok(TabletPartialBatch::empty(
                    spec.agg_op,
                    num_steps,
                    spec.step_invariant,
                ));
            }
        };

    let grouping = CompiledGrouping::compile(&spec.grouping, resolver);
    let min_read_ts = *spec.read_window.start();
    let max_read_ts = *spec.read_window.end();

    let mut group_index: FastMap<InternedGroupKey, usize> = FastMap::default();
    let mut groups: Vec<TabletGroupEntry> = Vec::new();

    // Reusable per-tablet scratch buffers so scanning 1M series allocates zero per-series heap memory.
    let mut key_scratch: Vec<(SymbolId, SymbolId)> = Vec::new();
    let mut sample_scratch: Vec<Sample> = Vec::new();
    let mut float_scratch: Vec<f64> = Vec::new();
    let mut rank_label_scratch: Vec<(SymbolId, SymbolId)> = Vec::new();

    let scan_result: Result<(), PushdownError> = (|| {
        while let Some(series) = cursor.next_series()? {
            // Coarse time-range pruning in two i64 comparisons before touching labels or samples.
            let Some(first_sample) = series.samples.first() else {
                continue;
            };
            let Some(last_sample) = series.samples.last() else {
                continue;
            };
            if first_sample.timestamp > max_read_ts || last_sample.timestamp < min_read_ts {
                continue;
            }

            if !matchers.matches(series.labels, resolver)? {
                continue;
            }

            // Lazily resolve the group slot on the first step that emits a value for this series,
            // then reuse `resolved_group_idx` in O(1) across all subsequent steps!
            let mut resolved_group_idx: Option<usize> = None;
            let mut lower_hint: usize = 0;
            let mut range_cursor = RangeCursor::default();

            for (step_idx, step) in spec.effective_steps.iter().enumerate() {
                if step_idx > 0
                    && step.bounds_start >= spec.effective_steps[step_idx - 1].bounds_start
                {
                    // `bounds_start` is monotonic across steps, so advance `lower_hint` forward.
                    lower_hint += series.samples[lower_hint..]
                        .partition_point(|p| p.timestamp <= step.bounds_start);
                } else {
                    lower_hint = series
                        .samples
                        .partition_point(|p| p.timestamp <= step.bounds_start);
                }

                let Some(val) = eval_series_at_step(
                    &spec.operand,
                    series.samples,
                    lower_hint,
                    step,
                    spec.grid.lookback,
                    spec.grid.use_start_timestamps,
                    &mut range_cursor,
                    &mut sample_scratch,
                    &mut float_scratch,
                )?
                else {
                    continue;
                };

                // PromQL `min`, `max`, `topk`, and `bottomk` ignore native histograms BEFORE
                // creating groups (`aggregate.rs:266-275`).
                if matches!(
                    spec.agg_op,
                    PartialAggOp::Min
                        | PartialAggOp::Max
                        | PartialAggOp::TopK(_)
                        | PartialAggOp::BottomK(_)
                ) && float(&val).is_none()
                {
                    continue;
                }

                let gidx = match resolved_group_idx {
                    Some(idx) => idx,
                    None => {
                        grouping.project(series.labels, resolver, &mut key_scratch)?;
                        let idx = get_or_insert_group(
                            &mut group_index,
                            &mut groups,
                            &key_scratch,
                            num_steps,
                            budget,
                            &mut working_bytes,
                        )?;
                        resolved_group_idx = Some(idx);
                        idx
                    }
                };

                groups[gidx].steps[step_idx].update(
                    spec.agg_op,
                    val,
                    series.labels,
                    grouping.empty_sym,
                    resolver,
                    &mut rank_label_scratch,
                    budget,
                    &mut working_bytes,
                )?;
            }
        }
        Ok(())
    })();

    if let Err(err) = scan_result {
        release_groups(&mut groups, budget);
        budget.release(working_bytes);
        return Err(err);
    }

    let export_result = export_batch(
        spec.agg_op,
        num_steps,
        spec.step_invariant,
        &mut groups,
        resolver,
    );
    release_groups(&mut groups, budget);
    budget.release(working_bytes);

    let batch = export_result?;
    budget.charge(batch.heap_bytes())?;
    Ok(batch)
}

#[allow(clippy::too_many_arguments)]
fn eval_series_at_step(
    operand: &SeriesLocalOperand,
    samples: &[Sample],
    lower: usize,
    step: &StepWindow,
    lookback: i64,
    use_start_timestamps: bool,
    range_cursor: &mut RangeCursor,
    sample_scratch: &mut Vec<Sample>,
    float_scratch: &mut Vec<f64>,
) -> Result<Option<SampleValue>, PushdownError> {
    match operand {
        SeriesLocalOperand::InstantSelector(sel)
            if sel.range_modifier != Some(RangeModifier::Smoothed) =>
        {
            let upper =
                lower + samples[lower..].partition_point(|p| p.timestamp <= step.bounds_end);
            if upper == 0 {
                return Ok(None);
            }
            let sample = &samples[upper - 1];
            if (sample.timestamp > step.window_start || sample.timestamp == step.shifted_end)
                && !is_stale(&sample.value)
            {
                Ok(Some(sample.value.clone()))
            } else {
                Ok(None)
            }
        }
        SeriesLocalOperand::InstantSelector(_) => {
            let upper =
                lower + samples[lower..].partition_point(|p| p.timestamp <= step.bounds_end);
            let window =
                slice_non_stale(&samples[lower..upper], use_start_timestamps, sample_scratch);
            if window.is_empty() {
                return Ok(None);
            }
            Ok(smooth_instant_sample(window, step.shifted_end)?)
        }
        SeriesLocalOperand::RangeFunction { func, selector } => {
            let upper =
                lower + samples[lower..].partition_point(|p| p.timestamp <= step.bounds_end);
            let reset_free_floats = if selector.range_modifier.is_none()
                && matches!(func.name(), "rate" | "increase" | "delta")
            {
                range_cursor.advance(samples, lower..upper, use_start_timestamps, |_, _| Ok(()))?;
                range_cursor.reset_free_floats()
            } else {
                false
            };
            let raw = &samples[lower..upper];
            let window = Window {
                labels: &crate::Labels::new(),
                samples: if reset_free_floats {
                    raw
                } else {
                    slice_non_stale(raw, use_start_timestamps, sample_scratch)
                },
                window_start: step.window_start,
                window_end: step.shifted_end,
                reset_free_floats,
            };
            Ok(eval_series_window(
                func.name(),
                &window,
                selector.range_modifier,
                lookback,
                float_scratch,
            )?)
        }
    }
}

/// Zero-copy fast path when `use_start_timestamps` is enabled and no stale marker appears in `raw`;
/// falls back to reusing `scratch` without reallocating across series.
fn slice_non_stale<'a>(
    raw: &'a [Sample],
    use_start_timestamps: bool,
    scratch: &'a mut Vec<Sample>,
) -> &'a [Sample] {
    if raw.is_empty() {
        return &[];
    }
    if use_start_timestamps && !raw.iter().any(|s| is_stale(&s.value)) {
        return raw;
    }
    scratch.clear();
    for s in raw {
        if !is_stale(&s.value) {
            scratch.push(Sample {
                timestamp: s.timestamp,
                start_timestamp: if use_start_timestamps {
                    s.start_timestamp
                } else {
                    0
                },
                value: s.value.clone(),
            });
        }
    }
    scratch.as_slice()
}

/// One shifted, left-open min/max window over visible float winners.
pub struct FloatExtremum {
    minimum: bool,
    step: StepWindow,
}

impl FloatExtremum {
    fn new(spec: &PushdownSpec) -> Option<Self> {
        let [step] = spec.effective_steps.as_slice() else {
            return None;
        };
        let SeriesLocalOperand::RangeFunction { func, selector } = &spec.operand else {
            return None;
        };
        if !spec.grid.is_instant()
            || spec.step_invariant
            || spec.grouping.without
            || selector.range_modifier.is_some()
            || !spec.matchers().is_empty()
            || !matches!(spec.agg_op, PartialAggOp::Min | PartialAggOp::Max)
        {
            return None;
        }
        let minimum = match func {
            super::SeriesLocalRangeFn::MinOverTime => true,
            super::SeriesLocalRangeFn::MaxOverTime => false,
            _ => return None,
        };
        Some(Self {
            minimum,
            step: *step,
        })
    }

    /// Preserve the first signed zero on ties. The cursor supplies each
    /// series in timestamp order after resolving duplicate origins.
    pub fn evaluate(&self, points: &[(i64, f64)]) -> Option<f64> {
        points
            .iter()
            .filter_map(|&(ts, v)| {
                (ts > self.step.bounds_start
                    && ts <= self.step.bounds_end
                    && v.to_bits() != crate::STALE_NAN)
                    .then_some(v)
            })
            .reduce(|v, x| {
                if better_extremum(v, x, self.minimum) {
                    x
                } else {
                    v
                }
            })
    }
}

/// Instant float extrema for a cursor that has already checked matchers and
/// projected the canonical, nonempty grouping labels. Reuse the normal group
/// accounting and exporter without building a second matrix for every series.
pub struct ProjectedExtrema<'a> {
    op: PartialAggOp,
    window: FloatExtremum,
    index: FastMap<InternedGroupKey, usize>,
    groups: Vec<TabletGroupEntry>,
    budget: &'a QueryMemoryBudget,
    working: usize,
}

impl<'a> ProjectedExtrema<'a> {
    pub fn new(spec: &PushdownSpec, budget: &'a QueryMemoryBudget) -> Option<Self> {
        Some(Self {
            op: spec.agg_op,
            window: FloatExtremum::new(spec)?,
            index: FastMap::default(),
            groups: Vec::new(),
            budget,
            working: 0,
        })
    }

    pub fn push(
        &mut self,
        key: &[(SymbolId, SymbolId)],
        points: &[(i64, f64)],
    ) -> Result<(), PushdownError> {
        let Some(value) = self.window.evaluate(points) else {
            return Ok(());
        };
        let idx = get_or_insert_group(
            &mut self.index,
            &mut self.groups,
            key,
            1,
            self.budget,
            &mut self.working,
        )?;
        self.groups[idx].steps[0].extremum(self.op, value);
        Ok(())
    }

    pub fn finish(
        mut self,
        resolver: &dyn SymbolResolver,
    ) -> Result<TabletPartialBatch, PushdownError> {
        let batch = export_batch(self.op, 1, false, &mut self.groups, resolver)?;
        let budget = self.budget;
        drop(self);
        budget.charge(batch.heap_bytes())?;
        Ok(batch)
    }
}

impl Drop for ProjectedExtrema<'_> {
    fn drop(&mut self) {
        self.budget.release(self.working);
    }
}

fn better_extremum(current: f64, next: f64, minimum: bool) -> bool {
    current.is_nan()
        || if minimum {
            next < current
        } else {
            next > current
        }
}

struct TabletGroupEntry {
    key: InternedGroupKey,
    steps: Vec<TabletStepAcc>,
}

#[derive(Default)]
enum TabletStepAcc {
    #[default]
    Empty,
    Count(u64),
    GroupPresent,
    Extrema(f64),
    FloatAgg(FloatPartial),
    HistAgg(Box<HistogramPartial>),
    Conflict,
    Ranked(BoundedRankBuffer),
}

impl TabletStepAcc {
    fn extremum(&mut self, op: PartialAggOp, v: f64) {
        match self {
            Self::Empty => *self = Self::Extrema(v),
            Self::Extrema(cur) if better_extremum(*cur, v, op == PartialAggOp::Min) => *cur = v,
            _ => {}
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn update(
        &mut self,
        agg_op: PartialAggOp,
        value: SampleValue,
        raw_labels: &[(SymbolId, SymbolId)],
        empty_sym: Option<SymbolId>,
        resolver: &dyn SymbolResolver,
        rank_scratch: &mut Vec<(SymbolId, SymbolId)>,
        budget: &QueryMemoryBudget,
        _working_bytes: &mut usize,
    ) -> Result<(), PushdownError> {
        match agg_op {
            PartialAggOp::Count => match self {
                Self::Empty => *self = Self::Count(1),
                Self::Count(n) => *n = n.saturating_add(1),
                _ => {}
            },
            PartialAggOp::Group => {
                *self = Self::GroupPresent;
            }
            PartialAggOp::Min | PartialAggOp::Max => {
                let Some(v) = float(&value) else {
                    return Ok(());
                };
                self.extremum(agg_op, v);
            }
            PartialAggOp::Sum | PartialAggOp::Avg => match (self, value) {
                (Self::Conflict, _) => {}
                (slot @ Self::Empty, SampleValue::Float(v)) => {
                    let mut fp = FloatPartial::new();
                    fp.push(v);
                    *slot = Self::FloatAgg(fp);
                }
                (Self::FloatAgg(fp), SampleValue::Float(v)) => {
                    fp.push(v);
                }
                (slot @ Self::FloatAgg(_), SampleValue::Histogram(_)) => {
                    *slot = Self::Conflict;
                }
                (slot @ Self::Empty, SampleValue::Histogram(h)) => {
                    let hp = HistogramPartial::from_histogram(&h, budget)?;
                    *slot = Self::HistAgg(Box::new(hp));
                }
                (slot @ Self::HistAgg(_), SampleValue::Float(_)) => {
                    if let Self::HistAgg(mut hp) = std::mem::replace(slot, Self::Conflict) {
                        hp.release_all(budget);
                    }
                }
                (slot @ Self::HistAgg(_), SampleValue::Histogram(h)) => {
                    let compatible = match slot {
                        Self::HistAgg(hp) => hp.add_histogram(&h, budget)?,
                        _ => true,
                    };
                    if !compatible {
                        if let Self::HistAgg(mut hp) = std::mem::replace(slot, Self::Conflict) {
                            hp.release_all(budget);
                        }
                    }
                }
                _ => {}
            },
            PartialAggOp::TopK(k) | PartialAggOp::BottomK(k) => {
                let Some(v) = float(&value) else {
                    return Ok(());
                };
                let is_topk = matches!(agg_op, PartialAggOp::TopK(_));
                if matches!(self, Self::Empty) {
                    *self = Self::Ranked(BoundedRankBuffer::default());
                }
                if let Self::Ranked(buf) = self {
                    buf.try_insert(
                        k,
                        is_topk,
                        v,
                        raw_labels,
                        empty_sym,
                        resolver,
                        rank_scratch,
                        budget,
                    )?;
                }
            }
        }
        Ok(())
    }
}

fn get_or_insert_group(
    group_index: &mut FastMap<InternedGroupKey, usize>,
    groups: &mut Vec<TabletGroupEntry>,
    key_slice: &[(SymbolId, SymbolId)],
    num_steps: usize,
    budget: &QueryMemoryBudget,
    working_bytes: &mut usize,
) -> Result<usize, PushdownError> {
    if let Some(&idx) = group_index.get(key_slice) {
        return Ok(idx);
    }
    let probe = InternedGroupKey(key_slice.to_vec());
    let entry_bytes = GROUP_TABLE_ENTRY_OVERHEAD
        + std::mem::size_of::<TabletGroupEntry>()
        + probe.heap_bytes() * 2
        + num_steps * std::mem::size_of::<TabletStepAcc>();
    budget.charge(entry_bytes)?;
    *working_bytes = working_bytes.saturating_add(entry_bytes);

    let idx = groups.len();
    let mut steps = Vec::with_capacity(num_steps);
    steps.resize_with(num_steps, TabletStepAcc::default);
    group_index.insert(probe.clone(), idx);
    groups.push(TabletGroupEntry { key: probe, steps });
    Ok(idx)
}

fn release_groups(groups: &mut [TabletGroupEntry], budget: &QueryMemoryBudget) {
    for g in groups {
        for step in &mut g.steps {
            match std::mem::take(step) {
                TabletStepAcc::HistAgg(mut hp) => hp.release_all(budget),
                TabletStepAcc::Ranked(buf) => {
                    for cand in buf.candidates {
                        budget.release(cand.heap_bytes());
                    }
                }
                _ => {}
            }
        }
    }
}

fn intern_export_symbol(
    sym: SymbolId,
    sym_remap: &mut FastMap<SymbolId, u32>,
    exported_symbols: &mut Vec<String>,
    resolver: &dyn SymbolResolver,
) -> Result<u32, PushdownError> {
    if let Some(&idx) = sym_remap.get(&sym) {
        return Ok(idx);
    }
    let text = resolver
        .resolve(sym)
        .ok_or(PushdownError::InvalidSymbol(sym))?;
    let idx = exported_symbols.len() as u32;
    exported_symbols.push(text.to_owned());
    sym_remap.insert(sym, idx);
    Ok(idx)
}

fn export_batch(
    agg_op: PartialAggOp,
    num_steps: usize,
    step_invariant: bool,
    groups: &mut [TabletGroupEntry],
    resolver: &dyn SymbolResolver,
) -> Result<TabletPartialBatch, PushdownError> {
    let mut sym_remap: FastMap<SymbolId, u32> = FastMap::default();
    let mut exported_symbols: Vec<String> = Vec::new();

    let mut exported_groups = Vec::with_capacity(groups.len());
    for group in groups {
        let mut sparse_steps = Vec::new();
        for (step_idx, step_acc) in group.steps.iter_mut().enumerate() {
            let exported_state = match std::mem::take(step_acc) {
                TabletStepAcc::Empty => continue,
                TabletStepAcc::Count(n) => PartialStepState::Count(n),
                TabletStepAcc::GroupPresent => PartialStepState::GroupPresent,
                TabletStepAcc::Extrema(v) => PartialStepState::Extrema(v),
                TabletStepAcc::FloatAgg(fp) => PartialStepState::FloatAgg(fp),
                TabletStepAcc::HistAgg(mut hp) => {
                    // Detach from tablet working budget; ownership moves to `TabletPartialBatch`.
                    hp.tracked_bytes = 0;
                    PartialStepState::HistAgg(hp)
                }
                TabletStepAcc::Conflict => PartialStepState::Conflict,
                TabletStepAcc::Ranked(buf) => {
                    if buf.candidates.is_empty() {
                        continue;
                    }
                    let mut out_cands = Vec::with_capacity(buf.candidates.len());
                    for cand in &buf.candidates {
                        let mut pairs = Vec::with_capacity(cand.labels.len());
                        for &(lk, lv) in &cand.labels {
                            pairs.push((
                                intern_export_symbol(
                                    lk,
                                    &mut sym_remap,
                                    &mut exported_symbols,
                                    resolver,
                                )?,
                                intern_export_symbol(
                                    lv,
                                    &mut sym_remap,
                                    &mut exported_symbols,
                                    resolver,
                                )?,
                            ));
                        }
                        out_cands.push(ExportedRankedCandidate {
                            value: cand.value,
                            labels: pairs,
                        });
                    }
                    // Candidate buffers will be released in `release_groups` by putting `buf` back.
                    *step_acc = TabletStepAcc::Ranked(buf);
                    PartialStepState::Ranked(out_cands)
                }
            };
            sparse_steps.push((step_idx as u32, exported_state));
        }

        if sparse_steps.is_empty() {
            continue;
        }

        let mut key_labels = Vec::with_capacity(group.key.0.len());
        for &(lk, lv) in &group.key.0 {
            key_labels.push((
                intern_export_symbol(lk, &mut sym_remap, &mut exported_symbols, resolver)?,
                intern_export_symbol(lv, &mut sym_remap, &mut exported_symbols, resolver)?,
            ));
        }
        key_labels.sort_unstable_by(|&(ak, _), &(bk, _)| {
            if ak == bk {
                Ordering::Equal
            } else {
                exported_symbols[ak as usize]
                    .as_bytes()
                    .cmp(exported_symbols[bk as usize].as_bytes())
            }
        });

        exported_groups.push(ExportedGroupPartial {
            key_labels,
            steps: sparse_steps,
        });
    }

    Ok(TabletPartialBatch {
        agg_op,
        effective_steps: num_steps as u32,
        step_invariant,
        exported_symbols,
        groups: exported_groups,
    })
}

enum CompiledSingleMatcher<'a> {
    /// Pre-bound `u32` label-name `SymbolId` fast path (`has_reverse_index() == true`).
    Bound {
        name_id: SymbolId,
        empty_id: Option<SymbolId>,
        predicate: SymbolPredicate<'a>,
    },
    /// Fallback when custom `SymbolResolver` has no reverse index.
    Unbound(&'a Matcher),
}

enum SymbolPredicate<'a> {
    AbsentOrEmpty,
    PresentNonEmpty,
    EqSym(SymbolId),
    NeSym(SymbolId),
    Regex {
        matcher: &'a Matcher,
        matches_empty: bool,
        /// Fixed 256-slot direct-mapped `(sym_id, state)` memo table (`0` = empty, `1` = false, `2` = true).
        memo: Box<[(u32, u8); REGEX_MEMO_SLOTS]>,
    },
}

struct CompiledMatchers<'a> {
    checks: Vec<CompiledSingleMatcher<'a>>,
}

impl<'a> CompiledMatchers<'a> {
    fn compile(
        matchers: &'a [Matcher],
        resolver: &dyn SymbolResolver,
        budget: &QueryMemoryBudget,
        working_bytes: &mut usize,
    ) -> Result<Option<Self>, PushdownError> {
        if !resolver.has_reverse_index() {
            return Ok(Some(Self {
                checks: matchers
                    .iter()
                    .map(CompiledSingleMatcher::Unbound)
                    .collect(),
            }));
        }

        let empty_id = resolver.lookup("");
        let mut checks = Vec::with_capacity(matchers.len());
        for m in matchers {
            let Some(name_id) = resolver.lookup(&m.name) else {
                // Label name absent on every series in this tablet -> value is always `""`.
                if m.matches("") {
                    continue;
                }
                return Ok(None);
            };
            let predicate = match m.op {
                MatchOp::Eq => {
                    if m.value.is_empty() {
                        SymbolPredicate::AbsentOrEmpty
                    } else {
                        let Some(val_id) = resolver.lookup(&m.value) else {
                            return Ok(None);
                        };
                        SymbolPredicate::EqSym(val_id)
                    }
                }
                MatchOp::Ne => {
                    if m.value.is_empty() {
                        SymbolPredicate::PresentNonEmpty
                    } else {
                        match resolver.lookup(&m.value) {
                            Some(val_id) => SymbolPredicate::NeSym(val_id),
                            None => continue,
                        }
                    }
                }
                MatchOp::Re | MatchOp::Nre => {
                    let memo_bytes = std::mem::size_of::<[(u32, u8); REGEX_MEMO_SLOTS]>();
                    budget.charge(memo_bytes)?;
                    *working_bytes = working_bytes.saturating_add(memo_bytes);
                    SymbolPredicate::Regex {
                        matcher: m,
                        matches_empty: m.matches(""),
                        memo: Box::new([(0, 0); REGEX_MEMO_SLOTS]),
                    }
                }
            };
            checks.push(CompiledSingleMatcher::Bound {
                name_id,
                empty_id,
                predicate,
            });
        }
        Ok(Some(Self { checks }))
    }

    fn matches(
        &mut self,
        labels: &[(SymbolId, SymbolId)],
        resolver: &dyn SymbolResolver,
    ) -> Result<bool, PushdownError> {
        for check in &mut self.checks {
            match check {
                CompiledSingleMatcher::Bound {
                    name_id,
                    empty_id,
                    predicate,
                } => {
                    let found = labels
                        .iter()
                        .find(|&&(lk, _)| lk == *name_id)
                        .map(|&(_, lv)| lv)
                        .filter(|&lv| Some(lv) != *empty_id);
                    let ok = match predicate {
                        SymbolPredicate::AbsentOrEmpty => found.is_none(),
                        SymbolPredicate::PresentNonEmpty => found.is_some(),
                        SymbolPredicate::EqSym(target) => found == Some(*target),
                        SymbolPredicate::NeSym(target) => found != Some(*target),
                        SymbolPredicate::Regex {
                            matcher,
                            matches_empty,
                            memo,
                        } => match found {
                            None => *matches_empty,
                            Some(vid) => {
                                let slot = &mut memo[(vid.0 as usize) & (REGEX_MEMO_SLOTS - 1)];
                                if slot.0 == vid.0 && slot.1 != 0 {
                                    slot.1 == 2
                                } else {
                                    let text = resolver
                                        .resolve(vid)
                                        .ok_or(PushdownError::InvalidSymbol(vid))?;
                                    let m = matcher.matches(text);
                                    *slot = (vid.0, if m { 2 } else { 1 });
                                    m
                                }
                            }
                        },
                    };
                    if !ok {
                        return Ok(false);
                    }
                }
                CompiledSingleMatcher::Unbound(matcher) => {
                    let mut val_str = "";
                    for &(lk, lv) in labels {
                        let name = resolver
                            .resolve(lk)
                            .ok_or(PushdownError::InvalidSymbol(lk))?;
                        if name == matcher.name {
                            val_str = resolver
                                .resolve(lv)
                                .ok_or(PushdownError::InvalidSymbol(lv))?;
                            break;
                        }
                    }
                    if !matcher.matches(val_str) {
                        return Ok(false);
                    }
                }
            }
        }
        Ok(true)
    }
}

struct CompiledGrouping<'a> {
    raw: &'a Grouping,
    has_reverse: bool,
    empty_sym: Option<SymbolId>,
    /// Pre-mapped `SymbolId`s of `grouping.labels` (sorted for fast small-slice contains).
    listed_ids: Vec<SymbolId>,
    /// Pre-mapped `SymbolId`s of metadata labels (`__name__`, `__type__`, `__unit__`).
    meta_ids: Vec<SymbolId>,
}

impl<'a> CompiledGrouping<'a> {
    fn compile(grouping: &'a Grouping, resolver: &dyn SymbolResolver) -> Self {
        if !resolver.has_reverse_index() {
            return Self {
                raw: grouping,
                has_reverse: false,
                empty_sym: None,
                listed_ids: Vec::new(),
                meta_ids: Vec::new(),
            };
        }
        let mut listed_ids: Vec<SymbolId> = grouping
            .labels
            .iter()
            .filter_map(|name| resolver.lookup(name))
            .collect();
        listed_ids.sort_unstable();
        listed_ids.dedup();

        let mut meta_ids: Vec<SymbolId> = ["__name__", "__type__", "__unit__"]
            .into_iter()
            .filter_map(|name| resolver.lookup(name))
            .collect();
        meta_ids.sort_unstable();
        meta_ids.dedup();

        Self {
            raw: grouping,
            has_reverse: true,
            empty_sym: resolver.lookup(""),
            listed_ids,
            meta_ids,
        }
    }

    fn project(
        &self,
        labels: &[(SymbolId, SymbolId)],
        resolver: &dyn SymbolResolver,
        out: &mut Vec<(SymbolId, SymbolId)>,
    ) -> Result<(), PushdownError> {
        out.clear();
        if !self.raw.without && self.raw.labels.is_empty() {
            // Un-grouped aggregation (e.g. `sum(x)` or `topk(5, x)`): single empty group key `{}`!
            return Ok(());
        }

        if self.has_reverse {
            if !self.raw.without && self.listed_ids.is_empty() {
                return Ok(());
            }
            for &(lk, lv) in labels {
                if Some(lv) == self.empty_sym {
                    continue;
                }
                let keep = if self.raw.without {
                    !self.meta_ids.contains(&lk) && !self.listed_ids.contains(&lk)
                } else {
                    self.listed_ids.contains(&lk)
                };
                if keep {
                    out.push((lk, lv));
                }
            }
        } else {
            for &(lk, lv) in labels {
                let v_str = resolver
                    .resolve(lv)
                    .ok_or(PushdownError::InvalidSymbol(lv))?;
                if v_str.is_empty() {
                    continue;
                }
                let k_str = resolver
                    .resolve(lk)
                    .ok_or(PushdownError::InvalidSymbol(lk))?;
                let in_list = self.raw.labels.iter().any(|n| n == k_str);
                let keep = if self.raw.without {
                    !crate::metadata_label(k_str.as_bytes()) && !in_list
                } else {
                    in_list
                };
                if keep {
                    out.push((lk, lv));
                }
            }
        }

        if out.len() > 1 {
            out.sort_unstable_by_key(|&(lk, _)| lk);
        }
        Ok(())
    }
}

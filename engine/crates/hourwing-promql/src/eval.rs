//! Eager reference evaluator; deliberately independent of storage and networking.
use crate::aggregate::{
    aggregate_annotated, histogram_fraction_annotated, histogram_quantile_annotated,
    quantile_out_of_range, sort_value_order, validate_count_values_label, validate_topk_parameters,
};
use crate::annotations::{invalid_quantile, Annotations};
use crate::histogram::{self, float, is_stale, map_floats};
use crate::parser::{
    expr_key, is_trim, Expr, NodePosition, ParsedQuery, RangeModifier, StringLiteral, Timing, Type,
};
use crate::plan::{selector_bounds, shifted, subquery_grid};
use crate::{
    drop_name, sample_weight, set_label, unique, Error, InstantSample, Labels, MatchOp, Matcher,
    RangeSeries, Result, Sample, SampleValue, SeriesSource, Value,
};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;
use std::time::Instant;

mod binary;
mod extended;
mod info;
mod preflight;
mod quantiles;
mod range;
mod sampling;
mod sort;
mod start_time;
mod timing;
mod windows;
pub use preflight::NeedsStorageSource;
pub use range::extrapolated;
pub(crate) use range::{eval_series_window, Window};
pub use timing::QueryRange;
pub(crate) use windows::Cursor as RangeCursor;

pub(crate) fn check_extended_range_fn(name: &str, modifier: RangeModifier) -> Result<()> {
    extended::check_function(name, modifier)
}

pub(crate) fn smooth_instant_sample(samples: &[Sample], at: i64) -> Result<Option<SampleValue>> {
    let mut annotations = Annotations::default();
    Ok(extended::smooth_sample(samples, at, "", &mut annotations.at(0))?.map(|s| s.value))
}

const MAX_GENERATED_LABEL_BYTES: usize = 65_536;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Selection {
    Value { position: usize },
    Timestamp,
    StartTimestamp,
    ExtendedInput,
}

pub struct Evaluator<'a, S: SeriesSource> {
    pub source: &'a S,
    pub lookback: i64,
    pub subquery_step: i64,
    /// Interpret stored start timestamps for this evaluation.
    pub use_start_timestamps: bool,
    /// Cumulative admitted input, generated and collected samples. Moving a
    /// borrowed window within a retained block does not load that input again.
    pub max_points: usize,
    /// Disable borrowed windows to compare against the materializing evaluator.
    pub reuse_windows: bool,
    windows: windows::Windows,
    /// Maximum points in any one range or subquery time grid.
    pub max_steps: usize,
    /// Cumulative work across the query, including empty steps and scanned samples.
    pub max_eval_steps: usize,
    /// Optional absolute, monotonic deadline. Checks are cooperative. A source
    /// should enforce its own deadline while producing a selection.
    pub deadline: Option<Instant>,
    /// Optional cooperative cancellation flag set when the caller disconnects.
    pub cancel: Option<Arc<std::sync::atomic::AtomicBool>>,
    annotation_positions: HashMap<usize, &'a NodePosition>,
    stats_selectors: HashSet<usize>,
    info_grids: HashMap<usize, info::InfoGrid>,
    sampling_grids: sampling::Grids,
    annotations: Annotations,
    points: usize,
    work: usize,
    query_start: i64,
    durations: crate::parser::BoundDurations,
    query_end: i64,
    query_timing: Option<QueryRange>,
    scope_start: i64,
    range_scope: bool,
    // Only installed while finishing a preplanned classic histogram. The
    // matrix has exact evaluation timestamps, never instant lookback semantics.
    merged_sum: Option<(usize, Arc<Vec<RangeSeries>>)>,
}
impl<'a, S: SeriesSource> Evaluator<'a, S> {
    pub fn new(source: &'a S) -> Self {
        Self {
            source,
            lookback: 300_000,
            subquery_step: 60_000,
            use_start_timestamps: true,
            max_points: 2_000_000,
            reuse_windows: true,
            windows: windows::Windows::default(),
            max_steps: 10_000,
            max_eval_steps: 10_000_000,
            deadline: None,
            cancel: None,
            annotation_positions: HashMap::new(),
            stats_selectors: HashSet::new(),
            info_grids: HashMap::new(),
            sampling_grids: sampling::Grids::default(),
            annotations: Annotations::default(),
            points: 0,
            work: 0,
            query_start: 0,
            durations: Default::default(),
            query_end: 0,
            query_timing: None,
            scope_start: 0,
            range_scope: false,
            merged_sum: None,
        }
    }
    /// Attach the positions belonging to the AST returned by `query.expr()`.
    pub fn with_query_positions(mut self, query: &'a ParsedQuery) -> Self {
        self.annotation_positions = query.annotation_positions();
        self
    }

    /// Warnings and infos from the most recent evaluation, with query positions.
    pub fn annotations(&self, query: &str) -> (Vec<String>, Vec<String>) {
        self.annotations.render(query)
    }

    pub fn instant(&mut self, expr: &Expr, timestamp: i64) -> Result<Value> {
        let result = self.evaluate_instant(expr, timestamp);
        self.release_windows()?;
        result
    }
    fn evaluate_instant(&mut self, expr: &Expr, timestamp: i64) -> Result<Value> {
        self.begin(expr, timestamp, timestamp, 0)?;
        self.prepare_grid(expr, &[timestamp])?;
        let value = self.eval(expr, timestamp)?;
        self.check_deadline()?;
        let result = cleanup(value)?;
        self.check_deadline()?;
        Ok(result)
    }
    pub fn range(&mut self, expr: &Expr, start: i64, end: i64, step: i64) -> Result<Value> {
        self.range_with_timing(expr, QueryRange::from_millis(start, end, step)?)
    }

    /// Evaluate an instant histogram suffix against the same AST, without
    /// reading the input a second time.
    pub fn instant_with_histogram_sum(
        &mut self,
        split: crate::pushdown::HistogramSplit<'_>,
        timestamp: i64,
        merged: Value,
    ) -> Result<Value> {
        let series: Vec<RangeSeries> = merged
            .vector()?
            .into_iter()
            .map(|sample| RangeSeries {
                drop_name: sample.drop_name,
                labels: sample.labels,
                samples: vec![Sample {
                    timestamp,
                    start_timestamp: 0,
                    value: sample.value,
                }],
                window_start: timestamp,
                window_end: timestamp,
            })
            .collect();
        self.merged_sum = Some((expr_key(split.sum), Arc::new(series)));
        let result = self.instant(split.root, timestamp);
        self.merged_sum = None;
        result
    }

    /// Evaluate the suffix against the same AST, without reading the input a
    /// second time. A sparse bucket contributes only at its exact grid points.
    pub fn range_with_histogram_sum(
        &mut self,
        split: crate::pushdown::HistogramSplit<'_>,
        timing: QueryRange,
        merged: Value,
    ) -> Result<Value> {
        let series = merged.matrix()?;
        self.merged_sum = Some((expr_key(split.sum), Arc::new(series)));
        let result = self.range_with_timing(split.root, timing);
        self.merged_sum = None;
        result
    }

    pub fn range_with_timing(&mut self, expr: &Expr, timing: QueryRange) -> Result<Value> {
        let result = self.evaluate_range(expr, timing);
        self.release_windows()?;
        result
    }

    fn release_windows(&mut self) -> Result<()> {
        let reserved = self.windows.reserved;
        self.windows = windows::Windows::default();
        if reserved > 0 {
            self.source.reserve_window_bytes(0)?;
        }
        Ok(())
    }

    fn evaluate_range(&mut self, expr: &Expr, timing: QueryRange) -> Result<Value> {
        let (start, end, step) = timing.grid();
        self.begin(expr, start, end, step)?;
        self.query_timing = Some(timing);
        if !matches!(expr.type_of(), Type::Scalar | Type::Vector) {
            return Err(Error::new(
                "range query requires scalar or instant vector expression",
            ));
        }
        let count = (i128::from(end) - i128::from(start)) / i128::from(step) + 1;
        let count = self.check_grid_size(count, "evaluation step budget exceeded")?;
        self.charge_work(count)?;
        let times: Vec<_> = (0..count as i128)
            .map(|i| (start as i128 + i * step as i128) as i64)
            .collect();
        self.prepare_grid(expr, &times)?;
        let mut groups: BTreeMap<Labels, Vec<Sample>> = BTreeMap::new();
        for t in times {
            let value = self.eval(expr, t)?;
            self.check_deadline()?;
            let vector = match cleanup(value)? {
                Value::Scalar(value) => vec![InstantSample {
                    drop_name: false,
                    labels: Labels::new(),
                    value: SampleValue::Float(value),
                }],
                Value::Vector(v) => v,
                _ => {
                    return Err(Error::new(
                        "range query requires a scalar or instant vector",
                    ))
                }
            };
            self.charge_work(vector.len())?;
            self.charge(vector.iter().map(|s| sample_weight(&s.value)).sum())?;
            for (i, s) in vector.into_iter().enumerate() {
                if i % 1_024 == 0 {
                    self.check_deadline()?;
                }
                groups.entry(s.labels).or_default().push(Sample {
                    start_timestamp: 0,
                    timestamp: t,
                    value: s.value,
                });
            }
        }
        let matrix = groups
            .into_iter()
            .map(|(labels, samples)| RangeSeries {
                drop_name: false,
                labels,
                samples,
                window_start: start,
                window_end: end,
            })
            .collect();
        self.check_deadline()?;
        Ok(Value::Matrix(matrix))
    }
    fn begin(&mut self, expr: &Expr, start: i64, end: i64, step: i64) -> Result<()> {
        self.check_deadline()?;
        self.durations = crate::parser::BoundDurations::new(expr, start, end, step)?;
        if self.lookback < 0 {
            return Err(Error::new("lookback must be nonnegative"));
        }
        self.annotations = Annotations::default();
        self.stats_selectors.clear();
        self.info_grids.clear();
        self.sampling_grids = sampling::Grids::default();
        select_histogram_stats(expr, HistogramStats::Unused, &mut self.stats_selectors);
        self.points = 0;
        self.work = 0;
        self.query_start = start;
        self.query_end = end;
        self.query_timing = None;
        self.scope_start = start;
        self.range_scope = start != end;
        Ok(())
    }
    fn check_deadline(&self) -> Result<()> {
        if self
            .cancel
            .as_ref()
            .is_some_and(|flag| flag.load(std::sync::atomic::Ordering::Relaxed))
        {
            return Err(Error::new("query cancelled"));
        }
        if self
            .deadline
            .is_some_and(|deadline| Instant::now() >= deadline)
        {
            return Err(Error::new("query deadline exceeded"));
        }
        Ok(())
    }
    fn charge_work(&mut self, n: usize) -> Result<()> {
        self.check_deadline()?;
        if n > self.max_eval_steps - self.work {
            return Err(Error::new("evaluation work budget exceeded"));
        }
        self.work += n;
        Ok(())
    }
    fn check_grid_size(&self, count: i128, message: &str) -> Result<usize> {
        if count > self.max_steps as i128 {
            return Err(Error::new(message));
        }
        Ok(count as usize)
    }
    fn charge(&mut self, n: usize) -> Result<()> {
        if n > self.max_points - self.points {
            return Err(Error::new("query sample budget exceeded"));
        }
        self.points += n;
        Ok(())
    }
    /// Prepare operators that need to see the entire time grid before returning a step.
    fn prepare_grid(&mut self, expr: &Expr, times: &[i64]) -> Result<()> {
        self.prepare_grid_for(expr, times, GridNeed::Any)
    }

    fn prepare_grid_for(&mut self, expr: &Expr, times: &[i64], need: GridNeed) -> Result<()> {
        self.charge_work(1)?;
        if times.is_empty() || !needs_grid(expr, need) {
            return Ok(());
        }
        match expr {
            Expr::Aggregate { op, .. } if sampling::is_sampling(op) => {
                self.prepare_sampling(expr, times)?;
            }
            Expr::Aggregate {
                op,
                param,
                expr: input,
                ..
            } => {
                // Pinned upstream determines aggregation invariance from the
                // vector operand, even when its scalar parameter varies.
                let times = if self.step_invariant(input) {
                    &times[..times.len().min(1)]
                } else {
                    times
                };
                self.prepare_grid_for(input, times, need)?;
                if let Some(param) = param {
                    self.prepare_grid_for(param, times, need)?;
                    if matches!(op.as_str(), "topk" | "bottomk") {
                        let mut values = Vec::with_capacity(times.len());
                        for &t in times {
                            values.push(self.eval(param, t)?.scalar()?);
                        }
                        validate_topk_parameters(values)?;
                    }
                }
            }
            Expr::Subquery {
                expr: input,
                range,
                step,
                timing,
            } => {
                if matches!(need, GridNeed::WithinSampling) || needs_grid(input, GridNeed::Sampling)
                {
                    return self.prepare_sampling_subquery(expr, times);
                }
                let bound = self.durations.get(timing, Some(*range), *step);
                let step = bound.step.unwrap_or(self.subquery_step);
                let mut inner = BTreeSet::new();
                for &t in times {
                    self.charge_work(1)?;
                    let end =
                        shifted(t, timing.at, bound.offset, self.query_start, self.query_end)?;
                    let (_, first, last) = subquery_grid(end, bound.range.unwrap(), step)?;
                    self.check_grid_size(last - first + 1, "subquery step budget exceeded")?;
                    for i in first..=last {
                        self.charge_work(1)?;
                        inner.insert((i * i128::from(step)) as i64);
                        if inner.len() > self.max_steps {
                            return Err(Error::new("subquery step budget exceeded"));
                        }
                    }
                }
                if let (Some(&first), Some(&last)) = (inner.first(), inner.last()) {
                    let inner_times: Vec<_> = if needs_grid(input, GridNeed::Continuous) {
                        // A subquery materializes one continuous inner matrix, even
                        // when successive outer windows do not overlap.
                        let count = (i128::from(last) - i128::from(first)) / i128::from(step) + 1;
                        self.check_grid_size(count, "subquery step budget exceeded")?;
                        (0..count)
                            .map(|i| (i128::from(first) + i * i128::from(step)) as i64)
                            .collect()
                    } else {
                        inner.into_iter().collect()
                    };
                    let scope = (self.scope_start, self.range_scope);
                    self.scope_start = first;
                    self.range_scope = first < last;
                    let result = self.prepare_grid_for(input, &inner_times, need);
                    (self.scope_start, self.range_scope) = scope;
                    result?;
                }
            }
            Expr::Paren(expr) | Expr::Unary { expr, .. } => {
                self.prepare_grid_for(expr, times, need)?;
            }
            Expr::Binary { lhs, rhs, .. } => {
                self.prepare_grid_for(lhs, times, need)?;
                self.prepare_grid_for(rhs, times, need)?;
            }
            Expr::Call { name, args } if name == "info" => {
                if let Some(input) = args.first() {
                    self.prepare_grid_for(input, times, need)?;
                }
                self.prepare_info(args, expr_key(expr), times)?;
            }
            Expr::Call { args, .. } => {
                for arg in args {
                    self.prepare_grid_for(arg, times, need)?;
                }
            }
            _ => {}
        }
        Ok(())
    }
    fn eval(&mut self, expr: &Expr, t: i64) -> Result<Value> {
        self.charge_work(1)?;
        let node = expr_key(expr);
        let node_position = self.annotation_positions.get(&node).copied();
        if let Some((_, buckets)) = self.merged_sum.as_ref().filter(|(key, _)| *key == node) {
            let buckets = Arc::clone(buckets);
            let mut values = Vec::new();
            for chunk in buckets.chunks(1024) {
                self.charge_work(chunk.len())?;
                for bucket in chunk {
                    if let Ok(i) = bucket.samples.binary_search_by_key(&t, |s| s.timestamp) {
                        self.charge(1)?;
                        values.push(InstantSample {
                            labels: bucket.labels.clone(),
                            value: bucket.samples[i].value.clone(),
                            drop_name: false,
                        });
                    }
                }
            }
            return Ok(Value::Vector(values));
        }
        match expr {
            Expr::Number(n) => Ok(Value::Scalar(*n)),
            Expr::String(s) => Ok(Value::String(s.to_string_lossy().into_owned())),
            Expr::Selector {
                matchers,
                range,
                timing,
                ..
            } => self.select(
                matchers,
                *range,
                timing,
                t,
                Selection::Value {
                    position: match node_position {
                        Some(NodePosition::Selector(position)) => *position,
                        _ => 0,
                    },
                },
                self.stats_selectors.contains(&node),
            ),
            Expr::Paren(expr) => self.eval(expr, t),
            Expr::Subquery {
                expr,
                range,
                step,
                timing,
            } => {
                let bound = self.durations.get(timing, Some(*range), *step);
                let end = shifted(t, timing.at, bound.offset, self.query_start, self.query_end)?;
                let step = bound.step.unwrap_or(self.subquery_step);
                let range = bound.range.unwrap();
                let (start, first, last) = subquery_grid(end, range, step)?;
                self.check_grid_size(last - first + 1, "subquery step budget exceeded")?;
                if first > last {
                    return Ok(Value::Matrix(vec![]));
                }
                if let Some(matrix) = self.sampling_subquery_at(node, start, end)? {
                    return Ok(matrix);
                }
                let mut groups: BTreeMap<Labels, (Vec<Sample>, bool)> = BTreeMap::new();
                let outer_scope = self.scope_start;
                let outer_range_scope = self.range_scope;
                let scope_end = shifted(
                    outer_scope,
                    timing.at,
                    bound.offset,
                    self.query_start,
                    self.query_end,
                )?;
                let (_, scope_first, _) = subquery_grid(scope_end, range, step)?;
                self.scope_start = i64::try_from(scope_first * i128::from(step))
                    .map_err(|_| Error::new("timestamp overflow"))?;
                self.range_scope = scope_first < last;
                if self.reuse_windows
                    && outer_range_scope
                    && self.query_timing.is_some_and(|q| range > q.grid().2)
                {
                    let result = self.subquery_window(node, expr, first..=last, step, start..=end);
                    self.scope_start = outer_scope;
                    self.range_scope = outer_range_scope;
                    return result;
                }
                for i in first..=last {
                    let ts = (i * i128::from(step)) as i64;
                    for mut s in self.eval(expr, ts)?.vector()? {
                        self.charge_work(1)?;
                        self.charge(sample_weight(&s.value))?;
                        histogram::clear_subquery_reset_hint(&mut s.value);
                        let group = groups.entry(s.labels).or_default();
                        group.0.push(Sample {
                            start_timestamp: 0,
                            timestamp: ts,
                            value: s.value,
                        });
                        group.1 |= s.drop_name;
                    }
                }
                self.scope_start = outer_scope;
                self.range_scope = outer_range_scope;
                Ok(Value::Matrix(
                    groups
                        .into_iter()
                        .map(|(labels, (samples, drop_name))| RangeSeries {
                            drop_name,
                            labels,
                            samples,
                            window_start: start,
                            window_end: end,
                        })
                        .collect(),
                ))
            }
            Expr::Unary { negative, expr } => {
                let v = self.eval(expr, t)?;
                match v {
                    Value::Scalar(n) => Ok(Value::Scalar(if *negative { -n } else { n })),
                    Value::Vector(mut v) => {
                        self.charge_work(v.len())?;
                        if *negative {
                            for s in &mut v {
                                s.value = histogram::negate(&s.value)?;
                                s.drop_name = true;
                            }
                        }
                        unique(&v)?;
                        Ok(Value::Vector(v))
                    }
                    _ => Err(Error::new("invalid unary operand")),
                }
            }
            Expr::Aggregate { op, .. } if sampling::is_sampling(op) => self.sampling_at(node, t),
            Expr::Aggregate {
                op,
                grouping,
                param,
                expr,
            } => {
                let t = if self.step_invariant(expr) {
                    self.scope_start
                } else {
                    t
                };
                if let ("count_values", Some(param)) = (op.as_str(), param) {
                    validate_count_values_label(string_literal(param)?)?;
                }
                let param = param.as_ref().map(|p| self.eval(p, t)).transpose()?;
                let vector = self.eval(expr, t)?.vector()?;
                self.charge_work(vector.len())?;
                let position = match node_position {
                    Some(NodePosition::Aggregate { operation, .. })
                        if matches!(op.as_str(), "topk" | "bottomk") =>
                    {
                        *operation
                    }
                    Some(NodePosition::Aggregate { operand, .. }) => *operand,
                    _ => 0,
                };
                if let ("quantile", Some(Value::Scalar(q))) = (op.as_str(), &param) {
                    let position = match node_position {
                        Some(NodePosition::Aggregate {
                            parameter: Some(position),
                            ..
                        }) => *position,
                        _ => 0,
                    };
                    self.annotations.quantile_parameter(node, position, *q);
                }
                let out = aggregate_annotated(
                    op,
                    grouping,
                    param,
                    vector,
                    &mut self.annotations.at(position),
                )?;
                unique(&out)?;
                Ok(Value::Vector(out))
            }
            Expr::Binary {
                op,
                lhs,
                rhs,
                matching,
            } => {
                let left = self.eval(lhs, t)?;
                let right = self.eval(rhs, t)?;
                if let Value::Vector(v) = &left {
                    self.charge_work(v.len())?;
                }
                if let Value::Vector(v) = &right {
                    self.charge_work(v.len())?;
                }
                let position = match node_position {
                    Some(NodePosition::Binary(position)) => *position,
                    _ => 0,
                };
                let mut histogram_budget = self.max_points - self.points;
                let result = binary::evaluate(
                    op,
                    left,
                    right,
                    matching,
                    &mut self.annotations.at(position),
                    &mut histogram_budget,
                )?;
                self.points = self.max_points - histogram_budget;
                Ok(result)
            }
            Expr::Call { name, args } => {
                let (position, arg_positions) = match node_position {
                    Some(NodePosition::Call {
                        operation,
                        arguments,
                    }) => (*operation, arguments.as_slice()),
                    _ => (0, &[][..]),
                };
                self.call(name, args, node, position, arg_positions, t)
            }
        }
    }
    fn select(
        &mut self,
        matchers: &[Matcher],
        range: Option<i64>,
        timing: &Timing,
        t: i64,
        kind: Selection,
        stats: bool,
    ) -> Result<Value> {
        if kind == Selection::StartTimestamp && !self.use_start_timestamps {
            return Ok(Value::Vector(Vec::new()));
        }
        let bound = self.durations.get(timing, range, None);
        let range = bound.range;
        let end = shifted(t, timing.at, bound.offset, self.query_start, self.query_end)?;
        let modifier = if matches!(kind, Selection::Value { .. } | Selection::ExtendedInput) {
            timing.range_modifier
        } else {
            None
        };
        let bounds = selector_bounds(end, range, modifier, self.lookback)?;
        let start = end
            .checked_sub(range.unwrap_or(self.lookback))
            .ok_or_else(|| Error::new("timestamp overflow"))?;
        let mut vector = vec![];
        let mut matrix = vec![];
        let raw_matrix = range.is_some() || modifier == Some(RangeModifier::Smoothed);
        // Range and lookback selectors exclude the left endpoint. An instant
        // selector with zero lookback still accepts a sample at this instant.
        let (lo, hi) = (*bounds.start(), *bounds.end());
        if lo < hi || !raw_matrix {
            let first = if lo == hi { hi } else { lo + 1 };
            self.source
                .check_read_window(first, hi, stats.then_some(matchers))?;
        }
        let mut selected = self.source.select_with_checkpoint(
            matchers,
            *bounds.start(),
            *bounds.end(),
            &mut |work| self.charge_work(work),
        )?;
        loop {
            self.check_deadline()?;
            let Some(series) = selected.next() else {
                break;
            };
            self.charge_work(1)?;
            let upper = series
                .samples
                .partition_point(|p| p.timestamp <= *bounds.end());
            if raw_matrix {
                let lower = series
                    .samples
                    .partition_point(|p| p.timestamp <= *bounds.start());
                let mut samples = Vec::new();
                let mut previous = lower.checked_sub(1).map(|i| &series.samples[i].value);
                for chunk in series.samples[lower..upper].chunks(1_024) {
                    self.charge_work(chunk.len())?;
                    for sample in chunk {
                        if !is_stale(&sample.value) {
                            self.charge(sample_weight(&sample.value))?;
                            let value = if stats {
                                histogram::stats_value(&sample.value, previous)
                            } else {
                                sample.value.clone()
                            };
                            samples.push(Sample {
                                start_timestamp: if self.use_start_timestamps {
                                    sample.start_timestamp
                                } else {
                                    0
                                },
                                timestamp: sample.timestamp,
                                value,
                            });
                        }
                        previous = Some(&sample.value);
                    }
                }
                if samples.is_empty() {
                    continue;
                }
                if let (None, Selection::Value { position }) = (range, kind) {
                    let metric = crate::annotations::metric_name(&series.labels);
                    if let Some(sample) = extended::smooth_sample(
                        &samples,
                        end,
                        metric,
                        &mut self.annotations.at(position),
                    )? {
                        vector.push(InstantSample {
                            drop_name: false,
                            labels: series.labels.clone(),
                            value: sample.value,
                        });
                    }
                } else {
                    let mut series = RangeSeries {
                        drop_name: false,
                        labels: series.labels.clone(),
                        samples,
                        window_start: start,
                        window_end: end,
                    };
                    if let Some(modifier) = modifier.filter(|_| kind != Selection::ExtendedInput) {
                        extended::extend_matrix(&mut series.samples, start, end, modifier)?;
                        if !series.samples.is_empty() {
                            self.charge(2)?;
                        }
                    }
                    if !series.samples.is_empty() {
                        matrix.push(series);
                    }
                }
            } else if upper > 0 {
                let sample = &series.samples[upper - 1];
                if (sample.timestamp > start || sample.timestamp == end) && !is_stale(&sample.value)
                {
                    self.charge(sample_weight(&sample.value))?;
                    let value = match kind {
                        Selection::Timestamp => {
                            SampleValue::Float(sample.timestamp as f64 / 1000.0)
                        }
                        Selection::StartTimestamp => {
                            SampleValue::Float(sample.start_timestamp as f64 / 1000.0)
                        }
                        Selection::Value { .. } if stats => {
                            let previous = upper.checked_sub(2).map(|i| &series.samples[i].value);
                            histogram::stats_value(&sample.value, previous)
                        }
                        Selection::Value { .. } | Selection::ExtendedInput => sample.value.clone(),
                    };
                    vector.push(InstantSample {
                        drop_name: matches!(kind, Selection::Timestamp | Selection::StartTimestamp),
                        labels: series.labels.clone(),
                        value,
                    });
                }
            }
        }
        if range.is_some() {
            Ok(Value::Matrix(matrix))
        } else {
            Ok(Value::Vector(vector))
        }
    }
    fn call(
        &mut self,
        name: &str,
        args: &[Expr],
        node: usize,
        position: usize,
        arg_positions: &[usize],
        t: i64,
    ) -> Result<Value> {
        if args.is_empty() {
            let scalar = match name {
                "pi" => Some(std::f64::consts::PI),
                "time" => Some(t as f64 / 1000.0),
                "start" => Some(self.query_start as f64 / 1000.0),
                "end" => Some(self.query_end as f64 / 1000.0),
                "step" => Some(self.query_timing.map_or(0.0, QueryRange::step_seconds)),
                "range" => Some(self.query_timing.map_or(0.0, QueryRange::range_seconds)),
                _ => None,
            };
            if let Some(scalar) = scalar {
                return Ok(Value::Scalar(scalar));
            }
        }
        if name == "info" {
            return self.info_at(node, t);
        }
        let arg_position = |i| arg_positions.get(i).copied().unwrap_or_default();
        let calendar_field = crate::calendar::Field::named(name);
        if let (Some(field), []) = (calendar_field, args) {
            self.charge(1)?;
            return Ok(Value::Vector(vec![InstantSample {
                drop_name: false,
                labels: Labels::new(),
                value: SampleValue::Float(field.at(t / 1000)),
            }]));
        }
        if matches!(name, "timestamp" | "start_timestamp") {
            if let Expr::Selector {
                matchers,
                range: None,
                timing,
                ..
            } = args[0].without_parens()
            {
                let kind = if name == "timestamp" {
                    Selection::Timestamp
                } else {
                    Selection::StartTimestamp
                };
                return self.select(matchers, None, timing, t, kind, false);
            }
            let mut vector = self.eval(&args[0], t)?.vector()?;
            if name == "start_timestamp" {
                return Ok(Value::Vector(Vec::new()));
            }
            self.charge_work(vector.len())?;
            for sample in &mut vector {
                sample.value = SampleValue::Float(t as f64 / 1000.0);
                sample.drop_name = true;
            }
            return Ok(Value::Vector(vector));
        }
        if self.reuse_windows && self.range_scope {
            if let Some(value) = self.try_windows(name, args, node, arg_position(0), t)? {
                return Ok(value);
            }
        }
        // Validate static string arguments when this node is actually visited on the evaluation
        // grid so invalid label_replace/label_join calls fail before reading storage (matching
        // count_values and extended range modifiers) while unreachable empty subquery grids still
        // succeed without false rejections.
        let label_replace = if name == "label_replace" {
            Some(validate_label_replace_args(&args[1], &args[4])?)
        } else {
            None
        };
        let label_join = if name == "label_join" {
            Some(validate_label_join_args(args)?)
        } else {
            None
        };
        let mut values = Vec::with_capacity(args.len());
        let mut range_modifier = None;
        for arg in args {
            let selector = arg.without_parens();
            if let Expr::Selector {
                matchers,
                range: Some(width),
                timing,
                ..
            } = selector
            {
                if let Some(modifier) = timing.range_modifier {
                    extended::check_function(name, modifier)?;
                    self.charge_work(1)?;
                    range_modifier = Some(modifier);
                    values.push(self.select(
                        matchers,
                        Some(*width),
                        timing,
                        t,
                        Selection::ExtendedInput,
                        self.stats_selectors.contains(&expr_key(selector)),
                    )?);
                    continue;
                }
            }
            values.push(self.eval(arg, t)?);
        }
        if matches!(name, "min_of" | "max_of") {
            let a = values.remove(0).scalar()?;
            let b = values.remove(0).scalar()?;
            return Ok(Value::Scalar(if name == "min_of" {
                crate::math::min(a, b)
            } else {
                crate::math::max(a, b)
            }));
        }
        if name == "histogram_quantiles" {
            return self.histogram_quantiles(node, args, arg_positions, values, t);
        }
        if name == "vector" {
            self.charge(1)?;
            return Ok(Value::Vector(vec![InstantSample {
                drop_name: false,
                labels: Labels::new(),
                value: SampleValue::Float(values.remove(0).scalar()?),
            }]));
        }
        if name == "scalar" {
            let v = values.remove(0).vector()?;
            let mut floats = v.iter().filter_map(|sample| float(&sample.value));
            let value = floats.next().unwrap_or(f64::NAN);
            return Ok(Value::Scalar(if floats.next().is_none() {
                value
            } else {
                f64::NAN
            }));
        }
        if matches!(name, "histogram_quantile" | "histogram_fraction") {
            let vector = values.pop().unwrap().vector()?;
            self.charge_work(vector.len())?;
            let first = values.remove(0).scalar()?;
            let result = if name == "histogram_quantile" {
                if quantile_out_of_range(first).is_some() {
                    self.annotations
                        .at(arg_position(0))
                        .warning(invalid_quantile(first));
                }
                let annotation_time = if args.iter().all(|arg| self.step_invariant(arg)) {
                    self.scope_start
                } else {
                    t
                };
                histogram_quantile_annotated(
                    first,
                    vector,
                    &mut self
                        .annotations
                        .quantile_step(node, arg_position(1), annotation_time),
                )
            } else {
                histogram_fraction_annotated(
                    first,
                    values.remove(0).scalar()?,
                    vector,
                    &mut self.annotations.at(arg_position(2)),
                )
            };
            return Ok(Value::Vector(result));
        }
        if matches!(name, "absent" | "absent_over_time") {
            let empty = match values.remove(0) {
                Value::Vector(v) => v.is_empty(),
                Value::Matrix(m) => m.is_empty(),
                _ => return Err(Error::new("absence requires a vector")),
            };
            if !empty {
                return Ok(Value::Vector(vec![]));
            }
            self.charge(1)?;
            return Ok(Value::Vector(vec![InstantSample {
                drop_name: false,
                labels: absence_labels(&args[0]),
                value: SampleValue::Float(1.0),
            }]));
        }
        let quantile_param = (name == "quantile_over_time")
            .then(|| values.remove(0).scalar())
            .transpose()?;
        if matches!(values.first(), Some(Value::Matrix(_))) {
            let matrix = values.remove(0).matrix()?;
            let second_scalar_param = if name == "double_exponential_smoothing" {
                Some(values.remove(1).scalar()?)
            } else {
                None
            };
            let scalar_param = match quantile_param {
                Some(q) => Some((q, arg_position(0))),
                None => values
                    .pop()
                    .map(Value::scalar)
                    .transpose()?
                    .map(|value| (value, arg_position(1))),
            };
            let fixed_quantile = quantile_param.and_then(quantile_out_of_range);
            // Prometheus materializes a subquery as a synthetic matrix
            // selector whose source position is the beginning of the query.
            let position = if matches!(args[0].without_parens(), Expr::Subquery { .. }) {
                0
            } else {
                arg_position(0)
            };
            let call = range::RangeCall {
                name,
                node,
                timestamp: t,
                scalar_param,
                second_scalar_param,
                modifier: range_modifier,
                position,
            };
            let mut out = vec![];
            for s in matrix {
                self.charge_work(1)?;
                let scan_all = !matches!(
                    name,
                    "irate"
                        | "idelta"
                        | "present_over_time"
                        | "count_over_time"
                        | "last_over_time"
                        | "first_over_time"
                );
                if scan_all && fixed_quantile.is_none() {
                    self.charge_work(s.samples.len())?;
                }
                let value = self.range_function(&range::Window::from(&s), &call)?;
                if let Some(value) = value {
                    out.push(InstantSample {
                        drop_name: s.drop_name
                            || !matches!(name, "first_over_time" | "last_over_time"),
                        labels: s.labels,
                        value,
                    });
                }
            }
            unique(&out)?;
            return Ok(Value::Vector(out));
        }
        let mut vector = values.remove(0).vector()?;
        self.charge_work(vector.len())?;
        if matches!(
            name,
            "sort" | "sort_desc" | "sort_by_label" | "sort_by_label_desc"
        ) {
            if self.range_scope && !self.step_invariant(&args[0]) {
                self.annotations.at(position).warning(
                    "sort is ineffective for range queries since results are always ordered by labels",
                );
            }
            let keys = args.len().saturating_sub(1).max(1);
            self.charge_work(sort_work(vector.len()).saturating_mul(keys))?;
            if matches!(name, "sort_by_label" | "sort_by_label_desc") {
                let names = args[1..]
                    .iter()
                    .map(string_literal)
                    .collect::<Result<Vec<_>>>()?;
                sort::by_labels(&mut vector, &names, name == "sort_by_label_desc");
            } else {
                vector.retain(|sample| float(&sample.value).is_some());
                vector.sort_by(|a, b| {
                    sort_value_order(
                        float(&a.value).unwrap(),
                        float(&b.value).unwrap(),
                        name == "sort_desc",
                    )
                });
            }
            self.check_deadline()?;
        } else if matches!(
            name,
            "histogram_count"
                | "histogram_sum"
                | "histogram_avg"
                | "histogram_stddev"
                | "histogram_stdvar"
        ) {
            vector.retain_mut(|sample| {
                let Some(hist) = histogram::native(&sample.value) else {
                    return false;
                };
                let value = match name {
                    "histogram_count" => hist.count(),
                    "histogram_sum" => hist.sum,
                    "histogram_stdvar" => histogram::variance(hist),
                    "histogram_stddev" => histogram::variance(hist).sqrt(),
                    _ => hist.sum / hist.count(),
                };
                sample.value = SampleValue::Float(value);
                sample.drop_name = true;
                true
            });
        } else if let Some((regex, dst)) = label_replace {
            let replacement = values.remove(1).string()?;
            let src = string_literal(&args[3])?.as_bytes();
            for s in &mut vector {
                self.check_deadline()?;
                let source = s.labels.get(src).map_or("", String::as_str);
                if let Some(captures) = regex.captures(source) {
                    let expanded = expand_go(&replacement, &captures, self.label_budget())?;
                    self.charge_work(expanded.len())?;
                    set_label(&mut s.labels, dst.to_owned(), expanded);
                    if dst == "__name__" {
                        s.drop_name = false;
                    }
                }
            }
        } else if let Some((sources, dst)) = label_join {
            let sep = values.remove(1).string()?;
            for s in &mut vector {
                self.check_deadline()?;
                let budget = self.label_budget();
                let mut joined = String::new();
                for (i, name) in sources.iter().enumerate() {
                    if i > 0 {
                        append_label_text(&mut joined, &sep, budget)?;
                    }
                    let part = s.labels.get(*name).map_or("", String::as_str);
                    append_label_text(&mut joined, part, budget)?;
                }
                self.charge_work(joined.len())?;
                set_label(&mut s.labels, dst.to_owned(), joined);
                if dst == "__name__" {
                    s.drop_name = false;
                }
            }
        } else if let Some(function) = crate::functions::unary_math(name) {
            map_floats(&mut vector, function);
        } else if let Some(field) = calendar_field {
            map_floats(&mut vector, |value| field.at(unix_seconds(value)));
        } else if name == "round" {
            let nearest = values
                .into_iter()
                .next()
                .map(Value::scalar)
                .transpose()?
                .unwrap_or(1.0);
            let inverse = 1.0 / nearest;
            map_floats(&mut vector, |value| {
                (value * inverse + 0.5).floor() / inverse
            });
        } else {
            let (min, max) = match name {
                "clamp_min" => (values.remove(0).scalar()?, f64::INFINITY),
                "clamp_max" => (f64::NEG_INFINITY, values.remove(0).scalar()?),
                "clamp" => (values.remove(0).scalar()?, values.remove(0).scalar()?),
                _ => return Err(Error::unsupported(format!("function {name}"))),
            };
            if max < min {
                vector.clear();
            } else {
                map_floats(&mut vector, |value| {
                    crate::math::max(min, crate::math::min(max, value))
                });
            }
        }
        unique(&vector)?;
        Ok(Value::Vector(vector))
    }

    fn label_budget(&self) -> usize {
        MAX_GENERATED_LABEL_BYTES.min(self.max_eval_steps - self.work)
    }

    fn step_invariant(&self, expr: &Expr) -> bool {
        match expr {
            Expr::Number(_) | Expr::String(_) => true,
            Expr::Selector { timing, .. } | Expr::Subquery { timing, .. } => timing.at.is_some(),
            Expr::Paren(expr) | Expr::Aggregate { expr, .. } | Expr::Unary { expr, .. } => {
                self.step_invariant(expr)
            }
            Expr::Binary { lhs, rhs, .. } => self.step_invariant(lhs) && self.step_invariant(rhs),
            Expr::Call { name, args } if name == "info" => args.first().is_some_and(|input| {
                // The optional label selector is syntax. A vector with mixed
                // references still looks up its info labels at every step.
                self.step_invariant(input)
                    && matches!(
                        crate::info_timing::reference(
                            input,
                            &self.durations,
                            self.query_start,
                            self.query_end,
                        ),
                        Ok(crate::info_timing::InfoReference::Fixed(_))
                    )
            }),
            Expr::Call { name, args, .. }
                if matches!(name.as_str(), "timestamp" | "start_timestamp") =>
            {
                matches!(
                    args[0].without_parens(),
                    Expr::Selector { range: None, timing, .. } if timing.at.is_some()
                )
            }
            Expr::Call { name, args, .. } => {
                !matches!(name.as_str(), "time" | "predict_linear")
                    && crate::calendar::Field::named(name).is_none()
                    && args.iter().all(|arg| self.step_invariant(arg))
            }
        }
    }
}
fn validate_label_replace_args<'a>(
    dst_arg: &'a Expr,
    pattern_arg: &'a Expr,
) -> Result<(regex::Regex, &'a str)> {
    let pattern = string_literal(pattern_arg)?;
    let invalid_pattern = || {
        Error::new(format!(
            "invalid regular expression in label_replace(): {}",
            pattern.to_string_lossy()
        ))
    };
    let regex =
        crate::prom_regex(pattern.as_str().ok_or_else(invalid_pattern)?).map_err(|error| {
            if error.unsupported {
                error
            } else {
                invalid_pattern()
            }
        })?;
    let dst = string_literal(dst_arg)?;
    let dst = dst.label_name().ok_or_else(|| {
        Error::new(format!(
            "invalid destination label name in label_replace(): {}",
            dst.to_string_lossy()
        ))
    })?;
    Ok((regex, dst))
}

fn validate_label_join_args(args: &[Expr]) -> Result<(Vec<&str>, &str)> {
    let mut sources = Vec::with_capacity(args.len().saturating_sub(3));
    for arg in &args[3..] {
        let source = string_literal(arg)?;
        sources.push(source.label_name().ok_or_else(|| {
            Error::new(format!(
                "invalid source label name in label_join(): {}",
                source.to_string_lossy()
            ))
        })?);
    }
    let dst = string_literal(&args[1])?;
    let dst = dst.label_name().ok_or_else(|| {
        Error::new(format!(
            "invalid destination label name in label_join(): {}",
            dst.to_string_lossy()
        ))
    })?;
    Ok((sources, dst))
}

fn string_literal(expr: &Expr) -> Result<&StringLiteral> {
    match expr.without_parens() {
        Expr::String(value) => Ok(value),
        _ => Err(Error::new("expected string")),
    }
}

fn unix_seconds(value: f64) -> i64 {
    // Go's amd64 float-to-integer conversion returns MinInt64 on overflow/NaN.
    // Its arm64 conversion saturates and converts NaN to zero, as Rust does.
    #[cfg(target_arch = "x86_64")]
    if !(i64::MIN as f64..-(i64::MIN as f64)).contains(&value) {
        return i64::MIN;
    }
    value as i64
}

fn sort_work(n: usize) -> usize {
    let passes = usize::BITS - n.saturating_sub(1).leading_zeros();
    n.saturating_mul(passes as usize)
}

fn absence_labels(expr: &Expr) -> Labels {
    let Expr::Selector { matchers, .. } = expr.without_parens() else {
        return Labels::new();
    };
    let mut labels = Labels::new();
    let mut equality = BTreeSet::new();
    for m in matchers {
        if crate::metadata_label(m.name.as_bytes()) {
            continue;
        }
        if m.op == MatchOp::Eq && equality.insert(&m.name) {
            set_label(&mut labels, m.name.clone(), m.value.clone());
        } else {
            labels.remove(&m.name);
        }
    }
    labels
}
#[derive(Clone, Copy)]
pub(crate) enum HistogramStats {
    Unused,
    Enabled,
    FullBuckets,
}

pub(crate) fn select_histogram_stats(
    expr: &Expr,
    mode: HistogramStats,
    selectors: &mut HashSet<usize>,
) {
    use HistogramStats::*;
    match expr {
        Expr::Selector { .. } => {
            if matches!(mode, Enabled) {
                selectors.insert(expr_key(expr));
            }
        }
        Expr::Call { name, args } => {
            let mode = match name.as_str() {
                "histogram_quantile"
                | "histogram_quantiles"
                | "histogram_fraction"
                | "histogram_stddev"
                | "histogram_stdvar"
                | "changes" => FullBuckets,
                "histogram_count" | "histogram_sum" | "histogram_avg" if matches!(mode, Unused) => {
                    Enabled
                }
                _ => mode,
            };
            for arg in args {
                select_histogram_stats(arg, mode, selectors);
            }
        }
        Expr::Subquery { expr, .. } => select_histogram_stats(expr, FullBuckets, selectors),
        Expr::Aggregate {
            op, param, expr, ..
        } => {
            if let Some(param) = param {
                select_histogram_stats(param, mode, selectors);
            }
            let mode = if op == "count_values" {
                FullBuckets
            } else {
                mode
            };
            select_histogram_stats(expr, mode, selectors);
        }
        Expr::Binary { op, lhs, rhs, .. } => {
            let mode = if matches!(op.as_str(), "==" | "!=") || is_trim(op) {
                FullBuckets
            } else {
                mode
            };
            select_histogram_stats(lhs, mode, selectors);
            select_histogram_stats(rhs, mode, selectors);
        }
        Expr::Paren(expr) | Expr::Unary { expr, .. } => {
            select_histogram_stats(expr, mode, selectors)
        }
        Expr::String(_) | Expr::Number(_) => {}
    }
}

#[derive(Clone, Copy)]
enum GridNeed {
    Any,
    Continuous,
    Sampling,
    WithinSampling,
}

fn needs_grid(expr: &Expr, need: GridNeed) -> bool {
    match expr {
        Expr::Aggregate {
            op, expr, param, ..
        } => {
            sampling::is_sampling(op)
                || (matches!(need, GridNeed::Any | GridNeed::WithinSampling)
                    && matches!(op.as_str(), "topk" | "bottomk"))
                || needs_grid(expr, need)
                || param.as_ref().is_some_and(|p| needs_grid(p, need))
        }
        Expr::Subquery { expr, .. } => {
            matches!(need, GridNeed::WithinSampling) || needs_grid(expr, need)
        }
        Expr::Paren(expr) | Expr::Unary { expr, .. } => needs_grid(expr, need),
        Expr::Binary { lhs, rhs, .. } => needs_grid(lhs, need) || needs_grid(rhs, need),
        Expr::Call { name, args } => {
            (!matches!(need, GridNeed::Sampling) && name == "info")
                || args.iter().any(|a| needs_grid(a, need))
        }
        _ => false,
    }
}
fn append_label_text(out: &mut String, text: &str, limit: usize) -> Result<()> {
    if text.len() > limit - out.len() {
        return Err(Error::new("generated label exceeds query budget"));
    }
    out.push_str(text);
    Ok(())
}

fn expand_go(template: &str, captures: &regex::Captures<'_>, limit: usize) -> Result<String> {
    let mut out = String::new();
    let mut rest = template;
    while let Some(i) = rest.find('$') {
        append_label_text(&mut out, &rest[..i], limit)?;
        rest = &rest[i + 1..];
        if rest.starts_with('$') {
            append_label_text(&mut out, "$", limit)?;
            rest = &rest[1..];
            continue;
        }
        let (name, tail) = if let Some(r) = rest.strip_prefix('{') {
            let end = r.find(|c: char| !c.is_alphanumeric() && c != '_');
            let Some(end) = end.filter(|&end| end > 0 && r.as_bytes()[end] == b'}') else {
                append_label_text(&mut out, "$", limit)?;
                continue;
            };
            (&r[..end], &r[end + 1..])
        } else {
            let end = rest
                .find(|c: char| !c.is_ascii_alphanumeric() && c != '_')
                .unwrap_or(rest.len());
            if end == 0 {
                append_label_text(&mut out, "$", limit)?;
                continue;
            }
            (&rest[..end], &rest[end..])
        };
        let capture = if let Ok(n) = name.parse::<usize>() {
            if name.len() > 1 && name.starts_with('0') {
                None
            } else {
                captures.get(n)
            }
        } else {
            captures.name(name)
        };
        if let Some(m) = capture {
            append_label_text(&mut out, m.as_str(), limit)?;
        }
        rest = tail;
    }
    append_label_text(&mut out, rest, limit)?;
    Ok(out)
}
fn cleanup(mut value: Value) -> Result<Value> {
    match &mut value {
        Value::Vector(v) => {
            for sample in v.iter_mut() {
                if sample.drop_name {
                    drop_name(&mut sample.labels);
                    sample.drop_name = false;
                }
            }
            unique(v)?;
        }
        Value::Matrix(m) => {
            let mut seen = BTreeSet::new();
            for series in m.iter_mut() {
                if series.drop_name {
                    drop_name(&mut series.labels);
                    series.drop_name = false;
                }
                if !seen.insert(&series.labels) {
                    return Err(Error::new(
                        "vector cannot contain metrics with the same labelset",
                    ));
                }
            }
            m.sort_by(|a, b| a.labels.cmp(&b.labels));
        }
        _ => {}
    }
    Ok(value)
}

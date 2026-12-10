use super::{sort_work, Evaluator, GridNeed};
use crate::aggregate::{aggregate_annotated, validate_limit_parameters};
use crate::histogram;
use crate::parser::{expr_key, Expr, NodePosition};
use crate::plan::{shifted, subquery_grid};
use crate::{
    sample_weight, unique, Error, InstantSample, Labels, RangeSeries, Result, Sample, SeriesSource,
    Value,
};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

#[derive(Default)]
pub(super) struct Grids {
    limits: HashMap<usize, LimitGrid>,
    subqueries: HashMap<usize, Arc<SubquerySeries>>,
}

struct LimitGrid {
    fixed_time: Option<i64>,
    steps: BTreeMap<i64, Arc<[InstantSample]>>,
}

type SubquerySeries = BTreeMap<Labels, (Vec<Sample>, bool)>;

pub(super) fn is_sampling(op: &str) -> bool {
    matches!(op, "limitk" | "limit_ratio")
}

impl<S: SeriesSource> Evaluator<'_, S> {
    pub(super) fn prepare_sampling(&mut self, expr: &Expr, times: &[i64]) -> Result<()> {
        let Expr::Aggregate {
            op,
            grouping,
            param,
            expr: input,
        } = expr
        else {
            unreachable!("expected a sampling aggregation");
        };
        let param = param
            .as_ref()
            .ok_or_else(|| Error::new("missing sampling parameter"))?;
        let fixed_time = self.step_invariant(input).then_some(times[0]);
        let times = if fixed_time.is_some() {
            &times[..1]
        } else {
            times
        };
        let steps =
            self.with_sampling_scope(times[0], self.range_scope && fixed_time.is_none(), |ev| {
                let scalar_times = if ev.step_invariant(param) {
                    &times[..1]
                } else {
                    times
                };
                ev.prepare_grid_for(param, scalar_times, GridNeed::WithinSampling)?;
                let mut parameters = Vec::with_capacity(scalar_times.len());
                for &time in scalar_times {
                    ev.charge(1)?;
                    parameters.push(ev.eval(param, time)?.scalar()?);
                }

                // Evaluate the operand across the grid before checking parameter values.
                // An operand failure takes precedence over invalid sampling values.
                ev.prepare_grid_for(input, times, GridNeed::WithinSampling)?;
                let mut input_steps = Vec::with_capacity(times.len());
                for &time in times {
                    let vector = ev.eval(input, time)?.vector()?;
                    for chunk in vector.chunks(1024) {
                        ev.charge_work(chunk.len())?;
                        ev.charge(chunk.iter().map(|row| sample_weight(&row.value)).sum())?;
                    }
                    input_steps.push(vector);
                }
                let position = match ev.annotation_positions.get(&expr_key(expr)) {
                    Some(NodePosition::Aggregate {
                        parameter: Some(position),
                        ..
                    }) => *position,
                    _ => 0,
                };
                validate_limit_parameters(
                    op,
                    parameters.iter().copied(),
                    &mut ev.annotations.at(position),
                )?;

                // A multi-step compound operand already forms one series matrix
                // in Prometheus. Keep a stable order across its steps. Selectors
                // already return the storage order for every step.
                if op == "limitk"
                    && times.len() > 1
                    && !matches!(input.without_parens(), Expr::Selector { .. })
                {
                    ev.order_sampling_input(&mut input_steps)?;
                }
                let parameters = parameters.iter().copied().cycle();
                let mut steps = BTreeMap::new();
                for ((&time, vector), param) in times.iter().zip(input_steps).zip(parameters) {
                    ev.charge_work(1)?;
                    let vector = aggregate_annotated(
                        op,
                        grouping,
                        Some(Value::Scalar(param)),
                        vector,
                        &mut ev.annotations.at(position),
                    )?;
                    unique(&vector)?;
                    steps.insert(time, vector.into());
                }
                Ok(LimitGrid { fixed_time, steps })
            })?;
        self.check_deadline()?;
        self.sampling_grids.limits.insert(expr_key(expr), steps);
        Ok(())
    }

    fn order_sampling_input(&mut self, steps: &mut [Vec<InstantSample>]) -> Result<()> {
        let mut order = HashMap::new();
        for vector in steps {
            self.charge_work(vector.len().saturating_add(sort_work(vector.len())))?;
            for sample in &*vector {
                if !order.contains_key(&sample.labels) {
                    order.insert(sample.labels.clone(), order.len());
                }
            }
            vector.sort_by_cached_key(|sample| order[&sample.labels]);
        }
        Ok(())
    }

    pub(super) fn sampling_at(&mut self, node: usize, time: i64) -> Result<Value> {
        let rows = self
            .sampling_grids
            .limits
            .get(&node)
            .and_then(|grid| grid.steps.get(&grid.fixed_time.unwrap_or(time)))
            .cloned()
            .ok_or_else(|| Error::new("sampling aggregation outside planned time grid"))?;
        let mut vector = Vec::with_capacity(rows.len());
        for chunk in rows.chunks(1024) {
            self.charge_work(chunk.len())?;
            vector.extend_from_slice(chunk);
        }
        Ok(Value::Vector(vector))
    }

    pub(super) fn prepare_sampling_subquery(&mut self, expr: &Expr, times: &[i64]) -> Result<()> {
        let Expr::Subquery {
            expr: input,
            range,
            step,
            timing,
        } = expr
        else {
            unreachable!("expected a sampling subquery");
        };
        let bound = self.durations.get(timing, Some(*range), *step);
        let step = bound.step.unwrap_or(self.subquery_step);
        let range = bound.range.unwrap();
        let end = |time| {
            shifted(
                time,
                timing.at,
                bound.offset,
                self.query_start,
                self.query_end,
            )
        };
        let (_, first, _) = subquery_grid(end(times[0])?, range, step)?;
        let (_, _, last) = subquery_grid(end(times[times.len() - 1])?, range, step)?;
        if first > last {
            return Ok(());
        }

        // Step over the complete child grid once, then slice the shared result
        // for each parent window. In particular, evaluate samples in any gaps.
        let count = self.check_grid_size(last - first + 1, "subquery step budget exceeded")?;
        self.charge_work(count)?;
        let times: Vec<_> = (first..=last)
            .map(|i| (i * i128::from(step)) as i64)
            .collect();
        let series = self.with_sampling_scope(times[0], first < last, |ev| {
            ev.prepare_grid_for(input, &times, GridNeed::WithinSampling)?;
            let mut series = SubquerySeries::new();
            for time in times {
                for mut row in ev.eval(input, time)?.vector()? {
                    ev.charge_work(1)?;
                    ev.charge(sample_weight(&row.value))?;
                    histogram::clear_subquery_reset_hint(&mut row.value);
                    let (samples, drop_name) = series.entry(row.labels).or_default();
                    samples.push(Sample {
                        timestamp: time,
                        start_timestamp: 0,
                        value: row.value,
                    });
                    *drop_name |= row.drop_name;
                }
            }
            Ok(series)
        })?;
        self.sampling_grids
            .subqueries
            .insert(expr_key(expr), Arc::new(series));
        Ok(())
    }

    pub(super) fn sampling_subquery_at(
        &mut self,
        node: usize,
        start: i64,
        end: i64,
    ) -> Result<Option<Value>> {
        let Some(series) = self.sampling_grids.subqueries.get(&node).cloned() else {
            return Ok(None);
        };
        let mut window = Vec::new();
        for (labels, (samples, drop_name)) in &*series {
            self.charge_work(1)?;
            let first = samples.partition_point(|p| p.timestamp <= start);
            let last = samples.partition_point(|p| p.timestamp <= end);
            if first < last {
                self.charge_work(last - first)?;
                window.push(RangeSeries {
                    labels: labels.clone(),
                    samples: samples[first..last].to_vec(),
                    drop_name: *drop_name,
                    window_start: start,
                    window_end: end,
                });
            }
        }
        Ok(Some(Value::Matrix(window)))
    }

    fn with_sampling_scope<T>(
        &mut self,
        start: i64,
        range: bool,
        f: impl FnOnce(&mut Self) -> Result<T>,
    ) -> Result<T> {
        let previous = (self.scope_start, self.range_scope);
        (self.scope_start, self.range_scope) = (start, range);
        let result = f(self);
        (self.scope_start, self.range_scope) = previous;
        result
    }
}

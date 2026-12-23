// SPDX-License-Identifier: Apache-2.0
//! Pure AST and time-grid preflight validation sharing the evaluator's single-source-of-truth
//! validation helpers. Rejects deterministic, data-independent execution and step-budget errors
//! (HTTP 422) before slot admission without touching storage.

use super::{
    binary, extended, needs_grid, sampling, string_literal, validate_label_join_args,
    validate_label_replace_args, Evaluator, GridNeed, QueryRange,
};
use crate::aggregate::{
    validate_count_values_label, validate_limit_parameters, validate_topk_parameters,
};
use crate::annotations::Annotations;
use crate::parser::{Expr, Type};
use crate::plan::{shifted, subquery_grid};
use crate::{Error, Result, SeriesSource};
use std::collections::BTreeSet;

impl<S: SeriesSource> Evaluator<'_, S> {
    /// Validate pure-AST and pure-grid execution constraints for an instant query without reading
    /// any series from `self.source`.
    pub fn preflight_instant(&mut self, expr: &Expr, timestamp: i64) -> Result<()> {
        self.begin(expr, timestamp, timestamp, 0)?;
        self.preflight_grid(expr, &[timestamp], GridNeed::Any)?;
        self.preflight_ast(expr, &[timestamp])?;
        Ok(())
    }

    /// Validate pure-AST and pure-grid execution constraints for a range query without reading
    /// any series from `self.source`.
    pub fn preflight_range_with_timing(&mut self, expr: &Expr, timing: QueryRange) -> Result<()> {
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
        self.preflight_grid(expr, &times, GridNeed::Any)?;
        self.preflight_ast(expr, &times)?;
        Ok(())
    }

    /// Mirrors [`Evaluator::prepare_grid_for`] for data-independent checks (subquery grid budgets
    /// and pure-scalar parameters on `topk`, `bottomk`, `limitk`, and `limit_ratio`).
    fn preflight_grid(&mut self, expr: &Expr, times: &[i64], need: GridNeed) -> Result<()> {
        self.charge_work(1)?;
        if times.is_empty() || !needs_grid(expr, need) {
            return Ok(());
        }
        match expr {
            Expr::Aggregate { op, .. } if sampling::is_sampling(op) => {
                self.preflight_sampling(expr, times)?;
            }
            Expr::Aggregate {
                op,
                param,
                expr: input,
                ..
            } => {
                let times = if self.step_invariant(input) {
                    &times[..times.len().min(1)]
                } else {
                    times
                };
                self.preflight_grid(input, times, need)?;
                if let Some(param) = param {
                    self.preflight_grid(param, times, need)?;
                    if matches!(op.as_str(), "topk" | "bottomk") && is_data_free_scalar(param) {
                        let eval_times = if self.step_invariant(param) {
                            &times[..times.len().min(1)]
                        } else {
                            times
                        };
                        self.preflight_ast(param, eval_times)?;
                        let mut values = Vec::with_capacity(eval_times.len());
                        for &t in eval_times {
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
                    return self.preflight_sampling_subquery(expr, times);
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
                    let result = self.preflight_grid(input, &inner_times, need);
                    (self.scope_start, self.range_scope) = scope;
                    result?;
                }
            }
            Expr::Paren(expr) | Expr::Unary { expr, .. } => {
                self.preflight_grid(expr, times, need)?;
            }
            Expr::Binary { lhs, rhs, .. } => {
                self.preflight_grid(lhs, times, need)?;
                self.preflight_grid(rhs, times, need)?;
            }
            Expr::Call { name, args } if name == "info" => {
                if let Some(input) = args.first() {
                    self.preflight_grid(input, times, need)?;
                }
                self.preflight_info(args, times)?;
            }
            Expr::Call { args, .. } => {
                for arg in args {
                    self.preflight_grid(arg, times, need)?;
                }
            }
            _ => {}
        }
        Ok(())
    }

    fn preflight_sampling(&mut self, expr: &Expr, times: &[i64]) -> Result<()> {
        let Expr::Aggregate {
            op,
            param,
            expr: input,
            ..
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
        let scope = (self.scope_start, self.range_scope);
        self.scope_start = times[0];
        self.range_scope = self.range_scope && fixed_time.is_none();
        let result = (|| {
            let scalar_times = if self.step_invariant(param) {
                &times[..1]
            } else {
                times
            };
            self.preflight_grid(param, scalar_times, GridNeed::WithinSampling)?;
            self.preflight_ast(param, scalar_times)?;
            let parameters = if is_data_free_scalar(param) {
                let mut values = Vec::with_capacity(scalar_times.len());
                for &time in scalar_times {
                    values.push(self.eval(param, time)?.scalar()?);
                }
                Some(values)
            } else {
                None
            };

            // Preserve `prepare_sampling` precedence: check operand before sampling parameter values.
            self.preflight_grid(input, times, GridNeed::WithinSampling)?;
            self.preflight_ast(input, times)?;

            if let Some(values) = parameters {
                let mut annotations = Annotations::default();
                validate_limit_parameters(op, values, &mut annotations.at(0))?;
            }
            Ok(())
        })();
        (self.scope_start, self.range_scope) = scope;
        result
    }

    fn preflight_sampling_subquery(&mut self, expr: &Expr, times: &[i64]) -> Result<()> {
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
        let count = self.check_grid_size(last - first + 1, "subquery step budget exceeded")?;
        self.charge_work(count)?;
        let inner_times: Vec<_> = (first..=last)
            .map(|i| (i * i128::from(step)) as i64)
            .collect();
        let scope = (self.scope_start, self.range_scope);
        self.scope_start = inner_times[0];
        self.range_scope = first < last;
        let result = self.preflight_grid(input, &inner_times, GridNeed::WithinSampling);
        (self.scope_start, self.range_scope) = scope;
        result
    }

    fn preflight_info(&mut self, args: &[Expr], times: &[i64]) -> Result<()> {
        let input = match args {
            [input] => input,
            [input, Expr::Selector { range: None, .. }] => input,
            _ => {
                return Err(Error::new(
                    "info requires a vector and an optional label selector",
                ))
            }
        };
        let reference = crate::info_timing::reference(
            input,
            &self.durations,
            self.query_start,
            self.query_end,
        )?;
        for &time in times {
            self.charge_work(1)?;
            let at = reference.at(time)?;
            let _ = at
                .checked_sub(self.lookback)
                .ok_or_else(|| Error::new("timestamp overflow"))?;
        }
        self.preflight_ast(input, times)?;
        Ok(())
    }

    /// Mirrors [`Evaluator::eval`] for deterministic, data-independent errors in exact evaluation
    /// order without reading any series.
    fn preflight_ast(&mut self, expr: &Expr, times: &[i64]) -> Result<()> {
        self.charge_work(1)?;
        if times.is_empty() {
            return Ok(());
        }
        match expr {
            Expr::Number(_) | Expr::String(_) | Expr::Selector { .. } => Ok(()),
            Expr::Paren(inner) | Expr::Unary { expr: inner, .. } => {
                self.preflight_ast(inner, times)
            }
            Expr::Subquery {
                expr: input,
                range,
                step,
                timing,
            } => {
                let bound = self.durations.get(timing, Some(*range), *step);
                let step = bound.step.unwrap_or(self.subquery_step);
                let range = bound.range.unwrap();
                let mut min_first = i128::MAX;
                let mut max_last = i128::MIN;
                let mut any_nonempty = false;
                let mut checked_scope_overflow = false;
                for &t in times {
                    self.charge_work(1)?;
                    let end =
                        shifted(t, timing.at, bound.offset, self.query_start, self.query_end)?;
                    let (_, first, last) = subquery_grid(end, range, step)?;
                    self.check_grid_size(last - first + 1, "subquery step budget exceeded")?;
                    if first <= last {
                        if !checked_scope_overflow {
                            let scope_end = shifted(
                                self.scope_start,
                                timing.at,
                                bound.offset,
                                self.query_start,
                                self.query_end,
                            )?;
                            let (_, scope_first, _) = subquery_grid(scope_end, range, step)?;
                            let _ = i64::try_from(scope_first * i128::from(step))
                                .map_err(|_| Error::new("timestamp overflow"))?;
                            checked_scope_overflow = true;
                        }
                        any_nonempty = true;
                        min_first = min_first.min(first);
                        max_last = max_last.max(last);
                    }
                }
                if any_nonempty {
                    let span = max_last - min_first + 1;
                    let inner_times: Vec<i64> = if span <= 256 {
                        (min_first..=max_last)
                            .map(|i| (i * i128::from(step)) as i64)
                            .collect()
                    } else {
                        vec![
                            (min_first * i128::from(step)) as i64,
                            (max_last * i128::from(step)) as i64,
                        ]
                    };
                    let scope = (self.scope_start, self.range_scope);
                    self.scope_start = inner_times[0];
                    self.range_scope = min_first < max_last;
                    let result = self.preflight_ast(input, &inner_times);
                    (self.scope_start, self.range_scope) = scope;
                    result?;
                }
                Ok(())
            }
            Expr::Aggregate {
                op,
                param,
                expr: input,
                ..
            } => {
                if sampling::is_sampling(op) {
                    // Already validated in exact evaluation order by `preflight_sampling`.
                    return Ok(());
                }
                if let ("count_values", Some(param)) = (op.as_str(), param) {
                    validate_count_values_label(string_literal(param)?)?;
                }
                if let Some(param) = param {
                    self.preflight_ast(param, times)?;
                }
                self.preflight_ast(input, times)
            }
            Expr::Binary { op, lhs, rhs, .. } => {
                self.preflight_ast(lhs, times)?;
                self.preflight_ast(rhs, times)?;
                if lhs.type_of() == Type::Scalar && rhs.type_of() == Type::Scalar {
                    binary::validate_scalar_operator(op)?;
                }
                Ok(())
            }
            Expr::Call { name, args } => {
                if name == "info" {
                    return Ok(());
                }
                for arg in args {
                    if let Expr::Selector {
                        range: Some(_),
                        timing,
                        ..
                    } = arg.without_parens()
                    {
                        if let Some(modifier) = timing.range_modifier {
                            extended::check_function(name, modifier)?;
                        }
                    }
                    self.preflight_ast(arg, times)?;
                }
                match name.as_str() {
                    "label_replace" => {
                        let _ = validate_label_replace_args(&args[1], &args[4])?;
                    }
                    "label_join" => {
                        let _ = validate_label_join_args(args)?;
                    }
                    _ => {}
                }
                Ok(())
            }
        }
    }
}

fn is_data_free_scalar(expr: &Expr) -> bool {
    expr.type_of() == Type::Scalar && is_data_free(expr)
}

fn is_data_free(expr: &Expr) -> bool {
    match expr {
        Expr::Number(_) | Expr::String(_) => true,
        Expr::Selector { .. } | Expr::Subquery { .. } => false,
        Expr::Paren(inner) | Expr::Unary { expr: inner, .. } => is_data_free(inner),
        Expr::Binary { lhs, rhs, .. } => is_data_free(lhs) && is_data_free(rhs),
        Expr::Aggregate { param, expr, .. } => {
            param.as_ref().is_none_or(|p| is_data_free(p)) && is_data_free(expr)
        }
        Expr::Call { name, args } => name != "info" && args.iter().all(is_data_free),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parser::parse_query;
    use crate::MemorySource;

    fn run_preflight_instant(query: &str, ts_ms: i64) -> Result<()> {
        let parsed = parse_query(query).expect("query should parse");
        let empty = MemorySource::default();
        let mut ev = Evaluator::new(&empty);
        ev.max_steps = 11_001;
        ev.preflight_instant(parsed.expr(), ts_ms)
    }

    fn run_eval_instant(query: &str, ts_ms: i64) -> Result<crate::Value> {
        let parsed = parse_query(query).expect("query should parse");
        let empty = MemorySource::default();
        let mut ev = Evaluator::new(&empty);
        ev.max_steps = 11_001;
        ev.instant(parsed.expr(), ts_ms)
    }

    #[test]
    fn preflight_matches_evaluator_on_all_pure_ast_and_grid_errors() {
        let ts = 1_700_000_000_000i64;
        for expr in [
            r#"label_replace(vector(1),"dst","x","src","[")"#,
            r#"label_replace(vector(1),"","x","src",".*")"#,
            r#"label_replace(vector(1),"\xff","x","src",".*")"#,
            r#"label_join(vector(1),"dst","-","")"#,
            r#"label_join(vector(1),"","-","src")"#,
            r#"label_join(vector(1),"dst","-","ok","\xff")"#,
            r#"vector(1)[1h:100ms]"#,
            r#"topk(1e30,vector(1))"#,
            r#"bottomk(1e30,vector(1))"#,
            r#"topk(0/0,vector(1))"#,
            r#"bottomk(0/0,vector(1))"#,
            r#"limitk(1e30,vector(1))"#,
            r#"limitk(0/0,vector(1))"#,
            r#"limit_ratio(0/0,vector(1))"#,
            r#"count_values("",vector(1))"#,
            r#"count_values("\xff",vector(1))"#,
            r#"avg_over_time(a[5m] anchored)"#,
            r#"changes(a[5m] smoothed)"#,
            r#"1 </ 2"#,
            r#"1 >/ 2"#,
            // Precedence checks: prepare_grid runs before eval; sampling checks operand before param.
            r#"label_replace(topk(1e30,vector(1)),"dst","x","src","[")"#,
            r#"limitk(1e30,label_replace(vector(1),"dst","x","src","["))"#,
            r#"info(label_replace(vector(1),"dst","x","src","["))"#,
        ] {
            let pre = run_preflight_instant(expr, ts)
                .expect_err(&format!("preflight unexpectedly accepted: {expr}"));
            let ev = run_eval_instant(expr, ts)
                .expect_err(&format!("evaluator unexpectedly accepted: {expr}"));
            assert_eq!(pre.message, ev.message, "mismatch for {expr}");
            assert_eq!(
                pre.unsupported, ev.unsupported,
                "unsupported mismatch for {expr}"
            );
        }
    }

    #[test]
    fn preflight_accepts_valid_and_data_dependent_queries() {
        let ts = 1_700_000_000_500i64;
        for expr in [
            "1",
            "vector(1)",
            "topk(-1, vector(1))",
            "topk(0, vector(1))",
            "topk(-Inf, vector(1))",
            "limitk(-Inf, vector(1))",
            "limit_ratio(2.0, vector(1))",
            "limit_ratio(-2.0, vector(1))",
            "quantile(1e30, vector(1))",
            "quantile(0/0, vector(1))",
            "double_exponential_smoothing(missing[5m], 2.0, 0.5)",
            r#"histogram_quantiles(missing, "", 0.5)"#,
            r#"sort_by_label(vector(1), "")"#,
            r#"sort_by_label_desc(vector(1), "1bad")"#,
            // Empty subquery grid does not execute inner expression.
            r#"label_replace(vector(1),"dst","x","src","[")[1ms:10s]"#,
            r#"limitk(1e30,vector(1))[1ms:10s]"#,
            // Valid extended range modifiers.
            "rate(a[5m] anchored)",
            "rate(a[5m] smoothed)",
            "changes(a[5m] anchored)",
        ] {
            assert!(
                run_preflight_instant(expr, ts).is_ok(),
                "preflight unexpectedly rejected valid query: {expr}"
            );
            assert!(
                run_eval_instant(expr, ts).is_ok(),
                "evaluator unexpectedly rejected query: {expr}"
            );
        }
        // Data-dependent scalar parameters must never be rejected before storage reads.
        for expr in [
            "topk(scalar(my_metric), up)",
            "bottomk(scalar(my_metric), up)",
            "limitk(scalar(my_metric), up)",
            "limit_ratio(scalar(my_metric), up)",
        ] {
            assert!(
                run_preflight_instant(expr, ts).is_ok(),
                "preflight unexpectedly rejected data-dependent query: {expr}"
            );
        }
    }

    #[test]
    fn preflight_range_handles_wide_outer_range_with_small_subquery_and_catches_errors() {
        let empty = MemorySource::default();
        let timing = QueryRange::from_millis(0, 30 * 86_400_000, 3_600_000).unwrap();

        let ok = parse_query("max_over_time(up[1m:1s])").unwrap();
        let mut ev = Evaluator::new(&empty);
        ev.max_steps = 11_001;
        assert!(ev.preflight_range_with_timing(ok.expr(), timing).is_ok());

        let bad_sub = parse_query("max_over_time(vector(1)[1h:100ms])").unwrap();
        let mut ev = Evaluator::new(&empty);
        ev.max_steps = 11_001;
        assert_eq!(
            ev.preflight_range_with_timing(bad_sub.expr(), timing)
                .unwrap_err()
                .message,
            "subquery step budget exceeded"
        );

        let bad_union = parse_query("max_over_time(topk(1, up)[1h:10s])").unwrap();
        let mut ev = Evaluator::new(&empty);
        ev.max_steps = 11_001;
        assert_eq!(
            ev.preflight_range_with_timing(bad_union.expr(), timing)
                .unwrap_err()
                .message,
            "subquery step budget exceeded"
        );
    }
}

//! Compute each selector's storage bounds before reading any samples.
use crate::parser::{expr_key, At, BoundDurations, Expr, RangeModifier};
use crate::{Error, MatchOp, Matcher, Result};
use std::collections::{HashMap, HashSet};
use std::ops::RangeInclusive;

pub(crate) fn shifted(
    t: i64,
    at: Option<At>,
    offset: i64,
    query_start: i64,
    query_end: i64,
) -> Result<i64> {
    let base = match at {
        Some(At::Timestamp(t)) => t,
        Some(At::Start) => query_start,
        Some(At::End) => query_end,
        None => t,
    };
    base.checked_sub(offset)
        .ok_or_else(|| Error::new("timestamp overflow"))
}

pub(crate) fn subquery_grid(end: i64, range: i64, step: i64) -> Result<(i64, i128, i128)> {
    if step <= 0 || range <= 0 {
        return Err(Error::new("subquery range and resolution must be positive"));
    }
    let start = end
        .checked_sub(range)
        .ok_or_else(|| Error::new("timestamp overflow"))?;
    let step = i128::from(step);
    Ok((
        start,
        i128::from(start).div_euclid(step) + 1,
        i128::from(end).div_euclid(step),
    ))
}

pub type ReadWindow<'a> = (&'a [Matcher], RangeInclusive<i64>);

#[derive(Default)]
pub struct StoragePlan<'a> {
    pub selectors: Vec<ReadWindow<'a>>,
    /// Parallel to `selectors`: `true` when the selector evaluates at a single timestamp as a
    /// plain instant vector without range modifiers, so storage only needs the latest visible
    /// sample per series within its window.
    pub selector_latest_only: Vec<bool>,
    /// Info metric reads get their identifying labels from the evaluated input.
    /// Each call has its own bounds, including when nested inside a subquery.
    pub info: HashMap<usize, RangeInclusive<i64>>,
    /// Static predicates for the same info windows. The evaluator can further
    /// restrict these candidates by the identities found in the input vector.
    pub info_selectors: Vec<(Vec<Matcher>, RangeInclusive<i64>)>,
}

// Positive name matchers are sufficient as written. A purely negative selector
// is restricted to info metrics, and a missing name selector uses target_info.
pub(crate) fn effective_info_name_matcher(names: &[&Matcher]) -> Result<Option<Matcher>> {
    if names.is_empty() {
        Matcher::new("__name__".to_owned(), MatchOp::Eq, "target_info".to_owned()).map(Some)
    } else if names
        .iter()
        .all(|m| matches!(m.op, MatchOp::Ne | MatchOp::Nre))
    {
        Matcher::new("__name__".to_owned(), MatchOp::Re, ".+_info".to_owned()).map(Some)
    } else {
        Ok(None)
    }
}

/// Inclusive storage bounds. The selector applies the open left boundary.
pub(crate) fn selector_bounds(
    at: i64,
    range: Option<i64>,
    modifier: Option<RangeModifier>,
    lookback: i64,
) -> Result<RangeInclusive<i64>> {
    let width = range.unwrap_or(lookback);
    if width < 0 || lookback < 0 {
        return Err(Error::new("selector window must be nonnegative"));
    }
    let mut start = at.checked_sub(width);
    if range.is_some() && modifier.is_some() {
        start = start.and_then(|start| start.checked_sub(lookback));
    }
    let end = if modifier == Some(RangeModifier::Smoothed) {
        at.checked_add(lookback)
    } else {
        Some(at)
    };
    match (start, end) {
        (Some(start), Some(end)) => Ok(start..=end),
        _ => Err(Error::new("timestamp overflow")),
    }
}

/// One inclusive window per selector occurrence. Raw left endpoints are
/// retained because the evaluator enforces the open range/lookback boundary.
/// Fixed @ selectors in different branches keep independent windows.
/// Pass a zero step with equal endpoints for an instant query.
pub fn read_windows(
    expr: &Expr,
    start: i64,
    end: i64,
    step: i64,
    lookback: i64,
    subquery_step: i64,
) -> Result<Vec<ReadWindow<'_>>> {
    Ok(plan_reads(expr, start, end, step, lookback, subquery_step)?.selectors)
}

/// Bounds for ordinary selectors and for the data-dependent reads of `info()`.
pub fn plan_reads(
    expr: &Expr,
    start: i64,
    end: i64,
    step: i64,
    lookback: i64,
    subquery_step: i64,
) -> Result<StoragePlan<'_>> {
    if end < start || step < 0 || (step == 0 && end != start) || lookback < 0 || subquery_step <= 0
    {
        return Err(Error::new("invalid query bounds, step or lookback"));
    }
    let durations = BoundDurations::new(expr, start, end, step)?;
    let last = i128::from(end) - (i128::from(end) - i128::from(start)) % i128::from(step.max(1));
    let mut stats_selectors = HashSet::new();
    crate::eval::select_histogram_stats(
        expr,
        crate::eval::HistogramStats::Unused,
        &mut stats_selectors,
    );
    let mut plan = Plan {
        durations,
        start,
        end,
        lookback,
        subquery_step,
        stats_selectors,
        windows: StoragePlan::default(),
    };
    plan.visit(expr, start, last as i64)?;
    Ok(plan.windows)
}

struct Plan<'a> {
    durations: BoundDurations,
    start: i64,
    end: i64,
    lookback: i64,
    subquery_step: i64,
    stats_selectors: HashSet<usize>,
    windows: StoragePlan<'a>,
}

impl<'a> Plan<'a> {
    fn visit(&mut self, expr: &'a Expr, first: i64, last: i64) -> Result<()> {
        match expr {
            Expr::Number(_) | Expr::String(_) => {}
            Expr::Selector {
                matchers,
                range,
                timing,
                ..
            } => {
                let bound = self.durations.get(timing, *range, None);
                let first = shifted(first, timing.at, bound.offset, self.start, self.end)?;
                let last = shifted(last, timing.at, bound.offset, self.start, self.end)?;
                let first =
                    selector_bounds(first, bound.range, timing.range_modifier, self.lookback)?;
                let last =
                    selector_bounds(last, bound.range, timing.range_modifier, self.lookback)?;
                // Histogram stats functions (histogram_count/sum/avg) inspect the sample
                // immediately preceding the selected sample to detect counter resets across
                // native histograms, so storage must retain full window samples for them.
                let latest_only = *first.end() == *last.end()
                    && bound.range.is_none()
                    && timing.range_modifier.is_none()
                    && !self.stats_selectors.contains(&expr_key(expr));
                self.windows
                    .selectors
                    .push((matchers, *first.start()..=*last.end()));
                self.windows.selector_latest_only.push(latest_only);
            }
            Expr::Subquery {
                expr,
                range,
                step,
                timing,
            } => {
                let bound = self.durations.get(timing, Some(*range), *step);
                let step = bound.step.unwrap_or(self.subquery_step);
                let first_end = shifted(first, timing.at, bound.offset, self.start, self.end)?;
                let last_end = shifted(last, timing.at, bound.offset, self.start, self.end)?;
                let (_, lower, _) = subquery_grid(first_end, bound.range.unwrap(), step)?;
                let (_, _, upper) = subquery_grid(last_end, bound.range.unwrap(), step)?;
                if lower <= upper {
                    // Both selected multiples lie within the signed timestamp domain.
                    self.visit(
                        expr,
                        (lower * i128::from(step)) as i64,
                        (upper * i128::from(step)) as i64,
                    )?;
                }
            }
            Expr::Paren(expr) | Expr::Unary { expr, .. } => self.visit(expr, first, last)?,
            Expr::Binary { lhs, rhs, .. } => {
                self.visit(lhs, first, last)?;
                self.visit(rhs, first, last)?;
            }
            Expr::Aggregate { param, expr, .. } => {
                if let Some(param) = param {
                    self.visit(param, first, last)?;
                }
                self.visit(expr, first, last)?;
            }
            Expr::Call { name, args } if name == "info" => {
                let input = args
                    .first()
                    .ok_or_else(|| Error::new("info requires an instant vector argument"))?;
                self.visit(input, first, last)?;
                let reference =
                    crate::info_timing::reference(input, &self.durations, self.start, self.end)?;
                let lower = selector_bounds(reference.at(first)?, None, None, self.lookback)?;
                let window = *lower.start()..=reference.at(last)?;
                self.windows.info.insert(expr_key(expr), window.clone());

                let mut matchers = match args.get(1) {
                    Some(Expr::Selector {
                        matchers,
                        range: None,
                        ..
                    }) => matchers.clone(),
                    _ => Vec::new(),
                };
                let names: Vec<_> = matchers.iter().filter(|m| m.name == "__name__").collect();
                if let Some(name) = effective_info_name_matcher(&names)? {
                    matchers.push(name);
                }
                self.windows.info_selectors.push((matchers, window));
            }
            Expr::Call { args, .. } => {
                for arg in args {
                    self.visit(arg, first, last)?;
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parser::parse;

    fn ranges(q: &str, first: i64, last: i64, step: i64) -> Vec<RangeInclusive<i64>> {
        read_windows(&parse(q).unwrap(), first, last, step, 10_000, 60_000)
            .unwrap()
            .into_iter()
            .map(|(_, bounds)| bounds)
            .collect()
    }

    #[test]
    fn independent_windows_apply_offsets_and_use_the_unrounded_outer_end_for_at() {
        assert_eq!(
            ranges("foo offset -10s + bar @ end() offset 1s", 2700, 9050, 3000),
            [2700..=18700, -1950..=8050]
        );
        assert_eq!(
            ranges("foo @ 1 + foo @ 3600", 0, 0, 1),
            [-9000..=1000, 3590000..=3600000]
        );
    }

    #[test]
    fn extended_selectors_plan_both_sides_using_the_shifted_end() {
        assert_eq!(
            ranges(
                "rate(foo[60s] anchored) + delta(bar[60s] smoothed) + baz smoothed offset 5s",
                100_000,
                120_000,
                10_000
            ),
            [30_000..=120_000, 30_000..=130_000, 85_000..=125_000]
        );
        assert_eq!(
            ranges(
                "delta(foo[60s] smoothed @ end() offset 5s)",
                100_000,
                125_000,
                10_000
            ),
            [50_000..=130_000]
        );
    }

    #[test]
    fn subqueries_use_epoch_aligned_steps_and_skip_empty_grids() {
        assert_eq!(
            ranges("max_over_time(foo[10s:5s] offset 3s)", -2000, 4000, 6000),
            [-20000..=0]
        );
        assert!(ranges("max_over_time(foo[1ms:10s])", -510, -510, 1).is_empty());
        assert_eq!(
            ranges(
                "max_over_time((rate(foo[10s] @ start()))[2m:])",
                120_010,
                200_000,
                1000
            ),
            [110010..=120010]
        );
    }

    #[test]
    fn reject_timestamp_underflow_before_opening_storage() {
        assert!(read_windows(&parse("foo").unwrap(), i64::MIN, i64::MIN, 1, 1, 60000).is_err());
    }

    #[test]
    fn info_windows_follow_each_base_reference_and_ignore_matcher_only_time_modifiers() {
        let expr =
            parse(r#"info(foo @ end() offset 2s, {version=~".*"} @ 1000) or info(bar offset -5s)"#)
                .unwrap();
        let plan = plan_reads(&expr, 5000, 8100, 1000, 2000, 60_000).unwrap();
        let mut windows: Vec<_> = plan.info.into_values().collect();
        windows.sort_by_key(|range| *range.start());
        assert_eq!(windows, [4100..=6100, 8000..=13_000]);
        assert_eq!(plan.selectors.len(), 2);
    }

    #[test]
    fn histogram_stats_selectors_disable_latest_only_for_counter_reset_detection() {
        for q in [
            "histogram_count(sum(metric))",
            "histogram_sum(avg(metric))",
            "histogram_avg(metric)",
        ] {
            let expr = parse(q).unwrap();
            let plan = plan_reads(&expr, 10_000, 10_000, 0, 5_000, 60_000).unwrap();
            assert_eq!(plan.selector_latest_only, vec![false], "query: {q}");
        }
        for q in ["sum(metric)", "histogram_quantile(0.5, sum(metric))"] {
            let expr = parse(q).unwrap();
            let plan = plan_reads(&expr, 10_000, 10_000, 0, 5_000, 60_000).unwrap();
            assert_eq!(plan.selector_latest_only, vec![true], "query: {q}");
        }
    }
}

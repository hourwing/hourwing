//! PromQL AST pushdown classifier and fail-closed safety planner (Decision D7 & M4).

use crate::eval::check_extended_range_fn;
use crate::parser::{At, BoundDurations, Expr, Grouping, RangeModifier, Type};
use crate::plan::{selector_bounds, shifted};
use crate::{Error, Matcher, Result};
use std::ops::RangeInclusive;

/// Default maximum evaluation steps per query grid, matching `Evaluator::new`.
pub const DEFAULT_MAX_STEPS: usize = 10_000;
/// Upper bound on constant integer `k` eligible for `topk`/`bottomk` partial pushdown.
pub(crate) const MAX_PUSHDOWN_TOPK_U32: u32 = 65_536;
const MAX_PUSHDOWN_TOPK: f64 = MAX_PUSHDOWN_TOPK_U32 as f64;

/// Millisecond sampling grid and evaluation options for pushdown analysis and execution.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QueryGrid {
    pub start: i64,
    pub end: i64,
    /// `0` (with `start == end`) denotes an instant query returning `Value::Vector`;
    /// `> 0` denotes a range query returning `Value::Matrix`.
    pub step: i64,
    pub lookback: i64,
    pub subquery_step: i64,
    pub use_start_timestamps: bool,
    pub max_steps: usize,
}

impl QueryGrid {
    pub const fn new(start: i64, end: i64, step: i64, lookback: i64, subquery_step: i64) -> Self {
        Self {
            start,
            end,
            step,
            lookback,
            subquery_step,
            use_start_timestamps: true,
            max_steps: DEFAULT_MAX_STEPS,
        }
    }

    pub const fn instant(timestamp: i64, lookback: i64, subquery_step: i64) -> Self {
        Self::new(timestamp, timestamp, 0, lookback, subquery_step)
    }

    pub const fn range(start: i64, end: i64, step: i64, lookback: i64, subquery_step: i64) -> Self {
        Self::new(start, end, step, lookback, subquery_step)
    }

    pub const fn with_start_timestamps(mut self, enabled: bool) -> Self {
        self.use_start_timestamps = enabled;
        self
    }

    pub const fn with_max_steps(mut self, max_steps: usize) -> Self {
        self.max_steps = max_steps;
        self
    }

    /// True when this grid represents an instant query (`step == 0` and `start == end`).
    pub const fn is_instant(&self) -> bool {
        self.step == 0
    }
}

impl From<(i64, i64, i64, i64, i64)> for QueryGrid {
    fn from((start, end, step, lookback, subquery_step): (i64, i64, i64, i64, i64)) -> Self {
        Self::new(start, end, step, lookback, subquery_step)
    }
}

/// Exact fail-closed reason why a PromQL query falls back to coordinator streaming evaluation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FallbackReason {
    /// Query window crosses a product promotion switch (`T_switch`) where a single logical series
    /// may span both the legacy `shared` group and the promoted dedicated group.
    CrossPromotionSwitch,
    /// Expression contains a `Subquery` (`expr[range:step]`).
    Subquery,
    /// Expression contains a binary vector-to-vector join (`Vector op Vector`).
    BinaryVectorJoin,
    /// Expression calls data-dependent `info(...)`.
    InfoFunction,
    /// Expression calls `absent(...)` or `absent_over_time(...)` which requires global emptiness.
    AbsenceFunction,
    /// Expression rewrites labels before or after aggregation via `label_replace` / `label_join`.
    LabelTransform,
    /// Expression nests multiple aggregations (e.g. `sum(topk(3, x))` or `sum(avg by (az) (x))`).
    NestedAggregation,
    /// Outer aggregation requires global sample distribution (`quantile`, `stddev`, `stdvar`,
    /// `count_values`, `limitk`, `limit_ratio`, etc.).
    NonMergeableAggregation(String),
    /// Aggregation parameter (e.g. `topk` `k`) is dynamic, non-integer, non-positive, or out of range.
    DynamicOrInvalidParameter,
    /// Root expression is not an outer vector aggregation.
    NotOuterAggregation,
    /// Inner operand of the aggregation is not a supported single-series local selector or range call.
    UnsupportedInnerOperand,
}

/// Mergeable outer PromQL aggregation operators eligible for tablet partial pushdown.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PartialAggOp {
    Sum,
    Count,
    Min,
    Max,
    Avg,
    Group,
    TopK(usize),
    BottomK(usize),
}

impl PartialAggOp {
    pub const fn name(self) -> &'static str {
        match self {
            Self::Sum => "sum",
            Self::Count => "count",
            Self::Min => "min",
            Self::Max => "max",
            Self::Avg => "avg",
            Self::Group => "group",
            Self::TopK(_) => "topk",
            Self::BottomK(_) => "bottomk",
        }
    }

    pub const fn wire_tag_and_k(self) -> (u8, u32) {
        match self {
            Self::Sum => (1, 0),
            Self::Count => (2, 0),
            Self::Min => (3, 0),
            Self::Max => (4, 0),
            Self::Avg => (5, 0),
            Self::Group => (6, 0),
            Self::TopK(k) => (7, k as u32),
            Self::BottomK(k) => (8, k as u32),
        }
    }

    pub const fn from_wire(tag: u8, k: u32) -> Option<Self> {
        match (tag, k) {
            (1, 0) => Some(Self::Sum),
            (2, 0) => Some(Self::Count),
            (3, 0) => Some(Self::Min),
            (4, 0) => Some(Self::Max),
            (5, 0) => Some(Self::Avg),
            (6, 0) => Some(Self::Group),
            (7, k) if k >= 1 && k <= MAX_PUSHDOWN_TOPK_U32 => Some(Self::TopK(k as usize)),
            (8, k) if k >= 1 && k <= MAX_PUSHDOWN_TOPK_U32 => Some(Self::BottomK(k as usize)),
            _ => None,
        }
    }
}

/// Classic single-series range functions supported inside `SeriesLocalOperand`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SeriesLocalRangeFn {
    Rate,
    Irate,
    Increase,
    Delta,
    Idelta,
    Changes,
    Resets,
    AvgOverTime,
    SumOverTime,
    CountOverTime,
    MinOverTime,
    MaxOverTime,
    FirstOverTime,
    LastOverTime,
    PresentOverTime,
}

impl SeriesLocalRangeFn {
    pub fn from_name(name: &str) -> Option<Self> {
        Some(match name {
            "rate" => Self::Rate,
            "irate" => Self::Irate,
            "increase" => Self::Increase,
            "delta" => Self::Delta,
            "idelta" => Self::Idelta,
            "changes" => Self::Changes,
            "resets" => Self::Resets,
            "avg_over_time" => Self::AvgOverTime,
            "sum_over_time" => Self::SumOverTime,
            "count_over_time" => Self::CountOverTime,
            "min_over_time" => Self::MinOverTime,
            "max_over_time" => Self::MaxOverTime,
            "first_over_time" => Self::FirstOverTime,
            "last_over_time" => Self::LastOverTime,
            "present_over_time" => Self::PresentOverTime,
            _ => return None,
        })
    }

    pub const fn name(self) -> &'static str {
        match self {
            Self::Rate => "rate",
            Self::Irate => "irate",
            Self::Increase => "increase",
            Self::Delta => "delta",
            Self::Idelta => "idelta",
            Self::Changes => "changes",
            Self::Resets => "resets",
            Self::AvgOverTime => "avg_over_time",
            Self::SumOverTime => "sum_over_time",
            Self::CountOverTime => "count_over_time",
            Self::MinOverTime => "min_over_time",
            Self::MaxOverTime => "max_over_time",
            Self::FirstOverTime => "first_over_time",
            Self::LastOverTime => "last_over_time",
            Self::PresentOverTime => "present_over_time",
        }
    }

    /// PromQL strips `__name__`, `__type__`, and `__unit__` for all range functions except
    /// `first_over_time` and `last_over_time`.
    pub const fn drops_name(self) -> bool {
        !matches!(self, Self::FirstOverTime | Self::LastOverTime)
    }
}

/// Selector with dynamic duration expressions bound against the outer query grid.
#[derive(Debug, Clone)]
pub struct ResolvedSelector {
    pub matchers: Vec<Matcher>,
    pub range: Option<i64>,
    pub offset: i64,
    pub at: Option<At>,
    pub range_modifier: Option<RangeModifier>,
}

/// Single-series local inner expression evaluated per series on each tablet.
#[derive(Debug, Clone)]
pub enum SeriesLocalOperand {
    InstantSelector(ResolvedSelector),
    RangeFunction {
        func: SeriesLocalRangeFn,
        selector: ResolvedSelector,
    },
}

impl SeriesLocalOperand {
    pub fn selector(&self) -> &ResolvedSelector {
        match self {
            Self::InstantSelector(sel) | Self::RangeFunction { selector: sel, .. } => sel,
        }
    }

    pub const fn drops_name(&self) -> bool {
        match self {
            Self::InstantSelector(_) => false,
            Self::RangeFunction { func, .. } => func.drops_name(),
        }
    }
}

/// Precomputed per-step window bounds for tablet streaming evaluation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StepWindow {
    /// Unshifted outer evaluation timestamp `t`.
    pub eval_ts: i64,
    /// Shifted selector evaluation timestamp after `@` and `offset`.
    pub shifted_end: i64,
    /// Logical window start `shifted_end - (range or lookback)`.
    pub window_start: i64,
    /// Inclusive raw storage lower bound (open boundary applied by evaluator).
    pub bounds_start: i64,
    /// Inclusive raw storage upper bound.
    pub bounds_end: i64,
}

/// Complete validated specification for tablet partial pushdown and coordinator merge.
#[derive(Debug, Clone)]
pub struct PushdownSpec {
    pub agg_op: PartialAggOp,
    pub grouping: Grouping,
    pub operand: SeriesLocalOperand,
    pub grid: QueryGrid,
    /// Full outer grid timestamps (`len == 1` for instant queries, `>= 1` for range queries).
    pub eval_timestamps: Vec<i64>,
    /// Effective steps evaluated on each tablet (`len == 1` if `step_invariant`, else `eval_timestamps.len()`).
    pub effective_steps: Vec<StepWindow>,
    /// True when `@` pins the selector to a fixed timestamp across all range steps.
    pub step_invariant: bool,
    /// Overall inclusive `[min_ts, max_ts]` storage scan window across all effective steps.
    pub read_window: RangeInclusive<i64>,
}

impl PushdownSpec {
    /// Inclusive `[min_ts, max_ts]` storage window required by this pushdown plan.
    pub fn read_window(&self) -> RangeInclusive<i64> {
        self.read_window.clone()
    }

    /// Matchers for storage index pruning on each tablet.
    pub fn matchers(&self) -> &[Matcher] {
        &self.operand.selector().matchers
    }
}

/// Result of classifying a parsed PromQL expression for tablet partial aggregation pushdown.
#[derive(Debug, Clone)]
pub enum PushdownPlan {
    PartialAgg(Box<PushdownSpec>),
    Fallback(FallbackReason),
}

/// A single partial sum, consumed by a classic histogram on the original grid.
/// Keep the original AST so the evaluator can report source positions and apply
/// the normal metric-name and bucket-repair rules above the cut.
#[derive(Clone, Copy, Debug)]
pub struct HistogramSplit<'a> {
    pub(crate) root: &'a Expr,
    pub(crate) sum: &'a Expr,
}

impl<'a> HistogramSplit<'a> {
    pub fn find(root: &'a Expr) -> Option<Self> {
        let mut node = root;
        let sum = loop {
            node = node.without_parens();
            // Only pass operations that consume one vector at the same step.
            // No joins, subqueries, label rewrites or other data-dependent inputs.
            node = match node {
                Expr::Call { name, args } if name == "histogram_quantile" => {
                    let [q, buckets] = args.as_slice() else {
                        return None;
                    };
                    if !matches!(q.without_parens(), Expr::Number(_)) {
                        return None;
                    }
                    break buckets.without_parens();
                }
                Expr::Call { name, args }
                    if crate::functions::unary_math(name).is_some()
                        || crate::calendar::Field::named(name).is_some()
                        || matches!(
                            name.as_str(),
                            "scalar" | "round" | "clamp" | "clamp_min" | "clamp_max"
                        ) =>
                {
                    let (first, rest) = args.split_first()?;
                    if !rest
                        .iter()
                        .all(|v| matches!(v.without_parens(), Expr::Number(_)))
                    {
                        return None;
                    }
                    first
                }
                Expr::Unary { expr, .. } => expr,
                Expr::Binary { lhs, rhs, .. }
                    if matches!(rhs.without_parens(), Expr::Number(_)) =>
                {
                    lhs
                }
                Expr::Binary { lhs, rhs, .. }
                    if matches!(lhs.without_parens(), Expr::Number(_)) =>
                {
                    rhs
                }
                _ => return None,
            };
        };
        let Expr::Aggregate {
            op,
            grouping,
            param: None,
            expr,
        } = sum
        else {
            return None;
        };
        if op != "sum"
            || grouping.without
            || !grouping.labels.iter().any(|key| key == "le")
            || grouping
                .labels
                .iter()
                .any(|key| crate::metadata_label(key.as_bytes()))
        {
            return None;
        }
        let Expr::Call { name, args } = expr.without_parens() else {
            return None;
        };
        let [input] = args.as_slice() else {
            return None;
        };
        let Expr::Selector {
            matchers,
            timing,
            range: Some(_),
            ..
        } = input.without_parens()
        else {
            return None;
        };
        if !matches!(name.as_str(), "rate" | "increase")
            || timing.at.is_some()
            || timing.range_modifier.is_some()
            || !matchers.iter().any(|m| {
                m.name == "__name__" && m.op == crate::MatchOp::Eq && m.value.ends_with("_bucket")
            })
        {
            return None;
        }
        Some(Self { root, sum })
    }

    /// This subtree must still pass all ordinary pushdown checks.
    pub fn aggregate(&self) -> &'a Expr {
        self.sum
    }

    /// Render the inner `sum by (...) (rate|increase(...))` subtree into a
    /// canonical PromQL string with durations resolved for `grid`.
    pub fn format_aggregate(&self, grid: QueryGrid) -> Option<String> {
        use std::fmt::Write;

        let Expr::Aggregate {
            op, grouping, expr, ..
        } = self.sum
        else {
            return None;
        };
        let Expr::Call { name, args } = expr.without_parens() else {
            return None;
        };
        let [input] = args.as_slice() else {
            return None;
        };
        let Expr::Selector { timing, .. } = input.without_parens() else {
            return None;
        };
        if timing.offset_submillis_nanos != 0 {
            return None;
        }
        let PushdownPlan::PartialAgg(spec) = analyze_pushdown(self.sum, grid, false).ok()? else {
            return None;
        };
        let SeriesLocalOperand::RangeFunction { selector, .. } = &spec.operand else {
            return None;
        };
        let range_ms = selector.range?;
        if range_ms <= 0 {
            return None;
        }

        let mut out = String::new();
        out.push_str(op);
        out.push_str(" by (");
        for (i, label) in grouping.labels.iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            if crate::parser::valid_unquoted_label(label) {
                out.push_str(label);
            } else {
                out.push_str(&crate::parser::quote_string(label.as_bytes()));
            }
        }
        out.push_str(") (");
        out.push_str(name);
        out.push_str("({");
        for (i, matcher) in selector.matchers.iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            if crate::parser::valid_unquoted_label(&matcher.name) {
                out.push_str(&matcher.name);
            } else {
                out.push_str(&crate::parser::quote_string(matcher.name.as_bytes()));
            }
            out.push_str(match matcher.op {
                crate::MatchOp::Eq => "=",
                crate::MatchOp::Ne => "!=",
                crate::MatchOp::Re => "=~",
                crate::MatchOp::Nre => "!~",
            });
            out.push_str(&crate::parser::quote_string(matcher.value.as_bytes()));
        }
        let _ = write!(out, "}}[{range_ms}ms]");
        if selector.offset != 0 {
            let _ = write!(out, " offset {}ms", selector.offset);
        }
        out.push_str("))");
        Some(out)
    }
}

/// Classify a parsed PromQL AST into either a safe `PushdownPlan::PartialAgg` plan or a
/// fail-closed `PushdownPlan::Fallback(reason)`.
pub fn analyze_pushdown(
    expr: &Expr,
    grid: impl Into<QueryGrid>,
    crosses_promotion_switch: bool,
) -> Result<PushdownPlan> {
    let grid = grid.into();
    if grid.end < grid.start
        || grid.step < 0
        || (grid.step == 0 && grid.end != grid.start)
        || grid.lookback < 0
        || grid.subquery_step <= 0
    {
        return Err(Error::new("invalid query bounds, step or lookback"));
    }

    let step_count_i128 = if grid.step == 0 {
        1
    } else {
        (i128::from(grid.end) - i128::from(grid.start)) / i128::from(grid.step) + 1
    };
    if step_count_i128 > grid.max_steps as i128 {
        return Err(Error::new("evaluation step budget exceeded"));
    }
    let step_count = step_count_i128 as usize;

    let durations = BoundDurations::new(expr, grid.start, grid.end, grid.step)?;

    // Fail-closed M4 Rule 1: across T_switch, a single logical series can span old `shared` and
    // new dedicated shard groups simultaneously, so partial per-tablet aggregation is forbidden.
    if crosses_promotion_switch {
        return Ok(PushdownPlan::Fallback(FallbackReason::CrossPromotionSwitch));
    }

    // Fail-closed M4 Rule 2: structural AST scan for non-local constructs anywhere in `expr`.
    if let Some(hazard) = detect_structural_hazard(expr) {
        return Ok(PushdownPlan::Fallback(hazard));
    }

    let root = expr.without_parens();
    let Expr::Aggregate {
        op,
        grouping,
        param,
        expr: inner,
    } = root
    else {
        return Ok(PushdownPlan::Fallback(FallbackReason::NotOuterAggregation));
    };

    if contains_aggregate(inner) {
        return Ok(PushdownPlan::Fallback(FallbackReason::NestedAggregation));
    }

    let agg_op = match op.as_str() {
        "sum" => {
            if param.is_some() {
                return Ok(PushdownPlan::Fallback(
                    FallbackReason::DynamicOrInvalidParameter,
                ));
            }
            PartialAggOp::Sum
        }
        "count" => {
            if param.is_some() {
                return Ok(PushdownPlan::Fallback(
                    FallbackReason::DynamicOrInvalidParameter,
                ));
            }
            PartialAggOp::Count
        }
        "min" => {
            if param.is_some() {
                return Ok(PushdownPlan::Fallback(
                    FallbackReason::DynamicOrInvalidParameter,
                ));
            }
            PartialAggOp::Min
        }
        "max" => {
            if param.is_some() {
                return Ok(PushdownPlan::Fallback(
                    FallbackReason::DynamicOrInvalidParameter,
                ));
            }
            PartialAggOp::Max
        }
        "avg" => {
            if param.is_some() {
                return Ok(PushdownPlan::Fallback(
                    FallbackReason::DynamicOrInvalidParameter,
                ));
            }
            PartialAggOp::Avg
        }
        "group" => {
            if param.is_some() {
                return Ok(PushdownPlan::Fallback(
                    FallbackReason::DynamicOrInvalidParameter,
                ));
            }
            PartialAggOp::Group
        }
        "topk" | "bottomk" => {
            let Some(param_expr) = param.as_deref() else {
                return Ok(PushdownPlan::Fallback(
                    FallbackReason::DynamicOrInvalidParameter,
                ));
            };
            let Some(k) = extract_const_positive_int(param_expr) else {
                return Ok(PushdownPlan::Fallback(
                    FallbackReason::DynamicOrInvalidParameter,
                ));
            };
            if op == "topk" {
                PartialAggOp::TopK(k)
            } else {
                PartialAggOp::BottomK(k)
            }
        }
        other => {
            return Ok(PushdownPlan::Fallback(
                FallbackReason::NonMergeableAggregation(other.to_owned()),
            ));
        }
    };

    let operand = match classify_inner_operand(inner, &durations)? {
        Some(op) => op,
        None => {
            return Ok(PushdownPlan::Fallback(
                FallbackReason::UnsupportedInnerOperand,
            ));
        }
    };

    let eval_timestamps: Vec<i64> = if grid.step == 0 {
        vec![grid.start]
    } else {
        (0..step_count as i128)
            .map(|i| (i128::from(grid.start) + i * i128::from(grid.step)) as i64)
            .collect()
    };

    let selector = operand.selector();
    let step_invariant = selector.at.is_some();
    let effective_times = if step_invariant {
        &eval_timestamps[..1]
    } else {
        eval_timestamps.as_slice()
    };

    let mut effective_steps = Vec::with_capacity(effective_times.len());
    let mut min_start = i64::MAX;
    let mut max_end = i64::MIN;
    for &t in effective_times {
        let shifted_end = shifted(t, selector.at, selector.offset, grid.start, grid.end)?;
        let bounds = selector_bounds(
            shifted_end,
            selector.range,
            selector.range_modifier,
            grid.lookback,
        )?;
        let window_start = shifted_end
            .checked_sub(selector.range.unwrap_or(grid.lookback))
            .ok_or_else(|| Error::new("timestamp overflow"))?;
        min_start = min_start.min(*bounds.start());
        max_end = max_end.max(*bounds.end());
        effective_steps.push(StepWindow {
            eval_ts: t,
            shifted_end,
            window_start,
            bounds_start: *bounds.start(),
            bounds_end: *bounds.end(),
        });
    }

    Ok(PushdownPlan::PartialAgg(Box::new(PushdownSpec {
        agg_op,
        grouping: grouping.clone(),
        operand,
        grid,
        eval_timestamps,
        effective_steps,
        step_invariant,
        read_window: min_start..=max_end,
    })))
}

fn detect_structural_hazard(expr: &Expr) -> Option<FallbackReason> {
    match expr {
        Expr::Number(_) | Expr::String(_) | Expr::Selector { .. } => None,
        Expr::Subquery { .. } => Some(FallbackReason::Subquery),
        Expr::Paren(inner) | Expr::Unary { expr: inner, .. } => detect_structural_hazard(inner),
        Expr::Binary { lhs, rhs, .. } => {
            if let Some(reason) = detect_structural_hazard(lhs) {
                return Some(reason);
            }
            if let Some(reason) = detect_structural_hazard(rhs) {
                return Some(reason);
            }
            if lhs.type_of() == Type::Vector && rhs.type_of() == Type::Vector {
                return Some(FallbackReason::BinaryVectorJoin);
            }
            None
        }
        Expr::Aggregate { param, expr, .. } => {
            if let Some(param) = param {
                if let Some(reason) = detect_structural_hazard(param) {
                    return Some(reason);
                }
            }
            detect_structural_hazard(expr)
        }
        Expr::Call { name, args } => {
            match name.as_str() {
                "info" => return Some(FallbackReason::InfoFunction),
                "absent" | "absent_over_time" => return Some(FallbackReason::AbsenceFunction),
                "label_replace" | "label_join" => return Some(FallbackReason::LabelTransform),
                _ => {}
            }
            for arg in args {
                if let Some(reason) = detect_structural_hazard(arg) {
                    return Some(reason);
                }
            }
            None
        }
    }
}

fn contains_aggregate(expr: &Expr) -> bool {
    match expr {
        Expr::Aggregate { .. } => true,
        Expr::Paren(inner)
        | Expr::Unary { expr: inner, .. }
        | Expr::Subquery { expr: inner, .. } => contains_aggregate(inner),
        Expr::Binary { lhs, rhs, .. } => contains_aggregate(lhs) || contains_aggregate(rhs),
        Expr::Call { args, .. } => args.iter().any(contains_aggregate),
        Expr::Number(_) | Expr::String(_) | Expr::Selector { .. } => false,
    }
}

fn extract_const_positive_int(expr: &Expr) -> Option<usize> {
    let val = match expr.without_parens() {
        Expr::Number(n) => *n,
        Expr::Unary { negative, expr } => {
            let Expr::Number(n) = expr.without_parens() else {
                return None;
            };
            if *negative {
                -*n
            } else {
                *n
            }
        }
        _ => return None,
    };
    if !val.is_finite() || !(1.0..=MAX_PUSHDOWN_TOPK).contains(&val) || val.fract() != 0.0 {
        return None;
    }
    Some(val as usize)
}

fn classify_inner_operand(
    expr: &Expr,
    durations: &BoundDurations,
) -> Result<Option<SeriesLocalOperand>> {
    match expr.without_parens() {
        Expr::Selector {
            matchers,
            range: None,
            timing,
            ..
        } => {
            let bound = durations.get(timing, None, None);
            if bound.range.is_some() {
                return Ok(None);
            }
            Ok(Some(SeriesLocalOperand::InstantSelector(
                ResolvedSelector {
                    matchers: matchers.clone(),
                    range: None,
                    offset: bound.offset,
                    at: timing.at,
                    range_modifier: timing.range_modifier,
                },
            )))
        }
        Expr::Call { name, args } => {
            let Some(func) = SeriesLocalRangeFn::from_name(name) else {
                return Ok(None);
            };
            if args.len() != 1 {
                return Ok(None);
            }
            let Expr::Selector {
                matchers,
                range: Some(raw_range),
                timing,
                ..
            } = args[0].without_parens()
            else {
                return Ok(None);
            };
            if let Some(modifier) = timing.range_modifier {
                check_extended_range_fn(name, modifier)?;
            }
            let bound = durations.get(timing, Some(*raw_range), None);
            let Some(resolved_range) = bound.range else {
                return Ok(None);
            };
            Ok(Some(SeriesLocalOperand::RangeFunction {
                func,
                selector: ResolvedSelector {
                    matchers: matchers.clone(),
                    range: Some(resolved_range),
                    offset: bound.offset,
                    at: timing.at,
                    range_modifier: timing.range_modifier,
                },
            }))
        }
        _ => Ok(None),
    }
}
